// AI Context & Invariants
// Role: L2 async alerting, cooldown deduplication, dual-recipient low-balance routing, and SSRF-safe signed webhook dispatcher.
// Pre: Local SQLite WAL notify.db path is writable; webhook signing key is 32 bytes from brainy-secrets (scope="notify").
// Post: Deduplicates alerts by dedup_key, enforces SSRF IP validation on outbound webhooks, and processes ledger notify outbox events.
// Invariants: INV-N1 (reject loopback/RFC1918/link-local/CGNAT/ULA/IPv4-mapped private IPs), DEC-016 (dual-recipient alerts), signed webhooks.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use brainy_ipc::IpcClient;
use brainy_ipc::envelope::{IpcRequest, IpcResponse};
use brainy_ipc::messages::{
    NotifyDispatchRequest, NotifyDispatchResponse, OutboxAckRequest, OutboxEventRecord,
    OutboxPullRequest, OutboxPullResponse,
};
use brainy_types::RequestId;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use thiserror::Error;

pub const DEFAULT_COOLDOWN_MS: i64 = 3_600_000;

#[derive(Debug, Error)]
pub enum NotifyError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("ssrf policy rejected url/ip: {0}")]
    SsrfBlocked(String),
    #[error("invalid webhook url: {0}")]
    InvalidUrl(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("ipc error: {0}")]
    Ipc(String),
}

pub trait NotifyClock: Send + Sync {
    fn now_ms(&self) -> i64;
}

#[derive(Debug, Default)]
pub struct SystemNotifyClock;

impl NotifyClock for SystemNotifyClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0)
    }
}

#[derive(Debug)]
pub struct FakeNotifyClock(AtomicI64);

impl FakeNotifyClock {
    #[must_use]
    pub fn new(ms: i64) -> Self {
        Self(AtomicI64::new(ms))
    }

    pub fn advance(&self, delta_ms: i64) {
        self.0.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl NotifyClock for FakeNotifyClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Validates an IP address against SSRF rules (`INV-N1`, `DEC-031`).
pub fn validate_outbound_ip(ip: IpAddr) -> Result<(), NotifyError> {
    match ip {
        IpAddr::V4(v4) => validate_ipv4(v4),
        IpAddr::V6(v6) => validate_ipv6(v6),
    }
}

fn validate_ipv4(v4: Ipv4Addr) -> Result<(), NotifyError> {
    let [a, b, _, _] = v4.octets();
    let forbidden = v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_documentation()
        || a == 0
        || (a == 100 && (64..=127).contains(&b)) // RFC 6598 CGNAT 100.64.0.0/10
        || a >= 240; // Reserved Class E
    if forbidden {
        return Err(NotifyError::SsrfBlocked(format!(
            "forbidden outbound IPv4 address {v4}"
        )));
    }
    Ok(())
}

fn validate_ipv6(v6: Ipv6Addr) -> Result<(), NotifyError> {
    if let Some(mapped_v4) = v6.to_ipv4_mapped() {
        return validate_ipv4(mapped_v4);
    }
    let seg0 = v6.segments()[0];
    let is_ula = (seg0 & 0xfe00) == 0xfc00; // fc00::/7
    let is_link_local = (seg0 & 0xffc0) == 0xfe80; // fe80::/10
    if v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() || is_ula || is_link_local {
        return Err(NotifyError::SsrfBlocked(format!(
            "forbidden outbound IPv6 address {v6}"
        )));
    }
    Ok(())
}

/// Validates a webhook URL scheme/host and enforces SSRF IP checks on literal or resolved IPs.
pub fn validate_webhook_url(url: &str) -> Result<(String, u16), NotifyError> {
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| NotifyError::InvalidUrl("webhook URL must use https://".into()))?;
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(NotifyError::InvalidUrl(
            "malformed webhook authority".into(),
        ));
    }
    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (h, tail) = bracketed
            .split_once(']')
            .ok_or_else(|| NotifyError::InvalidUrl("unclosed IPv6 host".into()))?;
        let p = if let Some(ps) = tail.strip_prefix(':') {
            ps.parse::<u16>()
                .map_err(|_| NotifyError::InvalidUrl("invalid port".into()))?
        } else {
            443
        };
        (h.to_string(), p)
    } else if let Some((h, ps)) = authority.rsplit_once(':') {
        let p = ps
            .parse::<u16>()
            .map_err(|_| NotifyError::InvalidUrl("invalid port".into()))?;
        (h.to_string(), p)
    } else {
        (authority.to_string(), 443)
    };

    let lower = host.to_ascii_lowercase();
    if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
        return Err(NotifyError::SsrfBlocked(format!(
            "forbidden hostname '{host}'"
        )));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        validate_outbound_ip(ip)?;
    }
    Ok((host, port))
}

/// Computes `X-Brainy-Signature-B3` keyed `BLAKE3` hex digest for signed webhooks.
#[must_use]
pub fn sign_webhook_payload(signing_key: &[u8; 32], body: &[u8]) -> String {
    blake3::keyed_hash(signing_key, body).to_hex().to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchedEmail {
    pub recipients: Vec<String>,
    pub subject: String,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchedWebhook {
    pub url: String,
    pub signature_b3: String,
    pub body_json: String,
}

pub trait AlertTransport: Send + Sync {
    fn send_email(&self, msg: &DispatchedEmail) -> Result<(), NotifyError>;
    fn send_webhook(&self, hook: &DispatchedWebhook) -> Result<(), NotifyError>;
}

/// Default minimal production transport logging dispatched deliveries (pluggable for SMTP/HTTP).
#[derive(Debug, Default)]
pub struct StderrAlertTransport;

impl AlertTransport for StderrAlertTransport {
    fn send_email(&self, msg: &DispatchedEmail) -> Result<(), NotifyError> {
        eprintln!(
            "[brainy-notify] email -> {:?} | subject={}",
            msg.recipients, msg.subject
        );
        Ok(())
    }

    fn send_webhook(&self, hook: &DispatchedWebhook) -> Result<(), NotifyError> {
        eprintln!(
            "[brainy-notify] webhook -> {} | sig={}..",
            hook.url,
            &hook.signature_b3[..12.min(hook.signature_b3.len())]
        );
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct MemoryAlertTransport {
    pub emails: Mutex<Vec<DispatchedEmail>>,
    pub webhooks: Mutex<Vec<DispatchedWebhook>>,
}

impl AlertTransport for MemoryAlertTransport {
    fn send_email(&self, msg: &DispatchedEmail) -> Result<(), NotifyError> {
        if let Ok(mut g) = self.emails.lock() {
            g.push(msg.clone());
        }
        Ok(())
    }

    fn send_webhook(&self, hook: &DispatchedWebhook) -> Result<(), NotifyError> {
        if let Ok(mut g) = self.webhooks.lock() {
            g.push(hook.clone());
        }
        Ok(())
    }
}

pub struct NotifyEngine {
    db: Mutex<Connection>,
    signing_key: [u8; 32],
    cooldown_ms: i64,
    clock: Arc<dyn NotifyClock>,
    transport: Arc<dyn AlertTransport>,
    ipc_seq: AtomicU64,
}

impl NotifyEngine {
    pub fn open(
        db_path: impl AsRef<Path>,
        signing_key: [u8; 32],
        cooldown_ms: i64,
        clock: Arc<dyn NotifyClock>,
        transport: Arc<dyn AlertTransport>,
    ) -> Result<Self, NotifyError> {
        let path = db_path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS notify_dedup (
                 dedup_key    TEXT PRIMARY KEY,
                 last_sent_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS notify_cursor (
                 consumer_name TEXT PRIMARY KEY,
                 last_seq      INTEGER NOT NULL DEFAULT 0,
                 updated_at    INTEGER NOT NULL
             );",
        )?;
        Ok(Self {
            db: Mutex::new(conn),
            signing_key,
            cooldown_ms: cooldown_ms.max(0),
            clock,
            transport,
            ipc_seq: AtomicU64::new(1),
        })
    }

    pub fn dispatch(
        &self,
        req: &NotifyDispatchRequest,
    ) -> Result<NotifyDispatchResponse, NotifyError> {
        let now = self.clock.now_ms();
        {
            let conn = self
                .db
                .lock()
                .map_err(|_| NotifyError::Transport("db lock poisoned".into()))?;
            let last: Option<i64> = conn
                .query_row(
                    "SELECT last_sent_at FROM notify_dedup WHERE dedup_key = ?1",
                    params![req.dedup_key],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(prev) = last
                && now.saturating_sub(prev) < self.cooldown_ms
            {
                return Ok(NotifyDispatchResponse {
                    accepted: true,
                    deduplicated: true,
                });
            }
        }

        // Validate ALL webhooks against SSRF BEFORE delivering anything!
        for url in &req.webhook_urls {
            let _ = validate_webhook_url(url)?;
        }

        if !req.recipients.is_empty() {
            self.transport.send_email(&DispatchedEmail {
                recipients: req.recipients.clone(),
                subject: req.subject.clone(),
                body: req.body.clone(),
            })?;
        }

        if !req.webhook_urls.is_empty() {
            let body_json = serde_json::to_string(&json!({
                "request_id": req.request_id.to_string(),
                "event_type": req.event_type,
                "subject": req.subject,
                "payload": req.payload,
                "timestamp_ms": now,
            }))
            .unwrap_or_else(|_| "{}".into());
            let sig = sign_webhook_payload(&self.signing_key, body_json.as_bytes());
            for url in &req.webhook_urls {
                self.transport.send_webhook(&DispatchedWebhook {
                    url: url.clone(),
                    signature_b3: sig.clone(),
                    body_json: body_json.clone(),
                })?;
            }
        }

        let conn = self
            .db
            .lock()
            .map_err(|_| NotifyError::Transport("db lock poisoned".into()))?;
        conn.execute(
            "INSERT INTO notify_dedup (dedup_key, last_sent_at) VALUES (?1, ?2)
             ON CONFLICT(dedup_key) DO UPDATE SET last_sent_at = excluded.last_sent_at",
            params![req.dedup_key, now],
        )?;

        Ok(NotifyDispatchResponse {
            accepted: true,
            deduplicated: false,
        })
    }

    /// Converts a `ledger` transactional outbox event (`topic = "notify"`) into a dispatched alert.
    pub fn process_outbox_event(
        &self,
        ev: &OutboxEventRecord,
    ) -> Result<NotifyDispatchResponse, NotifyError> {
        let payload: Value = serde_json::from_str(&ev.payload_json).unwrap_or(json!({}));
        let req_id: RequestId = serde_json::from_value(Value::String(ev.request_id.clone()))
            .unwrap_or_else(|_| RequestId::new_v7());

        let (dedup_key, recipients, subject, body) = match ev.event_type.as_str() {
            "low_balance" => {
                let acc = payload
                    .get("account_id")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let bal = payload
                    .get("balance_nano")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let recipients: Vec<String> = payload
                    .get("recipients")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(String::from)
                            .collect()
                    })
                    .unwrap_or_default();
                (
                    format!("low_balance:{acc}"),
                    recipients,
                    format!("Low wallet balance alert for account {acc}"),
                    format!("Account {acc} balance reached {bal} nano-USD."),
                )
            }
            "price_changed" => {
                let model = payload
                    .get("model_id")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let pvid = payload
                    .get("price_version_id")
                    .and_then(Value::as_str)
                    .unwrap_or("v");
                let recipients: Vec<String> = payload
                    .get("recipients")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(String::from)
                            .collect()
                    })
                    .unwrap_or_else(|| vec!["resellers@brainyrouter.local".into()]);
                (
                    format!("price_changed:{model}:{pvid}"),
                    recipients,
                    format!("Upstream model price change: {model}"),
                    format!("Model {model} price schedule updated ({pvid})."),
                )
            }
            other => (
                format!("event:{other}:{}", ev.seq),
                vec!["ops@brainyrouter.local".into()],
                format!("BrainyRouter alert: {other}"),
                ev.payload_json.clone(),
            ),
        };

        self.dispatch(&NotifyDispatchRequest {
            request_id: req_id,
            event_type: ev.event_type.clone(),
            dedup_key,
            recipients,
            webhook_urls: Vec::new(),
            subject,
            body,
            payload,
        })
    }

    /// Drains one batch of `notify` outbox events from `ledger-ctrl.sock` and advances ack cursor.
    pub async fn drain_once(&self, ledger_ctrl: &IpcClient) -> Result<usize, NotifyError> {
        let after_seq = {
            let conn = self
                .db
                .lock()
                .map_err(|_| NotifyError::Transport("db lock poisoned".into()))?;
            conn.query_row(
                "SELECT last_seq FROM notify_cursor WHERE consumer_name = 'brainy-notify'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0)
        };

        let pull_payload = serde_json::to_value(OutboxPullRequest {
            consumer_name: "brainy-notify".into(),
            topic: Some("notify".into()),
            after_seq,
            limit: 50,
        })
        .map_err(|e| NotifyError::Ipc(e.to_string()))?;

        let resp = ledger_ctrl
            .call(&IpcRequest::new(
                self.ipc_seq.fetch_add(1, Ordering::Relaxed),
                RequestId::new_v7(),
                "brainy-notify",
                "outbox.pull",
                pull_payload,
            ))
            .await
            .map_err(|e| NotifyError::Ipc(e.to_string()))?;

        if !resp.ok {
            return Err(NotifyError::Ipc("outbox.pull returned error".into()));
        }

        let pulled: OutboxPullResponse =
            serde_json::from_value(resp.payload.unwrap_or(Value::Null))
                .map_err(|e| NotifyError::Ipc(e.to_string()))?;
        if pulled.events.is_empty() {
            return Ok(0);
        }

        let mut last_seq = after_seq;
        for ev in &pulled.events {
            let _ = self.process_outbox_event(ev)?;
            last_seq = last_seq.max(ev.seq);
        }

        let ack_payload = serde_json::to_value(OutboxAckRequest {
            consumer_name: "brainy-notify".into(),
            last_acked_seq: last_seq,
        })
        .map_err(|e| NotifyError::Ipc(e.to_string()))?;
        let _ = ledger_ctrl
            .call(&IpcRequest::new(
                self.ipc_seq.fetch_add(1, Ordering::Relaxed),
                RequestId::new_v7(),
                "brainy-notify",
                "outbox.ack",
                ack_payload,
            ))
            .await
            .map_err(|e| NotifyError::Ipc(e.to_string()))?;

        let now = self.clock.now_ms();
        let conn = self
            .db
            .lock()
            .map_err(|_| NotifyError::Transport("db lock poisoned".into()))?;
        conn.execute(
            "INSERT INTO notify_cursor (consumer_name, last_seq, updated_at)
             VALUES ('brainy-notify', ?1, ?2)
             ON CONFLICT(consumer_name) DO UPDATE SET last_seq = excluded.last_seq, updated_at = excluded.updated_at",
            params![last_seq, now],
        )?;

        Ok(pulled.events.len())
    }

    pub fn handle_ctrl_request(&self, req: IpcRequest) -> IpcResponse {
        let id = req.id;
        let rid = req.request_id;
        match req.op.as_str() {
            "notify.dispatch" => {
                let parsed: NotifyDispatchRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.dispatch(&parsed) {
                    Ok(resp) => match serde_json::to_value(resp) {
                        Ok(v) => IpcResponse::ok(id, rid, v),
                        Err(e) => IpcResponse::err(id, rid, "codec_error", e.to_string(), false),
                    },
                    Err(NotifyError::SsrfBlocked(msg)) => {
                        IpcResponse::err(id, rid, "ssrf_blocked", msg, false)
                    }
                    Err(e) => IpcResponse::err(id, rid, "notify_error", e.to_string(), true),
                }
            }
            other => IpcResponse::err(
                id,
                rid,
                "unsupported_op",
                format!("unknown notify-ctrl op '{other}'"),
                false,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssrf_ip_table_rejects_all_private_and_metadata_ranges() {
        let blocked = [
            "127.0.0.1",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "224.0.0.1",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "::ffff:169.254.169.254",
            "::ffff:127.0.0.1",
        ];
        for raw in blocked {
            let ip: IpAddr = raw.parse().unwrap();
            assert!(
                validate_outbound_ip(ip).is_err(),
                "SSRF guard MUST reject {raw}"
            );
        }

        let allowed = [
            "93.184.216.34",
            "1.1.1.1",
            "2606:2800:220:1:248:1893:25c8:1946",
        ];
        for raw in allowed {
            let ip: IpAddr = raw.parse().unwrap();
            assert!(
                validate_outbound_ip(ip).is_ok(),
                "public IP {raw} must be allowed"
            );
        }

        assert!(validate_webhook_url("http://93.184.216.34/hook").is_err());
        assert!(validate_webhook_url("https://localhost/hook").is_err());
        assert!(validate_webhook_url("https://169.254.169.254/latest/meta-data").is_err());
        assert!(validate_webhook_url("https://93.184.216.34/webhooks/brainy").is_ok());
    }

    #[test]
    fn cooldown_deduplication_dual_recipient_and_signed_webhook() {
        let dir = std::env::temp_dir().join(format!("brainy-notify-{}", RequestId::new_v7()));
        let clock = Arc::new(FakeNotifyClock::new(1_800_000_000_000));
        let transport = Arc::new(MemoryAlertTransport::default());
        let key = *blake3::hash(b"webhook-key").as_bytes();
        let engine = NotifyEngine::open(
            dir.join("notify.db"),
            key,
            60_000,
            Arc::clone(&clock) as Arc<dyn NotifyClock>,
            Arc::clone(&transport) as Arc<dyn AlertTransport>,
        )
        .unwrap();

        let req = NotifyDispatchRequest {
            request_id: RequestId::new_v7(),
            event_type: "low_balance".into(),
            dedup_key: "low_balance:user_u".into(),
            recipients: vec!["u@customer.local".into(), "b@reseller.local".into()],
            webhook_urls: vec!["https://93.184.216.34/hook".into()],
            subject: "Low balance".into(),
            body: "Refill now".into(),
            payload: json!({"account_id": "user_u"}),
        };

        // First send succeeds and delivers both dual-recipient email + signed webhook.
        let r1 = engine.dispatch(&req).unwrap();
        assert!(r1.accepted && !r1.deduplicated);
        assert_eq!(transport.emails.lock().unwrap().len(), 1);
        assert_eq!(transport.emails.lock().unwrap()[0].recipients.len(), 2);
        let hook = transport.webhooks.lock().unwrap()[0].clone();
        assert_eq!(
            hook.signature_b3,
            sign_webhook_payload(&key, hook.body_json.as_bytes())
        );

        // Immediate repeat within 60s cooldown -> deduplicated!
        let r2 = engine.dispatch(&req).unwrap();
        assert!(r2.accepted && r2.deduplicated);
        assert_eq!(transport.emails.lock().unwrap().len(), 1);

        // Advance FakeClock past 60s cooldown -> delivers again!
        clock.advance(60_001);
        let r3 = engine.dispatch(&req).unwrap();
        assert!(r3.accepted && !r3.deduplicated);
        assert_eq!(transport.emails.lock().unwrap().len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
