// AI Context & Invariants
// Role: L2 two-sided metering database (usage_logs.db), outbox consumer, subtree-scoped analytics/CSV export, and drift checker.
// Pre: Writable path for usage_logs.db; consumes 'meter' topic from ledger-ctrl.sock via outbox.pull/outbox.ack.
// Post: Persists independent upstream_meter_events and downstream_usage_logs rows and computes upstream balance drift alerts.
// Invariants: INV-M1 (upstream cost independent of marked-up downstream revenue), INV-M2 (strict ancestor_path subtree isolation).

use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use brainy_ipc::IpcClient;
use brainy_ipc::envelope::{IpcRequest, IpcResponse};
use brainy_ipc::messages::{
    MeterQueryRequest, MeterSummaryResponse, NotifyDispatchRequest, OutboxAckRequest,
    OutboxEventRecord, OutboxPullRequest, OutboxPullResponse,
};
use brainy_types::{NanoUsd, RequestId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

const MIGRATION_0001: &str = include_str!("../../../migrations/usage_logs/0001_init.sql");

#[derive(Debug, Error)]
pub enum MeterError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ipc error: {0}")]
    Ipc(String),
    #[error("internal lock poisoned")]
    Lock,
}

#[derive(Debug, Clone, Deserialize)]
struct SettledHopPayload {
    account_id: String,
    ancestor_path: String,
    buy_cost_nano: i64,
    sell_price_nano: i64,
    margin_nano: i64,
}

#[derive(Debug, Clone, Deserialize)]
struct UsageSettledPayload {
    request_id: String,
    virtual_key_id: String,
    upstream_slot_id: String,
    provider_kind: String,
    #[serde(default)]
    upstream_generation_id: Option<String>,
    requested_model: String,
    served_model: String,
    fallback_mode: String,
    #[serde(default)]
    is_fallback: bool,
    #[serde(default)]
    price_version_id: Option<String>,
    input_tokens: u64,
    output_tokens: u64,
    #[serde(default)]
    cached_read_tokens: u64,
    #[serde(default)]
    cache_write_tokens: u64,
    #[serde(default)]
    reasoning_tokens: u64,
    upstream_cost_nano: i64,
    #[serde(default)]
    ttft_ms: Option<u64>,
    #[serde(default)]
    total_ms: Option<u64>,
    #[serde(default)]
    disconnected_early: bool,
    #[serde(default)]
    hops: Vec<SettledHopPayload>,
    created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BalanceSnapshotRequest {
    pub upstream_slot_id: String,
    pub opening_balance_nano: NanoUsd,
    pub reported_balance_nano: NanoUsd,
    pub drift_threshold_nano: NanoUsd,
    #[serde(default)]
    pub now_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalanceSnapshotResult {
    pub upstream_slot_id: String,
    pub internal_spend_nano: NanoUsd,
    pub expected_balance_nano: NanoUsd,
    pub reported_balance_nano: NanoUsd,
    pub drift_nano: NanoUsd,
    pub alert_required: bool,
}

pub struct MeterEngine {
    db: Mutex<Connection>,
    ipc_seq: AtomicU64,
}

impl MeterEngine {
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self, MeterError> {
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
             PRAGMA busy_timeout = 5000;",
        )?;
        run_migrations(&conn)?;
        Ok(Self {
            db: Mutex::new(conn),
            ipc_seq: AtomicU64::new(1),
        })
    }

    /// Idempotently ingests a `usage_settled` outbox event into BOTH independent metering tables (`INV-M1`).
    pub fn ingest_outbox_event(&self, ev: &OutboxEventRecord) -> Result<bool, MeterError> {
        if ev.event_type != "usage_settled" {
            return Ok(false);
        }
        let parsed: UsageSettledPayload = serde_json::from_str(&ev.payload_json)?;
        let mut conn = self.db.lock().map_err(|_| MeterError::Lock)?;
        let tx = conn.transaction()?;

        let inserted = tx.execute(
            "INSERT OR IGNORE INTO upstream_meter_events
             (request_id, upstream_slot_id, provider_kind, upstream_generation_id, requested_model,
              served_model, fallback_mode, is_fallback, price_version_id, input_tokens, output_tokens,
              cached_read_tokens, cache_write_tokens, reasoning_tokens, upstream_cost_nano, ttft_ms,
              total_ms, disconnected_early, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19)",
            params![
                parsed.request_id,
                parsed.upstream_slot_id,
                parsed.provider_kind,
                parsed.upstream_generation_id,
                parsed.requested_model,
                parsed.served_model,
                parsed.fallback_mode,
                i64::from(parsed.is_fallback),
                parsed.price_version_id,
                i64::try_from(parsed.input_tokens).unwrap_or(i64::MAX),
                i64::try_from(parsed.output_tokens).unwrap_or(i64::MAX),
                i64::try_from(parsed.cached_read_tokens).unwrap_or(i64::MAX),
                i64::try_from(parsed.cache_write_tokens).unwrap_or(i64::MAX),
                i64::try_from(parsed.reasoning_tokens).unwrap_or(i64::MAX),
                parsed.upstream_cost_nano,
                parsed.ttft_ms.map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
                parsed.total_ms.map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
                i64::from(parsed.disconnected_early),
                parsed.created_at,
            ],
        )?;

        for hop in &parsed.hops {
            tx.execute(
                "INSERT OR IGNORE INTO downstream_usage_logs
                 (request_id, account_id, ancestor_path, virtual_key_id, served_model, price_version_id,
                  input_tokens, output_tokens, buy_cost_nano, sell_price_nano, margin_nano, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    parsed.request_id,
                    hop.account_id,
                    hop.ancestor_path,
                    parsed.virtual_key_id,
                    parsed.served_model,
                    parsed.price_version_id,
                    i64::try_from(parsed.input_tokens).unwrap_or(i64::MAX),
                    i64::try_from(parsed.output_tokens).unwrap_or(i64::MAX),
                    hop.buy_cost_nano,
                    hop.sell_price_nano,
                    hop.margin_nano,
                    parsed.created_at,
                ],
            )?;
        }

        tx.commit()?;
        Ok(inserted > 0)
    }

    /// Queries aggregated usage summary respecting strict subtree isolation (`INV-M2`) or upstream slot scope.
    pub fn query_summary(
        &self,
        req: &MeterQueryRequest,
    ) -> Result<MeterSummaryResponse, MeterError> {
        let conn = self.db.lock().map_err(|_| MeterError::Lock)?;
        let since = req.since_ms.unwrap_or(i64::MIN);
        let until = req.until_ms.unwrap_or(i64::MAX);

        if let Some(ref slot_id) = req.upstream_slot_id {
            let (cnt, inp, outp, cost): (i64, i64, i64, i64) = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0),
                        COALESCE(SUM(upstream_cost_nano), 0)
                 FROM upstream_meter_events
                 WHERE upstream_slot_id = ?1 AND created_at >= ?2 AND created_at <= ?3",
                params![slot_id, since, until],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            return Ok(MeterSummaryResponse {
                request_count: u64::try_from(cnt).unwrap_or(0),
                input_tokens: u64::try_from(inp).unwrap_or(0),
                output_tokens: u64::try_from(outp).unwrap_or(0),
                upstream_cost_nano: NanoUsd::new(cost),
                downstream_sell_nano: NanoUsd::ZERO,
                margin_nano: NanoUsd::ZERO,
            });
        }

        let row_summary: (i64, i64, i64, i64, i64, i64);
        if let Some(ref account_id) = req.account_id {
            row_summary = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0),
                        COALESCE(SUM(buy_cost_nano), 0), COALESCE(SUM(sell_price_nano), 0),
                        COALESCE(SUM(margin_nano), 0)
                 FROM downstream_usage_logs
                 WHERE account_id = ?1 AND created_at >= ?2 AND created_at <= ?3",
                params![account_id, since, until],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )?;
        } else if let Some(ref prefix) = req.ancestor_prefix {
            let pattern = format!("{prefix}%");
            row_summary = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0),
                        COALESCE(SUM(buy_cost_nano), 0), COALESCE(SUM(sell_price_nano), 0),
                        COALESCE(SUM(margin_nano), 0)
                 FROM downstream_usage_logs
                 WHERE ancestor_path LIKE ?1 AND created_at >= ?2 AND created_at <= ?3",
                params![pattern, since, until],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )?;
        } else {
            row_summary = conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0),
                        COALESCE(SUM(buy_cost_nano), 0), COALESCE(SUM(sell_price_nano), 0),
                        COALESCE(SUM(margin_nano), 0)
                 FROM downstream_usage_logs
                 WHERE created_at >= ?1 AND created_at <= ?2",
                params![since, until],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )?;
        }
        let (cnt, inp, outp, buy, sell, margin) = row_summary;

        Ok(MeterSummaryResponse {
            request_count: u64::try_from(cnt).unwrap_or(0),
            input_tokens: u64::try_from(inp).unwrap_or(0),
            output_tokens: u64::try_from(outp).unwrap_or(0),
            upstream_cost_nano: NanoUsd::new(buy),
            downstream_sell_nano: NanoUsd::new(sell),
            margin_nano: NanoUsd::new(margin),
        })
    }

    /// Exports CSV-injection-safe downstream usage rows for invoicing & offline settlement.
    pub fn export_csv(&self, req: &MeterQueryRequest) -> Result<String, MeterError> {
        let conn = self.db.lock().map_err(|_| MeterError::Lock)?;
        let since = req.since_ms.unwrap_or(i64::MIN);
        let until = req.until_ms.unwrap_or(i64::MAX);
        let limit = i64::from(if req.limit == 0 {
            1000
        } else {
            req.limit.min(50_000)
        });

        let mut csv = String::from(
            "request_id,account_id,served_model,input_tokens,output_tokens,buy_cost_nano,sell_price_nano,margin_nano,created_at\n",
        );

        let mut stmt = conn.prepare(
            "SELECT request_id, account_id, served_model, input_tokens, output_tokens,
                    buy_cost_nano, sell_price_nano, margin_nano, created_at
             FROM downstream_usage_logs
             WHERE (?1 IS NULL OR account_id = ?1)
               AND (?2 IS NULL OR ancestor_path LIKE ?2)
               AND created_at >= ?3 AND created_at <= ?4
             ORDER BY created_at ASC
             LIMIT ?5",
        )?;
        let like_pat = req.ancestor_prefix.as_ref().map(|p| format!("{p}%"));
        let rows = stmt.query_map(
            params![req.account_id, like_pat, since, until, limit],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, i64>(6)?,
                    r.get::<_, i64>(7)?,
                    r.get::<_, i64>(8)?,
                ))
            },
        )?;

        for row in rows {
            let (rid, acc, model, inp, outp, buy, sell, margin, ts) = row?;
            csv.push_str(&format!(
                "{},{},{},{inp},{outp},{buy},{sell},{margin},{ts}\n",
                csv_safe(&rid),
                csv_safe(&acc),
                csv_safe(&model),
            ));
        }
        Ok(csv)
    }

    /// Admin-only upstream balance drift reconciliation (`DEC-015`).
    pub fn record_balance_snapshot(
        &self,
        req: &BalanceSnapshotRequest,
    ) -> Result<BalanceSnapshotResult, MeterError> {
        let now = req.now_ms.unwrap_or_else(now_epoch_ms);
        let conn = self.db.lock().map_err(|_| MeterError::Lock)?;
        let internal_spend: i64 = conn.query_row(
            "SELECT COALESCE(SUM(upstream_cost_nano), 0)
             FROM upstream_meter_events WHERE upstream_slot_id = ?1",
            params![req.upstream_slot_id],
            |r| r.get(0),
        )?;
        let expected = req
            .opening_balance_nano
            .raw()
            .saturating_sub(internal_spend);
        let drift = req.reported_balance_nano.raw().saturating_sub(expected);

        conn.execute(
            "INSERT INTO upstream_balance_snapshots
             (upstream_slot_id, reported_balance_nano, internal_spend_nano, drift_nano, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                req.upstream_slot_id,
                req.reported_balance_nano.raw(),
                internal_spend,
                drift,
                now,
            ],
        )?;

        Ok(BalanceSnapshotResult {
            upstream_slot_id: req.upstream_slot_id.clone(),
            internal_spend_nano: NanoUsd::new(internal_spend),
            expected_balance_nano: NanoUsd::new(expected),
            reported_balance_nano: req.reported_balance_nano,
            drift_nano: NanoUsd::new(drift),
            alert_required: drift.saturating_abs()
                > req.drift_threshold_nano.raw().saturating_abs(),
        })
    }

    /// Drains one batch of `meter` events from `ledger-ctrl.sock` and advances ack cursor.
    pub async fn drain_once(&self, ledger_ctrl: &IpcClient) -> Result<usize, MeterError> {
        let after_seq = {
            let conn = self.db.lock().map_err(|_| MeterError::Lock)?;
            conn.query_row(
                "SELECT last_processed_seq FROM meter_cursor_state WHERE consumer_name = 'brainy-meter'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0)
        };

        let pull_payload = serde_json::to_value(OutboxPullRequest {
            consumer_name: "brainy-meter".into(),
            topic: Some("meter".into()),
            after_seq,
            limit: 100,
        })?;
        let resp = ledger_ctrl
            .call(&IpcRequest::new(
                self.ipc_seq.fetch_add(1, Ordering::Relaxed),
                RequestId::new_v7(),
                "brainy-meter",
                "outbox.pull",
                pull_payload,
            ))
            .await
            .map_err(|e| MeterError::Ipc(e.to_string()))?;
        if !resp.ok {
            return Err(MeterError::Ipc("outbox.pull failed".into()));
        }
        let pulled: OutboxPullResponse =
            serde_json::from_value(resp.payload.unwrap_or(Value::Null))?;
        if pulled.events.is_empty() {
            return Ok(0);
        }

        let mut last_seq = after_seq;
        for ev in &pulled.events {
            let _ = self.ingest_outbox_event(ev)?;
            last_seq = last_seq.max(ev.seq);
        }

        let ack_payload = serde_json::to_value(OutboxAckRequest {
            consumer_name: "brainy-meter".into(),
            last_acked_seq: last_seq,
        })?;
        let _ = ledger_ctrl
            .call(&IpcRequest::new(
                self.ipc_seq.fetch_add(1, Ordering::Relaxed),
                RequestId::new_v7(),
                "brainy-meter",
                "outbox.ack",
                ack_payload,
            ))
            .await
            .map_err(|e| MeterError::Ipc(e.to_string()))?;

        let conn = self.db.lock().map_err(|_| MeterError::Lock)?;
        conn.execute(
            "INSERT INTO meter_cursor_state (consumer_name, last_processed_seq, updated_at)
             VALUES ('brainy-meter', ?1, ?2)
             ON CONFLICT(consumer_name) DO UPDATE SET last_processed_seq = excluded.last_processed_seq, updated_at = excluded.updated_at",
            params![last_seq, now_epoch_ms()],
        )?;
        Ok(pulled.events.len())
    }

    pub async fn emit_drift_alert(
        &self,
        notify_ctrl: &IpcClient,
        snap: &BalanceSnapshotResult,
    ) -> Result<(), MeterError> {
        let req_id = RequestId::new_v7();
        let payload = serde_json::to_value(NotifyDispatchRequest {
            request_id: req_id,
            event_type: "upstream_drift".into(),
            dedup_key: format!("drift:{}", snap.upstream_slot_id),
            recipients: vec!["admin@brainyrouter.local".into()],
            webhook_urls: Vec::new(),
            subject: format!("Upstream balance drift on slot {}", snap.upstream_slot_id),
            body: format!(
                "Slot {} drift = {} nano-USD (expected {}, reported {}).",
                snap.upstream_slot_id,
                snap.drift_nano.raw(),
                snap.expected_balance_nano.raw(),
                snap.reported_balance_nano.raw(),
            ),
            payload: serde_json::to_value(snap)?,
        })?;
        let _ = notify_ctrl
            .call(&IpcRequest::new(
                self.ipc_seq.fetch_add(1, Ordering::Relaxed),
                req_id,
                "brainy-meter",
                "notify.dispatch",
                payload,
            ))
            .await
            .map_err(|e| MeterError::Ipc(e.to_string()))?;
        Ok(())
    }

    pub fn handle_ctrl_request(&self, req: IpcRequest) -> IpcResponse {
        let id = req.id;
        let rid = req.request_id;
        match req.op.as_str() {
            "meter.query_summary" => {
                let parsed: MeterQueryRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.query_summary(&parsed) {
                    Ok(s) => ok_json(id, rid, s),
                    Err(e) => IpcResponse::err(id, rid, "meter_error", e.to_string(), false),
                }
            }
            "meter.export_csv" => {
                let parsed: MeterQueryRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.export_csv(&parsed) {
                    Ok(csv) => IpcResponse::ok(id, rid, json!({ "csv": csv })),
                    Err(e) => IpcResponse::err(id, rid, "meter_error", e.to_string(), false),
                }
            }
            "meter.record_balance_snapshot" => {
                let parsed: BalanceSnapshotRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.record_balance_snapshot(&parsed) {
                    Ok(snap) => ok_json(id, rid, snap),
                    Err(e) => IpcResponse::err(id, rid, "meter_error", e.to_string(), false),
                }
            }
            other => IpcResponse::err(
                id,
                rid,
                "unsupported_op",
                format!("unknown meter-ctrl op '{other}'"),
                false,
            ),
        }
    }
}

fn run_migrations(conn: &Connection) -> Result<(), MeterError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version INTEGER PRIMARY KEY,
             applied_at INTEGER NOT NULL
         );",
    )?;
    let applied: Option<i64> = conn
        .query_row(
            "SELECT version FROM schema_migrations WHERE version = 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if applied.is_none() {
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(MIGRATION_0001)?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (1, strftime('%s','now') * 1000)",
            [],
        )?;
        tx.commit()?;
    }
    Ok(())
}

fn csv_safe(val: &str) -> String {
    let needs_prefix = val
        .chars()
        .next()
        .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@'));
    let escaped = val.replace('"', "\"\"");
    if needs_prefix || escaped.contains(',') || escaped.contains('"') || escaped.contains('\n') {
        if needs_prefix {
            format!("\"'{escaped}\"")
        } else {
            format!("\"{escaped}\"")
        }
    } else {
        escaped
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn ok_json<T: Serialize>(id: u64, rid: RequestId, value: T) -> IpcResponse {
    match serde_json::to_value(value) {
        Ok(v) => IpcResponse::ok(id, rid, v),
        Err(e) => IpcResponse::err(id, rid, "codec_error", e.to_string(), false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_event(
        req_id: &str,
        slot: &str,
        acc: &str,
        ancestor_path: &str,
        up_cost: i64,
        sell: i64,
    ) -> OutboxEventRecord {
        OutboxEventRecord {
            seq: 1,
            topic: "meter".into(),
            event_type: "usage_settled".into(),
            request_id: req_id.into(),
            payload_json: json!({
                "request_id": req_id,
                "virtual_key_id": "vk_1",
                "upstream_slot_id": slot,
                "provider_kind": "tencent_tokenhub",
                "requested_model": "deepseek-v3.2",
                "served_model": "deepseek-v3.2",
                "fallback_mode": "auto",
                "is_fallback": false,
                "price_version_id": "pv-tc-1",
                "input_tokens": 1000,
                "output_tokens": 500,
                "upstream_cost_nano": up_cost,
                "hops": [
                    {
                        "account_id": acc,
                        "ancestor_path": ancestor_path,
                        "buy_cost_nano": up_cost,
                        "sell_price_nano": sell,
                        "margin_nano": sell - up_cost
                    }
                ],
                "created_at": 1_798_243_200_000_i64
            })
            .to_string(),
            created_at: 1_798_243_200_000,
        }
    }

    #[test]
    fn two_sided_independence_subtree_isolation_drift_and_csv_escape() {
        let dir = std::env::temp_dir().join(format!("brainy-meter-{}", RequestId::new_v7()));
        let db = dir.join("usage_logs.db");

        // Re-opening proves migration idempotency.
        let _ = MeterEngine::open(&db).unwrap();
        let meter = MeterEngine::open(&db).unwrap();

        let ev_a = sample_event(
            "req-1",
            "tc-1",
            "user_a",
            "/root/res_a/user_a/",
            1_000,
            1_500,
        );
        let ev_b = sample_event(
            "req-2",
            "tc-1",
            "=evil_b",
            "/root/res_b/=evil_b/",
            2_000,
            3_000,
        );
        assert!(meter.ingest_outbox_event(&ev_a).unwrap());
        // Duplicate ingest is idempotent!
        assert!(!meter.ingest_outbox_event(&ev_a).unwrap());
        assert!(meter.ingest_outbox_event(&ev_b).unwrap());

        // INV-M1: Upstream slot meter tracks raw upstream cost (1000 + 2000 = 3000), independent of marked-up sell (4500)!
        let up = meter
            .query_summary(&MeterQueryRequest {
                account_id: None,
                ancestor_prefix: None,
                upstream_slot_id: Some("tc-1".into()),
                since_ms: None,
                until_ms: None,
                limit: 0,
            })
            .unwrap();
        assert_eq!(up.request_count, 2);
        assert_eq!(up.upstream_cost_nano, NanoUsd::new(3_000));

        // INV-M2: Reseller A subtree query sees ONLY Reseller A's subtree (never Reseller B)!
        let sub_a = meter
            .query_summary(&MeterQueryRequest {
                account_id: None,
                ancestor_prefix: Some("/root/res_a/".into()),
                upstream_slot_id: None,
                since_ms: None,
                until_ms: None,
                limit: 0,
            })
            .unwrap();
        assert_eq!(sub_a.request_count, 1);
        assert_eq!(sub_a.downstream_sell_nano, NanoUsd::new(1_500));
        assert_eq!(sub_a.margin_nano, NanoUsd::new(500));

        // DEC-015 Drift check: opening 100_000 - spend 3_000 = expected 97_000; provider reports 90_000 -> drift -7_000 > threshold 1_000!
        let snap = meter
            .record_balance_snapshot(&BalanceSnapshotRequest {
                upstream_slot_id: "tc-1".into(),
                opening_balance_nano: NanoUsd::new(100_000),
                reported_balance_nano: NanoUsd::new(90_000),
                drift_threshold_nano: NanoUsd::new(1_000),
                now_ms: Some(1_798_243_300_000),
            })
            .unwrap();
        assert_eq!(snap.drift_nano, NanoUsd::new(-7_000));
        assert!(snap.alert_required);

        // CSV injection safety: account starting with '=' is quoted & prefixed with '\''!
        let csv = meter
            .export_csv(&MeterQueryRequest {
                account_id: None,
                ancestor_prefix: Some("/root/res_b/".into()),
                upstream_slot_id: None,
                since_ms: None,
                until_ms: None,
                limit: 100,
            })
            .unwrap();
        assert!(csv.contains("\"'=evil_b\""));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
