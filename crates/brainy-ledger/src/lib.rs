// AI Context & Invariants
// Role: Layer-2 deterministic single-writer LedgerEngine, concurrent WAL reader, async sequencer actor, and IPC handlers.
// Pre: All money in i64 USD nano-dollars; every mutation carries a UUIDv7 request_id; no f32/f64 arithmetic.
// Post: Atomically enforces N-level prepaid waterfall, effective-dated rate cards, TTL reservations, escrowed vouchers, and outbox events.
// Invariants: INV-L1..L8, C-05 (deny float_arithmetic), DEC-016 (dual-recipient alerts), DEC-033 (BLAKE3 hash chain + stream_entries).

#![deny(clippy::float_arithmetic)]

pub mod catalog;
pub mod db;

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use brainy_ipc::messages::{
    AncestorPriceHop, BalanceQueryRequest, BalanceQueryResponse, CreateAccountRequest,
    CreateVirtualKeyRequest, CreateVirtualKeyResponse, CreditExternalRequest, DeprecateSkuRequest,
    DeprecateSkuResponse, ExternalLedgerOpResponse, GetResellerSettingsRequest, HopCharge,
    LedgerEntryRecord, LedgerSkuRecord, ListLedgerSkusResponse, ListResellerCatalogRequest,
    ListResellerCatalogResponse, OutboxAckRequest, OutboxEventRecord, OutboxPullRequest,
    OutboxPullResponse, PreflightPermit, PreflightRequest, RefundRequest, ResellerCatalogItemDto,
    ResellerCatalogSettingsDto, SetAccountStatusRequest, SetCanAliasModelsRequest,
    SetVirtualKeyStatusRequest, SettleReceipt, SettleRequest, StreamEntriesRequest,
    StreamEntriesResponse, SupplyPriceEntry, SyncSupplyScheduleRequest, SyncSupplyScheduleResponse,
    UpdateResellerSettingsRequest, UpsertLedgerSkuRequest, UpsertResellerSkuRequest,
};
use brainy_ipc::{IpcRequest, IpcResponse};
use brainy_types::{
    EndpointKind, FallbackMode, MAX_RESELLER_DEPTH, MappingMode, MathError, NanoUsd, NodeStatus,
    RequestId,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};

use crate::catalog::SkuPreflightLookup;
use crate::db::{
    DbError, append_ledger_entry, from_hex, open_reader, open_writer, to_hex,
    verify_ledger_integrity,
};

const DEFAULT_RESERVATION_TTL_MS: i64 = 120_000;
const RATE_WINDOW_MS: i64 = 60_000;

/// Injectable time source for deterministic midnight cutover & TTL tests (`DEC-034`, `DEC-035`).
pub trait LedgerClock: Send + Sync {
    fn now_ms(&self) -> i64;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl LedgerClock for SystemClock {
    fn now_ms(&self) -> i64 {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
    }
}

#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("database error: {0}")]
    Db(#[from] DbError),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("fixed-point math error: {0}")]
    Math(#[from] MathError),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict or invariant violation: {0}")]
    Conflict(String),
    #[error("insufficient balance")]
    InsufficientBalance,
}

#[derive(Debug, Clone)]
pub struct NewAccount {
    pub id: String,
    pub parent_id: Option<String>,
    pub role: String,
    pub email: String,
    pub password_hash: String,
    pub low_balance_alert_nano: NanoUsd,
}

#[derive(Debug, Clone)]
pub struct NewProduct {
    pub id: String,
    pub name: String,
    pub mapping_mode: MappingMode,
    pub allows_stateful: bool,
    pub allows_child_keys: bool,
    pub default_pool_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewVirtualKey {
    pub id: String,
    pub account_id: String,
    pub parent_key_id: Option<String>,
    pub product_id: String,
    pub raw_key: String,
    pub name: String,
    pub fallback_mode: FallbackMode,
    pub pinned_slot_id: Option<String>,
    pub credit_limit_nano: Option<NanoUsd>,
    pub max_child_keys: u32,
    pub rpm_limit: Option<u32>,
    pub tpm_limit: Option<u64>,
    pub max_concurrency: u32,
    pub max_tokens_cap: Option<u64>,
    pub allowed_models: Option<Vec<String>>,
    pub allowed_ips: Option<Vec<String>>,
    pub expires_at_ms: Option<i64>,
}

#[derive(Debug, Clone)]
pub(crate) struct AccountRow {
    pub id: String,
    pub parent_id: Option<String>,
    pub role: String,
    pub status: NodeStatus,
    pub balance_nano: i64,
    pub reserved_nano: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReservedAccountHold {
    account_id: String,
    reserved_nano: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FrozenPriceSnapshot {
    price_version_id: String,
    cache_read_ratio_bps: u32,
    cache_write_ratio_bps: u32,
    reasoning_output_ratio_bps: u32,
    ancestor_chain: Vec<AncestorPriceHop>,
    fallback_mode: FallbackMode,
}

#[derive(Default)]
struct KeyRuntimeState {
    active_leases: BTreeMap<String, i64>, // lease_id -> expires_at_ms
    rpm_window: VecDeque<i64>,
    tpm_window: VecDeque<(i64, u64)>,
}

/// Computes keyed 32-byte `BLAKE3` hash of a virtual API key or voucher code (`DEC-032`).
#[must_use]
pub fn hash_secret_with_pepper(pepper: &[u8; 32], raw: &str) -> [u8; 32] {
    *blake3::keyed_hash(pepper, raw.as_bytes()).as_bytes()
}

/// Core single-writer deterministic Ledger Engine.
pub struct LedgerEngine {
    db_path: PathBuf,
    writer: Connection,
    pepper: [u8; 32],
    clock: Arc<dyn LedgerClock>,
    runtime_limits: BTreeMap<String, KeyRuntimeState>,
}

impl LedgerEngine {
    pub fn open(
        db_path: impl Into<PathBuf>,
        pepper: [u8; 32],
        clock: Arc<dyn LedgerClock>,
    ) -> Result<Self, LedgerError> {
        let db_path = db_path.into();
        let writer = open_writer(&db_path)?;
        Ok(Self {
            db_path,
            writer,
            pepper,
            clock,
            runtime_limits: BTreeMap::new(),
        })
    }

    #[must_use]
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn open_concurrent_reader(&self) -> Result<Connection, LedgerError> {
        Ok(open_reader(&self.db_path)?)
    }

    pub fn verify_integrity(&self) -> Result<usize, LedgerError> {
        Ok(verify_ledger_integrity(&self.writer)?)
    }

    pub fn checkpoint_wal(&self) -> Result<(), LedgerError> {
        self.writer
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
    }

    /// Creates an account in the N-level recursive tree enforcing cycle prevention & `depth <= 64`.
    pub fn create_account(&mut self, acc: NewAccount) -> Result<(), LedgerError> {
        let now = self.clock.now_ms();
        let (depth, ancestor_path) = match &acc.parent_id {
            None => (0_u8, format!("/{}/", acc.id)),
            Some(pid) => {
                if pid == &acc.id {
                    return Err(LedgerError::Conflict("account cycle detected".into()));
                }
                let (parent_depth, parent_path): (u8, String) = self
                    .writer
                    .query_row(
                        "SELECT depth, ancestor_path FROM accounts WHERE id = ?1",
                        params![pid],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?
                    .ok_or_else(|| LedgerError::NotFound(format!("parent account {pid}")))?;
                let next_depth = parent_depth.saturating_add(1);
                if next_depth > MAX_RESELLER_DEPTH {
                    return Err(LedgerError::Conflict(format!(
                        "max reseller nesting depth ({MAX_RESELLER_DEPTH}) exceeded"
                    )));
                }
                (next_depth, format!("{parent_path}{}/", acc.id))
            }
        };

        self.writer.execute(
            "INSERT INTO accounts
             (id, parent_id, role, email, password_hash, status, balance_nano, reserved_nano, escrowed_nano, low_balance_alert_nano, depth, ancestor_path, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'active', 0, 0, 0, ?6, ?7, ?8, ?9, ?9)",
            params![
                acc.id,
                acc.parent_id,
                acc.role,
                acc.email,
                acc.password_hash,
                acc.low_balance_alert_nano.raw(),
                depth,
                ancestor_path,
                now
            ],
        )?;
        Ok(())
    }

    pub fn set_account_status(
        &mut self,
        account_id: &str,
        status: NodeStatus,
    ) -> Result<(), LedgerError> {
        let now = self.clock.now_ms();
        let updated = self.writer.execute(
            "UPDATE accounts SET status = ?1, updated_at = ?2 WHERE id = ?3",
            params![status_to_str(status), now, account_id],
        )?;
        if updated == 0 {
            return Err(LedgerError::NotFound(format!("account {account_id}")));
        }
        Ok(())
    }

    pub fn create_product(&mut self, p: NewProduct) -> Result<(), LedgerError> {
        // DEC-005 invariant: stateful products MUST be Dedicated 1:1 with child keys disallowed.
        if p.allows_stateful
            && (p.mapping_mode != MappingMode::Dedicated1To1 || p.allows_child_keys)
        {
            return Err(LedgerError::Conflict(
                "stateful product requires dedicated_1_to_1 mapping_mode and allows_child_keys = false"
                    .into(),
            ));
        }
        let now = self.clock.now_ms();
        self.writer.execute(
            "INSERT INTO products (id, name, mapping_mode, allows_stateful, allows_child_keys, default_pool_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                p.id,
                p.name,
                mapping_to_str(p.mapping_mode),
                i64::from(p.allows_stateful),
                i64::from(p.allows_child_keys),
                p.default_pool_id,
                now
            ],
        )?;
        Ok(())
    }

    pub fn create_virtual_key(&mut self, k: NewVirtualKey) -> Result<[u8; 32], LedgerError> {
        let now = self.clock.now_ms();
        let (allows_child_keys, mapping_mode): (i64, String) = self
            .writer
            .query_row(
                "SELECT allows_child_keys, mapping_mode FROM products WHERE id = ?1",
                params![k.product_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("product {}", k.product_id)))?;

        if let Some(ref parent_key_id) = k.parent_key_id {
            if allows_child_keys == 0 || mapping_mode == "dedicated_1_to_1" {
                return Err(LedgerError::Conflict(
                    "child key creation is forbidden on this product".into(),
                ));
            }
            let max_children: i64 = self
                .writer
                .query_row(
                    "SELECT max_child_keys FROM virtual_keys WHERE id = ?1",
                    params![parent_key_id],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or_else(|| LedgerError::NotFound(format!("parent key {parent_key_id}")))?;
            let current_children: i64 = self.writer.query_row(
                "SELECT COUNT(*) FROM virtual_keys WHERE parent_key_id = ?1 AND status != 'revoked'",
                params![parent_key_id],
                |r| r.get(0),
            )?;
            if current_children >= max_children {
                return Err(LedgerError::Conflict("max_child_keys limit reached".into()));
            }
        }

        let key_hash = hash_secret_with_pepper(&self.pepper, &k.raw_key);
        let key_prefix: String = k.raw_key.chars().take(10).collect();
        let allowed_models_json = k
            .allowed_models
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let allowed_ips_json = k
            .allowed_ips
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;

        self.writer.execute(
            "INSERT INTO virtual_keys
             (id, account_id, parent_key_id, product_id, access_mode, key_prefix, key_hash, name, status, fallback_mode,
              pinned_slot_id, credit_limit_nano, used_credit_nano, max_child_keys, rpm_limit, tpm_limit,
              max_concurrency, max_tokens_cap, allowed_models_json, allowed_ips_json, expires_at, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'active', ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?20)",
            params![
                k.id,
                k.account_id,
                k.parent_key_id,
                k.product_id,
                mapping_mode,
                key_prefix,
                key_hash.as_slice(),
                k.name,
                fallback_to_str(k.fallback_mode),
                k.pinned_slot_id,
                k.credit_limit_nano.map(NanoUsd::raw),
                i64::from(k.max_child_keys),
                k.rpm_limit.map(i64::from),
                k.tpm_limit.and_then(|v| i64::try_from(v).ok()),
                i64::from(k.max_concurrency.max(1)),
                k.max_tokens_cap.and_then(|v| i64::try_from(v).ok()),
                allowed_models_json,
                allowed_ips_json,
                k.expires_at_ms,
                now
            ],
        )?;
        Ok(key_hash)
    }

    /// Creates a virtual key from the live control-plane CRUD request (`DEC-003`, `DEC-005`, `DEC-039`).
    /// Enforces that `fallback_mode` selection is only for end-users (`role = 'user'`).
    pub fn create_virtual_key_v2(
        &mut self,
        req: &CreateVirtualKeyRequest,
    ) -> Result<CreateVirtualKeyResponse, LedgerError> {
        let role: String = self
            .writer
            .query_row(
                "SELECT role FROM accounts WHERE id = ?1",
                params![req.account_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("account {}", req.account_id)))?;

        if role != "user" && req.fallback_mode != FallbackMode::Strict {
            return Err(LedgerError::Conflict(
                "fallback_mode (auto/no_fail) may only be configured on end-user (role=user) API keys"
                    .into(),
            ));
        }

        if req.access_mode == MappingMode::Dedicated1To1
            && req
                .pinned_slot_id
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
        {
            return Err(LedgerError::InvalidArgument(
                "dedicated_1_to_1 virtual key requires pinned_slot_id".into(),
            ));
        }

        let product_id = req.product_id.clone().unwrap_or_else(|| {
            match req.access_mode {
                MappingMode::Pooled1ToMany => "sku_pooled_1_to_many",
                MappingMode::Dedicated1To1 => "sku_dedicated_1_to_1",
            }
            .to_string()
        });
        let key_prefix: String = req.raw_key.chars().take(10).collect();

        let _ = self.create_virtual_key(NewVirtualKey {
            id: req.id.clone(),
            account_id: req.account_id.clone(),
            parent_key_id: req.parent_key_id.clone(),
            product_id,
            raw_key: req.raw_key.clone(),
            name: req.name.clone(),
            fallback_mode: req.fallback_mode,
            pinned_slot_id: req.pinned_slot_id.clone(),
            credit_limit_nano: req.credit_limit_nano,
            max_child_keys: req.max_child_keys,
            rpm_limit: req.rpm_limit,
            tpm_limit: req.tpm_limit,
            max_concurrency: req.max_concurrency,
            max_tokens_cap: req.max_tokens_cap,
            allowed_models: req.allowed_models.clone(),
            allowed_ips: req.allowed_ips.clone(),
            expires_at_ms: req.expires_at_ms,
        })?;

        Ok(CreateVirtualKeyResponse {
            id: req.id.clone(),
            key_prefix,
            access_mode: req.access_mode,
            fallback_mode: req.fallback_mode,
        })
    }

    pub fn upsert_sku(
        &mut self,
        req: &UpsertLedgerSkuRequest,
    ) -> Result<LedgerSkuRecord, LedgerError> {
        let now = self.clock.now_ms();
        catalog::upsert_sku(&mut self.writer, req, now)
    }

    pub fn deprecate_sku(
        &mut self,
        req: &DeprecateSkuRequest,
    ) -> Result<DeprecateSkuResponse, LedgerError> {
        let now = self.clock.now_ms();
        catalog::deprecate_and_replace_sku(&mut self.writer, req, now)
    }

    pub fn list_skus(&self) -> Result<Vec<LedgerSkuRecord>, LedgerError> {
        catalog::list_skus(&self.writer)
    }

    pub fn get_reseller_settings(
        &self,
        account_id: &str,
    ) -> Result<ResellerCatalogSettingsDto, LedgerError> {
        catalog::get_reseller_settings(&self.writer, account_id)
    }

    pub fn update_reseller_settings(
        &mut self,
        req: &UpdateResellerSettingsRequest,
    ) -> Result<ResellerCatalogSettingsDto, LedgerError> {
        let now = self.clock.now_ms();
        catalog::update_reseller_settings(&mut self.writer, req, now)
    }

    pub fn set_can_alias_models(
        &mut self,
        account_id: &str,
        can_alias_models: bool,
    ) -> Result<(), LedgerError> {
        let now = self.clock.now_ms();
        catalog::set_can_alias_models(&mut self.writer, account_id, can_alias_models, now)
    }

    pub fn upsert_reseller_sku(
        &mut self,
        req: &UpsertResellerSkuRequest,
    ) -> Result<ResellerCatalogItemDto, LedgerError> {
        let now = self.clock.now_ms();
        catalog::upsert_reseller_sku(&mut self.writer, req, now)
    }

    pub fn list_reseller_catalog(
        &self,
        account_id: &str,
    ) -> Result<ListResellerCatalogResponse, LedgerError> {
        catalog::list_reseller_catalog(&self.writer, account_id)
    }

    pub fn set_virtual_key_status(
        &mut self,
        virtual_key_id: &str,
        status: NodeStatus,
    ) -> Result<(), LedgerError> {
        let now = self.clock.now_ms();
        let updated = self.writer.execute(
            "UPDATE virtual_keys SET status = ?1, updated_at = ?2 WHERE id = ?3",
            params![status_to_str(status), now, virtual_key_id],
        )?;
        if updated == 0 {
            return Err(LedgerError::NotFound(format!(
                "virtual key {virtual_key_id}"
            )));
        }
        Ok(())
    }

    /// Appends a new effective-dated reseller markup version (`DEC-011`, `DEC-035`).
    pub fn set_reseller_markup(
        &mut self,
        account_id: &str,
        model_id: &str,
        input_markup_bps: u32,
        output_markup_bps: u32,
        effective_from_ms: i64,
    ) -> Result<String, LedgerError> {
        let now = self.clock.now_ms();
        let id = RequestId::new_v7().to_string();
        let tx = self.writer.transaction()?;
        tx.execute(
            "UPDATE reseller_markup_versions
             SET effective_until = ?1
             WHERE account_id = ?2 AND model_id = ?3
               AND effective_from < ?1
               AND (effective_until IS NULL OR effective_until > ?1)",
            params![effective_from_ms, account_id, model_id],
        )?;
        tx.execute(
            "INSERT INTO reseller_markup_versions
             (id, account_id, model_id, input_markup_bps, output_markup_bps, effective_from, effective_until, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, ?7)",
            params![
                id,
                account_id,
                model_id,
                i64::from(input_markup_bps),
                i64::from(output_markup_bps),
                effective_from_ms,
                now
            ],
        )?;
        tx.commit()?;
        Ok(id)
    }

    /// One-way atomic push of effective-dated supply schedules from `brainy-router` (`DEC-035`).
    pub fn sync_supply_schedule(
        &mut self,
        req: &SyncSupplyScheduleRequest,
    ) -> Result<SyncSupplyScheduleResponse, LedgerError> {
        let now = self.clock.now_ms();
        let tx = self.writer.transaction()?;
        let mut applied_versions = 0_usize;
        let mut changed_models: Vec<(&SupplyPriceEntry, String)> = Vec::new();

        for entry in &req.entries {
            if entry.base_input_nano_per_1m.raw() < 0 || entry.base_output_nano_per_1m.raw() < 0 {
                return Err(LedgerError::InvalidArgument("negative supply price".into()));
            }
            tx.execute(
                "INSERT INTO models (id, display_name, lifecycle_status, enabled, updated_at)
                 VALUES (?1, ?2, 'active', 1, ?3)
                 ON CONFLICT(id) DO UPDATE SET display_name = excluded.display_name, updated_at = excluded.updated_at",
                params![entry.model_id, entry.display_name, now],
            )?;

            let exists: Option<String> = tx
                .query_row(
                    "SELECT id FROM model_price_versions WHERE id = ?1",
                    params![entry.price_version_id],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_some() {
                continue;
            }

            let provider_str = provider_to_str(entry.provider_kind);
            tx.execute(
                "UPDATE model_price_versions
                 SET effective_until = ?1
                 WHERE model_id = ?2 AND provider_kind = ?3
                   AND effective_from < ?1
                   AND (effective_until IS NULL OR effective_until > ?1)",
                params![entry.effective_from_ms, entry.model_id, provider_str],
            )?;
            tx.execute(
                "INSERT INTO model_price_versions
                 (id, model_id, provider_kind, is_primary_route, provider_currency, seller_currency,
                  manual_fx_rate_micros, base_input_nano_per_1m, base_output_nano_per_1m,
                  cache_read_ratio_bps, cache_write_ratio_bps, reasoning_output_ratio_bps,
                  effective_from, effective_until, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    entry.price_version_id,
                    entry.model_id,
                    provider_str,
                    i64::from(entry.is_primary_route),
                    entry.provider_currency,
                    entry.seller_currency,
                    entry.manual_fx_rate_micros,
                    entry.base_input_nano_per_1m.raw(),
                    entry.base_output_nano_per_1m.raw(),
                    i64::from(entry.cache_read_ratio_bps),
                    i64::from(entry.cache_write_ratio_bps),
                    i64::from(entry.reasoning_output_ratio_bps),
                    entry.effective_from_ms,
                    entry.effective_until_ms,
                    now
                ],
            )?;
            applied_versions += 1;
            if entry.is_primary_route {
                changed_models.push((entry, provider_str.to_string()));
            }
        }

        // Queue PriceChangeScheduled alerts to all active resellers (DEC-011, DEC-035).
        let mut alerts_queued = 0_usize;
        if !changed_models.is_empty() {
            let mut reseller_emails = Vec::new();
            {
                let mut stmt = tx.prepare(
                    "SELECT email FROM accounts WHERE role = 'reseller' AND status = 'active'",
                )?;
                let mut rows = stmt.query([])?;
                while let Some(r) = rows.next()? {
                    reseller_emails.push(r.get::<_, String>(0)?);
                }
            }
            if !reseller_emails.is_empty() {
                for (entry, provider) in changed_models {
                    let req_id = RequestId::new_v7().to_string();
                    let payload = json!({
                        "event_type": "price_change_scheduled",
                        "catalog_version": req.catalog_version,
                        "model_id": entry.model_id,
                        "provider": provider,
                        "price_version_id": entry.price_version_id,
                        "effective_from_ms": entry.effective_from_ms,
                        "base_input_nano_per_1m": entry.base_input_nano_per_1m.raw(),
                        "base_output_nano_per_1m": entry.base_output_nano_per_1m.raw(),
                        "recipients": reseller_emails,
                    });
                    tx.execute(
                        "INSERT INTO outbox_events (topic, event_type, request_id, payload_json, created_at)
                         VALUES ('notify', 'price_change_scheduled', ?1, ?2, ?3)",
                        params![req_id, payload.to_string(), now],
                    )?;
                    alerts_queued += 1;
                }
            }
        }

        tx.commit()?;
        Ok(SyncSupplyScheduleResponse {
            applied_versions,
            alerts_queued,
        })
    }

    /// Idempotent external credit (Stripe, manual, future blockchain deposits per `DEC-033`).
    pub fn credit_external(
        &mut self,
        req: &CreditExternalRequest,
    ) -> Result<ExternalLedgerOpResponse, LedgerError> {
        if req.amount_nano.raw() <= 0 {
            return Err(LedgerError::InvalidArgument(
                "credit amount must be > 0".into(),
            ));
        }
        let req_id_str = req.request_id.to_string();
        let tx = self.writer.transaction()?;

        if let Some((seq, balance_after, hash)) =
            find_existing_entry(&tx, &req_id_str, &req.account_id, "topup_external")?
        {
            return Ok(ExternalLedgerOpResponse {
                applied: false,
                seq,
                entry_hash_hex: to_hex(&hash),
                new_balance_nano: NanoUsd::new(balance_after),
            });
        }

        let current_bal: i64 = tx
            .query_row(
                "SELECT balance_nano FROM accounts WHERE id = ?1",
                params![req.account_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("account {}", req.account_id)))?;

        let new_bal = NanoUsd::new(current_bal).checked_add(req.amount_nano)?;
        let now = self.clock.now_ms();
        tx.execute(
            "UPDATE accounts SET balance_nano = ?1, updated_at = ?2 WHERE id = ?3",
            params![new_bal.raw(), now, req.account_id],
        )?;
        let meta = json!({ "source": req.source, "meta": req.meta }).to_string();
        let (seq, hash) = append_ledger_entry(
            &tx,
            &req_id_str,
            &req.account_id,
            "topup_external",
            req.amount_nano.raw(),
            new_bal.raw(),
            None,
            Some(&meta),
            now,
        )?;
        tx.commit()?;
        Ok(ExternalLedgerOpResponse {
            applied: true,
            seq,
            entry_hash_hex: to_hex(&hash),
            new_balance_nano: new_bal,
        })
    }

    /// Idempotent external payout debit (`DEC-033`).
    pub fn debit_payout(
        &mut self,
        req: &CreditExternalRequest,
    ) -> Result<ExternalLedgerOpResponse, LedgerError> {
        if req.amount_nano.raw() <= 0 {
            return Err(LedgerError::InvalidArgument(
                "payout amount must be > 0".into(),
            ));
        }
        let req_id_str = req.request_id.to_string();
        let tx = self.writer.transaction()?;

        if let Some((seq, balance_after, hash)) =
            find_existing_entry(&tx, &req_id_str, &req.account_id, "payout_external")?
        {
            return Ok(ExternalLedgerOpResponse {
                applied: false,
                seq,
                entry_hash_hex: to_hex(&hash),
                new_balance_nano: NanoUsd::new(balance_after),
            });
        }

        let (balance_nano, reserved_nano): (i64, i64) = tx
            .query_row(
                "SELECT balance_nano, reserved_nano FROM accounts WHERE id = ?1",
                params![req.account_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("account {}", req.account_id)))?;

        let spendable = NanoUsd::new(balance_nano).checked_sub(NanoUsd::new(reserved_nano))?;
        if spendable < req.amount_nano {
            return Err(LedgerError::InsufficientBalance);
        }
        let new_bal = NanoUsd::new(balance_nano).checked_sub(req.amount_nano)?;
        let now = self.clock.now_ms();
        tx.execute(
            "UPDATE accounts SET balance_nano = ?1, updated_at = ?2 WHERE id = ?3",
            params![new_bal.raw(), now, req.account_id],
        )?;
        let meta = json!({ "source": req.source, "meta": req.meta }).to_string();
        let (seq, hash) = append_ledger_entry(
            &tx,
            &req_id_str,
            &req.account_id,
            "payout_external",
            -req.amount_nano.raw(),
            new_bal.raw(),
            None,
            Some(&meta),
            now,
        )?;
        tx.commit()?;
        Ok(ExternalLedgerOpResponse {
            applied: true,
            seq,
            entry_hash_hex: to_hex(&hash),
            new_balance_nano: new_bal,
        })
    }

    /// Mints an escrow-backed voucher (`DEC-017`). Reseller-minted vouchers escrow immediately & scope to subtree.
    pub fn mint_voucher(
        &mut self,
        voucher_id: &str,
        raw_code: &str,
        issuer_account_id: &str,
        amount_nano: NanoUsd,
        expires_at_ms: Option<i64>,
    ) -> Result<(), LedgerError> {
        if amount_nano.raw() <= 0 {
            return Err(LedgerError::InvalidArgument(
                "voucher amount must be > 0".into(),
            ));
        }
        let now = self.clock.now_ms();
        let code_hash = hash_secret_with_pepper(&self.pepper, raw_code);
        let code_prefix: String = raw_code.chars().take(8).collect();
        let req_id = RequestId::new_v7().to_string();

        let tx = self.writer.transaction()?;
        let (role, balance_nano, reserved_nano, escrowed_nano): (String, i64, i64, i64) = tx
            .query_row(
                "SELECT role, balance_nano, reserved_nano, escrowed_nano FROM accounts WHERE id = ?1",
                params![issuer_account_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("issuer {issuer_account_id}")))?;

        let scope_subtree_root = if role == "root" {
            None
        } else {
            let spendable = NanoUsd::new(balance_nano).checked_sub(NanoUsd::new(reserved_nano))?;
            if spendable < amount_nano {
                return Err(LedgerError::InsufficientBalance);
            }
            let new_bal = NanoUsd::new(balance_nano).checked_sub(amount_nano)?;
            let new_escrow = NanoUsd::new(escrowed_nano).checked_add(amount_nano)?;
            tx.execute(
                "UPDATE accounts SET balance_nano = ?1, escrowed_nano = ?2, updated_at = ?3 WHERE id = ?4",
                params![new_bal.raw(), new_escrow.raw(), now, issuer_account_id],
            )?;
            let _ = append_ledger_entry(
                &tx,
                &req_id,
                issuer_account_id,
                "voucher_escrow",
                -amount_nano.raw(),
                new_bal.raw(),
                Some(voucher_id),
                None,
                now,
            )?;
            Some(issuer_account_id.to_string())
        };

        tx.execute(
            "INSERT INTO vouchers
             (id, code_hash, code_prefix, issuer_account_id, scope_subtree_root, amount_nano, status, expires_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7, ?8)",
            params![
                voucher_id,
                code_hash.as_slice(),
                code_prefix,
                issuer_account_id,
                scope_subtree_root,
                amount_nano.raw(),
                expires_at_ms,
                now
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn cancel_voucher(
        &mut self,
        voucher_id: &str,
        issuer_account_id: &str,
    ) -> Result<(), LedgerError> {
        let now = self.clock.now_ms();
        let req_id = RequestId::new_v7().to_string();
        let tx = self.writer.transaction()?;
        let (owner, scope, amount_nano, status): (String, Option<String>, i64, String) = tx
            .query_row(
                "SELECT issuer_account_id, scope_subtree_root, amount_nano, status FROM vouchers WHERE id = ?1",
                params![voucher_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("voucher {voucher_id}")))?;
        if owner != issuer_account_id {
            return Err(LedgerError::Conflict(
                "only voucher issuer may cancel".into(),
            ));
        }
        if status != "active" {
            return Err(LedgerError::Conflict(format!(
                "voucher is {status}, cannot cancel"
            )));
        }
        tx.execute(
            "UPDATE vouchers SET status = 'cancelled' WHERE id = ?1",
            params![voucher_id],
        )?;
        if scope.is_some() {
            let (bal, esc): (i64, i64) = tx.query_row(
                "SELECT balance_nano, escrowed_nano FROM accounts WHERE id = ?1",
                params![issuer_account_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let new_bal = NanoUsd::new(bal).checked_add(NanoUsd::new(amount_nano))?;
            let new_esc = NanoUsd::new(esc).checked_sub(NanoUsd::new(amount_nano))?;
            tx.execute(
                "UPDATE accounts SET balance_nano = ?1, escrowed_nano = ?2, updated_at = ?3 WHERE id = ?4",
                params![new_bal.raw(), new_esc.raw(), now, issuer_account_id],
            )?;
            let _ = append_ledger_entry(
                &tx,
                &req_id,
                issuer_account_id,
                "voucher_cancel",
                amount_nano,
                new_bal.raw(),
                Some(voucher_id),
                None,
                now,
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn redeem_voucher(
        &mut self,
        raw_code: &str,
        recipient_account_id: &str,
        request_id: RequestId,
    ) -> Result<NanoUsd, LedgerError> {
        let now = self.clock.now_ms();
        let code_hash = hash_secret_with_pepper(&self.pepper, raw_code);
        let tx = self.writer.transaction()?;

        let (voucher_id, issuer_id, scope_root, amount_nano, status, expires_at): (
            String,
            String,
            Option<String>,
            i64,
            String,
            Option<i64>,
        ) = tx
            .query_row(
                "SELECT id, issuer_account_id, scope_subtree_root, amount_nano, status, expires_at
                 FROM vouchers WHERE code_hash = ?1",
                params![code_hash.as_slice()],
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
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound("voucher code".into()))?;

        if status != "active" {
            return Err(LedgerError::Conflict(format!("voucher already {status}")));
        }
        if let Some(exp) = expires_at
            && now >= exp
        {
            return Err(LedgerError::Conflict("voucher expired".into()));
        }

        let (rec_bal, rec_path): (i64, String) = tx
            .query_row(
                "SELECT balance_nano, ancestor_path FROM accounts WHERE id = ?1",
                params![recipient_account_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("recipient {recipient_account_id}")))?;

        if let Some(ref subtree_root) = scope_root {
            let needle = format!("/{subtree_root}/");
            if !rec_path.contains(&needle) || recipient_account_id == subtree_root {
                return Err(LedgerError::Conflict(
                    "voucher restricted to issuer subtree".into(),
                ));
            }
            tx.execute(
                "UPDATE accounts SET escrowed_nano = escrowed_nano - ?1, updated_at = ?2 WHERE id = ?3",
                params![amount_nano, now, issuer_id],
            )?;
        }

        let new_bal = NanoUsd::new(rec_bal).checked_add(NanoUsd::new(amount_nano))?;
        tx.execute(
            "UPDATE vouchers SET status = 'redeemed', redeemed_by_id = ?1, redeemed_at = ?2 WHERE id = ?3",
            params![recipient_account_id, now, voucher_id],
        )?;
        tx.execute(
            "UPDATE accounts SET balance_nano = ?1, updated_at = ?2 WHERE id = ?3",
            params![new_bal.raw(), now, recipient_account_id],
        )?;
        let _ = append_ledger_entry(
            &tx,
            &request_id.to_string(),
            recipient_account_id,
            "voucher_redeem",
            amount_nano,
            new_bal.raw(),
            Some(&voucher_id),
            None,
            now,
        )?;
        tx.commit()?;
        Ok(NanoUsd::new(amount_nano))
    }

    /// Unified hot-path Pre-Flight Gate (`DEC-010`, `DEC-025`, `DEC-035`).
    pub fn preflight(&mut self, req: &PreflightRequest) -> Result<PreflightPermit, LedgerError> {
        let now = self.clock.now_ms();
        let key_hash = match from_hex(&req.key_hash_hex) {
            Ok(h) if h.len() == 32 => h,
            _ => return Ok(reject_permit(401, "invalid_api_key", None)),
        };

        let key_row = self
            .writer
            .query_row(
                "SELECT vk.id, vk.account_id, vk.status, vk.fallback_mode, vk.pinned_slot_id,
                        vk.credit_limit_nano, vk.used_credit_nano, vk.rpm_limit, vk.tpm_limit,
                        vk.max_concurrency, vk.max_tokens_cap, vk.allowed_models_json,
                        vk.allowed_ips_json, vk.expires_at,
                        COALESCE(vk.access_mode, p.mapping_mode), p.allows_stateful, p.default_pool_id
                 FROM virtual_keys vk
                 JOIN products p ON p.id = vk.product_id
                 WHERE vk.key_hash = ?1",
                params![key_hash.as_slice()],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<i64>>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, Option<i64>>(7)?,
                        r.get::<_, Option<i64>>(8)?,
                        r.get::<_, i64>(9)?,
                        r.get::<_, Option<i64>>(10)?,
                        r.get::<_, Option<String>>(11)?,
                        r.get::<_, Option<String>>(12)?,
                        r.get::<_, Option<i64>>(13)?,
                        r.get::<_, String>(14)?,
                        r.get::<_, i64>(15)?,
                        r.get::<_, Option<String>>(16)?,
                    ))
                },
            )
            .optional()?;

        let Some((
            vk_id,
            leaf_account_id,
            vk_status_str,
            fb_mode_str,
            pinned_slot_id,
            credit_limit_nano,
            used_credit_nano,
            rpm_limit,
            tpm_limit,
            max_concurrency,
            max_tokens_cap,
            allowed_models_json,
            allowed_ips_json,
            expires_at,
            mapping_mode_str,
            allows_stateful,
            default_pool_id,
        )) = key_row
        else {
            return Ok(reject_permit(401, "invalid_api_key", None));
        };

        // 1. Key status & expiry gate (blocks even on $0 models!).
        let vk_status = parse_status(&vk_status_str);
        if vk_status != NodeStatus::Active {
            return Ok(reject_for_status(vk_status));
        }
        if let Some(exp) = expires_at
            && now >= exp
        {
            return Ok(reject_permit(401, "key_expired", None));
        }

        // 2. Stateful SKU gate (DEC-005).
        let mapping_mode = parse_mapping(&mapping_mode_str);
        if req.endpoint_kind == EndpointKind::Stateful
            && (allows_stateful == 0 || mapping_mode != MappingMode::Dedicated1To1)
        {
            return Ok(reject_permit(403, "stateful_not_allowed", None));
        }

        // 3. IP allowlist.
        if let Some(ips_str) = allowed_ips_json {
            let ips: Vec<String> = serde_json::from_str(&ips_str)?;
            if !ips.is_empty() && !ips.iter().any(|ip| ip == &req.client_ip) {
                return Ok(reject_permit(403, "ip_not_allowed", None));
            }
        }

        // 4. Load entire ancestor chain (Root -> Reseller A -> ... -> Leaf User) and check status enums.
        let chain = load_ancestor_chain(&self.writer, &leaf_account_id)?;
        for acc in &chain {
            if acc.status != NodeStatus::Active {
                return Ok(reject_for_status(acc.status));
            }
        }

        // 5. Resolve first-class SKU (per-level appearance name + retire_at cutover), falling back to legacy model_price_versions.
        let (
            price_version_id,
            base_in,
            base_out,
            cache_read_bps,
            cache_write_bps,
            reasoning_out_bps,
            hop_prices,
            resolved_sku_id,
            migrated_from_sku_id,
            served_appearance_name,
            original_sku_id,
        ) = match catalog::resolve_sku_for_preflight(
            &self.writer,
            &chain,
            &req.requested_model,
            now,
        )? {
            SkuPreflightLookup::RetiredNoReplacement => {
                return Ok(reject_permit(410, "sku_retired", None));
            }
            SkuPreflightLookup::DisabledBySeller => {
                return Ok(reject_permit(403, "sku_not_enabled", None));
            }
            SkuPreflightLookup::Resolved(sku_pf) => {
                if sku_pf.access_mode != mapping_mode {
                    return Ok(reject_permit(403, "sku_access_mode_mismatch", None));
                }
                if req.endpoint_kind == EndpointKind::Stateful && !sku_pf.allows_stateful {
                    return Ok(reject_permit(403, "stateful_not_allowed", None));
                }
                let pvid = format!("sku:{}", sku_pf.sku_id);
                (
                    pvid,
                    sku_pf.buy_input_nano_per_1m.raw(),
                    sku_pf.buy_output_nano_per_1m.raw(),
                    i64::from(sku_pf.cache_read_ratio_bps),
                    i64::from(sku_pf.cache_write_ratio_bps),
                    i64::from(sku_pf.reasoning_output_ratio_bps),
                    sku_pf.hop_prices,
                    Some(sku_pf.sku_id),
                    sku_pf.migrated_from_sku_id,
                    Some(sku_pf.served_appearance_name),
                    Some(sku_pf.original_sku_id),
                )
            }
            SkuPreflightLookup::NotFound => {
                let active_price = self
                    .writer
                    .query_row(
                        "SELECT id, base_input_nano_per_1m, base_output_nano_per_1m,
                                cache_read_ratio_bps, cache_write_ratio_bps, reasoning_output_ratio_bps
                         FROM model_price_versions
                         WHERE model_id = ?1
                           AND effective_from <= ?2
                           AND (effective_until IS NULL OR effective_until > ?2)
                         ORDER BY is_primary_route DESC, effective_from DESC
                         LIMIT 1",
                        params![req.requested_model, now],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, i64>(1)?,
                                r.get::<_, i64>(2)?,
                                r.get::<_, i64>(3)?,
                                r.get::<_, i64>(4)?,
                                r.get::<_, i64>(5)?,
                            ))
                        },
                    )
                    .optional()?;

                let Some((pvid, b_in, b_out, cr_bps, cw_bps, ro_bps)) = active_price else {
                    return Ok(reject_permit(404, "model_not_available", None));
                };

                let mut hops: Vec<AncestorPriceHop> = Vec::with_capacity(chain.len());
                let mut cur_in = NanoUsd::new(b_in);
                let mut cur_out = NanoUsd::new(b_out);
                for acc in &chain {
                    let (in_bps, out_bps) = if acc.role == "user" {
                        (0_u32, 0_u32)
                    } else {
                        lookup_active_markup(&self.writer, &acc.id, &req.requested_model, now)?
                    };
                    let sell_in = cur_in.apply_markup_bps(in_bps)?;
                    let sell_out = cur_out.apply_markup_bps(out_bps)?;
                    hops.push(AncestorPriceHop {
                        account_id: acc.id.clone(),
                        buy_input_nano_per_1m: cur_in,
                        buy_output_nano_per_1m: cur_out,
                        sell_input_nano_per_1m: sell_in,
                        sell_output_nano_per_1m: sell_out,
                        input_markup_bps: in_bps,
                        output_markup_bps: out_bps,
                    });
                    cur_in = sell_in;
                    cur_out = sell_out;
                }
                (
                    pvid, b_in, b_out, cr_bps, cw_bps, ro_bps, hops, None, None, None, None,
                )
            }
        };

        // 6. Model / SKU allowlist (allows original SKU/appearance name OR cutover replacement SKU ID).
        if let Some(models_str) = allowed_models_json {
            let models: Vec<String> = serde_json::from_str(&models_str)?;
            if !models.is_empty() {
                let allowed = models.iter().any(|m| {
                    m == &req.requested_model
                        || original_sku_id.as_deref().is_some_and(|orig| m == orig)
                        || resolved_sku_id.as_deref().is_some_and(|res| m == res)
                });
                if !allowed {
                    return Ok(reject_permit(403, "model_not_allowed", None));
                }
            }
        }

        // 7. Per-key RPM / TPM / concurrency checks (in-memory sliding window).
        let rt_state = self.runtime_limits.entry(vk_id.clone()).or_default();
        rt_state.active_leases.retain(|_, exp| *exp > now);
        while let Some(&ts) = rt_state.rpm_window.front() {
            if now - ts >= RATE_WINDOW_MS {
                rt_state.rpm_window.pop_front();
            } else {
                break;
            }
        }
        while let Some(&(ts, _)) = rt_state.tpm_window.front() {
            if now - ts >= RATE_WINDOW_MS {
                rt_state.tpm_window.pop_front();
            } else {
                break;
            }
        }
        if let Some(rpm) = rpm_limit
            && rt_state.rpm_window.len() as i64 >= rpm
        {
            return Ok(reject_permit(429, "rate_limit_rpm", Some(5)));
        }
        if let Some(tpm) = tpm_limit {
            let used_tpm: u64 = rt_state.tpm_window.iter().map(|(_, t)| *t).sum();
            if used_tpm.saturating_add(req.est_input_tokens)
                > u64::try_from(tpm).unwrap_or(u64::MAX)
            {
                return Ok(reject_permit(429, "rate_limit_tpm", Some(5)));
            }
        }
        if rt_state.active_leases.len() as i64 >= max_concurrency {
            return Ok(reject_permit(429, "concurrency_limit", Some(2)));
        }

        // 8. Prepaid waterfall solvency check & atomic reservation across ALL non-root ancestors.
        let mut holds: Vec<ReservedAccountHold> = Vec::new();
        for (acc, hop) in chain.iter().zip(hop_prices.iter()) {
            if acc.role == "root" {
                continue;
            }
            let est_hold =
                NanoUsd::cost_for_tokens_per_1m(req.est_input_tokens, hop.buy_input_nano_per_1m)?;
            let spendable =
                NanoUsd::new(acc.balance_nano).checked_sub(NanoUsd::new(acc.reserved_nano))?;
            if spendable < est_hold || (est_hold == NanoUsd::ZERO && spendable < NanoUsd::ZERO) {
                return Ok(reject_permit(402, "insufficient_balance", None));
            }
            holds.push(ReservedAccountHold {
                account_id: acc.id.clone(),
                reserved_nano: est_hold.raw(),
            });
        }

        // Key-level credit limit check (against leaf hold).
        let leaf_hold = holds.last().map(|h| h.reserved_nano).unwrap_or(0);
        if let Some(cap) = credit_limit_nano
            && used_credit_nano.saturating_add(leaf_hold) > cap
        {
            return Ok(reject_permit(402, "key_credit_limit_exceeded", None));
        }

        let fallback_mode = parse_fallback(&fb_mode_str);
        let snapshot = FrozenPriceSnapshot {
            price_version_id: price_version_id.clone(),
            cache_read_ratio_bps: u32::try_from(cache_read_bps).unwrap_or(1000),
            cache_write_ratio_bps: u32::try_from(cache_write_bps).unwrap_or(12_500),
            reasoning_output_ratio_bps: u32::try_from(reasoning_out_bps).unwrap_or(10_000),
            ancestor_chain: hop_prices.clone(),
            fallback_mode,
        };
        let expires_at_res = now + DEFAULT_RESERVATION_TTL_MS;
        let tx = self.writer.transaction()?;
        for h in &holds {
            tx.execute(
                "UPDATE accounts SET reserved_nano = reserved_nano + ?1, updated_at = ?2 WHERE id = ?3",
                params![h.reserved_nano, now, h.account_id],
            )?;
        }
        tx.execute(
            "INSERT INTO reservations
             (request_id, virtual_key_id, gateway_instance_id, status, reserved_chain_json, price_snapshot_json, expires_at, created_at)
             VALUES (?1, ?2, ?3, 'reserved', ?4, ?5, ?6, ?7)",
            params![
                req.request_id.to_string(),
                vk_id,
                req.gateway_instance_id,
                serde_json::to_string(&holds)?,
                serde_json::to_string(&snapshot)?,
                expires_at_res,
                now
            ],
        )?;
        tx.commit()?;

        // Commit runtime lease + rate window after DB TX succeeds.
        let lease_id = RequestId::new_v7().to_string();
        let rt_state = self.runtime_limits.entry(vk_id.clone()).or_default();
        rt_state
            .active_leases
            .insert(lease_id.clone(), expires_at_res);
        rt_state.rpm_window.push_back(now);
        rt_state.tpm_window.push_back((now, req.est_input_tokens));

        let key_tag_hash = format!("br_{}", &req.key_hash_hex[..16.min(req.key_hash_hex.len())]);
        let primary_sell_ceiling = hop_prices
            .last()
            .map(|h| h.sell_input_nano_per_1m)
            .unwrap_or(NanoUsd::ZERO);

        Ok(PreflightPermit {
            allowed: true,
            http_status: 200,
            error_code: None,
            retry_after_sec: None,
            virtual_key_id: Some(vk_id),
            account_id: Some(leaf_account_id),
            ancestor_chain: hop_prices,
            mapping_mode: Some(mapping_mode),
            pinned_slot_id,
            routing_pool_id: default_pool_id,
            fallback_mode,
            primary_buy_price_ceiling_nano: NanoUsd::new(base_in),
            primary_buy_output_price_ceiling_nano: Some(NanoUsd::new(base_out)),
            primary_sell_price_ceiling_nano: primary_sell_ceiling,
            price_version_id: Some(price_version_id),
            resolved_sku_id,
            migrated_from_sku_id,
            served_appearance_name,
            max_tokens_cap: max_tokens_cap.and_then(|v| u64::try_from(v).ok()),
            reserved_nano: NanoUsd::new(leaf_hold),
            reservation_ttl_sec: u64::try_from(DEFAULT_RESERVATION_TTL_MS / 1000).unwrap_or(120),
            concurrency_lease_id: Some(lease_id),
            key_tag_hash: Some(key_tag_hash),
        })
    }

    /// Idempotent atomic N-level settlement + transactional outbox emit (`DEC-008`, `DEC-009`, `DEC-016`, `DEC-026`).
    pub fn settle(&mut self, req: &SettleRequest) -> Result<SettleReceipt, LedgerError> {
        let now = self.clock.now_ms();
        let req_id_str = req.request_id.to_string();

        let tx = self.writer.transaction()?;
        let res_row = tx
            .query_row(
                "SELECT virtual_key_id, status, reserved_chain_json, price_snapshot_json
                 FROM reservations WHERE request_id = ?1",
                params![req_id_str],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                },
            )
            .optional()?;

        let Some((vk_id, status, holds_json, snap_json)) = res_row else {
            return Err(LedgerError::NotFound(format!("reservation {req_id_str}")));
        };

        // INV-L3: Idempotent settle.
        if status == "settled" {
            return Ok(SettleReceipt {
                settled: true,
                per_hop_charges: Vec::new(),
                outbox_event_id: 0,
            });
        }

        let holds: Vec<ReservedAccountHold> = serde_json::from_str(&holds_json)?;
        let snapshot: FrozenPriceSnapshot = serde_json::from_str(&snap_json)?;

        // Release reserved holds only if still in 'reserved' state (safe even after 'expired').
        if status == "reserved" {
            for h in &holds {
                tx.execute(
                    "UPDATE accounts SET reserved_nano = MAX(0, reserved_nano - ?1), updated_at = ?2 WHERE id = ?3",
                    params![h.reserved_nano, now, h.account_id],
                )?;
            }
        }

        // Recompute effective per-hop prices if no_fail jumped to a different-priced fallback SKU.
        // Root sells at the fallback SKU's base_sell (when provided, else buy), and every reseller
        // keeps their original SKU's frozen `%` margin without needing to see/configure the fallback SKU.
        let effective_hops: Vec<AncestorPriceHop> =
            if req.is_fallback && snapshot.fallback_mode == FallbackMode::NoFail {
                let mut cur_in = req.route_buy_input_nano_per_1m;
                let mut cur_out = req.route_buy_output_nano_per_1m;
                let mut rebuilt = Vec::with_capacity(snapshot.ancestor_chain.len());
                for (hop_idx, hop) in snapshot.ancestor_chain.iter().enumerate() {
                    let (sell_in, sell_out) = if hop_idx == 0
                        && (req.route_base_sell_input_nano_per_1m.is_some()
                            || req.route_base_sell_output_nano_per_1m.is_some())
                    {
                        (
                            req.route_base_sell_input_nano_per_1m.unwrap_or(cur_in),
                            req.route_base_sell_output_nano_per_1m.unwrap_or(cur_out),
                        )
                    } else {
                        (
                            cur_in.apply_markup_bps(hop.input_markup_bps)?,
                            cur_out.apply_markup_bps(hop.output_markup_bps)?,
                        )
                    };
                    rebuilt.push(AncestorPriceHop {
                        account_id: hop.account_id.clone(),
                        buy_input_nano_per_1m: cur_in,
                        buy_output_nano_per_1m: cur_out,
                        sell_input_nano_per_1m: sell_in,
                        sell_output_nano_per_1m: sell_out,
                        input_markup_bps: hop.input_markup_bps,
                        output_markup_bps: hop.output_markup_bps,
                    });
                    cur_in = sell_in;
                    cur_out = sell_out;
                }
                rebuilt
            } else {
                snapshot.ancestor_chain.clone()
            };

        let mut per_hop_charges = Vec::new();
        let mut alert_events: Vec<(String, Vec<String>, i64, i64)> = Vec::new();
        let mut leaf_debit: i64 = 0;

        struct SettleAccountMeta {
            id: String,
            parent_id: Option<String>,
            role: String,
            email: String,
            balance_nano: i64,
            alert_threshold_nano: i64,
            ancestor_path: String,
        }

        // Pre-fetch account metadata (role, email, parent_id, balance, alert_threshold, ancestor_path).
        let mut acc_meta: Vec<SettleAccountMeta> = Vec::with_capacity(effective_hops.len());
        for hop in &effective_hops {
            let row = tx.query_row(
                "SELECT id, parent_id, role, email, balance_nano, low_balance_alert_nano, ancestor_path
                 FROM accounts WHERE id = ?1",
                params![hop.account_id],
                |r| {
                    Ok(SettleAccountMeta {
                        id: r.get(0)?,
                        parent_id: r.get(1)?,
                        role: r.get(2)?,
                        email: r.get(3)?,
                        balance_nano: r.get(4)?,
                        alert_threshold_nano: r.get(5)?,
                        ancestor_path: r.get(6)?,
                    })
                },
            )?;
            acc_meta.push(row);
        }

        let price_ver = req
            .price_version_id
            .as_deref()
            .unwrap_or(&snapshot.price_version_id);

        for (idx, hop) in effective_hops.iter().enumerate() {
            let meta_row = &acc_meta[idx];
            let acc_id = &meta_row.id;
            let parent_id = &meta_row.parent_id;
            let role = &meta_row.role;
            let email = &meta_row.email;
            let cur_bal = meta_row.balance_nano;
            let alert_thresh = meta_row.alert_threshold_nano;
            let buy_total = compute_usage_charge(
                req.input_tokens,
                req.output_tokens,
                req.cached_read_tokens,
                req.cache_write_tokens,
                req.reasoning_tokens,
                hop.buy_input_nano_per_1m,
                hop.buy_output_nano_per_1m,
                snapshot.cache_read_ratio_bps,
                snapshot.cache_write_ratio_bps,
                snapshot.reasoning_output_ratio_bps,
            )?;
            let sell_total = compute_usage_charge(
                req.input_tokens,
                req.output_tokens,
                req.cached_read_tokens,
                req.cache_write_tokens,
                req.reasoning_tokens,
                hop.sell_input_nano_per_1m,
                hop.sell_output_nano_per_1m,
                snapshot.cache_read_ratio_bps,
                snapshot.cache_write_ratio_bps,
                snapshot.reasoning_output_ratio_bps,
            )?;
            let margin = sell_total.checked_sub(buy_total)?;

            if role == "root" {
                per_hop_charges.push(HopCharge {
                    account_id: acc_id.clone(),
                    buy_nano: buy_total,
                    sell_nano: sell_total,
                    margin_nano: margin,
                    new_balance_nano: NanoUsd::new(cur_bal),
                });
                continue;
            }

            // Prepaid waterfall debit: each non-root node pays its buy price from its prepaid wallet
            // (for leaf 'user', buy_total == parent's sell price; grace overdraft permitted on 1 request).
            let new_bal = NanoUsd::new(cur_bal).checked_sub(buy_total)?;
            tx.execute(
                "UPDATE accounts SET balance_nano = ?1, updated_at = ?2 WHERE id = ?3",
                params![new_bal.raw(), now, acc_id],
            )?;
            let meta = json!({
                "model": req.served_model,
                "requested_model": req.requested_model,
                "price_version_id": price_ver,
                "input_tokens": req.input_tokens,
                "output_tokens": req.output_tokens,
                "buy_nano": buy_total.raw(),
                "sell_nano": sell_total.raw(),
                "margin_nano": margin.raw(),
                "is_fallback": req.is_fallback,
            })
            .to_string();
            let _ = append_ledger_entry(
                &tx,
                &req_id_str,
                acc_id,
                "usage_debit",
                -buy_total.raw(),
                new_bal.raw(),
                parent_id.as_deref(),
                Some(&meta),
                now,
            )?;

            if idx + 1 == effective_hops.len() {
                leaf_debit = buy_total.raw();
            }

            // DEC-016 Dual-Recipient Low-Balance Alert:
            // If user balance <= threshold -> alert BOTH user AND immediate parent reseller!
            // If reseller balance <= threshold -> alert reseller.
            if alert_thresh > 0 && new_bal.raw() <= alert_thresh {
                let mut recipients = vec![email.clone()];
                if role == "user" && idx > 0 && acc_meta[idx - 1].role == "reseller" {
                    recipients.push(acc_meta[idx - 1].email.clone());
                }
                alert_events.push((acc_id.clone(), recipients, new_bal.raw(), alert_thresh));
            }

            per_hop_charges.push(HopCharge {
                account_id: acc_id.clone(),
                buy_nano: buy_total,
                sell_nano: sell_total,
                margin_nano: margin,
                new_balance_nano: new_bal,
            });
        }

        tx.execute(
            "UPDATE virtual_keys SET used_credit_nano = used_credit_nano + ?1, updated_at = ?2 WHERE id = ?3",
            params![leaf_debit, now, vk_id],
        )?;
        tx.execute(
            "UPDATE reservations SET status = 'settled', finalized_at = ?1 WHERE request_id = ?2",
            params![now, req_id_str],
        )?;

        // Atomic Transactional Outbox (DEC-026): write two-sided meter event + low-balance alerts!
        let meter_payload = json!({
            "request_id": req_id_str,
            "virtual_key_id": vk_id,
            "upstream_slot_id": req.upstream_slot_id,
            "provider_kind": req.provider_kind,
            "upstream_generation_id": req.upstream_generation_id,
            "requested_model": req.requested_model,
            "served_model": req.served_model,
            "fallback_mode": snapshot.fallback_mode,
            "is_fallback": req.is_fallback,
            "price_version_id": price_ver,
            "input_tokens": req.input_tokens,
            "output_tokens": req.output_tokens,
            "cached_read_tokens": req.cached_read_tokens,
            "cache_write_tokens": req.cache_write_tokens,
            "reasoning_tokens": req.reasoning_tokens,
            "upstream_cost_nano": req.upstream_cost_nano.raw(),
            "ttft_ms": req.ttft_ms,
            "total_ms": req.total_ms,
            "disconnected_early": req.disconnected_early,
            "hops": per_hop_charges.iter().zip(acc_meta.iter()).map(|(hc, am)| json!({
                "account_id": hc.account_id,
                "ancestor_path": am.ancestor_path,
                "buy_cost_nano": hc.buy_nano.raw(),
                "sell_price_nano": hc.sell_nano.raw(),
                "margin_nano": hc.margin_nano.raw(),
            })).collect::<Vec<_>>(),
            "created_at": now,
        });
        tx.execute(
            "INSERT INTO outbox_events (topic, event_type, request_id, payload_json, created_at)
             VALUES ('meter', 'usage_settled', ?1, ?2, ?3)",
            params![req_id_str, meter_payload.to_string(), now],
        )?;
        let outbox_event_id = tx.last_insert_rowid();

        for (acc_id, recipients, bal, thresh) in alert_events {
            let alert_payload = json!({
                "account_id": acc_id,
                "recipients": recipients,
                "balance_nano": bal,
                "threshold_nano": thresh,
                "created_at": now,
            });
            tx.execute(
                "INSERT INTO outbox_events (topic, event_type, request_id, payload_json, created_at)
                 VALUES ('notify', 'low_balance', ?1, ?2, ?3)",
                params![req_id_str, alert_payload.to_string(), now],
            )?;
        }

        tx.commit()?;

        // Release concurrency lease and record actual output tokens into TPM window.
        if let Some(rt) = self.runtime_limits.get_mut(&vk_id) {
            rt.active_leases.remove(&req.concurrency_lease_id);
            rt.tpm_window.push_back((now, req.output_tokens));
        }

        Ok(SettleReceipt {
            settled: true,
            per_hop_charges,
            outbox_event_id,
        })
    }

    /// Idempotent reservation refund (`INV-L3`).
    pub fn refund(&mut self, req: &RefundRequest) -> Result<bool, LedgerError> {
        let now = self.clock.now_ms();
        let req_id_str = req.request_id.to_string();
        let tx = self.writer.transaction()?;
        let row = tx
            .query_row(
                "SELECT virtual_key_id, status, reserved_chain_json FROM reservations WHERE request_id = ?1",
                params![req_id_str],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
            )
            .optional()?;

        let Some((vk_id, status, holds_json)) = row else {
            return Ok(false);
        };
        if status != "reserved" {
            return Ok(false);
        }
        let holds: Vec<ReservedAccountHold> = serde_json::from_str(&holds_json)?;
        for h in &holds {
            tx.execute(
                "UPDATE accounts SET reserved_nano = MAX(0, reserved_nano - ?1), updated_at = ?2 WHERE id = ?3",
                params![h.reserved_nano, now, h.account_id],
            )?;
        }
        tx.execute(
            "UPDATE reservations SET status = 'refunded', finalized_at = ?1 WHERE request_id = ?2",
            params![now, req_id_str],
        )?;
        tx.commit()?;

        if let Some(rt) = self.runtime_limits.get_mut(&vk_id) {
            rt.active_leases.remove(&req.concurrency_lease_id);
        }
        Ok(true)
    }

    /// Reaps crashed/orphaned reservations past TTL (`DEC-025`, `INV-L6`).
    pub fn reap_expired_reservations(&mut self) -> Result<usize, LedgerError> {
        let now = self.clock.now_ms();
        let tx = self.writer.transaction()?;
        let mut expired_rows: Vec<(String, String, String)> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT request_id, virtual_key_id, reserved_chain_json
                 FROM reservations
                 WHERE status = 'reserved' AND expires_at <= ?1",
            )?;
            let mut rows = stmt.query(params![now])?;
            while let Some(r) = rows.next()? {
                expired_rows.push((r.get(0)?, r.get(1)?, r.get(2)?));
            }
        }

        for (req_id, _vk_id, holds_json) in &expired_rows {
            let holds: Vec<ReservedAccountHold> = serde_json::from_str(holds_json)?;
            for h in &holds {
                let bal: i64 = tx.query_row(
                    "SELECT balance_nano FROM accounts WHERE id = ?1",
                    params![h.account_id],
                    |r| r.get(0),
                )?;
                tx.execute(
                    "UPDATE accounts SET reserved_nano = MAX(0, reserved_nano - ?1), updated_at = ?2 WHERE id = ?3",
                    params![h.reserved_nano, now, h.account_id],
                )?;
                let meta = json!({ "released_reserved_nano": h.reserved_nano }).to_string();
                let _ = append_ledger_entry(
                    &tx,
                    req_id,
                    &h.account_id,
                    "reservation_expired",
                    0,
                    bal,
                    None,
                    Some(&meta),
                    now,
                )?;
            }
            tx.execute(
                "UPDATE reservations SET status = 'expired', finalized_at = ?1 WHERE request_id = ?2",
                params![now, req_id],
            )?;
        }
        tx.commit()?;
        for rt in self.runtime_limits.values_mut() {
            rt.active_leases.retain(|_, exp| *exp > now);
        }
        Ok(expired_rows.len())
    }
}

/// Concurrent read-only SQLite WAL query helper (never blocks the single-writer sequencer per `INV-L7`).
pub fn read_stream_entries(
    reader: &Connection,
    req: &StreamEntriesRequest,
) -> Result<StreamEntriesResponse, LedgerError> {
    let limit = i64::from(req.limit.clamp(1, 1000));
    let latest_seq: i64 = reader.query_row(
        "SELECT COALESCE(MAX(seq), 0) FROM ledger_entries",
        [],
        |r| r.get(0),
    )?;
    let mut stmt = reader.prepare(
        "SELECT seq, request_id, account_id, entry_type, amount_nano, balance_after_nano,
                counterparty_id, meta_json, entry_hash, created_at
         FROM ledger_entries
         WHERE seq > ?1
         ORDER BY seq ASC
         LIMIT ?2",
    )?;
    let mut rows = stmt.query(params![req.after_seq, limit])?;
    let mut entries = Vec::new();
    while let Some(r) = rows.next()? {
        let hash_bytes: Vec<u8> = r.get(8)?;
        entries.push(LedgerEntryRecord {
            seq: r.get(0)?,
            request_id: r.get(1)?,
            account_id: r.get(2)?,
            entry_type: r.get(3)?,
            amount_nano: NanoUsd::new(r.get(4)?),
            balance_after_nano: NanoUsd::new(r.get(5)?),
            counterparty_id: r.get(6)?,
            meta_json: r.get(7)?,
            entry_hash_hex: to_hex(&hash_bytes),
            created_at: r.get(9)?,
        });
    }
    Ok(StreamEntriesResponse {
        entries,
        latest_seq,
    })
}

pub fn read_outbox_pull(
    reader: &Connection,
    req: &OutboxPullRequest,
) -> Result<OutboxPullResponse, LedgerError> {
    let limit = i64::from(req.limit.clamp(1, 500));
    let cursor_seq: i64 = reader
        .query_row(
            "SELECT last_acked_seq FROM outbox_cursors WHERE consumer_name = ?1",
            params![req.consumer_name],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let after = req.after_seq.max(cursor_seq);

    let mut events = Vec::new();
    if let Some(ref topic) = req.topic {
        let mut stmt = reader.prepare(
            "SELECT seq, topic, event_type, request_id, payload_json, created_at
             FROM outbox_events WHERE topic = ?1 AND seq > ?2 ORDER BY seq ASC LIMIT ?3",
        )?;
        let mut rows = stmt.query(params![topic, after, limit])?;
        while let Some(r) = rows.next()? {
            events.push(OutboxEventRecord {
                seq: r.get(0)?,
                topic: r.get(1)?,
                event_type: r.get(2)?,
                request_id: r.get(3)?,
                payload_json: r.get(4)?,
                created_at: r.get(5)?,
            });
        }
    } else {
        let mut stmt = reader.prepare(
            "SELECT seq, topic, event_type, request_id, payload_json, created_at
             FROM outbox_events WHERE seq > ?1 ORDER BY seq ASC LIMIT ?2",
        )?;
        let mut rows = stmt.query(params![after, limit])?;
        while let Some(r) = rows.next()? {
            events.push(OutboxEventRecord {
                seq: r.get(0)?,
                topic: r.get(1)?,
                event_type: r.get(2)?,
                request_id: r.get(3)?,
                payload_json: r.get(4)?,
                created_at: r.get(5)?,
            });
        }
    }
    Ok(OutboxPullResponse { events })
}

pub fn read_balance_query(
    reader: &Connection,
    req: &BalanceQueryRequest,
) -> Result<Option<BalanceQueryResponse>, LedgerError> {
    let key_hash = from_hex(&req.key_hash_hex)?;
    let row = reader
        .query_row(
            "SELECT vk.id, vk.account_id, a.balance_nano, a.reserved_nano,
                    vk.credit_limit_nano, vk.used_credit_nano
             FROM virtual_keys vk
             JOIN accounts a ON a.id = vk.account_id
             WHERE vk.key_hash = ?1",
            params![key_hash.as_slice()],
            |r| {
                Ok(BalanceQueryResponse {
                    virtual_key_id: r.get(0)?,
                    account_id: r.get(1)?,
                    balance_nano: NanoUsd::new(r.get(2)?),
                    reserved_nano: NanoUsd::new(r.get(3)?),
                    credit_limit_nano: r.get::<_, Option<i64>>(4)?.map(NanoUsd::new),
                    used_credit_nano: NanoUsd::new(r.get(5)?),
                })
            },
        )
        .optional()?;
    Ok(row)
}

enum SequencerCmd {
    Preflight {
        req: PreflightRequest,
        reply: oneshot::Sender<Result<PreflightPermit, LedgerError>>,
    },
    Settle {
        req: SettleRequest,
        reply: oneshot::Sender<Result<SettleReceipt, LedgerError>>,
    },
    Refund {
        req: RefundRequest,
        reply: oneshot::Sender<Result<bool, LedgerError>>,
    },
    SyncSchedule {
        req: SyncSupplyScheduleRequest,
        reply: oneshot::Sender<Result<SyncSupplyScheduleResponse, LedgerError>>,
    },
    UpsertSku {
        req: UpsertLedgerSkuRequest,
        reply: oneshot::Sender<Result<LedgerSkuRecord, LedgerError>>,
    },
    DeprecateSku {
        req: DeprecateSkuRequest,
        reply: oneshot::Sender<Result<DeprecateSkuResponse, LedgerError>>,
    },
    UpdateResellerSettings {
        req: UpdateResellerSettingsRequest,
        reply: oneshot::Sender<Result<ResellerCatalogSettingsDto, LedgerError>>,
    },
    UpsertResellerSku {
        req: UpsertResellerSkuRequest,
        reply: oneshot::Sender<Result<ResellerCatalogItemDto, LedgerError>>,
    },
    CreateAccount {
        req: CreateAccountRequest,
        reply: oneshot::Sender<Result<(), LedgerError>>,
    },
    SetAccountStatus {
        req: SetAccountStatusRequest,
        reply: oneshot::Sender<Result<(), LedgerError>>,
    },
    SetCanAliasModels {
        req: SetCanAliasModelsRequest,
        reply: oneshot::Sender<Result<(), LedgerError>>,
    },
    CreateVirtualKey {
        req: CreateVirtualKeyRequest,
        reply: oneshot::Sender<Result<CreateVirtualKeyResponse, LedgerError>>,
    },
    SetVirtualKeyStatus {
        req: SetVirtualKeyStatusRequest,
        reply: oneshot::Sender<Result<(), LedgerError>>,
    },
    CreditExternal {
        req: CreditExternalRequest,
        reply: oneshot::Sender<Result<ExternalLedgerOpResponse, LedgerError>>,
    },
    DebitPayout {
        req: CreditExternalRequest,
        reply: oneshot::Sender<Result<ExternalLedgerOpResponse, LedgerError>>,
    },
    OutboxAck {
        req: OutboxAckRequest,
        reply: oneshot::Sender<Result<(), LedgerError>>,
    },
    ReapExpired {
        reply: oneshot::Sender<Result<usize, LedgerError>>,
    },
    VerifyIntegrity {
        reply: oneshot::Sender<Result<usize, LedgerError>>,
    },
    Checkpoint {
        reply: oneshot::Sender<Result<(), LedgerError>>,
    },
}

/// Bounded single-writer async handle (`DEC-014`, `DEC-031`) paired with concurrent WAL reader.
#[derive(Clone)]
pub struct LedgerSequencer {
    tx: mpsc::Sender<SequencerCmd>,
    reader: Arc<Mutex<Connection>>,
}

impl LedgerSequencer {
    pub fn spawn(mut engine: LedgerEngine, queue_capacity: usize) -> Result<Self, LedgerError> {
        let reader = Arc::new(Mutex::new(engine.open_concurrent_reader()?));
        let (tx, mut rx) = mpsc::channel::<SequencerCmd>(queue_capacity.max(16));
        std::thread::Builder::new()
            .name("brainy-ledger-seq".into())
            .spawn(move || {
                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        SequencerCmd::Preflight { req, reply } => {
                            let _ = reply.send(engine.preflight(&req));
                        }
                        SequencerCmd::Settle { req, reply } => {
                            let _ = reply.send(engine.settle(&req));
                        }
                        SequencerCmd::Refund { req, reply } => {
                            let _ = reply.send(engine.refund(&req));
                        }
                        SequencerCmd::SyncSchedule { req, reply } => {
                            let _ = reply.send(engine.sync_supply_schedule(&req));
                        }
                        SequencerCmd::UpsertSku { req, reply } => {
                            let _ = reply.send(engine.upsert_sku(&req));
                        }
                        SequencerCmd::DeprecateSku { req, reply } => {
                            let _ = reply.send(engine.deprecate_sku(&req));
                        }
                        SequencerCmd::UpdateResellerSettings { req, reply } => {
                            let _ = reply.send(engine.update_reseller_settings(&req));
                        }
                        SequencerCmd::UpsertResellerSku { req, reply } => {
                            let _ = reply.send(engine.upsert_reseller_sku(&req));
                        }
                        SequencerCmd::CreateAccount { req, reply } => {
                            let _ = reply.send(engine.create_account(NewAccount {
                                id: req.id,
                                parent_id: req.parent_id,
                                role: req.role,
                                email: req.email,
                                password_hash: req.password_hash,
                                low_balance_alert_nano: req.low_balance_alert_nano,
                            }));
                        }
                        SequencerCmd::SetAccountStatus { req, reply } => {
                            let _ = reply.send(engine.set_account_status(&req.account_id, req.status));
                        }
                        SequencerCmd::SetCanAliasModels { req, reply } => {
                            let _ = reply.send(
                                engine.set_can_alias_models(&req.account_id, req.can_alias_models),
                            );
                        }
                        SequencerCmd::CreateVirtualKey { req, reply } => {
                            let _ = reply.send(engine.create_virtual_key_v2(&req));
                        }
                        SequencerCmd::SetVirtualKeyStatus { req, reply } => {
                            let _ = reply.send(
                                engine.set_virtual_key_status(&req.virtual_key_id, req.status),
                            );
                        }
                        SequencerCmd::CreditExternal { req, reply } => {
                            let _ = reply.send(engine.credit_external(&req));
                        }
                        SequencerCmd::DebitPayout { req, reply } => {
                            let _ = reply.send(engine.debit_payout(&req));
                        }
                        SequencerCmd::OutboxAck { req, reply } => {
                            let now = engine.clock.now_ms();
                            let res = engine
                                .writer
                                .execute(
                                    "INSERT INTO outbox_cursors (consumer_name, last_acked_seq, updated_at)
                                     VALUES (?1, ?2, ?3)
                                     ON CONFLICT(consumer_name) DO UPDATE SET
                                         last_acked_seq = MAX(last_acked_seq, excluded.last_acked_seq),
                                         updated_at = excluded.updated_at",
                                    params![req.consumer_name, req.last_acked_seq, now],
                                )
                                .map(|_| ())
                                .map_err(LedgerError::from);
                            let _ = reply.send(res);
                        }
                        SequencerCmd::ReapExpired { reply } => {
                            let _ = reply.send(engine.reap_expired_reservations());
                        }
                        SequencerCmd::VerifyIntegrity { reply } => {
                            let _ = reply.send(engine.verify_integrity());
                        }
                        SequencerCmd::Checkpoint { reply } => {
                            let _ = reply.send(engine.checkpoint_wal());
                        }
                    }
                }
                let _ = engine.checkpoint_wal();
            })
            .map_err(|e| LedgerError::InvalidArgument(format!("failed to spawn sequencer: {e}")))?;

        Ok(Self { tx, reader })
    }

    pub async fn reap_expired(&self) -> Result<usize, LedgerError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(SequencerCmd::ReapExpired { reply }).await?;
        rx.await
            .map_err(|_| LedgerError::Conflict("sequencer closed".into()))?
    }

    pub async fn checkpoint(&self) -> Result<(), LedgerError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(SequencerCmd::Checkpoint { reply }).await?;
        rx.await
            .map_err(|_| LedgerError::Conflict("sequencer closed".into()))?
    }

    async fn send_cmd(&self, cmd: SequencerCmd) -> Result<(), LedgerError> {
        self.tx
            .try_send(cmd)
            .map_err(|_| LedgerError::Conflict("ledger sequencer queue full".into()))
    }

    /// Handles hot-path runtime requests on `ledger-rt.sock` (least privilege: NO admin mutations!).
    pub async fn handle_rt_request(&self, req: IpcRequest) -> IpcResponse {
        let id = req.id;
        let rid = req.request_id;
        match req.op.as_str() {
            "ledger.preflight" => {
                let parsed: PreflightRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::Preflight { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(permit)) => ok_json(id, rid, permit),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.settle" => {
                let parsed: SettleRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::Settle { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(receipt)) => ok_json(id, rid, receipt),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.refund" => {
                let parsed: RefundRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::Refund { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(refunded)) => IpcResponse::ok(id, rid, json!({ "refunded": refunded })),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.balance_query" => {
                let parsed: BalanceQueryRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let guard = match self.reader.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return err_resp(
                            id,
                            rid,
                            "internal_error",
                            "reader lock poisoned".into(),
                            false,
                        );
                    }
                };
                match read_balance_query(&guard, &parsed) {
                    Ok(Some(resp)) => ok_json(id, rid, resp),
                    Ok(None) => err_resp(id, rid, "not_found", "unknown api key".into(), false),
                    Err(e) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                }
            }
            other => err_resp(
                id,
                rid,
                "unsupported_op",
                format!("ledger-rt.sock does not allow '{other}'"),
                false,
            ),
        }
    }

    /// Handles control-plane & extensibility requests on `ledger-ctrl.sock`.
    pub async fn handle_ctrl_request(&self, req: IpcRequest) -> IpcResponse {
        let id = req.id;
        let rid = req.request_id;
        match req.op.as_str() {
            "ledger.sync_supply_schedule" => {
                let parsed: SyncSupplyScheduleRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::SyncSchedule { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(resp)) => ok_json(id, rid, resp),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.credit_external" => {
                let parsed: CreditExternalRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::CreditExternal { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(resp)) => ok_json(id, rid, resp),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.debit_payout" => {
                let parsed: CreditExternalRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::DebitPayout { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(resp)) => ok_json(id, rid, resp),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.stream_entries" => {
                let parsed: StreamEntriesRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let guard = match self.reader.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return err_resp(
                            id,
                            rid,
                            "internal_error",
                            "reader lock poisoned".into(),
                            false,
                        );
                    }
                };
                match read_stream_entries(&guard, &parsed) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                }
            }
            "outbox.pull" => {
                let parsed: OutboxPullRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let guard = match self.reader.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return err_resp(
                            id,
                            rid,
                            "internal_error",
                            "reader lock poisoned".into(),
                            false,
                        );
                    }
                };
                match read_outbox_pull(&guard, &parsed) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                }
            }
            "outbox.ack" => {
                let parsed: OutboxAckRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::OutboxAck { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(())) => IpcResponse::ok(id, rid, json!({ "acked": true })),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.verify_integrity" => {
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self.send_cmd(SequencerCmd::VerifyIntegrity { reply }).await {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(verified_entries)) => IpcResponse::ok(
                        id,
                        rid,
                        json!({ "ok": true, "verified_entries": verified_entries }),
                    ),
                    Ok(Err(e)) => err_resp(id, rid, "integrity_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.upsert_sku" => {
                let parsed: UpsertLedgerSkuRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::UpsertSku { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(sku)) => ok_json(id, rid, sku),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.deprecate_sku" => {
                let parsed: DeprecateSkuRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::DeprecateSku { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(resp)) => ok_json(id, rid, resp),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.list_skus" => {
                let guard = match self.reader.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return err_resp(
                            id,
                            rid,
                            "internal_error",
                            "reader lock poisoned".into(),
                            false,
                        );
                    }
                };
                match catalog::list_skus(&guard) {
                    Ok(skus) => ok_json(id, rid, ListLedgerSkusResponse { skus }),
                    Err(e) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                }
            }
            "ledger.get_reseller_settings" => {
                let parsed: GetResellerSettingsRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let guard = match self.reader.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return err_resp(
                            id,
                            rid,
                            "internal_error",
                            "reader lock poisoned".into(),
                            false,
                        );
                    }
                };
                match catalog::get_reseller_settings(&guard, &parsed.account_id) {
                    Ok(settings) => ok_json(id, rid, settings),
                    Err(e) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                }
            }
            "ledger.update_reseller_settings" => {
                let parsed: UpdateResellerSettingsRequest =
                    match serde_json::from_value(req.payload) {
                        Ok(p) => p,
                        Err(e) => {
                            return err_resp(id, rid, "invalid_payload", e.to_string(), false);
                        }
                    };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::UpdateResellerSettings { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(settings)) => ok_json(id, rid, settings),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.upsert_reseller_sku" => {
                let parsed: UpsertResellerSkuRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::UpsertResellerSku { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(item)) => ok_json(id, rid, item),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.list_reseller_catalog" => {
                let parsed: ListResellerCatalogRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let guard = match self.reader.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        return err_resp(
                            id,
                            rid,
                            "internal_error",
                            "reader lock poisoned".into(),
                            false,
                        );
                    }
                };
                match catalog::list_reseller_catalog(&guard, &parsed.account_id) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                }
            }
            "ledger.create_account" => {
                let parsed: CreateAccountRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::CreateAccount { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(())) => IpcResponse::ok(id, rid, json!({ "created": true })),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.set_account_status" => {
                let parsed: SetAccountStatusRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::SetAccountStatus { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(())) => IpcResponse::ok(id, rid, json!({ "updated": true })),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.set_can_alias_models" => {
                let parsed: SetCanAliasModelsRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::SetCanAliasModels { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(())) => IpcResponse::ok(id, rid, json!({ "updated": true })),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.create_virtual_key" => {
                let parsed: CreateVirtualKeyRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::CreateVirtualKey { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(resp)) => ok_json(id, rid, resp),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            "ledger.set_virtual_key_status" => {
                let parsed: SetVirtualKeyStatusRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => return err_resp(id, rid, "invalid_payload", e.to_string(), false),
                };
                let (reply, rx) = oneshot::channel();
                if let Err(e) = self
                    .send_cmd(SequencerCmd::SetVirtualKeyStatus { req: parsed, reply })
                    .await
                {
                    return err_resp(id, rid, "overloaded", e.to_string(), true);
                }
                match rx.await {
                    Ok(Ok(())) => IpcResponse::ok(id, rid, json!({ "updated": true })),
                    Ok(Err(e)) => err_resp(id, rid, "ledger_error", e.to_string(), false),
                    Err(_) => err_resp(id, rid, "internal_error", "sequencer dropped".into(), true),
                }
            }
            other => err_resp(
                id,
                rid,
                "unsupported_op",
                format!("unknown ledger-ctrl op '{other}'"),
                false,
            ),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_usage_charge(
    input_tokens: u64,
    output_tokens: u64,
    cached_read_tokens: u64,
    cache_write_tokens: u64,
    reasoning_tokens: u64,
    input_rate_per_1m: NanoUsd,
    output_rate_per_1m: NanoUsd,
    cache_read_bps: u32,
    cache_write_bps: u32,
    reasoning_out_bps: u32,
) -> Result<NanoUsd, MathError> {
    let normal_input =
        input_tokens.saturating_sub(cached_read_tokens.saturating_add(cache_write_tokens));
    let c_in = NanoUsd::cost_for_tokens_per_1m(normal_input, input_rate_per_1m)?;
    let read_rate = scale_rate_bps(input_rate_per_1m, cache_read_bps)?;
    let c_read = NanoUsd::cost_for_tokens_per_1m(cached_read_tokens, read_rate)?;
    let write_rate = scale_rate_bps(input_rate_per_1m, cache_write_bps)?;
    let c_write = NanoUsd::cost_for_tokens_per_1m(cache_write_tokens, write_rate)?;
    let c_out = NanoUsd::cost_for_tokens_per_1m(output_tokens, output_rate_per_1m)?;
    let reason_rate = scale_rate_bps(output_rate_per_1m, reasoning_out_bps)?;
    let c_reason = NanoUsd::cost_for_tokens_per_1m(reasoning_tokens, reason_rate)?;
    c_in.checked_add(c_read)?
        .checked_add(c_write)?
        .checked_add(c_out)?
        .checked_add(c_reason)
}

fn scale_rate_bps(rate: NanoUsd, ratio_bps: u32) -> Result<NanoUsd, MathError> {
    if rate.raw() < 0 {
        return Err(MathError::NegativePrice(rate.raw()));
    }
    let num = i128::from(rate.raw())
        .checked_mul(i128::from(ratio_bps))
        .ok_or(MathError::Overflow)?;
    let rounded = num
        .checked_add(brainy_types::BPS_DENOMINATOR - 1)
        .ok_or(MathError::Overflow)?
        / brainy_types::BPS_DENOMINATOR;
    i64::try_from(rounded)
        .map(NanoUsd::new)
        .map_err(|_| MathError::Overflow)
}

pub(crate) fn load_ancestor_chain(
    conn: &Connection,
    leaf_account_id: &str,
) -> Result<Vec<AccountRow>, LedgerError> {
    let mut rev_chain = Vec::new();
    let mut current = Some(leaf_account_id.to_string());
    let mut steps: u8 = 0;

    while let Some(id) = current {
        steps = steps.saturating_add(1);
        if steps > MAX_RESELLER_DEPTH + 1 {
            return Err(LedgerError::Conflict(
                "ancestor chain exceeded safety guard".into(),
            ));
        }
        let row = conn
            .query_row(
                "SELECT id, parent_id, role, status, balance_nano, reserved_nano
                 FROM accounts WHERE id = ?1",
                params![id],
                |r| {
                    let status_s: String = r.get(3)?;
                    Ok(AccountRow {
                        id: r.get(0)?,
                        parent_id: r.get(1)?,
                        role: r.get(2)?,
                        status: parse_status(&status_s),
                        balance_nano: r.get(4)?,
                        reserved_nano: r.get(5)?,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| LedgerError::NotFound(format!("account {id}")))?;
        current = row.parent_id.clone();
        rev_chain.push(row);
    }
    rev_chain.reverse();
    Ok(rev_chain)
}

fn lookup_active_markup(
    conn: &Connection,
    account_id: &str,
    model_id: &str,
    now_ms: i64,
) -> Result<(u32, u32), LedgerError> {
    let exact: Option<(i64, i64)> = conn
        .query_row(
            "SELECT input_markup_bps, output_markup_bps
             FROM reseller_markup_versions
             WHERE account_id = ?1 AND model_id = ?2
               AND effective_from <= ?3
               AND (effective_until IS NULL OR effective_until > ?3)
             ORDER BY effective_from DESC LIMIT 1",
            params![account_id, model_id, now_ms],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((i, o)) = exact {
        return Ok((u32::try_from(i).unwrap_or(0), u32::try_from(o).unwrap_or(0)));
    }
    let wildcard: Option<(i64, i64)> = conn
        .query_row(
            "SELECT input_markup_bps, output_markup_bps
             FROM reseller_markup_versions
             WHERE account_id = ?1 AND model_id = '*'
               AND effective_from <= ?2
               AND (effective_until IS NULL OR effective_until > ?2)
             ORDER BY effective_from DESC LIMIT 1",
            params![account_id, now_ms],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(wildcard
        .map(|(i, o)| (u32::try_from(i).unwrap_or(0), u32::try_from(o).unwrap_or(0)))
        .unwrap_or((0, 0)))
}

fn find_existing_entry(
    tx: &rusqlite::Transaction<'_>,
    request_id: &str,
    account_id: &str,
    entry_type: &str,
) -> Result<Option<(i64, i64, Vec<u8>)>, LedgerError> {
    let row = tx
        .query_row(
            "SELECT seq, balance_after_nano, entry_hash
             FROM ledger_entries
             WHERE request_id = ?1 AND account_id = ?2 AND entry_type = ?3
             LIMIT 1",
            params![request_id, account_id, entry_type],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    Ok(row)
}

fn reject_for_status(status: NodeStatus) -> PreflightPermit {
    match status {
        NodeStatus::Revoked => reject_permit(401, "key_revoked", None),
        NodeStatus::Suspended => reject_permit(403, "account_suspended", None),
        NodeStatus::FrozenFunds => reject_permit(403, "wallet_frozen", None),
        NodeStatus::Active => reject_permit(200, "ok", None),
    }
}

fn reject_permit(http_status: u16, code: &str, retry_after_sec: Option<u64>) -> PreflightPermit {
    PreflightPermit {
        allowed: false,
        http_status,
        error_code: Some(code.to_string()),
        retry_after_sec,
        virtual_key_id: None,
        account_id: None,
        ancestor_chain: Vec::new(),
        mapping_mode: None,
        pinned_slot_id: None,
        routing_pool_id: None,
        fallback_mode: FallbackMode::Auto,
        primary_buy_price_ceiling_nano: NanoUsd::ZERO,
        primary_buy_output_price_ceiling_nano: None,
        primary_sell_price_ceiling_nano: NanoUsd::ZERO,
        price_version_id: None,
        resolved_sku_id: None,
        migrated_from_sku_id: None,
        served_appearance_name: None,
        max_tokens_cap: None,
        reserved_nano: NanoUsd::ZERO,
        reservation_ttl_sec: 0,
        concurrency_lease_id: None,
        key_tag_hash: None,
    }
}

fn ok_json<T: Serialize>(id: u64, request_id: RequestId, payload: T) -> IpcResponse {
    match serde_json::to_value(payload) {
        Ok(v) => IpcResponse::ok(id, request_id, v),
        Err(e) => err_resp(id, request_id, "codec_error", e.to_string(), false),
    }
}

fn err_resp(
    id: u64,
    request_id: RequestId,
    code: &str,
    msg: String,
    retryable: bool,
) -> IpcResponse {
    IpcResponse::err(id, request_id, code, msg, retryable)
}

fn status_to_str(s: NodeStatus) -> &'static str {
    match s {
        NodeStatus::Active => "active",
        NodeStatus::FrozenFunds => "frozen_funds",
        NodeStatus::Suspended => "suspended",
        NodeStatus::Revoked => "revoked",
    }
}

fn parse_status(s: &str) -> NodeStatus {
    match s {
        "active" => NodeStatus::Active,
        "frozen_funds" => NodeStatus::FrozenFunds,
        "suspended" => NodeStatus::Suspended,
        _ => NodeStatus::Revoked,
    }
}

pub(crate) fn mapping_to_str(m: MappingMode) -> &'static str {
    match m {
        MappingMode::Pooled1ToMany => "pooled_1_to_many",
        MappingMode::Dedicated1To1 => "dedicated_1_to_1",
    }
}

pub(crate) fn parse_mapping(s: &str) -> MappingMode {
    if s == "dedicated_1_to_1" {
        MappingMode::Dedicated1To1
    } else {
        MappingMode::Pooled1ToMany
    }
}

fn fallback_to_str(f: FallbackMode) -> &'static str {
    match f {
        FallbackMode::Strict => "strict",
        FallbackMode::Auto => "auto",
        FallbackMode::NoFail => "no_fail",
    }
}

fn parse_fallback(s: &str) -> FallbackMode {
    match s {
        "strict" => FallbackMode::Strict,
        "no_fail" => FallbackMode::NoFail,
        _ => FallbackMode::Auto,
    }
}

pub(crate) fn provider_to_str(p: brainy_types::ProviderKind) -> &'static str {
    match p {
        brainy_types::ProviderKind::Openrouter => "openrouter",
        brainy_types::ProviderKind::TencentTokenhub => "tencent_tokenhub",
        brainy_types::ProviderKind::GenericOpenai => "generic_openai",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainy_types::ProviderKind;
    use std::sync::atomic::{AtomicI64, Ordering};

    struct FakeClock(AtomicI64);
    impl FakeClock {
        fn new(ms: i64) -> Self {
            Self(AtomicI64::new(ms))
        }
        fn set(&self, ms: i64) {
            self.0.store(ms, Ordering::SeqCst);
        }
    }
    impl LedgerClock for FakeClock {
        fn now_ms(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn setup_hierarchy(clock: Arc<FakeClock>) -> (PathBuf, LedgerEngine, String) {
        let dir = std::env::temp_dir().join(format!("brainy-ledger-test-{}", RequestId::new_v7()));
        let db_path = dir.join("ledger.db");
        let pepper = [7_u8; 32];
        let mut engine = LedgerEngine::open(&db_path, pepper, clock).unwrap();

        // Root -> Reseller A (+20%) -> Reseller B (+10%) -> User U
        engine
            .create_account(NewAccount {
                id: "root".into(),
                parent_id: None,
                role: "root".into(),
                email: "root@brainy.local".into(),
                password_hash: "argon2id$stub".into(),
                low_balance_alert_nano: NanoUsd::ZERO,
            })
            .unwrap();
        engine
            .create_account(NewAccount {
                id: "res_a".into(),
                parent_id: Some("root".into()),
                role: "reseller".into(),
                email: "a@reseller.local".into(),
                password_hash: "argon2id$stub".into(),
                low_balance_alert_nano: NanoUsd::new(100_000_000),
            })
            .unwrap();
        engine
            .create_account(NewAccount {
                id: "res_b".into(),
                parent_id: Some("res_a".into()),
                role: "reseller".into(),
                email: "b@reseller.local".into(),
                password_hash: "argon2id$stub".into(),
                low_balance_alert_nano: NanoUsd::new(100_000_000),
            })
            .unwrap();
        engine
            .create_account(NewAccount {
                id: "user_u".into(),
                parent_id: Some("res_b".into()),
                role: "user".into(),
                email: "u@customer.local".into(),
                password_hash: "argon2id$stub".into(),
                low_balance_alert_nano: NanoUsd::new(500_000_000), // $0.50 alert
            })
            .unwrap();

        // Top up prepaid wallets ($1.00 each).
        for acc in ["res_a", "res_b", "user_u"] {
            engine
                .credit_external(&CreditExternalRequest {
                    request_id: RequestId::new_v7(),
                    account_id: acc.into(),
                    amount_nano: NanoUsd::new(1_000_000_000),
                    source: "stripe".into(),
                    meta: json!({}),
                })
                .unwrap();
        }

        engine
            .create_product(NewProduct {
                id: "prod_shared".into(),
                name: "Shared Pool".into(),
                mapping_mode: MappingMode::Pooled1ToMany,
                allows_stateful: false,
                allows_child_keys: true,
                default_pool_id: Some("pool_default".into()),
            })
            .unwrap();

        let key_hash = engine
            .create_virtual_key(NewVirtualKey {
                id: "vk_u".into(),
                account_id: "user_u".into(),
                parent_key_id: None,
                product_id: "prod_shared".into(),
                raw_key: "sk-br-testkey-0001".into(),
                name: "User U key".into(),
                fallback_mode: FallbackMode::Auto,
                pinned_slot_id: None,
                credit_limit_nano: None,
                max_child_keys: 0,
                rpm_limit: Some(60),
                tpm_limit: None,
                max_concurrency: 2,
                max_tokens_cap: None,
                allowed_models: None,
                allowed_ips: None,
                expires_at_ms: None,
            })
            .unwrap();

        engine
            .set_reseller_markup("res_a", "deepseek-v3.2", 2_000, 2_000, 0)
            .unwrap(); // +20%
        engine
            .set_reseller_markup("res_b", "deepseek-v3.2", 1_000, 1_000, 0)
            .unwrap(); // +10%

        // Effective-dated price schedule: Dec 1 = $0.10/$0.20; Dec 31 = $0.20/$0.40
        engine
            .sync_supply_schedule(&SyncSupplyScheduleRequest {
                catalog_version: 1,
                entries: vec![
                    SupplyPriceEntry {
                        price_version_id: "pv_dec01".into(),
                        model_id: "deepseek-v3.2".into(),
                        display_name: "DeepSeek V3.2".into(),
                        provider_kind: ProviderKind::TencentTokenhub,
                        is_primary_route: true,
                        provider_currency: "USD".into(),
                        seller_currency: "USD".into(),
                        manual_fx_rate_micros: 1_000_000,
                        base_input_nano_per_1m: NanoUsd::new(100_000_000),
                        base_output_nano_per_1m: NanoUsd::new(200_000_000),
                        cache_read_ratio_bps: 1000,
                        cache_write_ratio_bps: 10_000,
                        reasoning_output_ratio_bps: 10_000,
                        effective_from_ms: 1_796_083_200_000, // 2026-12-01
                        effective_until_ms: None,
                    },
                    SupplyPriceEntry {
                        price_version_id: "pv_dec31".into(),
                        model_id: "deepseek-v3.2".into(),
                        display_name: "DeepSeek V3.2".into(),
                        provider_kind: ProviderKind::TencentTokenhub,
                        is_primary_route: true,
                        provider_currency: "USD".into(),
                        seller_currency: "USD".into(),
                        manual_fx_rate_micros: 1_000_000,
                        base_input_nano_per_1m: NanoUsd::new(200_000_000),
                        base_output_nano_per_1m: NanoUsd::new(400_000_000),
                        cache_read_ratio_bps: 1000,
                        cache_write_ratio_bps: 10_000,
                        reasoning_output_ratio_bps: 10_000,
                        effective_from_ms: 1_798_675_200_000, // 2026-12-31 00:00:00Z
                        effective_until_ms: None,
                    },
                ],
            })
            .unwrap();

        (dir, engine, to_hex(&key_hash))
    }

    #[test]
    fn waterfall_midnight_cutover_dual_alerts_and_hash_chain_integrity() {
        let dec30_235955 = 1_798_675_195_000_i64;
        let dec31_000010 = 1_798_675_210_000_i64;
        let clock = Arc::new(FakeClock::new(dec30_235955));
        let (dir, mut engine, key_hash_hex) = setup_hierarchy(Arc::clone(&clock));

        // 1. In-flight request starts Dec 30 23:59:55 -> freezes pv_dec01 ($0.10 / $0.20).
        let req1 = RequestId::new_v7();
        let permit1 = engine
            .preflight(&PreflightRequest {
                key_prefix: "sk-br-test".into(),
                key_hash_hex: key_hash_hex.clone(),
                requested_model: "deepseek-v3.2".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 1_000_000,
                request_id: req1,
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(permit1.allowed);
        assert_eq!(permit1.price_version_id.as_deref(), Some("pv_dec01"));

        // Advance clock past midnight into Dec 31 BEFORE req1 settles!
        clock.set(dec31_000010);

        // req1 MUST still settle on frozen pv_dec01 rates:
        // Base = $0.10 in + $0.20 out = $0.30; Reseller A (+20%) sells $0.36; Reseller B (+10%) sells $0.396
        let receipt1 = engine
            .settle(&SettleRequest {
                request_id: req1,
                concurrency_lease_id: permit1.concurrency_lease_id.unwrap(),
                upstream_slot_id: "slot-th-1".into(),
                provider_kind: ProviderKind::TencentTokenhub,
                upstream_generation_id: None,
                requested_model: "deepseek-v3.2".into(),
                served_model: "deepseek-v3.2".into(),
                requested_sku_id: None,
                served_sku_id: None,
                is_fallback: false,
                price_version_id: Some("pv_dec01".into()),
                input_tokens: 1_000_000,
                output_tokens: 1_000_000,
                cached_read_tokens: 0,
                cache_write_tokens: 0,
                reasoning_tokens: 0,
                upstream_cost_nano: NanoUsd::new(300_000_000),
                route_buy_input_nano_per_1m: NanoUsd::new(100_000_000),
                route_buy_output_nano_per_1m: NanoUsd::new(200_000_000),
                route_base_sell_input_nano_per_1m: None,
                route_base_sell_output_nano_per_1m: None,
                ttft_ms: Some(120),
                total_ms: Some(900),
                disconnected_early: false,
            })
            .unwrap();
        assert!(receipt1.settled);
        // Check exact hop charges: Root (index 0), Reseller A (1), Reseller B (2), User U (3)
        assert_eq!(
            receipt1.per_hop_charges[1].buy_nano,
            NanoUsd::new(300_000_000)
        );
        assert_eq!(
            receipt1.per_hop_charges[1].margin_nano,
            NanoUsd::new(60_000_000)
        );
        assert_eq!(
            receipt1.per_hop_charges[2].buy_nano,
            NanoUsd::new(360_000_000)
        );
        assert_eq!(
            receipt1.per_hop_charges[2].margin_nano,
            NanoUsd::new(36_000_000)
        );
        assert_eq!(
            receipt1.per_hop_charges[3].buy_nano,
            NanoUsd::new(396_000_000)
        );

        // 2. New request at Dec 31 00:00:10 -> automatically picks pv_dec31 ($0.20 / $0.40)!
        let req2 = RequestId::new_v7();
        let permit2 = engine
            .preflight(&PreflightRequest {
                key_prefix: "sk-br-test".into(),
                key_hash_hex: key_hash_hex.clone(),
                requested_model: "deepseek-v3.2".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 500_000,
                request_id: req2,
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(permit2.allowed);
        assert_eq!(permit2.price_version_id.as_deref(), Some("pv_dec31"));

        // Settle req2 with huge output (grace overdraft pushes User U below $0.50 alert threshold & negative!).
        let _ = engine
            .settle(&SettleRequest {
                request_id: req2,
                concurrency_lease_id: permit2.concurrency_lease_id.unwrap(),
                upstream_slot_id: "slot-th-1".into(),
                provider_kind: ProviderKind::TencentTokenhub,
                upstream_generation_id: None,
                requested_model: "deepseek-v3.2".into(),
                served_model: "deepseek-v3.2".into(),
                requested_sku_id: None,
                served_sku_id: None,
                is_fallback: false,
                price_version_id: Some("pv_dec31".into()),
                input_tokens: 500_000,
                output_tokens: 2_000_000, // large output -> grace overdraft!
                cached_read_tokens: 0,
                cache_write_tokens: 0,
                reasoning_tokens: 0,
                upstream_cost_nano: NanoUsd::new(900_000_000),
                route_buy_input_nano_per_1m: NanoUsd::new(200_000_000),
                route_buy_output_nano_per_1m: NanoUsd::new(400_000_000),
                route_base_sell_input_nano_per_1m: None,
                route_base_sell_output_nano_per_1m: None,
                ttft_ms: Some(150),
                total_ms: Some(2500),
                disconnected_early: false,
            })
            .unwrap();

        // Next request MUST be blocked with 402 insufficient_balance.
        let permit3 = engine
            .preflight(&PreflightRequest {
                key_prefix: "sk-br-test".into(),
                key_hash_hex: key_hash_hex.clone(),
                requested_model: "deepseek-v3.2".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 100,
                request_id: RequestId::new_v7(),
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(!permit3.allowed);
        assert_eq!(permit3.http_status, 402);

        // Verify DEC-016 dual-recipient low-balance alert in outbox (User U + Reseller B!).
        let reader = engine.open_concurrent_reader().unwrap();
        let notify_events = read_outbox_pull(
            &reader,
            &OutboxPullRequest {
                consumer_name: "brainy-notify".into(),
                topic: Some("notify".into()),
                after_seq: 0,
                limit: 50,
            },
        )
        .unwrap();
        let low_bal = notify_events
            .events
            .iter()
            .find(|e| e.event_type == "low_balance" && e.payload_json.contains("user_u"))
            .unwrap();
        assert!(low_bal.payload_json.contains("u@customer.local"));
        assert!(low_bal.payload_json.contains("b@reseller.local"));

        // Verify full conservation & BLAKE3 hash chain!
        let verified_count = engine.verify_integrity().unwrap();
        assert!(verified_count >= 9);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn voucher_escrow_subtree_scope_reservation_reaper_and_stateful_gate() {
        let clock = Arc::new(FakeClock::new(1_797_000_000_000));
        let (dir, mut engine, key_hash_hex) = setup_hierarchy(Arc::clone(&clock));

        // 1. Stateful endpoint blocked on 1:Many key with 403.
        let stateful_reject = engine
            .preflight(&PreflightRequest {
                key_prefix: "sk-br-test".into(),
                key_hash_hex: key_hash_hex.clone(),
                requested_model: "deepseek-v3.2".into(),
                endpoint_kind: EndpointKind::Stateful,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 100,
                request_id: RequestId::new_v7(),
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(!stateful_reject.allowed);
        assert_eq!(stateful_reject.http_status, 403);

        // 2. Reseller B mints $0.25 voucher -> escrowed from Reseller B, redeemable ONLY inside B's subtree.
        engine
            .mint_voucher(
                "vch_1",
                "CODE-B-25",
                "res_b",
                NanoUsd::new(250_000_000),
                None,
            )
            .unwrap();
        // Reseller A (parent, NOT in B's subtree) cannot redeem B's voucher!
        assert!(
            engine
                .redeem_voucher("CODE-B-25", "res_a", RequestId::new_v7())
                .is_err()
        );
        // User U (child of B) CAN redeem it once; double-redeem fails!
        let credited = engine
            .redeem_voucher("CODE-B-25", "user_u", RequestId::new_v7())
            .unwrap();
        assert_eq!(credited, NanoUsd::new(250_000_000));
        assert!(
            engine
                .redeem_voucher("CODE-B-25", "user_u", RequestId::new_v7())
                .is_err()
        );

        // 3. TTL Reservation Crash Recovery (DEC-025).
        let crashed_req = RequestId::new_v7();
        let permit = engine
            .preflight(&PreflightRequest {
                key_prefix: "sk-br-test".into(),
                key_hash_hex: key_hash_hex.clone(),
                requested_model: "deepseek-v3.2".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 100_000,
                request_id: crashed_req,
                gateway_instance_id: "gw-crash".into(),
            })
            .unwrap();
        assert!(permit.allowed);
        clock.set(1_797_000_000_000 + DEFAULT_RESERVATION_TTL_MS + 1);
        let reaped = engine.reap_expired_reservations().unwrap();
        assert_eq!(reaped, 1);

        // 4. Suspended reseller blocks descendant User U with 403 (even with positive balance!).
        engine
            .set_account_status("res_a", NodeStatus::Suspended)
            .unwrap();
        let suspended_reject = engine
            .preflight(&PreflightRequest {
                key_prefix: "sk-br-test".into(),
                key_hash_hex,
                requested_model: "deepseek-v3.2".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 100,
                request_id: RequestId::new_v7(),
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(!suspended_reject.allowed);
        assert_eq!(suspended_reject.http_status, 403);
        assert_eq!(
            suspended_reject.error_code.as_deref(),
            Some("account_suspended")
        );

        // Conservation & BLAKE3 hash chain still 100% valid across all operations!
        assert!(engine.verify_integrity().unwrap() > 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn af_unix_rt_and_ctrl_socket_round_trip_and_isolation() {
        let clock = Arc::new(FakeClock::new(1_797_000_000_000));
        let (dir, engine, key_hash_hex) = setup_hierarchy(Arc::clone(&clock));
        let sequencer = Arc::new(LedgerSequencer::spawn(engine, 64).unwrap());

        let rt_sock = dir.join("ledger-rt.sock");
        let ctrl_sock = dir.join("ledger-ctrl.sock");
        let rt_listener = brainy_ipc::bind_unix_socket(&rt_sock).unwrap();
        let ctrl_listener = brainy_ipc::bind_unix_socket(&ctrl_sock).unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        let seq_rt = Arc::clone(&sequencer);
        let rt_rx = shutdown_rx.clone();
        let rt_task = tokio::spawn(async move {
            let _ = brainy_ipc::serve_unix_socket(
                rt_listener,
                32,
                rt_rx,
                Arc::new(move |req| {
                    let s = Arc::clone(&seq_rt);
                    async move { s.handle_rt_request(req).await }
                }),
            )
            .await;
        });

        let seq_ctrl = Arc::clone(&sequencer);
        let ctrl_task = tokio::spawn(async move {
            let _ = brainy_ipc::serve_unix_socket(
                ctrl_listener,
                32,
                shutdown_rx,
                Arc::new(move |req| {
                    let s = Arc::clone(&seq_ctrl);
                    async move { s.handle_ctrl_request(req).await }
                }),
            )
            .await;
        });

        let rt_client = brainy_ipc::IpcClient::new(&rt_sock, brainy_ipc::RetryPolicy::default());
        let ctrl_client =
            brainy_ipc::IpcClient::new(&ctrl_sock, brainy_ipc::RetryPolicy::default());

        // 1. Least privilege: control op rejected on ledger-rt.sock!
        let bad_resp = rt_client
            .call(&IpcRequest::new(
                1,
                RequestId::new_v7(),
                "brainy-gateway",
                "ledger.verify_integrity",
                json!({}),
            ))
            .await
            .unwrap();
        assert!(!bad_resp.ok);
        assert_eq!(
            bad_resp.error.as_ref().map(|e| e.code.as_str()),
            Some("unsupported_op")
        );

        // 2. Full preflight -> settle over ledger-rt.sock!
        let req_id = RequestId::new_v7();
        let pre_resp = rt_client
            .call(&IpcRequest::new(
                2,
                req_id,
                "brainy-gateway",
                "ledger.preflight",
                serde_json::to_value(&PreflightRequest {
                    key_prefix: "sk-br-test".into(),
                    key_hash_hex: key_hash_hex.clone(),
                    requested_model: "deepseek-v3.2".into(),
                    endpoint_kind: EndpointKind::Chat,
                    client_ip: "1.2.3.4".into(),
                    est_input_tokens: 1_000,
                    request_id: req_id,
                    gateway_instance_id: "gw-ipc".into(),
                })
                .unwrap(),
            ))
            .await
            .unwrap();
        assert!(pre_resp.ok);
        let permit: PreflightPermit = serde_json::from_value(pre_resp.payload.unwrap()).unwrap();
        assert!(permit.allowed);

        let settle_resp = rt_client
            .call(&IpcRequest::new(
                3,
                req_id,
                "brainy-gateway",
                "ledger.settle",
                serde_json::to_value(&SettleRequest {
                    request_id: req_id,
                    concurrency_lease_id: permit.concurrency_lease_id.unwrap(),
                    upstream_slot_id: "slot-1".into(),
                    provider_kind: ProviderKind::TencentTokenhub,
                    upstream_generation_id: Some("gen-1".into()),
                    requested_model: "deepseek-v3.2".into(),
                    served_model: "deepseek-v3.2".into(),
                    requested_sku_id: None,
                    served_sku_id: None,
                    is_fallback: false,
                    price_version_id: permit.price_version_id,
                    input_tokens: 1_000,
                    output_tokens: 500,
                    cached_read_tokens: 0,
                    cache_write_tokens: 0,
                    reasoning_tokens: 0,
                    upstream_cost_nano: NanoUsd::new(500),
                    route_buy_input_nano_per_1m: NanoUsd::new(140_000_000),
                    route_buy_output_nano_per_1m: NanoUsd::new(280_000_000),
                    route_base_sell_input_nano_per_1m: None,
                    route_base_sell_output_nano_per_1m: None,
                    ttft_ms: Some(120),
                    total_ms: Some(450),
                    disconnected_early: false,
                })
                .unwrap(),
            ))
            .await
            .unwrap();
        assert!(settle_resp.ok);

        // 3. Control plane: stream_entries + outbox.pull + outbox.ack + verify_integrity!
        let stream_resp = ctrl_client
            .call(&IpcRequest::new(
                4,
                RequestId::new_v7(),
                "brainy-chain",
                "ledger.stream_entries",
                serde_json::to_value(&StreamEntriesRequest {
                    after_seq: 0,
                    limit: 50,
                })
                .unwrap(),
            ))
            .await
            .unwrap();
        assert!(stream_resp.ok);
        let streamed: StreamEntriesResponse =
            serde_json::from_value(stream_resp.payload.unwrap()).unwrap();
        assert!(!streamed.entries.is_empty());

        let pull_resp = ctrl_client
            .call(&IpcRequest::new(
                5,
                RequestId::new_v7(),
                "brainy-meter",
                "outbox.pull",
                serde_json::to_value(&OutboxPullRequest {
                    consumer_name: "brainy-meter".into(),
                    topic: Some("meter".into()),
                    after_seq: 0,
                    limit: 10,
                })
                .unwrap(),
            ))
            .await
            .unwrap();
        assert!(pull_resp.ok);
        let pulled: OutboxPullResponse =
            serde_json::from_value(pull_resp.payload.unwrap()).unwrap();
        assert_eq!(pulled.events.len(), 1);

        let ack_resp = ctrl_client
            .call(&IpcRequest::new(
                6,
                RequestId::new_v7(),
                "brainy-meter",
                "outbox.ack",
                serde_json::to_value(&OutboxAckRequest {
                    consumer_name: "brainy-meter".into(),
                    last_acked_seq: pulled.events[0].seq,
                })
                .unwrap(),
            ))
            .await
            .unwrap();
        assert!(ack_resp.ok);

        let integrity_resp = ctrl_client
            .call(&IpcRequest::new(
                7,
                RequestId::new_v7(),
                "brainy-init",
                "ledger.verify_integrity",
                json!({}),
            ))
            .await
            .unwrap();
        assert!(integrity_resp.ok);

        let _ = shutdown_tx.send(true);
        let _ = rt_task.await;
        let _ = ctrl_task.await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sku_lifecycle_reseller_catalog_aliasing_cutover_and_nofail_settle() {
        let t0: i64 = 1_800_000_000_000;
        let retire_at: i64 = t0 + 86_400_000;
        let clock = Arc::new(FakeClock::new(t0));
        let (dir, mut engine, _legacy_key_hex) = setup_hierarchy(Arc::clone(&clock));

        // 1. Reseller A enables auto_add_new_skus (+20% default); Reseller B disables auto_add_new_skus (+10% default).
        engine
            .update_reseller_settings(&UpdateResellerSettingsRequest {
                account_id: "res_a".into(),
                auto_add_new_skus: true,
                default_input_markup_bps: 2_000,
                default_output_markup_bps: 2_000,
            })
            .unwrap();
        engine
            .update_reseller_settings(&UpdateResellerSettingsRequest {
                account_id: "res_b".into(),
                auto_add_new_skus: false,
                default_input_markup_bps: 1_000,
                default_output_markup_bps: 1_000,
            })
            .unwrap();

        // 2. Admin adds SKU 101 (buy $0.10/$0.20, base_sell $0.15/$0.30). Negative margin rejected!
        let bad_sku = UpsertLedgerSkuRequest {
            sku_id: "bad".into(),
            internal_name: "bad".into(),
            appearance_name: "bad".into(),
            access_mode: MappingMode::Pooled1ToMany,
            platform_id: ProviderKind::TencentTokenhub,
            upstream_model_id: "deepseek-v3.2".into(),
            provider_currency: "USD".into(),
            seller_currency: "USD".into(),
            manual_fx_rate_micros: 1_000_000,
            buy_input_nano_per_1m: NanoUsd::new(200_000_000),
            buy_output_nano_per_1m: NanoUsd::new(400_000_000),
            base_sell_input_nano_per_1m: NanoUsd::new(150_000_000),
            base_sell_output_nano_per_1m: NanoUsd::new(400_000_000),
            cache_read_ratio_bps: 2_500,
            cache_write_ratio_bps: 10_000,
            reasoning_output_ratio_bps: 10_000,
            fallback_sku_ids: vec![],
        };
        assert!(engine.upsert_sku(&bad_sku).is_err());

        let sku_101 = UpsertLedgerSkuRequest {
            sku_id: "101".into(),
            internal_name: "tencent-deepseek-flash".into(),
            appearance_name: "deepseek-flash_t".into(),
            access_mode: MappingMode::Pooled1ToMany,
            platform_id: ProviderKind::TencentTokenhub,
            upstream_model_id: "deepseek-v3.2".into(),
            provider_currency: "USD".into(),
            seller_currency: "USD".into(),
            manual_fx_rate_micros: 1_000_000,
            buy_input_nano_per_1m: NanoUsd::new(100_000_000),
            buy_output_nano_per_1m: NanoUsd::new(200_000_000),
            base_sell_input_nano_per_1m: NanoUsd::new(150_000_000),
            base_sell_output_nano_per_1m: NanoUsd::new(300_000_000),
            cache_read_ratio_bps: 2_500,
            cache_write_ratio_bps: 10_000,
            reasoning_output_ratio_bps: 10_000,
            fallback_sku_ids: vec!["102".into()],
        };
        engine.upsert_sku(&sku_101).unwrap();

        // Immutability check: changing price on SKU 101 in-place MUST fail!
        let mut mutated_101 = sku_101.clone();
        mutated_101.base_sell_input_nano_per_1m = NanoUsd::new(180_000_000);
        assert!(engine.upsert_sku(&mutated_101).is_err());

        // Verify Reseller A auto-added SKU 101 (+20%) while Reseller B has it disabled until manually enabled!
        let cat_a = engine.list_reseller_catalog("res_a").unwrap();
        assert!(cat_a.items[0].enabled);
        assert_eq!(cat_a.items[0].input_markup_bps, 2_000);
        assert_eq!(cat_a.items[0].effective_appearance_name, "deepseek-flash_t");
        let cat_b = engine.list_reseller_catalog("res_b").unwrap();
        assert!(!cat_b.items[0].enabled);

        // 3. Admin-gated custom appearance names (DEC-019): blocked when can_alias_models=false!
        assert!(
            engine
                .upsert_reseller_sku(&UpsertResellerSkuRequest {
                    account_id: "res_a".into(),
                    sku_id: "101".into(),
                    enabled: true,
                    input_markup_bps: 2_000,
                    output_markup_bps: 2_000,
                    custom_appearance_name: Some("Model A".into()),
                })
                .is_err()
        );
        // Enable aliasing on Reseller A ONLY; Reseller B inherits "Model A" read-only!
        engine.set_can_alias_models("res_a", true).unwrap();
        let item_a = engine
            .upsert_reseller_sku(&UpsertResellerSkuRequest {
                account_id: "res_a".into(),
                sku_id: "101".into(),
                enabled: true,
                input_markup_bps: 2_000,
                output_markup_bps: 2_000,
                custom_appearance_name: Some("Model A".into()),
            })
            .unwrap();
        assert_eq!(item_a.effective_appearance_name, "Model A");

        let item_b = engine
            .upsert_reseller_sku(&UpsertResellerSkuRequest {
                account_id: "res_b".into(),
                sku_id: "101".into(),
                enabled: true,
                input_markup_bps: 1_000,
                output_markup_bps: 1_000,
                custom_appearance_name: None,
            })
            .unwrap();
        assert_eq!(item_b.parent_appearance_name, "Model A");
        assert_eq!(item_b.effective_appearance_name, "Model A");
        assert!(!item_b.can_edit_appearance_name);

        // 4. End-user-only fallback_mode: reseller key with NoFail MUST be rejected!
        assert!(
            engine
                .create_virtual_key_v2(&CreateVirtualKeyRequest {
                    id: "vk_res_bad".into(),
                    account_id: "res_a".into(),
                    parent_key_id: None,
                    access_mode: MappingMode::Pooled1ToMany,
                    product_id: None,
                    raw_key: "sk-br-res-bad-123".into(),
                    name: "Reseller key".into(),
                    fallback_mode: FallbackMode::NoFail,
                    pinned_slot_id: None,
                    credit_limit_nano: None,
                    max_child_keys: 0,
                    rpm_limit: None,
                    tpm_limit: None,
                    max_concurrency: 5,
                    max_tokens_cap: None,
                    allowed_models: None,
                    allowed_ips: None,
                    expires_at_ms: None,
                })
                .is_err()
        );

        // Create end-user NoFail key subscribed only to SKU 101!
        let user_raw_key = "sk-br-sku-user-nofail-999";
        let vk_resp = engine
            .create_virtual_key_v2(&CreateVirtualKeyRequest {
                id: "vk_sku_user".into(),
                account_id: "user_u".into(),
                parent_key_id: None,
                access_mode: MappingMode::Pooled1ToMany,
                product_id: None,
                raw_key: user_raw_key.into(),
                name: "User SKU Key".into(),
                fallback_mode: FallbackMode::NoFail,
                pinned_slot_id: None,
                credit_limit_nano: None,
                max_child_keys: 0,
                rpm_limit: None,
                tpm_limit: None,
                max_concurrency: 5,
                max_tokens_cap: None,
                allowed_models: Some(vec!["101".into()]),
                allowed_ips: None,
                expires_at_ms: None,
            })
            .unwrap();
        assert_eq!(vk_resp.access_mode, MappingMode::Pooled1ToMany);
        let user_key_hex = to_hex(&hash_secret_with_pepper(&[7_u8; 32], user_raw_key));

        // 5. Preflight using Reseller A's appearance name "Model A" -> resolves SKU 101 & exact input+output ceilings!
        let req_fb = RequestId::new_v7();
        let pf1 = engine
            .preflight(&PreflightRequest {
                key_prefix: vk_resp.key_prefix.clone(),
                key_hash_hex: user_key_hex.clone(),
                requested_model: "Model A".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 100_000,
                request_id: req_fb,
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(pf1.allowed);
        assert_eq!(pf1.resolved_sku_id.as_deref(), Some("101"));
        assert_eq!(pf1.migrated_from_sku_id, None);
        assert_eq!(pf1.served_appearance_name.as_deref(), Some("Model A"));
        assert_eq!(
            pf1.primary_buy_price_ceiling_nano,
            NanoUsd::new(100_000_000)
        );
        assert_eq!(
            pf1.primary_buy_output_price_ceiling_nano,
            Some(NanoUsd::new(200_000_000))
        );

        // Settle via NoFail fallback SKU 102 (buy $0.30/$0.60, base_sell $0.36/$0.72) on 100k in + 50k out:
        // Root sell = $0.072; R1 (+20%) = $0.0864; R2 (+10%) = $0.09504 -> User U pays $0.09504!
        let fb_receipt = engine
            .settle(&SettleRequest {
                request_id: req_fb,
                concurrency_lease_id: pf1.concurrency_lease_id.unwrap(),
                upstream_slot_id: "or-1".into(),
                provider_kind: ProviderKind::Openrouter,
                upstream_generation_id: Some("gen-or-fb".into()),
                requested_model: "Model A".into(),
                served_model: "102".into(),
                requested_sku_id: Some("101".into()),
                served_sku_id: Some("102".into()),
                is_fallback: true,
                price_version_id: Some("sku:102".into()),
                input_tokens: 100_000,
                output_tokens: 50_000,
                cached_read_tokens: 0,
                cache_write_tokens: 0,
                reasoning_tokens: 0,
                upstream_cost_nano: NanoUsd::new(60_000_000),
                route_buy_input_nano_per_1m: NanoUsd::new(300_000_000),
                route_buy_output_nano_per_1m: NanoUsd::new(600_000_000),
                route_base_sell_input_nano_per_1m: Some(NanoUsd::new(360_000_000)),
                route_base_sell_output_nano_per_1m: Some(NanoUsd::new(720_000_000)),
                ttft_ms: Some(120),
                total_ms: Some(600),
                disconnected_early: false,
            })
            .unwrap();
        assert!(fb_receipt.settled);
        assert_eq!(
            fb_receipt.per_hop_charges[0].buy_nano,
            NanoUsd::new(60_000_000)
        );
        assert_eq!(
            fb_receipt.per_hop_charges[0].sell_nano,
            NanoUsd::new(72_000_000)
        );
        assert_eq!(
            fb_receipt.per_hop_charges[1].buy_nano,
            NanoUsd::new(72_000_000)
        );
        assert_eq!(
            fb_receipt.per_hop_charges[1].sell_nano,
            NanoUsd::new(86_400_000)
        );
        assert_eq!(
            fb_receipt.per_hop_charges[2].buy_nano,
            NanoUsd::new(86_400_000)
        );
        assert_eq!(
            fb_receipt.per_hop_charges[2].sell_nano,
            NanoUsd::new(95_040_000)
        );
        assert_eq!(
            fb_receipt.per_hop_charges[3].buy_nano,
            NanoUsd::new(95_040_000)
        );

        // 6. Schedule price change via replacement SKU 103 ($0.20/$0.40 base_sell) effective at retire_at:
        let dep_resp = engine
            .deprecate_sku(&DeprecateSkuRequest {
                old_sku_id: "101".into(),
                replacement_sku: UpsertLedgerSkuRequest {
                    sku_id: "103".into(),
                    internal_name: "tencent-deepseek-flash-v2".into(),
                    appearance_name: "deepseek-flash_t".into(),
                    access_mode: MappingMode::Pooled1ToMany,
                    platform_id: ProviderKind::TencentTokenhub,
                    upstream_model_id: "deepseek-v3.2".into(),
                    provider_currency: "USD".into(),
                    seller_currency: "USD".into(),
                    manual_fx_rate_micros: 1_000_000,
                    buy_input_nano_per_1m: NanoUsd::new(140_000_000),
                    buy_output_nano_per_1m: NanoUsd::new(280_000_000),
                    base_sell_input_nano_per_1m: NanoUsd::new(200_000_000),
                    base_sell_output_nano_per_1m: NanoUsd::new(400_000_000),
                    cache_read_ratio_bps: 2_500,
                    cache_write_ratio_bps: 10_000,
                    reasoning_output_ratio_bps: 10_000,
                    fallback_sku_ids: vec!["102".into()],
                },
                retire_at_ms: retire_at,
            })
            .unwrap();
        assert_eq!(dep_resp.resellers_migrated, 2);
        // Notices sent to Reseller A, Reseller B, AND End-User U (3 active affected accounts)!
        assert_eq!(dep_resp.notifications_queued, 3);

        // Verify white-labeled notices exist in notify outbox with "Model A" for User U (no internal name!).
        let reader = engine.open_concurrent_reader().unwrap();
        let notices = read_outbox_pull(
            &reader,
            &OutboxPullRequest {
                consumer_name: "test-notify".into(),
                topic: Some("notify".into()),
                after_seq: 0,
                limit: 20,
            },
        )
        .unwrap();
        let user_notice = notices
            .events
            .iter()
            .find(|e| {
                e.event_type == "sku_price_change_scheduled" && e.payload_json.contains("user_u")
            })
            .expect("expected white-labeled user notice");
        assert!(
            user_notice
                .payload_json
                .contains("\"visible_appearance_name\":\"Model A\"")
        );
        assert!(!user_notice.payload_json.contains("tencent-deepseek-flash"));

        // Before retire_at: "Model A" still routes to SKU 101.
        let pf_before = engine
            .preflight(&PreflightRequest {
                key_prefix: vk_resp.key_prefix.clone(),
                key_hash_hex: user_key_hex.clone(),
                requested_model: "Model A".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 10_000,
                request_id: RequestId::new_v7(),
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(pf_before.allowed);
        assert_eq!(pf_before.resolved_sku_id.as_deref(), Some("101"));
        assert_eq!(pf_before.migrated_from_sku_id, None);

        // Advance clock to retire_at: "Model A" automatically migrates 101 -> 103 with carried-forward markups!
        clock.set(retire_at);
        let pf_after = engine
            .preflight(&PreflightRequest {
                key_prefix: vk_resp.key_prefix,
                key_hash_hex: user_key_hex,
                requested_model: "Model A".into(),
                endpoint_kind: EndpointKind::Chat,
                client_ip: "1.2.3.4".into(),
                est_input_tokens: 10_000,
                request_id: RequestId::new_v7(),
                gateway_instance_id: "gw-1".into(),
            })
            .unwrap();
        assert!(pf_after.allowed);
        assert_eq!(pf_after.resolved_sku_id.as_deref(), Some("103"));
        assert_eq!(pf_after.migrated_from_sku_id.as_deref(), Some("101"));
        assert_eq!(
            pf_after.primary_buy_price_ceiling_nano,
            NanoUsd::new(140_000_000)
        );
        // Carried-forward: Base sell $0.20 -> R1 (+20%) $0.24 -> R2 (+10%) $0.264!
        assert_eq!(
            pf_after.ancestor_chain[3].buy_input_nano_per_1m,
            NanoUsd::new(264_000_000)
        );

        // Verify migration idempotency + ledger conservation & BLAKE3 chain!
        db::run_migrations(&engine.writer).unwrap();
        engine.verify_integrity().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
