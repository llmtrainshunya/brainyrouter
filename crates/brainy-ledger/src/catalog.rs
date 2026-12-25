// AI Context & Invariants
// Role: First-class immutable SKU catalog, scheduled price-change cutover, reseller packaging & appearance-name resolution (DEC-019, DEC-035, DEC-036, DEC-039).
// Pre: SQLite WAL connection migrated through 0002_skus_and_reseller_catalog.sql; all prices in i64 NanoUsd.
// Post: Enforces immutable SKU buy/base_sell prices, Admin-gated custom appearance names, reseller auto-add / carry-forward, and white-labeled cutover notices.
// Invariants: C-05 (deny float_arithmetic), INV-L4 (base_sell >= buy, markup >= 0), INV-L8 (immutable SKU prices), replacement cycle guard <= 16.

#![deny(clippy::float_arithmetic)]

use std::collections::BTreeSet;

use brainy_ipc::messages::{
    AncestorPriceHop, DeprecateSkuRequest, DeprecateSkuResponse, LedgerSkuRecord,
    ListResellerCatalogResponse, ResellerCatalogItemDto, ResellerCatalogSettingsDto,
    UpdateResellerSettingsRequest, UpsertLedgerSkuRequest, UpsertResellerSkuRequest,
};
use brainy_types::{MappingMode, NanoUsd, ProviderKind, RequestId, SkuLifecycleStatus};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::json;

use crate::{
    AccountRow, LedgerError, load_ancestor_chain, mapping_to_str, parse_mapping, provider_to_str,
};

const MAX_REPLACEMENT_HOPS: usize = 16;

#[derive(Debug, Clone)]
pub(crate) struct ResolvedSkuPreflight {
    pub sku_id: String,
    pub original_sku_id: String,
    pub migrated_from_sku_id: Option<String>,
    pub served_appearance_name: String,
    pub access_mode: MappingMode,
    pub allows_stateful: bool,
    pub buy_input_nano_per_1m: NanoUsd,
    pub buy_output_nano_per_1m: NanoUsd,
    pub cache_read_ratio_bps: u32,
    pub cache_write_ratio_bps: u32,
    pub reasoning_output_ratio_bps: u32,
    pub hop_prices: Vec<AncestorPriceHop>,
}

#[derive(Debug, Clone)]
pub(crate) enum SkuPreflightLookup {
    NotFound,
    RetiredNoReplacement,
    DisabledBySeller,
    Resolved(ResolvedSkuPreflight),
}

pub(crate) fn upsert_sku(
    conn: &mut Connection,
    req: &UpsertLedgerSkuRequest,
    now_ms: i64,
) -> Result<LedgerSkuRecord, LedgerError> {
    validate_sku_request(req)?;
    let tx = conn.transaction()?;
    let existing = load_sku_row(&tx, &req.sku_id)?;
    let fallback_json = serde_json::to_string(&req.fallback_sku_ids)?;

    if let Some(cur) = existing {
        // INV-L8 / DEC-035: SKU buy/base_sell prices and access_mode are immutable once created!
        if cur.buy_input_nano_per_1m != req.buy_input_nano_per_1m
            || cur.buy_output_nano_per_1m != req.buy_output_nano_per_1m
            || cur.base_sell_input_nano_per_1m != req.base_sell_input_nano_per_1m
            || cur.base_sell_output_nano_per_1m != req.base_sell_output_nano_per_1m
            || cur.access_mode != req.access_mode
        {
            return Err(LedgerError::Conflict(
                "SKU prices and access_mode are immutable; use ledger.deprecate_sku to schedule a replacement SKU"
                    .into(),
            ));
        }
        tx.execute(
            "UPDATE skus
             SET internal_name = ?1, appearance_name = ?2, fallback_sku_ids_json = ?3, updated_at = ?4
             WHERE id = ?5",
            params![
                req.internal_name,
                req.appearance_name,
                fallback_json,
                now_ms,
                req.sku_id
            ],
        )?;
    } else {
        insert_sku_row(&tx, req, &fallback_json, now_ms)?;
        // Propagate brand-new SKU to all existing resellers using each reseller's auto_add_new_skus & default markup settings.
        let mut resellers = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT id, auto_add_new_skus, default_input_markup_bps, default_output_markup_bps
                 FROM accounts WHERE role = 'reseller'",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                resellers.push((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ));
            }
        }
        for (res_id, auto_add, def_in, def_out) in resellers {
            tx.execute(
                "INSERT OR IGNORE INTO reseller_sku_catalog
                 (account_id, sku_id, enabled, input_markup_bps, output_markup_bps, custom_appearance_name, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6)",
                params![res_id, req.sku_id, auto_add, def_in, def_out, now_ms],
            )?;
        }
    }

    let saved = load_sku_row(&tx, &req.sku_id)?
        .ok_or_else(|| LedgerError::NotFound(format!("sku {}", req.sku_id)))?;
    tx.commit()?;
    Ok(saved)
}

/// Unified SKU price-change & retirement workflow (`DEC-036`):
/// creates replacement SKU, marks old SKU deprecated/retired, auto-carries reseller markups & names,
/// and queues white-labeled notices to every affected reseller AND end-user.
pub(crate) fn deprecate_and_replace_sku(
    conn: &mut Connection,
    req: &DeprecateSkuRequest,
    now_ms: i64,
) -> Result<DeprecateSkuResponse, LedgerError> {
    if req.old_sku_id.trim().is_empty() {
        return Err(LedgerError::InvalidArgument("old_sku_id is empty".into()));
    }
    if req.old_sku_id == req.replacement_sku.sku_id {
        return Err(LedgerError::Conflict(
            "replacement SKU id must differ from old_sku_id".into(),
        ));
    }
    validate_sku_request(&req.replacement_sku)?;

    let tx = conn.transaction()?;
    let old_sku = load_sku_row(&tx, &req.old_sku_id)?
        .ok_or_else(|| LedgerError::NotFound(format!("sku {}", req.old_sku_id)))?;
    if load_sku_row(&tx, &req.replacement_sku.sku_id)?.is_some() {
        return Err(LedgerError::Conflict(format!(
            "replacement sku '{}' already exists",
            req.replacement_sku.sku_id
        )));
    }

    let fallback_json = serde_json::to_string(&req.replacement_sku.fallback_sku_ids)?;
    insert_sku_row(&tx, &req.replacement_sku, &fallback_json, now_ms)?;

    let next_status = if req.retire_at_ms <= now_ms {
        "retired"
    } else {
        "deprecated"
    };
    tx.execute(
        "UPDATE skus
         SET lifecycle_status = ?1, replaced_by_sku_id = ?2, retire_at = ?3, updated_at = ?4
         WHERE id = ?5",
        params![
            next_status,
            req.replacement_sku.sku_id,
            req.retire_at_ms,
            now_ms,
            req.old_sku_id
        ],
    )?;

    // Auto-carry forward reseller markups, enabled flags & custom appearance names from old SKU -> new SKU.
    let mut reseller_ids = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT id, auto_add_new_skus, default_input_markup_bps, default_output_markup_bps
             FROM accounts WHERE role = 'reseller'",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            reseller_ids.push((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ));
        }
    }

    let mut resellers_migrated = 0_usize;
    for (res_id, auto_add, def_in, def_out) in &reseller_ids {
        let old_row: Option<(i64, i64, i64, Option<String>)> = tx
            .query_row(
                "SELECT enabled, input_markup_bps, output_markup_bps, custom_appearance_name
                 FROM reseller_sku_catalog
                 WHERE account_id = ?1 AND sku_id = ?2",
                params![res_id, req.old_sku_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let (enabled, in_bps, out_bps, custom_name) =
            old_row.unwrap_or((*auto_add, *def_in, *def_out, None));
        tx.execute(
            "INSERT INTO reseller_sku_catalog
             (account_id, sku_id, enabled, input_markup_bps, output_markup_bps, custom_appearance_name, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(account_id, sku_id) DO UPDATE SET
                 enabled = excluded.enabled,
                 input_markup_bps = excluded.input_markup_bps,
                 output_markup_bps = excluded.output_markup_bps,
                 custom_appearance_name = excluded.custom_appearance_name,
                 updated_at = excluded.updated_at",
            params![
                res_id,
                req.replacement_sku.sku_id,
                enabled,
                in_bps,
                out_bps,
                custom_name,
                now_ms
            ],
        )?;
        resellers_migrated += 1;
    }

    // Queue white-labeled notices to every active reseller AND every active end-user with an active key touching old_sku_id.
    let new_sku = load_sku_row(&tx, &req.replacement_sku.sku_id)?
        .ok_or_else(|| LedgerError::NotFound(format!("sku {}", req.replacement_sku.sku_id)))?;

    let mut notifications_queued = 0_usize;
    let mut notify_accounts: Vec<(String, String, String)> = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT id, role, email FROM accounts WHERE status = 'active' AND role IN ('reseller', 'user')",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            notify_accounts.push((r.get(0)?, r.get(1)?, r.get(2)?));
        }
    }

    for (acc_id, role, email) in notify_accounts {
        let chain = load_ancestor_chain(&tx, &acc_id)?;
        let old_appearance = visible_appearance_name_for_chain(&tx, &chain, &old_sku)?;
        let new_appearance = visible_appearance_name_for_chain(&tx, &chain, &new_sku)?;

        if role == "user" && !user_has_key_for_sku(&tx, &acc_id, &old_sku.sku_id, &old_appearance)?
        {
            continue;
        }

        let old_hops = compute_sku_hops(&tx, &chain, &old_sku)?;
        let new_hops = compute_sku_hops(&tx, &chain, &new_sku)?;
        let (Some(old_leaf), Some(new_leaf)) = (old_hops.last(), new_hops.last()) else {
            continue;
        };

        let notice_req_id = RequestId::new_v7().to_string();
        let payload = json!({
            "event_type": "sku_price_change_scheduled",
            "account_id": acc_id,
            "role": role,
            "recipients": [email],
            "visible_appearance_name": old_appearance,
            "replacement_appearance_name": new_appearance,
            "old_sku_id": old_sku.sku_id,
            "replacement_sku_id": new_sku.sku_id,
            "retire_at_ms": req.retire_at_ms,
            "old_buy_input_nano_per_1m": old_leaf.buy_input_nano_per_1m.raw(),
            "old_buy_output_nano_per_1m": old_leaf.buy_output_nano_per_1m.raw(),
            "new_buy_input_nano_per_1m": new_leaf.buy_input_nano_per_1m.raw(),
            "new_buy_output_nano_per_1m": new_leaf.buy_output_nano_per_1m.raw(),
            "action_hint": "Disable your active API key before retire_at_ms to opt out; otherwise traffic continues automatically at the new price."
        });
        tx.execute(
            "INSERT INTO outbox_events (topic, event_type, request_id, payload_json, created_at)
             VALUES ('notify', 'sku_price_change_scheduled', ?1, ?2, ?3)",
            params![notice_req_id, payload.to_string(), now_ms],
        )?;
        notifications_queued += 1;
    }

    tx.commit()?;
    Ok(DeprecateSkuResponse {
        old_sku_id: req.old_sku_id.clone(),
        replacement_sku_id: req.replacement_sku.sku_id.clone(),
        retire_at_ms: req.retire_at_ms,
        resellers_migrated,
        notifications_queued,
    })
}

pub(crate) fn list_skus(conn: &Connection) -> Result<Vec<LedgerSkuRecord>, LedgerError> {
    let mut stmt = conn.prepare(
        "SELECT id, internal_name, appearance_name, access_mode, allows_stateful, platform_id,
                upstream_model_id, provider_currency, seller_currency, manual_fx_rate_micros,
                buy_input_nano_per_1m, buy_output_nano_per_1m, base_sell_input_nano_per_1m,
                base_sell_output_nano_per_1m, cache_read_ratio_bps, cache_write_ratio_bps,
                reasoning_output_ratio_bps, lifecycle_status, replaced_by_sku_id, retire_at,
                fallback_sku_ids_json
         FROM skus ORDER BY id ASC",
    )?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(row_to_sku_record(r)?);
    }
    Ok(out)
}

pub(crate) fn get_reseller_settings(
    conn: &Connection,
    account_id: &str,
) -> Result<ResellerCatalogSettingsDto, LedgerError> {
    let row = conn
        .query_row(
            "SELECT id, auto_add_new_skus, default_input_markup_bps, default_output_markup_bps, can_alias_models
             FROM accounts WHERE id = ?1",
            params![account_id],
            |r| {
                Ok(ResellerCatalogSettingsDto {
                    account_id: r.get(0)?,
                    auto_add_new_skus: r.get::<_, i64>(1)? != 0,
                    default_input_markup_bps: u32::try_from(r.get::<_, i64>(2)?).unwrap_or(0),
                    default_output_markup_bps: u32::try_from(r.get::<_, i64>(3)?).unwrap_or(0),
                    can_alias_models: r.get::<_, i64>(4)? != 0,
                })
            },
        )
        .optional()?
        .ok_or_else(|| LedgerError::NotFound(format!("account {account_id}")))?;
    Ok(row)
}

pub(crate) fn update_reseller_settings(
    conn: &mut Connection,
    req: &UpdateResellerSettingsRequest,
    now_ms: i64,
) -> Result<ResellerCatalogSettingsDto, LedgerError> {
    let updated = conn.execute(
        "UPDATE accounts
         SET auto_add_new_skus = ?1, default_input_markup_bps = ?2, default_output_markup_bps = ?3, updated_at = ?4
         WHERE id = ?5",
        params![
            i64::from(req.auto_add_new_skus),
            i64::from(req.default_input_markup_bps),
            i64::from(req.default_output_markup_bps),
            now_ms,
            req.account_id
        ],
    )?;
    if updated == 0 {
        return Err(LedgerError::NotFound(format!("account {}", req.account_id)));
    }
    get_reseller_settings(conn, &req.account_id)
}

pub(crate) fn set_can_alias_models(
    conn: &mut Connection,
    account_id: &str,
    can_alias_models: bool,
    now_ms: i64,
) -> Result<(), LedgerError> {
    let updated = conn.execute(
        "UPDATE accounts SET can_alias_models = ?1, updated_at = ?2 WHERE id = ?3",
        params![i64::from(can_alias_models), now_ms, account_id],
    )?;
    if updated == 0 {
        return Err(LedgerError::NotFound(format!("account {account_id}")));
    }
    Ok(())
}

pub(crate) fn upsert_reseller_sku(
    conn: &mut Connection,
    req: &UpsertResellerSkuRequest,
    now_ms: i64,
) -> Result<ResellerCatalogItemDto, LedgerError> {
    let settings = get_reseller_settings(conn, &req.account_id)?;
    let custom_name = req
        .custom_appearance_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    // DEC-019: Custom appearance names are strictly Admin-gated per reseller!
    if custom_name.is_some() && !settings.can_alias_models {
        return Err(LedgerError::Conflict(
            "custom appearance names are not enabled for this reseller".into(),
        ));
    }

    let sku = load_sku_row(conn, &req.sku_id)?
        .ok_or_else(|| LedgerError::NotFound(format!("sku {}", req.sku_id)))?;

    conn.execute(
        "INSERT INTO reseller_sku_catalog
         (account_id, sku_id, enabled, input_markup_bps, output_markup_bps, custom_appearance_name, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(account_id, sku_id) DO UPDATE SET
             enabled = excluded.enabled,
             input_markup_bps = excluded.input_markup_bps,
             output_markup_bps = excluded.output_markup_bps,
             custom_appearance_name = excluded.custom_appearance_name,
             updated_at = excluded.updated_at",
        params![
            req.account_id,
            req.sku_id,
            i64::from(req.enabled),
            i64::from(req.input_markup_bps),
            i64::from(req.output_markup_bps),
            custom_name,
            now_ms
        ],
    )?;

    let chain = load_ancestor_chain(conn, &req.account_id)?;
    build_reseller_catalog_item(conn, &chain, &settings, &sku)
}

pub(crate) fn list_reseller_catalog(
    conn: &Connection,
    account_id: &str,
) -> Result<ListResellerCatalogResponse, LedgerError> {
    let settings = get_reseller_settings(conn, account_id)?;
    let chain = load_ancestor_chain(conn, account_id)?;
    let skus = list_skus(conn)?;
    let mut items = Vec::with_capacity(skus.len());
    for sku in &skus {
        items.push(build_reseller_catalog_item(conn, &chain, &settings, sku)?);
    }
    Ok(ListResellerCatalogResponse { settings, items })
}

/// Resolves a caller's requested model / appearance name against `skus` + `reseller_sku_catalog`.
/// Handles per-level appearance names, Admin-gated aliasing carry-forward, and `retire_at` cutovers.
pub(crate) fn resolve_sku_for_preflight(
    conn: &Connection,
    chain: &[AccountRow],
    requested_name_or_id: &str,
    now_ms: i64,
) -> Result<SkuPreflightLookup, LedgerError> {
    let skus = list_skus(conn)?;
    if skus.is_empty() {
        return Ok(SkuPreflightLookup::NotFound);
    }

    // Match either by caller's visible appearance name from their seller chain OR direct canonical sku_id.
    let mut matched: Option<LedgerSkuRecord> = None;
    for sku in &skus {
        let visible = visible_appearance_name_for_chain(conn, chain, sku)?;
        if visible == requested_name_or_id || sku.sku_id == requested_name_or_id {
            matched = Some(sku.clone());
            break;
        }
    }

    let Some(initial_sku) = matched else {
        return Ok(SkuPreflightLookup::NotFound);
    };
    let original_sku_id = initial_sku.sku_id.clone();

    // Follow `replaced_by_sku_id` if retired OR (deprecated && now >= retire_at), with cycle guard.
    let mut active_sku = initial_sku;
    let mut migrated = false;
    let mut visited = BTreeSet::new();
    visited.insert(active_sku.sku_id.clone());

    for _ in 0..MAX_REPLACEMENT_HOPS {
        let should_cutover = match active_sku.lifecycle_status {
            SkuLifecycleStatus::Active => false,
            SkuLifecycleStatus::Retired => true,
            SkuLifecycleStatus::Deprecated => active_sku.retire_at_ms.is_some_and(|t| now_ms >= t),
        };
        if !should_cutover {
            break;
        }
        let Some(ref next_id) = active_sku.replaced_by_sku_id else {
            if active_sku.lifecycle_status == SkuLifecycleStatus::Retired {
                return Ok(SkuPreflightLookup::RetiredNoReplacement);
            }
            break;
        };
        if !visited.insert(next_id.clone()) {
            return Err(LedgerError::Conflict(
                "SKU replacement cycle detected".into(),
            ));
        }
        active_sku = load_sku_row(conn, next_id)?
            .ok_or_else(|| LedgerError::NotFound(format!("replacement sku {next_id}")))?;
        migrated = true;
    }

    // Verify every reseller in the ancestor chain has this SKU enabled.
    for acc in chain {
        if acc.role == "reseller"
            && !is_sku_enabled_for_reseller(conn, &acc.id, &active_sku.sku_id)?
        {
            return Ok(SkuPreflightLookup::DisabledBySeller);
        }
    }

    let hop_prices = compute_sku_hops(conn, chain, &active_sku)?;
    let served_appearance_name = visible_appearance_name_for_chain(conn, chain, &active_sku)?;

    Ok(SkuPreflightLookup::Resolved(ResolvedSkuPreflight {
        sku_id: active_sku.sku_id,
        original_sku_id: original_sku_id.clone(),
        migrated_from_sku_id: if migrated {
            Some(original_sku_id)
        } else {
            None
        },
        served_appearance_name,
        access_mode: active_sku.access_mode,
        allows_stateful: active_sku.allows_stateful,
        buy_input_nano_per_1m: active_sku.buy_input_nano_per_1m,
        buy_output_nano_per_1m: active_sku.buy_output_nano_per_1m,
        cache_read_ratio_bps: active_sku.cache_read_ratio_bps,
        cache_write_ratio_bps: active_sku.cache_write_ratio_bps,
        reasoning_output_ratio_bps: active_sku.reasoning_output_ratio_bps,
        hop_prices,
    }))
}

fn validate_sku_request(req: &UpsertLedgerSkuRequest) -> Result<(), LedgerError> {
    if req.sku_id.trim().is_empty()
        || req.internal_name.trim().is_empty()
        || req.appearance_name.trim().is_empty()
        || req.upstream_model_id.trim().is_empty()
    {
        return Err(LedgerError::InvalidArgument(
            "sku_id, internal_name, appearance_name, and upstream_model_id must be non-empty"
                .into(),
        ));
    }
    if req.manual_fx_rate_micros <= 0 {
        return Err(LedgerError::InvalidArgument(
            "manual_fx_rate_micros must be > 0".into(),
        ));
    }
    if req.buy_input_nano_per_1m.raw() < 0 || req.buy_output_nano_per_1m.raw() < 0 {
        return Err(LedgerError::InvalidArgument(
            "SKU buy prices must be >= 0".into(),
        ));
    }
    if req.base_sell_input_nano_per_1m < req.buy_input_nano_per_1m
        || req.base_sell_output_nano_per_1m < req.buy_output_nano_per_1m
    {
        return Err(LedgerError::Conflict(
            "SKU base_sell price must be >= buy price (non-negative margin invariant INV-L4)"
                .into(),
        ));
    }
    Ok(())
}

fn insert_sku_row(
    tx: &rusqlite::Transaction<'_>,
    req: &UpsertLedgerSkuRequest,
    fallback_json: &str,
    now_ms: i64,
) -> Result<(), LedgerError> {
    let allows_stateful = i64::from(req.access_mode == MappingMode::Dedicated1To1);
    tx.execute(
        "INSERT INTO skus
         (id, internal_name, appearance_name, access_mode, allows_stateful, platform_id,
          upstream_model_id, provider_currency, seller_currency, manual_fx_rate_micros,
          buy_input_nano_per_1m, buy_output_nano_per_1m, base_sell_input_nano_per_1m,
          base_sell_output_nano_per_1m, cache_read_ratio_bps, cache_write_ratio_bps,
          reasoning_output_ratio_bps, lifecycle_status, replaced_by_sku_id, retire_at,
          fallback_sku_ids_json, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, 'active', NULL, NULL, ?18, ?19, ?19)",
        params![
            req.sku_id,
            req.internal_name,
            req.appearance_name,
            mapping_to_str(req.access_mode),
            allows_stateful,
            provider_to_str(req.platform_id),
            req.upstream_model_id,
            req.provider_currency,
            req.seller_currency,
            req.manual_fx_rate_micros,
            req.buy_input_nano_per_1m.raw(),
            req.buy_output_nano_per_1m.raw(),
            req.base_sell_input_nano_per_1m.raw(),
            req.base_sell_output_nano_per_1m.raw(),
            i64::from(req.cache_read_ratio_bps),
            i64::from(req.cache_write_ratio_bps),
            i64::from(req.reasoning_output_ratio_bps),
            fallback_json,
            now_ms
        ],
    )?;
    Ok(())
}

fn load_sku_row(conn: &Connection, sku_id: &str) -> Result<Option<LedgerSkuRecord>, LedgerError> {
    let row = conn
        .query_row(
            "SELECT id, internal_name, appearance_name, access_mode, allows_stateful, platform_id,
                    upstream_model_id, provider_currency, seller_currency, manual_fx_rate_micros,
                    buy_input_nano_per_1m, buy_output_nano_per_1m, base_sell_input_nano_per_1m,
                    base_sell_output_nano_per_1m, cache_read_ratio_bps, cache_write_ratio_bps,
                    reasoning_output_ratio_bps, lifecycle_status, replaced_by_sku_id, retire_at,
                    fallback_sku_ids_json
             FROM skus WHERE id = ?1",
            params![sku_id],
            row_to_sku_record,
        )
        .optional()?;
    Ok(row)
}

fn row_to_sku_record(r: &rusqlite::Row<'_>) -> rusqlite::Result<LedgerSkuRecord> {
    let access_str: String = r.get(3)?;
    let platform_str: String = r.get(5)?;
    let lifecycle_str: String = r.get(17)?;
    let fallback_json: String = r.get(20)?;
    let fallback_sku_ids: Vec<String> = serde_json::from_str(&fallback_json).unwrap_or_default();
    Ok(LedgerSkuRecord {
        sku_id: r.get(0)?,
        internal_name: r.get(1)?,
        appearance_name: r.get(2)?,
        access_mode: parse_mapping(&access_str),
        allows_stateful: r.get::<_, i64>(4)? != 0,
        platform_id: parse_provider(&platform_str),
        upstream_model_id: r.get(6)?,
        provider_currency: r.get(7)?,
        seller_currency: r.get(8)?,
        manual_fx_rate_micros: r.get(9)?,
        buy_input_nano_per_1m: NanoUsd::new(r.get(10)?),
        buy_output_nano_per_1m: NanoUsd::new(r.get(11)?),
        base_sell_input_nano_per_1m: NanoUsd::new(r.get(12)?),
        base_sell_output_nano_per_1m: NanoUsd::new(r.get(13)?),
        cache_read_ratio_bps: u32::try_from(r.get::<_, i64>(14)?).unwrap_or(1000),
        cache_write_ratio_bps: u32::try_from(r.get::<_, i64>(15)?).unwrap_or(12_500),
        reasoning_output_ratio_bps: u32::try_from(r.get::<_, i64>(16)?).unwrap_or(10_000),
        lifecycle_status: parse_lifecycle(&lifecycle_str),
        replaced_by_sku_id: r.get(18)?,
        retire_at_ms: r.get(19)?,
        fallback_sku_ids,
    })
}

fn build_reseller_catalog_item(
    conn: &Connection,
    chain: &[AccountRow],
    settings: &ResellerCatalogSettingsDto,
    sku: &LedgerSkuRecord,
) -> Result<ResellerCatalogItemDto, LedgerError> {
    let parent_chain = if chain.len() > 1 {
        &chain[..chain.len() - 1]
    } else {
        chain
    };
    let parent_appearance_name = visible_appearance_name_for_chain(conn, parent_chain, sku)?;
    let (enabled, in_bps, out_bps, custom_name) =
        load_reseller_sku_entry(conn, &settings.account_id, &sku.sku_id)?;
    let effective_appearance_name = if settings.can_alias_models {
        custom_name.unwrap_or_else(|| parent_appearance_name.clone())
    } else {
        parent_appearance_name.clone()
    };

    let hops = compute_sku_hops(conn, chain, sku)?;
    let leaf = hops
        .last()
        .ok_or_else(|| LedgerError::Conflict("empty ancestor chain".into()))?;

    Ok(ResellerCatalogItemDto {
        sku_id: sku.sku_id.clone(),
        access_mode: sku.access_mode,
        allows_stateful: sku.allows_stateful,
        lifecycle_status: sku.lifecycle_status,
        replaced_by_sku_id: sku.replaced_by_sku_id.clone(),
        retire_at_ms: sku.retire_at_ms,
        parent_appearance_name,
        effective_appearance_name,
        can_edit_appearance_name: settings.can_alias_models,
        enabled,
        buy_input_nano_per_1m: leaf.buy_input_nano_per_1m,
        buy_output_nano_per_1m: leaf.buy_output_nano_per_1m,
        input_markup_bps: in_bps,
        output_markup_bps: out_bps,
        sell_input_nano_per_1m: leaf.sell_input_nano_per_1m,
        sell_output_nano_per_1m: leaf.sell_output_nano_per_1m,
    })
}

/// Computes the exact appearance name visible to the leaf of `chain` (walking from Root down through resellers).
fn visible_appearance_name_for_chain(
    conn: &Connection,
    chain: &[AccountRow],
    sku: &LedgerSkuRecord,
) -> Result<String, LedgerError> {
    let mut current = sku.appearance_name.clone();
    for acc in chain {
        if acc.role != "reseller" {
            continue;
        }
        let can_alias: i64 = conn
            .query_row(
                "SELECT can_alias_models FROM accounts WHERE id = ?1",
                params![acc.id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        if can_alias == 0 {
            continue;
        }
        let custom: Option<Option<String>> = conn
            .query_row(
                "SELECT custom_appearance_name FROM reseller_sku_catalog WHERE account_id = ?1 AND sku_id = ?2",
                params![acc.id, sku.sku_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(Some(name)) = custom
            && !name.trim().is_empty()
        {
            current = name;
        }
    }
    Ok(current)
}

fn load_reseller_sku_entry(
    conn: &Connection,
    account_id: &str,
    sku_id: &str,
) -> Result<(bool, u32, u32, Option<String>), LedgerError> {
    let row: Option<(i64, i64, i64, Option<String>)> = conn
        .query_row(
            "SELECT enabled, input_markup_bps, output_markup_bps, custom_appearance_name
             FROM reseller_sku_catalog WHERE account_id = ?1 AND sku_id = ?2",
            params![account_id, sku_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if let Some((en, i, o, name)) = row {
        return Ok((
            en != 0,
            u32::try_from(i).unwrap_or(0),
            u32::try_from(o).unwrap_or(0),
            name,
        ));
    }
    let settings = get_reseller_settings(conn, account_id)?;
    Ok((
        settings.auto_add_new_skus,
        settings.default_input_markup_bps,
        settings.default_output_markup_bps,
        None,
    ))
}

fn is_sku_enabled_for_reseller(
    conn: &Connection,
    account_id: &str,
    sku_id: &str,
) -> Result<bool, LedgerError> {
    let (enabled, _, _, _) = load_reseller_sku_entry(conn, account_id, sku_id)?;
    Ok(enabled)
}

fn compute_sku_hops(
    conn: &Connection,
    chain: &[AccountRow],
    sku: &LedgerSkuRecord,
) -> Result<Vec<AncestorPriceHop>, LedgerError> {
    let mut hops = Vec::with_capacity(chain.len());
    let mut cur_in = sku.buy_input_nano_per_1m;
    let mut cur_out = sku.buy_output_nano_per_1m;

    for acc in chain {
        if acc.role == "root" {
            let sell_in = sku.base_sell_input_nano_per_1m;
            let sell_out = sku.base_sell_output_nano_per_1m;
            hops.push(AncestorPriceHop {
                account_id: acc.id.clone(),
                buy_input_nano_per_1m: cur_in,
                buy_output_nano_per_1m: cur_out,
                sell_input_nano_per_1m: sell_in,
                sell_output_nano_per_1m: sell_out,
                input_markup_bps: 0,
                output_markup_bps: 0,
            });
            cur_in = sell_in;
            cur_out = sell_out;
        } else if acc.role == "reseller" {
            let (_, in_bps, out_bps, _) = load_reseller_sku_entry(conn, &acc.id, &sku.sku_id)?;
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
        } else {
            hops.push(AncestorPriceHop {
                account_id: acc.id.clone(),
                buy_input_nano_per_1m: cur_in,
                buy_output_nano_per_1m: cur_out,
                sell_input_nano_per_1m: cur_in,
                sell_output_nano_per_1m: cur_out,
                input_markup_bps: 0,
                output_markup_bps: 0,
            });
        }
    }
    Ok(hops)
}

fn user_has_key_for_sku(
    conn: &Connection,
    account_id: &str,
    sku_id: &str,
    visible_name: &str,
) -> Result<bool, LedgerError> {
    let mut stmt = conn.prepare(
        "SELECT allowed_models_json FROM virtual_keys WHERE account_id = ?1 AND status = 'active'",
    )?;
    let mut rows = stmt.query(params![account_id])?;
    while let Some(r) = rows.next()? {
        let allowed_json: Option<String> = r.get(0)?;
        match allowed_json {
            None => return Ok(true),
            Some(s) => {
                let list: Vec<String> = serde_json::from_str(&s).unwrap_or_default();
                if list.is_empty() || list.iter().any(|m| m == sku_id || m == visible_name) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn parse_provider(s: &str) -> ProviderKind {
    match s {
        "openrouter" => ProviderKind::Openrouter,
        "tencent_tokenhub" => ProviderKind::TencentTokenhub,
        _ => ProviderKind::GenericOpenai,
    }
}

fn parse_lifecycle(s: &str) -> SkuLifecycleStatus {
    match s {
        "deprecated" => SkuLifecycleStatus::Deprecated,
        "retired" => SkuLifecycleStatus::Retired,
        _ => SkuLifecycleStatus::Active,
    }
}
