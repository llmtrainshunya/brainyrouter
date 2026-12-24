// AI Context & Invariants
// Role: L2 routing, proactive RPM/TPM/RPD capacity accounting, Retry-After breakers, 3-mode fallback, and router.explain engine.
// Pre: ProviderCatalog loaded from declarative TOML; secrets resolved on demand via SecretFetcher (secrets-rt.sock); time via RouterClock.
// Post: Returns RouteDecision with capability-gated body injection, effective price_version_id, scrub_terms, and structured RouteTrace.
// Invariants: INV-R1 (Dedicated 1:1 zero failover), INV-R2 (auto respects buy price ceiling), zero secrets persisted, deterministic clock.

pub mod config;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use brainy_ipc::envelope::{IpcRequest, IpcResponse};
use brainy_ipc::messages::{
    InjectedBodyFields, RouteCandidateTrace, RouteDecision, RouteOutcomeReport, RouteRequest,
    RouteTrace, RouterExplainRequest, RouterExplainResponse, SecretGetRequest, SecretGetResponse,
    SyncSupplyScheduleRequest,
};
use brainy_ipc::{IpcClient, RetryPolicy};
use brainy_types::{FallbackMode, MappingMode, NanoUsd, ProviderKind, RequestId};
use serde::Serialize;
use serde_json::json;
use thiserror::Error;

use crate::config::{ProviderCatalog, ProviderProfile, RoutingPoolConfig, UpstreamSlotConfig};

const ONE_MIN_MS: i64 = 60_000;
const ONE_DAY_MS: i64 = 86_400_000;
const SLOT_QUARANTINE_MS: i64 = 300_000;

#[derive(Debug, Error)]
pub enum RouterError {
    #[error("route unavailable ({code}): {message}")]
    Unavailable {
        code: &'static str,
        message: String,
        retry_after_sec: Option<u64>,
    },
    #[error("secret resolution failed for '{secret_ref}': {message}")]
    Secret { secret_ref: String, message: String },
    #[error("internal lock error")]
    Lock,
}

/// Deterministic clock abstraction (`DEC-034`) enabling zero-sleep time-travel tests.
pub trait RouterClock: Send + Sync {
    fn now_ms(&self) -> i64;
}

#[derive(Debug, Default)]
pub struct SystemRouterClock;

impl RouterClock for SystemRouterClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0)
    }
}

#[derive(Debug)]
pub struct FakeRouterClock(AtomicI64);

impl FakeRouterClock {
    #[must_use]
    pub fn new(initial_ms: i64) -> Self {
        Self(AtomicI64::new(initial_ms))
    }

    pub fn set(&self, ms: i64) {
        self.0.store(ms, Ordering::SeqCst);
    }

    pub fn advance(&self, delta_ms: i64) {
        self.0.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl RouterClock for FakeRouterClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Async secret resolver abstraction (production calls `secrets-rt.sock`, tests inject in-memory map).
pub trait SecretFetcher: Send + Sync {
    fn fetch<'a>(
        &'a self,
        scope: &'a str,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<String, RouterError>> + Send + 'a>>;
}

/// Production `AF_UNIX` client to `brainy-secrets` (`secrets-rt.sock`).
#[derive(Debug, Clone)]
pub struct IpcSecretFetcher {
    client: IpcClient,
    seq: Arc<AtomicU64>,
}

impl IpcSecretFetcher {
    #[must_use]
    pub fn new(secrets_rt_socket: PathBuf) -> Self {
        Self {
            client: IpcClient::new(secrets_rt_socket, RetryPolicy::default()),
            seq: Arc::new(AtomicU64::new(1)),
        }
    }
}

impl SecretFetcher for IpcSecretFetcher {
    fn fetch<'a>(
        &'a self,
        scope: &'a str,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<String, RouterError>> + Send + 'a>> {
        Box::pin(async move {
            let id = self.seq.fetch_add(1, Ordering::Relaxed);
            let payload = serde_json::to_value(SecretGetRequest {
                scope: scope.to_string(),
                name: name.to_string(),
            })
            .map_err(|e| RouterError::Secret {
                secret_ref: name.to_string(),
                message: e.to_string(),
            })?;
            let req = IpcRequest::new(
                id,
                RequestId::new_v7(),
                "brainy-router",
                "secrets.get",
                payload,
            );
            let resp = self
                .client
                .call(&req)
                .await
                .map_err(|e| RouterError::Secret {
                    secret_ref: name.to_string(),
                    message: e.to_string(),
                })?;
            if !resp.ok {
                let msg = resp
                    .error
                    .map(|e| format!("{}: {}", e.code, e.message))
                    .unwrap_or_else(|| "unknown secret error".into());
                return Err(RouterError::Secret {
                    secret_ref: name.to_string(),
                    message: msg,
                });
            }
            let parsed: SecretGetResponse = serde_json::from_value(
                resp.payload.unwrap_or(serde_json::Value::Null),
            )
            .map_err(|e| RouterError::Secret {
                secret_ref: name.to_string(),
                message: e.to_string(),
            })?;
            Ok(parsed.value)
        })
    }
}

/// In-memory secret map for deterministic unit/E2E tests.
#[derive(Debug, Default)]
pub struct MemorySecretFetcher {
    secrets: RwLock<HashMap<(String, String), String>>,
}

impl MemorySecretFetcher {
    pub fn insert(
        &self,
        scope: impl Into<String>,
        name: impl Into<String>,
        value: impl Into<String>,
    ) {
        if let Ok(mut guard) = self.secrets.write() {
            guard.insert((scope.into(), name.into()), value.into());
        }
    }
}

impl SecretFetcher for MemorySecretFetcher {
    fn fetch<'a>(
        &'a self,
        scope: &'a str,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<String, RouterError>> + Send + 'a>> {
        let key = (scope.to_string(), name.to_string());
        let res = match self.secrets.read() {
            Ok(guard) => guard.get(&key).cloned().ok_or_else(|| RouterError::Secret {
                secret_ref: name.to_string(),
                message: "secret not found".into(),
            }),
            Err(_) => Err(RouterError::Lock),
        };
        Box::pin(async move { res })
    }
}

#[derive(Debug, Default)]
struct SlidingWindow {
    min_events: VecDeque<(i64, u64)>,
    day_timestamps: VecDeque<i64>,
    min_tokens: u64,
}

impl SlidingWindow {
    fn prune(&mut self, now_ms: i64) {
        let min_cutoff = now_ms.saturating_sub(ONE_MIN_MS);
        while let Some(&(ts, tokens)) = self.min_events.front() {
            if ts <= min_cutoff {
                self.min_events.pop_front();
                self.min_tokens = self.min_tokens.saturating_sub(tokens);
            } else {
                break;
            }
        }
        let day_cutoff = now_ms.saturating_sub(ONE_DAY_MS);
        while let Some(&ts) = self.day_timestamps.front() {
            if ts <= day_cutoff {
                self.day_timestamps.pop_front();
            } else {
                break;
            }
        }
    }

    fn current_counts(&mut self, now_ms: i64) -> (u64, u64, u64) {
        self.prune(now_ms);
        (
            self.min_events.len() as u64,
            self.min_tokens,
            self.day_timestamps.len() as u64,
        )
    }

    fn record(&mut self, now_ms: i64, tokens: u64) {
        self.prune(now_ms);
        self.min_events.push_back((now_ms, tokens));
        self.min_tokens = self.min_tokens.saturating_add(tokens);
        self.day_timestamps.push_back(now_ms);
    }
}

#[derive(Debug, Default)]
struct RuntimeState {
    slot_windows: HashMap<String, SlidingWindow>,
    slot_quarantine_until: HashMap<String, i64>,
    model_cooldown_until: HashMap<(String, String), i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SlotStatusView {
    pub slot_id: String,
    pub provider: ProviderKind,
    pub enabled: bool,
    pub quarantined: bool,
    pub rpm_used: u64,
    pub tpm_used: u64,
    pub rpd_used: u64,
    pub rpm_limit: u64,
    pub tpm_limit: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamErrorClass {
    SlotFatal,
    ModelCooldown,
    ClientNonRetryable,
}

#[derive(Debug, Clone)]
struct CandidateSelection {
    slot: UpstreamSlotConfig,
    provider: ProviderKind,
    upstream_model: String,
    served_model_alias: String,
    is_fallback: bool,
    price_version_id: String,
    buy_input_nano: NanoUsd,
    buy_output_nano: NanoUsd,
}

pub struct RouterEngine {
    catalog: ProviderCatalog,
    slots: BTreeMap<String, UpstreamSlotConfig>,
    pools: BTreeMap<String, RoutingPoolConfig>,
    clock: Arc<dyn RouterClock>,
    secrets: Arc<dyn SecretFetcher>,
    state: RwLock<RuntimeState>,
}

impl RouterEngine {
    #[must_use]
    pub fn new(
        catalog: ProviderCatalog,
        slots: Vec<UpstreamSlotConfig>,
        pools: Vec<RoutingPoolConfig>,
        clock: Arc<dyn RouterClock>,
        secrets: Arc<dyn SecretFetcher>,
    ) -> Self {
        let slot_map = slots.into_iter().map(|s| (s.slot_id.clone(), s)).collect();
        let pool_map = pools.into_iter().map(|p| (p.pool_id.clone(), p)).collect();
        Self {
            catalog,
            slots: slot_map,
            pools: pool_map,
            clock,
            secrets,
            state: RwLock::new(RuntimeState::default()),
        }
    }

    #[must_use]
    pub fn sync_schedule_request(&self) -> SyncSupplyScheduleRequest {
        self.catalog.build_supply_schedule()
    }

    #[must_use]
    pub fn list_models(&self) -> Vec<String> {
        self.catalog.list_canonical_models()
    }

    pub fn slot_statuses(&self) -> Result<Vec<SlotStatusView>, RouterError> {
        let now_ms = self.clock.now_ms();
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;
        let mut out = Vec::with_capacity(self.slots.len());
        for slot in self.slots.values() {
            let profile = self.catalog.providers.get(&slot.provider);
            let (rpm_limit, tpm_limit, _) = effective_limits(slot, profile);
            let (rpm_used, tpm_used, rpd_used) = guard
                .slot_windows
                .entry(slot.slot_id.clone())
                .or_default()
                .current_counts(now_ms);
            let quarantined = guard
                .slot_quarantine_until
                .get(&slot.slot_id)
                .is_some_and(|&until| until > now_ms);
            out.push(SlotStatusView {
                slot_id: slot.slot_id.clone(),
                provider: slot.provider,
                enabled: slot.enabled,
                quarantined,
                rpm_used,
                tpm_used,
                rpd_used,
                rpm_limit,
                tpm_limit,
            });
        }
        Ok(out)
    }

    /// Zero-side-effect dry-run trace of routing policy (`DEC-034`: `router.explain`).
    pub fn explain(
        &self,
        req: &RouterExplainRequest,
    ) -> Result<RouterExplainResponse, RouterError> {
        let synthetic = RouteRequest {
            request_id: RequestId::new_v7(),
            mapping_mode: MappingMode::Pooled1ToMany,
            pinned_slot_id: None,
            routing_pool_id: Some(req.routing_pool_id.clone()),
            requested_model: req.requested_model.clone(),
            fallback_mode: req.fallback_mode,
            max_allowed_buy_price_nano: req.max_allowed_buy_price_nano,
            excluded_slot_ids: Vec::new(),
            key_tag_hash: "explain".into(),
            caller_user: None,
            caller_session_id: None,
            caller_prompt_cache_key: None,
            est_tokens: req.est_tokens,
        };
        let (picked, trace, _) = self.evaluate_candidates(&synthetic, false)?;
        Ok(RouterExplainResponse {
            catalog_version: self.catalog.catalog_version,
            selected_slot_id: picked.as_ref().map(|c| c.slot.slot_id.clone()),
            selected_model: picked.as_ref().map(|c| c.served_model_alias.clone()),
            trace,
        })
    }

    /// Selects an upstream route, records provisional sliding-window usage, and resolves upstream API secret in memory.
    pub async fn select_route(&self, req: &RouteRequest) -> Result<RouteDecision, RouterError> {
        let (picked, trace, retry_after_sec) = self.evaluate_candidates(req, true)?;
        let Some(chosen) = picked else {
            return Err(RouterError::Unavailable {
                code: if req.mapping_mode == MappingMode::Dedicated1To1 {
                    "dedicated_slot_unavailable"
                } else {
                    "no_eligible_route"
                },
                message: format!(
                    "no eligible upstream route for model '{}' under mode {:?}",
                    req.requested_model, req.fallback_mode
                ),
                retry_after_sec,
            });
        };

        let profile = self
            .catalog
            .providers
            .get(&chosen.provider)
            .ok_or_else(|| RouterError::Unavailable {
                code: "provider_missing",
                message: "provider profile missing".into(),
                retry_after_sec: None,
            })?;

        let api_key = self
            .secrets
            .fetch("upstream", &chosen.slot.secret_ref)
            .await?;

        let target_url = chosen
            .slot
            .base_url_override
            .clone()
            .unwrap_or_else(|| profile.base_url.clone());

        let injected = build_injected_fields(req, profile);

        Ok(RouteDecision {
            slot_id: chosen.slot.slot_id,
            provider_kind: chosen.provider,
            target_url,
            auth_header: format!("Bearer {api_key}"),
            extra_headers: profile.extra_headers.clone(),
            resolved_upstream_model: chosen.upstream_model,
            served_model_alias: chosen.served_model_alias,
            is_fallback: chosen.is_fallback,
            price_version_id: Some(chosen.price_version_id),
            route_buy_input_nano_per_1m: chosen.buy_input_nano,
            route_buy_output_nano_per_1m: chosen.buy_output_nano,
            injected_body_fields: injected,
            timeout_ttft_ms: profile.timeout_ttft_ms,
            scrub_terms: profile.scrub_terms.clone(),
            trace: Some(trace),
        })
    }

    /// Feeds upstream HTTP outcome back into sliding-window token counters & circuit breakers.
    pub fn report_outcome(&self, report: &RouteOutcomeReport) -> Result<(), RouterError> {
        let now_ms = self.clock.now_ms();
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;

        if report.actual_total_tokens > 0 {
            guard
                .slot_windows
                .entry(report.slot_id.clone())
                .or_default()
                .record(now_ms, report.actual_total_tokens);
        }

        if (200..300).contains(&report.http_status) {
            return Ok(());
        }

        let rules = self
            .slots
            .get(&report.slot_id)
            .and_then(|s| self.catalog.providers.get(&s.provider))
            .map(|p| &p.error_rules);

        let class = classify_error(report.http_status, report.error_kind.as_deref(), rules);
        match class {
            UpstreamErrorClass::SlotFatal => {
                guard.slot_quarantine_until.insert(
                    report.slot_id.clone(),
                    now_ms.saturating_add(SLOT_QUARANTINE_MS),
                );
            }
            UpstreamErrorClass::ModelCooldown => {
                let default_sec = rules.map_or(30, |r| r.default_cooldown_sec);
                let base_sec = report.retry_after_sec.unwrap_or(default_sec).max(1);
                // Deterministic micro-jitter derived from slot + timestamp to prevent thundering herd.
                let jitter_ms = (now_ms.unsigned_abs() % 500) as i64;
                let until = now_ms
                    .saturating_add(i64::try_from(base_sec.saturating_mul(1_000)).unwrap_or(30_000))
                    .saturating_add(jitter_ms);
                guard
                    .model_cooldown_until
                    .insert((report.slot_id.clone(), report.model.clone()), until);
            }
            UpstreamErrorClass::ClientNonRetryable => {}
        }

        Ok(())
    }

    fn evaluate_candidates(
        &self,
        req: &RouteRequest,
        commit_usage: bool,
    ) -> Result<(Option<CandidateSelection>, RouteTrace, Option<u64>), RouterError> {
        let now_ms = self.clock.now_ms();
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;
        let mut trace = RouteTrace {
            request_id: req.request_id,
            fallback_mode: req.fallback_mode,
            price_ceiling_nano: req.max_allowed_buy_price_nano,
            candidates: Vec::new(),
        };
        let mut soonest_retry_ms: Option<i64> = None;

        // INV-R1: Dedicated 1:1 MUST strictly resolve pinned_slot_id with ZERO failover!
        if req.mapping_mode == MappingMode::Dedicated1To1 {
            let Some(pinned_id) = req.pinned_slot_id.as_deref() else {
                trace.candidates.push(RouteCandidateTrace {
                    tier: 1,
                    slot_id: "<none>".into(),
                    model: req.requested_model.clone(),
                    action: "skip".into(),
                    reason: "missing_pinned_slot_id".into(),
                    buy_input_nano_per_1m: None,
                });
                return Ok((None, trace, None));
            };
            let picked = self.try_candidate(
                &mut guard,
                &mut trace,
                &mut soonest_retry_ms,
                1,
                pinned_id,
                &req.requested_model,
                false,
                req,
                now_ms,
                false,
            );
            if let Some(ref c) = picked
                && commit_usage
            {
                guard
                    .slot_windows
                    .entry(c.slot.slot_id.clone())
                    .or_default()
                    .record(now_ms, req.est_tokens);
            }
            let retry_sec =
                soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
            return Ok((picked, trace, retry_sec));
        }

        // Pooled 1:Many: gather primary & secondary slots from pool (or default all enabled slots).
        let (primary_ids, secondary_ids) = self.pool_slot_ids(req.routing_pool_id.as_deref());

        // Tier 1: Same-platform primary pool slots for requested_model.
        let mut tier1_candidates = Vec::new();
        for slot_id in &primary_ids {
            if let Some((slot, load_score)) = self.slot_load_if_defined(&mut guard, slot_id, now_ms)
            {
                tier1_candidates.push((load_score, slot.priority, slot_id.clone()));
            }
        }
        tier1_candidates.sort_by_key(|(load, prio, id)| (*load, *prio, id.clone()));

        for (_, _, slot_id) in &tier1_candidates {
            if let Some(chosen) = self.try_candidate(
                &mut guard,
                &mut trace,
                &mut soonest_retry_ms,
                1,
                slot_id,
                &req.requested_model,
                false,
                req,
                now_ms,
                false,
            ) {
                if commit_usage {
                    guard
                        .slot_windows
                        .entry(chosen.slot.slot_id.clone())
                        .or_default()
                        .record(now_ms, req.est_tokens);
                }
                return Ok((Some(chosen), trace, None));
            }
            // DEC-021 Strict mode: single primary route only, NO failover!
            if req.fallback_mode == FallbackMode::Strict {
                let retry_sec =
                    soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
                return Ok((None, trace, retry_sec));
            }
        }

        if req.fallback_mode == FallbackMode::Strict {
            let retry_sec =
                soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
            return Ok((None, trace, retry_sec));
        }

        let enforce_ceiling = req.fallback_mode == FallbackMode::Auto;

        // Tier 2: Cross-platform same-model fallback across secondary slots.
        for slot_id in &secondary_ids {
            if let Some(chosen) = self.try_candidate(
                &mut guard,
                &mut trace,
                &mut soonest_retry_ms,
                2,
                slot_id,
                &req.requested_model,
                true,
                req,
                now_ms,
                enforce_ceiling,
            ) {
                if commit_usage {
                    guard
                        .slot_windows
                        .entry(chosen.slot.slot_id.clone())
                        .or_default()
                        .record(now_ms, req.est_tokens);
                }
                return Ok((Some(chosen), trace, None));
            }
        }

        // Tier 3: Configured fallback models across primary + secondary slots.
        let fallback_models = self.fallback_models_for(&req.requested_model);
        let all_slots: Vec<String> = primary_ids
            .iter()
            .chain(secondary_ids.iter())
            .cloned()
            .collect();
        for fb_model in &fallback_models {
            for slot_id in &all_slots {
                if let Some(chosen) = self.try_candidate(
                    &mut guard,
                    &mut trace,
                    &mut soonest_retry_ms,
                    3,
                    slot_id,
                    fb_model,
                    true,
                    req,
                    now_ms,
                    enforce_ceiling,
                ) {
                    if commit_usage {
                        guard
                            .slot_windows
                            .entry(chosen.slot.slot_id.clone())
                            .or_default()
                            .record(now_ms, req.est_tokens);
                    }
                    return Ok((Some(chosen), trace, None));
                }
            }
        }

        let retry_sec = soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
        Ok((None, trace, retry_sec))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_candidate(
        &self,
        state: &mut RuntimeState,
        trace: &mut RouteTrace,
        soonest_retry_ms: &mut Option<i64>,
        tier: u8,
        slot_id: &str,
        canonical_model: &str,
        is_fallback: bool,
        req: &RouteRequest,
        now_ms: i64,
        enforce_price_ceiling: bool,
    ) -> Option<CandidateSelection> {
        let Some(slot) = self.slots.get(slot_id) else {
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "slot_not_found".into(),
                buy_input_nano_per_1m: None,
            });
            return None;
        };

        if !slot.enabled {
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "slot_disabled".into(),
                buy_input_nano_per_1m: None,
            });
            return None;
        }

        if req.excluded_slot_ids.iter().any(|ex| ex == slot_id) {
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "excluded_on_retry".into(),
                buy_input_nano_per_1m: None,
            });
            return None;
        }

        if let Some(&until) = state.slot_quarantine_until.get(slot_id)
            && until > now_ms
        {
            update_soonest(soonest_retry_ms, until - now_ms);
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "slot_quarantined".into(),
                buy_input_nano_per_1m: None,
            });
            return None;
        }

        if let Some(&until) = state
            .model_cooldown_until
            .get(&(slot_id.to_string(), canonical_model.to_string()))
            && until > now_ms
        {
            update_soonest(soonest_retry_ms, until - now_ms);
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "model_cooldown".into(),
                buy_input_nano_per_1m: None,
            });
            return None;
        }

        let Some((model_spec, active_price)) =
            self.catalog
                .resolve_model_price(slot.provider, canonical_model, now_ms)
        else {
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "model_or_price_unavailable".into(),
                buy_input_nano_per_1m: None,
            });
            return None;
        };

        let buy_input = NanoUsd::new(active_price.base_input_nano_per_1m);
        let buy_output = NanoUsd::new(active_price.base_output_nano_per_1m);

        // INV-R2: In `auto` mode, NEVER pick a fallback whose input buy price exceeds caller's ceiling!
        if enforce_price_ceiling
            && let Some(ceiling) = req.max_allowed_buy_price_nano
            && buy_input > ceiling
        {
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "exceeds_auto_price_ceiling".into(),
                buy_input_nano_per_1m: Some(buy_input),
            });
            return None;
        }

        // Proactive local capacity accounting (DEC-019): shift before hitting upstream 429!
        let profile = self.catalog.providers.get(&slot.provider);
        let (rpm_limit, tpm_limit, rpd_limit) = effective_limits(slot, profile);
        let shift_pct = u64::from(
            slot.proactive_shift_pct
                .or_else(|| profile.map(|p| p.limits.proactive_shift_pct))
                .unwrap_or(90),
        );
        let (rpm_used, tpm_used, rpd_used) = state
            .slot_windows
            .entry(slot_id.to_string())
            .or_default()
            .current_counts(now_ms);

        let rpm_cap = rpm_limit.saturating_mul(shift_pct) / 100;
        let tpm_cap = tpm_limit.saturating_mul(shift_pct) / 100;
        let rpd_cap = rpd_limit.saturating_mul(shift_pct) / 100;

        if rpm_cap > 0 && rpm_used.saturating_add(1) > rpm_cap {
            update_soonest(soonest_retry_ms, 5_000);
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "proactive_rpm_threshold".into(),
                buy_input_nano_per_1m: Some(buy_input),
            });
            return None;
        }
        if tpm_cap > 0 && tpm_used.saturating_add(req.est_tokens) > tpm_cap {
            update_soonest(soonest_retry_ms, 5_000);
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "proactive_tpm_threshold".into(),
                buy_input_nano_per_1m: Some(buy_input),
            });
            return None;
        }
        if rpd_cap > 0 && rpd_used.saturating_add(1) > rpd_cap {
            update_soonest(soonest_retry_ms, 60_000);
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.to_string(),
                model: canonical_model.to_string(),
                action: "skip".into(),
                reason: "proactive_rpd_threshold".into(),
                buy_input_nano_per_1m: Some(buy_input),
            });
            return None;
        }

        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.to_string(),
            model: canonical_model.to_string(),
            action: "pick".into(),
            reason: if is_fallback {
                format!("selected_tier_{tier}_fallback")
            } else {
                "selected_primary".into()
            },
            buy_input_nano_per_1m: Some(buy_input),
        });

        Some(CandidateSelection {
            slot: slot.clone(),
            provider: slot.provider,
            upstream_model: model_spec.upstream_id.clone(),
            served_model_alias: model_spec.canonical_id.clone(),
            is_fallback,
            price_version_id: active_price.price_version_id.clone(),
            buy_input_nano: buy_input,
            buy_output_nano: buy_output,
        })
    }

    fn pool_slot_ids(&self, pool_id: Option<&str>) -> (Vec<String>, Vec<String>) {
        if let Some(pid) = pool_id
            && let Some(pool) = self.pools.get(pid)
        {
            return (
                pool.primary_slot_ids.clone(),
                pool.secondary_slot_ids.clone(),
            );
        }
        if let Some(default_pool) = self.pools.values().next() {
            return (
                default_pool.primary_slot_ids.clone(),
                default_pool.secondary_slot_ids.clone(),
            );
        }
        let all: Vec<String> = self.slots.keys().cloned().collect();
        (all, Vec::new())
    }

    fn slot_load_if_defined(
        &self,
        state: &mut RuntimeState,
        slot_id: &str,
        now_ms: i64,
    ) -> Option<(&UpstreamSlotConfig, u64)> {
        let slot = self.slots.get(slot_id)?;
        let profile = self.catalog.providers.get(&slot.provider);
        let (_, tpm_limit, _) = effective_limits(slot, profile);
        let (_, tpm_used, _) = state
            .slot_windows
            .entry(slot_id.to_string())
            .or_default()
            .current_counts(now_ms);
        let load_permille = tpm_used
            .saturating_mul(1_000)
            .checked_div(tpm_limit)
            .unwrap_or(0);
        Some((slot, load_permille))
    }

    fn fallback_models_for(&self, canonical_model: &str) -> Vec<String> {
        let mut out = Vec::new();
        for profile in self.catalog.providers.values() {
            if let Some(m) = profile
                .models
                .iter()
                .find(|m| m.canonical_id == canonical_model)
            {
                for fb in &m.fallback_models {
                    if !out.contains(fb) {
                        out.push(fb.clone());
                    }
                }
            }
        }
        out
    }

    /// Handles runtime IPC requests on `router-rt.sock` (least privilege: NO admin ops).
    pub async fn handle_rt_request(&self, req: IpcRequest) -> IpcResponse {
        let id = req.id;
        let rid = req.request_id;
        match req.op.as_str() {
            "router.select_route" => {
                let parsed: RouteRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.select_route(&parsed).await {
                    Ok(decision) => ok_json(id, rid, decision),
                    Err(RouterError::Unavailable { code, message, .. }) => {
                        IpcResponse::err(id, rid, code, message, true)
                    }
                    Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), true),
                }
            }
            "router.report_outcome" => {
                let parsed: RouteOutcomeReport = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.report_outcome(&parsed) {
                    Ok(()) => IpcResponse::ok(id, rid, json!({ "recorded": true })),
                    Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
                }
            }
            "router.list_models" => ok_json(id, rid, json!({ "models": self.list_models() })),
            other => IpcResponse::err(
                id,
                rid,
                "unsupported_op",
                format!("router-rt.sock does not allow '{other}'"),
                false,
            ),
        }
    }

    /// Handles control-plane IPC requests on `router-ctrl.sock`.
    pub async fn handle_ctrl_request(&self, req: IpcRequest) -> IpcResponse {
        let id = req.id;
        let rid = req.request_id;
        match req.op.as_str() {
            "router.explain" => {
                let parsed: RouterExplainRequest = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.explain(&parsed) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
                }
            }
            "router.sync_schedule" => ok_json(id, rid, self.sync_schedule_request()),
            "router.slot_status" => match self.slot_statuses() {
                Ok(statuses) => ok_json(id, rid, json!({ "slots": statuses })),
                Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
            },
            other => IpcResponse::err(
                id,
                rid,
                "unsupported_op",
                format!("unknown router-ctrl op '{other}'"),
                false,
            ),
        }
    }
}

pub fn classify_error(
    http_status: u16,
    error_kind: Option<&str>,
    rules: Option<&crate::config::ErrorRules>,
) -> UpstreamErrorClass {
    if let Some(r) = rules {
        if r.slot_fatal_statuses.contains(&http_status) {
            return UpstreamErrorClass::SlotFatal;
        }
        if let Some(body) = error_kind
            && r.fatal_body_markers
                .iter()
                .any(|m| body.to_ascii_lowercase().contains(&m.to_ascii_lowercase()))
        {
            return UpstreamErrorClass::SlotFatal;
        }
        if r.cooldown_statuses.contains(&http_status) {
            return UpstreamErrorClass::ModelCooldown;
        }
    } else {
        if matches!(http_status, 401..=403) {
            return UpstreamErrorClass::SlotFatal;
        }
        if matches!(http_status, 429 | 500 | 502..=504) {
            return UpstreamErrorClass::ModelCooldown;
        }
    }
    UpstreamErrorClass::ClientNonRetryable
}

fn effective_limits(
    slot: &UpstreamSlotConfig,
    profile: Option<&ProviderProfile>,
) -> (u64, u64, u64) {
    let rpm = slot
        .rpm_limit
        .or_else(|| profile.map(|p| p.limits.default_rpm))
        .unwrap_or(300);
    let tpm = slot
        .tpm_limit
        .or_else(|| profile.map(|p| p.limits.default_tpm))
        .unwrap_or(2_000_000);
    let rpd = slot
        .rpd_limit
        .or_else(|| profile.map(|p| p.limits.default_rpd))
        .unwrap_or(50_000);
    (rpm, tpm, rpd)
}

fn build_injected_fields(req: &RouteRequest, profile: &ProviderProfile) -> InjectedBodyFields {
    let caps = &profile.capabilities;
    let max_len = caps.max_session_id_len.max(16);

    let user = if caps.user {
        let base = match req.caller_user.as_deref() {
            Some(u) if !u.is_empty() => format!("br:{}:{}", req.key_tag_hash, u),
            _ => format!("br:{}", req.key_tag_hash),
        };
        Some(clamp_utf8(&base, max_len))
    } else {
        None
    };

    let session_id = if caps.session_id {
        let base = match req.caller_session_id.as_deref() {
            Some(s) if !s.is_empty() => format!("br:{}:{}", req.key_tag_hash, s),
            _ => format!("br:{}", req.key_tag_hash),
        };
        Some(clamp_utf8(&base, max_len))
    } else {
        None
    };

    let prompt_cache_key = if caps.prompt_cache_key {
        let base = match req.caller_prompt_cache_key.as_deref() {
            Some(k) if !k.is_empty() => format!("br:{}:{}", req.key_tag_hash, k),
            _ => format!("br:{}", req.key_tag_hash),
        };
        Some(clamp_utf8(&base, max_len))
    } else {
        None
    };

    InjectedBodyFields {
        user,
        session_id,
        prompt_cache_key,
        include_usage: caps.include_usage,
    }
}

fn clamp_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

fn update_soonest(slot: &mut Option<i64>, delta_ms: i64) {
    let positive = delta_ms.max(1);
    *slot = Some(match *slot {
        Some(cur) => cur.min(positive),
        None => positive,
    });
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
    use std::path::Path;

    fn load_test_engine(now_ms: i64) -> (Arc<FakeRouterClock>, Arc<RouterEngine>) {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let providers_dir = manifest_dir.join("../../config/providers");
        let catalog = ProviderCatalog::load_from_dir(&providers_dir, None).unwrap();

        let secrets = Arc::new(MemorySecretFetcher::default());
        secrets.insert("upstream", "tc_slot_1", "sk-tencent-1");
        secrets.insert("upstream", "tc_slot_2", "sk-tencent-2");
        secrets.insert("upstream", "or_slot_1", "sk-openrouter-1");
        secrets.insert("upstream", "ded_slot_1", "sk-dedicated-1");

        let slots = vec![
            UpstreamSlotConfig {
                slot_id: "tc-1".into(),
                provider: ProviderKind::TencentTokenhub,
                secret_ref: "tc_slot_1".into(),
                base_url_override: None,
                rpm_limit: Some(10),
                tpm_limit: Some(10_000),
                rpd_limit: Some(1_000),
                proactive_shift_pct: Some(90),
                enabled: true,
                priority: 1,
            },
            UpstreamSlotConfig {
                slot_id: "tc-2".into(),
                provider: ProviderKind::TencentTokenhub,
                secret_ref: "tc_slot_2".into(),
                base_url_override: None,
                rpm_limit: Some(10),
                tpm_limit: Some(10_000),
                rpd_limit: Some(1_000),
                proactive_shift_pct: Some(90),
                enabled: true,
                priority: 2,
            },
            UpstreamSlotConfig {
                slot_id: "or-1".into(),
                provider: ProviderKind::Openrouter,
                secret_ref: "or_slot_1".into(),
                base_url_override: None,
                rpm_limit: Some(100),
                tpm_limit: Some(500_000),
                rpd_limit: Some(50_000),
                proactive_shift_pct: Some(90),
                enabled: true,
                priority: 1,
            },
            UpstreamSlotConfig {
                slot_id: "ded-1".into(),
                provider: ProviderKind::Openrouter,
                secret_ref: "ded_slot_1".into(),
                base_url_override: None,
                rpm_limit: Some(100),
                tpm_limit: Some(500_000),
                rpd_limit: Some(50_000),
                proactive_shift_pct: Some(90),
                enabled: true,
                priority: 1,
            },
        ];

        let pools = vec![RoutingPoolConfig {
            pool_id: "pool-main".into(),
            primary_slot_ids: vec!["tc-1".into(), "tc-2".into()],
            secondary_slot_ids: vec!["or-1".into()],
        }];

        let clock = Arc::new(FakeRouterClock::new(now_ms));
        let engine = Arc::new(RouterEngine::new(
            catalog,
            slots,
            pools,
            Arc::clone(&clock) as Arc<dyn RouterClock>,
            secrets,
        ));
        (clock, engine)
    }

    fn base_route_req(mode: FallbackMode, est_tokens: u64) -> RouteRequest {
        RouteRequest {
            request_id: RequestId::new_v7(),
            mapping_mode: MappingMode::Pooled1ToMany,
            pinned_slot_id: None,
            routing_pool_id: Some("pool-main".into()),
            requested_model: "deepseek-v3.2".into(),
            fallback_mode: mode,
            max_allowed_buy_price_nano: Some(NanoUsd::new(140_000_000)),
            excluded_slot_ids: Vec::new(),
            key_tag_hash: "vk999".into(),
            caller_user: Some("alice".into()),
            caller_session_id: Some("s".repeat(300)),
            caller_prompt_cache_key: Some("cache-1".into()),
            est_tokens,
        }
    }

    #[tokio::test]
    async fn proactive_tpm_shift_and_capability_gated_injection() {
        // 2026-12-26 UTC -> Dec 25 price active (140M nano on Tencent, 300M nano on OpenRouter).
        let (_, engine) = load_test_engine(1_798_243_200_000);

        // Request 1 consumes 8_500 TPM on tc-1 (under 90% of 10_000 = 9_000).
        let d1 = engine
            .select_route(&base_route_req(FallbackMode::Auto, 8_500))
            .await
            .unwrap();
        assert_eq!(d1.slot_id, "tc-1");
        assert_eq!(d1.price_version_id.as_deref(), Some("pv-tc-ds-2026-12-25"));
        // Tencent omits session_id & prompt_cache_key!
        assert!(d1.injected_body_fields.user.is_some());
        assert!(d1.injected_body_fields.session_id.is_none());
        assert!(d1.injected_body_fields.prompt_cache_key.is_none());

        // Request 2 (2_000 tokens) would push tc-1 to 10_500 > 9_000 proactive cap -> shifts to tc-2 BEFORE any 429!
        let d2 = engine
            .select_route(&base_route_req(FallbackMode::Auto, 2_000))
            .await
            .unwrap();
        assert_eq!(d2.slot_id, "tc-2");
    }

    #[tokio::test]
    async fn three_mode_fallback_price_ceiling_and_time_travel_recovery() {
        let (clock, engine) = load_test_engine(1_798_243_200_000);

        // Put both Tencent primary slots into 429 cooldown for 20s.
        for slot in ["tc-1", "tc-2"] {
            engine
                .report_outcome(&RouteOutcomeReport {
                    slot_id: slot.into(),
                    model: "deepseek-v3.2".into(),
                    http_status: 429,
                    error_kind: Some("rate_limit".into()),
                    retry_after_sec: Some(20),
                    ttft_ms: None,
                    total_ms: None,
                    actual_total_tokens: 0,
                })
                .unwrap();
        }

        // 1. Strict mode -> MUST fail immediately.
        assert!(
            engine
                .select_route(&base_route_req(FallbackMode::Strict, 100))
                .await
                .is_err()
        );

        // 2. Auto mode (ceiling 140M nano) -> OpenRouter costs 300M nano -> MUST be blocked (INV-R2)!
        let explain = engine
            .explain(&RouterExplainRequest {
                routing_pool_id: "pool-main".into(),
                requested_model: "deepseek-v3.2".into(),
                fallback_mode: FallbackMode::Auto,
                max_allowed_buy_price_nano: Some(NanoUsd::new(140_000_000)),
                est_tokens: 100,
            })
            .unwrap();
        assert!(explain.selected_slot_id.is_none());
        assert!(
            explain
                .trace
                .candidates
                .iter()
                .any(|c| c.slot_id == "or-1" && c.reason == "exceeds_auto_price_ceiling")
        );

        // 3. NoFail mode -> ignores ceiling, falls back to OpenRouter Tier 2, clamps session_id <= 256!
        let d_nofail = engine
            .select_route(&base_route_req(FallbackMode::NoFail, 100))
            .await
            .unwrap();
        assert_eq!(d_nofail.slot_id, "or-1");
        assert!(d_nofail.is_fallback);
        assert_eq!(
            d_nofail.resolved_upstream_model,
            "deepseek/deepseek-chat-v3-0324"
        );
        let sid = d_nofail.injected_body_fields.session_id.unwrap();
        assert!(sid.len() <= 256);
        assert!(d_nofail.injected_body_fields.prompt_cache_key.is_some());

        // 4. Advance FakeClock past Dec 31 midnight + cooldown -> tc-1 recovers with NEW price version!
        clock.set(1_798_675_200_000);
        let d_recovered = engine
            .select_route(&base_route_req(FallbackMode::Strict, 100))
            .await
            .unwrap();
        assert_eq!(d_recovered.slot_id, "tc-1");
        assert_eq!(
            d_recovered.price_version_id.as_deref(),
            Some("pv-tc-ds-2026-12-31")
        );
        assert_eq!(
            d_recovered.route_buy_input_nano_per_1m,
            NanoUsd::new(200_000_000)
        );
    }

    #[tokio::test]
    async fn dedicated_1_to_1_never_fails_over_and_402_quarantines_slot() {
        let (_, engine) = load_test_engine(1_798_243_200_000);
        let mut req = base_route_req(FallbackMode::NoFail, 100);
        req.mapping_mode = MappingMode::Dedicated1To1;
        req.pinned_slot_id = Some("ded-1".into());

        let ok_d = engine.select_route(&req).await.unwrap();
        assert_eq!(ok_d.slot_id, "ded-1");

        // Report 402 Insufficient Credits -> entire slot quarantined.
        engine
            .report_outcome(&RouteOutcomeReport {
                slot_id: "ded-1".into(),
                model: "deepseek-v3.2".into(),
                http_status: 402,
                error_kind: Some("insufficient credits".into()),
                retry_after_sec: None,
                ttft_ms: None,
                total_ms: None,
                actual_total_tokens: 0,
            })
            .unwrap();

        // Even under NoFail, Dedicated 1:1 MUST NOT failover to or-1 or tc-1 (INV-R1)!
        assert!(engine.select_route(&req).await.is_err());

        // Verify schedule export contains all configured provider effective-dated versions.
        let sched = engine.sync_schedule_request();
        assert!(sched.entries.len() >= 4);
    }
}
