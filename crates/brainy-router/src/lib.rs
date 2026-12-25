// AI Context & Invariants
// Role: L2 live Platform/UpstreamKey/SKU router, per-(upstream_key_id, sku_id) RPM/TPM/RPD accounting, Retry-After breakers, 3-mode fallback, and router.explain engine.
// Pre: ProviderCatalog seeded from TOML; live CRUD via router-ctrl.sock; secrets via SecretFetcher (secrets-rt.sock); time via RouterClock.
// Post: Returns RouteDecision with capability-gated body injection, served_sku_id, buy/base_sell rates, scrub_terms, and structured RouteTrace.
// Invariants: INV-R1 (Dedicated 1:1 zero failover), INV-R2 (auto checks BOTH input & output buy ceilings), INV-R3 (zero secrets on disk), zero RPM/TPM double-count.

pub mod config;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use brainy_ipc::envelope::{IpcRequest, IpcResponse};
use brainy_ipc::messages::{
    InjectedBodyFields, ListPlatformsResponse, ListRouterSkusResponse, ListUpstreamKeysResponse,
    PlatformConfigDto, RouteCandidateTrace, RouteDecision, RouteOutcomeReport, RouteRequest,
    RouteTrace, RouterExplainRequest, RouterExplainResponse, RouterSkuDto, SecretGetRequest,
    SecretGetResponse, SkuCapacityResponse, SkuCapacityStatusDto, SyncSupplyScheduleRequest,
    UpstreamKeyConfigDto,
};
use brainy_ipc::{IpcClient, RetryPolicy};
use brainy_types::{
    FallbackMode, MappingMode, NanoUsd, ProviderKind, RequestId, SkuLifecycleStatus,
};
use serde::Serialize;
use serde_json::json;
use thiserror::Error;

use crate::config::{
    ProviderCatalog, ProviderProfile, RouterSkuConfig, RoutingPoolConfig, RuntimeTopologyConfig,
    SkuKeyBindingConfig, UpstreamSlotConfig, save_topology_atomic,
};

const ONE_MIN_MS: i64 = 60_000;
const ONE_DAY_MS: i64 = 86_400_000;
const SLOT_QUARANTINE_MS: i64 = 300_000;
const MAX_REPLACEMENT_HOPS: usize = 16;

#[derive(Debug, Error)]
pub enum RouterError {
    #[error("route unavailable ({code}): {message}")]
    Unavailable {
        code: &'static str,
        message: String,
        retry_after_sec: Option<u64>,
    },
    #[error("invalid configuration: {0}")]
    Config(String),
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

/// Sliding-window RPM/TPM/RPD counter with signed token-delta reconciliation (zero double-counting!).
#[derive(Debug, Default)]
struct SlidingWindow {
    min_events: VecDeque<(i64, u64)>,
    token_deltas: VecDeque<(i64, i64)>,
    day_timestamps: VecDeque<i64>,
    min_tokens_base: u64,
    min_tokens_delta: i64,
}

impl SlidingWindow {
    fn prune(&mut self, now_ms: i64) {
        let min_cutoff = now_ms.saturating_sub(ONE_MIN_MS);
        while let Some(&(ts, tokens)) = self.min_events.front() {
            if ts <= min_cutoff {
                self.min_events.pop_front();
                self.min_tokens_base = self.min_tokens_base.saturating_sub(tokens);
            } else {
                break;
            }
        }
        while let Some(&(ts, delta)) = self.token_deltas.front() {
            if ts <= min_cutoff {
                self.token_deltas.pop_front();
                self.min_tokens_delta = self.min_tokens_delta.saturating_sub(delta);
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
        let net_tokens = i128::from(self.min_tokens_base) + i128::from(self.min_tokens_delta);
        let tpm = u64::try_from(net_tokens.max(0)).unwrap_or(u64::MAX);
        (
            self.min_events.len() as u64,
            tpm,
            self.day_timestamps.len() as u64,
        )
    }

    /// Records 1 dispatched request + its provisional `est_tokens` estimate.
    fn record_request(&mut self, now_ms: i64, est_tokens: u64) {
        self.prune(now_ms);
        self.min_events.push_back((now_ms, est_tokens));
        self.min_tokens_base = self.min_tokens_base.saturating_add(est_tokens);
        self.day_timestamps.push_back(now_ms);
    }

    /// Reconciles actual tokens on completion WITHOUT adding a second RPM/RPD event.
    fn reconcile_tokens(
        &mut self,
        now_ms: i64,
        est_tokens_reserved: u64,
        actual_total_tokens: u64,
    ) {
        self.prune(now_ms);
        let delta = i128::from(actual_total_tokens) - i128::from(est_tokens_reserved);
        if delta == 0 {
            return;
        }
        let clamped =
            i64::try_from(delta.clamp(i128::from(i64::MIN / 2), i128::from(i64::MAX / 2)))
                .unwrap_or(0);
        self.token_deltas.push_back((now_ms, clamped));
        self.min_tokens_delta = self.min_tokens_delta.saturating_add(clamped);
    }
}

#[derive(Debug, Default)]
struct RuntimeState {
    /// Primary per-`(upstream_key_id, sku_id)` capacity windows (`DEC-039`).
    key_sku_windows: HashMap<(String, String), SlidingWindow>,
    /// Account-wide capacity windows (enforced when `platform.enforce_account_cap == true` or legacy pool mode).
    slot_windows: HashMap<String, SlidingWindow>,
    slot_quarantine_until: HashMap<String, i64>,
    model_cooldown_until: HashMap<(String, String), i64>,
}

#[derive(Debug, Clone)]
struct TopologyState {
    catalog: ProviderCatalog,
    slots: BTreeMap<String, UpstreamSlotConfig>,
    pools: BTreeMap<String, RoutingPoolConfig>,
    skus: BTreeMap<String, RouterSkuConfig>,
}

impl TopologyState {
    fn snapshot_for_persistence(&self) -> RuntimeTopologyConfig {
        RuntimeTopologyConfig {
            catalog_version: self.catalog.catalog_version,
            provider_overrides: self.catalog.providers.values().cloned().collect(),
            slots: self.slots.values().cloned().collect(),
            pools: self.pools.values().cloned().collect(),
            skus: self.skus.values().cloned().collect(),
        }
    }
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
    served_sku_id: Option<String>,
    is_fallback: bool,
    price_version_id: String,
    buy_input_nano: NanoUsd,
    buy_output_nano: NanoUsd,
    base_sell_input_nano: Option<NanoUsd>,
    base_sell_output_nano: Option<NanoUsd>,
}

pub struct RouterEngine {
    topology: RwLock<TopologyState>,
    persist_path: Option<PathBuf>,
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
        Self::new_with_skus(catalog, slots, pools, Vec::new(), clock, secrets)
    }

    #[must_use]
    pub fn new_with_skus(
        catalog: ProviderCatalog,
        slots: Vec<UpstreamSlotConfig>,
        pools: Vec<RoutingPoolConfig>,
        skus: Vec<RouterSkuConfig>,
        clock: Arc<dyn RouterClock>,
        secrets: Arc<dyn SecretFetcher>,
    ) -> Self {
        let slot_map = slots.into_iter().map(|s| (s.slot_id.clone(), s)).collect();
        let pool_map = pools.into_iter().map(|p| (p.pool_id.clone(), p)).collect();
        let sku_map = skus.into_iter().map(|s| (s.sku_id.clone(), s)).collect();
        Self {
            topology: RwLock::new(TopologyState {
                catalog,
                slots: slot_map,
                pools: pool_map,
                skus: sku_map,
            }),
            persist_path: None,
            clock,
            secrets,
            state: RwLock::new(RuntimeState::default()),
        }
    }

    #[must_use]
    pub fn with_persistence(mut self, path: PathBuf) -> Self {
        self.persist_path = Some(path);
        self
    }

    #[must_use]
    pub fn sync_schedule_request(&self) -> SyncSupplyScheduleRequest {
        self.topology
            .read()
            .map(|t| t.catalog.build_supply_schedule())
            .unwrap_or(SyncSupplyScheduleRequest {
                catalog_version: 1,
                entries: Vec::new(),
            })
    }

    #[must_use]
    pub fn list_models(&self) -> Vec<String> {
        let Ok(topo) = self.topology.read() else {
            return Vec::new();
        };
        let mut set: BTreeSet<String> = topo.catalog.list_canonical_models().into_iter().collect();
        for sku in topo.skus.values() {
            if sku.lifecycle_status != SkuLifecycleStatus::Retired {
                set.insert(sku.appearance_name.clone());
            }
        }
        set.into_iter().collect()
    }

    pub fn list_platforms(&self) -> Result<ListPlatformsResponse, RouterError> {
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        Ok(ListPlatformsResponse {
            catalog_version: topo.catalog.catalog_version,
            platforms: topo
                .catalog
                .providers
                .values()
                .map(ProviderProfile::to_dto)
                .collect(),
        })
    }

    pub fn upsert_platform(
        &self,
        dto: PlatformConfigDto,
    ) -> Result<PlatformConfigDto, RouterError> {
        let mut topo = self.topology.write().map_err(|_| RouterError::Lock)?;
        let existing_models = topo
            .catalog
            .providers
            .get(&dto.provider)
            .map(|p| p.models.clone())
            .unwrap_or_default();
        let profile = ProviderProfile::from_dto(dto, existing_models)
            .map_err(|e| RouterError::Config(e.to_string()))?;
        let out = profile.to_dto();
        topo.catalog.providers.insert(profile.provider, profile);
        topo.catalog.catalog_version = topo.catalog.catalog_version.saturating_add(1);
        self.persist_locked(&topo)?;
        Ok(out)
    }

    pub fn list_upstream_keys(&self) -> Result<ListUpstreamKeysResponse, RouterError> {
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        Ok(ListUpstreamKeysResponse {
            catalog_version: topo.catalog.catalog_version,
            keys: topo
                .slots
                .values()
                .map(UpstreamSlotConfig::to_dto)
                .collect(),
        })
    }

    pub fn upsert_upstream_key(
        &self,
        dto: UpstreamKeyConfigDto,
    ) -> Result<UpstreamKeyConfigDto, RouterError> {
        let slot =
            UpstreamSlotConfig::from_dto(dto).map_err(|e| RouterError::Config(e.to_string()))?;
        let mut topo = self.topology.write().map_err(|_| RouterError::Lock)?;
        if !topo.catalog.providers.contains_key(&slot.provider) {
            return Err(RouterError::Config(format!(
                "unknown platform {:?}",
                slot.provider
            )));
        }
        let out = slot.to_dto();
        topo.slots.insert(slot.slot_id.clone(), slot);
        topo.catalog.catalog_version = topo.catalog.catalog_version.saturating_add(1);
        self.persist_locked(&topo)?;
        Ok(out)
    }

    pub fn list_skus(&self) -> Result<ListRouterSkusResponse, RouterError> {
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        Ok(ListRouterSkusResponse {
            catalog_version: topo.catalog.catalog_version,
            skus: topo.skus.values().map(RouterSkuConfig::to_dto).collect(),
        })
    }

    pub fn upsert_sku(&self, dto: RouterSkuDto) -> Result<RouterSkuDto, RouterError> {
        let sku = RouterSkuConfig::from_dto(dto).map_err(|e| RouterError::Config(e.to_string()))?;
        let mut topo = self.topology.write().map_err(|_| RouterError::Lock)?;
        if !topo.catalog.providers.contains_key(&sku.platform_id) {
            return Err(RouterError::Config(format!(
                "unknown platform {:?}",
                sku.platform_id
            )));
        }
        for binding in &sku.key_bindings {
            let Some(slot) = topo.slots.get(&binding.upstream_key_id) else {
                return Err(RouterError::Config(format!(
                    "unknown upstream_key_id '{}'",
                    binding.upstream_key_id
                )));
            };
            if slot.provider != sku.platform_id {
                return Err(RouterError::Config(format!(
                    "upstream_key_id '{}' belongs to {:?}, not SKU platform {:?}",
                    binding.upstream_key_id, slot.provider, sku.platform_id
                )));
            }
        }
        let out = sku.to_dto();
        topo.skus.insert(sku.sku_id.clone(), sku);
        topo.catalog.catalog_version = topo.catalog.catalog_version.saturating_add(1);
        self.persist_locked(&topo)?;
        Ok(out)
    }

    /// Returns live per-`(upstream_key_id, sku_id)` capacity and circuit-breaker status (`DEC-039`).
    pub fn sku_capacity(&self) -> Result<SkuCapacityResponse, RouterError> {
        let now_ms = self.clock.now_ms();
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;
        let mut entries = Vec::new();
        for sku in topo.skus.values() {
            let profile = topo.catalog.providers.get(&sku.platform_id);
            for binding in &sku.key_bindings {
                let Some(slot) = topo.slots.get(&binding.upstream_key_id) else {
                    continue;
                };
                let (rpm_limit, tpm_limit, rpd_limit, _) =
                    effective_binding_limits(binding, slot, profile);
                let win_key = (slot.slot_id.clone(), sku.sku_id.clone());
                let (rpm_used, tpm_used, rpd_used) = guard
                    .key_sku_windows
                    .entry(win_key.clone())
                    .or_default()
                    .current_counts(now_ms);
                let quarantined = guard
                    .slot_quarantine_until
                    .get(&slot.slot_id)
                    .is_some_and(|&until| until > now_ms);
                let cooldown_until_ms = guard
                    .model_cooldown_until
                    .get(&win_key)
                    .copied()
                    .filter(|&until| until > now_ms);
                entries.push(SkuCapacityStatusDto {
                    upstream_key_id: slot.slot_id.clone(),
                    sku_id: sku.sku_id.clone(),
                    platform_id: sku.platform_id,
                    enabled: slot.enabled && binding.enabled,
                    quarantined,
                    cooldown_until_ms,
                    rpm_used,
                    tpm_used,
                    rpd_used,
                    rpm_limit,
                    tpm_limit,
                    rpd_limit,
                });
            }
        }
        Ok(SkuCapacityResponse {
            catalog_version: topo.catalog.catalog_version,
            entries,
        })
    }

    pub fn slot_statuses(&self) -> Result<Vec<SlotStatusView>, RouterError> {
        let now_ms = self.clock.now_ms();
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;
        let mut out = Vec::with_capacity(topo.slots.len());
        for slot in topo.slots.values() {
            let profile = topo.catalog.providers.get(&slot.provider);
            let (rpm_limit, tpm_limit, _) = effective_slot_limits(slot, profile);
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
            mapping_mode: req.mapping_mode.unwrap_or(MappingMode::Pooled1ToMany),
            pinned_slot_id: req.pinned_slot_id.clone(),
            routing_pool_id: Some(req.routing_pool_id.clone()),
            requested_model: req.requested_model.clone(),
            fallback_mode: req.fallback_mode,
            max_allowed_buy_price_nano: req.max_allowed_buy_price_nano,
            max_allowed_buy_output_price_nano: req.max_allowed_buy_output_price_nano,
            excluded_slot_ids: Vec::new(),
            excluded_sku_ids: Vec::new(),
            key_tag_hash: "explain".into(),
            caller_user: None,
            caller_session_id: None,
            caller_prompt_cache_key: None,
            est_tokens: req.est_tokens,
        };
        let (catalog_version, picked, trace, _) = self.evaluate_candidates(&synthetic, false)?;
        Ok(RouterExplainResponse {
            catalog_version,
            selected_slot_id: picked.as_ref().map(|c| c.slot.slot_id.clone()),
            selected_model: picked.as_ref().map(|c| c.served_model_alias.clone()),
            trace,
        })
    }

    /// Selects an upstream route, records provisional sliding-window usage, and resolves upstream API secret in memory.
    pub async fn select_route(&self, req: &RouteRequest) -> Result<RouteDecision, RouterError> {
        let (_, picked, trace, retry_after_sec) = self.evaluate_candidates(req, true)?;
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

        let profile = {
            let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
            topo.catalog
                .providers
                .get(&chosen.provider)
                .cloned()
                .ok_or_else(|| RouterError::Unavailable {
                    code: "provider_missing",
                    message: "provider profile missing".into(),
                    retry_after_sec: None,
                })?
        };

        let api_key = self
            .secrets
            .fetch("upstream", &chosen.slot.secret_ref)
            .await?;

        let target_url = chosen
            .slot
            .base_url_override
            .clone()
            .unwrap_or_else(|| profile.base_url.clone());

        let injected = build_injected_fields(req, &profile);

        Ok(RouteDecision {
            slot_id: chosen.slot.slot_id,
            provider_kind: chosen.provider,
            target_url,
            auth_header: format!("Bearer {api_key}"),
            extra_headers: profile.extra_headers.clone(),
            resolved_upstream_model: chosen.upstream_model,
            served_model_alias: chosen.served_model_alias,
            served_sku_id: chosen.served_sku_id,
            is_fallback: chosen.is_fallback,
            price_version_id: Some(chosen.price_version_id),
            route_buy_input_nano_per_1m: chosen.buy_input_nano,
            route_buy_output_nano_per_1m: chosen.buy_output_nano,
            route_base_sell_input_nano_per_1m: chosen.base_sell_input_nano,
            route_base_sell_output_nano_per_1m: chosen.base_sell_output_nano,
            injected_body_fields: injected,
            timeout_ttft_ms: profile.timeout_ttft_ms,
            scrub_terms: profile.scrub_terms.clone(),
            trace: Some(trace),
        })
    }

    /// Reconciles actual tokens (zero RPM/RPD double-count!) & updates circuit breakers.
    pub fn report_outcome(&self, report: &RouteOutcomeReport) -> Result<(), RouterError> {
        let now_ms = self.clock.now_ms();
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;

        if report.actual_total_tokens > 0 || report.est_tokens_reserved > 0 {
            let win_key = (report.slot_id.clone(), report.model.clone());
            if let Some(win) = guard.key_sku_windows.get_mut(&win_key) {
                win.reconcile_tokens(
                    now_ms,
                    report.est_tokens_reserved,
                    report.actual_total_tokens,
                );
            }
            if let Some(slot_win) = guard.slot_windows.get_mut(&report.slot_id) {
                slot_win.reconcile_tokens(
                    now_ms,
                    report.est_tokens_reserved,
                    report.actual_total_tokens,
                );
            }
        }

        if (200..300).contains(&report.http_status) {
            return Ok(());
        }

        let rules = topo
            .slots
            .get(&report.slot_id)
            .and_then(|s| topo.catalog.providers.get(&s.provider))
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

    fn persist_locked(&self, topo: &TopologyState) -> Result<(), RouterError> {
        if let Some(ref path) = self.persist_path {
            save_topology_atomic(path, &topo.snapshot_for_persistence())
                .map_err(|e| RouterError::Config(format!("failed persisting router state: {e}")))?;
        }
        Ok(())
    }

    fn evaluate_candidates(
        &self,
        req: &RouteRequest,
        commit_usage: bool,
    ) -> Result<(u64, Option<CandidateSelection>, RouteTrace, Option<u64>), RouterError> {
        let now_ms = self.clock.now_ms();
        let topo = self.topology.read().map_err(|_| RouterError::Lock)?;
        let catalog_version = topo.catalog.catalog_version;
        let mut guard = self.state.write().map_err(|_| RouterError::Lock)?;
        let mut trace = RouteTrace {
            request_id: req.request_id,
            fallback_mode: req.fallback_mode,
            price_ceiling_nano: req.max_allowed_buy_price_nano,
            output_price_ceiling_nano: req.max_allowed_buy_output_price_nano,
            candidates: Vec::new(),
        };
        let mut soonest_retry_ms: Option<i64> = None;

        // First-class SKU routing path when requested_model matches a configured RouterSkuConfig.
        if let Some(initial_sku) = find_sku_by_id_or_name(&topo.skus, &req.requested_model) {
            let Some(active_sku) = resolve_active_sku(&topo.skus, initial_sku, now_ms) else {
                trace.candidates.push(RouteCandidateTrace {
                    tier: 1,
                    slot_id: "<none>".into(),
                    model: initial_sku.sku_id.clone(),
                    action: "skip".into(),
                    reason: "sku_retired_no_replacement".into(),
                    buy_input_nano_per_1m: None,
                    buy_output_nano_per_1m: None,
                });
                return Ok((catalog_version, None, trace, None));
            };
            let picked = evaluate_sku_candidates(
                &topo,
                &mut guard,
                &mut trace,
                &mut soonest_retry_ms,
                active_sku,
                req,
                now_ms,
                commit_usage,
            );
            let retry_sec =
                soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
            return Ok((catalog_version, picked, trace, retry_sec));
        }

        // Legacy ProviderCatalog + RoutingPool fallback path (preserves full TOML-only backward compatibility).
        if req.mapping_mode == MappingMode::Dedicated1To1 {
            let Some(pinned_id) = req.pinned_slot_id.as_deref() else {
                trace.candidates.push(RouteCandidateTrace {
                    tier: 1,
                    slot_id: "<none>".into(),
                    model: req.requested_model.clone(),
                    action: "skip".into(),
                    reason: "missing_pinned_slot_id".into(),
                    buy_input_nano_per_1m: None,
                    buy_output_nano_per_1m: None,
                });
                return Ok((catalog_version, None, trace, None));
            };
            let picked = try_legacy_candidate(
                &topo,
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
                record_usage(
                    &mut guard,
                    &c.slot.slot_id,
                    &c.served_model_alias,
                    now_ms,
                    req.est_tokens,
                    true,
                );
            }
            let retry_sec =
                soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
            return Ok((catalog_version, picked, trace, retry_sec));
        }

        let (primary_ids, secondary_ids) = pool_slot_ids(&topo, req.routing_pool_id.as_deref());

        let mut tier1_candidates = Vec::new();
        for slot_id in &primary_ids {
            if let Some((slot, load_score)) =
                slot_load_if_defined(&topo, &mut guard, slot_id, now_ms)
            {
                tier1_candidates.push((load_score, slot.priority, slot_id.clone()));
            }
        }
        tier1_candidates.sort_by_key(|(load, prio, id)| (*load, *prio, id.clone()));

        for (_, _, slot_id) in &tier1_candidates {
            if let Some(chosen) = try_legacy_candidate(
                &topo,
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
                    record_usage(
                        &mut guard,
                        &chosen.slot.slot_id,
                        &chosen.served_model_alias,
                        now_ms,
                        req.est_tokens,
                        true,
                    );
                }
                return Ok((catalog_version, Some(chosen), trace, None));
            }
            if req.fallback_mode == FallbackMode::Strict {
                let retry_sec =
                    soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
                return Ok((catalog_version, None, trace, retry_sec));
            }
        }

        if req.fallback_mode == FallbackMode::Strict {
            let retry_sec =
                soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
            return Ok((catalog_version, None, trace, retry_sec));
        }

        let enforce_ceiling = req.fallback_mode == FallbackMode::Auto;

        for slot_id in &secondary_ids {
            if let Some(chosen) = try_legacy_candidate(
                &topo,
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
                    record_usage(
                        &mut guard,
                        &chosen.slot.slot_id,
                        &chosen.served_model_alias,
                        now_ms,
                        req.est_tokens,
                        true,
                    );
                }
                return Ok((catalog_version, Some(chosen), trace, None));
            }
        }

        let fallback_models = fallback_models_for(&topo, &req.requested_model);
        let all_slots: Vec<String> = primary_ids
            .iter()
            .chain(secondary_ids.iter())
            .cloned()
            .collect();
        for fb_model in &fallback_models {
            for slot_id in &all_slots {
                if let Some(chosen) = try_legacy_candidate(
                    &topo,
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
                        record_usage(
                            &mut guard,
                            &chosen.slot.slot_id,
                            &chosen.served_model_alias,
                            now_ms,
                            req.est_tokens,
                            true,
                        );
                    }
                    return Ok((catalog_version, Some(chosen), trace, None));
                }
            }
        }

        let retry_sec = soonest_retry_ms.map(|ms| u64::try_from((ms + 999) / 1000).unwrap_or(1));
        Ok((catalog_version, None, trace, retry_sec))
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

    /// Handles control-plane CRUD & observability requests on `router-ctrl.sock` (`DEC-039`).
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
            "router.sku_capacity" => match self.sku_capacity() {
                Ok(resp) => ok_json(id, rid, resp),
                Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
            },
            "router.list_platforms" => match self.list_platforms() {
                Ok(resp) => ok_json(id, rid, resp),
                Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
            },
            "router.upsert_platform" => {
                let parsed: PlatformConfigDto = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.upsert_platform(parsed) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
                }
            }
            "router.list_upstream_keys" => match self.list_upstream_keys() {
                Ok(resp) => ok_json(id, rid, resp),
                Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
            },
            "router.upsert_upstream_key" => {
                let parsed: UpstreamKeyConfigDto = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.upsert_upstream_key(parsed) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
                }
            }
            "router.list_skus" => match self.list_skus() {
                Ok(resp) => ok_json(id, rid, resp),
                Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
            },
            "router.upsert_sku" => {
                let parsed: RouterSkuDto = match serde_json::from_value(req.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        return IpcResponse::err(id, rid, "invalid_payload", e.to_string(), false);
                    }
                };
                match self.upsert_sku(parsed) {
                    Ok(resp) => ok_json(id, rid, resp),
                    Err(e) => IpcResponse::err(id, rid, "router_error", e.to_string(), false),
                }
            }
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

#[allow(clippy::too_many_arguments)]
fn evaluate_sku_candidates(
    topo: &TopologyState,
    state: &mut RuntimeState,
    trace: &mut RouteTrace,
    soonest_retry_ms: &mut Option<i64>,
    primary_sku: &RouterSkuConfig,
    req: &RouteRequest,
    now_ms: i64,
    commit_usage: bool,
) -> Option<CandidateSelection> {
    // INV-R1: Dedicated 1:1 MUST strictly resolve pinned_slot_id bound to primary_sku with ZERO failover!
    if req.mapping_mode == MappingMode::Dedicated1To1 {
        let Some(pinned_id) = req.pinned_slot_id.as_deref() else {
            trace.candidates.push(RouteCandidateTrace {
                tier: 1,
                slot_id: "<none>".into(),
                model: primary_sku.sku_id.clone(),
                action: "skip".into(),
                reason: "missing_pinned_slot_id".into(),
                buy_input_nano_per_1m: None,
                buy_output_nano_per_1m: None,
            });
            return None;
        };
        let Some(binding) = primary_sku
            .key_bindings
            .iter()
            .find(|b| b.upstream_key_id == pinned_id)
        else {
            trace.candidates.push(RouteCandidateTrace {
                tier: 1,
                slot_id: pinned_id.to_string(),
                model: primary_sku.sku_id.clone(),
                action: "skip".into(),
                reason: "pinned_key_not_bound_to_sku".into(),
                buy_input_nano_per_1m: None,
                buy_output_nano_per_1m: None,
            });
            return None;
        };
        let picked = try_sku_binding(
            topo,
            state,
            trace,
            soonest_retry_ms,
            1,
            primary_sku,
            binding,
            false,
            req,
            now_ms,
            false,
        );
        if let Some(ref c) = picked
            && commit_usage
        {
            let enforce_cap = topo
                .catalog
                .providers
                .get(&c.provider)
                .is_some_and(|p| p.limits.enforce_account_cap);
            record_usage(
                state,
                &c.slot.slot_id,
                &primary_sku.sku_id,
                now_ms,
                req.est_tokens,
                enforce_cap,
            );
        }
        return picked;
    }

    // Pooled 1:Many Tier 1: healthy bindings on primary_sku sorted by lowest (key, sku) load & priority.
    if let Some(chosen) = try_sku_bindings_ordered(
        topo,
        state,
        trace,
        soonest_retry_ms,
        1,
        primary_sku,
        false,
        req,
        now_ms,
        false,
        commit_usage,
    ) {
        return Some(chosen);
    }

    // Strict mode: primary SKU only — zero fallback!
    if req.fallback_mode == FallbackMode::Strict {
        return None;
    }

    let enforce_ceiling = req.fallback_mode == FallbackMode::Auto;

    // Tier 2/3: Walk Admin-configured ordered fallback_sku_ids!
    let mut visited = BTreeSet::new();
    visited.insert(primary_sku.sku_id.clone());
    for (idx, fb_sku_id) in primary_sku.fallback_sku_ids.iter().enumerate() {
        if !visited.insert(fb_sku_id.clone())
            || req.excluded_sku_ids.iter().any(|ex| ex == fb_sku_id)
        {
            continue;
        }
        let Some(fb_raw) = topo.skus.get(fb_sku_id) else {
            trace.candidates.push(RouteCandidateTrace {
                tier: 2,
                slot_id: "<none>".into(),
                model: fb_sku_id.clone(),
                action: "skip".into(),
                reason: "fallback_sku_not_found".into(),
                buy_input_nano_per_1m: None,
                buy_output_nano_per_1m: None,
            });
            continue;
        };
        let Some(fb_sku) = resolve_active_sku(&topo.skus, fb_raw, now_ms) else {
            continue;
        };
        if fb_sku.access_mode != MappingMode::Pooled1ToMany {
            continue;
        }
        let tier = if idx == 0 { 2 } else { 3 };
        if let Some(chosen) = try_sku_bindings_ordered(
            topo,
            state,
            trace,
            soonest_retry_ms,
            tier,
            fb_sku,
            true,
            req,
            now_ms,
            enforce_ceiling,
            commit_usage,
        ) {
            return Some(chosen);
        }
    }

    None
}

#[allow(clippy::too_many_arguments)]
fn try_sku_bindings_ordered(
    topo: &TopologyState,
    state: &mut RuntimeState,
    trace: &mut RouteTrace,
    soonest_retry_ms: &mut Option<i64>,
    tier: u8,
    sku: &RouterSkuConfig,
    is_fallback: bool,
    req: &RouteRequest,
    now_ms: i64,
    enforce_price_ceiling: bool,
    commit_usage: bool,
) -> Option<CandidateSelection> {
    let profile = topo.catalog.providers.get(&sku.platform_id);
    let mut ordered: Vec<(u64, u16, usize)> = Vec::with_capacity(sku.key_bindings.len());
    for (idx, b) in sku.key_bindings.iter().enumerate() {
        let load = if let Some(slot) = topo.slots.get(&b.upstream_key_id) {
            let (_, tpm_limit, _, _) = effective_binding_limits(b, slot, profile);
            let (_, tpm_used, _) = state
                .key_sku_windows
                .entry((slot.slot_id.clone(), sku.sku_id.clone()))
                .or_default()
                .current_counts(now_ms);
            tpm_used
                .saturating_mul(1_000)
                .checked_div(tpm_limit)
                .unwrap_or(0)
        } else {
            u64::MAX
        };
        ordered.push((load, b.priority, idx));
    }
    ordered.sort_by_key(|(load, prio, idx)| (*load, *prio, *idx));

    for (_, _, idx) in ordered {
        let binding = &sku.key_bindings[idx];
        if let Some(chosen) = try_sku_binding(
            topo,
            state,
            trace,
            soonest_retry_ms,
            tier,
            sku,
            binding,
            is_fallback,
            req,
            now_ms,
            enforce_price_ceiling,
        ) {
            if commit_usage {
                let enforce_cap = profile.is_some_and(|p| p.limits.enforce_account_cap);
                record_usage(
                    state,
                    &chosen.slot.slot_id,
                    &sku.sku_id,
                    now_ms,
                    req.est_tokens,
                    enforce_cap,
                );
            }
            return Some(chosen);
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn try_sku_binding(
    topo: &TopologyState,
    state: &mut RuntimeState,
    trace: &mut RouteTrace,
    soonest_retry_ms: &mut Option<i64>,
    tier: u8,
    sku: &RouterSkuConfig,
    binding: &SkuKeyBindingConfig,
    is_fallback: bool,
    req: &RouteRequest,
    now_ms: i64,
    enforce_price_ceiling: bool,
) -> Option<CandidateSelection> {
    let slot_id = &binding.upstream_key_id;
    let buy_input = NanoUsd::new(sku.buy_input_nano_per_1m);
    let buy_output = NanoUsd::new(sku.buy_output_nano_per_1m);

    if !binding.enabled {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "binding_disabled".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    let Some(slot) = topo.slots.get(slot_id) else {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "slot_not_found".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    };

    if !slot.enabled {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "slot_disabled".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    if req.excluded_slot_ids.iter().any(|ex| ex == slot_id) {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "excluded_on_retry".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    if let Some(&until) = state.slot_quarantine_until.get(slot_id)
        && until > now_ms
    {
        update_soonest(soonest_retry_ms, until - now_ms);
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "slot_quarantined".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    if let Some(&until) = state
        .model_cooldown_until
        .get(&(slot_id.clone(), sku.sku_id.clone()))
        && until > now_ms
    {
        update_soonest(soonest_retry_ms, until - now_ms);
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "sku_cooldown".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    // INV-R2: Under `auto` mode, BOTH input AND output buy prices MUST stay <= caller ceiling!
    if enforce_price_ceiling
        && (req
            .max_allowed_buy_price_nano
            .is_some_and(|in_ceil| buy_input > in_ceil)
            || req
                .max_allowed_buy_output_price_nano
                .is_some_and(|out_ceil| buy_output > out_ceil))
    {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: "exceeds_auto_price_ceiling".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    let profile = topo.catalog.providers.get(&sku.platform_id);
    let (rpm_limit, tpm_limit, rpd_limit, shift_pct) =
        effective_binding_limits(binding, slot, profile);
    let (rpm_used, tpm_used, rpd_used) = state
        .key_sku_windows
        .entry((slot_id.clone(), sku.sku_id.clone()))
        .or_default()
        .current_counts(now_ms);

    if let Some(reason) = check_capacity_caps(
        rpm_used,
        tpm_used,
        rpd_used,
        rpm_limit,
        tpm_limit,
        rpd_limit,
        shift_pct,
        req.est_tokens,
        soonest_retry_ms,
    ) {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.clone(),
            model: sku.sku_id.clone(),
            action: "skip".into(),
            reason: reason.into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    // Optional account-wide key cap when Platform shares limits across models.
    if profile.is_some_and(|p| p.limits.enforce_account_cap) {
        let (acc_rpm, acc_tpm, acc_rpd) = effective_slot_limits(slot, profile);
        let acc_shift = u64::from(
            slot.proactive_shift_pct
                .or_else(|| profile.map(|p| p.limits.proactive_shift_pct))
                .unwrap_or(90),
        );
        let (u_rpm, u_tpm, u_rpd) = state
            .slot_windows
            .entry(slot_id.clone())
            .or_default()
            .current_counts(now_ms);
        if let Some(reason) = check_capacity_caps(
            u_rpm,
            u_tpm,
            u_rpd,
            acc_rpm,
            acc_tpm,
            acc_rpd,
            acc_shift,
            req.est_tokens,
            soonest_retry_ms,
        ) {
            trace.candidates.push(RouteCandidateTrace {
                tier,
                slot_id: slot_id.clone(),
                model: sku.sku_id.clone(),
                action: "skip".into(),
                reason: format!("account_{reason}"),
                buy_input_nano_per_1m: Some(buy_input),
                buy_output_nano_per_1m: Some(buy_output),
            });
            return None;
        }
    }

    trace.candidates.push(RouteCandidateTrace {
        tier,
        slot_id: slot_id.clone(),
        model: sku.sku_id.clone(),
        action: "pick".into(),
        reason: if is_fallback {
            format!("selected_tier_{tier}_fallback_sku")
        } else {
            "selected_primary_sku".into()
        },
        buy_input_nano_per_1m: Some(buy_input),
        buy_output_nano_per_1m: Some(buy_output),
    });

    Some(CandidateSelection {
        slot: slot.clone(),
        provider: sku.platform_id,
        upstream_model: sku.upstream_model_id.clone(),
        served_model_alias: sku.sku_id.clone(),
        served_sku_id: Some(sku.sku_id.clone()),
        is_fallback,
        price_version_id: format!("sku:{}", sku.sku_id),
        buy_input_nano: buy_input,
        buy_output_nano: buy_output,
        base_sell_input_nano: Some(NanoUsd::new(sku.base_sell_input_nano_per_1m)),
        base_sell_output_nano: Some(NanoUsd::new(sku.base_sell_output_nano_per_1m)),
    })
}

#[allow(clippy::too_many_arguments)]
fn try_legacy_candidate(
    topo: &TopologyState,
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
    let Some(slot) = topo.slots.get(slot_id) else {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.to_string(),
            model: canonical_model.to_string(),
            action: "skip".into(),
            reason: "slot_not_found".into(),
            buy_input_nano_per_1m: None,
            buy_output_nano_per_1m: None,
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
            buy_output_nano_per_1m: None,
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
            buy_output_nano_per_1m: None,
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
            buy_output_nano_per_1m: None,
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
            buy_output_nano_per_1m: None,
        });
        return None;
    }

    let Some((model_spec, active_price)) =
        topo.catalog
            .resolve_model_price(slot.provider, canonical_model, now_ms)
    else {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.to_string(),
            model: canonical_model.to_string(),
            action: "skip".into(),
            reason: "model_or_price_unavailable".into(),
            buy_input_nano_per_1m: None,
            buy_output_nano_per_1m: None,
        });
        return None;
    };

    let buy_input = NanoUsd::new(active_price.base_input_nano_per_1m);
    let buy_output = NanoUsd::new(active_price.base_output_nano_per_1m);

    // INV-R2: In `auto` mode, NEVER pick a fallback whose input OR output buy price exceeds ceiling!
    if enforce_price_ceiling
        && (req
            .max_allowed_buy_price_nano
            .is_some_and(|in_ceil| buy_input > in_ceil)
            || req
                .max_allowed_buy_output_price_nano
                .is_some_and(|out_ceil| buy_output > out_ceil))
    {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.to_string(),
            model: canonical_model.to_string(),
            action: "skip".into(),
            reason: "exceeds_auto_price_ceiling".into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
        });
        return None;
    }

    let profile = topo.catalog.providers.get(&slot.provider);
    let (rpm_limit, tpm_limit, rpd_limit) = effective_slot_limits(slot, profile);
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

    if let Some(reason) = check_capacity_caps(
        rpm_used,
        tpm_used,
        rpd_used,
        rpm_limit,
        tpm_limit,
        rpd_limit,
        shift_pct,
        req.est_tokens,
        soonest_retry_ms,
    ) {
        trace.candidates.push(RouteCandidateTrace {
            tier,
            slot_id: slot_id.to_string(),
            model: canonical_model.to_string(),
            action: "skip".into(),
            reason: reason.into(),
            buy_input_nano_per_1m: Some(buy_input),
            buy_output_nano_per_1m: Some(buy_output),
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
        buy_output_nano_per_1m: Some(buy_output),
    });

    Some(CandidateSelection {
        slot: slot.clone(),
        provider: slot.provider,
        upstream_model: model_spec.upstream_id.clone(),
        served_model_alias: model_spec.canonical_id.clone(),
        served_sku_id: None,
        is_fallback,
        price_version_id: active_price.price_version_id.clone(),
        buy_input_nano: buy_input,
        buy_output_nano: buy_output,
        base_sell_input_nano: None,
        base_sell_output_nano: None,
    })
}

fn record_usage(
    state: &mut RuntimeState,
    slot_id: &str,
    sku_or_model: &str,
    now_ms: i64,
    est_tokens: u64,
    record_account_window: bool,
) {
    state
        .key_sku_windows
        .entry((slot_id.to_string(), sku_or_model.to_string()))
        .or_default()
        .record_request(now_ms, est_tokens);
    if record_account_window {
        state
            .slot_windows
            .entry(slot_id.to_string())
            .or_default()
            .record_request(now_ms, est_tokens);
    }
}

#[allow(clippy::too_many_arguments)]
fn check_capacity_caps(
    rpm_used: u64,
    tpm_used: u64,
    rpd_used: u64,
    rpm_limit: u64,
    tpm_limit: u64,
    rpd_limit: u64,
    shift_pct: u64,
    est_tokens: u64,
    soonest_retry_ms: &mut Option<i64>,
) -> Option<&'static str> {
    let rpm_cap = rpm_limit.saturating_mul(shift_pct) / 100;
    let tpm_cap = tpm_limit.saturating_mul(shift_pct) / 100;
    let rpd_cap = rpd_limit.saturating_mul(shift_pct) / 100;

    if rpm_cap > 0 && rpm_used.saturating_add(1) > rpm_cap {
        update_soonest(soonest_retry_ms, 5_000);
        return Some("proactive_rpm_threshold");
    }
    if tpm_cap > 0 && tpm_used.saturating_add(est_tokens) > tpm_cap {
        update_soonest(soonest_retry_ms, 5_000);
        return Some("proactive_tpm_threshold");
    }
    if rpd_cap > 0 && rpd_used.saturating_add(1) > rpd_cap {
        update_soonest(soonest_retry_ms, 60_000);
        return Some("proactive_rpd_threshold");
    }
    None
}

fn find_sku_by_id_or_name<'a>(
    skus: &'a BTreeMap<String, RouterSkuConfig>,
    requested: &str,
) -> Option<&'a RouterSkuConfig> {
    if let Some(exact) = skus.get(requested) {
        return Some(exact);
    }
    skus.values().find(|s| s.appearance_name == requested)
}

fn resolve_active_sku<'a>(
    skus: &'a BTreeMap<String, RouterSkuConfig>,
    initial: &'a RouterSkuConfig,
    now_ms: i64,
) -> Option<&'a RouterSkuConfig> {
    let mut current = initial;
    let mut visited = BTreeSet::new();
    visited.insert(current.sku_id.clone());

    for _ in 0..MAX_REPLACEMENT_HOPS {
        let should_cutover = match current.lifecycle_status {
            SkuLifecycleStatus::Active => false,
            SkuLifecycleStatus::Retired => true,
            SkuLifecycleStatus::Deprecated => current.retire_at_ms.is_some_and(|t| now_ms >= t),
        };
        if !should_cutover {
            return Some(current);
        }
        let next_id = current.replaced_by_sku_id.as_deref()?;
        if !visited.insert(next_id.to_string()) {
            return None;
        }
        current = skus.get(next_id)?;
    }
    Some(current)
}

fn pool_slot_ids(topo: &TopologyState, pool_id: Option<&str>) -> (Vec<String>, Vec<String>) {
    if let Some(pid) = pool_id
        && let Some(pool) = topo.pools.get(pid)
    {
        return (
            pool.primary_slot_ids.clone(),
            pool.secondary_slot_ids.clone(),
        );
    }
    if let Some(default_pool) = topo.pools.values().next() {
        return (
            default_pool.primary_slot_ids.clone(),
            default_pool.secondary_slot_ids.clone(),
        );
    }
    let all: Vec<String> = topo.slots.keys().cloned().collect();
    (all, Vec::new())
}

fn slot_load_if_defined<'a>(
    topo: &'a TopologyState,
    state: &mut RuntimeState,
    slot_id: &str,
    now_ms: i64,
) -> Option<(&'a UpstreamSlotConfig, u64)> {
    let slot = topo.slots.get(slot_id)?;
    let profile = topo.catalog.providers.get(&slot.provider);
    let (_, tpm_limit, _) = effective_slot_limits(slot, profile);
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

fn fallback_models_for(topo: &TopologyState, canonical_model: &str) -> Vec<String> {
    let mut out = Vec::new();
    for profile in topo.catalog.providers.values() {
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

fn effective_slot_limits(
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

/// Resolves per-`(upstream_key_id, sku_id)` limits: binding override -> key override -> Platform defaults.
fn effective_binding_limits(
    binding: &SkuKeyBindingConfig,
    slot: &UpstreamSlotConfig,
    profile: Option<&ProviderProfile>,
) -> (u64, u64, u64, u64) {
    let (slot_rpm, slot_tpm, slot_rpd) = effective_slot_limits(slot, profile);
    let rpm = binding.rpm_limit.unwrap_or(slot_rpm);
    let tpm = binding.tpm_limit.unwrap_or(slot_tpm);
    let rpd = binding.rpd_limit.unwrap_or(slot_rpd);
    let shift_pct = u64::from(
        binding
            .proactive_shift_pct
            .or(slot.proactive_shift_pct)
            .or_else(|| profile.map(|p| p.limits.proactive_shift_pct))
            .unwrap_or(90),
    );
    (rpm, tpm, rpd, shift_pct)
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
    use brainy_ipc::messages::SkuKeyBindingDto;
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
                access_mode: MappingMode::Pooled1ToMany,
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
                access_mode: MappingMode::Pooled1ToMany,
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
                access_mode: MappingMode::Pooled1ToMany,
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
                access_mode: MappingMode::Dedicated1To1,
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
            max_allowed_buy_output_price_nano: Some(NanoUsd::new(280_000_000)),
            excluded_slot_ids: Vec::new(),
            excluded_sku_ids: Vec::new(),
            key_tag_hash: "vk999".into(),
            caller_user: Some("alice".into()),
            caller_session_id: Some("s".repeat(300)),
            caller_prompt_cache_key: Some("cache-1".into()),
            est_tokens,
        }
    }

    #[tokio::test]
    async fn proactive_tpm_shift_and_capability_gated_injection() {
        let (_, engine) = load_test_engine(1_798_243_200_000);

        let d1 = engine
            .select_route(&base_route_req(FallbackMode::Auto, 8_500))
            .await
            .unwrap();
        assert_eq!(d1.slot_id, "tc-1");
        assert_eq!(d1.price_version_id.as_deref(), Some("pv-tc-ds-2026-12-25"));
        assert!(d1.injected_body_fields.user.is_some());
        assert!(d1.injected_body_fields.session_id.is_none());
        assert!(d1.injected_body_fields.prompt_cache_key.is_none());

        let d2 = engine
            .select_route(&base_route_req(FallbackMode::Auto, 2_000))
            .await
            .unwrap();
        assert_eq!(d2.slot_id, "tc-2");
    }

    #[tokio::test]
    async fn three_mode_fallback_price_ceiling_and_time_travel_recovery() {
        let (clock, engine) = load_test_engine(1_798_243_200_000);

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
                    est_tokens_reserved: 0,
                    actual_total_tokens: 0,
                })
                .unwrap();
        }

        assert!(
            engine
                .select_route(&base_route_req(FallbackMode::Strict, 100))
                .await
                .is_err()
        );

        let explain = engine
            .explain(&RouterExplainRequest {
                routing_pool_id: "pool-main".into(),
                requested_model: "deepseek-v3.2".into(),
                fallback_mode: FallbackMode::Auto,
                mapping_mode: None,
                pinned_slot_id: None,
                max_allowed_buy_price_nano: Some(NanoUsd::new(140_000_000)),
                max_allowed_buy_output_price_nano: Some(NanoUsd::new(280_000_000)),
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

        engine
            .report_outcome(&RouteOutcomeReport {
                slot_id: "ded-1".into(),
                model: "deepseek-v3.2".into(),
                http_status: 402,
                error_kind: Some("insufficient credits".into()),
                retry_after_sec: None,
                ttft_ms: None,
                total_ms: None,
                est_tokens_reserved: 0,
                actual_total_tokens: 0,
            })
            .unwrap();

        assert!(engine.select_route(&req).await.is_err());

        let sched = engine.sync_schedule_request();
        assert!(sched.entries.len() >= 4);
    }

    #[tokio::test]
    async fn per_key_sku_quotas_live_crud_single_count_and_output_ceiling() {
        let (_, engine) = load_test_engine(1_800_000_000_000);

        // 1. Live CRUD: upsert SKU 101 (Tencent, tight per-(tc-1, 101) limit 2 RPM / 5000 TPM),
        // SKU 104 (Tencent, same key tc-1 with separate 50 RPM / 100k TPM),
        // SKU 102 (OpenRouter fallback: CHEAPER input $0.08, MORE EXPENSIVE output $0.50 -> tests output ceiling!).
        engine
            .upsert_sku(RouterSkuDto {
                sku_id: "102".into(),
                internal_name: "or-deepseek-fallback".into(),
                appearance_name: "deepseek-flash_or".into(),
                access_mode: MappingMode::Pooled1ToMany,
                platform_id: ProviderKind::Openrouter,
                upstream_model_id: "deepseek/deepseek-chat-v3-0324".into(),
                provider_currency: "USD".into(),
                seller_currency: "USD".into(),
                manual_fx_rate_micros: 1_000_000,
                buy_input_nano_per_1m: NanoUsd::new(80_000_000), // cheaper input than 101!
                buy_output_nano_per_1m: NanoUsd::new(500_000_000), // pricier output than 101!
                base_sell_input_nano_per_1m: NanoUsd::new(120_000_000),
                base_sell_output_nano_per_1m: NanoUsd::new(600_000_000),
                cache_read_ratio_bps: 2_500,
                cache_write_ratio_bps: 10_000,
                reasoning_output_ratio_bps: 10_000,
                lifecycle_status: SkuLifecycleStatus::Active,
                replaced_by_sku_id: None,
                retire_at_ms: None,
                fallback_sku_ids: vec![],
                key_bindings: vec![SkuKeyBindingDto {
                    upstream_key_id: "or-1".into(),
                    rpm_limit: None, // autofills from key/platform defaults!
                    tpm_limit: None,
                    rpd_limit: None,
                    proactive_shift_pct: None,
                    priority: 1,
                    enabled: true,
                }],
            })
            .unwrap();

        engine
            .upsert_sku(RouterSkuDto {
                sku_id: "101".into(),
                internal_name: "tc-deepseek".into(),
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
                lifecycle_status: SkuLifecycleStatus::Active,
                replaced_by_sku_id: None,
                retire_at_ms: None,
                fallback_sku_ids: vec!["102".into()],
                key_bindings: vec![SkuKeyBindingDto {
                    upstream_key_id: "tc-1".into(),
                    rpm_limit: Some(2),
                    tpm_limit: Some(5_000),
                    rpd_limit: Some(100),
                    proactive_shift_pct: Some(100),
                    priority: 1,
                    enabled: true,
                }],
            })
            .unwrap();

        engine
            .upsert_sku(RouterSkuDto {
                sku_id: "104".into(),
                internal_name: "tc-qwen".into(),
                appearance_name: "qwen-plus_t".into(),
                access_mode: MappingMode::Pooled1ToMany,
                platform_id: ProviderKind::TencentTokenhub,
                upstream_model_id: "qwen-plus".into(),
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
                lifecycle_status: SkuLifecycleStatus::Active,
                replaced_by_sku_id: None,
                retire_at_ms: None,
                fallback_sku_ids: vec![],
                key_bindings: vec![SkuKeyBindingDto {
                    upstream_key_id: "tc-1".into(),
                    rpm_limit: Some(50),
                    tpm_limit: Some(100_000),
                    rpd_limit: Some(5_000),
                    proactive_shift_pct: Some(100),
                    priority: 1,
                    enabled: true,
                }],
            })
            .unwrap();

        // 2. Call SKU 101 once with est_tokens = 1_000, then reconcile actual = 1_500 -> NO double-count!
        let mut req_101 = base_route_req(FallbackMode::Auto, 1_000);
        req_101.requested_model = "101".into();
        req_101.max_allowed_buy_price_nano = Some(NanoUsd::new(100_000_000));
        req_101.max_allowed_buy_output_price_nano = Some(NanoUsd::new(200_000_000));

        let d1 = engine.select_route(&req_101).await.unwrap();
        assert_eq!(d1.slot_id, "tc-1");
        assert_eq!(d1.served_sku_id.as_deref(), Some("101"));

        engine
            .report_outcome(&RouteOutcomeReport {
                slot_id: "tc-1".into(),
                model: "101".into(),
                http_status: 200,
                error_kind: None,
                retry_after_sec: None,
                ttft_ms: Some(100),
                total_ms: Some(400),
                est_tokens_reserved: 1_000,
                actual_total_tokens: 1_500,
            })
            .unwrap();

        let cap = engine.sku_capacity().unwrap();
        let c101 = cap
            .entries
            .iter()
            .find(|e| e.upstream_key_id == "tc-1" && e.sku_id == "101")
            .unwrap();
        assert_eq!(c101.rpm_used, 1, "report_outcome MUST NOT double-count RPM");
        assert_eq!(
            c101.tpm_used, 1_500,
            "report_outcome MUST reconcile delta to exact 1500 tokens"
        );
        assert_eq!(c101.rpd_used, 1, "report_outcome MUST NOT double-count RPD");

        // Second request uses remaining 1 RPM (now 2/2 RPM on (tc-1, 101)).
        let d2 = engine.select_route(&req_101).await.unwrap();
        assert_eq!(d2.slot_id, "tc-1");

        // 3. Third request on SKU 101 under AUTO mode: (tc-1, 101) is at 2/2 RPM, and fallback SKU 102
        // has CHEAPER input ($0.08 <= $0.10) but PRICIER output ($0.50 > $0.20) -> MUST be blocked (INV-R2)!
        assert!(engine.select_route(&req_101).await.is_err());

        // 4. Same key tc-1 on DIFFERENT SKU 104 MUST still succeed (independent per-(key, sku) quota)!
        let mut req_104 = base_route_req(FallbackMode::Strict, 1_000);
        req_104.requested_model = "104".into();
        let d104 = engine.select_route(&req_104).await.unwrap();
        assert_eq!(d104.slot_id, "tc-1");
        assert_eq!(d104.served_sku_id.as_deref(), Some("104"));

        // 5. SKU 101 under NO_FAIL mode -> routes to fallback SKU 102 and returns its base_sell rates!
        req_101.fallback_mode = FallbackMode::NoFail;
        let d_fb = engine.select_route(&req_101).await.unwrap();
        assert_eq!(d_fb.slot_id, "or-1");
        assert!(d_fb.is_fallback);
        assert_eq!(d_fb.served_sku_id.as_deref(), Some("102"));
        assert_eq!(
            d_fb.route_base_sell_input_nano_per_1m,
            Some(NanoUsd::new(120_000_000))
        );
        assert_eq!(
            d_fb.route_base_sell_output_nano_per_1m,
            Some(NanoUsd::new(600_000_000))
        );
    }
}
