// AI Context & Invariants
// Role: Two-layer declarative provider TOML loader, effective-dated price resolver, and ledger schedule exporter (DEC-034, DEC-035).
// Pre: Provider TOML files live under config/providers/*.toml with non-negative NanoUsd prices and UTC epoch ms effective_from_ms.
// Post: Produces validated ProviderCatalog with deterministic catalog_version and SyncSupplyScheduleRequest for brainy-ledger.
// Invariants: Zero plaintext API keys in config (secret_ref only); non-negative prices; exact effective_from_ms <= now_ms lookup.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use brainy_ipc::messages::{
    PlatformCapabilitiesDto, PlatformConfigDto, PlatformErrorRulesDto, PlatformLimitsDto,
    RouterSkuDto, SkuKeyBindingDto, SupplyPriceEntry, SyncSupplyScheduleRequest,
    UpstreamKeyConfigDto,
};
use brainy_types::{MappingMode, NanoUsd, ProviderKind, SkuLifecycleStatus};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("io error reading provider config: {0}")]
    Io(#[from] std::io::Error),
    #[error("toml parse error: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("toml serialize error: {0}")]
    TomlSer(#[from] toml::ser::Error),
    #[error("invalid provider config: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderProfile {
    pub provider: ProviderKind,
    pub base_url: String,
    #[serde(default = "default_ttft_ms")]
    pub timeout_ttft_ms: u64,
    #[serde(default)]
    pub keepalive_comment: Option<String>,
    #[serde(default)]
    pub scrub_terms: Vec<String>,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
    #[serde(default)]
    pub capabilities: ProviderCapabilities,
    #[serde(default)]
    pub limits: ProviderLimits,
    #[serde(default)]
    pub error_rules: ErrorRules,
    #[serde(default)]
    pub models: Vec<ModelSpec>,
}

impl ProviderProfile {
    #[must_use]
    pub fn to_dto(&self) -> PlatformConfigDto {
        PlatformConfigDto {
            provider: self.provider,
            base_url: self.base_url.clone(),
            timeout_ttft_ms: self.timeout_ttft_ms,
            keepalive_comment: self.keepalive_comment.clone(),
            scrub_terms: self.scrub_terms.clone(),
            extra_headers: self.extra_headers.clone(),
            capabilities: PlatformCapabilitiesDto {
                user: self.capabilities.user,
                session_id: self.capabilities.session_id,
                prompt_cache_key: self.capabilities.prompt_cache_key,
                include_usage: self.capabilities.include_usage,
                max_session_id_len: self.capabilities.max_session_id_len,
            },
            limits: PlatformLimitsDto {
                default_rpm: self.limits.default_rpm,
                default_tpm: self.limits.default_tpm,
                default_rpd: self.limits.default_rpd,
                proactive_shift_pct: self.limits.proactive_shift_pct,
                enforce_account_cap: self.limits.enforce_account_cap,
            },
            error_rules: PlatformErrorRulesDto {
                slot_fatal_statuses: self.error_rules.slot_fatal_statuses.clone(),
                cooldown_statuses: self.error_rules.cooldown_statuses.clone(),
                default_cooldown_sec: self.error_rules.default_cooldown_sec,
                fatal_body_markers: self.error_rules.fatal_body_markers.clone(),
            },
        }
    }

    pub fn from_dto(
        dto: PlatformConfigDto,
        existing_models: Vec<ModelSpec>,
    ) -> Result<Self, ConfigError> {
        let profile = Self {
            provider: dto.provider,
            base_url: dto.base_url,
            timeout_ttft_ms: dto.timeout_ttft_ms,
            keepalive_comment: dto.keepalive_comment,
            scrub_terms: dto.scrub_terms,
            extra_headers: dto.extra_headers,
            capabilities: ProviderCapabilities {
                user: dto.capabilities.user,
                session_id: dto.capabilities.session_id,
                prompt_cache_key: dto.capabilities.prompt_cache_key,
                include_usage: dto.capabilities.include_usage,
                max_session_id_len: dto.capabilities.max_session_id_len,
            },
            limits: ProviderLimits {
                default_rpm: dto.limits.default_rpm,
                default_tpm: dto.limits.default_tpm,
                default_rpd: dto.limits.default_rpd,
                proactive_shift_pct: dto.limits.proactive_shift_pct,
                enforce_account_cap: dto.limits.enforce_account_cap,
            },
            error_rules: ErrorRules {
                slot_fatal_statuses: dto.error_rules.slot_fatal_statuses,
                cooldown_statuses: dto.error_rules.cooldown_statuses,
                default_cooldown_sec: dto.error_rules.default_cooldown_sec,
                fatal_body_markers: dto.error_rules.fatal_body_markers,
            },
            models: existing_models,
        };
        validate_profile(&profile)?;
        Ok(profile)
    }
}

const fn default_ttft_ms() -> u64 {
    20_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderCapabilities {
    #[serde(default = "default_true")]
    pub user: bool,
    #[serde(default)]
    pub session_id: bool,
    #[serde(default)]
    pub prompt_cache_key: bool,
    #[serde(default = "default_true")]
    pub include_usage: bool,
    #[serde(default = "default_max_session_id_len")]
    pub max_session_id_len: usize,
}

impl Default for ProviderCapabilities {
    fn default() -> Self {
        Self {
            user: true,
            session_id: false,
            prompt_cache_key: false,
            include_usage: true,
            max_session_id_len: 256,
        }
    }
}

const fn default_true() -> bool {
    true
}

const fn default_max_session_id_len() -> usize {
    256
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderLimits {
    #[serde(default = "default_rpm")]
    pub default_rpm: u64,
    #[serde(default = "default_tpm")]
    pub default_tpm: u64,
    #[serde(default = "default_rpd")]
    pub default_rpd: u64,
    #[serde(default = "default_proactive_pct")]
    pub proactive_shift_pct: u8,
    #[serde(default)]
    pub enforce_account_cap: bool,
}

impl Default for ProviderLimits {
    fn default() -> Self {
        Self {
            default_rpm: 300,
            default_tpm: 2_000_000,
            default_rpd: 50_000,
            proactive_shift_pct: 90,
            enforce_account_cap: false,
        }
    }
}

const fn default_rpm() -> u64 {
    300
}

const fn default_tpm() -> u64 {
    2_000_000
}

const fn default_rpd() -> u64 {
    50_000
}

const fn default_proactive_pct() -> u8 {
    90
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorRules {
    #[serde(default = "default_slot_fatal")]
    pub slot_fatal_statuses: Vec<u16>,
    #[serde(default = "default_cooldown_statuses")]
    pub cooldown_statuses: Vec<u16>,
    #[serde(default = "default_cooldown_sec")]
    pub default_cooldown_sec: u64,
    #[serde(default)]
    pub fatal_body_markers: Vec<String>,
}

impl Default for ErrorRules {
    fn default() -> Self {
        Self {
            slot_fatal_statuses: default_slot_fatal(),
            cooldown_statuses: default_cooldown_statuses(),
            default_cooldown_sec: default_cooldown_sec(),
            fatal_body_markers: Vec::new(),
        }
    }
}

fn default_slot_fatal() -> Vec<u16> {
    vec![401, 402, 403]
}

fn default_cooldown_statuses() -> Vec<u16> {
    vec![429, 500, 502, 503, 504]
}

const fn default_cooldown_sec() -> u64 {
    30
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelSpec {
    pub canonical_id: String,
    pub display_name: String,
    pub upstream_id: String,
    #[serde(default)]
    pub is_primary_route: bool,
    #[serde(default)]
    pub fallback_models: Vec<String>,
    #[serde(default)]
    pub prices: Vec<EffectivePriceSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectivePriceSpec {
    pub price_version_id: String,
    #[serde(default = "default_usd")]
    pub provider_currency: String,
    #[serde(default = "default_usd")]
    pub seller_currency: String,
    #[serde(default = "default_fx")]
    pub manual_fx_rate_micros: i64,
    pub base_input_nano_per_1m: i64,
    pub base_output_nano_per_1m: i64,
    #[serde(default = "default_ratio_full")]
    pub cache_read_ratio_bps: u32,
    #[serde(default = "default_ratio_full")]
    pub cache_write_ratio_bps: u32,
    #[serde(default = "default_ratio_full")]
    pub reasoning_output_ratio_bps: u32,
    pub effective_from_ms: i64,
    #[serde(default)]
    pub effective_until_ms: Option<i64>,
}

fn default_usd() -> String {
    "USD".to_string()
}

const fn default_fx() -> i64 {
    1_000_000
}

const fn default_ratio_full() -> u32 {
    10_000
}

const fn default_pooled_mode() -> MappingMode {
    MappingMode::Pooled1ToMany
}

/// Runtime Upstream API Key ("slot") configuration: holds `secret_ref` only (NEVER raw upstream API key!).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamSlotConfig {
    pub slot_id: String,
    pub provider: ProviderKind,
    /// Name under scope `"upstream"` in `brainy-secrets` (e.g., `"openrouter_main"`).
    pub secret_ref: String,
    #[serde(default = "default_pooled_mode")]
    pub access_mode: MappingMode,
    #[serde(default)]
    pub base_url_override: Option<String>,
    #[serde(default)]
    pub rpm_limit: Option<u64>,
    #[serde(default)]
    pub tpm_limit: Option<u64>,
    #[serde(default)]
    pub rpd_limit: Option<u64>,
    #[serde(default)]
    pub proactive_shift_pct: Option<u8>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub priority: u16,
}

impl UpstreamSlotConfig {
    #[must_use]
    pub fn to_dto(&self) -> UpstreamKeyConfigDto {
        UpstreamKeyConfigDto {
            upstream_key_id: self.slot_id.clone(),
            platform_id: self.provider,
            secret_ref: self.secret_ref.clone(),
            access_mode: self.access_mode,
            base_url_override: self.base_url_override.clone(),
            rpm_limit: self.rpm_limit,
            tpm_limit: self.tpm_limit,
            rpd_limit: self.rpd_limit,
            proactive_shift_pct: self.proactive_shift_pct,
            enabled: self.enabled,
            priority: self.priority,
        }
    }

    pub fn from_dto(dto: UpstreamKeyConfigDto) -> Result<Self, ConfigError> {
        if dto.upstream_key_id.trim().is_empty() || dto.secret_ref.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "upstream_key_id and secret_ref must be non-empty".into(),
            ));
        }
        if let Some(pct) = dto.proactive_shift_pct
            && (pct == 0 || pct > 100)
        {
            return Err(ConfigError::Invalid(
                "proactive_shift_pct must be in 1..=100".into(),
            ));
        }
        Ok(Self {
            slot_id: dto.upstream_key_id,
            provider: dto.platform_id,
            secret_ref: dto.secret_ref,
            access_mode: dto.access_mode,
            base_url_override: dto.base_url_override,
            rpm_limit: dto.rpm_limit,
            tpm_limit: dto.tpm_limit,
            rpd_limit: dto.rpd_limit,
            proactive_shift_pct: dto.proactive_shift_pct,
            enabled: dto.enabled,
            priority: dto.priority,
        })
    }
}

/// Per-`(upstream_key_id, sku_id)` binding & limit overrides (autofilled from Platform defaults when None).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkuKeyBindingConfig {
    pub upstream_key_id: String,
    #[serde(default)]
    pub rpm_limit: Option<u64>,
    #[serde(default)]
    pub tpm_limit: Option<u64>,
    #[serde(default)]
    pub rpd_limit: Option<u64>,
    #[serde(default)]
    pub proactive_shift_pct: Option<u8>,
    #[serde(default)]
    pub priority: u16,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// First-class router SKU definition (`DEC-035`, `DEC-036`, `DEC-039`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouterSkuConfig {
    pub sku_id: String,
    pub internal_name: String,
    pub appearance_name: String,
    #[serde(default = "default_pooled_mode")]
    pub access_mode: MappingMode,
    pub platform_id: ProviderKind,
    pub upstream_model_id: String,
    #[serde(default = "default_usd")]
    pub provider_currency: String,
    #[serde(default = "default_usd")]
    pub seller_currency: String,
    #[serde(default = "default_fx")]
    pub manual_fx_rate_micros: i64,
    pub buy_input_nano_per_1m: i64,
    pub buy_output_nano_per_1m: i64,
    pub base_sell_input_nano_per_1m: i64,
    pub base_sell_output_nano_per_1m: i64,
    #[serde(default = "default_cache_read_bps")]
    pub cache_read_ratio_bps: u32,
    #[serde(default = "default_cache_write_bps")]
    pub cache_write_ratio_bps: u32,
    #[serde(default = "default_ratio_full")]
    pub reasoning_output_ratio_bps: u32,
    #[serde(default)]
    pub lifecycle_status: SkuLifecycleStatus,
    #[serde(default)]
    pub replaced_by_sku_id: Option<String>,
    #[serde(default)]
    pub retire_at_ms: Option<i64>,
    #[serde(default)]
    pub fallback_sku_ids: Vec<String>,
    #[serde(default)]
    pub key_bindings: Vec<SkuKeyBindingConfig>,
}

const fn default_cache_read_bps() -> u32 {
    1_000
}

const fn default_cache_write_bps() -> u32 {
    12_500
}

impl RouterSkuConfig {
    #[must_use]
    pub fn to_dto(&self) -> RouterSkuDto {
        RouterSkuDto {
            sku_id: self.sku_id.clone(),
            internal_name: self.internal_name.clone(),
            appearance_name: self.appearance_name.clone(),
            access_mode: self.access_mode,
            platform_id: self.platform_id,
            upstream_model_id: self.upstream_model_id.clone(),
            provider_currency: self.provider_currency.clone(),
            seller_currency: self.seller_currency.clone(),
            manual_fx_rate_micros: self.manual_fx_rate_micros,
            buy_input_nano_per_1m: NanoUsd::new(self.buy_input_nano_per_1m),
            buy_output_nano_per_1m: NanoUsd::new(self.buy_output_nano_per_1m),
            base_sell_input_nano_per_1m: NanoUsd::new(self.base_sell_input_nano_per_1m),
            base_sell_output_nano_per_1m: NanoUsd::new(self.base_sell_output_nano_per_1m),
            cache_read_ratio_bps: self.cache_read_ratio_bps,
            cache_write_ratio_bps: self.cache_write_ratio_bps,
            reasoning_output_ratio_bps: self.reasoning_output_ratio_bps,
            lifecycle_status: self.lifecycle_status,
            replaced_by_sku_id: self.replaced_by_sku_id.clone(),
            retire_at_ms: self.retire_at_ms,
            fallback_sku_ids: self.fallback_sku_ids.clone(),
            key_bindings: self
                .key_bindings
                .iter()
                .map(|b| SkuKeyBindingDto {
                    upstream_key_id: b.upstream_key_id.clone(),
                    rpm_limit: b.rpm_limit,
                    tpm_limit: b.tpm_limit,
                    rpd_limit: b.rpd_limit,
                    proactive_shift_pct: b.proactive_shift_pct,
                    priority: b.priority,
                    enabled: b.enabled,
                })
                .collect(),
        }
    }

    pub fn from_dto(dto: RouterSkuDto) -> Result<Self, ConfigError> {
        let cfg = Self {
            sku_id: dto.sku_id,
            internal_name: dto.internal_name,
            appearance_name: dto.appearance_name,
            access_mode: dto.access_mode,
            platform_id: dto.platform_id,
            upstream_model_id: dto.upstream_model_id,
            provider_currency: dto.provider_currency,
            seller_currency: dto.seller_currency,
            manual_fx_rate_micros: dto.manual_fx_rate_micros,
            buy_input_nano_per_1m: dto.buy_input_nano_per_1m.raw(),
            buy_output_nano_per_1m: dto.buy_output_nano_per_1m.raw(),
            base_sell_input_nano_per_1m: dto.base_sell_input_nano_per_1m.raw(),
            base_sell_output_nano_per_1m: dto.base_sell_output_nano_per_1m.raw(),
            cache_read_ratio_bps: dto.cache_read_ratio_bps,
            cache_write_ratio_bps: dto.cache_write_ratio_bps,
            reasoning_output_ratio_bps: dto.reasoning_output_ratio_bps,
            lifecycle_status: dto.lifecycle_status,
            replaced_by_sku_id: dto.replaced_by_sku_id,
            retire_at_ms: dto.retire_at_ms,
            fallback_sku_ids: dto.fallback_sku_ids,
            key_bindings: dto
                .key_bindings
                .into_iter()
                .map(|b| SkuKeyBindingConfig {
                    upstream_key_id: b.upstream_key_id,
                    rpm_limit: b.rpm_limit,
                    tpm_limit: b.tpm_limit,
                    rpd_limit: b.rpd_limit,
                    proactive_shift_pct: b.proactive_shift_pct,
                    priority: b.priority,
                    enabled: b.enabled,
                })
                .collect(),
        };
        validate_sku(&cfg)?;
        Ok(cfg)
    }
}

pub fn validate_sku(sku: &RouterSkuConfig) -> Result<(), ConfigError> {
    if sku.sku_id.trim().is_empty()
        || sku.internal_name.trim().is_empty()
        || sku.appearance_name.trim().is_empty()
        || sku.upstream_model_id.trim().is_empty()
    {
        return Err(ConfigError::Invalid(
            "sku_id, internal_name, appearance_name, and upstream_model_id must be non-empty"
                .into(),
        ));
    }
    if sku.buy_input_nano_per_1m < 0 || sku.buy_output_nano_per_1m < 0 {
        return Err(ConfigError::Invalid("SKU buy prices must be >= 0".into()));
    }
    if sku.base_sell_input_nano_per_1m < sku.buy_input_nano_per_1m
        || sku.base_sell_output_nano_per_1m < sku.buy_output_nano_per_1m
    {
        return Err(ConfigError::Invalid(
            "SKU base_sell prices must be >= buy prices".into(),
        ));
    }
    if sku.manual_fx_rate_micros <= 0 {
        return Err(ConfigError::Invalid(
            "manual_fx_rate_micros must be > 0".into(),
        ));
    }
    if sku.replaced_by_sku_id.as_deref() == Some(sku.sku_id.as_str()) {
        return Err(ConfigError::Invalid("SKU cannot replace itself".into()));
    }
    for b in &sku.key_bindings {
        if b.upstream_key_id.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "key_binding upstream_key_id must be non-empty".into(),
            ));
        }
        if let Some(pct) = b.proactive_shift_pct
            && (pct == 0 || pct > 100)
        {
            return Err(ConfigError::Invalid(
                "binding proactive_shift_pct must be in 1..=100".into(),
            ));
        }
    }
    Ok(())
}

/// Atomically persists non-secret router topology (`temp + fsync + rename`, `INV-R3`).
pub fn save_topology_atomic(path: &Path, cfg: &RuntimeTopologyConfig) -> Result<(), ConfigError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let serialized = toml::to_string_pretty(cfg)?;
    let tmp_path = path.with_extension("toml.tmp");
    {
        use std::io::Write;
        let mut f = fs::File::create(&tmp_path)?;
        f.write_all(serialized.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp_path, path)?;
    Ok(())
}

/// Routing pool mapping a pool ID to ordered primary & cross-platform slot lists.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingPoolConfig {
    pub pool_id: String,
    #[serde(default)]
    pub primary_slot_ids: Vec<String>,
    #[serde(default)]
    pub secondary_slot_ids: Vec<String>,
}

/// Layer-2 operator override & persisted live-CRUD TOML (zero secrets — `secret_ref` only).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RuntimeTopologyConfig {
    #[serde(default = "default_catalog_version")]
    pub catalog_version: u64,
    #[serde(default)]
    pub provider_overrides: Vec<ProviderProfile>,
    #[serde(default)]
    pub slots: Vec<UpstreamSlotConfig>,
    #[serde(default)]
    pub pools: Vec<RoutingPoolConfig>,
    #[serde(default)]
    pub skus: Vec<RouterSkuConfig>,
}

const fn default_catalog_version() -> u64 {
    1
}

#[derive(Debug, Clone)]
pub struct ProviderCatalog {
    pub catalog_version: u64,
    pub providers: BTreeMap<ProviderKind, ProviderProfile>,
}

impl ProviderCatalog {
    /// Loads all `*.toml` provider profiles from `providers_dir` and applies optional Layer-2 overrides.
    pub fn load_from_dir(
        providers_dir: &Path,
        overrides: Option<&RuntimeTopologyConfig>,
    ) -> Result<Self, ConfigError> {
        let mut paths = Vec::new();
        for entry in fs::read_dir(providers_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("toml") {
                paths.push(path);
            }
        }
        paths.sort();

        let mut providers = BTreeMap::new();
        for path in paths {
            let raw = fs::read_to_string(&path)?;
            let profile: ProviderProfile = toml::from_str(&raw)?;
            validate_profile(&profile)?;
            providers.insert(profile.provider, profile);
        }

        let mut catalog_version = 1_u64;
        if let Some(ov) = overrides {
            catalog_version = ov.catalog_version.max(1);
            for ov_profile in &ov.provider_overrides {
                validate_profile(ov_profile)?;
                providers.insert(ov_profile.provider, ov_profile.clone());
            }
        }

        if providers.is_empty() {
            return Err(ConfigError::Invalid(
                "no provider profiles loaded from config directory".into(),
            ));
        }

        Ok(Self {
            catalog_version,
            providers,
        })
    }

    #[must_use]
    pub fn from_profiles(catalog_version: u64, profiles: Vec<ProviderProfile>) -> Self {
        let mut providers = BTreeMap::new();
        for p in profiles {
            providers.insert(p.provider, p);
        }
        Self {
            catalog_version: catalog_version.max(1),
            providers,
        }
    }

    /// Resolves the active effective-dated price for `(provider, canonical_model)` at `now_ms`.
    #[must_use]
    pub fn resolve_model_price(
        &self,
        provider: ProviderKind,
        canonical_model: &str,
        now_ms: i64,
    ) -> Option<(&ModelSpec, &EffectivePriceSpec)> {
        let profile = self.providers.get(&provider)?;
        let model = profile
            .models
            .iter()
            .find(|m| m.canonical_id == canonical_model)?;
        let active = model
            .prices
            .iter()
            .filter(|p| {
                p.effective_from_ms <= now_ms
                    && p.effective_until_ms.is_none_or(|until| now_ms < until)
            })
            .max_by_key(|p| p.effective_from_ms)?;
        Some((model, active))
    }

    /// Exports all effective-dated supply price rows for one-way sync to `brainy-ledger` (`DEC-035`).
    #[must_use]
    pub fn build_supply_schedule(&self) -> SyncSupplyScheduleRequest {
        let mut entries = Vec::new();
        for profile in self.providers.values() {
            for model in &profile.models {
                for price in &model.prices {
                    entries.push(SupplyPriceEntry {
                        price_version_id: price.price_version_id.clone(),
                        model_id: model.canonical_id.clone(),
                        display_name: model.display_name.clone(),
                        provider_kind: profile.provider,
                        is_primary_route: model.is_primary_route,
                        provider_currency: price.provider_currency.clone(),
                        seller_currency: price.seller_currency.clone(),
                        manual_fx_rate_micros: price.manual_fx_rate_micros,
                        base_input_nano_per_1m: NanoUsd::new(price.base_input_nano_per_1m),
                        base_output_nano_per_1m: NanoUsd::new(price.base_output_nano_per_1m),
                        cache_read_ratio_bps: price.cache_read_ratio_bps,
                        cache_write_ratio_bps: price.cache_write_ratio_bps,
                        reasoning_output_ratio_bps: price.reasoning_output_ratio_bps,
                        effective_from_ms: price.effective_from_ms,
                        effective_until_ms: price.effective_until_ms,
                    });
                }
            }
        }
        SyncSupplyScheduleRequest {
            catalog_version: self.catalog_version,
            entries,
        }
    }

    #[must_use]
    pub fn list_canonical_models(&self) -> Vec<String> {
        let mut set = std::collections::BTreeSet::new();
        for profile in self.providers.values() {
            for model in &profile.models {
                set.insert(model.canonical_id.clone());
            }
        }
        set.into_iter().collect()
    }
}

fn validate_profile(profile: &ProviderProfile) -> Result<(), ConfigError> {
    if profile.base_url.trim().is_empty() {
        return Err(ConfigError::Invalid("provider base_url is empty".into()));
    }
    if profile.limits.proactive_shift_pct == 0 || profile.limits.proactive_shift_pct > 100 {
        return Err(ConfigError::Invalid(
            "proactive_shift_pct must be in 1..=100".into(),
        ));
    }
    for model in &profile.models {
        if model.canonical_id.trim().is_empty() || model.upstream_id.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "model canonical_id and upstream_id must be non-empty".into(),
            ));
        }
        if model.prices.is_empty() {
            return Err(ConfigError::Invalid(format!(
                "model '{}' has no effective-dated price schedules",
                model.canonical_id
            )));
        }
        for p in &model.prices {
            if p.base_input_nano_per_1m < 0 || p.base_output_nano_per_1m < 0 {
                return Err(ConfigError::Invalid(format!(
                    "negative base price in price_version_id '{}'",
                    p.price_version_id
                )));
            }
            if p.manual_fx_rate_micros <= 0 {
                return Err(ConfigError::Invalid(format!(
                    "manual_fx_rate_micros must be > 0 in '{}'",
                    p.price_version_id
                )));
            }
        }
    }
    Ok(())
}
