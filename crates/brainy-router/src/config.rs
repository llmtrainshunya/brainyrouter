// AI Context & Invariants
// Role: Two-layer declarative provider TOML loader, effective-dated price resolver, and ledger schedule exporter (DEC-034, DEC-035).
// Pre: Provider TOML files live under config/providers/*.toml with non-negative NanoUsd prices and UTC epoch ms effective_from_ms.
// Post: Produces validated ProviderCatalog with deterministic catalog_version and SyncSupplyScheduleRequest for brainy-ledger.
// Invariants: Zero plaintext API keys in config (secret_ref only); non-negative prices; exact effective_from_ms <= now_ms lookup.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use brainy_ipc::messages::{SupplyPriceEntry, SyncSupplyScheduleRequest};
use brainy_types::{NanoUsd, ProviderKind};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("io error reading provider config: {0}")]
    Io(#[from] std::io::Error),
    #[error("toml parse error: {0}")]
    Toml(#[from] toml::de::Error),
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
}

impl Default for ProviderLimits {
    fn default() -> Self {
        Self {
            default_rpm: 300,
            default_tpm: 2_000_000,
            default_rpd: 50_000,
            proactive_shift_pct: 90,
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

/// Runtime slot configuration: holds `secret_ref` only (NEVER raw upstream API key!).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamSlotConfig {
    pub slot_id: String,
    pub provider: ProviderKind,
    /// Name under scope `"upstream"` in `brainy-secrets` (e.g., `"openrouter_main"`).
    pub secret_ref: String,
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

/// Routing pool mapping a pool ID to ordered primary & cross-platform slot lists.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingPoolConfig {
    pub pool_id: String,
    #[serde(default)]
    pub primary_slot_ids: Vec<String>,
    #[serde(default)]
    pub secondary_slot_ids: Vec<String>,
}

/// Layer-2 operator override TOML (optional).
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
