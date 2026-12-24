// AI Context & Invariants
// Role: Canonical typed IPC request/response payload contracts across ledger, router, secrets, and outbox.
// Pre: All structs use brainy-types primitives (NanoUsd, RequestId, enums) with no floating-point money fields.
// Post: Stable v1 JSON serialization shared between independent modules over AF_UNIX sockets.
// Invariants: INV-I1 (additive unknown-field tolerance via #[serde(default)]), DEC-008 (two-sided metering fields).

use std::collections::BTreeMap;

use brainy_types::{EndpointKind, FallbackMode, MappingMode, NanoUsd, ProviderKind, RequestId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// --- ledger-rt.sock ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightRequest {
    pub key_prefix: String,
    pub key_hash_hex: String,
    pub requested_model: String,
    pub endpoint_kind: EndpointKind,
    pub client_ip: String,
    pub est_input_tokens: u64,
    pub request_id: RequestId,
    pub gateway_instance_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AncestorPriceHop {
    pub account_id: String,
    pub buy_input_nano_per_1m: NanoUsd,
    pub buy_output_nano_per_1m: NanoUsd,
    pub sell_input_nano_per_1m: NanoUsd,
    pub sell_output_nano_per_1m: NanoUsd,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightPermit {
    pub allowed: bool,
    #[serde(default)]
    pub http_status: u16,
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub retry_after_sec: Option<u64>,
    #[serde(default)]
    pub virtual_key_id: Option<String>,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub ancestor_chain: Vec<AncestorPriceHop>,
    #[serde(default)]
    pub mapping_mode: Option<MappingMode>,
    #[serde(default)]
    pub pinned_slot_id: Option<String>,
    #[serde(default)]
    pub routing_pool_id: Option<String>,
    #[serde(default)]
    pub fallback_mode: FallbackMode,
    #[serde(default)]
    pub primary_sell_price_ceiling_nano: NanoUsd,
    #[serde(default)]
    pub max_tokens_cap: Option<u64>,
    #[serde(default)]
    pub reserved_nano: NanoUsd,
    #[serde(default)]
    pub reservation_ttl_sec: u64,
    #[serde(default)]
    pub concurrency_lease_id: Option<String>,
    #[serde(default)]
    pub key_tag_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettleRequest {
    pub request_id: RequestId,
    pub concurrency_lease_id: String,
    pub upstream_slot_id: String,
    pub provider_kind: ProviderKind,
    #[serde(default)]
    pub upstream_generation_id: Option<String>,
    pub requested_model: String,
    pub served_model: String,
    #[serde(default)]
    pub is_fallback: bool,
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default)]
    pub cached_read_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    #[serde(default)]
    pub reasoning_tokens: u64,
    pub upstream_cost_nano: NanoUsd,
    pub route_buy_input_nano_per_1m: NanoUsd,
    pub route_buy_output_nano_per_1m: NanoUsd,
    #[serde(default)]
    pub ttft_ms: Option<u64>,
    #[serde(default)]
    pub total_ms: Option<u64>,
    #[serde(default)]
    pub disconnected_early: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HopCharge {
    pub account_id: String,
    pub buy_nano: NanoUsd,
    pub sell_nano: NanoUsd,
    pub margin_nano: NanoUsd,
    pub new_balance_nano: NanoUsd,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettleReceipt {
    pub settled: bool,
    #[serde(default)]
    pub per_hop_charges: Vec<HopCharge>,
    #[serde(default)]
    pub outbox_event_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefundRequest {
    pub request_id: RequestId,
    pub concurrency_lease_id: String,
    pub reason: String,
}

// --- ledger-ctrl.sock extensibility (DEC-033) ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamEntriesRequest {
    pub after_seq: i64,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreditExternalRequest {
    pub request_id: RequestId,
    pub account_id: String,
    pub amount_nano: NanoUsd,
    pub source: String,
    #[serde(default)]
    pub meta: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxPullRequest {
    pub consumer_name: String,
    #[serde(default)]
    pub topic: Option<String>,
    pub after_seq: i64,
    pub limit: u32,
}

// --- router-rt.sock ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteRequest {
    pub request_id: RequestId,
    pub mapping_mode: MappingMode,
    #[serde(default)]
    pub pinned_slot_id: Option<String>,
    #[serde(default)]
    pub routing_pool_id: Option<String>,
    pub requested_model: String,
    pub fallback_mode: FallbackMode,
    #[serde(default)]
    pub max_allowed_buy_price_nano: Option<NanoUsd>,
    #[serde(default)]
    pub excluded_slot_ids: Vec<String>,
    pub key_tag_hash: String,
    #[serde(default)]
    pub caller_user: Option<String>,
    #[serde(default)]
    pub caller_session_id: Option<String>,
    #[serde(default)]
    pub caller_prompt_cache_key: Option<String>,
    pub est_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct InjectedBodyFields {
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub prompt_cache_key: Option<String>,
    #[serde(default)]
    pub include_usage: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteDecision {
    pub slot_id: String,
    pub provider_kind: ProviderKind,
    pub target_url: String,
    pub auth_header: String,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
    pub resolved_upstream_model: String,
    pub served_model_alias: String,
    #[serde(default)]
    pub is_fallback: bool,
    pub route_buy_input_nano_per_1m: NanoUsd,
    pub route_buy_output_nano_per_1m: NanoUsd,
    #[serde(default)]
    pub injected_body_fields: InjectedBodyFields,
    pub timeout_ttft_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteOutcomeReport {
    pub slot_id: String,
    pub model: String,
    pub http_status: u16,
    #[serde(default)]
    pub error_kind: Option<String>,
    #[serde(default)]
    pub retry_after_sec: Option<u64>,
    #[serde(default)]
    pub ttft_ms: Option<u64>,
    #[serde(default)]
    pub total_ms: Option<u64>,
    #[serde(default)]
    pub actual_total_tokens: u64,
}

// --- secrets-rt.sock ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretGetRequest {
    pub scope: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretGetResponse {
    pub value: String,
    pub version: u64,
}
