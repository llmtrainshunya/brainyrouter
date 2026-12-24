// AI Context & Invariants
// Role: Canonical typed IPC request/response payload contracts across ledger, router, secrets, meter, notify, and outbox.
// Pre: All structs use brainy-types primitives (NanoUsd, RequestId, enums) with no floating-point money fields.
// Post: Stable v1 JSON serialization shared between independent modules over AF_UNIX sockets.
// Invariants: INV-I1 (additive unknown-field tolerance via #[serde(default)]), DEC-008 (two-sided metering), DEC-035 (temporal pricing).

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
    #[serde(default)]
    pub input_markup_bps: u32,
    #[serde(default)]
    pub output_markup_bps: u32,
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
    pub primary_buy_price_ceiling_nano: NanoUsd,
    #[serde(default)]
    pub primary_sell_price_ceiling_nano: NanoUsd,
    #[serde(default)]
    pub price_version_id: Option<String>,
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
    #[serde(default)]
    pub price_version_id: Option<String>,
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
    pub outbox_event_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefundRequest {
    pub request_id: RequestId,
    pub concurrency_lease_id: String,
    pub reason: String,
}

// --- ledger-ctrl.sock extensibility & temporal pricing sync (DEC-033, DEC-035) ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupplyPriceEntry {
    pub price_version_id: String,
    pub model_id: String,
    pub display_name: String,
    pub provider_kind: ProviderKind,
    #[serde(default)]
    pub is_primary_route: bool,
    pub provider_currency: String,
    pub seller_currency: String,
    pub manual_fx_rate_micros: i64,
    pub base_input_nano_per_1m: NanoUsd,
    pub base_output_nano_per_1m: NanoUsd,
    pub cache_read_ratio_bps: u32,
    pub cache_write_ratio_bps: u32,
    pub reasoning_output_ratio_bps: u32,
    pub effective_from_ms: i64,
    #[serde(default)]
    pub effective_until_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncSupplyScheduleRequest {
    pub catalog_version: u64,
    pub entries: Vec<SupplyPriceEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncSupplyScheduleResponse {
    pub applied_versions: usize,
    pub alerts_queued: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamEntriesRequest {
    pub after_seq: i64,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerEntryRecord {
    pub seq: i64,
    pub request_id: String,
    pub account_id: String,
    pub entry_type: String,
    pub amount_nano: NanoUsd,
    pub balance_after_nano: NanoUsd,
    #[serde(default)]
    pub counterparty_id: Option<String>,
    #[serde(default)]
    pub meta_json: Option<String>,
    pub entry_hash_hex: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamEntriesResponse {
    pub entries: Vec<LedgerEntryRecord>,
    pub latest_seq: i64,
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
pub struct ExternalLedgerOpResponse {
    pub applied: bool,
    pub seq: i64,
    pub entry_hash_hex: String,
    pub new_balance_nano: NanoUsd,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxPullRequest {
    pub consumer_name: String,
    #[serde(default)]
    pub topic: Option<String>,
    pub after_seq: i64,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxEventRecord {
    pub seq: i64,
    pub topic: String,
    pub event_type: String,
    pub request_id: String,
    pub payload_json: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxPullResponse {
    pub events: Vec<OutboxEventRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxAckRequest {
    pub consumer_name: String,
    pub last_acked_seq: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalanceQueryRequest {
    pub key_prefix: String,
    pub key_hash_hex: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalanceQueryResponse {
    pub account_id: String,
    pub virtual_key_id: String,
    pub balance_nano: NanoUsd,
    pub reserved_nano: NanoUsd,
    #[serde(default)]
    pub credit_limit_nano: Option<NanoUsd>,
    pub used_credit_nano: NanoUsd,
}

// --- router-rt.sock & router-ctrl.sock ---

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
pub struct RouteCandidateTrace {
    pub tier: u8,
    pub slot_id: String,
    pub model: String,
    pub action: String,
    pub reason: String,
    #[serde(default)]
    pub buy_input_nano_per_1m: Option<NanoUsd>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteTrace {
    pub request_id: RequestId,
    pub fallback_mode: FallbackMode,
    #[serde(default)]
    pub price_ceiling_nano: Option<NanoUsd>,
    #[serde(default)]
    pub candidates: Vec<RouteCandidateTrace>,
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
    #[serde(default)]
    pub price_version_id: Option<String>,
    pub route_buy_input_nano_per_1m: NanoUsd,
    pub route_buy_output_nano_per_1m: NanoUsd,
    #[serde(default)]
    pub injected_body_fields: InjectedBodyFields,
    pub timeout_ttft_ms: u64,
    #[serde(default)]
    pub scrub_terms: Vec<String>,
    #[serde(default)]
    pub trace: Option<RouteTrace>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouterExplainRequest {
    pub routing_pool_id: String,
    pub requested_model: String,
    pub fallback_mode: FallbackMode,
    #[serde(default)]
    pub max_allowed_buy_price_nano: Option<NanoUsd>,
    pub est_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouterExplainResponse {
    pub catalog_version: u64,
    pub selected_slot_id: Option<String>,
    pub selected_model: Option<String>,
    pub trace: RouteTrace,
}

// --- secrets-rt.sock & secrets-ctrl.sock (DEC-032) ---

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretPutRequest {
    pub scope: String,
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretPutResponse {
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretListRequest {
    pub scope: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretListResponse {
    pub names: Vec<String>,
}

// --- notify-ctrl.sock & meter-ctrl.sock ---

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NotifyDispatchRequest {
    pub request_id: RequestId,
    pub event_type: String,
    pub dedup_key: String,
    pub recipients: Vec<String>,
    #[serde(default)]
    pub webhook_urls: Vec<String>,
    pub subject: String,
    pub body: String,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotifyDispatchResponse {
    pub accepted: bool,
    pub deduplicated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeterQueryRequest {
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub ancestor_prefix: Option<String>,
    #[serde(default)]
    pub upstream_slot_id: Option<String>,
    #[serde(default)]
    pub since_ms: Option<i64>,
    #[serde(default)]
    pub until_ms: Option<i64>,
    #[serde(default)]
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeterSummaryResponse {
    pub request_count: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub upstream_cost_nano: NanoUsd,
    pub downstream_sell_nano: NanoUsd,
    pub margin_nano: NanoUsd,
}
