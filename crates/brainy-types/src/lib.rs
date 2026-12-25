// AI Context & Invariants
// Role: Layer-0 shared domain primitives (NanoUsd fixed-point money, RequestId UUIDv7, core enums).
// Pre: Monetary inputs are i64 nano-dollars (1 USD = 1_000_000_000); markups are non-negative u32 bps.
// Post: Checked i128 intermediate math with deterministic ceiling rounding; stable snake_case serde wire format.
// Invariants: INV-T1 (no f32/f64 arithmetic), INV-T2 (no I/O or workspace crate deps), MAX_RESELLER_DEPTH = 64.

#![deny(clippy::float_arithmetic)]

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// 1 USD expressed in nano-dollars (`10^9`).
pub const NANO_USD_PER_USD: i64 = 1_000_000_000;

/// Basis points denominator (`10_000 = 100.00%`).
pub const BPS_DENOMINATOR: i128 = 10_000;

/// Token pricing unit (`1_000_000` tokens).
pub const TOKENS_PER_MILLION: i128 = 1_000_000;

/// Defensive maximum recursion depth for N-level reseller trees (`DEC-003`).
pub const MAX_RESELLER_DEPTH: u8 = 64;

/// Maximum upstream isolation identifier length (`user`, `session_id`, `prompt_cache_key`).
pub const MAX_UPSTREAM_TAG_LEN: usize = 256;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MathError {
    #[error("fixed-point arithmetic overflow")]
    Overflow,
    #[error("negative unit price is not permitted: {0}")]
    NegativePrice(i64),
}

/// Fixed-point USD nano-dollars (`i64`, `1 USD = 1_000_000_000`).
/// Signed to represent debits/credits and bounded single-request grace overdrafts (`DEC-009`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct NanoUsd(pub i64);

impl NanoUsd {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(raw: i64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn raw(self) -> i64 {
        self.0
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    pub fn checked_sub(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    /// Applies a non-negative markup in basis points (`markup_bps = 2000` => `+20.00%`)
    /// using `i128` intermediate math and deterministic ceiling rounding so `sell >= buy`.
    pub fn apply_markup_bps(self, markup_bps: u32) -> Result<Self, MathError> {
        if self.0 < 0 {
            return Err(MathError::NegativePrice(self.0));
        }
        let base = i128::from(self.0);
        let mult = BPS_DENOMINATOR
            .checked_add(i128::from(markup_bps))
            .ok_or(MathError::Overflow)?;
        let numerator = base.checked_mul(mult).ok_or(MathError::Overflow)?;
        let rounded = div_ceil_non_negative(numerator, BPS_DENOMINATOR)?;
        i64::try_from(rounded)
            .map(Self)
            .map_err(|_| MathError::Overflow)
    }

    /// Computes total charge for `tokens` at a non-negative `rate_per_1m` nano-USD per 1M tokens,
    /// rounding upward (ceiling) to prevent systematic fractional leakage across micro-requests.
    pub fn cost_for_tokens_per_1m(tokens: u64, rate_per_1m: Self) -> Result<Self, MathError> {
        if rate_per_1m.0 < 0 {
            return Err(MathError::NegativePrice(rate_per_1m.0));
        }
        if tokens == 0 || rate_per_1m.0 == 0 {
            return Ok(Self::ZERO);
        }
        let numerator = i128::from(tokens)
            .checked_mul(i128::from(rate_per_1m.0))
            .ok_or(MathError::Overflow)?;
        let rounded = div_ceil_non_negative(numerator, TOKENS_PER_MILLION)?;
        i64::try_from(rounded)
            .map(Self)
            .map_err(|_| MathError::Overflow)
    }
}

fn div_ceil_non_negative(numerator: i128, denominator: i128) -> Result<i128, MathError> {
    let adjusted = numerator
        .checked_add(denominator - 1)
        .ok_or(MathError::Overflow)?;
    Ok(adjusted / denominator)
}

/// Time-sortable UUIDv7 request correlation & idempotency identifier (`DEC-029`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RequestId(pub Uuid);

impl RequestId {
    #[must_use]
    pub fn new_v7() -> Self {
        Self(Uuid::now_v7())
    }
}

impl core::fmt::Display for RequestId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Account or Virtual Key lifecycle status checked at pre-flight (`DEC-010`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Active,
    FrozenFunds,
    Suspended,
    Revoked,
}

/// Routing mode distinguishing Dedicated 1:1 (stateful-capable) vs. Pooled 1:Many (`DEC-003`, `DEC-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MappingMode {
    #[serde(rename = "pooled_1_to_many")]
    Pooled1ToMany,
    #[serde(rename = "dedicated_1_to_1")]
    Dedicated1To1,
}

/// Per-API-key fallback policy balancing price certainty vs. availability (`DEC-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FallbackMode {
    Strict,
    #[default]
    Auto,
    NoFail,
}

/// Supported v1 upstream provider capability profiles (`DEC-004`, `DEC-022`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    Openrouter,
    TencentTokenhub,
    GenericOpenai,
}

/// Inbound endpoint classification used by the stateful SKU gate (`DEC-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointKind {
    Chat,
    Embeddings,
    ResponsesStateless,
    Stateful,
}

/// SKU lifecycle status governing scheduled price-change & retirement cutovers (`DEC-035`, `DEC-036`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkuLifecycleStatus {
    #[default]
    Active,
    Deprecated,
    Retired,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markup_table_driven_rounding_and_bounds() {
        let cases = [
            (0, 0, Ok(0)),
            (1_000_000_000, 0, Ok(1_000_000_000)),
            (1_000_000_000, 2_000, Ok(1_200_000_000)), // +20%
            (1_000_000_000, 10_000, Ok(2_000_000_000)), // +100%
            (1, 1, Ok(2)), // 1 * 10001 / 10000 => ceil(1.0001) = 2 (never loses margin)
            (-10, 500, Err(MathError::NegativePrice(-10))),
        ];
        for (base, bps, expected) in cases {
            assert_eq!(
                NanoUsd::new(base).apply_markup_bps(bps),
                expected.map(NanoUsd::new),
                "base={base}, bps={bps}"
            );
        }
    }

    #[test]
    fn token_cost_table_driven() {
        let cases = [
            (0, 140_000_000, Ok(0)),
            (1_000_000, 140_000_000, Ok(140_000_000)), // $0.14 / 1M
            (1, 140_000_000, Ok(140)),                 // exact 140 nano-USD
            (1, 1, Ok(1)),                             // ceil(1 / 1_000_000) = 1 nano-USD
            (500, 0, Ok(0)),
            (10, -1, Err(MathError::NegativePrice(-1))),
        ];
        for (tokens, rate, expected) in cases {
            assert_eq!(
                NanoUsd::cost_for_tokens_per_1m(tokens, NanoUsd::new(rate)),
                expected.map(NanoUsd::new),
                "tokens={tokens}, rate={rate}"
            );
        }
    }

    #[test]
    fn serde_wire_names_are_stable_snake_case() {
        assert_eq!(
            serde_json::to_string(&FallbackMode::NoFail).unwrap(),
            "\"no_fail\""
        );
        assert_eq!(
            serde_json::to_string(&MappingMode::Dedicated1To1).unwrap(),
            "\"dedicated_1_to_1\""
        );
        assert_eq!(
            serde_json::to_string(&MappingMode::Pooled1ToMany).unwrap(),
            "\"pooled_1_to_many\""
        );
        assert_eq!(
            serde_json::to_string(&NodeStatus::FrozenFunds).unwrap(),
            "\"frozen_funds\""
        );
        assert_eq!(
            serde_json::to_string(&ProviderKind::TencentTokenhub).unwrap(),
            "\"tencent_tokenhub\""
        );
        assert_eq!(
            serde_json::to_string(&SkuLifecycleStatus::Deprecated).unwrap(),
            "\"deprecated\""
        );
    }
}
