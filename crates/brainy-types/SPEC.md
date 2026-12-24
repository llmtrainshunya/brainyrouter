# brainy-types — Module Specification (Layer 0)

## Scope
Defines zero-I/O domain value types shared across every BrainyRouter module so wire contracts, ledger arithmetic, and routing policies never diverge.

## Core Types & Rules

| Type | Representation | Rules / Invariants |
|---|---|---|
| `NanoUsd(i64)` | Signed fixed-point USD nano-dollars (`1 USD = 1_000_000_000`) | Checked `add`/`sub`; `apply_markup_bps(u32)` & `cost_for_tokens_per_1m(u64, NanoUsd)` use `i128` intermediates with ceiling rounding for charges so margins never erode by rounding down |
| `RequestId(Uuid)` | Time-sortable UUIDv7 | Generated at ingress; propagated end-to-end across HTTP, IPC, logs, and DB |
| `NodeStatus` | `active \| frozen_funds \| suspended \| revoked` | Used in unified pre-flight gate (`DEC-010`) |
| `MappingMode` | `pooled_1_to_many \| dedicated_1_to_1` | Enforces `1:1` pinning vs. `1:Many` pooling (`DEC-003`, `DEC-005`) |
| `FallbackMode` | `strict \| auto \| no_fail` | Per-key fallback policy (`DEC-003`) |
| `ProviderKind` | `openrouter \| tencent_tokenhub \| generic_openai` | Selects Provider Capability Profile (`DEC-004`) |
| `EndpointKind` | `chat \| embeddings \| responses_stateless \| stateful` | Drives stateful SKU gate (`DEC-005`) |
| `MAX_RESELLER_DEPTH` | `u8 = 64` | Defensive recursion ceiling (never a shallow tier cap) |

## Acceptance Tests
- Table-driven tests for `NanoUsd::apply_markup_bps` (0%, 20%, 100%, rounding up fractional nano-USD, overflow rejection).
- Table-driven tests for `NanoUsd::cost_for_tokens_per_1m` (0 tokens, exact 1M tokens, tiny token counts ceiling to >= 1 nano-USD, negative rate rejected).
- Serde `snake_case` wire stability tests for all enums.
