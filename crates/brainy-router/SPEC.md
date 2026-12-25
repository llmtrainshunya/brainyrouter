# SPEC.md — `brainy-router`

## Purpose & Boundaries
- Seeds Platform profiles from `config/providers/*.toml` (+ optional runtime override / persisted state file) and supports live Admin CRUD over `router-ctrl.sock` (`DEC-034`, `DEC-039`).
- Pushes legacy effective-dated supply schedules via `ledger.sync_supply_schedule` (`DEC-035`) while serving first-class SKUs with immutable buy/base-sell rates and explicit ordered `fallback_sku_ids`.
- Serves `router-rt.sock` (`router.select_route`, `router.report_outcome`, `router.list_models`) and `router-ctrl.sock` (`router.list_platforms`, `router.upsert_platform`, `router.list_upstream_keys`, `router.upsert_upstream_key`, `router.list_skus`, `router.upsert_sku`, `router.sku_capacity`, `router.slot_status`, `router.explain`, `router.sync_schedule`).

## Routing Algorithm & Invariants
1. **SKU Cutover Resolution (`DEC-036`):** If a requested SKU is `retired`, or `deprecated` with `now >= retire_at_ms`, transparently follow `replaced_by_sku_id` (cycle-guarded) before routing.
2. **Dedicated 1:1 (`MappingMode::Dedicated1To1`):** Strictly resolves `pinned_slot_id` bound to the target SKU. If missing, disabled, quarantined, in cooldown, or excluded -> return error immediately. ZERO fallback (`INV-R1`).
3. **Pooled 1:Many (`MappingMode::Pooled1ToMany`):** Evaluates candidates in strict order while recording every skip/pick into `RouteTrace`:
   - **Tier 1 (Primary SKU Keys):** Healthy `key_bindings` on the resolved SKU, sorted by lowest active `(upstream_key_id, sku_id)` load ratio and priority.
   - **Tier 2/3 (Configured Fallback SKUs):** Walks Admin-configured `fallback_sku_ids` in order across their healthy `key_bindings` (with legacy `ProviderCatalog` + `RoutingPool` fallback preserved for TOML-only configs).
4. **3-Mode Runtime Failure Guard (`DEC-003` — end-user keys only):**
   - `strict`: Tier 1 primary SKU ONLY (no fallback SKU).
   - `auto`: Allows fallback SKUs ONLY if **both** `buy_input_nano_per_1m <= max_allowed_buy_price_nano` AND `buy_output_nano_per_1m <= max_allowed_buy_output_price_nano` (`INV-R2`).
   - `no_fail`: Exhausts healthy `fallback_sku_ids` regardless of price ceiling; returns `served_sku_id`, `route_buy_*`, and `route_base_sell_*` rates.
5. **Per-`(UpstreamKey, SKU)` Capacity & Circuit Breakers (`DEC-039`):**
   - Tracks 60-second `RPM` & `TPM` and 24-hour `RPD` per `(upstream_key_id, sku_id)` (limits autofilled from Platform defaults when omitted), plus optional account-wide key cap when `platform.enforce_account_cap = true`.
   - `select_route` records provisional request + `est_tokens`; `report_outcome` reconciles only the token delta (`actual - est_reserved`) without double-counting `RPM`/`RPD`.
   - On `429`/`5xx`, applies `(upstream_key_id, sku_id)` cooldown using `Retry-After` (+ deterministic jitter) or `default_cooldown_sec`. On `401`/`402`/`403` (or fatal body marker), quarantines the entire `upstream_key_id`.
6. **Capability-Gated Identity Injection & `router.explain`:**
   - Injects `user`, `session_id`, `prompt_cache_key` (clamped `<= max_session_id_len`) and `include_usage` strictly per Platform `[capabilities]`. `router.explain` performs zero-side-effect dry-run tracing.
