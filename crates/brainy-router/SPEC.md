# SPEC.md — `brainy-router`

## Purpose & Boundaries
- Loads two-layer declarative provider TOML profiles (`config/providers/*.toml` + optional runtime override TOML) with `catalog_version` (`DEC-034`).
- Pushes effective-dated supply schedules one-way to `brainy-ledger` (`ledger.sync_supply_schedule`, `DEC-035`).
- Serves `router-rt.sock` (`router.select_route`, `router.report_outcome`, `router.list_models`) and `router-ctrl.sock` (`router.explain`, `router.sync_schedule`, `router.slot_status`).

## Routing Algorithm & Invariants
1. **Dedicated 1:1 (`MappingMode::Dedicated1To1`):** Strictly resolves `pinned_slot_id`. If missing, disabled, in cooldown, or excluded -> return error immediately. ZERO fallback (`INV-R1`).
2. **Pooled 1:Many (`MappingMode::Pooled1ToMany`):** Evaluates candidates in strict order while recording every skip/pick into `RouteTrace`:
   - **Tier 1 (Primary Platform Slots):** Healthy slots for `requested_model` on its primary provider, sorted by lowest active load ratio.
   - **Tier 2 (Cross-Platform Same Model):** Healthy slots for `requested_model` on secondary providers.
   - **Tier 3 (Explicit Fallback Models):** Configured `fallback_models` across healthy slots.
3. **3-Mode Commercial Guard (`DEC-021`):**
   - `strict`: Tier 1 primary slot ONLY (no Tier 2, no Tier 3; retry fails immediately if primary slot is excluded or unhealthy).
   - `auto`: Allows Tier 1 -> Tier 2 -> Tier 3 ONLY if active candidate `base_input_nano_per_1m <= max_allowed_buy_price_nano` (`INV-R2`).
   - `no_fail`: Allows Tier 1 -> Tier 2 -> Tier 3 regardless of price ceiling.
4. **Proactive Sliding-Window Capacity & Circuit Breakers (`DEC-019`):**
   - Tracks 60-second `RPM` & `TPM` and 24-hour `RPD` per `(slot_id, model)`.
   - Shifts traffic proactively before hitting upstream `429` once projected usage exceeds `proactive_shift_pct` (default `90%`).
   - On `429`/`5xx`, applies `(slot_id, model)` cooldown using `Retry-After` (+ deterministic jitter) or provider `default_cooldown_sec`. On `401`/`402`/`403` (or fatal body marker), quarantines the entire `slot_id`.
5. **Capability-Gated Identity Injection:**
   - Injects `user`, `session_id`, `prompt_cache_key` (clamped to `<= max_session_id_len`) and `include_usage` strictly per provider `[capabilities]` flags.
6. **`router.explain`:** Dry-run evaluation producing full `RouteTrace` with zero state mutation.
