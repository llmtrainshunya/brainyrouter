# AGENTS.md — `brainy-router` (L2 Domain Engine)

- **Layer:** L2 (depends ONLY on L0 `brainy-types` and L1 `brainy-ipc`; ZERO sibling deps; NO `rusqlite`; NO outbound HTTP).
- **Role:** Live Platform / UpstreamKey / SKU catalog, per-`(upstream_key_id, sku_id)` RPM/TPM/RPD accounting, `Retry-After` circuit breakers, explicit SKU fallback (`strict`/`auto`/`no_fail`), `Dedicated 1:1` strict pinner, and `RouteTrace` / `router.explain` engine.
- **Read Before Editing:** `crates/brainy-router/SPEC.md`, `crates/brainy-router/QUIRKS.md`, `config/providers/*.toml`, `docs/UI-API-MAP.md`.
- **Non-Negotiable Rules:**
  - NEVER store plaintext upstream API keys on disk or in config; hold `secret_ref` only and fetch via `secrets-rt.sock` into memory.
  - NEVER failover a `Dedicated 1:1` key (`INV-R1`).
  - NEVER bypass `max_allowed_buy_price_nano` OR `max_allowed_buy_output_price_nano` in `auto` mode (`INV-R2`).
  - NEVER use wall-clock `SystemTime::now()` inside core routing logic; use `RouterClock` trait for deterministic time-travel tests (`DEC-034`).
- **Verify:** `cargo test -p brainy-router && cargo clippy -p brainy-router --all-targets -- -D warnings`.
