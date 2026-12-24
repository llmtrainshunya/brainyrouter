# QUIRKS.md — Provider Real-World Quirks & Incident Log (`DEC-034`)

> Every production incident or upstream provider quirk is logged here AND backed by a deterministic regression test in `crates/brainy-router/src/lib.rs`.

| Provider | Quirk / Failure Mode | Handling in `brainy-router` / `brainy-gateway` |
|---|---|---|
| **OpenRouter** | Emits `: OPENROUTER PROCESSING` SSE comment keepalives while waiting for TTFT | `config/providers/openrouter.toml` declares `keepalive_comment`; gateway strips/forwards as clean SSE comment without tripping idle timeout or leaking brand name |
| **OpenRouter** | Returns HTTP `402` (`"insufficient credits"`) when upstream balance runs dry | Classified as `slot_fatal` (`slot_fatal_statuses = [401, 402, 403]`) -> quarantines entire slot immediately instead of retrying other models on the empty account |
| **OpenRouter** | Supports `user`, `session_id` (<= 256 chars), `prompt_cache_key`, and `stream_options.include_usage` | Enabled in `[capabilities]`; router truncates/clamps `session_id` to `256` bytes |
| **Tencent TokenHub** | Account-level shared quota (`600 RPM` / `10M TPM` typical) across models | `[limits]` defaults `600 RPM` / `10M TPM` with `proactive_shift_pct = 90` to shift to Slot #2 or OpenRouter before hitting `429` |
| **Tencent TokenHub** | Rejects unknown OpenRouter-specific fields (`session_id`, `prompt_cache_key`) | `capabilities.session_id = false`, `capabilities.prompt_cache_key = false` -> router omits those fields cleanly |
| **Tencent TokenHub** | Returns `AccountArrears` / `ResourceInsufficient` or HTTP `402` on depleted account | `fatal_body_markers` + `slot_fatal_statuses` quarantine the slot immediately and scrub `"Tencent"`/`"TokenHub"` from client-facing errors |
| **All Providers** | Midnight UTC price changes mid-flight | Router selects active `[[models.prices]]` strictly by `effective_from_ms <= clock.now_ms()` and attaches exact `price_version_id` to `RouteDecision` (`DEC-035`) |
