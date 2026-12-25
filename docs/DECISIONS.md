# BrainyRouter — Decisions Index & Living Constraints (`docs/DECISIONS.md`)

> Compact Tier-1 index linking canonically to full ADRs in root [`decisions.md`](../decisions.md) and [`architecture.md`](../architecture.md). Append new constraints to the Living Constraints table below.

## Key Decisions Index (`DEC-001`–`DEC-038`)

| ID | Decision Summary | Status |
|---|---|---|
| `DEC-001` | Clean-room repo; `one-api` & `new-api` strictly read-only domain references | Accepted |
| `DEC-002` | Aggregator-of-aggregators supply (OpenRouter + Tencent TokenHub Intl in v1); logical `UpstreamSlot` + white-label scrubbing | Accepted |
| `DEC-003` | Recursive N-level tree (guard `64`); `1:1` vs `1:Many`; per-`(key, sku)` limits; end-user-only 3-mode runtime fallback (`strict`/`auto` in+out ceiling/`no_fail`) | Accepted |
| `DEC-004` | Shared-key (`1:Many`) isolation via Provider Capability Profiles injecting namespaced `user`, `session_id`, `prompt_cache_key` ($\le 256$ chars) | Accepted |
| `DEC-005` | Unified SKU access modes (`pooled_1_to_many` vs `dedicated_1_to_1`); stateful APIs allowed only on `1:1` SKUs (merges `products` into `skus`) | Accepted |
| `DEC-006` | v1 OpenAI-compatible passthrough only (modular protocol translation in v2); unbuffered SSE, keepalives, empty-stream waiver | Accepted |
| `DEC-007` | Mid-stream disconnect: cancel upstream + bill whatever tokens upstream reports/bills (local streamed-token fallback if omitted); resumable in v1.5 | Accepted |
| `DEC-008` | Mandatory independent two-sided metering (Upstream raw cost vs. Downstream multi-hop revenue) | Accepted |
| `DEC-009` | Strictly prepaid waterfall in-platform; 1-request grace overdraft bounded by `max_concurrency` + atomic input reserve | Accepted |
| `DEC-010` | Unified $O(1)$ pre-flight gate: ancestor `status` enum + spendable balance + per-key RPM/TPM/concurrency/child limits | Accepted |
| `DEC-011` | Dual price table (`buy` vs `base_sell` on SKU + SKU-wise reseller $\ge 0\%$ markups); reseller `auto_add_new_skus` & default markup option | Accepted |
| `DEC-012` | Fixed-point `i64` USD nano-dollars ($10^{-9}$ USD); generalized `provider_currency`/`seller_currency` + manual FX override | Accepted |
| `DEC-013` | Backend: Rust + minimal `tokio` (`rt-multi-thread`,`net`,`time`,`sync`) + `hyper`/`axum-core` + `rustls` + raw `rusqlite` | Accepted |
| `DEC-014` | Single-writer in-memory sequencer + immutable ledger + dual SQLite WAL (`ledger.db`, `usage_logs.db`); zero mandatory Redis/Postgres | Accepted |
| `DEC-015` | Frontend: Preact + TypeScript + Tailwind CSS embedded as minimal static assets | Accepted |
| `DEC-016` | Dual-recipient low-balance alerts (User low -> User + Parent Reseller; Reseller -> Reseller; UpstreamSlot -> Root) | Accepted |
| `DEC-017` | Prepaid vouchers / redemption codes in v1 (wallet debit/credit & reseller store voucher mechanics pending dedicated Ledger deep-dive) | Accepted |
| `DEC-018` | Stripe in v1 for self-serve top-ups; Razorpay/Creem/etc. deferred to v1.5/v2 | Accepted |
| `DEC-019` | Per-level SKU appearance names in schema, Admin-gated per reseller (`can_alias_models`; parent name carries forward when off); Upstream balance Root-only | Accepted |
| `DEC-020` | Per-reseller white-label static website generator (`brainy-sitegen`) as separate v1 module | Accepted |
| `DEC-021` | Full feature & modality phasing in `features.md` (v1: text + multimodal chat + embeddings; v2: images/audio/rerank/realtime) | Accepted |
| `DEC-022` | Google Gemini Direct API (multi-project, >200k context cliff, Vertex AI) deferred to v2 | Accepted |
| `DEC-023` | Unix-philosophy dual-mode modules over Linux `AF_UNIX` IPC (`/run/brainyrouter/*.sock`); `brainy-router` owns platforms, upstream keys & SKU routes | Accepted |
| `DEC-024` | Dedicated stateless `brainy-api` module over IPC (decoupled from `brainy-gateway` Data Plane; external REST surface mapped in `docs/UI-API-MAP.md`) | Accepted |
| `DEC-025` | First-class TTL-bounded `Reservation` crash recovery (`reserved -> settled\|refunded\|expired`) | Accepted |
| `DEC-026` | Transactional SQLite outbox (`outbox_events` + `outbox_cursors`) for lossless async `meter`/`notify` restarts | Accepted |
| `DEC-027` | Online SQLite WAL backups (`VACUUM INTO` / Litestream-ready) + periodic ledger conservation verifier | Accepted |
| `DEC-028` | Minimal Rust PID-1 `brainy-init`: ordered boot, `SIGTERM` SSE draining, WAL checkpoint, router hot-swap retries | Accepted |
| `DEC-029` | Ingress UUIDv7 `request_id` (`X-Brainy-Request-Id`), additive `v: 1` IPC envelopes, numbered SQL migrations | Accepted |
| `DEC-030` | Split `-rt.sock` (gateway hot path) vs. `-ctrl.sock` (admin/control) Unix sockets for least privilege | Accepted |
| `DEC-031` | Bounded channels everywhere (`503` + `Retry-After`) + DNS-level SSRF protection on webhooks/custom upstreams | Accepted |
| `DEC-032` | Dedicated `brainy-secrets` (`age`/`rage` PQ file store, zero DB secrets, `zeroize`) + `rustls`/`aws-lc-rs` `X25519MLKEM768` + `Argon2id`/`BLAKE3` | Accepted |
| `DEC-033` | Blockchain/module extensibility: open outbox topics, `ledger.stream_entries` cursor, 32-byte `BLAKE3` `entry_hash` chain, generic `topup_external`/`payout_external` | Accepted |
| `DEC-034` | Router debuggability: declarative two-layer provider TOML profiles, per-request `RouteTrace`, virtual `Clock` replay scenarios, `QUIRKS.md`, `router.explain` | Accepted |
| `DEC-035` | Immutable SKU pricing (`buy` + `base_sell`); price changes create a new SKU (`DEC-036`) while preserving legacy `model_price_versions` compat | Accepted (Revised) |
| `DEC-036` | Unified SKU price-change & retirement cutover (`deprecated` + `replaced_by_sku_id` + `retire_at`): auto-carries reseller markups, notifies resellers & users | Accepted (v1 Core) |
| `DEC-037` | UI: M3 + clean 2-col layout, self-hosted `Plus Jakarta Sans` + `JetBrains Mono` (zero Google/external CDN, China-safe), mandatory v1 `i18n` (`en`/`zh-CN`/`zh-TW`/`ja`) | Accepted |
| `DEC-038` | 3-tier white-label SMTP (Admin / Generic No-Reply / Custom Reseller in `brainy-secrets`), `reseller_profiles` table, Astro/Cloudflare/n8n tenant hooks | Accepted |
| `DEC-039` | Live Admin/Reseller CRUD over `router-ctrl.sock` & `ledger-ctrl.sock` for Platforms, Upstream Keys, SKUs, per-`(key, sku)` limits & Reseller Catalog (`UI-API-MAP.md`) | Accepted |

---

## Living Constraints (`C-01`–`C-15`)

| ID | Category | Hard Constraint | Enforced By |
|---|---|---|---|
| `C-01` | Embedded Footprint | Total container RAM target `<= 85 MB` at 500 concurrent SSE streams (Raspberry Pi tested, VPS deployed) | Profiling / bounded queues |
| `C-02` | Async Minimalism | `tokio` features strictly minimal per crate; `tokio = { features = ["full"] }` is forbidden | `cargo xtask check` |
| `C-03` | PQC TLS | `rustls` MUST use `aws-lc-rs` (`X25519MLKEM768` default); `ring` and `openssl-sys` are banned | `deny.toml` + `xtask` |
| `C-04` | Secret Isolation | Zero operator/upstream/Stripe/SMTP secrets in `ledger.db` or `usage_logs.db`; live only in `brainy-secrets` | Architecture / review / tests |
| `C-05` | Fixed-Point Math | All money/pricing uses `i64` USD nano-dollars (`i128` intermediates); zero `f32`/`f64` in `brainy-ledger` | `deny(float_arithmetic)` |
| `C-06` | Safety & Panics | `#![forbid(unsafe_code)]`; `unwrap_used`/`expect_used` denied in non-test library code | `[workspace.lints]` |
| `C-07` | No Heavy ORMs | Raw `rusqlite` (WAL mode) + numbered SQL migrations only; `diesel`/`sea-orm` banned | `deny.toml` + `xtask` |
| `C-08` | License Hygiene | Clean-room codebase; zero AGPLv3/GPL dependencies in `Cargo.lock` | `deny.toml` |
| `C-09` | Layer DAG | Crate dependencies flow strictly downward (`L0 -> L1 -> L2/L3`); zero L2 sibling edges | `cargo xtask check` |
| `C-10` | No IPC Streaming | Active LLM SSE streams NEVER cross `AF_UNIX` sockets | Architecture / `brainy-ipc` |
| `C-11` | Doc Frugality | Strict line budgets on `AGENTS.md` ($\le 90$) and `docs/*.md` ($\le 100$–$180$) | `cargo xtask check` |
| `C-12` | No Auto-FX Shocks | Sudden FX shifts between `provider_currency` and `seller_currency` are handled manually | Product rule (`DEC-012`) |
| `C-13` | Prepaid Only | Zero in-platform postpaid credit lines in v1 (offline postpaid stays outside system) | `brainy-ledger` preflight |
| `C-14` | Trunk-Based Flow | Small, always-green merges to `main`; every commit passes `cargo xtask check` | `.github/workflows/ci.yml` |
| `C-15` | China-Safe Self-Hosted UI | Zero external Google Fonts / CDN runtime requests; all fonts (`Plus Jakarta Sans`, `JetBrains Mono`), CSS & icons self-hosted | Build / CSP (`DEC-037`) |
