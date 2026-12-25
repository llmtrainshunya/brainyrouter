# BrainyRouter — Architecture & Product Decisions (`decisions.md`)

> **Core Principle:** Every challenge in BrainyRouter is treated as a **techno-commercial problem**—each decision must work cleanly across both the technical implementation and the commercial/business model.
>
> **Engineering Philosophy:** **Modern yet minimal.** Designed and tested to run comfortably on an embedded Linux server (e.g., Raspberry Pi), while deployed on standard VPS / cloud servers so we achieve extreme efficiency without rebuilding the infrastructure layer later.

---

## Repository & Reference Policy

### DEC-001: Clean-Room Main Repository & Read-Only References
- **Status:** Accepted
- **Decision:** `brainyrouter` is our clean-room main repository holding all source code, architecture docs, `decisions.md`, and `AGENTS.md`. `one-api` and `new-api` are strictly read-only references used solely to study market expectations, protocol edge cases, and operational requirements.
- **Rationale:** Avoids `new-api`'s AGPLv3 copyleft/attribution constraints and legacy technical debt, and keeps our tech stack independent of theirs.

---

## Supply Model, Key Hierarchy & Routing

### DEC-002: Aggregator-of-Aggregators Supply Model
- **Status:** Accepted
- **Decision:** BrainyRouter sits on top of upstream AI aggregators (e.g., **OpenRouter.ai** for international models, **Tencent TokenHub International** for Chinese models, and generic OpenAI-compatible platforms), rather than only direct provider APIs.
- **Techno-Commercial Impact:**
  - **Technical:** Every upstream target is modeled as a logical `UpstreamSlot` (base URL + provider capability profile + rotatable secret), allowing in-place upstream key rotation without invalidating downstream keys. Upstream provider names, key IDs, and raw upstream errors (`401`/`402`/`429`) are scrubbed into clean white-label errors before returning downstream.
  - **Commercial:** Protects supplier confidentiality and decouples customer-facing keys from upstream account changes.

### DEC-003: Recursive Key Derivation Tree, Dedicated `1:1` vs. Pooled `1:Many` & 3-Mode Fallback Policy
- **Status:** Accepted (Revised — simplified Core-first SKU & per-`(upstream_key_id, sku_id)` capacity model)
- **Decision:**
  - **Key Derivation Tree:** All issued keys form a recursive tree (`Platform -> Reseller -> Sub-Reseller -> ... -> End-User`) with **no artificial business cap** on nesting depth (enforcing strict cycle prevention + defensive recursion guard of `64`).
  - **Dedicated `1:1` (and Stateful API SKU):** Strictly pinned to a single `UpstreamKey` (`slot_id`) with zero cross-account failover (`INV-R1`).
  - **Pooled `1:Many`:** Downstream keys route over the SKU's bound `UpstreamKey`(s) and Admin-configured ordered `fallback_sku_ids` (e.g., SKU `101` Tencent DeepSeek Flash -> SKU `102` OpenRouter DeepSeek Flash):
    1. **Core First, Advanced Later:** Core tracks per-`(upstream_key_id, sku_id)` `RPM`/`TPM`/`RPD` limits (auto-filled from Platform defaults, editable per key+SKU, plus optional account-wide key cap), reactive `429`/`5xx` cooldowns, and explicit SKU fallback chains. Advanced proactive `90%` load shifting and weighted multi-key balancing layer cleanly on top.
    2. **3-Tier Fallback Cascade:** (Tier 1) Same-SKU healthy keys -> (Tier 2/3) Admin-configured ordered `fallback_sku_ids` (cross-platform same model -> fallback model).
  - **End-User-Only Runtime Fallback Policy (`strict` / `auto` / `no_fail`):** Applies **only** to transient availability failures (`429`, RPM/TPM, `5xx`, network — never scheduled price-change replacements) and is selected **only by final end-users (`role = user`)**:
    1. **`strict`:** Primary SKU only; drops on failure.
    2. **`auto`:** Falls back across `fallback_sku_ids` **only while both input and output buy rates stay `<=` the primary SKU's buy rates** (`INV-R2`).
    3. **`no_fail`:** Exhausts healthy `fallback_sku_ids` even if pricier; billed using the fallback SKU's base sell price + each reseller's original SKU `%` markup (resellers never need to see or configure hidden fallback SKUs) and stamps `X-Brainy-Served-Model`.

### DEC-004: Shared-Key Isolation (`1:Many`) — Direct-Key Experience
- **Status:** Accepted
- **Decision:** Even when many customers share one upstream key, BrainyRouter isolates abuse attribution and prompt-cache/sticky routing per downstream virtual key using a per-provider **Capability Profile**:
  - Always inject/namespace an opaque `user` identifier (`br_<vk_hash>` or `br_<vk_hash>:<caller_user>`, $\le 256$ chars) so upstream safety/abuse blocks isolate to a single sub-user rather than banning the shared upstream key.
  - For providers that support sticky routing & prompt caching (e.g., OpenRouter), namespace `session_id` / `x-session-id` and `prompt_cache_key` (`br_<vk_hash>:<caller_session>`, $\le 256$ chars) so customers never collide in cache buckets while keeping full multi-session sticky routing.
  - Only inject provider-specific fields declared supported in the upstream's Capability Profile (so strict OpenAI-compatible upstreams do not reject unknown fields).

### DEC-005: Stateful APIs & Unified SKU Access Modes (`1:Many` vs. `1:1`)
- **Status:** Accepted (Revised — merged separate `products` abstraction into first-class `skus` + `virtual_keys`)
- **Decision:** Stateful upstream endpoints (`/v1/files`, `/v1/threads`, `/v1/assistants`, `/v1/vector_stores`, `/v1/batches`, and `/v1/responses` with `store: true` or `previous_response_id`) are offered **only on Dedicated `1:1` SKUs** (`access_mode = dedicated_1_to_1`).
- **Techno-Commercial Impact:**
  - **Commercial:** Admin and Reseller UIs manage one unified catalog concept (**SKUs**), each explicitly typed as `1:Many` (stateless pooled) or `1:1` (dedicated stateful-capable).
  - **Technical:** `1:1` SKUs prohibit `1:Many` child-key splitting, require a `pinned_upstream_key_id`, and `brainy-gateway` rejects stateful endpoints on all `1:Many` keys with `403`.

### DEC-006: Protocol Scope & Streaming Reliability
- **Status:** Accepted (v1 Scope)
- **Decision:**
  - **v1 Protocol:** Pure **OpenAI-compatible passthrough** (no cross-protocol translation in v1). Both OpenRouter and Tencent TokenHub natively support OpenAI-compatible endpoints.
  - **Future Expansion:** Protocol translation (Anthropic `/v1/messages`, Gemini, etc.) will be built later as an optional, modular translation layer; only requests needing translation will route through it.
  - **Streaming Hygiene:** Always inject `stream_options: {"include_usage": true}` when streaming, forward SSE chunks unbuffered (`Flush`), support long TTFT timeouts for reasoning models, handle upstream SSE keepalives (e.g., `: OPENROUTER PROCESSING`), and waive billing on empty-stream upstream failures.

### DEC-007: Mid-Stream Disconnect Handling (Techno-Commercial)
- **Status:** Accepted (Confirmed)
- **Decision:** Solved jointly across technical streaming and billing:
  - **Default Mode (Cancel-on-Disconnect):** When a client disconnects mid-stream, immediately cancel the upstream HTTP request to stop further generation, and log & bill **whatever tokens upstream reports/bills** (falling back to locally counted streamed tokens only if upstream omits final usage) regardless of whether the client finished reading the stream.
  - **Opt-In Resumable Stream Mode (Planned v1.5):** Allow clients to opt into detached completion buffered by `request_id`; commercially bills 100% of generated tokens regardless of reconnection.

---

## Commercial, Metering & Ledger Design

### DEC-008: Mandatory Two-Sided Metering
- **Status:** Accepted
- **Decision:** Every request event records **two strictly independent meters**:
  1. **Upstream Meter (Cost Side):** Bound to `UpstreamSlot` — raw `input_tokens`, `output_tokens`, `cached_read_tokens`, `cache_write_tokens`, `reasoning_tokens`, true upstream cost, and upstream-reported `generation_id` / cost when available.
  2. **Downstream Meter (Revenue Side):** Bound to `virtual_key_id` and its entire reseller ancestor chain — priced independently at each hop's `(input_price, output_price)` and rolling up per key and per reseller subtree.
- **Rationale:** Unlike `new-api` (which writes the marked-up user `summary.Quota` into `channel.UsedQuota`), independent two-sided metering lets us continuously reconcile `sum(all sub-keys on UpstreamSlot X)` against actual invoices/balances on OpenRouter and Tencent TokenHub.

### DEC-009: Prepaid Waterfall Billing & Single-Request Grace Overdraft
- **Status:** Accepted
- **Decision:**
  - **Strictly Prepaid In-Platform:** BrainyRouter supports **prepaid wallets only** at every tier (resellers prepay their parent/platform; any postpaid arrangement between a reseller and their end-user is collected offline outside the system).
  - **Single-Request Grace Overdraft:** Because final output token length (e.g., 100,000 tokens) is unknown prior to generation, an in-flight request that passes pre-flight checks is allowed to complete and may push a wallet slightly negative; the **next** request is blocked until topped up (when debt is automatically recovered).
  - **Parallel-Burst Guard:** Grace exposure is bounded by atomic pre-flight input-cost reservation + configurable per-key `max_concurrency` limits. Immediate parent reseller absorbs unrecovered downstream grace overdraft risk.

### DEC-010: Unified Pre-Flight Gate (Status + Balance + Per-Key Limits)
- **Status:** Accepted
- **Decision:** Every incoming request executes a single fast in-memory pre-flight check across the key's entire ancestor chain checking:
  1. **Node Status Enum:** `active | frozen_funds | suspended | revoked` (enables accurate `401/403` for bans/revoked keys vs. `402` for low funds, blocks banned accounts even on `$0` models, and allows revoking one leaked key without freezing an account's wallet).
  2. **Spendable Balance:** Ancestor chain prepaid solvency check + atomic reservation.
  3. **Per-Key Configurable Limits:** `max_child_keys`, `RPM`, `TPM`, `max_concurrency` (TTL-leased), model allowlist, and IP allowlist to solve noisy-neighbor isolation on `1:Many` keys.

### DEC-011: Dual Pricing Table, Markup Cascade & Upstream Price-Change Alerts
- **Status:** Accepted
- **Decision:**
  - Every node in the reseller tree maintains a **buy price (`input_cost`)** set by its parent/system and a **sell price** configured by the reseller via a **non-negative (`>= 0%`) markup** on input and output prices (blocking negative-margin selling).
  - Token subtypes (cache reads, cache writes, reasoning tokens) automatically inherit the corresponding input/output markup percentages so reseller UI stays simple while protecting margins.
  - **Upstream Cost Changes:** When an upstream cost updates, `%` markups cascade automatically through the reseller chain and trigger **price-change alert emails to all affected resellers** (each reseller is responsible for notifying their own end-users).
  - **In-Flight Freeze:** Active requests settle against the price snapshot frozen at request start.

### DEC-012: Currency, Fixed-Point Precision & FX Handling
- **Status:** Accepted
- **Decision:**
  - **Internal Ledger Unit:** All internal billing and accounting is denominated in **USD** using fixed-point integer **nano-dollars** (`i64`, `1 USD = 1_000_000_000` units)—never floating-point—to eliminate rounding drift across millions of micro-requests. Both OpenRouter and Tencent TokenHub International bill in USD.
  - **Generalized Currency Support:** Schema includes `provider_currency`, `seller_currency`, and a **manual exchange rate (`fx_rate`)** field so non-USD providers or sellers can be configured later.
  - **FX Edge Case Policy:** Sudden exchange-rate swings between `provider_currency` and `seller_currency` are **handled manually** by operators (updating manual FX rates / offline settlement reconciliation), not via unguarded automated FX feeds in v1.

---

## Tech Stack & Infrastructure

### DEC-013: Backend Stack — Modern Yet Minimal Rust
- **Status:** Accepted
- **Decision:**
  - **Language:** **Rust**
  - **Async I/O Runtime:** Minimal **`tokio`** (`rt-multi-thread`, `net`, `time`, `sync` features ONLY—no `full` feature bloat). Async I/O is mandatory for high-concurrency long-lived SSE streaming and instant disconnect cancellation, while keeping dependencies and footprint minimal.
  - **HTTP / TLS:** **`hyper` / `axum-core`** + **`rustls`** (pure Rust TLS, zero OpenSSL runtime dependency, clean ARM64 cross-compilation).
  - **Database Access:** Raw **`rusqlite`** (SQLite WAL mode)—**no heavy ORM**.
- **Rationale:** Single native static binary, minimal RAM footprint (~15–45 MB even under hundreds of concurrent SSE streams on a Raspberry Pi), zero GC pauses, compile-time safety for financial state machines.

### DEC-014: Blockchain-Inspired Concurrency & Storage Architecture
- **Status:** Accepted
- **Decision:**
  - **Wallet & Metering Concurrency:** Single-writer **deterministic in-memory sequencer actor** processing all balance mutations (`Reserve`, `Settle`, `TopUp`, `Freeze`) sequentially in memory with zero SQL lock contention across N-level ancestor trees, guarded by unique `request_id` idempotency nonces.
  - **Immutable Double-Entry Event Log:** Every committed state transition is appended durably in batches to an append-only ledger log (auditable, replayable, exact per-hop margins).
  - **Embedded-First Dual SQLite WAL Storage:**
    1. `ledger.db` — accounts, key derivation tree, pricing tables, immutable double-entry ledger, balances.
    2. `usage_logs.db` — high-volume append-only request logs & upstream meter events (easily archived/rotated or swapped to ClickHouse/Postgres later).
  - **No Mandatory External Daemons (Redis/Postgres) to Boot:** In-memory sequencer + rate-limiters + SQLite WAL allow single-binary boot on a Raspberry Pi, while clean storage traits let us run on VPS/cloud servers immediately and optionally swap in Postgres/Redis later without rebuilding the infrastructure layer.

### DEC-015: Frontend Stack — Embedded Lightweight Preact
- **Status:** Accepted
- **Decision:** **Preact + TypeScript + Tailwind CSS** (minimal bundle footprint, embedded directly inside the single Rust binary as static assets).
- **Rationale:** Near-identical ergonomics to React with a fraction of the bundle size (~3 KB runtime), ideal for single-binary embedded-first deployment.

---

## Commercial Operations & Retention

### DEC-016: Dual-Recipient Low-Balance Alerts
- **Status:** Accepted (v1 Scope)
- **Decision:** Configurable low-balance threshold alerts delivered via Email / Webhook with role-aware routing:
  - **User balance low:** Notify **both the user AND their immediate parent reseller** (if the user belongs to a reseller), enabling the reseller to proactively follow up and drive refills.
  - **Reseller balance low:** Notify the reseller (with cooldown/deduplication so alerts do not spam on every request).
  - **`UpstreamSlot` balance low:** Notify Root operators before shared or dedicated upstream keys run dry.

### DEC-017: Prepaid Vouchers & Redemption Codes as Tradeable Credit
- **Status:** Accepted (v1 Scope — Core Commercial Feature)
- **Decision:** Batch-generated, exportable prepaid voucher/redemption codes are a first-class v1 feature supporting offline cash/bank/UPI collection and acting as a tradeable prepaid balance currency.
- **Techno-Commercial Ledger Design:**
  - **Platform-minted (Root) vouchers:** Redeemable into any eligible wallet (or reseller wallet) as prepaid USD credit.
  - **Reseller-minted vouchers (for offline resale to their subtree):** Value is **escrowed/locked from the reseller's own wallet at mint time** (returned if cancelled unredeemed) and scoped cleanly so resellers cannot print unbacked credit or cause cross-tree ledger leaks.
  - Every mint, redemption, and cancellation writes an immutable entry in the double-entry ledger (`ledger.db`) with single-use atomic redemption in the sequencer.

### DEC-018: Online Payment Gateway Scope (Stripe in v1)
- **Status:** Accepted (v1 Scope)
- **Decision:** Implement **Stripe** as the online self-serve wallet top-up gateway in v1 (with idempotent webhook verification), alongside Prepaid Vouchers (`DEC-017`) for offline collection. Additional gateways (Razorpay, Creem, etc.) are deferred to v1.5/v2 behind a modular payment-provider interface.

### DEC-019: Role-Gated Catalog & Upstream Operations
- **Status:** Accepted (v1 Scope)
- **Decision:**
  - **Model Aliasing / Mapping (v1):** Available in the **Admin/Root panel only** by default; disabled on reseller panels unless Admin explicitly enables the permission for a specific reseller.
  - **Scheduled Upstream Balance Polling (v1):** **Admin/Root only** (sub-resellers do not need supplier balance polling because their wallets are managed directly by BrainyRouter).
  - **Automated Upstream Model & Price Sync:** Scheduled for **v1.5** (manual/admin-managed base prices in v1, automated sync from OpenRouter/TokenHub/Gemini APIs in v1.5).

### DEC-020: Per-Reseller White-Label Website Generator (Separate v1 Module)
- **Status:** Accepted (v1 Scope — Planned Separately)
- **Decision:** Build a dedicated v1 module that generates a branded reseller storefront/console (site name, logo, announcements, docs link, About/Terms/Privacy pages, subtree-scoped pricing catalog) directly from branding information entered by each reseller.

### DEC-021: Unified Master Feature Catalog & Modality Phasing
- **Status:** Accepted
- **Decision:** Full feature catalog and phasing (`v1`, `v1.5`, `v2`, `Skip`) are tracked in `features.md`. In v1, AI modalities cover OpenAI-compatible text, multimodal chat (vision/PDF/audio-in), and embeddings; Images/Audio/Rerank and Realtime WebSockets are scheduled for v2; Async Video/Music task plugins are deferred to v2/Skip.

### DEC-022: Google Gemini Direct API Deferred to v2
- **Status:** Accepted
- **Decision:** Hold direct Google Gemini API integration (multi-GCP-project pooling, rolling 10-minute spend caps, over-200k Pro context-cliff pricing tiers, and Vertex AI path) until **v2** to keep v1 focused and lean. v1 supply relies on **OpenRouter** and **Tencent Cloud TokenHub (International)** (plus generic OpenAI-compatible upstreams).

---

## Architecture & Modularity

### DEC-023: Unix-Philosophy Modular Architecture over Linux `AF_UNIX` IPC
- **Status:** Accepted
- **Decision:** Structure BrainyRouter as independent, single-responsibility Rust modules running inside a single Docker or Apptainer container (and bare-metal Raspberry Pi) communicating via **Linux Unix Domain Sockets (`/run/brainyrouter/*.sock`)** with framed JSON messages and a minimal Rust PID-1 supervisor (avoiding D-Bus/systemd daemon overhead).
  - **Dual-Mode Packaging:** Each module is built as a pure Rust library crate + thin `AF_UNIX` binary wrapper in one Cargo workspace, enabling hot-swappable independent processes over Unix sockets (or optional single-binary linking for ultra-constrained embedded tests).
  - **Strict Secret & Responsibility Boundary:** `brainy-router` exclusively owns `UpstreamSlot` secrets, Provider Capability Profiles, `RoutingPool` capacity windows, circuit breakers, and the 3-mode fallback engine; `brainy-ledger` stays pure financial/key/pricing/voucher logic and never touches upstream credentials.
  - **Hot-Path Rule:** Active LLM SSE token streams never cross IPC (`brainy-gateway` streams directly between client and upstream; only tiny ~150-byte `Preflight`/`Route`/`Settle`/`Outcome`/`UsageEvent` control frames cross Unix sockets).

### DEC-024: Dedicated External API Module (`brainy-api`) Decoupled Over IPC
- **Status:** Accepted
- **Decision:** Isolate all external HTTP control/storefront/portal/B2B REST APIs (and Stripe webhooks, dynamic per-reseller CORS, JWT/PAT auth) into a dedicated, stateless **`brainy-api`** module that communicates with every core domain module (`brainy-ledger`, `brainy-router`, `brainy-meter`, `brainy-notify`, and later `brainy-sitegen`) strictly over IPC.
  - **Data Plane vs. Control Plane Split:** `brainy-gateway` remains separate from `brainy-api` so heavy portal/storefront traffic or scraping can never impact live AI inference SSE streams.
  - **Non-Blocking Read Scalability:** Write commands go through `brainy-ledger`'s single-writer sequencer; read-heavy queries from `brainy-api` (public pricing catalogs, logs, analytics, streamed CSV exports) run against concurrent SQLite WAL read connections and short-TTL read caches—never blocking the write sequencer or buffering giant responses in RAM.
  - **Deferred Surface Design:** Decoupling `brainy-api` over IPC lets us design and build the core domain modules & internal IPC contracts first, and design the full external REST/UI API and `brainy-sitegen` (mirroring `llmtrainshunya/ai-community-portal-pages`) independently later.

---

## Production Reliability, Security & Operations

### DEC-025: TTL-Bounded Reservation Crash Recovery
- **Status:** Accepted
- **Decision:** Every pre-flight balance reservation in `brainy-ledger` is modeled as a first-class TTL-bounded state (`reserved -> settled | refunded | expired`), not a blind balance deduction. A reaper inside `brainy-ledger` automatically refunds expired reservations via an immutable `RESERVATION_EXPIRED` ledger event (still `request_id`-idempotent if a late `Settle` arrives after a gateway crash).

### DEC-026: Transactional Outbox / Spool for Asynchronous Modules
- **Status:** Accepted
- **Decision:** Keep only 3 synchronous hot-path RPCs (`Preflight`, `Route`, `Settle`). All asynchronous events (`UsageEvent`, `LowBalanceEvent`, `PriceChangedEvent`, `AuditEvent`) are written into a durable SQLite outbox table in the **same atomic transaction** as the originating ledger/state change, and drained with ack cursors by `brainy-meter` and `brainy-notify`. Restarting or upgrading `brainy-meter` or `brainy-notify` causes zero lost events and zero latency impact on `brainy-gateway`.

### DEC-027: Safe Online SQLite WAL Backups & Ledger Invariant Verifier
- **Status:** Accepted
- **Decision:** Never copy live SQLite WAL files with raw `cp`. Provide online backup via SQLite's Online Backup / `VACUUM INTO` API (and keep `ledger.db` Litestream-compatible for optional continuous WAL replication to object storage). Run a periodic Ledger Integrity Check verifying `SUM(immutable_ledger_entries) == cached_account_balances` with immediate Root alerting on any mismatch.

### DEC-028: Graceful `SIGTERM` Draining & Ordered Supervision (`brainy-init`)
- **Status:** Accepted
- **Decision:** A minimal Rust PID-1 supervisor (`brainy-init`) manages zombie reaping, restart backoff, ordered startup (`ledger -> router -> meter/notify -> gateway/api`), and graceful `SIGTERM` draining (stop accepting new HTTP requests -> wait up to `drain_timeout` for active SSE streams to settle -> WAL checkpoint `ledger.db` -> exit). On `brainy-router` hot-swap, `brainy-gateway` performs brief `ECONNREFUSED` backoff retries (~50–200 ms) so active traffic sees zero dropped requests.

### DEC-029: End-to-End UUIDv7 Tracing, Additive IPC Versioning & Numbered SQL Migrations
- **Status:** Accepted
- **Decision:** Generate a time-sortable **UUIDv7 `request_id`** at ingress, return it in `X-Brainy-Request-Id`, and propagate `{ "v": 1, "request_id": "..." }` in every `AF_UNIX` IPC envelope, structured JSON log line (`stdout`/`stderr`), `ledger.db` entry, and `usage_logs.db` row. IPC schemas follow additive-only evolution (ignore unknown fields), and SQLite schemas use strict numbered migration files (`0001_init.sql`, etc.).

### DEC-030: Split Runtime vs. Control Unix Sockets (Least Privilege)
- **Status:** Accepted
- **Decision:** Separate hot-path runtime sockets from administrative control sockets:
  - `brainy-ledger`: `ledger-rt.sock` (`Preflight`, `Settle`, `Refund` for `brainy-gateway`) vs. `ledger-ctrl.sock` (`TopUp`, `UpdatePrice`, `CreateKey`, `Voucher`, `Freeze` for `brainy-api`).
  - `brainy-router`: `router-rt.sock` (route decisions) vs. `router-ctrl.sock` (pool/slot config & rotation).

### DEC-031: Bounded Backpressure & Webhook/Upstream SSRF Guard
- **Status:** Accepted
- **Decision:** All in-memory channels and queues are strictly bounded (shed excess load fast with `503 Service Unavailable` + `Retry-After` to prevent OOM kills on Raspberry Pi / small VPS). `brainy-notify` and upstream validators resolve DNS and block loopback, private RFC1918, link-local, and cloud-metadata IP ranges (`169.254.169.254`, `127.0.0.0/8`, `10.0.0.0/8`, `::1`, etc.) before connecting.

### DEC-032: Dedicated `brainy-secrets` Module (`age` / `rage` PQ) & End-to-End Post-Quantum Cryptography
- **Status:** Accepted
- **Decision:** Keep **zero** operator or upstream secrets in SQLite (`ledger.db` / `usage_logs.db`). Isolate all decryptable runtime secrets inside a dedicated Unix module (**`brainy-secrets`**) using an **`age` / Rust `rage` PQ** file-per-secret store (`/var/lib/brainyrouter/secrets/<scope>/<id>.age`), interoperable with standard `age`/`rage` CLI tools and git backups (no `gpg-agent` daemon), with an `AF_UNIX` contract swappable for OpenBao/Vault/KMS in enterprise deployments.
  - **Least-Privilege Namespace Scoping:** `brainy-router` reads only `upstream/*`; `brainy-api` reads only `auth/*` & `billing/*`; `brainy-notify` reads only `notify/*`. Secret buffers in RAM are wiped on drop (`zeroize`).
  - **End-to-End PQC Posture:**
    1. **TLS in Transit (Inbound & Outbound):** `rustls` (`0.23.27+`) with the **`aws-lc-rs`** CryptoProvider (NEVER `ring`), enabling & preferring **Hybrid `X25519MLKEM768` (RFC 10024 / NIST FIPS 203)** on TLS 1.3.
    2. **Secrets at Rest:** **`age` / `rage` PQ** (`ML-KEM-768` + `X25519` + 256-bit `ChaCha20-Poly1305`).
    3. **Customer Passwords & Downstream Keys (`ledger.db`):** One-way hashes only—**`Argon2id`** for passwords and **256-bit `BLAKE3-keyed` / `HMAC-SHA256`** (peppered via `brainy-secrets`) for Virtual API Keys & PATs.
    4. **Internal Auth Tokens:** 256-bit symmetric MAC (`HMAC-SHA256` / PASETO v4.local), keeping signing algorithm-agile for **NIST FIPS 204 `ML-DSA`**.

### DEC-033: Extensible Ledger IPC & Blockchain-Ready Hash Chain
- **Status:** Accepted
- **Decision:** Keep the core ledger and IPC boundaries open so future independent modules (e.g., `brainy-chain` for blockchain anchoring/crypto deposits, BI, or ERP connectors) can plug in over `AF_UNIX` without modifying `brainy-ledger` or impacting `brainy-gateway`:
  1. **Open Outbox & Ledger Replay Cursor:** Keep `outbox_events.topic` open-ended (no hardcoded topic `CHECK` constraint) and expose a generic read-only **`ledger.stream_entries(after_seq, limit)`** cursor RPC on `ledger-ctrl.sock` so any future consumer can independently stream the full immutable ledger from `seq = 0`.
  2. **Tamper-Evident `BLAKE3` Hash Chain:** Store a 32-byte **`entry_hash`** on every `ledger_entries` row (`BLAKE3(prev_entry_hash || seq || request_id || account_id || entry_type || amount_nano || balance_after_nano || created_at)`), giving cryptographic tamper-evidence from transaction #1 and enabling future periodic Merkle/chain-root anchoring on-chain.
  3. **Generic Two-Way External Credit/Payout Interface:** Generalize external funding and settlement to `'topup_external'` / `'payout_external'` (with `source` in `meta_json`) backed by idempotent **`ledger.credit_external`** and **`ledger.debit_payout`** RPCs on `ledger-ctrl.sock` so Stripe, Razorpay, or a future `brainy-chain` module plug into the exact same contract (with chain signing keys isolated under `chain/*` in `brainy-secrets`).

### DEC-034: Declarative Provider Profiles & Debuggable Router Architecture
- **Status:** Accepted
- **Decision:** Keep `brainy-router`'s core routing/fallback engine provider-agnostic and capture all platform-specific behavior in human- and agent-readable **two-layer declarative TOML configs** (`config/providers/<provider>.toml` git defaults + `/var/lib/brainyrouter/router_overrides.toml` runtime overrides) paired with 4 mandatory debuggability tools:
  1. **Structured `RouteTrace` per `request_id`:** Logs every evaluated candidate slot/model and exact skip/select reason internally (never exposed to customers).
  2. **Injected `Clock` Trait & Time-Travel Scenarios:** Pure state machine + `FakeClock` for millisecond deterministic replay of sliding-window `RPM`/`TPM`, `Retry-After` cooldowns, timezone `RPD` resets, and midnight price cutovers.
  3. **Provider Quirks Corpus (`QUIRKS.md` + redacted fixtures):** Permanent institutional memory of real-world upstream edge cases (e.g., OpenRouter `200 OK` inline SSE errors, TokenHub `402xxx` codes).
  4. **Zero-Side-Effect `router.explain` RPC / CLI:** Outputs resolved merged config + ordered candidate plan without sending live upstream traffic.

### DEC-035: Immutable SKU Pricing & Supply Schedule Compatibility
- **Status:** Accepted (Revised — simplified physical-stock SKU pricing model)
- **Decision:** Every SKU carries immutable `buy_input_nano_per_1m` / `buy_output_nano_per_1m` and `base_sell_input_nano_per_1m` / `base_sell_output_nano_per_1m` (`base_sell >= buy`) at creation time.
  - **No In-Place Price Mutation:** Once a SKU is created, its base buy/sell rates are immutable. Price changes are modeled by creating a new SKU and scheduling replacement via `DEC-036` (keeping legacy `model_price_versions` / `ledger.sync_supply_schedule` backward-compatible for TOML-only boots).
  - **Reseller Catalog Packaging (`DEC-011` / `DEC-019`):** Resellers configure SKU-wise non-negative `%` markups (`input_markup_bps`, `output_markup_bps`) and choose in their Reseller Panel whether brand-new Admin SKUs auto-add with their default `%` markup (`auto_add_new_skus = true`, default) or enter disabled for manual activation. Custom per-level `appearance_name` is supported at every hop in schema, gated by Admin's per-reseller `can_alias_models` flag (parent's appearance name carries forward read-only when off).

### DEC-036: Unified SKU Price-Change, Retirement & Automatic Replacement Cutover
- **Status:** Accepted (Promoted to v1 Core)
- **Decision:** Price updates and model retirements use one unified workflow: Admin creates a replacement SKU (e.g., SKU `103` with the new price), marks old SKU `101` `deprecated` with `replaced_by_sku_id = 103` and cutover timestamp `retire_at`.
  - **Reseller Auto-Carry-Forward:** Every reseller's existing `enabled` flag, `%` markup, and custom `appearance_name` automatically carry forward from `101` to `103`.
  - **Opt-Out Notice Window:** `brainy-ledger` queues white-labeled `sku_price_change_scheduled` notifications (`brainy-notify`) to every affected reseller **and** end-user under them (showing each recipient's own visible appearance name and post-markup new price). Callers may disable their API key before `retire_at`; otherwise at `now >= retire_at` traffic automatically switches to `103` at the new price (stamping `X-Brainy-Migrated-From`), independent of `strict`/`auto`/`no_fail`.

### DEC-037: UI Design System, Self-Hosted Typography (`Plus Jakarta Sans`), China-Safe Zero-CDN & Mandatory v1 i18n
- **Status:** Accepted (Updates `DEC-015` / `features.md` i18n phasing from v2 -> **v1 mandatory**)
- **Decision:**
  - **Design System:** Role-adaptive lightweight Preact + Tailwind CSS console (`web/`) combining **Material Design 3** interaction primitives (tonal surfaces, navigation drawer, tactile switches, dialogs, snackbars) with a calm, high-whitespace two-column settings hierarchy.
  - **Self-Hosted Typography (China-Safe):** Use open-source **`Plus Jakarta Sans`** (SIL OFL, bundled locally via `@fontsource-variable/plus-jakarta-sans`) for UI text, **`JetBrains Mono`** (`@fontsource-variable/jetbrains-mono`) for keys/prices/model patterns (`tabular-nums`), and clean CJK fallbacks (`PingFang SC` / `Microsoft YaHei` / self-hosted `Noto Sans SC`).
  - **Zero External Runtime CDNs:** NEVER load Google Fonts, `fonts.gstatic.com`, or external JS/CSS/icon CDNs at browser load time (which are blocked in mainland China); all fonts, CSS, and inline SVG Material icons MUST be downloaded at build time and served directly from `brainy-api`.
  - **Multi-Language (`i18n`) in v1:** All UI copy must use flat locale dictionaries (`en`, `zh-CN`, `zh-TW`, `ja`, extensible) with live language switching from v1.

### DEC-038: 3-Tier White-Label SMTP, `reseller_profiles` Split & Astro/Cloudflare/n8n Storefront Hooks
- **Status:** Accepted
- **Decision:**
  - **Metadata vs. Secrets Split:** Store non-secret reseller configuration in `reseller_profiles` in `ledger.db` (`tenant_slug`, branding, `primary_domain`, `allowed_origins_json`, legal/docs links, `sitegen_repo_url`, `smtp_mode`, `smtp_secret_ref`); store ALL SMTP passwords strictly in `brainy-secrets` (`scope="notify"`).
  - **3-Tier SMTP Routing:** (1) Platform ops & Root -> Reseller notices use `notify/smtp_admin`; (2) Default Reseller -> End-User emails use an untraceable generic no-reply mailbox (`notify/smtp_reseller_generic`) displaying the reseller's `brand_name` with zero BrainyRouter trace; (3) Optional per-reseller custom SMTP (`notify/smtp_reseller_<account_id>`) overrides Tier 2 when configured.
  - **Astro / Cloudflare Pages / n8n Readiness:** `brainy-api` provides dynamic per-tenant CORS from `allowed_origins_json`, public `/api/v1/public/tenants/:slug/{config,models}`, tenant-aware signup, and idempotent `POST /api/v1/admin/resellers/onboard` for Google Forms -> Apps Script -> n8n -> GitHub/Astro automation.

### DEC-039: Live Admin/Reseller CRUD Over `-ctrl.sock` & Per-`(UpstreamKey, SKU)` Capacity Model
- **Status:** Accepted
- **Decision:** Move `brainy-router` from startup-only TOML topology to live mutable state (`RwLock` + optional atomic persistence file) driven over `router-ctrl.sock` (`router.upsert_platform`, `router.upsert_upstream_key`, `router.upsert_sku`, `router.sku_capacity`, `router.list_*`), paired with `ledger-ctrl.sock` CRUD (`ledger.upsert_sku`, `ledger.deprecate_sku`, `ledger.list_skus`, `ledger.get_reseller_settings`, `ledger.update_reseller_settings`, `ledger.upsert_reseller_sku`, `ledger.list_reseller_catalog`, `ledger.create_account`, `ledger.create_virtual_key`, etc.) mapped 1:1 to Admin/Reseller UI workflows in `docs/UI-API-MAP.md`.
  - **Per-`(UpstreamKey, SKU)` Limits:** Rate limits (`RPM`, `TPM`, `RPD`) live on each `(upstream_key_id, sku_id)` binding—autofilled from Platform defaults when Admin creates a SKU, editable per key+SKU—with optional account-wide key cap when `platform.enforce_account_cap = true`.
  - **Pending Follow-Up:** Reseller Store Settings + voucher credit/debit accounting model (`DEC-017`) will be finalized in the dedicated Ledger & Billing deep dive.

---

## Next Steps (Implementation Roadmap)
1. **Core Engine (Waves 0–6 — Completed & Verified):** `brainy-types`, `brainy-ipc`, `brainy-secrets`, `brainy-ledger`, `brainy-router`, `brainy-gateway`, `brainy-notify`, `brainy-meter`, `brainy-init`, `Containerfile`, `brainyrouter.def`.
2. **Router & SKU Core Refinement (Current):** First-class SKUs, per-`(upstream_key_id, sku_id)` quotas, live `router-ctrl.sock` & `ledger-ctrl.sock` CRUD, scheduled SKU replacement cutovers, reseller catalog settings, and `docs/UI-API-MAP.md`.
3. **Ledger & Billing Deep Dive (Next):** Finalize voucher credit/debit funding & reseller store invoicing workflow before building `brainy-api` + self-hosted M3 i18n Preact console (`web/`) + `brainy-sitegen`.








