# BrainyRouter — Master Feature Specification (`features.md`)

> Unified techno-commercial feature catalog combining all features discussed for BrainyRouter, discoveries from the `one-api` / `new-api` audit, upstream aggregator/provider requirements (OpenRouter & Tencent TokenHub in v1; Google Gemini Direct in v2), and AI modalities.
>
> **Role Visibility Key:** `Root` = Platform Owner/Admin · `Reseller` = N-level Reseller · `User` = End-User / API Consumer

---

## 1. Gateway, Routing & Supply Data Plane

| Feature | Technical Responsibility | Commercial Responsibility | Visibility | Phase |
|---|---|---|---|---|
| **OpenAI-Compatible Passthrough** | Proxy `/v1/chat/completions`, `/v1/embeddings`, `/v1/models`, and stateless `/v1/responses`; unbuffered SSE streaming (`Flush`), long TTFT timeouts, SSE keepalives (`: OPENROUTER PROCESSING`), empty-stream failure waiver | Drop-in compatibility with all OpenAI SDKs and AI coding/chat tools | `All` | **v1** |
| **Multimodal Chat Passthrough** | Support vision/PDF/audio inputs inside `/v1/chat/completions` with strict body-size limits and safe `gzip`/`zstd` decompression | High-value multimodal chat out of the box using token/image metering | `All` | **v1** |
| **Dedicated `1:1` vs. Pooled `1:Many` Routing *(Separate Router Module)*** | Dedicated `1:1` keys pin strictly to 1 `UpstreamSlot` (no failover). Pooled `1:Many` keys route over a `RoutingPool` of multiple `UpstreamSlot`s (e.g., multiple Tencent accounts + OpenRouter) with proactive sliding-window `RPM`/`TPM`/`RPD`/spend tracking and `Retry-After` (+ jitter) cooldown circuit breakers | Scales beyond single-account upstream RPM/TPM caps; exposes `Total Pool Capacity` vs. `Sold/Active Downstream Key Capacity` for capacity planning | `Root` (config) | **v1** |
| **3-Mode Per-Key Fallback Policy *(Separate Router Module)*** | Per-key routing policy across 3 fallback tiers (same-platform pool -> cross-platform same-model -> configured fallback model):<br>1. **`strict`** (no fallback; drops on failure)<br>2. **`auto`** (auto-fallback across platforms/models only while price stays within ceiling; fails if all healthy routes cost more)<br>3. **`no_fail`** (exhausts all healthy fallbacks even at higher cost; stamps actual served model on response & logs) | Eliminates hidden margin-on-fallback losses while giving customers explicit control over price certainty vs. high availability; `no_fail` bills at actual serving route/model price | `All` (per key) | **v1** |
| **Shared-Key Isolation (`1:Many`)** | Per-provider Capability Profiles (`OpenRouter`, `Tencent TokenHub`, `Generic OpenAI`); auto-inject namespaced `user`, `session_id`/`x-session-id`, `prompt_cache_key` ($\le 256$ chars) | Prevents 1 abusive sub-user from banning a shared upstream key; gives each customer direct-key sticky prompt caching | `Root` (profile) | **v1** |
| **Product-Gated Stateful APIs (`1:1` SKU)** | Endpoint & parameter gate blocking `/v1/files`, `/v1/threads`, `/v1/assistants`, `/v1/vector_stores`, `/v1/batches`, and `/v1/responses` (`store: true` / `previous_response_id`) on `1:Many` keys | Stateful APIs sold only as a separate Dedicated `1:1` product where `1:Many` child-key creation is prohibited | `Root` / `Reseller` | **v1** |
| **White-Label Error & Identity Sanitization** | Scrub upstream provider names ("OpenRouter", "Tencent", etc.), key IDs, and raw `401`/`402`/`429` error bodies; in-place secret rotation on `UpstreamSlot` | Protects supplier confidentiality and allows seamless upstream credential rotation | `Root` | **v1** |
| **Parameter & Header Overrides / Request Policies** | Per-`UpstreamSlot` header/parameter injection or stripping (e.g., OpenRouter `HTTP-Referer`/`X-Title`, `stream_options.include_usage`) | Ensures upstream compliance & reliable usage reporting without burdening clients | `Root` | **v1** |
| **Mid-Stream Disconnect Handling** | **Default (v1):** Cancel upstream immediately on client disconnect + local streamed-token counter fallback (plus optional async upstream generation-ID reconciliation). **Opt-in Resumable (v1.5):** Detach upstream, buffer chunks in short-TTL store keyed by `X-Brainy-Request-Id`, resume via `GET /v1/streams/{id}` | **Default:** Bill input + partial generated tokens. **Resumable opt-in:** Bill 100% of completed generation regardless of reconnect | `All` | **v1** (Default) / **v1.5** (Resumable) |
| **Google Gemini Direct API Integration** | Multi-GCP-project pooling (per-project RPM/TPM/RPD + 10-min spend tracking), over-200k Pro context-cliff pricing tiers, AI Studio -> Vertex AI path | Direct Gemini aggregation without third-party aggregator margin *(deferred to keep v1 clean)* | `Root` | **v2** |
| **Modular Protocol Translation** | Optional pluggable translation module (Anthropic `/v1/messages`, native Gemini `generateContent`) invoked only when client protocol $\ne$ upstream protocol | Expands client compatibility without complicating v1 passthrough | `All` | **v2** |

---

## 2. Identity, Auth, Key Trees & Abuse Controls

| Feature | Technical Responsibility | Commercial Responsibility | Visibility | Phase |
|---|---|---|---|---|
| **First-Run Setup Wizard** | Guided first-boot Root admin creation (no hardcoded default password) | Secure out-of-the-box deployment on embedded/VPS servers | `Root` | **v1** |
| **Email Auth, Verification & Password Reset** | Standard account signup/login, email verification, password reset flow | Enables reseller & user onboarding and verified alert email delivery | `All` | **v1** |
| **Recursive N-Level Virtual Key Tree** | Arbitrary-depth key derivation (`Platform -> Reseller -> Sub-Reseller -> User`) with strict cycle prevention + defensive depth guard (`64`), fast $O(D)$ in-memory ancestor resolution | Enables unlimited multi-tier reselling (`1:1` and `1:Many`) with uniform logic at every level | `Root` / `Reseller` / `User` | **v1** |
| **Unified Pre-Flight Gate** | Single atomic in-memory check across entire ancestor chain verifying `status` (`active \| frozen_funds \| suspended \| revoked`), spendable balance, and limits | Accurate HTTP codes (`401/403` for bans/revoked vs. `402` for low funds); blocks banned accounts even on `\$0` models; single-key revocation without freezing wallet | `System` | **v1** |
| **Per-Key Noisy-Neighbor & Abuse Limits** | Configurable per-key `max_child_keys`, `RPM`, `TPM`, `max_concurrency` (TTL-leased), `max_tokens` cap, model allowlist, IP allowlist | Protects shared upstream pools, bounds parallel-burst grace overdraft exposure, lets resellers package SLA tiers | `Root` / `Reseller` | **v1** |
| **Personal Access Tokens (Management API)** | Scoped REST API tokens for programmatic key creation, balance checks, top-ups, and pricing queries | Enables resellers & enterprises to integrate BrainyRouter directly into their own apps/CRM | `Root` / `Reseller` / `User` | **v1** |
| **Immutable Audit Logs** | Log sensitive control-plane events (key create/revoke, price change, wallet freeze/adjust, upstream secret rotate, permission grants) | Security accountability and commercial dispute resolution | `Root` / `Reseller` (scoped) | **v1** |
| **Session Management** | View and revoke active browser login sessions across devices | Self-service account security | `All` | **v1.5** |
| **2FA (TOTP), Passkeys, OAuth (GitHub/Google) & Turnstile** | MFA hardening, social login, and anti-bot protection on auth endpoints | High-assurance security for wallets holding prepaid funds | `All` | **v1.5 / v2** |

---

## 3. Metering, Pricing & Prepaid Waterfall Ledger

| Feature | Technical Responsibility | Commercial Responsibility | Visibility | Phase |
|---|---|---|---|---|
| **Mandatory Two-Sided Metering** | Independently record **Upstream Meter** (per `UpstreamSlot`: raw input/output/cache-read/cache-write/reasoning tokens, true upstream cost, upstream `generation_id`) and **Downstream Meter** (per virtual key & ancestor chain) | Enables exact reconciliation of `sum(sub-keys)` vs. OpenRouter, Tencent TokenHub, and Google Cloud invoices | `Root` (both) / `Reseller` (downstream subtree) | **v1** |
| **Blockchain-Inspired Single-Writer Sequencer & Immutable Ledger** | Deterministic in-memory single-writer actor processing all balance mutations (`Reserve`, `Settle`, `TopUp`, `Voucher`, `Freeze`) with `request_id` idempotency nonces, flushed in batches to append-only double-entry SQLite WAL (`ledger.db`) | Eliminates hot-key SQL lock contention across N-level reseller trees while providing auditable, replayable financial books | `System` / `Root` / `Reseller` (scoped) | **v1** |
| **Prepaid Waterfall & Single-Request Grace Overdraft** | Atomic pre-flight input-cost reservation across ancestor chain; post-flight settlement allows in-flight overrun (e.g., 100k output tokens) to dip balance slightly negative, blocking the next request until topped up | Strictly prepaid in-platform (offline postpaid stays between reseller & user); debt auto-recovers on next top-up; immediate parent reseller absorbs unrecovered downstream grace risk | `All` | **v1** |
| **Dual Price Table, Markup Cascade & Context Tiers** | Each node holds `buy_price` (from parent) and `sell_price` via $\ge 0\%$ input & output markups (blocking negative selling); supports **context-length threshold tiers** (e.g., Gemini Pro `>200k` 2×/1.5× cliff) and automatic markup inheritance for cache reads/writes & reasoning tokens; freezes price snapshot at request start | Prevents negative-margin sales; upstream cost updates cascade automatically down `%` markups and email all resellers (resellers notify end-users) | `Root` / `Reseller` | **v1** |
| **Currency & Manual FX Configuration** | Internal fixed-point **USD nano-dollars** (`i64`, $10^{-9}$ USD); generalized `provider_currency`, `seller_currency`, and manual `fx_rate` fields | Zero float rounding drift; supports future non-USD providers with explicit manual FX shock handling | `Root` | **v1** |
| **Prepaid Vouchers & Redemption Codes** | Batch-generate, export, cancel, and atomically redeem single-use credit codes; reseller-minted vouchers escrow funds from the reseller's wallet at mint time | Core offline payment collection mechanism and tradeable prepaid credit currency | `Root` / `Reseller` / `User` | **v1** |
| **Online Payment Gateway — Stripe** | Self-serve wallet top-up via Stripe Checkout/PaymentIntents with idempotent webhook verification | Instant self-serve USD wallet funding in v1 | `Root` / `Reseller` / `User` | **v1** |
| **Additional Payment Gateways (Razorpay, Creem, etc.)** | Modular payment provider interface for regional gateways (UPI/cards/etc.) | Regional payment expansion | `All` | **v1.5 / v2** |
| **OpenAI-Compatible Balance Query API** | Expose `/v1/me/balance` and OpenAI-compatible credit-grant query endpoints | Third-party clients (Cursor, CherryStudio, ChatBox) display remaining key credit natively | `All` | **v1** |
| **Dual-Recipient Low-Balance Alerts** | Email/webhook notifications with deduplication cooldown: User low -> **both User AND Parent Reseller**; Reseller low -> Reseller; `UpstreamSlot` low -> Root | Enables resellers to proactively follow up with users for refills and prevents upstream dry-outs | `All` (role-routed) | **v1** |
| **Subscriptions / Recurring Quota Plans** | Monthly/daily resetting credit packs alongside pay-as-you-go wallets | Predictable recurring revenue SKU option | `All` | **v2** |
| **Affiliate Bonuses & Daily Check-in** | B2C referral/engagement incentives | Optional growth mechanics | `All` | **Skip / v2** |

---

## 4. Model Catalog, Upstream Ops & Console Hygiene

| Feature | Technical Responsibility | Commercial Responsibility | Visibility | Phase |
|---|---|---|---|---|
| **Model Square / Pricing Catalog** | Searchable catalog displaying enabled models, context windows, capabilities (vision/tools/reasoning), and caller's exact buy/sell pricing | Clear self-serve price discovery scoped strictly to each tenant's subtree | `All` | **v1** |
| **Model Aliasing / Mapping** | Map canonical/custom model IDs to upstream model IDs; **Root/Admin-only by default, with per-reseller opt-in permission flag controlled by Admin** | Keeps catalog clean while allowing select enterprise resellers to white-label model names | `Root` (default) + Opt-in `Reseller` | **v1** |
| **One-Click Upstream Connectivity & Latency Test** | Live test of any `UpstreamSlot` against a test model reporting auth status, TTFT, and total latency | Fast operator verification when onboarding or rotating upstream keys | `Root` | **v1** |
| **Scheduled Upstream Balance Polling & Drift Monitor** | Background poller checking OpenRouter (`GET /api/v1/key`), TokenHub, and GCP billing/quotas against internal Upstream Meter | Admin-only financial control catching silent upstream pricing drift or low supplier funds early | `Root` **only** | **v1** |
| **System Health & Embedded Performance Monitor** | `/healthz` + live dashboard for RAM, CPU, active SSE streams, sequencer queue depth, `ledger.db` & `usage_logs.db` WAL sizes | Verifies embedded Raspberry Pi resource budget and production VPS health | `Root` | **v1** |
| **Automated Upstream Model & Price Sync** | Scheduled sync from OpenRouter (`/api/v1/models`), TokenHub, and Gemini model catalogs detecting new/deprecated models and price changes -> feeds effective-dated price schedule & reseller alerts | Reduces manual catalog maintenance and catches silent deprecation reroutes | `Root` | **v1.5** |
| **SKU / Model Retirement & Auto-Migration (`DEC-036`)** | Retire old model/product SKU (`lifecycle_status`, `replaced_by_id`, `retire_at`) and automatically route callers to replacement SKU stamping `X-Brainy-Migrated-From` | Seamless zero-downtime customer migration when models or commercial SKUs retire (independent of price changes) | `Root` | **v1.5** *(schema-ready in v1)* |
| **Missing Models Tracker** | Log requested model IDs that failed because they are not enabled on the platform | Organic demand discovery for which upstream models to onboard next | `Root` | **v1.5** |

---

## 5. Developer Experience, Analytics & Per-Reseller White-Labeling

| Feature | Technical Responsibility | Commercial Responsibility | Visibility | Phase |
|---|---|---|---|---|
| **Subtree-Isolated Analytics & CSV/JSON Export** | Time-series charts (spend, tokens, margins, latency, error rate by model/key/sub-reseller) backed by `usage_logs.db` + CSV/JSON log export | Enables reseller margin tracking, customer invoicing, and offline settlement reconciliation | `Root` / `Reseller` / `User` (strict subtree) | **v1** |
| **One-Click Client Config Snippets** | Copyable `base_url` + key setup snippets for OpenAI SDK (Python/Node), `curl`, Cursor, Cline, CherryStudio | Reduces customer integration friction to under 60 seconds | `All` | **v1** |
| **Per-Reseller White-Label Website Generator (Separate Module)** | Dedicated module generating branded reseller storefronts/portals (custom site name, logo, announcements, docs link, About/Terms/Privacy pages, subtree-scoped pricing & signup) from reseller-entered branding config | Turns BrainyRouter into a turnkey B2B white-label API reselling platform right in v1 *(planned as a separate module)* | `Root` / `Reseller` | **v1 (separate module)** |
| **Built-in Web Playground** | Interactive chat/test UI inside the console billed against the user's own wallet | Lets customers test models immediately before integrating code | `All` | **v1.5** |
| **Multi-Language (i18n)** | English base in v1; localized UI (Chinese, etc.) in v2 | International market expansion | `All` | **v2** |

---

## 6. Additional AI Modalities Roadmap

| Feature | Technical Responsibility | Commercial Responsibility | Visibility | Phase |
|---|---|---|---|---|
| **Multimodal Chat & Embeddings** | Included in v1 OpenAI passthrough (`/v1/chat/completions` with vision/audio/PDF, `/v1/embeddings`) | Standard token-based metering | `All` | **v1** |
| **Images, Audio (TTS/STT) & Rerank** | `/v1/images/generations`, `/v1/images/edits`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/rerank` (multipart upload & binary streaming) | Unit-based pricing (per image × size/quality, per character, per audio second, per search) | `All` | **v2** |
| **Realtime WebSockets** | `/v1/realtime` and `/v1/responses` WS full-duplex audio proxy | Mid-session incremental heartbeat metering & cutoff on zero balance | `All` | **v2** |
| **Async Video / Music Task Plugins** | Long-running async submit -> poll/webhook state machine + artifact proxying (Kling, Suno, Midjourney) | Per-job / per-second pre-escrow with async settle or failure refund | `All` | **v2 / Skip** |
