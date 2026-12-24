# BrainyRouter — Contracts & Invariants (`docs/CONTRACTS-AND-INVARIANTS.md`)

> Design-by-Contract (`PRE` / `POST` / `INV-*`) specification for every module and boundary. All modules are designed to be implemented and tested independently against these contracts.

---

## 1. `brainy-types` (Layer 0 — Pure Primitives)
- **PRE:** All monetary values enter as integer `i64` USD nano-dollars (`1 USD = 1_000_000_000`); markups enter as non-negative basis points (`u32`, `10_000 = 100%`).
- **POST:** Deterministic checked arithmetic (`i128` intermediates with explicit ceiling/floor rounding); typed enums serialize as stable `snake_case` strings.
- **INV-T1:** Zero floating-point (`f32`/`f64`) arithmetic in money, pricing, or markup logic.
- **INV-T2:** Zero I/O, zero `tokio`, zero `rusqlite`, and zero workspace crate dependencies.

---

## 2. `brainy-ipc` (Layer 1 — `AF_UNIX` Wire Contract)
- **PRE:** Every request envelope carries `v: 1`, monotonic `id`, UUIDv7 `request_id`, `caller`, `op`, and JSON `payload`; frame length `<= 4 MiB`.
- **POST:** Returns correlated `IpcResponse` (`v: 1`, matching `id` & `request_id`, `ok`, `payload` or typed `IpcError`). Oversized frames are rejected immediately before allocation.
- **INV-I1:** **Additive-only evolution**—all message structs ignore unknown JSON fields and use `#[serde(default)]` for new optional fields.
- **INV-I2:** **No SSE streaming over IPC**—only compact control/event frames (or bounded chunked CSV export frames) cross `AF_UNIX`.
- **INV-I3:** Socket clients perform bounded brief retries (`50–200ms`) on `ECONNREFUSED` during peer hot-swaps.

---

## 3. `brainy-secrets` (Layer 2 — `age` / `rage` PQ Secrets Store)
- **PRE:** `secrets-rt.sock` calls supply `{ scope, name }`; `caller` identity is validated against its authorized scope prefix (`router -> upstream/*`, `api -> auth/*, billing/*`, `notify -> notify/*`, future `chain -> chain/*`).
- **POST:** Decrypts `/var/lib/brainyrouter/secrets/<scope>/<name>.age` using hybrid PQ identity (`ML-KEM-768 + X25519`) and returns secret + version. Writes/rotations via `secrets-ctrl.sock` write atomically (`temp + fsync + rename`).
- **INV-S1:** **Zero plaintext or encrypted operator secrets in SQLite** (`ledger.db` / `usage_logs.db`).
- **INV-S2:** All decrypted secret buffers implement `zeroize::ZeroizeOnDrop`.
- **INV-S3:** Cross-scope reads fail hard with `forbidden_scope` and never leak existence of out-of-scope secrets.

---

## 4. `brainy-ledger` (Layer 2 — Sequencer, Key Tree, Pricing & Vouchers)
- **PRE:**
  - `ledger-rt.sock` accepts ONLY `ledger.preflight`, `ledger.settle`, `ledger.refund`.
  - `ledger-ctrl.sock` accepts control/read RPCs (`CreateKey`, `UpdatePrice`, `TopUp`, `Voucher`, `ledger.stream_entries`, `outbox.pull`/`ack`, `ledger.credit_external`, `ledger.debit_payout`).
  - Every mutation carries a UUIDv7 `request_id` idempotency key.
- **POST:**
  - `ledger.preflight` atomically verifies ancestor `status` enums (`active`), per-key RPM/TPM/concurrency/IP/model/stateful gates, freezes per-hop price snapshot, and creates a TTL-bounded `Reservation`.
  - `ledger.settle` atomically commits N-level waterfall `ledger_entries` (allowing 1-request grace overdraft on unpredictable output), releases concurrency lease, and writes `UsageEvent` + triggered `LowBalanceEvent` to `outbox_events` in ONE SQLite WAL transaction.
- **INV-L1 (Conservation):** `SUM(ledger_entries.amount_nano) == accounts.balance_nano` per account at all times (verified by periodic checksum).
- **INV-L2 (Immutability & Hash Chain):** `ledger_entries` rows are never updated/deleted; every row stores 32-byte `BLAKE3(prev_hash || seq || request_id || account_id || entry_type || amount_nano || balance_after_nano || created_at)`.
- **INV-L3 (Idempotency):** Repeated `settle`, `refund`, `credit_external`, or `redeem_voucher` with the same `request_id` is a safe no-op returning the original receipt.
- **INV-L4 (Prepaid & Non-Negative Margin):** `sell_price >= buy_price` (`markup_bps >= 0`) at every hop; reseller-minted vouchers escrow face value from the issuer wallet at mint time.
- **INV-L5 (Tree Safety):** Arbitrary N-level recursion with strict cycle rejection and defensive depth ceiling `<= 64`; `float_arithmetic = "deny"` crate-wide.
- **INV-L6 (Crash Recovery):** Unsettled `reservations` expire after TTL via compensating `reservation_expired` entries.
- **INV-L7 (Read Isolation):** Read-only queries (`stream_entries`, catalog reads) use concurrent SQLite WAL readers—never blocking the single-writer sequencer.
- **INV-L8 (Effective-Dated Pricing History):** `model_price_versions` and `reseller_markup_versions` are append-only (`effective_from`, `effective_until`); every `ledger_entries` & usage log row stamps `price_version_id` frozen at request start (`DEC-035`).

---

## 5. `brainy-router` (Layer 2 — Pools, Capacity & 3-Mode Fallback)
- **PRE:** `router.select_route` supplies `mapping_mode`, `requested_model`, `fallback_mode`, `max_allowed_buy_price_nano`, `excluded_slot_ids`, and `key_tag_hash`.
- **POST:** Returns a healthy `RouteDecision` with decrypted auth header (fetched via `secrets-rt.sock` `upstream/*`), capability-profile-compliant `user`/`session_id`/`prompt_cache_key` ($\le 256$ chars), `price_version_id`, and `route_buy_price`, OR `RouteReject`, and emits a structured internal `RouteTrace`. `router.report_outcome` updates sliding-window RPM/TPM/spend trackers and `Retry-After` (+ jitter) circuit breakers.
- **INV-R1 (`1:1` Strict Pinning):** `dedicated_1_to_1` keys NEVER fail over to another `UpstreamSlot`.
- **INV-R2 (3-Mode Fallback Semantics):** `strict` = 0 fallbacks; `auto` = fallback only while serving price `<= ceiling` and margin-safe; `no_fail` = exhausts healthy pool/platform/approved-model fallbacks and flags `is_fallback = true` + `served_model`.
- **INV-R3 (Secret Isolation):** `brainy-router` stores only `secret_ref` in its config—never writes raw upstream keys to disk or logs.
- **INV-R4 (Declarative SSOT & Debuggability):** Provider rules & supply schedules live in two-layer TOML (`config/providers/*.toml` + runtime overrides), pushed one-way to `brainy-ledger`; time-dependent logic uses injected `Clock`, and `router.explain` performs zero-side-effect dry-run resolution (`DEC-034`, `DEC-035`).

---

## 6. `brainy-gateway` (Layer 3 — Data Plane Edge Proxy)
- **PRE:** Inbound OpenAI-compatible HTTP/S request with `Bearer sk-br-...`, valid compressed/uncompressed body within size limit.
- **POST:** Streams upstream response directly to client (unbuffered `Flush`), injects `X-Brainy-Request-Id` and `X-Brainy-Served-Model`, reports outcome to `brainy-router`, settles or refunds with `brainy-ledger`.
- **INV-G1 (Zero IPC Streaming):** SSE bytes flow strictly `Upstream <-> brainy-gateway <-> Client`.
- **INV-G2 (White-Label Hygiene):** Scrubs upstream provider names ("OpenRouter", "Tencent"), key IDs, and raw upstream `401`/`402`/`429` details before responding.
- **INV-G3 (Disconnect Safety):** On client disconnect (default mode), cancels upstream request immediately and settles using local streamed-token fallback count.
- **INV-G4 (Stateful Gate):** Rejects stateful endpoints (`/v1/files`, `/v1/threads`, `/v1/assistants`, `/v1/vector_stores`, `/v1/batches`, `/v1/responses` with `store: true`/`previous_response_id`) on `pooled_1_to_many` keys with `403`.
- **INV-G5 (PQC TLS):** Inbound & outbound TLS use `rustls` + `aws-lc-rs` preferring `X25519MLKEM768`.

---

## 7. `brainy-meter`, `brainy-notify`, `brainy-api` & `brainy-init` (Layers 2–4)
- **`brainy-meter` (L2):** Drains `meter` outbox with ack cursor into `usage_logs.db`. **INV-M1:** Upstream cost meter (`upstream_meter_events`) is strictly independent of downstream marked-up billing (`downstream_usage_logs`). **INV-M2:** Balance polling is Root-only; CSV exports stream in bounded chunks.
- **`brainy-notify` (L2):** Drains `notify` outbox with cooldown deduplication. **INV-N1:** Low user balance notifies **both** user and immediate parent reseller (`DEC-016`). **INV-N2:** Every outbound webhook URL passes DNS IP validation blocking loopback/RFC1918/link-local/cloud-metadata (`DEC-031`).
- **`brainy-api` (L3, deferred surface):** Stateless HTTP control/portal/storefront edge talking to L2 strictly via `-ctrl.sock`. **INV-A1:** Dynamic per-reseller CORS allowlist + strict server-side subtree isolation; never blocks `brainy-gateway`.
- **`brainy-init` (L4):** Ordered boot (`secrets -> ledger -> router -> meter/notify -> gateway/api`) and graceful `SIGTERM` drain (`gateway/api` drain -> `ledger` WAL checkpoint -> `secrets` zeroize).
