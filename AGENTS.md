# AGENTS.md — Engineering Conventions for BrainyRouter

> Read `decisions.md`, `features.md`, and `architecture.md` before designing or modifying any module. Keep replies and code direct, minimal, and free of unrequested bloat.

---

## 1. Core Principles

1. **Techno-Commercial Mindset:** Every gateway, routing, error, and storage decision has both a technical and a commercial consequence (margins, prepaid solvency, supplier confidentiality, SLA predictability). Never break a commercial invariant for technical convenience.
2. **Modern Yet Minimal (Embedded-First, Cloud-Deployed):** Write every module to run comfortably on a Raspberry Pi / embedded Linux server (low RAM, tiny binaries, bounded queues, zero mandatory external daemons like Redis/Postgres/D-Bus), while scaling cleanly on production VPS/cloud servers.
3. **Unix Philosophy:** Each module owns **one** clear responsibility and communicates exclusively through explicit, versioned, backward-compatible I/O contracts (`brainy-ipc` over Linux `AF_UNIX` Unix Domain Sockets or typed in-process channels).
4. **Clean-Room Rule:** `brainyrouter` is a clean-room implementation. `one-api` and `new-api` (if mounted alongside this repo) are **strictly read-only domain references**—never modify them and never copy code from them (respecting `new-api`'s AGPLv3 license).

---

## 2. Tech Stack & Dependency Discipline

### Backend (Rust Workspace)
- **Async Runtime:** Minimal `tokio` — enable **only** the features each crate genuinely needs (`rt-multi-thread`, `net`, `time`, `sync`, `signal`, `macros` where required). **NEVER** enable `tokio = { features = ["full"] }`.
- **HTTP & TLS:** `hyper` / `axum-core` + `rustls` (`0.23.27+`) using the **`aws-lc-rs` CryptoProvider** (so **Hybrid Post-Quantum TLS 1.3 `X25519MLKEM768`** is enabled and preferred by default). **NEVER** switch `rustls` to `ring` (which lacks ML-KEM).
- **Database:** Raw **`rusqlite`** (SQLite WAL mode: `PRAGMA journal_mode=WAL; synchronous=NORMAL; foreign_keys=ON; busy_timeout=5000;`). **NO heavy ORMs** (`diesel`, `sea-orm`, etc.). All schema changes must be explicit, append-only numbered SQL migrations (`0001_init.sql`, `0002_...sql`).
- **Secrets & Cryptography:**
  - Operator/system secrets live **exclusively** in `brainy-secrets` using **`age` / `rage` PQ** (`ML-KEM-768` + `X25519` + 256-bit `ChaCha20-Poly1305`) file-per-secret storage. **NEVER store plaintext or encrypted upstream keys, Stripe keys, or SMTP credentials in `ledger.db` or `usage_logs.db`.**
  - Always wipe secret buffers from memory on drop (`zeroize`).
  - Passwords MUST use **`Argon2id`**.
  - Downstream Virtual API Keys (`sk-br-...`) and Personal Access Tokens (PATs) MUST be stored as **one-way 256-bit keyed hashes (`BLAKE3-keyed` or `HMAC-SHA256` with pepper from `brainy-secrets`)** + short display prefix only.
  - Internal session tokens MUST use 256-bit symmetric MACs (`HMAC-SHA256` / PASETO v4.local) rather than classical RSA/ECDSA; keep signing algorithm-agile for NIST FIPS 204 `ML-DSA`.

### Frontend (Embedded Static UI)
- **Preact + TypeScript + Tailwind CSS** compiled into a minimal static bundle embedded into `brainy-api` (or output as static assets by `brainy-sitegen`). Avoid heavy React component libraries or large runtime bundles.

---

## 3. Non-Negotiable Architecture Invariants

### Financial & Ledger Safety (`brainy-ledger`)
- **Fixed-Point Integer Arithmetic ONLY:** All money and pricing calculations use **`i64` USD nano-dollars (`1 USD = 1_000_000_000`)** (and `i128` for intermediate multiplication before deterministic rounding). **NEVER use `f32` or `f64`** in wallet, pricing, margin, or settlement math.
- **Single-Writer Sequencer:** All state-mutating wallet, reservation, settlement, voucher, and pricing writes MUST pass through `brainy-ledger`'s single-writer deterministic sequencer actor. Read-heavy queries MUST run on concurrent SQLite WAL reader connections without blocking the write sequencer.
- **Immutable Hash-Chained Double-Entry Ledger:** Never mutate historical ledger rows. Corrections/refunds/expirations append compensating entries. Every mutation MUST carry an idempotency key (`request_id`, UUIDv7) so retries can never double-charge or double-refund, and every `ledger_entries` row MUST compute its 32-byte `BLAKE3` `entry_hash` chaining from the prior `seq` (`DEC-033`).
- **TTL-Bounded Reservations:** Every pre-flight hold creates a `reserved` record with an expiry TTL. Unsettled holds expire cleanly via `RESERVATION_EXPIRED`.
- **Two-Sided Metering:** Upstream cost/raw tokens (`UpstreamSlot`) and downstream billed revenue (`virtual_key_id` + ancestor chain) are **strictly independent**. Never write marked-up downstream prices into upstream cost meters.
- **Prepaid Only & Non-Negative Markup:** Every hop's `sell_price >= buy_price` (`markup_bps >= 0` / `% >= 0`). In-flight requests freeze their price snapshot at request start. Reseller-minted vouchers MUST escrow face value from the reseller's wallet at mint time.
- **Arbitrary Recursive Reseller Depth:** Support arbitrary N-level recursive key/account trees cleanly; enforce strict cycle prevention and a defensive recursion ceiling (`64`), never hardcode a shallow tier count (like 2 or 3).

### Data Plane, Routing & IPC (`brainy-gateway`, `brainy-router`, `brainy-ipc`)
- **No Streaming Over IPC:** Active LLM SSE token streams MUST go directly between client and upstream inside `brainy-gateway`. Only compact JSON control frames cross `AF_UNIX` sockets.
- **Split Runtime vs. Control Sockets:** `brainy-gateway` connects ONLY to runtime sockets (`ledger-rt.sock`, `router-rt.sock`). Administrative mutations live strictly on control sockets (`ledger-ctrl.sock`, `router-ctrl.sock`, `secrets-ctrl.sock`).
- **Transactional Outbox:** Async events (`UsageEvent`, `LowBalanceEvent`, `PriceChangedEvent`, `AuditEvent`) MUST be persisted to the SQLite outbox in the same transaction as the originating mutation and drained with ack cursors—never rely on fire-and-forget sockets for durable billing or alerts.
- **White-Label Proxy Hygiene:** Scrub all upstream provider identifiers ("OpenRouter", "Tencent", raw upstream keys/balances) from downstream HTTP headers and error payloads before responding to clients.
- **Stateful SKU Gate:** `1:Many` keys MUST NEVER access stateful upstream endpoints (`/v1/files`, `/v1/threads`, `/v1/assistants`, `/v1/vector_stores`, `/v1/batches`, `/v1/responses` with `store: true` or `previous_response_id`).
- **End-to-End Tracing & Versioning:** Every ingress request gets a UUIDv7 `request_id` propagated in `X-Brainy-Request-Id`, every IPC envelope (`"v": 1`), every structured JSON log line, and every DB record. IPC JSON payloads must evolve additively (`#[serde(default)]`, ignore unknown fields).

### Security, Backpressure & Lifecycle
- **Bounded Queues Everywhere:** Never use unbounded channels (`unbounded_channel`). Shed excess load fast with `503 Service Unavailable` + `Retry-After`.
- **SSRF Protection:** Any outbound connection to a user/reseller/admin-configured URL (webhooks in `brainy-notify`, custom upstream URLs) MUST validate resolved IPs and reject loopback, RFC1918 private, link-local, and cloud-metadata addresses (`127.0.0.0/8`, `10.0.0.0/8`, `169.254.169.254`, `::1`, etc.).
- **OWASP Auth Compliance:** Enforce all auth, tenant-subtree isolation, CORS origin checks, rate limits, and session revocations strictly on the server. Never log passwords, raw API keys, PATs, or upstream secrets.
- **Graceful Shutdown:** All daemons handle `SIGTERM`/`SIGINT` cleanly—stop accepting new work, drain in-flight streams/settlements up to `drain_timeout`, checkpoint SQLite WAL, and exit 0.

---

## 4. Code Quality & Testing Conventions

- **Dual-Mode Crates:** Every domain module lives in `crates/<name>` as a pure library crate (`lib.rs`) paired with a thin `AF_UNIX` daemon binary (`src/main.rs`) so core logic is fast to unit-test in-process and hot-swappable as an independent process in Docker/Apptainer.
- **Error Handling:** Use explicit typed enums (`thiserror`) inside domain crates and never `.unwrap()` / `.expect()` on untrusted input, network I/O, or IPC messages in production paths.
- **Testing Requirements:**
  - Every financial, pricing, markup-cascade, fallback-mode (`strict`/`auto`/`no_fail`), reservation-expiry, voucher-escrow, and subtree-isolation invariant MUST have deterministic table-driven unit/integration tests.
  - Test `ledger.db` invariants (`SUM(ledger_entries) == account_balances`) after concurrent reservation/settlement/refund/expiry fuzz/table sequences.
  - Test `AF_UNIX` IPC contract round-trips and backward-compatibility (unknown fields ignored).
  - Run `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` before considering any Rust change complete.
