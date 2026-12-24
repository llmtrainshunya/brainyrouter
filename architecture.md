# BrainyRouter — System Architecture Blueprint (`architecture.md`)

> Implementation-ready blueprint aligned with `decisions.md` (`DEC-001`–`DEC-032`) and `features.md`.
>
> **Design Targets:** Embedded-first footprint (~40–80 MB total RAM across all processes on Raspberry Pi / ARM64), cloud/VPS-ready throughput, Unix-philosophy single-responsibility modules communicating over Linux `AF_UNIX` Unix Domain Sockets inside a single Docker or Apptainer container, Post-Quantum Cryptography (PQC) enabled by default.

---

## 1. Runtime & Container Topology

All modules run inside one minimal Linux container (Docker or rootless Apptainer) supervised by `brainy-init` (tiny Rust PID-1 supervisor). No `systemd`, no `dbus-daemon`, no Redis, no PostgreSQL required to boot.

```mermaid
flowchart TB
    Internet["AI Clients / OpenAI SDKs"] -->|"HTTPS TLS 1.3 (X25519MLKEM768)"| GW["brainy-gateway\n(Data Plane Edge Proxy)"]
    Web["Browsers / Reseller Static Sites / Stripe"] -->|"HTTPS TLS 1.3 (X25519MLKEM768)"| API["brainy-api\n(Control Plane & Portal API)"]

    subgraph Container["Docker / Apptainer Container — /run/brainyrouter/*.sock"]
        INIT["brainy-init (PID-1 Supervisor)\nOrdered Boot · SIGTERM Drain · Reaping"]

        GW <-->|"ledger-rt.sock\nPreflight / Settle / Refund"| LEDGER["brainy-ledger\n(Single-Writer Sequencer,\nKey Tree, Pricing, Vouchers)"]
        GW <-->|"router-rt.sock\nRoute / Outcome"| ROUTER["brainy-router\n(Pools, Capacity Windows,\nCircuit Breakers, 3-Mode Fallback)"]

        API <-->|"ledger-ctrl.sock\nAdmin/Reseller/User Commands"| LEDGER
        API <-->|"router-ctrl.sock\nPool/Slot Config & Test"| ROUTER
        API <-->|"meter-ctrl.sock\nQueries & Streamed CSV"| METER["brainy-meter\n(2-Sided Usage Logs,\nReconciliation & Drift)"]
        API <-->|"secrets-ctrl.sock\nRotate/Write Scoped Secrets"| SECRETS["brainy-secrets\n(age / rage PQ File Store)"]
        API -.->|"sitegen-ctrl.sock (Later)"| SITEGEN["brainy-sitegen\n(Static Reseller Sites)"]

        ROUTER <-->|"secrets-rt.sock\nupstream/* ONLY"| SECRETS
        API <-->|"secrets-rt.sock\nauth/* & billing/* ONLY"| SECRETS
        NOTIFY["brainy-notify\n(SMTP & SSRF-Safe Webhooks)"] <-->|"secrets-rt.sock\nnotify/* ONLY"| SECRETS

        LEDGER -->|"SQLite Outbox Table\n(Atomic TX)"| OUTBOX[("outbox_events\nin ledger.db")]
        OUTBOX -->|"Drain + Ack Cursor"| METER
        OUTBOX -->|"Drain + Ack Cursor"| NOTIFY
    end

    GW -->|"Direct HTTPS/SSE (X25519MLKEM768)"| UP["OpenRouter / Tencent TokenHub"]
    METER -->|"Admin-Only Balance Poll"| UP
    LEDGER --> LDB[("ledger.db\nSQLite WAL")]
    METER --> UDB[("usage_logs.db\nSQLite WAL")]
    SECRETS --> SDIR[("/var/lib/brainyrouter/secrets/\n*.age (ML-KEM-768 + X25519)")]
```

### Startup & Graceful `SIGTERM` Shutdown Order (`brainy-init`)
1. **Boot order (each waits for target `.sock` health ping):**
   `brainy-secrets` -> `brainy-ledger` -> `brainy-router` -> `brainy-meter` & `brainy-notify` -> `brainy-gateway` & `brainy-api`
2. **Shutdown order (`SIGTERM`/`SIGINT`):**
   1. Signal `brainy-gateway` & `brainy-api` to stop accepting new TCP connections and drain in-flight SSE streams (up to `BRAINY_DRAIN_TIMEOUT_SECS`, default `60s`) so every active request settles cleanly.
   2. Signal `brainy-meter`, `brainy-notify`, `brainy-router` to flush pending acks and exit.
   3. Signal `brainy-ledger` to flush sequencer queue and execute `PRAGMA wal_checkpoint(TRUNCATE)`.
   4. Signal `brainy-secrets` to zeroize in-memory key material and exit.

---

## 2. Cargo Workspace Crate Map (Dual-Mode Unix Modules)

Every module is a **pure Rust library crate** (`crates/<name>/src/lib.rs`) + a **thin `AF_UNIX` daemon binary** (`crates/<name>/src/main.rs`). This gives both fast in-process testing (and optional single-binary Pi builds) AND true multi-process hot-swapping over Unix sockets in Docker/Apptainer.

```text
brainyrouter/
├── Cargo.toml                  # Workspace root
├── decisions.md                # ADRs (DEC-001..DEC-032)
├── features.md                 # Master feature matrix
├── architecture.md             # This blueprint
├── AGENTS.md                   # Engineering rules & invariants
├── migrations/
│   ├── ledger/                 # 0001_init.sql, ...
│   └── usage_logs/             # 0001_init.sql, ...
├── crates/
│   ├── brainy-types/           # Shared domain primitives: NanoUsd(i64), UUIDv7, enums, errors
│   ├── brainy-ipc/             # AF_UNIX framed JSON RPC client/server, envelope v1, retry helper
│   ├── brainy-secrets/         # Lib + bin: age/rage PQ secret store, scoped namespaces, zeroize
│   ├── brainy-ledger/          # Lib + bin: single-writer sequencer, key tree, pricing, vouchers, outbox
│   ├── brainy-router/          # Lib + bin: UpstreamSlot pools, capability profiles, RPM/TPM windows, 3-mode fallback
│   ├── brainy-gateway/         # Lib + bin: OpenAI HTTPS/SSE proxy, disconnect cancel, white-label scrubber
│   ├── brainy-meter/           # Lib + bin: 2-sided usage_logs.db writer, outbox drainer, upstream poller, CSV stream
│   ├── brainy-notify/          # Lib + bin: outbox drainer, SMTP email, SSRF-safe signed webhooks, cooldowns
│   ├── brainy-api/             # Lib + bin: External REST API (deferred surface), JWT/PAT, CORS, Stripe, Preact assets
│   └── brainy-init/            # Minimal Rust PID-1 process supervisor
├── web/                        # Preact + TypeScript + Tailwind console (built later)
├── Containerfile               # Minimal multi-stage Docker / Apptainer build
└── brainyrouter.def            # Apptainer definition file
```

### Module Ownership & Socket Permissions Matrix

| Module | Sockets Exposed | Mode | Who Connects | State Owned |
|---|---|---|---|---|
| `brainy-secrets` | `secrets-rt.sock` (read-only, caller-scoped)<br>`secrets-ctrl.sock` (write/rotate/list) | `0600` | `router` (`upstream/*`), `api` (`auth/*`, `billing/*`), `notify` (`notify/*`) | `/var/lib/brainyrouter/secrets/*.age` |
| `brainy-ledger` | `ledger-rt.sock` (`Preflight`, `Settle`, `Refund`)<br>`ledger-ctrl.sock` (admin/reseller/user CRUD, `TopUp`, `Voucher`, `OutboxDrain`) | `0600` | `gateway` -> `rt`<br>`api`, `meter`, `notify` -> `ctrl` | `ledger.db` (SQLite WAL) + in-memory sequencer |
| `brainy-router` | `router-rt.sock` (`SelectRoute`, `ReportOutcome`)<br>`router-ctrl.sock` (`SlotCRUD`, `PoolCRUD`, `TestSlot`, `CapacitySnapshot`) | `0600` | `gateway` -> `rt`<br>`api` -> `ctrl` | `router.db` (or config table in own SQLite/TOML — zero secrets, only `secret_ref`!) + in-memory sliding windows & circuit breakers |
| `brainy-meter` | `meter-ctrl.sock` (`QueryLogs`, `Analytics`, `StreamCsvExport`, `Reconciliation`) | `0600` | `api` | `usage_logs.db` (SQLite WAL) |
| `brainy-notify` | `notify-ctrl.sock` (`SendAuthEmail`, `WebhookConfig`, `DeliveryStatus`) | `0600` | `api` | Cooldown & retry state (SQLite/memory) |
| `brainy-gateway` | Public TCP `:8080` / `:8443` (AI Data Plane) | HTTPS | AI clients / SDKs | Stateless (in-flight streams only) |
| `brainy-api` | Public TCP `:8081` / `:8444` (Control/Portal API) | HTTPS | Browsers / Reseller Static Sites / Stripe | Stateless (+ tiny public read cache) |

---

## 3. `brainy-ipc` Wire Protocol & Internal I/O Contracts

### Framing & Envelope (`v: 1`)
- **Transport:** Linux `AF_UNIX` stream sockets (`/run/brainyrouter/<name>.sock`) with persistent connection pooling and **length-prefixed UTF-8 JSON** (`[u32 big-endian length][JSON bytes]`, max frame `4 MiB` for standard RPCs; chunked stream frames for CSV exports). *(Also supports CLI newline-JSON debug mode via `brainy-ipc-cli` for Unix inspectability.)*
- **Additive Versioning:** Every envelope carries `"v": 1` and `"request_id"` (UUIDv7). Receivers ignore unknown fields (`serde` default without `deny_unknown_fields`) so modules can upgrade independently.

```json
// Request Envelope
{
  "v": 1,
  "id": 42,
  "request_id": "01949c7a-8b12-7f00-9c1a-4b3e2d1a0001",
  "caller": "brainy-gateway",
  "op": "ledger.preflight",
  "payload": { ... }
}

// Response Envelope
{
  "v": 1,
  "id": 42,
  "request_id": "01949c7a-8b12-7f00-9c1a-4b3e2d1a0001",
  "ok": true,
  "payload": { ... },
  "error": null
}
```

### Core Hot-Path I/O Schemas

#### A. `ledger-rt.sock` (Used by `brainy-gateway`)

1. **`ledger.preflight`**
   - **Input:** `{ key_prefix, key_hash, requested_model, endpoint_kind ("chat"|"embeddings"|"responses_stateless"|"stateful"), client_ip, est_input_tokens, request_id, gateway_instance_id }`
   - **Output (`PreflightPermit`):**
     - On reject: `{ allowed: false, http_status (401|402|403|429), error_code ("key_revoked"|"account_suspended"|"insufficient_balance"|"stateful_not_allowed"|"rate_limit"|"concurrency_limit"), retry_after_sec }`
     - On allow: `{ allowed: true, virtual_key_id, account_id, ancestor_chain: [{ account_id, buy_price_snapshot, sell_price_snapshot }], mapping_mode ("dedicated_1_to_1"|"pooled_1_to_many"), pinned_slot_id?, routing_pool_id?, fallback_mode ("strict"|"auto"|"no_fail"), primary_sell_price_ceiling_nano, max_tokens_cap?, reserved_nano, reservation_ttl_sec, concurrency_lease_id, key_tag_hash }`

2. **`ledger.settle`** *(idempotent on `request_id`)*
   - **Input:** `{ request_id, concurrency_lease_id, upstream_slot_id, provider_kind, upstream_generation_id?, requested_model, served_model, is_fallback, input_tokens, output_tokens, cached_read_tokens, cache_write_tokens, reasoning_tokens, upstream_cost_nano, route_buy_price_nano, ttft_ms, total_ms, disconnected_early }`
   - **Output (`SettleReceipt`):** `{ settled: true, per_hop_charges: [{ account_id, buy_nano, sell_nano, margin_nano, new_balance_nano }], outbox_event_id }`
   - *(Atomically commits double-entry ledger rows + releases concurrency lease + inserts `UsageEvent` and any triggered `LowBalanceEvent` into `outbox_events` in ONE SQLite transaction!)*

3. **`ledger.refund`** *(idempotent on `request_id`)*
   - **Input:** `{ request_id, concurrency_lease_id, reason }`
   - **Output:** `{ refunded: true }`

#### B. `router-rt.sock` (Used by `brainy-gateway`)

1. **`router.select_route`**
   - **Input:** `{ request_id, mapping_mode, pinned_slot_id?, routing_pool_id?, requested_model, fallback_mode ("strict"|"auto"|"no_fail"), max_allowed_buy_price_nano?, excluded_slot_ids[], key_tag_hash, caller_user?, caller_session_id?, caller_prompt_cache_key?, est_tokens }`
   - **Output (`RouteDecision`):**
     - `{ slot_id, provider_kind ("openrouter"|"tencent_tokenhub"|"generic_openai"), target_url, auth_header, extra_headers{}, resolved_upstream_model, served_model_alias, is_fallback, route_buy_input_nano_per_1m, route_buy_output_nano_per_1m, injected_body_fields: { user?, session_id?, prompt_cache_key?, stream_options? }, timeout_ttft_ms }`
     - Or `{ rejected: true, http_status (503|429), error_code }`

2. **`router.report_outcome`**
   - **Input:** `{ slot_id, model, http_status, error_kind?, retry_after_sec?, ttft_ms, total_ms, actual_total_tokens }`
   - **Output:** `{ ack: true }` *(updates sliding-window RPM/TPM/spend trackers & `Retry-After` cooldown circuit breaker)*

#### C. `ledger-ctrl.sock` Extensibility & Integration RPCs (Used by `brainy-api`, `brainy-meter`, `brainy-notify`, and future modules like `brainy-chain`)
1. **`ledger.stream_entries`** *(read-only cursor over SQLite WAL reader)*
   - **Input:** `{ after_seq, limit }`
   - **Output:** `{ entries: [{ seq, request_id, account_id, entry_type, amount_nano, balance_after_nano, counterparty_id, meta_json, entry_hash_hex, created_at }], latest_seq }`
2. **`outbox.pull` / `outbox.ack`** *(independent consumer cursors)*
   - **Input:** `{ consumer_name, topic?, after_seq, limit }` -> **Output:** `{ events: [...] }`
3. **`ledger.credit_external` / `ledger.debit_payout`** *(idempotent on `request_id`)*
   - **Input:** `{ request_id, account_id, amount_nano, source ("stripe"|"razorpay"|"blockchain:..."|"manual"), meta_json }`
   - **Output:** `{ applied: true, seq, entry_hash_hex, new_balance_nano }`

#### D. `secrets-rt.sock` (Used by `brainy-router`, `brainy-api`, `brainy-notify`, and future modules)
- **`secrets.get`**: Input `{ scope, name }` -> checks caller's authorized scope prefix (`upstream/*`, `auth/*`, `billing/*`, `notify/*`, or future `chain/*`) -> decrypts `/var/lib/brainyrouter/secrets/<scope>/<name>.age` using PQ identity -> returns `{ value, version }`.

---

## 4. End-to-End Request Lifecycle (Including Fallback & Disconnect)

```mermaid
sequenceDiagram
    participant C as AI Client
    participant GW as brainy-gateway
    participant LED as brainy-ledger
    participant RTR as brainy-router
    participant UP as OpenRouter / TokenHub
    participant MTR as brainy-meter

    C->>GW: POST /v1/chat/completions (Bearer sk-br-...)
    Note over GW: Generate UUIDv7 request_id<br/>Decompress & check body limit<br/>Hash key (BLAKE3 + pepper)
    GW->>LED: [ledger-rt.sock] ledger.preflight (est_input_tokens)
    Note over LED: Single-writer sequencer:<br/>1. Check ancestor status enums<br/>2. Check RPM/TPM/concurrency<br/>3. Reserve est input nano-USD (TTL)<br/>4. Freeze price snapshot
    LED-->>GW: PreflightPermit (ancestor_chain, fallback_mode, price_ceiling)

    loop Fallback attempts (1 for strict/1:1, up to N for auto/no_fail)
        GW->>RTR: [router-rt.sock] router.select_route (excluded_slots)
        RTR-->>GW: RouteDecision (slot, URL, auth, user/session_id tags)
        GW->>UP: Direct HTTPS POST (X25519MLKEM768 TLS, unbuffered SSE)
        alt Upstream 429 / 5xx before first byte
            UP-->>GW: 429 Retry-After: 5
            GW->>RTR: router.report_outcome (cooldown slot)
            Note over GW: If strict -> abort & refund<br/>If auto -> retry only if next route <= price_ceiling<br/>If no_fail -> retry next healthy route (even pricier)
        else Upstream 200 OK (SSE / JSON)
            UP-->>GW: Stream chunks (direct, zero IPC!)
            GW-->>C: Flush chunks + X-Brainy-Request-Id + X-Brainy-Served-Model
        end
    end

    Note over GW: If client drops mid-stream:<br/>Cancel upstream immediately &<br/>use local streamed-token count
    GW->>RTR: router.report_outcome (actual_tokens, ttft_ms)
    GW->>LED: [ledger-rt.sock] ledger.settle (actual tokens + served_model + slot_id)
    Note over LED: Atomic SQLite WAL TX:<br/>1. Settle N-level waterfall (grace allowed)<br/>2. Append immutable ledger_entries<br/>3. Write UsageEvent + LowBalanceEvent to outbox_events
    LED-->>GW: SettleReceipt
    MTR->>LED: [Async] Drain outbox_events -> write usage_logs.db (2-sided meters)
```

---

## 5. SQLite WAL Schemas (`ledger.db` & `usage_logs.db`)

All timestamps are Unix epoch milliseconds (`INTEGER`, UTC). All monetary values are **`INTEGER` (`i64`) USD nano-dollars (`1 USD = 1_000_000_000`)**.

### Database 1: `ledger.db` (Transactional Financial & Control State)

```sql
-- PRAGMA journal_mode = WAL;
-- PRAGMA synchronous = NORMAL;
-- PRAGMA foreign_keys = ON;

CREATE TABLE schema_migrations (
    version     INTEGER PRIMARY KEY,
    applied_at  INTEGER NOT NULL
);

-- N-level recursive account hierarchy (Root -> Reseller -> Sub-Reseller -> End User)
CREATE TABLE accounts (
    id                      TEXT PRIMARY KEY,              -- UUIDv7
    parent_id               TEXT REFERENCES accounts(id),  -- NULL for Root
    role                    TEXT NOT NULL CHECK (role IN ('root', 'reseller', 'user')),
    email                   TEXT NOT NULL UNIQUE,
    password_hash           TEXT NOT NULL,                 -- Argon2id (never plaintext)
    status                  TEXT NOT NULL CHECK (status IN ('active', 'frozen_funds', 'suspended', 'revoked')),
    balance_nano            INTEGER NOT NULL DEFAULT 0,    -- Cached spendable balance (can dip negative on 1-req grace)
    reserved_nano           INTEGER NOT NULL DEFAULT 0,    -- Active in-flight holds
    escrowed_nano           INTEGER NOT NULL DEFAULT 0,    -- Funds locked in unredeemed reseller vouchers
    low_balance_alert_nano  INTEGER NOT NULL DEFAULT 0,
    can_alias_models        INTEGER NOT NULL DEFAULT 0,    -- Admin-gated reseller model aliasing (DEC-019)
    depth                   INTEGER NOT NULL DEFAULT 0 CHECK (depth <= 64),
    ancestor_path           TEXT NOT NULL,                 -- Materialized path: '/root_id/reseller_a_id/...'
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL
);
CREATE INDEX idx_accounts_parent ON accounts(parent_id);
CREATE INDEX idx_accounts_path ON accounts(ancestor_path);

-- Products (separates Shared 1:Many vs. Dedicated 1:1 Stateful SKU per DEC-005)
CREATE TABLE products (
    id                  TEXT PRIMARY KEY,
    name                TEXT NOT NULL UNIQUE,
    mapping_mode        TEXT NOT NULL CHECK (mapping_mode IN ('pooled_1_to_many', 'dedicated_1_to_1')),
    allows_stateful     INTEGER NOT NULL DEFAULT 0,        -- Only 1 when mapping_mode = 'dedicated_1_to_1'
    allows_child_keys   INTEGER NOT NULL DEFAULT 1,        -- Always 0 when allows_stateful = 1
    default_pool_id     TEXT,                              -- RoutingPool ID (managed by brainy-router)
    created_at          INTEGER NOT NULL
);

-- Recursive Virtual API Keys (NEVER stores plaintext key!)
CREATE TABLE virtual_keys (
    id                  TEXT PRIMARY KEY,
    account_id          TEXT NOT NULL REFERENCES accounts(id),
    parent_key_id       TEXT REFERENCES virtual_keys(id),
    product_id          TEXT NOT NULL REFERENCES products(id),
    key_prefix          TEXT NOT NULL,                     -- e.g. 'sk-br-9a8f' (for display)
    key_hash            BLOB NOT NULL UNIQUE,              -- 32-byte BLAKE3-keyed / HMAC-SHA256 hash
    name                TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('active', 'frozen_funds', 'suspended', 'revoked')),
    fallback_mode       TEXT NOT NULL CHECK (fallback_mode IN ('strict', 'auto', 'no_fail')) DEFAULT 'auto',
    pinned_slot_id      TEXT,                              -- Set only for dedicated_1_to_1
    credit_limit_nano   INTEGER,                           -- NULL = unlimited (bounded by account wallet)
    used_credit_nano    INTEGER NOT NULL DEFAULT 0,
    max_child_keys      INTEGER NOT NULL DEFAULT 0,
    rpm_limit           INTEGER,
    tpm_limit           INTEGER,
    max_concurrency     INTEGER NOT NULL DEFAULT 5,
    max_tokens_cap      INTEGER,
    allowed_models_json TEXT,                              -- NULL = all enabled models
    allowed_ips_json    TEXT,
    expires_at          INTEGER,
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL
);
CREATE INDEX idx_vkeys_account ON virtual_keys(account_id);
CREATE INDEX idx_vkeys_parent ON virtual_keys(parent_key_id);

-- Canonical Model Catalog (Lifecycle & SKU Retirement ready per DEC-036; prices live in model_price_versions)
CREATE TABLE models (
    id                  TEXT PRIMARY KEY,                  -- Canonical ID e.g. 'deepseek-v3.2', 'claude-sonnet-4'
    display_name        TEXT NOT NULL,
    lifecycle_status    TEXT NOT NULL CHECK (lifecycle_status IN ('active', 'deprecated', 'retired')) DEFAULT 'active',
    replaced_by_id      TEXT REFERENCES models(id),        -- Auto-migration target SKU (DEC-036)
    retire_at           INTEGER,                           -- Optional UTC ms when old SKU auto-migrates
    capabilities_json   TEXT,                              -- { vision, tools, reasoning, max_context }
    enabled             INTEGER NOT NULL DEFAULT 1,
    updated_at          INTEGER NOT NULL
);

-- Immutable Effective-Dated Supply Price Schedule (SCD Type 2, pushed from brainy-router per DEC-035)
CREATE TABLE model_price_versions (
    id                          TEXT PRIMARY KEY,          -- UUIDv7 price_version_id stamped on every request
    model_id                    TEXT NOT NULL REFERENCES models(id),
    provider_kind               TEXT NOT NULL,             -- 'openrouter' | 'tencent_tokenhub' | 'generic_openai'
    is_primary_route            INTEGER NOT NULL DEFAULT 0,
    provider_currency           TEXT NOT NULL DEFAULT 'USD',
    seller_currency             TEXT NOT NULL DEFAULT 'USD',
    manual_fx_rate_micros       INTEGER NOT NULL DEFAULT 1000000, -- 1.000000 (manual FX per DEC-012)
    base_input_nano_per_1m      INTEGER NOT NULL CHECK (base_input_nano_per_1m >= 0),
    base_output_nano_per_1m     INTEGER NOT NULL CHECK (base_output_nano_per_1m >= 0),
    cache_read_ratio_bps        INTEGER NOT NULL DEFAULT 1000,    -- 0.10x (10000 = 1.0x)
    cache_write_ratio_bps       INTEGER NOT NULL DEFAULT 12500,   -- 1.25x
    reasoning_output_ratio_bps  INTEGER NOT NULL DEFAULT 10000,   -- 1.00x
    context_tiers_json          TEXT,                      -- Optional [{ threshold_tokens, input_mult_bps, output_mult_bps }]
    effective_from              INTEGER NOT NULL,          -- UTC epoch ms (supports scheduled future cutovers!)
    effective_until             INTEGER,                   -- NULL = open-ended; set when superseded
    created_at                  INTEGER NOT NULL
);
CREATE INDEX idx_price_ver_lookup ON model_price_versions(model_id, provider_kind, effective_from);

-- Immutable Effective-Dated Per-Reseller Markup Versions (enforces >= 0% margin per DEC-011, DEC-035)
CREATE TABLE reseller_markup_versions (
    id                  TEXT PRIMARY KEY,                  -- UUIDv7 markup_version_id
    account_id          TEXT NOT NULL REFERENCES accounts(id),
    model_id            TEXT NOT NULL,                     -- Specific model_id OR '*' default fallback
    input_markup_bps    INTEGER NOT NULL CHECK (input_markup_bps >= 0),   -- e.g. 2000 = +20.00%
    output_markup_bps   INTEGER NOT NULL CHECK (output_markup_bps >= 0),
    effective_from      INTEGER NOT NULL,
    effective_until     INTEGER,                           -- NULL = active/open-ended
    created_at          INTEGER NOT NULL
);
CREATE INDEX idx_markup_ver_lookup ON reseller_markup_versions(account_id, model_id, effective_from);

-- Model Aliases (Root default; reseller only if accounts.can_alias_models = 1)
CREATE TABLE model_aliases (
    owner_account_id    TEXT NOT NULL REFERENCES accounts(id),
    alias_name          TEXT NOT NULL,
    target_model_id     TEXT NOT NULL REFERENCES models(id),
    PRIMARY KEY (owner_account_id, alias_name)
);

-- First-Class TTL-Bounded In-Flight Reservations (Crash Recovery per DEC-025)
CREATE TABLE reservations (
    request_id          TEXT PRIMARY KEY,                  -- UUIDv7 idempotency nonce
    virtual_key_id      TEXT NOT NULL REFERENCES virtual_keys(id),
    gateway_instance_id TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('reserved', 'settled', 'refunded', 'expired')),
    reserved_chain_json TEXT NOT NULL,                     -- [{ account_id, reserved_nano }]
    price_snapshot_json TEXT NOT NULL,                     -- Frozen per-hop buy/sell prices at request start
    expires_at          INTEGER NOT NULL,
    created_at          INTEGER NOT NULL,
    finalized_at        INTEGER
);
CREATE INDEX idx_reservations_expiry ON reservations(status, expires_at);

-- Immutable Hash-Chained Double-Entry Financial Ledger (NEVER UPDATED OR DELETED)
CREATE TABLE ledger_entries (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT, -- Strict sequencer monotonic order
    request_id          TEXT NOT NULL,                     -- Idempotency / correlation UUIDv7
    account_id          TEXT NOT NULL REFERENCES accounts(id),
    entry_type          TEXT NOT NULL CHECK (entry_type IN (
                            'topup_external', 'topup_manual', 'payout_external',
                            'voucher_escrow', 'voucher_cancel', 'voucher_redeem',
                            'usage_debit', 'reseller_margin_credit',
                            'reservation_expired', 'admin_adjustment'
                        )),
    amount_nano         INTEGER NOT NULL,                  -- Signed (+ credit / - debit)
    balance_after_nano  INTEGER NOT NULL,
    counterparty_id     TEXT,                              -- Parent/child account or voucher_id
    meta_json           TEXT,                              -- Source ('stripe', 'blockchain:...'), model, tokens, hop breakdown
    entry_hash          BLOB NOT NULL,                     -- 32-byte BLAKE3(prev_hash || seq || request_id || account_id || entry_type || amount_nano || balance_after_nano || created_at)
    created_at          INTEGER NOT NULL
);
CREATE INDEX idx_ledger_account_seq ON ledger_entries(account_id, seq);
CREATE INDEX idx_ledger_request ON ledger_entries(request_id);

-- Prepaid Vouchers / Redemption Codes (Escrow-Backed per DEC-017)
CREATE TABLE vouchers (
    id                  TEXT PRIMARY KEY,
    code_hash           BLOB NOT NULL UNIQUE,              -- One-way hash of redemption code
    code_prefix         TEXT NOT NULL,
    issuer_account_id   TEXT NOT NULL REFERENCES accounts(id),
    scope_subtree_root  TEXT,                              -- NULL for Root vouchers; issuer_account_id for reseller vouchers
    amount_nano         INTEGER NOT NULL CHECK (amount_nano > 0),
    status              TEXT NOT NULL CHECK (status IN ('active', 'redeemed', 'cancelled', 'expired')),
    redeemed_by_id      TEXT REFERENCES accounts(id),
    expires_at          INTEGER,
    created_at          INTEGER NOT NULL,
    redeemed_at         INTEGER
);

-- Transactional Outbox for brainy-meter, brainy-notify & future consumers (DEC-026, DEC-033)
CREATE TABLE outbox_events (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    topic               TEXT NOT NULL,                     -- Open topic string: 'meter', 'notify', 'audit', 'ledger', etc.
    event_type          TEXT NOT NULL,
    request_id          TEXT NOT NULL,
    payload_json        TEXT NOT NULL,
    created_at          INTEGER NOT NULL
);
CREATE INDEX idx_outbox_topic_seq ON outbox_events(topic, seq);

CREATE TABLE outbox_cursors (
    consumer_name       TEXT PRIMARY KEY,                  -- 'brainy-meter', 'brainy-notify', future 'brainy-chain'
    last_acked_seq      INTEGER NOT NULL DEFAULT 0,
    updated_at          INTEGER NOT NULL
);
```

---

### Database 2: `usage_logs.db` (High-Volume Two-Sided Metering & Analytics)

Separated so high-volume logs can be archived, rotated, or swapped to ClickHouse/PostgreSQL later without touching `ledger.db`.

```sql
-- Side 1: Independent Upstream Meter (True Supplier Cost — Admin/Root Reconciliation)
CREATE TABLE upstream_meter_events (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id              TEXT NOT NULL UNIQUE,
    upstream_slot_id        TEXT NOT NULL,
    provider_kind           TEXT NOT NULL,                 -- 'openrouter' | 'tencent_tokenhub' | 'generic_openai'
    upstream_model          TEXT NOT NULL,
    upstream_generation_id  TEXT,                          -- e.g. OpenRouter generation ID for async cost verify
    input_tokens            INTEGER NOT NULL DEFAULT 0,
    output_tokens           INTEGER NOT NULL DEFAULT 0,
    cached_read_tokens      INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens      INTEGER NOT NULL DEFAULT 0,
    reasoning_tokens        INTEGER NOT NULL DEFAULT 0,
    upstream_cost_nano      INTEGER NOT NULL,              -- True upstream cost (NEVER marked-up user price!)
    upstream_reported_nano  INTEGER,                       -- Optional verified cost returned by upstream API
    http_status             INTEGER NOT NULL,
    ttft_ms                 INTEGER,
    total_ms                INTEGER,
    disconnected_early      INTEGER NOT NULL DEFAULT 0,
    created_at              INTEGER NOT NULL
);
CREATE INDEX idx_up_meter_slot_time ON upstream_meter_events(upstream_slot_id, created_at);

-- Side 2: Downstream Multi-Hop Usage Log (Subtree-Scoped Customer & Reseller Analytics)
CREATE TABLE downstream_usage_logs (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id              TEXT NOT NULL,
    account_id              TEXT NOT NULL,                 -- End-user or reseller node in the waterfall
    ancestor_path           TEXT NOT NULL,                 -- Fast subtree filtering: LIKE '/reseller_id/%'
    virtual_key_id          TEXT NOT NULL,
    requested_model         TEXT NOT NULL,
    served_model            TEXT NOT NULL,
    fallback_mode           TEXT NOT NULL,
    is_fallback             INTEGER NOT NULL DEFAULT 0,
    input_tokens            INTEGER NOT NULL DEFAULT 0,
    output_tokens           INTEGER NOT NULL DEFAULT 0,
    cached_read_tokens      INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens      INTEGER NOT NULL DEFAULT 0,
    reasoning_tokens        INTEGER NOT NULL DEFAULT 0,
    buy_cost_nano           INTEGER NOT NULL,
    sell_price_nano         INTEGER NOT NULL,
    margin_nano             INTEGER NOT NULL,
    ttft_ms                 INTEGER,
    total_ms                INTEGER,
    created_at              INTEGER NOT NULL
);
CREATE INDEX idx_down_logs_account_time ON downstream_usage_logs(account_id, created_at);
CREATE INDEX idx_down_logs_path_time ON downstream_usage_logs(ancestor_path, created_at);
CREATE INDEX idx_down_logs_request ON downstream_usage_logs(request_id);

-- Admin-Only Upstream Balance Polling Snapshots (Drift Detection per DEC-019)
CREATE TABLE upstream_balance_snapshots (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    upstream_slot_id            TEXT NOT NULL,
    provider_reported_nano      INTEGER NOT NULL,
    internal_metered_delta_nano INTEGER NOT NULL,
    drift_nano                  INTEGER NOT NULL,
    polled_at                   INTEGER NOT NULL
);
```

---

## 6. Embedded Resource Budget (Raspberry Pi Target vs. Cloud VPS)

| Process | Idle RAM | Under 500 Active SSE Streams | Primary Workload |
|---|---|---|---|
| `brainy-init` | ~1 MB | ~1 MB | PID-1 signal/reaper |
| `brainy-secrets` | ~3 MB | ~4 MB | On-demand `age` PQ decrypt + `zeroize` |
| `brainy-ledger` | ~8 MB | ~18 MB | Single-writer sequencer + WAL readers |
| `brainy-router` | ~5 MB | ~10 MB | Sliding-window RPM/TPM + circuit breakers |
| `brainy-gateway` | ~6 MB | ~25 MB | Direct HTTPS/SSE streaming (`rustls` + `aws-lc-rs`) |
| `brainy-meter` | ~5 MB | ~10 MB | Outbox drain + `usage_logs.db` batch writes |
| `brainy-notify` | ~3 MB | ~5 MB | SMTP + SSRF-guarded webhooks |
| `brainy-api` | ~6 MB | ~12 MB | Stateless REST API + Preact static assets |
| **Total Container** | **~37 MB** | **~85 MB** | Fits easily on 512 MB Pi; scales to tens of thousands of streams on cloud VPS |
