# AGENTS.md — BrainyRouter Boot Card (Tier 0)

> **Frugal Context Protocol:** NEVER ingest the whole repo. Follow the **Task Router** below and read `<crate>/AGENTS.md` + `<crate>/SPEC.md` before touching code. Open only the 1–3 source files you edit. If any doc disagrees with code or tests, fix the doc in the same commit.

## Layer Matrix & Strict Boundaries (Mechanically Enforced by `cargo xtask check`)

| Layer | Crates | Allowed Normal Dependencies | Forbidden |
|---|---|---|---|
| **L0** | `brainy-types` | std + minimal `serde`/`thiserror`/`uuid` | Any workspace crate, I/O, `tokio`, `rusqlite`, `f32`/`f64` money |
| **L1** | `brainy-ipc` | L0 (`brainy-types`) + minimal `tokio` (`net`,`io-util`,`time`) | L2/L3/L4 crates, `rusqlite`, HTTP/TLS crates |
| **L2** | `brainy-secrets`, `brainy-ledger`, `brainy-router`, `brainy-meter`, `brainy-notify` | L0, L1 only (**zero sibling edges** between L2 crates!) | Upward or sibling edges; `rusqlite` outside `ledger`/`meter`/`notify` |
| **L3** | `brainy-gateway`, `brainy-api`, `brainy-sitegen` | L0, L1 only (runtime calls strictly over `AF_UNIX` IPC!) | Direct L2 library calls in daemon paths, `rusqlite`, `ring` |
| **L4** | `brainy-init`, `xtask` | Process supervisor / workspace verification tooling | Production runtime logic |

- **Read-Only References:** Adjacent `../one-api` and `../new-api` are strictly read-only domain references. Never modify them or copy AGPLv3/external code.
- **Data Plane vs. Control Plane:** `brainy-gateway` connects ONLY to `-rt.sock` (`ledger-rt.sock`, `router-rt.sock`); admin mutations live strictly on `-ctrl.sock`.

## Task Router (Read These First)

| Task Type | Read First (< 2,500 tokens total) | Target Files |
|---|---|---|
| Locate any crate/file/migration | `docs/REPO-MAP.md` | Listed module files |
| Check PRE/POST/INV-* contracts | `docs/CONTRACTS-AND-INVARIANTS.md` | `crates/<mod>/src/*` |
| Check architecture / ADRs / constraints | `docs/DECISIONS.md` (full rationale: `decisions.md`, `architecture.md`, `features.md`) | — |
| Add module, IPC op, SQL migration, provider | `docs/TASK-PLAYBOOKS.md` | Per playbook steps |
| Work inside a specific module | `crates/<mod>/AGENTS.md`, `crates/<mod>/SPEC.md` | `crates/<mod>/src/*` |

## Exact Verification Commands

```bash
cargo xtask check                                       # Full quality + anti-drift + layer + doc-budget gate
cargo test -p <crate>                                   # Fast isolated single-module test suite
cargo fmt --check                                       # Formatting verification
cargo clippy --workspace --all-targets -- -D warnings   # Zero-warning lint gate
```

## Non-Negotiable Rules & Trapdoors

1. **Modern Yet Minimal (Embedded-First):** Target Raspberry Pi RAM (~40–85 MB total container) while deploying to VPS/cloud. **NEVER** enable `tokio` `full` feature, heavy ORMs (`diesel`/`sea-orm`), or require Redis/Postgres/D-Bus.
2. **PQC & Secret Hygiene (`DEC-032`):**
   - TLS MUST use `rustls` + **`aws-lc-rs`** (`X25519MLKEM768` preferred). **`ring` and `openssl-sys` are BANNED.**
   - Operator/upstream/Stripe/SMTP secrets live **exclusively** in `brainy-secrets` (`age`/`rage` PQ files) and wipe memory via `zeroize`. **Zero secrets in SQLite.**
   - Passwords = `Argon2id`; Virtual Keys & PATs = one-way 256-bit `BLAKE3-keyed`/`HMAC-SHA256` + short prefix only. Never log secrets.
3. **Financial & Ledger Invariants (`brainy-ledger`):**
   - **Fixed-point `i64` USD nano-dollars ONLY** (`1 USD = 1_000_000_000`; `i128` intermediates). `float_arithmetic = "deny"` in `brainy-ledger`.
   - Single-writer sequencer for writes; WAL concurrent readers for reads; TTL-bounded reservations; immutable **`BLAKE3` hash-chained** `ledger_entries` (`DEC-033`); non-negative `%` markups; prepaid-only waterfall; arbitrary N-level recursion (cycle check + guard `64`); independent two-sided metering.
4. **Data Plane & Reliability:**
   - **NEVER stream SSE tokens over IPC.** Only compact framed JSON (`v: 1`, UUIDv7 `request_id`) crosses `AF_UNIX`.
   - Persist async events (`meter`/`notify`/`audit`/`ledger`) in SQLite transactional outbox (`DEC-026`).
   - Strictly bounded queues everywhere (`503` + `Retry-After` on overload); SSRF IP validation on outbound URLs; white-label error/header scrubbing; stateful endpoints blocked on `1:Many` keys.
5. **Code Discipline:** `#![forbid(unsafe_code)]`; no `.unwrap()`/`.expect()` in production paths; every core logic file starts with a 6–8 line `// AI Context & Invariants` header; preserve meaningful comments; trunk-based small green merges.
