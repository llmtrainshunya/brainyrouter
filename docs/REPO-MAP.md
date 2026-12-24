# BrainyRouter — Repository Map (`docs/REPO-MAP.md`)

> Single-glance index of every tracked doc, config, crate, migration, and fixture. Mechanically verified by `cargo xtask check` (missing or stale paths fail CI).

## Root Docs & Governance

| Path | Layer | 1-Line Responsibility | Key Contract / Role |
|---|---|---|---|
| `AGENTS.md` | Doc (T0) | Repo-wide AI agent boot card, layer matrix, commands, rules | `<= 90` lines |
| `decisions.md` | Doc (Ref) | Complete canonical ADR log (`DEC-001`–`DEC-033`) | Product & arch history |
| `features.md` | Doc (Ref) | Unified techno-commercial feature matrix (`v1`/`v1.5`/`v2`/`Skip`) | Scope source of truth |
| `architecture.md` | Doc (Ref) | Full container topology, IPC specs, SQLite WAL DDL, RAM budget | System blueprint |
| `docs/REPO-MAP.md` | Doc (T1) | Complete file & crate index (this file) | `<= 110` lines |
| `docs/CONTRACTS-AND-INVARIANTS.md` | Doc (T1) | Design-by-Contract (`PRE`/`POST`/`INV-*`) for all modules | `<= 180` lines |
| `docs/DECISIONS.md` | Doc (T1) | Compact decision index (`DEC-001`..`DEC-033`) & living constraints | `<= 140` lines |
| `docs/TASK-PLAYBOOKS.md` | Doc (T2) | Surgical 3–5 step recipes for recurring modular changes | `<= 100` lines |

## Workspace Config, Supply Chain & CI

| Path | Layer | 1-Line Responsibility | Key Contract / Role |
|---|---|---|---|
| `Cargo.toml` | Config | Cargo workspace root, shared `[workspace.dependencies]` & `[workspace.lints]` | Single source of truth |
| `Cargo.lock` | Config | Pinned workspace dependency lockfile for hermetic builds | Committed with manifest diffs |
| `.cargo/config.toml` | Config | Defines `cargo xtask` workspace runner alias | Local quality gate |
| `rust-toolchain.toml` | Config | Pinned Rust channel & components (`rustfmt`, `clippy`) | Hermetic toolchain |
| `clippy.toml` | Config | Allows `unwrap`/`expect`/`panic` only inside test modules | Zero-panic prod policy |
| `deny.toml` | Config | Supply-chain ban policy (`ring`, `openssl-sys`, AGPLv3, advisories) | `cargo-deny` policy |
| `.gitignore` | Config | Ignore `/target`, SQLite WAL temp files, local secrets/sockets | Repo hygiene |
| `.github/CODEOWNERS` | Config | Module-level review ownership rules | Trunk-based governance |
| `.github/workflows/ci.yml` | CI | Runs `cargo xtask check` & `cargo-deny` on PRs and `main` | Always-green trunk |

## Crates (Layered Modular Workspace)

| Path | Layer | 1-Line Responsibility | Key Contract / Exports |
|---|---|---|---|
| `crates/brainy-types/Cargo.toml` | L0 | Shared pure domain primitives manifest (zero I/O, zero workspace deps) | Inherits workspace lints |
| `crates/brainy-types/AGENTS.md` | L0 (T0) | Local boot card for `brainy-types` | `<= 45` lines |
| `crates/brainy-types/SPEC.md` | L0 (T1) | Exact domain primitive types & rounding spec | `<= 120` lines |
| `crates/brainy-types/src/lib.rs` | L0 | `NanoUsd(i64)`, `RequestId` (UUIDv7), enums (`NodeStatus`, `FallbackMode`, `MappingMode`, `ProviderKind`) | Zero-float arithmetic |
| `crates/brainy-ipc/Cargo.toml` | L1 | `AF_UNIX` framed JSON RPC & contract types manifest | Depends only on L0 |
| `crates/brainy-ipc/AGENTS.md` | L1 (T0) | Local boot card for `brainy-ipc` | `<= 45` lines |
| `crates/brainy-ipc/SPEC.md` | L1 (T1) | Wire framing (`[u32 len][UTF-8 JSON]`), `v: 1` envelope & RPC contract spec | `<= 120` lines |
| `crates/brainy-ipc/src/lib.rs` | L1 | Crate root re-exporting envelope, framing, messages, and socket client/server | Public IPC surface |
| `crates/brainy-ipc/src/envelope.rs` | L1 | Additive `v: 1` `IpcRequest` / `IpcResponse` / `IpcError` wire structs | Unknown-field tolerant |
| `crates/brainy-ipc/src/framing.rs` | L1 | Async length-prefixed frame reader/writer (`MAX_FRAME_BYTES = 4 MiB`) | Bounded memory guard |
| `crates/brainy-ipc/src/messages.rs` | L1 | Typed hot-path & extensibility payloads (`ledger.*`, `router.*`, `secrets.*`, `outbox.*`) | Canonical module I/O |
| `crates/brainy-ipc/src/transport.rs` | L1 | Minimal `AF_UNIX` server/client transport with bounded `ECONNREFUSED` retry | Hot-swap resilient |
| `crates/brainy-ipc/tests/contract_golden.rs` | L1 | Golden v1 JSON fixture round-trip & unknown-field forward-compat tests | Anti-drift contract gate |
| `crates/brainy-ipc/tests/fixtures/ipc_v1/preflight_request.json` | L1 | Golden v1 fixture for `ledger.preflight` request | Backward-compat vector |
| `crates/brainy-ipc/tests/fixtures/ipc_v1/route_decision.json` | L1 | Golden v1 fixture for `router.select_route` response | Backward-compat vector |
| `xtask/Cargo.toml` | L4 | Workspace architectural fitness & anti-drift verification tool manifest | Dev/CI gate |
| `xtask/src/main.rs` | L4 | Runs layer-graph, forbidden-dep, DbC-header, repo-map, doc-budget, fmt, clippy, test checks | `cargo xtask check` |
