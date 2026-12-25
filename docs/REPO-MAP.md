# BrainyRouter — Repository Map (`docs/REPO-MAP.md`)

> Single-glance index of every tracked doc, config, migration, provider profile, container, and crate file. Verified 1:1 by `cargo xtask check`.

| Path | Layer | 1-Line Responsibility | Key Contract / Exports |
|---|---|---|---|
| `AGENTS.md` | Doc (T0) | Repo-wide AI agent boot card, layer matrix, commands, rules | `<= 90` lines |
| `decisions.md` | Doc (Ref) | Complete canonical ADR log (`DEC-001`–`DEC-038`) | Product & arch history |
| `features.md` | Doc (Ref) | Unified techno-commercial feature matrix (`v1`/`v1.5`/`v2`/`Skip`) | Scope source of truth |
| `architecture.md` | Doc (Ref) | Container topology, IPC specs, SQLite WAL DDL, RAM budget | System blueprint |
| `docs/REPO-MAP.md` | Doc (T1) | Complete file & crate index (this file) | `<= 110` lines |
| `docs/CONTRACTS-AND-INVARIANTS.md` | Doc (T1) | Design-by-Contract (`PRE`/`POST`/`INV-*`) for all modules | `<= 180` lines |
| `docs/DECISIONS.md` | Doc (T1) | Compact decision index (`DEC-001`..`DEC-038`) & living constraints | `<= 140` lines |
| `docs/TASK-PLAYBOOKS.md` | Doc (T2) | Surgical 3–5 step recipes for recurring modular changes | `<= 100` lines |
| `docs/UI-API-MAP.md` | Doc (Ref) | Admin, Reseller & End-User M3 UI screens mapped to `-ctrl.sock` IPC CRUD | `DEC-037`, `DEC-039` |
| `Cargo.toml` | Config | Cargo workspace root, shared deps & zero-panic/unsafe lints | Single source of truth |
| `Cargo.lock` | Config | Pinned workspace dependency lockfile for hermetic builds | Committed with manifests |
| `.cargo/config.toml` | Config | Defines `cargo xtask` workspace runner alias | Local quality gate |
| `rust-toolchain.toml` | Config | Pinned Rust channel & components (`rustfmt`, `clippy`) | Hermetic toolchain |
| `clippy.toml` | Config | Allows `unwrap`/`expect`/`panic` only inside test modules | Zero-panic prod policy |
| `deny.toml` | Config | Supply-chain ban policy (`ring`, `openssl-sys`, AGPLv3) | `cargo-deny` policy |
| `.gitignore` | Config | Ignore `/target`, SQLite WAL temp files, local secrets/sockets | Repo hygiene |
| `.github/CODEOWNERS` | Config | Module-level review ownership rules | Trunk-based governance |
| `.github/workflows/ci.yml` | CI | Runs `cargo xtask check` & `cargo-deny` on PRs and `main` | Always-green trunk |
| `Containerfile` | Deploy | Multi-stage minimal Docker/Podman image running `brainy-init` | ~40–85 MB RAM target |
| `brainyrouter.def` | Deploy | Rootless Apptainer container definition mirroring `Containerfile` | HPC/Linux rootless deploy |
| `config/providers/openrouter.toml` | Config | OpenRouter capabilities, keepalives, scrub terms, effective-dated prices | `DEC-034`, `DEC-035` |
| `config/providers/tencent_tokenhub.toml` | Config | Tencent TokenHub capabilities, account limits, scrub terms, prices | `DEC-034`, `DEC-035` |
| `migrations/ledger/0001_init.sql` | SQL | Initial `ledger.db` WAL DDL (tree, temporal prices, BLAKE3 chain, outbox) | `DEC-033`, `DEC-035`, `DEC-036` |
| `migrations/ledger/0002_skus_and_reseller_catalog.sql` | SQL | Immutable `skus`, `reseller_sku_catalog`, reseller default markups & access modes | `DEC-035`, `DEC-036`, `DEC-039` |
| `migrations/usage_logs/0001_init.sql` | SQL | Initial `usage_logs.db` WAL DDL (two-sided meters & drift snapshots) | `DEC-008`, `DEC-015` |
| `crates/brainy-types/Cargo.toml` | L0 | Shared pure domain primitives manifest (zero I/O, zero workspace deps) | Inherits workspace lints |
| `crates/brainy-types/AGENTS.md` | L0 (T0) | Local boot card for `brainy-types` | `<= 45` lines |
| `crates/brainy-types/SPEC.md` | L0 (T1) | Exact domain primitive types & rounding spec | `<= 120` lines |
| `crates/brainy-types/src/lib.rs` | L0 | `NanoUsd(i64)`, `RequestId` (UUIDv7), `NodeStatus`/`FallbackMode`/`MappingMode`/`ProviderKind`/`SkuLifecycleStatus` | Zero-float arithmetic |
| `crates/brainy-ipc/Cargo.toml` | L1 | `AF_UNIX` framed JSON RPC & contract types manifest | Depends only on L0 |
| `crates/brainy-ipc/AGENTS.md` | L1 (T0) | Local boot card for `brainy-ipc` | `<= 45` lines |
| `crates/brainy-ipc/SPEC.md` | L1 (T1) | Wire framing (`[u32 len][UTF-8 JSON]`), `v: 1` envelope & RPC spec | `<= 120` lines |
| `crates/brainy-ipc/src/lib.rs` | L1 | Crate root re-exporting envelope, framing, messages, socket client/server | Public IPC surface |
| `crates/brainy-ipc/src/envelope.rs` | L1 | Additive `v: 1` `IpcRequest` / `IpcResponse` / `IpcError` wire structs | Unknown-field tolerant |
| `crates/brainy-ipc/src/framing.rs` | L1 | Async length-prefixed frame reader/writer (`MAX_FRAME_BYTES = 4 MiB`) | Bounded memory guard |
| `crates/brainy-ipc/src/messages.rs` | L1 | Typed hot-path & control CRUD payloads (`ledger.*`, `router.*`, `secrets.*`, `outbox.*`, `meter.*`, `notify.*`) | Canonical module I/O |
| `crates/brainy-ipc/src/transport.rs` | L1 | Minimal `AF_UNIX` bounded-concurrency server & retrying `IpcClient` | Hot-swap resilient |
| `crates/brainy-ipc/tests/contract_golden.rs` | L1 | Golden v1 JSON fixture round-trip & unknown-field forward-compat tests | Anti-drift contract gate |
| `crates/brainy-ipc/tests/fixtures/ipc_v1/preflight_request.json` | L1 | Golden v1 fixture for `ledger.preflight` request | Backward-compat vector |
| `crates/brainy-ipc/tests/fixtures/ipc_v1/route_decision.json` | L1 | Golden v1 fixture for `router.select_route` response | Backward-compat vector |
| `crates/brainy-ipc/tests/fixtures/ipc_v1/upsert_router_sku.json` | L1 | Golden v1 fixture for `router.upsert_sku` request | Backward-compat vector |
| `crates/brainy-secrets/Cargo.toml` | L2 | Post-Quantum `age` (`ML-KEM-768 + X25519`) secret vault manifest | L0 + L1 only |
| `crates/brainy-secrets/AGENTS.md` | L2 (T0) | Local boot card for `brainy-secrets` | `<= 45` lines |
| `crates/brainy-secrets/SPEC.md` | L2 (T1) | PQ encryption, caller-scope ACLs & `Zeroize` contract | `<= 120` lines |
| `crates/brainy-secrets/src/lib.rs` | L2 | `PqSecretStore`, atomic `0600` `.age` I/O, caller-scope ACLs, IPC handlers | `DEC-032` (`INV-S1`–`S3`) |
| `crates/brainy-secrets/src/main.rs` | L2 | Daemon serving `secrets-rt.sock` & `secrets-ctrl.sock` | Graceful shutdown |
| `crates/brainy-ledger/Cargo.toml` | L2 | Single-writer SQLite WAL financial sequencer manifest | Zero-float arithmetic |
| `crates/brainy-ledger/AGENTS.md` | L2 (T0) | Local boot card for `brainy-ledger` | `<= 45` lines |
| `crates/brainy-ledger/SPEC.md` | L2 (T1) | Waterfall billing, immutable SKUs, reseller catalog, vouchers & BLAKE3 chain spec | `<= 120` lines |
| `crates/brainy-ledger/src/catalog.rs` | L2 | Immutable SKU catalog, scheduled cutover notices & reseller packaging/aliasing | `DEC-019`, `DEC-035`, `DEC-036` |
| `crates/brainy-ledger/src/db.rs` | L2 | SQLite WAL pragmas, migration runner (`0001`–`0002`), BLAKE3 chain & verifier | `INV-L1`, `INV-L2` |
| `crates/brainy-ledger/src/lib.rs` | L2 | `LedgerEngine` & `LedgerSequencer`: preflight, settle, refund, vouchers, outbox | `DEC-009`–`DEC-036` |
| `crates/brainy-ledger/src/main.rs` | L2 | Daemon serving `ledger-rt.sock` & `ledger-ctrl.sock` + reservation reaper | Least-privilege sockets |
| `crates/brainy-router/Cargo.toml` | L2 | Declarative provider router & capacity accounting manifest | L0 + L1 only |
| `crates/brainy-router/AGENTS.md` | L2 (T0) | Local boot card for `brainy-router` | `<= 45` lines |
| `crates/brainy-router/SPEC.md` | L2 (T1) | 3-tier fallback, proactive RPM/TPM/RPD shift & `router.explain` spec | `<= 120` lines |
| `crates/brainy-router/QUIRKS.md` | L2 (Ref) | Living log of OpenRouter/TokenHub quirks & incident regressions | `DEC-034` |
| `crates/brainy-router/src/config.rs` | L2 | Two-layer TOML loader, effective-dated price lookup & schedule export | `DEC-034`, `DEC-035` |
| `crates/brainy-router/src/lib.rs` | L2 | `RouterEngine`, `RouterClock`, `SecretFetcher`, breakers & `RouteTrace` | `INV-R1`, `INV-R2` |
| `crates/brainy-router/src/main.rs` | L2 | Daemon serving `router-rt.sock`/`router-ctrl.sock` & initial schedule sync | Zero secrets on disk |
| `crates/brainy-notify/Cargo.toml` | L2 | Async alerting, cooldown dedup & SSRF webhook manifest | L0 + L1 + `rusqlite` |
| `crates/brainy-notify/AGENTS.md` | L2 (T0) | Local boot card for `brainy-notify` | `<= 45` lines |
| `crates/brainy-notify/SPEC.md` | L2 (T1) | SSRF IP validation, dual-recipient low-balance & signed webhook spec | `<= 120` lines |
| `crates/brainy-notify/src/lib.rs` | L2 | `NotifyEngine`, `validate_outbound_ip`, `BLAKE3` webhook sigs, outbox drain | `INV-N1`, `DEC-016` |
| `crates/brainy-notify/src/main.rs` | L2 | Daemon serving `notify-ctrl.sock` & polling ledger `notify` outbox | Graceful shutdown |
| `crates/brainy-meter/Cargo.toml` | L2 | Two-sided metering, subtree analytics & drift checker manifest | L0 + L1 + `rusqlite` |
| `crates/brainy-meter/AGENTS.md` | L2 (T0) | Local boot card for `brainy-meter` | `<= 45` lines |
| `crates/brainy-meter/SPEC.md` | L2 (T1) | Independent upstream/downstream metering, CSV export & drift spec | `<= 120` lines |
| `crates/brainy-meter/src/lib.rs` | L2 | `MeterEngine`, outbox consumer, subtree queries, CSV escape & drift alerts | `INV-M1`, `INV-M2` |
| `crates/brainy-meter/src/main.rs` | L2 | Daemon serving `meter-ctrl.sock` & polling ledger `meter` outbox | Graceful shutdown |
| `crates/brainy-gateway/Cargo.toml` | L3 | OpenAI HTTP/SSE proxy with PQC `rustls` (`aws-lc-rs`) manifest | L0 + L1 normal deps only |
| `crates/brainy-gateway/AGENTS.md` | L3 (T0) | Local boot card for `brainy-gateway` | `<= 45` lines |
| `crates/brainy-gateway/SPEC.md` | L3 (T1) | Data-plane lifecycle, SSE disconnect cancel & white-label scrub spec | `<= 120` lines |
| `crates/brainy-gateway/src/lib.rs` | L3 | `GatewayServer`, PQC TLS connector, SSE streamer, fallback loop, scrubber | `INV-G1`, `INV-G2` |
| `crates/brainy-gateway/src/main.rs` | L3 | Daemon booting PQC TLS, fetching pepper, serving HTTP/SSE until SIGTERM | Bounded concurrency |
| `crates/brainy-gateway/tests/e2e_pipeline.rs` | L3 | Live multi-daemon E2E test (`secrets`+`ledger`+`router`+`gateway`+upstream) | Full tracer-bullet gate |
| `crates/brainy-init/Cargo.toml` | L4 | Minimal PID-1 container process supervisor manifest | Zero unsafe code |
| `crates/brainy-init/AGENTS.md` | L4 (T0) | Local boot card for `brainy-init` | `<= 45` lines |
| `crates/brainy-init/SPEC.md` | L4 (T1) | Ordered boot, socket readiness probes & reverse-order drain spec | `<= 120` lines |
| `crates/brainy-init/src/main.rs` | L4 | PID-1 supervisor booting `secrets..gateway`, backoff respawn, reverse drain | Graceful WAL drain |
| `xtask/Cargo.toml` | L4 | Workspace architectural fitness & anti-drift verification tool manifest | Dev/CI gate |
| `xtask/src/main.rs` | L4 | Enforces doc budgets, repo-map parity, DbC headers, layer DAG, fmt/clippy/test | `cargo xtask check` |
