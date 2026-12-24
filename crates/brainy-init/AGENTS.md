# AGENTS.md — `brainy-init` (L4 Container PID-1 Supervisor)

- **Layer:** L4 (process supervisor only; ZERO business logic, ZERO direct library imports of L2/L3 crates).
- **Role:** Minimal Rust PID-1 supervisor for Docker/Podman/Apptainer managing ordered daemon boot (`secrets -> ledger -> router -> notify+meter -> gateway`), socket readiness probes, exponential restart backoff, and reverse-order graceful drain on `SIGTERM`/`SIGINT`.
- **Read Before Editing:** `crates/brainy-init/SPEC.md`, `architecture.md`.
- **Non-Negotiable Rules:**
  - NEVER enable `tokio/full` or `unsafe_code`.
  - ALWAYS stop `brainy-gateway` first and `brainy-ledger` / `brainy-secrets` last on shutdown so SSE drains and SQLite WAL checkpoints cleanly.
- **Verify:** `cargo test -p brainy-init && cargo clippy -p brainy-init --all-targets -- -D warnings`.
