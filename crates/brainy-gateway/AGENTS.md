# AGENTS.md — `brainy-gateway` (L3 Data Plane)

- **Layer:** L3 (normal dependencies ONLY on L0 `brainy-types` and L1 `brainy-ipc`; ZERO direct L2 deps, ZERO `rusqlite`, ZERO `ring`/`openssl-sys`).
- **Role:** Pure OpenAI-compatible HTTP/SSE data-plane proxy connecting strictly to `ledger-rt.sock`, `router-rt.sock`, and `secrets-rt.sock` (startup pepper only), plus direct client <-> upstream HTTPS/SSE over PQC `rustls` (`aws-lc-rs`, `X25519MLKEM768`).
- **Read Before Editing:** `crates/brainy-gateway/SPEC.md`, `docs/CONTRACTS-AND-INVARIANTS.md`.
- **Non-Negotiable Rules:**
  - NEVER stream SSE tokens over `AF_UNIX` IPC (`INV-G1`).
  - NEVER connect to `*-ctrl.sock` sockets (`INV-G2`).
  - ALWAYS scrub upstream provider names/errors (`scrub_terms`) and stamp `X-Brainy-Request-Id` / `X-Brainy-Served-Model` (`DEC-028`).
  - ALWAYS cancel upstream streams immediately on client disconnect and settle via local streamed-token counter when final `usage` chunk is absent (`DEC-006`).
  - ALWAYS enforce `MAX_REQUEST_BODY_BYTES` and bounded active stream concurrency (`503` + `Retry-After`).
- **Verify:** `cargo test -p brainy-gateway && cargo clippy -p brainy-gateway --all-targets -- -D warnings`.
