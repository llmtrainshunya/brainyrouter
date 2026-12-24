# brainy-ipc — Module Boot Card (Layer 1)

- **Role:** `AF_UNIX` length-prefixed JSON wire protocol, `v: 1` envelope, and canonical inter-module I/O payloads.
- **Spec:** Read `crates/brainy-ipc/SPEC.md` and `docs/CONTRACTS-AND-INVARIANTS.md` §2 before editing.
- **Allowed Deps:** `brainy-types` (L0), `serde`, `serde_json`, `thiserror`, minimal `tokio` (`net`, `io-util`, `time`).
- **Forbidden:** L2/L3/L4 crates, `rusqlite`, HTTP/TLS crates, `tokio/full`, streaming raw LLM SSE over IPC.
- **Invariants:**
  - `IPC_PROTOCOL_VERSION = 1`; all payload structs ignore unknown JSON fields & add new fields with `#[serde(default)]`.
  - Reject frames `> MAX_FRAME_BYTES` (4 MiB) before heap allocation.
  - Bounded `ECONNREFUSED` client retry (`<= 200ms` total) for zero-drop peer hot-swaps.
- **Verify:** `cargo test -p brainy-ipc`
