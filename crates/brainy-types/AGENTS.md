# brainy-types — Module Boot Card (Layer 0)

- **Role:** Pure shared domain primitives (`NanoUsd`, `RequestId`, core enums, shared constants).
- **Spec:** Read `crates/brainy-types/SPEC.md` before editing.
- **Allowed Deps:** `serde`, `thiserror`, `uuid` ONLY.
- **Forbidden:** Any workspace crate, I/O, `tokio`, `rusqlite`, HTTP/TLS, `f32`/`f64` math (`#![deny(clippy::float_arithmetic)]`).
- **Invariants:**
  - `1 USD = 1_000_000_000` nano-dollars (`i64`, checked `i128` intermediates).
  - Non-negative markups (`u32` basis points, `10_000 = 100%`).
  - All serde enums use stable `snake_case` wire names.
- **Verify:** `cargo test -p brainy-types`
