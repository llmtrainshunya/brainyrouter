# brainy-ledger — Module Boot Card (Layer 2)

- **Role:** Deterministic single-writer wallet sequencer, N-level key/account tree, immutable SKU catalog & reseller packaging, scheduled SKU replacements, TTL reservations, vouchers, `BLAKE3` hash-chained ledger, and transactional outbox.
- **Spec:** Read `crates/brainy-ledger/SPEC.md`, `docs/CONTRACTS-AND-INVARIANTS.md` §4, and `docs/UI-API-MAP.md`.
- **Allowed Deps:** `brainy-types` (L0), `brainy-ipc` (L1), `rusqlite` (WAL), `blake3`, minimal `tokio`.
- **Forbidden:** L2 sibling crates, L3 crates, `f32`/`f64` (`#![deny(clippy::float_arithmetic)]`), ORMs, upstream secrets in SQLite.
- **Invariants:**
  - `SUM(ledger_entries.amount_nano) == accounts.balance_nano` + continuous 32-byte `BLAKE3` `entry_hash` chain.
  - Immutable SKU base prices (`base_sell >= buy`), non-negative reseller `%` markups, 1-request grace overdraft on settle, idempotent `request_id`.
  - Writes strictly through single-writer sequencer; reads (`stream_entries`, `outbox.pull`, catalog reads) via concurrent WAL reader.
- **Verify:** `cargo test -p brainy-ledger`
