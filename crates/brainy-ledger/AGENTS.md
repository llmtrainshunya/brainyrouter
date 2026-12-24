# brainy-ledger — Module Boot Card (Layer 2)

- **Role:** Deterministic single-writer wallet sequencer, N-level key/account tree, effective-dated pricing, TTL reservations, escrowed vouchers, `BLAKE3` hash-chained ledger, and transactional outbox.
- **Spec:** Read `crates/brainy-ledger/SPEC.md` and `docs/CONTRACTS-AND-INVARIANTS.md` §4.
- **Allowed Deps:** `brainy-types` (L0), `brainy-ipc` (L1), `rusqlite` (WAL), `blake3`, minimal `tokio`.
- **Forbidden:** L2 sibling crates, L3 crates, `f32`/`f64` (`#![deny(clippy::float_arithmetic)]`), ORMs, upstream secrets in SQLite.
- **Invariants:**
  - `SUM(ledger_entries.amount_nano) == accounts.balance_nano` + continuous 32-byte `BLAKE3` `entry_hash` chain.
  - Strictly prepaid waterfall (`sell >= buy`), 1-request grace overdraft on settle, idempotent `request_id`.
  - Writes strictly through single-writer sequencer; reads (`stream_entries`, `outbox.pull`) via concurrent WAL reader.
- **Verify:** `cargo test -p brainy-ledger`
