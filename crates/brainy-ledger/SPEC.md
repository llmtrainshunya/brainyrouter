# brainy-ledger — Module Specification (Layer 2)

## Scope
Owns `ledger.db` (SQLite WAL) and all financial, account-hierarchy, key-tree, pricing-version, voucher, and transactional-outbox invariants. Never touches upstream provider secrets or network I/O.

## Sockets & I/O Contract
- **`ledger-rt.sock` (hot path, used by `brainy-gateway`):**
  - `ledger.preflight` -> unified ancestor `status` check (`401/403` vs `402`), stateful SKU gate, per-key `RPM`/`TPM`/`max_concurrency`/IP/model check, effective-dated rate snapshot at `now_ms`, atomic prepaid waterfall reservation (TTL).
  - `ledger.settle` -> idempotent N-level waterfall settlement (allows 1-request grace overdraft, uses `no_fail` actual route cost when fallback fired), appends `BLAKE3` hash-chained `ledger_entries`, releases concurrency lease, writes `meter` `UsageEvent` + dual-recipient `LowBalanceEvent` (User + Parent Reseller) to `outbox_events` in ONE atomic transaction.
  - `ledger.refund` -> idempotent reservation release & concurrency lease cleanup.
  - `ledger.balance_query` -> key/account balance summary.
- **`ledger-ctrl.sock` (control & extensibility):**
  - `ledger.sync_supply_schedule`, `ledger.credit_external`, `ledger.debit_payout`, `ledger.stream_entries`, `outbox.pull`, `outbox.ack`, `ledger.verify_integrity`.

## Acceptance Tests
- Migration idempotency (run twice cleanly).
- 3-level recursive waterfall (`Root -> Reseller A (+20%) -> Reseller B (+10%) -> User U`): preflight checks all ancestors, settle debits/credits exact `i64` nano-USD, conservation `SUM == balance`, `BLAKE3` hash chain verifies.
- Midnight temporal cutover (`Dec 25 -> Dec 30 23:59:55 in-flight -> Dec 31 00:00:01`): in-flight settles on v1, new request uses v2.
- Crash recovery: expired reservation reaped via `reservation_expired`, late settle remains safe.
- Reseller voucher escrow: mint deducts to escrow, cancel restores, redeem transfers only inside issuer subtree, double-redeem rejected.
- Status vs. balance gate: suspended/revoked returns `403/401` even on `$0` model; low balance returns `402` and triggers dual-recipient (User + Parent Reseller) outbox alert.
