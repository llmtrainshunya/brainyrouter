# brainy-ledger — Module Specification (Layer 2)

## Scope
Owns `ledger.db` (SQLite WAL, migrations `0001` + `0002`) and all financial, account-hierarchy, key-tree, immutable SKU catalog, reseller packaging (`auto_add_new_skus`, per-SKU markups, Admin-gated `appearance_name`), voucher, and transactional-outbox invariants. Never touches upstream provider secrets or network I/O.

## Sockets & I/O Contract
- **`ledger-rt.sock` (hot path, used by `brainy-gateway`):**
  - `ledger.preflight` -> resolves caller `appearance_name` → canonical `sku_id` (auto-following `replaced_by_sku_id` when `now >= retire_at`), checks ancestor `status` (`401/403` vs `402`), `1:Many`/`1:1` stateful SKU gate, per-key `RPM`/`TPM`/`max_concurrency`/IP/SKU limits, snapshots N-level hop prices (including input+output buy ceilings), and reserves prepaid holds (TTL).
  - `ledger.settle` -> idempotent N-level waterfall settlement (1-request grace overdraft; on `no_fail` fallback applies each reseller's original SKU `%` markup onto the served fallback SKU's base sell price), appends `BLAKE3` hash-chained `ledger_entries`, releases concurrency lease, writes `meter` `UsageEvent` + dual-recipient `LowBalanceEvent` to `outbox_events` atomically.
  - `ledger.refund` -> idempotent reservation release & concurrency lease cleanup.
  - `ledger.balance_query` -> key/account balance summary.
- **`ledger-ctrl.sock` (live Admin/Reseller CRUD & extensibility):**
  - SKU & Catalog CRUD: `ledger.upsert_sku`, `ledger.deprecate_sku`, `ledger.list_skus`, `ledger.get_reseller_settings`, `ledger.update_reseller_settings`, `ledger.upsert_reseller_sku`, `ledger.list_reseller_catalog`.
  - Accounts & Keys CRUD: `ledger.create_account`, `ledger.set_account_status`, `ledger.set_can_alias_models`, `ledger.create_virtual_key`, `ledger.set_virtual_key_status`.
  - Ledger & Extensibility: `ledger.sync_supply_schedule`, `ledger.credit_external`, `ledger.debit_payout`, `ledger.stream_entries`, `outbox.pull`, `outbox.ack`, `ledger.verify_integrity`.

## Acceptance Tests
- Migration `0001 -> 0002` idempotency (fresh DB + upgrade from `0001`, run twice cleanly).
- 3-level recursive waterfall (`Root -> Reseller 1 (+20%) -> Reseller 2 (+10%) -> User`): exact `i64` nano-USD math, `SUM == balance`, `BLAKE3` hash chain verifies.
- SKU immutability & scheduled replacement (`101 -> 103` at `retire_at`): auto-carries forward reseller markups/names, emits white-labeled `sku_price_change_scheduled` notices to resellers & end-users, switches traffic automatically at `now >= retire_at`.
- Reseller catalog rules: `auto_add_new_skus` (auto-add with default markup vs manual opt-in), `can_alias_models` gating + parent appearance-name carry-forward, end-user-only `fallback_mode`.
- Crash recovery, voucher escrow, status vs. balance gate, and `no_fail` original-margin fallback settlement.
