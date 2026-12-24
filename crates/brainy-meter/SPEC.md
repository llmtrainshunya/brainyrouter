# SPEC.md — `brainy-meter`

## Purpose & Boundaries
- Owns `usage_logs.db` (separate SQLite WAL file from `ledger.db` so analytical queries never contend with financial transactions).
- Drains `topic = "meter"` from `ledger-ctrl.sock` (`outbox.pull` / `outbox.ack`) idempotently (`UNIQUE(request_id)` / `UNIQUE(request_id, account_id)`).
- Serves `meter-ctrl.sock` (`meter.query_summary`, `meter.export_csv`, `meter.record_balance_snapshot`).

## Core Contracts
1. **Two-Sided Independence (`INV-M1`):**
   - `upstream_meter_events` records exact tokens and raw upstream buy cost per `(request_id, upstream_slot_id)`.
   - `downstream_usage_logs` records per-hop `(buy_cost_nano, sell_price_nano, margin_nano)` with `ancestor_path` for every account in the N-level reseller chain.
2. **Subtree Isolation (`INV-M2`):**
   - Queries filtered by `ancestor_prefix` (e.g., `"/root/res_a/"`) MUST return rows strictly within that reseller's subtree and NEVER leak sibling or parent records.
3. **Upstream Balance Drift Reconciliation (`DEC-015`):**
   - `record_upstream_balance_snapshot(slot_id, opening_balance_nano, reported_balance_nano, drift_threshold_nano)` compares `(opening_balance_nano - SUM(upstream_cost_nano))` against provider-reported balance, persists a snapshot, and returns a `DriftAlert` (dispatched to `notify-ctrl.sock`) whenever `|drift_nano| > drift_threshold_nano`.
4. **CSV Export:**
   - Generates deterministic, CSV-injection-safe usage export rows scoped to `account_id` or `ancestor_prefix`.
