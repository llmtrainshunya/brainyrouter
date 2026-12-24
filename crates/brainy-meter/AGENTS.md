# AGENTS.md — `brainy-meter` (L2 Two-Sided Metering, Analytics & Drift Checker)

- **Layer:** L2 (depends ONLY on L0 `brainy-types`, L1 `brainy-ipc`, and `rusqlite` for `usage_logs.db`; ZERO sibling deps).
- **Role:** Independent two-sided metering database (`usage_logs.db`), transactional outbox consumer (`topic = "meter"`), subtree-scoped analytics & CSV export, and Admin-only upstream balance drift detector (`DEC-008`, `DEC-015`).
- **Read Before Editing:** `crates/brainy-meter/SPEC.md`, `migrations/usage_logs/0001_init.sql`.
- **Non-Negotiable Rules:**
  - ALWAYS keep Upstream Cost (`upstream_meter_events`) strictly independent from Downstream Multi-Hop Revenue (`downstream_usage_logs`) (`INV-M1`).
  - ALWAYS enforce subtree scoping via `ancestor_path LIKE '<prefix>%'` on reseller queries (`INV-M2`).
  - ALWAYS emit drift alerts to `notify-ctrl.sock` when `|drift_nano| > threshold_nano` (Admin-only check).
- **Verify:** `cargo test -p brainy-meter && cargo clippy -p brainy-meter --all-targets -- -D warnings`.
