# AGENTS.md — `brainy-notify` (L2 Async Alerting & Webhook Dispatcher)

- **Layer:** L2 (depends ONLY on L0 `brainy-types`, L1 `brainy-ipc`, and `rusqlite` for cooldown dedup state; ZERO sibling deps).
- **Role:** Pulls `notify` events from `ledger-ctrl.sock` (`outbox.pull`/`outbox.ack`), serves `notify-ctrl.sock` (`notify.dispatch`), enforces cooldown deduplication, routes dual-recipient low-balance alerts (`DEC-016`), and validates every outbound webhook IP against SSRF (`DEC-031`).
- **Read Before Editing:** `crates/brainy-notify/SPEC.md`, `docs/CONTRACTS-AND-INVARIANTS.md`.
- **Non-Negotiable Rules:**
  - ALWAYS validate every resolved webhook IP via `validate_outbound_ip()` before opening any TCP socket (reject loopback, RFC1918, link-local `169.254.0.0/16`, IPv6 ULA/link-local/loopback, `INV-N1`).
  - ALWAYS sign webhook payloads with keyed `BLAKE3` (`X-Brainy-Signature-B3`) using secret from `brainy-secrets` (`scope="notify"`).
  - ALWAYS deduplicate alerts by `dedup_key` within cooldown window to prevent alert storms.
- **Verify:** `cargo test -p brainy-notify && cargo clippy -p brainy-notify --all-targets -- -D warnings`.
