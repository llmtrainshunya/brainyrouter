# SPEC.md — `brainy-notify`

## Purpose & Boundaries
- Background outbox consumer polling `ledger-ctrl.sock` (`topic = "notify"`) + control-plane IPC daemon (`notify-ctrl.sock` -> `notify.dispatch`).
- Persists delivery & cooldown deduplication state in lightweight local SQLite WAL (`notify.db`).

## Core Contracts
1. **SSRF Protection (`INV-N1`):** Before connecting to any webhook URL:
   - Require `https://` (or explicitly allowed `http://` only in non-production test harness flag).
   - Resolve host IPs and reject any IPv4 in `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10`, `127.0.0.0/8`, `169.254.0.0/16`, `172.16.0.0/12`, `192.168.0.0/16`, `224.0.0.0/4`, `240.0.0.0/4`, or any IPv6 loopback (`::1`), unspecified (`::`), ULA (`fc00::/7`), link-local (`fe80::/10`), multicast, or IPv4-mapped private IP.
2. **Cooldown Deduplication:** Each `(dedup_key)` is suppressed if successfully dispatched within `cooldown_ms` (default 1 hour).
3. **Dual-Recipient Low-Balance & Price-Change Alerts (`DEC-016`, `DEC-035`):**
   - Renders `low_balance` (preserves BOTH User + Parent Reseller recipients from ledger outbox), `price_changed`, and `upstream_drift` events into structured `AlertMessage` dispatched via pluggable `AlertTransport` trait.
4. **Signed Webhooks:** Computes `X-Brainy-Signature-B3 = hex(blake3::keyed_hash(webhook_key, body))` so downstream reseller apps can verify authenticity.
