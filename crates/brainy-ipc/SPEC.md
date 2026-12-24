# brainy-ipc — Module Specification (Layer 1)

## Scope
Provides the shared Unix-philosophy communication contract over Linux `AF_UNIX` domain sockets (`/run/brainyrouter/*.sock`) so every BrainyRouter module can be developed, tested, and hot-swapped independently.

## Wire Format
- **Framing:** `[4-byte big-endian u32 length][UTF-8 JSON payload]`
- **Bounds:** `MAX_FRAME_BYTES = 4 * 1024 * 1024` (4 MiB). Length `0` or `> MAX_FRAME_BYTES` fails immediately before buffer allocation.
- **Envelope (`v: 1`):**
  - Request: `{ v, id, request_id, caller, op, payload }`
  - Response: `{ v, id, request_id, ok, payload?, error? }`
- **Evolution Policy:** Additive-only within `v: 1` (never set `deny_unknown_fields`; always add `#[serde(default)]` on new optional fields).

## Canonical Operations Defined
- `ledger-rt.sock`: `ledger.preflight`, `ledger.settle`, `ledger.refund`
- `ledger-ctrl.sock`: `ledger.stream_entries`, `ledger.credit_external`, `ledger.debit_payout`, `outbox.pull`, `outbox.ack`
- `router-rt.sock`: `router.select_route`, `router.report_outcome`
- `secrets-rt.sock`: `secrets.get`

## Acceptance Tests
- Golden `ipc_v1` JSON fixtures deserialize cleanly with exact field fidelity.
- Forward-compatibility test: adding extra unknown JSON fields to golden fixtures still deserializes cleanly.
- Oversized frame length header fails without allocating > 4 MiB.
- Live `AF_UNIX` client/server round-trip over a temporary Unix socket succeeds and returns correlated `id` + `request_id`.
