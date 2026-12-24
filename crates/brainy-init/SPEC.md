# SPEC.md — `brainy-init`

## Ordered Boot Sequence
1. `brainy-secrets` — wait for `secrets-rt.sock` & `secrets-ctrl.sock` (up to `BRAINY_BOOT_TIMEOUT_MS`, default 15s).
2. `brainy-ledger` — wait for `ledger-rt.sock` & `ledger-ctrl.sock`.
3. `brainy-router` — wait for `router-rt.sock` & `router-ctrl.sock`.
4. `brainy-notify` & `brainy-meter` — wait for `notify-ctrl.sock` & `meter-ctrl.sock`.
5. `brainy-gateway` — begins serving external OpenAI-compatible HTTP/SSE traffic.

## Supervision & Graceful Reverse-Order Shutdown
- Monitors child processes; on unexpected exit during normal operation, restarts with bounded exponential backoff (`250ms` -> `500ms` -> `1s` -> ... -> max `10s`).
- On `SIGTERM` or `SIGINT`, terminates children in strict reverse boot order (`gateway` -> `meter`/`notify` -> `router` -> `ledger` -> `secrets`) waiting up to `BRAINY_DRAIN_TIMEOUT_MS` (default `5000ms`) per stage before forcing kill.
