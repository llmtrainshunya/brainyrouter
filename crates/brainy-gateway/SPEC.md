# SPEC.md — `brainy-gateway`

## Endpoints
- `POST /v1/chat/completions` — OpenAI JSON & unbuffered SSE streaming passthrough.
- `POST /v1/embeddings` — OpenAI embeddings passthrough.
- `POST /v1/responses` — Classified as `EndpointKind::Stateful` when `store == true` or `previous_response_id` is set; otherwise `ResponsesStateless`.
- `GET /v1/models` — Proxies canonical model list from `router-rt.sock` (`router.list_models`).
- `GET /v1/me/balance` — OpenAI-compatible balance query via `ledger-rt.sock` (`ledger.balance_query`).
- `GET /healthz` — Readiness probe returning active stream count, max concurrency, and PQC TLS provider status.

## Request Lifecycle (Zero SSE over IPC)
1. Acquire bounded concurrency permit (`Semaphore::try_acquire_owned`); on saturation return `503` + `Retry-After: 2`.
2. Enforce `MAX_REQUEST_BODY_BYTES` (`10 MiB` default) before JSON parsing.
3. Extract `Authorization: Bearer <key>`, hash with 32-byte `BLAKE3` keyed pepper (NEVER forward raw key over IPC), generate UUIDv7 `request_id`.
4. Call `ledger-rt.sock` `ledger.preflight`; on denial return exact HTTP status (`401`/`402`/`403`/`429`) + `Retry-After` if present.
5. Fallback attempt loop (max 3 attempts; 1 attempt for `Dedicated1To1` or `FallbackMode::Strict`):
   - Call `router-rt.sock` `router.select_route` passing `excluded_slot_ids`, `fallback_mode`, and `primary_buy_price_ceiling_nano`.
   - Rewrite JSON body with `resolved_upstream_model`, capability-gated `user`/`session_id`/`prompt_cache_key`, and `stream_options.include_usage = true` for SSE streams.
   - Connect directly to upstream over PQC TLS 1.3 (`rustls` + `aws-lc-rs` `X25519MLKEM768`) or local HTTP.
   - On retryable upstream error (`429`/`5xx`/`402`), call `router.report_outcome`, append `slot_id` to `excluded_slot_ids`, and retry if permitted; otherwise refund reservation (`ledger.refund`) and return scrubbed white-label error.
6. **Streaming SSE & Disconnect Handling:**
   - Stream chunks directly from upstream to client via bounded `mpsc` channel (`cap = 16`).
   - Filter provider-branded keepalive comments (e.g. `: OPENROUTER PROCESSING` -> `: keepalive`).
   - Track exact `usage` from final SSE chunk AND accumulate local streamed-content character count (`est_tokens = max(1, chars / 4)`).
   - If client drops mid-stream, immediately abort upstream read, report outcome, and settle using `streamed_tokens` (`disconnected_early = true`). If 0 output tokens and upstream errored mid-stream -> `ledger.refund` (empty-stream waiver).
7. On completion, call `router.report_outcome` + `ledger.settle` with exact two-sided upstream cost & served model.
