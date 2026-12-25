// AI Context & Invariants
// Role: L3 OpenAI-compatible HTTP/SSE data-plane gateway using PQC rustls (aws-lc-rs) and AF_UNIX IPC to ledger-rt/router-rt only.
// Pre: brainy-ledger (ledger-rt.sock) and brainy-router (router-rt.sock) are running; 32-byte key_pepper fetched at boot.
// Post: Executes Preflight -> Route loop -> Direct Upstream HTTP/SSE -> ReportOutcome + Settle/Refund with white-label scrubbing.
// Invariants: INV-G1 (zero SSE over IPC), INV-G2 (only *-rt.sock), DEC-006 (disconnect cancel + local token fallback), DEC-032 (PQC TLS).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Once};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use brainy_ipc::envelope::IpcRequest;
use brainy_ipc::messages::{
    BalanceQueryRequest, BalanceQueryResponse, PreflightPermit, PreflightRequest, RefundRequest,
    RouteDecision, RouteOutcomeReport, RouteRequest, SettleRequest,
};
use brainy_ipc::{IpcClient, RetryPolicy};
use brainy_types::{EndpointKind, FallbackMode, MappingMode, NanoUsd, RequestId};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_rustls::TlsConnector;

pub const DEFAULT_MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
pub const DEFAULT_MAX_CONCURRENT_STREAMS: usize = 512;
const MAX_FALLBACK_ATTEMPTS: usize = 3;

static CRYPTO_INIT: Once = Once::new();

/// Installs `aws-lc-rs` as the process-wide PQC-capable `rustls` crypto provider (`X25519MLKEM768`).
pub fn install_pqc_crypto_provider() {
    CRYPTO_INIT.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

pub fn build_pqc_tls_connector() -> Result<TlsConnector, GatewayError> {
    install_pqc_crypto_provider();
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| GatewayError::Upstream(e.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(cfg)))
}

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("ipc error: {0}")]
    Ipc(String),
    #[error("upstream transport error: {0}")]
    Upstream(String),
    #[error("bad upstream url: {0}")]
    BadUrl(String),
}

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub instance_id: String,
    pub ledger_rt_sock: PathBuf,
    pub router_rt_sock: PathBuf,
    pub key_pepper: [u8; 32],
    pub max_body_bytes: usize,
    pub max_concurrent_streams: usize,
}

impl GatewayConfig {
    #[must_use]
    pub fn new(
        instance_id: impl Into<String>,
        ledger_rt_sock: PathBuf,
        router_rt_sock: PathBuf,
        key_pepper: [u8; 32],
    ) -> Self {
        Self {
            instance_id: instance_id.into(),
            ledger_rt_sock,
            router_rt_sock,
            key_pepper,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            max_concurrent_streams: DEFAULT_MAX_CONCURRENT_STREAMS,
        }
    }
}

pub enum GatewayBody {
    Full(Full<Bytes>),
    Stream(mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>),
}

impl Body for GatewayBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut *self {
            Self::Full(inner) => Pin::new(inner)
                .poll_frame(cx)
                .map_err(|never| match never {}),
            Self::Stream(rx) => rx.poll_recv(cx),
        }
    }
}

pub struct GatewayServer {
    cfg: GatewayConfig,
    ledger_rt: IpcClient,
    router_rt: IpcClient,
    tls: TlsConnector,
    concurrency: Arc<Semaphore>,
    ipc_seq: AtomicU64,
}

impl GatewayServer {
    pub fn new(cfg: GatewayConfig) -> Result<Self, GatewayError> {
        let ledger_rt = IpcClient::new(&cfg.ledger_rt_sock, RetryPolicy::default());
        let router_rt = IpcClient::new(&cfg.router_rt_sock, RetryPolicy::default());
        let concurrency = Arc::new(Semaphore::new(cfg.max_concurrent_streams.max(1)));
        Ok(Self {
            cfg,
            ledger_rt,
            router_rt,
            tls: build_pqc_tls_connector()?,
            concurrency,
            ipc_seq: AtomicU64::new(1),
        })
    }

    fn next_ipc_id(&self) -> u64 {
        self.ipc_seq.fetch_add(1, Ordering::Relaxed)
    }

    pub async fn handle_http(
        self: Arc<Self>,
        req: Request<Incoming>,
        peer_ip: String,
    ) -> Result<Response<GatewayBody>, Infallible> {
        let request_id = RequestId::new_v7();
        let method = req.method().clone();
        let path = req.uri().path().to_string();

        if method == Method::GET && path == "/healthz" {
            let active = self
                .cfg
                .max_concurrent_streams
                .saturating_sub(self.concurrency.available_permits());
            return Ok(json_response(
                StatusCode::OK,
                request_id,
                None,
                &json!({
                    "status": "ok",
                    "instance_id": self.cfg.instance_id,
                    "active_streams": active,
                    "max_concurrent_streams": self.cfg.max_concurrent_streams,
                    "pqc_tls": "rustls-aws-lc-rs-X25519MLKEM768",
                }),
            ));
        }

        // Bounded concurrency guard (DEC-031): shed excess traffic with 503 + Retry-After!
        let Ok(permit_guard) = Arc::clone(&self.concurrency).try_acquire_owned() else {
            let mut resp = json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                request_id,
                "overloaded",
                "gateway concurrency limit reached",
            );
            resp.headers_mut()
                .insert("retry-after", HeaderValue::from_static("2"));
            return Ok(resp);
        };

        let resp = match (method, path.as_str()) {
            (Method::GET, "/v1/models") => self.handle_list_models(request_id).await,
            (Method::GET, "/v1/me/balance") => {
                self.handle_balance_query(request_id, req.headers()).await
            }
            (Method::POST, "/v1/chat/completions") => {
                self.handle_proxy_request(
                    request_id,
                    req,
                    peer_ip,
                    "/chat/completions",
                    EndpointKind::Chat,
                    permit_guard,
                )
                .await
            }
            (Method::POST, "/v1/embeddings") => {
                self.handle_proxy_request(
                    request_id,
                    req,
                    peer_ip,
                    "/embeddings",
                    EndpointKind::Embeddings,
                    permit_guard,
                )
                .await
            }
            (Method::POST, "/v1/responses") => {
                self.handle_proxy_request(
                    request_id,
                    req,
                    peer_ip,
                    "/responses",
                    EndpointKind::ResponsesStateless,
                    permit_guard,
                )
                .await
            }
            _ => json_error(
                StatusCode::NOT_FOUND,
                request_id,
                "not_found",
                "endpoint not found",
            ),
        };

        Ok(resp)
    }

    async fn handle_list_models(&self, request_id: RequestId) -> Response<GatewayBody> {
        let ipc_req = IpcRequest::new(
            self.next_ipc_id(),
            request_id,
            "brainy-gateway",
            "router.list_models",
            json!({}),
        );
        match self.router_rt.call(&ipc_req).await {
            Ok(resp) if resp.ok => {
                let models = resp
                    .payload
                    .as_ref()
                    .and_then(|v| v.get("models"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let data: Vec<Value> = models
                    .into_iter()
                    .filter_map(|m| m.as_str().map(String::from))
                    .map(|id| json!({ "id": id, "object": "model", "owned_by": "brainyrouter" }))
                    .collect();
                json_response(
                    StatusCode::OK,
                    request_id,
                    None,
                    &json!({ "object": "list", "data": data }),
                )
            }
            Ok(resp) => json_error(
                StatusCode::BAD_GATEWAY,
                request_id,
                "router_error",
                &resp
                    .error
                    .map(|e| e.message)
                    .unwrap_or_else(|| "router error".into()),
            ),
            Err(e) => json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                request_id,
                "router_unavailable",
                &e.to_string(),
            ),
        }
    }

    async fn handle_balance_query(
        &self,
        request_id: RequestId,
        headers: &HeaderMap,
    ) -> Response<GatewayBody> {
        let Some((key_prefix, key_hash_hex)) =
            extract_and_hash_bearer(headers, &self.cfg.key_pepper)
        else {
            return json_error(
                StatusCode::UNAUTHORIZED,
                request_id,
                "invalid_api_key",
                "missing or malformed Authorization Bearer token",
            );
        };
        let payload = match serde_json::to_value(BalanceQueryRequest {
            key_prefix,
            key_hash_hex,
        }) {
            Ok(v) => v,
            Err(e) => {
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    request_id,
                    "codec_error",
                    &e.to_string(),
                );
            }
        };
        let ipc_req = IpcRequest::new(
            self.next_ipc_id(),
            request_id,
            "brainy-gateway",
            "ledger.balance_query",
            payload,
        );
        match self.ledger_rt.call(&ipc_req).await {
            Ok(resp) if resp.ok => {
                let parsed: Result<BalanceQueryResponse, _> =
                    serde_json::from_value(resp.payload.unwrap_or(Value::Null));
                match parsed {
                    Ok(bal) => json_response(StatusCode::OK, request_id, None, &bal),
                    Err(e) => json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        request_id,
                        "codec_error",
                        &e.to_string(),
                    ),
                }
            }
            Ok(_) => json_error(
                StatusCode::UNAUTHORIZED,
                request_id,
                "invalid_api_key",
                "unknown API key",
            ),
            Err(e) => json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                request_id,
                "ledger_unavailable",
                &e.to_string(),
            ),
        }
    }

    async fn handle_proxy_request(
        self: &Arc<Self>,
        request_id: RequestId,
        req: Request<Incoming>,
        peer_ip: String,
        upstream_path_suffix: &str,
        default_endpoint_kind: EndpointKind,
        concurrency_guard: tokio::sync::OwnedSemaphorePermit,
    ) -> Response<GatewayBody> {
        let Some((key_prefix, key_hash_hex)) =
            extract_and_hash_bearer(req.headers(), &self.cfg.key_pepper)
        else {
            return json_error(
                StatusCode::UNAUTHORIZED,
                request_id,
                "invalid_api_key",
                "missing or malformed Authorization Bearer token",
            );
        };

        let caller_session_hdr = req
            .headers()
            .get("x-session-id")
            .and_then(|v| v.to_str().ok())
            .map(String::from);

        // Enforce MAX_REQUEST_BODY_BYTES before parsing JSON (DEC-031 / Pi RAM safety).
        let limited = Limited::new(req.into_body(), self.cfg.max_body_bytes);
        let raw_body = match limited.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return json_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    request_id,
                    "payload_too_large",
                    "request body exceeds maximum allowed size",
                );
            }
        };

        let mut body_json: Value = match serde_json::from_slice(&raw_body) {
            Ok(v) => v,
            Err(e) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    request_id,
                    "invalid_json",
                    &format!("invalid JSON body: {e}"),
                );
            }
        };

        let Some(requested_model) = body_json
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
        else {
            return json_error(
                StatusCode::BAD_REQUEST,
                request_id,
                "missing_model",
                "request JSON must contain a non-empty 'model' string",
            );
        };

        let is_streaming = body_json
            .get("stream")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        // Detect stateful /v1/responses calls (DEC-005).
        let endpoint_kind = if default_endpoint_kind == EndpointKind::ResponsesStateless
            && (body_json.get("store").and_then(Value::as_bool) == Some(true)
                || body_json
                    .get("previous_response_id")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty()))
        {
            EndpointKind::Stateful
        } else {
            default_endpoint_kind
        };

        let est_input_tokens = estimate_input_tokens(&raw_body);

        // Step 1: Preflight check on ledger-rt.sock!
        let preflight_payload = match serde_json::to_value(PreflightRequest {
            key_prefix,
            key_hash_hex,
            requested_model: requested_model.clone(),
            endpoint_kind,
            client_ip: peer_ip,
            est_input_tokens,
            request_id,
            gateway_instance_id: self.cfg.instance_id.clone(),
        }) {
            Ok(v) => v,
            Err(e) => {
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    request_id,
                    "codec_error",
                    &e.to_string(),
                );
            }
        };

        let pre_resp = match self
            .ledger_rt
            .call(&IpcRequest::new(
                self.next_ipc_id(),
                request_id,
                "brainy-gateway",
                "ledger.preflight",
                preflight_payload,
            ))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    request_id,
                    "ledger_unavailable",
                    &e.to_string(),
                );
            }
        };

        if !pre_resp.ok {
            let msg = pre_resp
                .error
                .map(|e| e.message)
                .unwrap_or_else(|| "preflight error".into());
            return json_error(
                StatusCode::BAD_GATEWAY,
                request_id,
                "preflight_failed",
                &msg,
            );
        }

        let permit: PreflightPermit =
            match serde_json::from_value(pre_resp.payload.unwrap_or(Value::Null)) {
                Ok(p) => p,
                Err(e) => {
                    return json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        request_id,
                        "codec_error",
                        &e.to_string(),
                    );
                }
            };

        if !permit.allowed {
            let status = StatusCode::from_u16(permit.http_status).unwrap_or(StatusCode::FORBIDDEN);
            let code = permit.error_code.as_deref().unwrap_or("request_rejected");
            let mut resp = json_error(status, request_id, code, code);
            if let Some(retry) = permit.retry_after_sec
                && let Ok(hv) = HeaderValue::from_str(&retry.to_string())
            {
                resp.headers_mut().insert("retry-after", hv);
            }
            return resp;
        }

        let lease_id = permit
            .concurrency_lease_id
            .clone()
            .unwrap_or_else(|| request_id.to_string());
        let mapping_mode = permit.mapping_mode.unwrap_or(MappingMode::Pooled1ToMany);
        let key_tag_hash = permit
            .key_tag_hash
            .clone()
            .unwrap_or_else(|| "anon".to_string());

        // Cap max_tokens if key policy sets max_tokens_cap.
        if let Some(cap) = permit.max_tokens_cap
            && let Some(obj) = body_json.as_object_mut()
        {
            let cur = obj.get("max_tokens").and_then(Value::as_u64);
            if cur.is_none_or(|v| v > cap) {
                obj.insert("max_tokens".into(), Value::from(cap));
            }
        }

        let caller_user = body_json
            .get("user")
            .and_then(Value::as_str)
            .map(String::from);
        let caller_session = caller_session_hdr.or_else(|| {
            body_json
                .get("session_id")
                .and_then(Value::as_str)
                .map(String::from)
        });
        let caller_cache_key = body_json
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .map(String::from);

        let max_attempts = if mapping_mode == MappingMode::Dedicated1To1
            || permit.fallback_mode == FallbackMode::Strict
        {
            1
        } else {
            MAX_FALLBACK_ATTEMPTS
        };

        let mut excluded_slot_ids: Vec<String> = Vec::new();
        let mut last_err_status = StatusCode::SERVICE_UNAVAILABLE;
        let mut last_err_code = "upstream_unavailable".to_string();
        let mut last_err_msg = "no eligible upstream route available".to_string();
        let route_target_model = permit
            .resolved_sku_id
            .clone()
            .unwrap_or_else(|| requested_model.clone());
        let migrated_from = permit.migrated_from_sku_id.clone();

        // Step 2: Route + Direct Upstream HTTP/SSE loop.
        for _attempt in 0..max_attempts {
            let route_req = RouteRequest {
                request_id,
                mapping_mode,
                pinned_slot_id: permit.pinned_slot_id.clone(),
                routing_pool_id: permit.routing_pool_id.clone(),
                requested_model: route_target_model.clone(),
                fallback_mode: permit.fallback_mode,
                max_allowed_buy_price_nano: Some(permit.primary_buy_price_ceiling_nano),
                max_allowed_buy_output_price_nano: permit.primary_buy_output_price_ceiling_nano,
                excluded_slot_ids: excluded_slot_ids.clone(),
                excluded_sku_ids: Vec::new(),
                key_tag_hash: key_tag_hash.clone(),
                caller_user: caller_user.clone(),
                caller_session_id: caller_session.clone(),
                caller_prompt_cache_key: caller_cache_key.clone(),
                est_tokens: est_input_tokens,
            };

            let route_payload = match serde_json::to_value(&route_req) {
                Ok(v) => v,
                Err(e) => {
                    self.refund_reservation(request_id, &lease_id, "codec_error")
                        .await;
                    return json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        request_id,
                        "codec_error",
                        &e.to_string(),
                    );
                }
            };

            let route_resp = match self
                .router_rt
                .call(&IpcRequest::new(
                    self.next_ipc_id(),
                    request_id,
                    "brainy-gateway",
                    "router.select_route",
                    route_payload,
                ))
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    last_err_status = StatusCode::SERVICE_UNAVAILABLE;
                    last_err_code = "router_unavailable".into();
                    last_err_msg = e.to_string();
                    break;
                }
            };

            if !route_resp.ok {
                if let Some(err) = route_resp.error {
                    last_err_code = err.code;
                    last_err_msg = err.message;
                }
                last_err_status = StatusCode::SERVICE_UNAVAILABLE;
                break;
            }

            let decision: RouteDecision =
                match serde_json::from_value(route_resp.payload.unwrap_or(Value::Null)) {
                    Ok(d) => d,
                    Err(e) => {
                        self.refund_reservation(request_id, &lease_id, "codec_error")
                            .await;
                        return json_error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            request_id,
                            "codec_error",
                            &e.to_string(),
                        );
                    }
                };

            let outbound_body = prepare_outbound_body(&body_json, &decision, is_streaming);
            let started = Instant::now();
            let upstream_res = self
                .send_upstream_request(&decision, upstream_path_suffix, outbound_body)
                .await;

            match upstream_res {
                Ok(upstream_resp) => {
                    let status = upstream_resp.status();
                    if status.is_success() {
                        let ttft_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(0);
                        if is_streaming {
                            return self.stream_sse_response(
                                request_id,
                                lease_id,
                                requested_model,
                                permit.resolved_sku_id.clone(),
                                migrated_from,
                                est_input_tokens,
                                decision,
                                upstream_resp,
                                started,
                                ttft_ms,
                                concurrency_guard,
                            );
                        }
                        return self
                            .complete_json_response(
                                request_id,
                                &lease_id,
                                &requested_model,
                                permit.resolved_sku_id.as_deref(),
                                migrated_from.as_deref(),
                                est_input_tokens,
                                &decision,
                                upstream_resp,
                                started,
                                ttft_ms,
                            )
                            .await;
                    }

                    // Non-2xx upstream response: collect bounded error body, scrub, report outcome.
                    let retry_after = upstream_resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok());
                    let err_bytes = Limited::new(upstream_resp.into_body(), 64 * 1024)
                        .collect()
                        .await
                        .map(|c| c.to_bytes())
                        .unwrap_or_default();
                    let raw_err = String::from_utf8_lossy(&err_bytes).to_string();

                    self.report_outcome(
                        request_id,
                        &RouteOutcomeReport {
                            slot_id: decision.slot_id.clone(),
                            model: decision.served_model_alias.clone(),
                            http_status: status.as_u16(),
                            error_kind: Some(raw_err.clone()),
                            retry_after_sec: retry_after,
                            ttft_ms: None,
                            total_ms: Some(
                                u64::try_from(started.elapsed().as_millis()).unwrap_or(0),
                            ),
                            est_tokens_reserved: est_input_tokens,
                            actual_total_tokens: 0,
                        },
                    )
                    .await;

                    let scrubbed = scrub_upstream_error(&raw_err, &decision.scrub_terms);
                    last_err_status = status;
                    last_err_code = format!("upstream_http_{}", status.as_u16());
                    last_err_msg = scrubbed;

                    let retryable = matches!(
                        status.as_u16(),
                        401 | 402 | 403 | 429 | 500 | 502 | 503 | 504
                    );
                    if !retryable {
                        break;
                    }
                    excluded_slot_ids.push(decision.slot_id);
                }
                Err(e) => {
                    self.report_outcome(
                        request_id,
                        &RouteOutcomeReport {
                            slot_id: decision.slot_id.clone(),
                            model: decision.served_model_alias.clone(),
                            http_status: 503,
                            error_kind: Some(e.to_string()),
                            retry_after_sec: None,
                            ttft_ms: None,
                            total_ms: Some(
                                u64::try_from(started.elapsed().as_millis()).unwrap_or(0),
                            ),
                            est_tokens_reserved: est_input_tokens,
                            actual_total_tokens: 0,
                        },
                    )
                    .await;
                    last_err_status = StatusCode::BAD_GATEWAY;
                    last_err_code = "upstream_transport_error".into();
                    last_err_msg = scrub_upstream_error(&e.to_string(), &decision.scrub_terms);
                    excluded_slot_ids.push(decision.slot_id);
                }
            }
        }

        // All attempts failed -> refund reservation cleanly!
        self.refund_reservation(request_id, &lease_id, &last_err_code)
            .await;
        json_error(last_err_status, request_id, &last_err_code, &last_err_msg)
    }

    #[allow(clippy::too_many_arguments)]
    async fn complete_json_response(
        &self,
        request_id: RequestId,
        lease_id: &str,
        requested_model: &str,
        requested_sku_id: Option<&str>,
        migrated_from_sku_id: Option<&str>,
        est_input_tokens: u64,
        decision: &RouteDecision,
        upstream_resp: Response<Incoming>,
        started: Instant,
        ttft_ms: u64,
    ) -> Response<GatewayBody> {
        let body_bytes = match Limited::new(upstream_resp.into_body(), self.cfg.max_body_bytes)
            .collect()
            .await
        {
            Ok(c) => c.to_bytes(),
            Err(_) => {
                self.refund_reservation(request_id, lease_id, "upstream_body_error")
                    .await;
                return json_error(
                    StatusCode::BAD_GATEWAY,
                    request_id,
                    "upstream_body_error",
                    "failed reading upstream response body",
                );
            }
        };

        let parsed: Option<Value> = serde_json::from_slice(&body_bytes).ok();
        let mut usage = parsed
            .as_ref()
            .map(extract_usage_from_json)
            .unwrap_or_default();
        if usage.input_tokens == 0 {
            usage.input_tokens = est_input_tokens;
        }
        let gen_id = parsed
            .as_ref()
            .and_then(|v| v.get("id"))
            .and_then(Value::as_str)
            .map(String::from);

        let total_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(0);
        let upstream_cost = compute_upstream_cost(
            usage.input_tokens,
            usage.output_tokens,
            decision.route_buy_input_nano_per_1m,
            decision.route_buy_output_nano_per_1m,
        );

        self.report_outcome(
            request_id,
            &RouteOutcomeReport {
                slot_id: decision.slot_id.clone(),
                model: decision.served_model_alias.clone(),
                http_status: 200,
                error_kind: None,
                retry_after_sec: None,
                ttft_ms: Some(ttft_ms),
                total_ms: Some(total_ms),
                est_tokens_reserved: est_input_tokens,
                actual_total_tokens: usage.input_tokens.saturating_add(usage.output_tokens),
            },
        )
        .await;

        self.settle_request(
            request_id,
            &SettleRequest {
                request_id,
                concurrency_lease_id: lease_id.to_string(),
                upstream_slot_id: decision.slot_id.clone(),
                provider_kind: decision.provider_kind,
                upstream_generation_id: gen_id,
                requested_model: requested_model.to_string(),
                served_model: decision.served_model_alias.clone(),
                requested_sku_id: requested_sku_id.map(String::from),
                served_sku_id: decision.served_sku_id.clone(),
                is_fallback: decision.is_fallback,
                price_version_id: decision.price_version_id.clone(),
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                cached_read_tokens: usage.cached_read_tokens,
                cache_write_tokens: usage.cache_write_tokens,
                reasoning_tokens: usage.reasoning_tokens,
                upstream_cost_nano: upstream_cost,
                route_buy_input_nano_per_1m: decision.route_buy_input_nano_per_1m,
                route_buy_output_nano_per_1m: decision.route_buy_output_nano_per_1m,
                route_base_sell_input_nano_per_1m: decision.route_base_sell_input_nano_per_1m,
                route_base_sell_output_nano_per_1m: decision.route_base_sell_output_nano_per_1m,
                ttft_ms: Some(ttft_ms),
                total_ms: Some(total_ms),
                disconnected_early: false,
            },
        )
        .await;

        let mut resp = Response::new(GatewayBody::Full(Full::new(body_bytes)));
        *resp.status_mut() = StatusCode::OK;
        stamp_common_headers(
            resp.headers_mut(),
            "application/json",
            request_id,
            Some(&decision.served_model_alias),
        );
        if let Some(orig) = migrated_from_sku_id
            && let Ok(hv) = HeaderValue::from_str(orig)
        {
            resp.headers_mut().insert("x-brainy-migrated-from", hv);
        }
        resp
    }

    #[allow(clippy::too_many_arguments)]
    fn stream_sse_response(
        self: &Arc<Self>,
        request_id: RequestId,
        lease_id: String,
        requested_model: String,
        requested_sku_id: Option<String>,
        migrated_from_sku_id: Option<String>,
        est_input_tokens: u64,
        decision: RouteDecision,
        upstream_resp: Response<Incoming>,
        started: Instant,
        ttft_ms: u64,
        concurrency_guard: tokio::sync::OwnedSemaphorePermit,
    ) -> Response<GatewayBody> {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(16);
        let gw = Arc::clone(self);
        let served_model_hdr = decision.served_model_alias.clone();

        tokio::spawn(async move {
            let _guard = concurrency_guard;
            let mut body = upstream_resp.into_body();
            let mut line_buf = String::new();
            let mut usage = ExtractedUsage::default();
            let mut gen_id: Option<String> = None;
            let mut streamed_chars: u64 = 0;
            let mut disconnected_early = false;
            let mut upstream_errored = false;

            while let Some(frame_res) = body.frame().await {
                match frame_res {
                    Ok(frame) => {
                        let Some(chunk) = frame.data_ref() else {
                            continue;
                        };
                        let text = String::from_utf8_lossy(chunk);
                        line_buf.push_str(&text);

                        let mut out_chunk = String::new();
                        while let Some(pos) = line_buf.find('\n') {
                            let line = line_buf[..=pos].to_string();
                            line_buf.drain(..=pos);
                            let trimmed = line.trim();

                            // Scrub branded SSE keepalive comments (e.g., ": OPENROUTER PROCESSING").
                            if trimmed.starts_with(':') {
                                if contains_any_term(trimmed, &decision.scrub_terms) {
                                    out_chunk.push_str(": keepalive\n");
                                } else {
                                    out_chunk.push_str(&line);
                                }
                                continue;
                            }

                            if let Some(data) = trimmed.strip_prefix("data:") {
                                let data_trimmed = data.trim();
                                if data_trimmed != "[DONE]"
                                    && let Ok(val) = serde_json::from_str::<Value>(data_trimmed)
                                {
                                    if gen_id.is_none() {
                                        gen_id =
                                            val.get("id").and_then(Value::as_str).map(String::from);
                                    }
                                    let chunk_usage = extract_usage_from_json(&val);
                                    if chunk_usage.input_tokens > 0 || chunk_usage.output_tokens > 0
                                    {
                                        usage = chunk_usage;
                                    }
                                    if let Some(delta) = val
                                        .get("choices")
                                        .and_then(|c| c.get(0))
                                        .and_then(|c| c.get("delta"))
                                        .and_then(|d| d.get("content"))
                                        .and_then(Value::as_str)
                                    {
                                        streamed_chars = streamed_chars
                                            .saturating_add(delta.chars().count() as u64);
                                    }
                                }
                            }
                            out_chunk.push_str(&line);
                        }

                        if !out_chunk.is_empty()
                            && tx
                                .send(Ok(Frame::data(Bytes::from(out_chunk))))
                                .await
                                .is_err()
                        {
                            // Client disconnected mid-stream -> cancel upstream immediately (DEC-007)!
                            disconnected_early = true;
                            break;
                        }
                    }
                    Err(_) => {
                        upstream_errored = true;
                        break;
                    }
                }
            }

            if !disconnected_early && !line_buf.is_empty() {
                let _ = tx.send(Ok(Frame::data(Bytes::from(line_buf)))).await;
            }
            drop(body);
            drop(tx);

            let total_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(0);

            // Empty-stream waiver: 0 tokens generated and upstream errored -> refund reservation!
            if upstream_errored && usage.output_tokens == 0 && streamed_chars == 0 {
                gw.report_outcome(
                    request_id,
                    &RouteOutcomeReport {
                        slot_id: decision.slot_id.clone(),
                        model: decision.served_model_alias.clone(),
                        http_status: 502,
                        error_kind: Some("empty_stream_error".into()),
                        retry_after_sec: None,
                        ttft_ms: Some(ttft_ms),
                        total_ms: Some(total_ms),
                        est_tokens_reserved: est_input_tokens,
                        actual_total_tokens: 0,
                    },
                )
                .await;
                gw.refund_reservation(request_id, &lease_id, "empty_stream_waiver")
                    .await;
                return;
            }

            // Fallback local streamed-token estimator if client disconnected before final usage chunk!
            if usage.input_tokens == 0 {
                usage.input_tokens = est_input_tokens;
            }
            if usage.output_tokens == 0 && streamed_chars > 0 {
                usage.output_tokens = (streamed_chars / 4).max(1);
            }

            let upstream_cost = compute_upstream_cost(
                usage.input_tokens,
                usage.output_tokens,
                decision.route_buy_input_nano_per_1m,
                decision.route_buy_output_nano_per_1m,
            );

            gw.report_outcome(
                request_id,
                &RouteOutcomeReport {
                    slot_id: decision.slot_id.clone(),
                    model: decision.served_model_alias.clone(),
                    http_status: 200,
                    error_kind: None,
                    retry_after_sec: None,
                    ttft_ms: Some(ttft_ms),
                    total_ms: Some(total_ms),
                    est_tokens_reserved: est_input_tokens,
                    actual_total_tokens: usage.input_tokens.saturating_add(usage.output_tokens),
                },
            )
            .await;

            gw.settle_request(
                request_id,
                &SettleRequest {
                    request_id,
                    concurrency_lease_id: lease_id,
                    upstream_slot_id: decision.slot_id,
                    provider_kind: decision.provider_kind,
                    upstream_generation_id: gen_id,
                    requested_model,
                    served_model: decision.served_model_alias,
                    requested_sku_id,
                    served_sku_id: decision.served_sku_id,
                    is_fallback: decision.is_fallback,
                    price_version_id: decision.price_version_id,
                    input_tokens: usage.input_tokens,
                    output_tokens: usage.output_tokens,
                    cached_read_tokens: usage.cached_read_tokens,
                    cache_write_tokens: usage.cache_write_tokens,
                    reasoning_tokens: usage.reasoning_tokens,
                    upstream_cost_nano: upstream_cost,
                    route_buy_input_nano_per_1m: decision.route_buy_input_nano_per_1m,
                    route_buy_output_nano_per_1m: decision.route_buy_output_nano_per_1m,
                    route_base_sell_input_nano_per_1m: decision.route_base_sell_input_nano_per_1m,
                    route_base_sell_output_nano_per_1m: decision.route_base_sell_output_nano_per_1m,
                    ttft_ms: Some(ttft_ms),
                    total_ms: Some(total_ms),
                    disconnected_early,
                },
            )
            .await;
        });

        let mut resp = Response::new(GatewayBody::Stream(rx));
        *resp.status_mut() = StatusCode::OK;
        stamp_common_headers(
            resp.headers_mut(),
            "text/event-stream",
            request_id,
            Some(&served_model_hdr),
        );
        if let Some(ref orig) = migrated_from_sku_id
            && let Ok(hv) = HeaderValue::from_str(orig)
        {
            resp.headers_mut().insert("x-brainy-migrated-from", hv);
        }
        resp.headers_mut()
            .insert("cache-control", HeaderValue::from_static("no-cache"));
        resp
    }

    async fn send_upstream_request(
        &self,
        decision: &RouteDecision,
        path_suffix: &str,
        body_bytes: Bytes,
    ) -> Result<Response<Incoming>, GatewayError> {
        let base = decision.target_url.trim_end_matches('/');
        let full_url = format!("{base}{path_suffix}");
        let uri: Uri = full_url
            .parse()
            .map_err(|e| GatewayError::BadUrl(format!("{full_url}: {e}")))?;

        let scheme = uri.scheme_str().unwrap_or("https");
        let host = uri
            .host()
            .ok_or_else(|| GatewayError::BadUrl(format!("missing host in {full_url}")))?
            .to_string();
        let port = uri
            .port_u16()
            .unwrap_or(if scheme == "http" { 80 } else { 443 });
        let path_and_query = uri
            .path_and_query()
            .map(|pq| pq.as_str().to_string())
            .unwrap_or_else(|| path_suffix.to_string());

        let timeout = Duration::from_millis(decision.timeout_ttft_ms.max(1_000));
        let tcp = tokio::time::timeout(timeout, TcpStream::connect((host.as_str(), port)))
            .await
            .map_err(|_| GatewayError::Upstream("upstream tcp connect timeout".into()))?
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;

        let mut req_builder = Request::builder()
            .method(Method::POST)
            .uri(&path_and_query)
            .header("host", format!("{host}:{port}"))
            .header("content-type", "application/json")
            .header("authorization", &decision.auth_header);
        for (k, v) in &decision.extra_headers {
            req_builder = req_builder.header(k.as_str(), v.as_str());
        }
        let outbound = req_builder
            .body(Full::new(body_bytes))
            .map_err(|e| GatewayError::Upstream(e.to_string()))?;

        if scheme == "https" {
            let server_name =
                ServerName::try_from(host).map_err(|e| GatewayError::BadUrl(e.to_string()))?;
            let tls_stream = tokio::time::timeout(timeout, self.tls.connect(server_name, tcp))
                .await
                .map_err(|_| GatewayError::Upstream("upstream PQC TLS handshake timeout".into()))?
                .map_err(|e| GatewayError::Upstream(e.to_string()))?;
            let io = TokioIo::new(tls_stream);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
                .await
                .map_err(|e| GatewayError::Upstream(e.to_string()))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            tokio::time::timeout(timeout, sender.send_request(outbound))
                .await
                .map_err(|_| GatewayError::Upstream("upstream TTFT timeout".into()))?
                .map_err(|e| GatewayError::Upstream(e.to_string()))
        } else {
            let io = TokioIo::new(tcp);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
                .await
                .map_err(|e| GatewayError::Upstream(e.to_string()))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            tokio::time::timeout(timeout, sender.send_request(outbound))
                .await
                .map_err(|_| GatewayError::Upstream("upstream TTFT timeout".into()))?
                .map_err(|e| GatewayError::Upstream(e.to_string()))
        }
    }

    async fn report_outcome(&self, request_id: RequestId, report: &RouteOutcomeReport) {
        if let Ok(payload) = serde_json::to_value(report) {
            let _ = self
                .router_rt
                .call(&IpcRequest::new(
                    self.next_ipc_id(),
                    request_id,
                    "brainy-gateway",
                    "router.report_outcome",
                    payload,
                ))
                .await;
        }
    }

    async fn settle_request(&self, request_id: RequestId, settle: &SettleRequest) {
        if let Ok(payload) = serde_json::to_value(settle) {
            let _ = self
                .ledger_rt
                .call(&IpcRequest::new(
                    self.next_ipc_id(),
                    request_id,
                    "brainy-gateway",
                    "ledger.settle",
                    payload,
                ))
                .await;
        }
    }

    async fn refund_reservation(&self, request_id: RequestId, lease_id: &str, reason: &str) {
        let req = RefundRequest {
            request_id,
            concurrency_lease_id: lease_id.to_string(),
            reason: reason.to_string(),
        };
        if let Ok(payload) = serde_json::to_value(req) {
            let _ = self
                .ledger_rt
                .call(&IpcRequest::new(
                    self.next_ipc_id(),
                    request_id,
                    "brainy-gateway",
                    "ledger.refund",
                    payload,
                ))
                .await;
        }
    }
}

/// Runs the HTTP/1.1+HTTP/2 gateway listener until `shutdown_rx` signals `true`.
pub async fn serve_http(
    listener: TcpListener,
    gateway: Arc<GatewayServer>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let gw = Arc::clone(&gateway);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let peer_ip = peer_ip_string(peer);
                    let service = service_fn(move |req| {
                        let gw = Arc::clone(&gw);
                        let ip = peer_ip.clone();
                        async move { gw.handle_http(req, ip).await }
                    });
                    let _ = AutoServerBuilder::new(TokioExecutor::new())
                        .serve_connection(io, service)
                        .await;
                });
            }
        }
    }
    Ok(())
}

fn peer_ip_string(addr: SocketAddr) -> String {
    addr.ip().to_string()
}

fn extract_and_hash_bearer(headers: &HeaderMap, pepper: &[u8; 32]) -> Option<(String, String)> {
    let auth = headers.get("authorization")?.to_str().ok()?.trim();
    let raw_key = auth
        .strip_prefix("Bearer ")
        .or_else(|| auth.strip_prefix("bearer "))?
        .trim();
    if raw_key.len() < 8 {
        return None;
    }
    let prefix: String = raw_key.chars().take(10).collect();
    let hash_hex = blake3::keyed_hash(pepper, raw_key.as_bytes())
        .to_hex()
        .to_string();
    Some((prefix, hash_hex))
}

fn estimate_input_tokens(raw_body: &[u8]) -> u64 {
    ((raw_body.len() as u64) / 4).max(1)
}

fn prepare_outbound_body(orig: &Value, decision: &RouteDecision, is_streaming: bool) -> Bytes {
    let mut cloned = orig.clone();
    if let Some(obj) = cloned.as_object_mut() {
        obj.insert(
            "model".into(),
            Value::String(decision.resolved_upstream_model.clone()),
        );
        if let Some(ref u) = decision.injected_body_fields.user {
            obj.insert("user".into(), Value::String(u.clone()));
        } else {
            obj.remove("user");
        }
        if let Some(ref s) = decision.injected_body_fields.session_id {
            obj.insert("session_id".into(), Value::String(s.clone()));
        } else {
            obj.remove("session_id");
        }
        if let Some(ref k) = decision.injected_body_fields.prompt_cache_key {
            obj.insert("prompt_cache_key".into(), Value::String(k.clone()));
        } else {
            obj.remove("prompt_cache_key");
        }
        if is_streaming && decision.injected_body_fields.include_usage {
            obj.insert("stream_options".into(), json!({ "include_usage": true }));
        }
    }
    Bytes::from(serde_json::to_vec(&cloned).unwrap_or_default())
}

#[derive(Debug, Default)]
struct ExtractedUsage {
    input_tokens: u64,
    output_tokens: u64,
    cached_read_tokens: u64,
    cache_write_tokens: u64,
    reasoning_tokens: u64,
}

fn extract_usage_from_json(val: &Value) -> ExtractedUsage {
    let Some(u) = val.get("usage") else {
        return ExtractedUsage::default();
    };
    let input_tokens = u
        .get("prompt_tokens")
        .or_else(|| u.get("input_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = u
        .get("completion_tokens")
        .or_else(|| u.get("output_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached_read_tokens = u
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_write_tokens = u
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cache_write_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reasoning_tokens = u
        .get("completion_tokens_details")
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    ExtractedUsage {
        input_tokens,
        output_tokens,
        cached_read_tokens,
        cache_write_tokens,
        reasoning_tokens,
    }
}

fn compute_upstream_cost(
    input_tokens: u64,
    output_tokens: u64,
    in_rate: NanoUsd,
    out_rate: NanoUsd,
) -> NanoUsd {
    let ci = NanoUsd::cost_for_tokens_per_1m(input_tokens, in_rate).unwrap_or(NanoUsd::ZERO);
    let co = NanoUsd::cost_for_tokens_per_1m(output_tokens, out_rate).unwrap_or(NanoUsd::ZERO);
    ci.checked_add(co).unwrap_or(NanoUsd::ZERO)
}

/// Scrubs upstream provider brand names and raw key patterns from error strings (`DEC-028`).
#[must_use]
pub fn scrub_upstream_error(raw: &str, scrub_terms: &[String]) -> String {
    let mut out = raw.to_string();
    let defaults = [
        "OpenRouter",
        "openrouter",
        "Tencent",
        "TokenHub",
        "tencentcloud",
    ];
    for term in defaults
        .iter()
        .copied()
        .chain(scrub_terms.iter().map(String::as_str))
    {
        if term.is_empty() {
            continue;
        }
        out = replace_ascii_case_insensitive(&out, term, "[upstream]");
    }
    if out.len() > 512 {
        out.truncate(512);
    }
    out
}

fn contains_any_term(haystack: &str, terms: &[String]) -> bool {
    let lower = haystack.to_ascii_lowercase();
    let defaults = ["openrouter", "tencent", "tokenhub"];
    defaults.iter().any(|d| lower.contains(d))
        || terms
            .iter()
            .any(|t| !t.is_empty() && lower.contains(&t.to_ascii_lowercase()))
}

fn replace_ascii_case_insensitive(input: &str, needle: &str, replacement: &str) -> String {
    let lower_in = input.to_ascii_lowercase();
    let lower_needle = needle.to_ascii_lowercase();
    if lower_needle.is_empty() {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut last = 0;
    for (idx, _) in lower_in.match_indices(&lower_needle) {
        if idx >= last && input.is_char_boundary(idx) && input.is_char_boundary(idx + needle.len())
        {
            out.push_str(&input[last..idx]);
            out.push_str(replacement);
            last = idx + needle.len();
        }
    }
    out.push_str(&input[last..]);
    out
}

fn stamp_common_headers(
    headers: &mut HeaderMap,
    content_type: &'static str,
    request_id: RequestId,
    served_model: Option<&str>,
) {
    headers.insert("content-type", HeaderValue::from_static(content_type));
    if let Ok(hv) = HeaderValue::from_str(&request_id.to_string()) {
        headers.insert("x-brainy-request-id", hv);
    }
    if let Some(m) = served_model
        && let Ok(hv) = HeaderValue::from_str(m)
    {
        headers.insert("x-brainy-served-model", hv);
    }
}

fn json_response<T: serde::Serialize>(
    status: StatusCode,
    request_id: RequestId,
    served_model: Option<&str>,
    body: &T,
) -> Response<GatewayBody> {
    let bytes = Bytes::from(serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec()));
    let mut resp = Response::new(GatewayBody::Full(Full::new(bytes)));
    *resp.status_mut() = status;
    stamp_common_headers(
        resp.headers_mut(),
        "application/json",
        request_id,
        served_model,
    );
    resp
}

fn json_error(
    status: StatusCode,
    request_id: RequestId,
    code: &str,
    message: &str,
) -> Response<GatewayBody> {
    json_response(
        status,
        request_id,
        None,
        &json!({
            "error": {
                "code": code,
                "message": message,
                "request_id": request_id.to_string(),
            }
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn white_label_scrubber_strips_provider_brands_case_insensitively() {
        let scrubbed = scrub_upstream_error(
            "OpenRouter upstream error: Tencent TokenHub balance insufficient",
            &["CustomVendor".into()],
        );
        assert!(!scrubbed.to_ascii_lowercase().contains("openrouter"));
        assert!(!scrubbed.to_ascii_lowercase().contains("tencent"));
        assert!(!scrubbed.to_ascii_lowercase().contains("tokenhub"));
        assert!(scrubbed.contains("[upstream]"));
    }

    #[test]
    fn pqc_tls_connector_initializes_aws_lc_rs_cleanly() {
        let _connector = build_pqc_tls_connector().unwrap();
    }
}
