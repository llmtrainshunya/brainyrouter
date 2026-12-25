#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use brainy_gateway::{GatewayConfig, GatewayServer, serve_http};
use brainy_ipc::envelope::IpcRequest;
use brainy_ipc::messages::{OutboxPullRequest, OutboxPullResponse};
use brainy_ipc::{IpcClient, RetryPolicy, bind_unix_socket, serve_unix_socket};
use brainy_ledger::{
    LedgerClock, LedgerEngine, LedgerSequencer, NewAccount, NewProduct, NewVirtualKey,
};
use brainy_router::config::{ProviderCatalog, RoutingPoolConfig, UpstreamSlotConfig};
use brainy_router::{FakeRouterClock, IpcSecretFetcher, RouterClock, RouterEngine};
use brainy_secrets::PqSecretStore;

struct FixedLedgerClock(i64);
impl LedgerClock for FixedLedgerClock {
    fn now_ms(&self) -> i64 {
        self.0
    }
}
use brainy_types::{FallbackMode, MappingMode, NanoUsd, ProviderKind, RequestId};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

async fn http_call(
    addr: std::net::SocketAddr,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, http::HeaderMap, String) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr.to_string())
        .header("content-type", "application/json");
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    let bytes = body
        .map(|v| Bytes::from(serde_json::to_vec(&v).unwrap()))
        .unwrap_or_default();
    let req = builder.body(Full::new(bytes)).unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let collected = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&collected).to_string(),
    )
}

#[tokio::test]
async fn full_tracer_bullet_secrets_ledger_router_gateway_e2e() {
    let base_dir = std::env::temp_dir().join(format!("brainy-e2e-{}", RequestId::new_v7()));
    std::fs::create_dir_all(&base_dir).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // 1. Start mock upstream server (handles both /tc/v1/... and /or/v1/...).
    let tc_force_429 = Arc::new(AtomicBool::new(false));
    let tc_flag = Arc::clone(&tc_force_429);
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let mut up_rx = shutdown_rx.clone();
    let upstream_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = up_rx.changed() => break,
                accepted = upstream_listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let flag = Arc::clone(&tc_flag);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let flag = Arc::clone(&flag);
                            async move {
                                let path = req.uri().path().to_string();
                                let auth = req
                                    .headers()
                                    .get("authorization")
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("")
                                    .to_string();
                                let body_bytes = req.into_body().collect().await.unwrap().to_bytes();
                                let req_json: Value = serde_json::from_slice(&body_bytes).unwrap_or(json!({}));
                                let is_stream = req_json.get("stream").and_then(Value::as_bool).unwrap_or(false);

                                // Verify real decrypted upstream secret reached upstream!
                                if path.starts_with("/tc/") {
                                    assert_eq!(auth, "Bearer sk-real-tencent-secret");
                                    if flag.load(Ordering::SeqCst) {
                                        let err = json!({"error": {"message": "Tencent TokenHub quota exceeded"}});
                                        return Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(StatusCode::TOO_MANY_REQUESTS)
                                                .header("retry-after", "10")
                                                .header("content-type", "application/json")
                                                .body(Full::new(Bytes::from(err.to_string())))
                                                .unwrap(),
                                        );
                                    }
                                    let resp_json = json!({
                                        "id": "gen-tc-001",
                                        "object": "chat.completion",
                                        "model": "deepseek-v3.2",
                                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "Hello from primary"}, "finish_reason": "stop"}],
                                        "usage": {"prompt_tokens": 1000, "completion_tokens": 500, "total_tokens": 1500}
                                    });
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/json")
                                            .body(Full::new(Bytes::from(resp_json.to_string())))
                                            .unwrap(),
                                    );
                                }

                                // OpenRouter secondary path: supports SSE with branded keepalive!
                                assert_eq!(auth, "Bearer sk-real-openrouter-secret");
                                if is_stream {
                                    let sse = concat!(
                                        ": OPENROUTER PROCESSING\n",
                                        "data: {\"id\":\"gen-or-sse-1\",\"choices\":[{\"delta\":{\"content\":\"Hello \"}}]}\n\n",
                                        "data: {\"id\":\"gen-or-sse-1\",\"choices\":[{\"delta\":{\"content\":\"fallback!\"}}]}\n\n",
                                        "data: {\"id\":\"gen-or-sse-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":200}}\n\n",
                                        "data: [DONE]\n\n"
                                    );
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "text/event-stream")
                                            .body(Full::new(Bytes::from(sse)))
                                            .unwrap(),
                                    );
                                }
                                let resp_json = json!({
                                    "id": "gen-or-001",
                                    "choices": [{"message": {"role": "assistant", "content": "Hello from fallback"}}],
                                    "usage": {"prompt_tokens": 1000, "completion_tokens": 200}
                                });
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(resp_json.to_string())))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = AutoServerBuilder::new(TokioExecutor::new())
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            }
        }
    });

    // 2. Start real PQ brainy-secrets (ML-KEM-768 + X25519 encrypted .age files).
    let secrets_dir = base_dir.join("secrets");
    let identity_path = base_dir.join("identity.agekey");
    let store = Arc::new(PqSecretStore::open_or_init(&secrets_dir, &identity_path).unwrap());
    store
        .put("upstream", "tc_slot_1", "sk-real-tencent-secret")
        .unwrap();
    store
        .put("upstream", "or_slot_1", "sk-real-openrouter-secret")
        .unwrap();
    let pepper = *blake3::hash(b"e2e-test-pepper").as_bytes();

    let secrets_rt_sock = base_dir.join("secrets-rt.sock");
    let secrets_listener = bind_unix_socket(&secrets_rt_sock).unwrap();
    let store_rt = Arc::clone(&store);
    let sec_rx = shutdown_rx.clone();
    let secrets_task = tokio::spawn(async move {
        let _ = serve_unix_socket(
            secrets_listener,
            32,
            sec_rx,
            Arc::new(move |req| {
                let s = Arc::clone(&store_rt);
                async move { brainy_secrets::handle_rt_request(&s, req) }
            }),
        )
        .await;
    });

    // 3. Start real brainy-ledger (Root -> Reseller A (+20%) -> User U, 2 keys: Auto & NoFail).
    let now_ms: i64 = 1_798_243_200_000; // 2026-12-26 UTC (Dec 25 price schedule active)
    let ledger_clock: Arc<dyn LedgerClock> = Arc::new(FixedLedgerClock(now_ms));
    let mut ledger = LedgerEngine::open(base_dir.join("ledger.db"), pepper, ledger_clock).unwrap();

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let catalog =
        ProviderCatalog::load_from_dir(&manifest_dir.join("../../config/providers"), None).unwrap();
    let schedule = catalog.build_supply_schedule();
    ledger.sync_supply_schedule(&schedule).unwrap();

    ledger
        .create_account(NewAccount {
            id: "root".into(),
            parent_id: None,
            role: "root".into(),
            email: "root@brainy.local".into(),
            password_hash: "argon2id-stub".into(),
            low_balance_alert_nano: NanoUsd::ZERO,
        })
        .unwrap();
    ledger
        .create_account(NewAccount {
            id: "res_a".into(),
            parent_id: Some("root".into()),
            role: "reseller".into(),
            email: "a@reseller.local".into(),
            password_hash: "argon2id-stub".into(),
            low_balance_alert_nano: NanoUsd::new(100_000_000),
        })
        .unwrap();
    ledger
        .create_account(NewAccount {
            id: "user_u".into(),
            parent_id: Some("res_a".into()),
            role: "user".into(),
            email: "u@customer.local".into(),
            password_hash: "argon2id-stub".into(),
            low_balance_alert_nano: NanoUsd::new(100_000_000),
        })
        .unwrap();

    ledger
        .credit_external(&brainy_ipc::messages::CreditExternalRequest {
            request_id: RequestId::new_v7(),
            account_id: "res_a".into(),
            amount_nano: NanoUsd::new(10_000_000_000), // $10
            source: "stripe".into(),
            meta: json!({}),
        })
        .unwrap();
    ledger
        .credit_external(&brainy_ipc::messages::CreditExternalRequest {
            request_id: RequestId::new_v7(),
            account_id: "user_u".into(),
            amount_nano: NanoUsd::new(5_000_000_000), // $5
            source: "voucher".into(),
            meta: json!({}),
        })
        .unwrap();
    ledger
        .set_reseller_markup("res_a", "*", 2_000, 2_000, now_ms - 1_000) // +20%
        .unwrap();
    ledger
        .create_product(NewProduct {
            id: "prod_pool".into(),
            name: "Shared Pool".into(),
            mapping_mode: MappingMode::Pooled1ToMany,
            allows_stateful: false,
            allows_child_keys: true,
            default_pool_id: Some("pool-main".into()),
        })
        .unwrap();

    let key_auto = "sk-br-auto-1234567890";
    let key_nofail = "sk-br-nofail-1234567890";
    ledger
        .create_virtual_key(NewVirtualKey {
            id: "vk_auto".into(),
            account_id: "user_u".into(),
            parent_key_id: None,
            product_id: "prod_pool".into(),
            raw_key: key_auto.into(),
            name: "Auto Key".into(),
            fallback_mode: FallbackMode::Auto,
            pinned_slot_id: None,
            credit_limit_nano: None,
            max_child_keys: 0,
            rpm_limit: None,
            tpm_limit: None,
            max_concurrency: 10,
            max_tokens_cap: None,
            allowed_models: None,
            allowed_ips: None,
            expires_at_ms: None,
        })
        .unwrap();
    ledger
        .create_virtual_key(NewVirtualKey {
            id: "vk_nofail".into(),
            account_id: "user_u".into(),
            parent_key_id: None,
            product_id: "prod_pool".into(),
            raw_key: key_nofail.into(),
            name: "NoFail Key".into(),
            fallback_mode: FallbackMode::NoFail,
            pinned_slot_id: None,
            credit_limit_nano: None,
            max_child_keys: 0,
            rpm_limit: None,
            tpm_limit: None,
            max_concurrency: 10,
            max_tokens_cap: None,
            allowed_models: None,
            allowed_ips: None,
            expires_at_ms: None,
        })
        .unwrap();

    let sequencer = Arc::new(LedgerSequencer::spawn(ledger, 64).unwrap());
    let ledger_rt_sock = base_dir.join("ledger-rt.sock");
    let ledger_ctrl_sock = base_dir.join("ledger-ctrl.sock");
    let lrt_listener = bind_unix_socket(&ledger_rt_sock).unwrap();
    let lctrl_listener = bind_unix_socket(&ledger_ctrl_sock).unwrap();

    let seq_rt = Arc::clone(&sequencer);
    let lrt_rx = shutdown_rx.clone();
    let ledger_rt_task = tokio::spawn(async move {
        let _ = serve_unix_socket(
            lrt_listener,
            32,
            lrt_rx,
            Arc::new(move |req| {
                let s = Arc::clone(&seq_rt);
                async move { s.handle_rt_request(req).await }
            }),
        )
        .await;
    });
    let seq_ctrl = Arc::clone(&sequencer);
    let lctrl_rx = shutdown_rx.clone();
    let ledger_ctrl_task = tokio::spawn(async move {
        let _ = serve_unix_socket(
            lctrl_listener,
            32,
            lctrl_rx,
            Arc::new(move |req| {
                let s = Arc::clone(&seq_ctrl);
                async move { s.handle_ctrl_request(req).await }
            }),
        )
        .await;
    });

    // 4. Start real brainy-router wired to secrets-rt.sock and mock upstream URLs.
    let router_clock: Arc<dyn RouterClock> = Arc::new(FakeRouterClock::new(now_ms));
    let slots = vec![
        UpstreamSlotConfig {
            slot_id: "tc-1".into(),
            provider: ProviderKind::TencentTokenhub,
            secret_ref: "tc_slot_1".into(),
            access_mode: MappingMode::Pooled1ToMany,
            base_url_override: Some(format!("http://{upstream_addr}/tc/v1")),
            rpm_limit: Some(100),
            tpm_limit: Some(1_000_000),
            rpd_limit: Some(10_000),
            proactive_shift_pct: Some(90),
            enabled: true,
            priority: 1,
        },
        UpstreamSlotConfig {
            slot_id: "or-1".into(),
            provider: ProviderKind::Openrouter,
            secret_ref: "or_slot_1".into(),
            access_mode: MappingMode::Pooled1ToMany,
            base_url_override: Some(format!("http://{upstream_addr}/or/v1")),
            rpm_limit: Some(100),
            tpm_limit: Some(1_000_000),
            rpd_limit: Some(10_000),
            proactive_shift_pct: Some(90),
            enabled: true,
            priority: 1,
        },
    ];
    let pools = vec![RoutingPoolConfig {
        pool_id: "pool-main".into(),
        primary_slot_ids: vec!["tc-1".into()],
        secondary_slot_ids: vec!["or-1".into()],
    }];
    let router = Arc::new(RouterEngine::new(
        catalog,
        slots,
        pools,
        router_clock,
        Arc::new(IpcSecretFetcher::new(secrets_rt_sock)),
    ));
    let router_rt_sock = base_dir.join("router-rt.sock");
    let rrt_listener = bind_unix_socket(&router_rt_sock).unwrap();
    let r_rt = Arc::clone(&router);
    let rrt_rx = shutdown_rx.clone();
    let router_task = tokio::spawn(async move {
        let _ = serve_unix_socket(
            rrt_listener,
            32,
            rrt_rx,
            Arc::new(move |req| {
                let r = Arc::clone(&r_rt);
                async move { r.handle_rt_request(req).await }
            }),
        )
        .await;
    });

    // 5. Start real brainy-gateway!
    let gw_cfg = GatewayConfig::new("gw-e2e", ledger_rt_sock, router_rt_sock, pepper);
    let gw = Arc::new(GatewayServer::new(gw_cfg).unwrap());
    let gw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = gw_listener.local_addr().unwrap();
    let gw_rx = shutdown_rx.clone();
    let gw_task = tokio::spawn(async move {
        let _ = serve_http(gw_listener, gw, gw_rx).await;
    });

    // --- TEST A: Healthz, /v1/models, /v1/me/balance ---
    let (st, _, body) = http_call(gw_addr, Method::GET, "/healthz", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.contains("X25519MLKEM768"));

    let (st, _, body) = http_call(gw_addr, Method::GET, "/v1/models", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.contains("deepseek-v3.2"));

    let (st, _, body) =
        http_call(gw_addr, Method::GET, "/v1/me/balance", Some(key_auto), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.contains("5000000000"));

    // --- TEST B: Normal non-streaming chat completion ---
    let (st, hdrs, body) = http_call(
        gw_addr,
        Method::POST,
        "/v1/chat/completions",
        Some(key_auto),
        Some(json!({
            "model": "deepseek-v3.2",
            "messages": [{"role": "user", "content": "hi"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(hdrs.get("x-brainy-request-id").is_some());
    assert_eq!(
        hdrs.get("x-brainy-served-model")
            .and_then(|v| v.to_str().ok()),
        Some("deepseek-v3.2")
    );
    assert!(body.contains("Hello from primary"));

    // --- TEST C: Stateful /v1/responses blocked on 1:Many key (403) ---
    let (st, _, body) = http_call(
        gw_addr,
        Method::POST,
        "/v1/responses",
        Some(key_auto),
        Some(json!({
            "model": "deepseek-v3.2",
            "input": "hello",
            "store": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(body.contains("stateful_not_allowed"));

    // --- TEST D: Primary returns 429 -> Auto mode respects price ceiling & scrubs provider brand! ---
    tc_force_429.store(true, Ordering::SeqCst);
    let (st, _, body) = http_call(
        gw_addr,
        Method::POST,
        "/v1/chat/completions",
        Some(key_auto),
        Some(json!({
            "model": "deepseek-v3.2",
            "messages": [{"role": "user", "content": "test auto ceiling"}]
        })),
    )
    .await;
    assert!(st.is_server_error() || st == StatusCode::TOO_MANY_REQUESTS);
    assert!(!body.to_ascii_lowercase().contains("tencent"));
    assert!(!body.to_ascii_lowercase().contains("tokenhub"));
    assert!(!body.to_ascii_lowercase().contains("openrouter"));

    // --- TEST E: NoFail key streams SSE via OpenRouter fallback & scrubs ": OPENROUTER PROCESSING" ---
    let (st, hdrs, body) = http_call(
        gw_addr,
        Method::POST,
        "/v1/chat/completions",
        Some(key_nofail),
        Some(json!({
            "model": "deepseek-v3.2",
            "stream": true,
            "messages": [{"role": "user", "content": "stream fallback"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        hdrs.get("content-type").and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    assert!(body.contains(": keepalive"));
    assert!(!body.contains("OPENROUTER"));
    assert!(body.contains("fallback!"));

    // Allow background SSE settlement IPC to finish, then verify ledger integrity & meter outbox!
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let ctrl_client = IpcClient::new(&ledger_ctrl_sock, RetryPolicy::default());
    let integrity = ctrl_client
        .call(&IpcRequest::new(
            1,
            RequestId::new_v7(),
            "e2e-test",
            "ledger.verify_integrity",
            json!({}),
        ))
        .await
        .unwrap();
    assert!(integrity.ok);

    let outbox_resp = ctrl_client
        .call(&IpcRequest::new(
            2,
            RequestId::new_v7(),
            "brainy-meter",
            "outbox.pull",
            serde_json::to_value(OutboxPullRequest {
                consumer_name: "brainy-meter".into(),
                topic: Some("meter".into()),
                after_seq: 0,
                limit: 20,
            })
            .unwrap(),
        ))
        .await
        .unwrap();
    assert!(outbox_resp.ok);
    let pulled: OutboxPullResponse = serde_json::from_value(outbox_resp.payload.unwrap()).unwrap();
    // 2 successful completions (primary JSON + fallback SSE) -> 2 settled meter events!
    assert_eq!(pulled.events.len(), 2);

    let _ = shutdown_tx.send(true);
    let _ = gw_task.await;
    let _ = router_task.await;
    let _ = ledger_rt_task.await;
    let _ = ledger_ctrl_task.await;
    let _ = secrets_task.await;
    let _ = upstream_task.await;
    let _ = std::fs::remove_dir_all(&base_dir);
}
