use brainy_ipc::messages::{PreflightRequest, RouteDecision, RouterSkuDto};
use brainy_ipc::{
    FramingError, IPC_PROTOCOL_VERSION, IpcClient, IpcRequest, IpcResponse, MAX_FRAME_BYTES,
    RetryPolicy, bind_unix_socket, read_frame, write_frame,
};
use brainy_types::{
    EndpointKind, MappingMode, NanoUsd, ProviderKind, RequestId, SkuLifecycleStatus,
};
use serde_json::json;

#[test]
fn golden_preflight_request_roundtrip_and_unknown_field_tolerance() {
    let raw = include_str!("fixtures/ipc_v1/preflight_request.json");
    let parsed: PreflightRequest = serde_json::from_str(raw).unwrap();
    assert_eq!(parsed.key_prefix, "sk-br-9a8f");
    assert_eq!(parsed.endpoint_kind, EndpointKind::Chat);
    assert_eq!(parsed.est_input_tokens, 1200);

    // Forward-compatibility check (INV-I1): extra additive fields from newer modules MUST be ignored.
    let mut val: serde_json::Value = serde_json::from_str(raw).unwrap();
    val.as_object_mut()
        .unwrap()
        .insert("future_v1_field".to_string(), json!("ignored"));
    let parsed_forward: PreflightRequest = serde_json::from_value(val).unwrap();
    assert_eq!(parsed, parsed_forward);
}

#[test]
fn golden_route_decision_roundtrip_and_unknown_field_tolerance() {
    let raw = include_str!("fixtures/ipc_v1/route_decision.json");
    let parsed: RouteDecision = serde_json::from_str(raw).unwrap();
    assert_eq!(parsed.provider_kind, ProviderKind::TencentTokenhub);
    assert_eq!(
        parsed.route_buy_input_nano_per_1m,
        NanoUsd::new(140_000_000)
    );
    assert!(parsed.injected_body_fields.include_usage);

    let mut val: serde_json::Value = serde_json::from_str(raw).unwrap();
    val.as_object_mut()
        .unwrap()
        .insert("future_routing_hint".to_string(), json!({"score": 99}));
    let parsed_forward: RouteDecision = serde_json::from_value(val).unwrap();
    assert_eq!(parsed, parsed_forward);
}

#[test]
fn golden_router_sku_roundtrip_and_unknown_field_tolerance() {
    let raw = include_str!("fixtures/ipc_v1/upsert_router_sku.json");
    let parsed: RouterSkuDto = serde_json::from_str(raw).unwrap();
    assert_eq!(parsed.sku_id, "101");
    assert_eq!(parsed.access_mode, MappingMode::Pooled1ToMany);
    assert_eq!(parsed.lifecycle_status, SkuLifecycleStatus::Active);
    assert_eq!(parsed.provider_currency, "USD");
    assert_eq!(parsed.key_bindings.len(), 1);
    assert!(parsed.key_bindings[0].enabled);

    let mut val: serde_json::Value = serde_json::from_str(raw).unwrap();
    val.as_object_mut()
        .unwrap()
        .insert("future_sku_meta".to_string(), json!({"promo": true}));
    let parsed_forward: RouterSkuDto = serde_json::from_value(val).unwrap();
    assert_eq!(parsed, parsed_forward);
}

#[tokio::test]
async fn framing_rejects_oversized_header_without_allocating() {
    let oversized_len = (MAX_FRAME_BYTES as u32) + 1;
    let header_bytes = oversized_len.to_be_bytes();
    let mut cursor = &header_bytes[..];
    let err = read_frame::<_, IpcRequest>(&mut cursor).await.unwrap_err();
    assert!(matches!(err, FramingError::FrameTooLarge { .. }));
}

#[tokio::test]
async fn unix_socket_roundtrip_correlates_request_id() {
    let req_id = RequestId::new_v7();
    let sock_path = std::env::temp_dir().join(format!("brainy-ipc-test-{req_id}.sock"));
    let listener = bind_unix_socket(&sock_path).unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let req: IpcRequest = read_frame(&mut stream).await.unwrap();
        assert_eq!(req.v, IPC_PROTOCOL_VERSION);
        assert_eq!(req.op, "ledger.preflight");
        let resp = IpcResponse::ok(req.id, req.request_id, json!({"allowed": true}));
        write_frame(&mut stream, &resp).await.unwrap();
    });

    let client = IpcClient::new(&sock_path, RetryPolicy::default());
    let req = IpcRequest::new(7, req_id, "brainy-gateway", "ledger.preflight", json!({}));
    let resp = client.call(&req).await.unwrap();
    assert!(resp.ok);
    assert_eq!(resp.id, 7);
    assert_eq!(resp.request_id, req_id);
    assert_eq!(resp.payload, Some(json!({"allowed": true})));

    server.await.unwrap();
    let _ = std::fs::remove_file(&sock_path);
}
