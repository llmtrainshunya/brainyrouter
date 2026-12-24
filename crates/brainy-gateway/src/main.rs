// AI Context & Invariants
// Role: L3 brainy-gateway daemon binary booting PQC rustls (aws-lc-rs), fetching key pepper from secrets-rt.sock, and serving OpenAI HTTP/SSE.
// Pre: ledger-rt.sock, router-rt.sock, and secrets-rt.sock exist under BRAINY_RUN_DIR; BRAINY_GATEWAY_BIND sets TCP listen address.
// Post: Serves OpenAI-compatible endpoints with bounded concurrency and graceful SIGTERM/SIGINT connection draining.
// Invariants: INV-G1 (zero SSE over IPC), INV-G2 (connects strictly to *-rt.sock), DEC-032 (PQC TLS + zero secrets on disk).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use brainy_gateway::{
    DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_CONCURRENT_STREAMS, GatewayConfig, GatewayServer,
    install_pqc_crypto_provider, serve_http,
};
use brainy_ipc::envelope::IpcRequest;
use brainy_ipc::messages::{SecretGetRequest, SecretGetResponse};
use brainy_ipc::{IpcClient, RetryPolicy};
use brainy_types::RequestId;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    install_pqc_crypto_provider();
    if let Err(err) = run().await {
        eprintln!("[brainy-gateway] fatal: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let run_dir = PathBuf::from(
        std::env::var("BRAINY_RUN_DIR").unwrap_or_else(|_| "/run/brainyrouter".into()),
    );
    let bind_addr = std::env::var("BRAINY_GATEWAY_BIND").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let instance_id = std::env::var("BRAINY_INSTANCE_ID").unwrap_or_else(|_| "gw-1".into());
    let max_streams = std::env::var("BRAINY_MAX_STREAMS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MAX_CONCURRENT_STREAMS);

    let pepper = fetch_key_pepper(&run_dir.join("secrets-rt.sock")).await?;

    let mut cfg = GatewayConfig::new(
        instance_id,
        run_dir.join("ledger-rt.sock"),
        run_dir.join("router-rt.sock"),
        pepper,
    );
    cfg.max_body_bytes = DEFAULT_MAX_BODY_BYTES;
    cfg.max_concurrent_streams = max_streams;

    let gw = Arc::new(GatewayServer::new(cfg)?);
    let listener = TcpListener::bind(&bind_addr).await?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let server_task = tokio::spawn(async move {
        let _ = serve_http(listener, gw, shutdown_rx).await;
    });

    wait_shutdown_signal().await;
    let _ = shutdown_tx.send(true);
    let _ = server_task.await;
    Ok(())
}

async fn fetch_key_pepper(secrets_rt: &PathBuf) -> Result<[u8; 32], Box<dyn std::error::Error>> {
    if !secrets_rt.exists() {
        return Ok(*blake3::hash(b"brainyrouter-dev-pepper").as_bytes());
    }
    let client = IpcClient::new(secrets_rt, RetryPolicy::default());
    let payload = serde_json::to_value(SecretGetRequest {
        scope: "auth".into(),
        name: "key_hash_pepper".into(),
    })?;
    let resp = client
        .call(&IpcRequest::new(
            1,
            RequestId::new_v7(),
            "brainy-gateway",
            "secrets.get",
            payload,
        ))
        .await?;
    if !resp.ok {
        return Err("failed to fetch key_hash_pepper from secrets-rt.sock".into());
    }
    let secret: SecretGetResponse =
        serde_json::from_value(resp.payload.unwrap_or(serde_json::Value::Null))?;
    Ok(*blake3::hash(secret.value.as_bytes()).as_bytes())
}

async fn wait_shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
