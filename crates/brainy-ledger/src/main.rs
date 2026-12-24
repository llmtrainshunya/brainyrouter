// AI Context & Invariants
// Role: Thin AF_UNIX daemon for brainy-ledger serving ledger-rt.sock, ledger-ctrl.sock, and background TTL reaper.
// Pre: BRAINY_LEDGER_DB and BRAINY_RUN_DIR configured; optional BRAINY_SECRETS_RT_SOCK for auth/key_pepper.
// Post: Runs single-writer sequencer + concurrent WAL readers until SIGTERM, then checkpoints WAL cleanly.
// Invariants: DEC-025 (TTL reservation reaper), DEC-028 (WAL checkpoint on shutdown), DEC-030 (split rt/ctrl sockets).

#![deny(clippy::float_arithmetic)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use brainy_ipc::messages::{SecretGetRequest, SecretGetResponse};
use brainy_ipc::{IpcClient, IpcRequest, RetryPolicy, bind_unix_socket, serve_unix_socket};
use brainy_ledger::{LedgerEngine, LedgerSequencer, SystemClock};
use brainy_types::RequestId;
use tokio::sync::watch;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!(r#"{{"module":"brainy-ledger","level":"error","msg":"{err}"}}"#);
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let db_path = PathBuf::from(
        std::env::var("BRAINY_LEDGER_DB")
            .unwrap_or_else(|_| "/var/lib/brainyrouter/ledger.db".into()),
    );
    let run_dir = PathBuf::from(
        std::env::var("BRAINY_RUN_DIR").unwrap_or_else(|_| "/run/brainyrouter".into()),
    );
    let pepper = load_key_pepper(&run_dir).await;

    let engine = LedgerEngine::open(&db_path, pepper, Arc::new(SystemClock))?;
    let seq = Arc::new(LedgerSequencer::spawn(engine, 512)?);

    let rt_listener = bind_unix_socket(run_dir.join("ledger-rt.sock"))?;
    let ctrl_listener = bind_unix_socket(run_dir.join("ledger-ctrl.sock"))?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let seq_rt = Arc::clone(&seq);
    let rt_task = tokio::spawn(serve_unix_socket(
        rt_listener,
        256,
        shutdown_rx.clone(),
        Arc::new(move |req| {
            let s = Arc::clone(&seq_rt);
            async move { s.handle_rt_request(req).await }
        }),
    ));

    let seq_ctrl = Arc::clone(&seq);
    let ctrl_task = tokio::spawn(serve_unix_socket(
        ctrl_listener,
        64,
        shutdown_rx.clone(),
        Arc::new(move |req| {
            let s = Arc::clone(&seq_ctrl);
            async move { s.handle_ctrl_request(req).await }
        }),
    ));

    // Periodic TTL reservation crash-recovery reaper (DEC-025).
    let seq_reaper = Arc::clone(&seq);
    let mut reaper_rx = shutdown_rx;
    let reaper_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        loop {
            tokio::select! {
                _ = reaper_rx.changed() => {
                    if *reaper_rx.borrow() {
                        break;
                    }
                }
                _ = interval.tick() => {
                    let _ = seq_reaper.reap_expired().await;
                }
            }
        }
    });

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }

    let _ = shutdown_tx.send(true);
    let _ = rt_task.await;
    let _ = ctrl_task.await;
    let _ = reaper_task.await;
    let _ = seq.checkpoint().await;
    Ok(())
}

async fn load_key_pepper(run_dir: &std::path::Path) -> [u8; 32] {
    let sock = std::env::var("BRAINY_SECRETS_RT_SOCK")
        .map(PathBuf::from)
        .unwrap_or_else(|_| run_dir.join("secrets-rt.sock"));
    if sock.exists() {
        let client = IpcClient::new(sock, RetryPolicy::default());
        if let Ok(payload) = serde_json::to_value(SecretGetRequest {
            scope: "auth".into(),
            name: "key_pepper".into(),
        }) {
            let req = IpcRequest::new(
                1,
                RequestId::new_v7(),
                "brainy-ledger",
                "secrets.get",
                payload,
            );
            if let Ok(resp) = client.call(&req).await
                && resp.ok
                && let Some(p) = resp.payload
                && let Ok(parsed) = serde_json::from_value::<SecretGetResponse>(p)
            {
                return *blake3::hash(parsed.value.as_bytes()).as_bytes();
            }
        }
    }
    let fallback =
        std::env::var("BRAINY_DEV_PEPPER").unwrap_or_else(|_| "brainy-dev-pepper".into());
    *blake3::hash(fallback.as_bytes()).as_bytes()
}
