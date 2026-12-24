// AI Context & Invariants
// Role: L2 brainy-notify daemon binary serving notify-ctrl.sock and polling ledger-ctrl.sock notify outbox events.
// Pre: BRAINY_DATA_DIR is writable for notify.db; BRAINY_RUN_DIR holds ledger-ctrl.sock and secrets-rt.sock.
// Post: Drains notify outbox topic continuously and serves notify.dispatch over AF_UNIX until SIGTERM/SIGINT.
// Invariants: INV-N1 (SSRF IP guard on all outbound webhooks), DEC-016 (dual-recipient alerts), graceful shutdown.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use brainy_ipc::envelope::IpcRequest;
use brainy_ipc::messages::{SecretGetRequest, SecretGetResponse};
use brainy_ipc::{IpcClient, RetryPolicy, bind_unix_socket, serve_unix_socket};
use brainy_notify::{DEFAULT_COOLDOWN_MS, NotifyEngine, StderrAlertTransport, SystemNotifyClock};
use brainy_types::RequestId;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("[brainy-notify] fatal: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let data_dir = PathBuf::from(
        std::env::var("BRAINY_DATA_DIR").unwrap_or_else(|_| "/var/lib/brainyrouter".into()),
    );
    let run_dir = PathBuf::from(
        std::env::var("BRAINY_RUN_DIR").unwrap_or_else(|_| "/run/brainyrouter".into()),
    );

    let signing_key = fetch_webhook_key(&run_dir.join("secrets-rt.sock")).await;
    let engine = Arc::new(NotifyEngine::open(
        data_dir.join("notify.db"),
        signing_key,
        DEFAULT_COOLDOWN_MS,
        Arc::new(SystemNotifyClock),
        Arc::new(StderrAlertTransport),
    )?);

    let ctrl_listener = bind_unix_socket(run_dir.join("notify-ctrl.sock"))?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let eng_srv = Arc::clone(&engine);
    let srv_rx = shutdown_rx.clone();
    let srv_task = tokio::spawn(async move {
        let _ = serve_unix_socket(
            ctrl_listener,
            32,
            srv_rx,
            Arc::new(move |req| {
                let e = Arc::clone(&eng_srv);
                async move { e.handle_ctrl_request(req) }
            }),
        )
        .await;
    });

    let ledger_ctrl = IpcClient::new(run_dir.join("ledger-ctrl.sock"), RetryPolicy::default());
    let eng_poll = Arc::clone(&engine);
    let mut poll_rx = shutdown_rx.clone();
    let poll_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = poll_rx.changed() => {
                    if *poll_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let _ = eng_poll.drain_once(&ledger_ctrl).await;
                }
            }
        }
    });

    wait_shutdown_signal().await;
    let _ = shutdown_tx.send(true);
    let _ = srv_task.await;
    let _ = poll_task.await;
    Ok(())
}

async fn fetch_webhook_key(secrets_rt: &PathBuf) -> [u8; 32] {
    if secrets_rt.exists() {
        let client = IpcClient::new(secrets_rt, RetryPolicy::default());
        if let Ok(payload) = serde_json::to_value(SecretGetRequest {
            scope: "notify".into(),
            name: "webhook_signing_key".into(),
        }) && let Ok(resp) = client
            .call(&IpcRequest::new(
                1,
                RequestId::new_v7(),
                "brainy-notify",
                "secrets.get",
                payload,
            ))
            .await
            && resp.ok
            && let Ok(sec) =
                serde_json::from_value::<SecretGetResponse>(resp.payload.unwrap_or_default())
        {
            return *blake3::hash(sec.value.as_bytes()).as_bytes();
        }
    }
    *blake3::hash(b"brainyrouter-dev-webhook-key").as_bytes()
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
