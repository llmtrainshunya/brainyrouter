// AI Context & Invariants
// Role: L2 brainy-meter daemon binary serving meter-ctrl.sock and polling ledger-ctrl.sock meter outbox events.
// Pre: BRAINY_DATA_DIR is writable for usage_logs.db; BRAINY_RUN_DIR contains ledger-ctrl.sock.
// Post: Drains meter outbox into two-sided usage_logs.db and serves summary/CSV/drift queries until SIGTERM/SIGINT.
// Invariants: INV-M1 (independent upstream vs downstream metering), INV-M2 (subtree isolation), graceful shutdown.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use brainy_ipc::{IpcClient, RetryPolicy, bind_unix_socket, serve_unix_socket};
use brainy_meter::MeterEngine;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("[brainy-meter] fatal: {err}");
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

    let engine = Arc::new(MeterEngine::open(data_dir.join("usage_logs.db"))?);
    let ctrl_listener = bind_unix_socket(run_dir.join("meter-ctrl.sock"))?;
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
