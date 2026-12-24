// AI Context & Invariants
// Role: Thin AF_UNIX daemon entrypoint for brainy-secrets exposing secrets-rt.sock and secrets-ctrl.sock.
// Pre: BRAINY_SECRETS_DIR, BRAINY_IDENTITY_PATH, and BRAINY_RUN_DIR env vars configured (with sensible defaults).
// Post: Serves caller-scoped PQ secret reads/writes until SIGTERM/SIGINT, then drains and zeroizes on drop.
// Invariants: INV-S1..S3, DEC-028 (graceful SIGTERM shutdown), DEC-030 (split rt/ctrl sockets).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use brainy_ipc::{bind_unix_socket, serve_unix_socket};
use brainy_secrets::{PqSecretStore, handle_ctrl_request, handle_rt_request};
use tokio::sync::watch;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!(r#"{{"module":"brainy-secrets","level":"error","msg":"{err}"}}"#);
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let data_dir = PathBuf::from(
        std::env::var("BRAINY_SECRETS_DIR")
            .unwrap_or_else(|_| "/var/lib/brainyrouter/secrets".into()),
    );
    let identity_path = PathBuf::from(
        std::env::var("BRAINY_IDENTITY_PATH")
            .unwrap_or_else(|_| "/var/lib/brainyrouter/identity.pq.key".into()),
    );
    let run_dir = PathBuf::from(
        std::env::var("BRAINY_RUN_DIR").unwrap_or_else(|_| "/run/brainyrouter".into()),
    );

    let store = Arc::new(PqSecretStore::open_or_init(data_dir, identity_path)?);
    let rt_listener = bind_unix_socket(run_dir.join("secrets-rt.sock"))?;
    let ctrl_listener = bind_unix_socket(run_dir.join("secrets-ctrl.sock"))?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let s_rt = Arc::clone(&store);
    let rt_handle = tokio::spawn(serve_unix_socket(
        rt_listener,
        64,
        shutdown_rx.clone(),
        Arc::new(move |req| {
            let s = Arc::clone(&s_rt);
            async move { handle_rt_request(&s, req) }
        }),
    ));

    let s_ctrl = Arc::clone(&store);
    let ctrl_handle = tokio::spawn(serve_unix_socket(
        ctrl_listener,
        16,
        shutdown_rx,
        Arc::new(move |req| {
            let s = Arc::clone(&s_ctrl);
            async move { handle_ctrl_request(&s, req) }
        }),
    ));

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }

    let _ = shutdown_tx.send(true);
    let _ = rt_handle.await;
    let _ = ctrl_handle.await;
    Ok(())
}
