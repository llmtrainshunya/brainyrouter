// AI Context & Invariants
// Role: L2 brainy-router daemon binary serving router-rt.sock and router-ctrl.sock over AF_UNIX IPC.
// Pre: Provider TOMLs exist under BRAINY_PROVIDERS_DIR (default config/providers) and secrets-rt.sock is reachable.
// Post: Syncs effective-dated supply price schedule to ledger-ctrl.sock on boot and serves bounded IPC until SIGTERM/SIGINT.
// Invariants: Zero secrets on disk; least-privilege split between router-rt.sock and router-ctrl.sock; graceful shutdown.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use brainy_ipc::envelope::IpcRequest;
use brainy_ipc::{IpcClient, RetryPolicy, bind_unix_socket, serve_unix_socket};
use brainy_router::config::{ProviderCatalog, RuntimeTopologyConfig};
use brainy_router::{IpcSecretFetcher, RouterEngine, SystemRouterClock};
use brainy_types::RequestId;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("[brainy-router] fatal: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let providers_dir = PathBuf::from(
        std::env::var("BRAINY_PROVIDERS_DIR").unwrap_or_else(|_| "config/providers".into()),
    );
    let runtime_cfg_path = std::env::var("BRAINY_ROUTER_STATE_PATH")
        .or_else(|_| std::env::var("BRAINY_ROUTER_CONFIG"))
        .ok()
        .map(PathBuf::from);
    let runtime_cfg: Option<RuntimeTopologyConfig> = match &runtime_cfg_path {
        Some(path) if path.exists() => {
            let raw = std::fs::read_to_string(path)?;
            Some(toml::from_str(&raw)?)
        }
        _ => None,
    };

    let catalog = ProviderCatalog::load_from_dir(&providers_dir, runtime_cfg.as_ref())?;
    let (slots, pools, skus) = runtime_cfg
        .map(|c| (c.slots, c.pools, c.skus))
        .unwrap_or_default();

    let run_dir = PathBuf::from(
        std::env::var("BRAINY_RUN_DIR").unwrap_or_else(|_| "/run/brainyrouter".into()),
    );
    let secrets_sock = run_dir.join("secrets-rt.sock");
    let ledger_ctrl_sock = run_dir.join("ledger-ctrl.sock");
    let rt_sock = run_dir.join("router-rt.sock");
    let ctrl_sock = run_dir.join("router-ctrl.sock");

    let mut raw_engine = RouterEngine::new_with_skus(
        catalog,
        slots,
        pools,
        skus,
        Arc::new(SystemRouterClock),
        Arc::new(IpcSecretFetcher::new(secrets_sock)),
    );
    if let Some(path) = runtime_cfg_path {
        raw_engine = raw_engine.with_persistence(path);
    }
    let engine = Arc::new(raw_engine);

    // Best-effort initial supply-schedule push to brainy-ledger (DEC-035).
    if ledger_ctrl_sock.exists() {
        let client = IpcClient::new(&ledger_ctrl_sock, RetryPolicy::default());
        let sched = engine.sync_schedule_request();
        if let Ok(payload) = serde_json::to_value(&sched) {
            let req = IpcRequest::new(
                1,
                RequestId::new_v7(),
                "brainy-router",
                "ledger.sync_supply_schedule",
                payload,
            );
            if let Err(e) = client.call(&req).await {
                eprintln!("[brainy-router] warning: initial schedule sync deferred: {e}");
            }
        }
    }

    let rt_listener = bind_unix_socket(&rt_sock)?;
    let ctrl_listener = bind_unix_socket(&ctrl_sock)?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let eng_rt = Arc::clone(&engine);
    let rt_rx = shutdown_rx.clone();
    let rt_handle = tokio::spawn(async move {
        let _ = serve_unix_socket(
            rt_listener,
            256,
            rt_rx,
            Arc::new(move |req| {
                let e = Arc::clone(&eng_rt);
                async move { e.handle_rt_request(req).await }
            }),
        )
        .await;
    });

    let eng_ctrl = Arc::clone(&engine);
    let ctrl_handle = tokio::spawn(async move {
        let _ = serve_unix_socket(
            ctrl_listener,
            32,
            shutdown_rx,
            Arc::new(move |req| {
                let e = Arc::clone(&eng_ctrl);
                async move { e.handle_ctrl_request(req).await }
            }),
        )
        .await;
    });

    wait_shutdown_signal().await;
    let _ = shutdown_tx.send(true);
    let _ = rt_handle.await;
    let _ = ctrl_handle.await;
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
