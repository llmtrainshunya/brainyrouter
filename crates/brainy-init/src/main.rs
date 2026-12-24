// AI Context & Invariants
// Role: L4 minimal PID-1 container supervisor booting daemons in dependency order and draining in reverse order on SIGTERM.
// Pre: Daemon binaries exist in BRAINY_BIN_DIR (or PATH); BRAINY_RUN_DIR and BRAINY_DATA_DIR are writable.
// Post: Supervises secrets -> ledger -> router -> notify -> meter -> gateway with socket readiness probes and restart backoff.
// Invariants: Zero unsafe code; reverse shutdown drains gateway before ledger WAL checkpoint and secrets zeroization.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use tokio::process::{Child, Command};

#[derive(Debug, Clone)]
struct DaemonSpec {
    name: &'static str,
    readiness_sockets: &'static [&'static str],
}

const BOOT_ORDER: &[DaemonSpec] = &[
    DaemonSpec {
        name: "brainy-secrets",
        readiness_sockets: &["secrets-rt.sock", "secrets-ctrl.sock"],
    },
    DaemonSpec {
        name: "brainy-ledger",
        readiness_sockets: &["ledger-rt.sock", "ledger-ctrl.sock"],
    },
    DaemonSpec {
        name: "brainy-router",
        readiness_sockets: &["router-rt.sock", "router-ctrl.sock"],
    },
    DaemonSpec {
        name: "brainy-notify",
        readiness_sockets: &["notify-ctrl.sock"],
    },
    DaemonSpec {
        name: "brainy-meter",
        readiness_sockets: &["meter-ctrl.sock"],
    },
    DaemonSpec {
        name: "brainy-gateway",
        readiness_sockets: &[],
    },
];

struct RunningDaemon {
    spec: DaemonSpec,
    child: Child,
    restarts: u32,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("[brainy-init] fatal: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let run_dir = PathBuf::from(
        std::env::var("BRAINY_RUN_DIR").unwrap_or_else(|_| "/run/brainyrouter".into()),
    );
    let data_dir = PathBuf::from(
        std::env::var("BRAINY_DATA_DIR").unwrap_or_else(|_| "/var/lib/brainyrouter".into()),
    );
    let bin_dir = std::env::var("BRAINY_BIN_DIR").ok().map(PathBuf::from);
    let boot_timeout = Duration::from_millis(
        std::env::var("BRAINY_BOOT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(15_000),
    );
    let drain_timeout = Duration::from_millis(
        std::env::var("BRAINY_DRAIN_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(5_000),
    );

    std::fs::create_dir_all(&run_dir)?;
    std::fs::create_dir_all(&data_dir)?;

    let mut running: Vec<RunningDaemon> = Vec::with_capacity(BOOT_ORDER.len());
    for spec in BOOT_ORDER {
        let child = spawn_daemon(bin_dir.as_deref(), spec.name, &run_dir, &data_dir)?;
        if !spec.readiness_sockets.is_empty() {
            wait_for_sockets(&run_dir, spec.readiness_sockets, boot_timeout).await?;
        }
        eprintln!("[brainy-init] started {}", spec.name);
        running.push(RunningDaemon {
            spec: spec.clone(),
            child,
            restarts: 0,
        });
    }

    supervise_until_shutdown(
        &mut running,
        bin_dir.as_deref(),
        &run_dir,
        &data_dir,
        boot_timeout,
    )
    .await;

    // Reverse-order graceful drain: gateway first -> meter/notify/router -> ledger -> secrets last.
    eprintln!("[brainy-init] shutting down daemons in reverse dependency order...");
    for mut daemon in running.into_iter().rev() {
        stop_daemon(&mut daemon.child, daemon.spec.name, drain_timeout).await;
    }
    Ok(())
}

fn spawn_daemon(
    bin_dir: Option<&Path>,
    name: &str,
    run_dir: &Path,
    data_dir: &Path,
) -> Result<Child, std::io::Error> {
    let program = match bin_dir {
        Some(dir) => dir.join(name),
        None => PathBuf::from(name),
    };
    Command::new(program)
        .env("BRAINY_RUN_DIR", run_dir)
        .env("BRAINY_DATA_DIR", data_dir)
        .spawn()
}

async fn wait_for_sockets(
    run_dir: &Path,
    sockets: &[&str],
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        if sockets.iter().all(|s| run_dir.join(s).exists()) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out after {:?} waiting for sockets {:?}",
                timeout, sockets
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn supervise_until_shutdown(
    running: &mut [RunningDaemon],
    bin_dir: Option<&Path>,
    run_dir: &Path,
    data_dir: &Path,
    boot_timeout: Duration,
) {
    let mut poll = tokio::time::interval(Duration::from_millis(500));
    #[cfg(unix)]
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    loop {
        #[cfg(unix)]
        let shutdown = async {
            if let Some(ref mut term) = sigterm {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            } else {
                let _ = tokio::signal::ctrl_c().await;
            }
        };
        #[cfg(not(unix))]
        let shutdown = async {
            let _ = tokio::signal::ctrl_c().await;
        };

        tokio::select! {
            _ = shutdown => break,
            _ = poll.tick() => {
                for daemon in running.iter_mut() {
                    if let Ok(Some(status)) = daemon.child.try_wait() {
                        daemon.restarts = daemon.restarts.saturating_add(1);
                        let backoff = restart_backoff(daemon.restarts);
                        eprintln!(
                            "[brainy-init] {} exited ({status}); restarting in {:?}",
                            daemon.spec.name, backoff
                        );
                        tokio::time::sleep(backoff).await;
                        match spawn_daemon(bin_dir, daemon.spec.name, run_dir, data_dir) {
                            Ok(new_child) => {
                                daemon.child = new_child;
                                if !daemon.spec.readiness_sockets.is_empty() {
                                    let _ = wait_for_sockets(
                                        run_dir,
                                        daemon.spec.readiness_sockets,
                                        boot_timeout,
                                    )
                                    .await;
                                }
                            }
                            Err(e) => {
                                eprintln!(
                                    "[brainy-init] failed to respawn {}: {e}",
                                    daemon.spec.name
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

async fn stop_daemon(child: &mut Child, name: &str, drain_timeout: Duration) {
    if let Some(pid) = child.id() {
        // Send SIGTERM via standard `kill` utility (zero unsafe code!).
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await;
    }
    if tokio::time::timeout(drain_timeout, child.wait())
        .await
        .is_err()
    {
        eprintln!("[brainy-init] {name} drain timeout exceeded; sending SIGKILL");
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
}

/// Bounded exponential restart backoff: `250ms * 2^(attempt-1)` capped at `10_000ms`.
#[must_use]
pub fn restart_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(6);
    let ms = 250_u64.saturating_mul(1_u64 << shift).min(10_000);
    Duration::from_millis(ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boot_and_reverse_shutdown_order_preserves_invariants() {
        let names: Vec<&str> = BOOT_ORDER.iter().map(|d| d.name).collect();
        assert_eq!(
            names,
            vec![
                "brainy-secrets",
                "brainy-ledger",
                "brainy-router",
                "brainy-notify",
                "brainy-meter",
                "brainy-gateway",
            ]
        );
        // Reverse order guarantees gateway drains before ledger WAL checkpoint and secrets zeroize.
        let rev: Vec<&str> = names.into_iter().rev().collect();
        assert_eq!(rev.first().copied(), Some("brainy-gateway"));
        assert_eq!(rev.last().copied(), Some("brainy-secrets"));
    }

    #[test]
    fn restart_backoff_is_bounded() {
        assert_eq!(restart_backoff(1), Duration::from_millis(250));
        assert_eq!(restart_backoff(2), Duration::from_millis(500));
        assert_eq!(restart_backoff(3), Duration::from_millis(1_000));
        assert_eq!(restart_backoff(20), Duration::from_millis(10_000));
    }
}
