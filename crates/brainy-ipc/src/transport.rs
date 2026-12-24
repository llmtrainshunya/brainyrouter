// AI Context & Invariants
// Role: Minimal AF_UNIX socket client (bounded hot-swap ECONNREFUSED retry) and bounded concurrent 0600 server runner.
// Pre: Socket paths live inside a private runtime directory (e.g., /run/brainyrouter/*.sock).
// Post: Exchanges correlated v1 IpcRequest/IpcResponse frames with strict timeouts and graceful shutdown draining.
// Invariants: INV-I3 (bounded retry on ECONNREFUSED), C-01 (bounded concurrency semaphore), 0600 socket permissions.

use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Semaphore, watch};

use crate::envelope::{IpcRequest, IpcResponse};
use crate::framing::{FramingError, read_frame, write_frame};

#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_attempts: u8,
    pub initial_backoff: Duration,
    pub io_timeout: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(25),
            io_timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, Error)]
pub enum IpcTransportError {
    #[error("ipc connect/io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("ipc framing error: {0}")]
    Framing(#[from] FramingError),
    #[error("ipc request timed out after {0:?}")]
    Timeout(Duration),
    #[error("ipc response correlation mismatch: expected id {expected}, got {got}")]
    CorrelationMismatch { expected: u64, got: u64 },
}

/// Binds an `AF_UNIX` listener, creating parent directories if needed and enforcing `0600` mode.
pub fn bind_unix_socket(path: impl AsRef<Path>) -> Result<UnixListener, std::io::Error> {
    let path = path.as_ref();
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    if path.exists() {
        std::fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

/// Runs a bounded-concurrency `AF_UNIX` RPC server loop until `shutdown_rx` signals `true`.
pub async fn serve_unix_socket<F, Fut>(
    listener: UnixListener,
    max_concurrent: usize,
    mut shutdown_rx: watch::Receiver<bool>,
    handler: Arc<F>,
) -> Result<(), std::io::Error>
where
    F: Fn(IpcRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = IpcResponse> + Send + 'static,
{
    let permits = Arc::new(Semaphore::new(max_concurrent.max(1)));
    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (mut stream, _) = accepted?;
                let permit = match Arc::clone(&permits).try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => {
                        // Bounded backpressure (DEC-031): shed overload cleanly rather than OOMing.
                        if let Ok(req) = read_frame::<_, IpcRequest>(&mut stream).await {
                            let resp = IpcResponse::err(
                                req.id,
                                req.request_id,
                                "overloaded",
                                "ipc server concurrency limit reached",
                                true,
                            );
                            let _ = write_frame(&mut stream, &resp).await;
                        }
                        continue;
                    }
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Ok(req) = read_frame::<_, IpcRequest>(&mut stream).await {
                        let resp = handler(req).await;
                        let _ = write_frame(&mut stream, &resp).await;
                    }
                });
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct IpcClient {
    socket_path: PathBuf,
    retry: RetryPolicy,
}

impl IpcClient {
    #[must_use]
    pub fn new(socket_path: impl Into<PathBuf>, retry: RetryPolicy) -> Self {
        Self {
            socket_path: socket_path.into(),
            retry,
        }
    }

    pub async fn call(&self, request: &IpcRequest) -> Result<IpcResponse, IpcTransportError> {
        let mut stream = self.connect_with_retry().await?;
        let fut = async {
            write_frame(&mut stream, request).await?;
            let resp: IpcResponse = read_frame(&mut stream).await?;
            Ok::<IpcResponse, IpcTransportError>(resp)
        };
        let resp = tokio::time::timeout(self.retry.io_timeout, fut)
            .await
            .map_err(|_| IpcTransportError::Timeout(self.retry.io_timeout))??;

        if resp.id != request.id {
            return Err(IpcTransportError::CorrelationMismatch {
                expected: request.id,
                got: resp.id,
            });
        }
        Ok(resp)
    }

    async fn connect_with_retry(&self) -> Result<UnixStream, IpcTransportError> {
        let mut attempt: u8 = 0;
        let mut backoff = self.retry.initial_backoff;
        let max_attempts = self.retry.max_attempts.max(1);

        loop {
            attempt = attempt.saturating_add(1);
            match UnixStream::connect(&self.socket_path).await {
                Ok(stream) => return Ok(stream),
                Err(err)
                    if attempt < max_attempts
                        && matches!(
                            err.kind(),
                            std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                        ) =>
                {
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2);
                }
                Err(err) => return Err(IpcTransportError::Io(err)),
            }
        }
    }
}
