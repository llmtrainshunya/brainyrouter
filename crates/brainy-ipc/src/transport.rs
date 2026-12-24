// AI Context & Invariants
// Role: Minimal AF_UNIX socket client (with bounded hot-swap ECONNREFUSED retry) and 0600 server binder.
// Pre: Socket paths live inside a private runtime directory (e.g., /run/brainyrouter/*.sock).
// Post: Connects and exchanges correlated v1 IpcRequest/IpcResponse frames with strict timeouts.
// Invariants: INV-I3 (bounded retry on ECONNREFUSED), socket file mode 0600 on bind, no unbounded retries.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use thiserror::Error;
use tokio::net::{UnixListener, UnixStream};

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

/// Binds an `AF_UNIX` listener, removing any stale socket file first and enforcing `0600` mode.
pub fn bind_unix_socket(path: impl AsRef<Path>) -> Result<UnixListener, std::io::Error> {
    let path = path.as_ref();
    if path.exists() {
        std::fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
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
