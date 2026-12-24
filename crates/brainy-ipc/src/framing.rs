// AI Context & Invariants
// Role: Bounded async length-prefixed UTF-8 JSON framing ([u32 BE len][bytes]) over byte streams.
// Pre: Frame payload byte length MUST be in 1..=MAX_FRAME_BYTES (4 MiB) before allocation or write.
// Post: Reads/writes complete JSON frames cleanly without partial-read corruption or unbounded RAM growth.
// Invariants: INV-I2 (bounded memory guard on Raspberry Pi), C-01 (no unbounded allocation on untrusted headers).

use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Hard cap per single IPC frame (4 MiB). Large exports must stream multiple smaller frames.
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum FramingError {
    #[error("empty ipc frame (length 0)")]
    EmptyFrame,
    #[error("ipc frame length {len} exceeds maximum {max} bytes")]
    FrameTooLarge { len: usize, max: usize },
    #[error("ipc i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("ipc json codec error: {0}")]
    Json(#[from] serde_json::Error),
}

pub async fn write_frame<W, T>(writer: &mut W, msg: &T) -> Result<(), FramingError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let bytes = serde_json::to_vec(msg)?;
    if bytes.is_empty() {
        return Err(FramingError::EmptyFrame);
    }
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(FramingError::FrameTooLarge {
            len: bytes.len(),
            max: MAX_FRAME_BYTES,
        });
    }
    let len_u32 = u32::try_from(bytes.len()).map_err(|_| FramingError::FrameTooLarge {
        len: bytes.len(),
        max: MAX_FRAME_BYTES,
    })?;
    writer.write_all(&len_u32.to_be_bytes()).await?;
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

pub async fn read_frame<R, T>(reader: &mut R) -> Result<T, FramingError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0_u8; 4];
    reader.read_exact(&mut header).await?;
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 {
        return Err(FramingError::EmptyFrame);
    }
    if len > MAX_FRAME_BYTES {
        return Err(FramingError::FrameTooLarge {
            len,
            max: MAX_FRAME_BYTES,
        });
    }
    let mut buf = vec![0_u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(serde_json::from_slice(&buf)?)
}
