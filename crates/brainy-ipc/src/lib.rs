// AI Context & Invariants
// Role: Layer-1 public IPC crate root exposing wire envelopes, length-prefixed framing, messages, and AF_UNIX transport.
// Pre: Callers construct versioned v1 envelopes with UUIDv7 request_ids and compact payloads (<= 4 MiB).
// Post: Re-exports canonical contracts shared across L2 domain modules and L3 edge daemons.
// Invariants: INV-I1 (additive unknown-field tolerance), INV-I2 (no SSE streaming over IPC), L1 depends only on L0.

pub mod envelope;
pub mod framing;
pub mod messages;
pub mod transport;

pub use envelope::{IPC_PROTOCOL_VERSION, IpcError, IpcRequest, IpcResponse};
pub use framing::{FramingError, MAX_FRAME_BYTES, read_frame, write_frame};
pub use transport::{
    IpcClient, IpcTransportError, RetryPolicy, bind_unix_socket, serve_unix_socket,
};
