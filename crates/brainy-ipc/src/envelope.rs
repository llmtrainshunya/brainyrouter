// AI Context & Invariants
// Role: Versioned v1 IPC request/response wire envelopes with end-to-end UUIDv7 correlation.
// Pre: All messages specify v = IPC_PROTOCOL_VERSION (1), caller identity, op name, and JSON payload.
// Post: Serializes/deserializes envelopes while silently ignoring unknown additive fields for independent upgrades.
// Invariants: INV-I1 (never deny_unknown_fields), DEC-029 (UUIDv7 request_id on every envelope).

use brainy_types::RequestId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Current additive JSON IPC protocol version (`DEC-029`).
pub const IPC_PROTOCOL_VERSION: u16 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IpcRequest {
    pub v: u16,
    pub id: u64,
    pub request_id: RequestId,
    pub caller: String,
    pub op: String,
    #[serde(default)]
    pub payload: Value,
}

impl IpcRequest {
    #[must_use]
    pub fn new(
        id: u64,
        request_id: RequestId,
        caller: impl Into<String>,
        op: impl Into<String>,
        payload: Value,
    ) -> Self {
        Self {
            v: IPC_PROTOCOL_VERSION,
            id,
            request_id,
            caller: caller.into(),
            op: op.into(),
            payload,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcError {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IpcResponse {
    pub v: u16,
    pub id: u64,
    pub request_id: RequestId,
    pub ok: bool,
    #[serde(default)]
    pub payload: Option<Value>,
    #[serde(default)]
    pub error: Option<IpcError>,
}

impl IpcResponse {
    #[must_use]
    pub fn ok(id: u64, request_id: RequestId, payload: Value) -> Self {
        Self {
            v: IPC_PROTOCOL_VERSION,
            id,
            request_id,
            ok: true,
            payload: Some(payload),
            error: None,
        }
    }

    #[must_use]
    pub fn err(
        id: u64,
        request_id: RequestId,
        code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            v: IPC_PROTOCOL_VERSION,
            id,
            request_id,
            ok: false,
            payload: None,
            error: Some(IpcError {
                code: code.into(),
                message: message.into(),
                retryable,
            }),
        }
    }
}
