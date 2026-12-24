// AI Context & Invariants
// Role: Layer-2 Post-Quantum (age ML-KEM-768 + X25519) file-per-secret store with caller-scoped authorization and zeroize.
// Pre: Secret scopes and names match [a-zA-Z0-9._-] (1..=128 chars); identity file has 0600 permissions.
// Post: Stores versioned secrets atomically (temp + fsync + rename) as .age PQ ciphertext files; wipes RAM via ZeroizeOnDrop.
// Invariants: INV-S1 (zero secrets in SQLite), INV-S2 (zeroize buffers), INV-S3 (strict caller scope isolation, no existence leak).

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use age::secrecy::ExposeSecret;
use brainy_ipc::messages::{
    SecretGetRequest, SecretGetResponse, SecretListRequest, SecretListResponse, SecretPutRequest,
    SecretPutResponse,
};
use brainy_ipc::{IpcRequest, IpcResponse};
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;
use zeroize::{Zeroize, ZeroizeOnDrop};

const ALLOWED_SCOPES: &[&str] = &["upstream", "auth", "billing", "notify", "chain"];

#[derive(Debug, Error)]
pub enum SecretsError {
    #[error("invalid identifier '{0}': must be 1..=128 chars of [a-zA-Z0-9._-] without '..'")]
    InvalidIdentifier(String),
    #[error("unknown secret scope '{0}'")]
    UnknownScope(String),
    #[error("caller '{caller}' is not authorized to access scope '{scope}'")]
    ForbiddenScope { caller: String, scope: String },
    #[error("secret not found: {scope}/{name}")]
    NotFound { scope: String, name: String },
    #[error("pq age crypto error: {0}")]
    Crypto(String),
    #[error("filesystem i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json codec error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Plaintext secret wrapper that wipes memory automatically when dropped (`INV-S2`).
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretValue {
    inner: String,
}

impl SecretValue {
    #[must_use]
    pub fn new(value: String) -> Self {
        Self { inner: value }
    }

    #[must_use]
    pub fn expose(&self) -> &str {
        &self.inner
    }
}

#[derive(Serialize, Deserialize, Zeroize, ZeroizeOnDrop)]
struct StoredSecretPayload {
    version: u64,
    value: String,
}

/// Validates caller -> scope least-privilege policy (`DEC-032`, `INV-S3`).
pub fn authorize_caller_scope(caller: &str, scope: &str) -> Result<(), SecretsError> {
    if !ALLOWED_SCOPES.contains(&scope) {
        return Err(SecretsError::UnknownScope(scope.to_string()));
    }
    let allowed = match caller {
        "brainy-router" | "brainy-meter" => scope == "upstream",
        "brainy-ledger" | "brainy-gateway" => scope == "auth",
        "brainy-api" => matches!(scope, "auth" | "billing"),
        "brainy-notify" => scope == "notify",
        "brainy-chain" => scope == "chain",
        _ => false,
    };
    if !allowed {
        return Err(SecretsError::ForbiddenScope {
            caller: caller.to_string(),
            scope: scope.to_string(),
        });
    }
    Ok(())
}

fn validate_segment(seg: &str) -> Result<(), SecretsError> {
    if seg.is_empty()
        || seg.len() > 128
        || seg == "."
        || seg == ".."
        || seg.contains("..")
        || !seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(SecretsError::InvalidIdentifier(seg.to_string()));
    }
    Ok(())
}

/// Post-Quantum `age` (`ML-KEM-768 + X25519`) file-per-secret store.
pub struct PqSecretStore {
    root_dir: PathBuf,
    identity: age::pq::Identity,
    recipient: age::pq::Recipient,
}

impl PqSecretStore {
    /// Opens an existing store or generates a fresh hybrid PQ identity (`0600`) at `identity_path`.
    pub fn open_or_init(
        root_dir: impl Into<PathBuf>,
        identity_path: impl AsRef<Path>,
    ) -> Result<Self, SecretsError> {
        let root_dir = root_dir.into();
        fs::create_dir_all(&root_dir)?;
        fs::set_permissions(&root_dir, fs::Permissions::from_mode(0o700))?;

        let identity_path = identity_path.as_ref();
        let identity = if identity_path.exists() {
            let mut raw = fs::read_to_string(identity_path)?;
            let parsed = raw
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty() && !l.starts_with('#'))
                .ok_or_else(|| SecretsError::Crypto("empty pq identity file".to_string()))
                .and_then(|line| {
                    age::pq::Identity::from_str(line)
                        .map_err(|e| SecretsError::Crypto(format!("invalid pq identity: {e}")))
                });
            raw.zeroize();
            parsed?
        } else {
            if let Some(parent) = identity_path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            let id = age::pq::Identity::generate();
            let mut key_text = id.to_string().expose_secret().to_string();
            key_text.push('\n');
            write_atomic_0600(identity_path, key_text.as_bytes())?;
            key_text.zeroize();
            id
        };

        let recipient = identity.to_public();
        Ok(Self {
            root_dir,
            identity,
            recipient,
        })
    }

    fn secret_path(&self, scope: &str, name: &str) -> Result<PathBuf, SecretsError> {
        if !ALLOWED_SCOPES.contains(&scope) {
            return Err(SecretsError::UnknownScope(scope.to_string()));
        }
        validate_segment(name)?;
        Ok(self.root_dir.join(scope).join(format!("{name}.age")))
    }

    /// Writes or rotates a secret atomically as a PQ `.age` file and returns the new version.
    pub fn put(&self, scope: &str, name: &str, value: &str) -> Result<u64, SecretsError> {
        let path = self.secret_path(scope, name)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
        }
        let next_version = match self.read_raw(&path, scope, name) {
            Ok(existing) => existing.version.saturating_add(1),
            Err(SecretsError::NotFound { .. }) => 1,
            Err(err) => return Err(err),
        };
        let payload = StoredSecretPayload {
            version: next_version,
            value: value.to_string(),
        };
        let mut plaintext = serde_json::to_vec(&payload)?;
        let recipients: [&dyn age::Recipient; 1] = [&self.recipient];
        let encryptor = age::Encryptor::with_recipients(recipients.into_iter())
            .map_err(|e| SecretsError::Crypto(e.to_string()))?;
        let mut ciphertext = Vec::new();
        {
            let mut writer = encryptor
                .wrap_output(&mut ciphertext)
                .map_err(|e| SecretsError::Crypto(e.to_string()))?;
            writer.write_all(&plaintext)?;
            writer.finish()?;
        }
        plaintext.zeroize();
        write_atomic_0600(&path, &ciphertext)?;
        Ok(next_version)
    }

    /// Reads a secret enforcing caller-scope authorization (`INV-S3`).
    pub fn get_for_caller(
        &self,
        caller: &str,
        scope: &str,
        name: &str,
    ) -> Result<(SecretValue, u64), SecretsError> {
        // Always authorize caller scope BEFORE checking file existence (no existence leak).
        authorize_caller_scope(caller, scope)?;
        let path = self.secret_path(scope, name)?;
        let payload = self.read_raw(&path, scope, name)?;
        Ok((SecretValue::new(payload.value.clone()), payload.version))
    }

    pub fn list(&self, scope: &str) -> Result<Vec<String>, SecretsError> {
        if !ALLOWED_SCOPES.contains(&scope) {
            return Err(SecretsError::UnknownScope(scope.to_string()));
        }
        let dir = self.root_dir.join(scope);
        if !dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut names = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let s = fname.to_string_lossy();
            if let Some(stem) = s.strip_suffix(".age") {
                names.push(stem.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    pub fn delete(&self, scope: &str, name: &str) -> Result<bool, SecretsError> {
        let path = self.secret_path(scope, name)?;
        if !path.exists() {
            return Ok(false);
        }
        fs::remove_file(path)?;
        Ok(true)
    }

    fn read_raw(
        &self,
        path: &Path,
        scope: &str,
        name: &str,
    ) -> Result<StoredSecretPayload, SecretsError> {
        if !path.is_file() {
            return Err(SecretsError::NotFound {
                scope: scope.to_string(),
                name: name.to_string(),
            });
        }
        let ciphertext = fs::read(path)?;
        let decryptor = age::Decryptor::new(ciphertext.as_slice())
            .map_err(|e| SecretsError::Crypto(e.to_string()))?;
        let identities: [&dyn age::Identity; 1] = [&self.identity];
        let mut reader = decryptor
            .decrypt(identities.into_iter())
            .map_err(|e| SecretsError::Crypto(e.to_string()))?;
        let mut plaintext = Vec::new();
        reader.read_to_end(&mut plaintext)?;
        let parsed = serde_json::from_slice::<StoredSecretPayload>(&plaintext);
        plaintext.zeroize();
        Ok(parsed?)
    }
}

fn write_atomic_0600(path: &Path, data: &[u8]) -> Result<(), std::io::Error> {
    let tmp = path.with_extension(format!("tmp.{}", brainy_types::RequestId::new_v7()));
    {
        let mut f: File = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.set_permissions(fs::Permissions::from_mode(0o600))?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Handles read-only runtime IPC requests on `secrets-rt.sock`.
pub fn handle_rt_request(store: &Arc<PqSecretStore>, req: IpcRequest) -> IpcResponse {
    if req.op != "secrets.get" {
        return IpcResponse::err(
            req.id,
            req.request_id,
            "unsupported_op",
            format!("secrets-rt.sock only supports secrets.get, got {}", req.op),
            false,
        );
    }
    let parsed: SecretGetRequest = match serde_json::from_value(req.payload) {
        Ok(p) => p,
        Err(e) => {
            return IpcResponse::err(
                req.id,
                req.request_id,
                "invalid_payload",
                e.to_string(),
                false,
            );
        }
    };
    match store.get_for_caller(&req.caller, &parsed.scope, &parsed.name) {
        Ok((val, version)) => {
            let body = SecretGetResponse {
                value: val.expose().to_string(),
                version,
            };
            match serde_json::to_value(body) {
                Ok(v) => IpcResponse::ok(req.id, req.request_id, v),
                Err(e) => {
                    IpcResponse::err(req.id, req.request_id, "codec_error", e.to_string(), false)
                }
            }
        }
        Err(err) => map_err(req.id, req.request_id, err),
    }
}

/// Handles administrative control IPC requests on `secrets-ctrl.sock`.
pub fn handle_ctrl_request(store: &Arc<PqSecretStore>, req: IpcRequest) -> IpcResponse {
    match req.op.as_str() {
        "secrets.put" => {
            let parsed: SecretPutRequest = match serde_json::from_value(req.payload) {
                Ok(p) => p,
                Err(e) => {
                    return IpcResponse::err(
                        req.id,
                        req.request_id,
                        "invalid_payload",
                        e.to_string(),
                        false,
                    );
                }
            };
            match store.put(&parsed.scope, &parsed.name, &parsed.value) {
                Ok(version) => match serde_json::to_value(SecretPutResponse { version }) {
                    Ok(v) => IpcResponse::ok(req.id, req.request_id, v),
                    Err(e) => IpcResponse::err(
                        req.id,
                        req.request_id,
                        "codec_error",
                        e.to_string(),
                        false,
                    ),
                },
                Err(err) => map_err(req.id, req.request_id, err),
            }
        }
        "secrets.list" => {
            let parsed: SecretListRequest = match serde_json::from_value(req.payload) {
                Ok(p) => p,
                Err(e) => {
                    return IpcResponse::err(
                        req.id,
                        req.request_id,
                        "invalid_payload",
                        e.to_string(),
                        false,
                    );
                }
            };
            match store.list(&parsed.scope) {
                Ok(names) => match serde_json::to_value(SecretListResponse { names }) {
                    Ok(v) => IpcResponse::ok(req.id, req.request_id, v),
                    Err(e) => IpcResponse::err(
                        req.id,
                        req.request_id,
                        "codec_error",
                        e.to_string(),
                        false,
                    ),
                },
                Err(err) => map_err(req.id, req.request_id, err),
            }
        }
        "secrets.delete" => {
            let parsed: SecretGetRequest = match serde_json::from_value(req.payload) {
                Ok(p) => p,
                Err(e) => {
                    return IpcResponse::err(
                        req.id,
                        req.request_id,
                        "invalid_payload",
                        e.to_string(),
                        false,
                    );
                }
            };
            match store.delete(&parsed.scope, &parsed.name) {
                Ok(deleted) => {
                    IpcResponse::ok(req.id, req.request_id, json!({ "deleted": deleted }))
                }
                Err(err) => map_err(req.id, req.request_id, err),
            }
        }
        other => IpcResponse::err(
            req.id,
            req.request_id,
            "unsupported_op",
            format!("unknown secrets-ctrl op: {other}"),
            false,
        ),
    }
}

fn map_err(id: u64, request_id: brainy_types::RequestId, err: SecretsError) -> IpcResponse {
    let code = match err {
        SecretsError::ForbiddenScope { .. } => "forbidden_scope",
        SecretsError::NotFound { .. } => "not_found",
        SecretsError::InvalidIdentifier(_) | SecretsError::UnknownScope(_) => "invalid_argument",
        SecretsError::Crypto(_) | SecretsError::Io(_) | SecretsError::Json(_) => "internal_error",
    };
    IpcResponse::err(id, request_id, code, err.to_string(), false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainy_ipc::{IpcClient, RetryPolicy, bind_unix_socket, serve_unix_socket};
    use brainy_types::RequestId;
    use tokio::sync::watch;

    fn temp_store() -> (PathBuf, PqSecretStore) {
        let dir = std::env::temp_dir().join(format!("brainy-secrets-test-{}", RequestId::new_v7()));
        let id_path = dir.join("identity.pq.key");
        let store = PqSecretStore::open_or_init(dir.join("secrets"), &id_path).unwrap();
        (dir, store)
    }

    #[test]
    fn pq_encrypt_rotate_list_delete_and_ciphertext_hides_plaintext() {
        let (dir, store) = temp_store();
        let v1 = store
            .put("upstream", "openrouter-main", "sk-or-super-secret-1")
            .unwrap();
        assert_eq!(v1, 1);

        // Verify disk file is encrypted PQ age ciphertext and never leaks plaintext.
        let disk_bytes = fs::read(dir.join("secrets/upstream/openrouter-main.age")).unwrap();
        assert!(!disk_bytes.windows(12).any(|w| w == b"super-secret"));

        let (val1, ver1) = store
            .get_for_caller("brainy-router", "upstream", "openrouter-main")
            .unwrap();
        assert_eq!(ver1, 1);
        assert_eq!(val1.expose(), "sk-or-super-secret-1");

        // Rotate in-place.
        let v2 = store
            .put("upstream", "openrouter-main", "sk-or-rotated-2")
            .unwrap();
        assert_eq!(v2, 2);
        let (val2, ver2) = store
            .get_for_caller("brainy-router", "upstream", "openrouter-main")
            .unwrap();
        assert_eq!(ver2, 2);
        assert_eq!(val2.expose(), "sk-or-rotated-2");

        assert_eq!(store.list("upstream").unwrap(), vec!["openrouter-main"]);
        assert!(store.delete("upstream", "openrouter-main").unwrap());
        assert!(!store.delete("upstream", "openrouter-main").unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn caller_scope_authorization_and_path_traversal_blocked() {
        let (dir, store) = temp_store();
        store.put("upstream", "slot-1", "secret-up").unwrap();
        store.put("billing", "stripe_sk", "sk_live_xxx").unwrap();

        let table = [
            ("brainy-router", "upstream", true),
            ("brainy-router", "billing", false),
            ("brainy-router", "auth", false),
            ("brainy-api", "billing", true),
            ("brainy-api", "upstream", false),
            ("brainy-gateway", "auth", true),
            ("brainy-gateway", "upstream", false),
            ("brainy-notify", "notify", true),
            ("brainy-notify", "billing", false),
            ("brainy-chain", "chain", true),
            ("brainy-chain", "upstream", false),
        ];
        for (caller, scope, ok) in table {
            assert_eq!(
                authorize_caller_scope(caller, scope).is_ok(),
                ok,
                "caller={caller}, scope={scope}"
            );
        }

        // Cross-scope read returns ForbiddenScope even if secret does not exist.
        let err = store
            .get_for_caller("brainy-router", "billing", "nonexistent")
            .err()
            .unwrap();
        assert!(matches!(err, SecretsError::ForbiddenScope { .. }));

        // Path traversal rejected.
        for bad in ["../auth/pepper", "a/b", "..", ".", ""] {
            assert!(matches!(
                store.put("upstream", bad, "x"),
                Err(SecretsError::InvalidIdentifier(_))
            ));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn af_unix_rt_and_ctrl_roundtrip() {
        let (dir, store) = temp_store();
        let store = Arc::new(store);
        let rt_sock = dir.join("secrets-rt.sock");
        let ctrl_sock = dir.join("secrets-ctrl.sock");
        let (tx, rx) = watch::channel(false);

        let s_rt = Arc::clone(&store);
        let rt_listener = bind_unix_socket(&rt_sock).unwrap();
        let rt_task = tokio::spawn(serve_unix_socket(
            rt_listener,
            32,
            rx.clone(),
            Arc::new(move |req| {
                let s = Arc::clone(&s_rt);
                async move { handle_rt_request(&s, req) }
            }),
        ));

        let s_ctrl = Arc::clone(&store);
        let ctrl_listener = bind_unix_socket(&ctrl_sock).unwrap();
        let ctrl_task = tokio::spawn(serve_unix_socket(
            ctrl_listener,
            16,
            rx,
            Arc::new(move |req| {
                let s = Arc::clone(&s_ctrl);
                async move { handle_ctrl_request(&s, req) }
            }),
        ));

        let ctrl_client = IpcClient::new(&ctrl_sock, RetryPolicy::default());
        let put_req = IpcRequest::new(
            1,
            RequestId::new_v7(),
            "brainy-api",
            "secrets.put",
            serde_json::to_value(SecretPutRequest {
                scope: "upstream".into(),
                name: "tokenhub-1".into(),
                value: "th-secret-abc".into(),
            })
            .unwrap(),
        );
        let put_resp = ctrl_client.call(&put_req).await.unwrap();
        assert!(put_resp.ok);

        let rt_client = IpcClient::new(&rt_sock, RetryPolicy::default());
        let get_req = IpcRequest::new(
            2,
            RequestId::new_v7(),
            "brainy-router",
            "secrets.get",
            serde_json::to_value(SecretGetRequest {
                scope: "upstream".into(),
                name: "tokenhub-1".into(),
            })
            .unwrap(),
        );
        let get_resp = rt_client.call(&get_req).await.unwrap();
        assert!(get_resp.ok);
        let parsed: SecretGetResponse = serde_json::from_value(get_resp.payload.unwrap()).unwrap();
        assert_eq!(parsed.value, "th-secret-abc");
        assert_eq!(parsed.version, 1);

        // Forbidden caller on rt sock.
        let bad_req = IpcRequest::new(
            3,
            RequestId::new_v7(),
            "brainy-gateway",
            "secrets.get",
            serde_json::to_value(SecretGetRequest {
                scope: "upstream".into(),
                name: "tokenhub-1".into(),
            })
            .unwrap(),
        );
        let bad_resp = rt_client.call(&bad_req).await.unwrap();
        assert!(!bad_resp.ok);
        assert_eq!(bad_resp.error.unwrap().code, "forbidden_scope");

        let _ = tx.send(true);
        let _ = rt_task.await;
        let _ = ctrl_task.await;
        let _ = fs::remove_dir_all(&dir);
    }
}
