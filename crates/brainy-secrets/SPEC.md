# brainy-secrets — Module Specification (Layer 2)

## Scope
Isolates all decryptable operator and system secrets (upstream OpenRouter/TokenHub API keys, Stripe keys, SMTP credentials, API-key HMAC/BLAKE3 pepper, JWT keys, future chain keys) outside SQLite in a Unix `pass`-style encrypted directory backed by native Post-Quantum `age` (`ML-KEM-768 + X25519 + ChaCha20-Poly1305`).

## Sockets & I/O Contract
- **`secrets-rt.sock` (read-only, caller-scoped):**
  - `secrets.get { scope, name }` -> checks caller allowlist -> returns `{ value, version }` or `forbidden_scope` / `not_found`.
- **`secrets-ctrl.sock` (admin write/rotate/list):**
  - `secrets.put { scope, name, value }` -> increments version, encrypts with PQ recipient, atomically writes (`temp + fsync + rename`, `0600`) -> `{ version }`.
  - `secrets.list { scope }` -> `{ names[] }`.
  - `secrets.delete { scope, name }` -> `{ deleted: bool }`.

## Caller Scope Authorization Matrix
| Caller | Permitted Read Scopes |
|---|---|
| `brainy-router`, `brainy-meter` | `upstream` |
| `brainy-ledger`, `brainy-gateway` | `auth` |
| `brainy-api` | `auth`, `billing` |
| `brainy-notify` | `notify` |
| `brainy-chain` *(future)* | `chain` |

## Acceptance Tests
- PQ encrypt/decrypt round-trip verifies ciphertext on disk never contains plaintext and increments version on rotation.
- Cross-scope reads fail with `forbidden_scope` regardless of whether target secret exists.
- Path traversal inputs (`../`, `/`, empty) are rejected before filesystem access.
- Live `AF_UNIX` server round-trip over `secrets-ctrl.sock` (put) and `secrets-rt.sock` (scoped get).
