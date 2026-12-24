# brainy-secrets — Module Boot Card (Layer 2)

- **Role:** Dedicated Post-Quantum (`age`/`rage` PQ `ML-KEM-768 + X25519`) file-per-secret store over `AF_UNIX`.
- **Spec:** Read `crates/brainy-secrets/SPEC.md` and `docs/CONTRACTS-AND-INVARIANTS.md` §3.
- **Allowed Deps:** `brainy-types` (L0), `brainy-ipc` (L1), `age` (PQ), `zeroize`, minimal `tokio`.
- **Forbidden:** L2 sibling crates, L3 crates, `rusqlite`, `ring`, `openssl-sys`, `gpg`, logging plaintext secrets.
- **Invariants:**
  - Zero secrets ever stored in SQLite; every file is `<dir>/<scope>/<name>.age` (`0600`).
  - Caller namespace scoping strictly enforced on `secrets-rt.sock` (`router->upstream`, `api->auth|billing`, `notify->notify`, `ledger|gateway->auth`, `meter->upstream`, `chain->chain`).
  - Plaintext buffers implement `ZeroizeOnDrop`.
- **Verify:** `cargo test -p brainy-secrets`
