# BrainyRouter — Task Playbooks (`docs/TASK-PLAYBOOKS.md`)

> Surgical 3–5 step recipes for recurring modular changes. Follow exact files and verify with `cargo xtask check`.

---

## Playbook 1: Add a New Independent Module (4-Stage Lifecycle)
1. **Define Contract First:** Add versioned request/response structs in `crates/brainy-ipc/src/messages.rs` (additive fields, `#[serde(default)]`) and golden JSON fixtures in `crates/brainy-ipc/tests/fixtures/ipc_v1/`.
2. **Create Module Skeleton & Local Docs:**
   - Add `crates/<mod>/Cargo.toml` inheriting `edition.workspace = true`, `rust-version.workspace = true`, `[lints] workspace = true` and depending ONLY on allowed lower layers (`L0`/`L1`).
   - Register in root `Cargo.toml` `[workspace.members]`, `xtask/src/main.rs` layer table, and `docs/REPO-MAP.md`.
   - Write `crates/<mod>/AGENTS.md` (`<= 45` lines) and `crates/<mod>/SPEC.md` (`<= 120` lines) BEFORE coding.
3. **Implement Hermetically (`lib.rs` + thin `main.rs`):** Add 6–8 line `// AI Context & Invariants` header to every core `src/*.rs` file. Write deterministic table-driven unit tests using tempdir/in-memory fixtures (no live external daemons).
4. **Verify & Integrate:** Run `cargo test -p <mod>` then `cargo xtask check`. Wire into `brainy-init` only after standalone tests are green.

---

## Playbook 2: Evolve an IPC Schema Additively (`v: 1`)
1. Add only **optional** fields with `#[serde(default)]` to existing payloads in `crates/brainy-ipc/src/messages.rs` (never rename/remove/retype existing fields without bumping envelope `v`).
2. Add a new golden fixture or extend `crates/brainy-ipc/tests/contract_golden.rs` verifying both old fixtures (missing new fields) and forward fixtures (extra unknown fields) deserialize cleanly.
3. Update `docs/CONTRACTS-AND-INVARIANTS.md` if `PRE`/`POST`/`INV-*` changed.
4. Verify: `cargo test -p brainy-ipc && cargo xtask check`.

---

## Playbook 3: Add a SQLite WAL Migration (`ledger.db` / `usage_logs.db`)
1. Create the next numbered append-only file in `migrations/ledger/000N_<desc>.sql` or `migrations/usage_logs/000N_<desc>.sql` (never edit an already-applied migration).
2. Register the file path in `docs/REPO-MAP.md` and wire into the module's migration slice.
3. Add a migration test exercising both **fresh DB init** and **upgrade from previous version**, running startup twice to prove idempotency, plus invariant check (`SUM(ledger_entries) == accounts.balance_nano`).
4. Verify: `cargo test -p <ledger|meter> && cargo xtask check`.

---

## Playbook 4: Add an Upstream Provider Capability Profile
1. Add the new `ProviderKind` variant in `crates/brainy-types/src/lib.rs` (`snake_case`).
2. Define its Capability Profile in `crates/brainy-router` (supported isolation fields: `user`, `session_id`, `prompt_cache_key`, `stream_options`, rate-limit dimensions, error scrubbing patterns).
3. Add table-driven tests verifying header/body injection caps ($\le 256$ chars), unknown-field safety, and white-label error scrubbing.
4. Update `docs/CONTRACTS-AND-INVARIANTS.md` and run `cargo xtask check`.

---

## Playbook 5: Record a New Decision or Living Constraint
1. Append full rationale as `DEC-0NN` in root `decisions.md` (if architectural/product decision).
2. Add a 1-line summary row in `docs/DECISIONS.md` (`Key Decisions` or `Living Constraints` `C-NN`).
3. If the constraint is mechanically checkable (banned crate, lint, layer rule, line budget), add the assertion to `xtask/src/main.rs` or `deny.toml` in the same commit.
4. Verify: `cargo xtask check` (confirms all `.md` files remain within line budgets).
