-- BrainyRouter ledger.db Migration 0001 (SQLite WAL)
-- Monetary units: INTEGER (i64) USD nano-dollars (1 USD = 1_000_000_000). Timestamps: UTC epoch ms.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version     INTEGER PRIMARY KEY,
    applied_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
    id                      TEXT PRIMARY KEY,
    parent_id               TEXT REFERENCES accounts(id),
    role                    TEXT NOT NULL CHECK (role IN ('root', 'reseller', 'user')),
    email                   TEXT NOT NULL UNIQUE,
    password_hash           TEXT NOT NULL,
    status                  TEXT NOT NULL CHECK (status IN ('active', 'frozen_funds', 'suspended', 'revoked')),
    balance_nano            INTEGER NOT NULL DEFAULT 0,
    reserved_nano           INTEGER NOT NULL DEFAULT 0,
    escrowed_nano           INTEGER NOT NULL DEFAULT 0,
    low_balance_alert_nano  INTEGER NOT NULL DEFAULT 0,
    can_alias_models        INTEGER NOT NULL DEFAULT 0,
    depth                   INTEGER NOT NULL DEFAULT 0 CHECK (depth <= 64),
    ancestor_path           TEXT NOT NULL,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_accounts_parent ON accounts(parent_id);
CREATE INDEX IF NOT EXISTS idx_accounts_path ON accounts(ancestor_path);

CREATE TABLE IF NOT EXISTS products (
    id                  TEXT PRIMARY KEY,
    name                TEXT NOT NULL UNIQUE,
    mapping_mode        TEXT NOT NULL CHECK (mapping_mode IN ('pooled_1_to_many', 'dedicated_1_to_1')),
    allows_stateful     INTEGER NOT NULL DEFAULT 0,
    allows_child_keys   INTEGER NOT NULL DEFAULT 1,
    default_pool_id     TEXT,
    created_at          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS virtual_keys (
    id                  TEXT PRIMARY KEY,
    account_id          TEXT NOT NULL REFERENCES accounts(id),
    parent_key_id       TEXT REFERENCES virtual_keys(id),
    product_id          TEXT NOT NULL REFERENCES products(id),
    key_prefix          TEXT NOT NULL,
    key_hash            BLOB NOT NULL UNIQUE,
    name                TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('active', 'frozen_funds', 'suspended', 'revoked')),
    fallback_mode       TEXT NOT NULL CHECK (fallback_mode IN ('strict', 'auto', 'no_fail')) DEFAULT 'auto',
    pinned_slot_id      TEXT,
    credit_limit_nano   INTEGER,
    used_credit_nano    INTEGER NOT NULL DEFAULT 0,
    max_child_keys      INTEGER NOT NULL DEFAULT 0,
    rpm_limit           INTEGER,
    tpm_limit           INTEGER,
    max_concurrency     INTEGER NOT NULL DEFAULT 5,
    max_tokens_cap      INTEGER,
    allowed_models_json TEXT,
    allowed_ips_json    TEXT,
    expires_at          INTEGER,
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_vkeys_account ON virtual_keys(account_id);
CREATE INDEX IF NOT EXISTS idx_vkeys_parent ON virtual_keys(parent_key_id);

CREATE TABLE IF NOT EXISTS models (
    id                  TEXT PRIMARY KEY,
    display_name        TEXT NOT NULL,
    lifecycle_status    TEXT NOT NULL CHECK (lifecycle_status IN ('active', 'deprecated', 'retired')) DEFAULT 'active',
    replaced_by_id      TEXT REFERENCES models(id),
    retire_at           INTEGER,
    capabilities_json   TEXT,
    enabled             INTEGER NOT NULL DEFAULT 1,
    updated_at          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS model_price_versions (
    id                          TEXT PRIMARY KEY,
    model_id                    TEXT NOT NULL REFERENCES models(id),
    provider_kind               TEXT NOT NULL,
    is_primary_route            INTEGER NOT NULL DEFAULT 0,
    provider_currency           TEXT NOT NULL DEFAULT 'USD',
    seller_currency             TEXT NOT NULL DEFAULT 'USD',
    manual_fx_rate_micros       INTEGER NOT NULL DEFAULT 1000000,
    base_input_nano_per_1m      INTEGER NOT NULL CHECK (base_input_nano_per_1m >= 0),
    base_output_nano_per_1m     INTEGER NOT NULL CHECK (base_output_nano_per_1m >= 0),
    cache_read_ratio_bps        INTEGER NOT NULL DEFAULT 1000,
    cache_write_ratio_bps       INTEGER NOT NULL DEFAULT 12500,
    reasoning_output_ratio_bps  INTEGER NOT NULL DEFAULT 10000,
    context_tiers_json          TEXT,
    effective_from              INTEGER NOT NULL,
    effective_until             INTEGER,
    created_at                  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_price_ver_lookup ON model_price_versions(model_id, provider_kind, effective_from);

CREATE TABLE IF NOT EXISTS reseller_markup_versions (
    id                  TEXT PRIMARY KEY,
    account_id          TEXT NOT NULL REFERENCES accounts(id),
    model_id            TEXT NOT NULL,
    input_markup_bps    INTEGER NOT NULL CHECK (input_markup_bps >= 0),
    output_markup_bps   INTEGER NOT NULL CHECK (output_markup_bps >= 0),
    effective_from      INTEGER NOT NULL,
    effective_until     INTEGER,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_markup_ver_lookup ON reseller_markup_versions(account_id, model_id, effective_from);

CREATE TABLE IF NOT EXISTS model_aliases (
    owner_account_id    TEXT NOT NULL REFERENCES accounts(id),
    alias_name          TEXT NOT NULL,
    target_model_id     TEXT NOT NULL REFERENCES models(id),
    PRIMARY KEY (owner_account_id, alias_name)
);

CREATE TABLE IF NOT EXISTS reservations (
    request_id          TEXT PRIMARY KEY,
    virtual_key_id      TEXT NOT NULL REFERENCES virtual_keys(id),
    gateway_instance_id TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('reserved', 'settled', 'refunded', 'expired')),
    reserved_chain_json TEXT NOT NULL,
    price_snapshot_json TEXT NOT NULL,
    expires_at          INTEGER NOT NULL,
    created_at          INTEGER NOT NULL,
    finalized_at        INTEGER
);
CREATE INDEX IF NOT EXISTS idx_reservations_expiry ON reservations(status, expires_at);

CREATE TABLE IF NOT EXISTS ledger_entries (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id          TEXT NOT NULL,
    account_id          TEXT NOT NULL REFERENCES accounts(id),
    entry_type          TEXT NOT NULL CHECK (entry_type IN (
                            'topup_external', 'topup_manual', 'payout_external',
                            'voucher_escrow', 'voucher_cancel', 'voucher_redeem',
                            'usage_debit', 'reseller_margin_credit',
                            'reservation_expired', 'admin_adjustment'
                        )),
    amount_nano         INTEGER NOT NULL,
    balance_after_nano  INTEGER NOT NULL,
    counterparty_id     TEXT,
    meta_json           TEXT,
    entry_hash          BLOB NOT NULL,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ledger_account_seq ON ledger_entries(account_id, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_request ON ledger_entries(request_id);

CREATE TABLE IF NOT EXISTS vouchers (
    id                  TEXT PRIMARY KEY,
    code_hash           BLOB NOT NULL UNIQUE,
    code_prefix         TEXT NOT NULL,
    issuer_account_id   TEXT NOT NULL REFERENCES accounts(id),
    scope_subtree_root  TEXT,
    amount_nano         INTEGER NOT NULL CHECK (amount_nano > 0),
    status              TEXT NOT NULL CHECK (status IN ('active', 'redeemed', 'cancelled', 'expired')),
    redeemed_by_id      TEXT REFERENCES accounts(id),
    expires_at          INTEGER,
    created_at          INTEGER NOT NULL,
    redeemed_at         INTEGER
);

CREATE TABLE IF NOT EXISTS outbox_events (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    topic               TEXT NOT NULL,
    event_type          TEXT NOT NULL,
    request_id          TEXT NOT NULL,
    payload_json        TEXT NOT NULL,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_topic_seq ON outbox_events(topic, seq);

CREATE TABLE IF NOT EXISTS outbox_cursors (
    consumer_name       TEXT PRIMARY KEY,
    last_acked_seq      INTEGER NOT NULL DEFAULT 0,
    updated_at          INTEGER NOT NULL
);
