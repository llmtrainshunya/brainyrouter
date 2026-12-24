-- BrainyRouter usage_logs.db initial schema (Two-Sided Metering & Drift Reconciliation, DEC-008/DEC-015)

CREATE TABLE IF NOT EXISTS upstream_meter_events (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id              TEXT NOT NULL UNIQUE,
    upstream_slot_id        TEXT NOT NULL,
    provider_kind           TEXT NOT NULL,
    upstream_generation_id  TEXT,
    requested_model         TEXT NOT NULL,
    served_model            TEXT NOT NULL,
    fallback_mode           TEXT NOT NULL,
    is_fallback             INTEGER NOT NULL DEFAULT 0,
    price_version_id        TEXT,
    input_tokens            INTEGER NOT NULL,
    output_tokens           INTEGER NOT NULL,
    cached_read_tokens      INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens      INTEGER NOT NULL DEFAULT 0,
    reasoning_tokens        INTEGER NOT NULL DEFAULT 0,
    upstream_cost_nano      INTEGER NOT NULL,
    ttft_ms                 INTEGER,
    total_ms                INTEGER,
    disconnected_early      INTEGER NOT NULL DEFAULT 0,
    created_at              INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_upstream_meter_slot_time
    ON upstream_meter_events(upstream_slot_id, created_at);

CREATE TABLE IF NOT EXISTS downstream_usage_logs (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id              TEXT NOT NULL,
    account_id              TEXT NOT NULL,
    ancestor_path           TEXT NOT NULL,
    virtual_key_id          TEXT NOT NULL,
    served_model            TEXT NOT NULL,
    price_version_id        TEXT,
    input_tokens            INTEGER NOT NULL,
    output_tokens           INTEGER NOT NULL,
    buy_cost_nano           INTEGER NOT NULL,
    sell_price_nano         INTEGER NOT NULL,
    margin_nano             INTEGER NOT NULL,
    created_at              INTEGER NOT NULL,
    UNIQUE(request_id, account_id)
);

CREATE INDEX IF NOT EXISTS idx_downstream_usage_account_time
    ON downstream_usage_logs(account_id, created_at);
CREATE INDEX IF NOT EXISTS idx_downstream_usage_ancestor_time
    ON downstream_usage_logs(ancestor_path, created_at);

CREATE TABLE IF NOT EXISTS upstream_balance_snapshots (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    upstream_slot_id        TEXT NOT NULL,
    reported_balance_nano   INTEGER NOT NULL,
    internal_spend_nano     INTEGER NOT NULL,
    drift_nano              INTEGER NOT NULL,
    created_at              INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_upstream_snapshots_slot_time
    ON upstream_balance_snapshots(upstream_slot_id, created_at);

CREATE TABLE IF NOT EXISTS meter_cursor_state (
    consumer_name           TEXT PRIMARY KEY,
    last_processed_seq      INTEGER NOT NULL DEFAULT 0,
    updated_at              INTEGER NOT NULL
);
