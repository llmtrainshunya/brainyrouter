-- BrainyRouter ledger.db Migration 0002 (SQLite WAL)
-- First-class immutable SKUs (merging products/models/price versions), reseller catalog packaging,
-- Admin-gated appearance names, and built-in access-mode product anchors (DEC-005, DEC-011, DEC-019, DEC-035, DEC-036, DEC-039).

ALTER TABLE accounts ADD COLUMN auto_add_new_skus INTEGER NOT NULL DEFAULT 1;
ALTER TABLE accounts ADD COLUMN default_input_markup_bps INTEGER NOT NULL DEFAULT 0 CHECK (default_input_markup_bps >= 0);
ALTER TABLE accounts ADD COLUMN default_output_markup_bps INTEGER NOT NULL DEFAULT 0 CHECK (default_output_markup_bps >= 0);

ALTER TABLE virtual_keys ADD COLUMN access_mode TEXT CHECK (access_mode IN ('pooled_1_to_many', 'dedicated_1_to_1'));

-- Seed canonical access-mode anchors so SKU-first virtual_keys satisfy 0001 FK without requiring a separate Products UI.
INSERT OR IGNORE INTO products (id, name, mapping_mode, allows_stateful, allows_child_keys, default_pool_id, created_at)
VALUES
    ('sku_pooled_1_to_many', 'SKU Pooled 1:Many', 'pooled_1_to_many', 0, 1, NULL, 0),
    ('sku_dedicated_1_to_1', 'SKU Dedicated 1:1 Stateful', 'dedicated_1_to_1', 1, 0, NULL, 0);

CREATE TABLE IF NOT EXISTS skus (
    id                          TEXT PRIMARY KEY,
    internal_name               TEXT NOT NULL,
    appearance_name             TEXT NOT NULL,
    access_mode                 TEXT NOT NULL CHECK (access_mode IN ('pooled_1_to_many', 'dedicated_1_to_1')),
    allows_stateful             INTEGER NOT NULL DEFAULT 0,
    platform_id                 TEXT NOT NULL,
    upstream_model_id           TEXT NOT NULL,
    provider_currency           TEXT NOT NULL DEFAULT 'USD',
    seller_currency             TEXT NOT NULL DEFAULT 'USD',
    manual_fx_rate_micros       INTEGER NOT NULL DEFAULT 1000000 CHECK (manual_fx_rate_micros > 0),
    buy_input_nano_per_1m       INTEGER NOT NULL CHECK (buy_input_nano_per_1m >= 0),
    buy_output_nano_per_1m      INTEGER NOT NULL CHECK (buy_output_nano_per_1m >= 0),
    base_sell_input_nano_per_1m INTEGER NOT NULL CHECK (base_sell_input_nano_per_1m >= buy_input_nano_per_1m),
    base_sell_output_nano_per_1m INTEGER NOT NULL CHECK (base_sell_output_nano_per_1m >= buy_output_nano_per_1m),
    cache_read_ratio_bps        INTEGER NOT NULL DEFAULT 1000,
    cache_write_ratio_bps       INTEGER NOT NULL DEFAULT 12500,
    reasoning_output_ratio_bps  INTEGER NOT NULL DEFAULT 10000,
    lifecycle_status            TEXT NOT NULL CHECK (lifecycle_status IN ('active', 'deprecated', 'retired')) DEFAULT 'active',
    replaced_by_sku_id          TEXT REFERENCES skus(id),
    retire_at                   INTEGER,
    fallback_sku_ids_json       TEXT NOT NULL DEFAULT '[]',
    created_at                  INTEGER NOT NULL,
    updated_at                  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_skus_appearance ON skus(appearance_name);
CREATE INDEX IF NOT EXISTS idx_skus_lifecycle ON skus(lifecycle_status, retire_at);

CREATE TABLE IF NOT EXISTS reseller_sku_catalog (
    account_id              TEXT NOT NULL REFERENCES accounts(id),
    sku_id                  TEXT NOT NULL REFERENCES skus(id),
    enabled                 INTEGER NOT NULL DEFAULT 1,
    input_markup_bps        INTEGER NOT NULL DEFAULT 0 CHECK (input_markup_bps >= 0),
    output_markup_bps       INTEGER NOT NULL DEFAULT 0 CHECK (output_markup_bps >= 0),
    custom_appearance_name  TEXT,
    updated_at              INTEGER NOT NULL,
    PRIMARY KEY (account_id, sku_id)
);
CREATE INDEX IF NOT EXISTS idx_reseller_sku_alias ON reseller_sku_catalog(account_id, custom_appearance_name);
