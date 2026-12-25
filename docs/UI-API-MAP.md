# BrainyRouter — Admin, Reseller & End-User UI & API Contract Map (`docs/UI-API-MAP.md`)

> Shapes all `router-ctrl.sock`, `ledger-ctrl.sock`, and `secrets-ctrl.sock` CRUD payloads around real M3 + `Plus Jakarta Sans` UI workflows (`DEC-037`, `DEC-039`). Every external REST endpoint belongs to `brainy-api` (L3) and delegates strictly over `AF_UNIX` IPC.

---

## 1. Admin Console (`role = root`)

### Screen 1: Suppliers & Platforms (`/admin/platforms`)
*Configure upstream network endpoints, white-label scrub rules, protocol capabilities, and default platform-wise rate limits.*

| UI Action | `brainy-api` REST | Backend IPC Op(s) | Key Payload Fields |
|---|---|---|---|
| List platforms | `GET /api/v1/admin/platforms` | `router.list_platforms` | `provider`, `base_url`, `timeout_ttft_ms`, `capabilities`, `limits` (`default_rpm`, `default_tpm`, `default_rpd`, `proactive_shift_pct`, `enforce_account_cap`), `scrub_terms`, `error_rules` |
| Add / edit platform | `PUT /api/v1/admin/platforms/:provider` | `router.upsert_platform` | Full `PlatformConfigDto` (defaults auto-fill new keys & SKU bindings) |

### Screen 2: Upstream API Keys (`/admin/upstream-keys`)
*Manage bought supplier credentials ("stock"). Raw API keys go directly to `brainy-secrets` (`upstream/*`) and never touch SQLite or router disk state.*

| UI Action | `brainy-api` REST | Backend IPC Op(s) | Key Payload Fields |
|---|---|---|---|
| List upstream keys + live health | `GET /api/v1/admin/upstream-keys` | `router.list_upstream_keys` + `router.slot_status` | `upstream_key_id`, `platform_id`, `secret_ref`, `access_mode` (`pooled_1_to_many` \| `dedicated_1_to_1`), `enabled`, `quarantined`, account-wide `rpm`/`tpm`/`rpd` caps |
| Add / edit / rotate key | `PUT /api/v1/admin/upstream-keys/:id` | `secrets.put` (`scope="upstream"`) → `router.upsert_upstream_key` | Optional `raw_api_key` (sent only to `brainy-secrets`), `platform_id`, `access_mode`, optional account caps (UI autofills from Platform defaults), `priority`, `enabled` |

### Screen 3: SKU Catalog & Routing (`/admin/skus`)
*Unified wholesale-to-retail inventory shelf (merges old Products + Models + Price Versions). Includes a dry-run Route Simulator drawer.*

| UI Action | `brainy-api` REST | Backend IPC Op(s) | Key Payload Fields |
|---|---|---|---|
| List SKUs + per-(key, SKU) capacity | `GET /api/v1/admin/skus` | `ledger.list_skus` + `router.list_skus` + `router.sku_capacity` | `sku_id`, `internal_name`, `appearance_name`, `access_mode`, `platform_id`, `upstream_model_id`, `buy_*` / `base_sell_*` nano-USD, `lifecycle_status`, `replaced_by_sku_id`, `retire_at_ms`, `fallback_sku_ids`, `key_bindings[]` (with per-`(key, sku)` live usage & limits) |
| Create SKU (physical stock flow) | `POST /api/v1/admin/skus` | `router.upsert_sku` + `ledger.upsert_sku` | Immutable `buy_input`/`buy_output` + `base_sell_input`/`base_sell_output` (`sell >= buy`), `access_mode` (`1:Many` \| `1:1`), `key_bindings[]` (UI autofills `rpm`/`tpm`/`rpd` from Platform defaults, editable per key+SKU), ordered `fallback_sku_ids` |
| Schedule Price Change / Retire & Replace | `POST /api/v1/admin/skus/:old_id/replace` | `router.upsert_sku` (new + deprecated old) + `ledger.deprecate_sku` | `old_sku_id`, `replacement_sku`, `retire_at_ms` → creates new SKU, marks old `deprecated`, auto-carries reseller markups & names, queues white-labeled notices to every affected reseller & end-user |
| Dry-run route inspector | `POST /api/v1/admin/router/explain` | `router.explain` | `requested_model` / `sku_id`, `mapping_mode`, `fallback_mode`, `max_allowed_buy_price_nano`, `max_allowed_buy_output_price_nano`, `est_tokens` → returns zero-side-effect `RouteTrace` |

### Screen 4: Resellers, Keys & Two-Sided Metering (`/admin/accounts`, `/admin/metering`)
| UI Action | `brainy-api` REST | Backend IPC Op(s) | Key Payload Fields |
|---|---|---|---|
| Create / freeze / suspend account | `POST /api/v1/admin/accounts`, `PATCH /api/v1/admin/accounts/:id/status` | `ledger.create_account`, `ledger.set_account_status` | `id`, `parent_id`, `role`, `email`, `status` |
| Toggle reseller custom appearance names | `PATCH /api/v1/admin/accounts/:id/aliasing` | `ledger.set_can_alias_models` | `account_id`, `can_alias_models` (default `false`) |
| Two-sided cost vs. margin dashboard | `GET /api/v1/admin/metering/summary` | `meter.query` + `ledger.stream_entries` | `upstream_cost_nano`, `downstream_sell_nano`, `margin_nano`, hash-chained ledger entries |

---

## 2. Reseller Console (`role = reseller`)

*Strict white-label boundary: resellers NEVER see upstream platforms, upstream keys, supplier buy costs, or sibling resellers.*

### Screen 1: My Catalog & Pricing (`/reseller/catalog`)
| UI Action | `brainy-api` REST | Backend IPC Op(s) | Key Payload Fields |
|---|---|---|---|
| Load catalog policy & SKUs | `GET /api/v1/reseller/catalog` | `ledger.get_reseller_settings` + `ledger.list_reseller_catalog` | `auto_add_new_skus` (default `true`), `default_input_markup_bps`, `default_output_markup_bps`, `can_alias_models`; per SKU: `buy_*` (from parent), `sell_*`, `enabled`, `input_markup_bps`, `output_markup_bps`, `effective_appearance_name`, `can_edit_appearance_name`, `lifecycle_status`, `retire_at_ms` |
| Update global new-SKU policy | `PUT /api/v1/reseller/catalog/settings` | `ledger.update_reseller_settings` | `auto_add_new_skus`, `default_input_markup_bps`, `default_output_markup_bps` |
| Edit SKU markup / toggle / appearance name | `PUT /api/v1/reseller/catalog/skus/:sku_id` | `ledger.upsert_reseller_sku` | `enabled`, `input_markup_bps` (`>= 0`), `output_markup_bps` (`>= 0`), optional `custom_appearance_name` (rejected if `can_alias_models == false`) |

### Screen 2: Customers & Virtual Keys (`/reseller/accounts`, `/reseller/keys`)
| UI Action | `brainy-api` REST | Backend IPC Op(s) | Key Payload Fields |
|---|---|---|---|
| Create sub-reseller or end-user | `POST /api/v1/reseller/accounts` | `ledger.create_account` | Scoped strictly under caller's `account_id` |
| Issue / suspend / revoke key | `POST /api/v1/reseller/keys`, `PATCH /api/v1/reseller/keys/:id/status` | `ledger.create_virtual_key`, `ledger.set_virtual_key_status` | `access_mode` (`1:Many` \| `1:1`), `allowed_sku_ids`, `credit_limit_nano`, `rpm`/`tpm`/`max_concurrency`; `fallback_mode` exposed **only** for `role = user` keys |

### Screen 3: Store Settings & Vouchers (`/reseller/store`) *(Planned — Wallet Debit/Credit Deep-Dive Pending)*
- Store branding, invoice header/tax fields, offline/online payment instructions (`reseller_profiles`, `DEC-038`).
- Pre-bought voucher inventory in customizable denominations + buyer Buy-Request wholesale calculator (exact credit/debit settlement model to be finalized in the upcoming Ledger & Billing pass).

### Screen 4: Subtree Usage & Margin (`/reseller/usage`)
- `GET /api/v1/reseller/usage` → `meter.query` scoped strictly by `ancestor_prefix = "/.../<reseller_id>/"`.

---

## 3. End-User Portal (`role = user`)

### Screen 1: My API Keys (`/user/keys`)
- Create/disable/revoke API keys (`ledger.create_virtual_key`, `ledger.set_virtual_key_status`).
- Choose per-key runtime failure **`fallback_mode`** (`strict` \| `auto` \| `no_fail`) — end-user consumer choice only.
- View seller's catalog under seller's `appearance_name` + any scheduled price-change notices with one-click key disable before `retire_at`.

### Screen 2: Balance, Vouchers & Usage (`/user/usage`)
- Wallet balance (`ledger.balance_query`), voucher redemption, per-request token & cost logs (`meter.query` scoped to user's own `account_id`).
