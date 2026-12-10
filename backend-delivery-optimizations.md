# Backend Delivery & Page-View Optimization Proposal (`v1`)

> [!NOTE]
> This proposal builds directly on the existing compression and `/api/v1/{bootstrap,dashboard/overview,bills/list,members/*,vehicles/*,reports/*}` consolidation already implemented through commit `f8b0956` and `HEAD` (`37b3733`). Every bottleneck, complexity class, and file reference below was verified against the current workspace source.

---

## 1. Executive Summary & Prioritized Impact Matrix

Even after moving reports and listings out of client-side full-table fetches, the backend still suffers from **global `tokio::sync::RwLock<Cache>` stop-the-world stalls**, **unconditional pre-ETag PostgreSQL full-table scans**, **per-request index rebuilds (`VehicleHistoryLatestNumberIndex`, `VehicleIndex`, `PreparedStaticIndexes`)**, **synchronous external TQMS/Lodbod HTTP calls on request paths**, and **write-only PostgreSQL report-projection dual-writes**.

```mermaid
flowchart TD
    subgraph Current["Current Hot-Path Contention"]
        R1["GET /views & /reports/*"] -->|"1. Full SELECT * FROM userresource (before ETag)"| PG["PostgreSQL + 3x RLS Tx Round-Trips"]
        R1 -->|"2. Write-lock if dirty: rebuild_derived_indexes()"| RW["Global tokio::sync::RwLock<Cache>"]
        R1 -->|"3. Read-lock held during O(N) rebuilds, JSON/XLSX serialize"| RW
        W1["GET /read/* or CRUD"] -->|"4. Background ActionLogs/Audit batch write_lock()"| RW
        W2["POST /bills/create or Vehicle CRUD"] -->|"5. Sync report_receipts SQL + Lodbod HTTP await"| EXT["External TQMS / Lodbod"]
        A1["GET /vehicles/compliance/arrears"] -->|"6. Up to 200 sequential/batched TQMS HTTP calls"| EXT
    end

    subgraph Target["Optimized Lock-Free Read & Async Write Architecture"]
        R2["GET /views & /reports/*"] -->|"1. Fast O(1) ETag / 304 check"| CACHE["ArcSwap / Immutable DerivedReadIndexes + UserDirectory"]
        R2 -->|"2. Query pre-indexed BTreeMap/HashMap + paginate before DTO"| CACHE
        R2 -->|"3. Spawn XLSX/CSV on web::block"| BLOCK["Tokio Blocking Pool"]
        W3["CRUD & Loggers"] -->|"4. Loggers bypass Cache.cache; outbox worker handles webhooks/SQL sync"| OUT["Durable Async Outbox + Batched UNNEST PG"]
    end
```

### Priority Matrix

| Priority | ID | Bottleneck & Affected Paths | Current Behavior / Complexity | Proposed Optimization | Expected Impact |
|---|---|---|---|---|---|
| **P0** | `OPT-P0-1` | **Global `RwLock<Cache>` Contention from Background Loggers & Lazy Rebuilds** ([log.rs](file:///home/anish-poudel/Desktop/billing/v1/src/log.rs#L430), [audit.rs](file:///home/anish-poudel/Desktop/billing/v1/src/audit.rs#L588), [cache.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-storage/src/cache.rs#L949-L1005)) | Every `GET`/`POST` emits log/audit batches that acquire `s_data.cache.write().await` (blocking all readers in Tokio's writer-preferring `RwLock`); any dimension edit triggers full `O(B)` bill re-projection under write lock. | Stop inserting `ActionLogsResource`/`AuditTrailResource` into `Cache.cache`; split `Cache` from derived read indexes using `ArcSwap<DerivedReadIndexes>`; separate `dimensions_dirty` from `BillResource` re-projection. | Eliminates write-lock stalls on read traffic; turns read scaling lock-free. |
| **P0** | `OPT-P0-2` | **Pre-ETag Unconditional DB Full-Table Scans** ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L889), [reports.rs](file:///home/anish-poudel/Desktop/billing/v1/src/reports.rs#L94-L105), [access.rs](file:///home/anish-poudel/Desktop/billing/v1/src/access.rs#L1055-L1146)) | `dashboard/overview`, `bills/list`, `platform/overview`, `bootstrap`, and all `/reports/*` run `SELECT * FROM userresource` (and 4+ tables in `collect_all_known_sthaniya_branches`) **before** `If-None-Match` 304 check. | Add cached `UserDirectory` + `KnownBranchesIndex` invalidated on `UserResource`/`BranchResource`/`SettingResource` writes; check `If-None-Match` before heavy work. | `304 Not Modified` hits drop from full DB+CPU to `<1 ms`, zero DB queries. |
| **P0** | `OPT-P0-3` | **N+1 Sequential DB Writes + Write Locks Inside `GET /members/*`** ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L3724-L3803), [members.rs](file:///home/anish-poudel/Desktop/billing/v1/src/members.rs#L73-L100)) | `materialize_member_rows` runs sequential `db.get_or_assign_member_number` + `cache.write().await` per unnumbered member inside `GET` (`/members` runs it 5x!). | Move `memberNumber` assignment to bill creation / startup backfill / single batched `UNNEST` PG transaction outside read paths. | Eliminates `N` to `5N` sequential DB writes & write-locks on `GET /members/*`. |
| **P0** | `OPT-P0-4` | **Unconditional Live TQMS Fan-Out on `GET /vehicles/compliance/arrears`** ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L4694-L4765)) | Missing `&& is_doc_view` guard triggers up to `2 * page_size` (200) live TQMS HTTP calls even on `view=membership`; missing docs (`None`) re-fetch every request; sorts/paginates before hydration. | Guard hydration with `&& is_doc_view`, add negative TTL cache for 404/empty docs, default `includeDocuments=false`, hydrate via background sync or explicit refresh, pre-parse `expiryDate` before sorting. | Eliminates up to 200 external HTTP calls (`10–50s` tail latency -> `<50ms`). |
| **P0** | `OPT-P0-5` | **Write-Only PG `report_receipts` / `report_vehicle_aliases` Sync & Unused `ReportIndex` Maps** ([reports.rs](file:///home/anish-poudel/Desktop/billing/v1/src/reports.rs#L53-L92), [report_index.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-storage/src/report_index.rs#L512-L560)) | Zero `SELECT` queries read `report_receipts`/`report_receipt_items`/`report_vehicle_aliases`, yet every Bill/Vehicle/History mutation blocks on `cache.write()` + `ensure_reports_fresh()` + multiple PG upserts. Meanwhile 7 secondary maps in `ReportIndex` are updated on writes via O(N) `Vec` scans and never queried by reports. | Either remove/async-batch the write-only SQL dual-writes AND query `ReportIndex` secondary indexes (using `BTreeSet<i32>` / sorted `Vec`) across all 5 reports and `views.rs`. | Cuts Bill/Vehicle write latency & eliminates O(N) write amplification. |
| **P0** | `OPT-P0-6` | **Un-cached `VehicleHistoryLatestNumberIndex` & `PreparedStaticIndexes` Rebuilds** ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L3174-L3211), [reports.rs](file:///home/anish-poudel/Desktop/billing/v1/src/reports.rs#L229-L706)) | Re-clones & deserializes all `VehicleHistoryChain` JSONBs 2x–9x per request across `bills/list`, `members/list`, `vehicles/*`, `tqms/search` (2x), and all reports. | Build & store `VehicleHistoryLatestNumberIndex`, `VehicleHistoryCurrentTagsIndex`, `HistoryAliasLookup`, `ValidBillCachePlateIndex`, and tenant `VehicleCategory` maps inside `DerivedReadIndexes`, rebuilt once per mutation. | Eliminates redundant history JSON deserialization on every page view. |
| **P1** | `OPT-P1-1` | **Synchronous External Webhooks & `HistoryAliasLookup` Rebuilds on `POST /bills/*`** ([billing_actions.rs](file:///home/anish-poudel/Desktop/billing/v1/src/billing_actions.rs#L3454-L3455), [views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L2784-L2788)) | `create_bill`, `modify_bill`, and `rollback_bill` rebuild `HistoryAliasLookup` + `TenantCodeRegistry` and `await` outbound Lodbod webhook delivery inline. | Move webhooks to an async durable outbox worker; read cached `HistoryAliasLookup` + `TenantCodeRegistry`. | Faster counter receipt printing; prevents external timeouts from slowing billing. |
| **P1** | `OPT-P1-2` | **`fee-head-wise` Export 3x Recomputation & Blocking XLSX on Actix Event Loop** ([fee_head_wise.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-analytics/src/reports/fee_head_wise.rs#L311-L434), [reports.rs](file:///home/anish-poudel/Desktop/billing/v1/src/reports.rs#L270-L721)) | Export computes the entire `fee-head-wise` report 2x–3x and runs `rust_xlsxwriter` ZIP compression inline on Actix async worker threads while holding `cache.read().await`. | Compute once, release `Arc` snapshot immediately, offload `rust_xlsxwriter`/CSV generation to `web::block`, stream rows directly without `Vec<Vec<String>>`. | Cuts export CPU by 3x and prevents event-loop stalls during large exports. |
| **P1** | `OPT-P1-3` | **`api_stream::search` O(N²/B) Rescans & `api_stream::read_all_sse` Full Buffering** ([api_stream.rs](file:///home/anish-poudel/Desktop/billing/v1/src/api_stream.rs#L200-L235), [L640-L896](file:///home/anish-poudel/Desktop/billing/v1/src/api_stream.rs#L640-L896)) | `search` re-scans from offset 0 per batch and rebuilds `VehicleSearchExpansion` every batch over non-deterministic `HashMap` order; `read_all_sse` pre-clones/serializes everything into `VecDeque` and disables compression (`identity`). | Pre-collect sorted matching IDs once (or paginate by `(id > last_id)`), prebuild `VehicleSearchExpansion` once, stream SSE batches lazily. | `O(N²/B)` -> `O(N)`; eliminates skipped/duplicate stream items and RAM spikes. |
| **P1** | `OPT-P1-4` | **DB Write-Path Full-Table Scans & 3x RLS Round-Trips** ([db.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-storage/src/db.rs#L116-L123), [L410-L443](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-storage/src/db.rs#L410-L443), [L741-L968](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-storage/src/db.rs#L741-L968)) | Every DB call runs `BEGIN` + `SELECT set_config(...)` + query + `COMMIT`; RLS policy uses `regexp_replace` preventing btree index use; every `Branch`/`User`/`Setting` write runs `SELECT *`. | Rely on unique PG indexes for conflict checks (remove pre-write `SELECT *`), rewrite RLS policy without per-row `regexp_replace`, use `UNNEST` batched inserts. | Cuts DB round-trips per query and removes Seq Scans on writes. |
| **P2** | `OPT-P2-1` | **Per-Render PDF Font Re-Compression & Upload/Download RAM Doubling** ([narayani_pdf.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-pdf-pubsub/src/narayani_pdf.rs#L892-L900), [file_upload.rs](file:///home/anish-poudel/Desktop/billing/v1/src/file_upload.rs#L19-L156)) | Every PDF render re-compresses static `FONTASY_TTF_BYTES`, `ToUnicode` CMap, and `/W` metrics and clones raw JPEG logos; file uploads clone 26MB buffers twice and `Compress` re-compresses PNG/JPEG/PDF/XLSX. | Cache static PDF buffers in `OnceLock` and logos in `Arc`; skip `Compress` on already-compressed MIME types; stream files via `NamedFile`/chunks + `ETag`. | Faster PDF generation; 50% lower peak RAM on uploads/downloads. |

---

## 2. Page-View by Page-View Backend Optimization Blueprint

### 2.1 App Shell / Boot (`GET /api/v1/bootstrap`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L507-L833)):**
- Calls `ensure_reports_fresh_if_needed(&s_data)` (`L521`), potentially acquiring a global write lock and rebuilding `ReportIndex` even though `bootstrap_handler` never reads `report_index`.
- For SuperAdmin or `allBranches` callers, calls `collect_all_known_sthaniya_branches(&s_data)` (`L650`, [access.rs](file:///home/anish-poudel/Desktop/billing/v1/src/access.rs#L1055-L1146)), which unconditionally runs **4+ full-table PostgreSQL queries** (`BranchResource`, `SettingResource`, `UserResource`, `PermissionResource`, plus cold tables).
- Computes ETag using `cache.resource_version(UserResource)` (`L535`), which stays `0` because `UserResource` is uncached, and checks DB `user_row` *after* the 304 early return (`L560-L565`). Uses `private, no-cache`.

**Proposed Optimizations:**
1. Remove `ensure_reports_fresh_if_needed` from `bootstrap_handler`.
2. Maintain an in-memory `KnownBranchesSet` and `UserDirectory` updated on `BranchResource`/`SettingResource`/`UserResource` mutations (eliminates all 4+ full DB reads per boot).
3. Include an explicit `user_version` counter (bumped on `UserResource`/`PermissionResource` writes) and current BS fiscal year start year in the ETag; add `Vary: Authorization, X-Sangh-Branch, X-Tenant-Id` with `private, max-age=30, must-revalidate`.
4. Honor `?tenantId=` consistently inside `tenant_ctx` resolution so `branches`, `billingEntities`, and `settingsResolved` match `permissions`.

---

### 2.2 Dashboard Page (`GET /api/v1/dashboard/overview`, `GET /api/v1/dashboard/statistics[/{fy}]`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L866-L1184), [dashboard_statistics.rs](file:///home/anish-poudel/Desktop/billing/v1/src/dashboard_statistics.rs#L103-L158)):**
- `dashboard_overview_handler` executes `load_users_from_db_or_cache` (`SELECT * FROM userresource`, `L889`) **before** `if_none_match_matches` (`L917`).
- Both endpoints hold `cache.read().await` while rebuilding the full Union-Find `VehicleIndex` across all bills, vehicles, members, and histories on every call, plus scanning `report_index.receipts` linearly and converting BS dates for every receipt.
- `get_cached_db_vehicles` (`dashboard_statistics.rs:40-101`) uses a 20ms timeout race, strips `sangh_branch` (breaking tenant-scoped historical reconciliation), and is never invalidated.
- `/dashboard/statistics` has no ETag, no `Cache-Control`, and no cold-cache warming.

**Proposed Optimizations:**
1. Move user lookup behind ETag validation and serve from cached `UserDirectory` (0 DB queries).
2. Replace `DB_VEHICLES_CACHE` 20ms-timeout `OnceLock` with a properly awaited, tenant-preserving historical vehicle map updated incrementally on `VehicleResource` writes (or derive directly from warm cache).
3. Precompute `ReportIndex` queries via `by_fiscal_year` + `by_branch_lower` instead of scanning all receipts; precompute BS `(year, month)` on `ProjectedReceipt` during bill projection so `incomeTrend` avoids per-request `ad_date_str_to_bs_ymd` conversions.
4. Cache computed `MemberBuckets` keyed by `(tenant_slug, fiscal_year_key, version_fingerprint(Bill, Vehicle, Member, VehicleHistory, Setting, BillingRule))` and add ETag + cold-cache warming to `/dashboard/statistics`.

---

### 2.3 Billing Counter / Vehicle Search & Payment (`POST /api/v1/tqms/search`, `GET /api/v1/bills/by-vehicle`, `GET /api/v1/billing-rules/active`, `POST /api/v1/bills/create`)
**Current Bottlenecks:**
- `POST /api/v1/tqms/search` ([tqms_integration.rs](file:///home/anish-poudel/Desktop/billing/v1/src/tqms_integration.rs#L1659-L1729)): Rebuilds `VehicleHistoryLatestNumberIndex` **twice** (`L371`, `L1375`); rebuilds `ValidBillCachePlateIndex` and `VehicleCategory` lookups on every keystroke; synchronously awaits live TQMS HTTP (8s timeout) AND runs `ensure_tqms_vehicles_in_cache_and_db` (full `SELECT * FROM vehicleresource` + DB writes + `VehicleHistory` writes) inline before responding; repeats page 1 of `cache_results` on page 2+.
- `GET /api/v1/bills/by-vehicle` ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L4843-L5110)): Runs an unbounded fixed-point loop `O(K * (H + V))` (`L5011-L5034`) over all histories and scoped vehicles, then scans every `BillResource` linearly and returns unbounded full `DatabaseResource` blobs without pagination.
- `GET /api/v1/billing-rules/active` ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L5125-L5245)): Uses unscoped `cached_settings_ref()` and misses `fiscalYearId` + FY rollover in ETag.
- `POST /api/v1/bills/create` & `modify` ([billing_actions.rs](file:///home/anish-poudel/Desktop/billing/v1/src/billing_actions.rs#L3095-L3722)): Rebuilds `HistoryAliasLookup` + `TenantCodeRegistry` on every bill (`views.rs:2784-2788`), blocks on `sync_report_projection` SQL writes, and awaits outbound Lodbod webhook HTTP (`dispatch_bill_payment_webhook`) before returning `201 Created`.

**Proposed Optimizations:**
1. **`tqms/search`:**
   - Reuse cached `VehicleHistoryLatestNumberIndex` and `ValidBillCachePlateIndex` (0 rebuilds).
   - Offload `ensure_tqms_vehicles_in_cache_and_db` to a deduplicated background task (`mpsc` / singleflight) so search responses return immediately after TQMS responds; add a short (e.g. 15–30s) in-memory TTL cache for identical `(tenant, query_params)` searches.
   - Fix `cache_results` pagination offset `(page - 1) * page_size` and scope `build_vehicle_type_lookups` by `TenantContext`.
2. **`bills/by-vehicle`:**
   - Replace the fixed-point `(H + V)` loop + full `BillResource` scan with `VehicleAliasMap` + `ReportIndex.by_vehicle_norm` O(1) bucket lookups (falling back to secondary plate/ID index for ignored bills).
   - Add `page` / `pageSize` pagination and an optional compact projection mode (`?compact=true` or `?fields=...`) to avoid shipping megabytes of historical bill JSONs for high-frequency vehicles.
3. **`bills/create` / `modify` / `rollback`:**
   - Move `dispatch_bill_payment_webhook` to a durable async outbox queue with exponential backoff retries (never block counter receipt creation on external webhook HTTP).
   - Read cached `TenantCodeRegistry` and `HistoryAliasLookup` from `DerivedReadIndexes`.

---

### 2.4 Bills / Receipts List (`GET /api/v1/bills/list`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L1259-L1550)):**
- Runs `load_users_from_db_or_cache` (`SELECT * FROM userresource`, `L1283`) **before** the ETag 304 check (`L1308`).
- Unconditionally rebuilds `VehicleHistoryLatestNumberIndex` (`L1334`) on every page load, even when `search` is empty (and doesn't even use it for display anymore after commit `1a08b3e`).
- `include_filter_options` defaults to `true` (`L1349`), scanning every receipt across all years and building 4 `BTreeSet`s on every pagination click or column sort.

**Proposed Optimizations:**
1. Move `UserDirectory` lookup after ETag 304 check (and serve from cache).
2. Remove `VehicleHistoryLatestNumberIndex::build` from the non-search path, and serve from cached `DerivedReadIndexes` when `search` is present.
3. Prune `report_index.receipts` via `by_fiscal_year` / `by_branch_lower` / `by_payment_date` / `by_billing_date` before scanning; default `includeFilterOptions=false` (or cache per-tenant `filterOptions` summary in `ReportIndex` so pagination/sort requests pay zero cost).

---

### 2.5 Members Directory (`GET /api/v1/members/counts`, `GET /api/v1/members/list`, `GET /api/v1/members/*`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L1654-L2330), [L3174-L3845](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L3174-L3845), [members.rs](file:///home/anish-poudel/Desktop/billing/v1/src/members.rs#L73-L238)):**
- `compute_member_buckets_with_tenant` computes and clones **all 5 buckets** (`total`, `active`, `new`, `displaced`, `inactive`) even when `members/list?tab=active` only needs one.
- `PreparedStaticIndexes::build` (`views.rs:3174-3211`) runs 4 separate scans over `BillResource` / `report_index` and builds 5 separate history/lookup indexes (`latest_plate_index`, `current_tags_index`, `valid_bill_cache_plates`, `category_by_vehicle_type`, `code_registry`, `history_alias`) from scratch on every request.
- `materialize_member_rows` materializes **all** rows in the tab, runs **N sequential DB queries + N `cache.write()` locks** (`L3724-L3803`) for any vehicles missing `memberNumber`, and converts **every** row to `serde_json::Value` (`rows_to_values`, `L2294`) *before* slicing 20 rows for the page.
- Legacy `GET /api/v1/members` (`members.rs:73-100`) calls `materialize_member_rows` **5 times sequentially**, repeats DB member-number queries against stale `ctx.indexes.existing_assignments`, duplicates `inactive_year` as `total_inactive_users`, has **no pagination**, and has **no ETag**.

**Proposed Optimizations:**
1. **Remove DB writes from `GET`:** Assign permanent `memberNumber` during `BillResource` creation (`create_bill` / `submit_vehicle_payment` / startup migration) or batch-persist missing assignments in one SQL transaction before returning, eliminating per-row `cache.write()` loops inside `GET`.
2. **Cache all static lookup indexes** in `DerivedReadIndexes` (built once on cache mutation, shared via `Arc`).
3. **Paginate before full enrichment & JSON conversion:** Filter/sort lightweight `(vehicle_key, sort_key)` tuples first, slice the requested page (`20` rows), and materialize `MemberRowDto` (and `serde_json::to_value`) **only** for the 20 returned rows.
4. Add ETag (including FY rollover date) and optional pagination to legacy `/api/v1/members/*` routes, and deduplicate `inactive_year`/`total_inactive_users`.

---

### 2.6 Vehicles & Owners Pages (`GET /api/v1/vehicles/list`, `GET /api/v1/vehicles/owners`, `GET /api/v1/vehicles/history*`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L3869-L4309), [vehicle_history.rs](file:///home/anish-poudel/Desktop/billing/v1/src/vehicle_history.rs#L244-L327)):**
- `vehicles_list_handler` and `vehicles_owners_handler` rebuild `VehicleHistoryLatestNumberIndex` + `VehicleSearchExpansion` on every request while holding `cache.read()`, allocate `json!({...})` objects for **all** matching vehicles/owners before sorting and slicing to 25 rows, and ignore `?fields=` on `vehicles/list`.
- `vehicles/history` deep-clones the entire `VehicleHistoryResource` bucket (including full vehicle snapshots embedded on every linked-list node) with **no pagination and no ETag**, while `/{identifier}` deserializes every chain linearly (`vehicle_history.rs:309`).

**Proposed Optimizations:**
1. Serve plate lookups from cached `VehicleHistoryLatestNumberIndex` and search from cached `VehicleAliasMap` / `VehicleSearchExpansion` index.
2. Sort lightweight references first, paginate (`25` items), and construct `json!({...})` DTOs only for the current page; honor `?fields=` on `vehicles/list`.
3. Add pagination (`page`, `pageSize`), ETag, and `includeSnapshots=false` (default summary mode omitting per-node full vehicle snapshots) to `GET /api/v1/vehicles/history`. Use `VehicleAliasMap` O(1) index for `GET /api/v1/vehicles/history/{identifier}`.

---

### 2.7 Compliance & Arrears Page (`GET /api/v1/vehicles/compliance/arrears`, `POST /api/v1/tqms/vehicles/batch-compliance`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L4367-L4776), [tqms_integration.rs](file:///home/anish-poudel/Desktop/billing/v1/src/tqms_integration.rs#L2910-L3026)):**
- `vehicles_compliance_arrears_handler` calls `hydrate_vehicle_compliance_and_documents_batch` (`L4705`) even when `is_doc_view` is `false` (default `view=membership`!), triggering up to `2 * page_size` (200) live TQMS HTTP calls (5s timeout, concurrency 10 -> up to **50s** latency).
- Checks `get_cached_documents_for_plate(&s_data, plate).is_none()` (`L4699`): if TQMS returns 404/empty for documents, `entry.documents` remains `None`, causing every subsequent page load to re-fetch both details and documents.
- `TQMS_DETAILS_CACHE`, `TQMS_DOCUMENTS_CACHE`, and `TQMS_COMPLIANCE_CACHE` (`tqms_integration.rs:42-47`) are unbounded in memory and keyed without tenant isolation.
- Re-parses `expiryDate` via `parse_naive_date_converting_bs_to_ad` **inside** the `O(N log N)` sort comparator (`views.rs:4649-4652`), and embeds full raw `vehicleDocuments` JSON arrays on every row.
- `batch_vehicle_compliance` (`tqms_integration.rs:2910-3026`) scans all scoped vehicles to build `local_by_plate` even when 1–5 plates are requested.

**Proposed Optimizations:**
1. **Immediate P0 fix:** Add `&& is_doc_view` to the hydration guard (`views.rs:4694`); cache negative/404 document lookups with a TTL (e.g. 5–10 min) so missing documents don't re-trigger TQMS calls; hydrate *before* filtering/sorting when cache is cold or run background scheduled TQMS compliance sync so page requests read locally.
2. Pre-compute `parsed_expiry_date: Option<NaiveDate>` on each candidate struct before sorting (never parse dates inside `sort_by`).
3. Default `includeDocuments=false` on `arrears` rows (return structured `compliance` summary fields, load raw `vehicleDocuments` on demand in modal), cutting payload size dramatically.
4. Bound `TQMS_*_CACHE` size (e.g. LRU / max 10,000 entries + periodic expiry sweep) and key by `(tenant_slug, base_url, norm_plate)`.
5. In `batch_vehicle_compliance`, look up requested plates directly via cached `VehicleResource` plate index instead of building `local_by_plate` over all vehicles; include `today` in the `arrears` ETag.

---

### 2.8 Reports & Exports (`GET/POST /api/v1/reports/*`)
**Current Bottlenecks ([reports.rs](file:///home/anish-poudel/Desktop/billing/v1/src/reports.rs#L140-L722), `crates/narayani-analytics/src/reports/*`):**
- `load_users_for_reports` (`reports.rs:94-105`) executes `SELECT * FROM userresource` on **every** report & export call **before** checking `If-None-Match` (`GET /reports/mahasang` runs it **twice**!).
- `ensure_reports_fresh_if_dirty` also runs before ETag check.
- `report_etag` omits `tenant_sangh_branch` / `all_branches` (causing cross-tenant ETag collisions).
- Every report linearly scans `cache.report_index.receipts.values()`, ignoring the 7 secondary maps (`by_fiscal_year`, `by_branch_lower`, `by_payment_date`, `by_billing_date`, `by_period_end`, `by_fee_head_id`, `by_vehicle_norm`) that `ReportIndex` already pays to maintain on writes!
- Every report & export rebuilds `VehicleHistoryLatestNumberIndex` from scratch while holding `cache.read()`.
- `compute_fee_head_wise_all_rows_with_latest_plates` (`fee_head_wise.rs:311-434`) computes the entire report **2x–3x** before exporting.
- All 5 exports run `rust_xlsxwriter` / CSV building synchronously on Actix async worker threads while holding `cache.read()`, allocate intermediate `Vec<Vec<String>>` grids, and have **no ETag support** (nor do `POST /reports/mahasang` or `GET /reports/member-transactions/search`).

**Proposed Optimizations:**
1. Replace `load_users_for_reports` with cached `UserDirectory` (eliminates all DB queries on report paths and double call on `GET /reports/mahasang`); fix `report_etag` to include full `TenantContext` + `assigned_branch_id`, and check `If-None-Match` **before** any index rebuild or report computation.
2. Convert `ReportIndex` secondary index lists from `Vec<i32>` (`O(N)` `contains`/`retain`) to `BTreeSet<i32>` (or sorted `Vec<i32>`), and intersect `by_fiscal_year` / `by_branch_lower` / `by_payment_date` / `by_billing_date` / `by_fee_head_id` / `by_vehicle_norm` in all 5 reports.
3. Cache `VehicleHistoryLatestNumberIndex` in `DerivedReadIndexes` (0 per-request rebuilds).
4. Fix `fee-head-wise` export to compute once; write typed numeric cells (`write_number`) directly to `rust_xlsxwriter` without intermediate `Vec<Vec<String>>`; clone lightweight `Arc<ProjectedReceipt>` refs, release `cache.read()`, and run XLSX/CSV generation inside `actix_web::web::block`.
5. Add ETag support to `POST /reports/mahasang` (hash canonicalized JSON filter body), `member-transactions/search`, and export endpoints.

---

### 2.9 SuperAdmin Platform Overview (`GET /api/v1/platform/overview`)
**Current Bottlenecks ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L5251-L5507)):**
- Runs 5+ full PostgreSQL table scans (`load_users_from_db_or_cache` + `collect_all_known_sthaniya_branches`) **before** the ETag check.
- Linearly scans unbounded `ActionLogsResource` and `AuditTrailResource` cache buckets while holding `cache.read()`.
- ETag uses `users.len()` instead of a user-mutation version and omits a 24h time bucket.

**Proposed Optimizations:**
1. Read `UserDirectory` and `KnownBranchesSet` from cache; move ETag check to the top (include `UserResource` version and `hour_bucket = Utc::now().timestamp() / 3600`).
2. Maintain rolling 24h action/audit counters inside `LOG_STORE` / `AUDIT_STORE` instead of scanning all historical logs in `Cache.cache`.

---

### 2.10 Generic CRUD, Streams, Settings, SMS, PDF, Files, Lodbod & Storage Layer
- **Eliminate Global Write-Lock Pollution from Loggers (`log.rs`, `audit.rs`, `main.rs`):** Stop storing `ActionLogsResource` & `AuditTrailResource` inside `s_data.cache.cache` (they already have dedicated `LOG_STORE` / `AUDIT_STORE` ring buffers and PostgreSQL persistence!). This eliminates background `cache.write().await` calls on read traffic, prevents unbounded RAM growth, and eliminates double `SELECT *` loading at startup (`main.rs:2700-2705`). Move NDJSON file writes in `log.rs:512-525` to `spawn_blocking` / `tokio::fs`.
- **Decouple Write-Only `report_receipts` SQL Dual-Writes (`reports.rs:53-92`, `db.rs:1221-1394`):** Either drop synchronous `report_receipts` / `report_receipt_items` / `report_vehicle_aliases` dual-writes until SQL-backed reporting is enabled, or move them onto a coalescing background worker with batched `UNNEST` upserts so mutations don't block on `cache.write().await` + `M` SQL statements.
- **Split `Cache::ensure_reports_fresh` (`cache.rs:949-1005`):** Dimension edits (`BranchResource`, `SettingResource`, `BillingRuleResource`, `VehicleCategoryResource`, `UserResource`) should rebuild only dimension lookup maps (`~100` rows), NOT re-project every `BillResource` (`O(B)`). Similarly, `VehicleResource`/`VehicleHistoryResource` writes should update `VehicleAliasMap` incrementally without touching `ReportIndex.receipts`.
- **Per-Tenant & Secondary Indexes in `Cache` (`cache.rs`):**
  - Index `VehicleResource` by `(branch_slug, VehicleId)` and `(branch_slug, norm_plate)` so `Cache::write` and `persist_vehicle_resource_upsert_or_create` are `O(1)` instead of `O(N)` per vehicle (`O(N²)` on cold loads!).
  - Partition `Cache` buckets by `tenant_slug` (`HashMap<TenantSlug, HashMap<i32, DatabaseResource>>`) so `read_all_scoped` doesn't scan every tenant's rows on every request.
  - Cache `AppSettings` per `tenant_slug` instead of a single global `settings_cache`.
- **Fix `api_stream::search` & `api_stream::read_all_sse` (`api_stream.rs`):**
  - Prebuild `VehicleSearchExpansion` once before streaming batches, collect sorted matching IDs once (eliminating `O(N²/B)` offset re-scans and `HashMap` race duplicates), and stream `read_all_sse` incrementally per batch without buffering all rows in `VecDeque`.
  - Allow gzip compression on SSE streams when `Accept-Encoding: gzip` is present (remove forced `Content-Encoding: identity` or support opt-in).
- **Database & RLS Query Optimization (`db.rs`):**
  - Remove redundant pre-write `SELECT *` scans in `create_resource_with_ctx` (`L741`) & `update_resource_with_ctx` (`L965`) — rely on existing PostgreSQL unique indexes (`idx_branchresource_code_unique`, `idx_branchresource_name_unique`, `idx_userresource_email_tenant_unique`, `idx_settingresource_sangh_code_unique`) and map SQL `23505` unique violation to `DbError::Conflict`.
  - Replace regex-based `rls_policy_ddl_for_table` (`L116-L123`) with a pre-normalized `sangh_branch_slug` column / GIN array (`sangh_branch_slugs TEXT[]`) so `idx_{table}_sangh_branch` is index-scan eligible.
  - Replace loop-based 100-statement chunks in `create_resources_batch` / `update_resources_batch` (`L837-L943`) and `try_join_all` in `batch_create_resources` (`L794-L806`) with PostgreSQL `UNNEST($1::jsonb[], $2::jsonb[], $3::text[])` multi-row `INSERT`/`UPDATE`.
  - Add JSONB expression/GIN indexes on `billresource` (`vehicle->>'id'`, `vehicle->>'vehicleNumber'`, `lodbodPaymentReferenceId`, `status`), `vehicleresource` (`VehicleId`, `NormalizedVehicleNumber`), and `fileresource` (`storedName`).
- **HTTP Transport, Caching & Serialization (`http_cache.rs`, `main.rs`, `file_upload.rs`):**
  - Eliminate `json_value_etag` double JSON serialization (`http_cache.rs:32-39`) by using `resources_version_fingerprint` / structured hashers (`Hash` trait) instead of `serde_json::to_vec`.
  - Add `Vary: Authorization, X-Sangh-Branch, X-Tenant-Id` on all `private, max-age=...` responses, expose `X-Request-Id` in CORS, and add `ETag` + `Cache-Control` to `/settings/*`, `/dashboard/statistics`, `/members/*`, `/permissions/*`, `/vehicles/history*`.
  - Wrap binary/already-compressed formats (`image/*`, `application/pdf`, `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`) with `Content-Encoding: identity` or route-level `Compress` so Actix `Compress::default()` doesn't waste CPU re-compressing PNG/JPEG/PDF/XLSX.
  - Stream `serve_public_file` (`file_upload.rs:106-156`) via `actix_files::NamedFile` (zero-copy `sendfile`, automatic `ETag`, `Last-Modified`, `206 Partial Content` Range support) and force `Content-Disposition: attachment` for `.html`/`.svg`.
- **PDF, SMS & Lodbod (`narayani_pdf.rs`, `sms.rs`, `billing_actions.rs`):**
  - Cache static `FONTASY_TTF_BYTES` deflate stream, static `ToUnicode` CMap deflate stream, and static `/W` metrics string in `OnceLock`; store `BranchReceiptTemplate` as `Arc<BranchReceiptTemplate>` (`lib.rs:168`).
  - Share a single `SmsClient` (`reqwest::Client` + `Mutex<Instant>`) in `ServerData` across requests; run `send_bulk_vehicle_sms` as an async background job returning `202 Accepted` + job ID.
  - Parallelize `get_vehicle_billing_details` (`billing_actions.rs:1219`) TQMS lookups with bounded `futures_util::stream::iter(...).buffer_unordered(8)` instead of sequential awaits.
- **Startup & Migrations (`main.rs`):**
  - Parallelize `cache.load_from_db` table queries via `tokio::try_join!` / `join_all` (excluding `ActionLogsResource` & `AuditTrailResource`), skip redundant `ALTER TABLE ... ENABLE/FORCE ROW LEVEL SECURITY` DDL when already enabled, merge the two startup `SELECT * FROM userresource` admin/superadmin seed scans into indexed lookups, and initialize `TQMSClient` token lazily or asynchronously after HTTP bind.

---

## 3. Concrete Architectural Refactoring Roadmap

### Phase 1 — Quick Wins (Zero Breaking Contract Changes, Immediate Latency & Contention Relief)
1. Guard `vehicles_compliance_arrears_handler` TQMS hydration with `&& is_doc_view`, add 404 negative TTL cache, and pre-parse `expiryDate` before `sort_by` ([views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L4649-L4765)).
2. Remove `load_users_for_reports` / `load_users_from_db_or_cache` from before ETag 304 checks and add a cached `UserDirectory` ([reports.rs](file:///home/anish-poudel/Desktop/billing/v1/src/reports.rs#L94-L105), [views.rs](file:///home/anish-poudel/Desktop/billing/v1/src/views.rs#L101-L112)).
3. Fix `fee-head-wise` export 3x recomputation ([fee_head_wise.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-analytics/src/reports/fee_head_wise.rs#L311-L434)) and offload all 5 report exports to `actix_web::web::block`.
4. Stop inserting `ActionLogsResource` & `AuditTrailResource` into `s_data.cache.cache` and stop double-loading them at startup ([log.rs](file:///home/anish-poudel/Desktop/billing/v1/src/log.rs#L430), [audit.rs](file:///home/anish-poudel/Desktop/billing/v1/src/audit.rs#L588), [main.rs](file:///home/anish-poudel/Desktop/billing/v1/src/main.rs#L2700-L2705)).
5. Cache static PDF `FONTASY_TTF_BYTES`, `ToUnicode` CMap, and `/W` string in `OnceLock` ([narayani_pdf.rs](file:///home/anish-poudel/Desktop/billing/v1/crates/narayani-pdf-pubsub/src/narayani_pdf.rs#L892-L900)), and share `SmsClient` globally ([sms.rs](file:///home/anish-poudel/Desktop/billing/v1/src/sms.rs#L551)).

### Phase 2 — Index & Lock Architecture (Lock-Free Reads & Sub-50ms Page Views)
1. Introduce `Arc<DerivedReadIndexes>` (or `ArcSwap`) holding:
   - `ReportIndex` (with `BTreeSet<i32>` secondary maps actively queried by all 5 reports & `views.rs`),
   - `VehicleAliasMap`, `VehicleHistoryLatestNumberIndex`, `VehicleHistoryCurrentTagsIndex`, `HistoryAliasLookup`,
   - `ValidBillCachePlateIndex`, `TenantCodeRegistry`, per-tenant `VehicleCategory` map, `UserDirectory`, `KnownBranchesSet`, and per-tenant `AppSettings`.
2. Split dirty flags so dimension updates (`Branch`/`Setting`/`BillingRule`/`VehicleCategory`) never re-project `BillResource`s.
3. Paginate lightweight references **before** constructing `MemberRowDto` / `json!({...})` DTOs across `members/list`, `vehicles/list`, `vehicles/owners`, and `vehicles/compliance/arrears`.
4. Eliminate `GET /members/*` DB writes by moving `memberNumber` assignment into bill creation + one-time startup migration.
5. Add per-tenant secondary indexes (`(branch_slug, VehicleId)` / `(branch_slug, norm_plate)`) in `Cache` to make vehicle writes `O(1)`.

### Phase 3 — Storage, Streaming & External Integration Hardening
1. Replace `sync_report_projection` synchronous PG dual-writes and `dispatch_bill_payment_webhook` inline awaits with a durable async outbox worker using batched `UNNEST` PostgreSQL statements.
2. Refactor `api_stream::search` (`O(N)` sorted ID cursor) and `api_stream::read_all_sse` (incremental batch streaming).
3. Remove pre-write `SELECT *` scans in `db.rs`, rewrite RLS DDL to use indexed `sangh_branch_slugs TEXT[]`, and add JSONB expression indexes.
4. Parallelize `cache.load_from_db` startup reads and decouple `TQMSClient` token auth from server bind.

### Verification Commands
After implementing any optimization phase, verify workspace compilation and all non-live tests:
```bash
cargo check --workspace --tests
cargo test --workspace -- --skip test_live_
```
