# Network Debloat & API Optimization Plan (`http://localhost:3000/dashboard/*`)

**Audit Date:** 2026-12-04  
**Target Origin:** `http://localhost:3000` (Next.js App Router proxying to backend via `/backend-api/[...path]`)  
**Session Context:** Logged in as `admin@narayanisangh.com` (`role: Admin`, `user_id: 3`, `x-tenant-id: Loadboard sthaniya`, `x-branch-id`: omitted in shell Waves 1–2 → `10` in Wave 3 → drifted to `11` on `/dashboard/billing-new`)  
**Methodology:** Strictly read-only browser telemetry captured in Chrome DevTools Network + `PerformanceResourceTiming` + passive `fetch`/`XHR` observer across all 8 sidebar modules, sub-views, modals, hover/click interactions, and cold/hard reloads. `narayani_billing_v1.postman_collection.json` was used solely as a secondary API contract reference; live browser measurements are the source of truth.  
**Code Changes Applied:** **None** (planning and measurement only).

---

## 1. Executive Summary & Measured Baseline KPIs

### 1.1 Headline Telemetry Totals
| Metric | Measured Baseline | Notes |
|---|---:|---|
| Local `/api/*` requests | **0** | All data calls go through Next.js proxy `/backend-api/*` (`app/backend-api/[...path]/route.ts`) |
| Total `/backend-api/*` wire requests | **134** | **115** in continuous SPA session (125 `fetch()` attempts) + **19** in isolated cold/hard reloads |
| HTTP `4xx` / `5xx` errors | **0** | All 134 wire calls returned `200 OK` or `304 Not Modified` |
| Client-aborted `fetch()` attempts (`AbortError`) | **20** | **10** immediate dev/mount churn aborts (`2.9–21.4 ms`) + **10** stale-row race aborts on `/dashboard/unpaid-list` (`बीमा`) that **still completed `200 OK` on the backend** |
| Legacy full-table scans (`read/VehicleResource/all`, `read/BillResource/all`, `/streams/read/*`) | **0** | **Already debloated** across all 8 tested modules (projected endpoints + server search active) |
| Remaining `/read/*Resource/all` & `/read_all/*` full-list calls | **16** SPA wire calls (+ hard reloads) | `SettingResource/all` (**6×**), `BranchResource/all` (**3×**), `BillingEntityResource/all` (**2×**), `UserResource/all` (**2×**), `BillingRuleResource/all` (**1×**), `VehicleCategoryResource/all` (**1×**), `read_all/VehicleTypes` (**1×**) |
| Response compression (`Content-Encoding`) | **0% compressed** | 100% `http/1.1`, `transfer-encoding: chunked`, no `content-encoding`; `encodedBodySize === decodedBodySize` on every `200` |
| Initial shell waterfall (`/dashboard` cold load) | **2,238.7 ms** (3 waves) | 7 wire calls + 1 abort; `/dashboard/billing-new` cold load reaches **2,847.4 ms** across **5 sequential waves** |
| Worst single user action (`unpaid-list` → `बीमा`) | **11,936.3 ms (11.94 s)** | **53 wire calls** (`51,540 B` wire / `35,640 B` decoded), including **20 completely wasted stale-row calls** |
| Worst single payload (`POST /backend-api/tqms/search` for `"GA"`) | **301,298 B (294.2 KB)** decoded | Returns **461 `cache_results`** (ignoring `page_size: 20`) which the UI discards (~290 KB wasted) while showing only 18 `tqms_results` |

### 1.2 Top 6 High-Impact Bottlenecks & Expected Savings

| Priority | Bottleneck / Module | Measured Baseline Cost | Primary Root Cause | Projected Post-Fix Target |
|---|---|---|---|---|
| **P0-1** | `unpaid-list` (`बीमा` view) | **53 calls**, **11,936.3 ms**, `51,540 B` wire | Stale `keepPreviousData` rows trigger 20 wasted TQMS calls + client fans out 2 TQMS calls/row for 16 valid plates | **Frontend immediate:** 33 calls (~4.5s, **-20 wasted calls**); **With backend projection:** **1 call**, **<500 ms**, ~8 KB |
| **P0-2** | Global shell 3–5 wave waterfall & `SettingResource/all` (6×), `BranchResource/all` (3×) | **2,238.7 ms** (`/dashboard`) to **2,847.4 ms** (`billing-new`) cold; repeated `304` RTTs (`315–1,278 ms`) | `BootstrapProvider` seeds cache in `useEffect` (after Wave 2 already fires); `settingsResolved` isn't bridged to `settingsKeys.grouped()`; `TenantOrganizationSync` fires Wave 1 parallel fetches | **1–2 waves (~600–850 ms)** cold load; **0** cross-route re-fetches of settings/branches/entities/users |
| **P0-3** | `billing-new` vehicle search + 8-call selection waterfall | `"GA"` = **301.3 KB** (`1,073.7 ms`); `"Ga Pra-02-001-JHA-2020"` = **3,974.9 ms**; select `GA-12-GA-12` = **8 calls / 3,533.9 ms** | `tqms/search` returns 461 unpaginated `cache_results`; `fetchReceiptsByVehicle` double-queries `BillResource`; `BillingHeader` re-reads `VehicleResource/{id}`; `read_all/VehicleTypes` (814ms) + `BranchResource/all` (S3) | Search `<15 KB`; Vehicle select **2–3 calls, <900 ms** (**-5 calls, -2.6s**) |
| **P1-1** | N+1 Blacklist Hydration (`billing-new` & `vehicle-blacklist`) | `744.1 ms` (`billing-new`), `120.1 ms` (`vehicle-blacklist`) | `getCurrentBlacklistStates()` sequentially re-fetches `search/VehicleResource/VehicleId/{id}/20`, returning byte-for-byte identical `891 B` | **0 extra calls** (**-744 ms** on `billing-new`, **-O(N)** scaling eliminated) |
| **P1-2** | Dead hover/click prefetch (`tqms-member-registry`) | `~315 ms / 640 B` per hovered or clicked row | `TqmsMemberRegistryPage` attaches `usePrefetchVehicleDetail` on `onRowMouseEnter` despite having no detail modal/drawer | **0 hover/click calls** |
| **P1-3 & P1-4** | Eager `sms/templates` (`receipts`) + 0% gzip/br in `/backend-api` proxy | `354.6 ms` wasted on every `receipts` mount; `301 KB` + `56 KB` sent raw uncompressed | `ReceiptList` eagerly queries `sms/templates`; `route.ts` strips `accept-encoding` & `content-encoding` | Lazy SMS template load (**-354 ms** mount); **75–85% wire byte reduction** with gzip/br |

---

## 2. Complete Inventory of `/read/*Resource/all`, `/read_all/*` & Repeated Calls

> **Confirmed Clean:** Across all 8 modules, **0 calls** were made to `read/VehicleResource/all`, `read/BillResource/all`, `read/MemberResource/all`, `read/PermissionResource/all`, or `/streams/read/*`.

### 2.1 Active `/read/*Resource/all` and `/read_all/*` Full-List Calls

| Endpoint | Count (SPA) | Cold / Hard Reloads | Wire Status | Measured Latency (ms) | Decoded Size | Record Count | Cache Headers / ETag | Primary Code Triggers |
|---|---:|---:|---:|---:|---:|---:|---|---|
| `GET /backend-api/read/SettingResource/all` | **6** | Every cold load | `304` (×6) | `315.5 – 1,277.7` | `3,694 B` | `4` | `private, no-cache` · `W/"f04507bc25e3bf45"` | `useGroupedSettingsQuery` (`staleTime: 2m`) via `useFiscalYearManagement`, `useLinkedFeeRules`, `useVatSettings`, `useDisplacedTaggingSetting`, `useArrearsRuleSettings`, `useTqmsSanghBranchFilter` |
| `GET /backend-api/read/BranchResource/all` | **3** | Every cold load | `304` (×3) | `189.6 – 450.8` | `3,847 B` | `12` | `private, no-cache` · `W/"e992295c0b1477f1"` | `TenantOrganizationSync` (`tenant-organization-sync.tsx:26`), `TenantProvider` (`tenant-context.tsx:213`), `VehicleBilling` (`VehicleBilling.tsx:83`), `VehicleCompliancePage` (`VehicleCompliancePage.tsx:240`) |
| `GET /backend-api/read/BillingEntityResource/all` | **2** | Every cold load | `304` (×2) | `342.2 – 1,266.5` | `3,969 B` | `10` | `private, no-cache` · `W/"12fee6103cc5232f"` | `TenantOrganizationSync` (`tenant-organization-sync.tsx:18`), `BillingWorkspace.tsx:71`, `GeneralBillingWorkspace.tsx:43` |
| `GET /backend-api/read/UserResource/all` | **2** | `billing-new` cold | `304` (×2) | `368.1 – 554.1` | `3,440 B` | `12` | `private, no-cache` · `W/"c234de33b640cf20"` | `BillingWorkspace.tsx:67`, `GeneralBillingWorkspace.tsx:39`, `ReceiptList.tsx:110`, `VehicleCompliancePage.tsx:241` |
| `GET /backend-api/read/BillingRuleResource/all` | **1** | `billing-new` cold | `304` | `561.8` (139.3 cold) | **`56,145 B` (54.8 KB)** | **142** | `private, no-cache` · `W/"71cc95f706c297e4"` | `BillingWorkspace.tsx:68`, `GeneralBillingWorkspace.tsx:40` (`useBillingRules()`) |
| `GET /backend-api/read/VehicleCategoryResource/all` | **1** | `members` hard reload | `304` | `480.7` (`334.6` cold) | `4,318 B` | `14` | `private, no-cache` · `W/"a3e83a98a1676673"` | `useVehicleCategoryMapping.ts:26` (`billing-new`), `MembersPage.tsx:165` (`useVehicleTypes()`, **even when projected `/members/list` succeeds!**) |
| `GET /backend-api/read_all/VehicleTypes` | **1** | — | **`200`** | **`814.1`** | `9,400 B` (9,700 wire) | **179** | **None** (no `Cache-Control`, no `ETag`) | `useVehicleCategoryMapping.ts:33` (`useTqmsVehicleTypes(needsTqmsLookup)`) |

### 2.2 Repeated Non-`/all` Endpoints Observed Across SPA Session

| Endpoint | Attempts | Wire Completed (`200`/`304`) | Aborted | Modules / Triggers | Why It Repeated / Wasted Work |
|---|---:|---:|---:|---|---|
| `GET /backend-api/search/VehicleResource/isBlacklisted/true/all` | **4** | `2` (`200`) | `2` | `billing-new`, `vehicle-blacklist` | Short `staleTime: 30s` (`useVehicleBlacklist.ts:22`) + initial mount abort churn |
| `GET /backend-api/search/VehicleResource/VehicleId/31545/20` | **2** | `2` (`200`) | `0` | `billing-new` (`744.1ms`), `vehicle-blacklist` (`120.1ms`) | N+1 follow-up (`vehicle-blacklist.api.ts:159-188`) returns **byte-for-byte identical 891 B** already returned by `isBlacklisted/true/all` |
| `GET /backend-api/sms/templates` | **3** | `2` (`200`) | `1` | `receipts` mount (eager `354.6ms`), `unpaid-list` SMS modal (`312.5ms`) | Eager fetch on `ReceiptList.tsx:111-116` + shorter `2m` `staleTime` in `ArrearsActionModals.tsx:460` |
| `GET /backend-api/search/BillResource/{vehicleNumber\|id}/.../50` | **2** | `2` (`200`) | `0` | `billing-new` vehicle select (`GA-12-GA-12`) | `fetchReceiptsByVehicle` (`bill-resource.api.ts:736-749`) fires `vehicleNumber/GA-12-GA-12/50` (`446.2ms`, `2,593 B`) and `id/35867/50` (`448.9ms`, **identical `2,593 B`**) in parallel |
| `GET /backend-api/access/branches` & `GET /backend-api/permissions/me` | **1** per cold load | `1` each (`200`) | `0` | App shell Wave 2 | Already present inside Wave 1 `/backend-api/bootstrap` (`bootstrap.access` & `bootstrap.permissions`), but `BootstrapProvider` seeds React Query inside `useEffect` *after* Wave 2 fires! |

---

## 3. Module-by-Module Real Network, Payload, Header & Latency Audit

### Module 1: Global App Shell + `/dashboard` (ड्यासबोर्ड)

#### 1A. Cold Load (`GET http://localhost:3000/dashboard`)
3 sequential waves spanning **2,238.7 ms** (`2,153.8 ms` → `4,392.5 ms`), **7 wire requests** (+ 1 immediate abort = 8 attempts):

```mermaid
gantt
    title "Cold Load Waterfall: /dashboard (2,238.7 ms total)"
    dateFormat x
    axisFormat %Lms
    section "Wave 1 (no x-branch-id)"
    "read/BillingEntityResource/all (304, 342.2ms)" : 2154, 2496
    "read/BranchResource/all (304, 346.3ms)"        : 2155, 2501
    "bootstrap (200, 350.7ms, 6.0KB)"               : 2157, 2507
    section "Wave 2 (no x-branch-id)"
    "access/branches (200, 121.9ms)"                : 2710, 2832
    "permissions/me (200, 130.4ms)"                 : 2712, 2842
    section "Wave 3 (x-branch-id: 10)"
    "read/SettingResource/all (304, 643.5ms)"       : 3749, 4393
    "dashboard/overview (ABORT 2.9ms -> 200, 279.8ms)" : 3752, 4032
```

| Wave | Start (ms) | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Payload Shape | `x-branch-id` | Cache / ETag |
|---|---:|---|---:|---:|---:|---:|---|---|---|
| W1 | `2153.8` | `GET /backend-api/read/BillingEntityResource/all` | **304** | `342.2` | `300` | `3,969 / 3,969` | `Array(10)` | *(omitted)* | `private, no-cache` · `W/"12fee6103cc5232f"` (INM hit) |
| W1 | `2155.2` | `GET /backend-api/read/BranchResource/all` | **304** | `346.3` | `300` | `3,847 / 3,847` | `Array(12)` | *(omitted)* | `private, no-cache` · `W/"e992295c0b1477f1"` (INM hit) |
| W1 | `2156.5` | `GET /backend-api/bootstrap` | **200** | `350.7` | `6,337` | `6,037 / 6,037` | `user, permissions, access, branches(12), fiscalYears(6), settingsResolved` | *(omitted)* | `private, no-cache` · `W/"c426199fde9e22bb"` (**INM miss**) |
| W2 | `2709.8` | `GET /backend-api/access/branches` | **200** | `121.9` | `470` | `170 / 170` | `{ sthaniyaBranches: [1], ... }` | *(omitted)* | **None** |
| W2 | `2711.9` | `GET /backend-api/permissions/me` | **200** | `130.4` | `2,085` | `1,785 / 1,785` | `PermissionResource (id:10)` | *(omitted)* | **None** |
| W3 | `3749.0` | `GET /backend-api/read/SettingResource/all` | **304** | `643.5` | `300` | `3,694 / 3,694` | `Array(4)` | `10` | `private, no-cache` · `W/"f04507bc25e3bf45"` (INM hit) |
| W3 | `3749.5` | `GET /backend-api/dashboard/overview?fiscalYear=2083%2F84` | **ABORT** | `2.9` | — | — | `AbortError` (React mount churn) | `10` | — |
| W3 | `3751.9` | `GET /backend-api/dashboard/overview?fiscalYear=2083%2F84` | **200** | `279.8` | `10,448` | `10,148 / 10,148` | KPIs, `incomeTrend(12)`, `paymentMethods(2)`, `feeHeadSummary(3)`, **`vehicleBreakdown(179)`**, `recentBillings(10)` | `10` | `private, no-cache` · `W/"9807b1351bd61bcd"` (**INM miss**) |

#### 1B. Fiscal Year Switch (`2083/84` → `2082/83`)
| Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Payload Shape | Cache / ETag |
|---|---:|---:|---:|---:|---|---|
| `GET /backend-api/dashboard/overview?fiscalYear=2082%2F83` | **200** | `445.9` | `14,284` | `13,984 / 13,984` | `incomeTrend(14)`, `paymentMethods(5)`, `feeHeadSummary(39)`, **`vehicleBreakdown(179)`**, `recentBillings(10)` | `private, no-cache` · `W/"dd34bbb53161142e"` |

- **Observation:** Switching FY triggers a single clean request, **but** every `dashboard/overview` response embeds all **179 `vehicleBreakdown`** entries (~8 KB of 10.1 KB) even when only top categories/chart segments are displayed initially, and its weak ETag mutates across identical requests.

---

### Module 2: `/dashboard/billing-new` (Billing New)

#### 2A. SPA Navigation Mount vs. Direct Cold Load
- **SPA Mount:** **5 wire calls** (+ 1 abort), 2-stage waterfall spanning **1,437.2 ms**:

| Stage | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Records / Notes | Cache / ETag |
|---|---|---:|---:|---:|---:|---|---|
| S1 | `GET /backend-api/read/UserResource/all` | **304** | `368.1` | `300` | `3,440 / 3,440` | `Array(12)` | `private, no-cache` · `W/"c234de33b640cf20"` |
| S1 | `GET /backend-api/read/BillingRuleResource/all` | **304** | `561.8` | `300` | **`56,145 / 56,145`** | **`Array(142)`** | `private, no-cache` · `W/"71cc95f706c297e4"` |
| S1 | `GET /backend-api/read/SettingResource/all` | **304** | `550.2` | `300` | `3,694 / 3,694` | `Array(4)` *(2nd SPA fetch)* | `private, no-cache` · `W/"f04507bc25e3bf45"` |
| S1 | `GET /backend-api/search/VehicleResource/isBlacklisted/true/all` | **ABORT** | `2.9` | — | — | `AbortError` | — |
| S1 | `GET /backend-api/search/VehicleResource/isBlacklisted/true/all` | **200** | `559.4` | `1,191` | `891 / 891` | 1 vehicle (`id: 7433`, `VehicleId: 31545`) | **None** |
| S2 (`+125ms`) | `GET /backend-api/search/VehicleResource/VehicleId/31545/20` | **200** | **`744.1`** | `1,191` | **`891 / 891`** | **Byte-for-byte identical record (`id: 7433`)!** | **None** |

- **Cold Load (`http://localhost:3000/dashboard/billing-new`):** **10 wire calls** in a **5-stage sequential waterfall spanning 2,847.4 ms** (`2,901.0 ms` → `5,748.4 ms`):
  - **W1 (`2,901–3,289 ms`):** `BillingEntityResource/all` [`304`, `346.8 ms`], `BranchResource/all` [`304`, `355.4 ms`], `bootstrap` [`200`, `384.1 ms`, new ETag `W/"708a660c1c1dd992"`]
  - **W2 (`3,542–3,667 ms`):** `access/branches` [`200`, `106.5 ms`], `permissions/me` [`200`, `123.1 ms`]
  - **W3 (`4,454–4,605 ms`):** `UserResource/all` [`304`, `118.7 ms`], `BillingRuleResource/all` [`304`, `139.3 ms`, `56.1 KB`], `SettingResource/all` [`304`, `147.0 ms`]
  - **W4 (`5,244–5,454 ms`):** `search/VehicleResource/isBlacklisted/true/all` [`200`, `209.7 ms`, `891 B`]
  - **W5 (`5,461–5,748 ms`):** `search/VehicleResource/VehicleId/31545/20` [`200`, `287.9 ms`, `891 B`]

#### 2B. Membership Billing — Vehicle Search (`POST /backend-api/tqms/search`)
Request body: `{"page":1,"page_size":20,"vehicle_number":"<query>","status":"ACTIVE"}` (uncompressed, no `Cache-Control` / `ETag`):

| Search Input | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Payload Breakdown & Measured UI Behavior |
|---|---:|---:|---:|---:|---|
| `Ga Pra-02-001-JHA-2020` | **200** | **`3,974.9`** | `1,436` | `1,136 / 1,136` | `cache_results: 1`, `tqms_results: 0` → **UI displayed "not found"** (`tqms-vehicle-search.schema.ts:231-233` returns `[]` whenever `tqmsVehicles.length === 0`) |
| `Ga Pra-12-12-GHA-1225` | **200** | `424.0` | `1,278` | `978 / 978` | `cache_results: 1`, `tqms_results: 0` → UI displayed "not found" |
| `GA` | **200** | **`1,073.7`** | **`301,598`** | **`301,298 / 301,298` (294.2 KB!)** | **`cache_results: 461` (backend ignored `page_size: 20`!) + `tqms_results: 18`** → UI rendered only 18 rows, discarding ~290 KB |

#### 2C. Selecting Vehicle `GA-12-GA-12` (`VehicleId: 35867`, `cache_id: 7426`)
**3-stage sequential waterfall spanning 3,533.9 ms**, **8 wire calls**:

```mermaid
gantt
    title "Vehicle Select Waterfall: GA-12-GA-12 (3,533.9 ms total)"
    dateFormat x
    axisFormat %Lms
    section "Stage 1: Duplicate Receipt History"
    "BillResource/vehicleNumber/GA-12-GA-12/50 (446.2ms, 2.59KB)" : 0, 446
    "BillResource/id/35867/50 (448.9ms, identical 2.59KB)"      : 3, 452
    section "Stage 2: Vehicle + Category + TQMS Hydration"
    "read/VehicleResource/7426 (265.0ms)"        : 821, 1086
    "read/VehicleCategoryResource/all (304, 480.7ms)" : 823, 1304
    "read_all/VehicleTypes (200, 814.1ms, 9.4KB)" : 824, 1638
    "tqms/vehicle_details/GA-12-GA-12 (388.2ms)" : 826, 1214
    "tqms/vehicle_documents/GA-12-GA-12 (492.9ms)" : 827, 1320
    section "Stage 3: Late Branch Re-fetch"
    "read/BranchResource/all (304, 189.6ms)"     : 3344, 3534
```

| Stage | Rel. Start | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Notes | Cache / ETag |
|---|---:|---|---:|---:|---:|---:|---|---|
| S1 | `+0 ms` | `GET /backend-api/search/BillResource/vehicleNumber/GA-12-GA-12/50` | **200** | `446.2` | `2,893` | `2,593 / 2,593` | 2 bills *(duplicate query)* | **None** |
| S1 | `+3 ms` | `GET /backend-api/search/BillResource/id/35867/50` | **200** | `448.9` | `2,893` | `2,593 / 2,593` | **Exact same 2,593 B payload** | **None** |
| S2 | `+821 ms` | `GET /backend-api/read/VehicleResource/7426` | **200** | `265.0` | `946` | `646 / 646` | Already present in `tqms/search` `cache_results`! | **None** |
| S2 | `+823 ms` | `GET /backend-api/read/VehicleCategoryResource/all` | **304** | `480.7` | `300` | `4,318 / 4,318` | `Array(14)` | `private, no-cache` · `W/"a3e83a98a1676673"` |
| S2 | `+824 ms` | `GET /backend-api/read_all/VehicleTypes` | **200** | **`814.1`** | `9,700` | **`9,400 / 9,400`** | `Array(179)` TQMS types *(missing cache headers)* | **None** |
| S2 | `+826 ms` | `GET /backend-api/tqms/vehicle_details/GA-12-GA-12` | **200** | `388.2` | `1,189` | `889 / 889` | TQMS details | **None** |
| S2 | `+827 ms` | `GET /backend-api/tqms/vehicle_documents/GA-12-GA-12` | **200** | `492.9` | `351` | `51 / 51` | `Data: []` | **None** |
| S3 | `+3,344 ms` | `GET /backend-api/read/BranchResource/all` | **304** | `189.6` | `300` | `3,847 / 3,847` | `Array(12)` *(2nd SPA fetch; already in shell & bootstrap!)* | `private, no-cache` · `W/"e992295c0b1477f1"` |

#### 2D. Switching to General Billing Tab (`सामान्य बिलिङ`)
| Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Notes |
|---|---:|---:|---:|---:|---|
| `GET /backend-api/read/SettingResource/all` | **304** | **`1,277.7`** | `300` | `3,694 / 3,694` | **3rd fetch in SPA** (`x-branch-id` drifted `10` → `11`) |
| `GET /backend-api/read/BillingEntityResource/all` | **304** | **`1,266.5`** | `300` | `3,969 / 3,969` | **2nd fetch in SPA** (`x-branch-id: 11`) |

- **Hidden Code Landmine:** `GeneralBillingWorkspace.tsx:47-49` binds customer autocomplete to legacy `useReceipts({ enabled: isCustomerSearchOpen || customerSearch.trim().length > 0 })`, which streams all `BillResource` rows if the user types into the customer lookup box.

---

### Module 3: `/dashboard/receipts` (रसीदहरू)

| Action | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Records / Notes | Cache / ETag |
|---|---|---:|---:|---:|---:|---|---|
| Mount | `GET /backend-api/sms/templates` | **ABORT → 200** | `4.8 / 354.6` | `1,994` | `1,694 / 1,694` | 3 templates (**eagerly fetched on mount** even if SMS never used) | **None** |
| Mount | `GET /backend-api/bills/list?page=1&pageSize=10&sortBy=receiptNumber&sortDir=desc` | **ABORT → 200** | `4.1 / 365.3` | `4,894` | `4,594 / 4,594` | 10 of `310` bills + `filterOptions` | `private, no-cache` · `W/"82d09241d2d5ddb4"` |
| Row Hover (`ONL-000913`) | `GET /backend-api/read/BillResource/25` | **200** | `341.4` | `1,206` | `906 / 906` | Hover prefetch (`useBillDetailPrefetch`) | **None** |
| Open `रसिद सुधार` (hovered `ONL-000913`) | *(none)* | — | **`0`** | `0` | `0` | 100% cache hit from hover prefetch | — |
| Search (`3320`) | `GET /backend-api/bills/list?page=1&pageSize=10&search=3320&sortBy=receiptNumber&sortDir=desc` | **200** | `315.9` | `2,977` | `2,677 / 2,677` | 5 rows + **`filterOptions` re-sent on every search** | `private, no-cache` · `W/"bc6e85e95ba43fb0"` |
| Clear Filters | `GET /backend-api/bills/list?page=1&pageSize=10&sortBy=receiptNumber&sortDir=desc` | **200** | — | — | — | 10 rows | `private, no-cache` |
| Open `रसिद सुधार` (unhovered `ONL-000828`) | `GET /backend-api/read/BillResource/330` | **200** | `360.8` | `1,563` | `1,263 / 1,263` | Single bill fetched once on demand | **None** |

- **Note:** `ReceiptList.tsx:108-110` also calls `useFiscalYearManagement()`, `useBranches()`, and `useUsers()`, which only stayed silent during the warm SPA visit because their `2m`/`5m` `staleTime` hadn't expired yet — after 2 minutes they re-trigger `SettingResource/all`, `BranchResource/all`, and `UserResource/all`.

---

### Module 4: `/dashboard/members` (सदस्यहरू)

#### 4A. SPA Navigation Mount + Read-Only Actions
| Action | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Records / Notes | Cache / ETag |
|---|---|---:|---:|---:|---:|---|---|
| SPA Mount | `GET /backend-api/read/SettingResource/all` | **304** | `317.5` | `300` | `3,694 / 3,694` | `Array(4)` *(4th fetch in SPA)* | `private, no-cache` · `W/"f04507bc25e3bf45"` |
| SPA Mount | `GET /backend-api/members/counts?fiscalYear=2083%2F84` | **ABORT → 200** | `17.8 / 378.0` | `436` | `136 / 136` | 7 counts (`total:109, active:16, ...`) | `private, no-cache` · `W/"7ffb9ef61152c4a9"` (**non-deterministic**) |
| SPA Mount | `GET /backend-api/members/list?tab=all&fiscalYear=2083%2F84&page=1&pageSize=10` | **ABORT → 200** | `21.4 / 409.3` | `4,389` | `4,089 / 4,089` | 10 of `109` members | `private, no-cache` · `W/"f6b123f67bc4c0dc"` (**non-deterministic**) |
| Eye Modal (`SA-365-PHA-2587`) | `GET /backend-api/tqms/vehicle_details/SA-365-PHA-2587` | **200** | `434.0` | `1,264` | `964 / 964` | Parallel TQMS details | **None** |
| Eye Modal (`SA-365-PHA-2587`) | `GET /backend-api/tqms/vehicle_documents/SA-365-PHA-2587` | **200** | `531.1` | `556` | `256 / 256` | 1 document (`Data: [1]`) | **None** |
| Status Filter (`सक्रिय सदस्यहरू`) | `GET /backend-api/members/list?tab=active&fiscalYear=2083%2F84&page=1&pageSize=10` | **200** | `364.0` | `4,326` | `4,026 / 4,026` | 10 of `16` active members | `private, no-cache` · `W/"cce8fc379e370fd7"` |

#### 4B. Hard Reload Comparison (`/dashboard/members`, `ignoreCache: true`)
**9 wire calls** (+ 2 aborts = 11 attempts) in a **3-wave waterfall spanning 2,595.8 ms** (`2,656.2 ms` → `5,252.0 ms`):
- **W1 (`2,656–3,081 ms`):** `BillingEntityResource/all` [`304`, `386.3 ms`], `BranchResource/all` [`304`, `408.7 ms`], `bootstrap` [`200`, `419.9 ms`, ETag `W/"ede4c540d6232ceb"`]
- **W2 (`3,368–4,054 ms`):** `access/branches` [`200`, `686.8 ms`], `permissions/me` [`200`, `133.7 ms`]
- **W3 (`4,702–5,252 ms`):** `SettingResource/all` [`304`, `341.1 ms`], **`VehicleCategoryResource/all` [`304`, `334.6 ms`, `4,318 B` — unconditional `useVehicleTypes()` at `MembersPage.tsx:165`!]**, `members/counts` [`ABORT → 200`, `343.7 ms`, new ETag `W/"96b98638682d8057"`], `members/list` [`ABORT → 200`, `543.8 ms`, new ETag `W/"5a598bb05ed7b55c"`].

---

### Module 5: `/dashboard/vehicle-blacklist` (सवारी कालोसूची)

| Action | Stage | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Notes | Cache / ETag |
|---|---|---|---:|---:|---:|---:|---|---|
| SPA Mount | S1 | `GET /backend-api/search/VehicleResource/isBlacklisted/true/all` | **ABORT → 200** | `3.7 / 326.5` | `1,191` | `891 / 891` | 1 record (`id:7433`, `VehicleId:31545`) | **None** |
| SPA Mount | S2 (`+147ms`) | `GET /backend-api/search/VehicleResource/VehicleId/31545/20` | **200** | `120.1` | `1,191` | **`891 / 891`** | **Identical 891 B N+1 refetch!** | **None** |
| `विवरण हेर्नुहोस्` Modal | — | *(none)* | — | **`0`** | `0` | `0` | Renders directly from loaded row | — |

---

### Module 6: `/dashboard/unpaid-list` (बक्यौता / म्याद)

#### 6A. Initial SPA Mount (`सदस्यता`) + Eye & SMS Modals
| Action | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Records / Notes | Cache / ETag |
|---|---|---:|---:|---:|---:|---|---|
| Mount | `GET /backend-api/read/BranchResource/all` | **304** | `450.8` | `300` | `3,847 / 3,847` | `Array(12)` *(3rd SPA fetch)* | `private, no-cache` · `W/"e992295c0b1477f1"` |
| Mount | `GET /backend-api/read/UserResource/all` | **304** | `554.1` | `300` | `3,440 / 3,440` | `Array(12)` *(2nd SPA fetch)* | `private, no-cache` · `W/"c234de33b640cf20"` |
| Mount | `GET /backend-api/read/SettingResource/all` | **304** | `439.3` | `300` | `3,694 / 3,694` | `Array(4)` *(5th SPA fetch)* | `private, no-cache` · `W/"f04507bc25e3bf45"` |
| Mount | `GET /backend-api/vehicles/compliance/arrears?view=membership&sortBy=vehicleNumber&sortOrder=asc&page=1&pageSize=25` | **ABORT → 200** | `6.4 / 531.1` | `8,823` | `8,523 / 8,523` | 25 of `3,220` vehicles | `private, no-cache` · `W/"2168317d0dfb26f4"` |
| Eye Modal (`State-4-E-DF-9987`) | `GET /backend-api/settings/billing/arrears/State-4-E-DF-9987` | **200** | `371.6` | `691` | `391 / 391` | Arrears status breakdown | **None** |
| Eye Modal (`State-4-E-DF-9987`) | `GET /backend-api/tqms/vehicle_details/State-4-E-DF-9987` | **200** | `755.3` | `1,170` | `870 / 870` | Parallel TQMS details | **None** |
| Eye Modal (`State-4-E-DF-9987`) | `GET /backend-api/tqms/vehicle_documents/State-4-E-DF-9987` | **200** | `762.3` | `351` | `51 / 51` | `Data: []` | **None** |
| SMS Modal (open only) | `GET /backend-api/sms/templates` | **200** | `312.5` | `1,994` | `1,694 / 1,694` | 3 templates *(2nd SPA fetch due to 2m `staleTime`)* | **None** |

#### 6B. All 7 `हेर्ने प्रकार` Sub-Views (Sequential Switch)
| Sub-View (`view=`) | Total Wire Calls | Wall-Clock Latency (ms) | Total Transfer (B) | Total Decoded (B) | Breakdown & Observed Behavior |
|---|---:|---:|---:|---:|---|
| `कहिल्यै बिल नतिरेको` (`neverBilled`) | `1` | `404.3` | `7,339` | `7,039` | `arrears?view=neverBilled` [`200`] — 25 of `3,110` |
| `तिरेको तर म्याद सकिएको` (`paidExpired`) | `1` | `344.7` | `8,820` | `8,520` | `arrears?view=paidExpired` [`200`] — 25 of `72` |
| `मासिक तिरेको` (`monthlyPaid`) | `1` | `349.2` | `8,955` | `8,655` | `arrears?view=monthlyPaid` [`200`] — 25 of `32` |
| **`बीमा` (`insurance`)** | **`53`** | **`11,936.3 (11.94 s)`** | **`51,540`** | **`35,640`** | **CRITICAL FAN-OUT + STALE-ROW RACE**: `1` `arrears?view=insurance` (`465.2 ms`, `7,037 B`, 25 of `3,220`) + **`26` `tqms/vehicle_details/{plate}`** (`23,761 B`, avg `546.8 ms`, p95 `1,387.8 ms`, max `1,393.9 ms`) + **`26` `tqms/vehicle_documents/{plate}`** (`4,842 B`, avg `594.8 ms`, p95 `1,397.5 ms`, max `1,413.2 ms`). **Race:** `3.8 ms` after starting `arrears?view=insurance` (while `keepPreviousData` still held `monthlyPaid` rows!), `usePageTqmsCompliance` fired **20 calls** for 10 stale `monthlyPaid` plates (10 finished `200` + 10 hit server `200` before `AbortError`), then **32 calls** for the 16 valid plates on `insurance` page 1! |
| `ब्लुबुक` (`bluebook`) | `1` | `416.9` | `7,336` | `7,036` | `arrears?view=bluebook` [`200`] — **0 TQMS fan-out calls** (100% React Query cache hit from `insurance`) |
| `जाँचपास` (`checkPass`) | `1` | `393.1` | `7,337` | `7,037` | `arrears?view=checkPass` [`200`] — **0 TQMS fan-out calls** (100% cache hit) |
| `रुट परमिट` (`routePermit`) | `1` | `260.5` | `7,339` | `7,039` | `arrears?view=routePermit` [`200`] — **0 TQMS fan-out calls** (100% cache hit) |

---

### Module 7: `/dashboard/tqms-member-registry` (TQMS सदस्य सूची)

| Action | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Records / Notes | Cache / ETag |
|---|---|---:|---:|---:|---:|---|---|
| SPA Mount | `GET /backend-api/read/SettingResource/all` | **304** | `315.5` | `300` | `3,694 / 3,694` | `Array(4)` *(**6th SPA fetch** via `useTqmsMemberRegistry(false)` calling `useTqmsSanghBranchFilter()` unconditionally!)* | `private, no-cache` · `W/"f04507bc25e3bf45"` |
| SPA Mount | `GET /backend-api/vehicles/list?fields=compact&page=1&pageSize=25&status=ACTIVE` | **ABORT → 304** | `7.2 / 321.8` | `300` | `5,893 / 5,893` | 25 of `3,033` compact vehicles | `private, no-cache` · `W/"1ee520dfa1116b35"` |
| Click Row (`0-20-JHA-410`) | `GET /backend-api/read/VehicleResource/7694` | **200** | `317.1` | `936` | `636 / 636` | **Wasted**: no modal/drawer exists on this page! | **None** |
| Hover Row (`0-36-JHA-85`) | `GET /backend-api/read/VehicleResource/7547` | **200** | `314.7` | `944` | `644 / 644` | **Wasted**: `onRowMouseEnter` (`TqmsMemberRegistryPage.tsx:317`) | **None** |
| Search (`JHA-410`) | `GET /backend-api/vehicles/list?fields=compact&page=1&pageSize=25&status=ACTIVE&search=JHA-410` | **200** | `349.5` | `630` | `330 / 330` | 1 matching vehicle | `private, no-cache` · `W/"fcc459fac5f61bab"` |

---

### Module 8: `/dashboard/tqms-owner-directory` (सवारी धनी विवरण)

| Action | Method & Path | Wire Status | Perf Duration (ms) | Transfer (B) | Encoded / Decoded (B) | Records / Notes | Cache / ETag |
|---|---|---:|---:|---:|---:|---|---|
| SPA Mount | `GET /backend-api/vehicles/owners?page=1&pageSize=25` | **ABORT → 304** | `3.5 / 322.1` | `300` | `11,848 / 11,848` | 25 of `796` owners (`3,220` vehicles); **0** `SettingResource/all` / `VehicleResource/all` | `private, no-cache` · `W/"d1b8e1d692ae3661"` |
| Expand Row (`Aayush Khatri`, 17 vehicles) | *(none)* | — | **`0`** | `0` | `0` | Embedded `vehicles` array | — |
| Search (`Aayush`) | `GET /backend-api/vehicles/owners?page=1&pageSize=25&search=Aayush` | **200** | `374.9` | `3,925` | `3,625 / 3,625` | 5 owners | `private, no-cache` · `W/"a34d498c41460b9f"` |

---

## 4. Top 10 Payloads, Slowest Operations & `AbortError` Analysis

### 4.1 Top 10 Largest Payloads (Decoded Bytes)
| Rank | Endpoint | Status | Decoded (B) | Wire Transfer (B) | Duration (ms) | Root Cause / Bloat Reason |
|---:|---|---:|---:|---:|---:|---|
| 1 | `POST /backend-api/tqms/search` (`"GA"`) | `200` | **301,298** (294.2 KB) | `301,598` | `1,073.7` | 461 `cache_results` ignoring `page_size: 20` + UI discards ~290 KB |
| 2 | `GET /backend-api/read/BillingRuleResource/all` | `304` | **56,145** (54.8 KB) | `300` | `561.8` | Unfiltered dump of all 142 billing rules across FYs/statuses |
| 3 | `GET /backend-api/dashboard/overview?fiscalYear=2082%2F83` | `200` | **13,984** (13.7 KB) | `14,284` | `445.9` | 179 `vehicleBreakdown` items + 39 `feeHeadSummary` items |
| 4 | `GET /backend-api/vehicles/owners?page=1&pageSize=25` | `304` | **11,848** (11.6 KB) | `300` | `322.1` | 25 owners + embedded nested `vehicles` (appropriate, uncompressed) |
| 5 | `GET /backend-api/dashboard/overview?fiscalYear=2083%2F84` | `200` | **10,148** (9.9 KB) | `10,448` | `279.8` | 179 `vehicleBreakdown` items (~8 KB) |
| 6 | `GET /backend-api/read_all/VehicleTypes` | `200` | **9,400** (9.2 KB) | `9,700` | `814.1` | All 179 TQMS vehicle types; no `ETag` or `Cache-Control` |
| 7 | `GET /backend-api/vehicles/compliance/arrears?view=monthlyPaid&...` | `200` | **8,655** (8.5 KB) | `8,955` | `349.2` | 25 rows |
| 8 | `GET /backend-api/vehicles/compliance/arrears?view=membership&...` | `200` | **8,523** (8.3 KB) | `8,823` | `531.1` | 25 rows |
| 9 | `GET /backend-api/vehicles/compliance/arrears?view=paidExpired&...` | `200` | **8,520** (8.3 KB) | `8,820` | `344.7` | 25 rows |
| 10 | `GET /backend-api/bootstrap` | `200` | **6,037** (5.9 KB) | `6,337` | `350.7` | Aggregated shell bootstrap payload |

### 4.2 Top 10 Slowest Calls & Multi-Call Operations
| Rank | Endpoint / Multi-Call Operation | Status | Latency (ms) | Decoded (B) | Where Observed |
|---:|---|---:|---:|---:|---|
| *(agg)* | **`unpaid-list` `बीमा` 53-request fan-out** | `200` (×53) | **11,936.3** | `35,640` (`51,540` wire) | `/dashboard/unpaid-list?view=insurance` |
| *(agg)* | **`billing-new` select vehicle 3-stage waterfall (8 calls)** | `200`/`304` | **3,533.9** | `24,337` | `/dashboard/billing-new` |
| 1 | `POST /backend-api/tqms/search` (`Ga Pra-02-001-JHA-2020`) | `200` | **3,974.9** | `1,136` | `/dashboard/billing-new` |
| 2 | `GET /backend-api/tqms/vehicle_documents/BHE-02-JHA-0202` | `200` | **1,413.2** | `51` | `unpaid-list` (`बीमा` stale race batch) |
| 3 | `GET /backend-api/tqms/vehicle_documents/BA-01-JHA-01` | `200` | **1,397.5** | `342` | `unpaid-list` (`बीमा` stale race batch) |
| 4 | `GET /backend-api/tqms/vehicle_details/BHE-02-JHA-0202` | `200` | **1,393.9** | `1,434` | `unpaid-list` (`बीमा` stale race batch) |
| 5 | `GET /backend-api/tqms/vehicle_details/BA-01-JHA-01` | `200` | **1,387.8** | `930` | `unpaid-list` (`बीमा` stale race batch) |
| 6 | `GET /backend-api/tqms/vehicle_documents/BA-111-JHA-2222` | `200` | **1,362.4** | `963` | `unpaid-list` (`बीमा` stale race batch) |
| 7 | `GET /backend-api/tqms/vehicle_documents/Ba%20Pra-98-06-JHA-8074` | `200` | **1,301.7** | `51` | `unpaid-list` (`बीमा` stale race batch) |
| 8 | `GET /backend-api/read/SettingResource/all` | `304` | **1,277.7** | `3,694` | `billing-new` → General Billing tab |
| 9 | `GET /backend-api/read/BillingEntityResource/all` | `304` | **1,266.5** | `3,969` | `billing-new` → General Billing tab |
| 10 | `POST /backend-api/tqms/search` (`GA`) | `200` | **1,073.7** | `301,298` | `/dashboard/billing-new` |

*(Next slowest non-fan-out single calls: `GET /backend-api/read_all/VehicleTypes` at **814.1 ms** and `GET /backend-api/search/VehicleResource/VehicleId/31545/20` at **744.1 ms**.)*

### 4.3 Systematic `AbortError` Breakdown (20 Total Events)
1. **10 Immediate Mount Aborts (`2.9–21.4 ms`):** Observed on initial mounts of `dashboard/overview`, `isBlacklisted/true/all` (×2), `sms/templates`, `bills/list`, `members/counts`, `members/list`, `compliance/arrears`, `vehicles/list`, and `vehicles/owners`. Caused by React `StrictMode` double-mount / auth-branch effect churn during Next.js `dev` (`next.config.ts` leaves `reactStrictMode` default on).
2. **10 Real Race Aborts on `unpaid-list` `बीमा`:** Triggered in **both dev and production** because `useVehicleComplianceProjectedList` uses `placeholderData: keepPreviousData` (`useVehiclesProjected.ts:62`), leaving stale `monthlyPaid` rows in `pageRows` during the 465ms window while `arrears?view=insurance` is in flight. **All 10 aborted requests still hit the backend and completed `200 OK` (with 10 earlier requests even finishing on the client = 20 total wasted requests).**

---

## 5. Headers, Caching, ETag, Compression & Proxy Diagnostic Deep-Dive

1. **Zero Compression Caused by Proxy Stripping (`app/backend-api/[...path]/route.ts`):**
   - Chrome sends `accept-encoding: gzip, deflate, br, zstd`, **but** `FORWARDED_REQUEST_HEADERS` ([route.ts:104-113](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/app/backend-api/[...path]/route.ts#L104-L113)) omits `accept-encoding`, and `responseHeaders()` ([route.ts:86-102](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/app/backend-api/[...path]/route.ts#L86-L102)) only copies `['content-type', 'content-disposition', 'cache-control', 'etag', 'last-modified', 'vary']` — omitting `content-encoding` and `content-length`. Result: 100% uncompressed `chunked` responses (e.g. `301,298 B` raw for `"GA"`, `56,145 B` raw for billing rules).
   - App Router also appends `vary: rsc, next-router-state-tree, next-router-prefetch, next-router-segment-prefetch, Origin, Access-Control-Request-Method, Access-Control-Request-Headers` to API route responses.
2. **Non-Deterministic Weak ETags (0% `304` Hit Rate Despite `If-None-Match`):**
   - `GET /backend-api/bootstrap`: `W/"cc9e2e6ec8b391b6"` → `W/"c426199fde9e22bb"` → `W/"ede4c540d6232ceb"` → `W/"708a660c1c1dd992"`
   - `GET /backend-api/dashboard/overview?fiscalYear=2083%2F84`: `W/"0c0285a831b7061d"` → `W/"9807b1351bd61bcd"`
   - `GET /backend-api/members/counts?fiscalYear=2083%2F84`: `W/"7ffb9ef61152c4a9"` → `W/"96b98638682d8057"`
   - `GET /backend-api/members/list?tab=all&fiscalYear=2083%2F84&page=1&pageSize=10`: `W/"f6b123f67bc4c0dc"` → `W/"5a598bb05ed7b55c"`
3. **Working ETags Still Pay Full RTT (`315–1,278 ms`) Across Routes:**
   - `/read/*Resource/all`, `/vehicles/list`, and `/vehicles/owners` emit stable ETags and return `304`, **but** send `cache-control: private, no-cache` without `max-age`, and frontend React Query `staleTime` values are too short (`2m` on settings, `60s` global default, `30s` on blacklist/bills) or un-seeded from `/bootstrap`.
4. **Endpoints Completely Missing `Cache-Control` and `ETag`:**
   - `access/branches`, `permissions/me`, `read_all/VehicleTypes`, `sms/templates`, `search/VehicleResource/*`, `search/BillResource/*`, `read/BillResource/*`, `read/VehicleResource/*`, `tqms/*`, `settings/billing/arrears/*`.
5. **`x-branch-id` Drift (`absent` → `10` → `11`):**
   - [contexts/tenant-context.tsx:331-345](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/contexts/tenant-context.tsx#L331-L345) falls back to `allowedBranches[0]?.id`. Because `BranchResource/all` contains 4 active branches named `"Loadboard sthaniya"` (`10, 11, 12, 13`), `activeBranchId` starts undefined in Waves 1–2, resolves to `10` in Wave 3, and drifted to `11` after `billing-new` re-fetched `BranchResource/all` — risking ETag/cache key splits across identical branches.

---

## 6. Prioritized Optimization Plan (P0 / P1 / P2 / P3)

### P0 — Critical Latency & Fan-Out Eliminations

#### P0-1: Fix `unpaid-list` `बीमा` Stale-Row Race & Eliminate 2N Client TQMS Fan-Out
- **Measured Cost:** **53 calls / 11,936.3 ms / 51,540 B wire** (including **20 stale-row race calls** from `monthlyPaid` + **32 calls** for `insurance` page 1).
- **Exact Root Cause:**
  1. [useVehiclesProjected.ts:52-65](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/hooks/useVehiclesProjected.ts#L52-L65) sets `placeholderData: keepPreviousData` on `useVehicleComplianceProjectedList`.
  2. [VehicleCompliancePage.tsx:283-391](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/compliance/components/VehicleCompliancePage.tsx#L283-L391) sets `isLoadingList` using `!projectedQuery.data` (which is `true`/populated with **stale `monthlyPaid` rows** while `view=insurance` is loading!), enabling `usePageTqmsCompliance({ rows: pageRows, documentKey: 'insurance', enabled: isDocumentView && !isLoadingList && !listRuleDisabled })` **3.8 ms** before `arrears?view=insurance` completes.
  3. [usePageTqmsCompliance.ts:84-116](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/compliance/hooks/usePageTqmsCompliance.ts#L84-L116) then calls `getTqmsVehicleDetails(plate)` ([tqms-vehicle-details.api.ts:27-51](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/tqms/api/tqms-vehicle-details.api.ts#L27-L51)), firing **2 HTTP calls per row** (`tqms/vehicle_details` + `tqms/vehicle_documents`) through a 5-wide concurrency limiter (`tqmsComplianceLimiter`).
- **Exact Proposed Fix:**
  - **Frontend (immediate, zero backend dependency):** Guard `usePageTqmsCompliance` `enabled` with `!projectedQuery.isPlaceholderData && projectedQuery.data?.view === viewType` (or only enable when `!projectedQuery.isFetching || !projectedQuery.isPlaceholderData`). Instant effect: **-20 wasted calls** (cut 53 → 33 calls immediately, saving ~6.5s).
  - **Backend + Frontend (full debloat):** Extend `GET /api/v1/vehicles/compliance/arrears?view=insurance|bluebook|checkPass|routePermit` (or add a backend `POST /api/v1/tqms/vehicles/batch-compliance` endpoint) to include server-cached/joined `insuranceExpiry`, `insuranceCompany`, `bluebookExpiry`, `checkPassExpiry`, `routePermitExpiry` directly in each row so `hasSufficientDocumentCompliance(row, documentKey)` returns `true`.
  - **Postman Contract Check:** Notice `GET /api/v1/get_vehicles_tqms` exists in Postman (`04. TQMS Integration > Get Vehicles TQMS Status`), and `vehicles/compliance/arrears` is already the projected list endpoint — embedding document dates there eliminates all 32 per-page TQMS calls.
- **Expected Savings:** `11,936.3 ms` (53 calls) → **~350–465 ms (1 call)** with backend projection (**~96% latency reduction**), or **-20 calls / -55% latency** with frontend guard alone.

#### P0-2: Fix Bootstrap Cache Race & Unify Global Shell / Settings / Branches / Entities / Users
- **Measured Cost:** Cold load **2,238.7 ms** (3 waves) on `/dashboard`, **2,847.4 ms** (5 waves) on `/billing-new`, **2,595.8 ms** (3 waves) on `/members`; plus **13 redundant SPA re-fetches** (`SettingResource/all` ×6, `BranchResource/all` ×3, `BillingEntityResource/all` ×2, `UserResource/all` ×2).
- **Exact Root Cause:**
  1. [bootstrap-context.tsx:45-85](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/contexts/bootstrap-context.tsx#L45-L85): `BootstrapProvider` calls `queryClient.setQueryData(...)` for `permissionsKeys.me`, `accessKeys.selectableBranches()`, `administrationKeys.branches()`, `settingsKeys.resolved()`, and `settingsKeys.fiscalYearSelector()` inside **`useEffect`**, which runs *after* `PermissionsProvider` ([permissions-context.tsx:62](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/contexts/permissions-context.tsx#L62)) and `TenantProvider` ([tenant-context.tsx:213-216](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/contexts/tenant-context.tsx#L213-L216)) already render with `!bootstrapLoading === true` — launching Wave 2 (`access/branches` + `permissions/me`) unnecessarily!
  2. [tenant-organization-sync.tsx:18-32](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/provider/tenant-organization-sync.tsx#L18-L32): `TenantOrganizationSync` runs `useQuery(branches)` with `enabled: isAuthenticated` (ignoring `bootstrapLoading`), triggering `read/BranchResource/all` alongside `bootstrap` in Wave 1 even though `bootstrap` returns all 12 branches.
  3. **Settings Key Split (6× `SettingResource/all`):** `bootstrap` populates `settingsKeys.resolved()` (`bootstrap.settingsResolved`), whereas **every** setting hook (`useFiscalYearManagement`, `useVatSettings`, `useLinkedFeeRules`, `useDisplacedTaggingSetting`, `useArrearsRuleSettings`, `useTqmsSanghBranchFilter`, `useReceiptCancelWindow`) calls `useGroupedSettingsQuery` ([useGroupedSettings.ts:16-26](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/settings/hooks/useGroupedSettings.ts#L16-L26)) which queries `settingsKeys.grouped()` → `read/SettingResource/all` with only `staleTime: 2 * 60 * 1000`.
  4. **Unconditional Hidden Subscribers:**
     - `TqmsMemberRegistryPage` calls `useTqmsMemberRegistry(shouldRunLegacy)` → even when `shouldRunLegacy = false`, [useTqmsMemberRegistry.ts:11](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/tqms/hooks/useTqmsMemberRegistry.ts#L11) unconditionally calls `useTqmsSanghBranchFilter()` → triggers the **6th `SettingResource/all` fetch** on a page that doesn't need settings when projected!
     - `DashboardHome.tsx:71`, `ReceiptList.tsx:108`, `MembersPage.tsx` call `useFiscalYearManagement()` just to list active FYs instead of reading `bootstrap.fiscalYears` (or Postman `GET /api/v1/settings/fiscal-year/selector`).
     - `ReceiptList.tsx:109-110` and `VehicleCompliancePage.tsx:240-241` call `useBranches()` & `useUsers()` unconditionally for filter dropdowns despite projected `bills/list` returning `filterOptions` and `TenantContext` already holding `allowedBranches`.
- **Exact Proposed Fix:**
  1. In [bootstrap-context.tsx:45-54](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/contexts/bootstrap-context.tsx#L45-L54), move all `queryClient.setQueryData(...)` seeding **inside `queryFn`** immediately after `fetchSessionBootstrap()` resolves and *before* returning the payload. Wave 2 (`access/branches` & `permissions/me`) vanishes (`0` calls).
  2. In [tenant-organization-sync.tsx:26-32](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/provider/tenant-organization-sync.tsx#L26-L32), gate `branchesQuery` on `enabled: isAuthenticated && !bootstrapLoading` (and extend `/bootstrap` to optionally include `billingEntities` so W1 `BillingEntityResource/all` also collapses into `bootstrap`).
  3. Extend `staleTime` from `2m`/`5m` to **`30 * 60 * 1000` (30 min)** across `useGroupedSettingsQuery` ([useGroupedSettings.ts:22](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/settings/hooks/useGroupedSettings.ts#L22)), `useBranches`, `useBillingEntities`, `useUsers`, `useBillingRules`, and `useVehicleTypes` — all of which already call `invalidateQueries` on every create/update mutation.
  4. Bridge `bootstrap.settingsResolved` (and Postman `GET /api/v1/settings/resolved` / `GET /api/v1/settings/fiscal-year/selector` / `GET /api/v1/settings/vehicle-management/displaced-tagging`) into `useFiscalYearSelector`, `useTqmsSanghBranchFilter`, `useDisplacedTaggingSetting`, and `useVatSettings` so read-only operational routes (`dashboard`, `receipts`, `members`, `unpaid-list`, `tqms-member-registry`) **never** call `read/SettingResource/all` (reserve `SettingResource/all` for Settings/Admin write screens).
  5. Guard `useTqmsSanghBranchFilter()` inside `useTqmsMemberRegistry(enabled)` with `enabled`.
  6. Stabilize `activeBranchId` in [tenant-context.tsx:331-345](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/contexts/tenant-context.tsx#L331-L345) by persisting initial default selection or pinning canonical branch ID (`10`) and cleaning up the 4 duplicate `"Loadboard sthaniya"` rows (`10, 11, 12, 13`) in DB.
- **Expected Savings:** Cold load drops from **3–5 waves (`2.24–2.85 s`) → 1–2 waves (`~0.6–0.9 s`)**; eliminates all **6× `SettingResource/all`**, **3× `BranchResource/all`**, and redundant Wave 2 `access/branches` + `permissions/me`.

#### P0-3: Debloat `/dashboard/billing-new` (Search `301 KB` + `3.53 s` 8-Call Vehicle Select + General Tab)
- **Measured Costs:**
  - `POST tqms/search` (`"GA"`): **`301,298 B` (294.2 KB)** (`461 cache_results` unused); `"Ga Pra-02-001-JHA-2020"` = **`3,974.9 ms`**.
  - Selecting `GA-12-GA-12`: **8 calls in 3 stages spanning `3,533.9 ms`**.
- **Exact Root Causes & Fixes:**
  1. **`POST /api/v1/tqms/search` Payload Bloat (`301 KB`):**
     - *Frontend:* [useTqmsVehicleSearch.ts:8-27](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/hooks/useTqmsVehicleSearch.ts#L8-L27) uses `DEBOUNCE_MS = 100`, `MIN_QUERY_LENGTH = 1`, `staleTime = 0`. Raise to **`DEBOUNCE_MS = 250–300`**, **`MIN_QUERY_LENGTH = 3`** (or `2` with suffix check), and **`staleTime = 60_000`** to prevent `"GA"`-scale floods and instant repeat POSTs.
     - *Backend:* Enforce `page_size` (`20`) on `cache_results` (or only return `cache_results` matching returned `tqms_results`, or add `"include_cache_only": false` request flag). Confirm product decision on whether `cache_results`-only hits (`tqms_results: 0`) should appear or remain excluded.
  2. **Duplicate Bill History Query (Stage 1: `446 ms` + `449 ms`, identical `2,593 B`):**
     - [bill-resource.api.ts:736-749](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/receipts/api/bill-resource.api.ts#L736-L749): `fetchReceiptsByVehicle()` runs `Promise.all` over both `search/BillResource/vehicleNumber/{num}/50` AND `search/BillResource/id/{id}/50` on every vehicle selection.
     - *Fix:* Query by `id` (or `vehicleNumber`) first and only fall back if empty or if reconciled plate changed — OR add a unified Postman/v1 endpoint `GET /api/v1/bills/list?vehicleNumber=...&vehicleId=...` returning deduplicated receipts in 1 round trip.
  3. **Redundant `GET /read/VehicleResource/7426` (Stage 2: `265.0 ms`):**
     - [BillingHeader.tsx:124](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/components/create-bill/BillingHeader.tsx#L124) runs `readVehicleManagementTags(selectedVehicle)` → [vehicle-resource.api.ts:246](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/api/vehicle-resource.api.ts#L246) re-reads `VehicleResource/{cacheId}` even though `tqms/search` **just returned `cacheRecord`** inside `cache_results`!
     - *Fix:* Parse `metadata.tags` directly from `resolvedMatch.cacheRecord` (fall back to `read/VehicleResource/{id}` only when `cacheRecord` lacks metadata).
  4. **Slow Uncached `GET /read_all/VehicleTypes` (Stage 2: `814.1 ms`, `9,400 B`):**
     - [useVehicleCategoryMapping.ts:17-33](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/hooks/useVehicleCategoryMapping.ts#L17-L33) sets `needsTqmsLookup = !vehicle.tqmsVehicleTypeId.trim()`, which triggers `read_all/VehicleTypes` whenever `tqms/search` omits `VehicleTypeId`.
     - *Fix:* Backend should include `VehicleTypeId` in `tqms/search` results (eliminating `read_all/VehicleTypes` completely on vehicle select!). Also raise [useTqmsVehicleTypes.ts:16](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/mappings/tqms-vehicle-type/hooks/useTqmsVehicleTypes.ts#L16) `staleTime` to `30–60 min` and add backend `ETag` + `Cache-Control` to `GET /api/v1/read_all/VehicleTypes`.
  5. **Late Stage 3 `GET /read/BranchResource/all` (`+3,344 ms`, `189.6 ms`):**
     - [VehicleBilling.tsx:83](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/components/create-bill/VehicleBilling.tsx#L83) calls `useBranches()` inside `<VehicleBilling>` (only mounted after vehicle select). Fixed automatically by **P0-2** (bootstrap sync + `30m` `staleTime`) or reading `allowedBranches` from `TenantContext`.
  6. **General Billing Combobox Landmine:**
     - [GeneralBillingWorkspace.tsx:47-49](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/components/create-bill/GeneralBillingWorkspace.tsx#L47-L49) triggers legacy `useReceipts()` stream when the customer combobox opens. Replace with debounced `fetchBillsList({ search, pageSize: 10 })`.

---

### P1 — High-Value Quick Wins (Frontend & Proxy)

#### P1-1: Eliminate N+1 Blacklist Refetch (`isBlacklisted/true/all` → `VehicleId/{id}/20`)
- **Measured Cost:** `744.1 ms` on `billing-new` (`S2`), `120.1 ms` on `vehicle-blacklist` (`S2`), returning the **exact same `891 B` record (`id: 7433`)**; adds an entire extra sequential wave (`W4 → W5`) to cold `billing-new` load and scales `O(N)` with blacklisted vehicles.
- **Root Cause:** [vehicle-blacklist.api.ts:159-202](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/blacklist/api/vehicle-blacklist.api.ts#L159-L202) (`getCurrentBlacklistStates`) re-queries `search/VehicleResource/VehicleId/{id}/20` for every blacklisted vehicle returned by `isBlacklisted/true/all`, and [useVehicleBlacklist.ts:17-22](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/blacklist/hooks/useVehicleBlacklist.ts#L17-L22) blocks on `useTqmsSanghBranchFilter()` (`SettingResource/all` wave dependency) with `staleTime: 30s`.
- **Proposed Fix:** Remove `getCurrentBlacklistStates()` (or gate behind an explicit reconciliation tool if duplicate `VehicleResource` rows exist), use `useTenantContext().sanghBranch` instead of `useTqmsSanghBranchFilter()`, and raise `staleTime` to `5 * 60 * 1000` (already invalidated by all 4 blacklist mutations at lines `27–46`).

#### P1-2: Remove Dead Hover/Click Prefetch on `/dashboard/tqms-member-registry`
- **Measured Cost:** `317.1 ms` (`636 B`) on click + `314.7 ms` (`644 B`) per hovered row (`read/VehicleResource/{id}`).
- **Root Cause:** [TqmsMemberRegistryPage.tsx:14,122,317](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/tqms/components/TqmsMemberRegistryPage.tsx#L14) wires `onRowMouseEnter={(vehicle) => prefetchVehicleDetail(vehicle.id)}`, yet the table has **no detail modal, drawer, or row-click consumer**.
- **Proposed Fix:** Delete `usePrefetchVehicleDetail` import, hook call, and `onRowMouseEnter` prop from `TqmsMemberRegistryPage`.

#### P1-3: Stop Eager `sms/templates` on `/dashboard/receipts` Mount & Unify Cache TTL
- **Measured Cost:** `354.6 ms` (`1,994 B`) eager call on every `/dashboard/receipts` mount + `312.5 ms` duplicate call in `unpaid-list` SMS modal.
- **Root Cause:** [ReceiptList.tsx:111-116](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/receipts/components/ReceiptList.tsx#L111-L116) unconditionally runs `useQuery(smsKeys.templates())` on mount, **even though `sendReceiptSms` at [ReceiptList.tsx:270-276](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/receipts/components/ReceiptList.tsx#L270-L276) already lazily calls `queryClient.fetchQuery(...)` when the user clicks Send SMS!** Meanwhile [ArrearsActionModals.tsx:460](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/compliance/components/ArrearsActionModals.tsx#L460) sets a shorter `staleTime: 2m`.
- **Proposed Fix:** Remove the eager `useQuery` at `ReceiptList.tsx:111-116` (keep lazy `queryClient.fetchQuery` at L272) and standardize `staleTime: 15 * 60 * 1000` on `smsKeys.templates()`.

#### P1-4: Enable Gzip/Brotli Compression & Clean Headers in Proxy (`route.ts`)
- **Measured Cost:** `301 KB` (`tqms/search`), `56 KB` (`BillingRuleResource`), `14 KB` (`dashboard/overview`), `11.8 KB` (`vehicles/owners`), `9.4 KB` (`VehicleTypes`) transferred **100% uncompressed**.
- **Root Cause:** [app/backend-api/[...path]/route.ts:86-113](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/app/backend-api/[...path]/route.ts#L86-L113) omits `accept-encoding` in `FORWARDED_REQUEST_HEADERS` and strips `content-encoding` / `content-length` in `responseHeaders()`.
- **Proposed Fix:** Pass through `accept-encoding`, preserve upstream `content-encoding` + `content-length` for non-streaming responses (or gzip/brotli compress JSON responses >1 KB in Node if backend sends uncompressed), and strip Next.js RSC `Vary` headers from API responses.
- **Expected Savings:** ~75–85% byte reduction on JSON payloads (`301 KB` → `~30–45 KB`, `56 KB` → `~7–9 KB`).

#### P1-5: Remove Redundant Hook Subscriptions in Projected Pages
- [MembersPage.tsx:165](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/members/components/MembersPage.tsx#L165): Calls `useVehicleTypes()` unconditionally (`shouldRunLegacy` only gates `useTqmsVehicleTypes`, NOT `useVehicleTypes()`!), causing `VehicleCategoryResource/all` (`334.6 ms`) on hard reloads even when `/members/list` succeeds. Gate or pass `{ enabled: shouldRunLegacy }`.
- [ReceiptList.tsx:108-110](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/receipts/components/ReceiptList.tsx#L108-L110) & [VehicleCompliancePage.tsx:240-241](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/compliance/components/VehicleCompliancePage.tsx#L240-L241): Gate `useUsers()` behind legacy mode if projected endpoints return `filterOptions.users` / `branches`, or keep warm via `30m` `staleTime` + bootstrap seeding.
- [ReceiptList.tsx](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/receipts/hooks/use-bills-list.ts): Optional debounce (200ms) or button-specific hover for `prefetchBill` (`BillResource/{id}`) instead of triggering on casual mouse-over across table rows.

---

### P2 — Backend Caching, ETag Determinism & Payload Shaping

1. **Deterministic Weak ETags on Dynamic Endpoints:** Fix server ETag generation on `/api/v1/bootstrap`, `/api/v1/dashboard/overview`, `/api/v1/members/counts`, and `/api/v1/members/list` (hash canonical sorted JSON excluding volatile metadata/timestamps) so `If-None-Match` yields real `304 Not Modified` responses instead of 0% hit rate.
2. **Add `ETag` + `Cache-Control` to Uncached Lookup Endpoints:** Add `ETag` and `Cache-Control: private, max-age=300` (or `60, stale-while-revalidate=300`) to `GET /api/v1/read_all/VehicleTypes` (currently `814.1 ms` / `9.4 KB` uncached), `GET /api/v1/sms/templates`, `GET /api/v1/access/branches`, and `GET /api/v1/permissions/me`.
3. **Add Short `max-age` to Stable Master Resources:** Upgrade `/read/SettingResource/all`, `/read/BranchResource/all`, `/read/BillingEntityResource/all`, `/read/UserResource/all`, `/read/VehicleCategoryResource/all`, `/read/BillingRuleResource/all` from `private, no-cache` to `private, max-age=60, must-revalidate` (eliminating `315–1,278 ms` `304` RTTs during browser reloads within the freshness window).
4. **Slim Large Responses:**
   - `/api/v1/dashboard/overview`: Aggregate `vehicleBreakdown` (179 items, ~8 KB) server-side into top 10 + `"Other"` (keep full 179 array behind `?fullBreakdown=true` if exported).
   - `/api/v1/bills/list`: Stop repeating static `filterOptions` on every search/page change (pass `?includeFilterOptions=true` only on initial filterless load).
   - `/api/v1/read/BillingRuleResource/all` (`56.1 KB`, `142` rules): Support `/search/BillingRuleResource/status/ACTIVE/...` or a projected active-rules endpoint scoped by active fiscal year (`~56 KB` → `~8–15 KB`).

---

### P3 — Benchmark & Verification Protocol (Before/After)
1. Measure cleanly on **production build** (`npm run build` + `npm run start`) in addition to `npm run dev` so Next.js `reactStrictMode` dev-only mount aborts are separated from real production network traffic.
2. Capture identical Chrome Performance + Network HAR traces across all 8 routes verifying against target budgets:
   - Cold `/dashboard`: **≤ 2 waves, ≤ 4 calls, ≤ 900 ms**
   - `/dashboard/billing-new` vehicle select: **≤ 3 calls, ≤ 900 ms**
   - `/dashboard/unpaid-list?view=insurance`: **0 stale calls immediately; 1 call / ≤ 500 ms with backend projection**
   - Cross-route SPA `SettingResource/all` / `BranchResource/all` / `UserResource/all` re-fetches: **0** (for normal 30-min session)

---

## 7. Decision Matrix — API Removals & Behavior Changes Requiring Your Approval

Please review and confirm **Yes / No / Preference** for each candidate change below before any code is modified:

| # | Module / Screen | Candidate API Call Removal or Behavior Change | Measured Impact | Tradeoff / Question for You |
|---:|---|---|---|---:|
| **1** | **TQMS सदस्य सूची** (`/dashboard/tqms-member-registry`) | **Remove** `GET /read/VehicleResource/{id}` on row hover & click | **-315 ms / call** on every hover/click | This page currently has no detail modal/drawer. **Remove completely?** *(Re-adding later if a detail drawer is built takes 2 lines.)* |
| **2** | **रसीदहरू** (`/dashboard/receipts`) | **Remove eager** `GET /sms/templates` on page mount; keep lazy fetch only when clicking Send SMS | **-354.6 ms** on every receipts page load | First SMS click will wait ~300 ms once (then cached 15m). **Approve moving to lazy-on-SMS-click?** |
| **3** | **रसीदहरू** (`/dashboard/receipts`) | `GET /read/BillResource/{id}` on table row hover (`341.4 ms`) | Prevents wasted calls when scanning cursor across rows vs 0 ms modal open | Keep hover prefetch as-is, **add 200 ms hover intent debounce** / move to Edit-button hover, or **remove hover prefetch (fetch on click)**? |
| **4** | **Billing New & कालोसूची** | **Remove** sequential `GET /search/VehicleResource/VehicleId/{id}/20` after `isBlacklisted/true/all` | **-744.1 ms** on `billing-new`, **-120.1 ms** on `vehicle-blacklist` (prevents `O(N)` fan-out) | Can `isBlacklisted/true/all` be trusted directly without re-querying each vehicle's history, or do historical duplicate `VehicleResource` rows still require a backend fix first? |
| **5** | **Billing New** (Vehicle Select) | **Stop parallel dual call** `BillResource/vehicleNumber/.../50` + `BillResource/id/.../50` (query one first, fallback only if empty / plate mismatch) | **-1 call (`-448 ms`, `-2.59 KB`)** on every vehicle select | Approve sequential fallback (or single combined backend `bills/list` query) instead of unconditional parallel duplicate? |
| **6** | **Billing New** (Vehicle Select) | **Remove** `GET /read/VehicleResource/{id}` (`265 ms`) by reading management tags (`स्वयम्` / `संघ`) from `tqms/search` `cache_results` | **-1 call (`-265 ms`)** on every vehicle select | Approve using `cache_results` from `tqms/search` for management tags (or confirm backend always includes `metadata.tags` in `cache_results`)? |
| **7** | **Billing New** (Vehicle Select) | Defer `GET /tqms/vehicle_documents/{plate}` (`492.9 ms`) until document drawer / insurance-eligibility action instead of firing eagerly on every vehicle select | **-1 call (`-493 ms`)** if deferred | Is `tqms/vehicle_documents` needed immediately upon selecting any vehicle for membership billing, or can it load lazily / only when needed? |
| **8** | **Billing New** (Vehicle Search) | Min query length **1 → 3 chars** + **250ms debounce** on `POST /tqms/search` + ask backend to limit `cache_results` (`461` rows / `301 KB`) | **-95% search bytes** (`301 KB` → `~10–15 KB`) + fewer keystroke bursts | Confirm: **(a)** Is `MIN_QUERY_LENGTH = 3` (or `2`) acceptable when typing plate numbers? **(b)** When `tqms_results` is empty but `cache_results` has 1 hit (e.g. `Ga Pra-02-001-JHA-2020`), should it stay hidden ("not found") or fall back to cached record? |
| **9** | **All Modules (Shell)** | Replace 6× `GET /read/SettingResource/all` on operational views with `bootstrap.settingsResolved` + `30 min` cache TTL (keeping `/SettingResource/all` only on Settings pages) | Eliminates **6× re-fetches (`315–1,278 ms` each)** across routes | Do admins expect setting changes made by *another* browser session to take effect within <2 minutes without a page refresh, or is `30 min` cache + immediate invalidation on local save ideal? |
| **10** | **बक्यौता / म्याद** (`/unpaid-list` document tabs) | Fix stale-row race immediately (`!isPlaceholderData`) + move 2N TQMS compliance hydration (`32` calls / `11.94 s`) to backend `vehicles/compliance/arrears` projection | **-20 wasted calls immediately**; **`11.94 s` → `<0.5 s`** with backend change | Can the backend team add cached document expiry/company fields into `/api/v1/vehicles/compliance/arrears` (or a batch endpoint), or should frontend optimization focus on stopping the 20 stale-row calls + removing unnecessary `vehicle_documents` calls where `vehicle_details` already has data? |
