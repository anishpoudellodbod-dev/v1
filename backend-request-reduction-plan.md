# Frontend-to-Backend Request & Payload Reduction Plan

**Target:** Narayani Billing SaaS Frontend (Next.js 16) <-> Narayani Billing Backend (`v1` API)
**Measured Against Live API:** `https://billingtestapi.lodbod.com/api/v1` (probed `2026-12-01`)

---

## 1. Executive Summary & Measured Live Baseline

Today, almost every list, report, and dashboard screen transfers **~0.4 MB to ~2.55 MB** of unprojected PostgreSQL/cache JSON envelopes (`BillResource`, `VehicleResource`, `MemberResource`, `BillingRuleResource`) to compute pagination, totals, tabs, or charts on the browser CPU. Even after switching `VehicleResource` and `BillResource` to progressive SSE (`GET /api/v1/streams/read/...`), total bytes over the wire remain multi-megabyte on every cache miss or filter change.

### Measured Live Endpoint Payloads & Response Shapes

| Endpoint | Live Rows | Uncompressed Size | Observed Latency | Key Structural Observations |
| --- | --- | --- | --- | --- |
| `POST /api/v1/auth/login` | 1 | ~2 KB | — | Already returns `id`, `name`, `role`, `tenantId`, `branchId`, `sanghBranch`, `allBranches`, `sthaniyaBranches`, `permissionPolicy`, `permissionResource`, `token`. |
| `GET /api/v1/read/VehicleResource/all` | 3,219 | **2,131.9 KB** (~2.08 MB) | 758 ms | Full `Owners[]`, nested compliance docs, timestamps on every row even when rendering a 4-column table. |
| `GET /api/v1/read/BillResource/all` | 299 | **381.8 KB** | 175 ms | Contains full `auditHistory[]`, item arrays, full vehicle/branch sub-objects, and **3 null-content rows** (`id: 323, 325, 328` with `inner_content: null`). |
| `GET /api/v1/members` | summary + list | **251.8 KB** | 264 ms | Returns full `VehicleResource` envelopes inside `total_users` instead of counts-only or paginated summaries. |
| `GET /api/v1/members/active` | filtered list | **80.0 KB** | 131 ms | Returns full unpaginated `VehicleResource` objects rather than compact member summary rows. |
| `GET /api/v1/read/BillingRuleResource/all` | 141 | **56.4 KB** | 89 ms | Reasonable for cached config, though could drop null/unused keys. |
| `GET /api/v1/read/MemberResource/all` | 5 | 1.4 KB | 96 ms | Includes sample/incomplete rows (`id: 3, 4, 5, 6`) lacking `vehicleId`. |
| `GET /api/v1/dashboard/statistics` | 1 | **0.36 KB** | 115 ms | Lightweight aggregate (`total_users_year`, `total_active_users_year`, `new_users_year`, `displaced_users_year`, `total_inactive_users_year`). |
| `GET /api/v1/access/branches` | 1 | **0.17 KB** | 122 ms | Tiny JSON (`sthaniyaBranches`, `allBranches`, `canSelectAllBranches`, `activeFilterBranch`). |
| `GET /api/v1/permissions/me` | 1 | **1.8 KB** | 98 ms | Redundant on initial login because `auth/login` already embeds `permissionPolicy` / `permissionResource`. |
| `GET /api/v1/settings/resolved` | 1 | **0.94 KB** | 163 ms | Small resolved config object; much lighter than parsing 4 raw `SettingResource` rows + merges repeatedly. |
| `GET /api/v1/reports/filter-options` | 1 | **5.5 KB** | 152 ms | Replaces scanning all receipts + branches + users + billing rules just to populate `<Select>` dropdowns. |
| `GET /api/v1/reports/income?page=1&pageSize=3` | 3 (286 total) | **2.2 KB** | 87 ms | Server-paginated flat rows (`summary.totalIncome`, `summary.totalTransactions`, `rows[]`). **99.4% smaller** than `BillResource/all`. |
| `GET /api/v1/reports/fee-head-wise?page=1&pageSize=3` | 3 | **11.2 KB** | 101 ms | Flat fee-head columns + rows vs 381.8 KB + client aggregation. |
| `GET /api/v1/reports/vehicle-category?page=1&pageSize=3` | 3 | **21.3 KB** | 107 ms | Server-joined category + route permit + receipt rows vs 381.8 KB + category mapping. |
| `GET /api/v1/reports/mahasang?page=1&pageSize=3` | 3 (296 total) | **1.4 KB** | 81 ms | Server-joined Mahasang summary vs **2,513.6 KB** (`BillResource` + `VehicleResource`). **99.94% smaller!** |

> **Observed SSE Envelope Note:** `GET /api/v1/streams/read/{Resource}/{batchSize}/{offset}/{batchCount}` wraps batches in SSE events (`event: metadata`, `event: data` with `{ items: [...] }`, and `event: done`). Filtering control events in `lib/api/stream-resource.ts` is mandatory so metadata/done envelopes are never passed to resource parsers.

---

## 2. Page-by-Page Request & Data Transfer Audit

| Page / Route | Current Mount Strategy | Current Wire Payload (Cold Cache) | Proposed Target Strategy | Target Payload (Cold) | Reduction |
| --- | --- | --- | --- | --- | --- |
| **App Shell & Auth Boot** | `permissions/me` + `access/branches` + `BranchResource/all` + `SettingResource/all` + `settings/resolved` (5+ calls) | ~8.0 KB (plus extra RTTs) | Hydrate `permissions/me` & selectable branches from `auth/login` response on fresh login; consolidate app boot on `GET /api/v1/bootstrap` on reload | **1 call (~3.0 KB)** | **~62–80% fewer RTTs** |
| **Dashboard (`/dashboard`)** | `dashboard/statistics` + `BillResource` stream + `VehicleResource` stream + `MemberResource/all` + `BillingRuleResource/all` + blacklist search | **~2,570 KB** (6+ calls) | Single `GET /api/v1/dashboard/overview?fiscalYear=...` returning KPIs, 12-month trend, payment mix, fee-head top-6, vehicle breakdown, and 6 recent bills | **1 call (~4 KB)** | **~99.8%** |
| **Receipts (`/dashboard/receipts`)** | Full `BillResource` SSE stream + `UserResource/all` + `BranchResource/all` + `SettingResource/all` | **~388 KB** | Server-paginated `GET /api/v1/bills/list?page=1&pageSize=10&...` (~4 KB); fetch full `read/BillResource/{id}` lazily only on Print / View / Correct | **1–2 calls (~4–6 KB)** | **~98.5%** |
| **Members (`/dashboard/members`)** | `BillResource` stream + `VehicleResource` stream + `members` + `members/{tab}` + `MemberResource/all` + `VehicleCategoryResource` + `VehicleTypes` + `BillingRuleResource` + blacklist | **~2,850 KB** | `GET /api/v1/members/counts?fiscalYear=...` (~0.3 KB) + `GET /api/v1/members/list?tab=...&page=1&pageSize=20` (~5 KB) | **2 calls (~5.5 KB)** | **~99.8%** |
| **TQMS Member Registry (`/dashboard/tqms-member-registry`)** | Full `VehicleResource` SSE stream (`3,219` rows) + `SettingResource/all` | **~2,133 KB** | Paginated `GET /api/v1/vehicles/list?page=1&pageSize=25&status=ACTIVE&branch=...&search=...` (full download only if user clicks Excel/PDF export) | **1 call (~5 KB)** | **~99.7%** |
| **TQMS Owner Directory (`/dashboard/tqms-owner-directory`)** | Full `VehicleResource` SSE stream (`3,219` rows) | **~2,132 KB** | Server-grouped & paginated `GET /api/v1/vehicles/owners?page=1&pageSize=25&branch=...&search=...` | **1 call (~5 KB)** | **~99.7%** |
| **Unpaid / Compliance List (`/dashboard/unpaid-list`)** | `VehicleResource` stream + `BillResource` stream + `SettingResource/all` + `BranchResource/all` + `UserResource/all` | **~2,520 KB** | Server-evaluated & paginated `GET /api/v1/vehicles/compliance/arrears?view=...&page=1&pageSize=25&...` | **1 call (~5 KB)** | **~99.8%** |
| **Income / Fee-Head / Category / Mahasang Reports** | Client-side filtering/aggregation over full `BillResource` (+ `VehicleResource` for Mahasang) | **~382 KB to 2,514 KB** | Wire existing `GET /api/v1/reports/filter-options` + `/reports/income`, `/reports/fee-head-wise`, `/reports/vehicle-category`, `/reports/mahasang` (+ `/export`) | **1–2 calls (~3–12 KB)** | **~97–99.9%** |
| **Platform Admin (`/platform/*`)** | Cross-resource client reads across tenants | **~50–400 KB+** | Dedicated `GET /api/v1/platform/overview` + lightweight tenant list projections | **1 call (~2–4 KB)** | **~90%+** |

---

## 3. Existing Under-Utilized Backend Routes (Immediate Wins)

These routes **already exist** on the live backend (`v1`) and require zero new endpoints—only minor parity alignment and frontend wiring:

1. **Reports Suite (Already Live):**
   - `GET /api/v1/reports/filter-options` (`5.5 KB`) -> populates Fiscal Years, Branches, Users, Fee Heads.
   - `GET /api/v1/reports/income?fiscalYear=...&branch=...&page=1&pageSize=15` (`~2.2 KB/page`) & `/reports/income/export`
   - `GET /api/v1/reports/fee-head-wise?fiscalYear=...&branch=...&page=1&pageSize=15` (`~11.2 KB/page`) & `/reports/fee-head-wise/export`
   - `GET /api/v1/reports/vehicle-category?fiscalYear=...&branch=...&page=1&pageSize=25` (`~21 KB/page`) & `/reports/vehicle-category/export`
   - `GET /api/v1/reports/mahasang?fiscalYear=...&branch=...&page=1&pageSize=25` (`~1.4 KB/page`) & `POST /api/v1/reports/mahasang/export`
   - *Gap to verify with backend before switching UI:* ensure `total` / `totalCount` is returned consistently across all 4 report endpoints alongside `dateFrom`, `dateTo`, `user`, `feeHead`, `paymentMethod`, and `status` query filters so pagination shows exact total row counts (`कुल रेकर्ड`).
2. **`POST /api/v1/auth/login` Embedded Metadata:**
   - Response already contains `permissionPolicy`, `sthaniyaBranches`, `allBranches`, `branchId`, `sanghBranch`, `tenantId`.
   - Frontend can immediately seed `PermissionsProvider` and `TenantProvider` caches after login, saving 2 redundant initial requests (`permissions/me` + `access/branches`) during fresh sign-in.
3. **`GET /api/v1/settings/resolved` (`0.94 KB`) & `GET /api/v1/settings/fiscal-year/selector` (`0.25 KB`):**
   - Prefer these tiny resolved endpoints for read-only consumers instead of fetching `read/SettingResource/all` and re-deriving settings client-side.

---

## 4. Proposed Minimal-Payload Backend Routes (New & Enhanced Contracts)

Every proposed route transfers **only projected fields required by the active screen**, pre-aggregated or paginated server-side (typically **< 6 KB per request** instead of 400 KB–2.5 MB).

### 4.1 `GET /api/v1/bootstrap` *(Session Boot Consolidation)*
Replaces separate mount calls for `permissions/me`, `access/branches`, `BranchResource/all`, `settings/resolved`, and `settings/fiscal-year/selector`.
- **Query Params:** `tenantId` (optional)
- **Minimal Response (~3 KB):**
  ```json
  {
    "user": { "id": 3, "name": "Admin", "email": "admin@narayanisangh.com", "role": "Admin", "tenantId": "loadboard-sthaniya", "branchId": "1" },
    "permissions": { "schemaVersion": "1.0", "status": "ACTIVE", "branchIds": [], "allow": {}, "deny": {}, "requireAudit": [] },
    "access": { "sthaniyaBranches": ["Loadboard sthaniya"], "allBranches": false, "canSelectAllBranches": false, "activeFilterBranch": "Loadboard sthaniya" },
    "branches": [{ "id": "1", "code": "MAIN", "name": "Main Branch", "status": "ACTIVE" }],
    "fiscalYears": { "current": "2083/84", "selectable": ["2079/80", "2080/81", "2081/82", "2082/83", "2083/84", "2084/85"] },
    "settingsResolved": { "sanghBranch": "Loadboard sthaniya", "vat": { "enabled": false, "rate": 13 }, "displacedTagging": { "enabled": true } }
  }
  ```

### 4.2 `GET /api/v1/dashboard/overview` *(Dashboard Analytics Summary)*
Replaces downloading 2,132 KB of `VehicleResource` + 382 KB of `BillResource` + `MemberResource` just to draw dashboard cards and charts.
- **Query Params:** `fiscalYear` (default active FY), `branch` (optional)
- **Minimal Response (~4 KB):**
  ```json
  {
    "fiscalYear": "2083/84",
    "kpis": {
      "totalMembers": 103,
      "activeMembers": 98,
      "newMembers": 98,
      "displacedMembers": 0,
      "inactiveMembers": 5,
      "blacklistedMembers": 2,
      "totalCollectionAmount": 475701.19,
      "totalReceiptsCount": 286
    },
    "incomeTrend": [{ "month": "2083-04", "label": "श्रावण", "amount": 85000, "count": 42 }],
    "paymentMethods": [{ "method": "नगद", "amount": 320000, "count": 190 }],
    "feeHeadSummary": [{ "feeHeadId": "3", "name": "सदस्यता नविकरण शूल्क", "amount": 250000, "count": 180 }],
    "vehicleBreakdown": [{ "label": "Bus", "count": 48 }],
    "recentBillings": [
      { "id": "300", "receiptNumber": "MAIN.300", "vehicleNumber": "State-3-D-HN-9866", "customerName": "testshipper", "totalAmount": 793, "billingDate": "2026-11-30", "status": "PAID", "paymentMethod": "नगद" }
    ]
  }
  ```

### 4.3 `GET /api/v1/bills/list` *(Server-Paginated Receipts List)*
Replaces streaming all 299+ `BillResource` rows (382 KB and growing) just to show 10 rows per page on `/dashboard/receipts`.
- **Query Params:** `page`, `pageSize` (default `10`, max `100`), `fiscalYear`, `branch`, `user`, `status`, `paymentMethod`, `billingType`, `dateFrom`, `dateTo`, `search`, `sortBy` (`receiptNumber | paymentDate | totalAmount | vehicleNumber | customer`), `sortDir` (`asc | desc`)
- **Minimal Response (~4 KB for 10 rows):**
  ```json
  {
    "total": 296,
    "page": 1,
    "pageSize": 10,
    "filterOptions": {
      "fiscalYears": ["2083/84", "2082/83"],
      "branches": ["Main Branch", "Esewa"],
      "users": ["System Administrator", "admin"],
      "paymentMethods": ["नगद", "eSewa", "अनलाइन"]
    },
    "rows": [
      {
        "id": "300",
        "receiptNumber": "MAIN.300",
        "billingType": "MEMBERSHIP",
        "vehicleId": "36018",
        "vehicleNumber": "State-3-D-HN-9866",
        "finalDigits": "9866",
        "customerName": "testshipper",
        "operatorName": "",
        "phone": "9800000000",
        "fiscalYear": "2083/84",
        "branchName": "Main Branch",
        "userName": "System Administrator",
        "billingDate": "2026-11-30",
        "validUntil": "2027-07-16",
        "paymentMethod": "नगद",
        "status": "PAID",
        "totalAmount": 793,
        "printedCopyCount": 1
      }
    ]
  }
  ```
- **Detail Hydration (Lazy):** Viewing details, printing a PDF, SMS sending, cancelling, or correcting a single row calls the existing `GET /api/v1/read/BillResource/{billId}` (~1.3 KB for 1 record).

### 4.4 `GET /api/v1/members/counts` & `GET /api/v1/members/list` *(Server-Paginated Member Directory)*
Replaces fetching **2,850 KB** (`VehicleResource` + `BillResource` + `members` + `members/active`) on `/dashboard/members`.
- **`GET /api/v1/members/counts?fiscalYear=2083%2F84` (~0.3 KB):**
  ```json
  {
    "fiscalYear": "2083/84",
    "counts": { "total": 103, "active": 98, "new": 98, "inactive": 5, "displaced": 0, "blacklisted": 2, "nonMemberBlacklisted": 1 }
  }
  ```
- **`GET /api/v1/members/list?tab=all&fiscalYear=2083%2F84&search=&page=1&pageSize=20&sortBy=ownerName&sortDir=asc` (~5 KB for 20 rows):**
  ```json
  {
    "total": 103,
    "page": 1,
    "pageSize": 20,
    "rows": [
      {
        "memberNumber": "MAIN-001",
        "vehicleId": "34482",
        "vehicleNumber": "RA-9-GA-9990",
        "vehicleType": "Truck",
        "tqmsVehicleType": "22 dimensional",
        "ownerName": "samir thapa",
        "sanchalakName": "samir thapa",
        "status": "ACTIVE",
        "validUntil": "2083-03-32",
        "phone": "9854712581",
        "email": "",
        "address": "Bara",
        "registrationDate": "2082-04-01",
        "isDisplaced": false,
        "isBlacklisted": false
      }
    ]
  }
  ```

### 4.5 `GET /api/v1/vehicles/list` *(Compact Paginated Vehicle Registry)*
Replaces loading all 3,219 `VehicleResource` rows (**2,132 KB**) for `/dashboard/tqms-member-registry`.
- **Query Params:** `page`, `pageSize` (default `25`), `status` (`ACTIVE`), `branch`, `search`, `fields=compact`
- **Minimal Response (~5 KB for 25 rows):** Returns `total`, `page`, `pageSize`, and projected `{ id, vehicleId, vehicleNumber, vehicleType, ownerName, operatorName, phone, isDummyPhoneUsed, branch, status, address }` per row.

### 4.6 `GET /api/v1/vehicles/owners` *(Server-Grouped Owner Directory)*
Replaces loading 2,132 KB of `VehicleResource` rows and grouping owners in browser JS on `/dashboard/tqms-owner-directory`.
- **Query Params:** `page`, `pageSize`, `branch`, `search`
- **Minimal Response (~5 KB for 25 owner groups):**
  ```json
  {
    "totalOwners": 1840,
    "totalVehicles": 3219,
    "page": 1,
    "pageSize": 25,
    "rows": [
      {
        "ownerKey": "phone:9854712581",
        "name": "samir thapa",
        "ownerType": "INDIVIDUAL",
        "phone": "9854712581",
        "identityNumber": "",
        "address": "Bara",
        "vehicleCount": 2,
        "vehicles": [
          { "vehicleId": "34482", "vehicleNumber": "RA-9-GA-9990", "vehicleType": "22 dimensional" }
        ]
      }
    ]
  }
  ```

### 4.7 `GET /api/v1/vehicles/compliance/arrears` *(Server-Evaluated Arrears & Expiry List)*
Replaces loading 2.5+ MB (`VehicleResource` + `BillResource`) for `/dashboard/unpaid-list`.
- **Query Params:** `view` (`membership | neverBilled | paidExpired | monthlyPaid | insurance | bluebook | routePermit | checkPass`), `branch`, `complianceStatus` (`all | expired | valid | unknown`), `overdueAge`, `search`, `page`, `pageSize`
- **Minimal Response (~5 KB for 25 rows):** `total`, `page`, `pageSize`, and projected vehicle/owner/receipt/expiry fields.

### 4.8 `GET /api/v1/platform/overview` *(Multi-Tenant Platform Summary)*
Replaces scanning multiple tenant resources sequentially for `/platform/dashboard`.
- **Minimal Response (~2 KB):** Tenant branch counts, user counts per role, active SMS/eSewa status, last sync timestamps, and recent audit/action counts.

### 4.9 Optional Enhancement to Existing Generic Endpoints
For screens or exports that genuinely need bulk streaming (`Excel/PDF` full-dataset export):
- Support `?fields=id,inner_content.VehicleId,...` sparse fieldsets on `GET /api/v1/streams/read/{ResourceName}/...` and `GET /api/v1/read/{ResourceName}/all`.
- Exclude `inner_content IS NULL` tombstone rows server-side in `read/*/all` and `streams/read/*` so dead rows (e.g., `BillResource` IDs `323, 325, 328`) are never sent over the wire.
- Emit HTTP `ETag` + support `If-None-Match` (`304 Not Modified`) plus HTTP `br`/`gzip` compression on `/read/*/all`, `/reports/*`, and `/billingRuleResource` (a 2 MB JSON payload typically shrinks to **~180–250 KB** over gzip/Brotli).

---

## 5. Implementation Roadmap

### Frontend Roadmap (Zero-Regression Progressive Adoption)
1. **Phase A (Completed in Current Turn — Safe Alignment):**
   - Filter SSE `event: metadata` and `event: done` frames in `lib/api/stream-resource.ts` (`readStreamResponse` & `parseStreamedPayload`).
   - Add tolerant row-level parsing (`parseBillResourcesSafely`, `parseMemberResourcesSafely`, safe loop in `parseMemberVehicleDetails`) so null/sample DB rows do not crash pages.
   - Hydrate optional login identity fallbacks (`id`, `name`, `sanghBranch`) cleanly in `features/auth/api/auth-client.ts`.
2. **Phase B (Use Existing Lightweight Server Routes First):**
   - Hydrate `PermissionsProvider` and selectable Sthaniya branches from `auth/login` payload on fresh login, skipping immediate duplicate `permissions/me` & `access/branches` calls.
   - Wire `features/reports/hooks/useServerReports.ts` into `IncomeReportPage`, `FeeHeadWiseReportPage`, `VehicleCategoryReportPage`, and `MahasangReportPage` once filter/total parity is confirmed against existing backend routes, falling back cleanly if an older backend omits a field.
3. **Phase C (Switch Heavy Tables & Dashboard to New Projected Routes):**
   - Switch `DashboardHome` -> `GET /api/v1/dashboard/overview`.
   - Switch `ReceiptList` -> `GET /api/v1/bills/list` + on-demand `read/BillResource/{id}` for modals/prints/corrections.
   - Switch `MembersPage` -> `GET /api/v1/members/counts` + `GET /api/v1/members/list`.
   - Switch `TqmsMemberRegistryPage`, `TqmsOwnerDirectoryPage`, and `VehicleCompliancePage` -> `GET /api/v1/vehicles/list`, `/vehicles/owners`, and `/vehicles/compliance/arrears`.
   - Retain server-side `/export` endpoints (`xlsx` / `pdf` / `csv`) so client export never needs to download 3,200+ rows just to build a file.

### Backend Roadmap (High-Level Recommendations)
*(Note: Frontend workspace does not contain backend source code; recommendations are described conceptually at the API/data-layer level.)*
1. **SQL / Cache Projections Instead of Full Document Envelope Reads:** Project only summary columns for list routes (`/bills/list`, `/members/list`, `/vehicles/list`, `/vehicles/owners`, `/vehicles/compliance/arrears`, `/dashboard/overview`) so multi-kilobyte nested arrays (`auditHistory`, full `Owners` KYC blobs, attachment metadata) stay on the server until a detail view opens.
2. **Database Indexes & Materialized/Cached Aggregates:** Ensure indexes cover `(resource_name, sangh_branch)`, bill fiscal-year/date filters, and normalized vehicle numbers; maintain lightweight cached/incremental counters for `/dashboard/overview` and `/members/counts`.
3. **Tombstone / Schema Hygiene:** Avoid emitting `inner_content: null` tombstone rows on collection reads/streams, or filter invalid rows in the collection query itself.
4. **Transport Compression & Conditional Caching:** Enable gzip/Brotli compression at the API/reverse-proxy layer and `ETag` (`304 Not Modified`) headers for slowly changing resources (`BillingRuleResource`, `BranchResource`, `VehicleCategoryResource`, `SettingResource`).
