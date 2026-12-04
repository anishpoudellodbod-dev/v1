# Backend Network Debloat & API Optimization Recommendations

> [!IMPORTANT]
> **Source Code Is the Ultimate Source of Truth:** Always inspect the live backend and frontend source code before implementing any recommendation in this document. If there is any conflict between these specifications, `debloat.md`, `narayani_billing_v1.postman_collection.json`, and the actual backend handlers/schemas/database models, **treat the source code as authoritative** and reconcile contracts explicitly across both teams.

**Related Audit Baseline:** [debloat.md](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/debloat.md)  
**Frontend Counterpart:** [frontend-recommendations.md](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/frontend-recommendations.md)  
**API Contract Reference:** `narayani_billing_v1.postman_collection.json` (`/api/v1/*`)  
**Scope:** Backend API performance, response shaping, caching/ETag correctness, compression, and contract evolution based on empirical browser telemetry across `http://localhost:3000/dashboard/*`.

---

## 1. Executive Summary & Priority Matrix

Measured browser telemetry on the Next.js proxy (`/backend-api/*` → `/api/v1/*`) showed **0 HTTP 4xx/5xx errors** and confirmed that legacy full-table scans (`read/VehicleResource/all`, `read/BillResource/all`, `/streams/read/*`) have already been eliminated. However, several backend payload shapes, missing pagination limits, non-deterministic weak ETags, absent compression, and un-joined TQMS projections still cause severe latency and wasted bandwidth.

| ID | User Decision / Driver | Endpoint(s) Affected | Measured Baseline Problem | Backend Change Summary | Expected Impact |
|---|---|---|---|---|---|
| **BE-P0-1** | Decision **#8** | `GET /api/v1/vehicles/compliance/arrears` *(+ optional batch endpoint)* | `बीमा` view took **11,936.3 ms** across **53 calls** (`51,540 B`) because arrears rows lack document expiry/company fields | Embed synced `compliance` / document expiry metadata in `arrears` rows for document views | Eliminates **32 per-page TQMS calls**; `11.94 s` → **<500 ms (1 call)** |
| **BE-P0-2** | Decisions **#6.1, #6.2, #5.2** | `POST /api/v1/tqms/search` | `"GA"` returned **461 `cache_results` (301,298 B / 294.2 KB)** ignoring `page_size: 20`; 1-char search must stay supported; `"Ga Pra-02-001-JHA-2020"` returned `cache_results: 1, tqms_results: 0` in **3,974.9 ms** | Enforce `page_size` on `cache_results`; filter `is_in_tqms: false` cache rows to **only vehicles with a valid bill** (`has_valid_bill`, `valid_bill_resource_id`); always project `metadata` + `VehicleTypeId` | `301 KB` → **~10–15 KB**; removes ambiguity for unbilled cache rows; removes **`814 ms` `read_all/VehicleTypes`** lookup |
| **BE-P0-3** | Decision **#5.1** | **New:** `GET /api/v1/bills/by-vehicle` | Selecting a vehicle fires two parallel searches (`search/BillResource/vehicleNumber/.../50` + `id/.../50`), `446 ms` + `449 ms` returning **identical `2,593 B`** | Add unified `GET /api/v1/bills/by-vehicle` matching by `vehicleNumber` OR `vehicleId` with server-side deduplication | **-1 HTTP round trip (-448 ms, -2.59 KB)** per vehicle select |
| **BE-P0-4** | `debloat.md` §5 & §6 | All `/api/v1/*` JSON responses | **0% compression** (`encodedBodySize === decodedBodySize`; `transfer-encoding: chunked`, no `content-encoding`) | Enable HTTP `gzip` / `brotli` (`br`) compression for JSON payloads (`>= 1 KB`) | **75–85% byte reduction** on JSON responses |
| **BE-P1-1** | Decision **#7** & Drift | `GET /api/v1/bootstrap` & `BranchResource` | `bootstrap.branches` omits `address`, `phone`, `contactPerson`, `billingEntityIds`, `allowManualReceiptAmountOverride`; 4 duplicate `"Loadboard sthaniya"` branches (`10–13`) cause `x-branch-id` drift | Complete `bootstrap.branches` shape, optionally include `billingEntities`, deduplicate `"Loadboard sthaniya"` branches (`10–13`), reconcile `user.branchId` | Removes late Stage-3 `BranchResource/all` on billing & stops header drift |
| **BE-P1-2** | `debloat.md` §5 | `/bootstrap`, `/dashboard/overview`, `/members/counts`, `/members/list` | Weak ETags change on every identical response (**0% `304` hit rate**) | Generate deterministic weak/strong ETags from canonicalized response data | Enables true `304` hits on revalidation |
| **BE-P1-3** | Decisions **#2, #3, #5.3** | `read_all/VehicleTypes`, `sms/templates`, `access/branches`, `permissions/me`, `read/BillResource/{id}`, `tqms/vehicle_details`, `tqms/vehicle_documents`, `/read/*Resource/all` | Static/semi-static lookups lack `ETag`/`Cache-Control`; `/read/*Resource/all` uses `no-cache` without `max-age` | Add `ETag` + `Cache-Control: private, max-age=...` tailored per resource volatility | Eliminates `814 ms` uncached `VehicleTypes` & speeds intentional prefetches (`#3`, `#5.3`) |
| **BE-P1-4** | Decision **#4** | `VehicleResource` (`isBlacklisted/true/all`) | Client previously ran N+1 `VehicleId/{id}/20` verification | Guarantee single active `VehicleResource` per `VehicleId` per tenant so `isBlacklisted/true/all` is authoritative | Supports safe `O(1)` blacklist fetch (`-744 ms`) |
| **BE-P2-1–3** | `debloat.md` §4 & §6 | `/dashboard/overview`, `/bills/list`, `BillingRuleResource` | Overview sends 179 `vehicleBreakdown` rows (~8 KB); `bills/list` re-sends `filterOptions` on every search; `BillingRuleResource/all` is `56.1 KB` (142 rules) | Aggregate top-N `vehicleBreakdown`, make `filterOptions` opt-out (`?includeFilterOptions=false`), add active/FY-scoped billing rules filter | Reduces cold/filter payloads by **40–80%** |

---

## 2. P0 Backend Recommendations (Critical Fixes & New Contracts)

### BE-P0-1: Enrich `GET /api/v1/vehicles/compliance/arrears` With Document Compliance Metadata *(Decision #8)*

#### Problem & Evidence
- Measured in [debloat.md §3 Module 6B](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/debloat.md): switching `/dashboard/unpaid-list` to `बीमा` (`view=insurance`) triggered **53 wire requests totaling 11,936.3 ms (`51,540 B` wire)** because `GET /api/v1/vehicles/compliance/arrears?view=insurance|bluebook|checkPass|routePermit` currently returns rows without `compliance`, `documents`, or document-specific expiry/company/route metadata.
- As verified in [vehicles-projected.api.ts:357-443](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/api/vehicles-projected.api.ts#L357-L443) and [arrears-table-helpers.ts:226-241](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/compliance/utils/arrears-table-helpers.ts#L226-L241), the frontend **already checks `hasSufficientDocumentCompliance(row, view)`** and skips calling `tqms/vehicle_details` + `tqms/vehicle_documents` whenever sufficient fields are present on the projected row.

#### Recommended Backend Implementation
1. When `view` is `insurance`, `bluebook`, `checkPass`, or `routePermit` on `GET /api/v1/vehicles/compliance/arrears`, join/hydrate from your local TQMS cache table or background-synced document store **server-side** for the paginated 25 rows (or indexed compliance columns) before returning the JSON page.
2. Populate **both** or either of the structures already supported by `normalizeVehicleCompliancePayload`:
   - Preferred normalized `compliance` object on each item in `rows[]` (plus matching top-level `expiryDate` & `complianceStatus` / `documentStatus` so server-side sorting by `expiryDate` and filtering by `complianceStatus=valid|expired|unknown` work accurately across all 3,220 rows, not just the 25 rows on page 1!):

```json
{
  "key": "35634",
  "vehicleId": "35634",
  "vehicleNumber": "Ga Pra-02-001-JHA-2020",
  "vehicleType": "Bulker 12 wheeler",
  "ownerName": "rose company kathmandu pvt ltd",
  "operatorName": "Nabina",
  "phone": "9600000005",
  "branch": "Loadboard sthaniya",
  "expiryDate": "2083-08-18",
  "complianceStatus": "valid",
  "compliance": {
    "insurance": {
      "StartBs": "2082-08-18",
      "StartAd": "2025-12-03",
      "ExpiryBs": "2083-08-18",
      "ExpiryAd": "2026-12-04",
      "Company": "CHANGE insurance",
      "PolicyNumber": "1234",
      "PolicyType": "natural calamities",
      "DownloadUrl": null
    },
    "bluebook": {
      "StartBs": "2082-04-01",
      "StartAd": "2025-07-17",
      "ExpiryBs": "2083-03-31",
      "ExpiryAd": "2026-07-15",
      "DownloadUrl": "/uploads/..."
    },
    "checkPass": {
      "StartBs": "...",
      "StartAd": "...",
      "ExpiryBs": "...",
      "ExpiryAd": "...",
      "DownloadUrl": null
    },
    "routePermit": {
      "StartBs": "...",
      "StartAd": "...",
      "ExpiryBs": "...",
      "ExpiryAd": "...",
      "Route": "Narayangadh - Kathmandu",
      "DownloadUrl": null
    }
  }
}
```

3. **Minimum sufficiency rules expected by existing frontend helper `hasSufficientDocumentCompliance()`** ([arrears-table-helpers.ts:226-241](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/compliance/utils/arrears-table-helpers.ts#L226-L241)):
   - `insurance`: requires non-empty `ExpiryBs` (or `ExpiryAd`) **AND** `Company`.
   - `routePermit`: requires non-empty `ExpiryBs` (or `ExpiryAd`) **AND** `Route`.
   - `bluebook` / `checkPass`: requires non-empty `ExpiryBs` (or `ExpiryAd`) **AND** `StartBs` (or `StartAd`).
   - *Important edge case:* If a vehicle genuinely has no insurance/bluebook/checkPass/routePermit record in TQMS, return a structured indicator (e.g., `"complianceHydrated": true`, `"complianceStatus": "unknown"`) so the frontend does **not** re-query TQMS 2×25 times trying to fill legitimate blanks (see `frontend-recommendations.md` FE-B4).
4. **Optional Companion Endpoint (Fallback if live TQMS must be queried on demand):** If local DB sync is stale/unavailable for certain tenants, expose `POST /api/v1/tqms/vehicles/batch-compliance` accepting `{"vehicleNumbers": [...], "documentType": "insurance|bluebook|checkPass|routePermit"}` to aggregate up to 25 vehicles in 1 HTTP call using server-side concurrency + cache.

---

### BE-P0-2: Overhaul `POST /api/v1/tqms/search` *(Decisions #6.1, #6.2, #5.2 & `VehicleTypeId`)*

#### Problem & Evidence
1. **Unbounded `cache_results` on 1-char search (Decision #6.1):** Because single-character searching (`MIN_QUERY_LENGTH = 1`) is required by billing operators, searching `"GA"` sent `{"page":1,"page_size":20,"vehicle_number":"GA","status":"ACTIVE"}` and received **461 items in `cache_results` totaling `301,298 B` (294.2 KB)** uncompressed in `1,073.7 ms` — ignoring `page_size: 20`.
2. **Cache-Only Vehicles Without Valid Bills Shown / Ambiguous (Decision #6.2):** Searching `"Ga Pra-02-001-JHA-2020"` (`3,974.9 ms`) and `"Ga Pra-12-12-GHA-1225"` (`424.0 ms`) returned `tqms_results: []` and `cache_results: [1]`. Per product requirement **#6.2**:
   > A vehicle that is not found in live TQMS (`is_in_tqms: false`) MUST show as **"not found on TQMS"**, **AND** `cache_results` should ONLY return/surface a cache-only vehicle if there is at least one **valid `BillResource`** (with a valid `BillResource` ID) recorded for that vehicle.
3. **Missing `VehicleTypeId` & Guaranteed `metadata` (Decision #5.2):** Live `tqms/search` responses omitted `VehicleTypeId` on both `tqms_results` and `cache_results`, forcing the frontend to fetch all 179 types via `GET /api/v1/read_all/VehicleTypes` (`814.1 ms`, `9,400 B`). Meanwhile, `Ga Pra-02-001-JHA-2020`'s `cache_results[0]` omitted `metadata` while `Ga Pra-12-12-GHA-1225` included it.

#### Recommended Backend Changes to `POST /api/v1/tqms/search`
1. **Enforce `page_size` on `cache_results`:**
   - Never return 461 records for `page_size: 20`. Apply `LIMIT page_size` (and `OFFSET (page - 1) * page_size`) to `cache_results`, or return `cache_results` scoped strictly to:
     - cache records matching the returned `tqms_results` (by `VehicleId` / normalized `VehicleNumber`), **plus**
     - at most the remaining page slice of `is_in_tqms: false` cache records that pass the valid-bill filter below.
2. **Filter `cache_results` (`is_in_tqms: false`) by Valid `BillResource` Existence (Decision #6.2):**
   - When a cached `VehicleResource` does **not** match any result in `tqms_results` (`is_in_tqms: false`), query `BillResource` (join/exists by `vehicleNumber` / `NormalizedVehicleNumber` / `vehicle.tqmsVehicleId` scoped to active tenant) for a **valid bill** (status active/paid/not voided/not cancelled/not deleted — exact validity predicate to be verified in backend `BillResource` model).
   - If **no valid `BillResource` exists**: **omit** that unbilled cache-only record from `cache_results` so the UI cleanly treats the vehicle as "Not found on TQMS".
   - If **at least one valid `BillResource` exists**: include the record in `cache_results` with explicit bill-verification metadata:
     - `is_in_tqms: false`
     - `is_in_billing: true`
     - `has_valid_bill: true`
     - `valid_bill_resource_id: <string|number>` (latest valid `BillResource.id`)
     - `valid_bill_count: <integer>`
3. **Preserve Full `metadata` on Every `cache_results` Item (Decision #5.2):**
   - Always project `inner_content.metadata` (including `tags`, `smsPhone`, displacement/blacklist flags) — and merge any legacy `external_content.metadata` keys if present — into every item in `cache_results[]`. This guarantees the frontend never needs a separate `GET /read/VehicleResource/{cache_id}` (`265 ms`) just to display `स्वयम्` / `संघ` management tags.
4. **Include `VehicleTypeId` on Every Search Result Item:**
   - Populate `VehicleTypeId` on both `tqms_results[]` and `cache_results[]` so `useVehicleCategoryMapping` on the frontend resolves the billing category immediately without fetching `read_all/VehicleTypes` (`814 ms`).
5. **Optimize Exact/1-Char Lookup Latency (`3,974.9 ms` → `<500 ms`):**
   - Investigate why `Ga Pra-02-001-JHA-2020` took **3,974.9 ms**: ensure short upstream TQMS HTTP timeouts + circuit-breaker/cache fallback and indexed `NormalizedVehicleNumber` prefix/trigram lookup on local `VehicleResource` + `BillResource`.

#### Target Response Contract (`POST /api/v1/tqms/search`)
```json
{
  "Code": 200,
  "Message": "Success",
  "Data": {
    "Paging": { "Page": 1, "PageSize": 20, "TotalItems": 1, "TotalPages": 1 },
    "tqms_results": [
      {
        "VehicleId": 35867,
        "VehicleTypeId": 12,
        "VehicleType": "4 rikshaa fire",
        "VehicleNumber": "GA-12-GA-12",
        "NormalizedVehicleNumber": "GA-12-GA-12",
        "Owners": [...],
        "Registration": { "Status": "ACTIVE" },
        "source": "tqms",
        "is_in_tqms": true,
        "is_in_billing": true
      }
    ],
    "cache_results": [
      {
        "cache_id": 9396,
        "VehicleId": 35634,
        "VehicleTypeId": 18,
        "VehicleType": "Bulker 12 wheeler",
        "VehicleNumber": "Ga Pra-02-001-JHA-2020",
        "NormalizedVehicleNumber": "Ga Pra-02-001-JHA-2020",
        "sanghBranch": "Loadboard sthaniya",
        "Owners": [...],
        "Registration": { "Status": "ACTIVE" },
        "metadata": { "tags": ["swoyam"], "smsPhone": "9600000005" },
        "source": "cache",
        "is_in_billing": true,
        "is_in_tqms": false,
        "has_valid_bill": true,
        "valid_bill_resource_id": "330",
        "valid_bill_count": 2
      }
    ]
  }
}
```

---

### BE-P0-3: New Unified Route `GET /api/v1/bills/by-vehicle` *(Decision #5.1)*

#### Problem & Evidence
- Measured in [debloat.md §3 Module 2C](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/debloat.md): selecting `GA-12-GA-12` calls `fetchReceiptsByVehicle()` ([bill-resource.api.ts:713-768](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/receipts/api/bill-resource.api.ts#L713-L768)), firing **two simultaneous HTTP requests**:
  - `GET /api/v1/search/BillResource/vehicleNumber/GA-12-GA-12/50` (`446.2 ms`, `2,593 B`)
  - `GET /api/v1/search/BillResource/id/35867/50` (`448.9 ms`, **exact same `2,593 B`**, same 2 `BillResource` objects)

#### New Route Specification
- **Method & Path:** `GET /api/v1/bills/by-vehicle`
- **Query Parameters:**
  - `vehicleNumber` *(optional if `vehicleId` provided)*: primary plate string (e.g. `GA-12-GA-12`)
  - `vehicleId` *(optional if `vehicleNumber` provided)*: TQMS `VehicleId` (e.g. `35867`)
  - `altVehicleNumbers` *(optional comma-separated or repeated param)*: historical/alternate plates during reconciliation/number-change
  - `altVehicleIds` *(optional comma-separated or repeated param)*: alternate TQMS IDs
  - `limit` *(optional, default `50`, max `100`)*: max bills returned, sorted newest first (`paymentDate DESC, id DESC`)
- **Server Semantics:**
  1. Require at least one of `vehicleNumber` or `vehicleId` (`400 Bad Request` if all identifiers are empty).
  2. Scope strictly to the authenticated tenant (`x-tenant-id` / JWT tenant).
  3. Match `BillResource` rows where normalized `vehicle.vehicleNumber` matches `{vehicleNumber, ...altVehicleNumbers}` **OR** `vehicle.id` / `vehicle.tqmsVehicleId` matches `{vehicleId, ...altVehicleIds}`.
  4. **Deduplicate by `BillResource.id`** in SQL/query layer so each bill is serialized once.
  5. Return standard `BillResource[]` items (`id`, `resource_name`, `inner_content`, `external_content`, `sanghBranch`) compatible with `parseBillResource()`.
- **Target Response (`200 OK`):**
  ```json
  {
    "items": [ /* deduplicated BillResource objects */ ],
    "total": 2,
    "matchedBy": {
      "vehicleNumbers": ["GA-12-GA-12"],
      "vehicleIds": ["35867"]
    }
  }
  ```
- **Headers:** `Cache-Control: private, no-cache` + deterministic `ETag` (invalidated automatically when a bill is created, modified, cancelled, or rolled back for that vehicle).

---

### BE-P0-4: Enable Gzip / Brotli Compression Across All `/api/v1/*` Responses
- **Measured Evidence:** Every observed `200 OK` response arrived with `transfer-encoding: chunked` and **zero `content-encoding`** (`encodedBodySize === decodedBodySize` for all 134 wire requests, including `301,298 B` for `tqms/search`, `56,145 B` for `BillingRuleResource/all`, `13,984 B` for `dashboard/overview`, `11,848 B` for `vehicles/owners`, and `9,400 B` for `read_all/VehicleTypes`).
- **Action:** Enable HTTP gzip/brotli compression middleware in the backend API server (or reverse proxy in front of it) for JSON payloads `>= 1024 B`, ensuring `Vary: Accept-Encoding` is set properly and `Content-Encoding` is preserved (paired with proxy fix **FE-P1-3**). Note: disable compression buffering specifically for SSE/NDJSON streaming endpoints (`/streams/*`, `tqms/stream_sync`, `integrations/lodbod/v1/payments/vehicle-receipts`).

---

## 3. P1 Backend Recommendations (Bootstrap, ETags, Caching & Integrity)

### BE-P1-1: Complete `GET /api/v1/bootstrap` & Clean Duplicate Branches
1. **Enrich `bootstrap.branches[]`:**
   - Currently `bootstrap.branches` only returns `{ id, code, name, status }` (measured in live `/bootstrap` response). However, billing forms (`VehicleBilling.tsx:130-144` & `GeneralBillingWorkspace.tsx`) require `address`, `phone`, `contactPerson`, `billingEntityIds`, and **`allowManualReceiptAmountOverride`**.
   - **Recommendation:** Include those 5 fields on each object in `bootstrap.branches[]` so billing screens never have to re-fetch `GET /read/BranchResource/all` (`3,847 B`) in Stage 3 (`+3,344 ms` in `billing-new`).
2. **Optional: Include `billingEntities[]` in `bootstrap`:**
   - `TenantOrganizationSync` (`provider/tenant-organization-sync.tsx:18`) currently fires `GET /read/BillingEntityResource/all` (`3,969 B`, 10 entities) on every cold boot in Wave 1 just to derive `nameNepali`, `officeAddress`, `panNumber`, `registrationNumber`, `contactEmail`, `contactPhone`, and `website`. Adding `billingEntities` (active tenant entities) to `bootstrap` collapses Wave 1 to **1 single shell request (`bootstrap`)**.
3. **Keep `settingsResolved.notifications.sms.apiKey` Redacted!**
   - Live `/bootstrap` currently redacts `apiKey: "[REDACTED]"` and `apiSecret: ""` — **keep this security control**. Do not expose secrets in `/bootstrap`; only the dedicated Settings write screen should read/write full `SettingResource`.
4. **Deduplicate Branch Records & Fix `user.branchId`:**
   - Live `/bootstrap` returned **4 duplicate active branches** with identical `code: "LB-01"`, `name: "Loadboard sthaniya"` (`id: "10"`, `"11"`, `"12"`, `"13"`), AND `bootstrap.user.branchId` was `"1"` (which doesn't even exist in the 12 active branches `["2","3","4","6","7","8","9","10","11","12","13","14"]`!). That mismatch caused `x-branch-id` to omit in Waves 1–2, default to `"10"`, and drift to `"11"`. Clean up duplicate branch rows and assign users valid active `branchId` values.

### BE-P1-2: Fix Non-Deterministic Weak ETags (Currently 0% `304` Hit Rate)
Measured weak ETags that changed on every identical call despite unchanged DB state:
- `GET /api/v1/bootstrap`: rotated `W/"cc9e2e6ec8b391b6"` → `W/"c426199fde9e22bb"` → `W/"ede4c540d6232ceb"` → `W/"708a660c1c1dd992"`
- `GET /api/v1/dashboard/overview?fiscalYear=2083%2F84`: rotated `W/"0c0285a831b7061d"` → `W/"9807b1351bd61bcd"`
- `GET /api/v1/members/counts?fiscalYear=2083%2F84`: rotated `W/"7ffb9ef61152c4a9"` → `W/"96b98638682d8057"`
- `GET /api/v1/members/list?tab=all&fiscalYear=2083%2F84&page=1&pageSize=10`: rotated `W/"f6b123f67bc4c0dc"` → `W/"5a598bb05ed7b55c"`

**Action:** Compute ETags using deterministic JSON key ordering (or SQL version/max `updated_at` + row count + query params hash), excluding any per-request timestamps or unordered Go/Python map iteration variance. Ensure `If-None-Match` comparison runs before serializing heavy payloads and returns `304 Not Modified` with empty body.

### BE-P1-3: Add Cache Headers & ETags to Uncached Lookup Endpoints
| Endpoint | Current Headers | Recommended Headers | Rationale / User Decision |
|---|---|---|---|
| `GET /api/v1/read_all/VehicleTypes` | **None** (`814.1 ms`, `9.4 KB`) | Deterministic `ETag` + `Cache-Control: private, max-age=300` | Slowest static lookup (179 vehicle types); changes only on TQMS sync |
| `GET /api/v1/sms/templates` | **None** (`354.6 ms`, `1.7 KB`) | Deterministic `ETag` + `Cache-Control: private, max-age=120` | Decision **#2**: even when lazy-loaded on SMS click, subsequent opens hit 304/cache |
| `GET /api/v1/access/branches` & `permissions/me` | **None** (`122–687 ms`) | Deterministic `ETag` + `Cache-Control: private, no-cache` | Fallback safety if requested outside bootstrap |
| `GET /api/v1/search/VehicleResource/isBlacklisted/true/all` | **None** | Deterministic `ETag` + `Cache-Control: private, no-cache` | Allows fast `304` revalidation when blacklist hasn't changed |
| `GET /api/v1/read/BillResource/{id}` | **None** (`341–361 ms`) | Deterministic `ETag` + `Cache-Control: private, no-cache` | Supports Decision **#3** (intentional row-hover prefetch in receipts) |
| `GET /api/v1/tqms/vehicle_details/{plate}` & `tqms/vehicle_documents/{plate}` | **None** (`388–1,413 ms`) | `ETag` + `Cache-Control: private, max-age=60` | Supports Decision **#5.3** (intentional document fetch on billing-new) & accelerates repeated clicks across receipts/members/unpaid-list |
| `GET /api/v1/read/{Setting,Branch,BillingEntity,User,VehicleCategory,BillingRule}Resource/all` | `private, no-cache` | `Cache-Control: private, max-age=60, must-revalidate` (keep `ETag`) | Avoids `315–1,278 ms` `304` validation RTTs on browser reloads within 60s |

### BE-P1-4: Enforce Single-Record Integrity for Blacklist (`VehicleResource`) *(Decision #4)*
- User confirmed no un-merged historical duplicate `VehicleResource` rows remain in production.
- **Recommendation:** Add/enforce a unique constraint or upsert invariant per `(tenant/sanghBranch, VehicleId)` on `VehicleResource` so `GET /api/v1/search/VehicleResource/isBlacklisted/true/all` is always authoritative and never returns stale blacklisted snapshots alongside a newer unblacklisted record.

---

## 4. P2 Backend Recommendations (Payload Trimming)

1. **BE-P2-1 — Trim `GET /api/v1/dashboard/overview` `vehicleBreakdown` (`179` items, ~8 KB):**
   - Return top 10–15 vehicle types by count/amount plus an aggregated `"अन्य" (Other)` bucket by default (~1 KB instead of ~8 KB), and support `?fullBreakdown=true` for full drilldown/export if needed.
2. **BE-P2-2 — Optional `filterOptions` on `GET /api/v1/bills/list`:**
   - Currently `filterOptions` is recomputed and re-sent on every search (`?search=3320`) and page change. Accept `?includeFilterOptions=false` (default `true` for backward compatibility) so search/pagination calls avoid rebuilding and shipping static dropdown lists.
3. **BE-P2-3 — Scoped Active Rules for `BillingRuleResource` (`56,145 B` / `142` rules):**
   - Support `/api/v1/search/BillingRuleResource/status/ACTIVE/all` or a projected `GET /api/v1/billing-rules/active?fiscalYear=...` endpoint so billing workspaces only download currently billable rules rather than all historical rules across all fiscal years.

---

## 5. Backend Acceptance & Verification Checklist

Before declaring backend work complete, verify against a real local/staging instance:
1. `GET /api/v1/vehicles/compliance/arrears?view=insurance&page=1&pageSize=25` includes populated `compliance` / document expiry fields + `complianceStatus`, and `20` TQMS fan-out calls are no longer needed per page.
2. `POST /api/v1/tqms/search` with `{"page":1,"page_size":20,"vehicle_number":"GA","status":"ACTIVE"}` returns **`<= 20` items** in `cache_results` (not 461), `content-encoding: gzip|br`, `VehicleTypeId` on every item, `metadata` on cache items, and omits any `is_in_tqms: false` cache items that lack a valid `BillResource`.
3. `POST /api/v1/tqms/search` for a cache-only vehicle WITH a valid bill returns `is_in_tqms: false`, `has_valid_bill: true`, `valid_bill_resource_id`, and `valid_bill_count >= 1`; for an unbilled cache-only vehicle returns `cache_results: [], tqms_results: []`.
4. `GET /api/v1/bills/by-vehicle?vehicleNumber=GA-12-GA-12&vehicleId=35867&limit=50` returns deduplicated bills in 1 request matching the union of `vehicleNumber` and `id` searches.
5. Repeating identical `GET` calls to `/api/v1/bootstrap`, `/api/v1/dashboard/overview`, `/api/v1/members/counts`, and `/api/v1/members/list` with `If-None-Match` returns **`304 Not Modified`** with matching ETags.
6. Confirm zero `VehicleResource` rows have duplicate `(sanghBranch, VehicleId)` entries.
