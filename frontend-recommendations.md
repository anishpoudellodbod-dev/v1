# Frontend Optimization & Integration Guide (`frontend-recommendations.md`)

This document describes the backend optimizations and new API contracts now implemented in `/api/v1/*` and provides exact instructions for the Next.js frontend to consume them for maximum latency, bandwidth, and round-trip reduction.

> [!IMPORTANT]
> **Contract Boundaries:**
> - **All `/api/integrations/lodbod/v1/*` routes were left 100% untouched.**
> - All existing `/api/v1/*` request and response shapes remain backward-compatible; new fields and endpoints can be adopted incrementally.
> - Compression (`gzip`/`br`/`deflate`) is already enabled on the Actix server via `Compress::default()` (while streaming SSE/NDJSON endpoints set `Content-Encoding: identity`), and CORS exposes `ETag`, `Cache-Control`, `Content-Encoding`, and `Vary`.

---

## 1. Summary of Backend Changes Available to Frontend

| Area | Endpoint / Behavior | What Changed on Backend | Frontend Action |
|---|---|---|---|
| **Proxy Compression** | All `/api/v1/*` JSON responses | `Compress::default()` compresses payloads when `Accept-Encoding` is sent; `Content-Encoding`, `Cache-Control`, `ETag`, `Vary` exposed in CORS | Forward `Accept-Encoding` & preserve `Content-Encoding` / `Content-Length` in `app/backend-api/[...path]/route.ts` |
| **Unpaid List / Compliance** | `GET /api/v1/vehicles/compliance/arrears` | Document views (`insurance`, `bluebook`, `checkPass`, `routePermit`) now embed `key`, normalized `compliance`, `complianceHydrated`, server-hydrated TQMS expiry/company/route metadata on missing rows, plus `sortBy` (`vehicleNumber \| expiryDate \| overdueDays`), `sortOrder` (`asc \| desc`), and `hydrateCompliance` | Remove stale `keepPreviousData` race (`!isPlaceholderData`), skip per-row `tqms/vehicle_details` + `tqms/vehicle_documents` whenever `row.complianceHydrated === true` or `hasSufficientDocumentCompliance` is true |
| **Batch Compliance Fallback** | `POST /api/v1/tqms/vehicles/batch-compliance` | **New** endpoint hydrating up to 50 vehicles concurrently in 1 HTTP request | Use instead of 2N per-row TQMS calls whenever manual/on-demand compliance refresh is needed |
| **TQMS Search Overhaul** | `POST /api/v1/tqms/search` | 1) Enforces `page_size` on `cache_results`<br>2) Omits `is_in_tqms: false` cache rows unless a valid `BillResource` exists (`has_valid_bill: true`, `valid_bill_resource_id`, `valid_bill_count`) when live TQMS succeeds<br>3) Always guarantees `metadata` (`{}` fallback, merged with `external_content.metadata`) on `cache_results`<br>4) Projects `VehicleTypeId` (plus optional `vehicleCategoryId` & `vehicleCategoryName`) on both `tqms_results` & `cache_results`<br>5) Enforces short `TQMS_SEARCH_TIMEOUT_SECS` (8s default) | Raise debounce (`250–300ms`), `staleTime: 60_000`, parse `metadata.tags` directly from `cache_results`, read `VehicleTypeId` directly, and display `has_valid_bill` / `valid_bill_resource_id` for cache-only matches |
| **Unified Vehicle Bills** | `GET /api/v1/bills/by-vehicle` | **New** endpoint matching by `vehicleNumber` OR `vehicleId` (plus `altVehicleNumbers`, `altVehicleIds`), deduplicated by `BillResource.id`, newest first | Replace dual parallel calls (`search/BillResource/vehicleNumber/...` + `search/BillResource/id/...`) in `fetchReceiptsByVehicle()` with this single call |
| **Bootstrap Enrichment** | `GET /api/v1/bootstrap` | 1) `branches[]` now includes `address`, `phone`, `contactPerson`, `billingEntityIds`, `allowManualReceiptAmountOverride`<br>2) Deduplicates duplicate branch rows `(code, name)` and reconciles `user.branchId` to canonical active branch<br>3) Adds top-level `billingEntities[]` | Seed React Query inside `BootstrapProvider`'s `queryFn` (not `useEffect`), populate `branches`, `billingEntities`, `permissions`, `access`, and `settingsResolved` upfront with `30m` `staleTime` |
| **Deterministic ETags** | `/bootstrap`, `/dashboard/overview`, `/members/counts`, `/members/list`, `/bills/list`, `/vehicles/compliance/arrears`, `/platform/overview` | ETags now hash only the specific domain resource versions (`resources_version_fingerprint`), excluding `AuditTrailResource` / `ActionLogsResource` writes | Revalidation requests now return fast `304 Not Modified` with matching weak ETags |
| **Static/Lookup Cache Headers** | `/read_all/VehicleTypes`, `/sms/templates`, `/access/branches`, `/permissions/me`, `/read/{Resource}/{id}`, `/search/{Resource}/...`, `/tqms/vehicle_*` | Added deterministic `ETag` + `Cache-Control`: `max-age=300` (`VehicleTypes`), `max-age=120` (`sms/templates`), `max-age=60` (`vehicle_details`, `vehicle_documents`), `max-age=60, must-revalidate` (master `/read/*Resource/all`), `private, no-cache` + ETag (`read/{id}`, `search/*`, `access/branches`, `permissions/me`) | Raise frontend React Query `staleTime` to match; avoid redundant fetches on mount |
| **Blacklist Integrity** | `GET /api/v1/search/VehicleResource/isBlacklisted/true/all` & `POST /api/v1/create/VehicleResource` | `isBlacklisted` search deduplicates by `(sanghBranch, VehicleId)` keeping latest record; `create/VehicleResource` upserts by `(sanghBranch, VehicleId)` | Delete N+1 `getCurrentBlacklistStates()` loop (`search/VehicleResource/VehicleId/{id}/20`) and use `TenantContext` branch directly |
| **Overview Trimming** | `GET /api/v1/dashboard/overview` | Defaults `vehicleBreakdown` to top 15 + `{"label": "अन्य", "count": N, "isOther": true}` and includes `vehicleBreakdownTotalTypes`; pass `?fullBreakdown=true` for all types | Render default chart/table directly; pass `?fullBreakdown=true` only in full export/drilldown modal |
| **Bills List Opt-Out** | `GET /api/v1/bills/list` | Supports `?includeFilterOptions=false` (default `true`) to omit `filterOptions` on search/page changes | Pass `includeFilterOptions: false` when pagination/search changes after initial mount |
| **Scoped Active Rules** | `GET /api/v1/billing-rules/active` | **New** endpoint returning active rules scoped by `?fiscalYear=...&resourceType=...&includeInactive=false` with `ETag` + `Cache-Control: private, max-age=60, must-revalidate` | Replace `GET /api/v1/read/BillingRuleResource/all` (`56 KB`, 142 rules) on billing workspaces with `/api/v1/billing-rules/active?fiscalYear=...` |

---

## 2. Proxy Fix (Enables Gzip / Brotli Immediately)

### Target: `app/backend-api/[...path]/route.ts`
Currently the Next.js proxy strips `accept-encoding` on outgoing requests and drops `content-encoding` / `content-length` on responses, turning Actix's `Compress::default()` off (301 KB JSON sent raw).

**Changes required:**
1. Add `'accept-encoding'` to `FORWARDED_REQUEST_HEADERS` for non-SSE routes (for streaming paths like `/streams/`, `/tqms/stream_sync`, `/tqms/sync`, force `accept-encoding: identity`).
2. In `responseHeaders()`, preserve `'content-encoding'`, `'content-length'`, `'etag'`, `'cache-control'`, `'last-modified'`, `'vary'`, and `'content-disposition'`.
   - *Important Node `fetch()` caveat:* If Node `undici` transparently decompresses a response body while forwarding, check whether `response.body` is raw or decoded; if `fetch` auto-decompresses, delete `content-encoding` and `content-length` before returning to the browser **or** re-compress / stream transparently via `compress: false` / Node `zlib` so there is never a `ERR_CONTENT_DECODING_FAILED` mismatch!
   - Test with Chrome DevTools Network tab: confirm `content-encoding: gzip` (or `br`) and `encodedBodySize < decodedBodySize` on `/backend-api/tqms/search` and `/backend-api/billing-rules/active`.

---

## 3. Global App Shell, Bootstrap & Master Resources

### 3.1 Fix Wave-2 Race in `contexts/bootstrap-context.tsx`
Move all `queryClient.setQueryData(...)` calls **inside `queryFn`** immediately after `fetchSessionBootstrap()` resolves (before returning data), instead of running them in `useEffect`:

```ts
queryFn: async () => {
  const boot = await fetchSessionBootstrap();

  // Seed immediately before resolving so Wave 2 hooks never fire duplicate fetches
  queryClient.setQueryData(permissionsKeys.me(), boot.permissions);
  queryClient.setQueryData(accessKeys.selectableBranches(), boot.access);
  queryClient.setQueryData(administrationKeys.branches(), boot.branches);
  if (boot.billingEntities) {
    queryClient.setQueryData(administrationKeys.billingEntities(), boot.billingEntities);
  }
  queryClient.setQueryData(settingsKeys.resolved(), boot.settingsResolved);
  queryClient.setQueryData(settingsKeys.fiscalYearSelector(), boot.fiscalYears);

  return boot;
}
```

### 3.2 Stop Duplicate Shell Fetches
- **`provider/tenant-organization-sync.tsx`:**
  - Gate `branchesQuery` and `billingEntitiesQuery` behind `enabled: isAuthenticated && !bootstrapLoading && !hasBootstrapData` (reading `bootstrap.branches` and `bootstrap.billingEntities` first).
- **`contexts/tenant-context.tsx`:**
  - Read canonical `bootstrap.user.branchId` (now reconciled against deduplicated active branches). Only call `/read/BranchResource/all` if `!bootstrapLoading` and `bootstrap.branches` is unexpectedly empty.
- **Bridge `bootstrap.settingsResolved` into Operational Settings Hooks:**
  - In `useFiscalYearManagement`, `useVatSettings`, `useLinkedFeeRules`, `useDisplacedTaggingSetting`, `useArrearsRuleSettings`, `useTqmsSanghBranchFilter`, and `useReceiptCancelWindow`: read from `settingsKeys.resolved()` (`bootstrap.settingsResolved`) when on operational dashboards (`/dashboard`, `/billing-new`, `/receipts`, `/members`, `/unpaid-list`, `/tqms-member-registry`) and only fetch `read/SettingResource/all` on Settings edit pages.
  - Set `staleTime: 30 * 60 * 1000` (30 min) on `useGroupedSettingsQuery`, `useBranches`, `useBillingEntities`, `useUsers`, `useVehicleTypes`, and `useTqmsVehicleTypes` (mutations already call `queryClient.invalidateQueries`).
- **`useTqmsMemberRegistry(enabled)`:**
  - Pass `enabled` into `useTqmsSanghBranchFilter({ enabled })` so `SettingResource/all` does not fire when the projected view is active.
- **`MembersPage.tsx`:**
  - Gate `useVehicleTypes({ enabled: shouldRunLegacy })` so `VehicleCategoryResource/all` is skipped when `/api/v1/members/list` succeeds.

### 3.3 Use Enriched `bootstrap.branches[]` & `bootstrap.billingEntities[]`
Each item in `bootstrap.branches[]` now contains:
```ts
interface BootstrapBranchDto {
  id: string;
  code: string;
  name: string;
  status: string;
  address: string;
  phone: string;
  contactPerson: string;
  billingEntityIds: string[];
  allowManualReceiptAmountOverride: boolean;
}
```
And `bootstrap.billingEntities[]` contains the active tenant `BillingEntityResource` items. `VehicleBilling.tsx` and `GeneralBillingWorkspace.tsx` can read these directly from bootstrap/cache without triggering `BranchResource/all` or `BillingEntityResource/all`.

---

## 4. Module-Specific Optimizations

### 4.1 `/dashboard/unpaid-list` (`VehicleCompliancePage` & `usePageTqmsCompliance`)
1. **Fix Stale-Row Race Immediately:**
   ```ts
   const isDocumentView = ['insurance', 'bluebook', 'checkPass', 'routePermit'].includes(viewType);
   const isCurrentViewData =
     !projectedQuery.isPlaceholderData && projectedQuery.data?.view === viewType;

   usePageTqmsCompliance({
     rows: isCurrentViewData ? pageRows : [],
     documentKey: viewType,
     enabled: isDocumentView && !isLoadingList && isCurrentViewData && !listRuleDisabled,
   });
   ```
2. **Consume Embedded `compliance` & `complianceHydrated` from `GET /api/v1/vehicles/compliance/arrears`:**
   - Every row in `arrears.rows[]` now includes:
     ```ts
     {
       key: string;
       id: number;
       vehicleId: string;
       vehicleNumber: string;
       expiryDate: string;
       complianceStatus: 'valid' | 'expired' | 'unknown';
       complianceHydrated: boolean;
       compliance: {
         insurance: { StartBs?, StartAd?, ExpiryBs?, ExpiryAd?, Company?, PolicyNumber?, PolicyType?, DownloadUrl? };
         bluebook: { StartBs?, StartAd?, ExpiryBs?, ExpiryAd?, DownloadUrl? };
         checkPass: { StartBs?, StartAd?, ExpiryBs?, ExpiryAd?, DownloadUrl? };
         routePermit: { StartBs?, StartAd?, ExpiryBs?, ExpiryAd?, Route?, DownloadUrl? };
       };
       overdueDays: number;
     }
     ```
   - Update `hasSufficientDocumentCompliance(row, view)` to return `true` whenever `row.complianceHydrated === true` (so legitimately blank vehicles do **not** trigger 2×25 fallback calls to `tqms/vehicle_details` + `tqms/vehicle_documents`).
   - Also pass `sortBy` (`vehicleNumber` | `expiryDate` | `overdueDays`) and `sortOrder` (`asc` | `desc`) directly as query params to `/api/v1/vehicles/compliance/arrears`.
3. **Optional Batch Fallback:**
   - If you ever have a set of unhydrated plates outside `/compliance/arrears`, call `POST /api/v1/tqms/vehicles/batch-compliance` with `{ vehicleNumbers, documentType }` instead of N×2 per-row requests.

### 4.2 `/dashboard/billing-new` (Search, Selection, Billing Rules & Blacklist)
1. **`POST /api/v1/tqms/search` Updates:**
   - Backend now caps `cache_results` to `page_size` (default `20`), omits unbilled `is_in_tqms: false` cache entries when live TQMS succeeds, and includes on returned `cache_results[]`:
     - `metadata` (guaranteed object with `tags`, `smsPhone`, etc.)
     - `VehicleTypeId` (and optional `vehicleCategoryId`, `vehicleCategoryName`) on both `tqms_results[]` and `cache_results[]`
     - `has_valid_bill: boolean`, `valid_bill_resource_id?: string`, `valid_bill_count: number`
   - **Frontend updates:**
     - Raise search debounce in `useTqmsVehicleSearch.ts` (`DEBOUNCE_MS = 250`, `staleTime = 60_000`; keep `MIN_QUERY_LENGTH = 1` if needed since backend `cache_results` is now bounded to `page_size`).
     - In `tqms-vehicle-search.schema.ts`, when `tqms_results` is empty, allow displaying `cache_results` items where `item.has_valid_bill === true` (or show `valid_bill_resource_id`), while still showing "not found on TQMS" when both arrays are empty.
     - In `BillingHeader.tsx`, read `metadata.tags` directly from the selected `cache_results` item and only fall back to `GET /api/v1/read/VehicleResource/{cache_id}` if `cacheRecord.metadata` is missing.
     - In `useVehicleCategoryMapping.ts`, read `VehicleTypeId` / `vehicleCategoryId` directly from the search result item — eliminating the 814 ms `read_all/VehicleTypes` call on vehicle select!
2. **Replace Dual Bill Query in `fetchReceiptsByVehicle()`:**
   - Replace parallel `GET /search/BillResource/vehicleNumber/.../50` + `GET /search/BillResource/id/.../50` with **1 single call**:
     ```ts
     GET /api/v1/bills/by-vehicle?vehicleNumber=${encodeURIComponent(vehicleNumber)}&vehicleId=${encodeURIComponent(vehicleId)}&limit=50
     ```
   - Pass optional comma-separated `altVehicleNumbers` & `altVehicleIds` when reconciled/historical plates are present.
   - Response shape: `{ items: BillResource[], total: number, matchedBy: { vehicleNumbers: string[], vehicleIds: string[] } }`.
3. **Replace Full `BillingRuleResource/all` (`56 KB`) With Scoped Active Rules:**
   - Use the new endpoint in billing workspaces:
     ```ts
     GET /api/v1/billing-rules/active?fiscalYear=${encodeURIComponent(activeFiscalYear)}
     ```
   - Returns `{ fiscalYear, total, items: DatabaseResource[] }` sorted by `displayOrder`, cached with `ETag` + `Cache-Control: private, max-age=60, must-revalidate`.
4. **Eliminate Blacklist N+1 Refetch:**
   - `GET /api/v1/search/VehicleResource/isBlacklisted/true/all` is now deduplicated server-side per `(sanghBranch, VehicleId)` and `POST /api/v1/create/VehicleResource` upserts by `(sanghBranch, VehicleId)`.
   - Remove `getCurrentBlacklistStates()` from `vehicle-blacklist.api.ts`, read branch from `useTenantContext()`, and raise `useVehicleBlacklist` `staleTime` to `5 * 60 * 1000`.
5. **General Billing Customer Autocomplete:**
   - Replace legacy `useReceipts()` SSE fallback in `GeneralBillingWorkspace.tsx` with debounced `GET /api/v1/bills/list?search=...&pageSize=10&includeFilterOptions=false`.

### 4.3 `/dashboard/receipts`
- Pass `includeFilterOptions: false` on `GET /api/v1/bills/list` whenever `page > 1` or `search`/filter parameters change after the initial load (the initial load gets `filterOptions` once).
- Remove eager `useQuery(smsKeys.templates())` on `ReceiptList` mount and keep the lazy `queryClient.fetchQuery(...)` when the user clicks Send SMS (`staleTime: 15 * 60 * 1000`).
- Debounce row-hover `read/BillResource/{id}` prefetch (e.g. `200ms` intent delay or trigger on Edit button hover); backend now supports `ETag` + `304 Not Modified` on `GET /api/v1/read/BillResource/{id}`.

### 4.4 `/dashboard` Overview & `/dashboard/tqms-member-registry`
- **`/dashboard`:** `GET /api/v1/dashboard/overview` now returns top 15 `vehicleBreakdown` categories + `"अन्य"` (`isOther: true`) plus `vehicleBreakdownTotalTypes` by default. If a full chart/export modal needs all vehicle types, pass `?fullBreakdown=true`.
- **`/dashboard/tqms-member-registry`:** Remove `usePrefetchVehicleDetail` / `onRowMouseEnter` on `TqmsMemberRegistryPage` since there is no row-click drawer/modal consumer.

---

## 5. Verification Targets After Frontend Adoption
1. **Cold `/dashboard` load:** 1 shell wave (`bootstrap` only; `0` wave-2 `access/branches` or `permissions/me`, `0` redundant `BranchResource/all`, `BillingEntityResource/all`, `SettingResource/all`).
2. **Repeated reloads:** `If-None-Match` returns `304 Not Modified` for `/bootstrap`, `/dashboard/overview`, `/members/counts`, `/members/list`, `/bills/list`, and master lookups hit browser `max-age` cache cleanly.
3. **`/dashboard/unpaid-list` (`बीमा` view):** `1` request (`GET /api/v1/vehicles/compliance/arrears?view=insurance&...`), `<500 ms`, `0` stale-row aborts, `0` per-row TQMS fan-out calls.
4. **`/dashboard/billing-new` search (`"GA"`) & vehicle select:** `cache_results <= 20` (`gzip` compressed ~3–10 KB), unbilled cache-only records excluded when live TQMS succeeds, `VehicleTypeId` & `metadata` inline, and receipt history fetched in 1 call via `GET /api/v1/bills/by-vehicle`.
