# Vehicle Reconciliation Architecture & Performance Specification (`reconcillation_backend.md`)

> [!IMPORTANT]
> **Source Code & Live Database Are the Ultimate Source of Truth:** Always inspect the live backend handlers, database schema, and TQMS sync workers on `billingtestapi.lodbod.com` before applying migrations or endpoint changes. All new behavior below is **strictly additive** so existing clients and Postman contracts continue to operate with **zero breaking changes**.

**Frontend Counterpart:** [reconcillation_frontend.md](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/reconcillation_frontend.md)  
**API Contract Reference:** [narayani_billing_v1_live_no_delete.postman_collection.json](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/narayani_billing_v1_live_no_delete.postman_collection.json)  
**Target Latency SLA (Post-TQMS Search → Interactive Workspace / Reconciliation UI):** `< 150 ms` p95 server time (`< 250–400 ms` total E2E) with **zero silent mutations during read lookups** and **100% atomic writes**.

---

## 1. Executive Diagnosis: Why Current Vehicle Reconciliation Is Slow & Fragile

Deep analysis of `billingtestapi.lodbod.com` endpoints alongside the Next.js frontend ([reconciliation-helpers.ts](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/reconciliation/utils/reconciliation-helpers.ts), [reconciliation-decision.ts](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/reconciliation/utils/reconciliation-decision.ts), [vehicle-resource.api.ts](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/api/vehicle-resource.api.ts), [BillingHeader.tsx](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/components/create-bill/BillingHeader.tsx), and [BillingWorkspace.tsx](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/billing/components/create-bill/BillingWorkspace.tsx)) uncovered **10 systemic architectural flaws**:

1. **No Server-Side Reconciliation Transaction (Client-Orchestrated Split-Brain Saga):**
   - Backend currently exposes only low-level CRUD primitives (`GET/POST/PUT /api/v1/read|create|update/VehicleResource/{id}`) and a separate `POST /api/v1/vehicles/history/record`.
   - Every confirmation fires **two unrelated HTTP writes** (`PUT /update/VehicleResource/{id}` followed by `POST /vehicles/history/record`). Any failure between them (403, 500, timeout, tab close) leaves `VehicleResource` mutated without a corresponding `VehicleHistoryResource` audit record.

2. **`VehicleResource` Role Collision (TQMS Sync Cache vs. Confirmed Billing Master):**
   - `VehicleResource` is simultaneously treated as a **live TQMS cache** (populated/updated by `GET /api/v1/tqms/sync`, `tqms/stream_sync`, and `POST /api/v1/tqms/search`) AND as the **pre-reconciliation confirmed billing record**.
   - When `tqms/sync` or search caching updates `VehicleResource` in place before an operator reviews the diff, real changes from the last paid receipt vanish. Because of this, the frontend had to reconstruct synthetic diffs from `BillResource` (`hasUnreconciledLatestBillMismatch`), losing multi-owner `Owners[]` structure, `OwnerId`, and addresses.

3. **Backend Cache Rollback / Stale `cache_results` Forcing Browser `sessionStorage` Auto-Healing:**
   - `POST /api/v1/tqms/search` can return stale `cache_results` or revert `Owners` / drop `external_content` keys (`reconciledFingerprint`, `reconciliationAudit`, `ownershipHistory`).
   - To survive this, the frontend saves 5-minute snapshots in browser `sessionStorage` and issues **hidden `PUT /update/VehicleResource/{id}` auto-heal writes inside a read lookup** (`reconcileVehicleLookup`). Another cashier, another browser, or a reload after 5 minutes loses that state and enters an infinite reconciliation prompt loop.

4. **Severe Post-Search Sequential Waterfall (`7–9` HTTP Calls Before Billing Is Ready):**
   - Selecting a single search item triggers:
     1. `POST /api/v1/tqms/search` (during typing)
     2. Duplicate `POST /api/v1/tqms/search` (on click)
     3. `GET /api/v1/bills/by-vehicle`
     4. `GET /api/v1/search/VehicleResource/VehicleId/...` → `VehicleNumber/...` → worst-case **`GET /api/v1/read/VehicleResource/all`** (full tenant table scan!)
     5. Conditional alternate `GET /api/v1/bills/by-vehicle`
     6. `GET /api/v1/read/VehicleResource/{id}` (live verification)
     7. Possible blocking `PUT /api/v1/update/VehicleResource/{id}` (rollback heal or first-bill sync)
     8. Duplicate `GET /api/v1/bills/by-vehicle` + `GET /api/v1/tqms/vehicle_details/{num}` + `GET /api/v1/tqms/vehicle_documents/{num}` upon mount
     9. On confirmation: another `GET /read/VehicleResource/{id}` + `PUT` + `POST /vehicles/history/record` + full React Query invalidation.

5. **Missing Optimistic Concurrency Control (Lost Updates Across 6 Concurrent Writers):**
   - Generic `PUT /api/v1/update/VehicleResource/{id}` has no `version` or `ETag` check. Reconciliation, physical identity linking, SMS phone updates, management/custom tags, displacement tagging, blacklist changes, and attachments all overwrite the entire JSON envelope last-write-wins.

6. **Duplicate `VehicleResource` Rows & Client-Synthesized `vehicleUid`:**
   - There is no DB uniqueness constraint on `(tenantId, VehicleId)` or canonical plate, forcing heuristic "latest row" tie-breakers on both `cache_results` and `search/VehicleResource`.
   - `vehicleUid` is synthesized client-side as `VUID-${tqmsVehicleId}`. If TQMS reassigns a `VehicleId` before `vehicleUid` is persisted on `VehicleResource`, a new `VUID-...` is minted and historical continuity in `VehicleHistoryResource` breaks.

7. **Unindexed, Unbounded JSON Blobs in `external_content` & Envelope Contract Drift:**
   - `reconciliationAudit`, `ownershipHistory`, `reconciledFingerprint`, `reconciledTqmsFingerprint`, and `verifiedDistinctFrom` are appended as unbounded JSON blobs inside `external_content`, making server-side querying, reporting, and retention impossible.
   - Postman documents flat payloads for `PUT /update/VehicleResource/{id}` while the frontend sends the full `{ id, resource_name, inner_content, external_content }` envelope.

8. **Client-Only Semantic Authorization (`CONFIRM_NUMBER_CHANGE`, `CHANGE_OWNER`):**
   - `VehicleResource:CONFIRM_NUMBER_CHANGE` and `MemberResource:CHANGE_OWNER` are checked only in React. Any operator holding `VehicleResource:UPDATE` (needed just for SMS phones or tags) can mutate plates, owners, or blacklist flags via API. Conversely, denying `VehicleResource:UPDATE` crashes lookup-time sync writes.

9. **`KEEP_BILLING` Re-Prompt Loop, Dead `CREATE_NEW_MEMBER`, & Unpersisted Identity Decisions:**
   - Choosing `KEEP_BILLING` records history but stores no deferred TQMS fingerprint on `VehicleResource`, so the exact same dialog re-appears on the very next search.
   - Clicking "Different Vehicle" in `SamePhysicalVehicleDialog` is only stored in React memory (lost on refresh), and blacklist-only client scanning misses non-blacklisted physical renames.

10. **External Channel Bypass (`Lodbod` Integration):**
    - `POST /api/integrations/lodbod/v1/vehicles/billing-details` and `POST /api/integrations/lodbod/v1/payments/vehicle-receipts` operate directly on the backend, bypassing all frontend reconciliation, ownership audit, and blacklist-alias checks.

---

## 2. Non-Breaking Design Principles & Backward Compatibility

| Guarantee | Mechanism |
|---|---|
| **Zero Breaking Route Changes** | Keep `/api/v1/tqms/search`, `/api/v1/read|create|update/VehicleResource/*`, `/api/v1/vehicles/history*`, `/api/v1/bills/by-vehicle`, and `/api/v1/bills/create` 100% intact for existing clients & Postman scripts. |
| **Zero Breaking Envelope Changes** | Legacy `VehicleResource` responses continue returning `{ id, resource_name, inner_content, external_content }`. All new fields (`vehicleUid`, `version`, `tqmsSnapshot`, `confirmedProfile`, `reconciliationState`) are **additive**. |
| **Capability Advertisement** | Add `"capabilities": { "vehicleReconciliationV2": true }` to `GET /api/v1/bootstrap` so the frontend seamlessly enables the fast V2 path when supported and falls back to legacy behavior if absent. |
| **Legacy `PUT` Payload Tolerance** | Continue accepting both wrapped (`{ inner_content, external_content }`) and flat inner payloads on `PUT /api/v1/update/VehicleResource/{id}` while incrementing `version` atomically on every write. |

---

## 3. Target Data Model & Zero-Downtime Migrations

### 3.1 Separating TQMS Live Staging from Confirmed Billing Master

Store two explicit, non-colliding states per vehicle on `VehicleResource` (either as dedicated JSONB/structured columns or cleanly namespaced fields mirrored into `inner_content`/`external_content` during transition):

```mermaid
flowchart LR
    TQMS["TQMS Upstream / tqms:sync / tqms:search"] -->|"Writes ONLY"| Staging["tqmsSnapshot + tqmsSyncedAt"]
    Staging -. "Read-only comparison (Server Diff Engine)" .-> Eval["POST /vehicles/reconcile/evaluate"]
    Master["confirmedProfile + version + vehicleUid"] -. "Read-only comparison" .-> Eval
    Eval -->|"User commits decision"| Commit["POST /vehicles/reconcile/commit (Atomic DB Tx)"]
    Commit -->|"UPDATE_TQMS / OwnerChange"| Master
    Commit -->|"KEEP_BILLING"| Defer["reconciliationState.deferredTqmsFingerprint"]
    Commit -->|"Always in same tx"| Audit["VehicleHistoryResource + AuditTrailResource"]
    FirstBill["POST /bills/create (First bill only)"] -->|"Atomically initializes"| Master
    Ops["PATCH /sms-phone, /tags, /displacement, /blacklist"] -->|"Isolated fields, never overwritten by TQMS sync"| Meta["operationalMetadata"]
```

#### Canonical Fields on `VehicleResource`

| Field / Column | Owner | Sync Mutable? | Purpose |
|---|---|---|---|
| `vehicleUid` (`string`, UUID or `VUID-<dbId>`) | Backend | **Immutable** | Permanent physical vehicle identity across TQMS `VehicleId` changes and plate renames. Indexed across `VehicleResource`, `BillResource`, and `VehicleHistoryResource`. |
| `version` (`int`, default `1`) | Backend | Auto-increment on write | Optimistic concurrency token (`If-Match` / `expectedVersion`). |
| `tqmsVehicleId` (`string`, indexed) | Sync / Reconcile | Staging + Link | Current mapped TQMS `VehicleId`. |
| `canonicalVehicleNumber` (`string`, indexed) | Sync / Reconcile | Staging + Reconcile | Canonicalized plate (ASCII digits, lowercase, alphanumeric only, leading zeros collapsed per numeric run, e.g., `ba5kha6441`). |
| `tqmsSnapshot` (`object`) | TQMS Sync / Search | **Yes (always safe)** | Latest raw TQMS data (`VehicleId`, `VehicleNumber`, `VehicleType`, `VehicleTypeId`, `Owners`, `SanghBranch`, `Registration`, synced timestamp). |
| `confirmedProfile` (`object`) | Reconcile / First Bill | **NO (Sync MUST NOT touch)** | Authoritative billing identity (`VehicleId`, `VehicleNumber`, `VehicleType`, `VehicleTypeId`, `Owners`, `SanghBranch`, `Registration`) used on bills and compared against `tqmsSnapshot`. |
| `reconciliationState` (`object`) | Reconcile Commit | **NO** | `{ lastReconciledTqmsFingerprint, deferredTqmsFingerprint, deferredAt, deferredBy, lastDecision, lastReconciledAt, lastOwnerChangeType }`. |
| `operationalMetadata` (`object`) | Orthogonal `PATCH` APIs | **NO (Preserved always)** | `{ smsPhone, managementTag, customTags, isDisplaced, displacedReason, displacedAt, displacedBy, isBlacklisted, blacklistedReason, attachments, insuranceAttachments }`. |

> [!CAUTION]
> **Critical Invariant:** Background `GET /api/v1/tqms/sync*` and `POST /api/v1/tqms/search` MUST **only** update `tqmsSnapshot` (and insert a `NEW` cache stub if no `VehicleResource` exists yet). For any vehicle that already has non-cancelled `BillResource` history or an explicit `confirmedProfile`, TQMS sync **must never overwrite `confirmedProfile` or `operationalMetadata`**.

### 3.2 Uniqueness Constraints, Deduplication & Indexes (Zero-Scan Lookups)

1. **Deduplication Migration (Idempotent Script):**
   - Group active `VehicleResource` rows per `(tenant_id, tqms_vehicle_id)` and `(tenant_id, canonical_vehicle_number)`.
   - When multiple rows represent the same vehicle:
     - Elect the canonical winner (row referenced by most `BillResource`s, then latest `updated_at`, then highest `id`).
     - Merge union of `operationalMetadata` (`tags`, `smsPhone`, `isDisplaced`, `isBlacklisted` OR-combined so blacklist is never lost, `attachments`).
     - Soft-merge losers (`status = 'MERGED'`, `merged_into_id = winner.id`) and re-point `BillResource.vehicle_uid` / `VehicleResource` references to the winner.
     - Insert a `VehicleHistoryResource` `MERGE` provenance record.
2. **Required Database Indexes (eliminates `read/VehicleResource/all`):**
   - Partial unique index on `VehicleResource (tenant_id, tqms_vehicle_id) WHERE status != 'MERGED' AND tqms_vehicle_id IS NOT NULL`.
   - Composite B-Tree index on `VehicleResource (tenant_id, canonical_vehicle_number)`.
   - Unique index on `VehicleResource (tenant_id, vehicle_uid)`.
   - Indexes on `BillResource (tenant_id, vehicle_uid, status, created_at DESC)`, `BillResource (tenant_id, canonical_vehicle_number)`, and `BillResource (tenant_id, tqms_vehicle_id)`.
   - Indexes on `VehicleHistoryResource (tenant_id, vehicle_uid, timestamp DESC)` plus alias lookup index `(tenant_id, previous_vehicle_id)` and `(tenant_id, new_vehicle_id)` and normalized plate columns.

### 3.3 Persisted Distinct-Vehicle Registry & Idempotency Store

- **`vehicle_distinct_links` table (or indexed resource):**
  - `(tenant_id, pair_hash UNIQUE, source_vehicle_uid, target_tqms_vehicle_id, target_canonical_plate, marked_by, reason, created_at)`
  - Replaces volatile browser-memory `verifiedDistinctKeys` and unindexed `external_content.verifiedDistinctFrom` arrays.
- **`idempotency_keys` table (24-hour TTL):**
  - `(tenant_id, endpoint, idempotency_key, request_hash, status_code, response_json, created_at)`
  - Ensures retried `reconcile/commit` or `identity/link` calls return the exact original `200 OK` result without creating duplicate `VehicleHistoryResource` or `AuditTrailResource` rows.

---

## 4. Detailed Backend API Specifications (`billingtestapi.lodbod.com`)

### 4.1 `POST /api/v1/vehicles/reconcile/evaluate` (Fast Single-Shot Read-Only Evaluator)

- **Purpose:** Replaces the entire 6–8-call client read waterfall (`duplicate tqms/search` + `bills/by-vehicle` + `search/VehicleResource` + `read/VehicleResource/all` + `read/VehicleResource/{id}` + `tqms/vehicle_details` + `readVehicleManagementTags`) with **one strictly read-only HTTP request**.
- **Auth:** Bearer JWT (`BillResource:CREATE` or `VehicleResource:READ` or `Admin`/`SuperAdmin`).
- **Fast-Path Optimization (`tqmsSnapshot` reuse):**
  - When the user clicks a result returned seconds earlier by `POST /api/v1/tqms/search`, the frontend sends `tqmsSnapshot` (and optional `tqmsSnapshotFetchedAt`).
  - If `tqmsSnapshot` is present and valid (optionally freshness-checked against local TQMS cache TTL ≤ 60s), the backend **skips calling the external TQMS upstream API completely** and executes parallel DB queries (`VehicleResource`, `BillResource` via `vehicleUid` + aliases, `VehicleDistinctLink`, blacklist check).
  - Server latency drops to **`< 80–120 ms` p95**.

#### Request Body
```json
{
  "vehicleNumber": "BA-05-KHA-6441",
  "tqmsVehicleId": "36059",
  "tqmsSnapshot": {
    "VehicleId": "36059",
    "VehicleNumber": "BA-05-KHA-6441",
    "VehicleType": "Bus 40 seater",
    "VehicleTypeId": "12",
    "SanghBranch": "Loadboard sthaniya",
    "Registration": { "Status": "ACTIVE" },
    "Owners": [
      {
        "OwnerId": 4403,
        "Name": "Ram Bahadur Thapa",
        "Phone": "9841234567",
        "Address": "Makwanpur",
        "Type": "OWNER",
        "SanghBranch": "Loadboard sthaniya"
      }
    ]
  },
  "tqmsSnapshotFetchedAt": "2026-12-17T08:55:00.000Z",
  "includeReceipts": true,
  "receiptsLimit": 50,
  "includeSimilarCandidates": true,
  "includeRouteDetails": true
}
```

#### Response Body (`200 OK`)
```json
{
  "success": true,
  "status": "RECONCILIATION_REQUIRED",
  "vehicleUid": "VUID-36059",
  "vehicleResourceId": "8421",
  "version": 4,
  "hasBillingHistory": true,
  "tqmsFingerprint": "sha256:9f84b2c1...",
  "confirmedFingerprint": "sha256:1a2b3c4d...",
  "isDeferredForCurrentTqms": false,
  "blacklist": {
    "isBlacklisted": false,
    "reason": null,
    "matchedVia": null
  },
  "permissions": {
    "canReconcile": true,
    "canConfirmNumberChange": true,
    "canChangeOwner": true,
    "missingPermissions": []
  },
  "requiresVehicleDecision": true,
  "requiresOwnerDecision": true,
  "diffs": [
    {
      "key": "vehicleType",
      "label": "सवारी प्रकार",
      "billingValue": "Bus 34 seater",
      "tqmsValue": "Bus 40 seater",
      "isChanged": true,
      "category": "vehicle"
    },
    {
      "key": "ownerName",
      "label": "धनीको नाम",
      "billingValue": "Aman Bahadur Gurung",
      "tqmsValue": "Ram Bahadur Thapa",
      "isChanged": true,
      "category": "owner"
    }
  ],
  "billingVehicle": {
    "id": "8421",
    "vehicleUid": "VUID-36059",
    "vehicleResourceId": "8421",
    "tqmsVehicleId": "36059",
    "vehicleNumber": "BA-05-KHA-6441",
    "vehicleType": "Bus 34 seater",
    "tqmsVehicleTypeId": "10",
    "ownerName": "Aman Bahadur Gurung",
    "operatorName": null,
    "phone": "9855011111",
    "smsPhone": "9841222333",
    "ownerAddress": "Hetauda",
    "branch": "Loadboard sthaniya",
    "managementTags": ["sangh"],
    "customTags": ["vip"],
    "isDisplaced": false,
    "isBlacklisted": false,
    "resourceContent": { "..." : "..." }
  },
  "tqmsVehicle": {
    "tqmsVehicleId": "36059",
    "vehicleNumber": "BA-05-KHA-6441",
    "vehicleType": "Bus 40 seater",
    "tqmsVehicleTypeId": "12",
    "ownerName": "Ram Bahadur Thapa",
    "phone": "9841234567",
    "ownerAddress": "Makwanpur",
    "branch": "Loadboard sthaniya",
    "resourceContent": { "..." : "..." }
  },
  "similarCandidates": [],
  "receipts": [
    {
      "id": "19520",
      "billNumber": "MAIN.640",
      "vehicleNumber": "BA-05-KHA-6441",
      "fiscalYear": "2083/84",
      "billingDate": "2026-09-10",
      "periodEnd": "2026-10-10",
      "total": 2000,
      "status": "PAID"
    }
  ],
  "routePermit": {
    "route": "Hetauda - Kathmandu",
    "expiryBs": "2084-03-15",
    "cached": true
  }
}
```

#### Status Evaluation State Machine (`status`)
1. `BLACKLISTED` — Direct or `vehicleUid`/alias blacklist match (always blocks billing).
2. `IDENTITY_LINK_REQUIRED` — Not deterministically matched to an existing `VehicleResource`, OR unreviewed `similarCandidates` exist (plate trailing 4 digits / Levenshtein ≤ 2 + owner signal, not in `vehicle_distinct_links`).
3. `NEW_VEHICLE` — Zero non-cancelled `BillResource`s (`hasBillingHistory === false`). **Never requires reconciliation**; no lookup-time `PUT` write occurs; `confirmedProfile` is created/synced atomically when `POST /api/v1/bills/create` runs.
4. `MATCHED` — `hasBillingHistory === true` and zero diffs after canonical normalization (ignoring `SanghBranch`), OR `reconciliationState.deferredTqmsFingerprint === tqmsFingerprint` (user previously confirmed `KEEP_BILLING` for this exact TQMS state).
5. `RECONCILIATION_REQUIRED` — `hasBillingHistory === true`, diffs exist, and not yet reconciled/deferred against current `tqmsFingerprint`.

---

### 4.2 `POST /api/v1/vehicles/reconcile/commit` (Single Atomic Transaction)

- **Purpose:** Atomically persists the reconciliation choice, updates `VehicleResource` + `MemberResource` (if applicable), inserts `VehicleHistoryResource` + `AuditTrailResource`, updates/invalidates search cache, and enforces RBAC & optimistic concurrency—all in **one DB transaction**.
- **Headers:** `Authorization: Bearer <jwt>`, `Idempotency-Key: <uuid>` (required or auto-derived).

#### Request Body
```json
{
  "vehicleResourceId": "8421",
  "expectedVersion": 4,
  "tqmsFingerprint": "sha256:9f84b2c1...",
  "decision": "UPDATE_TQMS",
  "ownerChangeType": "OWNERSHIP_TRANSFER",
  "reason": "गाडी बिक्री भई नयाँ धनीको नाममा पास भएको",
  "tqmsSnapshot": { "..." : "..." }
}
```
- `decision`: `'KEEP_BILLING' | 'UPDATE_TQMS'` (do **not** expose `CREATE_NEW_MEMBER` for existing vehicles; if ever supported later, it must explicitly allocate a *new* `VehicleResource`/`MemberResource` + `vehicleUid`, never mutate in place).
- `ownerChangeType`: `null | 'NAME_CORRECTION' | 'OWNERSHIP_TRANSFER'`.

#### Validation, RBAC & Transaction Steps
1. **Idempotency Check:** If `(tenantId, 'reconcile/commit', Idempotency-Key)` already completed with same payload hash, return stored `200 OK` immediately.
2. **Authorization Check (Server-Enforced):**
   - If `vehicleNumber` changed (`UPDATE_TQMS`): require `VehicleResource:CONFIRM_NUMBER_CHANGE` (else `403 FORBIDDEN`).
   - If `ownerChangeType === 'OWNERSHIP_TRANSFER'`: require `MemberResource:CHANGE_OWNER` or `VehicleResource:UPDATE` / `RECONCILE` (according to tenant catalog policy; recommended strict check on `MemberResource:CHANGE_OWNER` once seeded, see §6).
   - If `decision === 'UPDATE_TQMS'` and only reason length < 3 chars: return `422 UNPROCESSABLE_ENTITY`.
3. **Optimistic Lock (`expectedVersion`):**
   - `UPDATE vehicle_resources SET ..., version = version + 1 WHERE id = :id AND tenant_id = :tenantId AND version = :expectedVersion RETURNING *`
   - If `0` rows updated: return **`409 CONFLICT`** containing `{ code: 'VERSION_CONFLICT', currentVersion, latestEvaluation }` so the frontend refreshes diffs cleanly instead of clobbering concurrent tag/SMS/reconciliation changes!
4. **Atomic State Updates:**
   - **If `decision === 'KEEP_BILLING'` and `!ownerChangeType`:**
     - Do **not** alter `confirmedProfile`.
     - Set `reconciliationState.deferredTqmsFingerprint = tqmsFingerprint`, `deferredAt = NOW()`, `deferredBy = user.id`, `lastDecision = 'KEEP_BILLING'`.
     - Clear `deferredTqmsFingerprint` automatically if `tqmsSnapshot` changes later to a new fingerprint!
   - **If `decision === 'KEEP_BILLING'` and `ownerChangeType !== null`:**
     - Update ONLY `confirmedProfile.Owners` from `tqmsSnapshot.Owners` (leaving vehicle fields untouched); update `reconciledTqmsFingerprint` only for owner diff state (or recompute remaining diffs cleanly).
   - **If `decision === 'UPDATE_TQMS'`:**
     - Merge non-branch vehicle fields (`VehicleNumber`, `NormalizedVehicleNumber`, `VehicleId`, `VehicleType`, `VehicleTypeId`, `Registration`) into `confirmedProfile`.
     - Preserve `SanghBranch` isolation cleanly; update `Owners` ONLY if `ownerChangeType` is provided (syncing `SanghBranch` on owners safely).
     - Preserve `operationalMetadata` 100% intact (`tags`, `smsPhone`, `isDisplaced`, `isBlacklisted`, `attachments`).
     - Set `reconciliationState.lastReconciledTqmsFingerprint = tqmsFingerprint`, `deferredTqmsFingerprint = null`, `lastDecision = 'UPDATE_TQMS'`.
5. **Write History & Audit Atomically (Same DB Transaction):**
   - Insert 1 immutable row into `VehicleHistoryResource` (`vehicleUid`, `previousDbId`, `newDbId`, `previousVehicleId`, `newVehicleId`, `previousVehicleNumber`, `newVehicleNumber`, `changeType: IDENTITY_CHANGE | VEHICLE_NUMBER_CHANGE | UPDATE`, `reason`, `changedBy`, `changedFields[]`, `snapshot`).
   - Insert 1 immutable row into `AuditTrailResource` (with `actorUserId`, `branchId`, `action: 'VEHICLE_RECONCILE'`, `decision`, `ownerChangeType`).
   - **Do NOT touch historical `BillResource` rows** — printed receipts must continue reflecting the owner/plate at the time of payment while linking via `vehicleUid`.
6. **Cache Coherence:** Update/invalidate server-side `tqms/search` Redis/DB cache for `tqmsVehicleId` and both old/new `canonicalVehicleNumber` inside/after commit.

#### Response (`200 OK`)
```json
{
  "success": true,
  "version": 5,
  "vehicleUid": "VUID-36059",
  "vehicleResourceId": "8421",
  "billingVehicle": { "..." : "..." },
  "historyRecordId": "912",
  "auditTrailId": "4410"
}
```

---

### 4.3 `POST /api/v1/vehicles/identity/link` & `/mark-distinct`

Replaces two-step [link-physical-vehicle.ts](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/features/vehicle/identity/utils/link-physical-vehicle.ts) and memory-only `verifiedDistinctKeys`:

1. **`POST /api/v1/vehicles/identity/link`**
   - Body: `{ existingVehicleResourceId, expectedVersion, tqmsVehicleId, vehicleNumber, reason, tqmsSnapshot }`
   - Atomically links the recreated/renamed TQMS vehicle to the existing `VehicleResource`, preserving `vehicleUid`, `isBlacklisted` (mandatory carry-over), `isDisplaced`, `tags`, `smsPhone`, and `attachments`, updates `tqmsVehicleId` + `canonicalVehicleNumber`, records `VehicleHistoryResource` (`IDENTITY_CHANGE` or `VEHICLE_NUMBER_CHANGE`), and returns `{ success, version, vehicleUid, vehicleResourceId, isBlacklisted }`.
   - Enforce `VehicleResource:CONFIRM_NUMBER_CHANGE` or `VehicleResource:LINK_IDENTITY`.
2. **`POST /api/v1/vehicles/identity/mark-distinct`**
   - Body: `{ sourceVehicleResourceId, tqmsVehicleId, vehicleNumber, reason? }`
   - Persists in `vehicle_distinct_links` so `evaluate` and `SamePhysicalVehicleDialog` never re-prompt any operator for this pair again.

---

### 4.4 Orthogonal Scoped `PATCH` Endpoints (Decoupled from Full-Document `PUT`)

Keep legacy `PUT /api/v1/update/VehicleResource/{id}` working, while adding lightweight atomic `PATCH` endpoints (each bumps `version` and operates only on its target column/key inside a row lock `SELECT ... FOR UPDATE`):

| Endpoint | Body | Permitted Roles / Fallback Permission | Never Clobbers |
|---|---|---|---|
| `PATCH /api/v1/vehicles/{id}/sms-phone` | `{ phone, expectedVersion? }` | `VehicleResource:UPDATE_SMS_PHONE` fallback `VehicleResource:UPDATE` | `confirmedProfile`, `tags`, `Owners`, `blacklist` |
| `PATCH /api/v1/vehicles/{id}/tags` | `{ managementTag: 'swoyam' \| 'sangh' \| null, customTags?: string[], expectedVersion? }` | `VehicleResource:UPDATE_TAGS` fallback `VehicleResource:UPDATE` | `confirmedProfile`, `smsPhone`, system tags (`blacklisted`, `displaced`) |
| `PATCH /api/v1/vehicles/{id}/displacement` | `{ isDisplaced, reason, expectedVersion? }` | Existing displacement permission fallback `VehicleResource:UPDATE` | Enforces required `reason` server-side when `isDisplaced === true` |
| `PATCH /api/v1/vehicles/{id}/blacklist` | `{ isBlacklisted, reason, expectedVersion? }` | Admin / Blacklist manager | `confirmedProfile`, `tags` |
| `PATCH /api/v1/vehicles/{id}/attachments` | `{ kind: 'attachments' \| 'insuranceAttachments', files, expectedVersion? }` | `VehicleResource:UPDATE` / `CREATE` | All other fields |

---

### 4.5 Hardening Existing Endpoints (Zero Breaking Changes)

| Existing Endpoint | Required Server Behavior Change | Why It Matters |
|---|---|---|
| `POST /api/v1/tqms/search` | Return `vehicleUid`, `version`, `operationalMetadata` (`managementTags`, `smsPhone`, `isBlacklisted`, `isDisplaced`), and `reconciliationHint: 'NEW' \| 'MATCHED' \| 'DIFF_DETECTED'` inside `cache_results[]`. **Do NOT mutate `confirmedProfile` or drop `external_content`.** | Enables instant dropdown badges & eliminates redundant round-trips while keeping exact existing shape intact. |
| `GET /api/v1/tqms/sync*` | Write **only** to `tqmsSnapshot` for existing `VehicleResource` rows. Never overwrite `confirmedProfile`, `Owners` (confirmed), `metadata`, `tags`, `isBlacklisted`, or `isDisplaced`. | Fixes the root cause of diffs silently disappearing before reconciliation. |
| `POST /api/v1/bills/create` | 1. Accept optional `expectedVehicleResourceVersion` / `vehicleUid`.<br>2. If `vehicle` is `NEW_VEHICLE` (no `VehicleResource` yet or first bill ever), atomically create/initialize `VehicleResource` (`confirmedProfile = tqmsSnapshot`, mint `vehicleUid`) **inside the bill transaction**.<br>3. Reject (`409 CONFLICT`) if vehicle is `BLACKLISTED` (checking both current `VehicleResource` and `vehicleUid`/history aliases!).<br>4. Reject (`428 PRECONDITION_REQUIRED` optional behind soft flag initially → strict later) if `RECONCILIATION_REQUIRED` has not been committed.<br>5. Stamp immutable `vehicleUid` on the created `BillResource`. | Eliminates hidden `PUT` sync during read lookup and removes client `restoreVehicleResourceIfMissing` race conditions! |
| `GET /api/v1/bills/by-vehicle` | Resolve receipts by `vehicleUid` OR `VehicleHistoryResource` alias chain (`previousVehicleId`/`newVehicleId`/`previousVehicleNumber`/`newVehicleNumber`) automatically inside SQL. | Eliminates multi-query `alternateVehicleNumbers` / `alternateVehicleIds` round-trips from frontend. |
| `POST /api/integrations/lodbod/v1/vehicles/billing-details`<br>`POST /api/integrations/lodbod/v1/payments/vehicle-receipts` | Run internal `ReconciliationEvaluator`: block blacklisted aliases; detect `vehicleNumber` / `Owners` drift against `confirmedProfile`; either hold payment for manual reconciliation or auto-record `LODBOD_SYNC` history event per tenant policy. | Prevents external API channel from bypassing blacklist/ownership/plate rules. |

---

## 5. Server-Side Diff Engine Rules (Must Match Business Invariants)

Move comparison rules out of client helper files into a shared deterministic backend domain service with unit tests covering every edge case below:

1. **Canonical Plate Normalization:**
   - Convert Nepali Devanagari numerals `०–९` → ASCII `0–9`.
   - Lowercase, trim, strip non-alphanumeric punctuation/spaces, collapse leading zeros per numeric run (`"BA-05-KHA-0641"` === `"ba 5 kha 641"`).
2. **Multi-Sangh Exclusion (`SanghBranch` Rule):**
   - `SanghBranch` / `sanghBranch` at vehicle root OR inside `Owners[]` entries MUST be excluded from triggering `RECONCILIATION_REQUIRED` diffs (vehicles registered in multiple Sanghs legitimately return different active branch strings depending on query filters).
3. **Multi-Owner Canonical Comparison (`Owners[]`):**
   - Distinguish owner role (`DHANI` / `OWNER` vs `SANCHALAK` / `OPERATOR`), normalize whitespace, Nepali/ASCII phone digits (strict 10-digit tail normalization), `OwnerId`, and address.
   - Ignore owner ordering jitter if all `(OwnerId, Type, normalized Name, normalized Phone)` tuples match identically; trigger `requiresOwnerDecision: true` whenever owner identities or names genuinely differ.
4. **First-Time vs. Returning Vehicle (`hasBillingHistory`):**
   - Count **only non-cancelled** `BillResource`s (`status !== 'CANCELLED'`) of billing type `MEMBERSHIP` linked to the `vehicleUid` / alias chain.
   - If count `=== 0`, return `status: 'NEW_VEHICLE'` — never prompt reconciliation.
5. **Blacklist & Displacement Policy:**
   - If a vehicle is blacklisted (either directly or on any linked historical identity via `vehicleUid`), `evaluate` MUST return `status: 'BLACKLISTED'`, regardless of TQMS status (`ACTIVE`).
   - `OWNERSHIP_TRANSFER` does **not** clear `isBlacklisted` automatically; explicit admin un-blacklist is required.

---

## 6. RBAC & Permission Additions (Non-Breaking)

Preserve all existing permission checks while closing the client-only security gap:

| Permission Key | Used By | Fallback If Tenant Policy Lacks New Key |
|---|---|---|
| `VehicleResource:CONFIRM_NUMBER_CHANGE` *(existing)* | `reconcile/commit` (when `vehicleNumber` changes), `identity/link` | **Strict** (already exists in catalog & frontend) |
| `MemberResource:CHANGE_OWNER` *(existing)* | `reconcile/commit` (`ownerChangeType = OWNERSHIP_TRANSFER`) | Fallback to `VehicleResource:UPDATE` during grace window, then strict |
| `VehicleResource:RECONCILE` *(new optional)* | `reconcile/commit` (non-plate updates) | Fallback to `VehicleResource:UPDATE` |
| `VehicleResource:UPDATE_SMS_PHONE` *(new optional)* | `PATCH /vehicles/{id}/sms-phone` | Fallback to `VehicleResource:UPDATE` |
| `VehicleResource:UPDATE_TAGS` *(new optional)* | `PATCH /vehicles/{id}/tags` | Fallback to `VehicleResource:UPDATE` |

---

## 7. Latency Engineering Checklist (`< 150 ms` Server Target)

1. **Avoid redundant upstream TQMS calls during `evaluate`:** Trust recent `tqmsSnapshot` (passed from `POST /tqms/search` UI selection) when validated against short server cache (e.g., 60s TTL), running DB reconciliation checks immediately in parallel (`Promise.all` / async goroutines/tasks).
2. **Eliminate `VehicleResource/all` and full-table candidate scans:** Implement candidate similarity lookup (`trailing4Digits`, normalized owner phone/ID) using indexed DB columns (`canonical_trailing4`, `owner_phones[]` GIN/join index, `blacklist_records` partial index) rather than loading all tenant rows into memory.
3. **Batch/Join History + Receipts Lookup:** Single indexed SQL query joining `BillResource` by `vehicle_uid` (returning latest 50 bills + exact active count) instead of multiple client searches.
4. **Warm Route-Permit / Compliance Projection:** If `tqms/vehicle_details` was fetched or cached within the last 5 minutes, include cached `routePermit` summary inside `evaluate` response (stale-while-revalidate asynchronously) so `BillingWorkspace` renders route info immediately without blocking checkout.

---

## 8. Safe Phased Rollout Plan

| Phase | Backend Changes | Compatibility Impact | Verification Gate |
|---|---|---|---|
| **Phase 1 (Safety & Zero Data Loss)** | Add `vehicleUid`, `version`, `tqmsSnapshot`, `confirmedProfile`, `reconciliationState`; backfill via idempotent migration + dedup script; update `tqms/sync*` so it NEVER overwrites `confirmedProfile` or `metadata`; add SQL indexes. | 100% transparent to all clients | Confirm returning vehicle keeps old `confirmedProfile` after `GET /tqms/sync`; confirm zero duplicate active `VehicleResource` rows per `(tenantId, VehicleId)`. |
| **Phase 2 (Fast V2 Reconciliation APIs)** | Ship `POST /vehicles/reconcile/evaluate`, `POST /vehicles/reconcile/commit`, `POST /vehicles/identity/link`, `POST /vehicles/identity/mark-distinct`, targeted `PATCH` routes, and `bootstrap.capabilities.vehicleReconciliationV2 = true`. | Old frontend keeps running Phase 0 flow; new frontend switches to 1-call V2 flow | Load test `evaluate` p95 `< 150 ms`; test `Idempotency-Key` replay, `409 Conflict` concurrent edit, `KEEP_BILLING` non-loop, and `CONFIRM_NUMBER_CHANGE` `403` enforcement. |
| **Phase 3 (Channel & Bill Hardening)** | Integrate `ReconciliationEvaluator` into `POST /bills/create` & `POST /integrations/lodbod/v1/*`; atomically create `VehicleResource` on first bill; stamp `vehicleUid` on `BillResource`. | Zero breaking change for UI; stops bypasses | Confirm first-time vehicle billed via `bills/create` gets 1 canonical `VehicleResource` + `vehicleUid` with 0 lookup-time `PUT` writes. |
| **Phase 4 (Cleanup)** | Deprecate client `PUT /update/VehicleResource/{id}` for tags/SMS/reconcile once telemetry shows 0 V1 reconciliation traffic. | Scheduled deprecation notice only | Metrics confirm 100% V2 traffic. |
