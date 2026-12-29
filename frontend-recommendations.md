# Frontend Recommendations & Adoption Guide (`frontend-recommendations.md`)

This document tells the frontend team (`/home/anish-poudel/Desktop/billing/billing-management-system-frontend`) which endpoints, query parameters, payload fields, and `FE-*` items from [`frontend-fix.md`](file:///home/anish-poudel/Desktop/billing/frontend-fix.md) to adopt alongside the implemented backend fixes (`BE-01`–`BE-10`, `BE-12`–`BE-29`).

---

## 1. Executive Summary

- **Implemented Backend Fixes:** `BE-01`–`BE-10`, `BE-12`–`BE-29`.
- **Skipped by Project Constraint:** **`BE-11`** (`POST /api/integrations/lodbod/v1/payments/vehicle-receipts` `periodEnd` resolution) was intentionally **not** modified because `/api/integrations/lodbod/*` (`lodbodintegrations`) is protected. Keep `FE-11` focused on preserving the backend-returned `receiptNumber` across counter bill creation, PDF attachment, and receipt parsing.
- **Preserved Performance Invariants:** All read-path indexes (`VehicleReadIndex`, `ReportIndex`, `CompactProjectedReceipt == 328B`, `CompactProjectedVehicle == 296B`), ETag `304 Not Modified` caching, and single-pass filters remain intact.

---

## 2. High-Impact Migrations & Endpoint Choices (What Frontend Should Pick)

### 2.1 Counter Billing: Prefer `POST /api/v1/bills/create` Over `POST /api/v1/create/BillResource`
- **Compatibility:** `POST /api/v1/create/BillResource` now runs both `BE-01` (`ensure_confirmed_vehicle_and_stamp_bill` — stamping `vehicleUid`, initializing `confirmedProfile`, and syncing plate/owner updates onto `VehicleResource` / `VehicleHistoryResource`) and `BE-10` (`evaluate_linked_fee_rules` returning `400 LINKED_FEE_REQUIRED` / `409 LINKED_FEE_ALREADY_PAID_IN_FISCAL_YEAR`).
- **Recommended Choice:** Migrate counter billing in `BillingWorkspace` to **`POST /api/v1/bills/create`** so a single round-trip handles:
  - Validation (blacklist, overlap, linked fee rules, sequential period checks, VAT calculation)
  - `vehicleUid` stamping + `confirmedProfile` initialization
  - Server-assigned `receiptNumber` (`{branchCode}.{seq}`)
  - Asynchronous receipt PDF generation (`PdfPubSubBroker`) and Lodbod webhook dispatch **without** a follow-up `PUT /update/BillResource/{id}` race condition.
- If `PUT /update/BillResource/{id}` is still used to attach PDF metadata, `BE-16` now preserves the stored server-assigned `receiptNumber` when omitted or blank.

### 2.2 Server-Side Report Exports: Switch to `/api/v1/reports/*/export`
All five backend report export endpoints now include English-digit **`अन्तिम अंक`** (`final_digits`), aligned footer totals, and corrected columns:
- `GET /api/v1/reports/income/export` — includes `अन्तिम अंक`, **`फोन नं.`** (`customerPhone`), paid-only `receipt_total`, and `branch_name` in `कैफियत` **only** when `feeHead` is `मासिक दुर्घटना शुल्क`.
- `GET /api/v1/reports/fee-head-wise/export` — includes `अन्तिम अंक`, `branch_name` in `कैफियत`, and zeroed `CANCELLED` rows.
- `GET /api/v1/reports/vehicle-category/export` — includes `अन्तिम अंक` and backend-hydrated **`RoutePermit`** expiry from `VehicleResource` (eliminating the 50-plate client-side `batch-compliance` workaround).
- `POST /api/v1/reports/mahasang/export` — includes `अन्तिम अंक`, Asia/Kathmandu (`+05:45`) `paidAt` dates, FIFO tie-breaking, branch-ID expansion, and `0`-month `GENERAL`/1-day spans.
- `GET /api/v1/reports/member-transactions/{vehicle_key}/export` — includes `अन्तिम अंक` and prefers current `VehicleResource.Owners` over stale receipt snapshots.

### 2.3 Server-Projected Lists, Arrears & Direct Fields
| Area | Pick This Endpoint / Param / Field | Replaces / Eliminates |
|---|---|---|
| **Arrears / Compliance (`FE-10`, `FE-29`)** | Remove `&& !isRuleDrivenView` so `paidExpired` and `monthlyPaid` hit `GET /api/v1/vehicles/compliance/arrears`. Pass `dateFrom`, `dateTo` (AD or BS), and `phoneFilter` (`with_phone` / `without_phone`). | Full client-side vehicle + bill downloads and post-pagination filtering. |
| **Vehicle Information (`FE-27`)** | Pass `membership=non_members` (or `members` / `all`) to `GET /api/v1/vehicles/list`. | 5 paginated client-side member-enrichment requests capped at 500 members. |
| **Receipts List (`FE-13`, `FE-14`, `FE-15`)** | Read `branchId` and `branchCode` directly from `GET /api/v1/bills/list` rows; rely on server sorting (`sortBy=paymentDate\|billingDate\|receiptNumber\|vehicleNumber\|memberNumber\|finalDigits\|validUntil\|totalAmount\|status`, empty-last on all directions) and tokenized AND search (matches `receiptId`, separator-stripped `receiptNumber`, `secondary_owners`). | Client-side page re-sorting and Excel-only `shouldRunProjectedSearchFallback` re-fetches. |
| **Income Report (`FE-24`)** | Pass `billType` and `search` to `GET /api/v1/reports/income`; read `customerPhone` and `billingType` directly from each `IncomeReportRow`. | Secondary `billsPhoneQuery` waterfall to `/api/v1/bills/list`. |
| **Members List (`FE-23`, `FE-24`)** | Consume `isBillingMember: boolean` directly on `MemberRowDto`; read canonical `registrationDate` (derived from `first_bill` first) and walked-history blacklist metadata (`blacklistedReason`, `blacklistedAt`, `blacklistedBy`). | Client-side member-vs-non-member cross-checks. |
| **Vehicle Tags (`FE-28`)** | Switch `updateVehicleTags` to `PATCH /api/v1/vehicles/{id}/tags` with `{ managementTag: tag ?? '', customTags }` (empty string clears the tag). | Full `PUT /update/VehicleResource/{id}` carrying stale `operationalMetadata`. |
| **Reconciliation (`FE-05`, `FE-07`)** | Read `vehicleCategoryId` and `vehicleCategoryName` directly from `reconcile/evaluate` and `reconcile/commit` DTOs; rely on `Cache-Control: private, no-cache` + ETag `304` on `GET /api/v1/read_all/VehicleTypes`. | Stale 300s browser-cached `VehicleTypes` list lookups. |
| **Global Header Search (`FE-20`)** | Remove `searchResourceFast(..., { field: 'id' })` and route receipt lookups through `GET /api/v1/bills/list?search=...` (now matches numeric `receipt_id` and separator-stripped `receiptNumber`). | Broken `inner_content` `id` search calls. |
| **Forgot Password (`FE-31`)** | Handle HTTP `501` (`code: "DELIVERY_NOT_CONFIGURED"`) by showing the admin-contact fallback instead of advancing to the OTP step. Add optional validated `phone` (`^9\d{9}$`) field to `UserForm`. | Stranding users on an unreachable OTP screen. |

---

## 3. Prioritized `FE-01`–`FE-33` Decision Matrix

### Must-Pick (Contract, Parity, Security & Data Correctness)
| Fix ID | Paired Backend | Why Frontend Must Pick It |
|---|---|---|
| `FE-01` | `BE-02` | Reject mismatched `VehicleId` in `MembershipHistory`, `reconciliation-history`, and `buildLinkedVehiclePlateIndex` (C6 reused-plate isolation). |
| `FE-02` | `BE-05` | Pass `activeSanghBranch` into `computeWorkspaceBillingSummary` and align `bootstrapBranchId` fallback. |
| `FE-03` | `BE-04` | Wait for `existingBills` load before opening `VehicleOwnerSelectDialog` and sort newest-first. |
| `FE-04` | `BE-06` | Require actual name or non-empty differing `ownerId` in `isOwnerIdentityReconciliationDiff`. |
| `FE-05` | `BE-07` | Consume `vehicleCategoryId`/`vehicleCategoryName` from reconciliation DTOs and keep `vehicle.vehicleType.trim()` fallback when ID absent. |
| `FE-06` | — | Synthesize billing dropdown matches from `cache_results` when searching an old renamed plate. |
| `FE-07` | `BE-08` | Align SSR prefetch key in `TqmsMemberRegistryPage` (`vehicleResourceKeys.projectedList`) and source legacy fallback branch from `TenantContext.sanghBranch`. |
| `FE-08` | `BE-09` | Rename Samanya note field to `टिप्पणी` and suppress `note` on printed general bills. |
| `FE-09` | — | Clear stale `selectedItemIds`, `suppressedLinkedItemIds`, `itemOverrides`, and `billingMonths` on fiscal year change. |
| `FE-10` | `BE-26` | Remove `&& !isRuleDrivenView` so `paidExpired` and `monthlyPaid` use server-projected arrears. |
| `FE-11` | `BE-16` *(note: `BE-11` skipped)* | Prefer server-assigned `explicitReceiptNumber` over `formatBranchReceiptNumber(BranchCode, id)` and include `receiptNumber` in PDF attach payload. |
| `FE-12` | `BE-09` | Format payment method as `भुक्तानी प्रकार ({translatedMethod})` on frontend PDF receipts. |
| `FE-14` | `BE-12` | Scope `findValidityPeriodOverlaps` per shared `feeHeadId`. |
| `FE-15` | `BE-13` | Map `VOID\|DELETED\|AMENDED\|ROLLED_BACK` to `CANCELLED`, fix Devanagari lookahead `(?=\S)`, stop re-sorting server pages client-side, paginate via `totalPages`. |
| `FE-18` | `BE-15` | Add `'READ'` to `DEFAULT_USER_ALLOW.BillResource`, use `!isAdminOrSuperAdminRole(role)`, allow tenant-wide reads by default, lock `ALL_BRANCHES` overrides to view-only (hide edit/cancel/delete/SMS). |
| `FE-19` | `BE-15` | Add `VehicleResource:RECONCILE` toggle in `UserPermissionConfigPanel` and gate `UPDATE_TQMS` option. |
| `FE-20` | `BE-13`, `BE-16` | Sync `use-url-query-state` with `useSearchParams()`, reset `debouncedSearch`, remove broken `searchResourceFast(..., { field: 'id' })`, gate admin search queries, hide `fallbackUserNav` while loading. |
| `FE-21` | `BE-17` | Reset default `fiscalYear` to `'all'` when selecting cross-FY dates and align `0`-month `GENERAL`/1-day spans. |
| `FE-22` | — | Default `शीर्षक अनुसार रिपोर्ट` sort by `hasDateFilter`, support global manual receipt sort, and send `filters.dateBasis` on `आम्दानी रिपोर्ट`. |
| `FE-23` | `BE-18` | Restore Admin branch/user filters, forward `branch` to `/api/v1/reports/filter-options`, and keep `INACTIVE` branches visible for historical reports. |
| `FE-24` | `BE-20` | Gate Aamdani `कैफियत` `branchName` strictly on `मासिक दुर्घटना शुल्क`, apply `tableSearch` in `createExportContext`, use paid-only totals, read `customerPhone` directly. |
| `FE-26` | `BE-22` | Prefer `vehicleResult` owner details in `MemberTransactionReportPage`, reload TQMS on refresh, fix `syncedUrlSearchRef = useRef('')` in `ReceiptList`, pass `?vehicle=` link from `ArrearsActionModals`. |
| `FE-27` | `BE-23`, `BE-25` | Remove `?? row.billIssuer` on blacklist actor, short-circuit BS years `>= 2050`, pass `membership: 'non_members'` to `/api/v1/vehicles/list`, accept `Owners ?? owners`. |
| `FE-28` | `BE-24` | Switch `updateVehicleTags` to `PATCH /api/v1/vehicles/{id}/tags`, send `""` to clear management tag, keep `isDisplaced` rows in `inactive`, keep displacement reason optional (C2). |
| `FE-29` | `BE-26` | Render live compliance docs + `vehicleDocuments`, flip `!isDocumentView` -> `isDocumentView`, hide `सबै मिति` and unlock date inputs on document views (C3). |
| `FE-30` | `BE-27` | Stop slicing pasted `>10`-digit phones (so `977...` visibly fails), validate SMS recipients, require active `billingEntityIds` on `BranchForm`, filter out `INACTIVE` entities. |
| `FE-31` | `BE-28` | Add optional `phone` field to `UserForm`, sync `initialEmail` in `ForgotPasswordDialog`, handle `501 DELIVERY_NOT_CONFIGURED`. |

### Simplified / Partially Eliminated by Backend Changes
- **`FE-10`** — Backend already evaluates `paidExpired`/`monthlyPaid` in `GET /api/v1/vehicles/compliance/arrears`; remove the client-side full-fetch fallback.
- **`FE-17`** — `GET /api/v1/bills/list` now emits only canonical active branches and resolved active user display names (`BE-14`); simplify frontend filter merging.
- **`FE-24`** — Remove secondary `billsPhoneQuery` waterfall once reading `customerPhone` from `IncomeReportRow` (`BE-20`).
- **`FE-25`** — Backend exports (`/api/v1/reports/*/export`) now handle `अन्तिम अंक`, `कैफियत`, and `RoutePermit` hydration (`BE-20`, `BE-21`).
- **`FE-27`** — Remove the 500-member client enrichment cap and use `GET /api/v1/vehicles/list?membership=non_members` (`BE-23`).

### Client-Only UI / UX Polish
- **`FE-13`** — Clear `0` on focus in remaining 3 amount inputs (`BillingRuleForm`, `VehicleTypeRuleMatrix`, `ReceiptRepairView`).
- **`FE-16` (C4)** — Remove duplicate misaligned `कुल रकम` summary footer bar in `receipt-export.ts` (keeping the aligned `जम्मा` row).
- **`FE-25` (remaining 5 client vehicle exports)** — Add English-digit `अन्तिम अंक` to `members`, `vehicle-blacklist`, `arrears`, `tqms-member-registry`, and `vehicle-information` exports; center Mahasangh header; align fee-head legend column numbers; read `data.vehicleDocuments`.
- **`FE-32`** — Fix admin refresh `staleTime: 15_000` skip bug and double GETs (`useBillingEntities`, `useBranches`, `useUsers`, `VehicleTypeList`), surface `loginLogsResult.error`, fix export disable check on `FeeHeadWiseReportPage`.
- **`FE-33`** — Fix the 8 regressed `complete` UI tasks (billing entity lookup fallback, `SearchableCombobox` focus refetch + `staleTime: 60_000` + CSS hidden tab mount, live duplicate-email UI check, `email` & `शाखा` columns on `MembersTable`, reset single row on General Billing delete, remove `रुट:` subline in `ReceiptTable`, `resolveFiscalYearIdentity` in `FeeHeadManager`, synchronous `isSubmittingRef` in `VehicleTypeForm`).

---

## 4. Operations Runbook: Updating Pre-Existing Live DB `PermissionResource` Rows (`BE-15`)

The backend code defaults in `crates/narayani-auth/src/policy.rs::default_branch_billing_policy` are updated, **but live PostgreSQL was intentionally untouched**. For any pre-existing `PermissionResource` role-policy rows stored in the live database (e.g., `id: 24` for `User` / `Operator` / `Cashier` role policies), run a reviewed update via the admin API (`PUT /api/v1/update/PermissionResource/{id}`) or maintenance SQL so stored policies match C1:

```json
{
  "branchScope": "OWN_BRANCH",
  "allow": {
    "BillResource": ["CREATE", "READ", "PRINT", "REPRINT"],
    "ReportResource": ["READ", "EXPORT"]
  },
  "deny": {
    "BillResource": ["UPDATE", "CORRECT", "REPAIR_INVOICE", "VOID", "CANCEL", "DELETE"]
  }
}
```

Checklist for Ops:
1. Confirm `"READ"` is **removed** from `deny.BillResource` and **added** to `allow.BillResource`.
2. Confirm `allow.ReportResource` contains `["READ", "EXPORT"]`.
3. Keep `"branchScope": "OWN_BRANCH"` on the role policy so bill `CREATE`, mutations, and reports stay branch-scoped while tenant-scoped bill-read routes serve all branches in the tenant unless a per-user `USER_OVERRIDE` explicitly restricts `branchScope` to `OWN_BRANCH` or `SPECIFIC_BRANCHES`.
4. Note that any non-admin `USER_OVERRIDE` with `"branchScope": "ALL_BRANCHES"` automatically has `BillResource` write actions (`UPDATE`, `CORRECT`, `REPAIR_INVOICE`, `VOID`, `CANCEL`, `DELETE`) and `SettingResource:MANAGE_SMS` stripped at policy-resolution time (`BE-15`).
5. Never alter `/api/integrations/lodbod/*` service authentication or webhooks.
