# Backend Per-User Permission & Receipt Scoping Recommendations (`backend.md`)

> [!IMPORTANT]
> **Source Code Is the Ultimate Source of Truth:** Always inspect the live backend source code, database schema, and middleware before implementing any recommendation below. If there is any conflict between this specification, `narayani_billing_v1_live_no_delete.postman_collection.json`, and the live backend handlers, reconcile contracts explicitly across both teams.

**Frontend Counterpart:** [frontend.md](file:///c:/Users/Asus/Desktop/Dipin%20Mainali/Billing-Frontend/frontend/frontend.md)  
**API Contract Reference:** `narayani_billing_v1_live_no_delete.postman_collection.json` (`/api/v1/*`)  
**Scope:** Transitioning authorization from shared role-only policies (`tenantId + role`) to **Role Baseline + Per-User Permission Overrides**, enforcing default-deny receipt visibility and branch isolation for branch users, returning effective per-user permissions in `GET /api/v1/bootstrap`, and enforcing authorization server-side on `GET /api/v1/bills/list`.

---

## 1. Live System Diagnosis (Verified on `http://localhost:3000` & Postman Contract)

Live DevTools inspection of `/api/v1/*` revealed why a branch `User` currently sees **all receipts across all branches** under `रसीदहरू` (`/dashboard/receipts`), and why Admin cannot grant receipt access to a single user without affecting every other `User`:

1. **Permissions v1.0 Is Strictly Role-Scoped (`tenantId + role`), Not Per-User (`userId`):**
   - `GET /api/v1/bootstrap` returns `permissions` from the shared role policy (`PermissionResource`), identical to `GET /api/v1/permissions/me`.
   - When an Admin opens `/dashboard/users` and edits any branch user (`role: "User"`), the frontend fetches and mutates `GET/PUT /api/v1/permissions/{tenantId}/User` (`PermissionResource id: 24` in `loadboard-sthaniya`).
   - There is **no** v1.0 per-user override mechanism (`userId`) merged into `/api/v1/permissions/me` or `/api/v1/bootstrap`.

2. **Live `User` Role Policy (`id: 24`) Grants Org-Wide Full Receipt Access to Every `User`:**
   Live `GET /api/v1/permissions?tenant_id=loadboard-sthaniya` returned `PermissionResource` `id: 24` (`role: "User"`, `status: "ACTIVE"`) with:
   - `"branchIds": []` (interpreted as **all branches / पूरै संस्था**)
   - `"allow": { "BillResource": ["READ", "UPDATE", "CORRECT", "REPAIR_INVOICE", "VOID", "CANCEL", "CREATE", "DELETE"], "BranchResource": ["READ"], ... }`
   - `"deny": {}`

3. **`branchIds: []` Is Ambiguous (Used Both for "Unset" and "All Branches"):**
   - A branch user has `bootstrap.user.branchId` (e.g. `"3"` for चितवन, `"4"` for Pathlaiya), while JWT claims omit `branchId` / `branchIds` (`sub`, `role`, `tenant_id`, `sanghBranch` only).
   - Because role policies with `branchIds: []` are treated as org-wide wildcard access, whenever a non-admin role has `BillResource:READ` and `branchIds: []`, they see receipts across **every branch**.

4. **Disconnected Legacy `/api/v1/access/*` & Missing `Operator` Role Policy:**
   - Legacy per-user records exist (`GET /api/v1/access/user/2` returned `200 OK` with `userId: 2, userRole: "User", userPermissions: {}, Allowed: []`, and `GET /api/v1/access/user/2/branches` returned Sangh-level `sthaniyaBranches: ["Loadboard sthaniya"]`), **but** `/api/v1/bootstrap` does not use them, and `GET /api/v1/access/me` returns `401 NO_ACTIVE_PERMISSION_RESOURCE` even for the signed-in Admin (`userId: 3`).
   - Meanwhile, 4 users in `UserResource` have `role: "Operator"`, yet `GET /api/v1/permissions/loadboard-sthaniya/Operator` returns `404 Not Found`.

---

## 2. Executive Summary & Priority Matrix

| ID | Priority | Endpoint(s) Affected | Current Behavior | Required Backend Change |
|---|---|---|---|---|
| **BE-PERM-P0-1** | P0 | Data model + Resolver | Only `tenantId + role` policies exist in v1.0 permissions | Add **Per-User Permission Override** storage (`tenantId + userId`) + deterministic effective resolver (`Role Baseline + User Override`) |
| **BE-PERM-P0-2** | P0 | `GET /api/v1/permissions/users/{userId}`<br>`PUT /api/v1/permissions/users/{userId}`<br>`DELETE /api/v1/permissions/users/{userId}` | No v1.0 API to read/save/reset per-user permissions | Implement CRUD endpoints for per-user overrides + return `{ rolePolicy, userOverride, effectivePolicy }` |
| **BE-PERM-P0-3** | P0 | `GET /api/v1/bootstrap`<br>`GET /api/v1/permissions/me`<br>`POST /api/v1/permissions/check` | Returns shared role policy only; `ETag` does not vary by user override | Return **resolved effective permissions** for the authenticated `userId` (`allow`, `deny`, resolved `branchIds`, `branchScope`, `scopeType: "EFFECTIVE"`) |
| **BE-PERM-P0-4** | P0 | `GET /api/v1/bills/list`<br>`GET /api/v1/bills/by-vehicle`<br>`PUT /api/v1/bills/repair/{id}`<br>`PUT /api/v1/bills/modify/{id}`<br>`POST /api/v1/bills/delete/{id}` | Client-side branch filtering only; omitting `?branch=` leaks all branches | Enforce `BillResource:READ` & effective `branchIds` server-side on `bills/list`; keep `bills/by-vehicle` working for `BillResource:CREATE`; enforce per-user action + creator ownership checks on mutations |
| **BE-PERM-P0-5** | P0 | `POST /api/v1/permissions/seed-defaults` + Live DB migration | Default `User` policy (`id: 24`) grants `BillResource:READ` + `branchIds: []`; `Operator` missing (`404`) | Default `User` & `Operator` policies to **deny/omit `BillResource:READ`** and default `branchScope: "OWN_BRANCH"`; migrate live `id: 24` safely |
| **BE-PERM-P1-1** | P1 | `POST /api/v1/auth/login` (JWT) + `/api/v1/access/*` | JWT lacks `branchId`; `/access/me` returns `401` | Include `branchId` in JWT claims; align/deprecate legacy `/access/me` & `/access/user/{userId}` |
| **BE-PERM-P1-2** | P1 | `GET /api/v1/permissions/catalog` | Fixed catalog actions | Ensure catalog cleanly advertises all assignable per-user actions and supported `branchScope` values |

---

## 3. Target Authorization Architecture (Role Baseline + Per-User Overrides)

```mermaid
flowchart TD
    Req["Authenticated Request (JWT + tenant_id + user_id + role + user.branchId)"] --> Super{Is SuperAdmin?}
    Super -- Yes --> AllowAll["allow: {'*': ['*']}, branchScope: ALL_BRANCHES, branchIds: ['*']"]
    Super -- No --> LoadRole["Load Role Baseline Policy: (tenantId, user.role)"]
    LoadRole --> LoadUser["Load Optional Per-User Override: (tenantId, user.id)"]
    LoadUser --> MergeMaps["Compute Effective allow & deny Maps<br/>(User allow/deny overrides Role baseline;<br/>explicit deny wins over allow)"]
    MergeMaps --> ResolveBranch{"Resolve branchScope & branchIds"}
    ResolveBranch -- "Admin role & no restriction" --> AdminScope["branchScope: ALL_BRANCHES, branchIds: ['*'] or []"]
    ResolveBranch -- "User override branchScope == ALL_BRANCHES" --> OrgScope["branchScope: ALL_BRANCHES, branchIds: ['*']"]
    ResolveBranch -- "User override branchScope == SPECIFIC_BRANCHES" --> SpecScope["branchScope: SPECIFIC_BRANCHES, branchIds: override.branchIds"]
    ResolveBranch -- "Default / OWN_BRANCH / empty branchIds" --> OwnScope["branchScope: OWN_BRANCH, branchIds: [String(user.branchId)]"]
    OwnScope --> Out["Emit Effective Policy in /bootstrap, /permissions/me, /permissions/check & API Guards"]
    OrgScope --> Out
    SpecScope --> Out
    AdminScope --> Out
```

### Precedence & Merge Rules (Deterministic)

For any authenticated non-SuperAdmin user `U` belonging to tenant `T`, role `R`, and assigned branch `U.branchId`:

1. **Role Baseline (`P_role`):** Loaded from `(T, R)`.
   - If missing (e.g., `Operator` before seeding), synthesize a safe in-memory default (for `User`/`Operator`/`Cashier`: `BillResource: ["CREATE", "PRINT", "REPRINT"]`, `MemberResource: ["READ"]`, `VehicleResource: ["READ"]`, `ReportResource: ["READ", "EXPORT"]`, **`BillResource:READ` NOT included**, `branchScope: "OWN_BRANCH"`).
   - If `P_role.status === "INACTIVE"`, the user is inactive/blocked unless an `ACTIVE` override explicitly reactivates or blocks cleanly (recommended: `P_role.status === "INACTIVE"` denies role access).
2. **Per-User Override (`P_user`, optional):** Loaded from `(T, U.id)`.
   - `P_user` stores **explicit delta/override fields**, not necessarily a copy of every role permission:
     - `allow`: `{ [resource]: actions[] }` — actions explicitly granted to this user.
     - `deny`: `{ [resource]: actions[] }` — actions explicitly revoked from this user.
     - `branchScope`: `"INHERIT" | "OWN_BRANCH" | "SPECIFIC_BRANCHES" | "ALL_BRANCHES"` (default `"OWN_BRANCH"` when `P_user` grants `BillResource:READ` without specifying org scope).
     - `branchIds`: `string[]` (used when `branchScope === "SPECIFIC_BRANCHES"`).
     - `requireAudit`: `string[]` (e.g., `["BillResource:REPAIR_INVOICE", "BillResource:CANCEL", ...]`).
3. **Action Merging Rule:**
   For each `(resource, action)`:
   - Step A: Start with `effectiveAllow = normalize(P_role.allow)` and `effectiveDeny = normalize(P_role.deny)`.
   - Step B: Any `(resource, action)` explicitly present in `P_user.allow` is **added** to `effectiveAllow` AND **removed** from inherited `P_role.deny` (so an Admin can selectively grant a specific user permission even if the role baseline denied it).
   - Step C: Any `(resource, action)` explicitly present in `P_user.deny` is **removed** from `effectiveAllow` AND **added** to `effectiveDeny` (explicit `P_user.deny` always wins).
   - Step D: When `P_user.allow` omits an action that an Admin explicitly turned OFF in the per-user UI (e.g. `BillResource:READ`), write it into `P_user.deny` (or omit from both if role baseline also omits it). Ensure `effectiveAllow` NEVER injects `BillResource:READ` by default for standard users.
4. **Branch Scope Resolution Rule (Crucial Fix):**
   - For standard non-admin roles (`User`, `Operator`, `Cashier`, `Narayani-User`):
     - `branchIds: []` MUST **NEVER** mean "All Branches"!
     - Resolve effective `branchScope`:
       1. Use `P_user.branchScope` if set and `!== "INHERIT"`.
       2. Else infer from `P_role`: only treat as `"ALL_BRANCHES"` if `P_role.branchScope === "ALL_BRANCHES"` or `P_role.branchIds.includes("*")`. Otherwise `"OWN_BRANCH"` (or `"SPECIFIC_BRANCHES"` if `P_role.branchIds.length > 0`).
     - Resolve effective `branchIds`:
       - If `"ALL_BRANCHES"` -> `["*"]` (and keep `branchIds: []` out of standard user payloads, or send both `branchScope: "ALL_BRANCHES"` and `branchIds: ["*"]` so there is zero ambiguity).
       - If `"SPECIFIC_BRANCHES"` -> non-empty validated list of branch IDs (`override.branchIds` or `role.branchIds`).
       - If `"OWN_BRANCH"` -> `[String(U.branchId)]` (if `U.branchId` is empty/missing, `branchIds: []` + fail closed on branch-scoped endpoints).
   - For `Admin`: defaults to `branchScope: "ALL_BRANCHES"`, `branchIds: ["*"]` unless explicitly restricted in `P_user` or `P_role`.

---

## 4. Detailed API Contracts

### 4.1 Per-User Permission Management Endpoints (New v1.0)

#### A. `GET /api/v1/permissions/users/{userId}`
- **Auth:** `Bearer JWT` (`PermissionResource:READ` or `UserResource:READ` + `PermissionResource:READ`, Admin/SuperAdmin within same tenant).
- **Behavior:** Returns the target user's role baseline, any per-user override record (`null` if none), and the computed effective policy. Never returns `404` solely because the user has no custom override yet.
- **Response (`200 OK`):**
```json
{
  "success": true,
  "tenantId": "loadboard-sthaniya",
  "userId": "2",
  "role": "User",
  "assignedBranchId": "3",
  "hasUserOverride": true,
  "rolePolicy": {
    "id": "24",
    "schemaVersion": "1.0",
    "tenantId": "loadboard-sthaniya",
    "role": "User",
    "status": "ACTIVE",
    "branchScope": "OWN_BRANCH",
    "branchIds": [],
    "allow": {
      "BillResource": ["CREATE", "PRINT", "REPRINT"],
      "MemberResource": ["READ"],
      "VehicleResource": ["READ"],
      "ReportResource": ["READ", "EXPORT"]
    },
    "deny": {
      "BillResource": ["READ", "UPDATE", "CORRECT", "REPAIR_INVOICE", "VOID", "CANCEL", "DELETE"]
    },
    "requireAudit": []
  },
  "userOverride": {
    "id": "up-2",
    "schemaVersion": "1.0",
    "tenantId": "loadboard-sthaniya",
    "userId": "2",
    "status": "ACTIVE",
    "branchScope": "OWN_BRANCH",
    "branchIds": ["3"],
    "allow": {
      "BillResource": ["READ", "UPDATE", "CORRECT", "REPAIR_INVOICE"],
      "VehicleResource": ["CONFIRM_NUMBER_CHANGE"]
    },
    "deny": {},
    "requireAudit": [
      "BillResource:CORRECT",
      "BillResource:REPAIR_INVOICE",
      "VehicleResource:CONFIRM_NUMBER_CHANGE"
    ],
    "updatedBy": 3,
    "updatedAt": "2026-12-16T07:30:00Z"
  },
  "effectivePolicy": {
    "schemaVersion": "1.0",
    "scopeType": "EFFECTIVE",
    "tenantId": "loadboard-sthaniya",
    "userId": "2",
    "role": "User",
    "status": "ACTIVE",
    "assignedBranchId": "3",
    "branchScope": "OWN_BRANCH",
    "branchIds": ["3"],
    "hasUserOverride": true,
    "allow": {
      "BillResource": ["CREATE", "PRINT", "REPRINT", "READ", "UPDATE", "CORRECT", "REPAIR_INVOICE"],
      "MemberResource": ["READ"],
      "VehicleResource": ["READ", "CONFIRM_NUMBER_CHANGE"],
      "ReportResource": ["READ", "EXPORT"]
    },
    "deny": {
      "BillResource": ["VOID", "CANCEL", "DELETE"]
    },
    "requireAudit": [
      "BillResource:CORRECT",
      "BillResource:REPAIR_INVOICE",
      "VehicleResource:CONFIRM_NUMBER_CHANGE"
    ]
  }
}
```

#### B. `PUT /api/v1/permissions/users/{userId}`
- **Auth:** `Bearer JWT` (`PermissionResource:ASSIGN` or `PermissionResource:UPDATE`, Admin/SuperAdmin scoped to tenant).
- **Security Checks:**
  1. Target `userId` must belong to the caller's `tenantId` (unless SuperAdmin).
  2. Non-SuperAdmin cannot assign `PermissionResource:*` or wildcard `*:*` escalation beyond their own permissions.
  3. Validate `branchIds` exist in tenant's `BranchResource` when `branchScope === "SPECIFIC_BRANCHES"` or `"OWN_BRANCH"`.
  4. Write audit trail entry (`PermissionResource:ASSIGN`) recording `targetUserId`, `changedBy`, before/after diff.
  5. Immediately invalidate any cached `/bootstrap`, `/permissions/me`, or permission ETag entries for `(tenantId, userId)`.
- **Request Body:**
```json
{
  "schemaVersion": "1.0",
  "status": "ACTIVE",
  "branchScope": "OWN_BRANCH",
  "branchIds": ["3"],
  "allow": {
    "BillResource": ["READ", "UPDATE", "CORRECT", "REPAIR_INVOICE"],
    "VehicleResource": ["CONFIRM_NUMBER_CHANGE"]
  },
  "deny": {
    "BillResource": ["VOID", "CANCEL", "DELETE"]
  },
  "requireAudit": [
    "BillResource:CORRECT",
    "BillResource:REPAIR_INVOICE",
    "VehicleResource:CONFIRM_NUMBER_CHANGE"
  ]
}
```
- **Response (`200 OK`):** Same shape as `GET /api/v1/permissions/users/{userId}` (`rolePolicy`, `userOverride`, `effectivePolicy`).

#### C. `DELETE /api/v1/permissions/users/{userId}`
- **Auth:** `Bearer JWT` (`PermissionResource:ASSIGN` / `UPDATE`).
- **Behavior:** Deletes/deactivates the per-user override so the user cleanly reverts to their role baseline policy (`User`), writes an audit trail entry, and invalidates caches. Returns `200 OK` with updated `{ hasUserOverride: false, rolePolicy, userOverride: null, effectivePolicy }`.

---

### 4.2 `GET /api/v1/bootstrap` & `GET /api/v1/permissions/me`

Both endpoints MUST return the **resolved effective permissions for the currently authenticated user** (`userId`), NOT the raw unmerged role policy.

- **Backward Compatibility:** Keep the exact top-level `PermissionResource` envelope or direct object structure so existing clients parsing `schemaVersion`, `tenantId`, `role`, `status`, `branchIds`, `allow`, `deny`, `requireAudit` continue working immediately, while adding additive fields inside `inner_content` (and/or root):
  - `"scopeType": "EFFECTIVE"`
  - `"userId": "<id>"`
  - `"assignedBranchId": "<user.branchId>"`
  - `"branchScope": "OWN_BRANCH" | "SPECIFIC_BRANCHES" | "ALL_BRANCHES"`
  - `"hasUserOverride": true | false`
- **Important Branch Isolation Rule in `bootstrap`:**
  - When `branchScope === "OWN_BRANCH"`, return `"branchIds": ["<user.branchId>"]` (never `[]`).
  - When `branchScope === "ALL_BRANCHES"`, return `"branchIds": ["*"]` (for clarity across both frontend and backend).
  - Do **NOT** grant `BranchResource:READ` to default `User` unless needed for read-only dropdowns, OR ensure `showBranchFilter` in frontend uses `branchScope === "ALL_BRANCHES"` instead of inferring from `BranchResource:READ`.

- **ETag / Caching:**
  - Include `userId` and `max(rolePolicy.updatedAt, userOverride.updatedAt, user.updatedAt)` in the deterministic ETag calculation for `/api/v1/bootstrap` and `/api/v1/permissions/me`.

---

### 4.3 `POST /api/v1/permissions/check`

Update the remote permission check endpoint so it evaluates against the **effective resolved policy** (`Role Baseline + User Override`), validating optional `branchId`:
- Return `{ "allowed": false, "reason": "MISSING_BILL_READ_PERMISSION" }` if user lacks `BillResource:READ`.
- Return `{ "allowed": false, "reason": "BRANCH_SCOPE_DENIED" }` if `branchId` is outside effective `branchIds` when `branchScope !== "ALL_BRANCHES"`.

---

### 4.4 Server-Side Enforcement on Bills & Receipts APIs (Critical Security Boundary)

UI hiding alone is not security — a branch user could otherwise call `/api/v1/bills/list` directly with their JWT. Enforce the effective policy on every bill endpoint:

1. **`GET /api/v1/bills/list`**
   - **Action check:** Require effective `BillResource:READ`. If the user does NOT have `BillResource:READ`, return `403 Forbidden` with structured error `{ success: false, code: "FORBIDDEN", requiredPermission: "BillResource:READ" }`.
   - **Branch scope enforcement:**
     - If effective `branchScope === "OWN_BRANCH"` or `"SPECIFIC_BRANCHES"`:
       - **Force** server-side filtering so only receipts belonging to the user's effective `branchIds` are returned.
       - If query param `?branch=<otherBranch>` is supplied and does not match the user's allowed branches, either return `403 Forbidden` or intersect to empty `items: []` (prefer `403` on explicit cross-branch request and automatic branch scoping when `?branch` is omitted!).
       - Restrict `filterOptions.branches` in the response to only the user's allowed branch(es).
     - Only allow all-branch listing when `branchScope === "ALL_BRANCHES"` (or Admin/SuperAdmin).

2. **`GET /api/v1/bills/by-vehicle` (Preserve Billing Workspace Continuity!)**
   - `/dashboard/billing-new` uses `GET /api/v1/bills/by-vehicle?vehicleNumber=...&vehicleId=...` to show a vehicle's past membership validity / prior bills when creating a new bill!
   - **Requirement:** Authorize `GET /api/v1/bills/by-vehicle` for **`BillResource:CREATE` OR `BillResource:READ`**! That way, a branch `User` who does **not** have `रसीदहरू` (`BillResource:READ`) access can still safely look up a vehicle and generate bills on `/dashboard/billing-new`, while being blocked from browsing the organization-wide receipt ledger on `/api/v1/bills/list`.

3. **Mutation Endpoints (`PUT /api/v1/bills/repair/{id}`, `PUT /api/v1/bills/modify/{id}`, `POST /api/v1/bills/delete/{id}`, `POST /api/v1/bills/rollback/{id}`)**
   - Require the user's effective permission (`UPDATE`/`CORRECT`/`REPAIR_INVOICE`, `VOID`/`CANCEL`, or `DELETE`).
   - Require target bill's branch to be inside effective `branchIds` (unless Admin/SuperAdmin or `ALL_BRANCHES`).
   - Preserve creator-ownership enforcement for non-admin users: a standard `User` can only repair/cancel/delete receipts created by themselves (`createdBy == caller.userId`) unless explicitly granted cross-user privileges.

4. **Global/Resource Bill Search (`GET /api/v1/search/BillResource/...` & `GET /api/v1/read/BillResource/...`)**
   - Apply the same `BillResource:READ` + effective `branchIds` restriction on `BillResource` search/read routes so `BillResource` search cannot leak cross-branch receipts when a user lacks `BillResource:READ`.

---

### 4.5 Auth JWT & Seed Defaults & Legacy Endpoint Cleanup

1. **JWT Claims (`POST /api/v1/auth/login`):**
   - Currently JWT contains `user_id`, `role`, `tenant_id`, `sanghBranch`, **without `branchId`**.
   - Add `"branchId": "<user.branchId>"` (when set) so tokens and `/bootstrap.user` match.
2. **Default Role Policies (`POST /api/v1/permissions/seed-defaults`):**
   - Seed `User` **and** `Operator` baseline policies (`404` on `Operator` must be eliminated) with:
     ```json
     {
       "schemaVersion": "1.0",
       "role": "User",
       "status": "ACTIVE",
       "branchScope": "OWN_BRANCH",
       "branchIds": [],
       "allow": {
         "BillResource": ["CREATE", "PRINT", "REPRINT"],
         "MemberResource": ["READ", "CREATE", "UPDATE"],
         "ReportResource": ["READ", "EXPORT"],
         "SettingResource": ["READ"],
         "VehicleCategoryResource": ["READ"],
         "VehicleHistoryResource": ["READ"],
         "VehicleResource": ["READ", "CREATE", "UPDATE"]
       },
       "deny": {
         "BillResource": ["READ", "UPDATE", "CORRECT", "REPAIR_INVOICE", "VOID", "CANCEL", "DELETE"],
         "BranchResource": ["CREATE", "UPDATE", "DELETE"],
         "PermissionResource": ["CREATE", "UPDATE", "ASSIGN", "MANAGE"],
         "UserResource": ["CREATE", "UPDATE", "DELETE"]
       },
       "requireAudit": []
     }
     ```
     *(Adjust `MemberResource`/`VehicleResource` create/update actions to match your exact billing workflow requirements, ensuring `BillResource:READ`, `UPDATE`, `CORRECT`, `REPAIR_INVOICE`, `VOID`, `CANCEL`, `DELETE` are NOT granted by default.)*
3. **Legacy `/api/v1/access/*` Alignment:**
   - Either make `GET /api/v1/access/me` read from the same unified effective resolver (fixing the current `401 NO_ACTIVE_PERMISSION_RESOURCE`) or formally mark `/api/v1/access/me` & `/api/v1/access/user/{userId}` permissions deprecated in favor of `/api/v1/permissions/me` and `/api/v1/permissions/users/{userId}` while keeping `/api/v1/access/branches` for multi-Sangh (`sthaniyaBranches`) switching.

---

## 5. Data Migration Plan (Live Tenant Remediation)

To fix live tenants (such as `loadboard-sthaniya` where `PermissionResource id: 24` currently grants org-wide `BillResource:READ/UPDATE/VOID/CANCEL/DELETE` to all `User` accounts):

1. **Pre-migration Snapshot:** Export existing `PermissionResource` records across all tenants (especially `id: 24` in `loadboard-sthaniya`).
2. **Preserve Intended Privileged Users (Optional Audit/Prompt Step):** If specific `User` accounts in production actually need `रसीदहरू` access right now, create explicit `userOverride` records for **only those specific `userId`s** before tightening the `User` role baseline.
3. **Tighten Shared `User` Baseline Policy (`id: 24`) & Seed `Operator`:**
   - Remove `READ`, `UPDATE`, `CORRECT`, `REPAIR_INVOICE`, `VOID`, `CANCEL`, `DELETE` from `role: "User"` `allow.BillResource` (keep `CREATE`, `PRINT`, `REPRINT`) and set `branchScope: "OWN_BRANCH"`.
   - Seed an equivalent restricted baseline for `role: "Operator"`.
4. **Invalidate Session Caches / Bump Policy Version:** Ensure logged-in branch users fetch the tightened effective permissions on next `/bootstrap` load.

---

## 6. Backend Verification Checklist

| # | Test Scenario | Expected Backend Result |
|---|---|---|
| 1 | Branch `User` (Branch 3) logs in with NO per-user override | `/bootstrap` & `/permissions/me` omit `BillResource:READ`, `branchScope: "OWN_BRANCH"`, `branchIds: ["3"]`; `GET /bills/list` returns **403 Forbidden**; `GET /bills/by-vehicle` still returns **200 OK** (so billing workspace works) |
| 2 | Admin calls `PUT /permissions/users/{userA}` enabling `BillResource:READ` with `branchScope: "OWN_BRANCH"` | `GET /permissions/users/{userA}` returns `hasUserOverride: true`, `effectivePolicy.allow.BillResource` has `READ`, `branchIds: ["3"]`; User B in Branch 3 remains **unaffected** (still lacks `BillResource:READ`) |
| 3 | User A calls `GET /bootstrap` & `GET /bills/list` (without `?branch=` or with `?branch=Lalitpur`) | `/bootstrap.permissions` includes `BillResource:READ` and `branchIds: ["3"]`; `GET /bills/list` returns ONLY Branch 3 receipts (forbids/rejects `?branch=Lalitpur`) |
| 4 | Admin switches User A to `branchScope: "ALL_BRANCHES"` via `PUT /permissions/users/{userA}` | `/bootstrap.permissions` has `branchScope: "ALL_BRANCHES"`, `branchIds: ["*"]`; `GET /bills/list` returns org-wide receipts for User A only; User A mutations remain restricted unless granted |
| 5 | Admin adds custom action (e.g., `VehicleResource:CONFIRM_NUMBER_CHANGE` or `ReportResource:EXPORT`) for User A only | Reflected in `User A` `/bootstrap.permissions` and `/permissions/check`; AuditTrail logs `PermissionResource:ASSIGN` |
| 6 | Admin calls `DELETE /permissions/users/{userA}` | User A immediately reverts to `User` role baseline; `/bootstrap` drops `BillResource:READ`; `GET /bills/list` returns **403** again |
| 7 | Admin (`role: "Admin"`) & SuperAdmin regression | Unaffected; Admin retains full tenant access across all branches unless explicitly restricted |
