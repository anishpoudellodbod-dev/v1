# Frontend Platform SaaS — New Tenant Creation Instructions

This guide specifies the exact HTTP request sequence, headers, payloads, ID-wiring rules, validation constraints, and verification calls the frontend must execute to provision and activate a brand-new SaaS tenant (`sanghBranch`) in Narayani Billing (`v1`).

Accompanying live-data Postman collection (all `DELETE` routes removed):
[`narayani_billing_v1_live_no_delete.postman_collection.json`](./narayani_billing_v1_live_no_delete.postman_collection.json)

---

## 1. Multi-Tenant SaaS Model & Headers

Every tenant in the backend is identified across all resource tables and caches by three linked values:

| Concept | Example | Where Stored & Used |
| --- | --- | --- |
| **Tenant Display Name (`sanghBranch`)** | `"Pokhara Sangh"` | `SettingResource.sanghBranch`, `UserResource.sanghBranch`, `BranchResource.sanghBranch`, PostgreSQL RLS session (`sangh_branch`), API scoping header `X-Sangh-Branch` |
| **Tenant Slug (`tenantId`)** | `"pokhara-sangh"` | Lowercase slug normalized from `sanghBranch`. Used in `PermissionResource.tenantId`, `X-Tenant-Id`, and `/api/v1/permissions/{tenantId}/{role}` |
| **Tenant Short Code (`sanghCode`)** | `"PKR"` | `SettingResource.sanghCode` (**must be globally unique across all tenants** and non-null/non-empty). Used to generate deterministic member numbers: `{{SANGH_CODE}}-{{BRANCH_CODE}}-{{SEQ}}` |

### Header Precedence (SuperAdmin Context Switching)
- For all authenticated requests after login: send `Authorization: Bearer <token>`.
- When a **Platform SuperAdmin** inspects or creates resources on behalf of a specific tenant, pass:
  - `X-Sangh-Branch: <Tenant Display Name>` (e.g. `Pokhara Sangh`) — highest precedence.
  - Optionally `X-Tenant-Id: <tenant-slug>` (e.g. `pokhara-sangh`).
- Non-SuperAdmin tenant users (`Admin`, `Operator`, `User`) have their tenant inferred from their JWT claims (`sanghBranch` / `tenant_id`).

---

## 2. Ordered End-to-End Tenant Creation Flow

```
[1] POST /api/v1/auth/login                      (SuperAdmin login -> superAdminToken)
 |
 v
[2] GET  /api/v1/platform/overview               (Check existing tenants/slugs)
    GET  /api/v1/permissions/catalog             (Fetch valid resource/action pairs)
    GET  /api/v1/read/SettingResource/all        (Verify candidate sanghCode uniqueness)
 |
 v
[3] POST /api/v1/platform/tenants/admin          (Atomic onboarding: Setting, PDF Template,
 |                                                initial BillingRules, Permissions, Admin User,
 |                                                optional BillingEntities)
 v  (Capture: adminUserId, settingId, billingRuleIds, billingEntityIds)
[4] Tenant Setup Completion (send header: X-Sangh-Branch: <newTenantName>)
    4a. POST /api/v1/create/BillingEntityResource    (If not passed inline in Step 3)
    4b. POST /api/v1/create/BranchResource           (Main + Esewa; MUST pass non-empty billingEntityIds)
    4c. POST /api/v1/create/BillingRuleResource      (FEE_HEAD items -> BILLING_RULE items)
    4d. PUT  /api/v1/update/SettingResource/{id}     (Wire vat.billingEntityIds, arrears.*, insurance.*)
    4e. POST /api/v1/create/SettingResource          (Create key: "fiscal-year-management")
    4f. POST /api/v1/create/VehicleCategoryResource  (Map vehicle_types to billing categories)
    4g. PUT  /api/v1/permissions/{cashierPolicyId}   (Optional: scope Cashier policy branchIds)
    4h. POST /api/v1/create/UserResource             (Optional: create Cashier/Operator staff)
        PUT  /api/v1/access/user/{userId}/branches   (Optional: bind branches to staff)
 |
 v
[5] New Tenant Verification (as Tenant Admin)
    5a. POST /api/v1/auth/login                      (Login with new Tenant Admin credentials)
    5b. GET  /api/v1/bootstrap                       (Verify resolved settings, branches, entities, rules)
    5c. GET  /api/v1/access/me                       (Verify user access profile & branch assignments)
    5d. GET  /api/v1/permissions/me                  (Verify active role policy)
    5e. GET  /api/v1/billing-rules/active            (Verify active rules for fiscal year)
    5f. GET  /api/v1/tqms/stream_sync/100/8          (Optional: initial TQMS vehicle sync into tenant)
```

---

## 3. Detailed Step-by-Step Requests & Samples

### Step 1 — Authenticate as Platform SuperAdmin
Only a user with role `SuperAdmin` can call `/api/v1/platform/*`.

- **Method & Route:** `POST /api/v1/auth/login`
- **Headers:** `Content-Type: application/json`
- **Request Body:**
```json
{
  "email": "superadmin@narayanisangh.com",
  "password": "<SUPERADMIN_PASSWORD>"
}
```
- **Action:** Save `response.token` as `superAdminToken`.

---

### Step 2 — Platform Discovery & Uniqueness Pre-Checks

Run these read-only checks before rendering or submitting the tenant onboarding wizard:

1. **Check Existing Tenants & Platform Stats**
   - `GET /api/v1/platform/overview`
   - Header: `Authorization: Bearer {{superAdminToken}}`
   - Inspect `tenants` / `usersByTenant` / `vehiclesByTenant` to prevent colliding with an existing tenant display name or slug.

2. **Load Permission Action Catalog**
   - `GET /api/v1/permissions/catalog`
   - Header: `Authorization: Bearer {{superAdminToken}}`
   - Returns the authoritative list of 16 resources (`UserResource`, `PermissionResource`, `VehicleResource`, `BillResource`, `MemberResource`, `ReportResource`, `SettingResource`, `VehicleCategoryResource`, `BillingRuleResource`, `BillingEntityResource`, `BranchResource`, `ActionLogsResource`, `AuditTrailResource`, `VehicleHistoryResource`, `FileResource`, `TqmsIntegration`) and valid action tokens (`READ`, `CREATE`, `UPDATE`, `DELETE`, `PRINT`, `EXPORT`, `*`).

3. **Check Existing `SettingResource` Codes (`sanghCode`)**
   - `GET /api/v1/read/SettingResource/all`
   - Header: `Authorization: Bearer {{superAdminToken}}`
   - Verify the chosen `sanghCode` does not match any existing tenant's `inner_content.sanghCode` (case-insensitive check).

---

### Step 3 — Create New Tenant & Tenant Admin (Atomic Onboarding Gate)

- **Method & Route:** `POST /api/v1/platform/tenants/admin`
- **Auth:** `SuperAdmin` JWT only (`403 Forbidden` for `Admin`, `Operator`, `User`).
- **Headers:**
  - `Authorization: Bearer {{superAdminToken}}`
  - `Content-Type: application/json`

#### Required Payload Sections (`CreateTenantAdminRequest`)
The backend **rejects (`400 Bad Request`)** tenant creation before writing any rows unless all four onboarding artifacts plus `tenantName` and `admin` are present and valid:
1. **`tenantName`** (aliases: `tenant`, `sanghBranch`, `sangh_branch`, `sthaniyaBranch`) — non-empty string with ASCII alphanumeric characters.
2. **`admin`** (`name`, `email`, `password` min 6 chars).
3. **`pdfTemplate`**:
   - Must contain `manifest` (or be the manifest itself) with `branding.organizationName`, `branding.officeAddress`, and `branding.receiptTitle` non-empty.
   - `layout`: `"narayani_a4_landscape_v1"`.
   - `logoBase64` (optional): if provided, must be valid Base64 of a real **JPEG** with valid Baseline/Extended/Progressive SOF dimensions (`FF D8 ... FF C0/C1/C2`). Invalid images return `400`.
4. **`billingRules`**: non-empty array of objects, each having at least one non-empty identifier (`name`, `title`, `code`, or `resourceType`). Passing initial `FEE_HEAD` objects here lets you capture their database IDs cleanly!
5. **`permissions`**: object or non-empty array of `PermissionResource` policies. Must include an **`ACTIVE` policy for role `"Admin"`**, with no duplicate roles in the same request.
6. **`settings`**: unified `SettingResource` payload (`schemaVersion: 1`) containing a non-empty, globally unique **`sanghCode`** (or pass top-level `sanghCode`).
7. **`billingEntities`** *(recommended here)*: array of billing entities so their IDs come back in `response.ids.billingEntityIds`.
   - Note on `branches`: **`BranchResource` requires non-empty `billingEntityIds`**. Because `billingEntityIds` for a brand-new tenant are generated inside this call, omit `branches` here (or only pass existing IDs) and create `BranchResource` in Step **4b** immediately after using the returned `ids.billingEntityIds[0]`.

#### Complete Live-Schema Sample Request Body
```json
{
  "tenantName": "Pokhara Sangh",
  "sanghCode": "PKR",
  "admin": {
    "name": "Pokhara Admin",
    "email": "admin@pokhara.narayani.com",
    "password": "ChangeMeStrong#2083"
  },
  "pdfTemplate": {
    "manifest": {
      "branchName": "Pokhara Sangh",
      "branchSlug": "pokhara-sangh",
      "aliases": ["Pokhara Sangh", "pokhara-sangh"],
      "layout": "narayani_a4_landscape_v1",
      "branding": {
        "organizationName": "पोखरा यातायात व्यवसायी संघ",
        "officeAddress": "पृथ्वीचोक, पोखरा - ९, कास्की",
        "regionalOfficeText": "(गण्डकी प्रदेश अन्तर्गत)",
        "organizationPurpose": "सदस्यता / सदस्यता नवीकरण / हितकोष शुल्क",
        "receiptTitle": "नगदी रसिद",
        "registrationNumber": "12/083.084",
        "panNumber": "601234567",
        "defaultBranchCode": "PKR-01",
        "defaultBranchName": "Mukhya Sakha",
        "contactBranches": [
          { "name": "पोखरा", "phones": "०६१-५५५१११" },
          { "name": "दमौली", "phones": "०६५-५६०२२२" }
        ]
      }
    }
  },
  "billingEntities": [
    {
      "Entity": "पोखरा यातायात व्यवसायी संघ",
      "name": "Pokhara Yatayat Sangh",
      "Email": "accounts@pokhara.narayani.com",
      "Status": "ACTIVE",
      "Default": true,
      "Address": "पृथ्वीचोक, पोखरा - ९",
      "Phone Number": "061-555111",
      "Contact Person": "Pokhara Admin",
      "PAN number": "601234567",
      "Registration Number": "12/083.084",
      "Website": "",
      "Hotline Number": ""
    }
  ],
  "billingRules": [
    {
      "code": "SADAHITKOSH",
      "name": "Sadahitkosh Sulka",
      "status": "ACTIVE",
      "fiscalYear": "2083/84",
      "displayOrder": 1,
      "resourceType": "FEE_HEAD"
    },
    {
      "code": "NAWIKARAN",
      "name": "सदस्यता नविकरण शूल्क",
      "status": "ACTIVE",
      "fiscalYear": "2083/84",
      "displayOrder": 2,
      "resourceType": "FEE_HEAD"
    },
    {
      "code": "BIMA",
      "name": "यातायात मजदुर दुर्घटना बिमा",
      "status": "ACTIVE",
      "fiscalYear": "2083/84",
      "displayOrder": 3,
      "resourceType": "FEE_HEAD"
    }
  ],
  "permissions": [
    {
      "schemaVersion": "1.0",
      "tenantId": "pokhara-sangh",
      "role": "Admin",
      "status": "ACTIVE",
      "branchIds": [],
      "allow": {
        "*": ["*"]
      },
      "deny": {}
    },
    {
      "schemaVersion": "1.0",
      "tenantId": "pokhara-sangh",
      "role": "Cashier",
      "status": "ACTIVE",
      "branchIds": [],
      "allow": {
        "BillResource": ["CREATE", "READ", "PRINT"],
        "BranchResource": ["READ"],
        "MemberResource": ["READ", "UPDATE"],
        "ReportResource": ["READ"],
        "SettingResource": ["READ"],
        "VehicleResource": ["READ", "UPDATE"],
        "BillingRuleResource": ["READ"],
        "BillingEntityResource": ["READ"],
        "VehicleHistoryResource": ["READ"],
        "VehicleCategoryResource": ["READ"],
        "FileResource": ["READ", "CREATE"]
      },
      "deny": {
        "SettingResource": ["UPDATE", "DELETE"],
        "UserResource": ["*"],
        "PermissionResource": ["*"]
      }
    },
    {
      "schemaVersion": "1.0",
      "tenantId": "pokhara-sangh",
      "role": "Viewer",
      "status": "ACTIVE",
      "branchIds": [],
      "allow": {
        "*": ["READ"]
      },
      "deny": {
        "UserResource": ["*"],
        "SettingResource": ["*"],
        "PermissionResource": ["*"]
      }
    }
  ],
  "settings": {
    "schemaVersion": 1,
    "sanghCode": "PKR",
    "billing": {
      "vat": {
        "rate": 13,
        "enabled": true,
        "billingEntityIds": []
      },
      "arrears": {
        "monthlyPaid": {
          "enabled": true,
          "fiscalYear": "2083/84",
          "feeHeadId": ""
        },
        "paidExpired": {
          "enabled": true,
          "billingRuleId": ""
        }
      },
      "linkedFeeRules": {
        "enabled": false,
        "rules": []
      }
    },
    "reports": {
      "mahasang": {
        "defaultGroupId": "",
        "vehicleTypeGroups": [],
        "defaultVehicleTypes": []
      }
    },
    "receipts": {
      "cancellation": {
        "hours": 24,
        "enabled": false
      }
    },
    "insurance": {
      "eligibility": {
        "enabled": false,
        "ruleIds": [],
        "minPaidRules": 1
      }
    },
    "fiscalYear": {
      "activeFiscalYears": ["2083/2084"],
      "selector": {
        "yearsBack": 4,
        "yearsForward": 1,
        "archivedYears": []
      },
      "billingAccess": {
        "previousYear": {
          "fiscalYear": "2082/83",
          "status": "CLOSED",
          "updatedBy": "Platform Onboarding"
        },
        "nextYear": {
          "fiscalYear": "2084/85",
          "status": "CLOSED",
          "updatedBy": "Platform Onboarding"
        }
      }
    },
    "notifications": {
      "sms": {
        "enabled": false,
        "provider": "samayasms",
        "baseUrl": "https://samayasms.com.np/smsapi/index.php",
        "apiKey": "",
        "apiSecret": "",
        "senderId": "",
        "webhookUrl": "",
        "defaultCountryCode": "+977",
        "templates": [
          {
            "id": "PAID",
            "name": "भुक्तानी प्राप्त",
            "active": true,
            "content": "तपाईंको सवारी नम्बर {vehicleNumber} को रकम रु {amount} प्राप्त भएको छ।\nधन्यवाद। {organizationName}\nम्याद सकिने मिति: {expiryDate}"
          },
          {
            "id": "PAYMENT REMAINDER",
            "name": "भुक्तानी रिमाइन्डर",
            "active": true,
            "content": "नमस्कार, सवारी नम्बर {vehicleNumber} को रु {amount} भुक्तानी बाँकी छ। कृपया {dueDate} भित्र भुक्तानी गर्नुहोस्।\n{organizationName}"
          }
        ]
      }
    },
    "vehicleManagement": {
      "displacedTagging": {
        "enabled": true
      }
    }
  }
}
```

#### Expected `201 Created` Response
```json
{
  "success": true,
  "tenant": "Pokhara Sangh",
  "tenantSlug": "pokhara-sangh",
  "sanghCode": "PKR",
  "pdfTemplateRegistered": true,
  "adminUser": {
    "id": 23,
    "name": "Pokhara Admin",
    "email": "admin@pokhara.narayani.com",
    "role": "Admin",
    "sanghBranch": "Pokhara Sangh"
  },
  "ids": {
    "adminUserId": 23,
    "adminUserPermissionId": 34,
    "settingId": 14,
    "pdfTemplateSettingId": 15,
    "billingRuleIds": [188, 189, 190],
    "permissionPolicyIds": [35, 36, 37],
    "billingEntityIds": [13],
    "branchIds": []
  }
}
```
> **Failure responses:**
> - `400 VALIDATION_ERROR`: `{ "success": false, "error": "VALIDATION_ERROR", "message": "...", "errors": [...] }`
> - `409 CONFLICT`: Duplicate `sanghCode`, duplicate admin email in tenant, duplicate branch code/name, or existing role policy.

---

### Step 4 — Post-Creation Branch, Rule, Fiscal Year & Category Wiring

Execute these calls using either `superAdminToken` (with header `X-Sangh-Branch: Pokhara Sangh`) or the newly created Tenant Admin token from Step 5a.

#### 4a. *(Only if `billingEntities` was omitted in Step 3)* Create Billing Entity
- `POST /api/v1/create/BillingEntityResource`
- Capture returned `id` as `billingEntityId`.

#### 4b. Create Branches (`Main` + `Esewa`)
Each `BranchResource` **must** pass a non-empty `billingEntityIds` array (`400` otherwise) and a tenant-unique `code` and `name` (`409 Conflict` if either matches an existing branch in the same tenant).

- **Method & Route:** `POST /api/v1/create/BranchResource` (call once per branch)
- **Sample 1 — Counter / Main Branch:**
```json
{
  "code": "PKR-01",
  "name": "Mukhya sakha",
  "phone": "061-555111",
  "status": "ACTIVE",
  "address": "Prithvi Chowk, Pokhara-9",
  "sanghBranch": "Pokhara Sangh",
  "contactPerson": "Pokhara Admin",
  "billingEntityIds": [13],
  "allowManualReceiptAmountOverride": true
}
```
- **Sample 2 — eSewa / LODBOD Online Branch (only if LODBOD / eSewa online payments will target this tenant):**
```json
{
  "code": "ESEWA",
  "name": "Esewa",
  "phone": "061-555111",
  "status": "ACTIVE",
  "address": "Online Portal",
  "sanghBranch": "Pokhara Sangh",
  "contactPerson": "Pokhara Admin",
  "billingEntityIds": [13],
  "allowManualReceiptAmountOverride": true
}
```
Capture returned IDs (`mainBranchId`, `esewaBranchId`).

#### 4c. Create Concrete `BILLING_RULE` Rates Linked to Step 3 `FEE_HEAD`s
Using the `FEE_HEAD` IDs returned in `ids.billingRuleIds` (e.g. `188` monthly fee head, `189` renewal fee head, `190` insurance fee head):
- **Method & Route:** `POST /api/v1/create/BillingRuleResource`
```json
{
  "scope": "COMMON",
  "amount": 2000,
  "period": "MONTH",
  "status": "ACTIVE",
  "feeHead": {
    "id": 188,
    "name": "Sadahitkosh Sulka"
  },
  "feeHeadId": "188",
  "validity": "FISCAL_YEAR",
  "frequency": "PERIODIC",
  "billingPeriodType": "MONTH",
  "fiscalYear": "2083/84",
  "displayOrder": 1,
  "sanghBranch": "Pokhara Sangh",
  "sthaniyaBranch": "Pokhara Sangh",
  "resourceType": "BILLING_RULE",
  "effectiveDate": "2026-07-17",
  "billingEntityId": 13,
  "meetingReference": "Board Setup 2083/84",
  "vehicleCategoryId": null
}
```
Create corresponding `BILLING_RULE`s for **Annual Membership Renewal (`YEAR` / `189`)** and **Insurance (`190`)**, capturing `monthlyRuleId`, `renewalRuleId`, `insuranceRuleId`.

#### 4d. Wire Created IDs into `SettingResource`
Now update `ids.settingId` (`14`) so `vat.billingEntityIds`, `billing.arrears.monthlyPaid.{feeHeadId, billingRuleId}`, `billing.arrears.paidExpired.billingRuleId`, and `insurance.eligibility.ruleIds` point to real IDs:
- **Method & Route:** `PUT /api/v1/update/SettingResource/14`
- **Important:** When updating an existing `SettingResource` that already holds masked SMS secrets, keep all existing top-level sections (`fiscalYear`, `notifications`, `reports`, `vehicleManagement`, `sanghCode`) intact in the PUT body (or send unchanged masked `"[REDACTED]"` values which the backend preserves safely).
- Minimal updated paths inside the full unified settings document:
```json
{
  "schemaVersion": 1,
  "sanghCode": "PKR",
  "sanghBranch": "Pokhara Sangh",
  "billing": {
    "vat": {
      "rate": 13,
      "enabled": true,
      "billingEntityIds": ["13"]
    },
    "arrears": {
      "monthlyPaid": {
        "enabled": true,
        "fiscalYear": "2083/84",
        "feeHeadId": "188",
        "billingRuleId": "191"
      },
      "paidExpired": {
        "enabled": true,
        "billingRuleId": "192"
      }
    },
    "linkedFeeRules": {
      "enabled": false,
      "rules": []
    }
  },
  "insurance": {
    "eligibility": {
      "enabled": false,
      "ruleIds": [193],
      "minPaidRules": 1
    }
  }
}
```
*(Send the complete `SettingResource` inner object so sibling sections such as `fiscalYear`, `receipts`, `notifications`, `integrations.tqms` are preserved.)*

#### 4e. Create `fiscal-year-management` Setting Document
- **Method & Route:** `POST /api/v1/create/SettingResource`
```json
{
  "key": "fiscal-year-management",
  "sanghBranch": "Pokhara Sangh",
  "fiscalYears": [
    {
      "id": "fy-pokhara-sangh-2082",
      "code": "2082/83",
      "name": "2082/2083",
      "startBs": "2082-04-01",
      "endBs": "2083-03-32",
      "startAd": "2025-07-17",
      "endAd": "2026-07-16",
      "isCurrent": false,
      "isActive": false,
      "status": "INACTIVE"
    },
    {
      "id": "fy-pokhara-sangh-2083",
      "code": "2083/84",
      "name": "2083/2084",
      "startBs": "2083-04-01",
      "endBs": "2084-03-31",
      "startAd": "2026-07-17",
      "endAd": "2027-07-16",
      "isCurrent": true,
      "isActive": true,
      "status": "ACTIVE"
    },
    {
      "id": "fy-pokhara-sangh-2084",
      "code": "2084/85",
      "name": "2084/2085",
      "startBs": "2084-04-01",
      "endBs": "2085-03-32",
      "startAd": "2027-07-17",
      "endAd": "2028-07-15",
      "isCurrent": false,
      "isActive": false,
      "status": "INACTIVE"
    }
  ]
}
```

#### 4f. Seed `VehicleCategoryResource` Mappings
Vehicle types in TQMS map to member/report `vehicleType` categories via `VehicleCategoryResource`:
- **Method & Route:** `POST /api/v1/create/VehicleCategoryResource`
```json
{
  "sanghBranch": "Pokhara Sangh",
  "category": "Heavy",
  "category_name": "Heavy",
  "vehicle_types": [
    "Container 10 Wheeler 17 Ton",
    "Container 12 wheeler 21 ton",
    "Truck 12 chakke 21 ton",
    "20 chakkey truck malbahak"
  ]
}
```
Repeat for `Bus`, `Tipper`, `Car / Mini`, etc.

#### 4g. *(Optional)* Bind Branches to Tenant Admin & Cashier Role Policy
- Set `branchId` on Tenant Admin user (optional; Admin already has tenant-wide branch access):
  `PUT /api/v1/update/UserResource/{{adminUserId}}` with `"branchId": 14` (keeping `"email"`, `"role"`, `"status"`, `"sanghBranch"`).
- Restrict `Cashier` role policy (`ids.permissionPolicyIds[1]`) to specific branches:
  `PUT /api/v1/permissions/{{cashierPolicyId}}` setting `"branchIds": [14, 15]`.
- Create staff accounts:
  1. `POST /api/v1/create/UserResource` (`"role": "Operator"` or `"User"`, `"email"`, `"password"`, `"branchId"`, `"sanghBranch": "Pokhara Sangh"`). Note: duplicate emails within the same tenant return `409 Conflict`.
  2. `POST /api/v1/access/user/{{staffUserId}}/branches` with `{ "branches": ["Pokhara Sangh"] }`.

---

### Step 5 — New Tenant Admin Login & Verification

1. **Login as Tenant Admin:**
   - `POST /api/v1/auth/login` with `{ "email": "admin@pokhara.narayani.com", "password": "ChangeMeStrong#2083" }`.
   - Store `tenantAdminToken`. All subsequent frontend requests use `Authorization: Bearer {{tenantAdminToken}}`.
2. **Fetch Frontend App Bootstrap Payload:**
   - `GET /api/v1/bootstrap` (supports `If-None-Match` / `ETag`).
   - Confirm `settingResolved` contains `billing.arrears.monthlyPaid.feeHeadId`, `billing.vat`, `branches`, `billingEntities`, `vehicleCategories`, and `permissions`.
3. **Verify Access, Policies, Settings & Active Billing Rules:**
   - `GET /api/v1/access/me`
   - `GET /api/v1/permissions/me`
   - `GET /api/v1/settings/resolved`
   - `GET /api/v1/billing-rules/active?fiscalYear=2083/84`
4. ***(Optional)* Sync Vehicles from TQMS into the New Tenant:**
   - `GET /api/v1/tqms/stream_sync/100/8` (SSE/NDJSON streaming sync matching `integrations.tqms.SanghBranch`).

---

## 4. Critical Validation Rules & Pitfalls

1. **Globally Unique `sanghCode`:** `SettingResource.sanghCode` cannot be empty, `null`, or duplicated across any tenant (`409 Conflict`). It prefixes every generated `memberNumber` (`{{SANGH_CODE}}-{{BRANCH_CODE}}-{{SEQ}}`).
2. **Strict `BranchResource` Rules:**
   - `billingEntityIds` **cannot be null or empty (`[]`)** on create or update (`400 Bad Request`).
   - Both `code` and `name` are checked for uniqueness within the tenant across both cache and PostgreSQL (`409 Conflict`).
3. **Tenant-Scoped Unique User Emails:** Creating or updating a `UserResource` with an email already used in the same tenant returns `409 Conflict`.
4. **Valid `pdfTemplate` & JPEG Logo:** Missing `branding.organizationName`, `officeAddress`, or `receiptTitle`, or passing corrupted / non-JPEG `logoBase64`, fails validation (`400`) and prevents partial tenant writes.
5. **Dual Role Policy Requirement:** `permissions` in `POST /api/v1/platform/tenants/admin` must include at least one `ACTIVE` `"Admin"` policy; after creation, any new staff user needs both the tenant role policy (`PermissionResource` v1.0) and per-user branch scope.
6. **Fiscal Year Format:** Use short format `"2083/84"` for `fiscalYear` on `BillingRuleResource`, `BillResource`, and `arrears.monthlyPaid.fiscalYear`, and expanded format `"2083/2084"` in `settings.fiscalYear.activeFiscalYears` and `fiscal-year-management.fiscalYears[].name`.
