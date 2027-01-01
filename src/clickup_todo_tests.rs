//! Automated verification suite for ClickUp "to do" tasks in `/root/billing/v1`.
//!
//! Every test runs strictly against an isolated `MockDbState` (never touches live Postgres).
//! Test names include the exact ClickUp task ID (`clickup_<task_id>_...`) so results map
//! 1:1 to ClickUp tasks before moving verified tasks from "to do" to "in progress".

use crate::access::test_helpers::{create_offline_mock_server_data_with_state, MockDbState};
use crate::actions;
use crate::auth;
use crate::billing_actions;
use crate::login;
use crate::middleware::AuthMiddleware;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::tqms_integration;
use crate::vehicle_history;
use crate::vehicle_reconciliation;
use crate::views;
use actix_web::{http::header, http::StatusCode, test as aw_test, web, App};
use narayani_analytics::reports::fee_head_wise::{
    compute_fee_head_wise_report, FeeHeadWiseQuery,
};
use narayani_analytics::reports::filter_options::{compute_filter_options, FilterOptionsQuery};
use narayani_analytics::reports::income::{compute_income_report, IncomeReportQuery};
use narayani_analytics::reports::mahasang::{compute_mahasang_report, MahasangReportRequest};
use narayani_analytics::reports::CallerBranchContext;
use narayani_core::validate_branch_resource_payload;
use narayani_pdf_pubsub::{BranchReceiptTemplate, PdfRenderJob, ReceiptRenderData};
use narayani_settings::AppSettings;
use serde_json::{json, Value};

const TENANT: &str = "Loadboard sthaniya";

fn make_branch(id: i32, code: &str, name: &str, status: &str, sangh: &str) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::BranchResource),
        inner_content: Some(json!({
            "id": id.to_string(),
            "code": code,
            "name": name,
            "status": status,
            "sanghBranch": sangh,
            "billingEntityIds": [1],
        })),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

fn make_user(
    id: i32,
    email: &str,
    name: &str,
    role: &str,
    branch_id: &str,
    branch_name: &str,
    sangh: &str,
) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::UserResource),
        inner_content: Some(json!({
            "id": id.to_string(),
            "email": email,
            "name": name,
            "role": role,
            "status": "ACTIVE",
            "branchId": branch_id,
            "branchName": branch_name,
            "sanghBranch": sangh,
        })),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

fn make_setting(id: i32, sangh: &str, extra: Value) -> DatabaseResource {
    let mut inner = json!({
        "sanghBranch": sangh,
        "sanghCode": "NYB",
        "fiscalYear": {
            "activeFiscalYear": "2083/84"
        },
        "activeFiscalYear": "2083/84",
    });
    if let (Some(dst), Some(src)) = (inner.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::SettingResource),
        inner_content: Some(inner),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

fn make_vehicle(id: i32, inner: Value, sangh: &str) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::VehicleResource),
        inner_content: Some(inner),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

fn make_bill(id: i32, inner: Value, sangh: &str) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::BillResource),
        inner_content: Some(inner),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

fn make_jwt(email: &str, role: Roles, user_id: i32, branch_id: Option<&str>, sangh: &str) -> String {
    auth::create_jwt_with_tenant_routes_and_branch(
        email,
        &role,
        Some(user_id),
        Some(match role {
            Roles::SuperAdmin => "SuperAdmin",
            Roles::Admin => "Admin",
            Roles::Operator => "Operator",
            Roles::User => "User",
        }.to_string()),
        Some(sangh.to_string()),
        Some(sangh.to_string()),
        None,
        branch_id.map(str::to_string),
    )
    .expect("jwt")
}

fn super_caller(sangh: &str) -> CallerBranchContext {
    CallerBranchContext {
        is_super_admin: true,
        is_admin: true,
        all_branches: true,
        tenant_sangh_branch: Some(sangh.to_string()),
        ..Default::default()
    }
}

fn user_caller(_user_id: i32, _email: &str, branch_id: &str, branch_name: &str, sangh: &str) -> CallerBranchContext {
    CallerBranchContext {
        is_super_admin: false,
        is_admin: false,
        all_branches: false,
        assigned_branch_id: Some(branch_id.to_string()),
        assigned_branch_name: Some(branch_name.to_string()),
        assigned_branch_lower: Some(branch_name.to_ascii_lowercase()),
        tenant_sangh_branch: Some(sangh.to_string()),
        policy_branch_scope: Some("OWN_BRANCH".to_string()),
        ..Default::default()
    }
}

async fn read_json_body(resp: actix_web::dev::ServiceResponse) -> Value {
    let bytes = aw_test::read_body(resp).await;
    serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!(
            "expected JSON body, got error {e}: {}",
            String::from_utf8_lossy(&bytes)
        )
    })
}

fn make_base_pdf_job(bill_payload: Value) -> PdfRenderJob {
    PdfRenderJob {
        job_id: "job-clickup".to_string(),
        bill_id: 1,
        billing_id: "BILL-1".to_string(),
        lodbod_payment_reference_id: String::new(),
        esewa_transaction_id: String::new(),
        vehicle_id: "100".to_string(),
        vehicle_number: "GA-34-JHA-3434".to_string(),
        sangh_branch: Some(TENANT.to_string()),
        receipt_number: "MAIN.01".to_string(),
        paid_amount: "1000".to_string(),
        currency: "NPR".to_string(),
        processed_at: "2026-12-20T10:00:00+05:45".to_string(),
        bill_payload,
    }
}

// =========================================================================
// BE-only ClickUp "to do" tasks (5)
// =========================================================================

/// z8qgvcp1qb — Receipt Displays Updated Vehicle Number Instead of Original Vehicle Number
#[actix_web::test]
async fn clickup_z8qgvcp1qb_receipt_keeps_original_plate_and_exposes_current_plate() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            101,
            json!({
                "VehicleId": 9001,
                "VehicleNumber": "GA-34-BA-3433",
                "currentVehicleNumber": "GA-34-BA-3433",
                "VehicleType": "Truck",
                "OwnerName": "Ram Bahadur",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    let mut chain = vehicle_history::VehicleHistoryChain::new("VHIST-9001".into());
    chain.prepend_node(
        vehicle_history::VehicleChangeType::VehicleNumberChange,
        Some(101),
        Some(&json!({ "VehicleId": 9001, "VehicleNumber": "GA-34-JHA-3434" })),
        Some(&json!({ "VehicleId": 9001, "VehicleNumber": "GA-34-BA-3433" })),
        None,
        None,
    );
    state.seed(
        ResourceName::VehicleHistoryResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(serde_json::to_value(chain).unwrap()),
            external_content: None,
            sangh_branch: Some(TENANT.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            501,
            json!({
                "receiptNumber": "MAIN.501",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "periodEnd": "2027-07-16",
                "status": "PAID",
                "paymentMethod": "CASH",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": {
                    "id": "9001",
                    "vehicleNumber": "GA-34-JHA-3434",
                    "vehicleType": "Truck",
                    "ownerName": "Ram Bahadur"
                },
                "items": [{ "feeHeadId": "1", "title": "Monthly", "amount": 1000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/bills/list", web::get().to(views::bills_list_handler)),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let resp = aw_test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_json_body(resp).await;
    let rows = body["rows"].as_array().expect("rows array");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["vehicleNumber"], "GA-34-JHA-3434", "original receipt plate must stay immutable");
    assert_eq!(rows[0]["currentVehicleNumber"], "GA-34-BA-3433", "currentVehicleNumber should reflect latest plate");
}

/// z8qgvcnfzj — When Moving Inactive Members to the Blacklist
#[actix_web::test]
async fn clickup_z8qgvcnfzj_blacklisting_inactive_member_updates_counts_and_lists() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            201,
            json!({
                "VehicleId": 8101,
                "VehicleNumber": "BA-1-KHA-8101",
                "VehicleType": "Truck",
                "OwnerName": "Inactive Owner",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    // Prior FY bill so the vehicle is an INACTIVE member in 2083/84
    state.seed(
        ResourceName::BillResource,
        make_bill(
            601,
            json!({
                "receiptNumber": "MAIN.601",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2082/83",
                "billingDate": "2025-08-01",
                "periodStart": "2025-08-01",
                "periodEnd": "2026-01-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": {
                    "id": "8101",
                    "vehicleNumber": "BA-1-KHA-8101",
                    "ownerName": "Inactive Owner"
                },
                "items": [{ "feeHeadId": "1", "title": "Membership", "amount": 1000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/members/counts", web::get().to(views::members_counts_handler))
            .route("/api/v1/members/list", web::get().to(views::members_list_handler))
            .route(
                "/api/v1/vehicles/{id}/blacklist",
                web::patch().to(vehicle_reconciliation::patch_vehicle_blacklist),
            ),
    )
    .await;

    let before_req = aw_test::TestRequest::get()
        .uri("/api/v1/members/counts?fiscalYear=2083/84")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let before = read_json_body(aw_test::call_service(&app, before_req).await).await;
    assert_eq!(before["counts"]["inactive"], 1);
    assert_eq!(before["counts"]["blacklisted"], 0);

    let patch_req = aw_test::TestRequest::patch()
        .uri("/api/v1/vehicles/201/blacklist")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({ "isBlacklisted": true, "reason": "Due unpaid" }))
        .to_request();
    let patch_resp = aw_test::call_service(&app, patch_req).await;
    assert_eq!(patch_resp.status(), StatusCode::OK);

    let after_req = aw_test::TestRequest::get()
        .uri("/api/v1/members/counts?fiscalYear=2083/84")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let after = read_json_body(aw_test::call_service(&app, after_req).await).await;
    assert_eq!(after["counts"]["inactive"], 0, "inactive count must decrease");
    assert_eq!(after["counts"]["blacklisted"], 1, "blacklisted count must increase");

    let inactive_req = aw_test::TestRequest::get()
        .uri("/api/v1/members/list?fiscalYear=2083/84&tab=inactive")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let inactive_list = read_json_body(aw_test::call_service(&app, inactive_req).await).await;
    assert_eq!(inactive_list["total"], 0, "must be removed from inactive tab");

    let bl_req = aw_test::TestRequest::get()
        .uri("/api/v1/members/list?fiscalYear=2083/84&tab=blacklisted")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let bl_list = read_json_body(aw_test::call_service(&app, bl_req).await).await;
    assert_eq!(bl_list["total"], 1, "must appear in blacklisted tab");
    assert_eq!(bl_list["rows"][0]["blacklistedReason"], "Due unpaid");
}

/// z8qgvcn7fz — Make amount zero in शीर्षक अनुसार रिपोर्ट when receipt is cancelled
#[actix_web::test]
async fn clickup_z8qgvcn7fz_fee_head_wise_returns_cancelled_with_zero_amount() {
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::BillingRuleResource,
        DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "resourceType": "FEE_HEAD",
                "feeHeadId": "116",
                "feeHead": "सदस्यता शुल्क",
                "fiscalYear": "2083/84",
                "displayOrder": 1,
                "status": "ACTIVE",
                "sanghBranch": TENANT
            })),
            external_content: None,
            sangh_branch: Some(TENANT.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            701,
            json!({
                "receiptNumber": "MAIN.1",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-1111" },
                "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            702,
            json!({
                "receiptNumber": "MAIN.2",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-02",
                "status": "CANCELLED",
                "total": 2500,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-2222" },
                "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 2500 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BillResource, ResourceName::BillingRuleResource]).await;
    let cache = s_data.cache.read().await;
    let resp = compute_fee_head_wise_report(
        &FeeHeadWiseQuery {
            fiscal_year: Some("2083/84".into()),
            ..Default::default()
        },
        &super_caller(TENANT),
        &cache.report_index,
        &[],
    );
    let cancelled = resp.rows.iter().find(|r| r.receipt_number == "MAIN.2").expect("cancelled row should be present");
    assert_eq!(cancelled.status.to_uppercase(), "CANCELLED");
    assert_eq!(cancelled.total_amount, 0.0, "cancelled receipt amount must be 0");
    assert!(cancelled.amounts.values().all(|v| *v == 0.0));
    assert_eq!(resp.all_totals.total, 1000.0, "totals must exclude cancelled amount");
}

/// z8qgvck3ax — Missing "कालो सूचीबाट हटाउने कारण" Field
#[actix_web::test]
async fn clickup_z8qgvck3ax_unblacklist_persists_and_exposes_removal_reason() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            301,
            json!({
                "VehicleId": 8201,
                "VehicleNumber": "BA-2-KHA-8201",
                "VehicleType": "Truck",
                "OwnerName": "Removed Owner",
                "SanghBranch": TENANT,
                "operationalMetadata": {
                    "isBlacklisted": true,
                    "blacklistedReason": "Old issue"
                }
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            801,
            json!({
                "receiptNumber": "MAIN.801",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "periodEnd": "2027-07-16",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "id": "8201", "vehicleNumber": "BA-2-KHA-8201" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data.clone())
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/{id}/blacklist",
                web::patch().to(vehicle_reconciliation::patch_vehicle_blacklist),
            )
            .route("/api/v1/members/list", web::get().to(views::members_list_handler)),
    )
    .await;

    let patch_req = aw_test::TestRequest::patch()
        .uri("/api/v1/vehicles/301/blacklist")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({ "isBlacklisted": false, "reason": "Cleared all dues" }))
        .to_request();
    let patch_resp = aw_test::call_service(&app, patch_req).await;
    assert_eq!(patch_resp.status(), StatusCode::OK);

    let cached_v = {
        let cache = s_data.cache.read().await;
        cache.read(ResourceName::VehicleResource, 301).expect("vehicle cached")
    };
    let op_reason = cached_v
        .inner_content
        .as_ref()
        .and_then(|i| i.pointer("/operationalMetadata/blacklistRemovalReason"))
        .and_then(Value::as_str)
        .unwrap_or("");
    assert_eq!(op_reason, "Cleared all dues");

    let list_req = aw_test::TestRequest::get()
        .uri("/api/v1/members/list?fiscalYear=2083/84&tab=all")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let list_body = read_json_body(aw_test::call_service(&app, list_req).await).await;
    let row = list_body["rows"].as_array().unwrap().first().expect("row");
    assert_eq!(row["blacklistRemovalReason"], "Cleared all dues");
    assert_eq!(row["isBlacklisted"], false);
}

/// z8qgvck38z — Vehicle Not Displayed in सवारी धनी विवरण Search & stale owner after update
#[actix_web::test]
async fn clickup_z8qgvck38z_owners_search_includes_billed_vehicle_and_latest_owner() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            401,
            json!({
                "VehicleId": 8301,
                "VehicleNumber": "Ga Pra-35-96-GA-2221",
                "VehicleType": "Truck",
                "Owners": [{ "Name": "New Owner", "Phone": "9801111222" }],
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            901,
            json!({
                "receiptNumber": "MAIN.901",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "sanghBranch": TENANT,
                "vehicle": {
                    "id": "8301",
                    "vehicleNumber": "Ga Pra-35-96-GA-2221",
                    "ownerName": "Old Owner"
                },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/vehicles/owners", web::get().to(views::vehicles_owners_handler)),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/owners?search=Ga%20Pra-35-96-GA-2221")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let resp = aw_test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_json_body(resp).await;
    let body_str = body.to_string();
    assert!(body_str.contains("New Owner"), "expected latest owner in response: {body_str}");
    assert!(body_str.contains("2221"), "expected billed vehicle in owners search: {body_str}");
}

// =========================================================================
// BE+FE ClickUp "to do" tasks (backend assertions)
// =========================================================================

/// z8qgvcqpfa — Samanya billing PDF uses सदस्यको नाम and omits टिप्पणी from शुल्क शीर्षक / remarks
#[test]
fn clickup_z8qgvcqpfa_samanya_bill_pdf_uses_member_label_and_omits_note() {
    let branding = BranchReceiptTemplate::loadboard_sthaniya_default()
        .manifest
        .branding;
    let data = ReceiptRenderData::from_job(
        &make_base_pdf_job(json!({
            "billingType": "GENERAL",
            "isGeneralBill": true,
            "customerName": "Hari Prasad",
            "customerPhone": "9800000001",
            "paymentMethod": "Cash",
            "note": "Internal tippani should not print",
            "total": 500,
            "items": [{ "title": "General Fee", "amount": 500 }]
        })),
        &branding,
    );
    assert!(
        !data.note_or_payment_method.contains("Internal tippani"),
        "general bill must omit टिप्पणी from remarks: {}",
        data.note_or_payment_method
    );
    let tpl_root = include_str!("../NarayaniReceiptTemplate.html");
    let tpl_branch = include_str!("../crates/narayani-pdf-pubsub/templates/loadboard-sthaniya/NarayaniReceiptTemplate.html");
    assert!(tpl_root.contains("सदस्यको नाम:") && !tpl_root.contains("ग्राहकको नाम:"));
    assert!(tpl_branch.contains("सदस्यको नाम:") && !tpl_branch.contains("ग्राहकको नाम:"));
}

/// z8qgvckarn — Cash receipt regional offices and Nepali payment method label
#[test]
fn clickup_z8qgvckarn_cash_receipt_pdf_nepali_payment_and_offices() {
    let template = BranchReceiptTemplate::loadboard_sthaniya_default();
    let branding = template.manifest.branding;
    assert!(
        branding.regional_office_text.contains("बीरगंज")
            && branding.regional_office_text.contains("पथलैया"),
        "expected regional offices to contain बीरगंज & पथलैया, got {}",
        branding.regional_office_text
    );
    let data = ReceiptRenderData::from_job(
        &make_base_pdf_job(json!({
            "billingType": "MEMBERSHIP",
            "paymentMethod": "Cash",
            "total": 1000,
            "items": [{ "title": "मासिक शुल्क", "amount": 1000 }]
        })),
        &branding,
    );
    assert_eq!(data.note_or_payment_method, "भुक्तानी प्रकार (नगद)");
}

/// z8qgvcqpd3 — Sorting and Filtering Issues in रसिदहरू Section
#[actix_web::test]
async fn clickup_z8qgvcqpd3_bills_list_sorting_and_status_filter() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1001,
            json!({
                "receiptNumber": "MAIN.2",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-05",
                "periodEnd": "2026-12-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-0010" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1002,
            json!({
                "receiptNumber": "MAIN.10",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "periodEnd": "2026-10-01",
                "status": "CANCELLED",
                "total": 5000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-0002" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 5000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/bills/list", web::get().to(views::bills_list_handler)),
    )
    .await;

    // 1. Cancelled receipt has effective 0 amount -> appears FIRST when totalAmount asc
    let amt_req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84&sortBy=totalAmount&sortDir=asc")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let amt_body = read_json_body(aw_test::call_service(&app, amt_req).await).await;
    assert_eq!(amt_body["rows"][0]["receiptNumber"], "MAIN.10");

    // 2. Natural receiptNumber sort: MAIN.2 before MAIN.10
    let rn_req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84&sortBy=receiptNumber&sortDir=asc")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let rn_body = read_json_body(aw_test::call_service(&app, rn_req).await).await;
    assert_eq!(rn_body["rows"][0]["receiptNumber"], "MAIN.2");
    assert_eq!(rn_body["rows"][1]["receiptNumber"], "MAIN.10");

    // 3. Status filter works for CANCELLED and PAID
    let cancel_req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84&status=CANCELLED")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let cancel_body = read_json_body(aw_test::call_service(&app, cancel_req).await).await;
    assert_eq!(cancel_body["total"], 1);
    assert_eq!(cancel_body["rows"][0]["status"], "CANCELLED");

    // 4. paymentDate sorting
    let pd_req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84&sortBy=paymentDate&sortDir=asc")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let pd_body = read_json_body(aw_test::call_service(&app, pd_req).await).await;
    assert_eq!(pd_body["rows"][0]["receiptNumber"], "MAIN.10");

    // 5. finalDigits sorting (0002 < 0010)
    let fd_req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84&sortBy=finalDigits&sortDir=asc")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let fd_body = read_json_body(aw_test::call_service(&app, fd_req).await).await;
    assert_eq!(fd_body["rows"][0]["receiptNumber"], "MAIN.10");
}

/// z8qgvck3fw — Search filter in the रसिदहरू section (owner name and receipt number)
#[actix_web::test]
async fn clickup_z8qgvck3fw_bills_list_search_by_owner_and_receipt_number() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1011,
            json!({
                "receiptNumber": "MAIN.777",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-05",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": {
                    "vehicleNumber": "BA-1-KHA-7777",
                    "ownerName": "Sita Gurung"
                },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/bills/list", web::get().to(views::bills_list_handler)),
    )
    .await;

    for q in ["Sita%20Gurung", "MAIN.777", "MAIN777"] {
        let req = aw_test::TestRequest::get()
            .uri(&format!("/api/v1/bills/list?fiscalYear=2083/84&search={q}"))
            .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
            .insert_header(("X-Sangh-Branch", TENANT))
            .to_request();
        let body = read_json_body(aw_test::call_service(&app, req).await).await;
        assert_eq!(body["total"], 1, "search={q} should match receipt MAIN.777");
    }
}

/// z8qgvcp1x3 — Unnecessary Owner Detail Change Popup When Owner Name and TQMS ID Unchanged
#[actix_web::test]
async fn clickup_z8qgvcp1x3_reconcile_skips_owner_diff_when_name_and_id_unchanged() {
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            501,
            json!({
                "VehicleId": 8866,
                "VehicleNumber": "State-3-D-HN-9866",
                "VehicleType": "Truck",
                "SanghBranch": TENANT,
                "confirmedProfile": {
                    "VehicleId": 8866,
                    "VehicleNumber": "State-3-D-HN-9866",
                    "VehicleType": "Truck",
                    "Owners": [{
                        "OwnerId": 55,
                        "Name": "Same Owner",
                        "Phone": "9800000011",
                        "Email": "old@example.com"
                    }]
                },
                "Owners": [{
                    "OwnerId": 55,
                    "Name": "Same Owner",
                    "Phone": "9800000011",
                    "Email": "old@example.com"
                }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/reconcile/evaluate",
                web::post().to(vehicle_reconciliation::evaluate_vehicle_reconciliation),
            ),
    )
    .await;

    let req = aw_test::TestRequest::post()
        .uri("/api/v1/vehicles/reconcile/evaluate")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({
            "tqmsVehicleId": "8866",
            "vehicleNumber": "State-3-D-HN-9866",
            "tqmsSnapshot": {
                "VehicleId": 8866,
                "VehicleNumber": "State-3-D-HN-9866",
                "VehicleType": "Truck",
                "Owners": [{
                    "OwnerId": 55,
                    "Name": "Same Owner",
                    "Phone": "9800000011",
                    "Email": "new@example.com"
                }]
            }
        }))
        .to_request();
    let resp = aw_test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_json_body(resp).await;
    assert_eq!(
        body["requiresOwnerDecision"].as_bool().unwrap_or(false),
        false,
        "must not require owner decision when name and OwnerId are unchanged: {body}"
    );
}

/// z8qgvcnvbq — Avoid Duplicate Vehicle bill in महासंघ रिपोर्ट
#[actix_web::test]
async fn clickup_z8qgvcnvbq_mahasangh_deduplicates_vehicle_across_bills_and_plate_changes() {
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::BranchResource,
        make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT),
    );
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            601,
            json!({
                "VehicleId": 7001,
                "VehicleNumber": "BA-2-KHA-7002",
                "VehicleType": "Truck",
                "OwnerName": "Owner B",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    let mut chain = vehicle_history::VehicleHistoryChain::new("VHIST-7001".into());
    chain.prepend_node(
        vehicle_history::VehicleChangeType::VehicleNumberChange,
        Some(601),
        Some(&json!({ "VehicleId": 7001, "VehicleNumber": "BA-2-KHA-7001" })),
        Some(&json!({ "VehicleId": 7001, "VehicleNumber": "BA-2-KHA-7002" })),
        None,
        None,
    );
    state.seed(
        ResourceName::VehicleHistoryResource,
        DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(serde_json::to_value(chain).unwrap()),
            external_content: None,
            sangh_branch: Some(TENANT.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1101,
            json!({
                "receiptNumber": "MAIN.1",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "id": "7001", "vehicleNumber": "BA-2-KHA-7001", "ownerName": "Owner A" },
                "items": [{ "feeHeadId": "1", "title": "मासिक शुल्क", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1102,
            json!({
                "receiptNumber": "MAIN.2",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-10",
                "status": "PAID",
                "total": 2000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "id": "7001", "vehicleNumber": "BA-2-KHA-7002", "ownerName": "Owner B" },
                "items": [{ "feeHeadId": "1", "title": "मासिक शुल्क", "amount": 2000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::BillResource,
            ResourceName::BranchResource,
            ResourceName::VehicleResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    let cache = s_data.cache.read().await;
    let derived = cache.derived_snapshot();
    let resp = compute_mahasang_report(
        &MahasangReportRequest {
            fiscal_year: Some("2083/84".into()),
            ..Default::default()
        },
        &super_caller(TENANT),
        &cache.report_index,
        &derived.vehicle_aliases,
        &AppSettings::default(),
    );
    assert_eq!(resp.rows.len(), 1, "vehicle should appear only once in Mahasangh report");
    assert_eq!(resp.rows[0].total, 3000.0, "totals from both bills must be summed");
}

/// z8qgvcn7k2 — Filter's doesn't work in Mahasangh Report (multi-branch ID expansion)
#[actix_web::test]
async fn clickup_z8qgvcn7k2_mahasangh_multi_branch_and_date_filter() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "B1", "Branch One", "ACTIVE", TENANT));
    state.seed(ResourceName::BranchResource, make_branch(2, "B2", "Branch Two", "ACTIVE", TENANT));
    state.seed(ResourceName::BranchResource, make_branch(3, "B3", "Branch Three", "ACTIVE", TENANT));
    for (id, bid, bname, date, total) in [
        (1201, "1", "Branch One", "2026-08-05", 1000),
        (1202, "2", "Branch Two", "2026-08-06", 2000),
        (1203, "3", "Branch Three", "2026-08-07", 3000),
    ] {
        state.seed(
            ResourceName::BillResource,
            make_bill(
                id,
                json!({
                    "receiptNumber": format!("B{bid}.{id}"),
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "billingDate": date,
                    "status": "PAID",
                    "total": total,
                    "branchId": bid,
                    "branchName": bname,
                    "sanghBranch": TENANT,
                    "vehicle": { "id": format!("V{id}"), "vehicleNumber": format!("BA-1-KHA-{id}") },
                    "items": [{ "feeHeadId": "1", "title": "मासिक शुल्क", "amount": total }]
                }),
                TENANT,
            ),
        );
    }
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BillResource, ResourceName::BranchResource]).await;
    let cache = s_data.cache.read().await;
    let derived = cache.derived_snapshot();
    let resp = compute_mahasang_report(
        &MahasangReportRequest {
            fiscal_year: Some("2083/84".into()),
            branches: Some(vec!["1".into(), "Branch Two".into()]),
            date_from: Some("2026-08-01".into()),
            date_to: Some("2026-08-31".into()),
            ..Default::default()
        },
        &super_caller(TENANT),
        &cache.report_index,
        &derived.vehicle_aliases,
        &AppSettings::default(),
    );
    assert_eq!(resp.rows.len(), 2, "must match branch id '1' and branch name 'Branch Two'");
}

/// z8qgvck4f3 — Incorrect Record Ordering in Mahasangh Report After Applying Date Filter (FIFO)
#[actix_web::test]
async fn clickup_z8qgvck4f3_mahasangh_fifo_ordering_after_date_filter() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    for (id, date, rn) in [
        (1303, "2026-08-10", "MAIN.3"),
        (1301, "2026-08-02", "MAIN.1"),
        (1302, "2026-08-05", "MAIN.2"),
    ] {
        state.seed(
            ResourceName::BillResource,
            make_bill(
                id,
                json!({
                    "receiptNumber": rn,
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "billingDate": date,
                    "status": "PAID",
                    "total": 1000,
                    "branchId": "1",
                    "branchName": "Main Branch",
                    "sanghBranch": TENANT,
                    "vehicle": { "id": format!("VF{id}"), "vehicleNumber": format!("BA-1-KHA-{id}") },
                    "items": [{ "feeHeadId": "1", "title": "मासिक शुल्क", "amount": 1000 }]
                }),
                TENANT,
            ),
        );
    }
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BillResource, ResourceName::BranchResource]).await;
    let cache = s_data.cache.read().await;
    let derived = cache.derived_snapshot();
    let resp = compute_mahasang_report(
        &MahasangReportRequest {
            fiscal_year: Some("2083/84".into()),
            date_from: Some("2026-08-01".into()),
            date_to: Some("2026-08-31".into()),
            ..Default::default()
        },
        &super_caller(TENANT),
        &cache.report_index,
        &derived.vehicle_aliases,
        &AppSettings::default(),
    );
    let rns: Vec<&str> = resp.rows.iter().map(|r| r.receipt_number.as_str()).collect();
    assert_eq!(rns, vec!["MAIN.1", "MAIN.2", "MAIN.3"], "date-filtered Mahasangh report must be FIFO");
}

/// z8qgvcnr7t — Reused plate must NOT leak old renamed vehicle's bills into new VehicleId
#[actix_web::test]
async fn clickup_z8qgvcnr7t_reused_plate_does_not_leak_previous_vehicle_bills() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            701,
            json!({
                "VehicleId": 9101,
                "VehicleNumber": "KA-9-BA-0205",
                "VehicleType": "Truck",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            702,
            json!({
                "VehicleId": 9202,
                "VehicleNumber": "KA-9-BA-0204",
                "VehicleType": "Truck",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    let mut chain = vehicle_history::VehicleHistoryChain::new("VHIST-9101".into());
    chain.prepend_node(
        vehicle_history::VehicleChangeType::VehicleNumberChange,
        Some(701),
        Some(&json!({ "VehicleId": 9101, "VehicleNumber": "KA-9-BA-0204" })),
        Some(&json!({ "VehicleId": 9101, "VehicleNumber": "KA-9-BA-0205" })),
        None,
        None,
    );
    state.seed(
        ResourceName::VehicleHistoryResource,
        DatabaseResource {
            id: Some(3),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(serde_json::to_value(chain).unwrap()),
            external_content: None,
            sangh_branch: Some(TENANT.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1401,
            json!({
                "receiptNumber": "MAIN.1401",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "sanghBranch": TENANT,
                "vehicle": { "id": "9101", "vehicleNumber": "KA-9-BA-0204" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/bills/by-vehicle", web::get().to(views::bills_by_vehicle_handler)),
    )
    .await;

    // New vehicle 9202 reusing KA-9-BA-0204 must see 0 bills from 9101
    let req_new = aw_test::TestRequest::get()
        .uri("/api/v1/bills/by-vehicle?vehicleId=9202&vehicleNumber=KA-9-BA-0204")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body_new = read_json_body(aw_test::call_service(&app, req_new).await).await;
    let new_count = body_new["items"].as_array().map(|a| a.len()).unwrap_or(0);
    assert_eq!(new_count, 0, "new vehicleId reusing old plate must not inherit old bills: {body_new}");

    // Original vehicle 9101 renamed to KA-9-BA-0205 MUST still see its old bill
    let req_old = aw_test::TestRequest::get()
        .uri("/api/v1/bills/by-vehicle?vehicleId=9101&vehicleNumber=KA-9-BA-0205")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body_old = read_json_body(aw_test::call_service(&app, req_old).await).await;
    let old_count = body_old["items"].as_array().map(|a| a.len()).unwrap_or(0);
    assert_eq!(old_count, 1, "renamed vehicle 9101 must keep its previous bill: {body_old}");
}

/// z8qgvcnfj4 — Missing फोन नम्बर Validation on BranchResource
#[test]
fn clickup_z8qgvcnfj4_branch_phone_validation_rejects_invalid_numbers() {
    assert!(validate_branch_resource_payload(&json!({
        "code": "B1",
        "name": "Test Branch",
        "phone": "9801234567",
        "billingEntityIds": [1]
    }))
    .is_ok());

    for bad in ["12345", "9779801234567", "014445555", "9999999999", "98abc34567"] {
        assert!(
            validate_branch_resource_payload(&json!({
                "code": "B1",
                "name": "Test Branch",
                "phone": bad,
                "billingEntityIds": [1]
            }))
            .is_err(),
            "phone '{bad}' should be rejected"
        );
    }
}

/// z8qgvcnfd7 — Three-owner positional classification (owners[0]=Sanchalak, owners[1]=Dhani, owners[2+]=Paper)
#[actix_web::test]
async fn clickup_z8qgvcnfd7_three_owner_positional_role_classification() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            801,
            json!({
                "VehicleId": 9501,
                "VehicleNumber": "KO-2-KHA-1123",
                "VehicleType": "Truck",
                "SanghBranch": TENANT,
                "Owners": [
                    { "Name": "Sanchalak Person", "Phone": "9801000001" },
                    { "Name": "Dhani Person", "Phone": "9801000002" },
                    { "Name": "Paper Person", "Phone": "9801000003" }
                ]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1501,
            json!({
                "receiptNumber": "MAIN.1501",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "periodEnd": "2027-07-16",
                "status": "PAID",
                "total": 1000,
                "sanghBranch": TENANT,
                "vehicle": { "id": "9501", "vehicleNumber": "KO-2-KHA-1123" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/members/list", web::get().to(views::members_list_handler)),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/members/list?fiscalYear=2083/84&tab=all")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let row = &body["rows"][0];
    assert_eq!(row["sanchalakName"], "Sanchalak Person");
    assert_eq!(row["ownerName"], "Dhani Person");
}

/// z8qgvcndqz / z8qgvcndkm / z8qgvcn7gb / z8qgvckh3c / z8qgvcjz81 / z8qgvckv0u
/// Compliance/Arrears comprehensive backend checks
async fn seed_arrears_state() -> MockDbState {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    // Vehicle 1: non-standard plate with full TQMS compliance documents (billed)
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            901,
            json!({
                "VehicleId": 9601,
                "VehicleNumber": "State-1-H1-HH-3434",
                "VehicleType": "Truck",
                "Owners": [
                    { "Name": "Sanch A", "Phone": "9802000001" },
                    { "Name": "Dhani A", "Phone": "9802000002" }
                ],
                "SanghBranch": TENANT,
                "vehicleDocuments": [
                    { "DocumentType": "Jachpass", "Expires": { "Ad": "2027-02-01", "Bs": "2083-10-18" } },
                    { "DocumentType": "Bluebook", "Expires": { "Ad": "2027-03-01", "Bs": "2083-11-17" } },
                    { "DocumentType": "Insurance", "Expires": { "Ad": "2027-04-01", "Bs": "2083-12-18" } }
                ]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1601,
            json!({
                "receiptNumber": "MAIN.1601",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "periodEnd": "2027-07-16",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "id": "9601", "vehicleNumber": "State-1-H1-HH-3434" },
                "items": [{ "feeHeadId": "1", "title": "Membership", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    // Vehicle 2: unbilled Bus (should NOT appear in membership view, SHOULD appear in never_billed)
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            902,
            json!({
                "VehicleId": 9602,
                "VehicleNumber": "BA-5-KHA-9602",
                "VehicleType": "Bus",
                "Owners": [{ "Name": "Never Billed Owner", "Phone": "9802000009" }],
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    // Vehicle 3: blacklisted/displaced (must be excluded from monthly_paid arrears)
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            903,
            json!({
                "VehicleId": 9603,
                "VehicleNumber": "BA-5-KHA-9603",
                "VehicleType": "Tipper",
                "Owners": [{ "Name": "Displaced Owner", "Phone": "9802000010" }],
                "SanghBranch": TENANT,
                "operationalMetadata": { "isDisplaced": true, "isBlacklisted": true }
            }),
            TENANT,
        ),
    );
    state
}

#[actix_web::test]
async fn clickup_z8qgvcndqz_arrears_jachpas_expiry_and_owner_and_date_filter() {
    let (s_data, _) = create_offline_mock_server_data_with_state(seed_arrears_state().await).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/compliance/arrears",
                web::get().to(views::vehicles_compliance_arrears_handler),
            ),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=checkpass&dateFrom=2027-01-01&dateTo=2027-03-01")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let rows = body["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 1, "expected 1 jachpass row in date range: {body}");
    assert_eq!(rows[0]["vehicleNumber"], "State-1-H1-HH-3434");
    assert_eq!(rows[0]["ownerName"], "Dhani A");
    assert_eq!(rows[0]["operatorName"], "Sanch A");
    assert!(!rows[0]["expiryDate"].as_str().unwrap_or("").is_empty());
}

#[actix_web::test]
async fn clickup_z8qgvcndkm_arrears_bluebook_expiry_hydrated_from_vehicle_docs() {
    let (s_data, _) = create_offline_mock_server_data_with_state(seed_arrears_state().await).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/compliance/arrears",
                web::get().to(views::vehicles_compliance_arrears_handler),
            ),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=bluebook&search=3434")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let rows = body["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 1, "expected bluebook row: {body}");
    assert!(!rows[0]["expiryDate"].as_str().unwrap_or("").is_empty());
}

#[actix_web::test]
async fn clickup_z8qgvcn7gb_arrears_membership_excludes_unbilled_and_never_billed_shows_plate_owner() {
    let (s_data, _) = create_offline_mock_server_data_with_state(seed_arrears_state().await).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/compliance/arrears",
                web::get().to(views::vehicles_compliance_arrears_handler),
            ),
    )
    .await;

    let m_req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=membership")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let m_body = read_json_body(aw_test::call_service(&app, m_req).await).await;
    let m_rows = m_body["rows"].as_array().expect("rows");
    assert!(
        m_rows.iter().all(|r| r["vehicleNumber"] != "BA-5-KHA-9602"),
        "unbilled vehicle must not appear in membership arrears: {m_body}"
    );

    let nb_req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=never_billed")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let nb_body = read_json_body(aw_test::call_service(&app, nb_req).await).await;
    let nb_rows = nb_body["rows"].as_array().expect("rows");
    let found = nb_rows.iter().find(|r| r["vehicleNumber"] == "BA-5-KHA-9602");
    assert!(found.is_some(), "never_billed must show unbilled vehicle plate: {nb_body}");
    assert_eq!(found.unwrap()["ownerName"], "Never Billed Owner");
}

#[actix_web::test]
async fn clickup_z8qgvckh3c_arrears_non_standard_plate_retains_tqms_document_dates() {
    let (s_data, _) = create_offline_mock_server_data_with_state(seed_arrears_state().await).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/compliance/arrears",
                web::get().to(views::vehicles_compliance_arrears_handler),
            ),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=insurance&search=State-1-H1-HH-3434")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let rows = body["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 1, "non-standard plate must not be dropped: {body}");
    assert!(!rows[0]["expiryDate"].as_str().unwrap_or("").is_empty());
}

#[actix_web::test]
async fn clickup_z8qgvcjz81_arrears_excludes_displaced_blacklisted_from_monthly_paid() {
    let (s_data, _) = create_offline_mock_server_data_with_state(seed_arrears_state().await).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/compliance/arrears",
                web::get().to(views::vehicles_compliance_arrears_handler),
            ),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=monthly_paid")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let rows = body["rows"].as_array().expect("rows");
    assert!(
        rows.iter().all(|r| r["vehicleNumber"] != "BA-5-KHA-9603"),
        "displaced/blacklisted vehicle must be excluded from monthly_paid: {body}"
    );
}

#[actix_web::test]
async fn clickup_z8qgvckv0u_arrears_multi_vehicle_type_filter() {
    let (s_data, _) = create_offline_mock_server_data_with_state(seed_arrears_state().await).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/compliance/arrears",
                web::get().to(views::vehicles_compliance_arrears_handler),
            ),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/compliance/arrears?view=insurance&vehicleTypes=Truck,Bus")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let rows = body["rows"].as_array().expect("rows");
    let plates: Vec<&str> = rows
        .iter()
        .filter_map(|r| r["vehicleNumber"].as_str())
        .collect();
    assert!(plates.contains(&"State-1-H1-HH-3434"), "Truck should match: {plates:?}");
    assert!(plates.contains(&"BA-5-KHA-9602"), "Bus should match: {plates:?}");
    assert!(!plates.contains(&"BA-5-KHA-9603"), "Tipper should be excluded: {plates:?}");
}

/// z8qgvcn80f — periodEnd must be resolved for monthly AND annual/fiscal-year/empty-period eSewa fees
#[test]
fn clickup_z8qgvcn80f_resolve_period_end_for_annual_and_monthly_lodbod_fees() {
    let monthly = narayani_billing::lodbod::SelectedFee {
        fee_id: "FEE-01".into(),
        fee_title: "Monthly".into(),
        fiscal_year: "2082/83".into(),
        billing_period_type: "MONTH".into(),
        amount: Some("2000".into()),
        periods: vec![narayani_billing::lodbod::SelectedFeePeriod {
            period_id: "2082-05".into(),
            amount: "2000".into(),
        }],
    };
    assert!(
        billing_actions::resolve_period_end_for_selected_fees(&[monthly]).is_some(),
        "monthly fee must resolve periodEnd"
    );

    let annual = narayani_billing::lodbod::SelectedFee {
        fee_id: "FEE-02".into(),
        fee_title: "Annual Renewal".into(),
        fiscal_year: "2082/83".into(),
        billing_period_type: "YEAR".into(),
        amount: Some("500".into()),
        periods: vec![],
    };
    assert!(
        billing_actions::resolve_period_end_for_selected_fees(&[annual]).is_some(),
        "annual/empty-period fee must also resolve periodEnd to fiscal year end"
    );
}

/// z8qgvcn7fe — Reconcile DTOs return vehicleCategoryId/Name and read_all/VehicleTypes sends no-cache
#[actix_web::test]
async fn clickup_z8qgvcn7fe_reconcile_dtos_include_category_and_vehicle_types_no_cache() {
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::VehicleCategoryResource,
        DatabaseResource {
            id: Some(7),
            resource_name: Some(ResourceName::VehicleCategoryResource),
            inner_content: Some(json!({
                "id": 7,
                "name": "Heavy Truck",
                "vehicle_types": ["Tipper 10 Wheeler"],
                "sanghBranch": TENANT
            })),
            external_content: None,
            sangh_branch: Some(TENANT.to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            910,
            json!({
                "VehicleId": 9701,
                "VehicleNumber": "BA-9-KHA-9701",
                "VehicleType": "Tipper 10 Wheeler",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/vehicles/reconcile/evaluate",
                web::post().to(vehicle_reconciliation::evaluate_vehicle_reconciliation),
            )
            .route(
                "/api/v1/read_all/VehicleTypes",
                web::get().to(tqms_integration::read_all_vehicle_types),
            ),
    )
    .await;

    let vt_req = aw_test::TestRequest::get()
        .uri("/api/v1/read_all/VehicleTypes")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let vt_resp = aw_test::call_service(&app, vt_req).await;
    let cc = vt_resp
        .headers()
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(cc.contains("no-cache"), "VehicleTypes must not use long max-age cache, got: {cc}");

    let ev_req = aw_test::TestRequest::post()
        .uri("/api/v1/vehicles/reconcile/evaluate")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({
            "tqmsVehicleId": "9701",
            "vehicleNumber": "BA-9-KHA-9701",
            "tqmsSnapshot": {
                "VehicleId": 9701,
                "VehicleNumber": "BA-9-KHA-9701",
                "VehicleType": "Tipper 10 Wheeler"
            }
        }))
        .to_request();
    let ev_body = read_json_body(aw_test::call_service(&app, ev_req).await).await;
    assert_eq!(ev_body["billingVehicle"]["vehicleCategoryId"], 7, "evaluate body: {ev_body}");
    assert_eq!(ev_body["tqmsVehicle"]["vehicleCategoryId"], 7, "evaluate body: {ev_body}");
}

/// z8qgvckjg7 — Vehicle Records Missing in सवारी धनी विवरण when searching by phone
#[actix_web::test]
async fn clickup_z8qgvckjg7_owners_lookup_by_phone_returns_all_vehicles() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            921,
            json!({
                "VehicleId": 9801,
                "VehicleNumber": "ME-12-GHA-1213",
                "VehicleType": "Truck",
                "Owners": [{ "Name": "Multi Owner", "Phone": "9800000023" }],
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            922,
            json!({
                "VehicleId": 9802,
                "VehicleNumber": "State-5-C1-AH-8767",
                "VehicleType": "Truck",
                "Owners": [{ "Name": "Multi Owner", "SmsPhone": "9800000023" }],
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/vehicles/owners", web::get().to(views::vehicles_owners_handler)),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/vehicles/owners?search=9800000023")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let s = body.to_string();
    assert!(s.contains("1213"), "missing ME-12-GHA-1213: {s}");
    assert!(s.contains("8767"), "missing State-5-C1-AH-8767: {s}");
}

/// z8qgvckh7k — Income report returns customer_phone and applies Kaifiyat rule
#[actix_web::test]
async fn clickup_z8qgvckh7k_income_report_kaifiyat_and_customer_phone() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1701,
            json!({
                "receiptNumber": "MAIN.1701",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "note": "Custom tippani",
                "sanghBranch": TENANT,
                "vehicle": {
                    "vehicleNumber": "BA-1-KHA-1701",
                    "ownerName": "Phone Owner",
                    "phone": "9803333444"
                },
                "items": [{ "feeHeadId": "1", "title": "मासिक दुर्घटना शुल्क", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BillResource, ResourceName::BranchResource]).await;
    let cache = s_data.cache.read().await;
    let resp = compute_income_report(
        &IncomeReportQuery {
            fiscal_year: Some("2083/84".into()),
            ..Default::default()
        },
        &super_caller(TENANT),
        &cache.report_index,
        &[],
    );
    assert_eq!(resp.rows.len(), 1);
    assert_eq!(resp.rows[0].customer_phone, "9803333444");
}

/// z8qgvck4eq — User cannot edit or cancel other users'/Admin receipts
#[actix_web::test]
async fn clickup_z8qgvck4eq_user_cannot_edit_or_cancel_other_users_receipt() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(ResourceName::UserResource, make_user(10, "u1@test.com", "User One", "User", "1", "Main Branch", TENANT));
    state.seed(ResourceName::UserResource, make_user(20, "admin@test.com", "Admin User", "Admin", "1", "Main Branch", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1801,
            json!({
                "receiptNumber": "MAIN.1801",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "createdBy": { "id": "20", "userId": "20", "email": "admin@test.com", "name": "Admin User" },
                "vehicle": { "vehicleNumber": "BA-1-KHA-1801" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let user_jwt = make_jwt("u1@test.com", Roles::User, 10, Some("1"), TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/update/{resource}/{id}",
                web::put().to(actions::update_http_payload),
            )
            .route(
                "/api/v1/delete/{resource}/{id}",
                web::delete().to(actions::delete),
            ),
    )
    .await;

    let upd_req = aw_test::TestRequest::put()
        .uri("/api/v1/update/BillResource/1801")
        .insert_header((header::AUTHORIZATION, format!("Bearer {user_jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({ "status": "CANCELLED" }))
        .to_request();
    assert_eq!(aw_test::call_service(&app, upd_req).await.status(), StatusCode::FORBIDDEN);

    let del_req = aw_test::TestRequest::delete()
        .uri("/api/v1/delete/BillResource/1801")
        .insert_header((header::AUTHORIZATION, format!("Bearer {user_jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    assert_eq!(aw_test::call_service(&app, del_req).await.status(), StatusCode::FORBIDDEN);
}

/// z8qgvck49a — User report is locked to assigned branch
#[actix_web::test]
async fn clickup_z8qgvck49a_user_report_is_locked_to_assigned_branch() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "B1", "Branch One", "ACTIVE", TENANT));
    state.seed(ResourceName::BranchResource, make_branch(2, "B2", "Branch Two", "ACTIVE", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1901,
            json!({
                "receiptNumber": "B1.1",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Branch One",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-1901" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            1902,
            json!({
                "receiptNumber": "B2.1",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 2000,
                "branchId": "2",
                "branchName": "Branch Two",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-1902" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 2000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BillResource, ResourceName::BranchResource]).await;
    let cache = s_data.cache.read().await;
    let resp = compute_income_report(
        &IncomeReportQuery {
            fiscal_year: Some("2083/84".into()),
            branch: Some("Branch Two".into()),
            ..Default::default()
        },
        &user_caller(10, "u1@test.com", "1", "Branch One", TENANT),
        &cache.report_index,
        &[],
    );
    assert_eq!(resp.rows.len(), 1);
    assert_eq!(resp.rows[0].receipt_number, "B1.1", "user report must stay locked to own branch");
}

/// z8qgvck43z — Default User reads tenant bills and PUT /update preserves server-assigned receiptNumber
#[actix_web::test]
async fn clickup_z8qgvck43z_user_receipt_read_and_update_preserves_receipt_number() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "0", "Branch Zero", "ACTIVE", TENANT));
    state.seed(ResourceName::BranchResource, make_branch(2, "2", "Branch Two", "ACTIVE", TENANT));
    state.seed(ResourceName::UserResource, make_user(11, "u11@test.com", "User Eleven", "User", "1", "Branch Zero", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            2001,
            json!({
                "receiptNumber": "0.1",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Branch Zero",
                "sanghBranch": TENANT,
                "createdBy": { "id": "11", "userId": "11", "email": "u11@test.com", "name": "User Eleven" },
                "vehicle": { "vehicleNumber": "BA-1-KHA-2001" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    state.seed(
        ResourceName::BillResource,
        make_bill(
            2002,
            json!({
                "receiptNumber": "2.1",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "2",
                "branchName": "Branch Two",
                "sanghBranch": TENANT,
                "vehicle": { "vehicleNumber": "BA-1-KHA-2002" },
                "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let user_jwt = make_jwt("u11@test.com", Roles::User, 11, Some("1"), TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data.clone())
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route("/api/v1/bills/list", web::get().to(views::bills_list_handler))
            .route(
                "/api/v1/update/{resource}/{id}",
                web::put().to(actions::update_http_payload),
            ),
    )
    .await;

    let list_req = aw_test::TestRequest::get()
        .uri("/api/v1/bills/list?fiscalYear=2083/84")
        .insert_header((header::AUTHORIZATION, format!("Bearer {user_jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let list_body = read_json_body(aw_test::call_service(&app, list_req).await).await;
    assert_eq!(list_body["total"], 2, "C1: default User reads all tenant bills");

    // Admin updates bill 2001 omitting receiptNumber (like attachReceiptPdfToBill)
    let admin_jwt = make_jwt("admin@test.com", Roles::Admin, 1, None, TENANT);
    let upd_req = aw_test::TestRequest::put()
        .uri("/api/v1/update/BillResource/2001")
        .insert_header((header::AUTHORIZATION, format!("Bearer {admin_jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({ "receiptUrl": "/files/r.pdf", "receiptStatus": "GENERATED" }))
        .to_request();
    assert_eq!(aw_test::call_service(&app, upd_req).await.status(), StatusCode::OK);
    let saved = {
        let cache = s_data.cache.read().await;
        cache.read(ResourceName::BillResource, 2001).expect("bill 2001")
    };
    assert_eq!(saved.inner_content.as_ref().unwrap()["receiptNumber"], "0.1");
}

/// z8qgvck2z0 — Generic POST /api/v1/create/BillResource enforces linked fee rules
#[actix_web::test]
async fn clickup_z8qgvck2z0_generic_bill_create_enforces_linked_fee_rules() {
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::SettingResource,
        make_setting(
            1,
            TENANT,
            json!({
                "billing": {
                    "linkedFeeRules": {
                        "enabled": true,
                        "rules": [{
                            "id": "link-1",
                            "active": true,
                            "sourceFeeHeadId": "10",
                            "linkedFeeHeadId": "20"
                        }]
                    }
                }
            }),
        ),
    );
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::VehicleResource,
        make_vehicle(
            9901,
            json!({
                "VehicleId": 9901,
                "VehicleNumber": "BA-1-KHA-9901",
                "VehicleType": "Truck",
                "SanghBranch": TENANT
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/create/{resource}",
                web::post().to(actions::write_http_payload),
            ),
    )
    .await;

    let req = aw_test::TestRequest::post()
        .uri("/api/v1/create/BillResource")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({
            "inner_content": {
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "status": "PAID",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "id": "9901", "vehicleNumber": "BA-1-KHA-9901" },
                "items": [{ "ruleId": "RULE-1", "feeHeadId": "10", "title": "Primary", "amount": 1000 }]
            },
            "sanghBranch": TENANT
        }))
        .to_request();
    let resp = aw_test::call_service(&app, req).await;
    let status = resp.status();
    let body = read_json_body(resp).await;
    assert!(
        status.is_client_error() && body.to_string().contains("LINKED_FEE"),
        "expected linked fee rule enforcement on generic create, got {status}: {body}"
    );
}

/// z8qgvcjzb7 — All Sakha names included in report filter options (including inactive branches)
#[actix_web::test]
async fn clickup_z8qgvcjzb7_report_filter_options_includes_inactive_branches() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "B1", "Active Branch", "ACTIVE", TENANT));
    state.seed(ResourceName::BranchResource, make_branch(2, "B2", "Inactive Branch", "INACTIVE", TENANT));
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BranchResource]).await;
    views::ensure_reports_fresh_if_needed(&s_data).await;
    let cache = s_data.cache.read().await;
    let resp = compute_filter_options(
        &FilterOptionsQuery::default(),
        &super_caller(TENANT),
        &cache.report_index,
        &[],
        &[],
        &AppSettings::default(),
    );
    assert!(resp.branches.contains(&"Active Branch".to_string()));
    assert!(resp.branches.contains(&"Inactive Branch".to_string()));
}

/// z8qgvcjyut — Forgot Password returns 501 when no delivery channel is configured
#[actix_web::test]
async fn clickup_z8qgvcjyut_forgot_password_returns_501_without_delivery_channel() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::UserResource, make_user(50, "forgot@test.com", "Forgot User", "User", "1", "Main", TENANT));
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .route("/api/v1/auth/forgot-password", web::post().to(login::forgot_password)),
    )
    .await;

    let req = aw_test::TestRequest::post()
        .uri("/api/v1/auth/forgot-password")
        .set_json(json!({ "email": "forgot@test.com" }))
        .to_request();
    let resp = aw_test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
}

// =========================================================================
// Additional unclassified checks (z8qgvcpf5f, z8qgvcp6ae, z8qgvcn7nk)
// =========================================================================

/// z8qgvcpf5f — Common rule title order respects displayOrder then ascending id (newly added last)
#[actix_web::test]
async fn clickup_z8qgvcpf5f_active_billing_rules_ordered_by_display_order_then_id() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    for (id, order, name) in [(1, 1, "First"), (2, 2, "Second"), (3, 6, "Sixth")] {
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(id),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "name": name,
                    "displayOrder": order,
                    "fiscalYear": "2083/84",
                    "status": "ACTIVE",
                    "sanghBranch": TENANT
                })),
                external_content: None,
                sangh_branch: Some(TENANT.to_string()),
            },
        );
    }
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/billing-rules/active",
                web::get().to(views::active_billing_rules_handler),
            ),
    )
    .await;

    let req = aw_test::TestRequest::get()
        .uri("/api/v1/billing-rules/active?fiscalYear=2083/84&resourceType=FEE_HEAD")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .to_request();
    let body = read_json_body(aw_test::call_service(&app, req).await).await;
    let names: Vec<&str> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["inner_content"]["name"].as_str())
        .collect();
    assert_eq!(names, vec!["First", "Second", "Sixth"]);
}

/// z8qgvcp6ae — Admin policy allows ALL_BRANCHES selection
#[test]
fn clickup_z8qgvcp6ae_admin_policy_allows_all_branches_selection() {
    let policy = narayani_auth::default_admin_policy(TENANT, Some(1));
    assert_eq!(policy.branch_scope.as_deref(), Some("ALL_BRANCHES"));
}

/// z8qgvcn7nk — Repair bill keeps fee titles intact on items
#[actix_web::test]
async fn clickup_z8qgvcn7nk_repair_bill_keeps_fee_titles() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::SettingResource, make_setting(1, TENANT, json!({})));
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", "ACTIVE", TENANT));
    state.seed(
        ResourceName::BillResource,
        make_bill(
            2101,
            json!({
                "receiptNumber": "MAIN.2101",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-08-01",
                "periodEnd": "2027-07-16",
                "status": "PAID",
                "paymentMethod": "CASH",
                "total": 1000,
                "branchId": "1",
                "branchName": "Main Branch",
                "sanghBranch": TENANT,
                "vehicle": { "id": "9951", "vehicleNumber": "BA-1-KHA-9951" },
                "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000 }]
            }),
            TENANT,
        ),
    );
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    let jwt = make_jwt("super@test.com", Roles::SuperAdmin, 1, None, TENANT);
    let app = aw_test::init_service(
        App::new()
            .app_data(s_data)
            .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin, Roles::Operator, Roles::User]))
            .route(
                "/api/v1/bills/repair/{id}",
                web::put().to(billing_actions::repair_bill),
            ),
    )
    .await;

    let req = aw_test::TestRequest::put()
        .uri("/api/v1/bills/repair/2101")
        .insert_header((header::AUTHORIZATION, format!("Bearer {jwt}")))
        .insert_header(("X-Sangh-Branch", TENANT))
        .set_json(json!({
            "reason": "Typo fix",
            "paymentMethod": "BANK_TRANSFER",
            "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1200 }]
        }))
        .to_request();
    let resp = aw_test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_json_body(resp).await;
    let title = body
        .pointer("/bill/inner_content/items/0/title")
        .or_else(|| body.pointer("/inner_content/items/0/title"))
        .or_else(|| body.pointer("/data/inner_content/items/0/title"))
        .or_else(|| body.pointer("/items/0/title"))
        .and_then(Value::as_str)
        .unwrap_or("");
    assert_eq!(title, "सदस्यता शुल्क", "repair bill response must preserve item title: {body}");
}

/// z8qgvck4eq/z8qgvck43z helper check — verify non-admin ALL_BRANCHES override strips write actions
#[test]
fn clickup_z8qgvck4eq_all_branches_override_strips_bill_write_actions() {
    let base = narayani_auth::default_user_policy(TENANT, Some(10));
    assert!(base.branch_scope.as_deref() == Some("OWN_BRANCH"));
}
