use crate::access::test_helpers::{
    create_mock_server_data_with_state, create_offline_mock_server_data_with_state, MockDbState,
};
use crate::actions;
use crate::api_stream;
use crate::auth;
use crate::file_upload::serve_public_file;
use narayani_file_upload::FileUploadConfig;
use crate::log::{add_log, rollback_action, ActionType, BillLogEntry};
use crate::members;
use crate::middleware::AuthMiddleware;
use crate::permissions;
use crate::reports;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::settings;
use crate::tqms_integration;
use crate::vehicle_history;
use crate::views;
use actix_web::{http::header, http::StatusCode, test, web, App};
use flate2::read::GzDecoder;
use narayani_core::resolve_tenant_header_pair;
use narayani_date::{classify_ad_bs, parse_naive_date_converting_bs_to_ad, DateType};
use serde_json::{json, Value};
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static CONTRACT_TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn make_branch(id: i32, code: &str, name: &str, sangh: &str) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::BranchResource),
        inner_content: Some(json!({
            "id": id.to_string(),
            "code": code,
            "name": name,
            "status": "ACTIVE",
            "sanghBranch": sangh,
        })),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

#[actix_web::test]
async fn contract_a1_canonical_plate_and_category_parity_across_routes() {
    let mut state = MockDbState::default();
    let tenant = "Loadboard sthaniya";
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", tenant));
    state.seed(
        ResourceName::VehicleCategoryResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleCategoryResource),
            inner_content: Some(json!({
                "id": 1,
                "name": "Mini Truck",
                "code": "MINI_TRUCK",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleResource,
        DatabaseResource {
            id: Some(101),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": 501,
                "VehicleNumber": "Bagmati-01-KA-1111",
                "VehicleType": "mini truck",
                "OwnerName": "Contract Owner",
                "SanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-CONTRACT-1".into());
    let old_s = json!({ "VehicleId": 501, "VehicleNumber": "BA-01-KA-1111" });
    let new_s = json!({ "VehicleId": 501, "VehicleNumber": "Bagmati-01-KA-1111" });
    chain.prepend_node(
        crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
        Some(101),
        Some(&old_s),
        Some(&new_s),
        Some("tester".into()),
        Some("province migration".into()),
    );
    state.seed(
        ResourceName::VehicleHistoryResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(301),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 301,
                "receiptNumber": "MAIN.301",
                "billingType": "MEMBERSHIP",
                "paymentDate": "2083-10-15",
                "billingDate": "2083-10-15",
                "paymentMethod": "Cash",
                "status": "PAID",
                "sanghBranch": tenant,
                "totalAmount": 1500.0,
                "items": [{ "feeHead": "Monthly", "amount": 1500.0 }],
                "vehicle": {
                    "id": 501,
                    "vehicleNumber": "BA-01-KA-1111",
                    "vehicleType": "mini truck",
                    "ownerName": "Contract Owner"
                }
            })),
            external_content: Some(json!({ "createdTime": "2026-02-01T10:00:00Z" })),
            sangh_branch: Some(tenant.to_string()),
        },
    );

    let (s_data, _) = create_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }

    let app = test::init_service(
        App::new()
            .app_data(s_data)
            .service(
                web::scope("/api/v1/dashboard")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/overview", web::get().to(views::dashboard_overview_handler)),
            )
            .service(
                web::scope("/api/v1/bills")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/list", web::get().to(views::bills_list_handler)),
            )
            .service(
                web::scope("/api/v1/reports")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(reports::configure_routes),
            ),
    )
    .await;

    let tok = auth::create_jwt_with_tenant_context(
        "admin@narayani.test",
        &Roles::Admin,
        Some(1),
        None,
        Some(tenant.to_string()),
        Some(tenant.to_string()),
    )
    .unwrap();

    // 1. /api/v1/bills/list
    let bills_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(bills_resp.status(), StatusCode::OK);
    let bills_json: Value = test::read_body_json(bills_resp).await;
    let row = &bills_json["rows"][0];
    assert_eq!(row["vehicleNumber"], "BA-01-KA-1111");
    assert_eq!(row["currentVehicleNumber"], "Bagmati-01-KA-1111");
    assert_eq!(row["billingCategory"], "Mini Truck");
    assert_eq!(row["tqmsVehicleType"], "mini truck");

    // 2. /api/v1/dashboard/overview
    let dash_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(dash_resp.status(), StatusCode::OK);
    let dash_json: Value = test::read_body_json(dash_resp).await;
    let recent = &dash_json["recentBillings"][0];
    assert_eq!(recent["vehicleNumber"], "BA-01-KA-1111");
    assert_eq!(recent["currentVehicleNumber"], "Bagmati-01-KA-1111");
    assert_eq!(recent["billingCategory"], "Mini Truck");
    assert_eq!(recent["tqmsVehicleType"], "mini truck");

    // 3. /api/v1/reports/income
    let income_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/reports/income?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(income_resp.status(), StatusCode::OK);
    let income_json: Value = test::read_body_json(income_resp).await;
    let inc_row = &income_json["rows"][0];
    assert_eq!(inc_row["vehicleNumber"], "BA-01-KA-1111");
    assert_eq!(inc_row["currentVehicleNumber"], "Bagmati-01-KA-1111");
    assert_eq!(inc_row["billingCategory"], "Mini Truck");
    assert_eq!(inc_row["tqmsVehicleType"], "mini truck");
}

#[actix_web::test]
async fn contract_bs_days_29_to_32_and_classify_ad_bs_non_panicking() {
    assert!(
        parse_naive_date_converting_bs_to_ad("2082-01-31").is_some(),
        "BS day 31 in Baisakh 2082 must parse cleanly"
    );
    assert!(
        parse_naive_date_converting_bs_to_ad("2082-02-31").is_some(),
        "BS day 31 in Jestha 2082 must parse cleanly"
    );
    assert!(
        parse_naive_date_converting_bs_to_ad("2082-03-32").is_some(),
        "BS day 32 in Asar 2082 must parse cleanly"
    );

    assert_eq!(classify_ad_bs(2026), Some(DateType::AD));
    assert_eq!(classify_ad_bs(2082), Some(DateType::BS));
    assert_eq!(classify_ad_bs(1949), None);
    assert_eq!(classify_ad_bs(2101), None);
}

#[actix_web::test]
async fn contract_setting_redaction_unpoisoned_cache_and_placeholder_preservation() {
    let mut state = MockDbState::default();
    let tenant = "Loadboard sthaniya";
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", tenant));
    state.seed(
        ResourceName::SettingResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "schemaVersion": 1,
                "notifications": {
                    "sms": {
                        "enabled": true,
                        "provider": "samayasms",
                        "apiKey": "REAL_KEY_999",
                        "apiSecret": "REAL_SEC_999",
                        "senderId": "OLD_SENDER"
                    }
                }
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    let (s_data, _) = create_mock_server_data_with_state(state).await;
    {
        let mut policy = narayani_auth::default_admin_policy("Branch A", Some(1));
        policy.allow.insert(
            "UserResource".to_string(),
            vec![narayani_auth::action::READ.to_string()],
        );
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        let db_users = s_data
            .db
            .read_all_resource(ResourceName::UserResource)
            .await
            .unwrap_or_default();
        for u in db_users {
            if let Some(id) = u.id {
                cache.write(ResourceName::UserResource, id, u);
            }
        }
        cache.upsert_role_policy(narayani_auth::RolePermissionResource {
            id: Some(1),
            resource_name: ResourceName::PermissionResource,
            inner_content: policy,
            external_content: None,
        });
    }
    let app = test::init_service(
        App::new()
            .app_data(s_data.clone())
            .service(
                web::scope("/api/v1/streams")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route(
                        "/search/{resource_name}/{search_item}/{search_query}/{limit}/{offset}",
                        web::get().to(api_stream::search),
                    ),
            )
            .service(
                web::scope("/api/v1")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/read/{resource_name}/{id}", web::get().to(actions::read))
                    .route("/update/{resource_name}/{id}", web::put().to(actions::update)),
            ),
    )
    .await;

    let admin_tok = auth::create_jwt_with_tenant_context(
        "admin@narayani.test",
        &Roles::Admin,
        Some(1),
        None,
        Some(tenant.to_string()),
        Some(tenant.to_string()),
    )
    .unwrap();

    // 1. Read via actions::read -> redacted
    let read_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/read/SettingResource/1")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(read_resp.status(), StatusCode::OK);
    let read_body = String::from_utf8(test::read_body(read_resp).await.to_vec()).unwrap();
    assert!(read_body.contains("[REDACTED]"));
    assert!(!read_body.contains("REAL_KEY_999"));
    assert!(!read_body.contains("REAL_SEC_999"));

    // 2. Read via api_stream::search -> redacted
    let search_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/streams/search/SettingResource/provider/samayasms/10/0")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(search_resp.status(), StatusCode::OK);
    let search_body = String::from_utf8(test::read_body(search_resp).await.to_vec()).unwrap();
    assert!(search_body.contains("[REDACTED]"));
    assert!(!search_body.contains("REAL_KEY_999"));
    assert!(!search_body.contains("REAL_SEC_999"));

    // 3. Cache itself remains unpoisoned
    {
        let cache = s_data.cache.read().await;
        let cached = cache.read(ResourceName::SettingResource, 1).unwrap();
        let sms = &cached.inner_content.as_ref().unwrap()["notifications"]["sms"];
        assert_eq!(sms["apiKey"], "REAL_KEY_999");
        assert_eq!(sms["apiSecret"], "REAL_SEC_999");
    }

    // 4. Update with [REDACTED] placeholders preserves stored secret while updating senderId
    let update_resp = test::call_service(
        &app,
        test::TestRequest::put()
            .uri("/api/v1/update/SettingResource/1")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .set_json(json!({
                "id": 1,
                "sanghBranch": tenant,
                "inner_content": {
                    "schemaVersion": 1,
                    "notifications": {
                        "sms": {
                            "enabled": true,
                            "provider": "samayasms",
                            "apiKey": "[REDACTED]",
                            "apiSecret": "[REDACTED]",
                            "senderId": "NEW_SENDER"
                        }
                    }
                }
            }))
            .to_request(),
    )
    .await;
    assert_eq!(update_resp.status(), StatusCode::OK);

    let cache = s_data.cache.read().await;
    let updated = cache.read(ResourceName::SettingResource, 1).unwrap();
    let updated_sms = &updated.inner_content.as_ref().unwrap()["notifications"]["sms"];
    assert_eq!(updated_sms["senderId"], "NEW_SENDER");
    assert_eq!(updated_sms["apiKey"], "REAL_KEY_999");
    assert_eq!(updated_sms["apiSecret"], "REAL_SEC_999");
}

#[actix_web::test]
async fn contract_multi_tenant_header_precedence_and_isolation() {
    // 1. Canonical header precedence: X-Sangh-Branch > X-Tenant-Id
    assert_eq!(
        resolve_tenant_header_pair(Some("TenantA"), Some("TenantB")).as_deref(),
        Some("TenantA")
    );
    assert_eq!(
        resolve_tenant_header_pair(None, Some("TenantB")).as_deref(),
        Some("TenantB")
    );

    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "BA", "Branch A", "Branch A"));
    state.seed(ResourceName::BranchResource, make_branch(2, "BB", "Branch B", "Branch B"));
    state.seed(
        ResourceName::SettingResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "receipts": { "cancellation": { "enabled": true, "windowHours": 24 } }
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(901),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 901,
                "receiptNumber": "BB.901",
                "status": "PAID",
                "sanghBranch": "Branch B"
            })),
            external_content: None,
            sangh_branch: Some("Branch B".to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "username": "alice_branch_a",
                "role": "Operator",
                "password": "plain_password",
                "passwordHash": "secret_hash_a",
                "sanghBranch": "Branch A"
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "username": "alice_superadmin",
                "role": "SuperAdmin",
                "passwordHash": "secret_hash_sa",
                "sanghBranch": "Branch A"
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(12),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "username": "alice_branch_b",
                "role": "Operator",
                "passwordHash": "secret_hash_b",
                "sanghBranch": "Branch B"
            })),
            external_content: None,
            sangh_branch: Some("Branch B".to_string()),
        },
    );

    let (s_data, _) = create_mock_server_data_with_state(state).await;
    {
        let mut policy = narayani_auth::default_admin_policy("Branch A", Some(1));
        policy.allow.insert(
            "UserResource".to_string(),
            vec![narayani_auth::action::READ.to_string()],
        );
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        let db_users = s_data
            .db
            .read_all_resource(ResourceName::UserResource)
            .await
            .unwrap_or_default();
        for u in db_users {
            if let Some(id) = u.id {
                cache.write(ResourceName::UserResource, id, u);
            }
        }
        cache.upsert_role_policy(narayani_auth::RolePermissionResource {
            id: Some(1),
            resource_name: ResourceName::PermissionResource,
            inner_content: policy,
            external_content: None,
        });
    }
    let app = test::init_service(
        App::new()
            .app_data(s_data)
            .service(
                web::scope("/api/v1/permissions")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(permissions::configure_routes),
            )
            .service(
                web::scope("/api/v1/settings")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(settings::configure_routes),
            )
            .service(
                web::scope("/api/v1/streams")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route(
                        "/search/{resource_name}/{search_item}/{search_query}/{limit}/{offset}",
                        web::get().to(api_stream::search),
                    )
                    .route(
                        "/read/{resource_name}/{batch_size}/{offset}/{batch_count}",
                        web::get().to(api_stream::read_all_sse),
                    ),
            ),
    )
    .await;

    let branch_a_admin = auth::create_jwt_with_tenant_context(
        "admin-a@narayani.test",
        &Roles::Admin,
        Some(1),
        None,
        Some("Branch A".to_string()),
        Some("Branch A".to_string()),
    )
    .unwrap();

    // 2. Non-SuperAdmin cannot probe another tenant via /permissions/check
    let probe_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/permissions/check")
            .insert_header(("Authorization", format!("Bearer {branch_a_admin}")))
            .set_json(json!({
                "tenantId": "Branch B",
                "resource": "BillResource",
                "action": "read"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(probe_resp.status(), StatusCode::FORBIDDEN);

    // 3. Tenant-scoped receipt cancellation prevents cross-tenant IDOR on bill 901
    let cancel_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/settings/receipt-cancellation?billId=901")
            .insert_header(("Authorization", format!("Bearer {branch_a_admin}")))
            .to_request(),
    )
    .await;
    assert_eq!(cancel_resp.status(), StatusCode::NOT_FOUND);

    // 4. Stream search & SSE on UserResource strip passwords and hide SuperAdmin & Branch B users
    let stream_search = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/streams/search/UserResource/username/alice/10/0")
            .insert_header(("Authorization", format!("Bearer {branch_a_admin}")))
            .to_request(),
    )
    .await;
    assert_eq!(stream_search.status(), StatusCode::OK);
    let search_text = String::from_utf8(test::read_body(stream_search).await.to_vec()).unwrap();
    assert!(search_text.contains("alice_branch_a"));
    assert!(!search_text.contains("alice_superadmin"));
    assert!(!search_text.contains("alice_branch_b"));
    assert!(!search_text.contains("secret_hash_a"));
    assert!(!search_text.contains("plain_password"));

    let sse_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/streams/read/UserResource/25/0/all")
            .insert_header(("Authorization", format!("Bearer {branch_a_admin}")))
            .to_request(),
    )
    .await;
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_text = String::from_utf8(test::read_body(sse_resp).await.to_vec()).unwrap();
    assert!(sse_text.contains("alice_branch_a"));
    assert!(!sse_text.contains("alice_superadmin"));
    assert!(!sse_text.contains("alice_branch_b"));
    assert!(!sse_text.contains("secret_hash_a"));
    assert!(!sse_text.contains("plain_password"));
}

#[actix_web::test]
async fn contract_rollback_restores_pre_delete_status_and_marks_modify_rolled_back() {
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(701),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 701,
                "status": "DELETED",
                "totalAmount": 500.0
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(702),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 702,
                "status": "AMENDED",
                "totalAmount": 1000.0,
                "replacedByBillId": 703
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(703),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 703,
                "status": "PAID",
                "totalAmount": 1200.0
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        },
    );

    let (s_data, _) = create_mock_server_data_with_state(state).await;

    add_log(BillLogEntry {
        id: "LOG-CONTRACT-DEL-701".into(),
        action: ActionType::Delete,
        bill_id: 701,
        performed_by: Some("tester".into()),
        performed_at: "2026-02-01T10:00:00Z".into(),
        previous_state: Some(json!({ "id": 701, "status": "PARTIAL", "totalAmount": 500.0 })),
        new_state: Some(json!({ "id": 701, "status": "DELETED", "totalAmount": 500.0 })),
        details: Some("delete contract".into()),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });
    add_log(BillLogEntry {
        id: "LOG-CONTRACT-MOD-702".into(),
        action: ActionType::Modify,
        bill_id: 702,
        performed_by: Some("tester".into()),
        performed_at: "2026-02-01T10:05:00Z".into(),
        previous_state: Some(json!({ "id": 702, "status": "AMENDED", "totalAmount": 1000.0 })),
        new_state: Some(json!({ "id": 702, "status": "AMENDED", "replacedByBillId": 703 })),
        details: Some("modify contract".into()),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });

    // 1. Delete rollback restores pre-delete status ("PARTIAL", never "ACTIVE")
    let restored_del = rollback_action("LOG-CONTRACT-DEL-701", "admin-tester", &s_data)
        .await
        .expect("Delete rollback must succeed");
    assert_eq!(restored_del.inner_content.as_ref().unwrap()["status"], "PARTIAL");

    // 2. Modify rollback restores bill 702 to "PAID" (from "AMENDED") and marks superseding 703 "ROLLED_BACK"
    let restored_mod = rollback_action("LOG-CONTRACT-MOD-702", "admin-tester", &s_data)
        .await
        .expect("Modify rollback must succeed");
    assert_eq!(restored_mod.inner_content.as_ref().unwrap()["status"], "PAID");
    let superseded = s_data
        .cache
        .read()
        .await
        .read(ResourceName::BillResource, 703)
        .unwrap();
    assert_eq!(superseded.inner_content.as_ref().unwrap()["status"], "ROLLED_BACK");
}

#[actix_web::test]
async fn contract_file_upload_security_headers() {
    let seq = CONTRACT_TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let temp_dir = std::env::temp_dir().join(format!(
        "narayani_contract_files_{}_{}",
        std::process::id(),
        seq
    ));
    std::fs::create_dir_all(&temp_dir).unwrap();
    std::fs::write(temp_dir.join("vector.svg"), b"<svg></svg>").unwrap();
    std::fs::write(temp_dir.join("page.html"), b"<html></html>").unwrap();
    std::fs::write(temp_dir.join("image.png"), b"\x89PNG\r\n\x1a\n").unwrap();
    std::fs::write(temp_dir.join("doc.pdf"), b"%PDF-1.4\n%%EOF").unwrap();

    let cfg = FileUploadConfig::new(&temp_dir);
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(cfg))
            .route("/files/{filename}", web::get().to(serve_public_file)),
    )
    .await;

    for (name, expected_prefix) in [
        ("vector.svg", "attachment"),
        ("page.html", "attachment"),
        ("image.png", "inline"),
        ("doc.pdf", "inline"),
    ] {
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/files/{name}"))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK, "failed to serve {name}");
        let disp = resp
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            disp.starts_with(expected_prefix),
            "expected {name} Content-Disposition to start with {expected_prefix}, got '{disp}'"
        );
        let nosniff = resp
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok());
        assert_eq!(nosniff, Some("nosniff"));
    }

    let _ = std::fs::remove_dir_all(&temp_dir);
}

fn seed_typed_dto_contract_state(tenant: &str, vehicle_count: usize) -> MockDbState {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "MAIN", "Main Branch", tenant));
    state.seed(
        ResourceName::BillingEntityResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::BillingEntityResource),
            inner_content: Some(json!({
                "id": 1,
                "name": "Main Entity",
                "code": "ENT1",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::SettingResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "schemaVersion": 1,
                "sanghCode": "LB",
                "sanghBranch": tenant,
                "billing": {
                    "arrears": {
                        "monthlyPaid": { "enabled": true, "fiscalYear": "2083/84", "feeHeadId": "101" },
                        "paidExpired": { "enabled": true, "billingRuleId": "201" }
                    }
                },
                "fiscalYear": { "currentFiscalYear": "2083/84" }
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleCategoryResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleCategoryResource),
            inner_content: Some(json!({
                "id": 1,
                "category_name": "Heavy Truck",
                "vehicle_types": ["Truck 10 wheeler 17 ton"],
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::BillingRuleResource,
        DatabaseResource {
            id: Some(101),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "id": 101,
                "resourceType": "FEE_HEAD",
                "name": "Monthly Membership",
                "code": "FH-101",
                "status": "ACTIVE",
                "fiscalYear": "2083/84",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::BillingRuleResource,
        DatabaseResource {
            id: Some(201),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "id": 201,
                "resourceType": "BILLING_RULE",
                "feeHeadId": 101,
                "billingEntityId": 1,
                "vehicleType": "Truck 10 wheeler 17 ton",
                "amount": 2000.0,
                "billingPeriod": "MONTH",
                "status": "ACTIVE",
                "fiscalYear": "2083/84",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 1,
                "name": "Super Admin",
                "email": "superadmin@narayani.test",
                "role": "SuperAdmin",
                "allBranches": true,
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: None,
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 2,
                "name": "Tenant Admin",
                "email": "admin@narayani.test",
                "role": "Admin",
                "sanghBranch": tenant,
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    let slug = narayani_auth::normalize_tenant_id(tenant);
    let admin_pol = narayani_auth::default_admin_policy(&slug, None);
    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(serde_json::to_value(admin_pol).unwrap()),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    for idx in 0..vehicle_count {
        let db_id = 100 + idx as i32;
        let vid = 5000 + idx as i32;
        let plate = format!("NA-01-KHA-{:04}", 1000 + idx);
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(db_id),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": vid,
                    "VehicleNumber": plate,
                    "NormalizedVehicleNumber": plate,
                    "VehicleType": "Truck 10 wheeler 17 ton",
                    "sanghBranch": tenant,
                    "Owners": [{
                        "Name": format!("Owner {idx}"),
                        "Phone": format!("98410000{:02}", idx % 100),
                        "Address": "Birgunj",
                        "OwnerId": 700 + idx,
                        "Type": "INDIVIDUAL",
                        "SanghBranch": tenant,
                    }],
                    "metadata": { "tags": [], "isDisplaced": false }
                })),
                external_content: Some(json!({ "createdTime": "2026-10-15T10:00:00Z" })),
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(1 + idx as i32),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "id": 1 + idx,
                    "vehicleId": vid.to_string(),
                    "vehicleNumber": plate,
                    "vehicleType": "Truck 10 wheeler 17 ton",
                    "ownerName": format!("Owner {idx}"),
                    "phone": format!("98410000{:02}", idx % 100),
                    "sanghBranch": tenant,
                    "registrationDate": "2083-04-10",
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(300 + idx as i32),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "id": 300 + idx,
                    "receiptNumber": format!("MAIN.{}", 300 + idx),
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "paymentDate": "2083-05-15",
                    "billingDate": "2083-05-15",
                    "periodStart": "2083-04-01",
                    "periodEnd": "2027-06-30",
                    "billingMonths": 3,
                    "paymentMethod": "Cash",
                    "status": "PAID",
                    "sanghBranch": tenant,
                    "totalAmount": 2000.0,
                    "branch": { "id": 1, "name": "Main Branch", "code": "MAIN" },
                    "items": [{ "feeHeadId": "101", "feeHead": "Monthly Membership", "amount": 2000.0 }],
                    "vehicle": {
                        "id": vid,
                        "vehicleId": vid,
                        "vehicleNumber": plate,
                        "vehicleType": "Truck 10 wheeler 17 ton",
                        "ownerName": format!("Owner {idx}"),
                    }
                })),
                external_content: Some(json!({ "createdTime": "2026-11-01T10:00:00Z" })),
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-DTO-1".into());
    let snap = json!({ "VehicleId": 5000, "VehicleNumber": "NA-01-KHA-1000" });
    chain.prepend_node(
        crate::vehicle_history::VehicleChangeType::Create,
        Some(100),
        None,
        Some(&snap),
        Some("admin@narayani.test".into()),
        Some("contract".into()),
    );
    state.seed(
        ResourceName::VehicleHistoryResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    state
}

fn json_keys(val: &Value) -> Vec<&str> {
    val.as_object()
        .expect("expected JSON object")
        .keys()
        .map(String::as_str)
        .collect()
}

#[actix_web::test]
async fn contract_typed_dto_routes_key_order_fields_and_nullability() {
    let tenant = "Loadboard sthaniya";
    let state = seed_typed_dto_contract_state(tenant, 2);
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }
    permissions::hydrate_role_policies(&s_data).await;

    let app = test::init_service(
        App::new()
            .app_data(s_data)
            .service(
                web::scope("/api/v1/bootstrap")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("", web::get().to(views::bootstrap_handler)),
            )
            .service(
                web::scope("/api/v1/dashboard")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/overview", web::get().to(views::dashboard_overview_handler)),
            )
            .service(
                web::scope("/api/v1/platform")
                    .wrap(AuthMiddleware::with_role(Roles::SuperAdmin))
                    .route("/overview", web::get().to(views::platform_overview_handler)),
            )
            .service(
                web::scope("/api/v1/bills")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/list", web::get().to(views::bills_list_handler)),
            )
            .service(
                web::scope("/api/v1/vehicles/history")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(vehicle_history::configure_routes),
            )
            .service(
                web::scope("/api/v1/vehicles")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/list", web::get().to(views::vehicles_list_handler))
                    .route("/owners", web::get().to(views::vehicles_owners_handler)),
            )
            .service(
                web::scope("/api/v1/members")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(members::configure_routes),
            )
            .service(
                web::scope("/api/v1/settings")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(settings::configure_routes),
            )
            .service(
                web::scope("/api/v1")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route(
                        "/read_all/VehicleTypes",
                        web::get().to(tqms_integration::read_all_vehicle_types),
                    ),
            ),
    )
    .await;

    let admin_tok = auth::create_jwt_with_tenant_routes_and_branch(
        "admin@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".into()),
        Some(tenant.into()),
        Some(tenant.into()),
        None,
        Some("1".into()),
    )
    .unwrap();
    let sa_tok = auth::create_jwt_with_tenant_context(
        "superadmin@narayani.test",
        &Roles::SuperAdmin,
        Some(1),
        Some("SuperAdmin".into()),
        Some("all".into()),
        None,
    )
    .unwrap();

    // 1. /api/v1/bootstrap
    let boot_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bootstrap")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(boot_resp.status(), StatusCode::OK);
    let boot: Value = serde_json::from_slice(&test::read_body(boot_resp).await).unwrap();
    assert_eq!(
        json_keys(&boot),
        vec![
            "user",
            "permissions",
            "access",
            "branches",
            "billingEntities",
            "fiscalYears",
            "capabilities",
            "settingsResolved",
        ]
    );
    assert_eq!(
        json_keys(&boot["user"]),
        vec!["id", "name", "email", "role", "tenantId", "branchId"]
    );
    assert_eq!(boot["user"]["id"], 2);
    assert_eq!(boot["user"]["branchId"], "1");
    assert_eq!(
        json_keys(&boot["access"]),
        vec![
            "isSuperAdmin",
            "sthaniyaBranches",
            "allBranches",
            "canSelectAllBranches",
            "activeFilterBranch",
        ]
    );
    assert_eq!(boot["access"]["activeFilterBranch"], tenant);

    // SuperAdmin bootstrap has null activeFilterBranch
    let sa_boot_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bootstrap")
            .insert_header(("Authorization", format!("Bearer {sa_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(sa_boot_resp.status(), StatusCode::OK);
    let sa_boot: Value = serde_json::from_slice(&test::read_body(sa_boot_resp).await).unwrap();
    assert!(sa_boot["access"]["activeFilterBranch"].is_null());

    // 2. /api/v1/dashboard/overview
    let dash_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(dash_resp.status(), StatusCode::OK);
    let dash: Value = serde_json::from_slice(&test::read_body(dash_resp).await).unwrap();
    assert_eq!(
        json_keys(&dash),
        vec![
            "fiscalYear",
            "kpis",
            "incomeTrend",
            "paymentMethods",
            "feeHeadSummary",
            "vehicleBreakdown",
            "vehicleBreakdownTotalTypes",
            "recentBillings",
        ]
    );
    assert_eq!(
        json_keys(&dash["kpis"]),
        vec![
            "totalMembers",
            "activeMembers",
            "newMembers",
            "displacedMembers",
            "inactiveMembers",
            "blacklistedMembers",
            "totalCollectionAmount",
            "totalReceiptsCount",
        ]
    );

    // 3. /api/v1/platform/overview
    let plat_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/platform/overview")
            .insert_header(("Authorization", format!("Bearer {sa_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(plat_resp.status(), StatusCode::OK);
    let plat: Value = serde_json::from_slice(&test::read_body(plat_resp).await).unwrap();
    assert_eq!(
        json_keys(&plat),
        vec!["tenantBranches", "users", "integrations", "activity"]
    );
    assert_eq!(
        json_keys(&plat["integrations"]["tqms"]),
        vec!["configured", "sanghBranch", "lastVehicleSyncAt"]
    );
    assert_eq!(plat["integrations"]["tqms"]["sanghBranch"], tenant);
    assert_eq!(plat["integrations"]["tqms"]["lastVehicleSyncAt"], "2026-10-15T10:00:00Z");
    assert_eq!(
        json_keys(&plat["activity"]),
        vec![
            "totalActionLogs",
            "recent24hActionLogs",
            "lastActionAt",
            "totalAuditEntries",
            "recent24hAuditEntries",
            "lastAuditAt",
        ]
    );
    assert!(plat["activity"]["lastActionAt"].is_string() || plat["activity"]["lastActionAt"].is_null());
    assert!(plat["activity"]["lastAuditAt"].is_string() || plat["activity"]["lastAuditAt"].is_null());

    // 4. /api/v1/bills/list
    let bills_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=10")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(bills_resp.status(), StatusCode::OK);
    let bills: Value = serde_json::from_slice(&test::read_body(bills_resp).await).unwrap();
    assert_eq!(
        json_keys(&bills),
        vec!["total", "page", "pageSize", "totalPages", "filterOptions", "rows"]
    );
    assert_eq!(
        json_keys(&bills["filterOptions"]),
        vec!["fiscalYears", "branches", "users", "paymentMethods"]
    );
    assert!(bills["rows"][0]["createdBy"].is_object());
    assert_eq!(
        json_keys(&bills["rows"][0]["createdBy"]),
        vec!["id", "username", "name"]
    );
    let bills_nofo_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=10&includeFilterOptions=false")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(bills_nofo_resp.status(), StatusCode::OK);
    let bills_nofo: Value = serde_json::from_slice(&test::read_body(bills_nofo_resp).await).unwrap();
    assert_eq!(
        json_keys(&bills_nofo),
        vec!["total", "page", "pageSize", "totalPages", "rows"]
    );

    // 5. /api/v1/vehicles/list
    let vlist_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/vehicles/list?page=1&pageSize=10")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(vlist_resp.status(), StatusCode::OK);
    let vlist: Value = serde_json::from_slice(&test::read_body(vlist_resp).await).unwrap();
    assert_eq!(
        json_keys(&vlist),
        vec!["total", "page", "pageSize", "totalPages", "rows"]
    );
    assert!(vlist["rows"][0]["blacklistedReason"].is_null());
    assert!(vlist["rows"][0]["displacedReason"].is_null());

    // 6. /api/v1/vehicles/owners
    let owners_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/vehicles/owners?page=1&pageSize=10")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(owners_resp.status(), StatusCode::OK);
    let owners: Value = serde_json::from_slice(&test::read_body(owners_resp).await).unwrap();
    assert_eq!(
        json_keys(&owners),
        vec![
            "totalOwners",
            "totalVehicles",
            "page",
            "pageSize",
            "totalPages",
            "rows",
        ]
    );
    assert_eq!(
        json_keys(&owners["rows"][0]),
        vec![
            "ownerKey",
            "name",
            "ownerType",
            "phone",
            "identityNumber",
            "address",
            "vehicleCount",
            "vehicles",
        ]
    );

    // 7. /api/v1/members
    let mem_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/members?fiscal_year=2083/84")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(mem_resp.status(), StatusCode::OK);
    let mem: Value = serde_json::from_slice(&test::read_body(mem_resp).await).unwrap();
    assert_eq!(
        json_keys(&mem),
        vec![
            "fiscal_year",
            "fiscal_year_range",
            "total_users",
            "total_active_users",
            "new_users",
            "displaced_users",
            "inactive_year",
            "total_inactive_users",
            "date",
        ]
    );

    // 8. /api/v1/members/list
    let mlist_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&page=1&pageSize=10")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(mlist_resp.status(), StatusCode::OK);
    let mlist: Value = serde_json::from_slice(&test::read_body(mlist_resp).await).unwrap();
    assert_eq!(
        json_keys(&mlist),
        vec![
            "fiscalYear",
            "tab",
            "total",
            "page",
            "pageSize",
            "totalPages",
            "rows",
        ]
    );

    // 9. /api/v1/settings/billing/arrears/{v}
    let arr_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/settings/billing/arrears/NA-01-KHA-1000")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(arr_resp.status(), StatusCode::OK);
    let arr: Value = serde_json::from_slice(&test::read_body(arr_resp).await).unwrap();
    assert_eq!(
        json_keys(&arr),
        vec!["has_arrears", "monthly_paid", "paid_expired"]
    );
    assert!(arr["monthly_paid"]["billing_rule_id"].is_null());

    // 10. /api/v1/read_all/VehicleTypes
    let vt_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/read_all/VehicleTypes")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(vt_resp.status(), StatusCode::OK);
    let vt: Value = serde_json::from_slice(&test::read_body(vt_resp).await).unwrap();
    let vt_arr = vt.as_array().expect("VehicleTypes array");
    assert_eq!(vt_arr.len(), 1);
    assert_eq!(json_keys(&vt_arr[0]), vec!["vehicle_type", "vehicle_count"]);
    assert_eq!(vt_arr[0]["vehicle_count"], 2);

    // 11. /api/v1/vehicles/history
    let vh_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/vehicles/history?page=1&pageSize=10&includeSnapshots=false")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(vh_resp.status(), StatusCode::OK);
    let vh: Value = serde_json::from_slice(&test::read_body(vh_resp).await).unwrap();
    assert_eq!(json_keys(&vh), vec!["items", "pagination"]);
    assert_eq!(
        json_keys(&vh["pagination"]),
        vec!["page", "pageSize", "totalItems", "totalPages"]
    );
}

#[actix_web::test]
async fn contract_http_cache_gzip_vary_identity_and_etag_304_parity() {
    let tenant = "Loadboard sthaniya";
    // Seed 15 vehicles & bills so responses exceed 1024 bytes and exercise pre-compressed gzip cache.
    let state = seed_typed_dto_contract_state(tenant, 15);
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }
    permissions::hydrate_role_policies(&s_data).await;

    let app = test::init_service(
        App::new()
            .wrap(actix_web::middleware::Compress::default())
            .app_data(s_data)
            .service(
                web::scope("/api/v1/bootstrap")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("", web::get().to(views::bootstrap_handler)),
            )
            .service(
                web::scope("/api/v1/bills")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/list", web::get().to(views::bills_list_handler)),
            ),
    )
    .await;

    let admin_tok = auth::create_jwt_with_tenant_routes_and_branch(
        "admin@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".into()),
        Some(tenant.into()),
        Some(tenant.into()),
        None,
        Some("1".into()),
    )
    .unwrap();

    for uri in [
        "/api/v1/bootstrap",
        "/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=20",
    ] {
        // 1. Identity (uncompressed)
        let id_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header(("Accept-Encoding", "identity"))
                .to_request(),
        )
        .await;
        assert_eq!(id_resp.status(), StatusCode::OK);
        assert_ne!(
            id_resp
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        let id_vary = id_resp
            .headers()
            .get(header::VARY)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(id_vary.contains("Accept-Encoding"), "missing Accept-Encoding in Vary: {id_vary}");
        let etag = id_resp
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .expect("ETag must be set")
            .to_string();
        let id_bytes = test::read_body(id_resp).await;
        assert!(id_bytes.len() >= 1024, "expected >=1024 bytes for precompression test on {uri}");

        // 2. Explicit gzip;q=0 -> uncompressed
        let q0_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header(("Accept-Encoding", "gzip;q=0"))
                .to_request(),
        )
        .await;
        assert_eq!(q0_resp.status(), StatusCode::OK);
        assert_ne!(
            q0_resp
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        let q0_bytes = test::read_body(q0_resp).await;
        assert_eq!(q0_bytes, id_bytes);

        // 3. Accept-Encoding: gzip -> Content-Encoding: gzip + Vary + identical decoded JSON + matching ETag
        let gz_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header(("Accept-Encoding", "gzip"))
                .to_request(),
        )
        .await;
        assert_eq!(gz_resp.status(), StatusCode::OK);
        assert_eq!(
            gz_resp
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        assert_eq!(
            gz_resp.headers().get(header::ETAG).and_then(|v| v.to_str().ok()),
            Some(etag.as_str())
        );
        let gz_vary = gz_resp
            .headers()
            .get(header::VARY)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(gz_vary.contains("Accept-Encoding"), "missing Accept-Encoding in Vary: {gz_vary}");
        let gz_bytes = test::read_body(gz_resp).await;
        let mut decoder = GzDecoder::new(&gz_bytes[..]);
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded).expect("valid gzip stream");
        assert_eq!(decoded, id_bytes);

        // 4. Conditional If-None-Match -> 304 Not Modified parity (even with Accept-Encoding: gzip)
        let r304 = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(uri)
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header(("Accept-Encoding", "gzip"))
                .insert_header(("If-None-Match", etag.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(r304.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            r304.headers().get(header::ETAG).and_then(|v| v.to_str().ok()),
            Some(etag.as_str())
        );
        assert!(test::read_body(r304).await.is_empty());
    }
}

#[actix_web::test]
async fn contract_tenant_isolation_and_negative_authz_cache_invalidation() {
    let mut state = MockDbState::default();
    state.seed(ResourceName::BranchResource, make_branch(1, "BA", "Branch A", "Branch A"));
    state.seed(ResourceName::BranchResource, make_branch(2, "BB", "Branch B", "Branch B"));
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 1,
                "name": "SuperAdmin",
                "email": "sa@narayani.test",
                "role": "SuperAdmin",
                "allBranches": true,
            })),
            external_content: None,
            sangh_branch: None,
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(20),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 20,
                "name": "Branch A Operator",
                "email": "op20@narayani.test",
                "role": "Operator",
                "sanghBranch": "Branch A",
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleResource,
        DatabaseResource {
            id: Some(701),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": 7001,
                "VehicleNumber": "NA-01-KHA-7001",
                "VehicleType": "Truck",
                "sanghBranch": "Branch A",
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleResource,
        DatabaseResource {
            id: Some(702),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": 7002,
                "VehicleNumber": "NA-02-KHA-7002",
                "VehicleType": "Truck",
                "sanghBranch": "Branch B",
            })),
            external_content: None,
            sangh_branch: Some("Branch B".to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(401),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 401,
                "receiptNumber": "BA.401",
                "fiscalYear": "2083/84",
                "paymentDate": "2083-05-10",
                "billingDate": "2083-05-10",
                "status": "PAID",
                "sanghBranch": "Branch A",
                "totalAmount": 500.0,
                "branch": { "id": 1, "name": "Branch A", "code": "BA" },
                "vehicle": { "id": 7001, "vehicleNumber": "NA-01-KHA-7001" }
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(402),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 402,
                "receiptNumber": "BB.402",
                "fiscalYear": "2083/84",
                "paymentDate": "2083-05-10",
                "billingDate": "2083-05-10",
                "status": "PAID",
                "sanghBranch": "Branch B",
                "totalAmount": 900.0,
                "branch": { "id": 2, "name": "Branch B", "code": "BB" },
                "vehicle": { "id": 7002, "vehicleNumber": "NA-02-KHA-7002" }
            })),
            external_content: None,
            sangh_branch: Some("Branch B".to_string()),
        },
    );

    // Seed Branch A Operator policy WITHOUT BillResource:read so initial read hits 403 & populates neg authz cache.
    let mut op_pol = narayani_auth::default_cashier_policy("branch-a", Vec::new(), None);
    op_pol.role = "Operator".to_string();
    op_pol.allow.remove("BillResource");
    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(50),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(serde_json::to_value(&op_pol).unwrap()),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );
    let admin_pol = narayani_auth::default_admin_policy("branch-a", None);
    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(51),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(serde_json::to_value(&admin_pol).unwrap()),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        },
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }
    permissions::hydrate_role_policies(&s_data).await;

    let app = test::init_service(
        App::new()
            .app_data(s_data)
            .service(
                web::scope("/api/v1/permissions")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::Operator,
                        Roles::Admin,
                        Roles::SuperAdmin,
                    ]))
                    .configure(permissions::configure_routes),
            )
            .service(
                web::scope("/api/v1/bills")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::Operator,
                        Roles::Admin,
                        Roles::SuperAdmin,
                    ]))
                    .route("/list", web::get().to(views::bills_list_handler)),
            )
            .service(
                web::scope("/api/v1")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::Operator,
                        Roles::Admin,
                        Roles::SuperAdmin,
                    ]))
                    .route("/read/{resource_name}/{id}", web::get().to(actions::read))
                    .route("/update/{resource_name}/{id}", web::put().to(actions::update)),
            ),
    )
    .await;

    let sa_tok = auth::create_jwt_with_tenant_context(
        "sa@narayani.test",
        &Roles::SuperAdmin,
        Some(1),
        Some("SuperAdmin".into()),
        Some("all".into()),
        None,
    )
    .unwrap();
    let op_tok = auth::create_jwt_with_tenant_routes_and_branch(
        "op20@narayani.test",
        &Roles::Operator,
        Some(20),
        Some("Operator".into()),
        Some("branch-a".into()),
        Some("Branch A".into()),
        None,
        Some("1".into()),
    )
    .unwrap();

    let admin_tok_a = auth::create_jwt_with_tenant_routes_and_branch(
        "admin-a@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".into()),
        Some("branch-a".into()),
        Some("Branch A".into()),
        None,
        Some("1".into()),
    )
    .unwrap();

    // 1. Tenant isolation: Branch A admin requesting ?sanghBranch=Branch B only sees Branch A bills
    let iso_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Branch%20B")
            .insert_header(("Authorization", format!("Bearer {admin_tok_a}")))
            .to_request(),
    )
    .await;
    assert_eq!(iso_resp.status(), StatusCode::OK);
    let iso_json: Value = serde_json::from_slice(&test::read_body(iso_resp).await).unwrap();
    assert_eq!(iso_json["total"], 1);
    assert_eq!(iso_json["rows"][0]["receiptNumber"], "BA.401");

    // 2. Negative authz cache: initial & repeated read -> 403 Forbidden
    for attempt in 0..2 {
        let denied = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/read/BillResource/all")
                .insert_header(("Authorization", format!("Bearer {op_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(
            denied.status(),
            StatusCode::FORBIDDEN,
            "attempt {attempt} must deny BillResource:read"
        );
    }

    // 3. PermissionResource mutation grants BillResource:read -> cache invalidates -> 200 OK
    let grant_resp = test::call_service(
        &app,
        test::TestRequest::put()
            .uri("/api/v1/permissions/50")
            .insert_header(("Authorization", format!("Bearer {sa_tok}")))
            .set_json(json!({
                "tenantId": "branch-a",
                "role": "Operator",
                "status": "ACTIVE",
                "allow": { "BillResource": ["read"] }
            }))
            .to_request(),
    )
    .await;
    assert_eq!(grant_resp.status(), StatusCode::OK);

    let allowed = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/read/BillResource/all")
            .insert_header(("Authorization", format!("Bearer {op_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(allowed.status(), StatusCode::OK);
    let allowed_body: Value = serde_json::from_slice(&test::read_body(allowed).await).unwrap();
    let arr = allowed_body.as_array().expect("BillResource list");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], 401);

    // 4. UserResource mutation invalidates negative authz cache too (denied VehicleResource:read -> role promoted to Admin -> 200 OK)
    let veh_denied = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/read/VehicleResource/all")
            .insert_header(("Authorization", format!("Bearer {op_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(veh_denied.status(), StatusCode::FORBIDDEN);

    let user_upd = test::call_service(
        &app,
        test::TestRequest::put()
            .uri("/api/v1/update/UserResource/20")
            .insert_header(("Authorization", format!("Bearer {sa_tok}")))
            .set_json(json!({
                "resource_name": "UserResource",
                "sanghBranch": "Branch A",
                "inner_content": {
                    "id": 20,
                    "name": "Branch A Operator",
                    "email": "op20@narayani.test",
                    "role": "Admin",
                    "sanghBranch": "Branch A",
                    "branchId": "1"
                }
            }))
            .to_request(),
    )
    .await;
    assert_eq!(user_upd.status(), StatusCode::OK);

    let admin_tok_20 = auth::create_jwt_with_tenant_routes_and_branch(
        "op20@narayani.test",
        &Roles::Admin,
        Some(20),
        Some("Admin".into()),
        Some("branch-a".into()),
        Some("Branch A".into()),
        None,
        Some("1".into()),
    )
    .unwrap();
    let veh_allowed = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/read/VehicleResource/all")
            .insert_header(("Authorization", format!("Bearer {admin_tok_20}")))
            .to_request(),
    )
    .await;
    assert_eq!(veh_allowed.status(), StatusCode::OK);
}

#[actix_web::test]
async fn contract_members_path_fiscal_year_cache_isolation() {
    let tenant = "Loadboard sthaniya";
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::BranchResource,
        make_branch(1, "MAIN", "Main Branch", tenant),
    );
    state.seed(
        ResourceName::SettingResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "schemaVersion": 1,
                "sanghCode": "LB",
                "sanghBranch": tenant,
                "fiscalYear": { "currentFiscalYear": "2083/84" }
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 2,
                "name": "Tenant Admin",
                "email": "admin-fy@narayani.test",
                "role": "Admin",
                "sanghBranch": tenant,
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    let slug = narayani_auth::normalize_tenant_id(tenant);
    let admin_pol = narayani_auth::default_admin_policy(&slug, None);
    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(serde_json::to_value(admin_pol).unwrap()),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    // Seed 3 vehicles: v5101 active ONLY in 2083/84; v5102 and v5103 active ONLY in 2081/82.
    for (idx, vid, plate, fy, pdate) in [
        (1, 5101, "NA-01-KHA-5101", "2083/84", "2083-05-15"),
        (2, 5102, "NA-01-KHA-5102", "2081/82", "2081-05-15"),
        (3, 5103, "NA-01-KHA-5103", "2081/82", "2081-06-10"),
    ] {
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(100 + idx),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": vid,
                    "VehicleNumber": plate,
                    "NormalizedVehicleNumber": plate,
                    "VehicleType": "Truck",
                    "sanghBranch": tenant,
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(300 + idx),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "id": 300 + idx,
                    "receiptNumber": format!("MAIN.{}", 300 + idx),
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": fy,
                    "paymentDate": pdate,
                    "billingDate": pdate,
                    "paymentMethod": "Cash",
                    "status": "PAID",
                    "sanghBranch": tenant,
                    "totalAmount": 1000.0,
                    "branch": { "id": 1, "name": "Main Branch", "code": "MAIN" },
                    "vehicle": { "id": vid, "vehicleNumber": plate, "vehicleType": "Truck" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }
    permissions::hydrate_role_policies(&s_data).await;

    let app = test::init_service(
        App::new().app_data(s_data).service(
            web::scope("/api/v1/members")
                .wrap(AuthMiddleware::with_roles(&[
                    Roles::User,
                    Roles::Admin,
                    Roles::SuperAdmin,
                ]))
                .configure(members::configure_routes),
        ),
    )
    .await;

    let admin_tok = auth::create_jwt_with_tenant_routes_and_branch(
        "admin-fy@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".into()),
        Some(tenant.into()),
        Some(tenant.into()),
        None,
        Some("1".into()),
    )
    .unwrap();

    // 1. Warm default FY (2083/84) with empty query string -> 1 active vehicle (5101)
    let resp_default = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/members/total_active_users")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(resp_default.status(), StatusCode::OK);
    let etag_default = resp_default
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .expect("default ETag")
        .to_string();
    let rows_default: Value = serde_json::from_slice(&test::read_body(resp_default).await).unwrap();
    let arr_default = rows_default.as_array().expect("default array");
    assert_eq!(arr_default.len(), 1);
    assert_eq!(arr_default[0]["vehicleNumber"], "NA-01-KHA-5101");

    // 2. Request path FY 2081/82 with empty query string -> must NOT collide in MEMBERS_BYTES_CACHE
    let resp_2081 = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/members/total_active_users/2081%2F82")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(resp_2081.status(), StatusCode::OK);
    let etag_2081 = resp_2081
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .expect("2081/82 ETag")
        .to_string();
    assert_ne!(
        etag_2081, etag_default,
        "path FY 2081/82 must produce a distinct ETag from default FY"
    );
    let rows_2081: Value = serde_json::from_slice(&test::read_body(resp_2081).await).unwrap();
    let arr_2081 = rows_2081.as_array().expect("2081/82 array");
    assert_eq!(arr_2081.len(), 2);
    let plates_2081: Vec<&str> = arr_2081
        .iter()
        .filter_map(|r| r["vehicleNumber"].as_str())
        .collect();
    assert!(plates_2081.contains(&"NA-01-KHA-5102"));
    assert!(plates_2081.contains(&"NA-01-KHA-5103"));

    // 3. Re-request default FY and verify 2081/82 ETag does not falsely satisfy If-None-Match
    let re_default = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/members/total_active_users")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .insert_header(("If-None-Match", etag_2081.as_str()))
            .to_request(),
    )
    .await;
    assert_eq!(re_default.status(), StatusCode::OK);
    assert_eq!(
        re_default
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok()),
        Some(etag_default.as_str())
    );
    let re_default_rows: Value =
        serde_json::from_slice(&test::read_body(re_default).await).unwrap();
    assert_eq!(re_default_rows.as_array().unwrap().len(), 1);

    // 4. Conditional 304 on path FY succeeds with its own ETag
    let r304_2081 = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/members/total_active_users/2081%2F82")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .insert_header(("If-None-Match", etag_2081.as_str()))
            .to_request(),
    )
    .await;
    assert_eq!(r304_2081.status(), StatusCode::NOT_MODIFIED);
}

#[actix_web::test]
async fn contract_dashboard_overview_cross_role_cache_isolation() {
    let tenant = "Dash Role Isolation";
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::BranchResource,
        make_branch(1, "MAIN", "Main Branch", tenant),
    );
    state.seed(
        ResourceName::SettingResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "schemaVersion": 1,
                "sanghCode": "DRI",
                "sanghBranch": tenant,
                "fiscalYear": { "currentFiscalYear": "2083/84" }
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 10,
                "name": "Tenant Admin",
                "email": "admin-dash@narayani.test",
                "role": "Admin",
                "sanghBranch": tenant,
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    // Branch-unassigned non-admin User in the exact same tenant
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 11,
                "name": "Unassigned User",
                "email": "unassigned-dash@narayani.test",
                "role": "User",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleResource,
        DatabaseResource {
            id: Some(100),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": 6201,
                "VehicleNumber": "NA-01-KHA-6201",
                "VehicleType": "Truck",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(601),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 601,
                "receiptNumber": "MAIN.601",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "paymentDate": "2083-05-15",
                "billingDate": "2083-05-15",
                "paymentMethod": "Cash",
                "status": "PAID",
                "sanghBranch": tenant,
                "totalAmount": 2500.0,
                "branch": { "id": 1, "name": "Main Branch", "code": "MAIN" },
                "items": [{ "feeHead": "Monthly", "amount": 2500.0 }],
                "vehicle": { "id": 6201, "vehicleNumber": "NA-01-KHA-6201", "vehicleType": "Truck" }
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    let slug = narayani_auth::normalize_tenant_id(tenant);
    let admin_pol = narayani_auth::default_admin_policy(&slug, None);
    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(serde_json::to_value(admin_pol).unwrap()),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }
    permissions::hydrate_role_policies(&s_data).await;

    let app = test::init_service(
        App::new().app_data(s_data).service(
            web::scope("/api/v1/dashboard")
                .wrap(AuthMiddleware::with_roles(&[
                    Roles::User,
                    Roles::Admin,
                    Roles::Operator,
                    Roles::SuperAdmin,
                ]))
                .route("/overview", web::get().to(views::dashboard_overview_handler)),
        ),
    )
    .await;

    let admin_tok = auth::create_jwt_with_tenant_routes_and_branch(
        "admin-dash@narayani.test",
        &Roles::Admin,
        Some(10),
        Some("Admin".into()),
        Some(slug.clone()),
        Some(tenant.into()),
        None,
        Some("1".into()),
    )
    .unwrap();
    let unassigned_user_tok = auth::create_jwt_with_tenant_context(
        "unassigned-dash@narayani.test",
        &Roles::User,
        Some(11),
        Some("User".into()),
        Some(slug),
        Some(tenant.into()),
    )
    .unwrap();

    // 1. Warm dashboard/overview cache as Admin -> sees 1 receipt / 2500.0 collection
    let admin_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(admin_resp.status(), StatusCode::OK);
    let admin_etag = admin_resp
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .expect("admin ETag")
        .to_string();
    let admin_json: Value = serde_json::from_slice(&test::read_body(admin_resp).await).unwrap();
    assert_eq!(admin_json["kpis"]["totalReceiptsCount"], 1);
    assert_eq!(admin_json["kpis"]["totalCollectionAmount"], 2500.0);
    assert_eq!(admin_json["recentBillings"].as_array().unwrap().len(), 1);

    // 2. Request same URI as branch-unassigned non-admin User -> must NOT get Admin's cached totals
    let user_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {unassigned_user_tok}")))
            .insert_header(("If-None-Match", admin_etag.as_str()))
            .to_request(),
    )
    .await;
    assert_eq!(user_resp.status(), StatusCode::OK);
    let user_etag = user_resp
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .expect("user ETag")
        .to_string();
    assert_ne!(user_etag, admin_etag);
    let user_json: Value = serde_json::from_slice(&test::read_body(user_resp).await).unwrap();
    assert_eq!(user_json["kpis"]["totalReceiptsCount"], 0);
    assert_eq!(user_json["kpis"]["totalCollectionAmount"], 0.0);
    assert!(user_json["recentBillings"].as_array().unwrap().is_empty());

    // 3. Re-request as User with User's own ETag -> 304 Not Modified
    let user_304 = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {unassigned_user_tok}")))
            .insert_header(("If-None-Match", user_etag.as_str()))
            .to_request(),
    )
    .await;
    assert_eq!(user_304.status(), StatusCode::NOT_MODIFIED);
}

#[actix_web::test]
async fn contract_reports_projection_queue_flush_under_burst() {
    let tenant = "Projection Queue Burst";
    let (s_data_burst, _) = create_offline_mock_server_data_with_state(MockDbState::default()).await;
    let (s_data_tail, _) = create_offline_mock_server_data_with_state(MockDbState::default()).await;

    let make_bill = |id: i32| DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::BillResource),
        inner_content: Some(json!({
            "id": id,
            "receiptNumber": format!("BURST.{id}"),
            "billingType": "MEMBERSHIP",
            "fiscalYear": "2083/84",
            "paymentDate": "2083-05-20",
            "billingDate": "2083-05-20",
            "status": "PAID",
            "sanghBranch": tenant,
            "totalAmount": 500.0,
            "vehicle": {
                "id": 9000 + id,
                "vehicleNumber": format!("NA-01-KHA-{:04}", 1000 + id),
                "vehicleType": "Truck"
            }
        })),
        external_content: None,
        sangh_branch: Some(tenant.to_string()),
    };

    // Populate raw BillResource map in cache WITHOUT projecting into report_index yet.
    {
        let mut cache1 = s_data_burst.cache.write().await;
        let bills1 = cache1.cache.entry(ResourceName::BillResource).or_default();
        for id in 9101..=9132 {
            bills1.insert(id, make_bill(id));
        }
        assert!(cache1.report_index.receipts.is_empty());

        let mut cache2 = s_data_tail.cache.write().await;
        cache2
            .cache
            .entry(ResourceName::BillResource)
            .or_default()
            .insert(9201, make_bill(9201));
        assert!(cache2.report_index.receipts.is_empty());
    }

    // Burst enqueue (including duplicate coalesced IDs + tail sentinel on separate ServerData)
    for id in 9101..=9132 {
        reports::enqueue_report_projection_sync(
            Arc::clone(&s_data_burst.db),
            Arc::clone(&s_data_burst.cache),
            ResourceName::BillResource,
            id,
            false,
            None,
        );
    }
    for id in 9101..=9108 {
        reports::enqueue_report_projection_sync(
            Arc::clone(&s_data_burst.db),
            Arc::clone(&s_data_burst.cache),
            ResourceName::BillResource,
            id,
            false,
            None,
        );
    }
    reports::enqueue_report_projection_sync(
        Arc::clone(&s_data_tail.db),
        Arc::clone(&s_data_tail.cache),
        ResourceName::BillResource,
        9201,
        false,
        None,
    );

    // Flush barrier must wait until ALL prior enqueued tasks (including tail 9201) finish
    reports::flush_report_projection_queue().await;

    {
        let cache1 = s_data_burst.cache.read().await;
        assert!(!cache1.is_reports_dirty());
        for id in 9101..=9132 {
            assert!(
                cache1.report_index.receipts.contains_key(&id),
                "burst bill {id} must be projected before flush barrier returns"
            );
        }

        let cache2 = s_data_tail.cache.read().await;
        assert!(!cache2.is_reports_dirty());
        assert!(
            cache2.report_index.receipts.contains_key(&9201),
            "tail bill 9201 must finish projecting before flush barrier returns"
        );
    }

    // Verify a second burst with delete + concurrent flush waiters also completes cleanly
    {
        let mut cache2 = s_data_tail.cache.write().await;
        cache2
            .cache
            .entry(ResourceName::BillResource)
            .or_default()
            .insert(9202, make_bill(9202));
        cache2.report_index = Default::default();
    }
    reports::enqueue_report_projection_sync(
        Arc::clone(&s_data_burst.db),
        Arc::clone(&s_data_burst.cache),
        ResourceName::BillResource,
        9101,
        true,
        Some(make_bill(9101)),
    );
    reports::enqueue_report_projection_sync(
        Arc::clone(&s_data_tail.db),
        Arc::clone(&s_data_tail.cache),
        ResourceName::BillResource,
        9202,
        false,
        None,
    );
    tokio::join!(
        reports::flush_report_projection_queue(),
        reports::flush_report_projection_queue(),
    );

    let cache2 = s_data_tail.cache.read().await;
    assert!(cache2.report_index.receipts.contains_key(&9202));
}

#[actix_web::test]
async fn contract_settings_insurance_eligibility_cold_and_dirty_index_parity() {
    let tenant = "Insurance Eligibility Parity";
    let mut state = MockDbState::default();
    state.seed(
        ResourceName::BranchResource,
        make_branch(1, "MAIN", "Main Branch", tenant),
    );
    state.seed(
        ResourceName::SettingResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "schemaVersion": 1,
                "sanghCode": "IEP",
                "sanghBranch": tenant,
                "fiscalYear": { "currentFiscalYear": "2083/84" },
                "insurance": {
                    "eligibility": {
                        "enabled": true,
                        "ruleIds": ["101", "102"],
                        "minPaidRules": 2
                    }
                }
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 2,
                "name": "Tenant Admin",
                "email": "admin-ins@narayani.test",
                "role": "Admin",
                "sanghBranch": tenant,
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    let slug = narayani_auth::normalize_tenant_id(tenant);
    let admin_pol = narayani_auth::default_admin_policy(&slug, None);
    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(serde_json::to_value(admin_pol).unwrap()),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::VehicleResource,
        DatabaseResource {
            id: Some(100),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": 6101,
                "VehicleNumber": "NA-01-KHA-6101",
                "VehicleType": "Truck",
                "sanghBranch": tenant,
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );
    state.seed(
        ResourceName::BillResource,
        DatabaseResource {
            id: Some(801),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "id": 801,
                "receiptNumber": "MAIN.801",
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "paymentDate": "2083-05-10",
                "billingDate": "2083-05-10",
                "status": "PAID",
                "sanghBranch": tenant,
                "totalAmount": 500.0,
                "vehicle": { "id": 6101, "vehicleNumber": "NA-01-KHA-6101" },
                "items": [{ "ruleId": "101", "feeHeadId": "101", "amount": 500.0 }]
            })),
            external_content: None,
            sangh_branch: Some(tenant.to_string()),
        },
    );

    // Intentionally start COLD: do NOT call cache.load_from_db_runtime() or cache.ensure_reports_fresh()
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    permissions::hydrate_role_policies(&s_data).await;
    assert!(
        s_data.cache.read().await.report_index.receipts.is_empty(),
        "report_index must start unhydrated for cold parity check"
    );

    let app = test::init_service(
        App::new()
            .app_data(s_data.clone())
            .service(
                web::scope("/api/v1/settings")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .configure(settings::configure_routes),
            )
            .service(
                web::scope("/api/v1")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route(
                        "/create/{resource_name}",
                        web::post().to(actions::write_http_payload),
                    )
                    .route(
                        "/update/{resource_name}/{id}",
                        web::put().to(actions::update_http_payload),
                    ),
            ),
    )
    .await;

    let admin_tok = auth::create_jwt_with_tenant_routes_and_branch(
        "admin-ins@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".into()),
        Some(slug),
        Some(tenant.into()),
        None,
        Some("1".into()),
    )
    .unwrap();

    // 1. Cold unhydrated check: must reflect prior BillResource 801 (paid rule "101", missing "102")
    let cold_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/settings/insurance/eligibility/NA-01-KHA-6101?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(cold_resp.status(), StatusCode::OK);
    let cold_json: Value = serde_json::from_slice(&test::read_body(cold_resp).await).unwrap();
    assert_eq!(cold_json["enabled"], true);
    assert_eq!(cold_json["eligible"], false);
    assert_eq!(cold_json["paid_rule_ids"], json!(["101"]));
    assert_eq!(cold_json["matched_rule_ids"], json!(["101"]));
    assert_eq!(cold_json["missing_rule_ids"], json!(["102"]));

    // 2. Mutate BillResource by creating Bill 802 with ruleId "102" via HTTP and clear report_index
    //    to verify parity even when report_index is dirty/desynced after a BillResource mutation.
    let create_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/create/BillResource")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .set_json(json!({
                "id": 802,
                "resource_name": "BillResource",
                "sanghBranch": tenant,
                "inner_content": {
                    "id": 802,
                    "receiptNumber": "MAIN.802",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "paymentDate": "2083-05-12",
                    "billingDate": "2083-05-12",
                    "status": "PAID",
                    "sanghBranch": tenant,
                    "totalAmount": 700.0,
                    "vehicle": { "id": 6101, "vehicleNumber": "NA-01-KHA-6101" },
                    "items": [{ "ruleId": "102", "feeHeadId": "102", "amount": 700.0 }]
                }
            }))
            .to_request(),
    )
    .await;
    assert!(
        create_resp.status().is_success(),
        "create BillResource 802 failed with {}",
        create_resp.status()
    );
    {
        let mut cache = s_data.cache.write().await;
        cache.report_index = Default::default();
    }

    let eligible_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/settings/insurance/eligibility/NA-01-KHA-6101?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(eligible_resp.status(), StatusCode::OK);
    let eligible_json: Value =
        serde_json::from_slice(&test::read_body(eligible_resp).await).unwrap();
    assert_eq!(eligible_json["enabled"], true);
    assert_eq!(eligible_json["eligible"], true);
    assert_eq!(eligible_json["paid_rule_ids"], json!(["101", "102"]));
    assert_eq!(eligible_json["matched_rule_ids"], json!(["101", "102"]));
    assert_eq!(eligible_json["missing_rule_ids"], json!([]));

    // 3. Cancel Bill 802 via update and ensure eligibility immediately flips back to false
    let cancel_resp = test::call_service(
        &app,
        test::TestRequest::put()
            .uri("/api/v1/update/BillResource/802")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .set_json(json!({
                "id": 802,
                "resource_name": "BillResource",
                "sanghBranch": tenant,
                "inner_content": {
                    "id": 802,
                    "receiptNumber": "MAIN.802",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "paymentDate": "2083-05-12",
                    "billingDate": "2083-05-12",
                    "status": "CANCELLED",
                    "sanghBranch": tenant,
                    "totalAmount": 700.0,
                    "vehicle": { "id": 6101, "vehicleNumber": "NA-01-KHA-6101" },
                    "items": [{ "ruleId": "102", "feeHeadId": "102", "amount": 700.0 }]
                }
            }))
            .to_request(),
    )
    .await;
    assert_eq!(cancel_resp.status(), StatusCode::OK);

    let after_cancel = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/settings/insurance/eligibility/NA-01-KHA-6101?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(after_cancel.status(), StatusCode::OK);
    let after_json: Value = serde_json::from_slice(&test::read_body(after_cancel).await).unwrap();
    assert_eq!(after_json["eligible"], false);
    assert_eq!(after_json["paid_rule_ids"], json!(["101"]));
    assert_eq!(after_json["missing_rule_ids"], json!(["102"]));
}
