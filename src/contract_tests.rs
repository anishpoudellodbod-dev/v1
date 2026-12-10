use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
use crate::actions;
use crate::api_stream;
use crate::auth;
use crate::file_upload::serve_public_file;
use narayani_file_upload::FileUploadConfig;
use crate::log::{add_log, rollback_action, ActionType, BillLogEntry};
use crate::middleware::AuthMiddleware;
use crate::permissions;
use crate::reports;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::settings;
use crate::views;
use actix_web::{http::header, http::StatusCode, test, web, App};
use narayani_core::resolve_tenant_header_pair;
use narayani_date::{classify_ad_bs, parse_naive_date_converting_bs_to_ad, DateType};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};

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
