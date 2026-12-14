use crate::access::{
    self,
    test_helpers::{create_offline_mock_server_data_with_state, MockDbState},
};
use crate::actions;
use crate::api_stream;
use crate::audit;
use crate::auth;
use crate::billing_actions;
use crate::dashboard_statistics;
use crate::file_upload;
use crate::log;
use crate::login;
use crate::members;
use crate::middleware::AuthMiddleware;
use crate::permissions;
use crate::reports;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::settings;
use crate::sms;
use crate::tenant_setup;
use crate::tqms_integration;
use crate::vehicle_history::{self, VehicleChangeType, VehicleHistoryChain};
use crate::views;
use crate::ServerData;
use actix_web::{http::StatusCode, test as web_test, web, App};
use narayani_file_upload::FileUploadConfig;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

static PERF_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

const TENANTS: &[(&str, &str)] = &[
    ("Loadboard sthaniya", "LB"),
    ("One Truck Sthaniya", "OT"),
    ("Narayani Sangh", "NS"),
];

fn make_branch(id: i32, code: &str, name: &str, sangh: &str, entity_id: i32) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::BranchResource),
        inner_content: Some(json!({
            "id": id.to_string(),
            "code": code,
            "name": name,
            "status": "ACTIVE",
            "address": "Birgunj",
            "phone": "9800000001",
            "contactPerson": "Branch Manager",
            "sanghBranch": sangh,
            "billingEntityIds": [entity_id],
            "allowManualReceiptAmountOverride": true
        })),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

fn make_setting(id: i32, sangh: &str, sangh_code: &str, fee_head_id: &str, rule_id: &str) -> DatabaseResource {
    DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::SettingResource),
        inner_content: Some(json!({
            "schemaVersion": 1,
            "sanghCode": sangh_code,
            "sanghBranch": sangh,
            "billing": {
                "vat": { "enabled": true, "ratePercent": 13.0, "billingEntityIds": [id] },
                "arrears": {
                    "monthlyPaid": { "enabled": true, "fiscalYear": "2083/84", "feeHeadId": fee_head_id },
                    "paidExpired": { "enabled": true, "billingRuleId": rule_id }
                },
                "linkedFeeRules": { "enabled": true, "rules": [] }
            },
            "fiscalYear": {
                "currentFiscalYear": "2083/84",
                "selector": { "mode": "ACTIVE_PLUS_ARCHIVED", "archivedYears": ["2081/82", "2082/83"] },
                "billingAccess": { "allowPreviousYear": true, "allowNextYear": true, "archivedYears": [] }
            },
            "vehicleManagement": {
                "displacedTagging": { "enabled": true }
            },
            "reports": {
                "mahasang": {
                    "vehicleTypeGroups": [{
                        "name": "Trucks",
                        "vehicleTypes": ["Truck 10 wheeler 17 ton", "Container 6 Wheeler 20 ft", "Bus 34 seater"]
                    }]
                }
            },
            "notifications": {
                "sms": {
                    "enabled": false,
                    "provider": "samayasms",
                    "apiKey": "TEST_KEY",
                    "apiSecret": "TEST_SECRET",
                    "senderId": "TEST",
                    "templates": [
                        {
                            "id": "paid",
                            "name": "Payment Receipt",
                            "smsType": "PAID",
                            "channel": "SMS",
                            "active": true,
                            "content": "Vehicle {vehicleNumber} paid NPR {amount} valid till {expiryBs}."
                        },
                        {
                            "id": "payment-reminder",
                            "name": "Payment Reminder",
                            "smsType": "PAYMENT_REMAINDER",
                            "channel": "SMS",
                            "active": true,
                            "content": "Vehicle {vehicleNumber} due on {dueDateBs}."
                        }
                    ]
                }
            }
        })),
        external_content: None,
        sangh_branch: Some(sangh.to_string()),
    }
}

pub(crate) fn build_realistic_mock_state(
    num_vehicles: usize,
    num_histories: usize,
    num_bills: usize,
    num_members: usize,
) -> MockDbState {
    let mut state = MockDbState::default();

    for (t_idx, (tenant, sangh_code)) in TENANTS.iter().enumerate() {
        let base_id = (t_idx as i32) * 10 + 1;
        state.seed(
            ResourceName::BillingEntityResource,
            DatabaseResource {
                id: Some(base_id),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(json!({
                    "id": base_id,
                    "name": format!("{tenant} Main Entity"),
                    "code": format!("{sangh_code}-ENT1"),
                    "sanghBranch": tenant,
                })),
                external_content: None,
                sangh_branch: Some((*tenant).to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            make_branch(base_id, &format!("{sangh_code}M"), &format!("{tenant} Main"), tenant, base_id),
        );
        state.seed(
            ResourceName::BranchResource,
            make_branch(base_id + 1, &format!("{sangh_code}E"), &format!("{tenant} East"), tenant, base_id),
        );

        let fh_id = 100 + (t_idx as i32) * 10 + 1;
        let br_id = 200 + (t_idx as i32) * 10 + 1;
        state.seed(
            ResourceName::SettingResource,
            make_setting(base_id, tenant, sangh_code, &fh_id.to_string(), &br_id.to_string()),
        );

        for fh_off in 0..3 {
            let cur_fh = fh_id + fh_off;
            let name = match fh_off {
                0 => "Sadahitkosh Sulka",
                1 => "Membership Renewal",
                _ => "Emergency Fund",
            };
            state.seed(
                ResourceName::BillingRuleResource,
                DatabaseResource {
                    id: Some(cur_fh),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "id": cur_fh,
                        "resourceType": "FEE_HEAD",
                        "name": name,
                        "code": format!("FH-{cur_fh}"),
                        "status": "ACTIVE",
                        "displayOrder": fh_off + 1,
                        "fiscalYear": "2083/84",
                        "sanghBranch": tenant,
                    })),
                    external_content: None,
                    sangh_branch: Some((*tenant).to_string()),
                },
            );
        }

        for br_off in 0..2 {
            let cur_br = br_id + br_off;
            state.seed(
                ResourceName::BillingRuleResource,
                DatabaseResource {
                    id: Some(cur_br),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "id": cur_br,
                        "resourceType": "BILLING_RULE",
                        "feeHeadId": fh_id + br_off,
                        "billingEntityId": base_id,
                        "vehicleType": if br_off == 0 { "Truck 10 wheeler 17 ton" } else { "Bus 34 seater" },
                        "amount": if br_off == 0 { 2000.0 } else { 1500.0 },
                        "billingPeriod": "MONTH",
                        "status": "ACTIVE",
                        "fiscalYear": "2083/84",
                        "sanghBranch": tenant,
                    })),
                    external_content: None,
                    sangh_branch: Some((*tenant).to_string()),
                },
            );
        }

        for (c_off, (cname, vtypes)) in [
            ("Tipper and Truck", vec!["Truck 10 wheeler 17 ton", "Container 6 Wheeler 20 ft"]),
            ("Bus", vec!["Bus 34 seater", "Bus 27 seater"]),
        ]
        .iter()
        .enumerate()
        {
            let cid = (t_idx as i32) * 10 + (c_off as i32) + 1;
            state.seed(
                ResourceName::VehicleCategoryResource,
                DatabaseResource {
                    id: Some(cid),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "id": cid,
                        "category_name": cname,
                        "vehicle_types": vtypes,
                        "sanghBranch": tenant,
                    })),
                    external_content: None,
                    sangh_branch: Some((*tenant).to_string()),
                },
            );
        }

        let slug = narayani_auth::normalize_tenant_id(tenant);
        let admin_pol = narayani_auth::default_admin_policy(&slug, None);
        let pol_id = (t_idx as i32) * 10 + 1;
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(pol_id),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(serde_json::to_value(admin_pol).unwrap()),
                external_content: None,
                sangh_branch: Some((*tenant).to_string()),
            },
        );
        let op_pol = narayani_auth::default_cashier_policy(&slug, Vec::new(), None);
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(pol_id + 1),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(serde_json::to_value(op_pol).unwrap()),
                external_content: None,
                sangh_branch: Some((*tenant).to_string()),
            },
        );
    }

    state.seed(
        ResourceName::PermissionResource,
        DatabaseResource {
            id: Some(901),
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: Some(json!({
                "userId": 2,
                "userRole": "Admin",
                "sthaniyaBranch": "Loadboard sthaniya",
                "allowed": [{ "actions": "all", "resources": "all" }]
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        },
    );

    // Users (SuperAdmin id=1 + per-tenant Admins/Operators)
    state.seed(
        ResourceName::UserResource,
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": 1,
                "name": "Platform SuperAdmin",
                "email": "superadmin@narayani.test",
                "password": "Password@123",
                "role": "SuperAdmin",
                "allBranches": true,
                "branchId": "1",
            })),
            external_content: None,
            sangh_branch: None,
        },
    );

    for i in 2..=30i32 {
        let (tenant, _) = TENANTS[(i as usize) % TENANTS.len()];
        let role = if i % 3 == 0 {
            "Operator"
        } else if i % 5 == 0 {
            "User"
        } else {
            "Admin"
        };
        let branch_id = (((i as usize) % TENANTS.len()) * 10 + 1).to_string();
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(i),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": i,
                    "name": format!("User {i}"),
                    "email": format!("user{i}@narayani.test"),
                    "password": "Password@123",
                    "role": role,
                    "sanghBranch": tenant,
                    "branchId": branch_id,
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    let vtypes = [
        "Truck 10 wheeler 17 ton",
        "Container 6 Wheeler 20 ft",
        "Bus 34 seater",
        "Bus 27 seater",
    ];

    // Vehicles
    for idx in 0..num_vehicles {
        let db_id = 1000 + idx as i32;
        let vid = 36000 + idx as i32;
        let (tenant, _) = TENANTS[idx % TENANTS.len()];
        let plate = format!("NA-{:02}-KHA-{:04}", (idx % 9) + 1, 1000 + idx);
        let owner_name = format!("Owner {}", idx % 45);
        let is_displaced = idx % 20 == 0;
        let is_blacklisted = idx % 25 == 0;
        let mut tags: Vec<&str> = Vec::new();
        if is_displaced {
            tags.push("displaced");
        }
        if is_blacklisted {
            tags.push("blacklisted");
        }
        let day = (idx % 28) + 1;
        let created_time = format!("2026-10-{day:02}T10:15:00Z");

        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(db_id),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": vid,
                    "VehicleNumber": plate,
                    "NormalizedVehicleNumber": plate,
                    "VehicleType": vtypes[idx % vtypes.len()],
                    "sanghBranch": tenant,
                    "isBlacklisted": is_blacklisted,
                    "Registration": { "Status": if is_displaced { "DEREGISTERED" } else { "ACTIVE" } },
                    "Owners": [{
                        "Name": owner_name,
                        "Phone": format!("98410{:05}", idx % 100000),
                        "Address": "Birgunj, Parsa",
                        "OwnerId": 500 + (idx % 45),
                        "Type": "INDIVIDUAL",
                        "SanghBranch": tenant
                    }],
                    "Compliance": {
                        "Insurance": { "ExpiryBs": "2084-06-15", "PolicyNo": format!("INS-{idx}") },
                        "RoutePermit": { "ExpiryBs": "2084-04-01", "Route": "Birgunj-Kathmandu" }
                    },
                    "metadata": {
                        "tags": tags,
                        "isDisplaced": is_displaced,
                    }
                })),
                external_content: Some(json!({ "createdTime": created_time })),
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    // Vehicle History chains
    for idx in 0..num_histories.min(num_vehicles) {
        let db_id = 1000 + idx as i32;
        let vid = 36000 + idx as i32;
        let (tenant, _) = TENANTS[idx % TENANTS.len()];
        let old_plate = format!("BA-{:02}-PA-{:04}", (idx % 9) + 1, 2000 + idx);
        let new_plate = format!("NA-{:02}-KHA-{:04}", (idx % 9) + 1, 1000 + idx);
        let mut chain = VehicleHistoryChain::new(format!("VHIST-PERF-{idx}"));
        let old_snap = json!({
            "VehicleId": vid,
            "VehicleNumber": old_plate,
            "VehicleType": vtypes[idx % vtypes.len()],
            "metadata": { "tags": [] }
        });
        let new_snap = json!({
            "VehicleId": vid,
            "VehicleNumber": new_plate,
            "VehicleType": vtypes[idx % vtypes.len()],
            "metadata": { "tags": if idx % 20 == 0 { vec!["displaced"] } else { vec![] } }
        });
        chain.prepend_node(
            VehicleChangeType::Create,
            Some(db_id),
            None,
            Some(&old_snap),
            Some("admin@narayani.test".to_string()),
            Some("initial".to_string()),
        );
        chain.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(db_id),
            Some(&old_snap),
            Some(&new_snap),
            Some("admin@narayani.test".to_string()),
            Some("re-registered".to_string()),
        );
        state.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(1 + idx as i32),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    // Legacy MemberResource records
    for idx in 0..num_members.min(num_vehicles) {
        let vid = 36000 + idx as i32;
        let (tenant, _) = TENANTS[idx % TENANTS.len()];
        let plate = format!("NA-{:02}-KHA-{:04}", (idx % 9) + 1, 1000 + idx);
        state.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(1 + idx as i32),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "id": 1 + idx,
                    "vehicleId": vid.to_string(),
                    "vehicleNumber": plate,
                    "vehicleType": vtypes[idx % vtypes.len()],
                    "ownerName": format!("Owner {}", idx % 45),
                    "phone": format!("98410{:05}", idx % 100000),
                    "sanghBranch": tenant,
                    "registrationDate": "2083-04-10",
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    // Bills spread across vehicles, tenants, fee heads, fiscal years & months
    for idx in 0..num_bills {
        let v_idx = idx % num_vehicles.max(1);
        let t_idx = v_idx % TENANTS.len();
        let (tenant, sangh_code) = TENANTS[t_idx];
        let base_id = (t_idx as i32) * 10 + 1;
        let fh_id = 100 + (t_idx as i32) * 10 + 1 + ((idx as i32) % 3);
        let vid = 36000 + v_idx as i32;
        // Mix old plate on first half of histories and current plate elsewhere
        let use_old_plate = v_idx < num_histories && idx % 3 == 0;
        let plate = if use_old_plate {
            format!("BA-{:02}-PA-{:04}", (v_idx % 9) + 1, 2000 + v_idx)
        } else {
            format!("NA-{:02}-KHA-{:04}", (v_idx % 9) + 1, 1000 + v_idx)
        };
        let is_2082 = idx % 4 == 0;
        let fy = if is_2082 { "2082/83" } else { "2083/84" };
        let bs_month = ((idx % 12) + 1) as u32;
        let bs_year = if is_2082 { 2082 } else { 2083 };
        let pay_date = format!("{bs_year}-{bs_month:02}-15");
        let period_end = if is_2082 {
            "2026-06-15".to_string()
        } else if idx % 7 == 0 {
            "2026-09-01".to_string()
        } else {
            "2027-06-30".to_string()
        };
        let status = if idx % 30 == 0 { "VOID" } else { "PAID" };
        let amount = 1000.0 + ((idx % 4) as f64) * 500.0;
        let bill_id = 5000 + idx as i32;
        let creator_id = 2 + (idx % 20) as i32;
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(bill_id),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "id": bill_id,
                    "receiptNumber": format!("{sangh_code}M.{bill_id}"),
                    "billingType": if idx % 5 == 0 { "GENERAL" } else { "MEMBERSHIP" },
                    "fiscalYear": fy,
                    "fiscalYearId": fy,
                    "paymentDate": pay_date,
                    "billingDate": pay_date,
                    "periodStart": "2083-04-01",
                    "periodEnd": period_end,
                    "billingMonths": 3,
                    "paymentMethod": if idx % 3 == 0 { "eSewa" } else { "Cash" },
                    "status": status,
                    "sanghBranch": tenant,
                    "subtotal": amount,
                    "discount": 0.0,
                    "vatAmount": 0.0,
                    "totalAmount": amount,
                    "branch": {
                        "id": base_id,
                        "name": format!("{tenant} Main"),
                        "code": format!("{sangh_code}M"),
                    },
                    "createdBy": {
                        "id": creator_id,
                        "name": format!("User {creator_id}"),
                        "email": format!("user{creator_id}@narayani.test"),
                    },
                    "items": [{
                        "feeHeadId": fh_id.to_string(),
                        "feeHead": if fh_id % 10 == 1 { "Sadahitkosh Sulka" } else { "Membership Renewal" },
                        "billingEntity": format!("{tenant} Main Entity"),
                        "billingEntityId": base_id,
                        "amount": amount
                    }],
                    "vehicle": {
                        "id": vid,
                        "vehicleId": vid,
                        "vehicleNumber": plate,
                        "vehicleType": vtypes[v_idx % vtypes.len()],
                        "ownerName": format!("Owner {}", v_idx % 45),
                    }
                })),
                external_content: Some(json!({
                    "createdTime": format!("2026-11-{:02}T09:00:00Z", (idx % 28) + 1)
                })),
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    state
}

async fn setup_offline_server(
    num_vehicles: usize,
    num_histories: usize,
    num_bills: usize,
    num_members: usize,
) -> (web::Data<Arc<ServerData>>, std::path::PathBuf) {
    let state = build_realistic_mock_state(num_vehicles, num_histories, num_bills, num_members);
    let (s_data, _) = create_offline_mock_server_data_with_state(state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        for pol in permissions::find_all_role_policies_in_db(&s_data.db)
            .await
            .unwrap_or_default()
        {
            cache.upsert_role_policy(pol);
        }
        cache.set_permissions_hydrated(true);
        for row in s_data
            .db
            .read_all_resource(ResourceName::PermissionResource)
            .await
            .unwrap_or_default()
        {
            if row
                .inner_content
                .as_ref()
                .is_some_and(|inner| !permissions::is_role_permission_payload(inner))
            {
                if let Some(id) = row.id {
                    cache.write(ResourceName::PermissionResource, id, row);
                }
            }
        }
        cache.ensure_reports_fresh();
    }
    let seq = PERF_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_dir = std::env::temp_dir().join(format!(
        "narayani_perf_uploads_{}_{}",
        std::process::id(),
        seq
    ));
    let _ = std::fs::create_dir_all(&tmp_dir);
    (s_data, tmp_dir)
}

macro_rules! init_all_routes_service {
    ($s_data:expr, $upload_cfg:expr) => {{
        let sa = Roles::SuperAdmin;
        let all_staff = &[Roles::User, Roles::Admin, Roles::Operator, Roles::SuperAdmin];
        let admin_op = &[Roles::Admin, Roles::Operator, Roles::SuperAdmin];
        web_test::init_service(
            App::new()
                .app_data($s_data.clone())
                .app_data(web::Data::new($upload_cfg.clone()))
                .route("/", web::get().to(crate::server_routes))
                .service(
                    web::scope("/api/v1/auth")
                        .route("/login", web::post().to(login::login))
                        .route("/logout", web::post().to(access::logout)),
                )
                .service(
                    web::scope("/api/v1/access")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(access::configure_routes),
                )
                .service(
                    web::scope("/api/v1/permissions")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(permissions::configure_routes),
                )
                .service(
                    web::scope("/api/v1/bootstrap")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("", web::get().to(views::bootstrap_handler)),
                )
                .service(
                    web::scope("/api/v1/dashboard")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("/overview", web::get().to(views::dashboard_overview_handler))
                        .route(
                            "/statistics",
                            web::get().to(dashboard_statistics::get_dashboard_statistics),
                        )
                        .route(
                            "/statistics/{fiscal_year:.*}",
                            web::get().to(dashboard_statistics::get_dashboard_statistics_by_fy),
                        )
                        .service(web::scope("/members").configure(members::configure_routes)),
                )
                .service(
                    web::scope("/api/v1/members")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(members::configure_routes),
                )
                .service(
                    web::scope("/api/v1/sms")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(sms::configure_routes),
                )
                .service(
                    web::scope("/api/v1/tqms")
                        .service(
                            web::resource("/search")
                                .route(web::post().to(tqms_integration::search_vehicles))
                                .wrap(AuthMiddleware::with_roles(all_staff)),
                        )
                        .service(
                            web::resource("/vehicles/batch-compliance")
                                .route(web::post().to(tqms_integration::batch_vehicle_compliance))
                                .wrap(AuthMiddleware::with_roles(all_staff)),
                        ),
                )
                .service(
                    web::scope("/api/v1/streams")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route(
                            "/search/{resource_name}/{search_query}/{search_item}/{limit}/{offset}",
                            web::get().to(api_stream::search),
                        )
                        .route(
                            "/read/{resource_name}/{batch_size}/{offset}/{batch_count}",
                            web::get().to(api_stream::read_all_sse),
                        )
                        .route(
                            "/read/{resource_name}/{batch_size}/{offset}",
                            web::get().to(api_stream::read_all_sse_without_batch_count),
                        )
                        .route(
                            "/read/{resource_name}/{batch_size}",
                            web::get().to(api_stream::read_all_sse_without_offset),
                        )
                        .route(
                            "/read/{resource_name}",
                            web::get().to(api_stream::read_all_sse_default),
                        ),
                )
                // NOTE: /api/integrations/lodbod/v1 is strictly excluded by requirement.
                .service(
                    web::scope("/api/v1/bills")
                        .service(
                            web::resource("/list")
                                .route(web::get().to(views::bills_list_handler))
                                .wrap(AuthMiddleware::with_roles(all_staff)),
                        )
                        .service(
                            web::resource("/by-vehicle")
                                .route(web::get().to(views::bills_by_vehicle_handler))
                                .wrap(AuthMiddleware::with_roles(all_staff)),
                        )
                        .service(
                            web::resource("/create")
                                .route(web::post().to(billing_actions::create_bill))
                                .wrap(AuthMiddleware::with_roles(all_staff)),
                        )
                        .service(
                            web::resource("/modify/{id}")
                                .route(web::put().to(billing_actions::modify_bill))
                                .wrap(AuthMiddleware::with_roles(admin_op)),
                        )
                        .service(
                            web::resource("/delete/{id}")
                                .route(web::delete().to(billing_actions::delete_bill))
                                .wrap(AuthMiddleware::with_role(sa.clone())),
                        )
                        .service(
                            web::resource("/rollback/{id}")
                                .route(web::post().to(billing_actions::rollback_bill))
                                .wrap(AuthMiddleware::with_role(sa.clone())),
                        )
                        .service(
                            web::resource("/logs")
                                .route(web::get().to(billing_actions::get_bill_logs))
                                .wrap(AuthMiddleware::with_role(sa.clone())),
                        )
                        .service(
                            web::resource("/logs/{bill_id}")
                                .route(web::get().to(billing_actions::get_bill_logs_by_bill_id))
                                .wrap(AuthMiddleware::with_role(sa.clone())),
                        ),
                )
                .service(
                    web::scope("/api/v1/billing-rules")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("/active", web::get().to(views::active_billing_rules_handler)),
                )
                .service(
                    web::scope("/api/v1/vehicles/history")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(vehicle_history::configure_routes),
                )
                .service(
                    web::scope("/api/v1/vehicles")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("/list", web::get().to(views::vehicles_list_handler))
                        .route("/owners", web::get().to(views::vehicles_owners_handler))
                        .route(
                            "/compliance/arrears",
                            web::get().to(views::vehicles_compliance_arrears_handler),
                        ),
                )
                .service(
                    web::scope("/api/v1/users")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("/list", web::get().to(views::users_list_handler)),
                )
                .service(
                    web::scope("/api/v1/platform")
                        .wrap(AuthMiddleware::with_role(sa.clone()))
                        .route("/overview", web::get().to(views::platform_overview_handler))
                        .route(
                            "/tenants/admin",
                            web::post().to(tenant_setup::create_tenant_admin_handler),
                        ),
                )
                .service(
                    web::scope("/api/v1/settings")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(settings::configure_routes),
                )
                .service(
                    web::scope("/api/v1/reports")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .configure(reports::configure_routes),
                )
                .service(
                    web::scope("/api/v1/logs")
                        .wrap(AuthMiddleware::with_role(sa.clone()))
                        .configure(log::configure_routes),
                )
                .service(
                    web::scope("/api/v1/audit")
                        .wrap(AuthMiddleware::with_role(sa.clone()))
                        .configure(audit::configure_routes),
                )
                .service(
                    web::scope("/api/v1/migrations")
                        .wrap(AuthMiddleware::with_role(sa))
                        .route("/run", web::post().to(crate::run_migrations_handler)),
                )
                .route("/files/{filename}", web::get().to(file_upload::serve_public_file))
                .route("/uploads/{filename}", web::get().to(file_upload::serve_public_file))
                .service(
                    web::scope("/api/v1/files")
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("/upload", web::post().to(file_upload::upload_file)),
                )
                .service(
                    web::scope("/api/v1")
                        .route("/update/{resource_name}/{id}", web::put().to(actions::update))
                        .route("/delete/{resource_name}/{id}", web::delete().to(actions::delete))
                        .wrap(AuthMiddleware::with_roles(all_staff))
                        .route("/create/{resource_name}", web::post().to(actions::write))
                        .route(
                            "/search/{resource_name}/{search_query}/{search_item}/{limit}",
                            web::get().to(actions::search),
                        )
                        .route(
                            "/read_all/VehicleTypes",
                            web::get().to(tqms_integration::read_all_vehicle_types),
                        )
                        .route("/read/{resource_name}/{id}", web::get().to(actions::read)),
                ),
        )
        .await
    }};
}

fn record_sample(metrics: &mut BTreeMap<&'static str, Vec<u128>>, label: &'static str, ns: u128) {
    metrics.entry(label).or_default().push(ns);
}

fn print_perf_report(suite: &str, metrics: &BTreeMap<&'static str, Vec<u128>>, total_ns: u128) {
    let mut total_reqs = 0usize;
    for (label, samples) in metrics {
        let mut sorted = samples.clone();
        sorted.sort_unstable();
        let n = sorted.len();
        total_reqs += n;
        let sum: u128 = sorted.iter().sum();
        let avg_us = (sum as f64) / (n.max(1) as f64) / 1000.0;
        let p50_us = sorted[n / 2] as f64 / 1000.0;
        let p95_idx = ((n * 95) / 100).min(n.saturating_sub(1));
        let p95_us = sorted[p95_idx] as f64 / 1000.0;
        let secs = (sum as f64) / 1e9;
        let throughput = if secs > 0.0 { (n as f64) / secs } else { 0.0 };
        println!(
            "[PERF][{suite}] {label:<42} iters={n:<4} avg={avg_us:>8.1}us p50={p50_us:>8.1}us p95={p95_us:>8.1}us rps={throughput:>9.1}"
        );
    }
    let total_ms = total_ns as f64 / 1e6;
    let overall_rps = if total_ns > 0 {
        (total_reqs as f64) / (total_ns as f64 / 1e9)
    } else {
        0.0
    };
    println!(
        "[PERF][{suite}] SUMMARY routes={} total_reqs={} total_ms={total_ms:.2}ms overall_rps={overall_rps:.1}",
        metrics.len(),
        total_reqs
    );
}

#[actix_web::test]
async fn test_all_routes_mock_functional_and_perf_report() {
    let (s_data, tmp_dir) = setup_offline_server(120, 40, 300, 40).await;
    let upload_cfg = FileUploadConfig::new(&tmp_dir);
    let app = init_all_routes_service!(s_data, upload_cfg);

    let sa_tok = auth::create_jwt_with_tenant_context(
        "superadmin@narayani.test",
        &Roles::SuperAdmin,
        Some(1),
        Some("SuperAdmin".to_string()),
        Some("all".to_string()),
        None,
    )
    .unwrap();
    let admin_tok = auth::create_jwt_with_tenant_context(
        "user2@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".to_string()),
        Some("Loadboard sthaniya".to_string()),
        Some("Loadboard sthaniya".to_string()),
    )
    .unwrap();

    let mut metrics: BTreeMap<&'static str, Vec<u128>> = BTreeMap::new();
    let suite_start = Instant::now();

    macro_rules! check_get {
        ($label:expr, $uri:expr, $tok:expr) => {{
            let t0 = Instant::now();
            let resp = web_test::call_service(
                &app,
                web_test::TestRequest::get()
                    .uri($uri)
                    .insert_header(("Authorization", format!("Bearer {}", $tok)))
                    .to_request(),
            )
            .await;
            let elapsed = t0.elapsed().as_nanos();
            assert!(
                resp.status().is_success(),
                "GET {} failed with status {}",
                $uri,
                resp.status()
            );
            record_sample(&mut metrics, $label, elapsed);
            resp
        }};
    }

    // 1. Root + Auth (login & disposable logout)
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(&app, web_test::TestRequest::get().uri("/").to_request()).await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "GET /", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({ "email": "user2@narayani.test", "password": "Password@123" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/auth/login", t0.elapsed().as_nanos());

        let disposable_tok = auth::create_jwt_with_role("user3@narayani.test", &Roles::Admin).unwrap();
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/auth/logout")
                .insert_header(("Authorization", format!("Bearer {disposable_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/auth/logout", t0.elapsed().as_nanos());
    }

    // 2. Access & Permissions routes
    check_get!("GET /api/v1/access/me", "/api/v1/access/me", admin_tok);
    check_get!("GET /api/v1/access/branches", "/api/v1/access/branches", sa_tok);
    check_get!("GET /api/v1/access/user/{id}", "/api/v1/access/user/2", admin_tok);
    check_get!("GET /api/v1/access/user/{id}/branches", "/api/v1/access/user/2/branches", sa_tok);
    check_get!("GET /api/v1/permissions/catalog", "/api/v1/permissions/catalog", admin_tok);
    check_get!("GET /api/v1/permissions/me", "/api/v1/permissions/me", admin_tok);
    check_get!("GET /api/v1/permissions", "/api/v1/permissions", sa_tok);
    check_get!(
        "GET /api/v1/permissions/{tenant}/{role}",
        "/api/v1/permissions/loadboard-sthaniya/Admin",
        admin_tok
    );

    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/permissions/check")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({ "resource": "BillResource", "action": "CREATE" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/permissions/check", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/permissions/seed-defaults")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({ "tenantId": "narayani-sangh" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/permissions/seed-defaults", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/permissions/repair")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({}))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/permissions/repair", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/permissions")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "tenantId": "Loadboard sthaniya",
                    "role": "Auditor",
                    "status": "ACTIVE",
                    "allow": { "BillResource": ["READ"] }
                }))
                .to_request(),
        )
        .await;
        assert!(resp.status().is_success(), "create_role_permission {}", resp.status());
        let created_pol: Value = web_test::read_body_json(resp).await;
        record_sample(&mut metrics, "POST /api/v1/permissions", t0.elapsed().as_nanos());

        if let Some(pid) = created_pol.get("id").and_then(Value::as_i64) {
            let t0 = Instant::now();
            let resp = web_test::call_service(
                &app,
                web_test::TestRequest::put()
                    .uri(&format!("/api/v1/permissions/{pid}"))
                    .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                    .set_json(json!({
                        "tenantId": "loadboard-sthaniya",
                        "role": "Auditor",
                        "status": "ACTIVE",
                        "allow": { "BillResource": ["READ"], "ReportResource": ["READ"] }
                    }))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            record_sample(&mut metrics, "PUT /api/v1/permissions/{id}", t0.elapsed().as_nanos());
        }

        // Legacy access permission & branches assignment
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/access/permission")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "user_id": 4,
                    "role": "Admin",
                    "allowed": [{"actions": ["READ"], "resources": ["BillResource"]}],
                    "sanghBranch": "Loadboard sthaniya"
                }))
                .to_request(),
        )
        .await;
        assert!(resp.status().is_success());
        record_sample(&mut metrics, "POST /api/v1/access/permission", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::put()
                .uri("/api/v1/access/user/4")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "allowed": [{"actions": ["READ"], "resources": ["BillResource", "VehicleResource"]}]
                }))
                .to_request(),
        )
        .await;
        assert!(resp.status().is_success());
        record_sample(&mut metrics, "PUT /api/v1/access/user/{id}", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::put()
                .uri("/api/v1/access/user/4/branches")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "sthaniyaBranches": ["Loadboard sthaniya"],
                    "allBranches": false
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "PUT /api/v1/access/user/{id}/branches", t0.elapsed().as_nanos());
    }

    // 3. Bootstrap & Dashboard & Members
    check_get!("GET /api/v1/bootstrap", "/api/v1/bootstrap", admin_tok);
    check_get!(
        "GET /api/v1/dashboard/overview",
        "/api/v1/dashboard/overview?fiscalYear=2083/84",
        admin_tok
    );
    check_get!(
        "GET /api/v1/dashboard/statistics",
        "/api/v1/dashboard/statistics?fiscalYear=2083/84",
        admin_tok
    );
    check_get!(
        "GET /api/v1/dashboard/statistics/{fy}",
        "/api/v1/dashboard/statistics/2083-84",
        admin_tok
    );
    check_get!(
        "GET /api/v1/dashboard/members",
        "/api/v1/dashboard/members?fiscal_year=2083/84",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/counts",
        "/api/v1/members/counts?fiscalYear=2083-2084",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/list?tab=all",
        "/api/v1/members/list?tab=all&fiscalYear=2083-2084&page=1&pageSize=20",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/list?tab=displaced",
        "/api/v1/members/list?tab=displaced&fiscalYear=2083-2084&page=1&pageSize=20",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/list?search",
        "/api/v1/members/list?tab=all&fiscalYear=2083-2084&search=NA-01&page=1&pageSize=20",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members",
        "/api/v1/members?fiscal_year=2083/84",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/total_users",
        "/api/v1/members/total_users?fiscal_year=2083/84&limit=20&offset=0",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/total_active_users",
        "/api/v1/members/total_active_users?fiscal_year=2083/84&limit=20&offset=0",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/new_users",
        "/api/v1/members/new_users?fiscal_year=2083/84&limit=20&offset=0",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/displaced_users",
        "/api/v1/members/displaced_users?fiscal_year=2083/84&limit=20&offset=0",
        admin_tok
    );
    check_get!(
        "GET /api/v1/members/inactive_year",
        "/api/v1/members/inactive_year?fiscal_year=2083/84&limit=20&offset=0",
        admin_tok
    );

    // 4. SMS templates & preview (no outbound SMS)
    check_get!("GET /api/v1/sms/templates", "/api/v1/sms/templates", admin_tok);
    check_get!("GET /api/v1/sms/templates/{id}", "/api/v1/sms/templates/paid", admin_tok);
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/sms/preview")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "receiver": "9841000001",
                    "sms_type": "PAID",
                    "vehicle_number": "NA-01-KHA-1000",
                    "sangh_branch": "Loadboard sthaniya",
                    "expiry_bs": "2084-03-31",
                    "amount": 2000.0
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/sms/preview", t0.elapsed().as_nanos());
    }

    // 5. TQMS cache-mode search & batch-compliance
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/tqms/search")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "page": 1,
                    "page_size": 20,
                    "vehicle_number": "NA-01-KHA-1000"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/tqms/search (cache)", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/tqms/vehicles/batch-compliance")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "vehicleNumbers": ["NA-01-KHA-1000", "NA-04-KHA-1003"]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(
            &mut metrics,
            "POST /api/v1/tqms/vehicles/batch-compliance",
            t0.elapsed().as_nanos(),
        );
    }

    // 6. Streams
    check_get!(
        "GET /api/v1/streams/search",
        "/api/v1/streams/search/VehicleResource/VehicleNumber/NA-01/10/0",
        admin_tok
    );
    check_get!(
        "GET /api/v1/streams/read (batched)",
        "/api/v1/streams/read/VehicleResource/20/0/1",
        admin_tok
    );
    check_get!(
        "GET /api/v1/streams/read (default)",
        "/api/v1/streams/read/BranchResource",
        admin_tok
    );

    // 7. Bills (list, by-vehicle, logs, create -> modify -> rollback -> delete disposable bill)
    check_get!(
        "GET /api/v1/bills/list",
        "/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=20",
        admin_tok
    );
    check_get!(
        "GET /api/v1/bills/by-vehicle",
        "/api/v1/bills/by-vehicle?vehicleNumber=NA-01-KHA-1000",
        admin_tok
    );
    check_get!("GET /api/v1/bills/logs", "/api/v1/bills/logs", sa_tok);
    check_get!("GET /api/v1/bills/logs/{bill_id}", "/api/v1/bills/logs/5000", sa_tok);
    {
        let t0 = Instant::now();
        let create_resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "resource_name": "BillResource",
                    "sanghBranch": "Loadboard sthaniya",
                    "inner_content": {
                        "sanghBranch": "Loadboard sthaniya",
                        "fiscalYear": "2083/84",
                        "billingDate": "2083-05-10",
                        "paymentDate": "2083-05-10",
                        "paymentMethod": "Cash",
                        "billingType": "GENERAL",
                        "status": "PAID",
                        "subtotal": 500.0,
                        "totalAmount": 500.0,
                        "branch": { "id": 1, "name": "Loadboard sthaniya Main", "code": "LBM" },
                        "items": [{ "feeHeadId": "101", "feeHead": "Sadahitkosh Sulka", "amount": 500.0 }],
                        "vehicle": {
                            "id": 36000,
                            "vehicleNumber": "NA-01-KHA-1000",
                            "vehicleType": "Truck 10 wheeler 17 ton",
                            "ownerName": "Owner 0"
                        }
                    }
                }))
                .to_request(),
        )
        .await;
        assert!(create_resp.status().is_success(), "create_bill status {}", create_resp.status());
        let created_bill: Value = web_test::read_body_json(create_resp).await;
        record_sample(&mut metrics, "POST /api/v1/bills/create", t0.elapsed().as_nanos());

        let new_bill_id = created_bill["id"].as_i64().unwrap() as i32;
        let t0 = Instant::now();
        let mod_resp = web_test::call_service(
            &app,
            web_test::TestRequest::put()
                .uri(&format!("/api/v1/bills/modify/{new_bill_id}?forced=true"))
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "resource_name": "BillResource",
                    "sanghBranch": "Loadboard sthaniya",
                    "inner_content": {
                        "sanghBranch": "Loadboard sthaniya",
                        "fiscalYear": "2083/84",
                        "billingDate": "2083-05-11",
                        "paymentDate": "2083-05-11",
                        "paymentMethod": "Cash",
                        "billingType": "GENERAL",
                        "status": "PAID",
                        "subtotal": 600.0,
                        "totalAmount": 600.0,
                        "branch": { "id": 1, "name": "Loadboard sthaniya Main", "code": "LBM" },
                        "items": [{ "feeHeadId": "101", "feeHead": "Sadahitkosh Sulka", "amount": 600.0 }],
                        "vehicle": {
                            "id": 36000,
                            "vehicleNumber": "NA-01-KHA-1000",
                            "vehicleType": "Truck 10 wheeler 17 ton",
                            "ownerName": "Owner 0"
                        }
                    }
                }))
                .to_request(),
        )
        .await;
        assert!(mod_resp.status().is_success(), "modify_bill status {}", mod_resp.status());
        let mod_json: Value = web_test::read_body_json(mod_resp).await;
        record_sample(&mut metrics, "PUT /api/v1/bills/modify/{id}", t0.elapsed().as_nanos());

        let mod_new_id = mod_json["id"].as_i64().unwrap_or(new_bill_id as i64) as i32;
        let t0 = Instant::now();
        let rb_resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri(&format!("/api/v1/bills/rollback/{new_bill_id}"))
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(rb_resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/bills/rollback/{id}", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let del_resp = web_test::call_service(
            &app,
            web_test::TestRequest::delete()
                .uri(&format!("/api/v1/bills/delete/{mod_new_id}"))
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(del_resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "DELETE /api/v1/bills/delete/{id}", t0.elapsed().as_nanos());
    }

    // 8. Billing rules, vehicles, vehicle histories, platform
    check_get!("GET /api/v1/billing-rules/active", "/api/v1/billing-rules/active", admin_tok);
    check_get!(
        "GET /api/v1/vehicles/history",
        "/api/v1/vehicles/history?page=1&pageSize=20&includeSnapshots=false",
        admin_tok
    );
    check_get!(
        "GET /api/v1/vehicles/history/{id}",
        "/api/v1/vehicles/history/NA-01-KHA-1000",
        admin_tok
    );
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/vehicles/history/record")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "changeType": "UPDATE",
                    "previousDbId": 1000,
                    "previousVehicleId": "36000",
                    "previousVehicleNumber": "NA-01-KHA-1000",
                    "newDbId": 1000,
                    "newVehicleId": "36000",
                    "newVehicleNumber": "NA-01-KHA-1000",
                    "snapshot": { "VehicleId": 36000, "VehicleNumber": "NA-01-KHA-1000", "OwnerName": "Owner 0" },
                    "reason": "perf-test"
                }))
                .to_request(),
        )
        .await;
        assert!(resp.status().is_success(), "history record {}", resp.status());
        record_sample(&mut metrics, "POST /api/v1/vehicles/history/record", t0.elapsed().as_nanos());
    }
    check_get!(
        "GET /api/v1/vehicles/list",
        "/api/v1/vehicles/list?page=1&pageSize=25",
        admin_tok
    );
    check_get!(
        "GET /api/v1/vehicles/owners",
        "/api/v1/vehicles/owners?page=1&pageSize=25",
        admin_tok
    );
    check_get!(
        "GET /api/v1/vehicles/compliance/arrears",
        "/api/v1/vehicles/compliance/arrears?view=membership&page=1&pageSize=25",
        admin_tok
    );
    check_get!("GET /api/v1/platform/overview", "/api/v1/platform/overview", sa_tok);
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/admin")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "tenantName": "Perf Test Tenant",
                    "sanghCode": "PT",
                    "admin": {
                        "name": "Perf Tenant Admin",
                        "email": "perf-tenant-admin@narayani.test",
                        "password": "Password@123"
                    },
                    "pdfTemplate": {
                        "branchName": "Perf Test Tenant",
                        "branchSlug": "perf-test-tenant",
                        "layout": "narayani_a4_landscape_v1",
                        "branding": {
                            "organizationName": "Perf Sangh",
                            "officeAddress": "Birgunj",
                            "regionalOfficeText": "Central Office",
                            "organizationPurpose": "Transport Association",
                            "receiptTitle": "Payment Receipt"
                        }
                    },
                    "billingRules": [{
                        "resourceType": "FEE_HEAD",
                        "name": "Sadahitkosh Sulka",
                        "status": "ACTIVE",
                        "fiscalYear": "2083/84"
                    }],
                    "permissions": [{
                        "tenantId": "perf-test-tenant",
                        "role": "Admin",
                        "status": "ACTIVE",
                        "allow": { "BillResource": ["CREATE", "READ"] }
                    }],
                    "settings": {
                        "sanghCode": "PT",
                        "fiscalYear": { "currentFiscalYear": "2083/84" }
                    }
                }))
                .to_request(),
        )
        .await;
        assert!(resp.status().is_success(), "create_tenant_admin {}", resp.status());
        record_sample(&mut metrics, "POST /api/v1/platform/tenants/admin", t0.elapsed().as_nanos());
    }

    // 9. Settings endpoints
    check_get!("GET /api/v1/settings/resolved", "/api/v1/settings/resolved", admin_tok);
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/settings/billing/calculate-vat")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "items": [{ "feeHeadId": "101", "billingEntityId": "1", "amount": 2000.0 }],
                    "discount": 0.0
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/settings/billing/calculate-vat", t0.elapsed().as_nanos());
    }
    check_get!(
        "GET /api/v1/settings/billing/arrears/{v}",
        "/api/v1/settings/billing/arrears/NA-01-KHA-1000",
        admin_tok
    );
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/settings/billing/linked-fees/evaluate")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "fiscalYear": "2083/84",
                    "vehicleId": "36000",
                    "vehicleNumber": "NA-01-KHA-1000",
                    "requestedFeeHeadIds": ["101"]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(
            &mut metrics,
            "POST /api/v1/settings/billing/linked-fees/evaluate",
            t0.elapsed().as_nanos(),
        );
    }
    check_get!(
        "GET /api/v1/settings/receipts/cancellation-check/{id}",
        "/api/v1/settings/receipts/cancellation-check/5000",
        admin_tok
    );
    check_get!(
        "GET /api/v1/settings/insurance/eligibility/{v}",
        "/api/v1/settings/insurance/eligibility/NA-01-KHA-1000",
        admin_tok
    );
    check_get!(
        "GET /api/v1/settings/fiscal-year/selector",
        "/api/v1/settings/fiscal-year/selector",
        admin_tok
    );
    check_get!(
        "GET /api/v1/settings/fiscal-year/access/{fy}",
        "/api/v1/settings/fiscal-year/access/2083-84",
        admin_tok
    );
    check_get!(
        "GET /api/v1/settings/vehicle-management/displaced-tagging",
        "/api/v1/settings/vehicle-management/displaced-tagging",
        admin_tok
    );

    // 10. Reports (JSON + CSV/XLSX exports)
    check_get!("GET /api/v1/reports/filter-options", "/api/v1/reports/filter-options", admin_tok);
    check_get!(
        "GET /api/v1/reports/income",
        "/api/v1/reports/income?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/income/export (csv)",
        "/api/v1/reports/income/export?fiscalYear=2083/84&format=csv",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/income/export (xlsx)",
        "/api/v1/reports/income/export?fiscalYear=2083/84&format=xlsx",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/fee-head-wise",
        "/api/v1/reports/fee-head-wise?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/fee-head-wise/export",
        "/api/v1/reports/fee-head-wise/export?fiscalYear=2083/84&format=xlsx",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/vehicle-category",
        "/api/v1/reports/vehicle-category?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/vehicle-category/export",
        "/api/v1/reports/vehicle-category/export?fiscalYear=2083/84&format=xlsx",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/mahasang",
        "/api/v1/reports/mahasang?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok
    );
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/reports/mahasang")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({ "fiscalYear": "2083/84", "page": 1, "pageSize": 25 }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/reports/mahasang", t0.elapsed().as_nanos());

        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/reports/mahasang/export?format=xlsx")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({ "fiscalYear": "2083/84" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/reports/mahasang/export", t0.elapsed().as_nanos());
    }
    check_get!(
        "GET /api/v1/reports/member-transactions/search",
        "/api/v1/reports/member-transactions/search?q=NA-01",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/member-transactions/{k}",
        "/api/v1/reports/member-transactions/NA-01-KHA-1000",
        admin_tok
    );
    check_get!(
        "GET /api/v1/reports/member-transactions/{k}/export",
        "/api/v1/reports/member-transactions/NA-01-KHA-1000/export?format=xlsx",
        admin_tok
    );

    // 11. Logs, Audit, Migrations
    check_get!("GET /api/v1/logs/actions", "/api/v1/logs/actions?limit=20", sa_tok);
    check_get!(
        "GET /api/v1/logs/actions/{res}",
        "/api/v1/logs/actions/BillResource?limit=20",
        sa_tok
    );
    check_get!("GET /api/v1/audit", "/api/v1/audit?limit=20", sa_tok);
    check_get!("GET /api/v1/audit/summary", "/api/v1/audit/summary", sa_tok);
    check_get!(
        "GET /api/v1/audit/entity/{res}/{id}",
        "/api/v1/audit/entity/BillResource/5000",
        sa_tok
    );
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/migrations/run")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "POST /api/v1/migrations/run", t0.elapsed().as_nanos());
    }

    check_get!(
        "GET /api/v1/users/list",
        "/api/v1/users/list?page=1&pageSize=20",
        admin_tok
    );

    // 12. File upload & serving (strictly inside isolated tempdir)
    {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/files/upload")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header(("Content-Type", "application/pdf"))
                .insert_header(("X-File-Name", "perf-receipt.pdf"))
                .set_payload(b"%PDF-1.4\n%test\n".to_vec())
                .to_request(),
        )
        .await;
        assert!(resp.status().is_success(), "upload status {}", resp.status());
        let upload_json: Value = web_test::read_body_json(resp).await;
        record_sample(&mut metrics, "POST /api/v1/files/upload", t0.elapsed().as_nanos());

        let stored_name = upload_json["data"]["storedName"]
            .as_str()
            .or_else(|| upload_json["storedName"].as_str())
            .unwrap()
            .to_string();
        check_get!("GET /files/{filename}", &format!("/files/{stored_name}"), admin_tok);
        check_get!("GET /uploads/{filename}", &format!("/uploads/{stored_name}"), admin_tok);
    }

    // 13. Generic CRUD, Search & VehicleTypes
    check_get!(
        "GET /api/v1/read/BranchResource/all",
        "/api/v1/read/BranchResource/all",
        admin_tok
    );
    check_get!(
        "GET /api/v1/read/BranchResource/{id}",
        "/api/v1/read/BranchResource/1",
        admin_tok
    );
    check_get!(
        "GET /api/v1/search/VehicleResource",
        "/api/v1/search/VehicleResource/VehicleNumber/NA-01/20",
        admin_tok
    );
    check_get!(
        "GET /api/v1/read_all/VehicleTypes",
        "/api/v1/read_all/VehicleTypes",
        admin_tok
    );
    {
        let t0 = Instant::now();
        let create_resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BranchResource")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "resource_name": "BranchResource",
                    "sanghBranch": "Loadboard sthaniya",
                    "inner_content": {
                        "code": "LB-TEMP",
                        "name": "Temp Branch",
                        "status": "ACTIVE",
                        "sanghBranch": "Loadboard sthaniya",
                        "billingEntityIds": [1]
                    }
                }))
                .to_request(),
        )
        .await;
        assert!(create_resp.status().is_success(), "create BranchResource {}", create_resp.status());
        let created_b: Value = web_test::read_body_json(create_resp).await;
        record_sample(&mut metrics, "POST /api/v1/create/{res}", t0.elapsed().as_nanos());

        if let Some(bid) = created_b["id"].as_i64() {
            let t0 = Instant::now();
            let upd_resp = web_test::call_service(
                &app,
                web_test::TestRequest::put()
                    .uri(&format!("/api/v1/update/BranchResource/{bid}"))
                    .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                    .set_json(json!({
                        "resource_name": "BranchResource",
                        "sanghBranch": "Loadboard sthaniya",
                        "inner_content": {
                            "code": "LB-TEMP",
                            "name": "Temp Branch Updated",
                            "status": "ACTIVE",
                            "sanghBranch": "Loadboard sthaniya",
                            "billingEntityIds": [1]
                        }
                    }))
                    .to_request(),
            )
            .await;
            assert!(upd_resp.status().is_success(), "update BranchResource {}", upd_resp.status());
            record_sample(&mut metrics, "PUT /api/v1/update/{res}/{id}", t0.elapsed().as_nanos());

            let t0 = Instant::now();
            let del_resp = web_test::call_service(
                &app,
                web_test::TestRequest::delete()
                    .uri(&format!("/api/v1/delete/BranchResource/{bid}"))
                    .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                    .to_request(),
            )
            .await;
            assert!(del_resp.status().is_success(), "delete BranchResource {}", del_resp.status());
            record_sample(&mut metrics, "DELETE /api/v1/delete/{res}/{id}", t0.elapsed().as_nanos());
        }
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
    print_perf_report("v1-routes", &metrics, suite_start.elapsed().as_nanos());
}

#[actix_web::test]
#[ignore]
async fn perf_all_routes_sustained_workload() {
    let (s_data, tmp_dir) = setup_offline_server(600, 180, 1500, 200).await;
    let upload_cfg = FileUploadConfig::new(&tmp_dir);
    let app = init_all_routes_service!(s_data, upload_cfg);

    let sa_tok = auth::create_jwt_with_tenant_context(
        "superadmin@narayani.test",
        &Roles::SuperAdmin,
        Some(1),
        Some("SuperAdmin".to_string()),
        Some("all".to_string()),
        None,
    )
    .unwrap();
    let admin_tok = auth::create_jwt_with_tenant_context(
        "user2@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".to_string()),
        Some("Loadboard sthaniya".to_string()),
        Some("Loadboard sthaniya".to_string()),
    )
    .unwrap();

    let mut metrics: BTreeMap<&'static str, Vec<u128>> = BTreeMap::new();
    let suite_start = Instant::now();

    macro_rules! bench_get {
        ($label:expr, $uri:expr, $tok:expr, $iters:expr) => {{
            for _ in 0..$iters {
                let t0 = Instant::now();
                let resp = web_test::call_service(
                    &app,
                    web_test::TestRequest::get()
                        .uri($uri)
                        .insert_header(("Authorization", format!("Bearer {}", $tok)))
                        .to_request(),
                )
                .await;
                let ns = t0.elapsed().as_nanos();
                assert!(resp.status().is_success(), "GET {} -> {}", $uri, resp.status());
                record_sample(&mut metrics, $label, ns);
            }
        }};
    }

    macro_rules! bench_post {
        ($label:expr, $uri:expr, $tok:expr, $body:expr, $iters:expr) => {{
            for _ in 0..$iters {
                let t0 = Instant::now();
                let resp = web_test::call_service(
                    &app,
                    web_test::TestRequest::post()
                        .uri($uri)
                        .insert_header(("Authorization", format!("Bearer {}", $tok)))
                        .set_json($body)
                        .to_request(),
                )
                .await;
                let ns = t0.elapsed().as_nanos();
                assert!(resp.status().is_success(), "POST {} -> {}", $uri, resp.status());
                record_sample(&mut metrics, $label, ns);
            }
        }};
    }

    bench_get!("GET /api/v1/bootstrap", "/api/v1/bootstrap", admin_tok, 40);
    bench_get!("GET /api/v1/access/branches", "/api/v1/access/branches", sa_tok, 40);
    bench_get!("GET /api/v1/permissions", "/api/v1/permissions", sa_tok, 40);
    bench_get!(
        "GET /api/v1/dashboard/overview",
        "/api/v1/dashboard/overview?fiscalYear=2083/84",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/dashboard/statistics",
        "/api/v1/dashboard/statistics?fiscalYear=2083/84",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/members/counts",
        "/api/v1/members/counts?fiscalYear=2083-2084",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/members/list?tab=all",
        "/api/v1/members/list?tab=all&fiscalYear=2083-2084&page=1&pageSize=20",
        admin_tok,
        25
    );
    bench_get!(
        "GET /api/v1/members/list?tab=displaced",
        "/api/v1/members/list?tab=displaced&fiscalYear=2083-2084&page=1&pageSize=20",
        admin_tok,
        25
    );
    bench_get!(
        "GET /api/v1/members",
        "/api/v1/members?fiscal_year=2083/84",
        admin_tok,
        15
    );
    bench_get!(
        "GET /api/v1/bills/list",
        "/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=20",
        admin_tok,
        40
    );
    bench_get!(
        "GET /api/v1/bills/by-vehicle",
        "/api/v1/bills/by-vehicle?vehicleNumber=NA-01-KHA-1000",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/vehicles/list",
        "/api/v1/vehicles/list?page=1&pageSize=25",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/vehicles/owners",
        "/api/v1/vehicles/owners?page=1&pageSize=25",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/vehicles/compliance/arrears",
        "/api/v1/vehicles/compliance/arrears?view=membership&page=1&pageSize=25",
        admin_tok,
        30
    );
    bench_get!(
        "GET /api/v1/vehicles/history",
        "/api/v1/vehicles/history?page=1&pageSize=20&includeSnapshots=false",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/vehicles/history/{id}",
        "/api/v1/vehicles/history/NA-01-KHA-1000",
        admin_tok,
        40
    );
    bench_post!(
        "POST /api/v1/tqms/search (cache)",
        "/api/v1/tqms/search",
        admin_tok,
        json!({ "page": 1, "page_size": 20, "vehicle_number": "NA-01-KHA-1000" }),
        35
    );
    bench_post!(
        "POST /api/v1/tqms/vehicles/batch-compliance",
        "/api/v1/tqms/vehicles/batch-compliance",
        admin_tok,
        json!({ "vehicleNumbers": ["NA-01-KHA-1000", "NA-04-KHA-1003"] }),
        35
    );
    bench_get!(
        "GET /api/v1/settings/billing/arrears/{v}",
        "/api/v1/settings/billing/arrears/NA-01-KHA-1000",
        admin_tok,
        40
    );
    bench_get!(
        "GET /api/v1/settings/resolved",
        "/api/v1/settings/resolved",
        admin_tok,
        50
    );
    bench_get!(
        "GET /api/v1/reports/filter-options",
        "/api/v1/reports/filter-options",
        admin_tok,
        40
    );
    bench_get!(
        "GET /api/v1/reports/income",
        "/api/v1/reports/income?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok,
        40
    );
    bench_get!(
        "GET /api/v1/reports/fee-head-wise",
        "/api/v1/reports/fee-head-wise?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok,
        40
    );
    bench_get!(
        "GET /api/v1/reports/vehicle-category",
        "/api/v1/reports/vehicle-category?fiscalYear=2083/84&page=1&pageSize=25",
        admin_tok,
        40
    );
    bench_post!(
        "POST /api/v1/reports/mahasang",
        "/api/v1/reports/mahasang",
        admin_tok,
        json!({ "fiscalYear": "2083/84", "page": 1, "pageSize": 25 }),
        35
    );
    bench_get!(
        "GET /api/v1/reports/member-transactions/search",
        "/api/v1/reports/member-transactions/search?q=NA-01",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/reports/member-transactions/{k}",
        "/api/v1/reports/member-transactions/NA-01-KHA-1000",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/search/VehicleResource",
        "/api/v1/search/VehicleResource/VehicleNumber/NA-01/20",
        admin_tok,
        35
    );
    bench_get!(
        "GET /api/v1/read/BranchResource/all",
        "/api/v1/read/BranchResource/all",
        admin_tok,
        50
    );
    bench_get!(
        "GET /api/v1/read_all/VehicleTypes",
        "/api/v1/read_all/VehicleTypes",
        admin_tok,
        50
    );
    bench_get!(
        "GET /api/v1/platform/overview",
        "/api/v1/platform/overview",
        sa_tok,
        35
    );
    bench_get!("GET /api/v1/logs/actions", "/api/v1/logs/actions?limit=20", sa_tok, 40);
    bench_get!("GET /api/v1/audit", "/api/v1/audit?limit=20", sa_tok, 40);

    let _ = std::fs::remove_dir_all(&tmp_dir);
    print_perf_report("v1-sustained", &metrics, suite_start.elapsed().as_nanos());
}

#[actix_web::test]
#[ignore]
async fn perf_users_list_sustained() {
    let mut db_state = build_realistic_mock_state(20, 5, 20, 10);

    for u_idx in 0..500i32 {
        let uid = 950_000 + u_idx;
        let t_idx = (u_idx as usize) % TENANTS.len();
        let (tenant, sangh_code) = TENANTS[t_idx];
        let base_branch_id = (t_idx as i32) * 10 + 1;
        let role = match u_idx % 5 {
            0 => "Admin",
            1 | 2 => "Operator",
            _ => "Cashier",
        };
        let status = if u_idx % 9 == 0 { "INACTIVE" } else { "ACTIVE" };
        let email = format!("perfuser{uid}@narayani.test");
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(uid),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": uid.to_string(),
                    "name": format!("Perf User {:04} ({})", u_idx, sangh_code),
                    "email": email,
                    "role": role,
                    "status": status,
                    "branchId": base_branch_id.to_string(),
                    "password": "perf-secret-password",
                    "sanghBranch": tenant,
                })),
                external_content: Some(json!({
                    "createdTime": format!("2026-10-{:02}T09:00:00Z", (u_idx % 28) + 1)
                })),
                sangh_branch: Some(tenant.to_string()),
            },
        );
    }

    let (s_data, _) = create_offline_mock_server_data_with_state(db_state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        cache.ensure_reports_fresh();
    }

    // Seed 5,000 paired login events (2,500 Audit + 2,500 ActionLog -> 2,500 coalesced logins across 500 users;
    // plus 2,500 extra audit attempts for full 5,000 login event coverage).
    let mut audit_batch = Vec::with_capacity(5000);
    let mut action_batch = Vec::with_capacity(2500);
    for l_idx in 0..5000i32 {
        let u_idx = l_idx % 500;
        let uid = 950_000 + u_idx;
        let t_idx = (u_idx as usize) % TENANTS.len();
        let (tenant, _) = TENANTS[t_idx];
        let day = 1 + ((l_idx / 24) % 28);
        let hour = (l_idx % 24) as u32;
        let sec = (l_idx % 60) as u32;
        let ts = format!("2026-11-{day:02}T{hour:02}:10:{sec:02}.000Z");
        let status_code = if l_idx % 10 == 0 { 401 } else { 200 };
        let email = format!("perfuser{uid}@narayani.test");
        audit_batch.push(audit::AuditTrailEntry {
            schema_version: audit::AUDIT_SCHEMA_VERSION,
            audit_id: format!("AUD-PERF-{l_idx}"),
            timestamp: ts.clone(),
            category: audit::AuditCategory::Auth,
            action: audit::AuditAction::Login,
            outcome: audit::AuditOutcome::from_status_code(status_code),
            status_code,
            resource_name: Some("UserResource".to_string()),
            resource_id: Some(uid.to_string()),
            actor: audit::AuditActor {
                email: Some(email.clone()),
                user_id: Some(uid),
                role: Some("Admin".to_string()),
                branch: Some(tenant.to_string()),
                ip_address: Some("10.1.0.1".to_string()),
                user_agent: Some("PerfBench/1.0".to_string()),
            },
            request: audit::AuditRequestContext {
                method: Some("POST".to_string()),
                path: Some("/api/v1/auth/login".to_string()),
                request_id: None,
                duration_ms: Some(3),
            },
            summary: format!("Perf login {l_idx}"),
            before_state: None,
            after_state: None,
            changes: Vec::new(),
            metadata: None,
        });
        if l_idx % 2 == 0 {
            action_batch.push(log::ActionLogEntry {
                id: format!("ACTLOG-PERF-{l_idx}"),
                action: log::ResourceActionKind::Login,
                resource_name: Some("UserResource".to_string()),
                resource_id: Some(uid.to_string()),
                performed_by: Some(email),
                user_id: Some(uid),
                role: Some("Admin".to_string()),
                performed_at: ts,
                status_code,
                success: status_code == 200,
                duration_ms: 4,
                details: Some("Perf login action".to_string()),
                metadata: None,
            });
        }
    }
    let idx_ref = crate::user_login_index::global_user_login_index();
    idx_ref.ingest_audit_entries(&audit_batch);
    idx_ref.ingest_action_log_entries(&action_batch);

    let seq = PERF_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_dir = std::env::temp_dir().join(format!(
        "narayani_perf_users_{}_{}",
        std::process::id(),
        seq
    ));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let upload_cfg = FileUploadConfig::new(&tmp_dir);
    let app = init_all_routes_service!(s_data, upload_cfg);

    let sa_tok = auth::create_jwt_with_tenant_context(
        "superadmin@narayani.test",
        &Roles::SuperAdmin,
        Some(1),
        Some("SuperAdmin".to_string()),
        Some("all".to_string()),
        None,
    )
    .unwrap();
    let admin_tok = auth::create_jwt_with_tenant_context(
        "user2@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".to_string()),
        Some("Loadboard sthaniya".to_string()),
        Some("Loadboard sthaniya".to_string()),
    )
    .unwrap();

    // Warmup + capture ETag for 304 benchmark
    let warm_resp = web_test::call_service(
        &app,
        web_test::TestRequest::get()
            .uri("/api/v1/users/list?page=1&pageSize=20")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request(),
    )
    .await;
    assert_eq!(warm_resp.status(), StatusCode::OK);
    let warm_etag = warm_resp
        .headers()
        .get(actix_web::http::header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let mut metrics: BTreeMap<&'static str, Vec<u128>> = BTreeMap::new();
    let suite_start = Instant::now();

    // 1. Warm default page (1,500x)
    for _ in 0..1500 {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri("/api/v1/users/list?page=1&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        let ns = t0.elapsed().as_nanos();
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "GET /users/list (warm default)", ns);
    }

    // 2. Warm sortBy=lastLogin&sortDir=desc&historyLimit=20 over SuperAdmin 500+ users (1,500x)
    for _ in 0..1500 {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri("/api/v1/users/list?page=1&pageSize=20&sortBy=lastLogin&sortDir=desc&historyLimit=20")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        let ns = t0.elapsed().as_nanos();
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "GET /users/list (warm lastLogin SA)", ns);
    }

    // 3. Warm ETag 304 (1,000x)
    for _ in 0..1000 {
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri("/api/v1/users/list?page=1&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header((actix_web::http::header::IF_NONE_MATCH, warm_etag.as_str()))
                .to_request(),
        )
        .await;
        let ns = t0.elapsed().as_nanos();
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
        record_sample(&mut metrics, "GET /users/list (ETag 304)", ns);
    }

    // 4. Uncached varying queries (1,000 unique search/sort/page combinations -> forces cold compute path)
    let sort_cols = ["lastLogin", "loginCount", "name", "email", "branch"];
    for i in 0..1000usize {
        let page = (i % 10) + 1;
        let sort = sort_cols[i % sort_cols.len()];
        let uid_part = 950_000 + (i % 500);
        let uri = if i % 2 == 0 {
            format!("/api/v1/users/list?page={page}&pageSize=20&sortBy={sort}&sortDir=desc&q={uid_part}&historyLimit=10")
        } else {
            format!("/api/v1/users/list?page={page}&pageSize=20&sortBy={sort}&sortDir=desc&historyLimit=10&_cb={i}")
        };
        let t0 = Instant::now();
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri(&uri)
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        let ns = t0.elapsed().as_nanos();
        assert_eq!(resp.status(), StatusCode::OK);
        record_sample(&mut metrics, "GET /users/list (uncached varying)", ns);
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
    print_perf_report("users-list", &metrics, suite_start.elapsed().as_nanos());
}

#[actix_web::test]
#[ignore]
async fn perf_production_scale_read_write_sla() {
    let mut db_state = build_realistic_mock_state(3_000, 600, 10_000, 800);
    for i in 1..=10_500i32 {
        let day = ((i / 380) % 28) + 1;
        let hour = (i / 60) % 24;
        let min = i % 60;
        let entry = audit::AuditTrailEntry {
            schema_version: audit::AUDIT_SCHEMA_VERSION,
            audit_id: format!("AUD-PROD-{i}"),
            timestamp: format!("2026-11-{day:02}T{hour:02}:{min:02}:00Z"),
            category: if i % 3 == 0 {
                audit::AuditCategory::Billing
            } else {
                audit::AuditCategory::Resource
            },
            action: audit::AuditAction::Update,
            outcome: audit::AuditOutcome::Success,
            status_code: 200,
            resource_name: Some("VehicleResource".to_string()),
            resource_id: Some(format!("{}", (i % 3_000) + 1)),
            actor: audit::AuditActor {
                email: Some("admin@narayani.test".to_string()),
                user_id: Some(2),
                role: Some("Admin".to_string()),
                branch: Some("Loadboard sthaniya".to_string()),
                ip_address: Some("10.0.0.1".to_string()),
                user_agent: Some("ProdScaleBench/1.0".to_string()),
            },
            request: audit::AuditRequestContext::default(),
            summary: format!("Prod scale audit {i}"),
            before_state: None,
            after_state: None,
            changes: Vec::new(),
            metadata: None,
        };
        db_state.seed(
            ResourceName::AuditTrailResource,
            DatabaseResource {
                id: Some(i),
                resource_name: Some(ResourceName::AuditTrailResource),
                inner_content: Some(serde_json::to_value(&entry).unwrap()),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
    }

    let (s_data, _) = create_offline_mock_server_data_with_state(db_state).await;
    {
        let mut cache = s_data.cache.write().await;
        cache.load_from_db_runtime(&s_data.db).await;
        for pol in permissions::find_all_role_policies_in_db(&s_data.db)
            .await
            .unwrap_or_default()
        {
            cache.upsert_role_policy(pol);
        }
        cache.set_permissions_hydrated(true);
        for row in s_data
            .db
            .read_all_resource(ResourceName::PermissionResource)
            .await
            .unwrap_or_default()
        {
            if row
                .inner_content
                .as_ref()
                .is_some_and(|inner| !permissions::is_role_permission_payload(inner))
            {
                if let Some(id) = row.id {
                    cache.write(ResourceName::PermissionResource, id, row);
                }
            }
        }
        cache.ensure_reports_fresh();
    }
    audit::init_persistent_audit_trail(s_data.db.clone(), Some(s_data.cache.clone())).await;

    let seq = PERF_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_dir = std::env::temp_dir().join(format!(
        "narayani_prod_sla_{}_{}",
        std::process::id(),
        seq
    ));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let upload_cfg = FileUploadConfig::new(&tmp_dir);
    let app = init_all_routes_service!(s_data, upload_cfg);

    let sa_tok = auth::create_jwt_with_tenant_context(
        "superadmin@narayani.test",
        &Roles::SuperAdmin,
        Some(1),
        Some("SuperAdmin".to_string()),
        Some("all".to_string()),
        None,
    )
    .unwrap();
    let admin_tok = auth::create_jwt_with_tenant_context(
        "user2@narayani.test",
        &Roles::Admin,
        Some(2),
        Some("Admin".to_string()),
        Some("Loadboard sthaniya".to_string()),
        Some("Loadboard sthaniya".to_string()),
    )
    .unwrap();

    let mut read_metrics: BTreeMap<&'static str, Vec<u128>> = BTreeMap::new();
    let mut write_metrics: BTreeMap<&'static str, Vec<u128>> = BTreeMap::new();
    let suite_start = Instant::now();

    macro_rules! sla_get {
        ($label:expr, $uri:expr, $tok:expr) => {{
            // Warm pass
            let warm_resp = web_test::call_service(
                &app,
                web_test::TestRequest::get()
                    .uri($uri)
                    .insert_header(("Authorization", format!("Bearer {}", $tok)))
                    .to_request(),
            )
            .await;
            assert!(
                warm_resp.status().is_success(),
                "Warm GET {} -> {}",
                $uri,
                warm_resp.status()
            );
            for _ in 0..10 {
                let t0 = Instant::now();
                let resp = web_test::call_service(
                    &app,
                    web_test::TestRequest::get()
                        .uri($uri)
                        .insert_header(("Authorization", format!("Bearer {}", $tok)))
                        .to_request(),
                )
                .await;
                let ns = t0.elapsed().as_nanos();
                assert!(
                    resp.status().is_success(),
                    "GET {} -> {}",
                    $uri,
                    resp.status()
                );
                record_sample(&mut read_metrics, $label, ns);
            }
        }};
    }

    macro_rules! sla_post {
        ($label:expr, $uri:expr, $tok:expr, $body:expr) => {{
            let warm_resp = web_test::call_service(
                &app,
                web_test::TestRequest::post()
                    .uri($uri)
                    .insert_header(("Authorization", format!("Bearer {}", $tok)))
                    .set_json($body)
                    .to_request(),
            )
            .await;
            assert!(
                warm_resp.status().is_success(),
                "Warm POST {} -> {}",
                $uri,
                warm_resp.status()
            );
            for _ in 0..10 {
                let t0 = Instant::now();
                let resp = web_test::call_service(
                    &app,
                    web_test::TestRequest::post()
                        .uri($uri)
                        .insert_header(("Authorization", format!("Bearer {}", $tok)))
                        .set_json($body)
                        .to_request(),
                )
                .await;
                let ns = t0.elapsed().as_nanos();
                assert!(
                    resp.status().is_success(),
                    "POST {} -> {}",
                    $uri,
                    resp.status()
                );
                record_sample(&mut read_metrics, $label, ns);
            }
        }};
    }

    sla_get!(
        "GET /api/v1/members/list (all)",
        "/api/v1/members/list?tab=all&fiscalYear=2083/84&page=1&pageSize=20",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/members/list (displaced)",
        "/api/v1/members/list?tab=displaced&fiscalYear=2083/84&page=1&pageSize=20",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/members/counts",
        "/api/v1/members/counts?fiscalYear=2083/84",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/members",
        "/api/v1/members?fiscal_year=2083/84",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/dashboard/statistics",
        "/api/v1/dashboard/statistics?fiscal_year=2083/84",
        admin_tok
    );
    sla_post!(
        "POST /api/v1/reports/mahasang",
        "/api/v1/reports/mahasang",
        admin_tok,
        json!({ "fiscalYear": "2083/84", "page": 1, "pageSize": 25 })
    );
    sla_get!(
        "GET /api/v1/reports/member-transactions/search",
        "/api/v1/reports/member-transactions/search?q=NA-01",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/reports/member-transactions/{k}",
        "/api/v1/reports/member-transactions/NA-01-KHA-1000",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/bills/by-vehicle",
        "/api/v1/bills/by-vehicle?vehicleNumber=NA-01-KHA-1000",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/vehicles/list",
        "/api/v1/vehicles/list?page=1&pageSize=25",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/vehicles/owners",
        "/api/v1/vehicles/owners?page=1&pageSize=25",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/vehicles/compliance/arrears",
        "/api/v1/vehicles/compliance/arrears?view=membership&page=1&pageSize=25",
        admin_tok
    );
    sla_post!(
        "POST /api/v1/tqms/search",
        "/api/v1/tqms/search",
        admin_tok,
        json!({ "page": 1, "page_size": 20, "vehicle_number": "NA-01-KHA-1000" })
    );
    sla_get!(
        "GET /api/v1/access/branches",
        "/api/v1/access/branches",
        sa_tok
    );
    sla_get!(
        "GET /api/v1/bootstrap",
        "/api/v1/bootstrap",
        admin_tok
    );
    {
        for uid in 2..=11i32 {
            let (t_name, _) = TENANTS[(uid as usize) % TENANTS.len()];
            let t_slug = narayani_auth::normalize_tenant_id(t_name);
            let (r_str, r_enum) = if uid % 3 == 0 {
                ("Operator", Roles::Operator)
            } else if uid % 5 == 0 {
                ("User", Roles::User)
            } else {
                ("Admin", Roles::Admin)
            };
            let tok = auth::create_jwt_with_tenant_context(
                &format!("user{uid}@narayani.test"),
                &r_enum,
                Some(uid),
                Some(r_str.to_string()),
                Some(t_slug),
                Some(t_name.to_string()),
            )
            .unwrap();
            let t0 = Instant::now();
            let resp = web_test::call_service(
                &app,
                web_test::TestRequest::get()
                    .uri("/api/v1/bootstrap")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await;
            let ns = t0.elapsed().as_nanos();
            assert_eq!(resp.status(), StatusCode::OK, "cold bootstrap user {uid}");
            record_sample(&mut read_metrics, "GET /api/v1/bootstrap (cold user)", ns);
        }
    }
    sla_get!(
        "GET /api/v1/users/list",
        "/api/v1/users/list?page=1&pageSize=20",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/SettingResource/all",
        "/api/v1/read/SettingResource/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/BillingEntityResource/all",
        "/api/v1/read/BillingEntityResource/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/BranchResource/all",
        "/api/v1/read/BranchResource/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/BillResource/all",
        "/api/v1/read/BillResource/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/UserResource/all",
        "/api/v1/read/UserResource/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/VehicleResource/all",
        "/api/v1/read/VehicleResource/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/read/BillResource/{id}",
        "/api/v1/read/BillResource/5000",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/search/VehicleResource/isBlacklisted/true/all",
        "/api/v1/search/VehicleResource/isBlacklisted/true/all",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/search/VehicleResource/VehicleId/36012/20",
        "/api/v1/search/VehicleResource/VehicleId/36012/20",
        admin_tok
    );
    sla_get!(
        "GET /api/v1/search/VehicleResource/VehicleNumber/NA-01-KHA-1000/20",
        "/api/v1/search/VehicleResource/VehicleNumber/NA-01-KHA-1000/20",
        admin_tok
    );

    // Audit beyond 10,000 + summary
    {
        let warm_audit = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri("/api/v1/audit?offset=10000&limit=20")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(warm_audit.status(), StatusCode::OK);
        let body: Value = web_test::read_body_json(warm_audit).await;
        assert!(
            body["total"].as_u64().unwrap_or(0) >= 10_500,
            "expected total >= 10500, got {}",
            body["total"]
        );
        assert_eq!(
            body["items"].as_array().map_or(0, |a| a.len()),
            20,
            "expected 20 audit items past 10,000"
        );
    }
    sla_get!(
        "GET /api/v1/audit (offset=10000)",
        "/api/v1/audit?offset=10000&limit=20",
        sa_tok
    );
    {
        let warm_sum = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri("/api/v1/audit/summary")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(warm_sum.status(), StatusCode::OK);
        let body: Value = web_test::read_body_json(warm_sum).await;
        assert!(
            body["totalEntries"].as_u64().unwrap_or(0) >= 10_500,
            "expected totalEntries >= 10500, got {}",
            body["totalEntries"]
        );
    }
    sla_get!("GET /api/v1/audit/summary", "/api/v1/audit/summary", sa_tok);

    // Representative write operations (3 iterations each)
    for iter in 0..3 {
        let code = format!("LB-SLA-{iter}");
        let name = format!("SLA Branch {iter}");
        let t0 = Instant::now();
        let create_resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BranchResource")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(json!({
                    "resource_name": "BranchResource",
                    "sanghBranch": "Loadboard sthaniya",
                    "inner_content": {
                        "code": code,
                        "name": name,
                        "status": "ACTIVE",
                        "sanghBranch": "Loadboard sthaniya",
                        "billingEntityIds": [1]
                    }
                }))
                .to_request(),
        )
        .await;
        let create_ns = t0.elapsed().as_nanos();
        assert!(
            create_resp.status().is_success(),
            "create BranchResource -> {}",
            create_resp.status()
        );
        let created_b: Value = web_test::read_body_json(create_resp).await;
        record_sample(&mut write_metrics, "POST /api/v1/create/BranchResource", create_ns);

        if let Some(bid) = created_b["id"].as_i64() {
            let t1 = Instant::now();
            let upd_resp = web_test::call_service(
                &app,
                web_test::TestRequest::put()
                    .uri(&format!("/api/v1/update/BranchResource/{bid}"))
                    .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                    .set_json(json!({
                        "resource_name": "BranchResource",
                        "sanghBranch": "Loadboard sthaniya",
                        "inner_content": {
                            "code": code,
                            "name": format!("SLA Branch Updated {iter}"),
                            "status": "ACTIVE",
                            "sanghBranch": "Loadboard sthaniya",
                            "billingEntityIds": [1]
                        }
                    }))
                    .to_request(),
            )
            .await;
            let upd_ns = t1.elapsed().as_nanos();
            assert!(
                upd_resp.status().is_success(),
                "update BranchResource -> {}",
                upd_resp.status()
            );
            record_sample(&mut write_metrics, "PUT /api/v1/update/BranchResource/{id}", upd_ns);
        }

        let w_idx = 12 * (iter + 1);
        let w_vid = 36000 + w_idx as i32;
        let w_db_id = 1000 + w_idx as i32;
        let w_plate = format!("NA-{:02}-KHA-{:04}", (w_idx % 9) + 1, 1000 + w_idx);
        let t_vupd = Instant::now();
        let v_upd_resp = web_test::call_service(
            &app,
            web_test::TestRequest::put()
                .uri(&format!("/api/v1/update/VehicleResource/{w_db_id}"))
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "resource_name": "VehicleResource",
                    "sanghBranch": "Loadboard sthaniya",
                    "inner_content": {
                        "VehicleId": w_vid,
                        "VehicleNumber": w_plate,
                        "NormalizedVehicleNumber": w_plate,
                        "VehicleType": "Truck 10 wheeler 17 ton",
                        "sanghBranch": "Loadboard sthaniya",
                        "isBlacklisted": false,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": format!("Updated Owner {iter}"),
                            "Phone": "9841000001",
                            "Address": "Birgunj, Parsa",
                            "OwnerId": 500 + (w_idx % 45),
                            "Type": "INDIVIDUAL",
                            "SanghBranch": "Loadboard sthaniya"
                        }],
                        "metadata": { "tags": [], "isDisplaced": false }
                    }
                }))
                .to_request(),
        )
        .await;
        let v_upd_ns = t_vupd.elapsed().as_nanos();
        assert!(
            v_upd_resp.status().is_success(),
            "update VehicleResource -> {}",
            v_upd_resp.status()
        );
        record_sample(
            &mut write_metrics,
            "PUT /api/v1/update/VehicleResource/{id}",
            v_upd_ns,
        );
        let t2 = Instant::now();
        let bill_resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(json!({
                    "resource_name": "BillResource",
                    "sanghBranch": "Loadboard sthaniya",
                    "inner_content": {
                        "sanghBranch": "Loadboard sthaniya",
                        "fiscalYear": "2083/84",
                        "billingDate": format!("2083-05-{:02}", 10 + iter),
                        "paymentDate": format!("2083-05-{:02}", 10 + iter),
                        "paymentMethod": "Cash",
                        "billingType": "GENERAL",
                        "status": "PAID",
                        "subtotal": 500.0,
                        "totalAmount": 500.0,
                        "branch": { "id": 1, "name": "Loadboard sthaniya Main", "code": "LBM" },
                        "items": [{ "feeHeadId": "101", "feeHead": "Sadahitkosh Sulka", "amount": 500.0 }],
                        "vehicle": {
                            "id": w_vid,
                            "vehicleNumber": w_plate,
                            "vehicleType": "Truck 10 wheeler 17 ton",
                            "ownerName": format!("Owner {}", w_idx % 45)
                        }
                    }
                }))
                .to_request(),
        )
        .await;
        let bill_ns = t2.elapsed().as_nanos();
        assert!(
            bill_resp.status().is_success(),
            "create bill -> {}",
            bill_resp.status()
        );
        record_sample(&mut write_metrics, "POST /api/v1/bills/create", bill_ns);
    }

    let total_ns = suite_start.elapsed().as_nanos();
    print_perf_report("v1-prod-scale-reads", &read_metrics, total_ns);
    print_perf_report("v1-prod-scale-writes", &write_metrics, total_ns);

    for (label, samples) in &read_metrics {
        let mut sorted = samples.clone();
        sorted.sort_unstable();
        let n = sorted.len();
        let sum: u128 = sorted.iter().sum();
        let avg_ms = (sum as f64) / (n.max(1) as f64) / 1_000_000.0;
        let p95_idx = ((n * 95) / 100).min(n.saturating_sub(1));
        let p95_ms = (sorted[p95_idx] as f64) / 1_000_000.0;
        assert!(
            avg_ms < 50.0 && p95_ms < 50.0,
            "Read SLA violated for {label}: avg_ms={avg_ms:.2}, p95_ms={p95_ms:.2} (limit 50.0 ms)"
        );
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}
