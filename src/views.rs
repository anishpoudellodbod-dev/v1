use crate::auth::Claims;
use crate::dashboard_statistics::{current_date, get_cached_db_vehicles, DashboardQuery};
use crate::http_cache::{
    if_none_match_matches, is_non_null_tombstone, json_response_with_etag, make_etag,
    query_fingerprint,
};
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::ServerData;
use actix_web::{web, HttpMessage, HttpRequest, HttpResponse};
use chrono::NaiveDate;
use narayani_analytics::dashboard::compute_member_bucket_refs_with_tenant;
use narayani_analytics::reports::common::{
    is_receipt_cancelled_status, matches_payment_method_filter, matches_status_filter, paginate,
    round2, DateBasis, DateRangeFilter,
};
use narayani_analytics::reports::filter_options::build_user_filter_aliases;
use narayani_analytics::reports::resolve_caller_branch_context;
use narayani_billing::is_vehicle_blacklisted;
use narayani_core::{
    extract_sangh_branch_from_resource, extract_string_or_int, normalize_key,
    normalize_vehicle_number, normalize_vehicle_search, primary_sangh_branch,
    split_sangh_branches, TenantContext,
};
use narayani_date::{
    ad_date_str_to_bs_ymd, canonical_fiscal_year_short, parse_fiscal_year_start,
    parse_naive_date_converting_bs_to_ad,
};
use narayani_plate::canonical_normalized_key;
use narayani_settings::{
    current_bs_fiscal_year_start_year, generate_fiscal_year_selector, load_settings_from_resources,
};
use narayani_storage::{ProjectedReceipt, ReportIndex};
use narayani_vehicle_history::{
    extract_current_vehicle_number_field, pick_preferred_display_vehicle_number,
    VehicleHistoryLatestNumberIndex,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

// =========================================================================
// Shared Projection & Hydration Helpers
// =========================================================================

async fn ensure_cache_buckets_loaded(s_data: &ServerData, resources: &[ResourceName]) {
    let mut missing: Vec<ResourceName> = Vec::new();
    {
        let cache = s_data.cache.read().await;
        for &res in resources {
            if matches!(
                res,
                ResourceName::UserResource | ResourceName::PermissionResource
            ) {
                continue;
            }
            let empty_in_cache = cache.read_all(res).map(|v| v.is_empty()).unwrap_or(true);
            if !cache.is_fully_loaded(res) && empty_in_cache {
                missing.push(res);
            }
        }
    }

    if missing.is_empty() {
        return;
    }

    let mut fetched: Vec<(ResourceName, Vec<DatabaseResource>)> = Vec::with_capacity(missing.len());
    for res in missing {
        if let Ok(items) = s_data.db.read_all_resource(res).await {
            fetched.push((res, items));
        }
    }

    if fetched.is_empty() {
        return;
    }

    let mut cache = s_data.cache.write().await;
    for (res, items) in fetched {
        for item in items {
            if let Some(rid) = item.id {
                cache.write(res, rid, item);
            }
        }
        cache.mark_fully_loaded(res);
    }
    cache.ensure_reports_fresh();
}

async fn ensure_reports_fresh_if_needed(s_data: &ServerData) {
    if !s_data.cache.read().await.is_reports_dirty() {
        return;
    }
    let mut cache = s_data.cache.write().await;
    cache.ensure_reports_fresh();
}

async fn load_users_from_db_or_cache(s_data: &ServerData) -> Vec<DatabaseResource> {
    if let Ok(db_users) = s_data.db.read_all_resource(ResourceName::UserResource).await {
        if !db_users.is_empty() {
            return db_users;
        }
    }
    let cache = s_data.cache.read().await;
    cache
        .read_all(ResourceName::UserResource)
        .map(|v| v.into_iter().cloned().collect())
        .unwrap_or_default()
}

fn non_empty_opt<'a>(raw: Option<&'a str>) -> Option<&'a str> {
    raw.map(str::trim).filter(|s| !s.is_empty())
}

fn s_field(obj: &Value, keys: &[&str]) -> String {
    for k in keys {
        if let Some(s) = obj.get(*k).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(n) = extract_string_or_int(obj.get(*k)) {
            if !n.is_empty() {
                return n;
            }
        }
    }
    String::new()
}

fn b_field(obj: &Value, keys: &[&str]) -> bool {
    for k in keys {
        if let Some(b) = obj.get(*k).and_then(Value::as_bool) {
            return b;
        }
    }
    false
}

fn trailing_digits(raw: &str) -> String {
    let rev: String = raw
        .chars()
        .rev()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    rev.chars().rev().collect()
}

#[inline]
fn matches_requested_branch_opt(
    target_branch: Option<&str>,
    target_branch_name: &str,
    filter_lower: Option<&str>,
) -> bool {
    let Some(f) = filter_lower else {
        return true;
    };
    if target_branch.is_some_and(|b| b.trim().eq_ignore_ascii_case(f)) {
        return true;
    }
    !target_branch_name.is_empty() && target_branch_name.trim().eq_ignore_ascii_case(f)
}

fn extract_vehicle_summary_fields(res: &DatabaseResource) -> VehicleProjectedFields {
    let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
    let id = res.id.unwrap_or(0);
    let vehicle_id = extract_string_or_int(inner.get("VehicleId"))
        .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        .unwrap_or_else(|| if id > 0 { id.to_string() } else { String::new() });

    let vehicle_number = s_field(
        inner,
        &[
            "VehicleNumber",
            "vehicleNumber",
            "NormalizedVehicleNumber",
            "normalizedVehicleNumber",
        ],
    );
    let vehicle_type = s_field(inner, &["VehicleType", "vehicleType", "tqmsVehicleType"]);
    let branch = res
        .sangh_branch
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            s_field(inner, &["SanghBranch", "sanghBranch", "sthaniyaBranch"])
        });
    let status = inner
        .pointer("/Registration/Status")
        .or_else(|| inner.pointer("/registration/status"))
        .or_else(|| inner.get("status"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("ACTIVE")
        .to_string();

    let reg_date = inner
        .pointer("/Registration/Date")
        .or_else(|| inner.pointer("/Registration/RegistrationDate"))
        .or_else(|| inner.pointer("/Registration/ExpiryDate"))
        .or_else(|| inner.get("registrationDate"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();

    let mut owner_name = s_field(inner, &["ownerName", "OwnerName", "customerName"]);
    let mut operator_name = s_field(inner, &["operatorName", "sanchalakName", "OperatorName"]);
    let mut phone = s_field(inner, &["phone", "Phone", "ownerPhone"]);
    let mut email = s_field(inner, &["email", "Email"]);
    let mut address = s_field(inner, &["address", "Address"]);
    let mut is_dummy_phone_used = b_field(inner, &["isDummyPhoneUsed", "IsDummyPhoneUsed"]);

    if let Some(owners) = inner
        .get("Owners")
        .or_else(|| inner.get("owners"))
        .and_then(Value::as_array)
    {
        let mut fallback_owner: Option<&Value> = None;
        for o in owners {
            let otype = s_field(o, &["Type", "type"]).to_ascii_lowercase();
            let oname = s_field(o, &["Name", "name"]);
            if (otype.contains("sanchalak") || otype.contains("operator")) && operator_name.is_empty()
            {
                operator_name = oname.clone();
            } else if otype.contains("main") && owner_name.is_empty() {
                owner_name = oname.clone();
                if phone.is_empty() {
                    phone = s_field(o, &["Phone", "phone"]);
                }
                if address.is_empty() {
                    address = s_field(o, &["Address", "address"]);
                }
                if email.is_empty() {
                    email = s_field(o, &["Email", "email"]);
                }
                is_dummy_phone_used = is_dummy_phone_used
                    || b_field(o, &["IsDummyPhoneUsed", "isDummyPhoneUsed"]);
            }
            if fallback_owner.is_none() && !oname.is_empty() {
                fallback_owner = Some(o);
            }
        }
        if owner_name.is_empty() {
            if let Some(o) = fallback_owner {
                owner_name = s_field(o, &["Name", "name"]);
                if phone.is_empty() {
                    phone = s_field(o, &["Phone", "phone"]);
                }
                if address.is_empty() {
                    address = s_field(o, &["Address", "address"]);
                }
                if email.is_empty() {
                    email = s_field(o, &["Email", "email"]);
                }
                is_dummy_phone_used = is_dummy_phone_used
                    || b_field(o, &["IsDummyPhoneUsed", "isDummyPhoneUsed"]);
            }
        }
    }

    let member_number = s_field(inner, &["memberNumber", "membershipNumber", "MemberNumber"]);
    let is_blacklisted = is_vehicle_blacklisted(inner);

    VehicleProjectedFields {
        id,
        vehicle_id,
        vehicle_number,
        vehicle_type,
        owner_name,
        operator_name,
        phone,
        email,
        address,
        branch,
        status,
        reg_date,
        member_number,
        is_dummy_phone_used,
        is_blacklisted,
    }
}

struct VehicleProjectedFields {
    id: i32,
    vehicle_id: String,
    vehicle_number: String,
    vehicle_type: String,
    owner_name: String,
    operator_name: String,
    phone: String,
    email: String,
    address: String,
    branch: String,
    status: String,
    reg_date: String,
    member_number: String,
    is_dummy_phone_used: bool,
    is_blacklisted: bool,
}

async fn enforce_read_resource(
    req: &HttpRequest,
    s_data: &ServerData,
    resource_name: ResourceName,
) -> Option<HttpResponse> {
    let outcome = crate::permissions::enforce_request_permission(
        req,
        s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::READ,
        crate::permissions::extract_branch_id_from_req(req),
    )
    .await;
    if let Some(denied_body) = outcome.denied_body() {
        return Some(crate::permissions::forbidden_response(denied_body));
    }
    None
}

// =========================================================================
// 4.1 GET /api/v1/bootstrap
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapQuery {
    #[serde(alias = "tenant_id")]
    pub tenant_id: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapBranchDto {
    pub id: String,
    pub code: String,
    pub name: String,
    pub status: String,
}

pub async fn bootstrap_handler(
    req: HttpRequest,
    query: web::Query<BootstrapQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(&s_data, &[ResourceName::BranchResource, ResourceName::SettingResource]).await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let caller_is_super_admin = crate::actions::is_super_admin(&req);
    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;

    let cache_ver = {
        let cache = s_data.cache.read().await;
        cache.global_version()
    };
    let caller_sub = claims_opt
        .as_ref()
        .map(|c| c.sub.as_str())
        .unwrap_or("anonymous");
    let caller_uid = claims_opt
        .as_ref()
        .and_then(|c| c.user_id)
        .map(|id| id.to_string())
        .unwrap_or_default();
    let caller_role = claims_opt
        .as_ref()
        .map(Claims::effective_role_name)
        .unwrap_or_else(|| "User".to_string());
    let etag = make_etag(&[
        "bootstrap",
        &cache_ver.to_string(),
        caller_sub,
        &caller_uid,
        &caller_role,
        &format!("{tenant_ctx:?}"),
        q.tenant_id.as_deref().unwrap_or(""),
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    // 1. User identity
    let user_row = if let Some(uid) = claims_opt.as_ref().and_then(|c| c.user_id) {
        crate::access::find_user_by_id_in_db(&s_data.db, uid)
            .await
            .ok()
            .flatten()
    } else if let Some(ref c) = claims_opt {
        crate::access::find_user_by_email_in_db(&s_data.db, &c.sub)
            .await
            .ok()
            .flatten()
    } else {
        None
    };

    let resolved_user_id = user_row
        .as_ref()
        .and_then(|u| u.id)
        .or_else(|| claims_opt.as_ref().and_then(|c| c.user_id));
    let user_inner = user_row.as_ref().and_then(|u| u.inner_content.as_ref());
    let user_name = user_inner
        .map(|i| s_field(i, &["name", "fullName", "username"]))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| caller_sub.to_string());
    let user_email = user_inner
        .map(|i| s_field(i, &["email", "username"]))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| caller_sub.to_string());
    let user_branch_id = user_inner
        .map(|i| s_field(i, &["branchId", "branch_id"]))
        .filter(|s| !s.is_empty());

    let tenant_id = match non_empty_opt(q.tenant_id.as_deref()) {
        Some(t) if caller_is_super_admin || tenant_ctx.allows_branch(Some(t)) => {
            narayani_auth::normalize_tenant_id(t)
        }
        _ => crate::permissions::resolve_request_tenant_id(Some(&req), &s_data).await,
    };

    // 2. Permissions (v1.0 RolePermissionPolicy -> legacy PermissionResource fallback -> null)
    let permissions_val: Value = if caller_is_super_admin {
        json!({
            "superAdmin": true,
            "tenantId": tenant_id,
            "role": narayani_auth::PLATFORM_SUPER_ADMIN_ROLE,
            "schemaVersion": narayani_auth::PERMISSION_SCHEMA_VERSION,
            "status": "ACTIVE",
            "branchIds": [],
            "allow": {},
            "deny": {},
            "requireAudit": []
        })
    } else {
        let cached_v1 = {
            let cache = s_data.cache.read().await;
            cache.get_role_policy(&tenant_id, &caller_role).cloned()
        };
        if let Some(pol) = cached_v1 {
            serde_json::to_value(pol).unwrap_or(Value::Null)
        } else if let Ok(Some(pol)) =
            crate::permissions::find_role_policy_in_db(&s_data.db, &tenant_id, &caller_role).await
        {
            s_data.cache.write().await.upsert_role_policy(pol.clone());
            serde_json::to_value(pol).unwrap_or(Value::Null)
        } else if let Some(uid) = resolved_user_id {
            let cached_legacy = {
                let cache = s_data.cache.read().await;
                crate::access::get_active_permission_from_cache(&cache, uid)
            };
            if let Some(p) = cached_legacy {
                serde_json::to_value(p).unwrap_or(Value::Null)
            } else if let Ok(Some(p)) =
                crate::access::find_permission_by_user_id_in_db(&s_data.db, uid).await
            {
                serde_json::to_value(p).unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        } else {
            Value::Null
        }
    };

    // 3. Access / selectable sthaniya branches
    let has_all_branches = caller_is_super_admin || tenant_ctx.has_all_branches();
    let sthaniya_branches = if has_all_branches {
        crate::access::collect_all_known_sthaniya_branches(&s_data).await
    } else if let Some(assigned) = claims_opt
        .as_ref()
        .map(|c| c.assigned_sangh_branches())
        .filter(|b| !b.is_empty())
    {
        assigned
    } else if let Some(sb) = tenant_ctx.sangh_branch() {
        split_sangh_branches(sb)
    } else {
        Vec::new()
    };

    let active_filter_branch = if tenant_ctx.is_unrestricted_all_branches() {
        Value::Null
    } else {
        tenant_ctx
            .sangh_branch()
            .map(|b| Value::String(b.to_string()))
            .unwrap_or(Value::Null)
    };

    // 4. Branches + Settings + Fiscal Years
    let (branches, mut app_settings) = {
        let cache = s_data.cache.read().await;
        let settings = (*cache.cached_settings_ref()).clone();
        let mut branch_rows: Vec<&DatabaseResource> = cache
            .read_all_scoped(ResourceName::BranchResource, &tenant_ctx)
            .unwrap_or_default()
            .into_iter()
            .filter(|b| is_non_null_tombstone(b))
            .collect();
        branch_rows.sort_by_key(|b| b.id.unwrap_or(i32::MAX));
        let branch_dtos: Vec<BootstrapBranchDto> = branch_rows
            .into_iter()
            .map(|b| {
                let inner = b.inner_content.as_ref().unwrap_or(&Value::Null);
                let id_str = extract_string_or_int(inner.get("id"))
                    .unwrap_or_else(|| b.id.map(|i| i.to_string()).unwrap_or_default());
                let code = s_field(inner, &["code", "BranchCode", "branchCode"]);
                let name = s_field(inner, &["name", "branchName"]);
                let status = s_field(inner, &["status", "Status"]);
                BootstrapBranchDto {
                    id: id_str,
                    code,
                    name,
                    status: if status.is_empty() {
                        "ACTIVE".to_string()
                    } else {
                        status
                    },
                }
            })
            .collect();
        (branch_dtos, settings)
    };

    if !caller_is_super_admin {
        if !app_settings.notifications.sms.api_key.trim().is_empty() {
            app_settings.notifications.sms.api_key = "[REDACTED]".to_string();
        }
        if !app_settings.notifications.sms.api_secret.trim().is_empty() {
            app_settings.notifications.sms.api_secret = "[REDACTED]".to_string();
        }
    }

    let current_start = current_bs_fiscal_year_start_year();
    let fy_selector =
        generate_fiscal_year_selector(&app_settings.fiscal_year.selector, current_start);

    let payload = json!({
        "user": {
            "id": resolved_user_id,
            "name": user_name,
            "email": user_email,
            "role": caller_role,
            "tenantId": tenant_id,
            "branchId": user_branch_id,
        },
        "permissions": permissions_val,
        "access": {
            "isSuperAdmin": caller_is_super_admin,
            "sthaniyaBranches": sthaniya_branches,
            "allBranches": has_all_branches,
            "canSelectAllBranches": caller_is_super_admin,
            "activeFilterBranch": active_filter_branch,
        },
        "branches": branches,
        "fiscalYears": {
            "current": fy_selector.current_fiscal_year,
            "selectable": fy_selector.selectable_years,
            "archived": fy_selector.archived_years,
        },
        "settingsResolved": app_settings,
    });

    json_response_with_etag(&req, &etag, &payload)
}

// =========================================================================
// 4.2 GET /api/v1/dashboard/overview
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DashboardOverviewQuery {
    #[serde(alias = "fiscal_year")]
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
}

const BS_FY_MONTHS: &[(u32, &str)] = &[
    (4, "श्रावण"),
    (5, "भाद्र"),
    (6, "आश्विन"),
    (7, "कार्तिक"),
    (8, "मंसिर"),
    (9, "पौष"),
    (10, "माघ"),
    (11, "फाल्गुन"),
    (12, "चैत्र"),
    (1, "बैशाख"),
    (2, "जेष्ठ"),
    (3, "आषाढ"),
];

pub async fn dashboard_overview_handler(
    req: HttpRequest,
    query: web::Query<DashboardOverviewQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::BranchResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let db_vehicles = get_cached_db_vehicles(&s_data).await;
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let users = load_users_from_db_or_cache(&s_data).await;

    let cache = s_data.cache.read().await;

    let requested_sangh = non_empty_opt(q.sangh_branch.as_deref());
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        requested_sangh,
    );
    let caller = resolve_caller_branch_context(claims_opt.as_ref(), &users, &cache.report_index);
    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "dashboard/overview",
        &cache.global_version().to_string(),
        &format!("{tenant_ctx:?}"),
        caller.assigned_branch_name.as_deref().unwrap_or(""),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let dash_query = DashboardQuery {
        fiscal_year: q.fiscal_year.clone(),
        sangh_branch: q.sangh_branch.clone(),
        ..Default::default()
    };
    let buckets = compute_member_bucket_refs_with_tenant(
        &dash_query,
        &cache,
        &db_vehicles,
        current_date(),
        &tenant_ctx,
    );

    let total_members = buckets.total_users.len();
    let active_members = buckets.total_active_users.len();
    let new_members = buckets.new_users.len();
    let displaced_members = buckets.displaced_users.len();
    let inactive_members = buckets.inactive_year.len();
    let blacklisted_members = buckets
        .total_users
        .iter()
        .filter(|v| v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted))
        .count();

    let target_fy_canon = canonical_fiscal_year_short(&buckets.fiscal_year);
    let eff_branch = caller.effective_branch_lower(q.branch.as_deref());

    let mut matching_receipts: Vec<&ProjectedReceipt> = cache
        .report_index
        .receipts
        .values()
        .filter(|r| {
            if is_receipt_cancelled_status(&r.status) {
                return false;
            }
            if !target_fy_canon.is_empty() && r.fiscal_year_canonical != target_fy_canon {
                return false;
            }
            if !r.sangh_branch.trim().is_empty() && !tenant_ctx.allows_branch(Some(&r.sangh_branch))
            {
                return false;
            }
            caller.matches_receipt(r, eff_branch.as_deref())
        })
        .map(|arc| arc.as_ref())
        .collect();

    let total_collection_amount = round2(
        matching_receipts
            .iter()
            .filter(|r| r.is_paid)
            .map(|r| r.total_amount)
            .sum(),
    );
    let total_receipts_count = matching_receipts.len();

    // Income trend by BS month in FY order
    let start_bs_year = parse_fiscal_year_start(&buckets.fiscal_year).unwrap_or_else(current_bs_fiscal_year_start_year);
    let mut month_slots: Vec<(String, String, f64, usize)> = BS_FY_MONTHS
        .iter()
        .map(|&(m, label)| {
            let bs_yr = if m >= 4 { start_bs_year } else { start_bs_year + 1 };
            (format!("{bs_yr}-{m:02}"), label.to_string(), 0.0, 0)
        })
        .collect();
    let mut slot_pos: HashMap<String, usize> = month_slots
        .iter()
        .enumerate()
        .map(|(i, (k, _, _, _))| (k.clone(), i))
        .collect();

    let mut pm_map: BTreeMap<String, (f64, usize)> = BTreeMap::new();
    let mut fh_map: BTreeMap<String, (String, String, f64, usize)> = BTreeMap::new();

    for r in &matching_receipts {
        let amt = if r.is_paid { r.total_amount } else { 0.0 };

        let date_str = if !r.payment_date_str.is_empty() {
            &r.payment_date_str
        } else {
            &r.billing_date_str
        };
        if let Some((bs_y, bs_m, _)) = ad_date_str_to_bs_ymd(date_str) {
            let key = format!("{bs_y}-{bs_m:02}");
            if let Some(&idx) = slot_pos.get(&key) {
                month_slots[idx].2 += amt;
                month_slots[idx].3 += 1;
            } else {
                let label = BS_FY_MONTHS
                    .iter()
                    .find(|(m, _)| *m == bs_m)
                    .map(|(_, l)| *l)
                    .unwrap_or("Unknown")
                    .to_string();
                let new_idx = month_slots.len();
                slot_pos.insert(key.clone(), new_idx);
                month_slots.push((key, label, amt, 1));
            }
        }

        let pm = if r.payment_method.trim().is_empty() {
            "Unknown".to_string()
        } else {
            r.payment_method.trim().to_string()
        };
        let pm_entry = pm_map.entry(pm).or_insert((0.0, 0));
        pm_entry.0 += amt;
        pm_entry.1 += 1;

        for item in &r.items {
            let fh_id = if !item.fee_head_id.is_empty() {
                item.fee_head_id.clone()
            } else {
                item.fee_title.clone()
            };
            let name = if !item.fee_title.is_empty() {
                item.fee_title.clone()
            } else {
                fh_id.clone()
            };
            if fh_id.is_empty() && name.is_empty() {
                continue;
            }
            let key = format!("{fh_id}::{name}");
            let entry = fh_map.entry(key).or_insert((fh_id, name, 0.0, 0));
            entry.2 += if r.is_paid { item.amount } else { 0.0 };
            entry.3 += 1;
        }
    }

    let income_trend: Vec<Value> = month_slots
        .into_iter()
        .map(|(month, label, amount, count)| {
            json!({
                "month": month,
                "label": label,
                "amount": round2(amount),
                "count": count,
            })
        })
        .collect();

    let mut payment_methods: Vec<Value> = pm_map
        .into_iter()
        .map(|(method, (amount, count))| {
            json!({
                "method": method,
                "amount": round2(amount),
                "count": count,
            })
        })
        .collect();
    payment_methods.sort_by(|a, b| {
        b["amount"]
            .as_f64()
            .unwrap_or(0.0)
            .partial_cmp(&a["amount"].as_f64().unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    let mut fee_head_summary: Vec<Value> = fh_map
        .into_values()
        .map(|(fee_head_id, name, amount, count)| {
            json!({
                "feeHeadId": fee_head_id,
                "name": name,
                "amount": round2(amount),
                "count": count,
            })
        })
        .collect();
    fee_head_summary.sort_by(|a, b| {
        b["amount"]
            .as_f64()
            .unwrap_or(0.0)
            .partial_cmp(&a["amount"].as_f64().unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    let mut vt_counts: BTreeMap<String, usize> = BTreeMap::new();
    for v in cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(v) {
            continue;
        }
        let inner = v.inner_content.as_ref().unwrap_or(&Value::Null);
        let vt = s_field(inner, &["VehicleType", "vehicleType"]);
        let label = if vt.is_empty() {
            "Unknown".to_string()
        } else {
            vt
        };
        *vt_counts.entry(label).or_insert(0) += 1;
    }
    let mut vehicle_breakdown: Vec<(String, usize)> = vt_counts.into_iter().collect();
    vehicle_breakdown.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let vehicle_breakdown_json: Vec<Value> = vehicle_breakdown
        .into_iter()
        .map(|(label, count)| json!({ "label": label, "count": count }))
        .collect();

    matching_receipts.sort_by(|a, b| {
        b.payment_date
            .cmp(&a.payment_date)
            .then_with(|| b.billing_date.cmp(&a.billing_date))
            .then_with(|| b.receipt_id.cmp(&a.receipt_id))
    });
    let recent_billings: Vec<Value> = matching_receipts
        .into_iter()
        .take(10)
        .map(|r| {
            json!({
                "id": r.receipt_id.to_string(),
                "receiptNumber": r.receipt_number,
                "vehicleNumber": r.vehicle_number,
                "customerName": r.customer_name,
                "totalAmount": round2(r.total_amount),
                "billingDate": r.billing_date_str,
                "status": r.status,
                "paymentMethod": r.payment_method,
            })
        })
        .collect();

    let payload = json!({
        "fiscalYear": buckets.fiscal_year,
        "kpis": {
            "totalMembers": total_members,
            "activeMembers": active_members,
            "newMembers": new_members,
            "displacedMembers": displaced_members,
            "inactiveMembers": inactive_members,
            "blacklistedMembers": blacklisted_members,
            "totalCollectionAmount": total_collection_amount,
            "totalReceiptsCount": total_receipts_count,
        },
        "incomeTrend": income_trend,
        "paymentMethods": payment_methods,
        "feeHeadSummary": fee_head_summary,
        "vehicleBreakdown": vehicle_breakdown_json,
        "recentBillings": recent_billings,
    });

    json_response_with_etag(&req, &etag, &payload)
}

// =========================================================================
// 4.3 GET /api/v1/bills/list
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BillsListQuery {
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
    #[serde(alias = "fiscal_year")]
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    pub user: Option<String>,
    pub status: Option<String>,
    #[serde(alias = "payment_method")]
    pub payment_method: Option<String>,
    #[serde(alias = "billing_type")]
    pub billing_type: Option<String>,
    #[serde(alias = "date_from")]
    pub date_from: Option<String>,
    #[serde(alias = "date_to")]
    pub date_to: Option<String>,
    #[serde(alias = "date_basis")]
    pub date_basis: Option<String>,
    pub search: Option<String>,
    #[serde(alias = "sort_by")]
    pub sort_by: Option<String>,
    #[serde(alias = "sort_dir")]
    pub sort_dir: Option<String>,
}

fn printed_copy_count_for_bill(bill_res: Option<&DatabaseResource>) -> usize {
    let Some(inner) = bill_res.and_then(|r| r.inner_content.as_ref()) else {
        return 0;
    };
    if let Some(arr) = inner.get("printHistory").and_then(Value::as_array) {
        return arr.len();
    }
    inner
        .get("printedCopyCount")
        .or_else(|| inner.get("printCount"))
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0)
}

pub async fn bills_list_handler(
    req: HttpRequest,
    query: web::Query<BillsListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::BillResource).await {
        return denied;
    }

    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::BillResource,
            ResourceName::BranchResource,
            ResourceName::BillingRuleResource,
            ResourceName::SettingResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let users = load_users_from_db_or_cache(&s_data).await;

    let cache = s_data.cache.read().await;

    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let caller = resolve_caller_branch_context(claims_opt.as_ref(), &users, &cache.report_index);
    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "bills/list",
        &cache.resource_version(ResourceName::BillResource).to_string(),
        &cache.global_version().to_string(),
        &format!("{tenant_ctx:?}"),
        caller.assigned_branch_name.as_deref().unwrap_or(""),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(10).clamp(1, 100);
    let dr = DateRangeFilter::parse(q.date_from.as_deref(), q.date_to.as_deref());
    let basis = DateBasis::from_opt(q.date_basis.as_deref());
    let eff_branch = caller.effective_branch_lower(q.branch.as_deref());
    let fy_canon = q
        .fiscal_year
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(canonical_fiscal_year_short);
    let btype_filter = q
        .billing_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_ascii_uppercase);
    let user_match = build_user_filter_aliases(q.user.as_deref(), &cache.report_index, &users);

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());

    let mut opt_fys: BTreeSet<String> = BTreeSet::new();
    let mut opt_branches: BTreeSet<String> = BTreeSet::new();
    let mut opt_users: BTreeSet<String> = BTreeSet::new();
    let mut opt_payment_methods: BTreeSet<String> = BTreeSet::new();

    let mut matched: Vec<&ProjectedReceipt> = Vec::new();
    for r in cache.report_index.receipts.values() {
        if !r.sangh_branch.trim().is_empty() && !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
            continue;
        }
        if !caller.matches_receipt(r, None) {
            continue;
        }
        if !r.fiscal_year_canonical.is_empty() {
            opt_fys.insert(r.fiscal_year_canonical.clone());
        }
        if !r.branch_name.trim().is_empty() {
            opt_branches.insert(r.branch_name.trim().to_string());
        }
        if !r.created_by_name.trim().is_empty() {
            opt_users.insert(r.created_by_name.trim().to_string());
        } else if !r.created_by_username.trim().is_empty() {
            opt_users.insert(r.created_by_username.trim().to_string());
        }
        if !r.payment_method.trim().is_empty() {
            opt_payment_methods.insert(r.payment_method.trim().to_string());
        }

        if dr.invalid_range {
            continue;
        }
        if let Some(ref fy) = fy_canon {
            if r.fiscal_year_canonical != *fy {
                continue;
            }
        }
        if !caller.matches_receipt(r, eff_branch.as_deref()) {
            continue;
        }
        if let Some(ref um) = user_match {
            if !um.matches(r) {
                continue;
            }
        }
        if !matches_status_filter(r, q.status.as_deref(), false) {
            continue;
        }
        if !matches_payment_method_filter(r, q.payment_method.as_deref()) {
            continue;
        }
        if let Some(ref bt) = btype_filter {
            if r.billing_type.to_ascii_uppercase() != *bt {
                continue;
            }
        }
        if !dr.matches_receipt(r, basis, false) {
            continue;
        }
        if let Some(ref sl) = search_lower {
            let mut hit = r.receipt_number.to_ascii_lowercase().contains(sl)
                || r.vehicle_number.to_ascii_lowercase().contains(sl)
                || r.customer_phone.to_ascii_lowercase().contains(sl)
                || r.branch_name.to_ascii_lowercase().contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = normalize_key(&r.customer_name).contains(sn)
                        || normalize_key(&r.operator_name).contains(sn)
                        || normalize_key(&r.receipt_number).contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = r.vehicle_number_norm.contains(sp)
                        || normalize_vehicle_search(&r.vehicle_number).contains(sp);
                }
            }
            if !hit {
                continue;
            }
        }

        matched.push(r.as_ref());
    }

    let sort_desc = !q
        .sort_dir
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("asc"));
    let sort_by = q.sort_by.as_deref().unwrap_or("paymentDate").trim();
    matched.sort_by(|a, b| {
        let ord = match sort_by {
            s if s.eq_ignore_ascii_case("receiptNumber") => a
                .receipt_number
                .cmp(&b.receipt_number)
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
            s if s.eq_ignore_ascii_case("totalAmount") => a
                .total_amount
                .partial_cmp(&b.total_amount)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
            s if s.eq_ignore_ascii_case("vehicleNumber") => a
                .vehicle_number
                .cmp(&b.vehicle_number)
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
            s if s.eq_ignore_ascii_case("customer") || s.eq_ignore_ascii_case("customerName") => a
                .customer_name
                .to_ascii_lowercase()
                .cmp(&b.customer_name.to_ascii_lowercase())
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
            _ => a
                .payment_date
                .cmp(&b.payment_date)
                .then_with(|| a.billing_date.cmp(&b.billing_date))
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
        };
        if sort_desc {
            ord.reverse()
        } else {
            ord
        }
    });

    let (page_slice, pagination) = paginate(&matched, page, page_size, 100);
    let rows: Vec<Value> = page_slice
        .into_iter()
        .map(|r| {
            let raw_bill = cache.read_ref(ResourceName::BillResource, r.receipt_id);
            let printed_copy_count = printed_copy_count_for_bill(raw_bill);
            let user_name = if !r.created_by_name.is_empty() {
                r.created_by_name.clone()
            } else {
                r.created_by_username.clone()
            };
            json!({
                "id": r.receipt_id.to_string(),
                "receiptNumber": r.receipt_number,
                "billingType": r.billing_type,
                "vehicleId": r.vehicle_id,
                "vehicleNumber": r.vehicle_number,
                "finalDigits": trailing_digits(&r.vehicle_number),
                "customerName": r.customer_name,
                "operatorName": r.operator_name,
                "phone": r.customer_phone,
                "fiscalYear": r.fiscal_year_canonical,
                "branchName": r.branch_name,
                "userName": user_name,
                "billingDate": r.billing_date_str,
                "validUntil": r.period_end_str,
                "paymentMethod": r.payment_method,
                "status": r.status,
                "totalAmount": round2(r.total_amount),
                "printedCopyCount": printed_copy_count,
            })
        })
        .collect();

    let payload = json!({
        "total": pagination.total,
        "page": pagination.page,
        "pageSize": pagination.page_size,
        "totalPages": pagination.total_pages,
        "filterOptions": {
            "fiscalYears": opt_fys.into_iter().collect::<Vec<_>>(),
            "branches": opt_branches.into_iter().collect::<Vec<_>>(),
            "users": opt_users.into_iter().collect::<Vec<_>>(),
            "paymentMethods": opt_payment_methods.into_iter().collect::<Vec<_>>(),
        },
        "rows": rows,
    });

    json_response_with_etag(&req, &etag, &payload)
}

// =========================================================================
// 4.4 GET /api/v1/members/counts & GET /api/v1/members/list
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MembersListQuery {
    pub tab: Option<String>,
    #[serde(alias = "fiscal_year")]
    pub fiscal_year: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    pub search: Option<String>,
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
    #[serde(alias = "sort_by")]
    pub sort_by: Option<String>,
    #[serde(alias = "sort_dir")]
    pub sort_dir: Option<String>,
}

fn vehicle_matches_member_key_set(
    res: &DatabaseResource,
    member_db_ids: &HashSet<i32>,
    member_vids: &HashSet<String>,
    member_plates: &HashSet<String>,
) -> bool {
    if let Some(id) = res.id {
        if member_db_ids.contains(&id) {
            return true;
        }
    }
    let Some(inner) = res.inner_content.as_ref() else {
        return false;
    };
    if let Some(vid) = extract_string_or_int(inner.get("VehicleId"))
        .or_else(|| extract_string_or_int(inner.get("vehicleId")))
    {
        if member_vids.contains(&vid) {
            return true;
        }
    }
    if let Some(vnum) = inner
        .get("VehicleNumber")
        .or_else(|| inner.get("NormalizedVehicleNumber"))
        .or_else(|| inner.get("vehicleNumber"))
        .and_then(Value::as_str)
    {
        if let Some(norm) = normalize_vehicle_number(vnum) {
            if member_plates.contains(&norm) {
                return true;
            }
        }
        if let Some(canon) = canonical_normalized_key(vnum) {
            if member_plates.contains(&canon) {
                return true;
            }
        }
    }
    false
}

fn collect_member_identity_sets<'a, I>(members: I) -> (HashSet<i32>, HashSet<String>, HashSet<String>)
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut db_ids = HashSet::new();
    let mut vids = HashSet::new();
    let mut plates = HashSet::new();
    for m in members {
        if let Some(id) = m.id {
            db_ids.insert(id);
        }
        if let Some(inner) = m.inner_content.as_ref() {
            if let Some(vid) = extract_string_or_int(inner.get("VehicleId"))
                .or_else(|| extract_string_or_int(inner.get("vehicleId")))
            {
                vids.insert(vid);
            }
            if let Some(vnum) = inner
                .get("VehicleNumber")
                .or_else(|| inner.get("NormalizedVehicleNumber"))
                .or_else(|| inner.get("vehicleNumber"))
                .and_then(Value::as_str)
            {
                if let Some(norm) = normalize_vehicle_number(vnum) {
                    plates.insert(norm);
                }
                if let Some(canon) = canonical_normalized_key(vnum) {
                    plates.insert(canon);
                }
            }
        }
    }
    (db_ids, vids, plates)
}

pub async fn members_counts_handler(
    req: HttpRequest,
    query: web::Query<DashboardQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;

    let q = query.into_inner();
    let db_vehicles = get_cached_db_vehicles(&s_data).await;
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        q.requested_sangh_branch(),
    );

    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "members/counts",
        &cache.global_version().to_string(),
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let buckets =
        compute_member_bucket_refs_with_tenant(&q, &cache, &db_vehicles, current_date(), &tenant_ctx);
    let blacklisted_count = buckets
        .total_users
        .iter()
        .filter(|v| v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted))
        .count();

    let (m_ids, m_vids, m_plates) =
        collect_member_identity_sets(buckets.total_users.iter().map(|c| c.as_ref()));
    let non_member_blacklisted = cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|v| {
            is_non_null_tombstone(v)
                && v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted)
                && !vehicle_matches_member_key_set(v, &m_ids, &m_vids, &m_plates)
        })
        .count();

    let payload = json!({
        "fiscalYear": buckets.fiscal_year,
        "counts": {
            "total": buckets.total_users.len(),
            "active": buckets.total_active_users.len(),
            "new": buckets.new_users.len(),
            "inactive": buckets.inactive_year.len(),
            "displaced": buckets.displaced_users.len(),
            "blacklisted": blacklisted_count,
            "nonMemberBlacklisted": non_member_blacklisted,
        }
    });
    json_response_with_etag(&req, &etag, &payload)
}

#[derive(Default)]
struct LatestReceiptInfo {
    receipt_number: String,
    billing_date: String,
    period_end: String,
    period_end_date: Option<NaiveDate>,
    billing_months: i32,
}

fn build_latest_receipt_by_vehicle(
    report_index: &ReportIndex,
    tenant_ctx: &TenantContext,
) -> (
    HashMap<String, LatestReceiptInfo>,
    HashMap<String, LatestReceiptInfo>,
) {
    let mut by_vid: HashMap<String, (Option<NaiveDate>, i32, LatestReceiptInfo)> = HashMap::new();
    let mut by_plate: HashMap<String, (Option<NaiveDate>, i32, LatestReceiptInfo)> = HashMap::new();

    for r in report_index.receipts.values() {
        if is_receipt_cancelled_status(&r.status) {
            continue;
        }
        if !r.sangh_branch.trim().is_empty() && !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
            continue;
        }
        let sort_d = r.period_end.or(r.billing_date).or(r.payment_date);
        let make_info = || LatestReceiptInfo {
            receipt_number: r.receipt_number.clone(),
            billing_date: r.billing_date_str.clone(),
            period_end: r.period_end_str.clone(),
            period_end_date: r.period_end,
            billing_months: r.billing_months,
        };

        if !r.vehicle_id.is_empty() {
            match by_vid.get_mut(&r.vehicle_id) {
                None => {
                    by_vid.insert(r.vehicle_id.clone(), (sort_d, r.receipt_id, make_info()));
                }
                Some((pd, pid, info)) => {
                    if (sort_d, r.receipt_id) > (*pd, *pid) {
                        *pd = sort_d;
                        *pid = r.receipt_id;
                        *info = make_info();
                    }
                }
            }
        }
        if !r.vehicle_number_norm.is_empty() {
            match by_plate.get_mut(&r.vehicle_number_norm) {
                None => {
                    by_plate.insert(
                        r.vehicle_number_norm.clone(),
                        (sort_d, r.receipt_id, make_info()),
                    );
                }
                Some((pd, pid, info)) => {
                    if (sort_d, r.receipt_id) > (*pd, *pid) {
                        *pd = sort_d;
                        *pid = r.receipt_id;
                        *info = make_info();
                    }
                }
            }
        }
    }

    (
        by_vid.into_iter().map(|(k, (_, _, v))| (k, v)).collect(),
        by_plate.into_iter().map(|(k, (_, _, v))| (k, v)).collect(),
    )
}

fn lookup_latest_receipt<'a>(
    by_vid: &'a HashMap<String, LatestReceiptInfo>,
    by_plate: &'a HashMap<String, LatestReceiptInfo>,
    vehicle_id: &str,
    vehicle_number: &str,
) -> Option<&'a LatestReceiptInfo> {
    if !vehicle_id.is_empty() {
        if let Some(info) = by_vid.get(vehicle_id) {
            return Some(info);
        }
    }
    normalize_vehicle_number(vehicle_number)
        .and_then(|norm| by_plate.get(&norm))
        .or_else(|| canonical_normalized_key(vehicle_number).and_then(|c| by_plate.get(&c)))
}

struct MemberRowDto {
    id: i32,
    member_number: String,
    vehicle_id: String,
    vehicle_number: String,
    vehicle_type: String,
    tqms_vehicle_type: String,
    owner_name: String,
    sanchalak_name: String,
    status: String,
    valid_until: String,
    phone: String,
    email: String,
    address: String,
    registration_date: String,
    is_displaced: bool,
    is_blacklisted: bool,
}

impl MemberRowDto {
    fn into_json(self) -> Value {
        json!({
            "id": self.id,
            "memberNumber": self.member_number,
            "vehicleId": self.vehicle_id,
            "vehicleNumber": self.vehicle_number,
            "vehicleType": self.vehicle_type,
            "tqmsVehicleType": self.tqms_vehicle_type,
            "ownerName": self.owner_name,
            "sanchalakName": self.sanchalak_name,
            "status": self.status,
            "validUntil": self.valid_until,
            "phone": self.phone,
            "email": self.email,
            "address": self.address,
            "registrationDate": self.registration_date,
            "isDisplaced": self.is_displaced,
            "isBlacklisted": self.is_blacklisted,
        })
    }
}

pub async fn members_list_handler(
    req: HttpRequest,
    query: web::Query<MembersListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let db_vehicles = get_cached_db_vehicles(&s_data).await;
    let cache = s_data.cache.read().await;

    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "members/list/v2",
        &cache.global_version().to_string(),
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let dash_query = DashboardQuery {
        fiscal_year: q.fiscal_year.clone(),
        sangh_branch: q.sangh_branch.clone(),
        ..Default::default()
    };
    let buckets = compute_member_bucket_refs_with_tenant(
        &dash_query,
        &cache,
        &db_vehicles,
        current_date(),
        &tenant_ctx,
    );

    let tab = q.tab.as_deref().unwrap_or("all").trim();
    let tab_lower = tab.to_ascii_lowercase();

    let (active_ids, active_vids, active_plates) =
        collect_member_identity_sets(buckets.total_active_users.iter().map(|c| c.as_ref()));
    let (displaced_ids, displaced_vids, displaced_plates) =
        collect_member_identity_sets(buckets.displaced_users.iter().copied());
    let (m_ids, m_vids, m_plates) =
        collect_member_identity_sets(buckets.total_users.iter().map(|c| c.as_ref()));

    let source_refs: Vec<&DatabaseResource> = match tab_lower.as_str() {
        "active" => buckets.total_active_users.iter().map(|c| c.as_ref()).collect(),
        "new" => buckets.new_users.iter().map(|c| c.as_ref()).collect(),
        "inactive" => buckets.inactive_year.iter().map(|c| c.as_ref()).collect(),
        "displaced" => buckets.displaced_users.iter().copied().collect(),
        "blacklisted" => buckets
            .total_users
            .iter()
            .map(|c| c.as_ref())
            .filter(|v| v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted))
            .collect(),
        "nonmemberblacklisted" | "non_member_blacklisted" => cache
            .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
            .unwrap_or_default()
            .into_iter()
            .filter(|v| {
                is_non_null_tombstone(v)
                    && v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted)
                    && !vehicle_matches_member_key_set(v, &m_ids, &m_vids, &m_plates)
            })
            .collect(),
        _ => buckets.total_users.iter().map(|c| c.as_ref()).collect(),
    };

    // Index MemberResource metadata by vehicleId / vehicleNumber for memberNumber / registrationDate enrichment
    let mut member_meta_vid: HashMap<String, String> = HashMap::new();
    let mut member_meta_plate: HashMap<String, String> = HashMap::new();
    for mr in cache
        .read_all_scoped(ResourceName::MemberResource, &tenant_ctx)
        .unwrap_or_default()
    {
        let Some(inner) = mr.inner_content.as_ref() else {
            continue;
        };
        let mem_no = s_field(inner, &["memberNumber", "membershipNumber", "MemberNumber"]);
        if mem_no.is_empty() {
            continue;
        }
        if let Some(vid) = extract_string_or_int(inner.get("vehicleId"))
            .or_else(|| extract_string_or_int(inner.get("VehicleId")))
        {
            member_meta_vid.entry(vid).or_insert_with(|| mem_no.clone());
        }
        if let Some(norm) = inner
            .get("vehicleNumber")
            .or_else(|| inner.get("VehicleNumber"))
            .and_then(Value::as_str)
            .and_then(normalize_vehicle_number)
        {
            member_meta_plate.entry(norm).or_insert(mem_no);
        }
    }

    let (latest_by_vid, latest_by_plate) =
        build_latest_receipt_by_vehicle(&cache.report_index, &tenant_ctx);

    let history_refs: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default();
    let latest_plate_index = VehicleHistoryLatestNumberIndex::build(history_refs);

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());

    let mut rows: Vec<MemberRowDto> = Vec::with_capacity(source_refs.len());
    for res in source_refs {
        let vf = extract_vehicle_summary_fields(res);
        let vehicle_db_id = (res.resource_name == Some(ResourceName::VehicleResource))
            .then_some(res.id)
            .flatten();
        let lookup_vid = res.inner_content.as_ref().and_then(|inner| {
            let is_member = res.resource_name == Some(ResourceName::MemberResource);
            extract_string_or_int(inner.get("VehicleId"))
                .or_else(|| extract_string_or_int(inner.get("vehicleId")))
                .or_else(|| {
                    if is_member {
                        None
                    } else {
                        extract_string_or_int(inner.get("id"))
                    }
                })
        });
        let from_history = latest_plate_index.resolve_latest_vehicle_number(
            vehicle_db_id,
            lookup_vid.as_deref(),
            (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
        );
        let from_resource_current = res
            .inner_content
            .as_ref()
            .and_then(extract_current_vehicle_number_field);
        let display_vehicle_number = pick_preferred_display_vehicle_number(
            from_history,
            from_resource_current.as_deref(),
            (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
        )
        .unwrap_or_else(|| vf.vehicle_number.clone());

        let is_active = vehicle_matches_member_key_set(res, &active_ids, &active_vids, &active_plates);
        let is_disp =
            vehicle_matches_member_key_set(res, &displaced_ids, &displaced_vids, &displaced_plates)
                || res
                    .inner_content
                    .as_ref()
                    .and_then(|i| i.get("isDisplaced").and_then(Value::as_bool))
                    .unwrap_or(false);

        let status = if vf.is_blacklisted {
            "BLACKLISTED".to_string()
        } else if is_disp {
            "DISPLACED".to_string()
        } else if is_active {
            "ACTIVE".to_string()
        } else {
            "INACTIVE".to_string()
        };

        let member_number = member_meta_vid
            .get(&vf.vehicle_id)
            .cloned()
            .or_else(|| {
                normalize_vehicle_number(&display_vehicle_number)
                    .and_then(|n| member_meta_plate.get(&n).cloned())
            })
            .or_else(|| {
                normalize_vehicle_number(&vf.vehicle_number)
                    .and_then(|n| member_meta_plate.get(&n).cloned())
            })
            .unwrap_or(vf.member_number);

        let valid_until = lookup_latest_receipt(
            &latest_by_vid,
            &latest_by_plate,
            &vf.vehicle_id,
            &display_vehicle_number,
        )
        .or_else(|| {
            lookup_latest_receipt(
                &latest_by_vid,
                &latest_by_plate,
                &vf.vehicle_id,
                &vf.vehicle_number,
            )
        })
        .map(|lr| lr.period_end.clone())
        .unwrap_or_default();

        if let Some(ref sl) = search_lower {
            let mut hit = display_vehicle_number.to_ascii_lowercase().contains(sl)
                || vf.vehicle_number.to_ascii_lowercase().contains(sl)
                || vf.vehicle_id.to_ascii_lowercase().contains(sl)
                || member_number.to_ascii_lowercase().contains(sl)
                || vf.phone.to_ascii_lowercase().contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = normalize_key(&vf.owner_name).contains(sn)
                        || normalize_key(&vf.operator_name).contains(sn)
                        || normalize_key(&vf.address).contains(sn)
                        || normalize_key(&vf.vehicle_type).contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = normalize_vehicle_search(&display_vehicle_number).contains(sp)
                        || normalize_vehicle_search(&vf.vehicle_number).contains(sp);
                }
            }
            if !hit {
                continue;
            }
        }

        let tqms_vt = vf.vehicle_type.clone();
        rows.push(MemberRowDto {
            id: vf.id,
            member_number,
            vehicle_id: vf.vehicle_id,
            vehicle_number: display_vehicle_number,
            vehicle_type: vf.vehicle_type,
            tqms_vehicle_type: tqms_vt,
            owner_name: vf.owner_name,
            sanchalak_name: vf.operator_name,
            status,
            valid_until,
            phone: vf.phone,
            email: vf.email,
            address: vf.address,
            registration_date: vf.reg_date,
            is_displaced: is_disp,
            is_blacklisted: vf.is_blacklisted,
        });
    }

    let sort_desc = q
        .sort_dir
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("desc"));
    let sort_by = q.sort_by.as_deref().unwrap_or("ownerName").trim();
    rows.sort_by(|a, b| {
        let ord = match sort_by {
            s if s.eq_ignore_ascii_case("vehicleNumber") => {
                a.vehicle_number.cmp(&b.vehicle_number)
            }
            s if s.eq_ignore_ascii_case("memberNumber") => a.member_number.cmp(&b.member_number),
            s if s.eq_ignore_ascii_case("status") => a.status.cmp(&b.status),
            s if s.eq_ignore_ascii_case("validUntil") => a.valid_until.cmp(&b.valid_until),
            s if s.eq_ignore_ascii_case("registrationDate") => {
                a.registration_date.cmp(&b.registration_date)
            }
            _ => a
                .owner_name
                .to_ascii_lowercase()
                .cmp(&b.owner_name.to_ascii_lowercase()),
        }
        .then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
        .then_with(|| a.id.cmp(&b.id));
        if sort_desc {
            ord.reverse()
        } else {
            ord
        }
    });

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(20).clamp(1, 100);
    let (page_rows, pagination) = paginate(&rows_to_values(rows), page, page_size, 100);

    let payload = json!({
        "fiscalYear": buckets.fiscal_year,
        "tab": tab,
        "total": pagination.total,
        "page": pagination.page,
        "pageSize": pagination.page_size,
        "totalPages": pagination.total_pages,
        "rows": page_rows,
    });

    json_response_with_etag(&req, &etag, &payload)
}

fn rows_to_values(rows: Vec<MemberRowDto>) -> Vec<Value> {
    rows.into_iter().map(MemberRowDto::into_json).collect()
}

// =========================================================================
// 4.5 GET /api/v1/vehicles/list
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VehiclesListQuery {
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
    pub status: Option<String>,
    pub branch: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    pub search: Option<String>,
    pub fields: Option<String>,
}

pub async fn vehicles_list_handler(
    req: HttpRequest,
    query: web::Query<VehiclesListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::VehicleResource).await {
        return denied;
    }

    ensure_cache_buckets_loaded(
        &s_data,
        &[ResourceName::VehicleResource, ResourceName::VehicleHistoryResource],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "vehicles/list",
        &cache.resource_version(ResourceName::VehicleResource).to_string(),
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let status_filter = q
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
    let branch_filter = q
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_ascii_lowercase);
    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());

    let mut matching: Vec<Value> = Vec::new();
    for res in cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(res) {
            continue;
        }
        let vf = extract_vehicle_summary_fields(res);
        if let Some(sf) = status_filter {
            if !vf.status.eq_ignore_ascii_case(sf) {
                continue;
            }
        }
        if !matches_requested_branch_opt(
            res.sangh_branch.as_deref(),
            &vf.branch,
            branch_filter.as_deref(),
        ) {
            continue;
        }
        if let Some(ref sl) = search_lower {
            let mut hit = vf.vehicle_number.to_ascii_lowercase().contains(sl)
                || vf.vehicle_id.to_ascii_lowercase().contains(sl)
                || vf.phone.to_ascii_lowercase().contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = normalize_key(&vf.owner_name).contains(sn)
                        || normalize_key(&vf.operator_name).contains(sn)
                        || normalize_key(&vf.address).contains(sn)
                        || normalize_key(&vf.vehicle_type).contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = normalize_vehicle_search(&vf.vehicle_number).contains(sp)
                        || cache
                            .vehicle_aliases
                            .resolve(Some(&vf.vehicle_id), Some(&vf.vehicle_number))
                            .is_some_and(|r| {
                                r.target
                                    .previous_vehicle_numbers
                                    .iter()
                                    .any(|p| normalize_vehicle_search(p).contains(sp))
                            });
                }
            }
            if !hit {
                continue;
            }
        }

        matching.push(json!({
            "id": vf.id,
            "vehicleId": vf.vehicle_id,
            "vehicleNumber": vf.vehicle_number,
            "vehicleType": vf.vehicle_type,
            "ownerName": vf.owner_name,
            "operatorName": vf.operator_name,
            "phone": vf.phone,
            "isDummyPhoneUsed": vf.is_dummy_phone_used,
            "branch": vf.branch,
            "status": vf.status,
            "address": vf.address,
        }));
    }

    matching.sort_by(|a, b| {
        a["vehicleNumber"]
            .as_str()
            .unwrap_or("")
            .cmp(b["vehicleNumber"].as_str().unwrap_or(""))
            .then_with(|| a["id"].as_i64().unwrap_or(0).cmp(&b["id"].as_i64().unwrap_or(0)))
    });

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let (rows, pagination) = paginate(&matching, page, page_size, 100);

    let payload = json!({
        "total": pagination.total,
        "page": pagination.page,
        "pageSize": pagination.page_size,
        "totalPages": pagination.total_pages,
        "rows": rows,
    });
    json_response_with_etag(&req, &etag, &payload)
}

// =========================================================================
// 4.6 GET /api/v1/vehicles/owners
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VehiclesOwnersQuery {
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
    pub branch: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    pub search: Option<String>,
}

struct OwnerGroupBuilder {
    owner_key: String,
    name: String,
    owner_type: String,
    phone: String,
    identity_number: String,
    address: String,
    seen_vehicles: HashSet<String>,
    vehicles: Vec<Value>,
}

pub async fn vehicles_owners_handler(
    req: HttpRequest,
    query: web::Query<VehiclesOwnersQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::VehicleResource).await {
        return denied;
    }

    ensure_cache_buckets_loaded(&s_data, &[ResourceName::VehicleResource]).await;

    let q = query.into_inner();
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "vehicles/owners",
        &cache.resource_version(ResourceName::VehicleResource).to_string(),
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let branch_filter = q
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_ascii_lowercase);

    let mut groups: HashMap<String, OwnerGroupBuilder> = HashMap::new();
    let mut total_vehicles_in_scope = 0usize;

    for res in cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(res) {
            continue;
        }
        let vf = extract_vehicle_summary_fields(res);
        if !matches_requested_branch_opt(
            res.sangh_branch.as_deref(),
            &vf.branch,
            branch_filter.as_deref(),
        ) {
            continue;
        }
        total_vehicles_in_scope += 1;

        let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
        let owners = inner
            .get("Owners")
            .or_else(|| inner.get("owners"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_else(|| {
                vec![json!({
                    "Name": vf.owner_name,
                    "Phone": vf.phone,
                    "Address": vf.address,
                    "Type": "INDIVIDUAL",
                })]
            });

        let vehicle_dedup_key = format!("{}|{}", vf.vehicle_id, vf.vehicle_number);
        let vehicle_item = json!({
            "vehicleId": vf.vehicle_id,
            "vehicleNumber": vf.vehicle_number,
            "vehicleType": vf.vehicle_type,
        });

        for o in owners {
            let name = s_field(&o, &["Name", "name"]);
            let phone = s_field(&o, &["Phone", "phone"]);
            let owner_id = extract_string_or_int(o.get("OwnerId"))
                .or_else(|| extract_string_or_int(o.get("ownerId")))
                .filter(|id| id != "0" && !id.is_empty());
            let owner_type = s_field(&o, &["Type", "type", "ownerType"]);
            let identity_number = s_field(
                &o,
                &[
                    "CitizenshipNumber",
                    "citizenshipNumber",
                    "identityNumber",
                    "IdentityNumber",
                ],
            );
            let address = s_field(&o, &["Address", "address"]);

            if name.is_empty() && phone.is_empty() && owner_id.is_none() {
                continue;
            }

            let owner_key = if !phone.is_empty() && !b_field(&o, &["IsDummyPhoneUsed", "isDummyPhoneUsed"]) {
                format!("phone:{}", phone)
            } else if let Some(ref oid) = owner_id {
                format!("ownerId:{oid}")
            } else {
                format!("name:{}", normalize_key(&name))
            };

            let builder = groups
                .entry(owner_key.clone())
                .or_insert_with(|| OwnerGroupBuilder {
                    owner_key,
                    name: name.clone(),
                    owner_type: if owner_type.is_empty() {
                        "INDIVIDUAL".to_string()
                    } else {
                        owner_type.clone()
                    },
                    phone: phone.clone(),
                    identity_number: identity_number.clone(),
                    address: address.clone(),
                    seen_vehicles: HashSet::new(),
                    vehicles: Vec::new(),
                });

            if builder.name.is_empty() && !name.is_empty() {
                builder.name = name;
            }
            if builder.phone.is_empty() && !phone.is_empty() {
                builder.phone = phone;
            }
            if builder.identity_number.is_empty() && !identity_number.is_empty() {
                builder.identity_number = identity_number;
            }
            if builder.address.is_empty() && !address.is_empty() {
                builder.address = address;
            }
            if builder.seen_vehicles.insert(vehicle_dedup_key.clone()) {
                builder.vehicles.push(vehicle_item.clone());
            }
        }
    }

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);

    let mut owner_rows: Vec<Value> = groups
        .into_values()
        .filter(|g| {
            let Some(ref sl) = search_lower else {
                return true;
            };
            let hit_basic = g.phone.to_ascii_lowercase().contains(sl)
                || g.identity_number.to_ascii_lowercase().contains(sl)
                || g.vehicles.iter().any(|v| {
                    v["vehicleNumber"]
                        .as_str()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                        .contains(sl)
                });
            if hit_basic {
                return true;
            }
            search_norm.as_ref().is_some_and(|sn| {
                normalize_key(&g.name).contains(sn) || normalize_key(&g.address).contains(sn)
            })
        })
        .map(|g| {
            json!({
                "ownerKey": g.owner_key,
                "name": g.name,
                "ownerType": g.owner_type,
                "phone": g.phone,
                "identityNumber": g.identity_number,
                "address": g.address,
                "vehicleCount": g.vehicles.len(),
                "vehicles": g.vehicles,
            })
        })
        .collect();

    owner_rows.sort_by(|a, b| {
        a["name"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase()
            .cmp(&b["name"].as_str().unwrap_or("").to_ascii_lowercase())
            .then_with(|| a["ownerKey"].as_str().cmp(&b["ownerKey"].as_str()))
    });

    let total_owners = owner_rows.len();
    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let (rows, pagination) = paginate(&owner_rows, page, page_size, 100);

    let payload = json!({
        "totalOwners": total_owners,
        "totalVehicles": total_vehicles_in_scope,
        "page": pagination.page,
        "pageSize": pagination.page_size,
        "totalPages": pagination.total_pages,
        "rows": rows,
    });
    json_response_with_etag(&req, &etag, &payload)
}

// =========================================================================
// 4.7 GET /api/v1/vehicles/compliance/arrears
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VehicleComplianceArrearsQuery {
    pub view: Option<String>,
    pub branch: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    #[serde(alias = "compliance_status")]
    pub compliance_status: Option<String>,
    #[serde(alias = "overdue_age")]
    pub overdue_age: Option<String>,
    pub search: Option<String>,
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
}

fn extract_compliance_expiry(inner: &Value, doc_keys: &[&str]) -> (String, Option<NaiveDate>) {
    let comp = inner.get("Compliance").or_else(|| inner.get("compliance"));
    let doc_obj = comp.and_then(|c| doc_keys.iter().find_map(|k| c.get(*k)));
    let raw = doc_obj
        .map(|d| {
            s_field(
                d,
                &[
                    "ExpiryAd",
                    "expiryAd",
                    "ExpiryBs",
                    "expiryBs",
                    "expiryDate",
                    "ExpiryDate",
                    "validUntil",
                    "ValidUntil",
                    "nextRenewalDate",
                ],
            )
        })
        .unwrap_or_default();
    let parsed = if raw.is_empty() {
        None
    } else {
        parse_naive_date_converting_bs_to_ad(&raw)
    };
    (raw, parsed)
}

fn overdue_age_matches(overdue_days: Option<i64>, filter_raw: Option<&str>) -> bool {
    let Some(f) = filter_raw
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    else {
        return true;
    };
    let Some(days) = overdue_days else {
        return false;
    };
    match f.to_ascii_lowercase().as_str() {
        "0-30" => (1..=30).contains(&days),
        "31-90" => (31..=90).contains(&days),
        "91-180" => (91..=180).contains(&days),
        "180+" => days > 180,
        other => other
            .parse::<i64>()
            .map(|min_d| days >= min_d)
            .unwrap_or(true),
    }
}

pub async fn vehicles_compliance_arrears_handler(
    req: HttpRequest,
    query: web::Query<VehicleComplianceArrearsQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::VehicleResource).await {
        return denied;
    }

    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::VehicleResource,
            ResourceName::BillResource,
            ResourceName::SettingResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let cache = s_data.cache.read().await;

    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let etag = make_etag(&[
        "vehicles/compliance/arrears",
        &cache.global_version().to_string(),
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let view = q.view.as_deref().unwrap_or("membership").trim();
    let view_lower = view.to_ascii_lowercase();
    let branch_filter = q
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_ascii_lowercase);
    let status_filter = q
        .compliance_status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_ascii_lowercase);
    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());

    let (latest_by_vid, latest_by_plate) =
        build_latest_receipt_by_vehicle(&cache.report_index, &tenant_ctx);
    let today = chrono::Local::now().date_naive();

    let mut matched: Vec<Value> = Vec::new();
    for res in cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(res) {
            continue;
        }
        let vf = extract_vehicle_summary_fields(res);
        if !matches_requested_branch_opt(
            res.sangh_branch.as_deref(),
            &vf.branch,
            branch_filter.as_deref(),
        ) {
            continue;
        }

        let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
        let latest_receipt = lookup_latest_receipt(
            &latest_by_vid,
            &latest_by_plate,
            &vf.vehicle_id,
            &vf.vehicle_number,
        );

        let (include, expiry_date_str, parsed_expiry_date, comp_status) = match view_lower.as_str()
        {
            "insurance" => {
                let (s, d) = extract_compliance_expiry(inner, &["Insurance", "insurance"]);
                let st = match d {
                    Some(exp) if exp < today => "expired",
                    Some(_) => "valid",
                    None => "unknown",
                };
                (true, s, d, st)
            }
            "bluebook" => {
                let (s, d) = extract_compliance_expiry(inner, &["Bluebook", "bluebook"]);
                let st = match d {
                    Some(exp) if exp < today => "expired",
                    Some(_) => "valid",
                    None => "unknown",
                };
                (true, s, d, st)
            }
            "routepermit" | "route_permit" => {
                let (s, d) = extract_compliance_expiry(inner, &["RoutePermit", "routePermit"]);
                let st = match d {
                    Some(exp) if exp < today => "expired",
                    Some(_) => "valid",
                    None => "unknown",
                };
                (true, s, d, st)
            }
            "checkpass" | "check_pass" => {
                let (s, d) = extract_compliance_expiry(inner, &["CheckPass", "checkPass"]);
                let st = match d {
                    Some(exp) if exp < today => "expired",
                    Some(_) => "valid",
                    None => "unknown",
                };
                (true, s, d, st)
            }
            "neverbilled" | "never_billed" => {
                let inc = latest_receipt.is_none();
                (inc, String::new(), None, "unknown")
            }
            "paidexpired" | "paid_expired" => {
                let d = latest_receipt.and_then(|lr| lr.period_end_date);
                let s = latest_receipt
                    .map(|lr| lr.period_end.clone())
                    .unwrap_or_default();
                let inc = d.is_some_and(|exp| exp < today);
                (inc, s, d, "expired")
            }
            "monthlypaid" | "monthly_paid" => {
                let inc = latest_receipt.is_some_and(|lr| lr.billing_months > 0);
                let d = latest_receipt.and_then(|lr| lr.period_end_date);
                let s = latest_receipt
                    .map(|lr| lr.period_end.clone())
                    .unwrap_or_default();
                let st = match d {
                    Some(exp) if exp < today => "expired",
                    Some(_) => "valid",
                    None => "unknown",
                };
                (inc, s, d, st)
            }
            _ => {
                // default: membership
                let d = latest_receipt.and_then(|lr| lr.period_end_date);
                let s = latest_receipt
                    .map(|lr| lr.period_end.clone())
                    .unwrap_or_default();
                let st = match d {
                    Some(exp) if exp < today => "expired",
                    Some(_) => "valid",
                    None => "unknown",
                };
                (true, s, d, st)
            }
        };

        if !include {
            continue;
        }
        if let Some(ref sf) = status_filter {
            if comp_status != sf.as_str() {
                continue;
            }
        }

        let overdue_days = parsed_expiry_date.and_then(|exp| {
            let diff = today.signed_duration_since(exp).num_days();
            (diff > 0).then_some(diff)
        });
        if !overdue_age_matches(overdue_days, q.overdue_age.as_deref()) {
            continue;
        }

        if let Some(ref sl) = search_lower {
            let mut hit = vf.vehicle_number.to_ascii_lowercase().contains(sl)
                || vf.vehicle_id.to_ascii_lowercase().contains(sl)
                || vf.phone.to_ascii_lowercase().contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = normalize_key(&vf.owner_name).contains(sn)
                        || normalize_key(&vf.operator_name).contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = normalize_vehicle_search(&vf.vehicle_number).contains(sp);
                }
            }
            if !hit {
                continue;
            }
        }

        matched.push(json!({
            "id": vf.id,
            "vehicleId": vf.vehicle_id,
            "vehicleNumber": vf.vehicle_number,
            "vehicleType": vf.vehicle_type,
            "ownerName": vf.owner_name,
            "operatorName": vf.operator_name,
            "phone": vf.phone,
            "branch": vf.branch,
            "lastReceiptNumber": latest_receipt.map(|lr| lr.receipt_number.as_str()).unwrap_or(""),
            "lastBillingDate": latest_receipt.map(|lr| lr.billing_date.as_str()).unwrap_or(""),
            "expiryDate": expiry_date_str,
            "complianceStatus": comp_status,
            "overdueDays": overdue_days.unwrap_or(0),
        }));
    }

    matched.sort_by(|a, b| {
        b["overdueDays"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&a["overdueDays"].as_i64().unwrap_or(0))
            .then_with(|| {
                a["vehicleNumber"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["vehicleNumber"].as_str().unwrap_or(""))
            })
    });

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let (rows, pagination) = paginate(&matched, page, page_size, 100);

    let payload = json!({
        "view": view,
        "total": pagination.total,
        "page": pagination.page,
        "pageSize": pagination.page_size,
        "totalPages": pagination.total_pages,
        "rows": rows,
    });
    json_response_with_etag(&req, &etag, &payload)
}

// =========================================================================
// 4.8 GET /api/v1/platform/overview (SuperAdmin only)
// =========================================================================

pub async fn platform_overview_handler(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if !crate::actions::is_super_admin(&req) {
        return crate::permissions::forbidden_response(crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(&req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            None,
            None,
            Some("Platform overview requires SuperAdmin access."),
        ));
    }

    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::BranchResource,
            ResourceName::VehicleResource,
            ResourceName::BillResource,
            ResourceName::SettingResource,
            ResourceName::ActionLogsResource,
            ResourceName::AuditTrailResource,
        ],
    )
    .await;

    let users = load_users_from_db_or_cache(&s_data).await;
    let known_branches = crate::access::collect_all_known_sthaniya_branches(&s_data).await;

    let cache = s_data.cache.read().await;
    let etag = make_etag(&[
        "platform/overview",
        &cache.global_version().to_string(),
        &users.len().to_string(),
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let mut users_by_role: BTreeMap<String, usize> = BTreeMap::new();
    let mut users_by_tenant: BTreeMap<String, usize> = BTreeMap::new();
    for u in &users {
        if !is_non_null_tombstone(u) {
            continue;
        }
        let inner = u.inner_content.as_ref().unwrap_or(&Value::Null);
        let role = s_field(inner, &["role", "userRole", "user_role"]);
        let role_key = if role.is_empty() {
            "User".to_string()
        } else {
            role
        };
        *users_by_role.entry(role_key).or_insert(0) += 1;

        let (branches, is_all) = narayani_core::extract_user_sthaniya_branches(u);
        if is_all {
            *users_by_tenant.entry("allBranches".to_string()).or_insert(0) += 1;
        } else {
            for b in branches {
                *users_by_tenant.entry(b).or_insert(0) += 1;
            }
        }
    }

    let mut vehicles_by_tenant: BTreeMap<String, usize> = BTreeMap::new();
    let mut last_vehicle_sync: Option<String> = None;
    for v in cache
        .read_all(ResourceName::VehicleResource)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(v) {
            continue;
        }
        let branch = extract_sangh_branch_from_resource(v)
            .and_then(|s| primary_sangh_branch(&s))
            .unwrap_or_else(|| "Unassigned".to_string());
        *vehicles_by_tenant.entry(branch).or_insert(0) += 1;

        if let Some(ct) = v
            .external_content
            .as_ref()
            .and_then(|e| e.get("createdTime").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if last_vehicle_sync
                .as_ref()
                .is_none_or(|prev| ct > prev.as_str())
            {
                last_vehicle_sync = Some(ct.to_string());
            }
        }
    }

    let mut bills_by_tenant: BTreeMap<String, (usize, f64)> = BTreeMap::new();
    let mut esewa_receipts_count = 0usize;
    for r in cache.report_index.receipts.values() {
        let branch = if r.sangh_branch.trim().is_empty() {
            "Unassigned".to_string()
        } else {
            primary_sangh_branch(&r.sangh_branch).unwrap_or_else(|| r.sangh_branch.clone())
        };
        let entry = bills_by_tenant.entry(branch).or_insert((0, 0.0));
        entry.0 += 1;
        if r.is_paid {
            entry.1 += r.total_amount;
        }
        if r.branch_name.eq_ignore_ascii_case("esewa")
            || r.payment_method.eq_ignore_ascii_case("esewa")
        {
            esewa_receipts_count += 1;
        }
    }

    let mut branches_by_tenant: BTreeMap<String, usize> = BTreeMap::new();
    for b in cache
        .read_all(ResourceName::BranchResource)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(b) {
            continue;
        }
        let tenant = extract_sangh_branch_from_resource(b)
            .and_then(|s| primary_sangh_branch(&s))
            .unwrap_or_else(|| "Unassigned".to_string());
        *branches_by_tenant.entry(tenant).or_insert(0) += 1;
    }

    let tenant_summaries: Vec<Value> = known_branches
        .iter()
        .map(|name| {
            let (bill_count, bill_amount) = bills_by_tenant.get(name).copied().unwrap_or((0, 0.0));
            json!({
                "sanghBranch": name,
                "branchesCount": branches_by_tenant.get(name).copied().unwrap_or(0),
                "vehiclesCount": vehicles_by_tenant.get(name).copied().unwrap_or(0),
                "billsCount": bill_count,
                "collectionAmount": round2(bill_amount),
                "usersCount": users_by_tenant.get(name).copied().unwrap_or(0),
            })
        })
        .collect();

    let settings = load_settings_from_resources(
        cache
            .read_all(ResourceName::SettingResource)
            .unwrap_or_default(),
    )
    .unwrap_or_default();
    let sms_configured = !settings.notifications.sms.api_key.trim().is_empty()
        || !settings.notifications.sms.api_secret.trim().is_empty();
    let esewa_configured = !std::env::var("LODBOD_SERVICE_TOKEN")
        .unwrap_or_default()
        .trim()
        .is_empty()
        || esewa_receipts_count > 0;

    let cutoff_24h = (chrono::Utc::now() - chrono::Duration::hours(24)).to_rfc3339();
    let mut action_logs_total = 0usize;
    let mut action_logs_24h = 0usize;
    let mut last_action_at: Option<String> = None;
    for log_row in cache
        .read_all(ResourceName::ActionLogsResource)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(log_row) {
            continue;
        }
        action_logs_total += 1;
        if let Some(ts) = log_row
            .inner_content
            .as_ref()
            .and_then(|i| i.get("timestamp").and_then(Value::as_str))
            .map(str::trim)
        {
            if ts >= cutoff_24h.as_str() {
                action_logs_24h += 1;
            }
            if last_action_at.as_ref().is_none_or(|prev| ts > prev.as_str()) {
                last_action_at = Some(ts.to_string());
            }
        }
    }

    let mut audit_total = 0usize;
    let mut audit_24h = 0usize;
    let mut last_audit_at: Option<String> = None;
    for audit_row in cache
        .read_all(ResourceName::AuditTrailResource)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(audit_row) {
            continue;
        }
        audit_total += 1;
        if let Some(ts) = audit_row
            .inner_content
            .as_ref()
            .and_then(|i| i.get("timestamp").and_then(Value::as_str))
            .map(str::trim)
        {
            if ts >= cutoff_24h.as_str() {
                audit_24h += 1;
            }
            if last_audit_at.as_ref().is_none_or(|prev| ts > prev.as_str()) {
                last_audit_at = Some(ts.to_string());
            }
        }
    }

    let payload = json!({
        "tenantBranches": {
            "totalTenants": known_branches.len(),
            "tenants": tenant_summaries,
        },
        "users": {
            "totalUsers": users.iter().filter(|u| is_non_null_tombstone(u)).count(),
            "byRole": users_by_role,
        },
        "integrations": {
            "sms": {
                "enabled": settings.notifications.sms.enabled,
                "provider": settings.notifications.sms.provider,
                "configured": sms_configured,
            },
            "esewa": {
                "enabled": esewa_configured,
                "receiptsCount": esewa_receipts_count,
            },
            "tqms": {
                "configured": !std::env::var("TQMS_BASE_URL").unwrap_or_default().trim().is_empty(),
                "sanghBranch": settings.integrations.tqms.sangh_branch,
                "lastVehicleSyncAt": last_vehicle_sync,
            },
        },
        "activity": {
            "totalActionLogs": action_logs_total,
            "recent24hActionLogs": action_logs_24h,
            "lastActionAt": last_action_at,
            "totalAuditEntries": audit_total,
            "recent24hAuditEntries": audit_24h,
            "lastAuditAt": last_audit_at,
        },
    });

    json_response_with_etag(&req, &etag, &payload)
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use crate::actions;
    use crate::api_stream;
    use crate::auth::create_jwt_with_context;
    use crate::members;
    use crate::middleware::AuthMiddleware;
    use crate::reports;
    use actix_web::{
        body::to_bytes,
        http::{header, StatusCode},
        test as actix_test, App,
    };

    async fn setup_full_test_server() -> (web::Data<Arc<ServerData>>, String, String, String) {
        let mut db_state = MockDbState::default();

        // Branches (two tenants: Loadboard sthaniya, One Truck Sthaniya)
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "1",
                    "code": "MAIN",
                    "name": "Main Branch",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "2",
                    "code": "OTS",
                    "name": "OTS Branch",
                    "status": "ACTIVE",
                    "sanghBranch": "One Truck Sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("One Truck Sthaniya".into()),
            },
        );

        // Settings with SMS secrets + fiscal years
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "billing": { "vat": { "enabled": true, "rate": 13.0 } },
                    "notifications": {
                        "sms": {
                            "enabled": true,
                            "provider": "samayasms",
                            "apiKey": "secret-api-key",
                            "apiSecret": "secret-api-secret"
                        }
                    },
                    "integrations": {
                        "tqms": { "SanghBranch": "Loadboard sthaniya" }
                    },
                    "vehicleManagement": {
                        "displacedTagging": { "enabled": true }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Fee heads
        db_state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "3",
                    "name": "सदस्यता नविकरण शूल्क",
                    "fiscalYear": "2083/84",
                    "displayOrder": 1
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Users (SuperAdmin + Loadboard Admin + OTS User)
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "1",
                    "name": "Platform Super",
                    "email": "super@narayani.test",
                    "role": "SuperAdmin",
                    "allBranches": true
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "2",
                    "name": "Loadboard Admin",
                    "email": "lb-admin@narayani.test",
                    "role": "Admin",
                    "branchId": "1",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "3",
                    "name": "OTS Operator",
                    "email": "ots-op@narayani.test",
                    "role": "Operator",
                    "branchId": "2",
                    "sanghBranch": "One Truck Sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("One Truck Sthaniya".into()),
            },
        );

        // Vehicles:
        // v101: Active member (expired insurance, valid bluebook, expired membership period)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "34482",
                    "VehicleNumber": "RA-9-GA-9990",
                    "VehicleType": "22 dimensional",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE", "Date": "2082-04-01" },
                    "Owners": [{
                        "OwnerId": 700,
                        "Name": "Samir Thapa",
                        "Type": "Main Owner",
                        "Phone": "9854712581",
                        "Address": "Bara",
                        "CitizenshipNumber": "CIT-700"
                    }],
                    "Compliance": {
                        "Insurance": { "ExpiryAd": "2020-01-01" },
                        "Bluebook": { "ExpiryAd": "2099-01-01" },
                        "RoutePermit": { "ExpiryAd": "2021-06-01" },
                        "CheckPass": { "ExpiryAd": "2099-01-01" }
                    }
                })),
                external_content: Some(json!({ "createdTime": "2026-11-29T10:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // v102: Active member sharing same owner phone (tests /vehicles/owners grouping) & blacklisted
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(102),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "34483",
                    "VehicleNumber": "State-3-D-HN-9866",
                    "VehicleType": "Bus",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "metadata": { "isBlacklisted": true },
                    "Owners": [{
                        "OwnerId": 700,
                        "Name": "Samir Thapa",
                        "Type": "Main Owner",
                        "Phone": "9854712581",
                        "Address": "Bara"
                    }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-30T10:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // v103: Non-member blacklisted & neverBilled
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(103),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "34484",
                    "VehicleNumber": "BA-02-KHA-1111",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "BLACKLISTED" },
                    "Owners": [{
                        "OwnerId": 701,
                        "Name": "Ramesh Adhikari",
                        "Type": "Main Owner",
                        "Phone": "9811111111",
                        "Address": "Chitwan"
                    }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-20T10:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // v104: Inactive member (only billed in 2082/83)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(104),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "34485",
                    "VehicleNumber": "LU-01-KHA-2222",
                    "VehicleType": "Bus",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "INACTIVE" },
                    "Owners": [{ "Name": "Inactive Owner", "Phone": "9822222222", "Address": "Makwanpur" }]
                })),
                external_content: Some(json!({ "createdTime": "2025-11-20T10:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // v201: Another tenant (One Truck Sthaniya)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(201),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "90001",
                    "VehicleNumber": "NA-5-KHA-7777",
                    "VehicleType": "Truck",
                    "sanghBranch": "One Truck Sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "OTS Owner", "Phone": "9899999999", "Address": "Pokhara" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-25T10:00:00Z" })),
                sangh_branch: Some("One Truck Sthaniya".into()),
            },
        );
        // Dead tombstone VehicleResource (inner_content = None)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(999),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: None,
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        db_state.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "vehicleId": "34482",
                    "vehicleNumber": "RA-9-GA-9990",
                    "memberNumber": "MAIN-001",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: Some(json!({ "createdTime": "2026-11-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Bills
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(300),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.300",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "नगद",
                    "billingDate": "2026-11-30",
                    "paidAt": "2026-11-30T10:00:00Z",
                    "periodStart": "2026-08-01",
                    "periodEnd": "2026-09-01",
                    "billingMonths": 1,
                    "total": 793.0,
                    "customerName": "Samir Thapa",
                    "phone": "9854712581",
                    "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                    "createdBy": { "id": "2", "name": "Loadboard Admin", "username": "lb-admin@narayani.test" },
                    "vehicle": { "id": "34482", "vehicleNumber": "RA-9-GA-9990", "vehicleType": "22 dimensional" },
                    "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 793.0 }],
                    "printHistory": [{ "at": "2026-11-30T10:01:00Z" }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(301),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "ESW.301",
                    "billingType": "GENERAL",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "eSewa",
                    "billingDate": "2026-11-29",
                    "paidAt": "2026-11-29T10:00:00Z",
                    "periodStart": "2026-11-29",
                    "periodEnd": "2099-07-16",
                    "total": 1200.0,
                    "customerName": "Samir Thapa",
                    "phone": "9854712581",
                    "branch": { "id": "5", "name": "Esewa", "BranchCode": "8" },
                    "createdBy": { "id": "2", "name": "Loadboard Admin", "username": "lb-admin@narayani.test" },
                    "vehicle": { "id": "34483", "vehicleNumber": "State-3-D-HN-9866", "vehicleType": "Bus" },
                    "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 1200.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(302),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.302",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2082/83",
                    "status": "PAID",
                    "paymentMethod": "नगद",
                    "billingDate": "2025-11-15",
                    "paidAt": "2025-11-15T10:00:00Z",
                    "periodStart": "2025-11-15",
                    "periodEnd": "2026-01-15",
                    "total": 500.0,
                    "customerName": "Inactive Owner",
                    "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                    "vehicle": { "id": "34485", "vehicleNumber": "LU-01-KHA-2222", "vehicleType": "Bus" },
                    "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Cancelled bill in 2083/84 (should show in /bills/list when status=all or status=CANCELLED, excluded from income totals)
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(303),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.303",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "CANCELLED",
                    "paymentMethod": "नगद",
                    "billingDate": "2026-11-28",
                    "paidAt": "2026-11-28T10:00:00Z",
                    "total": 999.0,
                    "customerName": "Void User",
                    "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                    "vehicle": { "id": "34482", "vehicleNumber": "RA-9-GA-9990", "vehicleType": "22 dimensional" },
                    "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 999.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Tombstone null-content bill
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(323),
                resource_name: Some(ResourceName::BillResource),
                inner_content: None,
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // OTS tenant bill
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(401),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "OTS.401",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "नगद",
                    "billingDate": "2026-11-25",
                    "paidAt": "2026-11-25T10:00:00Z",
                    "total": 4000.0,
                    "customerName": "OTS Owner",
                    "branch": { "id": "2", "name": "OTS Branch", "BranchCode": "OTS" },
                    "vehicle": { "id": "90001", "vehicleNumber": "NA-5-KHA-7777", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 4000.0 }],
                    "sanghBranch": "One Truck Sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("One Truck Sthaniya".into()),
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let super_tok = create_jwt_with_context(
            "super@narayani.test",
            &Roles::SuperAdmin,
            Some(1),
            Some("SuperAdmin".into()),
            None,
        )
        .unwrap();
        let lb_admin_tok = create_jwt_with_context(
            "lb-admin@narayani.test",
            &Roles::Admin,
            Some(2),
            Some("Admin".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();
        let ots_op_tok = create_jwt_with_context(
            "ots-op@narayani.test",
            &Roles::Operator,
            Some(3),
            Some("Operator".into()),
            Some("One Truck Sthaniya".into()),
        )
        .unwrap();

        (s_data, super_tok, lb_admin_tok, ots_op_tok)
    }

    #[actix_web::test]
    async fn projected_endpoints_and_enhancements_work_end_to_end() {
        let (s_data, super_tok, lb_admin_tok, ots_op_tok) = setup_full_test_server().await;

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/bootstrap")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("", web::get().to(bootstrap_handler)),
                )
                .service(
                    web::scope("/api/v1/dashboard")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/overview", web::get().to(dashboard_overview_handler)),
                )
                .service(
                    web::scope("/api/v1/members")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(members::configure_routes),
                )
                .service(
                    web::scope("/api/v1/bills").service(
                        web::resource("/list")
                            .route(web::get().to(bills_list_handler))
                            .wrap(AuthMiddleware::with_roles(&[
                                Roles::User,
                                Roles::Admin,
                                Roles::Operator,
                                Roles::SuperAdmin,
                            ])),
                    ),
                )
                .service(
                    web::scope("/api/v1/vehicles")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(vehicles_list_handler))
                        .route("/owners", web::get().to(vehicles_owners_handler))
                        .route(
                            "/compliance/arrears",
                            web::get().to(vehicles_compliance_arrears_handler),
                        ),
                )
                .service(
                    web::scope("/api/v1/platform")
                        .wrap(AuthMiddleware::with_role(Roles::SuperAdmin))
                        .route("/overview", web::get().to(platform_overview_handler)),
                )
                .service(
                    web::scope("/api/v1/reports")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(reports::configure_routes),
                )
                .service(
                    web::scope("/api/v1/streams")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route(
                            "/read/{resource_name}/{batch_size}/{offset}/{batch_count}",
                            web::get().to(api_stream::read_all_sse),
                        ),
                )
                .service(
                    web::scope("/api/v1")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/read/{resource_name}/{id}", web::get().to(actions::read)),
                ),
        )
        .await;

        // 1. /api/v1/bootstrap + ETag 304 + redacted secrets for non-SuperAdmin
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/bootstrap")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let etag = resp
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let boot: Value = actix_test::read_body_json(resp).await;
        assert_eq!(boot["user"]["email"], "lb-admin@narayani.test");
        assert_eq!(boot["branches"].as_array().unwrap().len(), 1);
        assert_eq!(boot["branches"][0]["code"], "MAIN");
        assert_eq!(
            boot["settingsResolved"]["notifications"]["sms"]["apiKey"],
            "[REDACTED]"
        );

        let req_304 = actix_test::TestRequest::get()
            .uri("/api/v1/bootstrap")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .insert_header((header::IF_NONE_MATCH, etag.as_str()))
            .to_request();
        let resp_304 = actix_test::call_service(&app, req_304).await;
        assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);

        // 2. /api/v1/dashboard/overview (tenant-isolated, excludes CANCELLED 303 and OTS 401)
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let ov: Value = actix_test::read_body_json(resp).await;
        assert_eq!(ov["fiscalYear"], "2083/84");
        assert_eq!(ov["kpis"]["totalMembers"], 3);
        assert_eq!(ov["kpis"]["activeMembers"], 2);
        assert_eq!(ov["kpis"]["inactiveMembers"], 1);
        assert_eq!(ov["kpis"]["blacklistedMembers"], 1);
        assert_eq!(ov["kpis"]["totalCollectionAmount"], 1993.0);
        assert_eq!(ov["kpis"]["totalReceiptsCount"], 2);
        assert_eq!(ov["incomeTrend"].as_array().unwrap().len(), 12);
        assert_eq!(ov["recentBillings"].as_array().unwrap().len(), 2);

        // 3. /api/v1/bills/list pagination, filter, search, finalDigits, printedCopyCount
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&paymentMethod=eSewa&page=1&pageSize=5")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let bills: Value = actix_test::read_body_json(resp).await;
        assert_eq!(bills["total"], 1);
        assert_eq!(bills["rows"][0]["receiptNumber"], "ESW.301");
        assert_eq!(bills["rows"][0]["finalDigits"], "9866");
        assert_eq!(bills["rows"][0]["branchName"], "Esewa");

        let req_paid_all = actix_test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&search=MAIN.300")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let bills_main: Value = actix_test::read_body_json(actix_test::call_service(&app, req_paid_all).await).await;
        assert_eq!(bills_main["rows"][0]["printedCopyCount"], 1);

        // 4. /api/v1/members/counts & /list & ensure /api/v1/members/2083/84 is NOT shadowed
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/members/counts?fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let counts: Value = actix_test::read_body_json(actix_test::call_service(&app, req).await).await;
        assert_eq!(counts["counts"]["total"], 3);
        assert_eq!(counts["counts"]["active"], 2);
        assert_eq!(counts["counts"]["inactive"], 1);
        assert_eq!(counts["counts"]["blacklisted"], 1);
        assert_eq!(counts["counts"]["nonMemberBlacklisted"], 1);

        let req_non_mem = actix_test::TestRequest::get()
            .uri("/api/v1/members/list?tab=nonMemberBlacklisted&fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let non_mem: Value = actix_test::read_body_json(actix_test::call_service(&app, req_non_mem).await).await;
        assert_eq!(non_mem["total"], 1);
        assert_eq!(non_mem["rows"][0]["vehicleNumber"], "BA-02-KHA-1111");
        assert_eq!(non_mem["rows"][0]["isBlacklisted"], true);

        let req_fy_legacy = actix_test::TestRequest::get()
            .uri("/api/v1/members/2083/84")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let resp_fy = actix_test::call_service(&app, req_fy_legacy).await;
        assert_eq!(resp_fy.status(), StatusCode::OK);
        let legacy_members: Value = actix_test::read_body_json(resp_fy).await;
        assert!(legacy_members.get("total_users").is_some());

        // 5. /api/v1/vehicles/list, /owners, /compliance/arrears
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/list?page=1&pageSize=10&status=ACTIVE")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let vlist: Value = actix_test::read_body_json(actix_test::call_service(&app, req).await).await;
        assert_eq!(vlist["total"], 2);

        let req = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/owners?page=1&pageSize=10&search=Samir")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let owners: Value = actix_test::read_body_json(actix_test::call_service(&app, req).await).await;
        assert_eq!(owners["totalOwners"], 1);
        assert_eq!(owners["rows"][0]["vehicleCount"], 2);

        let req_ins = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/compliance/arrears?view=insurance&complianceStatus=expired&overdueAge=180+")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let ins: Value = actix_test::read_body_json(actix_test::call_service(&app, req_ins).await).await;
        assert_eq!(ins["total"], 1);
        assert_eq!(ins["rows"][0]["vehicleNumber"], "RA-9-GA-9990");
        assert_eq!(ins["rows"][0]["complianceStatus"], "expired");

        let req_never = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/compliance/arrears?view=neverBilled")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let never: Value = actix_test::read_body_json(actix_test::call_service(&app, req_never).await).await;
        assert_eq!(never["total"], 1);
        assert_eq!(never["rows"][0]["vehicleNumber"], "BA-02-KHA-1111");

        // 6. /api/v1/platform/overview SuperAdmin-only gate
        let req_op = actix_test::TestRequest::get()
            .uri("/api/v1/platform/overview")
            .insert_header(("Authorization", format!("Bearer {ots_op_tok}")))
            .to_request();
        let err_op = actix_test::try_call_service(&app, req_op)
            .await
            .err()
            .expect("Operator must get 403 on platform overview");
        assert_eq!(err_op.as_response_error().status_code(), StatusCode::FORBIDDEN);

        let req_sa = actix_test::TestRequest::get()
            .uri("/api/v1/platform/overview")
            .insert_header(("Authorization", format!("Bearer {super_tok}")))
            .to_request();
        let plat: Value = actix_test::read_body_json(actix_test::call_service(&app, req_sa).await).await;
        assert_eq!(plat["tenantBranches"]["totalTenants"], 2);
        assert_eq!(plat["integrations"]["sms"]["configured"], true);
        assert!(!plat.to_string().contains("secret-api-key"));

        // 7. Generic /read/VehicleResource/all (?fields= sparse projection, excludes null id=999, ETag -> 304)
        let req_read = actix_test::TestRequest::get()
            .uri("/api/v1/read/VehicleResource/all?fields=id,inner_content.VehicleId,VehicleNumber")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let resp_read = actix_test::call_service(&app, req_read).await;
        assert_eq!(resp_read.status(), StatusCode::OK);
        let read_etag = resp_read
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let read_rows: Vec<Value> = actix_test::read_body_json(resp_read).await;
        // Loadboard sthaniya has 4 non-null vehicles (101, 102, 103, 104); tombstone 999 is excluded!
        assert_eq!(read_rows.len(), 4);
        assert!(read_rows.iter().all(|r| r["id"] != 999));
        assert!(read_rows[0]["inner_content"].get("Owners").is_none());
        assert!(read_rows[0]["inner_content"].get("VehicleId").is_some());

        let req_read_304 = actix_test::TestRequest::get()
            .uri("/api/v1/read/VehicleResource/all?fields=id,inner_content.VehicleId,VehicleNumber")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .insert_header((header::IF_NONE_MATCH, read_etag.as_str()))
            .to_request();
        let resp_read_304 = actix_test::call_service(&app, req_read_304).await;
        assert_eq!(resp_read_304.status(), StatusCode::NOT_MODIFIED);

        // 8. Generic SSE /streams/read/BillResource/25/0/all?fields=id,receiptNumber excludes tombstone 323
        let req_sse = actix_test::TestRequest::get()
            .uri("/api/v1/streams/read/BillResource/25/0/all?fields=id,receiptNumber")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let resp_sse = actix_test::call_service(&app, req_sse).await;
        assert_eq!(resp_sse.status(), StatusCode::OK);
        let body_bytes = to_bytes(resp_sse.into_body()).await.unwrap();
        let sse_text = String::from_utf8(body_bytes.to_vec()).unwrap();
        assert!(!sse_text.contains("323"));
        assert!(sse_text.contains("ESW.301"));

        // 9. Report filter parity (paymentMethod + status + user) & ETag 304 on /reports/income
        let req_inc = actix_test::TestRequest::get()
            .uri("/api/v1/reports/income?fiscalYear=2083/84&paymentMethod=eSewa&user=Loadboard%20Admin")
            .insert_header(("Authorization", format!("Bearer {super_tok}")))
            .to_request();
        let resp_inc = actix_test::call_service(&app, req_inc).await;
        assert_eq!(resp_inc.status(), StatusCode::OK);
        let inc_etag = resp_inc
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let inc_body: Value = actix_test::read_body_json(resp_inc).await;
        assert_eq!(inc_body["pagination"]["total"], 1);
        assert_eq!(inc_body["summary"]["totalIncome"], 1200.0);

        let req_inc_304 = actix_test::TestRequest::get()
            .uri("/api/v1/reports/income?fiscalYear=2083/84&paymentMethod=eSewa&user=Loadboard%20Admin")
            .insert_header(("Authorization", format!("Bearer {super_tok}")))
            .insert_header((header::IF_NONE_MATCH, inc_etag.as_str()))
            .to_request();
        let resp_inc_304 = actix_test::call_service(&app, req_inc_304).await;
        assert_eq!(resp_inc_304.status(), StatusCode::NOT_MODIFIED);

        let req_inc_cancelled = actix_test::TestRequest::get()
            .uri("/api/v1/reports/income?fiscalYear=2083/84&status=CANCELLED")
            .insert_header(("Authorization", format!("Bearer {super_tok}")))
            .to_request();
        let inc_cancelled: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_inc_cancelled).await).await;
        assert_eq!(inc_cancelled["pagination"]["total"], 1);
        assert_eq!(inc_cancelled["rows"][0]["receiptNumber"], "MAIN.303");

        // 10. Zero-clone member bucket refs borrow canonical vehicles without cloning
        {
            let cache = s_data.cache.read().await;
            let q_fy = DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                ..Default::default()
            };
            let tctx = TenantContext::tenant("Loadboard sthaniya");
            let refs = compute_member_bucket_refs_with_tenant(&q_fy, &cache, &[], current_date(), &tctx);
            let owned = narayani_analytics::dashboard::compute_member_buckets_with_tenant(
                &q_fy,
                &cache,
                &[],
                current_date(),
                &tctx,
            );
            assert_eq!(refs.total_users.len(), owned.total_users.len());
            assert_eq!(refs.total_active_users.len(), owned.total_active_users.len());
            assert!(refs
                .total_users
                .iter()
                .all(|c| matches!(c, std::borrow::Cow::Borrowed(_))));
        }

        // 11. Targeted indexed SQL point-lookups work without full-table scan
        let user_lookup = s_data
            .db
            .find_user_by_email("lb-admin@narayani.test")
            .await
            .expect("indexed email query")
            .expect("user found");
        assert_eq!(user_lookup.id, Some(2));
        assert!(s_data
            .db
            .find_user_by_email("missing@narayani.test")
            .await
            .unwrap()
            .is_none());
    }

    #[actix_web::test]
    async fn members_list_uses_latest_history_vehicle_number_only_on_member_routes() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;

            // Add a displaced vehicle (105) + MemberResource
            cache.write(
                ResourceName::VehicleResource,
                105,
                DatabaseResource {
                    id: Some(105),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "34486",
                        "VehicleNumber": "KO-01-PA-3333",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Displaced Owner", "Phone": "9833333333", "Address": "Jhapa" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T10:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::MemberResource,
                2,
                DatabaseResource {
                    id: Some(2),
                    resource_name: Some(ResourceName::MemberResource),
                    inner_content: Some(json!({
                        "vehicleId": "34486",
                        "vehicleNumber": "KO-01-PA-3333",
                        "isDisplaced": true,
                        "status": "DISPLACED",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T11:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // VehicleHistoryResource updates (sangh_branch = None as produced by record_vehicle_change updates)
            for (hid, db_id, vid, old_num, new_num) in [
                (1, 101, "34482", "RA-9-GA-9990", "Province-5-01-GA-9990"),
                (2, 102, "34483", "State-3-D-HN-9866", "Bagmati-01-HN-9866"),
                (3, 103, "34484", "BA-02-KHA-1111", "Province-3-02-KHA-1111"),
                (4, 104, "34485", "LU-01-KHA-2222", "Lumbini-01-KHA-2222"),
                (5, 105, "34486", "KO-01-PA-3333", "Koshi-01-PA-3333"),
            ] {
                let mut chain =
                    crate::vehicle_history::VehicleHistoryChain::new(format!("VHIST-VIEW-{hid}"));
                let old_s = json!({ "VehicleId": vid, "VehicleNumber": old_num });
                let new_s = json!({ "VehicleId": vid, "VehicleNumber": new_num });
                chain.prepend_node(
                    crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                    Some(db_id),
                    Some(&old_s),
                    Some(&new_s),
                    None,
                    None,
                );
                cache.write(
                    ResourceName::VehicleHistoryResource,
                    hid,
                    DatabaseResource {
                        id: Some(hid),
                        resource_name: Some(ResourceName::VehicleHistoryResource),
                        inner_content: Some(chain.to_json_value()),
                        external_content: None,
                        sangh_branch: None,
                    },
                );
            }
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        }

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/members")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(members::configure_routes),
                )
                .service(
                    web::scope("/api/v1/vehicles")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(vehicles_list_handler)),
                )
                .service(
                    web::scope("/api/v1/bills").service(
                        web::resource("/list")
                            .route(web::get().to(bills_list_handler))
                            .wrap(AuthMiddleware::with_roles(&[
                                Roles::User,
                                Roles::Admin,
                                Roles::Operator,
                                Roles::SuperAdmin,
                            ])),
                    ),
                )
                .service(
                    web::scope("/api/v1")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/read/{resource_name}/{id}", web::get().to(actions::read)),
                ),
        )
        .await;

        // 1. /api/v1/members/list tabs show latest vehicleNumber from VehicleHistoryResource
        for (tab, expected_plates) in [
            (
                "all",
                vec![
                    "Province-5-01-GA-9990",
                    "Bagmati-01-HN-9866",
                    "Lumbini-01-KHA-2222",
                ],
            ),
            (
                "active",
                vec!["Province-5-01-GA-9990", "Bagmati-01-HN-9866"],
            ),
            ("new", vec!["Province-5-01-GA-9990", "Bagmati-01-HN-9866"]),
            ("displaced", vec!["Koshi-01-PA-3333"]),
            ("blacklisted", vec!["Bagmati-01-HN-9866"]),
            ("nonMemberBlacklisted", vec!["Province-3-02-KHA-1111"]),
        ] {
            let req = actix_test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/members/list?tab={tab}&fiscalYear=2083/84&pageSize=50"
                ))
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request();
            let resp = actix_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::OK, "tab {tab} failed");
            let body: Value = actix_test::read_body_json(resp).await;
            let got: Vec<String> = body["rows"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
                .collect();
            for exp in expected_plates {
                assert!(
                    got.contains(&exp.to_string()),
                    "tab {tab} expected latest plate {exp}, got {got:?}"
                );
            }
        }

        // Also verify searching by the latest plate in members/list works
        let req_search = actix_test::TestRequest::get()
            .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&search=Province-5-01-GA-9990")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let search_body: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_search).await).await;
        assert_eq!(search_body["total"], 1);
        assert_eq!(
            search_body["rows"][0]["vehicleNumber"],
            "Province-5-01-GA-9990"
        );

        // 2. Non-member routes STILL return the original unchanged vehicle numbers
        let req_vlist = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/list?page=1&pageSize=20")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let vlist: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_vlist).await).await;
        let vlist_nums: Vec<String> = vlist["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(vlist_nums.contains(&"RA-9-GA-9990".to_string()));
        assert!(!vlist_nums.contains(&"Province-5-01-GA-9990".to_string()));

        let req_blist = actix_test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=20")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let blist: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_blist).await).await;
        let blist_nums: Vec<String> = blist["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(blist_nums.contains(&"RA-9-GA-9990".to_string()));
        assert!(!blist_nums.contains(&"Province-5-01-GA-9990".to_string()));

        let req_read = actix_test::TestRequest::get()
            .uri("/api/v1/read/VehicleResource/all")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let read_rows: Vec<Value> =
            actix_test::read_body_json(actix_test::call_service(&app, req_read).await).await;
        let read_nums: Vec<String> = read_rows
            .iter()
            .filter_map(|r| r["inner_content"]["VehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(read_nums.contains(&"RA-9-GA-9990".to_string()));
        assert!(!read_nums.contains(&"Province-5-01-GA-9990".to_string()));

        // 3. Stale plate on BillResource + VehicleResource.currentVehicleNumber -> members/list shows currentVehicleNumber (not stale bill plate)
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                106,
                DatabaseResource {
                    id: Some(106),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "34487",
                        "VehicleNumber": "OLD-BILL-777",
                        "currentVehicleNumber": "Province-4-01-KA-7770",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Current Plate Owner", "Phone": "9844444444", "Address": "Kaski" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-29T12:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                305,
                DatabaseResource {
                    id: Some(305),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.305",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-30",
                        "paidAt": "2026-11-30T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "34487", "vehicleNumber": "OLD-BILL-777", "vehicleType": "Truck" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
        }

        let req_curr = actix_test::TestRequest::get()
            .uri("/api/v1/members/list?tab=active&fiscalYear=2083/84&pageSize=50")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let body_curr: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_curr).await).await;
        let curr_nums: Vec<String> = body_curr["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(curr_nums.contains(&"Province-4-01-KA-7770".to_string()));
        assert!(!curr_nums.contains(&"OLD-BILL-777".to_string()));

        let req_blist_2 = actix_test::TestRequest::get()
            .uri("/api/v1/bills/list?fiscalYear=2083/84&page=1&pageSize=20")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let blist_2: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_blist_2).await).await;
        let blist_2_nums: Vec<String> = blist_2["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(blist_2_nums.contains(&"OLD-BILL-777".to_string()));
        assert!(!blist_2_nums.contains(&"Province-4-01-KA-7770".to_string()));
    }
}
