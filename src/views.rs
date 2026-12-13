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
use narayani_analytics::dashboard::{compute_member_bucket_refs_with_tenant, is_vehicle_displaced};
use narayani_analytics::reports::common::{
    is_receipt_cancelled_status, matches_payment_method_filter, matches_status_filter, paginate,
    round2, DateBasis, DateRangeFilter,
};
use narayani_analytics::reports::filter_options::build_user_filter_aliases;
use narayani_analytics::reports::resolve_caller_branch_context;
use narayani_billing::is_vehicle_blacklisted;
use narayani_core::{
    extract_branch_code, extract_sangh_branch_from_resource, extract_string_or_int, is_bill_ignored,
    normalize_key, normalize_tenant_slug, normalize_vehicle_number, normalize_vehicle_search,
    primary_sangh_branch, split_sangh_branches, TenantContext,
};
use narayani_date::{
    ad_date_str_to_bs_ymd, canonical_fiscal_year_short, parse_fiscal_year_start,
    parse_naive_date_converting_bs_to_ad,
};
use narayani_plate::canonical_normalized_key;
use narayani_settings::{
    current_bs_fiscal_year_start_year, generate_fiscal_year_selector, load_settings_from_resources,
    resolve_sangh_code_from_resources,
};
use narayani_storage::{ProjectedReceipt, ReportIndex};
use narayani_vehicle_history::{
    extract_current_vehicle_number_field, pick_preferred_display_vehicle_number,
    VehicleHistoryLatestNumberIndex,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Deref;
use std::sync::{Arc, OnceLock, RwLock};

// =========================================================================
// Shared Projection & Hydration Helpers
// =========================================================================

pub(crate) async fn ensure_cache_buckets_loaded(s_data: &ServerData, resources: &[ResourceName]) {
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

pub(crate) async fn ensure_reports_fresh_if_needed(s_data: &ServerData) {
    if !s_data.cache.read().await.is_reports_dirty() {
        return;
    }
    let mut cache = s_data.cache.write().await;
    cache.ensure_reports_fresh();
}

pub(crate) async fn ensure_user_directory_loaded_arc(
    s_data: &ServerData,
) -> Arc<Vec<DatabaseResource>> {
    {
        let cache = s_data.cache.read().await;
        if cache.user_version() > 0 {
            return cache.derived().user_directory.all_users_arc();
        }
        if let Ok(cached) = cache.read_all(ResourceName::UserResource) {
            if !cached.is_empty() {
                let cloned: Vec<DatabaseResource> = cached.into_iter().cloned().collect();
                drop(cache);
                let mut w = s_data.cache.write().await;
                if w.user_version() == 0 {
                    w.sync_user_directory(cloned);
                    w.ensure_reports_fresh();
                }
                return w.derived().user_directory.all_users_arc();
            }
        }
    }
    let fetched = s_data
        .db
        .read_all_resource(ResourceName::UserResource)
        .await
        .unwrap_or_default();
    let mut w = s_data.cache.write().await;
    if w.user_version() == 0 {
        w.sync_user_directory(fetched);
        w.ensure_reports_fresh();
    }
    w.derived().user_directory.all_users_arc()
}

pub(crate) async fn ensure_user_directory_loaded(s_data: &ServerData) -> Vec<DatabaseResource> {
    (*ensure_user_directory_loaded_arc(s_data).await).clone()
}

async fn load_users_from_db_or_cache(s_data: &ServerData) -> Vec<DatabaseResource> {
    ensure_user_directory_loaded(s_data).await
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

fn s_map_field(map: &serde_json::Map<String, Value>, keys: &[&str]) -> String {
    for k in keys {
        if let Some(s) = map.get(*k).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(n) = extract_string_or_int(map.get(*k)) {
            if !n.is_empty() {
                return n;
            }
        }
    }
    String::new()
}

fn s_field_or_obj_name(obj: &Value, keys: &[&str]) -> String {
    for k in keys {
        match obj.get(*k) {
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
            Some(Value::Object(map)) => {
                let name = s_map_field(map, &["name", "Name", "fullName", "FullName"]);
                if !name.is_empty() {
                    return name;
                }
            }
            _ => {}
        }
    }
    String::new()
}

fn normalize_date_display(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return dt.date_naive().format("%Y-%m-%d").to_string();
    }
    if trimmed.len() >= 10 && trimmed.as_bytes().get(4) == Some(&b'-') && trimmed.as_bytes().get(7) == Some(&b'-') {
        let prefix = &trimmed[..10];
        if prefix.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
            return prefix.to_string();
        }
    }
    trimmed.to_string()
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
    let reg_obj = inner
        .get("Registration")
        .or_else(|| inner.get("registration"));
    let status = reg_obj
        .and_then(|r| r.get("Status").or_else(|| r.get("status")))
        .or_else(|| inner.get("status"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("ACTIVE")
        .to_string();

    let raw_reg_date = reg_obj
        .and_then(|r| {
            r.get("Date")
                .or_else(|| r.get("RegistrationDate"))
                .or_else(|| r.get("RegisteredDate"))
                .or_else(|| r.get("date"))
                .or_else(|| r.get("registrationDate"))
        })
        .or_else(|| inner.get("registrationDate"))
        .or_else(|| inner.get("RegistrationDate"))
        .or_else(|| inner.get("registeredAt"))
        .or_else(|| inner.get("createdAt"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let reg_date = normalize_date_display(raw_reg_date);

    let mut owner_name = s_field_or_obj_name(
        inner,
        &[
            "ownerName",
            "OwnerName",
            "customerName",
            "sawariDhaniName",
            "sawariDhani",
            "mainOwner",
            "owner",
            "Owner",
        ],
    );
    let mut operator_name = s_field_or_obj_name(
        inner,
        &[
            "sanchalakName",
            "SanchalakName",
            "sanchalak_name",
            "sanchalak",
            "Sanchalak",
            "operatorName",
            "OperatorName",
            "operator_name",
            "operator",
            "Operator",
        ],
    );
    if operator_name.is_empty() {
        if let Some(meta) = inner.get("metadata") {
            operator_name = s_field_or_obj_name(
                meta,
                &[
                    "sanchalakName",
                    "SanchalakName",
                    "sanchalak",
                    "operatorName",
                    "OperatorName",
                ],
            );
        }
    }

    let mut phone = s_field(
        inner,
        &[
            "phone",
            "Phone",
            "ownerPhone",
            "smsPhone",
            "mobile",
            "contactPhone",
            "phoneNumber",
        ],
    );
    let mut email = s_field(
        inner,
        &[
            "email",
            "Email",
            "ownerEmail",
            "OwnerEmail",
            "customerEmail",
        ],
    );
    let mut address = s_field(
        inner,
        &["address", "Address", "ownerAddress", "OwnerAddress"],
    );
    let mut is_dummy_phone_used = b_field(inner, &["isDummyPhoneUsed", "IsDummyPhoneUsed"]);

    if let Some(meta) = inner.get("metadata") {
        if phone.is_empty() {
            phone = s_field(meta, &["smsPhone", "phone", "Phone"]);
        }
        if email.is_empty() {
            email = s_field(meta, &["email", "Email"]);
        }
        if address.is_empty() {
            address = s_field(meta, &["address", "Address"]);
        }
    }

    if let Some(owners) = inner
        .get("Owners")
        .or_else(|| inner.get("owners"))
        .and_then(Value::as_array)
    {
        let mut main_owner_entry: Option<&Value> = None;
        let mut non_sanchalak_named_entry: Option<&Value> = None;

        for o in owners {
            let otype = s_field(o, &["Type", "type", "role", "Role"]).to_ascii_lowercase();
            let is_sanchalak_role = otype.contains("sanchalak")
                || otype.contains("operator")
                || b_field(o, &["isSanchalak", "IsSanchalak", "isOperator", "IsOperator"]);
            let oname = s_field(o, &["Name", "name", "fullName", "FullName"]);

            if is_sanchalak_role && operator_name.is_empty() && !oname.is_empty() {
                operator_name = oname.clone();
            }

            if otype.contains("main") && !is_sanchalak_role && !oname.is_empty() && main_owner_entry.is_none() {
                main_owner_entry = Some(o);
            }
            if !is_sanchalak_role && !oname.is_empty() && non_sanchalak_named_entry.is_none() {
                non_sanchalak_named_entry = Some(o);
            }
        }

        if owner_name.is_empty() {
            if let Some(o) = main_owner_entry.or(non_sanchalak_named_entry) {
                owner_name = s_field(o, &["Name", "name", "fullName", "FullName"]);
                if phone.is_empty() {
                    phone = s_field(o, &["Phone", "phone", "SmsPhone", "smsPhone", "Mobile", "mobile"]);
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

        // Fill remaining contact details from any owner entry (even when Name is blank e.g. "  ")
        for o in owners {
            if phone.is_empty() {
                phone = s_field(o, &["Phone", "phone", "SmsPhone", "smsPhone", "Mobile", "mobile"]);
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

    let member_number = s_field(
        inner,
        &["memberNumber", "membershipNumber", "MemberNumber", "memberNo"],
    );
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

#[derive(Clone)]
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
    pub address: String,
    pub phone: String,
    pub contact_person: String,
    pub billing_entity_ids: Vec<String>,
    pub allow_manual_receipt_amount_override: bool,
}

fn extract_string_array(obj: &Value, keys: &[&str]) -> Vec<String> {
    for key in keys {
        if let Some(arr) = obj.get(*key).and_then(Value::as_array) {
            let vals: Vec<String> = arr
                .iter()
                .filter_map(|v| {
                    extract_string_or_int(Some(v)).or_else(|| {
                        v.as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from)
                    })
                })
                .collect();
            return vals;
        }
    }
    Vec::new()
}

pub async fn bootstrap_handler(
    req: HttpRequest,
    query: web::Query<BootstrapQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::BranchResource,
            ResourceName::SettingResource,
            ResourceName::BillingEntityResource,
        ],
    )
    .await;
    ensure_user_directory_loaded(&s_data).await;
    {
        let needs_bs_refresh = s_data.cache.read().await.is_branches_or_settings_dirty();
        if needs_bs_refresh {
            s_data.cache.write().await.ensure_branches_and_settings_fresh();
        }
    }

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let caller_is_super_admin = crate::actions::is_super_admin(&req);
    let requested_tenant = non_empty_opt(q.tenant_id.as_deref());
    let tenant_ctx = {
        let cache = s_data.cache.read().await;
        crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, requested_tenant)
    };

    let (cache_ver, user_ver) = {
        let cache = s_data.cache.read().await;
        let fp = cache.resources_version_fingerprint(&[
            ResourceName::BranchResource,
            ResourceName::SettingResource,
            ResourceName::BillingEntityResource,
            ResourceName::PermissionResource,
            ResourceName::UserResource,
        ]);
        (fp, cache.user_version())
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
        "bootstrap/v4",
        &cache_ver,
        &user_ver.to_string(),
        caller_sub,
        &caller_uid,
        &caller_role,
        &format!("{tenant_ctx:?}"),
        q.tenant_id.as_deref().unwrap_or(""),
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    // 1. User identity (from cached UserDirectory, falling back to DB only if absent)
    let cached_user_row = {
        let cache = s_data.cache.read().await;
        cache
            .derived()
            .user_directory
            .find_user(claims_opt.as_ref().and_then(|c| c.user_id), caller_sub)
            .map(|arc| (**arc).clone())
    };
    let user_row = if cached_user_row.is_some() {
        cached_user_row
    } else if let Some(uid) = claims_opt.as_ref().and_then(|c| c.user_id) {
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

    let tenant_id = match requested_tenant {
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
        let cache = s_data.cache.read().await;
        let kb = &cache.derived().known_branches;
        let from_derived: Vec<String> = kb
            .ordered_tenants
            .iter()
            .filter_map(|slug| kb.tenant_display_by_slug.get(slug).cloned())
            .collect();
        if from_derived.is_empty() {
            drop(cache);
            crate::access::collect_all_known_sthaniya_branches(&s_data).await
        } else {
            from_derived
        }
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

    // 4. Branches (deduplicated & enriched) + BillingEntities + Settings + Fiscal Years
    let (branches, billing_entities, mut app_settings, collapsed_branch_id_map) = {
        let cache = s_data.cache.read().await;
        let scoped_settings_rows: Vec<&DatabaseResource> = cache
            .read_all_scoped(ResourceName::SettingResource, &tenant_ctx)
            .unwrap_or_default()
            .into_iter()
            .filter(|s| is_non_null_tombstone(s))
            .collect();
        let settings = load_settings_from_resources(scoped_settings_rows)
            .unwrap_or_else(|| (*cache.cached_settings_ref()).clone());
        let mut branch_rows: Vec<&DatabaseResource> = cache
            .read_all_scoped(ResourceName::BranchResource, &tenant_ctx)
            .unwrap_or_default()
            .into_iter()
            .filter(|b| is_non_null_tombstone(b))
            .collect();
        branch_rows.sort_by_key(|b| {
            let inner = b.inner_content.as_ref().unwrap_or(&Value::Null);
            let st = s_field(inner, &["status", "Status"]);
            let is_inactive = !st.is_empty() && !st.eq_ignore_ascii_case("ACTIVE");
            (is_inactive, b.id.unwrap_or(i32::MAX))
        });

        let mut deduped_branches: Vec<BootstrapBranchDto> = Vec::new();
        let mut seen_branch_keys: HashMap<(String, String, String), String> = HashMap::new();
        let mut collapsed_ids: HashMap<String, String> = HashMap::new();

        for b in branch_rows {
            let inner = b.inner_content.as_ref().unwrap_or(&Value::Null);
            let id_str = extract_string_or_int(inner.get("id"))
                .unwrap_or_else(|| b.id.map(|i| i.to_string()).unwrap_or_default());
            let code = s_field(inner, &["code", "BranchCode", "branchCode"]);
            let name = s_field(inner, &["name", "branchName"]);
            let status_raw = s_field(inner, &["status", "Status"]);
            let status = if status_raw.is_empty() {
                "ACTIVE".to_string()
            } else {
                status_raw
            };
            let branch_scope = b
                .sangh_branch
                .as_deref()
                .map(narayani_core::normalize_tenant_slug)
                .unwrap_or_default();

            let code_l = code.to_ascii_lowercase();
            let name_l = name.to_ascii_lowercase();
            if !code_l.is_empty() && !name_l.is_empty() {
                let dedup_key = (branch_scope, code_l, name_l);
                if let Some(canonical_id) = seen_branch_keys.get(&dedup_key) {
                    collapsed_ids.insert(id_str, canonical_id.clone());
                    continue;
                }
                seen_branch_keys.insert(dedup_key, id_str.clone());
            }

            deduped_branches.push(BootstrapBranchDto {
                id: id_str,
                code,
                name,
                status,
                address: s_field(inner, &["address", "Address"]),
                phone: s_field(inner, &["phone", "Phone", "contactPhone"]),
                contact_person: s_field(inner, &["contactPerson", "contact_person"]),
                billing_entity_ids: extract_string_array(
                    inner,
                    &["billingEntityIds", "billing_entity_ids"],
                ),
                allow_manual_receipt_amount_override: b_field(
                    inner,
                    &[
                        "allowManualReceiptAmountOverride",
                        "allow_manual_receipt_amount_override",
                    ],
                ),
            });
        }

        let mut entity_rows: Vec<&DatabaseResource> = cache
            .read_all_scoped(ResourceName::BillingEntityResource, &tenant_ctx)
            .unwrap_or_default()
            .into_iter()
            .filter(|e| is_non_null_tombstone(e))
            .collect();
        entity_rows.sort_by_key(|e| e.id.unwrap_or(i32::MAX));
        let entity_dtos: Vec<Value> = entity_rows
            .into_iter()
            .map(|e| {
                let mut map = e
                    .inner_content
                    .as_ref()
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let id_str = extract_string_or_int(map.get("id"))
                    .unwrap_or_else(|| e.id.map(|i| i.to_string()).unwrap_or_default());
                map.insert("id".to_string(), Value::String(id_str));
                if let Some(ref sb) = e.sangh_branch {
                    map.entry("sanghBranch".to_string())
                        .or_insert_with(|| Value::String(sb.clone()));
                }
                Value::Object(map)
            })
            .collect();

        (deduped_branches, entity_dtos, settings, collapsed_ids)
    };

    let reconciled_branch_id = user_branch_id
        .map(|bid| collapsed_branch_id_map.get(&bid).cloned().unwrap_or(bid))
        .filter(|bid| branches.iter().any(|b| b.id == *bid))
        .or_else(|| {
            branches
                .iter()
                .find(|b| b.status.eq_ignore_ascii_case("ACTIVE"))
                .or_else(|| branches.first())
                .map(|b| b.id.clone())
        });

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
            "branchId": reconciled_branch_id,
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
        "billingEntities": billing_entities,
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
    #[serde(alias = "full_breakdown")]
    pub full_breakdown: Option<bool>,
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
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let users = ensure_user_directory_loaded_arc(&s_data).await;
    let today_date = current_date();
    let today_str = format!(
        "{}-{}-{}",
        today_date.date.year, today_date.date.month, today_date.date.day
    );

    let (tenant_ctx, caller, etag) = {
        let cache = s_data.cache.read().await;
        let requested_sangh = non_empty_opt(q.sangh_branch.as_deref());
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            requested_sangh,
        );
        let caller =
            resolve_caller_branch_context(claims_opt.as_ref(), &users, &cache.report_index);
        let qfp = query_fingerprint(&req);
        let ver_fp = cache.resources_version_fingerprint(&[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::BranchResource,
        ]);
        let etag = make_etag(&[
            "dashboard/overview/v4",
            &ver_fp,
            &cache.user_version().to_string(),
            &today_str,
            &format!("{tenant_ctx:?}"),
            caller.assigned_branch_name.as_deref().unwrap_or(""),
            &qfp,
        ]);
        if if_none_match_matches(&req, &etag) {
            return json_response_with_etag(&req, &etag, &Value::Null);
        }
        (tenant_ctx, caller, etag)
    };

    let db_vehicles = get_cached_db_vehicles(&s_data).await;
    let cache = s_data.cache.read().await;
    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());

    let dash_query = DashboardQuery {
        fiscal_year: q.fiscal_year.clone(),
        sangh_branch: q.sangh_branch.clone(),
        ..Default::default()
    };
    let buckets = get_or_compute_member_buckets_cached(
        &cache,
        &dash_query,
        &db_vehicles,
        today_date,
        &tenant_ctx,
    );

    let total_members = buckets.total_users.len();
    let active_members = buckets.total_active_users.len();
    let new_members = buckets.new_users.len();
    let displaced_members = buckets.scoped_displaced.len();
    let inactive_members = buckets.inactive_year.len();
    let blacklisted_members = buckets.blacklisted_count;

    let target_fy_canon = canonical_fiscal_year_short(&buckets.fiscal_year);
    let eff_branch = caller.effective_branch_lower(q.branch.as_deref());

    let cand_ids = cache.report_index.candidate_ids_vec(
        tenant_ctx.sangh_branch(),
        (!target_fy_canon.is_empty()).then_some(target_fy_canon.as_str()),
        None,
        None,
        None,
    );
    let cand_iter: Box<dyn Iterator<Item = &Arc<ProjectedReceipt>>> = match &cand_ids {
        Some(ids) => Box::new(
            ids.iter()
                .filter_map(|id| cache.report_index.receipts.get(id)),
        ),
        None => Box::new(cache.report_index.receipts.values()),
    };

    let mut matching_receipts: Vec<&ProjectedReceipt> = cand_iter
        .filter(|r| {
            if is_receipt_cancelled_status(&r.status) {
                return false;
            }
            if !target_fy_canon.is_empty() && r.fiscal_year_canonical != target_fy_canon {
                return false;
            }
            if !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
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

        if let Some((bs_y, bs_m)) = r.payment_bs_ym.or(r.billing_bs_ym).or_else(|| {
            let date_str = if !r.payment_date_str.is_empty() {
                &r.payment_date_str
            } else {
                &r.billing_date_str
            };
            ad_date_str_to_bs_ymd(date_str).map(|(y, m, _)| (y, m))
        }) {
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

    let mut vt_counts: BTreeMap<&str, usize> = BTreeMap::new();
    for v in cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(v) {
            continue;
        }
        let inner = v.inner_content.as_ref().unwrap_or(&Value::Null);
        let label = inner
            .get("VehicleType")
            .or_else(|| inner.get("vehicleType"))
            .or_else(|| inner.get("tqmsVehicleType"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Unknown");
        *vt_counts.entry(label).or_insert(0) += 1;
    }
    let mut vehicle_breakdown: Vec<(String, usize)> = vt_counts
        .into_iter()
        .map(|(k, c)| (k.to_string(), c))
        .collect();
    vehicle_breakdown.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let vehicle_breakdown_total_types = vehicle_breakdown.len();
    let full_breakdown = q.full_breakdown.unwrap_or(false);
    let vehicle_breakdown_json: Vec<Value> = if !full_breakdown && vehicle_breakdown.len() > 15 {
        let mut trimmed: Vec<Value> = vehicle_breakdown
            .iter()
            .take(15)
            .map(|(label, count)| json!({ "label": label, "count": count }))
            .collect();
        let other_count: usize = vehicle_breakdown.iter().skip(15).map(|(_, c)| *c).sum();
        if other_count > 0 {
            trimmed.push(json!({ "label": "अन्य", "count": other_count, "isOther": true }));
        }
        trimmed
    } else {
        vehicle_breakdown
            .into_iter()
            .map(|(label, count)| json!({ "label": label, "count": count }))
            .collect()
    };

    let recent_cmp = |a: &&ProjectedReceipt, b: &&ProjectedReceipt| {
        b.payment_date
            .cmp(&a.payment_date)
            .then_with(|| b.billing_date.cmp(&a.billing_date))
            .then_with(|| b.receipt_id.cmp(&a.receipt_id))
    };
    let recent_slice: &[&ProjectedReceipt] = if matching_receipts.len() > 10 {
        matching_receipts.select_nth_unstable_by(9, recent_cmp);
        matching_receipts[..10].sort_unstable_by(recent_cmp);
        &matching_receipts[..10]
    } else {
        matching_receipts.sort_unstable_by(recent_cmp);
        &matching_receipts[..]
    };
    let recent_billings: Vec<Value> = recent_slice
        .iter()
        .copied()
        .map(|r| {
            let current_plate = latest_plate_index
                .resolve_latest_vehicle_number(
                    None,
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                )
                .unwrap_or(r.vehicle_number.as_str());
            let (billing_cat, tqms_vt) = derived
                .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &r.vehicle_type);
            json!({
                "id": r.receipt_id.to_string(),
                "receiptNumber": r.receipt_number,
                "vehicleNumber": r.vehicle_number,
                "currentVehicleNumber": current_plate,
                "vehicleType": r.vehicle_type,
                "billingCategory": billing_cat,
                "tqmsVehicleType": tqms_vt,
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
        "vehicleBreakdownTotalTypes": vehicle_breakdown_total_types,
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
    #[serde(alias = "include_filter_options")]
    pub include_filter_options: Option<bool>,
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

fn resolve_vehicle_display_number(
    res: &DatabaseResource,
    vf: &VehicleProjectedFields,
    latest_plate_index: &VehicleHistoryLatestNumberIndex,
) -> String {
    let from_history = latest_plate_index.resolve_latest_vehicle_number(
        res.id,
        (!vf.vehicle_id.is_empty()).then_some(vf.vehicle_id.as_str()),
        (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
    );
    let from_resource_current = res
        .inner_content
        .as_ref()
        .and_then(extract_current_vehicle_number_field);
    pick_preferred_display_vehicle_number(
        from_history,
        from_resource_current.as_deref(),
        (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
    )
    .unwrap_or_else(|| vf.vehicle_number.clone())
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
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let users = ensure_user_directory_loaded(&s_data).await;

    let (tenant_ctx, caller, etag) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        let caller =
            resolve_caller_branch_context(claims_opt.as_ref(), &users, &cache.report_index);
        let qfp = query_fingerprint(&req);
        let ver_fp = cache.resources_version_fingerprint(&[
            ResourceName::BillResource,
            ResourceName::BranchResource,
            ResourceName::BillingRuleResource,
            ResourceName::SettingResource,
            ResourceName::VehicleHistoryResource,
        ]);
        let etag = make_etag(&[
            "bills/list/v4",
            &ver_fp,
            &cache.user_version().to_string(),
            &format!("{tenant_ctx:?}"),
            caller.assigned_branch_name.as_deref().unwrap_or(""),
            &qfp,
        ]);
        if if_none_match_matches(&req, &etag) {
            return json_response_with_etag(&req, &etag, &Value::Null);
        }
        (tenant_ctx, caller, etag)
    };

    let cache = s_data.cache.read().await;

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

    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let search_expansion = search_raw.map(|raw| {
        let history_refs: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
            history_refs.into_iter(),
            raw,
        )
    });

    let include_filter_options = q.include_filter_options.unwrap_or(true);
    let mut opt_fys: BTreeSet<String> = BTreeSet::new();
    let mut opt_branches: BTreeSet<String> = BTreeSet::new();
    let mut opt_users: BTreeSet<String> = BTreeSet::new();
    let mut opt_payment_methods: BTreeSet<String> = BTreeSet::new();

    let candidate_set = cache.report_index.candidate_ids_vec(
        tenant_ctx.sangh_branch(),
        (!include_filter_options).then_some(fy_canon.as_deref()).flatten(),
        None,
        None,
        None,
    );

    let mut matched: Vec<(&ProjectedReceipt, String)> = Vec::new();
    let candidates_iter: Box<dyn Iterator<Item = &Arc<ProjectedReceipt>>> = match &candidate_set {
        Some(ids) => Box::new(
            ids.iter()
                .filter_map(|id| cache.report_index.receipts.get(id)),
        ),
        None => Box::new(cache.report_index.receipts.values()),
    };

    for r in candidates_iter {
        if !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
            continue;
        }
        if !caller.matches_receipt(r, None) {
            continue;
        }
        if include_filter_options {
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
            let latest_plate = latest_plate_index
                .resolve_latest_vehicle_number(
                    None,
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                )
                .unwrap_or(r.vehicle_number.as_str());
            let mut hit = r.receipt_number.to_ascii_lowercase().contains(sl)
                || latest_plate.to_ascii_lowercase().contains(sl)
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
                    hit = normalize_vehicle_search(latest_plate).contains(sp)
                        || r.vehicle_number_norm.contains(sp)
                        || normalize_vehicle_search(&r.vehicle_number).contains(sp);
                }
            }
            if !hit {
                hit = search_expansion.as_ref().is_some_and(|exp| {
                    exp.matches_identifiers(
                        None,
                        (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                        (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                    )
                });
            }
            if !hit {
                continue;
            }
        }

        matched.push((r.as_ref(), r.vehicle_number.clone()));
    }

    let sort_desc = !q
        .sort_dir
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("asc"));
    let sort_by = q.sort_by.as_deref().unwrap_or("paymentDate").trim();
    matched.sort_by(|(a, a_vnum), (b, b_vnum)| {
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
            s if s.eq_ignore_ascii_case("vehicleNumber") => a_vnum
                .cmp(b_vnum)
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
        .map(|(r, display_vehicle_number)| {
            let raw_bill = cache.read_ref(ResourceName::BillResource, r.receipt_id);
            let printed_copy_count = printed_copy_count_for_bill(raw_bill);
            let user_name = if !r.created_by_name.is_empty() {
                r.created_by_name.clone()
            } else {
                r.created_by_username.clone()
            };
            let current_plate = latest_plate_index
                .resolve_latest_vehicle_number(
                    None,
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                )
                .unwrap_or(display_vehicle_number.as_str());
            let (billing_cat, tqms_vt) = derived
                .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &r.vehicle_type);
            json!({
                "id": r.receipt_id.to_string(),
                "receiptNumber": r.receipt_number,
                "billingType": r.billing_type,
                "vehicleId": r.vehicle_id,
                "vehicleNumber": display_vehicle_number,
                "currentVehicleNumber": current_plate,
                "vehicleType": r.vehicle_type,
                "billingCategory": billing_cat,
                "tqmsVehicleType": tqms_vt,
                "finalDigits": trailing_digits(&display_vehicle_number),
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

    let payload = if include_filter_options {
        json!({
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
        })
    } else {
        json!({
            "total": pagination.total,
            "page": pagination.page,
            "pageSize": pagination.page_size,
            "totalPages": pagination.total_pages,
            "rows": rows,
        })
    };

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
    #[serde(alias = "include_filter_options")]
    pub include_filter_options: Option<bool>,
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

pub(crate) fn collect_member_identity_sets<'a, I>(
    members: I,
) -> (HashSet<i32>, HashSet<String>, HashSet<String>)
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

pub(crate) struct CachedMemberBuckets {
    pub(crate) fiscal_year: String,
    pub(crate) fiscal_year_range: Option<narayani_date::FiscalYearDateRange>,
    pub(crate) date: narayani_date::Date,
    pub(crate) total_users: Vec<DatabaseResource>,
    pub(crate) total_active_users: Vec<DatabaseResource>,
    pub(crate) new_users: Vec<DatabaseResource>,
    pub(crate) scoped_displaced: Vec<DatabaseResource>,
    pub(crate) inactive_year: Vec<DatabaseResource>,
    pub(crate) blacklisted_count: usize,
    pub(crate) non_member_blacklisted: usize,
    pub(crate) m_ids: HashSet<i32>,
    pub(crate) m_vids: HashSet<String>,
    pub(crate) m_plates: HashSet<String>,
    active_ids: HashSet<i32>,
    active_vids: HashSet<String>,
    active_plates: HashSet<String>,
    displaced_ids: HashSet<i32>,
    displaced_vids: HashSet<String>,
    displaced_plates: HashSet<String>,
}

type MemberBucketsCacheKey = (u64, String, String, (i32, i32, i32), usize, String);
static MEMBER_BUCKETS_CACHE: OnceLock<
    RwLock<HashMap<MemberBucketsCacheKey, Arc<CachedMemberBuckets>>>,
> = OnceLock::new();

pub(crate) fn get_or_compute_member_buckets_cached(
    cache: &crate::cache::Cache,
    dash_query: &DashboardQuery,
    db_vehicles: &[DatabaseResource],
    today_date: narayani_date::Date,
    tenant_ctx: &TenantContext,
) -> Arc<CachedMemberBuckets> {
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::SettingResource,
        ResourceName::BillingRuleResource,
        ResourceName::BillResource,
        ResourceName::VehicleResource,
        ResourceName::MemberResource,
        ResourceName::VehicleHistoryResource,
        ResourceName::VehicleCategoryResource,
        ResourceName::BranchResource,
    ]);
    let key: MemberBucketsCacheKey = (
        cache.instance_id(),
        format!("{tenant_ctx:?}"),
        format!("{dash_query:?}"),
        (today_date.date.year, today_date.date.month, today_date.date.day),
        db_vehicles.len(),
        ver_fp,
    );
    let lock = MEMBER_BUCKETS_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = lock.read() {
        if let Some(hit) = guard.get(&key) {
            return Arc::clone(hit);
        }
    }

    let owned_buckets = narayani_analytics::dashboard::compute_member_buckets_with_tenant(
        dash_query,
        cache,
        db_vehicles,
        today_date,
        tenant_ctx,
    );
    let displaced_refs_in: Vec<&DatabaseResource> =
        owned_buckets.displaced_users.iter().collect();
    let scoped_displaced: Vec<DatabaseResource> =
        collect_scoped_displaced_members(cache, tenant_ctx, &displaced_refs_in)
            .into_iter()
            .cloned()
            .collect();
    let (active_ids, active_vids, active_plates) =
        collect_member_identity_sets(owned_buckets.total_active_users.iter());
    let (displaced_ids, displaced_vids, displaced_plates) =
        collect_member_identity_sets(scoped_displaced.iter());
    let (m_ids, m_vids, m_plates) = collect_member_identity_sets(owned_buckets.total_users.iter());
    let blacklisted_count = owned_buckets
        .total_users
        .iter()
        .filter(|v| v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted))
        .count();
    let non_member_blacklisted = cache
        .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|v| {
            is_non_null_tombstone(v)
                && v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted)
                && !vehicle_matches_member_key_set(v, &m_ids, &m_vids, &m_plates)
        })
        .count();

    let arc = Arc::new(CachedMemberBuckets {
        fiscal_year: owned_buckets.fiscal_year,
        fiscal_year_range: owned_buckets.fiscal_year_range,
        date: owned_buckets.date,
        total_users: owned_buckets.total_users,
        total_active_users: owned_buckets.total_active_users,
        new_users: owned_buckets.new_users,
        scoped_displaced,
        inactive_year: owned_buckets.inactive_year,
        blacklisted_count,
        non_member_blacklisted,
        m_ids,
        m_vids,
        m_plates,
        active_ids,
        active_vids,
        active_plates,
        displaced_ids,
        displaced_vids,
        displaced_plates,
    });
    if let Ok(mut guard) = lock.write() {
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&arc));
    }
    arc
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
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::SettingResource,
        ResourceName::BillingRuleResource,
        ResourceName::BillResource,
        ResourceName::VehicleResource,
        ResourceName::MemberResource,
        ResourceName::VehicleHistoryResource,
    ]);
    let etag = make_etag(&[
        "members/counts/v2",
        &ver_fp,
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let buckets = get_or_compute_member_buckets_cached(
        &cache,
        &q,
        &db_vehicles,
        current_date(),
        &tenant_ctx,
    );

    let payload = json!({
        "fiscalYear": buckets.fiscal_year,
        "counts": {
            "total": buckets.total_users.len(),
            "active": buckets.total_active_users.len(),
            "new": buckets.new_users.len(),
            "inactive": buckets.inactive_year.len(),
            "displaced": buckets.scoped_displaced.len(),
            "blacklisted": buckets.blacklisted_count,
            "nonMemberBlacklisted": buckets.non_member_blacklisted,
        }
    });
    json_response_with_etag(&req, &etag, &payload)
}

#[derive(Clone, Default)]
struct LatestReceiptInfo {
    receipt_number: String,
    billing_date: String,
    period_end: String,
    period_end_date: Option<NaiveDate>,
    billing_months: i32,
    customer_name: String,
    operator_name: String,
    phone: String,
    address: String,
    vehicle_type: String,
    branch_id: String,
    branch_code: String,
    branch_name: String,
    sangh_branch: String,
}

#[derive(Clone, Default)]
struct FirstBillInfo {
    sort_date: Option<NaiveDate>,
    bill_id: i32,
    billing_date_str: String,
    branch_id: String,
    branch_code: String,
    branch_name: String,
    sangh_branch: String,
    email: String,
    owner_name: String,
    operator_name: String,
    phone: String,
    address: String,
}

type LatestReceiptCacheKey = (u64, String, u64, u64, u64, u64, usize);
static LATEST_RECEIPT_CACHE: OnceLock<
    RwLock<HashMap<LatestReceiptCacheKey, Arc<(HashMap<String, LatestReceiptInfo>, HashMap<String, LatestReceiptInfo>)>>>,
> = OnceLock::new();

fn get_or_build_latest_receipts(
    cache: &crate::cache::Cache,
    tenant_ctx: &TenantContext,
) -> Arc<(HashMap<String, LatestReceiptInfo>, HashMap<String, LatestReceiptInfo>)> {
    let key: LatestReceiptCacheKey = (
        cache.instance_id(),
        format!("{tenant_ctx:?}"),
        cache.resource_version(ResourceName::BillResource),
        cache.resource_version(ResourceName::BranchResource),
        cache.resource_version(ResourceName::BillingRuleResource),
        cache.resource_version(ResourceName::VehicleCategoryResource),
        cache.report_index.receipts.len(),
    );
    let lock = LATEST_RECEIPT_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = lock.read() {
        if let Some(hit) = guard.get(&key) {
            return Arc::clone(hit);
        }
    }
    let built = Arc::new(build_latest_receipt_by_vehicle(
        &cache.report_index,
        tenant_ctx,
    ));
    if let Ok(mut guard) = lock.write() {
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&built));
    }
    built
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
        if !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
            continue;
        }
        let sort_d = r.period_end.or(r.billing_date).or(r.payment_date);
        let make_info = || LatestReceiptInfo {
            receipt_number: r.receipt_number.clone(),
            billing_date: r.billing_date_str.clone(),
            period_end: r.period_end_str.clone(),
            period_end_date: r.period_end,
            billing_months: r.billing_months,
            customer_name: r.customer_name.clone(),
            operator_name: r.operator_name.clone(),
            phone: r.customer_phone.clone(),
            address: r.address.clone(),
            vehicle_type: r.vehicle_type.clone(),
            branch_id: r.branch_id.clone(),
            branch_code: r.branch_code.clone(),
            branch_name: r.branch_name.clone(),
            sangh_branch: r.sangh_branch.clone(),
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberRowDto {
    pub id: i32,
    pub member_number: String,
    pub vehicle_id: String,
    pub vehicle_number: String,
    pub vehicle_type: String,
    #[serde(default)]
    pub billing_category: String,
    pub tqms_vehicle_type: String,
    pub owner_name: String,
    pub sanchalak_name: String,
    pub status: String,
    pub valid_until: String,
    pub phone: String,
    pub email: String,
    pub address: String,
    pub registration_date: String,
    pub is_displaced: bool,
    pub is_blacklisted: bool,
    #[serde(default)]
    pub current_tags: Vec<String>,
}

impl MemberRowDto {
    pub fn into_json(self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

pub(crate) fn collect_scoped_displaced_members<'a>(
    cache: &'a crate::cache::Cache,
    tenant_ctx: &TenantContext,
    bucket_displaced: &[&'a DatabaseResource],
) -> Vec<&'a DatabaseResource> {
    let mut combined: Vec<&'a DatabaseResource> = cache
        .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|v| {
            is_non_null_tombstone(v)
                && v.inner_content.as_ref().is_some_and(is_vehicle_displaced)
        })
        .collect();
    let (disp_veh_ids, disp_veh_vids, disp_veh_plates) =
        collect_member_identity_sets(combined.iter().copied());
    for legacy_disp in bucket_displaced.iter().copied() {
        if !vehicle_matches_member_key_set(
            legacy_disp,
            &disp_veh_ids,
            &disp_veh_vids,
            &disp_veh_plates,
        ) {
            combined.push(legacy_disp);
        }
    }
    combined
}

fn build_vehicle_category_lookup(
    cache: &crate::cache::Cache,
    tenant_ctx: &TenantContext,
) -> HashMap<String, String> {
    let mut cats: Vec<&DatabaseResource> = cache
        .read_all_scoped(ResourceName::VehicleCategoryResource, tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|c| is_non_null_tombstone(c))
        .collect();
    cats.sort_by_key(|c| c.id.unwrap_or(0));

    let mut map: HashMap<String, String> = HashMap::new();
    for cat in cats {
        let Some(inner) = cat.inner_content.as_ref() else {
            continue;
        };
        let category_name = s_field(
            inner,
            &["category_name", "categoryName", "category", "name"],
        );
        if category_name.is_empty() {
            continue;
        }
        let Some(arr) = inner
            .get("vehicle_types")
            .or_else(|| inner.get("vehicleTypes"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for vt_val in arr {
            let vt_name = match vt_val {
                Value::String(s) => s.trim().to_string(),
                Value::Object(_) => s_field(
                    vt_val,
                    &["name", "title", "vehicleType", "VehicleType"],
                ),
                _ => String::new(),
            };
            if vt_name.is_empty() {
                continue;
            }
            let key = normalize_key(&vt_name);
            if !key.is_empty() {
                map.insert(key, category_name.clone());
            }
        }
    }
    map
}

pub(crate) struct ValidBillCachePlateIndex {
    pub(crate) by_db_id: HashMap<i32, String>,
    pub(crate) by_vid: HashMap<String, String>,
    pub(crate) by_plate: HashMap<String, String>,
}

impl ValidBillCachePlateIndex {
    fn resolve(&self, db_id: Option<i32>, vid: Option<&str>, plate: Option<&str>) -> Option<&str> {
        db_id
            .and_then(|id| self.by_db_id.get(&id).map(String::as_str))
            .or_else(|| {
                vid.map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|v| self.by_vid.get(v).map(String::as_str))
            })
            .or_else(|| {
                plate.and_then(|p| {
                    normalize_vehicle_number(p)
                        .and_then(|n| self.by_plate.get(&n))
                        .or_else(|| canonical_normalized_key(p).and_then(|c| self.by_plate.get(&c)))
                        .map(String::as_str)
                })
            })
    }
}

fn parse_vehicle_cache_ts(res: &DatabaseResource) -> Option<chrono::DateTime<chrono::Utc>> {
    let raw = res
        .external_content
        .as_ref()
        .and_then(|e| e.get("createdTime"))
        .and_then(Value::as_str)
        .or_else(|| {
            res.inner_content.as_ref().and_then(|i| {
                i.get("updatedAt")
                    .or_else(|| i.get("createdAt"))
                    .and_then(Value::as_str)
            })
        })?;
    chrono::DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.with_timezone(&chrono::Utc))
}

pub(crate) fn build_valid_bill_cache_plate_index(
    cache: &crate::cache::Cache,
    tenant_ctx: &TenantContext,
    history_refs: &[&DatabaseResource],
) -> ValidBillCachePlateIndex {
    let mut valid_db_ids: HashSet<i32> = HashSet::new();
    let mut valid_vids: HashSet<String> = HashSet::new();
    let mut valid_plates: HashSet<String> = HashSet::new();

    if !cache.report_index.receipts.is_empty()
        || cache
            .read_all(ResourceName::BillResource)
            .is_ok_and(|b| b.is_empty())
    {
        for r in cache.report_index.receipts.values() {
            if is_receipt_cancelled_status(&r.status) {
                continue;
            }
            if !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
                continue;
            }
            if !r.vehicle_id.is_empty() {
                valid_vids.insert(r.vehicle_id.clone());
            }
            if !r.vehicle_number.is_empty() {
                if let Some(norm) = normalize_vehicle_number(&r.vehicle_number) {
                    valid_plates.insert(norm);
                }
                if let Some(canon) = canonical_normalized_key(&r.vehicle_number) {
                    valid_plates.insert(canon);
                }
            }
        }
    } else {
        for bill in cache
            .read_all_scoped(ResourceName::BillResource, tenant_ctx)
            .unwrap_or_default()
        {
            if !is_non_null_tombstone(bill) {
                continue;
            }
            let Some(inner) = bill.inner_content.as_ref() else {
                continue;
            };
            if narayani_core::is_bill_ignored(inner) {
                continue;
            }
            let (vid_opt, vnum_opt) = narayani_core::extract_bill_vehicle(inner);
            if let Some(vid) = vid_opt {
                valid_vids.insert(vid.to_string());
            }
            if let Some(vnum) = vnum_opt {
                if let Some(norm) = normalize_vehicle_number(vnum) {
                    valid_plates.insert(norm);
                }
                if let Some(canon) = canonical_normalized_key(vnum) {
                    valid_plates.insert(canon);
                }
            }
        }
    }

    for hist in history_refs {
        let Some(inner) = hist.inner_content.as_ref() else {
            continue;
        };
        let (h_db_ids, h_vids, h_nums) =
            narayani_vehicle_history::extract_all_identifiers_from_history(inner);
        let h_canons: Vec<String> = h_nums
            .iter()
            .filter_map(|n| canonical_normalized_key(n))
            .collect();
        let linked = h_vids.iter().any(|v| valid_vids.contains(v))
            || h_nums.iter().any(|n| valid_plates.contains(n))
            || h_canons.iter().any(|c| valid_plates.contains(c));
        if linked {
            valid_db_ids.extend(h_db_ids);
            valid_vids.extend(h_vids);
            valid_plates.extend(h_nums);
            valid_plates.extend(h_canons);
        }
    }

    let mut cached_vehicles: Vec<&DatabaseResource> = cache
        .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|v| is_non_null_tombstone(v))
        .collect();
    cached_vehicles.sort_unstable_by(|a, b| {
        parse_vehicle_cache_ts(b)
            .cmp(&parse_vehicle_cache_ts(a))
            .then_with(|| b.id.cmp(&a.id))
    });

    let mut by_db_id: HashMap<i32, String> = HashMap::new();
    let mut by_vid: HashMap<String, String> = HashMap::new();
    let mut by_plate: HashMap<String, String> = HashMap::new();

    for res in cached_vehicles {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        let vid_opt = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")));
        let raw_plate = s_field(
            inner,
            &[
                "VehicleNumber",
                "vehicleNumber",
                "NormalizedVehicleNumber",
                "normalizedVehicleNumber",
            ],
        );
        let current_plate = extract_current_vehicle_number_field(inner);
        let latest_cache_plate = current_plate
            .clone()
            .or_else(|| (!raw_plate.is_empty()).then_some(raw_plate.clone()));
        let Some(latest_plate) = latest_cache_plate else {
            continue;
        };

        let plate_in_valid = |p: &str| -> bool {
            normalize_vehicle_number(p).is_some_and(|n| valid_plates.contains(&n))
                || canonical_normalized_key(p).is_some_and(|c| valid_plates.contains(&c))
        };
        let has_valid_bill = res.id.is_some_and(|id| valid_db_ids.contains(&id))
            || vid_opt.as_deref().is_some_and(|v| valid_vids.contains(v))
            || (!raw_plate.is_empty() && plate_in_valid(&raw_plate))
            || plate_in_valid(&latest_plate);
        if !has_valid_bill {
            continue;
        }

        if let Some(id) = res.id {
            by_db_id.entry(id).or_insert_with(|| latest_plate.clone());
        }
        if let Some(vid) = vid_opt {
            by_vid.entry(vid).or_insert_with(|| latest_plate.clone());
        }
        for plate_variant in [raw_plate.as_str(), latest_plate.as_str()] {
            if plate_variant.is_empty() {
                continue;
            }
            if let Some(norm) = normalize_vehicle_number(plate_variant) {
                by_plate.entry(norm).or_insert_with(|| latest_plate.clone());
            }
            if let Some(canon) = canonical_normalized_key(plate_variant) {
                by_plate.entry(canon).or_insert_with(|| latest_plate.clone());
            }
        }
    }

    ValidBillCachePlateIndex {
        by_db_id,
        by_vid,
        by_plate,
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
            ResourceName::VehicleCategoryResource,
            ResourceName::BranchResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;
    ensure_all_billed_member_numbers_assigned(&s_data).await;

    let q = query.into_inner();
    let db_vehicles = get_cached_db_vehicles(&s_data).await;

    let (tenant_ctx, etag_candidate) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        let qfp = query_fingerprint(&req);
        let ver_fp = cache.resources_version_fingerprint(&[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::VehicleCategoryResource,
            ResourceName::BranchResource,
        ]);
        let assign_fp = cache.member_number_assignments.len().to_string();
        let etag = make_etag(&[
            "members/list/v8",
            &ver_fp,
            &assign_fp,
            &format!("{tenant_ctx:?}"),
            &qfp,
        ]);
        (tenant_ctx, etag)
    };
    if if_none_match_matches(&req, &etag_candidate) {
        return json_response_with_etag(&req, &etag_candidate, &Value::Null);
    }

    let dash_query = DashboardQuery {
        fiscal_year: q.fiscal_year.clone(),
        sangh_branch: q.sangh_branch.clone(),
        ..Default::default()
    };
    let tab = q.tab.as_deref().unwrap_or("all").trim();
    let tab_lower = tab.to_ascii_lowercase();

    let ctx = prepare_member_enrichment_context(
        &s_data,
        &dash_query,
        &db_vehicles,
        &tenant_ctx,
        q.search.as_deref(),
    )
    .await;

    let rows = match tab_lower.as_str() {
        "active" => materialize_member_rows(&s_data, &ctx, &ctx.total_active_users, true).await,
        "new" => materialize_member_rows(&s_data, &ctx, &ctx.new_users, true).await,
        "inactive" => materialize_member_rows(&s_data, &ctx, &ctx.inactive_year, true).await,
        "displaced" => materialize_member_rows(&s_data, &ctx, &ctx.scoped_displaced, true).await,
        "blacklisted" => {
            let sources: Vec<DatabaseResource> = ctx
                .total_users
                .iter()
                .filter(|v| v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted))
                .cloned()
                .collect();
            materialize_member_rows(&s_data, &ctx, &sources, true).await
        }
        "nonmemberblacklisted" | "non_member_blacklisted" => {
            let cache = s_data.cache.read().await;
            let owned_sources: Vec<DatabaseResource> = cache
                .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
                .unwrap_or_default()
                .into_iter()
                .filter(|v| {
                    is_non_null_tombstone(v)
                        && v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted)
                        && !vehicle_matches_member_key_set(v, &ctx.m_ids, &ctx.m_vids, &ctx.m_plates)
                })
                .cloned()
                .collect();
            drop(cache);
            materialize_member_rows(&s_data, &ctx, &owned_sources, true).await
        }
        _ => materialize_member_rows(&s_data, &ctx, &ctx.total_users, true).await,
    };

    let mut rows = rows;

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
            s if s.eq_ignore_ascii_case("vehicleType") => a
                .vehicle_type
                .to_ascii_lowercase()
                .cmp(&b.vehicle_type.to_ascii_lowercase()),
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
    let (page_dtos, pagination) = paginate(&rows, page, page_size, 100);
    let page_rows = rows_to_values(page_dtos);

    let etag = {
        let cache = s_data.cache.read().await;
        let qfp = query_fingerprint(&req);
        let ver_fp = cache.resources_version_fingerprint(&[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::VehicleCategoryResource,
            ResourceName::BranchResource,
        ]);
        let assign_fp = cache.member_number_assignments.len().to_string();
        make_etag(&[
            "members/list/v8",
            &ver_fp,
            &assign_fp,
            &format!("{tenant_ctx:?}"),
            &qfp,
        ])
    };

    let payload = json!({
        "fiscalYear": ctx.fiscal_year,
        "tab": tab,
        "total": pagination.total,
        "page": pagination.page,
        "pageSize": pagination.page_size,
        "totalPages": pagination.total_pages,
        "rows": page_rows,
    });

    json_response_with_etag(&req, &etag, &payload)
}

#[derive(Clone, Default)]
struct VehicleMetaFallback {
    owner_name: String,
    sanchalak_name: String,
    phone: String,
    email: String,
    address: String,
    registration_date: String,
    valid_until: String,
    member_number: String,
    vehicle_type: String,
    sangh_branch: String,
}

impl VehicleMetaFallback {
    fn merge_from(&mut self, other: &VehicleMetaFallback) {
        if self.owner_name.is_empty() && !other.owner_name.is_empty() {
            self.owner_name = other.owner_name.clone();
        }
        if self.sanchalak_name.is_empty() && !other.sanchalak_name.is_empty() {
            self.sanchalak_name = other.sanchalak_name.clone();
        }
        if self.phone.is_empty() && !other.phone.is_empty() {
            self.phone = other.phone.clone();
        }
        if self.email.is_empty() && !other.email.is_empty() {
            self.email = other.email.clone();
        }
        if self.address.is_empty() && !other.address.is_empty() {
            self.address = other.address.clone();
        }
        if self.registration_date.is_empty() && !other.registration_date.is_empty() {
            self.registration_date = other.registration_date.clone();
        }
        if self.valid_until.is_empty() && !other.valid_until.is_empty() {
            self.valid_until = other.valid_until.clone();
        }
        if self.member_number.is_empty() && !other.member_number.is_empty() {
            self.member_number = other.member_number.clone();
        }
        if self.vehicle_type.is_empty() && !other.vehicle_type.is_empty() {
            self.vehicle_type = other.vehicle_type.clone();
        }
        if self.sangh_branch.is_empty() && !other.sangh_branch.is_empty() {
            self.sangh_branch = other.sangh_branch.clone();
        }
    }
}

struct BranchCodeDirectory {
    default_code: Option<String>,
    by_branch_id: HashMap<String, String>,
    by_branch_code_lower: HashMap<String, String>,
    by_branch_name_lower: HashMap<String, String>,
}

struct TenantCodeRegistry {
    sangh_code_by_tenant: HashMap<String, String>,
    branches_by_tenant: HashMap<String, BranchCodeDirectory>,
}

fn derive_fallback_sangh_code(tenant_slug: &str) -> String {
    let alnum: String = tenant_slug
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect::<String>()
        .to_ascii_uppercase();
    if alnum.is_empty() {
        "DEFAULT".to_string()
    } else {
        alnum
    }
}

impl TenantCodeRegistry {
    fn build(cache: &crate::cache::Cache) -> Self {
        let mut settings_by_tenant: HashMap<String, Vec<&DatabaseResource>> = HashMap::new();
        for res in cache
            .read_all(ResourceName::SettingResource)
            .unwrap_or_default()
        {
            if !is_non_null_tombstone(res) {
                continue;
            }
            let raw_branch = extract_sangh_branch_from_resource(res).unwrap_or_default();
            let tokens = narayani_core::split_sangh_branches(&raw_branch);
            if tokens.is_empty() {
                settings_by_tenant.entry(String::new()).or_default().push(res);
            } else {
                for tok in tokens {
                    let slug = normalize_tenant_slug(&tok);
                    settings_by_tenant.entry(slug).or_default().push(res);
                }
            }
        }

        let mut sangh_code_by_tenant = HashMap::new();
        for (slug, list) in settings_by_tenant {
            if let Some(code) = resolve_sangh_code_from_resources(list) {
                sangh_code_by_tenant.insert(slug, code);
            }
        }

        let mut raw_branches_by_tenant: HashMap<String, Vec<&DatabaseResource>> = HashMap::new();
        for b in cache
            .read_all(ResourceName::BranchResource)
            .unwrap_or_default()
        {
            if !is_non_null_tombstone(b) {
                continue;
            }
            let raw_branch = extract_sangh_branch_from_resource(b).unwrap_or_default();
            let tokens = narayani_core::split_sangh_branches(&raw_branch);
            if tokens.is_empty() {
                raw_branches_by_tenant.entry(String::new()).or_default().push(b);
            } else {
                for tok in tokens {
                    let slug = normalize_tenant_slug(&tok);
                    raw_branches_by_tenant.entry(slug).or_default().push(b);
                }
            }
        }

        let mut branches_by_tenant = HashMap::new();
        for (slug, mut list) in raw_branches_by_tenant {
            list.sort_by_key(|b| {
                let inner = b.inner_content.as_ref().unwrap_or(&Value::Null);
                let st = s_field(inner, &["status", "Status"]);
                let is_inactive = !st.is_empty() && !st.eq_ignore_ascii_case("ACTIVE");
                (is_inactive, b.id.unwrap_or(i32::MAX))
            });
            let mut default_code: Option<String> = None;
            let mut by_branch_id: HashMap<String, String> = HashMap::new();
            let mut by_branch_code_lower: HashMap<String, String> = HashMap::new();
            let mut by_branch_name_lower: HashMap<String, String> = HashMap::new();

            for b in list {
                let Some(inner) = b.inner_content.as_ref() else {
                    continue;
                };
                let Some(code) = extract_branch_code(inner) else {
                    continue;
                };
                if default_code.is_none() {
                    default_code = Some(code.clone());
                }
                by_branch_code_lower
                    .entry(code.to_ascii_lowercase())
                    .or_insert_with(|| code.clone());
                if let Some(id_num) = b.id {
                    by_branch_id.entry(id_num.to_string()).or_insert_with(|| code.clone());
                }
                if let Some(inner_id) = extract_string_or_int(inner.get("id")) {
                    by_branch_id.entry(inner_id).or_insert_with(|| code.clone());
                }
                if let Some(bname) = narayani_core::extract_branch_name(inner) {
                    by_branch_name_lower
                        .entry(bname.to_ascii_lowercase())
                        .or_insert_with(|| code.clone());
                }
            }

            branches_by_tenant.insert(
                slug,
                BranchCodeDirectory {
                    default_code,
                    by_branch_id,
                    by_branch_code_lower,
                    by_branch_name_lower,
                },
            );
        }

        Self {
            sangh_code_by_tenant,
            branches_by_tenant,
        }
    }

    fn resolve_sangh_code(&self, tenant_slug: &str) -> Option<String> {
        let trimmed = tenant_slug.trim();
        if let Some(code) = self.sangh_code_by_tenant.get(trimmed) {
            return Some(code.clone());
        }
        if let Some(code) = self.sangh_code_by_tenant.get("") {
            return Some(code.clone());
        }
        if trimmed.is_empty() && self.sangh_code_by_tenant.len() == 1 {
            return self.sangh_code_by_tenant.values().next().cloned();
        }
        if !trimmed.is_empty() {
            return Some(derive_fallback_sangh_code(trimmed));
        }
        Some("DEFAULT".to_string())
    }

    fn resolve_branch_code(
        &self,
        tenant_slug: &str,
        branch_id: &str,
        branch_code: &str,
        branch_name: &str,
    ) -> Option<String> {
        let dir = self
            .branches_by_tenant
            .get(tenant_slug)
            .or_else(|| self.branches_by_tenant.get(""))
            .or_else(|| {
                if tenant_slug.trim().is_empty() && self.branches_by_tenant.len() == 1 {
                    self.branches_by_tenant.values().next()
                } else {
                    None
                }
            });
        if let Some(d) = dir {
            if !branch_id.trim().is_empty() {
                if let Some(code) = d.by_branch_id.get(branch_id.trim()) {
                    return Some(code.clone());
                }
            }
            if !branch_code.trim().is_empty() {
                if let Some(code) = d
                    .by_branch_code_lower
                    .get(&branch_code.trim().to_ascii_lowercase())
                {
                    return Some(code.clone());
                }
            }
            if !branch_name.trim().is_empty() {
                if let Some(code) = d
                    .by_branch_name_lower
                    .get(&branch_name.trim().to_ascii_lowercase())
                {
                    return Some(code.clone());
                }
            }
            if !branch_code.trim().is_empty() {
                return Some(branch_code.trim().to_string());
            }
            if let Some(ref def) = d.default_code {
                return Some(def.clone());
            }
        }
        if !branch_code.trim().is_empty() {
            return Some(branch_code.trim().to_string());
        }
        None
    }
}

struct HistoryAliasLookup {
    chain_uid_by_db_id: HashMap<i32, String>,
    chain_uid_by_vid: HashMap<String, String>,
    chain_uid_by_plate: HashMap<String, String>,
    all_db_ids_by_uid: HashMap<String, Vec<i32>>,
    all_vids_by_uid: HashMap<String, Vec<String>>,
    all_plates_by_uid: HashMap<String, Vec<String>>,
}

impl HistoryAliasLookup {
    fn build(histories: &[&DatabaseResource]) -> Self {
        let mut chain_uid_by_db_id = HashMap::new();
        let mut chain_uid_by_vid = HashMap::new();
        let mut chain_uid_by_plate = HashMap::new();
        let mut all_db_ids_by_uid: HashMap<String, Vec<i32>> = HashMap::new();
        let mut all_vids_by_uid: HashMap<String, Vec<String>> = HashMap::new();
        let mut all_plates_by_uid: HashMap<String, Vec<String>> = HashMap::new();

        for hist in histories {
            let Some(inner) = hist.inner_content.as_ref() else {
                continue;
            };
            let Some(uid) = inner
                .get("vehicleUid")
                .or_else(|| inner.get("vehicle_uid"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .or_else(|| hist.id.map(|i| format!("hid:{i}")))
            else {
                continue;
            };
            let (h_db_ids, h_vids, h_nums) =
                narayani_vehicle_history::extract_all_identifiers_from_history(inner);
            for id in h_db_ids {
                chain_uid_by_db_id.entry(id).or_insert_with(|| uid.clone());
                let entry = all_db_ids_by_uid.entry(uid.clone()).or_default();
                if !entry.contains(&id) {
                    entry.push(id);
                }
            }
            for vid in &h_vids {
                chain_uid_by_vid
                    .entry(vid.clone())
                    .or_insert_with(|| uid.clone());
                let entry = all_vids_by_uid.entry(uid.clone()).or_default();
                if !entry.contains(vid) {
                    entry.push(vid.clone());
                }
            }
            for num in &h_nums {
                if let Some(norm) = normalize_vehicle_number(num) {
                    chain_uid_by_plate
                        .entry(norm.clone())
                        .or_insert_with(|| uid.clone());
                    let entry = all_plates_by_uid.entry(uid.clone()).or_default();
                    if !entry.contains(&norm) {
                        entry.push(norm);
                    }
                }
                if let Some(canon) = canonical_normalized_key(num) {
                    chain_uid_by_plate
                        .entry(canon.clone())
                        .or_insert_with(|| uid.clone());
                    let entry = all_plates_by_uid.entry(uid.clone()).or_default();
                    if !entry.contains(&canon) {
                        entry.push(canon);
                    }
                }
            }
        }

        Self {
            chain_uid_by_db_id,
            chain_uid_by_vid,
            chain_uid_by_plate,
            all_db_ids_by_uid,
            all_vids_by_uid,
            all_plates_by_uid,
        }
    }

    fn resolve_chain_uid(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> Option<&str> {
        if let Some(id) = db_id {
            if let Some(u) = self.chain_uid_by_db_id.get(&id) {
                return Some(u.as_str());
            }
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(u) = self.chain_uid_by_vid.get(v) {
                return Some(u.as_str());
            }
        }
        for p in plates {
            if let Some(norm) = normalize_vehicle_number(p) {
                if let Some(u) = self.chain_uid_by_plate.get(&norm) {
                    return Some(u.as_str());
                }
            }
            if let Some(canon) = canonical_normalized_key(p) {
                if let Some(u) = self.chain_uid_by_plate.get(&canon) {
                    return Some(u.as_str());
                }
            }
        }
        None
    }

    fn candidate_keys(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> Vec<String> {
        let mut keys = Vec::new();
        let chain_uid = self.resolve_chain_uid(db_id, vid, plates);
        if let Some(uid) = chain_uid {
            keys.push(format!("vhist:{uid}"));
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            let k = format!("vid:{v}");
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        for p in plates {
            if let Some(canon) = canonical_normalized_key(p) {
                let k = format!("plate:{canon}");
                if !keys.contains(&k) {
                    keys.push(k);
                }
            } else if let Some(norm) = normalize_vehicle_number(p) {
                let k = format!("plate:{norm}");
                if !keys.contains(&k) {
                    keys.push(k);
                }
            }
        }
        if let Some(id) = db_id.filter(|i| *i > 0) {
            let k = format!("db:{id}");
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        if let Some(uid) = chain_uid {
            if let Some(vids) = self.all_vids_by_uid.get(uid) {
                for v in vids {
                    let k = format!("vid:{v}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
            }
            if let Some(pls) = self.all_plates_by_uid.get(uid) {
                for p in pls {
                    let k = format!("plate:{p}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
            }
            if let Some(db_ids) = self.all_db_ids_by_uid.get(uid) {
                for id in db_ids.iter().copied().filter(|i| *i > 0) {
                    let k = format!("db:{id}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
            }
        }
        keys
    }

    fn all_vids_and_plates_for(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> (Vec<String>, Vec<String>) {
        let mut vids = Vec::new();
        let mut plate_keys = Vec::new();
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            vids.push(v.to_string());
        }
        for p in plates {
            if !p.trim().is_empty() && !plate_keys.iter().any(|x| x == p.trim()) {
                plate_keys.push(p.trim().to_string());
            }
            if let Some(norm) = normalize_vehicle_number(p) {
                if !plate_keys.contains(&norm) {
                    plate_keys.push(norm);
                }
            }
            if let Some(canon) = canonical_normalized_key(p) {
                if !plate_keys.contains(&canon) {
                    plate_keys.push(canon);
                }
            }
        }
        if let Some(uid) = self.resolve_chain_uid(db_id, vid, plates) {
            if let Some(hvids) = self.all_vids_by_uid.get(uid) {
                for v in hvids {
                    if !vids.contains(v) {
                        vids.push(v.clone());
                    }
                }
            }
            if let Some(hpls) = self.all_plates_by_uid.get(uid) {
                for p in hpls {
                    if !plate_keys.contains(p) {
                        plate_keys.push(p.clone());
                    }
                }
            }
        }
        (vids, plate_keys)
    }

    fn primary_canonical_key(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> String {
        if let Some(uid) = self.resolve_chain_uid(db_id, vid, plates) {
            return format!("vhist:{uid}");
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            return format!("vid:{v}");
        }
        for p in plates {
            if let Some(canon) = canonical_normalized_key(p) {
                return format!("plate:{canon}");
            }
            if let Some(norm) = normalize_vehicle_number(p) {
                return format!("plate:{norm}");
            }
        }
        db_id
            .map(|id| format!("db:{id}"))
            .unwrap_or_else(|| "unknown".to_string())
    }
}

fn parse_structured_member_number(raw: &str) -> Option<(String, String, i32)> {
    let parts: Vec<&str> = raw.trim().rsplitn(3, '-').collect();
    if parts.len() != 3 {
        return None;
    }
    let seq = parts[0].trim().parse::<i32>().ok()?;
    if seq <= 0 {
        return None;
    }
    let branch_code = parts[1].trim();
    let sangh_code = parts[2].trim();
    if sangh_code.is_empty() || branch_code.is_empty() {
        return None;
    }
    Some((sangh_code.to_string(), branch_code.to_string(), seq))
}

fn resolve_bill_branch_fields(inner: &Value) -> (String, String, String) {
    let mut b_id = s_field(inner, &["branchId", "branch_id"]);
    let mut b_code = s_field(inner, &["branchCode", "BranchCode"]);
    let mut b_name = s_field(inner, &["branchName", "branch"]);
    if let Some(b_obj) = inner.get("branch").and_then(Value::as_object) {
        if b_id.is_empty() {
            b_id = s_map_field(b_obj, &["id", "branchId"]);
        }
        if b_code.is_empty() {
            b_code = s_map_field(b_obj, &["code", "branchCode", "BranchCode", "codeNumber"]);
        }
        if b_name.is_empty() {
            b_name = s_map_field(b_obj, &["name", "branchName"]);
        }
    }
    (b_id, b_code, b_name)
}

fn parse_bill_sort_date(inner: &Value, ext: Option<&Value>) -> Option<NaiveDate> {
    for key in ["billingDate", "paymentDate", "paidAt", "createdAt"] {
        if let Some(raw) = inner.get(key).and_then(Value::as_str) {
            if let Some(d) = parse_naive_date_converting_bs_to_ad(raw) {
                return Some(d);
            }
        }
    }
    if let Some(ct) = ext.and_then(|e| e.get("createdTime")).and_then(Value::as_str) {
        if let Some(d) = parse_naive_date_converting_bs_to_ad(ct) {
            return Some(d);
        }
    }
    None
}

pub(crate) async fn ensure_member_number_for_bill(
    s_data: &ServerData,
    bill: &DatabaseResource,
) -> Option<String> {
    let inner = bill.inner_content.as_ref()?;
    if is_bill_ignored(inner) {
        return None;
    }
    let (v_id_opt, v_num_opt) = narayani_core::extract_bill_vehicle(inner);
    if v_id_opt.is_none() && v_num_opt.is_none() {
        return None;
    }

    let (b_id, b_code, b_name) = resolve_bill_branch_fields(inner);
    enum BillAssignAction {
        ReturnExisting {
            assigned: String,
            rekey: Option<(String, String, String, Vec<String>)>,
        },
        AssignNew {
            tenant_slug: String,
            candidate_keys: Vec<String>,
            primary_key: String,
            sangh_code: String,
            branch_code: String,
        },
    }

    let action = {
        let cache = s_data.cache.read().await;
        let hist_lookup = get_or_build_history_alias_lookup(&cache);
        let code_reg = TenantCodeRegistry::build(&cache);

        let raw_branch = extract_sangh_branch_from_resource(bill).unwrap_or_default();
        let tenant_slug = primary_sangh_branch(&raw_branch)
            .map(|b| normalize_tenant_slug(&b))
            .unwrap_or_else(|| normalize_tenant_slug(&raw_branch));
        let sangh_code = code_reg.resolve_sangh_code(&tenant_slug)?;
        let branch_code = code_reg.resolve_branch_code(&tenant_slug, &b_id, &b_code, &b_name)?;

        let plates: Vec<&str> = v_num_opt.as_deref().into_iter().collect();
        let candidate_keys = hist_lookup.candidate_keys(None, v_id_opt.as_deref(), &plates);
        let primary_key = hist_lookup.primary_canonical_key(None, v_id_opt.as_deref(), &plates);
        if let Some((found_key, found)) =
            cache.resolve_member_number_for_candidates(&tenant_slug, &candidate_keys)
        {
            let rekey = (primary_key.starts_with("vhist:") && found_key != primary_key).then(|| {
                (
                    tenant_slug.clone(),
                    found_key,
                    primary_key.clone(),
                    candidate_keys.clone(),
                )
            });
            BillAssignAction::ReturnExisting {
                assigned: found,
                rekey,
            }
        } else {
            BillAssignAction::AssignNew {
                tenant_slug,
                candidate_keys,
                primary_key,
                sangh_code,
                branch_code,
            }
        }
    };

    match action {
        BillAssignAction::ReturnExisting { assigned, rekey } => {
            if let Some((t_slug, old_key, new_key, c_keys)) = rekey {
                let _ = s_data
                    .db
                    .rekey_member_number_assignment(&t_slug, &c_keys, &new_key)
                    .await;
                s_data
                    .cache
                    .write()
                    .await
                    .rekey_member_number_assignment(&t_slug, &old_key, &new_key);
            }
            Some(assigned)
        }
        BillAssignAction::AssignNew {
            tenant_slug,
            candidate_keys,
            primary_key,
            sangh_code,
            branch_code,
        } => match s_data
            .db
            .get_or_assign_member_number_for_candidates(
                &tenant_slug,
                &candidate_keys,
                &primary_key,
                &sangh_code,
                &branch_code,
            )
            .await
        {
            Ok(assigned) => {
                let seq = parse_structured_member_number(&assigned)
                    .map(|(_, _, s)| s)
                    .unwrap_or(0);
                s_data.cache.write().await.record_member_number_assignment(
                    &tenant_slug,
                    &primary_key,
                    &sangh_code,
                    &branch_code,
                    seq,
                    assigned.clone(),
                );
                Some(assigned)
            }
            Err(_) => {
                let assigned = s_data
                    .cache
                    .write()
                    .await
                    .assign_member_number_in_memory_for_candidates(
                        &tenant_slug,
                        &candidate_keys,
                        &primary_key,
                        &sangh_code,
                        &branch_code,
                    );
                Some(assigned)
            }
        },
    }
}

pub(crate) async fn link_member_number_on_history_change(
    s_data: &ServerData,
    tenant_slug_opt: Option<&str>,
    db_id: Option<i32>,
    vids: &[String],
    plates: &[String],
    vehicle_uid: &str,
) {
    let uid = vehicle_uid.trim();
    if uid.is_empty() {
        return;
    }
    let new_key = format!("vhist:{uid}");
    let mut candidate_keys: Vec<String> = vec![new_key.clone()];
    for v in vids {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            let k = format!("vid:{trimmed}");
            if !candidate_keys.contains(&k) {
                candidate_keys.push(k);
            }
        }
    }
    for p in plates {
        if let Some(canon) = canonical_normalized_key(p) {
            let k = format!("plate:{canon}");
            if !candidate_keys.contains(&k) {
                candidate_keys.push(k);
            }
        }
        if let Some(norm) = normalize_vehicle_number(p) {
            let k = format!("plate:{norm}");
            if !candidate_keys.contains(&k) {
                candidate_keys.push(k);
            }
        }
    }
    if let Some(id) = db_id.filter(|i| *i > 0) {
        let k = format!("db:{id}");
        if !candidate_keys.contains(&k) {
            candidate_keys.push(k);
        }
    }

    let matches: Vec<(String, String)> = {
        let cache = s_data.cache.read().await;
        let explicit_slug = tenant_slug_opt
            .and_then(primary_sangh_branch)
            .map(|b| normalize_tenant_slug(&b))
            .filter(|s| !s.is_empty());

        let mut tenants_to_check: Vec<String> = Vec::new();
        if let Some(ts) = explicit_slug {
            tenants_to_check.push(ts);
        } else {
            for (t_slug, v_key) in cache.member_number_assignments.keys() {
                if candidate_keys.iter().any(|ck| ck == v_key)
                    && !tenants_to_check.contains(t_slug)
                {
                    tenants_to_check.push(t_slug.clone());
                }
            }
        }

        let mut found = Vec::new();
        for t_slug in tenants_to_check {
            if let Some((old_key, _)) =
                cache.resolve_member_number_for_candidates(&t_slug, &candidate_keys)
            {
                if old_key != new_key {
                    found.push((t_slug, old_key));
                }
            }
        }
        found
    };

    for (t_slug, old_key) in matches {
        let _ = s_data
            .db
            .rekey_member_number_assignment(&t_slug, &candidate_keys, &new_key)
            .await;
        s_data
            .cache
            .write()
            .await
            .rekey_member_number_assignment(&t_slug, &old_key, &new_key);
    }
}

pub(crate) async fn ensure_all_billed_member_numbers_assigned(s_data: &ServerData) {
    struct GlobalBackfillPlan {
        fp: String,
        pending_existing: Vec<PendingExistingRegister>,
        pending_rekeys: Vec<(String, Vec<String>, String, String)>,
        pending_assign: Vec<PendingMemberNumberAssign>,
    }

    let plan = {
        let cache = s_data.cache.read().await;
        let base_fp = cache.resources_version_fingerprint(&[
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::SettingResource,
            ResourceName::BranchResource,
            ResourceName::MemberResource,
        ]);
        let b_len = cache
            .cache
            .get(&ResourceName::BillResource)
            .map_or(0, |m| m.len());
        let h_len = cache
            .cache
            .get(&ResourceName::VehicleHistoryResource)
            .map_or(0, |m| m.len());
        let fp = format!("{base_fp}|b={b_len}|h={h_len}");
        if !cache.member_number_backfill_fp.is_empty() && cache.member_number_backfill_fp == fp {
            return;
        }

        let hist_lookup = get_or_build_history_alias_lookup(&cache);
        let code_reg = TenantCodeRegistry::build(&cache);

        let mut pending_existing: Vec<PendingExistingRegister> = Vec::new();

        // Register any existing valid structured memberNumber from MemberResource / VehicleResource.
        for rname in [ResourceName::MemberResource, ResourceName::VehicleResource] {
            for res in cache.read_all(rname).unwrap_or_default() {
                if !is_non_null_tombstone(res) {
                    continue;
                }
                let Some(inner) = res.inner_content.as_ref() else {
                    continue;
                };
                let mem_no = s_field(
                    inner,
                    &["memberNumber", "membershipNumber", "MemberNumber", "memberNo"],
                );
                if mem_no.is_empty() {
                    continue;
                }
                let raw_branch = extract_sangh_branch_from_resource(res).unwrap_or_default();
                let t_slug = primary_sangh_branch(&raw_branch)
                    .map(|b| normalize_tenant_slug(&b))
                    .unwrap_or_else(|| normalize_tenant_slug(&raw_branch));
                let Some(sangh_code) = code_reg.resolve_sangh_code(&t_slug) else {
                    continue;
                };
                let Some((ps, pb, pseq)) = parse_structured_member_number(&mem_no) else {
                    continue;
                };
                if !ps.eq_ignore_ascii_case(&sangh_code) {
                    continue;
                }
                let vid_opt = extract_string_or_int(inner.get("VehicleId"))
                    .or_else(|| extract_string_or_int(inner.get("vehicleId")));
                let vnum_str = s_field(
                    inner,
                    &[
                        "VehicleNumber",
                        "vehicleNumber",
                        "NormalizedVehicleNumber",
                        "normalizedVehicleNumber",
                    ],
                );
                let plates: Vec<&str> = (!vnum_str.is_empty()).then_some(vnum_str.as_str()).into_iter().collect();
                let db_id_opt = (rname == ResourceName::VehicleResource)
                    .then_some(res.id)
                    .flatten();
                let ckeys = hist_lookup.candidate_keys(db_id_opt, vid_opt.as_deref(), &plates);
                if cache
                    .resolve_member_number_for_candidates(&t_slug, &ckeys)
                    .is_some()
                {
                    continue;
                }
                let pkey = hist_lookup.primary_canonical_key(db_id_opt, vid_opt.as_deref(), &plates);
                pending_existing.push(PendingExistingRegister {
                    tenant_slug: t_slug,
                    vehicle_key: pkey,
                    sangh_code: ps,
                    branch_code: pb,
                    seq: pseq,
                    member_number: mem_no,
                });
            }
        }

        // Collect earliest valid bill across ALL fiscal years per vehicle identity group per tenant.
        struct GlobalBillGroup {
            tenant_slug: String,
            primary_key: String,
            candidate_keys: Vec<String>,
            earliest_date: Option<NaiveDate>,
            earliest_bill_id: i32,
            branch_id: String,
            branch_code: String,
            branch_name: String,
            vehicle_id: String,
            vehicle_number: String,
        }

        let mut groups: Vec<GlobalBillGroup> = Vec::new();
        let mut key_to_group: HashMap<(String, String), usize> = HashMap::new();

        for bill in cache.read_all(ResourceName::BillResource).unwrap_or_default() {
            if !is_non_null_tombstone(bill) {
                continue;
            }
            let Some(inner) = bill.inner_content.as_ref() else {
                continue;
            };
            if is_bill_ignored(inner) {
                continue;
            }
            let (vid_opt, vnum_opt) = narayani_core::extract_bill_vehicle(inner);
            if vid_opt.is_none() && vnum_opt.is_none() {
                continue;
            }
            let raw_branch = extract_sangh_branch_from_resource(bill).unwrap_or_default();
            let tenant_slug = primary_sangh_branch(&raw_branch)
                .map(|b| normalize_tenant_slug(&b))
                .unwrap_or_else(|| normalize_tenant_slug(&raw_branch));
            let plates: Vec<&str> = vnum_opt.as_deref().into_iter().collect();
            let ckeys = hist_lookup.candidate_keys(None, vid_opt.as_deref(), &plates);
            let pkey = hist_lookup.primary_canonical_key(None, vid_opt.as_deref(), &plates);
            let sort_date = parse_bill_sort_date(inner, bill.external_content.as_ref());
            let bill_id = bill.id.unwrap_or(i32::MAX);
            let (b_id, b_code, b_name) = resolve_bill_branch_fields(inner);

            let matched_idx = ckeys
                .iter()
                .find_map(|k| key_to_group.get(&(tenant_slug.clone(), k.clone())).copied());
            if let Some(idx_g) = matched_idx {
                let grp = &mut groups[idx_g];
                let is_earlier = (sort_date.unwrap_or(NaiveDate::MAX), bill_id)
                    < (grp.earliest_date.unwrap_or(NaiveDate::MAX), grp.earliest_bill_id);
                if is_earlier {
                    grp.earliest_date = sort_date;
                    grp.earliest_bill_id = bill_id;
                    grp.branch_id = b_id;
                    grp.branch_code = b_code;
                    grp.branch_name = b_name;
                    grp.vehicle_id = vid_opt.unwrap_or_default();
                    grp.vehicle_number = vnum_opt.unwrap_or_default().to_string();
                }
                if !grp.primary_key.starts_with("vhist:") && pkey.starts_with("vhist:") {
                    grp.primary_key = pkey.clone();
                }
                for k in ckeys {
                    if !grp.candidate_keys.contains(&k) {
                        grp.candidate_keys.push(k.clone());
                    }
                    key_to_group.insert((tenant_slug.clone(), k), idx_g);
                }
            } else {
                let idx_g = groups.len();
                for k in &ckeys {
                    key_to_group.insert((tenant_slug.clone(), k.clone()), idx_g);
                }
                groups.push(GlobalBillGroup {
                    tenant_slug,
                    primary_key: pkey,
                    candidate_keys: ckeys,
                    earliest_date: sort_date,
                    earliest_bill_id: bill_id,
                    branch_id: b_id,
                    branch_code: b_code,
                    branch_name: b_name,
                    vehicle_id: vid_opt.unwrap_or_default(),
                    vehicle_number: vnum_opt.unwrap_or_default().to_string(),
                });
            }
        }

        let existing_keys_set: HashSet<(String, String)> = pending_existing
            .iter()
            .map(|r| (r.tenant_slug.clone(), r.vehicle_key.clone()))
            .collect();

        let mut pending_rekeys: Vec<(String, Vec<String>, String, String)> = Vec::new();
        let mut pending_assign: Vec<PendingMemberNumberAssign> = Vec::new();

        for grp in groups {
            if let Some((old_key, _)) =
                cache.resolve_member_number_for_candidates(&grp.tenant_slug, &grp.candidate_keys)
            {
                if grp.primary_key.starts_with("vhist:") && old_key != grp.primary_key {
                    pending_rekeys.push((
                        grp.tenant_slug,
                        grp.candidate_keys,
                        old_key,
                        grp.primary_key,
                    ));
                }
                continue;
            }
            if grp
                .candidate_keys
                .iter()
                .any(|k| existing_keys_set.contains(&(grp.tenant_slug.clone(), k.clone())))
            {
                continue;
            }
            let Some(sangh_code) = code_reg.resolve_sangh_code(&grp.tenant_slug) else {
                continue;
            };
            let Some(branch_code) = code_reg.resolve_branch_code(
                &grp.tenant_slug,
                &grp.branch_id,
                &grp.branch_code,
                &grp.branch_name,
            ) else {
                continue;
            };
            pending_assign.push(PendingMemberNumberAssign {
                row_idx: 0,
                tenant_slug: grp.tenant_slug,
                vehicle_key: grp.primary_key,
                candidate_keys: grp.candidate_keys,
                sangh_code,
                branch_code,
                first_bill_date: grp.earliest_date,
                first_bill_id: grp.earliest_bill_id,
                res_id: 0,
                vehicle_id: grp.vehicle_id,
                vehicle_number: grp.vehicle_number,
            });
        }

        GlobalBackfillPlan {
            fp,
            pending_existing,
            pending_rekeys,
            pending_assign,
        }
    };

    for reg in plan.pending_existing {
        let _ = s_data
            .db
            .register_existing_member_number(
                &reg.tenant_slug,
                &reg.vehicle_key,
                &reg.sangh_code,
                &reg.branch_code,
                reg.seq,
                &reg.member_number,
            )
            .await;
        s_data.cache.write().await.record_member_number_assignment(
            &reg.tenant_slug,
            &reg.vehicle_key,
            &reg.sangh_code,
            &reg.branch_code,
            reg.seq,
            reg.member_number,
        );
    }

    for (t_slug, c_keys, old_key, new_key) in plan.pending_rekeys {
        let _ = s_data
            .db
            .rekey_member_number_assignment(&t_slug, &c_keys, &new_key)
            .await;
        s_data
            .cache
            .write()
            .await
            .rekey_member_number_assignment(&t_slug, &old_key, &new_key);
    }

    let mut pending_assign = plan.pending_assign;
    pending_assign.sort_by(|a, b| {
        a.tenant_slug
            .cmp(&b.tenant_slug)
            .then_with(|| a.sangh_code.cmp(&b.sangh_code))
            .then_with(|| a.branch_code.cmp(&b.branch_code))
            .then_with(|| {
                a.first_bill_date
                    .unwrap_or(NaiveDate::MAX)
                    .cmp(&b.first_bill_date.unwrap_or(NaiveDate::MAX))
            })
            .then_with(|| a.first_bill_id.cmp(&b.first_bill_id))
            .then_with(|| a.vehicle_key.cmp(&b.vehicle_key))
    });

    for item in pending_assign {
        match s_data
            .db
            .get_or_assign_member_number_for_candidates(
                &item.tenant_slug,
                &item.candidate_keys,
                &item.vehicle_key,
                &item.sangh_code,
                &item.branch_code,
            )
            .await
        {
            Ok(num) => {
                let seq = parse_structured_member_number(&num)
                    .map(|(_, _, s)| s)
                    .unwrap_or(0);
                s_data.cache.write().await.record_member_number_assignment(
                    &item.tenant_slug,
                    &item.vehicle_key,
                    &item.sangh_code,
                    &item.branch_code,
                    seq,
                    num,
                );
            }
            Err(_) => {
                let _ = s_data
                    .cache
                    .write()
                    .await
                    .assign_member_number_in_memory_for_candidates(
                        &item.tenant_slug,
                        &item.candidate_keys,
                        &item.vehicle_key,
                        &item.sangh_code,
                        &item.branch_code,
                    );
            }
        }
    }

    s_data.cache.write().await.member_number_backfill_fp = plan.fp;
}

type HistoryAliasCacheKey = (u64, u64, usize);
static HISTORY_ALIAS_CACHE: OnceLock<RwLock<HashMap<HistoryAliasCacheKey, Arc<HistoryAliasLookup>>>> =
    OnceLock::new();

fn get_or_build_history_alias_lookup(cache: &crate::cache::Cache) -> Arc<HistoryAliasLookup> {
    let hist_len = cache
        .cache
        .get(&ResourceName::VehicleHistoryResource)
        .map_or(0, |m| m.len());
    let key: HistoryAliasCacheKey = (
        cache.instance_id(),
        cache.resource_version(ResourceName::VehicleHistoryResource),
        hist_len,
    );
    let lock = HISTORY_ALIAS_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = lock.read() {
        if let Some(hit) = guard.get(&key) {
            return Arc::clone(hit);
        }
    }
    let history_refs: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default();
    let built = Arc::new(HistoryAliasLookup::build(&history_refs));
    if let Ok(mut guard) = lock.write() {
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&built));
    }
    built
}

pub(crate) struct MemberEnrichmentContext {
    pub(crate) buckets: Arc<CachedMemberBuckets>,
    tenant_ctx: TenantContext,
    search_raw: Option<String>,
    indexes: PreparedStaticIndexes,
}

impl Deref for MemberEnrichmentContext {
    type Target = CachedMemberBuckets;
    fn deref(&self) -> &Self::Target {
        &self.buckets
    }
}

struct PreparedStaticData {
    vehicle_fallback_vid: HashMap<String, VehicleMetaFallback>,
    vehicle_fallback_plate: HashMap<String, VehicleMetaFallback>,
    member_meta_vid: HashMap<String, VehicleMetaFallback>,
    member_meta_plate: HashMap<String, VehicleMetaFallback>,
    first_bill_vid: HashMap<String, FirstBillInfo>,
    first_bill_plate: HashMap<String, FirstBillInfo>,
    latest_by_vid: HashMap<String, LatestReceiptInfo>,
    latest_by_plate: HashMap<String, LatestReceiptInfo>,
    derived: Arc<narayani_storage::DerivedReadIndexes>,
    valid_bill_cache_plates: ValidBillCachePlateIndex,
    code_registry: TenantCodeRegistry,
    history_alias: Arc<HistoryAliasLookup>,
}

struct PreparedStaticIndexes {
    data: Arc<PreparedStaticData>,
    existing_assignments: std::sync::Mutex<HashMap<(String, String), String>>,
}

impl Deref for PreparedStaticIndexes {
    type Target = PreparedStaticData;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

type PreparedStaticCacheKey = (u64, String, String, usize, usize, usize, usize);
static PREPARED_STATIC_CACHE: OnceLock<
    RwLock<HashMap<PreparedStaticCacheKey, Arc<PreparedStaticData>>>,
> = OnceLock::new();

struct PendingMemberNumberAssign {
    row_idx: usize,
    tenant_slug: String,
    vehicle_key: String,
    candidate_keys: Vec<String>,
    sangh_code: String,
    branch_code: String,
    first_bill_date: Option<NaiveDate>,
    first_bill_id: i32,
    res_id: i32,
    vehicle_id: String,
    vehicle_number: String,
}

struct PendingExistingRegister {
    tenant_slug: String,
    vehicle_key: String,
    sangh_code: String,
    branch_code: String,
    seq: i32,
    member_number: String,
}

impl PreparedStaticIndexes {
    fn build(cache: &crate::cache::Cache, tenant_ctx: &TenantContext) -> Self {
        let ver_fp = cache.resources_version_fingerprint(&[
            ResourceName::SettingResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::VehicleCategoryResource,
            ResourceName::BranchResource,
        ]);
        let key: PreparedStaticCacheKey = (
            cache.instance_id(),
            format!("{tenant_ctx:?}"),
            ver_fp,
            cache.cache.get(&ResourceName::VehicleResource).map_or(0, |m| m.len()),
            cache.cache.get(&ResourceName::MemberResource).map_or(0, |m| m.len()),
            cache.cache.get(&ResourceName::BillResource).map_or(0, |m| m.len()),
            cache.cache.get(&ResourceName::VehicleHistoryResource).map_or(0, |m| m.len()),
        );
        let cache_lock = PREPARED_STATIC_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
        if let Ok(guard) = cache_lock.read() {
            if let Some(hit) = guard.get(&key) {
                return Self {
                    data: Arc::clone(hit),
                    existing_assignments: std::sync::Mutex::new(
                        cache.member_number_assignments.clone(),
                    ),
                };
            }
        }

        let mut vehicle_fallback_vid: HashMap<String, VehicleMetaFallback> = HashMap::new();
        let mut vehicle_fallback_plate: HashMap<String, VehicleMetaFallback> = HashMap::new();
        let mut ranked_vehicles: Vec<(Option<chrono::DateTime<chrono::Utc>>, Option<i32>, &DatabaseResource)> =
            cache
                .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
                .unwrap_or_default()
                .into_iter()
                .filter(|v| is_non_null_tombstone(v))
                .map(|v| (parse_vehicle_cache_ts(v), v.id, v))
                .collect();
        ranked_vehicles.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        let scoped_vehicles: Vec<&DatabaseResource> =
            ranked_vehicles.into_iter().map(|(_, _, v)| v).collect();

        for vr in scoped_vehicles {
            let vf = extract_vehicle_summary_fields(vr);
            let reg_fallback = if !vf.reg_date.is_empty() {
                vf.reg_date.clone()
            } else {
                vr.external_content
                    .as_ref()
                    .and_then(|e| e.get("createdTime"))
                    .and_then(Value::as_str)
                    .map(normalize_date_display)
                    .unwrap_or_default()
            };
            let meta = VehicleMetaFallback {
                owner_name: vf.owner_name.clone(),
                sanchalak_name: vf.operator_name.clone(),
                phone: vf.phone.clone(),
                email: vf.email.clone(),
                address: vf.address.clone(),
                registration_date: reg_fallback,
                valid_until: String::new(),
                member_number: vf.member_number.clone(),
                vehicle_type: vf.vehicle_type.clone(),
                sangh_branch: vf.branch.clone(),
            };
            if !vf.vehicle_id.is_empty() {
                vehicle_fallback_vid
                    .entry(vf.vehicle_id.clone())
                    .and_modify(|e| e.merge_from(&meta))
                    .or_insert_with(|| meta.clone());
            }
            if !vf.vehicle_number.is_empty() {
                if let Some(norm) = normalize_vehicle_number(&vf.vehicle_number) {
                    vehicle_fallback_plate
                        .entry(norm)
                        .and_modify(|e| e.merge_from(&meta))
                        .or_insert_with(|| meta.clone());
                }
                if let Some(canon) = canonical_normalized_key(&vf.vehicle_number) {
                    vehicle_fallback_plate
                        .entry(canon)
                        .and_modify(|e| e.merge_from(&meta))
                        .or_insert_with(|| meta.clone());
                }
            }
        }

        let mut member_meta_vid: HashMap<String, VehicleMetaFallback> = HashMap::new();
        let mut member_meta_plate: HashMap<String, VehicleMetaFallback> = HashMap::new();
        let mut member_rows: Vec<&DatabaseResource> = cache
            .read_all_scoped(ResourceName::MemberResource, tenant_ctx)
            .unwrap_or_default()
            .into_iter()
            .filter(|m| is_non_null_tombstone(m))
            .collect();
        member_rows.sort_by_key(|m| std::cmp::Reverse(m.id.unwrap_or(0)));

        for mr in member_rows {
            let Some(inner) = mr.inner_content.as_ref() else {
                continue;
            };
            let vf = extract_vehicle_summary_fields(mr);
            let reg_date = if !vf.reg_date.is_empty() {
                vf.reg_date.clone()
            } else {
                let raw_b = s_field(
                    inner,
                    &[
                        "registrationDate",
                        "RegistrationDate",
                        "joinedDate",
                        "billingDate",
                        "createdAt",
                    ],
                );
                if !raw_b.is_empty() {
                    normalize_date_display(&raw_b)
                } else {
                    mr.external_content
                        .as_ref()
                        .and_then(|e| e.get("createdTime"))
                        .and_then(Value::as_str)
                        .map(normalize_date_display)
                        .unwrap_or_default()
                }
            };
            let valid_until = normalize_date_display(&s_field(
                inner,
                &["validUntil", "periodEnd", "expiryDate"],
            ));
            let mem_no = s_field(
                inner,
                &["memberNumber", "membershipNumber", "MemberNumber", "memberNo"],
            );
            let meta = VehicleMetaFallback {
                owner_name: vf.owner_name.clone(),
                sanchalak_name: vf.operator_name.clone(),
                phone: vf.phone.clone(),
                email: vf.email.clone(),
                address: vf.address.clone(),
                registration_date: reg_date,
                valid_until,
                member_number: mem_no,
                vehicle_type: vf.vehicle_type.clone(),
                sangh_branch: vf.branch.clone(),
            };
            if let Some(vid) = extract_string_or_int(inner.get("vehicleId"))
                .or_else(|| extract_string_or_int(inner.get("VehicleId")))
            {
                member_meta_vid
                    .entry(vid)
                    .and_modify(|e| e.merge_from(&meta))
                    .or_insert_with(|| meta.clone());
            }
            if let Some(vnum) = inner
                .get("vehicleNumber")
                .or_else(|| inner.get("VehicleNumber"))
                .and_then(Value::as_str)
            {
                if let Some(norm) = normalize_vehicle_number(vnum) {
                    member_meta_plate
                        .entry(norm)
                        .and_modify(|e| e.merge_from(&meta))
                        .or_insert_with(|| meta.clone());
                }
                if let Some(canon) = canonical_normalized_key(vnum) {
                    member_meta_plate
                        .entry(canon)
                        .and_modify(|e| e.merge_from(&meta))
                        .or_insert_with(|| meta.clone());
                }
            }
        }

        let mut first_bill_vid: HashMap<String, FirstBillInfo> = HashMap::new();
        let mut first_bill_plate: HashMap<String, FirstBillInfo> = HashMap::new();
        for bill in cache
            .read_all_scoped(ResourceName::BillResource, tenant_ctx)
            .unwrap_or_default()
        {
            if !is_non_null_tombstone(bill) {
                continue;
            }
            let Some(inner) = bill.inner_content.as_ref() else {
                continue;
            };
            if is_bill_ignored(inner) {
                continue;
            }
            let (vid_opt, vnum_opt) = narayani_core::extract_bill_vehicle(inner);
            if vid_opt.is_none() && vnum_opt.is_none() {
                continue;
            }
            let bill_id = bill.id.unwrap_or(i32::MAX);
            let sort_date = parse_bill_sort_date(inner, bill.external_content.as_ref());
            let billing_date_str = normalize_date_display(&s_field(
                inner,
                &["billingDate", "paymentDate", "paidAt", "createdAt"],
            ));
            let (branch_id, branch_code, branch_name) = resolve_bill_branch_fields(inner);
            let sangh_branch = extract_sangh_branch_from_resource(bill).unwrap_or_default();
            let veh_obj = inner.get("vehicle").unwrap_or(&Value::Null);
            let owner_name = s_field_or_obj_name(
                inner,
                &["customerName", "ownerName", "OwnerName"],
            )
            .if_empty_then(|| {
                s_field_or_obj_name(veh_obj, &["ownerName", "OwnerName", "customerName"])
            });
            let operator_name = s_field_or_obj_name(
                inner,
                &["operatorName", "sanchalakName", "OperatorName", "SanchalakName"],
            )
            .if_empty_then(|| {
                s_field_or_obj_name(
                    veh_obj,
                    &["operatorName", "sanchalakName", "OperatorName", "SanchalakName"],
                )
            });
            let phone = s_field(inner, &["phone", "customerPhone", "Phone"])
                .if_empty_then(|| s_field(veh_obj, &["phone", "Phone", "smsPhone"]));
            let address = s_field(inner, &["address", "customerAddress", "Address"])
                .if_empty_then(|| s_field(veh_obj, &["address", "Address"]));
            let email = s_field(inner, &["email", "customerEmail", "ownerEmail", "Email"])
                .if_empty_then(|| s_field(veh_obj, &["email", "Email"]));

            let info = FirstBillInfo {
                sort_date,
                bill_id,
                billing_date_str,
                branch_id,
                branch_code,
                branch_name,
                sangh_branch,
                email,
                owner_name,
                operator_name,
                phone,
                address,
            };

            let is_earlier = |cand: &FirstBillInfo, prev: &FirstBillInfo| -> bool {
                (cand.sort_date.unwrap_or(NaiveDate::MAX), cand.bill_id)
                    < (prev.sort_date.unwrap_or(NaiveDate::MAX), prev.bill_id)
            };

            if let Some(ref vid) = vid_opt {
                match first_bill_vid.get_mut(vid) {
                    None => {
                        first_bill_vid.insert(vid.clone(), info.clone());
                    }
                    Some(prev) => {
                        if is_earlier(&info, prev) {
                            let merged_email = if info.email.is_empty() {
                                prev.email.clone()
                            } else {
                                info.email.clone()
                            };
                            *prev = info.clone();
                            prev.email = merged_email;
                        } else if prev.email.is_empty() && !info.email.is_empty() {
                            prev.email = info.email.clone();
                        }
                    }
                }
            }
            if let Some(ref vnum) = vnum_opt {
                for key in [
                    normalize_vehicle_number(vnum),
                    canonical_normalized_key(vnum),
                ]
                .into_iter()
                .flatten()
                {
                    match first_bill_plate.get_mut(&key) {
                        None => {
                            first_bill_plate.insert(key, info.clone());
                        }
                        Some(prev) => {
                            if is_earlier(&info, prev) {
                                *prev = info.clone();
                            }
                        }
                    }
                }
            }
        }

        let latest_receipts_arc = get_or_build_latest_receipts(cache, tenant_ctx);
        let (latest_by_vid, latest_by_plate) = (
            latest_receipts_arc.0.clone(),
            latest_receipts_arc.1.clone(),
        );
        let history_refs_borrowed: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        let derived = cache.derived_arc();
        let valid_bill_cache_plates =
            build_valid_bill_cache_plate_index(cache, tenant_ctx, &history_refs_borrowed);
        let code_registry = TenantCodeRegistry::build(cache);
        let history_alias = get_or_build_history_alias_lookup(cache);
        let static_data = Arc::new(PreparedStaticData {
            vehicle_fallback_vid,
            vehicle_fallback_plate,
            member_meta_vid,
            member_meta_plate,
            first_bill_vid,
            first_bill_plate,
            latest_by_vid,
            latest_by_plate,
            derived,
            valid_bill_cache_plates,
            code_registry,
            history_alias,
        });
        if let Ok(mut guard) = cache_lock.write() {
            if guard.len() >= 32 {
                guard.clear();
            }
            guard.insert(key, Arc::clone(&static_data));
        }

        let existing_assignments = std::sync::Mutex::new(cache.member_number_assignments.clone());

        Self {
            data: static_data,
            existing_assignments,
        }
    }
}

trait StringFallbackExt {
    fn if_empty_then<F: FnOnce() -> String>(self, f: F) -> String;
}

impl StringFallbackExt for String {
    fn if_empty_then<F: FnOnce() -> String>(self, f: F) -> String {
        if self.is_empty() {
            f()
        } else {
            self
        }
    }
}

fn lookup_plate_map<'a, T>(
    map: &'a HashMap<String, T>,
    plate_a: &str,
    plate_b: &str,
) -> Option<&'a T> {
    for p in [plate_a, plate_b] {
        if p.is_empty() {
            continue;
        }
        if let Some(norm) = normalize_vehicle_number(p) {
            if let Some(v) = map.get(&norm) {
                return Some(v);
            }
        }
        if let Some(canon) = canonical_normalized_key(p) {
            if let Some(v) = map.get(&canon) {
                return Some(v);
            }
        }
    }
    None
}

pub(crate) async fn prepare_member_enrichment_context(
    s_data: &ServerData,
    dash_query: &DashboardQuery,
    db_vehicles: &[DatabaseResource],
    tenant_ctx: &TenantContext,
    search: Option<&str>,
) -> MemberEnrichmentContext {
    let cache = s_data.cache.read().await;
    let buckets = get_or_compute_member_buckets_cached(
        &cache,
        dash_query,
        db_vehicles,
        current_date(),
        tenant_ctx,
    );
    let indexes = PreparedStaticIndexes::build(&cache, tenant_ctx);
    drop(cache);

    MemberEnrichmentContext {
        buckets,
        tenant_ctx: tenant_ctx.clone(),
        search_raw: search.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
        indexes,
    }
}

pub(crate) async fn materialize_member_rows(
    s_data: &ServerData,
    ctx: &MemberEnrichmentContext,
    sources: &[DatabaseResource],
    apply_search: bool,
) -> Vec<MemberRowDto> {
    let idx = &ctx.indexes;
    let search_raw = if apply_search {
        ctx.search_raw.as_deref()
    } else {
        None
    };
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let search_expansion = if search_raw.is_some() {
        let cache = s_data.cache.read().await;
        let history_borrowed = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        search_raw.map(|raw| {
            narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                history_borrowed.into_iter(),
                raw,
            )
        })
    } else {
        None
    };

    let mut rows: Vec<MemberRowDto> = Vec::with_capacity(sources.len());
    let mut raw_plates: Vec<String> = Vec::with_capacity(sources.len());
    let mut pending_existing: Vec<PendingExistingRegister> = Vec::new();
    let mut pending_assign: Vec<PendingMemberNumberAssign> = Vec::new();

    for res in sources {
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

        let from_history = idx
            .derived
            .history_latest_for_tenant(ctx.tenant_ctx.sangh_branch())
            .resolve_latest_vehicle_number(
                vehicle_db_id,
                lookup_vid.as_deref(),
                (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
            );
        let from_cache_valid_bill = idx.valid_bill_cache_plates.resolve(
            vehicle_db_id,
            lookup_vid.as_deref(),
            (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
        );
        let display_vehicle_number = pick_preferred_display_vehicle_number(
            from_history,
            from_cache_valid_bill,
            (!vf.vehicle_number.is_empty()).then_some(vf.vehicle_number.as_str()),
        )
        .unwrap_or_else(|| vf.vehicle_number.clone());

        let sibling_vehicle_meta = (!vf.vehicle_id.is_empty())
            .then(|| idx.vehicle_fallback_vid.get(&vf.vehicle_id))
            .flatten()
            .or_else(|| {
                lookup_plate_map(
                    &idx.vehicle_fallback_plate,
                    &display_vehicle_number,
                    &vf.vehicle_number,
                )
            });
        let member_meta = (!vf.vehicle_id.is_empty())
            .then(|| idx.member_meta_vid.get(&vf.vehicle_id))
            .flatten()
            .or_else(|| {
                lookup_plate_map(
                    &idx.member_meta_plate,
                    &display_vehicle_number,
                    &vf.vehicle_number,
                )
            });
        let mut hist_plates_buf: Vec<&str> = Vec::new();
        if !vf.vehicle_number.is_empty() {
            hist_plates_buf.push(vf.vehicle_number.as_str());
        }
        if !display_vehicle_number.is_empty() && display_vehicle_number != vf.vehicle_number {
            hist_plates_buf.push(display_vehicle_number.as_str());
        }
        let (all_hist_vids, all_hist_plates) = idx.history_alias.all_vids_and_plates_for(
            vehicle_db_id,
            lookup_vid.as_deref(),
            &hist_plates_buf,
        );
        let first_bill_earlier = |cand: &FirstBillInfo, best: &FirstBillInfo| -> bool {
            (cand.sort_date.unwrap_or(NaiveDate::MAX), cand.bill_id)
                < (best.sort_date.unwrap_or(NaiveDate::MAX), best.bill_id)
        };
        let mut first_bill: Option<&FirstBillInfo> = None;
        for vid in all_hist_vids.iter().chain(
            (!vf.vehicle_id.is_empty() && !all_hist_vids.contains(&vf.vehicle_id))
                .then_some(&vf.vehicle_id)
                .into_iter(),
        ) {
            if let Some(fb) = idx.first_bill_vid.get(vid) {
                if first_bill.is_none_or(|best| first_bill_earlier(fb, best)) {
                    first_bill = Some(fb);
                }
            }
        }
        for pl in &all_hist_plates {
            if let Some(fb) = lookup_plate_map(&idx.first_bill_plate, pl, "") {
                if first_bill.is_none_or(|best| first_bill_earlier(fb, best)) {
                    first_bill = Some(fb);
                }
            }
        }

        let mut latest_receipt = lookup_latest_receipt(
            &idx.latest_by_vid,
            &idx.latest_by_plate,
            &vf.vehicle_id,
            &display_vehicle_number,
        )
        .or_else(|| {
            lookup_latest_receipt(
                &idx.latest_by_vid,
                &idx.latest_by_plate,
                &vf.vehicle_id,
                &vf.vehicle_number,
            )
        });
        if latest_receipt.is_none() {
            for vid in &all_hist_vids {
                if let Some(lr) = idx.latest_by_vid.get(vid) {
                    latest_receipt = Some(lr);
                    break;
                }
            }
        }
        if latest_receipt.is_none() {
            for pl in &all_hist_plates {
                if let Some(lr) = lookup_latest_receipt(&idx.latest_by_vid, &idx.latest_by_plate, "", pl) {
                    latest_receipt = Some(lr);
                    break;
                }
            }
        }

        let owner_name = vf
            .owner_name
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.owner_name.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| member_meta.map(|m| m.owner_name.clone()).unwrap_or_default())
            .if_empty_then(|| {
                latest_receipt
                    .map(|lr| lr.customer_name.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| first_bill.map(|fb| fb.owner_name.clone()).unwrap_or_default());

        let sanchalak_name = vf
            .operator_name
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.sanchalak_name.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                member_meta
                    .map(|m| m.sanchalak_name.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                latest_receipt
                    .map(|lr| lr.operator_name.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| first_bill.map(|fb| fb.operator_name.clone()).unwrap_or_default());

        let phone = vf
            .phone
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.phone.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| member_meta.map(|m| m.phone.clone()).unwrap_or_default())
            .if_empty_then(|| latest_receipt.map(|lr| lr.phone.clone()).unwrap_or_default())
            .if_empty_then(|| first_bill.map(|fb| fb.phone.clone()).unwrap_or_default());

        let email = vf
            .email
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.email.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| member_meta.map(|m| m.email.clone()).unwrap_or_default())
            .if_empty_then(|| first_bill.map(|fb| fb.email.clone()).unwrap_or_default());

        let address = vf
            .address
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.address.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| member_meta.map(|m| m.address.clone()).unwrap_or_default())
            .if_empty_then(|| latest_receipt.map(|lr| lr.address.clone()).unwrap_or_default())
            .if_empty_then(|| first_bill.map(|fb| fb.address.clone()).unwrap_or_default());

        let registration_date = vf
            .reg_date
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.registration_date.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                member_meta
                    .map(|m| m.registration_date.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                first_bill
                    .map(|fb| fb.billing_date_str.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                latest_receipt
                    .map(|lr| normalize_date_display(&lr.billing_date))
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                res.external_content
                    .as_ref()
                    .and_then(|e| e.get("createdTime"))
                    .and_then(Value::as_str)
                    .map(normalize_date_display)
                    .unwrap_or_default()
            });

        let valid_until = latest_receipt
            .map(|lr| lr.period_end.clone())
            .unwrap_or_default()
            .if_empty_then(|| member_meta.map(|m| m.valid_until.clone()).unwrap_or_default());

        let tqms_vt = vf
            .vehicle_type
            .clone()
            .if_empty_then(|| {
                sibling_vehicle_meta
                    .map(|m| m.vehicle_type.clone())
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                latest_receipt
                    .map(|lr| lr.vehicle_type.clone())
                    .unwrap_or_default()
            });
        let (billing_category, canonical_tqms_vt) = idx
            .derived
            .resolve_canonical_vehicle_types(ctx.tenant_ctx.sangh_branch(), &tqms_vt);
        let mapped_vehicle_type = if tqms_vt.is_empty() {
            String::new()
        } else if !billing_category.is_empty() && billing_category != tqms_vt {
            billing_category.clone()
        } else {
            tqms_vt.clone()
        };

        let is_active =
            vehicle_matches_member_key_set(res, &ctx.active_ids, &ctx.active_vids, &ctx.active_plates);
        let is_disp = vehicle_matches_member_key_set(
            res,
            &ctx.displaced_ids,
            &ctx.displaced_vids,
            &ctx.displaced_plates,
        ) || normalize_vehicle_number(&display_vehicle_number)
            .is_some_and(|n| ctx.displaced_plates.contains(&n))
            || res
                .inner_content
                .as_ref()
                .is_some_and(is_vehicle_displaced);

        let status = if vf.is_blacklisted {
            "BLACKLISTED".to_string()
        } else if is_disp {
            "DISPLACED".to_string()
        } else if is_active {
            "ACTIVE".to_string()
        } else {
            "INACTIVE".to_string()
        };

        // Determine tenant & branch code for permanent memberNumber {{SANGH_CODE}}-{{BRANCH_CODE}}-{{id}}
        let row_branch_raw = extract_sangh_branch_from_resource(res)
            .or_else(|| {
                (!vf.branch.is_empty()).then(|| vf.branch.clone())
            })
            .or_else(|| {
                first_bill
                    .map(|fb| fb.sangh_branch.clone())
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                latest_receipt
                    .map(|lr| lr.sangh_branch.clone())
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| ctx.tenant_ctx.sangh_branch().map(|s| primary_sangh_branch(s).unwrap_or_else(|| s.to_string())))
            .unwrap_or_default();
        let row_tenant_slug = primary_sangh_branch(&row_branch_raw)
            .map(|b| normalize_tenant_slug(&b))
            .unwrap_or_else(|| normalize_tenant_slug(&row_branch_raw));

        let mut plates_buf: Vec<&str> = Vec::new();
        if !display_vehicle_number.is_empty() {
            plates_buf.push(display_vehicle_number.as_str());
        }
        if !vf.vehicle_number.is_empty() && vf.vehicle_number != display_vehicle_number {
            plates_buf.push(vf.vehicle_number.as_str());
        }
        let candidate_keys =
            idx.history_alias
                .candidate_keys(vehicle_db_id, lookup_vid.as_deref(), &plates_buf);
        let primary_vkey =
            idx.history_alias
                .primary_canonical_key(vehicle_db_id, lookup_vid.as_deref(), &plates_buf);

        let legacy_member_number = member_meta
            .map(|m| m.member_number.clone())
            .unwrap_or_default()
            .if_empty_then(|| vf.member_number.clone());

        let mut resolved_member_number = {
            let guard = idx
                .existing_assignments
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            candidate_keys
                .iter()
                .find_map(|k| guard.get(&(row_tenant_slug.clone(), k.clone())).cloned())
                .unwrap_or_default()
        };

        let sangh_code_opt = idx.code_registry.resolve_sangh_code(&row_tenant_slug);
        if resolved_member_number.is_empty() {
            if let Some(ref sangh_code) = sangh_code_opt {
                if let Some((parsed_s, parsed_b, parsed_seq)) =
                    parse_structured_member_number(&legacy_member_number)
                {
                    if parsed_s.eq_ignore_ascii_case(sangh_code) {
                        resolved_member_number = legacy_member_number.clone();
                        pending_existing.push(PendingExistingRegister {
                            tenant_slug: row_tenant_slug.clone(),
                            vehicle_key: primary_vkey.clone(),
                            sangh_code: parsed_s,
                            branch_code: parsed_b,
                            seq: parsed_seq,
                            member_number: resolved_member_number.clone(),
                        });
                    }
                }
            } else {
                resolved_member_number = legacy_member_number.clone();
            }
        }

        let current_tags_index = idx
            .derived
            .history_tags_for_tenant(ctx.tenant_ctx.sangh_branch());
        let current_tags = current_tags_index
            .resolve_history_current_tags(
                vehicle_db_id,
                lookup_vid.as_deref(),
                (!display_vehicle_number.is_empty()).then_some(display_vehicle_number.as_str()),
            )
            .or_else(|| {
                if !vf.vehicle_number.is_empty() && vf.vehicle_number != display_vehicle_number {
                    current_tags_index.resolve_history_current_tags(
                        vehicle_db_id,
                        lookup_vid.as_deref(),
                        Some(vf.vehicle_number.as_str()),
                    )
                } else {
                    None
                }
            })
            .unwrap_or_else(|| {
                res.inner_content
                    .as_ref()
                    .map(narayani_vehicle_history::extract_vehicle_tags)
                    .unwrap_or_default()
            });

        let row = MemberRowDto {
            id: vf.id,
            member_number: resolved_member_number,
            vehicle_id: vf.vehicle_id.clone(),
            vehicle_number: display_vehicle_number.clone(),
            vehicle_type: mapped_vehicle_type,
            billing_category,
            tqms_vehicle_type: if canonical_tqms_vt.is_empty() {
                tqms_vt
            } else {
                canonical_tqms_vt
            },
            owner_name,
            sanchalak_name,
            status,
            valid_until,
            phone,
            email,
            address,
            registration_date,
            is_displaced: is_disp,
            is_blacklisted: vf.is_blacklisted,
            current_tags,
        };

        let row_idx = rows.len();
        let is_billed_member = first_bill.is_some() || latest_receipt.is_some();
        if row.member_number.is_empty() && is_billed_member {
            if let Some(sangh_code) = sangh_code_opt {
                let (b_id, b_code, b_name) = if let Some(fb) = first_bill {
                    (
                        fb.branch_id.as_str(),
                        fb.branch_code.as_str(),
                        fb.branch_name.as_str(),
                    )
                } else if let Some(lr) = latest_receipt {
                    (
                        lr.branch_id.as_str(),
                        lr.branch_code.as_str(),
                        lr.branch_name.as_str(),
                    )
                } else {
                    ("", "", "")
                };
                if let Some(branch_code) =
                    idx.code_registry
                        .resolve_branch_code(&row_tenant_slug, b_id, b_code, b_name)
                {
                    pending_assign.push(PendingMemberNumberAssign {
                        row_idx,
                        tenant_slug: row_tenant_slug,
                        vehicle_key: primary_vkey,
                        candidate_keys,
                        sangh_code,
                        branch_code,
                        first_bill_date: first_bill.and_then(|fb| fb.sort_date),
                        first_bill_id: first_bill.map(|fb| fb.bill_id).unwrap_or(i32::MAX),
                        res_id: vf.id,
                        vehicle_id: vf.vehicle_id,
                        vehicle_number: vf.vehicle_number.clone(),
                    });
                }
            }
        }
        raw_plates.push(vf.vehicle_number);
        rows.push(row);
    }

    if !pending_existing.is_empty() {
        for reg in pending_existing {
            let already_assigned = idx
                .existing_assignments
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&(reg.tenant_slug.clone(), reg.vehicle_key.clone()));
            if already_assigned {
                continue;
            }
            let _ = s_data
                .db
                .register_existing_member_number(
                    &reg.tenant_slug,
                    &reg.vehicle_key,
                    &reg.sangh_code,
                    &reg.branch_code,
                    reg.seq,
                    &reg.member_number,
                )
                .await;
            idx.existing_assignments
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(
                    (reg.tenant_slug.clone(), reg.vehicle_key.clone()),
                    reg.member_number.clone(),
                );
            s_data.cache.write().await.record_member_number_assignment(
                &reg.tenant_slug,
                &reg.vehicle_key,
                &reg.sangh_code,
                &reg.branch_code,
                reg.seq,
                reg.member_number,
            );
        }
    }

    if !pending_assign.is_empty() {
        pending_assign.sort_by(|a, b| {
            a.first_bill_date
                .unwrap_or(NaiveDate::MAX)
                .cmp(&b.first_bill_date.unwrap_or(NaiveDate::MAX))
                .then_with(|| a.first_bill_id.cmp(&b.first_bill_id))
                .then_with(|| a.res_id.cmp(&b.res_id))
                .then_with(|| a.vehicle_id.cmp(&b.vehicle_id))
                .then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
        });

        let mut assigned_in_batch: HashMap<(String, String), String> = HashMap::new();
        for item in pending_assign {
            let batch_key = (item.tenant_slug.clone(), item.vehicle_key.clone());
            let cached_before_db = idx
                .existing_assignments
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&batch_key)
                .cloned();
            let assigned = if let Some(prev) = assigned_in_batch.get(&batch_key) {
                prev.clone()
            } else if let Some(prev) = cached_before_db {
                prev
            } else {
                let res_num = match s_data
                    .db
                    .get_or_assign_member_number_for_candidates(
                        &item.tenant_slug,
                        &item.candidate_keys,
                        &item.vehicle_key,
                        &item.sangh_code,
                        &item.branch_code,
                    )
                    .await
                {
                    Ok(num) => {
                        let seq = parse_structured_member_number(&num)
                            .map(|(_, _, s)| s)
                            .unwrap_or(0);
                        s_data.cache.write().await.record_member_number_assignment(
                            &item.tenant_slug,
                            &item.vehicle_key,
                            &item.sangh_code,
                            &item.branch_code,
                            seq,
                            num.clone(),
                        );
                        num
                    }
                    Err(_) => s_data
                        .cache
                        .write()
                        .await
                        .assign_member_number_in_memory_for_candidates(
                            &item.tenant_slug,
                            &item.candidate_keys,
                            &item.vehicle_key,
                            &item.sangh_code,
                            &item.branch_code,
                        ),
                };
                idx.existing_assignments
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(batch_key.clone(), res_num.clone());
                assigned_in_batch.insert(batch_key, res_num.clone());
                res_num
            };
            if let Some(row) = rows.get_mut(item.row_idx) {
                row.member_number = assigned;
            }
        }
    }

    if let Some(ref sl) = search_lower {
        let mut filtered = Vec::with_capacity(rows.len());
        for (row, raw_plate) in rows.into_iter().zip(raw_plates.into_iter()) {
            let mut hit = row.vehicle_number.to_ascii_lowercase().contains(sl)
                || raw_plate.to_ascii_lowercase().contains(sl)
                || row.vehicle_id.to_ascii_lowercase().contains(sl)
                || row.member_number.to_ascii_lowercase().contains(sl)
                || row.phone.to_ascii_lowercase().contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = normalize_key(&row.owner_name).contains(sn)
                        || normalize_key(&row.sanchalak_name).contains(sn)
                        || normalize_key(&row.address).contains(sn)
                        || normalize_key(&row.vehicle_type).contains(sn)
                        || normalize_key(&row.tqms_vehicle_type).contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = normalize_vehicle_search(&row.vehicle_number).contains(sp)
                        || normalize_vehicle_search(&raw_plate).contains(sp);
                }
            }
            if !hit {
                hit = search_expansion.as_ref().is_some_and(|exp| {
                    exp.matches_identifiers(
                        (row.id > 0).then_some(row.id),
                        (!row.vehicle_id.is_empty()).then_some(row.vehicle_id.as_str()),
                        (!raw_plate.is_empty()).then_some(raw_plate.as_str()),
                    )
                });
            }
            if hit {
                filtered.push(row);
            }
        }
        rows = filtered;
    }

    rows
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
        &[
            ResourceName::SettingResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::VehicleCategoryResource,
            ResourceName::BranchResource,
        ],
    )
    .await;
    ensure_all_billed_member_numbers_assigned(&s_data).await;

    let q = query.into_inner();
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::SettingResource,
        ResourceName::BillResource,
        ResourceName::VehicleResource,
        ResourceName::MemberResource,
        ResourceName::VehicleHistoryResource,
        ResourceName::VehicleCategoryResource,
        ResourceName::BranchResource,
    ]);
    let assign_fp = cache.member_number_assignments.len().to_string();
    let etag = make_etag(&[
        "vehicles/list/v4",
        &ver_fp,
        &assign_fp,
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
    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let history_alias = get_or_build_history_alias_lookup(&cache);

    let search_expansion = search_raw.map(|raw| {
        let history_refs_for_lookup: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
            history_refs_for_lookup.into_iter(),
            raw,
        )
    });

    #[derive(Clone)]
    struct VehicleListItem {
        vf: VehicleProjectedFields,
        display_vehicle_number: String,
        member_number: String,
    }

    let mut matching: Vec<VehicleListItem> = Vec::new();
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
        let display_vehicle_number =
            resolve_vehicle_display_number(res, &vf, latest_plate_index);
        let row_branch_raw = extract_sangh_branch_from_resource(res)
            .or_else(|| (!vf.branch.is_empty()).then(|| vf.branch.clone()))
            .or_else(|| {
                tenant_ctx
                    .sangh_branch()
                    .map(|s| primary_sangh_branch(s).unwrap_or_else(|| s.to_string()))
            })
            .unwrap_or_default();
        let row_tenant_slug = primary_sangh_branch(&row_branch_raw)
            .map(|b| normalize_tenant_slug(&b))
            .unwrap_or_else(|| normalize_tenant_slug(&row_branch_raw));
        let mut plates_buf: Vec<&str> = Vec::new();
        if !display_vehicle_number.is_empty() {
            plates_buf.push(display_vehicle_number.as_str());
        }
        if !vf.vehicle_number.is_empty() && vf.vehicle_number != display_vehicle_number {
            plates_buf.push(vf.vehicle_number.as_str());
        }
        let ckeys = history_alias.candidate_keys(
            (res.resource_name == Some(ResourceName::VehicleResource))
                .then_some(res.id)
                .flatten(),
            (!vf.vehicle_id.is_empty()).then_some(vf.vehicle_id.as_str()),
            &plates_buf,
        );
        let member_number = cache
            .resolve_member_number_for_candidates(&row_tenant_slug, &ckeys)
            .map(|(_, m)| m)
            .unwrap_or_else(|| vf.member_number.clone());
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
                        || normalize_vehicle_search(&vf.vehicle_number).contains(sp)
                        || derived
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
                hit = search_expansion
                    .as_ref()
                    .is_some_and(|exp| exp.matches_vehicle_resource(res));
            }
            if !hit {
                continue;
            }
        }

        matching.push(VehicleListItem {
            vf,
            display_vehicle_number,
            member_number,
        });
    }

    matching.sort_by(|a, b| {
        a.display_vehicle_number
            .cmp(&b.display_vehicle_number)
            .then_with(|| a.vf.id.cmp(&b.vf.id))
    });

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let (page_items, pagination) = paginate(&matching, page, page_size, 100);
    let fields_filter: Option<Vec<String>> = q
        .fields
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());

    let rows: Vec<Value> = page_items
        .into_iter()
        .map(|item| {
            let (billing_cat, tqms_vt) = derived
                .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &item.vf.vehicle_type);
            let mut val = json!({
                "id": item.vf.id,
                "vehicleId": item.vf.vehicle_id,
                "memberNumber": item.member_number,
                "vehicleNumber": item.display_vehicle_number,
                "vehicleType": item.vf.vehicle_type,
                "billingCategory": billing_cat,
                "tqmsVehicleType": tqms_vt,
                "ownerName": item.vf.owner_name,
                "operatorName": item.vf.operator_name,
                "phone": item.vf.phone,
                "isDummyPhoneUsed": item.vf.is_dummy_phone_used,
                "branch": item.vf.branch,
                "status": item.vf.status,
                "address": item.vf.address,
            });
            if let Some(ref fields) = fields_filter {
                val = crate::http_cache::project_json_fields(&val, fields);
            }
            val
        })
        .collect();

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

#[derive(Clone)]
struct OwnerGroupBuilder {
    owner_key: String,
    name: String,
    owner_type: String,
    phone: String,
    identity_number: String,
    address: String,
    seen_vehicles: HashSet<String>,
    searchable_plates: Vec<String>,
    matched_search_expansion: bool,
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

    ensure_cache_buckets_loaded(
        &s_data,
        &[ResourceName::VehicleResource, ResourceName::VehicleHistoryResource],
    )
    .await;

    let q = query.into_inner();
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::VehicleResource,
        ResourceName::VehicleHistoryResource,
    ]);
    let etag = make_etag(&[
        "vehicles/owners/v2",
        &ver_fp,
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

    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let search_expansion = search_raw.map(|raw| {
        let history_refs: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
            history_refs.into_iter(),
            raw,
        )
    });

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
            .filter(|arr| !arr.is_empty())
            .cloned()
            .unwrap_or_else(|| {
                vec![json!({
                    "Name": vf.owner_name,
                    "Phone": vf.phone,
                    "Address": vf.address,
                    "Type": "INDIVIDUAL",
                })]
            });

        let display_vehicle_number =
            resolve_vehicle_display_number(res, &vf, latest_plate_index);
        let (billing_cat, tqms_vt) =
            derived.resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &vf.vehicle_type);
        let exp_hit = search_expansion
            .as_ref()
            .is_some_and(|exp| exp.matches_vehicle_resource(res));
        let vehicle_dedup_key = format!("{}|{}", vf.vehicle_id, display_vehicle_number);
        let vehicle_item = json!({
            "vehicleId": vf.vehicle_id,
            "vehicleNumber": display_vehicle_number,
            "vehicleType": vf.vehicle_type,
            "billingCategory": billing_cat,
            "tqmsVehicleType": tqms_vt,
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
                    searchable_plates: Vec::new(),
                    matched_search_expansion: false,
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
            builder.matched_search_expansion |= exp_hit;
            if builder.seen_vehicles.insert(vehicle_dedup_key.clone()) {
                builder.vehicles.push(vehicle_item.clone());
                if !display_vehicle_number.is_empty() {
                    builder.searchable_plates.push(display_vehicle_number.clone());
                }
                if !vf.vehicle_number.is_empty() && vf.vehicle_number != display_vehicle_number {
                    builder.searchable_plates.push(vf.vehicle_number.clone());
                }
            }
        }
    }

    let mut owner_builders: Vec<OwnerGroupBuilder> = groups
        .into_values()
        .filter(|g| {
            let Some(ref sl) = search_lower else {
                return true;
            };
            if g.matched_search_expansion {
                return true;
            }
            let hit_basic = g.phone.to_ascii_lowercase().contains(sl)
                || g.identity_number.to_ascii_lowercase().contains(sl)
                || g.searchable_plates
                    .iter()
                    .any(|p| p.to_ascii_lowercase().contains(sl))
                || search_plate.as_ref().is_some_and(|sp| {
                    g.searchable_plates
                        .iter()
                        .any(|p| normalize_vehicle_search(p).contains(sp))
                });
            if hit_basic {
                return true;
            }
            search_norm.as_ref().is_some_and(|sn| {
                normalize_key(&g.name).contains(sn) || normalize_key(&g.address).contains(sn)
            })
        })
        .collect();

    owner_builders.sort_by(|a, b| {
        a.name
            .to_ascii_lowercase()
            .cmp(&b.name.to_ascii_lowercase())
            .then_with(|| a.owner_key.cmp(&b.owner_key))
    });

    let total_owners = owner_builders.len();
    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let (page_builders, pagination) = paginate(&owner_builders, page, page_size, 100);
    let rows: Vec<Value> = page_builders
        .into_iter()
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
    #[serde(alias = "sort_by")]
    pub sort_by: Option<String>,
    #[serde(alias = "sort_order")]
    pub sort_order: Option<String>,
    #[serde(alias = "hydrate_compliance")]
    pub hydrate_compliance: Option<bool>,
    #[serde(alias = "include_documents")]
    pub include_documents: Option<bool>,
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
}

fn is_document_compliance_view(view_lower: &str) -> bool {
    matches!(
        view_lower,
        "insurance" | "bluebook" | "routepermit" | "route_permit" | "checkpass" | "check_pass"
    )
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
            ResourceName::VehicleHistoryResource,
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
    let today = chrono::Local::now().date_naive();
    let today_str = today.to_string();
    let qfp = query_fingerprint(&req);
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::VehicleResource,
        ResourceName::BillResource,
        ResourceName::SettingResource,
        ResourceName::VehicleHistoryResource,
    ]);
    let comp_ver = crate::tqms_integration::compliance_cache_version().to_string();
    let mut etag = make_etag(&[
        "vehicles/compliance/arrears/v4",
        &ver_fp,
        &comp_ver,
        &today_str,
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let view = q.view.as_deref().unwrap_or("membership").trim();
    let view_lower = view.to_ascii_lowercase();
    let is_doc_view = is_document_compliance_view(&view_lower);
    let hydrate_compliance = q.hydrate_compliance.unwrap_or(true);
    let include_documents = q.include_documents.unwrap_or(true);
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
    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());

    let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let search_expansion = search_raw.map(|raw| {
        let history_refs: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
            history_refs.into_iter(),
            raw,
        )
    });

    let latest_receipts_arc = get_or_build_latest_receipts(&cache, &tenant_ctx);
    let (latest_by_vid, latest_by_plate) = (&latest_receipts_arc.0, &latest_receipts_arc.1);

    #[derive(Clone)]
    struct ArrearsRowEntry {
        vehicle_number: String,
        raw_vehicle_number: String,
        expiry_date: Option<NaiveDate>,
        overdue_days: i64,
        row: Value,
    }

    let mut matched: Vec<ArrearsRowEntry> = Vec::new();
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

        let display_vehicle_number =
            resolve_vehicle_display_number(res, &vf, latest_plate_index);
        let (billing_cat, tqms_vt) =
            derived.resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &vf.vehicle_type);
        let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
        let latest_receipt = lookup_latest_receipt(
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
        });

        let ttl_comp = crate::tqms_integration::get_cached_compliance_for_plate(
            &s_data,
            &vf.vehicle_number,
        )
        .or_else(|| {
            crate::tqms_integration::get_cached_compliance_for_plate(
                &s_data,
                &display_vehicle_number,
            )
        });
        let ttl_docs = if include_documents {
            crate::tqms_integration::get_cached_documents_for_plate(&s_data, &vf.vehicle_number)
                .or_else(|| {
                    crate::tqms_integration::get_cached_documents_for_plate(
                        &s_data,
                        &display_vehicle_number,
                    )
                })
        } else {
            None
        };
        let local_comp =
            crate::tqms_integration::extract_normalized_compliance_from_vehicle(inner);
        let effective_comp = if let Some(ref c) = ttl_comp {
            crate::tqms_integration::merge_tqms_details_and_documents_to_compliance(
                Some(&local_comp),
                None,
                None,
            )
            .pipe_merge_sections(c)
        } else {
            local_comp
        };
        let row_hydrated = !is_doc_view
            || ttl_docs.is_some()
            || crate::tqms_integration::has_sufficient_document_compliance(
                &effective_comp,
                &view_lower,
            );

        let (include, expiry_date_str, parsed_expiry_date, comp_status) = match view_lower.as_str()
        {
            "insurance" | "bluebook" | "routepermit" | "route_permit" | "checkpass"
            | "check_pass" => {
                let (s, d, st) = crate::tqms_integration::extract_compliance_expiry_and_status(
                    &effective_comp,
                    &view_lower,
                    today,
                );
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
            let mut hit = display_vehicle_number.to_ascii_lowercase().contains(sl)
                || vf.vehicle_number.to_ascii_lowercase().contains(sl)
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
                    hit = normalize_vehicle_search(&display_vehicle_number).contains(sp)
                        || normalize_vehicle_search(&vf.vehicle_number).contains(sp);
                }
            }
            if !hit {
                hit = search_expansion
                    .as_ref()
                    .is_some_and(|exp| exp.matches_vehicle_resource(res));
            }
            if !hit {
                continue;
            }
        }

        let parsed_exp_sort = parsed_expiry_date.or_else(|| {
            non_empty_opt(Some(expiry_date_str.as_str()))
                .and_then(parse_naive_date_converting_bs_to_ad)
        });
        let ov_days = overdue_days.unwrap_or(0);
        let row_val = json!({
            "key": vf.vehicle_id,
            "id": vf.id,
            "vehicleId": vf.vehicle_id,
            "vehicleNumber": display_vehicle_number,
            "vehicleType": vf.vehicle_type,
            "billingCategory": billing_cat,
            "tqmsVehicleType": tqms_vt,
            "ownerName": vf.owner_name,
            "operatorName": vf.operator_name,
            "phone": vf.phone,
            "branch": vf.branch,
            "lastReceiptNumber": latest_receipt.map(|lr| lr.receipt_number.as_str()).unwrap_or(""),
            "lastBillingDate": latest_receipt.map(|lr| lr.billing_date.as_str()).unwrap_or(""),
            "expiryDate": expiry_date_str,
            "complianceStatus": comp_status,
            "complianceHydrated": row_hydrated,
            "compliance": effective_comp,
            "vehicleDocuments": if include_documents { ttl_docs.unwrap_or_else(|| json!([])) } else { json!([]) },
            "overdueDays": ov_days,
        });
        matched.push(ArrearsRowEntry {
            vehicle_number: display_vehicle_number,
            raw_vehicle_number: vf.vehicle_number,
            expiry_date: parsed_exp_sort,
            overdue_days: ov_days,
            row: row_val,
        });
    }

    let sort_by_raw = q.sort_by.as_deref().map(str::trim).unwrap_or("");
    let sort_order_raw = q.sort_order.as_deref().map(str::trim).unwrap_or("");
    matched.sort_by(|a, b| {
        if sort_by_raw.eq_ignore_ascii_case("vehicleNumber") {
            let asc = !sort_order_raw.eq_ignore_ascii_case("desc");
            let ord = a.vehicle_number.cmp(&b.vehicle_number);
            if asc { ord } else { ord.reverse() }
        } else if sort_by_raw.eq_ignore_ascii_case("expiryDate") {
            let asc = !sort_order_raw.eq_ignore_ascii_case("desc");
            let ord = match (a.expiry_date, b.expiry_date) {
                (Some(x), Some(y)) => {
                    let o = x.cmp(&y);
                    if asc { o } else { o.reverse() }
                }
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            ord.then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
        } else {
            let desc = !sort_order_raw.eq_ignore_ascii_case("asc");
            let ord = a.overdue_days.cmp(&b.overdue_days);
            let primary = if desc { ord.reverse() } else { ord };
            primary.then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
        }
    });

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let (rows_slice, pagination) = paginate(&matched, page, page_size, 100);
    let tqms_plates: Vec<String> = rows_slice
        .iter()
        .map(|e| {
            if !e.raw_vehicle_number.is_empty() {
                e.raw_vehicle_number.clone()
            } else {
                e.vehicle_number.clone()
            }
        })
        .collect();
    let mut rows: Vec<Value> = rows_slice.into_iter().map(|e| e.row).collect();
    drop(cache);

    if hydrate_compliance && is_doc_view && s_data.tqms_client.base_url_key().is_some() {
        let missing_plates: Vec<String> = tqms_plates
            .iter()
            .filter(|p| !p.trim().is_empty())
            .filter(|plate| {
                crate::tqms_integration::get_cached_documents_for_plate(&s_data, plate).is_none()
            })
            .cloned()
            .collect();

        if !missing_plates.is_empty() {
            let hydrated_map =
                crate::tqms_integration::hydrate_vehicle_compliance_and_documents_batch(
                    &s_data,
                    &missing_plates,
                )
                .await;
            if !hydrated_map.is_empty() {
                for (row, query_plate) in rows.iter_mut().zip(tqms_plates.iter()) {
                    let display_plate = row["vehicleNumber"].as_str().unwrap_or("").to_string();
                    let fresh = hydrated_map
                        .get(query_plate)
                        .or_else(|| hydrated_map.get(&display_plate));
                    if let Some(fresh) = fresh {
                        let merged = row["compliance"]
                            .clone()
                            .pipe_merge_sections(&fresh.compliance);
                        let (exp_str, exp_date, comp_st) =
                            crate::tqms_integration::extract_compliance_expiry_and_status(
                                &merged,
                                &view_lower,
                                today,
                            );
                        let ov = exp_date
                            .and_then(|exp| {
                                let d = today.signed_duration_since(exp).num_days();
                                (d > 0).then_some(d)
                            })
                            .unwrap_or(0);
                        if let Some(obj) = row.as_object_mut() {
                            obj.insert("compliance".to_string(), merged);
                            if include_documents {
                                if let Some(ref docs) = fresh.documents {
                                    obj.insert("vehicleDocuments".to_string(), docs.clone());
                                }
                            }
                            obj.insert("complianceHydrated".to_string(), Value::Bool(true));
                            if !exp_str.is_empty()
                                || obj
                                    .get("expiryDate")
                                    .and_then(Value::as_str)
                                    .is_none_or(|s| s.is_empty())
                            {
                                obj.insert("expiryDate".to_string(), Value::String(exp_str));
                                obj.insert(
                                    "complianceStatus".to_string(),
                                    Value::String(comp_st.to_string()),
                                );
                                obj.insert("overdueDays".to_string(), json!(ov));
                            }
                        }
                    }
                }
                let updated_comp_ver = crate::tqms_integration::compliance_cache_version().to_string();
                etag = make_etag(&[
                    "vehicles/compliance/arrears/v4",
                    &ver_fp,
                    &updated_comp_ver,
                    &today_str,
                    &format!("{tenant_ctx:?}"),
                    &qfp,
                ]);
            }
        }
    }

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

trait MergeComplianceSectionsExt {
    fn pipe_merge_sections(self, incoming: &Value) -> Value;
}

impl MergeComplianceSectionsExt for Value {
    fn pipe_merge_sections(mut self, incoming: &Value) -> Value {
        if let (Some(dst_root), Some(src_root)) = (self.as_object_mut(), incoming.as_object()) {
            for sec in ["insurance", "bluebook", "checkPass", "routePermit"] {
                if let Some(src_sec) = src_root.get(sec).and_then(Value::as_object) {
                    let dst_sec = dst_root
                        .entry(sec.to_string())
                        .or_insert_with(|| Value::Object(serde_json::Map::new()));
                    if let Some(dst_map) = dst_sec.as_object_mut() {
                        for (k, v) in src_sec {
                            if !v.is_null() && !v.as_str().is_some_and(|s| s.trim().is_empty()) {
                                dst_map.insert(k.clone(), v.clone());
                            }
                        }
                    }
                }
            }
        }
        self
    }
}

// =========================================================================
// 4.7B GET /api/v1/bills/by-vehicle & GET /api/v1/billing-rules/active
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BillsByVehicleQuery {
    #[serde(alias = "vehicle_number")]
    pub vehicle_number: Option<String>,
    #[serde(alias = "vehicle_id")]
    pub vehicle_id: Option<String>,
    #[serde(alias = "alt_vehicle_numbers")]
    pub alt_vehicle_numbers: Option<String>,
    #[serde(alias = "alt_vehicle_ids")]
    pub alt_vehicle_ids: Option<String>,
    pub limit: Option<usize>,
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
}

fn push_comma_tokens(raw: Option<&str>, out: &mut Vec<String>) {
    let Some(s) = raw else {
        return;
    };
    for part in s.split(',') {
        let trimmed = part.trim();
        if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
}

fn bill_sort_timestamp(res: &DatabaseResource) -> (String, String, i32) {
    let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
    let pay_d = s_field(inner, &["paymentDate", "payment_date", "paidAt"]);
    let bill_d = s_field(inner, &["billingDate", "billing_date", "createdAt"]);
    (pay_d, bill_d, res.id.unwrap_or(0))
}

pub async fn bills_by_vehicle_handler(
    req: HttpRequest,
    query: web::Query<BillsByVehicleQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::BillResource).await {
        return denied;
    }

    let q = query.into_inner();
    let mut vehicle_numbers: Vec<String> = Vec::new();
    push_comma_tokens(q.vehicle_number.as_deref(), &mut vehicle_numbers);
    push_comma_tokens(q.alt_vehicle_numbers.as_deref(), &mut vehicle_numbers);

    let mut vehicle_ids: Vec<String> = Vec::new();
    push_comma_tokens(q.vehicle_id.as_deref(), &mut vehicle_ids);
    push_comma_tokens(q.alt_vehicle_ids.as_deref(), &mut vehicle_ids);

    if vehicle_numbers.is_empty() && vehicle_ids.is_empty() {
        return HttpResponse::BadRequest().json(json!({
            "error": "At least one of vehicleNumber or vehicleId is required"
        }));
    }

    ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::BillResource,
        ResourceName::VehicleResource,
        ResourceName::VehicleHistoryResource,
    ]);
    let etag = make_etag(&[
        "bills/by-vehicle/v4",
        &ver_fp,
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if if_none_match_matches(&req, &etag) {
        return json_response_with_etag(&req, &etag, &Value::Null);
    }

    let push_vid = |set: &mut HashSet<String>, raw: &str| -> bool {
        let n = narayani_core::normalize_ascii_digits(raw.trim());
        !n.is_empty() && set.insert(n)
    };
    let push_plate = |set: &mut HashSet<String>, raw: &str| -> bool {
        let ascii = narayani_core::normalize_ascii_digits(raw.trim());
        if ascii.is_empty() {
            return false;
        }
        let mut changed = false;
        if let Some(norm) = normalize_vehicle_number(&ascii) {
            changed |= set.insert(norm);
        }
        if let Some(canon) = canonical_normalized_key(&ascii) {
            changed |= set.insert(canon);
        }
        changed
    };

    let derived = cache.derived();
    let history_refs: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default();

    let mut target_plates: HashSet<String> = HashSet::new();
    let mut target_vids: HashSet<String> = HashSet::new();
    let mut target_db_ids: HashSet<i32> = HashSet::new();
    for num in &vehicle_numbers {
        push_plate(&mut target_plates, num);
        if let Some(resolved) = derived.vehicle_aliases.resolve(None, Some(num)) {
            if let Some(id) = resolved.target.db_id {
                target_db_ids.insert(id);
            }
            for p in &resolved.target.previous_vehicle_numbers {
                push_plate(&mut target_plates, p);
            }
            if !resolved.target.vehicle_number.is_empty() {
                push_plate(&mut target_plates, &resolved.target.vehicle_number);
            }
            for v in &resolved.target.previous_vehicle_ids {
                push_vid(&mut target_vids, v);
            }
            if !resolved.target.vehicle_id.is_empty() {
                push_vid(&mut target_vids, &resolved.target.vehicle_id);
            }
        }
    }
    for vid in &vehicle_ids {
        push_vid(&mut target_vids, vid);
        if let Some(resolved) = derived.vehicle_aliases.resolve(Some(vid), None) {
            if let Some(id) = resolved.target.db_id {
                target_db_ids.insert(id);
            }
            for p in &resolved.target.previous_vehicle_numbers {
                push_plate(&mut target_plates, p);
            }
            if !resolved.target.vehicle_number.is_empty() {
                push_plate(&mut target_plates, &resolved.target.vehicle_number);
            }
            for v in &resolved.target.previous_vehicle_ids {
                push_vid(&mut target_vids, v);
            }
            if !resolved.target.vehicle_id.is_empty() {
                push_vid(&mut target_vids, &resolved.target.vehicle_id);
            }
        }
    }
    for token in vehicle_numbers.iter().chain(vehicle_ids.iter()) {
        let exp = narayani_vehicle_history::VehicleSearchExpansion::from_histories(
            history_refs.iter().copied(),
            token,
        );
        target_db_ids.extend(exp.matched_db_ids);
        for vid in exp.matched_vehicle_ids {
            push_vid(&mut target_vids, &vid);
        }
        for norm in exp.matched_norm_numbers {
            push_plate(&mut target_plates, &norm);
        }
        for canon in exp.matched_canonical_norms {
            target_plates.insert(canon);
        }
    }

    // Single pass over scoped VehicleResource rows to gather sibling plates / VehicleIds without
    // mixing database primary keys (`res.id`) into TQMS `VehicleId` sets.
    for res in cache
        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(res) {
            continue;
        }
        let mut row_vids = Vec::new();
        let mut row_plates = Vec::new();
        if let Some(inner) = res.inner_content.as_ref() {
            for k in ["VehicleId", "vehicleId", "tqmsVehicleId"] {
                if let Some(v) = extract_string_or_int(inner.get(k)) {
                    let n = narayani_core::normalize_ascii_digits(v.trim());
                    if !n.is_empty() {
                        row_vids.push(n);
                    }
                }
            }
            for k in [
                "VehicleNumber",
                "vehicleNumber",
                "NormalizedVehicleNumber",
                "normalizedVehicleNumber",
            ] {
                if let Some(s) = inner.get(k).and_then(Value::as_str) {
                    let t = s.trim();
                    if !t.is_empty() {
                        row_plates.push(t.to_string());
                    }
                }
            }
        }
        let hit = res.id.is_some_and(|id| target_db_ids.contains(&id))
            || row_vids.iter().any(|v| target_vids.contains(v))
            || row_plates.iter().any(|p| {
                let ascii = narayani_core::normalize_ascii_digits(p.trim());
                normalize_vehicle_number(&ascii).is_some_and(|n| target_plates.contains(&n))
                    || canonical_normalized_key(&ascii)
                        .is_some_and(|c| target_plates.contains(&c))
            });
        if hit {
            if let Some(id) = res.id {
                target_db_ids.insert(id);
            }
            for v in row_vids {
                push_vid(&mut target_vids, &v);
            }
            for p in row_plates {
                push_plate(&mut target_plates, &p);
            }
        }
    }

    let bill_matches_plate = |raw: &str| -> bool {
        let ascii = narayani_core::normalize_ascii_digits(raw.trim());
        !ascii.is_empty()
            && (normalize_vehicle_number(&ascii).is_some_and(|n| target_plates.contains(&n))
                || canonical_normalized_key(&ascii).is_some_and(|c| target_plates.contains(&c)))
    };

    let mut deduped: HashMap<i32, DatabaseResource> = HashMap::new();
    let mut fallback_unkeyed: Vec<DatabaseResource> = Vec::new();
    for bill in cache
        .read_all_scoped(ResourceName::BillResource, &tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(bill) {
            continue;
        }
        let Some(inner) = bill.inner_content.as_ref() else {
            continue;
        };
        // Include ALL valid and invalid/cancelled/voided/deleted/amended/rolled-back bills
        let (b_vid_opt, b_vnum_opt) = narayani_core::extract_bill_vehicle(inner);
        let veh_obj = inner.get("vehicle");
        let vid_matched = b_vid_opt.as_deref().is_some_and(|v| {
            let norm = narayani_core::normalize_ascii_digits(v.trim());
            target_vids.contains(&norm)
                || norm
                    .parse::<i32>()
                    .is_ok_and(|db_id| target_db_ids.contains(&db_id))
        }) || veh_obj
            .and_then(|v| extract_string_or_int(v.get("tqmsVehicleId")))
            .or_else(|| extract_string_or_int(inner.get("tqmsVehicleId")))
            .or_else(|| extract_string_or_int(inner.get("VehicleId")))
            .is_some_and(|v| target_vids.contains(&narayani_core::normalize_ascii_digits(v.trim())))
            || veh_obj
                .and_then(|v| extract_string_or_int(v.get("dbId")))
                .or_else(|| extract_string_or_int(inner.get("vehicleDbId")))
                .and_then(|v| narayani_core::normalize_ascii_digits(v.trim()).parse::<i32>().ok())
                .is_some_and(|db_id| target_db_ids.contains(&db_id));

        let num_matched = b_vnum_opt.is_some_and(bill_matches_plate)
            || veh_obj
                .and_then(|v| {
                    v.get("normalizedVehicleNumber")
                        .or_else(|| v.get("NormalizedVehicleNumber"))
                        .and_then(Value::as_str)
                })
                .is_some_and(bill_matches_plate)
            || inner
                .get("normalizedVehicleNumber")
                .or_else(|| inner.get("NormalizedVehicleNumber"))
                .or_else(|| inner.get("VehicleNumber"))
                .and_then(Value::as_str)
                .is_some_and(bill_matches_plate);

        if !(vid_matched || num_matched) {
            continue;
        }
        if let Some(bid) = bill.id {
            deduped.entry(bid).or_insert_with(|| bill.clone());
        } else {
            fallback_unkeyed.push(bill.clone());
        }
    }

    let mut matched: Vec<DatabaseResource> = deduped.into_values().chain(fallback_unkeyed).collect();
    matched.sort_by(|a, b| bill_sort_timestamp(b).cmp(&bill_sort_timestamp(a)));

    let total = matched.len();
    if let Some(lim) = q.limit {
        matched.truncate(lim.max(1));
    }

    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());
    let enrich_bill_item = |bill: &DatabaseResource| -> Value {
        let mut val = serde_json::to_value(bill).unwrap_or(Value::Null);
        if let (Some(inner), Some(obj)) = (bill.inner_content.as_ref(), val.as_object_mut()) {
            let (b_vid_opt, b_vnum_opt) = narayani_core::extract_bill_vehicle(inner);
            let hist_vnum = b_vnum_opt.unwrap_or("");
            let curr_vnum = latest_plate_index
                .resolve_latest_vehicle_number(
                    None,
                    b_vid_opt.as_deref(),
                    (!hist_vnum.is_empty()).then_some(hist_vnum),
                )
                .unwrap_or(hist_vnum)
                .to_string();
            let raw_vt = narayani_core::extract_bill_vehicle_type(inner).unwrap_or_default();
            let (billing_cat, tqms_vt) =
                derived.resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &raw_vt);
            obj.insert("currentVehicleNumber".to_string(), Value::String(curr_vnum));
            obj.insert("billingCategory".to_string(), Value::String(billing_cat));
            obj.insert("tqmsVehicleType".to_string(), Value::String(tqms_vt));
        }
        val
    };

    let payload = if q.page.is_some() || q.page_size.is_some() {
        let page = q.page.unwrap_or(1);
        let page_size = q.page_size.unwrap_or(25).clamp(1, 200);
        let (slice, pagination) = paginate(&matched, page, page_size, 200);
        let items: Vec<Value> = slice.iter().map(enrich_bill_item).collect();
        json!({
            "items": items,
            "total": total,
            "page": pagination.page,
            "pageSize": pagination.page_size,
            "totalPages": pagination.total_pages,
            "matchedBy": {
                "vehicleNumbers": vehicle_numbers,
                "vehicleIds": vehicle_ids,
            }
        })
    } else {
        let items: Vec<Value> = matched.iter().map(enrich_bill_item).collect();
        json!({
            "items": items,
            "total": total,
            "matchedBy": {
                "vehicleNumbers": vehicle_numbers,
                "vehicleIds": vehicle_ids,
            }
        })
    };
    json_response_with_etag(&req, &etag, &payload)
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ActiveBillingRulesQuery {
    #[serde(alias = "fiscal_year")]
    pub fiscal_year: Option<String>,
    #[serde(alias = "resource_type")]
    pub resource_type: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    #[serde(alias = "include_inactive")]
    pub include_inactive: Option<bool>,
}

pub async fn active_billing_rules_handler(
    req: HttpRequest,
    query: web::Query<ActiveBillingRulesQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) =
        enforce_read_resource(&req, &s_data, ResourceName::BillingRuleResource).await
    {
        return denied;
    }

    ensure_cache_buckets_loaded(
        &s_data,
        &[ResourceName::BillingRuleResource, ResourceName::SettingResource],
    )
    .await;

    let q = query.into_inner();
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let qfp = query_fingerprint(&req);
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::BillingRuleResource,
        ResourceName::SettingResource,
    ]);
    let etag = make_etag(&[
        "billing-rules/active",
        &ver_fp,
        &format!("{tenant_ctx:?}"),
        &qfp,
    ]);
    if crate::http_cache::if_none_match_matches(&req, &etag) {
        return crate::http_cache::json_response_with_cache_control(
            &req,
            &etag,
            "private, max-age=60, must-revalidate",
            &Value::Null,
        );
    }

    let settings = cache.cached_settings_for_tenant(&tenant_ctx);
    let current_start = current_bs_fiscal_year_start_year();
    let fy_selector = generate_fiscal_year_selector(&settings.fiscal_year.selector, current_start);
    let requested_fy = q
        .fiscal_year
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(canonical_fiscal_year_short);
    let active_fy_canon = requested_fy
        .clone()
        .unwrap_or_else(|| canonical_fiscal_year_short(&fy_selector.current_fiscal_year));
    let fy_filter_active = q
        .fiscal_year
        .as_deref()
        .is_none_or(|s| !s.trim().eq_ignore_ascii_case("all"));
    let include_inactive = q.include_inactive.unwrap_or(false);
    let rtype_filter = q
        .resource_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(str::to_ascii_uppercase);

    let mut items: Vec<DatabaseResource> = cache
        .read_all_scoped(ResourceName::BillingRuleResource, &tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|r| is_non_null_tombstone(r))
        .filter(|r| {
            let Some(inner) = r.inner_content.as_ref() else {
                return false;
            };
            if !include_inactive {
                let st = s_field(inner, &["status", "Status"]);
                if !st.is_empty() && !st.eq_ignore_ascii_case("ACTIVE") {
                    return false;
                }
            }
            if let Some(ref rt) = rtype_filter {
                let r_type = s_field(inner, &["resourceType", "resource_type"]).to_ascii_uppercase();
                if r_type != *rt {
                    return false;
                }
            }
            if fy_filter_active {
                let rule_fy = s_field(
                    inner,
                    &["fiscalYear", "fiscal_year", "fiscalYearId", "fiscal_year_id"],
                );
                if !rule_fy.is_empty() && canonical_fiscal_year_short(&rule_fy) != active_fy_canon {
                    return false;
                }
            }
            true
        })
        .cloned()
        .collect();

    items.sort_by_key(|r| {
        let order = r
            .inner_content
            .as_ref()
            .and_then(|i| i.get("displayOrder").and_then(Value::as_i64))
            .unwrap_or(i64::MAX);
        (order, r.id.unwrap_or(i32::MAX))
    });

    let payload = json!({
        "fiscalYear": active_fy_canon,
        "total": items.len(),
        "items": items,
    });
    crate::http_cache::json_response_with_cache_control(
        &req,
        &etag,
        "private, max-age=60, must-revalidate",
        &payload,
    )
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
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let users = ensure_user_directory_loaded(&s_data).await;
    let action_logs_24h = crate::log::recent_action_logs_24h_count();
    let (action_logs_total, last_action_at) = crate::log::get_async_action_logger().store_summary();
    let audit_24h = crate::audit::recent_audit_entries_24h_count();
    let (audit_total, last_audit_at) = crate::audit::global_audit_logger().store_summary();

    let cache = s_data.cache.read().await;
    let derived = cache.derived();
    let ver_fp = cache.resources_version_fingerprint(&[
        ResourceName::BranchResource,
        ResourceName::VehicleResource,
        ResourceName::BillResource,
        ResourceName::SettingResource,
    ]);
    let etag = make_etag(&[
        "platform/overview/v2",
        &ver_fp,
        &cache.user_version().to_string(),
        &action_logs_total.to_string(),
        &audit_total.to_string(),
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
            let mut seen_slugs: HashSet<String> = HashSet::new();
            for b in branches {
                let slug = normalize_tenant_slug(&b);
                if !slug.is_empty() && seen_slugs.insert(slug.clone()) {
                    *users_by_tenant.entry(slug).or_insert(0) += 1;
                }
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
        let slug = extract_sangh_branch_from_resource(v)
            .and_then(|s| primary_sangh_branch(&s))
            .map(|b| normalize_tenant_slug(&b))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unassigned".to_string());
        *vehicles_by_tenant.entry(slug).or_insert(0) += 1;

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
        if is_receipt_cancelled_status(&r.status) {
            continue;
        }
        let slug = primary_sangh_branch(&r.sangh_branch)
            .map(|b| normalize_tenant_slug(&b))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unassigned".to_string());
        let entry = bills_by_tenant.entry(slug).or_insert((0, 0.0));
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
        let slug = extract_sangh_branch_from_resource(b)
            .and_then(|s| primary_sangh_branch(&s))
            .map(|t| normalize_tenant_slug(&t))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unassigned".to_string());
        *branches_by_tenant.entry(slug).or_insert(0) += 1;
    }

    let kb = &derived.known_branches;
    let tenant_summaries: Vec<Value> = kb
        .ordered_tenants
        .iter()
        .map(|slug| {
            let display_name = kb
                .tenant_display_by_slug
                .get(slug)
                .map(String::as_str)
                .unwrap_or(slug.as_str());
            let (bill_count, bill_amount) = bills_by_tenant.get(slug).copied().unwrap_or((0, 0.0));
            json!({
                "sanghBranch": display_name,
                "branchesCount": branches_by_tenant.get(slug).copied().unwrap_or(0),
                "vehiclesCount": vehicles_by_tenant.get(slug).copied().unwrap_or(0),
                "billsCount": bill_count,
                "collectionAmount": round2(bill_amount),
                "usersCount": users_by_tenant.get(slug).copied().unwrap_or(0),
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

    let payload = json!({
        "tenantBranches": {
            "totalTenants": kb.ordered_tenants.len(),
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
    async fn non_generic_routes_use_latest_history_vehicle_number_while_generic_read_stays_raw() {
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
                    web::scope("/api/v1/bills")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(bills_list_handler))
                        .route("/by-vehicle", web::get().to(bills_by_vehicle_handler)),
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

        // 2. Other non-generic dedicated routes ALSO resolve and show latest vehicleNumber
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
        assert!(vlist_nums.contains(&"Province-5-01-GA-9990".to_string()));
        assert!(!vlist_nums.contains(&"RA-9-GA-9990".to_string()));

        for q_str in ["Province-5-01-GA-9990", "RA-9-GA-9990"] {
            let vsearch: Value = actix_test::read_body_json(
                actix_test::call_service(
                    &app,
                    actix_test::TestRequest::get()
                        .uri(&format!("/api/v1/vehicles/list?search={q_str}&page=1&pageSize=20"))
                        .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                        .to_request(),
                )
                .await,
            )
            .await;
            assert_eq!(vsearch["total"], 1, "vehicles/list search={q_str}");
            assert_eq!(vsearch["rows"][0]["vehicleNumber"], "Province-5-01-GA-9990");
        }

        let owners: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/owners?search=Province-5-01-GA-9990")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        let owner_plates: Vec<String> = owners["rows"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|r| r["vehicles"].as_array().unwrap().clone())
            .filter_map(|v| v["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(owner_plates.contains(&"Province-5-01-GA-9990".to_string()));
        assert!(!owner_plates.contains(&"RA-9-GA-9990".to_string()));

        let arrears: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/compliance/arrears?view=insurance&hydrateCompliance=false&search=RA-9-GA-9990")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(arrears["total"], 1);
        assert_eq!(arrears["rows"][0]["vehicleNumber"], "Province-5-01-GA-9990");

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

        let blist_search: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/bills/list?fiscalYear=2083/84&search=Province-5-01-GA-9990")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(blist_search["total"], 2);
        assert!(blist_search["rows"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["vehicleNumber"] == "RA-9-GA-9990"));

        let by_vehicle: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/bills/by-vehicle?vehicleNumber=RA-9-GA-9990&vehicleId=34482")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(
            by_vehicle["items"][0]["inner_content"]["vehicle"]["vehicleNumber"],
            "RA-9-GA-9990"
        );

        let ov: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        let ov_plates: Vec<String> = ov["recentBillings"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(ov_plates.contains(&"RA-9-GA-9990".to_string()));
        assert!(!ov_plates.contains(&"Province-5-01-GA-9990".to_string()));

        // Generic /api/v1/read/VehicleResource/all STILL returns raw unchanged stored data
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

    #[actix_web::test]
    async fn test_backend_optimizations_bootstrap_etags_arrears_by_vehicle_and_active_rules() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;
            // Enrich branch 1 & add duplicate LB branch (id=11) + BillingEntityResource
            cache.write(
                ResourceName::BranchResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(json!({
                        "id": "1",
                        "code": "MAIN",
                        "name": "Main Branch",
                        "status": "ACTIVE",
                        "address": "Bharatpur-10",
                        "phone": "056-500001",
                        "contactPerson": "Branch Lead",
                        "billingEntityIds": [1],
                        "allowManualReceiptAmountOverride": true,
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                11,
                DatabaseResource {
                    id: Some(11),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(json!({
                        "id": "11",
                        "code": "MAIN",
                        "name": "Main Branch",
                        "status": "ACTIVE",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillingEntityResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(json!({
                        "name": "Narayani Sangh",
                        "nameNepali": "नारायणी यातायात संघ",
                        "officeAddress": "Narayangadh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Seed dedicated compliance vehicle for isolated arrears assertion
            cache.write(
                ResourceName::VehicleResource,
                299,
                DatabaseResource {
                    id: Some(299),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "49991",
                        "VehicleNumber": "TEST-99-KA-9991",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Compliance Owner", "Type": "Main Owner", "Phone": "9800000099" }],
                        "Compliance": {
                            "Insurance": {
                                "StartBs": "2076-01-01",
                                "ExpiryAd": "2020-01-01",
                                "Company": "Test Insurance"
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Seed > 16 distinct vehicle types to test top-15 + Other trimming
            for i in 0..17 {
                cache.write(
                    ResourceName::VehicleResource,
                    200 + i,
                    DatabaseResource {
                        id: Some(200 + i),
                        resource_name: Some(ResourceName::VehicleResource),
                        inner_content: Some(json!({
                            "VehicleId": (40000 + i).to_string(),
                            "VehicleNumber": format!("NA-01-KA-{:04}", 2000 + i),
                            "VehicleType": format!("Type-{i:02}"),
                            "sanghBranch": "Loadboard sthaniya",
                            "Registration": { "Status": "ACTIVE" },
                            "Owners": [{ "Name": "Test Owner", "Type": "Main Owner", "Phone": "9800000000" }]
                        })),
                        external_content: None,
                        sangh_branch: Some("Loadboard sthaniya".into()),
                    },
                );
            }

            // Seed BillingRules: 1 active 2083/84, 1 inactive 2083/84, 1 active 2080/81
            cache.write(
                ResourceName::BillingRuleResource,
                50,
                DatabaseResource {
                    id: Some(50),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "name": "Active 2083 Rule",
                        "status": "ACTIVE",
                        "fiscalYear": "2083/84",
                        "resourceType": "FEE_RULE",
                        "displayOrder": 2
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                51,
                DatabaseResource {
                    id: Some(51),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "name": "Inactive 2083 Rule",
                        "status": "INACTIVE",
                        "fiscalYear": "2083/84",
                        "resourceType": "FEE_RULE",
                        "displayOrder": 3
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                52,
                DatabaseResource {
                    id: Some(52),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "name": "Old 2080 Rule",
                        "status": "ACTIVE",
                        "fiscalYear": "2080/81",
                        "resourceType": "FEE_RULE",
                        "displayOrder": 1
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
        }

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
                    web::scope("/api/v1/bills")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(bills_list_handler))
                        .route("/by-vehicle", web::get().to(bills_by_vehicle_handler)),
                )
                .service(
                    web::scope("/api/v1/billing-rules")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/active", web::get().to(active_billing_rules_handler)),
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
                    web::scope("/api/v1/vehicles")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route(
                            "/compliance/arrears",
                            web::get().to(vehicles_compliance_arrears_handler),
                        ),
                ),
        )
        .await;

        // 1. Bootstrap returns deduplicated enriched branch & billingEntities & reconciled user.branchId
        let boot_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(boot_resp.status(), StatusCode::OK);
        let boot_etag = boot_resp
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let boot: Value = actix_test::read_body_json(boot_resp).await;
        assert_eq!(boot["branches"].as_array().unwrap().len(), 1);
        assert_eq!(boot["branches"][0]["id"], "1");
        assert_eq!(boot["branches"][0]["address"], "Bharatpur-10");
        assert_eq!(boot["branches"][0]["contactPerson"], "Branch Lead");
        assert_eq!(boot["branches"][0]["allowManualReceiptAmountOverride"], true);
        assert_eq!(boot["branches"][0]["billingEntityIds"], json!(["1"]));
        assert_eq!(boot["billingEntities"].as_array().unwrap().len(), 1);
        assert_eq!(boot["billingEntities"][0]["name"], "Narayani Sangh");
        assert_eq!(boot["user"]["branchId"], "1");

        // Write an AuditTrailResource -> must NOT invalidate bootstrap/overview/members ETags!
        {
            s_data.cache.write().await.write(
                ResourceName::AuditTrailResource,
                900,
                DatabaseResource {
                    id: Some(900),
                    resource_name: Some(ResourceName::AuditTrailResource),
                    inner_content: Some(json!({ "action": "READ" })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        let boot_304 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .insert_header((header::IF_NONE_MATCH, boot_etag.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(boot_304.status(), StatusCode::NOT_MODIFIED);

        // 2. Dashboard overview ETag 304 after audit write + top-15 vehicleBreakdown trimming vs fullBreakdown
        let ov_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(ov_resp.status(), StatusCode::OK);
        let ov_etag = ov_resp
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let ov: Value = actix_test::read_body_json(ov_resp).await;
        let vb = ov["vehicleBreakdown"].as_array().unwrap();
        assert_eq!(vb.len(), 16);
        assert_eq!(vb.last().unwrap()["label"], "अन्य");
        assert_eq!(vb.last().unwrap()["isOther"], true);
        assert!(ov["vehicleBreakdownTotalTypes"].as_u64().unwrap() >= 17);

        let ov_full: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/dashboard/overview?fiscalYear=2083/84&fullBreakdown=true")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert!(ov_full["vehicleBreakdown"].as_array().unwrap().len() >= 17);

        {
            s_data.cache.write().await.write(
                ResourceName::ActionLogsResource,
                901,
                DatabaseResource {
                    id: Some(901),
                    resource_name: Some(ResourceName::ActionLogsResource),
                    inner_content: Some(json!({ "action": "READ" })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        let ov_304 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/dashboard/overview?fiscalYear=2083/84")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .insert_header((header::IF_NONE_MATCH, ov_etag.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(ov_304.status(), StatusCode::NOT_MODIFIED);

        // 3. Members counts & list deterministic 304
        for uri in [
            "/api/v1/members/counts?fiscalYear=2083/84",
            "/api/v1/members/list?tab=all&fiscalYear=2083/84&page=1&pageSize=10",
        ] {
            let r1 = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(uri)
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(r1.status(), StatusCode::OK);
            let etag = r1.headers().get(header::ETAG).unwrap().to_str().unwrap().to_string();
            let r2 = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(uri)
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .insert_header((header::IF_NONE_MATCH, etag.as_str()))
                    .to_request(),
            )
            .await;
            assert_eq!(r2.status(), StatusCode::NOT_MODIFIED);
        }

        // 4. bills/list includeFilterOptions=false & bills/by-vehicle deduplication
        let blist_no_opts: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/bills/list?fiscalYear=2083/84&includeFilterOptions=false")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert!(blist_no_opts.get("filterOptions").is_none());

        let by_v_bad = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/by-vehicle")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(by_v_bad.status(), StatusCode::BAD_REQUEST);

        let by_v_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/by-vehicle?vehicleNumber=RA-9-GA-9990&vehicleId=34482")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(by_v_resp.status(), StatusCode::OK);
        let by_v: Value = actix_test::read_body_json(by_v_resp).await;
        assert_eq!(by_v["total"], 2);
        assert_eq!(by_v["items"].as_array().unwrap().len(), 2);
        assert_eq!(by_v["items"][0]["inner_content"]["receiptNumber"], "MAIN.300");

        // 5. Compliance arrears returns embedded compliance + complianceHydrated + sortBy
        let arrears: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/compliance/arrears?view=insurance&search=TEST-99-KA-9991&sortBy=vehicleNumber&sortOrder=asc&hydrateCompliance=false")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(arrears["rows"][0]["key"], "49991");
        assert!(arrears["rows"][0]["compliance"].is_object());
        assert_eq!(arrears["rows"][0]["complianceHydrated"], true);
        assert_eq!(arrears["rows"][0]["compliance"]["insurance"]["ExpiryAd"], "2020-01-01");
        assert_eq!(arrears["rows"][0]["compliance"]["insurance"]["Company"], "Test Insurance");

        // 6. billing-rules/active scopes by fiscalYear + status=ACTIVE and emits max-age=60, must-revalidate
        let rules_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/billing-rules/active?fiscalYear=2083/84&resourceType=FEE_RULE")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(rules_resp.status(), StatusCode::OK);
        assert_eq!(
            rules_resp.headers().get(header::CACHE_CONTROL).unwrap().to_str().unwrap(),
            "private, max-age=60, must-revalidate"
        );
        let rules_body: Value = actix_test::read_body_json(rules_resp).await;
        assert_eq!(rules_body["total"], 1);
        assert_eq!(rules_body["items"][0]["inner_content"]["name"], "Active 2083 Rule");
    }

    #[actix_web::test]
    async fn test_members_list_displaced_tag_on_all_and_displaced_tabs_within_tenant_scope() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;
            // Member + blacklisted + displaced vehicle (matches live State-2-H1-OO-4545 case)
            cache.write(
                ResourceName::VehicleResource,
                10957,
                DatabaseResource {
                    id: Some(10957),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "36099",
                        "VehicleNumber": "State-2-H1-OO-4545",
                        "NormalizedVehicleNumber": "State-2-H1-OO-4545",
                        "VehicleType": "20 chakkey truck malbahak",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "DEREGISTERED" },
                        "isBlacklisted": true,
                        "Owners": [{ "Name": "aashika dhakal", "Phone": "9826680398", "Address": "Gandaki Province (P4), Tanahun, 0," }],
                        "metadata": {
                            "tags": ["blacklisted", "displaced"],
                            "isDisplaced": true,
                            "displacedAt": "2026-12-05T15:53:48.094Z",
                            "displacedReason": "qwerty"
                        }
                    })),
                    external_content: Some(json!({ "createdTime": "2026-12-01T06:43:42Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            // Non-member displaced vehicle in same tenant scope (like id=8785 / VehicleId=36064)
            cache.write(
                ResourceName::VehicleResource,
                8785,
                DatabaseResource {
                    id: Some(8785),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "36064",
                        "VehicleNumber": "Ga Pra-12-12-GHA-1223",
                        "NormalizedVehicleNumber": "Ga Pra-12-12-GHA-1223",
                        "VehicleType": "Bus 27 seater ",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "isBlacklisted": false,
                        "Owners": [{ "Name": "neeeeva", "Phone": "9856300000", "Address": "Pradesh 3" }],
                        "metadata": {
                            "tags": ["displaced"],
                            "isDisplaced": true,
                            "displacedAt": "2026-12-02T12:01:06.641Z",
                            "displacedReason": "qwerty"
                        }
                    })),
                    external_content: Some(json!({ "createdTime": "2026-12-01T06:43:42Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            // Displaced vehicle belonging to a DIFFERENT tenant/branch — must be excluded from caller scope
            cache.write(
                ResourceName::VehicleResource,
                99901,
                DatabaseResource {
                    id: Some(99901),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "99901",
                        "VehicleNumber": "BA-99-KA-9901",
                        "VehicleType": "Truck",
                        "sanghBranch": "One Time Sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Other Branch Owner", "Phone": "9800000099", "Address": "Other" }],
                        "metadata": {
                            "tags": ["displaced"],
                            "isDisplaced": true
                        }
                    })),
                    external_content: Some(json!({ "createdTime": "2026-12-01T06:43:42Z" })),
                    sangh_branch: Some("One Time Sthaniya".into()),
                },
            );
            // Membership bill so State-2-H1-OO-4545 is a member in tab=all
            cache.write(
                ResourceName::BillResource,
                399,
                DatabaseResource {
                    id: Some(399),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.399",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-30",
                        "paidAt": "2026-11-30T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "36099", "vehicleNumber": "State-2-H1-OO-4545", "vehicleType": "20 chakkey truck malbahak" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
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
                    web::scope("/api/v1/dashboard")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/overview", web::get().to(dashboard_overview_handler)),
                ),
        )
        .await;

        // 1. tab=all&search=State-2-H1-OO-4545 returns isDisplaced=true, isBlacklisted=true, status=BLACKLISTED
        let all_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&search=State-2-H1-OO-4545")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(all_resp.status(), StatusCode::OK);
        let all_body: Value = actix_test::read_body_json(all_resp).await;
        assert_eq!(all_body["total"], 1);
        assert_eq!(all_body["rows"][0]["vehicleNumber"], "State-2-H1-OO-4545");
        assert_eq!(all_body["rows"][0]["isDisplaced"], true);
        assert_eq!(all_body["rows"][0]["isBlacklisted"], true);
        assert_eq!(all_body["rows"][0]["status"], "BLACKLISTED");

        // 2. tab=displaced&fiscalYear=2083-2084 returns displaced vehicles within Loadboard sthaniya scope only
        let disp_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=displaced&fiscalYear=2083-2084&pageSize=50")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(disp_resp.status(), StatusCode::OK);
        let disp_body: Value = actix_test::read_body_json(disp_resp).await;
        let disp_rows = disp_body["rows"].as_array().unwrap();
        let disp_plates: Vec<String> = disp_rows
            .iter()
            .filter_map(|r| r["vehicleNumber"].as_str().map(String::from))
            .collect();
        assert!(disp_plates.contains(&"State-2-H1-OO-4545".to_string()));
        assert!(disp_plates.contains(&"Ga Pra-12-12-GHA-1223".to_string()));
        assert!(!disp_plates.contains(&"BA-99-KA-9901".to_string()));
        for row in disp_rows {
            assert_eq!(row["isDisplaced"], true);
        }

        // 3. /api/v1/members/counts?fiscalYear=2083-2084 matches tab=displaced total within caller tenant scope
        let counts_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/counts?fiscalYear=2083-2084")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(counts_resp.status(), StatusCode::OK);
        let counts_body: Value = actix_test::read_body_json(counts_resp).await;
        assert_eq!(counts_body["counts"]["displaced"], disp_body["total"]);
        assert_eq!(counts_body["counts"]["displaced"], 2);

        // 4. /api/v1/dashboard/overview?fiscalYear=2083-2084 matches counts.displaced and tab=displaced total
        let overview_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/dashboard/overview?fiscalYear=2083-2084")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(overview_resp.status(), StatusCode::OK);
        let overview_body: Value = actix_test::read_body_json(overview_resp).await;
        assert_eq!(overview_body["kpis"]["displacedMembers"], disp_body["total"]);
        assert_eq!(overview_body["kpis"]["displacedMembers"], 2);
    }

    #[actix_web::test]
    async fn test_members_list_maps_vehicle_type_from_vehicle_category_resource_across_tabs() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;

            // Seed tenant-scoped VehicleCategoryResource entries
            cache.write(
                ResourceName::VehicleCategoryResource,
                7,
                DatabaseResource {
                    id: Some(7),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "category_name": "Bus",
                        "vehicle_types": ["20 chakkey truck malbahak"]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleCategoryResource,
                11,
                DatabaseResource {
                    id: Some(11),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "category_name": "Bus",
                        "vehicle_types": ["Container 10 Wheeler 17 Ton"]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleCategoryResource,
                12,
                DatabaseResource {
                    id: Some(12),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "category_name": "Heavy",
                        "vehicle_types": ["FLEXIBLE"]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleCategoryResource,
                10,
                DatabaseResource {
                    id: Some(10),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "category": "tooo",
                        "vehicle_types": ["jkdfrejfjref"]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            // Different tenant's category must NOT apply to Loadboard sthaniya rows
            cache.write(
                ResourceName::VehicleCategoryResource,
                99,
                DatabaseResource {
                    id: Some(99),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "sanghBranch": "One Time Sthaniya",
                        "category_name": "WrongTenant",
                        "vehicle_types": ["Unmapped Type"]
                    })),
                    external_content: None,
                    sangh_branch: Some("One Time Sthaniya".into()),
                },
            );

            // Active member with mapped category "Bus"
            cache.write(
                ResourceName::VehicleResource,
                11675,
                DatabaseResource {
                    id: Some(11675),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "36062",
                        "VehicleNumber": "State-4-E-AA-5699",
                        "VehicleType": "Container 10 Wheeler 17 Ton",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Active Mapped Owner", "Phone": "9800000011" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T10:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                401,
                DatabaseResource {
                    id: Some(401),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.401",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-28",
                        "paidAt": "2026-11-28T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "36062", "vehicleNumber": "State-4-E-AA-5699", "vehicleType": "Container 10 Wheeler 17 Ton" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Displaced member with mapped category "Heavy"
            cache.write(
                ResourceName::VehicleResource,
                11678,
                DatabaseResource {
                    id: Some(11678),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "560",
                        "VehicleNumber": "NA-6-KHA-5702",
                        "VehicleType": "FLEXIBLE",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "akash shrestha", "Phone": "9860838724" }],
                        "metadata": {
                            "tags": ["displaced"],
                            "isDisplaced": true
                        }
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T10:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                402,
                DatabaseResource {
                    id: Some(402),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.402",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-28",
                        "paidAt": "2026-11-28T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "560", "vehicleNumber": "NA-6-KHA-5702", "vehicleType": "FLEXIBLE" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Blacklisted member mapped via "20 chakkey truck malbahak" -> "Bus"
            cache.write(
                ResourceName::VehicleResource,
                10957,
                DatabaseResource {
                    id: Some(10957),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "36099",
                        "VehicleNumber": "State-2-H1-OO-4545",
                        "VehicleType": "20 chakkey truck malbahak",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "DEREGISTERED" },
                        "isBlacklisted": true,
                        "Owners": [{ "Name": "aashika dhakal", "Phone": "9826680398" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T10:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                403,
                DatabaseResource {
                    id: Some(403),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.403",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-28",
                        "paidAt": "2026-11-28T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "36099", "vehicleNumber": "State-2-H1-OO-4545", "vehicleType": "20 chakkey truck malbahak" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Legacy `category` field ("tooo") and unmapped type fallback (ignores other-tenant category)
            cache.write(
                ResourceName::VehicleResource,
                11680,
                DatabaseResource {
                    id: Some(11680),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "36070",
                        "VehicleNumber": "BA-10-KA-1111",
                        "VehicleType": "jkdfrejfjref",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Legacy Cat Owner", "Phone": "9800000022" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T10:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                404,
                DatabaseResource {
                    id: Some(404),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.404",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-28",
                        "paidAt": "2026-11-28T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "36070", "vehicleNumber": "BA-10-KA-1111", "vehicleType": "jkdfrejfjref" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                11681,
                DatabaseResource {
                    id: Some(11681),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "36071",
                        "VehicleNumber": "BA-10-KA-2222",
                        "VehicleType": "Unmapped Type",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Unmapped Owner", "Phone": "9800000033" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-28T10:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                405,
                DatabaseResource {
                    id: Some(405),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.405",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": "2026-11-28",
                        "paidAt": "2026-11-28T10:00:00Z",
                        "total": 500.0,
                        "vehicle": { "id": "36071", "vehicleNumber": "BA-10-KA-2222", "vehicleType": "Unmapped Type" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता नविकरण शूल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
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
                    web::scope("/api/v1/dashboard")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/overview", web::get().to(dashboard_overview_handler)),
                ),
        )
        .await;

        let find_row = |body: &Value, vid: &str| -> Value {
            body["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["vehicleId"] == vid)
                .cloned()
                .unwrap_or_else(|| panic!("missing row for vehicleId={vid}"))
        };

        // 1. tab=all maps category names and preserves raw tqmsVehicleType
        let all_body: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?fiscalYear=2083-84&pageSize=50")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        let r_active = find_row(&all_body, "36062");
        assert_eq!(r_active["vehicleType"], "Bus");
        assert_eq!(r_active["tqmsVehicleType"], "Container 10 Wheeler 17 Ton");
        let r_disp = find_row(&all_body, "560");
        assert_eq!(r_disp["vehicleType"], "Heavy");
        assert_eq!(r_disp["tqmsVehicleType"], "FLEXIBLE");
        let r_blk = find_row(&all_body, "36099");
        assert_eq!(r_blk["vehicleType"], "Bus");
        assert_eq!(r_blk["tqmsVehicleType"], "20 chakkey truck malbahak");
        let r_legacy = find_row(&all_body, "36070");
        assert_eq!(r_legacy["vehicleType"], "tooo");
        assert_eq!(r_legacy["tqmsVehicleType"], "jkdfrejfjref");
        let r_unmapped = find_row(&all_body, "36071");
        assert_eq!(r_unmapped["vehicleType"], "Unmapped Type");
        assert_eq!(r_unmapped["tqmsVehicleType"], "Unmapped Type");

        // 2. Verify across tab=active, tab=displaced, tab=blacklisted
        let active_body: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?tab=active&fiscalYear=2083-84&pageSize=50")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(find_row(&active_body, "36062")["vehicleType"], "Bus");

        let disp_body: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?tab=displaced&fiscalYear=2083-84&pageSize=50")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(find_row(&disp_body, "560")["vehicleType"], "Heavy");

        let blk_body: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?tab=blacklisted&fiscalYear=2083-84&pageSize=50")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(find_row(&blk_body, "36099")["vehicleType"], "Bus");

        // 3. Search works on both mapped category name ("Bus") and raw TQMS type ("FLEXIBLE")
        let search_cat: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?fiscalYear=2083-84&search=Bus")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(find_row(&search_cat, "36062")["vehicleType"], "Bus");

        let search_raw: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?fiscalYear=2083-84&search=FLEXIBLE")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(find_row(&search_raw, "560")["vehicleType"], "Heavy");
    }

    #[actix_web::test]
    async fn test_members_list_replaces_vehicle_number_from_cache_only_when_valid_bill_exists_preserving_history_priority() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;

            // Case 1: Vehicle with valid PAID bill -> newer cached VehicleResource plate replaces older plate
            cache.write(
                ResourceName::MemberResource,
                5501,
                DatabaseResource {
                    id: Some(5501),
                    resource_name: Some(ResourceName::MemberResource),
                    inner_content: Some(json!({
                        "vehicleId": "55001",
                        "vehicleNumber": "OLD-55001",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-01T00:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                5501,
                DatabaseResource {
                    id: Some(5501),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "55001",
                        "VehicleNumber": "OLD-55001",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Case One Owner", "Phone": "9800055001" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-11-01T00:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                5511,
                DatabaseResource {
                    id: Some(5511),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "55001",
                        "VehicleNumber": "LATEST-CACHE-55001",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Case One Owner", "Phone": "9800055001" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-12-05T00:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                5501,
                DatabaseResource {
                    id: Some(5501),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.5501",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "billingDate": "2026-11-15",
                        "total": 500.0,
                        "vehicle": { "id": "55001", "vehicleNumber": "OLD-55001", "vehicleType": "Truck" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता शुल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Case 2: Displaced vehicle with ONLY a VOID bill (no valid bill) -> must NOT replace with cache currentVehicleNumber
            cache.write(
                ResourceName::VehicleResource,
                5502,
                DatabaseResource {
                    id: Some(5502),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "55002",
                        "VehicleNumber": "ORIG-UNBILLED-55002",
                        "currentVehicleNumber": "SHOULD-NOT-REPLACE-55002",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Case Two Owner", "Phone": "9800055002" }],
                        "metadata": { "tags": ["displaced"], "isDisplaced": true }
                    })),
                    external_content: Some(json!({ "createdTime": "2026-12-01T00:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                5502,
                DatabaseResource {
                    id: Some(5502),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.5502",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "VOID",
                        "billingDate": "2026-11-15",
                        "total": 500.0,
                        "vehicle": { "id": "55002", "vehicleNumber": "ORIG-UNBILLED-55002", "vehicleType": "Truck" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता शुल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Case 3: Vehicle with valid PAID bill AND VehicleHistoryResource -> VehicleHistoryResource wins
            cache.write(
                ResourceName::VehicleResource,
                5503,
                DatabaseResource {
                    id: Some(5503),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "55003",
                        "VehicleNumber": "CACHE-55003",
                        "currentVehicleNumber": "CACHE-CURRENT-55003",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Case Three Owner", "Phone": "9800055003" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-12-01T00:00:00Z" })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                5503,
                DatabaseResource {
                    id: Some(5503),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "MAIN.5503",
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "billingDate": "2026-11-15",
                        "total": 500.0,
                        "vehicle": { "id": "55003", "vehicleNumber": "CACHE-55003", "vehicleType": "Truck" },
                        "items": [{ "feeHeadId": "3", "title": "सदस्यता शुल्क", "amount": 500.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-55003".to_string());
            let h_old = json!({ "VehicleId": "55003", "VehicleNumber": "CACHE-55003" });
            let h_new = json!({ "VehicleId": "55003", "VehicleNumber": "HIST-PRIORITY-55003" });
            chain.prepend_node(
                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                Some(5503),
                Some(&h_old),
                Some(&h_new),
                None,
                None,
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                5503,
                DatabaseResource {
                    id: Some(5503),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(chain.to_json_value()),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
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
                    web::scope("/api/v1/dashboard")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/overview", web::get().to(dashboard_overview_handler)),
                ),
        )
        .await;

        let all_body: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&pageSize=50")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        let find_vid = |body: &Value, vid: &str| -> Value {
            body["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["vehicleId"] == vid)
                .cloned()
                .unwrap_or_else(|| panic!("missing row for vehicleId={vid}"))
        };
        assert_eq!(find_vid(&all_body, "55001")["vehicleNumber"], "LATEST-CACHE-55001");
        assert_eq!(find_vid(&all_body, "55003")["vehicleNumber"], "HIST-PRIORITY-55003");

        let disp_body: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/members/list?tab=displaced&fiscalYear=2083/84&pageSize=50")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(find_vid(&disp_body, "55002")["vehicleNumber"], "ORIG-UNBILLED-55002");
    }

    #[actix_web::test]
    async fn test_bootstrap_resolves_tenant_setting_arrears_with_fee_head_id() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;
            // Tenant-scoped SettingResource with monthlyPaid.feeHeadId = "148"
            cache.write(
                ResourceName::SettingResource,
                201,
                DatabaseResource {
                    id: Some(201),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "billing": {
                            "arrears": {
                                "monthlyPaid": {
                                    "enabled": true,
                                    "fiscalYear": "2083/84",
                                    "feeHeadId": "148"
                                },
                                "paidExpired": {
                                    "enabled": true,
                                    "billingRuleId": "12"
                                }
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            // Higher-id SettingResource for a DIFFERENT tenant must NOT override caller's SettingResource
            cache.write(
                ResourceName::SettingResource,
                999,
                DatabaseResource {
                    id: Some(999),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(json!({
                        "sanghBranch": "One Time Sthaniya",
                        "billing": {
                            "arrears": {
                                "monthlyPaid": {
                                    "enabled": false,
                                    "fiscalYear": "2081/82",
                                    "billingRuleId": "999"
                                },
                                "paidExpired": {
                                    "enabled": false,
                                    "billingRuleId": "888"
                                }
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("One Time Sthaniya".into()),
                },
            );
        }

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
                ),
        )
        .await;

        let boot: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/bootstrap")
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;

        assert_eq!(
            boot["settingsResolved"]["billing"]["arrears"],
            json!({
                "monthlyPaid": {
                    "enabled": true,
                    "fiscalYear": "2083/84",
                    "feeHeadId": "148"
                },
                "paidExpired": {
                    "enabled": true,
                    "billingRuleId": "12"
                }
            })
        );
        assert!(boot["settingsResolved"]["billing"]["arrears"]["monthlyPaid"]
            .get("billingRuleId")
            .is_none());
    }

    #[actix_web::test]
    async fn test_vehicles_compliance_arrears_includes_tqms_vehicle_documents() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS listener");
        let addr = listener.local_addr().unwrap();

        let docs_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": [
                {
                    "DocumentType": "Insurance",
                    "StartBs": "2082-01-01",
                    "ExpiryBs": "2083-01-01",
                    "Company": "Himalayan General",
                    "DocumentUrl": "https://tqms.example/ins.pdf"
                },
                {
                    "DocumentType": "BlueBook",
                    "StartBs": "2082-01-01",
                    "ExpiryBs": "2084-01-01",
                    "DocumentUrl": "https://tqms.example/bb.pdf"
                }
            ]
        });
        let docs_body_str = docs_body.to_string();
        let details_body_str = json!({
            "Code": 200,
            "Data": { "VehicleNumber": "NA-5-KHA-7777" }
        })
        .to_string();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let docs_str = docs_body_str.clone();
                let det_str = details_body_str.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let Ok(n) = socket.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req_text = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_text.lines().next().unwrap_or("");
                    let body = if first_line.contains("/documents") {
                        docs_str
                    } else {
                        det_str
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        let (base_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;
        {
            let mut cache = base_data.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                7777,
                DatabaseResource {
                    id: Some(7777),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "7777",
                        "VehicleNumber": "NA-5-KHA-7777",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Doc Owner", "Type": "Main Owner", "Phone": "9800000001" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                8889,
                DatabaseResource {
                    id: Some(8889),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "8889",
                        "VehicleNumber": "NA-5-KHA-8889",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Unhydrated Owner", "Type": "Main Owner", "Phone": "9800000002" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
        }

        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(crate::tqms_integration::TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = actix_test::init_service(
            App::new()
                .app_data(custom_state)
                .service(
                    web::scope("/api/v1/vehicles")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route(
                            "/compliance/arrears",
                            web::get().to(vehicles_compliance_arrears_handler),
                        ),
                ),
        )
        .await;

        let ins_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=insurance&search=NA-5-KHA-7777")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(ins_resp.status(), StatusCode::OK);
        let ins: Value = actix_test::read_body_json(ins_resp).await;
        assert_eq!(ins["total"], 1);
        assert_eq!(ins["rows"][0]["vehicleDocuments"].as_array().unwrap().len(), 2);
        assert_eq!(ins["rows"][0]["vehicleDocuments"], docs_body["Data"]);
        assert_eq!(
            ins["rows"][0]["compliance"]["insurance"]["Company"],
            "Himalayan General"
        );
        assert_eq!(
            ins["rows"][0]["compliance"]["insurance"]["ExpiryBs"],
            "2083-01-01"
        );
        assert_eq!(
            ins["rows"][0]["compliance"]["insurance"]["DownloadUrl"],
            "https://tqms.example/ins.pdf"
        );
        assert_eq!(
            ins["rows"][0]["compliance"]["bluebook"]["ExpiryBs"],
            "2084-01-01"
        );
        assert_eq!(ins["rows"][0]["expiryDate"], "2083-01-01");
        assert_eq!(ins["rows"][0]["complianceHydrated"], true);

        let mem_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?search=NA-5-KHA-7777")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(mem_resp.status(), StatusCode::OK);
        let mem: Value = actix_test::read_body_json(mem_resp).await;
        assert_eq!(mem["total"], 1);
        assert_eq!(mem["rows"][0]["vehicleDocuments"], docs_body["Data"]);
        assert_eq!(
            mem["rows"][0]["compliance"]["insurance"]["Company"],
            "Himalayan General"
        );
        assert_eq!(mem["rows"][0]["expiryDate"], "");

        let unhyd_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=insurance&hydrateCompliance=false&search=NA-5-KHA-8889")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(unhyd_resp.status(), StatusCode::OK);
        let unhyd: Value = actix_test::read_body_json(unhyd_resp).await;
        assert_eq!(unhyd["total"], 1);
        assert_eq!(unhyd["rows"][0]["vehicleDocuments"], json!([]));
        assert_eq!(unhyd["rows"][0]["complianceHydrated"], false);

        server_task.abort();
    }

    #[actix_web::test]
    async fn test_bills_by_vehicle_returns_all_valid_and_invalid_bills_across_vehicle_history() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;

            // Current vehicle resource under new ID and new plate
            cache.write(
                ResourceName::VehicleResource,
                9102,
                DatabaseResource {
                    id: Some(9102),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 90002,
                        "VehicleNumber": "Province-3-01-001-KHA-2222",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "History Owner", "Type": "Main Owner", "Phone": "9800000101" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );

            // Unbranched VehicleHistoryResource (sangh_branch = None) linking old plate/IDs -> new plate/IDs
            let mut chain =
                crate::vehicle_history::VehicleHistoryChain::new("VHIST-BY-VEH-1".to_string());
            let old_s = json!({ "VehicleId": "90001", "VehicleNumber": "BA-1-KHA-1111" });
            let new_s = json!({ "VehicleId": "90002", "VehicleNumber": "Province-3-01-001-KHA-2222" });
            chain.prepend_node(
                crate::vehicle_history::VehicleChangeType::Create,
                Some(9101),
                None,
                Some(&old_s),
                None,
                None,
            );
            chain.prepend_node(
                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                Some(9102),
                Some(&old_s),
                Some(&new_s),
                None,
                None,
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(chain.to_json_value()),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);

            let bills = [
                (
                    8001,
                    json!({
                        "receiptNumber": "BV-1-PAID",
                        "status": "PAID",
                        "paymentDate": "2026-12-06T10:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": 9102, "vehicleId": 90002, "vehicleNumber": "Province-3-01-001-KHA-2222" }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8002,
                    json!({
                        "receiptNumber": "BV-2-CANCELLED",
                        "status": "CANCELLED",
                        "paymentDate": "2026-12-05T10:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": 9101, "vehicleNumber": "BA-1-KHA-1111" }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8003,
                    json!({
                        "receiptNumber": "BV-3-VOID-DBID",
                        "status": "VOID",
                        "paymentDate": "2026-12-04T10:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": 9101, "vehicleNumber": "" }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8004,
                    json!({
                        "receiptNumber": "BV-4-AMENDED-TQMSID",
                        "status": "AMENDED",
                        "paymentDate": "2026-12-03T10:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "tqmsVehicleId": 90001 }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8005,
                    json!({
                        "receiptNumber": "BV-5-ROLLED-BACK-NEPALI",
                        "status": "ROLLED_BACK",
                        "paymentDate": "2026-12-02T10:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "vehicleNumber": "BA-१-KHA-११११" }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8006,
                    json!({
                        "receiptNumber": "BV-6-DELETED",
                        "status": "DELETED",
                        "paymentDate": "2026-12-01T10:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "auditHistory": [{ "action": "CANCELLED" }],
                        "vehicle": { "vehicleNumber": "BA-1-KHA-1111" }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8007,
                    json!({
                        "receiptNumber": "BV-OTHER-VEH",
                        "status": "PAID",
                        "paymentDate": "2026-12-06T12:00:00Z",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": 9999, "vehicleNumber": "NA-9-KA-9999" }
                    }),
                    "Loadboard sthaniya",
                ),
                (
                    8008,
                    json!({
                        "receiptNumber": "BV-OTHER-TENANT",
                        "status": "PAID",
                        "paymentDate": "2026-12-06T12:00:00Z",
                        "sanghBranch": "One Time Sthaniya",
                        "vehicle": { "vehicleNumber": "Province-3-01-001-KHA-2222" }
                    }),
                    "One Time Sthaniya",
                ),
            ];

            for (bid, inner, branch) in bills {
                cache.write(
                    ResourceName::BillResource,
                    bid,
                    DatabaseResource {
                        id: Some(bid),
                        resource_name: Some(ResourceName::BillResource),
                        inner_content: Some(inner),
                        external_content: None,
                        sangh_branch: Some(branch.to_string()),
                    },
                );
            }
        }

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/bills")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/by-vehicle", web::get().to(bills_by_vehicle_handler)),
                ),
        )
        .await;

        let expected_receipts = vec![
            "BV-1-PAID",
            "BV-2-CANCELLED",
            "BV-3-VOID-DBID",
            "BV-4-AMENDED-TQMSID",
            "BV-5-ROLLED-BACK-NEPALI",
            "BV-6-DELETED",
        ];

        for query_plate in ["Province-3-01-001-KHA-2222", "BA-1-KHA-1111"] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!("/api/v1/bills/by-vehicle?vehicleNumber={query_plate}"))
                    .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            let body: Value = actix_test::read_body_json(resp).await;
            assert_eq!(body["total"], 6, "query_plate={query_plate}");
            let items = body["items"].as_array().unwrap();
            assert_eq!(items.len(), 6);
            let receipts: Vec<String> = items
                .iter()
                .map(|b| b["inner_content"]["receiptNumber"].as_str().unwrap().to_string())
                .collect();
            assert_eq!(receipts, expected_receipts);
            let plates: Vec<Option<&str>> = items
                .iter()
                .map(|b| b["inner_content"]["vehicle"]["vehicleNumber"].as_str())
                .collect();
            assert_eq!(
                plates,
                vec![
                    Some("Province-3-01-001-KHA-2222"),
                    Some("BA-1-KHA-1111"),
                    Some(""),
                    None,
                    Some("BA-१-KHA-११११"),
                    Some("BA-1-KHA-1111"),
                ]
            );
        }

        let limited_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/by-vehicle?vehicleNumber=BA-1-KHA-1111&limit=2")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(limited_resp.status(), StatusCode::OK);
        let limited: Value = actix_test::read_body_json(limited_resp).await;
        assert_eq!(limited["total"], 6);
        assert_eq!(limited["items"].as_array().unwrap().len(), 2);
    }

    #[actix_web::test]
    async fn test_members_list_returns_current_tags_from_vehicle_history() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;

        {
            let mut cache = s_data.cache.write().await;

            // 1. Vehicle with stale tags on VehicleResource, updated tags on VehicleHistoryResource
            cache.write(
                ResourceName::VehicleResource,
                7101,
                DatabaseResource {
                    id: Some(7101),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 71001,
                        "VehicleNumber": "NA-7-KA-7101",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Tag Hist Owner", "Phone": "9800000711" }],
                        "metadata": { "tags": ["displaced"] }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            let mut c1 = crate::vehicle_history::VehicleHistoryChain::new("VHIST-TAG-1".to_string());
            let c1_before = json!({
                "VehicleId": 71001,
                "VehicleNumber": "NA-7-KA-7101",
                "metadata": { "tags": ["displaced"] }
            });
            let c1_after = json!({
                "VehicleId": 71001,
                "VehicleNumber": "Province-3-07-KA-7101",
                "metadata": { "tags": ["swoyam", "displaced"] }
            });
            c1.prepend_node(
                crate::vehicle_history::VehicleChangeType::Update,
                Some(7101),
                Some(&c1_before),
                Some(&c1_after),
                None,
                None,
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                7101,
                DatabaseResource {
                    id: Some(7101),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(c1.to_json_value()),
                    external_content: None,
                    sangh_branch: None,
                },
            );

            // 2. Vehicle whose tags were explicitly cleared to [] in VehicleHistoryResource
            cache.write(
                ResourceName::VehicleResource,
                7102,
                DatabaseResource {
                    id: Some(7102),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 71002,
                        "VehicleNumber": "NA-7-KA-7102",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Tag Cleared Owner", "Phone": "9800000712" }],
                        "metadata": { "tags": ["blacklisted"] }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            let mut c2 = crate::vehicle_history::VehicleHistoryChain::new("VHIST-TAG-2".to_string());
            let c2_before = json!({
                "VehicleId": 71002,
                "VehicleNumber": "NA-7-KA-7102",
                "metadata": { "tags": ["blacklisted"] }
            });
            let c2_after = json!({
                "VehicleId": 71002,
                "VehicleNumber": "NA-7-KA-7102",
                "metadata": { "tags": [] }
            });
            c2.prepend_node(
                crate::vehicle_history::VehicleChangeType::Update,
                Some(7102),
                Some(&c2_before),
                Some(&c2_after),
                None,
                None,
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                7102,
                DatabaseResource {
                    id: Some(7102),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(c2.to_json_value()),
                    external_content: None,
                    sangh_branch: None,
                },
            );

            // 3. Vehicle without VehicleHistoryResource falls back to VehicleResource metadata.tags
            cache.write(
                ResourceName::VehicleResource,
                7103,
                DatabaseResource {
                    id: Some(7103),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 71003,
                        "VehicleNumber": "NA-7-KA-7103",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Fallback Tag Owner", "Phone": "9800000713" }],
                        "metadata": { "tags": ["fallback-tag"] }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
            for (bid, vid, plate) in [
                (7101, "71001", "NA-7-KA-7101"),
                (7102, "71002", "NA-7-KA-7102"),
                (7103, "71003", "NA-7-KA-7103"),
            ] {
                cache.write(
                    ResourceName::BillResource,
                    bid,
                    DatabaseResource {
                        id: Some(bid),
                        resource_name: Some(ResourceName::BillResource),
                        inner_content: Some(json!({
                            "receiptNumber": format!("MAIN.{bid}"),
                            "billingType": "MEMBERSHIP",
                            "fiscalYear": "2083/84",
                            "status": "PAID",
                            "billingDate": "2026-11-15",
                            "total": 500.0,
                            "vehicle": { "id": vid, "vehicleNumber": plate, "vehicleType": "Truck" },
                            "items": [{ "feeHeadId": "3", "title": "सदस्यता शुल्क", "amount": 500.0 }],
                            "sanghBranch": "Loadboard sthaniya"
                        })),
                        external_content: None,
                        sangh_branch: Some("Loadboard sthaniya".into()),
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
                        .route("/list", web::get().to(members_list_handler)),
                ),
        )
        .await;

        let resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&pageSize=50")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = actix_test::read_body_json(resp).await;
        let rows = body["rows"].as_array().unwrap();
        let row_for = |id: i64| -> &Value {
            rows.iter()
                .find(|r| r["id"].as_i64() == Some(id))
                .expect("expected seeded member row")
        };

        assert_eq!(
            row_for(7101)["vehicleNumber"],
            json!("Province-3-07-KA-7101")
        );
        assert_eq!(
            row_for(7101)["currentTags"],
            json!(["swoyam", "displaced"])
        );
        assert_eq!(row_for(7102)["currentTags"], json!([]));
        assert_eq!(row_for(7103)["currentTags"], json!(["fallback-tag"]));
    }

    #[actix_web::test]
    async fn member_number_sequence_and_full_field_enrichment_across_member_routes() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();

        // Tenant A: "Loadboard sthaniya" (sanghCode = "NYS"), branches "B1" (id=1) and "B2" (id=2)
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "NYS",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "1",
                    "code": "B1",
                    "name": "Branch One",
                    "status": "ACTIVE",
                    "billingEntityIds": [1],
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
                    "code": "B2",
                    "name": "Branch Two",
                    "status": "ACTIVE",
                    "billingEntityIds": [1],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Tenant B: "Pokhara sthaniya" (sanghCode = "PKR"), branch "B1" (id=3 -> same branch code "B1" independent sequence!)
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "PKR",
                    "sanghBranch": "Pokhara sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Pokhara sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "3",
                    "code": "B1",
                    "name": "Pokhara Branch One",
                    "status": "ACTIVE",
                    "billingEntityIds": [2],
                    "sanghBranch": "Pokhara sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Pokhara sthaniya".into()),
            },
        );

        // Vehicle 101 (Tenant NYS, first billed at B1 on 2026-11-01, later billed at B2 on 2026-11-20; has blank Owners[0].Name + phone/address + sanchalak)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "801",
                    "VehicleNumber": "NA-1-KA-801",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE", "Date": "2025-05-10" },
                    "email": "v801@test.com",
                    "Owners": [
                        { "Name": "  ", "Type": "Bank & Finance(Bluebook)", "Phone": "9800000801", "Address": "Birgunj" },
                        { "Name": "Hari Sanchalak", "Type": "Sanchalak" }
                    ]
                })),
                external_content: Some(json!({ "createdTime": "2026-12-01T06:43:42Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Vehicle 102 (Tenant NYS, first billed at B1 on 2026-11-05 -> NYS-B1-2)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(102),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "802",
                    "VehicleNumber": "NA-1-KA-802",
                    "VehicleType": "Bus",
                    "sanghBranch": "Loadboard sthaniya",
                    "sanchalakName": "Ramu Sanchalak",
                    "Owners": [{ "Name": "Sita Owner", "Type": "Main Owner", "Phone": "9800000802", "Address": "Hetauda", "Email": "sita@test.com" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-05T06:43:42Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Vehicle 103 (Tenant NYS, billed ONLY at B2 on 2026-11-06 -> NYS-B2-1)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(103),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "803",
                    "VehicleNumber": "NA-1-KA-803",
                    "VehicleType": "Bus",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "B2 Owner", "Phone": "9800000803", "Address": "Bharatpur" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-06T06:43:42Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Vehicle 104 (Tenant NYS, initially unbilled; billed later via /api/v1/bills/create -> NYS-B1-3)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(104),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "804",
                    "VehicleNumber": "NA-1-KA-804",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "  ", "SanghBranch": "Loadboard sthaniya" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-28T06:43:42Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Vehicle 201 (Tenant PKR, billed at PKR B1 -> PKR-B1-1)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(201),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "901",
                    "VehicleNumber": "GA-1-KA-901",
                    "VehicleType": "Truck",
                    "sanghBranch": "Pokhara sthaniya",
                    "Owners": [{ "Name": "Pokhara Owner", "Phone": "9800000901", "Address": "Pokhara" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-06T06:43:42Z" })),
                sangh_branch: Some("Pokhara sthaniya".into()),
            },
        );

        // Bills (note 801's customerName in bill provides ownerName since Owners[0].Name is "  ")
        for (bid, vid, vnum, branch_id, bdate, pend, cname, tenant) in [
            (1, "801", "NA-1-KA-801", "1", "2026-11-01", "2026-12-01", "Bill Owner 801", "Loadboard sthaniya"),
            (2, "801", "NA-1-KA-801", "2", "2026-11-20", "2026-12-30", "Bill Owner 801", "Loadboard sthaniya"),
            (3, "802", "NA-1-KA-802", "1", "2026-11-05", "2026-12-15", "Sita Owner", "Loadboard sthaniya"),
            (4, "803", "NA-1-KA-803", "2", "2026-11-06", "2026-12-20", "B2 Owner", "Loadboard sthaniya"),
            (5, "901", "GA-1-KA-901", "3", "2026-11-07", "2026-12-25", "Pokhara Owner", "Pokhara sthaniya"),
        ] {
            db_state.seed(
                ResourceName::BillResource,
                DatabaseResource {
                    id: Some(bid),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": format!("R.{bid}"),
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "billingDate": bdate,
                        "periodStart": bdate,
                        "periodEnd": pend,
                        "total": 1000.0,
                        "customerName": cname,
                        "branch": { "id": branch_id },
                        "vehicle": { "id": vid, "vehicleNumber": vnum },
                        "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000.0 }],
                        "sanghBranch": tenant
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.into()),
                },
            );
        }

        // VehicleHistoryResource renaming NA-1-KA-802 -> Bagmati-01-KA-802
        let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-MEM-802".into());
        let old_s = json!({ "VehicleId": "802", "VehicleNumber": "NA-1-KA-802" });
        let new_s = json!({ "VehicleId": "802", "VehicleNumber": "Bagmati-01-KA-802" });
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(102),
            Some(&old_s),
            Some(&new_s),
            None,
            None,
        );
        db_state.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, _db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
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
                        .configure(crate::members::configure_routes),
                )
                .service(
                    web::scope("/api/v1/bills")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/create", web::post().to(crate::billing_actions::create_bill)),
                ),
        )
        .await;

        let super_tok = crate::auth::create_jwt_with_tenant_context(
            "super@narayani.test",
            &Roles::SuperAdmin,
            Some(99),
            Some("SuperAdmin".to_string()),
            None,
            None,
        )
        .unwrap();

        let resp_list = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&pageSize=50")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_list.status(), StatusCode::OK);
        let body_list: Value = actix_test::read_body_json(resp_list).await;
        let rows = body_list["rows"].as_array().unwrap();
        let row_by_vid = |vid: &str| -> &Value {
            rows.iter()
                .find(|r| r["vehicleId"].as_str() == Some(vid))
                .expect("expected member row")
        };

        // 1. Independent serial sequences + binding to first bill's branch + enriched fields
        assert_eq!(row_by_vid("801")["memberNumber"], "NYS-B1-1");
        assert_eq!(row_by_vid("801")["ownerName"], "Bill Owner 801");
        assert_eq!(row_by_vid("801")["sanchalakName"], "Hari Sanchalak");
        assert_eq!(row_by_vid("801")["phone"], "9800000801");
        assert_eq!(row_by_vid("801")["address"], "Birgunj");
        assert_eq!(row_by_vid("801")["email"], "v801@test.com");
        assert_eq!(row_by_vid("801")["registrationDate"], "2025-05-10");
        assert_eq!(row_by_vid("801")["validUntil"], "2026-12-30");

        assert_eq!(row_by_vid("802")["memberNumber"], "NYS-B1-2");
        assert_eq!(row_by_vid("802")["vehicleNumber"], "Bagmati-01-KA-802");
        assert_eq!(row_by_vid("802")["ownerName"], "Sita Owner");
        assert_eq!(row_by_vid("802")["sanchalakName"], "Ramu Sanchalak");
        assert_eq!(row_by_vid("802")["email"], "sita@test.com");
        assert_eq!(row_by_vid("802")["registrationDate"], "2026-11-05");

        assert_eq!(row_by_vid("803")["memberNumber"], "NYS-B2-1");
        assert_eq!(row_by_vid("901")["memberNumber"], "PKR-B1-1");

        // 2. Subsequent reads preserve identical memberNumber (no double increment)
        let resp_all_members = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/total_users?fiscalYear=2083/84")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_all_members.status(), StatusCode::OK);
        let arr_members: Vec<MemberRowDto> = actix_test::read_body_json(resp_all_members).await;
        let m801 = arr_members.iter().find(|r| r.vehicle_id == "801").unwrap();
        assert_eq!(m801.member_number, "NYS-B1-1");
        assert_eq!(m801.sanchalak_name, "Hari Sanchalak");

        // 3. New bill creation auto-assigns next serial for NYS-B1 -> NYS-B1-3
        let new_bill_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "billingDate": "2026-11-28",
                        "periodStart": "2026-11-28",
                        "periodEnd": "2027-01-01",
                        "total": 1000.0,
                        "customerName": "New Bill Owner",
                        "branch": { "id": "1" },
                        "vehicle": { "id": "804", "vehicleNumber": "NA-1-KA-804" },
                        "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000.0 }],
                        "sanghBranch": "Loadboard sthaniya"
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(new_bill_resp.status(), StatusCode::CREATED);

        let resp_after_bill = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&pageSize=50")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        let body_after: Value = actix_test::read_body_json(resp_after_bill).await;
        let rows_after = body_after["rows"].as_array().unwrap();
        let row_804 = rows_after
            .iter()
            .find(|r| r["vehicleId"].as_str() == Some("804"))
            .expect("new billed vehicle must appear");
        assert_eq!(row_804["memberNumber"], "NYS-B1-3");
        assert_eq!(row_804["ownerName"], "New Bill Owner");
    }

    #[actix_web::test]
    async fn member_number_persists_across_vehicle_changes_bill_deletion_and_fiscal_years() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();

        // Tenant A: "Beta Sangh" has NO explicit sanghCode on SettingResource (must use deterministic fallback "BETASANG", NOT Tenant B's "OTHR")
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Beta Sangh"
                })),
                external_content: None,
                sangh_branch: Some("Beta Sangh".into()),
            },
        );
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "OTHR",
                    "sanghBranch": "Other Sangh"
                })),
                external_content: None,
                sangh_branch: Some("Other Sangh".into()),
            },
        );

        // Two branches under Beta Sangh: "BR1" (id=10) and "BR2" (id=11)
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "10",
                    "code": "BR1",
                    "name": "Beta One",
                    "status": "ACTIVE",
                    "billingEntityIds": [1],
                    "sanghBranch": "Beta Sangh"
                })),
                external_content: None,
                sangh_branch: Some("Beta Sangh".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "11",
                    "code": "BR2",
                    "name": "Beta Two",
                    "status": "ACTIVE",
                    "billingEntityIds": [1],
                    "sanghBranch": "Beta Sangh"
                })),
                external_content: None,
                sangh_branch: Some("Beta Sangh".into()),
            },
        );

        // Vehicle 1: billed in 2082/83 at BR1 (and displaced so it remains visible in displaced tab even after its only bill is deleted)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V501",
                    "VehicleNumber": "GA-2-KHA-501",
                    "VehicleType": "Truck",
                    "sanghBranch": "Beta Sangh",
                    "Owners": [{ "Name": "Bikram Owner", "Phone": "9811111501", "SanghBranch": "Beta Sangh" }],
                    "metadata": { "isDisplaced": true, "tags": ["displaced"] }
                })),
                external_content: Some(json!({ "createdTime": "2026-01-10T00:00:00Z" })),
                sangh_branch: Some("Beta Sangh".into()),
            },
        );
        // Vehicle 2: billed later at BR1
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(502),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V502",
                    "VehicleNumber": "GA-2-KHA-502",
                    "VehicleType": "Bus",
                    "sanghBranch": "Beta Sangh",
                    "Owners": [{ "Name": "Sarita Owner", "Phone": "9811111502", "SanghBranch": "Beta Sangh" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-02-10T00:00:00Z" })),
                sangh_branch: Some("Beta Sangh".into()),
            },
        );
        // Vehicle 3: NEVER billed, blacklisted non-member (must remain "" and consume zero serials)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(503),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V503",
                    "VehicleNumber": "GA-2-KHA-503",
                    "VehicleType": "Truck",
                    "sanghBranch": "Beta Sangh",
                    "isBlacklisted": true,
                    "Owners": [{ "Name": "Unbilled Owner", "Phone": "9811111503", "SanghBranch": "Beta Sangh" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-02-15T00:00:00Z" })),
                sangh_branch: Some("Beta Sangh".into()),
            },
        );

        // Bills in two different fiscal years
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(701),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "BR1.701",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2082/83",
                    "status": "PAID",
                    "billingDate": "2026-01-15",
                    "periodStart": "2026-01-15",
                    "periodEnd": "2026-06-15",
                    "total": 1000.0,
                    "customerName": "Bikram Owner",
                    "branch": { "id": "10" },
                    "vehicle": { "id": "V501", "vehicleNumber": "GA-2-KHA-501" },
                    "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000.0 }],
                    "sanghBranch": "Beta Sangh"
                })),
                external_content: None,
                sangh_branch: Some("Beta Sangh".into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(702),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "BR1.702",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "billingDate": "2026-08-15",
                    "periodStart": "2026-08-15",
                    "periodEnd": "2027-07-15",
                    "total": 1000.0,
                    "customerName": "Sarita Owner",
                    "branch": { "id": "10" },
                    "vehicle": { "id": "V502", "vehicleNumber": "GA-2-KHA-502" },
                    "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1000.0 }],
                    "sanghBranch": "Beta Sangh"
                })),
                external_content: None,
                sangh_branch: Some("Beta Sangh".into()),
            },
        );

        let (s_data, _db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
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
                    web::scope("/api/v1/members")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(crate::members::configure_routes),
                )
                .service(
                    web::scope("/api/v1/bills")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/create", web::post().to(crate::billing_actions::create_bill))
                        .route("/delete/{id}", web::delete().to(crate::billing_actions::delete_bill)),
                )
                .service(
                    web::scope("/api/v1/reports")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(crate::reports::configure_routes),
                )
                .service(
                    web::scope("/api/v1/update")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/{resource_name}/{id}", web::put().to(crate::actions::update)),
                ),
        )
        .await;

        let super_tok = crate::auth::create_jwt_with_tenant_context(
            "super@narayani.test",
            &Roles::SuperAdmin,
            Some(99),
            Some("SuperAdmin".to_string()),
            None,
            None,
        )
        .unwrap();

        // 1. FY independence + fallback SANGH_CODE ("BETASANG"):
        // Even if we query 2083/84 first (where only V502 was billed), V501 from 2082/83 already got #1!
        let r_fy83 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&sanghBranch=Beta%20Sangh")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_fy83.status(), StatusCode::OK);
        let b_fy83: Value = actix_test::read_body_json(r_fy83).await;
        let rows_83 = b_fy83["rows"].as_array().unwrap();
        assert_eq!(
            rows_83
                .iter()
                .find(|r| r["vehicleId"] == "V501")
                .unwrap()["memberNumber"],
            "BETASANG-BR1-1"
        );
        assert_eq!(
            rows_83
                .iter()
                .find(|r| r["vehicleId"] == "V502")
                .unwrap()["memberNumber"],
            "BETASANG-BR1-2"
        );

        // Querying 2082/83 returns the exact same memberNumbers
        let r_fy82 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2082/83&sanghBranch=Beta%20Sangh")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_fy82.status(), StatusCode::OK);
        let b_fy82: Value = actix_test::read_body_json(r_fy82).await;
        assert_eq!(
            b_fy82["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["vehicleId"] == "V501")
                .unwrap()["memberNumber"],
            "BETASANG-BR1-1"
        );

        // 2. Unbilled blacklisted vehicle has empty memberNumber & never consumes a serial
        let r_nonmem = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=nonMemberBlacklisted&sanghBranch=Beta%20Sangh")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_nonmem.status(), StatusCode::OK);
        let b_nonmem: Value = actix_test::read_body_json(r_nonmem).await;
        let v503_row = b_nonmem["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["vehicleId"] == "V503")
            .unwrap();
        assert_eq!(v503_row["memberNumber"], "");

        // 3. Soft-delete V501's ONLY bill (bill 701) -> V501 keeps "BETASANG-BR1-1" on displaced & vehicles/list
        let r_del = actix_test::call_service(
            &app,
            actix_test::TestRequest::delete()
                .uri("/api/v1/bills/delete/701")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_del.status(), StatusCode::OK);

        let r_disp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=displaced&sanghBranch=Beta%20Sangh")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_disp.status(), StatusCode::OK);
        let b_disp: Value = actix_test::read_body_json(r_disp).await;
        assert_eq!(
            b_disp["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["vehicleId"] == "V501")
                .unwrap()["memberNumber"],
            "BETASANG-BR1-1"
        );

        // 4. Change V501's details (new plate AND new VehicleId) via VehicleResource update -> same memberNumber!
        let r_upd_v = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/update/VehicleResource/501")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "VehicleId": "V501-NEW",
                        "VehicleNumber": "Province-4-01-KHA-9501",
                        "VehicleType": "Truck",
                        "sanghBranch": "Beta Sangh",
                        "Owners": [{ "Name": "Bikram Owner Updated", "Phone": "9811111501", "SanghBranch": "Beta Sangh" }],
                        "metadata": { "isDisplaced": true, "tags": ["displaced"] }
                    },
                    "sangh_branch": "Beta Sangh",
                    "external_content": { "createdTime": "2026-12-01T00:00:00Z" }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_upd_v.status(), StatusCode::OK);

        // Re-bill V501 under its NEW plate & ID at BR2 -> must STILL keep original "BETASANG-BR1-1"!
        let r_rebill = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "billingDate": "2026-12-05",
                        "periodStart": "2026-12-05",
                        "periodEnd": "2027-07-15",
                        "total": 1200.0,
                        "customerName": "Bikram Owner Updated",
                        "branch": { "id": "11" },
                        "vehicle": { "id": "V501-NEW", "vehicleNumber": "Province-4-01-KHA-9501" },
                        "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 1200.0 }],
                        "sanghBranch": "Beta Sangh"
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_rebill.status(), StatusCode::CREATED);

        // Check /api/v1/members/list, /api/v1/members, /api/v1/vehicles/list, and /api/v1/reports/member-transactions/*
        let r_after_upd = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2084/85&sanghBranch=Beta%20Sangh")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_after_upd.status(), StatusCode::OK);
        let b_after_upd: Value = actix_test::read_body_json(r_after_upd).await;
        let row_501 = b_after_upd["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["vehicleId"] == "V501-NEW")
            .unwrap();
        assert_eq!(row_501["vehicleNumber"], "Province-4-01-KHA-9501");
        assert_eq!(row_501["memberNumber"], "BETASANG-BR1-1");

        let r_veh_list = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/list?sanghBranch=Beta%20Sangh&pageSize=25")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_veh_list.status(), StatusCode::OK);
        let b_veh_list: Value = actix_test::read_body_json(r_veh_list).await;
        let vlist_rows = b_veh_list["rows"].as_array().unwrap();
        assert_eq!(
            vlist_rows.iter().find(|r| r["vehicleId"] == "V501-NEW").unwrap()["memberNumber"],
            "BETASANG-BR1-1"
        );
        assert_eq!(
            vlist_rows.iter().find(|r| r["vehicleId"] == "V503").unwrap()["memberNumber"],
            ""
        );

        let r_mt = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/reports/member-transactions/Province-4-01-KHA-9501")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .insert_header(("X-Sangh-Branch", "Beta Sangh"))
                .to_request(),
        )
        .await;
        assert_eq!(r_mt.status(), StatusCode::OK);
        let b_mt: Value = actix_test::read_body_json(r_mt).await;
        assert_eq!(b_mt["profile"]["memberNumber"], "BETASANG-BR1-1");

        let r_mt_search = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/reports/member-transactions/search?q=BETASANG-BR1-1")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .insert_header(("X-Sangh-Branch", "Beta Sangh"))
                .to_request(),
        )
        .await;
        assert_eq!(r_mt_search.status(), StatusCode::OK);
        let b_mt_search: Value = actix_test::read_body_json(r_mt_search).await;
        let cands = b_mt_search.as_array().unwrap();
        assert_eq!(cands.len(), 1);
        assert_eq!(cands[0]["memberNumber"], "BETASANG-BR1-1");
        assert_eq!(cands[0]["vehicleNumber"], "Province-4-01-KHA-9501");

        // 5. Billing previously unbilled V503 at BR2 gets "BETASANG-BR2-1" (unbilled didn't skip serials)
        let r_bill_503 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "billingDate": "2026-12-06",
                        "periodStart": "2026-12-06",
                        "periodEnd": "2027-07-15",
                        "total": 900.0,
                        "customerName": "Unbilled Owner",
                        "branch": { "id": "11" },
                        "vehicle": { "id": "V503", "vehicleNumber": "GA-2-KHA-503" },
                        "items": [{ "feeHeadId": "1", "title": "Fee", "amount": 900.0 }],
                        "sanghBranch": "Beta Sangh"
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_bill_503.status(), StatusCode::CREATED);

        let r_all_members = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members?sanghBranch=Beta%20Sangh")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_all_members.status(), StatusCode::OK);
        let b_all_members: Value = actix_test::read_body_json(r_all_members).await;
        let tot_rows = b_all_members["total_users"].as_array().unwrap();
        assert_eq!(
            tot_rows.iter().find(|r| r["vehicleId"] == "V503").unwrap()["memberNumber"],
            "BETASANG-BR2-1"
        );
    }
}
