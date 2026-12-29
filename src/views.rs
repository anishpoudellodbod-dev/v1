use crate::auth::Claims;
use crate::dashboard_statistics::{
    current_date, get_cached_db_vehicles, DashboardQuery, DashboardQueryKey,
};
use crate::http_cache::{
    bytes_response_with_cache_control_req, format_etag_stack, hash_etag_parts,
    if_none_match_matches, is_non_null_tombstone, query_fingerprint_hash, tenant_ctx_hash,
    with_scratch_buf, CachedHttpBytes, ShardedBytesCache, SingleFlight,
};
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::ServerData;
use actix_web::{
    web::{self, Bytes},
    HttpMessage, HttpRequest, HttpResponse,
};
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
    generate_fiscal_year_selector, load_settings_from_resources,
    resolve_sangh_code_from_resources,
};
use narayani_storage::{ProjectedReceipt, ReportIndex};
use narayani_vehicle_history::{
    extract_current_vehicle_number_field, pick_preferred_display_vehicle_number,
    VehicleHistoryLatestNumberIndex,
};
use parking_lot::RwLock as ParkingRwLock;
use rustc_hash::{FxHashMap, FxHasher};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use smallvec::SmallVec;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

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
    if missing.len() > 1 && s_data.db.is_pooled() {
        let fetched_res =
            futures_util::future::join_all(missing.into_iter().map(|res| async move {
                let items = s_data.db.read_all_resource(res).await;
                (res, items)
            }))
            .await;
        for (res, res_items) in fetched_res {
            if let Ok(items) = res_items {
                fetched.push((res, items));
            }
        }
    } else {
        for res in missing {
            if let Ok(items) = s_data.db.read_all_resource(res).await {
                fetched.push((res, items));
            }
        }
    }

    if fetched.is_empty() {
        return;
    }

    let needs_reports_refresh = fetched.iter().any(|(res, _)| {
        matches!(
            res,
            ResourceName::BillResource
                | ResourceName::BillingRuleResource
                | ResourceName::VehicleResource
                | ResourceName::VehicleCategoryResource
                | ResourceName::VehicleHistoryResource
                | ResourceName::MemberResource
        )
    });

    let mut cache = s_data.cache.write().await;
    for (res, items) in fetched {
        for item in items {
            if let Some(rid) = item.id {
                cache.write(res, rid, item);
            }
        }
        cache.mark_fully_loaded(res);
    }
    if needs_reports_refresh {
        cache.ensure_reports_fresh();
    } else {
        cache.ensure_branches_and_settings_fresh();
    }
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
                    w.ensure_branches_and_settings_fresh();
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
        w.ensure_branches_and_settings_fresh();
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
    let ascii = narayani_core::normalize_ascii_digits(raw);
    let rev: String = ascii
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
    let Some(f) = filter_lower.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    if target_branch.is_some_and(|b| {
        let bt = b.trim();
        !bt.is_empty() && narayani_core::sangh_branch_list_matches(bt, f)
    }) {
        return true;
    }
    let bn = target_branch_name.trim();
    !bn.is_empty() && narayani_core::sangh_branch_list_matches(bn, f)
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
        if resource_name == ResourceName::BillResource {
            None
        } else {
            crate::permissions::extract_branch_id_from_req(req)
        },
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

#[inline]
fn cmp_ascii_ignore_case(a: &str, b: &str) -> std::cmp::Ordering {
    for (ba, bb) in a.bytes().zip(b.bytes()) {
        let ord = ba.to_ascii_lowercase().cmp(&bb.to_ascii_lowercase());
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[inline]
fn worker_local_cache_disabled() -> bool {
    std::env::var_os("DISABLE_WORKER_LOCAL_CACHE").is_some_and(|v| v == "1")
}

type ViewsBytesCacheKey = (u64, &'static str, u64);
static VIEWS_BYTES_CACHE: OnceLock<ShardedBytesCache<ViewsBytesCacheKey>> = OnceLock::new();
static VIEWS_SF: OnceLock<SingleFlight<ViewsBytesCacheKey, (CachedHttpBytes, Option<Bytes>)>> =
    OnceLock::new();

#[inline]
fn views_bytes_cache() -> &'static ShardedBytesCache<ViewsBytesCacheKey> {
    VIEWS_BYTES_CACHE.get_or_init(|| ShardedBytesCache::new(1024, 256 * 1024 * 1024))
}

#[inline]
fn views_sf() -> &'static SingleFlight<ViewsBytesCacheKey, (CachedHttpBytes, Option<Bytes>)> {
    VIEWS_SF.get_or_init(SingleFlight::new)
}

#[inline]
fn views_etag_and_canon(
    derived: &narayani_storage::DerivedReadIndexes,
    resources: &[ResourceName],
    prefix: &[u8],
    extra_parts: &[&[u8]],
    tenant_ctx: &TenantContext,
    req: Option<&HttpRequest>,
) -> (u64, [u8; 20], SmallVec<[u8; 256]>) {
    let ver_hash = derived.resources_version_hash(resources);
    let t_hash = tenant_ctx_hash(tenant_ctx);
    let q_hash = req.map_or(0, query_fingerprint_hash);

    let mut canon = SmallVec::<[u8; 256]>::new();
    canon.extend_from_slice(prefix);
    canon.push(b'|');
    canon.extend_from_slice(&ver_hash.to_le_bytes());
    canon.push(if tenant_ctx.is_unrestricted_all_branches() { 1 } else { 0 });
    canon.extend_from_slice(tenant_ctx.rls_is_super_admin_flag().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(tenant_ctx.rls_sangh_branch_setting().as_bytes());
    for part in extra_parts {
        canon.push(b'|');
        canon.extend_from_slice(part);
    }
    if let Some(r) = req {
        canon.push(b'|');
        canon.extend_from_slice(r.query_string().as_bytes());
    }

    let extra_hash = if extra_parts.is_empty() {
        0u64
    } else {
        hash_etag_parts(extra_parts)
    };
    let ver_b = ver_hash.to_le_bytes();
    let t_b = t_hash.to_le_bytes();
    let q_b = q_hash.to_le_bytes();
    let e_b = extra_hash.to_le_bytes();
    let etag_hash = hash_etag_parts(&[prefix, &ver_b, &t_b, &q_b, &e_b]);
    let mut stack = [0u8; 20];
    let _ = format_etag_stack(etag_hash, &mut stack);
    (etag_hash, stack, canon)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapUserDto<'a> {
    id: Option<i32>,
    name: &'a str,
    email: &'a str,
    role: &'a str,
    tenant_id: &'a str,
    branch_id: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapAccessDto<'a> {
    is_super_admin: bool,
    sthaniya_branches: &'a [String],
    all_branches: bool,
    can_select_all_branches: bool,
    active_filter_branch: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapFiscalYearsDto<'a> {
    current: &'a str,
    selectable: &'a [String],
    archived: &'a [String],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapCapabilitiesDto {
    vehicle_reconciliation_v2: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapPayloadDto<'a> {
    user: BootstrapUserDto<'a>,
    permissions: &'a Value,
    access: BootstrapAccessDto<'a>,
    branches: &'a [BootstrapBranchDto],
    billing_entities: &'a [Value],
    fiscal_years: BootstrapFiscalYearsDto<'a>,
    capabilities: BootstrapCapabilitiesDto,
    settings_resolved: &'a narayani_settings::AppSettings,
}

pub async fn bootstrap_handler(
    req: HttpRequest,
    query: web::Query<BootstrapQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (needs_buckets, needs_users, needs_bs_refresh) = {
        let cache = s_data.cache.read().await;
        let buckets_missing = [
            ResourceName::BranchResource,
            ResourceName::SettingResource,
            ResourceName::BillingEntityResource,
        ]
        .iter()
        .any(|&res| {
            let empty_in_cache = cache.read_all(res).map(|v| v.is_empty()).unwrap_or(true);
            !cache.is_fully_loaded(res) && empty_in_cache
        });
        (
            buckets_missing,
            cache.user_version() == 0,
            cache.is_branches_or_settings_dirty(),
        )
    };

    if needs_buckets {
        ensure_cache_buckets_loaded(
            &s_data,
            &[
                ResourceName::BranchResource,
                ResourceName::SettingResource,
                ResourceName::BillingEntityResource,
            ],
        )
        .await;
    }
    if needs_users {
        let _ = ensure_user_directory_loaded_arc(&s_data).await;
    }
    if needs_bs_refresh && s_data.cache.read().await.is_branches_or_settings_dirty() {
        s_data.cache.write().await.ensure_branches_and_settings_fresh();
    }

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let caller_is_super_admin = crate::actions::is_super_admin(&req);
    let requested_tenant = non_empty_opt(q.tenant_id.as_deref());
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

    enum CachedPermState {
        Resolved(Value),
        NeedRoleOrLegacyDb {
            resolved_user_id: Option<i32>,
            check_role_policy_db: bool,
            cached_user_override: Option<narayani_auth::UserPermissionOverrideResource>,
            check_user_override_db: bool,
        },
        Unresolved,
    }

    struct BootstrapCacheSnapshot {
        instance_id: u64,
        etag_hash: u64,
        canon_bytes: Bytes,
        etag: String,
        tenant_id: String,
        current_start: i32,
        cached_user_row: Option<DatabaseResource>,
        perm_state: CachedPermState,
        sthaniya_branches: Vec<String>,
        has_all_branches: bool,
        active_filter_branch: Option<String>,
        branches: Vec<BootstrapBranchDto>,
        billing_entities: Vec<Value>,
        app_settings: narayani_settings::AppSettings,
        collapsed_branch_id_map: HashMap<String, String>,
    }

    let snap = {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            requested_tenant,
        );
        let current_start = cache.active_fiscal_year_for_tenant(&tenant_ctx).start_year;
        let user_ver = derived.version_epoch.user_version;
        let instance_id = cache.instance_id();
        let (etag_hash, etag_stack, canon) = views_etag_and_canon(
            &derived,
            &[
                ResourceName::BranchResource,
                ResourceName::SettingResource,
                ResourceName::BillingEntityResource,
                ResourceName::PermissionResource,
                ResourceName::UserResource,
            ],
            b"bootstrap/v8",
            &[
                &user_ver.to_le_bytes(),
                caller_sub.as_bytes(),
                caller_uid.as_bytes(),
                caller_role.as_bytes(),
                q.tenant_id.as_deref().unwrap_or("").as_bytes(),
                &current_start.to_le_bytes(),
            ],
            &tenant_ctx,
            None,
        );
        let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };

        if if_none_match_matches(&req, etag_str) {
            return bytes_response_with_cache_control_req(
                &req,
                etag_str,
                "private, no-cache",
                Bytes::new(),
                None,
            );
        }

        if let Some((hit, gz)) =
            views_bytes_cache().get_verified(&(instance_id, "bootstrap", etag_hash), &canon)
        {
            return bytes_response_with_cache_control_req(
                &req,
                &hit.etag,
                "private, no-cache",
                hit.bytes.unwrap_or_default(),
                gz.as_ref(),
            );
        }
        let etag = etag_str.to_owned();
        let canon_bytes = Bytes::copy_from_slice(&canon);

        let tenant_id = match requested_tenant {
            Some(t) if caller_is_super_admin || tenant_ctx.allows_branch(Some(t)) => {
                narayani_auth::normalize_tenant_id(t)
            }
            _ => crate::permissions::resolve_request_tenant_id_from_cache(Some(&req), &cache),
        };

        let cached_user_row = cache
            .derived()
            .user_directory
            .find_user(claims_opt.as_ref().and_then(|c| c.user_id), caller_sub)
            .map(|arc| (**arc).clone());

        let uid_from_cache = cached_user_row
            .as_ref()
            .and_then(|u| u.id)
            .or_else(|| claims_opt.as_ref().and_then(|c| c.user_id));

        let cached_user_branch_id = if let Some(ref u) = cached_user_row {
            u.inner_content
                .as_ref()
                .and_then(crate::permissions::resolve_user_branch_id_from_value)
        } else {
            claims_opt
                .as_ref()
                .and_then(|c| c.branch_id.clone())
                .filter(|s| !s.trim().is_empty())
        };

        let perm_state = if caller_is_super_admin {
            let eff = narayani_auth::resolve_effective_policy(
                &tenant_id,
                uid_from_cache,
                narayani_auth::PLATFORM_SUPER_ADMIN_ROLE,
                cached_user_branch_id.as_deref(),
                None,
                None,
            );
            CachedPermState::Resolved(serde_json::to_value(eff).unwrap_or(Value::Null))
        } else {
            let cached_role_pol = cache.get_role_policy(&tenant_id, &caller_role).cloned();
            let cached_user_ov = uid_from_cache
                .and_then(|uid| cache.get_user_permission_override(&tenant_id, uid).cloned());
            let hydrated = cache.is_permissions_hydrated();
            let role_known_missing =
                hydrated || cache.is_role_policy_known_missing(&tenant_id, &caller_role);
            let ov_known_missing = hydrated
                || uid_from_cache
                    .is_none_or(|uid| cache.is_user_override_known_missing(&tenant_id, uid));
            let has_v1 = cache.has_role_policies_for_tenant(&tenant_id)
                || cache.has_user_overrides_for_tenant(&tenant_id)
                || cached_role_pol.is_some()
                || cached_user_ov.is_some();

            if !role_known_missing || !ov_known_missing {
                CachedPermState::NeedRoleOrLegacyDb {
                    resolved_user_id: uid_from_cache,
                    check_role_policy_db: cached_role_pol.is_none() && !role_known_missing,
                    cached_user_override: cached_user_ov,
                    check_user_override_db: !ov_known_missing,
                }
            } else if has_v1 {
                let eff = narayani_auth::resolve_effective_policy(
                    &tenant_id,
                    uid_from_cache,
                    &caller_role,
                    cached_user_branch_id.as_deref(),
                    cached_role_pol.as_ref().map(|p| &p.inner_content),
                    cached_user_ov.as_ref().map(|o| &o.inner_content),
                );
                CachedPermState::Resolved(serde_json::to_value(eff).unwrap_or(Value::Null))
            } else if let Some(uid) = uid_from_cache {
                if let Some(p) = crate::access::get_active_permission_from_cache(&cache, uid) {
                    CachedPermState::Resolved(serde_json::to_value(p).unwrap_or(Value::Null))
                } else if let Some(cached_opt) = cache.get_cached_legacy_permission(uid) {
                    let val = match cached_opt {
                        Some(row) => crate::access::PermissionResource::from_database_resource(row)
                            .ok()
                            .and_then(|p| serde_json::to_value(p).ok())
                            .unwrap_or(Value::Null),
                        None => Value::Null,
                    };
                    CachedPermState::Resolved(val)
                } else if hydrated {
                    let eff = narayani_auth::resolve_effective_policy(
                        &tenant_id,
                        Some(uid),
                        &caller_role,
                        cached_user_branch_id.as_deref(),
                        None,
                        None,
                    );
                    if crate::permissions::synthesize_safe_role_baseline(&tenant_id, &caller_role)
                        .is_some()
                    {
                        CachedPermState::Resolved(serde_json::to_value(eff).unwrap_or(Value::Null))
                    } else {
                        CachedPermState::Resolved(Value::Null)
                    }
                } else {
                    CachedPermState::NeedRoleOrLegacyDb {
                        resolved_user_id: Some(uid),
                        check_role_policy_db: false,
                        cached_user_override: cached_user_ov,
                        check_user_override_db: false,
                    }
                }
            } else {
                CachedPermState::Unresolved
            }
        };

        let has_all_branches = caller_is_super_admin || tenant_ctx.has_all_branches();
        let sthaniya_branches = if has_all_branches {
            let kb = &cache.derived().known_branches;
            kb.ordered_tenants
                .iter()
                .filter_map(|slug| kb.tenant_display_by_slug.get(slug).cloned())
                .collect()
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
            None
        } else {
            tenant_ctx.sangh_branch().map(str::to_string)
        };

        let derived = cache.derived();
        let app_settings = if tenant_ctx.is_unrestricted_all_branches()
            && !cache
                .read_all(ResourceName::SettingResource)
                .map(|v| v.is_empty())
                .unwrap_or(true)
        {
            (*derived.default_settings).clone()
        } else if let Some(single_slug) = tenant_ctx.sangh_branch().and_then(|branch| {
            let toks = split_sangh_branches(branch);
            if toks.len() == 1 {
                let slug = normalize_tenant_slug(&toks[0]);
                (!slug.is_empty()).then_some(slug)
            } else {
                None
            }
        }) {
            if let Some(s) = derived.settings_by_tenant.get(&single_slug) {
                (**s).clone()
            } else {
                let scoped_settings_rows: Vec<&DatabaseResource> = cache
                    .read_all_scoped(ResourceName::SettingResource, &tenant_ctx)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|s| is_non_null_tombstone(s))
                    .collect();
                load_settings_from_resources(scoped_settings_rows)
                    .unwrap_or_else(|| (*cache.cached_settings_ref()).clone())
            }
        } else {
            let scoped_settings_rows: Vec<&DatabaseResource> = cache
                .read_all_scoped(ResourceName::SettingResource, &tenant_ctx)
                .unwrap_or_default()
                .into_iter()
                .filter(|s| is_non_null_tombstone(s))
                .collect();
            load_settings_from_resources(scoped_settings_rows)
                .unwrap_or_else(|| (*cache.cached_settings_ref()).clone())
        };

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

        let mut deduped_branches: Vec<BootstrapBranchDto> = Vec::with_capacity(branch_rows.len());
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

        BootstrapCacheSnapshot {
            instance_id,
            etag_hash,
            canon_bytes,
            etag,
            tenant_id,
            current_start,
            cached_user_row,
            perm_state,
            sthaniya_branches,
            has_all_branches,
            active_filter_branch,
            branches: deduped_branches,
            billing_entities: entity_dtos,
            app_settings,
            collapsed_branch_id_map: collapsed_ids,
        }
    };

    let BootstrapCacheSnapshot {
        instance_id,
        etag_hash,
        canon_bytes,
        etag,
        tenant_id,
        current_start,
        cached_user_row,
        perm_state,
        mut sthaniya_branches,
        has_all_branches,
        active_filter_branch,
        branches,
        billing_entities,
        mut app_settings,
        collapsed_branch_id_map,
    } = snap;

    let mut had_db_error = false;
    let user_row = if cached_user_row.is_some() {
        cached_user_row
    } else if let Some(uid) = claims_opt.as_ref().and_then(|c| c.user_id) {
        match crate::access::find_user_by_id_in_db(&s_data.db, uid).await {
            Ok(Some(u)) => {
                let mut cache = s_data.cache.write().await;
                if cache.user_version() > 0 {
                    cache.upsert_user_in_directory(u.clone());
                }
                Some(u)
            }
            Ok(None) => None,
            Err(_) => {
                had_db_error = true;
                None
            }
        }
    } else if let Some(ref c) = claims_opt {
        match crate::access::find_user_by_email_in_db(&s_data.db, &c.sub).await {
            Ok(Some(u)) => {
                let mut cache = s_data.cache.write().await;
                if cache.user_version() > 0 {
                    cache.upsert_user_in_directory(u.clone());
                }
                Some(u)
            }
            Ok(None) => None,
            Err(_) => {
                had_db_error = true;
                None
            }
        }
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
    let raw_user_branch_id = user_inner
        .and_then(crate::permissions::resolve_user_branch_id_from_value)
        .or_else(|| {
            claims_opt
                .as_ref()
                .and_then(|c| c.branch_id.clone())
                .filter(|s| !s.trim().is_empty())
        });
    let explicit_assigned_branch_id = raw_user_branch_id
        .as_deref()
        .map(|bid| collapsed_branch_id_map.get(bid).cloned().unwrap_or_else(|| bid.to_string()));

    let permissions_val: Value = match perm_state {
        CachedPermState::Resolved(v) => v,
        CachedPermState::Unresolved => Value::Null,
        CachedPermState::NeedRoleOrLegacyDb {
            resolved_user_id: cached_uid,
            check_role_policy_db,
            cached_user_override,
            check_user_override_db,
        } => {
            let effective_uid = resolved_user_id.or(cached_uid);
            let role_pol = if check_role_policy_db {
                match crate::permissions::find_role_policy_in_db(
                    &s_data.db,
                    &tenant_id,
                    &caller_role,
                )
                .await
                {
                    Ok(Some(pol)) => {
                        s_data.cache.write().await.upsert_role_policy(pol.clone());
                        Some(pol)
                    }
                    Ok(None) => {
                        s_data
                            .cache
                            .write()
                            .await
                            .mark_role_policy_missing(&tenant_id, &caller_role);
                        None
                    }
                    Err(_) => {
                        had_db_error = true;
                        None
                    }
                }
            } else {
                s_data
                    .cache
                    .read()
                    .await
                    .get_role_policy(&tenant_id, &caller_role)
                    .cloned()
            };

            let user_ov = if cached_user_override.is_some() {
                cached_user_override
            } else if check_user_override_db {
                if let Some(uid) = effective_uid {
                    match crate::permissions::find_user_override_in_db(&s_data.db, &tenant_id, uid)
                        .await
                    {
                        Ok(Some(ov)) => {
                            s_data
                                .cache
                                .write()
                                .await
                                .upsert_user_permission_override(ov.clone());
                            Some(ov)
                        }
                        Ok(None) => {
                            s_data
                                .cache
                                .write()
                                .await
                                .mark_user_override_missing(&tenant_id, uid);
                            None
                        }
                        Err(_) => {
                            had_db_error = true;
                            None
                        }
                    }
                } else {
                    None
                }
            } else {
                None
            };

            let has_v1 = {
                let cache = s_data.cache.read().await;
                cache.has_role_policies_for_tenant(&tenant_id)
                    || cache.has_user_overrides_for_tenant(&tenant_id)
                    || role_pol.is_some()
                    || user_ov.is_some()
            };

            if has_v1 {
                let eff = narayani_auth::resolve_effective_policy(
                    &tenant_id,
                    effective_uid,
                    &caller_role,
                    explicit_assigned_branch_id.as_deref(),
                    role_pol.as_ref().map(|p| &p.inner_content),
                    user_ov.as_ref().map(|o| &o.inner_content),
                );
                serde_json::to_value(eff).unwrap_or(Value::Null)
            } else if let Some(uid) = effective_uid {
                let (cached_legacy, hydrated) = {
                    let cache = s_data.cache.read().await;
                    if let Some(p) = crate::access::get_active_permission_from_cache(&cache, uid) {
                        (
                            Some(serde_json::to_value(p).unwrap_or(Value::Null)),
                            cache.is_permissions_hydrated(),
                        )
                    } else if let Some(cached_opt) = cache.get_cached_legacy_permission(uid) {
                        let val = match cached_opt {
                            Some(row) => {
                                crate::access::PermissionResource::from_database_resource(row)
                                    .ok()
                                    .and_then(|p| serde_json::to_value(p).ok())
                                    .unwrap_or(Value::Null)
                            }
                            None => Value::Null,
                        };
                        (Some(val), cache.is_permissions_hydrated())
                    } else {
                        (None, cache.is_permissions_hydrated())
                    }
                };

                if let Some(v) = cached_legacy {
                    v
                } else if hydrated {
                    if crate::permissions::synthesize_safe_role_baseline(&tenant_id, &caller_role)
                        .is_some()
                    {
                        let eff = narayani_auth::resolve_effective_policy(
                            &tenant_id,
                            Some(uid),
                            &caller_role,
                            explicit_assigned_branch_id.as_deref(),
                            None,
                            None,
                        );
                        serde_json::to_value(eff).unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    }
                } else {
                    match crate::access::find_permission_by_user_id_in_db(&s_data.db, uid).await {
                        Ok(Some(p)) => {
                            let db_res = p.to_database_resource();
                            s_data
                                .cache
                                .write()
                                .await
                                .cache_legacy_permission_read(uid, Some(db_res));
                            serde_json::to_value(p).unwrap_or(Value::Null)
                        }
                        Ok(None) => {
                            s_data
                                .cache
                                .write()
                                .await
                                .cache_legacy_permission_read(uid, None);
                            Value::Null
                        }
                        Err(_) => {
                            had_db_error = true;
                            Value::Null
                        }
                    }
                }
            } else {
                Value::Null
            }
        }
    };

    if has_all_branches && sthaniya_branches.is_empty() {
        sthaniya_branches = crate::access::collect_all_known_sthaniya_branches(&s_data).await;
    }

    let reconciled_branch_id = explicit_assigned_branch_id
        .filter(|bid| branches.is_empty() || branches.iter().any(|b| b.id == *bid))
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

    let fy_selector =
        generate_fiscal_year_selector(&app_settings.fiscal_year.selector, current_start);

    let payload = BootstrapPayloadDto {
        user: BootstrapUserDto {
            id: resolved_user_id,
            name: &user_name,
            email: &user_email,
            role: &caller_role,
            tenant_id: &tenant_id,
            branch_id: reconciled_branch_id.as_deref(),
        },
        permissions: &permissions_val,
        access: BootstrapAccessDto {
            is_super_admin: caller_is_super_admin,
            sthaniya_branches: &sthaniya_branches,
            all_branches: has_all_branches,
            can_select_all_branches: caller_is_super_admin,
            active_filter_branch: active_filter_branch.as_deref(),
        },
        branches: &branches,
        billing_entities: &billing_entities,
        fiscal_years: BootstrapFiscalYearsDto {
            current: &fy_selector.current_fiscal_year,
            selectable: &fy_selector.selectable_years,
            archived: &fy_selector.archived_years,
        },
        capabilities: BootstrapCapabilitiesDto {
            vehicle_reconciliation_v2: true,
        },
        settings_resolved: &app_settings,
    };

    let bytes = with_scratch_buf(|buf| {
        let _ = serde_json::to_writer(&mut *buf, &payload);
        Bytes::copy_from_slice(buf)
    });
    let gz = if !had_db_error {
        let (_, gz) = views_bytes_cache().insert_bytes_verified(
            (instance_id, "bootstrap", etag_hash),
            canon_bytes,
            etag.clone(),
            bytes.clone(),
            0,
        );
        gz
    } else {
        None
    };

    bytes_response_with_cache_control_req(&req, &etag, "private, no-cache", bytes, gz.as_ref())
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DashboardKpisDto {
    total_members: usize,
    active_members: usize,
    new_members: usize,
    displaced_members: usize,
    inactive_members: usize,
    blacklisted_members: usize,
    total_collection_amount: f64,
    total_receipts_count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IncomeTrendItemDto {
    month: String,
    label: String,
    amount: f64,
    count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PaymentMethodSummaryDto {
    method: String,
    amount: f64,
    count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FeeHeadSummaryDto {
    fee_head_id: String,
    name: String,
    amount: f64,
    count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehicleBreakdownItemDto {
    label: String,
    count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_other: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RecentBillingItemDto {
    id: String,
    receipt_number: String,
    vehicle_number: String,
    current_vehicle_number: String,
    vehicle_type: String,
    billing_category: String,
    tqms_vehicle_type: String,
    customer_name: String,
    total_amount: f64,
    billing_date: String,
    status: String,
    payment_method: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DashboardOverviewPayloadDto {
    fiscal_year: String,
    kpis: DashboardKpisDto,
    income_trend: Vec<IncomeTrendItemDto>,
    payment_methods: Vec<PaymentMethodSummaryDto>,
    fee_head_summary: Vec<FeeHeadSummaryDto>,
    vehicle_breakdown: Vec<VehicleBreakdownItemDto>,
    vehicle_breakdown_total_types: usize,
    recent_billings: Vec<RecentBillingItemDto>,
}

const DASHBOARD_OVERVIEW_RESOURCES: &[ResourceName] = &[
    ResourceName::SettingResource,
    ResourceName::BillingRuleResource,
    ResourceName::BillResource,
    ResourceName::VehicleResource,
    ResourceName::MemberResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::BranchResource,
];

pub async fn dashboard_overview_handler(
    req: HttpRequest,
    query: web::Query<DashboardOverviewQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(&s_data, DASHBOARD_OVERVIEW_RESOURCES).await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let users = ensure_user_directory_loaded_arc(&s_data).await;
    let today_date = current_date();
    let ymd_bytes = [
        (today_date.date.year as i32).to_le_bytes(),
        today_date.date.month.to_le_bytes(),
        today_date.date.day.to_le_bytes(),
    ];

    let (instance_id, derived, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let instance_id = cache.instance_id();
        let derived = cache.derived_snapshot();
        let requested_sangh = non_empty_opt(q.sangh_branch.as_deref());
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            requested_sangh,
        );
        let caller =
            resolve_caller_branch_context(claims_opt.as_ref(), &users, &cache.report_index);
        (instance_id, derived, tenant_ctx, caller)
    };
    let user_ver = derived.version_epoch.user_version;
    let caller_flags: [u8; 1] = [((caller.is_admin as u8) << 0)
        | ((caller.is_super_admin as u8) << 1)
        | ((caller.all_branches as u8) << 2)];
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        DASHBOARD_OVERVIEW_RESOURCES,
        b"dashboard/overview/v6",
        &[
            &user_ver.to_le_bytes(),
            &ymd_bytes[0],
            &ymd_bytes[1],
            &ymd_bytes[2],
            &caller_flags,
            caller.assigned_branch_id.as_deref().unwrap_or("").as_bytes(),
            caller.assigned_branch_name.as_deref().unwrap_or("").as_bytes(),
        ],
        &tenant_ctx,
        Some(&req),
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "dashboard/overview", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let db_vehicles = get_cached_db_vehicles(&s_data_c).await;
            let payload = {
                let cache = s_data_c.cache.read().await;
                let derived = cache.derived_snapshot();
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
                let blacklisted_members = buckets.blacklisted_count + buckets.non_member_blacklisted;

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
                        if !target_fy_canon.is_empty() && r.fiscal_year_canonical != target_fy_canon
                        {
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

                let start_bs_year = parse_fiscal_year_start(&buckets.fiscal_year).unwrap_or_else(
                    || cache.active_fiscal_year_for_tenant(&tenant_ctx).start_year,
                );
                let mut month_slots: Vec<(String, String, f64, usize)> = BS_FY_MONTHS
                    .iter()
                    .map(|&(m, label)| {
                        let bs_yr = if m >= 4 {
                            start_bs_year
                        } else {
                            start_bs_year + 1
                        };
                        (format!("{bs_yr}-{m:02}"), label.to_string(), 0.0, 0)
                    })
                    .collect();
                let mut slot_pos: FxHashMap<String, usize> = month_slots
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

                let income_trend: Vec<IncomeTrendItemDto> = month_slots
                    .into_iter()
                    .map(|(month, label, amount, count)| IncomeTrendItemDto {
                        month,
                        label,
                        amount: round2(amount),
                        count,
                    })
                    .collect();

                let mut payment_methods: Vec<PaymentMethodSummaryDto> = pm_map
                    .into_iter()
                    .map(|(method, (amount, count))| PaymentMethodSummaryDto {
                        method,
                        amount: round2(amount),
                        count,
                    })
                    .collect();
                payment_methods.sort_by(|a, b| {
                    b.amount
                        .partial_cmp(&a.amount)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });

                let mut fee_head_summary: Vec<FeeHeadSummaryDto> = fh_map
                    .into_values()
                    .map(|(fee_head_id, name, amount, count)| FeeHeadSummaryDto {
                        fee_head_id,
                        name,
                        amount: round2(amount),
                        count,
                    })
                    .collect();
                fee_head_summary.sort_by(|a, b| {
                    b.amount
                        .partial_cmp(&a.amount)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });

                let mut vt_counts: BTreeMap<String, usize> = BTreeMap::new();
                let vri = &derived.vehicle_read_index;
                if vri.built {
                    let tenant_indices = vri.indices_for_tenant(&tenant_ctx);
                    for &idx in tenant_indices.iter() {
                        let pv = &vri.vehicles[idx];
                        let trimmed = pv.vehicle_type.trim();
                        let label = if trimmed.is_empty() {
                            "Unknown"
                        } else {
                            trimmed
                        };
                        if let Some(cnt) = vt_counts.get_mut(label) {
                            *cnt += 1;
                        } else {
                            vt_counts.insert(label.to_string(), 1);
                        }
                    }
                } else {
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
                        if let Some(cnt) = vt_counts.get_mut(label) {
                            *cnt += 1;
                        } else {
                            vt_counts.insert(label.to_string(), 1);
                        }
                    }
                }
                let mut vehicle_breakdown: Vec<(String, usize)> =
                    vt_counts.into_iter().collect();
                vehicle_breakdown.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let vehicle_breakdown_total_types = vehicle_breakdown.len();
                let full_breakdown = q.full_breakdown.unwrap_or(false);
                let vehicle_breakdown_dto: Vec<VehicleBreakdownItemDto> =
                    if !full_breakdown && vehicle_breakdown.len() > 15 {
                        let mut trimmed: Vec<VehicleBreakdownItemDto> = vehicle_breakdown
                            .iter()
                            .take(15)
                            .map(|(label, count)| VehicleBreakdownItemDto {
                                label: label.clone(),
                                count: *count,
                                is_other: None,
                            })
                            .collect();
                        let other_count: usize =
                            vehicle_breakdown.iter().skip(15).map(|(_, c)| *c).sum();
                        if other_count > 0 {
                            trimmed.push(VehicleBreakdownItemDto {
                                label: "अन्य".to_string(),
                                count: other_count,
                                is_other: Some(true),
                            });
                        }
                        trimmed
                    } else {
                        vehicle_breakdown
                            .into_iter()
                            .map(|(label, count)| VehicleBreakdownItemDto {
                                label,
                                count,
                                is_other: None,
                            })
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
                let recent_billings: Vec<RecentBillingItemDto> = recent_slice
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
                        let (billing_cat, tqms_vt) = derived.resolve_canonical_vehicle_types(
                            tenant_ctx.sangh_branch(),
                            &r.vehicle_type,
                        );
                        RecentBillingItemDto {
                            id: r.receipt_id.to_string(),
                            receipt_number: r.receipt_number.clone(),
                            vehicle_number: r.vehicle_number.clone(),
                            current_vehicle_number: current_plate.to_string(),
                            vehicle_type: r.vehicle_type.clone(),
                            billing_category: billing_cat,
                            tqms_vehicle_type: tqms_vt,
                            customer_name: r.customer_name.clone(),
                            total_amount: round2(r.total_amount),
                            billing_date: r.billing_date_str.clone(),
                            status: r.status.clone(),
                            payment_method: r.payment_method.clone(),
                        }
                    })
                    .collect();

                DashboardOverviewPayloadDto {
                    fiscal_year: buckets.fiscal_year.clone(),
                    kpis: DashboardKpisDto {
                        total_members,
                        active_members,
                        new_members,
                        displaced_members,
                        inactive_members,
                        blacklisted_members,
                        total_collection_amount,
                        total_receipts_count,
                    },
                    income_trend,
                    payment_methods,
                    fee_head_summary,
                    vehicle_breakdown: vehicle_breakdown_dto,
                    vehicle_breakdown_total_types,
                    recent_billings,
                }
            };

            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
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

#[allow(dead_code)]
fn member_number_assignments_fingerprint(cache: &crate::cache::Cache) -> String {
    cache.member_number_assignments_version().to_string()
}

fn resolve_receipt_member_number(
    r: &ProjectedReceipt,
    cache: &crate::cache::Cache,
    history_alias: &HistoryAliasView,
    vehicle_aliases: &narayani_vehicle_history::VehicleAliasMap,
    latest_plate_index: &VehicleHistoryLatestNumberIndex,
) -> String {
    let tenant_slug = primary_sangh_branch(&r.sangh_branch)
        .map(|b| normalize_tenant_slug(&b))
        .unwrap_or_else(|| normalize_tenant_slug(&r.sangh_branch));
    if tenant_slug.is_empty() {
        return String::new();
    }

    let current_plate = latest_plate_index
        .resolve_latest_vehicle_number(
            None,
            (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
            (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
        )
        .unwrap_or("");

    let mut plates_buf: Vec<&str> = Vec::with_capacity(2 + r.extra_plates_norm.len());
    if !r.vehicle_number.is_empty() {
        plates_buf.push(r.vehicle_number.as_str());
    }
    if !current_plate.is_empty() && current_plate != r.vehicle_number {
        plates_buf.push(current_plate);
    }
    for ep in &r.extra_plates_norm {
        if !ep.is_empty() && !plates_buf.contains(&ep.as_str()) {
            plates_buf.push(ep.as_str());
        }
    }

    let mut candidate_keys = history_alias.candidate_keys(
        None,
        (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
        &plates_buf,
    );

    let mut push_unique = |k: String| {
        if !candidate_keys.contains(&k) {
            candidate_keys.push(k);
        }
    };

    if !r.vehicle_uid.is_empty() {
        push_unique(format!("vhist:{}", r.vehicle_uid));
    }
    for evid in &r.extra_vehicle_ids {
        let trimmed = evid.trim();
        if !trimmed.is_empty() {
            push_unique(format!("vid:{trimmed}"));
            for ek in history_alias.candidate_keys(None, Some(trimmed), &[]) {
                push_unique(ek);
            }
        }
    }
    for ep in &r.extra_plates_norm {
        let trimmed = ep.trim();
        if !trimmed.is_empty() {
            push_unique(format!("plate:{trimmed}"));
        }
    }
    for pl in &plates_buf {
        if let Some(norm) = normalize_vehicle_number(pl) {
            push_unique(format!("plate:{norm}"));
        }
    }
    if let Some(alias_res) = vehicle_aliases.resolve(
        (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
        (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
    ) {
        let mut target_plates: Vec<&str> =
            Vec::with_capacity(1 + alias_res.target.previous_vehicle_numbers.len());
        if !alias_res.target.vehicle_number.is_empty() {
            target_plates.push(alias_res.target.vehicle_number.as_str());
        }
        for pp in &alias_res.target.previous_vehicle_numbers {
            if !pp.is_empty() {
                target_plates.push(pp.as_str());
            }
        }
        for tk in history_alias.candidate_keys(
            alias_res.target.db_id.filter(|id| *id > 0),
            (!alias_res.target.vehicle_id.is_empty())
                .then_some(alias_res.target.vehicle_id.as_str()),
            &target_plates,
        ) {
            push_unique(tk);
        }
        for pl in &target_plates {
            if let Some(norm) = normalize_vehicle_number(pl) {
                push_unique(format!("plate:{norm}"));
            }
        }
    }

    if candidate_keys.is_empty() {
        return String::new();
    }

    cache
        .resolve_member_number_for_candidates(&tenant_slug, &candidate_keys)
        .map(|(_, m)| m)
        .unwrap_or_default()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BillCreatedByDto {
    id: String,
    username: String,
    name: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BillsListRowDto {
    id: String,
    receipt_number: String,
    billing_type: String,
    member_number: String,
    vehicle_uid: String,
    vehicle_number: String,
    current_vehicle_number: String,
    linked_vehicle_numbers: Vec<String>,
    vehicle_type: String,
    billing_category: String,
    tqms_vehicle_type: String,
    final_digits: String,
    customer_name: String,
    operator_name: String,
    phone: String,
    fiscal_year: String,
    branch_id: String,
    branch_code: String,
    branch_name: String,
    user_name: String,
    created_by_user_id: String,
    created_by: BillCreatedByDto,
    billing_date: String,
    valid_until: String,
    payment_method: String,
    status: String,
    total_amount: f64,
    printed_copy_count: usize,
    is_repaired: bool,
    repaired_at: Option<String>,
    repaired_reason: Option<String>,
    corrected_by: Option<String>,
    last_correction: Option<Value>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BillsListFilterOptionsDto {
    fiscal_years: Vec<String>,
    branches: Vec<String>,
    users: Vec<String>,
    payment_methods: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BillsListPayloadDto {
    total: usize,
    page: usize,
    page_size: usize,
    total_pages: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter_options: Option<BillsListFilterOptionsDto>,
    rows: Vec<BillsListRowDto>,
}

const BILLS_LIST_RESOURCES: &[ResourceName] = &[
    ResourceName::BillResource,
    ResourceName::BranchResource,
    ResourceName::BillingRuleResource,
    ResourceName::SettingResource,
    ResourceName::VehicleResource,
    ResourceName::MemberResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::PermissionResource,
];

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
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;

    let q = query.into_inner();
    let claims_opt = req.extensions().get::<Claims>().cloned();
    let users = ensure_user_directory_loaded_arc(&s_data).await;

    let need_branch_dim_refresh = {
        let cache = s_data.cache.read().await;
        cache.report_index.branches_by_id.is_empty()
            && cache
                .cache
                .get(&ResourceName::BranchResource)
                .is_some_and(|m| !m.is_empty())
    };
    if need_branch_dim_refresh {
        let mut cache_w = s_data.cache.write().await;
        cache_w.ensure_branches_and_settings_fresh();
    }

    let (
        bills_instance_id,
        derived_pre,
        assign_ver_pre,
        tenant_ctx,
        caller,
        eff_perm_opt,
        allowed_branch_names_lower,
        empty_branch_scope,
        eff_branch_fp,
        etag_hash,
        etag_stack,
        canon,
    ) = {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        let assign_ver = cache.member_number_assignments_version();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        let mut caller =
            resolve_caller_branch_context(claims_opt.as_ref(), &users, &cache.report_index);
        let eff_perm_opt =
            crate::permissions::resolve_effective_bill_read_branch_filter(&req, &cache);
        let mut allowed_names_lower: HashSet<String> = HashSet::new();
        let mut empty_branch_scope = false;
        let eff_branch_fp: String;

        if let Some(ref bfilter) = eff_perm_opt {
            eff_branch_fp = bfilter.cache_fp.clone();
            caller.policy_branch_scope = Some(bfilter.branch_scope.clone());
            empty_branch_scope = bfilter.empty;
            let mut tokens = bfilter.allowed_ids.clone();
            for nl in &bfilter.allowed_names_lower {
                allowed_names_lower.insert(nl.clone());
                tokens.push(nl.clone());
            }
            caller.allowed_branch_ids = tokens;
            caller.allowed_branch_names_lower = allowed_names_lower.iter().cloned().collect();
        } else {
            let perm_ver = cache.resource_version(ResourceName::PermissionResource);
            eff_branch_fp = format!("{perm_ver}:ALL_BRANCHES:*");
            caller.policy_branch_scope = Some("ALL_BRANCHES".to_string());
            caller.allowed_branch_ids.clear();
            caller.allowed_branch_names_lower.clear();
        }

        let user_ver = derived.version_epoch.user_version;
        let (etag_hash, etag_stack, canon) = views_etag_and_canon(
            &derived,
            BILLS_LIST_RESOURCES,
            b"bills/list/v10",
            &[
                &assign_ver.to_le_bytes(),
                &user_ver.to_le_bytes(),
                caller.assigned_branch_id.as_deref().unwrap_or("").as_bytes(),
                caller.assigned_branch_name.as_deref().unwrap_or("").as_bytes(),
                eff_branch_fp.as_bytes(),
            ],
            &tenant_ctx,
            Some(&req),
        );
        let bills_instance_id = cache.instance_id();
        (
            bills_instance_id,
            derived,
            assign_ver,
            tenant_ctx,
            caller,
            eff_perm_opt,
            allowed_names_lower,
            empty_branch_scope,
            eff_branch_fp,
            etag_hash,
            etag_stack,
            canon,
        )
    };
    let _ = (derived_pre, assign_ver_pre);

    if let Some(req_branch) = q
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    {
        let req_norm = normalize_key(req_branch);
        if let Some(ref bfilter) = eff_perm_opt {
            let allowed = bfilter
                .allowed_ids
                .iter()
                .any(|bid| bid.eq_ignore_ascii_case(req_branch))
                || allowed_branch_names_lower.contains(&req_norm);
            if !allowed {
                return HttpResponse::Forbidden().json(json!({
                    "success": false,
                    "code": "BRANCH_SCOPE_DENIED",
                    "message": format!(
                        "Forbidden: branch '{}' is outside your allowed branches [{}] (branchScope={}).",
                        req_branch,
                        bfilter.allowed_ids.join(", "),
                        bfilter.branch_scope
                    ),
                    "requiredBranch": req_branch,
                    "allowedBranches": bfilter.allowed_ids,
                }));
            }
        }
    }

    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }

    if let Some((hit, gz)) =
        views_bytes_cache().get_verified(&(bills_instance_id, "bills/list", etag_hash), &canon)
    {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    ensure_reports_fresh_if_needed(&s_data).await;
    spawn_member_number_backfill_if_needed(s_data.get_ref().clone()).await;

    let (post_etag_hash, post_etag_stack, post_canon) = {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        let assign_ver = cache.member_number_assignments_version();
        let user_ver = derived.version_epoch.user_version;
        views_etag_and_canon(
            &derived,
            BILLS_LIST_RESOURCES,
            b"bills/list/v9",
            &[
                &assign_ver.to_le_bytes(),
                &user_ver.to_le_bytes(),
                caller.assigned_branch_id.as_deref().unwrap_or("").as_bytes(),
                caller.assigned_branch_name.as_deref().unwrap_or("").as_bytes(),
                eff_branch_fp.as_bytes(),
            ],
            &tenant_ctx,
            Some(&req),
        )
    };
    let post_etag_str = unsafe { std::str::from_utf8_unchecked(&post_etag_stack) };
    let post_cache_key = (bills_instance_id, "bills/list", post_etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&post_cache_key, &post_canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let post_etag_owned = post_etag_str.to_owned();
    let post_canon_bytes = Bytes::copy_from_slice(&post_canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(post_cache_key, || async move {
            if let Some((hit, gz)) =
                views_bytes_cache().get_verified(&post_cache_key, &post_canon_bytes)
            {
                return (hit, gz);
            }
            let payload = {
                let cache = s_data_c.cache.read().await;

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
    let vri = &derived.vehicle_read_index;
    let hist_search_idx = derived.history_search_for_tenant(&tenant_ctx);
    let history_alias = get_history_alias_view(&cache);

    let search_raw_owned = q
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(narayani_core::normalize_ascii_digits);
    let search_raw = search_raw_owned.as_deref();
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let search_expansion = search_raw.map(|raw| {
        let mut exp = if !cache.is_history_dirty() {
            hist_search_idx.expand_query(raw)
        } else {
            let history_refs: Vec<&DatabaseResource> = cache
                .read_all_scoped(ResourceName::VehicleHistoryResource, &tenant_ctx)
                .unwrap_or_default();
            narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                history_refs.into_iter(),
                raw,
            )
        };
        let q_lower = raw.to_ascii_lowercase();
        let q_plate = normalize_vehicle_search(raw);
        let allow_partial = q_plate.len() >= 3;
        let tenant_indices = vri.indices_for_tenant(&tenant_ctx);
        for &idx in tenant_indices.iter() {
            let pv = &vri.vehicles[idx];
            if pv.is_merged {
                continue;
            }
            let alias_hit = derived.vehicle_aliases.resolve(
                (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                (!pv.vehicle_number.is_empty()).then_some(pv.vehicle_number.as_str()),
            );
            let mut hit = (!pv.vehicle_id.is_empty() && pv.vehicle_id_lower == q_lower)
                || pv
                    .vehicle_uid
                    .as_deref()
                    .is_some_and(|u| u.eq_ignore_ascii_case(raw))
                || (!q_plate.is_empty() && pv.search_plate == q_plate)
                || (allow_partial
                    && (pv.search_plate.contains(&q_plate)
                        || pv.current_vehicle_number.as_deref().is_some_and(|c| {
                            normalize_vehicle_search(c).contains(&q_plate)
                        })
                        || pv
                            .extra_plates_norm
                            .iter()
                            .any(|p| normalize_vehicle_search(p).contains(&q_plate))
                        || alias_hit.as_ref().is_some_and(|r| {
                            normalize_vehicle_search(&r.target.vehicle_number)
                                .contains(&q_plate)
                                || r.target
                                    .previous_vehicle_numbers
                                    .iter()
                                    .any(|p| normalize_vehicle_search(p).contains(&q_plate))
                        })))
                || pv.matches_expansion(&exp);
            // BE-02 (C6): If the searched plate directly matches an active VehicleResource with a
            // non-empty VehicleId, do not merge another distinct VehicleId's history into `exp`.
            let direct_active_vids: HashSet<String> = if !q_plate.is_empty() {
                vri.indices_for_tenant(&tenant_ctx)
                    .iter()
                    .filter_map(|&idx| {
                        let candidate = &vri.vehicles[idx];
                        if candidate.is_merged || candidate.vehicle_id.is_empty() {
                            return None;
                        }
                        if candidate.search_plate == q_plate {
                            Some(candidate.vehicle_id.clone())
                        } else {
                            None
                        }
                    })
                    .collect()
            } else {
                HashSet::new()
            };
            if !direct_active_vids.is_empty()
                && !pv.vehicle_id.is_empty()
                && !direct_active_vids.contains(&pv.vehicle_id)
            {
                continue;
            }
            if !hit {
                continue;
            }
            if !pv.vehicle_id.is_empty() {
                exp.matched_vehicle_ids.insert(pv.vehicle_id.clone());
            }
            for evid in &pv.extra_vehicle_ids {
                if !evid.is_empty()
                    && (direct_active_vids.is_empty() || direct_active_vids.contains(evid))
                {
                    exp.matched_vehicle_ids.insert(evid.clone());
                }
            }
            if let Some(ref uid) = pv.vehicle_uid {
                if !uid.is_empty() {
                    exp.matched_vehicle_uids.insert(uid.clone());
                }
            }
            for pl in std::iter::once(pv.vehicle_number.as_str())
                .chain(pv.current_vehicle_number.as_deref())
                .chain(pv.extra_plates_norm.iter().map(String::as_str))
            {
                if let Some(n) = narayani_core::normalize_vehicle_number(pl) {
                    exp.matched_norm_numbers.insert(n);
                }
                if let Some(c) = crate::vehicle_number::canonical_normalized_key(pl) {
                    exp.matched_canonical_norms.insert(c);
                }
            }
            if let Some(ref r) = alias_hit {
                let alias_vid_ok = direct_active_vids.is_empty()
                    || r.target.vehicle_id.is_empty()
                    || direct_active_vids.contains(&r.target.vehicle_id);
                if alias_vid_ok {
                    if !r.target.vehicle_id.is_empty() {
                        exp.matched_vehicle_ids.insert(r.target.vehicle_id.clone());
                    }
                    for pl in std::iter::once(r.target.vehicle_number.as_str())
                        .chain(r.target.previous_vehicle_numbers.iter().map(String::as_str))
                    {
                        if let Some(n) = narayani_core::normalize_vehicle_number(pl) {
                            exp.matched_norm_numbers.insert(n);
                        }
                        if let Some(c) = crate::vehicle_number::canonical_normalized_key(pl) {
                            exp.matched_canonical_norms.insert(c);
                        }
                    }
                }
            }
            if !cache.is_history_dirty() {
                let (hv, hn, hdb, ruid, _) = hist_search_idx.collect_identities(
                    pv.vehicle_uid.as_deref(),
                    (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                    (!pv.vehicle_number.is_empty()).then_some(pv.vehicle_number.as_str()),
                );
                let hist_ok = direct_active_vids.is_empty()
                    || hv.is_empty()
                    || hv.iter().any(|v| direct_active_vids.contains(v));
                if hist_ok {
                    exp.matched_vehicle_ids.extend(hv);
                    exp.matched_norm_numbers.extend(hn);
                    exp.matched_db_ids.extend(hdb);
                    if let Some(u) = ruid {
                        exp.matched_vehicle_uids.insert(u);
                    }
                }
            }
            // Silence unused warning in case future checks modify hit logic.
            hit = true;
            let _ = hit;
        }
        exp
    });

    let include_filter_options = q.include_filter_options.unwrap_or(true);
    let mut opt_fys: BTreeSet<String> = BTreeSet::new();
    let mut opt_branches: BTreeSet<String> = BTreeSet::new();
    let mut opt_users: BTreeSet<String> = BTreeSet::new();
    let mut opt_payment_methods: BTreeSet<String> = BTreeSet::new();

    if include_filter_options && !empty_branch_scope {
        let restricted_to_specific = !caller.is_super_admin
            && !caller.allowed_branch_ids.is_empty();
        for bdef in &cache.report_index.all_branches {
            if !bdef.is_active || bdef.name.trim().is_empty() {
                continue;
            }
            if !tenant_ctx.allows_branch(Some(&bdef.sangh_branch)) {
                continue;
            }
            if restricted_to_specific {
                let ok = caller
                    .allowed_branch_ids
                    .iter()
                    .any(|bid| bid.eq_ignore_ascii_case(&bdef.id))
                    || caller
                        .allowed_branch_names_lower
                        .iter()
                        .any(|bn| bn == &bdef.name_lower);
                if !ok {
                    continue;
                }
            } else if !caller.is_admin
                && !caller.is_super_admin
                && caller.policy_branch_scope.as_deref() != Some("ALL_BRANCHES")
            {
                let id_ok = caller
                    .assigned_branch_id
                    .as_deref()
                    .is_some_and(|bid| !bid.is_empty() && bid.eq_ignore_ascii_case(&bdef.id));
                let name_ok = caller
                    .assigned_branch_lower
                    .as_deref()
                    .is_some_and(|bl| !bl.is_empty() && bl == bdef.name_lower);
                if !id_ok && !name_ok {
                    continue;
                }
            }
            opt_branches.insert(bdef.name.trim().to_string());
        }
        for udef in &cache.report_index.users {
            if udef.status.eq_ignore_ascii_case("INACTIVE")
                || udef.status.eq_ignore_ascii_case("DELETED")
                || udef.status.eq_ignore_ascii_case("DISABLED")
            {
                continue;
            }
            if udef.is_super_admin && !caller.is_super_admin {
                continue;
            }
            let u_branch_ok = tenant_ctx.is_unrestricted_all_branches()
                || udef.all_branches
                || (!udef.sangh_branch.is_empty()
                    && tenant_ctx.allows_branch(Some(&udef.sangh_branch)))
                || udef
                    .sthaniya_branches
                    .iter()
                    .any(|b| tenant_ctx.allows_branch(Some(b)));
            if !u_branch_ok {
                continue;
            }
            let label = if !udef.name.trim().is_empty() {
                udef.name.trim()
            } else {
                udef.email.trim()
            };
            if !label.is_empty() {
                opt_users.insert(label.to_string());
            }
        }
    }

    let candidate_set = cache.report_index.candidate_ids_vec(
        tenant_ctx.sangh_branch(),
        (!include_filter_options).then_some(fy_canon.as_deref()).flatten(),
        None,
        None,
        None,
    );

    let sort_desc = !q
        .sort_dir
        .as_deref()
        .is_some_and(|d| d.trim().eq_ignore_ascii_case("asc"));
    let sort_by = q.sort_by.as_deref().unwrap_or("paymentDate").trim();
    let sort_by_member_number = sort_by.eq_ignore_ascii_case("memberNumber");

    let mut matched: Vec<(&ProjectedReceipt, String, Option<String>)> = Vec::new();
    let candidates_iter: Box<dyn Iterator<Item = &Arc<ProjectedReceipt>>> = match &candidate_set {
        Some(ids) => Box::new(
            ids.iter()
                .filter_map(|id| cache.report_index.receipts.get(id)),
        ),
        None => Box::new(cache.report_index.receipts.values()),
    };

    for r in candidates_iter {
        if empty_branch_scope {
            continue;
        }
        if !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
            continue;
        }
        if !caller.matches_receipt(r, None) {
            continue;
        }
        if include_filter_options {
            let has_active_branches = !opt_branches.is_empty();
            if !r.fiscal_year_canonical.is_empty() {
                opt_fys.insert(r.fiscal_year_canonical.clone());
            }
            // BE-14: Keep opt_branches strictly on canonical active branches when present.
            if !has_active_branches && !r.branch_name.trim().is_empty() {
                opt_branches.insert(r.branch_name.trim().to_string());
            }
            // BE-14: Resolve receipt creator to canonical active user display name rather than
            // emitting raw emails alongside names.
            let active_user_name = cache.report_index.users.iter().find_map(|udef| {
                if udef.status.eq_ignore_ascii_case("INACTIVE")
                    || udef.status.eq_ignore_ascii_case("DELETED")
                    || udef.status.eq_ignore_ascii_case("DISABLED")
                {
                    return None;
                }
                if udef.is_super_admin && !caller.is_super_admin {
                    return None;
                }
                let id_hit = !r.created_by_id.is_empty() && udef.id == r.created_by_id;
                let user_hit = !r.created_by_username.is_empty()
                    && (udef.email.eq_ignore_ascii_case(&r.created_by_username)
                        || normalize_key(&udef.name) == normalize_key(&r.created_by_username));
                (id_hit || user_hit)
                    .then(|| udef.name.trim())
                    .filter(|s| !s.is_empty())
            });
            if let Some(uname) = active_user_name {
                opt_users.insert(uname.to_string());
            } else if cache.report_index.users.is_empty() {
                if !r.created_by_name.trim().is_empty() {
                    opt_users.insert(r.created_by_name.trim().to_string());
                } else if !r.created_by_username.trim().is_empty() {
                    opt_users.insert(r.created_by_username.trim().to_string());
                }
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
        let mut resolved_member_number: Option<String> = None;
        if let Some(ref sl) = search_lower {
            let strip_rcp_sep = |s: &str| -> String {
                s.chars()
                    .filter(|c| !matches!(c, '.' | '-' | '/' | '_' | ' ' | '\t'))
                    .flat_map(char::to_lowercase)
                    .collect()
            };
            let sl_stripped = strip_rcp_sep(sl);
            let rcp_id_str = r.receipt_id.to_string();
            let latest_plate = latest_plate_index
                .resolve_latest_vehicle_number(
                    None,
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                )
                .unwrap_or(r.vehicle_number.as_str());
            let mut hit = rcp_id_str == *sl
                || r.receipt_number.to_ascii_lowercase().contains(sl)
                || (!sl_stripped.is_empty()
                    && strip_rcp_sep(&r.receipt_number).contains(&sl_stripped))
                || latest_plate.to_ascii_lowercase().contains(sl)
                || r.vehicle_number.to_ascii_lowercase().contains(sl)
                || r.customer_phone.to_ascii_lowercase().contains(sl)
                || r.branch_name.to_ascii_lowercase().contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = normalize_key(&r.customer_name).contains(sn)
                        || normalize_key(&r.operator_name).contains(sn)
                        || r.secondary_owners
                            .iter()
                            .any(|so| normalize_key(so).contains(sn))
                        || normalize_key(&r.receipt_number).contains(sn)
                        || normalize_key(&r.branch_name).contains(sn)
                        || normalize_key(&r.customer_phone).contains(sn)
                        || normalize_key(latest_plate).contains(sn)
                        || normalize_key(&r.vehicle_number).contains(sn);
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
                    exp.matches_identifiers_with_uid(
                        None,
                        (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                        (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                        (!r.vehicle_uid.is_empty()).then_some(r.vehicle_uid.as_str()),
                    ) || r.extra_vehicle_ids.iter().any(|evid| {
                        !evid.trim().is_empty()
                            && exp.matches_identifiers(None, Some(evid.as_str()), None)
                    }) || r.extra_plates_norm.iter().any(|ep| {
                        !ep.trim().is_empty()
                            && exp.matches_identifiers(None, None, Some(ep.as_str()))
                    })
                });
            }
            if !hit {
                let mn = resolve_receipt_member_number(
                    r.as_ref(),
                    &cache,
                    &history_alias,
                    &derived.vehicle_aliases,
                    latest_plate_index,
                );
                if mn.to_ascii_lowercase().contains(sl)
                    || search_norm
                        .as_deref()
                        .is_some_and(|sn| normalize_key(&mn).contains(sn))
                {
                    hit = true;
                }
                resolved_member_number = Some(mn);
            }
            // BE-13: Multi-word whitespace-tokenized AND search across owner/operator/secondary/receipt/vehicle fields.
            if !hit {
                let tokens: Vec<&str> = sl.split_whitespace().collect();
                if tokens.len() > 1 {
                    let mn_ref = resolved_member_number.as_deref().unwrap_or("");
                    let rcp_low = r.receipt_number.to_ascii_lowercase();
                    let rcp_flat = strip_rcp_sep(&r.receipt_number);
                    let lp_low = latest_plate.to_ascii_lowercase();
                    let vn_low = r.vehicle_number.to_ascii_lowercase();
                    let ph_low = r.customer_phone.to_ascii_lowercase();
                    let br_low = r.branch_name.to_ascii_lowercase();
                    let mn_low = mn_ref.to_ascii_lowercase();
                    let cn_norm = normalize_key(&r.customer_name);
                    let op_norm = normalize_key(&r.operator_name);
                    let so_norms: Vec<String> = r
                        .secondary_owners
                        .iter()
                        .map(|so| normalize_key(so))
                        .collect();
                    hit = tokens.iter().all(|tok| {
                        let tok_norm = normalize_key(tok);
                        let tok_flat = strip_rcp_sep(tok);
                        let tok_plate = normalize_vehicle_search(tok);
                        rcp_id_str == *tok
                            || rcp_low.contains(tok)
                            || (!tok_flat.is_empty() && rcp_flat.contains(&tok_flat))
                            || lp_low.contains(tok)
                            || vn_low.contains(tok)
                            || ph_low.contains(tok)
                            || br_low.contains(tok)
                            || mn_low.contains(tok)
                            || (!tok_norm.is_empty()
                                && (cn_norm.contains(&tok_norm)
                                    || op_norm.contains(&tok_norm)
                                    || so_norms.iter().any(|s| s.contains(&tok_norm))))
                            || (!tok_plate.is_empty()
                                && (r.vehicle_number_norm.contains(&tok_plate)
                                    || normalize_vehicle_search(latest_plate).contains(&tok_plate)))
                    });
                }
            }
            if !hit {
                continue;
            }
        }

        if sort_by_member_number && resolved_member_number.is_none() {
            resolved_member_number = Some(resolve_receipt_member_number(
                r.as_ref(),
                &cache,
                &history_alias,
                &derived.vehicle_aliases,
                latest_plate_index,
            ));
        }

        matched.push((r.as_ref(), r.vehicle_number.clone(), resolved_member_number));
    }

    // BE-13: Keep empty/None values sorted LAST regardless of sort_dir.
    let cmp_empty_last = |a_empty: bool,
                          b_empty: bool,
                          ord: std::cmp::Ordering,
                          tiebreak: std::cmp::Ordering| {
        match (a_empty, b_empty) {
            (true, true) => tiebreak,
            (true, false) => std::cmp::Ordering::Greater,
            (false, true) => std::cmp::Ordering::Less,
            (false, false) => {
                if sort_desc {
                    ord.reverse()
                } else {
                    ord
                }
            }
        }
    };
    let cmp_bills = |(a, a_vnum, a_mnum): &(&ProjectedReceipt, String, Option<String>),
                     (b, b_vnum, b_mnum): &(&ProjectedReceipt, String, Option<String>)| {
        let tie = a.receipt_id.cmp(&b.receipt_id);
        match sort_by {
            s if s.eq_ignore_ascii_case("receiptNumber") => cmp_empty_last(
                a.receipt_number.trim().is_empty(),
                b.receipt_number.trim().is_empty(),
                narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number).then_with(|| tie),
                tie,
            ),
            s if s.eq_ignore_ascii_case("totalAmount") => {
                let eff_a = if is_receipt_cancelled_status(&a.status) {
                    0.0
                } else {
                    a.total_amount
                };
                let eff_b = if is_receipt_cancelled_status(&b.status) {
                    0.0
                } else {
                    b.total_amount
                };
                let ord = eff_a.total_cmp(&eff_b).then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("vehicleNumber") => cmp_empty_last(
                a_vnum.trim().is_empty(),
                b_vnum.trim().is_empty(),
                narayani_core::natural_cmp(a_vnum, b_vnum).then_with(|| tie),
                tie,
            ),
            s if s.eq_ignore_ascii_case("memberNumber") => {
                let ma = a_mnum.as_deref().unwrap_or("");
                let mb = b_mnum.as_deref().unwrap_or("");
                cmp_empty_last(
                    ma.trim().is_empty(),
                    mb.trim().is_empty(),
                    narayani_core::natural_cmp(ma, mb).then_with(|| tie),
                    tie,
                )
            }
            s if s.eq_ignore_ascii_case("customer") || s.eq_ignore_ascii_case("customerName") => {
                let ord = a
                    .customer_name
                    .to_ascii_lowercase()
                    .cmp(&b.customer_name.to_ascii_lowercase())
                    .then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("status") => {
                let ord = a
                    .status
                    .to_ascii_uppercase()
                    .cmp(&b.status.to_ascii_uppercase())
                    .then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("validUntil") || s.eq_ignore_ascii_case("periodEnd") => {
                cmp_empty_last(
                    a.period_end.is_none(),
                    b.period_end.is_none(),
                    a.period_end.cmp(&b.period_end).then_with(|| tie),
                    tie,
                )
            }
            s if s.eq_ignore_ascii_case("finalDigits") => {
                let da = trailing_digits(a_vnum);
                let db = trailing_digits(b_vnum);
                cmp_empty_last(
                    da.is_empty(),
                    db.is_empty(),
                    da.parse::<u64>()
                        .unwrap_or(0)
                        .cmp(&db.parse::<u64>().unwrap_or(0))
                        .then_with(|| narayani_core::natural_cmp(a_vnum, b_vnum))
                        .then_with(|| tie),
                    tie,
                )
            }
            s if s.eq_ignore_ascii_case("billingDate") || s.eq_ignore_ascii_case("paymentDate") => {
                let da = a.billing_date.or(a.payment_date);
                let db = b.billing_date.or(b.payment_date);
                cmp_empty_last(
                    da.is_none(),
                    db.is_none(),
                    da.cmp(&db).then_with(|| tie),
                    tie,
                )
            }
            s if s.eq_ignore_ascii_case("branchName") || s.eq_ignore_ascii_case("branch") => {
                let ord = a.branch_name_lower.cmp(&b.branch_name_lower).then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("paymentMethod") => {
                let ord = a
                    .payment_method
                    .to_ascii_lowercase()
                    .cmp(&b.payment_method.to_ascii_lowercase())
                    .then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("userName") || s.eq_ignore_ascii_case("createdBy") => {
                let ua = if !a.created_by_name.is_empty() {
                    a.created_by_name.as_str()
                } else {
                    a.created_by_username.as_str()
                };
                let ub = if !b.created_by_name.is_empty() {
                    b.created_by_name.as_str()
                } else {
                    b.created_by_username.as_str()
                };
                let ord = cmp_ascii_ignore_case(ua, ub).then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("fiscalYear") => {
                let ord = a
                    .fiscal_year_canonical
                    .cmp(&b.fiscal_year_canonical)
                    .then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            s if s.eq_ignore_ascii_case("billingType") => {
                let ord = a.billing_type.cmp(&b.billing_type).then_with(|| tie);
                if sort_desc { ord.reverse() } else { ord }
            }
            _ => {
                let da = a.payment_date.or(a.billing_date);
                let db = b.payment_date.or(b.billing_date);
                cmp_empty_last(
                    da.is_none(),
                    db.is_none(),
                    da.cmp(&db)
                        .then_with(|| a.billing_date.cmp(&b.billing_date))
                        .then_with(|| tie),
                    tie,
                )
            }
        }
    };
    let end = (page.max(1) - 1)
        .saturating_mul(page_size)
        .saturating_add(page_size)
        .min(matched.len());
    if end > 0 && end < matched.len() {
        matched.select_nth_unstable_by(end - 1, cmp_bills);
        matched[..end].sort_unstable_by(cmp_bills);
    } else {
        matched.sort_unstable_by(cmp_bills);
    }

    let (page_slice, pagination) = paginate(&matched, page, page_size, 100);
    let rows: Vec<BillsListRowDto> = page_slice
        .into_iter()
        .map(|(r, display_vehicle_number, member_number_opt)| {
            let member_number = member_number_opt.clone().unwrap_or_else(|| {
                resolve_receipt_member_number(
                    r,
                    &cache,
                    &history_alias,
                    &derived.vehicle_aliases,
                    latest_plate_index,
                )
            });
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
            let mut linked_seen: HashSet<String> = HashSet::new();
            let mut linked_vehicle_numbers: Vec<String> = Vec::new();
            let mut push_linked = |plate: &str| {
                let t = plate.trim();
                if t.is_empty() {
                    return;
                }
                let k = normalize_vehicle_search(t);
                let dedup_key = if k.is_empty() {
                    t.to_ascii_lowercase()
                } else {
                    k
                };
                if linked_seen.insert(dedup_key) {
                    linked_vehicle_numbers.push(t.to_string());
                }
            };
            push_linked(&display_vehicle_number);
            push_linked(current_plate);
            for ep in &r.extra_plates_norm {
                push_linked(ep);
            }
            if !cache.is_history_dirty() {
                let (_, hist_plates, _, _, _) = hist_search_idx.collect_identities(
                    (!r.vehicle_uid.is_empty()).then_some(r.vehicle_uid.as_str()),
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                );
                for hp in hist_plates {
                    push_linked(&hp);
                }
            }
            if let Some(alias_res) = derived.vehicle_aliases.resolve(
                (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
            ) {
                push_linked(&alias_res.target.vehicle_number);
                for pp in &alias_res.target.previous_vehicle_numbers {
                    push_linked(pp);
                }
            }
            let (billing_cat, tqms_vt) = derived
                .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &r.vehicle_type);
            let final_digits = trailing_digits(&display_vehicle_number);
            BillsListRowDto {
                id: r.receipt_id.to_string(),
                receipt_number: r.receipt_number.clone(),
                billing_type: r.billing_type.clone(),
                member_number,
                vehicle_uid: r.vehicle_uid.clone(),
                vehicle_number: display_vehicle_number.clone(),
                current_vehicle_number: current_plate.to_string(),
                linked_vehicle_numbers,
                vehicle_type: r.vehicle_type.clone(),
                billing_category: billing_cat,
                tqms_vehicle_type: tqms_vt,
                final_digits,
                customer_name: r.customer_name.clone(),
                operator_name: r.operator_name.clone(),
                phone: r.customer_phone.clone(),
                fiscal_year: r.fiscal_year_canonical.clone(),
                branch_id: r.branch_id.clone(),
                branch_code: r.branch_code.clone(),
                branch_name: r.branch_name.clone(),
                user_name: user_name.clone(),
                created_by_user_id: r.created_by_id.clone(),
                created_by: BillCreatedByDto {
                    id: r.created_by_id.clone(),
                    username: r.created_by_username.clone(),
                    name: user_name,
                },
                billing_date: r.billing_date_str.clone(),
                valid_until: r.period_end_str.clone(),
                payment_method: r.payment_method.clone(),
                status: r.status.clone(),
                total_amount: round2(r.total_amount),
                printed_copy_count,
                is_repaired: r.is_repaired,
                repaired_at: r.repaired_at.clone(),
                repaired_reason: r.repaired_reason.clone(),
                corrected_by: r.corrected_by.clone(),
                last_correction: r.last_correction.clone(),
            }
        })
        .collect();

                BillsListPayloadDto {
                    total: pagination.total,
                    page: pagination.page,
                    page_size: pagination.page_size,
                    total_pages: pagination.total_pages,
                    filter_options: include_filter_options.then(|| BillsListFilterOptionsDto {
                        fiscal_years: opt_fys.into_iter().collect(),
                        branches: opt_branches.into_iter().collect(),
                        users: opt_users.into_iter().collect(),
                        payment_methods: opt_payment_methods.into_iter().collect(),
                    }),
                    rows,
                }
            };

            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                post_cache_key,
                post_canon_bytes,
                post_etag_owned,
                bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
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
    pub(crate) active_ids: HashSet<i32>,
    pub(crate) active_vids: HashSet<String>,
    pub(crate) active_plates: HashSet<String>,
    displaced_ids: HashSet<i32>,
    displaced_vids: HashSet<String>,
    displaced_plates: HashSet<String>,
}

const MEMBER_BUCKETS_RESOURCES: &[ResourceName] = &[
    ResourceName::SettingResource,
    ResourceName::BillingRuleResource,
    ResourceName::BillResource,
    ResourceName::VehicleResource,
    ResourceName::MemberResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::VehicleCategoryResource,
    ResourceName::BranchResource,
];

type MemberBucketsCacheKey = (
    u64,
    TenantContext,
    DashboardQueryKey,
    (i32, i32, i32),
    usize,
    u64,
);
static MEMBER_BUCKETS_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<MemberBucketsCacheKey, Arc<CachedMemberBuckets>>>,
> = OnceLock::new();

pub(crate) fn get_or_compute_member_buckets_cached(
    cache: &crate::cache::Cache,
    dash_query: &DashboardQuery,
    db_vehicles: &[DatabaseResource],
    today_date: narayani_date::Date,
    tenant_ctx: &TenantContext,
) -> Arc<CachedMemberBuckets> {
    let ver_hash = {
        let mut h = FxHasher::default();
        for &r in MEMBER_BUCKETS_RESOURCES {
            (r as u64).hash(&mut h);
            cache.resource_version(r).hash(&mut h);
        }
        h.finish()
    };
    let key: MemberBucketsCacheKey = (
        cache.instance_id(),
        tenant_ctx.clone(),
        DashboardQueryKey::from_query(dash_query),
        (today_date.date.year, today_date.date.month, today_date.date.day),
        db_vehicles.len(),
        ver_hash,
    );
    if !worker_local_cache_disabled() {
        thread_local! {
            static WORKER_LOCAL_BUCKETS: RefCell<Option<(MemberBucketsCacheKey, Arc<CachedMemberBuckets>)>> = const { RefCell::new(None) };
        }
        if let Some(hit) = WORKER_LOCAL_BUCKETS.with(|cell| {
            cell.borrow()
                .as_ref()
                .filter(|(k, _)| k == &key)
                .map(|(_, v)| Arc::clone(v))
        }) {
            return hit;
        }
        let lock =
            MEMBER_BUCKETS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
        if let Some(hit) = lock.read().get(&key).cloned() {
            WORKER_LOCAL_BUCKETS.with(|cell| {
                *cell.borrow_mut() = Some((key.clone(), Arc::clone(&hit)));
            });
            return hit;
        }
    } else {
        let lock =
            MEMBER_BUCKETS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
        if let Some(hit) = lock.read().get(&key).cloned() {
            return hit;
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
    let non_member_blacklisted = collect_non_member_and_deleted_blacklisted(
        cache,
        tenant_ctx,
        &m_ids,
        &m_vids,
        &m_plates,
    )
    .len();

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
    let lock = MEMBER_BUCKETS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    {
        let mut guard = lock.write();
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key.clone(), Arc::clone(&arc));
    }
    if !worker_local_cache_disabled() {
        thread_local! {
            static WORKER_LOCAL_BUCKETS_STORE: RefCell<Option<(MemberBucketsCacheKey, Arc<CachedMemberBuckets>)>> = const { RefCell::new(None) };
        }
        // Best-effort populate not strictly needed because next read populates WORKER_LOCAL_BUCKETS.
    }
    arc
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MembersCountsInnerDto {
    total: usize,
    active: usize,
    new: usize,
    inactive: usize,
    displaced: usize,
    blacklisted: usize,
    non_member_blacklisted: usize,
    all_blacklisted: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MembersCountsPayloadDto {
    fiscal_year: String,
    counts: MembersCountsInnerDto,
}

pub async fn members_counts_handler(
    req: HttpRequest,
    query: web::Query<DashboardQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(&s_data, MEMBER_BUCKETS_RESOURCES).await;

    let q = query.into_inner();
    let today_date = current_date();
    let ymd_bytes = [
        (today_date.date.year as i32).to_le_bytes(),
        today_date.date.month.to_le_bytes(),
        today_date.date.day.to_le_bytes(),
    ];
    let (counts_instance_id, derived, tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            q.requested_sangh_branch(),
        );
        (cache.instance_id(), cache.derived_snapshot(), tenant_ctx)
    };
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        MEMBER_BUCKETS_RESOURCES,
        b"members/counts/v5",
        &[&ymd_bytes[0], &ymd_bytes[1], &ymd_bytes[2]],
        &tenant_ctx,
        Some(&req),
    );
    let counts_etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, counts_etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            counts_etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (counts_instance_id, "members/counts", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    ensure_reports_fresh_if_needed(&s_data).await;
    let (post_etag_hash, post_etag_stack, post_canon) = {
        let cache = s_data.cache.read().await;
        let d = cache.derived_snapshot();
        views_etag_and_canon(
            &d,
            MEMBER_BUCKETS_RESOURCES,
            b"members/counts/v5",
            &[&ymd_bytes[0], &ymd_bytes[1], &ymd_bytes[2]],
            &tenant_ctx,
            Some(&req),
        )
    };
    let post_etag_str = unsafe { std::str::from_utf8_unchecked(&post_etag_stack) };
    let post_key = (counts_instance_id, "members/counts", post_etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&post_key, &post_canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let post_etag_owned = post_etag_str.to_owned();
    let post_canon_bytes = Bytes::copy_from_slice(&post_canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(post_key, || async move {
            if let Some((hit, gz)) =
                views_bytes_cache().get_verified(&post_key, &post_canon_bytes)
            {
                return (hit, gz);
            }
            let db_vehicles = get_cached_db_vehicles(&s_data_c).await;
            let payload = {
                let cache = s_data_c.cache.read().await;
                let buckets = get_or_compute_member_buckets_cached(
                    &cache,
                    &q,
                    &db_vehicles,
                    today_date,
                    &tenant_ctx,
                );
                MembersCountsPayloadDto {
                    fiscal_year: buckets.fiscal_year.clone(),
                    counts: MembersCountsInnerDto {
                        total: buckets.total_users.len(),
                        active: buckets.total_active_users.len(),
                        new: buckets.new_users.len(),
                        inactive: buckets.inactive_year.len(),
                        displaced: buckets.scoped_displaced.len(),
                        blacklisted: buckets.blacklisted_count,
                        non_member_blacklisted: buckets.non_member_blacklisted,
                        all_blacklisted: buckets.blacklisted_count + buckets.non_member_blacklisted,
                    },
                }
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                post_key,
                post_canon_bytes,
                post_etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

#[derive(Clone, Default)]
struct LatestReceiptInfo {
    vehicle_id: String,
    receipt_number: String,
    billing_date: String,
    period_end: String,
    period_end_date: Option<NaiveDate>,
    billing_months: i32,
    customer_name: String,
    operator_name: String,
    phone: String,
    address: String,
    vehicle_number: String,
    vehicle_type: String,
    branch_id: String,
    branch_code: String,
    branch_name: String,
    sangh_branch: String,
    fiscal_year: String,
    period_start: String,
    created_by_name: String,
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
    vehicle_number: String,
    vehicle_type: String,
}

type LatestReceiptCacheKey = (u64, TenantContext, u64, u64, u64, u64, usize, bool);
static LATEST_RECEIPT_CACHE: OnceLock<
    ParkingRwLock<
        FxHashMap<
            LatestReceiptCacheKey,
            Arc<(HashMap<String, LatestReceiptInfo>, HashMap<String, LatestReceiptInfo>)>,
        >,
    >,
> = OnceLock::new();

fn get_or_build_latest_receipts(
    cache: &crate::cache::Cache,
    tenant_ctx: &TenantContext,
    membership_only: bool,
) -> Arc<(HashMap<String, LatestReceiptInfo>, HashMap<String, LatestReceiptInfo>)> {
    let key: LatestReceiptCacheKey = (
        cache.instance_id(),
        tenant_ctx.clone(),
        cache.resource_version(ResourceName::BillResource),
        cache.resource_version(ResourceName::BranchResource),
        cache.resource_version(ResourceName::BillingRuleResource),
        cache.resource_version(ResourceName::VehicleCategoryResource),
        cache.report_index.receipts.len(),
        membership_only,
    );
    let lock = LATEST_RECEIPT_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    if let Some(hit) = lock.read().get(&key) {
        return Arc::clone(hit);
    }
    let built = Arc::new(build_latest_receipt_by_vehicle(
        &cache.report_index,
        tenant_ctx,
        membership_only,
    ));
    let mut guard = lock.write();
    if guard.len() >= 32 {
        guard.clear();
    }
    guard.insert(key, Arc::clone(&built));
    built
}

fn build_latest_receipt_by_vehicle(
    report_index: &ReportIndex,
    tenant_ctx: &TenantContext,
    membership_only: bool,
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
        if membership_only && r.billing_type.eq_ignore_ascii_case("GENERAL") {
            continue;
        }
        if !tenant_ctx.allows_branch(Some(&r.sangh_branch)) {
            continue;
        }
        let sort_d = r.period_end.or(r.billing_date).or(r.payment_date);
        let make_info = || LatestReceiptInfo {
            vehicle_id: r.vehicle_id.clone(),
            receipt_number: r.receipt_number.clone(),
            billing_date: r.billing_date_str.clone(),
            period_end: r.period_end_str.clone(),
            period_end_date: r.period_end,
            billing_months: r.billing_months,
            customer_name: r.customer_name.clone(),
            operator_name: r.operator_name.clone(),
            phone: r.customer_phone.clone(),
            address: r.address.clone(),
            vehicle_number: r.vehicle_number.clone(),
            vehicle_type: r.vehicle_type.clone(),
            branch_id: r.branch_id.clone(),
            branch_code: r.branch_code.clone(),
            branch_name: r.branch_name.clone(),
            sangh_branch: r.sangh_branch.clone(),
            fiscal_year: if !r.fiscal_year_canonical.is_empty() {
                r.fiscal_year_canonical.clone()
            } else {
                r.fiscal_year_id.clone()
            },
            period_start: r.period_start_str.clone(),
            created_by_name: if !r.created_by_name.is_empty() {
                r.created_by_name.clone()
            } else {
                r.created_by_username.clone()
            },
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
        if !r.vehicle_number.is_empty() {
            if let Some(ck) = canonical_normalized_key(&r.vehicle_number) {
                if ck != r.vehicle_number_norm {
                    match by_plate.get_mut(&ck) {
                        None => {
                            by_plate.insert(ck, (sort_d, r.receipt_id, make_info()));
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
    let vid_trimmed = vehicle_id.trim();
    if !vid_trimmed.is_empty() {
        if let Some(info) = by_vid.get(vid_trimmed) {
            return Some(info);
        }
    }
    let plate_hit = normalize_vehicle_number(vehicle_number)
        .and_then(|norm| by_plate.get(&norm))
        .or_else(|| canonical_normalized_key(vehicle_number).and_then(|c| by_plate.get(&c)));
    if let Some(info) = plate_hit {
        let info_vid = info.vehicle_id.trim();
        if !vid_trimmed.is_empty() && !info_vid.is_empty() && !vid_trimmed.eq_ignore_ascii_case(info_vid) {
            return None;
        }
        return Some(info);
    }
    None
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
    #[serde(default)]
    pub owner_count: usize,
    #[serde(default)]
    pub paper_owner_name: String,
    #[serde(default)]
    pub citizenship_number: String,
    #[serde(default)]
    pub fiscal_year_name: String,
    #[serde(default)]
    pub branch_name: String,
    #[serde(default)]
    pub bill_number: String,
    #[serde(default)]
    pub billing_date: String,
    #[serde(default)]
    pub period_start: String,
    #[serde(default)]
    pub bill_issuer: String,
    #[serde(default)]
    pub blacklisted_reason: Option<String>,
    #[serde(default)]
    pub blacklisted_at: Option<String>,
    #[serde(default)]
    pub blacklisted_by: Option<String>,
    #[serde(default)]
    pub blacklist_source: Option<String>,
    #[serde(default)]
    pub blacklist_removal_reason: Option<String>,
    #[serde(default)]
    pub displaced_reason: Option<String>,
    #[serde(default)]
    pub displaced_at: Option<String>,
    #[serde(default)]
    pub displaced_by: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub status: String,
    #[serde(default)]
    pub billing_status: String,
    #[serde(default)]
    pub is_active: bool,
    pub valid_until: String,
    pub phone: String,
    pub email: String,
    pub address: String,
    pub registration_date: String,
    pub is_displaced: bool,
    pub is_blacklisted: bool,
    #[serde(default)]
    pub is_billing_member: bool,
    #[serde(default)]
    pub current_tags: Vec<String>,
}

impl MemberRowDto {
    pub fn into_json(self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

pub(crate) fn collect_non_member_and_deleted_blacklisted(
    cache: &crate::cache::Cache,
    tenant_ctx: &TenantContext,
    m_ids: &HashSet<i32>,
    m_vids: &HashSet<String>,
    m_plates: &HashSet<String>,
) -> Vec<DatabaseResource> {
    let mut out: Vec<DatabaseResource> = Vec::new();
    let mut existing_vids: HashSet<String> = m_vids
        .iter()
        .map(|v| narayani_core::normalize_ascii_digits(v).to_ascii_lowercase())
        .filter(|v| !v.is_empty())
        .collect();
    let mut existing_plates: HashSet<String> = m_plates.iter().cloned().collect();
    // BE-23: Expand history aliases so renamed billed vehicles aren't misclassified as non-member.
    let history_alias = get_history_alias_view(cache);
    for mv in m_vids {
        let (hv, hp) = history_alias.all_vids_and_plates_for(None, Some(mv.as_str()), &[]);
        for v in hv {
            let vl = narayani_core::normalize_ascii_digits(&v).to_ascii_lowercase();
            if !vl.is_empty() {
                existing_vids.insert(vl);
            }
        }
        for p in hp {
            if let Some(n) = normalize_vehicle_number(&p) {
                existing_plates.insert(n);
            }
            if let Some(c) = canonical_normalized_key(&p) {
                existing_plates.insert(c);
            }
        }
    }
    for mp in m_plates {
        let (hv, hp) = history_alias.all_vids_and_plates_for(None, None, &[mp.as_str()]);
        for v in hv {
            let vl = narayani_core::normalize_ascii_digits(&v).to_ascii_lowercase();
            if !vl.is_empty() {
                existing_vids.insert(vl);
            }
        }
        for p in hp {
            if let Some(n) = normalize_vehicle_number(&p) {
                existing_plates.insert(n);
            }
            if let Some(c) = canonical_normalized_key(&p) {
                existing_plates.insert(c);
            }
        }
    }
    let mut seen_db_ids: HashSet<i32> = HashSet::new();

    for v in cache
        .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
        .unwrap_or_default()
    {
        if !is_non_null_tombstone(v) {
            continue;
        }
        let Some(inner) = v.inner_content.as_ref() else {
            continue;
        };
        if crate::vehicle_reconciliation::is_merged_vehicle(inner) {
            continue;
        }
        if !is_vehicle_blacklisted(inner) {
            continue;
        }
        if vehicle_matches_member_key_set(v, m_ids, m_vids, m_plates) {
            continue;
        }
        if let Some(id) = v.id {
            if !seen_db_ids.insert(id) {
                continue;
            }
        }
        let vid_lc = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
            .map(|s| narayani_core::normalize_ascii_digits(&s).to_ascii_lowercase())
            .filter(|s| !s.is_empty());
        let p_str = s_field(inner, &["VehicleNumber", "NormalizedVehicleNumber", "vehicleNumber"]);
        let p_norm = (!p_str.is_empty())
            .then(|| normalize_vehicle_number(&p_str))
            .flatten();
        let p_canon = (!p_str.is_empty())
            .then(|| canonical_normalized_key(&p_str))
            .flatten();
        let dup_vid = vid_lc.as_deref().is_some_and(|vl| existing_vids.contains(vl));
        let dup_plate = !dup_vid
            && vid_lc.is_none()
            && (p_norm.as_deref().is_some_and(|pn| existing_plates.contains(pn))
                || p_canon.as_deref().is_some_and(|pc| existing_plates.contains(pc)));
        if dup_vid || dup_plate {
            continue;
        }
        if let Some(vl) = vid_lc {
            existing_vids.insert(vl);
        }
        if let Some(pn) = p_norm {
            existing_plates.insert(pn);
        }
        if let Some(pc) = p_canon {
            existing_plates.insert(pc);
        }
        out.push(v.clone());
    }

    for h in cache
        .read_all_scoped(ResourceName::VehicleHistoryResource, tenant_ctx)
        .unwrap_or_default()
    {
        let Some(h_inner) = h.inner_content.as_ref() else {
            continue;
        };
        let has_bl_tag = h_inner
            .get("currentTags")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().any(|t| {
                    t.as_str()
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("blacklisted"))
                })
            });
        if !has_bl_tag {
            continue;
        }
        let h_vid = extract_string_or_int(h_inner.get("currentVehicleId")).unwrap_or_default();
        let h_vid_lc = narayani_core::normalize_ascii_digits(&h_vid).to_ascii_lowercase();
        let h_plate = h_inner
            .get("currentVehicleNumber")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let h_plate_norm = normalize_vehicle_number(&h_plate).unwrap_or_default();
        let h_plate_canon = canonical_normalized_key(&h_plate).unwrap_or_default();
        if (!h_vid_lc.is_empty() && existing_vids.contains(&h_vid_lc))
            || (!h_plate_norm.is_empty() && existing_plates.contains(&h_plate_norm))
            || (!h_plate_canon.is_empty() && existing_plates.contains(&h_plate_canon))
        {
            continue;
        }
        if !h_vid_lc.is_empty() {
            existing_vids.insert(h_vid_lc);
        }
        if !h_plate_norm.is_empty() {
            existing_plates.insert(h_plate_norm);
        }
        if !h_plate_canon.is_empty() {
            existing_plates.insert(h_plate_canon);
        }
        let snap = h_inner
            .get("head")
            .and_then(|hd| hd.get("snapshot").or_else(|| hd.get("before")))
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let mut synth = snap.as_object().cloned().unwrap_or_default();
        if !h_vid.is_empty() {
            synth
                .entry("VehicleId".to_string())
                .or_insert_with(|| Value::String(h_vid.clone()));
        }
        if !h_plate.is_empty() {
            synth
                .entry("VehicleNumber".to_string())
                .or_insert_with(|| Value::String(h_plate.clone()));
        }
        synth.insert("isBlacklisted".to_string(), Value::Bool(true));
        synth.insert("status".to_string(), Value::String("BLACKLISTED".to_string()));
        synth
            .entry("blacklistSource".to_string())
            .or_insert_with(|| Value::String("HISTORY_DELETED".to_string()));
        if let Some(reason) = h_inner
            .get("head")
            .and_then(|hd| hd.get("reason"))
            .filter(|v| v.is_string())
        {
            synth
                .entry("blacklistedReason".to_string())
                .or_insert_with(|| reason.clone());
        }
        synth.insert(
            "operationalMetadata".to_string(),
            json!({
                "isBlacklisted": true,
                "blacklistedReason": synth.get("blacklistedReason").cloned().unwrap_or(Value::Null),
                "blacklistedAt": h_inner.get("head").and_then(|hd| hd.get("timestamp")).cloned().unwrap_or(Value::Null),
                "blacklistedBy": h_inner.get("head").and_then(|hd| hd.get("changedBy")).cloned().unwrap_or(Value::Null),
                "blacklistSource": synth.get("blacklistSource").cloned().unwrap_or(json!("HISTORY_DELETED")),
                "managementTags": ["blacklisted"],
            }),
        );
        out.push(DatabaseResource {
            id: h.id.map(|i| -i),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(Value::Object(synth)),
            external_content: h.external_content.clone(),
            sangh_branch: h.sangh_branch.clone(),
        });
    }

    out
}

pub(crate) fn collect_scoped_displaced_members<'a>(
    cache: &'a crate::cache::Cache,
    tenant_ctx: &TenantContext,
    bucket_displaced: &[&'a DatabaseResource],
) -> Vec<&'a DatabaseResource> {
    let displaced_enabled =
        crate::settings::is_displaced_tagging_enabled_for_tenant_in_cache(cache, tenant_ctx);
    if !displaced_enabled {
        return Vec::new();
    }
    let mut combined: Vec<&'a DatabaseResource> = Vec::new();
    let mut seen_db_ids: HashSet<i32> = HashSet::new();
    let mut seen_vids: HashSet<String> = HashSet::new();
    let mut seen_plates: HashSet<String> = HashSet::new();

    let mut try_push = |v: &'a DatabaseResource| {
        if let Some(inner) = v.inner_content.as_ref() {
            if crate::vehicle_reconciliation::is_merged_vehicle(inner) {
                return;
            }
            if let Some(id) = v.id {
                if seen_db_ids.contains(&id) {
                    return;
                }
            }
            let vid_lc = extract_string_or_int(inner.get("VehicleId"))
                .or_else(|| extract_string_or_int(inner.get("vehicleId")))
                .map(|s| narayani_core::normalize_ascii_digits(&s).to_ascii_lowercase())
                .filter(|s| !s.is_empty());
            let p_str = s_field(inner, &["VehicleNumber", "NormalizedVehicleNumber", "vehicleNumber"]);
            let p_norm = (!p_str.is_empty())
                .then(|| normalize_vehicle_number(&p_str))
                .flatten();
            let p_canon = (!p_str.is_empty())
                .then(|| canonical_normalized_key(&p_str))
                .flatten();
            let dup_vid = vid_lc.as_deref().is_some_and(|vl| seen_vids.contains(vl));
            let dup_plate = !dup_vid
                && vid_lc.is_none()
                && (p_norm.as_deref().is_some_and(|pn| seen_plates.contains(pn))
                    || p_canon.as_deref().is_some_and(|pc| seen_plates.contains(pc)));
            if dup_vid || dup_plate {
                return;
            }
            if let Some(id) = v.id {
                seen_db_ids.insert(id);
            }
            if let Some(vl) = vid_lc {
                seen_vids.insert(vl);
            }
            if let Some(pn) = p_norm {
                seen_plates.insert(pn);
            }
            if let Some(pc) = p_canon {
                seen_plates.insert(pc);
            }
        }
        combined.push(v);
    };

    for v in cache
        .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
        .unwrap_or_default()
    {
        if is_non_null_tombstone(v)
            && v.inner_content.as_ref().is_some_and(is_vehicle_displaced)
        {
            try_push(v);
        }
    }
    for legacy_disp in bucket_displaced.iter().copied() {
        try_push(legacy_disp);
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

fn parse_vehicle_cache_sort_key(
    res: &DatabaseResource,
) -> (Option<chrono::DateTime<chrono::Utc>>, i64, Option<chrono::DateTime<chrono::Utc>>, i32) {
    let updated_ts = res
        .inner_content
        .as_ref()
        .and_then(|i| {
            i.get("updatedAt")
                .or_else(|| i.get("updated_at"))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            res.external_content
                .as_ref()
                .and_then(|e| e.get("updatedTime").or_else(|| e.get("updatedAt")))
                .and_then(Value::as_str)
        })
        .and_then(|raw| {
            chrono::DateTime::parse_from_rfc3339(raw.trim())
                .ok()
                .map(|dt| dt.with_timezone(&chrono::Utc))
        });
    let version = res
        .inner_content
        .as_ref()
        .and_then(|i| i.get("version").or_else(|| i.get("Version")))
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    let created_ts = res
        .external_content
        .as_ref()
        .and_then(|e| e.get("createdTime"))
        .and_then(Value::as_str)
        .or_else(|| {
            res.inner_content
                .as_ref()
                .and_then(|i| i.get("createdAt").and_then(Value::as_str))
        })
        .and_then(|raw| {
            chrono::DateTime::parse_from_rfc3339(raw.trim())
                .ok()
                .map(|dt| dt.with_timezone(&chrono::Utc))
        });
    (updated_ts, version, created_ts, res.id.unwrap_or(0))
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
        .filter(|v| {
            is_non_null_tombstone(v)
                && v.inner_content
                    .as_ref()
                    .is_some_and(|i| !crate::vehicle_reconciliation::is_merged_vehicle(i))
        })
        .collect();
    cached_vehicles.sort_unstable_by(|a, b| {
        parse_vehicle_cache_sort_key(b).cmp(&parse_vehicle_cache_sort_key(a))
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MembersListPayloadDto<'a> {
    fiscal_year: &'a str,
    tab: &'a str,
    total: usize,
    page: usize,
    page_size: usize,
    total_pages: usize,
    rows: &'a [&'a MemberRowDto],
}

pub async fn members_list_handler(
    req: HttpRequest,
    query: web::Query<MembersListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    ensure_cache_buckets_loaded(&s_data, MEMBER_BUCKETS_RESOURCES).await;

    let q = query.into_inner();
    let today_date = current_date();
    let ymd_bytes = [
        (today_date.date.year as i32).to_le_bytes(),
        today_date.date.month.to_le_bytes(),
        today_date.date.day.to_le_bytes(),
    ];
    let (members_instance_id, derived, assign_ver, tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let instance_id = cache.instance_id();
        let derived = cache.derived_snapshot();
        let assign_ver = cache.member_number_assignments_version();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        (instance_id, derived, assign_ver, tenant_ctx)
    };
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        MEMBER_BUCKETS_RESOURCES,
        b"members/list/v12",
        &[
            &assign_ver.to_le_bytes(),
            &ymd_bytes[0],
            &ymd_bytes[1],
            &ymd_bytes[2],
        ],
        &tenant_ctx,
        Some(&req),
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (members_instance_id, "members/list", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }
    ensure_reports_fresh_if_needed(&s_data).await;
    spawn_member_number_backfill_if_needed(s_data.get_ref().clone()).await;

    let (post_etag_hash, post_etag_stack, post_canon) = {
        let cache = s_data.cache.read().await;
        let d = cache.derived_snapshot();
        let av = cache.member_number_assignments_version();
        views_etag_and_canon(
            &d,
            MEMBER_BUCKETS_RESOURCES,
            b"members/list/v12",
            &[&av.to_le_bytes(), &ymd_bytes[0], &ymd_bytes[1], &ymd_bytes[2]],
            &tenant_ctx,
            Some(&req),
        )
    };
    let post_etag_str = unsafe { std::str::from_utf8_unchecked(&post_etag_stack) };
    let post_key = (members_instance_id, "members/list", post_etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&post_key, &post_canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let post_etag_owned = post_etag_str.to_owned();
    let post_canon_bytes = Bytes::copy_from_slice(&post_canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(post_key, || async move {
            if let Some((hit, gz)) =
                views_bytes_cache().get_verified(&post_key, &post_canon_bytes)
            {
                return (hit, gz);
            }
            let db_vehicles = get_cached_db_vehicles(&s_data_c).await;

            let dash_query = DashboardQuery {
                fiscal_year: q.fiscal_year.clone(),
                sangh_branch: q.sangh_branch.clone(),
                ..Default::default()
            };
            let tab = q.tab.as_deref().unwrap_or("all").trim();
            let tab_lower = tab.to_ascii_lowercase();
            let canonical_tab = match tab_lower.as_str() {
                "active" => "active",
                "new" => "new",
                "inactive" => "inactive",
                "displaced" => "displaced",
                "blacklisted" => "blacklisted",
                "nonmemberblacklisted" | "non_member_blacklisted" => "nonmemberblacklisted",
                "allblacklisted" | "all_blacklisted" | "all-blacklisted" => "allblacklisted",
                _ => "all",
            };

            let cached_unsearched = get_cached_materialized_members(
                &s_data_c,
                &dash_query,
                &db_vehicles,
                today_date,
                &tenant_ctx,
                canonical_tab,
            )
            .await;

            let (fiscal_year_str, base_rows_arc): (String, Arc<Vec<MemberRowDto>>) =
                if let Some(hit) = cached_unsearched {
                    (hit.0.clone(), Arc::clone(&hit.1))
                } else {
                    let ctx = prepare_member_enrichment_context(
                        &s_data_c,
                        &dash_query,
                        &db_vehicles,
                        &tenant_ctx,
                        None,
                    )
                    .await;

                    let unsearched_rows = match canonical_tab {
                        "active" => {
                            materialize_member_rows(&s_data_c, &ctx, &ctx.total_active_users, false)
                                .await
                        }
                        "new" => {
                            materialize_member_rows(&s_data_c, &ctx, &ctx.new_users, false).await
                        }
                        "inactive" => {
                            materialize_member_rows(&s_data_c, &ctx, &ctx.inactive_year, false)
                                .await
                        }
                        "displaced" => {
                            materialize_member_rows(&s_data_c, &ctx, &ctx.scoped_displaced, false)
                                .await
                        }
                        "blacklisted" | "nonmemberblacklisted" | "allblacklisted" => {
                            let include_members = canonical_tab != "nonmemberblacklisted";
                            let include_non_members = canonical_tab != "blacklisted";
                            let mut sources: Vec<DatabaseResource> = if include_members {
                                ctx.total_users
                                    .iter()
                                    .filter(|v| {
                                        v.inner_content.as_ref().is_some_and(is_vehicle_blacklisted)
                                    })
                                    .cloned()
                                    .collect()
                            } else {
                                Vec::new()
                            };
                            if include_non_members {
                                let extra = {
                                    let cache = s_data_c.cache.read().await;
                                    collect_non_member_and_deleted_blacklisted(
                                        &cache,
                                        &tenant_ctx,
                                        &ctx.m_ids,
                                        &ctx.m_vids,
                                        &ctx.m_plates,
                                    )
                                };
                                sources.extend(extra);
                            }
                            materialize_member_rows(&s_data_c, &ctx, &sources, false).await
                        }
                        _ => {
                            materialize_member_rows(&s_data_c, &ctx, &ctx.total_users, false).await
                        }
                    };

                    let rows_arc = Arc::new(unsearched_rows);
                    store_cached_materialized_members(
                        &s_data_c,
                        &dash_query,
                        &db_vehicles,
                        today_date,
                        &tenant_ctx,
                        canonical_tab,
                        ctx.fiscal_year.clone(),
                        Arc::clone(&rows_arc),
                    )
                    .await;
                    (ctx.fiscal_year.clone(), rows_arc)
                };

            let search_raw = q.search.as_deref().map(str::trim).filter(|s| !s.is_empty());
            let mut row_refs: Vec<&MemberRowDto> = if let Some(s_raw) = search_raw {
                let s_ascii = narayani_core::normalize_ascii_digits(s_raw);
                let search_lower = s_ascii.to_ascii_lowercase();
                let search_norm = normalize_key(&s_ascii);
                let search_plate = normalize_vehicle_search(&s_ascii);
                let (search_expansion, derived) = {
                    let cache = s_data_c.cache.read().await;
                    let derived = cache.derived_snapshot();
                    let exp = if !cache.is_history_dirty() {
                        derived
                            .history_search_for_tenant(&tenant_ctx)
                            .expand_query(&s_ascii)
                    } else {
                        let history_borrowed = cache
                            .read_all(ResourceName::VehicleHistoryResource)
                            .unwrap_or_default();
                        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                            history_borrowed.into_iter(),
                            &s_ascii,
                        )
                    };
                    (exp, derived)
                };
                let vri = &derived.vehicle_read_index;
                let mut out = Vec::with_capacity(base_rows_arc.len().min(64));
                for row in base_rows_arc.iter() {
                    let raw_plate = vri
                        .by_db_id
                        .get(&row.id)
                        .map(|&idx| vri.vehicles[idx].vehicle_number.as_str())
                        .unwrap_or("");
                    let mut hit = row.vehicle_number.to_ascii_lowercase().contains(&search_lower)
                        || (!raw_plate.is_empty()
                            && raw_plate.to_ascii_lowercase().contains(&search_lower))
                        || row.vehicle_id.to_ascii_lowercase().contains(&search_lower)
                        || row.member_number.to_ascii_lowercase().contains(&search_lower)
                        || row.phone.to_ascii_lowercase().contains(&search_lower);
                    if !hit {
                        hit = normalize_key(&row.owner_name).contains(&search_norm)
                            || normalize_key(&row.sanchalak_name).contains(&search_norm)
                            || normalize_key(&row.address).contains(&search_norm)
                            || normalize_key(&row.vehicle_type).contains(&search_norm)
                            || normalize_key(&row.tqms_vehicle_type).contains(&search_norm);
                    }
                    if !hit && !search_plate.is_empty() {
                        hit = normalize_vehicle_search(&row.vehicle_number).contains(&search_plate)
                            || (!raw_plate.is_empty()
                                && normalize_vehicle_search(raw_plate).contains(&search_plate))
                            || derived
                                .vehicle_aliases
                                .resolve(
                                    (!row.vehicle_id.is_empty()).then_some(row.vehicle_id.as_str()),
                                    (!row.vehicle_number.is_empty())
                                        .then_some(row.vehicle_number.as_str()),
                                )
                                .is_some_and(|r| {
                                    r.target
                                        .previous_vehicle_numbers
                                        .iter()
                                        .any(|p| normalize_vehicle_search(p).contains(&search_plate))
                                });
                    }
                    if !hit {
                        hit = search_expansion.matches_identifiers(
                            (row.id > 0).then_some(row.id),
                            (!row.vehicle_id.is_empty()).then_some(row.vehicle_id.as_str()),
                            (!row.vehicle_number.is_empty())
                                .then_some(row.vehicle_number.as_str()),
                        ) || (!raw_plate.is_empty()
                            && search_expansion.matches_identifiers(
                                (row.id > 0).then_some(row.id),
                                (!row.vehicle_id.is_empty()).then_some(row.vehicle_id.as_str()),
                                Some(raw_plate),
                            ));
                    }
                    if hit {
                        out.push(row);
                    }
                }
                out
            } else {
                base_rows_arc.iter().collect()
            };

            let sort_desc = q
                .sort_dir
                .as_deref()
                .is_some_and(|d| d.trim().eq_ignore_ascii_case("desc"));
            let sort_by = q.sort_by.as_deref().unwrap_or("ownerName").trim();
            let page = q.page.unwrap_or(1);
            let page_size = q.page_size.unwrap_or(20).clamp(1, 100);
            let cmp_members = |a: &&MemberRowDto, b: &&MemberRowDto| {
                let ord = match sort_by {
                    s if s.eq_ignore_ascii_case("vehicleNumber") => {
                        a.vehicle_number.cmp(&b.vehicle_number)
                    }
                    s if s.eq_ignore_ascii_case("vehicleType") => {
                        cmp_ascii_ignore_case(&a.vehicle_type, &b.vehicle_type)
                    }
                    s if s.eq_ignore_ascii_case("memberNumber") => {
                        a.member_number.cmp(&b.member_number)
                    }
                    s if s.eq_ignore_ascii_case("status") => a.status.cmp(&b.status),
                    s if s.eq_ignore_ascii_case("validUntil") => a.valid_until.cmp(&b.valid_until),
                    s if s.eq_ignore_ascii_case("registrationDate") => {
                        a.registration_date.cmp(&b.registration_date)
                    }
                    _ => cmp_ascii_ignore_case(&a.owner_name, &b.owner_name),
                }
                .then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
                .then_with(|| a.id.cmp(&b.id));
                if sort_desc {
                    ord.reverse()
                } else {
                    ord
                }
            };
            let end = (page.max(1) - 1)
                .saturating_mul(page_size)
                .saturating_add(page_size)
                .min(row_refs.len());
            if end > 0 && end < row_refs.len() {
                row_refs.select_nth_unstable_by(end - 1, cmp_members);
                row_refs[..end].sort_unstable_by(cmp_members);
            } else {
                row_refs.sort_unstable_by(cmp_members);
            }

            let (page_refs, pagination) = paginate(&row_refs, page, page_size, 100);
            let payload = MembersListPayloadDto {
                fiscal_year: &fiscal_year_str,
                tab,
                total: pagination.total,
                page: pagination.page,
                page_size: pagination.page_size,
                total_pages: pagination.total_pages,
                rows: &page_refs,
            };

            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                post_key,
                post_canon_bytes,
                post_etag_owned,
                bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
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
    vehicle_number: String,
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
        if self.vehicle_number.is_empty() && !other.vehicle_number.is_empty() {
            self.vehicle_number = other.vehicle_number.clone();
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

type TenantCodeRegistryCacheKey = (u64, u64, u64, usize, usize);
static TENANT_CODE_REGISTRY_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<TenantCodeRegistryCacheKey, Arc<TenantCodeRegistry>>>,
> = OnceLock::new();

fn get_or_build_tenant_code_registry(cache: &crate::cache::Cache) -> Arc<TenantCodeRegistry> {
    let key: TenantCodeRegistryCacheKey = (
        cache.instance_id(),
        cache.resource_version(ResourceName::BranchResource),
        cache.resource_version(ResourceName::SettingResource),
        cache
            .cache
            .get(&ResourceName::BranchResource)
            .map_or(0, |m| m.len()),
        cache
            .cache
            .get(&ResourceName::SettingResource)
            .map_or(0, |m| m.len()),
    );
    let lock = TENANT_CODE_REGISTRY_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    if let Some(hit) = lock.read().get(&key) {
        return Arc::clone(hit);
    }
    let built = Arc::new(TenantCodeRegistry::build(cache));
    let mut guard = lock.write();
    if guard.len() >= 16 {
        guard.clear();
    }
    guard.insert(key, Arc::clone(&built));
    built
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
                    let vid_ok = vid
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .is_none_or(|v| {
                            self.all_vids_by_uid
                                .get(u)
                                .is_none_or(|vids| vids.is_empty() || vids.iter().any(|x| x.eq_ignore_ascii_case(v)))
                        });
                    if vid_ok {
                        return Some(u.as_str());
                    }
                }
            }
            if let Some(canon) = canonical_normalized_key(p) {
                if let Some(u) = self.chain_uid_by_plate.get(&canon) {
                    let vid_ok = vid
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .is_none_or(|v| {
                            self.all_vids_by_uid
                                .get(u)
                                .is_none_or(|vids| vids.is_empty() || vids.iter().any(|x| x.eq_ignore_ascii_case(v)))
                        });
                    if vid_ok {
                        return Some(u.as_str());
                    }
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

#[inline]
pub(crate) fn is_member_number_backfill_up_to_date(cache: &crate::cache::Cache) -> bool {
    cache.member_number_backfill_epoch == Some(current_member_number_backfill_epoch(cache))
}

#[inline]
fn current_member_number_backfill_epoch(
    cache: &crate::cache::Cache,
) -> (u64, u64, u64, u64, u64, u64, usize, usize) {
    let b_len = cache
        .cache
        .get(&ResourceName::BillResource)
        .map_or(0, |m| m.len());
    let h_len = cache
        .cache
        .get(&ResourceName::VehicleHistoryResource)
        .map_or(0, |m| m.len());
    (
        cache.resource_version(ResourceName::BillResource),
        cache.resource_version(ResourceName::VehicleResource),
        cache.resource_version(ResourceName::VehicleHistoryResource),
        cache.resource_version(ResourceName::SettingResource),
        cache.resource_version(ResourceName::BranchResource),
        cache.resource_version(ResourceName::MemberResource),
        b_len,
        h_len,
    )
}

#[inline]
fn advance_backfill_epoch_for_single_bill_write(cache: &mut crate::cache::Cache) {
    let cur = current_member_number_backfill_epoch(cache);
    if let Some(prev) = cache.member_number_backfill_epoch {
        if prev.1 == cur.1
            && prev.2 == cur.2
            && prev.3 == cur.3
            && prev.4 == cur.4
            && prev.5 == cur.5
            && prev.7 == cur.7
            && cur.0 >= prev.0
            && cur.0 <= prev.0.saturating_add(2)
            && cur.6 <= prev.6.saturating_add(1)
        {
            cache.member_number_backfill_epoch = Some(cur);
        }
    }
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

    let (action, can_advance_epoch) = {
        let cache = s_data.cache.read().await;
        let cur = current_member_number_backfill_epoch(&cache);
        let can_advance = cache.member_number_backfill_epoch.is_some_and(|prev| {
            prev.1 == cur.1
                && prev.2 == cur.2
                && prev.3 == cur.3
                && prev.4 == cur.4
                && prev.5 == cur.5
                && prev.7 == cur.7
                && cur.0 >= prev.0
                && cur.0 <= prev.0.saturating_add(2)
                && cur.6 <= prev.6.saturating_add(1)
        });
        let hist_lookup = get_history_alias_view(&cache);
        let code_reg = get_or_build_tenant_code_registry(&cache);

        let raw_branch = extract_sangh_branch_from_resource(bill).unwrap_or_default();
        let tenant_slug = primary_sangh_branch(&raw_branch)
            .map(|b| normalize_tenant_slug(&b))
            .unwrap_or_else(|| normalize_tenant_slug(&raw_branch));
        let sangh_code = code_reg.resolve_sangh_code(&tenant_slug)?;
        let branch_code = code_reg.resolve_branch_code(&tenant_slug, &b_id, &b_code, &b_name)?;

        let plates: Vec<&str> = v_num_opt.as_deref().into_iter().collect();
        let candidate_keys = hist_lookup.candidate_keys(None, v_id_opt.as_deref(), &plates);
        let primary_key = hist_lookup.primary_canonical_key(None, v_id_opt.as_deref(), &plates);
        let act = if let Some((found_key, found)) =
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
        };
        (act, can_advance)
    };

    match action {
        BillAssignAction::ReturnExisting { assigned, rekey } => {
            if let Some((t_slug, old_key, new_key, c_keys)) = rekey {
                let _ = s_data
                    .db
                    .rekey_member_number_assignment(&t_slug, &c_keys, &new_key)
                    .await;
                let mut cache = s_data.cache.write().await;
                cache.rekey_member_number_assignment(&t_slug, &old_key, &new_key);
                if can_advance_epoch {
                    advance_backfill_epoch_for_single_bill_write(&mut cache);
                }
            } else if can_advance_epoch {
                let mut cache = s_data.cache.write().await;
                advance_backfill_epoch_for_single_bill_write(&mut cache);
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
                let mut cache = s_data.cache.write().await;
                cache.record_member_number_assignment(
                    &tenant_slug,
                    &primary_key,
                    &sangh_code,
                    &branch_code,
                    seq,
                    assigned.clone(),
                );
                if can_advance_epoch {
                    advance_backfill_epoch_for_single_bill_write(&mut cache);
                }
                Some(assigned)
            }
            Err(_) => {
                let mut cache = s_data.cache.write().await;
                let assigned = cache.assign_member_number_in_memory_for_candidates(
                    &tenant_slug,
                    &candidate_keys,
                    &primary_key,
                    &sangh_code,
                    &branch_code,
                );
                if can_advance_epoch {
                    advance_backfill_epoch_for_single_bill_write(&mut cache);
                }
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

static MEMBER_BACKFILL_RUNNING: AtomicBool = AtomicBool::new(false);

struct MemberBackfillGuard;
impl Drop for MemberBackfillGuard {
    fn drop(&mut self) {
        MEMBER_BACKFILL_RUNNING.store(false, Ordering::Release);
    }
}

pub(crate) async fn spawn_member_number_backfill_if_needed(s_data: Arc<ServerData>) {
    let cold_inline = {
        let cache = s_data.cache.read().await;
        let epoch = current_member_number_backfill_epoch(&cache);
        if cache.member_number_backfill_epoch == Some(epoch) {
            return;
        }
        let has_bills = cache
            .cache
            .get(&ResourceName::BillResource)
            .is_some_and(|m| !m.is_empty());
        cache.member_number_assignments.is_empty() && has_bills
    };
    if cold_inline {
        ensure_all_billed_member_numbers_assigned(&s_data).await;
        return;
    }
    if MEMBER_BACKFILL_RUNNING
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    tokio::spawn(async move {
        let _guard = MemberBackfillGuard;
        ensure_all_billed_member_numbers_assigned(&s_data).await;
    });
}

pub(crate) async fn ensure_all_billed_member_numbers_assigned(s_data: &ServerData) {
    struct GlobalBackfillPlan {
        epoch: (u64, u64, u64, u64, u64, u64, usize, usize),
        pending_existing: Vec<PendingExistingRegister>,
        pending_rekeys: Vec<(String, Vec<String>, String, String)>,
        pending_assign: Vec<PendingMemberNumberAssign>,
    }

    let plan = {
        let cache = s_data.cache.read().await;
        let epoch = current_member_number_backfill_epoch(&cache);
        if cache.member_number_backfill_epoch == Some(epoch) {
            return;
        }

        let hist_lookup = get_history_alias_view(&cache);
        let code_reg = get_or_build_tenant_code_registry(&cache);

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
            epoch,
            pending_existing,
            pending_rekeys,
            pending_assign,
        }
    };

    let mut applied_existing: Vec<PendingExistingRegister> = Vec::new();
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
        applied_existing.push(reg);
    }

    let mut applied_rekeys: Vec<(String, String, String)> = Vec::new();
    for (t_slug, c_keys, old_key, new_key) in plan.pending_rekeys {
        let _ = s_data
            .db
            .rekey_member_number_assignment(&t_slug, &c_keys, &new_key)
            .await;
        applied_rekeys.push((t_slug, old_key, new_key));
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

    let mut db_assigned: Vec<(String, String, String, String, i32, String)> = Vec::new();
    let mut db_fallbacks: Vec<PendingMemberNumberAssign> = Vec::new();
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
                db_assigned.push((
                    item.tenant_slug,
                    item.vehicle_key,
                    item.sangh_code,
                    item.branch_code,
                    seq,
                    num,
                ));
            }
            Err(_) => {
                db_fallbacks.push(item);
            }
        }
    }

    {
        let mut cache_w = s_data.cache.write().await;
        for reg in applied_existing {
            cache_w.record_member_number_assignment(
                &reg.tenant_slug,
                &reg.vehicle_key,
                &reg.sangh_code,
                &reg.branch_code,
                reg.seq,
                reg.member_number,
            );
        }
        for (t_slug, old_key, new_key) in applied_rekeys {
            cache_w.rekey_member_number_assignment(&t_slug, &old_key, &new_key);
        }
        for (tenant_slug, vehicle_key, sangh_code, branch_code, seq, num) in db_assigned {
            cache_w.record_member_number_assignment(
                &tenant_slug,
                &vehicle_key,
                &sangh_code,
                &branch_code,
                seq,
                num,
            );
        }
        for item in db_fallbacks {
            let _ = cache_w.assign_member_number_in_memory_for_candidates(
                &item.tenant_slug,
                &item.candidate_keys,
                &item.vehicle_key,
                &item.sangh_code,
                &item.branch_code,
            );
        }
        cache_w.member_number_backfill_epoch = Some(plan.epoch);
    }
}

enum HistoryAliasView {
    Indexed(Arc<narayani_vehicle_history::VehicleHistorySearchIndex>),
    Built(Arc<HistoryAliasLookup>),
}

impl HistoryAliasView {
    fn candidate_keys(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> Vec<String> {
        match self {
            Self::Indexed(idx) => idx.candidate_keys_for_lookup(db_id, vid, plates),
            Self::Built(b) => b.candidate_keys(db_id, vid, plates),
        }
    }

    fn primary_canonical_key(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> String {
        match self {
            Self::Indexed(idx) => idx.primary_canonical_key_for_lookup(db_id, vid, plates),
            Self::Built(b) => b.primary_canonical_key(db_id, vid, plates),
        }
    }

    fn all_vids_and_plates_for(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> (Vec<String>, Vec<String>) {
        match self {
            Self::Indexed(idx) => idx.all_vids_and_plates_for_lookup(db_id, vid, plates),
            Self::Built(b) => b.all_vids_and_plates_for(db_id, vid, plates),
        }
    }
}

fn get_history_alias_view(cache: &crate::cache::Cache) -> HistoryAliasView {
    if !cache.is_history_dirty() {
        HistoryAliasView::Indexed(Arc::clone(&cache.derived().history_search_index))
    } else {
        HistoryAliasView::Built(get_or_build_history_alias_lookup(cache))
    }
}

type HistoryAliasCacheKey = (u64, u64, usize);
static HISTORY_ALIAS_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<HistoryAliasCacheKey, Arc<HistoryAliasLookup>>>,
> = OnceLock::new();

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
    let lock = HISTORY_ALIAS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    if let Some(hit) = lock.read().get(&key) {
        return Arc::clone(hit);
    }
    let history_refs: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default();
    let built = Arc::new(HistoryAliasLookup::build(&history_refs));
    let mut guard = lock.write();
    if guard.len() >= 32 {
        guard.clear();
    }
    guard.insert(key, Arc::clone(&built));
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

pub(crate) struct PreparedStaticData {
    vehicle_fallback_vid: HashMap<String, VehicleMetaFallback>,
    vehicle_fallback_plate: HashMap<String, VehicleMetaFallback>,
    member_meta_vid: HashMap<String, VehicleMetaFallback>,
    member_meta_plate: HashMap<String, VehicleMetaFallback>,
    first_bill_vid: HashMap<String, FirstBillInfo>,
    first_bill_plate: HashMap<String, FirstBillInfo>,
    latest_by_vid: HashMap<String, LatestReceiptInfo>,
    latest_by_plate: HashMap<String, LatestReceiptInfo>,
    derived: Arc<narayani_storage::DerivedReadIndexes>,
    pub(crate) valid_bill_cache_plates: ValidBillCachePlateIndex,
    code_registry: TenantCodeRegistry,
    history_alias: HistoryAliasView,
}

type MaterializedMembersCacheKey = (
    u64,
    TenantContext,
    DashboardQueryKey,
    (i32, i32, i32),
    usize,
    u64,
    u64,
    String,
);
static MATERIALIZED_MEMBERS_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<MaterializedMembersCacheKey, Arc<(String, Arc<Vec<MemberRowDto>>)>>>,
> = OnceLock::new();

fn materialized_members_cache_key(
    cache: &crate::cache::Cache,
    dash_query: &DashboardQuery,
    db_vehicles: &[DatabaseResource],
    today_date: narayani_date::Date,
    tenant_ctx: &TenantContext,
    canonical_tab: &str,
) -> MaterializedMembersCacheKey {
    let ver_hash = {
        let mut h = FxHasher::default();
        for &r in MEMBER_BUCKETS_RESOURCES {
            (r as u64).hash(&mut h);
            cache.resource_version(r).hash(&mut h);
        }
        h.finish()
    };
    (
        cache.instance_id(),
        tenant_ctx.clone(),
        DashboardQueryKey::from_query(dash_query),
        (today_date.date.year, today_date.date.month, today_date.date.day),
        db_vehicles.len(),
        ver_hash,
        cache.member_number_assignments_version(),
        canonical_tab.to_string(),
    )
}

async fn get_cached_materialized_members(
    s_data: &ServerData,
    dash_query: &DashboardQuery,
    db_vehicles: &[DatabaseResource],
    today_date: narayani_date::Date,
    tenant_ctx: &TenantContext,
    canonical_tab: &str,
) -> Option<Arc<(String, Arc<Vec<MemberRowDto>>)>> {
    let key = {
        let cache = s_data.cache.read().await;
        materialized_members_cache_key(
            &cache,
            dash_query,
            db_vehicles,
            today_date,
            tenant_ctx,
            canonical_tab,
        )
    };
    if !worker_local_cache_disabled() {
        thread_local! {
            static WORKER_LOCAL_MAT_MEMBERS: RefCell<Option<(MaterializedMembersCacheKey, Arc<(String, Arc<Vec<MemberRowDto>>)>)>> = const { RefCell::new(None) };
        }
        if let Some(hit) = WORKER_LOCAL_MAT_MEMBERS.with(|cell| {
            cell.borrow()
                .as_ref()
                .filter(|(k, _)| k == &key)
                .map(|(_, v)| Arc::clone(v))
        }) {
            return Some(hit);
        }
        let lock = MATERIALIZED_MEMBERS_CACHE
            .get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
        if let Some(hit) = lock.read().get(&key).cloned() {
            WORKER_LOCAL_MAT_MEMBERS.with(|cell| {
                *cell.borrow_mut() = Some((key, Arc::clone(&hit)));
            });
            return Some(hit);
        }
        return None;
    }
    let lock =
        MATERIALIZED_MEMBERS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    lock.read().get(&key).cloned()
}

async fn store_cached_materialized_members(
    s_data: &ServerData,
    dash_query: &DashboardQuery,
    db_vehicles: &[DatabaseResource],
    today_date: narayani_date::Date,
    tenant_ctx: &TenantContext,
    canonical_tab: &str,
    fiscal_year: String,
    rows: Arc<Vec<MemberRowDto>>,
) {
    let key = {
        let cache = s_data.cache.read().await;
        materialized_members_cache_key(
            &cache,
            dash_query,
            db_vehicles,
            today_date,
            tenant_ctx,
            canonical_tab,
        )
    };
    let lock =
        MATERIALIZED_MEMBERS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    let mut guard = lock.write();
    if guard.len() >= 32 {
        guard.clear();
    }
    guard.insert(key, Arc::new((fiscal_year, rows)));
}

pub(crate) fn get_or_build_prepared_static_data(
    cache: &crate::cache::Cache,
    tenant_ctx: &TenantContext,
) -> Arc<PreparedStaticData> {
    PreparedStaticIndexes::get_or_build_static(cache, tenant_ctx)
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

type PreparedStaticCacheKey = (u64, TenantContext, u64, usize, usize, usize, usize);
static PREPARED_STATIC_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<PreparedStaticCacheKey, Arc<PreparedStaticData>>>,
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
    fn get_or_build_static(
        cache: &crate::cache::Cache,
        tenant_ctx: &TenantContext,
    ) -> Arc<PreparedStaticData> {
        let ver_hash = {
            let mut h = FxHasher::default();
            for &r in MEMBER_BUCKETS_RESOURCES {
                (r as u64).hash(&mut h);
                cache.resource_version(r).hash(&mut h);
            }
            h.finish()
        };
        let key: PreparedStaticCacheKey = (
            cache.instance_id(),
            tenant_ctx.clone(),
            ver_hash,
            cache.cache.get(&ResourceName::VehicleResource).map_or(0, |m| m.len()),
            cache.cache.get(&ResourceName::MemberResource).map_or(0, |m| m.len()),
            cache.cache.get(&ResourceName::BillResource).map_or(0, |m| m.len()),
            cache.cache.get(&ResourceName::VehicleHistoryResource).map_or(0, |m| m.len()),
        );
        if !worker_local_cache_disabled() {
            thread_local! {
                static WORKER_LOCAL_STATIC: RefCell<Option<(PreparedStaticCacheKey, Arc<PreparedStaticData>)>> = const { RefCell::new(None) };
            }
            if let Some(hit) = WORKER_LOCAL_STATIC.with(|cell| {
                cell.borrow()
                    .as_ref()
                    .filter(|(k, _)| k == &key)
                    .map(|(_, v)| Arc::clone(v))
            }) {
                return hit;
            }
            let cache_lock =
                PREPARED_STATIC_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
            if let Some(hit) = cache_lock.read().get(&key).cloned() {
                WORKER_LOCAL_STATIC.with(|cell| {
                    *cell.borrow_mut() = Some((key, Arc::clone(&hit)));
                });
                return hit;
            }
            return Self::build_static_uncached(cache, tenant_ctx, key, cache_lock);
        }
        let cache_lock =
            PREPARED_STATIC_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
        if let Some(hit) = cache_lock.read().get(&key).cloned() {
            return hit;
        }
        Self::build_static_uncached(cache, tenant_ctx, key, cache_lock)
    }

    fn build(cache: &crate::cache::Cache, tenant_ctx: &TenantContext) -> Self {
        let static_data = Self::get_or_build_static(cache, tenant_ctx);
        Self {
            data: static_data,
            existing_assignments: std::sync::Mutex::new(cache.member_number_assignments.clone()),
        }
    }

    fn build_static_uncached(
        cache: &crate::cache::Cache,
        tenant_ctx: &TenantContext,
        key: PreparedStaticCacheKey,
        cache_lock: &ParkingRwLock<FxHashMap<PreparedStaticCacheKey, Arc<PreparedStaticData>>>,
    ) -> Arc<PreparedStaticData> {

        let mut vehicle_fallback_vid: HashMap<String, VehicleMetaFallback> = HashMap::new();
        let mut vehicle_fallback_plate: HashMap<String, VehicleMetaFallback> = HashMap::new();
        let mut ranked_vehicles: Vec<(
            (Option<chrono::DateTime<chrono::Utc>>, i64, Option<chrono::DateTime<chrono::Utc>>, i32),
            Option<i32>,
            &DatabaseResource,
        )> = cache
                .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
                .unwrap_or_default()
                .into_iter()
                .filter(|v| is_non_null_tombstone(v))
                .map(|v| (parse_vehicle_cache_sort_key(v), v.id, v))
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
                vehicle_number: vf.vehicle_number.clone(),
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
                vehicle_number: vf.vehicle_number.clone(),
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
                &["billingDate", "periodStart", "paymentDate", "paidAt", "createdAt"],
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
            let vehicle_type = s_field(
                inner,
                &["vehicleType", "VehicleType", "tqmsVehicleType"],
            )
            .if_empty_then(|| {
                s_field(veh_obj, &["vehicleType", "VehicleType", "tqmsVehicleType"])
            });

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
                vehicle_number: vnum_opt.unwrap_or_default().to_string(),
                vehicle_type,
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

        let latest_receipts_arc = get_or_build_latest_receipts(cache, tenant_ctx, false);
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
        let history_alias = get_history_alias_view(cache);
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
        let mut guard = cache_lock.write();
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&static_data));

        static_data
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
    let search_expansion = if let Some(raw) = search_raw {
        let cache = s_data.cache.read().await;
        if !cache.is_history_dirty() {
            Some(
                cache
                    .derived()
                    .history_search_for_tenant(&ctx.tenant_ctx)
                    .expand_query(raw),
            )
        } else {
            let history_borrowed = cache
                .read_all(ResourceName::VehicleHistoryResource)
                .unwrap_or_default();
            Some(narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                history_borrowed.into_iter(),
                raw,
            ))
        }
    } else {
        None
    };

    let mut rows: Vec<MemberRowDto> = Vec::with_capacity(sources.len());
    let mut raw_plates: Vec<String> = Vec::with_capacity(sources.len());
    let mut pending_existing: Vec<PendingExistingRegister> = Vec::new();
    let mut pending_assign: Vec<PendingMemberNumberAssign> = Vec::new();

    for res in sources {
        let vf = if res.resource_name == Some(ResourceName::VehicleResource) {
            if let Some(pv) = res
                .id
                .and_then(|id| idx.derived.vehicle_read_index.by_db_id.get(&id))
                .map(|&vidx| &idx.derived.vehicle_read_index.vehicles[vidx])
            {
                VehicleProjectedFields {
                    id: pv.db_id,
                    vehicle_id: pv.vehicle_id.clone(),
                    vehicle_number: pv.vehicle_number.clone(),
                    vehicle_type: pv.vehicle_type.clone(),
                    owner_name: pv.owner_name.clone(),
                    operator_name: pv.operator_name.clone(),
                    phone: pv.phone.clone(),
                    email: pv.email.clone(),
                    address: pv.address.clone(),
                    branch: pv.branch.clone(),
                    status: pv.status.clone(),
                    reg_date: pv.reg_date.clone(),
                    member_number: pv.member_number.clone(),
                    is_dummy_phone_used: pv.is_dummy_phone_used,
                    is_blacklisted: pv.is_blacklisted,
                }
            } else {
                extract_vehicle_summary_fields(res)
            }
        } else {
            extract_vehicle_summary_fields(res)
        };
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

        let registration_date = first_bill
            .map(|fb| fb.billing_date_str.clone())
            .unwrap_or_default()
            .if_empty_then(|| vf.reg_date.clone())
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

        let is_active = vehicle_matches_member_key_set(
            res,
            &ctx.active_ids,
            &ctx.active_vids,
            &ctx.active_plates,
        ) || normalize_vehicle_number(&display_vehicle_number)
            .is_some_and(|n| ctx.active_plates.contains(&n))
            || canonical_normalized_key(&display_vehicle_number)
                .is_some_and(|c| ctx.active_plates.contains(&c))
            || all_hist_vids.iter().any(|hv| ctx.active_vids.contains(hv))
            || all_hist_plates.iter().any(|hp| {
                ctx.active_plates.contains(hp)
                    || normalize_vehicle_number(hp).is_some_and(|n| ctx.active_plates.contains(&n))
                    || canonical_normalized_key(hp).is_some_and(|c| ctx.active_plates.contains(&c))
            });
        let displaced_enabled = idx
            .derived
            .settings_for_tenant(&ctx.tenant_ctx)
            .vehicle_management
            .displaced_tagging
            .enabled;
        let is_disp = displaced_enabled
            && (vehicle_matches_member_key_set(
                res,
                &ctx.displaced_ids,
                &ctx.displaced_vids,
                &ctx.displaced_plates,
            ) || normalize_vehicle_number(&display_vehicle_number)
                .is_some_and(|n| ctx.displaced_plates.contains(&n))
                || res
                    .inner_content
                    .as_ref()
                    .is_some_and(is_vehicle_displaced));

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

        let (owner_count, paper_owner_name, resolved_sanchalak, citizenship_number, meta_info) = {
            let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
            let owners_arr = inner
                .get("Owners")
                .or_else(|| inner.get("owners"))
                .and_then(Value::as_array);
            let oc = owners_arr.map_or(0, Vec::len);
            let mut paper = String::new();
            let mut sanch = String::new();
            let mut cit = String::new();
            if let Some(arr) = owners_arr {
                for (i, o) in arr.iter().enumerate() {
                    if cit.is_empty() {
                        cit = s_field(
                            o,
                            &[
                                "CitizenshipNumber",
                                "citizenshipNumber",
                                "CitizenshipNo",
                                "citizenshipNo",
                            ],
                        );
                    }
                    let nm = s_field(o, &["Name", "name"]);
                    let is_paper = o
                        .get("IsSawariDhani")
                        .or_else(|| o.get("isSawariDhani"))
                        .or_else(|| o.get("isPaperOwner"))
                        .and_then(Value::as_bool)
                        == Some(true)
                        || s_field(o, &["Type", "type"])
                            .to_ascii_lowercase()
                            .contains("paper")
                        || s_field(o, &["Type", "type"])
                            .to_ascii_lowercase()
                            .contains("sawari");
                    let is_sanch = o
                        .get("IsSanchalak")
                        .or_else(|| o.get("isSanchalak"))
                        .and_then(Value::as_bool)
                        == Some(true)
                        || s_field(o, &["Type", "type"])
                            .to_ascii_lowercase()
                            .contains("sanchalak");
                    if is_paper && paper.is_empty() {
                        paper = nm;
                    } else if is_sanch && sanch.is_empty() {
                        sanch = nm;
                    } else if arr.len() >= 2 && i == 0 && sanch.is_empty() {
                        sanch = nm;
                    } else if arr.len() >= 2 && i >= 1 && paper.is_empty() {
                        paper = nm;
                    } else if arr.len() == 1 && paper.is_empty() {
                        paper = nm;
                    }
                }
            }
            if cit.is_empty() {
                cit = s_field(inner, &["CitizenshipNumber", "citizenshipNumber"]);
            }
            let opt_str = |paths: &[&str]| -> Option<String> {
                paths.iter().find_map(|p| {
                    inner
                        .pointer(p)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                })
            };
            let bl_reason = opt_str(&[
                "/operationalMetadata/blacklistedReason",
                "/metadata/blacklistedReason",
                "/blacklistedReason",
            ]);
            let bl_at = opt_str(&[
                "/operationalMetadata/blacklistedAt",
                "/metadata/blacklistedAt",
                "/blacklistedAt",
            ]);
            let bl_by = opt_str(&[
                "/operationalMetadata/blacklistedBy",
                "/metadata/blacklistedBy",
                "/blacklistedBy",
            ]);
            let bl_source = opt_str(&[
                "/operationalMetadata/blacklistSource",
                "/metadata/blacklistSource",
                "/blacklistSource",
            ]);
            let bl_removal = opt_str(&[
                "/operationalMetadata/blacklistRemovalReason",
                "/metadata/blacklistRemovalReason",
                "/blacklistRemovalReason",
            ]);
            let d_reason = opt_str(&[
                "/operationalMetadata/displacedReason",
                "/metadata/displacedReason",
                "/displacedReason",
            ]);
            let d_at = opt_str(&[
                "/operationalMetadata/displacedAt",
                "/metadata/displacedAt",
                "/displacedAt",
            ]);
            let d_by = opt_str(&[
                "/operationalMetadata/displacedBy",
                "/metadata/displacedBy",
                "/displacedBy",
            ]);
            (
                oc,
                paper,
                sanch,
                cit,
                (bl_reason, bl_at, bl_by, bl_source, bl_removal, d_reason, d_at, d_by),
            )
        };
        let (
            mut blacklisted_reason,
            mut blacklisted_at,
            mut blacklisted_by,
            blacklist_source,
            blacklist_removal_reason,
            displaced_reason,
            displaced_at,
            displaced_by,
        ) = meta_info;
        if vf.is_blacklisted
            && (blacklisted_reason.is_none() || blacklisted_at.is_none() || blacklisted_by.is_none())
        {
            if let Some(inner) = res.inner_content.as_ref() {
                if blacklisted_at.is_none() {
                    blacklisted_at = inner
                        .get("updatedAt")
                        .or_else(|| inner.pointer("/operationalMetadata/updatedAt"))
                        .or_else(|| res.external_content.as_ref().and_then(|e| e.get("updatedAt")))
                        .or_else(|| res.external_content.as_ref().and_then(|e| e.get("createdTime")))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from);
                }
                if blacklisted_by.is_none() {
                    blacklisted_by = inner
                        .pointer("/operationalMetadata/performedBy")
                        .or_else(|| inner.pointer("/metadata/performedBy"))
                        .or_else(|| inner.get("updatedBy"))
                        .or_else(|| inner.get("performedBy"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from);
                }
            }
            if blacklisted_reason.is_none() || blacklisted_at.is_none() || blacklisted_by.is_none() {
                let cache = s_data.cache.read().await;
                let norm_plate = normalize_vehicle_number(&display_vehicle_number);
                for h in cache
                    .read_all_scoped(ResourceName::VehicleHistoryResource, &ctx.tenant_ctx)
                    .unwrap_or_default()
                {
                    let Some(hi) = h.inner_content.as_ref() else {
                        continue;
                    };
                    let h_vid = extract_string_or_int(hi.get("currentVehicleId")).unwrap_or_default();
                    let h_plate = hi
                        .get("currentVehicleNumber")
                        .and_then(Value::as_str)
                        .and_then(normalize_vehicle_number);
                    let id_match = !vf.vehicle_id.is_empty() && h_vid == vf.vehicle_id;
                    let plate_match = norm_plate.is_some()
                        && (vf.vehicle_id.is_empty() || h_vid.is_empty() || h_vid == vf.vehicle_id)
                        && h_plate == norm_plate;
                    if !id_match && !plate_match {
                        continue;
                    }
                    // BE-23: Walk head -> next linked list (bounded to 64 hops) to recover the
                    // latest blacklisted node metadata when top-level fields are missing.
                    let mut chosen_node = hi.get("head");
                    let mut cur = hi.get("head");
                    let mut hops = 0usize;
                    while let Some(node) = cur {
                        if hops >= 64 {
                            break;
                        }
                        hops += 1;
                        let snap = node.get("snapshot");
                        let is_bl_node = snap.is_some_and(is_vehicle_blacklisted)
                            || node
                                .get("changeType")
                                .and_then(Value::as_str)
                                .is_some_and(|s| s.to_ascii_lowercase().contains("blacklist"));
                        if is_bl_node {
                            chosen_node = Some(node);
                            break;
                        }
                        cur = node.get("next");
                    }
                    let head = chosen_node;
                    if blacklisted_reason.is_none() {
                        blacklisted_reason = head
                            .and_then(|hd| {
                                hd.get("reason").or_else(|| {
                                    hd.pointer("/snapshot/operationalMetadata/blacklistedReason")
                                        .or_else(|| hd.pointer("/snapshot/metadata/blacklistedReason"))
                                })
                            })
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                    }
                    if blacklisted_at.is_none() {
                        blacklisted_at = head
                            .and_then(|hd| {
                                hd.get("timestamp").or_else(|| {
                                    hd.pointer("/snapshot/operationalMetadata/blacklistedAt")
                                        .or_else(|| hd.pointer("/snapshot/metadata/blacklistedAt"))
                                })
                            })
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                    }
                    if blacklisted_by.is_none() {
                        blacklisted_by = head
                            .and_then(|hd| {
                                hd.get("changedBy").or_else(|| {
                                    hd.pointer("/snapshot/operationalMetadata/blacklistedBy")
                                        .or_else(|| hd.pointer("/snapshot/metadata/blacklistedBy"))
                                })
                            })
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                    }
                    if blacklisted_reason.is_some() && blacklisted_at.is_some() && blacklisted_by.is_some() {
                        break;
                    }
                }
            }
        }
        let final_sanchalak = if !sanchalak_name.is_empty() {
            sanchalak_name
        } else {
            resolved_sanchalak
        };
        let final_branch_name = latest_receipt
            .map(|lr| {
                if !lr.branch_name.is_empty() {
                    lr.branch_name.clone()
                } else {
                    lr.sangh_branch.clone()
                }
            })
            .unwrap_or_default()
            .if_empty_then(|| row_branch_raw.clone());
        let fiscal_year_name = latest_receipt
            .map(|lr| lr.fiscal_year.clone())
            .unwrap_or_default();
        let bill_number = latest_receipt
            .map(|lr| lr.receipt_number.clone())
            .unwrap_or_default();
        let billing_date = latest_receipt
            .map(|lr| normalize_date_display(&lr.billing_date))
            .unwrap_or_default();
        let period_start = latest_receipt
            .map(|lr| lr.period_start.clone())
            .unwrap_or_default();
        let bill_issuer = latest_receipt
            .map(|lr| lr.created_by_name.clone())
            .unwrap_or_default();
        let tags = current_tags.clone();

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
            sanchalak_name: final_sanchalak,
            owner_count,
            paper_owner_name,
            citizenship_number,
            fiscal_year_name,
            branch_name: final_branch_name,
            bill_number,
            billing_date,
            period_start,
            bill_issuer,
            blacklisted_reason,
            blacklisted_at,
            blacklisted_by,
            blacklist_source,
            blacklist_removal_reason,
            displaced_reason,
            displaced_at,
            displaced_by,
            tags,
            status,
            billing_status: if is_active {
                "ACTIVE".to_string()
            } else {
                "INACTIVE".to_string()
            },
            is_active,
            valid_until,
            phone,
            email,
            address,
            registration_date,
            is_displaced: is_disp,
            is_blacklisted: vf.is_blacklisted,
            is_billing_member: first_bill.is_some() || latest_receipt.is_some(),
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
        let mut db_assigned: Vec<(String, String, String, String, i32, String)> = Vec::new();
        let mut pending_mem_assign: Vec<(usize, (String, String), PendingMemberNumberAssign)> =
            Vec::new();
        for item in pending_assign {
            let batch_key = (item.tenant_slug.clone(), item.vehicle_key.clone());
            let cached_before_db = idx
                .existing_assignments
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&batch_key)
                .cloned();
            if let Some(prev) = assigned_in_batch.get(&batch_key) {
                if let Some(row) = rows.get_mut(item.row_idx) {
                    row.member_number = prev.clone();
                }
            } else if let Some(prev) = cached_before_db {
                if let Some(row) = rows.get_mut(item.row_idx) {
                    row.member_number = prev;
                }
            } else {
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
                        db_assigned.push((
                            item.tenant_slug.clone(),
                            item.vehicle_key.clone(),
                            item.sangh_code.clone(),
                            item.branch_code.clone(),
                            seq,
                            num.clone(),
                        ));
                        idx.existing_assignments
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(batch_key.clone(), num.clone());
                        assigned_in_batch.insert(batch_key, num.clone());
                        if let Some(row) = rows.get_mut(item.row_idx) {
                            row.member_number = num;
                        }
                    }
                    Err(_) => {
                        let row_idx = item.row_idx;
                        pending_mem_assign.push((row_idx, batch_key, item));
                    }
                }
            }
        }
        if !db_assigned.is_empty() || !pending_mem_assign.is_empty() {
            let mut cache_w = s_data.cache.write().await;
            for (tenant_slug, vehicle_key, sangh_code, branch_code, seq, num) in db_assigned {
                cache_w.record_member_number_assignment(
                    &tenant_slug,
                    &vehicle_key,
                    &sangh_code,
                    &branch_code,
                    seq,
                    num,
                );
            }
            for (row_idx, batch_key, item) in pending_mem_assign {
                let res_num = cache_w.assign_member_number_in_memory_for_candidates(
                    &item.tenant_slug,
                    &item.candidate_keys,
                    &item.vehicle_key,
                    &item.sangh_code,
                    &item.branch_code,
                );
                idx.existing_assignments
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(batch_key.clone(), res_num.clone());
                assigned_in_batch.insert(batch_key, res_num.clone());
                if let Some(row) = rows.get_mut(row_idx) {
                    row.member_number = res_num;
                }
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
    #[serde(default)]
    pub membership: Option<String>,
    #[serde(default, alias = "include_unregistered")]
    pub include_unregistered: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehiclesListRowDto {
    id: i32,
    vehicle_id: String,
    member_number: String,
    vehicle_number: String,
    vehicle_type: String,
    billing_category: String,
    tqms_vehicle_type: String,
    owner_name: String,
    operator_name: String,
    paper_owner_name: String,
    citizenship_number: String,
    phone: String,
    is_dummy_phone_used: bool,
    branch: String,
    status: String,
    address: String,
    is_blacklisted: bool,
    blacklisted_reason: Option<String>,
    is_displaced: bool,
    displaced_reason: Option<String>,
    tags: Vec<String>,
    registration_date: String,
    latest_bill_number: String,
    latest_bill_date: String,
    valid_until: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehiclesListPayloadDto {
    total: usize,
    page: usize,
    page_size: usize,
    total_pages: usize,
    rows: Vec<VehiclesListRowDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehiclesListProjectedPayloadDto {
    total: usize,
    page: usize,
    page_size: usize,
    total_pages: usize,
    rows: Vec<Value>,
}

const VEHICLES_LIST_RESOURCES: &[ResourceName] = &[
    ResourceName::SettingResource,
    ResourceName::BillResource,
    ResourceName::VehicleResource,
    ResourceName::MemberResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::VehicleCategoryResource,
    ResourceName::BranchResource,
];

pub async fn vehicles_list_handler(
    req: HttpRequest,
    query: web::Query<VehiclesListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::VehicleResource).await {
        return denied;
    }

    ensure_cache_buckets_loaded(&s_data, VEHICLES_LIST_RESOURCES).await;

    let q = query.into_inner();
    let (vlist_instance_id, derived, assign_ver, tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
        )
    };
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        VEHICLES_LIST_RESOURCES,
        b"vehicles/list/v11",
        &[&assign_ver.to_le_bytes()],
        &tenant_ctx,
        Some(&req),
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let pre_key = (vlist_instance_id, "vehicles/list", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&pre_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    ensure_reports_fresh_if_needed(&s_data).await;
    spawn_member_number_backfill_if_needed(s_data.get_ref().clone()).await;
    let (post_etag_hash, post_etag_stack, post_canon) = {
        let cache = s_data.cache.read().await;
        let d = cache.derived_snapshot();
        let av = cache.member_number_assignments_version();
        views_etag_and_canon(
            &d,
            VEHICLES_LIST_RESOURCES,
            b"vehicles/list/v11",
            &[&av.to_le_bytes()],
            &tenant_ctx,
            Some(&req),
        )
    };
    let post_etag_str = unsafe { std::str::from_utf8_unchecked(&post_etag_stack) };
    let post_key = (vlist_instance_id, "vehicles/list", post_etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&post_key, &post_canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let post_etag_owned = post_etag_str.to_owned();
    let post_canon_bytes = Bytes::copy_from_slice(&post_canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(post_key, || async move {
            if let Some((hit, gz)) =
                views_bytes_cache().get_verified(&post_key, &post_canon_bytes)
            {
                return (hit, gz);
            }
            let (total, page_out, page_size_out, total_pages, rows, fields_filter) = {
                let cache = s_data_c.cache.read().await;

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
    let vri = &derived.vehicle_read_index;
    let prepared = get_or_build_prepared_static_data(&cache, &tenant_ctx);

    let search_raw_owned = q
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(narayani_core::normalize_ascii_digits);
    let search_raw = search_raw_owned.as_deref();
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let history_alias = &prepared.history_alias;

    let search_expansion = search_raw.map(|raw| {
        if !cache.is_history_dirty() {
            cache
                .derived()
                .history_search_for_tenant(&tenant_ctx)
                .expand_query(raw)
        } else {
            let history_refs_for_lookup: Vec<&DatabaseResource> = cache
                .read_all(ResourceName::VehicleHistoryResource)
                .unwrap_or_default();
            narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                history_refs_for_lookup.into_iter(),
                raw,
            )
        }
    });

    #[derive(Clone)]
    struct VehicleListItem {
        idx: usize,
        display_vehicle_number: String,
        resolved_member_number: Option<String>,
    }

    let resolve_pv_fallbacks = |pv: &narayani_storage::ProjectedVehicle,
                                resolved_plate: &str|
     -> (
        Option<&VehicleMetaFallback>,
        Option<&VehicleMetaFallback>,
        Option<&LatestReceiptInfo>,
        Option<&FirstBillInfo>,
    ) {
        let mut plates_buf: Vec<&str> = Vec::with_capacity(2);
        if !pv.vehicle_number.is_empty() {
            plates_buf.push(pv.vehicle_number.as_str());
        }
        if !resolved_plate.is_empty() && resolved_plate != pv.vehicle_number {
            plates_buf.push(resolved_plate);
        }
        let (all_hist_vids, all_hist_plates) = history_alias.all_vids_and_plates_for(
            (pv.db_id > 0).then_some(pv.db_id),
            (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
            &plates_buf,
        );

        let mut sibling_vehicle_meta = (!pv.vehicle_id.is_empty())
            .then(|| prepared.vehicle_fallback_vid.get(&pv.vehicle_id))
            .flatten()
            .or_else(|| {
                lookup_plate_map(
                    &prepared.vehicle_fallback_plate,
                    resolved_plate,
                    &pv.vehicle_number,
                )
            });
        if sibling_vehicle_meta.is_none() {
            for vid in &all_hist_vids {
                if let Some(m) = prepared.vehicle_fallback_vid.get(vid) {
                    sibling_vehicle_meta = Some(m);
                    break;
                }
            }
        }
        if sibling_vehicle_meta.is_none() {
            for pl in &all_hist_plates {
                if let Some(m) = lookup_plate_map(&prepared.vehicle_fallback_plate, pl, "") {
                    sibling_vehicle_meta = Some(m);
                    break;
                }
            }
        }

        let mut member_meta = (!pv.vehicle_id.is_empty())
            .then(|| prepared.member_meta_vid.get(&pv.vehicle_id))
            .flatten()
            .or_else(|| {
                lookup_plate_map(
                    &prepared.member_meta_plate,
                    resolved_plate,
                    &pv.vehicle_number,
                )
            });
        if member_meta.is_none() {
            for vid in &all_hist_vids {
                if let Some(m) = prepared.member_meta_vid.get(vid) {
                    member_meta = Some(m);
                    break;
                }
            }
        }
        if member_meta.is_none() {
            for pl in &all_hist_plates {
                if let Some(m) = lookup_plate_map(&prepared.member_meta_plate, pl, "") {
                    member_meta = Some(m);
                    break;
                }
            }
        }

        let mut latest_receipt = lookup_latest_receipt(
            &prepared.latest_by_vid,
            &prepared.latest_by_plate,
            &pv.vehicle_id,
            resolved_plate,
        )
        .or_else(|| {
            lookup_latest_receipt(
                &prepared.latest_by_vid,
                &prepared.latest_by_plate,
                &pv.vehicle_id,
                &pv.vehicle_number,
            )
        });
        if latest_receipt.is_none() {
            for vid in &all_hist_vids {
                if let Some(lr) = prepared.latest_by_vid.get(vid) {
                    latest_receipt = Some(lr);
                    break;
                }
            }
        }
        if latest_receipt.is_none() {
            for pl in &all_hist_plates {
                if let Some(lr) =
                    lookup_latest_receipt(&prepared.latest_by_vid, &prepared.latest_by_plate, "", pl)
                {
                    latest_receipt = Some(lr);
                    break;
                }
            }
        }

        let first_bill_earlier = |cand: &FirstBillInfo, best: &FirstBillInfo| -> bool {
            (cand.sort_date.unwrap_or(NaiveDate::MAX), cand.bill_id)
                < (best.sort_date.unwrap_or(NaiveDate::MAX), best.bill_id)
        };
        let mut first_bill: Option<&FirstBillInfo> = None;
        for vid in all_hist_vids.iter().chain(
            (!pv.vehicle_id.is_empty() && !all_hist_vids.contains(&pv.vehicle_id))
                .then_some(&pv.vehicle_id)
                .into_iter(),
        ) {
            if let Some(fb) = prepared.first_bill_vid.get(vid) {
                if first_bill.is_none_or(|best| first_bill_earlier(fb, best)) {
                    first_bill = Some(fb);
                }
            }
        }
        for pl in &all_hist_plates {
            if let Some(fb) = lookup_plate_map(&prepared.first_bill_plate, pl, "") {
                if first_bill.is_none_or(|best| first_bill_earlier(fb, best)) {
                    first_bill = Some(fb);
                }
            }
        }
        if first_bill.is_none() {
            if let Some(fb) = lookup_plate_map(
                &prepared.first_bill_plate,
                resolved_plate,
                &pv.vehicle_number,
            ) {
                first_bill = Some(fb);
            }
        }

        (sibling_vehicle_meta, member_meta, latest_receipt, first_bill)
    };

    let resolve_pv_member_number = |pv: &narayani_storage::ProjectedVehicle,
                                    display_vnum: &str| -> String {
        let row_tenant_slug = if !pv.row_tenant_slug.is_empty() {
            pv.row_tenant_slug.as_str()
        } else {
            ""
        };
        let dynamic_slug;
        let tenant_slug = if !row_tenant_slug.is_empty() {
            row_tenant_slug
        } else if let Some(raw) = tenant_ctx
            .sangh_branch()
            .and_then(|s| primary_sangh_branch(s).or_else(|| Some(s.to_string())))
        {
            dynamic_slug = normalize_tenant_slug(&raw);
            dynamic_slug.as_str()
        } else {
            ""
        };
        let mut plates_buf: Vec<&str> = Vec::with_capacity(2);
        if !display_vnum.is_empty() {
            plates_buf.push(display_vnum);
        }
        if !pv.vehicle_number.is_empty() && pv.vehicle_number != display_vnum {
            plates_buf.push(pv.vehicle_number.as_str());
        }
        let ckeys = history_alias.candidate_keys(
            (pv.db_id > 0).then_some(pv.db_id),
            (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
            &plates_buf,
        );
        cache
            .resolve_member_number_for_candidates(tenant_slug, &ckeys)
            .map(|(_, m)| m)
            .unwrap_or_else(|| pv.member_number.clone())
    };

    let include_unregistered = q.include_unregistered.unwrap_or(false);
    let membership_filter = q
        .membership
        .as_deref()
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .filter(|s| matches!(s.as_str(), "members" | "non_members" | "non-members" | "nonmembers"));
    let tenant_indices = vri.indices_for_tenant(&tenant_ctx);
    let mut matching: Vec<VehicleListItem> = Vec::with_capacity(tenant_indices.len());
    for &idx in tenant_indices.iter() {
        let pv = &vri.vehicles[idx];
        let is_unreg = matches!(
            pv.status.to_ascii_uppercase().as_str(),
            "DEREGISTERED" | "UNREGISTERED" | "NON_REGISTERED"
        );
        if !include_unregistered
            && (pv.is_merged
                || pv.is_placeholder_other
                || pv.owners_all_placeholder
                || pv.branch_is_placeholder
                || is_unreg
                || !(pv.has_tqms_registration || pv.has_real_tqms_vid))
        {
            continue;
        }
        if let Some(sf) = status_filter {
            if !pv.status.eq_ignore_ascii_case(sf) {
                continue;
            }
        }
        // BE-23: Server-side membership filtering against ReportIndex + history aliases before pagination.
        if let Some(ref mf) = membership_filter {
            let mut plates_buf: Vec<&str> = Vec::with_capacity(1);
            if !pv.vehicle_number.is_empty() {
                plates_buf.push(pv.vehicle_number.as_str());
            }
            let (hist_vids, hist_plates) = history_alias.all_vids_and_plates_for(
                (pv.db_id > 0).then_some(pv.db_id),
                (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                &plates_buf,
            );
            let is_member = (!pv.vehicle_id.is_empty()
                && cache.report_index.by_vehicle_id.contains_key(pv.vehicle_id.as_str()))
                || hist_vids
                    .iter()
                    .any(|hv| cache.report_index.by_vehicle_id.contains_key(hv.as_str()))
                || (!pv.vehicle_number.is_empty()
                    && (normalize_vehicle_number(&pv.vehicle_number)
                        .is_some_and(|n| cache.report_index.by_vehicle_norm.contains_key(n.as_str()))
                        || canonical_normalized_key(&pv.vehicle_number).is_some_and(|c| {
                            cache.report_index.by_canonical_plate.contains_key(c.as_str())
                        })))
                || hist_plates.iter().any(|hp| {
                    normalize_vehicle_number(hp)
                        .is_some_and(|n| cache.report_index.by_vehicle_norm.contains_key(n.as_str()))
                        || canonical_normalized_key(hp).is_some_and(|c| {
                            cache.report_index.by_canonical_plate.contains_key(c.as_str())
                        })
                });
            let want_member = mf == "members";
            if is_member != want_member {
                continue;
            }
        }
        let branch_ok = matches_requested_branch_opt(
            pv.sangh_branch_opt.as_deref(),
            &pv.branch,
            branch_filter.as_deref(),
        ) || branch_filter.as_deref().is_some_and(|bf| {
            pv.all_sangh_branches.iter().any(|b| {
                matches_requested_branch_opt(Some(b.as_str()), b.as_str(), Some(bf))
            })
        });
        if !branch_ok {
            continue;
        }
        let base_plate = pv.display_number(latest_plate_index);
        let (display_vehicle_number, pre_fallbacks) = if !base_plate.is_empty() {
            (base_plate, None)
        } else {
            let fbs = resolve_pv_fallbacks(pv, &base_plate);
            let num = prepared
                .valid_bill_cache_plates
                .resolve(
                    (pv.db_id > 0).then_some(pv.db_id),
                    (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                    None,
                )
                .map(str::to_string)
                .unwrap_or_default()
                .if_empty_then(|| fbs.0.map(|m| m.vehicle_number.clone()).unwrap_or_default())
                .if_empty_then(|| fbs.1.map(|m| m.vehicle_number.clone()).unwrap_or_default())
                .if_empty_then(|| fbs.2.map(|lr| lr.vehicle_number.clone()).unwrap_or_default())
                .if_empty_then(|| fbs.3.map(|fb| fb.vehicle_number.clone()).unwrap_or_default());
            (num, Some(fbs))
        };
        let mut resolved_member_number = None;
        if let Some(ref sl) = search_lower {
            let mut hit = display_vehicle_number.to_ascii_lowercase().contains(sl)
                || pv.vehicle_number_lower.contains(sl)
                || pv.vehicle_id_lower.contains(sl)
                || pv.member_number_lower.contains(sl)
                || pv.phone_lower.contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = pv.owner_name_norm.contains(sn)
                        || pv.operator_name_norm.contains(sn)
                        || pv.address_norm.contains(sn)
                        || pv.vehicle_type_norm.contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = normalize_vehicle_search(&display_vehicle_number).contains(sp)
                        || pv.search_plate.contains(sp)
                        || derived
                            .vehicle_aliases
                            .resolve(Some(&pv.vehicle_id), Some(&pv.vehicle_number))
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
                    .is_some_and(|exp| pv.matches_expansion(exp));
            }
            if !hit {
                let mno = resolve_pv_member_number(pv, &display_vehicle_number);
                hit = mno.to_ascii_lowercase().contains(sl);
                if hit {
                    resolved_member_number = Some(mno);
                }
            }
            if !hit {
                let (sib, mem, lr, fb) = pre_fallbacks
                    .unwrap_or_else(|| resolve_pv_fallbacks(pv, &display_vehicle_number));
                let eff_owner = if !pv.owner_name.is_empty() {
                    pv.owner_name.clone()
                } else {
                    sib.map(|m| m.owner_name.clone())
                        .unwrap_or_default()
                        .if_empty_then(|| mem.map(|m| m.owner_name.clone()).unwrap_or_default())
                        .if_empty_then(|| lr.map(|r| r.customer_name.clone()).unwrap_or_default())
                        .if_empty_then(|| fb.map(|b| b.owner_name.clone()).unwrap_or_default())
                };
                let eff_op = if !pv.operator_name.is_empty() {
                    pv.operator_name.clone()
                } else {
                    sib.map(|m| m.sanchalak_name.clone())
                        .unwrap_or_default()
                        .if_empty_then(|| mem.map(|m| m.sanchalak_name.clone()).unwrap_or_default())
                        .if_empty_then(|| lr.map(|r| r.operator_name.clone()).unwrap_or_default())
                        .if_empty_then(|| fb.map(|b| b.operator_name.clone()).unwrap_or_default())
                };
                let eff_phone = if !pv.phone.is_empty() {
                    pv.phone.clone()
                } else {
                    sib.map(|m| m.phone.clone())
                        .unwrap_or_default()
                        .if_empty_then(|| mem.map(|m| m.phone.clone()).unwrap_or_default())
                        .if_empty_then(|| lr.map(|r| r.phone.clone()).unwrap_or_default())
                        .if_empty_then(|| fb.map(|b| b.phone.clone()).unwrap_or_default())
                };
                let eff_addr = if !pv.address.is_empty() {
                    pv.address.clone()
                } else {
                    sib.map(|m| m.address.clone())
                        .unwrap_or_default()
                        .if_empty_then(|| mem.map(|m| m.address.clone()).unwrap_or_default())
                        .if_empty_then(|| lr.map(|r| r.address.clone()).unwrap_or_default())
                        .if_empty_then(|| fb.map(|b| b.address.clone()).unwrap_or_default())
                };
                let eff_vtype = if !pv.vehicle_type.is_empty() {
                    pv.vehicle_type.clone()
                } else {
                    sib.map(|m| m.vehicle_type.clone())
                        .unwrap_or_default()
                        .if_empty_then(|| mem.map(|m| m.vehicle_type.clone()).unwrap_or_default())
                        .if_empty_then(|| lr.map(|r| r.vehicle_type.clone()).unwrap_or_default())
                        .if_empty_then(|| fb.map(|b| b.vehicle_type.clone()).unwrap_or_default())
                };
                let eff_mno = resolve_pv_member_number(pv, &display_vehicle_number)
                    .if_empty_then(|| sib.map(|m| m.member_number.clone()).unwrap_or_default())
                    .if_empty_then(|| mem.map(|m| m.member_number.clone()).unwrap_or_default());
                hit = eff_phone.to_ascii_lowercase().contains(sl)
                    || eff_mno.to_ascii_lowercase().contains(sl);
                if !hit {
                    if let Some(ref sn) = search_norm {
                        hit = normalize_key(&eff_owner).contains(sn)
                            || normalize_key(&eff_op).contains(sn)
                            || normalize_key(&eff_addr).contains(sn)
                            || normalize_key(&eff_vtype).contains(sn);
                    }
                }
                if !eff_mno.is_empty() {
                    resolved_member_number = Some(eff_mno);
                }
            }
            if !hit {
                continue;
            }
        }

        matching.push(VehicleListItem {
            idx,
            display_vehicle_number,
            resolved_member_number,
        });
    }

    // Item 8: Deduplicate multiple non-merged rows sharing the same VehicleId, keeping the latest row.
    let mut best_by_vid: HashMap<String, usize> = HashMap::new();
    let mut deduped_matching: Vec<VehicleListItem> = Vec::with_capacity(matching.len());
    for item in matching {
        let pv = &vri.vehicles[item.idx];
        let vid_key = narayani_core::normalize_ascii_digits(pv.vehicle_id.trim()).to_ascii_lowercase();
        if !vid_key.is_empty() && vid_key != "0" && vid_key != pv.db_id.to_string() {
            if let Some(&pos) = best_by_vid.get(&vid_key) {
                let prev_id = vri.vehicles[deduped_matching[pos].idx].db_id;
                let prev_key = cache
                    .read_ref(ResourceName::VehicleResource, prev_id)
                    .map(parse_vehicle_cache_sort_key);
                let cur_key = cache
                    .read_ref(ResourceName::VehicleResource, pv.db_id)
                    .map(parse_vehicle_cache_sort_key);
                if cur_key > prev_key {
                    deduped_matching[pos] = item;
                }
                continue;
            }
            best_by_vid.insert(vid_key, deduped_matching.len());
        }
        deduped_matching.push(item);
    }
    let mut matching = deduped_matching;

    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let cmp_veh = |a: &VehicleListItem, b: &VehicleListItem| {
        a.display_vehicle_number
            .is_empty()
            .cmp(&b.display_vehicle_number.is_empty())
            .then_with(|| a.display_vehicle_number.cmp(&b.display_vehicle_number))
            .then_with(|| vri.vehicles[a.idx].db_id.cmp(&vri.vehicles[b.idx].db_id))
    };
    let end = (page.max(1) - 1)
        .saturating_mul(page_size)
        .saturating_add(page_size)
        .min(matching.len());
    if end > 0 && end < matching.len() {
        matching.select_nth_unstable_by(end - 1, cmp_veh);
        matching[..end].sort_unstable_by(cmp_veh);
    } else {
        matching.sort_unstable_by(cmp_veh);
    }

    let (page_items, pagination) = paginate(&matching, page, page_size, 100);
    let fields_filter: Option<Vec<String>> = q
        .fields
        .as_deref()
        .map(str::trim)
        .filter(|raw| {
            !raw.is_empty()
                && !raw.eq_ignore_ascii_case("compact")
                && !raw.eq_ignore_ascii_case("full")
                && !raw.eq_ignore_ascii_case("all")
                && !raw.eq_ignore_ascii_case("default")
        })
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());

    let rows: Vec<VehiclesListRowDto> = page_items
        .into_iter()
        .map(|item| {
            let pv = &vri.vehicles[item.idx];
            let (sib, mem, lr, fb) = resolve_pv_fallbacks(pv, &item.display_vehicle_number);
            let member_number = item
                .resolved_member_number
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| resolve_pv_member_number(pv, &item.display_vehicle_number))
                .if_empty_then(|| sib.map(|m| m.member_number.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.member_number.clone()).unwrap_or_default());
            let effective_vehicle_type = pv
                .vehicle_type
                .clone()
                .if_empty_then(|| sib.map(|m| m.vehicle_type.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.vehicle_type.clone()).unwrap_or_default())
                .if_empty_then(|| lr.map(|r| r.vehicle_type.clone()).unwrap_or_default())
                .if_empty_then(|| fb.map(|b| b.vehicle_type.clone()).unwrap_or_default());
            let owner_name = pv
                .owner_name
                .clone()
                .if_empty_then(|| sib.map(|m| m.owner_name.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.owner_name.clone()).unwrap_or_default())
                .if_empty_then(|| lr.map(|r| r.customer_name.clone()).unwrap_or_default())
                .if_empty_then(|| fb.map(|b| b.owner_name.clone()).unwrap_or_default());
            let operator_name = pv
                .operator_name
                .clone()
                .if_empty_then(|| sib.map(|m| m.sanchalak_name.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.sanchalak_name.clone()).unwrap_or_default())
                .if_empty_then(|| lr.map(|r| r.operator_name.clone()).unwrap_or_default())
                .if_empty_then(|| fb.map(|b| b.operator_name.clone()).unwrap_or_default());
            let phone = pv
                .phone
                .clone()
                .if_empty_then(|| sib.map(|m| m.phone.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.phone.clone()).unwrap_or_default())
                .if_empty_then(|| lr.map(|r| r.phone.clone()).unwrap_or_default())
                .if_empty_then(|| fb.map(|b| b.phone.clone()).unwrap_or_default());
            let address = pv
                .address
                .clone()
                .if_empty_then(|| sib.map(|m| m.address.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.address.clone()).unwrap_or_default())
                .if_empty_then(|| lr.map(|r| r.address.clone()).unwrap_or_default())
                .if_empty_then(|| fb.map(|b| b.address.clone()).unwrap_or_default());
            let branch = pv
                .branch
                .clone()
                .if_empty_then(|| sib.map(|m| m.sangh_branch.clone()).unwrap_or_default())
                .if_empty_then(|| mem.map(|m| m.sangh_branch.clone()).unwrap_or_default())
                .if_empty_then(|| {
                    lr.map(|r| {
                        if !r.branch_name.is_empty() {
                            r.branch_name.clone()
                        } else {
                            r.sangh_branch.clone()
                        }
                    })
                    .unwrap_or_default()
                })
                .if_empty_then(|| {
                    fb.map(|b| {
                        if !b.branch_name.is_empty() {
                            b.branch_name.clone()
                        } else {
                            b.sangh_branch.clone()
                        }
                    })
                    .unwrap_or_default()
                })
                .if_empty_then(|| tenant_ctx.sangh_branch().unwrap_or("").to_string());
            let (billing_cat, tqms_vt) = derived
                .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &effective_vehicle_type);
            let raw_veh_inner = cache
                .read_ref(ResourceName::VehicleResource, pv.db_id)
                .and_then(|r| r.inner_content.as_ref());
            let (
                citizenship_number,
                paper_owner_name,
                resolved_op_name,
                is_bl,
                bl_reason,
                is_disp,
                disp_reason,
                tags,
                reg_date,
            ) = if let Some(inner) = raw_veh_inner {
                let owners_arr = inner
                    .get("Owners")
                    .or_else(|| inner.get("owners"))
                    .and_then(Value::as_array);
                let mut cit = String::new();
                let mut paper = String::new();
                let mut sanch = String::new();
                if let Some(arr) = owners_arr {
                    for (i, o) in arr.iter().enumerate() {
                        if cit.is_empty() {
                            cit = s_field(
                                o,
                                &[
                                    "CitizenshipNumber",
                                    "citizenshipNumber",
                                    "CitizenshipNo",
                                    "citizenshipNo",
                                ],
                            );
                        }
                        let nm = s_field(o, &["Name", "name"]);
                        let low_t = s_field(o, &["Type", "type"]).to_ascii_lowercase();
                        let is_p = o
                            .get("IsSawariDhani")
                            .or_else(|| o.get("isSawariDhani"))
                            .or_else(|| o.get("isPaperOwner"))
                            .and_then(Value::as_bool)
                            == Some(true)
                            || low_t.contains("paper")
                            || low_t.contains("sawari");
                        let is_s = o
                            .get("IsSanchalak")
                            .or_else(|| o.get("isSanchalak"))
                            .and_then(Value::as_bool)
                            == Some(true)
                            || low_t.contains("sanchalak");
                        if is_p && paper.is_empty() {
                            paper = nm;
                        } else if is_s && sanch.is_empty() {
                            sanch = nm;
                        } else if arr.len() >= 2 && i == 0 && sanch.is_empty() {
                            sanch = nm;
                        } else if arr.len() >= 2 && i >= 1 && paper.is_empty() {
                            paper = nm;
                        } else if arr.len() == 1 && paper.is_empty() {
                            paper = nm;
                        }
                    }
                }
                if cit.is_empty() {
                    cit = s_field(inner, &["CitizenshipNumber", "citizenshipNumber"]);
                }
                let opt_str = |paths: &[&str]| -> Option<String> {
                    paths.iter().find_map(|p| {
                        inner
                            .pointer(p)
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from)
                    })
                };
                let bl = is_vehicle_blacklisted(inner);
                let bl_r = opt_str(&[
                    "/operationalMetadata/blacklistedReason",
                    "/metadata/blacklistedReason",
                    "/blacklistedReason",
                ]);
                let disp = derived
                    .settings_for_tenant(&tenant_ctx)
                    .vehicle_management
                    .displaced_tagging
                    .enabled
                    && is_vehicle_displaced(inner);
                let disp_r = opt_str(&[
                    "/operationalMetadata/displacedReason",
                    "/metadata/displacedReason",
                    "/displacedReason",
                ]);
                let t = narayani_vehicle_history::extract_vehicle_tags(inner);
                let rd = s_field(
                    inner,
                    &[
                        "RegistrationDate",
                        "registrationDate",
                        "RegisteredDate",
                        "registeredDate",
                    ],
                )
                .if_empty_then(|| {
                    inner
                        .get("Registration")
                        .map(|r| s_field(r, &["Date", "RegisteredDate", "RegistrationDate"]))
                        .unwrap_or_default()
                });
                (cit, paper, sanch, bl, bl_r, disp, disp_r, t, rd)
            } else {
                (
                    String::new(),
                    String::new(),
                    String::new(),
                    false,
                    None,
                    false,
                    None,
                    Vec::new(),
                    String::new(),
                )
            };
            let final_operator = if !operator_name.is_empty() {
                operator_name
            } else {
                resolved_op_name
            };
            let latest_bill_number = lr.map(|r| r.receipt_number.clone()).unwrap_or_default();
            let latest_bill_date = lr
                .map(|r| normalize_date_display(&r.billing_date))
                .unwrap_or_default();
            let valid_until = lr.map(|r| r.period_end.clone()).unwrap_or_default();
            VehiclesListRowDto {
                id: pv.db_id,
                vehicle_id: pv.vehicle_id.clone(),
                member_number,
                vehicle_number: item.display_vehicle_number,
                vehicle_type: effective_vehicle_type,
                billing_category: billing_cat,
                tqms_vehicle_type: tqms_vt,
                owner_name,
                operator_name: final_operator,
                paper_owner_name,
                citizenship_number,
                phone,
                is_dummy_phone_used: pv.is_dummy_phone_used,
                branch,
                status: pv.status.clone(),
                address,
                is_blacklisted: is_bl,
                blacklisted_reason: bl_reason,
                is_displaced: is_disp,
                displaced_reason: disp_reason,
                tags,
                registration_date: reg_date,
                latest_bill_number,
                latest_bill_date,
                valid_until,
            }
        })
        .collect();

                (
                    pagination.total,
                    pagination.page,
                    pagination.page_size,
                    pagination.total_pages,
                    rows,
                    fields_filter,
                )
            };

            let bytes = if let Some(ref fields) = fields_filter {
                let projected_rows: Vec<Value> = rows
                    .into_iter()
                    .map(|r| {
                        let val = serde_json::to_value(&r).unwrap_or(Value::Null);
                        crate::http_cache::project_json_fields(&val, fields)
                    })
                    .collect();
                let payload = VehiclesListProjectedPayloadDto {
                    total,
                    page: page_out,
                    page_size: page_size_out,
                    total_pages,
                    rows: projected_rows,
                };
                with_scratch_buf(|buf| {
                    let _ = serde_json::to_writer(&mut *buf, &payload);
                    Bytes::copy_from_slice(buf)
                })
            } else {
                let payload = VehiclesListPayloadDto {
                    total,
                    page: page_out,
                    page_size: page_size_out,
                    total_pages,
                    rows,
                };
                with_scratch_buf(|buf| {
                    let _ = serde_json::to_writer(&mut *buf, &payload);
                    Bytes::copy_from_slice(buf)
                })
            };
            views_bytes_cache().insert_bytes_verified(
                post_key,
                post_canon_bytes,
                post_etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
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
    name_norm: String,
    owner_type: String,
    phone: String,
    phone_lower: String,
    identity_number: String,
    identity_lower: String,
    address: String,
    address_norm: String,
    seen_vehicles: HashSet<(String, String)>,
    searchable_plates: Vec<String>,
    matched_search_expansion: bool,
    vehicle_entries: Vec<(usize, String)>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OwnerVehicleItemDto {
    vehicle_id: String,
    vehicle_number: String,
    vehicle_type: String,
    billing_category: String,
    tqms_vehicle_type: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehicleOwnerRowDto {
    owner_key: String,
    name: String,
    owner_type: String,
    phone: String,
    identity_number: String,
    address: String,
    vehicle_count: usize,
    vehicles: Vec<OwnerVehicleItemDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehiclesOwnersPayloadDto {
    total_owners: usize,
    total_vehicles: usize,
    page: usize,
    page_size: usize,
    total_pages: usize,
    rows: Vec<VehicleOwnerRowDto>,
}

const VEHICLES_OWNERS_RESOURCES: &[ResourceName] = &[
    ResourceName::VehicleResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::BillResource,
];

pub async fn vehicles_owners_handler(
    req: HttpRequest,
    query: web::Query<VehiclesOwnersQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::VehicleResource).await {
        return denied;
    }

    ensure_cache_buckets_loaded(&s_data, VEHICLES_OWNERS_RESOURCES).await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    let (owners_instance_id, derived, tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        (cache.instance_id(), cache.derived_snapshot(), tenant_ctx)
    };
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        VEHICLES_OWNERS_RESOURCES,
        b"vehicles/owners/v5",
        &[],
        &tenant_ctx,
        Some(&req),
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (owners_instance_id, "vehicles/owners", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let payload = {
                let cache = s_data_c.cache.read().await;
                let branch_filter = q
                    .branch
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
                    .map(str::to_ascii_lowercase);

                let derived = cache.derived_snapshot();
                let latest_plate_index =
                    derived.history_latest_for_tenant(tenant_ctx.sangh_branch());
                let vri = &derived.vehicle_read_index;

                let search_raw_owned = q
                    .search
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(narayani_core::normalize_ascii_digits);
                let search_raw = search_raw_owned.as_deref();
                let search_lower = search_raw.map(str::to_ascii_lowercase);
                let search_norm = search_raw.map(normalize_key);
                let search_plate = search_raw
                    .map(normalize_vehicle_search)
                    .filter(|s| !s.is_empty());
                let search_expansion = search_raw.map(|raw| {
                    if !cache.is_history_dirty() {
                        derived
                            .history_search_for_tenant(&tenant_ctx)
                            .expand_query(raw)
                    } else {
                        let history_refs: Vec<&DatabaseResource> = cache
                            .read_all_scoped(ResourceName::VehicleHistoryResource, &tenant_ctx)
                            .unwrap_or_default();
                        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                            history_refs.into_iter(),
                            raw,
                        )
                    }
                });

                let mut groups: FxHashMap<String, OwnerGroupBuilder> = FxHashMap::default();
                let mut total_vehicles_in_scope = 0usize;

                // BE-25: Deduplicate non-merged VehicleResource rows per VehicleId keeping latest sort key.
                let tenant_indices = vri.indices_for_tenant(&tenant_ctx);
                let veh_bucket = cache.cache.get(&ResourceName::VehicleResource);
                let mut best_by_vid: FxHashMap<
                    String,
                    (
                        usize,
                        (Option<chrono::DateTime<chrono::Utc>>, i64, Option<chrono::DateTime<chrono::Utc>>, i32),
                    ),
                > = FxHashMap::default();
                let mut deduped_indices: Vec<usize> = Vec::with_capacity(tenant_indices.len());
                for &idx in tenant_indices.iter() {
                    let pv = &vri.vehicles[idx];
                    if pv.is_merged {
                        continue;
                    }
                    if !pv.vehicle_id.is_empty() {
                        let sort_key = veh_bucket
                            .and_then(|m| m.get(&pv.db_id))
                            .map(parse_vehicle_cache_sort_key)
                            .unwrap_or((None, 0, None, pv.db_id));
                        let key = pv.vehicle_id_lower.clone();
                        match best_by_vid.get_mut(&key) {
                            None => {
                                best_by_vid.insert(key, (idx, sort_key));
                            }
                            Some((best_idx, best_key)) => {
                                if sort_key > *best_key {
                                    *best_idx = idx;
                                    *best_key = sort_key;
                                }
                            }
                        }
                    } else {
                        deduped_indices.push(idx);
                    }
                }
                deduped_indices.extend(best_by_vid.into_values().map(|(idx, _)| idx));
                for idx in deduped_indices {
                    let pv = &vri.vehicles[idx];
                    let is_unreg = matches!(
                        pv.status.to_ascii_uppercase().as_str(),
                        "DEREGISTERED" | "UNREGISTERED" | "NON_REGISTERED"
                    );
                    let has_valid_bill = (!pv.vehicle_id.is_empty()
                        && cache
                            .report_index
                            .by_vehicle_id
                            .contains_key(pv.vehicle_id.as_str()))
                        || (!pv.vehicle_number.is_empty()
                            && normalize_vehicle_number(&pv.vehicle_number).is_some_and(|n| {
                                cache.report_index.by_vehicle_norm.contains_key(n.as_str())
                            }))
                        || (!pv.vehicle_number.is_empty()
                            && canonical_normalized_key(&pv.vehicle_number).is_some_and(|c| {
                                cache
                                    .report_index
                                    .by_canonical_plate
                                    .contains_key(c.as_str())
                            }));
                    if pv.is_merged
                        || pv.owners_all_placeholder
                        || (pv.is_placeholder_other && !has_valid_bill)
                        || is_unreg
                        || !(pv.has_tqms_registration || pv.has_real_tqms_vid || has_valid_bill)
                    {
                        continue;
                    }
                    let has_owner_branches =
                        pv.owners.iter().any(|o| !o.sangh_branch.trim().is_empty());
                    if has_owner_branches {
                        let any_owner_in_tenant = tenant_ctx.is_unrestricted_all_branches()
                            || pv.owners.iter().any(|o| {
                                !o.sangh_branch.trim().is_empty()
                                    && tenant_ctx.allows_branch(Some(&o.sangh_branch))
                            });
                        let any_owner_matches_filter = pv.owners.iter().any(|o| {
                            !o.sangh_branch.trim().is_empty()
                                && (tenant_ctx.is_unrestricted_all_branches()
                                    || tenant_ctx.allows_branch(Some(&o.sangh_branch)))
                                && matches_requested_branch_opt(
                                    Some(&o.sangh_branch),
                                    &o.sangh_branch,
                                    branch_filter.as_deref(),
                                )
                        });
                        if !any_owner_in_tenant || !any_owner_matches_filter {
                            continue;
                        }
                    } else if !matches_requested_branch_opt(
                        pv.sangh_branch_opt.as_deref(),
                        &pv.branch,
                        branch_filter.as_deref(),
                    ) {
                        continue;
                    }
                    total_vehicles_in_scope += 1;

                    let display_vehicle_number = pv.display_number(latest_plate_index);
                    let exp_hit = search_expansion
                        .as_ref()
                        .is_some_and(|exp| pv.matches_expansion(exp));
                    let vehicle_dedup_key =
                        (pv.vehicle_id.clone(), display_vehicle_number.clone());

                    for o in &pv.owners {
                        if narayani_storage::derived::is_placeholder_other_owner(&o.name) {
                            continue;
                        }
                        if has_owner_branches && !o.sangh_branch.trim().is_empty() {
                            if (!tenant_ctx.is_unrestricted_all_branches()
                                && !tenant_ctx.allows_branch(Some(&o.sangh_branch)))
                                || !matches_requested_branch_opt(
                                    Some(&o.sangh_branch),
                                    &o.sangh_branch,
                                    branch_filter.as_deref(),
                                )
                            {
                                continue;
                            }
                        }
                        let builder = groups.entry(o.owner_key.clone()).or_insert_with(|| {
                            OwnerGroupBuilder {
                                owner_key: o.owner_key.clone(),
                                name: o.name.clone(),
                                name_norm: o.name_norm.clone(),
                                owner_type: o.owner_type.clone(),
                                phone: o.phone.clone(),
                                phone_lower: o.phone_lower.clone(),
                                identity_number: o.identity_number.clone(),
                                identity_lower: o.identity_lower.clone(),
                                address: o.address.clone(),
                                address_norm: o.address_norm.clone(),
                                seen_vehicles: HashSet::new(),
                                searchable_plates: Vec::new(),
                                matched_search_expansion: false,
                                vehicle_entries: Vec::new(),
                            }
                        });

                        if builder.name.is_empty() && !o.name.is_empty() {
                            builder.name = o.name.clone();
                            builder.name_norm = o.name_norm.clone();
                        }
                        if builder.phone.is_empty() && !o.phone.is_empty() {
                            builder.phone = o.phone.clone();
                            builder.phone_lower = o.phone_lower.clone();
                        }
                        if builder.identity_number.is_empty() && !o.identity_number.is_empty() {
                            builder.identity_number = o.identity_number.clone();
                            builder.identity_lower = o.identity_lower.clone();
                        }
                        if builder.address.is_empty() && !o.address.is_empty() {
                            builder.address = o.address.clone();
                            builder.address_norm = o.address_norm.clone();
                        }
                        builder.matched_search_expansion |= exp_hit;
                        if builder.seen_vehicles.insert(vehicle_dedup_key.clone()) {
                            builder
                                .vehicle_entries
                                .push((idx, display_vehicle_number.clone()));
                            if search_raw.is_some() {
                                if !display_vehicle_number.is_empty() {
                                    builder.searchable_plates.push(display_vehicle_number.clone());
                                }
                                if !pv.vehicle_number.is_empty()
                                    && pv.vehicle_number != display_vehicle_number
                                {
                                    builder.searchable_plates.push(pv.vehicle_number.clone());
                                }
                                for ep in &pv.extra_plates_norm {
                                    if !ep.is_empty() {
                                        builder.searchable_plates.push(ep.clone());
                                    }
                                }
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
                        let hit_basic = g.phone_lower.contains(sl)
                            || g.identity_lower.contains(sl)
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
                        search_norm
                            .as_ref()
                            .is_some_and(|sn| g.name_norm.contains(sn) || g.address_norm.contains(sn))
                    })
                    .collect();

                let page = q.page.unwrap_or(1);
                let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
                let cmp_owners = |a: &OwnerGroupBuilder, b: &OwnerGroupBuilder| {
                    cmp_ascii_ignore_case(&a.name, &b.name)
                        .then_with(|| a.owner_key.cmp(&b.owner_key))
                };
                let end = (page.max(1) - 1)
                    .saturating_mul(page_size)
                    .saturating_add(page_size)
                    .min(owner_builders.len());
                if end > 0 && end < owner_builders.len() {
                    owner_builders.select_nth_unstable_by(end - 1, cmp_owners);
                    owner_builders[..end].sort_unstable_by(cmp_owners);
                } else {
                    owner_builders.sort_unstable_by(cmp_owners);
                }

                let total_owners = owner_builders.len();
                let (page_builders, pagination) = paginate(&owner_builders, page, page_size, 100);
                let rows: Vec<VehicleOwnerRowDto> = page_builders
                    .into_iter()
                    .map(|g| {
                        let vehicles: Vec<OwnerVehicleItemDto> = g
                            .vehicle_entries
                            .into_iter()
                            .map(|(vidx, display_vehicle_number)| {
                                let pv = &vri.vehicles[vidx];
                                let (billing_cat, tqms_vt) =
                                    derived.resolve_canonical_vehicle_types(
                                        tenant_ctx.sangh_branch(),
                                        &pv.vehicle_type,
                                    );
                                OwnerVehicleItemDto {
                                    vehicle_id: pv.vehicle_id.clone(),
                                    vehicle_number: display_vehicle_number,
                                    vehicle_type: pv.vehicle_type.clone(),
                                    billing_category: billing_cat,
                                    tqms_vehicle_type: tqms_vt,
                                }
                            })
                            .collect();
                        let vehicle_count = vehicles.len();
                        VehicleOwnerRowDto {
                            owner_key: g.owner_key,
                            name: g.name,
                            owner_type: g.owner_type,
                            phone: g.phone,
                            identity_number: g.identity_number,
                            address: g.address,
                            vehicle_count,
                            vehicles,
                        }
                    })
                    .collect();

                VehiclesOwnersPayloadDto {
                    total_owners,
                    total_vehicles: total_vehicles_in_scope,
                    page: pagination.page,
                    page_size: pagination.page_size,
                    total_pages: pagination.total_pages,
                    rows,
                }
            };

            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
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
    #[serde(alias = "vehicle_types")]
    pub vehicle_types: Option<String>,
    #[serde(alias = "vehicle_type")]
    pub vehicle_type: Option<String>,
    #[serde(alias = "date_from")]
    pub date_from: Option<String>,
    #[serde(alias = "date_to")]
    pub date_to: Option<String>,
    #[serde(alias = "phone_filter")]
    pub phone_filter: Option<String>,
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
            ResourceName::BillingRuleResource,
            ResourceName::SettingResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let q = query.into_inner();
    const ARREARS_RESOURCES: &[ResourceName] = &[
        ResourceName::VehicleResource,
        ResourceName::BillResource,
        ResourceName::BillingRuleResource,
        ResourceName::SettingResource,
        ResourceName::VehicleHistoryResource,
    ];
    let mut cache = s_data.cache.read().await;
    let derived_snap = cache.derived_snapshot();
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let today = chrono::Local::now().date_naive();
    let today_days = chrono::Datelike::num_days_from_ce(&today).to_le_bytes();
    let comp_ver = crate::tqms_integration::compliance_cache_version();
    let arrears_instance_id = cache.instance_id();
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived_snap,
        ARREARS_RESOURCES,
        b"vehicles/compliance/arrears/v8",
        &[&comp_ver.to_le_bytes(), &today_days],
        &tenant_ctx,
        Some(&req),
    );
    let mut etag = unsafe { std::str::from_utf8_unchecked(&etag_stack) }.to_owned();
    if if_none_match_matches(&req, &etag) {
        return bytes_response_with_cache_control_req(
            &req,
            &etag,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    if let Some((hit, gz)) = views_bytes_cache().get_verified(
        &(arrears_instance_id, "vehicles/compliance/arrears", etag_hash),
        &canon,
    ) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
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
    let vehicle_types_filter: Vec<String> = {
        let mut out: Vec<String> = Vec::new();
        for raw_opt in [q.vehicle_types.as_deref(), q.vehicle_type.as_deref()] {
            if let Some(raw) = raw_opt {
                for tok in raw.split(',') {
                    let t = tok.trim().to_ascii_lowercase();
                    if !t.is_empty() && t != "all" && !out.contains(&t) {
                        out.push(t);
                    }
                }
            }
        }
        out
    };
    let search_raw_owned = q
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(narayani_core::normalize_ascii_digits);
    let search_raw = search_raw_owned.as_deref();
    let search_lower = search_raw.map(str::to_ascii_lowercase);
    let search_norm = search_raw.map(normalize_key);
    let search_plate = search_raw
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());
    let mut hydrated_pre = false;
    if hydrate_compliance && is_doc_view && s_data.tqms_client.base_url_key().is_some() {
        let missing_tenant_plates: Vec<String> = {
            let derived_pre = cache.derived();
            let latest_plate_pre = derived_pre.history_latest_for_tenant(tenant_ctx.sangh_branch());
            let vri_pre = &derived_pre.vehicle_read_index;
            let veh_map_pre = cache.cache.get(&ResourceName::VehicleResource);
            let search_exp_pre = search_raw.map(|raw| {
                let history_refs: Vec<&DatabaseResource> = cache
                    .read_all(ResourceName::VehicleHistoryResource)
                    .unwrap_or_default();
                narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                    history_refs.into_iter(),
                    raw,
                )
            });
            let mut plates_to_hydrate: Vec<String> = Vec::new();
            let mut seen_p: HashSet<String> = HashSet::new();
            for &idx in vri_pre.indices_for_tenant(&tenant_ctx).iter() {
                if plates_to_hydrate.len() >= 200 {
                    break;
                }
                let pv = &vri_pre.vehicles[idx];
                if !matches_requested_branch_opt(
                    pv.sangh_branch_opt.as_deref(),
                    &pv.branch,
                    branch_filter.as_deref(),
                ) {
                    continue;
                }
                if !vehicle_types_filter.is_empty() {
                    let (billing_cat, tqms_vt) = derived_pre.resolve_canonical_vehicle_types(
                        tenant_ctx.sangh_branch(),
                        &pv.vehicle_type,
                    );
                    let pv_vt_lc = pv.vehicle_type.trim().to_ascii_lowercase();
                    let bcat_lc = billing_cat.trim().to_ascii_lowercase();
                    let tvt_lc = tqms_vt.trim().to_ascii_lowercase();
                    let vt_match = vehicle_types_filter.iter().any(|f| {
                        (!pv_vt_lc.is_empty() && pv_vt_lc == *f)
                            || (!bcat_lc.is_empty() && bcat_lc == *f)
                            || (!tvt_lc.is_empty() && tvt_lc == *f)
                    });
                    if !vt_match {
                        continue;
                    }
                }
                let display_vnum = pv.display_number(latest_plate_pre);
                let plate_valid = if display_vnum == pv.vehicle_number {
                    pv.has_valid_plate
                } else {
                    narayani_plate::is_valid_vehicle_plate(&display_vnum)
                };
                if !plate_valid {
                    continue;
                }
                if let Some(ref sl) = search_lower {
                    let mut hit = display_vnum.to_ascii_lowercase().contains(sl)
                        || pv.vehicle_number_lower.contains(sl)
                        || pv.vehicle_id_lower.contains(sl)
                        || pv.phone_lower.contains(sl);
                    if !hit {
                        if let Some(ref sn) = search_norm {
                            hit = pv.owner_name_norm.contains(sn)
                                || pv.operator_name_norm.contains(sn);
                        }
                    }
                    if !hit {
                        if let Some(ref sp) = search_plate {
                            hit = normalize_vehicle_search(&display_vnum).contains(sp)
                                || pv.search_plate.contains(sp);
                        }
                    }
                    if !hit {
                        hit = search_exp_pre
                            .as_ref()
                            .is_some_and(|exp| pv.matches_expansion(exp));
                    }
                    if !hit {
                        continue;
                    }
                }
                let veh_res = veh_map_pre.and_then(|m| m.get(&pv.db_id));
                let has_docs = crate::tqms_integration::get_cached_documents_for_plate(
                    &s_data,
                    &pv.vehicle_number,
                )
                .or_else(|| {
                    crate::tqms_integration::get_cached_documents_for_plate(&s_data, &display_vnum)
                })
                .or_else(|| {
                    veh_res.and_then(crate::tqms_integration::extract_persisted_documents_from_vehicle)
                })
                .is_some();
                if !has_docs {
                    let q_plate = if !pv.vehicle_number.is_empty() {
                        pv.vehicle_number.clone()
                    } else {
                        display_vnum
                    };
                    if !q_plate.trim().is_empty() && seen_p.insert(q_plate.clone()) {
                        plates_to_hydrate.push(q_plate);
                    }
                }
            }
            plates_to_hydrate
        };
        if !missing_tenant_plates.is_empty() {
            drop(cache);
            let _ = crate::tqms_integration::hydrate_vehicle_compliance_and_documents_batch(
                &s_data,
                &missing_tenant_plates,
            )
            .await;
            hydrated_pre = true;
            cache = s_data.cache.read().await;
        }
    }
    let mut post_etag_hash = etag_hash;
    let mut post_canon = canon;
    if hydrated_pre {
        let updated_comp_ver = crate::tqms_integration::compliance_cache_version();
        let d_post = cache.derived_snapshot();
        let (eh, es, c) = views_etag_and_canon(
            &d_post,
            ARREARS_RESOURCES,
            b"vehicles/compliance/arrears/v8",
            &[&updated_comp_ver.to_le_bytes(), &today_days],
            &tenant_ctx,
            Some(&req),
        );
        post_etag_hash = eh;
        post_canon = c;
        etag = unsafe { std::str::from_utf8_unchecked(&es) }.to_owned();
    }
    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(tenant_ctx.sangh_branch());
    let history_alias = get_history_alias_view(&cache);
    let app_settings = derived.settings_for_tenant(&tenant_ctx);
    let arrears_cfg = &app_settings.billing.arrears;
    let need_rule_eval = match view_lower.as_str() {
        "paidexpired" | "paid_expired" => {
            arrears_cfg.paid_expired.enabled
                && (arrears_cfg
                    .paid_expired
                    .billing_rule_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                    || arrears_cfg
                        .paid_expired
                        .fee_head_id
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty()))
        }
        "monthlypaid" | "monthly_paid" => {
            arrears_cfg.monthly_paid.enabled
                && (arrears_cfg
                    .monthly_paid
                    .billing_rule_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                    || arrears_cfg
                        .monthly_paid
                        .fee_head_id
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty()))
        }
        _ => false,
    };
    let (tenant_bills_for_arrears, tenant_rules_for_arrears) = if need_rule_eval {
        (
            cache
                .read_all_scoped(ResourceName::BillResource, &tenant_ctx)
                .unwrap_or_default(),
            cache
                .read_all_scoped(ResourceName::BillingRuleResource, &tenant_ctx)
                .unwrap_or_default(),
        )
    } else {
        (Vec::new(), Vec::new())
    };
    let search_expansion = search_raw.map(|raw| {
        let history_refs: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        narayani_vehicle_history::VehicleSearchExpansion::from_histories(
            history_refs.into_iter(),
            raw,
        )
    });

    let membership_only_receipts = !matches!(view_lower.as_str(), "neverbilled" | "never_billed");
    let latest_receipts_arc =
        get_or_build_latest_receipts(&cache, &tenant_ctx, membership_only_receipts);
    let date_from_parsed = q
        .date_from
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(parse_naive_date_converting_bs_to_ad);
    let date_to_parsed = q
        .date_to
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(parse_naive_date_converting_bs_to_ad);
    let phone_filter_norm = q
        .phone_filter
        .as_deref()
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .filter(|s| !s.is_empty() && s != "all");
    let (latest_by_vid, latest_by_plate) = (&latest_receipts_arc.0, &latest_receipts_arc.1);
    let vri = &derived.vehicle_read_index;
    let veh_cache_map = cache.cache.get(&ResourceName::VehicleResource);

    let compute_effective_comp = |pv: &narayani_storage::ProjectedVehicle,
                                  display_vnum: &str|
     -> Value {
        let ttl_comp = crate::tqms_integration::get_cached_compliance_for_plate(
            &s_data,
            &pv.vehicle_number,
        )
        .or_else(|| {
            crate::tqms_integration::get_cached_compliance_for_plate(&s_data, display_vnum)
        });
        let veh_res_opt = veh_cache_map.and_then(|m| m.get(&pv.db_id));
        let inner = veh_res_opt
            .and_then(|r| r.inner_content.as_ref())
            .unwrap_or(&Value::Null);
        let local_comp =
            crate::tqms_integration::extract_normalized_compliance_from_vehicle(inner);
        let persisted_docs = veh_res_opt
            .and_then(crate::tqms_integration::extract_persisted_documents_from_vehicle);
        let with_docs = if persisted_docs.is_some() {
            crate::tqms_integration::merge_tqms_details_and_documents_to_compliance(
                Some(&local_comp),
                None,
                persisted_docs.as_ref(),
            )
        } else {
            local_comp
        };
        if let Some(ref c) = ttl_comp {
            with_docs.pipe_merge_sections(c)
        } else {
            with_docs
        }
    };

    #[derive(Clone)]
    struct ArrearsRowEntry {
        pv_idx: usize,
        vehicle_number: String,
        expiry_date: Option<NaiveDate>,
        expiry_date_str: String,
        comp_status: &'static str,
        overdue_days: i64,
        precomputed_comp: Option<Value>,
        latest_receipt: Option<LatestReceiptInfo>,
    }

    let tenant_indices = vri.indices_for_tenant(&tenant_ctx);
    let mut matched: Vec<ArrearsRowEntry> = Vec::with_capacity(tenant_indices.len());
    for &idx in tenant_indices.iter() {
        let pv = &vri.vehicles[idx];
        if !matches_requested_branch_opt(
            pv.sangh_branch_opt.as_deref(),
            &pv.branch,
            branch_filter.as_deref(),
        ) {
            continue;
        }

        let display_vehicle_number = pv.display_number(latest_plate_index);
        let plate_valid = if display_vehicle_number == pv.vehicle_number {
            pv.has_valid_plate
        } else {
            narayani_plate::is_valid_vehicle_plate(&display_vehicle_number)
        };
        if !plate_valid {
            continue;
        }
        if let Some(ref pf) = phone_filter_norm {
            let has_phone = !pv.phone.trim().is_empty();
            match pf.as_str() {
                "with_phone" | "with-phone" | "has_phone" | "valid" => {
                    if !has_phone {
                        continue;
                    }
                }
                "without_phone" | "without-phone" | "no_phone" | "missing" => {
                    if has_phone {
                        continue;
                    }
                }
                _ => {}
            }
        }
        if !vehicle_types_filter.is_empty() {
            let (billing_cat, tqms_vt) = derived
                .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &pv.vehicle_type);
            let pv_vt_lc = pv.vehicle_type.trim().to_ascii_lowercase();
            let bcat_lc = billing_cat.trim().to_ascii_lowercase();
            let tvt_lc = tqms_vt.trim().to_ascii_lowercase();
            let vt_match = vehicle_types_filter.iter().any(|f| {
                (!pv_vt_lc.is_empty() && pv_vt_lc == *f)
                    || (!bcat_lc.is_empty() && bcat_lc == *f)
                    || (!tvt_lc.is_empty() && tvt_lc == *f)
            });
            if !vt_match {
                continue;
            }
        }
        // Push cheap search filter BEFORE heavy receipt lookup & compliance extraction.
        if let Some(ref sl) = search_lower {
            let mut hit = display_vehicle_number.to_ascii_lowercase().contains(sl)
                || pv.vehicle_number_lower.contains(sl)
                || pv.vehicle_id_lower.contains(sl)
                || pv.phone_lower.contains(sl);
            if !hit {
                if let Some(ref sn) = search_norm {
                    hit = pv.owner_name_norm.contains(sn) || pv.operator_name_norm.contains(sn);
                }
            }
            if !hit {
                if let Some(ref sp) = search_plate {
                    hit = normalize_vehicle_search(&display_vehicle_number).contains(sp)
                        || pv.search_plate.contains(sp);
                }
            }
            if !hit {
                hit = search_expansion
                    .as_ref()
                    .is_some_and(|exp| pv.matches_expansion(exp));
            }
            if !hit {
                continue;
            }
        }
        let mut latest_receipt = lookup_latest_receipt(
            &latest_by_vid,
            &latest_by_plate,
            &pv.vehicle_id,
            &display_vehicle_number,
        )
        .or_else(|| {
            lookup_latest_receipt(
                &latest_by_vid,
                &latest_by_plate,
                &pv.vehicle_id,
                &pv.vehicle_number,
            )
        });
        if latest_receipt.is_none() {
            for evid in &pv.extra_vehicle_ids {
                if let Some(lr) = lookup_latest_receipt(&latest_by_vid, &latest_by_plate, evid, "") {
                    latest_receipt = Some(lr);
                    break;
                }
            }
        }
        if latest_receipt.is_none() {
            for ep in &pv.extra_plates_norm {
                if let Some(lr) = lookup_latest_receipt(
                    &latest_by_vid,
                    &latest_by_plate,
                    &pv.vehicle_id,
                    ep,
                ) {
                    latest_receipt = Some(lr);
                    break;
                }
            }
        }
        if latest_receipt.is_none() {
            let mut plates_buf: Vec<&str> = Vec::with_capacity(2);
            if !display_vehicle_number.is_empty() {
                plates_buf.push(display_vehicle_number.as_str());
            }
            if !pv.vehicle_number.is_empty() && pv.vehicle_number != display_vehicle_number {
                plates_buf.push(pv.vehicle_number.as_str());
            }
            let (hist_vids, hist_plates) = history_alias.all_vids_and_plates_for(
                (pv.db_id > 0).then_some(pv.db_id),
                (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                &plates_buf,
            );
            for hv in &hist_vids {
                if let Some(lr) = latest_by_vid.get(hv) {
                    latest_receipt = Some(lr);
                    break;
                }
            }
            if latest_receipt.is_none() {
                for hp in &hist_plates {
                    if let Some(lr) = lookup_latest_receipt(
                        &latest_by_vid,
                        &latest_by_plate,
                        &pv.vehicle_id,
                        hp,
                    ) {
                        latest_receipt = Some(lr);
                        break;
                    }
                }
            }
        }

        let (include, expiry_date_str, parsed_expiry_date, comp_status, precomputed_comp) =
            if is_doc_view {
                let effective_comp = compute_effective_comp(pv, &display_vehicle_number);
                let (s, d, st) = crate::tqms_integration::extract_compliance_expiry_and_status(
                    &effective_comp,
                    &view_lower,
                    today,
                );
                (true, s, d, st, Some(effective_comp))
            } else {
                let (inc, s, d, st) = match view_lower.as_str() {
                    "neverbilled" | "never_billed" => {
                        let inc = latest_receipt.is_none();
                        (inc, String::new(), None, "unknown")
                    }
                    "paidexpired" | "paid_expired" => {
                        let d = latest_receipt.and_then(|lr| lr.period_end_date);
                        let s = latest_receipt
                            .map(|lr| lr.period_end.clone())
                            .unwrap_or_default();
                        let inc = if need_rule_eval {
                            let eval = narayani_settings::evaluate_vehicle_arrears(
                                arrears_cfg,
                                (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                                Some(display_vehicle_number.as_str()),
                                &tenant_bills_for_arrears,
                                &tenant_rules_for_arrears,
                                today,
                            );
                            eval.paid_expired.is_expired
                        } else {
                            d.is_some_and(|exp| exp < today)
                        };
                        (inc, s, d, "expired")
                    }
                    "monthlypaid" | "monthly_paid" => {
                        let inc = if need_rule_eval {
                            let eval = narayani_settings::evaluate_vehicle_arrears(
                                arrears_cfg,
                                (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str()),
                                Some(display_vehicle_number.as_str()),
                                &tenant_bills_for_arrears,
                                &tenant_rules_for_arrears,
                                today,
                            );
                            eval.monthly_paid.paid_months > 0
                        } else {
                            latest_receipt.is_some_and(|lr| lr.billing_months > 0)
                        };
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
                        let inc = latest_receipt.is_some();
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
                };
                (inc, s, d, st, None)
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

        let parsed_exp_sort = parsed_expiry_date.or_else(|| {
            non_empty_opt(Some(expiry_date_str.as_str()))
                .and_then(parse_naive_date_converting_bs_to_ad)
        });
        if date_from_parsed.is_some() || date_to_parsed.is_some() {
            let target_date = if is_doc_view {
                parsed_exp_sort
            } else {
                latest_receipt
                    .and_then(|lr| parse_naive_date_converting_bs_to_ad(&lr.billing_date))
            };
            let Some(td) = target_date else {
                continue;
            };
            if date_from_parsed.is_some_and(|df| td < df) {
                continue;
            }
            if date_to_parsed.is_some_and(|dt| td > dt) {
                continue;
            }
        }
        let ov_days = overdue_days.unwrap_or(0);
        matched.push(ArrearsRowEntry {
            pv_idx: idx,
            vehicle_number: display_vehicle_number,
            expiry_date: parsed_exp_sort,
            expiry_date_str,
            comp_status,
            overdue_days: ov_days,
            precomputed_comp,
            latest_receipt: latest_receipt.cloned(),
        });
    }

    let sort_by_raw = q.sort_by.as_deref().map(str::trim).unwrap_or("");
    let sort_order_raw = q.sort_order.as_deref().map(str::trim).unwrap_or("");
    let page = q.page.unwrap_or(1);
    let page_size = q.page_size.unwrap_or(25).clamp(1, 100);
    let cmp_arrears = |a: &ArrearsRowEntry, b: &ArrearsRowEntry| {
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
    };
    let end = (page.max(1) - 1)
        .saturating_mul(page_size)
        .saturating_add(page_size)
        .min(matched.len());
    if end > 0 && end < matched.len() {
        matched.select_nth_unstable_by(end - 1, cmp_arrears);
        matched[..end].sort_unstable_by(cmp_arrears);
    } else {
        matched.sort_unstable_by(cmp_arrears);
    }

    let (rows_slice, pagination) = paginate(&matched, page, page_size, 100);
    let mut tqms_plates: Vec<String> = Vec::with_capacity(rows_slice.len());
    let mut row_has_docs: Vec<bool> = Vec::with_capacity(rows_slice.len());
    let mut rows: Vec<Value> = Vec::with_capacity(rows_slice.len());
    for entry in rows_slice {
        let pv = &vri.vehicles[entry.pv_idx];
        let raw_plate = if !pv.vehicle_number.is_empty() {
            pv.vehicle_number.clone()
        } else {
            entry.vehicle_number.clone()
        };
        tqms_plates.push(raw_plate);
        let (billing_cat, tqms_vt) = derived
            .resolve_canonical_vehicle_types(tenant_ctx.sangh_branch(), &pv.vehicle_type);
        let latest_receipt = entry.latest_receipt.as_ref();
        let effective_comp = entry
            .precomputed_comp
            .clone()
            .unwrap_or_else(|| compute_effective_comp(pv, &entry.vehicle_number));
        let veh_res = veh_cache_map.and_then(|m| m.get(&pv.db_id));
        let cached_or_persisted_docs = if is_doc_view || include_documents {
            crate::tqms_integration::get_cached_documents_for_plate(&s_data, &pv.vehicle_number)
                .or_else(|| {
                    crate::tqms_integration::get_cached_documents_for_plate(
                        &s_data,
                        &entry.vehicle_number,
                    )
                })
                .or_else(|| {
                    veh_res.and_then(crate::tqms_integration::extract_persisted_documents_from_vehicle)
                })
        } else {
            None
        };
        row_has_docs.push(cached_or_persisted_docs.is_some());
        let row_hydrated = !is_doc_view
            || crate::tqms_integration::has_sufficient_document_compliance(
                &effective_comp,
                &view_lower,
            );
        let resolved_owner_name = if !pv.owner_name.trim().is_empty() {
            pv.owner_name.as_str()
        } else if let Some(cn) = latest_receipt
            .map(|lr| lr.customer_name.trim())
            .filter(|s| !s.is_empty())
        {
            cn
        } else {
            pv.owners
                .iter()
                .map(|o| o.name.trim())
                .find(|n| !n.is_empty() && !narayani_storage::derived::is_placeholder_other_owner(n))
                .unwrap_or("")
        };
        let resolved_operator_name = if !pv.operator_name.trim().is_empty() {
            pv.operator_name.as_str()
        } else {
            latest_receipt
                .map(|lr| lr.operator_name.trim())
                .unwrap_or("")
        };
        rows.push(json!({
            "key": pv.vehicle_id,
            "id": pv.db_id,
            "vehicleId": pv.vehicle_id,
            "vehicleNumber": entry.vehicle_number,
            "vehicleType": pv.vehicle_type,
            "billingCategory": billing_cat,
            "tqmsVehicleType": tqms_vt,
            "ownerName": resolved_owner_name,
            "operatorName": resolved_operator_name,
            "phone": pv.phone,
            "branch": pv.branch,
            "lastReceiptNumber": latest_receipt.map(|lr| lr.receipt_number.as_str()).unwrap_or(""),
            "lastBillingDate": latest_receipt.map(|lr| lr.billing_date.as_str()).unwrap_or(""),
            "expiryDate": entry.expiry_date_str,
            "complianceStatus": entry.comp_status,
            "complianceHydrated": row_hydrated,
            "compliance": effective_comp,
            "vehicleDocuments": if include_documents { cached_or_persisted_docs.unwrap_or_else(|| json!([])) } else { json!([]) },
            "overdueDays": entry.overdue_days,
        }));
    }
    drop(cache);

    if hydrate_compliance && is_doc_view && s_data.tqms_client.base_url_key().is_some() {
        let missing_plates: Vec<String> = tqms_plates
            .iter()
            .zip(row_has_docs.iter())
            .filter(|(p, has_docs)| !*has_docs && !p.trim().is_empty())
            .map(|(plate, _)| plate.clone())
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
                            let hydrated_ok =
                                crate::tqms_integration::has_sufficient_document_compliance(
                                    &merged,
                                    &view_lower,
                                );
                            obj.insert("compliance".to_string(), merged);
                            if include_documents {
                                if let Some(ref docs) = fresh.documents {
                                    obj.insert("vehicleDocuments".to_string(), docs.clone());
                                }
                            }
                            obj.insert("complianceHydrated".to_string(), Value::Bool(hydrated_ok));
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
                let updated_comp_ver = crate::tqms_integration::compliance_cache_version();
                let (eh, es, c) = views_etag_and_canon(
                    &derived_snap,
                    ARREARS_RESOURCES,
                    b"vehicles/compliance/arrears/v8",
                    &[&updated_comp_ver.to_le_bytes(), &today_days],
                    &tenant_ctx,
                    Some(&req),
                );
                post_etag_hash = eh;
                post_canon = c;
                etag = unsafe { std::str::from_utf8_unchecked(&es) }.to_owned();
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
    let bytes = with_scratch_buf(|buf| {
        let _ = serde_json::to_writer(&mut *buf, &payload);
        Bytes::copy_from_slice(buf)
    });
    let (_, gz) = views_bytes_cache().insert_bytes_verified(
        (
            arrears_instance_id,
            "vehicles/compliance/arrears",
            post_etag_hash,
        ),
        Bytes::copy_from_slice(&post_canon),
        etag.clone(),
        bytes.clone(),
        0,
    );
    bytes_response_with_cache_control_req(&req, &etag, "private, no-cache", bytes, gz.as_ref())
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
    #[serde(alias = "vehicle_uid")]
    pub vehicle_uid: Option<String>,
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
    let perm_outcome = crate::permissions::enforce_any_request_permission(
        &req,
        &s_data,
        "BillResource",
        &[narayani_auth::action::CREATE, narayani_auth::action::READ],
        None,
    )
    .await;
    if let Some(denied_body) = perm_outcome.denied_body() {
        return crate::permissions::forbidden_response(denied_body);
    }

    let q = query.into_inner();
    let mut vehicle_uids: Vec<String> = Vec::new();
    push_comma_tokens(q.vehicle_uid.as_deref(), &mut vehicle_uids);

    let mut vehicle_numbers: Vec<String> = Vec::new();
    push_comma_tokens(q.vehicle_number.as_deref(), &mut vehicle_numbers);
    push_comma_tokens(q.alt_vehicle_numbers.as_deref(), &mut vehicle_numbers);

    let mut vehicle_ids: Vec<String> = Vec::new();
    push_comma_tokens(q.vehicle_id.as_deref(), &mut vehicle_ids);
    push_comma_tokens(q.alt_vehicle_ids.as_deref(), &mut vehicle_ids);

    if vehicle_numbers.is_empty() && vehicle_ids.is_empty() && vehicle_uids.is_empty() {
        return HttpResponse::BadRequest().json(json!({
            "error": "At least one of vehicleUid, vehicleNumber or vehicleId is required"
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

    const BBV_RESOURCES: &[ResourceName] = &[
        ResourceName::BillResource,
        ResourceName::VehicleResource,
        ResourceName::VehicleHistoryResource,
        ResourceName::PermissionResource,
    ];
    let cache = s_data.cache.read().await;
    let derived = cache.derived_snapshot();
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
        &req,
        &cache,
        non_empty_opt(q.sangh_branch.as_deref()),
    );
    let bill_read_filter = crate::permissions::resolve_effective_bill_read_branch_filter(&req, &cache);
    let bbv_branch_fp = bill_read_filter
        .as_ref()
        .map(|f| f.cache_fp.as_str())
        .unwrap_or("");
    let (bbv_etag_hash, bbv_etag_stack, bbv_canon) = views_etag_and_canon(
        &derived,
        BBV_RESOURCES,
        b"bills/by-vehicle/v7",
        &[bbv_branch_fp.as_bytes()],
        &tenant_ctx,
        Some(&req),
    );
    let bbv_etag = unsafe { std::str::from_utf8_unchecked(&bbv_etag_stack) }.to_owned();
    let bbv_instance_id = cache.instance_id();
    if if_none_match_matches(&req, &bbv_etag) {
        return bytes_response_with_cache_control_req(
            &req,
            &bbv_etag,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    if let Some((hit, gz)) = views_bytes_cache()
        .get_verified(&(bbv_instance_id, "bills/by-vehicle", bbv_etag_hash), &bbv_canon)
    {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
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
    let mut target_uids: HashSet<String> = vehicle_uids
        .iter()
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty())
        .collect();
    let explicit_uid_only = !target_uids.is_empty() && vehicle_numbers.is_empty() && vehicle_ids.is_empty();

    if !target_uids.is_empty() {
        for res in cache
            .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
            .unwrap_or_default()
        {
            if !is_non_null_tombstone(res) {
                continue;
            }
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            let res_uid = crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(res, None);
            if target_uids.contains(&res_uid)
                || inner
                    .get("vehicleUid")
                    .and_then(Value::as_str)
                    .is_some_and(|u| target_uids.contains(u.trim()))
            {
                if let Some(id) = res.id {
                    target_db_ids.insert(id);
                }
                if let Some(vid) = crate::vehicle_reconciliation::extract_tqms_vehicle_id(inner) {
                    push_vid(&mut target_vids, &vid);
                }
                for k in ["VehicleNumber", "vehicleNumber", "NormalizedVehicleNumber", "normalizedVehicleNumber"] {
                    if let Some(p) = inner.get(k).and_then(Value::as_str) {
                        push_plate(&mut target_plates, p);
                    }
                }
            }
        }
        for hist in &history_refs {
            if !tenant_ctx.allows_resource(hist) {
                continue;
            }
            if let Some(h_inner) = hist.inner_content.as_ref() {
                if h_inner
                    .get("vehicleUid")
                    .and_then(Value::as_str)
                    .is_some_and(|u| target_uids.contains(u.trim()))
                {
                    if let Some(id) = h_inner.get("vehicleResourceId").and_then(Value::as_i64) {
                        target_db_ids.insert(id as i32);
                    }
                    if let Some(vid) = extract_string_or_int(h_inner.get("tqmsVehicleId")) {
                        push_vid(&mut target_vids, &vid);
                    }
                    for k in ["vehicleNumber", "previousVehicleNumber", "newVehicleNumber"] {
                        if let Some(p) = h_inner.get(k).and_then(Value::as_str) {
                            push_plate(&mut target_plates, p);
                        }
                    }
                }
            }
        }
    }
    // BE-02 (C6): When explicit vehicle_ids are supplied, expand aliases/history strictly by
    // vehicle_ids / vehicle_uids so reused historical plates do not merge distinct vehicles.
    let has_explicit_vids = !vehicle_ids.is_empty();
    for num in &vehicle_numbers {
        push_plate(&mut target_plates, num);
        if !has_explicit_vids {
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
    let hist_tokens: Vec<&String> = if has_explicit_vids {
        vehicle_ids.iter().collect()
    } else {
        vehicle_numbers.iter().chain(vehicle_ids.iter()).collect()
    };
    if !cache.is_history_dirty() {
        let hist_idx = derived.history_search_for_tenant(&tenant_ctx);
        for token in hist_tokens {
            let exp = hist_idx.expand_query(token);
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
    } else {
        for token in hist_tokens {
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
    }

    // O(1) secondary index expansion over VehicleReadIndex to gather sibling plates / VehicleIds
    // without mixing database primary keys (`db_id`) into TQMS `VehicleId` sets.
    let vri = &derived.vehicle_read_index;
    if vri.built {
        let mut seen_idx: HashSet<usize> = HashSet::new();
        let mut queue: Vec<usize> = Vec::new();
        for &db_id in &target_db_ids {
            if let Some(&idx) = vri.by_db_id.get(&db_id) {
                if seen_idx.insert(idx) {
                    queue.push(idx);
                }
            }
        }
        for vid in &target_vids {
            let lower = vid.to_ascii_lowercase();
            if let Some(idxs) = vri.by_vehicle_id.get(&lower) {
                for &idx in idxs {
                    if seen_idx.insert(idx) {
                        queue.push(idx);
                    }
                }
            }
        }
        for plate in &target_plates {
            if let Some(idxs) = vri.by_plate_norm.get(plate) {
                for &idx in idxs {
                    let pv = &vri.vehicles[idx];
                    if !target_vids.is_empty() && !pv.vehicle_id.is_empty() {
                        let pv_vid = narayani_core::normalize_ascii_digits(pv.vehicle_id.trim());
                        if !pv_vid.is_empty()
                            && !target_vids.contains(&pv_vid)
                            && !pv_vid
                                .parse::<i32>()
                                .is_ok_and(|db_id| target_db_ids.contains(&db_id))
                        {
                            continue;
                        }
                    }
                    if seen_idx.insert(idx) {
                        queue.push(idx);
                    }
                }
            }
        }
        while let Some(idx) = queue.pop() {
            let pv = &vri.vehicles[idx];
            if !vri.allows_vehicle(pv, &tenant_ctx) {
                continue;
            }
            if pv.db_id > 0 && target_db_ids.insert(pv.db_id) {
                if let Some(&next_idx) = vri.by_db_id.get(&pv.db_id) {
                    if seen_idx.insert(next_idx) {
                        queue.push(next_idx);
                    }
                }
            }
            for v in &pv.extra_vehicle_ids {
                if push_vid(&mut target_vids, v) {
                    if let Some(idxs) = vri.by_vehicle_id.get(&v.to_ascii_lowercase()) {
                        for &next_idx in idxs {
                            if seen_idx.insert(next_idx) {
                                queue.push(next_idx);
                            }
                        }
                    }
                }
            }
            let prev_plates: Vec<String> = [pv.vehicle_number.as_str()]
                .into_iter()
                .chain(pv.extra_plates_norm.iter().map(String::as_str))
                .map(str::to_string)
                .collect();
            for p in &prev_plates {
                if push_plate(&mut target_plates, p) {
                    let ascii = narayani_core::normalize_ascii_digits(p.trim());
                    for k in [normalize_vehicle_number(&ascii), canonical_normalized_key(&ascii)]
                        .into_iter()
                        .flatten()
                    {
                        if let Some(idxs) = vri.by_plate_norm.get(&k) {
                            for &next_idx in idxs {
                                if seen_idx.insert(next_idx) {
                                    queue.push(next_idx);
                                }
                            }
                        }
                    }
                }
            }
        }
    } else {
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
                if !explicit_uid_only {
                    let uid = crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(res, None);
                    if !uid.is_empty() {
                        target_uids.insert(uid);
                    }
                }
                for v in row_vids {
                    push_vid(&mut target_vids, &v);
                }
                for p in row_plates {
                    push_plate(&mut target_plates, &p);
                }
            }
        }
    }

    if vri.built && !explicit_uid_only {
        for &db_id in &target_db_ids {
            if let Some(res) = cache.read(ResourceName::VehicleResource, db_id) {
                if is_non_null_tombstone(&res) && tenant_ctx.allows_resource(&res) {
                    let uid = crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(&res, None);
                    if !uid.is_empty() {
                        target_uids.insert(uid);
                    }
                }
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
    let bills_bucket_len = cache
        .cache
        .get(&ResourceName::BillResource)
        .map_or(0, |m| m.len());
    let bill_matches = |bill: &DatabaseResource| -> bool {
        let Some(inner) = bill.inner_content.as_ref() else {
            return false;
        };
        let bill_uid = inner
            .get("vehicleUid")
            .and_then(Value::as_str)
            .or_else(|| {
                inner
                    .get("vehicle")
                    .and_then(|v| v.get("vehicleUid"))
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if !target_uids.is_empty() {
            if let Some(b_uid) = bill_uid {
                if target_uids.contains(b_uid) {
                    return true;
                }
                if explicit_uid_only {
                    return false;
                }
            }
        }
        // Include ALL valid and invalid/cancelled/voided/deleted/amended/rolled-back bills
        let (b_vid_opt, b_vnum_opt) = narayani_core::extract_bill_vehicle(inner);
        let veh_obj = inner.get("vehicle");
        let b_vid_norm = b_vid_opt
            .as_deref()
            .map(|v| narayani_core::normalize_ascii_digits(v.trim()))
            .filter(|v| !v.is_empty());
        // Item 9: When BOTH target and bill carry non-empty VehicleIds and they differ,
        // do NOT collide solely on a reused historical plate.
        if !target_vids.is_empty() {
            if let Some(ref bv) = b_vid_norm {
                if !target_vids.contains(bv)
                    && !bv
                        .parse::<i32>()
                        .is_ok_and(|db_id| target_db_ids.contains(&db_id))
                {
                    return false;
                }
            }
        }
        let vid_matched = b_vid_norm.as_deref().is_some_and(|norm| {
            target_vids.contains(norm)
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

        vid_matched || num_matched
    };

    if cache.report_index.receipts.len() == bills_bucket_len
        && (!target_uids.is_empty()
            || !target_vids.is_empty()
            || !target_db_ids.is_empty()
            || !target_plates.is_empty())
    {
        let candidate_bill_ids = cache.report_index.receipt_ids_for_vehicle_and_uids(
            &target_uids,
            &target_vids,
            &target_db_ids,
            &target_plates,
        );
        for bid in candidate_bill_ids {
            let Some(bill) = cache.read(ResourceName::BillResource, bid) else {
                continue;
            };
            if !is_non_null_tombstone(&bill) || !tenant_ctx.allows_resource(&bill) {
                continue;
            }
            if bill_read_filter
                .as_ref()
                .is_some_and(|f| !f.allows_bill_resource(&bill))
            {
                continue;
            }
            if bill_matches(&bill) {
                deduped.entry(bid).or_insert(bill);
            }
        }
    } else {
        for bill in cache
            .read_all_scoped(ResourceName::BillResource, &tenant_ctx)
            .unwrap_or_default()
        {
            if !is_non_null_tombstone(bill) {
                continue;
            }
            if bill_read_filter
                .as_ref()
                .is_some_and(|f| !f.allows_bill_resource(bill))
            {
                continue;
            }
            if !bill_matches(bill) {
                continue;
            }
            if let Some(bid) = bill.id {
                deduped.entry(bid).or_insert_with(|| bill.clone());
            } else {
                fallback_unkeyed.push(bill.clone());
            }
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
            let bill_uid = inner
                .get("vehicleUid")
                .and_then(Value::as_str)
                .or_else(|| {
                    inner
                        .get("vehicle")
                        .and_then(|v| v.get("vehicleUid"))
                        .and_then(Value::as_str)
                })
                .map(str::to_string);
            if let Some(uid) = bill_uid {
                obj.insert("vehicleUid".to_string(), Value::String(uid));
            }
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
                "vehicleUids": vehicle_uids,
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
                "vehicleUids": vehicle_uids,
                "vehicleNumbers": vehicle_numbers,
                "vehicleIds": vehicle_ids,
            }
        })
    };
    drop(derived);
    drop(cache);
    let bytes = with_scratch_buf(|buf| {
        let _ = serde_json::to_writer(&mut *buf, &payload);
        Bytes::copy_from_slice(buf)
    });
    let (_, gz) = views_bytes_cache().insert_bytes_verified(
        (bbv_instance_id, "bills/by-vehicle", bbv_etag_hash),
        Bytes::copy_from_slice(&bbv_canon),
        bbv_etag.clone(),
        bytes.clone(),
        0,
    );
    bytes_response_with_cache_control_req(&req, &bbv_etag, "private, no-cache", bytes, gz.as_ref())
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ActiveBillingRulesPayloadDto {
    fiscal_year: String,
    total: usize,
    items: Vec<DatabaseResource>,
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

    const ACTIVE_RULES_RESOURCES: &[ResourceName] = &[
        ResourceName::BillingRuleResource,
        ResourceName::SettingResource,
    ];
    let q = query.into_inner();
    let (instance_id, derived, tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            non_empty_opt(q.sangh_branch.as_deref()),
        );
        (cache.instance_id(), cache.derived_snapshot(), tenant_ctx)
    };
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        ACTIVE_RULES_RESOURCES,
        b"billing-rules/active/v2",
        &[],
        &tenant_ctx,
        Some(&req),
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, max-age=60, must-revalidate",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "billing-rules/active", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, max-age=60, must-revalidate",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let payload = {
                let cache = s_data_c.cache.read().await;
                let settings = cache.cached_settings_for_tenant(&tenant_ctx);
                let current_start = cache.active_fiscal_year_for_tenant(&tenant_ctx).start_year;
                let fy_selector =
                    generate_fiscal_year_selector(&settings.fiscal_year.selector, current_start);
                let requested_fy = q
                    .fiscal_year
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
                    .map(canonical_fiscal_year_short);
                let active_fy_canon = requested_fy.clone().unwrap_or_else(|| {
                    canonical_fiscal_year_short(&fy_selector.current_fiscal_year)
                });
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
                            let r_type = s_field(inner, &["resourceType", "resource_type"])
                                .to_ascii_uppercase();
                            if r_type != *rt {
                                return false;
                            }
                        }
                        if fy_filter_active {
                            let rule_fy = s_field(
                                inner,
                                &["fiscalYear", "fiscal_year", "fiscalYearId", "fiscal_year_id"],
                            );
                            if !rule_fy.is_empty()
                                && canonical_fiscal_year_short(&rule_fy) != active_fy_canon
                            {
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

                ActiveBillingRulesPayloadDto {
                    fiscal_year: active_fy_canon,
                    total: items.len(),
                    items,
                }
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, max-age=60, must-revalidate",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

// =========================================================================
// 4.8 GET /api/v1/platform/overview (SuperAdmin only)
// =========================================================================

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformTenantSummaryDto {
    sangh_branch: String,
    branches_count: usize,
    vehicles_count: usize,
    bills_count: usize,
    collection_amount: f64,
    users_count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformTenantBranchesDto {
    total_tenants: usize,
    tenants: Vec<PlatformTenantSummaryDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformUsersDto {
    total_users: usize,
    by_role: BTreeMap<String, usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformSmsDto {
    enabled: bool,
    provider: String,
    configured: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformEsewaDto {
    enabled: bool,
    receipts_count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformTqmsDto {
    configured: bool,
    sangh_branch: Option<String>,
    last_vehicle_sync_at: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformIntegrationsDto {
    sms: PlatformSmsDto,
    esewa: PlatformEsewaDto,
    tqms: PlatformTqmsDto,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformActivityDto {
    total_action_logs: usize,
    recent_24h_action_logs: usize,
    last_action_at: Option<String>,
    total_audit_entries: usize,
    recent_24h_audit_entries: usize,
    last_audit_at: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlatformOverviewPayloadDto {
    tenant_branches: PlatformTenantBranchesDto,
    users: PlatformUsersDto,
    integrations: PlatformIntegrationsDto,
    activity: PlatformActivityDto,
}

const PLATFORM_OVERVIEW_RESOURCES: &[ResourceName] = &[
    ResourceName::BranchResource,
    ResourceName::VehicleResource,
    ResourceName::BillResource,
    ResourceName::SettingResource,
];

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

    ensure_cache_buckets_loaded(&s_data, PLATFORM_OVERVIEW_RESOURCES).await;
    ensure_reports_fresh_if_needed(&s_data).await;

    let users = ensure_user_directory_loaded_arc(&s_data).await;
    let action_logs_24h = crate::log::recent_action_logs_24h_count();
    let (action_logs_total, last_action_at) = crate::log::get_async_action_logger().store_summary();
    let audit_24h = crate::audit::recent_audit_entries_24h_count();
    let (audit_total, last_audit_at) = crate::audit::global_audit_logger().store_summary();

    let (instance_id, derived) = {
        let cache = s_data.cache.read().await;
        (cache.instance_id(), cache.derived_snapshot())
    };
    let user_ver = derived.version_epoch.user_version;
    let (etag_hash, etag_stack, canon) = views_etag_and_canon(
        &derived,
        PLATFORM_OVERVIEW_RESOURCES,
        b"platform/overview/v3",
        &[
            &user_ver.to_le_bytes(),
            &action_logs_total.to_le_bytes(),
            &audit_total.to_le_bytes(),
        ],
        &TenantContext::SuperAdmin,
        None,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "platform/overview", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = views_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let payload = {
                let cache = s_data_c.cache.read().await;
                let derived = cache.derived_snapshot();

                let mut users_by_role: BTreeMap<String, usize> = BTreeMap::new();
                let mut users_by_tenant: BTreeMap<String, usize> = BTreeMap::new();
                let mut total_users = 0usize;
                for u in users.iter() {
                    if !is_non_null_tombstone(u) {
                        continue;
                    }
                    total_users += 1;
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
                let tenant_summaries: Vec<PlatformTenantSummaryDto> = kb
                    .ordered_tenants
                    .iter()
                    .map(|slug| {
                        let display_name = kb
                            .tenant_display_by_slug
                            .get(slug)
                            .map(String::as_str)
                            .unwrap_or(slug.as_str());
                        let (bill_count, bill_amount) =
                            bills_by_tenant.get(slug).copied().unwrap_or((0, 0.0));
                        PlatformTenantSummaryDto {
                            sangh_branch: display_name.to_string(),
                            branches_count: branches_by_tenant.get(slug).copied().unwrap_or(0),
                            vehicles_count: vehicles_by_tenant.get(slug).copied().unwrap_or(0),
                            bills_count: bill_count,
                            collection_amount: round2(bill_amount),
                            users_count: users_by_tenant.get(slug).copied().unwrap_or(0),
                        }
                    })
                    .collect();

                let settings = (*derived.default_settings).clone();
                let sms_configured = !settings.notifications.sms.api_key.trim().is_empty()
                    || !settings.notifications.sms.api_secret.trim().is_empty();
                let esewa_configured = !std::env::var("LODBOD_SERVICE_TOKEN")
                    .unwrap_or_default()
                    .trim()
                    .is_empty()
                    || esewa_receipts_count > 0;

                PlatformOverviewPayloadDto {
                    tenant_branches: PlatformTenantBranchesDto {
                        total_tenants: kb.ordered_tenants.len(),
                        tenants: tenant_summaries,
                    },
                    users: PlatformUsersDto {
                        total_users,
                        by_role: users_by_role,
                    },
                    integrations: PlatformIntegrationsDto {
                        sms: PlatformSmsDto {
                            enabled: settings.notifications.sms.enabled,
                            provider: settings.notifications.sms.provider,
                            configured: sms_configured,
                        },
                        esewa: PlatformEsewaDto {
                            enabled: esewa_configured,
                            receipts_count: esewa_receipts_count,
                        },
                        tqms: PlatformTqmsDto {
                            configured: !std::env::var("TQMS_BASE_URL")
                                .unwrap_or_default()
                                .trim()
                                .is_empty(),
                            sangh_branch: settings.integrations.tqms.sangh_branch,
                            last_vehicle_sync_at: last_vehicle_sync,
                        },
                    },
                    activity: PlatformActivityDto {
                        total_action_logs: action_logs_total,
                        recent_24h_action_logs: action_logs_24h,
                        last_action_at,
                        total_audit_entries: audit_total,
                        recent_24h_audit_entries: audit_24h,
                        last_audit_at,
                    },
                }
            };

            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &payload);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

// =========================================================================
// 11. Users List View (with Last Login & Login History)
// =========================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct UsersListQuery {
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
    #[serde(alias = "q")]
    pub search: Option<String>,
    pub role: Option<String>,
    pub status: Option<String>,
    #[serde(alias = "branchId", alias = "branch_id")]
    pub branch: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    #[serde(alias = "sort_by")]
    pub sort_by: Option<String>,
    #[serde(alias = "sort_dir")]
    pub sort_dir: Option<String>,
    #[serde(alias = "history_limit")]
    pub history_limit: Option<usize>,
    #[serde(alias = "include_filter_options")]
    pub include_filter_options: Option<bool>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct UserLoginInfoDto<'a> {
    last_login: Option<&'a crate::user_login_index::UserLoginEvent>,
    last_login_at: Option<&'a str>,
    last_successful_login: Option<&'a crate::user_login_index::UserLoginEvent>,
    last_successful_login_at: Option<&'a str>,
    total_logins: usize,
    successful_logins: usize,
    failed_logins: usize,
    login_history: &'a [crate::user_login_index::UserLoginEvent],
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct UserListRowDto<'a> {
    id: i32,
    name: &'a str,
    email: &'a str,
    role: &'a str,
    status: &'a str,
    branch_id: &'a str,
    branch_name: &'a str,
    branch_code: &'a str,
    sangh_branch: &'a str,
    created_time: &'a str,
    login_info: UserLoginInfoDto<'a>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct UsersListFilterOptions {
    roles: Vec<String>,
    statuses: Vec<String>,
    branches: Vec<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct UsersListResponse<'a> {
    total: usize,
    page: usize,
    page_size: usize,
    total_pages: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter_options: Option<UsersListFilterOptions>,
    rows: Vec<UserListRowDto<'a>>,
}

#[derive(Debug, Clone)]
struct IndexedUserEntry {
    id: i32,
    name: String,
    name_lower: String,
    email: String,
    email_lower: String,
    role: String,
    role_lower: String,
    status: String,
    status_lower: String,
    branch_id: String,
    branch_id_lower: String,
    branch_name: String,
    branch_name_lower: String,
    branch_code: String,
    branch_code_lower: String,
    sangh_branch: String,
    sangh_branch_lower: String,
    created_time: String,
    tenant_probe: DatabaseResource,
}

struct UserCatalogSnapshot {
    instance_id: u64,
    user_version: u64,
    branch_version: u64,
    entries: Vec<IndexedUserEntry>,
}

static USER_CATALOG_CACHE: OnceLock<arc_swap::ArcSwapOption<UserCatalogSnapshot>> = OnceLock::new();

#[derive(Debug, Clone)]
struct BranchMeta {
    name: String,
    code: String,
}

fn build_branch_lookup_tables(
    cache: &crate::cache::Cache,
) -> (HashMap<(String, String), BranchMeta>, HashMap<String, BranchMeta>) {
    let mut scoped: HashMap<(String, String), BranchMeta> = HashMap::new();
    let mut fallback: HashMap<String, BranchMeta> = HashMap::new();
    let Ok(branches) = cache.read_all(ResourceName::BranchResource) else {
        return (scoped, fallback);
    };
    for b in branches {
        if !is_non_null_tombstone(b) {
            continue;
        }
        let inner = b.inner_content.as_ref().unwrap_or(&Value::Null);
        let id_str = extract_string_or_int(inner.get("id"))
            .unwrap_or_else(|| b.id.map(|i| i.to_string()).unwrap_or_default());
        let code = s_field(inner, &["code", "BranchCode", "branchCode"]);
        let name = s_field(inner, &["name", "branchName"]);
        let meta = BranchMeta {
            name: name.clone(),
            code: code.clone(),
        };
        let scope = extract_sangh_branch_from_resource(b)
            .map(|s| normalize_tenant_slug(&s))
            .unwrap_or_default();

        for raw_key in [id_str.as_str(), code.as_str()] {
            let trimmed = raw_key.trim();
            if trimmed.is_empty() {
                continue;
            }
            let key_lower = trimmed.to_ascii_lowercase();
            if !scope.is_empty() {
                scoped
                    .entry((scope.clone(), key_lower.clone()))
                    .or_insert_with(|| meta.clone());
            }
            fallback.entry(key_lower).or_insert_with(|| meta.clone());
        }
    }
    (scoped, fallback)
}

fn is_super_admin_user_payload(inner: &Value) -> bool {
    crate::actions::user_payload_targets_super_admin(inner)
        || inner
            .get("roleName")
            .or_else(|| inner.get("role_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(crate::permissions::is_super_admin_role)
        || inner
            .get("isSuperAdmin")
            .or_else(|| inner.get("is_super_admin"))
            .or_else(|| inner.get("superAdmin"))
            .and_then(Value::as_bool)
            == Some(true)
}

fn get_or_build_user_catalog(
    cache: &crate::cache::Cache,
    users: &[DatabaseResource],
) -> Arc<UserCatalogSnapshot> {
    let instance_id = cache.instance_id();
    let user_version = cache.user_version();
    let branch_version = cache.resource_version(ResourceName::BranchResource);

    let store = USER_CATALOG_CACHE.get_or_init(|| arc_swap::ArcSwapOption::from(None));
    if let Some(existing) = store.load_full() {
        if existing.instance_id == instance_id
            && existing.user_version == user_version
            && existing.branch_version == branch_version
        {
            return existing;
        }
    }

    let (scoped_branches, fallback_branches) = build_branch_lookup_tables(cache);
    let mut entries = Vec::with_capacity(users.len());

    for u in users {
        if !is_non_null_tombstone(u) {
            continue;
        }
        let inner = u.inner_content.as_ref().unwrap_or(&Value::Null);
        if is_super_admin_user_payload(inner) {
            continue;
        }
        let id = u
            .id
            .or_else(|| {
                extract_string_or_int(inner.get("id"))
                    .and_then(|s| s.parse::<i32>().ok())
            })
            .unwrap_or(0);
        let name = s_field(inner, &["name", "fullName", "full_name", "username"]);
        let email = s_field(inner, &["email"]);
        let role = s_field(inner, &["role", "userRole", "user_role"]);
        let status = s_field(inner, &["status", "Status"]);
        let branch_id = s_field(inner, &["branchId", "branch_id", "BranchId", "branch"]);
        let sangh_branch = extract_sangh_branch_from_resource(u).unwrap_or_default();
        let sangh_slug = normalize_tenant_slug(&sangh_branch);

        let branch_meta = if !branch_id.is_empty() {
            let bid_lower = branch_id.to_ascii_lowercase();
            scoped_branches
                .get(&(sangh_slug, bid_lower.clone()))
                .or_else(|| fallback_branches.get(&bid_lower))
        } else {
            None
        };
        let branch_name = branch_meta
            .map(|m| m.name.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| s_field(inner, &["branchName", "branch_name"]));
        let branch_code = branch_meta
            .map(|m| m.code.clone())
            .unwrap_or_default();

        let created_time = u
            .external_content
            .as_ref()
            .and_then(|ext| {
                ext.get("createdTime")
                    .or_else(|| ext.get("created_time"))
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .unwrap_or("")
            .to_string();

        let tenant_probe = DatabaseResource {
            id: u.id,
            resource_name: None,
            inner_content: None,
            external_content: None,
            sangh_branch: (!sangh_branch.is_empty()).then(|| sangh_branch.clone()),
        };

        entries.push(IndexedUserEntry {
            id,
            name_lower: name.to_ascii_lowercase(),
            name,
            email_lower: email.to_ascii_lowercase(),
            email,
            role_lower: role.to_ascii_lowercase(),
            role,
            status_lower: status.to_ascii_lowercase(),
            status,
            branch_id_lower: branch_id.to_ascii_lowercase(),
            branch_id,
            branch_name_lower: branch_name.to_ascii_lowercase(),
            branch_name,
            branch_code_lower: branch_code.to_ascii_lowercase(),
            branch_code,
            sangh_branch_lower: sangh_branch.to_ascii_lowercase(),
            sangh_branch,
            created_time,
            tenant_probe,
        });
    }

    let snap = Arc::new(UserCatalogSnapshot {
        instance_id,
        user_version,
        branch_version,
        entries,
    });
    store.store(Some(Arc::clone(&snap)));
    snap
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UserSortKey {
    Id,
    Name,
    Email,
    Role,
    Status,
    Branch,
    SanghBranch,
    CreatedTime,
    LastLogin,
    LoginCount,
}

impl UserSortKey {
    fn parse(raw: Option<&str>) -> Self {
        match raw.unwrap_or("name").trim() {
            s if s.eq_ignore_ascii_case("id") => Self::Id,
            s if s.eq_ignore_ascii_case("email") => Self::Email,
            s if s.eq_ignore_ascii_case("role") => Self::Role,
            s if s.eq_ignore_ascii_case("status") => Self::Status,
            s if s.eq_ignore_ascii_case("branch")
                || s.eq_ignore_ascii_case("branchName")
                || s.eq_ignore_ascii_case("branch_name")
                || s.eq_ignore_ascii_case("branchId") =>
            {
                Self::Branch
            }
            s if s.eq_ignore_ascii_case("sanghBranch") || s.eq_ignore_ascii_case("sangh_branch") => {
                Self::SanghBranch
            }
            s if s.eq_ignore_ascii_case("createdTime") || s.eq_ignore_ascii_case("created_time") => {
                Self::CreatedTime
            }
            s if s.eq_ignore_ascii_case("lastLogin")
                || s.eq_ignore_ascii_case("lastLoginAt")
                || s.eq_ignore_ascii_case("last_login") =>
            {
                Self::LastLogin
            }
            s if s.eq_ignore_ascii_case("loginCount")
                || s.eq_ignore_ascii_case("totalLogins")
                || s.eq_ignore_ascii_case("login_count") =>
            {
                Self::LoginCount
            }
            _ => Self::Name,
        }
    }
}

#[inline]
fn users_list_fnv_u64(mut h: u64, bytes: &[u8]) -> u64 {
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

#[inline]
fn users_list_etag_and_canon(
    epoch: (u64, u64, u64, u64),
    flags: u8,
    branch_scope: &str,
    query_str: &str,
) -> (u64, [u8; 20], SmallVec<[u8; 256]>) {
    let mut canon = SmallVec::<[u8; 256]>::new();
    canon.extend_from_slice(b"users/list/v4|");
    canon.extend_from_slice(&epoch.0.to_le_bytes());
    canon.extend_from_slice(&epoch.1.to_le_bytes());
    canon.extend_from_slice(&epoch.2.to_le_bytes());
    canon.extend_from_slice(&epoch.3.to_le_bytes());
    canon.push(flags);
    canon.push(b'|');
    canon.extend_from_slice(branch_scope.as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(query_str.as_bytes());

    let mut etag_h = 0xcbf2_9ce4_8422_2325u64;
    etag_h = users_list_fnv_u64(etag_h, &canon);
    let mut stack = [0u8; 20];
    let _ = format_etag_stack(etag_h, &mut stack);
    (etag_h, stack, canon)
}

pub async fn users_list_handler(
    req: HttpRequest,
    query: web::Query<UsersListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    const USERS_LIST_CC: &str = "private, max-age=30, must-revalidate";
    if let Some(denied) = enforce_read_resource(&req, &s_data, ResourceName::UserResource).await {
        return denied;
    }

    let q = query.into_inner();
    let sangh_req = non_empty_opt(q.sangh_branch.as_deref());

    let fast_ready = {
        let cache = s_data.cache.read().await;
        let users_ready = cache.user_version() > 0;
        let branches_ready = cache.is_fully_loaded(ResourceName::BranchResource)
            || !cache
                .read_all(ResourceName::BranchResource)
                .map(|v| v.is_empty())
                .unwrap_or(true);
        if users_ready && branches_ready {
            let tenant_ctx =
                crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, sangh_req);
            let users_arc = cache.derived().user_directory.all_users_arc();
            let catalog = get_or_build_user_catalog(&cache, &users_arc);
            Some((tenant_ctx, catalog))
        } else {
            None
        }
    };

    let (tenant_ctx, catalog) = match fast_ready {
        Some(pair) => pair,
        None => {
            let users_arc = ensure_user_directory_loaded_arc(&s_data).await;
            ensure_cache_buckets_loaded(&s_data, &[ResourceName::BranchResource]).await;
            let cache = s_data.cache.read().await;
            let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
                &req,
                &cache,
                sangh_req,
            );
            let catalog = get_or_build_user_catalog(&cache, &users_arc);
            (tenant_ctx, catalog)
        }
    };

    let login_snap = crate::user_login_index::global_user_login_index().snapshot();
    let epoch = (
        catalog.instance_id,
        catalog.user_version,
        catalog.branch_version,
        login_snap.version,
    );
    let unrestricted = tenant_ctx.is_unrestricted_all_branches();
    let flags = unrestricted as u8;
    let branch_scope = tenant_ctx.rls_sangh_branch_setting();
    let query_str = req.query_string();

    let (etag_hash, etag_stack, canon) =
        users_list_etag_and_canon(epoch, flags, branch_scope, query_str);
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            USERS_LIST_CC,
            Bytes::new(),
            None,
        );
    }

    let cache_key = (epoch.0, "users/list", etag_hash);
    if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            USERS_LIST_CC,
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let branch_scope_owned = branch_scope.to_string();
    let (entry, gz) = views_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = views_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let page = q.page.unwrap_or(1).max(1);
            let page_size = q.page_size.unwrap_or(20).clamp(1, 100);
            let history_limit = q
                .history_limit
                .unwrap_or(10)
                .min(crate::user_login_index::MAX_LOGIN_HISTORY_PER_USER);
            let include_filter_options = q.include_filter_options.unwrap_or(false);

            let role_filter = q
                .role
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
                .map(str::to_ascii_lowercase);
            let status_filter = q
                .status
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
                .map(str::to_ascii_lowercase);
            let branch_filter = q
                .branch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
                .map(str::to_ascii_lowercase);
            let search_lower = q
                .search
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_ascii_lowercase);

            let mut opt_roles: BTreeSet<String> = BTreeSet::new();
            let mut opt_statuses: BTreeSet<String> = BTreeSet::new();
            let mut opt_branches: BTreeSet<String> = BTreeSet::new();

            let entries = &catalog.entries;
            let mut matching_indices: Vec<usize> = Vec::with_capacity(entries.len());
            for (idx, u) in entries.iter().enumerate() {
                if !unrestricted {
                    let exact_branch_hit = !branch_scope_owned.is_empty()
                        && !u.sangh_branch.is_empty()
                        && u.sangh_branch.eq_ignore_ascii_case(&branch_scope_owned);
                    if !exact_branch_hit && !tenant_ctx.allows_resource(&u.tenant_probe) {
                        continue;
                    }
                }
                if include_filter_options {
                    if !u.role.is_empty() {
                        opt_roles.insert(u.role.clone());
                    }
                    if !u.status.is_empty() {
                        opt_statuses.insert(u.status.clone());
                    }
                    if !u.branch_name.is_empty() {
                        opt_branches.insert(u.branch_name.clone());
                    } else if !u.branch_id.is_empty() {
                        opt_branches.insert(u.branch_id.clone());
                    }
                }
                if let Some(ref rf) = role_filter {
                    if u.role_lower != *rf {
                        continue;
                    }
                }
                if let Some(ref sf) = status_filter {
                    if u.status_lower != *sf {
                        continue;
                    }
                }
                if let Some(ref bf) = branch_filter {
                    if u.branch_id_lower != *bf
                        && u.branch_name_lower != *bf
                        && u.branch_code_lower != *bf
                    {
                        continue;
                    }
                }
                if let Some(ref needle) = search_lower {
                    let hit = u.name_lower.contains(needle)
                        || u.email_lower.contains(needle)
                        || u.role_lower.contains(needle)
                        || u.branch_name_lower.contains(needle)
                        || u.branch_code_lower.contains(needle)
                        || u.branch_id_lower.contains(needle)
                        || u.sangh_branch_lower.contains(needle);
                    if !hit {
                        continue;
                    }
                }
                matching_indices.push(idx);
            }

            let sort_key = UserSortKey::parse(q.sort_by.as_deref());
            let sort_desc = q
                .sort_dir
                .as_deref()
                .is_some_and(|d| d.trim().eq_ignore_ascii_case("desc"));

            let total = matching_indices.len();
            let total_pages = if total == 0 {
                0
            } else {
                total.div_ceil(page_size)
            };
            let start = (page - 1).saturating_mul(page_size);
            let end = start.saturating_add(page_size).min(total);

            let page_indices: Vec<usize> = if start >= total || total == 0 {
                Vec::new()
            } else {
                match sort_key {
                    UserSortKey::LastLogin | UserSortKey::LoginCount => {
                        let is_last_login = sort_key == UserSortKey::LastLogin;
                        let mut keyed: Vec<(usize, i64)> = Vec::with_capacity(total);
                        for idx in matching_indices {
                            let u = &entries[idx];
                            let summary =
                                login_snap.lookup((u.id > 0).then_some(u.id), &u.email_lower);
                            let metric = if is_last_login {
                                summary.map(|s| s.last_login_epoch_ms).unwrap_or(i64::MIN)
                            } else {
                                summary.map(|s| s.total_logins as i64).unwrap_or(0)
                            };
                            keyed.push((idx, metric));
                        }
                        let cmp_keyed =
                            |&(ai, am): &(usize, i64), &(bi, bm): &(usize, i64)| {
                                let ord =
                                    am.cmp(&bm).then_with(|| entries[ai].id.cmp(&entries[bi].id));
                                if sort_desc { ord.reverse() } else { ord }
                            };
                        if end < total / 2 {
                            keyed.select_nth_unstable_by(end - 1, cmp_keyed);
                            keyed[..end].sort_unstable_by(cmp_keyed);
                        } else {
                            keyed.sort_unstable_by(cmp_keyed);
                        }
                        keyed[start..end].iter().map(|&(idx, _)| idx).collect()
                    }
                    _ => {
                        let cmp_idx = |&ai: &usize, &bi: &usize| {
                            let a = &entries[ai];
                            let b = &entries[bi];
                            let ord = match sort_key {
                                UserSortKey::Id => a.id.cmp(&b.id),
                                UserSortKey::Name => {
                                    a.name_lower.cmp(&b.name_lower).then_with(|| a.id.cmp(&b.id))
                                }
                                UserSortKey::Email => a
                                    .email_lower
                                    .cmp(&b.email_lower)
                                    .then_with(|| a.id.cmp(&b.id)),
                                UserSortKey::Role => {
                                    a.role_lower.cmp(&b.role_lower).then_with(|| a.id.cmp(&b.id))
                                }
                                UserSortKey::Status => a
                                    .status_lower
                                    .cmp(&b.status_lower)
                                    .then_with(|| a.id.cmp(&b.id)),
                                UserSortKey::Branch => a
                                    .branch_name_lower
                                    .cmp(&b.branch_name_lower)
                                    .then_with(|| a.branch_id_lower.cmp(&b.branch_id_lower))
                                    .then_with(|| a.id.cmp(&b.id)),
                                UserSortKey::SanghBranch => a
                                    .sangh_branch_lower
                                    .cmp(&b.sangh_branch_lower)
                                    .then_with(|| a.id.cmp(&b.id)),
                                UserSortKey::CreatedTime => a
                                    .created_time
                                    .cmp(&b.created_time)
                                    .then_with(|| a.id.cmp(&b.id)),
                                UserSortKey::LastLogin | UserSortKey::LoginCount => {
                                    std::cmp::Ordering::Equal
                                }
                            };
                            if sort_desc { ord.reverse() } else { ord }
                        };
                        if end < total / 2 {
                            matching_indices.select_nth_unstable_by(end - 1, cmp_idx);
                            matching_indices[..end].sort_unstable_by(cmp_idx);
                        } else {
                            matching_indices.sort_unstable_by(cmp_idx);
                        }
                        matching_indices[start..end].to_vec()
                    }
                }
            };

            let mut rows = Vec::with_capacity(page_indices.len());
            for idx in page_indices {
                let u = &entries[idx];
                let login_summary = login_snap.lookup((u.id > 0).then_some(u.id), &u.email_lower);
                let login_info = match login_summary {
                    Some(s) => {
                        let slice_len = s.history.len().min(history_limit);
                        UserLoginInfoDto {
                            last_login: s.last_login.as_ref(),
                            last_login_at: s.last_login.as_ref().map(|e| e.timestamp.as_str()),
                            last_successful_login: s.last_successful_login.as_ref(),
                            last_successful_login_at: s
                                .last_successful_login
                                .as_ref()
                                .map(|e| e.timestamp.as_str()),
                            total_logins: s.total_logins,
                            successful_logins: s.successful_logins,
                            failed_logins: s.failed_logins,
                            login_history: &s.history[..slice_len],
                        }
                    }
                    None => UserLoginInfoDto {
                        last_login: None,
                        last_login_at: None,
                        last_successful_login: None,
                        last_successful_login_at: None,
                        total_logins: 0,
                        successful_logins: 0,
                        failed_logins: 0,
                        login_history: &[],
                    },
                };
                rows.push(UserListRowDto {
                    id: u.id,
                    name: &u.name,
                    email: &u.email,
                    role: &u.role,
                    status: &u.status,
                    branch_id: &u.branch_id,
                    branch_name: &u.branch_name,
                    branch_code: &u.branch_code,
                    sangh_branch: &u.sangh_branch,
                    created_time: &u.created_time,
                    login_info,
                });
            }

            let filter_options = include_filter_options.then(|| UsersListFilterOptions {
                roles: opt_roles.into_iter().collect(),
                statuses: opt_statuses.into_iter().collect(),
                branches: opt_branches.into_iter().collect(),
            });

            let body = UsersListResponse {
                total,
                page,
                page_size,
                total_pages,
                filter_options,
                rows,
            };

            let body_bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &body);
                Bytes::copy_from_slice(buf)
            });
            views_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                body_bytes,
                0,
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        USERS_LIST_CC,
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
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
        assert_eq!(ov["kpis"]["blacklistedMembers"], 2);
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
        assert_eq!(counts["counts"]["allBlacklisted"], 2);

        let req_mem_blk = actix_test::TestRequest::get()
            .uri("/api/v1/members/list?tab=blacklisted&fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let mem_blk: Value = actix_test::read_body_json(actix_test::call_service(&app, req_mem_blk).await).await;
        assert_eq!(mem_blk["total"], 1);
        assert!(!mem_blk["rows"][0]["memberNumber"].as_str().unwrap_or("").is_empty());
        assert_eq!(mem_blk["rows"][0]["isBlacklisted"], true);

        let req_non_mem = actix_test::TestRequest::get()
            .uri("/api/v1/members/list?tab=nonMemberBlacklisted&fiscalYear=2083/84")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let non_mem: Value = actix_test::read_body_json(actix_test::call_service(&app, req_non_mem).await).await;
        assert_eq!(non_mem["total"], 1);
        assert_eq!(non_mem["rows"][0]["vehicleNumber"], "BA-02-KHA-1111");
        assert_eq!(non_mem["rows"][0]["isBlacklisted"], true);

        for all_blk_tab in ["all_blacklisted", "allBlacklisted"] {
            let req_all_blk = actix_test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/members/list?tab={all_blk_tab}&fiscalYear=2083/84"
                ))
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request();
            let all_blk: Value =
                actix_test::read_body_json(actix_test::call_service(&app, req_all_blk).await).await;
            assert_eq!(all_blk["total"], 2);
            let rows = all_blk["rows"].as_array().unwrap();
            assert!(rows.iter().all(|r| r["isBlacklisted"] == true && r["status"] == "BLACKLISTED"));
            assert!(rows.iter().any(|r| {
                r["vehicleNumber"] == "BA-02-KHA-1111"
                    && r["memberNumber"].as_str() == Some("")
            }));
            assert!(rows.iter().any(|r| {
                r["vehicleNumber"] != "BA-02-KHA-1111"
                    && !r["memberNumber"].as_str().unwrap_or("").is_empty()
            }));
        }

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

        let req_compact = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/list?page=1&pageSize=10&status=ACTIVE&fields=compact")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let vlist_compact: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_compact).await).await;
        assert_eq!(vlist_compact["total"], vlist["total"]);
        assert_eq!(vlist_compact["rows"], vlist["rows"]);
        assert!(vlist_compact["rows"][0]["vehicleNumber"].is_string());

        let req_sparse = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/list?page=1&pageSize=10&status=ACTIVE&fields=id,vehicleNumber")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let vlist_sparse: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_sparse).await).await;
        assert_eq!(vlist_sparse["total"], 2);
        let sparse_obj = vlist_sparse["rows"][0].as_object().unwrap();
        assert_eq!(sparse_obj.len(), 2);
        assert!(sparse_obj.contains_key("id"));
        assert!(sparse_obj.contains_key("vehicleNumber"));

        let req = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/owners?page=1&pageSize=10&search=Samir")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let owners: Value = actix_test::read_body_json(actix_test::call_service(&app, req).await).await;
        assert_eq!(owners["totalOwners"], 1);
        assert_eq!(owners["rows"][0]["vehicleCount"], 2);

        let req_ins = actix_test::TestRequest::get()
            .uri("/api/v1/vehicles/compliance/arrears?view=insurance&complianceStatus=expired&overdueAge=180+&hydrateCompliance=false")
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
                (1, 101, "34482", "RA-9-GA-9990", "Province-5-01-01-GA-9990"),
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
                    "Province-5-01-01-GA-9990",
                    "Bagmati-01-HN-9866",
                    "Lumbini-01-KHA-2222",
                ],
            ),
            (
                "active",
                vec!["Province-5-01-01-GA-9990", "Bagmati-01-HN-9866"],
            ),
            ("new", vec!["Province-5-01-01-GA-9990", "Bagmati-01-HN-9866"]),
            ("displaced", vec!["Koshi-01-PA-3333"]),
            ("blacklisted", vec!["Bagmati-01-HN-9866"]),
            ("nonMemberBlacklisted", vec!["Province-3-02-KHA-1111"]),
            (
                "all_blacklisted",
                vec!["Bagmati-01-HN-9866", "Province-3-02-KHA-1111"],
            ),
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
            .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&search=Province-5-01-01-GA-9990")
            .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
            .to_request();
        let search_body: Value =
            actix_test::read_body_json(actix_test::call_service(&app, req_search).await).await;
        assert_eq!(search_body["total"], 1);
        assert_eq!(
            search_body["rows"][0]["vehicleNumber"],
            "Province-5-01-01-GA-9990"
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
        assert!(vlist_nums.contains(&"Province-5-01-01-GA-9990".to_string()));
        assert!(!vlist_nums.contains(&"RA-9-GA-9990".to_string()));

        for q_str in ["Province-5-01-01-GA-9990", "RA-9-GA-9990"] {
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
            assert_eq!(vsearch["rows"][0]["vehicleNumber"], "Province-5-01-01-GA-9990");
        }

        let owners: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/owners?search=Province-5-01-01-GA-9990")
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
        assert!(owner_plates.contains(&"Province-5-01-01-GA-9990".to_string()));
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
        assert_eq!(arrears["rows"][0]["vehicleNumber"], "Province-5-01-01-GA-9990");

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
        assert!(!blist_nums.contains(&"Province-5-01-01-GA-9990".to_string()));

        let blist_search: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/bills/list?fiscalYear=2083/84&search=Province-5-01-01-GA-9990")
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
        assert!(!ov_plates.contains(&"Province-5-01-01-GA-9990".to_string()));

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
        assert!(!read_nums.contains(&"Province-5-01-01-GA-9990".to_string()));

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
                        "VehicleNumber": "BA-99-KA-9991",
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
                    .uri("/api/v1/vehicles/compliance/arrears?view=insurance&search=BA-99-KA-9991&sortBy=vehicleNumber&sortOrder=asc&hydrateCompliance=false")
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
                .uri("/api/v1/vehicles/compliance/arrears?view=neverBilled&search=NA-5-KHA-7777")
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
    async fn test_vehicles_compliance_arrears_uses_persisted_vehicle_documents_when_ttl_cache_empty() {
        let (s_data, _super_tok, lb_admin_tok, _ots_op_tok) = setup_full_test_server().await;
        let persisted_docs = json!([
            {
                "DocumentType": "Insurance",
                "StartBs": "2082-01-01",
                "ExpiryBs": "2084-01-01",
                "Company": "Prabhu Insurance",
                "DocumentUrl": "https://tqms.example/persisted-ins.pdf"
            }
        ]);
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                7799,
                DatabaseResource {
                    id: Some(7799),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": "7799",
                        "VehicleNumber": "NA-7-KHA-7799",
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Persisted Doc Owner", "Type": "Main Owner", "Phone": "9800000099" }],
                        "Compliance": {
                            "insurance": {
                                "StartBs": "2082-01-01",
                                "ExpiryBs": "2084-01-01",
                                "Company": "Prabhu Insurance"
                            }
                        }
                    })),
                    external_content: Some(json!({
                        "vehicleDocuments": persisted_docs,
                        "vehicleDocumentsSyncedAt": "2026-12-14T15:00:00Z"
                    })),
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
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
                        .route(
                            "/compliance/arrears",
                            web::get().to(vehicles_compliance_arrears_handler),
                        ),
                ),
        )
        .await;

        let resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=insurance&hydrateCompliance=false&search=NA-7-KHA-7799")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = actix_test::read_body_json(resp).await;
        assert_eq!(body["total"], 1);
        assert_eq!(body["rows"][0]["complianceHydrated"], true);
        assert_eq!(body["rows"][0]["vehicleDocuments"], persisted_docs);
        assert_eq!(
            body["rows"][0]["compliance"]["insurance"]["Company"],
            "Prabhu Insurance"
        );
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
        assert_eq!(row_by_vid("801")["registrationDate"], "2026-11-01");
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
                    "Registration": { "Status": "ACTIVE" },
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
                    "Registration": { "Status": "ACTIVE" },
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
                    "Registration": { "Status": "ACTIVE" },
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
                        "Registration": { "Status": "ACTIVE" },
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

    #[actix_web::test]
    async fn users_list_returns_login_history_omits_passwords_enforces_scoping_and_updates_on_login() {
        let mut db_state = MockDbState::default();

        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(9101),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "9101",
                    "code": "UL-MAIN",
                    "name": "Users List Main Branch",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(9102),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "9102",
                    "code": "UL-OTS",
                    "name": "Users List OTS Branch",
                    "status": "ACTIVE",
                    "sanghBranch": "One Truck Sthaniya",
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some("One Truck Sthaniya".into()),
            },
        );

        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(910_001),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "910001",
                    "name": "UL SuperAdmin",
                    "email": "ul-super@narayani.test",
                    "role": "SuperAdmin",
                    "status": "ACTIVE",
                    "password": "secret-pw-super-910001",
                    "passwordHash": "hash-910001",
                    "allBranches": true
                })),
                external_content: Some(json!({ "createdTime": "2026-10-01T00:00:00Z" })),
                sangh_branch: None,
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(910_005),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "910005",
                    "name": "UL Variant SuperAdmin",
                    "email": "ul-super-variant@narayani.test",
                    "role": "Operator",
                    "roleName": "super_admin",
                    "isSuperAdmin": true,
                    "status": "SUPER_ONLY_STATUS",
                    "branchName": "SUPER-ONLY-BRANCH",
                    "password": "secret-pw-super-910005",
                    "allBranches": true
                })),
                external_content: Some(json!({ "createdTime": "2026-10-01T01:00:00Z" })),
                sangh_branch: None,
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(910_002),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "910002",
                    "name": "UL Alice Admin",
                    "email": "ul-alice@narayani.test",
                    "role": "Admin",
                    "status": "ACTIVE",
                    "branchId": "9101",
                    "password": "secret-pw-alice-910002",
                    "passwordHash": "hash-910002",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: Some(json!({ "createdTime": "2026-10-02T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(910_003),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "910003",
                    "name": "UL Bob Operator",
                    "email": "ul-bob@narayani.test",
                    "role": "Operator",
                    "status": "INACTIVE",
                    "branchId": "9101",
                    "password": "secret-pw-bob-910003",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: Some(json!({ "createdTime": "2026-10-03T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(910_004),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "910004",
                    "name": "UL Charlie OTS",
                    "email": "ul-charlie@narayani.test",
                    "role": "Admin",
                    "status": "ACTIVE",
                    "branchId": "9102",
                    "password": "secret-pw-charlie-910004",
                    "sanghBranch": "One Truck Sthaniya"
                })),
                external_content: Some(json!({ "createdTime": "2026-10-04T00:00:00Z" })),
                sangh_branch: Some("One Truck Sthaniya".into()),
            },
        );

        db_state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(9111),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schemaVersion": "1.0",
                    "tenantId": "Loadboard sthaniya",
                    "role": "Admin",
                    "roleType": "SYSTEM",
                    "description": "Test Admin policy",
                    "allow": { "UserResource": ["READ"] },
                    "deny": {},
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(9112),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schemaVersion": "1.0",
                    "tenantId": "Loadboard sthaniya",
                    "role": "User",
                    "roleType": "SYSTEM",
                    "description": "Test User policy",
                    "allow": {},
                    "deny": { "UserResource": ["*"] },
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(db_state).await;
        crate::permissions::hydrate_role_policies(&s_data).await;
        let sa_tok = create_jwt_with_context(
            "ul-super@narayani.test",
            &Roles::SuperAdmin,
            Some(910_001),
            None,
            Some("all".into()),
        )
        .unwrap();
        let lb_admin_tok = create_jwt_with_context(
            "ul-alice@narayani.test",
            &Roles::Admin,
            Some(910_002),
            None,
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();
        let denied_user_tok = create_jwt_with_context(
            "ul-denied@narayani.test",
            &Roles::User,
            Some(910_099),
            None,
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/auth")
                        .route("/login", web::post().to(crate::login::login)),
                )
                .service(
                    web::scope("/api/v1/users")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(users_list_handler)),
                )
                .service(
                    web::scope("/api/v1/read")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/{resource_name}/{id}", web::get().to(actions::read)),
                ),
        )
        .await;

        // 1. Seed a real paired login + failed login via POST /api/v1/auth/login for Bob.
        let bad_login = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({
                    "email": "ul-bob@narayani.test",
                    "password": "wrong-password"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(bad_login.status(), StatusCode::UNAUTHORIZED);

        let good_login = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({
                    "email": "ul-bob@narayani.test",
                    "password": "secret-pw-bob-910003"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(good_login.status(), StatusCode::OK);

        // 2. RBAC check: Roles::User without UserResource:READ is rejected 403.
        let denied_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list")
                .insert_header(("Authorization", format!("Bearer {denied_user_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(denied_resp.status(), StatusCode::FORBIDDEN);

        // 3. Tenant Admin in Loadboard sthaniya sees ONLY Alice + Bob (matches read/UserResource/all parity).
        let read_all_admin = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/read/UserResource/all")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(read_all_admin.status(), StatusCode::OK);
        let raw_admin_rows: Vec<Value> = actix_test::read_body_json(read_all_admin).await;

        let list_admin_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?page=1&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {lb_admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(list_admin_resp.status(), StatusCode::OK);
        let list_admin_bytes = to_bytes(list_admin_resp.into_body()).await.unwrap();
        let list_admin_str = String::from_utf8_lossy(&list_admin_bytes);
        assert!(!list_admin_str.contains("secret-pw-"));
        assert!(!list_admin_str.contains("passwordHash"));
        let list_admin_json: Value = serde_json::from_slice(&list_admin_bytes).unwrap();

        assert_eq!(list_admin_json["total"], json!(raw_admin_rows.len()));
        assert_eq!(list_admin_json["total"], json!(2));
        let admin_rows = list_admin_json["rows"].as_array().unwrap();
        let bob = admin_rows
            .iter()
            .find(|r| r["id"] == 910_003)
            .expect("Bob visible to Loadboard Admin");
        assert_eq!(bob["branchName"], "Users List Main Branch");
        assert_eq!(bob["branchCode"], "UL-MAIN");
        assert_eq!(bob["loginInfo"]["totalLogins"], json!(2));
        assert_eq!(bob["loginInfo"]["successfulLogins"], json!(1));
        assert_eq!(bob["loginInfo"]["failedLogins"], json!(1));
        let bob_hist = bob["loginInfo"]["loginHistory"].as_array().unwrap();
        assert_eq!(bob_hist.len(), 2);
        // Paired audit + action_log entries coalesced cleanly.
        assert_eq!(bob_hist[0]["success"], json!(true));
        assert_eq!(bob_hist[0]["source"], json!("audit+action_log"));
        assert_eq!(bob_hist[1]["success"], json!(false));
        assert!(bob["loginInfo"]["lastLoginAt"].is_string());
        assert!(bob["loginInfo"]["lastSuccessfulLoginAt"].is_string());

        // 4. SuperAdmin sees all 3 non-SuperAdmin users across tenants (no SuperAdmin rows/filters/login history) and can scope via sanghBranch.
        let sa_login = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({
                    "email": "ul-super@narayani.test",
                    "password": "secret-pw-super-910001"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(sa_login.status(), StatusCode::OK);

        let sa_all_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?includeFilterOptions=true")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(sa_all_resp.status(), StatusCode::OK);
        let sa_all_bytes = to_bytes(sa_all_resp.into_body()).await.unwrap();
        let sa_all_str = String::from_utf8_lossy(&sa_all_bytes);
        assert!(!sa_all_str.contains("ul-super@narayani.test"));
        assert!(!sa_all_str.contains("ul-super-variant@narayani.test"));
        assert!(!sa_all_str.contains("UL SuperAdmin"));
        assert!(!sa_all_str.contains("SuperAdmin"));
        assert!(!sa_all_str.contains("SUPER_ONLY_STATUS"));
        assert!(!sa_all_str.contains("SUPER-ONLY-BRANCH"));
        let sa_all_json: Value = serde_json::from_slice(&sa_all_bytes).unwrap();
        assert_eq!(sa_all_json["total"], json!(3));
        assert!(sa_all_json["filterOptions"]["roles"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .all(|r| !crate::permissions::is_super_admin_role(r)));

        let sa_role_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?role=SuperAdmin")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(sa_role_resp.status(), StatusCode::OK);
        let sa_role_json: Value = actix_test::read_body_json(sa_role_resp).await;
        assert_eq!(sa_role_json["total"], json!(0));
        assert_eq!(sa_role_json["totalPages"], json!(0));
        assert_eq!(sa_role_json["rows"], json!([]));

        let sa_search_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?search=ul-super@narayani.test")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(sa_search_resp.status(), StatusCode::OK);
        let sa_search_json: Value = actix_test::read_body_json(sa_search_resp).await;
        assert_eq!(sa_search_json["total"], json!(0));
        assert_eq!(sa_search_json["totalPages"], json!(0));
        assert_eq!(sa_search_json["rows"], json!([]));

        let sa_ots_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?sanghBranch=One%20Truck%20Sthaniya")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(sa_ots_resp.status(), StatusCode::OK);
        let sa_ots_json: Value = actix_test::read_body_json(sa_ots_resp).await;
        assert_eq!(sa_ots_json["total"], json!(1));
        assert_eq!(sa_ots_json["rows"][0]["id"], json!(910_004));
        assert_eq!(sa_ots_json["rows"][0]["branchName"], "Users List OTS Branch");
    }

    #[actix_web::test]
    async fn users_list_filters_sorts_supports_etag_and_invalidates_on_updates() {
        let mut db_state = MockDbState::default();
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(9201),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "9201",
                    "code": "FILT-1",
                    "name": "Filter Branch One",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        for (uid, name, email, role, status, pw) in [
            (920_001, "Zara Operator", "zara920@narayani.test", "Operator", "INACTIVE", "pw-zara-920"),
            (920_002, "Alpha Admin", "alpha920@narayani.test", "Admin", "ACTIVE", "pw-alpha-920"),
            (920_003, "Beta Operator", "beta920@narayani.test", "Operator", "ACTIVE", "pw-beta-920"),
        ] {
            db_state.seed(
                ResourceName::UserResource,
                DatabaseResource {
                    id: Some(uid),
                    resource_name: Some(ResourceName::UserResource),
                    inner_content: Some(json!({
                        "id": uid.to_string(),
                        "name": name,
                        "email": email,
                        "role": role,
                        "status": status,
                        "branchId": "9201",
                        "password": pw,
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
        }

        db_state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(9111),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schemaVersion": "1.0",
                    "tenantId": "Loadboard sthaniya",
                    "role": "Admin",
                    "roleType": "SYSTEM",
                    "description": "Test Admin policy",
                    "allow": { "UserResource": ["READ"] },
                    "deny": {},
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(9112),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schemaVersion": "1.0",
                    "tenantId": "Loadboard sthaniya",
                    "role": "User",
                    "roleType": "SYSTEM",
                    "description": "Test User policy",
                    "allow": {},
                    "deny": { "UserResource": ["*"] },
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(db_state).await;
        crate::permissions::hydrate_role_policies(&s_data).await;
        let admin_tok = create_jwt_with_context(
            "alpha920@narayani.test",
            &Roles::Admin,
            Some(920_002),
            None,
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/auth")
                        .route("/login", web::post().to(crate::login::login)),
                )
                .service(
                    web::scope("/api/v1/users")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(users_list_handler)),
                ),
        )
        .await;

        // Log Zara in twice and Beta once so loginCount / lastLogin sorting is deterministic.
        for _ in 0..2 {
            let r = actix_test::call_service(
                &app,
                actix_test::TestRequest::post()
                    .uri("/api/v1/auth/login")
                    .set_json(json!({ "email": "zara920@narayani.test", "password": "pw-zara-920" }))
                    .to_request(),
            )
            .await;
            assert_eq!(r.status(), StatusCode::OK);
        }
        let r_beta = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({ "email": "beta920@narayani.test", "password": "pw-beta-920" }))
                .to_request(),
        )
        .await;
        assert_eq!(r_beta.status(), StatusCode::OK);

        // 1. Filter by role=Operator, includeFilterOptions=true, historyLimit=1, sortBy=loginCount&sortDir=desc
        let resp1 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?role=Operator&includeFilterOptions=true&historyLimit=1&sortBy=loginCount&sortDir=desc")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::OK);
        let etag1 = resp1
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let body1: Value = actix_test::read_body_json(resp1).await;
        assert_eq!(body1["total"], json!(2));
        assert_eq!(body1["rows"][0]["id"], json!(920_001));
        assert_eq!(body1["rows"][0]["loginInfo"]["totalLogins"], json!(2));
        assert_eq!(body1["rows"][0]["loginInfo"]["loginHistory"].as_array().unwrap().len(), 1);
        assert_eq!(body1["rows"][1]["id"], json!(920_003));
        assert_eq!(body1["rows"][1]["loginInfo"]["totalLogins"], json!(1));
        assert!(body1["filterOptions"]["roles"].as_array().unwrap().len() >= 2);

        // 2. ETag If-None-Match -> 304 Not Modified
        let resp_304 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?role=Operator&includeFilterOptions=true&historyLimit=1&sortBy=loginCount&sortDir=desc")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header((header::IF_NONE_MATCH, etag1.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);

        // 3. Another login for Beta bumps login index version -> invalidates ETag & updates response
        let r_beta_2 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({ "email": "beta920@narayani.test", "password": "pw-beta-920" }))
                .to_request(),
        )
        .await;
        assert_eq!(r_beta_2.status(), StatusCode::OK);

        let resp_after_login = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?role=Operator&includeFilterOptions=true&historyLimit=1&sortBy=loginCount&sortDir=desc")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .insert_header((header::IF_NONE_MATCH, etag1.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(resp_after_login.status(), StatusCode::OK);
        let etag2 = resp_after_login
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(etag1, etag2);
        let body2: Value = actix_test::read_body_json(resp_after_login).await;
        assert_eq!(body2["rows"].as_array().unwrap().iter().find(|r| r["id"] == 920_003).unwrap()["loginInfo"]["totalLogins"], json!(2));

        // 4. Search & status & pagination & User update cache invalidation
        let mut updated_beta = s_data
            .db
            .read_resource(ResourceName::UserResource, 920_003)
            .await
            .unwrap();
        if let Some(obj) = updated_beta.inner_content.as_mut().and_then(Value::as_object_mut) {
            obj.insert("name".into(), json!("Beta Renamed Operator"));
        }
        s_data
            .on_resource_mutated(ResourceName::UserResource, 920_003, Some(updated_beta), false)
            .await;

        let search_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/users/list?search=Renamed&status=ACTIVE&branch=FILT-1&page=1&pageSize=1")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(search_resp.status(), StatusCode::OK);
        let search_json: Value = actix_test::read_body_json(search_resp).await;
        assert_eq!(search_json["total"], json!(1));
        assert_eq!(search_json["totalPages"], json!(1));
        assert_eq!(search_json["rows"][0]["name"], json!("Beta Renamed Operator"));
    }

    #[actix_web::test]
    async fn test_bootstrap_zero_db_queries_after_permission_hydration_and_cache_invalidation() {
        use crate::access::test_helpers::MockDbState;
        use crate::middleware::AuthMiddleware;
        use actix_web::{http::header, http::StatusCode, test as actix_test, web, App};

        let mut db_state = MockDbState::default();
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghBranch": "Loadboard sthaniya",
                    "sanghCode": "LB",
                    "fiscalYear": { "currentFiscalYear": "2083/84" }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "10",
                    "code": "MAIN",
                    "name": "Main Branch",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "billingEntityIds": ["1"]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BillingEntityResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(json!({
                    "id": "1",
                    "name": "Loadboard Entity",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": 501,
                    "name": "Legacy Operator",
                    "email": "legacy-op@narayani.test",
                    "role": "Operator",
                    "sanghBranch": "Loadboard sthaniya",
                    "branchId": "10"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(502),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": 502,
                    "name": "No Perm User",
                    "email": "no-perm@narayani.test",
                    "role": "User",
                    "sanghBranch": "Loadboard sthaniya",
                    "branchId": "10"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(701),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "userId": 501,
                    "userRole": "Operator",
                    "sthaniyaBranch": "Loadboard sthaniya",
                    "allowed": [{ "resources": ["BillResource"], "actions": ["READ", "CREATE"] }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, db_arc) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db_runtime(&s_data.db).await;
            assert_eq!(cache.user_version(), 1);
        }
        let hydrated_count = crate::permissions::hydrate_role_policies(&s_data).await;
        assert_eq!(hydrated_count, 0);
        {
            let cache = s_data.cache.read().await;
            assert!(cache.is_permissions_hydrated());
            // Active login cache must stay empty until login
            assert!(!crate::access::is_user_logged_in_cache(&cache, 501));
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

        let op_tok = crate::auth::create_jwt_with_tenant_context(
            "legacy-op@narayani.test",
            &Roles::Operator,
            Some(501),
            Some("Operator".into()),
            Some("loadboard-sthaniya".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();
        let noperm_tok = crate::auth::create_jwt_with_tenant_context(
            "no-perm@narayani.test",
            &Roles::User,
            Some(502),
            Some("User".into()),
            Some("loadboard-sthaniya".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        // Purge PermissionResource and UserResource from MockDb so any DB query returns nothing
        {
            let mut db_guard = db_arc.lock().await;
            db_guard.tables.remove(ResourceName::PermissionResource.table_name());
            db_guard.tables.remove(ResourceName::UserResource.table_name());
        }

        // 1. Legacy user receives hydrated permissions with 0 DB queries
        let resp1 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {op_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::OK);
        let etag1 = resp1
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let body1: Value = actix_test::read_body_json(resp1).await;
        assert_eq!(body1["permissions"]["inner_content"]["userId"], json!(501));
        assert_eq!(
            body1["permissions"]["inner_content"]["Allowed"][0]["resources"],
            json!(["BillResource"])
        );

        // 2. Repeated call returns identical JSON + identical ETag (hits Bytes cache) & supports 304
        let resp2 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {op_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp2.status(), StatusCode::OK);
        assert_eq!(resp2.headers().get(header::ETAG).unwrap().to_str().unwrap(), etag1);
        let body2: Value = actix_test::read_body_json(resp2).await;
        assert_eq!(body1, body2);

        let resp_304 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {op_tok}")))
                .insert_header((header::IF_NONE_MATCH, etag1.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);

        // 3. User without permission gets null with 0 DB queries & stable ETag
        let resp_noperm = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {noperm_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_noperm.status(), StatusCode::OK);
        let body_noperm: Value = actix_test::read_body_json(resp_noperm).await;
        assert!(body_noperm["permissions"].is_null());

        // 4. Writing AuditTrailResource does NOT invalidate bootstrap cache / ETag
        {
            s_data.cache.write().await.write(
                ResourceName::AuditTrailResource,
                999,
                DatabaseResource {
                    id: Some(999),
                    resource_name: Some(ResourceName::AuditTrailResource),
                    inner_content: Some(json!({ "action": "READ" })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }
        let resp_after_audit = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {op_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_after_audit.headers().get(header::ETAG).unwrap().to_str().unwrap(), etag1);

        // 5. Updating legacy PermissionResource bumps version & invalidates cached Bytes
        {
            s_data
                .cache
                .write()
                .await
                .upsert_legacy_permission_for_user(
                    501,
                    DatabaseResource {
                        id: Some(701),
                        resource_name: Some(ResourceName::PermissionResource),
                        inner_content: Some(json!({
                            "userId": 501,
                            "userRole": "Operator",
                            "sthaniyaBranch": "Loadboard sthaniya",
                            "allowed": [{ "resources": ["VehicleResource"], "actions": ["READ"] }]
                        })),
                        external_content: None,
                        sangh_branch: Some("Loadboard sthaniya".into()),
                    },
                );
        }
        let resp_updated = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {op_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_updated.status(), StatusCode::OK);
        let etag_updated = resp_updated
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(etag_updated, etag1);
        let body_updated: Value = actix_test::read_body_json(resp_updated).await;
        assert_eq!(
            body_updated["permissions"]["inner_content"]["Allowed"][0]["resources"],
            json!(["VehicleResource"])
        );
    }

    #[actix_web::test]
    async fn test_vehicles_compliance_arrears_excludes_invalid_vehicle_numbers_across_views() {
        let mut db_state = MockDbState::default();
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9301),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "93001",
                    "VehicleNumber": "NA-6-KHA-5702",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Valid Zonal Owner", "Type": "Main Owner", "Phone": "9800000011" }],
                    "Compliance": {
                        "Insurance": { "ExpiryAd": "2020-01-01", "Company": "Valid Ins" }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9302),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "93002",
                    "VehicleNumber": "Ga Pra-12-12-GHA-1223",
                    "VehicleType": "Bus",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Valid Provincial Owner", "Type": "Main Owner", "Phone": "9800000012" }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        for (id, vid, plate) in [
            (9303, "93003", ""),
            (9304, "93004", "N/A"),
            (9305, "93005", "INVALID-123"),
            (9306, "93006", "State-4-E-AA-5699"),
        ] {
            db_state.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(id),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": vid,
                        "VehicleNumber": plate,
                        "VehicleType": "Truck",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Invalid Plate Owner", "Type": "Main Owner", "Phone": "9800000099" }],
                        "Compliance": {
                            "Insurance": { "ExpiryAd": "2020-01-01", "Company": "Excluded Ins" }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
        }

        let (s_data, _db_arc) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db_runtime(&s_data.db).await;
            cache.ensure_reports_fresh();
        }
        let _ = crate::permissions::hydrate_role_policies(&s_data).await;

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "arrears-admin@narayani.test",
            &Roles::Admin,
            Some(10),
            Some("Admin".into()),
            Some("loadboard-sthaniya".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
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

        let mem_excluded_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=membership&sortBy=vehicleNumber&sortOrder=asc")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(mem_excluded_resp.status(), StatusCode::OK);
        let mem_excluded_body: Value = actix_test::read_body_json(mem_excluded_resp).await;
        assert_eq!(
            mem_excluded_body["total"],
            json!(0),
            "unbilled vehicles must be excluded from view=membership: {mem_excluded_body}"
        );

        for uri in [
            "/api/v1/vehicles/compliance/arrears?view=neverBilled&sortBy=vehicleNumber&sortOrder=asc",
            "/api/v1/vehicles/compliance/arrears?view=insurance&hydrateCompliance=false&sortBy=vehicleNumber&sortOrder=asc",
        ] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(uri)
                    .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            let body: Value = actix_test::read_body_json(resp).await;
            assert_eq!(body["total"], json!(3), "failed on uri {uri}: {body}");
            let plates: Vec<&str> = body["rows"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|r| r["vehicleNumber"].as_str())
                .collect();
            assert_eq!(
                plates,
                vec!["Ga Pra-12-12-GHA-1223", "NA-6-KHA-5702", "State-4-E-AA-5699"]
            );
        }

        let search_embossed = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=membership&search=State-4-E-AA-5699")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(search_embossed.status(), StatusCode::OK);
        let search_body: Value = actix_test::read_body_json(search_embossed).await;
        assert_eq!(search_body["total"], json!(0));
        assert_eq!(search_body["rows"], json!([]));
    }

    #[actix_web::test]
    async fn test_vehicles_list_fills_missing_vehicle_number_and_fields_including_compact() {
        let mut db_state = MockDbState::default();
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "10",
                    "code": "1",
                    "name": "Main Branch",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleCategoryResource,
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(json!({
                    "category_name": "Tipper",
                    "vehicle_types": ["Tipper 10 wheeler 17 Ton"],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // 1. Vehicle with null/empty VehicleNumber, VehicleType, Owners Name: "  ", phone, address, operatorName, memberNumber
        //    -> should be enriched from BillResource + MemberResource + VehicleHistoryResource
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9401),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "94001",
                    "VehicleNumber": null,
                    "VehicleType": null,
                    "Owners": [{ "Name": "   ", "Phone": null, "Address": "" }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(9501),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "LB-9501",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "billingDate": "2083-05-10",
                    "total": 1000.0,
                    "branch": { "id": "10", "code": "1", "name": "Main Branch" },
                    "vehicle": {
                        "id": "94001",
                        "vehicleNumber": "NA-6-KHA-9401",
                        "vehicleType": "Tipper 10 wheeler 17 Ton",
                        "ownerName": "Enriched Owner",
                        "sanchalakName": "Enriched Sanchalak",
                        "phone": "9841009401",
                        "address": "Bharatpur-10"
                    },
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(9601),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "vehicleId": "94001",
                    "memberNumber": "LB-1-9401",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // 2. Vehicle using alternate plateNumber + nested vehicle object keys
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9402),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "94002",
                    "plateNumber": "BA-2-KHA-9402",
                    "vehicle": {
                        "vehicleType": "Tipper 10 wheeler 17 Ton",
                        "ownerName": "Alt Key Owner"
                    },
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // 3. Vehicle with completely unrecoverable empty plate -> sorts AFTER populated plates
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9403),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "94003",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, _db_arc) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db_runtime(&s_data.db).await;
            cache.ensure_reports_fresh();
        }
        let _ = crate::permissions::hydrate_role_policies(&s_data).await;

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "vlist-enrich@narayani.test",
            &Roles::Admin,
            Some(10),
            Some("Admin".into()),
            Some("loadboard-sthaniya".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(
                    web::scope("/api/v1/vehicles")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/list", web::get().to(vehicles_list_handler)),
                ),
        )
        .await;

        let full_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/list?page=1&pageSize=25&includeUnregistered=true")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(full_resp.status(), StatusCode::OK);
        let full_body: Value = actix_test::read_body_json(full_resp).await;

        let compact_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/list?page=1&pageSize=25&fields=compact&includeUnregistered=true")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(compact_resp.status(), StatusCode::OK);
        let compact_body: Value = actix_test::read_body_json(compact_resp).await;
        assert_eq!(compact_body, full_body);

        let rows = compact_body["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 3);

        // Populated plates come first (sorted BA-2-KHA-9402, then NA-6-KHA-9401), unrecoverable empty last
        assert_eq!(rows[0]["vehicleNumber"], json!("BA-2-KHA-9402"));
        assert_eq!(rows[0]["vehicleType"], json!("Tipper 10 wheeler 17 Ton"));
        assert_eq!(rows[0]["billingCategory"], json!("Tipper"));
        assert_eq!(rows[0]["ownerName"], json!("Alt Key Owner"));

        assert_eq!(rows[1]["id"], json!(9401));
        assert_eq!(rows[1]["vehicleNumber"], json!("NA-6-KHA-9401"));
        assert_eq!(rows[1]["vehicleType"], json!("Tipper 10 wheeler 17 Ton"));
        assert_eq!(rows[1]["billingCategory"], json!("Tipper"));
        assert_eq!(rows[1]["tqmsVehicleType"], json!("Tipper 10 wheeler 17 Ton"));
        assert_eq!(rows[1]["ownerName"], json!("Enriched Owner"));
        assert_eq!(rows[1]["operatorName"], json!("Enriched Sanchalak"));
        assert_eq!(rows[1]["phone"], json!("9841009401"));
        assert_eq!(rows[1]["address"], json!("Bharatpur-10"));
        assert_eq!(rows[1]["branch"], json!("Loadboard sthaniya"));
        assert!(!rows[1]["memberNumber"].as_str().unwrap().is_empty());

        assert_eq!(rows[2]["id"], json!(9403));
        assert_eq!(rows[2]["vehicleNumber"], json!(""));
    }

    #[actix_web::test]
    async fn test_precomputed_tenant_fiscal_years_across_bootstrap_settings_rules_and_statistics() {
        let mut state = MockDbState::default();
        // Tenant Alpha -> active FY 2084/2085
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Alpha Sangh",
                    "fiscalYear": {
                        "activeFiscalYears": ["2084/2085"],
                        "selector": { "yearsBack": 4, "yearsForward": 1, "archivedYears": [] }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Alpha Sangh".into()),
            },
        );
        // Tenant Beta -> active FY 2082/2083
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Beta Sangh",
                    "fiscalYear": {
                        "activeFiscalYears": ["2082/2083"],
                        "selector": { "yearsBack": 4, "yearsForward": 1, "archivedYears": [] }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Beta Sangh".into()),
            },
        );
        // Tenant Gamma -> no SettingResource seeded; defaults to 2083/2084 (2083/84)

        for (id, name) in [
            (1, "Alpha Sangh"),
            (2, "Beta Sangh"),
            (3, "Gamma Sangh"),
        ] {
            state.seed(
                ResourceName::BranchResource,
                DatabaseResource {
                    id: Some(id),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(json!({
                        "code": format!("BR-{id}"),
                        "name": format!("{name} Main"),
                        "status": "ACTIVE",
                        "sanghBranch": name,
                        "billingEntityIds": ["1"]
                    })),
                    external_content: None,
                    sangh_branch: Some(name.into()),
                },
            );
            state.seed(
                ResourceName::BillingRuleResource,
                DatabaseResource {
                    id: Some(id * 10 + 1),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "status": "ACTIVE",
                        "resourceType": "FEE_RULE",
                        "fiscalYear": "2084/85",
                        "sanghBranch": name,
                        "feeHead": { "id": 1, "name": "Alpha Rule" }
                    })),
                    external_content: None,
                    sangh_branch: Some(name.into()),
                },
            );
            state.seed(
                ResourceName::BillingRuleResource,
                DatabaseResource {
                    id: Some(id * 10 + 2),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "status": "ACTIVE",
                        "resourceType": "FEE_RULE",
                        "fiscalYear": "2083/84",
                        "sanghBranch": name,
                        "feeHead": { "id": 2, "name": "Gamma Rule" }
                    })),
                    external_content: None,
                    sangh_branch: Some(name.into()),
                },
            );
            state.seed(
                ResourceName::BillingRuleResource,
                DatabaseResource {
                    id: Some(id * 10 + 3),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "status": "ACTIVE",
                        "resourceType": "FEE_RULE",
                        "fiscalYear": "2082/83",
                        "sanghBranch": name,
                        "feeHead": { "id": 3, "name": "Beta Rule" }
                    })),
                    external_content: None,
                    sangh_branch: Some(name.into()),
                },
            );
        }

        let (s_data, _) = create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;

            // Dashboard statistics uses each tenant's launch-precomputed active fiscal year when fiscalYear is omitted.
            let q = crate::dashboard_statistics::DashboardQuery::default();
            let stats_alpha = crate::dashboard_statistics::compute_statistics_with_query_and_tenant(
                &q,
                &cache,
                &[],
                crate::dashboard_statistics::current_date(),
                &TenantContext::tenant("Alpha Sangh"),
            );
            let stats_beta = crate::dashboard_statistics::compute_statistics_with_query_and_tenant(
                &q,
                &cache,
                &[],
                crate::dashboard_statistics::current_date(),
                &TenantContext::tenant("Beta Sangh"),
            );
            let stats_delta = crate::dashboard_statistics::compute_statistics_with_query_and_tenant(
                &q,
                &cache,
                &[],
                crate::dashboard_statistics::current_date(),
                &TenantContext::tenant("Delta Sangh"),
            );
            assert_eq!(stats_alpha.fiscal_year, "2084/2085");
            assert_eq!(stats_beta.fiscal_year, "2082/2083");
            assert_eq!(stats_delta.fiscal_year, "2083/2084");
        }

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/bootstrap")
                        .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                        .route("", web::get().to(bootstrap_handler)),
                )
                .service(
                    web::scope("/api/v1/settings")
                        .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                        .route(
                            "/fiscal-year/selector",
                            web::get().to(crate::settings::get_fiscal_year_selector_handler),
                        ),
                )
                .service(
                    web::scope("/api/v1/billing-rules")
                        .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                        .route("/active", web::get().to(active_billing_rules_handler)),
                ),
        )
        .await;

        let make_admin_tok = |slug: &str, name: &str| {
            crate::auth::create_jwt_with_tenant_context(
                &format!("admin@{slug}.test"),
                &Roles::Admin,
                Some(100),
                Some("Admin".into()),
                Some(slug.into()),
                Some(name.into()),
            )
            .unwrap()
        };

        for (slug, name, expected_short, expected_rule_name) in [
            ("alpha-sangh", "Alpha Sangh", "2084/85", "Alpha Rule"),
            ("beta-sangh", "Beta Sangh", "2082/83", "Beta Rule"),
            ("gamma-sangh", "Gamma Sangh", "2083/84", "Gamma Rule"),
        ] {
            let tok = make_admin_tok(slug, name);

            let boot_resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/bootstrap")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(boot_resp.status(), StatusCode::OK);
            let boot_json: Value = actix_test::read_body_json(boot_resp).await;
            assert_eq!(
                boot_json["fiscalYears"]["current"],
                json!(expected_short),
                "bootstrap fiscalYears.current mismatch for {name}"
            );

            let sel_resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/settings/fiscal-year/selector")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(sel_resp.status(), StatusCode::OK);
            let sel_json: Value = actix_test::read_body_json(sel_resp).await;
            assert_eq!(
                sel_json["current_fiscal_year"],
                json!(expected_short),
                "selector current_fiscal_year mismatch for {name}"
            );

            let rules_resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/billing-rules/active?resourceType=FEE_RULE")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(rules_resp.status(), StatusCode::OK);
            let rules_json: Value = actix_test::read_body_json(rules_resp).await;
            assert_eq!(
                rules_json["fiscalYear"],
                json!(expected_short),
                "billing-rules/active fiscalYear mismatch for {name}"
            );
            assert_eq!(rules_json["total"], json!(1));
            assert_eq!(
                rules_json["items"][0]["inner_content"]["feeHead"]["name"],
                json!(expected_rule_name)
            );
        }
    }

    #[actix_web::test]
    async fn test_issues_3_4_5_owners_vehicles_and_linked_bills_search() {
        let tenant_a = "Loadboard sthaniya";
        let tenant_b = "Beta Sangh";
        let (s_data, _db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;

        {
            let mut cache = s_data.cache.write().await;
            // Real owners with substring "Others"/"Brothers" must be KEPT
            cache.write(
                ResourceName::VehicleResource,
                5001,
                DatabaseResource {
                    id: Some(5001),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 5001,
                        "VehicleNumber": "State-2-I-KK-2222",
                        "vehicleUid": "VUID-5001",
                        "SanghBranch": tenant_a,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Luitel Brothers Dhuwani", "Phone": "9800001111", "SanghBranch": tenant_a }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                5002,
                DatabaseResource {
                    id: Some(5002),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 5002,
                        "VehicleNumber": "NA-1-KA-3333",
                        "SanghBranch": tenant_a,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Mothers Transport", "Phone": "9800002222", "SanghBranch": tenant_a }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            // Placeholder "Others" & "अन्य" & unregistered must be EXCLUDED by default
            cache.write(
                ResourceName::VehicleResource,
                5003,
                DatabaseResource {
                    id: Some(5003),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 5003,
                        "VehicleNumber": "NA-1-KA-4444",
                        "SanghBranch": tenant_a,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Others", "SanghBranch": tenant_a }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                5004,
                DatabaseResource {
                    id: Some(5004),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 5004,
                        "VehicleNumber": "NA-1-KA-5555",
                        "SanghBranch": tenant_a,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "अन्य", "SanghBranch": tenant_a }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                5005,
                DatabaseResource {
                    id: Some(5005),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleNumber": "NA-1-KA-6666",
                        "SanghBranch": tenant_a,
                        "Owners": [{ "Name": "No Reg Owner", "SanghBranch": tenant_a }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            // Vehicle with stale top-level tenant_a but owner exclusively in tenant_b
            cache.write(
                ResourceName::VehicleResource,
                5006,
                DatabaseResource {
                    id: Some(5006),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 5006,
                        "VehicleNumber": "NA-1-KA-7777",
                        "SanghBranch": tenant_a,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Beta Only Owner", "SanghBranch": tenant_b }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            // History linking old plate NA-1-KA-1111 -> State-2-I-KK-2222 for 5001
            cache.write(
                ResourceName::VehicleHistoryResource,
                6001,
                DatabaseResource {
                    id: Some(6001),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(json!({
                        "vehicleId": 5001,
                        "vehicleDbId": 5001,
                        "vehicleUid": "VUID-5001",
                        "oldVehicleNumber": "NA-1-KA-1111",
                        "newVehicleNumber": "State-2-I-KK-2222",
                        "changeType": "VEHICLE_NUMBER_CHANGE",
                        "sanghBranch": tenant_a,
                        "createdAt": "2026-12-10T00:00:00Z"
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            // Bill recorded under old plate NA-1-KA-1111
            cache.write(
                ResourceName::BillResource,
                7001,
                DatabaseResource {
                    id: Some(7001),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": "REC-7001",
                        "billingType": "MEMBERSHIP",
                        "status": "PAID",
                        "fiscalYear": "2083/84",
                        "billingDate": "2026-12-01",
                        "paymentDate": "2026-12-01",
                        "sanghBranch": tenant_a,
                        "vehicleId": "5001",
                        "vehicleUid": "VUID-5001",
                        "vehicleNumber": "NA-1-KA-1111",
                        "totalAmount": 1000
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
            for rn in [
                ResourceName::SettingResource,
                ResourceName::BillResource,
                ResourceName::VehicleResource,
                ResourceName::MemberResource,
                ResourceName::VehicleHistoryResource,
                ResourceName::VehicleCategoryResource,
                ResourceName::BranchResource,
                ResourceName::BillingRuleResource,
                ResourceName::PermissionResource,
            ] {
                cache.mark_fully_loaded(rn);
            }
        }

        let token_a = crate::auth::create_jwt_with_tenant_context(
            "admin-a@narayani.test",
            &crate::roles::Roles::Admin,
            Some(1),
            None,
            Some(tenant_a.to_string()),
            Some(tenant_a.to_string()),
        )
        .unwrap();
        let token_b = crate::auth::create_jwt_with_tenant_context(
            "admin-b@narayani.test",
            &crate::roles::Roles::Admin,
            Some(2),
            None,
            Some(tenant_b.to_string()),
            Some(tenant_b.to_string()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::Admin,
                    ]))
                    .route("/vehicles/list", web::get().to(vehicles_list_handler))
                    .route("/vehicles/owners", web::get().to(vehicles_owners_handler))
                    .route("/bills/list", web::get().to(bills_list_handler)),
            ),
        )
        .await;

        // Issue 4: vehicles/list excludes Others / अन्य / unregistered, keeps Brothers / Mothers
        let vl_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/list?page=1&pageSize=25")
                .insert_header(("Authorization", format!("Bearer {token_a}")))
                .to_request(),
        )
        .await;
        assert_eq!(vl_resp.status(), StatusCode::OK);
        let vl_json: Value = actix_test::read_body_json(vl_resp).await;
        let owner_names: Vec<&str> = vl_json["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["ownerName"].as_str())
            .collect();
        assert!(owner_names.contains(&"Luitel Brothers Dhuwani"));
        assert!(owner_names.contains(&"Mothers Transport"));
        assert!(!owner_names.contains(&"Others"));
        assert!(!owner_names.contains(&"अन्य"));
        assert!(!owner_names.contains(&"No Reg Owner"));

        // includeUnregistered=true includes vehicle 5005
        let vl_all_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/list?page=1&pageSize=25&includeUnregistered=true")
                .insert_header(("Authorization", format!("Bearer {token_a}")))
                .to_request(),
        )
        .await;
        let vl_all_json: Value = actix_test::read_body_json(vl_all_resp).await;
        let all_owners: Vec<&str> = vl_all_json["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["ownerName"].as_str())
            .collect();
        assert!(all_owners.contains(&"No Reg Owner"));

        // Issue 3: owners directory uses slug matching and respects Owners[*].SanghBranch
        let ow_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/owners?branch=loadboard-sthaniya&page=1&pageSize=25")
                .insert_header(("Authorization", format!("Bearer {token_a}")))
                .to_request(),
        )
        .await;
        assert_eq!(ow_resp.status(), StatusCode::OK);
        let ow_json: Value = actix_test::read_body_json(ow_resp).await;
        let dir_names: Vec<&str> = ow_json["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["name"].as_str())
            .collect();
        assert!(dir_names.contains(&"Luitel Brothers Dhuwani"));
        assert!(dir_names.contains(&"Mothers Transport"));
        assert!(!dir_names.contains(&"Beta Only Owner"));
        assert!(!dir_names.contains(&"Others"));

        // Issue 5: bills/list finds bill 7001 by old plate, new plate, partial digits, and Devanagari digits
        for query in [
            "NA-1-KA-1111",
            "State-2-I-KK-2222",
            "2222",
            "११११",
        ] {
            let encoded: String = query
                .as_bytes()
                .iter()
                .map(|b| {
                    if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                        (*b as char).to_string()
                    } else {
                        format!("%{b:02X}")
                    }
                })
                .collect();
            let bl_resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!("/api/v1/bills/list?fiscalYear=2083/84&search={encoded}"))
                    .insert_header(("Authorization", format!("Bearer {token_a}")))
                    .to_request(),
            )
            .await;
            assert_eq!(bl_resp.status(), StatusCode::OK);
            let bl_json: Value = actix_test::read_body_json(bl_resp).await;
            let rows = bl_json["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 1, "expected bill 7001 for search '{query}'");
            assert_eq!(rows[0]["receiptNumber"], "REC-7001");
            assert_eq!(rows[0]["vehicleUid"], "VUID-5001");
            let linked = rows[0]["linkedVehicleNumbers"].as_array().unwrap();
            assert!(linked.len() >= 2, "expected linkedVehicleNumbers for '{query}': {linked:?}");
        }

        // Cross-tenant isolation: tenant_b sees 0 bills searching tenant_a's plate
        let bl_b = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&search=State-2-I-KK-2222")
                .insert_header(("Authorization", format!("Bearer {token_b}")))
                .to_request(),
        )
        .await;
        assert_eq!(bl_b.status(), StatusCode::OK);
        let bl_b_json: Value = actix_test::read_body_json(bl_b).await;
        assert_eq!(bl_b_json["rows"].as_array().unwrap().len(), 0);
    }

    #[actix_web::test]
    async fn test_bills_list_member_number_search_sort_history_and_etag() {
        use crate::access::test_helpers::MockDbState;

        let mut db_state = MockDbState::default();
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Sangh Alpha",
                    "sanghCode": "ALP",
                    "branchName": "Sangh Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Sangh Alpha".into()),
            },
        );
        db_state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "10",
                    "code": "BR1",
                    "name": "Alpha BR1",
                    "BranchCode": "BR1",
                    "status": "ACTIVE",
                    "billingEntityIds": [1],
                    "sanghBranch": "Sangh Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Sangh Alpha".into()),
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
                    "name": "Alpha BR2",
                    "BranchCode": "BR2",
                    "status": "ACTIVE",
                    "billingEntityIds": [1],
                    "sanghBranch": "Sangh Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Sangh Alpha".into()),
            },
        );
        for (db_id, vid, plate, owner) in [
            (1001, "VA-1", "NA-1-KA-1001", "Alpha Owner 1"),
            (1002, "VA-2", "NA-1-KA-1002", "Alpha Owner 2"),
            (1003, "VA-3", "NA-1-KA-1003", "Alpha Owner 3"),
        ] {
            db_state.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(db_id),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": vid,
                        "VehicleNumber": plate,
                        "VehicleType": "Truck",
                        "sanghBranch": "Sangh Alpha",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": owner, "Phone": "9800001001", "SanghBranch": "Sangh Alpha" }]
                    })),
                    external_content: Some(json!({ "createdTime": "2026-08-01T00:00:00Z" })),
                    sangh_branch: Some("Sangh Alpha".into()),
                },
            );
        }
        // Bill 2001 (earlier, BR1 -> ALP-BR1-1), Bill 2002 (later, BR1 -> ALP-BR1-2), Bill 2003 (BR2 -> ALP-BR2-1)
        for (bill_id, rec_no, b_id, b_name, b_code, b_date, vid, plate, owner) in [
            (2001, "REC-2001", "10", "Alpha BR1", "BR1", "2026-08-05", "VA-1", "NA-1-KA-1001", "Alpha Owner 1"),
            (2002, "REC-2002", "10", "Alpha BR1", "BR1", "2026-08-10", "VA-2", "NA-1-KA-1002", "Alpha Owner 2"),
            (2003, "REC-2003", "11", "Alpha BR2", "BR2", "2026-08-12", "VA-3", "NA-1-KA-1003", "Alpha Owner 3"),
        ] {
            db_state.seed(
                ResourceName::BillResource,
                DatabaseResource {
                    id: Some(bill_id),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": rec_no,
                        "billingType": "MEMBERSHIP",
                        "fiscalYear": "2083/84",
                        "status": "PAID",
                        "paymentMethod": "नगद",
                        "billingDate": b_date,
                        "paidAt": format!("{b_date}T10:00:00Z"),
                        "periodStart": b_date,
                        "periodEnd": "2027-07-15",
                        "total": 1000.0,
                        "customerName": owner,
                        "branch": { "id": b_id, "name": b_name, "BranchCode": b_code },
                        "vehicle": { "id": vid, "vehicleNumber": plate, "vehicleType": "Truck" },
                        "items": [{ "feeHeadId": "1", "title": "Membership", "amount": 1000.0 }],
                        "sanghBranch": "Sangh Alpha"
                    })),
                    external_content: Some(json!({ "createdTime": format!("{b_date}T10:00:00Z") })),
                    sangh_branch: Some("Sangh Alpha".into()),
                },
            );
        }
        // GENERAL bill without any vehicle -> memberNumber must be ""
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(2004),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "GEN-2004",
                    "billingType": "GENERAL",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "नगद",
                    "billingDate": "2026-08-15",
                    "paidAt": "2026-08-15T10:00:00Z",
                    "periodStart": "2026-08-15",
                    "periodEnd": "2026-08-15",
                    "total": 250.0,
                    "customerName": "Walk-In Customer",
                    "branch": { "id": "10", "name": "Alpha BR1", "BranchCode": "BR1" },
                    "items": [{ "feeHeadId": "9", "title": "Misc Fee", "amount": 250.0 }],
                    "sanghBranch": "Sangh Alpha"
                })),
                external_content: Some(json!({ "createdTime": "2026-08-15T10:00:00Z" })),
                sangh_branch: Some("Sangh Alpha".into()),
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
                    web::scope("/api/v1/bills")
                        .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin]))
                        .route("/list", web::get().to(bills_list_handler))
                        .route("/create", web::post().to(crate::billing_actions::create_bill)),
                )
                .service(
                    web::scope("/api/v1/members")
                        .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin]))
                        .configure(crate::members::configure_routes),
                )
                .service(
                    web::scope("/api/v1/update")
                        .wrap(AuthMiddleware::with_roles(&[Roles::SuperAdmin, Roles::Admin]))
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

        // 1. Call bills/list FIRST (before members/list) -> backfill runs, memberNumber present, vehicleId absent
        let r_bills = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_bills.status(), StatusCode::OK);
        let etag_v1 = r_bills
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let b_bills: Value = actix_test::read_body_json(r_bills).await;
        let bill_rows = b_bills["rows"].as_array().unwrap();
        assert_eq!(bill_rows.len(), 4);
        for row in bill_rows {
            assert!(
                row.get("vehicleId").is_none(),
                "bills/list row must NOT contain vehicleId: {row}"
            );
            assert!(
                row.get("memberNumber").is_some(),
                "bills/list row must contain memberNumber: {row}"
            );
        }

        // Cross-check with members/list
        let r_mem = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all&fiscalYear=2083/84&sanghBranch=Sangh%20Alpha")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_mem.status(), StatusCode::OK);
        let b_mem: Value = actix_test::read_body_json(r_mem).await;
        let mem_rows = b_mem["rows"].as_array().unwrap();
        let mem_num_for_vid = |vid: &str| {
            mem_rows
                .iter()
                .find(|r| r["vehicleId"] == vid)
                .unwrap()["memberNumber"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let bill_row_by_rec = |rec: &str| {
            bill_rows
                .iter()
                .find(|r| r["receiptNumber"] == rec)
                .unwrap()
        };
        assert_eq!(bill_row_by_rec("REC-2001")["memberNumber"], mem_num_for_vid("VA-1"));
        assert_eq!(bill_row_by_rec("REC-2002")["memberNumber"], mem_num_for_vid("VA-2"));
        assert_eq!(bill_row_by_rec("REC-2003")["memberNumber"], mem_num_for_vid("VA-3"));
        assert_eq!(bill_row_by_rec("REC-2001")["memberNumber"], "ALP-BR1-1");
        assert_eq!(bill_row_by_rec("REC-2002")["memberNumber"], "ALP-BR1-2");
        assert_eq!(bill_row_by_rec("REC-2003")["memberNumber"], "ALP-BR2-1");
        // GENERAL bill with no vehicle returns empty string
        assert_eq!(bill_row_by_rec("GEN-2004")["memberNumber"], "");

        // 2. search=<memberNumber> (exact + case-insensitive)
        for (q, expected_rec) in [("ALP-BR1-2", "REC-2002"), ("alp-br2-1", "REC-2003")] {
            let r_s = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!(
                        "/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&search={q}"
                    ))
                    .insert_header(("Authorization", format!("Bearer {super_tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(r_s.status(), StatusCode::OK);
            let b_s: Value = actix_test::read_body_json(r_s).await;
            let s_rows = b_s["rows"].as_array().unwrap();
            assert_eq!(s_rows.len(), 1, "expected 1 row for search={q}");
            assert_eq!(s_rows[0]["receiptNumber"], expected_rec);
            assert!(s_rows[0].get("vehicleId").is_none());
        }

        // 3. sortBy=memberNumber asc & desc (case-insensitive sortBy)
        let r_asc = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&sortBy=memberNumber&sortDir=asc")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_asc.status(), StatusCode::OK);
        let b_asc: Value = actix_test::read_body_json(r_asc).await;
        let asc_nums: Vec<&str> = b_asc["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["memberNumber"].as_str().unwrap())
            .collect();
        assert_eq!(asc_nums, vec!["ALP-BR1-1", "ALP-BR1-2", "ALP-BR2-1", ""]);

        let r_desc = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&sortBy=membernumber&sortDir=desc")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_desc.status(), StatusCode::OK);
        let b_desc: Value = actix_test::read_body_json(r_desc).await;
        let desc_nums: Vec<&str> = b_desc["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["memberNumber"].as_str().unwrap())
            .collect();
        assert_eq!(desc_nums, vec!["ALP-BR2-1", "ALP-BR1-2", "ALP-BR1-1", ""]);

        // 4. ETag returns 304 when unchanged
        let r_304 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .insert_header((actix_web::http::header::IF_NONE_MATCH, etag_v1.clone()))
                .to_request(),
        )
        .await;
        assert_eq!(r_304.status(), StatusCode::NOT_MODIFIED);

        // 5. ETag invalidates when an existing memberNumber value changes in-place (same map len)
        let original_entry = {
            let mut cache = s_data.cache.write().await;
            let key = cache
                .member_number_assignments
                .iter()
                .find(|(_, v)| v.as_str() == "ALP-BR1-1")
                .map(|(k, v)| (k.clone(), v.clone()))
                .expect("expected ALP-BR1-1 assignment");
            cache
                .member_number_assignments
                .insert(key.0.clone(), "ALP-BR1-99".to_string());
            cache.member_number_assignments_version =
                cache.member_number_assignments_version.wrapping_add(1);
            key
        };
        let r_after_change = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .insert_header((actix_web::http::header::IF_NONE_MATCH, etag_v1.clone()))
                .to_request(),
        )
        .await;
        assert_eq!(r_after_change.status(), StatusCode::OK);
        let etag_v2 = r_after_change
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(etag_v1, etag_v2);
        let b_after_change: Value = actix_test::read_body_json(r_after_change).await;
        let rec_2001_changed = b_after_change["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["receiptNumber"] == "REC-2001")
            .unwrap();
        assert_eq!(rec_2001_changed["memberNumber"], "ALP-BR1-99");

        // Restore original assignment before testing plate/ID change
        {
            let mut cache = s_data.cache.write().await;
            cache
                .member_number_assignments
                .insert(original_entry.0, original_entry.1);
            cache.member_number_assignments_version =
                cache.member_number_assignments_version.wrapping_add(1);
        }

        // 6. Vehicle plate + ID change keeps the same permanent memberNumber in bills/list
        let r_upd_v = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/update/VehicleResource/1001")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "VehicleId": "VA-1-NEW",
                        "VehicleNumber": "Province-4-01-KHA-9001",
                        "VehicleType": "Truck",
                        "sanghBranch": "Sangh Alpha",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Alpha Owner 1", "Phone": "9800001001", "SanghBranch": "Sangh Alpha" }]
                    },
                    "sangh_branch": "Sangh Alpha",
                    "external_content": { "createdTime": "2026-09-01T00:00:00Z" }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_upd_v.status(), StatusCode::OK);

        // ETag must also have invalidated after VehicleResource/VehicleHistoryResource update
        let r_after_hist = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&pageSize=20")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .insert_header((actix_web::http::header::IF_NONE_MATCH, etag_v2.clone()))
                .to_request(),
        )
        .await;
        assert_eq!(r_after_hist.status(), StatusCode::OK);
        let etag_v3 = r_after_hist
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(etag_v2, etag_v3);

        // Re-bill VA-1 under NEW plate & ID at BR2 -> must STILL keep "ALP-BR1-1"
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
                        "billingDate": "2026-09-05",
                        "periodStart": "2026-09-05",
                        "periodEnd": "2027-07-15",
                        "total": 1200.0,
                        "customerName": "Alpha Owner 1",
                        "branch": { "id": "11" },
                        "vehicle": { "id": "VA-1-NEW", "vehicleNumber": "Province-4-01-KHA-9001" },
                        "items": [{ "feeHeadId": "1", "title": "Membership", "amount": 1200.0 }],
                        "sanghBranch": "Sangh Alpha"
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_rebill.status(), StatusCode::CREATED);

        let r_search_old_mem = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?fiscalYear=2083/84&sanghBranch=Sangh%20Alpha&search=ALP-BR1-1")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_search_old_mem.status(), StatusCode::OK);
        let b_old_mem: Value = actix_test::read_body_json(r_search_old_mem).await;
        let old_mem_rows = b_old_mem["rows"].as_array().unwrap();
        assert_eq!(old_mem_rows.len(), 2, "both old and new bill should share ALP-BR1-1");
        for row in old_mem_rows {
            assert_eq!(row["memberNumber"], "ALP-BR1-1");
            assert!(row.get("vehicleId").is_none());
        }
    }

    #[actix_web::test]
    async fn test_phase5_bills_members_and_arrears_regressions() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();
        let tenant = "Loadboard sthaniya";
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghCode": "LB",
                    "sanghBranch": tenant,
                    "fiscalYear": { "currentFiscalYear": "2083/84" },
                    "vehicleManagement": { "displacedTagging": { "enabled": true } }
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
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
                    "sanghBranch": tenant,
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": 10,
                    "name": "Admin User",
                    "email": "p5admin@loadboard.test",
                    "role": "Admin",
                    "status": "ACTIVE",
                    "sanghBranch": tenant,
                    "sthaniyaBranches": [tenant],
                    "branchId": "1"
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        // Bills for #1 (repaired) and #3 (natural sort MAIN.2 < MAIN.10 + cancelled amount=0 sort)
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.2",
                    "sanghBranch": tenant,
                    "branch": { "id": "1", "name": "Main Branch", "code": "MAIN" },
                    "fiscalYear": "2083/84",
                    "billingDate": "2026-08-01",
                    "paymentDate": "2026-08-01",
                    "periodEnd": "2027-07-15",
                    "paymentMethod": "CASH",
                    "status": "PAID",
                    "totalAmount": 100.0,
                    "isRepaired": true,
                    "repairedAt": "2026-08-02T10:00:00Z",
                    "repairedReason": "Corrected fee",
                    "correctedBy": "p5admin@loadboard.test",
                    "lastCorrection": { "reason": "Corrected fee" },
                    "vehicle": { "id": "V1", "vehicleNumber": "NA-1-KHA-1001", "vehicleType": "Bus" },
                    "items": [{ "feeHeadId": "1", "title": "Membership", "amount": 100.0 }]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(102),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.10",
                    "sanghBranch": tenant,
                    "branch": { "id": "1", "name": "Main Branch", "code": "MAIN" },
                    "fiscalYear": "2083/84",
                    "billingDate": "2026-08-03",
                    "paymentDate": "2026-08-03",
                    "periodEnd": "2027-07-15",
                    "paymentMethod": "CASH",
                    "status": "CANCELLED",
                    "totalAmount": 5000.0,
                    "vehicle": { "id": "V2", "vehicleNumber": "NA-1-KHA-1002", "vehicleType": "Tipper" },
                    "items": [{ "feeHeadId": "1", "title": "Membership", "amount": 5000.0 }]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        // Vehicles: V1 (billed + blacklisted without operationalMetadata.blacklistedAt), V2 (billed + displaced),
        // V3 (non-member blacklisted), V4 (never-billed Bus)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(201),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V1",
                    "VehicleNumber": "NA-1-KHA-1001",
                    "VehicleType": "Bus",
                    "SanghBranch": tenant,
                    "Registration": { "Status": "ACTIVE" },
                    "isBlacklisted": true,
                    "updatedAt": "2026-08-05T12:00:00Z",
                    "updatedBy": "auditor@loadboard.test",
                    "Owners": [{ "Name": "Owner One", "Phone": "9800000001", "SanghBranch": tenant }]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(202),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V2",
                    "VehicleNumber": "NA-1-KHA-1002",
                    "VehicleType": "Tipper",
                    "SanghBranch": tenant,
                    "Registration": { "Status": "ACTIVE" },
                    "operationalMetadata": { "isDisplaced": true, "displacedReason": "Sold" },
                    "Owners": [{ "Name": "Owner Two", "Phone": "9800000002", "SanghBranch": tenant }]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(203),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V3",
                    "VehicleNumber": "NA-1-KHA-1003",
                    "VehicleType": "Truck",
                    "SanghBranch": tenant,
                    "Registration": { "Status": "ACTIVE" },
                    "isBlacklisted": true,
                    "operationalMetadata": { "isBlacklisted": true, "blacklistedReason": "Unpaid" },
                    "Owners": [{ "Name": "Non Member BL", "Phone": "9800000003", "SanghBranch": tenant }]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(204),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V4",
                    "VehicleNumber": "NA-1-KHA-1004",
                    "VehicleType": "Bus",
                    "SanghBranch": tenant,
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Unbilled Bus Owner", "Phone": "9800000004", "SanghBranch": tenant }]
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        // History entry for a deleted blacklisted vehicle V_DEL AND duplicate tag for V3 (must not double-count V3)
        db_state.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(301),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(json!({
                    "vehicleUid": "uid-v3",
                    "currentVehicleId": "V3",
                    "currentVehicleNumber": "NA-1-KHA-1003",
                    "currentTags": ["blacklisted"],
                    "head": { "reason": "Dup live", "timestamp": "2026-08-06T00:00:00Z", "changedBy": "sys" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );
        db_state.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(302),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(json!({
                    "vehicleUid": "uid-del",
                    "currentVehicleId": "V_DEL",
                    "currentVehicleNumber": "NA-1-KHA-9999",
                    "currentTags": ["blacklisted"],
                    "head": { "reason": "Deleted BL", "timestamp": "2026-08-07T00:00:00Z", "changedBy": "admin@lb" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.into()),
            },
        );

        let (s_data, _db_arc) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db_runtime(&s_data.db).await;
            cache.ensure_reports_fresh();
        }
        let _ = crate::permissions::hydrate_role_policies(&s_data).await;

        let tok = crate::auth::create_jwt_with_tenant_context(
            "p5admin@loadboard.test",
            &Roles::Admin,
            Some(10),
            Some("Admin".into()),
            Some("loadboard-sthaniya".into()),
            Some(tenant.into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new().app_data(s_data).service(
                web::scope("/api/v1")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                        Roles::Operator,
                        Roles::SuperAdmin,
                    ]))
                    .route("/bills/list", web::get().to(bills_list_handler))
                    .route("/members/counts", web::get().to(members_counts_handler))
                    .route("/members/list", web::get().to(members_list_handler))
                    .route(
                        "/vehicles/compliance/arrears",
                        web::get().to(vehicles_compliance_arrears_handler),
                    ),
            ),
        )
        .await;

        // #1 + #3: bills/list natural sort (MAIN.2 < MAIN.10) and repaired metadata
        let r_nat = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?sortBy=receiptNumber&sortDir=asc")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(r_nat.status(), StatusCode::OK);
        let b_nat: Value = actix_test::read_body_json(r_nat).await;
        assert_eq!(b_nat["rows"][0]["receiptNumber"], "MAIN.2");
        assert_eq!(b_nat["rows"][0]["isRepaired"], true);
        assert_eq!(b_nat["rows"][0]["repairedReason"], "Corrected fee");
        assert_eq!(b_nat["rows"][0]["correctedBy"], "p5admin@loadboard.test");
        assert_eq!(b_nat["rows"][1]["receiptNumber"], "MAIN.10");

        // #3: totalAmount asc puts CANCELLED (effective 0.0) before PAID (100.0)
        let r_amt = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?sortBy=totalAmount&sortDir=asc")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        let b_amt: Value = actix_test::read_body_json(r_amt).await;
        assert_eq!(b_amt["rows"][0]["receiptNumber"], "MAIN.10");
        assert_eq!(b_amt["rows"][1]["receiptNumber"], "MAIN.2");

        // #6, #16, #19, #58: counts == list totals, billingStatus/isActive, blacklist metadata fallback
        let r_cnt = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/counts?fiscalYear=2083-2084")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        let b_cnt: Value = actix_test::read_body_json(r_cnt).await;

        let r_disp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=displaced&fiscalYear=2083-2084")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        let b_disp: Value = actix_test::read_body_json(r_disp).await;
        assert_eq!(b_cnt["counts"]["displaced"], b_disp["total"]);

        let r_bl = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/list?tab=all_blacklisted&fiscalYear=2083-2084")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        let b_bl: Value = actix_test::read_body_json(r_bl).await;
        assert_eq!(b_cnt["counts"]["allBlacklisted"], b_bl["total"]);
        assert_eq!(b_bl["total"], json!(3), "V1 (member) + V3 (live non-member, deduped) + V_DEL (deleted): {b_bl}");
        let v1_row = b_bl["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["vehicleId"] == "V1")
            .unwrap();
        assert_eq!(v1_row["status"], "BLACKLISTED");
        assert_eq!(v1_row["billingStatus"], "ACTIVE");
        assert_eq!(v1_row["isActive"], true);
        assert_eq!(v1_row["blacklistedAt"], "2026-08-05T12:00:00Z");
        assert_eq!(v1_row["blacklistedBy"], "auditor@loadboard.test");

        // #36 & #39: view=membership excludes unbilled V4; vehicleTypes filters multi-value
        let r_mem = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=membership&vehicleTypes=Bus,Tipper")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        let b_mem: Value = actix_test::read_body_json(r_mem).await;
        assert_eq!(b_mem["total"], json!(1), "only billed non-cancelled V1 (Bus) should match: {b_mem}");
        assert_eq!(b_mem["rows"][0]["vehicleId"], "V1");
    }

    #[actix_web::test]
    async fn test_be26_arrears_embossed_plates_phone_date_filters_and_never_billed() {
        use crate::access::test_helpers::MockDbState;
        use crate::middleware::AuthMiddleware;
        use actix_web::{http::StatusCode, test as actix_test, web, App};

        let mut db_state = MockDbState::default();
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Embossed plate, with phone, MEMBERSHIP bill on 2026-10-10
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9601),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "EMB-1",
                    "VehicleNumber": "State-1-H1-HH-3434",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Embossed Owner", "Phone": "9841234567" }],
                    "Compliance": { "Insurance": { "ExpiryAd": "2026-01-15" } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Embossed plate, without phone, GENERAL bill ONLY (excluded from membership, excluded from neverBilled)
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9602),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "GEN-2",
                    "VehicleNumber": "State-4-E-AA-5699",
                    "VehicleType": "Bus",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "General Only Owner" }],
                    "Compliance": { "Insurance": { "ExpiryAd": "2026-06-15" } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        // Truly never-billed vehicle
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(9603),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "NEV-3",
                    "VehicleNumber": "NA-6-KHA-5702",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Never Billed Owner", "Phone": "9801112223" }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(9701),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.9701",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "billingDate": "2026-10-10",
                    "periodStart": "2026-10-10",
                    "periodEnd": "2026-11-10",
                    "total": 1000.0,
                    "vehicle": { "id": "EMB-1", "vehicleNumber": "State-1-H1-HH-3434" },
                    "items": [{ "feeHeadId": "1", "amount": 1000.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(9702),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.9702",
                    "billingType": "GENERAL",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "billingDate": "2026-10-12",
                    "periodStart": "2026-10-12",
                    "periodEnd": "2027-07-16",
                    "total": 500.0,
                    "vehicle": { "id": "GEN-2", "vehicleNumber": "State-4-E-AA-5699" },
                    "items": [{ "feeHeadId": "2", "amount": 500.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, _db_guard) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        let app = actix_test::init_service(
            App::new().app_data(s_data).service(
                web::scope("/api/v1/vehicles")
                    .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                    .route("/compliance/arrears", web::get().to(vehicles_compliance_arrears_handler)),
            ),
        )
        .await;
        let tok = crate::auth::create_jwt_with_context(
            "admin@lb.test",
            &Roles::Admin,
            Some(1),
            Some("Admin".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        // 1. Embossed plate appears in view=membership; GENERAL-only vehicle does NOT
        let mem_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=membership&hydrateCompliance=false")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(mem_resp.status(), StatusCode::OK);
        let mem_body: Value = actix_test::read_body_json(mem_resp).await;
        assert_eq!(mem_body["total"], 1);
        assert_eq!(mem_body["rows"][0]["vehicleNumber"], "State-1-H1-HH-3434");

        // 2. view=neverBilled excludes GENERAL-only vehicle GEN-2 and returns only NEV-3
        let never_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/vehicles/compliance/arrears?view=neverBilled&hydrateCompliance=false")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        let never_body: Value = actix_test::read_body_json(never_resp).await;
        assert_eq!(never_body["total"], 1);
        assert_eq!(never_body["rows"][0]["vehicleNumber"], "NA-6-KHA-5702");

        // 3. phoneFilter=with_phone and without_phone filter properly
        let with_phone: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/compliance/arrears?view=insurance&phoneFilter=with_phone&hydrateCompliance=false")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(with_phone["total"], 2);
        let without_phone: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/compliance/arrears?view=insurance&phoneFilter=without_phone&hydrateCompliance=false")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(without_phone["total"], 1);
        assert_eq!(without_phone["rows"][0]["vehicleNumber"], "State-4-E-AA-5699");

        // 4. dateFrom / dateTo filter properly on document expiry dates
        let date_filt: Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/vehicles/compliance/arrears?view=insurance&dateFrom=2026-01-01&dateTo=2026-03-01&hydrateCompliance=false")
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(date_filt["total"], 1);
        assert_eq!(date_filt["rows"][0]["vehicleNumber"], "State-1-H1-HH-3434");
    }
}