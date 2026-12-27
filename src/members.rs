use crate::dashboard_statistics::{
    current_date, get_cached_db_vehicles, DashboardQuery, DashboardQueryKey,
};
use crate::http_cache::{
    bytes_response_with_cache_control_req, format_etag_stack, hash_etag_parts,
    if_none_match_matches, query_fingerprint_hash, tenant_ctx_hash, with_scratch_buf,
    CachedHttpBytes, ShardedBytesCache, SingleFlight,
};
use crate::resource::ResourceName;
use crate::views::MemberRowDto;
use crate::ServerData;
use actix_web::{
    web::{self, Bytes},
    HttpRequest, HttpResponse,
};
pub use narayani_analytics::members::*;
use narayani_core::TenantContext;
use narayani_date::{Date, FiscalYearDateRange};
use parking_lot::RwLock as ParkingRwLock;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::cell::RefCell;
use std::sync::{Arc, OnceLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardMemberRows {
    pub fiscal_year: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fiscal_year_range: Option<FiscalYearDateRange>,
    pub total_users: Vec<MemberRowDto>,
    pub total_active_users: Vec<MemberRowDto>,
    pub new_users: Vec<MemberRowDto>,
    pub displaced_users: Vec<MemberRowDto>,
    pub inactive_year: Vec<MemberRowDto>,
    pub total_inactive_users: Vec<MemberRowDto>,
    pub date: Date,
}

#[derive(Clone, Copy)]
enum MemberBucketKind {
    Total,
    Active,
    New,
    Displaced,
    Inactive,
}

const MEMBERS_RESOURCES: &[ResourceName] = &[
    ResourceName::SettingResource,
    ResourceName::BillingRuleResource,
    ResourceName::BillResource,
    ResourceName::VehicleResource,
    ResourceName::MemberResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::VehicleCategoryResource,
    ResourceName::BranchResource,
];

#[inline]
fn worker_local_cache_disabled() -> bool {
    std::env::var_os("DISABLE_WORKER_LOCAL_CACHE").is_some_and(|v| v == "1")
}

async fn ensure_members_ready_and_snapshot(
    req: &HttpRequest,
    s_data: &Arc<ServerData>,
    requested_sangh: Option<&str>,
) -> (u64, Arc<narayani_storage::DerivedReadIndexes>, u64, TenantContext) {
    let (
        buckets_missing,
        reports_dirty,
        backfill_needed,
        instance_id,
        derived,
        assign_ver,
        tenant_ctx,
    ) = {
        let cache = s_data.cache.read().await;
        let buckets_missing = MEMBERS_RESOURCES.iter().any(|&res| {
            let empty_in_cache = cache.read_all(res).map(|v| v.is_empty()).unwrap_or(true);
            !cache.is_fully_loaded(res) && empty_in_cache
        });
        let reports_dirty = cache.is_reports_dirty();
        let backfill_needed = !crate::views::is_member_number_backfill_up_to_date(&cache);
        let instance_id = cache.instance_id();
        let derived = cache.derived_snapshot();
        let assign_ver = cache.member_number_assignments_version();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            req,
            &cache,
            requested_sangh,
        );
        (
            buckets_missing,
            reports_dirty,
            backfill_needed,
            instance_id,
            derived,
            assign_ver,
            tenant_ctx,
        )
    };

    if !buckets_missing && !reports_dirty && !backfill_needed {
        return (instance_id, derived, assign_ver, tenant_ctx);
    }

    if buckets_missing {
        crate::views::ensure_cache_buckets_loaded(s_data, MEMBERS_RESOURCES).await;
    }
    if buckets_missing || reports_dirty {
        crate::views::ensure_reports_fresh_if_needed(s_data).await;
    }
    if buckets_missing || reports_dirty || backfill_needed {
        crate::views::ensure_all_billed_member_numbers_assigned(s_data).await;
    }

    let cache = s_data.cache.read().await;
    let instance_id = cache.instance_id();
    let derived = cache.derived_snapshot();
    let assign_ver = cache.member_number_assignments_version();
    let tenant_ctx =
        crate::actions::resolve_request_tenant_context_from_cache(req, &cache, requested_sangh);
    (instance_id, derived, assign_ver, tenant_ctx)
}

async fn load_enrichment_context_fast(
    query: &DashboardQuery,
    s_data: &Arc<ServerData>,
    tenant_ctx: &TenantContext,
) -> crate::views::MemberEnrichmentContext {
    let db_vehicles = get_cached_db_vehicles(s_data).await;
    crate::views::prepare_member_enrichment_context(
        s_data,
        query,
        &db_vehicles,
        tenant_ctx,
        None,
    )
    .await
}

fn member_source_key(res: &crate::resource::DatabaseResource) -> (i32, String, String) {
    let id = res.id.unwrap_or(0);
    let inner = res.inner_content.as_ref();
    let vid = inner
        .and_then(|v| {
            narayani_core::extract_string_or_int(v.get("VehicleId"))
                .or_else(|| narayani_core::extract_string_or_int(v.get("vehicleId")))
        })
        .unwrap_or_default();
    let vnum = inner
        .and_then(|v| {
            v.get("VehicleNumber")
                .or_else(|| v.get("vehicleNumber"))
                .or_else(|| v.get("NormalizedVehicleNumber"))
                .and_then(serde_json::Value::as_str)
        })
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    (id, vid, vnum)
}

type DashboardMemberRowsCacheKey = (
    u64,
    TenantContext,
    DashboardQueryKey,
    (i32, i32, i32),
    usize,
    u64,
    u64,
);
static DASHBOARD_MEMBER_ROWS_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<DashboardMemberRowsCacheKey, Arc<DashboardMemberRows>>>,
> = OnceLock::new();

#[inline]
fn member_rows_cache_key(
    instance_id: u64,
    derived: &narayani_storage::DerivedReadIndexes,
    assign_ver: u64,
    tenant_ctx: &TenantContext,
    query: &DashboardQuery,
    today: narayani_date::Date,
    db_vehicles_len: usize,
) -> DashboardMemberRowsCacheKey {
    let ver_hash = derived.resources_version_hash(MEMBERS_RESOURCES);
    (
        instance_id,
        tenant_ctx.clone(),
        DashboardQueryKey::from_query(query),
        (today.date.year, today.date.month, today.date.day),
        db_vehicles_len,
        ver_hash,
        assign_ver,
    )
}

fn try_get_cached_member_rows(key: &DashboardMemberRowsCacheKey) -> Option<Arc<DashboardMemberRows>> {
    if !worker_local_cache_disabled() {
        thread_local! {
            static WORKER_LOCAL_MEMBER_ROWS: RefCell<Option<(DashboardMemberRowsCacheKey, Arc<DashboardMemberRows>)>> = const { RefCell::new(None) };
        }
        let local_hit = WORKER_LOCAL_MEMBER_ROWS.with(|cell| {
            cell.borrow()
                .as_ref()
                .filter(|(k, _)| k == key)
                .map(|(_, v)| Arc::clone(v))
        });
        if let Some(hit) = local_hit {
            return Some(hit);
        }
        let lock = DASHBOARD_MEMBER_ROWS_CACHE
            .get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
        if let Some(hit) = lock.read().get(key).cloned() {
            WORKER_LOCAL_MEMBER_ROWS.with(|cell| {
                *cell.borrow_mut() = Some((key.clone(), Arc::clone(&hit)));
            });
            return Some(hit);
        }
        return None;
    }
    let lock =
        DASHBOARD_MEMBER_ROWS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    lock.read().get(key).cloned()
}

async fn load_members_for_query_prepared(
    query: &DashboardQuery,
    s_data: &Arc<ServerData>,
    instance_id: u64,
    derived: &narayani_storage::DerivedReadIndexes,
    assign_ver: u64,
    tenant_ctx: &TenantContext,
) -> Arc<DashboardMemberRows> {
    let db_vehicles = get_cached_db_vehicles(s_data).await;
    let today = current_date();
    let key = member_rows_cache_key(
        instance_id,
        derived,
        assign_ver,
        tenant_ctx,
        query,
        today,
        db_vehicles.len(),
    );
    if let Some(hit) = try_get_cached_member_rows(&key) {
        return hit;
    }

    let ctx = crate::views::prepare_member_enrichment_context(
        s_data,
        query,
        &db_vehicles,
        tenant_ctx,
        None,
    )
    .await;
    let mut combined_sources: Vec<crate::resource::DatabaseResource> =
        Vec::with_capacity(ctx.total_users.len() + ctx.scoped_displaced.len());
    let mut key_to_idx: FxHashMap<(i32, String, String), usize> =
        FxHashMap::with_capacity_and_hasher(
            ctx.total_users.len() + ctx.scoped_displaced.len(),
            Default::default(),
        );

    for src in &ctx.total_users {
        let skey = member_source_key(src);
        let idx = combined_sources.len();
        key_to_idx.entry(skey).or_insert(idx);
        combined_sources.push(src.clone());
    }
    for src in &ctx.scoped_displaced {
        let skey = member_source_key(src);
        if let std::collections::hash_map::Entry::Vacant(e) = key_to_idx.entry(skey) {
            let idx = combined_sources.len();
            e.insert(idx);
            combined_sources.push(src.clone());
        }
    }

    let combined_rows =
        crate::views::materialize_member_rows(s_data, &ctx, &combined_sources, false).await;

    let project_bucket = |bucket: &[crate::resource::DatabaseResource]| -> Vec<MemberRowDto> {
        let mut out = Vec::with_capacity(bucket.len());
        for src in bucket {
            if let Some(&idx) = key_to_idx.get(&member_source_key(src)) {
                if let Some(row) = combined_rows.get(idx) {
                    out.push(row.clone());
                }
            }
        }
        out
    };

    let total_users = if combined_rows.len() >= ctx.total_users.len()
        && ctx.total_users.len() == combined_sources.len()
    {
        combined_rows.clone()
    } else {
        project_bucket(&ctx.total_users)
    };
    let total_active_users = project_bucket(&ctx.total_active_users);
    let new_users = project_bucket(&ctx.new_users);
    let displaced_users = project_bucket(&ctx.scoped_displaced);
    let inactive_year = project_bucket(&ctx.inactive_year);
    let total_inactive_users = inactive_year.clone();

    let arc = Arc::new(DashboardMemberRows {
        fiscal_year: ctx.buckets.fiscal_year.clone(),
        fiscal_year_range: ctx.buckets.fiscal_year_range.clone(),
        total_users,
        total_active_users,
        new_users,
        displaced_users,
        inactive_year,
        total_inactive_users,
        date: ctx.buckets.date.clone(),
    });
    let lock =
        DASHBOARD_MEMBER_ROWS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    {
        let mut guard = lock.write();
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&arc));
    }
    arc
}

fn normalize_path_fy(path: web::Path<String>) -> Option<String> {
    let raw = path.into_inner();
    let trimmed = raw.trim().trim_matches('/').trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct MemberPaginationQuery {
    pub page: Option<usize>,
    #[serde(alias = "page_size")]
    pub page_size: Option<usize>,
}

// 512 MB total -> 16 MB per shard (fixes silent drop of > 2 MB /api/v1/members payloads!)
static MEMBERS_BYTES_CACHE: OnceLock<ShardedBytesCache<(u64, &'static str, u64)>> =
    OnceLock::new();
static MEMBERS_SF: OnceLock<
    SingleFlight<(u64, &'static str, u64), (CachedHttpBytes, Option<Bytes>)>,
> = OnceLock::new();

#[inline]
fn members_bytes_cache() -> &'static ShardedBytesCache<(u64, &'static str, u64)> {
    MEMBERS_BYTES_CACHE.get_or_init(|| ShardedBytesCache::new(512, 512 * 1024 * 1024))
}

#[inline]
fn members_sf() -> &'static SingleFlight<(u64, &'static str, u64), (CachedHttpBytes, Option<Bytes>)> {
    MEMBERS_SF.get_or_init(SingleFlight::new)
}

#[inline]
fn compute_members_etag_and_canon(
    derived: &narayani_storage::DerivedReadIndexes,
    assign_ver: u64,
    tenant_ctx: &TenantContext,
    req: &HttpRequest,
    requested_fy: &str,
    tag_prefix: &[u8],
) -> (u64, [u8; 20], SmallVec<[u8; 256]>) {
    let ver_hash = derived.resources_version_hash(MEMBERS_RESOURCES);
    let today = current_date();
    let t_hash = tenant_ctx_hash(tenant_ctx);
    let q_hash = query_fingerprint_hash(req);

    let ver_b = ver_hash.to_le_bytes();
    let assign_b = assign_ver.to_le_bytes();
    let y_b = (today.date.year as i32).to_le_bytes();
    let m_b = today.date.month.to_le_bytes();
    let d_b = today.date.day.to_le_bytes();
    let t_b = t_hash.to_le_bytes();
    let q_b = q_hash.to_le_bytes();

    let etag_hash = hash_etag_parts(&[
        tag_prefix,
        &ver_b,
        &assign_b,
        &y_b,
        &m_b,
        &d_b,
        &t_b,
        &q_b,
        requested_fy.as_bytes(),
    ]);
    let mut stack = [0u8; 20];
    let _ = format_etag_stack(etag_hash, &mut stack);

    let mut canon = SmallVec::<[u8; 256]>::new();
    canon.extend_from_slice(tag_prefix);
    canon.push(b'|');
    canon.extend_from_slice(&ver_b);
    canon.extend_from_slice(&assign_b);
    canon.extend_from_slice(&y_b);
    canon.extend_from_slice(&m_b);
    canon.extend_from_slice(&d_b);
    canon.push(if tenant_ctx.is_unrestricted_all_branches() { 1 } else { 0 });
    canon.extend_from_slice(tenant_ctx.rls_is_super_admin_flag().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(tenant_ctx.rls_sangh_branch_setting().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(req.query_string().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(requested_fy.as_bytes());

    (etag_hash, stack, canon)
}

async fn respond_member_list(
    query: &DashboardQuery,
    req: &HttpRequest,
    s_data: &Arc<ServerData>,
    kind: MemberBucketKind,
) -> HttpResponse {
    let (instance_id, derived, assign_ver, tenant_ctx) =
        ensure_members_ready_and_snapshot(req, s_data, query.requested_sangh_branch()).await;

    let (etag_hash, etag_stack, canon) = compute_members_etag_and_canon(
        &derived,
        assign_ver,
        &tenant_ctx,
        req,
        query.requested_fiscal_year().unwrap_or(""),
        b"members/bucket/v3",
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(req, etag_str) {
        return bytes_response_with_cache_control_req(
            req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }

    let route_tag = match kind {
        MemberBucketKind::Total => "members/total",
        MemberBucketKind::Active => "members/active",
        MemberBucketKind::New => "members/new",
        MemberBucketKind::Displaced => "members/displaced",
        MemberBucketKind::Inactive => "members/inactive",
    };
    let cache_key = (instance_id, route_tag, etag_hash);
    if let Some((hit, gz)) = members_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let page_q = web::Query::<MemberPaginationQuery>::from_query(req.query_string())
        .map(|q| q.into_inner())
        .unwrap_or_default();
    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let query_owned = query.clone();
    let s_data_c = Arc::clone(s_data);
    let derived_c = Arc::clone(&derived);
    let tenant_c = tenant_ctx.clone();

    let (entry, gz) = members_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = members_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            if page_q.page.is_some() || page_q.page_size.is_some() {
                let page = page_q.page.unwrap_or(1).max(1);
                let page_size = page_q.page_size.unwrap_or(50).clamp(1, 500);
                // Fast check if full materialized rows are already cached in DASHBOARD_MEMBER_ROWS_CACHE
                if let Some(db_vehicles) =
                    crate::dashboard_statistics::try_get_cached_db_vehicles(&s_data_c)
                {
                    let rkey = member_rows_cache_key(
                        instance_id,
                        &derived_c,
                        assign_ver,
                        &tenant_c,
                        &query_owned,
                        current_date(),
                        db_vehicles.len(),
                    );
                    if let Some(members) = try_get_cached_member_rows(&rkey) {
                        let all_rows = match kind {
                            MemberBucketKind::Total => &members.total_users,
                            MemberBucketKind::Active => &members.total_active_users,
                            MemberBucketKind::New => &members.new_users,
                            MemberBucketKind::Displaced => &members.displaced_users,
                            MemberBucketKind::Inactive => &members.inactive_year,
                        };
                        let total = all_rows.len();
                        let offset = (page - 1).saturating_mul(page_size).min(total);
                        let end = offset.saturating_add(page_size).min(total);
                        let bytes = with_scratch_buf(|buf| {
                            let _ = serde_json::to_writer(&mut *buf, &all_rows[offset..end]);
                            Bytes::copy_from_slice(buf)
                        });
                        return members_bytes_cache().insert_bytes_verified(
                            cache_key,
                            canon_bytes,
                            etag_owned,
                            bytes,
                            end - offset,
                        );
                    }
                }
                let ctx = load_enrichment_context_fast(&query_owned, &s_data_c, &tenant_c).await;
                let sources = match kind {
                    MemberBucketKind::Total => &ctx.total_users,
                    MemberBucketKind::Active => &ctx.total_active_users,
                    MemberBucketKind::New => &ctx.new_users,
                    MemberBucketKind::Displaced => &ctx.scoped_displaced,
                    MemberBucketKind::Inactive => &ctx.inactive_year,
                };
                let total = sources.len();
                let offset = (page - 1).saturating_mul(page_size).min(total);
                let end = offset.saturating_add(page_size).min(total);
                let slice = &sources[offset..end];
                let rows =
                    crate::views::materialize_member_rows(&s_data_c, &ctx, slice, false).await;
                let bytes = with_scratch_buf(|buf| {
                    let _ = serde_json::to_writer(&mut *buf, &rows);
                    Bytes::copy_from_slice(buf)
                });
                return members_bytes_cache().insert_bytes_verified(
                    cache_key,
                    canon_bytes,
                    etag_owned,
                    bytes,
                    rows.len(),
                );
            }

            let members = load_members_for_query_prepared(
                &query_owned,
                &s_data_c,
                instance_id,
                &derived_c,
                assign_ver,
                &tenant_c,
            )
            .await;
            let rows = match kind {
                MemberBucketKind::Total => &members.total_users,
                MemberBucketKind::Active => &members.total_active_users,
                MemberBucketKind::New => &members.new_users,
                MemberBucketKind::Displaced => &members.displaced_users,
                MemberBucketKind::Inactive => &members.inactive_year,
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, rows);
                Bytes::copy_from_slice(buf)
            });
            members_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                rows.len(),
            )
        })
        .await;

    bytes_response_with_cache_control_req(
        req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

async fn respond_members_all(
    query: DashboardQuery,
    req: HttpRequest,
    s_data: Arc<ServerData>,
) -> HttpResponse {
    let (instance_id, derived, assign_ver, tenant_ctx) =
        ensure_members_ready_and_snapshot(&req, &s_data, query.requested_sangh_branch()).await;

    let (etag_hash, etag_stack, canon) = compute_members_etag_and_canon(
        &derived,
        assign_ver,
        &tenant_ctx,
        &req,
        query.requested_fiscal_year().unwrap_or(""),
        b"members/all/v3",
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

    let cache_key = (instance_id, "members/all", etag_hash);
    if let Some((hit, gz)) = members_bytes_cache().get_verified(&cache_key, &canon) {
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
    let (entry, gz) = members_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = members_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let members = load_members_for_query_prepared(
                &query,
                &s_data,
                instance_id,
                &derived,
                assign_ver,
                &tenant_ctx,
            )
            .await;
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &*members);
                Bytes::copy_from_slice(buf)
            });
            members_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                members.total_users.len(),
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

pub async fn get_members(
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_members_all(query.into_inner(), req, Arc::clone(&s_data)).await
}

pub async fn get_members_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let effective = query.into_inner().with_path_fiscal_year(normalize_path_fy(path));
    respond_members_all(effective, req, Arc::clone(&s_data)).await
}

pub async fn get_total_users(
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_member_list(&query.into_inner(), &req, &s_data, MemberBucketKind::Total).await
}

pub async fn get_total_users_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let effective = query.into_inner().with_path_fiscal_year(normalize_path_fy(path));
    respond_member_list(&effective, &req, &s_data, MemberBucketKind::Total).await
}

pub async fn get_total_active_users(
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_member_list(&query.into_inner(), &req, &s_data, MemberBucketKind::Active).await
}

pub async fn get_total_active_users_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let effective = query.into_inner().with_path_fiscal_year(normalize_path_fy(path));
    respond_member_list(&effective, &req, &s_data, MemberBucketKind::Active).await
}

pub async fn get_new_users(
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_member_list(&query.into_inner(), &req, &s_data, MemberBucketKind::New).await
}

pub async fn get_new_users_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let effective = query.into_inner().with_path_fiscal_year(normalize_path_fy(path));
    respond_member_list(&effective, &req, &s_data, MemberBucketKind::New).await
}

pub async fn get_displaced_users(
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_member_list(&query.into_inner(), &req, &s_data, MemberBucketKind::Displaced).await
}

pub async fn get_displaced_users_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let effective = query.into_inner().with_path_fiscal_year(normalize_path_fy(path));
    respond_member_list(&effective, &req, &s_data, MemberBucketKind::Displaced).await
}

pub async fn get_inactive_year(
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_member_list(&query.into_inner(), &req, &s_data, MemberBucketKind::Inactive).await
}

pub async fn get_inactive_year_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let effective = query.into_inner().with_path_fiscal_year(normalize_path_fy(path));
    respond_member_list(&effective, &req, &s_data, MemberBucketKind::Inactive).await
}

pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("", web::get().to(get_members))
        .route("/counts", web::get().to(crate::views::members_counts_handler))
        .route("/list", web::get().to(crate::views::members_list_handler))
        .route("/total_users", web::get().to(get_total_users))
        .route("/total_users/{fiscal_year:.*}", web::get().to(get_total_users_by_fy))
        .route("/total", web::get().to(get_total_users))
        .route("/total/{fiscal_year:.*}", web::get().to(get_total_users_by_fy))
        .route("/total_active_users", web::get().to(get_total_active_users))
        .route(
            "/total_active_users/{fiscal_year:.*}",
            web::get().to(get_total_active_users_by_fy),
        )
        .route("/active", web::get().to(get_total_active_users))
        .route("/active/{fiscal_year:.*}", web::get().to(get_total_active_users_by_fy))
        .route("/new_users", web::get().to(get_new_users))
        .route("/new_users/{fiscal_year:.*}", web::get().to(get_new_users_by_fy))
        .route("/new", web::get().to(get_new_users))
        .route("/new/{fiscal_year:.*}", web::get().to(get_new_users_by_fy))
        .route("/displaced_users", web::get().to(get_displaced_users))
        .route(
            "/displaced_users/{fiscal_year:.*}",
            web::get().to(get_displaced_users_by_fy),
        )
        .route("/displaced", web::get().to(get_displaced_users))
        .route("/displaced/{fiscal_year:.*}", web::get().to(get_displaced_users_by_fy))
        .route("/inactive_year", web::get().to(get_inactive_year))
        .route("/inactive_year/{fiscal_year:.*}", web::get().to(get_inactive_year_by_fy))
        .route("/total_inactive_users", web::get().to(get_inactive_year))
        .route(
            "/total_inactive_users/{fiscal_year:.*}",
            web::get().to(get_inactive_year_by_fy),
        )
        .route("/inactive", web::get().to(get_inactive_year))
        .route("/inactive/{fiscal_year:.*}", web::get().to(get_inactive_year_by_fy))
        .route("/{fiscal_year:.*}", web::get().to(get_members_by_fy));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::Cache;
    use crate::dashboard_statistics::compute_statistics;
    use crate::resource::{DatabaseResource, ResourceName};
    use narayani_date::{Date, DateParams};
    use actix_web::{http::StatusCode, test as actix_test, App};
    use serde_json::json;

    fn make_vehicle(
        db_id: i32,
        vehicle_id: i64,
        number: &str,
        created_time: Option<&str>,
    ) -> DatabaseResource {
        DatabaseResource {
            id: Some(db_id),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": vehicle_id,
                "VehicleNumber": number,
                "NormalizedVehicleNumber": number,
                "VehicleType": "Container",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Test Owner", "Phone": "9800000000" }]
            })),
            external_content: created_time.map(|ct| json!({ "createdTime": ct })),
            sangh_branch: None,
        }
    }

    fn make_bill(
        db_id: i32,
        v_id: &str,
        v_num: &str,
        fiscal_year_id: &str,
        period_start: Option<&str>,
        status: Option<&str>,
    ) -> DatabaseResource {
        let mut inner = json!({
            "items": [{ "title": "Membership", "amount": 1000, "feeHeadId": "3" }],
            "total": 1000,
            "vehicle": { "id": v_id, "vehicleNumber": v_num },
            "billingDate": "2026-11-16",
            "fiscalYearId": fiscal_year_id
        });
        if let Some(ps) = period_start {
            inner["periodStart"] = json!(ps);
        }
        if let Some(st) = status {
            inner["status"] = json!(st);
        }
        DatabaseResource {
            id: Some(db_id),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(inner),
            external_content: None,
            sangh_branch: None,
        }
    }

    fn make_member(
        db_id: i32,
        v_id: &str,
        v_num: &str,
        is_displaced: bool,
        status: &str,
        created_time: Option<&str>,
    ) -> DatabaseResource {
        DatabaseResource {
            id: Some(db_id),
            resource_name: Some(ResourceName::MemberResource),
            inner_content: Some(json!({
                "vehicleId": v_id,
                "vehicleNumber": v_num,
                "isDisplaced": is_displaced,
                "status": status
            })),
            external_content: created_time.map(|ct| json!({ "createdTime": ct })),
            sangh_branch: None,
        }
    }

    fn build_sample_cache() -> Cache {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::SettingResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "fiscal-year-management",
                    "fiscalYears": [
                        {
                            "id": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                            "code": "2082/83",
                            "name": "2082/83",
                            "status": "ACTIVE",
                            "startDate": "2025-07-17",
                            "endDate": "2026-07-16"
                        }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 101: billed in 2081/82 AND 2083/84 -> active, NOT new, NOT inactive
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 101, "BA-01-PA-1001", Some("2026-11-01T00:00:00Z")),
        );
        // Duplicate stale version of Vehicle 101 (no createdTime -> oldest) must be deduplicated
        cache.write(
            ResourceName::VehicleResource,
            10,
            make_vehicle(10, 101, "OLD-BA-1001", None),
        );

        // Vehicle 102: billed ONLY in 2083/84 via UUID + periodStart -> active AND new
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 102, "BA-01-PA-1002", Some("2026-11-02T00:00:00Z")),
        );

        // Vehicle 103: only cancelled bill in 2083/84 -> NON-MEMBER (excluded from total_users & inactive_year)
        cache.write(
            ResourceName::VehicleResource,
            3,
            make_vehicle(3, 103, "BA-01-PA-1003", Some("2026-11-03T00:00:00Z")),
        );

        // Vehicle 104: no bills, latest MemberResource says DISPLACED -> non-member for billing, counted in displaced_users
        cache.write(
            ResourceName::VehicleResource,
            4,
            make_vehicle(4, 104, "BA-01-PA-1004", Some("2026-11-04T00:00:00Z")),
        );

        // Vehicle 105: valid bill ONLY in 2081/82 -> member, inactive in 2083/84
        cache.write(
            ResourceName::VehicleResource,
            5,
            make_vehicle(5, 105, "BA-01-PA-1005", Some("2024-11-05T00:00:00Z")),
        );

        // Bills
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "101", "BA-01-PA-1001", "2081/82", Some("2024-11-01"), None),
        );
        cache.write(
            ResourceName::BillResource,
            6,
            make_bill(6, "105", "BA-01-PA-1005", "2081/82", Some("2024-11-05"), Some("PAID")),
        );
        cache.write(
            ResourceName::BillResource,
            2,
            make_bill(
                2,
                "101",
                "BA-01-PA-1001",
                "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                Some("2026-11-16"),
                Some("PAID"),
            ),
        );
        cache.write(
            ResourceName::BillResource,
            3,
            make_bill(
                3,
                "102",
                "BA-01-PA-1002",
                "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                Some("2026-11-16"),
                Some("PAID"),
            ),
        );
        // External uncached vehicle 999 billed in 2083/84 -> active AND new
        cache.write(
            ResourceName::BillResource,
            4,
            make_bill(4, "999", "NA-09-KHA-9999", "2083/84", Some("2026-11-16"), Some("PAID")),
        );
        // Ignored cancelled bill for Vehicle 103
        cache.write(
            ResourceName::BillResource,
            5,
            make_bill(
                5,
                "103",
                "BA-01-PA-1003",
                "2083/84",
                Some("2026-11-16"),
                Some("CANCELLED"),
            ),
        );

        // MemberResource records
        // Vehicle 104: old ACTIVE, newer DISPLACED -> counted in displaced_users
        cache.write(
            ResourceName::MemberResource,
            1,
            make_member(1, "104", "BA-01-PA-1004", false, "ACTIVE", Some("2026-11-01T00:00:00Z")),
        );
        cache.write(
            ResourceName::MemberResource,
            2,
            make_member(2, "104", "BA-01-PA-1004", true, "DISPLACED", Some("2026-11-10T00:00:00Z")),
        );
        // Vehicle 103: old DISPLACED, newer ACTIVE -> NOT displaced
        cache.write(
            ResourceName::MemberResource,
            3,
            make_member(3, "103", "BA-01-PA-1003", true, "DISPLACED", Some("2026-11-01T00:00:00Z")),
        );
        cache.write(
            ResourceName::MemberResource,
            4,
            make_member(4, "103", "BA-01-PA-1003", false, "ACTIVE", Some("2026-11-12T00:00:00Z")),
        );

        cache
    }

    async fn create_mock_server_data(cache: Cache) -> web::Data<Arc<ServerData>> {
        let (client_io, mut server_io) = tokio::io::duplex(65536);
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = [0u8; 1024];
            let _ = server_io.read(&mut buf).await;
            let _ = server_io
                .write_all(b"R\x00\x00\x00\x08\x00\x00\x00\x00K\x00\x00\x00\x0c\x00\x00\x04\xd2\x12\x34\x56\x78Z\x00\x00\x00\x05I")
                .await;
            let _ = server_io.flush().await;
            while server_io.read(&mut buf).await.unwrap_or(0) > 0 {
                let _ = server_io
                    .write_all(b"E\x00\x00\x00\x12SERROR\x00Mmock\x00\x00Z\x00\x00\x00\x05I")
                    .await;
                let _ = server_io.flush().await;
            }
        });
        let (client, connection) = tokio_postgres::Config::new()
            .connect_raw(client_io, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });

        web::Data::new(Arc::new(ServerData {
            db: Arc::new(crate::db::Database::new(Arc::new(client))),
            tqms_client: Arc::new(crate::tqms_integration::TQMSClient::new().await),
            cache: Arc::new(tokio::sync::RwLock::new(cache)),
        }))
    }

    #[test]
    fn test_compute_members_matches_dashboard_statistics_counts() {
        let cache = build_sample_cache();
        let date: Date = DateParams::from("2026-11-17").into();

        for requested in [None, Some("2082/83"), Some("2083/84"), Some("15f21721-50e8-41af-9596-9d8cdb8d6a16")] {
            let stats = compute_statistics(requested, &cache, &[], date.clone());
            let members = compute_members(requested, &cache, &[], date.clone());

            assert_eq!(members.fiscal_year, stats.fiscal_year);
            assert_eq!(members.total_users.len(), stats.total_users_year);
            assert_eq!(members.total_active_users.len(), stats.total_active_users_year);
            assert_eq!(members.new_users.len(), stats.new_users_year);
            assert_eq!(members.displaced_users.len(), stats.displaced_users_year);
            assert_eq!(members.inactive_year.len(), stats.total_inactive_users_year);
            assert_eq!(members.total_inactive_users, members.inactive_year);

            assert_eq!(members.total_users.len(), 4); // 101, 102, 105, external 999 (excludes cancelled-only 103 & unbilled 104)
            assert_eq!(members.total_active_users.len(), 3); // 101, 102, external 999
            assert_eq!(members.new_users.len(), 2); // 102, external 999
            assert_eq!(members.displaced_users.len(), 1); // 104
            assert_eq!(members.inactive_year.len(), 1); // 105
        }
    }

    #[actix_web::test]
    async fn test_members_routes_return_combined_and_individual_json_arrays() {
        let cache = build_sample_cache();
        let s_data = create_mock_server_data(cache).await;

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(web::scope("/api/v1/members").configure(configure_routes))
                .service(web::scope("/api/v1/dashboard/members").configure(configure_routes)),
        )
        .await;

        // 1. Combined endpoint returns DashboardMemberRows JSON object
        let resp_all = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members?fiscal_year=2083/84")
                .to_request(),
        )
        .await;
        assert_eq!(resp_all.status(), StatusCode::OK);
        let parsed_all: DashboardMemberRows = actix_test::read_body_json(resp_all).await;
        assert_eq!(parsed_all.fiscal_year, "2083/84");
        assert_eq!(parsed_all.total_users.len(), 4);
        assert_eq!(parsed_all.total_active_users.len(), 3);
        assert_eq!(parsed_all.new_users.len(), 2);
        assert_eq!(parsed_all.displaced_users.len(), 1);
        assert_eq!(parsed_all.inactive_year.len(), 1);

        // 2. Each individual array route returns its JSON array (`Vec<MemberRowDto>`)
        for (path, expected_len) in [
            ("/api/v1/members/total_users", 4usize),
            ("/api/v1/members/total_users/2083%2F84", 4),
            ("/api/v1/members/total_active_users", 3),
            ("/api/v1/members/total_active_users?fiscalYear=2083/84", 3),
            ("/api/v1/members/new_users", 2),
            ("/api/v1/members/new_users?fiscalYearId=15f21721-50e8-41af-9596-9d8cdb8d6a16", 2),
            ("/api/v1/members/displaced_users", 1),
            ("/api/v1/members/inactive_year", 1),
            ("/api/v1/dashboard/members/inactive_year?fiscal_year=2083/84", 1),
        ] {
            let resp =
                actix_test::call_service(&app, actix_test::TestRequest::get().uri(path).to_request())
                    .await;
            assert_eq!(resp.status(), StatusCode::OK, "failed route: {}", path);
            let list: Vec<MemberRowDto> = actix_test::read_body_json(resp).await;
            assert_eq!(list.len(), expected_len, "length mismatch for route: {}", path);
        }

        // 3. Past fiscal year without active FY bills shows 2081/82 active vehicles (101 and 105)
        let resp_2081 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members/total_active_users/2081%2F82")
                .to_request(),
        )
        .await;
        assert_eq!(resp_2081.status(), StatusCode::OK);
        let list_2081: Vec<MemberRowDto> = actix_test::read_body_json(resp_2081).await;
        assert_eq!(list_2081.len(), 2);
        let ids_2081: Vec<i32> = list_2081.iter().map(|r| r.id).collect();
        assert!(ids_2081.contains(&1));
        assert!(ids_2081.contains(&5));
    }

    #[test]
    fn test_compute_members_respects_vehicle_management_displaced_tagging() {
        let mut cache = build_sample_cache();
        let write_displaced_setting = |cache: &mut Cache, enabled: bool| {
            cache.write(
                ResourceName::SettingResource,
                99,
                DatabaseResource {
                    id: Some(99),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(json!({
                        "schemaVersion": 1,
                        "vehicleManagement": {
                            "displacedTagging": {
                                "enabled": enabled
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        };

        write_displaced_setting(&mut cache, false);
        let disabled = compute_members(
            Some("2083/84"),
            &cache,
            &[],
            DateParams::from("2026-11-16").into(),
        );
        assert_eq!(disabled.total_active_users.len(), 3);
        assert!(disabled.displaced_users.is_empty());

        write_displaced_setting(&mut cache, true);
        let enabled = compute_members(
            Some("2083/84"),
            &cache,
            &[],
            DateParams::from("2026-11-16").into(),
        );
        assert_eq!(enabled.displaced_users.len(), 1);
    }

    #[actix_web::test]
    async fn test_dashboard_members_excludes_cancelled_only_and_unbilled_and_dedups_via_history() {
        let mut cache = Cache::new();

        // Vehicle 31409 (only CANCELLED bill 258) -> MUST NOT appear in members
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 31409, "Province-3-22-55-KA-256", Some("2026-11-27T00:00:00Z")),
        );
        // Vehicle 35930 (valid bill 215, plus later updated ID/Number linked via VehicleHistoryResource)
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 99999, "Province-5-01-KA-9999", Some("2026-11-27T01:00:00Z")),
        );
        // Unbilled Vehicle -> MUST NOT appear in members
        cache.write(
            ResourceName::VehicleResource,
            3,
            make_vehicle(3, 55555, "BA-01-KA-5555", Some("2026-11-27T02:00:00Z")),
        );

        // User's CANCELLED bill sample (id: 258, vehicle: 31409)
        cache.write(
            ResourceName::BillResource,
            258,
            DatabaseResource {
                id: Some(258),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "total": 1000,
                    "status": "CANCELLED",
                    "vehicle": {
                        "id": "31409",
                        "vehicleNumber": "Province-3-22-55-KA-256"
                    },
                    "fiscalYear": "2082/2083",
                    "billingDate": "2026-11-27",
                    "billingType": "MEMBERSHIP",
                    "auditHistory": [{ "at": "2026-11-27T08:32:00.913Z", "action": "CANCELLED", "reason": "hjkl" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // User's valid bill sample (id: 215, vehicle: 35930 / State-3-G-KK-8211)
        cache.write(
            ResourceName::BillResource,
            215,
            DatabaseResource {
                id: Some(215),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "total": 1000,
                    "vehicle": {
                        "id": "35930",
                        "vehicleNumber": "State-3-G-KK-8211"
                    },
                    "fiscalYear": "2082/2083",
                    "billingDate": "2026-11-26",
                    "billingType": "MEMBERSHIP"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Second valid bill for the SAME physical vehicle after BOTH VehicleId & VehicleNumber changed
        cache.write(
            ResourceName::BillResource,
            216,
            DatabaseResource {
                id: Some(216),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "total": 500,
                    "vehicle": {
                        "id": "99999",
                        "vehicleNumber": "Province-5-01-KA-9999"
                    },
                    "fiscalYear": "2082/2083",
                    "billingDate": "2026-11-27",
                    "billingType": "MEMBERSHIP"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // VehicleHistoryResource linked list tying (35930, State-3-G-KK-8211) <-> (99999, Province-5-01-KA-9999)
        let mut chain =
            crate::vehicle_history::VehicleHistoryChain::new("VHIST-DEDUP-1".to_string());
        let old_snap = json!({ "VehicleId": 35930, "VehicleNumber": "State-3-G-KK-8211" });
        let new_snap = json!({ "VehicleId": 99999, "VehicleNumber": "Province-5-01-KA-9999" });
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::Create,
            Some(2),
            None,
            Some(&old_snap),
            None,
            None,
        );
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::Update,
            Some(2),
            Some(&old_snap),
            Some(&new_snap),
            None,
            None,
        );
        cache.write(
            ResourceName::VehicleHistoryResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        let s_data = create_mock_server_data(cache).await;
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(web::scope("/api/v1/dashboard/members").configure(configure_routes)),
        )
        .await;

        let resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/dashboard/members/2082%2F2083")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let members: DashboardMemberRows = actix_test::read_body_json(resp).await;
        assert_eq!(members.total_users.len(), 1);
        assert_eq!(members.total_users[0].id, 2);
        assert_eq!(members.total_active_users.len(), 1);
        assert_eq!(members.inactive_year.len(), 0);
    }

    #[actix_web::test]
    async fn test_members_routes_scope_by_selected_fiscal_year_and_support_slash_paths() {
        let mut cache = Cache::new();
        for (id, vid, num) in [
            (1, 1001i64, "BA-01-PA-1001"),
            (2, 1002i64, "BA-01-PA-1002"),
            (3, 1003i64, "BA-01-PA-1003"),
        ] {
            cache.write(
                ResourceName::VehicleResource,
                id,
                make_vehicle(id, vid, num, Some("2026-11-27T00:00:00Z")),
            );
        }

        for (bill_id, vid, num, fy) in [
            (1, "1001", "BA-01-PA-1001", "2081/2082"),
            (2, "1002", "BA-01-PA-1002", "2082/2083"),
            (3, "1003", "BA-01-PA-1003", "2083/2084"),
        ] {
            cache.write(
                ResourceName::BillResource,
                bill_id,
                DatabaseResource {
                    id: Some(bill_id),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "total": 1000,
                        "vehicle": { "id": vid, "vehicleNumber": num },
                        "fiscalYear": fy,
                        "periodStart": "2026-11-27",
                        "billingType": "MEMBERSHIP"
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        let s_data = create_mock_server_data(cache).await;
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(web::scope("/api/v1/dashboard/members").configure(configure_routes)),
        )
        .await;

        for (uri, expected_total, expected_active, expected_inactive) in [
            ("/api/v1/dashboard/members/2081/2082", 3usize, 1usize, 2usize),
            ("/api/v1/dashboard/members/2082/2083", 3, 1, 2),
            ("/api/v1/dashboard/members/2083/2084", 3, 1, 2),
        ] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get().uri(uri).to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "failed route {uri}");
            let members: DashboardMemberRows = actix_test::read_body_json(resp).await;
            assert_eq!(members.total_users.len(), expected_total, "total mismatch for {uri}");
            assert_eq!(
                members.total_active_users.len(),
                expected_active,
                "active mismatch for {uri}"
            );
            assert_eq!(
                members.inactive_year.len(),
                expected_inactive,
                "inactive mismatch for {uri}"
            );
        }
    }

    #[actix_web::test]
    async fn test_db_modeled_history_dedup_many_bills_to_one_vehicle_and_dynamic_bs_fy_range()
    {
        use crate::dashboard_statistics::{
            get_dashboard_statistics, get_dashboard_statistics_by_fy, DashBoardStatistics,
        };
        use crate::vehicle_history::{VehicleChangeType, VehicleHistoryChain};

        let mut cache = Cache::new();

        // Real SettingResource #1 shape from live PostgreSQL
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "billing": {
                        "arrears": {
                            "monthlyPaid": { "enabled": true, "fiscalYear": "2083/84", "billingRuleId": "45" }
                        }
                    },
                    "fiscalYear": {
                        "selector": { "yearsBack": 4, "yearsForward": 1, "archivedYears": [] },
                        "billingAccess": {
                            "previousYear": { "status": "CLOSED", "fiscalYear": "2082/83" },
                            "nextYear": { "status": "CLOSED", "fiscalYear": "2084/85" }
                        }
                    },
                    "vehicleManagement": { "displacedTagging": { "enabled": true } }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Live PostgreSQL duplicate VehicleResource rows across ID & plate changes:
        // Vehicle group A: 35968 / 36116 (Province-2-03-001-KA-3773 <-> Province-2-03-001-KA-3772)
        cache.write(
            ResourceName::VehicleResource,
            3330,
            make_vehicle(3330, 35968, "Province-2-03-001-KA-3773", None),
        );
        cache.write(
            ResourceName::VehicleResource,
            6604,
            make_vehicle(6604, 36116, "Province-2-03-001-KA-3772", Some("2026-11-29T04:46:59Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            6614,
            make_vehicle(6614, 35968, "Province-2-03-001-KA-3773", Some("2026-11-29T04:49:42Z")),
        );

        // Vehicle group B: 36112 (BHE-2-JHA-0200 <-> DH-02-JHA-0200)
        cache.write(
            ResourceName::VehicleResource,
            6602,
            make_vehicle(6602, 36112, "BHE-2-JHA-0200", None),
        );
        cache.write(
            ResourceName::VehicleResource,
            6607,
            make_vehicle(6607, 36112, "DH-02-JHA-0200", Some("2026-11-29T04:49:42Z")),
        );

        // Vehicle group C: 526 (ME-50-KA-1100 <-> 1101 <-> 1102)
        cache.write(
            ResourceName::VehicleResource,
            1113,
            make_vehicle(1113, 526, "ME-50-KA-1100", None),
        );
        cache.write(
            ResourceName::VehicleResource,
            6396,
            make_vehicle(6396, 526, "ME-50-KA-1101", Some("2026-11-06T12:09:32Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            6429,
            make_vehicle(6429, 526, "ME-50-KA-1102", None),
        );
        cache.write(
            ResourceName::VehicleResource,
            6610,
            make_vehicle(6610, 526, "ME-50-KA-1102", Some("2026-11-29T04:49:42Z")),
        );

        // Unbilled vehicle (must NEVER be counted in total_users / member lists)
        cache.write(
            ResourceName::VehicleResource,
            9999,
            make_vehicle(9999, 99999, "NA-99-KHA-9999", Some("2026-11-29T05:00:00Z")),
        );

        // Live-modeled VehicleHistoryResource chains (#3, #6, #7)
        let mut chain_3 = VehicleHistoryChain::new("VHIST-1795775285824762".to_string());
        let c3_old = json!({ "VehicleId": 36112, "VehicleNumber": "DH-02-JHA-0200" });
        let c3_new = json!({ "VehicleId": 36112, "VehicleNumber": "BHE-2-JHA-0200" });
        chain_3.prepend_node(VehicleChangeType::Create, Some(6602), None, Some(&c3_old), None, None);
        chain_3.prepend_node(VehicleChangeType::Update, Some(6602), Some(&c3_old), Some(&c3_new), None, None);
        cache.write(
            ResourceName::VehicleHistoryResource,
            3,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain_3.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        let mut chain_6 = VehicleHistoryChain::new("VHIST-1795876801203982".to_string());
        let c6_old = json!({ "VehicleId": 526, "VehicleNumber": "ME-50-KA-1101" });
        let c6_new = json!({ "VehicleId": 526, "VehicleNumber": "ME-50-KA-1102" });
        chain_6.prepend_node(VehicleChangeType::Create, Some(6429), None, Some(&c6_old), None, None);
        chain_6.prepend_node(VehicleChangeType::Update, Some(6429), Some(&c6_old), Some(&c6_new), None, None);
        cache.write(
            ResourceName::VehicleHistoryResource,
            6,
            DatabaseResource {
                id: Some(6),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain_6.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        let mut chain_7 = VehicleHistoryChain::new("VHIST-1795876801203983".to_string());
        let c7_old = json!({ "VehicleId": 35968, "VehicleNumber": "Province-2-03-001-KA-3773" });
        let c7_new = json!({ "VehicleId": 36116, "VehicleNumber": "Province-2-03-001-KA-3772" });
        chain_7.prepend_node(VehicleChangeType::Create, Some(3330), None, Some(&c7_old), None, None);
        chain_7.prepend_node(VehicleChangeType::Sync, Some(6604), Some(&c7_old), Some(&c7_new), None, None);
        cache.write(
            ResourceName::VehicleHistoryResource,
            7,
            DatabaseResource {
                id: Some(7),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain_7.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Live PostgreSQL BillResource rows (10 valid bills -> 3 physical vehicles + 1 cancelled bill)
        let bills = [
            (223, "526", "ME-50-KA-1101", Some("2082/2083"), None, "2026-11-26", None),
            (271, "526", "ME-50-KA-1101", Some("2082/2083"), None, "2026-11-29", None),
            (266, "36112", "DH-02-JHA-0200", Some("2082/2083"), None, "2026-11-27", None),
            (268, "36112", "DH-02-JHA-0200", Some("2082/2083"), None, "2026-11-27", None),
            (278, "36112", "DH-02-JHA-0200", None, Some("2083/84"), "2026-11-29", None),
            (273, "35968", "Province-2-03-001-KA-3772", Some("2082/2083"), None, "2026-11-29", None),
            (274, "35968", "Province-2-03-001-KA-3773", Some("2082/2083"), None, "2026-11-29", None),
            (275, "35968", "Province-2-03-001-KA-3773", None, Some("2083/84"), "2026-11-29", None),
            (276, "36116", "Province-2-03-001-KA-3772", Some("2082/2083"), None, "2026-11-29", None),
            (277, "36116", "Province-2-03-001-KA-3772", None, Some("2083/84"), "2026-11-29", None),
            (267, "33053", "KO PRA-11-11-YA-11", Some("2082/2083"), None, "2026-11-27", Some("CANCELLED")),
        ];
        for (bill_id, vid, vnum, fy, fy_id, bdate, status) in bills {
            let mut inner = json!({
                "total": 1000,
                "vehicle": { "id": vid, "vehicleNumber": vnum },
                "billingDate": bdate,
                "periodStart": bdate,
                "billingType": "MEMBERSHIP"
            });
            if let Some(f) = fy {
                inner["fiscalYear"] = json!(f);
            }
            if let Some(fi) = fy_id {
                inner["fiscalYearId"] = json!(fi);
            }
            if let Some(st) = status {
                inner["status"] = json!(st);
            }
            cache.write(
                ResourceName::BillResource,
                bill_id,
                DatabaseResource {
                    id: Some(bill_id),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(inner),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        let s_data = create_mock_server_data(cache).await;
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(
                    web::scope("/api/v1/dashboard")
                        .route("/statistics", web::get().to(get_dashboard_statistics))
                        .route("/statistics/{fiscal_year:.*}", web::get().to(get_dashboard_statistics_by_fy))
                        .service(web::scope("/members").configure(configure_routes)),
                )
                .service(web::scope("/api/v1/members").configure(configure_routes)),
        )
        .await;

        // 1. Default FY (2083/84): total_users includes ALL 3 unique billed vehicles (including next/prior FYs),
        // while active has 2 (group A 35968/36116 + group B 36112) and inactive has 1 (526).
        for (fy_path, exp_total, exp_active, exp_new, exp_inactive, exp_start_bs) in [
            ("2081/2082", 3usize, 0usize, 0usize, 3usize, "2081-04-01"),
            ("2082/2083", 3, 3, 3, 0, "2082-04-01"),
            ("2083/84", 3, 2, 0, 1, "2083-04-01"),
            ("2084/85", 3, 0, 0, 3, "2084-04-01"),
        ] {
            let m_resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!("/api/v1/members/{fy_path}"))
                    .to_request(),
            )
            .await;
            assert_eq!(m_resp.status(), StatusCode::OK);
            let members: DashboardMemberRows = actix_test::read_body_json(m_resp).await;

            let s_resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!("/api/v1/dashboard/statistics/{fy_path}"))
                    .to_request(),
            )
            .await;
            assert_eq!(s_resp.status(), StatusCode::OK);
            let stats: DashBoardStatistics = actix_test::read_body_json(s_resp).await;

            assert_eq!(members.total_users.len(), exp_total, "members total for {fy_path}");
            assert_eq!(members.total_active_users.len(), exp_active, "members active for {fy_path}");
            assert_eq!(members.new_users.len(), exp_new, "members new for {fy_path}");
            assert_eq!(members.inactive_year.len(), exp_inactive, "members inactive for {fy_path}");
            assert_eq!(members.total_users.len(), stats.total_users_year);
            assert_eq!(members.total_active_users.len(), stats.total_active_users_year);
            assert_eq!(members.new_users.len(), stats.new_users_year);
            assert_eq!(members.inactive_year.len(), stats.total_inactive_users_year);

            let range = members
                .fiscal_year_range
                .expect("expected dynamic BS fiscal_year_range");
            assert_eq!(range.start_bs, exp_start_bs);
            assert!(range.start_ad.is_some() && range.end_ad.is_some());
            assert_eq!(stats.fiscal_year_range, Some(range));
        }

        // 2. Dynamic Nepali BS date-range filter (2026-11-29 = 2083-08-13 BS; 2026-11-26 = 2083-08-10 BS)
        let custom_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members?start_date=2083-08-13&end_date=2083-08-15")
                .to_request(),
        )
        .await;
        assert_eq!(custom_resp.status(), StatusCode::OK);
        let custom_members: DashboardMemberRows = actix_test::read_body_json(custom_resp).await;
        assert_eq!(custom_members.total_users.len(), 3);
        assert_eq!(custom_members.total_active_users.len(), 3);
        assert_eq!(custom_members.new_users.len(), 1); // 526 was billed earlier on 2026-11-26 (2083-08-10 BS)
        let cr = custom_members.fiscal_year_range.unwrap();
        assert_eq!(cr.start_bs, "2083-08-13");
        assert_eq!(cr.end_bs, "2083-08-15");

        // 3. Dynamic custom FY start month/day (e.g., Baisakh 1: start_month=1&start_day=1)
        let baisakh_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/dashboard/statistics/2083/84?start_month=1&start_day=1")
                .to_request(),
        )
        .await;
        assert_eq!(baisakh_resp.status(), StatusCode::OK);
        let baisakh_stats: DashBoardStatistics = actix_test::read_body_json(baisakh_resp).await;
        let br = baisakh_stats.fiscal_year_range.unwrap();
        assert_eq!(br.start_bs, "2083-01-01");
        assert!(br.end_bs.starts_with("2083-12-"));
    }

    #[actix_web::test]
    async fn test_members_routes_show_latest_vehicle_number_from_history() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "vehicleManagement": { "displacedTagging": { "enabled": true } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        // 1. Active + New vehicle (101)
        let mut v1 = make_vehicle(1, 101, "BA-01-PA-1001", Some("2026-11-01T00:00:00Z"));
        v1.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::VehicleResource, 1, v1);

        // 2. Inactive vehicle (102)
        let mut v2 = make_vehicle(2, 102, "BA-01-PA-1002", Some("2024-11-01T00:00:00Z"));
        v2.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::VehicleResource, 2, v2);

        // 3. Displaced vehicle (103)
        let mut v3 = make_vehicle(3, 103, "BA-01-PA-1003", Some("2026-11-02T00:00:00Z"));
        v3.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::VehicleResource, 3, v3);

        // Bills: 101 in 2083/84 (active+new), 102 in 2081/82 (inactive), external 999 in 2083/84 (active+new)
        let mut b1 = make_bill(1, "101", "BA-01-PA-1001", "2083/84", Some("2026-11-16"), Some("PAID"));
        b1.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::BillResource, 1, b1);

        let mut b2 = make_bill(2, "102", "BA-01-PA-1002", "2081/82", Some("2024-11-05"), Some("PAID"));
        b2.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::BillResource, 2, b2);

        let mut b3 = make_bill(3, "999", "NA-09-KHA-9999", "2083/84", Some("2026-11-16"), Some("PAID"));
        b3.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::BillResource, 3, b3);

        // Displaced MemberResource for 103
        let mut m3 = make_member(1, "103", "BA-01-PA-1003", true, "DISPLACED", Some("2026-11-10T00:00:00Z"));
        m3.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::MemberResource, 1, m3);

        // VehicleHistoryResource updates with sangh_branch = None (real-world update behavior)
        for (hid, db_id, vid, old_num, new_num) in [
            (1, Some(1), "101", "BA-01-PA-1001", "Province-3-01-PA-1001"),
            (2, Some(2), "102", "BA-01-PA-1002", "Province-3-01-PA-1002"),
            (3, Some(3), "103", "BA-01-PA-1003", "Province-3-01-PA-1003"),
            (4, None, "999", "NA-09-KHA-9999", "Province-2-09-KHA-9999"),
        ] {
            let mut chain = crate::vehicle_history::VehicleHistoryChain::new(format!("VHIST-{hid}"));
            let old_s = json!({ "VehicleId": vid, "VehicleNumber": old_num });
            let new_s = json!({ "VehicleId": vid, "VehicleNumber": new_num });
            chain.prepend_node(
                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                db_id,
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

        let s_data = create_mock_server_data(cache).await;
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(
                    web::scope("/api/v1/members")
                        .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                            crate::roles::Roles::Admin,
                            crate::roles::Roles::SuperAdmin,
                        ]))
                        .configure(configure_routes),
                ),
        )
        .await;

        let tenant_tok = crate::auth::create_jwt_with_tenant_context(
            "lb-admin@narayani.test",
            &crate::roles::Roles::Admin,
            Some(2),
            Some("Admin".to_string()),
            Some("Loadboard sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .unwrap();

        let extract_nums = |list: &[MemberRowDto]| -> Vec<String> {
            list.iter().map(|r| r.vehicle_number.clone()).collect()
        };

        // Combined /api/v1/members
        let resp_all = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members?fiscal_year=2083/84")
                .insert_header(("Authorization", format!("Bearer {tenant_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_all.status(), StatusCode::OK);
        let body_all: DashboardMemberRows = actix_test::read_body_json(resp_all).await;
        let total_nums = extract_nums(&body_all.total_users);
        assert!(total_nums.contains(&"Province-3-01-PA-1001".to_string()));
        assert!(total_nums.contains(&"Province-3-01-PA-1002".to_string()));
        assert!(total_nums.contains(&"Province-2-09-KHA-9999".to_string()));
        assert!(!total_nums.contains(&"BA-01-PA-1001".to_string()));

        // Individual member sub-routes
        for (path, expected_nums) in [
            (
                "/api/v1/members/total?fiscal_year=2083/84",
                vec![
                    "Province-3-01-PA-1001",
                    "Province-3-01-PA-1002",
                    "Province-2-09-KHA-9999",
                ],
            ),
            (
                "/api/v1/members/active?fiscal_year=2083/84",
                vec!["Province-3-01-PA-1001", "Province-2-09-KHA-9999"],
            ),
            (
                "/api/v1/members/new?fiscal_year=2083/84",
                vec!["Province-3-01-PA-1001", "Province-2-09-KHA-9999"],
            ),
            (
                "/api/v1/members/displaced?fiscal_year=2083/84",
                vec!["Province-3-01-PA-1003"],
            ),
            (
                "/api/v1/members/inactive?fiscal_year=2083/84",
                vec!["Province-3-01-PA-1002"],
            ),
        ] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(path)
                    .insert_header(("Authorization", format!("Bearer {tenant_tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "failed route {path}");
            let list: Vec<MemberRowDto> = actix_test::read_body_json(resp).await;
            let got = extract_nums(&list);
            for exp in expected_nums {
                assert!(
                    got.contains(&exp.to_string()),
                    "route {path} missing latest vehicle number {exp}, got {got:?}"
                );
            }
        }
    }

    #[actix_web::test]
    async fn test_member_routes_return_current_tags_from_vehicle_history() {
        let mut cache = Cache::new();
        let mut v1 = make_vehicle(101, 5101, "BA-05-PA-5101", Some("2026-11-01T00:00:00Z"));
        v1.sangh_branch = Some("Loadboard sthaniya".to_string());
        v1.inner_content.as_mut().unwrap()["metadata"] = json!({ "tags": ["old-tag"] });
        cache.write(ResourceName::VehicleResource, 101, v1);

        let mut b1 = make_bill(101, "5101", "BA-05-PA-5101", "2083/84", Some("2026-11-16"), Some("PAID"));
        b1.sangh_branch = Some("Loadboard sthaniya".to_string());
        cache.write(ResourceName::BillResource, 101, b1);

        let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-MEM-TAG".to_string());
        let before = json!({
            "VehicleId": "5101",
            "VehicleNumber": "BA-05-PA-5101",
            "metadata": { "tags": ["old-tag"] }
        });
        let after = json!({
            "VehicleId": "5101",
            "VehicleNumber": "Province-3-05-PA-5101",
            "metadata": { "tags": ["swoyam", "vip"] }
        });
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::Update,
            Some(101),
            Some(&before),
            Some(&after),
            None,
            None,
        );
        cache.write(
            ResourceName::VehicleHistoryResource,
            5101,
            DatabaseResource {
                id: Some(5101),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);

        let s_data = create_mock_server_data(cache).await;
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data)
                .service(
                    web::scope("/api/v1/members")
                        .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                            crate::roles::Roles::Admin,
                            crate::roles::Roles::SuperAdmin,
                        ]))
                        .configure(configure_routes),
                )
                .service(
                    web::scope("/api/v1/dashboard/members")
                        .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                            crate::roles::Roles::Admin,
                            crate::roles::Roles::SuperAdmin,
                        ]))
                        .configure(configure_routes),
                ),
        )
        .await;

        let tok = crate::auth::create_jwt_with_tenant_context(
            "lb-admin@narayani.test",
            &crate::roles::Roles::Admin,
            Some(2),
            Some("Admin".to_string()),
            Some("Loadboard sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .unwrap();

        let resp_all = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/members?fiscal_year=2083/84")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_all.status(), StatusCode::OK);
        let dm: DashboardMemberRows = actix_test::read_body_json(resp_all).await;
        assert_eq!(dm.total_users[0].current_tags, vec!["swoyam", "vip"]);

        for uri in [
            "/api/v1/members/total_users?fiscal_year=2083/84",
            "/api/v1/dashboard/members/total_users?fiscal_year=2083/84",
        ] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(uri)
                    .insert_header(("Authorization", format!("Bearer {tok}")))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            let list: Vec<MemberRowDto> = actix_test::read_body_json(resp).await;
            assert_eq!(list[0].current_tags, vec!["swoyam", "vip"]);
        }
    }
}
