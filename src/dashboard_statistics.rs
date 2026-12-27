use crate::http_cache::{
    bytes_response_with_cache_control_req, format_etag_stack, hash_etag_parts,
    if_none_match_matches, query_fingerprint_hash, tenant_ctx_hash, with_scratch_buf,
    CachedHttpBytes, ShardedBytesCache, SingleFlight,
};
use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_web::{
    web::{self, Bytes},
    HttpResponse,
};
pub use narayani_analytics::dashboard::*;
pub use narayani_date::parse_fiscal_year_start;
use parking_lot::RwLock as ParkingRwLock;
use rustc_hash::{FxHashMap, FxHasher};
use serde_json::Value;
use smallvec::SmallVec;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

static DB_VEHICLES_CACHE: OnceLock<ParkingRwLock<FxHashMap<usize, Arc<Vec<DatabaseResource>>>>> =
    OnceLock::new();
static DB_VEHICLES_SF: OnceLock<SingleFlight<usize, Arc<Vec<DatabaseResource>>>> = OnceLock::new();

pub fn invalidate_db_vehicles_cache() {
    if let Some(cache_lock) = DB_VEHICLES_CACHE.get() {
        cache_lock.write().clear();
    }
}

fn compact_db_vehicle(resource: DatabaseResource) -> Option<DatabaseResource> {
    let sangh_branch = narayani_core::extract_sangh_branch_from_resource(&resource);
    let inner = resource.inner_content.as_ref()?;
    let v_id = extract_string_or_int(inner.get("VehicleId").or_else(|| inner.get("vehicleId")));
    let v_num = extract_normalized_number_from_vehicle(inner);
    if resource.id.is_none() && v_id.is_none() && v_num.is_none() {
        return None;
    }

    let mut map = serde_json::Map::with_capacity(3);
    if let Some(id_val) = v_id {
        map.insert("VehicleId".to_string(), Value::String(id_val));
    }
    if let Some(num_val) = v_num {
        map.insert("NormalizedVehicleNumber".to_string(), Value::String(num_val));
    }
    if let Some(ref sb) = sangh_branch {
        map.insert("sanghBranch".to_string(), Value::String(sb.clone()));
    }

    Some(DatabaseResource {
        id: resource.id,
        resource_name: resource.resource_name,
        inner_content: Some(Value::Object(map)),
        external_content: resource.external_content,
        sangh_branch,
    })
}

pub(crate) fn try_get_cached_db_vehicles(
    s_data: &Arc<ServerData>,
) -> Option<Arc<Vec<DatabaseResource>>> {
    let db_key = Arc::as_ptr(&s_data.db) as usize;
    DB_VEHICLES_CACHE
        .get()
        .and_then(|lock| lock.read().get(&db_key).cloned())
}

pub(crate) async fn get_cached_db_vehicles(s_data: &Arc<ServerData>) -> Arc<Vec<DatabaseResource>> {
    let db_key = Arc::as_ptr(&s_data.db) as usize;
    let cache_lock = DB_VEHICLES_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    if let Some(hit) = cache_lock.read().get(&db_key).cloned() {
        return hit;
    }

    let sf = DB_VEHICLES_SF.get_or_init(SingleFlight::new);
    sf.do_work(db_key, || async move {
        if let Some(hit) = cache_lock.read().get(&db_key).cloned() {
            return hit;
        }
        let arc = match s_data.db.read_all_resource(ResourceName::VehicleResource).await {
            Ok(vehicles) => {
                let compact: Vec<DatabaseResource> =
                    vehicles.into_iter().filter_map(compact_db_vehicle).collect();
                Arc::new(compact)
            }
            Err(_) => {
                let cache = s_data.cache.read().await;
                let fallback: Vec<DatabaseResource> = cache
                    .read_all(ResourceName::VehicleResource)
                    .unwrap_or_default()
                    .into_iter()
                    .cloned()
                    .filter_map(compact_db_vehicle)
                    .collect();
                Arc::new(fallback)
            }
        };
        cache_lock.write().insert(db_key, Arc::clone(&arc));
        arc
    })
    .await
}

const DASHBOARD_STATS_RESOURCES: &[ResourceName] = &[
    ResourceName::VehicleResource,
    ResourceName::BillResource,
    ResourceName::MemberResource,
    ResourceName::SettingResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::BillingRuleResource,
];

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct DashboardQueryKey {
    fiscal_year: Option<String>,
    fiscal_year_camel: Option<String>,
    fiscal_year_id: Option<String>,
    start_date: Option<String>,
    start_date_camel: Option<String>,
    end_date: Option<String>,
    end_date_camel: Option<String>,
    start_month: Option<u32>,
    start_month_camel: Option<u32>,
    start_day: Option<u32>,
    start_day_camel: Option<u32>,
    sangh_branch: Option<String>,
    sangh_branch_camel: Option<String>,
}

impl DashboardQueryKey {
    pub(crate) fn from_query(q: &DashboardQuery) -> Self {
        Self {
            fiscal_year: q.fiscal_year.clone(),
            fiscal_year_camel: q.fiscal_year_camel.clone(),
            fiscal_year_id: q.fiscal_year_id.clone(),
            start_date: q.start_date.clone(),
            start_date_camel: q.start_date_camel.clone(),
            end_date: q.end_date.clone(),
            end_date_camel: q.end_date_camel.clone(),
            start_month: q.start_month,
            start_month_camel: q.start_month_camel,
            start_day: q.start_day,
            start_day_camel: q.start_day_camel,
            sangh_branch: q.sangh_branch.clone(),
            sangh_branch_camel: q.sangh_branch_camel.clone(),
        }
    }
}

#[inline]
fn dashboard_stats_etag_and_canon(
    derived: &narayani_storage::DerivedReadIndexes,
    tenant_ctx: &narayani_core::TenantContext,
    req: &actix_web::HttpRequest,
    extra: &str,
    today: narayani_date::Date,
) -> (u64, [u8; 20], SmallVec<[u8; 256]>) {
    let ver_hash = derived.resources_version_hash(DASHBOARD_STATS_RESOURCES);
    let t_hash = tenant_ctx_hash(tenant_ctx);
    let q_hash = query_fingerprint_hash(req);
    let ymd = [
        (today.date.year as i32).to_le_bytes(),
        today.date.month.to_le_bytes(),
        today.date.day.to_le_bytes(),
    ];
    let ver_b = ver_hash.to_le_bytes();
    let t_b = t_hash.to_le_bytes();
    let q_b = q_hash.to_le_bytes();
    let etag_hash = hash_etag_parts(&[
        b"dashboard-stats/v3",
        &ver_b,
        &ymd[0],
        &ymd[1],
        &ymd[2],
        &t_b,
        extra.as_bytes(),
        &q_b,
    ]);
    let mut stack = [0u8; 20];
    let _ = format_etag_stack(etag_hash, &mut stack);

    let mut canon = SmallVec::<[u8; 256]>::new();
    canon.extend_from_slice(&ver_b);
    canon.extend_from_slice(&ymd[0]);
    canon.extend_from_slice(&ymd[1]);
    canon.extend_from_slice(&ymd[2]);
    canon.push(if tenant_ctx.is_unrestricted_all_branches() { 1 } else { 0 });
    canon.extend_from_slice(tenant_ctx.rls_is_super_admin_flag().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(tenant_ctx.rls_sangh_branch_setting().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(extra.as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(req.query_string().as_bytes());

    (etag_hash, stack, canon)
}

type DashboardStatsCacheKey = (
    u64,
    narayani_core::TenantContext,
    DashboardQueryKey,
    (i32, i32, i32),
    usize,
    u64,
);
static DASHBOARD_STATS_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<DashboardStatsCacheKey, Arc<DashBoardStatistics>>>,
> = OnceLock::new();

pub(crate) fn get_or_compute_dashboard_statistics_cached(
    query: &DashboardQuery,
    cache: &crate::cache::Cache,
    db_vehicles: &[DatabaseResource],
    today_date: narayani_date::Date,
    tenant_ctx: &narayani_core::TenantContext,
) -> DashBoardStatistics {
    let ver_hash = {
        let mut h = FxHasher::default();
        for &r in DASHBOARD_STATS_RESOURCES {
            (r as u64).hash(&mut h);
            cache.resource_version(r).hash(&mut h);
        }
        h.finish()
    };
    let key: DashboardStatsCacheKey = (
        cache.instance_id(),
        tenant_ctx.clone(),
        DashboardQueryKey::from_query(query),
        (today_date.date.year, today_date.date.month, today_date.date.day),
        db_vehicles.len(),
        ver_hash,
    );
    let lock = DASHBOARD_STATS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    if let Some(hit) = lock.read().get(&key) {
        return (**hit).clone();
    }
    let stats = Arc::new(compute_statistics_with_query_and_tenant(
        query,
        cache,
        db_vehicles,
        today_date,
        tenant_ctx,
    ));
    let mut guard = lock.write();
    if guard.len() >= 64 {
        guard.clear();
    }
    guard.insert(key, Arc::clone(&stats));
    (*stats).clone()
}

static DASHBOARD_STATS_BYTES_CACHE: OnceLock<ShardedBytesCache<(u64, &'static str, u64)>> =
    OnceLock::new();
static DASHBOARD_STATS_SF: OnceLock<
    SingleFlight<(u64, &'static str, u64), (CachedHttpBytes, Option<Bytes>)>,
> = OnceLock::new();

#[inline]
fn dashboard_stats_bytes_cache() -> &'static ShardedBytesCache<(u64, &'static str, u64)> {
    DASHBOARD_STATS_BYTES_CACHE.get_or_init(|| ShardedBytesCache::new(512, 64 * 1024 * 1024))
}

#[inline]
fn dashboard_stats_sf(
) -> &'static SingleFlight<(u64, &'static str, u64), (CachedHttpBytes, Option<Bytes>)> {
    DASHBOARD_STATS_SF.get_or_init(SingleFlight::new)
}

async fn respond_dashboard_statistics(
    q: DashboardQuery,
    req: actix_web::HttpRequest,
    s_data: Arc<ServerData>,
    extra: &str,
    route_tag: &'static str,
) -> HttpResponse {
    let today = current_date();
    let (instance_id, derived, tenant_ctx, is_dirty) = {
        let cache = s_data.cache.read().await;
        let dirty = cache.is_reports_dirty();
        let instance_id = cache.instance_id();
        let derived = cache.derived_snapshot();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            q.requested_sangh_branch(),
        );
        (instance_id, derived, tenant_ctx, dirty)
    };

    let (derived, tenant_ctx) = if is_dirty {
        crate::views::ensure_reports_fresh_if_needed(&s_data).await;
        let cache = s_data.cache.read().await;
        let d = cache.derived_snapshot();
        let tc = crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            q.requested_sangh_branch(),
        );
        (d, tc)
    } else {
        (derived, tenant_ctx)
    };

    let (etag_hash, etag_stack, canon) =
        dashboard_stats_etag_and_canon(&derived, &tenant_ctx, &req, extra, today);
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

    let cache_key = (instance_id, route_tag, etag_hash);
    if let Some((hit, gz)) = dashboard_stats_bytes_cache().get_verified(&cache_key, &canon) {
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
    let (entry, gz) = dashboard_stats_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) =
                dashboard_stats_bytes_cache().get_verified(&cache_key, &canon_bytes)
            {
                return (hit, gz);
            }
            let db_vehicles = get_cached_db_vehicles(&s_data).await;
            let stats = {
                let cache = s_data.cache.read().await;
                get_or_compute_dashboard_statistics_cached(
                    &q,
                    &cache,
                    &db_vehicles,
                    today,
                    &tenant_ctx,
                )
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &stats);
                Bytes::copy_from_slice(buf)
            });
            dashboard_stats_bytes_cache().insert_bytes_verified(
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

pub async fn get_dashboard_statistics(
    query: web::Query<DashboardQuery>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    respond_dashboard_statistics(
        query.into_inner(),
        req,
        Arc::clone(&s_data),
        "",
        "dashboard-stats/root",
    )
    .await
}

pub async fn get_dashboard_statistics_by_fy(
    path: web::Path<String>,
    query: web::Query<DashboardQuery>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let fy = path.into_inner();
    let trimmed = fy.trim().trim_matches('/').trim();
    let requested = if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    };
    let effective_query = query.into_inner().with_path_fiscal_year(requested);
    let path_tag = effective_query.fiscal_year.as_deref().unwrap_or("").to_string();
    respond_dashboard_statistics(
        effective_query,
        req,
        Arc::clone(&s_data),
        &path_tag,
        "dashboard-stats/fy",
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::Cache;
    use actix_web::http::StatusCode;
    use narayani_date::{
        ad_date_str_to_bs_ymd, expand_fiscal_year_aliases, infer_bs_fiscal_year_from_date_str,
        Date, DateParams, FiscalYearConfig,
    };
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
                "VehicleType": "Container 10 Wheeler 17 Ton",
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
        fee_title: &str,
        fee_head_id: &str,
        status: Option<&str>,
    ) -> DatabaseResource {
        let mut inner = json!({
            "items": [{
                "title": fee_title,
                "amount": 1000,
                "ruleId": fee_head_id,
                "feeHeadId": fee_head_id,
            }],
            "total": 1000,
            "vehicle": {
                "id": v_id,
                "vehicleNumber": v_num,
            },
            "billingDate": "2026-10-29",
            "billingType": "MEMBERSHIP",
            "fiscalYearId": fiscal_year_id,
        });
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
                "reason": "Bisthapit gariyeko",
                "status": status,
                "vehicleId": v_id,
                "isDisplaced": is_displaced,
                "vehicleNumber": v_num,
                "createdForDisplacement": true
            })),
            external_content: created_time.map(|ct| json!({ "createdTime": ct })),
            sangh_branch: None,
        }
    }

    fn test_date() -> Date {
        DateParams::from("2026-11-16").into()
    }

    #[test]
    fn test_double_bill_on_same_vehicle_and_other_fee_heads_counts_once() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            6390,
            make_vehicle(6390, 36017, "LU-548-GA-6236", Some("2026-11-05T11:09:07Z")),
        );
        // Same vehicle, different fee heads and even a slightly formatted vehicleNumber
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "36017", "LU-548-GA-6236", "2083/84", "सदस्यता नविकरण शूल्क", "1", Some("PAID")),
        );
        cache.write(
            ResourceName::BillResource,
            2,
            make_bill(2, "36017", "lu 548 ga 6236", "2083/2084", "सदहितकोष शुल्क", "2", Some("PAID")),
        );
        // Soft-deleted bill on another vehicle must not count as active
        cache.write(
            ResourceName::VehicleResource,
            6391,
            make_vehicle(6391, 36018, "BA-01-PA-1111", Some("2026-11-05T11:09:07Z")),
        );
        cache.write(
            ResourceName::BillResource,
            3,
            make_bill(3, "36018", "BA-01-PA-1111", "2083/84", "Fee", "1", Some("DELETED")),
        );

        let stats = compute_statistics(Some("2083/84"), &cache, &[], test_date());
        assert_eq!(stats.fiscal_year, "2083/84");
        assert_eq!(stats.total_users_year, 1);
        assert_eq!(stats.total_active_users_year, 1);
        assert_eq!(stats.new_users_year, 1);
        assert_eq!(stats.total_inactive_users_year, 0);
        assert_eq!(stats.displaced_users_year, 0);
    }

    #[test]
    fn test_previous_db_vehicle_config_resolves_to_latest_cached_vehicle() {
        let mut cache = Cache::new();
        // Cache holds only the deduplicated latest vehicle (db_id: 6390, new number)
        let latest_vehicle = make_vehicle(6390, 36017, "LU-548-GA-6236", Some("2026-11-05T11:09:07Z"));
        cache.write(ResourceName::VehicleResource, 6390, latest_vehicle.clone());

        // Historical DB records contain an older config (db_id: 773, old number) with the same VehicleId
        let old_db_vehicle = make_vehicle(773, 36017, "OLD-LU-548-1111", None);
        let db_vehicles = vec![old_db_vehicle, latest_vehicle];

        // Bill 1 references the historical DB id "773" & old vehicle number
        cache.write(
            ResourceName::BillResource,
            10,
            make_bill(10, "773", "OLD-LU-548-1111", "2083/84", "Membership", "1", None),
        );
        // Bill 2 references the current VehicleId "36017" & current vehicle number in the same FY
        cache.write(
            ResourceName::BillResource,
            11,
            make_bill(11, "36017", "LU-548-GA-6236", "2083/84", "Other Fee", "2", None),
        );

        let stats = compute_statistics(Some("2083/84"), &cache, &db_vehicles, test_date());
        assert_eq!(stats.total_users_year, 1);
        assert_eq!(stats.total_active_users_year, 1);
        assert_eq!(stats.new_users_year, 1);
        assert_eq!(stats.total_inactive_users_year, 0);
    }

    #[test]
    fn test_new_users_year_excludes_vehicles_billed_in_previous_fiscal_year() {
        let mut cache = Cache::new();
        // SettingResource maps UUID to "2083/84"
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "fiscalYears": [
                        { "id": "fy-prev-uuid", "name": "2082/83", "isCurrent": false },
                        { "id": "15f21721-50e8-41af-9596-9d8cdb8d6a16", "name": "2083/84", "isCurrent": true }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 101, "BA-01-PA-1001", Some("2026-11-01T00:00:00Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 102, "BA-01-PA-1002", Some("2026-11-02T00:00:00Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            3,
            make_vehicle(3, 103, "BA-01-PA-1003", Some("2026-11-03T00:00:00Z")),
        );

        // Vehicle 101 billed in 2082/83 AND 2083/84 (via UUID) -> active, NOT new
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "101", "BA-01-PA-1001", "fy-prev-uuid", "Membership", "1", None),
        );
        cache.write(
            ResourceName::BillResource,
            2,
            make_bill(
                2,
                "101",
                "BA-01-PA-1001",
                "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                "Membership",
                "1",
                None,
            ),
        );

        // Vehicle 102 billed ONLY in 2083/84 -> active AND new
        cache.write(
            ResourceName::BillResource,
            3,
            make_bill(3, "102", "BA-01-PA-1002", "2083/84", "Membership", "1", None),
        );

        // Vehicle 103 billed only in 2082/83 -> inactive in 2083/84
        cache.write(
            ResourceName::BillResource,
            4,
            make_bill(4, "103", "BA-01-PA-1003", "2082/83", "Membership", "1", None),
        );

        let stats = compute_statistics(None, &cache, &[], test_date());
        assert_eq!(stats.fiscal_year, "2083/84");
        assert_eq!(stats.total_users_year, 3);
        assert_eq!(stats.total_active_users_year, 2);
        assert_eq!(stats.new_users_year, 1);
        assert_eq!(stats.total_inactive_users_year, 1);
    }

    #[test]
    fn test_displaced_users_year_uses_latest_member_resource_and_missing_time_is_oldest() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 36017, "LU-548-GA-6236", Some("2026-11-05T11:09:07Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 36018, "BA-09-KHA-5555", Some("2026-11-05T11:09:07Z")),
        );

        // Vehicle 36017: missing createdTime (oldest) says ACTIVE, latest createdTime says DISPLACED -> counted
        cache.write(
            ResourceName::MemberResource,
            1,
            make_member(1, "36017", "LU-548-GA-6236", false, "ACTIVE", None),
        );
        cache.write(
            ResourceName::MemberResource,
            2,
            make_member(
                2,
                "36017",
                "LU-548-GA-6236",
                true,
                "DISPLACED",
                Some("2026-11-16T07:12:14Z"),
            ),
        );

        // Vehicle 36018: older says DISPLACED, latest says ACTIVE (reinstated) -> NOT counted
        cache.write(
            ResourceName::MemberResource,
            3,
            make_member(
                3,
                "36018",
                "BA-09-KHA-5555",
                true,
                "DISPLACED",
                Some("2026-11-10T07:12:14Z"),
            ),
        );
        cache.write(
            ResourceName::MemberResource,
            4,
            make_member(
                4,
                "36018",
                "BA-09-KHA-5555",
                false,
                "ACTIVE",
                Some("2026-11-15T07:12:14Z"),
            ),
        );

        let stats = compute_statistics(Some("2083/84"), &cache, &[], test_date());
        assert_eq!(stats.displaced_users_year, 1);
    }

    async fn create_mock_server_data_for_tests(cache: Cache) -> web::Data<Arc<ServerData>> {
        let (client_io, mut server_io) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut startup_buf = vec![0u8; 1024];
            let _ = server_io.read(&mut startup_buf).await;
            let mut resp_buf = Vec::new();
            resp_buf.extend_from_slice(b"R\x00\x00\x00\x08\x00\x00\x00\x00");
            resp_buf.extend_from_slice(b"K\x00\x00\x00\x0c\x00\x00\x04\xd2\x12\x34\x56\x78");
            resp_buf.extend_from_slice(b"Z\x00\x00\x00\x05I");
            let _ = server_io.write_all(&resp_buf).await;
            let _ = server_io.flush().await;
            let mut buf = [0u8; 256];
            while server_io.read(&mut buf).await.unwrap_or(0) > 0 {
                let _ = server_io
                    .write_all(b"E\x00\x00\x00\x16SERROR\x00Mmock\x00\x00Z\x00\x00\x00\x05I")
                    .await;
                let _ = server_io.flush().await;
            }
        });

        let (client, connection) = tokio_postgres::Config::new()
            .connect_raw(client_io, tokio_postgres::NoTls)
            .await
            .expect("mock postgres connect_raw failed");
        tokio::spawn(async move {
            let _ = connection.await;
        });

        web::Data::new(Arc::new(ServerData {
            db: Arc::new(crate::db::Database::new(Arc::new(client))),
            tqms_client: Arc::new(crate::tqms_integration::TQMSClient::new().await),
            cache: Arc::new(tokio::sync::RwLock::new(cache)),
        }))
    }

    #[actix_web::test]
    async fn test_get_dashboard_statistics_endpoint_returns_ok() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            6390,
            make_vehicle(6390, 36017, "LU-548-GA-6236", Some("2026-11-05T11:09:07Z")),
        );
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "36017", "LU-548-GA-6236", "2083/84", "Membership", "1", None),
        );

        let s_data = create_mock_server_data_for_tests(cache).await;

        let resp = get_dashboard_statistics(
            web::Query(DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                ..Default::default()
            }),
            actix_web::test::TestRequest::default().to_http_request(),
            s_data,
        )
        .await;

        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let parsed: DashBoardStatistics = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed.fiscal_year, "2083/84");
        assert_eq!(parsed.total_users_year, 1);
        assert_eq!(parsed.total_active_users_year, 1);
        assert_eq!(parsed.new_users_year, 1);
        assert_eq!(parsed.total_inactive_users_year, 0);
    }

    #[test]
    fn test_uuid_fiscal_year_bills_without_setting_resource_match_target_fiscal_year_via_bill_dates() {
        let mut cache = Cache::new();

        // 5 vehicles: 2 billed with "2083/84", 3 billed with UUID fiscalYearId and 2026-10-29 billingDate
        for i in 1..=5 {
            cache.write(
                ResourceName::VehicleResource,
                i,
                make_vehicle(
                    i,
                    36000 + i as i64,
                    &format!("BA-01-PA-{:04}", 1000 + i),
                    Some("2026-11-05T11:09:07Z"),
                ),
            );
        }

        // 2 bills with explicit "2083/84"
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "36001", "BA-01-PA-1001", "2083/84", "Membership", "1", None),
        );
        cache.write(
            ResourceName::BillResource,
            2,
            make_bill(2, "36002", "BA-01-PA-1002", "2083/84", "Membership", "1", None),
        );

        // 3 bills with UUID fiscalYearId and no SettingResource mapping
        let uuid_fy = "15f21721-50e8-41af-9596-9d8cdb8d6a16";
        for i in 3..=5 {
            cache.write(
                ResourceName::BillResource,
                i,
                make_bill(
                    i,
                    &(36000 + i).to_string(),
                    &format!("BA-01-PA-{:04}", 1000 + i),
                    uuid_fy,
                    "Membership",
                    "1",
                    None,
                ),
            );
        }

        // Also ensure DB id collision is avoided: a 6th vehicle has DB id 1 (same as Bill 1's vehicle.id
        // if someone used DB id), and a bill with DB id 6 has vehicle.id="1" + distinct vehicleNumber
        cache.write(
            ResourceName::VehicleResource,
            6,
            make_vehicle(6, 99999, "NA-09-KHA-9999", Some("2026-11-05T11:09:07Z")),
        );
        cache.write(
            ResourceName::BillResource,
            6,
            make_bill(6, "1", "NA-09-KHA-9999", uuid_fy, "Membership", "1", None),
        );

        // Querying with None (defaults to 2083/2084), "2083/84", and UUID must all count all 6
        for requested in [None, Some("2083/84"), Some(uuid_fy)] {
            let stats = compute_statistics(requested, &cache, &[], test_date());
            assert_eq!(stats.total_users_year, 6);
            assert_eq!(
                stats.total_active_users_year, 6,
                "failed for requested fiscal year {:?}",
                requested
            );
            assert_eq!(stats.new_users_year, 6);
            assert_eq!(stats.total_inactive_users_year, 0);
        }
    }

    #[test]
    fn test_infer_bs_fiscal_year_and_devanagari_aliases_edge_cases() {
        // Exact AD -> BS conversion via DateMapper (date_range.json)
        assert_eq!(ad_date_str_to_bs_ymd("2026-11-16"), Some((2083, 8, 1)));
        assert_eq!(ad_date_str_to_bs_ymd("2026-10-29"), Some((2083, 7, 13)));

        // AD boundary around Shrawan 1 (2083-04-01 = 2026-07-17, 2084-04-01 = 2027-07-17)
        assert_eq!(infer_bs_fiscal_year_from_date_str("2026-07-15"), Some("2082/83".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("2026-07-16"), Some("2082/83".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("2026-07-17"), Some("2083/84".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("2027-01-15T10:20:30Z"), Some("2083/84".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("2027-07-16"), Some("2083/84".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("2027-07-17"), Some("2084/85".to_string()));

        // BS boundary around Shrawan 1 (month 4)
        assert_eq!(infer_bs_fiscal_year_from_date_str("2083-03-31"), Some("2082/83".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("2083-04-01"), Some("2083/84".to_string()));

        // Devanagari digits in dates and fiscal year strings
        assert_eq!(infer_bs_fiscal_year_from_date_str("२०८३-०४-०१"), Some("2083/84".to_string()));
        assert_eq!(infer_bs_fiscal_year_from_date_str("२०२६-१०-२९"), Some("2083/84".to_string()));
        assert_eq!(parse_fiscal_year_start("२०८३/८४"), Some(2083));
        assert_eq!(parse_fiscal_year_start("2083-2084"), Some(2083));

        let devanagari_aliases = expand_fiscal_year_aliases("२०८३/८४");
        assert!(devanagari_aliases.contains(&"2083".to_string()));
        assert!(devanagari_aliases.contains(&"2083/84".to_string()));
        assert!(devanagari_aliases.contains(&"2083/084".to_string()));
        assert!(devanagari_aliases.contains(&"2083/2084".to_string()));

        let hyphen_aliases = expand_fiscal_year_aliases("2083-2084");
        assert!(hyphen_aliases.contains(&"2083".to_string()));
        assert!(hyphen_aliases.contains(&"2083/84".to_string()));
        assert!(hyphen_aliases.contains(&"2083/2084".to_string()));

        // Invalid / out-of-range dates
        assert_eq!(infer_bs_fiscal_year_from_date_str("1969-12-31"), None);
        assert_eq!(infer_bs_fiscal_year_from_date_str("2096-01-01"), None);
        assert_eq!(infer_bs_fiscal_year_from_date_str("2026-13-01"), None);
        assert_eq!(infer_bs_fiscal_year_from_date_str("2026-00-10"), None);
        assert_eq!(infer_bs_fiscal_year_from_date_str("2026-10-33"), None);
        assert_eq!(infer_bs_fiscal_year_from_date_str("not-a-date"), None);
        assert_eq!(infer_bs_fiscal_year_from_date_str(""), None);
    }

    #[test]
    fn test_setting_resource_variations_and_future_fy_bills() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "currentFiscalYearId": "fy-uuid-2083",
                    "fiscal_years": [
                        { "id": "fy-uuid-2083", "startDate": "2026-07-17", "isActive": true },
                        { "id": "fy-uuid-2084", "from": "2027-07-17", "isActive": false }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 501, "BA-01-PA-5001", Some("2026-11-01T00:00:00Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 502, "BA-01-PA-5002", Some("2026-11-01T00:00:00Z")),
        );

        // Vehicle 501 billed in 2083/84 AND future 2084/85 -> still counts as NEW in 2083/84
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "501", "BA-01-PA-5001", "fy-uuid-2083", "Membership", "1", None),
        );
        cache.write(
            ResourceName::BillResource,
            2,
            make_bill(2, "501", "BA-01-PA-5001", "fy-uuid-2084", "Advance", "1", None),
        );

        // Vehicle 502 has a bill missing fiscalYearId/fiscalYear, falling back to paidAt/periodStart/periodEnd
        cache.write(
            ResourceName::BillResource,
            3,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicle": { "id": "502", "vehicleNumber": "BA-01-PA-5002" },
                    "paidAt": "2026-08-01T12:00:00Z",
                    "items": [{ "title": "Fee", "amount": 500 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let stats = compute_statistics(None, &cache, &[], test_date());
        assert_eq!(stats.fiscal_year, "2083/84");
        assert_eq!(stats.total_users_year, 2);
        assert_eq!(stats.total_active_users_year, 2);
        assert_eq!(stats.new_users_year, 2);
        assert_eq!(stats.total_inactive_users_year, 0);
    }

    #[test]
    fn test_bill_status_variants_and_vehicle_field_fallbacks() {
        // Empty cache & DB returns zeroes
        let empty_cache = Cache::new();
        let empty_stats = compute_statistics(None, &empty_cache, &[], test_date());
        assert_eq!(empty_stats.fiscal_year, "2083/2084");
        assert_eq!(empty_stats.total_users_year, 0);
        assert_eq!(empty_stats.total_active_users_year, 0);
        assert_eq!(empty_stats.new_users_year, 0);
        assert_eq!(empty_stats.displaced_users_year, 0);
        assert_eq!(empty_stats.total_inactive_users_year, 0);

        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 701, "BA-01-PA-7001", Some("2026-11-01T00:00:00Z")),
        );

        // Ignored statuses with varied casing and whitespace
        for (idx, st) in [" deleted ", "Amended", "ROLLED_BACK"].into_iter().enumerate() {
            cache.write(
                ResourceName::BillResource,
                (idx + 1) as i32,
                make_bill(
                    (idx + 1) as i32,
                    "701",
                    "BA-01-PA-7001",
                    "2083/84",
                    "Fee",
                    "1",
                    Some(st),
                ),
            );
        }

        // Uncached external vehicle billed twice with top-level & PascalCase fields and different formatting
        cache.write(
            ResourceName::BillResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicleId": "EXT-55",
                    "vehicleNumber": "ba 02 pa 5555",
                    "periodStart": "2026-09-01",
                    "status": "PAID"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.write(
            ResourceName::BillResource,
            11,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicle": { "VehicleId": "EXT-55", "VehicleNumber": "BA-02-PA-5555" },
                    "periodEnd": "2026-10-01",
                    "status": "PAID"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let stats = compute_statistics(Some("2083/84"), &cache, &[], test_date());
        // Cached vehicle 701 only had ignored bills -> non-member; external EXT-55 counted once -> active member
        assert_eq!(stats.total_users_year, 1);
        assert_eq!(stats.total_active_users_year, 1);
        assert_eq!(stats.new_users_year, 1);
        assert_eq!(stats.total_inactive_users_year, 0);
    }

    #[test]
    fn test_displaced_vehicles_tagged_at_fallback_tie_breaker_and_historical_config() {
        let mut cache = Cache::new();
        let latest_vehicle = make_vehicle(50, 9001, "LU-548-GA-9001", Some("2026-11-05T11:09:07Z"));
        let old_db_vehicle = make_vehicle(12, 9001, "OLD-LU-9001", None);
        cache.write(ResourceName::VehicleResource, 50, latest_vehicle.clone());
        cache.write(
            ResourceName::VehicleResource,
            51,
            make_vehicle(51, 9002, "LU-548-GA-9002", Some("2026-11-05T11:09:07Z")),
        );

        // Vehicle 9001: older taggedAt (external_content None) says ACTIVE, newer taggedAt referencing old DB config says " displaced " (without isDisplaced boolean)
        cache.write(
            ResourceName::MemberResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "vehicleId": "9001",
                    "vehicleNumber": "LU-548-GA-9001",
                    "status": "ACTIVE",
                    "taggedAt": "2026-11-01T10:00:00Z"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.write(
            ResourceName::MemberResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "vehicleId": "12",
                    "vehicleNumber": "OLD-LU-9001",
                    "status": " displaced ",
                    "taggedAt": "2026-11-10T10:00:00Z"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 9002: same missing timestamp, tie-broken by higher DB id (id: 4 ACTIVE beats id: 3 DISPLACED)
        cache.write(
            ResourceName::MemberResource,
            3,
            make_member(3, "9002", "LU-548-GA-9002", true, "DISPLACED", None),
        );
        cache.write(
            ResourceName::MemberResource,
            4,
            make_member(4, "9002", "LU-548-GA-9002", false, "ACTIVE", None),
        );

        let stats = compute_statistics(
            Some("2083/84"),
            &cache,
            &[old_db_vehicle, latest_vehicle],
            test_date(),
        );
        assert_eq!(stats.displaced_users_year, 1);
    }

    #[actix_web::test]
    async fn test_dashboard_query_variants_and_by_fy_endpoint() {
        let q1 = DashboardQuery {
            fiscal_year: Some(" 2083/84 ".to_string()),
            fiscal_year_camel: Some("2082/83".to_string()),
            fiscal_year_id: Some("uuid".to_string()),
            ..Default::default()
        };
        assert_eq!(q1.requested_fiscal_year(), Some("2083/84"));

        let q2 = DashboardQuery {
            fiscal_year: None,
            fiscal_year_camel: Some(" 2082/83 ".to_string()),
            fiscal_year_id: Some("uuid".to_string()),
            ..Default::default()
        };
        assert_eq!(q2.requested_fiscal_year(), Some("2082/83"));

        let q3 = DashboardQuery {
            fiscal_year: None,
            fiscal_year_camel: None,
            fiscal_year_id: Some("  15f21721-50e8-41af-9596-9d8cdb8d6a16 ".to_string()),
            ..Default::default()
        };
        assert_eq!(
            q3.requested_fiscal_year(),
            Some("15f21721-50e8-41af-9596-9d8cdb8d6a16")
        );

        let q_blank = DashboardQuery {
            fiscal_year: Some("   ".to_string()),
            fiscal_year_camel: None,
            fiscal_year_id: None,
            ..Default::default()
        };
        assert_eq!(q_blank.requested_fiscal_year(), None);

        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 36017, "LU-548-GA-6236", Some("2026-11-05T11:09:07Z")),
        );
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "36017", "LU-548-GA-6236", "2083/84", "Membership", "1", None),
        );

        let s_data = create_mock_server_data_for_tests(cache).await;

        let resp_explicit = get_dashboard_statistics_by_fy(
            web::Path::from("2083/84".to_string()),
            web::Query(DashboardQuery::default()),
            actix_web::test::TestRequest::default().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_explicit.status(), StatusCode::OK);
        let body_explicit = actix_web::body::to_bytes(resp_explicit.into_body()).await.unwrap();
        let parsed_explicit: DashBoardStatistics = serde_json::from_slice(&body_explicit).unwrap();
        assert_eq!(parsed_explicit.fiscal_year, "2083/84");
        assert_eq!(parsed_explicit.total_active_users_year, 1);

        let resp_blank = get_dashboard_statistics_by_fy(
            web::Path::from("   ".to_string()),
            web::Query(DashboardQuery::default()),
            actix_web::test::TestRequest::default().to_http_request(),
            s_data,
        )
        .await;
        assert_eq!(resp_blank.status(), StatusCode::OK);
        let body_blank = actix_web::body::to_bytes(resp_blank.into_body()).await.unwrap();
        let parsed_blank: DashBoardStatistics = serde_json::from_slice(&body_blank).unwrap();
        assert!(parsed_blank.fiscal_year.starts_with("2083/"));
        assert_eq!(parsed_blank.total_active_users_year, 1);
    }

    #[test]
    fn test_real_bill_resource_sample_counts_all_active_members_and_ignores_cancelled() {
        let mut cache = Cache::new();

        // Seed all 7 real SettingResource entries from configuration.
        let real_settings = [
            DatabaseResource {
                id: Some(6),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "arrears-list-rules",
                    "monthlyPaid": {
                        "enabled": true,
                        "fiscalYearId": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                        "billingRuleId": "5"
                    },
                    "paidExpired": {
                        "enabled": true,
                        "billingRuleId": "5"
                    }
                })),
                external_content: None,
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(5),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "linked-fee-rules",
                    "rules": [
                        {
                            "id": "f72c97c7-ddd4-4d35-bbdd-86e4746e57db",
                            "active": true,
                            "fiscalYearId": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                            "linkedFeeHeadId": "21",
                            "sourceFeeHeadId": "3",
                            "oncePerFiscalYear": true
                        },
                        {
                            "id": "f604ebf4-8c7a-4e48-b9c5-40be292dcb7d",
                            "active": true,
                            "fiscalYearId": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                            "linkedFeeHeadId": "36",
                            "sourceFeeHeadId": "25",
                            "oncePerFiscalYear": true
                        }
                    ],
                    "enabled": true
                })),
                external_content: None,
                sangh_branch: None,
            },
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
                            "endDate": "2026-07-16",
                            "startDate": "2025-07-17"
                        }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(7),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "organization-vat",
                    "rate": 13,
                    "enabled": true,
                    "billingEntityIds": ["1"]
                })),
                external_content: None,
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "billing-sms-phone",
                    "phone": "9600331176",
                    "vehicleId": "23437"
                })),
                external_content: Some(json!({
                    "phoneChangeReason": "Number pariwartan bhayeko"
                })),
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "fiscal-year-selector",
                    "yearsBack": 4,
                    "yearsForward": 1,
                    "archivedYears": []
                })),
                external_content: None,
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "tqms-sangh-branch-filter"
                })),
                external_content: None,
                sangh_branch: None,
            },
        ];
        for setting in real_settings {
            let sid = setting.id.unwrap();
            cache.write(ResourceName::SettingResource, sid, setting);
        }

        let sample_vehicles = vec![
            (1, 32940, "lu-4-kha-5334"),
            (2, 36001, "Province-4-56-02-JHA-9922"),
            (3, 35994, "State-2-E-MM-3333"),
            (4, 35993, "State-2-E-GH-3333"),
            (5, 36020, "Province-4-01-001-KHA-0021"),
            (6, 35909, "State-4-D-KK-5656"),
            (7, 31361, "DH-90-GHA-5555"),
            (8, 36004, "State-3-F-AA-0010"),
            (9, 292, "State-2-F-AB-0010"),
            (10, 36040, "KA-09-PHA-9009"),
            (11, 36039, "NA-50-PHA-3690"),
            (12, 36051, "State-4-E-AA-5699"),
            (13, 35986, "State-7-G-TR-3892"),
            (14, 35903, "Province-3-53-01-0-2256"),
            (15, 34442, "Su Pra-03-6-PA-9913"),
            (16, 33053, "KO PRA-11-11-YA-11"),
            (17, 36017, "LU-548-GA-6237"),
            (18, 36028, "Province-3-02-59-JHA-9988"),
            (19, 35997, "Province-4-23-45-GA-3320"),
            (20, 36003, "Province-5-53-21-GA-0099"),
            (21, 36002, "Ga Pra-15-23-KHA-5555"),
            (22, 35999, "State-3-D-HN-9866"),
            (23, 34473, "Ma Pra-11-11-PHA-1110"),
            (24, 36053, "State-3-G-JJ-0765"),
            (25, 36012, "State-7-F-GJ-0768"),
            (26, 36005, "DH-288-PHA-3214"),
            (27, 35953, "State-3-E-YY-3000"),
            (28, 36047, "State-5-G-BB-0456"),
            (29, 36026, "State-3-C1-GH-5556"),
            (30, 36048, "KA-02-GHA-0006"),
            (31, 36049, "State-4-H-RR-5677"),
            (32, 63646, "Ba Pra-03-001-KHA-5642"),
            (33, 36029, "BHE-02-JHA-0202"),
            (34, 31532, "DH-02-JHA-223"),
            (35, 36046, "Province-2-23-349-BA-3333"),
            (36, 1898, "BA-22-JA-3333"),
            (37, 36036, "Province-4-56-02-JHA-2233"),
            (38, 36030, "State-3-I1-ER-0928"),
            (39, 36009, "STATE-3-E-DD-9987"),
            (40, 290, "State-4-G-AB-1101"),
            (41, 2933, "BA-20-JA-5555"),
            (42, 25826, "RA-333-PHA-4433"),
            (43, 31676, "Province-3-33-333-KHA-3331"),
            (44, 35964, "State-4-J1-UU-3333"),
            (45, 31850, "State-3-B-VV-0011"),
            (46, 28751, "BA-01-JHA-01"),
            (47, 773, "BA-09-KHA-5555"),
            // Vehicles whose only bills are CANCELLED
            (48, 36027, "Ba Pra-57-122-GA-2850"),
            (49, 36031, "State-2-F-AB-9767"),
        ];

        for (db_id, vid, num) in sample_vehicles {
            cache.write(
                ResourceName::VehicleResource,
                db_id,
                make_vehicle(db_id, vid, num, Some("2026-11-05T11:09:07Z")),
            );
        }

        let uuid_fy = "15f21721-50e8-41af-9596-9d8cdb8d6a16";
        let sample_bills = vec![
            (28, "32940", "lu-4-kha-5334", "2083/84", None),
            (26, "32940", "lu-4-kha-5334", "2083/84", None),
            (23, "32940", "lu-4-kha-5334", "2083/84", None),
            (22, "32940", "lu-4-kha-5334", "2083/84", None),
            (25, "32940", "lu-4-kha-5334", "2083/84", None),
            (24, "32940", "lu-4-kha-5334", "2083/84", None),
            (46, "36001", "Province-4-56-02-JHA-9922", uuid_fy, None),
            (38, "35994", "State-2-E-MM-3333", uuid_fy, None),
            (39, "35994", "State-2-E-MM-3333", uuid_fy, None),
            (29, "35993", "State-2-E-GH-3333", uuid_fy, None),
            (16, "35993", "State-2-E-GH-3333", uuid_fy, None),
            (44, "35993", "State-2-E-GH-3333", uuid_fy, None),
            (45, "35993", "State-2-E-GH-3333", uuid_fy, None),
            (50, "35993", "State-2-E-GH-3333", uuid_fy, None),
            (69, "36020", "Province-4-01-001-KHA-0021", uuid_fy, None),
            (74, "36020", "Province-4-01-001-KHA-0021", uuid_fy, None),
            (81, "36020", "Province-4-01-001-KHA-0021", uuid_fy, None),
            (78, "36020", "Province-4-01-001-KHA-0021", uuid_fy, None),
            (72, "36020", "Province-4-01-001-KHA-0021", uuid_fy, Some("CANCELLED")),
            (51, "35909", "State-4-D-KK-5656", uuid_fy, None),
            (54, "35909", "State-4-D-KK-5656", uuid_fy, None),
            (55, "35909", "State-4-D-KK-5656", uuid_fy, None),
            (18, "31361", "DH-90-GHA-5555", uuid_fy, None),
            (21, "36004", "State-3-F-AA-0010", uuid_fy, None),
            (15, "36004", "State-3-F-AA-0010", uuid_fy, None),
            (30, "36004", "State-3-F-AA-0010", uuid_fy, None),
            (43, "36004", "State-3-F-AA-0010", uuid_fy, None),
            (42, "36004", "State-3-F-AA-0010", uuid_fy, None),
            (41, "36004", "State-3-F-AA-0010", uuid_fy, None),
            (61, "292", "State-1-F-AB-0010", uuid_fy, None),
            (63, "292", "State-2-F-AB-0010", uuid_fy, None),
            (59, "292", "State-1-F-AB-0010", uuid_fy, None),
            (92, "VH-101", "KA-09-PHA-9009", "2083/84", None),
            (93, "VH-101", "KA-09-PHA-9009", "2083/84", None),
            (94, "VH-101", "KA-09-PHA-9009", "2083/2084", None),
            (95, "36039", "KA-09-PHA-9009", "2083/2084", None),
            (97, "36040", "KA-09-PHA-9009", uuid_fy, None),
            (98, "36040", "KA-09-PHA-9009", uuid_fy, None),
            (99, "36040", "KA-09-PHA-9008", uuid_fy, None),
            (105, "36040", "KA-09-PHA-9008", uuid_fy, None),
            (116, "36051", "State-4-E-AA-5699", uuid_fy, None),
            (103, "36039", "NA-50-PHA-3690", "2083/2084", None),
            (79, "35986", "State-7-G-TR-3892", uuid_fy, None),
            (80, "35986", "State-7-G-TR-3892", uuid_fy, None),
            (82, "35986", "State-7-G-TR-3892", uuid_fy, None),
            (70, "35986", "State-7-G-TR-3892", uuid_fy, None),
            (71, "35986", "State-7-G-TR-3892", uuid_fy, None),
            (13, "35903", "Province-3-53-01-0-2256", uuid_fy, None),
            (12, "35903", "Province-3-53-01-0-2256", uuid_fy, None),
            (11, "35903", "Province-3-53-01-0-2256", uuid_fy, None),
            (33, "34442", "Su Pra-03-6-PA-9913", uuid_fy, None),
            (75, "33053", "KO PRA-11-11-YA-11", uuid_fy, None),
            (115, "36017", "LU-548-GA-6237", uuid_fy, None),
            (57, "36017", "LU-548-GA-6236", uuid_fy, None),
            (58, "36017", "LU-548-GA-6236", uuid_fy, None),
            (85, "36028", "Province-3-02-59-JHA-9988", uuid_fy, None),
            (108, "36028", "Province-3-02-59-JHA-9988", uuid_fy, None),
            (35, "35997", "Ga Pra-23-45-GA-3320", uuid_fy, None),
            (36, "35997", "Ga Pra-23-45-GA-3320", uuid_fy, None),
            (37, "35997", "Province-4-23-45-GA-3320", uuid_fy, None),
            (34, "35997", "Ga Pra-23-45-GA-3320", uuid_fy, None),
            (7, "35997", "Ga Pra-23-45-GA-3320", uuid_fy, None),
            (5, "36003", "Province-5-53-21-GA-0099", uuid_fy, None),
            (4, "36002", "Ga Pra-15-23-KHA-5555", uuid_fy, None),
            (8, "35999", "State-3-D-HN-9865", uuid_fy, None),
            (9, "35999", "State-3-D-HN-9866", uuid_fy, None),
            (14, "35999", "State-3-D-HN-9866", uuid_fy, None),
            (49, "35999", "State-3-D-HN-9866", uuid_fy, None),
            (10, "35999", "State-3-D-HN-9865", uuid_fy, None),
            (91, "34473", "Ma Pra-11-11-PHA-1110", uuid_fy, None),
            (114, "36053", "State-3-G-JJ-0765", uuid_fy, None),
            (62, "36012", "State-7-F-GJ-0767", uuid_fy, None),
            (65, "36012", "State-7-F-GJ-0768", uuid_fy, None),
            (68, "36012", "State-7-F-GJ-0768", uuid_fy, None),
            (64, "36012", "State-7-F-GJ-0767", uuid_fy, None),
            (48, "36005", "DH-288-PHA-3213", uuid_fy, None),
            (32, "36005", "DH-288-PHA-3214", uuid_fy, None),
            (52, "35953", "State-3-E-YY-3000", uuid_fy, None),
            (106, "36047", "State-5-G-BB-0456", uuid_fy, None),
            (77, "36026", "State-3-C1-GH-5556", uuid_fy, None),
            (109, "36048", "KA-02-GHA-0006", uuid_fy, None),
            (117, "36048", "KA-02-GHA-0006", uuid_fy, None),
            (111, "36049", "State-4-H-RR-5677", uuid_fy, None),
            (112, "36049", "State-4-H-RR-5677", uuid_fy, None),
            (1, "63646", "Ba Pra-03-001-KHA-5642", "2", None),
            (87, "36029", "BHE-02-JHA-0202", uuid_fy, None),
            (118, "31532", "DH-02-JHA-222", uuid_fy, None),
            (100, "31532", "DH-02-JHA-222", uuid_fy, None),
            (101, "31532", "DH-02-JHA-223", uuid_fy, None),
            (96, "31532", "DH-02-JHA-222", uuid_fy, None),
            (102, "31532", "DH-02-JHA-223", uuid_fy, None),
            (104, "36046", "Province-2-23-349-BA-3333", uuid_fy, None),
            (3, "1898", "BA-22-JA-3333", uuid_fy, None),
            (90, "36036", "Province-4-56-02-JHA-2233", uuid_fy, None),
            (88, "36030", "State-3-I1-ER-0928", uuid_fy, None),
            (53, "36009", "STATE-3-E-DD-9987", uuid_fy, None),
            (56, "290", "State-4-G-AB-1101", uuid_fy, None),
            (31, "2933", "BA-20-JA-5555", uuid_fy, None),
            (47, "25826", "RA-333-PHA-4433", uuid_fy, None),
            (107, "31676", "Province-3-33-333-KHA-3331", uuid_fy, None),
            (19, "35964", "State-4-J1-UU-3333", uuid_fy, None),
            (67, "31850", "State-3-B-VV-0011", uuid_fy, None),
            (84, "28751", "BA-01-JHA-01", uuid_fy, None),
            (2, "773", "BA-09-KHA-5555", uuid_fy, None),
            // Cancelled bills for vehicles with no other valid bills
            (86, "36027", "Ba Pra-57-122-GA-2850", uuid_fy, Some("CANCELLED")),
            (89, "36031", "State-2-F-AB-9767", uuid_fy, Some("CANCELLED")),
        ];

        for (bill_id, vid, num, fy, status) in sample_bills {
            let mut bill = make_bill(bill_id, vid, num, fy, "Fee", "1", status);
            if fy == uuid_fy || fy == "2" {
                if let Some(Value::Object(ref mut map)) = bill.inner_content {
                    map.insert("periodStart".to_string(), json!("2026-11-16"));
                }
            }
            cache.write(ResourceName::BillResource, bill_id, bill);
        }

        // Verify all 47 unique active vehicles are counted regardless of query format,
        // and the 2 cancelled-only vehicles remain inactive.
        for requested in [
            None,
            Some("2082/83"),
            Some("2083"),
            Some("2083/84"),
            Some("2083/2084"),
            Some(uuid_fy),
        ] {
            let stats = compute_statistics(requested, &cache, &[], test_date());
            assert_eq!(stats.total_users_year, 47);
            assert_eq!(
                stats.total_active_users_year, 47,
                "active mismatch for {:?}",
                requested
            );
            assert_eq!(stats.new_users_year, 47);
            assert_eq!(stats.total_inactive_users_year, 0);
        }

        // Verify rule IDs in linked-fee-rules are never registered as fiscal years
        let settings_only = cache.read_all(ResourceName::SettingResource).unwrap();
        let fy_check = FiscalYearConfig::from_settings(&settings_only);
        assert!(
            !fy_check.has_ranked_group("f72c97c7-ddd4-4d35-bbdd-86e4746e57db"),
            "linked-fee-rules rule id must not be treated as a fiscal year"
        );

        // Even if SettingResource had an arbitrary unparsed label for uuid_fy,
        // periodStart AD-to-BS conversion ("2026-11-16" -> "2083-08-01" -> "2083/84") still matches all 47.
        cache.write(
            ResourceName::SettingResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "fiscal-year-management",
                    "fiscalYears": [
                        { "id": uuid_fy, "name": "Current FY", "status": "ACTIVE" }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        for requested in [None, Some("2083"), Some("2083/84"), Some(uuid_fy)] {
            let stats = compute_statistics(requested, &cache, &[], test_date());
            assert_eq!(stats.total_active_users_year, 47);
        }

        // Verify auditHistory cancellation without top-level status is also ignored
        cache.write(
            ResourceName::BillResource,
            999,
            DatabaseResource {
                id: Some(999),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicle": { "id": "36031", "vehicleNumber": "State-2-F-AB-9767" },
                    "billingDate": "2026-11-06",
                    "fiscalYearId": uuid_fy,
                    "auditHistory": [{ "action": "CANCELLED", "reason": "mistake" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let stats_audit = compute_statistics(Some("2083/84"), &cache, &[], test_date());
        assert_eq!(stats_audit.total_active_users_year, 47);
    }

    #[test]
    fn test_migrated_billing_rule_fiscal_year_and_schema_v1_setting_resource() {
        let mut cache = Cache::new();
        let uuid_fy = "15f21721-50e8-41af-9596-9d8cdb8d6a16";

        // Migrated BillingRuleResource using fiscalYear: "2082/2083"
        cache.write(
            ResourceName::BillingRuleResource,
            24,
            DatabaseResource {
                id: Some(24),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "scope": "COMMON",
                    "amount": 0,
                    "period": null,
                    "status": "ACTIVE",
                    "feeHead": { "id": 23, "name": "तेश्रो पक्ष दुर्घटना सेवा सहयोग" },
                    "validity": "SAME_DAY",
                    "frequency": "ONE_TIME",
                    "fiscalYear": "2082/2083",
                    "resourceType": "BILLING_RULE",
                    "effectiveDate": "2026-11-01",
                    "billingEntityId": 1,
                    "meetingReference": "Testing Rule",
                    "vehicleCategoryId": null
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Unified schemaVersion 1 SettingResource where linkedFeeRules rule UUID must not pollute setting_year_to_id
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "vat": { "rate": 13, "enabled": true, "billingEntityIds": ["1"] },
                    "arrears": {
                        "monthlyPaid": {
                            "enabled": true,
                            "fiscalYearId": uuid_fy,
                            "billingRuleId": "5"
                        },
                        "paidExpired": { "enabled": true, "billingRuleId": "5" }
                    },
                    "fiscalYear": {
                        "selector": { "yearsBack": 4, "yearsForward": 1, "archivedYears": [] },
                        "activeFiscalYears": []
                    },
                    "SanghBranch": "Loadboard sthaniya",
                    "schemaVersion": 1,
                    "linkedFeeRules": {
                        "rules": [
                            {
                                "id": "f72c97c7-ddd4-4d35-bbdd-86e4746e57db",
                                "active": true,
                                "fiscalYear": "2082/2083",
                                "linkedFeeHeadId": "21",
                                "sourceFeeHeadId": "3",
                                "oncePerFiscalYear": true
                            }
                        ],
                        "enabled": true
                    },
                    "displacedTagging": { "enabled": true },
                    "receiptCancelWindow": { "hours": 24, "enabled": false },
                    "insuranceEligibility": { "enabled": false, "ruleIds": [], "minPaidRules": 1 }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let settings_only = cache.read_all(ResourceName::SettingResource).unwrap();
        let fy_check = FiscalYearConfig::from_settings(&settings_only);
        assert!(
            !fy_check.has_ranked_group("f72c97c7-ddd4-4d35-bbdd-86e4746e57db"),
            "linkedFeeRules rule id must not be registered as a fiscal year"
        );
        assert!(
            !fy_check.setting_year_to_id.contains_key(&2082),
            "linkedFeeRules rule id must not pollute setting_year_to_id"
        );

        for (id, vid, num) in [
            (1, 1001i64, "BA-01-PA-1001"),
            (2, 1002i64, "BA-01-PA-1002"),
            (3, 1003i64, "BA-01-PA-1003"),
            (4, 1004i64, "BA-01-PA-1004"),
        ] {
            cache.write(
                ResourceName::VehicleResource,
                id,
                make_vehicle(id, vid, num, None),
            );
        }

        // Bill 1 uses migrated "fiscalYear": "2082/2083"
        let mut b1 = make_bill(1, "1001", "BA-01-PA-1001", "2082/2083", "Fee", "1", None);
        if let Some(Value::Object(ref mut m)) = b1.inner_content {
            m.remove("fiscalYearId");
            m.insert("fiscalYear".to_string(), json!("2082/2083"));
            m.insert("periodStart".to_string(), json!("2025-10-10"));
        }
        cache.write(ResourceName::BillResource, 1, b1);

        // Bill 2 uses short "fiscalYear": "2082/83"
        let mut b2 = make_bill(2, "1002", "BA-01-PA-1002", "2082/83", "Fee", "1", None);
        if let Some(Value::Object(ref mut m)) = b2.inner_content {
            m.remove("fiscalYearId");
            m.insert("fiscalYear".to_string(), json!("2082/83"));
            m.insert("periodStart".to_string(), json!("2025-10-12"));
        }
        cache.write(ResourceName::BillResource, 2, b2);

        // Bill 3 uses legacy UUID fiscalYearId mapped via BS 2082 periodStart
        let mut b3 = make_bill(3, "1003", "BA-01-PA-1003", uuid_fy, "Fee", "1", None);
        if let Some(Value::Object(ref mut m)) = b3.inner_content {
            m.insert("periodStart".to_string(), json!("2025-10-15"));
        }
        cache.write(ResourceName::BillResource, 3, b3);

        for requested in [None, Some("2082/2083"), Some("2082/83"), Some(uuid_fy)] {
            let stats = compute_statistics(requested, &cache, &[], test_date());
            assert_eq!(stats.total_users_year, 3, "total mismatch for {requested:?}");
            assert_eq!(
                stats.total_active_users_year, 3,
                "active mismatch for {requested:?}"
            );
            assert_eq!(stats.new_users_year, 3, "new mismatch for {requested:?}");
            assert_eq!(
                stats.total_inactive_users_year, 0,
                "inactive mismatch for {requested:?}"
            );
        }
    }

    #[test]
    fn test_migrated_billing_rule_fallback_with_unmapped_setting_uuid_and_fiscal_year_bills() {
        let mut cache = Cache::new();
        let uuid_fy = "15f21721-50e8-41af-9596-9d8cdb8d6a16";

        // SettingResource has empty activeFiscalYears and an unmapped UUID in arrears.monthlyPaid
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "arrears": {
                        "monthlyPaid": {
                            "enabled": true,
                            "fiscalYearId": uuid_fy,
                            "billingRuleId": "5"
                        }
                    },
                    "fiscalYear": { "activeFiscalYears": [] },
                    "schemaVersion": 1
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Migrated active BillingRuleResource provides the authoritative fiscalYear "2082/2083"
        cache.write(
            ResourceName::BillingRuleResource,
            24,
            DatabaseResource {
                id: Some(24),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "status": "ACTIVE",
                    "fiscalYear": "2082/2083",
                    "resourceType": "BILLING_RULE"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 2001, "BA-02-PA-2001", None),
        );
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 2002, "BA-02-PA-2002", None),
        );

        let mut bill = make_bill(1, "2001", "BA-02-PA-2001", "2082/2083", "Fee", "1", None);
        if let Some(Value::Object(ref mut m)) = bill.inner_content {
            m.remove("fiscalYearId");
            m.insert("fiscalYear".to_string(), json!("2082/2083"));
        }
        cache.write(ResourceName::BillResource, 1, bill);

        let stats = compute_statistics(None, &cache, &[], test_date());
        assert_eq!(stats.fiscal_year, "2082/2083");
        assert_eq!(stats.total_users_year, 1);
        assert_eq!(stats.total_active_users_year, 1);
        assert_eq!(stats.new_users_year, 1);
        assert_eq!(stats.total_inactive_users_year, 0);
    }

    #[test]
    fn test_schema_v1_setting_resource_active_fiscal_years_strings() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "fiscalYear": {
                        "selector": { "yearsBack": 4, "yearsForward": 1 },
                        "activeFiscalYears": ["2082/2083"]
                    },
                    "schemaVersion": 1
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 3001, "GA-01-PA-3001", None),
        );
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 3002, "GA-01-PA-3002", None),
        );

        let mut b1 = make_bill(1, "3001", "GA-01-PA-3001", "2082/2083", "Fee", "1", None);
        if let Some(Value::Object(ref mut m)) = b1.inner_content {
            m.remove("fiscalYearId");
            m.insert("fiscalYear".to_string(), json!("2082/2083"));
        }
        cache.write(ResourceName::BillResource, 1, b1);

        let mut b2 = make_bill(2, "3002", "GA-01-PA-3002", "2082/83", "Fee", "1", None);
        if let Some(Value::Object(ref mut m)) = b2.inner_content {
            m.remove("fiscalYearId");
            m.insert("fiscalYear".to_string(), json!("2082/83"));
        }
        cache.write(ResourceName::BillResource, 2, b2);

        let stats = compute_statistics(None, &cache, &[], test_date());
        assert_eq!(stats.fiscal_year, "2082/2083");
        assert_eq!(stats.total_users_year, 2);
        assert_eq!(stats.total_active_users_year, 2);
        assert_eq!(stats.new_users_year, 2);
        assert_eq!(stats.total_inactive_users_year, 0);
    }

    #[test]
    fn test_nested_schema_v1_settings_billing_access_ignored_and_displaced_tagging_toggle() {
        let mut cache = Cache::new();
        let make_nested_setting = |displaced_enabled: bool| DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(json!({
                "billing": {
                    "vat": { "rate": 13, "enabled": true, "billingEntityIds": ["1"] },
                    "arrears": {
                        "monthlyPaid": { "enabled": true, "fiscalYear": "2083/84", "billingRuleId": "45" },
                        "paidExpired": { "enabled": true, "billingRuleId": "5" }
                    },
                    "linkedFeeRules": {
                        "enabled": true,
                        "rules": [
                            { "id": "r1", "active": true, "fiscalYear": "2082/83", "linkedFeeHeadId": "21", "sourceFeeHeadId": "3", "oncePerFiscalYear": true }
                        ]
                    }
                },
                "fiscalYear": {
                    "selector": { "yearsBack": 4, "yearsForward": 1, "archivedYears": [] },
                    "billingAccess": {
                        "nextYear": null,
                        "previousYear": {
                            "status": "CLOSED",
                            "updatedAt": "2026-11-22T12:08:22.422Z",
                            "updatedBy": "System Administrator",
                            "fiscalYear": "2082/83"
                        }
                    }
                },
                "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } },
                "vehicleManagement": {
                    "displacedTagging": { "enabled": displaced_enabled }
                },
                "schemaVersion": 1
            })),
            external_content: None,
            sangh_branch: None,
        };

        cache.write(ResourceName::SettingResource, 1, make_nested_setting(true));
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_vehicle(1, 4001, "GA-01-PA-4001", Some("2026-11-01T00:00:00Z")),
        );
        cache.write(
            ResourceName::VehicleResource,
            2,
            make_vehicle(2, 4002, "GA-01-PA-4002", Some("2025-11-01T00:00:00Z")),
        );
        cache.write(
            ResourceName::BillResource,
            1,
            make_bill(1, "4001", "GA-01-PA-4001", "2083/84", "Fee", "1", Some("PAID")),
        );
        cache.write(
            ResourceName::BillResource,
            2,
            make_bill(2, "4002", "GA-01-PA-4002", "2082/83", "Fee", "1", Some("PAID")),
        );
        cache.write(
            ResourceName::MemberResource,
            10,
            make_member(10, "4002", "GA-01-PA-4002", true, "DISPLACED", Some("2026-11-10T00:00:00Z")),
        );

        let stats_enabled = compute_statistics(None, &cache, &[], test_date());
        // billingAccess.previousYear ("2082/83") must NOT override monthlyPaid.fiscalYear ("2083/84")
        assert_eq!(stats_enabled.fiscal_year, "2083/84");
        assert_eq!(stats_enabled.total_users_year, 2);
        assert_eq!(stats_enabled.total_active_users_year, 1);
        assert_eq!(stats_enabled.total_inactive_users_year, 1);
        assert_eq!(stats_enabled.displaced_users_year, 1);

        // When displacedTagging is disabled in SettingResource, displaced count must drop to 0
        cache.write(ResourceName::SettingResource, 1, make_nested_setting(false));
        let stats_disabled = compute_statistics(None, &cache, &[], test_date());
        assert_eq!(stats_disabled.fiscal_year, "2083/84");
        assert_eq!(stats_disabled.displaced_users_year, 0);
    }

    #[actix_web::test]
    async fn test_fiscal_year_change_updates_members_for_selected_range_and_does_not_merge_explicit_fy_with_period_start()
    {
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

        // Vehicle 1001 billed explicitly in "2081/2082"
        cache.write(
            ResourceName::BillResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "total": 1000,
                    "vehicle": { "id": "1001", "vehicleNumber": "BA-01-PA-1001" },
                    "fiscalYear": "2081/2082",
                    "billingDate": "2024-11-27",
                    "periodStart": "2024-11-27",
                    "billingType": "MEMBERSHIP"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 1002 billed explicitly in "2082/2083", EVEN THOUGH periodStart is "2026-11-27" (BS 2083/84)
        cache.write(
            ResourceName::BillResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "total": 1000,
                    "vehicle": { "id": "1002", "vehicleNumber": "BA-01-PA-1002" },
                    "fiscalYear": "2082/2083",
                    "billingDate": "2026-11-27",
                    "periodStart": "2026-11-27",
                    "billingType": "MEMBERSHIP"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 1003 billed explicitly in "2083/2084"
        cache.write(
            ResourceName::BillResource,
            3,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "total": 1000,
                    "vehicle": { "id": "1003", "vehicleNumber": "BA-01-PA-1003" },
                    "fiscalYear": "2083/2084",
                    "billingDate": "2026-11-27",
                    "periodStart": "2026-11-27",
                    "billingType": "MEMBERSHIP"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Member displaced in BS 2083/84 ("2026-11-27") must appear in 2083/84, NOT in earlier FYs
        cache.write(
            ResourceName::MemberResource,
            10,
            make_member(
                10,
                "1002",
                "BA-01-PA-1002",
                true,
                "DISPLACED",
                Some("2026-11-27T00:00:00Z"),
            ),
        );

        // Verify compute_statistics includes all unique billed vehicles in total irrespective of FY,
        // while active and inactive metrics change dynamically per selected fiscal year.
        let s_2080 = compute_statistics(Some("2080/2081"), &cache, &[], test_date());
        assert_eq!(
            (
                s_2080.total_users_year,
                s_2080.total_active_users_year,
                s_2080.new_users_year,
                s_2080.total_inactive_users_year,
                s_2080.displaced_users_year
            ),
            (3, 0, 0, 3, 0)
        );

        let s_2081 = compute_statistics(Some("2081/2082"), &cache, &[], test_date());
        assert_eq!(
            (
                s_2081.total_users_year,
                s_2081.total_active_users_year,
                s_2081.new_users_year,
                s_2081.total_inactive_users_year,
                s_2081.displaced_users_year
            ),
            (3, 1, 1, 2, 0)
        );

        let s_2082 = compute_statistics(Some("2082/2083"), &cache, &[], test_date());
        assert_eq!(
            (
                s_2082.total_users_year,
                s_2082.total_active_users_year,
                s_2082.new_users_year,
                s_2082.total_inactive_users_year,
                s_2082.displaced_users_year
            ),
            (3, 1, 1, 2, 0)
        );

        let s_2083 = compute_statistics(Some("2083/2084"), &cache, &[], test_date());
        assert_eq!(
            (
                s_2083.total_users_year,
                s_2083.total_active_users_year,
                s_2083.new_users_year,
                s_2083.total_inactive_users_year,
                s_2083.displaced_users_year
            ),
            (3, 1, 1, 2, 1)
        );

        // Verify HTTP routes with slash-separated, hyphenated, percent-encoded, and bare year params
        let s_data = create_mock_server_data_for_tests(cache).await;
        let app = actix_web::test::init_service(
            actix_web::App::new().app_data(s_data).service(
                web::scope("/api/v1/dashboard")
                    .route("/statistics", web::get().to(get_dashboard_statistics))
                    .route(
                        "/statistics/{fiscal_year:.*}",
                        web::get().to(get_dashboard_statistics_by_fy),
                    ),
            ),
        )
        .await;

        let route_expectations = [
            ("/api/v1/dashboard/statistics/2080/2081", (3, 0, 0, 3, 0)),
            ("/api/v1/dashboard/statistics/2081/2082", (3, 1, 1, 2, 0)),
            ("/api/v1/dashboard/statistics/2082/2083", (3, 1, 1, 2, 0)),
            ("/api/v1/dashboard/statistics/2082-2083", (3, 1, 1, 2, 0)),
            ("/api/v1/dashboard/statistics/2082%2F2083", (3, 1, 1, 2, 0)),
            ("/api/v1/dashboard/statistics/2082", (3, 1, 1, 2, 0)),
            ("/api/v1/dashboard/statistics/2083/2084", (3, 1, 1, 2, 1)),
        ];

        for (uri, expected) in route_expectations {
            let resp = actix_web::test::call_service(
                &app,
                actix_web::test::TestRequest::get().uri(uri).to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "failed route {uri}");
            let parsed: DashBoardStatistics = actix_web::test::read_body_json(resp).await;
            assert_eq!(
                (
                    parsed.total_users_year,
                    parsed.total_active_users_year,
                    parsed.new_users_year,
                    parsed.total_inactive_users_year,
                    parsed.displaced_users_year
                ),
                expected,
                "stats mismatch for {uri}"
            );
        }
    }

    #[actix_web::test]
    async fn test_dashboard_statistics_enforces_tenant_isolation_and_superadmin_filter() {
        use actix_web::HttpMessage;
        let mut cache = Cache::new();

        let with_branch = |mut res: DatabaseResource, branch: &str| {
            if let Some(serde_json::Value::Object(ref mut map)) = res.inner_content {
                map.insert("SanghBranch".to_string(), json!(branch));
            }
            res.sangh_branch = Some(branch.to_string());
            res
        };

        cache.write(
            ResourceName::VehicleResource,
            1,
            with_branch(
                make_vehicle(1, 9101, "BA-01-PA-9101", Some("2026-11-05T11:09:07Z")),
                "Branch Alpha",
            ),
        );
        cache.write(
            ResourceName::BillResource,
            101,
            with_branch(
                make_bill(101, "9101", "BA-01-PA-9101", "2083/84", "Fee", "1", None),
                "Branch Alpha",
            ),
        );

        cache.write(
            ResourceName::VehicleResource,
            2,
            with_branch(
                make_vehicle(2, 9102, "LU-02-KHA-9102", Some("2026-11-05T11:09:07Z")),
                "Branch Beta",
            ),
        );
        cache.write(
            ResourceName::BillResource,
            102,
            with_branch(
                make_bill(102, "9102", "LU-02-KHA-9102", "2083/84", "Fee", "1", None),
                "Branch Beta",
            ),
        );
        cache.write(
            ResourceName::VehicleResource,
            3,
            with_branch(
                make_vehicle(3, 9103, "LU-02-KHA-9103", Some("2026-11-05T11:09:07Z")),
                "Branch Beta",
            ),
        );
        cache.write(
            ResourceName::BillResource,
            103,
            with_branch(
                make_bill(103, "9103", "LU-02-KHA-9103", "2083/84", "Fee", "1", None),
                "Branch Beta",
            ),
        );

        let s_data = create_mock_server_data_for_tests(cache).await;

        let admin_alpha_req = actix_web::test::TestRequest::default().to_http_request();
        admin_alpha_req.extensions_mut().insert(crate::auth::Claims {
            sub: "alpha@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(10),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("branch-alpha".to_string()),
            sangh_branch: Some("Branch Alpha".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let spoof_resp = get_dashboard_statistics(
            web::Query(DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                sangh_branch: Some("Branch Beta".to_string()),
                ..Default::default()
            }),
            admin_alpha_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(spoof_resp.status(), StatusCode::OK);
        let spoof_stats: DashBoardStatistics =
            serde_json::from_slice(&actix_web::body::to_bytes(spoof_resp.into_body()).await.unwrap())
                .unwrap();
        assert_eq!(spoof_stats.total_users_year, 1);
        assert_eq!(spoof_stats.total_active_users_year, 1);

        let make_super_req = || {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: "root@platform.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: crate::roles::Roles::SuperAdmin,
                user_id: Some(1),
                jti: None,
                role_name: Some("SuperAdmin".to_string()),
                tenant_id: None,
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        let super_all_resp = get_dashboard_statistics(
            web::Query(DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                ..Default::default()
            }),
            make_super_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(super_all_resp.status(), StatusCode::OK);
        let super_all_stats: DashBoardStatistics = serde_json::from_slice(
            &actix_web::body::to_bytes(super_all_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(super_all_stats.total_users_year, 3);
        assert_eq!(super_all_stats.total_active_users_year, 3);

        let super_beta_resp = get_dashboard_statistics(
            web::Query(DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                sangh_branch: Some("Branch Beta".to_string()),
                ..Default::default()
            }),
            make_super_req(),
            s_data,
        )
        .await;
        assert_eq!(super_beta_resp.status(), StatusCode::OK);
        let super_beta_stats: DashBoardStatistics = serde_json::from_slice(
            &actix_web::body::to_bytes(super_beta_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(super_beta_stats.total_users_year, 2);
        assert_eq!(super_beta_stats.total_active_users_year, 2);
    }

    #[actix_web::test]
    async fn test_dashboard_statistics_counts_displaced_vehicle_resources_within_tenant_without_duplicates() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "displacedTagging": { "enabled": true }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Displaced VehicleResource (tags + metadata.isDisplaced) WITH matching MemberResource -> must count once
        cache.write(
            ResourceName::VehicleResource,
            10957,
            DatabaseResource {
                id: Some(10957),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36099,
                    "VehicleNumber": "State-2-H1-OO-4545",
                    "sanghBranch": "Branch Alpha",
                    "Registration": { "Status": "DEREGISTERED" },
                    "isBlacklisted": true,
                    "metadata": {
                        "tags": ["blacklisted", "displaced"],
                        "isDisplaced": true
                    }
                })),
                external_content: Some(json!({ "createdTime": "2026-12-01T00:00:00Z" })),
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        cache.write(
            ResourceName::MemberResource,
            2001,
            DatabaseResource {
                id: Some(2001),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "vehicleId": "36099",
                    "vehicleNumber": "State-2-H1-OO-4545",
                    "isDisplaced": true,
                    "status": "DISPLACED",
                    "sanghBranch": "Branch Alpha"
                })),
                external_content: Some(json!({ "createdTime": "2026-12-05T00:00:00Z" })),
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );

        // 2. Non-member displaced VehicleResource (only tags / metadata.isDisplaced, no MemberResource)
        cache.write(
            ResourceName::VehicleResource,
            8785,
            DatabaseResource {
                id: Some(8785),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36064,
                    "VehicleNumber": "Ga Pra-12-12-GHA-1223",
                    "sanghBranch": "Branch Alpha",
                    "Registration": { "Status": "ACTIVE" },
                    "metadata": {
                        "tags": ["displaced"],
                        "isDisplaced": true
                    }
                })),
                external_content: Some(json!({ "createdTime": "2026-12-01T00:00:00Z" })),
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );

        // 3. Displaced VehicleResource in a DIFFERENT tenant -> excluded for Branch Alpha
        cache.write(
            ResourceName::VehicleResource,
            99901,
            DatabaseResource {
                id: Some(99901),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 99901,
                    "VehicleNumber": "BA-99-KA-9901",
                    "sanghBranch": "Branch Beta",
                    "Registration": { "Status": "ACTIVE" },
                    "metadata": {
                        "tags": ["displaced"],
                        "isDisplaced": true
                    }
                })),
                external_content: Some(json!({ "createdTime": "2026-12-01T00:00:00Z" })),
                sangh_branch: Some("Branch Beta".to_string()),
            },
        );

        let alpha_stats = compute_statistics_with_query_and_tenant(
            &DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                ..Default::default()
            },
            &cache,
            &[],
            test_date(),
            &narayani_core::TenantContext::tenant("Branch Alpha"),
        );
        assert_eq!(alpha_stats.displaced_users_year, 2);

        let s_data = create_mock_server_data_for_tests(cache).await;
        use actix_web::HttpMessage;
        let alpha_req = actix_web::test::TestRequest::default().to_http_request();
        alpha_req.extensions_mut().insert(crate::auth::Claims {
            sub: "admin@alpha.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(10),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("branch-alpha".to_string()),
            sangh_branch: Some("Branch Alpha".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let http_resp = get_dashboard_statistics(
            web::Query(DashboardQuery {
                fiscal_year: Some("2083/84".to_string()),
                ..Default::default()
            }),
            alpha_req,
            s_data,
        )
        .await;
        assert_eq!(http_resp.status(), StatusCode::OK);
        let http_stats: DashBoardStatistics = serde_json::from_slice(
            &actix_web::body::to_bytes(http_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(http_stats.displaced_users_year, 2);
    }
}
