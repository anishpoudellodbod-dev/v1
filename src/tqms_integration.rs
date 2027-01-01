use crate::resource::{DatabaseResource, ResourceName, ResourceName::VehicleResource};
use crate::ServerData;
use actix_web::{error::ErrorInternalServerError, http::header, web, Error, HttpRequest, HttpResponse};
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures_util::{stream, StreamExt};
pub use narayani_integrations::tqms::*;
use parking_lot::RwLock as ParkingRwLock;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, OnceLock,
};
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, Semaphore};

const TQMS_DETAILS_DOC_TTL: Duration = Duration::from_secs(60);
const TQMS_DETAILS_DOC_SWR_TTL: Duration = Duration::from_secs(600);
const TQMS_COMPLIANCE_TTL: Duration = Duration::from_secs(600);
const TQMS_NEGATIVE_TTL: Duration = Duration::from_secs(120);
const TQMS_COMPLIANCE_HYDRATE_TIMEOUT: Duration = Duration::from_secs(5);
const TQMS_MAX_BATCH_COMPLIANCE_PLATES: usize = 50;
const MAX_TQMS_CACHE_ENTRIES: usize = 4096;
const TQMS_DOC_SYNC_DEFAULT_CONCURRENCY: usize = 6;
const TQMS_DOC_SYNC_DEFAULT_QUEUE_CAP: usize = 16_384;
const TQMS_DOC_SYNC_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_TQMS_FANOUT_CONCURRENCY: usize = 8;

#[inline]
fn tqms_fanout_concurrency() -> usize {
    std::env::var("TQMS_FANOUT_CONCURRENCY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(DEFAULT_TQMS_FANOUT_CONCURRENCY)
        .clamp(1, 32)
}

fn tqms_fanout_semaphore() -> &'static Arc<Semaphore> {
    static SEM: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SEM.get_or_init(|| Arc::new(Semaphore::new(tqms_fanout_concurrency())))
}

#[inline]
fn tqms_swr_enabled() -> bool {
    !std::env::var("TQMS_SWR_ENABLED")
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
}

#[inline]
fn tqms_stage_timeout() -> Duration {
    let ms = std::env::var("TQMS_STAGE_TIMEOUT_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(5000);
    Duration::from_millis(ms)
}

type VehicleTypesBytesKey = (u64, &'static str, u64);
static VEHICLE_TYPES_BYTES_CACHE: OnceLock<
    crate::http_cache::ShardedBytesCache<VehicleTypesBytesKey>,
> = OnceLock::new();
static VEHICLE_TYPES_SINGLEFLIGHT: OnceLock<
    crate::http_cache::SingleFlight<
        VehicleTypesBytesKey,
        (crate::http_cache::CachedHttpBytes, Option<Bytes>),
    >,
> = OnceLock::new();
static TQMS_DETAILS_SINGLEFLIGHT: OnceLock<
    crate::http_cache::SingleFlight<TqmsCacheKey, std::result::Result<Value, String>>,
> = OnceLock::new();
static TQMS_DOCUMENTS_SINGLEFLIGHT: OnceLock<
    crate::http_cache::SingleFlight<TqmsCacheKey, std::result::Result<Value, String>>,
> = OnceLock::new();
static TQMS_HYDRATE_SINGLEFLIGHT: OnceLock<
    crate::http_cache::SingleFlight<TqmsCacheKey, (Option<Value>, Option<Value>)>,
> = OnceLock::new();
static TQMS_SEARCH_SINGLEFLIGHT: OnceLock<
    crate::http_cache::SingleFlight<String, std::result::Result<Value, String>>,
> = OnceLock::new();

#[inline]
fn vehicle_types_bytes_cache() -> &'static crate::http_cache::ShardedBytesCache<VehicleTypesBytesKey>
{
    VEHICLE_TYPES_BYTES_CACHE
        .get_or_init(|| crate::http_cache::ShardedBytesCache::new(256, 16 * 1024 * 1024))
}

#[inline]
fn vehicle_types_singleflight(
) -> &'static crate::http_cache::SingleFlight<
    VehicleTypesBytesKey,
    (crate::http_cache::CachedHttpBytes, Option<Bytes>),
> {
    VEHICLE_TYPES_SINGLEFLIGHT.get_or_init(crate::http_cache::SingleFlight::new)
}

#[inline]
fn tqms_details_singleflight(
) -> &'static crate::http_cache::SingleFlight<TqmsCacheKey, std::result::Result<Value, String>> {
    TQMS_DETAILS_SINGLEFLIGHT.get_or_init(crate::http_cache::SingleFlight::new)
}

#[inline]
fn tqms_documents_singleflight(
) -> &'static crate::http_cache::SingleFlight<TqmsCacheKey, std::result::Result<Value, String>> {
    TQMS_DOCUMENTS_SINGLEFLIGHT.get_or_init(crate::http_cache::SingleFlight::new)
}

#[inline]
fn tqms_hydrate_singleflight(
) -> &'static crate::http_cache::SingleFlight<TqmsCacheKey, (Option<Value>, Option<Value>)> {
    TQMS_HYDRATE_SINGLEFLIGHT.get_or_init(crate::http_cache::SingleFlight::new)
}

#[inline]
fn tqms_search_singleflight(
) -> &'static crate::http_cache::SingleFlight<String, std::result::Result<Value, String>> {
    TQMS_SEARCH_SINGLEFLIGHT.get_or_init(crate::http_cache::SingleFlight::new)
}

/// `(base_url_key, tenant_slug_or_all, normalized_plate)`
type TqmsCacheKey = (String, String, String);

#[derive(Clone)]
struct CachedTtlPayload {
    payload: Value,
    fetched_at: Instant,
    is_negative: bool,
}

impl CachedTtlPayload {
    #[inline]
    fn is_fresh(&self, positive_ttl: Duration) -> bool {
        let ttl = if self.is_negative {
            TQMS_NEGATIVE_TTL
        } else {
            positive_ttl
        };
        self.fetched_at.elapsed() <= ttl
    }
}

#[derive(Clone)]
struct CachedComplianceEntry {
    compliance: Value,
    documents: Option<Value>,
    fetched_at: Instant,
    is_negative: bool,
}

impl CachedComplianceEntry {
    #[inline]
    fn is_fresh(&self) -> bool {
        let ttl = if self.is_negative {
            TQMS_NEGATIVE_TTL
        } else {
            TQMS_COMPLIANCE_TTL
        };
        self.fetched_at.elapsed() <= ttl
    }
}

#[derive(Clone, Debug)]
pub struct HydratedVehicleCompliance {
    pub compliance: Value,
    pub documents: Option<Value>,
}

static TQMS_DETAILS_CACHE: OnceLock<RwLock<HashMap<TqmsCacheKey, CachedTtlPayload>>> =
    OnceLock::new();
static TQMS_DOCUMENTS_CACHE: OnceLock<RwLock<HashMap<TqmsCacheKey, CachedTtlPayload>>> =
    OnceLock::new();
static TQMS_COMPLIANCE_CACHE: OnceLock<RwLock<HashMap<TqmsCacheKey, CachedComplianceEntry>>> =
    OnceLock::new();
static COMPLIANCE_CACHE_VERSION: AtomicU64 = AtomicU64::new(1);

fn tqms_details_cache() -> &'static RwLock<HashMap<TqmsCacheKey, CachedTtlPayload>> {
    TQMS_DETAILS_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn tqms_documents_cache() -> &'static RwLock<HashMap<TqmsCacheKey, CachedTtlPayload>> {
    TQMS_DOCUMENTS_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn tqms_compliance_cache() -> &'static RwLock<HashMap<TqmsCacheKey, CachedComplianceEntry>> {
    TQMS_COMPLIANCE_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn insert_bounded_cache<V, FFresh, FTime>(
    map: &mut HashMap<TqmsCacheKey, V>,
    key: TqmsCacheKey,
    val: V,
    is_fresh: FFresh,
    fetched_at: FTime,
) where
    FFresh: Fn(&V) -> bool,
    FTime: Fn(&V) -> Instant,
{
    if map.len() >= MAX_TQMS_CACHE_ENTRIES && !map.contains_key(&key) {
        map.retain(|_, v| is_fresh(v));
        while map.len() >= MAX_TQMS_CACHE_ENTRIES {
            let Some(oldest_key) = map
                .iter()
                .min_by_key(|(_, v)| fetched_at(v))
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            map.remove(&oldest_key);
        }
    }
    map.insert(key, val);
}

fn is_negative_tqms_payload(val: &Value) -> bool {
    if val.get("Code").and_then(Value::as_i64) == Some(404) {
        return true;
    }
    val.get("Data")
        .or_else(|| val.get("data"))
        .is_some_and(|d| d.is_null() || d.as_array().is_some_and(|a| a.is_empty()))
}

#[inline]
pub fn compliance_cache_version() -> u64 {
    COMPLIANCE_CACHE_VERSION.load(Ordering::Relaxed)
}

fn tqms_cache_key_scoped(
    s_data: &ServerData,
    plate: &str,
    tenant_branch: Option<&str>,
) -> Option<TqmsCacheKey> {
    let base = s_data
        .tqms_client
        .base_url_key()
        .unwrap_or("default")
        .to_string();
    let tenant_slug = tenant_branch
        .and_then(|raw| {
            narayani_core::primary_sangh_branch(raw)
                .map(|b| narayani_core::normalize_tenant_slug(&b))
                .or_else(|| {
                    let s = narayani_core::normalize_tenant_slug(raw);
                    (!s.is_empty()).then_some(s)
                })
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "all".to_string());
    let normalized = narayani_core::normalize_ascii_digits(plate.trim());
    let norm_key = narayani_core::normalize_vehicle_number(&normalized)
        .unwrap_or_else(|| normalize_vehicle_num(&normalized));
    if norm_key.is_empty() {
        return None;
    }
    Some((base, tenant_slug, norm_key))
}

fn tqms_cache_key(s_data: &ServerData, plate: &str) -> Option<TqmsCacheKey> {
    tqms_cache_key_scoped(s_data, plate, None)
}

pub fn extract_vehicle_documents_data(docs_val: &Value) -> Value {
    if let Some(data) = docs_val
        .get("Data")
        .or_else(|| docs_val.get("data"))
        .filter(|v| !v.is_null())
    {
        return data.clone();
    }
    if docs_val.is_array() {
        return docs_val.clone();
    }
    json!([])
}

fn is_doc_like_or_non_vehicle_object(v: &Value) -> bool {
    let Some(obj) = v.as_object() else {
        return false;
    };
    const DOC_KEYS: &[&str] = &[
        "DocumentType",
        "documentType",
        "DocumentUrl",
        "documentUrl",
        "DownloadUrl",
        "downloadUrl",
        "ExpiryBs",
        "expiryBs",
        "ExpiryAd",
        "expiryAd",
        "FileUrl",
        "fileUrl",
        "Url",
        "url",
    ];
    if DOC_KEYS.iter().any(|k| obj.contains_key(*k)) {
        return true;
    }
    !obj.contains_key("VehicleNumber")
        && !obj.contains_key("vehicleNumber")
        && !obj.contains_key("VehicleId")
        && !obj.contains_key("vehicleId")
}

fn has_syncable_documents_payload(val: &Value) -> bool {
    if is_negative_tqms_payload(val) {
        return false;
    }
    if val.as_array().is_some_and(|a| !a.is_empty()) {
        return true;
    }
    let Some(data) = val.get("Data").or_else(|| val.get("data")) else {
        return false;
    };
    if data.as_array().is_some_and(|a| !a.is_empty()) {
        return true;
    }
    let Some(obj) = data.as_object() else {
        return false;
    };
    if obj.contains_key("Paging") || obj.contains_key("paging") {
        return false;
    }
    for arr_key in [
        "Documents",
        "documents",
        "Items",
        "items",
        "VehicleDocuments",
        "vehicleDocuments",
        "Files",
        "files",
    ] {
        if obj
            .get(arr_key)
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
        {
            return true;
        }
    }
    for nested_key in ["Data", "data"] {
        if let Some(arr) = obj.get(nested_key).and_then(Value::as_array) {
            if !arr.is_empty() && arr.iter().any(is_doc_like_or_non_vehicle_object) {
                return true;
            }
        }
    }
    for sec_key in [
        "Insurance",
        "insurance",
        "VehicleInsurance",
        "Bluebook",
        "bluebook",
        "BlueBook",
        "CheckPass",
        "checkPass",
        "JanchPass",
        "RoutePermit",
        "routePermit",
        "Compliance",
        "compliance",
    ] {
        if obj.get(sec_key).is_some_and(Value::is_object) {
            return true;
        }
    }
    false
}

fn compliance_has_any_data(comp: &Value) -> bool {
    let Some(root) = comp.as_object() else {
        return false;
    };
    for sec in ["insurance", "bluebook", "checkPass", "routePermit"] {
        if let Some(sec_obj) = root.get(sec).and_then(Value::as_object) {
            let has_non_empty = sec_obj.values().any(|v| {
                !v.is_null() && !v.as_str().is_some_and(|s| s.trim().is_empty())
            });
            if has_non_empty {
                return true;
            }
        }
    }
    false
}

pub fn extract_persisted_documents_from_vehicle(res: &DatabaseResource) -> Option<Value> {
    let candidate = res
        .external_content
        .as_ref()
        .and_then(|e| e.get("vehicleDocuments"))
        .or_else(|| {
            res.inner_content
                .as_ref()
                .and_then(|i| i.get("vehicleDocuments"))
        })?;
    if candidate.as_array().is_some_and(|a| !a.is_empty())
        || candidate.as_object().is_some_and(|o| !o.is_empty())
    {
        Some(candidate.clone())
    } else {
        None
    }
}

pub fn get_cached_compliance_for_plate_scoped(
    s_data: &ServerData,
    plate: &str,
    tenant_branch: Option<&str>,
) -> Option<Value> {
    let key = tqms_cache_key_scoped(s_data, plate, tenant_branch)?;
    let guard = tqms_compliance_cache().try_read().ok()?;
    if let Some(entry) = guard.get(&key) {
        if !entry.is_negative && entry.is_fresh() {
            return Some(entry.compliance.clone());
        }
    }
    if tenant_branch.is_some() && key.1 != "all" {
        let all_key = (key.0, "all".to_string(), key.2);
        if let Some(entry) = guard.get(&all_key) {
            if !entry.is_negative && entry.is_fresh() {
                return Some(entry.compliance.clone());
            }
        }
    }
    None
}

pub fn get_cached_compliance_for_plate(s_data: &ServerData, plate: &str) -> Option<Value> {
    get_cached_compliance_for_plate_scoped(s_data, plate, None)
}

pub fn get_cached_documents_for_plate_scoped(
    s_data: &ServerData,
    plate: &str,
    tenant_branch: Option<&str>,
) -> Option<Value> {
    let key = tqms_cache_key_scoped(s_data, plate, tenant_branch)?;
    let all_key = (tenant_branch.is_some() && key.1 != "all")
        .then(|| (key.0.clone(), "all".to_string(), key.2.clone()));

    if let Ok(guard) = tqms_compliance_cache().try_read() {
        for candidate in std::iter::once(&key).chain(all_key.iter()) {
            if let Some(entry) = guard.get(candidate) {
                if !entry.is_negative && entry.is_fresh() {
                    if let Some(ref docs) = entry.documents {
                        return Some(docs.clone());
                    }
                }
            }
        }
    }
    if let Ok(guard) = tqms_documents_cache().try_read() {
        for candidate in std::iter::once(&key).chain(all_key.iter()) {
            if let Some(entry) = guard.get(candidate) {
                if !entry.is_negative && entry.is_fresh(TQMS_COMPLIANCE_TTL) {
                    return Some(extract_vehicle_documents_data(&entry.payload));
                }
            }
        }
    }
    None
}

pub fn get_cached_documents_for_plate(s_data: &ServerData, plate: &str) -> Option<Value> {
    get_cached_documents_for_plate_scoped(s_data, plate, None)
}

fn normalize_vehicle_num(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars().filter(|c| c.is_alphanumeric()) {
        for upper in c.to_uppercase() {
            out.push(upper);
        }
    }
    out
}

fn contains_case_insensitive(haystack: &str, needle: &str) -> bool {
    let h = haystack.trim();
    let n = needle.trim();
    if n.is_empty() {
        return true;
    }
    if h.is_ascii() && n.is_ascii() {
        h.as_bytes()
            .windows(n.len())
            .any(|w| w.eq_ignore_ascii_case(n.as_bytes()))
    } else {
        h.to_lowercase().contains(&n.to_lowercase())
    }
}

fn extract_vehicle_id_str(v: &Value) -> Option<String> {
    for key in ["VehicleId", "vehicleId", "id"] {
        if let Some(val) = v.get(key) {
            if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                return Some(s.to_string());
            }
            if let Some(n) = val.as_i64() {
                return Some(n.to_string());
            }
            if let Some(n) = val.as_u64() {
                return Some(n.to_string());
            }
        }
    }
    None
}

fn extract_raw_vehicle_num(inner: &Value) -> Option<&str> {
    inner
        .get("VehicleNumber")
        .or_else(|| inner.get("vehicleNumber"))
        .or_else(|| inner.get("NormalizedVehicleNumber"))
        .or_else(|| inner.get("normalizedVehicleNumber"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn extract_vehicle_norm_num(inner: &Value) -> String {
    extract_raw_vehicle_num(inner)
        .map(normalize_vehicle_num)
        .unwrap_or_default()
}

fn extract_canonical_norm_num(inner: &Value) -> Option<String> {
    extract_raw_vehicle_num(inner).and_then(crate::vehicle_number::canonical_normalized_key)
}

fn matches_vehicle_number_field(
    val: Option<&Value>,
    q_raw: &str,
    q_norm: &str,
    q_parsed: Option<&crate::vehicle_number::VehicleNumber>,
) -> bool {
    let Some(s) = val.and_then(Value::as_str) else {
        return false;
    };
    if contains_case_insensitive(s, q_raw) {
        return true;
    }
    if !q_norm.is_empty() && normalize_vehicle_num(s).contains(q_norm) {
        return true;
    }
    if let Some(q_vn) = q_parsed {
        if crate::vehicle_number::parse_vehicle_number(s).as_ref() == Some(q_vn) {
            return true;
        }
    }
    false
}

fn vehicle_matches_non_number_filters(inner: &Value, params: &VehicleSearchParameters) -> bool {
    if let Some(q_owner) = params
        .owner_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let owner_match = inner
            .get("Owners")
            .or_else(|| inner.get("owners"))
            .and_then(Value::as_array)
            .is_some_and(|owners| {
                owners.iter().any(|o| {
                    o.get("Name")
                        .or_else(|| o.get("name"))
                        .and_then(Value::as_str)
                        .is_some_and(|name| contains_case_insensitive(name, q_owner))
                })
            });
        if !owner_match {
            return false;
        }
    }

    if let Some(q_branch) = params
        .sangh_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !narayani_core::is_all_branches_token(s))
    {
        if let Some(top) = inner
            .get("SanghBranch")
            .or_else(|| inner.get("sanghBranch"))
            .or_else(|| inner.get("sangh_branch"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !narayani_core::sangh_branch_list_matches(top, q_branch)
                && !contains_case_insensitive(top, q_branch)
            {
                return false;
            }
        } else {
            let owner_branch = inner
                .get("Owners")
                .or_else(|| inner.get("owners"))
                .and_then(Value::as_array)
                .is_some_and(|owners| {
                    owners.iter().any(|o| {
                        o.get("SanghBranch")
                            .or_else(|| o.get("sanghBranch"))
                            .or_else(|| o.get("sangh_branch"))
                            .and_then(Value::as_str)
                            .is_some_and(|b| {
                                narayani_core::sangh_branch_list_matches(b, q_branch)
                                    || contains_case_insensitive(b, q_branch)
                            })
                    })
                });
            if !owner_branch {
                return false;
            }
        }
    }

    if let Some(ref q_status) = params.status {
        let status_match = inner
            .pointer("/Registration/Status")
            .or_else(|| inner.get("status"))
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case(q_status.as_str()));
        if !status_match {
            return false;
        }
    }

    true
}

fn vehicle_matches_search_params(
    inner: &Value,
    params: &VehicleSearchParameters,
    query_norm_num: &str,
    query_parsed: Option<&crate::vehicle_number::VehicleNumber>,
) -> bool {
    if let Some(q_raw) = params
        .vehicle_number
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let num_match = matches_vehicle_number_field(
            inner.get("VehicleNumber"),
            q_raw,
            query_norm_num,
            query_parsed,
        ) || matches_vehicle_number_field(
            inner.get("NormalizedVehicleNumber"),
            q_raw,
            query_norm_num,
            query_parsed,
        );
        let id_match = extract_vehicle_id_str(inner).is_some_and(|id| id == q_raw);
        if !num_match && !id_match {
            return false;
        }
    }

    vehicle_matches_non_number_filters(inner, params)
}

fn pv_matches_tqms_precheck(
    pv: &narayani_storage::ProjectedVehicle,
    params: &VehicleSearchParameters,
) -> bool {
    if let Some(q_owner) = params
        .owner_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !pv.owners.iter().any(|o| contains_case_insensitive(&o.name, q_owner)) {
            return false;
        }
    }

    if let Some(q_branch) = params
        .sangh_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !narayani_core::is_all_branches_token(s))
    {
        let top_match = pv.top_sangh_branch.as_deref().is_some_and(|top| {
            narayani_core::sangh_branch_list_matches(top, q_branch)
                || contains_case_insensitive(top, q_branch)
        });
        let owner_branch = pv.owners.iter().any(|o| {
            !o.sangh_branch.is_empty()
                && (narayani_core::sangh_branch_list_matches(&o.sangh_branch, q_branch)
                    || contains_case_insensitive(&o.sangh_branch, q_branch))
        });
        if !top_match && !owner_branch {
            return false;
        }
    }

    if let Some(ref q_status) = params.status {
        if !pv.status.eq_ignore_ascii_case(q_status.as_str()) {
            return false;
        }
    }

    true
}

fn pv_matches_number_str(
    s: &str,
    q_raw: &str,
    q_norm: &str,
    q_parsed: Option<&crate::vehicle_number::VehicleNumber>,
) -> bool {
    if contains_case_insensitive(s, q_raw) {
        return true;
    }
    if !q_norm.is_empty() && normalize_vehicle_num(s).contains(q_norm) {
        return true;
    }
    if let Some(q_vn) = q_parsed {
        if crate::vehicle_number::parse_vehicle_number(s).as_ref() == Some(q_vn) {
            return true;
        }
    }
    false
}

fn search_cache_vehicles_with_id_lookup_scoped(
    cache: &crate::cache::Cache,
    params: &VehicleSearchParameters,
    tqms_items: &[Value],
    tenant: Option<&narayani_core::TenantContext>,
) -> Vec<(Option<i32>, Value)> {
    let normalized_params: std::borrow::Cow<'_, VehicleSearchParameters> = if params
        .vehicle_number
        .as_deref()
        .is_some_and(|s| !s.is_ascii())
    {
        let mut cloned = params.clone();
        if let Some(ref mut vn) = cloned.vehicle_number {
            *vn = narayani_core::normalize_ascii_digits(vn);
        }
        std::borrow::Cow::Owned(cloned)
    } else {
        std::borrow::Cow::Borrowed(params)
    };
    let params = normalized_params.as_ref();

    let query_norm_num = params
        .vehicle_number
        .as_deref()
        .map(normalize_vehicle_num)
        .unwrap_or_default();

    let derived = cache.derived();
    let scope_ctx = tenant.unwrap_or(&narayani_core::TenantContext::SuperAdmin);
    let q_number_raw = params
        .vehicle_number
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let expansion = q_number_raw.map(|q| {
        if !cache.is_history_dirty() {
            derived.history_search_for_tenant(scope_ctx).expand_query(q)
        } else {
            let histories_list = match tenant {
                Some(ctx) => cache
                    .read_all_scoped(ResourceName::VehicleHistoryResource, ctx)
                    .unwrap_or_default(),
                None => cache
                    .read_all(ResourceName::VehicleHistoryResource)
                    .unwrap_or_default(),
            };
            narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                histories_list.into_iter(),
                q,
            )
        }
    });
    let latest_plate_index = resolve_latest_plate_index_from_cache(cache, &derived, tenant);
    let query_parsed = expansion.as_ref().and_then(|e| e.query_parsed.as_ref());

    let mut matched_resources: Vec<DatabaseResource> = Vec::new();
    let mut seen_cache_ids: HashSet<i32> = HashSet::new();
    let mut target_vehicle_ids: HashSet<String> = HashSet::new();

    if let Some(q_raw) = q_number_raw {
        target_vehicle_ids.insert(q_raw.to_string());
    }
    if let Some(ref exp) = expansion {
        target_vehicle_ids.extend(exp.matched_vehicle_ids.iter().cloned());
    }
    for item in tqms_items {
        if let Some(vid) = extract_vehicle_id_str(item) {
            target_vehicle_ids.insert(vid);
        }
    }

    if cache.is_vehicles_index_fresh() {
        let vri = &derived.vehicle_read_index;
        let Some(veh_map) = cache.cache.get(&VehicleResource) else {
            return Vec::new();
        };

        // Pass 1: O(1) indexed lookup when querying by vehicle_number/id, with scoped fallback
        // only when no plate query or query is too short/non-ASCII for trigram indexing.
        let candidate_indices_cow: std::borrow::Cow<'_, [usize]> = match q_number_raw {
            None => vri.indices_for_tenant(scope_ctx),
            Some(q_raw) => {
                if let Some(tri_hits) = vri.candidate_indices_for_plate_trigram(&query_norm_num) {
                    let mut cands: Vec<usize> = Vec::with_capacity(tri_hits.len() + 16);
                    cands.extend_from_slice(tri_hits);
                    let q_raw_lower = q_raw.to_ascii_lowercase();
                    if let Some(idxs) = vri.by_vehicle_id.get(&q_raw_lower) {
                        cands.extend_from_slice(idxs);
                    }
                    if !query_norm_num.is_empty() {
                        if let Some(idxs) = vri.by_plate_norm.get(&query_norm_num) {
                            cands.extend_from_slice(idxs);
                        }
                        if let Some(idxs) = vri.by_plate_alnum.get(&query_norm_num) {
                            cands.extend_from_slice(idxs);
                        }
                    }
                    if let Some(ref exp) = expansion {
                        if let Some(ref qc) = exp.query_canonical_norm {
                            if let Some(idxs) = vri.by_plate_norm.get(qc) {
                                cands.extend_from_slice(idxs);
                            }
                            if let Some(idxs) = vri.by_plate_alnum.get(qc) {
                                cands.extend_from_slice(idxs);
                            }
                        }
                        for did in &exp.matched_db_ids {
                            if let Some(&idx) = vri.by_db_id.get(did) {
                                cands.push(idx);
                            }
                        }
                        for vid in &exp.matched_vehicle_ids {
                            let vl = narayani_core::normalize_ascii_digits(vid.trim())
                                .to_ascii_lowercase();
                            if let Some(idxs) = vri.by_vehicle_id.get(&vl) {
                                cands.extend_from_slice(idxs);
                            }
                        }
                        for norm in &exp.matched_norm_numbers {
                            if let Some(idxs) = vri.by_plate_norm.get(norm) {
                                cands.extend_from_slice(idxs);
                            }
                            if let Some(idxs) = vri.by_plate_alnum.get(norm) {
                                cands.extend_from_slice(idxs);
                            }
                        }
                        for canon in &exp.matched_canonical_norms {
                            if let Some(idxs) = vri.by_plate_norm.get(canon) {
                                cands.extend_from_slice(idxs);
                            }
                            if let Some(idxs) = vri.by_plate_alnum.get(canon) {
                                cands.extend_from_slice(idxs);
                            }
                        }
                    }
                    let (lat_dids, lat_vids, lat_plates) =
                        latest_plate_index.collect_matching_keys_for_query(|latest| {
                            pv_matches_number_str(latest, q_raw, &query_norm_num, query_parsed)
                        });
                    for did in lat_dids {
                        if let Some(&idx) = vri.by_db_id.get(&did) {
                            cands.push(idx);
                        }
                        let did_str = did.to_string();
                        if let Some(idxs) = vri.by_vehicle_id.get(&did_str) {
                            cands.extend_from_slice(idxs);
                        }
                    }
                    for vl in lat_vids {
                        if let Some(idxs) = vri.by_vehicle_id.get(&vl) {
                            cands.extend_from_slice(idxs);
                        }
                    }
                    for p in lat_plates {
                        if let Some(idxs) = vri.by_plate_norm.get(&p) {
                            cands.extend_from_slice(idxs);
                        }
                        if let Some(idxs) = vri.by_plate_alnum.get(&p) {
                            cands.extend_from_slice(idxs);
                        }
                    }
                    cands.sort_unstable();
                    cands.dedup();
                    std::borrow::Cow::Owned(cands)
                } else {
                    vri.indices_for_tenant(scope_ctx)
                }
            }
        };

        for &idx in candidate_indices_cow.iter() {
            let pv = &vri.vehicles[idx];
            if q_number_raw.is_some() && !vri.allows_vehicle(pv, scope_ctx) {
                continue;
            }
            if !pv_matches_tqms_precheck(pv, params) {
                continue;
            }
            let direct_match = match q_number_raw {
                Some(q_raw) => {
                    pv_matches_number_str(&pv.vehicle_number, q_raw, &query_norm_num, query_parsed)
                        || pv.extra_plates_norm.iter().any(|p| {
                            pv_matches_number_str(p, q_raw, &query_norm_num, query_parsed)
                        })
                        || (!pv.vehicle_id.is_empty() && pv.vehicle_id == q_raw)
                        || pv.extra_vehicle_ids.iter().any(|v| v == q_raw)
                }
                None => true,
            };
            let expanded_match = q_number_raw.is_some()
                && expansion
                    .as_ref()
                    .is_some_and(|exp| pv.matches_expansion(exp));
            let latest_plate_match = q_number_raw.is_some_and(|q_raw| {
                let vid_opt = (!pv.vehicle_id.is_empty()).then_some(pv.vehicle_id.as_str());
                let raw_num = (!pv.vehicle_number.is_empty()).then_some(pv.vehicle_number.as_str());
                latest_plate_index
                    .resolve_latest_vehicle_number((pv.db_id > 0).then_some(pv.db_id), vid_opt, raw_num)
                    .is_some_and(|latest| {
                        pv_matches_number_str(latest, q_raw, &query_norm_num, query_parsed)
                    })
            });

            if !(direct_match || expanded_match || latest_plate_match) {
                continue;
            }
            let Some(res) = veh_map.get(&pv.db_id) else {
                continue;
            };
            let Some(inner) = &res.inner_content else {
                continue;
            };
            if !vehicle_matches_non_number_filters(inner, params) {
                continue;
            }
            if let Some(id_str) = extract_vehicle_id_str(inner) {
                target_vehicle_ids.insert(id_str);
            }
            if let Some(cid) = res.id {
                if !seen_cache_ids.insert(cid) {
                    continue;
                }
            }
            matched_resources.push(res.clone());
        }

        // Pass 2: O(1) lookup via by_vehicle_id for sibling records sharing matched VehicleIds
        if q_number_raw.is_some() && !target_vehicle_ids.is_empty() {
            for vid in &target_vehicle_ids {
                let vid_lower = narayani_core::normalize_ascii_digits(vid.trim()).to_ascii_lowercase();
                let Some(idxs) = vri.by_vehicle_id.get(&vid_lower) else {
                    continue;
                };
                for &idx in idxs {
                    let pv = &vri.vehicles[idx];
                    if seen_cache_ids.contains(&pv.db_id) || !vri.allows_vehicle(pv, scope_ctx) {
                        continue;
                    }
                    let Some(res) = veh_map.get(&pv.db_id) else {
                        continue;
                    };
                    let Some(inner) = &res.inner_content else {
                        continue;
                    };
                    let Some(exact_vid) = extract_vehicle_id_str(inner) else {
                        continue;
                    };
                    let status_missing = inner
                        .pointer("/Registration/Status")
                        .or_else(|| inner.get("status"))
                        .and_then(Value::as_str)
                        .is_none_or(|s| s.trim().is_empty());
                    let paired_filter_ok = if status_missing && params.status.is_some() {
                        let mut p_no_status = params.clone();
                        p_no_status.status = None;
                        vehicle_matches_non_number_filters(inner, &p_no_status)
                    } else {
                        vehicle_matches_non_number_filters(inner, params)
                    };
                    if !target_vehicle_ids.contains(&exact_vid) || !paired_filter_ok {
                        continue;
                    }
                    if let Some(cid) = res.id {
                        seen_cache_ids.insert(cid);
                    }
                    matched_resources.push(res.clone());
                }
            }
        }
    } else {
        let Ok(raw_cached_vehicles) = cache.read_all(VehicleResource) else {
            return Vec::new();
        };
        let cached_vehicles: Vec<&DatabaseResource> = raw_cached_vehicles
            .into_iter()
            .filter(|res| tenant.is_none_or(|ctx| ctx.allows_resource(res)))
            .collect();

        // Pass 1: search cache directly with provided params, canonical VehicleNumber equivalence, and VehicleHistoryResource expansion
        for res in &cached_vehicles {
            let Some(inner) = &res.inner_content else {
                continue;
            };
            let direct_match =
                vehicle_matches_search_params(inner, params, &query_norm_num, query_parsed);
            let expanded_match = expansion
                .as_ref()
                .is_some_and(|exp| exp.matches_vehicle_inner(res.id, inner))
                && vehicle_matches_non_number_filters(inner, params);
            let latest_plate_match = params
                .vehicle_number
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|q_raw| {
                    let vid = extract_vehicle_id_str(inner);
                    let raw_num = extract_raw_vehicle_num(inner);
                    latest_plate_index
                        .resolve_latest_vehicle_number(res.id, vid.as_deref(), raw_num)
                        .is_some_and(|latest| {
                            let latest_val = Value::String(latest.to_string());
                            matches_vehicle_number_field(
                                Some(&latest_val),
                                q_raw,
                                &query_norm_num,
                                query_parsed,
                            )
                        })
                })
                && vehicle_matches_non_number_filters(inner, params);

            if direct_match || expanded_match || latest_plate_match {
                if let Some(id_str) = extract_vehicle_id_str(inner) {
                    target_vehicle_ids.insert(id_str);
                }
                if let Some(cid) = res.id {
                    if !seen_cache_ids.insert(cid) {
                        continue;
                    }
                }
                matched_resources.push((*res).clone());
            }
        }

        // Pass 2: when searched by vehicle number, also search cache by matched VehicleId(s)
        if q_number_raw.is_some() && !target_vehicle_ids.is_empty() {
            for res in &cached_vehicles {
                if res.id.is_some_and(|cid| seen_cache_ids.contains(&cid)) {
                    continue;
                }
                let Some(inner) = &res.inner_content else {
                    continue;
                };
                let Some(vid) = extract_vehicle_id_str(inner) else {
                    continue;
                };
                let status_missing = inner
                    .pointer("/Registration/Status")
                    .or_else(|| inner.get("status"))
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.trim().is_empty());
                let paired_filter_ok = if status_missing && params.status.is_some() {
                    let mut p_no_status = params.clone();
                    p_no_status.status = None;
                    vehicle_matches_non_number_filters(inner, &p_no_status)
                } else {
                    vehicle_matches_non_number_filters(inner, params)
                };
                if !target_vehicle_ids.contains(&vid) || !paired_filter_ok {
                    continue;
                }
                if let Some(cid) = res.id {
                    seen_cache_ids.insert(cid);
                }
                matched_resources.push((*res).clone());
            }
        }
    }

    // Deduplicate by VehicleId / normalized VehicleNumber / resource id, keeping only the latest record
    let deduped = crate::cache::Cache::deduplicate_vehicle_resources(matched_resources);
    deduped
        .into_iter()
        .filter_map(|res| {
            let id = res.id;
            let ext_meta = res
                .external_content
                .as_ref()
                .and_then(|e| e.get("metadata"))
                .and_then(Value::as_object)
                .cloned();
            res.inner_content.map(|mut inner| {
                if let Some(obj) = inner.as_object_mut() {
                    let meta_entry = obj
                        .entry("metadata".to_string())
                        .or_insert_with(|| Value::Object(serde_json::Map::new()));
                    if !meta_entry.is_object() {
                        *meta_entry = Value::Object(serde_json::Map::new());
                    }
                    if let (Some(target_meta), Some(ext)) = (meta_entry.as_object_mut(), ext_meta) {
                        for (k, v) in ext {
                            target_meta.entry(k).or_insert(v);
                        }
                    }
                }
                (id, inner)
            })
        })
        .collect()
}

fn insert_vehicle_flags(
    item: &mut Value,
    source: &str,
    is_in_billing: bool,
    is_in_tqms: bool,
    cache_id: Option<i32>,
) {
    if let Value::Object(map) = item {
        map.insert("source".to_string(), Value::String(source.to_string()));
        map.insert("is_in_billing".to_string(), Value::Bool(is_in_billing));
        map.insert("is_in_tqms".to_string(), Value::Bool(is_in_tqms));
        if let Some(cid) = cache_id {
            map.insert("cache_id".to_string(), json!(cid));
        }
    }
}

fn find_all_matching_vehicle_resources<'a, I>(
    resources: I,
    vid: Option<&str>,
    norm_num: &str,
    canonical_key: Option<&str>,
) -> Vec<&'a DatabaseResource>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let incoming_vid = vid.map(str::trim).filter(|s| !s.is_empty());
    resources
        .into_iter()
        .filter(|res| {
            let Some(inner) = res.inner_content.as_ref() else {
                return false;
            };
            let existing_vid = extract_vehicle_id_str(inner);
            let existing_vid_clean = existing_vid.as_deref().map(str::trim).filter(|s| !s.is_empty());
            // Item 9: When incoming item has non-empty VehicleId B and existing VehicleResource
            // has a DIFFERENT non-empty VehicleId A, do NOT match by plate.
            if let (Some(iv), Some(ev)) = (incoming_vid, existing_vid_clean) {
                if !iv.eq_ignore_ascii_case(ev) {
                    return false;
                }
                return true;
            }
            let id_match = incoming_vid.is_some_and(|v| existing_vid_clean.is_some_and(|ev| ev.eq_ignore_ascii_case(v)));
            let num_match = !norm_num.is_empty() && extract_vehicle_norm_num(inner) == norm_num;
            let canon_match = canonical_key
                .is_some_and(|ck| extract_canonical_norm_num(inner).as_deref() == Some(ck));
            id_match || num_match || canon_match
        })
        .collect()
}

fn find_matching_vehicle_resource<'a, I>(
    resources: I,
    vid: Option<&str>,
    norm_num: &str,
    canonical_key: Option<&str>,
) -> Option<&'a DatabaseResource>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    find_all_matching_vehicle_resources(resources, vid, norm_num, canonical_key)
        .into_iter()
        .next()
}

fn is_same_canonical_or_normalized_plate(a: &str, b: &str) -> bool {
    let a_ascii = narayani_core::normalize_ascii_digits(a.trim());
    let b_ascii = narayani_core::normalize_ascii_digits(b.trim());
    let a_norm = normalize_vehicle_num(&a_ascii);
    let b_norm = normalize_vehicle_num(&b_ascii);
    if !a_norm.is_empty() && a_norm == b_norm {
        return true;
    }
    matches!(
        (
            crate::vehicle_number::canonical_normalized_key(&a_ascii),
            crate::vehicle_number::canonical_normalized_key(&b_ascii),
        ),
        (Some(ca), Some(cb)) if ca == cb
    )
}

fn has_vehicle_number_changed(before: &Value, after: &Value) -> bool {
    let Some(after_raw) = extract_raw_vehicle_num(after)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    let Some(before_raw) = extract_raw_vehicle_num(before)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return true;
    };
    !is_same_canonical_or_normalized_plate(before_raw, after_raw)
}

fn is_canonical_equiv_display_change(before: &Value, after: &Value) -> bool {
    let Some(before_raw) = extract_raw_vehicle_num(before)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    let Some(after_raw) = extract_raw_vehicle_num(after)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    if before_raw == after_raw {
        return false;
    }
    let before_canon = crate::vehicle_reconciliation::canonical_plate_key(before_raw);
    let after_canon = crate::vehicle_reconciliation::canonical_plate_key(after_raw);
    !before_canon.is_empty() && before_canon == after_canon
}

fn has_unbilled_profile_changed(existing: &Value, fresh: &Value) -> bool {
    let type_changed = existing
        .get("VehicleType")
        .or_else(|| existing.get("vehicleType"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        != fresh
            .get("VehicleType")
            .or_else(|| fresh.get("vehicleType"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
    let type_id_changed = existing
        .get("VehicleTypeId")
        .or_else(|| existing.get("vehicleTypeId"))
        != fresh
            .get("VehicleTypeId")
            .or_else(|| fresh.get("vehicleTypeId"));
    let owners_changed = fresh
        .get("Owners")
        .or_else(|| fresh.get("owners"))
        .is_some_and(|fo| {
            existing.get("Owners").or_else(|| existing.get("owners")) != Some(fo)
        });
    let reg_changed = fresh
        .get("Registration")
        .or_else(|| fresh.get("registration"))
        .is_some_and(|fr| {
            existing
                .get("Registration")
                .or_else(|| existing.get("registration"))
                != Some(fr)
        });
    type_changed || type_id_changed || owners_changed || reg_changed
}

fn apply_tqms_vehicle_number_update(existing_inner: &Value, tqms_clean: &Value) -> Value {
    let mut updated = existing_inner.clone();
    if let Some(new_num) = extract_raw_vehicle_num(tqms_clean)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Value::Object(ref mut map) = updated {
            map.insert("VehicleNumber".to_string(), Value::String(new_num.to_string()));
            let norm_display = narayani_core::normalize_vehicle_number(new_num)
                .unwrap_or_else(|| new_num.to_string());
            map.insert(
                "NormalizedVehicleNumber".to_string(),
                Value::String(norm_display.clone()),
            );
            let canon = crate::vehicle_reconciliation::canonical_plate_key(new_num);
            if !canon.is_empty() {
                map.insert("canonicalVehicleNumber".to_string(), Value::String(canon));
            }
            if let Some(cp) = map
                .get_mut("confirmedProfile")
                .and_then(Value::as_object_mut)
            {
                cp.insert("VehicleNumber".to_string(), Value::String(new_num.to_string()));
                cp.insert(
                    "NormalizedVehicleNumber".to_string(),
                    Value::String(norm_display),
                );
            }
        }
    }
    updated
}

fn apply_unbilled_tqms_profile_update(existing_inner: &Value, tqms_clean: &Value) -> Value {
    let mut updated = apply_tqms_vehicle_number_update(existing_inner, tqms_clean);
    if let Value::Object(ref mut map) = updated {
        let old_vt = existing_inner
            .get("VehicleType")
            .or_else(|| existing_inner.get("vehicleType"));
        let new_vt = tqms_clean
            .get("VehicleType")
            .or_else(|| tqms_clean.get("vehicleType"));
        let old_vtid = existing_inner
            .get("VehicleTypeId")
            .or_else(|| existing_inner.get("vehicleTypeId"));
        let new_vtid = tqms_clean
            .get("VehicleTypeId")
            .or_else(|| tqms_clean.get("vehicleTypeId"));
        let vt_changed = old_vt != new_vt || old_vtid != new_vtid;

        for key in ["VehicleType", "VehicleTypeId", "Owners", "Registration", "SanghBranch", "sanghBranch"] {
            if let Some(val) = tqms_clean.get(key).filter(|v| !v.is_null()) {
                map.insert(key.to_string(), val.clone());
                if let Some(cp) = map
                    .get_mut("confirmedProfile")
                    .and_then(Value::as_object_mut)
                {
                    cp.insert(key.to_string(), val.clone());
                }
            }
        }
        if vt_changed {
            map.remove("vehicleCategoryId");
            map.remove("vehicleCategoryName");
            if let Some(cp) = map
                .get_mut("confirmedProfile")
                .and_then(Value::as_object_mut)
            {
                cp.remove("vehicleCategoryId");
                cp.remove("vehicleCategoryName");
            }
        }
    }
    let _ = narayani_core::sync_vehicle_sangh_branch_from_owners(&mut updated);
    updated
}

fn clean_tqms_vehicle_value(item: &Value) -> Value {
    let mut cleaned = item.clone();
    if let Some(map) = cleaned.as_object_mut() {
        for key in ["source", "is_in_billing", "is_in_tqms", "cache_id"] {
            map.remove(key);
        }
    }
    let _ = narayani_core::sync_vehicle_sangh_branch_from_owners(&mut cleaned);
    cleaned
}

fn collect_billed_vehicle_keys_from_resources<'a, I>(
    bills: I,
) -> (HashSet<String>, HashSet<String>, HashSet<String>)
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut billed_uids: HashSet<String> = HashSet::new();
    let mut billed_vids: HashSet<String> = HashSet::new();
    let mut billed_plates: HashSet<String> = HashSet::new();
    for bill in bills {
        if let Some(inner) = bill.inner_content.as_ref() {
            if let Some(uid) = inner
                .get("vehicleUid")
                .and_then(Value::as_str)
                .or_else(|| {
                    inner
                        .get("vehicle")
                        .and_then(|v| v.get("vehicleUid"))
                        .and_then(Value::as_str)
                })
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                billed_uids.insert(uid.to_string());
            }
            let (b_vid, b_vnum) = narayani_core::extract_bill_vehicle(inner);
            if let Some(vid) = b_vid.filter(|v| !v.is_empty()) {
                billed_vids.insert(narayani_core::normalize_ascii_digits(&vid));
            }
            if let Some(vnum) = b_vnum.filter(|p| !p.is_empty()) {
                let norm = normalize_vehicle_num(vnum);
                if !norm.is_empty() {
                    billed_plates.insert(norm);
                }
                let canon = crate::vehicle_reconciliation::canonical_plate_key(vnum);
                if !canon.is_empty() {
                    billed_plates.insert(canon);
                }
            }
        }
    }
    (billed_uids, billed_vids, billed_plates)
}

fn collect_billed_vehicle_keys_from_cache(
    cache: &crate::cache::Cache,
) -> (HashSet<String>, HashSet<String>, HashSet<String>) {
    let bills = cache.read_all(ResourceName::BillResource).unwrap_or_default();
    collect_billed_vehicle_keys_from_resources(bills)
}

fn is_vehicle_protected_for_sync(
    inner: &Value,
    billed_uids: &HashSet<String>,
    billed_vids: &HashSet<String>,
    billed_plates: &HashSet<String>,
) -> bool {
    if inner
        .get("confirmedProfile")
        .is_some_and(Value::is_object)
    {
        return true;
    }
    if let Some(uid) = inner
        .get("vehicleUid")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if billed_uids.contains(uid) {
            return true;
        }
    }
    if let Some(vid) = crate::vehicle_reconciliation::extract_tqms_vehicle_id(inner) {
        if billed_vids.contains(&vid) {
            return true;
        }
    }
    if let Some(raw_num) = extract_raw_vehicle_num(inner) {
        let norm = normalize_vehicle_num(raw_num);
        if !norm.is_empty() && billed_plates.contains(&norm) {
            return true;
        }
        let canon = crate::vehicle_reconciliation::canonical_plate_key(raw_num);
        if !canon.is_empty() && billed_plates.contains(&canon) {
            return true;
        }
    }
    false
}

fn json_eq_ignoring_synced_at(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Object(ma), Value::Object(mb)) => {
            let count_a = ma.keys().filter(|k| k.as_str() != "syncedAt").count();
            let count_b = mb.keys().filter(|k| k.as_str() != "syncedAt").count();
            if count_a != count_b {
                return false;
            }
            ma.iter().all(|(k, va)| {
                if k == "syncedAt" {
                    return true;
                }
                mb.get(k).is_some_and(|vb| va == vb)
            })
        }
        _ => a == b,
    }
}

fn tqms_snapshot_meaningfully_changed(existing_inner: &Value, tqms_clean: &Value) -> bool {
    if let Some(prev_snap) = existing_inner.get("tqmsSnapshot") {
        !json_eq_ignoring_synced_at(prev_snap, tqms_clean)
    } else {
        has_vehicle_number_changed(existing_inner, tqms_clean)
            || !crate::vehicle_reconciliation::compare_profiles(
                &crate::vehicle_reconciliation::extract_confirmed_profile(existing_inner),
                tqms_clean,
            )
            .diffs
            .is_empty()
    }
}

fn resolve_latest_plate_index_from_cache<'a>(
    cache: &'a crate::cache::Cache,
    derived: &'a narayani_storage::DerivedReadIndexes,
    tenant: Option<&narayani_core::TenantContext>,
) -> std::borrow::Cow<'a, narayani_vehicle_history::VehicleHistoryLatestNumberIndex> {
    let branch_opt = tenant.and_then(|t| t.sangh_branch());
    if !cache.is_history_dirty() {
        return std::borrow::Cow::Borrowed(derived.history_latest_for_tenant(branch_opt));
    }
    let histories: Vec<&DatabaseResource> = match tenant {
        Some(ctx) => cache
            .read_all_scoped(ResourceName::VehicleHistoryResource, ctx)
            .unwrap_or_default(),
        None => cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default(),
    };
    std::borrow::Cow::Owned(narayani_vehicle_history::VehicleHistoryLatestNumberIndex::build(
        histories.into_iter(),
    ))
}

fn preserve_v2_reconciliation_fields_if_present(target: &mut Value, existing_inner: &Value) {
    if let Some(obj) = target.as_object_mut() {
        for key in [
            "vehicleUid",
            "version",
            "tqmsSnapshot",
            "tqmsSnapshotSyncedAt",
            "operationalMetadata",
            "confirmedProfile",
            "reconciliationState",
        ] {
            if let Some(v) = existing_inner.get(key) {
                obj.insert(key.to_string(), v.clone());
            }
        }
    }
}

fn expand_tqms_vehicle_by_sangh_branches(item: &Value) -> Vec<(Value, Option<String>)> {
    let mut cleaned = item.clone();
    if let Some(map) = cleaned.as_object_mut() {
        for key in ["source", "is_in_billing", "is_in_tqms", "cache_id"] {
            map.remove(key);
        }
    }
    let branches = narayani_core::extract_sangh_branches_from_value(&cleaned);
    if branches.is_empty() {
        return vec![(cleaned, None)];
    }
    branches
        .into_iter()
        .map(|branch| {
            let mut copy = cleaned.clone();
            narayani_core::set_single_sangh_branch_on_vehicle_value(&mut copy, &branch);
            (copy, Some(branch))
        })
        .collect()
}

fn is_vehicle_object(val: &Value) -> bool {
    val.is_object()
        && (extract_vehicle_id_str(val).is_some() || !extract_vehicle_norm_num(val).is_empty())
}

fn extract_tqms_vehicle_items(payload: &Value) -> Vec<Value> {
    if let Some(arr) = payload.pointer("/Data/Data").and_then(Value::as_array) {
        return arr.iter().filter(|v| is_vehicle_object(v)).cloned().collect();
    }
    if let Some(data) = payload.get("Data") {
        if let Some(arr) = data.as_array() {
            return arr.iter().filter(|v| is_vehicle_object(v)).cloned().collect();
        }
        if is_vehicle_object(data) {
            return vec![data.clone()];
        }
    }
    if is_vehicle_object(payload) {
        return vec![payload.clone()];
    }
    Vec::new()
}

/// Ensures every TQMS vehicle exists in either `s_data.cache` or `s_data.db`
/// (matched by `VehicleId`, normalized `VehicleNumber`, or canonical `VehicleNumber` equivalence).
/// Vehicles present in DB but missing from cache are synced into cache; vehicles absent from both
/// DB and cache are created as new `VehicleResource` records in DB and written into cache.
/// Existing `VehicleResource` data is never overwritten; if only `VehicleNumber` changed compared
/// to a matched record, that number change is recorded onto `VehicleHistoryResource`.
pub async fn ensure_tqms_vehicles_in_cache_and_db(
    s_data: &ServerData,
    tqms_items: &[Value],
) -> Vec<DatabaseResource> {
    if tqms_items.is_empty() {
        return Vec::new();
    }

    // BE-03: Cold-load BillResource and VehicleHistoryResource before evaluating sync protection.
    crate::views::ensure_cache_buckets_loaded(
        s_data,
        &[ResourceName::BillResource, ResourceName::VehicleHistoryResource],
    )
    .await;
    let mut vehicle_number_updates: Vec<(DatabaseResource, Value, Value, bool, bool)> = Vec::new();
    let uncached_items: Vec<Value> = {
        crate::views::ensure_reports_fresh_if_needed(&s_data).await;
        let cache = s_data.cache.read().await;
        let use_indexed_vri = cache.is_vehicles_index_fresh();
        let derived = cache.derived_snapshot();
        let bills_map_len = cache
            .cache
            .get(&ResourceName::BillResource)
            .map_or(0, |m| m.len());
        let use_report_index_bills = cache.report_index.receipts.len() == bills_map_len;

        let cached_fallback: Vec<&DatabaseResource> = if !use_indexed_vri {
            cache
                .read_all(VehicleResource)
                .unwrap_or_default()
                .into_iter()
                .filter(|res| {
                    res.inner_content
                        .as_ref()
                        .is_some_and(|inner| !crate::vehicle_reconciliation::is_merged_vehicle(inner))
                })
                .collect()
        } else {
            Vec::new()
        };
        let billed_fallback = if !use_report_index_bills {
            Some(collect_billed_vehicle_keys_from_cache(&cache))
        } else {
            None
        };

        tqms_items
            .iter()
            .filter_map(|item| {
                let vid = extract_vehicle_id_str(item);
                let norm_num = extract_vehicle_norm_num(item);
                if vid.is_none() && norm_num.is_empty() {
                    return None;
                }
                let canonical_key = extract_canonical_norm_num(item);
                let matches: Vec<&DatabaseResource> = if use_indexed_vri {
                    let vri = &derived.vehicle_read_index;
                    let mut cand_slots: Vec<usize> = Vec::new();
                    if let Some(ref v) = vid {
                        let vt = narayani_core::normalize_ascii_digits(v.trim());
                        let vl = vt.to_ascii_lowercase();
                        if let Some(s) = vri.by_vehicle_id.get(&vl) {
                            cand_slots.extend_from_slice(s);
                        }
                        if let Ok(n) = vt.parse::<i64>() {
                            if let Some(s) = vri.by_vehicle_id_numeric.get(&n) {
                                cand_slots.extend_from_slice(s);
                            }
                        }
                    }
                    if !norm_num.is_empty() {
                        if let Some(s) = vri.by_plate_norm.get(&norm_num) {
                            cand_slots.extend_from_slice(s);
                        }
                        if let Some(s) = vri.by_plate_alnum.get(&norm_num) {
                            cand_slots.extend_from_slice(s);
                        }
                    }
                    if let Some(ref ck) = canonical_key {
                        if let Some(s) = vri.by_plate_norm.get(ck) {
                            cand_slots.extend_from_slice(s);
                        }
                        if let Some(s) = vri.by_plate_alnum.get(ck) {
                            cand_slots.extend_from_slice(s);
                        }
                    }
                    cand_slots.sort_unstable();
                    cand_slots.dedup();
                    let cand_refs = cand_slots.into_iter().filter_map(|slot| {
                        let pv = vri.vehicles.get(slot)?;
                        if pv.is_merged || pv.db_id <= 0 {
                            return None;
                        }
                        cache.read_ref(VehicleResource, pv.db_id).filter(|res| {
                            res.inner_content.as_ref().is_some_and(|inner| {
                                !crate::vehicle_reconciliation::is_merged_vehicle(inner)
                            })
                        })
                    });
                    find_all_matching_vehicle_resources(
                        cand_refs,
                        vid.as_deref(),
                        &norm_num,
                        canonical_key.as_deref(),
                    )
                } else {
                    find_all_matching_vehicle_resources(
                        cached_fallback.iter().copied(),
                        vid.as_deref(),
                        &norm_num,
                        canonical_key.as_deref(),
                    )
                };
                if !matches.is_empty() {
                    let raw_snapshot = clean_tqms_vehicle_value(item);
                    let mut clean_item = raw_snapshot.clone();
                    let matches_copy = matches.clone();
                    let raw_snapshot_for_branches = raw_snapshot.clone();
                    for existing in matches {
                        if let Some(existing_inner) = existing.inner_content.as_ref() {
                            let is_protected = if let Some((
                                ref billed_uids,
                                ref billed_vids,
                                ref billed_plates,
                            )) = billed_fallback
                            {
                                is_vehicle_protected_for_sync(
                                    existing_inner,
                                    billed_uids,
                                    billed_vids,
                                    billed_plates,
                                )
                            } else {
                                existing_inner
                                    .get("confirmedProfile")
                                    .is_some_and(Value::is_object)
                                    || existing_inner
                                        .get("vehicleUid")
                                        .and_then(Value::as_str)
                                        .map(str::trim)
                                        .is_some_and(|u| {
                                            !u.is_empty()
                                                && cache.report_index.by_vehicle_uid.contains_key(u)
                                        })
                                    || {
                                        let ex_vid = crate::vehicle_reconciliation::extract_tqms_vehicle_id(existing_inner);
                                        let ex_raw = extract_raw_vehicle_num(existing_inner);
                                        !cache
                                            .report_index
                                            .receipt_slots_for_vehicle_key(
                                                ex_vid.as_deref(),
                                                ex_raw,
                                            )
                                            .is_empty()
                                    }
                            };
                            if is_protected {
                                let canon_display_changed =
                                    is_canonical_equiv_display_change(existing_inner, &raw_snapshot);
                                if canon_display_changed {
                                    // Item 7: Silent auto-update on canonical-equivalent state change (e.g. Province-1 -> Ko Pra)
                                    // without triggering reconciliation modal and without mutating any BillResource.
                                    let mut updated_inner = if tqms_snapshot_meaningfully_changed(
                                        existing_inner,
                                        &raw_snapshot,
                                    ) {
                                        crate::vehicle_reconciliation::apply_tqms_snapshot_only(
                                            existing_inner,
                                            &raw_snapshot,
                                        )
                                    } else {
                                        existing_inner.clone()
                                    };
                                    updated_inner = apply_tqms_vehicle_number_update(
                                        &updated_inner,
                                        &raw_snapshot,
                                    );
                                    vehicle_number_updates.push((
                                        existing.clone(),
                                        existing_inner.clone(),
                                        updated_inner,
                                        false,
                                        true,
                                    ));
                                } else if tqms_snapshot_meaningfully_changed(existing_inner, &raw_snapshot) {
                                    let updated_inner = crate::vehicle_reconciliation::apply_tqms_snapshot_only(
                                        existing_inner,
                                        &raw_snapshot,
                                    );
                                    vehicle_number_updates.push((
                                        existing.clone(),
                                        existing_inner.clone(),
                                        updated_inner,
                                        true,
                                        // Never emit a bogus Sync history node carrying the old plate
                                        // when only updating tqmsSnapshot on a protected vehicle.
                                        false,
                                    ));
                                }
                            } else {
                                merge_local_metadata(&mut clean_item, existing_inner);
                                let number_changed = has_vehicle_number_changed(existing_inner, &clean_item)
                                    || crate::vehicle_history::detect_vehicle_number_only_change(
                                        Some(existing_inner),
                                        Some(&clean_item),
                                    )
                                    .is_some();
                                let canon_display_changed =
                                    is_canonical_equiv_display_change(existing_inner, &clean_item);
                                let profile_changed =
                                    has_unbilled_profile_changed(existing_inner, &clean_item);
                                if number_changed || canon_display_changed || profile_changed {
                                    let mut updated_inner =
                                        apply_unbilled_tqms_profile_update(existing_inner, &clean_item);
                                    merge_local_metadata(&mut updated_inner, existing_inner);
                                    if let Some(obj) = updated_inner.as_object_mut() {
                                        obj.insert("tqmsSnapshot".to_string(), raw_snapshot.clone());
                                        obj.insert(
                                            "tqmsSnapshotSyncedAt".to_string(),
                                            Value::String(
                                                chrono::Utc::now()
                                                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                                            ),
                                        );
                                    }
                                    vehicle_number_updates.push((
                                        existing.clone(),
                                        existing_inner.clone(),
                                        updated_inner,
                                        !(number_changed || canon_display_changed),
                                        true,
                                    ));
                                }
                            }
                        }
                    }
                    let mut missing_branch_copies: Vec<Value> = Vec::new();
                    if let Some(raw_sb) = narayani_core::extract_sangh_branch_from_value(&raw_snapshot_for_branches) {
                        let expected_branches = narayani_core::split_sangh_branches(&raw_sb);
                        if expected_branches.len() > 1 {
                            for br in expected_branches {
                                let br_slug = narayani_core::normalize_tenant_slug(&br);
                                let already_exists = matches_copy.iter().any(|m| {
                                    narayani_core::extract_sangh_branch_from_resource(m)
                                        .is_some_and(|existing_sb| {
                                            narayani_core::split_sangh_branches(&existing_sb)
                                                .iter()
                                                .any(|eb| {
                                                    narayani_core::normalize_tenant_slug(eb)
                                                        == br_slug
                                                })
                                        })
                                });
                                if !already_exists {
                                    let mut clone_item = raw_snapshot_for_branches.clone();
                                    narayani_core::set_single_sangh_branch_on_vehicle_value(
                                        &mut clone_item,
                                        &br,
                                    );
                                    missing_branch_copies.push(clone_item);
                                }
                            }
                        }
                    }
                    if missing_branch_copies.is_empty() {
                        None
                    } else {
                        Some(missing_branch_copies)
                    }
                } else {
                    Some(vec![clean_tqms_vehicle_value(item)])
                }
            })
            .flatten()
            .collect()
    };

    for (mut updated_res, before_inner, after_inner, snapshot_only, record_hist) in vehicle_number_updates {
        updated_res.inner_content = Some(after_inner.clone());
        if let Some(existing_id) = updated_res.id {
            s_data
                .cache
                .write()
                .await
                .write(VehicleResource, existing_id, updated_res.clone());
            if let Err(err) = s_data
                .db
                .update_resource(VehicleResource, existing_id, &updated_res)
                .await
            {
                eprintln!(
                    "Failed to update VehicleResource {} vehicle number in DB on TQMS sync: {:?}",
                    existing_id, err
                );
            }
        }
        if record_hist {
            let change_type = if snapshot_only {
                crate::vehicle_history::VehicleChangeType::Sync
            } else {
                crate::vehicle_history::VehicleChangeType::VehicleNumberChange
            };
            let reason = if snapshot_only {
                Some("Updated TQMS snapshot without overwriting confirmed billing profile".to_string())
            } else {
                None
            };
            if let Err(err) = crate::vehicle_history::record_vehicle_change(
                s_data,
                change_type,
                updated_res.id,
                Some(&before_inner),
                Some(&after_inner),
                Some("tqms_sync".to_string()),
                reason,
                None,
            )
            .await
            {
                eprintln!(
                    "Failed to record vehicle change on TQMS match for VehicleResource {:?}: {}",
                    updated_res.id, err
                );
            }
        }
    }

    if uncached_items.is_empty() {
        return Vec::new();
    }

    let mut known_db_vehicles = s_data
        .db
        .read_all_resource(VehicleResource)
        .await
        .unwrap_or_default();

    let mut created_resources = Vec::new();

    let (billed_uids_db, billed_vids_db, billed_plates_db) = {
        let cache = s_data.cache.read().await;
        collect_billed_vehicle_keys_from_cache(&cache)
    };

    for mut clean_item in uncached_items {
        let vid = extract_vehicle_id_str(&clean_item);
        let norm_num = extract_vehicle_norm_num(&clean_item);
        let canonical_key = extract_canonical_norm_num(&clean_item);

        let cand_branch_slug = narayani_core::extract_direct_sangh_branch_from_value(&clean_item)
            .or_else(|| narayani_core::extract_sangh_branch_from_value(&clean_item))
            .map(|b| narayani_core::normalize_tenant_slug(&b))
            .filter(|s| !s.is_empty());

        if let Some(mut existing_db_res) = find_matching_vehicle_resource(
            known_db_vehicles.iter().filter(|r| {
                if r.inner_content
                    .as_ref()
                    .is_some_and(crate::vehicle_reconciliation::is_merged_vehicle)
                {
                    return false;
                }
                if let Some(ref want_slug) = cand_branch_slug {
                    let row_branch = r
                        .sangh_branch
                        .as_deref()
                        .or_else(|| {
                            r.inner_content
                                .as_ref()
                                .and_then(|ic| ic.get("sanghBranch").or_else(|| ic.get("SanghBranch")))
                                .and_then(Value::as_str)
                        });
                    if let Some(rb) = row_branch {
                        return narayani_core::split_sangh_branches(rb)
                            .iter()
                            .any(|eb| narayani_core::normalize_tenant_slug(eb) == *want_slug);
                    }
                    return false;
                }
                true
            }),
            vid.as_deref(),
            &norm_num,
            canonical_key.as_deref(),
        )
        .cloned()
        {
            if let Some(existing_inner) = existing_db_res.inner_content.clone() {
                let raw_snapshot = clean_item.clone();
                let is_protected = is_vehicle_protected_for_sync(
                    &existing_inner,
                    &billed_uids_db,
                    &billed_vids_db,
                    &billed_plates_db,
                );
                if is_protected {
                    let canon_display_changed =
                        is_canonical_equiv_display_change(&existing_inner, &raw_snapshot);
                    if canon_display_changed {
                        let mut updated_inner = if tqms_snapshot_meaningfully_changed(
                            &existing_inner,
                            &raw_snapshot,
                        ) {
                            crate::vehicle_reconciliation::apply_tqms_snapshot_only(
                                &existing_inner,
                                &raw_snapshot,
                            )
                        } else {
                            existing_inner.clone()
                        };
                        updated_inner =
                            apply_tqms_vehicle_number_update(&updated_inner, &raw_snapshot);
                        existing_db_res.inner_content = Some(updated_inner.clone());
                        if let Some(db_id) = existing_db_res.id {
                            let _ = s_data
                                .db
                                .update_resource(VehicleResource, db_id, &existing_db_res)
                                .await;
                        }
                        let _ = crate::vehicle_history::record_vehicle_change(
                            s_data,
                            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                            existing_db_res.id,
                            Some(&existing_inner),
                            Some(&updated_inner),
                            Some("tqms_sync".to_string()),
                            Some("Canonical-equivalent plate display updated".to_string()),
                            None,
                        )
                        .await;
                    } else if tqms_snapshot_meaningfully_changed(&existing_inner, &raw_snapshot) {
                        let updated_inner = crate::vehicle_reconciliation::apply_tqms_snapshot_only(
                            &existing_inner,
                            &raw_snapshot,
                        );
                        existing_db_res.inner_content = Some(updated_inner.clone());
                        if let Some(db_id) = existing_db_res.id {
                            let _ = s_data
                                .db
                                .update_resource(VehicleResource, db_id, &existing_db_res)
                                .await;
                        }
                    }
                } else {
                    merge_local_metadata(&mut clean_item, &existing_inner);
                    let number_changed = has_vehicle_number_changed(&existing_inner, &clean_item)
                        || crate::vehicle_history::detect_vehicle_number_only_change(
                            Some(&existing_inner),
                            Some(&clean_item),
                        )
                        .is_some();
                    let canon_display_changed =
                        is_canonical_equiv_display_change(&existing_inner, &clean_item);
                    let profile_changed =
                        has_unbilled_profile_changed(&existing_inner, &clean_item);
                    if number_changed || canon_display_changed || profile_changed {
                        let mut updated_inner =
                            apply_unbilled_tqms_profile_update(&existing_inner, &clean_item);
                        merge_local_metadata(&mut updated_inner, &existing_inner);
                        existing_db_res.inner_content = Some(updated_inner.clone());
                        if let Some(db_id) = existing_db_res.id {
                            let _ = s_data
                                .db
                                .update_resource(VehicleResource, db_id, &existing_db_res)
                                .await;
                        }
                        let change_type = if number_changed || canon_display_changed {
                            crate::vehicle_history::VehicleChangeType::VehicleNumberChange
                        } else {
                            crate::vehicle_history::VehicleChangeType::Update
                        };
                        let _ = crate::vehicle_history::record_vehicle_change(
                            s_data,
                            change_type,
                            existing_db_res.id,
                            Some(&existing_inner),
                            Some(&updated_inner),
                            Some("tqms_sync".to_string()),
                            None,
                            None,
                        )
                        .await;
                    }
                }
            }
            if let Some(db_id) = existing_db_res.id {
                s_data
                    .cache
                    .write()
                    .await
                    .write(VehicleResource, db_id, existing_db_res.clone());
            }
            continue;
        }

        let variants = expand_tqms_vehicle_by_sangh_branches(&clean_item);
        for (branch_inner, branch_opt) in variants {
            let target_slug = branch_opt
                .as_deref()
                .map(narayani_core::normalize_tenant_slug)
                .unwrap_or_default();
            let already_exists = known_db_vehicles.iter().any(|existing_db_res| {
                let Some(inner) = existing_db_res.inner_content.as_ref() else {
                    return false;
                };
                let existing_vid = extract_vehicle_id_str(inner);
                if let (Some(iv), Some(ev)) = (
                    vid.as_deref().map(str::trim).filter(|s| !s.is_empty()),
                    existing_vid.as_deref().map(str::trim).filter(|s| !s.is_empty()),
                ) {
                    if !iv.eq_ignore_ascii_case(ev) {
                        return false;
                    }
                }
                let vid_match = vid
                    .as_deref()
                    .is_some_and(|v| existing_vid.as_deref().is_some_and(|ev| ev.eq_ignore_ascii_case(v)));
                let num_match =
                    !norm_num.is_empty() && extract_vehicle_norm_num(inner) == norm_num;
                let canon_match = canonical_key
                    .as_deref()
                    .is_some_and(|ck| extract_canonical_norm_num(inner).as_deref() == Some(ck));
                if !(vid_match || num_match || canon_match) {
                    return false;
                }
                if target_slug.is_empty() {
                    return true;
                }
                narayani_core::extract_sangh_branch_from_resource(existing_db_res)
                    .map(|b| narayani_core::normalize_tenant_slug(&b))
                    .is_some_and(|slug| slug == target_slug)
            });
            if already_exists {
                continue;
            }

            let now_str = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let mut new_res = DatabaseResource {
                id: None,
                resource_name: Some(VehicleResource),
                inner_content: Some(branch_inner),
                external_content: Some(json!({ "createdTime": now_str })),
                sangh_branch: branch_opt,
            };

            match s_data
                .db
                .create_resource(VehicleResource, &new_res)
                .await
            {
                Ok(created_id) => {
                    new_res.id = Some(created_id);
                    s_data
                        .cache
                        .write()
                        .await
                        .write(VehicleResource, created_id, new_res.clone());
                    if let Err(err) = crate::vehicle_history::record_vehicle_change(
                        s_data,
                        crate::vehicle_history::VehicleChangeType::Sync,
                        Some(created_id),
                        None,
                        new_res.inner_content.as_ref(),
                        Some("tqms_sync".to_string()),
                        Some("Created from TQMS sync".to_string()),
                        None,
                    )
                    .await
                    {
                        eprintln!(
                            "Failed to record VehicleHistoryResource on TQMS sync for VehicleResource {}: {}",
                            created_id, err
                        );
                    }
                    known_db_vehicles.push(new_res.clone());
                    created_resources.push(new_res);
                }
                Err(err) => {
                    eprintln!("Failed to create TQMS vehicle resource in DB: {err:?}");
                }
            }
        }
    }

    created_resources
}

fn merge_and_annotate_vehicle_results(
    cache: &crate::cache::Cache,
    params: &VehicleSearchParameters,
    tqms_result: Result<Value>,
) -> Result<Value> {
    merge_and_annotate_vehicle_results_scoped(cache, params, tqms_result, None)
}

fn extract_valid_vehicle_type_id(val: &Value) -> Option<Value> {
    for key in ["VehicleTypeId", "vehicleTypeId", "tqmsVehicleTypeId"] {
        if let Some(v) = val.get(key) {
            match v {
                Value::Number(n) => {
                    if n.as_i64().is_some_and(|i| i > 0) || n.as_u64().is_some_and(|u| u > 0) {
                        return Some(Value::Number(n.clone()));
                    }
                }
                Value::String(s) => {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() && trimmed != "0" {
                        if let Ok(parsed) = trimmed.parse::<i64>() {
                            return Some(json!(parsed));
                        }
                        return Some(Value::String(trimmed.to_string()));
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn extract_vehicle_type_str(val: &Value) -> Option<String> {
    for key in ["VehicleType", "vehicleType", "tqmsVehicleType"] {
        if let Some(s) = val.get(key).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

struct VehicleTypeBaseLookups {
    by_type_name: HashMap<String, Value>,
    category_by_type_name: HashMap<String, (Option<Value>, Option<String>)>,
}

struct VehicleTypeLookups {
    tqms_by_type_name: HashMap<String, Value>,
    base: Arc<VehicleTypeBaseLookups>,
    category_lookup: Arc<narayani_core::VehicleCategoryLookup>,
    tenant_branch: Option<String>,
}

type VehicleTypeBaseCacheKey = (u64, u64, u64, usize, u64, usize);
static VEHICLE_TYPE_BASE_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<VehicleTypeBaseCacheKey, Arc<VehicleTypeBaseLookups>>>,
> = OnceLock::new();

struct TqmsHistAliasIndex {
    hist_vid_aliases: HashMap<String, HashSet<String>>,
    hist_norm_aliases: HashMap<String, HashSet<String>>,
}

type TqmsHistAliasCacheKey = (u64, u64, usize);
static TQMS_HIST_ALIAS_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<TqmsHistAliasCacheKey, Arc<TqmsHistAliasIndex>>>,
> = OnceLock::new();

fn get_or_build_tqms_hist_aliases(cache: &crate::cache::Cache) -> Arc<TqmsHistAliasIndex> {
    let hist_len = cache
        .cache
        .get(&ResourceName::VehicleHistoryResource)
        .map_or(0, |m| m.len());
    let key: TqmsHistAliasCacheKey = (
        cache.instance_id(),
        cache.resource_version(ResourceName::VehicleHistoryResource),
        hist_len,
    );
    let lock = TQMS_HIST_ALIAS_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    {
        let guard = lock.read();
        if let Some(hit) = guard.get(&key) {
            return Arc::clone(hit);
        }
    }

    let mut hist_vid_aliases: HashMap<String, HashSet<String>> = HashMap::new();
    let mut hist_norm_aliases: HashMap<String, HashSet<String>> = HashMap::new();
    let histories = cache
        .read_all(crate::resource::ResourceName::VehicleHistoryResource)
        .unwrap_or_default();
    for hist in histories {
        let Some(inner) = hist.inner_content.as_ref() else {
            continue;
        };
        let (_, h_vids, h_norms) =
            crate::vehicle_history::extract_all_identifiers_from_history(inner);
        for vid in &h_vids {
            hist_vid_aliases
                .entry(vid.clone())
                .or_default()
                .extend(h_vids.iter().cloned());
            hist_norm_aliases
                .entry(vid.clone())
                .or_default()
                .extend(h_norms.iter().cloned());
        }
        for n in &h_norms {
            hist_vid_aliases
                .entry(n.clone())
                .or_default()
                .extend(h_vids.iter().cloned());
            hist_norm_aliases
                .entry(n.clone())
                .or_default()
                .extend(h_norms.iter().cloned());
        }
    }

    let built = Arc::new(TqmsHistAliasIndex {
        hist_vid_aliases,
        hist_norm_aliases,
    });
    {
        let mut guard = lock.write();
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(key, Arc::clone(&built));
    }
    built
}

type VehicleCategoryBaseCacheKey = (u64, u64, u64, usize);
static VEHICLE_CATEGORY_BASE_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<VehicleCategoryBaseCacheKey, Arc<VehicleTypeBaseLookups>>>,
> = OnceLock::new();

fn build_vehicle_type_lookups(
    cache: &crate::cache::Cache,
    tenant: Option<&narayani_core::TenantContext>,
    tqms_items: &[Value],
) -> VehicleTypeLookups {
    let mut tqms_by_type_name: HashMap<String, Value> = HashMap::new();
    for item in tqms_items {
        if let (Some(vt), Some(vtid)) = (
            extract_vehicle_type_str(item),
            extract_valid_vehicle_type_id(item),
        ) {
            tqms_by_type_name.entry(vt.to_ascii_lowercase()).or_insert(vtid);
        }
    }

    let tenant_hash = tenant.map_or(0, crate::http_cache::tenant_ctx_hash);

    if cache.is_vehicles_index_fresh() {
        let cat_len = cache
            .cache
            .get(&ResourceName::VehicleCategoryResource)
            .map_or(0, |m| m.len());
        let cat_key: VehicleCategoryBaseCacheKey = (
            cache.instance_id(),
            tenant_hash,
            cache.resource_version(ResourceName::VehicleCategoryResource),
            cat_len,
        );
        let cat_lock =
            VEHICLE_CATEGORY_BASE_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
        let cached_cat_base = {
            let guard = cat_lock.read();
            guard.get(&cat_key).cloned()
        };
        let cat_base = if let Some(hit) = cached_cat_base {
            hit
        } else {
            let mut by_type_name: HashMap<String, Value> = HashMap::new();
            let mut category_by_type_name: HashMap<String, (Option<Value>, Option<String>)> =
                HashMap::new();
            let mut cats_vec = match tenant {
                Some(ctx) => cache
                    .read_all_scoped(ResourceName::VehicleCategoryResource, ctx)
                    .unwrap_or_default(),
                None => cache
                    .read_all(ResourceName::VehicleCategoryResource)
                    .unwrap_or_default(),
            };
            if cats_vec.is_empty() && tenant.is_some() {
                cats_vec = cache
                    .read_all(ResourceName::VehicleCategoryResource)
                    .unwrap_or_default();
            }
            cats_vec.sort_by_key(|c| c.id.unwrap_or(i32::MAX));
            for cat in cats_vec {
                let Some(inner) = cat.inner_content.as_ref() else {
                    continue;
                };
                let cat_id = cat
                    .id
                    .map(|id| json!(id))
                    .or_else(|| inner.get("id").cloned().filter(|v| !v.is_null()));
                let cat_name = inner
                    .get("category_name")
                    .or_else(|| inner.get("categoryName"))
                    .or_else(|| inner.get("category"))
                    .or_else(|| inner.get("name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from);

                let Some(arr) = inner
                    .get("vehicle_types")
                    .or_else(|| inner.get("vehicleTypes"))
                    .and_then(Value::as_array)
                else {
                    continue;
                };

                for vt_val in arr {
                    if let Some(vt_str) = vt_val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        let key = vt_str.to_ascii_lowercase();
                        category_by_type_name
                            .entry(key)
                            .or_insert_with(|| (cat_id.clone(), cat_name.clone()));
                    } else if let Some(vt_obj) = vt_val.as_object() {
                        if let Some(vt_str) = vt_obj
                            .get("name")
                            .or_else(|| vt_obj.get("title"))
                            .or_else(|| vt_obj.get("vehicleType"))
                            .or_else(|| vt_obj.get("VehicleType"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            let key = vt_str.to_ascii_lowercase();
                            if let Some(vtid) = extract_valid_vehicle_type_id(vt_val) {
                                by_type_name.entry(key.clone()).or_insert(vtid);
                            }
                            category_by_type_name
                                .entry(key)
                                .or_insert_with(|| (cat_id.clone(), cat_name.clone()));
                        }
                    }
                }
            }
            let built = Arc::new(VehicleTypeBaseLookups {
                by_type_name,
                category_by_type_name,
            });
            {
                let mut guard = cat_lock.write();
                if guard.len() >= 32 {
                    guard.clear();
                }
                guard.insert(cat_key, Arc::clone(&built));
            }
            built
        };

        let derived = cache.derived();
        let mut by_type_name = HashMap::new();
        derived
            .vehicle_read_index
            .fill_type_ids_for_tenant(tenant, &mut by_type_name);
        for (k, v) in &cat_base.by_type_name {
            by_type_name.entry(k.clone()).or_insert_with(|| v.clone());
        }
        let base = Arc::new(VehicleTypeBaseLookups {
            by_type_name,
            category_by_type_name: cat_base.category_by_type_name.clone(),
        });
        return VehicleTypeLookups {
            tqms_by_type_name,
            base,
            category_lookup: Arc::clone(&derived.category_lookup),
            tenant_branch: tenant.and_then(|ctx| ctx.sangh_branch().map(String::from)),
        };
    }

    let veh_len = cache
        .cache
        .get(&ResourceName::VehicleResource)
        .map_or(0, |m| m.len());
    let cat_len = cache
        .cache
        .get(&ResourceName::VehicleCategoryResource)
        .map_or(0, |m| m.len());
    let cache_key: VehicleTypeBaseCacheKey = (
        cache.instance_id(),
        tenant_hash,
        cache.resource_version(ResourceName::VehicleResource),
        veh_len,
        cache.resource_version(ResourceName::VehicleCategoryResource),
        cat_len,
    );
    let base_lock =
        VEHICLE_TYPE_BASE_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    {
        let guard = base_lock.read();
        if let Some(base) = guard.get(&cache_key) {
            return VehicleTypeLookups {
                tqms_by_type_name,
                base: Arc::clone(base),
                category_lookup: Arc::clone(&cache.derived().category_lookup),
                tenant_branch: tenant.and_then(|ctx| ctx.sangh_branch().map(String::from)),
            };
        }
    }

    let mut by_type_name: HashMap<String, Value> = HashMap::new();
    let mut category_by_type_name: HashMap<String, (Option<Value>, Option<String>)> = HashMap::new();

    let vehicles_res = match tenant {
        Some(ctx) => cache.read_all_scoped(VehicleResource, ctx),
        None => cache.read_all(VehicleResource),
    };
    if let Ok(vehicles) = vehicles_res {
        for res in vehicles {
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            if let (Some(vt), Some(vtid)) = (
                extract_vehicle_type_str(inner),
                extract_valid_vehicle_type_id(inner),
            ) {
                by_type_name.entry(vt.to_ascii_lowercase()).or_insert(vtid);
            }
        }
    }

    let mut cats_vec = match tenant {
        Some(ctx) => cache
            .read_all_scoped(ResourceName::VehicleCategoryResource, ctx)
            .unwrap_or_default(),
        None => cache
            .read_all(ResourceName::VehicleCategoryResource)
            .unwrap_or_default(),
    };
    if cats_vec.is_empty() && tenant.is_some() {
        cats_vec = cache
            .read_all(ResourceName::VehicleCategoryResource)
            .unwrap_or_default();
    }
    cats_vec.sort_by_key(|c| c.id.unwrap_or(i32::MAX));
    for cat in cats_vec {
        let Some(inner) = cat.inner_content.as_ref() else {
            continue;
        };
        let cat_id = cat
            .id
            .map(|id| json!(id))
            .or_else(|| inner.get("id").cloned().filter(|v| !v.is_null()));
        let cat_name = inner
            .get("category_name")
            .or_else(|| inner.get("categoryName"))
            .or_else(|| inner.get("category"))
            .or_else(|| inner.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let Some(arr) = inner
            .get("vehicle_types")
            .or_else(|| inner.get("vehicleTypes"))
            .and_then(Value::as_array)
        else {
            continue;
        };

        for vt_val in arr {
            if let Some(vt_str) = vt_val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                let key = vt_str.to_ascii_lowercase();
                category_by_type_name
                    .entry(key)
                    .or_insert_with(|| (cat_id.clone(), cat_name.clone()));
            } else if let Some(vt_obj) = vt_val.as_object() {
                if let Some(vt_str) = vt_obj
                    .get("name")
                    .or_else(|| vt_obj.get("title"))
                    .or_else(|| vt_obj.get("vehicleType"))
                    .or_else(|| vt_obj.get("VehicleType"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let key = vt_str.to_ascii_lowercase();
                    if let Some(vtid) = extract_valid_vehicle_type_id(vt_val) {
                        by_type_name.entry(key.clone()).or_insert(vtid);
                    }
                    category_by_type_name
                        .entry(key)
                        .or_insert_with(|| (cat_id.clone(), cat_name.clone()));
                }
            }
        }
    }

    let base = Arc::new(VehicleTypeBaseLookups {
        by_type_name,
        category_by_type_name,
    });
    {
        let mut guard = base_lock.write();
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(cache_key, Arc::clone(&base));
    }

    VehicleTypeLookups {
        tqms_by_type_name,
        base,
        category_lookup: Arc::clone(&cache.derived().category_lookup),
        tenant_branch: tenant.and_then(|ctx| ctx.sangh_branch().map(String::from)),
    }
}

fn annotate_vehicle_type_and_category(
    item: &mut Value,
    lookups: &VehicleTypeLookups,
    peer_type_id: Option<&Value>,
) {
    let raw_vt = extract_vehicle_type_str(item).unwrap_or_default();
    let vt_lower = (!raw_vt.is_empty()).then(|| raw_vt.to_ascii_lowercase());
    let cat_entry = vt_lower
        .as_ref()
        .and_then(|k| lookups.base.category_by_type_name.get(k));

    let resolved_vtid = extract_valid_vehicle_type_id(item)
        .or_else(|| peer_type_id.cloned())
        .or_else(|| {
            vt_lower.as_ref().and_then(|k| {
                lookups
                    .tqms_by_type_name
                    .get(k)
                    .or_else(|| lookups.base.by_type_name.get(k))
                    .cloned()
            })
        })
        .or_else(|| cat_entry.and_then(|(cid, _)| cid.clone()));

    let (canonical_billing_cat, canonical_tqms_vt) = lookups
        .category_lookup
        .resolve_canonical_vehicle_types(lookups.tenant_branch.as_deref(), &raw_vt);
    let billing_category = if !canonical_billing_cat.is_empty() {
        canonical_billing_cat
    } else if let Some((_, Some(cname))) = cat_entry {
        cname.clone()
    } else {
        raw_vt.clone()
    };
    let tqms_vehicle_type = if !canonical_tqms_vt.is_empty() {
        canonical_tqms_vt
    } else {
        raw_vt
    };

    if let Some(map) = item.as_object_mut() {
        if let Some(vtid) = resolved_vtid {
            map.entry("VehicleTypeId".to_string()).or_insert(vtid);
        }
        if let Some((cid, cname)) = cat_entry {
            if let Some(id_val) = cid {
                map.entry("vehicleCategoryId".to_string())
                    .or_insert_with(|| id_val.clone());
            }
            if let Some(name_str) = cname {
                map.entry("vehicleCategoryName".to_string())
                    .or_insert_with(|| Value::String(name_str.clone()));
            }
        }
        if !billing_category.is_empty() {
            map.entry("billingCategory".to_string())
                .or_insert_with(|| Value::String(billing_category));
        }
        if !tqms_vehicle_type.is_empty() {
            map.entry("tqmsVehicleType".to_string())
                .or_insert_with(|| Value::String(tqms_vehicle_type));
        }
    }
}

struct ValidBillIndex {
    by_vid: HashMap<String, (i32, usize)>,
    by_plate: HashMap<String, (i32, usize)>,
}

fn record_bill_stat(map: &mut HashMap<String, (i32, usize)>, key: String, bill_id: i32) {
    if key.is_empty() {
        return;
    }
    match map.get_mut(&key) {
        Some((latest_id, count)) => {
            *count += 1;
            if bill_id > *latest_id {
                *latest_id = bill_id;
            }
        }
        None => {
            map.insert(key, (bill_id, 1));
        }
    }
}

type ValidBillIndexCacheKey = (u64, u64, u64, usize);
static VALID_BILL_INDEX_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<ValidBillIndexCacheKey, Arc<ValidBillIndex>>>,
> = OnceLock::new();

fn build_valid_bill_index(
    cache: &crate::cache::Cache,
    tenant: Option<&narayani_core::TenantContext>,
) -> Arc<ValidBillIndex> {
    let bill_len = cache
        .cache
        .get(&ResourceName::BillResource)
        .map_or(0, |m| m.len());
    let tenant_hash = tenant.map_or(0, crate::http_cache::tenant_ctx_hash);
    let cache_key: ValidBillIndexCacheKey = (
        cache.instance_id(),
        tenant_hash,
        cache.resource_version(ResourceName::BillResource),
        bill_len,
    );
    let lock = VALID_BILL_INDEX_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    {
        let guard = lock.read();
        if let Some(hit) = guard.get(&cache_key) {
            return Arc::clone(hit);
        }
    }

    let mut by_vid: HashMap<String, (i32, usize)> = HashMap::new();
    let mut by_plate: HashMap<String, (i32, usize)> = HashMap::new();

    if let Ok(bills) = cache.read_all(ResourceName::BillResource) {
        for bill in bills {
            if !crate::http_cache::is_non_null_tombstone(bill) {
                continue;
            }
            if tenant.is_some_and(|ctx| !ctx.allows_resource(bill)) {
                continue;
            }
            let Some(inner) = bill.inner_content.as_ref() else {
                continue;
            };
            if narayani_core::is_bill_ignored(inner) {
                continue;
            }
            let Some(bill_id) = bill.id.filter(|&id| id > 0) else {
                continue;
            };
            let (vid_opt, vnum_opt) = narayani_core::extract_bill_vehicle(inner);
            if let Some(vid) = vid_opt {
                record_bill_stat(&mut by_vid, vid, bill_id);
            }
            if let Some(vnum) = vnum_opt {
                if let Some(norm) = narayani_core::normalize_vehicle_number(vnum) {
                    record_bill_stat(&mut by_plate, norm, bill_id);
                }
                if let Some(canon) = crate::vehicle_number::canonical_normalized_key(vnum) {
                    record_bill_stat(&mut by_plate, canon, bill_id);
                }
            }
        }
    }

    let built = Arc::new(ValidBillIndex { by_vid, by_plate });
    {
        let mut guard = lock.write();
        if guard.len() >= 32 {
            guard.clear();
        }
        guard.insert(cache_key, Arc::clone(&built));
    }
    built
}

fn lookup_valid_bill_stats_from_report_index(
    report_index: &narayani_storage::ReportIndex,
    tenant: Option<&narayani_core::TenantContext>,
    item: &Value,
    expanded_vids: &HashSet<String>,
    expanded_norms: &HashSet<String>,
) -> Option<(i32, usize)> {
    let mut best: Option<(i32, usize)> = None;
    let mut consider_stat = |max_id: i32, cnt: usize| {
        if cnt == 0 {
            return;
        }
        match best {
            Some((prev_id, prev_cnt)) => {
                best = Some((prev_id.max(max_id), prev_cnt.max(cnt)));
            }
            None => best = Some((max_id, cnt)),
        }
    };
    let allows_receipt = |r: &narayani_storage::ProjectedReceipt| -> bool {
        if r.is_ignored || r.receipt_id <= 0 {
            return false;
        }
        match tenant {
            None => true,
            Some(ctx) => {
                ctx.is_unrestricted_all_branches()
                    || (!r.sangh_branch.is_empty() && ctx.allows_branch_list(&r.sangh_branch))
            }
        }
    };
    let eval_vid = |vid: &str| -> (i32, usize) {
        let vid_norm = narayani_core::normalize_ascii_digits(vid.trim()).to_ascii_lowercase();
        let Some(ids) = report_index.by_vehicle_id.get(vid_norm.as_str()) else {
            return (0, 0);
        };
        let mut max_id = 0i32;
        let mut cnt = 0usize;
        for &id in ids {
            if let Some(r) = report_index.receipts.get(&id) {
                if allows_receipt(r) && r.vehicle_id == vid {
                    max_id = max_id.max(r.receipt_id);
                    cnt += 1;
                }
            }
        }
        (max_id, cnt)
    };
    let eval_plate = |plate: &str| -> (i32, usize) {
        let mut max_id = 0i32;
        let mut cnt = 0usize;
        let mut seen_ids: Vec<i32> = Vec::new();
        for map in [
            &report_index.by_vehicle_norm,
            &report_index.by_canonical_plate,
            &report_index.by_vehicle_alnum,
        ] {
            if let Some(ids) = map.get(plate) {
                for &id in ids {
                    if seen_ids.contains(&id) {
                        continue;
                    }
                    if let Some(r) = report_index.receipts.get(&id) {
                        if allows_receipt(r)
                            && (r.vehicle_number_norm == plate
                                || r.canonical_plate == plate
                                || (!r.vehicle_number.is_empty()
                                    && (normalize_vehicle_num(&r.vehicle_number) == plate
                                        || narayani_core::normalize_vehicle_alnum_upper(
                                            &narayani_core::normalize_ascii_digits(
                                                &r.vehicle_number,
                                            ),
                                        ) == plate)))
                        {
                            seen_ids.push(id);
                            max_id = max_id.max(r.receipt_id);
                            cnt += 1;
                        }
                    }
                }
            }
        }
        (max_id, cnt)
    };

    if let Some(vid) = extract_vehicle_id_str(item) {
        let (mid, cnt) = eval_vid(&vid);
        consider_stat(mid, cnt);
    }
    let norm = extract_vehicle_norm_num(item);
    if !norm.is_empty() {
        let (mid, cnt) = eval_plate(&norm);
        consider_stat(mid, cnt);
    }
    if let Some(canon) = extract_canonical_norm_num(item) {
        let (mid, cnt) = eval_plate(&canon);
        consider_stat(mid, cnt);
    }
    for vid in expanded_vids {
        let (mid, cnt) = eval_vid(vid);
        consider_stat(mid, cnt);
    }
    for p in expanded_norms {
        let (mid, cnt) = eval_plate(p);
        consider_stat(mid, cnt);
    }
    best
}

fn lookup_valid_bill_stats(
    index: &ValidBillIndex,
    item: &Value,
    expanded_vids: &HashSet<String>,
    expanded_norms: &HashSet<String>,
) -> Option<(i32, usize)> {
    let mut best: Option<(i32, usize)> = None;
    let mut consider = |candidate: Option<&(i32, usize)>| {
        if let Some(&(bid, cnt)) = candidate {
            match best {
                Some((prev_id, prev_cnt)) => {
                    best = Some((prev_id.max(bid), prev_cnt.max(cnt)));
                }
                None => best = Some((bid, cnt)),
            }
        }
    };

    if let Some(vid) = extract_vehicle_id_str(item) {
        consider(index.by_vid.get(&vid));
    }
    let norm = extract_vehicle_norm_num(item);
    if !norm.is_empty() {
        consider(index.by_plate.get(&norm));
    }
    if let Some(canon) = extract_canonical_norm_num(item) {
        consider(index.by_plate.get(&canon));
    }
    for vid in expanded_vids {
        consider(index.by_vid.get(vid));
    }
    for p in expanded_norms {
        consider(index.by_plate.get(p));
    }
    best
}

fn cache_match_rank(item: &Value, q_raw: &str, q_norm: &str) -> (u8, i32) {
    let cid = item.get("cache_id").and_then(Value::as_i64).unwrap_or(0) as i32;
    if q_norm.is_empty() && q_raw.is_empty() {
        return (2, cid);
    }
    let norm = extract_vehicle_norm_num(item);
    let exact_id = extract_vehicle_id_str(item).is_some_and(|v| v == q_raw);
    if exact_id || (!q_norm.is_empty() && norm == q_norm) {
        return (3, cid);
    }
    if !q_norm.is_empty() && norm.starts_with(q_norm) {
        return (2, cid);
    }
    (1, cid)
}

fn filter_sangh_branch_value_for_tenant(
    raw: &str,
    tenant: &narayani_core::TenantContext,
) -> String {
    narayani_core::split_sangh_branches(raw)
        .into_iter()
        .filter(|tok| tenant.allows_branch(Some(tok)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn scope_sangh_branch_fields_on_obj(
    obj: &mut serde_json::Map<String, Value>,
    tenant: &narayani_core::TenantContext,
) {
    for (k, v) in obj.iter_mut() {
        if k.eq_ignore_ascii_case("sanghbranch")
            || k.eq_ignore_ascii_case("sangh_branch")
            || k.eq_ignore_ascii_case("sthaniyabranch")
            || k.eq_ignore_ascii_case("sthaniya_branch")
        {
            if let Some(raw) = v.as_str() {
                if !raw.trim().is_empty() {
                    let filtered = filter_sangh_branch_value_for_tenant(raw, tenant);
                    *v = Value::String(filtered);
                }
            }
        }
    }
}

fn scope_vehicle_sangh_branches_for_tenant(
    item: &mut Value,
    tenant: &narayani_core::TenantContext,
) {
    if tenant.is_unrestricted_all_branches() {
        return;
    }
    let Some(map) = item.as_object_mut() else {
        return;
    };
    scope_sangh_branch_fields_on_obj(map, tenant);
    for (k, v) in map.iter_mut() {
        if k.eq_ignore_ascii_case("owners") {
            if let Some(arr) = v.as_array_mut() {
                for owner in arr {
                    if let Some(owner_obj) = owner.as_object_mut() {
                        scope_sangh_branch_fields_on_obj(owner_obj, tenant);
                    }
                }
            } else if let Some(owner_obj) = v.as_object_mut() {
                scope_sangh_branch_fields_on_obj(owner_obj, tenant);
            }
        } else if k.eq_ignore_ascii_case("owner") {
            if let Some(owner_obj) = v.as_object_mut() {
                scope_sangh_branch_fields_on_obj(owner_obj, tenant);
            }
        }
    }
}

fn find_tenant_cached_sangh_branch(
    cache: &crate::cache::Cache,
    item: &Value,
    tenant: &narayani_core::TenantContext,
) -> Option<String> {
    if tenant.is_unrestricted_all_branches() {
        return None;
    }
    let derived = cache.derived();
    let vri = &derived.vehicle_read_index;
    let fallback_tenant_branch = || {
        tenant
            .sangh_branch()
            .and_then(narayani_core::primary_sangh_branch)
    };
    let check_slots = |slots: &[usize]| -> Option<String> {
        for &slot in slots {
            if let Some(pv) = vri.vehicles.get(slot) {
                if !pv.is_merged && vri.allows_vehicle(pv, tenant) {
                    let sb = pv.sangh_branch.trim();
                    if !sb.is_empty() {
                        return Some(sb.to_string());
                    }
                    if let Some(tb) = fallback_tenant_branch() {
                        return Some(tb);
                    }
                }
            }
        }
        None
    };

    if vri.built {
        if let Some(vid) = extract_vehicle_id_str(item) {
            let vid_lower = vid.to_ascii_lowercase();
            if let Some(slots) = vri.by_vehicle_id.get(&vid_lower) {
                if let Some(b) = check_slots(slots) {
                    return Some(b);
                }
            }
        }
        if let Some(uid) = item
            .get("vehicleUid")
            .or_else(|| item.get("vehicle_uid"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let uid_lower = uid.to_ascii_lowercase();
            if let Some(slots) = vri.by_uid.get(uid).or_else(|| vri.by_uid.get(&uid_lower)) {
                if let Some(b) = check_slots(slots) {
                    return Some(b);
                }
            }
        }
        let norm = extract_vehicle_norm_num(item);
        if !norm.is_empty() {
            let norm_lower = norm.to_ascii_lowercase();
            let norm_alnum = narayani_core::normalize_vehicle_search(&norm);
            for key in [norm.as_str(), norm_lower.as_str(), norm_alnum.as_str()] {
                if let Some(slots) = vri
                    .by_plate_norm
                    .get(key)
                    .or_else(|| vri.by_plate_alnum.get(key))
                {
                    if let Some(b) = check_slots(slots) {
                        return Some(b);
                    }
                }
            }
        }
        if let Some(canon) = extract_canonical_norm_num(item) {
            let canon_lower = canon.to_ascii_lowercase();
            let canon_alnum = narayani_core::normalize_vehicle_search(&canon);
            for key in [canon.as_str(), canon_lower.as_str(), canon_alnum.as_str()] {
                if let Some(slots) = vri
                    .by_plate_norm
                    .get(key)
                    .or_else(|| vri.by_plate_alnum.get(key))
                {
                    if let Some(b) = check_slots(slots) {
                        return Some(b);
                    }
                }
            }
        }
    } else if let Ok(vehicles) = cache.read_all_scoped(VehicleResource, tenant) {
        let vid = extract_vehicle_id_str(item);
        let norm = extract_vehicle_norm_num(item);
        let canon = extract_canonical_norm_num(item);
        for res in vehicles {
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            if crate::vehicle_reconciliation::is_merged_vehicle(inner) {
                continue;
            }
            let vid_match = vid
                .as_deref()
                .is_some_and(|v| extract_vehicle_id_str(inner).as_deref() == Some(v));
            let plate_match = (!norm.is_empty() && extract_vehicle_norm_num(inner) == norm)
                || (canon.is_some() && extract_canonical_norm_num(inner) == canon);
            if vid_match || plate_match {
                return res
                    .sangh_branch
                    .clone()
                    .or_else(|| narayani_core::extract_sangh_branch_from_resource(res))
                    .or_else(fallback_tenant_branch);
            }
        }
    }

    // Also match via tenant-scoped VehicleHistoryResource chain (handles plate rename A -> B)
    let raw_plate = extract_raw_vehicle_num(item).unwrap_or("");
    if !raw_plate.trim().is_empty() {
        let hist_idx = derived.history_search_for_tenant(tenant);
        let exp = hist_idx.expand_query(raw_plate);
        let has_exp_matches = !exp.matched_db_ids.is_empty()
            || !exp.matched_vehicle_ids.is_empty()
            || !exp.matched_vehicle_uids.is_empty()
            || !exp.matched_norm_numbers.is_empty()
            || !exp.matched_canonical_norms.is_empty();
        if has_exp_matches {
            if vri.built {
                for &slot in vri.indices_for_tenant(tenant).iter() {
                    if let Some(pv) = vri.vehicles.get(slot) {
                        if !pv.is_merged && pv.matches_expansion(&exp) {
                            let sb = pv.sangh_branch.trim();
                            return if !sb.is_empty() {
                                Some(sb.to_string())
                            } else {
                                fallback_tenant_branch()
                            };
                        }
                    }
                }
            } else if let Ok(vehicles) = cache.read_all_scoped(VehicleResource, tenant) {
                for res in vehicles {
                    if let Some(inner) = res.inner_content.as_ref() {
                        if !crate::vehicle_reconciliation::is_merged_vehicle(inner)
                            && exp.matches_vehicle_inner(res.id, inner)
                        {
                            return res
                                .sangh_branch
                                .clone()
                                .or_else(|| narayani_core::extract_sangh_branch_from_resource(res))
                                .or_else(fallback_tenant_branch);
                        }
                    }
                }
            }
        }
    }

    None
}

fn tqms_item_belongs_to_tenant(
    cache: &crate::cache::Cache,
    item: &Value,
    tenant: &narayani_core::TenantContext,
) -> bool {
    tenant.is_unrestricted_all_branches()
        || tenant.allows_value(item)
        || find_tenant_cached_sangh_branch(cache, item, tenant).is_some()
}

fn merge_and_annotate_vehicle_results_scoped(
    cache: &crate::cache::Cache,
    params: &VehicleSearchParameters,
    tqms_result: Result<Value>,
    tenant: Option<&narayani_core::TenantContext>,
) -> Result<Value> {
    let mut tqms_payload = None;
    let mut tqms_items: Vec<Value> = Vec::new();
    let mut tqms_err = None;

    match tqms_result {
        Ok(mut val) => {
            if let Some(Value::Array(arr)) = val.pointer_mut("/Data/Data").map(Value::take) {
                tqms_items = arr;
            }
            tqms_payload = Some(val);
        }
        Err(err) => {
            tqms_err = Some(err);
        }
    }

    if let Some(ctx) = tenant {
        if !ctx.is_unrestricted_all_branches() {
            tqms_items.retain(|item| tqms_item_belongs_to_tenant(cache, item, ctx));
        }
    }

    let mut raw_cache_hits =
        search_cache_vehicles_with_id_lookup_scoped(cache, params, &tqms_items, tenant);
    raw_cache_hits.retain(|(_, item)| !crate::vehicle_reconciliation::is_merged_vehicle(item));

    let mut tqms_by_vid: HashMap<String, Value> = HashMap::with_capacity(tqms_items.len());
    let mut tqms_by_norm: HashMap<String, Value> = HashMap::with_capacity(tqms_items.len());
    let mut tqms_ids: HashSet<String> = HashSet::with_capacity(tqms_items.len());
    let mut tqms_norms: HashSet<String> = HashSet::with_capacity(tqms_items.len() * 2);
    let mut tqms_plate_by_vid: HashMap<String, String> = HashMap::new();
    let mut tqms_type_id_by_vid: HashMap<String, Value> = HashMap::new();
    let mut tqms_type_id_by_norm: HashMap<String, Value> = HashMap::new();
    for item in &tqms_items {
        let vtid = extract_valid_vehicle_type_id(item);
        if let Some(vid) = extract_vehicle_id_str(item) {
            tqms_by_vid.entry(vid.clone()).or_insert_with(|| item.clone());
            if let Some(raw_num) = extract_raw_vehicle_num(item)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                tqms_plate_by_vid
                    .entry(vid.clone())
                    .or_insert_with(|| raw_num.to_string());
            }
            if let Some(ref tid) = vtid {
                tqms_type_id_by_vid.entry(vid.clone()).or_insert_with(|| tid.clone());
            }
            tqms_ids.insert(vid);
        }
        let norm = extract_vehicle_norm_num(item);
        if !norm.is_empty() {
            tqms_by_norm.entry(norm.clone()).or_insert_with(|| item.clone());
            if let Some(ref tid) = vtid {
                tqms_type_id_by_norm.entry(norm.clone()).or_insert_with(|| tid.clone());
            }
            tqms_norms.insert(norm);
        }
        if let Some(canon_norm) = extract_canonical_norm_num(item) {
            tqms_by_norm.entry(canon_norm.clone()).or_insert_with(|| item.clone());
            if let Some(ref tid) = vtid {
                tqms_type_id_by_norm
                    .entry(canon_norm.clone())
                    .or_insert_with(|| tid.clone());
            }
            tqms_norms.insert(canon_norm);
        }
    }

    let mut cache_ids: HashSet<String> = HashSet::with_capacity(raw_cache_hits.len());
    let mut cache_norms: HashSet<String> = HashSet::with_capacity(raw_cache_hits.len() * 2);
    let mut cache_type_id_by_vid: HashMap<String, Value> = HashMap::new();
    let mut cache_type_id_by_norm: HashMap<String, Value> = HashMap::new();
    let mut cache_peer_by_vid: HashMap<String, (Option<i32>, Value)> = HashMap::new();
    let mut cache_peer_by_norm: HashMap<String, (Option<i32>, Value)> = HashMap::new();
    for (cid, item) in &raw_cache_hits {
        let vtid = extract_valid_vehicle_type_id(item);
        if let Some(vid) = extract_vehicle_id_str(item) {
            cache_peer_by_vid.entry(vid.clone()).or_insert_with(|| (*cid, item.clone()));
            if let Some(ref tid) = vtid {
                cache_type_id_by_vid.entry(vid.clone()).or_insert_with(|| tid.clone());
            }
            cache_ids.insert(vid);
        }
        let norm = extract_vehicle_norm_num(item);
        if !norm.is_empty() {
            cache_peer_by_norm.entry(norm.clone()).or_insert_with(|| (*cid, item.clone()));
            if let Some(ref tid) = vtid {
                cache_type_id_by_norm.entry(norm.clone()).or_insert_with(|| tid.clone());
            }
            cache_norms.insert(norm);
        }
        if let Some(canon_norm) = extract_canonical_norm_num(item) {
            cache_peer_by_norm.entry(canon_norm.clone()).or_insert_with(|| (*cid, item.clone()));
            if let Some(ref tid) = vtid {
                cache_type_id_by_norm
                    .entry(canon_norm.clone())
                    .or_insert_with(|| tid.clone());
            }
            cache_norms.insert(canon_norm);
        }
    }

    let derived = cache.derived();
    let latest_plate_index = resolve_latest_plate_index_from_cache(cache, &derived, tenant);
    let hist_dirty = cache.is_history_dirty();
    let tqms_hist_fallback = if hist_dirty {
        Some(get_or_build_tqms_hist_aliases(cache))
    } else {
        None
    };
    if !tqms_ids.is_empty() || !tqms_norms.is_empty() {
        if let Some(ref tqms_hist) = tqms_hist_fallback {
            let snap_ids: Vec<String> = tqms_ids.iter().cloned().collect();
            let snap_norms: Vec<String> = tqms_norms.iter().cloned().collect();
            for id in &snap_ids {
                if let Some(s) = tqms_hist.hist_vid_aliases.get(id) {
                    tqms_ids.extend(s.iter().cloned());
                }
                if let Some(s) = tqms_hist.hist_norm_aliases.get(id) {
                    tqms_norms.extend(s.iter().cloned());
                }
            }
            for n in &snap_norms {
                if let Some(s) = tqms_hist.hist_vid_aliases.get(n) {
                    tqms_ids.extend(s.iter().cloned());
                }
                if let Some(s) = tqms_hist.hist_norm_aliases.get(n) {
                    tqms_norms.extend(s.iter().cloned());
                }
            }
        } else {
            let snap_ids: Vec<String> = tqms_ids.iter().cloned().collect();
            let snap_norms: Vec<String> = tqms_norms.iter().cloned().collect();
            let vid_refs: Vec<&str> = snap_ids.iter().map(String::as_str).collect();
            let norm_refs: Vec<&str> = snap_norms.iter().map(String::as_str).collect();
            derived.history_search_index.collect_direct_aliases_into(
                &vid_refs,
                &norm_refs,
                &mut tqms_ids,
                &mut tqms_norms,
            );
        }
    }
    if !cache_ids.is_empty() || !cache_norms.is_empty() {
        if let Some(ref tqms_hist) = tqms_hist_fallback {
            let snap_ids: Vec<String> = cache_ids.iter().cloned().collect();
            let snap_norms: Vec<String> = cache_norms.iter().cloned().collect();
            for id in &snap_ids {
                if let Some(s) = tqms_hist.hist_vid_aliases.get(id) {
                    cache_ids.extend(s.iter().cloned());
                }
                if let Some(s) = tqms_hist.hist_norm_aliases.get(id) {
                    cache_norms.extend(s.iter().cloned());
                }
            }
            for n in &snap_norms {
                if let Some(s) = tqms_hist.hist_vid_aliases.get(n) {
                    cache_ids.extend(s.iter().cloned());
                }
                if let Some(s) = tqms_hist.hist_norm_aliases.get(n) {
                    cache_norms.extend(s.iter().cloned());
                }
            }
        } else {
            let snap_ids: Vec<String> = cache_ids.iter().cloned().collect();
            let snap_norms: Vec<String> = cache_norms.iter().cloned().collect();
            let vid_refs: Vec<&str> = snap_ids.iter().map(String::as_str).collect();
            let norm_refs: Vec<&str> = snap_norms.iter().map(String::as_str).collect();
            derived.history_search_index.collect_direct_aliases_into(
                &vid_refs,
                &norm_refs,
                &mut cache_ids,
                &mut cache_norms,
            );
        }
    }

    let bill_map_len = cache
        .cache
        .get(&ResourceName::BillResource)
        .map_or(0, |m| m.len());
    let use_report_index_bills = cache.report_index.receipts.len() == bill_map_len;
    let valid_bill_index_fallback = if use_report_index_bills {
        None
    } else {
        Some(build_valid_bill_index(cache, tenant))
    };
    let type_lookups = build_vehicle_type_lookups(cache, tenant, &tqms_items);
    let tqms_live_ok = tqms_err.is_none();

    let mut cache_in_tqms_items: Vec<Value> = Vec::new();
    let mut cache_only_items: Vec<Value> = Vec::new();
    for (cache_id, mut item) in raw_cache_hits {
        let vid_opt = extract_vehicle_id_str(&item);
        let norm = extract_vehicle_norm_num(&item);
        let canon_opt = extract_canonical_norm_num(&item);

        let in_tqms = vid_opt.as_ref().is_some_and(|vid| tqms_ids.contains(vid))
            || (!norm.is_empty() && tqms_norms.contains(&norm))
            || canon_opt.as_ref().is_some_and(|c| tqms_norms.contains(c));

        let mut exp_vids = HashSet::new();
        let mut exp_norms = HashSet::new();
        if let Some(ref tqms_hist) = tqms_hist_fallback {
            if let Some(ref vid) = vid_opt {
                if let Some(s) = tqms_hist.hist_vid_aliases.get(vid) {
                    exp_vids.extend(s.iter().cloned());
                }
                if let Some(s) = tqms_hist.hist_norm_aliases.get(vid) {
                    exp_norms.extend(s.iter().cloned());
                }
            }
            if !norm.is_empty() {
                if let Some(s) = tqms_hist.hist_vid_aliases.get(&norm) {
                    exp_vids.extend(s.iter().cloned());
                }
                if let Some(s) = tqms_hist.hist_norm_aliases.get(&norm) {
                    exp_norms.extend(s.iter().cloned());
                }
            }
        } else {
            let vid_slice: Vec<&str> = vid_opt.as_deref().into_iter().collect();
            let norm_slice: Vec<&str> = (!norm.is_empty()).then_some(norm.as_str()).into_iter().collect();
            derived.history_search_index.collect_direct_aliases_into(
                &vid_slice,
                &norm_slice,
                &mut exp_vids,
                &mut exp_norms,
            );
        }
        let bill_stats = if let Some(ref vbi) = valid_bill_index_fallback {
            lookup_valid_bill_stats(vbi, &item, &exp_vids, &exp_norms)
        } else {
            lookup_valid_bill_stats_from_report_index(
                &cache.report_index,
                tenant,
                &item,
                &exp_vids,
                &exp_norms,
            )
        };
        let (has_valid_bill, valid_bill_id, valid_bill_count) = match bill_stats {
            Some((bid, cnt)) => (true, Some(bid.to_string()), cnt),
            None => (false, None, 0usize),
        };

        // Decision #6.2: When live TQMS succeeded, omit cache-only items that have NO valid BillResource.
        if tqms_live_ok && !in_tqms && !has_valid_bill {
            continue;
        }

        insert_vehicle_flags(&mut item, "cache", true, in_tqms, cache_id);
        if let Value::Object(ref mut map) = item {
            map.insert("has_valid_bill".to_string(), Value::Bool(has_valid_bill));
            if let Some(bid) = valid_bill_id {
                map.insert("valid_bill_resource_id".to_string(), Value::String(bid));
            }
            map.insert("valid_bill_count".to_string(), json!(valid_bill_count));
        }

        let peer_tid = vid_opt
            .as_ref()
            .and_then(|vid| tqms_type_id_by_vid.get(vid))
            .or_else(|| tqms_type_id_by_norm.get(&norm))
            .or_else(|| canon_opt.as_ref().and_then(|c| tqms_type_id_by_norm.get(c)));
        annotate_vehicle_type_and_category(&mut item, &type_lookups, peer_tid);

        let matched_tenant_branch = tenant.and_then(|ctx| {
            if ctx.is_unrestricted_all_branches() {
                None
            } else {
                find_tenant_cached_sangh_branch(cache, &item, ctx)
            }
        });
        if let Some(ctx) = tenant {
            scope_vehicle_sangh_branches_for_tenant(&mut item, ctx);
        }
        if let Some(ctx) = tenant {
            if !ctx.is_unrestricted_all_branches() {
                let has_top_branch = item
                    .get("sanghBranch")
                    .or_else(|| item.get("SanghBranch"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty());
                if !has_top_branch {
                    let fallback_branch = matched_tenant_branch.or_else(|| {
                        ctx.sangh_branch()
                            .and_then(narayani_core::primary_sangh_branch)
                    });
                    if let (Some(branch), Value::Object(ref mut map)) = (fallback_branch, &mut item)
                    {
                        map.insert("SanghBranch".to_string(), Value::String(branch.clone()));
                        map.insert("sanghBranch".to_string(), Value::String(branch));
                    }
                }
            }
        }

        let is_confirmed_or_billed = has_valid_bill
            || item.get("confirmedProfile").is_some_and(Value::is_object);
        let applied_hist = crate::vehicle_history::apply_latest_vehicle_number_to_vehicle_value(
            &mut item,
            cache_id,
            false,
            &latest_plate_index,
        );
        if !applied_hist && !is_confirmed_or_billed {
            if let Some(live_plate) = vid_opt.as_ref().and_then(|vid| tqms_plate_by_vid.get(vid)) {
                let is_canonical_alias = extract_raw_vehicle_num(&item)
                    .is_some_and(|cur| is_same_canonical_or_normalized_plate(cur, live_plate));
                if !is_canonical_alias {
                    if let Value::Object(ref mut map) = item {
                        map.insert("VehicleNumber".to_string(), Value::String(live_plate.clone()));
                        let norm_display = narayani_core::normalize_vehicle_number(live_plate)
                            .unwrap_or_else(|| live_plate.clone());
                        map.insert(
                            "NormalizedVehicleNumber".to_string(),
                            Value::String(norm_display),
                        );
                    }
                }
            }
        }

        let synthetic_res = DatabaseResource {
            id: cache_id,
            resource_name: Some(VehicleResource),
            inner_content: Some(item.clone()),
            external_content: None,
            sangh_branch: item
                .get("sanghBranch")
                .and_then(Value::as_str)
                .map(str::to_string),
        };
        let v_uid = crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(&synthetic_res, None);
        let v_ver = crate::vehicle_reconciliation::extract_vehicle_version(&item);
        let op_meta = crate::vehicle_reconciliation::extract_operational_metadata(&item);
        let tqms_peer = vid_opt
            .as_ref()
            .and_then(|vid| tqms_by_vid.get(vid))
            .or_else(|| tqms_by_norm.get(&norm))
            .or_else(|| canon_opt.as_ref().and_then(|c| tqms_by_norm.get(c)))
            .or_else(|| item.get("tqmsSnapshot"));
        let hint = if let Some(peer) = tqms_peer {
            let confirmed_prof = crate::vehicle_reconciliation::extract_confirmed_profile(&item);
            if !crate::vehicle_reconciliation::compare_profiles(&confirmed_prof, peer)
                .diffs
                .is_empty()
            {
                "DIFF_DETECTED"
            } else {
                "MATCHED"
            }
        } else {
            "MATCHED"
        };
        if let Value::Object(ref mut map) = item {
            map.insert("vehicleUid".to_string(), Value::String(v_uid));
            map.insert("version".to_string(), Value::Number(v_ver.into()));
            map.insert("operationalMetadata".to_string(), op_meta);
            map.insert("reconciliationHint".to_string(), Value::String(hint.to_string()));
        }

        if in_tqms {
            cache_in_tqms_items.push(item);
        } else {
            cache_only_items.push(item);
        }
    }

    let q_raw = params.vehicle_number.as_deref().map(str::trim).unwrap_or("");
    let q_norm = normalize_vehicle_num(q_raw);
    cache_only_items.sort_by(|a, b| {
        cache_match_rank(b, q_raw, &q_norm).cmp(&cache_match_rank(a, q_raw, &q_norm))
    });

    let page = params.page.unwrap_or(1).max(1) as usize;
    let page_size = params.page_size.unwrap_or(20).clamp(1, 100) as usize;

    let dedup_cache_results = |items: Vec<Value>| -> Vec<Value> {
        let score = |item: &Value| {
            (
                item.get("has_valid_bill")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                item.get("is_in_tqms").and_then(Value::as_bool).unwrap_or(false),
                item.get("valid_bill_count")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                item.get("cache_id").and_then(Value::as_i64).unwrap_or(0),
            )
        };
        let mut by_key: HashMap<String, usize> = HashMap::new();
        let mut deduped: Vec<Value> = Vec::with_capacity(items.len());
        for item in items {
            let plate = extract_raw_vehicle_num(&item)
                .map(|s| {
                    let ascii = narayani_core::normalize_ascii_digits(s.trim());
                    narayani_core::normalize_vehicle_number(&ascii)
                        .unwrap_or_else(|| normalize_vehicle_num(&ascii))
                })
                .unwrap_or_default();
            let branch = narayani_core::primary_sangh_branch(
                item.get("sanghBranch")
                    .or_else(|| item.get("SanghBranch"))
                    .and_then(Value::as_str)
                    .unwrap_or(""),
            )
            .map(|b| narayani_core::normalize_tenant_slug(&b))
            .unwrap_or_default();
            let key = if plate.is_empty() {
                format!(
                    "id:{}|{}",
                    extract_vehicle_id_str(&item).unwrap_or_default(),
                    branch
                )
            } else {
                format!("plate:{plate}|{branch}")
            };
            if let Some(&idx) = by_key.get(&key) {
                if score(&item) > score(&deduped[idx]) {
                    deduped[idx] = item;
                }
            } else {
                by_key.insert(key, deduped.len());
                deduped.push(item);
            }
        }
        deduped
    };

    let combined_cache_items = dedup_cache_results(
        cache_in_tqms_items
            .into_iter()
            .chain(cache_only_items)
            .collect(),
    );

    let offset = page.saturating_sub(1).saturating_mul(page_size);
    let cache_results: Vec<Value> = combined_cache_items
        .into_iter()
        .skip(offset)
        .take(page_size)
        .collect();

    let mut tqms_results: Vec<Value> = Vec::with_capacity(tqms_items.len());
    for mut item in tqms_items {
        let vid_opt = extract_vehicle_id_str(&item);
        let norm = extract_vehicle_norm_num(&item);
        let canon_opt = extract_canonical_norm_num(&item);

        let in_billing = vid_opt.as_ref().is_some_and(|vid| cache_ids.contains(vid))
            || (!norm.is_empty() && cache_norms.contains(&norm))
            || canon_opt.as_ref().is_some_and(|c| cache_norms.contains(c));
        insert_vehicle_flags(&mut item, "tqms", in_billing, true, None);

        let peer_tid = vid_opt
            .as_ref()
            .and_then(|vid| cache_type_id_by_vid.get(vid))
            .or_else(|| cache_type_id_by_norm.get(&norm))
            .or_else(|| canon_opt.as_ref().and_then(|c| cache_type_id_by_norm.get(c)));
        annotate_vehicle_type_and_category(&mut item, &type_lookups, peer_tid);

        let matched_tenant_branch = tenant.and_then(|ctx| {
            if ctx.is_unrestricted_all_branches() {
                None
            } else {
                find_tenant_cached_sangh_branch(cache, &item, ctx)
            }
        });
        if let Some(ctx) = tenant {
            scope_vehicle_sangh_branches_for_tenant(&mut item, ctx);
        }
        if let Some(ctx) = tenant {
            if !ctx.is_unrestricted_all_branches() {
                let has_top_branch = item
                    .get("sanghBranch")
                    .or_else(|| item.get("SanghBranch"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty());
                if !has_top_branch {
                    let fallback_branch = matched_tenant_branch.or_else(|| {
                        ctx.sangh_branch()
                            .and_then(narayani_core::primary_sangh_branch)
                    });
                    if let (Some(branch), Value::Object(ref mut map)) = (fallback_branch, &mut item)
                    {
                        map.insert("SanghBranch".to_string(), Value::String(branch.clone()));
                        map.insert("sanghBranch".to_string(), Value::String(branch));
                    }
                }
            }
        }

        let peer_cache = vid_opt
            .as_ref()
            .and_then(|vid| cache_peer_by_vid.get(vid))
            .or_else(|| cache_peer_by_norm.get(&norm))
            .or_else(|| canon_opt.as_ref().and_then(|c| cache_peer_by_norm.get(c)));
        let (matched_cache_id, matched_uid, tqms_hint, confirmed_plate_diff) =
            if let Some((cid, c_item)) = peer_cache {
                let synthetic_res = DatabaseResource {
                    id: *cid,
                    resource_name: Some(VehicleResource),
                    inner_content: Some(c_item.clone()),
                    external_content: None,
                    sangh_branch: c_item
                        .get("sanghBranch")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                };
                let uid =
                    crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(&synthetic_res, None);
                let confirmed_prof =
                    crate::vehicle_reconciliation::extract_confirmed_profile(c_item);
                let confirmed_plate = extract_raw_vehicle_num(&confirmed_prof)
                    .or_else(|| extract_raw_vehicle_num(c_item))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let live_plate = extract_raw_vehicle_num(&item)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let plate_diff = match (confirmed_plate, live_plate) {
                    (Some(cp), Some(lp)) if !is_same_canonical_or_normalized_plate(&cp, lp) => {
                        Some(cp)
                    }
                    _ => None,
                };
                let hint = if plate_diff.is_some()
                    || !crate::vehicle_reconciliation::compare_profiles(&confirmed_prof, &item)
                        .diffs
                        .is_empty()
                {
                    "DIFF_DETECTED"
                } else {
                    "MATCHED"
                };
                (*cid, Some(uid), hint, plate_diff)
            } else if in_billing {
                (None, None, "MATCHED", None)
            } else {
                (None, None, "NEW", None)
            };

        // Preserve live TQMS plate (e.g. updated VehicleNumber) instead of overwriting it
        // with a stale VehicleHistory/confirmed plate; expose confirmedVehicleNumber on diff.
        let raw_live_plate_opt = extract_raw_vehicle_num(&item)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Value::Object(ref mut map) = item {
            if let Some(raw_live_plate) = raw_live_plate_opt {
                let norm_display = narayani_core::normalize_vehicle_number(&raw_live_plate)
                    .unwrap_or_else(|| raw_live_plate.clone());
                map.insert("VehicleNumber".to_string(), Value::String(raw_live_plate));
                map.insert(
                    "NormalizedVehicleNumber".to_string(),
                    Value::String(norm_display),
                );
            }
            if let Some(cp) = confirmed_plate_diff {
                map.insert("confirmedVehicleNumber".to_string(), Value::String(cp.clone()));
                map.entry("previousVehicleNumber".to_string())
                    .or_insert_with(|| Value::String(cp));
            }
            map.insert("reconciliationHint".to_string(), Value::String(tqms_hint.to_string()));
            if let Some(cid) = matched_cache_id {
                map.insert("matchedCacheId".to_string(), Value::Number(cid.into()));
            }
            if let Some(uid) = matched_uid {
                map.insert("matchedVehicleUid".to_string(), Value::String(uid));
            }
        }

        tqms_results.push(item);
    }

    if let Some(err) = tqms_err {
        if cache_results.is_empty() {
            return Err(err);
        }
        return Ok(json!({
            "Code": 200,
            "Message": "Cache search results (TQMS unavailable)",
            "Data": {
                "cache_results": cache_results,
                "tqms_results": []
            }
        }));
    }

    let mut payload = tqms_payload.unwrap_or_else(|| json!({ "Code": 200, "Data": {} }));
    if let Some(data_obj) = payload.get_mut("Data").and_then(Value::as_object_mut) {
        data_obj.remove("Data");
        data_obj.insert("cache_results".to_string(), Value::Array(cache_results));
        data_obj.insert("tqms_results".to_string(), Value::Array(tqms_results));
    } else if let Some(root_obj) = payload.as_object_mut() {
        root_obj.insert(
            "Data".to_string(),
            json!({
                "cache_results": cache_results,
                "tqms_results": tqms_results
            }),
        );
    }

    Ok(payload)
}

pub async fn search_vehicles(
    vehicle_search_parameters: web::Json<VehicleSearchParameters>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let mut params = vehicle_search_parameters.into_inner();
    if let Some(ref mut vn) = params.vehicle_number {
        *vn = narayani_core::normalize_ascii_digits(vn);
    }
    if params.is_empty() {
        return HttpResponse::BadRequest().body("At least one search parameter must be provided");
    }

    params.sangh_branch = params
        .sangh_branch
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && !narayani_core::is_all_branches_token(s));

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    if !tenant_ctx.is_unrestricted_all_branches() {
        let allowed_requested = params
            .sangh_branch
            .as_deref()
            .filter(|req_b| tenant_ctx.allows_branch(Some(req_b)))
            .map(str::to_string);
        params.sangh_branch = allowed_requested.or_else(|| {
            tenant_ctx
                .sangh_branch()
                .and_then(narayani_core::primary_sangh_branch)
        });
    }

    // Cold-load BillResource, VehicleHistoryResource, and VehicleCategoryResource BEFORE
    // running ensure_tqms_vehicles_in_cache_and_db so billed/confirmed vehicles are protected.
    let cold_tables: Vec<crate::resource::ResourceName> = {
        let cache_r = s_data.cache.read().await;
        [
            crate::resource::ResourceName::BillResource,
            crate::resource::ResourceName::VehicleHistoryResource,
            crate::resource::ResourceName::VehicleCategoryResource,
        ]
        .into_iter()
        .filter(|&res_name| {
            let is_empty = cache_r.read_all(res_name).map(|v| v.is_empty()).unwrap_or(true);
            !cache_r.is_fully_loaded(res_name) && is_empty
        })
        .collect()
    };
    for res_name in cold_tables {
        if let Ok(items) = s_data.db.read_all_resource(res_name).await {
            let mut cache_w = s_data.cache.write().await;
            for item in items {
                if let Some(id) = item.id {
                    cache_w.write(res_name, id, item);
                }
            }
            cache_w.mark_fully_loaded(res_name);
        }
    }

    // Live TQMS may label the same tenant vehicles with a different branch display name
    // (e.g. "Narayani Sangh Hetauda" vs "lodbod-sthaniya"). Query TQMS without forcing
    // the local slug on plate searches, and retry once without sanghBranch on empty owner
    // searches; then strictly filter results against tenant_ctx + cached tenant vehicles.
    let mut tqms_query_params = params.clone();
    let has_vehicle_number = tqms_query_params
        .vehicle_number
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    let has_owner_name = tqms_query_params
        .owner_name
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    let had_branch_filter = tqms_query_params.sangh_branch.is_some();
    if had_branch_filter && has_vehicle_number {
        tqms_query_params.sangh_branch = None;
    }

    let search_sf_key = format!(
        "{}|{}|{}|{}|{}|{}|{}",
        s_data.tqms_client.base_url_key().unwrap_or("default"),
        tqms_query_params.page.unwrap_or(0),
        tqms_query_params.page_size.unwrap_or(0),
        tqms_query_params.vehicle_number.as_deref().unwrap_or(""),
        tqms_query_params.owner_name.as_deref().unwrap_or(""),
        tqms_query_params.sangh_branch.as_deref().unwrap_or(""),
        tqms_query_params.status.as_ref().map_or("", Status::as_str),
    );
    let tqms_timeout = tqms_stage_timeout();
    let client_for_sf = s_data.tqms_client.clone();
    let query_for_sf = tqms_query_params.clone();
    let mut tqms_result: Result<Value> = tqms_search_singleflight()
        .do_work(search_sf_key, || async move {
            let _permit = tqms_fanout_semaphore().acquire().await;
            client_for_sf
                .search_vehicles_with_timeout(query_for_sf, tqms_timeout)
                .await
                .map_err(|e| format!("{e:#}"))
        })
        .await
        .map_err(anyhow::Error::msg);
    if had_branch_filter && !has_vehicle_number && has_owner_name {
        let is_empty_ok = tqms_result
            .as_ref()
            .is_ok_and(|val| extract_tqms_vehicle_items(val).is_empty());
        if is_empty_ok {
            let mut retry_params = params.clone();
            retry_params.sangh_branch = None;
            let retry_key = format!(
                "{}|{}|{}|{}|{}||{}",
                s_data.tqms_client.base_url_key().unwrap_or("default"),
                retry_params.page.unwrap_or(0),
                retry_params.page_size.unwrap_or(0),
                retry_params.vehicle_number.as_deref().unwrap_or(""),
                retry_params.owner_name.as_deref().unwrap_or(""),
                retry_params.status.as_ref().map_or("", Status::as_str),
            );
            let client_retry = s_data.tqms_client.clone();
            tqms_result = tqms_search_singleflight()
                .do_work(retry_key, || async move {
                    let _permit = tqms_fanout_semaphore().acquire().await;
                    client_retry
                        .search_vehicles_with_timeout(retry_params, tqms_timeout)
                        .await
                        .map_err(|e| format!("{e:#}"))
                })
                .await
                .map_err(anyhow::Error::msg);
        }
    }

    match tqms_result {
        Ok(ref val) => {
            let mut tqms_items = extract_tqms_vehicle_items(val);
            if !tenant_ctx.is_unrestricted_all_branches() && !tqms_items.is_empty() {
                let cache_r = s_data.cache.read().await;
                tqms_items.retain(|item| tqms_item_belongs_to_tenant(&cache_r, item, &tenant_ctx));
            }
            ensure_tqms_vehicles_in_cache_and_db(&s_data, &tqms_items).await;
        }
        Err(ref err) => {
            let msg = format!("{err:#}");
            if msg.contains("TQMS_BASE_URL") {
                static LOGGED_MISSING_TQMS_URL: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                if !LOGGED_MISSING_TQMS_URL.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    eprintln!("[TQMS] search_vehicles failed: {msg}");
                }
            } else {
                eprintln!("[TQMS] search_vehicles failed: {msg}");
            }
        }
    }

    crate::views::ensure_reports_fresh_if_needed(&s_data).await;
    let cache = s_data.cache.read().await;

    let merged = merge_and_annotate_vehicle_results_scoped(&cache, &params, tqms_result, Some(&tenant_ctx));
    drop(cache);

    match merged {
        Ok(result) => {
            let mut plates_to_sync: Vec<String> = Vec::new();
            for array_ptr in ["/Data/tqms_results", "/Data/cache_results"] {
                if let Some(items) = result.pointer(array_ptr).and_then(Value::as_array) {
                    for item in items {
                        if let Some(plate) = extract_raw_vehicle_num(item) {
                            plates_to_sync.push(plate.to_string());
                        }
                    }
                }
            }
            let _ = enqueue_vehicle_documents_sync_batch(
                s_data.get_ref(),
                &plates_to_sync,
                tenant_ctx.sangh_branch(),
            );
            HttpResponse::Ok().json(result)
        }
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Failed to search vehicles: {e:?}")),
    }
}

fn tqms_sync_timeout() -> Duration {
    let secs = std::env::var("TQMS_SYNC_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(30)
        .max(5);
    Duration::from_secs(secs)
}

fn tqms_sync_concurrency() -> usize {
    std::env::var("TQMS_SYNC_CONCURRENCY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(8)
        .clamp(1, 32)
}

pub async fn get_all_vehicles_tqms() -> Result<Vec<Value>> {
    let tqms_client = TQMSClient::new().await;
    get_all_vehicles_tqms_with_client(&tqms_client).await
}

pub async fn get_all_vehicles_tqms_with_client(tqms_client: &TQMSClient) -> Result<Vec<Value>> {
    const PAGE_SIZE: u32 = 50;
    const MAX_ATTEMPTS: u32 = 5;
    let concurrency_limit = tqms_sync_concurrency().min(tqms_fanout_concurrency());

    tqms_client
        .ensure_token()
        .await
        .context("TQMS token is missing after authentication")?;

    // Fetch page 1 first to obtain TotalItems and TotalPages.
    let mut first_page = fetch_tqms_vehicle_page(tqms_client, 1, PAGE_SIZE, MAX_ATTEMPTS)
        .await
        .context("Failed to fetch the first TQMS vehicle page")?;

    validate_tqms_response(&first_page, 1)?;

    let paging = first_page
        .pointer("/Data/Paging")
        .context("Missing Data.Paging in the TQMS response")?;

    let total_items = paging
        .get("TotalItems")
        .and_then(Value::as_u64)
        .context("Missing or invalid Data.Paging.TotalItems")?;

    let total_pages = paging
        .get("TotalPages")
        .and_then(Value::as_u64)
        .context("Missing or invalid Data.Paging.TotalPages")?;

    let returned_page_size = paging
        .get("PageSize")
        .and_then(Value::as_u64)
        .context("Missing or invalid Data.Paging.PageSize")?;

    if returned_page_size != u64::from(PAGE_SIZE) {
        eprintln!(
            "Warning: requested page size {PAGE_SIZE}, but TQMS returned page size {returned_page_size}"
        );
    }

    println!("TQMS total items: {total_items}, total pages: {total_pages}, page size: {returned_page_size}");

    if total_items == 0 || total_pages == 0 {
        return Ok(Vec::new());
    }

    let calculated_pages = total_items.div_ceil(u64::from(PAGE_SIZE));
    if calculated_pages != total_pages {
        eprintln!(
            "Warning: TQMS reports {total_pages} pages, but {total_items} items with page size {PAGE_SIZE} calculates to {calculated_pages} pages"
        );
    }

    let mut completed_pages: Vec<(u64, Vec<Value>)> = Vec::with_capacity(total_pages as usize);
    let mut failed_pages: Vec<(u64, String)> = Vec::new();

    match take_vehicles(&mut first_page) {
        Ok(vehicles) => completed_pages.push((1, vehicles)),
        Err(error) => failed_pages.push((1, error.to_string())),
    }

    if total_pages > 1 {
        let fanout_sem = tqms_fanout_semaphore();
        let mut page_stream = stream::iter(2..=total_pages)
            .map(|page| {
                let client = tqms_client.clone();
                let sem = Arc::clone(fanout_sem);
                async move {
                    let _permit = sem.acquire().await.ok();
                    let result =
                        fetch_tqms_vehicle_page(&client, page as u32, PAGE_SIZE, MAX_ATTEMPTS)
                            .await
                            .map_err(|e| e.to_string());
                    (page, result)
                }
            })
            .buffer_unordered(concurrency_limit);

        while let Some((requested_page, result)) = page_stream.next().await {
            match result {
                Ok(mut response) => {
                    if let Err(error) = validate_tqms_response(&response, requested_page) {
                        failed_pages.push((requested_page, error.to_string()));
                        continue;
                    }

                    let response_page = response
                        .pointer("/Data/Paging/Page")
                        .and_then(Value::as_u64);

                    if response_page != Some(requested_page) {
                        failed_pages.push((
                            requested_page,
                            format!(
                                "Requested page {requested_page}, but TQMS returned page {response_page:?}"
                            ),
                        ));
                        continue;
                    }

                    match take_vehicles(&mut response) {
                        Ok(vehicles) => {
                            let item_count = vehicles.len();

                            if requested_page < total_pages && item_count != PAGE_SIZE as usize {
                                eprintln!(
                                    "Warning: TQMS page {requested_page} returned {item_count} vehicles; expected {PAGE_SIZE}"
                                );
                            } else if requested_page == total_pages {
                                let remainder = total_items % u64::from(PAGE_SIZE);
                                let expected_last = if remainder == 0 {
                                    PAGE_SIZE as usize
                                } else {
                                    remainder as usize
                                };
                                if item_count != expected_last {
                                    eprintln!(
                                        "Warning: final page {requested_page} returned {item_count} vehicles; expected {expected_last} based on TotalItems"
                                    );
                                }
                            }

                            completed_pages.push((requested_page, vehicles));
                        }
                        Err(error) => failed_pages.push((requested_page, error.to_string())),
                    }
                }
                Err(error) => failed_pages.push((requested_page, error)),
            }
        }
    }

    completed_pages.sort_unstable_by_key(|(page, _)| *page);
    failed_pages.sort_unstable_by_key(|(page, _)| *page);

    println!(
        "Successfully fetched TQMS pages: {}/{}",
        completed_pages.len(),
        total_pages
    );

    if !failed_pages.is_empty() {
        for (page, error) in &failed_pages {
            eprintln!("TQMS page {page} permanently failed: {error}");
        }
        bail!(
            "{} of {} TQMS pages failed after {} attempts",
            failed_pages.len(),
            total_pages,
            MAX_ATTEMPTS
        );
    }

    let mut seen_vehicle_ids = HashSet::with_capacity(total_items as usize);
    let mut vehicles = Vec::with_capacity(total_items as usize);
    let mut duplicate_count = 0usize;
    let mut missing_id_count = 0usize;

    for (_, page_vehicles) in completed_pages {
        for vehicle in page_vehicles {
            match vehicle.get("VehicleId").and_then(Value::as_u64) {
                Some(vehicle_id) => {
                    if seen_vehicle_ids.insert(vehicle_id) {
                        vehicles.push(vehicle);
                    } else {
                        duplicate_count += 1;
                        eprintln!("Warning: duplicate VehicleId {vehicle_id} returned by TQMS");
                    }
                }
                None => {
                    missing_id_count += 1;
                    vehicles.push(vehicle);
                }
            }
        }
    }

    if duplicate_count > 0 {
        eprintln!("Warning: removed {duplicate_count} duplicate TQMS vehicle records");
    }
    if missing_id_count > 0 {
        eprintln!("Warning: {missing_id_count} TQMS vehicle records did not contain VehicleId");
    }

    println!("Total unique vehicles fetched from TQMS: {}", vehicles.len());

    if vehicles.is_empty() && total_items > 0 {
        bail!(
            "Incomplete TQMS result: Data.Paging.TotalItems is {total_items}, \
             but 0 unique vehicles were fetched across {total_pages} pages"
        );
    }

    if vehicles.len() as u64 != total_items {
        eprintln!(
            "Warning: TQMS reported TotalItems={total_items}, fetched {} unique vehicles ({duplicate_count} duplicate(s) removed) across {total_pages} pages",
            vehicles.len()
        );
    }

    Ok(vehicles)
}

async fn fetch_tqms_vehicle_page(
    client: &TQMSClient,
    page: u32,
    page_size: u32,
    max_attempts: u32,
) -> Result<Value> {
    fetch_tqms_vehicle_page_with_backoff(client, page, page_size, max_attempts, 500).await
}

async fn fetch_tqms_vehicle_page_with_backoff(
    client: &TQMSClient,
    page: u32,
    page_size: u32,
    max_attempts: u32,
    retry_base_delay_ms: u64,
) -> Result<Value> {
    let mut last_error = None;
    let attempts = max_attempts.max(1);
    let sync_timeout = tqms_sync_timeout();

    for attempt in 1..=attempts {
        let result = client
            .search_vehicles_with_timeout(
                VehicleSearchParameters {
                    page: Some(page),
                    page_size: Some(page_size),
                    vehicle_number: None,
                    owner_name: None,
                    sangh_branch: None,
                    status: None,
                },
                sync_timeout,
            )
            .await;

        match result {
            Ok(response) => {
                let response_code = response.get("Code").and_then(Value::as_u64);
                if response_code == Some(200) {
                    return Ok(response);
                }

                let message = response
                    .get("Message")
                    .and_then(Value::as_str)
                    .unwrap_or("Unknown TQMS error");

                last_error = Some(format!(
                    "TQMS page {page} returned Code {response_code:?}: {message}"
                ));
            }
            Err(error) => {
                last_error = Some(format!("TQMS page {page} request failed: {error}"));
            }
        }

        if attempt < attempts && retry_base_delay_ms > 0 {
            let delay_ms = retry_base_delay_ms * 2_u64.pow(attempt - 1);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }

    bail!(
        "Failed to fetch TQMS page {} after {} attempts: {}",
        page,
        attempts,
        last_error.unwrap_or_else(|| "unknown error".to_string())
    )
}

fn validate_tqms_response(response: &Value, requested_page: u64) -> Result<()> {
    let response_code = response
        .get("Code")
        .and_then(Value::as_u64)
        .context("Missing or invalid TQMS response Code")?;

    if response_code != 200 {
        let message = response
            .get("Message")
            .and_then(Value::as_str)
            .unwrap_or("Unknown TQMS error");

        bail!("TQMS page {requested_page} returned Code {response_code}: {message}");
    }

    if response.pointer("/Data/Data").is_none() {
        bail!("TQMS page {requested_page} is missing Data.Data");
    }

    if response.pointer("/Data/Paging").is_none() {
        bail!("TQMS page {requested_page} is missing Data.Paging");
    }

    Ok(())
}

/// Takes ownership of the `Data.Data` array in-place instead of deep-cloning it.
fn take_vehicles(response: &mut Value) -> Result<Vec<Value>> {
    match response.pointer_mut("/Data/Data").map(Value::take) {
        Some(Value::Array(arr)) => Ok(arr),
        _ => bail!("Missing or invalid Data.Data vehicle array"),
    }
}

struct PreparedVehicleSync {
    new_vehicles: Vec<DatabaseResource>,
    vehicles_to_update: Vec<(i32, DatabaseResource)>,
    unchanged_for_cache: Vec<(i32, DatabaseResource)>,
    doc_targets: Vec<VehicleDocSyncTarget>,
}

/// Shared helper to fetch from TQMS, expand per sanghBranch, diff against existing DB records,
/// and return `PreparedVehicleSync` containing new, updated, unchanged rows and doc sync targets.
async fn prepare_new_vehicles_for_sync(
    s_data: &ServerData,
) -> Result<PreparedVehicleSync, HttpResponse> {
    let db = &s_data.db;
    let vehicles = get_all_vehicles_tqms_with_client(&s_data.tqms_client)
        .await
        .map_err(|e| {
            HttpResponse::InternalServerError()
                .body(format!("Failed to get vehicles from TQMS: {e:?}"))
        })?;

    println!("Fetched {} vehicles from TQMS", vehicles.len());

    let (previous_vehicles, previous_bills) = tokio::join!(
        db.read_all_resource(VehicleResource),
        db.read_all_resource(ResourceName::BillResource),
    );
    let previous_vehicles = previous_vehicles.map_err(|e| {
        HttpResponse::InternalServerError()
            .body(format!("Failed to read vehicles from database: {e:?}"))
    })?;
    let previous_bills = previous_bills.unwrap_or_default();
    let (billed_uids, billed_vids, billed_plates) =
        collect_billed_vehicle_keys_from_resources(previous_bills.iter());

    println!("Fetched {} vehicles from database", previous_vehicles.len());

    let existing_index = ExistingVehicleIndex::from_resources(previous_vehicles);
    let mut claimed_db_ids: HashSet<i32> = HashSet::new();
    let mut new_vehicles = Vec::new();
    let mut vehicles_to_update = Vec::new();
    let mut unchanged_for_cache = Vec::new();
    let mut doc_targets: Vec<VehicleDocSyncTarget> = Vec::new();
    let mut doc_target_idx_by_norm: HashMap<String, usize> = HashMap::new();

    for vehicle in vehicles {
        let target_idx = extract_raw_vehicle_num(&vehicle).and_then(|plate| {
            let norm = normalize_vehicle_num(plate);
            if norm.is_empty() {
                return None;
            }
            let vid = extract_vehicle_id_str(&vehicle);
            if let Some(&idx) = doc_target_idx_by_norm.get(&norm) {
                if doc_targets[idx].vehicle_id.is_none() {
                    doc_targets[idx].vehicle_id = vid;
                }
                Some(idx)
            } else {
                let idx = doc_targets.len();
                doc_targets.push(VehicleDocSyncTarget {
                    plate: plate.to_string(),
                    vehicle_id: vid,
                    target_db_ids: Vec::new(),
                });
                doc_target_idx_by_norm.insert(norm, idx);
                Some(idx)
            }
        });
        let variants = expand_tqms_vehicle_by_sangh_branches(&vehicle);
        let all_target_slugs: HashSet<String> = variants
            .iter()
            .filter_map(|(_, b)| b.as_deref())
            .map(narayani_core::normalize_tenant_slug)
            .filter(|s| !s.is_empty())
            .collect();

        for (mut cleaned, target_branch) in variants {
            let vid = extract_vehicle_id_str(&cleaned);
            let norm_num = extract_vehicle_norm_num(&cleaned);
            let target_slug = target_branch
                .as_deref()
                .map(narayani_core::normalize_tenant_slug)
                .unwrap_or_default();

            let existing_match = existing_index
                .find_for_branch(
                    vid.as_deref(),
                    &norm_num,
                    &target_slug,
                    &all_target_slugs,
                    &claimed_db_ids,
                )
                .cloned();

            if let Some(existing_res) = existing_match {
                if let (Some(existing_id), Some(existing_inner)) =
                    (existing_res.id, existing_res.inner_content.as_ref())
                {
                    claimed_db_ids.insert(existing_id);
                    if let Some(idx) = target_idx {
                        if !doc_targets[idx].target_db_ids.contains(&existing_id) {
                            doc_targets[idx].target_db_ids.push(existing_id);
                        }
                    }
                    if is_vehicle_protected_for_sync(
                        existing_inner,
                        &billed_uids,
                        &billed_vids,
                        &billed_plates,
                    ) {
                        let raw_snapshot = cleaned.clone();
                        if tqms_snapshot_meaningfully_changed(existing_inner, &raw_snapshot) {
                            let updated_inner = crate::vehicle_reconciliation::apply_tqms_snapshot_only(
                                existing_inner,
                                &raw_snapshot,
                            );
                            vehicles_to_update.push((
                                existing_id,
                                DatabaseResource {
                                    id: Some(existing_id),
                                    inner_content: Some(updated_inner),
                                    external_content: existing_res.external_content.clone(),
                                    resource_name: Some(VehicleResource),
                                    sangh_branch: existing_res.sangh_branch.clone(),
                                },
                            ));
                        } else {
                            unchanged_for_cache.push((existing_id, existing_res));
                        }
                        continue;
                    }
                    let raw_snapshot = cleaned.clone();
                    merge_local_metadata(&mut cleaned, existing_inner);
                    if target_branch.is_none()
                        && narayani_core::extract_direct_sangh_branch_from_value(&cleaned).is_none()
                    {
                        if let Some(existing_branch) =
                            narayani_core::extract_direct_sangh_branch_from_value(existing_inner)
                        {
                            narayani_core::set_sangh_branch_on_value(&mut cleaned, &existing_branch);
                        }
                    }
                    preserve_v2_reconciliation_fields_if_present(&mut cleaned, existing_inner);
                    let resolved_branch = target_branch
                        .or_else(|| narayani_core::extract_sangh_branch_from_value(&cleaned))
                        .or_else(|| existing_res.sangh_branch.clone());
                    if existing_inner != &cleaned || existing_res.sangh_branch != resolved_branch {
                        if let Some(obj) = cleaned.as_object_mut() {
                            obj.insert("tqmsSnapshot".to_string(), raw_snapshot);
                        }
                        if has_vehicle_number_changed(existing_inner, &cleaned)
                            || is_canonical_equiv_display_change(existing_inner, &cleaned)
                        {
                            // Item 8: record VehicleHistoryResource node when sync updates VehicleNumber
                            let _ = crate::vehicle_history::record_vehicle_change_scoped(
                                s_data,
                                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                                Some(existing_id),
                                Some(existing_inner),
                                Some(&cleaned),
                                Some("tqms_sync".to_string()),
                                None,
                                None,
                                resolved_branch.as_deref(),
                            )
                            .await;
                        }
                        vehicles_to_update.push((
                            existing_id,
                            DatabaseResource {
                                id: Some(existing_id),
                                inner_content: Some(cleaned),
                                external_content: existing_res.external_content.clone(),
                                resource_name: Some(VehicleResource),
                                sangh_branch: resolved_branch,
                            },
                        ));
                    } else {
                        unchanged_for_cache.push((existing_id, existing_res));
                    }
                    continue;
                }
            }

            let resolved_branch = target_branch
                .or_else(|| narayani_core::extract_sangh_branch_from_value(&cleaned));
            new_vehicles.push(DatabaseResource {
                id: None,
                inner_content: Some(cleaned),
                external_content: None,
                resource_name: Some(VehicleResource),
                sangh_branch: resolved_branch,
            });
        }
    }

    println!(
        "Syncing {} new vehicles and {} updated vehicles to database",
        new_vehicles.len(),
        vehicles_to_update.len()
    );
    Ok(PreparedVehicleSync {
        new_vehicles,
        vehicles_to_update,
        unchanged_for_cache,
        doc_targets,
    })
}

async fn ensure_unchanged_vehicles_in_cache(
    s_data: &ServerData,
    unchanged: Vec<(i32, DatabaseResource)>,
) {
    if unchanged.is_empty() {
        return;
    }
    let mut cache = s_data.cache.write().await;
    for (id, res) in unchanged {
        if cache.read(VehicleResource, id).is_none() {
            cache.write(VehicleResource, id, res);
        }
    }
}

fn attach_created_ids_to_doc_targets<'a>(
    doc_targets: &mut [VehicleDocSyncTarget],
    created: impl IntoIterator<Item = (i32, &'a DatabaseResource)>,
) {
    if doc_targets.is_empty() {
        return;
    }
    let mut by_norm: HashMap<String, usize> = HashMap::with_capacity(doc_targets.len());
    let mut by_vid: HashMap<String, usize> = HashMap::with_capacity(doc_targets.len());
    for (idx, t) in doc_targets.iter().enumerate() {
        let norm = normalize_vehicle_num(&t.plate);
        if !norm.is_empty() {
            by_norm.entry(norm).or_insert(idx);
        }
        if let Some(ref vid) = t.vehicle_id {
            let v = vid.trim();
            if !v.is_empty() {
                by_vid.entry(v.to_ascii_lowercase()).or_insert(idx);
            }
        }
    }
    for (id, res) in created {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        let norm = extract_vehicle_norm_num(inner);
        let vid_lower = extract_vehicle_id_str(inner).map(|s| s.to_ascii_lowercase());
        let matched_idx = (!norm.is_empty())
            .then(|| by_norm.get(&norm).copied())
            .flatten()
            .or_else(|| vid_lower.as_deref().and_then(|v| by_vid.get(v).copied()));
        if let Some(idx) = matched_idx {
            if !doc_targets[idx].target_db_ids.contains(&id) {
                doc_targets[idx].target_db_ids.push(id);
            }
        }
    }
}

async fn apply_vehicle_updates_to_db_and_cache(
    s_data: &ServerData,
    vehicles_to_update: &[(i32, DatabaseResource)],
) -> Result<usize, String> {
    if vehicles_to_update.is_empty() {
        return Ok(0);
    }
    match s_data
        .db
        .update_resources_batch(VehicleResource, vehicles_to_update)
        .await
    {
        Ok((updated_count, errors)) => {
            if !errors.is_empty() {
                return Err(format!("Failed updating vehicles: {:?}", errors));
            }
            let mut cache = s_data.cache.write().await;
            for (id, res) in vehicles_to_update {
                cache.write(VehicleResource, *id, res.clone());
            }
            Ok(updated_count)
        }
        Err(e) => Err(format!("Failed to batch update vehicles: {e:?}")),
    }
}

/// Inserts only newly created vehicle resources directly into the in-memory cache
/// instead of reloading the entire database from scratch.
async fn update_vehicle_cache(
    s_data: &ServerData,
    ids: Vec<i32>,
    resources: Vec<DatabaseResource>,
) {
    let mut cache = s_data.cache.write().await;
    for (id, mut resource) in ids.into_iter().zip(resources) {
        resource.id = Some(id);
        cache.write(VehicleResource, id, resource);
    }
}

pub async fn get_vehicle_from_tqms(s_data: web::Data<Arc<ServerData>>) -> HttpResponse {
    match get_all_vehicles_tqms_with_client(&s_data.tqms_client).await {
        Ok(_) => HttpResponse::Ok()
            .json(json!({"success": "true", "message": "Vehicles fetched successfully"})),
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Failed to get vehicle details from TQMS: {e:?}")),
    }
}

pub async fn sync_vehicles_tqms(s_data: web::Data<Arc<ServerData>>) -> HttpResponse {
    let db = &s_data.db;
    let mut prepared = match prepare_new_vehicles_for_sync(&s_data).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    let updated_count =
        match apply_vehicle_updates_to_db_and_cache(&s_data, &prepared.vehicles_to_update).await {
            Ok(n) => n,
            Err(msg) => return HttpResponse::InternalServerError().body(msg),
        };
    ensure_unchanged_vehicles_in_cache(&s_data, prepared.unchanged_for_cache).await;

    if prepared.new_vehicles.is_empty() {
        let docs_queued =
            enqueue_vehicle_documents_sync_targets_for_sync(s_data.get_ref(), &prepared.doc_targets);
        let msg = if updated_count > 0 {
            format!("Updated {updated_count} existing vehicle(s); no new vehicles to create")
        } else {
            "No new vehicles to sync".to_string()
        };
        return HttpResponse::Ok().json(json!({
            "success": "true",
            "message": msg,
            "updated": updated_count,
            "documentsSyncQueued": docs_queued
        }));
    }

    // Clone only the new delta so we can populate the cache directly with the returned IDs
    let cache_vehicles = prepared.new_vehicles.clone();

    match db
        .batch_create_resources(VehicleResource, prepared.new_vehicles)
        .await
    {
        Ok(ids) => {
            attach_created_ids_to_doc_targets(
                &mut prepared.doc_targets,
                ids.iter().copied().zip(cache_vehicles.iter()),
            );
            update_vehicle_cache(&s_data, ids, cache_vehicles).await;
            let docs_queued = enqueue_vehicle_documents_sync_targets_for_sync(
                s_data.get_ref(),
                &prepared.doc_targets,
            );
            HttpResponse::Ok().json(json!({
                "success": "true",
                "message": "Vehicles synced successfully",
                "updated": updated_count,
                "documentsSyncQueued": docs_queued
            }))
        }
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Failed to sync vehicles: {e:?}")),
    }
}

#[derive(Serialize)]
struct VehicleTypeCount {
    vehicle_type: String,
    vehicle_count: u64,
}

pub async fn sync_vehicle_tqms_concurrency_limited(
    s_data: web::Data<Arc<ServerData>>,
    concurrency: web::Path<usize>,
) -> HttpResponse {
    let concurrency = concurrency.into_inner().max(1);

    let mut prepared = match prepare_new_vehicles_for_sync(&s_data).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    let updated_count =
        match apply_vehicle_updates_to_db_and_cache(&s_data, &prepared.vehicles_to_update).await {
            Ok(n) => n,
            Err(msg) => return HttpResponse::InternalServerError().body(msg),
        };
    ensure_unchanged_vehicles_in_cache(&s_data, prepared.unchanged_for_cache).await;

    if prepared.new_vehicles.is_empty() {
        let docs_queued =
            enqueue_vehicle_documents_sync_targets_for_sync(s_data.get_ref(), &prepared.doc_targets);
        let msg = if updated_count > 0 {
            format!("Updated {updated_count} existing vehicle(s); no new vehicles to create")
        } else {
            "No new vehicles to sync".to_string()
        };
        return HttpResponse::Ok().json(json!({
            "success": "true",
            "message": msg,
            "updated": updated_count,
            "documentsSyncQueued": docs_queued
        }));
    }

    let successful = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));

    // Process in chunks of `concurrency` using `batch_create_resources`, falling back
    // to individual creation only if a chunk fails, and updating the cache along the way.
    let synced_entries: Vec<(i32, DatabaseResource)> = stream::iter(prepared.new_vehicles)
        .map(|vehicle| {
            let db = s_data.db.clone();
            let successful = successful.clone();
            let failed = failed.clone();

            async move {
                match db.create_resource(VehicleResource, &vehicle).await {
                    Ok(id) => {
                        successful.fetch_add(1, Ordering::Relaxed);
                        Some((id, vehicle))
                    }
                    Err(err) => {
                        eprintln!("Failed to sync vehicle: {err:?}");
                        failed.fetch_add(1, Ordering::Relaxed);
                        None
                    }
                }
            }
        })
        .buffer_unordered(concurrency)
        .filter_map(|x| async move { x })
        .collect()
        .await;

    if !synced_entries.is_empty() {
        attach_created_ids_to_doc_targets(
            &mut prepared.doc_targets,
            synced_entries.iter().map(|(id, res)| (*id, res)),
        );
        let mut cache = s_data.cache.write().await;
        for (id, mut resource) in synced_entries {
            resource.id = Some(id);
            cache.write(VehicleResource, id, resource);
        }
    }

    let docs_queued =
        enqueue_vehicle_documents_sync_targets_for_sync(s_data.get_ref(), &prepared.doc_targets);

    HttpResponse::Ok().json(json!({
        "success": true,
        "synced": successful.load(Ordering::Relaxed),
        "failed": failed.load(Ordering::Relaxed),
        "concurrency": concurrency,
        "documentsSyncQueued": docs_queued
    }))
}

pub async fn read_all_vehicle_types(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    {
        let cache_r = s_data.cache.read().await;
        let is_empty = cache_r
            .read_all(VehicleResource)
            .map(|v| v.is_empty())
            .unwrap_or(true);
        if !cache_r.is_fully_loaded(VehicleResource) && is_empty {
            drop(cache_r);
            if let Ok(items) = s_data.db.read_all_resource(VehicleResource).await {
                let mut cache_w = s_data.cache.write().await;
                for item in items {
                    if let Some(id) = item.id {
                        cache_w.write(VehicleResource, id, item);
                    }
                }
                cache_w.mark_fully_loaded(VehicleResource);
            }
        }
    }

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    crate::views::ensure_reports_fresh_if_needed(&s_data).await;

    let (instance_id, key_hash, etag, canonical_key) = {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        let ver_hash = derived.resources_version_hash(&[VehicleResource]);
        let t_hash = crate::http_cache::tenant_ctx_hash(&tenant_ctx);
        let ver_bytes = ver_hash.to_le_bytes();
        let t_bytes = t_hash.to_le_bytes();
        let etag_hash = crate::http_cache::hash_etag_parts(&[
            b"read_all/VehicleTypes",
            &ver_bytes,
            &t_bytes,
        ]);
        let mut stack = [0u8; 20];
        let etag = crate::http_cache::format_etag_stack(etag_hash, &mut stack).to_owned();
        let mut canon = Vec::with_capacity(64);
        canon.extend_from_slice(b"read_all/VehicleTypes");
        canon.push(0x1f);
        canon.extend_from_slice(&ver_bytes);
        canon.push(0x1f);
        canon.extend_from_slice(&t_bytes);
        if let Some(sb) = tenant_ctx.sangh_branch() {
            canon.push(0x1f);
            canon.extend_from_slice(sb.as_bytes());
        }
        let key_hash = crate::http_cache::hash_etag_parts(&[&canon]);
        (cache.instance_id(), key_hash, etag, Bytes::from(canon))
    };

    if crate::http_cache::extract_if_none_match_bytes(&req).is_some()
        && crate::http_cache::if_none_match_matches(&req, &etag)
    {
        return crate::http_cache::bytes_response_with_cache_control_req(
            &req,
            &etag,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }

    let cache_key = (instance_id, "read_all/VehicleTypes", key_hash);
    if let Some((hit, gz)) = vehicle_types_bytes_cache().get_verified(&cache_key, &canonical_key) {
        if let Some(bytes) = hit.bytes {
            return crate::http_cache::bytes_response_with_cache_control_req(
                &req,
                &hit.etag,
                "private, no-cache",
                bytes,
                gz.as_ref(),
            );
        }
    }

    let s_data_ref = Arc::clone(s_data.get_ref());
    let etag_c = etag.clone();
    let canonical_c = canonical_key.clone();
    let (entry, gz) = vehicle_types_singleflight()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) =
                vehicle_types_bytes_cache().get_verified(&cache_key, &canonical_c)
            {
                if hit.bytes.is_some() {
                    return (hit, gz);
                }
            }
            let result: Vec<VehicleTypeCount> = {
                let cache = s_data_ref.cache.read().await;
                let mut counts: FxHashMap<String, u64> = FxHashMap::default();
                if let Ok(vehicle_resources) = cache.read_all_scoped(VehicleResource, &tenant_ctx) {
                    for resource in vehicle_resources {
                        if let Some(vehicle_type) = resource
                            .inner_content
                            .as_ref()
                            .and_then(|v| v.get("VehicleType"))
                            .and_then(Value::as_str)
                        {
                            if let Some(c) = counts.get_mut(vehicle_type) {
                                *c += 1;
                            } else {
                                counts.insert(vehicle_type.to_owned(), 1);
                            }
                        }
                    }
                }
                let mut res: Vec<VehicleTypeCount> = counts
                    .into_iter()
                    .map(|(vehicle_type, vehicle_count)| VehicleTypeCount {
                        vehicle_type,
                        vehicle_count,
                    })
                    .collect();
                res.sort_by(|a, b| a.vehicle_type.cmp(&b.vehicle_type));
                res
            };
            let count = result.len();
            let bytes = crate::http_cache::with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &result);
                Bytes::copy_from_slice(buf)
            });
            vehicle_types_bytes_cache().insert_bytes_verified(
                cache_key,
                canonical_c,
                etag_c,
                bytes,
                count,
            )
        })
        .await;

    crate::http_cache::bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn validate_vehicle(
    vehicle_number: web::Path<String>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let normalized = narayani_core::normalize_ascii_digits(&vehicle_number);
    match s_data.tqms_client.validate_vehicles(&normalized).await {
        Ok(res) => HttpResponse::Ok().json(res),
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Failed to validate vehicle: {e:?}")),
    }
}

fn non_empty_val_str(obj: &Value, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(s) = obj.get(*k).and_then(Value::as_str) {
            let t = s.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    None
}

fn normalize_doc_entry(raw: Option<&Value>, include_company: bool, include_route: bool) -> Value {
    let mut map = serde_json::Map::new();
    let Some(obj) = raw.and_then(|v| v.as_object()) else {
        return Value::Object(map);
    };
    let val = Value::Object(obj.clone());

    // BE-26: Extract nested Issued.{Bs,Ad} and Expires/Expiry.{Bs,Ad} alongside flat keys.
    let nested_doc_date = |parents: &[&str], keys: &[&str]| -> Option<String> {
        for p in parents {
            if let Some(sub) = obj.get(*p).filter(|v| v.is_object()) {
                if let Some(s) = non_empty_val_str(sub, keys) {
                    return Some(s);
                }
            }
        }
        None
    };

    if let Some(v) = non_empty_val_str(
        &val,
        &[
            "StartBs",
            "startBs",
            "StartDateBs",
            "startDateBs",
            "StartDateBS",
            "startDateBS",
            "DateFromBS",
            "dateFromBS",
            "DateFromBs",
            "dateFromBs",
            "IssuedDateBs",
            "issuedDateBs",
            "IssueDateBs",
            "issueDateBs",
            "ValidFromBs",
            "validFromBs",
        ],
    )
    .or_else(|| {
        nested_doc_date(
            &["Issued", "issued", "Issue", "issue", "Start", "start", "ValidFrom", "validFrom"],
            &["Bs", "bs", "BS"],
        )
    }) {
        map.insert("StartBs".to_string(), Value::String(v));
    }
    if let Some(v) = non_empty_val_str(
        &val,
        &[
            "StartAd",
            "startAd",
            "StartDate",
            "startDate",
            "StartDateAd",
            "startDateAd",
            "StartDateAD",
            "DateFrom",
            "dateFrom",
            "IssuedDate",
            "issuedDate",
            "IssueDate",
            "issueDate",
            "ValidFrom",
            "validFrom",
        ],
    )
    .or_else(|| {
        nested_doc_date(
            &["Issued", "issued", "Issue", "issue", "Start", "start", "ValidFrom", "validFrom"],
            &["Ad", "ad", "AD"],
        )
    }) {
        map.insert("StartAd".to_string(), Value::String(v));
    }
    if let Some(v) = non_empty_val_str(
        &val,
        &[
            "ExpiryBs",
            "expiryBs",
            "ExpiryDateBs",
            "expiryDateBs",
            "ExpiryDateBS",
            "expiryDateBS",
            "ValidUntilBS",
            "ValidUntilBs",
            "validUntilBS",
            "validUntilBs",
            "DateToBS",
            "dateToBS",
            "DateToBs",
            "dateToBs",
        ],
    )
    .or_else(|| {
        nested_doc_date(
            &["Expires", "expires", "Expiry", "expiry", "ValidUntil", "validUntil", "End", "end"],
            &["Bs", "bs", "BS"],
        )
    }) {
        map.insert("ExpiryBs".to_string(), Value::String(v));
    }
    if let Some(v) = non_empty_val_str(
        &val,
        &[
            "ExpiryAd",
            "expiryAd",
            "ExpiryDateAd",
            "expiryDateAd",
            "ExpiryDateAD",
            "ExpiryDate",
            "expiryDate",
            "validUntil",
            "ValidUntil",
            "DateTo",
            "dateTo",
            "ValidTo",
            "validTo",
            "RenewExpiryDate",
            "renewExpiryDate",
            "ExpireDate",
            "expireDate",
            "EndDate",
            "endDate",
            "Expiry",
            "expiry",
            "DocumentExpiryDate",
            "documentExpiryDate",
        ],
    )
    .or_else(|| {
        nested_doc_date(
            &["Expires", "expires", "Expiry", "expiry", "ValidUntil", "validUntil", "End", "end"],
            &["Ad", "ad", "AD"],
        )
    }) {
        map.insert("ExpiryAd".to_string(), Value::String(v));
    }
    // Cross-fill AD <-> BS pairs whenever either date is present.
    if let Some(raw_start) = map
        .get("StartAd")
        .or_else(|| map.get("StartBs"))
        .and_then(Value::as_str)
        .map(str::to_string)
    {
        if let Some((ad, bs)) = narayani_date::normalize_doc_date_pair(&raw_start) {
            map.entry("StartAd".to_string()).or_insert(Value::String(ad));
            map.entry("StartBs".to_string()).or_insert(Value::String(bs));
        }
    }
    if let Some(raw_exp) = map
        .get("ExpiryAd")
        .or_else(|| map.get("ExpiryBs"))
        .and_then(Value::as_str)
        .map(str::to_string)
    {
        if let Some((ad, bs)) = narayani_date::normalize_doc_date_pair(&raw_exp) {
            map.entry("ExpiryAd".to_string()).or_insert(Value::String(ad));
            map.entry("ExpiryBs".to_string()).or_insert(Value::String(bs));
        }
    }
    if include_company {
        if let Some(v) = non_empty_val_str(
            &val,
            &["Company", "company", "InsuranceCompany", "insuranceCompany", "Provider", "provider"],
        ) {
            map.insert("Company".to_string(), Value::String(v));
        }
        if let Some(v) = non_empty_val_str(&val, &["PolicyNumber", "policyNumber"]) {
            map.insert("PolicyNumber".to_string(), Value::String(v));
        }
        if let Some(v) = non_empty_val_str(&val, &["PolicyType", "policyType"]) {
            map.insert("PolicyType".to_string(), Value::String(v));
        }
    }
    if include_route {
        if let Some(v) = non_empty_val_str(&val, &["Route", "route", "RouteName", "routeName"]) {
            map.insert("Route".to_string(), Value::String(v));
        }
    }
    if let Some(dl) = [
        "DownloadUrl",
        "downloadUrl",
        "DocumentUrl",
        "documentUrl",
        "FileUrl",
        "fileUrl",
        "Url",
        "url",
    ]
    .iter()
    .find_map(|k| {
        val.get(*k)
            .filter(|v| !v.is_null() && !v.as_str().is_some_and(|s| s.trim().is_empty()))
    }) {
        map.insert("DownloadUrl".to_string(), dl.clone());
    }
    Value::Object(map)
}

fn merge_doc_section(target: &mut Value, incoming: &Value) {
    let (Some(t_map), Some(i_map)) = (target.as_object_mut(), incoming.as_object()) else {
        return;
    };
    for (k, v) in i_map {
        if !v.is_null() {
            let empty_str = v.as_str().is_some_and(|s| s.trim().is_empty());
            if !empty_str {
                t_map.insert(k.clone(), v.clone());
            }
        }
    }
}

pub fn extract_normalized_compliance_from_vehicle(inner: &Value) -> Value {
    let comp = inner.get("Compliance").or_else(|| inner.get("compliance"));
    let ins_raw = comp.and_then(|c| {
        c.get("Insurance")
            .or_else(|| c.get("insurance"))
            .or_else(|| c.get("बिमा"))
    });
    let bb_raw = comp.and_then(|c| {
        c.get("Bluebook")
            .or_else(|| c.get("BlueBook"))
            .or_else(|| c.get("bluebook"))
            .or_else(|| c.get("billbook"))
            .or_else(|| c.get("ब्लुबुक"))
    });
    let cp_raw = comp.and_then(|c| {
        c.get("CheckPass")
            .or_else(|| c.get("JanchPass"))
            .or_else(|| c.get("checkPass"))
            .or_else(|| c.get("check_pass"))
            .or_else(|| c.get("fitness"))
            .or_else(|| c.get("जाँचपास"))
    });
    let rp_raw = comp.and_then(|c| {
        c.get("RoutePermit")
            .or_else(|| c.get("routePermit"))
            .or_else(|| c.get("route_permit"))
            .or_else(|| c.get("रुट"))
    });

    json!({
        "insurance": normalize_doc_entry(ins_raw, true, false),
        "bluebook": normalize_doc_entry(bb_raw, false, false),
        "checkPass": normalize_doc_entry(cp_raw, false, false),
        "routePermit": normalize_doc_entry(rp_raw, false, true),
    })
}

fn find_tqms_doc_section<'a>(root: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    let data = root.get("Data").or_else(|| root.get("data")).unwrap_or(root);
    let comp = data.get("Compliance").or_else(|| data.get("compliance"));
    for k in keys {
        if let Some(v) = data.get(*k) {
            if v.is_object() {
                return Some(v);
            }
        }
        if let Some(v) = comp.and_then(|c| c.get(*k)) {
            if v.is_object() {
                return Some(v);
            }
        }
    }
    None
}

pub fn merge_tqms_details_and_documents_to_compliance(
    base: Option<&Value>,
    details: Option<&Value>,
    docs: Option<&Value>,
) -> Value {
    let mut result = base
        .map(extract_normalized_compliance_from_vehicle)
        .unwrap_or_else(|| {
            json!({
                "insurance": {},
                "bluebook": {},
                "checkPass": {},
                "routePermit": {},
            })
        });

    if let Some(base_obj) = base.and_then(Value::as_object) {
        for (section, include_company, include_route) in [
            ("insurance", true, false),
            ("bluebook", false, false),
            ("checkPass", false, false),
            ("routePermit", false, true),
        ] {
            if let Some(sec_val) = base_obj.get(section) {
                let norm = normalize_doc_entry(Some(sec_val), include_company, include_route);
                if let Some(target_sec) = result.get_mut(section) {
                    merge_doc_section(target_sec, &norm);
                }
            }
        }
    }

    if let Some(det) = details {
        let ins = find_tqms_doc_section(det, &["Insurance", "insurance", "VehicleInsurance"]);
        let bb = find_tqms_doc_section(det, &["Bluebook", "bluebook", "BlueBook"]);
        let cp = find_tqms_doc_section(det, &["CheckPass", "checkPass", "JanchPass"]);
        let rp = find_tqms_doc_section(det, &["RoutePermit", "routePermit"]);

        if let Some(sec) = ins {
            let norm = normalize_doc_entry(Some(sec), true, false);
            if let Some(t) = result.get_mut("insurance") {
                merge_doc_section(t, &norm);
            }
        }
        if let Some(sec) = bb {
            let norm = normalize_doc_entry(Some(sec), false, false);
            if let Some(t) = result.get_mut("bluebook") {
                merge_doc_section(t, &norm);
            }
        }
        if let Some(sec) = cp {
            let norm = normalize_doc_entry(Some(sec), false, false);
            if let Some(t) = result.get_mut("checkPass") {
                merge_doc_section(t, &norm);
            }
        }
        if let Some(sec) = rp {
            let norm = normalize_doc_entry(Some(sec), false, true);
            if let Some(t) = result.get_mut("routePermit") {
                merge_doc_section(t, &norm);
            }
        }
    }

    if let Some(docs_val) = docs {
        for (section_key, keys, inc_comp, inc_route) in [
            ("insurance", &["Insurance", "insurance", "VehicleInsurance"][..], true, false),
            ("bluebook", &["Bluebook", "bluebook", "BlueBook"][..], false, false),
            ("checkPass", &["CheckPass", "checkPass", "JanchPass"][..], false, false),
            ("routePermit", &["RoutePermit", "routePermit"][..], false, true),
        ] {
            if let Some(sec) = find_tqms_doc_section(docs_val, keys) {
                let norm = normalize_doc_entry(Some(sec), inc_comp, inc_route);
                if let Some(t) = result.get_mut(section_key) {
                    merge_doc_section(t, &norm);
                }
            }
        }

        let has_paging = docs_val.pointer("/Data/Paging").is_some()
            || docs_val.pointer("/Data/paging").is_some()
            || docs_val.pointer("/data/Paging").is_some()
            || docs_val.pointer("/data/paging").is_some();
        let items = docs_val
            .pointer("/Data")
            .and_then(Value::as_array)
            .or_else(|| docs_val.pointer("/data").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/Documents").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/documents").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/Items").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/items").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/VehicleDocuments").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/vehicleDocuments").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/Files").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/Data/files").and_then(Value::as_array))
            .or_else(|| (!has_paging).then(|| docs_val.pointer("/Data/Data").and_then(Value::as_array)).flatten())
            .or_else(|| docs_val.pointer("/data/Documents").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/documents").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/Items").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/items").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/VehicleDocuments").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/vehicleDocuments").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/Files").and_then(Value::as_array))
            .or_else(|| docs_val.pointer("/data/files").and_then(Value::as_array))
            .or_else(|| (!has_paging).then(|| docs_val.pointer("/data/data").and_then(Value::as_array)).flatten())
            .or_else(|| docs_val.as_array());
        if let Some(arr) = items {
            for doc in arr {
                let dtype_raw = non_empty_val_str(
                    doc,
                    &[
                        "DocumentType",
                        "documentType",
                        "Type",
                        "type",
                        "DocumentName",
                        "documentName",
                        "Title",
                        "title",
                        "Name",
                        "name",
                        "Category",
                        "category",
                    ],
                )
                .unwrap_or_default();
                let dtype = dtype_raw
                    .to_ascii_lowercase()
                    .replace([' ', '_', '-'], "");
                let (section_key, inc_comp, inc_route) =
                    if dtype.contains("insurance") || dtype.contains("bima") || dtype_raw.contains("बिमा") {
                        ("insurance", true, false)
                    } else if dtype.contains("bluebook") || dtype.contains("billbook") || dtype_raw.contains("ब्लुबुक") {
                        ("bluebook", false, false)
                    } else if dtype.contains("checkpass")
                        || dtype.contains("janchpass")
                        || dtype.contains("janchpas")
                        || dtype.contains("jachpass")
                        || dtype.contains("jachpas")
                        || dtype.contains("fitness")
                        || dtype_raw.contains("जाँचपास")
                    {
                        ("checkPass", false, false)
                    } else if dtype.contains("routepermit")
                        || dtype.contains("permit")
                        || dtype_raw.contains("रुट")
                    {
                        ("routePermit", false, true)
                    } else {
                        continue;
                    };
                let norm = normalize_doc_entry(Some(doc), inc_comp, inc_route);
                if let Some(t) = result.get_mut(section_key) {
                    merge_doc_section(t, &norm);
                }
            }
        }
    }

    result
}

pub fn has_sufficient_document_compliance(compliance: &Value, view_lower: &str) -> bool {
    let section_key = match view_lower {
        "insurance" => "insurance",
        "bluebook" => "bluebook",
        "checkpass" | "check_pass" => "checkPass",
        "routepermit" | "route_permit" => "routePermit",
        _ => return true,
    };
    let Some(sec) = compliance.get(section_key) else {
        return false;
    };
    let has_expiry = non_empty_val_str(sec, &["ExpiryBs", "ExpiryAd", "expiryBs", "expiryAd"]).is_some();
    if !has_expiry {
        return false;
    }
    match section_key {
        "insurance" => non_empty_val_str(sec, &["Company", "company"]).is_some(),
        "routePermit" => non_empty_val_str(sec, &["Route", "route"]).is_some(),
        "bluebook" | "checkPass" => {
            non_empty_val_str(sec, &["StartBs", "StartAd", "startBs", "startAd"]).is_some()
        }
        _ => true,
    }
}

pub fn extract_compliance_expiry_and_status(
    compliance: &Value,
    view_lower: &str,
    today: chrono::NaiveDate,
) -> (String, Option<chrono::NaiveDate>, &'static str) {
    let section_key = match view_lower {
        "insurance" => "insurance",
        "bluebook" => "bluebook",
        "checkpass" | "check_pass" => "checkPass",
        "routepermit" | "route_permit" => "routePermit",
        _ => return (String::new(), None, "unknown"),
    };
    let Some(sec) = compliance.get(section_key) else {
        return (String::new(), None, "unknown");
    };
    let display = non_empty_val_str(sec, &["ExpiryBs", "expiryBs", "ExpiryAd", "expiryAd"])
        .unwrap_or_default();
    let ad_src = non_empty_val_str(sec, &["ExpiryAd", "expiryAd"]);
    let bs_src = non_empty_val_str(sec, &["ExpiryBs", "expiryBs"]);
    let parsed = ad_src
        .as_deref()
        .and_then(narayani_date::parse_naive_date_converting_bs_to_ad)
        .or_else(|| {
            bs_src
                .as_deref()
                .and_then(narayani_date::parse_naive_date_converting_bs_to_ad)
        });
    let status = match parsed {
        Some(exp) if exp < today => "expired",
        Some(_) => "valid",
        None => "unknown",
    };
    (display, parsed, status)
}

async fn store_compliance_entry_scoped(
    s_data: &ServerData,
    plate: &str,
    tenant_branch: Option<&str>,
    compliance: Value,
    documents: Option<Value>,
) {
    let Some(key) = tqms_cache_key_scoped(s_data, plate, tenant_branch) else {
        return;
    };
    let mut guard = tqms_compliance_cache().write().await;
    let preserved_docs = documents.or_else(|| {
        guard
            .get(&key)
            .filter(|e| !e.is_negative && e.is_fresh())
            .and_then(|e| e.documents.clone())
    });
    insert_bounded_cache(
        &mut guard,
        key,
        CachedComplianceEntry {
            compliance,
            documents: preserved_docs,
            fetched_at: Instant::now(),
            is_negative: false,
        },
        |e| e.is_fresh(),
        |e| e.fetched_at,
    );
    COMPLIANCE_CACHE_VERSION.fetch_add(1, Ordering::Relaxed);
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, Default)]
pub struct VehicleDocSyncStats {
    pub enqueued: u64,
    pub completed: u64,
    pub failed: u64,
    pub skipped_fresh: u64,
    pub dropped: u64,
    pub in_flight: usize,
}

static DOC_SYNC_ENQUEUED: AtomicU64 = AtomicU64::new(0);
static DOC_SYNC_COMPLETED: AtomicU64 = AtomicU64::new(0);
static DOC_SYNC_FAILED: AtomicU64 = AtomicU64::new(0);
static DOC_SYNC_SKIPPED_FRESH: AtomicU64 = AtomicU64::new(0);
static DOC_SYNC_DROPPED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
struct VehicleDocSyncTarget {
    plate: String,
    vehicle_id: Option<String>,
    target_db_ids: Vec<i32>,
}

struct VehicleDocSyncJob {
    s_data: Arc<ServerData>,
    plate: String,
    cache_key: TqmsCacheKey,
    #[allow(dead_code)]
    tenant_branch: Option<String>,
    vehicle_id: Option<String>,
    target_db_ids: Vec<i32>,
    force_refresh: bool,
}

struct VehicleDocSyncWorkerHandle {
    tx: tokio::sync::mpsc::Sender<VehicleDocSyncJob>,
    in_flight: Arc<std::sync::Mutex<HashSet<TqmsCacheKey>>>,
}

static VEHICLE_DOC_SYNC_WORKER: OnceLock<std::sync::Mutex<Option<VehicleDocSyncWorkerHandle>>> =
    OnceLock::new();

fn vehicle_doc_sync_concurrency() -> usize {
    std::env::var("TQMS_DOC_SYNC_CONCURRENCY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|v| v.clamp(1, 32))
        .unwrap_or(TQMS_DOC_SYNC_DEFAULT_CONCURRENCY)
}

fn vehicle_doc_sync_queue_capacity() -> usize {
    std::env::var("TQMS_DOC_SYNC_QUEUE_CAPACITY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|v| v.clamp(64, 100_000))
        .unwrap_or(TQMS_DOC_SYNC_DEFAULT_QUEUE_CAP)
}

fn get_or_start_vehicle_doc_sync_worker() -> (
    tokio::sync::mpsc::Sender<VehicleDocSyncJob>,
    Arc<std::sync::Mutex<HashSet<TqmsCacheKey>>>,
) {
    let lock = VEHICLE_DOC_SYNC_WORKER.get_or_init(|| std::sync::Mutex::new(None));
    let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(ref handle) = *guard {
        if !handle.tx.is_closed() {
            return (handle.tx.clone(), Arc::clone(&handle.in_flight));
        }
    }

    let queue_cap = vehicle_doc_sync_queue_capacity();
    let concurrency = vehicle_doc_sync_concurrency();
    let (tx, rx) = tokio::sync::mpsc::channel::<VehicleDocSyncJob>(queue_cap);
    let in_flight = Arc::new(std::sync::Mutex::new(HashSet::new()));
    let worker_in_flight = Arc::clone(&in_flight);
    tokio::spawn(async move {
        run_vehicle_doc_sync_worker(rx, worker_in_flight, concurrency).await;
    });
    *guard = Some(VehicleDocSyncWorkerHandle {
        tx: tx.clone(),
        in_flight: Arc::clone(&in_flight),
    });
    (tx, in_flight)
}

pub fn init_vehicle_documents_sync_worker() {
    let _ = get_or_start_vehicle_doc_sync_worker();
}

#[allow(dead_code)]
pub fn vehicle_doc_sync_worker_stats() -> VehicleDocSyncStats {
    let in_flight = VEHICLE_DOC_SYNC_WORKER
        .get()
        .and_then(|m| m.lock().ok())
        .and_then(|g| g.as_ref().map(|h| Arc::clone(&h.in_flight)))
        .and_then(|s| s.lock().ok().map(|set| set.len()))
        .unwrap_or(0);
    VehicleDocSyncStats {
        enqueued: DOC_SYNC_ENQUEUED.load(Ordering::Relaxed),
        completed: DOC_SYNC_COMPLETED.load(Ordering::Relaxed),
        failed: DOC_SYNC_FAILED.load(Ordering::Relaxed),
        skipped_fresh: DOC_SYNC_SKIPPED_FRESH.load(Ordering::Relaxed),
        dropped: DOC_SYNC_DROPPED.load(Ordering::Relaxed),
        in_flight,
    }
}

fn enqueue_vehicle_documents_sync_targets_on_channel(
    tx: &tokio::sync::mpsc::Sender<VehicleDocSyncJob>,
    in_flight: &Arc<std::sync::Mutex<HashSet<TqmsCacheKey>>>,
    s_data: &Arc<ServerData>,
    targets: &[VehicleDocSyncTarget],
    tenant_branch: Option<&str>,
    force_refresh: bool,
    allow_overflow_feeder: bool,
) -> usize {
    if targets.is_empty() || s_data.tqms_client.base_url_key().is_none() {
        return 0;
    }

    // Deduplicate targets by cache key within this batch, merging DB IDs and first vehicle_id.
    let mut deduped: Vec<(TqmsCacheKey, VehicleDocSyncTarget)> = Vec::with_capacity(targets.len());
    let mut idx_by_key: HashMap<TqmsCacheKey, usize> = HashMap::with_capacity(targets.len());
    for t in targets {
        let trimmed = t.plate.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some(cache_key) = tqms_cache_key_scoped(s_data, trimmed, None) else {
            continue;
        };
        if let Some(&idx) = idx_by_key.get(&cache_key) {
            let entry = &mut deduped[idx].1;
            if entry.vehicle_id.is_none() {
                entry.vehicle_id = t
                    .vehicle_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
            }
            for &db_id in &t.target_db_ids {
                if !entry.target_db_ids.contains(&db_id) {
                    entry.target_db_ids.push(db_id);
                }
            }
        } else {
            let idx = deduped.len();
            let vid = t
                .vehicle_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let mut db_ids = Vec::with_capacity(t.target_db_ids.len());
            for &db_id in &t.target_db_ids {
                if !db_ids.contains(&db_id) {
                    db_ids.push(db_id);
                }
            }
            idx_by_key.insert(cache_key.clone(), idx);
            deduped.push((
                cache_key,
                VehicleDocSyncTarget {
                    plate: trimmed.to_string(),
                    vehicle_id: vid,
                    target_db_ids: db_ids,
                },
            ));
        }
    }

    let mut enqueued_count = 0usize;
    let mut overflow_jobs: Vec<VehicleDocSyncJob> = Vec::new();

    for (cache_key, target) in deduped {
        if !force_refresh {
            if let Ok(comp_guard) = tqms_compliance_cache().try_read() {
                if let Some(entry) = comp_guard.get(&cache_key) {
                    if entry.is_fresh() && (entry.is_negative || entry.documents.is_some()) {
                        DOC_SYNC_SKIPPED_FRESH.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                }
            }
        }

        {
            let mut set = in_flight.lock().unwrap_or_else(|e| e.into_inner());
            if !set.insert(cache_key.clone()) {
                continue;
            }
        }

        let job = VehicleDocSyncJob {
            s_data: Arc::clone(s_data),
            plate: target.plate,
            cache_key: cache_key.clone(),
            tenant_branch: tenant_branch.map(str::to_string),
            vehicle_id: target.vehicle_id,
            target_db_ids: target.target_db_ids,
            force_refresh,
        };

        match tx.try_send(job) {
            Ok(()) => {
                DOC_SYNC_ENQUEUED.fetch_add(1, Ordering::Relaxed);
                enqueued_count += 1;
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(full_job))
                if allow_overflow_feeder =>
            {
                DOC_SYNC_ENQUEUED.fetch_add(1, Ordering::Relaxed);
                enqueued_count += 1;
                overflow_jobs.push(full_job);
            }
            Err(_) => {
                let mut set = in_flight.lock().unwrap_or_else(|e| e.into_inner());
                set.remove(&cache_key);
                DOC_SYNC_DROPPED.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    if !overflow_jobs.is_empty() {
        let feeder_tx = tx.clone();
        let feeder_in_flight = Arc::clone(in_flight);
        tokio::spawn(async move {
            for job in overflow_jobs {
                let key = job.cache_key.clone();
                if feeder_tx.send(job).await.is_err() {
                    let mut set = feeder_in_flight.lock().unwrap_or_else(|e| e.into_inner());
                    set.remove(&key);
                    DOC_SYNC_DROPPED.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }

    enqueued_count
}

fn enqueue_vehicle_documents_sync_targets_for_sync(
    s_data: &Arc<ServerData>,
    targets: &[VehicleDocSyncTarget],
) -> usize {
    if targets.is_empty() || s_data.tqms_client.base_url_key().is_none() {
        return 0;
    }
    let (tx, in_flight) = get_or_start_vehicle_doc_sync_worker();
    enqueue_vehicle_documents_sync_targets_on_channel(
        &tx,
        &in_flight,
        s_data,
        targets,
        None,
        true,
        true,
    )
}

pub fn enqueue_vehicle_documents_sync_batch(
    s_data: &Arc<ServerData>,
    plates: &[String],
    tenant_branch: Option<&str>,
) -> usize {
    if plates.is_empty() || s_data.tqms_client.base_url_key().is_none() {
        return 0;
    }

    let targets: Vec<VehicleDocSyncTarget> = plates
        .iter()
        .map(|p| VehicleDocSyncTarget {
            plate: p.clone(),
            vehicle_id: None,
            target_db_ids: Vec::new(),
        })
        .collect();
    let (tx, in_flight) = get_or_start_vehicle_doc_sync_worker();
    enqueue_vehicle_documents_sync_targets_on_channel(
        &tx,
        &in_flight,
        s_data,
        &targets,
        tenant_branch,
        false,
        false,
    )
}

struct InFlightGuard {
    in_flight: Arc<std::sync::Mutex<HashSet<TqmsCacheKey>>>,
    key: TqmsCacheKey,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut set = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        set.remove(&self.key);
    }
}

async fn run_vehicle_doc_sync_worker(
    mut rx: tokio::sync::mpsc::Receiver<VehicleDocSyncJob>,
    in_flight: Arc<std::sync::Mutex<HashSet<TqmsCacheKey>>>,
    concurrency: usize,
) {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
    while let Some(job) = rx.recv().await {
        let Ok(permit) = semaphore.clone().acquire_owned().await else {
            break;
        };
        let in_flight_ref = Arc::clone(&in_flight);
        tokio::spawn(async move {
            let _permit = permit;
            sync_single_vehicle_documents(job, in_flight_ref).await;
        });
    }
}

async fn sync_single_vehicle_documents(
    job: VehicleDocSyncJob,
    in_flight: Arc<std::sync::Mutex<HashSet<TqmsCacheKey>>>,
) {
    let _guard = InFlightGuard {
        in_flight,
        key: job.cache_key.clone(),
    };

    if !job.force_refresh {
        let comp_guard = tqms_compliance_cache().read().await;
        if let Some(entry) = comp_guard.get(&job.cache_key) {
            if entry.is_fresh() && (entry.is_negative || entry.documents.is_some()) {
                DOC_SYNC_SKIPPED_FRESH.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
    }

    let first_attempt = job
        .s_data
        .tqms_client
        .get_vehicle_documents_with_timeout(&job.plate, TQMS_DOC_SYNC_TIMEOUT)
        .await;
    let docs_val = match first_attempt {
        Ok(v) => v,
        Err(err) => {
            let msg = format!("{err:#}");
            let is_non_retryable =
                msg.contains("HTTP status 400") || msg.contains("HTTP status 404");
            if is_non_retryable {
                DOC_SYNC_FAILED.fetch_add(1, Ordering::Relaxed);
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            match job
                .s_data
                .tqms_client
                .get_vehicle_documents_with_timeout(&job.plate, TQMS_DOC_SYNC_TIMEOUT)
                .await
            {
                Ok(v) => v,
                Err(_) => {
                    DOC_SYNC_FAILED.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            }
        }
    };

    let now = Instant::now();
    if is_negative_tqms_payload(&docs_val) {
        {
            let mut doc_cache = tqms_documents_cache().write().await;
            insert_bounded_cache(
                &mut doc_cache,
                job.cache_key.clone(),
                CachedTtlPayload {
                    payload: docs_val,
                    fetched_at: now,
                    is_negative: true,
                },
                |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                |e| e.fetched_at,
            );
        }
        {
            let mut comp_cache = tqms_compliance_cache().write().await;
            let has_fresh_pos = comp_cache
                .get(&job.cache_key)
                .is_some_and(|e| !e.is_negative && e.is_fresh());
            if !has_fresh_pos {
                insert_bounded_cache(
                    &mut comp_cache,
                    job.cache_key.clone(),
                    CachedComplianceEntry {
                        compliance: json!({
                            "insurance": {},
                            "bluebook": {},
                            "checkPass": {},
                            "routePermit": {},
                        }),
                        documents: None,
                        fetched_at: now,
                        is_negative: true,
                    },
                    |e| e.is_fresh(),
                    |e| e.fetched_at,
                );
                COMPLIANCE_CACHE_VERSION.fetch_add(1, Ordering::Relaxed);
            }
        }
        DOC_SYNC_COMPLETED.fetch_add(1, Ordering::Relaxed);
        return;
    }

    if !has_syncable_documents_payload(&docs_val) {
        DOC_SYNC_COMPLETED.fetch_add(1, Ordering::Relaxed);
        return;
    }

    {
        let mut doc_cache = tqms_documents_cache().write().await;
        insert_bounded_cache(
            &mut doc_cache,
            job.cache_key.clone(),
            CachedTtlPayload {
                payload: docs_val.clone(),
                fetched_at: now,
                is_negative: false,
            },
            |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
            |e| e.fetched_at,
        );
    }

    let docs_data = extract_vehicle_documents_data(&docs_val);
    {
        let mut comp_cache = tqms_compliance_cache().write().await;
        let existing_comp = comp_cache
            .get(&job.cache_key)
            .filter(|e| !e.is_negative && e.is_fresh())
            .map(|e| e.compliance.clone());
        let merged_comp = merge_tqms_details_and_documents_to_compliance(
            existing_comp.as_ref(),
            None,
            Some(&docs_val),
        );
        insert_bounded_cache(
            &mut comp_cache,
            job.cache_key.clone(),
            CachedComplianceEntry {
                compliance: merged_comp,
                documents: Some(docs_data.clone()),
                fetched_at: now,
                is_negative: false,
            },
            |e| e.is_fresh(),
            |e| e.fetched_at,
        );
        COMPLIANCE_CACHE_VERSION.fetch_add(1, Ordering::Relaxed);
    }

    let target_norm = normalize_vehicle_num(&job.plate);
    let target_canon = crate::vehicle_number::canonical_normalized_key(&job.plate);
    let target_vid_clean = job
        .vehicle_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let matching_vehicles: Vec<(i32, Value)> = {
        let cache = job.s_data.cache.read().await;
        let mut by_id: Vec<(i32, Value)> = Vec::new();
        if !job.target_db_ids.is_empty() {
            let mut seen_ids = HashSet::with_capacity(job.target_db_ids.len());
            for &db_id in &job.target_db_ids {
                if !seen_ids.insert(db_id) {
                    continue;
                }
                if let Some(inner) = cache
                    .read(VehicleResource, db_id)
                    .and_then(|r| r.inner_content)
                {
                    by_id.push((db_id, extract_normalized_compliance_from_vehicle(&inner)));
                }
            }
        }
        if !by_id.is_empty() {
            by_id
        } else {
            cache
                .read_all(VehicleResource)
                .unwrap_or_default()
                .into_iter()
                .filter_map(|res| {
                    let db_id = res.id?;
                    let inner = res.inner_content.as_ref()?;
                    let norm_match = !target_norm.is_empty()
                        && extract_vehicle_norm_num(inner) == target_norm;
                    let canon_match = target_canon
                        .as_deref()
                        .is_some_and(|ck| extract_canonical_norm_num(inner).as_deref() == Some(ck));
                    let snapshot_match = inner.get("tqmsSnapshot").is_some_and(|snap| {
                        (!target_norm.is_empty() && extract_vehicle_norm_num(snap) == target_norm)
                            || target_canon.as_deref().is_some_and(|ck| {
                                extract_canonical_norm_num(snap).as_deref() == Some(ck)
                            })
                    });
                    let vid_match = target_vid_clean.is_some_and(|tv| {
                        extract_vehicle_id_str(inner)
                            .is_some_and(|iv| iv.trim().eq_ignore_ascii_case(tv))
                            || inner
                                .get("tqmsVehicleId")
                                .and_then(Value::as_str)
                                .is_some_and(|iv| iv.trim().eq_ignore_ascii_case(tv))
                    });
                    (norm_match || canon_match || snapshot_match || vid_match)
                        .then(|| (db_id, extract_normalized_compliance_from_vehicle(inner)))
                })
                .collect()
        }
    };

    if !matching_vehicles.is_empty() {
        let synced_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for (db_id, existing_local_comp) in matching_vehicles {
            let vehicle_merged_comp = merge_tqms_details_and_documents_to_compliance(
                Some(&existing_local_comp),
                None,
                Some(&docs_val),
            );
            let comp_opt = compliance_has_any_data(&vehicle_merged_comp)
                .then_some(&vehicle_merged_comp);
            let updated_opt = job
                .s_data
                .cache
                .write()
                .await
                .update_vehicle_documents_in_place(db_id, comp_opt, &docs_data, &synced_at);
            if let Some(updated_res) = updated_opt {
                let _ = job
                    .s_data
                    .db
                    .update_resource(VehicleResource, db_id, &updated_res)
                    .await;
            }
        }
    }

    DOC_SYNC_COMPLETED.fetch_add(1, Ordering::Relaxed);
}

pub async fn hydrate_vehicle_compliance_and_documents_batch_scoped(
    s_data: &ServerData,
    plates: &[String],
    tenant_branch: Option<&str>,
) -> HashMap<String, HydratedVehicleCompliance> {
    let mut out: HashMap<String, HydratedVehicleCompliance> = HashMap::new();
    let mut to_fetch: Vec<(String, TqmsCacheKey)> = Vec::new();
    let mut seen_keys: HashSet<String> = HashSet::new();
    let mut plates_by_norm: HashMap<String, Vec<String>> = HashMap::new();

    {
        let guard = tqms_compliance_cache().read().await;
        for plate in plates {
            let trimmed = plate.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(key) = tqms_cache_key_scoped(s_data, trimmed, tenant_branch) {
                let all_key = (tenant_branch.is_some() && key.1 != "all")
                    .then(|| (key.0.clone(), "all".to_string(), key.2.clone()));
                let fresh_entry = guard
                    .get(&key)
                    .filter(|e| e.is_fresh() && (e.is_negative || e.documents.is_some()))
                    .or_else(|| {
                        all_key.as_ref().and_then(|ak| {
                            guard
                                .get(ak)
                                .filter(|e| e.is_fresh() && (e.is_negative || e.documents.is_some()))
                        })
                    });
                if let Some(entry) = fresh_entry {
                    if entry.is_negative {
                        continue;
                    }
                    out.insert(
                        trimmed.to_string(),
                        HydratedVehicleCompliance {
                            compliance: entry.compliance.clone(),
                            documents: entry.documents.clone(),
                        },
                    );
                    continue;
                }
                plates_by_norm
                    .entry(key.2.clone())
                    .or_default()
                    .push(trimmed.to_string());
                if seen_keys.insert(key.2.clone()) {
                    to_fetch.push((trimmed.to_string(), key));
                }
            }
        }
    }

    if to_fetch.is_empty() || s_data.tqms_client.base_url_key().is_none() {
        return out;
    }

    let client = s_data.tqms_client.clone();
    let fanout_concurrency = tqms_fanout_concurrency();
    let fanout_sem = tqms_fanout_semaphore();
    let fetched: Vec<(String, TqmsCacheKey, Option<Value>, Option<Value>)> =
        stream::iter(to_fetch.into_iter().map(|(plate, key)| {
            let c = client.clone();
            let sem = Arc::clone(fanout_sem);
            async move {
                let sf_key = key.clone();
                let plate_c = plate.clone();
                let (det_opt, doc_opt) = tqms_hydrate_singleflight()
                    .do_work(sf_key, || async move {
                        let _permit = sem.acquire().await.ok();
                        let (det_res, doc_res) = tokio::join!(
                            c.get_vehicle_details_with_timeout(
                                &plate_c,
                                TQMS_COMPLIANCE_HYDRATE_TIMEOUT
                            ),
                            c.get_vehicle_documents_with_timeout(
                                &plate_c,
                                TQMS_COMPLIANCE_HYDRATE_TIMEOUT
                            )
                        );
                        (det_res.ok(), doc_res.ok())
                    })
                    .await;
                (plate, key, det_opt, doc_opt)
            }
        }))
        .buffer_unordered(fanout_concurrency)
        .collect()
        .await;

    let now = Instant::now();
    let mut det_cache = tqms_details_cache().write().await;
    let mut doc_cache = tqms_documents_cache().write().await;
    let mut comp_cache = tqms_compliance_cache().write().await;

    for (plate, key, det_opt, doc_opt) in fetched {
        if let Some(ref d) = det_opt {
            insert_bounded_cache(
                &mut det_cache,
                key.clone(),
                CachedTtlPayload {
                    payload: d.clone(),
                    fetched_at: now,
                    is_negative: is_negative_tqms_payload(d),
                },
                |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                |e| e.fetched_at,
            );
        }
        if let Some(ref docs) = doc_opt {
            let doc_entry = CachedTtlPayload {
                payload: docs.clone(),
                fetched_at: now,
                is_negative: is_negative_tqms_payload(docs),
            };
            insert_bounded_cache(
                &mut doc_cache,
                key.clone(),
                doc_entry.clone(),
                |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                |e| e.fetched_at,
            );
            if key.1 != "all" {
                insert_bounded_cache(
                    &mut doc_cache,
                    (key.0.clone(), "all".to_string(), key.2.clone()),
                    doc_entry,
                    |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                    |e| e.fetched_at,
                );
            }
        }
        let is_negative = det_opt.is_none() && doc_opt.is_none();
        let existing_entry = comp_cache
            .get(&key)
            .filter(|e| !e.is_negative && e.is_fresh())
            .cloned();
        let existing_comp = existing_entry.as_ref().map(|e| &e.compliance);
        let docs_data = doc_opt
            .as_ref()
            .map(extract_vehicle_documents_data)
            .or_else(|| existing_entry.as_ref().and_then(|e| e.documents.clone()));

        let merged = merge_tqms_details_and_documents_to_compliance(
            existing_comp,
            det_opt.as_ref(),
            doc_opt.as_ref(),
        );
        let comp_entry = CachedComplianceEntry {
            compliance: merged.clone(),
            documents: docs_data.clone(),
            fetched_at: now,
            is_negative,
        };
        insert_bounded_cache(
            &mut comp_cache,
            key.clone(),
            comp_entry.clone(),
            |e| e.is_fresh(),
            |e| e.fetched_at,
        );
        if key.1 != "all" {
            insert_bounded_cache(
                &mut comp_cache,
                (key.0.clone(), "all".to_string(), key.2.clone()),
                comp_entry,
                |e| e.is_fresh(),
                |e| e.fetched_at,
            );
        }
        COMPLIANCE_CACHE_VERSION.fetch_add(1, Ordering::Relaxed);

        if is_negative {
            continue;
        }
        let hydrated_item = HydratedVehicleCompliance {
            compliance: merged,
            documents: docs_data,
        };
        if let Some(aliases) = plates_by_norm.get(&key.2) {
            for alias in aliases {
                out.insert(alias.clone(), hydrated_item.clone());
            }
        } else {
            out.insert(plate, hydrated_item);
        }
    }

    out
}

pub async fn hydrate_vehicle_compliance_and_documents_batch(
    s_data: &ServerData,
    plates: &[String],
) -> HashMap<String, HydratedVehicleCompliance> {
    hydrate_vehicle_compliance_and_documents_batch_scoped(s_data, plates, None).await
}

pub async fn hydrate_vehicle_compliance_batch_scoped(
    s_data: &ServerData,
    plates: &[String],
    tenant_branch: Option<&str>,
) -> HashMap<String, Value> {
    hydrate_vehicle_compliance_and_documents_batch_scoped(s_data, plates, tenant_branch)
        .await
        .into_iter()
        .map(|(k, v)| (k, v.compliance))
        .collect()
}

pub async fn hydrate_vehicle_compliance_batch(
    s_data: &ServerData,
    plates: &[String],
) -> HashMap<String, Value> {
    hydrate_vehicle_compliance_batch_scoped(s_data, plates, None).await
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchComplianceRequest {
    #[serde(alias = "vehicle_numbers")]
    pub vehicle_numbers: Vec<String>,
    #[serde(default, alias = "document_type", alias = "view")]
    pub document_type: Option<String>,
}

/// POST /api/v1/tqms/vehicles/batch-compliance — Hydrates compliance metadata for up to 50 vehicles.
pub async fn batch_vehicle_compliance(
    body: web::Json<BatchComplianceRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let payload = body.into_inner();
    let mut unique_plates: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for raw in payload.vehicle_numbers {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let norm = narayani_core::normalize_vehicle_number(trimmed)
            .unwrap_or_else(|| trimmed.to_ascii_uppercase());
        if seen.insert(norm) {
            unique_plates.push(trimmed.to_string());
        }
    }

    if unique_plates.is_empty() {
        return HttpResponse::BadRequest().json(json!({
            "error": "At least one vehicleNumber is required"
        }));
    }
    if unique_plates.len() > TQMS_MAX_BATCH_COMPLIANCE_PLATES {
        unique_plates.truncate(TQMS_MAX_BATCH_COMPLIANCE_PLATES);
    }

    let doc_view = payload
        .document_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("insurance")
        .to_ascii_lowercase();

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    crate::views::ensure_reports_fresh_if_needed(&s_data).await;
    let mut local_by_plate: FxHashMap<String, Value> =
        FxHashMap::with_capacity_and_hasher(unique_plates.len(), Default::default());
    let mut local_docs_by_plate: FxHashMap<String, Value> =
        FxHashMap::with_capacity_and_hasher(unique_plates.len(), Default::default());
    {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        if derived.vehicle_read_index.built {
            let vri = &derived.vehicle_read_index;
            for plate in &unique_plates {
                let Some(norm) = narayani_core::normalize_vehicle_number(plate) else {
                    continue;
                };
                if local_by_plate.contains_key(&norm) {
                    continue;
                }
                let mut cand_slots: Vec<usize> = Vec::new();
                if let Some(s) = vri.by_plate_norm.get(&norm) {
                    cand_slots.extend_from_slice(s);
                }
                if let Some(s) = vri.by_plate_alnum.get(&norm) {
                    cand_slots.extend_from_slice(s);
                }
                let mut stack_buf = [0u8; 32];
                if let Some(canon) = narayani_plate::canonical_normalized_key_stack(plate, &mut stack_buf)
                {
                    if let Some(s) = vri.by_plate_norm.get(canon) {
                        cand_slots.extend_from_slice(s);
                    }
                    if let Some(s) = vri.by_plate_alnum.get(canon) {
                        cand_slots.extend_from_slice(s);
                    }
                }
                for slot in cand_slots {
                    let Some(pv) = vri.vehicles.get(slot) else {
                        continue;
                    };
                    if pv.db_id <= 0 || !vri.allows_vehicle(pv, &tenant_ctx) {
                        continue;
                    }
                    let Some(v) = cache.read_ref(VehicleResource, pv.db_id) else {
                        continue;
                    };
                    let Some(inner) = v.inner_content.as_ref() else {
                        continue;
                    };
                    if let Some(num) = extract_raw_vehicle_num(inner) {
                        if narayani_core::normalize_vehicle_number(num).as_deref() == Some(norm.as_str())
                        {
                            local_by_plate
                                .entry(norm.clone())
                                .or_insert_with(|| extract_normalized_compliance_from_vehicle(inner));
                            if let Some(docs) = extract_persisted_documents_from_vehicle(v) {
                                local_docs_by_plate.entry(norm.clone()).or_insert(docs);
                            }
                            break;
                        }
                    }
                }
            }
        } else if let Ok(vehicles) = cache.read_all_scoped(VehicleResource, &tenant_ctx) {
            for v in vehicles {
                let Some(inner) = v.inner_content.as_ref() else {
                    continue;
                };
                if let Some(num) = extract_raw_vehicle_num(inner) {
                    if let Some(norm) = narayani_core::normalize_vehicle_number(num) {
                        local_by_plate
                            .entry(norm.clone())
                            .or_insert_with(|| extract_normalized_compliance_from_vehicle(inner));
                        if let Some(docs) = extract_persisted_documents_from_vehicle(v) {
                            local_docs_by_plate.entry(norm).or_insert(docs);
                        }
                    }
                }
            }
        }
    }

    let mut missing_plates: Vec<String> = Vec::new();
    for plate in &unique_plates {
        let norm = narayani_core::normalize_vehicle_number(plate).unwrap_or_default();
        let cached =
            get_cached_compliance_for_plate_scoped(&s_data, plate, tenant_ctx.sangh_branch());
        let mut combined = merge_tqms_details_and_documents_to_compliance(
            local_by_plate.get(&norm),
            None,
            None,
        );
        if let Some(ref c) = cached {
            let c_norm = merge_tqms_details_and_documents_to_compliance(Some(c), None, None);
            for key in ["insurance", "bluebook", "checkPass", "routePermit"] {
                if let (Some(dst), Some(src)) = (combined.get_mut(key), c_norm.get(key)) {
                    merge_doc_section(dst, src);
                }
            }
        }
        if !has_sufficient_document_compliance(&combined, &doc_view) {
            missing_plates.push(plate.clone());
        }
    }

    let hydrated =
        hydrate_vehicle_compliance_batch_scoped(&s_data, &missing_plates, tenant_ctx.sangh_branch())
            .await;
    let today = chrono::Local::now().date_naive();
    let mut items = serde_json::Map::new();

    for plate in &unique_plates {
        let norm = narayani_core::normalize_vehicle_number(plate).unwrap_or_default();
        let mut comp = local_by_plate
            .get(&norm)
            .cloned()
            .unwrap_or_else(|| json!({ "insurance": {}, "bluebook": {}, "checkPass": {}, "routePermit": {} }));
        if let Some(c) =
            get_cached_compliance_for_plate_scoped(&s_data, plate, tenant_ctx.sangh_branch())
                .or_else(|| hydrated.get(plate).cloned())
        {
            comp = merge_tqms_details_and_documents_to_compliance(Some(&comp), None, None);
            for key in ["insurance", "bluebook", "checkPass", "routePermit"] {
                if let (Some(dst), Some(src)) = (comp.get_mut(key), c.get(key)) {
                    merge_doc_section(dst, src);
                }
            }
        }
        let (expiry_date, _, status) =
            extract_compliance_expiry_and_status(&comp, &doc_view, today);
        items.insert(
            plate.clone(),
            json!({
                "vehicleNumber": plate,
                "compliance": comp,
                "vehicleDocuments": get_cached_documents_for_plate_scoped(&s_data, plate, tenant_ctx.sangh_branch())
                    .or_else(|| local_docs_by_plate.get(&norm).cloned())
                    .unwrap_or_else(|| json!([])),
                "complianceHydrated": true,
                "complianceStatus": status,
                "expiryDate": expiry_date,
            }),
        );
    }

    HttpResponse::Ok().json(json!({
        "documentType": doc_view,
        "count": items.len(),
        "items": items,
    }))
}

pub async fn get_vehicle_details(
    req: HttpRequest,
    vehicle_number: web::Path<String>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let normalized = narayani_core::normalize_ascii_digits(&vehicle_number);
    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let key = tqms_cache_key_scoped(&s_data, &normalized, tenant_ctx.sangh_branch());

    let swr_fallback: Option<Value> = if let Some(ref k) = key {
        let guard = tqms_details_cache().read().await;
        if let Some(mut res) = guard
            .get(k)
            .filter(|e| e.is_fresh(TQMS_DETAILS_DOC_TTL))
            .map(|e| e.payload.clone())
        {
            drop(guard);
            if !tenant_ctx.is_unrestricted_all_branches() {
                if res.get("Data").is_some() {
                    if let Some(data_obj) = res.get_mut("Data") {
                        scope_vehicle_sangh_branches_for_tenant(data_obj, &tenant_ctx);
                    }
                } else if res.get("data").is_some() {
                    if let Some(data_obj) = res.get_mut("data") {
                        scope_vehicle_sangh_branches_for_tenant(data_obj, &tenant_ctx);
                    }
                } else {
                    scope_vehicle_sangh_branches_for_tenant(&mut res, &tenant_ctx);
                }
            }
            return crate::http_cache::json_value_response_with_cache_control(
                &req,
                &format!("tqms/details/{}/{}", k.1, k.2),
                "private, max-age=60",
                &res,
            );
        }
        if tqms_swr_enabled() {
            guard
                .get(k)
                .filter(|e| !e.is_negative && e.fetched_at.elapsed() <= TQMS_DETAILS_DOC_SWR_TTL)
                .map(|e| e.payload.clone())
        } else {
            None
        }
    } else {
        None
    };

    let sf_key = key.clone().unwrap_or_else(|| {
        (
            s_data
                .tqms_client
                .base_url_key()
                .unwrap_or("default")
                .to_string(),
            "all".to_string(),
            normalized.clone(),
        )
    });
    let client_sf = s_data.tqms_client.clone();
    let plate_sf = normalized.clone();
    let stage_timeout = tqms_stage_timeout();
    let upstream_res = tqms_details_singleflight()
        .do_work(sf_key, || async move {
            let _permit = tqms_fanout_semaphore().acquire().await;
            client_sf
                .get_vehicle_details_with_timeout(&plate_sf, stage_timeout)
                .await
                .map_err(|e| format!("{e:?}"))
        })
        .await;

    let res = match upstream_res {
        Ok(res) => res,
        Err(err_msg) => {
            if let Some(mut stale) = swr_fallback {
                if !tenant_ctx.is_unrestricted_all_branches() {
                    if stale.get("Data").is_some() {
                        if let Some(data_obj) = stale.get_mut("Data") {
                            scope_vehicle_sangh_branches_for_tenant(data_obj, &tenant_ctx);
                        }
                    } else if stale.get("data").is_some() {
                        if let Some(data_obj) = stale.get_mut("data") {
                            scope_vehicle_sangh_branches_for_tenant(data_obj, &tenant_ctx);
                        }
                    } else {
                        scope_vehicle_sangh_branches_for_tenant(&mut stale, &tenant_ctx);
                    }
                }
                return crate::http_cache::json_value_response_with_cache_control(
                    &req,
                    &format!("tqms/details/swr/{normalized}"),
                    "private, max-age=15",
                    &stale,
                );
            }
            return HttpResponse::InternalServerError()
                .body(format!("Failed to get vehicle details: {err_msg}"));
        }
    };

    {
        let is_negative = is_negative_tqms_payload(&res);
        let tqms_items = extract_tqms_vehicle_items(&res);
        if !tqms_items.is_empty() {
            ensure_tqms_vehicles_in_cache_and_db(&s_data, &tqms_items).await;
        }
        if let Some(ref k) = key {
            let mut guard = tqms_details_cache().write().await;
            insert_bounded_cache(
                &mut guard,
                k.clone(),
                CachedTtlPayload {
                    payload: res.clone(),
                    fetched_at: Instant::now(),
                    is_negative,
                },
                |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                |e| e.fetched_at,
            );
        }
        if !is_negative {
            let existing = get_cached_compliance_for_plate_scoped(
                &s_data,
                &normalized,
                tenant_ctx.sangh_branch(),
            );
            let merged_comp = merge_tqms_details_and_documents_to_compliance(
                existing.as_ref(),
                Some(&res),
                None,
            );
            store_compliance_entry_scoped(
                &s_data,
                &normalized,
                tenant_ctx.sangh_branch(),
                merged_comp,
                None,
            )
            .await;
        }

        let mut out_res = res;
        if !tenant_ctx.is_unrestricted_all_branches() {
            if out_res.get("Data").is_some() {
                if let Some(data_obj) = out_res.get_mut("Data") {
                    scope_vehicle_sangh_branches_for_tenant(data_obj, &tenant_ctx);
                }
            } else if out_res.get("data").is_some() {
                if let Some(data_obj) = out_res.get_mut("data") {
                    scope_vehicle_sangh_branches_for_tenant(data_obj, &tenant_ctx);
                }
            } else {
                scope_vehicle_sangh_branches_for_tenant(&mut out_res, &tenant_ctx);
            }
        }
        crate::http_cache::json_value_response_with_cache_control(
            &req,
            &format!("tqms/details/{normalized}"),
            "private, max-age=60",
            &out_res,
        )
    }
}

pub async fn get_vehicle_documents(
    req: HttpRequest,
    vehicle_number: web::Path<String>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let normalized = narayani_core::normalize_ascii_digits(&vehicle_number);
    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let key = tqms_cache_key_scoped(&s_data, &normalized, tenant_ctx.sangh_branch());

    let swr_fallback: Option<Value> = if let Some(ref k) = key {
        let guard = tqms_documents_cache().read().await;
        let fresh = guard
            .get(k)
            .filter(|e| e.is_fresh(TQMS_DETAILS_DOC_TTL))
            .or_else(|| {
                (k.1 != "all").then(|| {
                    guard
                        .get(&(k.0.clone(), "all".to_string(), k.2.clone()))
                        .filter(|e| e.is_fresh(TQMS_DETAILS_DOC_TTL))
                })?
            })
            .map(|e| e.payload.clone());
        if let Some(res) = fresh {
            return crate::http_cache::json_value_response_with_cache_control(
                &req,
                &format!("tqms/documents/{}/{}", k.1, k.2),
                "private, max-age=60",
                &res,
            );
        }
        if tqms_swr_enabled() {
            guard
                .get(k)
                .filter(|e| !e.is_negative && e.fetched_at.elapsed() <= TQMS_DETAILS_DOC_SWR_TTL)
                .or_else(|| {
                    (k.1 != "all").then(|| {
                        guard
                            .get(&(k.0.clone(), "all".to_string(), k.2.clone()))
                            .filter(|e| {
                                !e.is_negative && e.fetched_at.elapsed() <= TQMS_DETAILS_DOC_SWR_TTL
                            })
                    })?
                })
                .map(|e| e.payload.clone())
        } else {
            None
        }
    } else {
        None
    };

    let sf_key = key.clone().unwrap_or_else(|| {
        (
            s_data
                .tqms_client
                .base_url_key()
                .unwrap_or("default")
                .to_string(),
            "all".to_string(),
            normalized.clone(),
        )
    });
    let client_sf = s_data.tqms_client.clone();
    let plate_sf = normalized.clone();
    let stage_timeout = tqms_stage_timeout();
    let upstream_res = tqms_documents_singleflight()
        .do_work(sf_key, || async move {
            let _permit = tqms_fanout_semaphore().acquire().await;
            client_sf
                .get_vehicle_documents_with_timeout(&plate_sf, stage_timeout)
                .await
                .map_err(|e| format!("{e:?}"))
        })
        .await;

    let res = match upstream_res {
        Ok(res) => res,
        Err(err_msg) => {
            if let Some(stale) = swr_fallback {
                return crate::http_cache::json_value_response_with_cache_control(
                    &req,
                    &format!("tqms/documents/swr/{normalized}"),
                    "private, max-age=15",
                    &stale,
                );
            }
            return HttpResponse::InternalServerError()
                .body(format!("Failed to get vehicle documents: {err_msg}"));
        }
    };

    {
        let is_negative = is_negative_tqms_payload(&res);
        if let Some(ref k) = key {
            let mut guard = tqms_documents_cache().write().await;
            let now = Instant::now();
            insert_bounded_cache(
                &mut guard,
                k.clone(),
                CachedTtlPayload {
                    payload: res.clone(),
                    fetched_at: now,
                    is_negative,
                },
                |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                |e| e.fetched_at,
            );
            if k.1 != "all" {
                insert_bounded_cache(
                    &mut guard,
                    (k.0.clone(), "all".to_string(), k.2.clone()),
                    CachedTtlPayload {
                        payload: res.clone(),
                        fetched_at: now,
                        is_negative,
                    },
                    |e| e.is_fresh(TQMS_DETAILS_DOC_TTL),
                    |e| e.fetched_at,
                );
            }
        }
        if !is_negative {
            let existing = get_cached_compliance_for_plate_scoped(
                &s_data,
                &normalized,
                tenant_ctx.sangh_branch(),
            );
            let merged_comp = merge_tqms_details_and_documents_to_compliance(
                existing.as_ref(),
                None,
                Some(&res),
            );
            let docs_data = extract_vehicle_documents_data(&res);
            store_compliance_entry_scoped(
                &s_data,
                &normalized,
                tenant_ctx.sangh_branch(),
                merged_comp.clone(),
                Some(docs_data.clone()),
            )
            .await;
            if tenant_ctx.sangh_branch().is_some() {
                store_compliance_entry_scoped(
                    &s_data,
                    &normalized,
                    None,
                    merged_comp,
                    Some(docs_data),
                )
                .await;
            }
        }

        crate::http_cache::json_value_response_with_cache_control(
            &req,
            &format!("tqms/documents/{normalized}"),
            "private, max-age=60",
            &res,
        )
    }
}

const MAX_STREAM_SYNC_BATCH_SIZE: usize = 500;
const MAX_STREAM_SYNC_CONCURRENCY: usize = 64;
const STREAM_SYNC_MAX_ATTEMPTS: u32 = 5;
const STREAM_SYNC_RETRY_BASE_MS: u64 = 500;
const STREAM_SYNC_SSE_HEARTBEAT_SECS: u64 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamSyncFormat {
    Sse,
    Ndjson,
}

impl StreamSyncFormat {
    fn from_request(req: &HttpRequest) -> Self {
        for pair in req.query_string().split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k.eq_ignore_ascii_case("format") {
                    let val = v.trim();
                    if val.eq_ignore_ascii_case("ndjson")
                        || val.eq_ignore_ascii_case("x-ndjson")
                        || val.eq_ignore_ascii_case("application/x-ndjson")
                        || val.eq_ignore_ascii_case("application%2Fx-ndjson")
                        || val.eq_ignore_ascii_case("application/ndjson")
                        || val.eq_ignore_ascii_case("application%2Fndjson")
                    {
                        return Self::Ndjson;
                    }
                    if val.eq_ignore_ascii_case("sse")
                        || val.eq_ignore_ascii_case("event-stream")
                        || val.eq_ignore_ascii_case("text/event-stream")
                        || val.eq_ignore_ascii_case("text%2Fevent-stream")
                    {
                        return Self::Sse;
                    }
                }
            }
        }

        if let Some(accept) = req.headers().get(header::ACCEPT).and_then(|v| v.to_str().ok()) {
            let accept_lower = accept.to_ascii_lowercase();
            if (accept_lower.contains("application/x-ndjson")
                || accept_lower.contains("application/ndjson"))
                && !accept_lower.contains("text/event-stream")
            {
                return Self::Ndjson;
            }
        }

        Self::Sse
    }

    const fn content_type(self) -> &'static str {
        match self {
            Self::Sse => "text/event-stream; charset=utf-8",
            Self::Ndjson => "application/x-ndjson; charset=utf-8",
        }
    }

    const fn header_label(self) -> &'static str {
        match self {
            Self::Sse => "sse",
            Self::Ndjson => "ndjson",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamedVehicleItem {
    pub id: Option<i32>,
    pub sync_status: String,
    pub vehicle: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn ndjson_chunk(value: &Value) -> Result<Bytes, String> {
    serde_json::to_vec(value)
        .map(|mut json_bytes| {
            json_bytes.push(b'\n');
            Bytes::from(json_bytes)
        })
        .map_err(|e| e.to_string())
}

fn sse_chunk(event_name: &str, event_id: u64, value: &Value) -> Result<Bytes, String> {
    let json = serde_json::to_string(value).map_err(|e| e.to_string())?;
    Ok(Bytes::from(format!(
        "id: {event_id}\nevent: {event_name}\ndata: {json}\n\n"
    )))
}

fn stream_event_chunk(
    format: StreamSyncFormat,
    event_name: &str,
    event_id: u64,
    value: &Value,
) -> Result<Bytes, String> {
    match format {
        StreamSyncFormat::Sse => sse_chunk(event_name, event_id, value),
        StreamSyncFormat::Ndjson => ndjson_chunk(value),
    }
}

fn resource_branch_slug(res: &DatabaseResource) -> String {
    narayani_core::extract_sangh_branch_from_resource(res)
        .map(|b| narayani_core::normalize_tenant_slug(&b))
        .unwrap_or_default()
}

struct ExistingVehicleIndex {
    by_vehicle_id: HashMap<(String, String), DatabaseResource>,
    by_norm_number: HashMap<(String, String), DatabaseResource>,
    by_vehicle_id_any: HashMap<String, Vec<DatabaseResource>>,
    by_norm_number_any: HashMap<String, Vec<DatabaseResource>>,
}

impl ExistingVehicleIndex {
    fn from_resources(resources: Vec<DatabaseResource>) -> Self {
        let mut index = Self {
            by_vehicle_id: HashMap::with_capacity(resources.len()),
            by_norm_number: HashMap::with_capacity(resources.len()),
            by_vehicle_id_any: HashMap::with_capacity(resources.len()),
            by_norm_number_any: HashMap::with_capacity(resources.len()),
        };
        for res in resources {
            if res
                .inner_content
                .as_ref()
                .is_some_and(crate::vehicle_reconciliation::is_merged_vehicle)
            {
                continue;
            }
            index.upsert(res);
        }
        index
    }

    fn find_for_branch(
        &self,
        vid: Option<&str>,
        norm_num: &str,
        target_branch_slug: &str,
        all_target_branch_slugs: &HashSet<String>,
        claimed_db_ids: &HashSet<i32>,
    ) -> Option<&DatabaseResource> {
        let is_unclaimed = |res: &DatabaseResource| {
            res.id.is_none_or(|id| !claimed_db_ids.contains(&id))
        };

        if !target_branch_slug.is_empty() {
            if let Some(id) = vid {
                if let Some(found) = self
                    .by_vehicle_id
                    .get(&(id.to_string(), target_branch_slug.to_string()))
                    .filter(|r| is_unclaimed(r))
                {
                    return Some(found);
                }
            }
            if !norm_num.is_empty() {
                if let Some(found) = self
                    .by_norm_number
                    .get(&(norm_num.to_string(), target_branch_slug.to_string()))
                    .filter(|r| is_unclaimed(r))
                {
                    return Some(found);
                }
            }
        }

        let is_reusable_fallback = |res: &DatabaseResource| {
            if !is_unclaimed(res) {
                return false;
            }
            let r_slug = resource_branch_slug(res);
            r_slug.is_empty() || !all_target_branch_slugs.contains(&r_slug)
        };

        if let Some(id) = vid {
            if let Some(list) = self.by_vehicle_id_any.get(id) {
                if let Some(found) = list.iter().find(|r| is_reusable_fallback(r)) {
                    return Some(found);
                }
            }
        }
        if !norm_num.is_empty() {
            if let Some(list) = self.by_norm_number_any.get(norm_num) {
                if let Some(found) = list.iter().find(|r| is_reusable_fallback(r)) {
                    return Some(found);
                }
            }
        }
        None
    }

    fn upsert(&mut self, res: DatabaseResource) {
        let branch_slug = resource_branch_slug(&res);
        if let Some(ref inner) = res.inner_content {
            if let Some(vid) = extract_vehicle_id_str(inner) {
                self.by_vehicle_id
                    .insert((vid.clone(), branch_slug.clone()), res.clone());
                let list = self.by_vehicle_id_any.entry(vid).or_default();
                if let Some(rid) = res.id {
                    if let Some(existing) = list.iter_mut().find(|r| r.id == Some(rid)) {
                        *existing = res.clone();
                    } else {
                        list.push(res.clone());
                    }
                } else {
                    list.push(res.clone());
                }
            }
            let norm = extract_vehicle_norm_num(inner);
            if !norm.is_empty() {
                self.by_norm_number
                    .insert((norm.clone(), branch_slug), res.clone());
                let list = self.by_norm_number_any.entry(norm).or_default();
                if let Some(rid) = res.id {
                    if let Some(existing) = list.iter_mut().find(|r| r.id == Some(rid)) {
                        *existing = res;
                    } else {
                        list.push(res);
                    }
                } else {
                    list.push(res);
                }
            }
        }
    }
}

fn merge_local_metadata(fresh: &mut Value, existing_inner: &Value) {
    if let Some(existing_meta) = existing_inner.get("metadata").filter(|m| !m.is_null()) {
        if let Some(map) = fresh.as_object_mut() {
            match map.get_mut("metadata") {
                Some(Value::Object(fresh_meta)) => {
                    if let Some(ext_meta) = existing_meta.as_object() {
                        for (k, v) in ext_meta {
                            if k == "isBlacklisted" && v.as_bool() == Some(true) {
                                fresh_meta.insert(k.clone(), v.clone());
                            } else {
                                fresh_meta.entry(k.clone()).or_insert_with(|| v.clone());
                            }
                        }
                    }
                }
                _ => {
                    map.insert("metadata".to_string(), existing_meta.clone());
                }
            }
        }
    }
    if let Some(existing_op) = existing_inner
        .get("operationalMetadata")
        .filter(|m| m.is_object())
    {
        if let Some(map) = fresh.as_object_mut() {
            match map.get_mut("operationalMetadata") {
                Some(Value::Object(fresh_op)) => {
                    if let Some(ext_op) = existing_op.as_object() {
                        for (k, v) in ext_op {
                            if (k == "isBlacklisted" || k == "isDisplaced")
                                && v.as_bool() == Some(true)
                            {
                                fresh_op.insert(k.clone(), v.clone());
                            } else {
                                fresh_op.entry(k.clone()).or_insert_with(|| v.clone());
                            }
                        }
                    }
                }
                _ => {
                    map.insert("operationalMetadata".to_string(), existing_op.clone());
                }
            }
        }
    }
    // Preserve local blacklist/displacement flags & status across TQMS sync
    if let Some(map) = fresh.as_object_mut() {
        if existing_inner.get("isBlacklisted").and_then(Value::as_bool) == Some(true)
            || existing_inner
                .pointer("/operationalMetadata/isBlacklisted")
                .and_then(Value::as_bool)
                == Some(true)
            || existing_inner
                .pointer("/metadata/isBlacklisted")
                .and_then(Value::as_bool)
                == Some(true)
        {
            map.insert("isBlacklisted".to_string(), Value::Bool(true));
        }
        if existing_inner
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("BLACKLISTED"))
        {
            map.insert("status".to_string(), Value::String("BLACKLISTED".to_string()));
        }
        if existing_inner.get("isDisplaced").and_then(Value::as_bool) == Some(true) {
            map.insert("isDisplaced".to_string(), Value::Bool(true));
        }
        for key in [
            "blacklistedReason",
            "blacklistedAt",
            "blacklistedBy",
            "blacklistSource",
            "blacklistRemovalReason",
            "unblacklistedAt",
            "unblacklistedBy",
            "displacedReason",
            "displacedAt",
            "displacedBy",
        ] {
            if !map.contains_key(key) {
                if let Some(val) = existing_inner.get(key).filter(|v| !v.is_null()) {
                    map.insert(key.to_string(), val.clone());
                }
            }
        }
    }
    if let Some(existing_comp) = existing_inner
        .get("Compliance")
        .or_else(|| existing_inner.get("compliance"))
        .filter(|c| !c.is_null())
    {
        if let Some(map) = fresh.as_object_mut() {
            let has_fresh_comp = map
                .get("Compliance")
                .or_else(|| map.get("compliance"))
                .is_some_and(|c| !c.is_null());
            if !has_fresh_comp {
                map.insert("Compliance".to_string(), existing_comp.clone());
            }
        }
    }
}

enum PendingVehicleDbOp {
    Create {
        idx: usize,
        resource: DatabaseResource,
    },
    Update {
        idx: usize,
        id: i32,
        resource: DatabaseResource,
    },
}

struct BatchSyncOutcome {
    created: usize,
    updated: usize,
    skipped: usize,
    failed: usize,
    duplicates_filtered: usize,
    documents_sync_queued: usize,
    streamed_vehicles: Vec<StreamedVehicleItem>,
}

async fn sync_stream_batch(
    s_data: &Arc<ServerData>,
    batch: Vec<Value>,
    existing_index: &mut ExistingVehicleIndex,
    seen_ids: &mut HashSet<String>,
    seen_nums: &mut HashSet<String>,
    concurrency: usize,
) -> BatchSyncOutcome {
    let mut created = 0usize;
    let mut updated = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;
    let mut duplicates_filtered = 0usize;

    let mut ops: Vec<PendingVehicleDbOp> = Vec::with_capacity(batch.len());
    let mut ordered_slots: Vec<Option<StreamedVehicleItem>> = Vec::with_capacity(batch.len());
    let mut unchanged_for_cache: Vec<(i32, DatabaseResource)> = Vec::new();
    let mut claimed_db_ids: HashSet<i32> = HashSet::new();
    let now_str = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let (billed_uids, billed_vids, billed_plates) = {
        let cache = s_data.cache.read().await;
        collect_billed_vehicle_keys_from_cache(&cache)
    };

    for raw_vehicle in batch {
        let clean_probe = clean_tqms_vehicle_value(&raw_vehicle);
        let vid = extract_vehicle_id_str(&clean_probe);
        let norm_num = extract_vehicle_norm_num(&clean_probe);

        let dup_by_id = vid.as_ref().is_some_and(|id| seen_ids.contains(id));
        let dup_by_num = !norm_num.is_empty() && seen_nums.contains(&norm_num);
        if dup_by_id || dup_by_num {
            duplicates_filtered += 1;
            continue;
        }
        if let Some(ref id) = vid {
            seen_ids.insert(id.clone());
        }
        if !norm_num.is_empty() {
            seen_nums.insert(norm_num.clone());
        }

        let variants = expand_tqms_vehicle_by_sangh_branches(&raw_vehicle);
        let all_target_slugs: HashSet<String> = variants
            .iter()
            .filter_map(|(_, b)| b.as_deref())
            .map(narayani_core::normalize_tenant_slug)
            .filter(|s| !s.is_empty())
            .collect();

        for (mut clean_vehicle, target_branch) in variants {
            let slot_idx = ordered_slots.len();
            ordered_slots.push(None);

            let target_slug = target_branch
                .as_deref()
                .map(narayani_core::normalize_tenant_slug)
                .unwrap_or_default();

            if let Some(existing_res) = existing_index
                .find_for_branch(
                    vid.as_deref(),
                    &norm_num,
                    &target_slug,
                    &all_target_slugs,
                    &claimed_db_ids,
                )
                .cloned()
            {
                if let (Some(existing_id), Some(existing_inner)) =
                    (existing_res.id, existing_res.inner_content.as_ref())
                {
                    claimed_db_ids.insert(existing_id);
                    if is_vehicle_protected_for_sync(
                        existing_inner,
                        &billed_uids,
                        &billed_vids,
                        &billed_plates,
                    ) {
                        let raw_snapshot = clean_vehicle.clone();
                        if tqms_snapshot_meaningfully_changed(existing_inner, &raw_snapshot) {
                            let updated_inner = crate::vehicle_reconciliation::apply_tqms_snapshot_only(
                                existing_inner,
                                &raw_snapshot,
                            );
                            ops.push(PendingVehicleDbOp::Update {
                                idx: slot_idx,
                                id: existing_id,
                                resource: DatabaseResource {
                                    id: Some(existing_id),
                                    resource_name: Some(VehicleResource),
                                    inner_content: Some(updated_inner.clone()),
                                    external_content: existing_res.external_content.clone(),
                                    sangh_branch: existing_res.sangh_branch.clone(),
                                },
                            });
                        } else {
                            skipped += 1;
                            unchanged_for_cache.push((existing_id, existing_res.clone()));
                            ordered_slots[slot_idx] = Some(StreamedVehicleItem {
                                id: Some(existing_id),
                                sync_status: "skipped".to_string(),
                                vehicle: existing_inner.clone(),
                                error: None,
                            });
                        }
                        continue;
                    }
                    let raw_snapshot = clean_vehicle.clone();
                    merge_local_metadata(&mut clean_vehicle, existing_inner);
                    if target_branch.is_none()
                        && narayani_core::extract_direct_sangh_branch_from_value(&clean_vehicle)
                            .is_none()
                    {
                        if let Some(existing_branch) =
                            narayani_core::extract_direct_sangh_branch_from_value(existing_inner)
                        {
                            narayani_core::set_sangh_branch_on_value(
                                &mut clean_vehicle,
                                &existing_branch,
                            );
                        }
                    }
                    preserve_v2_reconciliation_fields_if_present(&mut clean_vehicle, existing_inner);
                    let resolved_branch = target_branch
                        .or_else(|| narayani_core::extract_sangh_branch_from_value(&clean_vehicle))
                        .or_else(|| existing_res.sangh_branch.clone());
                    if &clean_vehicle == existing_inner
                        && existing_res.sangh_branch == resolved_branch
                    {
                        skipped += 1;
                        unchanged_for_cache.push((existing_id, existing_res.clone()));
                        ordered_slots[slot_idx] = Some(StreamedVehicleItem {
                            id: Some(existing_id),
                            sync_status: "skipped".to_string(),
                            vehicle: clean_vehicle,
                            error: None,
                        });
                    } else {
                        if let Some(obj) = clean_vehicle.as_object_mut() {
                            obj.insert("tqmsSnapshot".to_string(), raw_snapshot);
                        }
                        if has_vehicle_number_changed(existing_inner, &clean_vehicle)
                            || is_canonical_equiv_display_change(existing_inner, &clean_vehicle)
                        {
                            let _ = crate::vehicle_history::record_vehicle_change_scoped(
                                s_data,
                                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                                Some(existing_id),
                                Some(existing_inner),
                                Some(&clean_vehicle),
                                Some("tqms_sync".to_string()),
                                None,
                                None,
                                resolved_branch.as_deref(),
                            )
                            .await;
                        }
                        ops.push(PendingVehicleDbOp::Update {
                            idx: slot_idx,
                            id: existing_id,
                            resource: DatabaseResource {
                                id: Some(existing_id),
                                resource_name: Some(VehicleResource),
                                inner_content: Some(clean_vehicle),
                                external_content: existing_res.external_content.clone(),
                                sangh_branch: resolved_branch,
                            },
                        });
                    }
                    continue;
                }
            }

            let resolved_branch = target_branch
                .or_else(|| narayani_core::extract_sangh_branch_from_value(&clean_vehicle));
            ops.push(PendingVehicleDbOp::Create {
                idx: slot_idx,
                resource: DatabaseResource {
                    id: None,
                    resource_name: Some(VehicleResource),
                    inner_content: Some(clean_vehicle),
                    external_content: Some(json!({ "createdTime": now_str })),
                    sangh_branch: resolved_branch,
                },
            });
        }
    }

    let op_results: Vec<(
        usize,
        Result<(bool, DatabaseResource, StreamedVehicleItem), StreamedVehicleItem>,
    )> = stream::iter(ops)
        .map(|op| {
            let db = s_data.db.clone();
            async move {
                match op {
                    PendingVehicleDbOp::Create { idx, mut resource } => {
                        match db.create_resource(VehicleResource, &resource).await {
                            Ok(new_id) => {
                                resource.id = Some(new_id);
                                let vehicle_val =
                                    resource.inner_content.clone().unwrap_or(Value::Null);
                                let item = StreamedVehicleItem {
                                    id: Some(new_id),
                                    sync_status: "created".to_string(),
                                    vehicle: vehicle_val,
                                    error: None,
                                };
                                (idx, Ok((true, resource, item)))
                            }
                            Err(err) => {
                                let vehicle_val =
                                    resource.inner_content.unwrap_or(Value::Null);
                                let item = StreamedVehicleItem {
                                    id: None,
                                    sync_status: "failed".to_string(),
                                    vehicle: vehicle_val,
                                    error: Some(format!("{err:?}")),
                                };
                                (idx, Err(item))
                            }
                        }
                    }
                    PendingVehicleDbOp::Update { idx, id, resource } => {
                        match db.update_resource(VehicleResource, id, &resource).await {
                            Ok(()) => {
                                let vehicle_val =
                                    resource.inner_content.clone().unwrap_or(Value::Null);
                                let item = StreamedVehicleItem {
                                    id: Some(id),
                                    sync_status: "updated".to_string(),
                                    vehicle: vehicle_val,
                                    error: None,
                                };
                                (idx, Ok((false, resource, item)))
                            }
                            Err(err) => {
                                let vehicle_val =
                                    resource.inner_content.unwrap_or(Value::Null);
                                let item = StreamedVehicleItem {
                                    id: Some(id),
                                    sync_status: "failed".to_string(),
                                    vehicle: vehicle_val,
                                    error: Some(format!("{err:?}")),
                                };
                                (idx, Err(item))
                            }
                        }
                    }
                }
            }
        })
        .buffer_unordered(concurrency.max(1))
        .collect()
        .await;

    let mut cache_updates: Vec<(i32, DatabaseResource)> = Vec::new();
    let mut index_upserts: Vec<DatabaseResource> = Vec::new();

    for (idx, res) in op_results {
        match res {
            Ok((is_create, stored_res, item)) => {
                if is_create {
                    created += 1;
                } else {
                    updated += 1;
                }
                if let Some(db_id) = stored_res.id {
                    cache_updates.push((db_id, stored_res.clone()));
                }
                index_upserts.push(stored_res);
                ordered_slots[idx] = Some(item);
            }
            Err(failed_item) => {
                failed += 1;
                ordered_slots[idx] = Some(failed_item);
            }
        }
    }

    if !cache_updates.is_empty() || !unchanged_for_cache.is_empty() {
        let mut cache = s_data.cache.write().await;
        for (db_id, res) in cache_updates {
            cache.write(VehicleResource, db_id, res);
        }
        for (db_id, res) in unchanged_for_cache {
            if cache.read(VehicleResource, db_id).is_none() {
                cache.write(VehicleResource, db_id, res);
            }
        }
    }

    for res in index_upserts {
        existing_index.upsert(res);
    }

    let streamed_vehicles: Vec<StreamedVehicleItem> =
        ordered_slots.into_iter().flatten().collect();

    let batch_targets: Vec<VehicleDocSyncTarget> = streamed_vehicles
        .iter()
        .filter(|item| item.sync_status != "failed")
        .filter_map(|item| {
            let plate = item
                .vehicle
                .get("tqmsSnapshot")
                .and_then(extract_raw_vehicle_num)
                .or_else(|| extract_raw_vehicle_num(&item.vehicle))?;
            Some(VehicleDocSyncTarget {
                plate: plate.to_string(),
                vehicle_id: extract_vehicle_id_str(&item.vehicle),
                target_db_ids: item.id.into_iter().collect(),
            })
        })
        .collect();
    let documents_sync_queued =
        enqueue_vehicle_documents_sync_targets_for_sync(s_data, &batch_targets);

    BatchSyncOutcome {
        created,
        updated,
        skipped,
        failed,
        duplicates_filtered,
        documents_sync_queued,
        streamed_vehicles,
    }
}

/// Streams TQMS vehicles page-by-page as SSE (`text/event-stream`, default) or NDJSON
/// (`Accept: application/x-ndjson` / `?format=ndjson`) while concurrently fetching TQMS pages
/// and persisting deltas to PostgreSQL and the in-memory cache.
/// `GET /api/v1/tqms/stream_sync/{batch_size}/{concurrency}`
pub async fn stream_sync_vehicles_tqms(
    req: HttpRequest,
    path: web::Path<(usize, usize)>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (batch_size, concurrency) = path.into_inner();
    let format = StreamSyncFormat::from_request(&req);
    stream_sync_vehicles_tqms_with_retry(
        batch_size,
        concurrency,
        format,
        s_data.get_ref().clone(),
        STREAM_SYNC_MAX_ATTEMPTS,
        STREAM_SYNC_RETRY_BASE_MS,
    )
    .await
}

async fn stream_sync_vehicles_tqms_with_retry(
    batch_size: usize,
    concurrency: usize,
    format: StreamSyncFormat,
    s_data: Arc<ServerData>,
    max_attempts: u32,
    retry_base_delay_ms: u64,
) -> HttpResponse {
    if batch_size == 0 || concurrency == 0 {
        return HttpResponse::BadRequest().json(json!({
            "success": false,
            "message": "batch_size and concurrency must both be greater than zero"
        }));
    }

    let effective_batch_size = batch_size.min(MAX_STREAM_SYNC_BATCH_SIZE);
    let effective_concurrency = concurrency.min(MAX_STREAM_SYNC_CONCURRENCY);
    let page_size = effective_batch_size as u32;

    if let Err(err) = s_data.tqms_client.ensure_token().await {
        return HttpResponse::BadGateway().json(json!({
            "success": false,
            "message": format!("TQMS authentication failed: {err}")
        }));
    }

    let mut first_page = match fetch_tqms_vehicle_page_with_backoff(
        &s_data.tqms_client,
        1,
        page_size,
        max_attempts,
        retry_base_delay_ms,
    )
    .await
    {
        Ok(page) => page,
        Err(err) => {
            return HttpResponse::BadGateway().json(json!({
                "success": false,
                "message": format!("Failed to fetch initial TQMS vehicle page: {err}")
            }));
        }
    };

    if let Err(err) = validate_tqms_response(&first_page, 1) {
        return HttpResponse::BadGateway().json(json!({
            "success": false,
            "message": format!("Invalid initial TQMS response: {err}")
        }));
    }

    let total_items = first_page
        .pointer("/Data/Paging/TotalItems")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_pages = first_page
        .pointer("/Data/Paging/TotalPages")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let first_page_vehicles = if total_items > 0 && total_pages > 0 {
        match take_vehicles(&mut first_page) {
            Ok(v) => v,
            Err(err) => {
                return HttpResponse::BadGateway().json(json!({
                    "success": false,
                    "message": format!("Failed to parse initial TQMS vehicles: {err}")
                }));
            }
        }
    } else {
        Vec::new()
    };

    let existing_db_vehicles = match s_data.db.read_all_resource(VehicleResource).await {
        Ok(v) => v,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "message": format!("Failed to read existing vehicles from database: {err:?}")
            }));
        }
    };
    let mut existing_index = ExistingVehicleIndex::from_resources(existing_db_vehicles);

    let channel_cap = (effective_concurrency * 2).clamp(4, 64);
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, String>>(channel_cap);

    tokio::spawn(async move {
        let started_at = Instant::now();
        let mut batch_number = 0usize;
        let mut pages_completed = 0u64;
        let mut failed_pages: Vec<u64> = Vec::new();
        let mut total_fetched = 0usize;
        let mut total_created = 0usize;
        let mut total_updated = 0usize;
        let mut total_skipped = 0usize;
        let mut total_failed = 0usize;
        let mut total_duplicates = 0usize;
        let mut total_documents_queued = 0usize;
        let mut seen_ids: HashSet<String> = HashSet::with_capacity(total_items as usize);
        let mut seen_nums: HashSet<String> = HashSet::with_capacity(total_items as usize);
        let mut pending: Vec<Value> = Vec::with_capacity(effective_batch_size * 2);
        let mut event_seq: u64 = 0;

        let started_event = json!({
            "event": "started",
            "totalItems": total_items,
            "totalPages": total_pages,
            "batchSize": effective_batch_size,
            "concurrency": effective_concurrency,
        });
        event_seq += 1;
        if tx
            .send(stream_event_chunk(format, "started", event_seq, &started_event))
            .await
            .is_err()
        {
            return;
        }

        struct StreamState<'a> {
            s_data: &'a Arc<ServerData>,
            existing_index: &'a mut ExistingVehicleIndex,
            seen_ids: &'a mut HashSet<String>,
            seen_nums: &'a mut HashSet<String>,
            batch_number: &'a mut usize,
            total_fetched: &'a mut usize,
            total_created: &'a mut usize,
            total_updated: &'a mut usize,
            total_skipped: &'a mut usize,
            total_failed: &'a mut usize,
            total_duplicates: &'a mut usize,
            total_documents_queued: &'a mut usize,
            tx: &'a tokio::sync::mpsc::Sender<Result<Bytes, String>>,
            format: StreamSyncFormat,
            event_seq: &'a mut u64,
        }

        async fn emit_page_error(st: &mut StreamState<'_>, page: u64, err_msg: String) -> bool {
            *st.event_seq += 1;
            let err_event = json!({
                "event": "page_error",
                "page": page,
                "error": err_msg,
            });
            st.tx
                .send(stream_event_chunk(
                    st.format,
                    "page_error",
                    *st.event_seq,
                    &err_event,
                ))
                .await
                .is_ok()
        }

        async fn drain_and_emit(
            pending: &mut Vec<Value>,
            flush_remainder: bool,
            effective_batch_size: usize,
            effective_concurrency: usize,
            pages_completed: u64,
            total_pages: u64,
            st: &mut StreamState<'_>,
        ) -> bool {
            while pending.len() >= effective_batch_size
                || (flush_remainder && !pending.is_empty())
            {
                let take_len = pending.len().min(effective_batch_size);
                let batch: Vec<Value> = pending.drain(..take_len).collect();
                *st.total_fetched += batch.len();

                let outcome = sync_stream_batch(
                    st.s_data,
                    batch,
                    st.existing_index,
                    st.seen_ids,
                    st.seen_nums,
                    effective_concurrency,
                )
                .await;

                *st.batch_number += 1;
                *st.total_created += outcome.created;
                *st.total_updated += outcome.updated;
                *st.total_skipped += outcome.skipped;
                *st.total_failed += outcome.failed;
                *st.total_duplicates += outcome.duplicates_filtered;
                *st.total_documents_queued += outcome.documents_sync_queued;

                let event = json!({
                    "event": "batch",
                    "batchNumber": *st.batch_number,
                    "pagesCompleted": pages_completed,
                    "totalPages": total_pages,
                    "batchCount": outcome.streamed_vehicles.len(),
                    "created": outcome.created,
                    "updated": outcome.updated,
                    "skipped": outcome.skipped,
                    "failed": outcome.failed,
                    "duplicatesFiltered": outcome.duplicates_filtered,
                    "totals": {
                        "fetched": *st.total_fetched,
                        "created": *st.total_created,
                        "updated": *st.total_updated,
                        "skipped": *st.total_skipped,
                        "failed": *st.total_failed,
                        "duplicatesFiltered": *st.total_duplicates,
                    },
                    "vehicles": outcome.streamed_vehicles,
                });

                *st.event_seq += 1;
                if st
                    .tx
                    .send(stream_event_chunk(st.format, "batch", *st.event_seq, &event))
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            true
        }

        let mut st = StreamState {
            s_data: &s_data,
            existing_index: &mut existing_index,
            seen_ids: &mut seen_ids,
            seen_nums: &mut seen_nums,
            batch_number: &mut batch_number,
            total_fetched: &mut total_fetched,
            total_created: &mut total_created,
            total_updated: &mut total_updated,
            total_skipped: &mut total_skipped,
            total_failed: &mut total_failed,
            total_duplicates: &mut total_duplicates,
            total_documents_queued: &mut total_documents_queued,
            tx: &tx,
            format,
            event_seq: &mut event_seq,
        };

        if total_items > 0 && total_pages > 0 {
            pages_completed = 1;
            pending.extend(first_page_vehicles);
            if !drain_and_emit(
                &mut pending,
                false,
                effective_batch_size,
                effective_concurrency,
                pages_completed,
                total_pages,
                &mut st,
            )
            .await
            {
                return;
            }
        }

        if total_pages > 1 {
            let mut page_stream = stream::iter(2..=total_pages)
                .map(|page| {
                    let client = s_data.tqms_client.clone();
                    let tx_check = tx.clone();
                    async move {
                        if tx_check.is_closed() {
                            return (page, Err("Client disconnected".to_string()));
                        }
                        let res = fetch_tqms_vehicle_page_with_backoff(
                            &client,
                            page as u32,
                            page_size,
                            max_attempts,
                            retry_base_delay_ms,
                        )
                        .await
                        .map_err(|e| e.to_string());
                        (page, res)
                    }
                })
                .buffer_unordered(effective_concurrency);

            while let Some((requested_page, result)) = page_stream.next().await {
                if tx.is_closed() {
                    return;
                }

                match result {
                    Ok(mut response) => {
                        if let Err(err) = validate_tqms_response(&response, requested_page) {
                            failed_pages.push(requested_page);
                            if !emit_page_error(&mut st, requested_page, err.to_string()).await {
                                return;
                            }
                            continue;
                        }

                        match take_vehicles(&mut response) {
                            Ok(vehicles) => {
                                pages_completed += 1;
                                pending.extend(vehicles);
                                if !drain_and_emit(
                                    &mut pending,
                                    false,
                                    effective_batch_size,
                                    effective_concurrency,
                                    pages_completed,
                                    total_pages,
                                    &mut st,
                                )
                                .await
                                {
                                    return;
                                }
                            }
                            Err(err) => {
                                failed_pages.push(requested_page);
                                if !emit_page_error(&mut st, requested_page, err.to_string()).await
                                {
                                    return;
                                }
                            }
                        }
                    }
                    Err(err_msg) => {
                        failed_pages.push(requested_page);
                        if !emit_page_error(&mut st, requested_page, err_msg).await {
                            return;
                        }
                    }
                }
            }
        }

        if !drain_and_emit(
            &mut pending,
            true,
            effective_batch_size,
            effective_concurrency,
            pages_completed,
            total_pages,
            &mut st,
        )
        .await
        {
            return;
        }

        failed_pages.sort_unstable();
        let completed_event = json!({
            "event": "completed",
            "success": failed_pages.is_empty() && total_failed == 0,
            "pagesCompleted": pages_completed,
            "totalPages": total_pages,
            "totalItems": total_items,
            "totalFetched": total_fetched,
            "totalCreated": total_created,
            "totalUpdated": total_updated,
            "totalSkipped": total_skipped,
            "totalFailed": total_failed,
            "duplicatesFiltered": total_duplicates,
            "documentsSyncQueued": total_documents_queued,
            "failedPages": failed_pages,
            "durationMs": started_at.elapsed().as_millis() as u64,
        });
        event_seq += 1;
        let _ = tx
            .send(stream_event_chunk(
                format,
                "completed",
                event_seq,
                &completed_event,
            ))
            .await;
    });

    let body_stream = stream::unfold(rx, move |mut rx| async move {
        match format {
            StreamSyncFormat::Sse => match tokio::time::timeout(
                Duration::from_secs(STREAM_SYNC_SSE_HEARTBEAT_SECS),
                rx.recv(),
            )
            .await
            {
                Ok(Some(item)) => Some((item.map_err(ErrorInternalServerError), rx)),
                Ok(None) => None,
                Err(_) => Some((Ok(Bytes::from_static(b": keep-alive\n\n")), rx)),
            },
            StreamSyncFormat::Ndjson => rx
                .recv()
                .await
                .map(|item| (item.map_err(ErrorInternalServerError), rx)),
        }
    });

    HttpResponse::Ok()
        .insert_header((header::CONTENT_TYPE, format.content_type()))
        .insert_header((
            header::CACHE_CONTROL,
            "no-cache, no-store, no-transform, must-revalidate",
        ))
        .insert_header((header::PRAGMA, "no-cache"))
        .insert_header((header::EXPIRES, "0"))
        .insert_header((header::CONNECTION, "keep-alive"))
        .insert_header((header::CONTENT_ENCODING, "identity"))
        .insert_header((header::VARY, "Accept"))
        .insert_header(("X-Accel-Buffering", "no"))
        .insert_header(("X-Content-Type-Options", "nosniff"))
        .insert_header(("Surrogate-Control", "no-store"))
        .insert_header(("X-Stream-Format", format.header_label()))
        .insert_header(("X-Batch-Size", effective_batch_size.to_string()))
        .insert_header(("X-Concurrency", effective_concurrency.to_string()))
        .insert_header(("X-Total-Items", total_items.to_string()))
        .insert_header(("X-Total-Pages", total_pages.to_string()))
        .streaming::<_, Error>(body_stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::Cache;
    use tokio::sync::RwLock;

    fn make_cached_vehicle(id: i32, vehicle_id: i64, vehicle_number: &str, owner: &str) -> DatabaseResource {
        DatabaseResource {
            id: Some(id),
            resource_name: Some(VehicleResource),
            inner_content: Some(json!({
                "VehicleId": vehicle_id,
                "VehicleNumber": vehicle_number,
                "NormalizedVehicleNumber": vehicle_number,
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": owner, "SanghBranch": "Main Branch" }]
            })),
            external_content: None,
            sangh_branch: None,
        }
    }

    #[test]
    fn test_search_vehicles_by_number_also_finds_by_vehicle_id_in_cache_and_displays_both() {
        let mut cache = Cache::new();
        // Cached vehicle shares VehicleId 36017 with TQMS result even with an older number
        cache.write(
            VehicleResource,
            6390,
            make_cached_vehicle(6390, 36017, "LU-548-GA-0001", "Cached Owner"),
        );
        // Second vehicle matching directly by normalized vehicle number
        cache.write(
            VehicleResource,
            6391,
            make_cached_vehicle(6391, 99999, "BA-01-PA-1234", "Another Owner"),
        );

        let params = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("LU-548-GA-6236".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };

        let tqms_response = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [
                    {
                        "VehicleId": 36017,
                        "VehicleNumber": "LU-548-GA-6236",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "TQMS Owner" }]
                    }
                ],
                "Paging": { "Page": 1, "TotalItems": 1 }
            }
        });

        let merged = merge_and_annotate_vehicle_results(&cache, &params, Ok(tqms_response))
            .expect("expected merged search response");

        assert!(
            merged.pointer("/Data/Data").is_none(),
            "redundant Data.Data array must not be present"
        );

        let cache_items = merged
            .pointer("/Data/cache_results")
            .and_then(Value::as_array)
            .unwrap();
        let tqms_items = merged
            .pointer("/Data/tqms_results")
            .and_then(Value::as_array)
            .unwrap();
        assert_eq!(cache_items.len(), 1);
        assert_eq!(tqms_items.len(), 1);

        assert_eq!(cache_items[0]["VehicleId"], 36017);
        assert_eq!(cache_items[0]["source"], "cache");
        assert_eq!(cache_items[0]["cache_id"], 6390);
        assert_eq!(cache_items[0]["is_in_billing"], true);
        assert_eq!(cache_items[0]["is_in_tqms"], true);

        assert_eq!(tqms_items[0]["VehicleId"], 36017);
        assert_eq!(tqms_items[0]["source"], "tqms");
        assert_eq!(tqms_items[0]["is_in_billing"], true);
        assert_eq!(tqms_items[0]["is_in_tqms"], true);
    }

    #[test]
    fn test_search_vehicles_cache_only_and_direct_vehicle_id_query() {
        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            10,
            make_cached_vehicle(10, 36048, "KA-02-GHA-0006", "Aman Test"),
        );

        // Searching with vehicle_number containing the VehicleId finds cache even when TQMS fails
        let params_by_id = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("36048".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };
        let merged = merge_and_annotate_vehicle_results(
            &cache,
            &params_by_id,
            Err(anyhow::anyhow!("TQMS offline")),
        )
        .expect("cache hit should still return 200-equivalent payload");

        assert!(merged.pointer("/Data/Data").is_none());
        let cache_items = merged
            .pointer("/Data/cache_results")
            .and_then(Value::as_array)
            .unwrap();
        assert_eq!(cache_items.len(), 1);
        assert_eq!(cache_items[0]["VehicleId"], 36048);
        assert_eq!(cache_items[0]["is_in_billing"], true);
        assert_eq!(cache_items[0]["is_in_tqms"], false);
        assert!(merged
            .pointer("/Data/tqms_results")
            .and_then(Value::as_array)
            .unwrap()
            .is_empty());

        // Searching same number as both cache and TQMS returns cache_results + tqms_results without Data.Data
        let params_by_num = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("ka 02 gha 0006".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };
        let tqms_same = json!({
            "Code": 200,
            "Data": {
                "Data": [{ "VehicleId": 36048, "VehicleNumber": "KA-02-GHA-0006" }]
            }
        });
        let merged_both = merge_and_annotate_vehicle_results(&cache, &params_by_num, Ok(tqms_same))
            .expect("expected both cache and TQMS results");
        assert!(merged_both.pointer("/Data/Data").is_none());
        assert_eq!(
            merged_both
                .pointer("/Data/cache_results")
                .and_then(Value::as_array)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            merged_both
                .pointer("/Data/tqms_results")
                .and_then(Value::as_array)
                .unwrap()
                .len(),
            1
        );

        // Even if multiple duplicate vehicle resources exist in the underlying map with the same VehicleId,
        // only the latest one is returned in cache_results.
        let mut stale_res = make_cached_vehicle(5, 36048, "KA-02-GHA-0006", "Old Owner");
        stale_res.external_content = Some(json!({ "createdTime": "2026-01-01T00:00:00Z" }));
        let mut latest_res = make_cached_vehicle(12, 36048, "KA-02-GHA-0006", "Latest Owner");
        latest_res.external_content = Some(json!({ "createdTime": "2026-11-18T00:00:00Z" }));
        {
            let map = cache.cache.get_mut(&VehicleResource).unwrap();
            map.clear();
            map.insert(5, stale_res);
            map.insert(12, latest_res);
        }
        let merged_latest =
            merge_and_annotate_vehicle_results(&cache, &params_by_id, Err(anyhow::anyhow!("offline")))
                .unwrap();
        let deduped_cache_items = merged_latest
            .pointer("/Data/cache_results")
            .and_then(Value::as_array)
            .unwrap();
        assert_eq!(deduped_cache_items.len(), 1);
        assert_eq!(deduped_cache_items[0]["cache_id"], 12);
        assert_eq!(deduped_cache_items[0]["Owners"][0]["Name"], "Latest Owner");
    }

    struct MockDbState {
        rows: Vec<DatabaseResource>,
        inserted: Vec<DatabaseResource>,
        select_calls: usize,
        next_id: i32,
    }

    fn append_row_desc_field(buf: &mut Vec<u8>, name: &str, type_oid: i32, type_size: i16) {
        buf.extend_from_slice(name.as_bytes());
        buf.push(0);
        buf.extend_from_slice(&0i32.to_be_bytes()); // table oid
        buf.extend_from_slice(&0i16.to_be_bytes()); // col attr
        buf.extend_from_slice(&type_oid.to_be_bytes());
        buf.extend_from_slice(&type_size.to_be_bytes());
        buf.extend_from_slice(&(-1i32).to_be_bytes()); // type mod
        buf.extend_from_slice(&1i16.to_be_bytes()); // format = binary
    }

    fn push_pg_msg(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
        out.push(tag);
        out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(payload);
    }

    fn decode_cstr(buf: &[u8], pos: &mut usize) -> String {
        let start = *pos;
        let end = buf[start..]
            .iter()
            .position(|&b| b == 0)
            .map(|rel| start + rel)
            .unwrap_or(buf.len());
        *pos = (end + 1).min(buf.len());
        String::from_utf8_lossy(&buf[start..end]).to_string()
    }

    fn decode_bind_insert_params(body: &[u8]) -> (Option<Value>, Option<Value>, Option<String>) {
        let mut pos = 0usize;
        let _portal = decode_cstr(body, &mut pos);
        let _stmt = decode_cstr(body, &mut pos);
        if pos + 2 > body.len() {
            return (None, None, None);
        }
        let fmt_count = i16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
        pos += 2 + fmt_count * 2;
        if pos + 2 > body.len() {
            return (None, None, None);
        }
        let param_count = i16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
        pos += 2;
        let mut raw_params: Vec<Option<Vec<u8>>> = Vec::with_capacity(param_count);
        for _ in 0..param_count {
            if pos + 4 > body.len() {
                break;
            }
            let len = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
            pos += 4;
            if len < 0 {
                raw_params.push(None);
            } else {
                let ulen = len as usize;
                let end = (pos + ulen).min(body.len());
                raw_params.push(Some(body[pos..end].to_vec()));
                pos = end;
            }
        }
        let parse_jsonb = |opt: Option<&Option<Vec<u8>>>| -> Option<Value> {
            let slice = opt?.as_ref()?;
            let json_bytes = if slice.first() == Some(&1) {
                &slice[1..]
            } else {
                slice
            };
            serde_json::from_slice::<Value>(json_bytes).ok()
        };
        let sangh_branch = raw_params
            .get(2)
            .and_then(|p| p.as_ref())
            .map(|b| String::from_utf8_lossy(b).to_string())
            .filter(|s| !s.trim().is_empty());
        (
            parse_jsonb(raw_params.first()),
            parse_jsonb(raw_params.get(1)),
            sangh_branch,
        )
    }

    async fn create_mock_server_data_with_db(
        initial_db_rows: Vec<DatabaseResource>,
        initial_cache: Cache,
    ) -> (Arc<ServerData>, Arc<tokio::sync::Mutex<MockDbState>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let db_state = Arc::new(tokio::sync::Mutex::new(MockDbState {
            rows: initial_db_rows,
            inserted: Vec::new(),
            select_calls: 0,
            next_id: 9001,
        }));
        let state_for_task = Arc::clone(&db_state);

        let (client_io, mut server_io) = tokio::io::duplex(65536);

        tokio::spawn(async move {
            let Ok(startup_len) = server_io.read_i32().await else {
                return;
            };
            let mut startup_body = vec![0u8; (startup_len as usize).saturating_sub(4)];
            if server_io.read_exact(&mut startup_body).await.is_err() {
                return;
            }

            let handshake = [b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
            if server_io.write_all(&handshake).await.is_err() {
                return;
            }
            let _ = server_io.flush().await;

            #[derive(Clone, Copy)]
            enum QueryKind {
                SelectVehicles,
                SelectOther,
                InsertVehicle,
                InsertOther,
                UpdateVehicle,
                UpdateOther,
            }

            let mut current_query = QueryKind::InsertVehicle;
            let mut pending_insert: (Option<Value>, Option<Value>, Option<String>) =
                (None, None, None);
            let mut resp_buf: Vec<u8> = Vec::new();
            let mut other_insert_id: i32 = 50_000;

            loop {
                let Ok(tag) = server_io.read_u8().await else {
                    break;
                };
                let Ok(msg_len) = server_io.read_i32().await else {
                    break;
                };
                let body_len = (msg_len as usize).saturating_sub(4);
                let mut body = vec![0u8; body_len];
                if server_io.read_exact(&mut body).await.is_err() {
                    break;
                }

                match tag {
                    b'P' => {
                        let sql = String::from_utf8_lossy(&body).to_ascii_lowercase();
                        let is_vehicle_table = sql.contains("vehicleresource");
                        current_query = if sql.contains("insert into") {
                            if is_vehicle_table {
                                QueryKind::InsertVehicle
                            } else {
                                QueryKind::InsertOther
                            }
                        } else if sql.contains("update ") {
                            if is_vehicle_table {
                                QueryKind::UpdateVehicle
                            } else {
                                QueryKind::UpdateOther
                            }
                        } else if is_vehicle_table {
                            QueryKind::SelectVehicles
                        } else {
                            QueryKind::SelectOther
                        };
                        resp_buf.extend_from_slice(&[b'1', 0, 0, 0, 4]);
                    }
                    b'D' => {
                        if body.first() == Some(&b'S') {
                            match current_query {
                                QueryKind::SelectVehicles | QueryKind::SelectOther => {
                                    // 0 parameters
                                    push_pg_msg(&mut resp_buf, b't', &0i16.to_be_bytes());
                                    // 4 columns: id, inner_content, external_content, sangh_branch
                                    let mut fields = Vec::new();
                                    fields.extend_from_slice(&4i16.to_be_bytes());
                                    append_row_desc_field(&mut fields, "id", 23, 4);
                                    append_row_desc_field(&mut fields, "inner_content", 3802, -1);
                                    append_row_desc_field(
                                        &mut fields,
                                        "external_content",
                                        3802,
                                        -1,
                                    );
                                    append_row_desc_field(&mut fields, "sangh_branch", 25, -1);
                                    push_pg_msg(&mut resp_buf, b'T', &fields);
                                }
                                QueryKind::InsertVehicle | QueryKind::InsertOther => {
                                    // 3 params: JSONB (3802), JSONB (3802), TEXT (25)
                                    resp_buf.extend_from_slice(&[
                                        b't', 0, 0, 0, 18, 0, 3, 0, 0, 0x0e, 0xda, 0, 0, 0x0e,
                                        0xda, 0, 0, 0, 25,
                                    ]);
                                    let mut fields = Vec::new();
                                    fields.extend_from_slice(&1i16.to_be_bytes());
                                    append_row_desc_field(&mut fields, "id", 23, 4);
                                    push_pg_msg(&mut resp_buf, b'T', &fields);
                                }
                                QueryKind::UpdateVehicle | QueryKind::UpdateOther => {
                                    // 4 params: JSONB (3802), JSONB (3802), TEXT (25), INT4 (23)
                                    resp_buf.extend_from_slice(&[
                                        b't', 0, 0, 0, 22, 0, 4, 0, 0, 0x0e, 0xda, 0, 0, 0x0e,
                                        0xda, 0, 0, 0, 25, 0, 0, 0, 23,
                                    ]);
                                    push_pg_msg(&mut resp_buf, b'n', &[]);
                                }
                            }
                        }
                    }
                    b'B' => {
                        if matches!(current_query, QueryKind::InsertVehicle) {
                            pending_insert = decode_bind_insert_params(&body);
                        }
                        resp_buf.extend_from_slice(&[b'2', 0, 0, 0, 4]);
                    }
                    b'E' => {
                        let mut guard = state_for_task.lock().await;
                        match current_query {
                            QueryKind::SelectVehicles => {
                                guard.select_calls += 1;
                                for row in &guard.rows {
                                    let mut row_buf = Vec::new();
                                    row_buf.extend_from_slice(&4i16.to_be_bytes());
                                    // col 0: id (i32)
                                    let id_val = row.id.unwrap_or_default();
                                    row_buf.extend_from_slice(&4i32.to_be_bytes());
                                    row_buf.extend_from_slice(&id_val.to_be_bytes());
                                    // col 1: inner_content (jsonb binary: 0x01 + utf8)
                                    if let Some(inner) = &row.inner_content {
                                        let json_bytes = serde_json::to_vec(inner).unwrap();
                                        let len = (1 + json_bytes.len()) as i32;
                                        row_buf.extend_from_slice(&len.to_be_bytes());
                                        row_buf.push(1);
                                        row_buf.extend_from_slice(&json_bytes);
                                    } else {
                                        row_buf.extend_from_slice(&(-1i32).to_be_bytes());
                                    }
                                    // col 2: external_content
                                    if let Some(ext) = &row.external_content {
                                        let json_bytes = serde_json::to_vec(ext).unwrap();
                                        let len = (1 + json_bytes.len()) as i32;
                                        row_buf.extend_from_slice(&len.to_be_bytes());
                                        row_buf.push(1);
                                        row_buf.extend_from_slice(&json_bytes);
                                    } else {
                                        row_buf.extend_from_slice(&(-1i32).to_be_bytes());
                                    }
                                    // col 3: sangh_branch
                                    if let Some(sb) = &row.sangh_branch {
                                        let sb_bytes = sb.as_bytes();
                                        row_buf.extend_from_slice(&(sb_bytes.len() as i32).to_be_bytes());
                                        row_buf.extend_from_slice(sb_bytes);
                                    } else {
                                        row_buf.extend_from_slice(&(-1i32).to_be_bytes());
                                    }
                                    push_pg_msg(&mut resp_buf, b'D', &row_buf);
                                }
                                let complete = format!("SELECT {}\0", guard.rows.len());
                                push_pg_msg(&mut resp_buf, b'C', complete.as_bytes());
                            }
                            QueryKind::SelectOther => {
                                push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                            }
                            QueryKind::InsertVehicle => {
                                let assigned_id = guard.next_id;
                                guard.next_id += 1;
                                let (inner_val, ext_val, sangh_branch) = pending_insert.clone();
                                let new_row = DatabaseResource {
                                    id: Some(assigned_id),
                                    resource_name: Some(VehicleResource),
                                    inner_content: inner_val,
                                    external_content: ext_val,
                                    sangh_branch,
                                };
                                guard.rows.push(new_row.clone());
                                guard.inserted.push(new_row);

                                let mut row_buf = Vec::new();
                                row_buf.extend_from_slice(&1i16.to_be_bytes());
                                row_buf.extend_from_slice(&4i32.to_be_bytes());
                                row_buf.extend_from_slice(&assigned_id.to_be_bytes());
                                push_pg_msg(&mut resp_buf, b'D', &row_buf);
                                push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                            }
                            QueryKind::InsertOther => {
                                let assigned_id = other_insert_id;
                                other_insert_id += 1;
                                let mut row_buf = Vec::new();
                                row_buf.extend_from_slice(&1i16.to_be_bytes());
                                row_buf.extend_from_slice(&4i32.to_be_bytes());
                                row_buf.extend_from_slice(&assigned_id.to_be_bytes());
                                push_pg_msg(&mut resp_buf, b'D', &row_buf);
                                push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                            }
                            QueryKind::UpdateVehicle | QueryKind::UpdateOther => {
                                push_pg_msg(&mut resp_buf, b'C', b"UPDATE 1\0");
                            }
                        }
                    }
                    b'S' => {
                        resp_buf.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                        if server_io.write_all(&resp_buf).await.is_err() {
                            break;
                        }
                        let _ = server_io.flush().await;
                        resp_buf.clear();
                    }
                    b'X' => break,
                    _ => {}
                }
            }
        });

        let (client, connection) = tokio_postgres::Config::new()
            .connect_raw(client_io, tokio_postgres::NoTls)
            .await
            .expect("mock postgres connect_raw failed");
        tokio::spawn(async move {
            let _ = connection.await;
        });

        let s_data = Arc::new(ServerData {
            db: Arc::new(crate::db::Database::new(Arc::new(client))),
            tqms_client: Arc::new(TQMSClient::new().await),
            cache: Arc::new(RwLock::new(initial_cache)),
        });

        (s_data, db_state)
    }

    #[actix_web::test]
    async fn test_tqms_vehicle_not_in_cache_or_db_creates_vehicle_resource_and_caches_it() {
        let (s_data, db_state) = create_mock_server_data_with_db(Vec::new(), Cache::new()).await;

        let tqms_payload = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [
                    {
                        "VehicleId": 777,
                        "VehicleNumber": "ना १ ज ७७७७",
                        "VehicleType": "Jeep",
                        "Owners": [{ "Name": "TQMS New Owner", "SanghBranch": "Pokhara" }],
                        "source": "tqms",
                        "is_in_billing": false,
                        "is_in_tqms": true,
                        "cache_id": null
                    }
                ]
            }
        });

        let tqms_items = extract_tqms_vehicle_items(&tqms_payload);
        assert_eq!(tqms_items.len(), 1);

        let created = ensure_tqms_vehicles_in_cache_and_db(&s_data, &tqms_items).await;
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].id, Some(9001));
        assert_eq!(created[0].resource_name, Some(VehicleResource));

        let created_inner = created[0].inner_content.as_ref().unwrap();
        assert_eq!(created_inner["VehicleId"], 777);
        assert_eq!(created_inner["VehicleNumber"], "ना १ ज ७७७७");
        assert!(created_inner.get("source").is_none());
        assert!(created_inner.get("is_in_billing").is_none());

        // DB received exactly one INSERT with clean vehicle JSON
        {
            let guard = db_state.lock().await;
            assert_eq!(guard.inserted.len(), 1);
            assert_eq!(guard.inserted[0].id, Some(9001));
            assert_eq!(guard.inserted[0].inner_content.as_ref().unwrap()["VehicleId"], 777);
        }

        // Cache now holds the newly created VehicleResource under id 9001
        let cached = s_data
            .cache
            .read()
            .await
            .read(VehicleResource, 9001)
            .expect("newly created TQMS vehicle must be stored in cache");
        assert_eq!(cached.inner_content.as_ref().unwrap()["VehicleId"], 777);

        // Merging search results afterwards reflects it as in billing too
        let params = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("ना १ ज ७७७७".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };
        crate::views::ensure_reports_fresh_if_needed(&s_data).await;
    let cache = s_data.cache.read().await;
        let merged = merge_and_annotate_vehicle_results(&cache, &params, Ok(tqms_payload)).unwrap();
        assert!(merged.pointer("/Data/Data").is_none());
        assert_eq!(merged.pointer("/Data/cache_results/0/cache_id").unwrap(), 9001);
        assert_eq!(merged.pointer("/Data/tqms_results/0/is_in_billing").unwrap(), true);
    }

    #[actix_web::test]
    async fn test_tqms_vehicle_already_in_cache_is_not_created_in_db() {
        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            101,
            make_cached_vehicle(101, 36017, "LU-548-GA-0001", "Existing By Id"),
        );
        cache.write(
            VehicleResource,
            102,
            make_cached_vehicle(102, 44444, "BA-01-PA-2222", "Existing By Num"),
        );

        let (s_data, db_state) = create_mock_server_data_with_db(Vec::new(), cache).await;

        let tqms_items = vec![
            // Same VehicleId 36017 even though plate changed
            json!({ "VehicleId": 36017, "VehicleNumber": "LU-548-GA-9999" }),
            // Same normalized VehicleNumber with omitted VehicleId matches cached 102
            json!({ "VehicleNumber": "ba 01 pa 2222" }),
            // Item 9: Same plate with a DIFFERENT non-empty VehicleId (88888 != 44444) creates a separate vehicle
            json!({ "VehicleId": 88888, "VehicleNumber": "ba 01 pa 2222" }),
        ];

        let created = ensure_tqms_vehicles_in_cache_and_db(&s_data, &tqms_items).await;
        assert_eq!(created.len(), 1);
        assert_eq!(
            created[0].inner_content.as_ref().unwrap()["VehicleId"],
            json!(88888)
        );

        let guard = db_state.lock().await;
        assert_eq!(guard.inserted.len(), 1);
    }

    #[actix_web::test]
    async fn test_tqms_vehicle_missing_from_cache_but_present_in_db_syncs_cache_without_duplicating_db() {
        let existing_db_vehicle =
            make_cached_vehicle(555, 5050, "NA-04-KHA-5050", "Only In DB Initially");

        let (s_data, db_state) =
            create_mock_server_data_with_db(vec![existing_db_vehicle], Cache::new()).await;

        let tqms_items = vec![
            // Already in DB (by VehicleId / VehicleNumber)
            json!({ "VehicleId": 5050, "VehicleNumber": "NA-04-KHA-5050" }),
            // Brand new TQMS-only vehicle (not in cache or DB)
            json!({ "VehicleId": 6060, "VehicleNumber": "GA-02-CHA-6060" }),
            // Duplicate of the brand new vehicle inside same TQMS batch -> should only insert once
            json!({ "VehicleId": 6060, "VehicleNumber": "GA-02-CHA-6060" }),
        ];

        let created = ensure_tqms_vehicles_in_cache_and_db(&s_data, &tqms_items).await;
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].id, Some(9001));
        assert_eq!(created[0].inner_content.as_ref().unwrap()["VehicleId"], 6060);

        {
            let guard = db_state.lock().await;
            assert_eq!(guard.select_calls, 1);
            assert_eq!(guard.inserted.len(), 1, "must not duplicate DB vehicle or intra-batch vehicle");
        }

        crate::views::ensure_reports_fresh_if_needed(&s_data).await;
    let cache = s_data.cache.read().await;
        assert!(
            cache.read(VehicleResource, 555).is_some(),
            "existing DB vehicle should be warmed into cache"
        );
        assert!(
            cache.read(VehicleResource, 9001).is_some(),
            "newly created TQMS vehicle should be stored in cache"
        );
    }

    #[test]
    fn test_extract_tqms_vehicle_items_handles_search_details_and_non_vehicle_payloads() {
        let search_payload = json!({
            "Code": 200,
            "Data": {
                "Data": [
                    { "VehicleId": 1, "VehicleNumber": "BA-01-PA-0001" },
                    { "NotAVehicle": true }
                ]
            }
        });
        assert_eq!(extract_tqms_vehicle_items(&search_payload).len(), 1);

        let details_payload = json!({
            "Code": 200,
            "Data": {
                "VehicleId": 2,
                "VehicleNumber": "BA-02-PA-0002",
                "Owners": [{ "Name": "Test Owner" }]
            }
        });
        let detail_items = extract_tqms_vehicle_items(&details_payload);
        assert_eq!(detail_items.len(), 1);
        assert_eq!(detail_items[0]["VehicleId"], 2);

        let non_vehicle_payload = json!({
            "Code": 200,
            "Data": { "IsValid": true }
        });
        assert!(extract_tqms_vehicle_items(&non_vehicle_payload).is_empty());
    }

    async fn spawn_mock_tqms_server(
        pages: HashMap<u32, (u16, Value)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock tqms tcp listener");
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let pages = Arc::new(pages);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let pages = Arc::clone(&pages);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let Ok(n) = socket.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_str.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("");
                    let page_num = path
                        .split('?')
                        .nth(1)
                        .and_then(|qs| {
                            qs.split('&').find_map(|kv| {
                                let mut it = kv.splitn(2, '=');
                                if it.next() == Some("page") {
                                    it.next().and_then(|v| v.parse::<u32>().ok())
                                } else {
                                    None
                                }
                            })
                        })
                        .unwrap_or(1);

                    let (status, body_val) = pages.get(&page_num).cloned().unwrap_or_else(|| {
                        (
                            404,
                            json!({ "Code": 404, "Message": "Page not found" }),
                        )
                    });
                    let body = serde_json::to_string(&body_val).unwrap();
                    let status_text = if status == 200 {
                        "200 OK"
                    } else if status == 500 {
                        "500 Internal Server Error"
                    } else {
                        "404 Not Found"
                    };
                    let raw_resp = format!(
                        "HTTP/1.1 {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(raw_resp.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });

        (base_url, handle)
    }

    async fn create_stream_sync_server_data(
        initial_state: crate::access::test_helpers::MockDbState,
        tqms_base_url: String,
    ) -> (
        web::Data<Arc<ServerData>>,
        Arc<tokio::sync::Mutex<crate::access::test_helpers::MockDbState>>,
    ) {
        let (base_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(initial_state).await;
        let combined = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                tqms_base_url,
                "mock-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));
        (combined, db_state)
    }

    fn assert_streaming_headers(
        headers: &actix_web::http::header::HeaderMap,
        expected_content_type: &str,
        expected_format: &str,
        expected_batch_size: &str,
        expected_concurrency: &str,
        expected_total_items: &str,
        expected_total_pages: &str,
    ) {
        let get_str = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        assert_eq!(get_str("content-type").as_deref(), Some(expected_content_type));
        assert_eq!(
            get_str("cache-control").as_deref(),
            Some("no-cache, no-store, no-transform, must-revalidate")
        );
        assert_eq!(get_str("pragma").as_deref(), Some("no-cache"));
        assert_eq!(get_str("expires").as_deref(), Some("0"));
        assert_eq!(get_str("connection").as_deref(), Some("keep-alive"));
        assert_eq!(get_str("content-encoding").as_deref(), Some("identity"));
        assert_eq!(get_str("vary").as_deref(), Some("Accept"));
        assert_eq!(get_str("x-accel-buffering").as_deref(), Some("no"));
        assert_eq!(get_str("x-content-type-options").as_deref(), Some("nosniff"));
        assert_eq!(get_str("surrogate-control").as_deref(), Some("no-store"));
        assert_eq!(get_str("x-stream-format").as_deref(), Some(expected_format));
        assert_eq!(get_str("x-batch-size").as_deref(), Some(expected_batch_size));
        assert_eq!(get_str("x-concurrency").as_deref(), Some(expected_concurrency));
        assert_eq!(get_str("x-total-items").as_deref(), Some(expected_total_items));
        assert_eq!(get_str("x-total-pages").as_deref(), Some(expected_total_pages));
    }

    #[actix_web::test]
    async fn test_stream_sync_rejects_zero_batch_size_or_concurrency() {
        let (s_data, _) = create_stream_sync_server_data(
            crate::access::test_helpers::MockDbState::default(),
            "http://127.0.0.1:1".to_string(),
        )
        .await;
        let req = actix_web::test::TestRequest::default().to_http_request();

        let resp_zero_batch =
            stream_sync_vehicles_tqms(req.clone(), web::Path::from((0, 4)), s_data.clone()).await;
        assert_eq!(resp_zero_batch.status(), actix_web::http::StatusCode::BAD_REQUEST);

        let resp_zero_conc =
            stream_sync_vehicles_tqms(req, web::Path::from((10, 0)), s_data).await;
        assert_eq!(resp_zero_conc.status(), actix_web::http::StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_stream_sync_streams_ndjson_batches_creates_updates_skips_and_deduplicates() {
        let unchanged_vehicle = json!({
            "VehicleId": 1001,
            "VehicleNumber": "NA-01-KHA-1001",
            "NormalizedVehicleNumber": "NA01KHA1001",
            "VehicleType": "Truck",
            "Owners": [{ "Name": "Unchanged Owner" }]
        });
        let existing_outdated_vehicle = json!({
            "VehicleId": 1002,
            "VehicleNumber": "NA-01-KHA-1002",
            "NormalizedVehicleNumber": "NA01KHA1002",
            "VehicleType": "Old Type",
            "Owners": [{ "Name": "Old Owner" }],
            "metadata": { "blacklisted": true }
        });
        let fresh_updated_vehicle_1002 = json!({
            "VehicleId": 1002,
            "VehicleNumber": "NA-01-KHA-1002",
            "NormalizedVehicleNumber": "NA01KHA1002",
            "VehicleType": "New Type",
            "Owners": [{ "Name": "Updated Owner" }]
        });
        let new_vehicle_1003 = json!({
            "VehicleId": 1003,
            "VehicleNumber": "NA-01-KHA-1003",
            "NormalizedVehicleNumber": "NA01KHA1003",
            "VehicleType": "Tipper",
            "Owners": [{ "Name": "New Owner 3" }]
        });
        let new_vehicle_1004 = json!({
            "VehicleId": 1004,
            "VehicleNumber": "NA-01-KHA-1004",
            "NormalizedVehicleNumber": "NA01KHA1004",
            "VehicleType": "Mini Truck",
            "Owners": [{ "Name": "New Owner 4" }]
        });
        let new_vehicle_1005 = json!({
            "VehicleId": 1005,
            "VehicleNumber": "NA-01-KHA-1005",
            "NormalizedVehicleNumber": "NA01KHA1005",
            "VehicleType": "Trailer",
            "Owners": [{ "Name": "New Owner 5" }]
        });

        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            VehicleResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(VehicleResource),
                inner_content: Some(unchanged_vehicle.clone()),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            VehicleResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(VehicleResource),
                inner_content: Some(existing_outdated_vehicle),
                external_content: Some(json!({ "createdTime": "2026-01-01T00:00:00Z" })),
                sangh_branch: None,
            },
        );

        let mut pages = HashMap::new();
        pages.insert(
            1,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [unchanged_vehicle, fresh_updated_vehicle_1002],
                        "Paging": { "Page": 1, "PageSize": 2, "TotalItems": 6, "TotalPages": 3 }
                    }
                }),
            ),
        );
        pages.insert(
            2,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [new_vehicle_1003.clone(), new_vehicle_1004],
                        "Paging": { "Page": 2, "PageSize": 2, "TotalItems": 6, "TotalPages": 3 }
                    }
                }),
            ),
        );
        // Page 3 includes duplicate 1003 plus new 1005
        pages.insert(
            3,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [new_vehicle_1003, new_vehicle_1005],
                        "Paging": { "Page": 3, "PageSize": 2, "TotalItems": 6, "TotalPages": 3 }
                    }
                }),
            ),
        );

        let (tqms_url, server_handle) = spawn_mock_tqms_server(pages).await;
        let (s_data, db_state) = create_stream_sync_server_data(state, tqms_url).await;

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(s_data.clone())
                .route(
                    "/api/v1/tqms/stream_sync/{batch_size}/{concurrency}",
                    web::get().to(stream_sync_vehicles_tqms),
                ),
        )
        .await;

        let req = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2")
            .insert_header((header::ACCEPT, "application/x-ndjson"))
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        assert_streaming_headers(
            resp.headers(),
            "application/x-ndjson; charset=utf-8",
            "ndjson",
            "2",
            "2",
            "6",
            "3",
        );

        let body_bytes = actix_web::test::read_body(resp).await;
        server_handle.abort();

        let body_text = String::from_utf8(body_bytes.to_vec()).expect("valid utf8 ndjson");
        let events: Vec<Value> = body_text
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("valid json line"))
            .collect();

        assert_eq!(events.first().unwrap()["event"], "started");
        assert_eq!(events.last().unwrap()["event"], "completed");

        let batch_events: Vec<&Value> = events
            .iter()
            .filter(|e| e["event"] == "batch")
            .collect();
        assert!(!batch_events.is_empty());

        let completed = events.last().unwrap();
        assert_eq!(completed["success"], true);
        assert_eq!(completed["totalPages"], 3);
        assert_eq!(completed["pagesCompleted"], 3);
        assert_eq!(completed["totalFetched"], 6);
        assert_eq!(completed["totalCreated"], 3);
        assert_eq!(completed["totalUpdated"], 1);
        assert_eq!(completed["totalSkipped"], 1);
        assert_eq!(completed["duplicatesFiltered"], 1);
        assert_eq!(completed["totalFailed"], 0);
        assert_eq!(completed["failedPages"], json!([]));

        {
            let guard = db_state.lock().await;
            let db_rows = guard.tables.get("vehicleresource").unwrap();
            assert_eq!(db_rows.len(), 5, "should store exactly 5 unique vehicles");

            let updated_1002 = db_rows.iter().find(|r| r.id == Some(2)).unwrap();
            let u_inner = updated_1002.inner_content.as_ref().unwrap();
            assert_eq!(u_inner["VehicleType"], "New Type");
            assert_eq!(u_inner["metadata"]["blacklisted"], true);
        }

        crate::views::ensure_reports_fresh_if_needed(&s_data).await;
    let cache = s_data.cache.read().await;
        let cached_all = cache.read_all(VehicleResource).unwrap();
        assert_eq!(cached_all.len(), 5);
    }

    #[actix_web::test]
    async fn test_stream_sync_handles_page_failure_gracefully_and_streams_remaining_pages() {
        let mut pages = HashMap::new();
        pages.insert(
            1,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [{ "VehicleId": 2001, "VehicleNumber": "BA-01-PA-2001" }],
                        "Paging": { "Page": 1, "PageSize": 1, "TotalItems": 3, "TotalPages": 3 }
                    }
                }),
            ),
        );
        pages.insert(2, (500, json!({ "Code": 500, "Message": "TQMS error" })));
        pages.insert(
            3,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [{ "VehicleId": 2003, "VehicleNumber": "BA-01-PA-2003" }],
                        "Paging": { "Page": 3, "PageSize": 1, "TotalItems": 3, "TotalPages": 3 }
                    }
                }),
            ),
        );

        let (tqms_url, server_handle) = spawn_mock_tqms_server(pages).await;
        let (s_data, db_state) = create_stream_sync_server_data(
            crate::access::test_helpers::MockDbState::default(),
            tqms_url,
        )
        .await;

        let resp = stream_sync_vehicles_tqms_with_retry(
            1,
            2,
            StreamSyncFormat::Ndjson,
            s_data.get_ref().clone(),
            2,
            0,
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);

        let body_bytes = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        server_handle.abort();

        let body_text = String::from_utf8(body_bytes.to_vec()).unwrap();
        let events: Vec<Value> = body_text
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect();

        assert!(events
            .iter()
            .any(|e| e["event"] == "page_error" && e["page"] == 2));

        let completed = events.last().unwrap();
        assert_eq!(completed["event"], "completed");
        assert_eq!(completed["success"], false);
        assert_eq!(completed["totalCreated"], 2);
        assert_eq!(completed["pagesCompleted"], 2);
        assert_eq!(completed["failedPages"], json!([2]));

        let guard = db_state.lock().await;
        assert_eq!(guard.tables.get("vehicleresource").unwrap().len(), 2);
    }

    #[actix_web::test]
    async fn test_stream_sync_returns_502_when_initial_tqms_page_fails() {
        let mut pages = HashMap::new();
        pages.insert(1, (500, json!({ "Code": 500, "Message": "Down" })));

        let (tqms_url, server_handle) = spawn_mock_tqms_server(pages).await;
        let (s_data, _) = create_stream_sync_server_data(
            crate::access::test_helpers::MockDbState::default(),
            tqms_url,
        )
        .await;

        let resp = stream_sync_vehicles_tqms_with_retry(
            10,
            2,
            StreamSyncFormat::Sse,
            s_data.get_ref().clone(),
            1,
            0,
        )
        .await;
        server_handle.abort();

        assert_eq!(resp.status(), actix_web::http::StatusCode::BAD_GATEWAY);
    }

    #[actix_web::test]
    async fn test_stream_sync_defaults_to_sse_with_proper_streaming_headers_and_framing() {
        // 1. Format negotiation checks
        let req_default = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2")
            .to_http_request();
        assert_eq!(StreamSyncFormat::from_request(&req_default), StreamSyncFormat::Sse);

        let req_accept_sse = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2")
            .insert_header((header::ACCEPT, "text/event-stream"))
            .to_http_request();
        assert_eq!(StreamSyncFormat::from_request(&req_accept_sse), StreamSyncFormat::Sse);

        let req_accept_ndjson = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2")
            .insert_header((header::ACCEPT, "application/x-ndjson"))
            .to_http_request();
        assert_eq!(
            StreamSyncFormat::from_request(&req_accept_ndjson),
            StreamSyncFormat::Ndjson
        );

        let req_accept_both = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2")
            .insert_header((header::ACCEPT, "text/event-stream, application/x-ndjson"))
            .to_http_request();
        assert_eq!(StreamSyncFormat::from_request(&req_accept_both), StreamSyncFormat::Sse);

        let req_query_ndjson = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2?format=ndjson")
            .insert_header((header::ACCEPT, "text/event-stream"))
            .to_http_request();
        assert_eq!(
            StreamSyncFormat::from_request(&req_query_ndjson),
            StreamSyncFormat::Ndjson
        );

        let req_query_sse = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2?format=sse")
            .insert_header((header::ACCEPT, "application/x-ndjson"))
            .to_http_request();
        assert_eq!(StreamSyncFormat::from_request(&req_query_sse), StreamSyncFormat::Sse);

        // 2. End-to-end SSE response headers & frame parsing with no Accept header
        let v1 = json!({
            "VehicleId": 3001,
            "VehicleNumber": "BA-01-PA-3001",
            "NormalizedVehicleNumber": "BA01PA3001",
            "VehicleType": "Truck",
            "Owners": [{ "Name": "SSE Owner 1" }]
        });
        let v2 = json!({
            "VehicleId": 3002,
            "VehicleNumber": "BA-01-PA-3002",
            "NormalizedVehicleNumber": "BA01PA3002",
            "VehicleType": "Tipper",
            "Owners": [{ "Name": "SSE Owner 2" }]
        });
        let mut pages = HashMap::new();
        pages.insert(
            1,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [v1, v2],
                        "Paging": { "Page": 1, "PageSize": 2, "TotalItems": 2, "TotalPages": 1 }
                    }
                }),
            ),
        );

        let (tqms_url, server_handle) = spawn_mock_tqms_server(pages).await;
        let (s_data, db_state) = create_stream_sync_server_data(
            crate::access::test_helpers::MockDbState::default(),
            tqms_url,
        )
        .await;

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(s_data)
                .route(
                    "/api/v1/tqms/stream_sync/{batch_size}/{concurrency}",
                    web::get().to(stream_sync_vehicles_tqms),
                ),
        )
        .await;

        let resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/api/v1/tqms/stream_sync/2/2")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        assert_streaming_headers(
            resp.headers(),
            "text/event-stream; charset=utf-8",
            "sse",
            "2",
            "2",
            "2",
            "1",
        );

        let body_bytes = actix_web::test::read_body(resp).await;
        server_handle.abort();

        let body_text = String::from_utf8(body_bytes.to_vec()).expect("valid utf8 sse");
        let raw_frames: Vec<&str> = body_text
            .split("\n\n")
            .filter(|f| !f.trim().is_empty())
            .collect();
        assert_eq!(raw_frames.len(), 3, "expected started, batch, completed SSE frames");

        let mut parsed_frames: Vec<(u64, String, Value)> = Vec::new();
        for frame in raw_frames {
            let mut id_val: Option<u64> = None;
            let mut event_val: Option<String> = None;
            let mut data_val: Option<Value> = None;
            for line in frame.lines() {
                if let Some(rest) = line.strip_prefix("id:") {
                    id_val = rest.trim().parse::<u64>().ok();
                } else if let Some(rest) = line.strip_prefix("event:") {
                    event_val = Some(rest.trim().to_string());
                } else if let Some(rest) = line.strip_prefix("data:") {
                    data_val = Some(serde_json::from_str(rest.trim()).expect("valid sse json data"));
                }
            }
            parsed_frames.push((
                id_val.expect("sse frame missing id"),
                event_val.expect("sse frame missing event"),
                data_val.expect("sse frame missing data"),
            ));
        }

        assert_eq!(parsed_frames[0].0, 1);
        assert_eq!(parsed_frames[0].1, "started");
        assert_eq!(parsed_frames[0].2["event"], "started");
        assert_eq!(parsed_frames[0].2["totalItems"], 2);

        assert_eq!(parsed_frames[1].0, 2);
        assert_eq!(parsed_frames[1].1, "batch");
        assert_eq!(parsed_frames[1].2["event"], "batch");
        assert_eq!(parsed_frames[1].2["created"], 2);

        assert_eq!(parsed_frames[2].0, 3);
        assert_eq!(parsed_frames[2].1, "completed");
        assert_eq!(parsed_frames[2].2["event"], "completed");
        assert_eq!(parsed_frames[2].2["totalCreated"], 2);

        let guard = db_state.lock().await;
        assert_eq!(guard.tables.get("vehicleresource").unwrap().len(), 2);
    }

    #[test]
    fn test_tqms_search_broadens_by_canonical_vehicle_number_and_history_without_mutating_data() {
        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            7001,
            make_cached_vehicle(7001, 41523, "Province-4-15-23-KHA-5555", "Gandaki Owner"),
        );
        cache.write(
            VehicleResource,
            7002,
            make_cached_vehicle(7002, 30123, "Province-3-01-23-KHA-5555", "Bagmati Owner"),
        );

        let before = json!({
            "VehicleId": 30123,
            "VehicleNumber": "BA-23-KHA-5555",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Bagmati Owner" }]
        });
        let after = json!({
            "VehicleId": 30123,
            "VehicleNumber": "Province-3-01-23-KHA-5555",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Bagmati Owner" }]
        });
        let mut chain =
            crate::vehicle_history::VehicleHistoryChain::new("VHIST-TQMS-7002".to_string());
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::Create,
            Some(7002),
            None,
            Some(&before),
            None,
            None,
        );
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(7002),
            Some(&before),
            Some(&after),
            None,
            None,
        );
        cache.write(
            crate::resource::ResourceName::VehicleHistoryResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(crate::resource::ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Canonical alias query finds cached "Province-4-15-23-KHA-5555" and cross-matches TQMS alias
        let params_alias = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("Ga Pra 15-23-KHA-5555".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };
        let tqms_response = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [{
                    "VehicleId": 41523,
                    "VehicleNumber": "P4-15-23-KHA-5555",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Gandaki Owner" }]
                }],
                "Paging": { "Page": 1, "TotalItems": 1 }
            }
        });
        let merged = merge_and_annotate_vehicle_results(&cache, &params_alias, Ok(tqms_response))
            .expect("expected merged alias search");
        let cache_items = merged.pointer("/Data/cache_results").and_then(Value::as_array).unwrap();
        let tqms_items = merged.pointer("/Data/tqms_results").and_then(Value::as_array).unwrap();
        assert_eq!(cache_items.len(), 1);
        assert_eq!(cache_items[0]["cache_id"], 7001);
        assert_eq!(cache_items[0]["VehicleNumber"], "Province-4-15-23-KHA-5555");
        assert_eq!(cache_items[0]["is_in_tqms"], true);
        assert_eq!(tqms_items.len(), 1);
        assert_eq!(tqms_items[0]["is_in_billing"], true);

        // 2. Historical plate query finds vehicle 7002 via VehicleHistoryResource, respecting non-number filters
        let params_hist = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("BA-23-KHA-5555".to_string()),
            owner_name: Some("Bagmati".to_string()),
            sangh_branch: None,
            status: Some(Status::ACTIVE),
        };
        let merged_hist = merge_and_annotate_vehicle_results(
            &cache,
            &params_hist,
            Err(anyhow::anyhow!("TQMS offline")),
        )
        .expect("historical plate match should succeed");
        let hist_hits = merged_hist
            .pointer("/Data/cache_results")
            .and_then(Value::as_array)
            .unwrap();
        assert_eq!(hist_hits.len(), 1);
        assert_eq!(hist_hits[0]["cache_id"], 7002);
        assert_eq!(hist_hits[0]["VehicleNumber"], "Province-3-01-23-KHA-5555");

        // 3. Non-matching non-number filter still filters out historical hit
        let params_wrong_owner = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("BA-23-KHA-5555".to_string()),
            owner_name: Some("Someone Else".to_string()),
            sangh_branch: None,
            status: None,
        };
        assert!(merge_and_annotate_vehicle_results(
            &cache,
            &params_wrong_owner,
            Err(anyhow::anyhow!("TQMS offline")),
        )
        .is_err());
    }

    #[actix_web::test]
    async fn test_get_vehicle_documents_route_fetches_from_tqms() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS listener");
        let addr = listener.local_addr().unwrap();

        let expected_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": [
                { "DocumentType": "BlueBook", "DocumentUrl": "https://tqms.example/doc/1.pdf" }
            ]
        });
        let expected_body_str = expected_body.to_string();

        let server_task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept request");
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.expect("read request");
            let req_text = String::from_utf8_lossy(&buf[..n]).to_string();

            assert!(
                req_text.starts_with("GET /api/v1/cts/vehicle/NA-5-KHA-1234/documents "),
                "unexpected request line: {req_text}"
            );
            assert!(
                req_text.contains("authorization: Bearer test-tqms-token")
                    || req_text.contains("Authorization: Bearer test-tqms-token"),
                "missing bearer token in request: {req_text}"
            );

            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                expected_body_str.len(),
                expected_body_str
            );
            socket
                .write_all(response.as_bytes())
                .await
                .expect("write response");
        });

        let (base_data, _db_state) = create_mock_server_data_with_state(MockDbState::default()).await;
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state)
                .service(
                    web::scope("/api/v1/tqms").route(
                        "/vehicle_documents/{vehicle_number}",
                        web::get().to(get_vehicle_documents),
                    ),
                ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/api/v1/tqms/vehicle_documents/NA-5-KHA-1234")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body, expected_body);

        server_task.await.expect("mock TQMS server finished");
    }

    #[actix_web::test]
    async fn test_merge_and_annotate_normalizes_nepali_digits_in_request_only() {
        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            101,
            make_cached_vehicle(101, 36048, "LU-548-GA-6236", "Ram Prasad"),
        );
        cache.write(
            VehicleResource,
            102,
            make_cached_vehicle(102, 41523, "Province-4-15-23-KHA-5555", "Gandaki Owner"),
        );
        cache.write(
            VehicleResource,
            103,
            make_cached_vehicle(103, 30123, "Province-3-01-23-KHA-5555", "Bagmati Owner"),
        );
        // Stored with Nepali digits — must NOT match ASCII request digits
        cache.write(
            VehicleResource,
            104,
            make_cached_vehicle(104, 99991, "BA-०१-PA-९९९९", "Stored Nepali"),
        );

        let before = json!({ "VehicleId": "30123", "VehicleNumber": "BA-23-KHA-5555" });
        let after = json!({ "VehicleId": "30123", "VehicleNumber": "Province-3-01-23-KHA-5555" });
        let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-NP-1".to_string());
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::Create,
            Some(103),
            None,
            Some(&before),
            None,
            None,
        );
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(103),
            Some(&before),
            Some(&after),
            None,
            None,
        );
        cache.write(
            crate::resource::ResourceName::VehicleHistoryResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(crate::resource::ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        for (query, expected_cache_id) in [
            ("LU-५४८-GA-६२३६", 101),
            ("६२३६", 101),
            ("३६०४८", 101),
            ("Ga Pra १५-२३-KHA-५५५५", 102),
            ("BA-२३-KHA-५५५५", 103),
        ] {
            let params = VehicleSearchParameters {
                page: Some(1),
                page_size: Some(20),
                vehicle_number: Some(query.to_string()),
                owner_name: None,
                sangh_branch: None,
                status: None,
            };
            let merged = merge_and_annotate_vehicle_results(
                &cache,
                &params,
                Err(anyhow::anyhow!("TQMS offline")),
            )
            .unwrap_or_else(|e| panic!("expected hit for query {query}: {e:?}"));
            let hits = merged
                .pointer("/Data/cache_results")
                .and_then(Value::as_array)
                .unwrap();
            assert_eq!(hits.len(), 1, "expected 1 hit for {query}");
            assert_eq!(hits[0]["cache_id"], expected_cache_id);
        }

        // Item 7: narayani-plate now canonicalizes Devanagari digits/letters, so ASCII query matches stored Devanagari plate.
        let ascii_for_nepali_stored = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("BA-01-PA-9999".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };
        let nepali_merged = merge_and_annotate_vehicle_results(
            &cache,
            &ascii_for_nepali_stored,
            Err(anyhow::anyhow!("TQMS offline")),
        )
        .expect("Item 7 Devanagari stored plate should match ASCII query");
        assert_eq!(
            nepali_merged
                .pointer("/Data/cache_results")
                .and_then(Value::as_array)
                .unwrap()
                .len(),
            1
        );
    }

    #[actix_web::test]
    async fn test_tqms_routes_normalize_nepali_digits_in_request_only() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS listener");
        let addr = listener.local_addr().unwrap();

        let search_body = json!({ "Code": 200, "Message": "Success", "Data": { "Data": [] } }).to_string();
        let ok_body = json!({ "Code": 200, "Message": "Success", "Data": {} }).to_string();

        let server_task = tokio::spawn(async move {
            let mut recorded_lines = Vec::new();
            for idx in 0..4 {
                let (mut socket, _) = listener.accept().await.expect("accept request");
                let mut buf = vec![0u8; 4096];
                let n = socket.read(&mut buf).await.expect("read request");
                let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
                let first_line = req_text.lines().next().unwrap_or("").to_string();
                recorded_lines.push(first_line);

                let body = if idx == 0 { &search_body } else { &ok_body };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                socket
                    .write_all(response.as_bytes())
                    .await
                    .expect("write response");
            }
            recorded_lines
        });

        let (base_data, _db_state) = create_mock_server_data_with_state(MockDbState::default()).await;
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state)
                .service(
                    web::scope("/api/v1/tqms")
                        .route("/search", web::post().to(search_vehicles))
                        .route("/validate/{vehicle_number}", web::get().to(validate_vehicle))
                        .route("/vehicle_details/{vehicle_number}", web::get().to(get_vehicle_details))
                        .route("/vehicle_documents/{vehicle_number}", web::get().to(get_vehicle_documents)),
                ),
        )
        .await;

        let encoded = "NA-%E0%A5%AB-KHA-%E0%A5%A7%E0%A5%A8%E0%A5%A9%E0%A5%AA";

        let search_req = test::TestRequest::post()
            .uri("/api/v1/tqms/search")
            .set_json(json!({ "vehicle_number": "NA-५-KHA-१२३४" }))
            .to_request();
        let search_resp = test::call_service(&app, search_req).await;
        assert_eq!(search_resp.status(), StatusCode::OK);

        let validate_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tqms/validate/{encoded}"))
            .to_request();
        let validate_resp = test::call_service(&app, validate_req).await;
        assert_eq!(validate_resp.status(), StatusCode::OK);

        let details_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tqms/vehicle_details/{encoded}"))
            .to_request();
        let details_resp = test::call_service(&app, details_req).await;
        assert_eq!(details_resp.status(), StatusCode::OK);

        let docs_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tqms/vehicle_documents/{encoded}"))
            .to_request();
        let docs_resp = test::call_service(&app, docs_req).await;
        assert_eq!(docs_resp.status(), StatusCode::OK);

        let lines = server_task.await.expect("mock TQMS server finished");
        assert!(
            lines[0].contains("vehicleNumber=NA-5-KHA-1234"),
            "unexpected search request line: {}",
            lines[0]
        );
        assert!(
            lines[1].starts_with("GET /api/v1/cts/vehicle/NA-5-KHA-1234/validate "),
            "unexpected validate request line: {}",
            lines[1]
        );
        assert!(
            lines[2].starts_with("GET /api/v1/cts/vehicle/NA-5-KHA-1234 "),
            "unexpected details request line: {}",
            lines[2]
        );
        assert!(
            lines[3].starts_with("GET /api/v1/cts/vehicle/NA-5-KHA-1234/documents "),
            "unexpected documents request line: {}",
            lines[3]
        );
    }

    #[actix_web::test]
    async fn test_stream_sync_sets_and_repairs_vehicle_sangh_branch_from_owners() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        // Existing misconfigured vehicle (id=2029): top-level sanghBranch != Owners[0].SanghBranch
        state.seed(
            VehicleResource,
            DatabaseResource {
                id: Some(2029),
                resource_name: Some(VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 29024,
                    "VehicleNumber": "RA-15-GHA-1899",
                    "NormalizedVehicleNumber": "RA-15-GHA-1899",
                    "VehicleType": "5 pangree",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{
                        "Name": "Rose  ggggg",
                        "OwnerId": 13004,
                        "SanghBranch": " One Truck Sthaniya"
                    }]
                })),
                external_content: Some(json!({ "createdTime": "2026-01-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let mut pages = HashMap::new();
        pages.insert(
            1,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [
                            {
                                "VehicleId": 29024,
                                "VehicleNumber": "RA-15-GHA-1899",
                                "NormalizedVehicleNumber": "RA-15-GHA-1899",
                                "VehicleType": "5 pangree",
                                "Owners": [{
                                    "Name": "Rose  ggggg",
                                    "OwnerId": 13004,
                                    "SanghBranch": " One Truck Sthaniya"
                                }]
                            },
                            {
                                "VehicleId": 29025,
                                "VehicleNumber": "RA-15-GHA-1900",
                                "NormalizedVehicleNumber": "RA-15-GHA-1900",
                                "VehicleType": "Truck",
                                "sanghBranch": "Wrong Branch",
                                "Owners": [{
                                    "Name": "Owner Two",
                                    "OwnerId": 13005,
                                    "SanghBranch": "  Lumbini Branch "
                                }]
                            }
                        ],
                        "Paging": { "Page": 1, "PageSize": 100, "TotalItems": 2, "TotalPages": 1 }
                    }
                }),
            ),
        );
        let (tqms_url, server_handle) = spawn_mock_tqms_server(pages).await;
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        let custom_s_data = web::Data::new(Arc::new(ServerData {
            db: s_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                tqms_url,
                "test-tqms-token".to_string(),
            )),
            cache: s_data.cache.clone(),
        }));

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(custom_s_data)
                .route(
                    "/api/v1/tqms/stream_sync/{batch_size}/{concurrency}",
                    web::get().to(stream_sync_vehicles_tqms),
                ),
        )
        .await;

        let req = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/10/2?format=ndjson")
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let _ = actix_web::test::read_body(resp).await;
        server_handle.abort();

        let guard = db_state.lock().await;
        let table = guard.tables.get("vehicleresource").unwrap();
        let existing = table.iter().find(|r| r.id == Some(2029)).unwrap();
        assert_eq!(existing.sangh_branch.as_deref(), Some("One Truck Sthaniya"));
        assert_eq!(
            existing.inner_content.as_ref().unwrap()["sanghBranch"],
            json!("One Truck Sthaniya")
        );

        let created = table
            .iter()
            .find(|r| {
                r.inner_content
                    .as_ref()
                    .and_then(|v| v.get("VehicleId"))
                    .and_then(Value::as_i64)
                    == Some(29025)
            })
            .unwrap();
        assert_eq!(created.sangh_branch.as_deref(), Some("Lumbini Branch"));
        assert_eq!(
            created.inner_content.as_ref().unwrap()["sanghBranch"],
            json!("Lumbini Branch")
        );
    }

    #[actix_web::test]
    async fn test_stream_sync_splits_multi_sangh_vehicle_into_copy_per_branch() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        // Existing single multi-branch vehicle row that should be updated for 1st branch and cloned for 2nd branch
        state.seed(
            VehicleResource,
            DatabaseResource {
                id: Some(3001),
                resource_name: Some(VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 39001,
                    "VehicleNumber": "NA-02-KHA-4455",
                    "NormalizedVehicleNumber": "NA02KHA4455",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya, One Truck Sthaniya",
                    "Owners": [{
                        "Name": "Multi Branch Owner",
                        "OwnerId": 555,
                        "SanghBranch": "Loadboard sthaniya,  One Truck Sthaniya "
                    }]
                })),
                external_content: Some(json!({ "createdTime": "2026-01-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya, One Truck Sthaniya".to_string()),
            },
        );

        let mut pages = HashMap::new();
        pages.insert(
            1,
            (
                200,
                json!({
                    "Code": 200,
                    "Message": "Success",
                    "Data": {
                        "Data": [{
                            "VehicleId": 39001,
                            "VehicleNumber": "NA-02-KHA-4455",
                            "NormalizedVehicleNumber": "NA02KHA4455",
                            "VehicleType": "Truck",
                            "Owners": [{
                                "Name": "Multi Branch Owner",
                                "OwnerId": 555,
                                "SanghBranch": "Loadboard sthaniya,  One Truck Sthaniya "
                            }]
                        }],
                        "Paging": { "Page": 1, "PageSize": 100, "TotalItems": 1, "TotalPages": 1 }
                    }
                }),
            ),
        );
        let (tqms_url, server_handle) = spawn_mock_tqms_server(pages).await;
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        let custom_s_data = web::Data::new(Arc::new(ServerData {
            db: s_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                tqms_url,
                "test-tqms-token".to_string(),
            )),
            cache: s_data.cache.clone(),
        }));

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(custom_s_data)
                .route(
                    "/api/v1/tqms/stream_sync/{batch_size}/{concurrency}",
                    web::get().to(stream_sync_vehicles_tqms),
                ),
        )
        .await;

        let req = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/10/2?format=ndjson")
            .to_request();
        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let _ = actix_web::test::read_body(resp).await;

        {
            let guard = db_state.lock().await;
            let table = guard.tables.get("vehicleresource").unwrap();
            assert_eq!(table.len(), 2, "expected 1 copy per sanghBranch in DB");
            let branches: Vec<&str> = table
                .iter()
                .filter_map(|r| r.sangh_branch.as_deref())
                .collect();
            assert!(branches.contains(&"Loadboard sthaniya"));
            assert!(branches.contains(&"One Truck Sthaniya"));
            for r in table {
                assert_eq!(
                    r.inner_content.as_ref().unwrap()["sanghBranch"].as_str(),
                    r.sangh_branch.as_deref()
                );
            }
        }
        assert_eq!(
            s_data.cache.read().await.read_all(VehicleResource).unwrap().len(),
            2,
            "expected both copies preserved in cache"
        );

        // Second sync is idempotent (no duplicate copies created)
        let req2 = actix_web::test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/10/2?format=ndjson")
            .to_request();
        let resp2 = actix_web::test::call_service(&app, req2).await;
        assert_eq!(resp2.status(), actix_web::http::StatusCode::OK);
        let _ = actix_web::test::read_body(resp2).await;
        server_handle.abort();

        assert_eq!(
            db_state.lock().await.tables.get("vehicleresource").unwrap().len(),
            2
        );
    }

    #[actix_web::test]
    async fn test_tqms_search_bounds_cache_filters_unbilled_and_projects_metadata_and_type_id() {
        let mut cache = Cache::new();
        // 1. Live-matched cache item missing VehicleTypeId & metadata -> gets both projected
        let mut v_matched = make_cached_vehicle(101, 41001, "GA-01-KHA-0001", "Matched Owner");
        v_matched.inner_content.as_mut().unwrap().as_object_mut().unwrap().insert(
            "VehicleType".to_string(),
            json!("Truck"),
        );
        v_matched.external_content = Some(json!({ "metadata": { "tags": ["swoyam"] } }));
        cache.write(VehicleResource, 101, v_matched);

        // 2. Cache-only vehicles (not in live TQMS): one WITH valid bill, two WITHOUT valid bills
        let mut v_billed = make_cached_vehicle(102, 41002, "GA-01-KHA-0002", "Billed Cache Owner");
        v_billed.inner_content.as_mut().unwrap().as_object_mut().unwrap().insert(
            "VehicleType".to_string(),
            json!("Bus"),
        );
        cache.write(VehicleResource, 102, v_billed);
        cache.write(
            VehicleResource,
            103,
            make_cached_vehicle(103, 41003, "GA-01-KHA-0003", "Unbilled Cache Owner"),
        );
        cache.write(
            VehicleResource,
            104,
            make_cached_vehicle(104, 41004, "GA-01-KHA-0004", "Void Bill Cache Owner"),
        );

        // Seed VehicleCategoryResource mapping "Bus" -> id=7, category="बस"
        cache.write(
            ResourceName::VehicleCategoryResource,
            7,
            DatabaseResource {
                id: Some(7),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(json!({
                    "category": "बस",
                    "vehicle_types": ["Bus", "Truck"]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Valid PAID bill for 41002, VOID bill for 41004
        cache.write(
            ResourceName::BillResource,
            330,
            DatabaseResource {
                id: Some(330),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "status": "PAID",
                    "vehicle": { "id": 41002, "vehicleNumber": "GA-01-KHA-0002" }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.write(
            ResourceName::BillResource,
            331,
            DatabaseResource {
                id: Some(331),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "status": "VOID",
                    "vehicle": { "id": 41004, "vehicleNumber": "GA-01-KHA-0004" }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let params = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(2),
            vehicle_number: Some("GA".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: Some(Status::ACTIVE),
        };
        let tqms_response = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [{
                    "VehicleId": 41001,
                    "VehicleTypeId": 12,
                    "VehicleType": "Truck",
                    "VehicleNumber": "GA-01-KHA-0001",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Matched Owner" }]
                }],
                "Paging": { "Page": 1, "TotalItems": 1 }
            }
        });

        let merged = merge_and_annotate_vehicle_results(&cache, &params, Ok(tqms_response)).unwrap();
        let cache_items = merged.pointer("/Data/cache_results").and_then(Value::as_array).unwrap();
        let tqms_items = merged.pointer("/Data/tqms_results").and_then(Value::as_array).unwrap();

        assert_eq!(tqms_items.len(), 1);
        assert_eq!(tqms_items[0]["VehicleTypeId"], 12);
        assert_eq!(tqms_items[0]["vehicleCategoryId"], 7);

        // Unbilled 41003 and VOID-only 41004 omitted; 41001 (in_tqms) + 41002 (has_valid_bill) kept <= page_size (2)
        assert_eq!(cache_items.len(), 2);
        let item_1 = cache_items.iter().find(|v| v["VehicleId"] == 41001).unwrap();
        assert_eq!(item_1["is_in_tqms"], true);
        assert_eq!(item_1["VehicleTypeId"], 12);
        assert_eq!(item_1["metadata"]["tags"], json!(["swoyam"]));

        let item_2 = cache_items.iter().find(|v| v["VehicleId"] == 41002).unwrap();
        assert_eq!(item_2["is_in_tqms"], false);
        assert_eq!(item_2["has_valid_bill"], true);
        assert_eq!(item_2["valid_bill_resource_id"], "330");
        assert_eq!(item_2["valid_bill_count"], 1);
        assert!(item_2["metadata"].is_object());
        assert_eq!(item_2["VehicleTypeId"], 7);
    }

    #[actix_web::test]
    async fn test_batch_compliance_and_read_all_vehicle_types_caching() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap();
                let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
                let body = if req_text.contains("/documents ") {
                    json!({
                        "Code": 200,
                        "Data": [{
                            "DocumentType": "Insurance",
                            "StartBs": "2082-08-18",
                            "ExpiryBs": "2083-08-18",
                            "Company": "Sagarmatha Insurance"
                        }]
                    })
                    .to_string()
                } else {
                    json!({
                        "Code": 200,
                        "Data": { "VehicleNumber": "NA-5-KHA-8888" }
                    })
                    .to_string()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                socket.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let (base_data, _) = create_mock_server_data_with_state(MockDbState::default()).await;
        {
            base_data.cache.write().await.write(
                VehicleResource,
                1,
                make_cached_vehicle(1, 777, "NA-5-KHA-8888", "Test Owner"),
            );
        }
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state)
                .route("/api/v1/tqms/vehicles/batch-compliance", web::post().to(batch_vehicle_compliance))
                .route("/api/v1/read_all/VehicleTypes", web::get().to(read_all_vehicle_types)),
        )
        .await;

        let batch_resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/vehicles/batch-compliance")
                .set_json(json!({ "vehicleNumbers": ["NA-5-KHA-8888"], "documentType": "insurance" }))
                .to_request(),
        )
        .await;
        assert_eq!(batch_resp.status(), StatusCode::OK);
        let batch_body: Value = test::read_body_json(batch_resp).await;
        assert_eq!(batch_body["count"], 1);
        assert_eq!(
            batch_body["items"]["NA-5-KHA-8888"]["compliance"]["insurance"]["Company"],
            "Sagarmatha Insurance"
        );
        server_task.await.unwrap();

        let vt_resp = test::call_service(
            &app,
            test::TestRequest::get().uri("/api/v1/read_all/VehicleTypes").to_request(),
        )
        .await;
        assert_eq!(vt_resp.status(), StatusCode::OK);
        assert_eq!(
            vt_resp.headers().get(header::CACHE_CONTROL).unwrap().to_str().unwrap(),
            "private, no-cache"
        );
        let vt_etag = vt_resp.headers().get(header::ETAG).unwrap().to_str().unwrap().to_string();
        let vt_304 = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/read_all/VehicleTypes")
                .insert_header((header::IF_NONE_MATCH, vt_etag.as_str()))
                .to_request(),
        )
        .await;
        assert_eq!(vt_304.status(), StatusCode::NOT_MODIFIED);
    }

    #[actix_web::test]
    async fn test_tqms_search_multi_branch_sangh_branch_projection_for_all_platforms_vs_platform_user() {
        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            13686,
            DatabaseResource {
                id: Some(13686),
                resource_name: Some(VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36141,
                    "VehicleType": "ASDFGH",
                    "sanghBranch": "One Truck Sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "VehicleNumber": "BHE-02-TA-0220",
                    "NormalizedVehicleNumber": "BHE-02-TA-0220",
                    "metadata": {},
                    "Owners": [{
                        "Name": "bhandari  nabina",
                        "Type": "Bank & Finance(Bluebook)",
                        "Phone": "9899898988",
                        "Address": "Gandaki Province (P4), Mustang, ,",
                        "OwnerId": 14591,
                        "SanghBranch": " One Truck Sthaniya, Loadboard sthaniya",
                        "IsIndividual": false,
                        "IsDummyPhoneUsed": false,
                        "CitizenshipNumber": null,
                        "VerificationStatus": false,
                        "LinkedVehicleOwnerId": 0
                    }]
                })),
                external_content: None,
                sangh_branch: Some("One Truck Sthaniya".to_string()),
            },
        );
        cache.write(
            VehicleResource,
            13681,
            DatabaseResource {
                id: Some(13681),
                resource_name: Some(VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36141,
                    "VehicleType": "ASDFGH",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "VehicleNumber": "BHE-02-TA-0220",
                    "NormalizedVehicleNumber": "BHE-02-TA-0220",
                    "metadata": {},
                    "Owners": [{
                        "Name": "bhandari  nabina",
                        "Type": "Bank & Finance(Bluebook)",
                        "Phone": "9899898988",
                        "Address": "Gandaki Province (P4), Mustang, ,",
                        "OwnerId": 14591,
                        "SanghBranch": " One Truck Sthaniya, Loadboard sthaniya",
                        "IsIndividual": false,
                        "IsDummyPhoneUsed": false,
                        "CitizenshipNumber": null,
                        "VerificationStatus": false,
                        "LinkedVehicleOwnerId": 0
                    }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        cache.write(
            ResourceName::VehicleCategoryResource,
            4,
            DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(json!({
                    "sanghBranch": "Loadboard sthaniya",
                    "category_name": "Test",
                    "vehicle_types": ["ASDFGH"]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let make_tqms_response = || {
            json!({
                "Code": 200,
                "Message": "Success",
                "Data": {
                    "Paging": { "Page": 1, "PageSize": 20, "TotalItems": 1, "TotalPages": 1 },
                    "Data": [{
                        "VehicleId": 36141,
                        "VehicleNumber": "BHE-02-TA-0220",
                        "NormalizedVehicleNumber": "BHE-02-TA-0220",
                        "VehicleType": "ASDFGH",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": "bhandari  nabina",
                            "Phone": "9899898988",
                            "Address": "Gandaki Province (P4), Mustang, ,",
                            "CitizenshipNumber": null,
                            "SanghBranch": " One Truck Sthaniya, Loadboard sthaniya",
                            "OwnerId": 14591,
                            "Type": "Bank & Finance(Bluebook)",
                            "VerificationStatus": false,
                            "IsIndividual": false,
                            "IsDummyPhoneUsed": false,
                            "LinkedVehicleOwnerId": 0
                        }]
                    }]
                }
            })
        };

        // 1. All-platforms caller (SuperAdmin, optional sangh_branch omitted): returns BOTH 13686 & 13681 and full multi-platform Owners[0].SanghBranch
        let params_all = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("BHE-02-TA-0220".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: Some(Status::ACTIVE),
        };
        let all_merged = merge_and_annotate_vehicle_results_scoped(
            &cache,
            &params_all,
            Ok(make_tqms_response()),
            Some(&narayani_core::TenantContext::SuperAdmin),
        )
        .unwrap();
        let all_cache = all_merged.pointer("/Data/cache_results").and_then(Value::as_array).unwrap();
        let all_tqms = all_merged.pointer("/Data/tqms_results").and_then(Value::as_array).unwrap();
        assert_eq!(all_cache.len(), 2);
        assert!(all_cache.iter().any(|c| c["cache_id"] == 13686 && c["sanghBranch"] == "One Truck Sthaniya"));
        assert!(all_cache.iter().any(|c| c["cache_id"] == 13681 && c["sanghBranch"] == "Loadboard sthaniya"));
        for item in all_cache.iter().chain(all_tqms.iter()) {
            assert_eq!(item["Owners"][0]["SanghBranch"], " One Truck Sthaniya, Loadboard sthaniya");
        }

        // 2. All-platforms caller with optional sangh_branch="Loadboard sthaniya": returns only 13681 in cache_results while keeping full Owners[0].SanghBranch
        let params_filtered = VehicleSearchParameters {
            page: Some(1),
            page_size: Some(20),
            vehicle_number: Some("BHE-02-TA-0220".to_string()),
            owner_name: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            status: Some(Status::ACTIVE),
        };
        let filtered_merged = merge_and_annotate_vehicle_results_scoped(
            &cache,
            &params_filtered,
            Ok(make_tqms_response()),
            Some(&narayani_core::TenantContext::SuperAdmin),
        )
        .unwrap();
        let filtered_cache = filtered_merged.pointer("/Data/cache_results").and_then(Value::as_array).unwrap();
        let filtered_tqms = filtered_merged.pointer("/Data/tqms_results").and_then(Value::as_array).unwrap();
        assert_eq!(filtered_cache.len(), 1);
        assert_eq!(filtered_cache[0]["cache_id"], 13681);
        assert_eq!(filtered_cache[0]["sanghBranch"], "Loadboard sthaniya");
        assert_eq!(filtered_cache[0]["Owners"][0]["SanghBranch"], " One Truck Sthaniya, Loadboard sthaniya");
        assert_eq!(filtered_tqms.len(), 1);
        assert_eq!(filtered_tqms[0]["Owners"][0]["SanghBranch"], " One Truck Sthaniya, Loadboard sthaniya");

        // 3. Platform-specific user (Loadboard sthaniya): returns only 13681, and Owners[0].SanghBranch is scoped to "Loadboard sthaniya" in BOTH cache_results & tqms_results
        for p in [&params_all, &params_filtered] {
            let tenant_merged = merge_and_annotate_vehicle_results_scoped(
                &cache,
                p,
                Ok(make_tqms_response()),
                Some(&narayani_core::TenantContext::tenant("Loadboard sthaniya")),
            )
            .unwrap();
            let t_cache = tenant_merged.pointer("/Data/cache_results").and_then(Value::as_array).unwrap();
            let t_tqms = tenant_merged.pointer("/Data/tqms_results").and_then(Value::as_array).unwrap();
            assert_eq!(t_cache.len(), 1);
            assert_eq!(t_cache[0]["cache_id"], 13681);
            assert_eq!(t_cache[0]["sanghBranch"], "Loadboard sthaniya");
            assert_eq!(t_cache[0]["Owners"][0]["SanghBranch"], "Loadboard sthaniya");
            assert_eq!(t_cache[0]["is_in_tqms"], true);
            assert_eq!(t_cache[0]["is_in_billing"], true);
            assert_eq!(t_cache[0]["VehicleTypeId"], 4);
            assert_eq!(t_cache[0]["vehicleCategoryId"], 4);
            assert_eq!(t_cache[0]["vehicleCategoryName"], "Test");
            assert_eq!(t_tqms.len(), 1);
            assert_eq!(t_tqms[0]["is_in_billing"], true);
            assert_eq!(t_tqms[0]["is_in_tqms"], true);
            assert_eq!(t_tqms[0]["Owners"][0]["SanghBranch"], "Loadboard sthaniya");
            assert_eq!(t_tqms[0]["VehicleTypeId"], 4);
            assert_eq!(t_tqms[0]["vehicleCategoryId"], 4);
            assert_eq!(t_tqms[0]["vehicleCategoryName"], "Test");
        }

        // 4. Stored cache record still preserves the full multi-platform Owners[0].SanghBranch
        let stored = cache.read(VehicleResource, 13681).unwrap();
        assert_eq!(
            stored.inner_content.as_ref().unwrap()["Owners"][0]["SanghBranch"],
            " One Truck Sthaniya, Loadboard sthaniya"
        );

        // 5. Unrelated tenant sees neither cache nor tqms results
        let other_merged = merge_and_annotate_vehicle_results_scoped(
            &cache,
            &params_all,
            Ok(make_tqms_response()),
            Some(&narayani_core::TenantContext::tenant("Pokhara")),
        )
        .unwrap();
        assert!(other_merged.pointer("/Data/cache_results").and_then(Value::as_array).unwrap().is_empty());
        assert!(other_merged.pointer("/Data/tqms_results").and_then(Value::as_array).unwrap().is_empty());
    }

    #[test]
    fn test_tqms_search_displays_latest_history_plate_on_cache_and_tqms_without_mutating_cache() {
        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            8001,
            make_cached_vehicle(8001, 51001, "OLD-TQMS-100", "History Test Owner"),
        );

        let before = json!({
            "VehicleId": 51001,
            "VehicleNumber": "OLD-TQMS-100",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "History Test Owner" }]
        });
        let after = json!({
            "VehicleId": 51001,
            "VehicleNumber": "Province-3-01-KHA-1000",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "History Test Owner" }]
        });
        let mut chain =
            crate::vehicle_history::VehicleHistoryChain::new("VHIST-TQMS-8001".to_string());
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(8001),
            Some(&before),
            Some(&after),
            None,
            None,
        );
        cache.write(
            crate::resource::ResourceName::VehicleHistoryResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(crate::resource::ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        let make_tqms_resp = || {
            json!({
                "Code": 200,
                "Message": "Success",
                "Data": {
                    "Data": [{
                        "VehicleId": 51001,
                        "VehicleNumber": "OLD-TQMS-100",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "History Test Owner" }]
                    }],
                    "Paging": { "Page": 1, "TotalItems": 1 }
                }
            })
        };

        for q in ["OLD-TQMS-100", "KHA-1000", "Province-3-01-KHA-1000"] {
            let params = VehicleSearchParameters {
                page: Some(1),
                page_size: Some(20),
                vehicle_number: Some(q.to_string()),
                owner_name: None,
                sangh_branch: None,
                status: Some(Status::ACTIVE),
            };
            let merged = merge_and_annotate_vehicle_results(&cache, &params, Ok(make_tqms_resp()))
                .expect("merge succeeds");
            let cache_items = merged
                .pointer("/Data/cache_results")
                .and_then(Value::as_array)
                .unwrap();
            let tqms_items = merged
                .pointer("/Data/tqms_results")
                .and_then(Value::as_array)
                .unwrap();
            assert_eq!(cache_items.len(), 1, "query={q}");
            assert_eq!(cache_items[0]["VehicleNumber"], "Province-3-01-KHA-1000");
            assert_eq!(tqms_items.len(), 1, "query={q}");
            // Issue 6: live TQMS plate is preserved instead of overwritten by stale history plate.
            assert_eq!(tqms_items[0]["VehicleNumber"], "OLD-TQMS-100");
            assert_eq!(tqms_items[0]["reconciliationHint"], "MATCHED");
        }

        // Stored VehicleResource in cache remains unmutated
        let stored = cache.read(VehicleResource, 8001).unwrap();
        assert_eq!(
            stored.inner_content.as_ref().unwrap()["VehicleNumber"],
            "OLD-TQMS-100"
        );
    }

    #[actix_web::test]
    async fn test_tqms_search_updates_stale_cached_vehicle_when_number_changes() {
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS search listener");
        let addr = listener.local_addr().unwrap();

        let tqms_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [{
                    "VehicleId": 61001,
                    "VehicleNumber": "Province-3-01-99-KA-2222",
                    "NormalizedVehicleNumber": "Province-3-01-99-KA-2222",
                    "VehicleType": "Tipper",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Updated Owner", "SanghBranch": "Loadboard sthaniya" }]
                }],
                "Paging": { "Page": 1, "PageSize": 20, "TotalItems": 1, "TotalPages": 1 }
            }
        })
        .to_string();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let body = tqms_body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let Ok(n) = socket.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cache = Cache::new();
        cache.write(
            VehicleResource,
            8101,
            DatabaseResource {
                id: Some(8101),
                resource_name: Some(VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 61001,
                    "VehicleNumber": "OLD-99-KA-1111",
                    "NormalizedVehicleNumber": "OLD-99-KA-1111",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Old Owner", "SanghBranch": "Loadboard sthaniya" }],
                    "metadata": { "tags": ["displaced"], "isDisplaced": true }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        cache.mark_fully_loaded(VehicleResource);
        cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        cache.mark_fully_loaded(ResourceName::BillResource);
        cache.mark_fully_loaded(ResourceName::VehicleCategoryResource);

        let (base_data, db_state) = create_mock_server_data_with_db(Vec::new(), cache).await;
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state.clone())
                .route("/api/v1/tqms/search", web::post().to(search_vehicles)),
        )
        .await;

        let resp_new = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/search")
                .set_json(json!({ "vehicle_number": "Province-3-01-99-KA-2222" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp_new.status(), StatusCode::OK);
        let body_new: Value = test::read_body_json(resp_new).await;
        assert_eq!(
            body_new.pointer("/Data/cache_results/0/VehicleNumber").unwrap(),
            "Province-3-01-99-KA-2222"
        );
        assert_eq!(
            body_new.pointer("/Data/cache_results/0/metadata/isDisplaced").unwrap(),
            true
        );

        // Cache was updated in place (no duplicate DB insert or select), and old-plate query shows new plate
        {
            let guard = db_state.lock().await;
            assert_eq!(guard.select_calls, 0);
            assert!(guard.inserted.is_empty());
        }
        {
            let cache_r = custom_state.cache.read().await;
            let stored = cache_r.read(VehicleResource, 8101).unwrap();
            assert_eq!(
                stored.inner_content.as_ref().unwrap()["VehicleNumber"],
                "Province-3-01-99-KA-2222"
            );
            assert_eq!(
                stored.inner_content.as_ref().unwrap()["metadata"]["isDisplaced"],
                true
            );
        }

        let resp_old = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/search")
                .set_json(json!({ "vehicle_number": "OLD-99-KA-1111" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp_old.status(), StatusCode::OK);
        let body_old: Value = test::read_body_json(resp_old).await;
        let cache_hits = body_old
            .pointer("/Data/cache_results")
            .and_then(Value::as_array)
            .unwrap();
        assert_eq!(cache_hits.len(), 1);
        assert_eq!(cache_hits[0]["VehicleNumber"], "Province-3-01-99-KA-2222");

        server_task.abort();
    }

    #[actix_web::test]
    async fn test_tqms_search_enqueues_worker_to_sync_vehicle_documents_and_persists_to_cache_and_db() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS listener");
        let addr = listener.local_addr().unwrap();

        let plate = "NA-9-KHA-5511";
        let doc_calls = Arc::new(AtomicUsize::new(0));
        let doc_calls_srv = Arc::clone(&doc_calls);

        let search_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [{
                    "VehicleId": 91551,
                    "VehicleNumber": plate,
                    "NormalizedVehicleNumber": "NA9KHA5511",
                    "VehicleType": "Truck",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Doc Worker Owner", "SanghBranch": "Loadboard sthaniya" }]
                }],
                "Paging": { "Page": 1, "PageSize": 20, "TotalItems": 1, "TotalPages": 1 }
            }
        })
        .to_string();

        let docs_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": [
                {
                    "DocumentType": "Insurance",
                    "StartBs": "2082-01-01",
                    "ExpiryBs": "2083-01-01",
                    "Company": "Neco Insurance",
                    "DocumentUrl": "https://tqms.example/neco-5511.pdf"
                },
                {
                    "DocumentType": "BlueBook",
                    "StartBs": "2082-02-01",
                    "ExpiryBs": "2084-02-01",
                    "DocumentUrl": "https://tqms.example/bb-5511.pdf"
                }
            ]
        })
        .to_string();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let doc_calls_conn = Arc::clone(&doc_calls_srv);
                let s_body = search_body.clone();
                let d_body = docs_body.clone();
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
                        doc_calls_conn.fetch_add(1, Ordering::SeqCst);
                        d_body
                    } else {
                        s_body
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

        let (base_data, db_state) = create_mock_server_data_with_state(MockDbState::default()).await;
        {
            let mut cache_w = base_data.cache.write().await;
            cache_w.mark_fully_loaded(ResourceName::VehicleHistoryResource);
            cache_w.mark_fully_loaded(ResourceName::BillResource);
            cache_w.mark_fully_loaded(ResourceName::VehicleCategoryResource);
        }
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state.clone())
                .route("/api/v1/tqms/search", web::post().to(search_vehicles))
                .route(
                    "/api/v1/tqms/vehicle_documents/{vehicle_number}",
                    web::get().to(get_vehicle_documents),
                ),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/search")
                .set_json(json!({ "vehicle_number": plate }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // Wait for background worker to fetch documents & finish persisting
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let docs_ready = get_cached_documents_for_plate(&custom_state, plate).is_some();
            let worker_idle = vehicle_doc_sync_worker_stats().in_flight == 0;
            if docs_ready && worker_idle {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for document sync worker"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        assert_eq!(doc_calls.load(Ordering::SeqCst), 1);

        let cached_docs = get_cached_documents_for_plate(&custom_state, plate)
            .expect("documents cached by worker");
        assert_eq!(cached_docs.as_array().unwrap().len(), 2);

        let cached_comp = get_cached_compliance_for_plate(&custom_state, plate)
            .expect("compliance cached by worker");
        assert_eq!(cached_comp["insurance"]["Company"], "Neco Insurance");
        assert_eq!(cached_comp["bluebook"]["ExpiryBs"], "2084-02-01");

        // Route serves cached documents without hitting TQMS a second time
        let docs_route_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tqms/vehicle_documents/NA-9-KHA-5511")
                .to_request(),
        )
        .await;
        assert_eq!(docs_route_resp.status(), StatusCode::OK);
        assert_eq!(doc_calls.load(Ordering::SeqCst), 1);

        // Persisted onto VehicleResource in Cache and DB
        {
            let cache_r = custom_state.cache.read().await;
            let veh = cache_r
                .read_all(VehicleResource)
                .unwrap()
                .into_iter()
                .find(|r| extract_raw_vehicle_num(r.inner_content.as_ref().unwrap()) == Some(plate))
                .expect("vehicle cached");
            assert_eq!(
                veh.inner_content.as_ref().unwrap()["Compliance"]["insurance"]["Company"],
                "Neco Insurance"
            );
            assert_eq!(
                veh.external_content.as_ref().unwrap()["vehicleDocuments"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        }
        {
            let guard = db_state.lock().await;
            let row = guard
                .tables
                .get("vehicleresource")
                .unwrap()
                .iter()
                .find(|r| extract_raw_vehicle_num(r.inner_content.as_ref().unwrap()) == Some(plate))
                .expect("vehicle in mock db");
            assert_eq!(
                row.inner_content.as_ref().unwrap()["Compliance"]["insurance"]["Company"],
                "Neco Insurance"
            );
            assert_eq!(
                row.external_content.as_ref().unwrap()["vehicleDocuments"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        }

        // Second search for the same plate skips refetch while cache is fresh
        let resp2 = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/search")
                .set_json(json!({ "vehicle_number": plate }))
                .to_request(),
        )
        .await;
        assert_eq!(resp2.status(), StatusCode::OK);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(doc_calls.load(Ordering::SeqCst), 1);

        server_task.abort();
    }

    #[actix_web::test]
    async fn test_stream_sync_enqueues_worker_to_sync_vehicle_documents_and_stays_idempotent() {
        use crate::access::test_helpers::MockDbState;
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS stream sync listener");
        let addr = listener.local_addr().unwrap();

        let doc_calls = Arc::new(AtomicUsize::new(0));
        let doc_calls_srv = Arc::clone(&doc_calls);

        let page1 = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [
                    {
                        "VehicleId": 92001,
                        "VehicleNumber": "NA-8-KHA-2001",
                        "NormalizedVehicleNumber": "NA8KHA2001",
                        "VehicleType": "Truck",
                        "Owners": [{
                            "Name": "Multi Branch Owner",
                            "OwnerId": 701,
                            "SanghBranch": "Loadboard sthaniya, One Truck Sthaniya"
                        }]
                    },
                    {
                        "VehicleId": 92002,
                        "VehicleNumber": "NA-8-KHA-2002",
                        "NormalizedVehicleNumber": "NA8KHA2002",
                        "VehicleType": "Tipper",
                        "Owners": [{
                            "Name": "Single Branch Owner",
                            "OwnerId": 702,
                            "SanghBranch": "Loadboard sthaniya"
                        }]
                    }
                ],
                "Paging": { "Page": 1, "PageSize": 2, "TotalItems": 2, "TotalPages": 1 }
            }
        })
        .to_string();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let doc_calls_conn = Arc::clone(&doc_calls_srv);
                let p1 = page1.clone();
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
                        doc_calls_conn.fetch_add(1, Ordering::SeqCst);
                        let plate_tag = if first_line.contains("2001") { "2001" } else { "2002" };
                        json!({
                            "Code": 200,
                            "Message": "Success",
                            "Data": [{
                                "DocumentType": "BlueBook",
                                "StartBs": "2082-01-01",
                                "ExpiryBs": "2084-05-05",
                                "DocumentUrl": format!("https://tqms.example/bb-{plate_tag}.pdf")
                            }]
                        })
                        .to_string()
                    } else {
                        p1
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

        let (custom_s_data, db_state) =
            create_stream_sync_server_data(MockDbState::default(), format!("http://{addr}")).await;

        let app = test::init_service(
            App::new()
                .app_data(custom_s_data.clone())
                .route(
                    "/api/v1/tqms/stream_sync/{batch_size}/{concurrency}",
                    web::get().to(stream_sync_vehicles_tqms),
                ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2?format=ndjson")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body_bytes = test::read_body(resp).await;
        let events: Vec<Value> = String::from_utf8(body_bytes.to_vec())
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect();
        let completed = events.last().unwrap();
        assert_eq!(completed["event"], "completed");
        assert!(completed["documentsSyncQueued"].as_u64().unwrap() >= 2);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let d1 = get_cached_documents_for_plate(&custom_s_data, "NA-8-KHA-2001").is_some();
            let d2 = get_cached_documents_for_plate(&custom_s_data, "NA-8-KHA-2002").is_some();
            let worker_idle = vehicle_doc_sync_worker_stats().in_flight == 0;
            if d1 && d2 && worker_idle {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for stream_sync document worker"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // All 3 DB rows (2 branches for 2001 + 1 branch for 2002) should have Compliance and vehicleDocuments persisted
        {
            let guard = db_state.lock().await;
            let rows = guard.tables.get("vehicleresource").unwrap();
            assert_eq!(rows.len(), 3);
            for row in rows {
                let inner = row.inner_content.as_ref().unwrap();
                assert_eq!(inner["Compliance"]["bluebook"]["ExpiryBs"], "2084-05-05");
                assert_eq!(
                    row.external_content.as_ref().unwrap()["vehicleDocuments"]
                        .as_array()
                        .unwrap()
                        .len(),
                    1
                );
            }
        }

        // Second stream_sync remains idempotent (all skipped, 0 false updates)
        let req2 = test::TestRequest::get()
            .uri("/api/v1/tqms/stream_sync/2/2?format=ndjson")
            .to_request();
        let resp2 = test::call_service(&app, req2).await;
        assert_eq!(resp2.status(), StatusCode::OK);
        let body2 = test::read_body(resp2).await;
        let events2: Vec<Value> = String::from_utf8(body2.to_vec())
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect();
        let completed2 = events2.last().unwrap();
        assert_eq!(completed2["totalCreated"], 0);
        assert_eq!(completed2["totalUpdated"], 0);
        assert_eq!(completed2["totalSkipped"], 3);

        server_task.abort();
    }

    #[actix_web::test]
    async fn test_vehicle_doc_sync_worker_skips_when_offline_and_rejects_non_document_payloads() {
        let (base_data, _) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;
        let queued = enqueue_vehicle_documents_sync_batch(
            base_data.get_ref(),
            &["NA-5-KHA-1111".to_string()],
            None,
        );
        assert_eq!(queued, 0);

        assert!(has_syncable_documents_payload(&json!({
            "Code": 200,
            "Data": [{ "DocumentType": "Insurance", "ExpiryBs": "2084-01-01" }]
        })));
        assert!(has_syncable_documents_payload(&json!({
            "Code": 200,
            "Data": { "Insurance": { "ExpiryBs": "2084-01-01" } }
        })));
        assert!(!has_syncable_documents_payload(&json!({
            "Code": 200,
            "Data": {
                "Data": [{ "VehicleId": 1, "VehicleNumber": "NA-5-KHA-1111" }],
                "Paging": { "Page": 1, "TotalItems": 1 }
            }
        })));
        assert!(!has_syncable_documents_payload(&json!({
            "Code": 200,
            "Data": []
        })));
    }

    #[actix_web::test]
    async fn test_get_all_vehicles_tqms_with_client_paginates_retries_and_deduplicates() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let page2_attempts = Arc::new(AtomicUsize::new(0));
        let p2a = page2_attempts.clone();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let p2a = p2a.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let line = req.lines().next().unwrap_or("");
                    let (status, body) = if line.starts_with("POST /connect/token ") {
                        (
                            "200 OK",
                            json!({ "access_token": "tok-sync-1", "expires_in": 3600 }).to_string(),
                        )
                    } else if line.contains("page=1&") {
                        (
                            "200 OK",
                            json!({
                                "Code": 200,
                                "Message": "Success",
                                "Data": {
                                    "Data": [
                                        { "VehicleId": 101, "VehicleNumber": "BA-1-PA-101" },
                                        { "VehicleId": 102, "VehicleNumber": "BA-1-PA-102" }
                                    ],
                                    "Paging": { "Page": 1, "PageSize": 50, "TotalItems": 5, "TotalPages": 3 }
                                }
                            })
                            .to_string(),
                        )
                    } else if line.contains("page=2&") {
                        let attempt = p2a.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            ("500 Internal Server Error", r#"{"Code":500,"Message":"transient"}"#.to_string())
                        } else {
                            (
                                "200 OK",
                                json!({
                                    "Code": 200,
                                    "Message": "Success",
                                    "Data": {
                                        "Data": [
                                            { "VehicleId": 103, "VehicleNumber": "BA-1-PA-103" },
                                            { "VehicleId": 104, "VehicleNumber": "BA-1-PA-104" }
                                        ],
                                        "Paging": { "Page": 2, "PageSize": 50, "TotalItems": 5, "TotalPages": 3 }
                                    }
                                })
                                .to_string(),
                            )
                        }
                    } else if line.contains("page=3&") {
                        // Contains duplicate VehicleId 104 alongside 105
                        (
                            "200 OK",
                            json!({
                                "Code": 200,
                                "Message": "Success",
                                "Data": {
                                    "Data": [
                                        { "VehicleId": 104, "VehicleNumber": "BA-1-PA-104" },
                                        { "VehicleId": 105, "VehicleNumber": "BA-1-PA-105" }
                                    ],
                                    "Paging": { "Page": 3, "PageSize": 50, "TotalItems": 5, "TotalPages": 3 }
                                }
                            })
                            .to_string(),
                        )
                    } else {
                        ("404 Not Found", "{}".to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        let client = TQMSClient::with_base_url(format!("http://{addr}/"));
        let vehicles = get_all_vehicles_tqms_with_client(&client)
            .await
            .expect("multi-page sync with transient 500 and cross-page duplicate must succeed");
        assert_eq!(vehicles.len(), 5);
        assert!(page2_attempts.load(Ordering::SeqCst) >= 2);
        server_task.abort();
    }

    #[actix_web::test]
    async fn test_tqms_routes_with_trailing_slash_and_401_refresh() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token_calls = Arc::new(AtomicUsize::new(0));
        let tc = token_calls.clone();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let tc = tc.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let line = req.lines().next().unwrap_or("");
                    if line.starts_with("POST /connect/token ") {
                        tc.fetch_add(1, Ordering::SeqCst);
                        let body = r#"{"access_token":"fresh-route-token","expires_in":3600}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                        return;
                    }

                    let authed = req.contains("Bearer fresh-route-token");
                    if !authed {
                        let body = r#"{"error":"expired"}"#;
                        let resp = format!(
                            "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                        return;
                    }

                    let body = if line.contains("/api/v1/cts/vehicle/search") {
                        json!({
                            "Code": 200,
                            "Message": "Success",
                            "Data": {
                                "Data": [{
                                    "VehicleId": 88001,
                                    "VehicleNumber": "GA-2-GA-8801",
                                    "NormalizedVehicleNumber": "GA-2-GA-8801",
                                    "VehicleType": "Truck",
                                    "Registration": { "Status": "ACTIVE" },
                                    "Owners": [{ "Name": "Test Owner", "SanghBranch": "Pokhara" }]
                                }],
                                "Paging": { "Page": 1, "PageSize": 50, "TotalItems": 1, "TotalPages": 1 }
                            }
                        })
                        .to_string()
                    } else if line.contains("/validate") {
                        json!({ "Code": 200, "Message": "Success", "Data": { "Valid": true, "Message": "" } }).to_string()
                    } else if line.contains("/documents") {
                        json!({ "Code": 200, "Message": "Success", "Data": { "Data": [] } }).to_string()
                    } else {
                        json!({
                            "Code": 200,
                            "Message": "Success",
                            "Data": {
                                "VehicleId": 88001,
                                "VehicleNumber": "GA-2-GA-8801",
                                "VehicleType": "Truck"
                            }
                        })
                        .to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        let (base_data, _db_state) = create_mock_server_data_with_state(MockDbState::default()).await;
        {
            let mut cache_w = base_data.cache.write().await;
            cache_w.mark_fully_loaded(ResourceName::VehicleHistoryResource);
            cache_w.mark_fully_loaded(ResourceName::BillResource);
            cache_w.mark_fully_loaded(ResourceName::VehicleCategoryResource);
        }
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}/"),
                "stale-route-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state)
                .route("/api/v1/get_vehicles_tqms", web::get().to(get_vehicle_from_tqms))
                .service(
                    web::scope("/api/v1/tqms")
                        .route("/search", web::post().to(search_vehicles))
                        .route("/validate/{vehicle_number}", web::get().to(validate_vehicle))
                        .route("/vehicle_details/{vehicle_number}", web::get().to(get_vehicle_details))
                        .route("/vehicle_documents/{vehicle_number}", web::get().to(get_vehicle_documents)),
                ),
        )
        .await;

        let search_resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/search")
                .set_json(json!({ "vehicle_number": "GA-2-GA-8801" }))
                .to_request(),
        )
        .await;
        assert_eq!(search_resp.status(), StatusCode::OK);
        let search_json: Value = test::read_body_json(search_resp).await;
        assert_eq!(search_json["Data"]["tqms_results"].as_array().unwrap().len(), 1);
        assert_eq!(token_calls.load(Ordering::SeqCst), 1);

        let details_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tqms/vehicle_details/GA-2-GA-8801")
                .to_request(),
        )
        .await;
        assert_eq!(details_resp.status(), StatusCode::OK);

        let docs_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tqms/vehicle_documents/GA-2-GA-8801")
                .to_request(),
        )
        .await;
        assert_eq!(docs_resp.status(), StatusCode::OK);

        let val_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tqms/validate/GA-2-GA-8801")
                .to_request(),
        )
        .await;
        assert_eq!(val_resp.status(), StatusCode::OK);

        let get_all_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/get_vehicles_tqms")
                .to_request(),
        )
        .await;
        assert_eq!(get_all_resp.status(), StatusCode::OK);

        server_task.abort();
    }

    #[tokio::test]
    async fn test_issue6_live_tqms_plate_preserved_and_synced_at_ignored() {
        let prev = json!({
            "VehicleId": 774322,
            "VehicleNumber": "State-2-I-KK-4322",
            "syncedAt": "2026-12-01T00:00:00Z"
        });
        let fresh = json!({
            "VehicleId": 774322,
            "VehicleNumber": "State-2-I-KK-4322",
            "syncedAt": "2026-12-20T09:00:00Z"
        });
        let existing_with_snap = json!({
            "VehicleId": 774322,
            "VehicleNumber": "NA-1-KA-4322",
            "tqmsSnapshot": prev
        });
        assert!(
            !tqms_snapshot_meaningfully_changed(&existing_with_snap, &fresh),
            "volatile syncedAt difference alone must not trigger snapshot rewrite"
        );

        let (s_data, _db_state) =
            create_mock_server_data_with_db(Vec::new(), Cache::default()).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                VehicleResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 774322,
                        "VehicleNumber": "NA-1-KA-4322",
                        "NormalizedVehicleNumber": "NA-1-KA-4322",
                        "SanghBranch": "TestBranch",
                        "sanghBranch": "TestBranch",
                        "Registration": { "Status": "ACTIVE" },
                        "confirmedProfile": {
                            "VehicleId": 774322,
                            "VehicleNumber": "NA-1-KA-4322"
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("TestBranch".to_string()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                9201,
                DatabaseResource {
                    id: Some(9201),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "VehicleId": 774322,
                        "VehicleNumber": "NA-1-KA-4322",
                        "sanghBranch": "TestBranch",
                        "status": "PAID",
                        "totalAmount": 1200
                    })),
                    external_content: None,
                    sangh_branch: Some("TestBranch".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                9301,
                DatabaseResource {
                    id: Some(9301),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(json!({
                        "vehicleId": 774322,
                        "vehicleDbId": 9101,
                        "oldVehicleNumber": "OLD-4322",
                        "newVehicleNumber": "NA-1-KA-4322",
                        "changeType": "VEHICLE_NUMBER_CHANGE",
                        "sanghBranch": "TestBranch",
                        "createdAt": "2026-12-10T00:00:00Z"
                    })),
                    external_content: None,
                    sangh_branch: Some("TestBranch".to_string()),
                },
            );
            cache.mark_fully_loaded(VehicleResource);
            cache.mark_fully_loaded(ResourceName::BillResource);
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        }

        let live_tqms = json!({
            "Code": 200,
            "Data": {
                "Data": [{
                    "VehicleId": 774322,
                    "VehicleNumber": "State-2-I-KK-4322",
                    "SanghBranch": "TestBranch",
                    "Registration": { "Status": "ACTIVE" }
                }]
            }
        });
        let params = VehicleSearchParameters {
            page: None,
            page_size: None,
            vehicle_number: Some("State-2-I-KK-4322".to_string()),
            owner_name: None,
            sangh_branch: None,
            status: None,
        };
        let cache = s_data.cache.read().await;
        let tenant = narayani_core::TenantContext::Tenant("TestBranch".to_string());
        let merged = merge_and_annotate_vehicle_results_scoped(&cache, &params, Ok(live_tqms), Some(&tenant))
            .expect("merge succeeds");
        let tqms_arr = merged["Data"]["tqms_results"].as_array().expect("tqms_results");
        assert_eq!(tqms_arr.len(), 1);
        assert_eq!(tqms_arr[0]["VehicleNumber"], "State-2-I-KK-4322");
        assert_eq!(tqms_arr[0]["confirmedVehicleNumber"], "NA-1-KA-4322");
        assert_eq!(tqms_arr[0]["reconciliationHint"], "DIFF_DETECTED");

        let cache_arr = merged["Data"]["cache_results"].as_array().expect("cache_results");
        assert_eq!(cache_arr.len(), 1);
        assert_eq!(cache_arr[0]["VehicleNumber"], "NA-1-KA-4322");
    }

    #[tokio::test]
    async fn test_tqms_search_matches_cached_tenant_vehicle_with_different_tqms_branch_and_blocks_foreign() {
        let (s_data, _db_state) =
            create_mock_server_data_with_db(Vec::new(), Cache::default()).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                VehicleResource,
                3064,
                DatabaseResource {
                    id: Some(3064),
                    resource_name: Some(VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 3064,
                        "VehicleNumber": "NA-8-KHA-2100",
                        "NormalizedVehicleNumber": "NA-8-KHA-2100",
                        "SanghBranch": "lodbod-sthaniya",
                        "sanghBranch": "lodbod-sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Shree Sampurna", "SanghBranch": "lodbod-sthaniya" }],
                        "confirmedProfile": {
                            "VehicleId": 3064,
                            "VehicleNumber": "NA-8-KHA-2100"
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("lodbod-sthaniya".to_string()),
                },
            );
            cache.write(
                VehicleResource,
                9102,
                DatabaseResource {
                    id: Some(9102),
                    resource_name: Some(VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 775500,
                        "VehicleNumber": "OLD-5500",
                        "NormalizedVehicleNumber": "OLD-5500",
                        "SanghBranch": "lodbod-sthaniya",
                        "sanghBranch": "lodbod-sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "confirmedProfile": {
                            "VehicleId": 775500,
                            "VehicleNumber": "OLD-5500"
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("lodbod-sthaniya".to_string()),
                },
            );
            cache.mark_fully_loaded(VehicleResource);
            cache.mark_fully_loaded(ResourceName::BillResource);
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        }

        let live_tqms = json!({
            "Code": 200,
            "Data": {
                "Data": [
                    {
                        "VehicleId": 3064,
                        "VehicleNumber": "NA-8-KHA-2100",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Shree Sampurna", "SanghBranch": "Narayani Sangh Hetauda" }]
                    },
                    {
                        "VehicleId": 775500,
                        "VehicleNumber": "NEW-5500",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Renamed Owner", "SanghBranch": "Narayani Sangh Hetauda" }]
                    },
                    {
                        "VehicleId": 39521,
                        "VehicleNumber": "State-1-F-EI-4322",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Foreign Owner", "SanghBranch": "Other Sangh" }]
                    }
                ]
            }
        });
        let params = VehicleSearchParameters {
            page: None,
            page_size: None,
            vehicle_number: Some("2100".to_string()),
            owner_name: None,
            sangh_branch: Some("lodbod-sthaniya".to_string()),
            status: None,
        };
        let cache = s_data.cache.read().await;
        let tenant = narayani_core::TenantContext::Tenant("lodbod-sthaniya".to_string());
        let merged =
            merge_and_annotate_vehicle_results_scoped(&cache, &params, Ok(live_tqms), Some(&tenant))
                .expect("merge succeeds");
        let tqms_arr = merged["Data"]["tqms_results"].as_array().expect("tqms_results");
        assert_eq!(tqms_arr.len(), 2, "must include cached tenant matches and exclude foreign");
        assert_eq!(tqms_arr[0]["VehicleId"], 3064);
        assert_eq!(tqms_arr[0]["VehicleNumber"], "NA-8-KHA-2100");
        assert_eq!(tqms_arr[0]["sanghBranch"], "lodbod-sthaniya");
        assert!(
            tqms_arr[0].get("confirmedVehicleNumber").is_none(),
            "same plate must not report a plate diff"
        );
        assert_eq!(tqms_arr[1]["VehicleId"], 775500);
        assert_eq!(tqms_arr[1]["VehicleNumber"], "NEW-5500");
        assert_eq!(tqms_arr[1]["confirmedVehicleNumber"], "OLD-5500");
        assert_eq!(tqms_arr[1]["sanghBranch"], "lodbod-sthaniya");
        assert_eq!(tqms_arr[1]["reconciliationHint"], "DIFF_DETECTED");
        assert!(
            !tqms_arr.iter().any(|v| v["VehicleId"] == 39521),
            "foreign TQMS vehicle must be excluded"
        );
    }

    #[actix_web::test]
    async fn test_tqms_sync_syncs_vehicle_documents_for_new_existing_uncached_and_protected_vehicles() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS sync listener");
        let addr = listener.local_addr().unwrap();

        let doc_calls = Arc::new(AtomicUsize::new(0));
        let doc_calls_srv = Arc::clone(&doc_calls);

        let search_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [
                    {
                        "VehicleId": 97701,
                        "VehicleNumber": "NA-7-KHA-7701",
                        "NormalizedVehicleNumber": "NA7KHA7701",
                        "VehicleType": "Truck",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": "New Multi Branch Owner",
                            "OwnerId": 7701,
                            "SanghBranch": "Loadboard sthaniya, One Truck Sthaniya"
                        }]
                    },
                    {
                        "VehicleId": 97702,
                        "VehicleNumber": "NA-7-KHA-7702",
                        "NormalizedVehicleNumber": "NA7KHA7702",
                        "VehicleType": "Tipper",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": "Unchanged Uncached Owner",
                            "OwnerId": 7702,
                            "SanghBranch": "Loadboard sthaniya"
                        }]
                    },
                    {
                        "VehicleId": 97703,
                        "VehicleNumber": "NA-7-KHA-7703-NEW",
                        "NormalizedVehicleNumber": "NA7KHA7703NEW",
                        "VehicleType": "Bus",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": "Protected Changed Owner",
                            "OwnerId": 7703,
                            "SanghBranch": "Loadboard sthaniya"
                        }]
                    }
                ],
                "Paging": { "Page": 1, "PageSize": 50, "TotalItems": 3, "TotalPages": 1 }
            }
        })
        .to_string();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let doc_calls_conn = Arc::clone(&doc_calls_srv);
                let s_body = search_body.clone();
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
                        doc_calls_conn.fetch_add(1, Ordering::SeqCst);
                        let (company, expiry) = if first_line.contains("7701") {
                            ("Neco 7701", "2084-01-01")
                        } else if first_line.contains("7702") {
                            ("Shikhar 7702", "2084-02-02")
                        } else {
                            ("Sagarmatha 7703", "2084-03-03")
                        };
                        json!({
                            "Code": 200,
                            "Message": "Success",
                            "Data": [{
                                "DocumentType": "Insurance",
                                "Company": company,
                                "StartBs": "2083-01-01",
                                "ExpiryBs": expiry,
                                "DocumentUrl": format!("https://tqms.example/{expiry}.pdf")
                            }]
                        })
                        .to_string()
                    } else {
                        s_body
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

        let mut db_state = MockDbState::default();
        // Pre-existing unchanged vehicle ONLY in DB (NOT in cache)
        db_state.tables.insert(
            "vehicleresource".to_string(),
            vec![
                DatabaseResource {
                    id: Some(7002),
                    resource_name: Some(VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 97702,
                        "VehicleNumber": "NA-7-KHA-7702",
                        "NormalizedVehicleNumber": "NA7KHA7702",
                        "VehicleType": "Tipper",
                        "Registration": { "Status": "ACTIVE" },
                        "SanghBranch": "Loadboard sthaniya",
                        "sanghBranch": "Loadboard sthaniya",
                        "Owners": [{
                            "Name": "Unchanged Uncached Owner",
                            "OwnerId": 7702,
                            "SanghBranch": "Loadboard sthaniya"
                        }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
                // Pre-existing billed/protected vehicle whose TQMS plate changed
                DatabaseResource {
                    id: Some(7003),
                    resource_name: Some(VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": 97703,
                        "VehicleNumber": "NA-7-KHA-7703-OLD",
                        "NormalizedVehicleNumber": "NA7KHA7703OLD",
                        "VehicleType": "Bus",
                        "Registration": { "Status": "ACTIVE" },
                        "SanghBranch": "Loadboard sthaniya",
                        "sanghBranch": "Loadboard sthaniya",
                        "Owners": [{
                            "Name": "Protected Changed Owner",
                            "OwnerId": 7703,
                            "SanghBranch": "Loadboard sthaniya"
                        }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            ],
        );
        db_state.tables.insert(
            "billresource".to_string(),
            vec![DatabaseResource {
                id: Some(9001),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicleId": "97703",
                    "vehicleNumber": "NA-7-KHA-7703-OLD",
                    "status": "PAID"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }],
        );
        db_state.next_ids.insert("vehicleresource".to_string(), 7010);

        let (base_data, db_state_arc) = create_mock_server_data_with_state(db_state).await;
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        // Pre-seed a fresh negative cache entry for NA-7-KHA-7702 to prove /tqms/sync force-refreshes it
        {
            let neg_key = tqms_cache_key_scoped(&custom_state, "NA-7-KHA-7702", None).unwrap();
            let mut comp_cache = tqms_compliance_cache().write().await;
            comp_cache.insert(
                neg_key,
                CachedComplianceEntry {
                    compliance: json!({
                        "insurance": {},
                        "bluebook": {},
                        "checkPass": {},
                        "routePermit": {},
                    }),
                    documents: None,
                    fetched_at: Instant::now(),
                    is_negative: true,
                },
            );
        }

        let app = test::init_service(
            App::new()
                .app_data(custom_state.clone())
                .route("/api/v1/tqms/sync", web::get().to(sync_vehicles_tqms))
                .route(
                    "/api/v1/tqms/vehicle_documents/{vehicle_number}",
                    web::get().to(get_vehicle_documents),
                )
                .route(
                    "/api/v1/tqms/vehicles/batch-compliance",
                    web::post().to(batch_vehicle_compliance),
                ),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::get().uri("/api/v1/tqms/sync").to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let sync_body: Value = test::read_body_json(resp).await;
        assert_eq!(sync_body["documentsSyncQueued"], 3);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        loop {
            let d1 = get_cached_documents_for_plate(&custom_state, "NA-7-KHA-7701").is_some();
            let d2 = get_cached_documents_for_plate(&custom_state, "NA-7-KHA-7702").is_some();
            let d3 = get_cached_documents_for_plate(&custom_state, "NA-7-KHA-7703-NEW").is_some();
            let idle = vehicle_doc_sync_worker_stats().in_flight == 0;
            if d1 && d2 && d3 && idle {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for tqms/sync doc worker (d1={d1}, d2={d2}, d3={d3}, idle={idle})"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        assert_eq!(doc_calls.load(Ordering::SeqCst), 3);

        // Verify ALL 4 DB rows (2 branches of 7701, unchanged uncached 7702, protected 7703)
        // have Compliance, vehicleDocuments, and vehicleDocumentsSyncedAt persisted.
        {
            let guard = db_state_arc.lock().await;
            let rows = guard.tables.get("vehicleresource").unwrap();
            assert_eq!(rows.len(), 4);
            for row in rows {
                let inner = row.inner_content.as_ref().unwrap();
                let ext = row.external_content.as_ref().expect("external_content persisted");
                assert_eq!(
                    ext["vehicleDocuments"].as_array().unwrap().len(),
                    1,
                    "vehicle {:?} missing persisted documents",
                    row.id
                );
                assert!(
                    ext["vehicleDocumentsSyncedAt"].as_str().is_some_and(|s| !s.is_empty()),
                    "vehicle {:?} missing vehicleDocumentsSyncedAt",
                    row.id
                );
                let vid = extract_vehicle_id_str(inner).unwrap_or_default();
                let expected_company = match vid.as_str() {
                    "97701" => "Neco 7701",
                    "97702" => "Shikhar 7702",
                    "97703" => "Sagarmatha 7703",
                    other => panic!("unexpected vehicle id {other}"),
                };
                assert_eq!(inner["Compliance"]["insurance"]["Company"], expected_company);
                if vid == "97703" {
                    assert_eq!(inner["VehicleNumber"], "NA-7-KHA-7703-OLD");
                    assert_eq!(inner["tqmsSnapshot"]["VehicleNumber"], "NA-7-KHA-7703-NEW");
                }
            }
        }

        // Verify cache also has all 4 rows with persisted Compliance & vehicleDocuments
        {
            let cache_r = custom_state.cache.read().await;
            let rows = cache_r.read_all(VehicleResource).unwrap();
            assert_eq!(rows.len(), 4);
            for row in rows {
                let ext = row.external_content.as_ref().unwrap();
                assert_eq!(ext["vehicleDocuments"].as_array().unwrap().len(), 1);
                assert!(
                    row.inner_content.as_ref().unwrap()["Compliance"]["insurance"]["Company"]
                        .as_str()
                        .is_some()
                );
            }
        }

        // Downstream routes serve synced documents/compliance from cache with 0 extra TQMS doc calls
        let docs_resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tqms/vehicle_documents/NA-7-KHA-7702")
                .to_request(),
        )
        .await;
        assert_eq!(docs_resp.status(), StatusCode::OK);
        let docs_json: Value = test::read_body_json(docs_resp).await;
        assert_eq!(docs_json["Data"][0]["Company"], "Shikhar 7702");

        let batch_resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tqms/vehicles/batch-compliance")
                .insert_header(("X-Sangh-Branch", "Loadboard sthaniya"))
                .set_json(json!({
                    "vehicleNumbers": ["NA-7-KHA-7701", "NA-7-KHA-7702"],
                    "documentType": "insurance"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(batch_resp.status(), StatusCode::OK);
        let batch_json: Value = test::read_body_json(batch_resp).await;
        assert_eq!(
            batch_json["items"]["NA-7-KHA-7701"]["compliance"]["insurance"]["Company"],
            "Neco 7701"
        );
        assert_eq!(
            batch_json["items"]["NA-7-KHA-7702"]["compliance"]["insurance"]["Company"],
            "Shikhar 7702"
        );
        assert_eq!(
            batch_json["items"]["NA-7-KHA-7702"]["vehicleDocuments"][0]["Company"],
            "Shikhar 7702"
        );
        assert_eq!(
            doc_calls.load(Ordering::SeqCst),
            3,
            "downstream reads must hit cache without re-fetching TQMS"
        );

        server_task.abort();
    }

    #[actix_web::test]
    async fn test_tqms_sync_concurrency_limited_syncs_vehicle_documents_with_nested_data_payload() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{http::StatusCode, test, App};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock TQMS concurrency sync listener");
        let addr = listener.local_addr().unwrap();

        let search_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [{
                    "VehicleId": 98801,
                    "VehicleNumber": "NA-8-KHA-8801",
                    "NormalizedVehicleNumber": "NA8KHA8801",
                    "VehicleType": "Truck",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Nested Docs Owner", "SanghBranch": "Loadboard sthaniya" }]
                }],
                "Paging": { "Page": 1, "PageSize": 50, "TotalItems": 1, "TotalPages": 1 }
            }
        })
        .to_string();

        let nested_docs_body = json!({
            "Code": 200,
            "Message": "Success",
            "Data": {
                "Data": [{
                    "DocumentType": "Insurance",
                    "Company": "Himalayan",
                    "ExpiryBs": "2084-09-01",
                    "DocumentUrl": "https://tqms.example/ins.pdf"
                }]
            }
        })
        .to_string();

        assert!(has_syncable_documents_payload(
            &serde_json::from_str::<Value>(&nested_docs_body).unwrap()
        ));

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let s_body = search_body.clone();
                let d_body = nested_docs_body.clone();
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
                        d_body
                    } else {
                        s_body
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

        let (base_data, db_state_arc) = create_mock_server_data_with_state(MockDbState::default()).await;
        let custom_state = web::Data::new(Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                format!("http://{addr}"),
                "test-tqms-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        }));

        let app = test::init_service(
            App::new()
                .app_data(custom_state.clone())
                .route(
                    "/api/v1/tqms/sync/{concurency}",
                    web::get().to(sync_vehicle_tqms_concurrency_limited),
                ),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tqms/sync/2")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["documentsSyncQueued"], 1);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        loop {
            let ready = get_cached_compliance_for_plate(&custom_state, "NA-8-KHA-8801")
                .is_some_and(|c| c["insurance"]["Company"] == "Himalayan");
            let idle = vehicle_doc_sync_worker_stats().in_flight == 0;
            if ready && idle {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for sync/{{concurrency}} doc worker"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        {
            let cache_r = custom_state.cache.read().await;
            let row = cache_r.read_all(VehicleResource).unwrap().into_iter().next().unwrap();
            assert_eq!(
                row.inner_content.as_ref().unwrap()["Compliance"]["insurance"]["Company"],
                "Himalayan"
            );
            assert_eq!(
                row.inner_content.as_ref().unwrap()["Compliance"]["insurance"]["ExpiryBs"],
                "2084-09-01"
            );
            assert_eq!(
                row.external_content.as_ref().unwrap()["vehicleDocuments"]["Data"][0]["Company"],
                "Himalayan"
            );
        }
        {
            let guard = db_state_arc.lock().await;
            let row = &guard.tables.get("vehicleresource").unwrap()[0];
            assert_eq!(
                row.inner_content.as_ref().unwrap()["Compliance"]["insurance"]["Company"],
                "Himalayan"
            );
            assert_eq!(
                row.external_content.as_ref().unwrap()["vehicleDocuments"]["Data"][0]["Company"],
                "Himalayan"
            );
        }

        server_task.abort();
    }

    #[tokio::test]
    async fn test_tqms_sync_overflow_feeder_enqueues_all_plates_without_dropping() {
        let (base_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;
        let s_data = Arc::new(ServerData {
            db: base_data.db.clone(),
            tqms_client: Arc::new(TQMSClient::with_base_url_and_token(
                "http://127.0.0.1:1".to_string(),
                "test-token".to_string(),
            )),
            cache: base_data.cache.clone(),
        });

        let (tx, mut rx) = tokio::sync::mpsc::channel::<VehicleDocSyncJob>(2);
        let in_flight = Arc::new(std::sync::Mutex::new(HashSet::new()));
        let targets: Vec<VehicleDocSyncTarget> = (1..=10)
            .map(|i| VehicleDocSyncTarget {
                plate: format!("NA-9-KHA-{:04}", 9000 + i),
                vehicle_id: Some((99000 + i).to_string()),
                target_db_ids: vec![i],
            })
            .collect();

        let enqueued = enqueue_vehicle_documents_sync_targets_on_channel(
            &tx,
            &in_flight,
            &s_data,
            &targets,
            None,
            true,
            true,
        );
        assert_eq!(enqueued, 10);

        let mut received_plates = Vec::new();
        for _ in 0..10 {
            let job = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("timed out receiving overflow job")
                .expect("channel closed unexpectedly");
            let key = job.cache_key.clone();
            received_plates.push(job.plate.clone());
            let _guard = InFlightGuard {
                in_flight: Arc::clone(&in_flight),
                key,
            };
        }

        assert_eq!(received_plates.len(), 10);
        for i in 1..=10 {
            let expected = format!("NA-9-KHA-{:04}", 9000 + i);
            assert!(received_plates.contains(&expected), "missing {expected}");
        }
        assert!(in_flight.lock().unwrap().is_empty());
    }
}
