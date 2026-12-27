use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_web::{web, HttpMessage, HttpRequest, HttpResponse};
use bytes::Bytes;
use narayani_core::normalize_vehicle_number;
pub use narayani_vehicle_history::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};

pub fn expand_vehicle_search_from_cache(cache: &crate::cache::Cache, query: &str) -> VehicleSearchExpansion {
    match cache.read_all(ResourceName::VehicleHistoryResource) {
        Ok(histories) => VehicleSearchExpansion::from_histories(histories, query),
        Err(_) => VehicleSearchExpansion::from_histories(std::iter::empty(), query),
    }
}

async fn ensure_vehicle_histories_loaded(s_data: &ServerData) {
    {
        let cache = s_data.cache.read().await;
        if let Ok(items) = cache.read_all(ResourceName::VehicleHistoryResource) {
            if !items.is_empty() || cache.is_fully_loaded(ResourceName::VehicleHistoryResource) {
                return;
            }
        }
    }

    if let Ok(rows) = s_data
        .db
        .read_all_resource(ResourceName::VehicleHistoryResource)
        .await
    {
        let mut cache = s_data.cache.write().await;
        for row in rows {
            if let Some(id) = row.id {
                cache.write(ResourceName::VehicleHistoryResource, id, row);
            }
        }
        cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        cache.ensure_reports_fresh();
    }
}

/// Records a vehicle lifecycle or identity change onto the vehicle's `VehicleHistoryResource`
/// linked list in PostgreSQL and `Cache`.
#[allow(clippy::too_many_arguments)]
pub async fn record_vehicle_change(
    s_data: &ServerData,
    change_type: VehicleChangeType,
    db_id: Option<i32>,
    before_state: Option<&Value>,
    after_state: Option<&Value>,
    changed_by: Option<String>,
    reason: Option<String>,
    explicit_vehicle_uid: Option<&str>,
) -> Result<DatabaseResource, String> {
    record_vehicle_change_scoped(
        s_data,
        change_type,
        db_id,
        before_state,
        after_state,
        changed_by,
        reason,
        explicit_vehicle_uid,
        None,
    )
    .await
}

/// Tenant-aware variant of [`record_vehicle_change`] that prevents cross-tenant chain merging
/// when both caller/payload and an existing chain specify different `sangh_branch` tenants.
#[allow(clippy::too_many_arguments)]
pub async fn record_vehicle_change_scoped(
    s_data: &ServerData,
    change_type: VehicleChangeType,
    db_id: Option<i32>,
    before_state: Option<&Value>,
    after_state: Option<&Value>,
    changed_by: Option<String>,
    reason: Option<String>,
    explicit_vehicle_uid: Option<&str>,
    explicit_sangh_branch: Option<&str>,
) -> Result<DatabaseResource, String> {
    let (b_vid, b_num, b_norm) = before_state
        .map(extract_vehicle_identifiers)
        .unwrap_or((None, None, None));
    let (a_vid, a_num, a_norm) = after_state
        .map(extract_vehicle_identifiers)
        .unwrap_or((None, None, None));

    let (effective_change_type, effective_reason) = if change_type == VehicleChangeType::Update {
        if let Some(detected) = detect_vehicle_number_only_change(before_state, after_state) {
            let auto_reason = reason.or_else(|| {
                Some(format!(
                    "Vehicle number changed only ({:?}): '{}' -> '{}'",
                    detected.kind,
                    detected.previous_number.as_deref().unwrap_or(""),
                    detected.new_number.as_deref().unwrap_or("")
                ))
            });
            (VehicleChangeType::VehicleNumberChange, auto_reason)
        } else {
            (change_type, reason)
        }
    } else {
        (change_type, reason)
    };

    let effective_tenant = explicit_sangh_branch
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
        .map(String::from)
        .or_else(|| after_state.and_then(narayani_core::extract_sangh_branch_from_value))
        .or_else(|| before_state.and_then(narayani_core::extract_sangh_branch_from_value));
    let match_tenant_ctx = effective_tenant
        .as_deref()
        .map(narayani_core::TenantContext::tenant);

    ensure_vehicle_histories_loaded(s_data).await;

    let b_canon = b_num
        .as_deref()
        .and_then(narayani_plate::canonical_vehicle_number);
    let a_canon = a_num
        .as_deref()
        .and_then(narayani_plate::canonical_vehicle_number);
    let mut precheck_vids: Vec<&str> = Vec::with_capacity(2);
    if let Some(v) = b_vid.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        precheck_vids.push(v);
    }
    if let Some(v) = a_vid.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        precheck_vids.push(v);
    }
    let mut precheck_norms: Vec<&str> = Vec::with_capacity(2);
    if let Some(n) = b_norm.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        precheck_norms.push(n);
    }
    if let Some(n) = a_norm.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        precheck_norms.push(n);
    }
    let mut precheck_canons: Vec<&str> = Vec::with_capacity(2);
    if let Some(c) = b_canon.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        precheck_canons.push(c);
    }
    if let Some(c) = a_canon.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        precheck_canons.push(c);
    }

    let matched = {
        let cache = s_data.cache.read().await;
        let plate_chain_compatible_for_vid = |chain: &VehicleHistoryChain, req_vid: Option<&str>, req_plate: Option<&str>| -> bool {
            let Some(rv) = req_vid.map(str::trim).filter(|s| !s.is_empty()) else {
                return true;
            };
            let rv_norm = narayani_core::normalize_ascii_digits(rv);
            if chain.known_vehicle_ids.iter().any(|v| {
                narayani_core::normalize_ascii_digits(v.trim()).eq_ignore_ascii_case(&rv_norm)
            }) {
                return true;
            }
            let has_other_vid = chain
                .current_vehicle_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|cv| !narayani_core::normalize_ascii_digits(cv).eq_ignore_ascii_case(&rv_norm))
                || chain.known_vehicle_ids.iter().any(|cv| {
                    let cvn = narayani_core::normalize_ascii_digits(cv.trim());
                    !cvn.is_empty() && !cvn.eq_ignore_ascii_case(&rv_norm)
                });
            if !has_other_vid {
                return true;
            }
            match (chain.current_vehicle_number.as_deref(), req_plate) {
                (Some(cp), Some(rp)) => {
                    let cp_c = narayani_plate::canonical_normalized_key(cp);
                    let rp_c = narayani_plate::canonical_normalized_key(rp);
                    (cp_c.is_some() && cp_c == rp_c)
                        || normalize_vehicle_number(cp) == normalize_vehicle_number(rp)
                }
                _ => false,
            }
        };
        let indexed_hit = cache
            .find_vehicle_history_indexed(
                effective_tenant.as_deref(),
                db_id,
                b_vid.as_deref(),
                b_norm.as_deref().or(b_num.as_deref()),
            )
            .or_else(|| {
                cache.find_vehicle_history_indexed(
                    effective_tenant.as_deref(),
                    None,
                    a_vid.as_deref(),
                    a_norm.as_deref().or(a_num.as_deref()),
                )
            })
            .and_then(|res| {
                let inner = res.inner_content.as_ref()?;
                let chain = VehicleHistoryChain::from_json_value(inner).ok()?;
                if db_id.is_none()
                    && !plate_chain_compatible_for_vid(
                        &chain,
                        a_vid.as_deref().or(b_vid.as_deref()),
                        a_num.as_deref().or(b_num.as_deref()),
                    )
                {
                    return None;
                }
                Some((res.clone(), chain))
            });
        if indexed_hit.is_some() || explicit_vehicle_uid.is_none() {
            indexed_hit
        } else {
            cache
                .read_all(ResourceName::VehicleHistoryResource)
                .ok()
                .into_iter()
                .flat_map(|items| items.into_iter())
                .find_map(|res| {
                    if let Some(ref ctx) = match_tenant_ctx {
                        if let Some(existing_sb) = res
                            .sangh_branch
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty() && *s != "*")
                        {
                            let _ = existing_sb;
                            if !ctx.allows_resource(res) {
                                return None;
                            }
                        }
                    }
                    let inner = res.inner_content.as_ref()?;
                    if !narayani_vehicle_history::history_json_might_match_identifiers(
                        inner,
                        db_id,
                        &precheck_vids,
                        &precheck_norms,
                        &precheck_canons,
                        explicit_vehicle_uid,
                    ) {
                        return None;
                    }
                    let chain = VehicleHistoryChain::from_json_value(inner).ok()?;
                    let hit = chain.matches_identifier(
                        db_id,
                        b_vid.as_deref(),
                        b_norm.as_deref(),
                        explicit_vehicle_uid,
                    ) || chain.matches_identifier(
                        db_id,
                        a_vid.as_deref(),
                        a_norm.as_deref(),
                        explicit_vehicle_uid,
                    ) || b_num
                        .as_deref()
                        .is_some_and(|n| chain.matches_vehicle_number_raw(n))
                        || a_num
                            .as_deref()
                            .is_some_and(|n| chain.matches_vehicle_number_raw(n));
                    if hit {
                        Some(((*res).clone(), chain))
                    } else {
                        None
                    }
                })
        }
    };

    if let Some((existing_res, mut chain)) = matched {
        if matches!(
            effective_change_type,
            VehicleChangeType::Update | VehicleChangeType::VehicleNumberChange
        ) && before_state.is_some()
            && before_state == after_state
        {
            return Ok(existing_res);
        }

        let Some(hist_id) = existing_res.id else {
            return Err("Matched VehicleHistoryResource is missing id".to_string());
        };

        chain.prepend_node(
            effective_change_type,
            db_id,
            before_state,
            after_state,
            changed_by,
            effective_reason,
        );

        let derived_sangh_branch = effective_tenant.clone().or(existing_res.sangh_branch);

        let updated_res = DatabaseResource {
            id: Some(hist_id),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: existing_res.external_content,
            sangh_branch: derived_sangh_branch.clone(),
        };

        s_data
            .db
            .update_resource(
                ResourceName::VehicleHistoryResource,
                hist_id,
                &updated_res,
            )
            .await
            .map_err(|e| format!("Failed to update VehicleHistoryResource {}: {:?}", hist_id, e))?;

        {
            let mut cache = s_data.cache.write().await;
            cache.write(ResourceName::VehicleHistoryResource, hist_id, updated_res.clone());
            cache.ensure_history_fresh();
        }
        s_data.after_cache_mutated(
            ResourceName::VehicleHistoryResource,
            hist_id,
            Some(&updated_res),
            false,
        );
        sync_member_number_after_history_update(
            s_data,
            &chain,
            derived_sangh_branch.as_deref(),
            db_id,
            [b_vid, a_vid],
            [b_num, a_num],
        )
        .await;

        return Ok(updated_res);
    }

    let uid = explicit_vehicle_uid
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(generate_vehicle_uid);
    let mut chain = VehicleHistoryChain::new(uid);

    if matches!(
        effective_change_type,
        VehicleChangeType::Update
            | VehicleChangeType::Delete
            | VehicleChangeType::IdentityChange
            | VehicleChangeType::VehicleNumberChange
    ) && before_state.is_some()
    {
        chain.prepend_node(
            VehicleChangeType::Create,
            db_id,
            None,
            before_state,
            changed_by.clone(),
            Some("Initial state captured prior to change".to_string()),
        );
    }

    chain.prepend_node(
        effective_change_type,
        db_id,
        before_state,
        after_state,
        changed_by,
        effective_reason,
    );

    let mut new_res = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::VehicleHistoryResource),
        inner_content: Some(chain.to_json_value()),
        external_content: None,
        sangh_branch: effective_tenant.clone(),
    };

    let created_id = s_data
        .db
        .create_resource(ResourceName::VehicleHistoryResource, &new_res)
        .await
        .map_err(|e| format!("Failed to create VehicleHistoryResource: {:?}", e))?;

    new_res.id = Some(created_id);
    {
        let mut cache = s_data.cache.write().await;
        cache.write(ResourceName::VehicleHistoryResource, created_id, new_res.clone());
        cache.ensure_history_fresh();
    }
    s_data.after_cache_mutated(
        ResourceName::VehicleHistoryResource,
        created_id,
        Some(&new_res),
        false,
    );
    sync_member_number_after_history_update(
        s_data,
        &chain,
        effective_tenant.as_deref(),
        db_id,
        [b_vid, a_vid],
        [b_num, a_num],
    )
    .await;

    Ok(new_res)
}

async fn sync_member_number_after_history_update(
    s_data: &ServerData,
    chain: &VehicleHistoryChain,
    tenant_hint: Option<&str>,
    db_id: Option<i32>,
    extra_vids: [Option<String>; 2],
    extra_plates: [Option<String>; 2],
) {
    let (_, mut vids, mut plates) = extract_all_identifiers_from_chain(chain);
    for v in extra_vids.into_iter().flatten() {
        if !v.trim().is_empty() && !vids.contains(&v) {
            vids.push(v);
        }
    }
    for p in extra_plates.into_iter().flatten() {
        if !p.trim().is_empty() && !plates.contains(&p) {
            plates.push(p);
        }
    }
    crate::views::link_member_number_on_history_change(
        s_data,
        tenant_hint,
        db_id,
        &vids,
        &plates,
        &chain.vehicle_uid,
    )
    .await;
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordVehicleHistoryRequest {
    pub vehicle_uid: Option<String>,
    pub previous_db_id: Option<i32>,
    pub previous_vehicle_id: Option<String>,
    pub previous_vehicle_number: Option<String>,
    pub new_db_id: Option<i32>,
    pub new_vehicle_id: Option<String>,
    pub new_vehicle_number: Option<String>,
    pub snapshot: Option<Value>,
    pub change_type: Option<VehicleChangeType>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VehicleHistoryListQuery {
    pub page: Option<usize>,
    pub page_size: Option<usize>,
    pub include_snapshots: Option<bool>,
}

fn strip_snapshots_from_history(res: &mut DatabaseResource) {
    let Some(Value::Object(ref mut map)) = res.inner_content else {
        return;
    };
    if let Some(Value::Array(ref mut nodes)) = map.get_mut("nodes") {
        for node in nodes {
            if let Value::Object(ref mut n_map) = node {
                n_map.remove("beforeState");
                n_map.remove("afterState");
                n_map.remove("snapshot");
            }
        }
    }
}

fn history_matches_metadata_or_chain(
    inner: &Value,
    parsed_db_id: Option<i32>,
    trimmed: &str,
    norm_num: Option<&str>,
) -> bool {
    if let Some(uid) = inner.get("vehicleUid").and_then(Value::as_str) {
        if uid.eq_ignore_ascii_case(trimmed) {
            return true;
        }
    }
    if let Some(db_id) = parsed_db_id {
        if inner
            .get("knownDbIds")
            .and_then(Value::as_array)
            .is_some_and(|arr| arr.iter().any(|v| v.as_i64() == Some(db_id as i64)))
        {
            return true;
        }
    }
    if inner
        .get("knownVehicleIds")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .any(|v| v.eq_ignore_ascii_case(trimmed))
        })
    {
        return true;
    }
    if let Some(norm) = norm_num {
        if inner
            .get("knownNormalizedVehicleNumbers")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .any(|v| v.eq_ignore_ascii_case(norm))
            })
        {
            return true;
        }
    }
    if inner
        .get("knownVehicleNumbers")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .any(|v| v.trim().eq_ignore_ascii_case(trimmed))
        })
    {
        return true;
    }
    VehicleHistoryChain::from_json_value(inner)
        .ok()
        .is_some_and(|chain| {
            chain.matches_identifier(parsed_db_id, Some(trimmed), norm_num, Some(trimmed))
                || chain.matches_vehicle_number_raw(trimmed)
        })
}

type HistoryBytesCacheKey = (u64, &'static str, u64);
static VEHICLE_HISTORY_BYTES_CACHE: OnceLock<
    crate::http_cache::ShardedBytesCache<HistoryBytesCacheKey>,
> = OnceLock::new();
static VEHICLE_HISTORY_SINGLEFLIGHT: OnceLock<
    crate::http_cache::SingleFlight<
        HistoryBytesCacheKey,
        Option<(crate::http_cache::CachedHttpBytes, Option<Bytes>)>,
    >,
> = OnceLock::new();

#[inline]
fn vehicle_history_bytes_cache(
) -> &'static crate::http_cache::ShardedBytesCache<HistoryBytesCacheKey> {
    VEHICLE_HISTORY_BYTES_CACHE
        .get_or_init(|| crate::http_cache::ShardedBytesCache::new(512, 64 * 1024 * 1024))
}

#[inline]
fn vehicle_history_singleflight(
) -> &'static crate::http_cache::SingleFlight<
    HistoryBytesCacheKey,
    Option<(crate::http_cache::CachedHttpBytes, Option<Bytes>)>,
> {
    VEHICLE_HISTORY_SINGLEFLIGHT.get_or_init(crate::http_cache::SingleFlight::new)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VehicleHistoryPaginationDto {
    page: usize,
    page_size: usize,
    total_items: usize,
    total_pages: usize,
}

#[derive(Serialize)]
struct VehicleHistoryPageResponseDto {
    items: Vec<DatabaseResource>,
    pagination: VehicleHistoryPaginationDto,
}

async fn ensure_history_indexes_fresh(s_data: &ServerData) {
    if s_data.cache.read().await.is_history_dirty() {
        s_data.cache.write().await.ensure_history_fresh();
    }
}

fn find_vehicle_history_o1(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    parsed_db_id: Option<i32>,
    trimmed: &str,
    norm_num: Option<&str>,
) -> Option<DatabaseResource> {
    let branch_hint = if tenant_ctx.is_unrestricted_all_branches() {
        None
    } else {
        tenant_ctx.sangh_branch().filter(|s| !s.contains(','))
    };
    let check_candidate = |res: &DatabaseResource| -> bool {
        tenant_ctx.allows_resource(res)
            && res.inner_content.as_ref().is_some_and(|inner| {
                history_matches_metadata_or_chain(inner, parsed_db_id, trimmed, norm_num)
            })
    };

    if let Some(res) = cache.find_vehicle_history_indexed(branch_hint, parsed_db_id, Some(trimmed), None)
    {
        if check_candidate(res) {
            return Some(res.clone());
        }
    }
    if let Some(res) = cache.find_vehicle_history_indexed(
        branch_hint,
        None,
        None,
        norm_num.or(Some(trimmed)),
    ) {
        if check_candidate(res) {
            return Some(res.clone());
        }
    }

    let derived = cache.derived_snapshot();
    let exp = derived
        .history_search_for_tenant(tenant_ctx)
        .expand_query(trimmed);
    for &did in &exp.matched_db_ids {
        if let Some(res) = cache.find_vehicle_history_indexed(None, Some(did), None, None) {
            if check_candidate(res) {
                return Some(res.clone());
            }
        }
    }
    for vid in &exp.matched_vehicle_ids {
        if let Some(res) = cache.find_vehicle_history_indexed(None, None, Some(vid.as_str()), None)
        {
            if check_candidate(res) {
                return Some(res.clone());
            }
        }
    }
    for norm in &exp.matched_norm_numbers {
        if let Some(res) = cache.find_vehicle_history_indexed(None, None, None, Some(norm.as_str()))
        {
            if check_candidate(res) {
                return Some(res.clone());
            }
        }
    }
    for canon in &exp.matched_canonical_norms {
        if let Some(res) =
            cache.find_vehicle_history_indexed(None, None, None, Some(canon.as_str()))
        {
            if check_candidate(res) {
                return Some(res.clone());
            }
        }
    }

    cache
        .read_all_scoped(ResourceName::VehicleHistoryResource, tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .find(|res| {
            res.inner_content.as_ref().is_some_and(|inner| {
                history_matches_metadata_or_chain(inner, parsed_db_id, trimmed, norm_num)
            })
        })
        .cloned()
}

pub async fn list_vehicle_histories(
    req: HttpRequest,
    query: web::Query<VehicleHistoryListQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied_body) = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "VehicleHistoryResource",
        crate::permissions::action::READ,
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await
    .denied_body()
    {
        return crate::permissions::forbidden_response(denied_body);
    }

    ensure_vehicle_histories_loaded(&s_data).await;
    ensure_history_indexes_fresh(&s_data).await;

    let include_snapshots = query.include_snapshots.unwrap_or(true);
    let paginated_mode = query.page.is_some() || query.page_size.is_some();
    let page = query.page.unwrap_or(1).max(1);
    let page_size = query.page_size.unwrap_or(50).clamp(1, 500);

    let (instance_id, tenant_ctx, key_hash, etag, canonical_key) = {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let ver_hash = derived.resources_version_hash(&[ResourceName::VehicleHistoryResource]);
        let t_hash = crate::http_cache::tenant_ctx_hash(&tenant_ctx);
        let ver_bytes = ver_hash.to_le_bytes();
        let t_bytes = t_hash.to_le_bytes();
        let page_bytes = query.page.unwrap_or(0).to_le_bytes();
        let size_bytes = query.page_size.unwrap_or(0).to_le_bytes();
        let mode_byte = [
            (u8::from(paginated_mode) << 1) | u8::from(include_snapshots),
        ];
        let etag_hash = crate::http_cache::hash_etag_parts(&[
            b"vehicle-history/list/v2",
            &ver_bytes,
            &t_bytes,
            &page_bytes,
            &size_bytes,
            &mode_byte,
        ]);
        let mut stack = [0u8; 20];
        let etag = crate::http_cache::format_etag_stack(etag_hash, &mut stack).to_owned();
        let mut canon = Vec::with_capacity(96);
        canon.extend_from_slice(b"vehicle-history/list/v2");
        canon.push(0x1f);
        canon.extend_from_slice(&ver_bytes);
        canon.push(0x1f);
        canon.extend_from_slice(&t_bytes);
        canon.push(0x1f);
        canon.extend_from_slice(&page_bytes);
        canon.push(0x1f);
        canon.extend_from_slice(&size_bytes);
        canon.push(0x1f);
        canon.push(mode_byte[0]);
        if let Some(sb) = tenant_ctx.sangh_branch() {
            canon.push(0x1f);
            canon.extend_from_slice(sb.as_bytes());
        }
        let key_hash = crate::http_cache::hash_etag_parts(&[&canon]);
        (
            cache.instance_id(),
            tenant_ctx,
            key_hash,
            etag,
            Bytes::from(canon),
        )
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

    let cache_key = (instance_id, "vehicle-history/list", key_hash);
    if let Some((hit, gz)) = vehicle_history_bytes_cache().get_verified(&cache_key, &canonical_key) {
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
    let computed = vehicle_history_singleflight()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) =
                vehicle_history_bytes_cache().get_verified(&cache_key, &canonical_c)
            {
                if hit.bytes.is_some() {
                    return Some((hit, gz));
                }
            }

            let (total_items, mut items) = {
                let cache = s_data_ref.cache.read().await;
                let mut refs: Vec<&DatabaseResource> = cache
                    .read_all_scoped(ResourceName::VehicleHistoryResource, &tenant_ctx)
                    .unwrap_or_default();
                refs.sort_by_key(|h| h.id.unwrap_or(i32::MAX));
                let total = refs.len();
                let cloned: Vec<DatabaseResource> = if !paginated_mode {
                    refs.into_iter().cloned().collect()
                } else {
                    let offset = page.saturating_sub(1).saturating_mul(page_size);
                    refs.into_iter().skip(offset).take(page_size).cloned().collect()
                };
                (total, cloned)
            };

            if !include_snapshots {
                for h in &mut items {
                    strip_snapshots_from_history(h);
                }
            }

            let item_count = items.len();
            let bytes = if !paginated_mode {
                crate::http_cache::with_scratch_buf(|buf| {
                    let _ = serde_json::to_writer(&mut *buf, &items);
                    Bytes::copy_from_slice(buf)
                })
            } else {
                let total_pages = if total_items == 0 {
                    0
                } else {
                    total_items.div_ceil(page_size)
                };
                let dto = VehicleHistoryPageResponseDto {
                    items,
                    pagination: VehicleHistoryPaginationDto {
                        page,
                        page_size,
                        total_items,
                        total_pages,
                    },
                };
                crate::http_cache::with_scratch_buf(|buf| {
                    let _ = serde_json::to_writer(&mut *buf, &dto);
                    Bytes::copy_from_slice(buf)
                })
            };

            Some(vehicle_history_bytes_cache().insert_bytes_verified(
                cache_key,
                canonical_c,
                etag_c,
                bytes,
                item_count,
            ))
        })
        .await;

    let Some((entry, gz)) = computed else {
        return HttpResponse::InternalServerError().finish();
    };
    crate::http_cache::bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn get_vehicle_history_by_identifier(
    path: web::Path<String>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if let Some(denied_body) = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "VehicleHistoryResource",
        crate::permissions::action::READ,
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await
    .denied_body()
    {
        return crate::permissions::forbidden_response(denied_body);
    }

    let raw_identifier = path.into_inner();
    let normalized_identifier = narayani_core::normalize_ascii_digits(raw_identifier.trim());
    let trimmed = normalized_identifier.as_str();
    if trimmed.is_empty() {
        return HttpResponse::BadRequest().json(json!({
            "success": false,
            "message": "Vehicle identifier is required"
        }));
    }

    ensure_vehicle_histories_loaded(&s_data).await;
    ensure_history_indexes_fresh(&s_data).await;

    let parsed_db_id = trimmed.parse::<i32>().ok();
    let norm_num = normalize_vehicle_number(trimmed);
    let (instance_id, tenant_ctx, key_hash, etag, canonical_key) = {
        let cache = s_data.cache.read().await;
        let derived = cache.derived_snapshot();
        let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let ver_hash = derived.resources_version_hash(&[ResourceName::VehicleHistoryResource]);
        let t_hash = crate::http_cache::tenant_ctx_hash(&tenant_ctx);
        let ver_bytes = ver_hash.to_le_bytes();
        let t_bytes = t_hash.to_le_bytes();
        let etag_hash = crate::http_cache::hash_etag_parts(&[
            b"vehicle-history/by-id/v2",
            &ver_bytes,
            &t_bytes,
            trimmed.as_bytes(),
        ]);
        let mut stack = [0u8; 20];
        let etag = crate::http_cache::format_etag_stack(etag_hash, &mut stack).to_owned();
        let mut canon = Vec::with_capacity(64 + trimmed.len());
        canon.extend_from_slice(b"vehicle-history/by-id/v2");
        canon.push(0x1f);
        canon.extend_from_slice(&ver_bytes);
        canon.push(0x1f);
        canon.extend_from_slice(&t_bytes);
        canon.push(0x1f);
        canon.extend_from_slice(trimmed.as_bytes());
        if let Some(sb) = tenant_ctx.sangh_branch() {
            canon.push(0x1f);
            canon.extend_from_slice(sb.as_bytes());
        }
        let key_hash = crate::http_cache::hash_etag_parts(&[&canon]);
        (
            cache.instance_id(),
            tenant_ctx,
            key_hash,
            etag,
            Bytes::from(canon),
        )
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

    let cache_key = (instance_id, "vehicle-history/by-id", key_hash);
    if let Some((hit, gz)) = vehicle_history_bytes_cache().get_verified(&cache_key, &canonical_key) {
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
    let trimmed_owned = trimmed.to_string();
    let norm_owned = norm_num;
    let computed = vehicle_history_singleflight()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) =
                vehicle_history_bytes_cache().get_verified(&cache_key, &canonical_c)
            {
                if hit.bytes.is_some() {
                    return Some((hit, gz));
                }
            }

            let found = {
                let cache = s_data_ref.cache.read().await;
                find_vehicle_history_o1(
                    &cache,
                    &tenant_ctx,
                    parsed_db_id,
                    &trimmed_owned,
                    norm_owned.as_deref(),
                )
            };

            let res = found?;
            let bytes = crate::http_cache::with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &res);
                Bytes::copy_from_slice(buf)
            });
            Some(vehicle_history_bytes_cache().insert_bytes_verified(
                cache_key,
                canonical_c,
                etag_c,
                bytes,
                1,
            ))
        })
        .await;

    match computed {
        Some((entry, gz)) => crate::http_cache::bytes_response_with_cache_control_req(
            &req,
            &entry.etag,
            "private, no-cache",
            entry.bytes.unwrap_or_default(),
            gz.as_ref(),
        ),
        None => HttpResponse::NotFound().json(json!({
            "success": false,
            "message": format!("No VehicleHistoryResource found for identifier '{}'", trimmed)
        })),
    }
}

pub async fn record_vehicle_history_endpoint(
    body: web::Json<RecordVehicleHistoryRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let payload = body.into_inner();

    if let Some(denied_body) = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "VehicleHistoryResource",
        crate::permissions::action::UPDATE,
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await
    .denied_body()
    {
        return crate::permissions::forbidden_response(denied_body);
    }

    let actor = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    let mut before_obj = serde_json::Map::new();
    if let Some(ref vid) = payload.previous_vehicle_id {
        before_obj.insert("VehicleId".to_string(), Value::String(vid.clone()));
    }
    if let Some(ref vnum) = payload.previous_vehicle_number {
        before_obj.insert("VehicleNumber".to_string(), Value::String(vnum.clone()));
    }
    let before_val = if before_obj.is_empty() {
        None
    } else {
        Some(Value::Object(before_obj))
    };

    let after_val = match payload.snapshot {
        Some(Value::Object(mut map)) => {
            if let Some(ref vid) = payload.new_vehicle_id {
                map.entry("VehicleId".to_string())
                    .or_insert_with(|| Value::String(vid.clone()));
            }
            if let Some(ref vnum) = payload.new_vehicle_number {
                map.entry("VehicleNumber".to_string())
                    .or_insert_with(|| Value::String(vnum.clone()));
            }
            Some(Value::Object(map))
        }
        Some(other) => Some(other),
        None => {
            let mut after_obj = serde_json::Map::new();
            if let Some(ref vid) = payload.new_vehicle_id {
                after_obj.insert("VehicleId".to_string(), Value::String(vid.clone()));
            }
            if let Some(ref vnum) = payload.new_vehicle_number {
                after_obj.insert("VehicleNumber".to_string(), Value::String(vnum.clone()));
            }
            if after_obj.is_empty() {
                None
            } else {
                Some(Value::Object(after_obj))
            }
        }
    };

    if before_val.is_none()
        && after_val.is_none()
        && payload.vehicle_uid.as_deref().map(str::trim).unwrap_or("").is_empty()
    {
        return HttpResponse::BadRequest().json(json!({
            "success": false,
            "message": "Provide at least one vehicle identifier or snapshot"
        }));
    }

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let explicit_sangh = tenant_ctx.sangh_branch().map(str::to_string);

    // If previous_db_id was provided alongside a different new_db_id, match using previous_db_id first
    // so both DB IDs get registered on the same chain.
    if let (Some(prev_db), Some(new_db)) = (payload.previous_db_id, payload.new_db_id) {
        if prev_db != new_db {
            if let Ok(mut existing) = record_vehicle_change_scoped(
                &s_data,
                VehicleChangeType::Update,
                Some(prev_db),
                before_val.as_ref(),
                before_val.as_ref(),
                actor.clone(),
                None,
                payload.vehicle_uid.as_deref(),
                explicit_sangh.as_deref(),
            )
            .await
            {
                let uid = existing
                    .inner_content
                    .as_ref()
                    .and_then(|v| v.get("vehicleUid"))
                    .and_then(Value::as_str)
                    .map(String::from);
                let _ = &mut existing;
                return match record_vehicle_change_scoped(
                    &s_data,
                    payload
                        .change_type
                        .unwrap_or(VehicleChangeType::IdentityChange),
                    Some(new_db),
                    before_val.as_ref(),
                    after_val.as_ref(),
                    actor,
                    payload.reason,
                    uid.as_deref().or(payload.vehicle_uid.as_deref()),
                    explicit_sangh.as_deref(),
                )
                .await
                {
                    Ok(res) => HttpResponse::Ok().json(res),
                    Err(err) => HttpResponse::InternalServerError().body(err),
                };
            }
        }
    }

    let effective_db_id = payload.new_db_id.or(payload.previous_db_id);
    let change_type = payload.change_type.unwrap_or_else(|| {
        if detect_vehicle_number_only_change(before_val.as_ref(), after_val.as_ref()).is_some() {
            VehicleChangeType::VehicleNumberChange
        } else if before_val.is_some() {
            VehicleChangeType::IdentityChange
        } else {
            VehicleChangeType::Update
        }
    });

    match record_vehicle_change_scoped(
        &s_data,
        change_type,
        effective_db_id,
        before_val.as_ref(),
        after_val.as_ref(),
        actor,
        payload.reason,
        payload.vehicle_uid.as_deref(),
        explicit_sangh.as_deref(),
    )
    .await
    {
        Ok(res) => HttpResponse::Ok().json(res),
        Err(err) => HttpResponse::InternalServerError().body(err),
    }
}

pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("", web::get().to(list_vehicle_histories))
        .route("/record", web::post().to(record_vehicle_history_endpoint))
        .route(
            "/{identifier}",
            web::get().to(get_vehicle_history_by_identifier),
        );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use crate::auth::Claims;
    use crate::roles::Roles;
    use actix_web::{http::StatusCode, test as actix_test, App};

    #[test]
    fn test_vehicle_history_linked_list_json_value_across_id_and_number_changes() {
        let mut chain = VehicleHistoryChain::new("VHIST-TEST-1".to_string());

        let v1 = json!({
            "VehicleId": "1001",
            "VehicleNumber": "BA-01-PA-1001",
            "VehicleType": "Truck"
        });
        chain.prepend_node(
            VehicleChangeType::Create,
            Some(10),
            None,
            Some(&v1),
            Some("admin@narayani.com".to_string()),
            Some("Initial registration".to_string()),
        );

        // Both VehicleId AND VehicleNumber change simultaneously
        let v2 = json!({
            "VehicleId": "9999",
            "VehicleNumber": "GA-02-KHA-9999",
            "VehicleType": "Container Truck"
        });
        chain.prepend_node(
            VehicleChangeType::IdentityChange,
            Some(10),
            Some(&v1),
            Some(&v2),
            Some("admin@narayani.com".to_string()),
            Some("Re-registered with new plate and ID".to_string()),
        );

        let as_json = chain.to_json_value();

        // Verify explicit linked list structure in JSON Value: head -> next -> null
        assert_eq!(as_json["vehicleUid"], "VHIST-TEST-1");
        assert_eq!(as_json["nodeCount"], 2);
        assert_eq!(as_json["head"]["sequence"], 2);
        assert_eq!(as_json["head"]["vehicleId"], "9999");
        assert_eq!(as_json["head"]["vehicleNumber"], "GA-02-KHA-9999");
        assert_eq!(as_json["head"]["next"]["sequence"], 1);
        assert_eq!(as_json["head"]["next"]["vehicleId"], "1001");
        assert_eq!(as_json["head"]["next"]["vehicleNumber"], "BA-01-PA-1001");
        assert!(as_json["head"]["next"]["next"].is_null());

        let diffs = as_json["head"]["changedFields"].as_array().unwrap();
        assert_eq!(diffs.len(), 3);

        // Roundtrip and lookup by both old and new ID/number/uid
        let parsed = VehicleHistoryChain::from_json_value(&as_json).unwrap();
        assert_eq!(parsed.traverse_nodes().len(), 2);
        assert!(parsed.matches_identifier(None, Some("1001"), None, None));
        assert!(parsed.matches_identifier(None, Some("9999"), None, None));
        assert!(parsed.matches_identifier(None, None, Some("BA01PA1001"), None));
        assert!(parsed.matches_identifier(None, None, Some("GA02KHA9999"), None));
        assert!(parsed.matches_identifier(Some(10), None, None, None));
        assert!(parsed.matches_identifier(None, None, None, Some("VHIST-TEST-1")));

        let (db_ids, vids, nums) = extract_all_identifiers_from_history(&as_json);
        assert_eq!(db_ids, vec![10]);
        assert!(vids.contains(&"1001".to_string()));
        assert!(vids.contains(&"9999".to_string()));
        assert!(nums.contains(&"BA01PA1001".to_string()));
        assert!(nums.contains(&"GA02KHA9999".to_string()));
    }

    #[actix_web::test]
    async fn test_vehicle_actions_and_history_endpoints_track_full_lifecycle() {
        let state = MockDbState::default();
        let (s_data, db_state) = create_mock_server_data_with_state(state).await;

        let make_admin_req = || {
            let req = actix_test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(Claims {
                sub: "admin@narayani.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: Roles::Admin,
                user_id: Some(1),
                jti: None,
                role_name: Some("Admin".to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        // 1. Create VehicleResource via actions::write -> creates VehicleHistoryResource node 1
        let create_resp = crate::actions::write(
            web::Path::from(ResourceName::VehicleResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "35930",
                    "VehicleNumber": "State-3-G-KK-8211",
                    "VehicleType": "Truck"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), StatusCode::OK);
        let created_vehicle: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(create_resp.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let v_db_id = created_vehicle.id.unwrap();

        // 2. Update VehicleResource changing BOTH VehicleId AND VehicleNumber -> prepends node 2
        let update_resp = crate::actions::update(
            web::Path::from((ResourceName::VehicleResource, v_db_id)),
            web::Json(DatabaseResource {
                id: Some(v_db_id),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "88888",
                    "VehicleNumber": "Province-3-01-KA-8888",
                    "VehicleType": "Heavy Truck"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(update_resp.status(), StatusCode::OK);

        let make_super_admin_req = || {
            let req = actix_test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(Claims {
                sub: "superadmin@narayani.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: Roles::SuperAdmin,
                user_id: Some(99),
                jti: None,
                role_name: Some("SuperAdmin".to_string()),
                tenant_id: None,
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        // 3. Tenant Admin is denied DELETE VehicleResource -> SuperAdmin deletes -> prepends node 3 (DELETE)
        let denied_delete = crate::actions::delete(
            web::Path::from((ResourceName::VehicleResource, v_db_id)),
            s_data.clone(),
            make_admin_req(),
        )
        .await;
        assert_eq!(denied_delete.status(), StatusCode::FORBIDDEN);

        let delete_resp = crate::actions::delete(
            web::Path::from((ResourceName::VehicleResource, v_db_id)),
            s_data.clone(),
            make_super_admin_req(),
        )
        .await;
        assert_eq!(delete_resp.status(), StatusCode::OK);

        // Verify exactly ONE VehicleHistoryResource exists in DB for this single vehicle
        {
            let guard = db_state.lock().await;
            let hist_rows = guard.tables.get("vehiclehistoryresource").unwrap();
            assert_eq!(hist_rows.len(), 1);
            let inner = hist_rows[0].inner_content.as_ref().unwrap();
            assert_eq!(inner["nodeCount"], 3);
            assert_eq!(inner["head"]["changeType"], "DELETE");
            assert_eq!(inner["head"]["next"]["changeType"], "UPDATE");
            assert_eq!(inner["head"]["next"]["vehicleId"], "88888");
            assert_eq!(inner["head"]["next"]["next"]["changeType"], "CREATE");
            assert_eq!(inner["head"]["next"]["next"]["vehicleId"], "35930");
            assert!(inner["head"]["next"]["next"]["next"].is_null());
        }

        // 4. Query HTTP endpoints using old ID, new ID, old number, and new number -> all return the same vehicleUid
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(web::scope("/api/v1/vehicles/history").configure(configure_routes)),
        )
        .await;

        let mut uids = Vec::new();
        for identifier in ["35930", "88888", "State-3-G-KK-8211", "Province-3-01-KA-8888"] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!("/api/v1/vehicles/history/{}", identifier))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "lookup failed for {identifier}");
            let hist_res: DatabaseResource = actix_test::read_body_json(resp).await;
            let uid = hist_res.inner_content.unwrap()["vehicleUid"]
                .as_str()
                .unwrap()
                .to_string();
            uids.push(uid);
        }
        assert!(uids.windows(2).all(|w| w[0] == w[1]));

        // 5. Explicitly link another identity change via POST /api/v1/vehicles/history/record
        let record_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/vehicles/history/record")
                .set_json(&json!({
                    "previousVehicleId": "88888",
                    "newVehicleId": "99999",
                    "newVehicleNumber": "Bagmati-01-GA-9999",
                    "reason": "Manual number plate transfer"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(record_resp.status(), StatusCode::OK);
        let updated_hist: DatabaseResource = actix_test::read_body_json(record_resp).await;
        let updated_inner = updated_hist.inner_content.unwrap();
        assert_eq!(updated_inner["vehicleUid"], uids[0]);
        assert_eq!(updated_inner["nodeCount"], 4);
        assert_eq!(updated_inner["head"]["changeType"], "IDENTITY_CHANGE");
        assert_eq!(updated_inner["head"]["vehicleId"], "99999");
        assert_eq!(updated_inner["head"]["next"]["changeType"], "DELETE");
    }

    #[test]
    fn test_detect_vehicle_number_only_change_classifications() {
        let base = json!({
            "VehicleId": "24631",
            "VehicleNumber": "Ga Pra 15-23-KHA-5555",
            "VehicleType": "Truck"
        });
        let alias = json!({
            "VehicleId": "24631",
            "VehicleNumber": "Province-4-15-23-KHA-5555",
            "VehicleType": "Truck"
        });
        let detected_alias =
            detect_vehicle_number_only_change(Some(&base), Some(&alias)).expect("alias change");
        assert_eq!(
            detected_alias.kind,
            VehicleNumberChangeKind::CanonicalFormatAlias
        );
        assert_eq!(
            detected_alias.previous_canonical.as_deref(),
            Some("Province-4-15-23-KHA-5555")
        );
        assert_eq!(
            detected_alias.new_canonical.as_deref(),
            Some("Province-4-15-23-KHA-5555")
        );

        let zonal_old = json!({
            "VehicleId": "1001",
            "VehicleNumber": "BA-23-KHA-5555",
            "VehicleType": "Truck"
        });
        let provincial_new = json!({
            "VehicleId": "1001",
            "VehicleNumber": "Province-3-01-23-KHA-5555",
            "VehicleType": "Truck"
        });
        let detected_z2p = detect_vehicle_number_only_change(Some(&zonal_old), Some(&provincial_new))
            .expect("zone-to-province transition");
        assert_eq!(
            detected_z2p.kind,
            VehicleNumberChangeKind::ZoneToProvinceTransition
        );

        let plate_changed = json!({
            "VehicleId": "1001",
            "VehicleNumber": "NA-04-KHA-9999",
            "VehicleType": "Truck"
        });
        let detected_plate =
            detect_vehicle_number_only_change(Some(&zonal_old), Some(&plate_changed))
                .expect("plate number changed");
        assert_eq!(
            detected_plate.kind,
            VehicleNumberChangeKind::PlateNumberChanged
        );

        // If another field also changed, it must NOT be classified as vehicle-number-only
        let multi_field_change = json!({
            "VehicleId": "1001",
            "VehicleNumber": "Province-3-01-23-KHA-5555",
            "VehicleType": "Heavy Truck"
        });
        assert!(detect_vehicle_number_only_change(Some(&zonal_old), Some(&multi_field_change)).is_none());

        let id_also_changed = json!({
            "VehicleId": "9999",
            "VehicleNumber": "Province-3-01-23-KHA-5555",
            "VehicleType": "Truck"
        });
        assert!(detect_vehicle_number_only_change(Some(&zonal_old), Some(&id_also_changed)).is_none());
    }

    #[actix_web::test]
    async fn test_actions_update_vehicle_number_only_detects_history_without_mutating_stored_format() {
        let state = MockDbState::default();
        let (s_data, db_state) = create_mock_server_data_with_state(state).await;

        let make_admin_req = || {
            let req = actix_test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(Claims {
                sub: "admin@narayani.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: Roles::Admin,
                user_id: Some(1),
                jti: None,
                role_name: Some("Admin".to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        // 1. Create vehicle with zonal plate
        let create_resp = crate::actions::write(
            web::Path::from(ResourceName::VehicleResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "77001",
                    "VehicleNumber": "BA-23-KHA-5555",
                    "VehicleType": "Truck"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), StatusCode::OK);
        let created_vehicle: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(create_resp.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let v_db_id = created_vehicle.id.unwrap();

        // 2. Update ONLY VehicleNumber -> should record VEHICLE_NUMBER_CHANGE without rewriting stored VehicleNumber format
        let update_resp = crate::actions::update(
            web::Path::from((ResourceName::VehicleResource, v_db_id)),
            web::Json(DatabaseResource {
                id: Some(v_db_id),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "77001",
                    "VehicleNumber": "Ba Pra 01-23-KHA-5555",
                    "VehicleType": "Truck"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(update_resp.status(), StatusCode::OK);

        // Verify stored VehicleResource preserves exact submitted format ("Ba Pra 01-23-KHA-5555")
        {
            let cache = s_data.cache.read().await;
            let cached_vehicle = cache.read(ResourceName::VehicleResource, v_db_id).unwrap();
            assert_eq!(
                cached_vehicle.inner_content.as_ref().unwrap()["VehicleNumber"],
                "Ba Pra 01-23-KHA-5555"
            );
        }

        // Verify VehicleHistoryResource captured VEHICLE_NUMBER_CHANGE & ZONE_TO_PROVINCE_TRANSITION
        {
            let guard = db_state.lock().await;
            let hist_rows = guard.tables.get("vehiclehistoryresource").unwrap();
            assert_eq!(hist_rows.len(), 1);
            let inner = hist_rows[0].inner_content.as_ref().unwrap();
            assert_eq!(inner["nodeCount"], 2);
            assert_eq!(inner["head"]["changeType"], "VEHICLE_NUMBER_CHANGE");
            assert_eq!(inner["head"]["numberChangeKind"], "ZONE_TO_PROVINCE_TRANSITION");
            assert_eq!(inner["head"]["canonicalVehicleNumber"], "Province-3-1-23-KHA-5555");
            let chain = VehicleHistoryChain::from_json_value(inner).unwrap();
            assert!(chain.has_vehicle_number_only_change());
        }

        // Verify HTTP history lookup works by canonical alias of the new plate ("Province-3-01-23-KHA-5555")
        // as well as old zonal plate ("Bagmati 23 KHA 5555")
        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(web::scope("/api/v1/vehicles/history").configure(configure_routes)),
        )
        .await;

        for alias in ["Province-3-01-23-KHA-5555", "Bagmati 23 KHA 5555"] {
            let encoded = alias.replace(' ', "%20");
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri(&format!("/api/v1/vehicles/history/{}", encoded))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "alias lookup failed for {alias}");
        }
    }

    #[actix_web::test]
    async fn test_vehicle_history_preserves_tags_and_sangh_branch_across_updates() {
        let state = MockDbState::default();
        let (s_data, db_state) = create_mock_server_data_with_state(state).await;

        let make_admin_req = || {
            let req = actix_test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(Claims {
                sub: "admin@narayani.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: Roles::Admin,
                user_id: Some(1),
                jti: None,
                role_name: Some("Admin".to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        // 1. Create vehicle with metadata.tags
        let create_resp = crate::actions::write(
            web::Path::from(ResourceName::VehicleResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "88001",
                    "VehicleNumber": "State-2-H1-OO-4545",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "metadata": {
                        "tags": ["blacklisted", "displaced"],
                        "isDisplaced": true
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), StatusCode::OK);
        let created_vehicle: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(create_resp.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let v_db_id = created_vehicle.id.unwrap();

        // 2. Partial/plate-only update omitting metadata.tags should still carry forward tags & preserve sangh_branch
        let update_resp = crate::actions::update(
            web::Path::from((ResourceName::VehicleResource, v_db_id)),
            web::Json(DatabaseResource {
                id: Some(v_db_id),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "88001",
                    "VehicleNumber": "Province-2-01-OO-4545",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(update_resp.status(), StatusCode::OK);

        // 3. Explicit tag update updates currentTags while retaining knownTags history
        let retag_resp = crate::actions::update(
            web::Path::from((ResourceName::VehicleResource, v_db_id)),
            web::Json(DatabaseResource {
                id: Some(v_db_id),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "88001",
                    "VehicleNumber": "Province-2-01-OO-4545",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "metadata": {
                        "tags": ["swoyam", "displaced"]
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            make_admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(retag_resp.status(), StatusCode::OK);

        {
            let guard = db_state.lock().await;
            let hist_rows = guard.tables.get("vehiclehistoryresource").unwrap();
            assert_eq!(hist_rows.len(), 1);
            assert_eq!(hist_rows[0].sangh_branch.as_deref(), Some("Loadboard sthaniya"));

            let inner = hist_rows[0].inner_content.as_ref().unwrap();
            assert_eq!(inner["nodeCount"], 3);
            assert_eq!(inner["currentTags"], json!(["swoyam", "displaced"]));
            assert_eq!(
                inner["knownTags"],
                json!(["blacklisted", "displaced", "swoyam"])
            );
            assert_eq!(inner["head"]["tags"], json!(["swoyam", "displaced"]));
            // Node 2 (plate update without explicit metadata.tags) carried forward node 1's tags
            assert_eq!(
                inner["head"]["next"]["tags"],
                json!(["blacklisted", "displaced"])
            );
            assert_eq!(
                inner["head"]["next"]["snapshot"]["metadata"]["tags"],
                json!(["blacklisted", "displaced"])
            );
        }
    }
}
