use crate::access::PermissionErrorHttpExt;
use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_web::{web, HttpMessage, HttpResponse};
use narayani_core::{extract_sangh_branch_from_resource, TenantContext};

use std::sync::Arc;

fn is_uncached_resource(resource_name: ResourceName) -> bool {
    matches!(
        resource_name,
        ResourceName::UserResource | ResourceName::PermissionResource
    )
}

pub fn is_super_admin(req: &actix_web::HttpRequest) -> bool {
    req.extensions()
        .get::<crate::auth::Claims>()
        .is_some_and(crate::auth::Claims::is_super_admin)
}

pub fn is_admin(req: &actix_web::HttpRequest) -> bool {
    req.extensions()
        .get::<crate::auth::Claims>()
        .is_some_and(|claims| {
            claims.role.is_admin_or_above()
                || crate::permissions::is_super_admin_role(&claims.effective_role_name())
        })
}

fn non_default_tenant_claim(claims: &crate::auth::Claims) -> Option<String> {
    let t = claims.tenant_id.as_deref()?.trim();
    if t.is_empty()
        || t.eq_ignore_ascii_case("default")
        || t.eq_ignore_ascii_case("platform")
    {
        None
    } else {
        Some(t.to_string())
    }
}

fn find_user_branch_in_cache(
    claims: &crate::auth::Claims,
    cache: &crate::cache::Cache,
) -> Option<String> {
    let users = cache.read_all(ResourceName::UserResource).ok()?;
    let matched = users.into_iter().find(|u| {
        if let Some(uid) = claims.user_id {
            if u.id == Some(uid) {
                return true;
            }
        }
        u.inner_content.as_ref().is_some_and(|inner| {
            inner
                .get("email")
                .or_else(|| inner.get("username"))
                .and_then(serde_json::Value::as_str)
                .is_some_and(|e| e.trim().eq_ignore_ascii_case(claims.sub.trim()))
        })
    })?;
    extract_sangh_branch_from_resource(matched)
}

fn requested_branch_filter(req: &actix_web::HttpRequest, query_branch: Option<&str>) -> Option<String> {
    if let Some(hdr) = req
        .headers()
        .get("X-Sangh-Branch")
        .or_else(|| req.headers().get("X-Tenant-Id"))
        .and_then(|v| v.to_str().ok())
    {
        let trimmed = hdr.trim();
        if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("all") {
            return Some(trimmed.to_string());
        }
    }
    query_branch
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(String::from)
}

pub fn resolve_request_tenant_context_from_cache(
    req: &actix_web::HttpRequest,
    cache: &crate::cache::Cache,
    query_branch: Option<&str>,
) -> TenantContext {
    let claims_opt = req.extensions().get::<crate::auth::Claims>().cloned();
    match claims_opt {
        None => {
            if let Some(hdr) = req
                .headers()
                .get("X-Sangh-Branch")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                TenantContext::tenant(hdr)
            } else {
                TenantContext::SuperAdmin
            }
        }
        Some(claims) if claims.is_super_admin() => {
            let filter = requested_branch_filter(req, query_branch);
            TenantContext::super_admin(filter.as_deref())
        }
        Some(claims) => {
            let branch = claims
                .effective_sangh_branch()
                .map(String::from)
                .or_else(|| find_user_branch_in_cache(&claims, cache))
                .or_else(|| non_default_tenant_claim(&claims))
                .unwrap_or_default();
            TenantContext::tenant(branch)
        }
    }
}

pub async fn resolve_request_tenant_context(
    req: &actix_web::HttpRequest,
    s_data: &ServerData,
) -> TenantContext {
    let claims_opt = req.extensions().get::<crate::auth::Claims>().cloned();
    match claims_opt {
        None => {
            if let Some(hdr) = req
                .headers()
                .get("X-Sangh-Branch")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                TenantContext::tenant(hdr)
            } else {
                TenantContext::SuperAdmin
            }
        }
        Some(claims) if claims.is_super_admin() => {
            let filter = requested_branch_filter(req, None);
            TenantContext::super_admin(filter.as_deref())
        }
        Some(claims) => {
            if let Some(sb) = claims.effective_sangh_branch() {
                return TenantContext::tenant(sb);
            }
            {
                let cache = s_data.cache.read().await;
                if let Some(b) = find_user_branch_in_cache(&claims, &cache) {
                    return TenantContext::tenant(b);
                }
            }
            if let Some(uid) = claims.user_id {
                if let Ok(u) = s_data.db.read_resource(ResourceName::UserResource, uid).await {
                    if let Some(b) = extract_sangh_branch_from_resource(&u) {
                        return TenantContext::tenant(b);
                    }
                }
            }
            if let Ok(users) = s_data.db.read_all_resource(ResourceName::UserResource).await {
                if let Some(matched) = users.iter().find(|u| {
                    u.inner_content.as_ref().is_some_and(|inner| {
                        inner
                            .get("email")
                            .or_else(|| inner.get("username"))
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|e| e.trim().eq_ignore_ascii_case(claims.sub.trim()))
                    })
                }) {
                    if let Some(b) = extract_sangh_branch_from_resource(matched) {
                        return TenantContext::tenant(b);
                    }
                }
            }
            TenantContext::tenant(non_default_tenant_claim(&claims).unwrap_or_default())
        }
    }
}

fn redact_sms_secrets_on_resource(res: &mut DatabaseResource, allow_secrets: bool) {
    if allow_secrets || res.resource_name != Some(ResourceName::SettingResource) {
        return;
    }
    fn redact_value(val: &mut serde_json::Value) {
        if let Some(obj) = val.as_object_mut() {
            for (k, v) in obj.iter_mut() {
                let kl = k.to_ascii_lowercase();
                if kl == "apikey"
                    || kl == "api_key"
                    || kl == "apisecret"
                    || kl == "api_secret"
                    || kl == "smsapikey"
                    || kl == "smsapisecret"
                {
                    if let Some(s) = v.as_str() {
                        if !s.trim().is_empty() {
                            *v = serde_json::Value::String("[REDACTED]".to_string());
                        }
                    }
                } else {
                    redact_value(v);
                }
            }
        } else if let Some(arr) = val.as_array_mut() {
            for item in arr.iter_mut() {
                redact_value(item);
            }
        }
    }
    if let Some(ref mut inner) = res.inner_content {
        redact_value(inner);
    }
}

fn user_payload_targets_super_admin(inner: &serde_json::Value) -> bool {
    inner
        .get("role")
        .or_else(|| inner.get("userRole"))
        .or_else(|| inner.get("user_role"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .is_some_and(crate::permissions::is_super_admin_role)
}

const DEFAULT_READ_ALL_BATCH_SIZE: usize = 25;

#[derive(Debug, serde::Deserialize, Default)]
struct ReadAllQuery {
    batch_size: Option<String>,
    #[serde(rename = "batchSize")]
    batch_size_camel: Option<String>,
}

fn parse_read_all_batch_size(
    path_batch_size: Option<&str>,
    req: &actix_web::HttpRequest,
) -> Result<usize, &'static str> {
    let q = web::Query::<ReadAllQuery>::from_query(req.query_string())
        .map(|q| q.into_inner())
        .unwrap_or_default();
    let raw = path_batch_size
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            q.batch_size
                .as_deref()
                .or(q.batch_size_camel.as_deref())
                .map(str::trim)
        });
    match raw {
        None | Some("") => Ok(DEFAULT_READ_ALL_BATCH_SIZE),
        Some(s) if s.eq_ignore_ascii_case("none") || s.eq_ignore_ascii_case("null") => {
            Ok(DEFAULT_READ_ALL_BATCH_SIZE)
        }
        Some(s) => match s.parse::<usize>() {
            Ok(n) if n > 0 => Ok(n),
            _ => Err("Invalid batch_size: must be a positive integer"),
        },
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadAllItemMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sangh_branch: Option<String>,
    content_keys: Vec<String>,
    has_external_content: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadAllMetadataEvent {
    resource_name: String,
    total_items: usize,
    batch_size: usize,
    total_batches: usize,
    ids: Vec<i32>,
    sangh_branches: Vec<String>,
    content_keys: Vec<String>,
    item_metadata: Vec<ReadAllItemMetadata>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadAllDataEvent {
    resource_name: String,
    batch_index: usize,
    total_batches: usize,
    batch_size: usize,
    count: usize,
    offset: usize,
    has_more: bool,
    items: Vec<DatabaseResource>,
}

fn build_read_all_sse_response(
    resource_name: ResourceName,
    mut items: Vec<DatabaseResource>,
    batch_size: usize,
) -> HttpResponse {
    use actix_web::{error::ErrorInternalServerError, http::header, Error};
    use bytes::Bytes;
    use futures_util::stream;
    use std::collections::BTreeSet;

    items.sort_by_key(|r| r.id.unwrap_or(i32::MAX));
    let total_items = items.len();
    let effective_batch_size = batch_size.max(1);
    let total_batches = total_items.div_ceil(effective_batch_size);
    let resource_name_str = resource_name.to_string();

    let mut ids = Vec::with_capacity(total_items);
    let mut branches_set = BTreeSet::new();
    let mut all_keys_set = BTreeSet::new();
    let mut item_metadata = Vec::with_capacity(total_items);

    for item in &items {
        if let Some(id) = item.id {
            ids.push(id);
        }
        let branch = extract_sangh_branch_from_resource(item);
        if let Some(ref b) = branch {
            branches_set.insert(b.clone());
        }
        let mut item_keys = Vec::new();
        if let Some(serde_json::Value::Object(ref map)) = item.inner_content {
            for k in map.keys() {
                all_keys_set.insert(k.clone());
                item_keys.push(k.clone());
            }
            item_keys.sort();
        }
        item_metadata.push(ReadAllItemMetadata {
            id: item.id,
            sangh_branch: branch,
            content_keys: item_keys,
            has_external_content: item.external_content.is_some(),
        });
    }

    let metadata_payload = ReadAllMetadataEvent {
        resource_name: resource_name_str.clone(),
        total_items,
        batch_size: effective_batch_size,
        total_batches,
        ids,
        sangh_branches: branches_set.into_iter().collect(),
        content_keys: all_keys_set.into_iter().collect(),
        item_metadata,
    };

    items.reverse();

    enum ReadAllSsePhase {
        Metadata(Option<ReadAllMetadataEvent>),
        Data {
            batch_index: usize,
            offset: usize,
            next_event_id: usize,
        },
        Done,
    }

    let sse_stream = stream::unfold(
        (ReadAllSsePhase::Metadata(Some(metadata_payload)), items),
        move |(phase, mut remaining)| {
            let resource_name_str = resource_name_str.clone();
            async move {
                match phase {
                    ReadAllSsePhase::Metadata(mut opt) => {
                        let meta = opt.take()?;
                        let frame = serde_json::to_string(&meta)
                            .map(|json| {
                                Bytes::from(format!("id: 1\nevent: metadata\ndata: {json}\n\n"))
                            })
                            .map_err(ErrorInternalServerError);
                        Some((
                            frame,
                            (
                                ReadAllSsePhase::Data {
                                    batch_index: 1,
                                    offset: 0,
                                    next_event_id: 2,
                                },
                                remaining,
                            ),
                        ))
                    }
                    ReadAllSsePhase::Data {
                        batch_index,
                        offset,
                        next_event_id,
                    } => {
                        if remaining.is_empty() {
                            return None;
                        }
                        if batch_index > 1 {
                            tokio::task::yield_now().await;
                        }
                        let take = remaining.len().min(effective_batch_size);
                        let split_at = remaining.len() - take;
                        let mut batch: Vec<DatabaseResource> =
                            remaining.drain(split_at..).collect();
                        batch.reverse();
                        let count = batch.len();
                        let has_more = !remaining.is_empty();
                        let batch_event = ReadAllDataEvent {
                            resource_name: resource_name_str,
                            batch_index,
                            total_batches,
                            batch_size: effective_batch_size,
                            count,
                            offset,
                            has_more,
                            items: batch,
                        };
                        let frame = serde_json::to_string(&batch_event)
                            .map(|json| {
                                Bytes::from(format!(
                                    "id: {next_event_id}\nevent: data\ndata: {json}\n\n"
                                ))
                            })
                            .map_err(ErrorInternalServerError);
                        let next_phase = if has_more {
                            ReadAllSsePhase::Data {
                                batch_index: batch_index + 1,
                                offset: offset + count,
                                next_event_id: next_event_id + 1,
                            }
                        } else {
                            ReadAllSsePhase::Done
                        };
                        Some((frame, (next_phase, remaining)))
                    }
                    ReadAllSsePhase::Done => None,
                }
            }
        },
    );

    HttpResponse::Ok()
        .insert_header((header::CONTENT_TYPE, "text/event-stream; charset=utf-8"))
        .insert_header((header::CACHE_CONTROL, "no-cache, no-store, no-transform"))
        .insert_header((header::CONTENT_ENCODING, "identity"))
        .insert_header(("X-Accel-Buffering", "no"))
        .insert_header(("X-Batch-Size", effective_batch_size.to_string()))
        .insert_header(("X-Total-Items", total_items.to_string()))
        .insert_header(("X-Total-Batches", total_batches.to_string()))
        .streaming::<_, Error>(sse_stream)
}

async fn read_uncached_resource_from_db(
    resource_name: ResourceName,
    id: Option<String>,
    s_data: &ServerData,
    tenant_ctx: &TenantContext,
    resource_label: &str,
    resource_id_log: Option<String>,
    read_all_batch_size: Option<usize>,
) -> (HttpResponse, String, Option<String>, Option<String>) {
    if id.as_deref().is_some_and(|s| s.eq_ignore_ascii_case("all")) {
        let mut db_resources = match s_data
            .db
            .read_all_resource_scoped(resource_name, tenant_ctx)
            .await
        {
            Ok(resources) => resources,
            Err(err) => {
                let msg = format!("Failed to read {}: {:?}", resource_label, err);
                return (
                    HttpResponse::InternalServerError().body(msg.clone()),
                    resource_label.to_string(),
                    resource_id_log,
                    Some(msg),
                );
            }
        };

        if !tenant_ctx.is_super_admin() && resource_name == ResourceName::UserResource {
            db_resources.retain(|u| {
                !u.inner_content
                    .as_ref()
                    .is_some_and(user_payload_targets_super_admin)
            });
        }

        if db_resources.is_empty() {
            return (
                HttpResponse::NotFound().body(format!(
                    "No resources found for resource name: {} in database",
                    resource_label
                )),
                resource_label.to_string(),
                resource_id_log,
                Some(format!("No {} rows found", resource_label)),
            );
        }
        let count = db_resources.len();
        let batch_size = read_all_batch_size.unwrap_or(DEFAULT_READ_ALL_BATCH_SIZE);
        return (
            build_read_all_sse_response(resource_name, db_resources, batch_size),
            resource_label.to_string(),
            resource_id_log,
            Some(format!("Read {} {} row(s)", count, resource_label)),
        );
    }

    let parsed_id: i32 = match id {
        Some(id_str) => match id_str.parse() {
            Ok(i) => i,
            Err(_) => {
                return (
                    HttpResponse::BadRequest().body("Invalid ID format"),
                    resource_label.to_string(),
                    resource_id_log,
                    Some("Invalid ID format".to_string()),
                );
            }
        },
        None => {
            return (
                HttpResponse::BadRequest().body("ID is required for reading a resource"),
                resource_label.to_string(),
                resource_id_log,
                Some("Missing ID".to_string()),
            );
        }
    };

    let db_resource = match s_data
        .db
        .read_resource_scoped(resource_name, parsed_id, tenant_ctx)
        .await
    {
        Ok(resource) => resource,
        Err(err) => {
            let msg = format!("Failed to read {}: {:?}", resource_label, err);
            return (
                HttpResponse::InternalServerError().body(msg.clone()),
                resource_label.to_string(),
                resource_id_log,
                Some(msg),
            );
        }
    };

    if db_resource.id.is_none()
        || (!tenant_ctx.is_super_admin()
            && resource_name == ResourceName::UserResource
            && db_resource
                .inner_content
                .as_ref()
                .is_some_and(user_payload_targets_super_admin))
    {
        return (
            HttpResponse::NotFound().body(format!("Resource not found for id: {}", parsed_id)),
            resource_label.to_string(),
            resource_id_log,
            Some(format!("{} {} not found", resource_label, parsed_id)),
        );
    }

    (
        HttpResponse::Ok().json(db_resource),
        resource_label.to_string(),
        resource_id_log,
        Some(format!("Read {} {}", resource_label, parsed_id)),
    )
}

pub async fn search(
    path: web::Path<(String, String, String, String)>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (resource_name, search_item, search_query, limit) = path.into_inner();
    let is_super_admin_caller = is_super_admin(&req);
    let (response, resource_label, details, metadata, policy_denied) = search_inner(
        resource_name,
        search_item,
        search_query,
        limit,
        is_super_admin_caller,
        &req,
        &s_data,
    )
    .await;

    crate::log::record_http_action_async(
        Some(&req),
        crate::log::ResourceActionKind::Search,
        Some(resource_label.clone()),
        None,
        response.status().as_u16(),
        started_at,
        details.clone(),
        metadata.clone(),
    );

    if response.status() == actix_web::http::StatusCode::FORBIDDEN && !policy_denied {
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::AccessControl,
            action: crate::audit::AuditAction::AccessDenied,
            status_code: response.status().as_u16(),
            started_at: Some(started_at),
            resource_name: Some(resource_label),
            summary: details.unwrap_or_else(|| "Search access denied".to_string()),
            metadata,
            ..Default::default()
        });
    }

    response
}

async fn search_inner(
    resource_name_raw: String,
    search_item: String,
    search_query: String,
    limit: String,
    is_super_admin_caller: bool,
    req: &actix_web::HttpRequest,
    s_data: &Arc<ServerData>,
) -> (
    HttpResponse,
    String,
    Option<String>,
    Option<serde_json::Value>,
    bool,
) {
    let resource_name: ResourceName = match ResourceName::from_str_case_insensitive(&resource_name_raw) {
        Some(r) => r,
        None => {
            return (
                HttpResponse::BadRequest().body("Invalid resource name"),
                resource_name_raw,
                Some("Invalid resource name".to_string()),
                None,
                false,
            );
        }
    };

    let policy_outcome = crate::permissions::enforce_request_permission(
        req,
        s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::READ,
        crate::permissions::extract_branch_id_from_req(req),
    )
    .await;

    match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { message, .. } => {
            return (
                HttpResponse::Forbidden().body(message.clone()),
                resource_name.to_string(),
                Some(message),
                None,
                true,
            );
        }
        crate::permissions::PermissionCheckOutcome::Allowed { .. } => {}
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if resource_name == ResourceName::UserResource
                || resource_name == ResourceName::PermissionResource
            {
                return (
                    HttpResponse::Forbidden().body(format!(
                        "Search forbidden in {:?} is forbidden",
                        resource_name
                    )),
                    resource_name.to_string(),
                    Some(format!("Search forbidden in {:?}", resource_name)),
                    None,
                    false,
                );
            } else if (resource_name == ResourceName::ActionLogsResource
                || resource_name == ResourceName::AuditTrailResource)
                && !is_super_admin_caller
            {
                let label = resource_name.to_string();
                return (
                    HttpResponse::Forbidden().body(format!("Access to {} is forbidden", label)),
                    label.clone(),
                    Some(format!("Non-SuperAdmin search {} rejected", label)),
                    None,
                    false,
                );
            }
        }
    }

    let resource_label = resource_name.to_string();
    let ulimit: usize = if limit == "all" {
        usize::MAX
    } else {
        match limit.parse() {
            Ok(i) => i,
            Err(_) => {
                return (
                    HttpResponse::BadRequest().body("Invalid limit"),
                    resource_label,
                    Some("Invalid limit".to_string()),
                    None,
                    false,
                );
            }
        }
    };

    let tenant_ctx = resolve_request_tenant_context(req, s_data).await;

    if !is_uncached_resource(resource_name) && !s_data.cache.read().await.is_fully_loaded(resource_name) {
        if let Ok(db_resources) = s_data.db.read_all_resource(resource_name).await {
            let mut cache = s_data.cache.write().await;
            for resource in db_resources {
                if let Some(rid) = resource.id {
                    cache.write(resource_name, rid, resource);
                }
            }
            cache.mark_fully_loaded(resource_name);
        }
    }

    if resource_name == ResourceName::VehicleResource
        && !s_data
            .cache
            .read()
            .await
            .is_fully_loaded(ResourceName::VehicleHistoryResource)
    {
        if let Ok(hist_resources) = s_data
            .db
            .read_all_resource(ResourceName::VehicleHistoryResource)
            .await
        {
            let mut cache = s_data.cache.write().await;
            for hist in hist_resources {
                if let Some(hid) = hist.id {
                    cache.write(ResourceName::VehicleHistoryResource, hid, hist);
                }
            }
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        }
    }

    let cache = s_data.cache.read().await;
    let mut db_resources = cache.search_innercontent_scoped(
        resource_name,
        &search_item,
        &search_query,
        ulimit,
        &tenant_ctx,
    );
    if resource_name == ResourceName::SettingResource && !is_super_admin_caller {
        for r in &mut db_resources.0 {
            redact_sms_secrets_on_resource(r, false);
        }
    }
    let result_count = db_resources.1;
    let metadata = Some(serde_json::json!({
        "searchItem": search_item,
        "searchQuery": search_query,
        "limit": limit,
        "resultCount": result_count,
    }));

    if result_count == 0 {
        (
            HttpResponse::NotFound().body(format!(
                "No resources found for search query: {}",
                search_query
            )),
            resource_label,
            Some(format!("No results for '{}'", search_query)),
            metadata,
            false,
        )
    } else {
        (
            HttpResponse::Ok().json(db_resources),
            resource_label,
            Some(format!("Matched {} resource(s)", result_count)),
            metadata,
            false,
        )
    }
}

pub async fn update(
    path: web::Path<(ResourceName, i32)>,
    db_resource: web::Json<DatabaseResource>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (resource_name, id) = path.into_inner();
    let resource_label = resource_name.to_string();
    let resource_id = Some(id.to_string());
    let (response, details, before_state, after_state, policy_denied, audit_required) =
        update_inner(resource_name, id, db_resource.into_inner(), &req, s_data).await;

    let status_code = response.status().as_u16();
    crate::log::record_http_action_async(
        Some(&req),
        crate::log::ResourceActionKind::Update,
        Some(resource_label.clone()),
        resource_id.clone(),
        status_code,
        started_at,
        details.clone(),
        None,
    );

    if !policy_denied {
        let audit_action = if status_code == actix_web::http::StatusCode::FORBIDDEN.as_u16() {
            crate::audit::AuditAction::AccessDenied
        } else if resource_name == ResourceName::PermissionResource {
            crate::audit::AuditAction::PermissionUpdate
        } else {
            crate::audit::AuditAction::Update
        };
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::for_resource(resource_name),
            action: audit_action,
            status_code,
            started_at: Some(started_at),
            resource_name: Some(resource_label.clone()),
            resource_id,
            summary: details.unwrap_or_else(|| format!("Updated {} {}", resource_label, id)),
            before_state,
            after_state,
            metadata: if audit_required {
                Some(serde_json::json!({ "auditRequired": true }))
            } else {
                None
            },
            ..Default::default()
        });
    }

    response
}

async fn update_inner(
    resource_name: ResourceName,
    id: i32,
    mut db_resource: DatabaseResource,
    req: &actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> (
    HttpResponse,
    Option<String>,
    Option<serde_json::Value>,
    Option<serde_json::Value>,
    bool,
    bool,
) {
    if resource_name == ResourceName::AuditTrailResource {
        let msg = if is_super_admin(req) {
            "AuditTrailResource is immutable and cannot be modified"
        } else {
            "Access to AuditTrailResource is forbidden"
        };
        return (
            HttpResponse::Forbidden().body(msg),
            Some(msg.to_string()),
            None,
            None,
            false,
            false,
        );
    }

    let actor_email = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    let branch_id = db_resource
        .inner_content
        .as_ref()
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| crate::permissions::extract_branch_id_from_req(req));

    let policy_outcome = crate::permissions::enforce_request_permission(
        req,
        &s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::UPDATE,
        branch_id,
    )
    .await;

    let audit_required = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { message, .. } => {
            return (
                HttpResponse::Forbidden().body(message.clone()),
                Some(message),
                None,
                None,
                true,
                false,
            );
        }
        crate::permissions::PermissionCheckOutcome::Allowed { audit_required, .. } => {
            audit_required
        }
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => false,
    };
    let is_legacy = matches!(
        policy_outcome,
        crate::permissions::PermissionCheckOutcome::FallbackLegacy
    );

    let tenant_ctx = resolve_request_tenant_context(req, &s_data).await;

    if resource_name == ResourceName::PermissionResource {
        if is_legacy && !is_super_admin(req) {
            return (
                HttpResponse::Forbidden().body("SuperAdmin access required to update PermissionResource"),
                Some("Non-SuperAdmin update PermissionResource rejected".to_string()),
                None,
                None,
                false,
                audit_required,
            );
        }

        let Some(inner_val) = db_resource.inner_content.clone() else {
            return (
                HttpResponse::BadRequest().body("PermissionResource inner_content is required"),
                Some("PermissionResource inner_content missing".to_string()),
                None,
                None,
                false,
                audit_required,
            );
        };

        if crate::permissions::is_role_permission_payload(&inner_val) {
            let mut policy: crate::permissions::RolePermissionPolicy =
                match serde_json::from_value(inner_val) {
                    Ok(p) => p,
                    Err(err) => {
                        let msg = format!("Invalid PermissionResource inner_content: {}", err);
                        return (
                            HttpResponse::BadRequest().body(msg.clone()),
                            Some(msg),
                            None,
                            None,
                            false,
                            audit_required,
                        );
                    }
                };
            if policy.updated_by.is_none() {
                policy.updated_by = req
                    .extensions()
                    .get::<crate::auth::Claims>()
                    .and_then(|c| c.user_id);
            }
            return match crate::permissions::update_role_policy_in_db(
                &s_data,
                id,
                policy,
                db_resource.external_content,
            )
            .await
            {
                Ok((before, updated)) => {
                    let before_val = before.and_then(|b| serde_json::to_value(b).ok());
                    let after_val = serde_json::to_value(&updated.inner_content).ok();
                    (
                        HttpResponse::Ok().json(format!("Resource updated with id: {}", id)),
                        Some(format!(
                            "Updated role PermissionResource {} ({})",
                            id, updated.inner_content.role
                        )),
                        before_val,
                        after_val,
                        false,
                        audit_required,
                    )
                }
                Err(err) => (
                    err.to_http_response(),
                    Some(format!("{err:?}")),
                    None,
                    None,
                    false,
                    audit_required,
                ),
            };
        }

        let mut perm_inner: crate::access::PermissionInnerContent =
            match serde_json::from_value(inner_val) {
                Ok(parsed) => parsed,
                Err(err) => {
                    let msg = format!("Invalid PermissionResource inner_content: {}", err);
                    return (
                        HttpResponse::BadRequest().body(msg.clone()),
                        Some(msg),
                        None,
                        None,
                        false,
                        audit_required,
                    );
                }
            };
        perm_inner.sthaniya_branch =
            crate::access::normalize_optional_branch(perm_inner.sthaniya_branch);

        match crate::access::find_user_by_id_in_db(&s_data.db, perm_inner.user_id).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                let msg = format!("UserResource with id {} not found", perm_inner.user_id);
                return (
                    HttpResponse::NotFound().body(msg.clone()),
                    Some(msg),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
            Err(err) => {
                let msg = format!("Failed to verify user for PermissionResource: {:?}", err);
                return (
                    HttpResponse::InternalServerError().body(msg.clone()),
                    Some(msg),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
        }

        let before_state =
            match crate::access::find_permission_by_user_id_in_db(&s_data.db, perm_inner.user_id)
                .await
            {
                Ok(Some(existing)) if existing.id != Some(id) => {
                    let msg = format!(
                        "PermissionResource already exists for userId {} (1:1 mapping enforced)",
                        perm_inner.user_id
                    );
                    return (
                        HttpResponse::Conflict().body(msg.clone()),
                        Some(msg),
                        None,
                        None,
                        false,
                        audit_required,
                    );
                }
                Ok(Some(existing)) => serde_json::to_value(&existing.inner_content).ok(),
                Ok(None) => None,
                Err(err) => {
                    return (
                        HttpResponse::InternalServerError().body(err.clone()),
                        Some(err),
                        None,
                        None,
                        false,
                        audit_required,
                    );
                }
            };

        let target_user_id = perm_inner.user_id;
        let stored_res =
            crate::access::PermissionResource::new(Some(id), perm_inner, db_resource.external_content)
                .to_database_resource();
        let after_state = stored_res.inner_content.clone();

        if let Err(err) = s_data
            .db
            .update_resource(resource_name, id, &stored_res)
            .await
        {
            let msg = format!("Failed to update resource: {:?}", err);
            return (
                HttpResponse::InternalServerError().body(msg.clone()),
                Some(msg),
                before_state,
                None,
                false,
                audit_required,
            );
        }

        {
            let mut cache = s_data.cache.write().await;
            if crate::access::is_user_logged_in_cache(&cache, target_user_id) {
                crate::access::remove_user_permissions_from_cache(&mut cache, target_user_id);
                cache.write(resource_name, id, stored_res);
            } else if let Some(entries) = cache.cache.get_mut(&ResourceName::PermissionResource) {
                entries.remove(&id);
            }
        }

        return (
            HttpResponse::Ok().json(format!("Resource updated with id: {}", id)),
            Some(format!("Updated PermissionResource {}", id)),
            before_state,
            after_state,
            false,
            audit_required,
        );
    }

    if is_legacy
        && (resource_name == ResourceName::BillingRuleResource
            || resource_name == ResourceName::BranchResource)
        && !is_super_admin(req)
    {
        let label = resource_name.to_string();
        return (
            HttpResponse::Forbidden().body(format!("Only SuperAdmin can modify {}", label)),
            Some(format!("Non-SuperAdmin update {} rejected", label)),
            None,
            None,
            false,
            audit_required,
        );
    }

    if is_legacy && resource_name == ResourceName::ActionLogsResource && !is_super_admin(req) {
        return (
            HttpResponse::Forbidden().body("Access to ActionLogsResource is forbidden"),
            Some("Non-SuperAdmin update ActionLogsResource rejected".to_string()),
            None,
            None,
            false,
            audit_required,
        );
    }

    if resource_name == ResourceName::MemberResource
        && db_resource
            .inner_content
            .as_ref()
            .is_some_and(crate::dashboard_statistics::is_member_displaced)
    {
        let displaced_enabled = {
            let cache = s_data.cache.read().await;
            crate::settings::is_displaced_tagging_enabled_in_cache(&cache)
        };
        if !displaced_enabled {
            return (
                HttpResponse::Forbidden().body("Displaced tagging is disabled in SettingResource"),
                Some("Displaced MemberResource update rejected".to_string()),
                None,
                None,
                false,
                audit_required,
            );
        }
    }

    let mut before_state: Option<serde_json::Value> = if !is_uncached_resource(resource_name) {
        let cached = s_data
            .cache
            .read()
            .await
            .read(resource_name, id);
        if let Some(ref existing) = cached {
            if !tenant_ctx.allows_resource(existing) {
                return (
                    HttpResponse::Forbidden().body("Forbidden: resource belongs to another sanghBranch tenant"),
                    Some("Cross-tenant update rejected".to_string()),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
        }
        cached.and_then(|r| r.inner_content)
    } else {
        None
    };

    if resource_name == ResourceName::UserResource {
        if is_legacy && !is_admin(req) {
            return (
                HttpResponse::Forbidden().body("Access to UserResource is forbidden"),
                Some("Non-admin update UserResource rejected".to_string()),
                None,
                None,
                false,
                audit_required,
            );
        }
        if !tenant_ctx.is_super_admin()
            && db_resource
                .inner_content
                .as_ref()
                .is_some_and(user_payload_targets_super_admin)
        {
            return (
                HttpResponse::Forbidden().body("Only SuperAdmin can assign SuperAdmin role"),
                Some("Tenant admin SuperAdmin promotion rejected".to_string()),
                None,
                None,
                false,
                audit_required,
            );
        }
        if let Ok(resource) = s_data.db.read_resource(ResourceName::UserResource, id).await {
            if resource.id.is_some() && !tenant_ctx.allows_resource(&resource) {
                return (
                    HttpResponse::Forbidden().body("Forbidden: cannot update user in another sanghBranch"),
                    Some("Cross-tenant user update rejected".to_string()),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
            if !tenant_ctx.is_super_admin()
                && resource
                    .inner_content
                    .as_ref()
                    .is_some_and(user_payload_targets_super_admin)
            {
                return (
                    HttpResponse::Forbidden().body("Only SuperAdmin can modify a SuperAdmin account"),
                    Some("Tenant admin modifying SuperAdmin rejected".to_string()),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
            let caller_email = {
                let extensions = req.extensions();
                extensions
                    .get::<crate::auth::Claims>()
                    .map(|c| c.sub.clone())
            };
            if let Some(caller_email) = caller_email {
                if let Some(inner_content) = &resource.inner_content {
                    if let Some(email) = inner_content.get("email") {
                        if email == &caller_email {
                            return (
                                HttpResponse::Forbidden().body("Admin cannot update oneself"),
                                Some("Admin self-update rejected".to_string()),
                                None,
                                None,
                                false,
                                audit_required,
                            );
                        }
                    }
                }
            }
            before_state = resource.inner_content;
        }
    }

    if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut db_resource) {
        return (
            HttpResponse::Forbidden().body(msg.clone()),
            Some(msg),
            before_state,
            None,
            false,
            audit_required,
        );
    }

    if let Err(err) = s_data
        .db
        .update_resource_scoped(resource_name, id, &db_resource, &tenant_ctx)
        .await
    {
        let msg = format!("Failed to update resource: {:?}", err);
        return (
            HttpResponse::InternalServerError().body(msg.clone()),
            Some(msg),
            before_state,
            None,
            false,
            audit_required,
        );
    }

    let updated_resource = DatabaseResource {
        id: Some(id),
        resource_name: Some(resource_name),
        ..db_resource
    };
    let after_state = updated_resource.inner_content.clone();

    if resource_name == ResourceName::UserResource {
        if let Some(ref inner_content) = updated_resource.inner_content {
            if let Err(err) =
                crate::access::sync_permission_on_user_update(&s_data, id, inner_content).await
            {
                eprintln!(
                    "Failed to sync PermissionResource on UserResource {} update: {}",
                    id, err
                );
            }
        }
    }

    if !is_uncached_resource(resource_name) {
        let mut cache = s_data.cache.write().await;
        cache.write(resource_name, id, updated_resource);
    }
    crate::reports::sync_report_projection(&s_data, resource_name, id, false).await;

    if resource_name == ResourceName::VehicleResource {
        if let Err(err) = crate::vehicle_history::record_vehicle_change(
            &s_data,
            crate::vehicle_history::VehicleChangeType::Update,
            Some(id),
            before_state.as_ref(),
            after_state.as_ref(),
            actor_email,
            None,
            None,
        )
        .await
        {
            eprintln!(
                "Failed to record VehicleHistoryResource on VehicleResource {} update: {}",
                id, err
            );
        }
    }

    (
        HttpResponse::Ok().json(format!("Resource updated with id: {}", id)),
        Some(format!("Updated {} with id {}", resource_name.to_string(), id)),
        before_state,
        after_state,
        false,
        audit_required,
    )
}

pub async fn write(
    path: web::Path<ResourceName>,
    db_resource: web::Json<DatabaseResource>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let resource_name = path.into_inner();
    let resource_label = resource_name.to_string();
    let (response, created_id, details, after_state, policy_denied, audit_required) =
        write_inner(resource_name, db_resource.into_inner(), &req, s_data).await;

    let status_code = response.status().as_u16();
    crate::log::record_http_action_async(
        Some(&req),
        crate::log::ResourceActionKind::Create,
        Some(resource_label.clone()),
        created_id.clone(),
        status_code,
        started_at,
        details.clone(),
        None,
    );

    // Avoid self-referential audit recursion on successful direct writes to AuditTrailResource
    if !policy_denied
        && !(resource_name == ResourceName::AuditTrailResource && (200..300).contains(&status_code))
    {
        let audit_action = if status_code == actix_web::http::StatusCode::FORBIDDEN.as_u16() {
            crate::audit::AuditAction::AccessDenied
        } else if resource_name == ResourceName::PermissionResource {
            crate::audit::AuditAction::PermissionGrant
        } else {
            crate::audit::AuditAction::Create
        };
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::for_resource(resource_name),
            action: audit_action,
            status_code,
            started_at: Some(started_at),
            resource_name: Some(resource_label.clone()),
            resource_id: created_id,
            summary: details.unwrap_or_else(|| format!("Create {}", resource_label)),
            after_state,
            metadata: if audit_required {
                Some(serde_json::json!({ "auditRequired": true }))
            } else {
                None
            },
            ..Default::default()
        });
    }

    response
}

async fn write_inner(
    resource_name: ResourceName,
    mut db_resource: DatabaseResource,
    req: &actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> (
    HttpResponse,
    Option<String>,
    Option<String>,
    Option<serde_json::Value>,
    bool,
    bool,
) {
    let actor_email = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    let branch_id = db_resource
        .inner_content
        .as_ref()
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| crate::permissions::extract_branch_id_from_req(req));

    let policy_outcome = crate::permissions::enforce_request_permission(
        req,
        &s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::CREATE,
        branch_id,
    )
    .await;

    let audit_required = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { message, .. } => {
            return (
                HttpResponse::Forbidden().body(message.clone()),
                None,
                Some(message),
                None,
                true,
                false,
            );
        }
        crate::permissions::PermissionCheckOutcome::Allowed { audit_required, .. } => {
            audit_required
        }
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => false,
    };
    let is_legacy = matches!(
        policy_outcome,
        crate::permissions::PermissionCheckOutcome::FallbackLegacy
    );

    let tenant_ctx = resolve_request_tenant_context(req, &s_data).await;

    if resource_name == ResourceName::PermissionResource {
        if is_legacy && !is_super_admin(req) {
            return (
                HttpResponse::Forbidden().body("SuperAdmin access required to create PermissionResource"),
                None,
                Some("Non-SuperAdmin create PermissionResource rejected".to_string()),
                None,
                false,
                audit_required,
            );
        }

        let Some(inner_val) = db_resource.inner_content.clone() else {
            return (
                HttpResponse::BadRequest().body("PermissionResource inner_content is required"),
                None,
                Some("PermissionResource inner_content missing".to_string()),
                None,
                false,
                audit_required,
            );
        };

        if crate::permissions::is_role_permission_payload(&inner_val) {
            let mut policy: crate::permissions::RolePermissionPolicy =
                match serde_json::from_value(inner_val) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        let msg = format!("Invalid PermissionResource inner_content: {}", err);
                        return (
                            HttpResponse::BadRequest().body(msg.clone()),
                            None,
                            Some(msg),
                            None,
                            false,
                            audit_required,
                        );
                    }
                };
            let caller_id = req
                .extensions()
                .get::<crate::auth::Claims>()
                .and_then(|c| c.user_id);
            if policy.created_by.is_none() {
                policy.created_by = caller_id;
            }
            if policy.updated_by.is_none() {
                policy.updated_by = caller_id;
            }
            return match crate::permissions::create_role_policy_in_db(
                &s_data,
                policy,
                db_resource.external_content.clone(),
            )
            .await
            {
                Ok(created) => {
                    let perm_id_str = created.id.map(|i| i.to_string());
                    let db_res = created.to_database_resource();
                    let after_state = db_res.inner_content.clone();
                    (
                        HttpResponse::Ok().json(db_res),
                        perm_id_str.clone(),
                        Some(format!(
                            "Created role PermissionResource {:?} ({})",
                            perm_id_str, created.inner_content.role
                        )),
                        after_state,
                        false,
                        audit_required,
                    )
                }
                Err(err) => (
                    err.to_http_response(),
                    None,
                    Some(format!("{err:?}")),
                    None,
                    false,
                    audit_required,
                ),
            };
        }

        let mut perm_inner: crate::access::PermissionInnerContent =
            match serde_json::from_value(inner_val) {
                Ok(parsed) => parsed,
                Err(err) => {
                    let msg = format!("Invalid PermissionResource inner_content: {}", err);
                    return (
                        HttpResponse::BadRequest().body(msg.clone()),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
            };

        let resolved_branch = crate::access::resolve_branch_for_new_creation(
            &req,
            &s_data,
            perm_inner.sthaniya_branch.clone(),
        )
        .await;
        perm_inner.sthaniya_branch = resolved_branch;

        return match crate::access::create_permission_in_db_strict(
            &s_data.db,
            perm_inner,
            db_resource.external_content.clone(),
        )
        .await
        {
            Ok(created) => {
                let perm_id_str = created.id.map(|i| i.to_string());
                let db_res = created.to_database_resource();
                let after_state = db_res.inner_content.clone();
                if let Some(perm_id) = created.id {
                    let mut cache = s_data.cache.write().await;
                    if crate::access::is_user_logged_in_cache(
                        &cache,
                        created.inner_content.user_id,
                    ) {
                        crate::access::remove_user_permissions_from_cache(
                            &mut cache,
                            created.inner_content.user_id,
                        );
                        cache.write(ResourceName::PermissionResource, perm_id, db_res.clone());
                    }
                }
                (
                    HttpResponse::Ok().json(db_res),
                    perm_id_str.clone(),
                    Some(format!("Created PermissionResource {:?}", perm_id_str)),
                    after_state,
                    false,
                    audit_required,
                )
            }
            Err(err) => {
                let resp = err.to_http_response();
                (resp, None, Some(format!("{err:?}")), None, false, audit_required)
            }
        };
    }

    if is_legacy
        && (resource_name == ResourceName::BillingRuleResource
            || resource_name == ResourceName::BranchResource)
        && !is_super_admin(req)
    {
        let label = resource_name.to_string();
        return (
            HttpResponse::Forbidden().body(format!("Only SuperAdmin can create {}", label)),
            None,
            Some(format!("Non-SuperAdmin create {} rejected", label)),
            None,
            false,
            audit_required,
        );
    }

    if is_legacy
        && (resource_name == ResourceName::ActionLogsResource
            || resource_name == ResourceName::AuditTrailResource)
        && !is_super_admin(req)
    {
        let label = resource_name.to_string();
        return (
            HttpResponse::Forbidden().body(format!("Access to {} is forbidden", label)),
            None,
            Some(format!("Non-SuperAdmin create {} rejected", label)),
            None,
            false,
            audit_required,
        );
    }

    if resource_name == ResourceName::MemberResource
        && db_resource
            .inner_content
            .as_ref()
            .is_some_and(crate::dashboard_statistics::is_member_displaced)
    {
        let displaced_enabled = {
            let cache = s_data.cache.read().await;
            crate::settings::is_displaced_tagging_enabled_in_cache(&cache)
        };
        if !displaced_enabled {
            return (
                HttpResponse::Forbidden().body("Displaced tagging is disabled in SettingResource"),
                None,
                Some("Displaced MemberResource create rejected".to_string()),
                None,
                false,
                audit_required,
            );
        }
    }

    let mut effective_user_branch: Option<String> = None;

    if resource_name == ResourceName::UserResource {
        if is_legacy && !is_admin(req) {
            return (
                HttpResponse::Forbidden().body("Access to UserResource is forbidden"),
                None,
                Some("Non-admin create UserResource rejected".to_string()),
                None,
                false,
                audit_required,
            );
        }
        if !tenant_ctx.is_super_admin()
            && db_resource
                .inner_content
                .as_ref()
                .is_some_and(user_payload_targets_super_admin)
        {
            return (
                HttpResponse::Forbidden().body("Only SuperAdmin can create a SuperAdmin account"),
                None,
                Some("Tenant admin creating SuperAdmin rejected".to_string()),
                None,
                false,
                audit_required,
            );
        }
        let payload_branch = db_resource
            .inner_content
            .as_ref()
            .and_then(crate::access::extract_sangh_branch);
        effective_user_branch = if !tenant_ctx.is_super_admin() {
            match tenant_ctx.resolve_write_branch(payload_branch.as_deref()) {
                Ok(b) => b,
                Err(msg) => {
                    return (
                        HttpResponse::Forbidden().body(msg.clone()),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
            }
        } else {
            crate::access::resolve_branch_for_new_creation(req, &s_data, payload_branch).await
        };

        if let Some(ref branch) = effective_user_branch {
            db_resource.sangh_branch = Some(branch.clone());
            if let Some(serde_json::Value::Object(ref mut map)) = db_resource.inner_content {
                map.insert(
                    "SanghBranch".to_string(),
                    serde_json::Value::String(branch.clone()),
                );
            }
        }
    }

    let skip_tenant_stamp = resource_name == ResourceName::UserResource
        && db_resource
            .inner_content
            .as_ref()
            .is_some_and(user_payload_targets_super_admin);

    let id = if skip_tenant_stamp {
        match s_data.db.create_resource(resource_name, &db_resource).await {
            Ok(id) => id,
            Err(err) => {
                let msg = format!("Failed to write resource: {:?}", err);
                return (
                    HttpResponse::InternalServerError().body(msg.clone()),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
    } else {
        if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut db_resource) {
            return (
                HttpResponse::Forbidden().body(msg.clone()),
                None,
                Some(msg),
                None,
                false,
                audit_required,
            );
        }
        match s_data
            .db
            .create_resource_scoped(resource_name, &db_resource, &tenant_ctx)
            .await
        {
            Ok(id) => id,
            Err(msg) => {
                return (
                    HttpResponse::InternalServerError().body(msg.clone()),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
    };

    if resource_name == ResourceName::UserResource {
        if let Some(ref inner_content) = db_resource.inner_content {
            if let Err(err) = crate::access::ensure_permission_in_db_for_user(
                &s_data.db,
                id,
                inner_content,
                effective_user_branch,
            )
            .await
            {
                eprintln!(
                    "Failed to create paired PermissionResource for UserResource {}: {}",
                    id, err
                );
            }
        }
    }

    let created_res = DatabaseResource {
        id: Some(id),
        resource_name: Some(resource_name),
        ..db_resource
    };

    let response = HttpResponse::Ok().json(&created_res);
    let after_state = created_res.inner_content.clone();

    if resource_name == ResourceName::VehicleResource {
        if let Err(err) = crate::vehicle_history::record_vehicle_change(
            &s_data,
            crate::vehicle_history::VehicleChangeType::Create,
            Some(id),
            None,
            after_state.as_ref(),
            actor_email,
            None,
            None,
        )
        .await
        {
            eprintln!(
                "Failed to record VehicleHistoryResource on VehicleResource {} create: {}",
                id, err
            );
        }
    }

    if !is_uncached_resource(resource_name) {
        let mut cache = s_data.cache.write().await;
        cache.write(resource_name, id, created_res);
    }
    crate::reports::sync_report_projection(&s_data, resource_name, id, false).await;

    (
        response,
        Some(id.to_string()),
        Some(format!("Created {} with id {}", resource_name.to_string(), id)),
        after_state,
        false,
        audit_required,
    )
}

pub async fn read(
    path: web::Path<(String, Option<String>)>,
    s_data: web::Data<Arc<ServerData>>,
    req: actix_web::HttpRequest,
) -> HttpResponse {
    let (resource_name_raw, id_raw) = path.into_inner();
    read_with_optional_batch_size(resource_name_raw, id_raw, None, s_data, req).await
}

pub async fn read_with_batch_size(
    path: web::Path<(String, String, Option<String>)>,
    s_data: web::Data<Arc<ServerData>>,
    req: actix_web::HttpRequest,
) -> HttpResponse {
    let (resource_name_raw, id_raw, batch_size) = path.into_inner();
    read_with_optional_batch_size(resource_name_raw, Some(id_raw), batch_size, s_data, req).await
}

async fn read_with_optional_batch_size(
    resource_name_raw: String,
    id_raw: Option<String>,
    path_batch_size: Option<String>,
    s_data: web::Data<Arc<ServerData>>,
    req: actix_web::HttpRequest,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (response, resource_label, resource_id, details, policy_denied) =
        read_inner(resource_name_raw, id_raw, path_batch_size, s_data, &req).await;

    crate::log::record_http_action_async(
        Some(&req),
        crate::log::ResourceActionKind::Read,
        Some(resource_label.clone()),
        resource_id.clone(),
        response.status().as_u16(),
        started_at,
        details.clone(),
        None,
    );

    if response.status() == actix_web::http::StatusCode::FORBIDDEN && !policy_denied {
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::AccessControl,
            action: crate::audit::AuditAction::AccessDenied,
            status_code: response.status().as_u16(),
            started_at: Some(started_at),
            resource_name: Some(resource_label),
            resource_id,
            summary: details.unwrap_or_else(|| "Read access denied".to_string()),
            ..Default::default()
        });
    }

    response
}

async fn read_inner(
    resource_name_raw: String,
    id: Option<String>,
    path_batch_size: Option<String>,
    s_data: web::Data<Arc<ServerData>>,
    req: &actix_web::HttpRequest,
) -> (HttpResponse, String, Option<String>, Option<String>, bool) {
    let resource_id_log = id.clone();

    let resource_name: ResourceName = match ResourceName::from_str_case_insensitive(&resource_name_raw) {
        Some(r) => r,
        None => {
            return (
                HttpResponse::BadRequest().body("Invalid resource name"),
                resource_name_raw,
                resource_id_log,
                Some("Invalid resource name".to_string()),
                false,
            );
        }
    };
    let resource_label = resource_name.to_string();

    let policy_outcome = crate::permissions::enforce_request_permission(
        req,
        &s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::READ,
        crate::permissions::extract_branch_id_from_req(req),
    )
    .await;

    let is_legacy = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { message, .. } => {
            return (
                HttpResponse::Forbidden().body(message.clone()),
                resource_label,
                resource_id_log,
                Some(message),
                true,
            );
        }
        crate::permissions::PermissionCheckOutcome::Allowed { .. } => false,
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => true,
    };

    let is_read_all = id.as_deref().is_some_and(|s| s.eq_ignore_ascii_case("all"));
    let read_all_batch_size = if is_read_all {
        match parse_read_all_batch_size(path_batch_size.as_deref(), req) {
            Ok(bs) => Some(bs),
            Err(msg) => {
                return (
                    HttpResponse::BadRequest().body(msg),
                    resource_label,
                    resource_id_log,
                    Some(msg.to_string()),
                    false,
                );
            }
        }
    } else {
        None
    };

    let tenant_ctx = resolve_request_tenant_context(req, &s_data).await;
    let allow_sms_secrets = is_super_admin(req);

    if resource_name == ResourceName::UserResource {
        if is_legacy && !is_admin(req) {
            return (
                HttpResponse::Forbidden().body("Access to UserResource is forbidden"),
                resource_label,
                resource_id_log,
                Some("Non-admin read UserResource rejected".to_string()),
                false,
            );
        }
        let (resp, lbl, rid, det) = read_uncached_resource_from_db(
            ResourceName::UserResource,
            id,
            &s_data,
            &tenant_ctx,
            &resource_label,
            resource_id_log,
            read_all_batch_size,
        )
        .await;
        return (resp, lbl, rid, det, false);
    }

    if is_legacy
        && (resource_name == ResourceName::ActionLogsResource
            || resource_name == ResourceName::AuditTrailResource)
        && !is_super_admin(req)
    {
        let label = resource_name.to_string();
        return (
            HttpResponse::Forbidden().body(format!("Access to {} is forbidden", label)),
            resource_label,
            resource_id_log,
            Some(format!("Non-SuperAdmin read {} rejected", label)),
            false,
        );
    }

    if resource_name == ResourceName::PermissionResource {
        if is_legacy && !is_admin(req) {
            return (
                HttpResponse::Forbidden().body("Access to PermissionResource is forbidden"),
                resource_label,
                resource_id_log,
                Some("Non-admin read PermissionResource rejected".to_string()),
                false,
            );
        }
        let (resp, lbl, rid, det) = read_uncached_resource_from_db(
            ResourceName::PermissionResource,
            id,
            &s_data,
            &tenant_ctx,
            &resource_label,
            resource_id_log,
            read_all_batch_size,
        )
        .await;
        return (resp, lbl, rid, det, false);
    }

    if is_read_all {
        let batch_size = read_all_batch_size.unwrap_or(DEFAULT_READ_ALL_BATCH_SIZE);
        {
            let cache = s_data.cache.read().await;
            if cache.is_fully_loaded(resource_name) {
                if let Ok(cache_result) = cache.read_all_scoped(resource_name, &tenant_ctx) {
                    if !cache_result.is_empty() {
                        let count = cache_result.len();
                        let mut items: Vec<DatabaseResource> =
                            cache_result.into_iter().cloned().collect();
                        if resource_name == ResourceName::SettingResource && !allow_sms_secrets {
                            for r in &mut items {
                                redact_sms_secrets_on_resource(r, false);
                            }
                        }
                        let resp = build_read_all_sse_response(resource_name, items, batch_size);
                        return (
                            resp,
                            resource_label,
                            resource_id_log,
                            Some(format!("Read {} row(s) from cache", count)),
                            false,
                        );
                    }
                }
            }
        }

        let db_resources = match s_data.db.read_all_resource(resource_name).await {
            Ok(resources) => resources,
            Err(err) => {
                let msg = format!("Failed to read all resources: {:?}", err);
                return (
                    HttpResponse::InternalServerError().body(msg.clone()),
                    resource_label,
                    resource_id_log,
                    Some(msg),
                    false,
                );
            }
        };

        let is_empty_all = db_resources.is_empty();
        {
            let mut cache = s_data.cache.write().await;
            for resource in db_resources {
                if let Some(rid) = resource.id {
                    cache.write(resource_name, rid, resource);
                }
            }
            cache.mark_fully_loaded(resource_name);
        }

        let mut scoped_rows: Vec<DatabaseResource> = {
            let cache = s_data.cache.read().await;
            cache
                .read_all_scoped(resource_name, &tenant_ctx)
                .unwrap_or_default()
                .into_iter()
                .cloned()
                .collect()
        };

        if is_empty_all || scoped_rows.is_empty() {
            return (
                HttpResponse::NotFound().body(format!(
                    "No resources found for resource name: {:?} in database",
                    resource_name
                )),
                resource_label,
                resource_id_log,
                Some("No resources found in database".to_string()),
                false,
            );
        }

        for r in &mut scoped_rows {
            redact_sms_secrets_on_resource(r, allow_sms_secrets);
        }
        let count = scoped_rows.len();
        let response = build_read_all_sse_response(resource_name, scoped_rows, batch_size);

        return (
            response,
            resource_label,
            resource_id_log,
            Some(format!("Read {} row(s) (cache populated)", count)),
            false,
        );
    }

    let parsed_id: i32 = match id {
        Some(id_str) => match id_str.parse() {
            Ok(i) => i,
            Err(_) => {
                return (
                    HttpResponse::BadRequest().body("Invalid ID format"),
                    resource_label,
                    resource_id_log,
                    Some("Invalid ID format".to_string()),
                    false,
                );
            }
        },
        None => {
            return (
                HttpResponse::BadRequest().body("ID is required for reading a resource"),
                resource_label,
                resource_id_log,
                Some("Missing ID".to_string()),
                false,
            );
        }
    };

    {
        let cache = s_data.cache.read().await;
        if let Some(resource) = cache.read_ref(resource_name, parsed_id) {
            if !tenant_ctx.allows_resource(resource) {
                return (
                    HttpResponse::NotFound().body(format!("Resource not found for id: {}", parsed_id)),
                    resource_label,
                    resource_id_log,
                    Some(format!("Cross-tenant read denied for id {}", parsed_id)),
                    false,
                );
            }
            let resp = if resource_name == ResourceName::SettingResource && !allow_sms_secrets {
                let mut cloned = resource.clone();
                redact_sms_secrets_on_resource(&mut cloned, false);
                HttpResponse::Ok().json(cloned)
            } else {
                HttpResponse::Ok().json(resource)
            };
            return (
                resp,
                resource_label,
                resource_id_log,
                Some(format!("Cache hit for id {}", parsed_id)),
                false,
            );
        }
    }

    let mut db_resource = match s_data
        .db
        .read_resource_scoped(resource_name, parsed_id, &tenant_ctx)
        .await
    {
        Ok(resource) => resource,
        Err(err) => {
            let msg = format!("Failed to read resource: {:?}", err);
            return (
                HttpResponse::InternalServerError().body(msg.clone()),
                resource_label,
                resource_id_log,
                Some(msg),
                false,
            );
        }
    };

    if db_resource.id.is_none() {
        return (
            HttpResponse::NotFound().body(format!("Resource not found for id: {}", parsed_id)),
            resource_label,
            resource_id_log,
            Some(format!("Resource not found for id {}", parsed_id)),
            false,
        );
    }

    redact_sms_secrets_on_resource(&mut db_resource, allow_sms_secrets);
    let response = HttpResponse::Ok().json(&db_resource);
    {
        let mut cache = s_data.cache.write().await;
        cache.write(resource_name, parsed_id, db_resource);
    }

    (
        response,
        resource_label,
        resource_id_log,
        Some(format!("Read id {} from database", parsed_id)),
        false,
    )
}

pub async fn delete(
    path: web::Path<(ResourceName, i32)>,
    s_data: web::Data<Arc<ServerData>>,
    req: actix_web::HttpRequest,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (resource_name, id) = path.into_inner();
    let resource_label = resource_name.to_string();
    let resource_id = Some(id.to_string());
    let (response, details, before_state, policy_denied, audit_required) =
        delete_inner(resource_name, id, s_data, &req).await;

    let status_code = response.status().as_u16();
    crate::log::record_http_action_async(
        Some(&req),
        crate::log::ResourceActionKind::Delete,
        Some(resource_label.clone()),
        resource_id.clone(),
        status_code,
        started_at,
        details.clone(),
        None,
    );

    if !policy_denied {
        let audit_action = if status_code == actix_web::http::StatusCode::FORBIDDEN.as_u16() {
            crate::audit::AuditAction::AccessDenied
        } else {
            crate::audit::AuditAction::Delete
        };
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::for_resource(resource_name),
            action: audit_action,
            status_code,
            started_at: Some(started_at),
            resource_name: Some(resource_label.clone()),
            resource_id,
            summary: details.unwrap_or_else(|| format!("Deleted {} {}", resource_label, id)),
            before_state,
            metadata: if audit_required {
                Some(serde_json::json!({ "auditRequired": true }))
            } else {
                None
            },
            ..Default::default()
        });
    }

    response
}

async fn delete_inner(
    resource_name: ResourceName,
    id: i32,
    s_data: web::Data<Arc<ServerData>>,
    req: &actix_web::HttpRequest,
) -> (
    HttpResponse,
    Option<String>,
    Option<serde_json::Value>,
    bool,
    bool,
) {
    if resource_name == ResourceName::AuditTrailResource {
        let msg = "AuditTrailResource is immutable and cannot be deleted";
        return (
            HttpResponse::Forbidden().body(msg),
            Some(msg.to_string()),
            None,
            false,
            false,
        );
    }

    let tenant_ctx = resolve_request_tenant_context(req, &s_data).await;

    let cached_before_res = if !is_uncached_resource(resource_name) {
        s_data.cache.read().await.read(resource_name, id)
    } else {
        None
    };
    if let Some(ref existing) = cached_before_res {
        if !tenant_ctx.allows_resource(existing) {
            return (
                HttpResponse::Forbidden().body("Forbidden: resource belongs to another sanghBranch tenant"),
                Some("Cross-tenant delete rejected".to_string()),
                None,
                false,
                false,
            );
        }
    }
    let cached_before = cached_before_res.and_then(|r| r.inner_content);

    let actor_email = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    let branch_id = crate::permissions::extract_branch_id_from_req(req).or_else(|| {
        cached_before
            .as_ref()
            .and_then(crate::permissions::extract_branch_id_from_value)
    });

    let policy_outcome = crate::permissions::enforce_request_permission(
        req,
        &s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::DELETE,
        branch_id,
    )
    .await;

    let audit_required = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { message, .. } => {
            return (
                HttpResponse::Forbidden().body(message.clone()),
                Some(message),
                None,
                true,
                false,
            );
        }
        crate::permissions::PermissionCheckOutcome::Allowed { audit_required, .. } => {
            audit_required
        }
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if !is_super_admin(req) {
                return (
                    HttpResponse::Forbidden().body("SuperAdmin access required to delete resources"),
                    Some("Non-SuperAdmin delete rejected".to_string()),
                    None,
                    false,
                    false,
                );
            }
            false
        }
    };

    let before_state = if !is_uncached_resource(resource_name) {
        cached_before
    } else {
        match s_data.db.read_resource(resource_name, id).await {
            Ok(r) if r.id.is_some() => {
                if !tenant_ctx.allows_resource(&r) {
                    return (
                        HttpResponse::Forbidden().body("Forbidden: resource belongs to another sanghBranch tenant"),
                        Some("Cross-tenant uncached delete rejected".to_string()),
                        None,
                        false,
                        audit_required,
                    );
                }
                r.inner_content
            }
            _ => None,
        }
    };

    if let Err(err) = s_data
        .db
        .delete_resource_scoped(resource_name, id, &tenant_ctx)
        .await
    {
        let msg = format!("Failed to delete resource: {:?}", err);
        return (
            HttpResponse::InternalServerError().body(msg.clone()),
            Some(msg),
            before_state,
            false,
            audit_required,
        );
    }

    {
        let mut cache = s_data.cache.write().await;

        //delete from cache
        cache.remove(resource_name, id);
        if resource_name == ResourceName::PermissionResource {
            cache.remove_role_policy_by_id(id);
        }
    }
    crate::reports::sync_report_projection(&s_data, resource_name, id, true).await;

    if resource_name == ResourceName::UserResource {
        if let Err(err) = crate::access::delete_permission_for_user(&s_data, id).await {
            eprintln!(
                "Failed to delete paired PermissionResource for UserResource {}: {}",
                id, err
            );
        }
    }

    if resource_name == ResourceName::VehicleResource {
        if let Err(err) = crate::vehicle_history::record_vehicle_change(
            &s_data,
            crate::vehicle_history::VehicleChangeType::Delete,
            Some(id),
            before_state.as_ref(),
            None,
            actor_email,
            None,
            None,
        )
        .await
        {
            eprintln!(
                "Failed to record VehicleHistoryResource on VehicleResource {} delete: {}",
                id, err
            );
        }
    }

    (
        HttpResponse::Ok().json(format!("Resource deleted with id: {}", id)),
        Some(format!("Deleted {} with id {}", resource_name.to_string(), id)),
        before_state,
        false,
        audit_required,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix_web::test]
    async fn test_is_admin_true_for_admin_role() {
        let req = actix_web::test::TestRequest::default().to_http_request();
        req.extensions_mut().insert(crate::auth::Claims {
            sub: "admin@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: None,
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: None,
        });

        assert!(is_admin(&req));
    }

    #[actix_web::test]
    async fn test_is_admin_false_for_user_role() {
        let req = actix_web::test::TestRequest::default().to_http_request();
        req.extensions_mut().insert(crate::auth::Claims {
            sub: "user@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::User,
            user_id: None,
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: None,
        });

        assert!(!is_admin(&req));
    }

    #[actix_web::test]
    async fn test_is_admin_false_for_operator_role() {
        let req = actix_web::test::TestRequest::default().to_http_request();
        req.extensions_mut().insert(crate::auth::Claims {
            sub: "operator@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Operator,
            user_id: None,
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: None,
        });

        assert!(!is_admin(&req));
    }

    #[actix_web::test]
    async fn test_is_admin_false_when_no_claims() {
        let req = actix_web::test::TestRequest::default().to_http_request();
        assert!(!is_admin(&req));
    }

    async fn create_mock_server_data_for_update() -> web::Data<Arc<ServerData>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

            let mut resp_buf: Vec<u8> = Vec::new();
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
                        resp_buf.extend_from_slice(&[b'1', 0, 0, 0, 4]);
                    }
                    b'D' => {
                        if body.first() == Some(&b'S') {
                            // 4 params: JSONB (3802), JSONB (3802), TEXT (25), INT4 (23) + NoData
                            resp_buf.extend_from_slice(&[
                                b't', 0, 0, 0, 22, 0, 4, 0, 0, 0x0e, 0xda, 0, 0, 0x0e, 0xda, 0, 0,
                                0, 25, 0, 0, 0, 23,
                            ]);
                            resp_buf.extend_from_slice(&[b'n', 0, 0, 0, 4]);
                        }
                    }
                    b'B' => {
                        resp_buf.extend_from_slice(&[b'2', 0, 0, 0, 4]);
                    }
                    b'E' => {
                        resp_buf.extend_from_slice(b"C\x00\x00\x00\x0dUPDATE 1\0");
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

        web::Data::new(Arc::new(ServerData {
            db: Arc::new(crate::db::Database::new(Arc::new(client))),
            tqms_client: Arc::new(crate::tqms_integration::TQMSClient::new().await),
            cache: Arc::new(tokio::sync::RwLock::new(crate::cache::Cache::new())),
        }))
    }

    #[actix_web::test]
    async fn test_update_sets_cache_id_when_payload_id_is_none() {
        let s_data = create_mock_server_data_for_update().await;
        let payload = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({ "SanghBranch": "Loadboard sthaniya" })),
            external_content: None,
            sangh_branch: None,
        };
        let req = actix_web::test::TestRequest::default().to_http_request();

        let resp = update(
            web::Path::from((ResourceName::SettingResource, 42)),
            web::Json(payload),
            req,
            s_data.clone(),
        )
        .await;

        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);

        let cached = s_data
            .cache
            .read()
            .await
            .read(ResourceName::SettingResource, 42)
            .expect("updated resource should exist in cache");
        assert_eq!(cached.id, Some(42));
        assert_eq!(cached.resource_name, Some(ResourceName::SettingResource));
    }

    fn make_req_with_role(role: Option<crate::roles::Roles>) -> actix_web::HttpRequest {
        make_req_with_role_and_branch(role, Some("Loadboard sthaniya"))
    }

    fn make_req_with_role_and_branch(
        role: Option<crate::roles::Roles>,
        branch: Option<&str>,
    ) -> actix_web::HttpRequest {
        let req = actix_web::test::TestRequest::default().to_http_request();
        if let Some(r) = role {
            let sb = if r.is_super_admin() {
                None
            } else {
                branch.map(str::to_string)
            };
            req.extensions_mut().insert(crate::auth::Claims {
                sub: "caller@test.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: r,
                user_id: Some(1),
                jti: None,
                role_name: None,
                tenant_id: None,
                sangh_branch: sb,
            });
        }
        req
    }

    fn sample_billing_rule_payload(branch: Option<&str>) -> DatabaseResource {
        let mut inner = serde_json::json!({
            "scope": "COMMON",
            "amount": 500,
            "status": "ACTIVE",
            "fiscalYear": "2082/2083",
            "resourceType": "BILLING_RULE"
        });
        if let Some(b) = branch {
            inner["sthaniyaBranch"] = serde_json::Value::String(b.to_string());
        }
        DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(inner),
            external_content: None,
            sangh_branch: None,
        }
    }

    #[actix_web::test]
    async fn test_billing_rule_write_only_allowed_for_admin() {
        let (s_data, db_state) = crate::access::test_helpers::create_mock_server_data_with_state(
            crate::access::test_helpers::MockDbState::default(),
        )
        .await;

        for role in [
            None,
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
            Some(crate::roles::Roles::Admin),
        ] {
            let resp = write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                make_req_with_role(role),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), actix_web::http::StatusCode::FORBIDDEN);
        }

        let super_resp = write(
            web::Path::from(ResourceName::BillingRuleResource),
            web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
            s_data.clone(),
        )
        .await;
        assert_eq!(super_resp.status(), actix_web::http::StatusCode::OK);

        let guard = db_state.lock().await;
        assert_eq!(
            guard.tables.get("billingruleresource").map(Vec::len),
            Some(1)
        );
    }

    #[actix_web::test]
    async fn test_billing_rule_update_only_allowed_for_admin() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(12),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "amount": 2000,
                    "status": "ACTIVE",
                    "fiscalYear": "2082/83",
                    "resourceType": "BILLING_RULE"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        for role in [
            None,
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
            Some(crate::roles::Roles::Admin),
        ] {
            let resp = update(
                web::Path::from((ResourceName::BillingRuleResource, 12)),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                make_req_with_role(role),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), actix_web::http::StatusCode::FORBIDDEN);
        }

        let super_resp = update(
            web::Path::from((ResourceName::BillingRuleResource, 12)),
            web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
            s_data.clone(),
        )
        .await;
        assert_eq!(super_resp.status(), actix_web::http::StatusCode::OK);

        let guard = db_state.lock().await;
        let updated = &guard.tables.get("billingruleresource").unwrap()[0];
        assert_eq!(
            updated
                .inner_content
                .as_ref()
                .and_then(|v| v.get("sthaniyaBranch"))
                .and_then(|v| v.as_str()),
            Some("Loadboard sthaniya")
        );
    }

    #[actix_web::test]
    async fn test_billing_rule_delete_only_allowed_for_admin() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(29),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({ "name": "Entry" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        for role in [
            None,
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
            Some(crate::roles::Roles::Admin),
        ] {
            let resp = delete(
                web::Path::from((ResourceName::BillingRuleResource, 29)),
                s_data.clone(),
                make_req_with_role(role),
            )
            .await;
            assert_eq!(resp.status(), actix_web::http::StatusCode::FORBIDDEN);
        }

        let super_resp = delete(
            web::Path::from((ResourceName::BillingRuleResource, 29)),
            s_data.clone(),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
        )
        .await;
        assert_eq!(super_resp.status(), actix_web::http::StatusCode::OK);

        let guard = db_state.lock().await;
        assert_eq!(
            guard.tables.get("billingruleresource").map(Vec::len),
            Some(0)
        );
    }

    #[actix_web::test]
    async fn test_billing_rule_read_allowed_for_non_admin() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(29),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "name": "Entry",
                    "sthaniyaBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        for role in [
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
        ] {
            let resp = read(
                web::Path::from(("BillingRuleResource".to_string(), Some("29".to_string()))),
                s_data.clone(),
                make_req_with_role(role),
            )
            .await;
            assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        }
    }

    #[actix_web::test]
    async fn test_all_actions_emit_async_logs_for_resources() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        let actor_email = format!("actions-audit-{}@test.com", crate::log::generate_action_log_id());
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(901),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": actor_email,
                    "password": "admin-secret-password",
                    "role": "Admin",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let admin_req = actix_web::test::TestRequest::default().to_http_request();
        admin_req.extensions_mut().insert(crate::auth::Claims {
            sub: actor_email.clone(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(901),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: None,
            sangh_branch: None,
        });

        let operator_req = actix_web::test::TestRequest::default().to_http_request();
        operator_req.extensions_mut().insert(crate::auth::Claims {
            sub: actor_email.clone(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Operator,
            user_id: Some(902),
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: None,
        });

        // 1. Write SettingResource
        let unique_branch = format!("AuditBranch-{}", crate::log::generate_action_log_id());
        let w_setting = write(
            web::Path::from(ResourceName::SettingResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({ "SanghBranch": unique_branch })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_setting.status(), actix_web::http::StatusCode::OK);
        let w_setting_bytes = actix_web::body::to_bytes(w_setting.into_body())
            .await
            .expect("read w_setting body");
        let created_setting: DatabaseResource =
            serde_json::from_slice(&w_setting_bytes).expect("parse created_setting");
        let setting_id = created_setting.id.unwrap();

        // 2. Read SettingResource
        let r_setting = read(
            web::Path::from(("SettingResource".to_string(), Some(setting_id.to_string()))),
            s_data.clone(),
            admin_req.clone(),
        )
        .await;
        assert_eq!(r_setting.status(), actix_web::http::StatusCode::OK);

        // 3. Search SettingResource
        let s_setting = search(
            web::Path::from((
                "SettingResource".to_string(),
                "SanghBranch".to_string(),
                unique_branch.clone(),
                "10".to_string(),
            )),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(s_setting.status(), actix_web::http::StatusCode::OK);

        // 4. Update SettingResource
        let u_setting = update(
            web::Path::from((ResourceName::SettingResource, setting_id)),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({ "SanghBranch": unique_branch })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(u_setting.status(), actix_web::http::StatusCode::OK);

        // 5. Forbidden BillingRuleResource write by Operator
        let w_rule_forbidden = write(
            web::Path::from(ResourceName::BillingRuleResource),
            web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
            operator_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(w_rule_forbidden.status(), actix_web::http::StatusCode::FORBIDDEN);

        // 6. Create + Delete UserResource (verifying no password leaked in logs)
        let secret_pw = "SuperSecretUserPass987!";
        let w_user = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "email": "created-audit@test.com",
                    "password": secret_pw,
                    "role": "User"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_user.status(), actix_web::http::StatusCode::OK);
        let w_user_bytes = actix_web::body::to_bytes(w_user.into_body())
            .await
            .expect("read w_user body");
        let created_user: DatabaseResource =
            serde_json::from_slice(&w_user_bytes).expect("parse created_user");
        let created_uid = created_user.id.unwrap();

        let d_setting = delete(
            web::Path::from((ResourceName::SettingResource, setting_id)),
            s_data.clone(),
            admin_req,
        )
        .await;
        assert_eq!(d_setting.status(), actix_web::http::StatusCode::OK);

        crate::log::flush_action_logs().await;

        let actor_logs: Vec<_> = crate::log::get_all_action_logs()
            .into_iter()
            .filter(|e| e.performed_by.as_deref() == Some(actor_email.as_str()))
            .collect();

        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Create
                && e.resource_name.as_deref() == Some("SettingResource")
                && e.resource_id.as_deref() == Some(setting_id.to_string().as_str())
                && e.success
        }));
        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Read
                && e.resource_name.as_deref() == Some("SettingResource")
                && e.success
        }));
        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Search
                && e.resource_name.as_deref() == Some("SettingResource")
                && e.success
        }));
        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Update
                && e.resource_name.as_deref() == Some("SettingResource")
                && e.success
        }));
        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Delete
                && e.resource_name.as_deref() == Some("SettingResource")
                && e.success
        }));
        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Create
                && e.resource_name.as_deref() == Some("BillingRuleResource")
                && e.status_code == 403
                && !e.success
        }));
        assert!(actor_logs.iter().any(|e| {
            e.action == crate::log::ResourceActionKind::Create
                && e.resource_name.as_deref() == Some("UserResource")
                && e.resource_id.as_deref() == Some(created_uid.to_string().as_str())
                && e.success
        }));

        // Password must never appear anywhere in logs
        for entry in &actor_logs {
            let serialized = serde_json::to_string(entry).unwrap();
            assert!(!serialized.contains(secret_pw));
        }
    }

    #[actix_web::test]
    async fn test_displaced_member_resource_create_and_update_respect_setting_resource() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        let initial_setting = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "schemaVersion": 1,
                "SanghBranch": "Loadboard sthaniya",
                "vehicleManagement": {
                    "displacedTagging": { "enabled": false }
                }
            })),
            external_content: None,
            sangh_branch: None,
        };
        state.seed(ResourceName::SettingResource, initial_setting.clone());
        state.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(serde_json::json!({
                    "vehicleId": "7001",
                    "vehicleNumber": "NA-01-KA-7001",
                    "isDisplaced": false,
                    "status": "ACTIVE",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        s_data
            .cache
            .write()
            .await
            .write(ResourceName::SettingResource, 1, initial_setting);
        let admin_req = make_req_with_role(Some(crate::roles::Roles::Admin));

        let displaced_payload = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "vehicleId": "7002",
                "vehicleNumber": "NA-01-KA-7002",
                "isDisplaced": true,
                "status": "DISPLACED",
                "SanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: None,
        };

        // 1. Displaced MemberResource create is forbidden while disabled
        let create_blocked = write(
            web::Path::from(ResourceName::MemberResource),
            web::Json(displaced_payload.clone()),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            create_blocked.status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // 2. Displaced MemberResource update is forbidden while disabled
        let update_blocked = update(
            web::Path::from((ResourceName::MemberResource, 50)),
            web::Json(displaced_payload.clone()),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            update_blocked.status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // 3. Non-displaced MemberResource create is allowed even when disabled
        let create_regular = write(
            web::Path::from(ResourceName::MemberResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "vehicleId": "7003",
                    "vehicleNumber": "NA-01-KA-7003",
                    "isDisplaced": false,
                    "status": "ACTIVE",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_regular.status(), actix_web::http::StatusCode::OK);

        // 4. Enable displacedTagging in SettingResource -> both create and update succeed
        let enable_setting = update(
            web::Path::from((ResourceName::SettingResource, 1)),
            web::Json(DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "SanghBranch": "Loadboard sthaniya",
                    "vehicleManagement": {
                        "displacedTagging": { "enabled": true }
                    }
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(enable_setting.status(), actix_web::http::StatusCode::OK);

        let create_allowed = write(
            web::Path::from(ResourceName::MemberResource),
            web::Json(displaced_payload.clone()),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_allowed.status(), actix_web::http::StatusCode::OK);

        let update_allowed = update(
            web::Path::from((ResourceName::MemberResource, 50)),
            web::Json(displaced_payload),
            admin_req,
            s_data,
        )
        .await;
        assert_eq!(update_allowed.status(), actix_web::http::StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_action_logs_resource_admin_only_access_for_all_actions() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::ActionLogsResource,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::ActionLogsResource),
                inner_content: Some(serde_json::json!({
                    "id": "ACTLOG-101",
                    "action": "Create",
                    "resource_name": "BillResource",
                    "performed_by": "admin@narayani.com",
                    "role": "Admin",
                    "status_code": 200,
                    "success": true
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        // Intentionally keep cache empty at first to exercise cache-miss DB read path as well.
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let sample_log_payload = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::ActionLogsResource),
            inner_content: Some(serde_json::json!({
                "id": "ACTLOG-202",
                "action": "Login",
                "performed_by": "admin@narayani.com",
                "role": "Admin",
                "status_code": 200,
                "success": true
            })),
            external_content: None,
            sangh_branch: None,
        };

        // 1. Unauthenticated, User, and Operator roles must be forbidden on all actions
        for role in [
            None,
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
        ] {
            let read_one = read(
                web::Path::from(("ActionLogsResource".to_string(), Some("101".to_string()))),
                s_data.clone(),
                make_req_with_role(role.clone()),
            )
            .await;
            assert_eq!(read_one.status(), actix_web::http::StatusCode::FORBIDDEN);

            let read_all = read(
                web::Path::from(("ActionLogsResource".to_string(), Some("all".to_string()))),
                s_data.clone(),
                make_req_with_role(role.clone()),
            )
            .await;
            assert_eq!(read_all.status(), actix_web::http::StatusCode::FORBIDDEN);

            let search_resp = search(
                web::Path::from((
                    "ActionLogsResource".to_string(),
                    "role".to_string(),
                    "Admin".to_string(),
                    "10".to_string(),
                )),
                make_req_with_role(role.clone()),
                s_data.clone(),
            )
            .await;
            assert_eq!(search_resp.status(), actix_web::http::StatusCode::FORBIDDEN);

            let create_resp = write(
                web::Path::from(ResourceName::ActionLogsResource),
                web::Json(sample_log_payload.clone()),
                make_req_with_role(role.clone()),
                s_data.clone(),
            )
            .await;
            assert_eq!(create_resp.status(), actix_web::http::StatusCode::FORBIDDEN);

            let update_resp = update(
                web::Path::from((ResourceName::ActionLogsResource, 101)),
                web::Json(sample_log_payload.clone()),
                make_req_with_role(role.clone()),
                s_data.clone(),
            )
            .await;
            assert_eq!(update_resp.status(), actix_web::http::StatusCode::FORBIDDEN);

            let delete_resp = delete(
                web::Path::from((ResourceName::ActionLogsResource, 101)),
                s_data.clone(),
                make_req_with_role(role),
            )
            .await;
            assert_eq!(delete_resp.status(), actix_web::http::StatusCode::FORBIDDEN);
        }

        // 2. SuperAdmin can read (cache-miss -> DB + populates cache without deadlocking),
        // read all, create, search, update, and delete ActionLogsResource; tenant Admin is rejected (403)
        let denied_admin_read = read(
            web::Path::from(("ActionLogsResource".to_string(), Some("101".to_string()))),
            s_data.clone(),
            make_req_with_role(Some(crate::roles::Roles::Admin)),
        )
        .await;
        assert_eq!(denied_admin_read.status(), actix_web::http::StatusCode::FORBIDDEN);

        let admin_read_miss = read(
            web::Path::from(("ActionLogsResource".to_string(), Some("101".to_string()))),
            s_data.clone(),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
        )
        .await;
        assert_eq!(admin_read_miss.status(), actix_web::http::StatusCode::OK);

        // ActionLogsResource is system-immutable over HTTP even for SuperAdmin
        let admin_create = write(
            web::Path::from(ResourceName::ActionLogsResource),
            web::Json(sample_log_payload.clone()),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_create.status(), actix_web::http::StatusCode::FORBIDDEN);

        let admin_read_all = read(
            web::Path::from(("ActionLogsResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
        )
        .await;
        assert_eq!(admin_read_all.status(), actix_web::http::StatusCode::OK);

        let admin_search = search(
            web::Path::from((
                "ActionLogsResource".to_string(),
                "role".to_string(),
                "Admin".to_string(),
                "10".to_string(),
            )),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_search.status(), actix_web::http::StatusCode::OK);

        let admin_update = update(
            web::Path::from((ResourceName::ActionLogsResource, 101)),
            web::Json(sample_log_payload),
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_update.status(), actix_web::http::StatusCode::FORBIDDEN);

        let admin_delete = delete(
            web::Path::from((ResourceName::ActionLogsResource, 101)),
            s_data,
            make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
        )
        .await;
        assert_eq!(admin_delete.status(), actix_web::http::StatusCode::FORBIDDEN);

        let guard = db_state.lock().await;
        let table = ResourceName::ActionLogsResource.to_string().to_lowercase();
        let remaining = guard.tables.get(&table).cloned().unwrap_or_default();
        assert_eq!(remaining.len(), 1);
    }

    async fn parse_http_json<T: serde::de::DeserializeOwned>(resp: HttpResponse) -> T {
        let bytes = actix_web::body::to_bytes(resp.into_body())
            .await
            .expect("read HttpResponse body");
        serde_json::from_slice(&bytes).expect("parse HttpResponse JSON")
    }

    async fn parse_read_all_sse(
        resp: HttpResponse,
    ) -> (
        ReadAllMetadataEvent,
        Vec<ReadAllDataEvent>,
        Vec<DatabaseResource>,
    ) {
        assert_eq!(
            resp.headers()
                .get(actix_web::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream; charset=utf-8")
        );
        let bytes = actix_web::body::to_bytes(resp.into_body())
            .await
            .expect("read SSE HttpResponse body");
        let text = String::from_utf8(bytes.to_vec()).expect("valid UTF-8 SSE stream");

        let mut frames = Vec::new();
        for raw_frame in text.split("\n\n") {
            let trimmed = raw_frame.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut id_val = None;
            let mut event_val = None;
            let mut data_val = None;
            for line in trimmed.lines() {
                if let Some(rest) = line.strip_prefix("id:") {
                    id_val = Some(rest.trim().to_string());
                } else if let Some(rest) = line.strip_prefix("event:") {
                    event_val = Some(rest.trim().to_string());
                } else if let Some(rest) = line.strip_prefix("data:") {
                    data_val = Some(rest.trim().to_string());
                }
            }
            frames.push((
                id_val.expect("SSE id"),
                event_val.expect("SSE event"),
                data_val.expect("SSE data"),
            ));
        }

        assert!(
            !frames.is_empty(),
            "expected at least metadata SSE event in stream"
        );
        assert_eq!(frames[0].0, "1");
        assert_eq!(frames[0].1, "metadata");
        let metadata: ReadAllMetadataEvent =
            serde_json::from_str(&frames[0].2).expect("parse metadata SSE JSON");

        let mut chunks = Vec::new();
        let mut flat_items = Vec::new();
        for (idx, (id_str, ev_name, data_str)) in frames.iter().skip(1).enumerate() {
            assert_eq!(id_str, &(idx + 2).to_string());
            assert_eq!(ev_name, "data");
            let chunk: ReadAllDataEvent =
                serde_json::from_str(data_str).expect("parse data SSE chunk JSON");
            flat_items.extend(chunk.items.iter().cloned());
            chunks.push(chunk);
        }

        (metadata, chunks, flat_items)
    }

    #[actix_web::test]
    async fn test_creating_and_updating_user_resource_does_not_hide_existing_users_or_pollute_cache()
    {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "admin1@test.com",
                    "role": "Admin",
                    "SanghBranch": "Loadboard sthaniya"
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
                inner_content: Some(serde_json::json!({
                    "email": "user2@test.com",
                    "role": "User",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        let admin_req = make_req_with_role(Some(crate::roles::Roles::Admin));

        // 1. Before write: read("UserResource", "all") streams SSE metadata + both seeded users
        let r_all_1 = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            admin_req.clone(),
        )
        .await;
        assert_eq!(r_all_1.status(), actix_web::http::StatusCode::OK);
        let (meta_1, _, users_1) = parse_read_all_sse(r_all_1).await;
        assert_eq!(meta_1.total_items, 2);
        assert_eq!(meta_1.batch_size, DEFAULT_READ_ALL_BATCH_SIZE);
        assert_eq!(users_1.len(), 2);

        // 2. Create 3rd UserResource -> must not pollute Cache or mask users 1 & 2
        let w_user = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "email": "user3@test.com",
                    "password": "pw",
                    "role": "Operator"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_user.status(), actix_web::http::StatusCode::OK);

        {
            let cache = s_data.cache.read().await;
            assert!(cache.cache.get(&ResourceName::UserResource).is_none());
            assert!(cache.read(ResourceName::SettingResource, 10).is_some());
        }

        let r_all_2 = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            admin_req.clone(),
        )
        .await;
        assert_eq!(r_all_2.status(), actix_web::http::StatusCode::OK);
        let (meta_2, _, users_2) = parse_read_all_sse(r_all_2).await;
        assert_eq!(meta_2.total_items, 3);
        assert_eq!(users_2.len(), 3);

        let r_one = read(
            web::Path::from(("UserResource".to_string(), Some("1".to_string()))),
            s_data.clone(),
            admin_req.clone(),
        )
        .await;
        assert_eq!(r_one.status(), actix_web::http::StatusCode::OK);
        let user_one: DatabaseResource = parse_http_json(r_one).await;
        assert_eq!(user_one.id, Some(1));
        assert!(s_data
            .cache
            .read()
            .await
            .cache
            .get(&ResourceName::UserResource)
            .is_none());

        // 3. Update UserResource 2 -> still returns all 3 users and keeps UserResource uncached
        let u_user = update(
            web::Path::from((ResourceName::UserResource, 2)),
            web::Json(DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "user2-updated@test.com",
                    "role": "Operator",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(u_user.status(), actix_web::http::StatusCode::OK);
        assert!(s_data
            .cache
            .read()
            .await
            .cache
            .get(&ResourceName::UserResource)
            .is_none());

        // 4. Admin self-update is rejected even though UserResource is uncached
        let self_req = actix_web::test::TestRequest::default().to_http_request();
        self_req.extensions_mut().insert(crate::auth::Claims {
            sub: "admin1@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(1),
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: None,
        });
        let self_upd = update(
            web::Path::from((ResourceName::UserResource, 1)),
            web::Json(DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "admin1@test.com",
                    "role": "Admin"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            self_req,
            s_data,
        )
        .await;
        assert_eq!(self_upd.status(), actix_web::http::StatusCode::FORBIDDEN);
    }

    #[actix_web::test]
    async fn test_creating_cacheable_resource_before_full_cache_load_preserves_existing_db_items_on_read_all()
    {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({ "name": "Branch 1" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({ "name": "Branch 2" })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        assert!(!s_data
            .cache
            .read()
            .await
            .is_fully_loaded(ResourceName::BranchResource));
        let admin_req = make_req_with_role(Some(crate::roles::Roles::Admin));
        let super_req = make_req_with_role(Some(crate::roles::Roles::SuperAdmin));

        // Tenant Admin cannot create BranchResource (403); SuperAdmin creates BranchResource id=3
        let denied_b3 = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({ "name": "Branch 3" })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_b3.status(), actix_web::http::StatusCode::FORBIDDEN);

        // Creating BranchResource id=3 before cache hydration writes id=3 into partial cache
        let w_b3 = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({ "name": "Branch 3" })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_b3.status(), actix_web::http::StatusCode::OK);
        assert!(!s_data
            .cache
            .read()
            .await
            .is_fully_loaded(ResourceName::BranchResource));

        // read("BranchResource", "all") must still fetch DB and return all 3 branches (1, 2, 3) via SSE
        let r_all_1 = read(
            web::Path::from(("BranchResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            super_req.clone(),
        )
        .await;
        assert_eq!(r_all_1.status(), actix_web::http::StatusCode::OK);
        let (meta_1, _, list_1) = parse_read_all_sse(r_all_1).await;
        assert_eq!(meta_1.total_items, 3);
        assert_eq!(list_1.len(), 3);
        assert!(s_data
            .cache
            .read()
            .await
            .is_fully_loaded(ResourceName::BranchResource));

        // Subsequent create of BranchResource id=4 updates already-hydrated cache -> read("all") returns 4 via SSE
        let w_b4 = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({ "name": "Branch 4" })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_b4.status(), actix_web::http::StatusCode::OK);

        let r_all_2 = read(
            web::Path::from(("BranchResource".to_string(), Some("all".to_string()))),
            s_data,
            super_req,
        )
        .await;
        assert_eq!(r_all_2.status(), actix_web::http::StatusCode::OK);
        let (meta_2, _, list_2) = parse_read_all_sse(r_all_2).await;
        assert_eq!(meta_2.total_items, 4);
        assert_eq!(list_2.len(), 4);
    }

    #[actix_web::test]
    async fn test_audit_trail_resource_access_control_and_immutability() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        let initial_entry = serde_json::json!({
            "schemaVersion": 1,
            "auditId": "AUD-IMMUTABLE-501",
            "timestamp": "2026-11-24T05:00:00Z",
            "category": "BILLING",
            "action": "CREATE",
            "outcome": "SUCCESS",
            "statusCode": 201,
            "resourceName": "BillResource",
            "resourceId": "77",
            "actor": { "email": "admin@narayani.com", "role": "Admin" },
            "request": { "method": "POST", "path": "/api/v1/bills/create" },
            "summary": "Created bill 77"
        });
        state.seed(
            ResourceName::AuditTrailResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::AuditTrailResource),
                inner_content: Some(initial_entry.clone()),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let sample_payload = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::AuditTrailResource),
            inner_content: Some(serde_json::json!({
                "schemaVersion": 1,
                "auditId": "AUD-DIRECT-502",
                "timestamp": "2026-11-24T06:00:00Z",
                "category": "RESOURCE",
                "action": "CREATE",
                "outcome": "SUCCESS",
                "statusCode": 200,
                "actor": { "role": "Admin" },
                "request": {},
                "summary": "Manual audit entry"
            })),
            external_content: None,
            sangh_branch: None,
        };

        for role in [
            None,
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
        ] {
            assert_eq!(
                read(
                    web::Path::from(("AuditTrailResource".to_string(), Some("501".to_string()))),
                    s_data.clone(),
                    make_req_with_role(role.clone()),
                )
                .await
                .status(),
                actix_web::http::StatusCode::FORBIDDEN
            );
            assert_eq!(
                read(
                    web::Path::from(("AuditTrailResource".to_string(), Some("all".to_string()))),
                    s_data.clone(),
                    make_req_with_role(role.clone()),
                )
                .await
                .status(),
                actix_web::http::StatusCode::FORBIDDEN
            );
            assert_eq!(
                search(
                    web::Path::from((
                        "AuditTrailResource".to_string(),
                        "category".to_string(),
                        "BILLING".to_string(),
                        "10".to_string(),
                    )),
                    make_req_with_role(role.clone()),
                    s_data.clone(),
                )
                .await
                .status(),
                actix_web::http::StatusCode::FORBIDDEN
            );
            assert_eq!(
                write(
                    web::Path::from(ResourceName::AuditTrailResource),
                    web::Json(sample_payload.clone()),
                    make_req_with_role(role.clone()),
                    s_data.clone(),
                )
                .await
                .status(),
                actix_web::http::StatusCode::FORBIDDEN
            );
            assert_eq!(
                update(
                    web::Path::from((ResourceName::AuditTrailResource, 501)),
                    web::Json(sample_payload.clone()),
                    make_req_with_role(role.clone()),
                    s_data.clone(),
                )
                .await
                .status(),
                actix_web::http::StatusCode::FORBIDDEN
            );
            assert_eq!(
                delete(
                    web::Path::from((ResourceName::AuditTrailResource, 501)),
                    s_data.clone(),
                    make_req_with_role(role),
                )
                .await
                .status(),
                actix_web::http::StatusCode::FORBIDDEN
            );
        }

        let admin_req = make_req_with_role(Some(crate::roles::Roles::Admin));
        assert_eq!(
            read(
                web::Path::from(("AuditTrailResource".to_string(), Some("501".to_string()))),
                s_data.clone(),
                admin_req.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            write(
                web::Path::from(ResourceName::AuditTrailResource),
                web::Json(sample_payload.clone()),
                admin_req,
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        let super_req = make_req_with_role(Some(crate::roles::Roles::SuperAdmin));
        assert_eq!(
            read(
                web::Path::from(("AuditTrailResource".to_string(), Some("501".to_string()))),
                s_data.clone(),
                super_req.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            write(
                web::Path::from(ResourceName::AuditTrailResource),
                web::Json(sample_payload.clone()),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            read(
                web::Path::from(("AuditTrailResource".to_string(), Some("all".to_string()))),
                s_data.clone(),
                super_req.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            search(
                web::Path::from((
                    "AuditTrailResource".to_string(),
                    "category".to_string(),
                    "BILLING".to_string(),
                    "10".to_string(),
                )),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        // Even SuperAdmin cannot modify or delete persisted AuditTrailResource entries
        assert_eq!(
            update(
                web::Path::from((ResourceName::AuditTrailResource, 501)),
                web::Json(sample_payload),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            delete(
                web::Path::from((ResourceName::AuditTrailResource, 501)),
                s_data,
                super_req,
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        let guard = db_state.lock().await;
        let table = ResourceName::AuditTrailResource.to_string().to_lowercase();
        let rows = guard.tables.get(&table).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].inner_content.as_ref(), Some(&initial_entry));
    }

    #[actix_web::test]
    async fn test_actions_write_update_delete_emit_structured_audit_entries_with_diff_and_redaction()
    {
        let actor_email = format!("struct-audit-{}@test.com", crate::audit::generate_audit_id());
        let state = crate::access::test_helpers::MockDbState::default();
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let admin_req = actix_web::test::TestRequest::default()
            .insert_header(("X-Request-Id", "req-audit-actions-1"))
            .to_http_request();
        admin_req.extensions_mut().insert(crate::auth::Claims {
            sub: actor_email.clone(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(950),
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        });
        let super_req = actix_web::test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(crate::auth::Claims {
            sub: actor_email.clone(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(951),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: None,
            sangh_branch: None,
        });

        let secret_1 = "SecretPassInitial123!";
        let secret_2 = "SecretPassRotated456!";

        let w_user = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "email": "target@test.com",
                    "password": secret_1,
                    "role": "User",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_user.status(), actix_web::http::StatusCode::OK);
        let created_user: DatabaseResource = parse_http_json(w_user).await;
        let target_uid = created_user.id.unwrap();

        let u_user = update(
            web::Path::from((ResourceName::UserResource, target_uid)),
            web::Json(DatabaseResource {
                id: Some(target_uid),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "target-updated@test.com",
                    "password": secret_2,
                    "role": "Operator",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(u_user.status(), actix_web::http::StatusCode::OK);

        let w_branch = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({ "name": "Old Branch Name" })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(w_branch.status(), actix_web::http::StatusCode::OK);
        let created_branch: DatabaseResource = parse_http_json(w_branch).await;
        let branch_id = created_branch.id.unwrap();

        assert_eq!(
            update(
                web::Path::from((ResourceName::BranchResource, branch_id)),
                web::Json(DatabaseResource {
                    id: Some(branch_id),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({ "name": "New Branch Name" })),
                    external_content: None,
                    sangh_branch: None,
                }),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        assert_eq!(
            delete(
                web::Path::from((ResourceName::BranchResource, branch_id)),
                s_data,
                super_req,
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        crate::audit::flush_audit_trail().await;

        let page = crate::audit::global_audit_logger()
            .query(&crate::audit::AuditTrailQuery {
                actor: Some(actor_email),
                ..Default::default()
            })
            .unwrap();

        let user_update = page
            .items
            .iter()
            .find(|e| {
                e.action == crate::audit::AuditAction::Update
                    && e.resource_name.as_deref() == Some("UserResource")
                    && e.resource_id.as_deref() == Some(target_uid.to_string().as_str())
            })
            .expect("UserResource Update audit entry");
        assert_eq!(
            user_update.category,
            crate::audit::AuditCategory::AccessControl
        );
        assert_eq!(
            user_update.request.request_id.as_deref(),
            Some("req-audit-actions-1")
        );
        assert!(user_update.changes.iter().any(|c| {
            c.path == "email"
                && c.old_value == Some(serde_json::json!("target@test.com"))
                && c.new_value == Some(serde_json::json!("target-updated@test.com"))
        }));
        assert!(user_update.changes.iter().any(|c| {
            c.path == "password"
                && c.old_value == Some(serde_json::json!("[REDACTED]"))
                && c.new_value == Some(serde_json::json!("[REDACTED]"))
        }));

        for item in &page.items {
            let s = serde_json::to_string(item).unwrap();
            assert!(!s.contains(secret_1));
            assert!(!s.contains(secret_2));
        }

        let branch_delete = page
            .items
            .iter()
            .find(|e| {
                e.action == crate::audit::AuditAction::Delete
                    && e.resource_name.as_deref() == Some("BranchResource")
                    && e.resource_id.as_deref() == Some(branch_id.to_string().as_str())
            })
            .expect("BranchResource Delete audit entry");
        assert_eq!(
            branch_delete
                .before_state
                .as_ref()
                .and_then(|v| v.get("name"))
                .and_then(|v| v.as_str()),
            Some("New Branch Name")
        );
    }

    #[actix_web::test]
    async fn test_v1_role_permission_policies_enforce_crud_search_branch_and_superadmin() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(90),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "total": 500,
                    "branchId": 1,
                    "status": "PAID",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let mk_claims = |email: &str, role: crate::roles::Roles, role_name: &str| {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: email.to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role,
                user_id: Some(3),
                jti: None,
                role_name: Some(role_name.to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: None,
            });
            req
        };

        let admin_req = mk_claims("admin@v1test.com", crate::roles::Roles::Admin, "Admin");
        let cashier_email = format!("cashier-{}@v1test.com", crate::audit::generate_audit_id());
        let cashier_req = mk_claims(&cashier_email, crate::roles::Roles::User, "Cashier");
        let viewer_req = mk_claims("viewer@v1test.com", crate::roles::Roles::User, "Viewer");
        let super_req = mk_claims("root@platform.com", crate::roles::Roles::SuperAdmin, "SuperAdmin");

        // Bootstrap Admin, Cashier ([1,2]), Viewer via generic /create/PermissionResource (SuperAdmin required)
        let admin_doc = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: serde_json::to_value(
                crate::permissions::default_admin_policy("loadboard-sthaniya", Some(3)),
            )
            .ok(),
            external_content: Some(serde_json::json!({})),
            sangh_branch: None,
        };
        assert_eq!(
            write(
                web::Path::from(ResourceName::PermissionResource),
                web::Json(admin_doc.clone()),
                admin_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            write(
                web::Path::from(ResourceName::PermissionResource),
                web::Json(admin_doc),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        let cashier_doc = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: serde_json::to_value(crate::permissions::default_cashier_policy(
                "loadboard-sthaniya",
                vec![1, 2],
                Some(3),
            ))
            .ok(),
            external_content: Some(serde_json::json!({})),
            sangh_branch: None,
        };
        assert_eq!(
            write(
                web::Path::from(ResourceName::PermissionResource),
                web::Json(cashier_doc),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        let viewer_doc = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: serde_json::to_value(crate::permissions::default_viewer_policy(
                "loadboard-sthaniya",
                Some(3),
            ))
            .ok(),
            external_content: Some(serde_json::json!({})),
            sangh_branch: None,
        };
        assert_eq!(
            write(
                web::Path::from(ResourceName::PermissionResource),
                web::Json(viewer_doc),
                super_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        // Cashier can create BillResource in branch 1, denied in branch 3 (outside branchIds [1, 2])
        assert_eq!(
            write(
                web::Path::from(ResourceName::BillResource),
                web::Json(DatabaseResource {
                    id: None,
                    resource_name: None,
                    inner_content: Some(serde_json::json!({ "total": 100, "branchId": 1 })),
                    external_content: None,
                    sangh_branch: None,
                }),
                cashier_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            write(
                web::Path::from(ResourceName::BillResource),
                web::Json(DatabaseResource {
                    id: None,
                    resource_name: None,
                    inner_content: Some(serde_json::json!({ "total": 100, "branchId": 3 })),
                    external_content: None,
                    sangh_branch: None,
                }),
                cashier_req.clone(),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // Deny always beats allow: even Admin cannot DELETE BillResource
        assert_eq!(
            delete(
                web::Path::from((ResourceName::BillResource, 90)),
                s_data.clone(),
                admin_req,
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // Viewer: allow {"*": ["READ"]} allows BillResource READ/search, while deny blocks User/Permission/Setting
        assert_eq!(
            read(
                web::Path::from(("BillResource".to_string(), Some("90".to_string()))),
                s_data.clone(),
                viewer_req.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            read(
                web::Path::from(("SettingResource".to_string(), Some("1".to_string()))),
                s_data.clone(),
                viewer_req,
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // Platform SuperAdmin works across tenants without a PermissionResource, and can filter with X-Tenant-Id
        let super_filtered_other = actix_web::test::TestRequest::default()
            .insert_header(("X-Tenant-Id", "another-tenant"))
            .to_http_request();
        super_filtered_other.extensions_mut().insert(crate::auth::Claims {
            sub: "root@platform.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(99),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: Some("loadboard-sthaniya".to_string()),
            sangh_branch: None,
        });
        let super_unfiltered_other = actix_web::test::TestRequest::default().to_http_request();
        super_unfiltered_other.extensions_mut().insert(crate::auth::Claims {
            sub: "root@platform.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(99),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: Some("another-tenant".to_string()),
            sangh_branch: None,
        });
        assert_eq!(
            delete(
                web::Path::from((ResourceName::BillResource, 90)),
                s_data.clone(),
                super_req,
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            read(
                web::Path::from(("SettingResource".to_string(), Some("1".to_string()))),
                s_data.clone(),
                super_filtered_other,
            )
            .await
            .status(),
            actix_web::http::StatusCode::NOT_FOUND
        );
        assert_eq!(
            read(
                web::Path::from(("SettingResource".to_string(), Some("1".to_string()))),
                s_data,
                super_unfiltered_other,
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );

        crate::audit::flush_audit_trail().await;
        let denied = crate::audit::global_audit_logger()
            .query(&crate::audit::AuditTrailQuery {
                actor: Some(cashier_email),
                action: Some("ACCESS_DENIED".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(denied.total, 1);
    }

    #[actix_web::test]
    async fn test_multi_tenant_isolation_anti_spoofing_and_superadmin_scope() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(1001),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "BA-01-PA-1001",
                    "SanghBranch": "Branch Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(1002),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "LU-02-KHA-2002",
                    "SanghBranch": "Branch Beta"
                })),
                external_content: None,
                sangh_branch: Some("Branch Beta".to_string()),
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        // Tenant Admin attempts to spoof Branch Beta via headers
        let admin_alpha_spoof = actix_web::test::TestRequest::default()
            .insert_header(("X-Sangh-Branch", "Branch Beta"))
            .insert_header(("X-Tenant-Id", "branch-beta"))
            .to_http_request();
        admin_alpha_spoof.extensions_mut().insert(crate::auth::Claims {
            sub: "admin-alpha@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(10),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("branch-alpha".to_string()),
            sangh_branch: Some("Branch Alpha".to_string()),
        });

        let alpha_all = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            admin_alpha_spoof.clone(),
        )
        .await;
        assert_eq!(alpha_all.status(), actix_web::http::StatusCode::OK);
        let (_, _, alpha_items) = parse_read_all_sse(alpha_all).await;
        assert_eq!(alpha_items.len(), 1);
        assert_eq!(alpha_items[0].id, Some(1001));

        let alpha_cross_read = read(
            web::Path::from(("VehicleResource".to_string(), Some("1002".to_string()))),
            s_data.clone(),
            admin_alpha_spoof.clone(),
        )
        .await;
        assert_eq!(alpha_cross_read.status(), actix_web::http::StatusCode::NOT_FOUND);

        let alpha_cross_search = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "vehicleNumber".to_string(),
                "LU-02-KHA-2002".to_string(),
                "10".to_string(),
            )),
            admin_alpha_spoof.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(alpha_cross_search.status(), actix_web::http::StatusCode::NOT_FOUND);

        let alpha_cross_write = write(
            web::Path::from(ResourceName::VehicleResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "LU-02-KHA-9999",
                    "SanghBranch": "Branch Beta"
                })),
                external_content: None,
                sangh_branch: Some("Branch Beta".to_string()),
            }),
            admin_alpha_spoof,
            s_data.clone(),
        )
        .await;
        assert_eq!(alpha_cross_write.status(), actix_web::http::StatusCode::FORBIDDEN);

        // SuperAdmin without filter header sees all tenants
        let super_all_req = make_req_with_role(Some(crate::roles::Roles::SuperAdmin));
        let super_all_resp = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            super_all_req,
        )
        .await;
        assert_eq!(super_all_resp.status(), actix_web::http::StatusCode::OK);
        let (_, _, super_all_items) = parse_read_all_sse(super_all_resp).await;
        assert_eq!(super_all_items.len(), 2);

        // SuperAdmin with X-Sangh-Branch filters down to Branch Beta
        let super_beta_req = actix_web::test::TestRequest::default()
            .insert_header(("X-Sangh-Branch", "Branch Beta"))
            .to_http_request();
        super_beta_req.extensions_mut().insert(crate::auth::Claims {
            sub: "root@platform.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(1),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: None,
            sangh_branch: None,
        });
        let super_beta_resp = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data,
            super_beta_req,
        )
        .await;
        assert_eq!(super_beta_resp.status(), actix_web::http::StatusCode::OK);
        let (_, _, super_beta_items) = parse_read_all_sse(super_beta_resp).await;
        assert_eq!(super_beta_items.len(), 1);
        assert_eq!(super_beta_items[0].id, Some(1002));
    }

    #[actix_web::test]
    async fn test_read_all_sse_default_batch_25_custom_batch_metadata_and_single_id_json() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        for i in 1..=60_i32 {
            let branch = if i <= 35 { "Branch Alpha" } else { "Branch Beta" };
            let ext = if i % 2 == 0 {
                Some(serde_json::json!({ "synced": true }))
            } else {
                None
            };
            state.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(i),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "vehicleNumber": format!("BA-01-PA-{i:04}"),
                        "ownerName": format!("Owner {i}"),
                        "SanghBranch": branch
                    })),
                    external_content: ext,
                    sangh_branch: Some(branch.to_string()),
                },
            );
        }
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let make_super_uri = |uri: &str| {
            let req = actix_web::test::TestRequest::get()
                .uri(uri)
                .to_http_request();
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
            });
            req
        };

        // 1. Default batch_size (omitted -> 25): 60 items = chunks [25, 25, 10]
        let resp_default = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            make_super_uri("/api/v1/read/VehicleResource/all"),
        )
        .await;
        assert_eq!(resp_default.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            resp_default
                .headers()
                .get("X-Batch-Size")
                .and_then(|v| v.to_str().ok()),
            Some("25")
        );
        assert_eq!(
            resp_default
                .headers()
                .get("X-Total-Items")
                .and_then(|v| v.to_str().ok()),
            Some("60")
        );
        let (meta_def, chunks_def, items_def) = parse_read_all_sse(resp_default).await;
        assert_eq!(meta_def.resource_name, "VehicleResource");
        assert_eq!(meta_def.total_items, 60);
        assert_eq!(meta_def.batch_size, 25);
        assert_eq!(meta_def.total_batches, 3);
        assert_eq!(meta_def.ids.len(), 60);
        assert_eq!(meta_def.item_metadata.len(), 60);
        assert_eq!(
            meta_def.sangh_branches,
            vec!["Branch Alpha".to_string(), "Branch Beta".to_string()]
        );
        assert!(meta_def.content_keys.contains(&"vehicleNumber".to_string()));
        assert!(meta_def.content_keys.contains(&"ownerName".to_string()));
        assert_eq!(meta_def.item_metadata[1].has_external_content, true);
        assert_eq!(meta_def.item_metadata[0].has_external_content, false);
        assert_eq!(chunks_def.len(), 3);
        assert_eq!(chunks_def[0].count, 25);
        assert!(chunks_def[0].has_more);
        assert_eq!(chunks_def[1].count, 25);
        assert!(chunks_def[1].has_more);
        assert_eq!(chunks_def[2].count, 10);
        assert!(!chunks_def[2].has_more);
        assert_eq!(items_def.len(), 60);

        // 2. Explicit batch_size=none -> falls back to default 25
        let resp_none = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            make_super_uri("/api/v1/read/VehicleResource/all?batch_size=none"),
        )
        .await;
        assert_eq!(resp_none.status(), actix_web::http::StatusCode::OK);
        let (meta_none, chunks_none, _) = parse_read_all_sse(resp_none).await;
        assert_eq!(meta_none.batch_size, 25);
        assert_eq!(chunks_none.len(), 3);

        // 3. Query ?batch_size=10 -> 6 chunks of 10
        let resp_q10 = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            make_super_uri("/api/v1/read/VehicleResource/all?batch_size=10"),
        )
        .await;
        assert_eq!(resp_q10.status(), actix_web::http::StatusCode::OK);
        let (meta_q10, chunks_q10, items_q10) = parse_read_all_sse(resp_q10).await;
        assert_eq!(meta_q10.batch_size, 10);
        assert_eq!(meta_q10.total_batches, 6);
        assert_eq!(chunks_q10.len(), 6);
        assert_eq!(items_q10.len(), 60);

        // 4. Optional path /{batch_size} = 15 -> 4 chunks of 15
        let resp_p15 = read_with_batch_size(
            web::Path::from((
                "VehicleResource".to_string(),
                "all".to_string(),
                Some("15".to_string()),
            )),
            s_data.clone(),
            make_super_uri("/api/v1/read/VehicleResource/all/15"),
        )
        .await;
        assert_eq!(resp_p15.status(), actix_web::http::StatusCode::OK);
        let (meta_p15, chunks_p15, items_p15) = parse_read_all_sse(resp_p15).await;
        assert_eq!(meta_p15.batch_size, 15);
        assert_eq!(meta_p15.total_batches, 4);
        assert_eq!(chunks_p15.len(), 4);
        assert_eq!(items_p15.len(), 60);

        // 5. Invalid batch_size rejected cleanly
        let resp_zero = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            make_super_uri("/api/v1/read/VehicleResource/all?batch_size=0"),
        )
        .await;
        assert_eq!(resp_zero.status(), actix_web::http::StatusCode::BAD_REQUEST);

        // 6. Single numeric ID continues returning standard JSON (not SSE)
        let resp_one = read(
            web::Path::from(("VehicleResource".to_string(), Some("1".to_string()))),
            s_data,
            make_super_uri("/api/v1/read/VehicleResource/1"),
        )
        .await;
        assert_eq!(resp_one.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            resp_one
                .headers()
                .get(actix_web::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let single: DatabaseResource = parse_http_json(resp_one).await;
        assert_eq!(single.id, Some(1));
    }
}
