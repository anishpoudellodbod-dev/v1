use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;

use actix_web::{
    error::ErrorInternalServerError,
    http::{header, StatusCode},
    web,
    Error,
    HttpRequest,
    HttpResponse,
};

use bytes::Bytes;
use futures_util::stream::{self};
use serde_json::json;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
};

pub async fn search(
    path: web::Path<(
        String,
        String,
        String,
        String,
        Option<String>,
    )>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (
        resource_name,
        search_item,
        search_query,
        batch_limit,
        offset,
    ) = path.into_inner();

    let resource_name: ResourceName = match ResourceName::from_str_case_insensitive(&resource_name) {
        Some(resource_name) => resource_name,
        None => {
            return HttpResponse::BadRequest()
                .body("Invalid resource name");
        }
    };

    let policy_outcome = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::READ,
        if resource_name == ResourceName::BillResource {
            None
        } else {
            crate::permissions::extract_branch_id_from_req(&req)
        },
    )
    .await;

    if let Some(denied_body) = policy_outcome.denied_body() {
        return crate::permissions::forbidden_response(denied_body);
    }

    match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
        crate::permissions::PermissionCheckOutcome::Allowed { .. } => {}
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if resource_name == ResourceName::UserResource
                || resource_name == ResourceName::PermissionResource
            {
                let label = resource_name.to_string();
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::READ),
                    Some(&format!(
                        "Stream search on {} is restricted when legacy RBAC fallback is active.",
                        label
                    )),
                );
                return crate::permissions::forbidden_response(body);
            }
            if (resource_name == ResourceName::ActionLogsResource
                || resource_name == ResourceName::AuditTrailResource)
                && !crate::actions::is_super_admin(&req)
            {
                let label = resource_name.to_string();
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::READ),
                    Some(&format!("Streaming/searching {} requires SuperAdmin access.", label)),
                );
                return crate::permissions::forbidden_response(body);
            }
            if !crate::actions::is_admin(&req) {
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::Admin, crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::READ),
                    None,
                );
                return crate::permissions::forbidden_response(body);
            }
        }
    }

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let is_super_admin = crate::actions::is_super_admin(&req);
    let allow_sms_secrets = is_super_admin;

    let batch_limit: usize = if batch_limit.eq_ignore_ascii_case("all") {
        5000
    } else {
        match batch_limit.parse::<usize>() {
            Ok(0) => {
                return HttpResponse::BadRequest()
                    .body("Batch limit must be greater than zero");
            }
            Ok(limit) => limit,
            Err(_) => {
                return HttpResponse::BadRequest()
                    .body("Invalid batch limit");
            }
        }
    };

    let starting_offset = match offset
        .as_deref()
        .unwrap_or("0")
        .parse::<usize>()
    {
        Ok(offset) => offset,
        Err(_) => {
            return HttpResponse::BadRequest()
                .body("Invalid offset");
        }
    };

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

    let mut remaining_ids: VecDeque<i32> = {
        let cache = s_data.cache.read().await;
        let mut matched_ids = cache.search_matching_ids_scoped(
            resource_name,
            &search_item,
            &search_query,
            &tenant_ctx,
        );
        if resource_name == ResourceName::UserResource && !is_super_admin {
            matched_ids.retain(|id| {
                cache
                    .cache
                    .get(&ResourceName::UserResource)
                    .and_then(|m| m.get(id))
                    .and_then(|u| u.inner_content.as_ref())
                    .is_none_or(|inner| !crate::actions::user_payload_targets_super_admin(inner))
            });
        }
        if resource_name == ResourceName::BillResource {
            if let Some(bfilter) =
                crate::permissions::resolve_effective_bill_read_branch_filter(&req, &cache)
            {
                matched_ids.retain(|id| {
                    cache
                        .read_ref(ResourceName::BillResource, *id)
                        .is_some_and(|r| bfilter.allows_bill_resource(r))
                });
            }
        }
        matched_ids.into_iter().skip(starting_offset).collect()
    };

    if remaining_ids.is_empty() {
        return HttpResponse::NotFound().body(format!(
            "No resources found for search query: {}",
            search_query
        ));
    }

    let first_batch = {
        let cache = s_data.cache.read().await;
        take_search_batch(
            &cache,
            resource_name,
            &mut remaining_ids,
            batch_limit,
            allow_sms_secrets,
        )
    };

    if first_batch.is_empty() {
        return HttpResponse::NotFound().body(format!(
            "No resources found for search query: {}",
            search_query
        ));
    }

    let initial_state = SearchStreamState {
        s_data: s_data.get_ref().clone(),
        resource_name,
        batch_limit,
        allow_sms_secrets,
        finished: remaining_ids.is_empty(),
        remaining_ids,
        pending: resources_to_ndjson_chunks(first_batch),
    };

    let response_stream = stream::unfold(
        initial_state,
        move |mut state| {
            async move {
                loop {
                    if let Some(chunk) = state.pending.pop_front() {
                        return Some((chunk, state));
                    }

                    if state.finished || state.remaining_ids.is_empty() {
                        return None;
                    }

                    tokio::task::yield_now().await;

                    let resources = {
                        let cache = state.s_data.cache.read().await;
                        take_search_batch(
                            &cache,
                            state.resource_name,
                            &mut state.remaining_ids,
                            state.batch_limit,
                            state.allow_sms_secrets,
                        )
                    };

                    if resources.is_empty() {
                        return None;
                    }

                    state.finished = state.remaining_ids.is_empty();
                    state.pending = resources_to_ndjson_chunks(resources);
                }
            }
        },
    );

    HttpResponse::Ok()
        .insert_header((
            header::CONTENT_TYPE,
            "application/x-ndjson; charset=utf-8",
        ))
        .insert_header((
            header::CACHE_CONTROL,
            "no-cache, no-store, no-transform",
        ))
        .insert_header((
            header::CONTENT_ENCODING,
            "identity",
        ))
        .insert_header(("X-Accel-Buffering", "no"))
        .insert_header((
            "X-Batch-Size",
            batch_limit.to_string(),
        ))
        .insert_header((
            "X-Starting-Offset",
            starting_offset.to_string(),
        ))
        .streaming::<_, Error>(response_stream)
}

struct SearchStreamState {
    s_data: Arc<ServerData>,
    resource_name: ResourceName,
    batch_limit: usize,
    allow_sms_secrets: bool,
    remaining_ids: VecDeque<i32>,
    pending: VecDeque<Result<Bytes, Error>>,
    finished: bool,
}

fn prepare_stream_resource(
    mut res: DatabaseResource,
    resource_name: ResourceName,
    allow_sms_secrets: bool,
) -> DatabaseResource {
    if resource_name == ResourceName::SettingResource && !allow_sms_secrets {
        crate::actions::redact_sms_secrets_on_resource(&mut res, false);
    } else if resource_name == ResourceName::UserResource {
        crate::actions::sanitize_user_search_results(&mut res);
    }
    res
}

fn take_search_batch(
    cache: &crate::cache::Cache,
    resource_name: ResourceName,
    remaining_ids: &mut VecDeque<i32>,
    batch_limit: usize,
    allow_sms_secrets: bool,
) -> Vec<DatabaseResource> {
    let mut batch = Vec::with_capacity(batch_limit.min(remaining_ids.len()));
    while batch.len() < batch_limit {
        let Some(id) = remaining_ids.pop_front() else {
            break;
        };
        if let Some(res) = cache.read(resource_name, id) {
            batch.push(prepare_stream_resource(
                res,
                resource_name,
                allow_sms_secrets,
            ));
        }
    }
    batch
}

fn resources_to_ndjson_chunks(
    resources: Vec<DatabaseResource>,
) -> VecDeque<Result<Bytes, Error>> {
    let mut chunks = VecDeque::with_capacity(resources.len());
    crate::http_cache::with_scratch_buf(|buf| {
        for resource in &resources {
            buf.clear();
            match serde_json::to_writer(&mut *buf, resource) {
                Ok(()) => {
                    buf.push(b'\n');
                    chunks.push_back(Ok(Bytes::copy_from_slice(buf)));
                }
                Err(err) => {
                    chunks.push_back(Err(ErrorInternalServerError(err)));
                }
            }
        }
    });
    chunks
}

const DEFAULT_SSE_BATCH_SIZE: usize = 25;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamOffset {
    Index(usize),
    Tail,
}

fn is_none_token(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("none")
        || trimmed.eq_ignore_ascii_case("null")
}

fn parse_batch_size(raw: Option<&str>) -> Result<usize, &'static str> {
    match raw {
        None => Ok(DEFAULT_SSE_BATCH_SIZE),
        Some(s) if is_none_token(s) => Ok(DEFAULT_SSE_BATCH_SIZE),
        Some(s) => match s.trim().parse::<usize>() {
            Ok(0) => Err("Batch size must be greater than zero"),
            Ok(n) => Ok(n),
            Err(_) => Err("Invalid batch size"),
        },
    }
}

fn parse_offset(raw: Option<&str>) -> Result<StreamOffset, &'static str> {
    match raw {
        None => Ok(StreamOffset::Index(0)),
        Some(s) if is_none_token(s) => Ok(StreamOffset::Index(0)),
        Some(s) if s.trim().eq_ignore_ascii_case("all") => Ok(StreamOffset::Tail),
        Some(s) => match s.trim().parse::<usize>() {
            Ok(n) => Ok(StreamOffset::Index(n)),
            Err(_) => Err("Invalid offset"),
        },
    }
}

fn parse_batch_count(raw: Option<&str>) -> Result<Option<usize>, &'static str> {
    match raw {
        None => Ok(None),
        Some(s) if is_none_token(s) || s.trim().eq_ignore_ascii_case("all") => Ok(None),
        Some(s) => match s.trim().parse::<usize>() {
            Ok(0) => Err("Batch count must be greater than zero"),
            Ok(k) => Ok(Some(k)),
            Err(_) => Err("Invalid batch count"),
        },
    }
}

fn sse_frame(event_name: &str, event_id: u64, value: &serde_json::Value) -> Result<Bytes, Error> {
    crate::http_cache::with_scratch_buf(|buf| {
        let mut id_buf = itoa::Buffer::new();
        buf.extend_from_slice(b"id: ");
        buf.extend_from_slice(id_buf.format(event_id).as_bytes());
        buf.extend_from_slice(b"\nevent: ");
        buf.extend_from_slice(event_name.as_bytes());
        buf.extend_from_slice(b"\ndata: ");
        serde_json::to_writer(&mut *buf, value).map_err(ErrorInternalServerError)?;
        buf.extend_from_slice(b"\n\n");
        Ok(Bytes::copy_from_slice(buf))
    })
}

fn collect_sse_row_metadata(
    item: &DatabaseResource,
    ids: &mut Vec<i32>,
    sangh_set: &mut BTreeSet<String>,
    content_key_set: &mut BTreeSet<String>,
) {
    if let Some(id) = item.id {
        ids.push(id);
    }
    if let Some(branch) = item.sangh_branch.as_deref().map(str::trim) {
        if !branch.is_empty() {
            sangh_set.insert(branch.to_string());
        }
    }
    if let Some(obj) = item.inner_content.as_ref().and_then(serde_json::Value::as_object) {
        for k in obj.keys() {
            content_key_set.insert(k.clone());
        }
    }
}

enum ReadAllSsePhase {
    Metadata,
    Batch(usize),
    Done,
    Finished,
}

enum SseBatchSource {
    CachedIds(VecDeque<i32>),
    OwnedRows(VecDeque<DatabaseResource>),
}

impl SseBatchSource {
    fn is_empty(&self) -> bool {
        match self {
            Self::CachedIds(ids) => ids.is_empty(),
            Self::OwnedRows(rows) => rows.is_empty(),
        }
    }
}

struct ReadAllSseState {
    phase: ReadAllSsePhase,
    s_data: Arc<ServerData>,
    resource_name: ResourceName,
    resource_label: String,
    allow_sms_secrets: bool,
    fields: Option<Vec<String>>,
    total_items: usize,
    returned_items: usize,
    batch_size: usize,
    starting_offset: usize,
    requested_batch_count: Option<usize>,
    total_batches: usize,
    ids: Vec<i32>,
    sangh_branches: Vec<String>,
    content_keys: Vec<String>,
    source: SseBatchSource,
}

/// Streams all authorized, tenant-scoped rows for a generic resource over Server-Sent Events (SSE).
/// Route: `GET /api/v1/streams/read/{ResourceName}/{batch_size}/{offset}/{batch_count}`
pub async fn read_all_sse(
    path: web::Path<(String, String, String, String)>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (resource_name_raw, batch_size_raw, offset_raw, batch_count_raw) = path.into_inner();
    read_all_sse_handler(
        resource_name_raw,
        Some(batch_size_raw),
        Some(offset_raw),
        Some(batch_count_raw),
        req,
        s_data,
    )
    .await
}

/// SSE read-all variant with optional `batch_count` omitted (defaults to all remaining batches).
pub async fn read_all_sse_without_batch_count(
    path: web::Path<(String, String, String)>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (resource_name_raw, batch_size_raw, offset_raw) = path.into_inner();
    read_all_sse_handler(
        resource_name_raw,
        Some(batch_size_raw),
        Some(offset_raw),
        None,
        req,
        s_data,
    )
    .await
}

/// SSE read-all variant with optional `offset` and `batch_count` omitted (defaults to start=0, all batches).
pub async fn read_all_sse_without_offset(
    path: web::Path<(String, String)>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (resource_name_raw, batch_size_raw) = path.into_inner();
    read_all_sse_handler(
        resource_name_raw,
        Some(batch_size_raw),
        None,
        None,
        req,
        s_data,
    )
    .await
}

/// SSE read-all variant with only `ResourceName` supplied (defaults to batch_size=25, offset=0, batch_count=all).
pub async fn read_all_sse_default(
    path: web::Path<String>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let resource_name_raw = path.into_inner();
    read_all_sse_handler(resource_name_raw, None, None, None, req, s_data).await
}

async fn read_all_sse_handler(
    resource_name_raw: String,
    batch_size_raw: Option<String>,
    offset_raw: Option<String>,
    batch_count_raw: Option<String>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (response, resource_label, resource_id, details, policy_denied) = read_all_sse_inner(
        resource_name_raw,
        batch_size_raw,
        offset_raw,
        batch_count_raw,
        s_data,
        &req,
    )
    .await;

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

    if response.status() == StatusCode::FORBIDDEN && !policy_denied {
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::AccessControl,
            action: crate::audit::AuditAction::AccessDenied,
            status_code: response.status().as_u16(),
            started_at: Some(started_at),
            resource_name: Some(resource_label),
            resource_id,
            summary: details.unwrap_or_else(|| "SSE stream read access denied".to_string()),
            ..Default::default()
        });
    }

    response
}

async fn read_all_sse_inner(
    resource_name_raw: String,
    batch_size_raw: Option<String>,
    offset_raw: Option<String>,
    batch_count_raw: Option<String>,
    s_data: web::Data<Arc<ServerData>>,
    req: &HttpRequest,
) -> (HttpResponse, String, Option<String>, Option<String>, bool) {
    let resource_id_log = Some("all".to_string());

    let resource_name = match ResourceName::from_str_case_insensitive(&resource_name_raw) {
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

    let batch_size = match parse_batch_size(batch_size_raw.as_deref()) {
        Ok(size) => size,
        Err(msg) => {
            return (
                HttpResponse::BadRequest().body(msg),
                resource_label,
                resource_id_log,
                Some(msg.to_string()),
                false,
            );
        }
    };

    let parsed_offset = match parse_offset(offset_raw.as_deref()) {
        Ok(offset) => offset,
        Err(msg) => {
            return (
                HttpResponse::BadRequest().body(msg),
                resource_label,
                resource_id_log,
                Some(msg.to_string()),
                false,
            );
        }
    };

    let parsed_batch_count = match parse_batch_count(batch_count_raw.as_deref()) {
        Ok(count) => count,
        Err(msg) => {
            return (
                HttpResponse::BadRequest().body(msg),
                resource_label,
                resource_id_log,
                Some(msg.to_string()),
                false,
            );
        }
    };

    let policy_outcome = crate::permissions::enforce_request_permission(
        req,
        &s_data,
        crate::permissions::canonical_resource_name(resource_name),
        crate::permissions::action::READ,
        if resource_name == ResourceName::BillResource {
            None
        } else {
            crate::permissions::extract_branch_id_from_req(req)
        },
    )
    .await;

    if let Some(denied_body) = policy_outcome.denied_body() {
        let msg = denied_body.message.clone();
        return (
            crate::permissions::forbidden_response(denied_body),
            resource_label,
            resource_id_log,
            Some(msg),
            true,
        );
    }

    let is_legacy = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
        crate::permissions::PermissionCheckOutcome::Allowed { .. } => false,
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => true,
    };

    let tenant_ctx = crate::actions::resolve_request_tenant_context(req, &s_data).await;
    let allow_sms_secrets = crate::actions::is_super_admin(req);

    if is_legacy
        && (resource_name == ResourceName::ActionLogsResource
            || resource_name == ResourceName::AuditTrailResource)
        && !crate::actions::is_super_admin(req)
    {
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[crate::roles::Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::READ),
            Some(&format!("Streaming {} requires SuperAdmin access.", resource_label)),
        );
        return (
            crate::permissions::forbidden_response(body),
            resource_label.clone(),
            resource_id_log,
            Some(format!("Non-SuperAdmin SSE read {} rejected", resource_label)),
            false,
        );
    }

    let batch_count_header = parsed_batch_count
        .map(|k| k.to_string())
        .unwrap_or_else(|| "all".to_string());
    let fields = crate::http_cache::parse_fields_param(req);

    let (total_items, starting_offset, returned_items, total_batches, ids, sangh_branches, content_keys, source) =
        if matches!(
            resource_name,
            ResourceName::UserResource
                | ResourceName::PermissionResource
                | ResourceName::ActionLogsResource
                | ResourceName::AuditTrailResource
        ) {
            if is_legacy
                && matches!(
                    resource_name,
                    ResourceName::UserResource | ResourceName::PermissionResource
                )
                && !crate::actions::is_admin(req)
            {
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(req).as_deref(),
                    &[crate::roles::Roles::Admin, crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::READ),
                    Some(&format!(
                        "Streaming {} requires Admin or SuperAdmin access.",
                        resource_label
                    )),
                );
                return (
                    crate::permissions::forbidden_response(body),
                    resource_label.clone(),
                    resource_id_log,
                    Some(format!("Non-admin SSE read {} rejected", resource_label)),
                    false,
                );
            }

            let mut db_rows = match s_data
                .db
                .read_all_resource_scoped(resource_name, &tenant_ctx)
                .await
            {
                Ok(resources) => resources,
                Err(err) => {
                    let msg = format!("Failed to read {}: {:?}", resource_label, err);
                    return (
                        HttpResponse::InternalServerError().body(msg.clone()),
                        resource_label,
                        resource_id_log,
                        Some(msg),
                        false,
                    );
                }
            };

            if resource_name == ResourceName::UserResource {
                if !tenant_ctx.is_super_admin() {
                    db_rows.retain(|u| {
                        !u.inner_content
                            .as_ref()
                            .is_some_and(crate::actions::user_payload_targets_super_admin)
                    });
                }
                for u in &mut db_rows {
                    crate::actions::sanitize_user_search_results(u);
                }
            }

            db_rows.retain(crate::http_cache::is_non_null_tombstone);
            db_rows.sort_by(|a, b| {
                a.id.unwrap_or(i32::MAX)
                    .cmp(&b.id.unwrap_or(i32::MAX))
                    .then_with(|| a.sangh_branch.as_deref().cmp(&b.sangh_branch.as_deref()))
            });

            let total_items = db_rows.len();
            if total_items == 0 {
                return (
                    HttpResponse::NotFound().body(format!(
                        "No resources found for resource name: {:?} in database",
                        resource_name
                    )),
                    resource_label,
                    resource_id_log,
                    Some("No rows found".to_string()),
                    false,
                );
            }

            let starting_offset = match parsed_offset {
                StreamOffset::Index(idx) => idx,
                StreamOffset::Tail => total_items.saturating_sub(batch_size),
            };
            if starting_offset >= total_items {
                let msg = format!(
                    "Offset {} is out of range for {} item(s)",
                    starting_offset, total_items
                );
                return (
                    HttpResponse::NotFound().body(msg.clone()),
                    resource_label,
                    resource_id_log,
                    Some(msg),
                    false,
                );
            }

            let remaining = total_items - starting_offset;
            let max_items = match parsed_batch_count {
                Some(k) => k.saturating_mul(batch_size).min(remaining),
                None => remaining,
            };

            let selected_rows: Vec<DatabaseResource> = db_rows
                .into_iter()
                .skip(starting_offset)
                .take(max_items)
                .collect();
            let returned_items = selected_rows.len();
            let total_batches = returned_items.div_ceil(batch_size);

            let mut ids = Vec::with_capacity(returned_items);
            let mut sangh_set = BTreeSet::new();
            let mut content_key_set = BTreeSet::new();
            for item in &selected_rows {
                collect_sse_row_metadata(item, &mut ids, &mut sangh_set, &mut content_key_set);
            }

            (
                total_items,
                starting_offset,
                returned_items,
                total_batches,
                ids,
                sangh_set.into_iter().collect::<Vec<String>>(),
                content_key_set.into_iter().collect::<Vec<String>>(),
                SseBatchSource::OwnedRows(VecDeque::from(selected_rows)),
            )
        } else {
            let needs_db_load = {
                let cache = s_data.cache.read().await;
                if cache.is_fully_loaded(resource_name) {
                    let all_empty = cache
                        .read_all(resource_name)
                        .map(|v| v.is_empty())
                        .unwrap_or(true);
                    let scoped_empty = cache
                        .read_all_scoped_entries(resource_name, &tenant_ctx)
                        .is_empty();
                    scoped_empty && all_empty
                } else {
                    true
                }
            };

            if needs_db_load {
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

                {
                    let mut cache = s_data.cache.write().await;
                    for resource in db_resources {
                        if let Some(rid) = resource.id {
                            cache.write(resource_name, rid, resource);
                        }
                    }
                    cache.mark_fully_loaded(resource_name);
                }
            }

            let cache = s_data.cache.read().await;
            let bill_branch_filter = if resource_name == ResourceName::BillResource {
                crate::permissions::resolve_effective_bill_read_branch_filter(req, &cache)
            } else {
                None
            };
            let mut entries: Vec<(i32, i32, String)> = cache
                .read_all_scoped_entries(resource_name, &tenant_ctx)
                .into_iter()
                .filter(|(_, res)| {
                    crate::http_cache::is_non_null_tombstone(res)
                        && bill_branch_filter
                            .as_ref()
                            .is_none_or(|f| f.allows_bill_resource(res))
                })
                .map(|(key, res)| {
                    (
                        key,
                        res.id.unwrap_or(i32::MAX),
                        res.sangh_branch.clone().unwrap_or_default(),
                    )
                })
                .collect();
            entries.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)).then_with(|| a.0.cmp(&b.0)));

            let total_items = entries.len();
            if total_items == 0 {
                return (
                    HttpResponse::NotFound().body(format!(
                        "No resources found for resource name: {:?} in database",
                        resource_name
                    )),
                    resource_label,
                    resource_id_log,
                    Some("No rows found".to_string()),
                    false,
                );
            }

            let starting_offset = match parsed_offset {
                StreamOffset::Index(idx) => idx,
                StreamOffset::Tail => total_items.saturating_sub(batch_size),
            };
            if starting_offset >= total_items {
                let msg = format!(
                    "Offset {} is out of range for {} item(s)",
                    starting_offset, total_items
                );
                return (
                    HttpResponse::NotFound().body(msg.clone()),
                    resource_label,
                    resource_id_log,
                    Some(msg),
                    false,
                );
            }

            let remaining = total_items - starting_offset;
            let max_items = match parsed_batch_count {
                Some(k) => k.saturating_mul(batch_size).min(remaining),
                None => remaining,
            };

            let selected_keys: Vec<i32> = entries
                .into_iter()
                .skip(starting_offset)
                .take(max_items)
                .map(|(key, _, _)| key)
                .collect();
            let returned_items = selected_keys.len();
            let total_batches = returned_items.div_ceil(batch_size);

            let mut ids = Vec::with_capacity(returned_items);
            let mut sangh_set = BTreeSet::new();
            let mut content_key_set = BTreeSet::new();
            for &key in &selected_keys {
                if let Some(item) = cache.cache.get(&resource_name).and_then(|m| m.get(&key)) {
                    collect_sse_row_metadata(item, &mut ids, &mut sangh_set, &mut content_key_set);
                }
            }

            (
                total_items,
                starting_offset,
                returned_items,
                total_batches,
                ids,
                sangh_set.into_iter().collect::<Vec<String>>(),
                content_key_set.into_iter().collect::<Vec<String>>(),
                SseBatchSource::CachedIds(VecDeque::from(selected_keys)),
            )
        };

    let summary_detail = format!(
        "Streamed {} {} row(s) in {} SSE batch(es) from offset {} (batch_size={})",
        returned_items, resource_label, total_batches, starting_offset, batch_size
    );
    let initial_state = ReadAllSseState {
        phase: ReadAllSsePhase::Metadata,
        s_data: s_data.get_ref().clone(),
        resource_name,
        resource_label: resource_label.clone(),
        allow_sms_secrets,
        fields,
        total_items,
        returned_items,
        batch_size,
        starting_offset,
        requested_batch_count: parsed_batch_count,
        total_batches,
        ids,
        sangh_branches,
        content_keys,
        source,
    };

    let response_stream = stream::unfold(initial_state, |mut state| async move {
        match state.phase {
            ReadAllSsePhase::Metadata => {
                let payload = json!({
                    "resourceName": state.resource_label,
                    "totalItems": state.total_items,
                    "returnedItems": state.returned_items,
                    "batchSize": state.batch_size,
                    "startingOffset": state.starting_offset,
                    "requestedBatchCount": state.requested_batch_count,
                    "totalBatches": state.total_batches,
                    "ids": state.ids,
                    "sanghBranches": state.sangh_branches,
                    "contentKeys": state.content_keys,
                });
                let frame = sse_frame("metadata", 1, &payload);
                state.phase = if state.source.is_empty() {
                    ReadAllSsePhase::Done
                } else {
                    ReadAllSsePhase::Batch(0)
                };
                Some((frame, state))
            }
            ReadAllSsePhase::Batch(batch_idx) => {
                tokio::task::yield_now().await;
                let items: Vec<serde_json::Value> = match &mut state.source {
                    SseBatchSource::OwnedRows(rows) => {
                        let mut out = Vec::with_capacity(state.batch_size.min(rows.len()));
                        while out.len() < state.batch_size {
                            let Some(r) = rows.pop_front() else {
                                break;
                            };
                            let val = if let Some(ref f) = state.fields {
                                crate::http_cache::project_resource_fields(&r, f)
                            } else {
                                serde_json::to_value(&r).unwrap_or(serde_json::Value::Null)
                            };
                            out.push(val);
                        }
                        out
                    }
                    SseBatchSource::CachedIds(keys) => {
                        let cache = state.s_data.cache.read().await;
                        let mut out = Vec::with_capacity(state.batch_size.min(keys.len()));
                        while out.len() < state.batch_size {
                            let Some(key) = keys.pop_front() else {
                                break;
                            };
                            if let Some(r) = cache.read(state.resource_name, key) {
                                let sanitized = prepare_stream_resource(
                                    r,
                                    state.resource_name,
                                    state.allow_sms_secrets,
                                );
                                let val = if let Some(ref f) = state.fields {
                                    crate::http_cache::project_resource_fields(&sanitized, f)
                                } else {
                                    serde_json::to_value(&sanitized)
                                        .unwrap_or(serde_json::Value::Null)
                                };
                                out.push(val);
                            }
                        }
                        out
                    }
                };
                if !items.is_empty() || !state.source.is_empty() {
                    let count = items.len();
                    let has_more = !state.source.is_empty();
                    let offset = state.starting_offset + batch_idx * state.batch_size;
                    let payload = json!({
                        "resourceName": state.resource_label,
                        "batchIndex": batch_idx,
                        "totalBatches": state.total_batches,
                        "batchSize": state.batch_size,
                        "offset": offset,
                        "count": count,
                        "hasMore": has_more,
                        "items": items,
                    });
                    let event_id = (batch_idx as u64) + 2;
                    let frame = sse_frame("data", event_id, &payload);
                    state.phase = if has_more {
                        ReadAllSsePhase::Batch(batch_idx + 1)
                    } else {
                        ReadAllSsePhase::Done
                    };
                    Some((frame, state))
                } else {
                    None
                }
            }
            ReadAllSsePhase::Done => {
                let payload = json!({
                    "resourceName": state.resource_label,
                    "totalItems": state.total_items,
                    "returnedItems": state.returned_items,
                    "totalBatches": state.total_batches,
                    "startingOffset": state.starting_offset,
                });
                let event_id = (state.total_batches as u64) + 2;
                let frame = sse_frame("done", event_id, &payload);
                state.phase = ReadAllSsePhase::Finished;
                Some((frame, state))
            }
            ReadAllSsePhase::Finished => None,
        }
    });

    let response = HttpResponse::Ok()
        .insert_header((header::CONTENT_TYPE, "text/event-stream; charset=utf-8"))
        .insert_header((header::CACHE_CONTROL, "no-cache, no-store, no-transform"))
        .insert_header((header::CONTENT_ENCODING, "identity"))
        .insert_header(("X-Accel-Buffering", "no"))
        .insert_header(("X-Stream-Format", "sse"))
        .insert_header(("X-Batch-Size", batch_size.to_string()))
        .insert_header(("X-Starting-Offset", starting_offset.to_string()))
        .insert_header(("X-Total-Items", total_items.to_string()))
        .insert_header(("X-Returned-Items", returned_items.to_string()))
        .insert_header(("X-Total-Batches", total_batches.to_string()))
        .insert_header(("X-Batch-Count", batch_count_header))
        .streaming::<_, Error>(response_stream);

    (
        response,
        resource_label,
        resource_id_log,
        Some(summary_detail),
        false,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{body::to_bytes, dev::Service, http::StatusCode, test, App, HttpMessage};
    use serde_json::Value;

    #[derive(Debug)]
    struct SseEvent {
        id: Option<String>,
        event: String,
        data: Value,
    }

    fn parse_sse_events(raw: &str) -> Vec<SseEvent> {
        raw.split("\n\n")
            .filter(|block| !block.trim().is_empty())
            .map(|block| {
                let mut id = None;
                let mut event = String::new();
                let mut data_lines = Vec::new();
                for line in block.lines() {
                    if let Some(v) = line.strip_prefix("id: ") {
                        id = Some(v.to_string());
                    } else if let Some(v) = line.strip_prefix("event: ") {
                        event = v.to_string();
                    } else if let Some(v) = line.strip_prefix("data: ") {
                        data_lines.push(v);
                    }
                }
                let data_str = data_lines.join("\n");
                let data: Value = serde_json::from_str(&data_str)
                    .unwrap_or_else(|e| panic!("Invalid SSE JSON payload `{data_str}`: {e}"));
                SseEvent { id, event, data }
            })
            .collect()
    }

    fn mk_claims(
        email: &str,
        role: crate::roles::Roles,
        role_name: &str,
        sangh_branch: Option<&str>,
    ) -> crate::auth::Claims {
        crate::auth::Claims {
            sub: email.to_string(),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role,
            user_id: Some(42),
            jti: None,
            role_name: Some(role_name.to_string()),
            tenant_id: sangh_branch.map(|b| b.to_ascii_lowercase().replace(' ', "-")),
            sangh_branch: sangh_branch.map(str::to_string),
            allowed_routes: None,
            branch_id: None,
        }
    }

    fn req_with_claims(
        claims: crate::auth::Claims,
        headers: &[(&str, &str)],
    ) -> HttpRequest {
        let mut builder = test::TestRequest::default();
        for (k, v) in headers {
            builder = builder.insert_header((*k, *v));
        }
        let req = builder.to_http_request();
        req.extensions_mut().insert(claims);
        req
    }

    fn seed_vehicles(state: &mut crate::access::test_helpers::MockDbState, count: i32, branch: &str) {
        for i in 1..=count {
            state.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(i),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleNumber": format!("NA-01-KHA-{:04}", i),
                        "SanghBranch": branch,
                    })),
                    external_content: None,
                    sangh_branch: Some(branch.to_string()),
                },
            );
        }
    }

    #[::core::prelude::v1::test]
    fn param_parsers_cover_none_all_numbers_and_errors() {
        assert_eq!(parse_batch_size(None), Ok(25));
        assert_eq!(parse_batch_size(Some("none")), Ok(25));
        assert_eq!(parse_batch_size(Some("None")), Ok(25));
        assert_eq!(parse_batch_size(Some("null")), Ok(25));
        assert_eq!(parse_batch_size(Some("10")), Ok(10));
        assert!(parse_batch_size(Some("0")).is_err());
        assert!(parse_batch_size(Some("-5")).is_err());
        assert!(parse_batch_size(Some("abc")).is_err());

        assert_eq!(parse_offset(None), Ok(StreamOffset::Index(0)));
        assert_eq!(parse_offset(Some("none")), Ok(StreamOffset::Index(0)));
        assert_eq!(parse_offset(Some("NULL")), Ok(StreamOffset::Index(0)));
        assert_eq!(parse_offset(Some("all")), Ok(StreamOffset::Tail));
        assert_eq!(parse_offset(Some("ALL")), Ok(StreamOffset::Tail));
        assert_eq!(parse_offset(Some("0")), Ok(StreamOffset::Index(0)));
        assert_eq!(parse_offset(Some("15")), Ok(StreamOffset::Index(15)));
        assert!(parse_offset(Some("abc")).is_err());

        assert_eq!(parse_batch_count(None), Ok(None));
        assert_eq!(parse_batch_count(Some("none")), Ok(None));
        assert_eq!(parse_batch_count(Some("all")), Ok(None));
        assert_eq!(parse_batch_count(Some("ALL")), Ok(None));
        assert_eq!(parse_batch_count(Some("3")), Ok(Some(3)));
        assert!(parse_batch_count(Some("0")).is_err());
        assert!(parse_batch_count(Some("xyz")).is_err());
    }

    #[actix_web::test]
    async fn read_all_sse_defaults_and_headers() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        seed_vehicles(&mut state, 60, "Branch Alpha");
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let req = req_with_claims(
            mk_claims("user@alpha.com", crate::roles::Roles::User, "User", Some("Branch Alpha")),
            &[],
        );

        let resp = read_all_sse(
            web::Path::from((
                "vehicleresource".to_string(),
                "none".to_string(),
                "none".to_string(),
                "none".to_string(),
            )),
            req,
            s_data,
        )
        .await;

        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/event-stream; charset=utf-8"
        );
        assert_eq!(
            resp.headers().get(header::CONTENT_ENCODING).unwrap(),
            "identity"
        );
        assert_eq!(resp.headers().get("X-Batch-Size").unwrap(), "25");
        assert_eq!(resp.headers().get("X-Starting-Offset").unwrap(), "0");
        assert_eq!(resp.headers().get("X-Total-Items").unwrap(), "60");
        assert_eq!(resp.headers().get("X-Returned-Items").unwrap(), "60");
        assert_eq!(resp.headers().get("X-Total-Batches").unwrap(), "3");
        assert_eq!(resp.headers().get("X-Batch-Count").unwrap(), "all");

        let body = to_bytes(resp.into_body()).await.unwrap();
        let events = parse_sse_events(std::str::from_utf8(&body).unwrap());
        assert_eq!(events.len(), 5);
        assert_eq!(events[0].event, "metadata");
        assert_eq!(events[0].id.as_deref(), Some("1"));
        assert_eq!(events[0].data["totalItems"], 60);
        assert_eq!(events[0].data["returnedItems"], 60);
        assert_eq!(events[0].data["batchSize"], 25);
        assert_eq!(events[0].data["totalBatches"], 3);

        assert_eq!(events[1].event, "data");
        assert_eq!(events[1].data["batchIndex"], 0);
        assert_eq!(events[1].data["count"], 25);
        assert_eq!(events[1].data["hasMore"], true);

        assert_eq!(events[2].event, "data");
        assert_eq!(events[2].data["batchIndex"], 1);
        assert_eq!(events[2].data["count"], 25);
        assert_eq!(events[2].data["offset"], 25);
        assert_eq!(events[2].data["hasMore"], true);

        assert_eq!(events[3].event, "data");
        assert_eq!(events[3].data["batchIndex"], 2);
        assert_eq!(events[3].data["count"], 10);
        assert_eq!(events[3].data["offset"], 50);
        assert_eq!(events[3].data["hasMore"], false);
        assert_eq!(events[3].data["items"][9]["id"], 60);

        assert_eq!(events[4].event, "done");
        assert_eq!(events[4].data["returnedItems"], 60);
    }

    #[actix_web::test]
    async fn read_all_sse_numeric_window_and_tail_offset() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        seed_vehicles(&mut state, 60, "Branch Alpha");
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let req = req_with_claims(
            mk_claims("op@alpha.com", crate::roles::Roles::Operator, "Operator", Some("Branch Alpha")),
            &[],
        );

        let window_resp = read_all_sse(
            web::Path::from((
                "VehicleResource".to_string(),
                "10".to_string(),
                "15".to_string(),
                "2".to_string(),
            )),
            req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(window_resp.status(), StatusCode::OK);
        assert_eq!(window_resp.headers().get("X-Batch-Count").unwrap(), "2");
        assert_eq!(window_resp.headers().get("X-Returned-Items").unwrap(), "20");
        assert_eq!(window_resp.headers().get("X-Total-Batches").unwrap(), "2");

        let body = to_bytes(window_resp.into_body()).await.unwrap();
        let events = parse_sse_events(std::str::from_utf8(&body).unwrap());
        assert_eq!(events.len(), 4);
        assert_eq!(events[1].data["offset"], 15);
        assert_eq!(events[1].data["items"][0]["id"], 16);
        assert_eq!(events[1].data["items"][9]["id"], 25);
        assert_eq!(events[1].data["hasMore"], true);
        assert_eq!(events[2].data["offset"], 25);
        assert_eq!(events[2].data["items"][0]["id"], 26);
        assert_eq!(events[2].data["items"][9]["id"], 35);
        assert_eq!(events[2].data["hasMore"], false);

        // offset=all -> last - batch_size item to last item (60 - 25 = 35..60 -> ids 36..=60)
        let tail_resp = read_all_sse(
            web::Path::from((
                "VehicleResource".to_string(),
                "none".to_string(),
                "all".to_string(),
                "all".to_string(),
            )),
            req.clone(),
            s_data,
        )
        .await;
        assert_eq!(tail_resp.status(), StatusCode::OK);
        assert_eq!(tail_resp.headers().get("X-Starting-Offset").unwrap(), "35");
        assert_eq!(tail_resp.headers().get("X-Returned-Items").unwrap(), "25");
        let tail_body = to_bytes(tail_resp.into_body()).await.unwrap();
        let tail_events = parse_sse_events(std::str::from_utf8(&tail_body).unwrap());
        assert_eq!(tail_events[1].data["items"].as_array().unwrap().len(), 25);
        assert_eq!(tail_events[1].data["items"][0]["id"], 36);
        assert_eq!(tail_events[1].data["items"][24]["id"], 60);

        // Smaller dataset than batch_size with offset=all -> starts at 0 and returns all 10
        let mut small_state = crate::access::test_helpers::MockDbState::default();
        seed_vehicles(&mut small_state, 10, "Branch Alpha");
        let (small_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(small_state).await;
        let small_tail = read_all_sse(
            web::Path::from((
                "VehicleResource".to_string(),
                "none".to_string(),
                "all".to_string(),
                "none".to_string(),
            )),
            req,
            small_data,
        )
        .await;
        assert_eq!(small_tail.status(), StatusCode::OK);
        assert_eq!(small_tail.headers().get("X-Starting-Offset").unwrap(), "0");
        assert_eq!(small_tail.headers().get("X-Returned-Items").unwrap(), "10");
    }

    #[actix_web::test]
    async fn read_all_sse_route_variants_work_with_compress_middleware() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        seed_vehicles(&mut state, 30, "Branch Alpha");
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let claims = mk_claims(
            "user@alpha.com",
            crate::roles::Roles::User,
            "User",
            Some("Branch Alpha"),
        );

        let app = test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/streams")
                        .route(
                            "/read/{resource_name}/{batch_size}/{offset}/{batch_count}",
                            web::get().to(read_all_sse),
                        )
                        .route(
                            "/read/{resource_name}/{batch_size}/{offset}",
                            web::get().to(read_all_sse_without_batch_count),
                        )
                        .route(
                            "/read/{resource_name}/{batch_size}",
                            web::get().to(read_all_sse_without_offset),
                        )
                        .route(
                            "/read/{resource_name}",
                            web::get().to(read_all_sse_default),
                        )
                        .wrap(actix_web::middleware::Compress::default())
                        .wrap_fn(move |req, srv| {
                            req.extensions_mut().insert(claims.clone());
                            srv.call(req)
                        }),
                ),
        )
        .await;

        let req_omit_batch_count = test::TestRequest::get()
            .uri("/api/v1/streams/read/VehicleResource/10/5")
            .insert_header(("Accept-Encoding", "gzip"))
            .to_request();
        let resp3 = test::call_service(&app, req_omit_batch_count).await;
        assert_eq!(resp3.status(), StatusCode::OK);
        assert_eq!(resp3.headers().get("X-Starting-Offset").unwrap(), "5");
        assert_eq!(resp3.headers().get("X-Returned-Items").unwrap(), "25");
        let body3 = to_bytes(resp3.into_body()).await.unwrap();
        let events3 = parse_sse_events(std::str::from_utf8(&body3).unwrap());
        assert_eq!(events3[1].data["items"][0]["id"], 6);

        let req_omit_offset = test::TestRequest::get()
            .uri("/api/v1/streams/read/VehicleResource/10")
            .to_request();
        let resp2 = test::call_service(&app, req_omit_offset).await;
        assert_eq!(resp2.status(), StatusCode::OK);
        assert_eq!(resp2.headers().get("X-Total-Batches").unwrap(), "3");

        let req_default = test::TestRequest::get()
            .uri("/api/v1/streams/read/VehicleResource")
            .to_request();
        let resp1 = test::call_service(&app, req_default).await;
        assert_eq!(resp1.status(), StatusCode::OK);
        assert_eq!(resp1.headers().get("X-Batch-Size").unwrap(), "25");
        assert_eq!(resp1.headers().get("X-Total-Batches").unwrap(), "2");
    }

    #[actix_web::test]
    async fn read_all_sse_validation_errors_and_out_of_range() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        seed_vehicles(&mut state, 5, "Branch Alpha");
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        let req = req_with_claims(
            mk_claims("user@alpha.com", crate::roles::Roles::User, "User", Some("Branch Alpha")),
            &[],
        );

        let bad_resource = read_all_sse(
            web::Path::from(("NoSuchResource".into(), "none".into(), "none".into(), "none".into())),
            req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(bad_resource.status(), StatusCode::BAD_REQUEST);

        let zero_batch_size = read_all_sse(
            web::Path::from(("VehicleResource".into(), "0".into(), "none".into(), "none".into())),
            req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(zero_batch_size.status(), StatusCode::BAD_REQUEST);

        let zero_batch_count = read_all_sse(
            web::Path::from(("VehicleResource".into(), "5".into(), "0".into(), "0".into())),
            req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(zero_batch_count.status(), StatusCode::BAD_REQUEST);

        let bad_offset = read_all_sse(
            web::Path::from(("VehicleResource".into(), "5".into(), "abc".into(), "none".into())),
            req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(bad_offset.status(), StatusCode::BAD_REQUEST);

        let oob_offset = read_all_sse(
            web::Path::from(("VehicleResource".into(), "5".into(), "5".into(), "none".into())),
            req,
            s_data,
        )
        .await;
        assert_eq!(oob_offset.status(), StatusCode::NOT_FOUND);
    }

    #[actix_web::test]
    async fn read_all_sse_enforces_sangh_isolation_and_read_permissions() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({ "VehicleNumber": "ALPHA-1", "SanghBranch": "Branch Alpha" })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(202),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({ "VehicleNumber": "BETA-1", "SanghBranch": "Branch Beta" })),
                external_content: None,
                sangh_branch: Some("Branch Beta".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(301),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({ "email": "staff@alpha.com", "role": "User", "sanghBranch": "Branch Alpha" })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(302),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({ "email": "root@alpha.com", "role": "SuperAdmin", "sanghBranch": "Branch Alpha" })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(303),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({ "email": "staff@beta.com", "role": "User", "sanghBranch": "Branch Beta" })),
                external_content: None,
                sangh_branch: Some("Branch Beta".to_string()),
            },
        );
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(401),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghBranch": "Branch Alpha",
                    "smsApiKey": "super-secret-key",
                    "smsApiSecret": "super-secret-value"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::ActionLogsResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::ActionLogsResource),
                inner_content: Some(json!({ "action": "Read", "sanghBranch": "Branch Alpha" })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );

        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        // Regular User can read VehicleResource, strictly isolated to Branch Alpha despite spoof header
        let user_spoof_req = req_with_claims(
            mk_claims("user@alpha.com", crate::roles::Roles::User, "User", Some("Branch Alpha")),
            &[("X-Sangh-Branch", "Branch Beta")],
        );
        let user_vehicles = read_all_sse(
            web::Path::from(("VehicleResource".into(), "none".into(), "none".into(), "none".into())),
            user_spoof_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(user_vehicles.status(), StatusCode::OK);
        let uv_body = to_bytes(user_vehicles.into_body()).await.unwrap();
        let uv_events = parse_sse_events(std::str::from_utf8(&uv_body).unwrap());
        let uv_items = uv_events[1].data["items"].as_array().unwrap();
        assert_eq!(uv_items.len(), 1);
        assert_eq!(uv_items[0]["id"], 101);

        // Regular User is forbidden from UserResource, PermissionResource, ActionLogsResource, AuditTrailResource
        for sensitive in ["UserResource", "PermissionResource", "ActionLogsResource", "AuditTrailResource"] {
            let denied = read_all_sse(
                web::Path::from((sensitive.into(), "none".into(), "none".into(), "none".into())),
                user_spoof_req.clone(),
                s_data.clone(),
            )
            .await;
            assert_eq!(denied.status(), StatusCode::FORBIDDEN, "expected 403 for {sensitive}");
        }

        // Admin sees Branch Alpha non-SuperAdmin users only and gets 403 on ActionLogsResource
        let admin_req = req_with_claims(
            mk_claims("admin@alpha.com", crate::roles::Roles::Admin, "Admin", Some("Branch Alpha")),
            &[],
        );
        let admin_users = read_all_sse(
            web::Path::from(("UserResource".into(), "none".into(), "none".into(), "none".into())),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_users.status(), StatusCode::OK);
        let au_body = to_bytes(admin_users.into_body()).await.unwrap();
        let au_events = parse_sse_events(std::str::from_utf8(&au_body).unwrap());
        let au_items = au_events[1].data["items"].as_array().unwrap();
        assert_eq!(au_items.len(), 1);
        assert_eq!(au_items[0]["id"], 301);

        let admin_logs = read_all_sse(
            web::Path::from(("ActionLogsResource".into(), "none".into(), "none".into(), "none".into())),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_logs.status(), StatusCode::FORBIDDEN);

        // Non-SuperAdmin sees redacted SMS secrets on SettingResource
        let admin_settings = read_all_sse(
            web::Path::from(("SettingResource".into(), "none".into(), "none".into(), "none".into())),
            admin_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_settings.status(), StatusCode::OK);
        let as_body = to_bytes(admin_settings.into_body()).await.unwrap();
        let as_events = parse_sse_events(std::str::from_utf8(&as_body).unwrap());
        let setting_inner = &as_events[1].data["items"][0]["inner_content"];
        assert_eq!(setting_inner["smsApiKey"], "[REDACTED]");
        assert_eq!(setting_inner["smsApiSecret"], "[REDACTED]");

        // SuperAdmin sees all branches by default, filters with X-Sangh-Branch, and sees unredacted secrets
        let super_all_req = req_with_claims(
            mk_claims("root@system.com", crate::roles::Roles::SuperAdmin, "SuperAdmin", None),
            &[],
        );
        let super_vehicles = read_all_sse(
            web::Path::from(("VehicleResource".into(), "none".into(), "none".into(), "none".into())),
            super_all_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(super_vehicles.status(), StatusCode::OK);
        assert_eq!(super_vehicles.headers().get("X-Total-Items").unwrap(), "2");

        let super_beta_req = req_with_claims(
            mk_claims("root@system.com", crate::roles::Roles::SuperAdmin, "SuperAdmin", None),
            &[("X-Sangh-Branch", "Branch Beta")],
        );
        let super_beta_vehicles = read_all_sse(
            web::Path::from(("VehicleResource".into(), "none".into(), "none".into(), "none".into())),
            super_beta_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(super_beta_vehicles.status(), StatusCode::OK);
        assert_eq!(super_beta_vehicles.headers().get("X-Total-Items").unwrap(), "1");
        let sb_body = to_bytes(super_beta_vehicles.into_body()).await.unwrap();
        let sb_events = parse_sse_events(std::str::from_utf8(&sb_body).unwrap());
        assert_eq!(sb_events[1].data["items"][0]["id"], 202);

        let super_settings = read_all_sse(
            web::Path::from(("SettingResource".into(), "none".into(), "none".into(), "none".into())),
            super_all_req,
            s_data,
        )
        .await;
        assert_eq!(super_settings.status(), StatusCode::OK);
        let ss_body = to_bytes(super_settings.into_body()).await.unwrap();
        let ss_events = parse_sse_events(std::str::from_utf8(&ss_body).unwrap());
        assert_eq!(
            ss_events[1].data["items"][0]["inner_content"]["smsApiKey"],
            "super-secret-key"
        );
    }
}