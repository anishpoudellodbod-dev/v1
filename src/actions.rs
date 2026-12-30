use crate::access::PermissionErrorHttpExt;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::ServerData;
use actix_web::{web, HttpMessage, HttpResponse};
use narayani_core::{
    extract_user_sthaniya_branches, is_all_branches_token, sangh_branch_list_matches,
    TenantContext,
};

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
        || is_all_branches_token(t)
    {
        None
    } else {
        Some(t.to_string())
    }
}

fn resolve_tenant_context_for_non_super_user(
    assigned_branch: &str,
    all_branches: bool,
    requested_filter: Option<&str>,
) -> TenantContext {
    if all_branches || is_all_branches_token(assigned_branch) {
        return TenantContext::all_branches(requested_filter);
    }
    if let Some(req_b) = requested_filter {
        if sangh_branch_list_matches(assigned_branch, req_b) {
            return TenantContext::tenant(req_b);
        }
    }
    TenantContext::tenant(assigned_branch)
}

fn find_user_branch_state_in_cache(
    claims: &crate::auth::Claims,
    cache: &crate::cache::Cache,
) -> (Option<String>, bool) {
    let dir_match = cache
        .derived()
        .user_directory
        .find_user(claims.user_id, &claims.sub)
        .map(|arc| (**arc).clone());
    let matched_ref: Option<DatabaseResource> = dir_match.or_else(|| {
        let users = cache.read_all(ResourceName::UserResource).ok()?;
        users
            .into_iter()
            .find(|u| {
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
            })
            .cloned()
    });
    let Some(ref matched) = matched_ref else {
        return (None, false);
    };
    let (branches, is_all) = extract_user_sthaniya_branches(matched);
    let joined = (!branches.is_empty()).then(|| branches.join(", "));
    (joined, is_all)
}

fn requested_branch_filter(req: &actix_web::HttpRequest, query_branch: Option<&str>) -> Option<String> {
    let sangh_hdr = req
        .headers()
        .get("X-Sangh-Branch")
        .and_then(|v| std::str::from_utf8(v.as_bytes().trim_ascii()).ok());
    let tenant_hdr = req
        .headers()
        .get("X-Tenant-Id")
        .and_then(|v| std::str::from_utf8(v.as_bytes().trim_ascii()).ok());
    if let Some(hdr) = narayani_core::resolve_tenant_header_pair(sangh_hdr, tenant_hdr) {
        let trimmed = hdr.trim();
        if !trimmed.is_empty() && !is_all_branches_token(trimmed) {
            return Some(trimmed.to_string());
        }
    }
    query_branch
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_all_branches_token(s))
        .map(String::from)
}

pub fn try_resolve_request_tenant_context_from_cache(
    req: &actix_web::HttpRequest,
    cache: &crate::cache::Cache,
    query_branch: Option<&str>,
) -> Option<TenantContext> {
    let claims_opt = req.extensions().get::<crate::auth::Claims>().cloned();
    let filter = requested_branch_filter(req, query_branch);
    match claims_opt {
        None => Some(match filter {
            Some(hdr) => TenantContext::tenant(hdr),
            None => TenantContext::SuperAdmin,
        }),
        Some(claims) if claims.is_super_admin() => {
            Some(TenantContext::super_admin(filter.as_deref()))
        }
        Some(claims) => {
            if claims.has_all_branches() {
                return Some(TenantContext::all_branches(filter.as_deref()));
            }
            if let Some(sb) = claims.effective_sangh_branch() {
                return Some(resolve_tenant_context_for_non_super_user(
                    sb,
                    false,
                    filter.as_deref(),
                ));
            }
            let (cached_branch, cached_all) = find_user_branch_state_in_cache(&claims, cache);
            if cached_all {
                return Some(TenantContext::all_branches(filter.as_deref()));
            }
            if let Some(b) = cached_branch {
                return Some(resolve_tenant_context_for_non_super_user(
                    &b,
                    false,
                    filter.as_deref(),
                ));
            }
            None
        }
    }
}

pub fn resolve_request_tenant_context_from_cache(
    req: &actix_web::HttpRequest,
    cache: &crate::cache::Cache,
    query_branch: Option<&str>,
) -> TenantContext {
    let claims_opt = req.extensions().get::<crate::auth::Claims>().cloned();
    let filter = requested_branch_filter(req, query_branch);
    match claims_opt {
        None => match filter {
            Some(hdr) => TenantContext::tenant(hdr),
            None => TenantContext::SuperAdmin,
        },
        Some(claims) if claims.is_super_admin() => TenantContext::super_admin(filter.as_deref()),
        Some(claims) => {
            if claims.has_all_branches() {
                return TenantContext::all_branches(filter.as_deref());
            }
            if let Some(sb) = claims.effective_sangh_branch() {
                return resolve_tenant_context_for_non_super_user(sb, false, filter.as_deref());
            }
            let (cached_branch, cached_all) = find_user_branch_state_in_cache(&claims, cache);
            if cached_all {
                return TenantContext::all_branches(filter.as_deref());
            }
            let branch = cached_branch
                .or_else(|| non_default_tenant_claim(&claims))
                .unwrap_or_default();
            resolve_tenant_context_for_non_super_user(&branch, false, filter.as_deref())
        }
    }
}

pub async fn resolve_request_tenant_context(
    req: &actix_web::HttpRequest,
    s_data: &ServerData,
) -> TenantContext {
    let claims_opt = req.extensions().get::<crate::auth::Claims>().cloned();
    let filter = requested_branch_filter(req, None);
    match claims_opt {
        None => match filter {
            Some(hdr) => TenantContext::tenant(hdr),
            None => TenantContext::SuperAdmin,
        },
        Some(claims) if claims.is_super_admin() => TenantContext::super_admin(filter.as_deref()),
        Some(claims) => {
            if claims.has_all_branches() {
                return TenantContext::all_branches(filter.as_deref());
            }
            if let Some(sb) = claims.effective_sangh_branch() {
                return resolve_tenant_context_for_non_super_user(sb, false, filter.as_deref());
            }
            {
                let cache = s_data.cache.read().await;
                let (cached_branch, cached_all) = find_user_branch_state_in_cache(&claims, &cache);
                if cached_all {
                    return TenantContext::all_branches(filter.as_deref());
                }
                if let Some(b) = cached_branch {
                    return resolve_tenant_context_for_non_super_user(
                        &b,
                        false,
                        filter.as_deref(),
                    );
                }
            }
            if let Some(uid) = claims.user_id {
                if let Ok(u) = s_data.db.read_resource(ResourceName::UserResource, uid).await {
                    let (branches, is_all) = extract_user_sthaniya_branches(&u);
                    if is_all {
                        return TenantContext::all_branches(filter.as_deref());
                    }
                    if !branches.is_empty() {
                        return resolve_tenant_context_for_non_super_user(
                            &branches.join(", "),
                            false,
                            filter.as_deref(),
                        );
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
                    let (branches, is_all) = extract_user_sthaniya_branches(matched);
                    if is_all {
                        return TenantContext::all_branches(filter.as_deref());
                    }
                    if !branches.is_empty() {
                        return resolve_tenant_context_for_non_super_user(
                            &branches.join(", "),
                            false,
                            filter.as_deref(),
                        );
                    }
                }
            }
            let fallback = non_default_tenant_claim(&claims).unwrap_or_default();
            resolve_tenant_context_for_non_super_user(&fallback, false, filter.as_deref())
        }
    }
}

pub(crate) fn redact_sms_secrets_on_resource(res: &mut DatabaseResource, allow_secrets: bool) {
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

/// Preserves existing unredacted SMS `apiKey`/`apiSecret` fields whenever an incoming
/// `SettingResource` update echoes back literal `"[REDACTED]"`.
pub(crate) fn preserve_redacted_sms_secrets(
    incoming: &mut serde_json::Value,
    existing: &serde_json::Value,
) {
    fn walk(inc: &mut serde_json::Value, ext: &serde_json::Value) {
        let (Some(inc_map), Some(ext_map)) = (inc.as_object_mut(), ext.as_object()) else {
            return;
        };
        for (k, v) in inc_map.iter_mut() {
            let kl = k.to_ascii_lowercase();
            let is_secret_key = matches!(
                kl.as_str(),
                "apikey" | "api_key" | "smsapikey" | "apisecret" | "api_secret" | "smsapisecret"
            );
            if is_secret_key {
                let is_redacted_placeholder = v
                    .as_str()
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("[REDACTED]"));
                if is_redacted_placeholder {
                    if let Some(orig) = ext_map.get(k).or_else(|| {
                        ext_map
                            .iter()
                            .find(|(ek, _)| ek.eq_ignore_ascii_case(k))
                            .map(|(_, ev)| ev)
                    }) {
                        if orig
                            .as_str()
                            .is_some_and(|s| !s.trim().is_empty() && !s.trim().eq_ignore_ascii_case("[REDACTED]"))
                        {
                            *v = orig.clone();
                        }
                    }
                }
            } else if v.is_object() {
                if let Some(ext_child) = ext_map.get(k).or_else(|| {
                    ext_map
                        .iter()
                        .find(|(ek, _)| ek.eq_ignore_ascii_case(k))
                        .map(|(_, ev)| ev)
                }) {
                    walk(v, ext_child);
                }
            }
        }
    }
    walk(incoming, existing);
}

pub(crate) fn sanitize_user_search_results(res: &mut DatabaseResource) {
    if let Some(serde_json::Value::Object(ref mut map)) = res.inner_content {
        map.remove("password");
        map.remove("passwordHash");
        map.remove("password_hash");
    }
}

pub(crate) fn user_payload_targets_super_admin(inner: &serde_json::Value) -> bool {
    inner
        .get("role")
        .or_else(|| inner.get("userRole"))
        .or_else(|| inner.get("user_role"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .is_some_and(crate::permissions::is_super_admin_role)
}

fn read_all_cache_control(resource_name: ResourceName) -> &'static str {
    match resource_name {
        ResourceName::SettingResource
        | ResourceName::BranchResource
        | ResourceName::BillingEntityResource
        | ResourceName::UserResource
        | ResourceName::VehicleCategoryResource
        | ResourceName::BillingRuleResource => "private, max-age=60, must-revalidate",
        _ => "private, no-cache",
    }
}

const READ_ALL_CACHE_MAX_ENTRIES: usize = 256;
const READ_ALL_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;
const SEARCH_CACHE_MAX_ENTRIES: usize = 512;
const SEARCH_CACHE_MAX_BYTES: usize = 128 * 1024 * 1024;

type ReadAllCacheKey = (u64, ResourceName, u64, u64);
type SearchCacheKey = (u64, ResourceName, u64, u64, u64);

static READ_ALL_BYTES_CACHE: std::sync::OnceLock<
    crate::http_cache::ShardedBytesCache<ReadAllCacheKey>,
> = std::sync::OnceLock::new();
static SEARCH_BYTES_CACHE: std::sync::OnceLock<
    crate::http_cache::ShardedBytesCache<SearchCacheKey>,
> = std::sync::OnceLock::new();

#[inline]
fn read_all_bytes_cache() -> &'static crate::http_cache::ShardedBytesCache<ReadAllCacheKey> {
    READ_ALL_BYTES_CACHE.get_or_init(|| {
        crate::http_cache::ShardedBytesCache::new(
            READ_ALL_CACHE_MAX_ENTRIES,
            READ_ALL_CACHE_MAX_BYTES,
        )
    })
}

#[inline]
fn search_bytes_cache() -> &'static crate::http_cache::ShardedBytesCache<SearchCacheKey> {
    SEARCH_BYTES_CACHE.get_or_init(|| {
        crate::http_cache::ShardedBytesCache::new(
            SEARCH_CACHE_MAX_ENTRIES,
            SEARCH_CACHE_MAX_BYTES,
        )
    })
}

#[inline]
pub fn http_json_limit_bytes() -> usize {
    std::env::var("HTTP_JSON_LIMIT_BYTES")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n >= 1024)
        .unwrap_or(4 * 1024 * 1024)
}

#[inline]
fn push_len_prefixed_part(buf: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
    buf.push(tag);
    buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(bytes);
}

#[inline]
fn push_tenant_ctx_canonical(buf: &mut Vec<u8>, tenant_ctx: &TenantContext) {
    match tenant_ctx {
        TenantContext::SuperAdmin => push_len_prefixed_part(buf, 0, b""),
        TenantContext::SuperAdminScoped(s) => push_len_prefixed_part(buf, 1, s.as_bytes()),
        TenantContext::AllBranches => push_len_prefixed_part(buf, 2, b""),
        TenantContext::AllBranchesScoped(s) => push_len_prefixed_part(buf, 3, s.as_bytes()),
        TenantContext::Tenant(s) => push_len_prefixed_part(buf, 4, s.as_bytes()),
    }
}

fn build_verified_cache_key(
    kind: u8,
    resource_label: &str,
    tenant_ctx: &TenantContext,
    bool_flag: bool,
    extra_parts: &[&[u8]],
) -> (u64, actix_web::web::Bytes) {
    crate::http_cache::with_scratch_buf(|buf| {
        use std::hash::Hasher;
        push_len_prefixed_part(buf, kind, resource_label.as_bytes());
        push_tenant_ctx_canonical(buf, tenant_ctx);
        buf.push(u8::from(bool_flag));
        for part in extra_parts {
            push_len_prefixed_part(buf, 0xff, part);
        }
        let mut hasher = rustc_hash::FxHasher::default();
        hasher.write(buf);
        (hasher.finish(), actix_web::web::Bytes::copy_from_slice(buf))
    })
}

#[inline]
fn early_auth_shortcircuit_disabled() -> bool {
    std::env::var_os("DISABLE_EARLY_AUTH_SHORTCIRCUIT").is_some_and(|v| v == "1")
}

async fn read_json_payload_presized<T: serde::de::DeserializeOwned>(
    req: &actix_web::HttpRequest,
    mut payload: web::Payload,
    max_bytes: usize,
) -> Result<T, HttpResponse> {
    use futures_util::StreamExt;

    let content_len = req
        .headers()
        .get(actix_web::http::header::CONTENT_LENGTH)
        .and_then(|v| std::str::from_utf8(v.as_bytes().trim_ascii()).ok())
        .and_then(|s| s.parse::<usize>().ok());

    if let Some(cl) = content_len {
        if cl > max_bytes {
            return Err(HttpResponse::PayloadTooLarge().json(serde_json::json!({
                "success": false,
                "error": "PAYLOAD_TOO_LARGE",
                "message": format!("Payload size {cl} bytes exceeds limit of {max_bytes} bytes"),
            })));
        }
    }

    let init_cap = content_len
        .map(|cl| cl.min(max_bytes))
        .unwrap_or(8 * 1024)
        .max(256);
    let mut buf = actix_web::web::BytesMut::with_capacity(init_cap);

    while let Some(chunk_res) = payload.next().await {
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(err) => {
                return Err(HttpResponse::BadRequest().json(serde_json::json!({
                    "success": false,
                    "error": "PAYLOAD_READ_ERROR",
                    "message": format!("Failed to read request payload: {err}"),
                })));
            }
        };
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(HttpResponse::PayloadTooLarge().json(serde_json::json!({
                "success": false,
                "error": "PAYLOAD_TOO_LARGE",
                "message": format!("Payload exceeds limit of {max_bytes} bytes"),
            })));
        }
        buf.extend_from_slice(&chunk);
    }

    serde_json::from_slice::<T>(&buf).map_err(|err| {
        HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "error": "INVALID_JSON",
            "message": format!("Json deserialize error: {err}"),
        }))
    })
}

async fn read_uncached_resource_from_db(
    resource_name: ResourceName,
    id: Option<String>,
    req: &actix_web::HttpRequest,
    s_data: &ServerData,
    tenant_ctx: &TenantContext,
    resource_label: &str,
    resource_id_log: Option<String>,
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

        db_resources.retain(crate::http_cache::is_non_null_tombstone);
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
        let fields = crate::http_cache::parse_fields_param(req);
        let (bytes, etag) = crate::http_cache::with_scratch_buf(|buf| {
            if let Some(ref f) = fields {
                let projected: Vec<serde_json::Value> = db_resources
                    .iter()
                    .map(|r| crate::http_cache::project_resource_fields(r, f))
                    .collect();
                let _ = serde_json::to_writer(&mut *buf, &projected);
            } else {
                let _ = serde_json::to_writer(&mut *buf, &db_resources);
            }
            let tag_hash = crate::http_cache::hash_etag_parts(&[resource_label.as_bytes(), buf]);
            let mut stack = [0u8; 20];
            let etag = crate::http_cache::format_etag_stack(tag_hash, &mut stack).to_owned();
            (actix_web::web::Bytes::copy_from_slice(buf), etag)
        });
        let gz = crate::http_cache::maybe_precompress_gzip(&bytes);
        let resp = crate::http_cache::bytes_response_with_cache_control_req(
            req,
            &etag,
            read_all_cache_control(resource_name),
            bytes,
            gz.as_ref(),
        );
        return (
            resp,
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

    let (policy_outcome, opt_tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let po = crate::permissions::enforce_request_permission_from_cache(
            req,
            &cache,
            crate::permissions::canonical_resource_name(resource_name),
            crate::permissions::action::READ,
            if resource_name == ResourceName::BillResource {
                None
            } else {
                crate::permissions::extract_branch_id_from_req(req)
            },
        );
        let tc = try_resolve_request_tenant_context_from_cache(req, &cache, None);
        (po, tc)
    };

    if let Some(denied_body) = policy_outcome.denied_body() {
        let msg = denied_body.message.clone();
        return (
            crate::permissions::forbidden_response(denied_body),
            resource_name.to_string(),
            Some(msg),
            None,
            true,
        );
    }

    match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
        crate::permissions::PermissionCheckOutcome::Allowed { .. } => {}
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if resource_name == ResourceName::UserResource
                || resource_name == ResourceName::PermissionResource
            {
                let label = resource_name.to_string();
                let reason = format!(
                    "Direct search on {} is restricted when legacy RBAC fallback is active.",
                    label
                );
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(req).as_deref(),
                    &[Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::READ),
                    Some(&reason),
                );
                return (
                    crate::permissions::forbidden_response(body),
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
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(req).as_deref(),
                    &[Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::READ),
                    Some(&format!("Reading/searching {} requires SuperAdmin access.", label)),
                );
                return (
                    crate::permissions::forbidden_response(body),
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

    let tenant_ctx = match opt_tenant_ctx {
        Some(tc) => tc,
        None => resolve_request_tenant_context(req, s_data).await,
    };

    let (need_load_target, need_load_history) = {
        let cache = s_data.cache.read().await;
        (
            !is_uncached_resource(resource_name) && !cache.is_fully_loaded(resource_name),
            resource_name == ResourceName::VehicleResource
                && !cache.is_fully_loaded(ResourceName::VehicleHistoryResource),
        )
    };

    if need_load_target {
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

    if need_load_history {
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
    let bill_branch_filter = if resource_name == ResourceName::BillResource {
        crate::permissions::resolve_effective_bill_read_branch_filter(req, &cache)
    } else {
        None
    };
    let branch_fp = bill_branch_filter
        .as_ref()
        .map(|f| f.cache_fp.as_str())
        .unwrap_or("");
    let res_ver_u64 = cache.resource_version(resource_name);
    let hist_ver_u64 = if resource_name == ResourceName::VehicleResource {
        cache.resource_version(ResourceName::VehicleHistoryResource)
    } else {
        0
    };
    let fields = crate::http_cache::parse_fields_param(req);
    let fields_joined = fields
        .as_ref()
        .map(|f| f.join(","))
        .unwrap_or_default();
    let mut ver_buf = itoa::Buffer::new();
    let res_ver = ver_buf.format(res_ver_u64);
    let mut hist_buf = itoa::Buffer::new();
    let hist_ver = if resource_name == ResourceName::VehicleResource {
        hist_buf.format(hist_ver_u64)
    } else {
        ""
    };
    let mut t_buf = itoa::Buffer::new();
    let t_hash_str = t_buf.format(crate::http_cache::tenant_ctx_hash(&tenant_ctx));
    let sa_flag = if is_super_admin_caller { "1" } else { "0" };
    let etag = crate::http_cache::make_etag(&[
        "search",
        &resource_label,
        res_ver,
        hist_ver,
        t_hash_str,
        sa_flag,
        branch_fp,
        &search_item,
        &search_query,
        &limit,
        &fields_joined,
    ]);

    if crate::http_cache::if_none_match_matches(req, &etag) {
        let metadata = Some(serde_json::json!({
            "searchItem": search_item,
            "searchQuery": search_query,
            "limit": limit,
            "notModified": true,
        }));
        return (
            crate::http_cache::json_response_with_etag(req, &etag, &serde_json::Value::Null),
            resource_label,
            Some("Matched search cache (304 Not Modified)".to_string()),
            metadata,
            false,
        );
    }

    let (search_key_hash, search_canonical_key) = build_verified_cache_key(
        b'S',
        &resource_label,
        &tenant_ctx,
        is_super_admin_caller,
        &[
            branch_fp.as_bytes(),
            search_item.as_bytes(),
            search_query.as_bytes(),
            limit.as_bytes(),
            fields_joined.as_bytes(),
        ],
    );
    let search_cache_key: SearchCacheKey = (
        cache.instance_id(),
        resource_name,
        res_ver_u64,
        hist_ver_u64,
        search_key_hash,
    );
    if let Some((entry, gz)) =
        search_bytes_cache().get_verified(&search_cache_key, &search_canonical_key)
    {
        let metadata = Some(serde_json::json!({
            "searchItem": search_item,
            "searchQuery": search_query,
            "limit": limit,
            "resultCount": entry.count,
        }));
        if let Some(b) = entry.bytes {
            return (
                crate::http_cache::bytes_response_with_cache_control_req(
                    req,
                    &etag,
                    "private, no-cache",
                    b,
                    gz.as_ref(),
                ),
                resource_label,
                Some(format!("Matched {} resource(s)", entry.count)),
                metadata,
                false,
            );
        } else {
            return (
                HttpResponse::NotFound().body(format!(
                    "No resources found for search query: {}",
                    search_query
                )),
                resource_label,
                Some(format!("No results for '{}'", search_query)),
                metadata,
                false,
            );
        }
    }

    let mut db_resources = if let Some(ref bfilter) = bill_branch_filter {
        let mut all = cache.search_innercontent_scoped(
            resource_name,
            &search_item,
            &search_query,
            usize::MAX,
            &tenant_ctx,
        );
        all.0.retain(|r| bfilter.allows_bill_resource(r));
        all.1 = all.0.len();
        if all.0.len() > ulimit {
            all.0.truncate(ulimit);
        }
        all
    } else {
        cache.search_innercontent_scoped(
            resource_name,
            &search_item,
            &search_query,
            ulimit,
            &tenant_ctx,
        )
    };
    if resource_name == ResourceName::SettingResource && !is_super_admin_caller {
        for r in &mut db_resources.0 {
            redact_sms_secrets_on_resource(r, false);
        }
    }
    if resource_name == ResourceName::UserResource {
        if !is_super_admin_caller {
            let before_len = db_resources.0.len();
            db_resources.0.retain(|r| {
                !r.inner_content
                    .as_ref()
                    .is_some_and(user_payload_targets_super_admin)
            });
            let removed = before_len.saturating_sub(db_resources.0.len());
            db_resources.1 = db_resources.1.saturating_sub(removed);
        }
        for r in &mut db_resources.0 {
            sanitize_user_search_results(r);
        }
    }
    drop(cache);

    let result_count = db_resources.1;
    let metadata = Some(serde_json::json!({
        "searchItem": search_item,
        "searchQuery": search_query,
        "limit": limit,
        "resultCount": result_count,
    }));

    if result_count == 0 {
        search_bytes_cache().insert_verified(
            search_cache_key,
            search_canonical_key,
            crate::http_cache::CachedHttpBytes {
                etag: etag.clone(),
                bytes: None,
                count: 0,
            },
        );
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
        let bytes = crate::http_cache::with_scratch_buf(|buf| {
            if let Some(ref f) = fields {
                let projected: Vec<serde_json::Value> = db_resources
                    .0
                    .iter()
                    .map(|r| crate::http_cache::project_resource_fields(r, f))
                    .collect();
                let _ = serde_json::to_writer(&mut *buf, &(&projected, result_count));
            } else {
                let _ = serde_json::to_writer(&mut *buf, &db_resources);
            }
            if buf.is_empty() {
                actix_web::web::Bytes::from_static(b"[[],0]")
            } else {
                actix_web::web::Bytes::copy_from_slice(buf)
            }
        });
        let (_entry, gz) = search_bytes_cache().insert_bytes_verified(
            search_cache_key,
            search_canonical_key,
            etag.clone(),
            bytes.clone(),
            result_count,
        );
        (
            crate::http_cache::bytes_response_with_cache_control_req(
                req,
                &etag,
                "private, no-cache",
                bytes,
                gz.as_ref(),
            ),
            resource_label,
            Some(format!("Matched {} resource(s)", result_count)),
            metadata,
            false,
        )
    }
}

#[allow(dead_code)]
pub async fn update(
    path: web::Path<(ResourceName, i32)>,
    db_resource: web::Json<DatabaseResource>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    update_with_resource(path, db_resource.into_inner(), req, s_data).await
}

#[allow(dead_code)]
pub async fn update_http(
    path: web::Path<(ResourceName, i32)>,
    payload: web::Json<serde_json::Value>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (_, id) = path.as_ref();
    let raw = payload.into_inner();
    let db_resource = parse_update_payload_value(raw, *id);
    update_with_resource(path, db_resource, req, s_data).await
}

pub async fn update_http_payload(
    path: web::Path<(ResourceName, i32)>,
    payload: web::Payload,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let (resource_name, id) = *path.as_ref();
    if !early_auth_shortcircuit_disabled() {
        if resource_name == ResourceName::AuditTrailResource {
            let msg = if is_super_admin(&req) {
                "AuditTrailResource is immutable and cannot be modified."
            } else {
                "Access to modify AuditTrailResource is forbidden (requires SuperAdmin read-only log access; audit trails cannot be edited)."
            };
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("AuditTrailResource"),
                Some(crate::permissions::action::UPDATE),
                Some(msg),
            );
            return crate::permissions::forbidden_response(body);
        }
        let req_branch = crate::permissions::extract_branch_id_from_req(&req);
        let outcome = if resource_name == ResourceName::BillResource {
            crate::permissions::enforce_any_request_permission(
                &req,
                &s_data,
                crate::permissions::canonical_resource_name(resource_name),
                &[
                    crate::permissions::action::UPDATE,
                    crate::permissions::action::VOID,
                    crate::permissions::action::CANCEL,
                ],
                req_branch,
            )
            .await
        } else {
            crate::permissions::enforce_request_permission(
                &req,
                &s_data,
                crate::permissions::canonical_resource_name(resource_name),
                crate::permissions::action::UPDATE,
                req_branch,
            )
            .await
        };
        if let Some(denied_body) = outcome.denied_body() {
            if denied_body.code != "BRANCH_NOT_ALLOWED" {
                return crate::permissions::forbidden_response(denied_body);
            }
        }
    }
    let max_bytes = http_json_limit_bytes();
    let raw: serde_json::Value = match read_json_payload_presized(&req, payload, max_bytes).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let db_resource = parse_update_payload_value(raw, id);
    update_with_resource(path, db_resource, req, s_data).await
}

fn parse_update_payload_value(raw: serde_json::Value, id: i32) -> DatabaseResource {
    if let serde_json::Value::Object(mut obj) = raw {
        let is_wrapped = obj.contains_key("inner_content")
            || obj.contains_key("innerContent")
            || obj.contains_key("external_content")
            || obj.contains_key("externalContent");
        if is_wrapped {
            let mut inner_content = obj
                .remove("inner_content")
                .or_else(|| obj.remove("innerContent"));
            if let (Some(expected_ver), Some(serde_json::Value::Object(ref mut inner_map))) =
                (obj.remove("expectedVersion"), inner_content.as_mut())
            {
                inner_map
                    .entry("expectedVersion".to_string())
                    .or_insert(expected_ver);
            }
            let external_content = obj
                .remove("external_content")
                .or_else(|| obj.remove("externalContent"));
            let sangh_branch = obj
                .remove("sangh_branch")
                .or_else(|| obj.remove("sanghBranch"))
                .and_then(|v| v.as_str().map(str::to_string));
            return DatabaseResource {
                id: Some(id),
                resource_name: None,
                inner_content,
                external_content,
                sangh_branch,
            };
        }
        let sangh_branch = obj
            .get("sanghBranch")
            .or_else(|| obj.get("sangh_branch"))
            .or_else(|| obj.get("SanghBranch"))
            .and_then(|v| v.as_str().map(str::to_string));
        return DatabaseResource {
            id: Some(id),
            resource_name: None,
            inner_content: Some(serde_json::Value::Object(obj)),
            external_content: None,
            sangh_branch,
        };
    }

    DatabaseResource {
        id: Some(id),
        resource_name: None,
        inner_content: Some(raw),
        external_content: None,
        sangh_branch: None,
    }
}

async fn update_with_resource(
    path: web::Path<(ResourceName, i32)>,
    db_resource: DatabaseResource,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (resource_name, id) = path.into_inner();
    let resource_label = resource_name.to_string();
    let resource_id = Some(id.to_string());
    let (response, details, before_state, after_state, policy_denied, audit_required) =
        update_inner(resource_name, id, db_resource, &req, s_data).await;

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
            "AuditTrailResource is immutable and cannot be modified."
        } else {
            "Access to modify AuditTrailResource is forbidden (requires SuperAdmin read-only log access; audit trails cannot be edited)."
        };
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("AuditTrailResource"),
            Some(crate::permissions::action::UPDATE),
            Some(msg),
        );
        return (
            crate::permissions::forbidden_response(body),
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

    let mut branch_id = db_resource
        .inner_content
        .as_ref()
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| crate::permissions::extract_branch_id_from_req(req));
    if branch_id.is_none() && resource_name == ResourceName::BillResource {
        let cache = s_data.cache.read().await;
        branch_id = cache
            .read_ref(ResourceName::BillResource, id)
            .and_then(|existing| existing.inner_content.as_ref())
            .and_then(crate::permissions::extract_branch_id_from_value);
    }

    let mut is_bill_cancel_transition = false;
    if resource_name == ResourceName::BillResource {
        let incoming_is_cancel = db_resource
            .inner_content
            .as_ref()
            .and_then(|ic| ic.get("status").and_then(serde_json::Value::as_str))
            .is_some_and(|s| {
                matches!(
                    s.trim().to_ascii_uppercase().as_str(),
                    "CANCELLED" | "CANCELED" | "VOID" | "VOIDED" | "ROLLED_BACK" | "DELETED"
                )
            });
        if incoming_is_cancel {
            let existing_is_cancel = {
                let cache = s_data.cache.read().await;
                cache
                    .read_ref(ResourceName::BillResource, id)
                    .and_then(|existing| existing.inner_content.as_ref())
                    .and_then(|ic| ic.get("status").and_then(serde_json::Value::as_str))
                    .is_some_and(|s| {
                        matches!(
                            s.trim().to_ascii_uppercase().as_str(),
                            "CANCELLED" | "CANCELED" | "VOID" | "VOIDED" | "ROLLED_BACK" | "DELETED"
                        )
                    })
            };
            is_bill_cancel_transition = !existing_is_cancel;
        }
    }

    let policy_outcome = if is_bill_cancel_transition {
        crate::permissions::enforce_any_request_permission(
            req,
            &s_data,
            crate::permissions::canonical_resource_name(resource_name),
            &[
                crate::permissions::action::VOID,
                crate::permissions::action::CANCEL,
            ],
            branch_id,
        )
        .await
    } else {
        crate::permissions::enforce_request_permission(
            req,
            &s_data,
            crate::permissions::canonical_resource_name(resource_name),
            crate::permissions::action::UPDATE,
            branch_id,
        )
        .await
    };

    if let Some(denied_body) = policy_outcome.denied_body() {
        let msg = denied_body.message.clone();
        return (
            crate::permissions::forbidden_response(denied_body),
            Some(msg),
            None,
            None,
            true,
            false,
        );
    }

    let audit_required = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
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

    if resource_name == ResourceName::BillingEntityResource
        || resource_name == ResourceName::VehicleCategoryResource
        || resource_name == ResourceName::SettingResource
        || resource_name == ResourceName::BillingRuleResource
    {
        if is_legacy && !is_admin(req) {
            let res_label = format!("{:?}", resource_name);
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::Admin, Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some(&res_label),
                Some(crate::permissions::action::UPDATE),
                Some(&format!(
                    "Updating {} requires Admin or SuperAdmin access.",
                    res_label
                )),
            );
            return (
                crate::permissions::forbidden_response(body),
                Some(format!("Non-Admin update {} rejected", res_label)),
                None,
                None,
                false,
                audit_required,
            );
        }
    }

    if resource_name == ResourceName::PermissionResource {
        if is_legacy && !is_super_admin(req) {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("PermissionResource"),
                Some(crate::permissions::action::UPDATE),
                Some("Updating PermissionResource requires SuperAdmin access."),
            );
            return (
                crate::permissions::forbidden_response(body),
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
            cache.upsert_legacy_permission_for_user(target_user_id, stored_res.clone());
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
        && resource_name == ResourceName::BranchResource
        && !is_super_admin(req)
    {
        let label = resource_name.to_string();
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::UPDATE),
            Some(&format!("Modifying {} requires SuperAdmin access.", label)),
        );
        return (
            crate::permissions::forbidden_response(body),
            Some(format!("Non-SuperAdmin update {} rejected", label)),
            None,
            None,
            false,
            audit_required,
        );
    }

    if is_legacy && resource_name == ResourceName::ActionLogsResource && !is_super_admin(req) {
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("ActionLogsResource"),
            Some(crate::permissions::action::UPDATE),
            Some("Modifying ActionLogsResource requires SuperAdmin access (logs are immutable)."),
        );
        return (
            crate::permissions::forbidden_response(body),
            Some("Non-SuperAdmin update ActionLogsResource rejected".to_string()),
            None,
            None,
            false,
            audit_required,
        );
    }

    if (resource_name == ResourceName::MemberResource
        && db_resource
            .inner_content
            .as_ref()
            .is_some_and(crate::dashboard_statistics::is_member_displaced))
        || (resource_name == ResourceName::VehicleResource
            && db_resource
                .inner_content
                .as_ref()
                .is_some_and(crate::dashboard_statistics::is_vehicle_displaced))
    {
        let displaced_enabled = {
            let cache = s_data.cache.read().await;
            crate::settings::is_displaced_tagging_enabled_for_tenant_in_cache(&cache, &tenant_ctx)
        };
        if !displaced_enabled {
            let res_label = resource_name.to_string();
            let body = crate::permissions::build_feature_denied_body(
                "Displaced tagging is disabled in SettingResource.",
                &res_label,
                "enabling displaced tagging in SettingResource",
            );
            return (
                crate::permissions::forbidden_response(body),
                Some(format!("Displaced {res_label} update rejected")),
                None,
                None,
                false,
                audit_required,
            );
        }
    }

    let mut existing_sangh_branch_opt: Option<String> = None;
    let mut before_state: Option<serde_json::Value> = if !is_uncached_resource(resource_name) {
        let cached_opt = {
            let cache = s_data.cache.read().await;
            cache
                .read_ref(resource_name, id)
                .map(|existing| (tenant_ctx.allows_resource(existing), existing.sangh_branch.clone(), existing.inner_content.clone()))
        };
        if let Some((allowed, existing_branch, existing_inner)) = cached_opt {
            if !allowed {
                let target_b = existing_branch.or_else(|| {
                    existing_inner
                        .as_ref()
                        .and_then(narayani_core::extract_sangh_branch_from_value)
                });
                let body = crate::permissions::build_tenant_denied_body(
                    &format!(
                        "Forbidden: cannot update {} (id {}) because it belongs to another sanghBranch tenant ({}).",
                        crate::permissions::canonical_resource_name(resource_name),
                        id,
                        target_b.as_deref().unwrap_or("unassigned")
                    ),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::UPDATE),
                    target_b,
                    Vec::new(),
                    false,
                );
                return (
                    crate::permissions::forbidden_response(body),
                    Some("Cross-tenant update rejected".to_string()),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
            existing_sangh_branch_opt = existing_branch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    existing_inner
                        .as_ref()
                        .and_then(narayani_core::extract_sangh_branch_from_value)
                });
            existing_inner
        } else if resource_name == ResourceName::BillingRuleResource
            && !tenant_ctx.is_unrestricted_all_branches()
        {
            if let Some(existing) = s_data
                .db
                .read_resource(ResourceName::BillingRuleResource, id)
                .await
                .ok()
                .filter(|r| r.id.is_some())
            {
                if !tenant_ctx.allows_resource(&existing) {
                    let target_b = existing.sangh_branch.or_else(|| {
                        existing
                            .inner_content
                            .as_ref()
                            .and_then(narayani_core::extract_sangh_branch_from_value)
                    });
                    let body = crate::permissions::build_tenant_denied_body(
                        &format!(
                            "Forbidden: cannot update {} (id {}) because it belongs to another sanghBranch tenant ({}).",
                            crate::permissions::canonical_resource_name(resource_name),
                            id,
                            target_b.as_deref().unwrap_or("unassigned")
                        ),
                        Some(crate::permissions::canonical_resource_name(resource_name)),
                        Some(crate::permissions::action::UPDATE),
                        target_b,
                        Vec::new(),
                        false,
                    );
                    return (
                        crate::permissions::forbidden_response(body),
                        Some("Cross-tenant update rejected".to_string()),
                        None,
                        None,
                        false,
                        audit_required,
                    );
                }
                existing_sangh_branch_opt = existing
                    .sangh_branch
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| {
                        existing
                            .inner_content
                            .as_ref()
                            .and_then(narayani_core::extract_sangh_branch_from_value)
                    });
                existing.inner_content
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    if resource_name == ResourceName::BillResource {
        let cached_existing = {
            let cache = s_data.cache.read().await;
            cache.read(ResourceName::BillResource, id)
        };
        let existing_bill_opt = match cached_existing {
            Some(r) => Some(r),
            None => s_data
                .db
                .read_resource(ResourceName::BillResource, id)
                .await
                .ok()
                .filter(|r| r.id.is_some()),
        };

        if let Some(existing_bill) = existing_bill_opt {
            if !tenant_ctx.allows_resource(&existing_bill) {
                let target_b = narayani_core::extract_sangh_branch_from_resource(&existing_bill);
                let body = crate::permissions::build_tenant_denied_body(
                    &format!(
                        "Forbidden: cannot update BillResource (id {}) because it belongs to another sanghBranch tenant ({}).",
                        id,
                        target_b.as_deref().unwrap_or("unassigned")
                    ),
                    Some("BillResource"),
                    Some(crate::permissions::action::UPDATE),
                    target_b,
                    Vec::new(),
                    false,
                );
                return (
                    crate::permissions::forbidden_response(body),
                    Some("Cross-tenant bill update rejected".to_string()),
                    None,
                    None,
                    false,
                    audit_required,
                );
            }
            if before_state.is_none() {
                before_state = existing_bill.inner_content.clone();
            }

            let bill_mut_action = if is_bill_cancel_transition {
                crate::permissions::action::CANCEL
            } else {
                crate::permissions::action::UPDATE
            };
            let ownership_err = {
                let cache = s_data.cache.read().await;
                let branch_denied = if !is_super_admin(req) {
                    crate::permissions::resolve_effective_bill_branch_filter(req, &cache).and_then(
                        |bfilter| {
                            if !bfilter.allows_bill_resource(&existing_bill) {
                                let target_b = existing_bill
                                    .inner_content
                                    .as_ref()
                                    .and_then(crate::permissions::extract_branch_id_from_value)
                                    .map(|b| b.to_string());
                                let body = crate::permissions::build_tenant_denied_body(
                                    &format!(
                                        "Forbidden: bill {} belongs to a branch outside your allowed branches [{}].",
                                        id,
                                        bfilter.allowed_ids.join(", ")
                                    ),
                                    Some("BillResource"),
                                    Some(bill_mut_action),
                                    target_b,
                                    bfilter.allowed_ids,
                                    false,
                                );
                                Some((
                                    body,
                                    format!("Branch-scoped bill update denied for id {}", id),
                                ))
                            } else {
                                None
                            }
                        },
                    )
                } else {
                    None
                };

                branch_denied.or_else(|| {
                    let allowed_branches =
                        crate::permissions::resolve_effective_policy_from_cache(req, &cache, None)
                            .map(|e| e.branch_ids)
                            .unwrap_or_default();
                    crate::billing_actions::check_bill_creator_ownership(
                        req,
                        &cache,
                        &existing_bill,
                        bill_mut_action,
                        allowed_branches,
                    )
                    .err()
                    .map(|body| {
                        let msg = body.message.clone();
                        (body, msg)
                    })
                })
            };

            if let Some((denied_body, msg)) = ownership_err {
                return (
                    crate::permissions::forbidden_response(denied_body),
                    Some(msg),
                    before_state,
                    None,
                    false,
                    audit_required,
                );
            }

            // BE-16: Preserve server-assigned receiptNumber when incoming update omits or blanks it.
            if let (Some(existing_ic), Some(incoming_map)) = (
                existing_bill.inner_content.as_ref(),
                db_resource
                    .inner_content
                    .as_mut()
                    .and_then(serde_json::Value::as_object_mut),
            ) {
                let incoming_has_rcp = incoming_map
                    .get("receiptNumber")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty());
                if !incoming_has_rcp {
                    if let Some(existing_rcp) = existing_ic
                        .get("receiptNumber")
                        .and_then(serde_json::Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        incoming_map.insert(
                            "receiptNumber".to_string(),
                            serde_json::Value::String(existing_rcp.to_string()),
                        );
                    }
                }
            }

            crate::billing_actions::preserve_bill_creator_on_update(
                req,
                existing_bill.inner_content.as_ref(),
                db_resource.inner_content.as_mut(),
            );
        }
    }

    if resource_name == ResourceName::UserResource {
        if is_legacy && !is_admin(req) {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::Admin, Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::UPDATE),
                Some("Updating UserResource requires Admin or SuperAdmin access."),
            );
            return (
                crate::permissions::forbidden_response(body),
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
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::UPDATE),
                Some("Only SuperAdmin can assign the SuperAdmin role."),
            );
            return (
                crate::permissions::forbidden_response(body),
                Some("Tenant admin SuperAdmin promotion rejected".to_string()),
                None,
                None,
                false,
                audit_required,
            );
        }
        if let Ok(resource) = s_data.db.read_resource(ResourceName::UserResource, id).await {
            if resource.id.is_some() && !tenant_ctx.allows_resource(&resource) {
                let target_b = narayani_core::extract_sangh_branch_from_resource(&resource);
                let body = crate::permissions::build_tenant_denied_body(
                    &format!(
                        "Forbidden: cannot update user {} in another sanghBranch ({}).",
                        id,
                        target_b.as_deref().unwrap_or("unassigned")
                    ),
                    Some("UserResource"),
                    Some(crate::permissions::action::UPDATE),
                    target_b,
                    Vec::new(),
                    false,
                );
                return (
                    crate::permissions::forbidden_response(body),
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
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(req).as_deref(),
                    &[Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("UserResource"),
                    Some(crate::permissions::action::UPDATE),
                    Some("Only SuperAdmin can modify a SuperAdmin account."),
                );
                return (
                    crate::permissions::forbidden_response(body),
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
                            let body = crate::permissions::build_role_denied_body(
                                crate::permissions::caller_role_name(req).as_deref(),
                                &[Roles::SuperAdmin],
                                Some(format!("{} {}", req.method(), req.path())),
                                Some("UserResource"),
                                Some(crate::permissions::action::UPDATE),
                                Some("Admins cannot modify their own user account."),
                            );
                            return (
                                crate::permissions::forbidden_response(body),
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
        let req_b = narayani_core::extract_sangh_branch_from_resource(&db_resource);
        let body = crate::permissions::build_tenant_denied_body(
            &msg,
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::UPDATE),
            req_b,
            Vec::new(),
            false,
        );
        return (
            crate::permissions::forbidden_response(body),
            Some(msg),
            before_state,
            None,
            false,
            audit_required,
        );
    }

    if tenant_ctx.is_super_admin()
        && matches!(
            resource_name,
            ResourceName::SettingResource | ResourceName::BillingEntityResource
        )
        && narayani_core::extract_sangh_branch_from_resource(&db_resource).is_none()
    {
        if existing_sangh_branch_opt.is_none() {
            if let Ok(existing_res) = s_data.db.read_resource(resource_name, id).await {
                if existing_res.id.is_some() {
                    existing_sangh_branch_opt =
                        narayani_core::extract_sangh_branch_from_resource(&existing_res);
                    if before_state.is_none() {
                        before_state = existing_res.inner_content;
                    }
                }
            }
        }
        if let Some(ref prev_branch) = existing_sangh_branch_opt {
            db_resource.sangh_branch = Some(prev_branch.clone());
            if let Some(serde_json::Value::Object(ref mut map)) = db_resource.inner_content {
                let has_branch_key = map.keys().any(|k| {
                    k.eq_ignore_ascii_case("sanghbranch")
                        || k.eq_ignore_ascii_case("sangh_branch")
                        || k.eq_ignore_ascii_case("sthaniyabranch")
                        || k.eq_ignore_ascii_case("sthaniya_branch")
                });
                if !has_branch_key {
                    map.insert(
                        "sanghBranch".to_string(),
                        serde_json::Value::String(prev_branch.clone()),
                    );
                }
            }
        }
    }

    if resource_name == ResourceName::BranchResource {
        if let Some(ref inner) = db_resource
            .inner_content
            .as_ref()
            .filter(|v| !v.is_null())
        {
            if let Err(msg) = narayani_core::validate_branch_resource_payload(inner) {
                return (
                    HttpResponse::BadRequest().json(serde_json::json!({
                        "error": "VALIDATION_ERROR",
                        "message": msg,
                    })),
                    Some(msg),
                    before_state,
                    None,
                    false,
                    audit_required,
                );
            }
            if let Some(conflict) = s_data
                .cache
                .read()
                .await
                .find_branch_conflict(&db_resource, Some(id))
            {
                let msg = conflict.to_string();
                return (
                    HttpResponse::Conflict().json(serde_json::json!({
                        "error": "CONFLICT",
                        "message": msg,
                        "existingId": conflict.existing_id,
                        "matchedCode": conflict.matched_code,
                        "matchedName": conflict.matched_name,
                    })),
                    Some(msg),
                    before_state,
                    None,
                    false,
                    audit_required,
                );
            }
        }
    }

    // BE-29: Tenant-scoped uniqueness checks for UserResource email & VehicleCategoryResource name
    if resource_name == ResourceName::UserResource {
        let _ = crate::views::ensure_user_directory_loaded(&s_data).await;
        if let Some(conflict) = s_data
            .cache
            .read()
            .await
            .find_user_email_conflict(&db_resource, Some(id))
        {
            let msg = conflict.to_string();
            return (
                HttpResponse::Conflict().json(serde_json::json!({
                    "error": "CONFLICT",
                    "message": msg,
                    "existingId": conflict.existing_id,
                    "email": conflict.email,
                })),
                Some(msg),
                before_state,
                None,
                false,
                audit_required,
            );
        }
    }
    if resource_name == ResourceName::VehicleCategoryResource {
        crate::views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::VehicleCategoryResource])
            .await;
        if let Some(conflict) = s_data
            .cache
            .read()
            .await
            .find_vehicle_category_name_conflict(&db_resource, Some(id))
        {
            let msg = conflict.to_string();
            return (
                HttpResponse::Conflict().json(serde_json::json!({
                    "error": "CONFLICT",
                    "message": msg,
                    "existingId": conflict.existing_id,
                    "matchedName": conflict.name,
                })),
                Some(msg),
                before_state,
                None,
                false,
                audit_required,
            );
        }
    }

    if resource_name == ResourceName::SettingResource {
        if let Some(ref inner) = db_resource
            .inner_content
            .as_ref()
            .filter(|v| !v.is_null())
        {
            if narayani_core::setting_has_explicit_empty_sangh_code(inner) {
                let msg = "SettingResource 'sanghCode' cannot be null or empty".to_string();
                return (
                    HttpResponse::BadRequest().json(serde_json::json!({
                        "error": "VALIDATION_ERROR",
                        "message": msg,
                    })),
                    Some(msg),
                    before_state,
                    None,
                    false,
                    audit_required,
                );
            }
        }
        if let (Some(serde_json::Value::Object(ref mut map)), Some(ref prev)) =
            (&mut db_resource.inner_content, &before_state)
        {
            let incoming_has_code = map.keys().any(|k| {
                matches!(k.as_str(), "sanghCode" | "sangh_code" | "SANGH_CODE")
            });
            if !incoming_has_code {
                if let Some(prev_code) = narayani_core::extract_setting_sangh_code(prev) {
                    map.insert(
                        "sanghCode".to_string(),
                        serde_json::Value::String(prev_code),
                    );
                }
            }
            let incoming_has_logo = map.contains_key("logoUrl") || map.contains_key("logo_url");
            if !incoming_has_logo {
                if let Some(prev_logo) = prev
                    .get("logoUrl")
                    .or_else(|| prev.get("logo_url"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    map.insert(
                        "logoUrl".to_string(),
                        serde_json::Value::String(prev_logo.to_string()),
                    );
                }
            }
        }
        if resource_name == ResourceName::SettingResource {
            if let Some(ref mut incoming_inner) = db_resource.inner_content {
                let existing_inner_opt = if let Some(prev) = before_state.as_ref() {
                    Some(prev.clone())
                } else {
                    s_data
                        .db
                        .read_resource(ResourceName::SettingResource, id)
                        .await
                        .ok()
                        .and_then(|r| r.inner_content)
                };
                if let Some(ref existing_inner) = existing_inner_opt {
                    preserve_redacted_sms_secrets(incoming_inner, existing_inner);
                }
            }
        }
        if let Some(conflict) = s_data
            .cache
            .read()
            .await
            .find_setting_sangh_code_conflict(&db_resource, Some(id))
        {
            let msg = conflict.to_string();
            return (
                HttpResponse::Conflict().json(serde_json::json!({
                    "error": "CONFLICT",
                    "message": msg,
                    "existingId": conflict.existing_id,
                    "sanghCode": conflict.sangh_code,
                })),
                Some(msg),
                before_state,
                None,
                false,
                audit_required,
            );
        }
    }

    let mut vehicle_expected_version: Option<i64> = None;
    if resource_name == ResourceName::VehicleResource {
        let existing_vehicle = {
            let cache = s_data.cache.read().await;
            cache.read(ResourceName::VehicleResource, id)
        };
        let existing_vehicle = match existing_vehicle {
            Some(r) => Some(r),
            None => s_data
                .db
                .read_resource(ResourceName::VehicleResource, id)
                .await
                .ok()
                .filter(|r| r.id.is_some()),
        };
        if let Some(ref ex) = existing_vehicle {
            if !tenant_ctx.allows_resource(ex) {
                let target_b = narayani_core::extract_sangh_branch_from_resource(ex);
                let body = crate::permissions::build_tenant_denied_body(
                    &format!(
                        "Forbidden: cannot update VehicleResource (id {}) because it belongs to another sanghBranch tenant ({}).",
                        id,
                        target_b.as_deref().unwrap_or("unassigned")
                    ),
                    Some("VehicleResource"),
                    Some(crate::permissions::action::UPDATE),
                    target_b,
                    Vec::new(),
                    false,
                );
                return (
                    crate::permissions::forbidden_response(body),
                    Some("Cross-tenant VehicleResource update rejected".to_string()),
                    before_state,
                    None,
                    false,
                    audit_required,
                );
            }
            if before_state.is_none() {
                before_state = ex.inner_content.clone();
            }
        }
        let inner_mut = db_resource
            .inner_content
            .get_or_insert_with(|| serde_json::json!({}));
        match crate::vehicle_reconciliation::prepare_vehicle_update_inner(
            existing_vehicle.as_ref(),
            inner_mut,
            req,
        ) {
            Ok(exp) => vehicle_expected_version = exp,
            Err((status, err_json)) => {
                let msg = err_json
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("VehicleResource update conflict")
                    .to_string();
                return (
                    HttpResponse::build(status).json(err_json),
                    Some(msg),
                    before_state,
                    None,
                    false,
                    audit_required,
                );
            }
        }
    }

    let db_write_result = if let Some(exp_ver) = vehicle_expected_version
        .filter(|_| resource_name == ResourceName::VehicleResource)
    {
        match s_data
            .db
            .update_vehicle_resource_optimistic(id, exp_ver, &db_resource, &tenant_ctx)
            .await
        {
            Ok(true) => Ok(1),
            Ok(false) => {
                if let Ok(latest) = s_data.db.read_resource(ResourceName::VehicleResource, id).await {
                    if latest.id.is_some() {
                        let current_ver = latest
                            .inner_content
                            .as_ref()
                            .map(crate::vehicle_reconciliation::extract_vehicle_version)
                            .unwrap_or(1);
                        return (
                            HttpResponse::Conflict().json(serde_json::json!({
                                "error": "VERSION_CONFLICT",
                                "message": "VehicleResource was modified concurrently",
                                "expectedVersion": vehicle_expected_version,
                                "currentVersion": current_ver,
                                "latestVehicle": latest.inner_content,
                            })),
                            Some("VehicleResource DB optimistic lock conflict".to_string()),
                            before_state,
                            None,
                            false,
                            audit_required,
                        );
                    }
                }
                Ok(0)
            }
            Err(err) => Err(err),
        }
    } else {
        s_data
            .db
            .update_resource_scoped_db_checked(resource_name, id, &db_resource, &tenant_ctx)
            .await
    };

    match db_write_result {
        Ok(0) => {
            let msg = format!("Resource not found for id: {}", id);
            return (
                HttpResponse::NotFound().body(msg.clone()),
                Some(msg),
                before_state,
                None,
                false,
                audit_required,
            );
        }
        Ok(_) => {}
        Err(err) => {
            let msg = err.to_string();
            let resp = if err.is_invalid_input() {
                HttpResponse::BadRequest().json(serde_json::json!({
                    "error": "VALIDATION_ERROR",
                    "message": msg,
                }))
            } else if err.is_conflict() {
                HttpResponse::Conflict().json(serde_json::json!({
                    "error": "CONFLICT",
                    "message": msg,
                }))
            } else {
                eprintln!("DB update failed for {:?} id {}: {}", resource_name, id, msg);
                HttpResponse::InternalServerError().body(format!("Failed to update resource: {msg}"))
            };
            return (
                resp,
                Some(msg),
                before_state,
                None,
                false,
                audit_required,
            );
        }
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
        cache.write(resource_name, id, updated_resource.clone());
    } else if resource_name == ResourceName::UserResource {
        let mut cache = s_data.cache.write().await;
        cache.upsert_user_in_directory(updated_resource.clone());
    }
    s_data.after_cache_mutated(resource_name, id, Some(&updated_resource), false);

    if resource_name == ResourceName::BillResource {
        let _ = crate::views::ensure_member_number_for_bill(&s_data, &updated_resource).await;
    }

    if resource_name == ResourceName::VehicleResource {
        let explicit_branch = updated_resource
            .sangh_branch
            .as_deref()
            .or_else(|| tenant_ctx.sangh_branch());
        if let Err(err) = crate::vehicle_history::record_vehicle_change_scoped(
            &s_data,
            crate::vehicle_history::VehicleChangeType::Update,
            Some(id),
            before_state.as_ref(),
            after_state.as_ref(),
            actor_email,
            None,
            None,
            explicit_branch,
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

#[allow(dead_code)]
pub async fn write(
    path: web::Path<ResourceName>,
    db_resource: web::Json<DatabaseResource>,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    write_with_resource(path.into_inner(), db_resource.into_inner(), req, s_data).await
}

pub async fn write_http_payload(
    path: web::Path<ResourceName>,
    payload: web::Payload,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let resource_name = path.into_inner();
    if !early_auth_shortcircuit_disabled() {
        let req_branch = crate::permissions::extract_branch_id_from_req(&req);
        let outcome = crate::permissions::enforce_request_permission(
            &req,
            &s_data,
            crate::permissions::canonical_resource_name(resource_name),
            crate::permissions::action::CREATE,
            req_branch,
        )
        .await;
        if let Some(denied_body) = outcome.denied_body() {
            if denied_body.code != "BRANCH_NOT_ALLOWED" {
                return crate::permissions::forbidden_response(denied_body);
            }
        }
    }
    let max_bytes = http_json_limit_bytes();
    let db_resource: DatabaseResource =
        match read_json_payload_presized(&req, payload, max_bytes).await {
            Ok(v) => v,
            Err(resp) => return resp,
        };
    write_with_resource(resource_name, db_resource, req, s_data).await
}

async fn write_with_resource(
    resource_name: ResourceName,
    db_resource: DatabaseResource,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let resource_label = resource_name.to_string();
    let (response, created_id, details, after_state, policy_denied, audit_required) =
        write_inner(resource_name, db_resource, &req, s_data).await;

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

async fn persist_vehicle_resource_upsert_or_create(
    s_data: &ServerData,
    resource: &mut DatabaseResource,
    tenant_ctx: &narayani_core::TenantContext,
) -> Result<(i32, Option<serde_json::Value>), String> {
    if !s_data
        .cache
        .read()
        .await
        .is_fully_loaded(ResourceName::VehicleResource)
    {
        if let Ok(db_vehicles) = s_data
            .db
            .read_all_resource(ResourceName::VehicleResource)
            .await
        {
            let mut cache = s_data.cache.write().await;
            for v in db_vehicles {
                if let Some(vid) = v.id {
                    cache.write(ResourceName::VehicleResource, vid, v);
                }
            }
            cache.mark_fully_loaded(ResourceName::VehicleResource);
        }
    }

    let incoming_vid = resource.inner_content.as_ref().and_then(|inner| {
        narayani_core::extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| narayani_core::extract_string_or_int(inner.get("vehicleId")))
    });
    let incoming_branch_slug = narayani_core::extract_sangh_branch_from_resource(resource)
        .map(|b| narayani_core::normalize_tenant_slug(&b))
        .unwrap_or_default();

    let existing_match: Option<(i32, Option<serde_json::Value>)> =
        if let Some(ref target_vid) = incoming_vid {
            let cache = s_data.cache.read().await;
            cache
                .find_vehicle_indexed(Some(&incoming_branch_slug), Some(target_vid), None)
                .filter(|r| crate::http_cache::is_non_null_tombstone(r))
                .and_then(|r| r.id.map(|id| (id, r.inner_content.clone())))
        } else {
            None
        };

    if let Some((existing_id, before_inner)) = existing_match {
        resource.id = Some(existing_id);
        resource.resource_name = Some(ResourceName::VehicleResource);
        s_data
            .db
            .update_resource_scoped(ResourceName::VehicleResource, existing_id, resource, tenant_ctx)
            .await?;
        Ok((existing_id, before_inner))
    } else {
        let new_id = s_data
            .db
            .create_resource_scoped(ResourceName::VehicleResource, resource, tenant_ctx)
            .await?;
        Ok((new_id, None))
    }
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

    if let Some(denied_body) = policy_outcome.denied_body() {
        let msg = denied_body.message.clone();
        return (
            crate::permissions::forbidden_response(denied_body),
            None,
            Some(msg),
            None,
            true,
            false,
        );
    }

    let audit_required = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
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

    if resource_name == ResourceName::BillingEntityResource
        || resource_name == ResourceName::VehicleCategoryResource
        || resource_name == ResourceName::SettingResource
        || resource_name == ResourceName::BillingRuleResource
    {
        if is_legacy && !is_admin(req) {
            let res_label = format!("{:?}", resource_name);
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::Admin, Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some(&res_label),
                Some(crate::permissions::action::CREATE),
                Some(&format!(
                    "Creating {} requires Admin or SuperAdmin access.",
                    res_label
                )),
            );
            return (
                crate::permissions::forbidden_response(body),
                None,
                Some(format!("Non-Admin create {} rejected", res_label)),
                None,
                false,
                audit_required,
            );
        }
    }

    if resource_name == ResourceName::PermissionResource {
        if is_legacy && !is_super_admin(req) {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("PermissionResource"),
                Some(crate::permissions::action::CREATE),
                Some("Creating PermissionResource requires SuperAdmin access."),
            );
            return (
                crate::permissions::forbidden_response(body),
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
                    cache.upsert_legacy_permission_for_user(
                        created.inner_content.user_id,
                        db_res.clone(),
                    );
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
        && resource_name == ResourceName::BranchResource
        && !is_super_admin(req)
    {
        let label = resource_name.to_string();
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::CREATE),
            Some(&format!("Creating {} requires SuperAdmin access.", label)),
        );
        return (
            crate::permissions::forbidden_response(body),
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
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::CREATE),
            Some(&format!("Creating {} requires SuperAdmin access.", label)),
        );
        return (
            crate::permissions::forbidden_response(body),
            None,
            Some(format!("Non-SuperAdmin create {} rejected", label)),
            None,
            false,
            audit_required,
        );
    }

    if (resource_name == ResourceName::MemberResource
        && db_resource
            .inner_content
            .as_ref()
            .is_some_and(crate::dashboard_statistics::is_member_displaced))
        || (resource_name == ResourceName::VehicleResource
            && db_resource
                .inner_content
                .as_ref()
                .is_some_and(crate::dashboard_statistics::is_vehicle_displaced))
    {
        let displaced_enabled = {
            let cache = s_data.cache.read().await;
            crate::settings::is_displaced_tagging_enabled_for_tenant_in_cache(&cache, &tenant_ctx)
        };
        if !displaced_enabled {
            let res_label = resource_name.to_string();
            let body = crate::permissions::build_feature_denied_body(
                "Displaced tagging is disabled in SettingResource.",
                &res_label,
                "enabling displaced tagging in SettingResource",
            );
            return (
                crate::permissions::forbidden_response(body),
                None,
                Some(format!("Displaced {res_label} create rejected")),
                None,
                false,
                audit_required,
            );
        }
    }

    let mut effective_user_branch: Option<String> = None;

    if resource_name == ResourceName::UserResource {
        if is_legacy && !is_admin(req) {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::Admin, Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::CREATE),
                Some("Creating UserResource accounts requires Admin or SuperAdmin access."),
            );
            return (
                crate::permissions::forbidden_response(body),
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
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::CREATE),
                Some("Only SuperAdmin can create a SuperAdmin account."),
            );
            return (
                crate::permissions::forbidden_response(body),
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
                    let body = crate::permissions::build_tenant_denied_body(
                        &msg,
                        Some("UserResource"),
                        Some(crate::permissions::action::CREATE),
                        payload_branch,
                        Vec::new(),
                        false,
                    );
                    return (
                        crate::permissions::forbidden_response(body),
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
        // BE-29: Tenant-scoped duplicate email check on create.
        let _ = crate::views::ensure_user_directory_loaded(&s_data).await;
        if let Some(conflict) = s_data
            .cache
            .read()
            .await
            .find_user_email_conflict(&db_resource, None)
        {
            let msg = conflict.to_string();
            return (
                HttpResponse::Conflict().json(serde_json::json!({
                    "error": "CONFLICT",
                    "message": msg,
                    "existingId": conflict.existing_id,
                    "email": conflict.email,
                })),
                None,
                Some(msg),
                None,
                false,
                audit_required,
            );
        }
    }

    let skip_tenant_stamp = resource_name == ResourceName::UserResource
        && db_resource
            .inner_content
            .as_ref()
            .is_some_and(user_payload_targets_super_admin);

    let mut primary_before_state: Option<serde_json::Value> = None;
    let id = if skip_tenant_stamp {
        match s_data.db.create_resource(resource_name, &db_resource).await {
            Ok(id) => id,
            Err(err) => {
                let msg = err.to_string();
                let resp = if err.is_conflict() {
                    HttpResponse::Conflict().json(serde_json::json!({
                        "error": "CONFLICT",
                        "message": msg,
                    }))
                } else {
                    HttpResponse::InternalServerError().body(format!("Failed to write resource: {msg}"))
                };
                return (
                    resp,
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
    } else if resource_name == ResourceName::VehicleResource {
        let mut explicit_owner_branches: Vec<String> = Vec::new();
        if let Some(inner) = db_resource.inner_content.as_ref() {
            for owners_key in ["Owners", "owners"] {
                if let Some(arr) = inner.get(owners_key).and_then(serde_json::Value::as_array) {
                    for owner in arr {
                        for bk in [
                            "SanghBranch",
                            "sanghBranch",
                            "sangh_branch",
                            "SthaniyaBranch",
                            "sthaniyaBranch",
                        ] {
                            if let Some(s) = owner.get(bk).and_then(serde_json::Value::as_str) {
                                explicit_owner_branches.extend(narayani_core::split_sangh_branches(s));
                            }
                        }
                    }
                }
            }
            if let Some(owner) = inner.get("Owner").or_else(|| inner.get("owner")) {
                for bk in [
                    "SanghBranch",
                    "sanghBranch",
                    "sangh_branch",
                    "SthaniyaBranch",
                    "sthaniyaBranch",
                ] {
                    if let Some(s) = owner.get(bk).and_then(serde_json::Value::as_str) {
                        explicit_owner_branches.extend(narayani_core::split_sangh_branches(s));
                    }
                }
            }
        }
        let mut candidate_branches = db_resource
            .inner_content
            .as_ref()
            .map(narayani_core::extract_sangh_branches_from_value)
            .unwrap_or_default();
        if candidate_branches.is_empty() {
            if let Some(sb) = db_resource.sangh_branch.as_deref() {
                candidate_branches = narayani_core::split_sangh_branches(sb);
            }
        }
        if !tenant_ctx.is_unrestricted_all_branches() {
            let conflicting_owner_only = !explicit_owner_branches.is_empty()
                && !explicit_owner_branches
                    .iter()
                    .any(|b| tenant_ctx.allows_branch(Some(b)));
            let conflicting_candidate = !candidate_branches.is_empty()
                && !candidate_branches
                    .iter()
                    .any(|b| tenant_ctx.allows_branch(Some(b)));
            if conflicting_owner_only || conflicting_candidate {
                let req_b = if conflicting_owner_only {
                    explicit_owner_branches.first().cloned()
                } else {
                    candidate_branches.first().cloned()
                };
                let msg = format!(
                    "Vehicle SanghBranch ({}) conflicts with active tenant scope",
                    req_b.as_deref().unwrap_or("")
                );
                let body = crate::permissions::build_tenant_denied_body(
                    &msg,
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::CREATE),
                    req_b,
                    Vec::new(),
                    false,
                );
                return (
                    crate::permissions::forbidden_response(body),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
        let allowed_multi: Vec<String> = if candidate_branches.len() > 1 {
            candidate_branches
                .into_iter()
                .filter(|b| tenant_ctx.allows_branch(Some(b)))
                .collect()
        } else {
            Vec::new()
        };

        if allowed_multi.len() > 1 {
            let mut first_id: Option<i32> = None;
            let mut created_extra: Vec<(i32, DatabaseResource, Option<serde_json::Value>)> =
                Vec::new();
            for (idx, branch) in allowed_multi.into_iter().enumerate() {
                let mut copy = db_resource.clone();
                copy.sangh_branch = Some(branch.clone());
                if let Some(ref mut inner) = copy.inner_content {
                    narayani_core::set_single_sangh_branch_on_vehicle_value(inner, &branch);
                }
                if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut copy) {
                    let req_b = narayani_core::extract_sangh_branch_from_resource(&copy);
                    let body = crate::permissions::build_tenant_denied_body(
                        &msg,
                        Some(crate::permissions::canonical_resource_name(resource_name)),
                        Some(crate::permissions::action::CREATE),
                        req_b,
                        Vec::new(),
                        false,
                    );
                    return (
                        crate::permissions::forbidden_response(body),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
                match persist_vehicle_resource_upsert_or_create(&s_data, &mut copy, &tenant_ctx)
                    .await
                {
                    Ok((new_id, before_opt)) => {
                        if idx == 0 {
                            first_id = Some(new_id);
                            primary_before_state = before_opt;
                            db_resource = copy;
                        } else {
                            let stored = DatabaseResource {
                                id: Some(new_id),
                                resource_name: Some(resource_name),
                                ..copy
                            };
                            created_extra.push((new_id, stored, before_opt));
                        }
                    }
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
            }
            for (extra_id, extra_res, before_opt) in created_extra {
                let change_type = if before_opt.is_some() {
                    crate::vehicle_history::VehicleChangeType::Update
                } else {
                    crate::vehicle_history::VehicleChangeType::Create
                };
                let _ = crate::vehicle_history::record_vehicle_change(
                    &s_data,
                    change_type,
                    Some(extra_id),
                    before_opt.as_ref(),
                    extra_res.inner_content.as_ref(),
                    actor_email.clone(),
                    None,
                    None,
                )
                .await;
                s_data
                    .cache
                    .write()
                    .await
                    .write(resource_name, extra_id, extra_res);
                crate::reports::sync_report_projection(&s_data, resource_name, extra_id, false)
                    .await;
            }
            first_id.unwrap_or_default()
        } else {
            if let Some(single_branch) = allowed_multi.into_iter().next() {
                db_resource.sangh_branch = Some(single_branch.clone());
                if let Some(ref mut inner) = db_resource.inner_content {
                    narayani_core::set_single_sangh_branch_on_vehicle_value(inner, &single_branch);
                }
            }
            if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut db_resource) {
                let req_b = narayani_core::extract_sangh_branch_from_resource(&db_resource);
                let body = crate::permissions::build_tenant_denied_body(
                    &msg,
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::CREATE),
                    req_b,
                    Vec::new(),
                    false,
                );
                return (
                    crate::permissions::forbidden_response(body),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
            match persist_vehicle_resource_upsert_or_create(&s_data, &mut db_resource, &tenant_ctx)
                .await
            {
                Ok((id, before_opt)) => {
                    primary_before_state = before_opt;
                    id
                }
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
        }
    } else {
        if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut db_resource) {
            let req_b = narayani_core::extract_sangh_branch_from_resource(&db_resource);
            let body = crate::permissions::build_tenant_denied_body(
                &msg,
                Some(crate::permissions::canonical_resource_name(resource_name)),
                Some(crate::permissions::action::CREATE),
                req_b,
                Vec::new(),
                false,
            );
            return (
                crate::permissions::forbidden_response(body),
                None,
                Some(msg),
                None,
                false,
                audit_required,
            );
        }
        if resource_name == ResourceName::BranchResource {
            if let Some(ref inner) = db_resource
                .inner_content
                .as_ref()
                .filter(|v| !v.is_null())
            {
                if let Err(msg) = narayani_core::validate_branch_resource_payload(inner) {
                    return (
                        HttpResponse::BadRequest().json(serde_json::json!({
                            "error": "VALIDATION_ERROR",
                            "message": msg,
                        })),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
            }
            if let Some(conflict) = s_data
                .cache
                .read()
                .await
                .find_branch_conflict(&db_resource, None)
            {
                let msg = conflict.to_string();
                return (
                    HttpResponse::Conflict().json(serde_json::json!({
                        "error": "CONFLICT",
                        "message": msg,
                        "existingId": conflict.existing_id,
                        "matchedCode": conflict.matched_code,
                        "matchedName": conflict.matched_name,
                    })),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
        if resource_name == ResourceName::SettingResource {
            if let Some(ref inner) = db_resource
                .inner_content
                .as_ref()
                .filter(|v| !v.is_null())
            {
                if narayani_core::setting_has_explicit_empty_sangh_code(inner) {
                    let msg = "SettingResource 'sanghCode' cannot be null or empty".to_string();
                    return (
                        HttpResponse::BadRequest().json(serde_json::json!({
                            "error": "VALIDATION_ERROR",
                            "message": msg,
                        })),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
                if crate::settings::is_structured_setting_object(inner)
                    && narayani_core::extract_setting_sangh_code(inner).is_none()
                {
                    let msg = "SettingResource requires a unique non-empty 'sanghCode'".to_string();
                    return (
                        HttpResponse::BadRequest().json(serde_json::json!({
                            "error": "VALIDATION_ERROR",
                            "message": msg,
                        })),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
            }
            if let Some(conflict) = s_data
                .cache
                .read()
                .await
                .find_setting_sangh_code_conflict(&db_resource, None)
            {
                let msg = conflict.to_string();
                return (
                    HttpResponse::Conflict().json(serde_json::json!({
                        "error": "CONFLICT",
                        "message": msg,
                        "existingId": conflict.existing_id,
                        "sanghCode": conflict.sangh_code,
                    })),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
        if resource_name == ResourceName::BillResource {
            if let Err(msg) = crate::billing_actions::validate_bill_payload_non_empty(
                db_resource.inner_content.as_ref(),
            ) {
                return (
                    HttpResponse::BadRequest().json(serde_json::json!({
                        "success": false,
                        "code": "INVALID_BILL_PAYLOAD",
                        "message": msg,
                    })),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
            if let Some(ref inner) = db_resource.inner_content {
                let bill_type = inner
                    .get("billType")
                    .or_else(|| inner.get("billingType"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let is_general = bill_type.eq_ignore_ascii_case("GENERAL");
                let (cand_vid, cand_vnum) =
                    narayani_billing::lodbod::extract_bill_vehicle_identity(inner);
                let requested_branch = narayani_billing::lodbod::extract_bill_sangh_branch(inner)
                    .or_else(|| {
                        db_resource
                            .sangh_branch
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                    });
                let enforce_tenant_vehicle = !is_general
                    && (!cand_vid.is_empty() || !cand_vnum.is_empty())
                    && (!tenant_ctx.is_unrestricted_all_branches() || requested_branch.is_some());
                if enforce_tenant_vehicle {
                    crate::views::ensure_cache_buckets_loaded(
                        &s_data,
                        &[ResourceName::VehicleResource],
                    )
                    .await;
                    let eff_branch = requested_branch
                        .as_deref()
                        .or_else(|| tenant_ctx.sangh_branch());
                    let validation_failed = {
                        let cache = s_data.cache.read().await;
                        crate::billing_actions::resolve_and_validate_cached_vehicle_branch(
                            &cache,
                            &cand_vid,
                            &cand_vnum,
                            eff_branch,
                        )
                        .is_err()
                    };
                    if validation_failed {
                        let branch_label = eff_branch.unwrap_or("active tenant");
                        let veh_label = if !cand_vnum.is_empty() {
                            cand_vnum.as_str()
                        } else {
                            cand_vid.as_str()
                        };
                        let msg = format!(
                            "Vehicle '{veh_label}' is not registered in the active tenant vehicle list ({branch_label})"
                        );
                        return (
                            HttpResponse::BadRequest().json(serde_json::json!({
                                "success": false,
                                "code": "VEHICLE_NOT_IN_TENANT_LIST",
                                "error": "BRANCH_UNAVAILABLE",
                                "message": msg,
                            })),
                            None,
                            Some(msg),
                            None,
                            false,
                            audit_required,
                        );
                    }
                }
                // New 3b: Enforce blacklist gate on POST /api/v1/create/BillResource
                let gate_err = {
                    let cache = s_data.cache.read().await;
                    crate::vehicle_reconciliation::check_vehicle_gate_for_bill(
                        &cache,
                        &tenant_ctx,
                        inner,
                    )
                    .err()
                };
                if let Some(crate::vehicle_reconciliation::CreateBillVehicleGateError::Blacklisted {
                    reason,
                    matched_via,
                }) = gate_err
                {
                    let msg = format!(
                        "Cannot create bill for a blacklisted vehicle (matched via {}{})",
                        matched_via,
                        reason.as_deref().map(|r| format!(": {r}")).unwrap_or_default()
                    );
                    return (
                        HttpResponse::Conflict().json(serde_json::json!({
                            "success": false,
                            "code": "VEHICLE_BLACKLISTED",
                            "message": msg,
                            "matchedVia": matched_via,
                            "reason": reason,
                        })),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
                // New 1: Hard-block periodic/validity-extending overlap on POST /api/v1/create/BillResource
                let overlap_opt = {
                    let cache = s_data.cache.read().await;
                    let empty_set = std::collections::HashSet::new();
                    let bills = cache.read_all(ResourceName::BillResource).unwrap_or_default();
                    crate::billing_actions::check_periodic_validity_overlap(
                        inner,
                        bills,
                        &empty_set,
                        &empty_set,
                    )
                };
                if let Some(overlap) = overlap_opt {
                    let msg = overlap.message.clone();
                    return (
                        HttpResponse::Conflict().json(serde_json::json!({
                            "success": false,
                            "code": "VALIDITY_PERIOD_OVERLAP",
                            "message": msg,
                            "existingValidUntil": overlap.existing_valid_until,
                            "requestedPeriodEnd": overlap.requested_period_end,
                        })),
                        None,
                        Some(msg),
                        None,
                        false,
                        audit_required,
                    );
                }
                // BE-10: Enforce linked fee rules on POST /api/v1/create/BillResource
                if let Some(items) = inner.get("items").and_then(serde_json::Value::as_array) {
                    let linked_check = {
                        crate::views::ensure_cache_buckets_loaded(
                            &s_data,
                            &[
                                ResourceName::SettingResource,
                                ResourceName::BillingRuleResource,
                                ResourceName::BillResource,
                            ],
                        )
                        .await;
                        let cache = s_data.cache.read().await;
                        let app_settings =
                            crate::settings::load_settings_for_tenant_from_cache(&cache, &tenant_ctx);
                        if let Some(ref settings) = app_settings {
                            if settings.billing.linked_fee_rules.enabled {
                                let rules_vec = cache
                                    .read_all_scoped(ResourceName::BillingRuleResource, &tenant_ctx)
                                    .unwrap_or_default();
                                let requested_fh =
                                    crate::settings::extract_requested_fee_head_ids_from_items(
                                        items,
                                        &rules_vec,
                                    );
                                let cand_branch =
                                    narayani_billing::lodbod::extract_bill_sangh_branch(inner);
                                let cand_norm_global =
                                    narayani_core::normalize_vehicle_number(&cand_vnum);
                                let bills_vec =
                                    cache.read_all(ResourceName::BillResource).unwrap_or_default();
                                let vehicle_bills: Vec<&DatabaseResource> = bills_vec
                                    .into_iter()
                                    .filter(|b| {
                                        b.inner_content.as_ref().is_some_and(|bi| {
                                            if crate::dashboard_statistics::is_bill_ignored(bi) {
                                                return false;
                                            }
                                            let bill_branch =
                                                narayani_billing::lodbod::extract_bill_sangh_branch(bi);
                                            let same_branch = match (
                                                cand_branch.as_deref(),
                                                bill_branch.as_deref(),
                                            ) {
                                                (Some(cb), Some(eb)) => {
                                                    narayani_core::sangh_branch_list_matches(cb, eb)
                                                }
                                                (None, None) => true,
                                                _ => false,
                                            };
                                            if !same_branch {
                                                return false;
                                            }
                                            let (b_vid, b_vnum) =
                                                narayani_billing::lodbod::extract_bill_vehicle_identity(bi);
                                            (!cand_vid.is_empty() && b_vid == cand_vid)
                                                || (cand_norm_global.is_some()
                                                    && narayani_core::normalize_vehicle_number(&b_vnum)
                                                        == cand_norm_global)
                                        })
                                    })
                                    .collect();
                                let bill_fy_str = inner
                                    .get("fiscalYear")
                                    .or_else(|| inner.get("fiscalYearId"))
                                    .and_then(serde_json::Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty());
                                Some(crate::settings::evaluate_linked_fee_rules(
                                    &settings.billing.linked_fee_rules,
                                    bill_fy_str,
                                    &requested_fh,
                                    &vehicle_bills,
                                    &rules_vec,
                                ))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(linked_eval) = linked_check {
                        if !linked_eval.duplicate_once_per_fy_fee_heads.is_empty() {
                            let msg = "Linked fee is restricted to once per fiscal year and was already paid".to_string();
                            return (
                                HttpResponse::Conflict().json(serde_json::json!({
                                    "success": false,
                                    "code": "LINKED_FEE_ALREADY_PAID_IN_FISCAL_YEAR",
                                    "message": msg,
                                    "details": linked_eval.duplicate_once_per_fy_fee_heads,
                                })),
                                None,
                                Some(msg),
                                None,
                                false,
                                audit_required,
                            );
                        } else if !linked_eval.missing_linked_fee_heads.is_empty() {
                            let details: Vec<String> = linked_eval
                                .missing_linked_fee_heads
                                .iter()
                                .map(|m| {
                                    format!(
                                        "FeeHead {} requires linked FeeHead {}",
                                        m.source_fee_head_id, m.linked_fee_head_id
                                    )
                                })
                                .collect();
                            let msg = "One or more linked fees are required for the selected fee heads".to_string();
                            return (
                                HttpResponse::BadRequest().json(serde_json::json!({
                                    "success": false,
                                    "code": "LINKED_FEE_REQUIRED",
                                    "message": msg,
                                    "details": details,
                                })),
                                None,
                                Some(msg),
                                None,
                                false,
                                audit_required,
                            );
                        }
                    }
                }
            }
            crate::billing_actions::normalize_bill_payment_method_on_resource(&mut db_resource);
            crate::billing_actions::stamp_bill_creator_from_request(req, &s_data, &mut db_resource)
                .await;
            // BE-01: Stamp vehicleUid, initialize confirmedProfile, and sync plate/owner updates on generic bill create.
            let is_general_bill = db_resource
                .inner_content
                .as_ref()
                .and_then(|ic| ic.get("billType").or_else(|| ic.get("billingType")))
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("GENERAL"));
            if !is_general_bill {
                crate::vehicle_reconciliation::ensure_confirmed_vehicle_and_stamp_bill(
                    &s_data,
                    &tenant_ctx,
                    &mut db_resource,
                )
                .await;
            }
            let _ =
                crate::billing_actions::assign_server_bill_receipt_number(&s_data, &mut db_resource)
                    .await;
        }
        // BE-29: Tenant-scoped duplicate VehicleCategoryResource name check on create.
        if resource_name == ResourceName::VehicleCategoryResource {
            crate::views::ensure_cache_buckets_loaded(
                &s_data,
                &[ResourceName::VehicleCategoryResource],
            )
            .await;
            let mut candidate = db_resource.clone();
            let _ = tenant_ctx.enforce_write_on_resource(&mut candidate);
            if let Some(conflict) = s_data
                .cache
                .read()
                .await
                .find_vehicle_category_name_conflict(&candidate, None)
            {
                let msg = conflict.to_string();
                return (
                    HttpResponse::Conflict().json(serde_json::json!({
                        "error": "CONFLICT",
                        "message": msg,
                        "existingId": conflict.existing_id,
                        "matchedName": conflict.name,
                    })),
                    None,
                    Some(msg),
                    None,
                    false,
                    audit_required,
                );
            }
        }
        match s_data
            .db
            .create_resource_scoped_db(resource_name, &db_resource, &tenant_ctx)
            .await
        {
            Ok(id) => id,
            Err(err) => {
                let msg = err.to_string();
                let resp = if err.is_invalid_input() {
                    HttpResponse::BadRequest().json(serde_json::json!({
                        "error": "VALIDATION_ERROR",
                        "message": msg,
                    }))
                } else if err.is_conflict() {
                    HttpResponse::Conflict().json(serde_json::json!({
                        "error": "CONFLICT",
                        "message": msg,
                    }))
                } else {
                    HttpResponse::InternalServerError().body(format!("Database error: {msg}"))
                };
                return (
                    resp,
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
            match crate::access::ensure_permission_in_db_for_user(
                &s_data.db,
                id,
                inner_content,
                effective_user_branch,
            )
            .await
            {
                Ok(perm) => {
                    s_data
                        .cache
                        .write()
                        .await
                        .upsert_legacy_permission_for_user(id, perm.to_database_resource());
                }
                Err(err) => {
                    eprintln!(
                        "Failed to create paired PermissionResource for UserResource {}: {}",
                        id, err
                    );
                }
            }
        }
    }

    let created_res = DatabaseResource {
        id: Some(id),
        resource_name: Some(resource_name),
        ..db_resource
    };

    let response = if resource_name == ResourceName::SettingResource && !is_super_admin(req) {
        let mut resp_res = created_res.clone();
        redact_sms_secrets_on_resource(&mut resp_res, false);
        HttpResponse::Ok().json(&resp_res)
    } else {
        HttpResponse::Ok().json(&created_res)
    };
    let after_state = created_res.inner_content.clone();

    if resource_name == ResourceName::VehicleResource {
        let change_type = if primary_before_state.is_some() {
            crate::vehicle_history::VehicleChangeType::Update
        } else {
            crate::vehicle_history::VehicleChangeType::Create
        };
        if let Err(err) = crate::vehicle_history::record_vehicle_change(
            &s_data,
            change_type,
            Some(id),
            primary_before_state.as_ref(),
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

    let bill_for_member_number = (resource_name == ResourceName::BillResource).then(|| created_res.clone());
    if !is_uncached_resource(resource_name) {
        let mut cache = s_data.cache.write().await;
        let _ = cache.try_write(resource_name, id, created_res.clone());
    } else if resource_name == ResourceName::UserResource {
        let mut cache = s_data.cache.write().await;
        cache.upsert_user_in_directory(created_res.clone());
    }
    s_data.after_cache_mutated(resource_name, id, Some(&created_res), false);
    if let Some(ref bill_res) = bill_for_member_number {
        let _ = crate::views::ensure_member_number_for_bill(&s_data, bill_res).await;
    }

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
    let started_at = std::time::Instant::now();
    let (resource_name_raw, id_raw) = path.into_inner();
    let (response, resource_label, resource_id, details, policy_denied) =
        read_inner(resource_name_raw, id_raw, s_data, &req).await;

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

    let (policy_outcome, opt_tenant_ctx) = {
        let cache = s_data.cache.read().await;
        let po = crate::permissions::enforce_request_permission_from_cache(
            req,
            &cache,
            crate::permissions::canonical_resource_name(resource_name),
            crate::permissions::action::READ,
            if resource_name == ResourceName::BillResource {
                None
            } else {
                crate::permissions::extract_branch_id_from_req(req)
            },
        );
        let tc = try_resolve_request_tenant_context_from_cache(req, &cache, None);
        (po, tc)
    };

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

    let tenant_ctx = match opt_tenant_ctx {
        Some(tc) => tc,
        None => resolve_request_tenant_context(req, &s_data).await,
    };
    let allow_sms_secrets = is_super_admin(req);

    if resource_name == ResourceName::UserResource {
        if is_legacy && !is_admin(req) {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::Admin, Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::READ),
                Some("Reading UserResource requires Admin or SuperAdmin access."),
            );
            return (
                crate::permissions::forbidden_response(body),
                resource_label,
                resource_id_log,
                Some("Non-admin read UserResource rejected".to_string()),
                false,
            );
        }

        if id.as_deref().is_some_and(|s| s.eq_ignore_ascii_case("all")) {
            let fields = crate::http_cache::parse_fields_param(req);
            let fields_joined = fields.as_ref().map(|f| f.join(",")).unwrap_or_default();
            let qfp = crate::http_cache::query_fingerprint(req);
            let scope_key = format!(
                "{:?}:{}:{}",
                tenant_ctx,
                allow_sms_secrets,
                fields_joined
            );

            let fast_res: Option<(HttpResponse, String)> = {
                let cache = s_data.cache.read().await;
                let user_ver_u64 = cache.user_version();
                if user_ver_u64 > 0 {
                    let ver_str = user_ver_u64.to_string();
                    let etag = crate::http_cache::make_etag(&[
                        &resource_label,
                        &ver_str,
                        &scope_key,
                        &qfp,
                    ]);
                    let cache_control = read_all_cache_control(resource_name);
                    if crate::http_cache::if_none_match_matches(req, &etag) {
                        Some((
                            crate::http_cache::json_response_with_cache_control(
                                req,
                                &etag,
                                cache_control,
                                &serde_json::Value::Null,
                            ),
                            "Read UserResource from cache (304 Not Modified)".to_string(),
                        ))
                    } else {
                        let (key_hash, canonical_key) = build_verified_cache_key(
                            b'U',
                            &resource_label,
                            &tenant_ctx,
                            allow_sms_secrets,
                            &[fields_joined.as_bytes(), qfp.as_bytes()],
                        );
                        let cache_key: ReadAllCacheKey =
                            (cache.instance_id(), resource_name, user_ver_u64, key_hash);
                        if let Some((entry, gz)) =
                            read_all_bytes_cache().get_verified(&cache_key, &canonical_key)
                        {
                            if let Some(b) = entry.bytes {
                                Some((
                                    crate::http_cache::bytes_response_with_cache_control_req(
                                        req,
                                        &etag,
                                        cache_control,
                                        b,
                                        gz.as_ref(),
                                    ),
                                    format!("Read {} UserResource row(s)", entry.count),
                                ))
                            } else {
                                Some((
                                    HttpResponse::NotFound().body(format!(
                                        "No resources found for resource name: {} in database",
                                        resource_label
                                    )),
                                    "No UserResource rows found".to_string(),
                                ))
                            }
                        } else {
                            let derived = cache.derived();
                            let scoped: Vec<&DatabaseResource> = derived
                                .user_directory
                                .users
                                .iter()
                                .map(Arc::as_ref)
                                .filter(|u| {
                                    crate::http_cache::is_non_null_tombstone(u)
                                        && tenant_ctx.allows_resource(u)
                                        && (tenant_ctx.is_super_admin()
                                            || !u
                                                .inner_content
                                                .as_ref()
                                                .is_some_and(user_payload_targets_super_admin))
                                })
                                .collect();
                            let count = scoped.len();
                            if count == 0 {
                                drop(derived);
                                drop(cache);
                                read_all_bytes_cache().insert_verified(
                                    cache_key,
                                    canonical_key,
                                    crate::http_cache::CachedHttpBytes {
                                        etag: etag.clone(),
                                        bytes: None,
                                        count: 0,
                                    },
                                );
                                Some((
                                    HttpResponse::NotFound().body(format!(
                                        "No resources found for resource name: {} in database",
                                        resource_label
                                    )),
                                    "No UserResource rows found".to_string(),
                                ))
                            } else {
                                let bytes = crate::http_cache::with_scratch_buf(|buf| {
                                    if let Some(ref f) = fields {
                                        let projected: Vec<serde_json::Value> = scoped
                                            .iter()
                                            .map(|r| crate::http_cache::project_resource_fields(r, f))
                                            .collect();
                                        let _ = serde_json::to_writer(&mut *buf, &projected);
                                    } else {
                                        let _ = serde_json::to_writer(&mut *buf, &scoped);
                                    }
                                    actix_web::web::Bytes::copy_from_slice(buf)
                                });
                                drop(derived);
                                drop(cache);
                                let (_entry, gz) = read_all_bytes_cache().insert_bytes_verified(
                                    cache_key,
                                    canonical_key,
                                    etag.clone(),
                                    bytes.clone(),
                                    count,
                                );
                                Some((
                                    crate::http_cache::bytes_response_with_cache_control_req(
                                        req,
                                        &etag,
                                        cache_control,
                                        bytes,
                                        gz.as_ref(),
                                    ),
                                    format!("Read {} UserResource row(s)", count),
                                ))
                            }
                        }
                    }
                } else {
                    None
                }
            };
            if let Some((resp, det)) = fast_res {
                return (resp, resource_label, resource_id_log, Some(det), false);
            }
        } else if let Some(parsed_id) = id.as_deref().and_then(|s| s.parse::<i32>().ok()) {
            let fast_single: Option<(HttpResponse, String)> = {
                let cache = s_data.cache.read().await;
                if cache.user_version() > 0 {
                    let derived = cache.derived();
                    match derived.user_directory.by_id.get(&parsed_id) {
                        Some(u)
                            if crate::http_cache::is_non_null_tombstone(u)
                                && tenant_ctx.allows_resource(u)
                                && (tenant_ctx.is_super_admin()
                                    || !u
                                        .inner_content
                                        .as_ref()
                                        .is_some_and(user_payload_targets_super_admin)) =>
                        {
                            Some((
                                HttpResponse::Ok().json(u.as_ref()),
                                format!("Read UserResource {}", parsed_id),
                            ))
                        }
                        _ => Some((
                            HttpResponse::NotFound()
                                .body(format!("Resource not found for id: {}", parsed_id)),
                            format!("UserResource {} not found", parsed_id),
                        )),
                    }
                } else {
                    None
                }
            };
            if let Some((resp, det)) = fast_single {
                return (resp, resource_label, resource_id_log, Some(det), false);
            }
        }

        let (resp, lbl, rid, det) = read_uncached_resource_from_db(
            ResourceName::UserResource,
            id,
            req,
            &s_data,
            &tenant_ctx,
            &resource_label,
            resource_id_log,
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
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::READ),
            Some(&format!("Reading {} requires SuperAdmin access.", label)),
        );
        return (
            crate::permissions::forbidden_response(body),
            resource_label,
            resource_id_log,
            Some(format!("Non-SuperAdmin read {} rejected", label)),
            false,
        );
    }

    if resource_name == ResourceName::PermissionResource {
        if is_legacy && !is_admin(req) {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(req).as_deref(),
                &[Roles::Admin, Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("PermissionResource"),
                Some(crate::permissions::action::READ),
                Some("Reading PermissionResource requires Admin or SuperAdmin access."),
            );
            return (
                crate::permissions::forbidden_response(body),
                resource_label,
                resource_id_log,
                Some("Non-admin read PermissionResource rejected".to_string()),
                false,
            );
        }
        let is_all_req = id.as_deref().is_some_and(|s| s.eq_ignore_ascii_case("all"));
        if is_all_req {
            let fields = crate::http_cache::parse_fields_param(req);
            let fields_joined = fields.as_ref().map(|f| f.join(",")).unwrap_or_default();
            let qfp = crate::http_cache::query_fingerprint(req);
            let scope_key = format!(
                "{:?}:{}:{}",
                tenant_ctx,
                allow_sms_secrets,
                fields_joined
            );
            let cache = s_data.cache.read().await;
            if cache.is_permission_rows_hydrated() {
                let res_ver_u64 = cache.resource_version(resource_name);
                let res_ver = res_ver_u64.to_string();
                let etag = crate::http_cache::make_etag(&[
                    &resource_label,
                    &res_ver,
                    &scope_key,
                    &qfp,
                ]);
                let cache_control = read_all_cache_control(resource_name);
                if crate::http_cache::if_none_match_matches(req, &etag) {
                    return (
                        crate::http_cache::json_response_with_cache_control(
                            req,
                            &etag,
                            cache_control,
                            &serde_json::Value::Null,
                        ),
                        resource_label,
                        resource_id_log,
                        Some("Read PermissionResource cache (304 Not Modified)".to_string()),
                        false,
                    );
                }
                let (key_hash, canonical_key) = build_verified_cache_key(
                    b'P',
                    &resource_label,
                    &tenant_ctx,
                    allow_sms_secrets,
                    &[fields_joined.as_bytes(), qfp.as_bytes()],
                );
                let cache_key: ReadAllCacheKey =
                    (cache.instance_id(), resource_name, res_ver_u64, key_hash);
                if let Some((entry, gz)) =
                    read_all_bytes_cache().get_verified(&cache_key, &canonical_key)
                {
                    if let Some(b) = entry.bytes {
                        return (
                            crate::http_cache::bytes_response_with_cache_control_req(
                                req,
                                &etag,
                                cache_control,
                                b,
                                gz.as_ref(),
                            ),
                            resource_label,
                            resource_id_log,
                            Some(format!("Read {} row(s) from cache", entry.count)),
                            false,
                        );
                    } else {
                        return (
                            HttpResponse::NotFound().body(format!(
                                "No resources found for resource name: {:?} in database",
                                resource_name
                            )),
                            resource_label,
                            resource_id_log,
                            Some("No tenant-scoped PermissionResource rows in cache".to_string()),
                            false,
                        );
                    }
                }
                let mut rows: Vec<&DatabaseResource> = cache
                    .read_all_permission_rows_scoped(&tenant_ctx)
                    .into_iter()
                    .filter(|r| crate::http_cache::is_non_null_tombstone(r))
                    .collect();
                rows.sort_by_key(|r| r.id.unwrap_or(0));
                {
                    let count = rows.len();
                    if count == 0 {
                        drop(cache);
                        read_all_bytes_cache().insert_verified(
                            cache_key,
                            canonical_key,
                            crate::http_cache::CachedHttpBytes {
                                etag: etag.clone(),
                                bytes: None,
                                count: 0,
                            },
                        );
                        return (
                            HttpResponse::NotFound().body(format!(
                                "No resources found for resource name: {:?} in database",
                                resource_name
                            )),
                            resource_label,
                            resource_id_log,
                            Some("No tenant-scoped PermissionResource rows in cache".to_string()),
                            false,
                        );
                    }
                    let bytes = crate::http_cache::with_scratch_buf(|buf| {
                        if let Some(ref f) = fields {
                            let projected: Vec<serde_json::Value> = rows
                                .into_iter()
                                .map(|r| crate::http_cache::project_resource_fields(r, f))
                                .collect();
                            let _ = serde_json::to_writer(&mut *buf, &projected);
                        } else {
                            let _ = serde_json::to_writer(&mut *buf, &rows);
                        }
                        actix_web::web::Bytes::copy_from_slice(buf)
                    });
                    drop(cache);
                    let (_entry, gz) = read_all_bytes_cache().insert_bytes_verified(
                        cache_key,
                        canonical_key,
                        etag.clone(),
                        bytes.clone(),
                        count,
                    );
                    return (
                        crate::http_cache::bytes_response_with_cache_control_req(
                            req,
                            &etag,
                            cache_control,
                            bytes,
                            gz.as_ref(),
                        ),
                        resource_label,
                        resource_id_log,
                        Some(format!("Read {} row(s) from cache", count)),
                        false,
                    );
                }
            }
        } else if let Some(parsed_id) = id.as_deref().and_then(|s| s.parse::<i32>().ok()) {
            let cache = s_data.cache.read().await;
            if cache.is_permission_rows_hydrated() {
                if let Some(res) = cache
                    .read_permission_row_scoped(parsed_id, &tenant_ctx)
                    .filter(|r| crate::http_cache::is_non_null_tombstone(r))
                {
                    let cloned = res.clone();
                    drop(cache);
                    return (
                        HttpResponse::Ok().json(cloned),
                        resource_label,
                        resource_id_log,
                        Some(format!("Read PermissionResource {} from cache", parsed_id)),
                        false,
                    );
                } else {
                    return (
                        HttpResponse::NotFound().body(format!("Resource not found for id: {}", parsed_id)),
                        resource_label,
                        resource_id_log,
                        Some(format!("PermissionResource {} not found", parsed_id)),
                        false,
                    );
                }
            }
        }
        let (resp, lbl, rid, det) = read_uncached_resource_from_db(
            ResourceName::PermissionResource,
            id,
            req,
            &s_data,
            &tenant_ctx,
            &resource_label,
            resource_id_log,
        )
        .await;
        return (resp, lbl, rid, det, false);
    }

    if id.as_deref().is_some_and(|s| s.eq_ignore_ascii_case("all")) {
        let fields = crate::http_cache::parse_fields_param(req);
        let fields_joined = fields.as_ref().map(|f| f.join(",")).unwrap_or_default();
        let qfp = crate::http_cache::query_fingerprint(req);
        let scope_key = format!(
            "{:?}:{}:{}",
            tenant_ctx,
            allow_sms_secrets,
            fields_joined
        );
        {
            let cache = s_data.cache.read().await;
            let bill_branch_filter = if resource_name == ResourceName::BillResource {
                crate::permissions::resolve_effective_bill_read_branch_filter(req, &cache)
            } else {
                None
            };
            let branch_fp = bill_branch_filter
                .as_ref()
                .map(|f| f.cache_fp.as_str())
                .unwrap_or("");
            let scoped_cache_key = format!("{}:{}", scope_key, branch_fp);
            if cache.is_fully_loaded(resource_name) {
                let res_ver_u64 = cache.resource_version(resource_name);
                let res_ver = res_ver_u64.to_string();
                let etag = crate::http_cache::make_etag(&[
                    &resource_label,
                    &res_ver,
                    &scoped_cache_key,
                    &qfp,
                ]);
                let cache_control = read_all_cache_control(resource_name);
                if crate::http_cache::if_none_match_matches(req, &etag) {
                    return (
                        crate::http_cache::json_response_with_cache_control(
                            req,
                            &etag,
                            cache_control,
                            &serde_json::Value::Null,
                        ),
                        resource_label,
                        resource_id_log,
                        Some("Read cache (304 Not Modified)".to_string()),
                        false,
                    );
                }

                let (key_hash, canonical_key) = build_verified_cache_key(
                    b'R',
                    &resource_label,
                    &tenant_ctx,
                    allow_sms_secrets,
                    &[
                        fields_joined.as_bytes(),
                        branch_fp.as_bytes(),
                        qfp.as_bytes(),
                    ],
                );
                let cache_key: ReadAllCacheKey =
                    (cache.instance_id(), resource_name, res_ver_u64, key_hash);
                if let Some((entry, gz)) =
                    read_all_bytes_cache().get_verified(&cache_key, &canonical_key)
                {
                    if let Some(b) = entry.bytes {
                        return (
                            crate::http_cache::bytes_response_with_cache_control_req(
                                req,
                                &etag,
                                cache_control,
                                b,
                                gz.as_ref(),
                            ),
                            resource_label,
                            resource_id_log,
                            Some(format!("Read {} row(s) from cache", entry.count)),
                            false,
                        );
                    } else {
                        return (
                            HttpResponse::NotFound().body(format!(
                                "No resources found for resource name: {:?} in database",
                                resource_name
                            )),
                            resource_label,
                            resource_id_log,
                            Some("No tenant-scoped resources found in cache".to_string()),
                            false,
                        );
                    }
                }

                let scoped_rows_opt: Option<Vec<&DatabaseResource>> = if resource_name
                    == ResourceName::VehicleResource
                    && cache.is_vehicles_index_fresh()
                {
                    cache.cache.get(&resource_name).map(|bucket| {
                        let derived = cache.derived();
                        let vri = &derived.vehicle_read_index;
                        let indices = vri.indices_for_tenant(&tenant_ctx);
                        let mut out = Vec::with_capacity(indices.len());
                        for &idx in indices.iter() {
                            let pv = &vri.vehicles[idx];
                            if let Some(r) = bucket.get(&pv.db_id) {
                                if crate::http_cache::is_non_null_tombstone(r) {
                                    out.push(r);
                                }
                            }
                        }
                        out
                    })
                } else {
                    cache.read_all_scoped(resource_name, &tenant_ctx).ok().map(|mut v| {
                        v.retain(|r| {
                            crate::http_cache::is_non_null_tombstone(r)
                                && bill_branch_filter
                                    .as_ref()
                                    .is_none_or(|f| f.allows_bill_resource(r))
                        });
                        v
                    })
                };

                if let Some(cache_result) = scoped_rows_opt {
                    if !cache_result.is_empty() {
                        let count = cache_result.len();
                        let bytes = crate::http_cache::with_scratch_buf(|buf| {
                            if let Some(ref f) = fields {
                                let projected: Vec<serde_json::Value> = if resource_name
                                    == ResourceName::SettingResource
                                    && !allow_sms_secrets
                                {
                                    cache_result
                                        .into_iter()
                                        .map(|orig| {
                                            let mut r = orig.clone();
                                            redact_sms_secrets_on_resource(&mut r, false);
                                            crate::http_cache::project_resource_fields(&r, f)
                                        })
                                        .collect()
                                } else {
                                    cache_result
                                        .into_iter()
                                        .map(|r| crate::http_cache::project_resource_fields(r, f))
                                        .collect()
                                };
                                let _ = serde_json::to_writer(&mut *buf, &projected);
                            } else if resource_name == ResourceName::SettingResource
                                && !allow_sms_secrets
                            {
                                let mut sanitized: Vec<DatabaseResource> =
                                    cache_result.into_iter().cloned().collect();
                                for r in &mut sanitized {
                                    redact_sms_secrets_on_resource(r, false);
                                }
                                let _ = serde_json::to_writer(&mut *buf, &sanitized);
                            } else {
                                let _ = serde_json::to_writer(&mut *buf, &cache_result);
                            }
                            actix_web::web::Bytes::copy_from_slice(buf)
                        });
                        drop(cache);
                        let (_entry, gz) = read_all_bytes_cache().insert_bytes_verified(
                            cache_key,
                            canonical_key,
                            etag.clone(),
                            bytes.clone(),
                            count,
                        );
                        return (
                            crate::http_cache::bytes_response_with_cache_control_req(
                                req,
                                &etag,
                                cache_control,
                                bytes,
                                gz.as_ref(),
                            ),
                            resource_label,
                            resource_id_log,
                            Some(format!("Read {} row(s) from cache", count)),
                            false,
                        );
                    }
                    // Fully loaded cache already contains all tenants' rows; 0 scoped rows means empty for this tenant.
                    drop(cache);
                    read_all_bytes_cache().insert_verified(
                        cache_key,
                        canonical_key,
                        crate::http_cache::CachedHttpBytes {
                            etag: etag.clone(),
                            bytes: None,
                            count: 0,
                        },
                    );
                    return (
                        HttpResponse::NotFound().body(format!(
                            "No resources found for resource name: {:?} in database",
                            resource_name
                        )),
                        resource_label,
                        resource_id_log,
                        Some("No tenant-scoped resources found in cache".to_string()),
                        false,
                    );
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

        let (mut scoped_rows, res_ver, branch_fp): (Vec<DatabaseResource>, u64, String) = {
            let cache = s_data.cache.read().await;
            let bill_branch_filter = if resource_name == ResourceName::BillResource {
                crate::permissions::resolve_effective_bill_read_branch_filter(req, &cache)
            } else {
                None
            };
            let rows = cache
                .read_all_scoped(resource_name, &tenant_ctx)
                .unwrap_or_default()
                .into_iter()
                .filter(|r| {
                    crate::http_cache::is_non_null_tombstone(r)
                        && bill_branch_filter
                            .as_ref()
                            .is_none_or(|f| f.allows_bill_resource(r))
                })
                .cloned()
                .collect();
            let bfp = bill_branch_filter
                .as_ref()
                .map(|f| f.cache_fp.clone())
                .unwrap_or_default();
            (rows, cache.resource_version(resource_name), bfp)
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
        let ver_str = res_ver.to_string();
        let scoped_cache_key = format!("{}:{}", scope_key, branch_fp);
        let etag = crate::http_cache::make_etag(&[&resource_label, &ver_str, &scoped_cache_key, &qfp]);
        let cache_control = read_all_cache_control(resource_name);
        let response = if let Some(ref f) = fields {
            let projected: Vec<serde_json::Value> = scoped_rows
                .iter()
                .map(|r| crate::http_cache::project_resource_fields(r, f))
                .collect();
            crate::http_cache::json_response_with_cache_control(
                req,
                &etag,
                cache_control,
                &projected,
            )
        } else {
            crate::http_cache::json_response_with_cache_control(
                req,
                &etag,
                cache_control,
                &scoped_rows,
            )
        };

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
            if resource_name == ResourceName::BillResource {
                if let Some(bfilter) =
                    crate::permissions::resolve_effective_bill_read_branch_filter(req, &cache)
                {
                    if !bfilter.allows_bill_resource(resource) {
                        let body = crate::permissions::build_tenant_denied_body(
                            &format!(
                                "Forbidden: bill {} belongs to a branch outside your allowed branches [{}].",
                                parsed_id,
                                bfilter.allowed_ids.join(", ")
                            ),
                            Some("BillResource"),
                            Some(crate::permissions::action::READ),
                            None,
                            bfilter.allowed_ids,
                            false,
                        );
                        return (
                            crate::permissions::forbidden_response(body),
                            resource_label,
                            resource_id_log,
                            Some(format!("Branch-scoped bill read denied for id {}", parsed_id)),
                            false,
                        );
                    }
                }
            }
            let mut id_buf = itoa::Buffer::new();
            let mut ver_buf = itoa::Buffer::new();
            let mut t_buf = itoa::Buffer::new();
            let etag = crate::http_cache::make_etag(&[
                &resource_label,
                id_buf.format(parsed_id),
                ver_buf.format(cache.resource_version(resource_name)),
                t_buf.format(crate::http_cache::tenant_ctx_hash(&tenant_ctx)),
                if allow_sms_secrets { "1" } else { "0" },
            ]);
            if crate::http_cache::if_none_match_matches(req, &etag) {
                return (
                    crate::http_cache::json_response_with_etag(req, &etag, &serde_json::Value::Null),
                    resource_label,
                    resource_id_log,
                    Some(format!("Cache hit for id {} (304 Not Modified)", parsed_id)),
                    false,
                );
            }
            let resp = if resource_name == ResourceName::SettingResource && !allow_sms_secrets {
                let mut cloned = resource.clone();
                redact_sms_secrets_on_resource(&mut cloned, false);
                crate::http_cache::json_response_with_etag(req, &etag, &cloned)
            } else {
                crate::http_cache::json_response_with_etag(req, &etag, resource)
            };
            return (
                resp,
                resource_label,
                resource_id_log,
                Some(format!("Cache hit for id {}", parsed_id)),
                false,
            );
        } else if !is_uncached_resource(resource_name) && cache.is_fully_loaded(resource_name) {
            return (
                HttpResponse::NotFound().body(format!("Resource not found for id: {}", parsed_id)),
                resource_label,
                resource_id_log,
                Some(format!("Resource not found for id {}", parsed_id)),
                false,
            );
        }
    }

    let db_resource = match s_data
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

    if resource_name == ResourceName::BillResource {
        let denied_opt = {
            let cache = s_data.cache.read().await;
            crate::permissions::resolve_effective_bill_read_branch_filter(req, &cache).and_then(
                |bfilter| {
                    (!bfilter.allows_bill_resource(&db_resource)).then(|| {
                        crate::permissions::build_tenant_denied_body(
                            &format!(
                                "Forbidden: bill {} belongs to a branch outside your allowed branches [{}].",
                                parsed_id,
                                bfilter.allowed_ids.join(", ")
                            ),
                            Some("BillResource"),
                            Some(crate::permissions::action::READ),
                            None,
                            bfilter.allowed_ids,
                            false,
                        )
                    })
                },
            )
        };
        if let Some(body) = denied_opt {
            return (
                crate::permissions::forbidden_response(body),
                resource_label,
                resource_id_log,
                Some(format!("Branch-scoped bill read denied for id {}", parsed_id)),
                false,
            );
        }
    }

    let mut response_resource = db_resource.clone();
    redact_sms_secrets_on_resource(&mut response_resource, allow_sms_secrets);
    let response = {
        let mut cache = s_data.cache.write().await;
        if !is_uncached_resource(resource_name) {
            cache.write(resource_name, parsed_id, db_resource);
        }
        let mut id_buf = itoa::Buffer::new();
        let mut ver_buf = itoa::Buffer::new();
        let mut t_buf = itoa::Buffer::new();
        let etag = crate::http_cache::make_etag(&[
            &resource_label,
            id_buf.format(parsed_id),
            ver_buf.format(cache.resource_version(resource_name)),
            t_buf.format(crate::http_cache::tenant_ctx_hash(&tenant_ctx)),
            if allow_sms_secrets { "1" } else { "0" },
        ]);
        crate::http_cache::json_response_with_etag(req, &etag, &response_resource)
    };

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
        let msg = "AuditTrailResource is immutable and cannot be deleted (read/export requires SuperAdmin access).";
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(req).as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("AuditTrailResource"),
            Some(crate::permissions::action::DELETE),
            Some(msg),
        );
        return (
            crate::permissions::forbidden_response(body),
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
            let target_b = narayani_core::extract_sangh_branch_from_resource(existing);
            let body = crate::permissions::build_tenant_denied_body(
                &format!(
                    "Forbidden: cannot delete {} (id {}) because it belongs to another sanghBranch tenant ({}).",
                    crate::permissions::canonical_resource_name(resource_name),
                    id,
                    target_b.as_deref().unwrap_or("unassigned")
                ),
                Some(crate::permissions::canonical_resource_name(resource_name)),
                Some(crate::permissions::action::DELETE),
                target_b,
                Vec::new(),
                true,
            );
            return (
                crate::permissions::forbidden_response(body),
                Some("Cross-tenant delete rejected".to_string()),
                None,
                false,
                false,
            );
        }
    }
    let cached_before = cached_before_res.as_ref().and_then(|r| r.inner_content.clone());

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

    if let Some(denied_body) = policy_outcome.denied_body() {
        let msg = denied_body.message.clone();
        return (
            crate::permissions::forbidden_response(denied_body),
            Some(msg),
            None,
            true,
            false,
        );
    }

    let audit_required = match policy_outcome {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
        crate::permissions::PermissionCheckOutcome::Allowed { audit_required, .. } => {
            audit_required
        }
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if !is_super_admin(req) {
                let body = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(req).as_deref(),
                    &[Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(crate::permissions::canonical_resource_name(resource_name)),
                    Some(crate::permissions::action::DELETE),
                    Some(&format!(
                        "Deleting {} requires SuperAdmin access.",
                        crate::permissions::canonical_resource_name(resource_name)
                    )),
                );
                return (
                    crate::permissions::forbidden_response(body),
                    Some("Non-SuperAdmin delete rejected".to_string()),
                    None,
                    false,
                    false,
                );
            }
            false
        }
    };

    // BE-15: Enforce strict branch scope and creator ownership on BillResource DELETE.
    if resource_name == ResourceName::BillResource {
        let existing_bill_opt = match cached_before_res.clone() {
            Some(r) => Some(r),
            None => s_data
                .db
                .read_resource(ResourceName::BillResource, id)
                .await
                .ok()
                .filter(|r| r.id.is_some()),
        };
        if let Some(existing_bill) = existing_bill_opt {
            let ownership_err = {
                let cache = s_data.cache.read().await;
                let branch_denied = if !is_super_admin(req) {
                    crate::permissions::resolve_effective_bill_branch_filter(req, &cache).and_then(
                        |bfilter| {
                            if !bfilter.allows_bill_resource(&existing_bill) {
                                let target_b = existing_bill
                                    .inner_content
                                    .as_ref()
                                    .and_then(crate::permissions::extract_branch_id_from_value)
                                    .map(|b| b.to_string());
                                let body = crate::permissions::build_tenant_denied_body(
                                    &format!(
                                        "Forbidden: bill {} belongs to a branch outside your allowed branches [{}].",
                                        id,
                                        bfilter.allowed_ids.join(", ")
                                    ),
                                    Some("BillResource"),
                                    Some(crate::permissions::action::DELETE),
                                    target_b,
                                    bfilter.allowed_ids,
                                    false,
                                );
                                Some((
                                    body,
                                    format!("Branch-scoped bill delete denied for id {}", id),
                                ))
                            } else {
                                None
                            }
                        },
                    )
                } else {
                    None
                };
                branch_denied.or_else(|| {
                    let allowed_branches =
                        crate::permissions::resolve_effective_policy_from_cache(req, &cache, None)
                            .map(|e| e.branch_ids)
                            .unwrap_or_default();
                    crate::billing_actions::check_bill_creator_ownership(
                        req,
                        &cache,
                        &existing_bill,
                        crate::permissions::action::DELETE,
                        allowed_branches,
                    )
                    .err()
                    .map(|body| {
                        let msg = body.message.clone();
                        (body, msg)
                    })
                })
            };
            if let Some((denied_body, msg)) = ownership_err {
                return (
                    crate::permissions::forbidden_response(denied_body),
                    Some(msg),
                    cached_before,
                    false,
                    audit_required,
                );
            }
        }
    }

    let before_state = if !is_uncached_resource(resource_name) {
        cached_before
    } else {
        match s_data.db.read_resource(resource_name, id).await {
            Ok(r) if r.id.is_some() => {
                if !tenant_ctx.allows_resource(&r) {
                    let target_b = narayani_core::extract_sangh_branch_from_resource(&r);
                    let body = crate::permissions::build_tenant_denied_body(
                        &format!(
                            "Forbidden: cannot delete {} (id {}) because it belongs to another sanghBranch tenant ({}).",
                            crate::permissions::canonical_resource_name(resource_name),
                            id,
                            target_b.as_deref().unwrap_or("unassigned")
                        ),
                        Some(crate::permissions::canonical_resource_name(resource_name)),
                        Some(crate::permissions::action::DELETE),
                        target_b,
                        Vec::new(),
                        true,
                    );
                    return (
                        crate::permissions::forbidden_response(body),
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

    match s_data
        .db
        .delete_resource_scoped_checked(resource_name, id, &tenant_ctx)
        .await
    {
        Ok(0) => {
            let msg = format!("Resource not found for id: {}", id);
            return (
                HttpResponse::NotFound().body(msg.clone()),
                Some(msg),
                before_state,
                false,
                audit_required,
            );
        }
        Ok(_) => {}
        Err(err) => {
            let msg = format!("Failed to delete resource: {:?}", err);
            return (
                HttpResponse::InternalServerError().body(msg.clone()),
                Some(msg),
                before_state,
                false,
                audit_required,
            );
        }
    }

    let removed_snapshot = {
        let mut cache = s_data.cache.write().await;
        let rem = cache.remove(resource_name, id);
        if resource_name == ResourceName::PermissionResource {
            cache.remove_role_policy_by_id(id);
            cache.remove_user_permission_override_by_id(id);
            cache.sync_permission_row_remove(id);
        }
        rem
    };
    let snap_for_hub = removed_snapshot.or_else(|| {
        before_state.as_ref().map(|inner| DatabaseResource {
            id: Some(id),
            resource_name: Some(resource_name),
            inner_content: Some(inner.clone()),
            external_content: None,
            sangh_branch: None,
        })
    });
    s_data.after_cache_mutated(resource_name, id, snap_for_hub.as_ref(), true);

    if resource_name == ResourceName::FileResource {
        if let Some(stored_name) = before_state
            .as_ref()
            .and_then(|v| v.get("storedName").and_then(serde_json::Value::as_str))
        {
            let cfg = req
                .app_data::<web::Data<narayani_file_upload::FileUploadConfig>>()
                .map(|c| c.get_ref().clone())
                .unwrap_or_else(narayani_file_upload::FileUploadConfig::from_env);
            narayani_file_upload::delete_file_from_disk(&cfg, stored_name).await;
        }
    }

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

const MAX_BATCH_CREATE_ITEMS: usize = 1000;

// TEMPORARY(2h data-ingestion): Allows POST /api/v1/create-batch/{ResourceName}
// for ALL ResourceName variants (including PermissionResource, AuditTrailResource,
// and ArchivedBillResource) to ingest data from the old platform.
// To revert after ingestion: set this to `false` or delete `TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES`
// blocks tagged with `TEMPORARY(2h data-ingestion)`.
pub(crate) const TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES: bool = true;

fn parse_batch_create_payload(
    raw: serde_json::Value,
) -> Result<(Vec<DatabaseResource>, bool, bool), (&'static str, String)> {
    let (raw_items, preserve_receipt_number, skip_vehicle_history) = match raw {
        serde_json::Value::Array(arr) => (arr, false, false),
        serde_json::Value::Object(mut obj) => {
            let preserve = obj
                .remove("preserveReceiptNumber")
                .or_else(|| obj.remove("preserve_receipt_number"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let skip_hist = obj
                .remove("skipVehicleHistory")
                .or_else(|| obj.remove("skip_vehicle_history"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let items = match obj.remove("items") {
                Some(serde_json::Value::Array(arr)) => arr,
                _ => {
                    return Err((
                        "INVALID_BATCH_PAYLOAD",
                        "Request body must be a JSON array or an object with an 'items' array"
                            .to_string(),
                    ));
                }
            };
            (items, preserve, skip_hist)
        }
        _ => {
            return Err((
                "INVALID_BATCH_PAYLOAD",
                "Request body must be a JSON array or an object with an 'items' array".to_string(),
            ));
        }
    };

    let mut resources = Vec::with_capacity(raw_items.len());
    for (idx, elem) in raw_items.into_iter().enumerate() {
        let serde_json::Value::Object(mut obj) = elem else {
            return Err((
                "INVALID_BATCH_ITEM",
                format!("Batch item at index {idx} must be a JSON object"),
            ));
        };
        let is_wrapped = obj.contains_key("inner_content")
            || obj.contains_key("innerContent")
            || obj.contains_key("external_content")
            || obj.contains_key("externalContent");
        let parsed = if is_wrapped {
            let inner_content = obj
                .remove("inner_content")
                .or_else(|| obj.remove("innerContent"));
            let Some(ref inner_val) = inner_content else {
                return Err((
                    "INVALID_BATCH_ITEM",
                    format!("Batch item at index {idx} is missing non-null inner_content object"),
                ));
            };
            if !inner_val.is_object() {
                return Err((
                    "INVALID_BATCH_ITEM",
                    format!("Batch item at index {idx} must have a JSON object inner_content"),
                ));
            }
            let external_content = obj
                .remove("external_content")
                .or_else(|| obj.remove("externalContent"))
                .filter(|v| !v.is_null());
            let sangh_branch = obj
                .remove("sanghBranch")
                .or_else(|| obj.remove("sangh_branch"))
                .or_else(|| obj.remove("SanghBranch"))
                .and_then(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string));
            DatabaseResource {
                id: None,
                resource_name: None,
                inner_content,
                external_content,
                sangh_branch,
            }
        } else {
            if obj.is_empty() {
                return Err((
                    "INVALID_BATCH_ITEM",
                    format!("Batch item at index {idx} cannot be an empty JSON object"),
                ));
            }
            let sangh_branch = obj
                .get("sanghBranch")
                .or_else(|| obj.get("sangh_branch"))
                .or_else(|| obj.get("SanghBranch"))
                .and_then(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string));
            DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::Value::Object(obj)),
                external_content: None,
                sangh_branch,
            }
        };
        resources.push(parsed);
    }

    Ok((resources, preserve_receipt_number, skip_vehicle_history))
}

fn extract_vehicle_batch_id(inner: &serde_json::Value) -> Option<String> {
    narayani_core::extract_string_or_int(inner.get("tqmsVehicleId"))
        .or_else(|| narayani_core::extract_string_or_int(inner.get("VehicleId")))
        .or_else(|| narayani_core::extract_string_or_int(inner.get("vehicleId")))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn prepare_vehicle_batch_upsert_resource(
    existing: &DatabaseResource,
    mut incoming: DatabaseResource,
) -> DatabaseResource {
    let existing_id = existing.id;
    incoming.id = existing_id;
    incoming.resource_name = Some(ResourceName::VehicleResource);
    if incoming.sangh_branch.is_none() {
        incoming.sangh_branch = existing.sangh_branch.clone();
    }
    if incoming.external_content.is_none() {
        incoming.external_content = existing.external_content.clone();
    }

    let ex_inner = existing
        .inner_content
        .as_ref()
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let mut next_inner = incoming
        .inner_content
        .unwrap_or_else(|| serde_json::json!({}));

    let immutable_uid =
        crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(existing, None);
    let current_ver = crate::vehicle_reconciliation::extract_vehicle_version(&ex_inner);

    let has_explicit_op = next_inner
        .get("operationalMetadata")
        .is_some_and(serde_json::Value::is_object);
    let has_legacy_meta = next_inner
        .get("metadata")
        .is_some_and(serde_json::Value::is_object);
    let has_legacy_bl = next_inner.get("isBlacklisted").is_some();
    let existing_op = crate::vehicle_reconciliation::extract_operational_metadata(&ex_inner);
    let final_op = if has_explicit_op || has_legacy_meta || has_legacy_bl {
        crate::vehicle_reconciliation::extract_operational_metadata(&next_inner)
    } else {
        existing_op
    };

    if let Some(map) = next_inner.as_object_mut() {
        map.insert(
            "vehicleUid".to_string(),
            serde_json::Value::String(immutable_uid),
        );
        for preserve_key in [
            "confirmedProfile",
            "tqmsSnapshot",
            "tqmsSnapshotSyncedAt",
            "reconciliationState",
            "mergedIntoId",
            "mergedIntoUid",
            "mergedAt",
            "status",
        ] {
            if !map.contains_key(preserve_key) {
                if let Some(prev_val) = ex_inner.get(preserve_key) {
                    map.insert(preserve_key.to_string(), prev_val.clone());
                }
            }
        }
        map.insert(
            "version".to_string(),
            serde_json::Value::Number((current_ver + 1).into()),
        );
    }
    crate::vehicle_reconciliation::sync_operational_metadata_mirrors(&mut next_inner, &final_op);
    incoming.inner_content = Some(next_inner);
    incoming
}

fn prepare_vehicle_batch_create_resource(mut incoming: DatabaseResource) -> DatabaseResource {
    incoming.resource_name = Some(ResourceName::VehicleResource);
    let uid = crate::vehicle_reconciliation::extract_or_derive_vehicle_uid(&incoming, None);
    let inner_val = incoming
        .inner_content
        .get_or_insert_with(|| serde_json::json!({}));
    if let Some(map) = inner_val.as_object_mut() {
        if !map
            .get("vehicleUid")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
        {
            map.insert("vehicleUid".to_string(), serde_json::Value::String(uid));
        }
        let ver = crate::vehicle_reconciliation::extract_vehicle_version(
            &serde_json::Value::Object(map.clone()),
        )
        .max(1);
        map.entry("version".to_string())
            .or_insert_with(|| serde_json::Value::Number(ver.into()));
    }
    incoming
}

fn bill_has_creator_fields(inner: &serde_json::Value) -> bool {
    inner.get("createdBy").is_some_and(|v| !v.is_null())
        || inner.get("createdByUserId").is_some_and(|v| !v.is_null())
        || inner.get("createdByEmail").is_some_and(|v| !v.is_null())
}

/// Bulk-creates up to 1,000 resources in a single PostgreSQL `UNNEST` insert and a single cache write lock.
pub async fn write_batch(
    path: web::Path<ResourceName>,
    payload: web::Payload,
    req: actix_web::HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let resource_name = path.into_inner();
    let resource_label = resource_name.to_string();

    if !is_admin(&req) && !is_super_admin(&req) {
        let body = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(&req).as_deref(),
            &[Roles::Admin, Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some(crate::permissions::canonical_resource_name(resource_name)),
            Some(crate::permissions::action::CREATE),
            Some("Batch creation requires Admin or SuperAdmin role."),
        );
        return crate::permissions::forbidden_response(body);
    }

    // TEMPORARY(2h data-ingestion): Skip restricted-resource blocks while migrating all tables.
    if !TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES {
        if resource_name == ResourceName::AuditTrailResource {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[],
                Some(format!("{} {}", req.method(), req.path())),
                Some(crate::permissions::canonical_resource_name(resource_name)),
                Some(crate::permissions::action::CREATE),
                Some("AuditTrailResource entries are append-only and managed internally by the server."),
            );
            return crate::permissions::forbidden_response(body);
        }

        if matches!(
            resource_name,
            ResourceName::PermissionResource | ResourceName::ArchivedBillResource
        ) {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "error": "UNSUPPORTED_BATCH_RESOURCE",
                "message": format!("{} does not support batch creation", resource_label),
            }));
        }
    }

    let skip_temp_perm_check = TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES
        && matches!(
            resource_name,
            ResourceName::PermissionResource
                | ResourceName::AuditTrailResource
                | ResourceName::ArchivedBillResource
        );

    if !early_auth_shortcircuit_disabled() && !skip_temp_perm_check {
        let req_branch = crate::permissions::extract_branch_id_from_req(&req);
        let outcome = crate::permissions::enforce_request_permission(
            &req,
            &s_data,
            crate::permissions::canonical_resource_name(resource_name),
            crate::permissions::action::CREATE,
            req_branch,
        )
        .await;
        if let Some(denied_body) = outcome.denied_body() {
            if denied_body.code != "BRANCH_NOT_ALLOWED" {
                return crate::permissions::forbidden_response(denied_body);
            }
        }
    }

    let raw_body: serde_json::Value =
        match read_json_payload_presized(&req, payload, 16 * 1024 * 1024).await {
            Ok(v) => v,
            Err(resp) => return resp,
        };

    let (mut items, preserve_receipt_number, skip_vehicle_history) =
        match parse_batch_create_payload(raw_body) {
            Ok(parsed) => parsed,
            Err((code, message)) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "success": false,
                    "error": code,
                    "message": message,
                }));
            }
        };

    if items.is_empty() {
        return HttpResponse::Ok().json(serde_json::json!({
            "success": true,
            "resourceName": resource_label,
            "count": 0,
            "ids": Vec::<i32>::new(),
        }));
    }

    if items.len() > MAX_BATCH_CREATE_ITEMS {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "error": "BATCH_TOO_LARGE",
            "message": format!(
                "Batch size {} exceeds maximum of {}",
                items.len(),
                MAX_BATCH_CREATE_ITEMS
            ),
        }));
    }

    let first_branch_id = items
        .first()
        .and_then(|r| r.inner_content.as_ref())
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| crate::permissions::extract_branch_id_from_req(&req));

    // TEMPORARY(2h data-ingestion): Allow Admin/SuperAdmin batch ingestion for special resources
    // without requiring synthetic AuditTrailResource:CREATE / ArchivedBillResource:CREATE policy rules.
    let skip_temp_perm_check = TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES
        && matches!(
            resource_name,
            ResourceName::PermissionResource
                | ResourceName::AuditTrailResource
                | ResourceName::ArchivedBillResource
        );
    if !skip_temp_perm_check {
        let policy_outcome = crate::permissions::enforce_request_permission(
            &req,
            &s_data,
            crate::permissions::canonical_resource_name(resource_name),
            crate::permissions::action::CREATE,
            first_branch_id,
        )
        .await;
        if let Some(denied_body) = policy_outcome.denied_body() {
            return crate::permissions::forbidden_response(denied_body);
        }
    }

    let tenant_ctx = resolve_request_tenant_context(&req, &s_data).await;
    for item in &mut items {
        item.resource_name = Some(resource_name);
        if let Err(msg) = tenant_ctx.enforce_write_on_resource(item) {
            let req_b = narayani_core::extract_sangh_branch_from_resource(item);
            let denied = crate::permissions::build_tenant_denied_body(
                &msg,
                Some(crate::permissions::canonical_resource_name(resource_name)),
                Some(crate::permissions::action::CREATE),
                req_b,
                Vec::new(),
                false,
            );
            return crate::permissions::forbidden_response(denied);
        }
        if resource_name == ResourceName::UserResource
            && !tenant_ctx.is_super_admin()
            && item
                .inner_content
                .as_ref()
                .is_some_and(user_payload_targets_super_admin)
        {
            let body = crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::CREATE),
                Some("Only SuperAdmin can create a SuperAdmin user."),
            );
            return crate::permissions::forbidden_response(body);
        }
        if resource_name == ResourceName::SettingResource
            && item
                .inner_content
                .as_ref()
                .is_some_and(narayani_core::setting_has_explicit_empty_sangh_code)
        {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "error": "VALIDATION_ERROR",
                "message": "SettingResource 'sanghCode' cannot be null or empty",
            }));
        }
    }

    let actor_email = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    let result_ids: Vec<i32> = if resource_name == ResourceName::VehicleResource {
        // Ensure VehicleResource cache is populated once so O(1) lookup can split updates vs inserts
        if !s_data
            .cache
            .read()
            .await
            .is_fully_loaded(ResourceName::VehicleResource)
        {
            if let Ok(db_vehicles) = s_data
                .db
                .read_all_resource(ResourceName::VehicleResource)
                .await
            {
                let mut cache = s_data.cache.write().await;
                for v in db_vehicles {
                    if let Some(vid) = v.id {
                        cache.write(ResourceName::VehicleResource, vid, v);
                    }
                }
                cache.mark_fully_loaded(ResourceName::VehicleResource);
            }
        }

        enum SlotAction {
            UpdateExisting(usize),
            CreateNew(usize),
        }

        let mut updates: Vec<(i32, DatabaseResource)> = Vec::new();
        let mut new_items: Vec<DatabaseResource> = Vec::new();
        let mut slot_actions: Vec<SlotAction> = Vec::with_capacity(items.len());
        let mut batch_eid_to_upd_idx: std::collections::HashMap<i32, usize> =
            std::collections::HashMap::new();
        let mut batch_vid_to_new_idx: std::collections::HashMap<(String, String), usize> =
            std::collections::HashMap::new();

        {
            let cache = s_data.cache.read().await;
            let scoped_vehicles = cache
                .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
                .unwrap_or_default();
            for item in items.into_iter() {
                let b_slug = narayani_core::extract_sangh_branch_from_resource(&item)
                    .map(|b| narayani_core::normalize_tenant_slug(&b))
                    .unwrap_or_default();
                let vid_opt = item
                    .inner_content
                    .as_ref()
                    .and_then(extract_vehicle_batch_id);
                let existing_res = vid_opt.as_deref().and_then(|vid| {
                    cache
                        .find_vehicle_indexed(Some(&b_slug), Some(vid), None)
                        .filter(|r| {
                            crate::http_cache::is_non_null_tombstone(r)
                                && !r
                                    .inner_content
                                    .as_ref()
                                    .is_some_and(crate::vehicle_reconciliation::is_merged_vehicle)
                        })
                        .or_else(|| {
                            scoped_vehicles
                                .iter()
                                .copied()
                                .find(|r| {
                                    if !crate::http_cache::is_non_null_tombstone(r) {
                                        return false;
                                    }
                                    let Some(inner) = r.inner_content.as_ref() else {
                                        return false;
                                    };
                                    if crate::vehicle_reconciliation::is_merged_vehicle(inner) {
                                        return false;
                                    }
                                    let r_slug =
                                        narayani_core::extract_sangh_branch_from_resource(r)
                                            .map(|b| narayani_core::normalize_tenant_slug(&b))
                                            .unwrap_or_default();
                                    let branch_ok = b_slug.is_empty()
                                        || r_slug.is_empty()
                                        || r_slug == b_slug
                                        || r.sangh_branch
                                            .as_deref()
                                            .is_some_and(|sb| {
                                                narayani_core::sangh_branch_list_matches(
                                                    sb, &b_slug,
                                                )
                                            });
                                    branch_ok
                                        && extract_vehicle_batch_id(inner).as_deref() == Some(vid)
                                })
                        })
                });

                if let Some(existing) = existing_res {
                    if let Some(eid) = existing.id {
                        let upd = prepare_vehicle_batch_upsert_resource(existing, item);
                        if let Some(&prev_uidx) = batch_eid_to_upd_idx.get(&eid) {
                            updates[prev_uidx] = (eid, upd);
                            slot_actions.push(SlotAction::UpdateExisting(prev_uidx));
                        } else {
                            let uidx = updates.len();
                            batch_eid_to_upd_idx.insert(eid, uidx);
                            updates.push((eid, upd));
                            slot_actions.push(SlotAction::UpdateExisting(uidx));
                        }
                        continue;
                    }
                }

                let prepared_new = prepare_vehicle_batch_create_resource(item);
                if let Some(vid) = vid_opt {
                    let key = (b_slug, vid);
                    if let Some(&prev_new_idx) = batch_vid_to_new_idx.get(&key) {
                        new_items[prev_new_idx] = prepared_new;
                        slot_actions.push(SlotAction::CreateNew(prev_new_idx));
                    } else {
                        let nidx = new_items.len();
                        batch_vid_to_new_idx.insert(key, nidx);
                        new_items.push(prepared_new);
                        slot_actions.push(SlotAction::CreateNew(nidx));
                    }
                } else {
                    let nidx = new_items.len();
                    new_items.push(prepared_new);
                    slot_actions.push(SlotAction::CreateNew(nidx));
                }
            }
        }

        if !updates.is_empty() {
            match s_data
                .db
                .update_resources_batch(ResourceName::VehicleResource, &updates)
                .await
            {
                Ok((_, errs)) if !errs.is_empty() => {
                    let msg = errs
                        .into_iter()
                        .map(|(eid, e)| format!("id {eid}: {e}"))
                        .collect::<Vec<_>>()
                        .join("; ");
                    return HttpResponse::InternalServerError().json(serde_json::json!({
                        "success": false,
                        "error": "DB_BATCH_UPDATE_ERROR",
                        "message": msg,
                    }));
                }
                Ok(_) => {}
                Err(err) => {
                    return HttpResponse::InternalServerError().json(serde_json::json!({
                        "success": false,
                        "error": "DB_BATCH_UPDATE_ERROR",
                        "message": err.to_string(),
                    }));
                }
            }
        }

        let created_ids = if !new_items.is_empty() {
            match s_data
                .db
                .create_resources_batch(ResourceName::VehicleResource, &new_items)
                .await
            {
                Ok((ids, errs)) if errs.is_empty() && ids.len() == new_items.len() => ids,
                Ok((_, errs)) => {
                    return HttpResponse::InternalServerError().json(serde_json::json!({
                        "success": false,
                        "error": "DB_BATCH_CREATE_ERROR",
                        "message": errs.join("; "),
                    }));
                }
                Err(err) => {
                    return HttpResponse::InternalServerError().json(serde_json::json!({
                        "success": false,
                        "error": "DB_BATCH_CREATE_ERROR",
                        "message": err.to_string(),
                    }));
                }
            }
        } else {
            Vec::new()
        };

        let mut hist_to_create: Vec<DatabaseResource> = if !skip_vehicle_history {
            Vec::with_capacity(new_items.len())
        } else {
            Vec::new()
        };
        let mut stored_new_vehicles: Vec<(i32, DatabaseResource)> =
            Vec::with_capacity(new_items.len());

        {
            let mut cache = s_data.cache.write().await;
            for (eid, upd) in &updates {
                cache.write(ResourceName::VehicleResource, *eid, upd.clone());
            }
            for (nidx, item) in new_items.iter().enumerate() {
                let nid = created_ids[nidx];
                let mut stored = item.clone();
                stored.id = Some(nid);
                cache.write(ResourceName::VehicleResource, nid, stored.clone());
                stored_new_vehicles.push((nid, stored.clone()));
                if !skip_vehicle_history {
                    let uid = stored
                        .inner_content
                        .as_ref()
                        .and_then(|v| v.get("vehicleUid").and_then(serde_json::Value::as_str))
                        .map(str::to_string)
                        .unwrap_or_else(crate::vehicle_history::generate_vehicle_uid);
                    let mut chain = crate::vehicle_history::VehicleHistoryChain::new(uid);
                    chain.prepend_node(
                        crate::vehicle_history::VehicleChangeType::Create,
                        Some(nid),
                        None,
                        stored.inner_content.as_ref(),
                        actor_email.clone(),
                        None,
                    );
                    hist_to_create.push(DatabaseResource {
                        id: None,
                        resource_name: Some(ResourceName::VehicleHistoryResource),
                        inner_content: Some(chain.to_json_value()),
                        external_content: None,
                        sangh_branch: stored.sangh_branch.clone(),
                    });
                }
            }
            cache.ensure_reports_fresh();
        }

        for (eid, upd) in &updates {
            s_data.after_cache_mutated(ResourceName::VehicleResource, *eid, Some(upd), false);
        }
        for (nid, stored) in &stored_new_vehicles {
            s_data.after_cache_mutated(ResourceName::VehicleResource, *nid, Some(stored), false);
        }

        if !hist_to_create.is_empty() {
            if let Ok((hids, errs)) = s_data
                .db
                .create_resources_batch(ResourceName::VehicleHistoryResource, &hist_to_create)
                .await
            {
                if errs.is_empty() && hids.len() == hist_to_create.len() {
                    let mut stored_hists: Vec<(i32, DatabaseResource)> =
                        Vec::with_capacity(hist_to_create.len());
                    {
                        let mut cache = s_data.cache.write().await;
                        for (idx, mut hres) in hist_to_create.into_iter().enumerate() {
                            let hid = hids[idx];
                            hres.id = Some(hid);
                            cache.write(ResourceName::VehicleHistoryResource, hid, hres.clone());
                            stored_hists.push((hid, hres));
                        }
                        cache.ensure_reports_fresh();
                    }
                    for (hid, hres) in &stored_hists {
                        s_data.after_cache_mutated(
                            ResourceName::VehicleHistoryResource,
                            *hid,
                            Some(hres),
                            false,
                        );
                    }
                }
            }
        }

        slot_actions
            .into_iter()
            .map(|act| match act {
                SlotAction::UpdateExisting(uidx) => updates[uidx].0,
                SlotAction::CreateNew(nidx) => created_ids[nidx],
            })
            .collect()
    } else if resource_name == ResourceName::BillResource {
        for item in &mut items {
            let needs_creator = !preserve_receipt_number
                || item
                    .inner_content
                    .as_ref()
                    .is_some_and(|inner| !bill_has_creator_fields(inner));
            if needs_creator {
                crate::billing_actions::stamp_bill_creator_from_request(&req, &s_data, item).await;
            }
            if !preserve_receipt_number {
                let _ = crate::billing_actions::assign_server_bill_receipt_number(&s_data, item)
                    .await;
            }
        }

        let created_ids = match s_data
            .db
            .create_resources_batch(ResourceName::BillResource, &items)
            .await
        {
            Ok((ids, errs)) if errs.is_empty() && ids.len() == items.len() => ids,
            Ok((_, errs)) => {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "error": "DB_BATCH_CREATE_ERROR",
                    "message": errs.join("; "),
                }));
            }
            Err(err) => {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "error": "DB_BATCH_CREATE_ERROR",
                    "message": err.to_string(),
                }));
            }
        };

        let mut stored_bills: Vec<(i32, DatabaseResource)> = Vec::with_capacity(items.len());
        {
            let mut cache = s_data.cache.write().await;
            for (idx, mut item) in items.into_iter().enumerate() {
                let bid = created_ids[idx];
                item.id = Some(bid);
                if preserve_receipt_number {
                    if let Some(ref b_inner) = item.inner_content {
                        let tenant_slug =
                            crate::billing_actions::normalize_bill_counter_tenant_slug(&item);
                        let (b_code, b_branch_match) =
                            crate::billing_actions::resolve_bill_branch_code_from_cache(
                                &cache,
                                &tenant_slug,
                                b_inner,
                            );
                        if !b_code.is_empty() {
                            let b_entity =
                                crate::billing_actions::resolve_bill_billing_entity_id_from_cache(
                                    &cache,
                                    &tenant_slug,
                                    b_inner,
                                    b_branch_match.as_ref(),
                                );
                            let raw_rcp = b_inner
                                .get("receiptNumber")
                                .or_else(|| b_inner.get("billNumber"))
                                .and_then(serde_json::Value::as_str)
                                .unwrap_or("");
                            if let Some(seq) = crate::billing_actions::parse_receipt_seq_for_branch(
                                raw_rcp,
                                &b_code,
                            ) {
                                let b_fy = b_inner
                                    .get("fiscalYear")
                                    .or_else(|| b_inner.get("fiscalYearId"))
                                    .and_then(serde_json::Value::as_str)
                                    .map(|s| narayani_date::canonical_fiscal_year_short(s.trim()))
                                    .unwrap_or_default();
                                cache.record_bill_receipt_sequence(
                                    &tenant_slug,
                                    &b_code,
                                    &b_entity,
                                    &b_fy,
                                    seq,
                                );
                            }
                        }
                    }
                }
                let _ = cache.try_write(ResourceName::BillResource, bid, item.clone());
                stored_bills.push((bid, item));
            }
            cache.ensure_reports_fresh();
        }
        for (bid, stored) in &stored_bills {
            s_data.after_cache_mutated(ResourceName::BillResource, *bid, Some(stored), false);
            let _ = crate::views::ensure_member_number_for_bill(&s_data, stored).await;
        }
        created_ids
    } else {
        if resource_name == ResourceName::BranchResource {
            for item in &items {
                if let Some(ref inner) = item.inner_content.as_ref().filter(|v| !v.is_null()) {
                    if let Err(msg) = narayani_core::validate_branch_resource_payload(inner) {
                        return HttpResponse::BadRequest().json(serde_json::json!({
                            "success": false,
                            "error": "VALIDATION_ERROR",
                            "message": msg,
                        }));
                    }
                }
            }
        }

        // BE-29: Batch tenant-scoped uniqueness checks for UserResource email & VehicleCategoryResource name
        if resource_name == ResourceName::UserResource {
            let _ = crate::views::ensure_user_directory_loaded(&s_data).await;
            let mut seen = std::collections::HashSet::<(String, String)>::new();
            let cache = s_data.cache.read().await;
            for item in &items {
                if let Some(conflict) = cache.find_user_email_conflict(item, None) {
                    return HttpResponse::Conflict().json(serde_json::json!({
                        "success": false,
                        "error": "CONFLICT",
                        "message": conflict.to_string(),
                        "existingId": conflict.existing_id,
                        "email": conflict.email,
                    }));
                }
                if let Some(email) = item
                    .inner_content
                    .as_ref()
                    .and_then(|ic| ic.get("email").and_then(serde_json::Value::as_str))
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                {
                    let tenant = narayani_core::extract_sangh_branch_from_resource(item)
                        .map(|s| s.trim().to_ascii_lowercase())
                        .unwrap_or_default();
                    if !seen.insert((tenant, email.clone())) {
                        return HttpResponse::Conflict().json(serde_json::json!({
                            "success": false,
                            "error": "CONFLICT",
                            "message": format!("Duplicate email '{}' within batch for tenant", email),
                            "email": email,
                        }));
                    }
                }
            }
        }
        if resource_name == ResourceName::VehicleCategoryResource {
            crate::views::ensure_cache_buckets_loaded(
                &s_data,
                &[ResourceName::VehicleCategoryResource],
            )
            .await;
            let mut seen = std::collections::HashSet::<(String, String)>::new();
            let cache = s_data.cache.read().await;
            for item in &items {
                if let Some(conflict) = cache.find_vehicle_category_name_conflict(item, None) {
                    return HttpResponse::Conflict().json(serde_json::json!({
                        "success": false,
                        "error": "CONFLICT",
                        "message": conflict.to_string(),
                        "existingId": conflict.existing_id,
                        "matchedName": conflict.name,
                    }));
                }
                if let Some(name) = item
                    .inner_content
                    .as_ref()
                    .and_then(narayani_core::extract_vehicle_category_name)
                {
                    let tenant = narayani_core::extract_sangh_branch_from_resource(item)
                        .map(|s| s.trim().to_ascii_lowercase())
                        .unwrap_or_default();
                    let name_lower = name.trim().to_ascii_lowercase();
                    if !seen.insert((tenant, name_lower)) {
                        return HttpResponse::Conflict().json(serde_json::json!({
                            "success": false,
                            "error": "CONFLICT",
                            "message": format!("Duplicate vehicle category name '{}' within batch for tenant", name),
                            "matchedName": name,
                        }));
                    }
                }
            }
        }

        let created_ids = match s_data.db.create_resources_batch(resource_name, &items).await {
            Ok((ids, errs)) if errs.is_empty() && ids.len() == items.len() => ids,
            Ok((_, errs)) => {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "error": "DB_BATCH_CREATE_ERROR",
                    "message": errs.join("; "),
                }));
            }
            Err(err) => {
                let status_resp = if err.is_invalid_input() {
                    HttpResponse::BadRequest().json(serde_json::json!({
                        "success": false,
                        "error": "VALIDATION_ERROR",
                        "message": err.to_string(),
                    }))
                } else if err.is_conflict() {
                    HttpResponse::Conflict().json(serde_json::json!({
                        "success": false,
                        "error": "CONFLICT",
                        "message": err.to_string(),
                    }))
                } else {
                    HttpResponse::InternalServerError().json(serde_json::json!({
                        "success": false,
                        "error": "DB_BATCH_CREATE_ERROR",
                        "message": err.to_string(),
                    }))
                };
                return status_resp;
            }
        };

        let mut stored_generic: Vec<(i32, DatabaseResource)> = Vec::with_capacity(items.len());
        if !is_uncached_resource(resource_name) {
            let mut cache = s_data.cache.write().await;
            for (idx, mut item) in items.into_iter().enumerate() {
                let rid = created_ids[idx];
                item.id = Some(rid);
                let _ = cache.try_write(resource_name, rid, item.clone());
                stored_generic.push((rid, item));
            }
            cache.ensure_reports_fresh();
        } else if resource_name == ResourceName::UserResource {
            let mut cache = s_data.cache.write().await;
            for (idx, mut item) in items.into_iter().enumerate() {
                let rid = created_ids[idx];
                item.id = Some(rid);
                cache.upsert_user_in_directory(item.clone());
                stored_generic.push((rid, item));
            }
        } else if TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES
            && resource_name == ResourceName::PermissionResource
        {
            // TEMPORARY(2h data-ingestion): Keep batch-ingested PermissionResource rows live in cache.
            let mut cache = s_data.cache.write().await;
            for (idx, mut item) in items.into_iter().enumerate() {
                let rid = created_ids[idx];
                item.id = Some(rid);
                cache.write(ResourceName::PermissionResource, rid, item.clone());
                cache.sync_permission_row_upsert(rid, item.clone());
                stored_generic.push((rid, item));
            }
        }
        for (rid, stored) in &stored_generic {
            s_data.after_cache_mutated(resource_name, *rid, Some(stored), false);
        }
        created_ids
    };

    crate::log::record_http_action_async(
        Some(&req),
        crate::log::ResourceActionKind::Create,
        Some(resource_label.clone()),
        None,
        200,
        started_at,
        Some(format!("Batch created {} {} items", result_ids.len(), resource_label)),
        None,
    );

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "resourceName": resource_label,
        "count": result_ids.len(),
        "ids": result_ids,
    }))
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
            allowed_routes: None,
            branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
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
        let req = make_req_with_role(Some(crate::roles::Roles::Admin));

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
                allowed_routes: None,
                branch_id: None,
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

        // Tenant Admin (unassigned branch OR assigned to any branch) can create in own tenant
        for branch_id in [None, Some("2"), Some("13")] {
            let req = make_req_with_role_and_branch(
                Some(crate::roles::Roles::Admin),
                Some("Loadboard sthaniya"),
            );
            req.extensions_mut()
                .get_mut::<crate::auth::Claims>()
                .unwrap()
                .branch_id = branch_id.map(str::to_string);
            let resp = write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                req,
                s_data.clone(),
            )
            .await;
            assert_eq!(
                resp.status(),
                actix_web::http::StatusCode::OK,
                "Admin with branch_id={branch_id:?} should create own-tenant rule"
            );
        }

        // Tenant Admin omitting branch gets their own tenant stamped automatically
        let omitted_resp = write(
            web::Path::from(ResourceName::BillingRuleResource),
            web::Json(sample_billing_rule_payload(None)),
            make_req_with_role_and_branch(
                Some(crate::roles::Roles::Admin),
                Some("Loadboard sthaniya"),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(omitted_resp.status(), actix_web::http::StatusCode::OK);

        // Tenant Admin cannot create in another tenant
        let cross_resp = write(
            web::Path::from(ResourceName::BillingRuleResource),
            web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
            make_req_with_role_and_branch(
                Some(crate::roles::Roles::Admin),
                Some("Loadboard sthaniya"),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(cross_resp.status(), actix_web::http::StatusCode::FORBIDDEN);

        // SuperAdmin can create in any tenant
        for branch in ["Loadboard sthaniya", "Lumbini-sangh"] {
            let super_resp = write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some(branch))),
                make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
                s_data.clone(),
            )
            .await;
            assert_eq!(super_resp.status(), actix_web::http::StatusCode::OK);
        }

        let guard = db_state.lock().await;
        let rows = guard.tables.get("billingruleresource").unwrap();
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[3].sangh_branch.as_deref(), Some("Loadboard sthaniya"));
        assert_eq!(rows[4].sangh_branch.as_deref(), Some("Loadboard sthaniya"));
        assert_eq!(rows[5].sangh_branch.as_deref(), Some("Lumbini-sangh"));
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
                    "resourceType": "BILLING_RULE",
                    "sthaniyaBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(13),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "amount": 1500,
                    "status": "ACTIVE",
                    "fiscalYear": "2083/84",
                    "resourceType": "BILLING_RULE",
                    "sthaniyaBranch": "Lumbini-sangh"
                })),
                external_content: None,
                sangh_branch: Some("Lumbini-sangh".to_string()),
            },
        );
        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        for role in [
            None,
            Some(crate::roles::Roles::User),
            Some(crate::roles::Roles::Operator),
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

        // Branch-assigned Tenant A Admin can update Tenant A rule (id=12)
        let admin_a_req = make_req_with_role_and_branch(
            Some(crate::roles::Roles::Admin),
            Some("Loadboard sthaniya"),
        );
        admin_a_req
            .extensions_mut()
            .get_mut::<crate::auth::Claims>()
            .unwrap()
            .branch_id = Some("5".to_string());
        let admin_a_resp = update(
            web::Path::from((ResourceName::BillingRuleResource, 12)),
            web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
            admin_a_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_a_resp.status(), actix_web::http::StatusCode::OK);

        // Cold-cache cross-tenant hijack check: Tenant A Admin cannot update Tenant B rule (id=13),
        // even when payload claims Tenant A.
        let cross_target_resp = update(
            web::Path::from((ResourceName::BillingRuleResource, 13)),
            web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
            make_req_with_role_and_branch(
                Some(crate::roles::Roles::Admin),
                Some("Loadboard sthaniya"),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            cross_target_resp.status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // Tenant A Admin cannot reassign own rule (id=12) to Tenant B
        let cross_payload_resp = update(
            web::Path::from((ResourceName::BillingRuleResource, 12)),
            web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
            make_req_with_role_and_branch(
                Some(crate::roles::Roles::Admin),
                Some("Loadboard sthaniya"),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            cross_payload_resp.status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // SuperAdmin can update rules across any tenant
        for (rule_id, branch) in [(12, "Loadboard sthaniya"), (13, "Lumbini-sangh")] {
            let super_resp = update(
                web::Path::from((ResourceName::BillingRuleResource, rule_id)),
                web::Json(sample_billing_rule_payload(Some(branch))),
                make_req_with_role(Some(crate::roles::Roles::SuperAdmin)),
                s_data.clone(),
            )
            .await;
            assert_eq!(super_resp.status(), actix_web::http::StatusCode::OK);
        }

        let guard = db_state.lock().await;
        let rows = guard.tables.get("billingruleresource").unwrap();
        let updated_12 = rows.iter().find(|r| r.id == Some(12)).unwrap();
        let updated_13 = rows.iter().find(|r| r.id == Some(13)).unwrap();
        assert_eq!(
            updated_12
                .inner_content
                .as_ref()
                .and_then(|v| v.get("sthaniyaBranch"))
                .and_then(|v| v.as_str()),
            Some("Loadboard sthaniya")
        );
        assert_eq!(
            updated_13
                .inner_content
                .as_ref()
                .and_then(|v| v.get("sthaniyaBranch"))
                .and_then(|v| v.as_str()),
            Some("Lumbini-sangh")
        );
    }

    #[actix_web::test]
    async fn test_billing_rule_v1_rbac_all_branches_admin_tenant_isolation() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "scope": "COMMON",
                    "amount": 500,
                    "status": "ACTIVE",
                    "fiscalYear": "2083/84",
                    "resourceType": "BILLING_RULE",
                    "sthaniyaBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(102),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "scope": "COMMON",
                    "amount": 750,
                    "status": "ACTIVE",
                    "fiscalYear": "2083/84",
                    "resourceType": "BILLING_RULE",
                    "sthaniyaBranch": "Lumbini-sangh"
                })),
                external_content: None,
                sangh_branch: Some("Lumbini-sangh".to_string()),
            },
        );
        let (s_data, _db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        crate::permissions::create_role_policy_in_db(
            &s_data,
            crate::permissions::default_admin_policy("loadboard-sthaniya", Some(1)),
            None,
        )
        .await
        .unwrap();
        crate::permissions::create_role_policy_in_db(
            &s_data,
            crate::permissions::default_admin_policy("lumbini-sangh", Some(1)),
            None,
        )
        .await
        .unwrap();
        crate::permissions::create_role_policy_in_db(
            &s_data,
            crate::permissions::default_cashier_policy("loadboard-sthaniya", vec![2], Some(1)),
            None,
        )
        .await
        .unwrap();
        crate::permissions::hydrate_role_policies(&s_data).await;

        let mk_rbac_req = |role: crate::roles::Roles,
                           role_name: &str,
                           tenant_id: Option<&str>,
                           sangh_branch: Option<&str>,
                           branch_id: Option<&str>| {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: format!("{}@test.com", role_name.to_ascii_lowercase()),
                exp: 9999999999,
                iat: 1000000000,
                role,
                user_id: Some(10),
                jti: None,
                role_name: Some(role_name.to_string()),
                tenant_id: tenant_id.map(str::to_string),
                sangh_branch: sangh_branch.map(str::to_string),
                allowed_routes: None,
                branch_id: branch_id.map(str::to_string),
            });
            req
        };

        // Tenant A Admin (assigned to branch 2 or 13) can create/update Tenant A rule even with branchId=99 or omitted
        for assigned_branch in [Some("2"), Some("13")] {
            let mut create_payload = sample_billing_rule_payload(Some("Loadboard sthaniya"));
            create_payload.inner_content.as_mut().unwrap()["branchId"] = serde_json::json!(99);
            let resp = write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(create_payload),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    assigned_branch,
                ),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), actix_web::http::StatusCode::OK);

            let upd_resp = update(
                web::Path::from((ResourceName::BillingRuleResource, 101)),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    assigned_branch,
                ),
                s_data.clone(),
            )
            .await;
            assert_eq!(upd_resp.status(), actix_web::http::StatusCode::OK);
        }

        // Tenant A Admin cannot delete own rule or create/update Tenant B rule
        assert_eq!(
            delete(
                web::Path::from((ResourceName::BillingRuleResource, 101)),
                s_data.clone(),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    Some("2"),
                ),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    Some("2"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            update(
                web::Path::from((ResourceName::BillingRuleResource, 102)),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    Some("2"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // Tenant B Admin (branch 1) can create/update Tenant B, cannot create/update Tenant A
        assert_eq!(
            write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("lumbini-sangh"),
                    Some("Lumbini-sangh"),
                    Some("1"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            update(
                web::Path::from((ResourceName::BillingRuleResource, 102)),
                web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("lumbini-sangh"),
                    Some("Lumbini-sangh"),
                    Some("1"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("lumbini-sangh"),
                    Some("Lumbini-sangh"),
                    Some("1"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            update(
                web::Path::from((ResourceName::BillingRuleResource, 101)),
                web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
                mk_rbac_req(
                    crate::roles::Roles::Admin,
                    "Admin",
                    Some("lumbini-sangh"),
                    Some("Lumbini-sangh"),
                    Some("1"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // Tenant A Cashier cannot create/update BillingRuleResource
        assert_eq!(
            write(
                web::Path::from(ResourceName::BillingRuleResource),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                mk_rbac_req(
                    crate::roles::Roles::User,
                    "Cashier",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    Some("2"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        assert_eq!(
            update(
                web::Path::from((ResourceName::BillingRuleResource, 101)),
                web::Json(sample_billing_rule_payload(Some("Loadboard sthaniya"))),
                mk_rbac_req(
                    crate::roles::Roles::User,
                    "Cashier",
                    Some("loadboard-sthaniya"),
                    Some("Loadboard sthaniya"),
                    Some("2"),
                ),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::FORBIDDEN
        );

        // SuperAdmin can create, update, and delete across both tenants
        for branch in ["Loadboard sthaniya", "Lumbini-sangh"] {
            assert_eq!(
                write(
                    web::Path::from(ResourceName::BillingRuleResource),
                    web::Json(sample_billing_rule_payload(Some(branch))),
                    mk_rbac_req(crate::roles::Roles::SuperAdmin, "SuperAdmin", None, None, None),
                    s_data.clone(),
                )
                .await
                .status(),
                actix_web::http::StatusCode::OK
            );
        }
        assert_eq!(
            update(
                web::Path::from((ResourceName::BillingRuleResource, 102)),
                web::Json(sample_billing_rule_payload(Some("Lumbini-sangh"))),
                mk_rbac_req(crate::roles::Roles::SuperAdmin, "SuperAdmin", None, None, None),
                s_data.clone(),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
        );
        assert_eq!(
            delete(
                web::Path::from((ResourceName::BillingRuleResource, 102)),
                s_data.clone(),
                mk_rbac_req(crate::roles::Roles::SuperAdmin, "SuperAdmin", None, None, None),
            )
            .await
            .status(),
            actix_web::http::StatusCode::OK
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
            allowed_routes: None,
            branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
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

        // 1. Before write: read("UserResource", "all") returns single JSON array with both seeded users
        let r_all_1 = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            admin_req.clone(),
        )
        .await;
        assert_eq!(r_all_1.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            r_all_1
                .headers()
                .get(actix_web::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let users_1: Vec<DatabaseResource> = parse_http_json(r_all_1).await;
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
        let users_2: Vec<DatabaseResource> = parse_http_json(r_all_2).await;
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
            allowed_routes: None,
            branch_id: None,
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
                inner_content: Some(serde_json::json!({
                    "code": "B3",
                    "name": "Branch 3",
                    "billingEntityIds": [1]
                })),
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

        // read("BranchResource", "all") must still fetch DB and return all 3 branches (1, 2, 3) in JSON
        let r_all_1 = read(
            web::Path::from(("BranchResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            super_req.clone(),
        )
        .await;
        assert_eq!(r_all_1.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            r_all_1
                .headers()
                .get(actix_web::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let list_1: Vec<DatabaseResource> = parse_http_json(r_all_1).await;
        assert_eq!(list_1.len(), 3);
        assert!(s_data
            .cache
            .read()
            .await
            .is_fully_loaded(ResourceName::BranchResource));

        // Subsequent create of BranchResource id=4 updates already-hydrated cache -> read("all") returns 4 in JSON
        let w_b4 = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "code": "B4",
                    "name": "Branch 4",
                    "billingEntityIds": [1]
                })),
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
        let list_2: Vec<DatabaseResource> = parse_http_json(r_all_2).await;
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
            allowed_routes: None,
            branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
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
                inner_content: Some(serde_json::json!({ "code": "AUDIT-BR-1", "name": "Old Branch Name", "billingEntityIds": [1] })),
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
                    inner_content: Some(serde_json::json!({ "code": "AUDIT-BR-1", "name": "New Branch Name", "billingEntityIds": [1] })),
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
                allowed_routes: None,
                branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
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
            allowed_routes: None,
            branch_id: None,
        });

        let alpha_all = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            admin_alpha_spoof.clone(),
        )
        .await;
        assert_eq!(alpha_all.status(), actix_web::http::StatusCode::OK);
        let alpha_items: Vec<DatabaseResource> = parse_http_json(alpha_all).await;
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
        let super_all_items: Vec<DatabaseResource> = parse_http_json(super_all_resp).await;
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
            allowed_routes: None,
            branch_id: None,
        });
        let super_beta_resp = read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data,
            super_beta_req,
        )
        .await;
        assert_eq!(super_beta_resp.status(), actix_web::http::StatusCode::OK);
        let super_beta_items: Vec<DatabaseResource> = parse_http_json(super_beta_resp).await;
        assert_eq!(super_beta_items.len(), 1);
        assert_eq!(super_beta_items[0].id, Some(1002));
    }

    #[actix_web::test]
    async fn test_vehicle_write_upserts_by_vehicle_id_and_master_reads_emit_cache_headers() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(701),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "88001",
                    "VehicleNumber": "LU-01-KA-8801",
                    "SanghBranch": "Loadboard sthaniya",
                    "metadata": { "isBlacklisted": false }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({ "schemaVersion": 1 })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(db_state).await;

        let admin_req = || {
            let r = actix_web::test::TestRequest::default().to_http_request();
            r.extensions_mut().insert(crate::auth::Claims {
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
            r
        };

        // Write with same VehicleId + SanghBranch upserts existing id 701 instead of inserting duplicate
        let upsert_resp = write(
            web::Path::from(ResourceName::VehicleResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "VehicleId": "88001",
                    "VehicleNumber": "LU-01-KA-8801",
                    "SanghBranch": "Loadboard sthaniya",
                    "metadata": { "isBlacklisted": true }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upsert_resp.status(), actix_web::http::StatusCode::OK);
        let upserted: DatabaseResource = parse_http_json(upsert_resp).await;
        assert_eq!(upserted.id, Some(701));
        assert_eq!(
            db_guard.lock().await.tables.get("vehicleresource").unwrap().len(),
            1
        );

        // Master resource SettingResource/all returns max-age=60, must-revalidate
        let setting_resp = read(
            web::Path::from(("SettingResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            admin_req(),
        )
        .await;
        assert_eq!(setting_resp.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            setting_resp
                .headers()
                .get(actix_web::http::header::CACHE_CONTROL)
                .unwrap()
                .to_str()
                .unwrap(),
            "private, max-age=60, must-revalidate"
        );

        // Single-ID read returns ETag & honors If-None-Match -> 304 Not Modified
        let single_resp = read(
            web::Path::from(("VehicleResource".to_string(), Some("701".to_string()))),
            s_data.clone(),
            admin_req(),
        )
        .await;
        assert_eq!(single_resp.status(), actix_web::http::StatusCode::OK);
        let single_etag = single_resp
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        let single_req_304 = actix_web::test::TestRequest::default()
            .insert_header((actix_web::http::header::IF_NONE_MATCH, single_etag))
            .to_http_request();
        single_req_304.extensions_mut().insert(crate::auth::Claims {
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
        let single_304 = read(
            web::Path::from(("VehicleResource".to_string(), Some("701".to_string()))),
            s_data,
            single_req_304,
        )
        .await;
        assert_eq!(
            single_304.status(),
            actix_web::http::StatusCode::NOT_MODIFIED
        );
    }

    #[actix_web::test]
    async fn test_branch_resource_rejects_duplicate_code_or_name_at_all_layers() {
        let state = crate::access::test_helpers::MockDbState::default();
        let (s_data, db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        let super_req = make_req_with_role(Some(crate::roles::Roles::SuperAdmin));

        let sample_payload = |code: &str, name: &str| DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(serde_json::json!({
                "code": code,
                "name": name,
                "phone": "",
                "status": "ACTIVE",
                "address": "",
                "sanghBranch": "Loadboard sthaniya",
                "contactPerson": "",
                "billingEntityIds": [10],
                "allowManualReceiptAmountOverride": true
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };

        // 1. First insert succeeds (200 OK) and writes to DB and cache
        let resp_ok = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(sample_payload("LB-01", "Mukhya sakha")),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ok.status(), actix_web::http::StatusCode::OK);
        let created: DatabaseResource = parse_http_json(resp_ok).await;
        let created_id = created.id.expect("created branch id");

        // 2. Duplicate code (different name, case/whitespace variation) -> 409 Conflict, no DB/cache insert
        let resp_dup_code = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(sample_payload(" lb-01 ", "Another Sakha")),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            resp_dup_code.status(),
            actix_web::http::StatusCode::CONFLICT
        );

        // 3. Duplicate name (different code, case variation) -> 409 Conflict, no DB/cache insert
        let resp_dup_name = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(sample_payload("LB-99", "MUKHYA SAKHA")),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            resp_dup_name.status(),
            actix_web::http::StatusCode::CONFLICT
        );

        // 4. Remove from cache to simulate cold cache (DB-only existing row) -> DB layer stops it with 409 Conflict
        {
            let mut cache = s_data.cache.write().await;
            cache.remove(ResourceName::BranchResource, created_id);
        }
        let resp_cold_dup = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(sample_payload("LB-01", "Another Name")),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            resp_cold_dup.status(),
            actix_web::http::StatusCode::CONFLICT
        );

        // 5. Direct DB layer check blocks duplicate code or name
        let db_err = s_data
            .db
            .create_resource(
                ResourceName::BranchResource,
                sample_payload("LB-02", "mukhya sakha"),
            )
            .await
            .expect_err("direct DB create must reject duplicate name");
        assert!(db_err.is_conflict());

        // 6. Distinct code and name succeeds (200 OK)
        let resp_distinct = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(sample_payload("LB-02", "Dosro sakha")),
            super_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_distinct.status(), actix_web::http::StatusCode::OK);

        // 7. Direct Cache layer check blocks duplicate code or name
        {
            let mut cache = s_data.cache.write().await;
            let cache_err = cache
                .try_write(
                    ResourceName::BranchResource,
                    999,
                    sample_payload("LB-02", "Unrelated Name"),
                )
                .expect_err("cache try_write must reject duplicate code");
            assert_eq!(cache_err.matched_code.as_deref(), Some("LB-02"));
            cache.write(
                ResourceName::BranchResource,
                999,
                sample_payload("LB-03", "Dosro sakha"),
            );
            assert!(cache.read(ResourceName::BranchResource, 999).is_none());
        }

        // Only the 2 valid branches exist in DB
        assert_eq!(
            db_guard
                .lock()
                .await
                .tables
                .get("branchresource")
                .map(|r| r.len())
                .unwrap_or(0),
            2
        );
    }

    #[actix_web::test]
    async fn test_user_resource_rejects_duplicate_email_within_same_tenant_but_allows_across_tenants() {
        let state = crate::access::test_helpers::MockDbState::default();
        let (s_data, db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        let super_req = actix_web::test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(crate::auth::Claims {
            sub: "platform-super@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(999),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: None,
            sangh_branch: None,
            allowed_routes: None,
            branch_id: None,
        });

        let make_user_payload = |email: &str, role: &str, branch: Option<&str>| DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(match branch {
                Some(b) => serde_json::json!({
                    "name": "Test User",
                    "email": email,
                    "password": "Password123!",
                    "role": role,
                    "sanghBranch": b
                }),
                None => serde_json::json!({
                    "name": "Super User",
                    "email": email,
                    "password": "Password123!",
                    "role": role
                }),
            }),
            external_content: None,
            sangh_branch: branch.map(str::to_string),
        };

        // 1. Create alice@test.com in Loadboard sthaniya -> 200 OK
        let resp_lb_1 = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(make_user_payload(
                "alice@test.com",
                "User",
                Some("Loadboard sthaniya"),
            )),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_lb_1.status(), actix_web::http::StatusCode::OK);

        // 2. Duplicate email (case/whitespace variation + slug alias) in same tenant -> 409 Conflict
        for (dup_email, dup_branch) in [
            (" ALICE@test.com ", "Loadboard sthaniya"),
            ("alice@test.com", "loadboard-sthaniya"),
        ] {
            let resp_dup = write(
                web::Path::from(ResourceName::UserResource),
                web::Json(make_user_payload(dup_email, "Admin", Some(dup_branch))),
                super_req.clone(),
                s_data.clone(),
            )
            .await;
            assert_eq!(
                resp_dup.status(),
                actix_web::http::StatusCode::CONFLICT,
                "expected conflict for ({dup_email}, {dup_branch})"
            );
        }

        // 3. Same email in a DIFFERENT tenant ("One Truck Sthaniya") -> 200 OK
        let resp_ots = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(make_user_payload(
                "alice@test.com",
                "User",
                Some("One Truck Sthaniya"),
            )),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ots.status(), actix_web::http::StatusCode::OK);

        // 4. Duplicate email in "One Truck Sthaniya" -> 409 Conflict
        let resp_ots_dup = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(make_user_payload(
                "Alice@Test.Com",
                "Operator",
                Some("One Truck Sthaniya"),
            )),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ots_dup.status(), actix_web::http::StatusCode::CONFLICT);

        // 5. Direct DB create_resource in same tenant -> Err(DbError::Conflict)
        let db_err = s_data
            .db
            .create_resource(
                ResourceName::UserResource,
                make_user_payload("alice@test.com", "Operator", Some("Loadboard sthaniya")),
            )
            .await
            .expect_err("DB create_resource must reject same-tenant duplicate email");
        assert!(db_err.is_conflict());

        // 6. SuperAdmin duplicate email -> 409 Conflict
        let resp_sa_1 = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(make_user_payload("root@test.com", "SuperAdmin", None)),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_sa_1.status(), actix_web::http::StatusCode::OK);

        let resp_sa_dup = write(
            web::Path::from(ResourceName::UserResource),
            web::Json(make_user_payload(" ROOT@TEST.COM ", "SuperAdmin", None)),
            super_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_sa_dup.status(), actix_web::http::StatusCode::CONFLICT);

        // Only 3 users & 3 permissions created (LB alice, OTS alice, root)
        let guard = db_guard.lock().await;
        assert_eq!(guard.tables.get("userresource").map(|r| r.len()).unwrap_or(0), 3);
        assert_eq!(
            guard
                .tables
                .get("permissionresource")
                .map(|r| r.len())
                .unwrap_or(0),
            3
        );
    }

    #[actix_web::test]
    async fn test_branch_resource_billing_entities_and_tenant_scoped_uniqueness_and_setting_sangh_code()
    {
        let state = crate::access::test_helpers::MockDbState::default();
        let (s_data, _db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        let super_req = make_req_with_role(Some(crate::roles::Roles::SuperAdmin));

        let branch_res = |code: &str, name: &str, branch: &str, entities: serde_json::Value| {
            DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "code": code,
                    "name": name,
                    "status": "ACTIVE",
                    "sanghBranch": branch,
                    "billingEntityIds": entities
                })),
                external_content: None,
                sangh_branch: Some(branch.to_string()),
            }
        };

        // 1. BranchResource create rejects null, empty, and missing billingEntityIds -> 400 Bad Request
        for invalid_entities in [
            serde_json::Value::Null,
            serde_json::json!([]),
            serde_json::json!([null]),
        ] {
            let resp = write(
                web::Path::from(ResourceName::BranchResource),
                web::Json(branch_res("4", "Pathlaiya", "Loadboard sthaniya", invalid_entities)),
                super_req.clone(),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
        }
        let resp_missing_be = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "code": "4",
                    "name": "Pathlaiya",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_missing_be.status(), actix_web::http::StatusCode::BAD_REQUEST);

        // 2. Valid BranchResource create succeeds in Loadboard sthaniya
        let resp_lb = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(branch_res("4", "Pathlaiya", "Loadboard sthaniya", serde_json::json!([1]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_lb.status(), actix_web::http::StatusCode::OK);
        let created_lb: DatabaseResource = parse_http_json(resp_lb).await;
        let lb_id = created_lb.id.unwrap();

        // 3. Same code "4" in the SAME tenant -> 409 Conflict
        let resp_same_tenant = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(branch_res("4", "Other Name", "Loadboard sthaniya", serde_json::json!([1]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_same_tenant.status(), actix_web::http::StatusCode::CONFLICT);

        // 4. Same code "4" AND same name in a DIFFERENT tenant -> 200 OK!
        let resp_other_tenant = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(branch_res("4", "Pathlaiya", "Pokhara sthaniya", serde_json::json!([2]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_other_tenant.status(), actix_web::http::StatusCode::OK);
        let created_pkr: DatabaseResource = parse_http_json(resp_other_tenant).await;
        let pkr_id = created_pkr.id.unwrap();

        // 5. Create another branch in Loadboard sthaniya ("5"), then update validation checks:
        let resp_lb_2 = write(
            web::Path::from(ResourceName::BranchResource),
            web::Json(branch_res("5", "Birgunj", "Loadboard sthaniya", serde_json::json!([1]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_lb_2.status(), actix_web::http::StatusCode::OK);
        let lb_2_id = parse_http_json::<DatabaseResource>(resp_lb_2).await.id.unwrap();

        // Update with empty billingEntityIds -> 400 Bad Request
        let upd_empty_be = update(
            web::Path::from((ResourceName::BranchResource, lb_id)),
            web::Json(branch_res("4", "Pathlaiya Updated", "Loadboard sthaniya", serde_json::json!([]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_empty_be.status(), actix_web::http::StatusCode::BAD_REQUEST);

        // Update colliding with same-tenant branch "5" -> 409 Conflict
        let upd_dup = update(
            web::Path::from((ResourceName::BranchResource, lb_id)),
            web::Json(branch_res("5", "Pathlaiya", "Loadboard sthaniya", serde_json::json!([1]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_dup.status(), actix_web::http::StatusCode::CONFLICT);

        // Update keeping own code "4" in different tenant -> 200 OK
        let upd_self_pkr = update(
            web::Path::from((ResourceName::BranchResource, pkr_id)),
            web::Json(branch_res("4", "Pathlaiya PKR", "Pokhara sthaniya", serde_json::json!([2, 3]))),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_self_pkr.status(), actix_web::http::StatusCode::OK);
        let _ = lb_2_id;

        // 6. SettingResource structured create requires sanghCode -> 400; unique across tenants -> 409; partial update preserves it
        let setting_no_code = write(
            web::Path::from(ResourceName::SettingResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(setting_no_code.status(), actix_web::http::StatusCode::BAD_REQUEST);

        let setting_lb = write(
            web::Path::from(ResourceName::SettingResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghCode": "NYS",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(setting_lb.status(), actix_web::http::StatusCode::OK);
        let setting_lb_id = parse_http_json::<DatabaseResource>(setting_lb).await.id.unwrap();

        let setting_dup_code = write(
            web::Path::from(ResourceName::SettingResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghCode": "nys",
                    "sanghBranch": "Pokhara sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Pokhara sthaniya".into()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(setting_dup_code.status(), actix_web::http::StatusCode::CONFLICT);

        // Partial update omitting sanghCode preserves "NYS"
        let setting_partial_upd = update(
            web::Path::from((ResourceName::SettingResource, setting_lb_id)),
            web::Json(DatabaseResource {
                id: Some(setting_lb_id),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Loadboard sthaniya",
                    "billing": { "vat": { "enabled": true, "rate": 13.0 } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            }),
            super_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(setting_partial_upd.status(), actix_web::http::StatusCode::OK);
        let cached_setting = s_data
            .cache
            .read()
            .await
            .read(ResourceName::SettingResource, setting_lb_id)
            .unwrap();
        assert_eq!(
            narayani_core::extract_setting_sangh_code(cached_setting.inner_content.as_ref().unwrap())
                .as_deref(),
            Some("NYS")
        );
    }

    #[actix_web::test]
    async fn test_hot_read_all_user_directory_and_vehicle_search_caches_and_invalidation() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "id": 1,
                    "email": "root@platform.com",
                    "name": "Super Admin",
                    "role": "SuperAdmin",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "id": 2,
                    "email": "admin@lb.com",
                    "name": "LB Admin",
                    "role": "Admin",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "id": 3,
                    "email": "op@other.com",
                    "name": "Other User",
                    "role": "User",
                    "sanghBranch": "Other Branch"
                })),
                external_content: None,
                sangh_branch: Some("Other Branch".to_string()),
            },
        );
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya",
                    "sms": {
                        "apiKey": "SECRET-SMS-KEY",
                        "sender": "NYS-OLD"
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "id": 501,
                    "sanghBranch": "Loadboard sthaniya",
                    "status": "PAID"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(701),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36012,
                    "VehicleNumber": "NA-01-KHA-1000",
                    "NormalizedVehicleNumber": "NA-01-KHA-1000",
                    "VehicleType": "Tipper",
                    "SanghBranch": "Loadboard sthaniya",
                    "isBlacklisted": true,
                    "metadata": { "tags": ["blacklisted"] }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(702),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36013,
                    "VehicleNumber": "LU-02-GA-2000",
                    "NormalizedVehicleNumber": "LU-02-GA-2000",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya",
                    "isBlacklisted": false,
                    "metadata": { "tags": [] }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(703),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36014,
                    "VehicleNumber": "BA-03-CHA-3000",
                    "NormalizedVehicleNumber": "BA-03-CHA-3000",
                    "VehicleType": "Bus",
                    "SanghBranch": "Other Branch",
                    "isBlacklisted": true,
                    "metadata": { "tags": ["blacklisted"] }
                })),
                external_content: None,
                sangh_branch: Some("Other Branch".to_string()),
            },
        );

        let (s_data, db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
            cache.set_permissions_hydrated(true);
            cache.ensure_reports_fresh();
        }
        // Remove userresource & billresource tables from mock DB to prove 0-DB RAM serving
        {
            let mut db = db_guard.lock().await;
            db.tables.remove(ResourceName::UserResource.table_name());
            db.tables.remove(ResourceName::BillResource.table_name());
        }

        let super_req = |if_none_match: Option<&str>| {
            let mut builder = actix_web::test::TestRequest::default();
            if let Some(etag) = if_none_match {
                builder = builder.insert_header(("If-None-Match", etag));
            }
            let r = builder.to_http_request();
            r.extensions_mut().insert(crate::auth::Claims {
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
            r
        };
        let lb_admin_req = |if_none_match: Option<&str>| {
            let mut builder = actix_web::test::TestRequest::default();
            if let Some(etag) = if_none_match {
                builder = builder.insert_header(("If-None-Match", etag));
            }
            let r = builder.to_http_request();
            r.extensions_mut().insert(crate::auth::Claims {
                sub: "admin@lb.com".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: crate::roles::Roles::Admin,
                user_id: Some(2),
                jti: None,
                role_name: Some("Admin".to_string()),
                tenant_id: Some("Loadboard sthaniya".to_string()),
                sangh_branch: Some("Loadboard sthaniya".to_string()),
                allowed_routes: None,
                branch_id: None,
            });
            r
        };

        // 1. UserResource/all & UserResource/{id} served from UserDirectory with 0 DB queries
        let u_super_resp = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            super_req(None),
        )
        .await;
        assert_eq!(u_super_resp.status(), actix_web::http::StatusCode::OK);
        let u_super_etag = u_super_resp
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let u_super_items: Vec<DatabaseResource> = parse_http_json(u_super_resp).await;
        assert_eq!(u_super_items.len(), 3);

        // ETag 304 on UserResource/all
        let u_super_304 = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            super_req(Some(&u_super_etag)),
        )
        .await;
        assert_eq!(u_super_304.status(), actix_web::http::StatusCode::NOT_MODIFIED);

        // Tenant Admin sees only non-SuperAdmin users in their branch; SuperAdmin ID -> 404
        let u_lb_resp = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            lb_admin_req(None),
        )
        .await;
        assert_eq!(u_lb_resp.status(), actix_web::http::StatusCode::OK);
        let u_lb_items: Vec<DatabaseResource> = parse_http_json(u_lb_resp).await;
        assert_eq!(u_lb_items.len(), 1);
        assert_eq!(u_lb_items[0].id, Some(2));

        let u_hidden_sa = read(
            web::Path::from(("UserResource".to_string(), Some("1".to_string()))),
            s_data.clone(),
            lb_admin_req(None),
        )
        .await;
        assert_eq!(u_hidden_sa.status(), actix_web::http::StatusCode::NOT_FOUND);

        let u_visible_sa = read(
            web::Path::from(("UserResource".to_string(), Some("1".to_string()))),
            s_data.clone(),
            super_req(None),
        )
        .await;
        assert_eq!(u_visible_sa.status(), actix_web::http::StatusCode::OK);

        // Directory update invalidates cached UserResource/all response
        {
            let mut cache = s_data.cache.write().await;
            cache.upsert_user_in_directory(DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "id": 4,
                    "email": "staff@lb.com",
                    "name": "LB Staff",
                    "role": "User",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            });
        }
        let u_lb_after = read(
            web::Path::from(("UserResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            lb_admin_req(None),
        )
        .await;
        assert_eq!(u_lb_after.status(), actix_web::http::StatusCode::OK);
        let u_lb_after_items: Vec<DatabaseResource> = parse_http_json(u_lb_after).await;
        assert_eq!(u_lb_after_items.len(), 2);

        // 2. SettingResource/all redacts sms.apiKey for Admin, preserves for SuperAdmin (no cache leak), supports 304 + invalidation
        let set_admin_resp = read(
            web::Path::from(("SettingResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            lb_admin_req(None),
        )
        .await;
        assert_eq!(set_admin_resp.status(), actix_web::http::StatusCode::OK);
        let set_admin_etag = set_admin_resp
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let set_admin_items: Vec<DatabaseResource> = parse_http_json(set_admin_resp).await;
        assert_eq!(
            set_admin_items[0].inner_content.as_ref().unwrap()["sms"]["apiKey"],
            serde_json::json!("[REDACTED]")
        );

        let set_super_resp = read(
            web::Path::from(("SettingResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            super_req(None),
        )
        .await;
        assert_eq!(set_super_resp.status(), actix_web::http::StatusCode::OK);
        let set_super_items: Vec<DatabaseResource> = parse_http_json(set_super_resp).await;
        assert_eq!(
            set_super_items[0].inner_content.as_ref().unwrap()["sms"]["apiKey"],
            serde_json::json!("SECRET-SMS-KEY")
        );

        let set_admin_304 = read(
            web::Path::from(("SettingResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            lb_admin_req(Some(&set_admin_etag)),
        )
        .await;
        assert_eq!(set_admin_304.status(), actix_web::http::StatusCode::NOT_MODIFIED);

        let set_upd_resp = update(
            web::Path::from((ResourceName::SettingResource, 10)),
            web::Json(DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya",
                    "sms": {
                        "apiKey": "SECRET-SMS-KEY",
                        "sender": "NYS-NEW"
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            super_req(None),
            s_data.clone(),
        )
        .await;
        assert_eq!(set_upd_resp.status(), actix_web::http::StatusCode::OK);

        let set_admin_after_upd = read(
            web::Path::from(("SettingResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            lb_admin_req(None),
        )
        .await;
        assert_eq!(set_admin_after_upd.status(), actix_web::http::StatusCode::OK);
        let set_admin_after_items: Vec<DatabaseResource> =
            parse_http_json(set_admin_after_upd).await;
        assert_eq!(
            set_admin_after_items[0].inner_content.as_ref().unwrap()["sms"]["sender"],
            serde_json::json!("NYS-NEW")
        );
        assert_eq!(
            set_admin_after_items[0].inner_content.as_ref().unwrap()["sms"]["apiKey"],
            serde_json::json!("[REDACTED]")
        );

        // 3. BillResource/999999 returns 404 from RAM when fully loaded (billresource table removed)
        let bill_miss = read(
            web::Path::from(("BillResource".to_string(), Some("999999".to_string()))),
            s_data.clone(),
            lb_admin_req(None),
        )
        .await;
        assert_eq!(bill_miss.status(), actix_web::http::StatusCode::NOT_FOUND);

        // 4. VehicleResource search fast paths (isBlacklisted/true/all, VehicleId, VehicleNumber, 404 miss cache, ETag 304, invalidation)
        let bl_lb_resp = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "isBlacklisted".to_string(),
                "true".to_string(),
                "all".to_string(),
            )),
            lb_admin_req(None),
            s_data.clone(),
        )
        .await;
        assert_eq!(bl_lb_resp.status(), actix_web::http::StatusCode::OK);
        let bl_lb_etag = bl_lb_resp
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let (bl_lb_items, bl_lb_total): (Vec<DatabaseResource>, usize) =
            parse_http_json(bl_lb_resp).await;
        assert_eq!(bl_lb_total, 1);
        assert_eq!(bl_lb_items.len(), 1);
        assert_eq!(bl_lb_items[0].id, Some(701));

        let bl_lb_304 = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "isBlacklisted".to_string(),
                "true".to_string(),
                "all".to_string(),
            )),
            lb_admin_req(Some(&bl_lb_etag)),
            s_data.clone(),
        )
        .await;
        assert_eq!(bl_lb_304.status(), actix_web::http::StatusCode::NOT_MODIFIED);

        let bl_super_resp = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "isBlacklisted".to_string(),
                "true".to_string(),
                "all".to_string(),
            )),
            super_req(None),
            s_data.clone(),
        )
        .await;
        assert_eq!(bl_super_resp.status(), actix_web::http::StatusCode::OK);
        let (_bl_super_items, bl_super_total): (Vec<DatabaseResource>, usize) =
            parse_http_json(bl_super_resp).await;
        assert_eq!(bl_super_total, 2);

        let vid_resp = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "VehicleId".to_string(),
                "36012".to_string(),
                "20".to_string(),
            )),
            lb_admin_req(None),
            s_data.clone(),
        )
        .await;
        assert_eq!(vid_resp.status(), actix_web::http::StatusCode::OK);
        let (vid_items, vid_total): (Vec<DatabaseResource>, usize) =
            parse_http_json(vid_resp).await;
        assert_eq!(vid_total, 1);
        assert_eq!(vid_items[0].id, Some(701));

        let vnum_resp = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "VehicleNumber".to_string(),
                "NA-01-KHA-1000".to_string(),
                "20".to_string(),
            )),
            lb_admin_req(None),
            s_data.clone(),
        )
        .await;
        assert_eq!(vnum_resp.status(), actix_web::http::StatusCode::OK);
        let (vnum_items, vnum_total): (Vec<DatabaseResource>, usize) =
            parse_http_json(vnum_resp).await;
        assert_eq!(vnum_total, 1);
        assert_eq!(vnum_items[0].id, Some(701));

        // 404 miss is cached consistently
        for _ in 0..2 {
            let miss_resp = search(
                web::Path::from((
                    "VehicleResource".to_string(),
                    "status".to_string(),
                    "missing".to_string(),
                    "all".to_string(),
                )),
                lb_admin_req(None),
                s_data.clone(),
            )
            .await;
            assert_eq!(miss_resp.status(), actix_web::http::StatusCode::NOT_FOUND);
        }

        // Updating vehicle 702 to isBlacklisted=true invalidates search cache
        let v_upd_resp = update(
            web::Path::from((ResourceName::VehicleResource, 702)),
            web::Json(DatabaseResource {
                id: Some(702),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36013,
                    "VehicleNumber": "LU-02-GA-2000",
                    "NormalizedVehicleNumber": "LU-02-GA-2000",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya",
                    "isBlacklisted": true,
                    "metadata": { "tags": ["blacklisted"] }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            super_req(None),
            s_data.clone(),
        )
        .await;
        assert_eq!(v_upd_resp.status(), actix_web::http::StatusCode::OK);

        let bl_lb_after = search(
            web::Path::from((
                "VehicleResource".to_string(),
                "isBlacklisted".to_string(),
                "true".to_string(),
                "all".to_string(),
            )),
            lb_admin_req(None),
            s_data,
        )
        .await;
        assert_eq!(bl_lb_after.status(), actix_web::http::StatusCode::OK);
        let (_bl_after_items, bl_after_total): (Vec<DatabaseResource>, usize) =
            parse_http_json(bl_lb_after).await;
        assert_eq!(bl_after_total, 2);
    }

    #[actix_web::test]
    async fn test_update_bill_resource_enforces_creator_ownership_with_admin_override() {
        let tenant = "Loadboard sthaniya";
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::PermissionResource,
            crate::permissions::RolePermissionResource {
                id: Some(1),
                resource_name: ResourceName::PermissionResource,
                inner_content: crate::permissions::default_admin_policy("loadboard-sthaniya", Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );
        state.seed(
            ResourceName::PermissionResource,
            crate::permissions::RolePermissionResource {
                id: Some(2),
                resource_name: ResourceName::PermissionResource,
                inner_content: crate::permissions::default_cashier_policy(
                    "loadboard-sthaniya",
                    vec![3],
                    Some(1),
                ),
                external_content: None,
            }
            .to_database_resource(),
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(301),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "creator@narayani.test",
                    "name": "Creator Cashier",
                    "role": "User",
                    "roleName": "Cashier",
                    "branchId": "3",
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": "1.0",
                    "scopeType": "USER_OVERRIDE",
                    "tenantId": "loadboard-sthaniya",
                    "userId": "301",
                    "status": "ACTIVE",
                    "branchScope": "OWN_BRANCH",
                    "branchIds": [],
                    "allow": {
                        "BillResource": ["CREATE", "READ", "UPDATE"],
                        "VehicleResource": ["READ", "UPDATE"]
                    },
                    "deny": {},
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(302),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "other.all@narayani.test",
                    "name": "Other AllBranch Cashier",
                    "role": "User",
                    "roleName": "Cashier",
                    "branchId": "3",
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": "1.0",
                    "scopeType": "USER_OVERRIDE",
                    "tenantId": "loadboard-sthaniya",
                    "userId": "302",
                    "status": "ACTIVE",
                    "branchScope": "OWN_BRANCH",
                    "branchIds": ["3"],
                    "allow": {
                        "BillResource": ["CREATE", "READ", "UPDATE"],
                        "VehicleResource": ["READ", "UPDATE"]
                    },
                    "deny": {},
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(710),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36100,
                    "VehicleNumber": "NA-6-KHA-7100",
                    "VehicleType": "Truck",
                    "SanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(801),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": "LB-01.801",
                    "status": "PAID",
                    "paymentMethod": "eSewa",
                    "billingDate": "2026-12-13",
                    "fiscalYear": "2083/84",
                    "total": 900,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "createdBy": { "name": "LODBOD" },
                    "sanghBranch": tenant,
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(802),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": "LB-01.802",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-12-13",
                    "fiscalYear": "2083/84",
                    "total": 950,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "sanghBranch": tenant,
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );

        let (s_data, _db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        crate::permissions::hydrate_role_policies(&s_data).await;

        let mk_req = |uid: i32, email: &str, role: Roles, role_name: &str| {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: email.to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role,
                user_id: Some(uid),
                jti: None,
                role_name: Some(role_name.to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: Some(tenant.to_string()),
                allowed_routes: None,
                branch_id: Some("3".to_string()),
            });
            req
        };

        let creator_req = || mk_req(301, "creator@narayani.test", Roles::User, "Cashier");
        let other_all_req = || mk_req(302, "other.all@narayani.test", Roles::User, "Cashier");
        let admin_req = || mk_req(303, "admin@narayani.test", Roles::Admin, "Admin");
        let super_req = || mk_req(1, "root@platform.com", Roles::SuperAdmin, "SuperAdmin");

        // 1. Creator creates bill via generic actions::write -> createdBy is stamped
        let create_resp = write(
            web::Path::from(ResourceName::BillResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-14",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "CASH",
                    "status": "PAID",
                    "total": 1000,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            creator_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), actix_web::http::StatusCode::OK);
        let bill_id = {
            let cache = s_data.cache.read().await;
            cache
                .read_all(ResourceName::BillResource)
                .unwrap()
                .into_iter()
                .find(|b| b.id != Some(801) && b.id != Some(802))
                .expect("created bill in cache")
                .id
                .unwrap()
        };

        // 2. Creator CAN update their own bill via generic actions::update, and spoofing createdBy preserves original
        let own_upd_resp = update(
            web::Path::from((ResourceName::BillResource, bill_id)),
            web::Json(DatabaseResource {
                id: Some(bill_id),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-14",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "Esewa",
                    "status": "PAID",
                    "total": 1100,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "createdBy": { "id": 999, "email": "spoof@narayani.test" },
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            creator_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(own_upd_resp.status(), actix_web::http::StatusCode::OK);
        {
            let cache = s_data.cache.read().await;
            let stored = cache.read(ResourceName::BillResource, bill_id).unwrap();
            let stored_inner = stored.inner_content.as_ref().unwrap();
            assert_eq!(stored_inner["paymentMethod"], "Esewa");
            assert_eq!(stored_inner["createdBy"]["id"], serde_json::json!(301));
            assert_eq!(stored_inner["createdBy"]["email"], "creator@narayani.test");
        }

        // 3. Another non-admin user (even with ALL_BRANCHES + BillResource:UPDATE + spoofed body createdBy)
        // is DENIED with 403 BILL_OWNERSHIP_DENIED
        let other_upd_resp = update(
            web::Path::from((ResourceName::BillResource, bill_id)),
            web::Json(DatabaseResource {
                id: Some(bill_id),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-14",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "HACKED",
                    "status": "PAID",
                    "total": 1,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "createdBy": { "id": 302, "email": "other.all@narayani.test" },
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            other_all_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            other_upd_resp.status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
        let denied_body: serde_json::Value = parse_http_json(other_upd_resp).await;
        assert_eq!(denied_body["code"], "BILL_OWNERSHIP_DENIED");
        {
            let cache = s_data.cache.read().await;
            let unchanged = cache.read(ResourceName::BillResource, bill_id).unwrap();
            assert_eq!(
                unchanged.inner_content.as_ref().unwrap()["paymentMethod"],
                "Esewa"
            );
        }

        // 4. Non-admin is DENIED on Lodbod-created bill (801) and missing-creator bill (802)
        for bid in [801, 802] {
            let denied = update(
                web::Path::from((ResourceName::BillResource, bid)),
                web::Json(DatabaseResource {
                    id: Some(bid),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "paymentMethod": "CASH",
                        "branch": { "id": "3", "name": "Chitwan" }
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.to_string()),
                }),
                other_all_req(),
                s_data.clone(),
            )
            .await;
            assert_eq!(denied.status(), actix_web::http::StatusCode::FORBIDDEN);
            let denied_json: serde_json::Value = parse_http_json(denied).await;
            assert_eq!(denied_json["code"], "BILL_OWNERSHIP_DENIED");
        }

        // 5. Admin & SuperAdmin CAN override and update another user's bill (preserving createdBy if omitted)
        let admin_upd = update(
            web::Path::from((ResourceName::BillResource, bill_id)),
            web::Json(DatabaseResource {
                id: Some(bill_id),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-14",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "Connect IPS",
                    "status": "PAID",
                    "total": 1200,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_upd.status(), actix_web::http::StatusCode::OK);
        {
            let cache = s_data.cache.read().await;
            let stored = cache.read(ResourceName::BillResource, bill_id).unwrap();
            assert_eq!(
                stored.inner_content.as_ref().unwrap()["paymentMethod"],
                "Connect IPS"
            );
            assert_eq!(
                stored.inner_content.as_ref().unwrap()["createdBy"]["id"],
                serde_json::json!(301)
            );
        }

        let super_upd = update(
            web::Path::from((ResourceName::BillResource, 802)),
            web::Json(DatabaseResource {
                id: Some(802),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": "LB-01.802",
                    "status": "PAID",
                    "paymentMethod": "Esewa",
                    "billingDate": "2026-12-13",
                    "fiscalYear": "2083/84",
                    "total": 999,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "vehicle": { "id": "36100", "vehicleNumber": "NA-6-KHA-7100" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            super_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(super_upd.status(), actix_web::http::StatusCode::OK);

        // 6. Non-BillResource updates as non-admin remain unaffected
        let veh_upd = update(
            web::Path::from((ResourceName::VehicleResource, 710)),
            web::Json(DatabaseResource {
                id: Some(710),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36100,
                    "VehicleNumber": "NA-6-KHA-7100",
                    "VehicleType": "Tipper",
                    "SanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            other_all_req(),
            s_data,
        )
        .await;
        assert_eq!(veh_upd.status(), actix_web::http::StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_write_batch_vehicles_bills_and_history_index() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{test as web_test, App};

        let mut state = MockDbState::default();
        let tenant = "lodbod-sthaniya";
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 9001,
                    "VehicleNumber": "NA-1-KHA-9001",
                    "SanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "vehicleUid": "VHIST-9001",
                    "currentDbId": 10,
                    "currentVehicleId": "9001",
                    "currentVehicleNumber": "NA-1-KHA-9001",
                    "knownDbIds": [10],
                    "knownVehicleIds": ["9001"],
                    "knownVehicleNumbers": ["NA-1-KHA-9001"],
                    "knownCanonicalVehicleNumbers": ["NA1KHA9001"]
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );

        let (s_data, _db_state) = create_mock_server_data_with_state(state).await;
        s_data.cache.write().await.load_from_db(&s_data.db).await;
        {
            let cache = s_data.cache.read().await;
            let hist_hit = cache.find_vehicle_history_indexed(
                Some(tenant),
                Some(10),
                Some("9001"),
                Some("NA-1-KHA-9001"),
            );
            assert_eq!(hist_hit.and_then(|r| r.id), Some(50));
        }

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "admin@test.com",
            &Roles::Admin,
            Some(1),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();
        let user_tok = crate::auth::create_jwt_with_tenant_context(
            "user@test.com",
            &Roles::User,
            Some(2),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                    ]))
                    .service(
                        web::resource("/create-batch/{resource_name}")
                            .route(web::post().to(write_batch)),
                    ),
            ),
        )
        .await;

        // 1. Non-admin rejected with 403
        let r_forbid = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/VehicleResource")
                .insert_header(("Authorization", format!("Bearer {user_tok}")))
                .set_json(serde_json::json!({ "items": [] }))
                .to_request(),
        )
        .await;
        assert_eq!(r_forbid.status(), actix_web::http::StatusCode::FORBIDDEN);

        // 2. Vehicle batch with 1 existing VehicleId (upsert -> id 10) + 1 new VehicleId
        let r_veh = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/VehicleResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "skipVehicleHistory": true,
                    "items": [
                        {
                            "resource_name": "VehicleResource",
                            "sanghBranch": tenant,
                            "inner_content": { "VehicleId": 9001, "VehicleNumber": "NA-1-KHA-9001", "SanghBranch": tenant }
                        },
                        {
                            "resource_name": "VehicleResource",
                            "sanghBranch": tenant,
                            "inner_content": { "VehicleId": 9002, "VehicleNumber": "NA-1-KHA-9002", "SanghBranch": tenant }
                        }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_veh.status(), actix_web::http::StatusCode::OK);
        let j_veh: serde_json::Value = web_test::read_body_json(r_veh).await;
        assert_eq!(j_veh["count"], 2);
        assert_eq!(j_veh["ids"][0], 10);
        let new_veh_id = j_veh["ids"][1].as_i64().unwrap() as i32;
        assert!(new_veh_id > 10);

        // 3. BillResource batch with preserveReceiptNumber: true
        let r_bill = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "preserveReceiptNumber": true,
                    "items": [
                        {
                            "resource_name": "BillResource",
                            "sanghBranch": tenant,
                            "inner_content": { "receiptNumber": "3.802", "total": 1000, "sanghBranch": tenant }
                        },
                        {
                            "resource_name": "BillResource",
                            "sanghBranch": tenant,
                            "inner_content": { "receiptNumber": "3.803", "total": 2000, "sanghBranch": tenant }
                        }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_bill.status(), actix_web::http::StatusCode::OK);
        let j_bill: serde_json::Value = web_test::read_body_json(r_bill).await;
        assert_eq!(j_bill["count"], 2);
        let b0_id = j_bill["ids"][0].as_i64().unwrap() as i32;
        let cache = s_data.cache.read().await;
        let b0 = cache.read_ref(ResourceName::BillResource, b0_id).unwrap();
        assert_eq!(
            b0.inner_content.as_ref().unwrap()["receiptNumber"],
            "3.802"
        );
    }

    #[actix_web::test]
    async fn test_write_batch_flat_items_dedup_reconciliation_v2_and_guards() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use actix_web::{test as web_test, App};

        let mut state = MockDbState::default();
        let tenant = "Loadboard sthaniya";
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghCode": "LBS",
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "code": "BR1",
                    "name": "Main",
                    "status": "ACTIVE",
                    "billingEntityIds": ["10"],
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );

        // Merged tombstone sharing VehicleId 777 that MUST be ignored
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(19),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 777,
                    "VehicleNumber": "BA-01-KHA-0777",
                    "status": "MERGED",
                    "mergedIntoId": 20,
                    "SanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        // Confirmed live vehicle #20 matching tqmsVehicleId 777
        let live_v20 = crate::vehicle_reconciliation::initialize_confirmed_vehicle_inner(
            &serde_json::json!({
                "VehicleId": 777,
                "VehicleNumber": "BA-01-KHA-0777",
                "VehicleType": "Tipper",
                "SanghBranch": tenant,
                "metadata": { "tags": ["swoyam"], "smsPhone": "9800000777" }
            }),
            Some(20),
            None,
        );
        let v20_uid = live_v20["vehicleUid"].as_str().unwrap().to_string();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(live_v20),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );

        let (s_data, db_state) = create_mock_server_data_with_state(state).await;
        s_data.cache.write().await.load_from_db(&s_data.db).await;

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "admin@test.com",
            &Roles::Admin,
            Some(1),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                    ]))
                    .service(
                        web::resource("/create-batch/{resource_name}")
                            .route(web::post().to(write_batch)),
                    ),
            ),
        )
        .await;

        // 1. Flat JSON array with duplicate existing tqmsVehicleId (777 twice) + flat new vehicle (888 twice)
        let r_flat = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/vehicleresource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!([
                    { "tqmsVehicleId": 777, "VehicleNumber": "BA-01-KHA-0777", "VehicleType": "Tipper Old", "SanghBranch": tenant },
                    { "VehicleId": 777, "VehicleNumber": "BA-01-KHA-0777", "VehicleType": "Tipper Updated", "SanghBranch": tenant },
                    { "VehicleId": 888, "VehicleNumber": "BA-01-KHA-0888", "SanghBranch": tenant },
                    { "VehicleId": 888, "VehicleNumber": "BA-01-KHA-0889", "SanghBranch": tenant }
                ]))
                .to_request(),
        )
        .await;
        assert_eq!(r_flat.status(), actix_web::http::StatusCode::OK);
        let j_flat: serde_json::Value = web_test::read_body_json(r_flat).await;
        assert_eq!(j_flat["count"], 4);
        assert_eq!(j_flat["ids"][0], 20);
        assert_eq!(j_flat["ids"][1], 20);
        assert_eq!(j_flat["ids"][2], j_flat["ids"][3]);
        let new_888_id = j_flat["ids"][2].as_i64().unwrap() as i32;
        assert!(new_888_id > 20);

        {
            let cache = s_data.cache.read().await;
            let upd_20 = cache.read_ref(ResourceName::VehicleResource, 20).unwrap();
            let u_inner = upd_20.inner_content.as_ref().unwrap();
            assert_eq!(u_inner["VehicleType"], "Tipper Updated");
            assert_eq!(u_inner["vehicleUid"], v20_uid);
            assert_eq!(u_inner["version"], 2);
            assert!(u_inner["confirmedProfile"].is_object());
            assert_eq!(u_inner["operationalMetadata"]["managementTag"], "swoyam");
            assert_eq!(u_inner["operationalMetadata"]["smsPhone"], "9800000777");

            let created_888 = cache.read_ref(ResourceName::VehicleResource, new_888_id).unwrap();
            let c_inner = created_888.inner_content.as_ref().unwrap();
            assert_eq!(c_inner["VehicleNumber"], "BA-01-KHA-0889");
            assert!(c_inner["vehicleUid"].as_str().is_some_and(|s| !s.is_empty()));
            assert_eq!(c_inner["version"], 1);
        }
        {
            // Merged tombstone #19 was untouched, and only ONE new VehicleResource row (id=new_888_id) was inserted
            let guard = db_state.lock().await;
            let v_rows = guard.tables.get("vehicleresource").unwrap();
            assert_eq!(v_rows.len(), 3);
            let m19 = v_rows.iter().find(|r| r.id == Some(19)).unwrap();
            assert_eq!(m19.inner_content.as_ref().unwrap()["status"], "MERGED");
        }

        // 2. Flat BillResource items get server receipt numbers, report_index sync, and memberNumber backfill
        let r_bills = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!([
                    {
                        "branchId": 2,
                        "billingDate": "2026-10-28",
                        "total": 1000,
                        "paymentMethod": "CASH",
                        "sanghBranch": tenant,
                        "vehicle": { "id": "777", "vehicleNumber": "BA-01-KHA-0777" },
                        "items": [{ "title": "Monthly", "amount": 1000 }]
                    }
                ]))
                .to_request(),
        )
        .await;
        assert_eq!(r_bills.status(), actix_web::http::StatusCode::OK);
        let j_bills: serde_json::Value = web_test::read_body_json(r_bills).await;
        assert_eq!(j_bills["count"], 1);
        let bill_id = j_bills["ids"][0].as_i64().unwrap() as i32;
        {
            let cache = s_data.cache.read().await;
            let saved_bill = cache.read_ref(ResourceName::BillResource, bill_id).unwrap();
            assert_eq!(
                saved_bill.inner_content.as_ref().unwrap()["receiptNumber"],
                "BR1.1"
            );
            assert!(cache.report_index.receipts.contains_key(&bill_id));
        }

        // 3. Guards: AuditTrailResource/PermissionResource/ArchivedBillResource (toggled during temporary ingestion),
        //    SuperAdmin UserResource by tenant Admin -> 403,
        //    empty sanghCode SettingResource -> 400, invalid payload / >1000 -> 400, Branch conflict -> 409
        if !TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES {
            let r_audit = web_test::call_service(
                &app,
                web_test::TestRequest::post()
                    .uri("/api/v1/create-batch/AuditTrailResource")
                    .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                    .set_json(serde_json::json!([{ "summary": "tamper" }]))
                    .to_request(),
            )
            .await;
            assert_eq!(r_audit.status(), actix_web::http::StatusCode::FORBIDDEN);
        } else {
            let r_audit = web_test::call_service(
                &app,
                web_test::TestRequest::post()
                    .uri("/api/v1/create-batch/AuditTrailResource")
                    .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                    .set_json(serde_json::json!([{ "action": "CREATE", "summary": "ingested audit", "sanghBranch": tenant }]))
                    .to_request(),
            )
            .await;
            assert_eq!(r_audit.status(), actix_web::http::StatusCode::OK);
            let j_audit: serde_json::Value = web_test::read_body_json(r_audit).await;
            assert_eq!(j_audit["count"], 1);

            let r_perm = web_test::call_service(
                &app,
                web_test::TestRequest::post()
                    .uri("/api/v1/create-batch/PermissionResource")
                    .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                    .set_json(serde_json::json!([{ "userId": 500, "permissions": {}, "sanghBranch": tenant }]))
                    .to_request(),
            )
            .await;
            assert_eq!(r_perm.status(), actix_web::http::StatusCode::OK);
            let j_perm: serde_json::Value = web_test::read_body_json(r_perm).await;
            assert_eq!(j_perm["count"], 1);

            let r_arch = web_test::call_service(
                &app,
                web_test::TestRequest::post()
                    .uri("/api/v1/create-batch/ArchivedBillResource")
                    .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                    .set_json(serde_json::json!([{ "receiptNumber": "OLD-1", "total": 500, "sanghBranch": tenant }]))
                    .to_request(),
            )
            .await;
            assert_eq!(r_arch.status(), actix_web::http::StatusCode::OK);
            let j_arch: serde_json::Value = web_test::read_body_json(r_arch).await;
            assert_eq!(j_arch["count"], 1);
        }

        let r_sa_user = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/UserResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!([{ "email": "sa@test.com", "role": "SuperAdmin", "sanghBranch": tenant }]))
                .to_request(),
        )
        .await;
        assert_eq!(r_sa_user.status(), actix_web::http::StatusCode::FORBIDDEN);

        let r_empty_setting = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/SettingResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!([{ "sanghCode": "", "sanghBranch": tenant }]))
                .to_request(),
        )
        .await;
        assert_eq!(r_empty_setting.status(), actix_web::http::StatusCode::BAD_REQUEST);

        let r_bad_body = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/BranchResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({ "wrong": [] }))
                .to_request(),
        )
        .await;
        assert_eq!(r_bad_body.status(), actix_web::http::StatusCode::BAD_REQUEST);

        let r_bad_item = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/BranchResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!([{}]))
                .to_request(),
        )
        .await;
        assert_eq!(r_bad_item.status(), actix_web::http::StatusCode::BAD_REQUEST);

        let too_many: Vec<serde_json::Value> = (0..1001)
            .map(|i| serde_json::json!({ "code": format!("C{i}"), "name": format!("N{i}"), "billingEntityIds": ["10"], "sanghBranch": tenant }))
            .collect();
        let r_too_big = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/BranchResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(too_many)
                .to_request(),
        )
        .await;
        assert_eq!(r_too_big.status(), actix_web::http::StatusCode::BAD_REQUEST);

        let r_dup_branch = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create-batch/BranchResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!([{
                    "code": "BR1",
                    "name": "Different Name",
                    "billingEntityIds": ["10"],
                    "sanghBranch": tenant
                }]))
                .to_request(),
        )
        .await;
        assert_eq!(r_dup_branch.status(), actix_web::http::StatusCode::CONFLICT);
    }

    #[actix_web::test]
    async fn test_create_bill_resource_normalizes_esewa_to_online_np() {
        use actix_web::{test as web_test, App};
        let tenant = "Loadboard sthaniya";
        let (s_data, _db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;

        {
            let mut cache = s_data.cache.write().await;
            for (db_id, vid, vnum) in [(9001, 777, "BA-01-KHA-0777"), (9002, 778, "BA-01-KHA-0778")]
            {
                cache.write(
                    ResourceName::VehicleResource,
                    db_id,
                    DatabaseResource {
                        id: Some(db_id),
                        resource_name: Some(ResourceName::VehicleResource),
                        inner_content: Some(serde_json::json!({
                            "VehicleId": vid,
                            "VehicleNumber": vnum,
                            "SanghBranch": tenant,
                            "sanghBranch": tenant,
                            "Registration": { "Status": "ACTIVE" },
                        })),
                        external_content: None,
                        sangh_branch: Some(tenant.to_string()),
                    },
                );
            }
            cache.mark_fully_loaded(ResourceName::VehicleResource);
        }

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "admin@narayani.test",
            &crate::roles::Roles::Admin,
            Some(1),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::User,
                        crate::roles::Roles::Admin,
                    ]))
                    .service(
                        web::resource("/create/{resource_name}").route(web::post().to(write)),
                    ),
            ),
        )
        .await;

        let r_esewa = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "billingDate": "2026-12-18",
                        "fiscalYear": "2083/84",
                        "total": 1000,
                        "paymentMethod": "eSewa",
                        "sanghBranch": tenant,
                        "vehicle": { "id": "777", "vehicleNumber": "BA-01-KHA-0777" }
                    },
                    "sanghBranch": tenant
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_esewa.status(), actix_web::http::StatusCode::OK);
        let j_esewa: DatabaseResource = web_test::read_body_json(r_esewa).await;
        assert_eq!(
            j_esewa.inner_content.as_ref().unwrap()["paymentMethod"],
            crate::billing_actions::ONLINE_PAYMENT_METHOD_NP
        );

        let r_cash = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "billingDate": "2026-12-18",
                        "fiscalYear": "2083/84",
                        "total": 500,
                        "paymentMethod": "CASH",
                        "sanghBranch": tenant,
                        "vehicle": { "id": "778", "vehicleNumber": "BA-01-KHA-0778" }
                    },
                    "sanghBranch": tenant
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_cash.status(), actix_web::http::StatusCode::OK);
        let j_cash: DatabaseResource = web_test::read_body_json(r_cash).await;
        assert_eq!(
            j_cash.inner_content.as_ref().unwrap()["paymentMethod"],
            "CASH"
        );
    }

    #[actix_web::test]
    async fn test_issue3_block_out_of_tenant_bill_and_conflicting_vehicle_owner_branch() {
        use actix_web::{test as web_test, App};
        let tenant = "Loadboard sthaniya";
        let other_tenant = "Alpha Sangh";
        let (s_data, _db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;

        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 888,
                        "VehicleNumber": "BA-02-KHA-0888",
                        "SanghBranch": other_tenant,
                        "Owners": [{ "Name": "Other Owner", "SanghBranch": other_tenant }],
                        "Registration": { "Status": "ACTIVE" },
                    })),
                    external_content: None,
                    sangh_branch: Some(other_tenant.to_string()),
                },
            );
            cache.mark_fully_loaded(ResourceName::VehicleResource);
        }

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "admin@narayani.test",
            &crate::roles::Roles::Admin,
            Some(1),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::User,
                        crate::roles::Roles::Admin,
                    ]))
                    .service(
                        web::resource("/create/{resource_name}").route(web::post().to(write)),
                    ),
            ),
        )
        .await;

        // 1. Out-of-tenant vehicle bill rejected with 400 VEHICLE_NOT_IN_TENANT_LIST
        let r_bad_bill = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "billingDate": "2026-12-18",
                        "fiscalYear": "2083/84",
                        "total": 1000,
                        "sanghBranch": tenant,
                        "vehicle": { "id": "888", "vehicleNumber": "BA-02-KHA-0888" }
                    },
                    "sanghBranch": tenant
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_bad_bill.status(), actix_web::http::StatusCode::BAD_REQUEST);
        let j_bad_bill: serde_json::Value = web_test::read_body_json(r_bad_bill).await;
        assert_eq!(j_bad_bill["code"], "VEHICLE_NOT_IN_TENANT_LIST");

        // 2. Unregistered vehicle bill rejected with 400 VEHICLE_NOT_IN_TENANT_LIST
        let r_missing_bill = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "billingDate": "2026-12-18",
                        "fiscalYear": "2083/84",
                        "total": 1000,
                        "sanghBranch": tenant,
                        "vehicle": { "id": "999999", "vehicleNumber": "ZZ-99-XX-9999" }
                    },
                    "sanghBranch": tenant
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            r_missing_bill.status(),
            actix_web::http::StatusCode::BAD_REQUEST
        );

        // 3. GENERAL bill without vehicle succeeds
        let r_gen = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "billType": "GENERAL",
                        "billingDate": "2026-12-18",
                        "fiscalYear": "2083/84",
                        "total": 500,
                        "customerName": "Walk-in",
                        "sanghBranch": tenant
                    },
                    "sanghBranch": tenant
                }))
                .to_request(),
        )
        .await;
        assert_eq!(r_gen.status(), actix_web::http::StatusCode::OK);

        // 4. VehicleResource with conflicting Owners[*].SanghBranch is rejected (403) even when top-level matches or is missing
        let r_conflict_veh = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/api/v1/create/VehicleResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "VehicleId": 889,
                        "VehicleNumber": "BA-02-KHA-0889",
                        "Owners": [{ "Name": "Other Owner", "SanghBranch": other_tenant }],
                        "Registration": { "Status": "ACTIVE" }
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            r_conflict_veh.status(),
            actix_web::http::StatusCode::FORBIDDEN
        );
    }

    #[actix_web::test]
    async fn test_rolling_window_batch_create_groups_concurrent_creates_and_runs_all_single_side_effects() {
        use actix_web::{test as web_test, App};
        use futures_util::future::join_all;
        use std::time::Duration;

        let tenant = "Loadboard sthaniya";
        let (s_data, db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;
        assert_eq!(s_data.db.create_batch_window(), Duration::from_millis(25));

        {
            let mut cache = s_data.cache.write().await;
            cache.mark_fully_loaded(ResourceName::VehicleResource);
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
            cache.mark_fully_loaded(ResourceName::UserResource);
        }

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "batch-admin@narayani.test",
            &crate::roles::Roles::Admin,
            Some(1),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::User,
                        crate::roles::Roles::Admin,
                    ]))
                    .service(
                        web::resource("/create/{resource_name}").route(web::post().to(write)),
                    ),
            ),
        )
        .await;

        let veh_futs = (0..5).map(|i| {
            let req = web_test::TestRequest::post()
                .uri("/api/v1/create/VehicleResource")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "sanghBranch": tenant,
                    "inner_content": {
                        "VehicleId": 9100 + i,
                        "VehicleNumber": format!("BA-01-KHA-{:04}", 5100 + i),
                        "SanghBranch": tenant,
                        "Registration": { "Status": "ACTIVE" }
                    }
                }))
                .to_request();
            web_test::call_service(&app, req)
        });
        let veh_resps = join_all(veh_futs).await;
        let mut created_ids = Vec::new();
        for resp in veh_resps {
            assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
            let body: DatabaseResource = web_test::read_body_json(resp).await;
            let id = body.id.expect("created vehicle id");
            created_ids.push(id);
        }
        created_ids.sort_unstable();
        created_ids.dedup();
        assert_eq!(created_ids.len(), 5, "all 5 vehicles must get distinct IDs");

        {
            let st = db_state.lock().await;
            assert_eq!(
                st.single_insert_rows_by_table
                    .get("vehicleresource")
                    .copied()
                    .unwrap_or(0),
                0,
                "VehicleResource must use batched UNNEST insert, not single-row INSERT"
            );
            assert_eq!(
                st.unnest_insert_batches_by_table
                    .get("vehicleresource")
                    .copied()
                    .unwrap_or(0),
                1,
                "all 5 concurrent VehicleResource creates should land in 1 batch"
            );
            assert_eq!(
                st.unnest_insert_rows_by_table
                    .get("vehicleresource")
                    .copied()
                    .unwrap_or(0),
                5
            );
            assert_eq!(
                st.tables
                    .get("vehiclehistoryresource")
                    .map(Vec::len)
                    .unwrap_or(0),
                5,
                "single-create VehicleHistoryResource side effect must run for every vehicle"
            );
        }
        {
            let cache = s_data.cache.read().await;
            for id in &created_ids {
                assert!(
                    cache.read_ref(ResourceName::VehicleResource, *id).is_some(),
                    "created vehicle {id} must be cached"
                );
            }
        }
        let (batches, items) = s_data.db.create_batch_stats();
        assert!(batches >= 1 && items >= 5);
    }

    #[actix_web::test]
    async fn test_rolling_window_batch_create_isolates_intra_batch_conflicts_for_branch_and_user() {
        use actix_web::{test as web_test, App};
        use futures_util::future::join_all;

        let tenant = "Loadboard sthaniya";
        let (s_data, db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;

        {
            let mut cache = s_data.cache.write().await;
            cache.mark_fully_loaded(ResourceName::BranchResource);
            cache.mark_fully_loaded(ResourceName::UserResource);
        }

        let sa_tok = crate::auth::create_jwt_with_tenant_context(
            "sa@narayani.test",
            &crate::roles::Roles::SuperAdmin,
            Some(99),
            Some("SuperAdmin".to_string()),
            Some("platform".to_string()),
            Some("all".to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::User,
                        crate::roles::Roles::Admin,
                        crate::roles::Roles::SuperAdmin,
                    ]))
                    .service(
                        web::resource("/create/{resource_name}").route(web::post().to(write)),
                    ),
            ),
        )
        .await;

        // 3 concurrent BranchResource creates: B1, B2, duplicate B1
        let branch_payloads = vec![
            ("B1", "Branch One"),
            ("B2", "Branch Two"),
            ("B1", "Branch One Dup"),
        ];
        let branch_resps = join_all(branch_payloads.into_iter().map(|(code, name)| {
            let req = web_test::TestRequest::post()
                .uri("/api/v1/create/BranchResource")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(serde_json::json!({
                    "sanghBranch": tenant,
                    "inner_content": {
                        "code": code,
                        "name": name,
                        "status": "ACTIVE",
                        "sanghBranch": tenant,
                        "billingEntityIds": [1]
                    }
                }))
                .to_request();
            web_test::call_service(&app, req)
        }))
        .await;
        let b_ok = branch_resps
            .iter()
            .filter(|r| r.status() == actix_web::http::StatusCode::OK)
            .count();
        let b_conflict = branch_resps
            .iter()
            .filter(|r| r.status() == actix_web::http::StatusCode::CONFLICT)
            .count();
        assert_eq!(b_ok, 2, "exactly 2 unique branches should succeed");
        assert_eq!(b_conflict, 1, "duplicate branch in same batch must return 409");

        // 3 concurrent UserResource creates in same tenant: dup, unique, dup
        let user_emails = vec!["dup@example.com", "unique@example.com", "dup@example.com"];
        let user_resps = join_all(user_emails.into_iter().map(|email| {
            let req = web_test::TestRequest::post()
                .uri("/api/v1/create/UserResource")
                .insert_header(("Authorization", format!("Bearer {sa_tok}")))
                .set_json(serde_json::json!({
                    "sanghBranch": tenant,
                    "inner_content": {
                        "email": email,
                        "password": "Password@123",
                        "role": "User",
                        "SanghBranch": tenant
                    }
                }))
                .to_request();
            web_test::call_service(&app, req)
        }))
        .await;
        let u_ok = user_resps
            .iter()
            .filter(|r| r.status() == actix_web::http::StatusCode::OK)
            .count();
        let u_conflict = user_resps
            .iter()
            .filter(|r| r.status() == actix_web::http::StatusCode::CONFLICT)
            .count();
        assert_eq!(u_ok, 2, "exactly 2 unique users should succeed");
        assert_eq!(u_conflict, 1, "duplicate user email in same batch must return 409");

        {
            let st = db_state.lock().await;
            assert_eq!(
                st.single_insert_rows_by_table
                    .get("branchresource")
                    .copied()
                    .unwrap_or(0),
                0
            );
            assert_eq!(
                st.unnest_insert_batches_by_table
                    .get("branchresource")
                    .copied()
                    .unwrap_or(0),
                1
            );
            assert_eq!(
                st.unnest_insert_rows_by_table
                    .get("branchresource")
                    .copied()
                    .unwrap_or(0),
                2
            );
            assert_eq!(
                st.single_insert_rows_by_table
                    .get("userresource")
                    .copied()
                    .unwrap_or(0),
                0
            );
            assert_eq!(
                st.unnest_insert_batches_by_table
                    .get("userresource")
                    .copied()
                    .unwrap_or(0),
                1
            );
            assert_eq!(
                st.unnest_insert_rows_by_table
                    .get("userresource")
                    .copied()
                    .unwrap_or(0),
                2
            );
            assert_eq!(
                st.tables
                    .get("permissionresource")
                    .map(Vec::len)
                    .unwrap_or(0),
                2,
                "paired PermissionResource side effect must run for both created users"
            );
        }
        {
            let cache = s_data.cache.read().await;
            assert_eq!(
                cache
                    .read_all(ResourceName::BranchResource)
                    .map(|v| v.len())
                    .unwrap_or(0),
                2
            );
            assert_eq!(cache.derived().user_directory.users.len(), 2);
        }
    }

    #[actix_web::test]
    async fn test_rolling_window_batch_create_bills_computes_single_create_side_effects_and_batches_db_insert() {
        use actix_web::{test as web_test, App};
        use futures_util::future::join_all;
        use std::collections::HashSet;

        let tenant = "Loadboard sthaniya";
        let mut init = crate::access::test_helpers::MockDbState::default();
        init.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": tenant,
                    "sanghCode": "LB",
                    "fiscalYear": { "currentFiscalYear": "2083/84" }
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        init.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "id": "10",
                    "code": "LBM",
                    "name": "Main",
                    "status": "ACTIVE",
                    "sanghBranch": tenant,
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            },
        );
        for i in 0..4 {
            init.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(100 + i),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 7000 + i,
                        "VehicleNumber": format!("NA-04-KHA-{:04}", 2000 + i),
                        "SanghBranch": tenant,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": format!("Owner {i}"), "SanghBranch": tenant }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.to_string()),
                },
            );
        }

        let (s_data, db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(init).await;
        {
            let st = db_state.lock().await;
            let mut cache = s_data.cache.write().await;
            for (table, rname) in [
                ("settingresource", ResourceName::SettingResource),
                ("branchresource", ResourceName::BranchResource),
                ("vehicleresource", ResourceName::VehicleResource),
            ] {
                if let Some(rows) = st.tables.get(table) {
                    for row in rows {
                        if let Some(id) = row.id {
                            cache.write(rname, id, row.clone());
                        }
                    }
                }
                cache.mark_fully_loaded(rname);
            }
            cache.mark_fully_loaded(ResourceName::BillResource);
            cache.ensure_reports_fresh();
        }

        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "cashier@narayani.test",
            &crate::roles::Roles::Admin,
            Some(2),
            None,
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap();

        let app = web_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::User,
                        crate::roles::Roles::Admin,
                    ]))
                    .service(
                        web::resource("/bills/create")
                            .route(web::post().to(crate::billing_actions::create_bill)),
                    ),
            ),
        )
        .await;

        let bill_resps = join_all((0..4).map(|i| {
            let pm = if i == 0 { "eSewa" } else { "Cash" };
            let req = web_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(serde_json::json!({
                    "sanghBranch": tenant,
                    "inner_content": {
                        "sanghBranch": tenant,
                        "fiscalYear": "2083/84",
                        "billingDate": "2083-06-15",
                        "paymentDate": "2083-06-15",
                        "paymentMethod": pm,
                        "billingType": "GENERAL",
                        "status": "PAID",
                        "totalAmount": 500.0,
                        "branch": { "id": 10, "name": "Main", "code": "LBM" },
                        "items": [{ "feeHeadId": "101", "feeHead": "Fee", "amount": 500.0 }],
                        "vehicle": {
                            "id": 7000 + i,
                            "vehicleNumber": format!("NA-04-KHA-{:04}", 2000 + i),
                            "ownerName": format!("Owner {i}")
                        }
                    }
                }))
                .to_request();
            web_test::call_service(&app, req)
        }))
        .await;

        let mut bill_ids = HashSet::new();
        let mut receipts = HashSet::new();
        let mut saw_online_np = false;
        for resp in bill_resps {
            assert_eq!(resp.status(), actix_web::http::StatusCode::CREATED);
            let body: DatabaseResource = web_test::read_body_json(resp).await;
            bill_ids.insert(body.id.expect("bill id"));
            let inner = body.inner_content.expect("bill inner");
            receipts.insert(
                inner
                    .get("receiptNumber")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            );
            if inner.get("paymentMethod").and_then(serde_json::Value::as_str) == Some("अनलाइन") {
                saw_online_np = true;
            }
        }
        assert_eq!(bill_ids.len(), 4);
        assert_eq!(receipts.len(), 4);
        assert!(
            saw_online_np,
            "eSewa must still be normalized to अनलाइन on batched bill creates"
        );

        {
            let st = db_state.lock().await;
            assert_eq!(
                st.single_insert_rows_by_table
                    .get("billresource")
                    .copied()
                    .unwrap_or(0),
                0
            );
            assert_eq!(
                st.unnest_insert_batches_by_table
                    .get("billresource")
                    .copied()
                    .unwrap_or(0),
                1,
                "all 4 concurrent bills must be inserted in 1 UNNEST batch"
            );
            assert_eq!(
                st.unnest_insert_rows_by_table
                    .get("billresource")
                    .copied()
                    .unwrap_or(0),
                4
            );
            assert_eq!(
                st.member_number_assignments.len(),
                4,
                "memberNumber must be assigned for all 4 vehicles"
            );
        }
        {
            let cache = s_data.cache.read().await;
            for id in &bill_ids {
                assert!(cache.read_ref(ResourceName::BillResource, *id).is_some());
            }
        }
    }

    #[actix_web::test]
    async fn test_rolling_window_batch_create_window_separation_max_size_early_flush_and_rls_isolation() {
        use futures_util::future::join_all;
        use std::time::{Duration, Instant};

        let make_veh = |vid: i32, branch: &str| DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(serde_json::json!({
                "VehicleId": vid,
                "VehicleNumber": format!("GA-01-KHA-{vid}"),
                "SanghBranch": branch
            })),
            external_content: None,
            sangh_branch: Some(branch.to_string()),
        };

        // 1. Two creates separated by >35ms form 2 separate batches (25ms window)
        let (s_data, db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;
        let id1 = s_data
            .db
            .create_resource(ResourceName::VehicleResource, make_veh(1, "Alpha"))
            .await
            .expect("first create");
        tokio::time::sleep(Duration::from_millis(40)).await;
        let id2 = s_data
            .db
            .create_resource(ResourceName::VehicleResource, make_veh(2, "Alpha"))
            .await
            .expect("second create");
        assert_ne!(id1, id2);
        assert_eq!(s_data.db.create_batch_stats(), (2, 2));
        {
            let st = db_state.lock().await;
            let total_flushes = st
                .unnest_insert_batches_by_table
                .get("vehicleresource")
                .copied()
                .unwrap_or(0)
                + st.single_insert_rows_by_table
                    .get("vehicleresource")
                    .copied()
                    .unwrap_or(0);
            assert_eq!(total_flushes, 2);
        }

        // 2. max_batch_size triggers immediate early flush before long window expires
        let fast_db = s_data
            .db
            .as_ref()
            .clone()
            .with_create_batch_window(Duration::from_millis(500))
            .with_create_batch_max_size(3);
        let t0 = Instant::now();
        let early_res = join_all((10..13).map(|vid| {
            fast_db.create_resource(ResourceName::VehicleResource, make_veh(vid, "Alpha"))
        }))
        .await;
        let elapsed = t0.elapsed();
        for r in early_res {
            assert!(r.is_ok());
        }
        assert!(
            elapsed < Duration::from_millis(200),
            "batch at max_batch_size should flush early, took {elapsed:?}"
        );

        // 3. RLS session mode isolates different TenantContexts into separate batches
        let (rls_data, rls_state) =
            crate::access::test_helpers::create_mock_rls_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;
        let ctx_a = narayani_core::TenantContext::tenant("Alpha");
        let ctx_b = narayani_core::TenantContext::tenant("Beta");
        let veh_a = make_veh(20, "Alpha");
        let veh_b = make_veh(21, "Beta");
        let (ra, rb) = tokio::join!(
            rls_data.db.create_resource_scoped_db(
                ResourceName::VehicleResource,
                &veh_a,
                &ctx_a,
            ),
            rls_data.db.create_resource_scoped_db(
                ResourceName::VehicleResource,
                &veh_b,
                &ctx_b,
            ),
        );
        assert!(ra.is_ok() && rb.is_ok());
        assert_eq!(rls_data.db.create_batch_stats(), (2, 2));
        {
            let st = rls_state.lock().await;
            let total_rls_flushes = st
                .unnest_insert_batches_by_table
                .get("vehicleresource")
                .copied()
                .unwrap_or(0)
                + st.single_insert_rows_by_table
                    .get("vehicleresource")
                    .copied()
                    .unwrap_or(0);
            assert_eq!(
                total_rls_flushes, 2,
                "RLS-enabled creates for distinct tenants must flush in separate batches"
            );
        }
    }

    #[actix_web::test]
    async fn test_be10_be16_be29_linked_fee_receipt_number_preservation_and_category_uniqueness() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();
        let current_fy = crate::settings::format_bs_fiscal_year_short(
            crate::settings::current_bs_fiscal_year_start_year(),
        );

        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Loadboard sthaniya",
                    "billing": {
                        "linkedFeeRules": {
                            "enabled": true,
                            "rules": [{
                                "id": "rule-be10",
                                "active": true,
                                "fiscalYear": current_fy,
                                "sourceFeeHeadId": "3",
                                "linkedFeeHeadId": "21",
                                "oncePerFiscalYear": true
                            }]
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "8801",
                    "VehicleNumber": "NA-1-KHA-8801",
                    "SanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "BE10 Owner", "Phone": "9841008801" }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": "MAIN.77",
                    "fiscalYear": current_fy,
                    "status": "PAID",
                    "billingDate": "2026-12-01",
                    "paymentMethod": "CASH",
                    "total": 1000.0,
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "8801", "vehicleNumber": "NA-1-KHA-8801" },
                    "items": [{ "feeHeadId": "9", "amount": 1000.0 }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::VehicleCategoryResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(serde_json::json!({
                    "name": "Heavy Truck",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::VehicleCategoryResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(serde_json::json!({
                    "name": "Light Van",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let (s_data, _db_guard) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let admin_req = || make_req_with_role_and_branch(Some(crate::roles::Roles::Admin), Some("Loadboard sthaniya"));
        let super_req = || make_req_with_role(Some(crate::roles::Roles::SuperAdmin));

        // BE-10: Missing linked fee returns 400 LINKED_FEE_REQUIRED
        let missing_resp = write(
            web::Path::from(ResourceName::BillResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-20",
                    "fiscalYear": current_fy,
                    "paymentMethod": "CASH",
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "8801", "vehicleNumber": "NA-1-KHA-8801" },
                    "items": [{ "feeHeadId": "3", "amount": 1000.0 }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(missing_resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
        let missing_body: serde_json::Value = serde_json::from_slice(
            &actix_web::body::to_bytes(missing_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(missing_body["code"], "LINKED_FEE_REQUIRED");

        // BE-10: First valid bill with source + linked fee succeeds, repeat in same FY returns 409
        let ok_bill_resp = write(
            web::Path::from(ResourceName::BillResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-20",
                    "fiscalYear": current_fy,
                    "paymentMethod": "CASH",
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "8801", "vehicleNumber": "NA-1-KHA-8801" },
                    "items": [
                        { "feeHeadId": "3", "amount": 1000.0 },
                        { "feeHeadId": "21", "amount": 200.0 }
                    ]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(ok_bill_resp.status(), actix_web::http::StatusCode::OK);

        let repeat_resp = write(
            web::Path::from(ResourceName::BillResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-21",
                    "fiscalYear": current_fy,
                    "paymentMethod": "CASH",
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "8801", "vehicleNumber": "NA-1-KHA-8801" },
                    "items": [
                        { "feeHeadId": "3", "amount": 500.0 },
                        { "feeHeadId": "21", "amount": 200.0 }
                    ]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(repeat_resp.status(), actix_web::http::StatusCode::CONFLICT);

        // BE-16: PUT /update/BillResource/{id} preserves receiptNumber when omitted or blank
        for receipt_patch in [None, Some("")] {
            let mut inner = serde_json::json!({
                "fiscalYear": current_fy,
                "status": "PAID",
                "billingDate": "2026-12-01",
                "paymentMethod": "CASH",
                "total": 1000.0,
                "sanghBranch": "Loadboard sthaniya",
                "vehicle": { "id": "8801", "vehicleNumber": "NA-1-KHA-8801" },
                "items": [{ "feeHeadId": "9", "amount": 1000.0 }]
            });
            if let Some(blank) = receipt_patch {
                inner["receiptNumber"] = serde_json::Value::String(blank.to_string());
            }
            let upd_resp = update(
                web::Path::from((ResourceName::BillResource, 50)),
                web::Json(DatabaseResource {
                    id: Some(50),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(inner),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                }),
                super_req(),
                s_data.clone(),
            )
            .await;
            assert_eq!(upd_resp.status(), actix_web::http::StatusCode::OK);
            let stored = s_data
                .cache
                .read()
                .await
                .read(ResourceName::BillResource, 50)
                .expect("bill 50 in cache");
            assert_eq!(
                stored.inner_content.as_ref().and_then(|v| v.get("receiptNumber")).and_then(|v| v.as_str()),
                Some("MAIN.77")
            );
        }

        // BE-29: VehicleCategoryResource name uniqueness (case-insensitive, tenant-scoped)
        let dup_create = write(
            web::Path::from(ResourceName::VehicleCategoryResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(serde_json::json!({
                    "name": "  heavy truck ",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(dup_create.status(), actix_web::http::StatusCode::CONFLICT);

        let other_tenant_create = write(
            web::Path::from(ResourceName::VehicleCategoryResource),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(serde_json::json!({
                    "name": "Heavy Truck",
                    "sanghBranch": "One Truck Sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("One Truck Sthaniya".to_string()),
            }),
            super_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(other_tenant_create.status(), actix_web::http::StatusCode::OK);

        let dup_update = update(
            web::Path::from((ResourceName::VehicleCategoryResource, 2)),
            web::Json(DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(serde_json::json!({
                    "name": "HEAVY TRUCK",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            admin_req(),
            s_data,
        )
        .await;
        assert_eq!(dup_update.status(), actix_web::http::StatusCode::CONFLICT);
    }

    #[actix_web::test]
    async fn test_setting_and_billing_entity_update_preserves_logo_url_and_sangh_branch() {
        let mut db_state = crate::access::test_helpers::MockDbState::default();
        db_state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(13),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": "Loadboard sthaniya",
                    "logoUrl": "/files/existing-logo.png",
                    "billing": { "arrears": { "monthlyPaid": { "feeHeadId": "148" } } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        db_state.seed(
            ResourceName::BillingEntityResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(serde_json::json!({
                    "Entity": "Narayani Sangh",
                    "Status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "logoUrl": "/files/entity-logo.png"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let (s_data, _db_guard) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(db_state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        let super_req = || make_req_with_role(Some(crate::roles::Roles::SuperAdmin));

        // 1. PUT SettingResource omitting logoUrl and sanghBranch preserves both
        let upd_keep = update(
            web::Path::from((ResourceName::SettingResource, 13)),
            web::Json(DatabaseResource {
                id: Some(13),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "billing": { "arrears": { "monthlyPaid": { "feeHeadId": "158" } } }
                })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_keep.status(), actix_web::http::StatusCode::OK);
        let setting_after_keep = s_data
            .cache
            .read()
            .await
            .read(ResourceName::SettingResource, 13)
            .expect("setting 13 in cache");
        assert_eq!(
            setting_after_keep.sangh_branch.as_deref(),
            Some("Loadboard sthaniya")
        );
        assert_eq!(
            setting_after_keep
                .inner_content
                .as_ref()
                .and_then(|v| v.get("logoUrl"))
                .and_then(serde_json::Value::as_str),
            Some("/files/existing-logo.png")
        );
        assert_eq!(
            setting_after_keep
                .inner_content
                .as_ref()
                .and_then(|v| v.get("sanghBranch"))
                .and_then(serde_json::Value::as_str),
            Some("Loadboard sthaniya")
        );

        // 2. PUT SettingResource with explicit "" clears logoUrl
        let upd_clear = update(
            web::Path::from((ResourceName::SettingResource, 13)),
            web::Json(DatabaseResource {
                id: Some(13),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "logoUrl": "",
                    "billing": { "arrears": { "monthlyPaid": { "feeHeadId": "158" } } }
                })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_clear.status(), actix_web::http::StatusCode::OK);
        let setting_after_clear = s_data
            .cache
            .read()
            .await
            .read(ResourceName::SettingResource, 13)
            .expect("setting 13 in cache");
        assert_eq!(
            setting_after_clear
                .inner_content
                .as_ref()
                .and_then(|v| v.get("logoUrl"))
                .and_then(serde_json::Value::as_str),
            Some("")
        );

        // 3. SuperAdmin PUT BillingEntityResource omitting sanghBranch preserves both column & inner_content.sanghBranch
        let upd_ent = update(
            web::Path::from((ResourceName::BillingEntityResource, 10)),
            web::Json(DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(serde_json::json!({
                    "Entity": "Narayani Sangh",
                    "Status": "ACTIVE",
                    "logoUrl": "/files/entity-logo-v2.png"
                })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_ent.status(), actix_web::http::StatusCode::OK);
        let ent_after = s_data
            .cache
            .read()
            .await
            .read(ResourceName::BillingEntityResource, 10)
            .expect("entity 10 in cache");
        assert_eq!(ent_after.sangh_branch.as_deref(), Some("Loadboard sthaniya"));
        assert_eq!(
            ent_after
                .inner_content
                .as_ref()
                .and_then(|v| v.get("sanghBranch"))
                .and_then(serde_json::Value::as_str),
            Some("Loadboard sthaniya")
        );
        assert_eq!(
            ent_after
                .inner_content
                .as_ref()
                .and_then(|v| v.get("logoUrl"))
                .and_then(serde_json::Value::as_str),
            Some("/files/entity-logo-v2.png")
        );
    }
}
