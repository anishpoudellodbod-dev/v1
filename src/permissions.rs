use crate::access::{PermissionError, PermissionErrorHttpExt};
use crate::audit::{self, AuditAction, AuditCategory, HttpAuditEvent};
use crate::cache::Cache;
use crate::resource::ResourceName;
use crate::roles::Roles;
use crate::ServerData;
use actix_web::{http::header::HeaderValue, http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse};
use compact_str::CompactString;
pub use narayani_auth::policy::*;
use parking_lot::RwLock as ParkingRwLock;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, OnceLock};

pub async fn find_all_role_policies_in_db(
    db: &crate::db::Database,
) -> Result<Vec<RolePermissionResource>, String> {
    let rows = db
        .read_all_resource(ResourceName::PermissionResource)
        .await
        .map_err(|e| format!("Failed to read PermissionResource table: {e:?}"))?;

    let mut policies = Vec::new();
    for row in rows {
        let Some(ref inner) = row.inner_content else {
            continue;
        };
        if is_role_permission_payload(inner) {
            if let Ok(parsed) = RolePermissionResource::from_database_resource(&row) {
                policies.push(parsed);
            }
        }
    }
    Ok(policies)
}

pub async fn find_role_policy_in_db(
    db: &crate::db::Database,
    tenant_id: &str,
    role: &str,
) -> Result<Option<RolePermissionResource>, String> {
    let target_tenant = normalize_tenant_id(tenant_id);
    let target_role = role.trim();
    let row_opt = db
        .find_permission_by_tenant_role(&target_tenant, target_role)
        .await
        .map_err(|e| format!("Failed to query PermissionResource policy: {e:?}"))?;
    let Some(row) = row_opt else {
        return Ok(None);
    };
    let parsed = RolePermissionResource::from_database_resource(&row)?;
    if normalize_tenant_id(&parsed.inner_content.tenant_id) == target_tenant
        && parsed.inner_content.role.eq_ignore_ascii_case(target_role)
    {
        Ok(Some(parsed))
    } else {
        Ok(None)
    }
}

pub async fn find_user_override_in_db(
    db: &crate::db::Database,
    tenant_id: &str,
    user_id: i32,
) -> Result<Option<UserPermissionOverrideResource>, String> {
    let target_tenant = normalize_tenant_id(tenant_id);
    let row_opt = db
        .find_user_permission_override(&target_tenant, user_id)
        .await
        .map_err(|e| format!("Failed to query user permission override: {e:?}"))?;
    let Some(row) = row_opt else {
        return Ok(None);
    };
    let parsed = UserPermissionOverrideResource::from_database_resource(&row)?;
    if normalize_tenant_id(&parsed.inner_content.tenant_id) == target_tenant
        && parsed.inner_content.user_id_i32() == Some(user_id)
    {
        Ok(Some(parsed))
    } else {
        Ok(None)
    }
}

/// Hydrates v1.0 role policies, per-user overrides, and legacy per-user `PermissionResource` rows from DB into `Cache`.
pub async fn hydrate_role_policies(s_data: &ServerData) -> usize {
    match s_data
        .db
        .read_all_resource(ResourceName::PermissionResource)
        .await
    {
        Ok(rows) => {
            let raw_rows = rows.clone();
            let mut policies = Vec::new();
            let mut user_overrides = Vec::new();
            let mut legacy_by_user = std::collections::HashMap::new();
            for row in rows {
                let Some(ref inner) = row.inner_content else {
                    continue;
                };
                if is_user_permission_override_payload(inner) {
                    if let Ok(parsed) = UserPermissionOverrideResource::from_database_resource(&row) {
                        user_overrides.push(parsed);
                    }
                } else if is_role_permission_payload(inner) {
                    if let Ok(parsed) = RolePermissionResource::from_database_resource(&row) {
                        policies.push(parsed);
                    }
                } else if let Some(uid) = crate::access::extract_permission_user_id(inner) {
                    legacy_by_user.insert(uid, row);
                }
            }
            let count = policies.len();
            s_data.cache.write().await.replace_hydrated_permissions_with_raw(
                raw_rows,
                policies,
                user_overrides,
                legacy_by_user,
            );
            count
        }
        Err(err) => {
            eprintln!("Failed to hydrate v1.0 role policies: {err}");
            0
        }
    }
}

/// Validates, enforces uniqueness per `(tenantId, role)`, persists to DB, and updates `Cache`.
pub async fn create_role_policy_in_db(
    s_data: &ServerData,
    mut policy: RolePermissionPolicy,
    external_content: Option<Value>,
) -> Result<RolePermissionResource, PermissionError> {
    normalize_and_validate_policy(&mut policy)
        .map_err(|errs| PermissionError::BadRequest(errs.join("; ")))?;

    let existing = find_role_policy_in_db(&s_data.db, &policy.tenant_id, &policy.role)
        .await
        .map_err(PermissionError::Internal)?;
    if let Some(found) = existing {
        return Err(PermissionError::Conflict(format!(
            "PermissionResource already exists for tenant '{}' and role '{}' (id: {:?})",
            policy.tenant_id, policy.role, found.id
        )));
    }

    let draft = RolePermissionResource {
        id: None,
        resource_name: ResourceName::PermissionResource,
        inner_content: policy,
        external_content,
    };
    let perm_id = s_data
        .db
        .create_resource(ResourceName::PermissionResource, draft.to_database_resource())
        .await
        .map_err(|e| PermissionError::Internal(format!("Failed to create PermissionResource: {e:?}")))?;

    let created = RolePermissionResource {
        id: Some(perm_id),
        ..draft
    };
    s_data.cache.write().await.upsert_role_policy(created.clone());
    Ok(created)
}

/// Validates and updates an existing v1.0 `RolePermissionResource` by row `id`, syncing `Cache`.
pub async fn update_role_policy_in_db(
    s_data: &ServerData,
    id: i32,
    mut policy: RolePermissionPolicy,
    external_content: Option<Value>,
) -> Result<(Option<RolePermissionPolicy>, RolePermissionResource), PermissionError> {
    normalize_and_validate_policy(&mut policy)
        .map_err(|errs| PermissionError::BadRequest(errs.join("; ")))?;

    let all = find_all_role_policies_in_db(&s_data.db)
        .await
        .map_err(PermissionError::Internal)?;

    let before = all
        .iter()
        .find(|p| p.id == Some(id))
        .map(|p| p.inner_content.clone());

    if let Some(conflict) = all.iter().find(|p| {
        p.id != Some(id)
            && normalize_tenant_id(&p.inner_content.tenant_id) == policy.tenant_id
            && p.inner_content.role.eq_ignore_ascii_case(&policy.role)
    }) {
        return Err(PermissionError::Conflict(format!(
            "PermissionResource already exists for tenant '{}' and role '{}' (id: {:?})",
            policy.tenant_id, policy.role, conflict.id
        )));
    }

    let updated = RolePermissionResource {
        id: Some(id),
        resource_name: ResourceName::PermissionResource,
        inner_content: policy,
        external_content,
    };
    s_data
        .db
        .update_resource(
            ResourceName::PermissionResource,
            id,
            updated.to_database_resource(),
        )
        .await
        .map_err(|e| {
            PermissionError::Internal(format!("Failed to update PermissionResource {id}: {e:?}"))
        })?;

    {
        let mut cache = s_data.cache.write().await;
        cache.remove_role_policy_by_id(id);
        cache.upsert_role_policy(updated.clone());
    }

    Ok((before, updated))
}


#[inline]
fn header_trimmed_str(val: &HeaderValue) -> Option<&str> {
    let trimmed = val.as_bytes().trim_ascii();
    if trimmed.is_empty() {
        None
    } else {
        std::str::from_utf8(trimmed).ok()
    }
}

#[inline]
pub fn extract_branch_id_from_req(req: &HttpRequest) -> Option<i64> {
    req.headers()
        .get("X-Branch-Id")
        .and_then(header_trimmed_str)
        .and_then(|s| s.parse::<i64>().ok())
}

fn resolve_tenant_from_cache(cache: &Cache) -> Option<String> {
    let settings = cache.read_all(ResourceName::SettingResource).ok()?;
    for setting in settings {
        if let Some(ref inner) = setting.inner_content {
            if let Some(raw_branch) = crate::access::extract_sangh_branch(inner) {
                let slug = normalize_tenant_id(&raw_branch);
                if !slug.is_empty() {
                    return Some(slug);
                }
            }
        }
    }
    None
}

fn resolve_request_tenant_id_from_req(req: Option<&HttpRequest>) -> Option<String> {
    let r = req?;
    let sangh_hdr = r
        .headers()
        .get("X-Sangh-Branch")
        .and_then(header_trimmed_str);
    let tid_hdr = r.headers().get("X-Tenant-Id").and_then(header_trimmed_str);
    let paired_hdr = narayani_core::resolve_tenant_header_pair(sangh_hdr, tid_hdr);
    let hdr_raw = paired_hdr
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !narayani_core::is_all_branches_token(s));

    let ext = r.extensions();
    let claims_opt = ext.get::<crate::auth::Claims>();
    let allow_header_override = claims_opt.is_none_or(|c| c.has_all_branches());

    if allow_header_override {
        if let Some(raw_hdr) = hdr_raw {
            let slug = normalize_tenant_id(raw_hdr);
            if !slug.is_empty() {
                return Some(slug);
            }
        }
    }

    if let Some(claims) = claims_opt {
        if !claims.has_all_branches() {
            if let Some(sb) = claims.effective_sangh_branch() {
                if let Some(raw_hdr) = hdr_raw {
                    if narayani_core::sangh_branch_list_matches(sb, raw_hdr) {
                        let slug = normalize_tenant_id(raw_hdr);
                        if !slug.is_empty() {
                            return Some(slug);
                        }
                    }
                }
                if let Some(primary) = narayani_core::primary_sangh_branch(sb) {
                    let slug = normalize_tenant_id(&primary);
                    if !slug.is_empty() {
                        return Some(slug);
                    }
                }
            }
        }
        if let Some(t) = claims
            .tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|t| {
                !t.is_empty()
                    && !t.eq_ignore_ascii_case("default")
                    && !t.eq_ignore_ascii_case("platform")
                    && !narayani_core::is_all_branches_token(t)
            })
        {
            let slug = normalize_tenant_id(t);
            if !slug.is_empty() {
                return Some(slug);
            }
        }
    }

    None
}

/// Synchronously resolves the tenant slug for a request using an already-held `&Cache` lock.
pub fn resolve_request_tenant_id_from_cache(req: Option<&HttpRequest>, cache: &Cache) -> String {
    resolve_request_tenant_id_from_req(req)
        .or_else(|| resolve_tenant_from_cache(cache))
        .unwrap_or_else(|| "default".to_string())
}

/// Resolves the tenant slug for a request.
/// Header overrides (`X-Tenant-Id` / `X-Sangh-Branch`) are accepted only for unauthenticated
/// unit-test requests, authenticated `SuperAdmin` callers, `allBranches` callers, or when matching
/// one of a multi-branch caller's assigned branches.
pub async fn resolve_request_tenant_id(req: Option<&HttpRequest>, s_data: &ServerData) -> String {
    if let Some(resolved) = resolve_request_tenant_id_from_req(req) {
        return resolved;
    }

    let t_opt = {
        let cache = match s_data.cache.try_read() {
            Ok(g) => g,
            Err(_) => s_data.cache.read().await,
        };
        resolve_tenant_from_cache(&cache)
    };
    if let Some(t) = t_opt {
        return t;
    }

    "default".to_string()
}

#[derive(Debug, Clone)]
struct CallerSnapshot {
    sub: String,
    user_id: Option<i32>,
    base_role: Roles,
    role_name: String,
    is_super_admin: bool,
    has_all_branches: bool,
    sangh_branch: Option<String>,
    claim_branch_id: Option<String>,
}

fn extract_caller_snapshot(req: &HttpRequest) -> Option<CallerSnapshot> {
    let ext = req.extensions();
    ext.get::<crate::auth::Claims>().map(|c| CallerSnapshot {
        sub: c.sub.clone(),
        user_id: c.user_id,
        base_role: c.role.clone(),
        role_name: c.effective_role_name(),
        is_super_admin: c.is_super_admin(),
        has_all_branches: c.has_all_branches(),
        sangh_branch: c.sangh_branch.clone(),
        claim_branch_id: c
            .branch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from),
    })
}

pub fn resolve_user_branch_id_from_value(inner: &Value) -> Option<String> {
    for key in ["branchId", "branch_id"] {
        if let Some(id) = narayani_core::extract_string_or_int(inner.get(key)) {
            let t = id.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    if let Some(branch_val) = inner.get("branch") {
        if let Some(id) = narayani_core::extract_string_or_int(branch_val.get("id").or(Some(branch_val))) {
            let t = id.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    None
}

#[inline]
fn resolve_caller_assigned_branch_id_from_derived(
    claims: &crate::auth::Claims,
    derived: &narayani_storage::DerivedReadIndexes,
) -> Option<String> {
    if let Some(user_arc) = derived
        .user_directory
        .find_user(claims.user_id, &claims.sub)
    {
        return user_arc
            .inner_content
            .as_ref()
            .and_then(resolve_user_branch_id_from_value);
    }
    claims
        .branch_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

pub fn resolve_caller_assigned_branch_id_from_cache(
    claims: &crate::auth::Claims,
    cache: &Cache,
) -> Option<String> {
    if let Some(user_arc) = cache
        .derived()
        .user_directory
        .find_user(claims.user_id, &claims.sub)
    {
        return user_arc
            .inner_content
            .as_ref()
            .and_then(resolve_user_branch_id_from_value);
    }
    if let Some(uid) = claims.user_id {
        if let Some(user_row) = cache.read_ref(ResourceName::UserResource, uid) {
            return user_row
                .inner_content
                .as_ref()
                .and_then(resolve_user_branch_id_from_value);
        }
    }
    claims
        .branch_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MissingAccessInfo {
    pub access_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub required_permission: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_role: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_roles: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_branches: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccessDeniedBody {
    pub success: bool,
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_permission: Option<String>,
    pub missing_access: MissingAccessInfo,
    pub support_contact: String,
    pub support_guidance: String,
}

pub fn support_contact_for_roles(required_roles: &[Roles]) -> &'static str {
    if !required_roles.is_empty() && required_roles.iter().all(|r| *r == Roles::SuperAdmin) {
        "SuperAdmin"
    } else {
        "Admin or SuperAdmin"
    }
}

pub fn support_contact_for_permission(
    resource: &str,
    action_name: &str,
    denial_code: Option<&PolicyDenialCode>,
) -> &'static str {
    if matches!(
        denial_code,
        Some(PolicyDenialCode::SystemImmutableResource | PolicyDenialCode::TenantMismatch)
    ) {
        return "SuperAdmin";
    }
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let norm_act = normalize_action_token(action_name);
    if matches!(
        canon_res,
        "ActionLogsResource" | "AuditTrailResource" | "CacheResource"
    ) {
        return "SuperAdmin";
    }
    if canon_res == "PermissionResource"
        && matches!(
            norm_act.as_str(),
            action::CREATE | action::UPDATE | action::DELETE | action::ASSIGN | action::REPAIR_ACCESS_CONTROL
        )
    {
        return "SuperAdmin";
    }
    if canon_res == "BranchResource"
        && matches!(norm_act.as_str(), action::CREATE | action::UPDATE | action::DELETE)
    {
        return "SuperAdmin";
    }
    if norm_act == action::DELETE {
        return "SuperAdmin";
    }
    "Admin or SuperAdmin"
}

fn support_guidance_for(contact: &str, requested: &str) -> String {
    format!(
        "Ask a {} for support to grant or verify {}.",
        contact, requested
    )
}

#[cold]
#[inline(never)]
pub fn build_unauthorized_body(
    code: &str,
    reason: &str,
    endpoint: Option<String>,
    required_access: &str,
) -> AccessDeniedBody {
    let support_contact = "Admin or SuperAdmin".to_string();
    let support_guidance = format!(
        "Log in with an authorized account or contact an {} for access support ({}).",
        support_contact, required_access
    );
    let message = format!("Unauthorized ({}): {} {}", required_access, reason, support_guidance);
    AccessDeniedBody {
        success: false,
        code: code.to_string(),
        message,
        required_permission: Some(required_access.to_string()),
        missing_access: MissingAccessInfo {
            access_type: "authentication".to_string(),
            required_permission: Some(required_access.to_string()),
            resource: None,
            action: None,
            current_role: None,
            required_roles: Vec::new(),
            tenant_id: None,
            requested_branch: None,
            allowed_branches: Vec::new(),
            endpoint,
            reason: reason.to_string(),
        },
        support_contact,
        support_guidance,
    }
}

#[cold]
#[inline(never)]
pub fn build_role_denied_body(
    current_role: Option<&str>,
    required_roles: &[Roles],
    endpoint: Option<String>,
    resource: Option<&str>,
    action_name: Option<&str>,
    custom_reason: Option<&str>,
) -> AccessDeniedBody {
    let contact = support_contact_for_roles(required_roles);
    let role_names: Vec<String> = if required_roles.is_empty() {
        vec!["SuperAdmin".to_string()]
    } else {
        required_roles.iter().map(|r| String::from(r.clone())).collect()
    };
    let req_roles_label = role_names.join(" or ");
    let current_label = current_role
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let required_perm = match (resource, action_name) {
        (Some(r), Some(a)) => Some(format!("{}:{}", r, normalize_action_token(a))),
        _ => None,
    };
    let target_desc = match (&required_perm, &endpoint) {
        (Some(p), _) => format!("{} access (required for {})", req_roles_label, p),
        (None, Some(ep)) => format!("{} role access (required for {})", req_roles_label, ep),
        (None, None) => format!("{} role access", req_roles_label),
    };
    let reason = custom_reason.map(String::from).unwrap_or_else(|| {
        match &current_label {
            Some(cur) => format!(
                "Your current role '{}' does not have {}",
                cur, target_desc
            ),
            None => format!("Missing {}", target_desc),
        }
    });
    let support_guidance = support_guidance_for(contact, &target_desc);
    let message = format!("Access denied: {}. {}", reason, support_guidance);
    AccessDeniedBody {
        success: false,
        code: "INSUFFICIENT_ROLE".to_string(),
        message,
        required_permission: required_perm.clone(),
        missing_access: MissingAccessInfo {
            access_type: "role".to_string(),
            required_permission: required_perm,
            resource: resource.map(String::from),
            action: action_name.map(normalize_action_token),
            current_role: current_label,
            required_roles: role_names,
            tenant_id: None,
            requested_branch: None,
            allowed_branches: Vec::new(),
            endpoint,
            reason,
        },
        support_contact: contact.to_string(),
        support_guidance,
    }
}

#[cold]
#[inline(never)]
pub fn build_tenant_denied_body(
    reason: &str,
    resource: Option<&str>,
    action_name: Option<&str>,
    requested_branch: Option<String>,
    allowed_branches: Vec<String>,
    super_admin_only: bool,
) -> AccessDeniedBody {
    let contact = if super_admin_only {
        "SuperAdmin"
    } else {
        "Admin or SuperAdmin"
    };
    let req_perm = match (resource, action_name) {
        (Some(r), Some(a)) => Some(format!("{}:{}", r, normalize_action_token(a))),
        _ => None,
    };
    let request_desc = match &requested_branch {
        Some(b) => format!("access to sanghBranch/branch '{}'", b),
        None => "tenant/branch scope permission".to_string(),
    };
    let support_guidance = support_guidance_for(contact, &request_desc);
    let message = if reason.to_ascii_lowercase().contains("superadmin")
        || reason.to_ascii_lowercase().contains("admin")
    {
        format!("{} {}", reason, support_guidance)
    } else {
        format!("{} {}", reason, support_guidance)
    };
    AccessDeniedBody {
        success: false,
        code: "TENANT_OR_BRANCH_FORBIDDEN".to_string(),
        message,
        required_permission: req_perm.clone(),
        missing_access: MissingAccessInfo {
            access_type: "tenant_scope".to_string(),
            required_permission: req_perm,
            resource: resource.map(String::from),
            action: action_name.map(normalize_action_token),
            current_role: None,
            required_roles: if super_admin_only {
                vec!["SuperAdmin".to_string()]
            } else {
                Vec::new()
            },
            tenant_id: None,
            requested_branch,
            allowed_branches,
            endpoint: None,
            reason: reason.to_string(),
        },
        support_contact: contact.to_string(),
        support_guidance,
    }
}

#[cold]
#[inline(never)]
pub fn build_feature_denied_body(
    reason: &str,
    resource: &str,
    setting_hint: &str,
) -> AccessDeniedBody {
    let support_contact = "Admin or SuperAdmin".to_string();
    let support_guidance = support_guidance_for(&support_contact, setting_hint);
    let message = format!("Access denied: {}. {}", reason, support_guidance);
    AccessDeniedBody {
        success: false,
        code: "FEATURE_DISABLED".to_string(),
        message,
        required_permission: Some(setting_hint.to_string()),
        missing_access: MissingAccessInfo {
            access_type: "setting_feature".to_string(),
            required_permission: Some(setting_hint.to_string()),
            resource: Some(resource.to_string()),
            action: None,
            current_role: None,
            required_roles: Vec::new(),
            tenant_id: None,
            requested_branch: None,
            allowed_branches: Vec::new(),
            endpoint: None,
            reason: reason.to_string(),
        },
        support_contact,
        support_guidance,
    }
}

#[cold]
#[inline(never)]
pub fn build_route_denied_body(
    current_role: Option<&str>,
    endpoint: &str,
    allowed_routes: &[String],
) -> AccessDeniedBody {
    let contact = "Admin or SuperAdmin".to_string();
    let routes_label = if allowed_routes.is_empty() {
        "none".to_string()
    } else {
        allowed_routes.join(", ")
    };
    let reason = format!(
        "This account is restricted to route(s) [{}] and is not permitted to access '{}'.",
        routes_label, endpoint
    );
    let guidance = support_guidance_for(&contact, &format!("access to route '{}'", endpoint));
    let message = format!("Access denied: {} {}", reason, guidance);
    AccessDeniedBody {
        success: false,
        code: "ROUTE_ACCESS_RESTRICTED".to_string(),
        message,
        required_permission: Some(format!("route access for {}", endpoint)),
        missing_access: MissingAccessInfo {
            access_type: "route_scope".to_string(),
            required_permission: Some(format!("route access for {}", endpoint)),
            resource: None,
            action: None,
            current_role: current_role
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from),
            required_roles: Vec::new(),
            tenant_id: None,
            requested_branch: None,
            allowed_branches: Vec::new(),
            endpoint: Some(endpoint.to_string()),
            reason,
        },
        support_contact: contact,
        support_guidance: guidance,
    }
}

#[cold]
#[inline(never)]
pub fn unauthorized_response(body: AccessDeniedBody) -> HttpResponse {
    HttpResponse::Unauthorized().json(body)
}

#[cold]
#[inline(never)]
pub fn forbidden_response(body: AccessDeniedBody) -> HttpResponse {
    HttpResponse::Forbidden().json(body)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionCheckOutcome {
    /// No v1.0 role policies are configured for the tenant yet; callers fall back to legacy RBAC.
    FallbackLegacy,
    Allowed {
        audit_required: bool,
        tenant_id: String,
        role: String,
        super_admin: bool,
    },
    Denied {
        code: String,
        message: String,
        tenant_id: String,
        role: String,
        missing_access: MissingAccessInfo,
        support_contact: String,
        support_guidance: String,
    },
}

impl PermissionCheckOutcome {
    pub fn denied_body(&self) -> Option<AccessDeniedBody> {
        match self {
            Self::Denied {
                code,
                message,
                missing_access,
                support_contact,
                support_guidance,
                ..
            } => Some(AccessDeniedBody {
                success: false,
                code: code.clone(),
                message: message.clone(),
                required_permission: missing_access.required_permission.clone(),
                missing_access: missing_access.clone(),
                support_contact: support_contact.clone(),
                support_guidance: support_guidance.clone(),
            }),
            _ => None,
        }
    }
}

#[cold]
#[inline(never)]
fn emit_access_denied_audit(
    req: &HttpRequest,
    tenant_id: &str,
    role: &str,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
    reason: &str,
) {
    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(req),
        category: AuditCategory::AccessControl,
        action: AuditAction::AccessDenied,
        status_code: StatusCode::FORBIDDEN.as_u16(),
        resource_name: Some(resource.to_string()),
        summary: reason.to_string(),
        branch_override: Some(tenant_id.to_string()),
        actor_role_override: Some(role.to_string()),
        metadata: Some(serde_json::json!({
            "tenantId": tenant_id,
            "role": role,
            "requestedAction": action_name,
            "branchId": branch,
            "reason": reason,
        })),
        ..Default::default()
    });
}

#[derive(Debug, Clone)]
pub enum EffectiveResolutionState {
    FallbackLegacy,
    MissingPolicy { tenant_id: String, role: String },
    Resolved(EffectivePermissionPolicy),
}

pub fn resolve_effective_state_from_cache(
    req: &HttpRequest,
    cache: &Cache,
    tenant_override: Option<&str>,
) -> EffectiveResolutionState {
    let ext = req.extensions();
    let Some(claims) = ext.get::<crate::auth::Claims>() else {
        return EffectiveResolutionState::FallbackLegacy;
    };
    let tenant_id = tenant_override
        .map(normalize_tenant_id)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| resolve_request_tenant_id_from_cache(Some(req), cache));
    let assigned_branch_id = resolve_caller_assigned_branch_id_from_cache(claims, cache);
    let role_name = claims.effective_role_name();

    if claims.is_super_admin() || is_super_admin_role(&role_name) {
        return EffectiveResolutionState::Resolved(resolve_effective_policy(
            &tenant_id,
            claims.user_id,
            PLATFORM_SUPER_ADMIN_ROLE,
            assigned_branch_id.as_deref(),
            None,
            None,
        ));
    }

    let has_v1 = cache.has_role_policies_for_tenant(&tenant_id)
        || cache.has_user_overrides_for_tenant(&tenant_id);
    if !has_v1 {
        return EffectiveResolutionState::FallbackLegacy;
    }

    let role_policy_opt = cache.get_role_policy(&tenant_id, &role_name);
    let user_override_opt = claims
        .user_id
        .and_then(|uid| cache.get_user_permission_override(&tenant_id, uid));

    if role_policy_opt.is_none()
        && user_override_opt.is_none()
        && synthesize_safe_role_baseline(&tenant_id, &role_name).is_none()
    {
        return EffectiveResolutionState::MissingPolicy {
            tenant_id,
            role: role_name,
        };
    }

    EffectiveResolutionState::Resolved(resolve_effective_policy(
        &tenant_id,
        claims.user_id,
        &role_name,
        assigned_branch_id.as_deref(),
        role_policy_opt.map(|r| &r.inner_content),
        user_override_opt.map(|o| &o.inner_content),
    ))
}

pub fn resolve_effective_policy_from_cache(
    req: &HttpRequest,
    cache: &Cache,
    tenant_override: Option<&str>,
) -> Option<EffectivePermissionPolicy> {
    match resolve_effective_state_from_cache(req, cache, tenant_override) {
        EffectiveResolutionState::Resolved(eff) => Some(eff),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct EffectiveBillBranchFilter {
    pub branch_scope: String,
    pub empty: bool,
    pub allowed_ids: Vec<String>,
    pub allowed_names_lower: std::collections::HashSet<String>,
    pub cache_fp: String,
}

impl EffectiveBillBranchFilter {
    pub fn allows_bill_resource(&self, bill: &crate::resource::DatabaseResource) -> bool {
        if self.empty {
            return false;
        }
        let Some(inner) = bill.inner_content.as_ref() else {
            return false;
        };
        if let Some(bid) = extract_branch_id_from_value(inner) {
            let b_str = bid.to_string();
            return self.allowed_ids.iter().any(|allowed| allowed.trim() == b_str);
        }
        if let Some(b_str) = inner
            .get("branchId")
            .or_else(|| inner.get("branch_id"))
            .or_else(|| inner.get("branch").and_then(|b| b.get("id")))
            .and_then(|v| narayani_core::extract_string_or_int(Some(v)))
        {
            let t = b_str.trim();
            if !t.is_empty() {
                return self.allowed_ids.iter().any(|allowed| allowed.trim() == t);
            }
        }
        if let Some(bname) = inner
            .get("branchName")
            .or_else(|| inner.get("branch").and_then(|b| b.get("name")))
            .and_then(Value::as_str)
        {
            let norm = narayani_core::normalize_key(bname);
            if !norm.is_empty() {
                return self.allowed_names_lower.contains(&norm);
            }
        }
        false
    }
}

/// Returns `Some(filter)` when the caller has an active non-`ALL_BRANCHES` effective policy
/// restricting which branches' bills they may view or mutate. Returns `None` for SuperAdmin,
/// `ALL_BRANCHES`, or legacy fallback mode.
pub fn resolve_effective_bill_branch_filter(
    req: &HttpRequest,
    cache: &Cache,
) -> Option<EffectiveBillBranchFilter> {
    let eff = resolve_effective_policy_from_cache(req, cache, None)?;
    if eff.super_admin
        || eff.branch_scope == "ALL_BRANCHES"
        || eff.branch_ids.iter().any(|b| b.trim() == "*")
    {
        return None;
    }

    let mut allowed_names_lower = std::collections::HashSet::new();
    for bid in &eff.branch_ids {
        if let Some(bdef) = cache.report_index.branches_by_id.get(bid.as_str()) {
            if !bdef.name_lower.is_empty() {
                allowed_names_lower.insert(bdef.name_lower.clone());
            }
        } else if let Ok(branch_rows) = cache.read_all(ResourceName::BranchResource) {
            for br in branch_rows {
                let row_id = br.id.map(|i| i.to_string()).or_else(|| {
                    br.inner_content
                        .as_ref()
                        .and_then(|i| narayani_core::extract_string_or_int(i.get("id")))
                });
                if row_id.as_deref() == Some(bid.as_str()) {
                    if let Some(name) = br
                        .inner_content
                        .as_ref()
                        .and_then(|i| i.get("name").or_else(|| i.get("branchName")))
                        .and_then(Value::as_str)
                    {
                        let nl = narayani_core::normalize_key(name);
                        if !nl.is_empty() {
                            allowed_names_lower.insert(nl);
                        }
                    }
                }
            }
        }
    }

    let empty = eff.branch_ids.is_empty();
    let perm_ver = cache.resource_version(ResourceName::PermissionResource);
    let cache_fp = format!("{}:{}:{}", perm_ver, eff.branch_scope, eff.branch_ids.join(","));
    Some(EffectiveBillBranchFilter {
        branch_scope: eff.branch_scope,
        empty,
        allowed_ids: eff.branch_ids,
        allowed_names_lower,
        cache_fp,
    })
}

/// C1 (`BE-15`): On tenant-scoped bill-read routes (excluding `/api/integrations/lodbod/*`),
/// default `User`/`Operator` reads ALL branches within the user's tenant scope (`None`)
/// unless an Admin explicitly restricts `branchScope` via an active per-user override to
/// `OWN_BRANCH` or `SPECIFIC_BRANCHES`.
pub fn resolve_effective_bill_read_branch_filter(
    req: &HttpRequest,
    cache: &Cache,
) -> Option<EffectiveBillBranchFilter> {
    let claims = req.extensions().get::<crate::auth::Claims>().cloned()?;
    if claims.is_super_admin()
        || narayani_auth::is_super_admin_role(&claims.effective_role_name())
    {
        return None;
    }
    let tenant_id = resolve_request_tenant_id_from_cache(Some(req), cache);
    let user_override_opt = claims
        .user_id
        .and_then(|uid| cache.get_user_permission_override(&tenant_id, uid));
    let explicit_branch_restriction = user_override_opt
        .filter(|ov| !ov.inner_content.status.eq_ignore_ascii_case("INACTIVE"))
        .and_then(|ov| narayani_auth::BranchScope::parse_str(&ov.inner_content.branch_scope))
        .is_some_and(|s| {
            matches!(
                s,
                narayani_auth::BranchScope::OwnBranch
                    | narayani_auth::BranchScope::SpecificBranches
            )
        });
    if !explicit_branch_restriction {
        return None;
    }
    resolve_effective_bill_branch_filter(req, cache)
}

const MAX_AUTHZ_RESULT_CACHE_ENTRIES: usize = 4096;

#[inline]
fn perm_snapshot_cache_disabled() -> bool {
    std::env::var_os("DISABLE_PERM_SNAPSHOT_CACHE").is_some_and(|v| v == "1")
}

#[inline]
fn neg_authz_cache_disabled() -> bool {
    std::env::var_os("DISABLE_NEG_AUTHZ_CACHE").is_some_and(|v| v == "1")
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AuthzResultCacheKey {
    cache_instance_id: u64,
    perm_version: u64,
    user_version: u64,
    has_claims: bool,
    tenant_id: CompactString,
    role_name: CompactString,
    user_id: Option<i32>,
    assigned_branch_id: Option<CompactString>,
    resource: CompactString,
    action: CompactString,
    branch_id: Option<i64>,
}

#[derive(Debug, Clone)]
struct CachedDeniedPayload {
    code: String,
    message: String,
    missing_access: MissingAccessInfo,
    support_contact: String,
    support_guidance: String,
}

#[derive(Debug, Clone)]
enum CachedAuthzOutcome {
    FallbackLegacy,
    Allowed {
        audit_required: bool,
        super_admin: bool,
    },
    Denied(Arc<CachedDeniedPayload>),
}

#[derive(Default)]
struct AuthzResultCacheInner {
    map: FxHashMap<AuthzResultCacheKey, CachedAuthzOutcome>,
    order: VecDeque<AuthzResultCacheKey>,
}

static AUTHZ_RESULT_CACHE: OnceLock<ParkingRwLock<AuthzResultCacheInner>> = OnceLock::new();

#[inline]
fn authz_result_cache() -> &'static ParkingRwLock<AuthzResultCacheInner> {
    AUTHZ_RESULT_CACHE.get_or_init(|| ParkingRwLock::new(AuthzResultCacheInner::default()))
}

fn authz_cache_get(key: &AuthzResultCacheKey) -> Option<CachedAuthzOutcome> {
    if neg_authz_cache_disabled() {
        return None;
    }
    authz_result_cache().read().map.get(key).cloned()
}

fn authz_cache_insert(key: AuthzResultCacheKey, val: CachedAuthzOutcome) {
    if neg_authz_cache_disabled() {
        return;
    }
    let mut guard = authz_result_cache().write();
    if guard.map.contains_key(&key) {
        guard.map.insert(key, val);
        return;
    }
    while guard.map.len() >= MAX_AUTHZ_RESULT_CACHE_ENTRIES {
        if let Some(evict) = guard.order.pop_front() {
            guard.map.remove(&evict);
        } else {
            guard.map.clear();
            break;
        }
    }
    guard.order.push_back(key.clone());
    guard.map.insert(key, val);
}

#[cold]
#[inline(never)]
fn materialize_denied_from_cache(
    req: &HttpRequest,
    tenant_id: &str,
    role_name: &str,
    canon_res: &str,
    norm_act: &str,
    branch: Option<i64>,
    emit_audit: bool,
    cached: &CachedDeniedPayload,
) -> PermissionCheckOutcome {
    if emit_audit {
        emit_access_denied_audit(
            req,
            tenant_id,
            role_name,
            canon_res,
            norm_act,
            branch,
            &cached.message,
        );
    }
    let mut missing = cached.missing_access.clone();
    missing.endpoint = Some(format!("{} {}", req.method(), req.path()));
    PermissionCheckOutcome::Denied {
        code: cached.code.clone(),
        message: cached.message.clone(),
        tenant_id: tenant_id.to_string(),
        role: role_name.to_string(),
        missing_access: missing,
        support_contact: cached.support_contact.clone(),
        support_guidance: cached.support_guidance.clone(),
    }
}

#[cold]
#[inline(never)]
fn build_super_admin_immutable_denial(
    req: &HttpRequest,
    tenant_id: &str,
    role_name: &str,
    canon_res: &str,
    norm_act: &str,
    branch: Option<i64>,
) -> CachedDeniedPayload {
    let req_perm = format!("{}:{}", canon_res, norm_act);
    let contact = "SuperAdmin".to_string();
    let reason = format!(
        "System resource '{}' forbids '{}' even for Platform SuperAdmin because audit/log records are immutable",
        canon_res, norm_act
    );
    let guidance = support_guidance_for(
        &contact,
        &format!("read/export access instead of '{}'", req_perm),
    );
    let msg = format!("Access denied: {}. {}", reason, guidance);
    CachedDeniedPayload {
        code: "SYSTEM_IMMUTABLE_RESOURCE".to_string(),
        message: msg,
        missing_access: MissingAccessInfo {
            access_type: "system_restriction".to_string(),
            required_permission: Some(req_perm),
            resource: Some(canon_res.to_string()),
            action: Some(norm_act.to_string()),
            current_role: Some(role_name.to_string()),
            required_roles: Vec::new(),
            tenant_id: Some(tenant_id.to_string()),
            requested_branch: branch.map(|b| b.to_string()),
            allowed_branches: Vec::new(),
            endpoint: Some(format!("{} {}", req.method(), req.path())),
            reason,
        },
        support_contact: contact,
        support_guidance: guidance,
    }
}

#[cold]
#[inline(never)]
fn build_missing_claims_denial(
    req: &HttpRequest,
    tenant_id: &str,
    canon_res: &str,
    norm_act: &str,
    branch: Option<i64>,
) -> CachedDeniedPayload {
    let req_perm = format!("{}:{}", canon_res, norm_act);
    let contact = support_contact_for_permission(canon_res, norm_act, None).to_string();
    let reason = format!(
        "Missing authenticated session/claims for '{}' on tenant '{}'",
        req_perm, tenant_id
    );
    let guidance = support_guidance_for(
        &contact,
        &format!("authenticated access with '{}'", req_perm),
    );
    let msg = format!("Access denied: {}. {}", reason, guidance);
    CachedDeniedPayload {
        code: "MISSING_AUTH_CLAIMS".to_string(),
        message: msg,
        missing_access: MissingAccessInfo {
            access_type: "authentication".to_string(),
            required_permission: Some(req_perm),
            resource: Some(canon_res.to_string()),
            action: Some(norm_act.to_string()),
            current_role: Some("Anonymous".to_string()),
            required_roles: Vec::new(),
            tenant_id: Some(tenant_id.to_string()),
            requested_branch: branch.map(|b| b.to_string()),
            allowed_branches: Vec::new(),
            endpoint: Some(format!("{} {}", req.method(), req.path())),
            reason,
        },
        support_contact: contact,
        support_guidance: guidance,
    }
}

#[cold]
#[inline(never)]
fn build_missing_policy_denial(
    req: &HttpRequest,
    tenant_id: &str,
    role_name: &str,
    canon_res: &str,
    norm_act: &str,
    branch: Option<i64>,
) -> CachedDeniedPayload {
    let req_perm = format!("{}:{}", canon_res, norm_act);
    let contact = support_contact_for_permission(canon_res, norm_act, None).to_string();
    let reason = format!(
        "No PermissionResource policy is configured for role '{}' on tenant '{}' (required for '{}')",
        role_name, tenant_id, req_perm
    );
    let guidance = support_guidance_for(
        &contact,
        &format!(
            "a PermissionResource policy granting '{}' to role '{}'",
            req_perm, role_name
        ),
    );
    let msg = format!("Access denied: {}. {}", reason, guidance);
    CachedDeniedPayload {
        code: "MISSING_ROLE_POLICY".to_string(),
        message: msg,
        missing_access: MissingAccessInfo {
            access_type: "permission".to_string(),
            required_permission: Some(req_perm),
            resource: Some(canon_res.to_string()),
            action: Some(norm_act.to_string()),
            current_role: Some(role_name.to_string()),
            required_roles: Vec::new(),
            tenant_id: Some(tenant_id.to_string()),
            requested_branch: branch.map(|b| b.to_string()),
            allowed_branches: Vec::new(),
            endpoint: Some(format!("{} {}", req.method(), req.path())),
            reason,
        },
        support_contact: contact,
        support_guidance: guidance,
    }
}

#[cold]
#[inline(never)]
fn build_policy_denial_payload(
    req: &HttpRequest,
    tenant_id: &str,
    canon_res: &str,
    norm_act: &str,
    branch: Option<i64>,
    denial: narayani_auth::PolicyDenialDetail,
) -> CachedDeniedPayload {
    let contact =
        support_contact_for_permission(canon_res, norm_act, Some(&denial.code)).to_string();
    let allowed_branch_strs: Vec<String> = denial
        .allowed_branch_ids
        .iter()
        .map(|b| b.to_string())
        .collect();
    let (code_str, reason, requested_help) = match denial.code {
        PolicyDenialCode::PolicyInactive => (
            "POLICY_INACTIVE".to_string(),
            format!(
                "PermissionResource policy for role '{}' on tenant '{}' is INACTIVE (required for '{}')",
                denial.role, denial.tenant_id, denial.required_permission
            ),
            format!(
                "reactivation of the '{}' role policy for '{}'",
                denial.role, denial.required_permission
            ),
        ),
        PolicyDenialCode::TenantMismatch => (
            "TENANT_MISMATCH".to_string(),
            format!(
                "PermissionResource policy for role '{}' belongs to another tenant and does not cover tenant '{}' (required for '{}')",
                denial.role, denial.tenant_id, denial.required_permission
            ),
            format!(
                "tenant access for '{}' on '{}'",
                denial.tenant_id, denial.required_permission
            ),
        ),
        PolicyDenialCode::BranchNotAllowed => (
            "BRANCH_NOT_ALLOWED".to_string(),
            format!(
                "Role '{}' is only allowed on branch IDs [{}], not branch {} (required for '{}' on tenant '{}')",
                denial.role,
                allowed_branch_strs.join(", "),
                denial.branch_id.map(|b| b.to_string()).unwrap_or_else(|| "unknown".to_string()),
                denial.required_permission,
                denial.tenant_id
            ),
            format!(
                "branch {} access for '{}'",
                denial.branch_id.map(|b| b.to_string()).unwrap_or_else(|| "requested".to_string()),
                denial.required_permission
            ),
        ),
        PolicyDenialCode::SystemImmutableResource => (
            "SYSTEM_IMMUTABLE_RESOURCE".to_string(),
            format!(
                "System resource '{}' forbids '{}' because audit/log records are immutable",
                denial.resource, denial.action
            ),
            format!("read/export access instead of '{}'", denial.required_permission),
        ),
        PolicyDenialCode::ExplicitlyDenied => (
            "PERMISSION_EXPLICITLY_DENIED".to_string(),
            format!(
                "Permission '{}' is explicitly listed under 'deny' for role '{}' on tenant '{}'",
                denial.required_permission, denial.role, denial.tenant_id
            ),
            format!(
                "removal of '{}' from role '{}''s deny rules",
                denial.required_permission, denial.role
            ),
        ),
        PolicyDenialCode::PermissionNotGranted => (
            "PERMISSION_NOT_GRANTED".to_string(),
            format!(
                "Role '{}' is missing permission '{}' on tenant '{}'",
                denial.role, denial.required_permission, denial.tenant_id
            ),
            format!("permission '{}' for role '{}'", denial.required_permission, denial.role),
        ),
    };
    let guidance = support_guidance_for(&contact, &requested_help);
    let msg = format!("Access denied: {}. {}", reason, guidance);
    CachedDeniedPayload {
        code: code_str,
        message: msg,
        missing_access: MissingAccessInfo {
            access_type: if denial.code == PolicyDenialCode::BranchNotAllowed {
                "branch_scope".to_string()
            } else {
                "permission".to_string()
            },
            required_permission: Some(denial.required_permission),
            resource: Some(denial.resource),
            action: Some(denial.action),
            current_role: Some(denial.role),
            required_roles: Vec::new(),
            tenant_id: Some(tenant_id.to_string()),
            requested_branch: denial.branch_id.map(|b| b.to_string()).or_else(|| branch.map(|b| b.to_string())),
            allowed_branches: allowed_branch_strs,
            endpoint: Some(format!("{} {}", req.method(), req.path())),
            reason,
        },
        support_contact: contact,
        support_guidance: guidance,
    }
}

fn check_request_permission_from_derived_internal(
    req: &HttpRequest,
    cache_instance_id: u64,
    derived: &narayani_storage::DerivedReadIndexes,
    fallback_tenant: Option<&str>,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
    emit_audit: bool,
) -> PermissionCheckOutcome {
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let norm_act = normalize_action_token(action_name);

    let tenant_id = resolve_request_tenant_id_from_req(Some(req))
        .or_else(|| fallback_tenant.map(str::to_string))
        .unwrap_or_else(|| "default".to_string());

    let (has_claims, user_id, role_name, is_super_admin, assigned_branch_id) = {
        let ext = req.extensions();
        match ext.get::<crate::auth::Claims>() {
            Some(c) => {
                let rn = c.effective_role_name();
                let sa = c.is_super_admin() || is_super_admin_role(&rn);
                let ab = if sa {
                    None
                } else {
                    resolve_caller_assigned_branch_id_from_derived(c, derived)
                };
                (true, c.user_id, rn, sa, ab)
            }
            None => (false, None, "Anonymous".to_string(), false, None),
        }
    };

    let cache_key = if !neg_authz_cache_disabled() {
        Some(AuthzResultCacheKey {
            cache_instance_id,
            perm_version: derived.effective_permissions.permission_version,
            user_version: derived.version_epoch.user_version,
            has_claims,
            tenant_id: CompactString::from(&tenant_id),
            role_name: CompactString::from(&role_name),
            user_id,
            assigned_branch_id: assigned_branch_id.as_deref().map(CompactString::from),
            resource: CompactString::from(canon_res),
            action: CompactString::from(&norm_act),
            branch_id: branch,
        })
    } else {
        None
    };

    if let Some(ref k) = cache_key {
        if let Some(cached) = authz_cache_get(k) {
            return match cached {
                CachedAuthzOutcome::FallbackLegacy => PermissionCheckOutcome::FallbackLegacy,
                CachedAuthzOutcome::Allowed {
                    audit_required,
                    super_admin,
                } => PermissionCheckOutcome::Allowed {
                    audit_required,
                    tenant_id,
                    role: role_name,
                    super_admin,
                },
                CachedAuthzOutcome::Denied(info) => materialize_denied_from_cache(
                    req,
                    &tenant_id,
                    &role_name,
                    canon_res,
                    &norm_act,
                    branch,
                    emit_audit,
                    &info,
                ),
            };
        }
    }

    if is_super_admin {
        if is_system_immutable_blocked(canon_res, &norm_act) {
            let info = Arc::new(build_super_admin_immutable_denial(
                req,
                &tenant_id,
                &role_name,
                canon_res,
                &norm_act,
                branch,
            ));
            if let Some(k) = cache_key {
                authz_cache_insert(k, CachedAuthzOutcome::Denied(Arc::clone(&info)));
            }
            return materialize_denied_from_cache(
                req,
                &tenant_id,
                &role_name,
                canon_res,
                &norm_act,
                branch,
                emit_audit,
                &info,
            );
        }
        if let Some(k) = cache_key {
            authz_cache_insert(
                k,
                CachedAuthzOutcome::Allowed {
                    audit_required: true,
                    super_admin: true,
                },
            );
        }
        return PermissionCheckOutcome::Allowed {
            audit_required: true,
            tenant_id,
            role: role_name,
            super_admin: true,
        };
    }

    let eff_idx = &derived.effective_permissions;
    if !has_claims {
        if eff_idx.has_v1_for_tenant(&tenant_id) {
            let info = Arc::new(build_missing_claims_denial(
                req,
                &tenant_id,
                canon_res,
                &norm_act,
                branch,
            ));
            if let Some(k) = cache_key {
                authz_cache_insert(k, CachedAuthzOutcome::Denied(Arc::clone(&info)));
            }
            return materialize_denied_from_cache(
                req,
                &tenant_id,
                "Anonymous",
                canon_res,
                &norm_act,
                branch,
                emit_audit,
                &info,
            );
        } else {
            if let Some(k) = cache_key {
                authz_cache_insert(k, CachedAuthzOutcome::FallbackLegacy);
            }
            return PermissionCheckOutcome::FallbackLegacy;
        }
    }

    if !eff_idx.has_v1_for_tenant(&tenant_id) {
        if let Some(k) = cache_key {
            authz_cache_insert(k, CachedAuthzOutcome::FallbackLegacy);
        }
        return PermissionCheckOutcome::FallbackLegacy;
    }

    let Some(eff_arc) = eff_idx.resolve_effective_policy(
        &tenant_id,
        user_id,
        &role_name,
        assigned_branch_id.as_deref(),
    ) else {
        let info = Arc::new(build_missing_policy_denial(
            req,
            &tenant_id,
            &role_name,
            canon_res,
            &norm_act,
            branch,
        ));
        if let Some(k) = cache_key {
            authz_cache_insert(k, CachedAuthzOutcome::Denied(Arc::clone(&info)));
        }
        return materialize_denied_from_cache(
            req,
            &tenant_id,
            &role_name,
            canon_res,
            &norm_act,
            branch,
            emit_audit,
            &info,
        );
    };

    if let Some(denial) =
        evaluate_effective_policy_denial(&eff_arc, &tenant_id, canon_res, &norm_act, branch)
    {
        let info = Arc::new(build_policy_denial_payload(
            req,
            &tenant_id,
            canon_res,
            &norm_act,
            branch,
            denial,
        ));
        if let Some(k) = cache_key {
            authz_cache_insert(k, CachedAuthzOutcome::Denied(Arc::clone(&info)));
        }
        return materialize_denied_from_cache(
            req,
            &tenant_id,
            &role_name,
            canon_res,
            &norm_act,
            branch,
            emit_audit,
            &info,
        );
    }

    let audit_required = effective_requires_audit(&eff_arc, canon_res, &norm_act);
    if let Some(k) = cache_key {
        authz_cache_insert(
            k,
            CachedAuthzOutcome::Allowed {
                audit_required,
                super_admin: false,
            },
        );
    }
    PermissionCheckOutcome::Allowed {
        audit_required,
        tenant_id,
        role: role_name,
        super_admin: false,
    }
}

/// Async effective resolver: also checks DB for `(tenant, role)` and `(tenant, userId)` when
/// cache has not yet hydrated those entries.
pub async fn resolve_effective_policy_for_request(
    req: &HttpRequest,
    s_data: &ServerData,
) -> Option<EffectivePermissionPolicy> {
    let claims = req.extensions().get::<crate::auth::Claims>().cloned()?;
    let tenant_id = resolve_request_tenant_id(Some(req), s_data).await;
    let role_name = claims.effective_role_name();

    if claims.is_super_admin() || is_super_admin_role(&role_name) {
        let assigned_branch_id = if !perm_snapshot_cache_disabled() {
            let derived = {
                let guard = match s_data.cache.try_read() {
                    Ok(g) => g,
                    Err(_) => s_data.cache.read().await,
                };
                guard.derived_snapshot()
            };
            resolve_caller_assigned_branch_id_from_derived(&claims, &derived)
        } else {
            let cache = s_data.cache.read().await;
            resolve_caller_assigned_branch_id_from_cache(&claims, &cache)
        };
        return Some(resolve_effective_policy(
            &tenant_id,
            claims.user_id,
            PLATFORM_SUPER_ADMIN_ROLE,
            assigned_branch_id.as_deref(),
            None,
            None,
        ));
    }

    if !perm_snapshot_cache_disabled() {
        let derived = {
            let guard = match s_data.cache.try_read() {
                Ok(g) => g,
                Err(_) => s_data.cache.read().await,
            };
            guard.derived_snapshot()
        };
        let eff_idx = &derived.effective_permissions;
        let assigned_branch_id = resolve_caller_assigned_branch_id_from_derived(&claims, &derived);
        if eff_idx.has_v1_for_tenant(&tenant_id) {
            return eff_idx
                .resolve_effective_policy(
                    &tenant_id,
                    claims.user_id,
                    &role_name,
                    assigned_branch_id.as_deref(),
                )
                .map(|arc| (*arc).clone());
        } else if eff_idx.permissions_hydrated {
            if synthesize_safe_role_baseline(&tenant_id, &role_name).is_none() {
                return None;
            }
            return Some(resolve_effective_policy(
                &tenant_id,
                claims.user_id,
                &role_name,
                assigned_branch_id.as_deref(),
                None,
                None,
            ));
        }
    }

    let (
        assigned_branch_id,
        role_policy_opt,
        role_known_missing,
        user_override_opt,
        override_known_missing,
        has_v1_in_cache,
        permissions_hydrated,
    ) = {
        let cache = s_data.cache.read().await;
        (
            resolve_caller_assigned_branch_id_from_cache(&claims, &cache),
            cache.get_role_policy(&tenant_id, &role_name).cloned(),
            cache.is_role_policy_known_missing(&tenant_id, &role_name),
            claims
                .user_id
                .and_then(|uid| cache.get_user_permission_override(&tenant_id, uid))
                .cloned(),
            claims
                .user_id
                .is_none_or(|uid| cache.is_user_override_known_missing(&tenant_id, uid)),
            cache.has_role_policies_for_tenant(&tenant_id)
                || cache.has_user_overrides_for_tenant(&tenant_id),
            cache.is_permissions_hydrated(),
        )
    };

    let assigned_branch_id = if assigned_branch_id.is_some() {
        assigned_branch_id
    } else if let Some(uid) = claims.user_id {
        crate::access::find_user_by_id_in_db(&s_data.db, uid)
            .await
            .ok()
            .flatten()
            .and_then(|u| u.inner_content)
            .and_then(|i| resolve_user_branch_id_from_value(&i))
    } else {
        None
    };

    let role_policy_opt = match role_policy_opt {
        Some(p) => Some(p),
        None if permissions_hydrated || role_known_missing => None,
        None => match find_role_policy_in_db(&s_data.db, &tenant_id, &role_name).await {
            Ok(Some(p)) => {
                s_data.cache.write().await.upsert_role_policy(p.clone());
                Some(p)
            }
            Ok(None) => {
                s_data
                    .cache
                    .write()
                    .await
                    .mark_role_policy_missing(&tenant_id, &role_name);
                None
            }
            Err(_) => None,
        },
    };

    let user_override_opt = match user_override_opt {
        Some(o) => Some(o),
        None if permissions_hydrated || override_known_missing => None,
        None => {
            if let Some(uid) = claims.user_id {
                match find_user_override_in_db(&s_data.db, &tenant_id, uid).await {
                    Ok(Some(o)) => {
                        s_data
                            .cache
                            .write()
                            .await
                            .upsert_user_permission_override(o.clone());
                        Some(o)
                    }
                    Ok(None) => {
                        s_data
                            .cache
                            .write()
                            .await
                            .mark_user_override_missing(&tenant_id, uid);
                        None
                    }
                    Err(_) => None,
                }
            } else {
                None
            }
        }
    };

    let has_v1 = has_v1_in_cache
        || role_policy_opt.is_some()
        || user_override_opt.is_some()
        || synthesize_safe_role_baseline(&tenant_id, &role_name).is_some();
    if !has_v1 {
        return None;
    }

    Some(resolve_effective_policy(
        &tenant_id,
        claims.user_id,
        &role_name,
        assigned_branch_id.as_deref(),
        role_policy_opt.as_ref().map(|r| &r.inner_content),
        user_override_opt.as_ref().map(|o| &o.inner_content),
    ))
}

fn check_request_permission_from_cache_internal(
    req: &HttpRequest,
    cache: &Cache,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
    emit_audit: bool,
) -> PermissionCheckOutcome {
    let caller = extract_caller_snapshot(req);
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let norm_act = normalize_action_token(action_name);

    let tenant_id = resolve_request_tenant_id_from_cache(Some(req), cache);

    let endpoint = || Some(format!("{} {}", req.method(), req.path()));

    // Platform SuperAdmin works across tenants in code, still respecting system immutable logs/audit
    if let Some(ref snap) = caller {
        if snap.is_super_admin || is_super_admin_role(&snap.role_name) {
            if is_system_immutable_blocked(canon_res, &norm_act) {
                let req_perm = format!("{}:{}", canon_res, norm_act);
                let contact = "SuperAdmin".to_string();
                let reason = format!(
                    "System resource '{}' forbids '{}' even for Platform SuperAdmin because audit/log records are immutable",
                    canon_res, norm_act
                );
                let guidance = support_guidance_for(&contact, &format!("read/export access instead of '{}'", req_perm));
                let msg = format!("Access denied: {}. {}", reason, guidance);
                if emit_audit {
                    emit_access_denied_audit(
                        req,
                        &tenant_id,
                        &snap.role_name,
                        canon_res,
                        &norm_act,
                        branch,
                        &msg,
                    );
                }
                return PermissionCheckOutcome::Denied {
                    code: "SYSTEM_IMMUTABLE_RESOURCE".to_string(),
                    message: msg,
                    tenant_id: tenant_id.clone(),
                    role: snap.role_name.clone(),
                    missing_access: MissingAccessInfo {
                        access_type: "system_restriction".to_string(),
                        required_permission: Some(req_perm),
                        resource: Some(canon_res.to_string()),
                        action: Some(norm_act),
                        current_role: Some(snap.role_name.clone()),
                        required_roles: Vec::new(),
                        tenant_id: Some(tenant_id),
                        requested_branch: branch.map(|b| b.to_string()),
                        allowed_branches: Vec::new(),
                        endpoint: endpoint(),
                        reason,
                    },
                    support_contact: contact,
                    support_guidance: guidance,
                };
            }
            return PermissionCheckOutcome::Allowed {
                audit_required: true,
                tenant_id,
                role: snap.role_name.clone(),
                super_admin: true,
            };
        }
    }

    enum PolicyLookupResult {
        FallbackLegacy,
        MissingClaims,
        MissingPolicy,
        Denied(Box<narayani_auth::PolicyDenialDetail>),
        Allowed(bool),
    }

    let lookup_res = if caller.is_none() {
        if cache.has_role_policies_for_tenant(&tenant_id)
            || cache.has_user_overrides_for_tenant(&tenant_id)
        {
            PolicyLookupResult::MissingClaims
        } else {
            PolicyLookupResult::FallbackLegacy
        }
    } else {
        match resolve_effective_state_from_cache(req, cache, Some(&tenant_id)) {
            EffectiveResolutionState::FallbackLegacy => PolicyLookupResult::FallbackLegacy,
            EffectiveResolutionState::MissingPolicy { .. } => PolicyLookupResult::MissingPolicy,
            EffectiveResolutionState::Resolved(eff) => {
                if let Some(denial) =
                    evaluate_effective_policy_denial(&eff, &tenant_id, canon_res, &norm_act, branch)
                {
                    PolicyLookupResult::Denied(Box::new(denial))
                } else {
                    PolicyLookupResult::Allowed(effective_requires_audit(&eff, canon_res, &norm_act))
                }
            }
        }
    };

    match lookup_res {
        PolicyLookupResult::FallbackLegacy => PermissionCheckOutcome::FallbackLegacy,
        PolicyLookupResult::Allowed(audit_required) => {
            let role = caller.map(|c| c.role_name).unwrap_or_default();
            PermissionCheckOutcome::Allowed {
                audit_required,
                tenant_id,
                role,
                super_admin: false,
            }
        }
        PolicyLookupResult::MissingClaims => {
            let req_perm = format!("{}:{}", canon_res, norm_act);
            let contact = support_contact_for_permission(canon_res, &norm_act, None).to_string();
            let reason = format!(
                "Missing authenticated session/claims for '{}' on tenant '{}'",
                req_perm, tenant_id
            );
            let guidance = support_guidance_for(
                &contact,
                &format!("authenticated access with '{}'", req_perm),
            );
            let msg = format!("Access denied: {}. {}", reason, guidance);
            if emit_audit {
                emit_access_denied_audit(
                    req,
                    &tenant_id,
                    "Anonymous",
                    canon_res,
                    &norm_act,
                    branch,
                    &msg,
                );
            }
            PermissionCheckOutcome::Denied {
                code: "MISSING_AUTH_CLAIMS".to_string(),
                message: msg,
                tenant_id: tenant_id.clone(),
                role: "Anonymous".to_string(),
                missing_access: MissingAccessInfo {
                    access_type: "authentication".to_string(),
                    required_permission: Some(req_perm),
                    resource: Some(canon_res.to_string()),
                    action: Some(norm_act),
                    current_role: Some("Anonymous".to_string()),
                    required_roles: Vec::new(),
                    tenant_id: Some(tenant_id),
                    requested_branch: branch.map(|b| b.to_string()),
                    allowed_branches: Vec::new(),
                    endpoint: endpoint(),
                    reason,
                },
                support_contact: contact,
                support_guidance: guidance,
            }
        }
        PolicyLookupResult::MissingPolicy => {
            let snap = caller.unwrap();
            let req_perm = format!("{}:{}", canon_res, norm_act);
            let contact = support_contact_for_permission(canon_res, &norm_act, None).to_string();
            let reason = format!(
                "No PermissionResource policy is configured for role '{}' on tenant '{}' (required for '{}')",
                snap.role_name, tenant_id, req_perm
            );
            let guidance = support_guidance_for(
                &contact,
                &format!("a PermissionResource policy granting '{}' to role '{}'", req_perm, snap.role_name),
            );
            let msg = format!("Access denied: {}. {}", reason, guidance);
            if emit_audit {
                emit_access_denied_audit(
                    req,
                    &tenant_id,
                    &snap.role_name,
                    canon_res,
                    &norm_act,
                    branch,
                    &msg,
                );
            }
            PermissionCheckOutcome::Denied {
                code: "MISSING_ROLE_POLICY".to_string(),
                message: msg,
                tenant_id: tenant_id.clone(),
                role: snap.role_name.clone(),
                missing_access: MissingAccessInfo {
                    access_type: "permission".to_string(),
                    required_permission: Some(req_perm),
                    resource: Some(canon_res.to_string()),
                    action: Some(norm_act),
                    current_role: Some(snap.role_name),
                    required_roles: Vec::new(),
                    tenant_id: Some(tenant_id),
                    requested_branch: branch.map(|b| b.to_string()),
                    allowed_branches: Vec::new(),
                    endpoint: endpoint(),
                    reason,
                },
                support_contact: contact,
                support_guidance: guidance,
            }
        }
        PolicyLookupResult::Denied(denial) => {
            let snap = caller.unwrap();
            let contact =
                support_contact_for_permission(canon_res, &norm_act, Some(&denial.code)).to_string();
            let allowed_branch_strs: Vec<String> = denial
                .allowed_branch_ids
                .iter()
                .map(|b| b.to_string())
                .collect();
            let (code_str, reason, requested_help) = match denial.code {
                PolicyDenialCode::PolicyInactive => (
                    "POLICY_INACTIVE".to_string(),
                    format!(
                        "PermissionResource policy for role '{}' on tenant '{}' is INACTIVE (required for '{}')",
                        denial.role, denial.tenant_id, denial.required_permission
                    ),
                    format!("reactivation of the '{}' role policy for '{}'", denial.role, denial.required_permission),
                ),
                PolicyDenialCode::TenantMismatch => (
                    "TENANT_MISMATCH".to_string(),
                    format!(
                        "PermissionResource policy for role '{}' belongs to another tenant and does not cover tenant '{}' (required for '{}')",
                        denial.role, denial.tenant_id, denial.required_permission
                    ),
                    format!("tenant access for '{}' on '{}'", denial.tenant_id, denial.required_permission),
                ),
                PolicyDenialCode::BranchNotAllowed => (
                    "BRANCH_NOT_ALLOWED".to_string(),
                    format!(
                        "Role '{}' is only allowed on branch IDs [{}], not branch {} (required for '{}' on tenant '{}')",
                        denial.role,
                        allowed_branch_strs.join(", "),
                        denial.branch_id.map(|b| b.to_string()).unwrap_or_else(|| "unknown".to_string()),
                        denial.required_permission,
                        denial.tenant_id
                    ),
                    format!(
                        "branch {} access for '{}'",
                        denial.branch_id.map(|b| b.to_string()).unwrap_or_else(|| "requested".to_string()),
                        denial.required_permission
                    ),
                ),
                PolicyDenialCode::SystemImmutableResource => (
                    "SYSTEM_IMMUTABLE_RESOURCE".to_string(),
                    format!(
                        "System resource '{}' forbids '{}' because audit/log records are immutable",
                        denial.resource, denial.action
                    ),
                    format!("read/export access instead of '{}'", denial.required_permission),
                ),
                PolicyDenialCode::ExplicitlyDenied => (
                    "PERMISSION_EXPLICITLY_DENIED".to_string(),
                    format!(
                        "Permission '{}' is explicitly listed under 'deny' for role '{}' on tenant '{}'",
                        denial.required_permission, denial.role, denial.tenant_id
                    ),
                    format!("removal of '{}' from role '{}''s deny rules", denial.required_permission, denial.role),
                ),
                PolicyDenialCode::PermissionNotGranted => (
                    "PERMISSION_NOT_GRANTED".to_string(),
                    format!(
                        "Role '{}' is missing permission '{}' on tenant '{}'",
                        denial.role, denial.required_permission, denial.tenant_id
                    ),
                    format!("permission '{}' for role '{}'", denial.required_permission, denial.role),
                ),
            };
            let guidance = support_guidance_for(&contact, &requested_help);
            let msg = format!("Access denied: {}. {}", reason, guidance);
            if emit_audit {
                emit_access_denied_audit(
                    req,
                    &tenant_id,
                    &snap.role_name,
                    canon_res,
                    &norm_act,
                    branch,
                    &msg,
                );
            }
            PermissionCheckOutcome::Denied {
                code: code_str,
                message: msg,
                tenant_id: tenant_id.clone(),
                role: snap.role_name,
                missing_access: MissingAccessInfo {
                    access_type: if denial.code == PolicyDenialCode::BranchNotAllowed {
                        "branch_scope".to_string()
                    } else {
                        "permission".to_string()
                    },
                    required_permission: Some(denial.required_permission),
                    resource: Some(denial.resource),
                    action: Some(denial.action),
                    current_role: Some(denial.role),
                    required_roles: Vec::new(),
                    tenant_id: Some(tenant_id),
                    requested_branch: denial.branch_id.map(|b| b.to_string()),
                    allowed_branches: allowed_branch_strs,
                    endpoint: endpoint(),
                    reason,
                },
                support_contact: contact,
                support_guidance: guidance,
            }
        }
    }
}

/// Synchronous single-lock variant of [`enforce_request_permission`] using an already-held `&Cache`.
pub fn enforce_request_permission_from_cache(
    req: &HttpRequest,
    cache: &Cache,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
) -> PermissionCheckOutcome {
    check_request_permission_from_cache_internal(req, cache, resource, action_name, branch, true)
}

/// Read-only synchronous capability check across multiple actions without emitting `ACCESS_DENIED` audits.
pub fn check_any_request_permission_from_cache(
    req: &HttpRequest,
    cache: &Cache,
    resource: &str,
    actions: &[&str],
    branch: Option<i64>,
) -> PermissionCheckOutcome {
    for act in actions {
        let outcome =
            check_request_permission_from_cache_internal(req, cache, resource, act, branch, false);
        if !matches!(outcome, PermissionCheckOutcome::Denied { .. }) {
            return outcome;
        }
    }
    let primary = actions.first().copied().unwrap_or(action::READ);
    check_request_permission_from_cache_internal(req, cache, resource, primary, branch, false)
}

/// Evaluates whether the caller has ANY of `actions` on `(resource, branch)`, emitting an
/// `ACCESS_DENIED` audit entry on the primary action only if all candidate actions fail.
pub async fn enforce_any_request_permission(
    req: &HttpRequest,
    s_data: &ServerData,
    resource: &str,
    actions: &[&str],
    branch: Option<i64>,
) -> PermissionCheckOutcome {
    if !perm_snapshot_cache_disabled() {
        let req_tenant_known = resolve_request_tenant_id_from_req(Some(req)).is_some();
        let (instance_id, derived, fallback_tenant) = {
            let guard = match s_data.cache.try_read() {
                Ok(g) => g,
                Err(_) => s_data.cache.read().await,
            };
            let ft = if !req_tenant_known {
                resolve_tenant_from_cache(&guard)
            } else {
                None
            };
            (guard.instance_id(), guard.derived_snapshot(), ft)
        };
        for act in actions {
            let outcome = check_request_permission_from_derived_internal(
                req,
                instance_id,
                &derived,
                fallback_tenant.as_deref(),
                resource,
                act,
                branch,
                false,
            );
            if !matches!(outcome, PermissionCheckOutcome::Denied { .. }) {
                return outcome;
            }
        }
        let primary = actions.first().copied().unwrap_or(action::READ);
        return check_request_permission_from_derived_internal(
            req,
            instance_id,
            &derived,
            fallback_tenant.as_deref(),
            resource,
            primary,
            branch,
            true,
        );
    }

    let cache = s_data.cache.read().await;
    for act in actions {
        let outcome = check_request_permission_from_cache_internal(
            req,
            &cache,
            resource,
            act,
            branch,
            false,
        );
        if !matches!(outcome, PermissionCheckOutcome::Denied { .. }) {
            return outcome;
        }
    }
    let primary = actions.first().copied().unwrap_or(action::READ);
    check_request_permission_from_cache_internal(req, &cache, resource, primary, branch, true)
}

/// Central v1.0 role-permission enforcement helper used across generic and domain handlers.
/// Emits an `ACCESS_DENIED` audit entry whenever access is denied.
pub async fn enforce_request_permission(
    req: &HttpRequest,
    s_data: &ServerData,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
) -> PermissionCheckOutcome {
    if !perm_snapshot_cache_disabled() {
        let req_tenant_known = resolve_request_tenant_id_from_req(Some(req)).is_some();
        let (instance_id, derived, fallback_tenant) = {
            let guard = match s_data.cache.try_read() {
                Ok(g) => g,
                Err(_) => s_data.cache.read().await,
            };
            let ft = if !req_tenant_known {
                resolve_tenant_from_cache(&guard)
            } else {
                None
            };
            (guard.instance_id(), guard.derived_snapshot(), ft)
        };
        return check_request_permission_from_derived_internal(
            req,
            instance_id,
            &derived,
            fallback_tenant.as_deref(),
            resource,
            action_name,
            branch,
            true,
        );
    }

    let cache = s_data.cache.read().await;
    enforce_request_permission_from_cache(req, &cache, resource, action_name, branch)
}

pub fn caller_role_name(req: &HttpRequest) -> Option<String> {
    req.extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.effective_role_name())
}

fn caller_is_legacy_admin(req: &HttpRequest) -> bool {
    req.extensions().get::<crate::auth::Claims>().is_some_and(|c| {
        c.role.is_admin_or_above() || is_super_admin_role(&c.effective_role_name())
    })
}

fn caller_is_super_admin(req: &HttpRequest) -> bool {
    req.extensions()
        .get::<crate::auth::Claims>()
        .is_some_and(crate::auth::Claims::is_super_admin)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListPoliciesQuery {
    #[serde(alias = "tenant_id")]
    pub tenant_id: Option<String>,
}

fn deserialize_opt_i64_flexible<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Value> = Option::deserialize(deserializer)?;
    let Some(v) = opt else {
        return Ok(None);
    };
    match v {
        Value::Null => Ok(None),
        Value::Number(n) => n
            .as_i64()
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("invalid branchId number")),
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(None)
            } else {
                t.parse::<i64>()
                    .map(Some)
                    .map_err(|_| serde::de::Error::custom(format!("invalid numeric branchId '{}'", s)))
            }
        }
        other => Err(serde::de::Error::custom(format!(
            "invalid branchId value '{}'",
            other
        ))),
    }
}

fn deserialize_opt_i32_flexible<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Value> = Option::deserialize(deserializer)?;
    let Some(v) = opt else {
        return Ok(None);
    };
    match v {
        Value::Null => Ok(None),
        Value::Number(n) => n
            .as_i64()
            .and_then(|i| i32::try_from(i).ok())
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("invalid userId number")),
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(None)
            } else {
                t.parse::<i32>()
                    .map(Some)
                    .map_err(|_| serde::de::Error::custom(format!("invalid numeric userId '{}'", s)))
            }
        }
        other => Err(serde::de::Error::custom(format!(
            "invalid userId value '{}'",
            other
        ))),
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckPermissionRequest {
    #[serde(default, alias = "tenant_id")]
    pub tenant_id: Option<String>,
    #[serde(default, alias = "user_id", deserialize_with = "deserialize_opt_i32_flexible")]
    pub user_id: Option<i32>,
    #[serde(default)]
    pub role: Option<String>,
    pub resource: String,
    pub action: String,
    #[serde(default, alias = "branch_id", deserialize_with = "deserialize_opt_i64_flexible")]
    pub branch_id: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeedDefaultsRequest {
    #[serde(default, alias = "tenant_id")]
    pub tenant_id: Option<String>,
    #[serde(default, alias = "cashier_branch_ids")]
    pub cashier_branch_ids: Option<Vec<i64>>,
}

fn extract_wrapped_or_flat_policy(
    raw: Value,
) -> Result<(RolePermissionPolicy, Option<Value>), String> {
    let is_wrapped = raw
        .get("inner_content")
        .is_some_and(|v| v.is_object());
    if is_wrapped {
        let external = raw.get("external_content").cloned();
        let inner = raw
            .get("inner_content")
            .cloned()
            .ok_or_else(|| "inner_content is required".to_string())?;
        let policy: RolePermissionPolicy = serde_json::from_value(inner)
            .map_err(|e| format!("Invalid PermissionResource inner_content: {e}"))?;
        Ok((policy, external))
    } else {
        let policy: RolePermissionPolicy = serde_json::from_value(raw)
            .map_err(|e| format!("Invalid RolePermissionPolicy payload: {e}"))?;
        Ok((policy, Some(serde_json::json!({}))))
    }
}

/// `GET /api/v1/permissions/catalog` — returns the canonical in-code resource/action reference.
pub async fn get_action_catalog() -> HttpResponse {
    HttpResponse::Ok().json(serde_json::json!({
        "schemaVersion": PERMISSION_SCHEMA_VERSION,
        "resources": ACTION_CATALOG,
        "branchScopes": SUPPORTED_BRANCH_SCOPES,
    }))
}

/// `GET /api/v1/permissions/me` — returns the caller's resolved effective permissions
/// (`Role Baseline + User Override` with `branchScope` and `assignedBranchId`).
pub async fn get_my_role_permission(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let Some(caller) = extract_caller_snapshot(&req) else {
        return unauthorized_response(build_unauthorized_body(
            "MISSING_AUTH_CLAIMS",
            "No authenticated user claims found on this request.",
            Some(format!("{} {}", req.method(), req.path())),
            "valid Bearer JWT authentication",
        ));
    };

    let Some(effective) = resolve_effective_policy_for_request(&req, &s_data).await else {
        let tenant_id = resolve_request_tenant_id(Some(&req), &s_data).await;
        return HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": format!(
                "No v1.0 PermissionResource configured for tenant '{}' role '{}'",
                tenant_id, caller.role_name
            )
        }));
    };

    let (perm_ver, user_ver) = {
        let c = match s_data.cache.try_read() {
            Ok(g) => g,
            Err(_) => s_data.cache.read().await,
        };
        (
            c.resource_version(ResourceName::PermissionResource),
            c.user_version(),
        )
    };
    let payload = serde_json::to_value(&effective).unwrap_or(serde_json::Value::Null);
    let etag_key = format!(
        "permissions/me/v3:{}:{}:{}:u{}",
        caller.user_id.unwrap_or_default(),
        caller.role_name,
        perm_ver,
        user_ver
    );
    let _ = &caller.sub;
    crate::http_cache::json_value_response_with_etag(&req, &etag_key, &payload)
}

/// `GET /api/v1/permissions` — lists all configured v1.0 role policies (optionally filtered by `?tenantId=`).
pub async fn list_role_policies(
    req: HttpRequest,
    query: web::Query<ListPoliciesQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let perm_check = enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        action::READ,
        extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(body) = perm_check.denied_body() {
        return forbidden_response(body);
    }
    if matches!(perm_check, PermissionCheckOutcome::FallbackLegacy) && !caller_is_legacy_admin(&req) {
        let cur_role = extract_caller_snapshot(&req).map(|c| c.role_name);
        return forbidden_response(build_role_denied_body(
            cur_role.as_deref(),
            &[Roles::Admin, Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("PermissionResource"),
            Some(action::READ),
            None,
        ));
    }

    let caller_is_sa = caller_is_super_admin(&req);
    let tenant_filter = if caller_is_sa {
        query
            .into_inner()
            .tenant_id
            .map(|s| normalize_tenant_id(&s))
            .filter(|s| !s.is_empty())
    } else {
        Some(resolve_request_tenant_id(Some(&req), &s_data).await)
    };

    let cached_policies = {
        let cache = s_data.cache.read().await;
        if !cache.role_policies.is_empty() || cache.is_fully_loaded(ResourceName::PermissionResource) {
            Some(cache.list_role_policies(tenant_filter.as_deref()))
        } else {
            None
        }
    };
    let policies = match cached_policies {
        Some(items) => items,
        None => {
            let mut db_items = find_all_role_policies_in_db(&s_data.db)
                .await
                .unwrap_or_else(|_| Vec::new());
            if !db_items.is_empty() {
                let mut cache = s_data.cache.write().await;
                for pol in &db_items {
                    cache.upsert_role_policy(pol.clone());
                }
            }
            if let Some(ref tf) = tenant_filter {
                db_items.retain(|p| normalize_tenant_id(&p.inner_content.tenant_id) == *tf);
            }
            db_items
        }
    };

    HttpResponse::Ok().json(serde_json::json!({
        "total": policies.len(),
        "items": policies
    }))
}

/// `GET /api/v1/permissions/{tenant_id}/{role}` — reads the role policy for `(tenantId, role)`.
pub async fn get_role_policy_by_tenant_role(
    path: web::Path<(String, String)>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let perm_check = enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        action::READ,
        extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(body) = perm_check.denied_body() {
        return forbidden_response(body);
    }
    if matches!(perm_check, PermissionCheckOutcome::FallbackLegacy) && !caller_is_legacy_admin(&req) {
        let cur_role = extract_caller_snapshot(&req).map(|c| c.role_name);
        return forbidden_response(build_role_denied_body(
            cur_role.as_deref(),
            &[Roles::Admin, Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("PermissionResource"),
            Some(action::READ),
            None,
        ));
    }

    let (raw_tenant, role) = path.into_inner();
    let tenant = normalize_tenant_id(&raw_tenant);
    if !caller_is_super_admin(&req) {
        let caller_tenant = resolve_request_tenant_id(Some(&req), &s_data).await;
        if tenant != caller_tenant {
            return forbidden_response(build_tenant_denied_body(
                &format!(
                    "Forbidden: cannot read PermissionResource policies for tenant '{}' from your tenant '{}'.",
                    tenant, caller_tenant
                ),
                Some("PermissionResource"),
                Some(action::READ),
                Some(tenant),
                vec![caller_tenant],
                true,
            ));
        }
    }
    if is_super_admin_role(&role) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "Platform SuperAdmin has no PermissionResource document"
        }));
    }

    if let Some(cached) = s_data
        .cache
        .read()
        .await
        .get_role_policy(&tenant, &role)
        .cloned()
    {
        return HttpResponse::Ok().json(cached);
    }

    match find_role_policy_in_db(&s_data.db, &tenant, &role).await {
        Ok(Some(found)) => {
            s_data.cache.write().await.upsert_role_policy(found.clone());
            HttpResponse::Ok().json(found)
        }
        Ok(None) => HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": format!("PermissionResource not found for tenant '{}' role '{}'", tenant, role)
        })),
        Err(msg) => HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": msg
        })),
    }
}

/// `POST /api/v1/permissions` — creates a new `(tenantId, role)` `PermissionResource`.
pub async fn create_role_permission(
    payload: web::Json<Value>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let perm_check = enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        action::CREATE,
        extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(body) = perm_check.denied_body() {
        return forbidden_response(body);
    }
    let audit_required = match perm_check {
        PermissionCheckOutcome::FallbackLegacy => {
            if !caller_is_super_admin(&req) {
                let cur_role = extract_caller_snapshot(&req).map(|c| c.role_name);
                return forbidden_response(build_role_denied_body(
                    cur_role.as_deref(),
                    &[Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("PermissionResource"),
                    Some(action::CREATE),
                    None,
                ));
            }
            true
        }
        PermissionCheckOutcome::Allowed { audit_required, .. } => audit_required,
        PermissionCheckOutcome::Denied { .. } => unreachable!(),
    };

    let (mut policy, external) = match extract_wrapped_or_flat_policy(payload.into_inner()) {
        Ok(parsed) => parsed,
        Err(msg) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": msg
            }));
        }
    };

    let caller_id = extract_caller_snapshot(&req).and_then(|c| c.user_id);
    if policy.created_by.is_none() {
        policy.created_by = caller_id;
    }
    if policy.updated_by.is_none() {
        policy.updated_by = caller_id;
    }

    match create_role_policy_in_db(&s_data, policy, external).await {
        Ok(created) => {
            audit::record_http_audit_async(HttpAuditEvent {
                req: Some(&req),
                category: AuditCategory::AccessControl,
                action: AuditAction::PermissionGrant,
                status_code: StatusCode::CREATED.as_u16(),
                started_at: Some(started_at),
                resource_name: Some("PermissionResource".to_string()),
                resource_id: created.id.map(|i| i.to_string()),
                summary: format!(
                    "Created role permission '{}' for tenant '{}'",
                    created.inner_content.role, created.inner_content.tenant_id
                ),
                after_state: serde_json::to_value(&created.inner_content).ok(),
                branch_override: Some(created.inner_content.tenant_id.clone()),
                metadata: Some(serde_json::json!({
                    "tenantId": created.inner_content.tenant_id,
                    "role": created.inner_content.role,
                    "auditRequired": audit_required,
                })),
                ..Default::default()
            });
            HttpResponse::Created().json(created)
        }
        Err(err) => err.to_http_response(),
    }
}

/// `PUT /api/v1/permissions/{id}` — updates an existing `(tenantId, role)` `PermissionResource`.
pub async fn update_role_permission_by_id(
    path: web::Path<i32>,
    payload: web::Json<Value>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let id = path.into_inner();
    let perm_check = enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        action::UPDATE,
        extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(body) = perm_check.denied_body() {
        return forbidden_response(body);
    }
    let audit_required = match perm_check {
        PermissionCheckOutcome::FallbackLegacy => {
            if !caller_is_super_admin(&req) {
                let cur_role = extract_caller_snapshot(&req).map(|c| c.role_name);
                return forbidden_response(build_role_denied_body(
                    cur_role.as_deref(),
                    &[Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("PermissionResource"),
                    Some(action::UPDATE),
                    None,
                ));
            }
            true
        }
        PermissionCheckOutcome::Allowed { audit_required, .. } => audit_required,
        PermissionCheckOutcome::Denied { .. } => unreachable!(),
    };

    let (mut policy, external) = match extract_wrapped_or_flat_policy(payload.into_inner()) {
        Ok(parsed) => parsed,
        Err(msg) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": msg
            }));
        }
    };

    let caller_id = extract_caller_snapshot(&req).and_then(|c| c.user_id);
    if policy.updated_by.is_none() {
        policy.updated_by = caller_id;
    }

    match update_role_policy_in_db(&s_data, id, policy, external).await {
        Ok((before, updated)) => {
            audit::record_http_audit_async(HttpAuditEvent {
                req: Some(&req),
                category: AuditCategory::AccessControl,
                action: AuditAction::PermissionUpdate,
                status_code: StatusCode::OK.as_u16(),
                started_at: Some(started_at),
                resource_name: Some("PermissionResource".to_string()),
                resource_id: Some(id.to_string()),
                summary: format!(
                    "Updated role permission '{}' ({}) for tenant '{}'",
                    updated.inner_content.role, id, updated.inner_content.tenant_id
                ),
                before_state: before.and_then(|b| serde_json::to_value(b).ok()),
                after_state: serde_json::to_value(&updated.inner_content).ok(),
                branch_override: Some(updated.inner_content.tenant_id.clone()),
                metadata: Some(serde_json::json!({
                    "tenantId": updated.inner_content.tenant_id,
                    "role": updated.inner_content.role,
                    "auditRequired": audit_required,
                })),
                ..Default::default()
            });
            HttpResponse::Ok().json(updated)
        }
        Err(err) => err.to_http_response(),
    }
}

fn permission_check_denial_code(denial: &narayani_auth::PolicyDenialDetail) -> String {
    match denial.code {
        PolicyDenialCode::BranchNotAllowed => "BRANCH_SCOPE_DENIED".to_string(),
        PolicyDenialCode::TenantMismatch => "TENANT_ACCESS_DENIED".to_string(),
        PolicyDenialCode::SystemImmutableResource => "SYSTEM_IMMUTABLE_RESOURCE".to_string(),
        PolicyDenialCode::PolicyInactive => "POLICY_INACTIVE".to_string(),
        PolicyDenialCode::ExplicitlyDenied | PolicyDenialCode::PermissionNotGranted => {
            if denial.resource.eq_ignore_ascii_case("BillResource") {
                format!("MISSING_BILL_{}_PERMISSION", denial.action)
            } else {
                let res_tag = denial
                    .resource
                    .strip_suffix("Resource")
                    .unwrap_or(&denial.resource)
                    .to_ascii_uppercase();
                format!("MISSING_{}_{}_PERMISSION", res_tag, denial.action)
            }
        }
    }
}

/// `POST /api/v1/permissions/check` — evaluates whether a user/role/caller can perform `(resource, action, branchId)`
/// against resolved effective policy (`Role Baseline + User Override`).
pub async fn check_permission_endpoint(
    payload: web::Json<CheckPermissionRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let body = payload.into_inner();
    let caller = extract_caller_snapshot(&req);
    let caller_is_sa = caller
        .as_ref()
        .is_some_and(|c| c.is_super_admin || is_super_admin_role(&c.role_name));
    let caller_tenant = resolve_request_tenant_id(Some(&req), &s_data).await;

    let requested_tenant = body
        .tenant_id
        .as_deref()
        .map(normalize_tenant_id)
        .filter(|s| !s.is_empty());
    if !caller_is_sa && caller.is_some() {
        let caller_has_all = caller.as_ref().is_some_and(|c| c.has_all_branches);
        if let Some(ref req_t) = requested_tenant {
            if !caller_has_all && *req_t != caller_tenant {
                let allowed_sb = caller
                    .as_ref()
                    .and_then(|c| c.sangh_branch.as_deref())
                    .unwrap_or("");
                if !narayani_core::sangh_branch_list_matches(allowed_sb, req_t) {
                    return HttpResponse::Forbidden().json(serde_json::json!({
                        "success": false,
                        "code": "TENANT_ACCESS_DENIED",
                        "message": "Forbidden: cannot probe permissions for another tenant"
                    }));
                }
            }
        }
    }
    let tenant_id = requested_tenant.unwrap_or(caller_tenant);

    if let Some(target_uid) = body.user_id {
        if !caller_is_sa {
            if let Some(ref c) = caller {
                if c.user_id != Some(target_uid) && !c.role_name.eq_ignore_ascii_case("Admin") {
                    return HttpResponse::Forbidden().json(serde_json::json!({
                        "success": false,
                        "code": "PERMISSION_DENIED",
                        "message": "Forbidden: only Admin or SuperAdmin can probe permissions for another user"
                    }));
                }
            }
        }
    }

    let role = body
        .role
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| caller.as_ref().map(|c| c.role_name.clone()))
        .unwrap_or_default();

    if body.user_id.is_none() && !caller_is_sa {
        if let Some(ref c) = caller {
            if !role.eq_ignore_ascii_case(&c.role_name) && !c.role_name.eq_ignore_ascii_case("Admin") {
                return HttpResponse::Forbidden().json(serde_json::json!({
                    "success": false,
                    "code": "PERMISSION_DENIED",
                    "message": "Forbidden: only Admin or SuperAdmin can probe permissions for other roles"
                }));
            }
        }
    }

    let Some(canon_res) = resolve_catalog_resource_name(&body.resource) else {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": format!("Unknown resource '{}'", body.resource)
        }));
    };
    let act = normalize_action_token(&body.action);
    if !is_valid_action_for_resource(canon_res, &act) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": format!("Unknown action '{}' for '{}'", body.action, canon_res)
        }));
    }

    // Decide whether we are evaluating a specific user (effective Role Baseline + User Override)
    // vs a pure role probe (e.g. Admin dry-run checking another role baseline without `userId`).
    let target_user_id: Option<i32> = body.user_id.or_else(|| {
        caller.as_ref().and_then(|c| {
            let role_omitted = body.role.as_deref().map(str::trim).unwrap_or("").is_empty();
            if role_omitted || role.eq_ignore_ascii_case(&c.role_name) {
                c.user_id
            } else {
                None
            }
        })
    });

    if let Some(uid) = target_user_id {
        let user_row = {
            let cache = s_data.cache.read().await;
            cache
                .derived()
                .user_directory
                .find_user(Some(uid), "")
                .map(|a| (**a).clone())
                .or_else(|| cache.read_ref(ResourceName::UserResource, uid).cloned())
        };
        let user_row = match user_row {
            Some(u) => Some(u),
            None => crate::access::find_user_by_id_in_db(&s_data.db, uid)
                .await
                .ok()
                .flatten(),
        };
        let assigned_branch_id = user_row
            .as_ref()
            .and_then(|u| u.inner_content.as_ref())
            .and_then(resolve_user_branch_id_from_value)
            .or_else(|| {
                caller
                    .as_ref()
                    .filter(|c| c.user_id == Some(uid))
                    .and_then(|c| c.claim_branch_id.clone())
            });
        let target_role = body
            .role
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| {
                user_row
                    .as_ref()
                    .and_then(|u| u.inner_content.as_ref())
                    .and_then(|i| {
                        i.get("role")
                            .or_else(|| i.get("userRole"))
                            .and_then(Value::as_str)
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                    })
            })
            .unwrap_or_else(|| role.clone());

        if is_super_admin_role(&target_role) {
            let blocked = is_system_immutable_blocked(canon_res, &act);
            return HttpResponse::Ok().json(serde_json::json!({
                "allowed": !blocked,
                "auditRequired": true,
                "superAdmin": true,
                "tenantId": tenant_id,
                "userId": uid.to_string(),
                "role": PLATFORM_SUPER_ADMIN_ROLE,
                "resource": canon_res,
                "action": act,
                "branchId": body.branch_id,
                "code": if blocked { Some("SYSTEM_IMMUTABLE_RESOURCE") } else { None },
                "reason": if blocked { "System audit/log write forbidden" } else { "Platform SuperAdmin" }
            }));
        }

        let (role_pol, user_ov) = {
            let cache = s_data.cache.read().await;
            (
                cache.get_role_policy(&tenant_id, &target_role).cloned(),
                cache.get_user_permission_override(&tenant_id, uid).cloned(),
            )
        };
        let role_pol = match role_pol {
            Some(p) => Some(p),
            None => find_role_policy_in_db(&s_data.db, &tenant_id, &target_role)
                .await
                .ok()
                .flatten(),
        };
        let user_ov = match user_ov {
            Some(o) => Some(o),
            None => find_user_override_in_db(&s_data.db, &tenant_id, uid)
                .await
                .ok()
                .flatten(),
        };

        let eff = resolve_effective_policy(
            &tenant_id,
            Some(uid),
            &target_role,
            assigned_branch_id.as_deref(),
            role_pol.as_ref().map(|r| &r.inner_content),
            user_ov.as_ref().map(|o| &o.inner_content),
        );
        let denial =
            evaluate_effective_policy_denial(&eff, &tenant_id, canon_res, &act, body.branch_id);
        let allowed = denial.is_none();
        let audit_required = effective_requires_audit(&eff, canon_res, &act);
        let code = denial.as_ref().map(permission_check_denial_code);
        let reason = match denial {
            None => "Allowed by effective policy".to_string(),
            Some(ref d) if d.code == PolicyDenialCode::BranchNotAllowed => format!(
                "Requested branch is outside allowed branchIds [{}] (branchScope={})",
                eff.branch_ids.join(", "),
                eff.branch_scope
            ),
            Some(ref d) => format!(
                "Denied by effective policy: missing or blocked {}",
                d.required_permission
            ),
        };
        return HttpResponse::Ok().json(serde_json::json!({
            "allowed": allowed,
            "auditRequired": audit_required,
            "superAdmin": false,
            "tenantId": tenant_id,
            "userId": uid.to_string(),
            "role": eff.role,
            "branchScope": eff.branch_scope,
            "allowedBranches": eff.branch_ids,
            "hasUserOverride": eff.has_user_override,
            "resource": canon_res,
            "action": act,
            "branchId": body.branch_id,
            "code": code,
            "reason": reason
        }));
    }

    if is_super_admin_role(&role) {
        let blocked = is_system_immutable_blocked(canon_res, &act);
        return HttpResponse::Ok().json(serde_json::json!({
            "allowed": !blocked,
            "auditRequired": true,
            "superAdmin": true,
            "tenantId": tenant_id,
            "role": PLATFORM_SUPER_ADMIN_ROLE,
            "resource": canon_res,
            "action": act,
            "branchId": body.branch_id,
            "reason": if blocked { "System audit/log write forbidden" } else { "Platform SuperAdmin" }
        }));
    }

    let policy_opt = {
        let cache = s_data.cache.read().await;
        cache.get_role_policy(&tenant_id, &role).cloned()
    };
    let policy_opt = match policy_opt {
        Some(p) => Some(p),
        None => find_role_policy_in_db(&s_data.db, &tenant_id, &role)
            .await
            .ok()
            .flatten(),
    };
    let baseline = policy_opt
        .map(|p| p.inner_content)
        .or_else(|| synthesize_safe_role_baseline(&tenant_id, &role));
    let Some(policy) = baseline else {
        return HttpResponse::Ok().json(serde_json::json!({
            "allowed": false,
            "auditRequired": false,
            "superAdmin": false,
            "tenantId": tenant_id,
            "role": role,
            "resource": canon_res,
            "action": act,
            "branchId": body.branch_id,
            "code": "MISSING_ROLE_POLICY",
            "reason": "No PermissionResource configured for role in tenant (deny by default)"
        }));
    };

    let denial = evaluate_policy_denial(&policy, &tenant_id, canon_res, &act, body.branch_id);
    let allowed = denial.is_none();
    let audit_required = requires_audit(&policy, canon_res, &act);
    let code = denial.as_ref().map(permission_check_denial_code);
    HttpResponse::Ok().json(serde_json::json!({
        "allowed": allowed,
        "auditRequired": audit_required,
        "superAdmin": false,
        "tenantId": tenant_id,
        "role": role,
        "resource": canon_res,
        "action": act,
        "branchId": body.branch_id,
        "code": code,
        "reason": if allowed { "Allowed by role policy" } else { "Denied by role policy" }
    }))
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct UpsertUserPermissionOverrideRequest {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, alias = "branch_scope")]
    pub branch_scope: Option<String>,
    #[serde(default, alias = "branch_ids")]
    pub branch_ids: Option<Vec<Value>>,
    #[serde(default)]
    pub allow: Option<std::collections::BTreeMap<String, Vec<String>>>,
    #[serde(default)]
    pub deny: Option<std::collections::BTreeMap<String, Vec<String>>>,
    #[serde(default, alias = "require_audit")]
    pub require_audit: Option<Vec<String>>,
    #[serde(default, alias = "tenant_id")]
    pub tenant_id: Option<String>,
}

fn parse_branch_id_values(vals: Vec<Value>) -> Vec<String> {
    let mut out = Vec::with_capacity(vals.len());
    for v in vals {
        match v {
            Value::String(s) => {
                let t = s.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
            Value::Number(n) => out.push(n.to_string()),
            _ => {}
        }
    }
    out
}

async fn authorize_user_override_admin(
    req: &HttpRequest,
    s_data: &ServerData,
    allowed_actions: &[&str],
) -> Result<(CallerSnapshot, String), HttpResponse> {
    let Some(caller) = extract_caller_snapshot(req) else {
        return Err(unauthorized_response(build_unauthorized_body(
            "MISSING_AUTH_CLAIMS",
            "No authenticated user claims found on this request.",
            Some(format!("{} {}", req.method(), req.path())),
            "valid Bearer JWT authentication",
        )));
    };
    let caller_tenant = resolve_request_tenant_id(Some(req), s_data).await;
    if caller.is_super_admin || is_super_admin_role(&caller.role_name) {
        return Ok((caller, caller_tenant));
    }
    if caller.base_role.is_admin_or_above() || caller.role_name.eq_ignore_ascii_case("Admin") {
        return Ok((caller, caller_tenant));
    }
    let eff = resolve_effective_policy_for_request(req, s_data).await;
    let granted = eff.as_ref().is_some_and(|p| {
        allowed_actions.iter().any(|act| {
            evaluate_effective_policy_denial(p, &caller_tenant, "PermissionResource", act, None)
                .is_none()
        })
    });
    if granted {
        return Ok((caller, caller_tenant));
    }
    let primary_act = allowed_actions.first().copied().unwrap_or(action::ASSIGN);
    let denied = build_role_denied_body(
        Some(&caller.role_name),
        &[Roles::Admin, Roles::SuperAdmin],
        Some(format!("{} {}", req.method(), req.path())),
        Some("PermissionResource"),
        Some(primary_act),
        Some("Managing per-user permission overrides requires Admin or SuperAdmin access (or PermissionResource:ASSIGN)."),
    );
    emit_access_denied_audit(
        req,
        &caller_tenant,
        &caller.role_name,
        "PermissionResource",
        primary_act,
        None,
        &denied.message,
    );
    Err(forbidden_response(denied))
}

struct TargetUserContext {
    user_id: i32,
    tenant_id: String,
    role: String,
    assigned_branch_id: Option<String>,
}

async fn resolve_target_user_for_override(
    req: &HttpRequest,
    s_data: &ServerData,
    caller: &CallerSnapshot,
    caller_tenant: &str,
    target_user_id: i32,
) -> Result<TargetUserContext, HttpResponse> {
    let user_opt = {
        let cache = s_data.cache.read().await;
        cache
            .derived()
            .user_directory
            .find_user(Some(target_user_id), "")
            .map(|a| (**a).clone())
            .or_else(|| cache.read_ref(ResourceName::UserResource, target_user_id).cloned())
    };
    let user_row = match user_opt {
        Some(u) if u.inner_content.is_some() => u,
        _ => match crate::access::find_user_by_id_in_db(&s_data.db, target_user_id).await {
            Ok(Some(u)) if u.inner_content.is_some() => u,
            Ok(_) => {
                return Err(HttpResponse::NotFound().json(serde_json::json!({
                    "success": false,
                    "code": "USER_NOT_FOUND",
                    "message": format!("User {} not found", target_user_id),
                })));
            }
            Err(err) => {
                return Err(HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": format!("Failed to read user {}: {:?}", target_user_id, err),
                })));
            }
        },
    };

    let inner = user_row.inner_content.as_ref().unwrap_or(&Value::Null);
    let raw_tenant = narayani_core::extract_sangh_branch_from_resource(&user_row)
        .and_then(|sb| narayani_core::primary_sangh_branch(&sb).or(Some(sb)))
        .or_else(|| {
            inner
                .get("tenantId")
                .or_else(|| inner.get("tenant_id"))
                .and_then(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| caller_tenant.to_string());
    let target_tenant = normalize_tenant_id(&raw_tenant);
    let target_tenant = if target_tenant.is_empty() {
        caller_tenant.to_string()
    } else {
        target_tenant
    };

    let caller_is_sa = caller.is_super_admin || is_super_admin_role(&caller.role_name);
    if !caller_is_sa && !caller.has_all_branches && target_tenant != caller_tenant {
        let allowed_sb = caller.sangh_branch.as_deref().unwrap_or("");
        if !narayani_core::sangh_branch_list_matches(allowed_sb, &target_tenant) {
            let denied = build_tenant_denied_body(
                &format!(
                    "Forbidden: cannot manage permissions for user {} belonging to tenant '{}'.",
                    target_user_id, target_tenant
                ),
                Some("PermissionResource"),
                Some(action::ASSIGN),
                Some(target_tenant.clone()),
                vec![caller_tenant.to_string()],
                false,
            );
            emit_access_denied_audit(
                req,
                caller_tenant,
                &caller.role_name,
                "PermissionResource",
                action::ASSIGN,
                None,
                &denied.message,
            );
            return Err(forbidden_response(denied));
        }
    }

    let role = inner
        .get("role")
        .or_else(|| inner.get("userRole"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| "User".to_string());
    let assigned_branch_id = resolve_user_branch_id_from_value(inner);

    Ok(TargetUserContext {
        user_id: target_user_id,
        tenant_id: target_tenant,
        role,
        assigned_branch_id,
    })
}

async fn load_target_role_and_override(
    s_data: &ServerData,
    target: &TargetUserContext,
) -> Result<
    (
        Option<RolePermissionPolicy>,
        Option<UserPermissionOverrideResource>,
    ),
    String,
> {
    let (cached_role, cached_ov) = {
        let cache = s_data.cache.read().await;
        (
            cache.get_role_policy(&target.tenant_id, &target.role).cloned(),
            cache
                .get_user_permission_override(&target.tenant_id, target.user_id)
                .cloned(),
        )
    };
    let role_pol = match cached_role {
        Some(p) => Some(p.inner_content),
        None => match find_role_policy_in_db(&s_data.db, &target.tenant_id, &target.role).await? {
            Some(p) => {
                s_data.cache.write().await.upsert_role_policy(p.clone());
                Some(p.inner_content)
            }
            None => None,
        },
    };
    let user_ov = match cached_ov {
        Some(o) => Some(o),
        None => match find_user_override_in_db(&s_data.db, &target.tenant_id, target.user_id).await? {
            Some(o) => {
                s_data
                    .cache
                    .write()
                    .await
                    .upsert_user_permission_override(o.clone());
                Some(o)
            }
            None => None,
        },
    };
    Ok((role_pol, user_ov))
}

fn build_user_override_response_json(
    target: &TargetUserContext,
    role_policy_opt: Option<&RolePermissionPolicy>,
    user_override_opt: Option<&UserPermissionOverrideResource>,
) -> Value {
    let effective = resolve_effective_policy(
        &target.tenant_id,
        Some(target.user_id),
        &target.role,
        target.assigned_branch_id.as_deref(),
        role_policy_opt,
        user_override_opt.map(|o| &o.inner_content),
    );
    let display_role_policy = role_policy_opt
        .cloned()
        .or_else(|| synthesize_safe_role_baseline(&target.tenant_id, &target.role));
    serde_json::json!({
        "success": true,
        "tenantId": target.tenant_id,
        "userId": target.user_id.to_string(),
        "role": target.role,
        "assignedBranchId": target.assigned_branch_id,
        "hasUserOverride": user_override_opt.is_some(),
        "rolePolicy": display_role_policy,
        "userOverride": user_override_opt.map(|o| &o.inner_content),
        "effectivePolicy": effective,
    })
}

fn validate_non_super_admin_override_escalation(ov: &UserPermissionOverride) -> Result<(), String> {
    for (res, actions) in &ov.allow {
        if res == action::WILDCARD {
            return Err("Non-SuperAdmin cannot grant wildcard '*' resource permissions via user override".to_string());
        }
        if res == "PermissionResource" && !actions.is_empty() {
            return Err("Non-SuperAdmin cannot grant PermissionResource actions via user override".to_string());
        }
        if matches!(res.as_str(), "UserResource" | "SettingResource")
            && actions.iter().any(|a| a == action::WILDCARD)
        {
            return Err(format!(
                "Non-SuperAdmin cannot grant wildcard '*' actions on '{}' via user override",
                res
            ));
        }
    }
    Ok(())
}

async fn validate_branch_ids_in_tenant(
    s_data: &ServerData,
    tenant_id: &str,
    branch_ids: &[String],
) -> Result<(), String> {
    if branch_ids.is_empty() {
        return Ok(());
    }
    let cached_branches: Option<Vec<crate::resource::DatabaseResource>> = {
        let cache = s_data.cache.read().await;
        if cache.is_fully_loaded(ResourceName::BranchResource) {
            cache
                .read_all(ResourceName::BranchResource)
                .ok()
                .map(|rows| rows.into_iter().cloned().collect())
        } else {
            None
        }
    };
    let branch_rows = match cached_branches {
        Some(rows) => rows,
        None => s_data
            .db
            .read_all_resource(ResourceName::BranchResource)
            .await
            .map_err(|e| format!("Failed reading BranchResource for validation: {e:?}"))?,
    };

    let mut valid_ids = std::collections::HashSet::new();
    for b in &branch_rows {
        let Some(ref inner) = b.inner_content else {
            continue;
        };
        if inner.is_null() {
            continue;
        }
        let branch_tenant = narayani_core::extract_sangh_branch_from_resource(b)
            .map(|sb| normalize_tenant_id(&sb))
            .unwrap_or_default();
        if !branch_tenant.is_empty() && branch_tenant != tenant_id {
            continue;
        }
        if let Some(id) = b.id {
            valid_ids.insert(id.to_string());
        }
        if let Some(id_str) = narayani_core::extract_string_or_int(inner.get("id")) {
            let t = id_str.trim();
            if !t.is_empty() {
                valid_ids.insert(t.to_string());
            }
        }
    }

    for bid in branch_ids {
        if !valid_ids.contains(bid.trim()) {
            return Err(format!(
                "Unknown or cross-tenant branchId '{}' for tenant '{}'",
                bid, tenant_id
            ));
        }
    }
    Ok(())
}

/// `GET /api/v1/permissions/users/{user_id}` — returns role baseline, user override (nullable), and effective policy.
pub async fn get_user_permission_override(
    path: web::Path<i32>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let target_uid = path.into_inner();
    let (caller, caller_tenant) = match authorize_user_override_admin(
        &req,
        &s_data,
        &[action::READ, action::ASSIGN, action::UPDATE],
    )
    .await
    {
        Ok(ok) => ok,
        Err(resp) => return resp,
    };

    let target =
        match resolve_target_user_for_override(&req, &s_data, &caller, &caller_tenant, target_uid)
            .await
        {
            Ok(t) => t,
            Err(resp) => return resp,
        };

    match load_target_role_and_override(&s_data, &target).await {
        Ok((role_pol, user_ov)) => {
            let body = build_user_override_response_json(&target, role_pol.as_ref(), user_ov.as_ref());
            HttpResponse::Ok().json(body)
        }
        Err(err) => HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": err
        })),
    }
}

/// `PUT /api/v1/permissions/users/{user_id}` — creates/replaces a user's `USER_OVERRIDE` permission document.
pub async fn upsert_user_permission_override(
    path: web::Path<i32>,
    payload: web::Json<Value>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let target_uid = path.into_inner();
    let (caller, caller_tenant) =
        match authorize_user_override_admin(&req, &s_data, &[action::ASSIGN, action::UPDATE])
            .await
        {
            Ok(ok) => ok,
            Err(resp) => return resp,
        };

    let target =
        match resolve_target_user_for_override(&req, &s_data, &caller, &caller_tenant, target_uid)
            .await
        {
            Ok(t) => t,
            Err(resp) => return resp,
        };

    if is_super_admin_role(&target.role) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "code": "INVALID_TARGET_ROLE",
            "message": "Platform SuperAdmin cannot have a per-user override"
        }));
    }

    let raw = payload.into_inner();
    let inner_val = raw
        .get("inner_content")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or(raw);
    let parsed_req: UpsertUserPermissionOverrideRequest = match serde_json::from_value(inner_val) {
        Ok(r) => r,
        Err(err) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "code": "INVALID_PAYLOAD",
                "message": format!("Invalid user permission override payload: {err}")
            }));
        }
    };

    let caller_is_sa = caller.is_super_admin || is_super_admin_role(&caller.role_name);
    if !caller_is_sa {
        if let Some(ref req_t) = parsed_req
            .tenant_id
            .as_deref()
            .map(normalize_tenant_id)
            .filter(|s| !s.is_empty())
        {
            if *req_t != target.tenant_id {
                return forbidden_response(build_tenant_denied_body(
                    &format!(
                        "Forbidden: tenantId '{}' does not match target user's tenant '{}'.",
                        req_t, target.tenant_id
                    ),
                    Some("PermissionResource"),
                    Some(action::ASSIGN),
                    Some(req_t.clone()),
                    vec![target.tenant_id.clone()],
                    false,
                ));
            }
        }
    }

    let (role_pol, existing_ov) = match load_target_role_and_override(&s_data, &target).await {
        Ok(res) => res,
        Err(err) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": err
            }));
        }
    };

    let mut ov = UserPermissionOverride {
        schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
        scope_type: USER_OVERRIDE_SCOPE_TYPE.to_string(),
        tenant_id: target.tenant_id.clone(),
        user_id: target.user_id.to_string(),
        status: parsed_req
            .status
            .unwrap_or_else(|| "ACTIVE".to_string()),
        branch_scope: parsed_req
            .branch_scope
            .unwrap_or_else(|| BranchScope::Inherit.as_str().to_string()),
        branch_ids: parsed_req
            .branch_ids
            .map(parse_branch_id_values)
            .unwrap_or_default(),
        allow: parsed_req.allow.unwrap_or_default(),
        deny: parsed_req.deny.unwrap_or_default(),
        require_audit: parsed_req.require_audit.unwrap_or_default(),
        updated_by: caller.user_id,
        updated_at: Some(chrono::Utc::now().to_rfc3339()),
    };

    if let Err(errs) = normalize_and_validate_user_override(&mut ov) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "code": "VALIDATION_ERROR",
            "message": errs.join("; "),
            "errors": errs
        }));
    }

    if !caller_is_sa {
        if let Err(msg) = validate_non_super_admin_override_escalation(&ov) {
            emit_access_denied_audit(
                &req,
                &caller_tenant,
                &caller.role_name,
                "PermissionResource",
                action::ASSIGN,
                None,
                &msg,
            );
            return HttpResponse::Forbidden().json(serde_json::json!({
                "success": false,
                "code": "PRIVILEGE_ESCALATION_DENIED",
                "message": msg
            }));
        }
    }

    if !ov.branch_ids.is_empty() {
        if let Err(msg) =
            validate_branch_ids_in_tenant(&s_data, &target.tenant_id, &ov.branch_ids).await
        {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "code": "INVALID_BRANCH_ID",
                "message": msg
            }));
        }
    }

    let before_state = existing_ov
        .as_ref()
        .and_then(|o| serde_json::to_value(&o.inner_content).ok());
    let existed = existing_ov.is_some();

    let saved_res = if let Some(mut existing) = existing_ov {
        existing.inner_content = ov.clone();
        let Some(row_id) = existing.id else {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": "Existing user permission override is missing primary key id"
            }));
        };
        if let Err(err) = s_data
            .db
            .update_resource(
                ResourceName::PermissionResource,
                row_id,
                existing.to_database_resource(),
            )
            .await
        {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to update user permission override: {err:?}")
            }));
        }
        existing
    } else {
        let draft = UserPermissionOverrideResource {
            id: None,
            resource_name: ResourceName::PermissionResource,
            inner_content: ov.clone(),
            external_content: Some(serde_json::json!({})),
        };
        let row_id = match s_data
            .db
            .create_resource(ResourceName::PermissionResource, draft.to_database_resource())
            .await
        {
            Ok(id) => id,
            Err(err) => {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": format!("Failed to create user permission override: {err:?}")
                }));
            }
        };
        UserPermissionOverrideResource {
            id: Some(row_id),
            ..draft
        }
    };

    s_data
        .cache
        .write()
        .await
        .upsert_user_permission_override(saved_res.clone());

    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(&req),
        category: AuditCategory::AccessControl,
        action: if existed {
            AuditAction::PermissionUpdate
        } else {
            AuditAction::PermissionGrant
        },
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PermissionResource".to_string()),
        resource_id: saved_res.id.map(|i| i.to_string()),
        summary: format!(
            "Upserted user permission override for userId={} (tenant='{}', branchScope='{}')",
            target.user_id, target.tenant_id, ov.branch_scope
        ),
        before_state,
        after_state: serde_json::to_value(&saved_res.inner_content).ok(),
        branch_override: Some(target.tenant_id.clone()),
        metadata: Some(serde_json::json!({
            "action": "PermissionResource:ASSIGN",
            "tenantId": target.tenant_id,
            "targetUserId": target.user_id,
            "branchScope": ov.branch_scope,
            "branchIds": ov.branch_ids,
        })),
        ..Default::default()
    });

    let body = build_user_override_response_json(&target, role_pol.as_ref(), Some(&saved_res));
    HttpResponse::Ok().json(body)
}

/// `DELETE /api/v1/permissions/users/{user_id}` — removes the user's permission override and resets to role baseline.
pub async fn delete_user_permission_override(
    path: web::Path<i32>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let target_uid = path.into_inner();
    let (caller, caller_tenant) =
        match authorize_user_override_admin(&req, &s_data, &[action::ASSIGN, action::UPDATE])
            .await
        {
            Ok(ok) => ok,
            Err(resp) => return resp,
        };

    let target =
        match resolve_target_user_for_override(&req, &s_data, &caller, &caller_tenant, target_uid)
            .await
        {
            Ok(t) => t,
            Err(resp) => return resp,
        };

    let (role_pol, existing_ov) = match load_target_role_and_override(&s_data, &target).await {
        Ok(res) => res,
        Err(err) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": err
            }));
        }
    };

    let before_state = existing_ov
        .as_ref()
        .and_then(|o| serde_json::to_value(&o.inner_content).ok());
    let deleted_row_id = existing_ov.as_ref().and_then(|o| o.id);

    if let Some(row_id) = deleted_row_id {
        if let Err(err) = s_data
            .db
            .delete_resource(ResourceName::PermissionResource, row_id)
            .await
        {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to delete user permission override: {err:?}")
            }));
        }
    }

    s_data
        .cache
        .write()
        .await
        .remove_user_permission_override(&target.tenant_id, target.user_id);

    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(&req),
        category: AuditCategory::AccessControl,
        action: AuditAction::PermissionUpdate,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PermissionResource".to_string()),
        resource_id: deleted_row_id.map(|i| i.to_string()),
        summary: format!(
            "Deleted user permission override for userId={} (tenant='{}'); reset to role '{}' baseline",
            target.user_id, target.tenant_id, target.role
        ),
        before_state,
        after_state: Some(Value::Null),
        branch_override: Some(target.tenant_id.clone()),
        metadata: Some(serde_json::json!({
            "action": "PermissionResource:ASSIGN",
            "tenantId": target.tenant_id,
            "targetUserId": target.user_id,
            "resetToRole": target.role,
        })),
        ..Default::default()
    });

    let body = build_user_override_response_json(&target, role_pol.as_ref(), None);
    HttpResponse::Ok().json(body)
}

/// `POST /api/v1/permissions/seed-defaults` — seeds explicit Admin, Cashier, and Viewer role policies for a tenant.
pub async fn seed_default_role_policies(
    payload: web::Json<SeedDefaultsRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let perm_check = enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        action::REPAIR_ACCESS_CONTROL,
        extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(body) = perm_check.denied_body() {
        return forbidden_response(body);
    }
    if matches!(perm_check, PermissionCheckOutcome::FallbackLegacy) && !caller_is_super_admin(&req) {
        let cur_role = extract_caller_snapshot(&req).map(|c| c.role_name);
        return forbidden_response(build_role_denied_body(
            cur_role.as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("PermissionResource"),
            Some(action::REPAIR_ACCESS_CONTROL),
            None,
        ));
    }

    let body = payload.into_inner();
    let tenant_id = match body
        .tenant_id
        .as_deref()
        .map(normalize_tenant_id)
        .filter(|s| !s.is_empty())
    {
        Some(t) => t,
        None => resolve_request_tenant_id(Some(&req), &s_data).await,
    };

    let actor_id = extract_caller_snapshot(&req).and_then(|c| c.user_id);
    let cashier_branches = body.cashier_branch_ids.unwrap_or_else(|| vec![1, 2]);
    let defaults = vec![
        default_admin_policy(&tenant_id, actor_id),
        default_cashier_policy(&tenant_id, cashier_branches, actor_id),
        default_viewer_policy(&tenant_id, actor_id),
        default_user_policy(&tenant_id, actor_id),
        default_operator_policy(&tenant_id, actor_id),
    ];

    let mut created = Vec::new();
    let mut skipped = Vec::new();

    for pol in defaults {
        let role_name = pol.role.clone();
        match create_role_policy_in_db(&s_data, pol, Some(serde_json::json!({}))).await {
            Ok(res) => created.push(res),
            Err(PermissionError::Conflict(_)) => skipped.push(role_name),
            Err(err) => return err.to_http_response(),
        }
    }

    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(&req),
        category: AuditCategory::AccessControl,
        action: AuditAction::PermissionGrant,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PermissionResource".to_string()),
        summary: format!(
            "Seeded default role policies for tenant '{}': {} created, {} skipped",
            tenant_id,
            created.len(),
            skipped.len()
        ),
        branch_override: Some(tenant_id.clone()),
        metadata: Some(serde_json::json!({
            "tenantId": tenant_id,
            "createdRoles": created.iter().map(|c| &c.inner_content.role).collect::<Vec<_>>(),
            "skippedRoles": skipped,
            "auditRequired": true,
        })),
        ..Default::default()
    });

    HttpResponse::Ok().json(serde_json::json!({
        "tenantId": tenant_id,
        "createdCount": created.len(),
        "skippedRoles": skipped,
        "created": created,
    }))
}

/// `POST /api/v1/permissions/repair` — reloads & validates `PermissionResource` role policies into cache.
pub async fn repair_access_control(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let perm_check = enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        action::REPAIR_ACCESS_CONTROL,
        extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(body) = perm_check.denied_body() {
        return forbidden_response(body);
    }
    if matches!(perm_check, PermissionCheckOutcome::FallbackLegacy) && !caller_is_super_admin(&req) {
        let cur_role = extract_caller_snapshot(&req).map(|c| c.role_name);
        return forbidden_response(build_role_denied_body(
            cur_role.as_deref(),
            &[Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("PermissionResource"),
            Some(action::REPAIR_ACCESS_CONTROL),
            None,
        ));
    }

    let rows = match s_data
        .db
        .read_all_resource(ResourceName::PermissionResource)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to read PermissionResource table: {e:?}")
            }));
        }
    };

    let raw_rows = rows.clone();
    let mut reloaded = 0usize;
    let mut invalid = Vec::new();
    let mut valid_policies = Vec::new();
    let mut valid_overrides = Vec::new();
    let mut legacy_by_user = std::collections::HashMap::new();

    for row in rows {
        let Some(ref inner) = row.inner_content else {
            continue;
        };
        if is_user_permission_override_payload(inner) {
            match UserPermissionOverrideResource::from_database_resource(&row) {
                Ok(mut parsed) => {
                    if let Err(errs) = normalize_and_validate_user_override(&mut parsed.inner_content) {
                        invalid.push(serde_json::json!({
                            "id": row.id,
                            "errors": errs
                        }));
                    } else {
                        valid_overrides.push(parsed);
                    }
                }
                Err(err) => {
                    invalid.push(serde_json::json!({
                        "id": row.id,
                        "errors": [err]
                    }));
                }
            }
        } else if is_role_permission_payload(inner) {
            match RolePermissionResource::from_database_resource(&row) {
                Ok(mut parsed) => {
                    if let Err(errs) = normalize_and_validate_policy(&mut parsed.inner_content) {
                        invalid.push(serde_json::json!({
                            "id": row.id,
                            "errors": errs
                        }));
                    } else {
                        valid_policies.push(parsed);
                        reloaded += 1;
                    }
                }
                Err(err) => {
                    invalid.push(serde_json::json!({
                        "id": row.id,
                        "errors": [err]
                    }));
                }
            }
        } else if let Some(uid) = crate::access::extract_permission_user_id(inner) {
            legacy_by_user.insert(uid, row);
        }
    }
    s_data
        .cache
        .write()
        .await
        .replace_hydrated_permissions_with_raw(
            raw_rows,
            valid_policies,
            valid_overrides,
            legacy_by_user,
        );

    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(&req),
        category: AuditCategory::AccessControl,
        action: AuditAction::PermissionUpdate,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PermissionResource".to_string()),
        summary: format!(
            "Repaired access control cache: {} role policies loaded, {} invalid",
            reloaded,
            invalid.len()
        ),
        metadata: Some(serde_json::json!({
            "action": action::REPAIR_ACCESS_CONTROL,
            "reloadedCount": reloaded,
            "invalidCount": invalid.len(),
            "auditRequired": true,
        })),
        ..Default::default()
    });

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "reloadedCount": reloaded,
        "invalid": invalid
    }))
}

pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/catalog", web::get().to(get_action_catalog))
        .route("/me", web::get().to(get_my_role_permission))
        .route("/check", web::post().to(check_permission_endpoint))
        .route("/seed-defaults", web::post().to(seed_default_role_policies))
        .route("/repair", web::post().to(repair_access_control))
        .route("/users/{user_id}", web::get().to(get_user_permission_override))
        .route("/users/{user_id}", web::put().to(upsert_user_permission_override))
        .route("/users/{user_id}", web::delete().to(delete_user_permission_override))
        .route("", web::get().to(list_role_policies))
        .route("", web::post().to(create_role_permission))
        .route("/{id}", web::put().to(update_role_permission_by_id))
        .route(
            "/{tenant_id}/{role}",
            web::get().to(get_role_policy_by_tenant_role),
        );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_action_catalog_covers_all_15_resources_and_custom_domain_actions() {
        let catalog = action_catalog();
        assert_eq!(catalog.len(), 17);
        assert!(is_valid_action_for_resource("FileResource", "CREATE"));
        assert!(is_system_immutable_blocked("ArchivedBillResource", "DELETE"));
        assert!(is_system_immutable_blocked("ArchivedBillResource", "UPDATE"));
        assert!(is_system_immutable_blocked("ArchivedBillResource", "CREATE"));
        assert!(!is_system_immutable_blocked("ArchivedBillResource", "READ"));
        assert!(is_valid_action_for_resource(
            "VehicleResource",
            "CONFIRM_NUMBER_CHANGE"
        ));
        assert!(is_valid_action_for_resource(
            "PermissionResource",
            "REPAIR_ACCESS_CONTROL"
        ));
        assert!(is_valid_action_for_resource("BillResource", "CANCEL"));
        assert!(is_valid_action_for_resource("ReportResource", "EXPORT"));
        assert!(!is_valid_action_for_resource("ReportResource", "DELETE"));
        assert!(is_system_immutable_blocked("AuditTrailResource", "DELETE"));
        assert!(is_system_immutable_blocked("ActionLogsResource", "CREATE"));
        assert!(!is_system_immutable_blocked("AuditTrailResource", "READ"));
    }

    #[test]
    fn test_full_admin_json_parses_validates_and_evaluates_correctly() {
        let raw = serde_json::json!({
          "resource_name": "PermissionResource",
          "inner_content": {
            "schemaVersion": "1.0",
            "tenantId": "loadboard-sthaniya",
            "role": "Admin",
            "status": "ACTIVE",
            "branchIds": [],
            "allow": {
              "BillResource": [
                "CREATE", "READ", "UPDATE", "CANCEL", "CORRECT",
                "PRINT", "REPRINT", "REPAIR_INVOICE", "VOID"
              ],
              "MemberResource": [
                "CREATE", "READ", "UPDATE", "DELETE",
                "CHANGE_OWNER", "RECONCILE", "BLACKLIST", "UNBLACKLIST"
              ],
              "VehicleResource": [
                "CREATE", "READ", "UPDATE", "DELETE",
                "CONFIRM_NUMBER_CHANGE", "DISPLACE", "BLACKLIST", "UNBLACKLIST"
              ],
              "VehicleCategoryResource": ["CREATE", "READ", "UPDATE", "DELETE"],
              "BillingRuleResource": ["CREATE", "READ", "UPDATE", "DELETE", "ACTIVATE", "DEACTIVATE"],
              "BillingEntityResource": ["CREATE", "READ", "UPDATE", "DELETE"],
              "BranchResource": ["CREATE", "READ", "UPDATE", "DELETE"],
              "ReportResource": ["READ", "EXPORT"],
              "SettingResource": ["READ", "UPDATE", "MANAGE_FISCAL_YEAR", "MANAGE_SMS"],
              "UserResource": [
                "CREATE", "READ", "UPDATE", "DELETE",
                "RESET_PASSWORD", "ACTIVATE", "DEACTIVATE"
              ],
              "PermissionResource": [
                "CREATE", "READ", "UPDATE", "ASSIGN", "REPAIR_ACCESS_CONTROL"
              ],
              "CacheResource": ["READ", "CLEAR"],
              "ActionLogsResource": ["READ", "EXPORT"],
              "AuditTrailResource": ["READ", "EXPORT"]
            },
            "deny": {
              "BillResource": ["DELETE"],
              "PermissionResource": ["DELETE"],
              "ActionLogsResource": ["CREATE", "UPDATE", "DELETE"],
              "AuditTrailResource": ["CREATE", "UPDATE", "DELETE"]
            },
            "requireAudit": [
              "BillResource:CANCEL",
              "BillResource:CORRECT",
              "BillResource:REPAIR_INVOICE",
              "BillResource:VOID",
              "VehicleResource:CONFIRM_NUMBER_CHANGE",
              "MemberResource:CHANGE_OWNER",
              "PermissionResource:ASSIGN",
              "PermissionResource:REPAIR_ACCESS_CONTROL",
              "UserResource:RESET_PASSWORD"
            ],
            "createdBy": 3,
            "updatedBy": 3
          },
          "external_content": {}
        });

        let (mut policy, external) = extract_wrapped_or_flat_policy(raw).unwrap();
        assert_eq!(external, Some(serde_json::json!({})));
        assert!(normalize_and_validate_policy(&mut policy).is_ok());

        // Slug normalization matches "Loadboard sthaniya" -> "loadboard-sthaniya"
        assert!(is_allowed(
            &policy,
            "Loadboard sthaniya",
            "VehicleResource",
            "CONFIRM_NUMBER_CHANGE",
            Some(9)
        ));
        assert!(is_allowed(
            &policy,
            "loadboard-sthaniya",
            "PermissionResource",
            "REPAIR_ACCESS_CONTROL",
            None
        ));

        let admin_default = default_admin_policy("loadboard-sthaniya", Some(1));
        assert!(!is_allowed(
            &admin_default,
            "loadboard-sthaniya",
            "PermissionResource",
            "REPAIR_ACCESS_CONTROL",
            None
        ));
        assert!(!is_allowed(
            &admin_default,
            "loadboard-sthaniya",
            "ActionLogsResource",
            "READ",
            None
        ));
        assert!(!is_allowed(
            &admin_default,
            "loadboard-sthaniya",
            "BillingRuleResource",
            "DELETE",
            None
        ));
        for act in ["CREATE", "UPDATE", "ACTIVATE", "DEACTIVATE"] {
            assert!(is_allowed(
                &admin_default,
                "loadboard-sthaniya",
                "BillingRuleResource",
                act,
                None
            ));
        }
        assert!(!is_allowed(
            &admin_default,
            "other-tenant",
            "BillingRuleResource",
            "CREATE",
            None
        ));
        assert!(!is_allowed(
            &admin_default,
            "other-tenant",
            "BillingRuleResource",
            "UPDATE",
            None
        ));
        assert!(is_allowed(
            &policy,
            "loadboard-sthaniya",
            "ActionLogsResource",
            "READ",
            None
        ));
        assert!(is_allowed(
            &policy,
            "loadboard-sthaniya",
            "BillingRuleResource",
            "DELETE",
            None
        ));
        assert!(!is_allowed(
            &policy,
            "loadboard-sthaniya",
            "BillResource",
            "DELETE",
            Some(1)
        ));
        assert!(!is_allowed(
            &policy,
            "loadboard-sthaniya",
            "AuditTrailResource",
            "CREATE",
            None
        ));
        assert!(!is_allowed(
            &policy,
            "other-tenant",
            "BillResource",
            "READ",
            None
        ));
        assert!(requires_audit(&policy, "VehicleResource", "CONFIRM_NUMBER_CHANGE"));
        assert!(!requires_audit(&policy, "BillResource", "READ"));
    }

    #[test]
    fn test_cashier_viewer_deny_wins_and_validation_rejections() {
        let cashier = default_cashier_policy("loadboard-sthaniya", vec![1, 2], Some(1));
        assert!(is_allowed(&cashier, "loadboard-sthaniya", "BillResource", "CREATE", Some(1)));
        assert!(is_allowed(&cashier, "loadboard-sthaniya", "BillResource", "PRINT", Some(2)));
        assert!(!is_allowed(&cashier, "loadboard-sthaniya", "BillResource", "CREATE", Some(3)));
        assert!(!is_allowed(&cashier, "loadboard-sthaniya", "BillResource", "CANCEL", Some(1)));
        assert!(!is_allowed(&cashier, "loadboard-sthaniya", "SettingResource", "UPDATE", None));

        let mut inactive_cashier = cashier.clone();
        inactive_cashier.status = "INACTIVE".to_string();
        assert!(!is_allowed(&inactive_cashier, "loadboard-sthaniya", "BillResource", "READ", Some(1)));

        let viewer = default_viewer_policy("loadboard-sthaniya", Some(1));
        assert!(is_allowed(&viewer, "loadboard-sthaniya", "BillResource", "READ", Some(5)));
        assert!(!is_allowed(&viewer, "loadboard-sthaniya", "BillResource", "CREATE", Some(5)));
        assert!(!is_allowed(&viewer, "loadboard-sthaniya", "UserResource", "READ", None));
        assert!(!is_allowed(&viewer, "loadboard-sthaniya", "PermissionResource", "READ", None));
        assert!(!is_allowed(&viewer, "loadboard-sthaniya", "SettingResource", "READ", None));

        // SuperAdmin must not be created in DB
        let mut super_admin = default_admin_policy("loadboard-sthaniya", None);
        super_admin.role = "SuperAdmin".to_string();
        assert!(normalize_and_validate_policy(&mut super_admin).is_err());

        // Granting CREATE/UPDATE/DELETE on AuditTrailResource or ActionLogsResource is rejected
        let mut bad_audit = default_viewer_policy("loadboard-sthaniya", None);
        bad_audit
            .allow
            .insert("AuditTrailResource".to_string(), svec(&["DELETE"]));
        assert!(normalize_and_validate_policy(&mut bad_audit).is_err());
    }

    #[actix_web::test]
    async fn test_permission_http_lifecycle_uniqueness_and_access_denied_audit() {
        let (s_data, _) = crate::access::test_helpers::create_mock_server_data_with_state(
            crate::access::test_helpers::MockDbState::default(),
        )
        .await;

        let admin_req = actix_web::test::TestRequest::default().to_http_request();
        admin_req.extensions_mut().insert(crate::auth::Claims {
            sub: "admin@narayani.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(3),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("loadboard-sthaniya".to_string()),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let super_req = actix_web::test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(crate::auth::Claims {
            sub: "superadmin@narayani.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::SuperAdmin,
            user_id: Some(99),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: None,
            sangh_branch: None,
            allowed_routes: None,
            branch_id: None,
        });

        let cashier_email = format!("cashier-{}@narayani.com", audit::generate_audit_id());
        let cashier_req = actix_web::test::TestRequest::default().to_http_request();
        cashier_req.extensions_mut().insert(crate::auth::Claims {
            sub: cashier_email.clone(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::User,
            user_id: Some(12),
            jti: None,
            role_name: Some("Cashier".to_string()),
            tenant_id: Some("loadboard-sthaniya".to_string()),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        // 0. Catalog endpoint returns all 17 resources
        let cat_resp = get_action_catalog().await;
        assert_eq!(cat_resp.status(), StatusCode::OK);
        let cat_body: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(cat_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(cat_body["schemaVersion"], PERMISSION_SCHEMA_VERSION);
        assert_eq!(cat_body["resources"].as_array().unwrap().len(), 17);

        // Tenant Admin is denied (403) seeding/mutating role policies; SuperAdmin succeeds (200)
        let denied_seed = seed_default_role_policies(
            web::Json(SeedDefaultsRequest {
                tenant_id: Some("Loadboard sthaniya".to_string()),
                cashier_branch_ids: Some(vec![1, 2]),
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_seed.status(), StatusCode::FORBIDDEN);

        // 1. Seed default Admin, Cashier ([1,2]), Viewer policies as SuperAdmin
        let seed_resp = seed_default_role_policies(
            web::Json(SeedDefaultsRequest {
                tenant_id: Some("Loadboard sthaniya".to_string()),
                cashier_branch_ids: Some(vec![1, 2]),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(seed_resp.status(), StatusCode::OK);

        // 1b. Query /me, list, get by tenant/role, and update by id
        let me_resp = get_my_role_permission(cashier_req.clone(), s_data.clone()).await;
        assert_eq!(me_resp.status(), StatusCode::OK);

        let list_resp = list_role_policies(
            admin_req.clone(),
            web::Query(ListPoliciesQuery {
                tenant_id: Some("Loadboard sthaniya".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(list_resp.status(), StatusCode::OK);
        let list_body: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(list_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(list_body["total"], 5);

        let get_cashier = get_role_policy_by_tenant_role(
            web::Path::from(("loadboard-sthaniya".to_string(), "Cashier".to_string())),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(get_cashier.status(), StatusCode::OK);
        let cashier_res: RolePermissionResource = serde_json::from_slice(
            &actix_web::body::to_bytes(get_cashier.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let cashier_id = cashier_res.id.unwrap();

        let denied_upd = update_role_permission_by_id(
            web::Path::from(cashier_id),
            web::Json(serde_json::json!({
                "schemaVersion": "1.0",
                "tenantId": "loadboard-sthaniya",
                "role": "Cashier",
                "status": "ACTIVE",
                "branchIds": [1, 2, 4],
                "allow": cashier_res.inner_content.allow,
                "deny": {}
            })),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_upd.status(), StatusCode::FORBIDDEN);

        let upd_resp = update_role_permission_by_id(
            web::Path::from(cashier_id),
            web::Json(serde_json::json!({
                "schemaVersion": "1.0",
                "tenantId": "loadboard-sthaniya",
                "role": "Cashier",
                "status": "ACTIVE",
                "branchIds": [1, 2, 4],
                "allow": cashier_res.inner_content.allow,
                "deny": {}
            })),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(upd_resp.status(), StatusCode::OK);

        // 2. Duplicate creation for (loadboard-sthaniya, Cashier) must return 409 Conflict
        let dup_resp = create_role_permission(
            web::Json(serde_json::json!({
                "schemaVersion": "1.0",
                "tenantId": "loadboard-sthaniya",
                "role": "Cashier",
                "branchIds": [1],
                "allow": { "BillResource": ["READ"] }
            })),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(dup_resp.status(), StatusCode::CONFLICT);

        // 3. Cashier is denied PermissionResource:UPDATE and receives ACCESS_DENIED audit entry
        let denied_outcome = enforce_request_permission(
            &cashier_req,
            &s_data,
            "PermissionResource",
            "UPDATE",
            Some(1),
        )
        .await;
        let denied_body = denied_outcome
            .denied_body()
            .expect("expected structured denied body");
        assert_eq!(denied_body.code, "PERMISSION_NOT_GRANTED");
        assert_eq!(
            denied_body.missing_access.required_permission.as_deref(),
            Some("PermissionResource:UPDATE")
        );
        assert_eq!(denied_body.support_contact, "SuperAdmin");

        // Wrong branch returns BRANCH_NOT_ALLOWED with allowedBranches + Admin/SuperAdmin guidance
        let branch_denied = enforce_request_permission(
            &cashier_req,
            &s_data,
            "BillResource",
            "CREATE",
            Some(9),
        )
        .await
        .denied_body()
        .expect("expected branch denial");
        assert_eq!(branch_denied.code, "BRANCH_NOT_ALLOWED");
        assert_eq!(branch_denied.missing_access.requested_branch.as_deref(), Some("9"));
        assert_eq!(
            branch_denied.missing_access.allowed_branches,
            vec!["1".to_string(), "2".to_string(), "4".to_string()]
        );
        assert_eq!(branch_denied.support_contact, "Admin or SuperAdmin");

        audit::flush_audit_trail().await;

        let denied_logs = audit::global_audit_logger()
            .query(&audit::AuditTrailQuery {
                actor: Some(cashier_email),
                action: Some("ACCESS_DENIED".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(denied_logs.total, 2);

        // 4. Dry-run check endpoint evaluates custom actions cleanly
        let chk_resp = check_permission_endpoint(
            web::Json(CheckPermissionRequest {
                tenant_id: Some("loadboard-sthaniya".to_string()),
                user_id: None,
                role: Some("Admin".to_string()),
                resource: "VehicleResource".to_string(),
                action: "CONFIRM_NUMBER_CHANGE".to_string(),
                branch_id: Some(1),
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(chk_resp.status(), StatusCode::OK);
        let chk_body: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(chk_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(chk_body["allowed"], true);
        assert_eq!(chk_body["auditRequired"], true);

        // 5. Repair endpoint requires SuperAdmin and re-hydrates role_policies from DB
        let denied_repair = repair_access_control(admin_req, s_data.clone()).await;
        assert_eq!(denied_repair.status(), StatusCode::FORBIDDEN);
        let denied_repair_body: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(denied_repair.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(denied_repair_body["code"], "PERMISSION_EXPLICITLY_DENIED");
        assert_eq!(
            denied_repair_body["missingAccess"]["requiredPermission"],
            "PermissionResource:REPAIR_ACCESS_CONTROL"
        );
        assert_eq!(denied_repair_body["supportContact"], "SuperAdmin");

        let repair_resp = repair_access_control(super_req, s_data.clone()).await;
        assert_eq!(repair_resp.status(), StatusCode::OK);
        let repair_body: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(repair_resp.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(repair_body["reloadedCount"], 5);
    }

    #[actix_web::test]
    async fn test_per_user_permission_overrides_branch_scope_and_bills_enforcement() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use crate::middleware::AuthMiddleware;
        use actix_web::{test as actix_test, App};
        use serde_json::json;

        let tenant_a = "Loadboard sthaniya";
        let tenant_b = "Pokhara Sangh";
        let mut mock_db = MockDbState::default();

        // Branches in tenant A (3, 4, 5) and tenant B (9)
        for (bid, code, name, tenant) in [
            (3, "CHW", "Chitwan", tenant_a),
            (4, "PKR", "Pokhara", tenant_a),
            (5, "BRG", "Birgunj", tenant_a),
            (9, "OTH", "Other Branch", tenant_b),
        ] {
            mock_db.seed(
                ResourceName::BranchResource,
                crate::resource::DatabaseResource {
                    id: Some(bid),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(json!({
                        "id": bid.to_string(),
                        "code": code,
                        "name": name,
                        "status": "ACTIVE",
                        "sanghBranch": tenant,
                        "billingEntityIds": ["10"],
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.to_string()),
                },
            );
        }

        // BillingEntity 10
        mock_db.seed(
            ResourceName::BillingEntityResource,
            crate::resource::DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(json!({
                    "id": "10",
                    "name": "Main Entity",
                    "prefix": "LB",
                    "sanghBranch": tenant_a,
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );

        // SettingResource for tenant A
        mock_db.seed(
            ResourceName::SettingResource,
            crate::resource::DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghCode": "LB",
                    "sanghBranch": tenant_a,
                    "fiscalYear": {
                        "active": { "startYear": 2083, "endYear": 2084 },
                        "billing": {
                            "allowCurrentYear": true,
                            "allowPreviousYear": true,
                            "allowFutureYear": true,
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );

        // Users: SuperAdmin(1), BranchUser(2, branch 3), TenantAdminA(3), TenantAdminB(4), ColleagueUser(6, branch 3)
        let pw_hash = "Secret@123";
        for (uid, email, role, branch_id, tenant, all_b) in [
            (1, "super@narayani.test", "SuperAdmin", None, None, true),
            (2, "user2@narayani.test", "User", Some("3"), Some(tenant_a), false),
            (3, "admina@narayani.test", "Admin", Some("3"), Some(tenant_a), false),
            (4, "adminb@narayani.test", "Admin", Some("9"), Some(tenant_b), false),
            (6, "user6@narayani.test", "User", Some("3"), Some(tenant_a), false),
        ] {
            mock_db.seed(
                ResourceName::UserResource,
                crate::resource::DatabaseResource {
                    id: Some(uid),
                    resource_name: Some(ResourceName::UserResource),
                    inner_content: Some(json!({
                        "id": uid,
                        "name": format!("User {uid}"),
                        "email": email,
                        "password": pw_hash,
                        "role": role,
                        "branchId": branch_id,
                        "allBranches": all_b,
                        "sanghBranch": tenant,
                    })),
                    external_content: None,
                    sangh_branch: tenant.map(str::to_string),
                },
            );
        }

        // Vehicle in tenant A
        mock_db.seed(
            ResourceName::VehicleResource,
            crate::resource::DatabaseResource {
                id: Some(700),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36071,
                    "VehicleNumber": "NA-6-KHA-5702",
                    "NormalizedVehicleNumber": "NA-6-KHA-5702",
                    "VehicleType": "Truck 10 wheeler",
                    "sanghBranch": tenant_a,
                    "Owners": [{ "Name": "Owner One", "Phone": "9800000001" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );

        // Bills across branches 3, 4, 5 (bill 501 created by user 2, bill 502 created by user 6)
        for (bid, br_id, br_name, creator_uid, creator_email, rec_no) in [
            (501, "3", "Chitwan", 2, "user2@narayani.test", "LB-3.1"),
            (502, "3", "Chitwan", 6, "user6@narayani.test", "LB-3.2"),
            (503, "4", "Pokhara", 6, "user6@narayani.test", "LB-4.1"),
            (504, "5", "Birgunj", 6, "user6@narayani.test", "LB-5.1"),
        ] {
            mock_db.seed(
                ResourceName::BillResource,
                crate::resource::DatabaseResource {
                    id: Some(bid),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(json!({
                        "receiptNumber": rec_no,
                        "status": "PAID",
                        "paymentMethod": "CASH",
                        "billingDate": "2026-12-13",
                        "periodStart": "2026-12-13",
                        "periodEnd": "2027-02-10",
                        "fiscalYear": "2083/84",
                        "billingType": "MEMBERSHIP",
                        "sanghBranch": tenant_a,
                        "total": 1500,
                        "branch": { "id": br_id, "name": br_name },
                        "createdBy": { "id": creator_uid, "email": creator_email },
                        "vehicle": {
                            "id": "36071",
                            "vehicleNumber": "NA-6-KHA-5702",
                            "ownerName": "Owner One",
                            "vehicleType": "Truck 10 wheeler"
                        },
                        "items": [{ "title": "Fee", "amount": 1500, "feeHeadId": "148", "billingEntityId": "10" }],
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant_a.to_string()),
                },
            );
        }

        let (s_data, _db_state) = create_mock_server_data_with_state(mock_db).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        hydrate_role_policies(&s_data).await;
        for bid in [501, 502, 503, 504] {
            crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, bid, false)
                .await;
        }

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/auth")
                        .route("/login", web::post().to(crate::login::login)),
                )
                .service(
                    web::scope("/api/v1/access")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(crate::access::configure_routes),
                )
                .service(
                    web::scope("/api/v1/permissions")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .configure(configure_routes),
                )
                .service(
                    web::scope("/api/v1/bills")
                        .service(
                            web::resource("/list")
                                .route(web::get().to(crate::views::bills_list_handler))
                                .wrap(AuthMiddleware::with_roles(&[
                                    Roles::User,
                                    Roles::Admin,
                                    Roles::Operator,
                                    Roles::SuperAdmin,
                                ])),
                        )
                        .service(
                            web::resource("/by-vehicle")
                                .route(web::get().to(crate::views::bills_by_vehicle_handler))
                                .wrap(AuthMiddleware::with_roles(&[
                                    Roles::User,
                                    Roles::Admin,
                                    Roles::Operator,
                                    Roles::SuperAdmin,
                                ])),
                        )
                        .service(
                            web::resource("/create")
                                .route(web::post().to(crate::billing_actions::create_bill))
                                .wrap(AuthMiddleware::with_roles(&[
                                    Roles::User,
                                    Roles::Admin,
                                    Roles::Operator,
                                    Roles::SuperAdmin,
                                ])),
                        )
                        .service(
                            web::resource("/repair/{id}")
                                .route(web::put().to(crate::billing_actions::repair_bill))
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
                        .route("/bootstrap", web::get().to(crate::views::bootstrap_handler))
                        .route(
                            "/read/{resource_name}/{id}",
                            web::get().to(crate::actions::read),
                        )
                        .route(
                            "/search/{resource_name}/{search_item}/{search_query}/{limit}",
                            web::get().to(crate::actions::search),
                        ),
                ),
        )
        .await;

        let super_tok = crate::auth::create_jwt_with_tenant_routes_and_branch(
            "super@narayani.test",
            &Roles::SuperAdmin,
            Some(1),
            Some("SuperAdmin".to_string()),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let admin_a_tok = crate::auth::create_jwt_with_tenant_routes_and_branch(
            "admina@narayani.test",
            &Roles::Admin,
            Some(3),
            Some("Admin".to_string()),
            Some("loadboard-sthaniya".to_string()),
            Some(tenant_a.to_string()),
            None,
            Some("3".to_string()),
        )
        .unwrap();
        let admin_b_tok = crate::auth::create_jwt_with_tenant_routes_and_branch(
            "adminb@narayani.test",
            &Roles::Admin,
            Some(4),
            Some("Admin".to_string()),
            Some("pokhara-sangh".to_string()),
            Some(tenant_b.to_string()),
            None,
            Some("9".to_string()),
        )
        .unwrap();

        // Seed defaults (Admin, Cashier, Viewer, User, Operator)
        let seed_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/permissions/seed-defaults")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(json!({ "tenantId": tenant_a, "cashierBranchIds": [3] }))
                .to_request(),
        )
        .await;
        assert_eq!(seed_resp.status(), StatusCode::OK);
        let seed_body: Value = actix_test::read_body_json(seed_resp).await;
        assert_eq!(seed_body["createdCount"], 5);

        // 8. Verify login JWT contains branchId + /api/v1/access/me returns 200 (not 401)
        let login_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/auth/login")
                .set_json(json!({ "email": "user2@narayani.test", "password": "Secret@123" }))
                .to_request(),
        )
        .await;
        assert_eq!(login_resp.status(), StatusCode::OK);
        let login_body: Value = actix_test::read_body_json(login_resp).await;
        assert_eq!(login_body["branchId"], "3");
        let user2_tok = login_body["token"].as_str().unwrap().to_string();
        let user2_claims = crate::auth::verify_jwt(&user2_tok).unwrap();
        assert_eq!(user2_claims.branch_id.as_deref(), Some("3"));

        let access_me_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/access/me")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(access_me_resp.status(), StatusCode::OK);
        let access_me_body: Value = actix_test::read_body_json(access_me_resp).await;
        assert_eq!(access_me_body["scopeType"], "EFFECTIVE");
        assert_eq!(access_me_body["branchIds"], json!(["3"]));

        // Catalog includes branchScopes
        let cat_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/permissions/catalog")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(cat_resp.status(), StatusCode::OK);
        let cat_body: Value = actix_test::read_body_json(cat_resp).await;
        assert_eq!(
            cat_body["branchScopes"],
            json!(["INHERIT", "OWN_BRANCH", "SPECIFIC_BRANCHES", "ALL_BRANCHES"])
        );

        // 1. Default branch user checks (bootstrap, /permissions/me, /permissions/check, bills/list, bills/by-vehicle, bills/create)
        let bs_resp1 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(bs_resp1.status(), StatusCode::OK);
        let bs_etag1 = bs_resp1
            .headers()
            .get(actix_web::http::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let bs_body1: Value = actix_test::read_body_json(bs_resp1).await;
        assert_eq!(bs_body1["permissions"]["scopeType"], "EFFECTIVE");
        assert_eq!(bs_body1["permissions"]["branchScope"], "OWN_BRANCH");
        assert_eq!(bs_body1["permissions"]["branchIds"], json!(["3"]));
        assert_eq!(bs_body1["permissions"]["hasUserOverride"], false);

        let chk_read = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/permissions/check")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({ "resource": "BillResource", "action": "READ", "branchId": "3" }))
                .to_request(),
        )
        .await;
        assert_eq!(chk_read.status(), StatusCode::OK);
        let chk_read_json: Value = actix_test::read_body_json(chk_read).await;
        assert_eq!(chk_read_json["allowed"], true);

        let chk_branch4 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/permissions/check")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({ "resource": "BillResource", "action": "CREATE", "branchId": "4" }))
                .to_request(),
        )
        .await;
        assert_eq!(chk_branch4.status(), StatusCode::OK);
        let chk_b4_json: Value = actix_test::read_body_json(chk_branch4).await;
        assert_eq!(chk_b4_json["allowed"], false);
        assert_eq!(chk_b4_json["code"], "BRANCH_SCOPE_DENIED");

        // C1 (BE-15): Default User reads ALL branches within the tenant scope on bills/list.
        let bills_default_ok = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(bills_default_ok.status(), StatusCode::OK);
        let bills_default_json: Value = actix_test::read_body_json(bills_default_ok).await;
        assert!(!bills_default_json["rows"].as_array().unwrap().is_empty());

        let by_veh_ok = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/by-vehicle?vehicleNumber=NA-6-KHA-5702")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(by_veh_ok.status(), StatusCode::OK);

        let create_b4_denied = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "billingDate": "2026-12-14",
                        "periodStart": "2026-12-14",
                        "periodEnd": "2027-01-14",
                        "fiscalYear": "2083/84",
                        "paymentMethod": "CASH",
                        "total": 500,
                        "branch": { "id": "4", "name": "Pokhara" },
                        "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                        "items": [{ "title": "Fee", "amount": 500, "billingEntityId": "10" }]
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(create_b4_denied.status(), StatusCode::FORBIDDEN);

        let create_b3_ok = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({
                    "inner_content": {
                        "billingDate": "2026-12-14",
                        "periodStart": "2026-12-14",
                        "periodEnd": "2027-01-14",
                        "fiscalYear": "2083/84",
                        "paymentMethod": "CASH",
                        "total": 500,
                        "branch": { "id": "3", "name": "Chitwan" },
                        "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                        "items": [{ "title": "Fee", "amount": 500, "billingEntityId": "10" }]
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(create_b3_ok.status(), StatusCode::CREATED);

        // 2. GET /api/v1/permissions/users/2 never 404 when no override exists
        let get_ov_initial = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(get_ov_initial.status(), StatusCode::OK);
        let get_ov_init_json: Value = actix_test::read_body_json(get_ov_initial).await;
        assert_eq!(get_ov_init_json["hasUserOverride"], false);
        assert!(get_ov_init_json["userOverride"].is_null());

        // 6a. Anti-escalation, cross-tenant, and invalid branch validations
        let esc_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({
                    "branchScope": "OWN_BRANCH",
                    "allow": { "PermissionResource": ["ASSIGN"] }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(esc_resp.status(), StatusCode::FORBIDDEN);
        let esc_json: Value = actix_test::read_body_json(esc_resp).await;
        assert_eq!(esc_json["code"], "PRIVILEGE_ESCALATION_DENIED");

        let cross_admin_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_b_tok}")))
                .set_json(json!({ "branchScope": "OWN_BRANCH", "allow": { "BillResource": ["READ"] } }))
                .to_request(),
        )
        .await;
        assert_eq!(cross_admin_resp.status(), StatusCode::FORBIDDEN);

        let bad_branch_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({
                    "branchScope": "SPECIFIC_BRANCHES",
                    "branchIds": ["999"],
                    "allow": { "BillResource": ["READ"] }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(bad_branch_resp.status(), StatusCode::BAD_REQUEST);
        let bad_br_json: Value = actix_test::read_body_json(bad_branch_resp).await;
        assert_eq!(bad_br_json["code"], "INVALID_BRANCH_ID");

        let empty_specific_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({
                    "branchScope": "SPECIFIC_BRANCHES",
                    "branchIds": [],
                    "allow": { "BillResource": ["READ"] }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(empty_specific_resp.status(), StatusCode::BAD_REQUEST);

        // 3. Grant BillResource:READ to user 2 on OWN_BRANCH ("3")
        let grant_read = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({
                    "branchScope": "OWN_BRANCH",
                    "allow": { "BillResource": ["READ"] },
                    "deny": {},
                    "requireAudit": []
                }))
                .to_request(),
        )
        .await;
        assert_eq!(grant_read.status(), StatusCode::OK);
        let grant_json: Value = actix_test::read_body_json(grant_read).await;
        assert_eq!(grant_json["hasUserOverride"], true);
        assert_eq!(grant_json["effectivePolicy"]["branchIds"], json!(["3"]));

        // Bootstrap immediately updates & invalidates ETag
        let bs_resp2 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bootstrap")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .insert_header(("If-None-Match", bs_etag1))
                .to_request(),
        )
        .await;
        assert_eq!(bs_resp2.status(), StatusCode::OK);
        let bs_body2: Value = actix_test::read_body_json(bs_resp2).await;
        assert_eq!(bs_body2["permissions"]["hasUserOverride"], true);
        assert!(bs_body2["permissions"]["allow"]["BillResource"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a == "READ"));

        // bills/list returns ONLY branch 3 receipts & restricts filterOptions.branches
        let list_b3 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(list_b3.status(), StatusCode::OK);
        let list_b3_json: Value = actix_test::read_body_json(list_b3).await;
        let rows_b3 = list_b3_json["rows"].as_array().unwrap();
        assert!(!rows_b3.is_empty());
        assert!(rows_b3.iter().all(|r| r["branchName"] == "Chitwan"));
        assert_eq!(list_b3_json["filterOptions"]["branches"], json!(["Chitwan"]));

        // Cross-branch filter rejected with 403 BRANCH_SCOPE_DENIED
        let list_b4_denied = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?branch=Pokhara")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(list_b4_denied.status(), StatusCode::FORBIDDEN);
        let list_b4_err: Value = actix_test::read_body_json(list_b4_denied).await;
        assert_eq!(list_b4_err["code"], "BRANCH_SCOPE_DENIED");

        // Generic BillResource read & search respect branch scope too
        let gen_read_all = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/read/BillResource/all")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(gen_read_all.status(), StatusCode::OK);
        let gen_rows: Vec<Value> = actix_test::read_body_json(gen_read_all).await;
        assert!(gen_rows
            .iter()
            .all(|b| b["inner_content"]["branch"]["id"] == "3"));

        let gen_read_b4 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/read/BillResource/503")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(gen_read_b4.status(), StatusCode::FORBIDDEN);

        // 4. Expand to SPECIFIC_BRANCHES: ["3", "4"]
        let grant_specific = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({
                    "branchScope": "SPECIFIC_BRANCHES",
                    "branchIds": ["3", "4"],
                    "allow": { "BillResource": ["READ"] }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(grant_specific.status(), StatusCode::OK);

        let list_b34 = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(list_b34.status(), StatusCode::OK);
        let list_b34_json: Value = actix_test::read_body_json(list_b34).await;
        let br_opts: Vec<String> = list_b34_json["filterOptions"]["branches"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();
        assert!(br_opts.contains(&"Chitwan".to_string()));
        assert!(br_opts.contains(&"Pokhara".to_string()));
        assert!(!br_opts.contains(&"Birgunj".to_string()));

        let list_b5_denied = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list?branch=5")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(list_b5_denied.status(), StatusCode::FORBIDDEN);

        // 7. Bill mutation branch & creator ownership enforcement
        let grant_repair = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({
                    "branchScope": "OWN_BRANCH",
                    "allow": { "BillResource": ["READ", "REPAIR_INVOICE"] },
                    "requireAudit": ["BillResource:REPAIR_INVOICE"]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(grant_repair.status(), StatusCode::OK);

        // Own bill 501 in branch 3 -> 200 OK
        let repair_own = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/501")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "Update payment method" }))
                .to_request(),
        )
        .await;
        assert_eq!(repair_own.status(), StatusCode::OK);

        // Another user's bill 502 in branch 3 -> 403 BILL_OWNERSHIP_DENIED
        let repair_other_user = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/502")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "Update payment method" }))
                .to_request(),
        )
        .await;
        assert_eq!(repair_other_user.status(), StatusCode::FORBIDDEN);
        let repair_other_json: Value = actix_test::read_body_json(repair_other_user).await;
        assert_eq!(repair_other_json["error"]["code"], "BILL_OWNERSHIP_DENIED");

        // Bill 503 in branch 4 -> 403
        let repair_other_branch = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/503")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "Update payment method" }))
                .to_request(),
        )
        .await;
        assert_eq!(repair_other_branch.status(), StatusCode::FORBIDDEN);

        // 5. Reset override via DELETE /api/v1/permissions/users/2 -> bills/list denied again
        let del_ov = actix_test::call_service(
            &app,
            actix_test::TestRequest::delete()
                .uri("/api/v1/permissions/users/2")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(del_ov.status(), StatusCode::OK);
        let del_json: Value = actix_test::read_body_json(del_ov).await;
        assert_eq!(del_json["hasUserOverride"], false);
        assert!(del_json["userOverride"].is_null());

        let bills_after_reset = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/bills/list")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(bills_after_reset.status(), StatusCode::OK);
        let bills_after_json: Value = actix_test::read_body_json(bills_after_reset).await;
        assert!(bills_after_json["rows"].as_array().is_some_and(|rows| rows.len() >= 2));

        let repair_after_reset = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/501")
                .insert_header(("Authorization", format!("Bearer {user2_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "After reset" }))
                .to_request(),
        )
        .await;
        assert_eq!(repair_after_reset.status(), StatusCode::FORBIDDEN);
    }

    #[actix_web::test]
    async fn test_resolve_effective_policy_for_request_hydrated_without_v1_synthesizes_baseline() {
        let (s_data, _) = crate::access::test_helpers::create_mock_server_data_with_state(
            crate::access::test_helpers::MockDbState::default(),
        )
        .await;
        hydrate_role_policies(&s_data).await;

        {
            let derived = s_data.cache.read().await.derived_snapshot();
            assert!(derived.effective_permissions.permissions_hydrated);
            assert!(!derived
                .effective_permissions
                .has_v1_for_tenant("unseeded-tenant"));
        }

        let admin_req = actix_web::test::TestRequest::default().to_http_request();
        admin_req.extensions_mut().insert(crate::auth::Claims {
            sub: "admin@unseeded.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::Admin,
            user_id: Some(77),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("unseeded-tenant".to_string()),
            sangh_branch: Some("unseeded-tenant".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let eff = resolve_effective_policy_for_request(&admin_req, &s_data)
            .await
            .expect("hydrated tenant without explicit v1 rows must still synthesize baseline");
        assert_eq!(eff.tenant_id, "unseeded-tenant");
        assert_eq!(eff.role, "Admin");

        let unknown_role_req = actix_web::test::TestRequest::default().to_http_request();
        unknown_role_req.extensions_mut().insert(crate::auth::Claims {
            sub: "ghost@unseeded.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: crate::roles::Roles::User,
            user_id: Some(78),
            jti: None,
            role_name: Some("CustomNonExistentRole".to_string()),
            tenant_id: Some("unseeded-tenant".to_string()),
            sangh_branch: Some("unseeded-tenant".to_string()),
            allowed_routes: None,
            branch_id: None,
        });
        assert!(resolve_effective_policy_for_request(&unknown_role_req, &s_data)
            .await
            .is_none());
    }
}
