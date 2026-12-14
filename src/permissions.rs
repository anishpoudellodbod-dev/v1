use crate::access::{PermissionError, PermissionErrorHttpExt};
use crate::audit::{self, AuditAction, AuditCategory, HttpAuditEvent};
use crate::cache::Cache;
use crate::resource::ResourceName;
use crate::roles::Roles;
use crate::ServerData;
use actix_web::{http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse};
pub use narayani_auth::policy::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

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

/// Hydrates v1.0 role policies and legacy per-user `PermissionResource` rows from DB into `Cache`.
pub async fn hydrate_role_policies(s_data: &ServerData) -> usize {
    match s_data
        .db
        .read_all_resource(ResourceName::PermissionResource)
        .await
    {
        Ok(rows) => {
            let mut policies = Vec::new();
            let mut legacy_by_user = std::collections::HashMap::new();
            for row in rows {
                let Some(ref inner) = row.inner_content else {
                    continue;
                };
                if is_role_permission_payload(inner) {
                    if let Ok(parsed) = RolePermissionResource::from_database_resource(&row) {
                        policies.push(parsed);
                    }
                } else if let Some(uid) = crate::access::extract_permission_user_id(inner) {
                    legacy_by_user.insert(uid, row);
                }
            }
            let count = policies.len();
            s_data
                .cache
                .write()
                .await
                .replace_hydrated_permissions(policies, legacy_by_user);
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


pub fn extract_branch_id_from_req(req: &HttpRequest) -> Option<i64> {
    req.headers()
        .get("X-Branch-Id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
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
    let claims_opt = r.extensions().get::<crate::auth::Claims>().cloned();
    let sangh_hdr = r
        .headers()
        .get("X-Sangh-Branch")
        .and_then(|v| v.to_str().ok());
    let tid_hdr = r
        .headers()
        .get("X-Tenant-Id")
        .and_then(|v| v.to_str().ok());
    let paired_hdr = narayani_core::resolve_tenant_header_pair(sangh_hdr, tid_hdr);
    let hdr_raw = paired_hdr
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !narayani_core::is_all_branches_token(s));

    let allow_header_override = claims_opt
        .as_ref()
        .is_none_or(|c| c.has_all_branches());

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

    if let Some(t) = {
        let cache = s_data.cache.read().await;
        resolve_tenant_from_cache(&cache)
    } {
        return t;
    }

    "default".to_string()
}

#[derive(Debug, Clone)]
struct CallerSnapshot {
    user_id: Option<i32>,
    role_name: String,
    is_super_admin: bool,
    has_all_branches: bool,
    sangh_branch: Option<String>,
}

fn extract_caller_snapshot(req: &HttpRequest) -> Option<CallerSnapshot> {
    let ext = req.extensions();
    ext.get::<crate::auth::Claims>().map(|c| CallerSnapshot {
        user_id: c.user_id,
        role_name: c.effective_role_name(),
        is_super_admin: c.is_super_admin(),
        has_all_branches: c.has_all_branches(),
        sangh_branch: c.sangh_branch.clone(),
    })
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
    if matches!(canon_res, "BillingRuleResource" | "BranchResource")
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

pub fn unauthorized_response(body: AccessDeniedBody) -> HttpResponse {
    HttpResponse::Unauthorized().json(body)
}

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
                missing_access: missing_access.clone(),
                support_contact: support_contact.clone(),
                support_guidance: support_guidance.clone(),
            }),
            _ => None,
        }
    }
}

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

/// Synchronous single-lock variant of [`enforce_request_permission`] using an already-held `&Cache`.
pub fn enforce_request_permission_from_cache(
    req: &HttpRequest,
    cache: &Cache,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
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
                emit_access_denied_audit(
                    req,
                    &tenant_id,
                    &snap.role_name,
                    canon_res,
                    &norm_act,
                    branch,
                    &msg,
                );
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

    let lookup_res = if !cache.has_role_policies_for_tenant(&tenant_id) {
        PolicyLookupResult::FallbackLegacy
    } else if let Some(ref snap) = caller {
        if let Some(policy) = cache.get_role_policy(&tenant_id, &snap.role_name) {
            if let Some(denial) = evaluate_policy_denial(
                &policy.inner_content,
                &tenant_id,
                canon_res,
                &norm_act,
                branch,
            ) {
                PolicyLookupResult::Denied(Box::new(denial))
            } else {
                PolicyLookupResult::Allowed(requires_audit(
                    &policy.inner_content,
                    canon_res,
                    &norm_act,
                ))
            }
        } else {
            PolicyLookupResult::MissingPolicy
        }
    } else {
        PolicyLookupResult::MissingClaims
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
            emit_access_denied_audit(
                req,
                &tenant_id,
                "Anonymous",
                canon_res,
                &norm_act,
                branch,
                &msg,
            );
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
            emit_access_denied_audit(
                req,
                &tenant_id,
                &snap.role_name,
                canon_res,
                &norm_act,
                branch,
                &msg,
            );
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
            emit_access_denied_audit(
                req,
                &tenant_id,
                &snap.role_name,
                canon_res,
                &norm_act,
                branch,
                &msg,
            );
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

/// Central v1.0 role-permission enforcement helper used across generic and domain handlers.
/// Emits an `ACCESS_DENIED` audit entry whenever access is denied.
pub async fn enforce_request_permission(
    req: &HttpRequest,
    s_data: &ServerData,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
) -> PermissionCheckOutcome {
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

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckPermissionRequest {
    #[serde(default, alias = "tenant_id")]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    pub resource: String,
    pub action: String,
    #[serde(default, alias = "branch_id")]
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
    }))
}

/// `GET /api/v1/permissions/me` — returns the caller's active role permission policy (or SuperAdmin status).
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

    let tenant_id = resolve_request_tenant_id(Some(&req), &s_data).await;
    if is_super_admin_role(&caller.role_name) {
        let payload = serde_json::json!({
            "superAdmin": true,
            "tenantId": tenant_id,
            "role": PLATFORM_SUPER_ADMIN_ROLE,
            "message": "Platform SuperAdmin is checked in code across tenants"
        });
        let etag = crate::http_cache::json_value_etag("permissions/me", &payload);
        return crate::http_cache::json_response_with_etag(&req, &etag, &payload);
    }

    let cached = {
        let cache = s_data.cache.read().await;
        cache
            .get_role_policy(&tenant_id, &caller.role_name)
            .cloned()
    };
    if let Some(policy) = cached {
        let payload = serde_json::to_value(&policy).unwrap_or(serde_json::Value::Null);
        let etag = crate::http_cache::json_value_etag("permissions/me", &payload);
        return crate::http_cache::json_response_with_etag(&req, &etag, &policy);
    }

    match find_role_policy_in_db(&s_data.db, &tenant_id, &caller.role_name).await {
        Ok(Some(policy)) => {
            s_data.cache.write().await.upsert_role_policy(policy.clone());
            let payload = serde_json::to_value(&policy).unwrap_or(serde_json::Value::Null);
            let etag = crate::http_cache::json_value_etag("permissions/me", &payload);
            crate::http_cache::json_response_with_etag(&req, &etag, &policy)
        }
        Ok(None) => HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": format!(
                "No v1.0 PermissionResource configured for tenant '{}' role '{}'",
                tenant_id, caller.role_name
            )
        })),
        Err(msg) => HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": msg
        })),
    }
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

/// `POST /api/v1/permissions/check` — evaluates whether a role/caller can perform `(resource, action, branchId)`.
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

    let role = body
        .role
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| caller.as_ref().map(|c| c.role_name.clone()))
        .unwrap_or_default();

    if !caller_is_sa {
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
    let Some(policy) = policy_opt else {
        return HttpResponse::Ok().json(serde_json::json!({
            "allowed": false,
            "auditRequired": false,
            "superAdmin": false,
            "tenantId": tenant_id,
            "role": role,
            "resource": canon_res,
            "action": act,
            "branchId": body.branch_id,
            "reason": "No PermissionResource configured for role in tenant (deny by default)"
        }));
    };

    let allowed = is_allowed(&policy.inner_content, &tenant_id, canon_res, &act, body.branch_id);
    let audit_required = requires_audit(&policy.inner_content, canon_res, &act);
    HttpResponse::Ok().json(serde_json::json!({
        "allowed": allowed,
        "auditRequired": audit_required,
        "superAdmin": false,
        "tenantId": tenant_id,
        "role": role,
        "resource": canon_res,
        "action": act,
        "branchId": body.branch_id,
        "reason": if allowed { "Allowed by role policy" } else { "Denied by role policy" }
    }))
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

    let mut reloaded = 0usize;
    let mut invalid = Vec::new();
    let mut cache = s_data.cache.write().await;
    cache.role_policies.clear();

    for row in rows {
        let Some(ref inner) = row.inner_content else {
            continue;
        };
        if !is_role_permission_payload(inner) {
            continue;
        }
        match RolePermissionResource::from_database_resource(&row) {
            Ok(mut parsed) => {
                if let Err(errs) = normalize_and_validate_policy(&mut parsed.inner_content) {
                    invalid.push(serde_json::json!({
                        "id": row.id,
                        "errors": errs
                    }));
                } else {
                    cache.upsert_role_policy(parsed);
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
    }
    drop(cache);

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
        assert_eq!(list_body["total"], 3);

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
        assert_eq!(repair_body["reloadedCount"], 3);
    }
}
