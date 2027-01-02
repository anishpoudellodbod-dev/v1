use crate::actions::is_admin;
use crate::auth;
use crate::cache::Cache;
use crate::db::Database;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::ServerData;
use actix_web::http::header::AUTHORIZATION;
use actix_web::{web, HttpMessage, HttpRequest, HttpResponse};
pub use narayani_auth::legacy::*;
use narayani_auth::RevokedTokenStore;
use serde_json::Value;
use std::sync::{Arc, OnceLock};

static REVOKED_TOKENS: OnceLock<RevokedTokenStore> = OnceLock::new();

fn revoked_tokens_store() -> &'static RevokedTokenStore {
    REVOKED_TOKENS.get_or_init(RevokedTokenStore::new)
}

/// Marks a JWT as logged out / revoked so subsequent authenticated requests reject it.
pub fn revoke_token(token: &str) {
    revoked_tokens_store().revoke(token);
}

/// Returns true if the supplied JWT was revoked on logout.
pub fn is_token_revoked(token: &str) -> bool {
    revoked_tokens_store().is_revoked(token)
}

/// Revokes all JWTs issued for `user_id` at or before `unix_ts`.
pub fn revoke_user_sessions_before(user_id: i32, unix_ts: i64) {
    revoked_tokens_store().revoke_user_sessions_before(user_id, unix_ts);
    narayani_auth::evict_user_from_verified_jwt_cache(user_id);
}

/// Returns true if the user's sessions issued at or before `token_iat` were revoked.
pub fn is_user_session_revoked(user_id: Option<i32>, token_iat: i64) -> bool {
    revoked_tokens_store().is_user_revoked(user_id, token_iat)
}

pub trait PermissionErrorHttpExt {
    fn to_http_response(&self) -> HttpResponse;
}

pub fn extract_bearer_token(req: &HttpRequest) -> Option<String> {
    req.headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| {
            let trimmed = h.trim();
            if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("Bearer ") {
                Some(trimmed[7..].trim())
            } else {
                None
            }
        })
        .filter(|t| !t.is_empty())
        .map(String::from)
}


impl PermissionErrorHttpExt for PermissionError {
    fn to_http_response(&self) -> HttpResponse {
        match self {
            PermissionError::NotFound(msg) => HttpResponse::NotFound().json(serde_json::json!({
                "success": false,
                "message": msg
            })),
            PermissionError::Conflict(msg) => HttpResponse::Conflict().json(serde_json::json!({
                "success": false,
                "message": msg
            })),
            PermissionError::BadRequest(msg) => HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": msg
            })),
            PermissionError::Internal(msg) => {
                HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": msg
                }))
            }
        }
    }
}

/// Returns the active logged-in `PermissionResource` for `user_id` currently loaded in `Cache`.
pub fn get_active_permission_from_cache(cache: &Cache, user_id: i32) -> Option<PermissionResource> {
    let entries = cache.cache.get(&ResourceName::PermissionResource)?;
    for resource in entries.values() {
        let Some(inner_val) = &resource.inner_content else {
            continue;
        };
        if narayani_auth::is_user_permission_override_payload(inner_val)
            || narayani_auth::is_role_permission_payload(inner_val)
        {
            continue;
        }
        if extract_permission_user_id(inner_val) == Some(user_id) {
            if let Ok(perm) = PermissionResource::from_database_resource(resource) {
                return Some(perm);
            }
        }
    }
    None
}

pub fn is_user_logged_in_cache(cache: &Cache, user_id: i32) -> bool {
    get_active_permission_from_cache(cache, user_id).is_some()
}

/// Evicts any cached `PermissionResource` entries mapped to `user_id`.
pub fn remove_user_permissions_from_cache(cache: &mut Cache, user_id: i32) -> bool {
    let Some(entries) = cache.cache.get_mut(&ResourceName::PermissionResource) else {
        return false;
    };
    let keys_to_remove: Vec<i32> = entries
        .iter()
        .filter_map(|(&perm_id, resource)| {
            let inner = resource.inner_content.as_ref()?;
            if narayani_auth::is_user_permission_override_payload(inner)
                || narayani_auth::is_role_permission_payload(inner)
            {
                return None;
            }
            if extract_permission_user_id(inner) == Some(user_id) {
                Some(perm_id)
            } else {
                None
            }
        })
        .collect();

    let removed_any = !keys_to_remove.is_empty();
    for key in keys_to_remove {
        entries.remove(&key);
    }
    removed_any
}

pub async fn get_setting_sangh_branch_from_db(db: &Database) -> Option<String> {
    let settings = db
        .read_all_resource(ResourceName::SettingResource)
        .await
        .ok()?;
    for setting in settings {
        if let Some(inner) = &setting.inner_content {
            if let Some(branch) = extract_sangh_branch(inner) {
                return Some(branch);
            }
        }
    }
    None
}

pub async fn get_setting_sangh_branch(s_data: &ServerData) -> Option<String> {
    {
        let cache = s_data.cache.read().await;
        if let Ok(settings) = cache.read_all(ResourceName::SettingResource) {
            for setting in settings {
                if let Some(inner) = &setting.inner_content {
                    if let Some(branch) = extract_sangh_branch(inner) {
                        return Some(branch);
                    }
                }
            }
        }
    }
    get_setting_sangh_branch_from_db(&s_data.db).await
}

pub async fn find_user_by_id_in_db(
    db: &Database,
    user_id: i32,
) -> Result<Option<DatabaseResource>, crate::db::DbError> {
    let res = db.read_resource(ResourceName::UserResource, user_id).await?;
    if res.id.is_some() {
        Ok(Some(res))
    } else {
        Ok(None)
    }
}

pub async fn find_user_by_email_in_db(
    db: &Database,
    email: &str,
) -> Result<Option<DatabaseResource>, crate::db::DbError> {
    db.find_user_by_email(email).await
}

pub async fn find_permission_by_user_id_in_db(
    db: &Database,
    user_id: i32,
) -> Result<Option<PermissionResource>, String> {
    let resource_opt = db
        .find_permission_by_user_id(user_id)
        .await
        .map_err(|e| format!("Failed to read PermissionResource table: {e:?}"))?;

    if let Some(resource) = resource_opt {
        if let Some(inner) = resource.inner_content.as_ref() {
            if !narayani_auth::is_user_permission_override_payload(inner)
                && !narayani_auth::is_role_permission_payload(inner)
                && extract_permission_user_id(inner) == Some(user_id)
            {
                let parsed = PermissionResource::from_database_resource(&resource)?;
                return Ok(Some(parsed));
            }
        }
    }
    Ok(None)
}

pub async fn resolve_user_id_from_claims(db: &Database, claims: &auth::Claims) -> Option<i32> {
    if let Some(uid) = claims.user_id {
        return Some(uid);
    }
    find_user_by_email_in_db(db, &claims.sub)
        .await
        .ok()
        .flatten()
        .and_then(|u| u.id)
}

/// Resolves the creator's own `SanghBranch` / `sthaniyaBranch` using claims from the request.
pub async fn resolve_creator_own_sangh_branch(
    req: &HttpRequest,
    s_data: &ServerData,
) -> Option<String> {
    let claims = {
        let ext = req.extensions();
        ext.get::<auth::Claims>().cloned()?
    };

    let creator_id = resolve_user_id_from_claims(&s_data.db, &claims).await;

    if let Some(uid) = creator_id {
        // 1. Creator's active loaded PermissionResource in cache
        {
            let cache = s_data.cache.read().await;
            if let Some(active_perm) = get_active_permission_from_cache(&cache, uid) {
                if let Some(branch) = normalize_optional_branch(active_perm.inner_content.sthaniya_branch) {
                    return Some(branch);
                }
            }
        }

        // 2. Creator's 1:1 PermissionResource in DB
        if let Ok(Some(perm)) = find_permission_by_user_id_in_db(&s_data.db, uid).await {
            if let Some(branch) = normalize_optional_branch(perm.inner_content.sthaniya_branch) {
                return Some(branch);
            }
        }

        // 3. Creator's UserResource in DB
        if let Ok(Some(user)) = find_user_by_id_in_db(&s_data.db, uid).await {
            if let Some(inner) = &user.inner_content {
                if let Some(branch) = extract_sangh_branch(inner) {
                    return Some(branch);
                }
            }
        }
    } else if let Ok(Some(user)) = find_user_by_email_in_db(&s_data.db, &claims.sub).await {
        if let Some(inner) = &user.inner_content {
            if let Some(branch) = extract_sangh_branch(inner) {
                return Some(branch);
            }
        }
    }

    None
}

/// On new creation, follows the creator's `SanghBranch` first; if the creator has none,
/// falls back to the supplied payload branch, then `SettingResource.SanghBranch`.
pub async fn resolve_branch_for_new_creation(
    req: &HttpRequest,
    s_data: &ServerData,
    payload_branch: Option<String>,
) -> Option<String> {
    if let Some(creator_branch) = resolve_creator_own_sangh_branch(req, s_data).await {
        return Some(creator_branch);
    }
    if let Some(explicit) = normalize_optional_branch(payload_branch) {
        return Some(explicit);
    }
    get_setting_sangh_branch(s_data).await
}

/// Creates a `PermissionResource` in DB enforcing strict 1:1 uniqueness on `userId`.
pub async fn create_permission_in_db_strict(
    db: &Database,
    mut inner: PermissionInnerContent,
    external_content: Option<Value>,
) -> Result<PermissionResource, PermissionError> {
    let user = find_user_by_id_in_db(db, inner.user_id)
        .await
        .map_err(|e| PermissionError::Internal(format!("Database error reading user: {e:?}")))?;
    if user.is_none() {
        return Err(PermissionError::NotFound(format!(
            "UserResource with id {} not found",
            inner.user_id
        )));
    }

    if let Some(existing) = find_permission_by_user_id_in_db(db, inner.user_id)
        .await
        .map_err(PermissionError::Internal)?
    {
        return Err(PermissionError::Conflict(format!(
            "PermissionResource already exists for userId {} (permission id: {:?}); 1:1 mapping enforced",
            inner.user_id, existing.id
        )));
    }

    inner.sthaniya_branch = normalize_optional_branch(inner.sthaniya_branch);

    let draft = PermissionResource::new(None, inner, external_content);
    let perm_id = db
        .create_resource(ResourceName::PermissionResource, draft.to_database_resource())
        .await
        .map_err(|e| PermissionError::Internal(format!("Failed to create PermissionResource: {e:?}")))?;

    Ok(PermissionResource::new(
        Some(perm_id),
        draft.inner_content,
        draft.external_content,
    ))
}

/// Ensures the user has a 1:1 `PermissionResource` in DB (creating one if absent, or syncing
/// drifted role/missing branch if present). Does NOT load into `Cache`.
pub async fn ensure_permission_in_db_for_user(
    db: &Database,
    user_id: i32,
    user_inner: &Value,
    branch_override: Option<String>,
) -> Result<PermissionResource, String> {
    let role = parse_role_from_inner(user_inner)
        .ok_or_else(|| format!("UserResource {} is missing a valid role", user_id))?;
    let branch_candidate =
        normalize_optional_branch(branch_override).or_else(|| extract_sangh_branch(user_inner));

    if let Some(mut existing) = find_permission_by_user_id_in_db(db, user_id).await? {
        let mut changed = false;
        if existing.inner_content.user_role != role {
            existing.inner_content.user_role = role;
            changed = true;
        }
        if existing.inner_content.sthaniya_branch.is_none() {
            if let Some(branch) = branch_candidate {
                existing.inner_content.sthaniya_branch = Some(branch);
                changed = true;
            }
        }
        if changed {
            if let Some(perm_id) = existing.id {
                db.update_resource(
                    ResourceName::PermissionResource,
                    perm_id,
                    existing.to_database_resource(),
                )
                .await
                .map_err(|e| format!("Failed to update PermissionResource {perm_id}: {e:?}"))?;
            }
        }
        return Ok(existing);
    }

    let user_permissions = user_inner
        .get("userPermissions")
        .or_else(|| user_inner.get("user_permissions"))
        .cloned();
    let allowed = user_inner
        .get("Allowed")
        .or_else(|| user_inner.get("allowed"))
        .and_then(|v| serde_json::from_value::<Vec<AllowedRule>>(v.clone()).ok());

    let inner = PermissionInnerContent::new_for_user(
        user_id,
        role,
        branch_candidate,
        user_permissions,
        allowed,
    );
    let draft = PermissionResource::new(None, inner, None);
    let perm_id = db
        .create_resource(ResourceName::PermissionResource, draft.to_database_resource())
        .await
        .map_err(|e| format!("Failed to create PermissionResource for user {user_id}: {e:?}"))?;

    Ok(PermissionResource::new(
        Some(perm_id),
        draft.inner_content,
        draft.external_content,
    ))
}

/// Loads (or creates if missing for legacy users) the user's 1:1 `PermissionResource` into
/// `s_data.cache` when the user logs in.
pub async fn load_permission_on_login(
    s_data: &ServerData,
    user: &DatabaseResource,
    role: &Roles,
) -> Result<PermissionResource, String> {
    let user_id = user
        .id
        .ok_or_else(|| "UserResource is missing id".to_string())?;
    let user_inner = user
        .inner_content
        .as_ref()
        .ok_or_else(|| "UserResource is missing inner_content".to_string())?;

    let setting_branch = get_setting_sangh_branch(s_data).await;
    let fallback_branch = extract_sangh_branch(user_inner).or(setting_branch);

    let mut perm =
        ensure_permission_in_db_for_user(&s_data.db, user_id, user_inner, fallback_branch).await?;

    if perm.inner_content.user_role != *role {
        perm.inner_content.user_role = role.clone();
        if let Some(perm_id) = perm.id {
            s_data
                .db
                .update_resource(
                    ResourceName::PermissionResource,
                    perm_id,
                    perm.to_database_resource(),
                )
                .await
                .map_err(|e| format!("Failed to sync PermissionResource role on login: {e:?}"))?;
        }
    }

    let perm_id = perm
        .id
        .ok_or_else(|| "Loaded PermissionResource missing id".to_string())?;

    let db_res = perm.to_database_resource();
    let already_cached = {
        let cache = s_data.cache.read().await;
        let active_matches = cache
            .cache
            .get(&ResourceName::PermissionResource)
            .is_some_and(|m| {
                m.get(&perm_id) == Some(&db_res)
                    && !m.iter().any(|(&k, r)| {
                        k != perm_id
                            && r.inner_content
                                .as_ref()
                                .and_then(extract_permission_user_id)
                                == Some(user_id)
                    })
            });
        let legacy_matches = cache
            .get_cached_legacy_permission(user_id)
            .is_some_and(|opt| opt == Some(&db_res));
        active_matches && legacy_matches
    };
    if !already_cached {
        let mut cache = s_data.cache.write().await;
        remove_user_permissions_from_cache(&mut cache, user_id);
        cache.write(ResourceName::PermissionResource, perm_id, db_res.clone());
        cache.upsert_legacy_permission_for_user(user_id, db_res);
    }

    Ok(perm)
}

/// Destroys the user's loaded `PermissionResource` from `s_data.cache` on logout and revokes
/// the caller's Bearer JWT if supplied.
pub async fn destroy_permission_on_logout(
    s_data: &ServerData,
    user_id: Option<i32>,
    token: Option<&str>,
) -> bool {
    if let Some(raw_token) = token {
        revoke_token(raw_token);
    }

    if let Some(uid) = user_id {
        let mut cache = s_data.cache.write().await;
        remove_user_permissions_from_cache(&mut cache, uid)
    } else {
        false
    }
}

/// Syncs `UserResource` role / `SanghBranch` updates to its 1:1 `PermissionResource` in DB,
/// refreshing `s_data.cache` ONLY if that user is currently logged in.
pub async fn sync_permission_on_user_update(
    s_data: &ServerData,
    user_id: i32,
    updated_user_inner: &Value,
) -> Result<PermissionResource, String> {
    let explicit_branch = extract_sangh_branch(updated_user_inner);
    let perm = if let Some(mut existing) =
        find_permission_by_user_id_in_db(&s_data.db, user_id).await?
    {
        let mut changed = false;
        if let Some(role) = parse_role_from_inner(updated_user_inner) {
            if existing.inner_content.user_role != role {
                existing.inner_content.user_role = role;
                changed = true;
            }
        }
        if let Some(branch) = explicit_branch {
            if existing.inner_content.sthaniya_branch.as_deref() != Some(branch.as_str()) {
                existing.inner_content.sthaniya_branch = Some(branch);
                changed = true;
            }
        }
        if changed {
            if let Some(perm_id) = existing.id {
                s_data
                    .db
                    .update_resource(
                        ResourceName::PermissionResource,
                        perm_id,
                        existing.to_database_resource(),
                    )
                    .await
                    .map_err(|e| format!("Failed to update PermissionResource {perm_id}: {e:?}"))?;
            }
        }
        existing
    } else {
        let setting_branch = get_setting_sangh_branch(s_data).await;
        ensure_permission_in_db_for_user(
            &s_data.db,
            user_id,
            updated_user_inner,
            explicit_branch.or(setting_branch),
        )
        .await?
    };

    if let Some(perm_id) = perm.id {
        let db_res = perm.to_database_resource();
        let mut cache = s_data.cache.write().await;
        cache.upsert_legacy_permission_for_user(user_id, db_res.clone());
        if is_user_logged_in_cache(&cache, user_id) {
            remove_user_permissions_from_cache(&mut cache, user_id);
            cache.write(ResourceName::PermissionResource, perm_id, db_res);
        }
    }

    Ok(perm)
}

/// Deletes the 1:1 `PermissionResource` mapped to `user_id` from DB and evicts it from cache.
pub async fn delete_permission_for_user(
    s_data: &ServerData,
    user_id: i32,
) -> Result<bool, String> {
    let existing = find_permission_by_user_id_in_db(&s_data.db, user_id).await?;
    let mut deleted_in_db = false;

    if let Some(perm) = existing {
        if let Some(perm_id) = perm.id {
            s_data
                .db
                .delete_resource(ResourceName::PermissionResource, perm_id)
                .await
                .map_err(|e| format!("Failed to delete PermissionResource {perm_id}: {e:?}"))?;
            deleted_in_db = true;
        }
    }

    let removed_from_cache = {
        let mut cache = s_data.cache.write().await;
        cache.delete_legacy_permission_for_user(user_id);
        remove_user_permissions_from_cache(&mut cache, user_id)
    };

    Ok(deleted_in_db || removed_from_cache)
}

/// `POST /api/v1/auth/logout` — verifies Bearer token, destroys cached `PermissionResource`,
/// and revokes the Bearer token.
pub async fn logout(req: HttpRequest, s_data: web::Data<Arc<ServerData>>) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let (response, email, user_id, role, details) = logout_inner(&req, &s_data).await;
    let status_code = response.status().as_u16();

    crate::log::log_logout_async(
        email.clone(),
        user_id,
        role.clone(),
        status_code,
        started_at,
        details.clone(),
    );

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Auth,
        action: crate::audit::AuditAction::Logout,
        status_code,
        started_at: Some(started_at),
        resource_name: Some("UserResource".to_string()),
        resource_id: user_id.map(|id| id.to_string()),
        summary: details.unwrap_or_else(|| "User logout".to_string()),
        actor_email_override: email,
        actor_user_id_override: user_id,
        actor_role_override: role,
        ..Default::default()
    });

    response
}

async fn logout_inner(
    req: &HttpRequest,
    s_data: &Arc<ServerData>,
) -> (
    HttpResponse,
    Option<String>,
    Option<i32>,
    Option<String>,
    Option<String>,
) {
    let Some(token) = extract_bearer_token(req) else {
        return (
            crate::permissions::unauthorized_response(crate::permissions::build_unauthorized_body(
                "MISSING_AUTH_HEADER",
                "Missing or invalid 'Authorization: Bearer <token>' header.",
                Some(format!("{} {}", req.method(), req.path())),
                "authenticated Bearer token to log out",
            )),
            None,
            None,
            None,
            Some("Missing or invalid Authorization header".to_string()),
        );
    };

    if is_token_revoked(&token) {
        return (
            crate::permissions::unauthorized_response(crate::permissions::build_unauthorized_body(
                "TOKEN_REVOKED",
                "Token has already been logged out.",
                Some(format!("{} {}", req.method(), req.path())),
                "active authenticated session",
            )),
            None,
            None,
            None,
            Some("Token already logged out".to_string()),
        );
    }

    let claims = match auth::verify_jwt(&token) {
        Ok(claims) => claims,
        Err(error) => {
            eprintln!("Logout JWT verification failed: {error:?}");
            return (
                crate::permissions::unauthorized_response(
                    crate::permissions::build_unauthorized_body(
                        "INVALID_OR_EXPIRED_TOKEN",
                        "Invalid or expired authentication token.",
                        Some(format!("{} {}", req.method(), req.path())),
                        "valid non-expired Bearer token",
                    ),
                ),
                None,
                None,
                None,
                Some("Invalid or expired token".to_string()),
            );
        }
    };

    let email = Some(claims.sub.clone());
    let role = Some(String::from(claims.role.clone()));
    let user_id = resolve_user_id_from_claims(&s_data.db, &claims).await;
    let destroyed = destroy_permission_on_logout(s_data, user_id, Some(&token)).await;

    (
        HttpResponse::Ok().json(serde_json::json!({
            "success": true,
            "message": "Logged out successfully",
            "userId": user_id,
            "permissionDestroyed": destroyed
        })),
        email,
        user_id,
        role,
        Some(format!("Logged out (permissionDestroyed={destroyed})")),
    )
}

/// `GET /api/v1/access/me` — returns the caller's active loaded `PermissionResource` from cache.
pub async fn get_my_permission(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let Some(claims) = req.extensions().get::<auth::Claims>().cloned() else {
        return crate::permissions::unauthorized_response(
            crate::permissions::build_unauthorized_body(
                "MISSING_AUTH_CLAIMS",
                "Missing authenticated claims for GET /api/v1/access/me.",
                Some(format!("{} {}", req.method(), req.path())),
                "valid Bearer JWT authentication",
            ),
        );
    };

    let Some(user_id) = resolve_user_id_from_claims(&s_data.db, &claims).await else {
        return HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": format!("User not found for {}", claims.sub)
        }));
    };

    let legacy_opt = {
        let cache = s_data.cache.read().await;
        get_active_permission_from_cache(&cache, user_id)
    };
    if let Some(perm) = legacy_opt {
        return HttpResponse::Ok().json(perm);
    }

    if let Some(effective) =
        crate::permissions::resolve_effective_policy_for_request(&req, &s_data).await
    {
        return HttpResponse::Ok().json(effective);
    }

    crate::permissions::unauthorized_response(
        crate::permissions::build_unauthorized_body(
            "NO_ACTIVE_PERMISSION_RESOURCE",
            &format!(
                "No active PermissionResource is loaded for user '{}' (userId {}). Log in again or ask an Admin or SuperAdmin to assign a PermissionResource.",
                claims.sub, user_id
            ),
            Some(format!("{} {}", req.method(), req.path())),
            &format!("active PermissionResource for userId {}", user_id),
        ),
    )
}

/// `GET /api/v1/access/user/{user_id}` — Admin-only lookup from DB (does not pollute login cache).
pub async fn get_permission_by_user_id(
    path: web::Path<i32>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    if !is_admin(&req) {
        return crate::permissions::forbidden_response(
            crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[crate::roles::Roles::Admin, crate::roles::Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("PermissionResource"),
                Some(crate::permissions::action::READ),
                Some("Viewing another user's PermissionResource requires Admin or SuperAdmin access."),
            ),
        );
    }

    let target_user_id = path.into_inner();
    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    match find_permission_by_user_id_in_db(&s_data.db, target_user_id).await {
        Ok(Some(perm)) => {
            if !tenant_ctx.is_super_admin() {
                let target_branch = perm.inner_content.sthaniya_branch.as_deref();
                if !tenant_ctx.allows_branch(target_branch) {
                    return crate::permissions::forbidden_response(
                        crate::permissions::build_tenant_denied_body(
                            &format!(
                                "Forbidden: cannot access PermissionResource for userId {} from sanghBranch '{}'.",
                                target_user_id,
                                target_branch.unwrap_or("unassigned")
                            ),
                            Some("PermissionResource"),
                            Some(crate::permissions::action::READ),
                            target_branch.map(String::from),
                            Vec::new(),
                            true,
                        ),
                    );
                }
            }
            HttpResponse::Ok().json(perm)
        }
        Ok(None) => HttpResponse::NotFound().json(serde_json::json!({
            "success": false,
            "message": format!("PermissionResource not found for userId {}", target_user_id)
        })),
        Err(msg) => HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": msg
        })),
    }
}

/// `POST /api/v1/access/permission` — SuperAdmin-only 1:1 creation; follows creator's or payload's `SanghBranch`.
pub async fn create_permission(
    payload: web::Json<CreatePermissionRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let perm_check = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        crate::permissions::action::ASSIGN,
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(denied_body) = perm_check.denied_body() {
        return crate::permissions::forbidden_response(denied_body);
    }
    let assign_audit_required = match perm_check {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
        crate::permissions::PermissionCheckOutcome::Allowed { audit_required, .. } => {
            audit_required
        }
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if !crate::actions::is_super_admin(&req) {
                crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
                    req: Some(&req),
                    category: crate::audit::AuditCategory::AccessControl,
                    action: crate::audit::AuditAction::AccessDenied,
                    status_code: actix_web::http::StatusCode::FORBIDDEN.as_u16(),
                    started_at: Some(started_at),
                    resource_name: Some("PermissionResource".to_string()),
                    summary: "Non-SuperAdmin create_permission rejected".to_string(),
                    ..Default::default()
                });
                return crate::permissions::forbidden_response(
                    crate::permissions::build_role_denied_body(
                        crate::permissions::caller_role_name(&req).as_deref(),
                        &[crate::roles::Roles::SuperAdmin],
                        Some(format!("{} {}", req.method(), req.path())),
                        Some("PermissionResource"),
                        Some(crate::permissions::action::ASSIGN),
                        Some("Creating PermissionResource entries requires SuperAdmin access."),
                    ),
                );
            }
            true
        }
    };

    let body = payload.into_inner();
    let user = match find_user_by_id_in_db(&s_data.db, body.user_id).await {
        Ok(Some(u)) => u,
        Ok(None) => {
            return HttpResponse::NotFound().json(serde_json::json!({
                "success": false,
                "message": format!("UserResource with id {} not found", body.user_id)
            }));
        }
        Err(e) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Database error reading UserResource: {e:?}")
            }));
        }
    };

    let user_inner = user.inner_content.as_ref();
    let user_role = body
        .user_role
        .or_else(|| user_inner.and_then(parse_role_from_inner));
    let Some(role) = user_role else {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "userRole is required and could not be inferred from UserResource"
        }));
    };

    let fallback_payload_branch = normalize_optional_branch(body.sthaniya_branch)
        .or_else(|| user_inner.and_then(extract_sangh_branch));
    let effective_branch =
        resolve_branch_for_new_creation(&req, &s_data, fallback_payload_branch).await;

    let inner = PermissionInnerContent::new_for_user(
        body.user_id,
        role,
        effective_branch,
        body.user_permissions,
        body.allowed,
    );

    match create_permission_in_db_strict(&s_data.db, inner, body.external_content).await {
        Ok(created) => {
            if let Some(perm_id) = created.id {
                let db_res = created.to_database_resource();
                let mut cache = s_data.cache.write().await;
                cache.upsert_legacy_permission_for_user(created.inner_content.user_id, db_res.clone());
                if is_user_logged_in_cache(&cache, created.inner_content.user_id) {
                    remove_user_permissions_from_cache(&mut cache, created.inner_content.user_id);
                    cache.write(ResourceName::PermissionResource, perm_id, db_res);
                }
            }
            crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
                req: Some(&req),
                category: crate::audit::AuditCategory::AccessControl,
                action: crate::audit::AuditAction::PermissionGrant,
                status_code: actix_web::http::StatusCode::CREATED.as_u16(),
                started_at: Some(started_at),
                resource_name: Some("PermissionResource".to_string()),
                resource_id: created.id.map(|i| i.to_string()),
                summary: format!(
                    "Granted PermissionResource {:?} for userId {}",
                    created.id, created.inner_content.user_id
                ),
                after_state: serde_json::to_value(&created.inner_content).ok(),
                branch_override: created.inner_content.sthaniya_branch.clone(),
                metadata: Some(serde_json::json!({
                    "targetUserId": created.inner_content.user_id,
                    "auditRequired": assign_audit_required,
                })),
                ..Default::default()
            });
            HttpResponse::Created().json(created)
        }
        Err(err) => err.to_http_response(),
    }
}

/// `PUT /api/v1/access/user/{user_id}` — Admin-only update of a user's 1:1 `PermissionResource`.
pub async fn update_permission_by_user_id(
    path: web::Path<i32>,
    payload: web::Json<UpdatePermissionRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let target_user_id = path.into_inner();
    let perm_check = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        crate::permissions::action::ASSIGN,
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(denied_body) = perm_check.denied_body() {
        return crate::permissions::forbidden_response(denied_body);
    }
    if matches!(perm_check, crate::permissions::PermissionCheckOutcome::FallbackLegacy)
        && !crate::actions::is_super_admin(&req)
    {
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::AccessControl,
            action: crate::audit::AuditAction::AccessDenied,
            status_code: actix_web::http::StatusCode::FORBIDDEN.as_u16(),
            started_at: Some(started_at),
            resource_name: Some("PermissionResource".to_string()),
            summary: format!(
                "Non-SuperAdmin update_permission_by_user_id rejected for userId {}",
                target_user_id
            ),
            metadata: Some(serde_json::json!({ "targetUserId": target_user_id })),
            ..Default::default()
        });
        return crate::permissions::forbidden_response(
            crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[crate::roles::Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("PermissionResource"),
                Some(crate::permissions::action::ASSIGN),
                Some("Updating PermissionResource entries by userId requires SuperAdmin access."),
            ),
        );
    }

    let body = payload.into_inner();

    let mut existing = match find_permission_by_user_id_in_db(&s_data.db, target_user_id).await {
        Ok(Some(perm)) => perm,
        Ok(None) => {
            return HttpResponse::NotFound().json(serde_json::json!({
                "success": false,
                "message": format!("PermissionResource not found for userId {}", target_user_id)
            }));
        }
        Err(msg) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": msg
            }));
        }
    };

    let before_perm = serde_json::to_value(&existing.inner_content).ok();

    if let Some(role) = body.user_role {
        existing.inner_content.user_role = role;
    }
    if let Some(perms) = body.user_permissions {
        existing.inner_content.user_permissions = perms;
    }
    if let Some(branch) = normalize_optional_branch(body.sthaniya_branch) {
        existing.inner_content.sthaniya_branch = Some(branch);
    }
    if let Some(allowed) = body.allowed {
        existing.inner_content.allowed = allowed;
    }
    if body.external_content.is_some() {
        existing.external_content = body.external_content;
    }

    let Some(perm_id) = existing.id else {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": "Existing PermissionResource is missing id"
        }));
    };

    if let Err(err) = s_data
        .db
        .update_resource(
            ResourceName::PermissionResource,
            perm_id,
            existing.to_database_resource(),
        )
        .await
    {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": format!("Failed to update PermissionResource: {err:?}")
        }));
    }

    {
        let db_res = existing.to_database_resource();
        let mut cache = s_data.cache.write().await;
        cache.upsert_legacy_permission_for_user(target_user_id, db_res.clone());
        if is_user_logged_in_cache(&cache, target_user_id) {
            remove_user_permissions_from_cache(&mut cache, target_user_id);
            cache.write(ResourceName::PermissionResource, perm_id, db_res);
        }
    }

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::AccessControl,
        action: crate::audit::AuditAction::PermissionUpdate,
        status_code: actix_web::http::StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PermissionResource".to_string()),
        resource_id: Some(perm_id.to_string()),
        summary: format!(
            "Updated PermissionResource {} for userId {}",
            perm_id, target_user_id
        ),
        before_state: before_perm,
        after_state: serde_json::to_value(&existing.inner_content).ok(),
        branch_override: existing.inner_content.sthaniya_branch.clone(),
        metadata: Some(serde_json::json!({ "targetUserId": target_user_id })),
        ..Default::default()
    });

    HttpResponse::Ok().json(existing)
}

#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct AssignUserBranchesRequest {
    #[serde(
        rename = "sthaniyaBranches",
        alias = "sthaniya_branches",
        alias = "sanghBranches",
        alias = "sangh_branches",
        alias = "branches",
        alias = "sthaniyaBranch",
        alias = "sanghBranch",
        default
    )]
    pub sthaniya_branches: Option<Vec<String>>,
    #[serde(rename = "allBranches", alias = "all_branches", default)]
    pub all_branches: Option<bool>,
    #[serde(default)]
    pub mode: Option<String>,
}

fn push_unique_branch_token(out: &mut Vec<String>, raw: &str) {
    for tok in narayani_core::split_sangh_branches(raw) {
        if !narayani_core::is_all_branches_token(&tok)
            && !out
                .iter()
                .any(|existing| narayani_core::sangh_branch_token_matches(existing, &tok))
        {
            out.push(tok);
        }
    }
}

/// Collects all distinct non-empty `sthaniyaBranch` / `SanghBranch` names across cached and DB resources.
pub async fn collect_all_known_sthaniya_branches(s_data: &ServerData) -> Vec<String> {
    if s_data.cache.read().await.is_branches_or_settings_dirty() {
        s_data.cache.write().await.ensure_branches_and_settings_fresh();
    }

    {
        let cache = s_data.cache.read().await;
        let branches_ready = cache.is_fully_loaded(ResourceName::BranchResource)
            || !cache
                .read_all(ResourceName::BranchResource)
                .map(|v| v.is_empty())
                .unwrap_or(true);
        let settings_ready = cache.is_fully_loaded(ResourceName::SettingResource)
            || !cache
                .read_all(ResourceName::SettingResource)
                .map(|v| v.is_empty())
                .unwrap_or(true);
        let known = &cache.derived().known_branches;
        if branches_ready && settings_ready && !known.tenant_display_by_slug.is_empty() {
            let mut fast_out: Vec<String> = Vec::with_capacity(known.tenant_display_by_slug.len());
            for display in known.tenant_display_by_slug.values() {
                push_unique_branch_token(&mut fast_out, display);
            }
            for pol in cache.role_policies.values() {
                let tid = pol.inner_content.tenant_id.trim();
                if !tid.is_empty()
                    && !tid.eq_ignore_ascii_case("default")
                    && !tid.eq_ignore_ascii_case("platform")
                {
                    push_unique_branch_token(&mut fast_out, tid);
                }
            }
            fast_out.sort_by(|a, b| {
                a.to_ascii_lowercase()
                    .cmp(&b.to_ascii_lowercase())
                    .then_with(|| a.cmp(b))
            });
            return fast_out;
        }
    }

    let mut out: Vec<String> = Vec::new();
    let scan_resources = [
        ResourceName::BranchResource,
        ResourceName::SettingResource,
        ResourceName::BillingRuleResource,
        ResourceName::VehicleResource,
        ResourceName::UserResource,
        ResourceName::MemberResource,
        ResourceName::BillResource,
    ];

    let mut cold_tables: Vec<ResourceName> = Vec::new();
    {
        let cache = s_data.cache.read().await;
        for res_name in scan_resources {
            if let Some(bucket) = cache.cache.get(&res_name) {
                for row in bucket.values() {
                    if let Some(sb) = narayani_core::extract_sangh_branch_from_resource(row) {
                        push_unique_branch_token(&mut out, &sb);
                    }
                    if let Some(col_sb) = row.sangh_branch.as_deref() {
                        push_unique_branch_token(&mut out, col_sb);
                    }
                }
                if bucket.is_empty() && !cache.is_fully_loaded(res_name) {
                    cold_tables.push(res_name);
                }
            } else {
                cold_tables.push(res_name);
            }
        }
        for pol in cache.role_policies.values() {
            let tid = pol.inner_content.tenant_id.trim();
            if !tid.is_empty()
                && !tid.eq_ignore_ascii_case("default")
                && !tid.eq_ignore_ascii_case("platform")
            {
                push_unique_branch_token(&mut out, tid);
            }
        }
    }

    // Always inspect core config/access tables in DB, plus any scan table whose cache bucket is cold.
    let mut db_scan = vec![
        ResourceName::BranchResource,
        ResourceName::SettingResource,
        ResourceName::UserResource,
        ResourceName::PermissionResource,
    ];
    for t in cold_tables {
        if !db_scan.contains(&t) {
            db_scan.push(t);
        }
    }

    for db_res in db_scan {
        if let Ok(rows) = s_data.db.read_all_resource(db_res).await {
            for row in rows {
                if let Some(sb) = narayani_core::extract_sangh_branch_from_resource(&row) {
                    push_unique_branch_token(&mut out, &sb);
                }
                if let Some(col_sb) = row.sangh_branch.as_deref() {
                    push_unique_branch_token(&mut out, col_sb);
                }
                if db_res == ResourceName::PermissionResource {
                    if let Some(tid) = row
                        .inner_content
                        .as_ref()
                        .and_then(|c| c.get("tenantId").or_else(|| c.get("tenant_id")))
                        .and_then(Value::as_str)
                        .map(str::trim)
                    {
                        if !tid.is_empty()
                            && !tid.eq_ignore_ascii_case("default")
                            && !tid.eq_ignore_ascii_case("platform")
                        {
                            push_unique_branch_token(&mut out, tid);
                        }
                    }
                }
            }
        }
    }

    out.sort_by(|a, b| {
        a.to_ascii_lowercase()
            .cmp(&b.to_ascii_lowercase())
            .then_with(|| a.cmp(b))
    });
    out
}

fn summarize_valid_v1_policy(p: &crate::permissions::RolePermissionResource) -> Value {
    serde_json::json!({
        "kind": "RolePermissionPolicy",
        "id": p.id,
        "tenantId": p.inner_content.tenant_id,
        "role": p.inner_content.role,
        "status": p.inner_content.status,
    })
}

fn summarize_valid_legacy_perm(p: &PermissionResource) -> Value {
    serde_json::json!({
        "kind": "LegacyUserPermission",
        "id": p.id,
        "userId": p.inner_content.user_id,
        "userRole": p.inner_content.user_role,
        "sthaniyaBranch": p.inner_content.sthaniya_branch,
    })
}

/// Validates that `raw_role_name` (and `target_user_id` for legacy fallback) has valid `PermissionResource`(s)
/// covering every branch in `final_branches` (or at least one valid policy when `all_branches` is true).
async fn validate_user_branch_permissions(
    db: &Database,
    target_user_id: i32,
    raw_role_name: &str,
    target_is_super_admin: bool,
    final_all_branches: bool,
    final_branches: &[String],
) -> Result<(Option<PermissionResource>, Vec<Value>), (u16, String, Vec<String>)> {
    if target_is_super_admin {
        return Ok((
            None,
            vec![serde_json::json!({
                "kind": "SuperAdmin",
                "tenantScope": "ALL_STHANIYA_BRANCHES",
            })],
        ));
    }

    let all_perm_rows = db.read_all_resource(ResourceName::PermissionResource).await.map_err(|e| {
        (
            500,
            format!("Database error reading PermissionResource table: {e:?}"),
            vec![],
        )
    })?;

    let mut active_v1_policies: Vec<crate::permissions::RolePermissionResource> = Vec::new();
    let mut tenants_with_v1_policies: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let mut legacy_perm: Option<PermissionResource> = None;

    for row in all_perm_rows {
        let Some(ref inner) = row.inner_content else {
            continue;
        };
        if crate::permissions::is_role_permission_payload(inner) {
            if let Ok(mut parsed) = crate::permissions::RolePermissionResource::from_database_resource(&row) {
                if crate::permissions::normalize_and_validate_policy(&mut parsed.inner_content).is_ok() {
                    let slug = crate::permissions::normalize_tenant_id(&parsed.inner_content.tenant_id);
                    if parsed.inner_content.status.eq_ignore_ascii_case("ACTIVE") && !slug.is_empty() {
                        tenants_with_v1_policies.insert(slug);
                        active_v1_policies.push(parsed);
                    }
                }
            }
        } else if extract_permission_user_id(inner) == Some(target_user_id) {
            if let Ok(parsed) = PermissionResource::from_database_resource(&row) {
                legacy_perm = Some(parsed);
            }
        }
    }

    let is_builtin_legacy_role = matches!(raw_role_name.trim(), "Admin" | "Operator" | "User");
    let mut valid_summaries: Vec<Value> = Vec::new();

    if final_all_branches {
        let matching_v1: Vec<&crate::permissions::RolePermissionResource> = active_v1_policies
            .iter()
            .filter(|p| p.inner_content.role.eq_ignore_ascii_case(raw_role_name.trim()))
            .collect();

        for pol in &matching_v1 {
            valid_summaries.push(summarize_valid_v1_policy(pol));
        }
        if let Some(ref lp) = legacy_perm {
            valid_summaries.push(summarize_valid_legacy_perm(lp));
        }

        if valid_summaries.is_empty() {
            return Err((
                400,
                format!(
                    "Target user {} (role '{}') must have at least one valid PermissionResource before assigning allBranches",
                    target_user_id, raw_role_name
                ),
                vec!["allBranches".to_string()],
            ));
        }
        return Ok((legacy_perm, valid_summaries));
    }

    let mut missing: Vec<String> = Vec::new();
    let mut used_legacy = false;

    for branch in final_branches {
        let slug = crate::permissions::normalize_tenant_id(branch);
        if let Some(pol) = active_v1_policies.iter().find(|p| {
            crate::permissions::normalize_tenant_id(&p.inner_content.tenant_id) == slug
                && p.inner_content.role.eq_ignore_ascii_case(raw_role_name.trim())
        }) {
            valid_summaries.push(summarize_valid_v1_policy(pol));
        } else if tenants_with_v1_policies.contains(&slug) || !is_builtin_legacy_role {
            missing.push(format!(
                "Missing valid ACTIVE PermissionResource policy for role '{}' on sthaniyaBranch '{}'",
                raw_role_name, branch
            ));
        } else if legacy_perm.is_some() {
            used_legacy = true;
        } else {
            missing.push(format!(
                "Missing valid PermissionResource (v1.0 policy or user 1:1 PermissionResource) for userId {} on sthaniyaBranch '{}'",
                target_user_id, branch
            ));
        }
    }

    if used_legacy {
        if let Some(ref lp) = legacy_perm {
            valid_summaries.push(summarize_valid_legacy_perm(lp));
        }
    }

    if !missing.is_empty() {
        return Err((
            400,
            format!(
                "User {} (role '{}') does not have valid PermissionResource(s) for all requested sthaniyaBranches",
                target_user_id, raw_role_name
            ),
            missing,
        ));
    }

    Ok((legacy_perm, valid_summaries))
}

/// `POST / PUT /api/v1/access/user/{user_id}/branches` — Assign a user to multiple `sthaniyaBranch`es
/// (requiring valid `PermissionResource`s) or grant/toggle `allBranches` (SuperAdmin-only).
pub async fn assign_user_sthaniya_branches(
    path: web::Path<i32>,
    payload: web::Json<AssignUserBranchesRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let target_user_id = path.into_inner();

    let branch_assign_check = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "PermissionResource",
        crate::permissions::action::ASSIGN,
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await;
    if let Some(denied_body) = branch_assign_check.denied_body() {
        return crate::permissions::forbidden_response(denied_body);
    }
    if matches!(
        branch_assign_check,
        crate::permissions::PermissionCheckOutcome::FallbackLegacy
    ) && !is_admin(&req)
    {
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::AccessControl,
            action: crate::audit::AuditAction::AccessDenied,
            status_code: actix_web::http::StatusCode::FORBIDDEN.as_u16(),
            started_at: Some(started_at),
            resource_name: Some("UserResource".to_string()),
            resource_id: Some(target_user_id.to_string()),
            summary: format!(
                "Non-admin assign_user_sthaniya_branches rejected for userId {}",
                target_user_id
            ),
            ..Default::default()
        });
        return crate::permissions::forbidden_response(
            crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[crate::roles::Roles::Admin, crate::roles::Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("PermissionResource"),
                Some(crate::permissions::action::ASSIGN),
                Some("Assigning user sthaniyaBranches requires Admin or SuperAdmin access."),
            ),
        );
    }

    let body = payload.into_inner();
    let mode = body
        .mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("add")
        .to_ascii_lowercase();
    if mode != "add" && mode != "replace" {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "Invalid mode: expected 'add' or 'replace'"
        }));
    }

    let mut token_requests_all = false;
    let mut requested_explicit_branches: Vec<String> = Vec::new();
    if let Some(ref raw_list) = body.sthaniya_branches {
        for raw_entry in raw_list {
            for tok in narayani_core::split_sangh_branches(raw_entry) {
                if narayani_core::is_all_branches_token(&tok) {
                    token_requests_all = true;
                } else if !requested_explicit_branches
                    .iter()
                    .any(|e| narayani_core::sangh_branch_token_matches(e, &tok))
                {
                    requested_explicit_branches.push(tok);
                }
            }
        }
    }

    let requested_all_branches = body.all_branches.unwrap_or(false) || token_requests_all;
    let caller_is_super_admin = crate::actions::is_super_admin(&req);

    if requested_all_branches && !caller_is_super_admin {
        crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
            req: Some(&req),
            category: crate::audit::AuditCategory::AccessControl,
            action: crate::audit::AuditAction::AccessDenied,
            status_code: actix_web::http::StatusCode::FORBIDDEN.as_u16(),
            started_at: Some(started_at),
            resource_name: Some("UserResource".to_string()),
            resource_id: Some(target_user_id.to_string()),
            summary: format!(
                "Non-SuperAdmin caller attempted to select allBranches for userId {}",
                target_user_id
            ),
            ..Default::default()
        });
        return crate::permissions::forbidden_response(
            crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[crate::roles::Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::UPDATE),
                Some("Only SuperAdmin can select or assign allBranches."),
            ),
        );
    }

    let mut target_user = match find_user_by_id_in_db(&s_data.db, target_user_id).await {
        Ok(Some(u)) => u,
        Ok(None) => {
            return HttpResponse::NotFound().json(serde_json::json!({
                "success": false,
                "message": format!("UserResource with id {} not found", target_user_id)
            }));
        }
        Err(e) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Database error reading UserResource: {e:?}")
            }));
        }
    };

    let raw_role_name = target_user
        .inner_content
        .as_ref()
        .and_then(|c| {
            c.get("role")
                .or_else(|| c.get("userRole"))
                .or_else(|| c.get("user_role"))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let Some(raw_role_name) = raw_role_name else {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": format!("UserResource {} is missing role", target_user_id)
        }));
    };

    let target_is_super_admin = crate::permissions::is_super_admin_role(&raw_role_name);
    let (existing_branches, existing_all_branches) =
        narayani_core::extract_user_sthaniya_branches(&target_user);

    if !caller_is_super_admin {
        if target_is_super_admin || existing_all_branches {
            return crate::permissions::forbidden_response(
                crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("UserResource"),
                    Some(crate::permissions::action::UPDATE),
                    Some("Only SuperAdmin can modify branch assignments of a SuperAdmin or allBranches user."),
                ),
            );
        }
        let caller_tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
        if !existing_branches
            .iter()
            .all(|b| caller_tenant_ctx.allows_branch(Some(b)))
            || !requested_explicit_branches
                .iter()
                .all(|b| caller_tenant_ctx.allows_branch(Some(b)))
        {
            return crate::permissions::forbidden_response(
                crate::permissions::build_tenant_denied_body(
                    &format!(
                        "Forbidden: cannot assign sthaniyaBranches [{}] outside your tenant scope.",
                        requested_explicit_branches.join(", ")
                    ),
                    Some("UserResource"),
                    Some(crate::permissions::action::UPDATE),
                    requested_explicit_branches.first().cloned(),
                    Vec::new(),
                    true,
                ),
            );
        }
    }

    if target_is_super_admin && mode == "replace" && body.all_branches == Some(false) && !requested_all_branches {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "SuperAdmin is always a tenant of all sthaniyaBranches"
        }));
    }

    let (final_all_branches, final_branches): (bool, Vec<String>) = if target_is_super_admin {
        (true, collect_all_known_sthaniya_branches(&s_data).await)
    } else if requested_all_branches {
        (true, requested_explicit_branches)
    } else if mode == "replace" {
        (false, requested_explicit_branches)
    } else {
        let keep_all = existing_all_branches && body.all_branches != Some(false);
        let mut merged = existing_branches.clone();
        for b in requested_explicit_branches {
            if !merged
                .iter()
                .any(|e| narayani_core::sangh_branch_token_matches(e, &b))
            {
                merged.push(b);
            }
        }
        (keep_all, merged)
    };

    if !final_all_branches && final_branches.is_empty() {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "message": "At least one sthaniyaBranch is required when allBranches is false"
        }));
    }

    let (legacy_perm_opt, valid_perm_summaries) = match validate_user_branch_permissions(
        &s_data.db,
        target_user_id,
        &raw_role_name,
        target_is_super_admin,
        final_all_branches,
        &final_branches,
    )
    .await
    {
        Ok(ok) => ok,
        Err((400, message, missing)) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "message": message,
                "missingPermissions": missing,
            }));
        }
        Err((_, message, _)) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": message,
            }));
        }
    };

    let before_state = target_user.inner_content.clone();
    let response_branches = if final_all_branches {
        let mut known = collect_all_known_sthaniya_branches(&s_data).await;
        for b in &final_branches {
            push_unique_branch_token(&mut known, b);
        }
        known
    } else {
        final_branches.clone()
    };

    let joined_branch_str = if final_all_branches {
        narayani_core::ALL_BRANCHES_SENTINEL.to_string()
    } else {
        final_branches.join(", ")
    };

    {
        let inner_obj = target_user
            .inner_content
            .get_or_insert_with(|| serde_json::json!({}))
            .as_object_mut();
        if let Some(map) = inner_obj {
            map.insert(
                "allBranches".to_string(),
                serde_json::json!(final_all_branches),
            );
            map.insert(
                "sthaniyaBranches".to_string(),
                serde_json::json!(final_branches),
            );
            map.insert(
                "sanghBranch".to_string(),
                serde_json::json!(joined_branch_str),
            );
            if map.contains_key("SanghBranch") {
                map.insert(
                    "SanghBranch".to_string(),
                    serde_json::json!(joined_branch_str),
                );
            }
            if map.contains_key("sthaniyaBranch") {
                map.insert(
                    "sthaniyaBranch".to_string(),
                    serde_json::json!(joined_branch_str),
                );
            }
        }
    }
    target_user.sangh_branch = if target_is_super_admin {
        None
    } else {
        Some(joined_branch_str.clone())
    };

    if let Err(err) = s_data
        .db
        .update_resource(ResourceName::UserResource, target_user_id, target_user.clone())
        .await
    {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": format!("Failed to update UserResource {}: {err:?}", target_user_id)
        }));
    }

    {
        let mut cache = s_data.cache.write().await;
        cache.write(ResourceName::UserResource, target_user_id, target_user.clone());
    }

    if let Some(mut legacy_perm) = legacy_perm_opt {
        if let Some(perm_id) = legacy_perm.id {
            legacy_perm.inner_content.sthaniya_branch = Some(joined_branch_str.clone());
            if let Err(err) = s_data
                .db
                .update_resource(
                    ResourceName::PermissionResource,
                    perm_id,
                    legacy_perm.to_database_resource(),
                )
                .await
            {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": format!("Failed to update PermissionResource {}: {err:?}", perm_id)
                }));
            }
            let mut cache = s_data.cache.write().await;
            if is_user_logged_in_cache(&cache, target_user_id) {
                remove_user_permissions_from_cache(&mut cache, target_user_id);
                cache.write(
                    ResourceName::PermissionResource,
                    perm_id,
                    legacy_perm.to_database_resource(),
                );
            }
        }
    }

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::AccessControl,
        action: crate::audit::AuditAction::PermissionUpdate,
        status_code: actix_web::http::StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("UserResource".to_string()),
        resource_id: Some(target_user_id.to_string()),
        summary: format!(
            "Assigned userId {} to sthaniyaBranches {:?} (allBranches={})",
            target_user_id, response_branches, final_all_branches
        ),
        before_state,
        after_state: target_user.inner_content.clone(),
        branch_override: Some(joined_branch_str.clone()),
        metadata: Some(serde_json::json!({
            "targetUserId": target_user_id,
            "allBranches": final_all_branches,
            "sthaniyaBranches": response_branches,
        })),
        ..Default::default()
    });

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "userId": target_user_id,
        "role": raw_role_name,
        "allBranches": final_all_branches,
        "sthaniyaBranches": response_branches,
        "sanghBranch": joined_branch_str,
        "validPermissionResources": valid_perm_summaries,
    }))
}

/// `GET /api/v1/access/user/{user_id}/branches` — Inspect assigned `sthaniyaBranch`es and `allBranches` status for a user.
pub async fn get_user_sthaniya_branches(
    path: web::Path<i32>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let target_user_id = path.into_inner();
    let claims = {
        let ext = req.extensions();
        ext.get::<auth::Claims>().cloned()
    };
    let is_self = claims
        .as_ref()
        .and_then(|c| c.user_id)
        .is_some_and(|uid| uid == target_user_id);

    if !is_self {
        let read_branch_check = crate::permissions::enforce_request_permission(
            &req,
            &s_data,
            "PermissionResource",
            crate::permissions::action::READ,
            crate::permissions::extract_branch_id_from_req(&req),
        )
        .await;
        if let Some(denied_body) = read_branch_check.denied_body() {
            return crate::permissions::forbidden_response(denied_body);
        }
        if matches!(
            read_branch_check,
            crate::permissions::PermissionCheckOutcome::FallbackLegacy
        ) && !is_admin(&req)
        {
            return crate::permissions::forbidden_response(
                crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::Admin, crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("PermissionResource"),
                    Some(crate::permissions::action::READ),
                    Some("Viewing another user's sthaniyaBranches requires Admin or SuperAdmin access."),
                ),
            );
        }
    }

    let target_user = match find_user_by_id_in_db(&s_data.db, target_user_id).await {
        Ok(Some(u)) => u,
        Ok(None) => {
            return HttpResponse::NotFound().json(serde_json::json!({
                "success": false,
                "message": format!("UserResource with id {} not found", target_user_id)
            }));
        }
        Err(e) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Database error reading UserResource: {e:?}")
            }));
        }
    };

    let raw_role = target_user
        .inner_content
        .as_ref()
        .and_then(|c| {
            c.get("role")
                .or_else(|| c.get("userRole"))
                .or_else(|| c.get("user_role"))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("User")
        .to_string();
    let target_is_super = crate::permissions::is_super_admin_role(&raw_role);
    let (explicit_branches, user_all) = narayani_core::extract_user_sthaniya_branches(&target_user);

    if !crate::actions::is_super_admin(&req) && !is_self {
        if target_is_super || user_all {
            return crate::permissions::forbidden_response(
                crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("UserResource"),
                    Some(crate::permissions::action::READ),
                    Some("Only SuperAdmin can inspect branches of a SuperAdmin or allBranches user."),
                ),
            );
        }
        let caller_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
        if !explicit_branches.is_empty()
            && !explicit_branches
                .iter()
                .any(|b| caller_ctx.allows_branch(Some(b)))
        {
            return crate::permissions::forbidden_response(
                crate::permissions::build_tenant_denied_body(
                    &format!(
                        "Forbidden: user {} belongs to branches [{}], outside your tenant scope.",
                        target_user_id,
                        explicit_branches.join(", ")
                    ),
                    Some("UserResource"),
                    Some(crate::permissions::action::READ),
                    explicit_branches.first().cloned(),
                    Vec::new(),
                    true,
                ),
            );
        }
    }

    let all_branches = target_is_super || user_all;
    let branches = if all_branches {
        collect_all_known_sthaniya_branches(&s_data).await
    } else {
        explicit_branches
    };

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "userId": target_user_id,
        "role": raw_role,
        "isSuperAdmin": target_is_super,
        "allBranches": all_branches,
        "sthaniyaBranches": branches,
        "sanghBranch": if all_branches { narayani_core::ALL_BRANCHES_SENTINEL.to_string() } else { branches.join(", ") },
    }))
}

/// `GET /api/v1/access/branches` — Returns the caller's selectable `sthaniyaBranch`es and whether `allBranches` is allowed.
pub async fn get_my_selectable_branches(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let claims = {
        let ext = req.extensions();
        ext.get::<auth::Claims>().cloned()
    };
    let caller_is_super_admin = crate::actions::is_super_admin(&req);
    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let has_all_branches = caller_is_super_admin || tenant_ctx.has_all_branches();

    let branches = if has_all_branches {
        collect_all_known_sthaniya_branches(&s_data).await
    } else if let Some(assigned) = claims.as_ref().map(|c| c.assigned_sangh_branches()).filter(|b| !b.is_empty()) {
        assigned
    } else if let Some(sb) = tenant_ctx.sangh_branch() {
        narayani_core::split_sangh_branches(sb)
    } else {
        Vec::new()
    };

    let payload = serde_json::json!({
        "success": true,
        "isSuperAdmin": caller_is_super_admin,
        "allBranches": has_all_branches,
        "canSelectAllBranches": caller_is_super_admin,
        "sthaniyaBranches": branches,
        "activeFilterBranch": if tenant_ctx.is_unrestricted_all_branches() {
            Value::Null
        } else {
            tenant_ctx.sangh_branch().map(|b| Value::String(b.to_string())).unwrap_or(Value::Null)
        },
    });
    crate::http_cache::json_value_response_with_etag(&req, "access/branches", &payload)
}

pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/me", web::get().to(get_my_permission))
        .route("/branches", web::get().to(get_my_selectable_branches))
        .route("/user/{user_id}", web::get().to(get_permission_by_user_id))
        .route("/permission", web::post().to(create_permission))
        .route(
            "/user/{user_id}",
            web::put().to(update_permission_by_user_id),
        )
        .route(
            "/user/{user_id}/branches",
            web::get().to(get_user_sthaniya_branches),
        )
        .route(
            "/user/{user_id}/branches",
            web::post().to(assign_user_sthaniya_branches),
        )
        .route(
            "/user/{user_id}/branches",
            web::put().to(assign_user_sthaniya_branches),
        );
}

#[cfg(test)]
pub(crate) mod test_helpers {
    use super::*;
    use std::collections::{BTreeMap, HashMap};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::Mutex as AsyncMutex;

    #[derive(Default)]
    pub struct MockDbState {
        pub tables: HashMap<String, Vec<DatabaseResource>>,
        pub next_ids: HashMap<String, i32>,
        pub rls_filter_active: bool,
        pub current_rls_is_super_admin: Option<String>,
        pub current_rls_sangh_branch: Option<String>,
        pub rls_history: Vec<(String, String)>,
        pub member_number_sequences: BTreeMap<(String, String), i32>,
        pub member_number_assignments: BTreeMap<(String, String), (String, String, i32, String)>,
        pub bill_receipt_sequences: BTreeMap<(String, String, String, String), i32>,
        pub vehicle_distinct_links:
            BTreeMap<(String, String), (String, Option<String>, Option<String>, Option<String>, Option<String>)>,
        pub idempotency_keys: BTreeMap<(String, String, String), (String, i32, Value)>,
        pub unnest_insert_batches: usize,
        pub unnest_insert_rows: usize,
        pub single_insert_rows: usize,
        pub unnest_insert_batches_by_table: BTreeMap<String, usize>,
        pub unnest_insert_rows_by_table: BTreeMap<String, usize>,
        pub single_insert_rows_by_table: BTreeMap<String, usize>,
    }

    impl MockDbState {
        pub fn seed(&mut self, resource_name: ResourceName, resource: DatabaseResource) -> i32 {
            let table = resource_name.to_string().to_lowercase();
            let next = self.next_ids.entry(table.clone()).or_insert(1);
            let id = resource.id.unwrap_or_else(|| {
                let assigned = *next;
                *next += 1;
                assigned
            });
            if id >= *next {
                *next = id + 1;
            }
            let mut stored = DatabaseResource {
                id: Some(id),
                resource_name: Some(resource_name),
                inner_content: resource.inner_content,
                external_content: resource.external_content,
                sangh_branch: resource.sangh_branch,
            };
            if stored.sangh_branch.is_none() {
                stored.sangh_branch = narayani_core::extract_sangh_branch_from_resource(&stored);
            }
            self.tables.entry(table).or_default().push(stored);
            id
        }

        fn row_visible_under_mock_rls(&self, row: &DatabaseResource) -> bool {
            if !self.rls_filter_active {
                return true;
            }
            if self.current_rls_is_super_admin.as_deref() == Some("true") {
                return true;
            }
            let allowed = self.current_rls_sangh_branch.as_deref().unwrap_or("");
            let row_branch = narayani_core::extract_sangh_branch_from_resource(row);
            row_branch
                .as_deref()
                .is_some_and(|b| narayani_core::sangh_branch_list_matches(allowed, b))
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum AuditParamTag {
        Category,
        Action,
        Outcome,
        Resource,
        ResourceId,
        ActorEmail,
        ActorUid,
        Role,
        Branch,
        From,
        To,
        Search,
        Limit,
        Offset,
    }

    fn parse_audit_param_tags(lower: &str) -> Vec<AuditParamTag> {
        let mut tags = Vec::new();
        if lower.contains("inner_content->>'category' =") {
            tags.push(AuditParamTag::Category);
        }
        if lower.contains("inner_content->>'action' =") {
            tags.push(AuditParamTag::Action);
        }
        if lower.contains("inner_content->>'outcome' =") {
            tags.push(AuditParamTag::Outcome);
        }
        if lower.contains("inner_content->>'resourcename', '')) =") {
            tags.push(AuditParamTag::Resource);
        }
        if lower.contains("inner_content->>'resourceid', '') =") {
            tags.push(AuditParamTag::ResourceId);
        }
        if lower.contains("inner_content->'actor'->>'userid'") {
            tags.push(AuditParamTag::ActorEmail);
            tags.push(AuditParamTag::ActorUid);
        }
        if lower.contains("inner_content->'actor'->>'role'") {
            tags.push(AuditParamTag::Role);
        }
        if lower.contains("inner_content->'actor'->>'branch'") {
            tags.push(AuditParamTag::Branch);
        }
        if lower.contains("inner_content->>'timestamp'), '') >=") {
            tags.push(AuditParamTag::From);
        }
        if lower.contains("inner_content->>'timestamp'), '') <=") {
            tags.push(AuditParamTag::To);
        }
        if lower.contains(" ilike ") {
            tags.push(AuditParamTag::Search);
        }
        if lower.contains(" limit $") {
            tags.push(AuditParamTag::Limit);
        }
        if lower.contains(" offset $") {
            tags.push(AuditParamTag::Offset);
        }
        tags
    }

    #[derive(Clone)]
    enum QueryKind {
        SelectAll(String),
        SelectById(String),
        SelectUserByEmail,
        SelectUserConflictCandidates,
        SelectUserConflictCandidatesBatch,
        SelectBranchConflictCandidates,
        SelectBranchConflictCandidatesBatch,
        SelectSettingConflictCandidates,
        SelectSettingConflictCandidatesBatch,
        SelectVehicleCategoryConflictCandidates,
        SelectVehicleCategoryConflictCandidatesBatch,
        SelectPermissionByUserId,
        SelectPermissionByTenantRole,
        SelectUserPermissionOverride,
        AuditCount(Vec<AuditParamTag>),
        AuditPage {
            ascending: bool,
            tags: Vec<AuditParamTag>,
        },
        AuditSummary(Vec<AuditParamTag>),
        AuditTodayAndActors(Vec<AuditParamTag>),
        AuditCountAndLatest,
        Insert(String),
        UnnestInsert(String),
        Update(String),
        UnnestUpdate(String),
        Delete(String),
        SetConfig,
        ReportProjectionNoOp(Vec<u32>),
        SelectAllMemberAssignments,
        SelectAllMemberSequences,
        SelectMemberAssignment,
        SelectMemberAssignmentByAny,
        RekeyMemberAssignment,
        UpsertMemberSeqRegister,
        UpsertMemberSeqNext,
        SelectAllBillReceiptSequences,
        UpsertBillReceiptSeqExact,
        UpsertBillReceiptSeqNext,
        InsertMemberAssignment,
        SelectAllVehicleDistinctLinks,
        UpsertVehicleDistinctLink,
        SelectIdempotencyKey,
        InsertIdempotencyKey,
        UpdateVehicleOptimistic,
    }

    fn classify_query(sql: &str) -> QueryKind {
        let lower = sql.trim().to_lowercase();
        if lower.starts_with("select set_config(") {
            QueryKind::SetConfig
        } else if lower.contains("from member_number_assignments") && lower.contains("any(") {
            QueryKind::SelectMemberAssignmentByAny
        } else if lower.contains("from member_number_assignments") && lower.contains("where tenant_slug") {
            QueryKind::SelectMemberAssignment
        } else if lower.contains("from member_number_assignments") {
            QueryKind::SelectAllMemberAssignments
        } else if lower.contains("from member_number_sequences") {
            QueryKind::SelectAllMemberSequences
        } else if lower.starts_with("update member_number_assignments") {
            QueryKind::RekeyMemberAssignment
        } else if lower.starts_with("insert into member_number_sequences") && lower.contains("greatest(") {
            QueryKind::UpsertMemberSeqRegister
        } else if lower.starts_with("insert into member_number_sequences") {
            QueryKind::UpsertMemberSeqNext
        } else if lower.contains("from bill_receipt_sequences") {
            QueryKind::SelectAllBillReceiptSequences
        } else if lower.starts_with("insert into bill_receipt_sequences")
            && lower.contains("greatest(")
            && !lower.contains(") + 1")
        {
            QueryKind::UpsertBillReceiptSeqExact
        } else if lower.starts_with("insert into bill_receipt_sequences") {
            QueryKind::UpsertBillReceiptSeqNext
        } else if lower.starts_with("insert into member_number_assignments") {
            QueryKind::InsertMemberAssignment
        } else if lower.contains("from vehicle_distinct_links") {
            QueryKind::SelectAllVehicleDistinctLinks
        } else if lower.starts_with("insert into vehicle_distinct_links") {
            QueryKind::UpsertVehicleDistinctLink
        } else if lower.contains("from idempotency_keys") {
            QueryKind::SelectIdempotencyKey
        } else if lower.starts_with("insert into idempotency_keys") {
            QueryKind::InsertIdempotencyKey
        } else if lower.starts_with("update vehicleresource")
            && lower.contains("inner_content->>'version'")
        {
            QueryKind::UpdateVehicleOptimistic
        } else if lower.contains("from audittrailresource") && lower.contains("max(inner_content->>'timestamp')") && !lower.contains("group by") {
            QueryKind::AuditCountAndLatest
        } else if lower.contains("from audittrailresource") && lower.contains("count(distinct") {
            let where_part = lower.split(" where ").nth(1).unwrap_or("");
            QueryKind::AuditTodayAndActors(parse_audit_param_tags(where_part))
        } else if lower.contains("from audittrailresource") && lower.contains("group by 1, 2, 3, 4") {
            QueryKind::AuditSummary(parse_audit_param_tags(&lower))
        } else if lower.starts_with("select count(*)::bigint") && lower.contains("from audittrailresource") {
            QueryKind::AuditCount(parse_audit_param_tags(&lower))
        } else if lower.starts_with("select id, inner_content, external_content") && lower.contains("from audittrailresource") && lower.contains("order by id") {
            QueryKind::AuditPage {
                ascending: lower.contains("order by id asc"),
                tags: parse_audit_param_tags(&lower),
            }
        } else if lower.starts_with("select id, inner_content, external_content") && lower.contains(" from ") {
            let after_from = lower.split(" from ").nth(1).unwrap_or("");
            let table = after_from
                .split_whitespace()
                .next()
                .unwrap_or("")
                .trim_end_matches(';')
                .to_string();
            if lower.contains(" where id = ") {
                QueryKind::SelectById(table)
            } else if table == "userresource" && lower.contains("inner_content->>'email'") && lower.contains("limit 1") {
                QueryKind::SelectUserByEmail
            } else if table == "userresource" && lower.contains("inner_content->>'email'") && lower.contains("= any($1") {
                QueryKind::SelectUserConflictCandidatesBatch
            } else if table == "userresource" && lower.contains("inner_content->>'email'") {
                QueryKind::SelectUserConflictCandidates
            } else if table == "branchresource" && lower.contains("inner_content->>'code'") && lower.contains("= any($1") {
                QueryKind::SelectBranchConflictCandidatesBatch
            } else if table == "branchresource" && lower.contains("inner_content->>'code'") {
                QueryKind::SelectBranchConflictCandidates
            } else if table == "settingresource" && lower.contains("inner_content->>'sanghcode'") && lower.contains("= any($1") {
                QueryKind::SelectSettingConflictCandidatesBatch
            } else if table == "settingresource" && lower.contains("inner_content->>'sanghcode'") {
                QueryKind::SelectSettingConflictCandidates
            } else if table == "vehiclecategoryresource" && lower.contains("categoryname") && lower.contains("= any($1") {
                QueryKind::SelectVehicleCategoryConflictCandidatesBatch
            } else if table == "vehiclecategoryresource" && lower.contains("categoryname") {
                QueryKind::SelectVehicleCategoryConflictCandidates
            } else if table == "permissionresource" && lower.contains("= 'user_override'") && lower.contains("inner_content->>'userid'") {
                QueryKind::SelectUserPermissionOverride
            } else if table == "permissionresource" && lower.contains("inner_content->>'tenantid'") {
                QueryKind::SelectPermissionByTenantRole
            } else if table == "permissionresource" && lower.contains("inner_content->>'userid'") {
                QueryKind::SelectPermissionByUserId
            } else {
                QueryKind::SelectAll(table)
            }
        } else if lower.starts_with("select * from ") {
            let after = lower.strip_prefix("select * from ").unwrap();
            let table = after
                .split_whitespace()
                .next()
                .unwrap_or("")
                .trim_end_matches(';')
                .to_string();
            QueryKind::SelectById(table)
        } else if lower.starts_with("insert into report_receipts") {
            QueryKind::ReportProjectionNoOp(vec![
                23, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25, 25,
                23, 701, 701, 701, 701, 25, 25, 25,
            ])
        } else if lower.starts_with("insert into report_receipt_items") {
            QueryKind::ReportProjectionNoOp(vec![23, 23, 25, 25, 25, 701])
        } else if lower.starts_with("insert into report_vehicle_aliases") {
            QueryKind::ReportProjectionNoOp(vec![25, 25, 25, 25, 25, 25, 25])
        } else if lower.starts_with("delete from report_vehicle_aliases") {
            QueryKind::ReportProjectionNoOp(vec![25])
        } else if lower.starts_with("delete from report_receipts")
            || lower.starts_with("delete from report_receipt_items")
        {
            QueryKind::ReportProjectionNoOp(vec![23])
        } else if lower.starts_with("insert into ") {
            let after = lower.strip_prefix("insert into ").unwrap();
            let table = after.split_whitespace().next().unwrap_or("").to_string();
            if lower.contains("from unnest(") {
                QueryKind::UnnestInsert(table)
            } else {
                QueryKind::Insert(table)
            }
        } else if lower.starts_with("update ") {
            let after = lower.strip_prefix("update ").unwrap();
            let table = after.split_whitespace().next().unwrap_or("").to_string();
            if lower.contains("from unnest(") {
                QueryKind::UnnestUpdate(table)
            } else {
                QueryKind::Update(table)
            }
        } else if lower.starts_with("delete from ") {
            let after = lower.strip_prefix("delete from ").unwrap();
            let table = after
                .split_whitespace()
                .next()
                .unwrap_or("")
                .trim_end_matches(';')
                .to_string();
            QueryKind::Delete(table)
        } else {
            panic!("Unsupported mock SQL: {sql}");
        }
    }

    fn read_cstr(buf: &[u8], pos: &mut usize) -> String {
        let start = *pos;
        while *pos < buf.len() && buf[*pos] != 0 {
            *pos += 1;
        }
        let s = String::from_utf8_lossy(&buf[start..*pos]).to_string();
        if *pos < buf.len() {
            *pos += 1;
        }
        s
    }

    fn read_i16(buf: &[u8], pos: &mut usize) -> i16 {
        let val = i16::from_be_bytes([buf[*pos], buf[*pos + 1]]);
        *pos += 2;
        val
    }

    fn read_i32(buf: &[u8], pos: &mut usize) -> i32 {
        let val = i32::from_be_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
        *pos += 4;
        val
    }

    fn push_pg_msg(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
        out.push(tag);
        let total_len = (4 + payload.len()) as i32;
        out.extend_from_slice(&total_len.to_be_bytes());
        out.extend_from_slice(payload);
    }

    fn build_param_desc(oids: &[u32]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for &oid in oids {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        p
    }

    fn build_row_desc(cols: &[(&str, u32, i16)]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for &(name, oid, size) in cols {
            p.extend_from_slice(name.as_bytes());
            p.push(0);
            p.extend_from_slice(&0i32.to_be_bytes()); // table oid
            p.extend_from_slice(&0i16.to_be_bytes()); // col attr
            p.extend_from_slice(&oid.to_be_bytes());
            p.extend_from_slice(&size.to_be_bytes());
            p.extend_from_slice(&(-1i32).to_be_bytes()); // type mod
            p.extend_from_slice(&1i16.to_be_bytes()); // binary format
        }
        p
    }

    fn encode_jsonb_opt(val: &Option<Value>) -> Option<Vec<u8>> {
        val.as_ref().map(|v| {
            let mut bytes = vec![1u8];
            bytes.extend_from_slice(&serde_json::to_vec(v).expect("json serialize"));
            bytes
        })
    }

    fn decode_jsonb_opt(raw: &Option<Vec<u8>>) -> Option<Value> {
        let bytes = raw.as_ref()?;
        if bytes.is_empty() {
            return None;
        }
        let json_slice = if bytes[0] == 1 { &bytes[1..] } else { &bytes[..] };
        serde_json::from_slice(json_slice).ok()
    }

    fn decode_pg_array_elems(raw: &Option<Vec<u8>>) -> Vec<Option<Vec<u8>>> {
        let Some(bytes) = raw.as_ref() else {
            return Vec::new();
        };
        if bytes.len() < 12 {
            return Vec::new();
        }
        let ndim = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        if ndim <= 0 || bytes.len() < 20 {
            return Vec::new();
        }
        let len = i32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]).max(0) as usize;
        let mut pos = 20usize;
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            if pos + 4 > bytes.len() {
                break;
            }
            let elen = i32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]]);
            pos += 4;
            if elen < 0 {
                out.push(None);
            } else {
                let ulen = elen as usize;
                if pos + ulen > bytes.len() {
                    break;
                }
                out.push(Some(bytes[pos..pos + ulen].to_vec()));
                pos += ulen;
            }
        }
        out
    }

    fn build_data_row(cols: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for col in cols {
            match col {
                None => p.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    p.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    p.extend_from_slice(bytes);
                }
            }
        }
        p
    }

    pub async fn create_mock_server_data_with_state(
        initial_state: MockDbState,
    ) -> (web::Data<Arc<ServerData>>, Arc<AsyncMutex<MockDbState>>) {
        create_mock_server_data_with_state_inner(initial_state, false, false).await
    }

    pub async fn create_offline_mock_server_data_with_state(
        initial_state: MockDbState,
    ) -> (web::Data<Arc<ServerData>>, Arc<AsyncMutex<MockDbState>>) {
        create_mock_server_data_with_state_inner(initial_state, false, true).await
    }

    pub async fn create_mock_rls_server_data_with_state(
        initial_state: MockDbState,
    ) -> (web::Data<Arc<ServerData>>, Arc<AsyncMutex<MockDbState>>) {
        create_mock_server_data_with_state_inner(initial_state, true, false).await
    }

    async fn create_mock_server_data_with_state_inner(
        initial_state: MockDbState,
        rls_enabled: bool,
        offline_tqms: bool,
    ) -> (web::Data<Arc<ServerData>>, Arc<AsyncMutex<MockDbState>>) {
        let db_state = Arc::new(AsyncMutex::new(initial_state));
        let server_state = db_state.clone();
        let (client_io, mut server_io) = tokio::io::duplex(262_144);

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

            let mut statements: HashMap<String, QueryKind> = HashMap::new();
            let mut portals: HashMap<String, (QueryKind, Vec<Option<Vec<u8>>>)> = HashMap::new();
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
                    b'Q' => {
                        let mut pos = 0;
                        let sql = read_cstr(&body, &mut pos).trim().to_ascii_uppercase();
                        let tag_bytes: &[u8] = if sql.starts_with("BEGIN") {
                            b"BEGIN\0"
                        } else if sql.starts_with("COMMIT") {
                            b"COMMIT\0"
                        } else if sql.starts_with("ROLLBACK") {
                            b"ROLLBACK\0"
                        } else {
                            b"SELECT 0\0"
                        };
                        push_pg_msg(&mut resp_buf, b'C', tag_bytes);
                        push_pg_msg(&mut resp_buf, b'Z', &[b'I']);
                        if server_io.write_all(&resp_buf).await.is_err() {
                            break;
                        }
                        let _ = server_io.flush().await;
                        resp_buf.clear();
                    }
                    b'P' => {
                        let mut pos = 0;
                        let stmt_name = read_cstr(&body, &mut pos);
                        let sql = read_cstr(&body, &mut pos);
                        statements.insert(stmt_name, classify_query(&sql));
                        push_pg_msg(&mut resp_buf, b'1', &[]);
                    }
                    b'D' => {
                        if body.first() == Some(&b'S') {
                            let mut pos = 1;
                            let stmt_name = read_cstr(&body, &mut pos);
                            if let Some(kind) = statements.get(&stmt_name) {
                                match kind {
                                    QueryKind::SelectAll(_) => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectById(_) => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[23]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectUserByEmail
                                    | QueryKind::SelectUserConflictCandidates
                                    | QueryKind::SelectSettingConflictCandidates
                                    | QueryKind::SelectVehicleCategoryConflictCandidates
                                    | QueryKind::SelectPermissionByUserId => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[25]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectUserConflictCandidatesBatch
                                    | QueryKind::SelectSettingConflictCandidatesBatch
                                    | QueryKind::SelectVehicleCategoryConflictCandidatesBatch => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[1009]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectBranchConflictCandidatesBatch => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[1009, 1009]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectBranchConflictCandidates
                                    | QueryKind::SelectPermissionByTenantRole
                                    | QueryKind::SelectUserPermissionOverride => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[25, 25]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::Insert(_) => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[3802, 3802, 25]),
                                        );
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("id", 23, 4)]),
                                        );
                                    }
                                    QueryKind::UnnestInsert(_) => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[3807, 3807, 1009, 3807]),
                                        );
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("id", 23, 4)]),
                                        );
                                    }
                                    QueryKind::Update(_) => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[3802, 3802, 25, 23]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::UnnestUpdate(_) => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[1007, 3807, 3807, 1009, 3807]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::Delete(_) => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[23]));
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::SetConfig => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25]),
                                        );
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("set_config", 25, -1),
                                                ("set_config", 25, -1),
                                                ("set_config", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::ReportProjectionNoOp(oids) => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(oids));
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::SelectAllMemberAssignments => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("tenant_slug", 25, -1),
                                                ("vehicle_key", 25, -1),
                                                ("sangh_code", 25, -1),
                                                ("branch_code", 25, -1),
                                                ("seq", 23, 4),
                                                ("member_number", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectAllMemberSequences => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("sangh_code", 25, -1),
                                                ("branch_code", 25, -1),
                                                ("last_seq", 23, 4),
                                            ]),
                                        );
                                    }
                                    QueryKind::SelectMemberAssignment => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[25, 25]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("member_number", 25, -1)]),
                                        );
                                    }
                                    QueryKind::SelectMemberAssignmentByAny => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[25, 1009]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("vehicle_key", 25, -1),
                                                ("member_number", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::RekeyMemberAssignment => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::UpsertMemberSeqRegister => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[25, 25, 23]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("last_seq", 23, 4)]),
                                        );
                                    }
                                    QueryKind::UpsertMemberSeqNext => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[25, 25]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("last_seq", 23, 4)]),
                                        );
                                    }
                                    QueryKind::SelectAllBillReceiptSequences => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("tenant_slug", 25, -1),
                                                ("branch_code", 25, -1),
                                                ("billing_entity_id", 25, -1),
                                                ("fiscal_year", 25, -1),
                                                ("last_seq", 23, 4),
                                            ]),
                                        );
                                    }
                                    QueryKind::UpsertBillReceiptSeqExact
                                    | QueryKind::UpsertBillReceiptSeqNext => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25, 25, 23]),
                                        );
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("last_seq", 23, 4)]),
                                        );
                                    }
                                    QueryKind::InsertMemberAssignment => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25, 25, 23, 25]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::SelectAllVehicleDistinctLinks => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("tenant_slug", 25, -1),
                                                ("pair_hash", 25, -1),
                                                ("source_vehicle_uid", 25, -1),
                                                ("target_tqms_vehicle_id", 25, -1),
                                                ("target_canonical_plate", 25, -1),
                                                ("marked_by", 25, -1),
                                                ("reason", 25, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::UpsertVehicleDistinctLink => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25, 25, 25, 25, 25]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::SelectIdempotencyKey => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25]),
                                        );
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("request_hash", 25, -1),
                                                ("status_code", 23, 4),
                                                ("response_json", 3802, -1),
                                            ]),
                                        );
                                    }
                                    QueryKind::InsertIdempotencyKey => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[25, 25, 25, 25, 23, 3802]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::UpdateVehicleOptimistic => {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b't',
                                            &build_param_desc(&[3802, 3802, 25, 23, 20]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'n', &[]);
                                    }
                                    QueryKind::AuditCount(tags)
                                    | QueryKind::AuditSummary(tags) => {
                                        let oids: Vec<u32> = tags
                                            .iter()
                                            .map(|t| match t {
                                                AuditParamTag::Limit | AuditParamTag::Offset => 20,
                                                _ => 25,
                                            })
                                            .collect();
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&oids));
                                        if matches!(kind, QueryKind::AuditCount(_)) {
                                            push_pg_msg(
                                                &mut resp_buf,
                                                b'T',
                                                &build_row_desc(&[("count", 20, 8)]),
                                            );
                                        } else {
                                            push_pg_msg(
                                                &mut resp_buf,
                                                b'T',
                                                &build_row_desc(&[
                                                    ("cat", 25, -1),
                                                    ("act", 25, -1),
                                                    ("out", 25, -1),
                                                    ("res", 25, -1),
                                                    ("max_ts", 25, -1),
                                                    ("cnt", 20, 8),
                                                ]),
                                            );
                                        }
                                    }
                                    QueryKind::AuditCountAndLatest => {
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&[]));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[("cnt", 20, 8), ("max_ts", 25, -1)]),
                                        );
                                    }
                                    QueryKind::AuditTodayAndActors(tags) => {
                                        let mut oids: Vec<u32> = tags.iter().map(|_| 25).collect();
                                        oids.push(25);
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&oids));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("today_events", 20, 8),
                                                ("unique_actors", 20, 8),
                                            ]),
                                        );
                                    }
                                    QueryKind::AuditPage { tags, .. } => {
                                        let oids: Vec<u32> = tags
                                            .iter()
                                            .map(|t| match t {
                                                AuditParamTag::Limit | AuditParamTag::Offset => 20,
                                                _ => 25,
                                            })
                                            .collect();
                                        push_pg_msg(&mut resp_buf, b't', &build_param_desc(&oids));
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'T',
                                            &build_row_desc(&[
                                                ("id", 23, 4),
                                                ("inner_content", 3802, -1),
                                                ("external_content", 3802, -1),
                                                ("sangh_branch", 25, -1),
                                            ]),
                                        );
                                    }
                                }
                            }
                        }
                    }
                    b'B' => {
                        let mut pos = 0;
                        let portal_name = read_cstr(&body, &mut pos);
                        let stmt_name = read_cstr(&body, &mut pos);
                        let fmt_count = read_i16(&body, &mut pos) as usize;
                        for _ in 0..fmt_count {
                            let _ = read_i16(&body, &mut pos);
                        }
                        let param_count = read_i16(&body, &mut pos) as usize;
                        let mut params = Vec::with_capacity(param_count);
                        for _ in 0..param_count {
                            let plen = read_i32(&body, &mut pos);
                            if plen < 0 {
                                params.push(None);
                            } else {
                                let len = plen as usize;
                                params.push(Some(body[pos..pos + len].to_vec()));
                                pos += len;
                            }
                        }
                        if let Some(kind) = statements.get(&stmt_name).cloned() {
                            portals.insert(portal_name, (kind, params));
                        }
                        push_pg_msg(&mut resp_buf, b'2', &[]);
                    }
                    b'E' => {
                        let mut pos = 0;
                        let portal_name = read_cstr(&body, &mut pos);
                        if let Some((kind, params)) = portals.get(&portal_name).cloned() {
                            let mut st = server_state.lock().await;
                            match kind {
                                QueryKind::SelectAll(table) => {
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get(&table)
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| st.row_visible_under_mock_rls(r))
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectById(table) => {
                                    let target_id = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(-1);
                                    let found = st
                                        .tables
                                        .get(&table)
                                        .and_then(|rows| rows.iter().find(|r| r.id == Some(target_id)))
                                        .filter(|r| st.row_visible_under_mock_rls(r))
                                        .cloned();
                                    if let Some(r) = found {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::SelectUserByEmail => {
                                    let target_email = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_lowercase())
                                        .unwrap_or_default();
                                    let found = st
                                        .tables
                                        .get("userresource")
                                        .and_then(|rows| {
                                            rows.iter().find(|r| {
                                                st.row_visible_under_mock_rls(r)
                                                    && r.inner_content.as_ref().is_some_and(|c| {
                                                        c.get("email")
                                                            .and_then(Value::as_str)
                                                            .is_some_and(|e| e.trim().to_lowercase() == target_email)
                                                    })
                                            })
                                        })
                                        .cloned();
                                    if let Some(r) = found {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::SelectUserConflictCandidates => {
                                    let target_email = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_lowercase())
                                        .unwrap_or_default();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("userresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    narayani_core::extract_user_email(c)
                                                        .is_some_and(|e| e.eq_ignore_ascii_case(&target_email))
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectUserConflictCandidatesBatch => {
                                    let emails: Vec<String> = decode_pg_array_elems(params.first().unwrap_or(&None))
                                        .into_iter()
                                        .flatten()
                                        .map(|b| String::from_utf8_lossy(&b).trim().to_ascii_lowercase())
                                        .collect();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("userresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    narayani_core::extract_user_email(c)
                                                        .is_some_and(|e| emails.iter().any(|te| e.eq_ignore_ascii_case(te)))
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectBranchConflictCandidatesBatch => {
                                    let codes: Vec<String> = decode_pg_array_elems(params.first().unwrap_or(&None))
                                        .into_iter()
                                        .flatten()
                                        .map(|b| String::from_utf8_lossy(&b).trim().to_ascii_lowercase())
                                        .collect();
                                    let names: Vec<String> = decode_pg_array_elems(params.get(1).unwrap_or(&None))
                                        .into_iter()
                                        .flatten()
                                        .map(|b| String::from_utf8_lossy(&b).trim().to_ascii_lowercase())
                                        .collect();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("branchresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    let code_match = narayani_core::extract_branch_code(c)
                                                        .is_some_and(|bc| {
                                                            let t = bc.trim();
                                                            codes.iter().any(|tc| t.eq_ignore_ascii_case(tc))
                                                        });
                                                    let name_match = narayani_core::extract_branch_name(c)
                                                        .is_some_and(|bn| {
                                                            let t = bn.trim();
                                                            names.iter().any(|tn| t.eq_ignore_ascii_case(tn))
                                                        });
                                                    code_match || name_match
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectVehicleCategoryConflictCandidatesBatch => {
                                    let names: Vec<String> = decode_pg_array_elems(params.first().unwrap_or(&None))
                                        .into_iter()
                                        .flatten()
                                        .map(|b| String::from_utf8_lossy(&b).trim().to_lowercase())
                                        .collect();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("vehiclecategoryresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    narayani_core::extract_vehicle_category_name(c)
                                                        .is_some_and(|nm| {
                                                            let low = nm.trim().to_lowercase();
                                                            names.iter().any(|tn| tn == &low)
                                                        })
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectVehicleCategoryConflictCandidates => {
                                    let target_name = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_lowercase())
                                        .unwrap_or_default();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("vehiclecategoryresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    narayani_core::extract_vehicle_category_name(c)
                                                        .is_some_and(|nm| {
                                                            nm.trim().to_lowercase() == target_name
                                                        })
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectSettingConflictCandidatesBatch => {
                                    let codes: Vec<String> = decode_pg_array_elems(params.first().unwrap_or(&None))
                                        .into_iter()
                                        .flatten()
                                        .map(|b| String::from_utf8_lossy(&b).trim().to_ascii_lowercase())
                                        .collect();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("settingresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    narayani_core::extract_setting_sangh_code(c)
                                                        .is_some_and(|sc| {
                                                            let t = sc.trim();
                                                            codes.iter().any(|tc| t.eq_ignore_ascii_case(tc))
                                                        })
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectBranchConflictCandidates => {
                                    let target_code = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_lowercase())
                                        .unwrap_or_default();
                                    let target_name = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_lowercase())
                                        .unwrap_or_default();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("branchresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    let code_match = !target_code.is_empty()
                                                        && narayani_core::extract_branch_code(c)
                                                            .is_some_and(|bc| {
                                                                bc.trim().eq_ignore_ascii_case(&target_code)
                                                            });
                                                    let name_match = !target_name.is_empty()
                                                        && narayani_core::extract_branch_name(c)
                                                            .is_some_and(|bn| {
                                                                bn.trim().eq_ignore_ascii_case(&target_name)
                                                            });
                                                    code_match || name_match
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectSettingConflictCandidates => {
                                    let target_code = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_lowercase())
                                        .unwrap_or_default();
                                    let rows: Vec<DatabaseResource> = st
                                        .tables
                                        .get("settingresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            st.row_visible_under_mock_rls(r)
                                                && r.inner_content.as_ref().is_some_and(|c| {
                                                    narayani_core::extract_setting_sangh_code(c)
                                                        .is_some_and(|sc| {
                                                            sc.trim().eq_ignore_ascii_case(&target_code)
                                                        })
                                                })
                                        })
                                        .cloned()
                                        .collect();
                                    let count = rows.len();
                                    for r in rows {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectPermissionByUserId => {
                                    let target_uid: Option<i32> = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .and_then(|b| String::from_utf8_lossy(b).trim().parse::<i32>().ok());
                                    let found = st
                                        .tables
                                        .get("permissionresource")
                                        .and_then(|rows| {
                                            rows.iter().find(|r| {
                                                let Some(inner) = r.inner_content.as_ref() else {
                                                    return false;
                                                };
                                                st.row_visible_under_mock_rls(r)
                                                    && !narayani_auth::is_user_permission_override_payload(inner)
                                                    && !narayani_auth::is_role_permission_payload(inner)
                                                    && target_uid.is_some()
                                                    && extract_permission_user_id(inner) == target_uid
                                            })
                                        })
                                        .cloned();
                                    if let Some(r) = found {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::SelectUserPermissionOverride => {
                                    let target_tenant = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_ascii_lowercase())
                                        .unwrap_or_default();
                                    let target_uid: Option<i32> = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .and_then(|b| String::from_utf8_lossy(b).trim().parse::<i32>().ok());
                                    let found = st
                                        .tables
                                        .get("permissionresource")
                                        .and_then(|rows| {
                                            rows.iter().find(|r| {
                                                if !st.row_visible_under_mock_rls(r) {
                                                    return false;
                                                }
                                                let Some(inner) = r.inner_content.as_ref() else {
                                                    return false;
                                                };
                                                if !narayani_auth::is_user_permission_override_payload(inner) {
                                                    return false;
                                                }
                                                let tid = inner
                                                    .get("tenantId")
                                                    .or_else(|| inner.get("tenant_id"))
                                                    .and_then(Value::as_str)
                                                    .map(narayani_auth::normalize_tenant_id)
                                                    .unwrap_or_default();
                                                let uid = extract_permission_user_id(inner);
                                                tid == target_tenant && target_uid.is_some() && uid == target_uid
                                            })
                                        })
                                        .cloned();
                                    if let Some(r) = found {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::SelectPermissionByTenantRole => {
                                    let target_tenant = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_ascii_lowercase())
                                        .unwrap_or_default();
                                    let target_role = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).trim().to_ascii_lowercase())
                                        .unwrap_or_default();
                                    let found = st
                                        .tables
                                        .get("permissionresource")
                                        .and_then(|rows| {
                                            rows.iter().find(|r| {
                                                if !st.row_visible_under_mock_rls(r) {
                                                    return false;
                                                }
                                                let Some(inner) = r.inner_content.as_ref() else {
                                                    return false;
                                                };
                                                if !narayani_auth::is_role_permission_payload(inner) {
                                                    return false;
                                                }
                                                let tid = inner
                                                    .get("tenantId")
                                                    .or_else(|| inner.get("tenant_id"))
                                                    .and_then(Value::as_str)
                                                    .map(narayani_auth::normalize_tenant_id)
                                                    .unwrap_or_default();
                                                let role = inner
                                                    .get("role")
                                                    .and_then(Value::as_str)
                                                    .map(|s| s.trim().to_ascii_lowercase())
                                                    .unwrap_or_default();
                                                tid == target_tenant && role == target_role
                                            })
                                        })
                                        .cloned();
                                    if let Some(r) = found {
                                        let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                        let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                        let ext_bytes = encode_jsonb_opt(&r.external_content);
                                        let branch_bytes =
                                            r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(id_bytes),
                                                inner_bytes,
                                                ext_bytes,
                                                branch_bytes,
                                            ]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::Insert(table) => {
                                    let inner = decode_jsonb_opt(params.first().unwrap_or(&None));
                                    let ext = decode_jsonb_opt(params.get(1).unwrap_or(&None));
                                    let sangh_branch = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .filter(|s| !s.trim().is_empty());
                                    let rname = ResourceName::from_str_case_insensitive(&table);
                                    let id = st.seed(
                                        rname.unwrap_or(ResourceName::PermissionResource),
                                        DatabaseResource {
                                            id: None,
                                            resource_name: rname,
                                            inner_content: inner,
                                            external_content: ext,
                                            sangh_branch,
                                        },
                                    );
                                    st.single_insert_rows += 1;
                                    *st.single_insert_rows_by_table
                                        .entry(table.clone())
                                        .or_insert(0) += 1;
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[Some(id.to_be_bytes().to_vec())]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::UnnestInsert(table) => {
                                    let inners = decode_pg_array_elems(params.first().unwrap_or(&None));
                                    let exts = decode_pg_array_elems(params.get(1).unwrap_or(&None));
                                    let branches = decode_pg_array_elems(params.get(2).unwrap_or(&None));
                                    let rname = ResourceName::from_str_case_insensitive(&table);
                                    let n = inners.len();
                                    st.unnest_insert_batches += 1;
                                    st.unnest_insert_rows += n;
                                    *st.unnest_insert_batches_by_table
                                        .entry(table.clone())
                                        .or_insert(0) += 1;
                                    *st.unnest_insert_rows_by_table
                                        .entry(table.clone())
                                        .or_insert(0) += n;
                                    for i in 0..n {
                                        let inner = decode_jsonb_opt(inners.get(i).unwrap_or(&None));
                                        let ext = decode_jsonb_opt(exts.get(i).unwrap_or(&None));
                                        let sangh_branch = branches
                                            .get(i)
                                            .and_then(|p| p.as_ref())
                                            .map(|b| String::from_utf8_lossy(b).to_string())
                                            .filter(|s| !s.trim().is_empty());
                                        let id = st.seed(
                                            rname.unwrap_or(ResourceName::PermissionResource),
                                            DatabaseResource {
                                                id: None,
                                                resource_name: rname,
                                                inner_content: inner,
                                                external_content: ext,
                                                sangh_branch,
                                            },
                                        );
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[Some(id.to_be_bytes().to_vec())]),
                                        );
                                    }
                                    let tag_str = format!("INSERT 0 {n}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::Update(table) => {
                                    let inner = decode_jsonb_opt(params.first().unwrap_or(&None));
                                    let ext = decode_jsonb_opt(params.get(1).unwrap_or(&None));
                                    let sangh_branch = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .filter(|s| !s.trim().is_empty());
                                    let target_id = params
                                        .get(3)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(-1);
                                    let mut updated = 0;
                                    let rls_active = st.rls_filter_active;
                                    let is_sa =
                                        st.current_rls_is_super_admin.as_deref() == Some("true");
                                    let allowed_branch = st
                                        .current_rls_sangh_branch
                                        .clone()
                                        .unwrap_or_default();
                                    if let Some(rows) = st.tables.get_mut(&table) {
                                        if let Some(row) = rows.iter_mut().find(|r| r.id == Some(target_id)) {
                                            let visible = if !rls_active || is_sa {
                                                true
                                            } else {
                                                narayani_core::extract_sangh_branch_from_resource(row)
                                                    .as_deref()
                                                    .is_some_and(|b| {
                                                        narayani_core::sangh_branch_list_matches(
                                                            &allowed_branch,
                                                            b,
                                                        )
                                                    })
                                            };
                                            if visible {
                                                row.inner_content = inner;
                                                row.external_content = ext;
                                                if sangh_branch.is_some() {
                                                    row.sangh_branch = sangh_branch;
                                                }
                                                updated = 1;
                                            }
                                        }
                                    }
                                    let tag_str = format!("UPDATE {updated}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::UnnestUpdate(table) => {
                                    let ids = decode_pg_array_elems(params.first().unwrap_or(&None));
                                    let inners = decode_pg_array_elems(params.get(1).unwrap_or(&None));
                                    let exts = decode_pg_array_elems(params.get(2).unwrap_or(&None));
                                    let branches = decode_pg_array_elems(params.get(3).unwrap_or(&None));
                                    let mut updated = 0usize;
                                    if let Some(rows) = st.tables.get_mut(&table) {
                                        for i in 0..ids.len() {
                                            let target_id = ids
                                                .get(i)
                                                .and_then(|p| p.as_ref())
                                                .filter(|b| b.len() >= 4)
                                                .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                                .unwrap_or(-1);
                                            let inner = decode_jsonb_opt(inners.get(i).unwrap_or(&None));
                                            let ext = decode_jsonb_opt(exts.get(i).unwrap_or(&None));
                                            let sangh_branch = branches
                                                .get(i)
                                                .and_then(|p| p.as_ref())
                                                .map(|b| String::from_utf8_lossy(b).to_string())
                                                .filter(|s| !s.trim().is_empty());
                                            if let Some(row) = rows.iter_mut().find(|r| r.id == Some(target_id)) {
                                                row.inner_content = inner;
                                                row.external_content = ext;
                                                if sangh_branch.is_some() {
                                                    row.sangh_branch = sangh_branch;
                                                }
                                                updated += 1;
                                            }
                                        }
                                    }
                                    let tag_str = format!("UPDATE {updated}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::Delete(table) => {
                                    let target_id = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(-1);
                                    let mut deleted = 0;
                                    let rls_active = st.rls_filter_active;
                                    let is_sa =
                                        st.current_rls_is_super_admin.as_deref() == Some("true");
                                    let allowed_branch = st
                                        .current_rls_sangh_branch
                                        .clone()
                                        .unwrap_or_default();
                                    if let Some(rows) = st.tables.get_mut(&table) {
                                        let before = rows.len();
                                        rows.retain(|r| {
                                            if r.id != Some(target_id) {
                                                return true;
                                            }
                                            if !rls_active || is_sa {
                                                return false;
                                            }
                                            let row_b = narayani_core::extract_sangh_branch_from_resource(r);
                                            let vis = row_b.as_deref().is_some_and(|b| {
                                                narayani_core::sangh_branch_list_matches(&allowed_branch, b)
                                            });
                                            !vis
                                        });
                                        deleted = before.saturating_sub(rows.len());
                                    }
                                    let tag_str = format!("DELETE {deleted}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SetConfig => {
                                    let sa_flag = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let branch_val = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let slugs_val = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    st.rls_filter_active = true;
                                    st.current_rls_is_super_admin = Some(sa_flag.clone());
                                    st.current_rls_sangh_branch = Some(branch_val.clone());
                                    st.rls_history.push((sa_flag.clone(), branch_val.clone()));
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[
                                            Some(sa_flag.into_bytes()),
                                            Some(branch_val.into_bytes()),
                                            Some(slugs_val.into_bytes()),
                                        ]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                }
                                QueryKind::ReportProjectionNoOp(_) => {
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::SelectAllMemberAssignments => {
                                    let count = st.member_number_assignments.len();
                                    for ((t_slug, v_key), (s_code, b_code, seq, m_num)) in
                                        &st.member_number_assignments
                                    {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(t_slug.as_bytes().to_vec()),
                                                Some(v_key.as_bytes().to_vec()),
                                                Some(s_code.as_bytes().to_vec()),
                                                Some(b_code.as_bytes().to_vec()),
                                                Some(seq.to_be_bytes().to_vec()),
                                                Some(m_num.as_bytes().to_vec()),
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectAllMemberSequences => {
                                    let count = st.member_number_sequences.len();
                                    for ((s_code, b_code), last_seq) in &st.member_number_sequences
                                    {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(s_code.as_bytes().to_vec()),
                                                Some(b_code.as_bytes().to_vec()),
                                                Some(last_seq.to_be_bytes().to_vec()),
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectMemberAssignmentByAny => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let keys = decode_pg_array_elems(params.get(1).unwrap_or(&None));
                                    let mut found: Option<(String, String)> = None;
                                    for k_opt in keys {
                                        let Some(k_bytes) = k_opt else {
                                            continue;
                                        };
                                        let v_key = String::from_utf8_lossy(&k_bytes).to_string();
                                        if let Some((_, _, _, m_num)) =
                                            st.member_number_assignments.get(&(t_slug.clone(), v_key.clone()))
                                        {
                                            found = Some((v_key, m_num.clone()));
                                            break;
                                        }
                                    }
                                    if let Some((v_key, m_num)) = found {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(v_key.as_bytes().to_vec()),
                                                Some(m_num.as_bytes().to_vec()),
                                            ]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::RekeyMemberAssignment => {
                                    let new_key = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let t_slug = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let old_key = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let updated = if !new_key.is_empty()
                                        && !st
                                            .member_number_assignments
                                            .contains_key(&(t_slug.clone(), new_key.clone()))
                                    {
                                        if let Some(entry) = st
                                            .member_number_assignments
                                            .remove(&(t_slug.clone(), old_key))
                                        {
                                            st.member_number_assignments
                                                .insert((t_slug, new_key), entry);
                                            1
                                        } else {
                                            0
                                        }
                                    } else {
                                        0
                                    };
                                    let tag_str = format!("UPDATE {updated}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::SelectMemberAssignment => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let v_key = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    if let Some((_, _, _, m_num)) =
                                        st.member_number_assignments.get(&(t_slug, v_key))
                                    {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[Some(m_num.as_bytes().to_vec())]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else {
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 0\0");
                                    }
                                }
                                QueryKind::UpsertMemberSeqRegister => {
                                    let s_code = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let b_code = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let seq = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(0);
                                    let entry = st
                                        .member_number_sequences
                                        .entry((s_code, b_code))
                                        .or_insert(0);
                                    if seq > *entry {
                                        *entry = seq;
                                    }
                                    let val = *entry;
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[Some(val.to_be_bytes().to_vec())]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::UpsertMemberSeqNext => {
                                    let s_code = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let b_code = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let entry = st
                                        .member_number_sequences
                                        .entry((s_code, b_code))
                                        .or_insert(0);
                                    *entry += 1;
                                    let val = *entry;
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[Some(val.to_be_bytes().to_vec())]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::SelectAllBillReceiptSequences => {
                                    let count = st.bill_receipt_sequences.len();
                                    for ((t_slug, b_code, e_key, fy_key), last_seq) in
                                        &st.bill_receipt_sequences
                                    {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(t_slug.as_bytes().to_vec()),
                                                Some(b_code.as_bytes().to_vec()),
                                                Some(e_key.as_bytes().to_vec()),
                                                Some(fy_key.as_bytes().to_vec()),
                                                Some(last_seq.to_be_bytes().to_vec()),
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::UpsertBillReceiptSeqExact => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let b_code = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let e_key = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let fy_key = params
                                        .get(3)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let seq = params
                                        .get(4)
                                        .and_then(|p| p.as_ref())
                                        .filter(|b| b.len() >= 4)
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(0)
                                        .max(0);
                                    let entry = st
                                        .bill_receipt_sequences
                                        .entry((t_slug, b_code, e_key, fy_key))
                                        .or_insert(0);
                                    if seq > *entry {
                                        *entry = seq;
                                    }
                                    let val = *entry;
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[Some(val.to_be_bytes().to_vec())]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::UpsertBillReceiptSeqNext => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let b_code = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let e_key = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let fy_key = params
                                        .get(3)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let floor = params
                                        .get(4)
                                        .and_then(|p| p.as_ref())
                                        .filter(|b| b.len() >= 4)
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(0)
                                        .max(0);
                                    let entry = st
                                        .bill_receipt_sequences
                                        .entry((t_slug, b_code, e_key, fy_key))
                                        .or_insert(0);
                                    let next = (*entry).max(floor) + 1;
                                    *entry = next;
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[Some(next.to_be_bytes().to_vec())]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::InsertMemberAssignment => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let v_key = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let s_code = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let b_code = params
                                        .get(3)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let seq = params
                                        .get(4)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(0);
                                    let m_num = params
                                        .get(5)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    st.member_number_assignments
                                        .entry((t_slug, v_key))
                                        .or_insert((s_code, b_code, seq, m_num));
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::SelectAllVehicleDistinctLinks => {
                                    let count = st.vehicle_distinct_links.len();
                                    for ((t_slug, p_hash), (src_uid, tgt_vid, tgt_plate, by, reason)) in
                                        &st.vehicle_distinct_links
                                    {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(t_slug.as_bytes().to_vec()),
                                                Some(p_hash.as_bytes().to_vec()),
                                                Some(src_uid.as_bytes().to_vec()),
                                                tgt_vid.as_ref().map(|s| s.as_bytes().to_vec()),
                                                tgt_plate.as_ref().map(|s| s.as_bytes().to_vec()),
                                                by.as_ref().map(|s| s.as_bytes().to_vec()),
                                                reason.as_ref().map(|s| s.as_bytes().to_vec()),
                                            ]),
                                        );
                                    }
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::UpsertVehicleDistinctLink => {
                                    let p_str = |idx: usize| -> Option<String> {
                                        params
                                            .get(idx)
                                            .and_then(|p| p.as_ref())
                                            .map(|b| String::from_utf8_lossy(b).to_string())
                                    };
                                    let t_slug = p_str(0).unwrap_or_default();
                                    let p_hash = p_str(1).unwrap_or_default();
                                    let src_uid = p_str(2).unwrap_or_default();
                                    let tgt_vid = p_str(3);
                                    let tgt_plate = p_str(4);
                                    let by = p_str(5);
                                    let reason = p_str(6);
                                    st.vehicle_distinct_links.insert(
                                        (t_slug, p_hash),
                                        (src_uid, tgt_vid, tgt_plate, by, reason),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::SelectIdempotencyKey => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let ep = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let key = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let count = if let Some((req_hash, code, resp_json)) =
                                        st.idempotency_keys.get(&(t_slug, ep, key)).cloned()
                                    {
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[
                                                Some(req_hash.into_bytes()),
                                                Some(code.to_be_bytes().to_vec()),
                                                encode_jsonb_opt(&Some(resp_json)),
                                            ]),
                                        );
                                        1
                                    } else {
                                        0
                                    };
                                    let tag_str = format!("SELECT {count}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::InsertIdempotencyKey => {
                                    let t_slug = params
                                        .first()
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let ep = params
                                        .get(1)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let key = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let req_hash = params
                                        .get(3)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let code = params
                                        .get(4)
                                        .and_then(|p| p.as_ref())
                                        .filter(|b| b.len() >= 4)
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(200);
                                    let resp_json = decode_jsonb_opt(params.get(5).unwrap_or(&None))
                                        .unwrap_or(Value::Null);
                                    st.idempotency_keys
                                        .entry((t_slug, ep, key))
                                        .or_insert((req_hash, code, resp_json));
                                    push_pg_msg(&mut resp_buf, b'C', b"INSERT 0 1\0");
                                }
                                QueryKind::UpdateVehicleOptimistic => {
                                    let inner = decode_jsonb_opt(params.first().unwrap_or(&None));
                                    let ext = decode_jsonb_opt(params.get(1).unwrap_or(&None));
                                    let sangh_branch = params
                                        .get(2)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .filter(|s| !s.trim().is_empty());
                                    let target_id = params
                                        .get(3)
                                        .and_then(|p| p.as_ref())
                                        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                        .unwrap_or(-1);
                                    let expected_ver = params
                                        .get(4)
                                        .and_then(|p| p.as_ref())
                                        .filter(|b| b.len() >= 8)
                                        .map(|b| {
                                            i64::from_be_bytes([
                                                b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                                            ])
                                        })
                                        .unwrap_or(1);
                                    let mut updated = 0;
                                    let rls_active = st.rls_filter_active;
                                    let is_sa =
                                        st.current_rls_is_super_admin.as_deref() == Some("true");
                                    let allowed_branch = st
                                        .current_rls_sangh_branch
                                        .clone()
                                        .unwrap_or_default();
                                    if let Some(rows) = st.tables.get_mut("vehicleresource") {
                                        if let Some(row) = rows.iter_mut().find(|r| r.id == Some(target_id))
                                        {
                                            let visible = if !rls_active || is_sa {
                                                true
                                            } else {
                                                narayani_core::extract_sangh_branch_from_resource(row)
                                                    .as_deref()
                                                    .is_some_and(|b| {
                                                        narayani_core::sangh_branch_list_matches(
                                                            &allowed_branch,
                                                            b,
                                                        )
                                                    })
                                            };
                                            let cur_ver = row
                                                .inner_content
                                                .as_ref()
                                                .and_then(|v| v.get("version"))
                                                .and_then(Value::as_i64)
                                                .unwrap_or(1);
                                            if visible && cur_ver == expected_ver {
                                                row.inner_content = inner;
                                                row.external_content = ext;
                                                if sangh_branch.is_some() {
                                                    row.sangh_branch = sangh_branch;
                                                }
                                                updated = 1;
                                            }
                                        }
                                    }
                                    let tag_str = format!("UPDATE {updated}\0");
                                    push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                }
                                QueryKind::AuditCountAndLatest => {
                                    let rows = st.tables.get("audittrailresource").map(|v| v.as_slice()).unwrap_or(&[]);
                                    let mut cnt: i64 = 0;
                                    let mut max_ts: Option<String> = None;
                                    for r in rows {
                                        let Some(inner) = r.inner_content.as_ref().filter(|v| !v.is_null()) else {
                                            continue;
                                        };
                                        cnt += 1;
                                        if let Some(ts) = inner.get("timestamp").and_then(Value::as_str) {
                                            if max_ts.as_deref().is_none_or(|m| ts > m) {
                                                max_ts = Some(ts.to_string());
                                            }
                                        }
                                    }
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[
                                            Some(cnt.to_be_bytes().to_vec()),
                                            max_ts.map(|s| s.into_bytes()),
                                        ]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                }
                                QueryKind::AuditTodayAndActors(ref tags) => {
                                    let mut branch_q: Option<String> = None;
                                    let mut from_q: Option<String> = None;
                                    let mut to_q: Option<String> = None;
                                    for (idx, tag) in tags.iter().enumerate() {
                                        let Some(Some(raw)) = params.get(idx) else {
                                            continue;
                                        };
                                        let s = String::from_utf8_lossy(raw).to_string();
                                        match tag {
                                            AuditParamTag::Branch => branch_q = Some(s.to_ascii_lowercase()),
                                            AuditParamTag::From => from_q = Some(s),
                                            AuditParamTag::To => to_q = Some(s),
                                            _ => {}
                                        }
                                    }
                                    let since_iso = params
                                        .get(tags.len())
                                        .and_then(|p| p.as_ref())
                                        .map(|b| String::from_utf8_lossy(b).to_string())
                                        .unwrap_or_default();
                                    let rows = st
                                        .tables
                                        .get("audittrailresource")
                                        .map(|v| v.as_slice())
                                        .unwrap_or(&[]);
                                    let mut today_events: i64 = 0;
                                    let mut actors: std::collections::HashSet<String> =
                                        std::collections::HashSet::new();
                                    for r in rows {
                                        let Some(inner) = r.inner_content.as_ref().filter(|v| !v.is_null()) else {
                                            continue;
                                        };
                                        if let Some(ref br) = branch_q {
                                            if !inner
                                                .get("actor")
                                                .and_then(|a| a.get("branch"))
                                                .and_then(Value::as_str)
                                                .is_some_and(|s| s.eq_ignore_ascii_case(br))
                                            {
                                                continue;
                                            }
                                        }
                                        let ts = inner.get("timestamp").and_then(Value::as_str).unwrap_or("");
                                        if let Some(ref fq) = from_q {
                                            if ts < fq.as_str() {
                                                continue;
                                            }
                                        }
                                        if let Some(ref tq) = to_q {
                                            if ts > tq.as_str() {
                                                continue;
                                            }
                                        }
                                        if ts >= since_iso.as_str() {
                                            today_events += 1;
                                        }
                                        if let Some(actor_obj) = inner.get("actor") {
                                            let email = actor_obj
                                                .get("email")
                                                .and_then(Value::as_str)
                                                .map(str::trim)
                                                .filter(|s| !s.is_empty());
                                            if let Some(em) = email {
                                                actors.insert(em.to_ascii_lowercase());
                                            } else if let Some(uid) = actor_obj
                                                .get("userId")
                                                .and_then(|v| narayani_core::extract_string_or_int(Some(v)))
                                            {
                                                if !uid.is_empty() {
                                                    actors.insert(format!(
                                                        "user:{}",
                                                        uid.to_ascii_lowercase()
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                    let unique_actors = actors.len() as i64;
                                    push_pg_msg(
                                        &mut resp_buf,
                                        b'D',
                                        &build_data_row(&[
                                            Some(today_events.to_be_bytes().to_vec()),
                                            Some(unique_actors.to_be_bytes().to_vec()),
                                        ]),
                                    );
                                    push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                }
                                QueryKind::AuditCount(ref tags)
                                | QueryKind::AuditPage { ref tags, .. }
                                | QueryKind::AuditSummary(ref tags) => {
                                    let ascending = matches!(kind, QueryKind::AuditPage { ascending: true, .. });
                                    let is_count = matches!(kind, QueryKind::AuditCount(_));
                                    let is_summary = matches!(kind, QueryKind::AuditSummary(_));

                                    let mut cat: Option<String> = None;
                                    let mut act: Option<String> = None;
                                    let mut out: Option<String> = None;
                                    let mut res_q: Option<String> = None;
                                    let mut rid_q: Option<String> = None;
                                    let mut actor_email: Option<String> = None;
                                    let mut actor_uid: Option<String> = None;
                                    let mut role_q: Option<String> = None;
                                    let mut branch_q: Option<String> = None;
                                    let mut from_q: Option<String> = None;
                                    let mut to_q: Option<String> = None;
                                    let mut search_q: Option<String> = None;
                                    let mut limit_val: usize = 100;
                                    let mut offset_val: usize = 0;

                                    for (idx, tag) in tags.iter().enumerate() {
                                        let Some(Some(raw)) = params.get(idx) else {
                                            continue;
                                        };
                                        match tag {
                                            AuditParamTag::Limit => {
                                                if raw.len() >= 8 {
                                                    limit_val = i64::from_be_bytes(raw[..8].try_into().unwrap_or([0; 8])).max(0) as usize;
                                                }
                                            }
                                            AuditParamTag::Offset => {
                                                if raw.len() >= 8 {
                                                    offset_val = i64::from_be_bytes(raw[..8].try_into().unwrap_or([0; 8])).max(0) as usize;
                                                }
                                            }
                                            _ => {
                                                let s = String::from_utf8_lossy(raw).to_string();
                                                match tag {
                                                    AuditParamTag::Category => cat = Some(s),
                                                    AuditParamTag::Action => act = Some(s),
                                                    AuditParamTag::Outcome => out = Some(s),
                                                    AuditParamTag::Resource => res_q = Some(s.to_ascii_lowercase()),
                                                    AuditParamTag::ResourceId => rid_q = Some(s),
                                                    AuditParamTag::ActorEmail => actor_email = Some(s.to_ascii_lowercase()),
                                                    AuditParamTag::ActorUid => actor_uid = Some(s),
                                                    AuditParamTag::Role => role_q = Some(s.to_ascii_lowercase()),
                                                    AuditParamTag::Branch => branch_q = Some(s.to_ascii_lowercase()),
                                                    AuditParamTag::From => from_q = Some(s),
                                                    AuditParamTag::To => to_q = Some(s),
                                                    AuditParamTag::Search => {
                                                        let trimmed = s.strip_prefix('%').unwrap_or(&s);
                                                        let trimmed = trimmed.strip_suffix('%').unwrap_or(trimmed);
                                                        let unesc = trimmed
                                                            .replace("\\%", "%")
                                                            .replace("\\_", "_")
                                                            .replace("\\\\", "\\")
                                                            .to_ascii_lowercase();
                                                        search_q = Some(unesc);
                                                    }
                                                    AuditParamTag::Limit | AuditParamTag::Offset => {}
                                                }
                                            }
                                        }
                                    }

                                    let mut matching: Vec<&DatabaseResource> = st
                                        .tables
                                        .get("audittrailresource")
                                        .into_iter()
                                        .flat_map(|v| v.iter())
                                        .filter(|r| {
                                            let Some(inner) = r.inner_content.as_ref().filter(|v| !v.is_null()) else {
                                                return false;
                                            };
                                            if let Some(ref c) = cat {
                                                if inner.get("category").and_then(Value::as_str) != Some(c.as_str()) {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref a) = act {
                                                if inner.get("action").and_then(Value::as_str) != Some(a.as_str()) {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref o) = out {
                                                if inner.get("outcome").and_then(Value::as_str) != Some(o.as_str()) {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref rq) = res_q {
                                                if inner.get("resourceName").and_then(Value::as_str).map(|x| x.to_ascii_lowercase()).as_deref() != Some(rq.as_str()) {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref rid) = rid_q {
                                                if inner.get("resourceId").and_then(Value::as_str) != Some(rid.as_str()) {
                                                    return false;
                                                }
                                            }
                                            if actor_email.is_some() || actor_uid.is_some() {
                                                let em_ok = actor_email.as_ref().is_some_and(|e| {
                                                    inner.get("actor").and_then(|a| a.get("email")).and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case(e))
                                                });
                                                let uid_ok = actor_uid.as_ref().is_some_and(|u| {
                                                    inner.get("actor").and_then(|a| a.get("userId")).and_then(|x| narayani_core::extract_string_or_int(Some(x))).as_deref() == Some(u.as_str())
                                                });
                                                if !em_ok && !uid_ok {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref rl) = role_q {
                                                if !inner.get("actor").and_then(|a| a.get("role")).and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case(rl)) {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref br) = branch_q {
                                                if !inner.get("actor").and_then(|a| a.get("branch")).and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case(br)) {
                                                    return false;
                                                }
                                            }
                                            let ts = inner.get("timestamp").and_then(Value::as_str).unwrap_or("");
                                            if let Some(ref fq) = from_q {
                                                if ts < fq.as_str() {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref tq) = to_q {
                                                if ts > tq.as_str() {
                                                    return false;
                                                }
                                            }
                                            if let Some(ref needle) = search_q {
                                                let mut hit = false;
                                                for s_opt in [
                                                    inner.get("auditId").and_then(Value::as_str),
                                                    inner.get("summary").and_then(Value::as_str),
                                                    inner.get("resourceName").and_then(Value::as_str),
                                                    inner.get("resourceId").and_then(Value::as_str),
                                                    inner.get("actor").and_then(|a| a.get("email")).and_then(Value::as_str),
                                                    inner.get("actor").and_then(|a| a.get("branch")).and_then(Value::as_str),
                                                    inner.get("request").and_then(|a| a.get("requestId")).and_then(Value::as_str),
                                                    inner.get("request").and_then(|a| a.get("path")).and_then(Value::as_str),
                                                ] {
                                                    if s_opt.is_some_and(|x| x.to_ascii_lowercase().contains(needle)) {
                                                        hit = true;
                                                        break;
                                                    }
                                                }
                                                if !hit {
                                                    return false;
                                                }
                                            }
                                            true
                                        })
                                        .collect();

                                    if is_count {
                                        let cnt = matching.len() as i64;
                                        push_pg_msg(
                                            &mut resp_buf,
                                            b'D',
                                            &build_data_row(&[Some(cnt.to_be_bytes().to_vec())]),
                                        );
                                        push_pg_msg(&mut resp_buf, b'C', b"SELECT 1\0");
                                    } else if is_summary {
                                        type GroupKey = (String, String, String, Option<String>);
                                        let mut groups: std::collections::BTreeMap<GroupKey, (Option<String>, i64)> = std::collections::BTreeMap::new();
                                        for r in matching {
                                            let inner = r.inner_content.as_ref().unwrap();
                                            let key = (
                                                inner.get("category").and_then(Value::as_str).unwrap_or("").to_string(),
                                                inner.get("action").and_then(Value::as_str).unwrap_or("").to_string(),
                                                inner.get("outcome").and_then(Value::as_str).unwrap_or("").to_string(),
                                                inner.get("resourceName").and_then(Value::as_str).map(String::from),
                                            );
                                            let ts = inner.get("timestamp").and_then(Value::as_str);
                                            let entry = groups.entry(key).or_insert((None, 0));
                                            entry.1 += 1;
                                            if let Some(t) = ts {
                                                if entry.0.as_deref().is_none_or(|cur| t > cur) {
                                                    entry.0 = Some(t.to_string());
                                                }
                                            }
                                        }
                                        let g_count = groups.len();
                                        for ((c, a, o, res), (max_ts, cnt)) in groups {
                                            push_pg_msg(
                                                &mut resp_buf,
                                                b'D',
                                                &build_data_row(&[
                                                    Some(c.into_bytes()),
                                                    Some(a.into_bytes()),
                                                    Some(o.into_bytes()),
                                                    res.map(|s| s.into_bytes()),
                                                    max_ts.map(|s| s.into_bytes()),
                                                    Some(cnt.to_be_bytes().to_vec()),
                                                ]),
                                            );
                                        }
                                        let tag_str = format!("SELECT {g_count}\0");
                                        push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                    } else {
                                        if ascending {
                                            matching.sort_by_key(|r| r.id.unwrap_or(0));
                                        } else {
                                            matching.sort_by_key(|r| std::cmp::Reverse(r.id.unwrap_or(0)));
                                        }
                                        let page_rows: Vec<&DatabaseResource> =
                                            matching.into_iter().skip(offset_val).take(limit_val).collect();
                                        let p_count = page_rows.len();
                                        for r in page_rows {
                                            let id_bytes = r.id.unwrap_or(0).to_be_bytes().to_vec();
                                            let inner_bytes = encode_jsonb_opt(&r.inner_content);
                                            let ext_bytes = encode_jsonb_opt(&r.external_content);
                                            let branch_bytes =
                                                r.sangh_branch.as_ref().map(|s| s.as_bytes().to_vec());
                                            push_pg_msg(
                                                &mut resp_buf,
                                                b'D',
                                                &build_data_row(&[
                                                    Some(id_bytes),
                                                    inner_bytes,
                                                    ext_bytes,
                                                    branch_bytes,
                                                ]),
                                            );
                                        }
                                        let tag_str = format!("SELECT {p_count}\0");
                                        push_pg_msg(&mut resp_buf, b'C', tag_str.as_bytes());
                                    }
                                }
                            }
                        }
                    }
                    b'S' => {
                        push_pg_msg(&mut resp_buf, b'Z', &[b'I']);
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

        let db = if rls_enabled {
            Database::new(Arc::new(client)).with_rls_session()
        } else {
            Database::new(Arc::new(client))
        };
        let tqms_client = if offline_tqms {
            Arc::new(crate::tqms_integration::TQMSClient::offline())
        } else {
            Arc::new(crate::tqms_integration::TQMSClient::new().await)
        };
        let s_data = web::Data::new(Arc::new(ServerData {
            db: Arc::new(db),
            tqms_client,
            cache: Arc::new(tokio::sync::RwLock::new(Cache::new())),
        }));
        (s_data, db_state)
    }
}

#[cfg(test)]
mod tests {
    use super::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use super::*;
    use actix_web::{test as web_test, App};

    fn make_setting(branch: &str) -> DatabaseResource {
        DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({ "SanghBranch": branch })),
            external_content: None,
            sangh_branch: None,
        }
    }

    fn make_user(
        id: Option<i32>,
        email: &str,
        password: &str,
        role: &str,
        branch: Option<&str>,
    ) -> DatabaseResource {
        let mut map = serde_json::Map::new();
        map.insert("email".into(), Value::String(email.to_string()));
        map.insert("password".into(), Value::String(password.to_string()));
        map.insert("role".into(), Value::String(role.to_string()));
        if let Some(b) = branch {
            map.insert("SanghBranch".into(), Value::String(b.to_string()));
        }
        DatabaseResource {
            id,
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(Value::Object(map)),
            external_content: None,
            sangh_branch: None,
        }
    }

    #[test]
    fn test_allowed_scope_all_and_ids_serde_and_allows() {
        let rule_all: AllowedRule =
            serde_json::from_str(r#"{"actions": "all", "resources": "ALL"}"#).unwrap();
        assert_eq!(rule_all.actions, AllowedScope::All);
        assert_eq!(rule_all.resources, AllowedScope::All);
        assert!(rule_all.allows("create", "BillResource"));
        assert!(rule_all.allows("99", "42"));

        let serialized = serde_json::to_value(&rule_all).unwrap();
        assert_eq!(serialized, serde_json::json!({"actions": "all", "resources": "all"}));

        let rule_ids: AllowedRule = serde_json::from_str(
            r#"{"actions": ["create", 10], "resources": ["BillResource", 24]}"#,
        )
        .unwrap();
        assert!(rule_ids.allows("CREATE", "billresource"));
        assert!(rule_ids.allows("10", "24"));
        assert!(!rule_ids.allows("delete", "24"));
        assert!(!rule_ids.allows("10", "VehicleResource"));

        let rule_arr_all: AllowedRule =
            serde_json::from_str(r#"{"actions": ["all"], "resources": ["*"]}"#).unwrap();
        assert_eq!(rule_arr_all.actions, AllowedScope::All);
        assert_eq!(rule_arr_all.resources, AllowedScope::All);

        let bad = serde_json::from_str::<AllowedRule>(r#"{"actions": "create", "resources": "all"}"#);
        assert!(bad.is_err());
    }

    #[test]
    fn test_permission_inner_content_json_roundtrip_and_is_allowed() {
        let json_payload = serde_json::json!({
            "userId": 12,
            "userRole": "Operator",
            "userPermissions": {
                "canCancelReceipt": false,
                "maxDiscount": 500
            },
            "sthaniyaBranch": "Loadboard sthaniya",
            "Allowed": [
                {
                    "actions": ["create", "read"],
                    "resources": ["BillResource", 105]
                },
                {
                    "actions": "all",
                    "resources": ["VehicleResource"]
                }
            ]
        });

        let inner: PermissionInnerContent = serde_json::from_value(json_payload.clone()).unwrap();
        assert_eq!(inner.user_id, 12);
        assert_eq!(inner.user_role, Roles::Operator);
        assert_eq!(inner.sthaniya_branch.as_deref(), Some("Loadboard sthaniya"));
        assert_eq!(inner.user_permissions["maxDiscount"], 500);
        assert!(inner.is_allowed("create", "BillResource"));
        assert!(inner.is_allowed("read", "105"));
        assert!(inner.is_allowed("anything", "VehicleResource"));
        assert!(!inner.is_allowed("delete", "BillResource"));

        let roundtrip = serde_json::to_value(&inner).unwrap();
        assert_eq!(roundtrip["userId"], 12);
        assert_eq!(roundtrip["userRole"], "Operator");
        assert_eq!(roundtrip["sthaniyaBranch"], "Loadboard sthaniya");
        assert_eq!(roundtrip["Allowed"][1]["actions"], "all");
    }

    #[actix_web::test]
    async fn test_cache_load_from_db_excludes_permission_and_user_resources() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            make_user(Some(1), "u1@test.com", "pw", "Admin", Some("Loadboard sthaniya")),
        );
        state.seed(
            ResourceName::PermissionResource,
            PermissionResource::new(
                Some(1),
                PermissionInnerContent::new_for_user(
                    1,
                    Roles::Admin,
                    Some("Loadboard sthaniya".into()),
                    None,
                    None,
                ),
                None,
            )
            .to_database_resource(),
        );
        state.seed(ResourceName::SettingResource, make_setting("Loadboard sthaniya"));

        let (s_data, _) = create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let cache = s_data.cache.read().await;
        assert!(cache.cache.get(&ResourceName::UserResource).is_none());
        assert!(cache.cache.get(&ResourceName::PermissionResource).is_none());
        assert!(cache.read(ResourceName::SettingResource, 1).is_some());
    }

    #[actix_web::test]
    async fn test_strict_one_to_one_permission_mapping_enforced() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            make_user(Some(101), "strict@test.com", "pw", "Operator", Some("Loadboard sthaniya")),
        );
        let (s_data, _) = create_mock_server_data_with_state(state).await;

        // Non-existent user -> NotFound
        let missing_err = create_permission_in_db_strict(
            &s_data.db,
            PermissionInnerContent::new_for_user(999, Roles::User, None, None, None),
            None,
        )
        .await
        .expect_err("expected NotFound");
        assert!(matches!(missing_err, PermissionError::NotFound(_)));

        // First creation for userId 101 -> succeeds
        let first = create_permission_in_db_strict(
            &s_data.db,
            PermissionInnerContent::new_for_user(
                101,
                Roles::Operator,
                Some("Loadboard sthaniya".into()),
                None,
                None,
            ),
            None,
        )
        .await
        .expect("first 1:1 creation should succeed");
        assert_eq!(first.inner_content.user_id, 101);
        assert!(first.id.is_some());

        // Second creation for same userId 101 -> Conflict
        let dup_err = create_permission_in_db_strict(
            &s_data.db,
            PermissionInnerContent::new_for_user(
                101,
                Roles::Operator,
                Some("Loadboard sthaniya".into()),
                None,
                None,
            ),
            None,
        )
        .await
        .expect_err("expected Conflict for duplicate userId");
        assert!(matches!(dup_err, PermissionError::Conflict(_)));
    }

    #[actix_web::test]
    async fn test_new_user_creation_inherits_creators_sangh_branch() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            make_user(
                Some(201),
                "creator@test.com",
                "pw",
                "Admin",
                Some("Creator Sangh Branch"),
            ),
        );
        state.seed(
            ResourceName::SettingResource,
            make_setting("Global Setting Branch"),
        );
        let (s_data, db_state) = create_mock_server_data_with_state(state).await;

        let app = web_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                    Roles::Admin,
                    Roles::Operator,
                    Roles::User,
                ]))
                .route("/api/v1/create/{resource_name}", web::post().to(crate::actions::write)),
        )
        .await;

        let creator_token =
            auth::create_jwt_with_role_and_user_id("creator@test.com", &Roles::Admin, Some(201))
                .unwrap();

        let new_user_payload = serde_json::json!({
            "inner_content": {
                "email": "subuser@test.com",
                "password": "secret",
                "role": "Operator"
            }
        });

        let req = web_test::TestRequest::post()
            .uri("/api/v1/create/UserResource")
            .insert_header((AUTHORIZATION, format!("Bearer {creator_token}")))
            .set_json(&new_user_payload)
            .to_request();
        let resp = web_test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);

        let created_user: DatabaseResource = web_test::read_body_json(resp).await;
        let new_user_id = created_user.id.expect("created user must have id");
        assert_eq!(
            created_user
                .inner_content
                .as_ref()
                .and_then(|v| v.get("SanghBranch"))
                .and_then(Value::as_str),
            Some("Creator Sangh Branch")
        );

        let paired_perm = find_permission_by_user_id_in_db(&s_data.db, new_user_id)
            .await
            .unwrap()
            .expect("1:1 PermissionResource should be created in DB");
        assert_eq!(
            paired_perm.inner_content.sthaniya_branch.as_deref(),
            Some("Creator Sangh Branch")
        );
        assert_eq!(paired_perm.inner_content.user_role, Roles::Operator);

        // Must NOT be loaded into cache prior to the new user logging in!
        let cache = s_data.cache.read().await;
        assert!(!is_user_logged_in_cache(&cache, new_user_id));

        let guard = db_state.lock().await;
        assert_eq!(guard.tables.get("permissionresource").map(Vec::len), Some(1));
    }

    #[actix_web::test]
    async fn test_login_loads_permission_and_logout_destroys_it_and_revokes_token() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            make_user(
                Some(301),
                "session@test.com",
                "Secret@123",
                "Operator",
                Some("Loadboard sthaniya"),
            ),
        );
        state.seed(
            ResourceName::PermissionResource,
            PermissionResource::new(
                Some(50),
                PermissionInnerContent::new_for_user(
                    301,
                    Roles::Operator,
                    Some("Loadboard sthaniya".into()),
                    Some(serde_json::json!({ "canIssueBill": true })),
                    Some(vec![AllowedRule {
                        actions: AllowedScope::Ids(vec![ScopeId::Str("create".into())]),
                        resources: AllowedScope::Ids(vec![ScopeId::Str("BillResource".into())]),
                    }]),
                ),
                None,
            )
            .to_database_resource(),
        );

        let (s_data, _) = create_mock_server_data_with_state(state).await;

        // Before login: cache has no PermissionResource for 301
        {
            let cache = s_data.cache.read().await;
            assert!(get_active_permission_from_cache(&cache, 301).is_none());
        }

        let app = web_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/auth")
                        .route("/login", web::post().to(crate::login::login))
                        .route("/logout", web::post().to(logout)),
                )
                .service(
                    web::scope("/api/v1/access")
                        .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                        ]))
                        .configure(configure_routes),
                ),
        )
        .await;

        // 1. Login
        let login_req = web_test::TestRequest::post()
            .uri("/api/v1/auth/login")
            .set_json(serde_json::json!({
                "email": "session@test.com",
                "password": "Secret@123"
            }))
            .to_request();
        let login_resp = web_test::call_service(&app, login_req).await;
        assert_eq!(login_resp.status(), actix_web::http::StatusCode::OK);
        let login_json: Value = web_test::read_body_json(login_resp).await;
        let token_1 = login_json["token"].as_str().unwrap().to_string();
        assert_eq!(login_json["permissionResource"]["inner_content"]["userId"], 301);

        // Cache now contains PermissionResource for 301
        {
            let cache = s_data.cache.read().await;
            let loaded = get_active_permission_from_cache(&cache, 301).expect("should be cached");
            assert!(loaded.inner_content.is_allowed("create", "BillResource"));
        }

        // 2. Access protected /me with active token
        let me_req = web_test::TestRequest::get()
            .uri("/api/v1/access/me")
            .insert_header((AUTHORIZATION, format!("Bearer {token_1}")))
            .to_request();
        let me_resp = web_test::call_service(&app, me_req).await;
        assert_eq!(me_resp.status(), actix_web::http::StatusCode::OK);
        let me_perm: PermissionResource = web_test::read_body_json(me_resp).await;
        assert_eq!(me_perm.inner_content.user_id, 301);

        // 3. Logout -> destroys cached PermissionResource & revokes token_1
        let logout_req = web_test::TestRequest::post()
            .uri("/api/v1/auth/logout")
            .insert_header((AUTHORIZATION, format!("Bearer {token_1}")))
            .to_request();
        let logout_resp = web_test::call_service(&app, logout_req).await;
        assert_eq!(logout_resp.status(), actix_web::http::StatusCode::OK);
        let logout_json: Value = web_test::read_body_json(logout_resp).await;
        assert_eq!(logout_json["permissionDestroyed"], true);

        // Cache no longer contains PermissionResource for 301
        {
            let cache = s_data.cache.read().await;
            assert!(get_active_permission_from_cache(&cache, 301).is_none());
        }

        // 4. Replaying revoked token_1 fails in AuthMiddleware (returns Err -> 401)
        let replay_req = web_test::TestRequest::get()
            .uri("/api/v1/access/me")
            .insert_header((AUTHORIZATION, format!("Bearer {token_1}")))
            .to_request();
        let replay_res = web_test::try_call_service(&app, replay_req).await;
        assert!(replay_res.is_err());

        // 5. Re-login issues a fresh token and reloads PermissionResource cleanly
        let login_req_2 = web_test::TestRequest::post()
            .uri("/api/v1/auth/login")
            .set_json(serde_json::json!({
                "email": "session@test.com",
                "password": "Secret@123"
            }))
            .to_request();
        let login_resp_2 = web_test::call_service(&app, login_req_2).await;
        assert_eq!(login_resp_2.status(), actix_web::http::StatusCode::OK);
        let login_json_2: Value = web_test::read_body_json(login_resp_2).await;
        let token_2 = login_json_2["token"].as_str().unwrap().to_string();
        assert_ne!(token_1, token_2);

        let me_req_2 = web_test::TestRequest::get()
            .uri("/api/v1/access/me")
            .insert_header((AUTHORIZATION, format!("Bearer {token_2}")))
            .to_request();
        let me_resp_2 = web_test::call_service(&app, me_req_2).await;
        assert_eq!(me_resp_2.status(), actix_web::http::StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_user_update_and_delete_sync_paired_permission_resource() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            make_user(Some(401), "admin401@test.com", "pw", "Admin", Some("Branch A")),
        );
        state.seed(
            ResourceName::UserResource,
            make_user(Some(402), "target402@test.com", "pw", "User", Some("Branch A")),
        );
        state.seed(
            ResourceName::PermissionResource,
            PermissionResource::new(
                Some(60),
                PermissionInnerContent::new_for_user(
                    402,
                    Roles::User,
                    Some("Branch A".into()),
                    None,
                    None,
                ),
                None,
            )
            .to_database_resource(),
        );
        let (s_data, _) = create_mock_server_data_with_state(state).await;

        let admin_req = web_test::TestRequest::default().to_http_request();
        admin_req.extensions_mut().insert(auth::Claims {
            sub: "admin401@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: Roles::Admin,
            user_id: Some(401),
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: Some("Branch A".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let super_req = web_test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(auth::Claims {
            sub: "superadmin@test.com".to_string(),
            exp: 9999999999,
            iat: 1000000000,
            role: Roles::SuperAdmin,
            user_id: Some(901),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: None,
            sangh_branch: None,
            allowed_routes: None,
            branch_id: None,
        });

        // Tenant Admin of Branch A cannot reassign user 402 to Branch B or delete users
        let denied_cross_branch = crate::actions::update(
            web::Path::from((ResourceName::UserResource, 402)),
            web::Json(make_user(
                Some(402),
                "target402@test.com",
                "pw",
                "Operator",
                Some("Branch B"),
            )),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_cross_branch.status(), actix_web::http::StatusCode::FORBIDDEN);

        // SuperAdmin updates logged-out user 402 across branches -> DB PermissionResource syncs, cache stays empty
        let update_resp = crate::actions::update(
            web::Path::from((ResourceName::UserResource, 402)),
            web::Json(make_user(
                Some(402),
                "target402@test.com",
                "pw",
                "Operator",
                Some("Branch B"),
            )),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(update_resp.status(), actix_web::http::StatusCode::OK);

        let db_perm = find_permission_by_user_id_in_db(&s_data.db, 402)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(db_perm.inner_content.user_role, Roles::Operator);
        assert_eq!(db_perm.inner_content.sthaniya_branch.as_deref(), Some("Branch B"));
        {
            let cache = s_data.cache.read().await;
            assert!(!is_user_logged_in_cache(&cache, 402));
        }

        // Now log user 402 in, update again -> BOTH DB and cache update
        let user_402 = find_user_by_id_in_db(&s_data.db, 402)
            .await
            .unwrap()
            .unwrap();
        load_permission_on_login(&s_data, &user_402, &Roles::Operator)
            .await
            .unwrap();
        {
            let cache = s_data.cache.read().await;
            assert!(is_user_logged_in_cache(&cache, 402));
        }

        let update_resp_2 = crate::actions::update(
            web::Path::from((ResourceName::UserResource, 402)),
            web::Json(make_user(
                Some(402),
                "target402@test.com",
                "pw",
                "User",
                Some("Branch C"),
            )),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(update_resp_2.status(), actix_web::http::StatusCode::OK);
        {
            let cache = s_data.cache.read().await;
            let cached_perm = get_active_permission_from_cache(&cache, 402).unwrap();
            assert_eq!(cached_perm.inner_content.user_role, Roles::User);
            assert_eq!(
                cached_perm.inner_content.sthaniya_branch.as_deref(),
                Some("Branch C")
            );
        }

        // Tenant Admin cannot delete users (403); SuperAdmin deletes user 402 -> deletes 1:1 PermissionResource
        let denied_delete = crate::actions::delete(
            web::Path::from((ResourceName::UserResource, 402)),
            s_data.clone(),
            admin_req,
        )
        .await;
        assert_eq!(denied_delete.status(), actix_web::http::StatusCode::FORBIDDEN);

        let delete_resp = crate::actions::delete(
            web::Path::from((ResourceName::UserResource, 402)),
            s_data.clone(),
            super_req,
        )
        .await;
        assert_eq!(delete_resp.status(), actix_web::http::StatusCode::OK);
        assert!(find_permission_by_user_id_in_db(&s_data.db, 402)
            .await
            .unwrap()
            .is_none());
        {
            let cache = s_data.cache.read().await;
            assert!(!is_user_logged_in_cache(&cache, 402));
        }
    }

    #[test]
    fn test_extract_sangh_branch_supports_nested_setting_resource_integrations_tqms() {
        let nested_setting = serde_json::json!({
            "integrations": {
                "tqms": {
                    "SanghBranch": "Loadboard sthaniya"
                }
            }
        });
        assert_eq!(
            extract_sangh_branch(&nested_setting).as_deref(),
            Some("Loadboard sthaniya")
        );
        assert_eq!(
            crate::settings::resolve_tqms_sangh_branch_from_value(&nested_setting).as_deref(),
            Some("Loadboard sthaniya")
        );

        let top_level_override = serde_json::json!({
            "sthaniyaBranch": "Top Branch",
            "integrations": {
                "tqms": {
                    "SanghBranch": "Loadboard sthaniya"
                }
            }
        });
        assert_eq!(
            extract_sangh_branch(&top_level_override).as_deref(),
            Some("Top Branch")
        );

        let blank_nested = serde_json::json!({
            "integrations": {
                "tqms": {
                    "SanghBranch": "   "
                }
            }
        });
        assert_eq!(extract_sangh_branch(&blank_nested), None);
    }

    #[actix_web::test]
    async fn test_permission_grant_and_update_emit_audit_trail_entries() {
        let mut state = test_helpers::MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            make_user(
                Some(801),
                "target801@test.com",
                "pw",
                "User",
                Some("Loadboard sthaniya"),
            ),
        );
        let (s_data, _) = test_helpers::create_mock_server_data_with_state(state).await;

        let admin_email = format!("perm-audit-{}@test.com", crate::audit::generate_audit_id());
        let admin_req = actix_web::test::TestRequest::default().to_http_request();
        admin_req.extensions_mut().insert(crate::auth::Claims {
            sub: admin_email.clone(),
            exp: 9999999999,
            iat: 1000000000,
            role: Roles::Admin,
            user_id: Some(1),
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let super_req = actix_web::test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(crate::auth::Claims {
            sub: admin_email.clone(),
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

        // Tenant Admin is rejected (403) on PermissionResource grant
        let denied_create = create_permission(
            web::Json(CreatePermissionRequest {
                user_id: 801,
                user_role: Some(Roles::User),
                sthaniya_branch: Some("Loadboard sthaniya".to_string()),
                user_permissions: Some(serde_json::json!({ "canBill": true })),
                allowed: Some(vec![AllowedRule {
                    actions: AllowedScope::Ids(vec![ScopeId::Str("read".to_string())]),
                    resources: AllowedScope::Ids(vec![ScopeId::Str("BillResource".to_string())]),
                }]),
                external_content: None,
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_create.status(), actix_web::http::StatusCode::FORBIDDEN);

        let create_resp = create_permission(
            web::Json(CreatePermissionRequest {
                user_id: 801,
                user_role: Some(Roles::User),
                sthaniya_branch: Some("Loadboard sthaniya".to_string()),
                user_permissions: Some(serde_json::json!({ "canBill": true })),
                allowed: Some(vec![AllowedRule {
                    actions: AllowedScope::Ids(vec![ScopeId::Str("read".to_string())]),
                    resources: AllowedScope::Ids(vec![ScopeId::Str("BillResource".to_string())]),
                }]),
                external_content: None,
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), actix_web::http::StatusCode::CREATED);

        let upd_resp = update_permission_by_user_id(
            web::Path::from(801),
            web::Json(UpdatePermissionRequest {
                user_role: Some(Roles::Operator),
                user_permissions: None,
                sthaniya_branch: None,
                allowed: Some(vec![AllowedRule {
                    actions: AllowedScope::All,
                    resources: AllowedScope::All,
                }]),
                external_content: None,
            }),
            super_req,
            s_data,
        )
        .await;
        assert_eq!(upd_resp.status(), actix_web::http::StatusCode::OK);

        crate::audit::flush_audit_trail().await;

        let page = crate::audit::global_audit_logger()
            .query(&crate::audit::AuditTrailQuery {
                actor: Some(admin_email),
                category: Some("ACCESS_CONTROL".to_string()),
                ..Default::default()
            })
            .unwrap();

        assert!(page.items.iter().any(|e| {
            e.action == crate::audit::AuditAction::PermissionGrant
                && e.resource_name.as_deref() == Some("PermissionResource")
        }));

        let upd_entry = page
            .items
            .iter()
            .find(|e| {
                e.action == crate::audit::AuditAction::PermissionUpdate
                    && e.resource_name.as_deref() == Some("PermissionResource")
            })
            .expect("PermissionUpdate audit entry");
        assert!(upd_entry.changes.iter().any(|c| c.path == "userRole"));
        assert!(upd_entry.changes.iter().any(|c| c.path == "Allowed"));
    }

    #[actix_web::test]
    async fn test_db_rls_session_scopes_reads_and_records_set_config_history() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "BA-01-PA-0001",
                    "SanghBranch": "Branch Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "LU-02-KHA-0002",
                    "SanghBranch": "Branch Beta"
                })),
                external_content: None,
                sangh_branch: Some("Branch Beta".to_string()),
            },
        );

        let (s_data, db_state) =
            super::test_helpers::create_mock_rls_server_data_with_state(state).await;
        assert!(s_data.db.is_rls_session_enabled());

        let alpha_all = s_data
            .db
            .read_all_resource_scoped(
                ResourceName::VehicleResource,
                &narayani_core::TenantContext::tenant("Branch Alpha"),
            )
            .await
            .unwrap();
        assert_eq!(alpha_all.len(), 1);
        assert_eq!(alpha_all[0].id, Some(1));

        let alpha_cross_get = s_data
            .db
            .read_resource_scoped(
                ResourceName::VehicleResource,
                2,
                &narayani_core::TenantContext::tenant("Branch Alpha"),
            )
            .await
            .unwrap();
        assert_eq!(alpha_cross_get.id, None);
        assert_eq!(alpha_cross_get.inner_content, None);

        let super_all = s_data
            .db
            .read_all_resource_scoped(
                ResourceName::VehicleResource,
                &narayani_core::TenantContext::super_admin(None),
            )
            .await
            .unwrap();
        assert_eq!(super_all.len(), 2);

        let super_beta = s_data
            .db
            .read_all_resource_scoped(
                ResourceName::VehicleResource,
                &narayani_core::TenantContext::super_admin(Some("Branch Beta")),
            )
            .await
            .unwrap();
        assert_eq!(super_beta.len(), 1);
        assert_eq!(super_beta[0].id, Some(2));

        let guard = db_state.lock().await;
        assert_eq!(
            guard.rls_history,
            vec![
                ("false".to_string(), "Branch Alpha".to_string()),
                ("false".to_string(), "Branch Alpha".to_string()),
                ("true".to_string(), "".to_string()),
                ("false".to_string(), "Branch Beta".to_string()),
            ]
        );
    }

    #[actix_web::test]
    async fn test_assign_user_multiple_sthaniya_branches_validates_permission_resources() {
        use actix_web::http::StatusCode;

        let mut state = test_helpers::MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "cashier@alpha.com",
                    "password": "Pass@123",
                    "role": "Cashier",
                    "sanghBranch": "Branch Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "legacy@alpha.com",
                    "password": "Pass@123",
                    "role": "Operator",
                    "sanghBranch": "Legacy Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Legacy Alpha".to_string()),
            },
        );
        // Seed v1.0 ACTIVE policy for Cashier on Branch Alpha and Branch Beta (NOT Branch Gamma)
        for (pid, tid, br) in [
            (101, "branch-alpha", "Branch Alpha"),
            (102, "branch-beta", "Branch Beta"),
        ] {
            let mut pol = crate::permissions::RolePermissionPolicy {
                schema_version: "1.0".to_string(),
                tenant_id: tid.to_string(),
                role: "Cashier".to_string(),
                status: "ACTIVE".to_string(),
                branch_scope: None,
                branch_ids: vec![],
                allow: std::collections::BTreeMap::from([(
                    "VehicleResource".to_string(),
                    vec!["READ".to_string()],
                )]),
                deny: std::collections::BTreeMap::new(),
                require_audit: vec![],
                created_by: Some(1),
                updated_by: Some(1),
            };
            crate::permissions::normalize_and_validate_policy(&mut pol).unwrap();
            let mut db_pol = crate::permissions::RolePermissionResource {
                id: Some(pid),
                resource_name: ResourceName::PermissionResource,
                inner_content: pol,
                external_content: None,
            }
            .to_database_resource();
            db_pol.sangh_branch = Some(br.to_string());
            state.seed(ResourceName::PermissionResource, db_pol);
        }

        // Admin policy on branch-alpha (VehicleResource + SettingResource READ; ActionLogsResource not granted)
        {
            let mut admin_pol = crate::permissions::RolePermissionPolicy {
                schema_version: "1.0".to_string(),
                tenant_id: "branch-alpha".to_string(),
                role: "Admin".to_string(),
                status: "ACTIVE".to_string(),
                branch_scope: None,
                branch_ids: vec![],
                allow: std::collections::BTreeMap::from([
                    ("VehicleResource".to_string(), vec!["READ".to_string()]),
                    ("SettingResource".to_string(), vec!["READ".to_string()]),
                ]),
                deny: std::collections::BTreeMap::new(),
                require_audit: vec![],
                created_by: Some(1),
                updated_by: Some(1),
            };
            crate::permissions::normalize_and_validate_policy(&mut admin_pol).unwrap();
            let mut db_admin = crate::permissions::RolePermissionResource {
                id: Some(203),
                resource_name: ResourceName::PermissionResource,
                inner_content: admin_pol,
                external_content: None,
            }
            .to_database_resource();
            db_admin.sangh_branch = Some("Branch Alpha".to_string());
            state.seed(ResourceName::PermissionResource, db_admin);
        }

        // Seed INACTIVE policy on Branch Gamma -> still invalid!
        let mut gamma_pol = crate::permissions::RolePermissionPolicy {
            schema_version: "1.0".to_string(),
            tenant_id: "branch-gamma".to_string(),
            role: "Cashier".to_string(),
            status: "INACTIVE".to_string(),
            branch_scope: None,
            branch_ids: vec![],
            allow: std::collections::BTreeMap::from([(
                "VehicleResource".to_string(),
                vec!["READ".to_string()],
            )]),
            deny: std::collections::BTreeMap::new(),
            require_audit: vec![],
            created_by: Some(1),
            updated_by: Some(1),
        };
        crate::permissions::normalize_and_validate_policy(&mut gamma_pol).unwrap();
        let mut db_gamma = crate::permissions::RolePermissionResource {
            id: Some(103),
            resource_name: ResourceName::PermissionResource,
            inner_content: gamma_pol,
            external_content: None,
        }
        .to_database_resource();
        db_gamma.sangh_branch = Some("Branch Gamma".to_string());
        state.seed(ResourceName::PermissionResource, db_gamma);

        let (s_data, db_state) = test_helpers::create_mock_server_data_with_state(state).await;

        let super_req = actix_web::test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(auth::Claims {
            sub: "root@platform.com".to_string(),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role: Roles::SuperAdmin,
            user_id: Some(99),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: Some("platform".to_string()),
            sangh_branch: Some("all".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        // 1. Fails with 400 when Branch Gamma lacks an ACTIVE valid PermissionResource
        let missing_perm_resp = assign_user_sthaniya_branches(
            web::Path::from(10),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec![
                    "Branch Alpha".to_string(),
                    "Branch Gamma".to_string(),
                ]),
                all_branches: Some(false),
                mode: Some("replace".to_string()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(missing_perm_resp.status(), StatusCode::BAD_REQUEST);

        // 2. Succeeds when all requested branches have valid PermissionResources
        let ok_resp = assign_user_sthaniya_branches(
            web::Path::from(10),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec![
                    "Branch Alpha".to_string(),
                    "Branch Beta".to_string(),
                ]),
                all_branches: Some(false),
                mode: Some("add".to_string()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(ok_resp.status(), StatusCode::OK);
        let ok_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(ok_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(ok_json["allBranches"], false);
        assert_eq!(
            ok_json["sthaniyaBranches"],
            serde_json::json!(["Branch Alpha", "Branch Beta"])
        );
        assert_eq!(ok_json["sanghBranch"], "Branch Alpha, Branch Beta");
        assert_eq!(ok_json["validPermissionResources"].as_array().unwrap().len(), 2);

        // 3. Legacy tenant user without a 1:1 PermissionResource fails 400
        let legacy_missing = assign_user_sthaniya_branches(
            web::Path::from(20),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec![
                    "Legacy Alpha".to_string(),
                    "Legacy Beta".to_string(),
                ]),
                all_branches: None,
                mode: Some("add".to_string()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(legacy_missing.status(), StatusCode::BAD_REQUEST);

        // 4. After creating a valid 1:1 PermissionResource for user 20, assignment succeeds and syncs it
        let legacy_perm = PermissionResource::new(
            None,
            PermissionInnerContent::new_for_user(
                20,
                Roles::Operator,
                Some("Legacy Alpha".to_string()),
                None,
                None,
            ),
            None,
        )
        .to_database_resource();
        let legacy_perm_id = s_data
            .db
            .create_resource(ResourceName::PermissionResource, legacy_perm)
            .await
            .unwrap();

        let legacy_ok = assign_user_sthaniya_branches(
            web::Path::from(20),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec![
                    "Legacy Alpha".to_string(),
                    "Legacy Beta".to_string(),
                ]),
                all_branches: None,
                mode: Some("add".to_string()),
            }),
            super_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(legacy_ok.status(), StatusCode::OK);

        let guard = db_state.lock().await;
        let synced_perm = guard
            .tables
            .get("permissionresource")
            .unwrap()
            .iter()
            .find(|r| r.id == Some(legacy_perm_id))
            .unwrap();
        assert_eq!(
            synced_perm.inner_content.as_ref().unwrap()["sthaniyaBranch"],
            "Legacy Alpha, Legacy Beta"
        );
    }

    #[actix_web::test]
    async fn test_all_branches_selection_only_allowed_by_super_admin_and_super_admin_is_all_tenant() {
        use actix_web::http::StatusCode;

        let mut state = test_helpers::MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "root@platform.com",
                    "role": "SuperAdmin",
                    "allBranches": true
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
                    "email": "admin@alpha.com",
                    "role": "Admin",
                    "sanghBranch": "Branch Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "name": "Main Alpha",
                    "sanghBranch": "Branch Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "name": "Main Beta",
                    "sanghBranch": "Branch Beta"
                })),
                external_content: None,
                sangh_branch: Some("Branch Beta".to_string()),
            },
        );
        state.seed(
            ResourceName::PermissionResource,
            PermissionResource::new(
                Some(50),
                PermissionInnerContent::new_for_user(
                    2,
                    Roles::Admin,
                    Some("Branch Alpha".to_string()),
                    None,
                    None,
                ),
                None,
            )
            .to_database_resource(),
        );

        let (s_data, _) = test_helpers::create_mock_server_data_with_state(state).await;

        let admin_req = actix_web::test::TestRequest::default().to_http_request();
        admin_req.extensions_mut().insert(auth::Claims {
            sub: "admin@alpha.com".to_string(),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role: Roles::Admin,
            user_id: Some(2),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("branch-alpha".to_string()),
            sangh_branch: Some("Branch Alpha".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        let super_req = actix_web::test::TestRequest::default().to_http_request();
        super_req.extensions_mut().insert(auth::Claims {
            sub: "root@platform.com".to_string(),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role: Roles::SuperAdmin,
            user_id: Some(1),
            jti: None,
            role_name: Some("SuperAdmin".to_string()),
            tenant_id: Some("platform".to_string()),
            sangh_branch: Some("all".to_string()),
            allowed_routes: None,
            branch_id: None,
        });

        // 1. Non-SuperAdmin cannot select/assign allBranches (neither boolean nor "all"/"*" token)
        let admin_all_bool = assign_user_sthaniya_branches(
            web::Path::from(2),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: None,
                all_branches: Some(true),
                mode: Some("replace".to_string()),
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_all_bool.status(), StatusCode::FORBIDDEN);

        let admin_all_tok = assign_user_sthaniya_branches(
            web::Path::from(2),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec!["all".to_string()]),
                all_branches: None,
                mode: Some("add".to_string()),
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_all_tok.status(), StatusCode::FORBIDDEN);

        // 2. Non-SuperAdmin Admin cannot assign a branch outside their own tenant scope
        let admin_cross = assign_user_sthaniya_branches(
            web::Path::from(2),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec!["Branch Beta".to_string()]),
                all_branches: Some(false),
                mode: Some("add".to_string()),
            }),
            admin_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(admin_cross.status(), StatusCode::FORBIDDEN);

        // 3. SuperAdmin sees all sthaniyaBranches on GET /branches and GET /user/{super_id}/branches
        let super_selectable = get_my_selectable_branches(super_req.clone(), s_data.clone()).await;
        assert_eq!(super_selectable.status(), StatusCode::OK);
        let ss_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(super_selectable.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ss_json["isSuperAdmin"], true);
        assert_eq!(ss_json["allBranches"], true);
        assert_eq!(ss_json["canSelectAllBranches"], true);
        assert_eq!(
            ss_json["sthaniyaBranches"],
            serde_json::json!(["Branch Alpha", "Branch Beta"])
        );

        let admin_selectable = get_my_selectable_branches(admin_req.clone(), s_data.clone()).await;
        let as_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(admin_selectable.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(as_json["isSuperAdmin"], false);
        assert_eq!(as_json["allBranches"], false);
        assert_eq!(as_json["canSelectAllBranches"], false);
        assert_eq!(as_json["sthaniyaBranches"], serde_json::json!(["Branch Alpha"]));

        // 4. Cannot remove allBranches from SuperAdmin
        let strip_super = assign_user_sthaniya_branches(
            web::Path::from(1),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: Some(vec!["Branch Alpha".to_string()]),
                all_branches: Some(false),
                mode: Some("replace".to_string()),
            }),
            super_req.clone(),
            s_data.clone(),
        )
        .await;
        assert_eq!(strip_super.status(), StatusCode::BAD_REQUEST);

        // 5. SuperAdmin CAN grant allBranches=true to Admin user 2 (who has valid PermissionResource)
        let grant_all = assign_user_sthaniya_branches(
            web::Path::from(2),
            web::Json(AssignUserBranchesRequest {
                sthaniya_branches: None,
                all_branches: Some(true),
                mode: Some("replace".to_string()),
            }),
            super_req,
            s_data.clone(),
        )
        .await;
        assert_eq!(grant_all.status(), StatusCode::OK);
        let ga_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(grant_all.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ga_json["allBranches"], true);
        assert_eq!(ga_json["sanghBranch"], "all");
        assert_eq!(
            ga_json["sthaniyaBranches"],
            serde_json::json!(["Branch Alpha", "Branch Beta"])
        );
    }

    #[actix_web::test]
    async fn test_multi_branch_and_all_branches_end_to_end_login_and_tenant_isolation() {
        use actix_web::http::StatusCode;

        let mut state = test_helpers::MockDbState::default();
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "root@platform.com",
                    "password": "RootPassword!1",
                    "role": "SuperAdmin",
                    "allBranches": true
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
                    "email": "multi@alpha-beta.com",
                    "password": "MultiPassword!1",
                    "role": "Cashier",
                    "sthaniyaBranches": ["Branch Alpha", "Branch Beta"],
                    "sanghBranch": "Branch Alpha, Branch Beta"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha, Branch Beta".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "alluser@platform.com",
                    "password": "AllUserPassword!1",
                    "role": "Admin",
                    "allBranches": true,
                    "sanghBranch": "all"
                })),
                external_content: None,
                sangh_branch: Some("all".to_string()),
            },
        );

        // Cashier policies on Alpha and Beta
        for (pid, tid, br) in [
            (201, "branch-alpha", "Branch Alpha"),
            (202, "branch-beta", "Branch Beta"),
        ] {
            let mut pol = crate::permissions::RolePermissionPolicy {
                schema_version: "1.0".to_string(),
                tenant_id: tid.to_string(),
                role: "Cashier".to_string(),
                status: "ACTIVE".to_string(),
                branch_scope: None,
                branch_ids: vec![],
                allow: std::collections::BTreeMap::from([(
                    "VehicleResource".to_string(),
                    vec!["READ".to_string()],
                )]),
                deny: std::collections::BTreeMap::new(),
                require_audit: vec![],
                created_by: Some(1),
                updated_by: Some(1),
            };
            crate::permissions::normalize_and_validate_policy(&mut pol).unwrap();
            let mut db_pol = crate::permissions::RolePermissionResource {
                id: Some(pid),
                resource_name: ResourceName::PermissionResource,
                inner_content: pol,
                external_content: None,
            }
            .to_database_resource();
            db_pol.sangh_branch = Some(br.to_string());
            state.seed(ResourceName::PermissionResource, db_pol);
        }

        // Admin policy on branch-alpha (VehicleResource + SettingResource READ; ActionLogsResource not granted)
        {
            let mut admin_pol = crate::permissions::RolePermissionPolicy {
                schema_version: "1.0".to_string(),
                tenant_id: "branch-alpha".to_string(),
                role: "Admin".to_string(),
                status: "ACTIVE".to_string(),
                branch_scope: None,
                branch_ids: vec![],
                allow: std::collections::BTreeMap::from([
                    ("VehicleResource".to_string(), vec!["READ".to_string()]),
                    ("SettingResource".to_string(), vec!["READ".to_string()]),
                ]),
                deny: std::collections::BTreeMap::new(),
                require_audit: vec![],
                created_by: Some(1),
                updated_by: Some(1),
            };
            crate::permissions::normalize_and_validate_policy(&mut admin_pol).unwrap();
            let mut db_admin = crate::permissions::RolePermissionResource {
                id: Some(203),
                resource_name: ResourceName::PermissionResource,
                inner_content: admin_pol,
                external_content: None,
            }
            .to_database_resource();
            db_admin.sangh_branch = Some("Branch Alpha".to_string());
            state.seed(ResourceName::PermissionResource, db_admin);
        }

        // Seed vehicles in Alpha, Beta, Gamma + ActionLogs + SettingResource
        for (vid, br) in [
            (1001, "Branch Alpha"),
            (1002, "Branch Beta"),
            (1003, "Branch Gamma"),
        ] {
            state.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(vid),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleNumber": format!("VEH-{vid}"),
                        "sanghBranch": br
                    })),
                    external_content: None,
                    sangh_branch: Some(br.to_string()),
                },
            );
        }
        state.seed(
            ResourceName::ActionLogsResource,
            DatabaseResource {
                id: Some(7001),
                resource_name: Some(ResourceName::ActionLogsResource),
                inner_content: Some(serde_json::json!({
                    "action": "Read",
                    "sanghBranch": "Branch Alpha"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": "Branch Alpha",
                    "smsApiKey": "secret-sms-key"
                })),
                external_content: None,
                sangh_branch: Some("Branch Alpha".to_string()),
            },
        );

        let (s_data, _) = test_helpers::create_mock_server_data_with_state(state).await;
        crate::permissions::hydrate_role_policies(&s_data).await;

        // 1. SuperAdmin login returns allBranches=true + all known branches
        let super_login = crate::login::login(
            web::Json(crate::login::LoginCredentials {
                email: "root@platform.com".to_string(),
                password: Some("RootPassword!1".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(super_login.status(), StatusCode::OK);
        let sl_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(super_login.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(sl_json["isSuperAdmin"], true);
        assert_eq!(sl_json["allBranches"], true);
        assert_eq!(sl_json["sanghBranch"], "all");
        assert!(sl_json["sthaniyaBranches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "Branch Gamma"));

        // 2. Multi-branch Cashier login returns both branches & attaches branch-alpha policy
        let multi_login = crate::login::login(
            web::Json(crate::login::LoginCredentials {
                email: "multi@alpha-beta.com".to_string(),
                password: Some("MultiPassword!1".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(multi_login.status(), StatusCode::OK);
        let ml_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(multi_login.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ml_json["allBranches"], false);
        assert_eq!(
            ml_json["sthaniyaBranches"],
            serde_json::json!(["Branch Alpha", "Branch Beta"])
        );
        assert_eq!(ml_json["sanghBranch"], "Branch Alpha, Branch Beta");
        assert!(ml_json.get("permissionPolicy").is_some());

        // 3. Multi-branch Cashier reads Alpha + Beta, cannot read Gamma or spoof X-Sangh-Branch
        let multi_claims = auth::Claims {
            sub: "multi@alpha-beta.com".to_string(),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role: Roles::User,
            user_id: Some(2),
            jti: None,
            role_name: Some("Cashier".to_string()),
            tenant_id: Some("branch-alpha".to_string()),
            sangh_branch: Some("Branch Alpha, Branch Beta".to_string()),
            allowed_routes: None,
            branch_id: None,
        };

        let multi_req = actix_web::test::TestRequest::default().to_http_request();
        multi_req.extensions_mut().insert(multi_claims.clone());
        let multi_all = crate::actions::read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            multi_req,
        )
        .await;
        assert_eq!(multi_all.status(), StatusCode::OK);
        let multi_rows: Vec<DatabaseResource> = serde_json::from_slice(
            &actix_web::body::to_bytes(multi_all.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let multi_ids: Vec<i32> = multi_rows.iter().filter_map(|r| r.id).collect();
        assert!(multi_ids.contains(&1001));
        assert!(multi_ids.contains(&1002));
        assert!(!multi_ids.contains(&1003));

        // Multi-branch user filtering to assigned Branch Beta narrows cleanly
        let multi_beta_req = actix_web::test::TestRequest::default()
            .insert_header(("X-Sangh-Branch", "Branch Beta"))
            .to_http_request();
        multi_beta_req.extensions_mut().insert(multi_claims.clone());
        let multi_beta = crate::actions::read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            multi_beta_req,
        )
        .await;
        assert_eq!(multi_beta.status(), StatusCode::OK);
        let beta_rows: Vec<DatabaseResource> = serde_json::from_slice(
            &actix_web::body::to_bytes(multi_beta.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(beta_rows.len(), 1);
        assert_eq!(beta_rows[0].id, Some(1002));

        // Multi-branch user attempting to spoof Branch Gamma via header gets 404 on Gamma row
        let multi_spoof_req = actix_web::test::TestRequest::default()
            .insert_header(("X-Sangh-Branch", "Branch Gamma"))
            .to_http_request();
        multi_spoof_req.extensions_mut().insert(multi_claims);
        let gamma_read = crate::actions::read(
            web::Path::from(("VehicleResource".to_string(), Some("1003".to_string()))),
            s_data.clone(),
            multi_spoof_req,
        )
        .await;
        assert_eq!(gamma_read.status(), StatusCode::NOT_FOUND);

        // 4. Non-SuperAdmin Admin with allBranches sees all 3 branches while still blocked from SuperAdmin resources
        let all_admin_claims = auth::Claims {
            sub: "alluser@platform.com".to_string(),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role: Roles::Admin,
            user_id: Some(3),
            jti: None,
            role_name: Some("Admin".to_string()),
            tenant_id: Some("branch-alpha".to_string()),
            sangh_branch: Some("all".to_string()),
            allowed_routes: None,
            branch_id: None,
        };

        let all_admin_req = actix_web::test::TestRequest::default().to_http_request();
        all_admin_req.extensions_mut().insert(all_admin_claims.clone());
        let all_vehicles = crate::actions::read(
            web::Path::from(("VehicleResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            all_admin_req.clone(),
        )
        .await;
        assert_eq!(all_vehicles.status(), StatusCode::OK);
        let av_rows: Vec<DatabaseResource> = serde_json::from_slice(
            &actix_web::body::to_bytes(all_vehicles.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(av_rows.len(), 3);

        // Non-SuperAdmin allBranches Admin still blocked from ActionLogsResource & gets redacted secrets
        let logs_denied = crate::actions::read(
            web::Path::from(("ActionLogsResource".to_string(), Some("all".to_string()))),
            s_data.clone(),
            all_admin_req.clone(),
        )
        .await;
        assert_eq!(logs_denied.status(), StatusCode::FORBIDDEN);

        let settings_redacted = crate::actions::read(
            web::Path::from(("SettingResource".to_string(), Some("all".to_string()))),
            s_data,
            all_admin_req,
        )
        .await;
        assert_eq!(settings_redacted.status(), StatusCode::OK);
        let sr_rows: Vec<DatabaseResource> = serde_json::from_slice(
            &actix_web::body::to_bytes(settings_redacted.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            sr_rows[0].inner_content.as_ref().unwrap()["smsApiKey"],
            "[REDACTED]"
        );
    }
}
