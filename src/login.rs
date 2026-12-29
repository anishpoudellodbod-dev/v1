use crate::{auth, roles, ServerData};
use actix_web::{web, HttpResponse};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize, Debug, Clone)]
pub struct LoginCredentials {
    pub email: String,
    pub password: Option<String>,
}

pub async fn login(
    credentials: web::Json<LoginCredentials>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let credentials = credentials.into_inner();
    let email_for_log = credentials.email.clone();
    let (response, user_id, role, details) = login_inner(credentials, s_data).await;
    let status_code = response.status().as_u16();

    crate::log::log_login_async(
        email_for_log.clone(),
        user_id,
        role.clone(),
        status_code,
        started_at,
        details.clone(),
    );

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: None,
        category: crate::audit::AuditCategory::Auth,
        action: crate::audit::AuditAction::Login,
        status_code,
        started_at: Some(started_at),
        resource_name: Some("UserResource".to_string()),
        resource_id: user_id.map(|id| id.to_string()),
        summary: details.unwrap_or_else(|| format!("Login attempt for {}", email_for_log)),
        actor_email_override: Some(email_for_log),
        actor_user_id_override: user_id,
        actor_role_override: role,
        method_override: Some("POST"),
        path_override: Some("/api/v1/auth/login"),
        ..Default::default()
    });

    response
}

#[inline]
fn login_block_pool_disabled() -> bool {
    std::env::var_os("DISABLE_LOGIN_BLOCK_POOL").is_some_and(|v| v == "1")
}

async fn verify_password_async(supplied: &str, stored: &str) -> bool {
    if stored.is_empty() || !stored.starts_with("$pbkdf2-") || login_block_pool_disabled() {
        return narayani_auth::verify_password(supplied, stored);
    }
    let sup = supplied.to_owned();
    let sto = stored.to_owned();
    actix_web::web::block(move || narayani_auth::verify_password(&sup, &sto))
        .await
        .unwrap_or(false)
}

async fn hash_password_async(new_password: &str) -> Result<String, String> {
    if login_block_pool_disabled() {
        return narayani_auth::hash_password_pbkdf2(new_password).map_err(|e| e.to_string());
    }
    let pw = new_password.to_owned();
    match actix_web::web::block(move || narayani_auth::hash_password_pbkdf2(&pw)).await {
        Ok(res) => res.map_err(|e| e.to_string()),
        Err(err) => Err(err.to_string()),
    }
}

async fn login_inner(
    credentials: LoginCredentials,
    s_data: web::Data<Arc<ServerData>>,
) -> (HttpResponse, Option<i32>, Option<String>, Option<String>) {
    //remove password from the credentials for logging purposes
    let mut credentials_for_logging = credentials.clone();
    credentials_for_logging.password = None;

    let email_lower = credentials.email.trim().to_ascii_lowercase();
    let supplied_pw_opt = credentials.password.as_deref().filter(|p| !p.is_empty());
    let cached_user = if !email_lower.is_empty() {
        let cache = match s_data.cache.try_read() {
            Ok(g) => g,
            Err(_) => s_data.cache.read().await,
        };
        cache.get_login_user_by_email(&email_lower)
    } else {
        None
    };

    let mut already_verified = false;
    let mut known_mismatch = false;

    let user = match (cached_user, supplied_pw_opt) {
        (Some(cu), Some(pw)) => {
            let cached_stored = cu
                .inner_content
                .as_ref()
                .and_then(|ic| ic.get("password"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            if let Some(ref stored) = cached_stored {
                if verify_password_async(pw, stored).await {
                    already_verified = true;
                    cu
                } else {
                    match s_data.db.find_user_by_email(&credentials.email).await {
                        Ok(Some(db_user)) => {
                            let db_stored = db_user
                                .inner_content
                                .as_ref()
                                .and_then(|ic| ic.get("password"))
                                .and_then(serde_json::Value::as_str);
                            if db_stored == Some(stored.as_str()) {
                                known_mismatch = true;
                            }
                            s_data.cache.write().await.cache_login_user(db_user.clone());
                            db_user
                        }
                        Ok(None) => {
                            return (
                                HttpResponse::NotFound().json(serde_json::json!({
                                    "success": false,
                                    "message": "User not found in all users"
                                })),
                                None,
                                None,
                                Some("User not found".to_string()),
                            );
                        }
                        Err(error) => {
                            eprintln!("Error looking up user by email: {:?}", error);

                            return (
                                HttpResponse::InternalServerError().json(serde_json::json!({
                                    "success": false,
                                    "message": "Database error"
                                })),
                                None,
                                None,
                                Some("Database error reading users".to_string()),
                            );
                        }
                    }
                }
            } else {
                match s_data.db.find_user_by_email(&credentials.email).await {
                    Ok(Some(db_user)) => {
                        s_data.cache.write().await.cache_login_user(db_user.clone());
                        db_user
                    }
                    Ok(None) => {
                        return (
                            HttpResponse::NotFound().json(serde_json::json!({
                                "success": false,
                                "message": "User not found in all users"
                            })),
                            None,
                            None,
                            Some("User not found".to_string()),
                        );
                    }
                    Err(error) => {
                        eprintln!("Error looking up user by email: {:?}", error);

                        return (
                            HttpResponse::InternalServerError().json(serde_json::json!({
                                "success": false,
                                "message": "Database error"
                            })),
                            None,
                            None,
                            Some("Database error reading users".to_string()),
                        );
                    }
                }
            }
        }
        (Some(cu), None) => cu,
        (None, _) => match s_data.db.find_user_by_email(&credentials.email).await {
            Ok(Some(user)) => {
                s_data.cache.write().await.cache_login_user(user.clone());
                user
            }
            Ok(None) => {
                return (
                    HttpResponse::NotFound().json(serde_json::json!({
                        "success": false,
                        "message": "User not found in all users"
                    })),
                    None,
                    None,
                    Some("User not found".to_string()),
                );
            }
            Err(error) => {
                eprintln!("Error looking up user by email: {:?}", error);

                return (
                    HttpResponse::InternalServerError().json(serde_json::json!({
                        "success": false,
                        "message": "Database error"
                    })),
                    None,
                    None,
                    Some("Database error reading users".to_string()),
                );
            }
        },
    };

    let found_user_id = user.id;

    let user_resource = match &user.inner_content {
        Some(inner_content) => inner_content,
        None => {
            return (
                HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": "User resource is missing inner content"
                })),
                found_user_id,
                None,
                Some("User resource missing inner content".to_string()),
            );
        }
    };

    let supplied_password = match credentials.password.as_deref() {
        Some(password) if !password.is_empty() => password,
        _ => {
            return (
                HttpResponse::BadRequest().json(serde_json::json!({
                    "success": false,
                    "message": "Password is required"
                })),
                found_user_id,
                None,
                Some("Password missing".to_string()),
            );
        }
    };

    let stored_password = match user_resource
        .get("password")
        .and_then(serde_json::Value::as_str)
    {
        Some(password) => password,
        None => {
            let reason = "Account has no stored password or credentials could not be verified.";
            let body = crate::permissions::build_unauthorized_body(
                "INVALID_CREDENTIALS",
                reason,
                Some("POST /api/v1/auth/login".to_string()),
                "valid email and password",
            );
            return (
                crate::permissions::unauthorized_response(body),
                found_user_id,
                None,
                Some("Invalid credentials (no stored password)".to_string()),
            );
        }
    };

    if known_mismatch || (!already_verified && !verify_password_async(supplied_password, stored_password).await) {
        let reason = "Email or password is incorrect.";
        let body = crate::permissions::build_unauthorized_body(
            "INVALID_CREDENTIALS",
            reason,
            Some("POST /api/v1/auth/login".to_string()),
            "valid account password",
        );
        return (
            crate::permissions::unauthorized_response(body),
            found_user_id,
            None,
            Some("Invalid credentials mismatch".to_string()),
        );
    }

    let mut response_data = match user_resource.as_object() {
        Some(object) => object.clone(),
        None => {
            return (
                HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": "Invalid user data"
                })),
                found_user_id,
                None,
                Some("Invalid user data".to_string()),
            );
        }
    };

    // Remove the password from the response data to avoid sending it back to the client
    response_data.remove("password");

    let raw_role_str = response_data
        .get("role")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let Some(raw_role_name) = raw_role_str else {
        return (
            HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": "User role is missing"
            })),
            found_user_id,
            None,
            Some("User role missing".to_string()),
        );
    };

    let (role, is_builtin_legacy_role) = if crate::permissions::is_super_admin_role(&raw_role_name) {
        (roles::Roles::SuperAdmin, false)
    } else if raw_role_name == "Admin" {
        (roles::Roles::Admin, true)
    } else if raw_role_name == "Operator" {
        (roles::Roles::Operator, true)
    } else if raw_role_name == "User" {
        (roles::Roles::User, true)
    } else {
        // Custom v1.0 role names (e.g. Cashier, Viewer) map to base Roles::User for route scopes
        // while preserving exact role name in Claims.role_name.
        (roles::Roles::User, false)
    };

    let role_str = raw_role_name.clone();

    let Some(user_id) = user.id else {
        return (
            HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": "User resource is missing id"
            })),
            None,
            Some(role_str),
            Some("User resource missing id".to_string()),
        );
    };

    let is_super_admin = role.is_super_admin() || crate::permissions::is_super_admin_role(&raw_role_name);
    let (assigned_branches, user_has_all_branches) =
        narayani_core::extract_user_sthaniya_branches(&user);
    let effective_all_branches = is_super_admin || user_has_all_branches;

    let explicit_raw_tenant = user_resource
        .get("tenantId")
        .or_else(|| user_resource.get("tenant_id"))
        .and_then(serde_json::Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && !narayani_core::is_all_branches_token(s));

    let setting_branch = if explicit_raw_tenant.is_none()
        || (!effective_all_branches && assigned_branches.is_empty())
    {
        crate::access::get_setting_sangh_branch(&s_data).await
    } else {
        None
    };

    let (effective_branches, effective_sangh_branch, tenant_id) = if effective_all_branches {
        let known_branches = crate::access::collect_all_known_sthaniya_branches(&s_data).await;
        let tid = explicit_raw_tenant
            .or_else(|| {
                if is_super_admin {
                    Some("platform".to_string())
                } else {
                    setting_branch.clone()
                }
            })
            .map(|t| crate::permissions::normalize_tenant_id(&t))
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| "default".to_string());
        (
            known_branches,
            Some(narayani_core::ALL_BRANCHES_SENTINEL.to_string()),
            tid,
        )
    } else {
        let mut branches = assigned_branches;
        if branches.is_empty() {
            if let Some(sb) = setting_branch.clone() {
                for tok in narayani_core::split_sangh_branches(&sb) {
                    if !narayani_core::is_all_branches_token(&tok)
                        && !branches
                            .iter()
                            .any(|e| narayani_core::sangh_branch_token_matches(e, &tok))
                    {
                        branches.push(tok);
                    }
                }
            }
        }
        let primary_branch = branches.first().cloned();
        let joined = (!branches.is_empty()).then(|| branches.join(", "));
        let tid = explicit_raw_tenant
            .or(primary_branch)
            .or(setting_branch)
            .map(|t| crate::permissions::normalize_tenant_id(&t))
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| "default".to_string());
        (branches, joined, tid)
    };

    response_data.insert(
        "allBranches".to_owned(),
        serde_json::json!(effective_all_branches),
    );
    response_data.insert(
        "sthaniyaBranches".to_owned(),
        serde_json::json!(effective_branches),
    );

    let user_branch_id = crate::permissions::resolve_user_branch_id_from_value(&user_resource);
    if let Some(ref bid) = user_branch_id {
        response_data.insert("branchId".to_owned(), serde_json::json!(bid));
    }

    let mut loaded_perm_inner: Option<serde_json::Value> = None;

    if is_super_admin {
        response_data.insert("isSuperAdmin".to_owned(), serde_json::json!(true));
    } else {
        let mut candidate_tenants = vec![tenant_id.clone()];
        for br in &effective_branches {
            let slug = crate::permissions::normalize_tenant_id(br);
            if !slug.is_empty() && !candidate_tenants.contains(&slug) {
                candidate_tenants.push(slug);
            }
        }

        let (
            cached_policy,
            policy_known_missing,
            cached_override,
            override_known_missing,
            cached_legacy_perm,
            permissions_hydrated,
        ) = {
            let cache = s_data.cache.read().await;
            let hydrated = cache.is_permissions_hydrated();
            let policy = candidate_tenants
                .iter()
                .find_map(|tid| cache.get_role_policy(tid, &raw_role_name).cloned());
            let policy_missing = policy.is_some()
                || hydrated
                || candidate_tenants
                    .iter()
                    .all(|tid| cache.is_role_policy_known_missing(tid, &raw_role_name));
            let ovr = candidate_tenants
                .iter()
                .find_map(|tid| cache.get_user_permission_override(tid, user_id).cloned());
            let ovr_missing = ovr.is_some()
                || hydrated
                || candidate_tenants
                    .iter()
                    .all(|tid| cache.is_user_override_known_missing(tid, user_id));
            let legacy = cache
                .get_cached_legacy_permission(user_id)
                .map(|opt| opt.cloned());
            (policy, policy_missing, ovr, ovr_missing, legacy, hydrated)
        };

        let role_policy = match cached_policy {
            Some(p) => Some(p),
            None if policy_known_missing => None,
            None => {
                let mut found = None;
                let mut missing_tids = Vec::new();
                for tid in &candidate_tenants {
                    match crate::permissions::find_role_policy_in_db(
                        &s_data.db,
                        tid,
                        &raw_role_name,
                    )
                    .await
                    {
                        Ok(Some(p)) => {
                            found = Some(p);
                            break;
                        }
                        Ok(None) => missing_tids.push(tid.clone()),
                        Err(_) => {}
                    }
                }
                if found.is_some() || !missing_tids.is_empty() {
                    let mut cache = s_data.cache.write().await;
                    if let Some(ref p) = found {
                        cache.upsert_role_policy(p.clone());
                    }
                    for tid in missing_tids {
                        cache.mark_role_policy_missing(&tid, &raw_role_name);
                    }
                }
                found
            }
        };

        let user_override = match cached_override {
            Some(o) => Some(o),
            None if override_known_missing => None,
            None => {
                let mut found = None;
                let mut missing_tids = Vec::new();
                for tid in &candidate_tenants {
                    match crate::permissions::find_user_override_in_db(
                        &s_data.db,
                        tid,
                        user_id,
                    )
                    .await
                    {
                        Ok(Some(o)) => {
                            found = Some(o);
                            break;
                        }
                        Ok(None) => missing_tids.push(tid.clone()),
                        Err(_) => {}
                    }
                }
                if found.is_some() || !missing_tids.is_empty() {
                    let mut cache = s_data.cache.write().await;
                    if let Some(ref o) = found {
                        cache.upsert_user_permission_override(o.clone());
                    }
                    for tid in missing_tids {
                        cache.mark_user_override_missing(&tid, user_id);
                    }
                }
                found
            }
        };

        if let Some(ref policy) = role_policy {
            if let Ok(pol_json) = serde_json::to_value(policy) {
                response_data.insert("permissionPolicy".to_owned(), pol_json);
            }
            if let Ok(pr_json) = serde_json::to_value(policy.to_database_resource()) {
                response_data.insert("permissionResource".to_owned(), pr_json);
            }
            loaded_perm_inner = if let Some(cached_opt) = cached_legacy_perm {
                cached_opt.and_then(|user_perm| serde_json::to_value(&user_perm.inner_content).ok())
            } else if permissions_hydrated {
                None
            } else {
                match crate::access::find_permission_by_user_id_in_db(&s_data.db, user_id).await {
                    Ok(Some(user_perm)) => {
                        let val = serde_json::to_value(&user_perm.inner_content).ok();
                        s_data
                            .cache
                            .write()
                            .await
                            .cache_legacy_permission_read(user_id, Some(user_perm.to_database_resource()));
                        val
                    }
                    Ok(None) => {
                        s_data
                            .cache
                            .write()
                            .await
                            .cache_legacy_permission_read(user_id, None);
                        None
                    }
                    Err(_) => None,
                }
            };
        } else if user_override.is_none() && is_builtin_legacy_role {
            let permission_resource =
                match crate::access::load_permission_on_login(&s_data, &user, &role).await {
                    Ok(perm) => perm,
                    Err(error) => {
                        eprintln!("Failed to load PermissionResource on login: {}", error);
                        return (
                            HttpResponse::InternalServerError().json(serde_json::json!({
                                "success": false,
                                "message": "Failed to load user permissions"
                            })),
                            Some(user_id),
                            Some(role_str),
                            Some("Failed to load user permissions".to_string()),
                        );
                    }
                };
            loaded_perm_inner = serde_json::to_value(&permission_resource.inner_content).ok();
            if let Ok(perm_json) = serde_json::to_value(&permission_resource) {
                response_data.insert("permissionResource".to_owned(), perm_json);
            }
        }

        if role_policy.is_some()
            || user_override.is_some()
            || crate::permissions::synthesize_safe_role_baseline(&tenant_id, &raw_role_name).is_some()
        {
            let eff = crate::permissions::resolve_effective_policy(
                &tenant_id,
                Some(user_id),
                &raw_role_name,
                user_branch_id.as_deref(),
                role_policy.as_ref().map(|r| &r.inner_content),
                user_override.as_ref().map(|o| &o.inner_content),
            );
            if let Ok(eff_json) = serde_json::to_value(&eff) {
                response_data.insert("effectivePermissions".to_owned(), eff_json);
            }
        }
    }

    let allowed_routes = if is_super_admin {
        None
    } else {
        extract_allowed_routes_from_user_and_perm(&user_resource, loaded_perm_inner.as_ref())
    };
    if let Some(ref routes) = allowed_routes {
        response_data.insert("allowedRoutes".to_owned(), serde_json::json!(routes));
    }

    let token = match auth::create_jwt_with_tenant_routes_and_branch(
        &credentials.email,
        &role,
        Some(user_id),
        Some(raw_role_name),
        Some(tenant_id.clone()),
        effective_sangh_branch.clone(),
        allowed_routes,
        user_branch_id,
    ) {
        Ok(token) => token,
        Err(error) => {
            eprintln!("Failed to create RS512 JWT: {:?}", error);

            return (
                HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": "Failed to create JWT"
                })),
                Some(user_id),
                Some(role_str),
                Some("Failed to create JWT".to_string()),
            );
        }
    };

    response_data
        .entry("id".to_owned())
        .or_insert_with(|| serde_json::json!(user_id));
    response_data
        .entry("tenantId".to_owned())
        .or_insert_with(|| serde_json::json!(tenant_id));
    if let Some(sb) = effective_sangh_branch {
        response_data.insert("sanghBranch".to_owned(), serde_json::json!(sb));
    }
    response_data.insert(
        "token".to_owned(),
        serde_json::Value::String(token),
    );

    (
        HttpResponse::Ok().json(response_data),
        Some(user_id),
        Some(role_str),
        Some("Login succeeded".to_string()),
    )
}

fn parse_allowed_routes_array(val: Option<&serde_json::Value>) -> Option<Vec<String>> {
    let arr = val?.as_array()?;
    let routes: Vec<String> = arr
        .iter()
        .filter_map(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    (!routes.is_empty()).then_some(routes)
}

fn extract_allowed_routes_from_user_and_perm(
    user_inner: &serde_json::Value,
    perm_inner: Option<&serde_json::Value>,
) -> Option<Vec<String>> {
    if let Some(perm) = perm_inner {
        if let Some(routes) = perm
            .get("userPermissions")
            .or_else(|| perm.get("user_permissions"))
            .and_then(|up| up.get("allowedRoutes").or_else(|| up.get("allowed_routes")))
            .and_then(|v| parse_allowed_routes_array(Some(v)))
        {
            return Some(routes);
        }
    }
    user_inner
        .get("allowedRoutes")
        .or_else(|| user_inner.get("allowed_routes"))
        .or_else(|| {
            user_inner
                .get("userPermissions")
                .or_else(|| user_inner.get("user_permissions"))
                .and_then(|up| up.get("allowedRoutes").or_else(|| up.get("allowed_routes")))
        })
        .and_then(|v| parse_allowed_routes_array(Some(v)))
}

#[derive(Deserialize, Debug, Clone)]
pub struct ForgotPasswordRequest {
    pub email: String,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ResetPasswordRequest {
    pub email: String,
    pub token: String,
    pub new_password: String,
}

#[derive(Debug, Clone)]
struct ResetTokenRecord {
    token_hash: String,
    user_id: i32,
    expires_at: i64,
    used: bool,
}

#[derive(Default)]
struct PasswordResetStore {
    by_email: std::collections::HashMap<String, ResetTokenRecord>,
    rate_limit: std::collections::HashMap<String, Vec<i64>>,
    #[cfg(test)]
    last_plain_token: std::collections::HashMap<String, String>,
}

static PASSWORD_RESET_STORE: std::sync::OnceLock<std::sync::Mutex<PasswordResetStore>> =
    std::sync::OnceLock::new();

fn password_reset_store() -> &'static std::sync::Mutex<PasswordResetStore> {
    PASSWORD_RESET_STORE.get_or_init(|| std::sync::Mutex::new(PasswordResetStore::default()))
}

const RESET_TOKEN_TTL_SECS: i64 = 15 * 60;
const RESET_RATE_LIMIT_WINDOW_SECS: i64 = 15 * 60;
const RESET_RATE_LIMIT_MAX_PER_WINDOW: usize = 5;

#[cfg(test)]
pub fn peek_last_test_reset_token(email: &str) -> Option<String> {
    let key = email.trim().to_ascii_lowercase();
    password_reset_store()
        .lock()
        .ok()
        .and_then(|g| g.last_plain_token.get(&key).cloned())
}

pub async fn forgot_password(
    payload: web::Json<ForgotPasswordRequest>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let generic_resp = HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "message": "If an account exists for this email, password reset instructions have been sent.",
        "tokenRequired": true
    }));
    let delivery_not_configured = |msg: &str| {
        HttpResponse::NotImplemented().json(serde_json::json!({
            "success": false,
            "code": "DELIVERY_NOT_CONFIGURED",
            "message": msg,
        }))
    };

    // BE-28: Check whether SMS is explicitly configured (do NOT treat SmsConfig's hardcoded
    // fallback API key as a live configured delivery channel).
    let env_sms_configured = std::env::var("SMS_API_KEY")
        .ok()
        .is_some_and(|v| !v.trim().is_empty());
    let has_explicit_sms_setting =
        |s: Option<&crate::settings::SmsNotificationSettings>| -> bool {
            s.is_some_and(|cfg| {
                cfg.enabled
                    && (!cfg.api_key.trim().is_empty() || env_sms_configured)
            })
        };

    let email_trimmed = payload.email.trim().to_string();
    if email_trimmed.is_empty() {
        let global_sms = crate::sms::find_sms_notification_settings_in_server_data_for_tenant(
            &s_data,
            &narayani_core::TenantContext::super_admin(None),
        )
        .await;
        if !env_sms_configured && !has_explicit_sms_setting(global_sms.as_ref()) {
            return delivery_not_configured(
                "Password reset delivery (SMS/email) is not configured. Please contact your administrator.",
            );
        }
        return generic_resp;
    }
    let email_lower = email_trimmed.to_ascii_lowercase();
    let now = chrono::Utc::now().timestamp();

    let user_opt = {
        let cached = s_data.cache.read().await.get_login_user_by_email(&email_lower);
        match cached {
            Some(u) => Some(u),
            None => s_data
                .db
                .find_user_by_email(&email_trimmed)
                .await
                .ok()
                .flatten(),
        }
    };

    let Some(user) = user_opt else {
        let global_sms = crate::sms::find_sms_notification_settings_in_server_data_for_tenant(
            &s_data,
            &narayani_core::TenantContext::super_admin(None),
        )
        .await;
        if !env_sms_configured && !has_explicit_sms_setting(global_sms.as_ref()) {
            return delivery_not_configured(
                "Password reset delivery (SMS/email) is not configured. Please contact your administrator.",
            );
        }
        return generic_resp;
    };
    let Some(user_id) = user.id else {
        return generic_resp;
    };

    let tenant_ctx = narayani_core::extract_sangh_branch_from_resource(&user)
        .map(|b| narayani_core::TenantContext::tenant(b))
        .unwrap_or_else(|| narayani_core::TenantContext::super_admin(None));
    let setting_sms =
        crate::sms::find_sms_notification_settings_in_server_data_for_tenant(&s_data, &tenant_ctx)
            .await;
    let sms_configured = match setting_sms.as_ref() {
        Some(s) => s.enabled && (!s.api_key.trim().is_empty() || env_sms_configured),
        None => env_sms_configured,
    };
    if !sms_configured {
        return delivery_not_configured(
            "Password reset delivery (SMS/email) is not configured. Please contact your administrator.",
        );
    }

    let phone_opt = user.inner_content.as_ref().and_then(|ic| {
        ic.get("phone")
            .or_else(|| ic.get("mobile"))
            .or_else(|| ic.get("contactNumber"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && narayani_core::is_valid_nepal_mobile_phone(s))
            .map(String::from)
    });
    let Some(phone) = phone_opt else {
        return delivery_not_configured(
            "No valid mobile phone number is configured for this account. Please contact your administrator.",
        );
    };

    let plain_token = match narayani_auth::generate_reset_token() {
        Ok(t) => t,
        Err(_) => {
            return delivery_not_configured(
                "Failed to generate password reset code. Please contact your administrator.",
            );
        }
    };
    let token_hash = narayani_auth::hash_reset_token(&plain_token);

    let rate_allowed = {
        let mut guard = match password_reset_store().lock() {
            Ok(g) => g,
            Err(_) => {
                return delivery_not_configured(
                    "Password reset service is temporarily unavailable.",
                );
            }
        };
        let hits = guard.rate_limit.entry(email_lower.clone()).or_default();
        hits.retain(|&ts| now - ts <= RESET_RATE_LIMIT_WINDOW_SECS);
        if hits.len() >= RESET_RATE_LIMIT_MAX_PER_WINDOW {
            false
        } else {
            hits.push(now);
            true
        }
    };

    if !rate_allowed {
        return generic_resp;
    }

    let cfg = crate::sms::SmsConfig::from_setting_or_env(setting_sms.as_ref());
    let msg = format!(
        "Your password reset code is: {}. It expires in 15 minutes.",
        plain_token
    );
    if let Err(err) = crate::sms::SmsClient::new(cfg)
        .send_raw(&phone, &msg, None)
        .await
    {
        return delivery_not_configured(&format!(
            "Password reset SMS could not be delivered ({}). Please contact your administrator.",
            err
        ));
    }

    if let Ok(mut guard) = password_reset_store().lock() {
        guard.by_email.insert(
            email_lower.clone(),
            ResetTokenRecord {
                token_hash,
                user_id,
                expires_at: now + RESET_TOKEN_TTL_SECS,
                used: false,
            },
        );
        #[cfg(test)]
        guard
            .last_plain_token
            .insert(email_lower.clone(), plain_token.clone());
    }

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: None,
        category: crate::audit::AuditCategory::Auth,
        action: crate::audit::AuditAction::PasswordResetRequest,
        status_code: 200,
        started_at: Some(started_at),
        resource_name: Some("UserResource".to_string()),
        resource_id: Some(user_id.to_string()),
        summary: format!("Password reset requested for {}", email_lower),
        actor_email_override: Some(email_lower),
        actor_user_id_override: Some(user_id),
        method_override: Some("POST"),
        path_override: Some("/api/v1/auth/forgot-password"),
        ..Default::default()
    });

    generic_resp
}

pub async fn reset_password(
    payload: web::Json<ResetPasswordRequest>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let email_trimmed = payload.email.trim().to_string();
    let email_lower = email_trimmed.to_ascii_lowercase();
    let token_trimmed = payload.token.trim();

    if email_lower.is_empty() || token_trimmed.is_empty() || payload.new_password.len() < 6 {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "code": "INVALID_RESET_REQUEST",
            "message": "Valid email, reset token, and newPassword (min 6 characters) are required."
        }));
    }

    let now = chrono::Utc::now().timestamp();
    let supplied_hash = narayani_auth::hash_reset_token(token_trimmed);
    let verified_user_id = {
        let mut guard = match password_reset_store().lock() {
            Ok(g) => g,
            Err(_) => {
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "success": false,
                    "message": "Reset store unavailable"
                }));
            }
        };
        let Some(rec) = guard.by_email.get_mut(&email_lower) else {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "code": "INVALID_OR_EXPIRED_RESET_TOKEN",
                "message": "Reset token is invalid or has expired."
            }));
        };
        if rec.used
            || now > rec.expires_at
            || !narayani_auth::constant_time_eq_str(&rec.token_hash, &supplied_hash)
        {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "code": "INVALID_OR_EXPIRED_RESET_TOKEN",
                "message": "Reset token is invalid or has expired."
            }));
        }
        rec.used = true;
        rec.user_id
    };

    let mut user_res = match s_data
        .db
        .read_resource(narayani_core::ResourceName::UserResource, verified_user_id)
        .await
    {
        Ok(u) if u.id.is_some() => u,
        _ => match s_data.cache.read().await.get_login_user_by_email(&email_lower) {
            Some(u) => u,
            None => {
                return HttpResponse::NotFound().json(serde_json::json!({
                    "success": false,
                    "code": "USER_NOT_FOUND",
                    "message": "User account not found."
                }));
            }
        },
    };

    let hashed_pw = match hash_password_async(&payload.new_password).await {
        Ok(h) => h,
        Err(err) => {
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "success": false,
                "message": format!("Failed to hash password: {err}")
            }));
        }
    };

    if let Some(ref mut ic) = user_res.inner_content {
        if let Some(map) = ic.as_object_mut() {
            map.insert("password".to_string(), serde_json::Value::String(hashed_pw));
        }
    }

    if let Err(err) = s_data
        .db
        .update_resource(
            narayani_core::ResourceName::UserResource,
            verified_user_id,
            &user_res,
        )
        .await
    {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "success": false,
            "message": format!("Failed to update user password: {err:?}")
        }));
    }

    {
        let mut cache = s_data.cache.write().await;
        cache.upsert_user_in_directory(user_res.clone());
        cache.write(
            narayani_core::ResourceName::UserResource,
            verified_user_id,
            user_res,
        );
    }

    crate::access::revoke_user_sessions_before(verified_user_id, now);
    let _ = crate::access::destroy_permission_on_logout(&s_data, Some(verified_user_id), None).await;

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: None,
        category: crate::audit::AuditCategory::Auth,
        action: crate::audit::AuditAction::PasswordReset,
        status_code: 200,
        started_at: Some(started_at),
        resource_name: Some("UserResource".to_string()),
        resource_id: Some(verified_user_id.to_string()),
        summary: format!("Password reset completed for {}", email_lower),
        actor_email_override: Some(email_lower),
        actor_user_id_override: Some(verified_user_id),
        method_override: Some("POST"),
        path_override: Some("/api/v1/auth/reset-password"),
        ..Default::default()
    });

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "message": "Password reset successfully"
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_login_credentials_deserialization_with_password() {
        let json = r#"{"email": "admin@example.com", "password": "password123"}"#;
        let creds: LoginCredentials = serde_json::from_str(json).expect("Deserialization failed");
        assert_eq!(creds.email, "admin@example.com");
        assert_eq!(creds.password, Some("password123".to_string()));
    }

    #[test]
    fn test_login_credentials_deserialization_without_password() {
        let json = r#"{"email": "admin@example.com"}"#;
        let creds: LoginCredentials = serde_json::from_str(json).expect("Deserialization failed");
        assert_eq!(creds.email, "admin@example.com");
        assert_eq!(creds.password, None);
    }

    #[test]
    fn test_login_credentials_deserialization_null_password() {
        let json = r#"{"email": "admin@example.com", "password": null}"#;
        let creds: LoginCredentials = serde_json::from_str(json).expect("Deserialization failed");
        assert_eq!(creds.email, "admin@example.com");
        assert_eq!(creds.password, None);
    }

    #[test]
    fn test_login_credentials_clone() {
        let creds = LoginCredentials {
            email: "user@example.com".to_string(),
            password: Some("secret".to_string()),
        };
        let creds_clone = creds.clone();
        assert_eq!(creds.email, creds_clone.email);
        assert_eq!(creds.password, creds_clone.password);
    }

    #[actix_web::test]
    async fn test_login_emits_async_audit_logs_for_success_and_failure() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        let unique_email = format!("login-audit-{}@test.com", crate::log::generate_action_log_id());
        let secret_password = "LoginSecretPass!888";
        state.seed(
            crate::resource::ResourceName::UserResource,
            crate::resource::DatabaseResource {
                id: Some(715),
                resource_name: Some(crate::resource::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": unique_email,
                    "password": secret_password,
                    "role": "Operator",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let missing_email = format!("missing-{}@test.com", crate::log::generate_action_log_id());
        let resp_missing = login(
            web::Json(LoginCredentials {
                email: missing_email.clone(),
                password: Some("whatever".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_missing.status(), actix_web::http::StatusCode::NOT_FOUND);

        let resp_bad_pw = login(
            web::Json(LoginCredentials {
                email: unique_email.clone(),
                password: Some("WrongPassword".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_bad_pw.status(), actix_web::http::StatusCode::UNAUTHORIZED);

        let resp_ok = login(
            web::Json(LoginCredentials {
                email: unique_email.clone(),
                password: Some(secret_password.to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ok.status(), actix_web::http::StatusCode::OK);

        crate::log::flush_action_logs().await;

        let all = crate::log::get_action_logs_by_action(crate::log::ResourceActionKind::Login);

        let missing_log = all
            .iter()
            .find(|e| e.performed_by.as_deref() == Some(missing_email.as_str()))
            .expect("missing user login attempt should be logged");
        assert_eq!(missing_log.status_code, 404);
        assert!(!missing_log.success);

        let bad_pw_log = all
            .iter()
            .find(|e| {
                e.performed_by.as_deref() == Some(unique_email.as_str()) && e.status_code == 401
            })
            .expect("wrong password login attempt should be logged");
        assert!(!bad_pw_log.success);
        assert_eq!(bad_pw_log.user_id, Some(715));

        let ok_log = all
            .iter()
            .find(|e| {
                e.performed_by.as_deref() == Some(unique_email.as_str()) && e.status_code == 200
            })
            .expect("successful login should be logged");
        assert!(ok_log.success);
        assert_eq!(ok_log.user_id, Some(715));
        assert_eq!(ok_log.role.as_deref(), Some("Operator"));

        for entry in [missing_log, bad_pw_log, ok_log] {
            let serialized = serde_json::to_string(entry).unwrap();
            assert!(!serialized.contains(secret_password));
        }
    }

    #[actix_web::test]
    async fn test_login_supports_custom_cashier_and_super_admin_roles_with_tenant_policy() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            crate::resource::ResourceName::SettingResource,
            crate::resource::DatabaseResource {
                id: Some(1),
                resource_name: Some(crate::resource::ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            crate::resource::ResourceName::UserResource,
            crate::resource::DatabaseResource {
                id: Some(901),
                resource_name: Some(crate::resource::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "cashier901@test.com",
                    "password": "pw",
                    "role": "Cashier",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            crate::resource::ResourceName::UserResource,
            crate::resource::DatabaseResource {
                id: Some(902),
                resource_name: Some(crate::resource::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "root902@platform.com",
                    "password": "pw",
                    "role": "SuperAdmin"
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

        crate::permissions::create_role_policy_in_db(
            &s_data,
            crate::permissions::default_cashier_policy("loadboard-sthaniya", vec![1, 2], Some(1)),
            None,
        )
        .await
        .unwrap();

        let resp_cashier = login(
            web::Json(LoginCredentials {
                email: "cashier901@test.com".to_string(),
                password: Some("pw".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_cashier.status(), actix_web::http::StatusCode::OK);
        let body_cashier: serde_json::Value = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_cashier.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let token_cashier = body_cashier["token"].as_str().unwrap();
        let claims_cashier = auth::verify_jwt(token_cashier).unwrap();
        assert_eq!(claims_cashier.effective_role_name(), "Cashier");
        assert_eq!(
            claims_cashier.tenant_id.as_deref(),
            Some("loadboard-sthaniya")
        );
        assert_eq!(
            body_cashier["permissionPolicy"]["inner_content"]["role"],
            "Cashier"
        );

        let resp_super = login(
            web::Json(LoginCredentials {
                email: "root902@platform.com".to_string(),
                password: Some("pw".to_string()),
            }),
            s_data,
        )
        .await;
        assert_eq!(resp_super.status(), actix_web::http::StatusCode::OK);
        let body_super: serde_json::Value = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_super.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_super["isSuperAdmin"], true);
        let claims_super = auth::verify_jwt(body_super["token"].as_str().unwrap()).unwrap();
        assert_eq!(claims_super.effective_role_name(), "SuperAdmin");
    }

    #[actix_web::test]
    async fn test_login_embeds_all_branches_and_allowed_routes_from_permission_resource() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            crate::resource::ResourceName::UserResource,
            crate::resource::DatabaseResource {
                id: Some(903),
                resource_name: Some(crate::resource::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "name": "lodbod integrations",
                    "email": "admin@lodbodintegration.com",
                    "password": "lodbodtest@123",
                    "role": "Operator",
                    "allBranches": true,
                    "sanghBranch": "all"
                })),
                external_content: None,
                sangh_branch: Some("all".to_string()),
            },
        );
        state.seed(
            crate::resource::ResourceName::PermissionResource,
            crate::resource::DatabaseResource {
                id: Some(904),
                resource_name: Some(crate::resource::ResourceName::PermissionResource),
                inner_content: Some(serde_json::json!({
                    "userId": 903,
                    "userRole": "Operator",
                    "sthaniyaBranch": "all",
                    "Allowed": [],
                    "userPermissions": {
                        "allowedRoutes": ["/api/integrations/lodbod/"]
                    }
                })),
                external_content: None,
                sangh_branch: Some("all".to_string()),
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let resp = login(
            web::Json(LoginCredentials {
                email: "admin@lodbodintegration.com".to_string(),
                password: Some("lodbodtest@123".to_string()),
            }),
            s_data,
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &actix_web::body::to_bytes(resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(body["allBranches"], true);
        assert_eq!(
            body["allowedRoutes"],
            serde_json::json!(["/api/integrations/lodbod/"])
        );
        let claims = auth::verify_jwt(body["token"].as_str().unwrap()).unwrap();
        assert!(claims.has_all_branches());
        assert!(claims.allows_route("/api/integrations/lodbod/v1/vehicles/billing-details"));
        assert!(!claims.allows_route("/api/v1/dashboard/statistics"));
    }

    #[actix_web::test]
    async fn test_forgot_and_reset_password_pbkdf2_single_use_and_session_revocation() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sms_srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let body = "SMS-SHOOT-ID/RESET-OK-1";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            narayani_core::ResourceName::SettingResource,
            narayani_core::DatabaseResource {
                id: Some(1),
                resource_name: Some(narayani_core::ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": "Branch A",
                    "notifications": {
                        "sms": {
                            "enabled": true,
                            "provider": "samayasms",
                            "baseUrl": format!("http://{}", addr),
                            "apiKey": "test-explicit-sms-key",
                            "senderId": "TEST"
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            narayani_core::ResourceName::UserResource,
            narayani_core::DatabaseResource {
                id: Some(77),
                resource_name: Some(narayani_core::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "resetuser@example.com",
                    "name": "Reset User",
                    "phone": "9841234567",
                    "password": "oldpassword123",
                    "role": "USER",
                    "sanghBranch": "Branch A",
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        // 1. Login with old plaintext password works and captures pre-reset JWT
        let login_old = login(
            web::Json(LoginCredentials {
                email: "resetuser@example.com".to_string(),
                password: Some("oldpassword123".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(login_old.status(), actix_web::http::StatusCode::OK);
        let old_body: serde_json::Value = serde_json::from_slice(
            &actix_web::body::to_bytes(login_old.into_body()).await.unwrap(),
        )
        .unwrap();
        let old_claims = auth::verify_jwt(old_body["token"].as_str().unwrap()).unwrap();

        // 2. When SMS is explicitly configured, unknown email returns 501 if global setting missing
        //    or 200 generic if global setting exists; known email sends SMS & stores token.
        let fp_known = forgot_password(
            web::Json(ForgotPasswordRequest {
                email: "resetuser@example.com".to_string(),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(fp_known.status(), actix_web::http::StatusCode::OK);
        let _ = sms_srv.await;
        let token = peek_last_test_reset_token("resetuser@example.com").expect("token generated");

        // 3. Reset password succeeds, stores PBKDF2 hash, revokes prior JWT
        let rp = reset_password(
            web::Json(ResetPasswordRequest {
                email: "resetuser@example.com".to_string(),
                token: token.clone(),
                new_password: "newStrongPassword!9".to_string(),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(rp.status(), actix_web::http::StatusCode::OK);
        assert!(crate::access::is_user_session_revoked(
            old_claims.user_id,
            old_claims.iat
        ));

        let stored_pw = s_data
            .cache
            .read()
            .await
            .read(narayani_core::ResourceName::UserResource, 77)
            .and_then(|u| u.inner_content)
            .and_then(|ic| ic.get("password").and_then(serde_json::Value::as_str).map(String::from))
            .unwrap();
        assert!(stored_pw.starts_with("pbkdf2_sha256$"));

        // 4. Token reuse is rejected
        let rp_reuse = reset_password(
            web::Json(ResetPasswordRequest {
                email: "resetuser@example.com".to_string(),
                token,
                new_password: "anotherPassword!1".to_string(),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(rp_reuse.status(), actix_web::http::StatusCode::BAD_REQUEST);

        // 5. Old password rejected, new password accepted
        let login_fail = login(
            web::Json(LoginCredentials {
                email: "resetuser@example.com".to_string(),
                password: Some("oldpassword123".to_string()),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(login_fail.status(), actix_web::http::StatusCode::UNAUTHORIZED);

        let login_ok = login(
            web::Json(LoginCredentials {
                email: "resetuser@example.com".to_string(),
                password: Some("newStrongPassword!9".to_string()),
            }),
            s_data,
        )
        .await;
        assert_eq!(login_ok.status(), actix_web::http::StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_forgot_password_returns_501_without_storing_token_when_delivery_unavailable() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            narayani_core::ResourceName::UserResource,
            narayani_core::DatabaseResource {
                id: Some(88),
                resource_name: Some(narayani_core::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "nophone@example.com",
                    "name": "No Phone User",
                    "password": "pw",
                    "role": "USER",
                    "sanghBranch": "Branch Z",
                })),
                external_content: None,
                sangh_branch: Some("Branch Z".to_string()),
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let resp_unconfigured = forgot_password(
            web::Json(ForgotPasswordRequest {
                email: "nophone@example.com".to_string(),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            resp_unconfigured.status(),
            actix_web::http::StatusCode::NOT_IMPLEMENTED
        );
        assert!(peek_last_test_reset_token("nophone@example.com").is_none());

        // Seed explicit SMS setting, still no phone on user -> 501, no token stored
        s_data.cache.write().await.write(
            narayani_core::ResourceName::SettingResource,
            10,
            narayani_core::DatabaseResource {
                id: Some(10),
                resource_name: Some(narayani_core::ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": "Branch Z",
                    "notifications": {
                        "sms": {
                            "enabled": true,
                            "provider": "samayasms",
                            "baseUrl": "http://127.0.0.1:9",
                            "apiKey": "explicit-key",
                            "senderId": "TEST"
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Branch Z".to_string()),
            },
        );
        let resp_no_phone = forgot_password(
            web::Json(ForgotPasswordRequest {
                email: "nophone@example.com".to_string(),
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(
            resp_no_phone.status(),
            actix_web::http::StatusCode::NOT_IMPLEMENTED
        );
        assert!(peek_last_test_reset_token("nophone@example.com").is_none());

        // Add valid phone pointing at unreachable port -> send fails -> 501, no token stored
        s_data.cache.write().await.write(
            narayani_core::ResourceName::UserResource,
            88,
            narayani_core::DatabaseResource {
                id: Some(88),
                resource_name: Some(narayani_core::ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "nophone@example.com",
                    "name": "No Phone User",
                    "phone": "9841234568",
                    "password": "pw",
                    "role": "USER",
                    "sanghBranch": "Branch Z",
                })),
                external_content: None,
                sangh_branch: Some("Branch Z".to_string()),
            },
        );
        let resp_fail = forgot_password(
            web::Json(ForgotPasswordRequest {
                email: "nophone@example.com".to_string(),
            }),
            s_data,
        )
        .await;
        assert_eq!(
            resp_fail.status(),
            actix_web::http::StatusCode::NOT_IMPLEMENTED
        );
        assert!(peek_last_test_reset_token("nophone@example.com").is_none());
    }
}


