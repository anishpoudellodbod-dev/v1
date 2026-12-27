use crate::{
    auth, permissions,
    roles::{RoleMask, Roles},
};

use actix_web::{
    dev::{forward_ready, Service, ServiceRequest, ServiceResponse, Transform},
    http::{header::AUTHORIZATION, StatusCode},
    Error, HttpMessage, HttpResponse, ResponseError,
};
use std::fmt;

use futures_util::future::{ready, Either, Ready};

#[derive(Debug)]
struct MiddlewareAuthError {
    status: StatusCode,
    body: permissions::AccessDeniedBody,
}

impl fmt::Display for MiddlewareAuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.body.message)
    }
}

impl ResponseError for MiddlewareAuthError {
    fn status_code(&self) -> StatusCode {
        self.status
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status).json(&self.body)
    }
}

/// Authentication and role-authorization middleware.
#[derive(Clone, Copy)]
pub struct AuthMiddleware {
    required_roles: Option<RoleMask>,
}

impl AuthMiddleware {
    /// Requires a valid JWT, but does not require a specific role.
    #[inline]
    pub const fn new() -> Self {
        Self {
            required_roles: None,
        }
    }

    /// Requires a valid JWT and one specific role.
    #[inline]
    pub const fn with_role(role: Roles) -> Self {
        Self {
            required_roles: Some(role.mask()),
        }
    }

    /// Requires a valid JWT and at least one of the supplied roles.
    #[inline]
    pub fn with_roles(roles: &[Roles]) -> Self {
        let mut mask = RoleMask::EMPTY;
        for role in roles {
            mask = mask.union(role.mask());
        }
        Self {
            required_roles: Some(mask),
        }
    }
}

impl Default for AuthMiddleware {
    fn default() -> Self {
        Self::new()
    }
}

/// Service created by `AuthMiddleware`.
pub struct AuthMiddlewareService<S> {
    service: S,
    required_roles: Option<RoleMask>,
}

impl<S, B> Transform<S, ServiceRequest> for AuthMiddleware
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type InitError = ();
    type Transform = AuthMiddlewareService<S>;
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(AuthMiddlewareService {
            service,
            required_roles: self.required_roles,
        }))
    }
}

#[inline]
fn extract_bearer_token(req: &ServiceRequest) -> Option<&str> {
    let raw = req.headers().get(AUTHORIZATION)?.as_bytes();
    let after_prefix = raw.strip_prefix(b"Bearer ")?;
    let trimmed = after_prefix.trim_ascii();
    if trimmed.is_empty() {
        return None;
    }
    std::str::from_utf8(trimmed).ok()
}

#[cold]
#[inline(never)]
fn roles_from_mask(mask: RoleMask) -> Vec<Roles> {
    let mut out = Vec::with_capacity(4);
    for role in [Roles::User, Roles::Admin, Roles::Operator, Roles::SuperAdmin] {
        if mask.contains(role.mask()) {
            out.push(role);
        }
    }
    out
}

#[cold]
#[inline(never)]
fn err_missing_auth(req: &ServiceRequest) -> Error {
    Error::from(MiddlewareAuthError {
        status: StatusCode::UNAUTHORIZED,
        body: permissions::build_unauthorized_body(
            "MISSING_AUTH_HEADER",
            "Missing or invalid 'Authorization: Bearer <token>' header.",
            Some(format!("{} {}", req.method(), req.path())),
            "authenticated Bearer token",
        ),
    })
}

#[cold]
#[inline(never)]
fn err_token_revoked(req: &ServiceRequest) -> Error {
    Error::from(MiddlewareAuthError {
        status: StatusCode::UNAUTHORIZED,
        body: permissions::build_unauthorized_body(
            "TOKEN_REVOKED",
            "Session token has been logged out or revoked.",
            Some(format!("{} {}", req.method(), req.path())),
            "active authenticated session (please log in again)",
        ),
    })
}

#[cold]
#[inline(never)]
fn err_invalid_jwt(req: &ServiceRequest, error: &jsonwebtoken::errors::Error) -> Error {
    eprintln!("JWT verification failed: {error:?}");
    Error::from(MiddlewareAuthError {
        status: StatusCode::UNAUTHORIZED,
        body: permissions::build_unauthorized_body(
            "INVALID_OR_EXPIRED_TOKEN",
            "Authentication token is invalid or has expired.",
            Some(format!("{} {}", req.method(), req.path())),
            "valid non-expired Bearer token",
        ),
    })
}

#[cold]
#[inline(never)]
fn err_session_revoked(req: &ServiceRequest) -> Error {
    Error::from(MiddlewareAuthError {
        status: StatusCode::UNAUTHORIZED,
        body: permissions::build_unauthorized_body(
            "SESSION_REVOKED",
            "Session has been revoked due to password reset or security action.",
            Some(format!("{} {}", req.method(), req.path())),
            "valid non-revoked Bearer token",
        ),
    })
}

#[cold]
#[inline(never)]
fn err_route_denied(req: &ServiceRequest, claims: &auth::Claims) -> Error {
    let current_role = claims.effective_role_name();
    let allowed = claims.allowed_routes.as_deref().unwrap_or(&[]);
    let endpoint = format!("{} {}", req.method(), req.path());
    Error::from(MiddlewareAuthError {
        status: StatusCode::FORBIDDEN,
        body: permissions::build_route_denied_body(Some(&current_role), &endpoint, allowed),
    })
}

#[cold]
#[inline(never)]
fn err_role_denied(req: &ServiceRequest, claims: &auth::Claims, mask: RoleMask) -> Error {
    let current_role = claims.effective_role_name();
    let required_roles = roles_from_mask(mask);
    let endpoint = format!("{} {}", req.method(), req.path());
    Error::from(MiddlewareAuthError {
        status: StatusCode::FORBIDDEN,
        body: permissions::build_role_denied_body(
            Some(&current_role),
            &required_roles,
            Some(endpoint),
            None,
            None,
            None,
        ),
    })
}

impl<S, B> Service<ServiceRequest> for AuthMiddlewareService<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Future = Either<Ready<Result<Self::Response, Self::Error>>, S::Future>;

    forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let Some(token) = extract_bearer_token(&req) else {
            return Either::Left(ready(Err(err_missing_auth(&req))));
        };

        if crate::access::is_token_revoked(token) {
            return Either::Left(ready(Err(err_token_revoked(&req))));
        }

        let claims_arc = match auth::verify_jwt_arc(token) {
            Ok(claims) => claims,
            Err(ref error) => {
                return Either::Left(ready(Err(err_invalid_jwt(&req, error))));
            }
        };

        if crate::access::is_user_session_revoked(claims_arc.user_id, claims_arc.iat) {
            return Either::Left(ready(Err(err_session_revoked(&req))));
        }

        if !claims_arc.allows_route(req.path()) {
            return Either::Left(ready(Err(err_route_denied(&req, &claims_arc))));
        }

        if let Some(required_mask) = self.required_roles {
            if !claims_arc.is_super_admin() && !required_mask.intersects(claims_arc.role.mask()) {
                return Either::Left(ready(Err(err_role_denied(
                    &req,
                    &claims_arc,
                    required_mask,
                ))));
            }
        }

        req.extensions_mut().insert((*claims_arc).clone());

        Either::Right(self.service.call(req))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{test, web, App, HttpResponse, http::StatusCode};

    async fn test_handler(req: actix_web::HttpRequest) -> HttpResponse {
        if let Some(claims) = req.extensions().get::<auth::Claims>() {
            HttpResponse::Ok().body(format!("Hello {}", claims.sub))
        } else {
            HttpResponse::Ok().body("Hello anonymous")
        }
    }

    #[actix_web::test]
    async fn test_auth_middleware_allowed_any_authenticated() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::new())
                .route("/test", web::get().to(test_handler))
        ).await;

        let token = auth::create_jwt_with_role("user@test.com", &Roles::User).expect("token creation");
        let req = test::TestRequest::get()
            .uri("/test")
            .insert_header((AUTHORIZATION, format!("Bearer {token}")))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_auth_middleware_with_role_admin_success() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::with_role(Roles::Admin))
                .route("/admin", web::get().to(test_handler))
        ).await;

        let token = auth::create_jwt_with_role("admin@test.com", &Roles::Admin).expect("token creation");
        let req = test::TestRequest::get()
            .uri("/admin")
            .insert_header((AUTHORIZATION, format!("Bearer {token}")))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_auth_middleware_with_role_admin_forbidden_for_user() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::with_role(Roles::Admin))
                .route("/admin", web::get().to(test_handler))
        ).await;

        let token = auth::create_jwt_with_role("user@test.com", &Roles::User).expect("token creation");
        let req = test::TestRequest::get()
            .uri("/admin")
            .insert_header((AUTHORIZATION, format!("Bearer {token}")))
            .to_request();

        let err = test::try_call_service(&app, req).await.err().expect("expected forbidden error");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
    }

    #[actix_web::test]
    async fn test_auth_middleware_with_roles_operator_and_admin() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::Operator]))
                .route("/staff", web::get().to(test_handler))
        ).await;

        // Operator allowed
        let op_token = auth::create_jwt_with_role("operator@test.com", &Roles::Operator).unwrap();
        let req_op = test::TestRequest::get()
            .uri("/staff")
            .insert_header((AUTHORIZATION, format!("Bearer {op_token}")))
            .to_request();
        assert_eq!(test::call_service(&app, req_op).await.status(), StatusCode::OK);

        // Regular user forbidden
        let user_token = auth::create_jwt_with_role("user@test.com", &Roles::User).unwrap();
        let req_user = test::TestRequest::get()
            .uri("/staff")
            .insert_header((AUTHORIZATION, format!("Bearer {user_token}")))
            .to_request();
        let err = test::try_call_service(&app, req_user).await.err().expect("expected forbidden error");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
    }

    #[actix_web::test]
    async fn test_auth_middleware_missing_header() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::new())
                .route("/test", web::get().to(test_handler))
        ).await;

        let req = test::TestRequest::get().uri("/test").to_request();
        let err = test::try_call_service(&app, req).await.err().expect("expected unauthorized error");
        assert_eq!(err.as_response_error().status_code(), StatusCode::UNAUTHORIZED);
    }

    #[actix_web::test]
    async fn test_auth_middleware_invalid_prefix() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::new())
                .route("/test", web::get().to(test_handler))
        ).await;

        let req = test::TestRequest::get()
            .uri("/test")
            .insert_header((AUTHORIZATION, "Basic 12345"))
            .to_request();
        let err = test::try_call_service(&app, req).await.err().expect("expected unauthorized error");
        assert_eq!(err.as_response_error().status_code(), StatusCode::UNAUTHORIZED);
    }

    #[actix_web::test]
    async fn test_auth_middleware_empty_token() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::new())
                .route("/test", web::get().to(test_handler))
        ).await;

        let req = test::TestRequest::get()
            .uri("/test")
            .insert_header((AUTHORIZATION, "Bearer    "))
            .to_request();
        let err = test::try_call_service(&app, req).await.err().expect("expected unauthorized error");
        assert_eq!(err.as_response_error().status_code(), StatusCode::UNAUTHORIZED);
    }

    #[actix_web::test]
    async fn test_auth_middleware_corrupted_token() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::new())
                .route("/test", web::get().to(test_handler))
        ).await;

        let req = test::TestRequest::get()
            .uri("/test")
            .insert_header((AUTHORIZATION, "Bearer invalid.jwt.string"))
            .to_request();
        let err = test::try_call_service(&app, req).await.err().expect("expected unauthorized error");
        assert_eq!(err.as_response_error().status_code(), StatusCode::UNAUTHORIZED);
    }

    #[actix_web::test]
    async fn test_auth_middleware_extensions_claims_injected() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::new())
                .route("/test", web::get().to(test_handler))
        ).await;

        let token = auth::create_jwt_with_role("special_user@test.com", &Roles::User).unwrap();
        let req = test::TestRequest::get()
            .uri("/test")
            .insert_header((AUTHORIZATION, format!("Bearer {token}")))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = test::read_body(resp).await;
        assert_eq!(body, "Hello special_user@test.com");
    }

    #[actix_web::test]
    async fn test_auth_middleware_super_admin_access_and_admin_rejected_on_super_admin_route() {
        let app = test::init_service(
            App::new()
                .service(
                    web::scope("/super")
                        .wrap(AuthMiddleware::with_role(Roles::SuperAdmin))
                        .route("/ping", web::get().to(test_handler)),
                )
                .service(
                    web::scope("/admin")
                        .wrap(AuthMiddleware::with_role(Roles::Admin))
                        .route("/ping", web::get().to(test_handler)),
                ),
        )
        .await;

        let super_token =
            auth::create_jwt_with_role("root@platform.com", &Roles::SuperAdmin).unwrap();
        let admin_token =
            auth::create_jwt_with_role("branch_admin@test.com", &Roles::Admin).unwrap();

        // SuperAdmin can access /super/ping
        let req_super = test::TestRequest::get()
            .uri("/super/ping")
            .insert_header((AUTHORIZATION, format!("Bearer {super_token}")))
            .to_request();
        let resp_super = test::call_service(&app, req_super).await;
        assert_eq!(resp_super.status(), StatusCode::OK);

        // SuperAdmin can also access /admin/ping
        let req_super_admin = test::TestRequest::get()
            .uri("/admin/ping")
            .insert_header((AUTHORIZATION, format!("Bearer {super_token}")))
            .to_request();
        let resp_super_admin = test::call_service(&app, req_super_admin).await;
        assert_eq!(resp_super_admin.status(), StatusCode::OK);

        // Tenant Admin is rejected (403) on /super/ping
        let req_admin_on_super = test::TestRequest::get()
            .uri("/super/ping")
            .insert_header((AUTHORIZATION, format!("Bearer {admin_token}")))
            .to_request();
        let err = test::try_call_service(&app, req_admin_on_super)
            .await
            .err()
            .expect("Admin should get 403 on SuperAdmin route");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
        let resp_body = actix_web::body::to_bytes(err.error_response().into_body())
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&resp_body).expect("json 403 body");
        assert_eq!(json["success"], false);
        assert_eq!(json["code"], "INSUFFICIENT_ROLE");
        assert_eq!(json["missingAccess"]["currentRole"], "Admin");
        assert_eq!(json["missingAccess"]["requiredRoles"], serde_json::json!(["SuperAdmin"]));
        assert_eq!(json["missingAccess"]["endpoint"], "GET /super/ping");
        assert_eq!(json["supportContact"], "SuperAdmin");
    }

    #[actix_web::test]
    async fn test_auth_middleware_unauthorized_body_explains_missing_access_and_support() {
        let app = test::init_service(
            App::new()
                .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::Operator]))
                .route("/bills", web::post().to(test_handler)),
        )
        .await;

        let unauth_req = test::TestRequest::post().uri("/bills").to_request();
        let unauth_err = test::try_call_service(&app, unauth_req)
            .await
            .err()
            .expect("expected 401");
        assert_eq!(
            unauth_err.as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );
        let unauth_bytes = actix_web::body::to_bytes(unauth_err.error_response().into_body())
            .await
            .unwrap();
        let unauth_json: serde_json::Value = serde_json::from_slice(&unauth_bytes).unwrap();
        assert_eq!(unauth_json["code"], "MISSING_AUTH_HEADER");
        assert_eq!(unauth_json["missingAccess"]["accessType"], "authentication");
        assert_eq!(unauth_json["missingAccess"]["endpoint"], "POST /bills");
        assert_eq!(unauth_json["supportContact"], "Admin or SuperAdmin");

        let user_tok = auth::create_jwt_with_role("cashier@test.com", &Roles::User).unwrap();
        let forb_req = test::TestRequest::post()
            .uri("/bills")
            .insert_header((AUTHORIZATION, format!("Bearer {user_tok}")))
            .to_request();
        let forb_err = test::try_call_service(&app, forb_req)
            .await
            .err()
            .expect("expected 403");
        assert_eq!(
            forb_err.as_response_error().status_code(),
            StatusCode::FORBIDDEN
        );
        let forb_bytes = actix_web::body::to_bytes(forb_err.error_response().into_body())
            .await
            .unwrap();
        let forb_json: serde_json::Value = serde_json::from_slice(&forb_bytes).unwrap();
        assert_eq!(forb_json["code"], "INSUFFICIENT_ROLE");
        assert_eq!(forb_json["missingAccess"]["currentRole"], "User");
        assert_eq!(
            forb_json["missingAccess"]["requiredRoles"],
            serde_json::json!(["Admin", "Operator"])
        );
        assert_eq!(forb_json["supportContact"], "Admin or SuperAdmin");
    }

    #[actix_web::test]
    async fn test_auth_middleware_enforces_allowed_routes_restriction() {
        let app = test::init_service(
            App::new()
                .service(
                    web::scope("/api/integrations/lodbod/v1")
                        .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::Operator]))
                        .route("/ping", web::get().to(test_handler)),
                )
                .service(
                    web::scope("/api/v1")
                        .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::Operator]))
                        .route("/dashboard/statistics", web::get().to(test_handler)),
                ),
        )
        .await;

        let lodbod_only_tok = auth::create_jwt_with_tenant_and_routes(
            "admin@lodbodintegration.com",
            &Roles::Operator,
            Some(99),
            Some("Operator".to_string()),
            Some("platform".to_string()),
            Some("all".to_string()),
            Some(vec!["/api/integrations/lodbod/".to_string()]),
        )
        .unwrap();

        let ok_req = test::TestRequest::get()
            .uri("/api/integrations/lodbod/v1/ping")
            .insert_header((AUTHORIZATION, format!("Bearer {lodbod_only_tok}")))
            .to_request();
        assert_eq!(test::call_service(&app, ok_req).await.status(), StatusCode::OK);

        let denied_req = test::TestRequest::get()
            .uri("/api/v1/dashboard/statistics")
            .insert_header((AUTHORIZATION, format!("Bearer {lodbod_only_tok}")))
            .to_request();
        let err = test::try_call_service(&app, denied_req)
            .await
            .err()
            .expect("expected 403 route restriction");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
        let bytes = actix_web::body::to_bytes(err.error_response().into_body())
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["code"], "ROUTE_ACCESS_RESTRICTED");
        assert_eq!(json["supportContact"], "Admin or SuperAdmin");

        let regular_op_tok =
            auth::create_jwt_with_role("op@test.com", &Roles::Operator).unwrap();
        let ok_dash = test::TestRequest::get()
            .uri("/api/v1/dashboard/statistics")
            .insert_header((AUTHORIZATION, format!("Bearer {regular_op_tok}")))
            .to_request();
        assert_eq!(test::call_service(&app, ok_dash).await.status(), StatusCode::OK);
    }
}
