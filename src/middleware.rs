use crate::{auth, permissions, roles::Roles};

use actix_web::{
    dev::{forward_ready, Service, ServiceRequest, ServiceResponse, Transform},
    http::{header::AUTHORIZATION, StatusCode},
    Error, HttpMessage, HttpResponse, ResponseError,
};
use std::fmt;

use futures_util::future::{ready, LocalBoxFuture, Ready};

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
#[derive(Clone)]
pub struct AuthMiddleware {
    required_roles: Option<Vec<Roles>>,
}

impl AuthMiddleware {
    /// Requires a valid JWT, but does not require a specific role.
    pub fn new() -> Self {
        Self {
            required_roles: None,
        }
    }

    /// Requires a valid JWT and one specific role.
    pub fn with_role(role: Roles) -> Self {
        Self {
            required_roles: Some(vec![role]),
        }
    }

    /// Requires a valid JWT and at least one of the supplied roles.
    pub fn with_roles(roles: &[Roles]) -> Self {
        Self {
            required_roles: Some(roles.to_vec()),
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
    required_roles: Option<Vec<Roles>>,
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
            required_roles: self.required_roles.clone(),
        }))
    }
}

impl<S, B> Service<ServiceRequest> for AuthMiddlewareService<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        /*
        * Extract the Authorization header.
        *
        * Expected format:
        *
        * Authorization: Bearer <token>
        */
        let endpoint_str = || format!("{} {}", req.method(), req.path());
        let token = match req
            .headers()
            .get(AUTHORIZATION)
            .and_then(|header| header.to_str().ok())
            .and_then(|header| header.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|token| !token.is_empty())
        {
            Some(token) => token,

            None => {
                let err = MiddlewareAuthError {
                    status: StatusCode::UNAUTHORIZED,
                    body: permissions::build_unauthorized_body(
                        "MISSING_AUTH_HEADER",
                        "Missing or invalid 'Authorization: Bearer <token>' header.",
                        Some(endpoint_str()),
                        "authenticated Bearer token",
                    ),
                };
                return Box::pin(async move { Err(Error::from(err)) });
            }
        };

        if crate::access::is_token_revoked(token) {
            let err = MiddlewareAuthError {
                status: StatusCode::UNAUTHORIZED,
                body: permissions::build_unauthorized_body(
                    "TOKEN_REVOKED",
                    "Session token has been logged out or revoked.",
                    Some(endpoint_str()),
                    "active authenticated session (please log in again)",
                ),
            };
            return Box::pin(async move { Err(Error::from(err)) });
        }

        /*
        * Verify the JWT.
        *
        * This expects:
        *
        * auth::verify_jwt(token: &str) -> Result<Claims, JwtError>
        */
        let claims = match auth::verify_jwt(token) {
            Ok(claims) => claims,

            Err(error) => {
                // Log detailed errors only on the server.
                eprintln!("JWT verification failed: {error:?}");

                let err = MiddlewareAuthError {
                    status: StatusCode::UNAUTHORIZED,
                    body: permissions::build_unauthorized_body(
                        "INVALID_OR_EXPIRED_TOKEN",
                        "Authentication token is invalid or has expired.",
                        Some(endpoint_str()),
                        "valid non-expired Bearer token",
                    ),
                };
                return Box::pin(async move { Err(Error::from(err)) });
            }
        };

        if crate::access::is_user_session_revoked(claims.user_id, claims.iat) {
            let err = MiddlewareAuthError {
                status: StatusCode::UNAUTHORIZED,
                body: permissions::build_unauthorized_body(
                    "SESSION_REVOKED",
                    "Session has been revoked due to password reset or security action.",
                    Some(endpoint_str()),
                    "valid non-revoked Bearer token",
                ),
            };
            return Box::pin(async move { Err(Error::from(err)) });
        }

        if !claims.allows_route(req.path()) {
            let current_role = claims.effective_role_name();
            let allowed = claims.allowed_routes.clone().unwrap_or_default();
            let body = permissions::build_route_denied_body(
                Some(&current_role),
                &endpoint_str(),
                &allowed,
            );
            let err = MiddlewareAuthError {
                status: StatusCode::FORBIDDEN,
                body,
            };
            return Box::pin(async move { Err(Error::from(err)) });
        }

        /*
        * Check role authorization.
        *
        * If required_roles is None, any authenticated user is allowed.
        * If required_roles is Some(...), the user's role must match.
        */
        if let Some(required_roles) = &self.required_roles {
            if !claims.is_super_admin() && !required_roles.contains(&claims.role) {
                let current_role = claims.effective_role_name();
                let body = permissions::build_role_denied_body(
                    Some(&current_role),
                    required_roles,
                    Some(endpoint_str()),
                    None,
                    None,
                    None,
                );
                let err = MiddlewareAuthError {
                    status: StatusCode::FORBIDDEN,
                    body,
                };
                return Box::pin(async move { Err(Error::from(err)) });
            }
        }

        // Make verified claims available to downstream handlers.
        req.extensions_mut().insert(claims);

        // Forward the authenticated request to the wrapped service.
        let future = self.service.call(req);

        Box::pin(async move {
            let response = future.await?;
            Ok(response)
        })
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
