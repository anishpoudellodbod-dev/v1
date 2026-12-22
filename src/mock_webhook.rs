use actix_web::{http::header, web, HttpRequest, HttpResponse};
use chrono::Utc;
use narayani_integrations::{
    resolve_lodbod_webhook_token, LodbodPaymentUpdatePayload, LODBOD_PAYMENT_UPDATES_WEBHOOK_PATH,
};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Notify;

const MAX_STORED_MOCK_WEBHOOK_EVENTS: usize = 1_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MockWebhookEvent {
    pub received_at: String,
    pub content_type: Option<String>,
    pub authorization_valid: bool,
    pub payload: LodbodPaymentUpdatePayload,
}

#[derive(Debug, Default)]
pub struct MockWebhookStore {
    events: RwLock<VecDeque<MockWebhookEvent>>,
    notify: Notify,
}

impl MockWebhookStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&self, event: MockWebhookEvent) -> usize {
        let len = {
            let mut guard = self.events.write().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= MAX_STORED_MOCK_WEBHOOK_EVENTS {
                guard.pop_front();
            }
            guard.push_back(event);
            guard.len()
        };
        self.notify.notify_waiters();
        len
    }

    pub fn events(&self) -> Vec<MockWebhookEvent> {
        let guard = self.events.read().unwrap_or_else(|e| e.into_inner());
        guard.iter().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.events.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&self) -> usize {
        let mut guard = self.events.write().unwrap_or_else(|e| e.into_inner());
        let cleared = guard.len();
        guard.clear();
        cleared
    }

    pub async fn wait_for_count(
        &self,
        target: usize,
        timeout: Duration,
    ) -> Result<Vec<MockWebhookEvent>, String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            {
                let guard = self.events.read().unwrap_or_else(|e| e.into_inner());
                if guard.len() >= target {
                    return Ok(guard.iter().cloned().collect());
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                let actual = self.len();
                return Err(format!(
                    "Timed out after {:?} waiting for {} webhook event(s), received {}",
                    timeout, target, actual
                ));
            }
            let remaining = deadline - now;
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }
}

fn validate_bearer_token(req: &HttpRequest) -> bool {
    let expected = resolve_lodbod_webhook_token();
    let Some(raw) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let trimmed = raw.trim();
    let Some(token) = trimmed
        .strip_prefix("Bearer ")
        .or_else(|| trimmed.strip_prefix("bearer "))
    else {
        return false;
    };
    token.trim() == expected.trim()
}

fn content_type_is_json(req: &HttpRequest) -> (bool, Option<String>) {
    let raw = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .map(String::from);
    let ok = raw
        .as_deref()
        .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("application/json"));
    (ok, raw)
}

pub async fn receive_lodbod_payment_update(
    req: HttpRequest,
    body: web::Bytes,
    store: web::Data<Arc<MockWebhookStore>>,
) -> HttpResponse {
    if !validate_bearer_token(&req) {
        return HttpResponse::Unauthorized().json(serde_json::json!({
            "success": false,
            "error": "UNAUTHORIZED",
            "message": "Missing or invalid Bearer service token",
        }));
    }

    let (ct_ok, content_type) = content_type_is_json(&req);
    if !ct_ok {
        return HttpResponse::UnsupportedMediaType().json(serde_json::json!({
            "success": false,
            "error": "UNSUPPORTED_MEDIA_TYPE",
            "message": "Content-Type must be application/json",
        }));
    }

    let payload: LodbodPaymentUpdatePayload = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(err) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "success": false,
                "error": "INVALID_PAYLOAD",
                "message": format!("Invalid webhook JSON payload: {err}"),
            }));
        }
    };

    let event_id = payload.event_id.clone();
    let event_type = payload.event_type.clone();
    let billing_id = payload.billing_id.clone();
    let total_received = store.record(MockWebhookEvent {
        received_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        content_type,
        authorization_valid: true,
        payload,
    });

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "received": true,
        "eventId": event_id,
        "eventType": event_type,
        "billingId": billing_id,
        "totalReceived": total_received,
    }))
}

pub async fn list_lodbod_payment_updates(store: web::Data<Arc<MockWebhookStore>>) -> HttpResponse {
    let events = store.events();
    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "count": events.len(),
        "events": events,
    }))
}

pub async fn clear_lodbod_payment_updates(store: web::Data<Arc<MockWebhookStore>>) -> HttpResponse {
    let cleared = store.clear();
    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "cleared": cleared,
    }))
}

pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    let path = format!("/{LODBOD_PAYMENT_UPDATES_WEBHOOK_PATH}");
    let events_path = format!("{path}/events");
    cfg.route(&path, web::post().to(receive_lodbod_payment_update))
        .route(&events_path, web::get().to(list_lodbod_payment_updates))
        .route(&events_path, web::delete().to(clear_lodbod_payment_updates));
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::access::test_helpers::{create_offline_mock_server_data_with_state, MockDbState};
    use crate::auth;
    use crate::billing_actions;
    use crate::middleware::AuthMiddleware;
    use crate::resource::{DatabaseResource, ResourceName};
    use crate::roles::Roles;
    use actix_web::{test as web_test, App, HttpServer};
    use serde_json::{json, Value};

    pub(crate) static LODBOD_WEBHOOK_ENV_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    pub(crate) struct EnvVarGuard {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvVarGuard {
        pub(crate) fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
            let mut saved = Vec::with_capacity(vars.len());
            for (k, v) in vars {
                saved.push((*k, std::env::var(k).ok()));
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            for (k, old) in self.saved.drain(..).rev() {
                match old {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    fn sample_payload() -> Value {
        json!({
            "eventId": "EVT-TEST-001",
            "eventType": "BILLING_PAYMENT_RECORDED",
            "occurredAt": "2026-10-28T11:45:00+05:45",
            "sthaniyaBranch": "Loadboard sthaniya",
            "vehicleId": "35997",
            "vehicleNumber": "Ga Pra-23-45-GA-3320",
            "billingId": "BILL-176",
            "feeId": "FEE-01",
            "feeTitle": "Sadahitkosh Sulka",
            "fiscalYear": "2083/2084",
            "billingPeriod": "2083-04",
            "amount": "2000.00",
            "currency": "NPR",
            "paymentStatus": "PAID",
            "paymentMethod": "CASH",
            "paymentDate": "2026-10-28",
            "receiptNumber": "MAIN.215",
            "receiptUrl": null,
            "dueDate": "2026-10-31",
            "lodbodPaymentReferenceId": null,
            "transactionId": null
        })
    }

    #[actix_web::test]
    async fn test_mock_webhook_endpoint_auth_validation_and_inspection() {
        let _env_guard = LODBOD_WEBHOOK_ENV_LOCK.lock().await;
        let _vars = EnvVarGuard::set(&[(
            "LODBOD_WEBHOOK_SERVICE_TOKEN",
            Some(narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN),
        )]);

        let store = Arc::new(MockWebhookStore::new());
        let app = web_test::init_service(
            App::new()
                .app_data(web::Data::new(Arc::clone(&store)))
                .configure(configure_routes),
        )
        .await;

        // 1. Missing Authorization -> 401
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/_webhooks/lodbod/billing/payment-updates")
                .set_json(sample_payload())
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::UNAUTHORIZED);

        // 2. Wrong Bearer token -> 401
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/_webhooks/lodbod/billing/payment-updates")
                .insert_header(("Authorization", "Bearer wrong-token"))
                .set_json(sample_payload())
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::UNAUTHORIZED);

        // 3. Invalid Content-Type -> 415
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/_webhooks/lodbod/billing/payment-updates")
                .insert_header((
                    "Authorization",
                    format!(
                        "Bearer {}",
                        narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
                    ),
                ))
                .insert_header(("Content-Type", "text/plain"))
                .set_payload("{}")
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::UNSUPPORTED_MEDIA_TYPE
        );

        // 4. Malformed JSON -> 400
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/_webhooks/lodbod/billing/payment-updates")
                .insert_header((
                    "Authorization",
                    format!(
                        "Bearer {}",
                        narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
                    ),
                ))
                .insert_header(("Content-Type", "application/json"))
                .set_payload("{invalid-json")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::BAD_REQUEST);

        // 5. Valid webhook POST -> 200 and recorded in store
        let resp = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/_webhooks/lodbod/billing/payment-updates")
                .insert_header((
                    "Authorization",
                    format!(
                        "Bearer {}",
                        narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
                    ),
                ))
                .set_json(sample_payload())
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
        let ack: Value = web_test::read_body_json(resp).await;
        assert_eq!(ack["success"], true);
        assert_eq!(ack["received"], true);
        assert_eq!(ack["eventId"], "EVT-TEST-001");
        assert_eq!(ack["billingId"], "BILL-176");
        assert_eq!(ack["totalReceived"], 1);

        // 6. Inspect via GET /events
        let list_resp = web_test::call_service(
            &app,
            web_test::TestRequest::get()
                .uri("/_webhooks/lodbod/billing/payment-updates/events")
                .to_request(),
        )
        .await;
        assert_eq!(list_resp.status(), actix_web::http::StatusCode::OK);
        let list_body: Value = web_test::read_body_json(list_resp).await;
        assert_eq!(list_body["count"], 1);
        assert_eq!(list_body["events"][0]["authorizationValid"], true);
        assert_eq!(
            list_body["events"][0]["payload"]["vehicleNumber"],
            "Ga Pra-23-45-GA-3320"
        );

        // 7. Clear via DELETE /events
        let del_resp = web_test::call_service(
            &app,
            web_test::TestRequest::delete()
                .uri("/_webhooks/lodbod/billing/payment-updates/events")
                .to_request(),
        )
        .await;
        assert_eq!(del_resp.status(), actix_web::http::StatusCode::OK);
        let del_body: Value = web_test::read_body_json(del_resp).await;
        assert_eq!(del_body["cleared"], 1);
        assert!(store.is_empty());

        // 8. Legacy esewaTransactionId alias still accepted and normalized to transactionId
        let mut legacy = sample_payload();
        legacy.as_object_mut().unwrap().remove("transactionId");
        legacy["esewaTransactionId"] = json!("ESW-LEGACY-ALIAS");
        legacy["receiptUrl"] = json!("https://api.example.com/files/r1.pdf");
        legacy["items"] = json!([
            { "feeId": "FEE-01", "feeTitle": "Sadahitkosh Sulka", "billingPeriod": "2083-04", "amount": "2000.00" },
            { "feeId": "FEE-02", "feeTitle": "Membership Renewal", "billingPeriod": "2083/2084", "amount": "500.00" }
        ]);
        let resp_leg = web_test::call_service(
            &app,
            web_test::TestRequest::post()
                .uri("/_webhooks/lodbod/billing/payment-updates")
                .insert_header((
                    "Authorization",
                    format!(
                        "Bearer {}",
                        narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
                    ),
                ))
                .set_json(legacy)
                .to_request(),
        )
        .await;
        assert_eq!(resp_leg.status(), actix_web::http::StatusCode::OK);
        let events = store.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload.transaction_id.as_deref(), Some("ESW-LEGACY-ALIAS"));
        assert_eq!(
            events[0].payload.receipt_url.as_deref(),
            Some("https://api.example.com/files/r1.pdf")
        );
        assert_eq!(events[0].payload.items.len(), 2);
    }

    #[actix_web::test]
    async fn test_create_bill_sends_webhook_to_mock_webhook_endpoint() {
        let _env_guard = LODBOD_WEBHOOK_ENV_LOCK.lock().await;

        let mut state = MockDbState::default();
        state.seed(
            ResourceName::BillingEntityResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(json!({
                    "id": 1,
                    "name": "Loadboard Main Entity",
                    "code": "LB-ENT1",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "id": "1",
                    "code": "LBM",
                    "name": "Loadboard sthaniya Main",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": {
                        "currentFiscalYear": "2083/84",
                        "billingAccess": { "allowPreviousYear": true, "allowNextYear": true, "archivedYears": [] }
                    },
                    "integrations": {
                        "lodbod": {
                            "feeMappings": [{
                                "feeHeadId": "101",
                                "feeId": "FEE-01",
                                "feeTitle": "Sadahitkosh Sulka",
                                "billingPeriodType": "MONTH"
                            }]
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "id": 1,
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": "2083/84",
                    "billingEntityId": 1,
                    "vehicleType": "Truck 10 wheeler 17 ton",
                    "items": [{
                        "feeHeadId": "101",
                        "feeHead": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "billingPeriodType": "MONTH"
                    }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 35997,
                    "VehicleNumber": "GA-23-KHA-3320",
                    "NormalizedVehicleNumber": "GA-23-KHA-3320",
                    "VehicleType": "Truck 10 wheeler 17 ton",
                    "sanghBranch": "Loadboard sthaniya",
                    "isBlacklisted": false,
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{
                        "Name": "Mock Webhook Owner",
                        "Phone": "9841000001",
                        "OwnerId": 7001,
                        "Type": "INDIVIDUAL",
                        "SanghBranch": "Loadboard sthaniya"
                    }],
                    "metadata": { "tags": [], "isDisplaced": false }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": 10,
                    "email": "admin@loadboard.test",
                    "role": "Admin",
                    "sanghBranch": "Loadboard sthaniya",
                    "sthaniyaBranches": ["Loadboard sthaniya"]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let (s_data, _db_state) = create_offline_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
            cache.set_permissions_hydrated(true);
            let users: Vec<DatabaseResource> = cache
                .read_all(ResourceName::UserResource)
                .unwrap_or_default()
                .into_iter()
                .cloned()
                .collect();
            cache.sync_user_directory(users);
        }

        let store = Arc::new(MockWebhookStore::new());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let addr = listener.local_addr().expect("local_addr");

        let s_data_srv = s_data.clone();
        let store_srv = Arc::clone(&store);
        let server = HttpServer::new(move || {
            App::new()
                .app_data(s_data_srv.clone())
                .app_data(web::Data::new(Arc::clone(&store_srv)))
                .configure(configure_routes)
                .service(
                    web::scope("/api/v1/bills").service(
                        web::resource("/create")
                            .route(web::post().to(billing_actions::create_bill))
                            .wrap(AuthMiddleware::with_roles(&[
                                Roles::User,
                                Roles::Admin,
                                Roles::Operator,
                                Roles::SuperAdmin,
                            ])),
                    ),
                )
        })
        .listen(listener)
        .expect("listen")
        .run();

        let srv_handle = server.handle();
        let srv_task = tokio::spawn(server);

        let base_url = format!("http://{addr}");
        let _vars = EnvVarGuard::set(&[
            ("LODBOD_BASE_URL", Some(base_url.as_str())),
            ("LODBOD_WEBHOOK_BASE_URL", None),
            (
                "LODBOD_WEBHOOK_SERVICE_TOKEN",
                Some(narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN),
            ),
            ("ECHO_LODBOD_BILL_WEBHOOK", None),
        ]);

        let admin_tok = auth::create_jwt_with_tenant_context(
            "admin@loadboard.test",
            &Roles::Admin,
            Some(10),
            Some("Admin".to_string()),
            Some("loadboard-sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .expect("admin jwt");

        let client = reqwest::Client::new();
        let create_resp = client
            .post(format!("{base_url}/api/v1/bills/create?forced=true"))
            .bearer_auth(&admin_tok)
            .json(&json!({
                "resource_name": "BillResource",
                "sanghBranch": "Loadboard sthaniya",
                "inner_content": {
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": "2083/84",
                    "billingDate": "2083-04-15",
                    "paymentDate": "2026-10-28",
                    "periodStart": "2083-04",
                    "periodEnd": "2083-04",
                    "paymentMethod": "Cash",
                    "billingType": "GENERAL",
                    "status": "PAID",
                    "subtotal": 2000.0,
                    "totalAmount": 2000.0,
                    "branch": { "id": 1, "name": "Loadboard sthaniya Main", "code": "LBM" },
                    "items": [{
                        "feeHeadId": "101",
                        "feeHead": "Sadahitkosh Sulka",
                        "title": "Sadahitkosh Sulka",
                        "feeTitle": "Sadahitkosh Sulka",
                        "billingPeriodType": "MONTH",
                        "amount": 2000.0
                    }],
                    "vehicle": {
                        "id": 35997,
                        "vehicleNumber": "GA-23-KHA-3320",
                        "vehicleType": "Truck 10 wheeler 17 ton",
                        "ownerName": "Mock Webhook Owner"
                    }
                }
            }))
            .send()
            .await
            .expect("POST /api/v1/bills/create");

        assert_eq!(create_resp.status(), reqwest::StatusCode::CREATED);
        let created_bill: Value = create_resp.json().await.expect("created bill JSON");
        let bill_id = created_bill["id"].as_i64().expect("created bill id");
        let receipt_number = created_bill["inner_content"]["receiptNumber"]
            .as_str()
            .unwrap_or("")
            .to_string();

        let events = store
            .wait_for_count(1, Duration::from_secs(5))
            .await
            .expect("mock webhook endpoint should receive bill creation webhook");
        assert_eq!(events.len(), 1);

        let ev = &events[0];
        assert!(ev.authorization_valid);
        assert!(ev
            .content_type
            .as_deref()
            .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("application/json")));
        assert_eq!(ev.payload.event_type, "BILLING_PAYMENT_RECORDED");
        assert_eq!(ev.payload.billing_id, format!("BILL-{bill_id}"));
        assert_eq!(ev.payload.sthaniya_branch, "Loadboard sthaniya");
        assert_eq!(ev.payload.vehicle_id, "35997");
        assert_eq!(ev.payload.vehicle_number, "GA-23-KHA-3320");
        assert_eq!(ev.payload.fee_id, "FEE-101");
        assert_eq!(ev.payload.fee_title, "Sadahitkosh Sulka");
        assert_eq!(ev.payload.fiscal_year, "2083/2084");
        assert_eq!(ev.payload.billing_period, "2083-04");
        assert_eq!(ev.payload.amount, "2000.00");
        assert_eq!(ev.payload.currency, "NPR");
        assert_eq!(ev.payload.payment_status, "PAID");
        assert_eq!(ev.payload.payment_method, "Cash");
        if !receipt_number.is_empty() {
            assert_eq!(ev.payload.receipt_number, receipt_number);
        }

        // Verify inspection HTTP route returns the recorded webhook event too
        let events_json: Value = client
            .get(format!(
                "{base_url}/_webhooks/lodbod/billing/payment-updates/events"
            ))
            .send()
            .await
            .expect("GET mock webhook events")
            .json()
            .await
            .expect("events JSON");
        assert_eq!(events_json["count"], 1);
        assert_eq!(
            events_json["events"][0]["payload"]["billingId"],
            format!("BILL-{bill_id}")
        );

        // Verify clear HTTP route resets events
        let clear_json: Value = client
            .delete(format!(
                "{base_url}/_webhooks/lodbod/billing/payment-updates/events"
            ))
            .send()
            .await
            .expect("DELETE mock webhook events")
            .json()
            .await
            .expect("clear JSON");
        assert_eq!(clear_json["cleared"], 1);

        srv_handle.stop(true).await;
        let _ = srv_task.await;
    }
}
