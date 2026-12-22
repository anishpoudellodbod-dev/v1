use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;
use std::time::Duration;

pub const LODBOD_PAYMENT_UPDATES_WEBHOOK_PATH: &str = "_webhooks/lodbod/billing/payment-updates";
pub const DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN: &str = "NjBmNzI0YTY1Y2EzZWJmODlmNmIwYzc0NjRkZjRlMmFhNTQzYjAzYTVhMDJkODliNzM1MGVmMGY5NjU2YWNhMjRJKSD02TdhMDkxM2Q1NDA1MTc2MTIwNWI1ZDI4MjI0Z";
pub const LODBOD_EVENT_PAYMENT_RECORDED: &str = "BILLING_PAYMENT_RECORDED";
pub const LODBOD_EVENT_PAYMENT_CHANGED: &str = "BILLING_PAYMENT_CHANGED";

static HTTP_CLIENT: OnceLock<Client> = OnceLock::new();

pub fn shared_http_client() -> &'static Client {
    HTTP_CLIENT.get_or_init(|| {
        Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| Client::new())
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LodbodPaymentLineItem {
    pub fee_id: String,
    pub fee_title: String,
    pub billing_period: String,
    pub amount: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LodbodPaymentUpdatePayload {
    #[serde(rename = "eventId")]
    pub event_id: String,
    #[serde(rename = "eventType")]
    pub event_type: String,
    #[serde(rename = "occurredAt")]
    pub occurred_at: String,
    #[serde(rename = "sthaniyaBranch")]
    pub sthaniya_branch: String,
    #[serde(rename = "vehicleId")]
    pub vehicle_id: String,
    #[serde(rename = "vehicleNumber")]
    pub vehicle_number: String,
    #[serde(rename = "billingId")]
    pub billing_id: String,
    #[serde(rename = "feeId")]
    pub fee_id: String,
    #[serde(rename = "feeTitle")]
    pub fee_title: String,
    #[serde(rename = "fiscalYear")]
    pub fiscal_year: String,
    #[serde(rename = "billingPeriod")]
    pub billing_period: String,
    pub amount: String,
    pub currency: String,
    #[serde(rename = "paymentStatus")]
    pub payment_status: String,
    #[serde(rename = "paymentMethod")]
    pub payment_method: String,
    #[serde(rename = "paymentDate")]
    pub payment_date: String,
    #[serde(rename = "receiptNumber")]
    pub receipt_number: String,
    #[serde(rename = "receiptUrl", default)]
    pub receipt_url: Option<String>,
    #[serde(rename = "dueDate")]
    pub due_date: Option<String>,
    #[serde(rename = "lodbodPaymentReferenceId")]
    pub lodbod_payment_reference_id: Option<String>,
    #[serde(rename = "transactionId", alias = "esewaTransactionId", default)]
    pub transaction_id: Option<String>,
    #[serde(rename = "items", default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<LodbodPaymentLineItem>,
}

pub fn build_lodbod_webhook_url(base_url: &str) -> Option<String> {
    let trimmed = base_url.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(format!(
        "{}/{}",
        trimmed.trim_end_matches('/'),
        LODBOD_PAYMENT_UPDATES_WEBHOOK_PATH
    ))
}

pub fn parse_echo_lodbod_bill_webhook(raw: Option<&str>) -> bool {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    !(val.eq_ignore_ascii_case("false")
        || val.eq_ignore_ascii_case("0")
        || val.eq_ignore_ascii_case("no")
        || val.eq_ignore_ascii_case("off"))
}

pub fn should_echo_lodbod_bill_webhook() -> bool {
    let env_val = std::env::var("ECHO_LODBOD_BILL_WEBHOOK").ok();
    parse_echo_lodbod_bill_webhook(env_val.as_deref())
}

pub fn resolve_lodbod_webhook_url() -> Option<String> {
    for key in ["LODBOD_BASE_URL", "LODBOD_WEBHOOK_BASE_URL"] {
        if let Ok(base) = std::env::var(key) {
            if let Some(url) = build_lodbod_webhook_url(&base) {
                return Some(url);
            }
        }
    }
    None
}

pub fn resolve_lodbod_webhook_token() -> String {
    for key in [
        "LODBOD_WEBHOOK_SERVICE_TOKEN",
        "LODBOD_WEBHOOK_TOKEN",
        "LODBOD_SERVICE_TOKEN",
        "DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN",
    ] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LodbodWebhookConfig {
    pub url: String,
    pub service_token: String,
    pub echo_lodbod_bill_webhook: bool,
}

impl LodbodWebhookConfig {
    pub fn from_env() -> Option<Self> {
        let url = resolve_lodbod_webhook_url()?;
        Some(Self {
            url,
            service_token: resolve_lodbod_webhook_token(),
            echo_lodbod_bill_webhook: should_echo_lodbod_bill_webhook(),
        })
    }
}

pub async fn send_payment_update_to_lodbod_with_token(
    payload: &LodbodPaymentUpdatePayload,
    receiver_url: &str,
    service_token: Option<&str>,
) -> Result<(), reqwest::Error> {
    let mut req = shared_http_client()
        .post(receiver_url)
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(tok) = service_token.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.bearer_auth(tok);
    }
    req.json(payload).send().await?.error_for_status()?;
    Ok(())
}

pub async fn send_payment_update_to_lodbod(
    payload: &LodbodPaymentUpdatePayload,
    receiver_url: &str,
) -> Result<(), reqwest::Error> {
    let token = resolve_lodbod_webhook_token();
    send_payment_update_to_lodbod_with_token(payload, receiver_url, Some(&token)).await
}

pub fn spawn_lodbod_payment_update(
    payload: LodbodPaymentUpdatePayload,
    is_lodbod_origin: bool,
) -> bool {
    let Some(cfg) = LodbodWebhookConfig::from_env() else {
        return false;
    };
    if is_lodbod_origin && !cfg.echo_lodbod_bill_webhook {
        return false;
    }
    tokio::spawn(async move {
        if let Err(err) = send_payment_update_to_lodbod_with_token(
            &payload,
            &cfg.url,
            Some(&cfg.service_token),
        )
        .await
        {
            eprintln!(
                "Failed to deliver Lodbod payment update webhook {} ({}): {:?}",
                payload.event_id, payload.event_type, err
            );
        }
    });
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct EnvGuard {
        saved: Vec<(String, Option<String>)>,
    }

    impl EnvGuard {
        fn set(vars: &[(&str, Option<&str>)]) -> Self {
            let mut saved = Vec::with_capacity(vars.len());
            for (k, v) in vars {
                saved.push(((*k).to_string(), std::env::var(k).ok()));
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, old) in self.saved.drain(..).rev() {
                match old {
                    Some(val) => std::env::set_var(&k, val),
                    None => std::env::remove_var(&k),
                }
            }
        }
    }

    fn sample_payload(event_type: &str) -> LodbodPaymentUpdatePayload {
        LodbodPaymentUpdatePayload {
            event_id: "EVT-1001".to_string(),
            event_type: event_type.to_string(),
            occurred_at: "2026-10-28T11:45:00+05:45".to_string(),
            sthaniya_branch: "lodbod".to_string(),
            vehicle_id: "35997".to_string(),
            vehicle_number: "Ga Pra-23-45-GA-3320".to_string(),
            billing_id: "BILL-176".to_string(),
            fee_id: "FEE-01".to_string(),
            fee_title: "Sadahitkosh Sulka".to_string(),
            fiscal_year: "2082/2083".to_string(),
            billing_period: "2082-04".to_string(),
            amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "CASH".to_string(),
            payment_date: "2026-10-28".to_string(),
            receipt_number: "MAIN.215".to_string(),
            receipt_url: None,
            due_date: Some("2026-10-31".to_string()),
            lodbod_payment_reference_id: None,
            transaction_id: None,
            items: Vec::new(),
        }
    }

    #[test]
    fn test_webhook_url_and_echo_env_helpers() {
        assert_eq!(
            build_lodbod_webhook_url("https://lodbod.example.com"),
            Some("https://lodbod.example.com/_webhooks/lodbod/billing/payment-updates".to_string())
        );
        assert_eq!(
            build_lodbod_webhook_url("https://lodbod.example.com///"),
            Some("https://lodbod.example.com/_webhooks/lodbod/billing/payment-updates".to_string())
        );
        assert_eq!(
            build_lodbod_webhook_url("https://lodbod.example.com/api"),
            Some("https://lodbod.example.com/api/_webhooks/lodbod/billing/payment-updates".to_string())
        );
        assert_eq!(build_lodbod_webhook_url(""), None);
        assert_eq!(build_lodbod_webhook_url("   \t\n  "), None);

        for truthy in [None, Some(""), Some("   "), Some("true"), Some("TRUE"), Some("1"), Some("yes"), Some("on")] {
            assert!(parse_echo_lodbod_bill_webhook(truthy), "expected true for {truthy:?}");
        }
        for falsy in [Some("false"), Some("FALSE"), Some("False"), Some("0"), Some("no"), Some("off"), Some("  OFF  ")] {
            assert!(!parse_echo_lodbod_bill_webhook(falsy), "expected false for {falsy:?}");
        }
    }

    #[test]
    fn test_payload_serialization_keys_and_explicit_nulls() {
        let mut p = sample_payload(LODBOD_EVENT_PAYMENT_RECORDED);
        p.due_date = None;
        let val = serde_json::to_value(&p).unwrap();
        let obj = val.as_object().unwrap();
        assert_eq!(obj.len(), 21);
        assert_eq!(val["sthaniyaBranch"], "lodbod");
        assert!(obj.get("organizationCode").is_none());
        assert_eq!(val["receiptUrl"], serde_json::Value::Null);
        assert_eq!(val["dueDate"], serde_json::Value::Null);
        assert_eq!(val["lodbodPaymentReferenceId"], serde_json::Value::Null);
        assert_eq!(val["transactionId"], serde_json::Value::Null);
        assert!(obj.get("esewaTransactionId").is_none());
        assert!(obj.get("items").is_none());
        assert_eq!(val["fiscalYear"], "2082/2083");

        // Legacy alias deserialization + populated items + receiptUrl
        let legacy_json = serde_json::json!({
            "eventId": "EVT-LEGACY",
            "eventType": "BILLING_PAYMENT_RECORDED",
            "occurredAt": "2026-10-28T11:45:00+05:45",
            "sthaniyaBranch": "lodbod",
            "vehicleId": "35997",
            "vehicleNumber": "Ga Pra-23-45-GA-3320",
            "billingId": "BILL-176",
            "feeId": "FEE-01,FEE-02",
            "feeTitle": "Sadahitkosh Sulka, Membership Renewal",
            "fiscalYear": "2083/2084",
            "billingPeriod": "2083-04, 2083/2084",
            "amount": "2500.00",
            "currency": "NPR",
            "paymentStatus": "PAID",
            "paymentMethod": "अनलाइन",
            "paymentDate": "2026-10-28",
            "receiptNumber": "ONL-0001",
            "dueDate": null,
            "lodbodPaymentReferenceId": "LB-1",
            "esewaTransactionId": "ESW-LEGACY-99",
            "items": [
                { "feeId": "FEE-01", "feeTitle": "Sadahitkosh Sulka", "billingPeriod": "2083-04", "amount": "2000.00" },
                { "feeId": "FEE-02", "feeTitle": "Membership Renewal", "billingPeriod": "2083/2084", "amount": "500.00" }
            ]
        });
        let parsed: LodbodPaymentUpdatePayload = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(parsed.transaction_id.as_deref(), Some("ESW-LEGACY-99"));
        assert_eq!(parsed.receipt_url, None);
        assert_eq!(parsed.items.len(), 2);
        let reserialized = serde_json::to_value(&parsed).unwrap();
        assert_eq!(reserialized["transactionId"], "ESW-LEGACY-99");
        assert!(reserialized.get("esewaTransactionId").is_none());
        assert_eq!(reserialized["receiptUrl"], serde_json::Value::Null);
        assert_eq!(reserialized["items"].as_array().unwrap().len(), 2);
        assert_eq!(reserialized["items"][0]["feeId"], "FEE-01");
        assert_eq!(reserialized["items"][1]["billingPeriod"], "2083/2084");
    }

    #[tokio::test]
    async fn test_webhook_token_precedence_and_config_from_env() {
        let _lock = ENV_LOCK.lock().await;
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_BASE_URL", Some("https://lb.test/")),
                ("LODBOD_WEBHOOK_BASE_URL", None),
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", None),
                ("LODBOD_WEBHOOK_TOKEN", None),
                ("LODBOD_SERVICE_TOKEN", None),
                ("DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN", None),
                ("ECHO_LODBOD_BILL_WEBHOOK", None),
            ]);
            let cfg = LodbodWebhookConfig::from_env().unwrap();
            assert_eq!(
                cfg.url,
                "https://lb.test/_webhooks/lodbod/billing/payment-updates"
            );
            assert_eq!(cfg.service_token, DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN);
            assert!(cfg.echo_lodbod_bill_webhook);
        }
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_BASE_URL", None),
                ("LODBOD_WEBHOOK_BASE_URL", Some("https://testapi.lodbod.com/")),
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", None),
                ("LODBOD_WEBHOOK_TOKEN", None),
                ("LODBOD_SERVICE_TOKEN", None),
                ("DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN", Some("env-default-tok-99")),
                ("ECHO_LODBOD_BILL_WEBHOOK", None),
            ]);
            let cfg = LodbodWebhookConfig::from_env().unwrap();
            assert_eq!(
                cfg.url,
                "https://testapi.lodbod.com/_webhooks/lodbod/billing/payment-updates"
            );
            assert_eq!(cfg.service_token, "env-default-tok-99");
        }
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_BASE_URL", Some("https://lb.test")),
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", Some("tok-1")),
                ("LODBOD_WEBHOOK_TOKEN", Some("tok-2")),
                ("LODBOD_SERVICE_TOKEN", Some("tok-3")),
                ("ECHO_LODBOD_BILL_WEBHOOK", Some("false")),
            ]);
            let cfg = LodbodWebhookConfig::from_env().unwrap();
            assert_eq!(cfg.service_token, "tok-1");
            assert!(!cfg.echo_lodbod_bill_webhook);
        }
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", Some("   ")),
                ("LODBOD_WEBHOOK_TOKEN", Some("tok-2")),
                ("LODBOD_SERVICE_TOKEN", Some("tok-3")),
            ]);
            assert_eq!(resolve_lodbod_webhook_token(), "tok-2");
        }
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", None),
                ("LODBOD_WEBHOOK_TOKEN", None),
                ("LODBOD_SERVICE_TOKEN", Some("tok-3")),
            ]);
            assert_eq!(resolve_lodbod_webhook_token(), "tok-3");
        }
    }

    async fn spawn_capture_server(
        status_line: &'static str,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<(String, serde_json::Value)>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let tx_req = tx.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let mut total = 0usize;
                    loop {
                        let Ok(n) = socket.read(&mut buf[total..]).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        total += n;
                        if let Some(pos) = buf[..total].windows(4).position(|w| w == b"\r\n\r\n") {
                            let cl = String::from_utf8_lossy(&buf[..pos])
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        v.trim().parse::<usize>().ok()
                                    } else {
                                        None
                                    }
                                })
                                .unwrap_or(0);
                            while total < pos + 4 + cl {
                                let Ok(m) = socket.read(&mut buf[total..]).await else {
                                    break;
                                };
                                if m == 0 {
                                    break;
                                }
                                total += m;
                            }
                            break;
                        }
                    }
                    let full = String::from_utf8_lossy(&buf[..total]).to_string();
                    let body = full.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
                    let json: serde_json::Value =
                        serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
                    let _ = tx_req.send((full, json));
                    let resp = format!("{status_line}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK");
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.flush().await;
                });
            }
        });
        (addr, rx, handle)
    }

    #[tokio::test]
    async fn test_live_http_delivery_headers_status_and_echo_toggle() {
        let _lock = ENV_LOCK.lock().await;
        let (addr, mut rx, server) = spawn_capture_server("HTTP/1.1 200 OK").await;
        let base_url = format!("http://{addr}/");
        let target_url = build_lodbod_webhook_url(&base_url).unwrap();

        let p = sample_payload(LODBOD_EVENT_PAYMENT_RECORDED);
        send_payment_update_to_lodbod_with_token(&p, &target_url, Some("custom-bearer-token"))
            .await
            .expect("200 OK expected");
        let (raw, json) = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(raw.starts_with("POST /_webhooks/lodbod/billing/payment-updates "));
        assert!(raw.to_ascii_lowercase().contains("authorization: bearer custom-bearer-token"));
        assert!(raw.to_ascii_lowercase().contains("content-type: application/json"));
        assert_eq!(json["eventType"], "BILLING_PAYMENT_RECORDED");

        // Error propagation on 500
        let (err_addr, _err_rx, err_server) =
            spawn_capture_server("HTTP/1.1 500 Internal Server Error").await;
        let err_url = format!("http://{err_addr}/{LODBOD_PAYMENT_UPDATES_WEBHOOK_PATH}");
        let err = send_payment_update_to_lodbod_with_token(&p, &err_url, None).await;
        assert!(err.is_err());
        err_server.abort();

        // spawn_lodbod_payment_update echo gating
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_BASE_URL", Some(&base_url)),
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", None),
                ("ECHO_LODBOD_BILL_WEBHOOK", None),
            ]);
            assert!(spawn_lodbod_payment_update(sample_payload(LODBOD_EVENT_PAYMENT_RECORDED), true));
            let (raw_echo, json_echo) =
                tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(raw_echo.contains(&format!("Bearer {DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN}")));
            assert_eq!(json_echo["eventType"], "BILLING_PAYMENT_RECORDED");

            std::env::set_var("ECHO_LODBOD_BILL_WEBHOOK", "false");
            assert!(!spawn_lodbod_payment_update(sample_payload(LODBOD_EVENT_PAYMENT_RECORDED), true));
            assert!(spawn_lodbod_payment_update(sample_payload(LODBOD_EVENT_PAYMENT_CHANGED), false));
            let (_raw_counter, json_counter) =
                tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(json_counter["eventType"], "BILLING_PAYMENT_CHANGED");
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            assert!(rx.try_recv().is_err());
        }

        // Fallback env vars: LODBOD_WEBHOOK_BASE_URL + DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
        {
            let _g = EnvGuard::set(&[
                ("LODBOD_BASE_URL", None),
                ("LODBOD_WEBHOOK_BASE_URL", Some(&base_url)),
                ("LODBOD_WEBHOOK_SERVICE_TOKEN", None),
                ("LODBOD_WEBHOOK_TOKEN", None),
                ("LODBOD_SERVICE_TOKEN", None),
                ("DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN", Some(DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN)),
                ("ECHO_LODBOD_BILL_WEBHOOK", None),
            ]);
            assert!(spawn_lodbod_payment_update(sample_payload(LODBOD_EVENT_PAYMENT_RECORDED), false));
            let (raw_fb, json_fb) =
                tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(raw_fb.starts_with("POST /_webhooks/lodbod/billing/payment-updates "));
            assert!(raw_fb.contains(&format!("Bearer {DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN}")));
            assert_eq!(json_fb["eventType"], "BILLING_PAYMENT_RECORDED");
        }

        server.abort();
    }
}
