use anyhow::{bail, Context, Result};
use narayani_core::normalize_ascii_digits;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum Status {
    ACTIVE,
    SUSPENDED,
    DEREGISTERED,
}

impl Status {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::ACTIVE => "ACTIVE",
            Self::SUSPENDED => "SUSPENDED",
            Self::DEREGISTERED => "DEREGISTERED",
        }
    }
}

// Sample of search url /api/v1/cts/vehicle/search?page=1&pageSize=20&vehicleNumber=&ownerName=&sanghBranch=&status=
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VehicleSearchParameters {
    pub page: Option<u32>,
    pub page_size: Option<u32>,
    pub vehicle_number: Option<String>,
    pub owner_name: Option<String>,
    pub sangh_branch: Option<String>,
    pub status: Option<Status>,
}

impl VehicleSearchParameters {
    pub fn is_empty(&self) -> bool {
        self.vehicle_number.is_none()
            && self.owner_name.is_none()
            && self.sangh_branch.is_none()
            && self.status.is_none()
    }
}

#[derive(Clone, Default)]
struct TokenState {
    token: Option<String>,
    refreshed_at: Option<Instant>,
}

#[derive(Clone)]
pub struct TQMSClient {
    http: Client,
    base_url: Option<String>,
    auth: Arc<RwLock<TokenState>>,
}

#[allow(dead_code)]
pub async fn check_validity(tqms_client: TQMSClient) -> Result<TQMSClient> {
    let _ = tqms_client.ensure_token().await?;
    Ok(tqms_client)
}

async fn fetch_token(http: &Client, base_url: &str) -> Result<String> {
    let url = format!("{}/connect/token", base_url.trim_end_matches('/'));
    let res = http
        .post(&url)
        .form(&[
            ("client_id", "cts_client"),
            ("client_secret", "cts_client_secret_tqms"),
            ("grant_type", "client_credentials"),
        ])
        .send()
        .await
        .context("Failed to send token request to TQMS")?;

    let status = res.status();
    if !status.is_success() {
        bail!("Failed to get token from TQMS: HTTP {status}");
    }

    let json: Value = res
        .json()
        .await
        .context("Failed to parse TQMS token JSON")?;

    json["access_token"]
        .as_str()
        .map( str::to_owned)
        .context("Missing `access_token` in TQMS token response")
}

impl TQMSClient {
    pub async fn new() -> Self {
        let base_url = std::env::var("TQMS_BASE_URL")
            .ok()
            .map(|u| u.trim_end_matches('/').to_string());

        let http = Client::builder()
            .pool_max_idle_per_host(100)
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_default();

        // Use a short 3s probe timeout at startup so an unreachable TQMS host never blocks server bind
        let token = match base_url.as_deref() {
            Some(url) => {
                let startup_http = Client::builder()
                    .timeout(Duration::from_secs(3))
                    .build()
                    .unwrap_or_else(|_| http.clone());
                fetch_token(&startup_http, url).await.ok()
            }
            None => None,
        };

        let refreshed_at = token.as_ref().map(|_| Instant::now());

        Self {
            http,
            base_url,
            auth: Arc::new(RwLock::new(TokenState {
                token,
                refreshed_at,
            })),
        }
    }

    pub fn with_base_url_and_token(base_url: String, token: String) -> Self {
        let http = Client::builder()
            .pool_max_idle_per_host(100)
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_default();

        Self {
            http,
            base_url: Some(base_url.trim_end_matches('/').to_string()),
            auth: Arc::new(RwLock::new(TokenState {
                token: Some(token),
                refreshed_at: Some(Instant::now()),
            })),
        }
    }

    /// Creates an offline client that never performs startup network probes or reads env vars.
    pub fn offline() -> Self {
        Self {
            http: Client::new(),
            base_url: None,
            auth: Arc::new(RwLock::new(TokenState {
                token: None,
                refreshed_at: None,
            })),
        }
    }

    fn base_url(&self) -> Result<&str> {
        self.base_url
            .as_deref()
            .context("TQMS_BASE_URL environment variable is not set")
    }

    pub fn base_url_key(&self) -> Option<&str> {
        self.base_url.as_deref()
    }

    /// Thread-safe token validation and refresh. Prevents expired token bugs
    /// across clones and avoids stampeding token requests during concurrent calls.
    pub async fn ensure_token(&self) -> Result<String> {
        {
            let state = self.auth.read().await;
            if let (Some(token), Some(ts)) = (&state.token, state.refreshed_at) {
                if !token.is_empty() && ts.elapsed() <= Duration::from_secs(600) {
                    return Ok(token.clone());
                }
            }
        }

        let mut state = self.auth.write().await;
        // Double-check in case another task refreshed while waiting for the write lock
        if let (Some(token), Some(ts)) = (&state.token, state.refreshed_at) {
            if !token.is_empty() && ts.elapsed() <= Duration::from_secs(600) {
                return Ok(token.clone());
            }
        }

        let base_url = self.base_url()?;
        let new_token = fetch_token(&self.http, base_url).await?;
        state.token = Some(new_token.clone());
        state.refreshed_at = Some(Instant::now());

        Ok(new_token)
    }

    /// Unified authenticated GET helper eliminating boilerplate and server-crashing panics.
    async fn get_json(&self, endpoint: &str, query: Option<&[(&str, String)]>) -> Result<Value> {
        self.get_json_with_timeout(endpoint, query, None).await
    }

    async fn get_json_with_timeout(
        &self,
        endpoint: &str,
        query: Option<&[(&str, String)]>,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        let token = self.ensure_token().await?;
        let base_url = self.base_url()?;
        let url = format!("{}/{}", base_url, endpoint.trim_start_matches('/'));

        let mut req = self.http.get(&url).bearer_auth(token);
        if let Some(q) = query {
            req = req.query(q);
        }
        if let Some(t) = timeout {
            req = req.timeout(t);
        }

        let res = req.send().await?;
        let status = res.status();
        if !status.is_success() {
            bail!("TQMS request to {url} failed with HTTP status: {status}");
        }

        res.json().await.context("Failed to parse TQMS JSON response")
    }

    pub async fn get_vehicle_details(&self, vehicle_number: &str) -> Result<Value> {
        let normalized = normalize_ascii_digits(vehicle_number);
        let path = format!("api/v1/cts/vehicle/{normalized}");
        self.get_json(&path, None).await
    }

    pub async fn get_vehicle_details_with_timeout(
        &self,
        vehicle_number: &str,
        timeout: Duration,
    ) -> Result<Value> {
        let normalized = normalize_ascii_digits(vehicle_number);
        let path = format!("api/v1/cts/vehicle/{normalized}");
        self.get_json_with_timeout(&path, None, Some(timeout)).await
    }

    pub async fn get_vehicle_documents(&self, vehicle_number: &str) -> Result<Value> {
        let normalized = normalize_ascii_digits(vehicle_number);
        let path = format!("api/v1/cts/vehicle/{normalized}/documents");
        self.get_json(&path, None).await
    }

    pub async fn get_vehicle_documents_with_timeout(
        &self,
        vehicle_number: &str,
        timeout: Duration,
    ) -> Result<Value> {
        let normalized = normalize_ascii_digits(vehicle_number);
        let path = format!("api/v1/cts/vehicle/{normalized}/documents");
        self.get_json_with_timeout(&path, None, Some(timeout)).await
    }

    pub async fn validate_vehicles(&self, vehicle_number: &str) -> Result<Value> {
        let normalized = normalize_ascii_digits(vehicle_number);
        let path = format!("api/v1/cts/vehicle/{normalized}/validate");
        self.get_json(&path, None).await
    }

    pub async fn search_vehicles(
        &self,
        params: VehicleSearchParameters,
    ) -> Result<Value> {
        let normalized_vehicle_number = params
            .vehicle_number
            .as_deref()
            .map(normalize_ascii_digits)
            .unwrap_or_default();
        // Properly URL-encodes parameters (spaces, Nepali script, symbols, etc.)
        let query = [
            ("page", params.page.unwrap_or(1).to_string()),
            ("pageSize", params.page_size.unwrap_or(20).to_string()),
            ("vehicleNumber", normalized_vehicle_number),
            ("ownerName", params.owner_name.unwrap_or_default()),
            ("sanghBranch", params.sangh_branch.unwrap_or_default()),
            (
                "status",
                params
                    .status
                    .map(|s| s.as_str().to_owned())
                    .unwrap_or_default(),
            ),
        ];

        let timeout_secs = std::env::var("TQMS_SEARCH_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(8);

        self.get_json_with_timeout(
            "api/v1/cts/vehicle/search",
            Some(&query),
            Some(Duration::from_secs(timeout_secs)),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[tokio::test]
    async fn offline_tqms_client_fails_fast_without_network() {
        let client = TQMSClient::offline();
        let err = client
            .validate_vehicles("BA-1-PA-1234")
            .await
            .expect_err("offline client must error immediately");
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn test_sms_template_generation_and_rendering() {
        let settings = serde_json::json!({
            "notifications": {
                "sms": {
                    "templates": [
                        {
                            "id": "payment_confirmation",
                            "name": "Payment Receipt",
                            "active": true,
                            "channel": "SMS",
                            "content": "Vehicle {vehicleNumber} paid NPR {amount}. Receipt: {receiptNumber}."
                        }
                    ]
                }
            }
        });
        let tpls = crate::sms::generate_templates_from_value(&settings);
        assert_eq!(tpls.len(), 1);
        let mut vars = HashMap::new();
        vars.insert("vehicleNumber".into(), serde_json::json!("BA-1-PA-1234"));
        vars.insert("amount".into(), serde_json::json!("2000"));
        vars.insert("receiptNumber".into(), serde_json::json!("MAIN.1"));
        let msg = tpls[0].render_with_variables(&vars).expect("render");
        assert!(msg.contains("BA-1-PA-1234"));
        assert!(msg.contains("MAIN.1"));
    }

    #[test]
    fn perf_narayani_integrations_hot_paths() {
        let tpl = crate::sms::GeneratedSmsTemplate::from_setting_template(
            crate::sms::SettingSmsTemplate {
                id: "payment_confirmation".to_string(),
                name: None,
                active: true,
                channel: Some("SMS".to_string()),
                category: None,
                content: "Vehicle {vehicleNumber} paid {amount} ({receiptNumber})".to_string(),
            },
        );
        let mut vars = HashMap::new();
        vars.insert("vehicleNumber".into(), serde_json::json!("BA-1-PA-1234"));
        vars.insert("amount".into(), serde_json::json!("1500"));
        vars.insert("receiptNumber".into(), serde_json::json!("MAIN.10"));
        let iters = 5_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for _ in 0..iters {
            let rendered = tpl.render_with_variables(&vars).expect("render");
            sink += rendered.len();
            if let Ok(shoot) = crate::sms::parse_samaya_sms_response("SMS-SHOOT-ID/987654") {
                sink += shoot.len();
            }
        }
        let elapsed = t0.elapsed();
        assert!(sink > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-integrations] sms_template_and_parse iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }
}
