use anyhow::{bail, Context, Result};
use narayani_core::ascii_digits_cow;
use reqwest::{Client, StatusCode, Url};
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

/// Normalizes a raw `TQMS_BASE_URL` string by trimming whitespace/CR/LF,
/// stripping matching surrounding quotes, and trimming trailing slashes.
pub fn normalize_tqms_base_url(raw: &str) -> Option<String> {
    let mut s = raw.trim();
    if (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
    {
        s = s[1..s.len() - 1].trim();
    }
    let normalized = s.trim_end_matches('/');
    if normalized.is_empty() {
        None
    } else {
        Some(normalized.to_string())
    }
}

fn resolve_tqms_base_url_from<F: Fn(&str) -> Option<String>>(lookup: F) -> Option<String> {
    lookup("TQMS_BASE_URL")
        .and_then(|v| normalize_tqms_base_url(&v))
        .or_else(|| lookup("tqms_base_url").and_then(|v| normalize_tqms_base_url(&v)))
}

fn build_tqms_http_client(timeout: Duration) -> Client {
    match Client::builder()
        .pool_max_idle_per_host(64)
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(30))
        .timeout(timeout)
        .build()
    {
        Ok(client) => client,
        Err(err) => {
            eprintln!("[TQMS] Failed to build HTTP client: {err:?}");
            Client::new()
        }
    }
}

fn build_endpoint_url(base_url: &str, segments: &[&str]) -> Result<Url> {
    let mut url =
        Url::parse(base_url).with_context(|| format!("Invalid TQMS base URL: {base_url}"))?;
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("TQMS base URL `{base_url}` cannot be a base"))?;
        path.pop_if_empty();
        for seg in segments {
            if !seg.is_empty() {
                path.push(seg);
            }
        }
    }
    Ok(url)
}

fn non_empty_env_or_default(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn truncate_snippet(body: &str, max_chars: usize) -> String {
    body.chars().take(max_chars).collect()
}

#[allow(dead_code)]
pub async fn check_validity(tqms_client: TQMSClient) -> Result<TQMSClient> {
    let _ = tqms_client.ensure_token().await?;
    Ok(tqms_client)
}

async fn fetch_token(http: &Client, base_url: &str) -> Result<String> {
    let url = build_endpoint_url(base_url, &["connect", "token"])?;
    let client_id = non_empty_env_or_default("TQMS_CLIENT_ID", "cts_client");
    let client_secret = non_empty_env_or_default("TQMS_CLIENT_SECRET", "cts_client_secret_tqms");

    let res = http
        .post(url.clone())
        .form(&[
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
            ("grant_type", "client_credentials"),
        ])
        .send()
        .await
        .with_context(|| format!("Failed to send token request to TQMS ({url})"))?;

    let status = res.status();
    if !status.is_success() {
        let body = res.text().await.unwrap_or_default();
        let snippet = truncate_snippet(&body, 300);
        bail!("Failed to get token from TQMS ({url}): HTTP {status}: {snippet}");
    }

    let json: Value = res
        .json()
        .await
        .with_context(|| format!("Failed to parse TQMS token JSON from {url}"))?;

    json["access_token"]
        .as_str()
        .map(str::to_owned)
        .context("Missing `access_token` in TQMS token response")
}

impl TQMSClient {
    pub async fn new() -> Self {
        let base_url = resolve_tqms_base_url_from(|k| std::env::var(k).ok());
        let http = build_tqms_http_client(Duration::from_secs(30));

        // Use a short 5s probe timeout at startup so an unreachable TQMS host never blocks server bind
        let token = match base_url.as_deref() {
            Some(url) => {
                let startup_http = build_tqms_http_client(Duration::from_secs(5));
                match fetch_token(&startup_http, url).await {
                    Ok(tok) => Some(tok),
                    Err(err) => {
                        eprintln!("[TQMS] Startup token probe failed for {url}: {err:#}");
                        None
                    }
                }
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

    /// Creates a TQMS client configured with an explicit base URL and lazy token acquisition.
    pub fn with_base_url(base_url: String) -> Self {
        Self {
            http: build_tqms_http_client(Duration::from_secs(30)),
            base_url: normalize_tqms_base_url(&base_url),
            auth: Arc::new(RwLock::new(TokenState::default())),
        }
    }

    pub fn with_base_url_and_token(base_url: String, token: String) -> Self {
        Self {
            http: build_tqms_http_client(Duration::from_secs(30)),
            base_url: normalize_tqms_base_url(&base_url),
            auth: Arc::new(RwLock::new(TokenState {
                token: Some(token),
                refreshed_at: Some(Instant::now()),
            })),
        }
    }

    /// Creates an offline client that never performs startup network probes or reads env vars.
    pub fn offline() -> Self {
        Self {
            http: build_tqms_http_client(Duration::from_secs(10)),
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

    /// Clears the cached bearer token so the next request fetches a fresh one.
    pub async fn invalidate_token(&self) {
        let mut state = self.auth.write().await;
        state.token = None;
        state.refreshed_at = None;
    }

    async fn refresh_token(&self) -> Result<String> {
        let mut state = self.auth.write().await;
        state.token = None;
        state.refreshed_at = None;
        let base_url = self.base_url()?;
        let new_token = fetch_token(&self.http, base_url).await?;
        state.token = Some(new_token.clone());
        state.refreshed_at = Some(Instant::now());
        Ok(new_token)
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

    /// Unified authenticated GET helper with safe URL segment encoding and single 401 refresh retry.
    async fn get_json_segments_with_timeout(
        &self,
        segments: &[&str],
        query: Option<&[(&str, &str)]>,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        let base_url = self.base_url()?;
        let url = build_endpoint_url(base_url, segments)?;
        let mut token = self.ensure_token().await?;

        for attempt in 0..2u8 {
            let mut req = self.http.get(url.as_str()).bearer_auth(&token);
            if let Some(q) = query {
                req = req.query(q);
            }
            if let Some(t) = timeout {
                req = req.timeout(t);
            }

            let res = req
                .send()
                .await
                .with_context(|| format!("TQMS request to {url} failed"))?;
            let status = res.status();
            if status == StatusCode::UNAUTHORIZED && attempt == 0 {
                token = self.refresh_token().await?;
                continue;
            }
            if !status.is_success() {
                let body = res.text().await.unwrap_or_default();
                let snippet = truncate_snippet(&body, 300);
                bail!("TQMS request to {url} failed with HTTP status {status}: {snippet}");
            }

            return res
                .json()
                .await
                .with_context(|| format!("Failed to parse TQMS JSON response from {url}"));
        }

        unreachable!("401 retry loop always returns on attempt 1")
    }

    pub async fn get_vehicle_details(&self, vehicle_number: &str) -> Result<Value> {
        let normalized = ascii_digits_cow(vehicle_number);
        self.get_json_segments_with_timeout(
            &["api", "v1", "cts", "vehicle", normalized.as_ref()],
            None,
            None,
        )
        .await
    }

    pub async fn get_vehicle_details_with_timeout(
        &self,
        vehicle_number: &str,
        timeout: Duration,
    ) -> Result<Value> {
        let normalized = ascii_digits_cow(vehicle_number);
        self.get_json_segments_with_timeout(
            &["api", "v1", "cts", "vehicle", normalized.as_ref()],
            None,
            Some(timeout),
        )
        .await
    }

    pub async fn get_vehicle_documents(&self, vehicle_number: &str) -> Result<Value> {
        let normalized = ascii_digits_cow(vehicle_number);
        self.get_json_segments_with_timeout(
            &["api", "v1", "cts", "vehicle", normalized.as_ref(), "documents"],
            None,
            None,
        )
        .await
    }

    pub async fn get_vehicle_documents_with_timeout(
        &self,
        vehicle_number: &str,
        timeout: Duration,
    ) -> Result<Value> {
        let normalized = ascii_digits_cow(vehicle_number);
        self.get_json_segments_with_timeout(
            &["api", "v1", "cts", "vehicle", normalized.as_ref(), "documents"],
            None,
            Some(timeout),
        )
        .await
    }

    pub async fn validate_vehicles(&self, vehicle_number: &str) -> Result<Value> {
        let normalized = ascii_digits_cow(vehicle_number);
        self.get_json_segments_with_timeout(
            &["api", "v1", "cts", "vehicle", normalized.as_ref(), "validate"],
            None,
            None,
        )
        .await
    }

    pub async fn search_vehicles_with_timeout(
        &self,
        params: VehicleSearchParameters,
        timeout: Duration,
    ) -> Result<Value> {
        let normalized_vehicle_number = params
            .vehicle_number
            .as_deref()
            .map(ascii_digits_cow)
            .unwrap_or(std::borrow::Cow::Borrowed(""));
        let mut page_buf = itoa::Buffer::new();
        let mut size_buf = itoa::Buffer::new();
        let page_str = page_buf.format(params.page.unwrap_or(1));
        let size_str = size_buf.format(params.page_size.unwrap_or(20));
        let owner_str = params.owner_name.as_deref().unwrap_or("");
        let branch_str = params.sangh_branch.as_deref().unwrap_or("");
        let status_str = params.status.as_ref().map_or("", Status::as_str);

        // Properly URL-encodes parameters (spaces, Nepali script, symbols, etc.)
        let query = [
            ("page", page_str),
            ("pageSize", size_str),
            ("vehicleNumber", normalized_vehicle_number.as_ref()),
            ("ownerName", owner_str),
            ("sanghBranch", branch_str),
            ("status", status_str),
        ];

        self.get_json_segments_with_timeout(
            &["api", "v1", "cts", "vehicle", "search"],
            Some(&query),
            Some(timeout),
        )
        .await
    }

    pub async fn search_vehicles(
        &self,
        params: VehicleSearchParameters,
    ) -> Result<Value> {
        let timeout_secs = std::env::var("TQMS_SEARCH_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(15);

        self.search_vehicles_with_timeout(params, Duration::from_secs(timeout_secs))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn read_http_request(socket: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::with_capacity(2048);
        let mut tmp = [0u8; 1024];
        loop {
            let n = socket.read(&mut tmp).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            let text = String::from_utf8_lossy(&buf);
            if let Some(hdr_end) = text.find("\r\n\r\n") {
                let content_len = text[..hdr_end]
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            v.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                if buf.len() >= hdr_end + 4 + content_len {
                    break;
                }
            }
        }
        String::from_utf8_lossy(&buf).to_string()
    }

    async fn write_json_response(
        socket: &mut tokio::net::TcpStream,
        status_line: &str,
        body: &str,
    ) {
        let resp = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = socket.write_all(resp.as_bytes()).await;
    }

    #[test]
    fn normalize_and_resolve_tqms_base_url_handles_slash_whitespace_quotes_and_lowercase_env() {
        assert_eq!(
            normalize_tqms_base_url("https://tqms.ftten.org.np/"),
            Some("https://tqms.ftten.org.np".to_string())
        );
        assert_eq!(
            normalize_tqms_base_url("  \"https://tqms.ftten.org.np///\" \r\n "),
            Some("https://tqms.ftten.org.np".to_string())
        );
        assert_eq!(
            normalize_tqms_base_url(" 'https://tqms.ftten.org.np/sub/' "),
            Some("https://tqms.ftten.org.np/sub".to_string())
        );
        assert_eq!(normalize_tqms_base_url("   \"\"  "), None);
        assert_eq!(normalize_tqms_base_url(""), None);

        // Prefers TQMS_BASE_URL when set, falls back to lowercase tqms_base_url
        let only_lower = |k: &str| match k {
            "TQMS_BASE_URL" => Some("   ".to_string()),
            "tqms_base_url" => Some(" https://tqms.ftten.org.np/ ".to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_tqms_base_url_from(only_lower),
            Some("https://tqms.ftten.org.np".to_string())
        );

        let both = |k: &str| match k {
            "TQMS_BASE_URL" => Some("https://primary.example.com/".to_string()),
            "tqms_base_url" => Some("https://fallback.example.com/".to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_tqms_base_url_from(both),
            Some("https://primary.example.com".to_string())
        );
    }

    #[tokio::test]
    async fn mock_tqms_token_fetch_and_401_automatic_refresh_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token_calls = Arc::new(AtomicUsize::new(0));
        let search_calls = Arc::new(AtomicUsize::new(0));
        let tc = token_calls.clone();
        let sc = search_calls.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let tc = tc.clone();
                let sc = sc.clone();
                tokio::spawn(async move {
                    let req = read_http_request(&mut socket).await;
                    let first_line = req.lines().next().unwrap_or("");
                    if first_line.starts_with("POST /connect/token ") {
                        let n = tc.fetch_add(1, Ordering::SeqCst) + 1;
                        let body = format!(r#"{{"access_token":"fresh-token-{n}","expires_in":3600}}"#);
                        write_json_response(&mut socket, "200 OK", &body).await;
                    } else if first_line.starts_with("GET /api/v1/cts/vehicle/search") {
                        sc.fetch_add(1, Ordering::SeqCst);
                        let has_fresh = req.contains("Authorization: Bearer fresh-token-")
                            || req.contains("authorization: Bearer fresh-token-");
                        if has_fresh {
                            let body = r#"{"Code":200,"Message":"Success","Data":{"Data":[{"VehicleId":1}]}}"#;
                            write_json_response(&mut socket, "200 OK", body).await;
                        } else {
                            let body = r#"{"error":"invalid_token"}"#;
                            write_json_response(&mut socket, "401 Unauthorized", body).await;
                        }
                    } else {
                        write_json_response(&mut socket, "404 Not Found", "{}").await;
                    }
                });
            }
        });

        let client = TQMSClient::with_base_url_and_token(
            format!("  \"http://{addr}/\"  "),
            "stale-token".to_string(),
        );
        let res = client
            .search_vehicles(VehicleSearchParameters {
                page: Some(1),
                page_size: Some(20),
                vehicle_number: Some("BA-2-PA-2".to_string()),
                owner_name: None,
                sangh_branch: None,
                status: None,
            })
            .await
            .expect("401 should refresh token and retry cleanly");

        assert_eq!(res["Code"], 200);
        assert_eq!(token_calls.load(Ordering::SeqCst), 1);
        assert_eq!(search_calls.load(Ordering::SeqCst), 2);
        assert_eq!(client.ensure_token().await.unwrap(), "fresh-token-1");

        server.abort();
    }

    #[tokio::test]
    async fn mock_tqms_search_details_documents_and_validate_with_special_chars_and_trailing_slash() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let rec_clone = recorded.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let rec = rec_clone.clone();
                tokio::spawn(async move {
                    let req = read_http_request(&mut socket).await;
                    let first_line = req.lines().next().unwrap_or("").to_string();
                    rec.lock().await.push(first_line.clone());
                    if first_line.starts_with("POST /connect/token ") {
                        write_json_response(
                            &mut socket,
                            "200 OK",
                            r#"{"access_token":"tok-abc","expires_in":3600}"#,
                        )
                        .await;
                    } else {
                        write_json_response(
                            &mut socket,
                            "200 OK",
                            r#"{"Code":200,"Message":"Success","Data":{}}"#,
                        )
                        .await;
                    }
                });
            }
        });

        let client = TQMSClient::with_base_url(format!("http://{addr}/"));
        let res = client
            .get_vehicle_details("Ga Pra-१२-12#?%")
            .await
            .expect("details ok");
        assert_eq!(res["Code"], 200);

        let doc_res = client
            .get_vehicle_documents("Ga Pra-12 34")
            .await
            .expect("docs ok");
        assert_eq!(doc_res["Code"], 200);

        let val_res = client
            .validate_vehicles("BA-2-PA-2")
            .await
            .expect("validate ok");
        assert_eq!(val_res["Code"], 200);

        let lines = recorded.lock().await.clone();
        assert!(lines[0].starts_with("POST /connect/token "));
        assert!(lines[1].starts_with("GET /api/v1/cts/vehicle/Ga%20Pra-12-12%23%3F%25 "));
        assert!(lines[2].starts_with("GET /api/v1/cts/vehicle/Ga%20Pra-12%2034/documents "));
        assert!(lines[3].starts_with("GET /api/v1/cts/vehicle/BA-2-PA-2/validate "));

        server.abort();
    }

    #[tokio::test]
    async fn mock_tqms_search_with_custom_timeout_enforces_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _ = read_http_request(&mut socket).await;
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    write_json_response(&mut socket, "200 OK", r#"{"Code":200}"#).await;
                });
            }
        });

        let client = TQMSClient::with_base_url_and_token(
            format!("http://{addr}/"),
            "tok-fast".to_string(),
        );
        let err = client
            .search_vehicles_with_timeout(
                VehicleSearchParameters {
                    page: Some(1),
                    page_size: Some(200),
                    vehicle_number: None,
                    owner_name: None,
                    sangh_branch: None,
                    status: None,
                },
                Duration::from_millis(80),
            )
            .await
            .expect_err("custom timeout must cancel slow server response");
        assert!(
            format!("{err:#}").to_lowercase().contains("timed out")
                || format!("{err:#}").contains("deadline")
                || format!("{err:#}").contains("failed"),
            "unexpected timeout error: {err:#}"
        );

        server.abort();
    }

    #[tokio::test]
    #[ignore = "live network request to https://tqms.ftten.org.np/"]
    async fn live_tqms_ftten_token_search_details_documents_and_validate() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = TQMSClient::with_base_url("https://tqms.ftten.org.np/".to_string());

        let token = client
            .ensure_token()
            .await
            .expect("live token request to https://tqms.ftten.org.np/ must succeed");
        assert!(!token.is_empty());

        let s20 = client
            .search_vehicles(VehicleSearchParameters {
                page: Some(1),
                page_size: Some(20),
                vehicle_number: None,
                owner_name: None,
                sangh_branch: None,
                status: None,
            })
            .await
            .expect("live pageSize=20 search must succeed");
        assert_eq!(s20["Code"], 200);

        let s50 = client
            .search_vehicles(VehicleSearchParameters {
                page: Some(1),
                page_size: Some(50),
                vehicle_number: None,
                owner_name: None,
                sangh_branch: None,
                status: Some(Status::ACTIVE),
            })
            .await
            .expect("live pageSize=50 search must succeed");
        assert_eq!(s50["Code"], 200);

        let items = s50["Data"]["Data"]
            .as_array()
            .expect("live search Data.Data must be an array");
        assert!(!items.is_empty(), "live TQMS search returned no active vehicles");
        let first_plate = items[0]["VehicleNumber"]
            .as_str()
            .expect("VehicleNumber present");

        let val = client
            .validate_vehicles(first_plate)
            .await
            .expect("live validate_vehicles must succeed");
        assert_eq!(val["Code"], 200);

        let details = client
            .get_vehicle_details(first_plate)
            .await
            .expect("live get_vehicle_details must succeed");
        assert_eq!(details["Code"], 200);

        let docs = client
            .get_vehicle_documents(first_plate)
            .await
            .expect("live get_vehicle_documents must succeed");
        assert_eq!(docs["Code"], 200);

        println!(
            "[LIVE TQMS] plate={first_plate} total_items={} s20_count={} s50_count={}",
            s20["Data"]["Paging"]["TotalItems"],
            s20["Data"]["Data"].as_array().map(|a| a.len()).unwrap_or(0),
            items.len()
        );
    }

    #[tokio::test]
    #[ignore = "live network request to https://tqms.ftten.org.np/"]
    async fn live_tqms_ftten_sync_timeout_handles_large_page_size() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = TQMSClient::with_base_url("https://tqms.ftten.org.np/".to_string());

        let t200 = Instant::now();
        let s200 = client
            .search_vehicles_with_timeout(
                VehicleSearchParameters {
                    page: Some(1),
                    page_size: Some(200),
                    vehicle_number: None,
                    owner_name: None,
                    sangh_branch: None,
                    status: None,
                },
                Duration::from_secs(30),
            )
            .await
            .expect("live pageSize=200 sync page with 30s timeout must succeed");
        assert_eq!(s200["Code"], 200);
        let d200 = t200.elapsed();

        let t500 = Instant::now();
        let s500 = client
            .search_vehicles_with_timeout(
                VehicleSearchParameters {
                    page: Some(1),
                    page_size: Some(500),
                    vehicle_number: None,
                    owner_name: None,
                    sangh_branch: None,
                    status: None,
                },
                Duration::from_secs(30),
            )
            .await
            .expect("live pageSize=500 sync page with 30s timeout must succeed");
        assert_eq!(s500["Code"], 200);
        let d500 = t500.elapsed();

        println!(
            "[LIVE TQMS SYNC TIMING] pageSize=200 {:?} (count={}), pageSize=500 {:?} (count={})",
            d200,
            s200["Data"]["Data"].as_array().map(|a| a.len()).unwrap_or(0),
            d500,
            s500["Data"]["Data"].as_array().map(|a| a.len()).unwrap_or(0),
        );
    }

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
