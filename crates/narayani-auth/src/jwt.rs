use chrono::{Duration, Utc};
use jsonwebtoken::{
    decode, decode_header, encode, errors::Error as JwtError, Algorithm, DecodingKey, EncodingKey,
    Header, Validation,
};
use narayani_core::Roles;
use parking_lot::RwLock;
use ring::digest;
use ring::rand::SystemRandom;
use ring::signature::{RsaKeyPair, RSA_PKCS1_SHA512};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

static JTI_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String, // Subject (user id)
    pub exp: i64,    // Expiration time
    pub iat: i64,    // Issued at
    pub role: Roles, // User role (admin or user)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jti: Option<String>,
    /// Preserves dynamic/custom role names (e.g. "Cashier", "Viewer", "SuperAdmin") alongside base `role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(
        rename = "sanghBranch",
        alias = "sangh_branch",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub sangh_branch: Option<String>,
    /// Optional list of allowed URL path prefixes/patterns restricting this token (e.g. `["/api/integrations/lodbod/"]`).
    #[serde(
        rename = "allowedRoutes",
        alias = "allowed_routes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub allowed_routes: Option<Vec<String>>,
    /// Assigned tenant branch ID for the authenticated user (nullable for SuperAdmin / unassigned).
    #[serde(
        rename = "branchId",
        alias = "branch_id",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub branch_id: Option<String>,
}

impl Claims {
    #[inline]
    pub fn effective_role_name_str(&self) -> &str {
        self.role_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| self.role.as_str())
    }

    pub fn effective_role_name(&self) -> String {
        self.effective_role_name_str().to_string()
    }

    #[inline]
    pub fn is_super_admin(&self) -> bool {
        self.role.is_super_admin()
            || self
                .role_name
                .as_deref()
                .map(str::trim)
                .is_some_and(crate::policy::is_super_admin_role)
    }

    #[inline]
    pub fn effective_sangh_branch(&self) -> Option<&str> {
        self.sangh_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    #[inline]
    pub fn has_all_branches(&self) -> bool {
        self.is_super_admin()
            || self
                .effective_sangh_branch()
                .is_some_and(narayani_core::is_all_branches_token)
    }

    pub fn assigned_sangh_branches(&self) -> Vec<String> {
        if self.has_all_branches() {
            Vec::new()
        } else {
            self.effective_sangh_branch()
                .map(narayani_core::split_sangh_branches)
                .unwrap_or_default()
        }
    }

    #[inline]
    pub fn allows_route(&self, path: &str) -> bool {
        if self.is_super_admin() {
            return true;
        }
        let Some(ref routes) = self.allowed_routes else {
            return true;
        };
        let norm_path = path.trim();
        routes.iter().any(|raw| {
            let pat = raw.trim();
            if pat.is_empty() {
                return false;
            }
            if pat == "*" || pat == "/*" {
                return true;
            }
            if let Some(prefix) = pat.strip_suffix('*') {
                return norm_path.starts_with(prefix);
            }
            let pat_clean = pat.trim_end_matches('/');
            if norm_path == pat_clean || norm_path == pat {
                return true;
            }
            norm_path
                .strip_prefix(pat_clean)
                .is_some_and(|rest| rest.starts_with('/'))
        })
    }
}

#[inline]
fn token_sha256_key(token: &str) -> [u8; 32] {
    let d = digest::digest(&digest::SHA256, token.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

/// TTL-pruned revoked token store mapping SHA-256 digests of revoked JWTs to their unix `exp`,
/// plus per-user `revoked_before` timestamps to invalidate all active sessions on password reset.
#[derive(Debug, Default)]
pub struct RevokedTokenStore {
    entries: RwLock<FxHashMap<[u8; 32], i64>>,
    approx_len: AtomicUsize,
    revoked_before_by_user_id: RwLock<FxHashMap<i32, i64>>,
    has_user_revocations: AtomicUsize,
}

impl RevokedTokenStore {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(FxHashMap::default()),
            approx_len: AtomicUsize::new(0),
            revoked_before_by_user_id: RwLock::new(FxHashMap::default()),
            has_user_revocations: AtomicUsize::new(0),
        }
    }

    pub fn revoke_user_sessions_before(&self, user_id: i32, unix_ts: i64) {
        let mut guard = self.revoked_before_by_user_id.write();
        let entry = guard.entry(user_id).or_insert(unix_ts);
        if unix_ts > *entry {
            *entry = unix_ts;
        }
        self.has_user_revocations
            .store(guard.len(), Ordering::Release);
        evict_user_from_verified_jwt_cache(user_id);
    }

    #[inline]
    pub fn is_user_revoked(&self, user_id: Option<i32>, token_iat: i64) -> bool {
        if self.has_user_revocations.load(Ordering::Acquire) == 0 {
            return false;
        }
        let Some(uid) = user_id else {
            return false;
        };
        let guard = self.revoked_before_by_user_id.read();
        guard.get(&uid).is_some_and(|&cutoff| token_iat <= cutoff)
    }

    pub fn revoke_with_exp(&self, token: &str, exp: Option<i64>) {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            return;
        }
        let key = token_sha256_key(trimmed);
        let now = Utc::now().timestamp();
        let fallback_exp = now + 86_400;
        let expiry = exp.unwrap_or(fallback_exp);
        let mut guard = self.entries.write();
        guard.retain(|_, v| *v > now);
        guard.insert(key, expiry);
        self.approx_len.store(guard.len(), Ordering::Release);
    }

    pub fn revoke(&self, token: &str) {
        let exp = decode_unverified_exp(token);
        self.revoke_with_exp(token, exp);
    }

    #[inline]
    pub fn is_revoked(&self, token: &str) -> bool {
        if self.approx_len.load(Ordering::Acquire) == 0 {
            return false;
        }
        let trimmed = token.trim();
        if trimmed.is_empty() {
            return false;
        }
        let key = token_sha256_key(trimmed);
        let now = Utc::now().timestamp();
        let guard = self.entries.read();
        guard.get(&key).is_some_and(|exp| *exp > now)
    }

    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.approx_len.load(Ordering::Acquire) == 0 || self.len() == 0
    }
}

#[derive(Deserialize)]
struct ExpOnly {
    exp: i64,
}

fn decode_unverified_exp(token: &str) -> Option<i64> {
    let payload_b64 = token.trim().split('.').nth(1)?;
    let bytes = jsonwebtoken::decode_header(token).ok().and_then(|_| {
        let mut s = payload_b64.replace('-', "+").replace('_', "/");
        while s.len() % 4 != 0 {
            s.push('=');
        }
        base64_decode_simple(&s)
    })?;
    serde_json::from_slice::<ExpOnly>(&bytes).ok().map(|e| e.exp)
}

const fn build_base64_rev_table() -> [u8; 256] {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut rev = [255u8; 256];
    let mut i = 0;
    while i < 64 {
        rev[TABLE[i] as usize] = i as u8;
        i += 1;
    }
    rev
}

const BASE64_REV_TABLE: [u8; 256] = build_base64_rev_table();

fn base64_decode_simple(input: &str) -> Option<Vec<u8>> {
    let rev = &BASE64_REV_TABLE;
    let bytes = input.as_bytes();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for chunk in bytes.chunks_exact(4) {
        let a = rev[chunk[0] as usize];
        let b = rev[chunk[1] as usize];
        if a == 255 || b == 255 {
            return None;
        }
        let c = if chunk[2] == b'=' { 0 } else { rev[chunk[2] as usize] };
        let d = if chunk[3] == b'=' { 0 } else { rev[chunk[3] as usize] };
        if (chunk[2] != b'=' && c == 255) || (chunk[3] != b'=' && d == 255) {
            return None;
        }
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            out.push((b << 4) | (c >> 2));
        }
        if chunk[3] != b'=' {
            out.push((c << 6) | d);
        }
    }
    Some(out)
}

fn read_pem_file(file_name: &str) -> Vec<u8> {
    let candidates = [
        file_name.to_string(),
        format!("../../{file_name}"),
        format!("{}/../../{file_name}", env!("CARGO_MANIFEST_DIR")),
    ];
    for path in &candidates {
        if let Ok(bytes) = std::fs::read(path) {
            return bytes;
        }
    }
    panic!("Failed to read RSA key {file_name} from {candidates:?}");
}

static ENCODING_KEY: OnceLock<EncodingKey> = OnceLock::new();
static DECODING_KEY: OnceLock<DecodingKey> = OnceLock::new();
static RING_RSA_PAIR: OnceLock<Option<RsaKeyPair>> = OnceLock::new();
static RING_RNG: OnceLock<SystemRandom> = OnceLock::new();

fn parse_pkcs8_pem(pem_bytes: &[u8]) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(pem_bytes).ok()?;
    let mut b64 = String::with_capacity(text.len());
    let mut in_body = false;
    for line in text.lines() {
        let t = line.trim();
        if t == "-----BEGIN PRIVATE KEY-----" {
            in_body = true;
            continue;
        }
        if t == "-----END PRIVATE KEY-----" {
            break;
        }
        if in_body && !t.is_empty() {
            b64.push_str(t);
        }
    }
    if b64.is_empty() {
        return None;
    }
    base64_decode_simple(&b64)
}

fn get_ring_rsa_pair() -> Option<&'static RsaKeyPair> {
    RING_RSA_PAIR
        .get_or_init(|| {
            let pem = read_pem_file("private.pem");
            let der = parse_pkcs8_pem(&pem)?;
            RsaKeyPair::from_pkcs8(&der).ok()
        })
        .as_ref()
}

fn get_ring_rng() -> &'static SystemRandom {
    RING_RNG.get_or_init(SystemRandom::new)
}

fn base64url_encode(input: &[u8]) -> String {
    const URL_TABLE: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4 + 2) / 3);
    let mut chunks = input.chunks_exact(3);
    for c in &mut chunks {
        let n = ((c[0] as usize) << 16) | ((c[1] as usize) << 8) | (c[2] as usize);
        out.push(URL_TABLE[(n >> 18) & 63] as char);
        out.push(URL_TABLE[(n >> 12) & 63] as char);
        out.push(URL_TABLE[(n >> 6) & 63] as char);
        out.push(URL_TABLE[n & 63] as char);
    }
    match chunks.remainder() {
        [a] => {
            let n = (*a as usize) << 16;
            out.push(URL_TABLE[(n >> 18) & 63] as char);
            out.push(URL_TABLE[(n >> 12) & 63] as char);
        }
        [a, b] => {
            let n = ((*a as usize) << 16) | ((*b as usize) << 8);
            out.push(URL_TABLE[(n >> 18) & 63] as char);
            out.push(URL_TABLE[(n >> 12) & 63] as char);
            out.push(URL_TABLE[(n >> 6) & 63] as char);
        }
        _ => {}
    }
    out
}

// base64url({"typ":"JWT","alg":"RS512"})
const RS512_HEADER_B64: &str = "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzUxMiJ9";

fn get_encoding_key() -> &'static EncodingKey {
    ENCODING_KEY.get_or_init(|| {
        let private_key = read_pem_file("private.pem");
        EncodingKey::from_rsa_pem(&private_key).expect("Invalid RSA private.pem format")
    })
}

fn get_decoding_key() -> &'static DecodingKey {
    DECODING_KEY.get_or_init(|| {
        let public_key = read_pem_file("public.pem");
        DecodingKey::from_rsa_pem(&public_key).expect("Invalid RSA public.pem format")
    })
}

pub fn create_jwt_with_context(
    user_email: &str,
    role: &Roles,
    user_id: Option<i32>,
    role_name: Option<String>,
    tenant_id: Option<String>,
) -> Result<String, JwtError> {
    create_jwt_with_tenant_context(user_email, role, user_id, role_name, tenant_id, None)
}

pub fn create_jwt_with_tenant_context(
    user_email: &str,
    role: &Roles,
    user_id: Option<i32>,
    role_name: Option<String>,
    tenant_id: Option<String>,
    sangh_branch: Option<String>,
) -> Result<String, JwtError> {
    create_jwt_with_tenant_and_routes(
        user_email,
        role,
        user_id,
        role_name,
        tenant_id,
        sangh_branch,
        None,
    )
}

pub fn create_jwt_with_tenant_and_routes(
    user_email: &str,
    role: &Roles,
    user_id: Option<i32>,
    role_name: Option<String>,
    tenant_id: Option<String>,
    sangh_branch: Option<String>,
    allowed_routes: Option<Vec<String>>,
) -> Result<String, JwtError> {
    create_jwt_with_tenant_routes_and_branch(
        user_email,
        role,
        user_id,
        role_name,
        tenant_id,
        sangh_branch,
        allowed_routes,
        None,
    )
}

pub fn create_jwt_with_tenant_routes_and_branch(
    user_email: &str,
    role: &Roles,
    user_id: Option<i32>,
    role_name: Option<String>,
    tenant_id: Option<String>,
    sangh_branch: Option<String>,
    allowed_routes: Option<Vec<String>>,
    branch_id: Option<String>,
) -> Result<String, JwtError> {
    let now = Utc::now();
    let expiration = now
        .checked_add_signed(Duration::hours(24))
        .expect("valid timestamp")
        .timestamp();
    let jti_seq = JTI_COUNTER.fetch_add(1, Ordering::Relaxed);
    let jti = format!("{}-{}", now.timestamp_nanos_opt().unwrap_or(0), jti_seq);

    let normalized_routes = allowed_routes.and_then(|list| {
        let cleaned: Vec<String> = list
            .into_iter()
            .map(|r| r.trim().to_string())
            .filter(|r| !r.is_empty())
            .collect();
        (!cleaned.is_empty()).then_some(cleaned)
    });

    let claims = Claims {
        sub: user_email.to_owned(),
        exp: expiration,
        iat: now.timestamp(),
        role: role.to_owned(),
        user_id,
        jti: Some(jti),
        role_name,
        tenant_id,
        sangh_branch: sangh_branch
            .map(|b| b.trim().to_string())
            .filter(|b| !b.is_empty()),
        allowed_routes: normalized_routes,
        branch_id: branch_id
            .map(|b| b.trim().to_string())
            .filter(|b| !b.is_empty()),
    };

    if let Some(rsa_pair) = get_ring_rsa_pair() {
        if let Ok(payload_bytes) = serde_json::to_vec(&claims) {
            let payload_b64 = base64url_encode(&payload_bytes);
            let mut signing_input =
                String::with_capacity(RS512_HEADER_B64.len() + 1 + payload_b64.len());
            signing_input.push_str(RS512_HEADER_B64);
            signing_input.push('.');
            signing_input.push_str(&payload_b64);
            let mut sig = vec![0u8; rsa_pair.public().modulus_len()];
            if rsa_pair
                .sign(
                    &RSA_PKCS1_SHA512,
                    get_ring_rng(),
                    signing_input.as_bytes(),
                    &mut sig,
                )
                .is_ok()
            {
                let sig_b64 = base64url_encode(&sig);
                signing_input.push('.');
                signing_input.push_str(&sig_b64);
                return Ok(signing_input);
            }
        }
    }

    encode(&Header::new(Algorithm::RS512), &claims, get_encoding_key())
}

#[allow(dead_code)]
pub fn create_jwt_with_role_and_user_id(
    user_email: &str,
    role: &Roles,
    user_id: Option<i32>,
) -> Result<String, JwtError> {
    create_jwt_with_context(user_email, role, user_id, None, None)
}

#[allow(dead_code)]
pub fn create_jwt_with_role(user_id: &str, role: &Roles) -> Result<String, JwtError> {
    create_jwt_with_role_and_user_id(user_id, role, None)
}

const JWT_CACHE_SHARDS: usize = 32;
const MAX_VERIFIED_JWT_PER_SHARD: usize = 128;

#[repr(align(64))]
struct JwtCacheShard(RwLock<FxHashMap<[u8; 32], Arc<Claims>>>);

static JWT_VALIDATION: OnceLock<Validation> = OnceLock::new();
static VERIFIED_JWT_CACHE: OnceLock<[JwtCacheShard; JWT_CACHE_SHARDS]> = OnceLock::new();

fn jwt_validation() -> &'static Validation {
    JWT_VALIDATION.get_or_init(|| {
        let mut validation = Validation::new(Algorithm::RS512);
        validation.algorithms = vec![Algorithm::RS512, Algorithm::RS384, Algorithm::RS256];
        validation
    })
}

#[inline]
fn verified_jwt_shard_and_key(
    token: &str,
) -> (&'static RwLock<FxHashMap<[u8; 32], Arc<Claims>>>, [u8; 32]) {
    let shards = VERIFIED_JWT_CACHE.get_or_init(|| {
        std::array::from_fn(|_| JwtCacheShard(RwLock::new(FxHashMap::default())))
    });
    let key = token_sha256_key(token);
    let idx = (u64::from_le_bytes([
        key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
    ]) as usize)
        & (JWT_CACHE_SHARDS - 1);
    (&shards[idx].0, key)
}

/// Removes all cached verified JWTs belonging to `user_id` across every shard.
pub fn evict_user_from_verified_jwt_cache(user_id: i32) {
    let Some(shards) = VERIFIED_JWT_CACHE.get() else {
        return;
    };
    for shard in shards.iter() {
        let mut guard = shard.0.write();
        guard.retain(|_, claims| claims.user_id != Some(user_id));
    }
}

#[cold]
#[inline(never)]
fn on_jwt_decode_error(token: &str, err: JwtError) -> JwtError {
    if let Ok(header) = decode_header(token) {
        if !matches!(
            header.alg,
            Algorithm::RS256 | Algorithm::RS384 | Algorithm::RS512
        ) {
            eprintln!(
                "Warning: Token header uses non-RSA algorithm: {:?} (did the client send an old HS256 token?)",
                header.alg
            );
        }
    }
    err
}

/// Verifies `token` (using the sharded verified-JWT cache) and returns a shared `Arc<Claims>`
/// without cloning `Claims` on cache hits.
#[inline]
pub fn verify_jwt_arc(token: &str) -> Result<Arc<Claims>, JwtError> {
    let now = Utc::now().timestamp();
    let (shard, key) = verified_jwt_shard_and_key(token);
    {
        let guard = shard.read();
        if let Some(claims) = guard.get(&key) {
            if now + 1 < claims.exp {
                return Ok(Arc::clone(claims));
            }
        }
    }

    match decode::<Claims>(token, get_decoding_key(), jwt_validation()) {
        Ok(token_data) => {
            let claims_arc = Arc::new(token_data.claims);
            if now + 1 < claims_arc.exp {
                let mut guard = shard.write();
                if guard.len() >= MAX_VERIFIED_JWT_PER_SHARD {
                    guard.retain(|_, c| now + 1 < c.exp);
                    if guard.len() >= MAX_VERIFIED_JWT_PER_SHARD {
                        guard.clear();
                    }
                }
                guard.insert(key, Arc::clone(&claims_arc));
            }
            Ok(claims_arc)
        }
        Err(err) => Err(on_jwt_decode_error(token, err)),
    }
}

#[inline]
pub fn verify_jwt(token: &str) -> Result<Claims, JwtError> {
    verify_jwt_arc(token).map(|arc| (*arc).clone())
}

#[allow(dead_code)]
#[derive(Deserialize, Debug)]
pub struct LoginCredentials {
    pub email: String,
    pub password: String,
}

#[allow(dead_code)]
#[derive(Serialize)]
pub struct LoginResponse {
    pub token: String,
    pub email: String,
    pub role: String,
    pub id: i32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_and_verify_jwt_user_role() {
        let token =
            create_jwt_with_role("user@example.com", &Roles::User).expect("Token creation failed");
        let claims = verify_jwt(&token).expect("Token verification failed");

        assert_eq!(claims.sub, "user@example.com");
        assert_eq!(claims.role, Roles::User);
        assert!(claims.exp > claims.iat);
    }

    #[test]
    fn test_create_and_verify_jwt_admin_role() {
        let token =
            create_jwt_with_role("admin@example.com", &Roles::Admin).expect("Token creation failed");
        let claims = verify_jwt(&token).expect("Token verification failed");

        assert_eq!(claims.sub, "admin@example.com");
        assert_eq!(claims.role, Roles::Admin);
    }

    #[test]
    fn test_create_and_verify_jwt_operator_role() {
        let token = create_jwt_with_role("operator@example.com", &Roles::Operator)
            .expect("Token creation failed");
        let claims = verify_jwt(&token).expect("Token verification failed");

        assert_eq!(claims.sub, "operator@example.com");
        assert_eq!(claims.role, Roles::Operator);
    }

    #[test]
    fn test_verify_jwt_tampered_token_fails() {
        let token =
            create_jwt_with_role("user@example.com", &Roles::User).expect("Token creation failed");
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);

        let tampered_token = format!("{}.e30.{}", parts[0], parts[2]);
        assert!(verify_jwt(&tampered_token).is_err());
    }

    #[test]
    fn test_verify_jwt_invalid_garbage_fails() {
        assert!(verify_jwt("not-a-token").is_err());
        assert!(verify_jwt("a.b.c").is_err());
        assert!(verify_jwt("").is_err());
    }

    #[test]
    fn test_verify_jwt_expired_token_fails() {
        let past = Utc::now() - Duration::hours(2);
        let expired_claims = Claims {
            sub: "expired@example.com".to_string(),
            exp: (past + Duration::hours(1)).timestamp(),
            iat: past.timestamp(),
            role: Roles::User,
            user_id: None,
            jti: None,
            role_name: None,
            tenant_id: None,
            sangh_branch: None,
            allowed_routes: None,
            branch_id: None,
        };

        let token = encode(&Header::new(Algorithm::RS512), &expired_claims, get_encoding_key())
            .expect("Token encoding failed");
        assert!(verify_jwt(&token).is_err());
    }

    #[test]
    fn test_login_credentials_deserialization() {
        let json = r#"{"email": "admin@test.com", "password": "securepassword"}"#;
        let creds: LoginCredentials = serde_json::from_str(json).expect("Deserialization failed");
        assert_eq!(creds.email, "admin@test.com");
        assert_eq!(creds.password, "securepassword");
    }

    #[test]
    fn test_login_response_serialization() {
        let resp = LoginResponse {
            token: "jwt.token.here".to_string(),
            email: "test@narayani.com".to_string(),
            role: "Admin".to_string(),
            id: 10,
        };
        let serialized = serde_json::to_string(&resp).expect("Serialization failed");
        assert!(serialized.contains("jwt.token.here"));
        assert!(serialized.contains("test@narayani.com"));
        assert!(serialized.contains("Admin"));
        assert!(serialized.contains("10"));
    }

    #[test]
    fn test_create_jwt_with_role_and_user_id_preserves_user_id_and_unique_jti() {
        let token_1 = create_jwt_with_role_and_user_id("uid@example.com", &Roles::Operator, Some(77))
            .expect("Token 1 creation failed");
        let token_2 = create_jwt_with_role_and_user_id("uid@example.com", &Roles::Operator, Some(77))
            .expect("Token 2 creation failed");

        assert_ne!(token_1, token_2);

        let claims_1 = verify_jwt(&token_1).expect("Token 1 verification failed");
        let claims_2 = verify_jwt(&token_2).expect("Token 2 verification failed");

        assert_eq!(claims_1.sub, "uid@example.com");
        assert_eq!(claims_1.role, Roles::Operator);
        assert_eq!(claims_1.user_id, Some(77));
        assert!(claims_1.jti.is_some());
        assert_ne!(claims_1.jti, claims_2.jti);
    }

    #[test]
    fn revoked_token_store_prunes_expired_entries() {
        let store = RevokedTokenStore::new();
        store.revoke_with_exp("old-tok", Some(1));
        assert!(!store.is_revoked("old-tok"));
        let future = Utc::now().timestamp() + 3600;
        store.revoke_with_exp("fresh-tok", Some(future));
        assert!(store.is_revoked("fresh-tok"));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn test_allowed_routes_prefix_matching_and_roundtrip() {
        let token = create_jwt_with_tenant_and_routes(
            "admin@lodbodintegration.com",
            &Roles::Operator,
            Some(99),
            Some("Operator".to_string()),
            Some("platform".to_string()),
            Some("all".to_string()),
            Some(vec!["/api/integrations/lodbod/".to_string()]),
        )
        .expect("token creation failed");

        let claims = verify_jwt(&token).expect("token verification failed");
        let arc1 = verify_jwt_arc(&token).expect("arc verify 1");
        let arc2 = verify_jwt_arc(&token).expect("arc verify 2");
        assert!(Arc::ptr_eq(&arc1, &arc2));
        assert_eq!(claims.effective_role_name_str(), "Operator");
        assert!(claims.has_all_branches());
        assert!(claims.allows_route("/api/integrations/lodbod/v1/vehicles/billing-details"));
        assert!(claims.allows_route("/api/integrations/lodbod/v1/payments/all/vehicle-receipts"));
        assert!(!claims.allows_route("/api/integrations/lodbod-other/test"));
        assert!(!claims.allows_route("/api/v1/read/BillResource/all"));
        assert!(!claims.allows_route("/api/v1/dashboard/statistics"));
    }
}
