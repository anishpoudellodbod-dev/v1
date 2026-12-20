use crate::resource::DatabaseResource;
use actix_web::{http::header, web::Bytes, HttpRequest, HttpResponse};
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::RwLock;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

#[inline]
fn fnv1a_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Builds a deterministic weak ETag (`W/"<16-hex>"`) from string slices.
pub fn make_etag(parts: &[&str]) -> String {
    let mut h = FNV_OFFSET_BASIS;
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            h = fnv1a_update(h, &[0x1f]);
        }
        h = fnv1a_update(h, part.as_bytes());
    }
    format!("W/\"{h:016x}\"")
}

/// Computes a deterministic weak ETag directly from a serialized JSON value.
pub fn json_value_etag(prefix: &str, value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let mut h = FNV_OFFSET_BASIS;
    h = fnv1a_update(h, prefix.as_bytes());
    h = fnv1a_update(h, &[0x1f]);
    h = fnv1a_update(h, &bytes);
    format!("W/\"{h:016x}\"")
}

#[inline]
fn strip_weak_prefix(tag: &str) -> &str {
    let t = tag.trim();
    t.strip_prefix("W/").or_else(|| t.strip_prefix("w/")).unwrap_or(t)
}

/// Returns true if the incoming `If-None-Match` header matches `etag`.
pub fn if_none_match_matches(req: &HttpRequest, etag: &str) -> bool {
    let Some(hdr_val) = req
        .headers()
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let target = strip_weak_prefix(etag);
    hdr_val.split(',').any(|candidate| {
        let trimmed = candidate.trim();
        trimmed == "*" || strip_weak_prefix(trimmed) == target
    })
}

/// Serializes `value` once, hashes the bytes into a weak ETag, and serves with `Cache-Control`
/// (or returns `304 Not Modified` when `If-None-Match` matches).
pub fn json_value_response_with_cache_control(
    req: &HttpRequest,
    prefix: &str,
    cache_control: &str,
    value: &Value,
) -> HttpResponse {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let mut h = FNV_OFFSET_BASIS;
    h = fnv1a_update(h, prefix.as_bytes());
    h = fnv1a_update(h, &[0x1f]);
    h = fnv1a_update(h, &bytes);
    let etag = format!("W/\"{h:016x}\"");
    bytes_response_with_cache_control(req, &etag, cache_control, Bytes::from(bytes))
}

/// Serializes `value` once, hashes the bytes into a weak ETag, and serves with
/// `Cache-Control: private, no-cache` (or returns `304 Not Modified` when `If-None-Match` matches).
#[inline]
pub fn json_value_response_with_etag(
    req: &HttpRequest,
    prefix: &str,
    value: &Value,
) -> HttpResponse {
    json_value_response_with_cache_control(req, prefix, "private, no-cache", value)
}

/// Serializes `body` as JSON with `ETag` and custom `Cache-Control`,
/// or returns `304 Not Modified` when `If-None-Match` matches.
pub fn json_response_with_cache_control<T: Serialize>(
    req: &HttpRequest,
    etag: &str,
    cache_control: &str,
    body: &T,
) -> HttpResponse {
    let vary_val = "Authorization, X-Sangh-Branch, X-Tenant-Id";
    if if_none_match_matches(req, etag) {
        return HttpResponse::NotModified()
            .insert_header((header::ETAG, etag))
            .insert_header((header::CACHE_CONTROL, cache_control))
            .insert_header((header::VARY, vary_val))
            .finish();
    }
    HttpResponse::Ok()
        .insert_header((header::ETAG, etag))
        .insert_header((header::CACHE_CONTROL, cache_control))
        .insert_header((header::VARY, vary_val))
        .json(body)
}

/// Serializes `body` as JSON with `ETag` and `Cache-Control: private, no-cache`,
/// or returns `304 Not Modified` when `If-None-Match` matches.
pub fn json_response_with_etag<T: Serialize>(
    req: &HttpRequest,
    etag: &str,
    body: &T,
) -> HttpResponse {
    json_response_with_cache_control(req, etag, "private, no-cache", body)
}

/// Serves pre-serialized JSON `Bytes` with `ETag` and `Cache-Control`, or returns
/// `304 Not Modified` when `If-None-Match` matches.
pub fn bytes_response_with_cache_control(
    req: &HttpRequest,
    etag: &str,
    cache_control: &str,
    bytes: Bytes,
) -> HttpResponse {
    let vary_val = "Authorization, X-Sangh-Branch, X-Tenant-Id";
    if if_none_match_matches(req, etag) {
        return HttpResponse::NotModified()
            .insert_header((header::ETAG, etag))
            .insert_header((header::CACHE_CONTROL, cache_control))
            .insert_header((header::VARY, vary_val))
            .finish();
    }
    HttpResponse::Ok()
        .content_type("application/json")
        .insert_header((header::ETAG, etag))
        .insert_header((header::CACHE_CONTROL, cache_control))
        .insert_header((header::VARY, vary_val))
        .body(bytes)
}

#[inline]
pub fn bytes_response_with_etag(req: &HttpRequest, etag: &str, bytes: Bytes) -> HttpResponse {
    bytes_response_with_cache_control(req, etag, "private, no-cache", bytes)
}

#[derive(Clone)]
pub struct CachedHttpBytes {
    pub etag: String,
    pub bytes: Option<Bytes>,
    pub count: usize,
}

struct BytesCacheInner<K> {
    map: HashMap<K, CachedHttpBytes>,
    total_bytes: usize,
}

impl<K> Default for BytesCacheInner<K> {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            total_bytes: 0,
        }
    }
}

#[repr(align(64))]
struct BytesCacheShard<K>(RwLock<BytesCacheInner<K>>);

pub struct ShardedBytesCache<K> {
    shards: [BytesCacheShard<K>; 32],
    max_entries_per_shard: usize,
    max_bytes_per_shard: usize,
}

impl<K: Eq + Hash> ShardedBytesCache<K> {
    pub fn new(max_entries_total: usize, max_bytes_total: usize) -> Self {
        let max_entries_per_shard = (max_entries_total / 32).max(4);
        let max_bytes_per_shard = (max_bytes_total / 32).max(64 * 1024);
        Self {
            shards: std::array::from_fn(|_| BytesCacheShard(RwLock::new(BytesCacheInner::default()))),
            max_entries_per_shard,
            max_bytes_per_shard,
        }
    }

    #[inline]
    fn shard_for(&self, key: &K) -> &RwLock<BytesCacheInner<K>> {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut h);
        let idx = (h.finish() as usize) & 31;
        &self.shards[idx].0
    }

    #[inline]
    pub fn get(&self, key: &K) -> Option<CachedHttpBytes> {
        let guard = self.shard_for(key).read().ok()?;
        guard.map.get(key).cloned()
    }

    #[inline]
    pub fn insert(&self, key: K, val: CachedHttpBytes) {
        let sz = val.bytes.as_ref().map_or(0, Bytes::len);
        if sz > self.max_bytes_per_shard {
            return;
        }
        let Ok(mut guard) = self.shard_for(&key).write() else {
            return;
        };
        if let Some(old) = guard.map.remove(&key) {
            guard.total_bytes = guard
                .total_bytes
                .saturating_sub(old.bytes.as_ref().map_or(0, Bytes::len));
        }
        if guard.map.len() >= self.max_entries_per_shard
            || guard.total_bytes + sz > self.max_bytes_per_shard
        {
            guard.map.clear();
            guard.total_bytes = 0;
        }
        guard.total_bytes += sz;
        guard.map.insert(key, val);
    }

    pub fn insert_json<T: Serialize>(&self, key: K, etag: String, payload: &T) -> CachedHttpBytes {
        let raw = serde_json::to_vec(payload).unwrap_or_default();
        let bytes = Bytes::from(raw);
        let entry = CachedHttpBytes {
            etag,
            bytes: Some(bytes),
            count: 0,
        };
        self.insert(key, entry.clone());
        entry
    }
}

/// Returns `false` for dead/tombstone rows whose `inner_content` is SQL `NULL` or JSON `null`.
#[inline]
pub fn is_non_null_tombstone(res: &DatabaseResource) -> bool {
    res.inner_content.as_ref().is_some_and(|v| !v.is_null())
}

#[derive(Debug, Default, serde::Deserialize)]
struct FieldsQuery {
    #[serde(default)]
    fields: Option<String>,
}

/// Parses an optional `?fields=a,b,inner_content.VehicleId,...` query parameter.
pub fn parse_fields_param(req: &HttpRequest) -> Option<Vec<String>> {
    let q = actix_web::web::Query::<FieldsQuery>::from_query(req.query_string()).ok()?;
    let raw = q.fields.as_deref()?.trim();
    if raw.is_empty() {
        return None;
    }
    let parsed: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    if parsed.is_empty() {
        None
    } else {
        Some(parsed)
    }
}

fn insert_nested_path(target: &mut Map<String, Value>, path: &[&str], val: Value) {
    let Some((&head, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        target.insert(head.to_string(), val);
        return;
    }
    let child = target
        .entry(head.to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if !child.is_object() {
        *child = Value::Object(Map::new());
    }
    if let Some(child_map) = child.as_object_mut() {
        insert_nested_path(child_map, rest, val);
    }
}

fn lookup_nested_path<'a>(root: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut cur = root;
    for seg in path {
        match cur {
            Value::Object(map) => {
                cur = map.get(*seg)?;
            }
            Value::Array(arr) => {
                let idx = seg.parse::<usize>().ok()?;
                cur = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(cur)
}

/// Projects a `DatabaseResource` down to only the requested fields.
///
/// Supported field selectors:
/// - Top-level: `id`, `resource_name`, `sanghBranch`, `sangh_branch`, `inner_content`, `external_content`
/// - Nested: `inner_content.<path...>` or `external_content.<path...>`
/// - Shorthand: `<key>` or `<nested.key>` (resolved inside `inner_content` and stored under `inner_content`)
pub fn project_resource_fields(res: &DatabaseResource, fields: &[String]) -> Value {
    let mut top = Map::new();
    let mut inner_out = Map::new();
    let mut external_out = Map::new();
    let mut include_full_inner = false;
    let mut include_full_external = false;

    for raw_field in fields {
        let field = raw_field.trim();
        if field.is_empty() {
            continue;
        }
        match field {
            "id" => {
                if let Some(id) = res.id {
                    top.insert("id".to_string(), Value::from(id));
                }
            }
            "resource_name" | "resourceName" => {
                if let Some(rn) = res.resource_name {
                    top.insert("resource_name".to_string(), serde_json::json!(rn));
                }
            }
            "sanghBranch" | "sangh_branch" => {
                top.insert(
                    "sanghBranch".to_string(),
                    res.sangh_branch
                        .as_ref()
                        .map(|b| Value::String(b.clone()))
                        .unwrap_or(Value::Null),
                );
            }
            "inner_content" | "innerContent" => {
                include_full_inner = true;
            }
            "external_content" | "externalContent" => {
                include_full_external = true;
            }
            _ if field.starts_with("inner_content.") || field.starts_with("innerContent.") => {
                let sub = field
                    .strip_prefix("inner_content.")
                    .or_else(|| field.strip_prefix("innerContent."))
                    .unwrap_or("");
                let segs: Vec<&str> = sub.split('.').filter(|s| !s.is_empty()).collect();
                if let (Some(inner), false) = (res.inner_content.as_ref(), segs.is_empty()) {
                    if let Some(val) = lookup_nested_path(inner, &segs) {
                        insert_nested_path(&mut inner_out, &segs, val.clone());
                    }
                }
            }
            _ if field.starts_with("external_content.") || field.starts_with("externalContent.") => {
                let sub = field
                    .strip_prefix("external_content.")
                    .or_else(|| field.strip_prefix("externalContent."))
                    .unwrap_or("");
                let segs: Vec<&str> = sub.split('.').filter(|s| !s.is_empty()).collect();
                if let (Some(ext), false) = (res.external_content.as_ref(), segs.is_empty()) {
                    if let Some(val) = lookup_nested_path(ext, &segs) {
                        insert_nested_path(&mut external_out, &segs, val.clone());
                    }
                }
            }
            _ => {
                let segs: Vec<&str> = field.split('.').filter(|s| !s.is_empty()).collect();
                if let (Some(inner), false) = (res.inner_content.as_ref(), segs.is_empty()) {
                    if let Some(val) = lookup_nested_path(inner, &segs) {
                        insert_nested_path(&mut inner_out, &segs, val.clone());
                    }
                }
            }
        }
    }

    if include_full_inner {
        if let Some(ref inner) = res.inner_content {
            top.insert("inner_content".to_string(), inner.clone());
        }
    } else if !inner_out.is_empty() {
        top.insert("inner_content".to_string(), Value::Object(inner_out));
    }

    if include_full_external {
        if let Some(ref ext) = res.external_content {
            top.insert("external_content".to_string(), ext.clone());
        }
    } else if !external_out.is_empty() {
        top.insert("external_content".to_string(), Value::Object(external_out));
    }

    Value::Object(top)
}

/// Projects arbitrary JSON object fields using comma-separated top-level or nested keys
/// (e.g. `["id", "vehicleNumber", "vehicleType"]`). Falls back to returning `val` unchanged
/// if `val` is not a JSON object or `fields` is empty.
pub fn project_json_fields(val: &Value, fields: &[String]) -> Value {
    if fields.is_empty() || !val.is_object() {
        return val.clone();
    }
    let mut out = Map::new();
    for raw_field in fields {
        let field = raw_field.trim();
        if field.is_empty() {
            continue;
        }
        let segs: Vec<&str> = field.split('.').filter(|s| !s.is_empty()).collect();
        if segs.is_empty() {
            continue;
        }
        if let Some(found) = lookup_nested_path(val, &segs) {
            insert_nested_path(&mut out, &segs, found.clone());
        }
    }
    Value::Object(out)
}

/// Builds a canonical key for ETag scoping from query string + tenant context.
pub fn query_fingerprint(req: &HttpRequest) -> String {
    let qs = req.query_string();
    if qs.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(&str, &str)> = Vec::new();
    for p in qs.split('&') {
        if p.is_empty() {
            continue;
        }
        let (k, v) = p.split_once('=').unwrap_or((p, ""));
        pairs.push((k, v));
    }
    if pairs.is_empty() {
        return String::new();
    }
    // Stable sort keeps duplicate keys in appearance order so last-wins deduplication
    // produces the exact same canonical output as `BTreeMap::insert`.
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    let mut out = String::with_capacity(qs.len());
    let mut i = 0;
    while i < pairs.len() {
        let k = pairs[i].0;
        let mut last_v = pairs[i].1;
        let mut j = i + 1;
        while j < pairs.len() && pairs[j].0 == k {
            last_v = pairs[j].1;
            j += 1;
        }
        if !out.is_empty() {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(last_v);
        i = j;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resource::ResourceName;
    use actix_web::{http::StatusCode, test as actix_test};

    #[test]
    fn etag_matching_handles_weak_and_multi_tags() {
        let tag = make_etag(&["v1", "tenant=a", "page=1"]);
        assert!(tag.starts_with("W/\""));

        let req = actix_test::TestRequest::get()
            .insert_header((header::IF_NONE_MATCH, tag.as_str()))
            .to_http_request();
        assert!(if_none_match_matches(&req, &tag));

        let resp = json_response_with_etag(&req, &tag, &serde_json::json!({ "ok": true }));
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);

        let req_other = actix_test::TestRequest::get()
            .insert_header((header::IF_NONE_MATCH, "\"other\""))
            .to_http_request();
        let resp_ok = json_response_with_etag(&req_other, &tag, &serde_json::json!({ "ok": true }));
        assert_eq!(resp_ok.status(), StatusCode::OK);
        assert_eq!(
            resp_ok.headers().get(header::ETAG).and_then(|v| v.to_str().ok()),
            Some(tag.as_str())
        );
    }

    #[test]
    fn project_resource_fields_supports_nested_and_shorthand_paths() {
        let res = DatabaseResource {
            id: Some(42),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(serde_json::json!({
                "VehicleId": 9901,
                "VehicleNumber": "NA-1-KA-1234",
                "Registration": { "Status": "ACTIVE" },
                "SecretNote": "ignore-me"
            })),
            external_content: Some(serde_json::json!({ "createdTime": "2026-11-01T00:00:00Z" })),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };

        let fields = vec![
            "id".to_string(),
            "sanghBranch".to_string(),
            "inner_content.VehicleId".to_string(),
            "inner_content.Registration.Status".to_string(),
            "VehicleNumber".to_string(),
            "external_content.createdTime".to_string(),
        ];

        let projected = project_resource_fields(&res, &fields);
        assert_eq!(projected["id"], 42);
        assert_eq!(projected["sanghBranch"], "Loadboard sthaniya");
        assert_eq!(projected["inner_content"]["VehicleId"], 9901);
        assert_eq!(projected["inner_content"]["VehicleNumber"], "NA-1-KA-1234");
        assert_eq!(projected["inner_content"]["Registration"]["Status"], "ACTIVE");
        assert!(projected["inner_content"].get("SecretNote").is_none());
        assert_eq!(
            projected["external_content"]["createdTime"],
            "2026-11-01T00:00:00Z"
        );
    }

    #[test]
    fn is_non_null_tombstone_excludes_none_and_json_null() {
        let empty = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::BillResource),
            inner_content: None,
            external_content: None,
            sangh_branch: None,
        };
        let json_null = DatabaseResource {
            inner_content: Some(Value::Null),
            ..empty.clone()
        };
        let valid = DatabaseResource {
            inner_content: Some(serde_json::json!({ "total": 100 })),
            ..empty
        };
        assert!(!is_non_null_tombstone(&DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::BillResource),
            inner_content: None,
            external_content: None,
            sangh_branch: None,
        }));
        assert!(!is_non_null_tombstone(&json_null));
        assert!(is_non_null_tombstone(&valid));
    }

    #[test]
    fn json_value_response_with_etag_matches_precomputed_tag() {
        let val = serde_json::json!({ "ok": true, "items": [1, 2, 3] });
        let expected_tag = json_value_etag("prefix/v1", &val);
        let req_miss = actix_test::TestRequest::get().to_http_request();
        let resp = json_value_response_with_etag(&req_miss, "prefix/v1", &val);
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::ETAG).and_then(|v| v.to_str().ok()),
            Some(expected_tag.as_str())
        );

        let req_hit = actix_test::TestRequest::get()
            .insert_header((header::IF_NONE_MATCH, expected_tag.as_str()))
            .to_http_request();
        let resp_304 = json_value_response_with_etag(&req_hit, "prefix/v1", &val);
        assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);
    }
}
