use crate::resource::DatabaseResource;
use actix_web::{http::header, web::Bytes, HttpRequest, HttpResponse};
use flate2::{write::GzEncoder, Compression};
use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxHashMap, FxHasher};
use serde::Serialize;
use serde_json::{Map, Value};
use smallvec::SmallVec;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;
const PRECOMPRESS_MIN_BYTES: usize = 1024;
const SCRATCH_INIT_CAP: usize = 8 * 1024;
const SCRATCH_MAX_RETAIN_CAP: usize = 256 * 1024;
const VARY_HEADER_VALUE: &str = "Authorization, X-Sangh-Branch, X-Tenant-Id, Accept-Encoding";

#[inline]
fn fnv1a_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[inline]
fn precompress_disabled() -> bool {
    std::env::var_os("PRECOMPRESS_CACHE_DISABLE").is_some_and(|v| v == "1")
}

#[inline]
fn bytes_cache_clear_evict_mode() -> bool {
    std::env::var_os("BYTES_CACHE_EVICT_MODE").is_some_and(|v| v == "clear")
}

#[inline]
fn scratch_pool_disabled() -> bool {
    std::env::var_os("DISABLE_SCRATCH_POOL").is_some_and(|v| v == "1")
}

#[inline]
fn singleflight_disabled() -> bool {
    std::env::var_os("DISABLE_SINGLEFLIGHT").is_some_and(|v| v == "1")
}

/// Thread-local bounded scratch serialization buffer pool (`8 KB` initial, drops/shrinks if `> 256 KB`).
pub fn with_scratch_buf<R>(f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    if scratch_pool_disabled() {
        let mut buf = Vec::with_capacity(SCRATCH_INIT_CAP);
        return f(&mut buf);
    }

    thread_local! {
        static SCRATCH_BUF: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(SCRATCH_INIT_CAP));
    }

    SCRATCH_BUF.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            struct ShrinkGuard<'a>(&'a mut Vec<u8>);
            impl Drop for ShrinkGuard<'_> {
                fn drop(&mut self) {
                    self.0.clear();
                    if self.0.capacity() > SCRATCH_MAX_RETAIN_CAP {
                        *self.0 = Vec::with_capacity(SCRATCH_INIT_CAP);
                    }
                }
            }
            guard.clear();
            if guard.capacity() < SCRATCH_INIT_CAP {
                guard.reserve(SCRATCH_INIT_CAP);
            }
            let sg = ShrinkGuard(&mut guard);
            f(sg.0)
        } else {
            let mut fallback = Vec::with_capacity(SCRATCH_INIT_CAP);
            f(&mut fallback)
        }
    })
}

/// Zero-allocation hash of `TenantContext` for ETag and cache-key scoping (replaces `format!("{tenant_ctx:?}")`).
#[inline]
pub fn tenant_ctx_hash(ctx: &narayani_core::TenantContext) -> u64 {
    let mut h = FxHasher::default();
    match ctx {
        narayani_core::TenantContext::SuperAdmin => {
            0u8.hash(&mut h);
        }
        narayani_core::TenantContext::SuperAdminScoped(sangh_branch) => {
            1u8.hash(&mut h);
            sangh_branch.hash(&mut h);
        }
        narayani_core::TenantContext::AllBranches => {
            2u8.hash(&mut h);
        }
        narayani_core::TenantContext::AllBranchesScoped(sangh_branch) => {
            3u8.hash(&mut h);
            sangh_branch.hash(&mut h);
        }
        narayani_core::TenantContext::Tenant(sangh_branch) => {
            4u8.hash(&mut h);
            sangh_branch.hash(&mut h);
        }
    }
    h.finish()
}

/// Formats `W/"<16-hex>"` into a caller-provided stack buffer with zero heap allocation.
#[inline]
pub fn format_etag_stack(hash: u64, buf: &mut [u8; 20]) -> &str {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    buf[0] = b'W';
    buf[1] = b'/';
    buf[2] = b'"';
    let mut i = 0;
    while i < 16 {
        let nibble = ((hash >> ((15 - i) * 4)) & 0x0f) as usize;
        buf[3 + i] = HEX[nibble];
        i += 1;
    }
    buf[19] = b'"';
    // SAFETY: All 20 bytes are ASCII (`W`, `/`, `"`, `0-9`, `a-f`).
    unsafe { std::str::from_utf8_unchecked(buf) }
}

/// Computes the 64-bit FNV-1a hash used by `make_etag` over byte-slice parts.
#[inline]
pub fn hash_etag_parts(parts: &[&[u8]]) -> u64 {
    let mut h = FNV_OFFSET_BASIS;
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            h = fnv1a_update(h, &[0x1f]);
        }
        h = fnv1a_update(h, part);
    }
    h
}

/// Builds a deterministic weak ETag (`W/"<16-hex>"`) from byte slices.
pub fn make_etag_bytes(parts: &[&[u8]]) -> String {
    let h = hash_etag_parts(parts);
    let mut buf = [0u8; 20];
    format_etag_stack(h, &mut buf).to_owned()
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
    let mut buf = [0u8; 20];
    format_etag_stack(h, &mut buf).to_owned()
}

/// Computes a deterministic weak ETag directly from a serialized JSON value.
pub fn json_value_etag(prefix: &str, value: &Value) -> String {
    with_scratch_buf(|buf| {
        let _ = serde_json::to_writer(&mut *buf, value);
        let mut h = FNV_OFFSET_BASIS;
        h = fnv1a_update(h, prefix.as_bytes());
        h = fnv1a_update(h, &[0x1f]);
        h = fnv1a_update(h, buf);
        let mut stack = [0u8; 20];
        format_etag_stack(h, &mut stack).to_owned()
    })
}

/// Zero-allocation extraction of the raw `If-None-Match` header bytes.
#[inline]
pub fn extract_if_none_match_bytes(req: &HttpRequest) -> Option<&[u8]> {
    req.headers()
        .get(header::IF_NONE_MATCH)
        .map(header::HeaderValue::as_bytes)
}

#[inline]
fn strip_weak_prefix_bytes(tag: &[u8]) -> &[u8] {
    let t = tag.trim_ascii();
    t.strip_prefix(b"W/")
        .or_else(|| t.strip_prefix(b"w/"))
        .unwrap_or(t)
}

/// Returns true if the incoming `If-None-Match` header matches `etag`.
#[inline]
pub fn if_none_match_matches(req: &HttpRequest, etag: &str) -> bool {
    let Some(hdr_bytes) = extract_if_none_match_bytes(req) else {
        return false;
    };
    let target = strip_weak_prefix_bytes(etag.as_bytes());
    hdr_bytes.split(|&b| b == b',').any(|candidate| {
        let trimmed = candidate.trim_ascii();
        trimmed == b"*" || strip_weak_prefix_bytes(trimmed) == target
    })
}

/// Zero-allocation check of `Accept-Encoding` header for `gzip` support (honors `gzip;q=0` / `identity`).
#[inline]
pub fn accepts_gzip(req: &HttpRequest) -> bool {
    let Some(raw) = req
        .headers()
        .get(header::ACCEPT_ENCODING)
        .map(header::HeaderValue::as_bytes)
    else {
        return false;
    };
    let mut wildcard_allowed = false;
    for part in raw.split(|&b| b == b',') {
        let mut segs = part.split(|&b| b == b';');
        let enc = segs.next().map(|s| s.trim_ascii()).unwrap_or(b"");
        if enc.eq_ignore_ascii_case(b"gzip") {
            let mut q_zero = false;
            for param in segs {
                let p = param.trim_ascii();
                if let Some(qval) = p
                    .strip_prefix(b"q=")
                    .or_else(|| p.strip_prefix(b"Q="))
                {
                    let qt = qval.trim_ascii();
                    if qt == b"0"
                        || qt == b"0.0"
                        || qt == b"0.00"
                        || qt == b"0.000"
                    {
                        q_zero = true;
                    }
                }
            }
            return !q_zero;
        }
        if enc == b"*" {
            let mut q_zero = false;
            for param in segs {
                let p = param.trim_ascii();
                if let Some(qval) = p
                    .strip_prefix(b"q=")
                    .or_else(|| p.strip_prefix(b"Q="))
                {
                    let qt = qval.trim_ascii();
                    if qt == b"0"
                        || qt == b"0.0"
                        || qt == b"0.00"
                        || qt == b"0.000"
                    {
                        q_zero = true;
                    }
                }
            }
            if !q_zero {
                wildcard_allowed = true;
            }
        }
    }
    wildcard_allowed
}

/// Pre-compresses `bytes` with gzip when `len >= 1024` and `PRECOMPRESS_CACHE_DISABLE != 1`.
pub fn maybe_precompress_gzip(bytes: &[u8]) -> Option<Bytes> {
    if precompress_disabled() || bytes.len() < PRECOMPRESS_MIN_BYTES {
        return None;
    }
    let mut encoder = GzEncoder::new(Vec::with_capacity(bytes.len() / 2), Compression::fast());
    if encoder.write_all(bytes).is_err() {
        return None;
    }
    let compressed = encoder.finish().ok()?;
    if compressed.len() < bytes.len() {
        Some(Bytes::from(compressed))
    } else {
        None
    }
}

/// Serializes `value` once, hashes the bytes into a weak ETag, and serves with `Cache-Control`
/// (or returns `304 Not Modified` when `If-None-Match` matches).
pub fn json_value_response_with_cache_control(
    req: &HttpRequest,
    prefix: &str,
    cache_control: &str,
    value: &Value,
) -> HttpResponse {
    let (bytes, etag) = with_scratch_buf(|buf| {
        let _ = serde_json::to_writer(&mut *buf, value);
        let mut h = FNV_OFFSET_BASIS;
        h = fnv1a_update(h, prefix.as_bytes());
        h = fnv1a_update(h, &[0x1f]);
        h = fnv1a_update(h, buf);
        let mut stack = [0u8; 20];
        let tag = format_etag_stack(h, &mut stack).to_owned();
        (Bytes::copy_from_slice(buf), tag)
    });
    bytes_response_with_cache_control(req, &etag, cache_control, bytes)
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
    if if_none_match_matches(req, etag) {
        return HttpResponse::NotModified()
            .insert_header((header::ETAG, etag))
            .insert_header((header::CACHE_CONTROL, cache_control))
            .insert_header((header::VARY, VARY_HEADER_VALUE))
            .finish();
    }
    HttpResponse::Ok()
        .insert_header((header::ETAG, etag))
        .insert_header((header::CACHE_CONTROL, cache_control))
        .insert_header((header::VARY, VARY_HEADER_VALUE))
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

/// Serves pre-serialized JSON `Bytes` (with optional pre-compressed gzip `Bytes`) honoring
/// `If-None-Match` and `Accept-Encoding` (`gzip`, `gzip;q=0`, `identity`), setting `Vary`
/// and `Content-Encoding` cleanly so Actix `Compress` never double-compresses.
pub fn bytes_response_with_cache_control_req(
    req: &HttpRequest,
    etag: &str,
    cache_control: &str,
    bytes: Bytes,
    gz_bytes: Option<&Bytes>,
) -> HttpResponse {
    if if_none_match_matches(req, etag) {
        return HttpResponse::NotModified()
            .insert_header((header::ETAG, etag))
            .insert_header((header::CACHE_CONTROL, cache_control))
            .insert_header((header::VARY, VARY_HEADER_VALUE))
            .finish();
    }
    if let Some(gz) = gz_bytes {
        if accepts_gzip(req) {
            return HttpResponse::Ok()
                .content_type("application/json")
                .insert_header((header::ETAG, etag))
                .insert_header((header::CACHE_CONTROL, cache_control))
                .insert_header((header::VARY, VARY_HEADER_VALUE))
                .insert_header((header::CONTENT_ENCODING, "gzip"))
                .body(gz.clone());
        }
    }
    let mut builder = HttpResponse::Ok();
    builder
        .content_type("application/json")
        .insert_header((header::ETAG, etag))
        .insert_header((header::CACHE_CONTROL, cache_control))
        .insert_header((header::VARY, VARY_HEADER_VALUE));
    if bytes.len() < PRECOMPRESS_MIN_BYTES || gz_bytes.is_some() {
        builder.insert_header((header::CONTENT_ENCODING, "identity"));
    }
    builder.body(bytes)
}

/// Serves pre-serialized JSON `Bytes` with `ETag` and `Cache-Control`, or returns
/// `304 Not Modified` when `If-None-Match` matches.
pub fn bytes_response_with_cache_control(
    req: &HttpRequest,
    etag: &str,
    cache_control: &str,
    bytes: Bytes,
) -> HttpResponse {
    bytes_response_with_cache_control_req(req, etag, cache_control, bytes, None)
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

#[derive(Clone)]
struct BytesCacheSlot {
    entry: CachedHttpBytes,
    gz_bytes: Option<Bytes>,
    canonical_key: Option<Bytes>,
}

impl BytesCacheSlot {
    #[inline]
    fn total_bytes(&self) -> usize {
        self.entry.bytes.as_ref().map_or(0, Bytes::len)
            + self.gz_bytes.as_ref().map_or(0, Bytes::len)
    }
}

struct BytesCacheInner<K> {
    map: FxHashMap<K, BytesCacheSlot>,
    order: VecDeque<K>,
    total_bytes: usize,
}

impl<K> Default for BytesCacheInner<K> {
    fn default() -> Self {
        Self {
            map: FxHashMap::default(),
            order: VecDeque::new(),
            total_bytes: 0,
        }
    }
}

#[repr(align(64))]
struct CachePaddedAtomicU64(AtomicU64);

#[repr(align(64))]
struct BytesCacheShard<K>(RwLock<BytesCacheInner<K>>);

pub struct ShardedBytesCache<K> {
    shards: [BytesCacheShard<K>; 32],
    max_entries_per_shard: usize,
    max_bytes_per_shard: usize,
    hits: CachePaddedAtomicU64,
    misses: CachePaddedAtomicU64,
}

impl<K: Eq + Hash + Clone> ShardedBytesCache<K> {
    pub fn new(max_entries_total: usize, max_bytes_total: usize) -> Self {
        let max_entries_per_shard = (max_entries_total / 32).max(4);
        let max_bytes_per_shard = (max_bytes_total / 32).max(64 * 1024);
        Self {
            shards: std::array::from_fn(|_| BytesCacheShard(RwLock::new(BytesCacheInner::default()))),
            max_entries_per_shard,
            max_bytes_per_shard,
            hits: CachePaddedAtomicU64(AtomicU64::new(0)),
            misses: CachePaddedAtomicU64(AtomicU64::new(0)),
        }
    }

    #[inline]
    fn shard_for(&self, key: &K) -> &RwLock<BytesCacheInner<K>> {
        let mut h = FxHasher::default();
        key.hash(&mut h);
        let idx = (h.finish() as usize) & 31;
        &self.shards[idx].0
    }

    #[inline]
    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.0.load(Ordering::Relaxed),
            self.misses.0.load(Ordering::Relaxed),
        )
    }

    #[inline]
    pub fn get(&self, key: &K) -> Option<CachedHttpBytes> {
        let guard = self.shard_for(key).read();
        match guard.map.get(key) {
            Some(slot) => {
                self.hits.0.fetch_add(1, Ordering::Relaxed);
                Some(slot.entry.clone())
            }
            None => {
                self.misses.0.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    #[inline]
    pub fn get_with_gz(&self, key: &K) -> Option<(CachedHttpBytes, Option<Bytes>)> {
        let guard = self.shard_for(key).read();
        match guard.map.get(key) {
            Some(slot) => {
                self.hits.0.fetch_add(1, Ordering::Relaxed);
                Some((slot.entry.clone(), slot.gz_bytes.clone()))
            }
            None => {
                self.misses.0.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Collision-verified lookup: checks both `key` and exact `canonical_key` byte equality
    /// so hashed `(instance_id, route, query_hash)` keys cannot collide across tenants.
    #[inline]
    pub fn get_verified(
        &self,
        key: &K,
        canonical_key: &[u8],
    ) -> Option<(CachedHttpBytes, Option<Bytes>)> {
        let guard = self.shard_for(key).read();
        match guard.map.get(key) {
            Some(slot) if slot.canonical_key.as_deref() == Some(canonical_key) => {
                self.hits.0.fetch_add(1, Ordering::Relaxed);
                Some((slot.entry.clone(), slot.gz_bytes.clone()))
            }
            _ => {
                self.misses.0.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    fn insert_slot(&self, key: K, slot: BytesCacheSlot) {
        let sz = slot.total_bytes();
        if sz > self.max_bytes_per_shard {
            return;
        }
        let mut guard = self.shard_for(&key).write();
        if let Some(old) = guard.map.remove(&key) {
            guard.total_bytes = guard.total_bytes.saturating_sub(old.total_bytes());
            if let Some(pos) = guard.order.iter().rposition(|k| k == &key) {
                guard.order.remove(pos);
            }
        }
        if bytes_cache_clear_evict_mode() {
            if guard.map.len() >= self.max_entries_per_shard
                || guard.total_bytes + sz > self.max_bytes_per_shard
            {
                guard.map.clear();
                guard.order.clear();
                guard.total_bytes = 0;
            }
        } else {
            while guard.map.len() >= self.max_entries_per_shard
                || guard.total_bytes + sz > self.max_bytes_per_shard
            {
                let Some(evict_k) = guard.order.pop_front() else {
                    guard.map.clear();
                    guard.total_bytes = 0;
                    break;
                };
                if let Some(old) = guard.map.remove(&evict_k) {
                    guard.total_bytes = guard.total_bytes.saturating_sub(old.total_bytes());
                }
            }
        }
        guard.total_bytes += sz;
        guard.order.push_back(key.clone());
        guard.map.insert(key, slot);
    }

    #[inline]
    pub fn insert(&self, key: K, val: CachedHttpBytes) {
        let gz_bytes = val.bytes.as_deref().and_then(maybe_precompress_gzip);
        self.insert_slot(
            key,
            BytesCacheSlot {
                entry: val,
                gz_bytes,
                canonical_key: None,
            },
        );
    }

    pub fn insert_verified(
        &self,
        key: K,
        canonical_key: Bytes,
        val: CachedHttpBytes,
    ) -> Option<Bytes> {
        let gz_bytes = val.bytes.as_deref().and_then(maybe_precompress_gzip);
        self.insert_slot(
            key,
            BytesCacheSlot {
                entry: val,
                gz_bytes: gz_bytes.clone(),
                canonical_key: Some(canonical_key),
            },
        );
        gz_bytes
    }

    pub fn insert_json<T: Serialize>(&self, key: K, etag: String, payload: &T) -> CachedHttpBytes {
        let bytes = with_scratch_buf(|buf| {
            let _ = serde_json::to_writer(&mut *buf, payload);
            Bytes::copy_from_slice(buf)
        });
        let entry = CachedHttpBytes {
            etag,
            bytes: Some(bytes),
            count: 0,
        };
        self.insert(key, entry.clone());
        entry
    }

    pub fn insert_json_verified<T: Serialize>(
        &self,
        key: K,
        canonical_key: Bytes,
        etag: String,
        payload: &T,
        count: usize,
    ) -> (CachedHttpBytes, Option<Bytes>) {
        let bytes = with_scratch_buf(|buf| {
            let _ = serde_json::to_writer(&mut *buf, payload);
            Bytes::copy_from_slice(buf)
        });
        let entry = CachedHttpBytes {
            etag,
            bytes: Some(bytes),
            count,
        };
        let gz = self.insert_verified(key, canonical_key, entry.clone());
        (entry, gz)
    }

    pub fn insert_bytes_verified(
        &self,
        key: K,
        canonical_key: Bytes,
        etag: String,
        bytes: Bytes,
        count: usize,
    ) -> (CachedHttpBytes, Option<Bytes>) {
        let entry = CachedHttpBytes {
            etag,
            bytes: Some(bytes),
            count,
        };
        let gz = self.insert_verified(key, canonical_key, entry.clone());
        (entry, gz)
    }
}

struct InflightCell<V> {
    result: Mutex<Option<V>>,
    notify: Notify,
    done: AtomicBool,
}

impl<V> InflightCell<V> {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            notify: Notify::new(),
            done: AtomicBool::new(false),
        }
    }
}

/// Reusable async request-coalescing stampede guard (`FxHashMap` + `Notify` + RAII drop-guard).
pub struct SingleFlight<K, V> {
    inflight: Mutex<FxHashMap<K, Arc<InflightCell<V>>>>,
}

impl<K, V> Default for SingleFlight<K, V> {
    fn default() -> Self {
        Self {
            inflight: Mutex::new(FxHashMap::default()),
        }
    }
}

impl<K: Eq + Hash + Clone, V: Clone> SingleFlight<K, V> {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn do_work<F, Fut>(&self, key: K, work: F) -> V
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = V>,
    {
        if singleflight_disabled() {
            return work().await;
        }

        let existing = {
            let mut guard = self.inflight.lock();
            if let Some(cell) = guard.get(&key) {
                Ok(Arc::clone(cell))
            } else {
                let cell = Arc::new(InflightCell::new());
                guard.insert(key.clone(), Arc::clone(&cell));
                Err(cell)
            }
        };

        match existing {
            Ok(cell) => {
                loop {
                    let notified = cell.notify.notified();
                    if cell.done.load(Ordering::Acquire) {
                        if let Some(val) = cell.result.lock().clone() {
                            return val;
                        }
                        break;
                    }
                    notified.await;
                }
                work().await
            }
            Err(cell) => {
                struct InflightDropGuard<'a, K: Eq + Hash, V> {
                    inflight: &'a Mutex<FxHashMap<K, Arc<InflightCell<V>>>>,
                    key: Option<K>,
                    cell: Arc<InflightCell<V>>,
                }
                impl<K: Eq + Hash, V> Drop for InflightDropGuard<'_, K, V> {
                    fn drop(&mut self) {
                        if let Some(k) = self.key.take() {
                            self.inflight.lock().remove(&k);
                            self.cell.done.store(true, Ordering::Release);
                            self.cell.notify.notify_waiters();
                        }
                    }
                }

                let mut drop_guard = InflightDropGuard {
                    inflight: &self.inflight,
                    key: Some(key),
                    cell: Arc::clone(&cell),
                };

                let val = work().await;
                *cell.result.lock() = Some(val.clone());
                cell.done.store(true, Ordering::Release);
                if let Some(k) = drop_guard.key.take() {
                    self.inflight.lock().remove(&k);
                }
                cell.notify.notify_waiters();
                val
            }
        }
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

/// Streaming, zero-allocation 64-bit hash of the canonicalized query string (`k=v` sorted, last-wins).
pub fn query_fingerprint_hash(req: &HttpRequest) -> u64 {
    let qs = req.query_string().as_bytes();
    if qs.is_empty() {
        return 0;
    }
    let mut pairs: SmallVec<[(&[u8], &[u8]); 16]> = SmallVec::new();
    for p in qs.split(|&b| b == b'&') {
        if p.is_empty() {
            continue;
        }
        let (k, v) = match p.iter().position(|&b| b == b'=') {
            Some(pos) => (&p[..pos], &p[pos + 1..]),
            None => (p, &b""[..]),
        };
        pairs.push((k, v));
    }
    if pairs.is_empty() {
        return 0;
    }
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    let mut h = FNV_OFFSET_BASIS;
    let mut first = true;
    let mut i = 0;
    while i < pairs.len() {
        let k = pairs[i].0;
        let mut last_v = pairs[i].1;
        let mut j = i + 1;
        while j < pairs.len() && pairs[j].0 == k {
            last_v = pairs[j].1;
            j += 1;
        }
        if !first {
            h = fnv1a_update(h, b"&");
        }
        first = false;
        h = fnv1a_update(h, k);
        h = fnv1a_update(h, b"=");
        h = fnv1a_update(h, last_v);
        i = j;
    }
    h
}

/// Builds a canonical key for ETag scoping from query string + tenant context.
pub fn query_fingerprint(req: &HttpRequest) -> String {
    let qs = req.query_string();
    if qs.is_empty() {
        return String::new();
    }
    let mut pairs: SmallVec<[(&str, &str); 16]> = SmallVec::new();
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

    #[test]
    fn sharded_cache_verified_prevents_collision_and_precompresses_gzip() {
        let cache: ShardedBytesCache<(u64, &'static str, u64)> =
            ShardedBytesCache::new(128, 1024 * 1024);
        let big_payload = serde_json::json!({
            "rows": (0..120).map(|i| format!("row-value-{i}")).collect::<Vec<_>>()
        });
        let key = (1u64, "route/test", 42u64);
        let canon_a = Bytes::from_static(b"tenant=alpha|q=1");
        let canon_b = Bytes::from_static(b"tenant=beta|q=1");

        let (entry, gz) = cache.insert_json_verified(
            key,
            canon_a.clone(),
            "W/\"0001\"".to_string(),
            &big_payload,
            120,
        );
        assert!(entry.bytes.as_ref().unwrap().len() >= 1024);
        assert!(gz.is_some());

        // Same hashed key + matching canonical bytes -> hit
        let (hit, hit_gz) = cache.get_verified(&key, &canon_a).expect("cache hit");
        assert_eq!(hit.count, 120);
        assert!(hit_gz.is_some());

        // Same hashed key + different canonical bytes (simulated collision) -> miss!
        assert!(cache.get_verified(&key, &canon_b).is_none());

        // Response honors Accept-Encoding: gzip vs gzip;q=0 vs identity
        let req_gz = actix_test::TestRequest::get()
            .insert_header((header::ACCEPT_ENCODING, "deflate, gzip"))
            .to_http_request();
        let resp_gz = bytes_response_with_cache_control_req(
            &req_gz,
            &hit.etag,
            "private, no-cache",
            hit.bytes.clone().unwrap(),
            hit_gz.as_ref(),
        );
        assert_eq!(
            resp_gz.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip"
        );
        assert!(resp_gz
            .headers()
            .get(header::VARY)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("Accept-Encoding"));

        let req_q0 = actix_test::TestRequest::get()
            .insert_header((header::ACCEPT_ENCODING, "gzip;q=0, identity"))
            .to_http_request();
        assert!(!accepts_gzip(&req_q0));
        let resp_id = bytes_response_with_cache_control_req(
            &req_q0,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap(),
            hit_gz.as_ref(),
        );
        assert_eq!(
            resp_id.headers().get(header::CONTENT_ENCODING).unwrap(),
            "identity"
        );
    }

    #[test]
    fn scratch_buf_and_zero_alloc_hashing_helpers_work() {
        let mut sbuf = [0u8; 20];
        let tag_str = format_etag_stack(0x0123_4567_89ab_cdef, &mut sbuf);
        assert_eq!(tag_str, "W/\"0123456789abcdef\"");

        with_scratch_buf(|buf| {
            buf.extend_from_slice(b"hello");
            assert_eq!(buf.as_slice(), b"hello");
        });
        with_scratch_buf(|buf| {
            assert!(buf.is_empty());
        });

        let req1 = actix_test::TestRequest::get()
            .uri("/x?b=2&a=1&a=3")
            .to_http_request();
        let req2 = actix_test::TestRequest::get()
            .uri("/x?a=1&b=2&a=3")
            .to_http_request();
        assert_eq!(query_fingerprint_hash(&req1), query_fingerprint_hash(&req2));
        assert_ne!(
            tenant_ctx_hash(&narayani_core::TenantContext::Tenant("A".into())),
            tenant_ctx_hash(&narayani_core::TenantContext::Tenant("B".into()))
        );
    }

    #[actix_web::test]
    async fn single_flight_coalesces_concurrent_callers() {
        use std::sync::atomic::AtomicUsize;

        let sf: Arc<SingleFlight<u64, u64>> = Arc::new(SingleFlight::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let sf_c = Arc::clone(&sf);
            let calls_c = Arc::clone(&calls);
            handles.push(tokio::spawn(async move {
                sf_c.do_work(7, || async move {
                    calls_c.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    99u64
                })
                .await
            }));
        }
        for h in handles {
            assert_eq!(h.await.unwrap(), 99);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn sharded_cache_overwrite_does_not_duplicate_order_or_prematurely_evict() {
        // Note: ShardedBytesCache clamps max_entries_per_shard to at least 4.
        let cache: ShardedBytesCache<u64> = ShardedBytesCache::new(128, 1024 * 1024);
        let k1 = 1u64;
        let same_shard_keys: Vec<u64> = (2u64..10_000)
            .filter(|k| std::ptr::eq(cache.shard_for(&k1), cache.shard_for(k)))
            .take(4)
            .collect();
        assert_eq!(same_shard_keys.len(), 4);
        let (k2, k3, k4, k5) = (
            same_shard_keys[0],
            same_shard_keys[1],
            same_shard_keys[2],
            same_shard_keys[3],
        );

        let mk_entry = |tag: &str, count: usize| CachedHttpBytes {
            etag: tag.to_string(),
            bytes: Some(Bytes::from(tag.as_bytes().to_vec())),
            count,
        };

        // Fill all 4 slots in the shard: [k1, k2, k3, k4].
        cache.insert(k1, mk_entry("v1", 1));
        cache.insert(k2, mk_entry("v2", 2));
        cache.insert(k3, mk_entry("v3", 3));
        cache.insert(k4, mk_entry("v4", 4));

        // Overwrite k1 50 times; order must refresh k1 without accumulating stale duplicates.
        for i in 0..50 {
            cache.insert(k1, mk_entry(&format!("v1-updated-{i}"), 100 + i));
        }

        // Inserting k5 into the full 4-slot shard must evict the oldest non-overwritten entry (k2), not k1!
        cache.insert(k5, mk_entry("v5", 5));

        let (k1_hit, _) = cache
            .get_with_gz(&k1)
            .expect("k1 must not be prematurely evicted");
        assert_eq!(k1_hit.count, 149);
        assert!(cache.get_with_gz(&k3).is_some(), "k3 must remain cached");
        assert!(cache.get_with_gz(&k4).is_some(), "k4 must remain cached");
        assert!(cache.get_with_gz(&k5).is_some(), "k5 must be cached");
        assert!(cache.get_with_gz(&k2).is_none(), "oldest k2 must be evicted");

        let guard = cache.shard_for(&k1).read();
        assert_eq!(guard.order.len(), 4);
        assert_eq!(guard.order.len(), guard.map.len());
        assert_eq!(guard.order.iter().filter(|&&k| k == k1).count(), 1);
    }
}
