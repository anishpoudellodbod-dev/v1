# Generalized Rust / Actix Web Backend Performance & Cache Optimization Playbook

A reusable engineering playbook of verified, non-breaking optimizations, concurrency/cache patterns, profiling gates, and pitfall guardrails for high-throughput, low-tail-latency Actix Web (`actix-web` / `actix-rt` / `tokio`) Rust backends. Every pattern is framed generically without application-specific routes, schemas, or domain names.

---

## Executive Summary & Observed Impact Ranges

When applied systematically while preserving external HTTP/JSON wire contracts, tenant isolation, and DB invariants, these techniques delivered:
- **Zero-allocation hot paths (`0 allocs/op`)**: Stack-formatted identifiers/dates (`~2.0 ns/op`), `Cow<'_, str>` ASCII fast paths (`4.36x` faster), cached `Arc<Claims>` token validation, and lock-free `Arc` authorization policy snapshots (`~99 ns/op`).
- **Typed serialization vs. DOM trees**: Replacing `serde_json::Value` DOM construction with exact-field-order `#[derive(Serialize)]` DTOs cut serialization allocations by **`-93.3%`** (`45 -> 3` allocs/op, `-81.5%` bytes) and improved throughput **`4.66x`**.
- **Indexed lookups & bounded response caches**: Replacing linear scans with precomputed normalized secondary indexes and pre-serialized/pre-compressed response caches accelerated hot endpoints by **`148x–527x`** and raised aggregate sustained multi-route throughput **`16.1x`**.
- **Multi-worker concurrency & allocator tuning**: Eliminating long-held `RwLock` read guards across `.await`, offloading CPU-bound password hashing to blocking pools, eliminating double-work, and enabling `mimalloc` lifted 4–8 worker concurrent mixed-workload RPS **`2.7x–3.1x`** and cut write latency by **`42%–63%`**.

---

## Optimizations Across Areas 1–35

### A. Request Ingestion, Routing & Middleware Hot Paths

1. **Header & Path Extraction Hygiene**
   - **Mechanism:** Borrow `HeaderValue::as_bytes()` for `Authorization` (`b"Bearer "`), `If-None-Match`, `Accept-Encoding`, and tenant/routing headers; perform ASCII checks lazily; compute lightweight numeric hashes over `(tenant_id, branch_id, ...)` instead of `format!("{ctx:?}")`.
   - **Invariant & Toggle:** Preserve exact case-sensitivity/whitespace trimming semantics and `401`/`403` failure paths. Reversible via isolated header helper functions.

2. **Path Parameter & Query Parsing Reuse**
   - **Mechanism:** Replace per-request `HashMap<String, String>` or repeated percent-decoding with typed `serde` query structs, single-pass `&str` slice trimming, and streaming stack-buffer query fingerprinting for cache keys.
   - **Invariant & Toggle:** Identical `400`/`404` rejection payloads and multi-parameter normalization. Helper-scoped.

3. **Middleware Ordering & Short-Circuiting**
   - **Mechanism:** Enforce cheap auth, bitmask role checks, and header/permission checks *before* `web::Json`/`PayloadConfig` body buffering or DB connection checkout on write routes.
   - **Invariant & Toggle:** Preserve expected `401`/`403` vs `400` precedence required by API contracts. Guarded behind an optional env toggle if legacy ordering differs on specific routes.

4. **JSON/Form Body Buffering Caps & Pre-Sizing**
   - **Mechanism:** Pre-size `BytesMut` from clamped `Content-Length` (bounded by existing payload limits) on streaming/batch endpoints and deserialize via `serde_json::from_slice` rather than repeated geometric reallocations.
   - **Invariant & Toggle:** Respect strict payload size caps (`413 Payload Too Large`) and malformed-JSON `400` behavior. Cap-configurable.

5. **Conditional & Zero-Copy Response Framing**
   - **Mechanism:** Return `bytes::Bytes`, `Either`, and `Cow<'static, str>` for static errors, health checks, and `304 Not Modified` responses; check conditional ETags against lock-free `ArcSwap` snapshot epochs before acquiring locks or serializing payloads.
   - **Invariant & Toggle:** Exact HTTP headers (`ETag`, `Cache-Control`, `Vary`), status codes, and weak/multi-tag `If-None-Match` parsing.

---

### B. Serialization, Deserialization & Wire Formatting

6. **Eliminate Double-Serialization & Intermediate `serde_json::Value`**
   - **Mechanism:** Replace `json!({...})` DOM trees (especially costly when `serde_json` `preserve_order` uses `IndexMap` heap allocations per object) with `#[derive(Serialize)]` DTO structs serialized directly into pre-sized or pooled `Vec<u8>` via `serde_json::to_writer`.
   - **Invariant & Toggle:** Preserve exact wire JSON key order, camel/snake casing, and `null` vs omitted (`skip_serializing_if`) fields, enforced via golden byte-parity tests. *(Observed: `-93.3%` allocs, `4.66x` faster serialization.)*

7. **String Interning & Bounded Caches for Repeated Keys/Enums**
   - **Mechanism:** Store repeated low-cardinality identifiers (tenant slugs, role names, currency/status labels, category codes) as `Arc<str>` or inline compact strings (`CompactString` / `Copy` enums); return `Arc<Claims>` from verified-JWT caches instead of cloning owned `String` fields per request.
   - **Invariant & Toggle:** Identical serialized values and strict per-tenant isolation. Internal representation behind existing accessors.

8. **Date/Time & Identifier Formatting Buffers**
   - **Mechanism:** Format integers, floats, dates (`YYYY-MM-DD`), and hex ETags into stack `[u8; N]` buffers via `itoa`/`ryu` instead of `format!()`. In spreadsheet (`.xlsx`) exports, emit typed numeric cells directly instead of formatting floats to `String` and re-parsing them back to numbers.
   - **Invariant & Toggle:** Maintain identical rounding parity (e.g., decimal half-to-even / exact 2-decimal precision) across JSON, CSV, and XLSX outputs.

9. **Zero-Copy DTO Projection**
   - **Mechanism:** Push filtering, lightweight sort-key extraction, and `select_nth_unstable_by` pagination *before* cloning full records or materializing heavy nested DTOs—only enrich the `<= page_size` winning rows. Apply sparse fieldsets (`?fields=...`) inline during serialization.
   - **Invariant & Toggle:** Identical total counts, sort tie-breakers, and summary totals across all pages.

---

### C. Async Tasking, Futures & Actix Runtime Mechanics

10. **Boxed Future Reduction on Hot Combinators**
    - **Mechanism:** Replace `LocalBoxFuture` (`Box::pin`) in hot Tower/Actix `Service` middleware (`call()`) with `futures_util::future::Either<Ready<...>, S::Future>` (or `pin_project` state machines), eliminating one heap allocation per request.
    - **Invariant & Toggle:** Identical middleware short-circuiting and error propagation.

11. **Blocking vs. Async Boundary Discipline**
    - **Mechanism:** Offload CPU-heavy operations (e.g., 100k-iteration PBKDF2/Argon2 password verification, PDF generation, large XLSX exports) onto `actix_web::web::block` or a bounded worker pool so Tokio reactor threads remain responsive; eliminate redundant duplicate verification calls on cached login paths.
    - **Invariant & Toggle:** Identical auth timing/error responses and bounded blocking queue backpressure (`DISABLE_LOGIN_BLOCK_POOL` toggle).

12. **Log & Audit Payload Trimming**
    - **Mechanism:** Avoid formatting large `Debug` structs or cloning full request/response `Value` trees on read-only hot routes when audit/action capture is disabled; defer heavy summary/aggregation formatting to cold paths or background batch workers.
    - **Invariant & Toggle:** Preserve all required audit trail records, counts, and compliance endpoints.

13. **Channel & Buffer Backpressure Tuning**
    - **Mechanism:** Replace `tokio::sync::mpsc::unbounded_channel` in async loggers, audit pipelines, and background projection workers with bounded channels (`mpsc::channel(N)`) and coalescing dirty-sets so slow sinks cannot balloon RSS under traffic spikes.
    - **Invariant & Toggle:** Maintain explicit synchronous `Flush` barriers for deterministic testing and observability; size capacities via env vars (`LOG_CHANNEL_CAP`, `AUDIT_CHANNEL_CAP`).

---

### D. Allocator, Heap Fragmentation & Container Memory Behavior

14. **Allocator Selection & Profiling Parity**
    - **Mechanism:** Gate `mimalloc` (or `jemalloc`) behind a Cargo feature flag (`mimalloc-alloc`) while keeping the system allocator as the default-safe fallback; compare RSS, `mallinfo2`, `alloc_bytes`, and multi-worker `RPS`/`p99` under load. *(Observed: `2.7x–3.1x` concurrent RPS and `42%–63%` faster write paths with `mimalloc`.)*
    - **Invariant & Toggle:** `--features mimalloc-alloc` compile-time toggle.

15. **Collection Pre-Allocation & Capacity Right-Sizing**
    - **Mechanism:** Pre-size `Vec::with_capacity` / `HashMap::with_capacity` from index counts/page sizes. Switch internal bounded/trusted/numeric lookup maps (`i32`/`u64`/verified token hashes, cache shards) to `rustc_hash::FxHashMap`/`FxHashSet`.
    - **Invariant & Toggle:** **Keep `SipHash` on all maps keyed by untrusted external strings** (e.g., `Idempotency-Key`, raw query params) to retain hash-flooding DoS protection.

16. **Shrink/Reuse vs. Retain Trade-offs**
    - **Mechanism:** Use a thread-local (`thread_local! { RefCell<Vec<u8>> }`) scratch serialization buffer pool (initial `8 KB`), shrinking/dropping outlier buffers above a cap (e.g., `256 KB`) so normal responses reuse allocations without permanently pinning outlier RSS. Stream NDJSON chunks via `to_writer` into reused buffers.
    - **Invariant & Toggle:** Guard against re-entrancy across `.await` (`take()` before `.await`, `return` synchronously); env opt-out (`DISABLE_SCRATCH_POOL=1`).

17. **Struct Layout, Padding & Cache-Line Alignment**
    - **Mechanism:** Order fields in hot projected records by descending alignment, pack boolean/enum flags into compact `Copy` bitfields/enums (`u8`/`u16`), move cold optional strings out of dense scan structs, and verify sizes with compile-time/test `std::mem::size_of` checks.
    - **Invariant & Toggle:** Internal memory layout hidden behind stable getter/serializer APIs.

---

### E. Database Pooling, Queries & I/O Pipelining

18. **Prepared Statement & Pool Checkout Efficiency**
    - **Mechanism:** When row-level security (RLS) or tenant session state (`SET LOCAL` / `set_config`) is required per checked-out connection, pipeline `BEGIN` + parameterized `SELECT set_config(..., $1, true)` futures on `tokio_postgres` instead of serializing 3–4 sequential network round-trips; keep transaction lifetimes minimal and size `deadpool_postgres` `max_size` cleanly.
    - **Invariant & Toggle:** **Never interpolate tenant identifiers into SQL `batch_execute` strings**; always bind parameters (`$1`) and mirror new SQL in offline `MockDbState` harnesses (`RLS_PIPELINE_BATCH=0` toggle).

19. **Row-to-Struct Streaming & Column Pruning**
    - **Mechanism:** Prune `SELECT` column lists on hot read/projection queries to only required fields and stream via `query_raw` during large startup/report hydrations instead of materializing full intermediate `Vec<Row>` snapshots.
    - **Invariant & Toggle:** Identical hydrated domain models (`DB_QUERY_STREAM=0` fallback).

20. **Bounded Concurrency in Fan-Out Calls**
    - **Mechanism:** Guard `join_all` / `FuturesUnordered` fan-out loops (startup table hydration, upstream compliance enrichment, async post-commit tasks) with `tokio::sync::Semaphore` so memory and upstream sockets scale proportionally to `max_concurrency`.
    - **Invariant & Toggle:** Configurable concurrency env vars; zero dropped items.

---

### F. Reference Ownership, Cloning & Macro/Codegen Overhead

21. **Clone & Lock Contention Audit**
    - **Mechanism:** Shorten `tokio::sync::RwLock` read critical sections to microseconds: load `Arc<DerivedSnapshot>` via `ArcSwap` or clone lightweight `Arc` handles and **drop the `RwLockReadGuard` immediately** before sorting, enrichment, upstream calls, or JSON serialization (never hold read/mutex guards across `.await`!). Replace full-collection linear scans under locks with O(1) secondary index probes. *(Observed: `148x–527x` route speedups on indexed lookups.)*
    - **Invariant & Toggle:** Identical validation checks and snapshot consistency.

22. **Slice & `Cow` Discipline in Business Logic**
    - **Mechanism:** Rewrite string/natural comparisons (`natural_cmp`) to operate purely on `&[u8]` slices without temporary `String` allocations; provide `Cow<'a, str>` / `_into(&str, &mut String)` fast paths for already-normalized ASCII inputs.
    - **Invariant & Toggle:** Byte-identical `Ordering` and Unicode/digit normalization semantics.

23. **Monomorphization & Binary/I-Cache Bloat Control**
    - **Mechanism:** Mark small pure predicates `#[inline]` while extracting error JSON formatting (`400`/`401`/`403`/`409`), legacy fallback synthesis, and conflict diagnostics into `#[cold] #[inline(never)]` helpers to keep hot machine-code working sets compact.
    - **Invariant & Toggle:** Zero behavioral change.

24. **Static Assets, Templates & Client Reuse**
    - **Mechanism:** Hoist `OnceLock` configs, fonts, pre-parsed PDF header/logo XObjects, and static response headers out of request handlers; share a global `OnceLock<reqwest::Client>` (with HTTP/2 + idle keep-alive pooling and timeouts) instead of constructing a fresh TLS/DNS `reqwest::Client` per outbound SMS/webhook request. Audit regex usage and avoid runtime compilation inside handlers.
    - **Invariant & Toggle:** Respect test/mock transport hooks (`SMS_CLIENT_POOL=0` toggle).

25. **Regression Gates & Differential Verification**
    - **Mechanism:** Maintain automated Criterion microbenchmarks, `dhat` (`dhat-heap`) + custom `#[global_allocator]` `TrackingAllocator` (`alloc_count`, `alloc_bytes`) suites, multi-worker `hdrhistogram` concurrent load tests (`RPS`, `p50`/`p95`/`p99`/`p99.9`, `cache_hit_ratio`), `SIGPROF` sampling, and golden contract tests proving identical wire outputs before and after every change.
    - **Invariant & Toggle:** Executed strictly against offline `MockDbState` and local mock HTTP listeners.

---

### G. Cache Optimization, Throughput & Tail-Latency Amplification

26. **Hardware Cache-Line Partitioning & False-Sharing Elimination**
    - **Mechanism:** Align high-write shared atomics and shard structs on 64-byte boundaries (`#[repr(align(64))]`) to eliminate cross-core cache-line bouncing, while co-locating immutable/read-mostly configuration snapshots together.
    - **Invariant & Toggle:** Transparent struct alignment.

27. **Hot/Cold Field Splitting & Pointer-Chasing Reduction**
    - **Mechanism:** Store hot projected records in contiguous `Vec<ProjectedRecord>` indexed by compact `Copy` slot IDs (`SlotId(u32)`) for L1d/L2 spatial locality and fast sorted `Vec<u32>` set intersections; incrementalize graph/alias transitive flattening to update only affected connected components on writes.
    - **Invariant & Toggle:** Internal storage representation; external DTOs preserved.

28. **Instruction-Cache (L1i) & Branch-Predictor Hygiene**
    - **Mechanism:** Hoist tenant/branch/filter lowercasing and lookup normalization outside tight `N`-item analytics/aggregation loops; flatten deeply nested predicates and avoid per-row string allocations in hot inner loops.
    - **Invariant & Toggle:** Exact numerical aggregation and rounding parity.

29. **Worker-Local Read Caches & RCU/Snapshot Swapping**
    - **Mechanism:** Consolidate read-mostly catalogs, role/permission snapshots, and pre-aggregated static indexes inside `ArcSwap<DerivedSnapshot>`, optionally paired with a tiny `thread_local!` epoch-keyed handle cache on Actix worker threads, eliminating global `OnceLock<RwLock<HashMap>>` cross-core contention.
    - **Invariant & Toggle:** Strict epoch invalidation on any underlying config/user/permission write (`DISABLE_WORKER_LOCAL_CACHE=1`).

30. **Single-Flight / Request Coalescing (Stampede Protection)**
    - **Mechanism:** Implement keyed `SingleFlight<K, V>` (`FxHashMap` + `Arc<InflightCell>` + `tokio::sync::Notify` + RAII drop-guard) on cold cache misses and external upstream lookups so concurrent bursts trigger only one recomputation/fetch while followers await the shared result.
    - **Invariant & Toggle:** Drop guard removes the inflight key even on task cancellation or panic so waiters never hang (`DISABLE_SINGLEFLIGHT=1`).

31. **Pre-Serialized Response & ETag/Conditional-GET Caching**
    - **Mechanism:**
      - Use sharded byte caches (`ShardedBytesCache`, 32 `#[repr(align(64))]` shards) sized properly per shard (`max_bytes_per_shard` > largest valid response so hot large lists aren't silently dropped!).
      - Replace full-shard `map.clear()` cliff evictions with bounded FIFO/Clock ring eviction (`VecDeque<K>`).
      - Key shards by `(instance_id, route_tag, u64_key_hash)` + verify full canonical key equality on hit (zero `String` clone per lookup, zero cross-tenant hash collision).
      - Store optional pre-compressed `gz_bytes: Option<Bytes>` alongside raw `Bytes` for payloads `>= 1024B`, serving pre-compressed responses directly and bypassing per-hit CPU compression.
    - **Invariant & Toggle:** Strictly include `Accept-Encoding` in `Vary`, honor `identity` / `gzip;q=0`, preserve `304 Not Modified`, and disable double compression (`PRECOMPRESS_CACHE_DISABLE=1`). *(Observed: `99x–205x` on previously uncached/dropped endpoints.)*

32. **Bounded Negative & Authz-Result Caching**
    - **Mechanism:** Cap negative lookup caches (missing role policies, missing user overrides, upstream 404/negative TTLs, denied-permission decisions) with strict upper bounds + eviction and immediate epoch/resource invalidation on policy/user/role writes; optimize TTL pruning in `BTreeMap` via `first_entry()` without allocating temporary `Vec`s.
    - **Invariant & Toggle:** Zero stale `403` after policy grant and zero cross-tenant leakage (`DISABLE_NEG_AUTHZ_CACHE=1`).

33. **Thread-Pinned Reactor & Core-Affinity Alignment**
    - **Mechanism:** Align Actix worker count (`ACTIX_WORKERS`), DB pool `max_size`, and optional Linux `sched_setaffinity` worker pinning (`ACTIX_PIN_CORES=1`, non-fatal on `EPERM`) to physical CPU topology.
    - **Invariant & Toggle:** Env-configured with safe OS fallbacks.

34. **Keep-Alive, Pipelining & Batch Coalescing for Throughput**
    - **Mechanism:** Tune `HttpServer` `.keep_alive(75s)`, `.backlog(2048)`, `.max_connections(...)`, `.client_request_timeout(30s)`; wrap NDJSON log file writers in `BufWriter<File>`; coalesce queued projection events per drain cycle; batch bulk DB updates via SQL `UNNEST`.
    - **Invariant & Toggle:** Env toggles (`HTTP_KEEP_ALIVE_SECS`, `DISABLE_UPDATE_BATCHING=1`).

35. **Latency-Budgeted Fast Paths & Hedged/Degraded Fallbacks**
    - **Mechanism:** Enforce explicit per-stage upstream timeouts; allow bounded stale-while-revalidate (`SWR`) fallbacks *only* on explicitly tolerance-permitted external metadata/cache reads (never on transactional billing gates or authz decisions); export per-route `p50`/`p95`/`p99`/`p99.9` and `cache_hit_ratio` telemetry in benchmarks.
    - **Invariant & Toggle:** `SWR` disabled by default or gated via `SWR_ENABLED=0`.

---

## Pitfalls & Invariant Guardrails (Lessons from Gate Reviews)

1. **Never omit cache/ETag discriminators:** Always include URL path parameters (e.g., fiscal-year/filter segments), caller role/branch-scope discriminators, and current-date rollovers in both `ETag` inputs and byte-cache lookup keys—otherwise one role or date leaks stale bytes to another.
2. **Prevent `ArcSwap` torn reads:** Never read an atomic version epoch counter independently of the `ArcSwap<DerivedSnapshot>` pointer you actually serve from. Bundle the authoritative version epoch *inside* `DerivedSnapshot` and update `ArcSwap::store()` strictly *after* all secondary indexes finish refreshing.
3. **Verify full canonical keys on 64-bit hash lookups:** Hashing a canonical cache key to `u64` avoids per-lookup `String` clones, **but** you must still verify exact byte/string equality against the stored canonical key inside the bucket entry to eliminate 64-bit collision cross-tenant leaks.
4. **Keep `Vary: ..., Accept-Encoding` and bypass middleware double-compression:** When serving pre-compressed `gz_bytes` from `ShardedBytesCache`, always parse `Accept-Encoding` (`gzip;q=0`, `identity`), include `Accept-Encoding` in `Vary`, and ensure Actix's `Compress` middleware does not re-compress already-gzipped `Bytes`.
5. **Respect async lock lifetimes & `ParkingMutex` + `Notify` ordering:**
   - Never hold `tokio::sync::RwLock` read guards across `.await` or CPU-heavy sorting/serialization.
   - Never hold a `std::sync::Mutex` / `parking_lot::Mutex` guard inside an `async` block across `Notify::notified().await` (register/obtain the `notified` future *before* dropping the sync lock so a `notify_waiters()` wakeup cannot be missed!).
6. **Preserve numeric rounding parity in zero-alloc exports:** Replacing `format!("{:.2}", x)` + string parsing with direct numeric XLSX cell writes changes rounding if raw unrounded `f64` is written; always apply the exact domain rounding function (`round2` / half-to-even parity) before `write_number`.
7. **Keep `SipHash` on untrusted external keys:** Use `FxHashMap` only for trusted/internal/numeric keys; keep `SipHash` on maps keyed by untrusted HTTP inputs (e.g., `Idempotency-Key`, user search tokens) to preserve hash-DoS resistance.
8. **Order coalescing workers strictly before `Flush` barriers:** When converting an `unbounded_channel` projection/log worker to a coalescing `HashSet`/`Notify` queue, drain and flush dirty updates *before* resolving `Flush(waiter)` messages so tests and read-after-write callers observe consistent state.
9. **Never interpolate tenant strings into `batch_execute`:** Pipeline parameterized queries (`BEGIN` + `SELECT set_config(..., $1, true)`) via `tokio_postgres` instead of string-formatted SQL batching, and keep offline mock SQL engines in sync.
10. **Gate fast-path policy caches on fallback semantics:** If an authorization engine synthesizes fallback policies when explicit tenant policies are absent, only take O(1) snapshot fast paths when explicit policy presence matches the legacy fallback rule, and invalidate negative caches on **both** policy and user mutations.

---

## Profiling & Regression Verification Playbook

Run all profiling and verification offline against `MockDbState` and local mock HTTP listeners (`TcpListener`):

1. **Before-and-After Criterion Microbenchmarks (`cargo bench`):** Benchmark pure normalizers, parsers, lookups, typed DTO vs `Value` serialization, and export builders cleanly outside HTTP overhead.
2. **Heap & Allocation Telemetry (`dhat` + Custom `TrackingAllocator`):**
   - Run an integration test binary with a custom `#[global_allocator]` (`ALLOC_COUNT`, `ALLOC_BYTES`, `LIVE_BYTES`) and `--features dhat-heap` to verify per-operation `alloc_count`/`alloc_bytes` drops (e.g., `0 allocs` on stack formatting/`Cow`/cached `Arc` hits).
   - Gate an optional `alloc-metrics` feature on the main server binary + `libc::mallinfo2()` / `libc::getrusage()` to measure full HTTP request allocation counts under concurrent load even when kernel `perf_event_paranoid = 4` restricts PMU counters.
3. **In-Process `SIGPROF` + `addr2line` Sampling:** Sample multi-route read+auth+write mixes at fixed intervals (`ITIMER_PROF`) to locate remaining CPU hotspots (`Sip13Rounds`, `IndexMap::get_index`, string casing, index `make_mut`) without needing root `perf` privileges.
4. **Multi-Worker Concurrent Load & HDR Histograms:** Spin up multi-worker Actix `HttpServer` instances bound to `127.0.0.1:0` with production-scale mock datasets and fire mixed read/write/304/search traffic via `tokio` tasks, recording `RPS`, `p50`/`p95`/`p99`/`p99.9` (`hdrhistogram`), `cache_hit_ratio`, and zero-regression contract parity (`preserve_order` JSON equality, `304`, `Vary`, RBAC denial & invalidation).
