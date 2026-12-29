use narayani_analytics::reports::export::{export_income, ExportFormat};
use narayani_analytics::reports::income::AmdaniExportRow;
use narayani_auth::{
    create_jwt_with_tenant_routes_and_branch, default_admin_policy, default_cashier_policy,
    hash_password_pbkdf2, verify_jwt, verify_jwt_arc, verify_password, RolePermissionResource,
    UserPermissionOverrideResource,
};
use narayani_core::{
    natural_cmp, normalize_vehicle_number, normalize_vehicle_number_cow, DatabaseResource,
    ResourceName, Roles,
};
use narayani_date::{
    ad_date_str_to_bs_ymd, format_ymd_stack, parse_naive_date_converting_bs_to_ad,
    FiscalYearConfig,
};
use narayani_plate::{
    canonical_normalized_key, canonical_normalized_key_stack, parse_vehicle_number,
};
use narayani_storage::{EffectivePermissionIndex, ReportIndex, UserDirectory};
use rustc_hash::FxHashMap;
use serde::Serialize;
use serde_json::{json, Value};
#[cfg(not(feature = "dhat-heap"))]
use std::alloc::System;
use std::alloc::{GlobalAlloc, Layout};
use std::hint::black_box;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

struct TrackingAllocator;

static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);
static PEAK_BYTES: AtomicI64 = AtomicI64::new(0);
static MEASURE_THREAD_ID: AtomicU64 = AtomicU64::new(0);
static MEASURE_LOCK: Mutex<()> = Mutex::new(());

#[cfg(feature = "dhat-heap")]
static DHAT_ALLOC: dhat::Alloc = dhat::Alloc;

#[inline]
fn current_tid() -> u64 {
    #[cfg(unix)]
    {
        // SAFETY: pthread_self() is lock-free, allocation-free, and always non-zero on Linux/Unix.
        unsafe { libc::pthread_self() as u64 }
    }
    #[cfg(not(unix))]
    {
        1
    }
}

#[inline]
fn is_measured_thread() -> bool {
    let active = MEASURE_THREAD_ID.load(Ordering::Relaxed);
    active != 0 && active == current_tid()
}

#[inline]
fn record_alloc(size: usize) {
    if !is_measured_thread() {
        return;
    }
    ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTES.fetch_add(size as u64, Ordering::Relaxed);
    let new_live = LIVE_BYTES.fetch_add(size as i64, Ordering::Relaxed) + size as i64;
    PEAK_BYTES.fetch_max(new_live, Ordering::Relaxed);
}

#[inline]
fn record_dealloc(size: usize) {
    if !is_measured_thread() {
        return;
    }
    LIVE_BYTES.fetch_sub(size as i64, Ordering::Relaxed);
}

#[inline]
fn record_realloc(old_size: usize, new_size: usize) {
    if !is_measured_thread() {
        return;
    }
    ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
    let delta = new_size as i64 - old_size as i64;
    let new_live = LIVE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta;
    if delta > 0 {
        PEAK_BYTES.fetch_max(new_live, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        #[cfg(feature = "dhat-heap")]
        let ptr = unsafe { DHAT_ALLOC.alloc(layout) };
        #[cfg(not(feature = "dhat-heap"))]
        let ptr = unsafe { System.alloc(layout) };

        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        #[cfg(feature = "dhat-heap")]
        let ptr = unsafe { DHAT_ALLOC.alloc_zeroed(layout) };
        #[cfg(not(feature = "dhat-heap"))]
        let ptr = unsafe { System.alloc_zeroed(layout) };

        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record_dealloc(layout.size());
        #[cfg(feature = "dhat-heap")]
        unsafe {
            DHAT_ALLOC.dealloc(ptr, layout)
        }
        #[cfg(not(feature = "dhat-heap"))]
        unsafe {
            System.dealloc(ptr, layout)
        }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        #[cfg(feature = "dhat-heap")]
        let new_ptr = unsafe { DHAT_ALLOC.realloc(ptr, layout, new_size) };
        #[cfg(not(feature = "dhat-heap"))]
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };

        if !new_ptr.is_null() {
            record_realloc(layout.size(), new_size);
        }
        new_ptr
    }
}

#[global_allocator]
static GLOBAL_ALLOCATOR: TrackingAllocator = TrackingAllocator;

#[derive(Debug, Clone, Copy)]
struct AllocStats {
    alloc_count: u64,
    alloc_bytes: u64,
    peak_live_bytes: usize,
}

struct MeasureGuard;
impl Drop for MeasureGuard {
    fn drop(&mut self) {
        MEASURE_THREAD_ID.store(0, Ordering::SeqCst);
    }
}

fn measure_allocs<R, F: FnOnce() -> R>(f: F) -> (R, AllocStats) {
    let _lock = MEASURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOC_BYTES.store(0, Ordering::SeqCst);
    LIVE_BYTES.store(0, Ordering::SeqCst);
    PEAK_BYTES.store(0, Ordering::SeqCst);
    MEASURE_THREAD_ID.store(current_tid(), Ordering::SeqCst);
    let _guard = MeasureGuard;

    let result = black_box(f());

    MEASURE_THREAD_ID.store(0, Ordering::SeqCst);
    let stats = AllocStats {
        alloc_count: ALLOC_COUNT.load(Ordering::SeqCst),
        alloc_bytes: ALLOC_BYTES.load(Ordering::SeqCst),
        peak_live_bytes: PEAK_BYTES.load(Ordering::SeqCst).max(0) as usize,
    };
    (result, stats)
}

fn print_alloc_line(label: &str, iters: usize, stats: AllocStats) {
    let per_op_allocs = stats.alloc_count as f64 / iters.max(1) as f64;
    let per_op_bytes = stats.alloc_bytes as f64 / iters.max(1) as f64;
    println!(
        "[ALLOC][baseline] {label}: iters={iters} alloc_count={} alloc_bytes={} peak_live_bytes={} allocs_per_op={per_op_allocs:.2} bytes_per_op={per_op_bytes:.1}",
        stats.alloc_count, stats.alloc_bytes, stats.peak_live_bytes
    );
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TypedReceiptItem<'a> {
    fee_head_id: &'a str,
    title: &'a str,
    amount: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TypedReceiptPayload<'a> {
    id: i32,
    receipt_number: &'a str,
    status: &'a str,
    sangh_branch: &'a str,
    branch_name: &'a str,
    fiscal_year: &'a str,
    vehicle_number: &'a str,
    vehicle_type: &'a str,
    customer_name: &'a str,
    payment_date: &'a str,
    total_amount: f64,
    items: [TypedReceiptItem<'a>; 2],
}

fn build_sample_report_index(count: usize) -> ReportIndex {
    let mut idx = ReportIndex::new();
    let mut fy_cfg = FiscalYearConfig::default();
    let branches = ["Main Branch", "East Branch", "West Branch", "North Branch"];
    let sanghs = ["main-branch", "east-branch", "west-branch", "north-branch"];
    let fee_heads = ["101", "102", "103", "104"];
    let plates = [
        "Province-4-15-23-KHA-5555",
        "BA-01-KHA-1234",
        "LU-548-GA-6236",
        "NA-6-KHA-5702",
    ];

    for i in 0..count {
        let b_idx = i % branches.len();
        let fh_idx = (i / 2) % fee_heads.len();
        let p_idx = i % plates.len();
        let id = (i + 1) as i32;
        let res = DatabaseResource {
            id: Some(id),
            resource_name: Some(ResourceName::BillResource),
            sangh_branch: Some(sanghs[b_idx].to_string()),
            inner_content: Some(json!({
                "receiptNumber": format!("BR{}-{id}", b_idx + 1),
                "billingType": "MEMBERSHIP",
                "status": "PAID",
                "branch": {
                    "id": (b_idx + 1).to_string(),
                    "name": branches[b_idx],
                    "code": format!("BR{}", b_idx + 1),
                },
                "fiscalYear": "2082/83",
                "vehicleId": format!("V-{}", i % 250),
                "vehicleNumber": plates[p_idx],
                "vehicleType": "Truck",
                "customerName": "Sample Owner",
                "paymentDate": "2082-05-15",
                "billingDate": "2082-05-15",
                "totalAmount": 1500.0,
                "items": [{
                    "feeHeadId": fee_heads[fh_idx],
                    "title": "Annual Membership",
                    "amount": 1500.0
                }]
            })),
            external_content: None,
        };
        idx.upsert_bill(&res, &mut fy_cfg);
    }
    idx
}

#[test]
fn alloc_baseline_core_normalize_and_natural_cmp() {
    let plates = [
        "Province-4-15-23-KHA-5555",
        "BA-01-KHA-1234",
        "lu-548-ga-6236",
        "प्र ३-०१-२३-ख-५५५५",
    ];
    let iters = 1_000usize;
    let (norm_len, norm_stats) = measure_allocs(|| {
        let mut acc = 0usize;
        for i in 0..iters {
            let n = normalize_vehicle_number(plates[i & 3]).expect("normalized plate");
            acc = acc.wrapping_add(n.len());
        }
        acc
    });
    assert!(norm_len > 0);
    print_alloc_line("narayani_core::normalize_vehicle_number", iters, norm_stats);

    let pairs = [
        ("MAIN.2", "MAIN.10"),
        ("ALP-BR1-2", "ALP-BR1-10"),
        ("MAIN.२", "MAIN.10"),
        ("BA-01-KHA-1234", "BA-01-KHA-999"),
    ];
    let (cmp_sum, cmp_stats) = measure_allocs(|| {
        let mut acc = 0i32;
        for i in 0..iters {
            let (a, b) = pairs[i & 3];
            acc = acc.wrapping_add(natural_cmp(a, b) as i32);
        }
        acc
    });
    assert_ne!(cmp_sum, 0);
    print_alloc_line("narayani_core::natural_cmp", iters, cmp_stats);
}

#[test]
fn alloc_baseline_plate_parse_and_canonical() {
    let samples = [
        "Province-4-15-23-KHA-5555",
        "Ga Pra 15-23-KHA-5555",
        "BA-23-KHA-5555",
        "लु-५४८-ग-६२३७",
    ];
    let iters = 1_000usize;
    let (reg_sum, parse_stats) = measure_allocs(|| {
        let mut acc = 0u32;
        for i in 0..iters {
            let parsed = parse_vehicle_number(samples[i & 3]).expect("valid plate");
            acc = acc.wrapping_add(parsed.registration_number);
        }
        acc
    });
    assert!(reg_sum > 0);
    print_alloc_line("narayani_plate::parse_vehicle_number", iters, parse_stats);

    let (canon_len, canon_stats) = measure_allocs(|| {
        let mut acc = 0usize;
        for i in 0..iters {
            let k = canonical_normalized_key(samples[i & 3]).expect("canonical key");
            acc = acc.wrapping_add(k.len());
        }
        acc
    });
    assert!(canon_len > 0);
    print_alloc_line("narayani_plate::canonical_normalized_key", iters, canon_stats);
}

#[test]
fn alloc_baseline_date_conversions() {
    // Warm the shared CompactDateTable outside the measured window.
    assert!(ad_date_str_to_bs_ymd("2024-05-15").is_some());
    assert!(parse_naive_date_converting_bs_to_ad("2081-02-02").is_some());

    let inputs = ["2024-05-15", "2081-02-02", "2082/04/15", "2025-11-30"];
    let iters = 1_000usize;
    let (parsed_ok, bs_to_ad_stats) = measure_allocs(|| {
        let mut count = 0usize;
        for i in 0..iters {
            if parse_naive_date_converting_bs_to_ad(inputs[i & 3]).is_some() {
                count += 1;
            }
        }
        count
    });
    assert_eq!(parsed_ok, iters);
    print_alloc_line(
        "narayani_date::parse_naive_date_converting_bs_to_ad",
        iters,
        bs_to_ad_stats,
    );

    let ad_inputs = ["2024-05-15", "2024-12-31", "2025-04-14", "2025-11-30"];
    let (ad_sum, ad_to_bs_stats) = measure_allocs(|| {
        let mut acc = 0i32;
        for i in 0..iters {
            let (y, m, d) = ad_date_str_to_bs_ymd(ad_inputs[i & 3]).expect("valid bs");
            acc = acc.wrapping_add(y + m as i32 + d as i32);
        }
        acc
    });
    assert!(ad_sum > 0);
    print_alloc_line("narayani_date::ad_date_str_to_bs_ymd", iters, ad_to_bs_stats);
}

#[test]
fn alloc_baseline_auth_jwt_and_password() {
    let token = create_jwt_with_tenant_routes_and_branch(
        "alloc@narayani.local",
        &Roles::Operator,
        Some(7),
        Some("Operator".to_string()),
        Some("main-branch".to_string()),
        Some("main-branch".to_string()),
        None,
        Some("1".to_string()),
    )
    .expect("create jwt");
    // Prime VERIFIED_JWT_CACHE and RSA keys outside measured block.
    let primed = verify_jwt(&token).expect("prime jwt");
    assert_eq!(primed.user_id, Some(7));

    let iters = 200usize;
    let (uid_sum, cached_stats) = measure_allocs(|| {
        let mut acc = 0i32;
        for _ in 0..iters {
            let c = verify_jwt(&token).expect("cached verify_jwt");
            acc = acc.wrapping_add(c.user_id.unwrap_or(0));
        }
        acc
    });
    assert_eq!(uid_sum, 7 * iters as i32);
    print_alloc_line("narayani_auth::verify_jwt(cached)", iters, cached_stats);

    let (roundtrip_ok, rt_stats) = measure_allocs(|| {
        let mut ok = 0usize;
        for _ in 0..10 {
            let tok = create_jwt_with_tenant_routes_and_branch(
                "alloc@narayani.local",
                &Roles::Operator,
                Some(7),
                Some("Operator".to_string()),
                Some("main-branch".to_string()),
                Some("main-branch".to_string()),
                None,
                Some("1".to_string()),
            )
            .expect("sign");
            let c = verify_jwt(&tok).expect("verify");
            if c.user_id == Some(7) {
                ok += 1;
            }
        }
        ok
    });
    assert_eq!(roundtrip_ok, 10);
    print_alloc_line("narayani_auth::jwt_sign_verify_roundtrip", 10, rt_stats);

    let pbkdf2_hash = hash_password_pbkdf2("AllocSecret#1").expect("hash");
    let (verified, pw_stats) = measure_allocs(|| verify_password("AllocSecret#1", &pbkdf2_hash));
    assert!(verified);
    print_alloc_line("narayani_auth::verify_password(pbkdf2)", 1, pw_stats);
}

#[test]
fn alloc_baseline_storage_report_index_intersection() {
    let index = build_sample_report_index(1_000);
    let expected = index
        .candidate_ids_vec(
            Some("main-branch"),
            Some("2082/83"),
            Some("main branch"),
            Some("101"),
            Some("Province-4-15-23-KHA-5555"),
        )
        .expect("candidates");
    assert!(!expected.is_empty());

    let iters = 200usize;
    let (total_hits, idx_stats) = measure_allocs(|| {
        let mut hits = 0usize;
        for _ in 0..iters {
            let ids = index
                .candidate_ids_vec(
                    Some("main-branch"),
                    Some("2082/83"),
                    Some("main branch"),
                    Some("101"),
                    Some("Province-4-15-23-KHA-5555"),
                )
                .expect("candidates");
            hits += ids.len();
        }
        hits
    });
    assert_eq!(total_hits, expected.len() * iters);
    print_alloc_line(
        "narayani_storage::ReportIndex::candidate_ids_vec",
        iters,
        idx_stats,
    );
}

#[test]
fn alloc_baseline_serde_json_dom_vs_typed_struct() {
    let iters = 500usize;
    let (dom_bytes, dom_stats) = measure_allocs(|| {
        let mut total = 0usize;
        for i in 0..iters {
            let val: Value = json!({
                "id": i as i32,
                "receiptNumber": "BR1-1024",
                "status": "PAID",
                "sanghBranch": "main-branch",
                "branchName": "Main Branch",
                "fiscalYear": "2082/83",
                "vehicleNumber": "Province-4-15-23-KHA-5555",
                "vehicleType": "Truck",
                "customerName": "Sample Owner",
                "paymentDate": "2082-05-15",
                "totalAmount": 2500.0,
                "items": [
                    { "feeHeadId": "101", "title": "Annual Membership", "amount": 1500.0 },
                    { "feeHeadId": "102", "title": "Sticker Fee", "amount": 1000.0 }
                ]
            });
            total += serde_json::to_vec(&val).expect("serialize dom").len();
        }
        total
    });

    let (typed_bytes, typed_stats) = measure_allocs(|| {
        let mut total = 0usize;
        for i in 0..iters {
            let dto = TypedReceiptPayload {
                id: i as i32,
                receipt_number: "BR1-1024",
                status: "PAID",
                sangh_branch: "main-branch",
                branch_name: "Main Branch",
                fiscal_year: "2082/83",
                vehicle_number: "Province-4-15-23-KHA-5555",
                vehicle_type: "Truck",
                customer_name: "Sample Owner",
                payment_date: "2082-05-15",
                total_amount: 2500.0,
                items: [
                    TypedReceiptItem {
                        fee_head_id: "101",
                        title: "Annual Membership",
                        amount: 1500.0,
                    },
                    TypedReceiptItem {
                        fee_head_id: "102",
                        title: "Sticker Fee",
                        amount: 1000.0,
                    },
                ],
            };
            total += serde_json::to_vec(&dto).expect("serialize typed").len();
        }
        total
    });

    assert_eq!(dom_bytes, typed_bytes);
    print_alloc_line("serde_json::json!_dom_to_vec", iters, dom_stats);
    print_alloc_line("typed_struct_to_vec", iters, typed_stats);
    // Typed struct serialization must allocate strictly less than DOM Value construction.
    assert!(typed_stats.alloc_count < dom_stats.alloc_count);
    assert!(typed_stats.alloc_bytes < dom_stats.alloc_bytes);
}

#[cfg(feature = "dhat-heap")]
#[test]
fn dhat_heap_profile_hot_paths() {
    let _profiler = dhat::Profiler::builder().testing().build();
    let idx = build_sample_report_index(250);
    let ids = idx
        .candidate_ids_vec(
            Some("main-branch"),
            Some("2082/83"),
            Some("main branch"),
            Some("101"),
            Some("Province-4-15-23-KHA-5555"),
        )
        .expect("candidates");
    assert!(!ids.is_empty());
    let stats = dhat::HeapStats::get();
    println!(
        "[DHAT][baseline] total_blocks={} total_bytes={} max_blocks={} max_bytes={}",
        stats.total_blocks, stats.total_bytes, stats.max_blocks, stats.max_bytes
    );
    assert!(stats.total_blocks > 0);
}

#[test]
fn alloc_fast_core_cow_and_plate_stack() {
    let already_norm = [
        "BA01KHA1234",
        "LU548GA6236",
        "NA06KHA5702",
        "PROVINCE41523KHA5555",
    ];
    let iters = 1_000usize;
    let (cow_len, cow_stats) = measure_allocs(|| {
        let mut acc = 0usize;
        for i in 0..iters {
            let n = normalize_vehicle_number_cow(already_norm[i & 3]).expect("normalized");
            acc = acc.wrapping_add(n.len());
        }
        acc
    });
    assert!(cow_len > 0);
    print_alloc_line("narayani_core::normalize_vehicle_number_cow(clean)", iters, cow_stats);
    assert_eq!(cow_stats.alloc_count, 0, "clean ASCII plate cow must not allocate");

    let samples = [
        "Province-4-15-23-KHA-5555",
        "Ga Pra 15-23-KHA-5555",
        "BA-23-KHA-5555",
        "लु-५४८-ग-६२३७",
    ];
    let (stack_len, stack_stats) = measure_allocs(|| {
        let mut acc = 0usize;
        let mut buf = [0u8; 32];
        for i in 0..iters {
            let k = canonical_normalized_key_stack(samples[i & 3], &mut buf).expect("stack key");
            acc = acc.wrapping_add(k.len());
        }
        acc
    });
    assert!(stack_len > 0);
    print_alloc_line("narayani_plate::canonical_normalized_key_stack", iters, stack_stats);
    assert_eq!(stack_stats.alloc_count, 0, "stack canonical key must not allocate");
}

#[test]
fn alloc_fast_date_stack_and_jwt_arc() {
    let iters = 1_000usize;
    let (ymd_sum, ymd_stats) = measure_allocs(|| {
        let mut acc = 0usize;
        for i in 0..iters {
            let buf = format_ymd_stack(2083, ((i % 12) + 1) as u32, ((i % 28) + 1) as u32);
            acc = acc.wrapping_add(buf.len());
        }
        acc
    });
    assert_eq!(ymd_sum, iters * 10);
    print_alloc_line("narayani_date::format_ymd_stack", iters, ymd_stats);
    assert_eq!(ymd_stats.alloc_count, 0, "format_ymd_stack must not allocate");

    let token = create_jwt_with_tenant_routes_and_branch(
        "alloc-arc@narayani.local",
        &Roles::Operator,
        Some(17),
        Some("Operator".to_string()),
        Some("main-branch".to_string()),
        Some("main-branch".to_string()),
        None,
        Some("1".to_string()),
    )
    .expect("create jwt");
    let _ = verify_jwt_arc(&token).expect("prime jwt arc cache");

    let arc_iters = 500usize;
    let (uid_sum, arc_stats) = measure_allocs(|| {
        let mut acc = 0i32;
        for _ in 0..arc_iters {
            let c = verify_jwt_arc(&token).expect("cached verify_jwt_arc");
            acc = acc.wrapping_add(c.user_id.unwrap_or(0));
        }
        acc
    });
    assert_eq!(uid_sum, 17 * arc_iters as i32);
    print_alloc_line("narayani_auth::verify_jwt_arc(cached)", arc_iters, arc_stats);
    assert_eq!(arc_stats.alloc_count, 0, "verify_jwt_arc cache hit must not allocate");
}

#[test]
fn alloc_fast_storage_slots_perm_index_and_xlsx_export() {
    let index = build_sample_report_index(1_000);
    let iters = 200usize;
    let (slot_hits, slot_stats) = measure_allocs(|| {
        let mut hits = 0usize;
        for _ in 0..iters {
            let slots = index
                .candidate_slots_vec(
                    Some("main-branch"),
                    Some("2082/83"),
                    Some("main branch"),
                    Some("101"),
                    Some("Province-4-15-23-KHA-5555"),
                )
                .expect("slots");
            hits += slots.len();
        }
        hits
    });
    assert!(slot_hits > 0);
    print_alloc_line(
        "narayani_storage::ReportIndex::candidate_slots_vec",
        iters,
        slot_stats,
    );

    let mut role_policies: FxHashMap<(String, String), RolePermissionResource> = FxHashMap::default();
    let admin_pol = default_admin_policy("main-branch", Some(1));
    role_policies.insert(
        ("main-branch".to_string(), "admin".to_string()),
        RolePermissionResource {
            id: Some(1),
            resource_name: ResourceName::PermissionResource,
            inner_content: admin_pol,
            external_content: None,
        },
    );
    let cashier_pol = default_cashier_policy("main-branch", Vec::new(), Some(1));
    role_policies.insert(
        ("main-branch".to_string(), "cashier".to_string()),
        RolePermissionResource {
            id: Some(2),
            resource_name: ResourceName::PermissionResource,
            inner_content: cashier_pol,
            external_content: None,
        },
    );
    let user_overrides: FxHashMap<(String, i32), UserPermissionOverrideResource> = FxHashMap::default();
    let users = vec![DatabaseResource {
        id: Some(42),
        resource_name: Some(ResourceName::UserResource),
        inner_content: Some(json!({
            "id": 42,
            "role": "Cashier",
            "branchId": "1",
            "sanghBranch": "Main Branch"
        })),
        external_content: None,
        sangh_branch: Some("Main Branch".to_string()),
    }];
    let user_dir = UserDirectory::from_resources(users, 1);
    let perm_idx = EffectivePermissionIndex::build(true, 1, &role_policies, &user_overrides, &user_dir);

    let perm_iters = 500usize;
    let (perm_ok, perm_stats) = measure_allocs(|| {
        let mut ok = 0usize;
        for _ in 0..perm_iters {
            if perm_idx
                .resolve_effective_policy("main-branch", Some(42), "Cashier", Some("1"))
                .is_some()
            {
                ok += 1;
            }
        }
        ok
    });
    assert_eq!(perm_ok, perm_iters);
    print_alloc_line(
        "narayani_storage::EffectivePermissionIndex::resolve_effective_policy",
        perm_iters,
        perm_stats,
    );
    assert_eq!(perm_stats.alloc_count, 0, "precomputed user policy lookup must not allocate");

    let rows: Vec<AmdaniExportRow> = (1..=100)
        .map(|sn| AmdaniExportRow {
            sn,
            date: "2083-05-15".to_string(),
            receipt_number: format!("MAIN.{sn}"),
            vehicle_number: format!("NA-01-KHA-{:04}", 1000 + sn),
            current_vehicle_number: format!("NA-01-KHA-{:04}", 1000 + sn),
            final_digits: format!("{}", (1000 + sn) % 10000),
            vehicle_type: "Truck 10 wheeler".to_string(),
            billing_category: "Truck".to_string(),
            tqms_vehicle_type: "Truck 10 wheeler".to_string(),
            owner_operator_display: format!("Owner {sn}"),
            customer_phone: "9841000000".to_string(),
            membership_amount: 1500.0,
            other_amount: 500.0,
            receipt_total: 2000.0,
            payment_method: "Cash".to_string(),
            branch_name: "Main Branch".to_string(),
            user_name: "Cashier 1".to_string(),
            fiscal_year: "2083/84".to_string(),
            note: "ok".to_string(),
        })
        .collect();
    let xlsx_iters = 5usize;
    let (xlsx_bytes, xlsx_stats) = measure_allocs(|| {
        let mut total = 0usize;
        for _ in 0..xlsx_iters {
            let out = export_income(ExportFormat::Xlsx, &rows, 150_000.0, 50_000.0, 200_000.0)
                .expect("xlsx export");
            total += out.bytes.len();
        }
        total
    });
    assert!(xlsx_bytes > 0);
    print_alloc_line(
        "narayani_analytics::export_income(Xlsx,100rows)",
        xlsx_iters,
        xlsx_stats,
    );
}
