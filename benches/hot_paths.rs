use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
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
use std::hint::black_box;
use std::time::Duration;

fn bench_core_normalize(c: &mut Criterion) {
    let mut group = c.benchmark_group("narayani_core");
    let plates = [
        "Province-4-15-23-KHA-5555",
        "BA-01-KHA-1234",
        "lu-548-ga-6236",
        "प्र ३-०१-२३-ख-५५५५",
    ];
    group.bench_function("normalize_vehicle_number", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for p in &plates {
                if let Some(n) = normalize_vehicle_number(black_box(p)) {
                    acc = acc.wrapping_add(n.len());
                }
            }
            black_box(acc)
        });
    });

    let clean_plates = [
        "PROVINCE41523KHA5555",
        "BA01KHA1234",
        "LU548GA6236",
        "NA06KHA5702",
    ];
    group.bench_function("normalize_vehicle_number_cow_clean", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for p in &clean_plates {
                if let Some(n) = normalize_vehicle_number_cow(black_box(p)) {
                    acc = acc.wrapping_add(n.len());
                }
            }
            black_box(acc)
        });
    });

    let pairs = [
        ("MAIN.2", "MAIN.10"),
        ("ALP-BR1-2", "ALP-BR1-10"),
        ("MAIN.२", "MAIN.10"),
        ("BA-01-KHA-1234", "BA-01-KHA-999"),
    ];
    group.bench_function("natural_cmp", |b| {
        b.iter(|| {
            let mut acc = 0i32;
            for (lhs, rhs) in &pairs {
                acc = acc.wrapping_add(natural_cmp(black_box(lhs), black_box(rhs)) as i32);
            }
            black_box(acc)
        });
    });
    group.finish();
}

fn bench_plate(c: &mut Criterion) {
    let mut group = c.benchmark_group("narayani_plate");
    let samples = [
        "Province-4-15-23-KHA-5555",
        "Ga Pra 15-23-KHA-5555",
        "BA-23-KHA-5555",
        "लु-५४८-ग-६२३७",
    ];
    group.bench_function("parse_vehicle_number", |b| {
        b.iter(|| {
            let mut acc = 0u32;
            for s in &samples {
                if let Some(v) = parse_vehicle_number(black_box(s)) {
                    acc = acc.wrapping_add(v.registration_number);
                }
            }
            black_box(acc)
        });
    });

    group.bench_function("canonical_normalized_key", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for s in &samples {
                if let Some(k) = canonical_normalized_key(black_box(s)) {
                    acc = acc.wrapping_add(k.len());
                }
            }
            black_box(acc)
        });
    });

    group.bench_function("canonical_normalized_key_stack", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            let mut buf = [0u8; 32];
            for s in &samples {
                if let Some(k) = canonical_normalized_key_stack(black_box(s), &mut buf) {
                    acc = acc.wrapping_add(k.len());
                }
            }
            black_box(acc)
        });
    });
    group.finish();
}

fn bench_date(c: &mut Criterion) {
    let mut group = c.benchmark_group("narayani_date");
    let bs_or_ad = ["2024-05-15", "2081-02-02", "2082/04/15", "2025-11-30"];
    group.bench_function("parse_naive_date_converting_bs_to_ad", |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for s in &bs_or_ad {
                if parse_naive_date_converting_bs_to_ad(black_box(s)).is_some() {
                    acc += 1;
                }
            }
            black_box(acc)
        });
    });

    let ad_dates = ["2024-05-15", "2024-12-31", "2025-04-14", "2025-11-30"];
    group.bench_function("ad_date_str_to_bs_ymd", |b| {
        b.iter(|| {
            let mut acc = 0i32;
            for s in &ad_dates {
                if let Some((y, m, d)) = ad_date_str_to_bs_ymd(black_box(s)) {
                    acc = acc.wrapping_add(y + m as i32 + d as i32);
                }
            }
            black_box(acc)
        });
    });

    group.bench_function("format_ymd_stack", |b| {
        b.iter(|| {
            let s = format_ymd_stack(black_box(2083), black_box(5), black_box(15));
            black_box(s[9])
        });
    });
    group.finish();
}

fn bench_auth(c: &mut Criterion) {
    let mut group = c.benchmark_group("narayani_auth");
    let token = create_jwt_with_tenant_routes_and_branch(
        "bench@narayani.local",
        &Roles::Operator,
        Some(42),
        Some("Operator".to_string()),
        Some("branch-alpha".to_string()),
        Some("branch-alpha".to_string()),
        None,
        Some("1".to_string()),
    )
    .expect("create jwt for benchmark");
    // Prime VERIFIED_JWT_CACHE for steady-state hit measurement.
    let _ = verify_jwt(&token).expect("prime jwt cache");

    group.bench_function("verify_jwt_cached_hit", |b| {
        b.iter(|| {
            let claims = verify_jwt(black_box(&token)).expect("verify cached jwt");
            black_box(claims.user_id)
        });
    });

    group.bench_function("verify_jwt_arc_cached_hit", |b| {
        b.iter(|| {
            let claims = verify_jwt_arc(black_box(&token)).expect("verify cached jwt arc");
            black_box(claims.user_id)
        });
    });

    group.bench_function("jwt_sign_and_verify_roundtrip", |b| {
        b.iter(|| {
            let fresh = create_jwt_with_tenant_routes_and_branch(
                black_box("bench@narayani.local"),
                &Roles::Operator,
                Some(42),
                Some("Operator".to_string()),
                Some("branch-alpha".to_string()),
                Some("branch-alpha".to_string()),
                None,
                Some("1".to_string()),
            )
            .expect("sign jwt");
            let claims = verify_jwt(black_box(&fresh)).expect("verify fresh jwt");
            black_box(claims.exp)
        });
    });

    group.bench_function("verify_password_legacy_const_time", |b| {
        b.iter(|| {
            black_box(verify_password(
                black_box("BenchSecret#123"),
                black_box("BenchSecret#123"),
            ))
        });
    });
    group.finish();

    let mut pbkdf2_group = c.benchmark_group("narayani_auth_pbkdf2");
    pbkdf2_group.sample_size(10);
    pbkdf2_group.measurement_time(Duration::from_secs(2));
    let pbkdf2_hash = hash_password_pbkdf2("BenchSecret#123").expect("pbkdf2 hash");
    pbkdf2_group.bench_function("verify_password_pbkdf2_100k", |b| {
        b.iter(|| {
            black_box(verify_password(
                black_box("BenchSecret#123"),
                black_box(&pbkdf2_hash),
            ))
        });
    });
    pbkdf2_group.finish();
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

fn bench_storage_report_index(c: &mut Criterion) {
    let mut group = c.benchmark_group("narayani_storage");
    for size in [1_000usize, 5_000usize] {
        let index = build_sample_report_index(size);
        group.bench_with_input(
            BenchmarkId::new("report_index_candidate_ids_vec", size),
            &index,
            |b, idx| {
                b.iter(|| {
                    let ids = idx.candidate_ids_vec(
                        black_box(Some("main-branch")),
                        black_box(Some("2082/83")),
                        black_box(Some("main branch")),
                        black_box(Some("101")),
                        black_box(Some("Province-4-15-23-KHA-5555")),
                    );
                    black_box(ids.map(|v| v.len()))
                });
            },
        );
        group.bench_with_input(
            BenchmarkId::new("report_index_candidate_slots_vec", size),
            &index,
            |b, idx| {
                b.iter(|| {
                    let slots = idx.candidate_slots_vec(
                        black_box(Some("main-branch")),
                        black_box(Some("2082/83")),
                        black_box(Some("main branch")),
                        black_box(Some("101")),
                        black_box(Some("Province-4-15-23-KHA-5555")),
                    );
                    black_box(slots.map(|v| v.len()))
                });
            },
        );
    }

    let mut role_policies: FxHashMap<(String, String), RolePermissionResource> = FxHashMap::default();
    role_policies.insert(
        ("main-branch".to_string(), "admin".to_string()),
        RolePermissionResource {
            id: Some(1),
            resource_name: ResourceName::PermissionResource,
            inner_content: default_admin_policy("main-branch", Some(1)),
            external_content: None,
        },
    );
    role_policies.insert(
        ("main-branch".to_string(), "cashier".to_string()),
        RolePermissionResource {
            id: Some(2),
            resource_name: ResourceName::PermissionResource,
            inner_content: default_cashier_policy("main-branch", Vec::new(), Some(1)),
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
    group.bench_function("effective_permission_index_lookup", |b| {
        b.iter(|| {
            let pol = perm_idx.resolve_effective_policy(
                black_box("main-branch"),
                black_box(Some(42)),
                black_box("Cashier"),
                black_box(Some("1")),
            );
            black_box(pol.map(|p| p.allow.len()))
        });
    });
    group.finish();
}

fn bench_analytics_xlsx_export(c: &mut Criterion) {
    let mut group = c.benchmark_group("narayani_analytics");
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
    group.sample_size(20);
    group.bench_function("export_income_xlsx_100_rows", |b| {
        b.iter(|| {
            let out = export_income(
                ExportFormat::Xlsx,
                black_box(&rows),
                150_000.0,
                50_000.0,
                200_000.0,
            )
            .expect("xlsx export");
            black_box(out.bytes.len())
        });
    });
    group.finish();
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

fn bench_serde_json_vs_typed(c: &mut Criterion) {
    let mut group = c.benchmark_group("serde_serialization");
    group.bench_function("json_macro_dom_to_vec", |b| {
        b.iter(|| {
            let val: Value = json!({
                "id": black_box(1024),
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
            let bytes = serde_json::to_vec(&val).expect("serialize dom");
            black_box(bytes.len())
        });
    });

    group.bench_function("typed_struct_to_vec", |b| {
        b.iter(|| {
            let dto = TypedReceiptPayload {
                id: black_box(1024),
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
            let bytes = serde_json::to_vec(&dto).expect("serialize typed");
            black_box(bytes.len())
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_core_normalize,
    bench_plate,
    bench_date,
    bench_auth,
    bench_storage_report_index,
    bench_analytics_xlsx_export,
    bench_serde_json_vs_typed,
);
criterion_main!(benches);
