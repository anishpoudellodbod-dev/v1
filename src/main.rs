#[cfg(all(feature = "mimalloc-alloc", not(feature = "alloc-metrics")))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "alloc-metrics")]
mod alloc_metrics_impl {
    use std::alloc::{GlobalAlloc, Layout};
    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

    #[repr(align(64))]
    pub(super) struct PaddedU64(pub AtomicU64);

    #[repr(align(64))]
    pub(super) struct PaddedI64(pub AtomicI64);

    pub(super) static ALLOC_COUNT: PaddedU64 = PaddedU64(AtomicU64::new(0));
    pub(super) static ALLOC_BYTES: PaddedU64 = PaddedU64(AtomicU64::new(0));
    pub(super) static LIVE_BYTES: PaddedI64 = PaddedI64(AtomicI64::new(0));

    pub struct TrackingAllocator;

    #[cfg(feature = "mimalloc-alloc")]
    static INNER_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

    #[inline]
    unsafe fn inner_alloc(layout: Layout) -> *mut u8 {
        #[cfg(feature = "mimalloc-alloc")]
        {
            unsafe { INNER_ALLOC.alloc(layout) }
        }
        #[cfg(not(feature = "mimalloc-alloc"))]
        {
            unsafe { std::alloc::System.alloc(layout) }
        }
    }

    #[inline]
    unsafe fn inner_alloc_zeroed(layout: Layout) -> *mut u8 {
        #[cfg(feature = "mimalloc-alloc")]
        {
            unsafe { INNER_ALLOC.alloc_zeroed(layout) }
        }
        #[cfg(not(feature = "mimalloc-alloc"))]
        {
            unsafe { std::alloc::System.alloc_zeroed(layout) }
        }
    }

    #[inline]
    unsafe fn inner_dealloc(ptr: *mut u8, layout: Layout) {
        #[cfg(feature = "mimalloc-alloc")]
        {
            unsafe { INNER_ALLOC.dealloc(ptr, layout) }
        }
        #[cfg(not(feature = "mimalloc-alloc"))]
        {
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
    }

    #[inline]
    unsafe fn inner_realloc(ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        #[cfg(feature = "mimalloc-alloc")]
        {
            unsafe { INNER_ALLOC.realloc(ptr, layout, new_size) }
        }
        #[cfg(not(feature = "mimalloc-alloc"))]
        {
            unsafe { std::alloc::System.realloc(ptr, layout, new_size) }
        }
    }

    unsafe impl GlobalAlloc for TrackingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { inner_alloc(layout) };
            if !ptr.is_null() {
                ALLOC_COUNT.0.fetch_add(1, Ordering::Relaxed);
                ALLOC_BYTES.0.fetch_add(layout.size() as u64, Ordering::Relaxed);
                LIVE_BYTES.0.fetch_add(layout.size() as i64, Ordering::Relaxed);
            }
            ptr
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { inner_alloc_zeroed(layout) };
            if !ptr.is_null() {
                ALLOC_COUNT.0.fetch_add(1, Ordering::Relaxed);
                ALLOC_BYTES.0.fetch_add(layout.size() as u64, Ordering::Relaxed);
                LIVE_BYTES.0.fetch_add(layout.size() as i64, Ordering::Relaxed);
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            LIVE_BYTES.0.fetch_sub(layout.size() as i64, Ordering::Relaxed);
            unsafe { inner_dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let new_ptr = unsafe { inner_realloc(ptr, layout, new_size) };
            if !new_ptr.is_null() {
                ALLOC_COUNT.0.fetch_add(1, Ordering::Relaxed);
                ALLOC_BYTES.0.fetch_add(new_size as u64, Ordering::Relaxed);
                let delta = new_size as i64 - layout.size() as i64;
                LIVE_BYTES.0.fetch_add(delta, Ordering::Relaxed);
            }
            new_ptr
        }
    }

    #[global_allocator]
    static GLOBAL: TrackingAllocator = TrackingAllocator;
}

/// Returns `(alloc_count, alloc_bytes, live_bytes)` when built with `--features alloc-metrics`.
#[inline]
pub fn alloc_metrics_snapshot() -> (u64, u64, i64) {
    #[cfg(feature = "alloc-metrics")]
    {
        use std::sync::atomic::Ordering;
        (
            alloc_metrics_impl::ALLOC_COUNT.0.load(Ordering::Relaxed),
            alloc_metrics_impl::ALLOC_BYTES.0.load(Ordering::Relaxed),
            alloc_metrics_impl::LIVE_BYTES.0.load(Ordering::Relaxed),
        )
    }
    #[cfg(not(feature = "alloc-metrics"))]
    {
        (0, 0, 0)
    }
}

/// Resets `alloc-metrics` counters to zero.
#[inline]
pub fn reset_alloc_metrics() {
    #[cfg(feature = "alloc-metrics")]
    {
        use std::sync::atomic::Ordering;
        alloc_metrics_impl::ALLOC_COUNT.0.store(0, Ordering::Relaxed);
        alloc_metrics_impl::ALLOC_BYTES.0.store(0, Ordering::Relaxed);
        alloc_metrics_impl::LIVE_BYTES.0.store(0, Ordering::Relaxed);
    }
}

use actix_cors::Cors;
use actix_web::{web, App, HttpResponse, HttpServer};
use dotenv::dotenv;
use rustls::ServerConfig;
use rustls_pemfile::{certs, private_key};
use std::env;
use std::fs::File;
use std::io::{self, BufReader};
use std::sync::Arc;
mod db;
mod login;
use crate::db::Database;
use crate::resource::DatabaseResource;
mod actions;
mod auth;
mod cache;
mod middleware;
pub use narayani_core::{resource, roles};
mod tqms_integration;
pub mod billing_actions;
pub mod dashboard_statistics;
pub mod members;
mod api_stream;
pub use narayani_date as date;
pub mod log;
pub mod mock_webhook;
pub mod audit;
pub mod sms;
pub mod access;
pub mod settings;
pub mod permissions;
pub mod reports;
pub mod vehicle_history;
pub mod file_upload;
pub mod http_cache;
pub mod tenant_setup;
pub mod tenant_transfer;
pub mod user_login_index;
pub mod vehicle_reconciliation;
pub mod views;
#[cfg(test)]
mod contract_tests;
#[cfg(test)]
mod perf_routes_tests;
#[cfg(test)]
mod clickup_todo_tests;
pub use narayani_plate as vehicle_number;

#[derive(Clone)]
pub struct ServerData {
    pub db: Arc<Database>,
    pub tqms_client: Arc<tqms_integration::TQMSClient>,
    pub cache: Arc<tokio::sync::RwLock<cache::Cache>>,
}

impl ServerData {
    /// Non-blocking fast path to acquire the unified `Arc<DerivedReadIndexes>` snapshot
    /// (`try_read()` first, `.read().await` fallback only under writer contention).
    #[inline]
    pub async fn derived_snapshot(&self) -> Arc<narayani_storage::DerivedReadIndexes> {
        let guard = match self.cache.try_read() {
            Ok(g) => g,
            Err(_) => self.cache.read().await,
        };
        guard.derived_snapshot()
    }

    /// Unified mutation & cache/index invalidation hub so mutations anywhere in the backend
    /// update `Cache`, `DerivedReadIndexes`, `UserDirectory`, `DB_VEHICLES_CACHE`,
    /// `PDF_TEMPLATE_REGISTRY`, and the async `ReportProjectionWorker` in lockstep.
    pub async fn on_resource_mutated(
        &self,
        resource_name: crate::resource::ResourceName,
        id: i32,
        resource_opt: Option<DatabaseResource>,
        deleted: bool,
    ) {
        let mut deleted_snapshot: Option<DatabaseResource> = None;
        {
            let mut cache = self.cache.write().await;
            if deleted {
                deleted_snapshot = cache.remove(resource_name, id).or(resource_opt.clone());
            } else if let Some(res) = resource_opt.clone() {
                cache.write(resource_name, id, res);
            }
            cache.ensure_reports_fresh();
        }
        self.after_cache_mutated(resource_name, id, resource_opt.as_ref().or(deleted_snapshot.as_ref()), deleted);
    }

    /// Runs downstream invalidations and async projection syncs after `self.cache` was already updated.
    pub fn after_cache_mutated(
        &self,
        resource_name: crate::resource::ResourceName,
        id: i32,
        snapshot: Option<&DatabaseResource>,
        deleted: bool,
    ) {
        match resource_name {
            crate::resource::ResourceName::VehicleResource => {
                crate::dashboard_statistics::invalidate_db_vehicles_cache();
                crate::reports::enqueue_report_projection_sync(
                    Arc::clone(&self.db),
                    Arc::clone(&self.cache),
                    resource_name,
                    id,
                    deleted,
                    deleted.then(|| snapshot.cloned()).flatten(),
                );
            }
            crate::resource::ResourceName::BillResource
            | crate::resource::ResourceName::VehicleHistoryResource => {
                crate::reports::enqueue_report_projection_sync(
                    Arc::clone(&self.db),
                    Arc::clone(&self.cache),
                    resource_name,
                    id,
                    deleted,
                    snapshot.cloned(),
                );
            }
            crate::resource::ResourceName::SettingResource => {
                if deleted {
                    if let Some(branch) = snapshot.and_then(narayani_core::extract_sangh_branch_from_resource) {
                        for tok in narayani_core::split_sangh_branches(&branch) {
                            crate::billing_actions::unregister_branch_pdf_template(&tok);
                        }
                    }
                } else if let Some(inner) = snapshot.and_then(|s| s.inner_content.as_ref()) {
                    if let Ok(Some(tpl)) =
                        crate::billing_actions::parse_branch_pdf_template_from_setting_inner(inner)
                    {
                        let _ = crate::billing_actions::register_branch_pdf_template(tpl);
                    }
                }
            }
            _ => {}
        }
    }
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct RouteDoc {
    method: &'static str,
    path: String,
    auth: &'static str,
    request: serde_json::Value,
    response: serde_json::Value,
}

struct SampleContext {
    vehicle_number: String,
    vehicle_id: i64,
    bill_id: i32,
    fiscal_year: String,
    branch: String,
    user_id: i32,
    file_name: String,
    payment_ref: String,
    fee_head_id: i32,
}

fn first_inner_str(
    samples: &std::collections::HashMap<resource::ResourceName, Vec<DatabaseResource>>,
    resource_name: resource::ResourceName,
    keys: &[&str],
) -> Option<String> {
    let items = samples.get(&resource_name)?;
    for item in items {
        let Some(inner) = item.inner_content.as_ref() else {
            continue;
        };
        for key in keys {
            if let Some(val) = inner.get(*key).and_then(|v| v.as_str()) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    None
}

fn first_inner_i64(
    samples: &std::collections::HashMap<resource::ResourceName, Vec<DatabaseResource>>,
    resource_name: resource::ResourceName,
    keys: &[&str],
) -> Option<i64> {
    let items = samples.get(&resource_name)?;
    for item in items {
        let Some(inner) = item.inner_content.as_ref() else {
            continue;
        };
        for key in keys {
            if let Some(v) = inner.get(*key) {
                if let Some(n) = v.as_i64() {
                    return Some(n);
                }
                if let Some(n) = v.as_str().and_then(|s| s.trim().parse::<i64>().ok()) {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn extract_sample_context(
    samples: &std::collections::HashMap<resource::ResourceName, Vec<DatabaseResource>>,
) -> SampleContext {
    let vehicle_number = first_inner_str(
        samples,
        resource::ResourceName::VehicleResource,
        &["VehicleNumber", "vehicleNumber"],
    )
    .unwrap_or_else(|| "NA-5-KHA-1234".to_string());

    let vehicle_id = first_inner_i64(
        samples,
        resource::ResourceName::VehicleResource,
        &["VehicleId", "vehicleId"],
    )
    .unwrap_or(1);

    let bill_id = samples
        .get(&resource::ResourceName::BillResource)
        .and_then(|v| v.first())
        .and_then(|r| r.id)
        .unwrap_or(1);

    let fiscal_year = samples
        .get(&resource::ResourceName::SettingResource)
        .and_then(|rows| {
            let refs: Vec<&resource::DatabaseResource> = rows.iter().collect();
            narayani_settings::extract_active_fiscal_year_from_resources(refs).map(|(_, full)| full)
        })
        .or_else(|| {
            first_inner_str(
                samples,
                resource::ResourceName::BillResource,
                &["fiscalYear"],
            )
        })
        .or_else(|| {
            first_inner_str(
                samples,
                resource::ResourceName::SettingResource,
                &["activeFiscalYear", "fiscalYear"],
            )
        })
        .unwrap_or_else(|| narayani_date::DEFAULT_FISCAL_YEAR_FULL.to_string());

    let branch = first_inner_str(
        samples,
        resource::ResourceName::BranchResource,
        &["name", "branchName"],
    )
    .or_else(|| {
        first_inner_str(
            samples,
            resource::ResourceName::VehicleResource,
            &["SanghBranch", "sanghBranch"],
        )
    })
    .unwrap_or_else(|| "Loadboard sthaniya".to_string());

    let user_id = samples
        .get(&resource::ResourceName::UserResource)
        .and_then(|v| v.first())
        .and_then(|r| r.id)
        .unwrap_or(1);

    let file_name = first_inner_str(
        samples,
        resource::ResourceName::FileResource,
        &["storedName", "originalName"],
    )
    .unwrap_or_else(|| "sample-receipt.png".to_string());

    let payment_ref = first_inner_str(
        samples,
        resource::ResourceName::BillResource,
        &["lodbodPaymentReferenceId", "receiptNumber"],
    )
    .unwrap_or_else(|| "LODBOD-REF-001".to_string());

    let fee_head_id = samples
        .get(&resource::ResourceName::BillingRuleResource)
        .and_then(|v| v.first())
        .and_then(|r| r.id)
        .unwrap_or(1);

    SampleContext {
        vehicle_number,
        vehicle_id,
        bill_id,
        fiscal_year,
        branch,
        user_id,
        file_name,
        payment_ref,
        fee_head_id,
    }
}

fn push_route(
    routes: &mut Vec<RouteDoc>,
    method: &'static str,
    path: impl Into<String>,
    auth: &'static str,
    request: serde_json::Value,
    response: serde_json::Value,
) {
    routes.push(RouteDoc {
        method,
        path: path.into(),
        auth,
        request,
        response,
    });
}

fn sample_values(
    samples: &std::collections::HashMap<resource::ResourceName, Vec<DatabaseResource>>,
    resource_name: resource::ResourceName,
) -> serde_json::Value {
    samples
        .get(&resource_name)
        .map(|items| serde_json::to_value(items).unwrap_or_else(|_| serde_json::json!([])))
        .unwrap_or_else(|| serde_json::json!([]))
}

fn first_sample_inner(
    samples: &std::collections::HashMap<resource::ResourceName, Vec<DatabaseResource>>,
    resource_name: resource::ResourceName,
    fallback: serde_json::Value,
) -> serde_json::Value {
    samples
        .get(&resource_name)
        .and_then(|items| items.first())
        .and_then(|r| r.inner_content.clone())
        .unwrap_or(fallback)
}

pub async fn server_routes(s_data: web::Data<Arc<ServerData>>) -> HttpResponse {
    use resource::ResourceName::*;

    let resource_list = s_data.db.resource_name.clone();

    // Do NOT query or leak database rows on the unauthenticated `GET /` catalog.
    let samples_map = std::collections::HashMap::new();

    let ctx = extract_sample_context(&samples_map);
    let sample_vehicle = sample_values(&samples_map, VehicleResource);
    let sample_bill = sample_values(&samples_map, BillResource);
    let sample_member = sample_values(&samples_map, MemberResource);
    let sample_setting = sample_values(&samples_map, SettingResource);
    let sample_rule = sample_values(&samples_map, BillingRuleResource);
    let sample_perm = sample_values(&samples_map, PermissionResource);
    let sample_logs = sample_values(&samples_map, ActionLogsResource);
    let sample_audit = sample_values(&samples_map, AuditTrailResource);
    let sample_history = sample_values(&samples_map, VehicleHistoryResource);
    let sample_file = sample_values(&samples_map, FileResource);

    let mut routes = Vec::new();

    // Root & Auth
    push_route(
        &mut routes,
        "GET",
        "/",
        "Public",
        serde_json::json!({}),
        serde_json::json!({
            "totalRoutes": "<number>",
            "routes": [{ "method": "GET", "path": "/", "auth": "Public", "request": {}, "response": {} }]
        }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/auth/login",
        "Public",
        serde_json::json!({ "body": { "email": "admin@narayanisangh.com", "password": "<password>" } }),
        serde_json::json!({ "token": "<jwt>", "user": sample_values(&samples_map, UserResource) }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/auth/logout",
        "Bearer JWT",
        serde_json::json!({ "headers": { "Authorization": "Bearer <token>" } }),
        serde_json::json!({ "success": true, "message": "Logged out successfully" }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/auth/forgot-password",
        "Public",
        serde_json::json!({ "body": { "email": "user@example.com" } }),
        serde_json::json!({ "success": true, "message": "...", "tokenRequired": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/auth/reset-password",
        "Public",
        serde_json::json!({ "body": { "email": "user@example.com", "token": "<token>", "newPassword": "<password>" } }),
        serde_json::json!({ "success": true, "message": "Password reset successfully" }),
    );

    // Dashboard & Members
    push_route(
        &mut routes,
        "GET",
        "/api/v1/dashboard/statistics",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({
            "fiscalYear": ctx.fiscal_year,
            "sampleBillsCounted": sample_bill,
            "summary": { "totalCollection": 0, "totalReceipts": 0, "activeMembers": 0 }
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/dashboard/statistics/{fiscal_year}",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "pathParams": { "fiscal_year": ctx.fiscal_year } }),
        serde_json::json!({ "fiscalYear": ctx.fiscal_year, "sampleBills": sample_bill }),
    );

    let member_suffixes = [
        "",
        "/{fiscal_year}",
        "/total_users",
        "/total_users/{fiscal_year}",
        "/total",
        "/total/{fiscal_year}",
        "/total_active_users",
        "/total_active_users/{fiscal_year}",
        "/active",
        "/active/{fiscal_year}",
        "/new_users",
        "/new_users/{fiscal_year}",
        "/new",
        "/new/{fiscal_year}",
        "/displaced_users",
        "/displaced_users/{fiscal_year}",
        "/displaced",
        "/displaced/{fiscal_year}",
        "/inactive_year",
        "/inactive_year/{fiscal_year}",
        "/total_inactive_users",
        "/total_inactive_users/{fiscal_year}",
        "/inactive",
        "/inactive/{fiscal_year}",
    ];
    for prefix in ["/api/v1/dashboard/members", "/api/v1/members"] {
        for suffix in member_suffixes {
            let path = format!("{prefix}{suffix}");
            let req = if suffix.contains("{fiscal_year}") {
                serde_json::json!({ "pathParams": { "fiscal_year": ctx.fiscal_year } })
            } else {
                serde_json::json!({})
            };
            push_route(
                &mut routes,
                "GET",
                path,
                "Bearer JWT (User|Admin|Operator|SuperAdmin)",
                req,
                serde_json::json!({
                    "fiscalYear": ctx.fiscal_year,
                    "sampleMembers": sample_member,
                    "sampleVehicles": sample_vehicle
                }),
            );
        }
    }

    // TQMS Integrations
    push_route(
        &mut routes,
        "POST",
        "/api/v1/tqms/search",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({
            "body": {
                "page": 1,
                "pageSize": 20,
                "vehicleNumber": ctx.vehicle_number,
                "sanghBranch": ctx.branch
            }
        }),
        serde_json::json!({
            "Code": 200,
            "Data": { "cache_results": sample_vehicle, "tqms_results": [] }
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/tqms/validate/{vehicle_number}",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "pathParams": { "vehicle_number": ctx.vehicle_number } }),
        serde_json::json!({ "Code": 200, "valid": true, "vehicleNumber": ctx.vehicle_number }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/tqms/vehicle_details/{vehicle_number}",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "pathParams": { "vehicle_number": ctx.vehicle_number } }),
        serde_json::json!({ "Code": 200, "Data": sample_vehicle }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/tqms/vehicle_documents/{vehicle_number}",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "pathParams": { "vehicle_number": ctx.vehicle_number } }),
        serde_json::json!({ "Code": 200, "Message": "Success", "Data": [] }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/tqms/vehicles/batch-compliance",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "body": { "vehicleNumbers": [ctx.vehicle_number], "documentType": "insurance" } }),
        serde_json::json!({ "documentType": "insurance", "count": 1, "items": {} }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/tqms/sync",
        "Bearer JWT (Admin|SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({ "stream": "SSE / NDJSON sync summary", "sampleVehicles": sample_vehicle }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/tqms/sync/{concurency}",
        "Bearer JWT (Admin|SuperAdmin)",
        serde_json::json!({ "pathParams": { "concurency": 8 } }),
        serde_json::json!({ "stream": "SSE / NDJSON sync summary", "sampleVehicles": sample_vehicle }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/tqms/stream_sync/{batch_size}/{concurrency}",
        "Bearer JWT (Admin|SuperAdmin)",
        serde_json::json!({ "pathParams": { "batch_size": 100, "concurrency": 8 } }),
        serde_json::json!({ "stream": "SSE / NDJSON batch progress", "sampleVehicles": sample_vehicle }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/read_all/VehicleTypes",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        sample_values(&samples_map, VehicleCategoryResource),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/get_vehicles_tqms",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "vehicles": sample_vehicle }),
    );

    // Lodbod Integration
    push_route(
        &mut routes,
        "POST",
        "/api/integrations/lodbod/v1/vehicles/billing-details",
        "Bearer LODBOD_SERVICE_TOKEN or Admin/Operator JWT",
        serde_json::json!({
            "body": {
                "vehicles": [{
                    "vehicleId": ctx.vehicle_id,
                    "vehicleNumber": ctx.vehicle_number,
                    "sthaniyaBranch": ctx.branch
                }]
            }
        }),
        serde_json::json!({
            "success": true,
            "vehicle": sample_vehicle,
            "feeHeads": sample_rule
        }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/integrations/lodbod/v1/payments/vehicle-receipts",
        "Bearer LODBOD_SERVICE_TOKEN or Admin/Operator JWT",
        serde_json::json!({
            "body": {
                "lodbodPaymentReferenceId": ctx.payment_ref,
                "paymentMethod": "esewa",
                "transactionId": "ESEWA-11021",
                "paymentVerifiedBy": "LODBOD",
                "paymentVerifiedAt": "2026-10-28T11:30:00+05:45",
                "vehicleId": ctx.vehicle_id,
                "sthaniyaBranch": ctx.branch,
                "vehicleNumber": ctx.vehicle_number,
                "paidAmount": "2000.00",
                "currency": "NPR",
                "selectedFees": [{
                    "feeId": "FEE-01",
                    "feeTitle": "Sadahitkosh Sulka",
                    "fiscalYear": ctx.fiscal_year,
                    "billingPeriodType": "MONTH",
                    "periods": [{ "periodId": "2083-07", "amount": "2000.00" }]
                }]
            }
        }),
        serde_json::json!({
            "stream": "text/event-stream (SSE)",
            "events": [
                { "event": "generating_receipt", "receiptStatus": "GENERATING_RECEIPT" },
                { "event": "receipt_generated", "receiptStatus": "GENERATED", "receiptUrl": "/files/receipt-ONL-000001.pdf", "sampleBill": sample_bill }
            ]
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/integrations/lodbod/v1/payments/{lodbodPaymentReferenceId}/vehicle-receipts",
        "Bearer LODBOD_SERVICE_TOKEN or Admin/Operator JWT",
        serde_json::json!({ "pathParams": { "lodbodPaymentReferenceId": ctx.payment_ref } }),
        serde_json::json!({ "success": true, "receipts": sample_bill }),
    );
    push_route(
        &mut routes,
        "POST",
        "/_webhooks/lodbod/billing/payment-updates",
        "Bearer DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN",
        serde_json::json!({
            "body": {
                "eventId": "EVT-1001",
                "eventType": "BILLING_PAYMENT_RECORDED",
                "sthaniyaBranch": ctx.branch,
                "vehicleId": ctx.vehicle_id,
                "vehicleNumber": ctx.vehicle_number,
                "billingId": format!("BILL-{}", ctx.bill_id),
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": ctx.fiscal_year,
                "billingPeriod": "2083-04",
                "amount": "2000.00",
                "currency": "NPR",
                "paymentStatus": "PAID",
                "paymentMethod": "CASH",
                "paymentDate": "2026-10-28",
                "receiptNumber": "MAIN.215"
            }
        }),
        serde_json::json!({ "success": true, "received": true, "eventId": "EVT-1001", "totalReceived": 1 }),
    );
    push_route(
        &mut routes,
        "GET",
        "/_webhooks/lodbod/billing/payment-updates/events",
        "None (mock webhook inspector)",
        serde_json::json!({}),
        serde_json::json!({ "success": true, "count": 0, "events": [] }),
    );
    push_route(
        &mut routes,
        "DELETE",
        "/_webhooks/lodbod/billing/payment-updates/events",
        "None (mock webhook inspector)",
        serde_json::json!({}),
        serde_json::json!({ "success": true, "cleared": 0 }),
    );

    // Bills
    push_route(
        &mut routes,
        "POST",
        "/api/v1/bills/create",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({
            "body": first_sample_inner(&samples_map, BillResource, serde_json::json!({
                "vehicleNumber": ctx.vehicle_number,
                "fiscalYear": ctx.fiscal_year,
                "total": 500
            }))
        }),
        serde_json::json!({ "success": true, "id": ctx.bill_id, "bill": sample_bill }),
    );
    push_route(
        &mut routes,
        "PUT",
        "/api/v1/bills/modify/{id}",
        "Bearer JWT (Admin|Operator)",
        serde_json::json!({
            "pathParams": { "id": ctx.bill_id },
            "body": first_sample_inner(&samples_map, BillResource, serde_json::json!({ "total": 500 }))
        }),
        serde_json::json!({ "success": true, "id": ctx.bill_id, "bill": sample_bill }),
    );
    push_route(
        &mut routes,
        "PUT",
        "/api/v1/bills/repair/{id}",
        "Bearer JWT (Admin|Operator|SuperAdmin)",
        serde_json::json!({
            "pathParams": { "id": ctx.bill_id },
            "body": {
                "paymentMethod": "eSewa",
                "billingDate": "2026-12-13",
                "periodEnd": "2027-02-10",
                "items": [{ "title": "Updated Fee", "amount": 2000 }]
            }
        }),
        serde_json::json!({
            "success": true,
            "billId": ctx.bill_id,
            "archivedBillId": 1,
            "changedFields": ["paymentMethod", "billingDate", "periodEnd", "items"],
            "bill": sample_bill,
            "archivedBill": sample_bill
        }),
    );
    push_route(
        &mut routes,
        "DELETE",
        "/api/v1/bills/delete/{id}",
        "Bearer JWT (Admin)",
        serde_json::json!({ "pathParams": { "id": ctx.bill_id } }),
        serde_json::json!({ "success": true, "deletedId": ctx.bill_id }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/bills/rollback/{id}",
        "Bearer JWT (Admin)",
        serde_json::json!({ "pathParams": { "id": ctx.bill_id } }),
        serde_json::json!({ "success": true, "rolledBackId": ctx.bill_id }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/bills/logs",
        "Bearer JWT (Admin)",
        serde_json::json!({}),
        sample_logs.clone(),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/bills/logs/{bill_id}",
        "Bearer JWT (Admin)",
        serde_json::json!({ "pathParams": { "bill_id": ctx.bill_id } }),
        sample_logs.clone(),
    );

    // SMS
    push_route(
        &mut routes,
        "GET",
        "/api/v1/sms/templates",
        "Bearer JWT",
        serde_json::json!({}),
        serde_json::json!({ "templates": [], "settingsSample": sample_setting }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/sms/templates/{template_id}",
        "Bearer JWT",
        serde_json::json!({ "pathParams": { "template_id": "payment_receipt" } }),
        serde_json::json!({ "id": "payment_receipt", "template": "..." }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/sms/preview",
        "Bearer JWT",
        serde_json::json!({ "body": { "templateId": "payment_receipt", "vehicleNumber": ctx.vehicle_number } }),
        serde_json::json!({ "message": "Preview text" }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/sms/send",
        "Bearer JWT",
        serde_json::json!({ "body": { "templateId": "payment_receipt", "to": "9800000000" } }),
        serde_json::json!({ "success": true, "queued": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/sms/send-raw",
        "Bearer JWT",
        serde_json::json!({ "body": { "to": "9800000000", "message": "Hello" } }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/sms/send-bulk",
        "Bearer JWT",
        serde_json::json!({
            "body": {
                "vehicleIds": ["34482", "34483"],
                "msg": "Important notice from Sangh"
            }
        }),
        serde_json::json!({
            "success": true,
            "mode": "raw",
            "provider": "samayasms",
            "requestedCount": 2,
            "sentCount": 2,
            "failedCount": 0,
            "skippedCount": 0,
            "shootIds": ["12345"],
            "results": []
        }),
    );

    // Access & Permissions
    push_route(
        &mut routes,
        "GET",
        "/api/v1/access/me",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({ "permissions": sample_perm }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/access/branches",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({
            "success": true,
            "isSuperAdmin": false,
            "allBranches": false,
            "canSelectAllBranches": false,
            "sthaniyaBranches": [ctx.branch],
            "activeFilterBranch": null
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/access/user/{user_id}",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "pathParams": { "user_id": ctx.user_id } }),
        serde_json::json!({ "userId": ctx.user_id, "permissions": sample_perm }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/access/user/{user_id}/branches",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "pathParams": { "user_id": ctx.user_id } }),
        serde_json::json!({
            "success": true,
            "userId": ctx.user_id,
            "allBranches": false,
            "sthaniyaBranches": [ctx.branch],
            "sanghBranch": ctx.branch
        }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/access/user/{user_id}/branches",
        "Bearer JWT (Admin|SuperAdmin; allBranches SuperAdmin-only)",
        serde_json::json!({
            "pathParams": { "user_id": ctx.user_id },
            "body": {
                "sthaniyaBranches": [ctx.branch, "One Truck Sthaniya"],
                "allBranches": false,
                "mode": "add"
            }
        }),
        serde_json::json!({
            "success": true,
            "userId": ctx.user_id,
            "allBranches": false,
            "sthaniyaBranches": [ctx.branch, "One Truck Sthaniya"],
            "validPermissionResources": [sample_perm]
        }),
    );
    push_route(
        &mut routes,
        "PUT",
        "/api/v1/access/user/{user_id}/branches",
        "Bearer JWT (Admin|SuperAdmin; allBranches SuperAdmin-only)",
        serde_json::json!({
            "pathParams": { "user_id": ctx.user_id },
            "body": {
                "sthaniyaBranches": [ctx.branch, "One Truck Sthaniya"],
                "allBranches": false,
                "mode": "replace"
            }
        }),
        serde_json::json!({
            "success": true,
            "userId": ctx.user_id,
            "allBranches": false,
            "sthaniyaBranches": [ctx.branch, "One Truck Sthaniya"],
            "validPermissionResources": [sample_perm]
        }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/access/permission",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": first_sample_inner(&samples_map, PermissionResource, serde_json::json!({ "userId": ctx.user_id })) }),
        serde_json::json!({ "success": true, "permission": sample_perm }),
    );
    push_route(
        &mut routes,
        "PUT",
        "/api/v1/access/user/{user_id}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({
            "pathParams": { "user_id": ctx.user_id },
            "body": { "allowed": [] }
        }),
        serde_json::json!({ "success": true, "userId": ctx.user_id }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/permissions/catalog",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "schemaVersion": "1.0", "resources": narayani_auth::action_catalog() }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/permissions/me",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "policy": sample_perm }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/permissions",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        sample_perm.clone(),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/permissions",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": first_sample_inner(&samples_map, PermissionResource, serde_json::json!({ "role": "Cashier" })) }),
        serde_json::json!({ "success": true, "policies": sample_perm }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/permissions/{tenant_id}/{role}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "tenant_id": "loadboard-sthaniya", "role": "Admin" } }),
        serde_json::json!({ "policy": sample_perm }),
    );
    push_route(
        &mut routes,
        "PUT",
        "/api/v1/permissions/{id}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "id": 1 }, "body": { "status": "ACTIVE" } }),
        serde_json::json!({ "success": true, "policy": sample_perm }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/permissions/check",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": { "resource": "BillResource", "action": "READ" } }),
        serde_json::json!({ "allowed": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/permissions/seed-defaults",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": { "tenantId": ctx.branch } }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/permissions/repair",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "success": true }),
    );

    // Logs & Audit
    push_route(
        &mut routes,
        "GET",
        "/api/v1/logs/actions",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({ "query": { "limit": 50 } }),
        sample_logs.clone(),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/logs/actions/{resource_name}",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({ "pathParams": { "resource_name": "BillResource" } }),
        sample_logs,
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/audit",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({ "query": { "limit": 50 } }),
        sample_audit.clone(),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/audit/entity/{resource_name}/{resource_id}",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({ "pathParams": { "resource_name": "BillResource", "resource_id": ctx.bill_id } }),
        sample_audit.clone(),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/audit/summary",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({ "totalEntries": 0, "sampleEntries": sample_audit }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/bootstrap",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "tenantId": "<optional>" } }),
        serde_json::json!({
            "user": { "id": ctx.user_id, "role": "Admin", "tenantId": ctx.branch },
            "permissions": sample_perm,
            "access": { "sthaniyaBranches": [ctx.branch], "allBranches": false },
            "branches": [],
            "fiscalYears": { "current": ctx.fiscal_year, "selectable": [ctx.fiscal_year] },
            "settingsResolved": sample_setting
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/dashboard/overview",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "fiscalYear": ctx.fiscal_year, "branch": ctx.branch } }),
        serde_json::json!({
            "fiscalYear": ctx.fiscal_year,
            "kpis": { "totalMembers": 0, "activeMembers": 0, "totalCollectionAmount": 0.0, "totalReceiptsCount": 0 },
            "incomeTrend": [],
            "paymentMethods": [],
            "feeHeadSummary": [],
            "vehicleBreakdown": [],
            "recentBillings": []
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/bills/list",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "page": 1, "pageSize": 10, "fiscalYear": ctx.fiscal_year, "includeFilterOptions": true } }),
        serde_json::json!({ "total": 0, "page": 1, "pageSize": 10, "totalPages": 0, "filterOptions": {}, "rows": [] }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/bills/by-vehicle",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "vehicleNumber": ctx.vehicle_number, "vehicleId": 35867, "limit": 50 } }),
        serde_json::json!({ "items": [], "total": 0, "matchedBy": { "vehicleNumbers": [ctx.vehicle_number], "vehicleIds": ["35867"] } }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/billing-rules/active",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "fiscalYear": ctx.fiscal_year } }),
        serde_json::json!({ "fiscalYear": ctx.fiscal_year, "total": 0, "items": [] }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/members/counts",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "fiscalYear": ctx.fiscal_year } }),
        serde_json::json!({ "fiscalYear": ctx.fiscal_year, "counts": { "total": 0, "active": 0, "new": 0, "inactive": 0, "displaced": 0, "blacklisted": 0, "nonMemberBlacklisted": 0, "allBlacklisted": 0 } }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/members/list",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "tab": "all", "fiscalYear": ctx.fiscal_year, "page": 1, "pageSize": 20 } }),
        serde_json::json!({ "total": 0, "page": 1, "pageSize": 20, "totalPages": 0, "rows": [] }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/vehicles/list",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "page": 1, "pageSize": 25, "fields": "compact" } }),
        serde_json::json!({ "total": 0, "page": 1, "pageSize": 25, "totalPages": 0, "rows": [] }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/vehicles/owners",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "page": 1, "pageSize": 25 } }),
        serde_json::json!({ "totalOwners": 0, "totalVehicles": 0, "page": 1, "pageSize": 25, "totalPages": 0, "rows": [] }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/vehicles/compliance/arrears",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "query": { "view": "membership", "page": 1, "pageSize": 25 } }),
        serde_json::json!({ "view": "membership", "total": 0, "page": 1, "pageSize": 25, "totalPages": 0, "rows": [] }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/vehicles/reconcile/evaluate",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "tqmsVehicle": {}, "vehicleUid": "" }),
        serde_json::json!({ "status": "MATCHED", "diffs": [] }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/vehicles/reconcile/commit",
        "Bearer JWT + Idempotency-Key",
        serde_json::json!({ "decision": "UPDATE_TQMS", "expectedVersion": 1, "tqmsVehicle": {} }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/vehicles/identity/link",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "existingVehicleResourceId": "1", "tqmsVehicle": {} }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/vehicles/identity/mark-distinct",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "sourceVehicleResourceId": "1", "targetPlate": "" }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "PATCH",
        "/api/v1/vehicles/{id}/sms-phone",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "smsPhone": "9800000000", "expectedVersion": 1 }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "PATCH",
        "/api/v1/vehicles/{id}/tags",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "tags": ["swoyam"], "expectedVersion": 1 }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "PATCH",
        "/api/v1/vehicles/{id}/displacement",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "isDisplaced": true, "reason": "Transferred out", "expectedVersion": 1 }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "PATCH",
        "/api/v1/vehicles/{id}/blacklist",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "isBlacklisted": true, "reason": "Default", "expectedVersion": 1 }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "PATCH",
        "/api/v1/vehicles/{id}/attachments",
        "Bearer JWT (User|Admin|Operator|SuperAdmin)",
        serde_json::json!({ "kind": "bluebook", "files": [], "expectedVersion": 1 }),
        serde_json::json!({ "success": true }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/platform/overview",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({ "tenantBranches": { "totalTenants": 0, "tenants": [] }, "users": {}, "integrations": {}, "activity": {} }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/platform/tenants/logo",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({
            "contentType": "multipart/form-data (or raw image/* with ?sanghBranch=...)",
            "fields": {
                "sanghBranch": ctx.branch,
                "file": "<PNG/JPEG/GIF/WEBP binary>"
            }
        }),
        serde_json::json!({
            "success": true,
            "sanghBranch": ctx.branch,
            "logoUrl": "/files/1734840000000-1-logo.png",
            "relativeUrl": "/files/1734840000000-1-logo.png",
            "storedName": "1734840000000-1-logo.png",
            "contentType": "image/png",
            "sizeBytes": 1234,
            "settingId": 1,
            "pdfTemplateSynced": false
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/platform/tenants/export?tenant={sanghBranch}&includeLogs=false&includeFiles=true&pretty=false",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({
            "schemaVersion": 1,
            "exportedAt": "2027-01-01T00:00:00Z",
            "tenant": { "name": ctx.branch, "slug": "tenant-slug", "sanghCode": "SC" },
            "summary": { "resourceCounts": {}, "auxiliaryCounts": {}, "totalResources": 0, "totalAuxiliary": 0, "includeLogs": false, "includeFiles": true },
            "resources": {},
            "auxiliary": { "memberNumberAssignments": [], "memberNumberSequences": [], "billReceiptSequences": [], "vehicleDistinctLinks": [] }
        }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/platform/tenants/import?dryRun=false",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({
            "dryRun": false,
            "targetTenantName": null,
            "targetSanghCode": null,
            "allowExistingTenantMerge": false,
            "bundle": { "schemaVersion": 1, "tenant": { "name": ctx.branch, "slug": "tenant-slug", "sanghCode": "SC" }, "resources": {}, "auxiliary": {} }
        }),
        serde_json::json!({
            "success": true,
            "dryRun": false,
            "tenant": ctx.branch,
            "tenantSlug": "tenant-slug",
            "insertedCounts": {},
            "auxiliaryCounts": {},
            "totalInserted": 0,
            "idMaps": {},
            "warnings": []
        }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/migrations/run",
        "Bearer JWT (SuperAdmin)",
        serde_json::json!({}),
        serde_json::json!({
            "success": true,
            "migrations": {
                "sthaniyaBranch": { "resource": "BillingRuleResource", "updated": 0, "skipped": 0, "failed": 0 },
                "fiscalYearIdToFiscalYear": {
                    "billingRules": { "updated": 0, "skipped": 0, "failed": 0 },
                    "bills": { "updated": 0, "skipped": 0, "failed": 0 }
                }
            },
            "cacheRefreshed": false
        }),
    );

    // Settings
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/resolved",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "settings": sample_setting }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/settings/billing/calculate-vat",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": { "amount": 1000, "billingEntityId": 1 } }),
        serde_json::json!({ "baseAmount": 1000, "vatAmount": 130, "totalAmount": 1130 }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/billing/arrears/{vehicle}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "vehicle": ctx.vehicle_number } }),
        serde_json::json!({ "vehicle": ctx.vehicle_number, "arrears": [] }),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/settings/billing/linked-fees/evaluate",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": { "vehicle": ctx.vehicle_number, "feeHeadIds": [ctx.fee_head_id] } }),
        serde_json::json!({ "evaluated": sample_rule }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/receipts/cancellation-check/{bill_id}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "bill_id": ctx.bill_id } }),
        serde_json::json!({ "billId": ctx.bill_id, "canCancel": true }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/insurance/eligibility/{vehicle}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "vehicle": ctx.vehicle_number } }),
        serde_json::json!({ "vehicle": ctx.vehicle_number, "eligible": true }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/fiscal-year/selector",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "activeFiscalYear": ctx.fiscal_year, "available": [ctx.fiscal_year] }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/fiscal-year/access/{fiscal_year}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "fiscal_year": ctx.fiscal_year } }),
        serde_json::json!({ "fiscalYear": ctx.fiscal_year, "access": "READ_WRITE" }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/settings/vehicle-management/displaced-tagging",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({ "enabled": true, "settings": sample_setting }),
    );

    // Reports
    push_route(
        &mut routes,
        "GET",
        "/api/v1/reports/filter-options",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        serde_json::json!({
            "fiscalYears": [ctx.fiscal_year],
            "branches": [ctx.branch],
            "feeHeads": sample_rule
        }),
    );
    for (path, desc) in [
        ("/api/v1/reports/income", "Paginated income report"),
        ("/api/v1/reports/income/export", "CSV/XLSX export of income report"),
        ("/api/v1/reports/fee-head-wise", "Paginated fee-head-wise breakdown"),
        ("/api/v1/reports/fee-head-wise/export", "CSV/XLSX export of fee-head-wise breakdown"),
        ("/api/v1/reports/vehicle-category", "Paginated vehicle-category breakdown"),
        ("/api/v1/reports/vehicle-category/export", "CSV/XLSX export of vehicle-category breakdown"),
    ] {
        push_route(
            &mut routes,
            "GET",
            path,
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "query": { "fiscalYear": ctx.fiscal_year, "branch": ctx.branch } }),
            serde_json::json!({ "description": desc, "sampleBills": sample_bill }),
        );
    }
    for method in ["POST", "GET"] {
        push_route(
            &mut routes,
            method,
            "/api/v1/reports/mahasang",
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "fiscalYear": ctx.fiscal_year, "branch": ctx.branch }),
            serde_json::json!({ "rows": [], "sampleBills": sample_bill }),
        );
    }
    push_route(
        &mut routes,
        "POST",
        "/api/v1/reports/mahasang/export",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": { "fiscalYear": ctx.fiscal_year, "format": "xlsx" } }),
        serde_json::json!({ "contentType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/reports/member-transactions/search",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "query": { "q": ctx.vehicle_number } }),
        serde_json::json!({ "matches": sample_vehicle }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/reports/member-transactions/{vehicle_key}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "vehicle_key": ctx.vehicle_number } }),
        serde_json::json!({ "vehicle": sample_vehicle, "transactions": sample_bill }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/reports/member-transactions/{vehicle_key}/export",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "vehicle_key": ctx.vehicle_number }, "query": { "format": "csv" } }),
        serde_json::json!({ "contentType": "text/csv; charset=utf-8" }),
    );

    // Vehicle History
    push_route(
        &mut routes,
        "GET",
        "/api/v1/vehicles/history",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({}),
        sample_history.clone(),
    );
    push_route(
        &mut routes,
        "POST",
        "/api/v1/vehicles/history/record",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "body": { "vehicleNumber": ctx.vehicle_number, "event": "VEHICLE_NUMBER_CHANGE" } }),
        serde_json::json!({ "success": true, "history": sample_history }),
    );
    push_route(
        &mut routes,
        "GET",
        "/api/v1/vehicles/history/{identifier}",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "pathParams": { "identifier": ctx.vehicle_number } }),
        serde_json::json!({ "identifier": ctx.vehicle_number, "history": sample_history }),
    );

    // File Upload & Public File Display
    push_route(
        &mut routes,
        "POST",
        "/api/v1/files/upload",
        "Bearer JWT (User|Admin|Operator)",
        serde_json::json!({ "contentType": "multipart/form-data (field: file) or raw binary + X-File-Name" }),
        serde_json::json!({
            "success": true,
            "id": 1,
            "storedName": ctx.file_name,
            "url": format!("/files/{}", ctx.file_name),
            "sampleFiles": sample_file
        }),
    );
    push_route(
        &mut routes,
        "GET",
        "/files/{filename}",
        "Public (No auth/token required)",
        serde_json::json!({ "pathParams": { "filename": ctx.file_name } }),
        serde_json::json!({ "headers": { "Content-Disposition": "inline" }, "body": "<raw file bytes>" }),
    );
    push_route(
        &mut routes,
        "GET",
        "/uploads/{filename}",
        "Public (No auth/token required)",
        serde_json::json!({ "pathParams": { "filename": ctx.file_name } }),
        serde_json::json!({ "headers": { "Content-Disposition": "inline" }, "body": "<raw file bytes>" }),
    );

    // Generic Resource CRUD + Search + Streams with real DB samples per resource
    for resource in resource_list {
        let r_str = resource.to_string();
        let canonical = narayani_auth::canonical_resource_name(resource);
        let r_samples = serde_json::json!([]);
        let sample_id = samples_map
            .get(&resource)
            .and_then(|v| v.first())
            .and_then(|r| r.id)
            .unwrap_or(1);
        let sample_inner = first_sample_inner(&samples_map, resource, serde_json::json!({}));

        push_route(
            &mut routes,
            "POST",
            format!("/api/v1/create/{r_str}"),
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "body": { "inner_content": sample_inner } }),
            serde_json::json!({ "id": sample_id, "resource": canonical }),
        );
        // TEMPORARY(2h data-ingestion): Expose create-batch for all resources while TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES is true.
        if actions::TEMP_ALLOW_BATCH_CREATE_ALL_RESOURCES
            || !matches!(
                resource,
                resource::ResourceName::PermissionResource
                    | resource::ResourceName::ArchivedBillResource
                    | resource::ResourceName::AuditTrailResource
            )
        {
            push_route(
                &mut routes,
                "POST",
                format!("/api/v1/create-batch/{r_str}"),
                "Bearer JWT (Admin|SuperAdmin)",
                serde_json::json!({ "body": { "items": [{ "inner_content": sample_inner }] } }),
                serde_json::json!({ "success": true, "resourceName": canonical, "count": 1, "ids": [sample_id] }),
            );
        }
        push_route(
            &mut routes,
            "GET",
            format!("/api/v1/read/{r_str}/{{id}}"),
            "Bearer JWT (User|Admin|Operator|SuperAdmin)",
            serde_json::json!({ "pathParams": { "id": sample_id }, "note": "supports id=all" }),
            r_samples.clone(),
        );
        push_route(
            &mut routes,
            "PUT",
            format!("/api/v1/update/{r_str}/{{id}}"),
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "pathParams": { "id": sample_id }, "body": { "inner_content": sample_inner } }),
            serde_json::json!({ "success": true, "id": sample_id }),
        );
        push_route(
            &mut routes,
            "DELETE",
            format!("/api/v1/delete/{r_str}/{{id}}"),
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "pathParams": { "id": sample_id } }),
            serde_json::json!({ "success": true, "deletedId": sample_id }),
        );
        push_route(
            &mut routes,
            "GET",
            format!("/api/v1/search/{r_str}/{{search_query}}/{{search_item}}/{{limit}}"),
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "pathParams": { "search_query": "id", "search_item": sample_id, "limit": 10 } }),
            r_samples.clone(),
        );
        push_route(
            &mut routes,
            "GET",
            format!("/api/v1/streams/search/{r_str}/{{search_query}}/{{search_item}}/{{limit}}/{{offset}}"),
            "Bearer JWT (User|Admin|Operator)",
            serde_json::json!({ "pathParams": { "search_query": "all", "search_item": "all", "limit": 50, "offset": 0 } }),
            serde_json::json!({ "format": "NDJSON", "sampleRows": r_samples }),
        );
        push_route(
            &mut routes,
            "GET",
            format!("/api/v1/streams/read/{r_str}/{{batch_size}}/{{offset}}/{{batch_count}}"),
            "Bearer JWT (User|Admin|Operator|SuperAdmin)",
            serde_json::json!({
                "pathParams": {
                    "batch_size": "25 | none (defaults to 25)",
                    "offset": "0 | all (last - batch_size) | none (defaults to 0)",
                    "batch_count": "all | number | none (optional, defaults to all)"
                }
            }),
            serde_json::json!({ "format": "SSE", "sampleRows": r_samples }),
        );
    }

    HttpResponse::Ok().json(serde_json::json!({
        "totalRoutes": routes.len(),
        "routes": routes,
    }))
}

//Check if user with email admin@narayanisangh.com exists, if not create one with password Admin@123
async fn ensure_admin_user_with_users(
    db: &Database,
    users: Option<&[DatabaseResource]>,
    setting_branch: Option<String>,
) {
    let email = "admin@narayanisangh.com";
    let password = "Admin@123";

    if let Some(users) = users {
        if !users.is_empty() {
            println!("Admin user already exists");
            if let Some(admin) = users.iter().find(|u| {
                u.inner_content
                    .as_ref()
                    .and_then(|c| c.get("email"))
                    .and_then(|e| e.as_str())
                    .map(|e| e.eq_ignore_ascii_case(email))
                    .unwrap_or(false)
            }) {
                if let (Some(admin_id), Some(admin_inner)) = (admin.id, &admin.inner_content) {
                    if let Err(err) = access::ensure_permission_in_db_for_user(
                        db,
                        admin_id,
                        admin_inner,
                        setting_branch,
                    )
                    .await
                    {
                        eprintln!(
                            "Failed to ensure PermissionResource for existing admin user {}: {}",
                            admin_id, err
                        );
                    }
                }
            }
            return;
        }
    }
    let mut admin_map = serde_json::Map::new();
    admin_map.insert(
        "email".to_string(),
        serde_json::Value::String(email.to_string()),
    );
    admin_map.insert(
        "password".to_string(),
        serde_json::Value::String(password.to_string()),
    );
    admin_map.insert(
        "role".to_string(),
        serde_json::Value::String("Admin".to_string()),
    );
    if let Some(ref branch) = setting_branch {
        admin_map.insert(
            "SanghBranch".to_string(),
            serde_json::Value::String(branch.clone()),
        );
    }
    let admin_inner = serde_json::Value::Object(admin_map);

    let resource = DatabaseResource {
        id: None,
        inner_content: Some(admin_inner.clone()),
        external_content: None,
        resource_name: Some(resource::ResourceName::UserResource),
        sangh_branch: None,
    };
    match db
        .create_resource(resource::ResourceName::UserResource, resource)
        .await
    {
        Ok(admin_id) => {
            println!("Admin user created successfully");
            if let Err(err) = access::ensure_permission_in_db_for_user(
                db,
                admin_id,
                &admin_inner,
                setting_branch,
            )
            .await
            {
                eprintln!(
                    "Failed to create 1:1 PermissionResource for admin user {}: {}",
                    admin_id, err
                );
            }
        }
        Err(err) => {
            println!("Failed to create admin user: {:?}", err);
        }
    }
}

async fn ensure_super_admin_user_with_users(db: &Database, users: Option<&[DatabaseResource]>) {
    let email = env::var("SUPER_ADMIN_EMAIL")
        .unwrap_or_else(|_| "superadmin@narayanisangh.com".to_string());
    let password =
        env::var("SUPER_ADMIN_PASSWORD").unwrap_or_else(|_| "SuperAdmin@123".to_string());

    if let Some(users) = users {
        let exists = users.iter().any(|u| {
            u.inner_content
                .as_ref()
                .and_then(|c| c.get("email"))
                .and_then(|e| e.as_str())
                .is_some_and(|e| e.eq_ignore_ascii_case(&email))
                || u.inner_content
                    .as_ref()
                    .and_then(|c| c.get("role").or_else(|| c.get("userRole")))
                    .and_then(|r| r.as_str())
                    .is_some_and(crate::permissions::is_super_admin_role)
        });
        if exists {
            return;
        }
    }

    let super_admin_inner = serde_json::json!({
        "email": email,
        "password": password,
        "role": "SuperAdmin",
        "allBranches": true,
    });

    let resource = DatabaseResource {
        id: None,
        inner_content: Some(super_admin_inner),
        external_content: None,
        resource_name: Some(resource::ResourceName::UserResource),
        sangh_branch: None,
    };
    match db
        .create_resource(resource::ResourceName::UserResource, resource)
        .await
    {
        Ok(id) => println!("SuperAdmin user created successfully (id={id})"),
        Err(err) => println!("Failed to create SuperAdmin user: {:?}", err),
    }
}

pub async fn ensure_bootstrap_users_if_not_exists(db: &Database) {
    let setting_branch = access::get_setting_sangh_branch_from_db(db).await;
    let users = db
        .read_all_resource(resource::ResourceName::UserResource)
        .await
        .ok();
    ensure_admin_user_with_users(db, users.as_deref(), setting_branch).await;
    ensure_super_admin_user_with_users(db, users.as_deref()).await;
}

pub async fn create_admin_user_if_not_exists(db: &Database) {
    let setting_branch = access::get_setting_sangh_branch_from_db(db).await;
    let users = db
        .read_all_resource(resource::ResourceName::UserResource)
        .await
        .ok();
    ensure_admin_user_with_users(db, users.as_deref(), setting_branch).await;
}

pub async fn create_super_admin_user_if_not_exists(db: &Database) {
    let users = db
        .read_all_resource(resource::ResourceName::UserResource)
        .await
        .ok();
    ensure_super_admin_user_with_users(db, users.as_deref()).await;
}

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationLogEntry {
    pub timestamp: String,
    pub level: &'static str,
    pub event: &'static str,
    pub migration: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u128>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn push_and_emit_migration_log(logs: &mut Vec<MigrationLogEntry>, entry: MigrationLogEntry) {
    if let Ok(json) = serde_json::to_string(&entry) {
        println!("{json}");
    }
    logs.push(entry);
}

async fn apply_migration_batch(
    db: &Database,
    resource_name: resource::ResourceName,
    pending_updates: &[(i32, DatabaseResource)],
    migration_name: &'static str,
    logs: &mut Vec<MigrationLogEntry>,
) -> (usize, usize) {
    if pending_updates.is_empty() {
        return (0, 0);
    }
    let res_label = resource_name.to_string();
    match db.update_resources_batch(resource_name, pending_updates).await {
        Ok((updated_count, errors)) => {
            let failed_count = errors.len();
            for (id, err_str) in errors {
                push_and_emit_migration_log(
                    logs,
                    MigrationLogEntry {
                        timestamp: chrono::Utc::now()
                            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                        level: "error",
                        event: "migration_error",
                        migration: migration_name,
                        resource: Some(res_label.clone()),
                        failed: Some(1),
                        message: Some(format!("Failed to update {res_label} row {id}")),
                        error: Some(err_str),
                        ..Default::default()
                    },
                );
            }
            (updated_count, failed_count)
        }
        Err(err) => {
            let count = pending_updates.len();
            push_and_emit_migration_log(
                logs,
                MigrationLogEntry {
                    timestamp: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    level: "error",
                    event: "migration_error",
                    migration: migration_name,
                    resource: Some(res_label.clone()),
                    failed: Some(count),
                    message: Some(format!(
                        "Failed batch update on {res_label} ({count} row(s))"
                    )),
                    error: Some(format!("{err:?}")),
                    ..Default::default()
                },
            );
            (0, count)
        }
    }
}

async fn apply_migration_creates(
    db: &Database,
    resource_name: resource::ResourceName,
    pending_creates: &[DatabaseResource],
    migration_name: &'static str,
    logs: &mut Vec<MigrationLogEntry>,
) -> (usize, usize) {
    if pending_creates.is_empty() {
        return (0, 0);
    }
    let res_label = resource_name.to_string();
    match db.create_resources_batch(resource_name, pending_creates).await {
        Ok((created_ids, errors)) => {
            let created_count = created_ids.len();
            let failed_count = if errors.is_empty() {
                0
            } else {
                pending_creates.len().saturating_sub(created_count).max(errors.len())
            };
            for err_str in errors {
                push_and_emit_migration_log(
                    logs,
                    MigrationLogEntry {
                        timestamp: chrono::Utc::now()
                            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                        level: "error",
                        event: "migration_error",
                        migration: migration_name,
                        resource: Some(res_label.clone()),
                        failed: Some(1),
                        message: Some(format!("Failed to create split copy in {res_label}")),
                        error: Some(err_str),
                        ..Default::default()
                    },
                );
            }
            (created_count, failed_count)
        }
        Err(err) => {
            let count = pending_creates.len();
            push_and_emit_migration_log(
                logs,
                MigrationLogEntry {
                    timestamp: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    level: "error",
                    event: "migration_error",
                    migration: migration_name,
                    resource: Some(res_label.clone()),
                    failed: Some(count),
                    message: Some(format!(
                        "Failed batch create on {res_label} ({count} row(s))"
                    )),
                    error: Some(format!("{err:?}")),
                    ..Default::default()
                },
            );
            (0, count)
        }
    }
}

#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceMigrationStats {
    pub updated: usize,
    #[serde(default)]
    pub created: usize,
    pub skipped: usize,
    pub failed: usize,
}

#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FiscalYearMigrationStats {
    pub billing_rules: ResourceMigrationStats,
    pub bills: ResourceMigrationStats,
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationExecutionReport {
    pub sthaniya_stats: ResourceMigrationStats,
    pub fy_stats: FiscalYearMigrationStats,
    pub sangh_branch_stats: ResourceMigrationStats,
    pub sangh_branch_by_resource: serde_json::Map<String, serde_json::Value>,
    pub vehicle_reconciliation_stats: vehicle_reconciliation::VehicleReconciliationMigrationStats,
    pub duration_ms: u128,
    pub logs: Vec<MigrationLogEntry>,
}

async fn backfill_sangh_branch_for_all_resources_with_logs(
    db: &Database,
    logs: &mut Vec<MigrationLogEntry>,
) -> (ResourceMigrationStats, serde_json::Map<String, serde_json::Value>) {
    let step_start = std::time::Instant::now();
    push_and_emit_migration_log(
        logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: "info",
            event: "migration_step_started",
            migration: "sanghBranchBackfill",
            message: Some("Starting sanghBranch backfill across all resource tables".to_string()),
            ..Default::default()
        },
    );

    let mut stats = ResourceMigrationStats::default();
    let mut by_resource = serde_json::Map::new();
    let default_branch = access::get_setting_sangh_branch_from_db(db)
        .await
        .unwrap_or_else(|| "Loadboard sthaniya".to_string());

    for &resource_name in &db.resource_name {
        let res_start = std::time::Instant::now();
        let res_label = resource_name.to_string();
        let mut res_stats = ResourceMigrationStats::default();

        let items = match db.read_all_resource(resource_name).await {
            Ok(v) => v,
            Err(err) => {
                let err_str = format!("{err:?}");
                res_stats.failed += 1;
                stats.failed += 1;
                push_and_emit_migration_log(
                    logs,
                    MigrationLogEntry {
                        timestamp: chrono::Utc::now()
                            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                        level: "error",
                        event: "migration_error",
                        migration: "sanghBranchBackfill",
                        resource: Some(res_label.clone()),
                        failed: Some(1),
                        duration_ms: Some(res_start.elapsed().as_millis()),
                        message: Some("Failed to read rows for sanghBranch backfill".to_string()),
                        error: Some(err_str),
                        ..Default::default()
                    },
                );
                if let Ok(val) = serde_json::to_value(&res_stats) {
                    by_resource.insert(res_label, val);
                }
                continue;
            }
        };

        let mut pending_updates: Vec<(i32, DatabaseResource)> = Vec::new();
        let mut pending_creates: Vec<DatabaseResource> = Vec::new();

        fn vehicle_identity_key(res: &DatabaseResource) -> Option<String> {
            let inner = res.inner_content.as_ref()?;
            for key in ["VehicleId", "vehicleId"] {
                if let Some(v) = inner.get(key) {
                    if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        return Some(format!("id:{}", s));
                    }
                    if let Some(n) = v.as_i64() {
                        return Some(format!("id:{n}"));
                    }
                    if let Some(n) = v.as_u64() {
                        return Some(format!("id:{n}"));
                    }
                }
            }
            for key in ["VehicleNumber", "vehicleNumber", "NormalizedVehicleNumber"] {
                if let Some(s) = inner.get(key).and_then(|v| v.as_str()) {
                    if let Some(norm) = narayani_core::normalize_vehicle_number(s) {
                        if !norm.is_empty() {
                            return Some(format!("num:{norm}"));
                        }
                    }
                }
            }
            None
        }

        let mut existing_vehicle_branch_keys: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        if resource_name == resource::ResourceName::VehicleResource {
            for item in &items {
                let Some(veh_key) = vehicle_identity_key(item)
                    .or_else(|| item.id.map(|id| format!("rowid:{id}")))
                else {
                    continue;
                };
                if let Some(col) = item
                    .sangh_branch
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let split = narayani_core::split_sangh_branches(col);
                    if split.len() == 1 {
                        let slug = narayani_core::normalize_tenant_slug(&split[0]);
                        if !slug.is_empty() {
                            existing_vehicle_branch_keys.insert((veh_key, slug));
                        }
                    }
                }
            }
        }

        for mut item in items {
            let Some(id) = item.id else {
                continue;
            };
            let is_super_admin_user = resource_name == resource::ResourceName::UserResource
                && item
                    .inner_content
                    .as_ref()
                    .and_then(|v| v.get("role").or_else(|| v.get("userRole")))
                    .and_then(|r| r.as_str())
                    .is_some_and(crate::permissions::is_super_admin_role);
            if is_super_admin_user {
                res_stats.skipped += 1;
                stats.skipped += 1;
                continue;
            }

            if resource_name == resource::ResourceName::VehicleResource {
                let mut branches = item
                    .inner_content
                    .as_ref()
                    .map(narayani_core::extract_sangh_branches_from_value)
                    .unwrap_or_default();
                if branches.is_empty() {
                    if let Some(col) = item.sangh_branch.as_deref() {
                        branches = narayani_core::split_sangh_branches(col);
                    }
                }
                if branches.len() > 1 {
                    let veh_key =
                        vehicle_identity_key(&item).unwrap_or_else(|| format!("rowid:{id}"));
                    let existing_single = item
                        .sangh_branch
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .and_then(|col| {
                            let s = narayani_core::split_sangh_branches(col);
                            (s.len() == 1).then(|| s.into_iter().next().unwrap())
                        })
                        .filter(|single| {
                            branches
                                .iter()
                                .any(|b| narayani_core::sangh_branch_token_matches(b, single))
                        });
                    let primary_branch = existing_single
                        .or_else(|| {
                            branches
                                .iter()
                                .find(|b| {
                                    let slug = narayani_core::normalize_tenant_slug(b);
                                    !existing_vehicle_branch_keys
                                        .contains(&(veh_key.clone(), slug))
                                })
                                .cloned()
                        })
                        .unwrap_or_else(|| branches[0].clone());

                    let primary_slug = narayani_core::normalize_tenant_slug(&primary_branch);
                    existing_vehicle_branch_keys.insert((veh_key.clone(), primary_slug));

                    let col_matches = item.sangh_branch.as_deref() == Some(primary_branch.as_str());
                    let inner_matches = item
                        .inner_content
                        .as_ref()
                        .and_then(|v| v.as_object())
                        .is_some_and(|obj| {
                            obj.get("sanghBranch").and_then(|s| s.as_str())
                                == Some(primary_branch.as_str())
                                && !obj.keys().any(|k| {
                                    k != "sanghBranch"
                                        && (k.eq_ignore_ascii_case("sanghbranch")
                                            || k.eq_ignore_ascii_case("sangh_branch"))
                                })
                        });
                    if col_matches && inner_matches {
                        res_stats.skipped += 1;
                        stats.skipped += 1;
                    } else {
                        let mut primary_item = item.clone();
                        primary_item.sangh_branch = Some(primary_branch.clone());
                        if let Some(ref mut inner) = primary_item.inner_content {
                            narayani_core::set_single_sangh_branch_on_vehicle_value(
                                inner,
                                &primary_branch,
                            );
                        }
                        pending_updates.push((id, primary_item));
                    }

                    for b in branches {
                        let slug = narayani_core::normalize_tenant_slug(&b);
                        if slug.is_empty()
                            || !existing_vehicle_branch_keys.insert((veh_key.clone(), slug))
                        {
                            continue;
                        }
                        let mut copy = item.clone();
                        copy.id = None;
                        copy.sangh_branch = Some(b.clone());
                        if let Some(ref mut inner) = copy.inner_content {
                            narayani_core::set_single_sangh_branch_on_vehicle_value(inner, &b);
                        }
                        pending_creates.push(copy);
                    }
                    continue;
                }
            }

            let owner_branch = item
                .inner_content
                .as_ref()
                .and_then(narayani_core::extract_owner_sangh_branch_from_value);
            if let Some(owner_branch) = owner_branch {
                let col_matches = item.sangh_branch.as_deref() == Some(owner_branch.as_str());
                let inner_matches = item
                    .inner_content
                    .as_ref()
                    .and_then(|v| v.as_object())
                    .is_some_and(|obj| {
                        obj.get("sanghBranch").and_then(|s| s.as_str())
                            == Some(owner_branch.as_str())
                            && !obj.keys().any(|k| {
                                k != "sanghBranch"
                                    && (k.eq_ignore_ascii_case("sanghbranch")
                                        || k.eq_ignore_ascii_case("sangh_branch"))
                            })
                    });
                if col_matches && inner_matches {
                    res_stats.skipped += 1;
                    stats.skipped += 1;
                    continue;
                }
                item.sangh_branch = Some(owner_branch);
                if let Some(ref mut inner) = item.inner_content {
                    narayani_core::sync_vehicle_sangh_branch_from_owners(inner);
                }
                pending_updates.push((id, item));
                continue;
            }

            let existing_col = item
                .sangh_branch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from);
            let derived = existing_col
                .clone()
                .or_else(|| {
                    item.inner_content
                        .as_ref()
                        .and_then(narayani_core::extract_direct_sangh_branch_from_value)
                })
                .or_else(|| {
                    item.external_content
                        .as_ref()
                        .and_then(narayani_core::extract_direct_sangh_branch_from_value)
                })
                .unwrap_or_else(|| default_branch.clone());
            let needs_inner_update = item
                .inner_content
                .as_ref()
                .and_then(narayani_core::extract_direct_sangh_branch_from_value)
                .is_none();
            if existing_col.is_some() && !needs_inner_update {
                res_stats.skipped += 1;
                stats.skipped += 1;
                continue;
            }
            item.sangh_branch = Some(derived.clone());
            if let Some(ref mut inner) = item.inner_content {
                if needs_inner_update {
                    narayani_core::set_sangh_branch_on_value(inner, &derived);
                }
            }
            pending_updates.push((id, item));
        }

        let (updated_count, failed_count) = apply_migration_batch(
            db,
            resource_name,
            &pending_updates,
            "sanghBranchBackfill",
            logs,
        )
        .await;
        res_stats.updated += updated_count;
        stats.updated += updated_count;
        res_stats.failed += failed_count;
        stats.failed += failed_count;

        let (created_count, create_failed_count) = apply_migration_creates(
            db,
            resource_name,
            &pending_creates,
            "sanghBranchBackfill",
            logs,
        )
        .await;
        res_stats.created += created_count;
        stats.created += created_count;
        res_stats.failed += create_failed_count;
        stats.failed += create_failed_count;

        let res_duration = res_start.elapsed().as_millis();
        push_and_emit_migration_log(
            logs,
            MigrationLogEntry {
                timestamp: chrono::Utc::now()
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                level: if res_stats.failed > 0 { "warn" } else { "info" },
                event: "migration_resource_completed",
                migration: "sanghBranchBackfill",
                resource: Some(res_label.clone()),
                updated: Some(res_stats.updated),
                created: (res_stats.created > 0).then_some(res_stats.created),
                skipped: Some(res_stats.skipped),
                failed: Some(res_stats.failed),
                duration_ms: Some(res_duration),
                ..Default::default()
            },
        );
        if let Ok(mut val) = serde_json::to_value(&res_stats) {
            if let Some(obj) = val.as_object_mut() {
                obj.insert("durationMs".to_string(), serde_json::json!(res_duration));
            }
            by_resource.insert(res_label, val);
        }
    }

    if let Err(err) = db.ensure_row_level_security().await {
        push_and_emit_migration_log(
            logs,
            MigrationLogEntry {
                timestamp: chrono::Utc::now()
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                level: "error",
                event: "migration_error",
                migration: "sanghBranchBackfill",
                failed: Some(1),
                message: Some("Failed to enforce PostgreSQL RLS during backfill".to_string()),
                error: Some(format!("{err:?}")),
                ..Default::default()
            },
        );
    }

    push_and_emit_migration_log(
        logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: if stats.failed > 0 { "warn" } else { "info" },
            event: "migration_step_completed",
            migration: "sanghBranchBackfill",
            updated: Some(stats.updated),
            created: (stats.created > 0).then_some(stats.created),
            skipped: Some(stats.skipped),
            failed: Some(stats.failed),
            duration_ms: Some(step_start.elapsed().as_millis()),
            message: Some("Completed sanghBranch backfill across all resources".to_string()),
            ..Default::default()
        },
    );

    (stats, by_resource)
}

pub async fn backfill_sangh_branch_for_all_resources(db: &Database) -> ResourceMigrationStats {
    let mut logs = Vec::new();
    backfill_sangh_branch_for_all_resources_with_logs(db, &mut logs)
        .await
        .0
}

async fn run_sthaniya_branch_migration_with_logs(
    db: &Database,
    logs: &mut Vec<MigrationLogEntry>,
) -> ResourceMigrationStats {
    let step_start = std::time::Instant::now();
    push_and_emit_migration_log(
        logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: "info",
            event: "migration_step_started",
            migration: "sthaniyaBranch",
            resource: Some("BillingRuleResource".to_string()),
            message: Some("Starting sthaniyaBranch migration on BillingRuleResource".to_string()),
            ..Default::default()
        },
    );

    let mut stats = ResourceMigrationStats::default();
    let items = match db
        .read_all_resource(resource::ResourceName::BillingRuleResource)
        .await
    {
        Ok(items) => items,
        Err(err) => {
            stats.failed += 1;
            push_and_emit_migration_log(
                logs,
                MigrationLogEntry {
                    timestamp: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    level: "error",
                    event: "migration_error",
                    migration: "sthaniyaBranch",
                    resource: Some("BillingRuleResource".to_string()),
                    failed: Some(1),
                    duration_ms: Some(step_start.elapsed().as_millis()),
                    message: Some(
                        "Failed to read BillingRuleResource for sthaniyaBranch migration"
                            .to_string(),
                    ),
                    error: Some(format!("{err:?}")),
                    ..Default::default()
                },
            );
            return stats;
        }
    };

    let mut pending_updates: Vec<(i32, DatabaseResource)> = Vec::new();
    for mut item in items {
        let Some(id) = item.id else {
            continue;
        };

        let Some(serde_json::Value::Object(ref mut map)) = item.inner_content else {
            continue;
        };

        let has_existing_branch = map
            .get("sthaniyaBranch")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.trim().is_empty())
            || map
                .get("sanghBranch")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty())
            || map
                .get("SanghBranch")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty())
            || item
                .sangh_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());

        if has_existing_branch {
            stats.skipped += 1;
            continue;
        }

        map.insert(
            "sthaniyaBranch".to_string(),
            serde_json::Value::String("Loadboard sthaniya".to_string()),
        );
        pending_updates.push((id, item));
    }

    let (updated_count, failed_count) = apply_migration_batch(
        db,
        resource::ResourceName::BillingRuleResource,
        &pending_updates,
        "sthaniyaBranch",
        logs,
    )
    .await;
    stats.updated += updated_count;
    stats.failed += failed_count;

    push_and_emit_migration_log(
        logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: if stats.failed > 0 { "warn" } else { "info" },
            event: "migration_step_completed",
            migration: "sthaniyaBranch",
            resource: Some("BillingRuleResource".to_string()),
            updated: Some(stats.updated),
            skipped: Some(stats.skipped),
            failed: Some(stats.failed),
            duration_ms: Some(step_start.elapsed().as_millis()),
            message: Some("Completed BillingRuleResource sthaniyaBranch migration".to_string()),
            ..Default::default()
        },
    );
    stats
}

pub async fn run_sthaniya_branch_migration(db: &Database) -> ResourceMigrationStats {
    let mut logs = Vec::new();
    run_sthaniya_branch_migration_with_logs(db, &mut logs).await
}

pub async fn add_sthaniya_branch_to_billing_rule_resources(db: &Database) {
    let _ = run_sthaniya_branch_migration(db).await;
}

async fn run_fiscal_year_migration_with_logs(
    db: &Database,
    logs: &mut Vec<MigrationLogEntry>,
) -> FiscalYearMigrationStats {
    let step_start = std::time::Instant::now();
    push_and_emit_migration_log(
        logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: "info",
            event: "migration_step_started",
            migration: "fiscalYearIdToFiscalYear",
            message: Some(
                "Starting fiscalYearId -> fiscalYear key migration on BillingRuleResource and BillResource"
                    .to_string(),
            ),
            ..Default::default()
        },
    );

    let mut all_stats = FiscalYearMigrationStats::default();

    for resource_name in [
        resource::ResourceName::BillingRuleResource,
        resource::ResourceName::BillResource,
    ] {
        let res_start = std::time::Instant::now();
        let res_label = resource_name.to_string();
        let stats = match resource_name {
            resource::ResourceName::BillingRuleResource => &mut all_stats.billing_rules,
            _ => &mut all_stats.bills,
        };

        let items = match db.read_all_resource(resource_name).await {
            Ok(items) => items,
            Err(err) => {
                stats.failed += 1;
                push_and_emit_migration_log(
                    logs,
                    MigrationLogEntry {
                        timestamp: chrono::Utc::now()
                            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                        level: "error",
                        event: "migration_error",
                        migration: "fiscalYearIdToFiscalYear",
                        resource: Some(res_label),
                        failed: Some(1),
                        duration_ms: Some(res_start.elapsed().as_millis()),
                        message: Some("Failed to read resource for fiscalYearId migration".to_string()),
                        error: Some(format!("{err:?}")),
                        ..Default::default()
                    },
                );
                continue;
            }
        };

        let mut pending_updates: Vec<(i32, DatabaseResource)> = Vec::new();
        for mut item in items {
            let Some(id) = item.id else {
                continue;
            };

            let Some(serde_json::Value::Object(ref map)) = item.inner_content else {
                continue;
            };

            let has_fiscal_year_id = map.keys().any(|k| k.eq_ignore_ascii_case("fiscalyearid"));
            if !has_fiscal_year_id {
                stats.skipped += 1;
                continue;
            }

            let existing_non_null_fy = map
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("fiscalyear"))
                .and_then(|(_, v)| (!v.is_null()).then_some(v));

            let mut new_map = serde_json::Map::with_capacity(map.len());
            let mut inserted_fiscal_year = false;

            for (k, v) in map.iter() {
                if k.eq_ignore_ascii_case("fiscalyearid") {
                    if !inserted_fiscal_year {
                        new_map.insert(
                            "fiscalYear".to_string(),
                            existing_non_null_fy.unwrap_or(v).clone(),
                        );
                        inserted_fiscal_year = true;
                    }
                    continue;
                }
                if k.eq_ignore_ascii_case("fiscalyear") {
                    continue;
                }
                new_map.insert(k.clone(), v.clone());
            }

            item.inner_content = Some(serde_json::Value::Object(new_map));
            pending_updates.push((id, item));
        }

        let (updated_count, failed_count) = apply_migration_batch(
            db,
            resource_name,
            &pending_updates,
            "fiscalYearIdToFiscalYear",
            logs,
        )
        .await;
        stats.updated += updated_count;
        stats.failed += failed_count;

        push_and_emit_migration_log(
            logs,
            MigrationLogEntry {
                timestamp: chrono::Utc::now()
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                level: if stats.failed > 0 { "warn" } else { "info" },
                event: "migration_resource_completed",
                migration: "fiscalYearIdToFiscalYear",
                resource: Some(res_label),
                updated: Some(stats.updated),
                skipped: Some(stats.skipped),
                failed: Some(stats.failed),
                duration_ms: Some(res_start.elapsed().as_millis()),
                ..Default::default()
            },
        );
    }

    let total_updated = all_stats.billing_rules.updated + all_stats.bills.updated;
    let total_skipped = all_stats.billing_rules.skipped + all_stats.bills.skipped;
    let total_failed = all_stats.billing_rules.failed + all_stats.bills.failed;
    push_and_emit_migration_log(
        logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: if total_failed > 0 { "warn" } else { "info" },
            event: "migration_step_completed",
            migration: "fiscalYearIdToFiscalYear",
            updated: Some(total_updated),
            skipped: Some(total_skipped),
            failed: Some(total_failed),
            duration_ms: Some(step_start.elapsed().as_millis()),
            message: Some("Completed fiscalYearId -> fiscalYear migration".to_string()),
            ..Default::default()
        },
    );

    all_stats
}

pub async fn run_fiscal_year_migration(db: &Database) -> FiscalYearMigrationStats {
    let mut logs = Vec::new();
    run_fiscal_year_migration_with_logs(db, &mut logs).await
}

pub async fn migrate_fiscal_year_id_to_fiscal_year(db: &Database) {
    let _ = run_fiscal_year_migration(db).await;
}

pub async fn execute_all_migrations(db: &Database) -> MigrationExecutionReport {
    let run_start = std::time::Instant::now();
    let mut logs = Vec::new();
    push_and_emit_migration_log(
        &mut logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: "info",
            event: "migration_run_started",
            migration: "all",
            message: Some("Starting database migrations".to_string()),
            ..Default::default()
        },
    );

    let sthaniya_stats = run_sthaniya_branch_migration_with_logs(db, &mut logs).await;
    let fy_stats = run_fiscal_year_migration_with_logs(db, &mut logs).await;
    let (sangh_branch_stats, sangh_branch_by_resource) =
        backfill_sangh_branch_for_all_resources_with_logs(db, &mut logs).await;
    let vehicle_reconciliation_stats =
        vehicle_reconciliation::run_vehicle_reconciliation_backfill_and_dedup(db).await;

    let total_updated = sthaniya_stats.updated
        + fy_stats.billing_rules.updated
        + fy_stats.bills.updated
        + sangh_branch_stats.updated
        + vehicle_reconciliation_stats.backfilled
        + vehicle_reconciliation_stats.merged_duplicates;
    let total_created = sangh_branch_stats.created;
    let total_skipped = sthaniya_stats.skipped
        + fy_stats.billing_rules.skipped
        + fy_stats.bills.skipped
        + sangh_branch_stats.skipped;
    let total_failed = sthaniya_stats.failed
        + fy_stats.billing_rules.failed
        + fy_stats.bills.failed
        + sangh_branch_stats.failed
        + vehicle_reconciliation_stats.failed;
    let duration_ms = run_start.elapsed().as_millis();

    push_and_emit_migration_log(
        &mut logs,
        MigrationLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: if total_failed > 0 { "warn" } else { "info" },
            event: "migration_run_completed",
            migration: "all",
            updated: Some(total_updated),
            created: (total_created > 0).then_some(total_created),
            skipped: Some(total_skipped),
            failed: Some(total_failed),
            duration_ms: Some(duration_ms),
            message: Some("All database migrations finished".to_string()),
            ..Default::default()
        },
    );

    MigrationExecutionReport {
        sthaniya_stats,
        fy_stats,
        sangh_branch_stats,
        sangh_branch_by_resource,
        vehicle_reconciliation_stats,
        duration_ms,
        logs,
    }
}

pub async fn run_migrations_handler(s_data: web::Data<Arc<ServerData>>) -> HttpResponse {
    let report = execute_all_migrations(&s_data.db).await;

    let rules_changed =
        report.sthaniya_stats.updated > 0 || report.fy_stats.billing_rules.updated > 0;
    let bills_changed = report.fy_stats.bills.updated > 0;
    let sangh_changed =
        report.sangh_branch_stats.updated > 0 || report.sangh_branch_stats.created > 0;
    let reconcile_changed = report.vehicle_reconciliation_stats.backfilled > 0
        || report.vehicle_reconciliation_stats.merged_duplicates > 0;
    let mut cache_refreshed = false;

    if sangh_changed || reconcile_changed {
        let resources_to_reload: Vec<resource::ResourceName> = s_data
            .db
            .resource_name
            .iter()
            .copied()
            .filter(|r| {
                !matches!(
                    r,
                    resource::ResourceName::UserResource
                        | resource::ResourceName::PermissionResource
                )
            })
            .collect();
        let mut reloaded_all = Vec::with_capacity(resources_to_reload.len());
        for res_name in resources_to_reload {
            if let Ok(items) = s_data.db.read_all_resource(res_name).await {
                reloaded_all.push((res_name, items));
            }
        }
        let mut cache = s_data.cache.write().await;
        for (res_name, items) in reloaded_all {
            let items = if res_name == resource::ResourceName::VehicleResource {
                cache::Cache::deduplicate_vehicle_resources(items)
            } else {
                items
            };
            for item in items {
                if let Some(id) = item.id {
                    cache.write(res_name, id, item);
                }
            }
        }
        cache.rebuild_derived_indexes();
        cache_refreshed = true;
    } else if rules_changed || bills_changed {
        let reloaded_rules = if rules_changed {
            s_data
                .db
                .read_all_resource(resource::ResourceName::BillingRuleResource)
                .await
                .ok()
        } else {
            None
        };
        let reloaded_bills = if bills_changed {
            s_data
                .db
                .read_all_resource(resource::ResourceName::BillResource)
                .await
                .ok()
        } else {
            None
        };

        let mut cache = s_data.cache.write().await;
        if let Some(rules) = reloaded_rules {
            for r in rules {
                if let Some(id) = r.id {
                    cache.write(resource::ResourceName::BillingRuleResource, id, r);
                }
            }
        }
        if let Some(bills) = reloaded_bills {
            for b in bills {
                if let Some(id) = b.id {
                    cache.write(resource::ResourceName::BillResource, id, b);
                }
            }
        }
        cache.rebuild_derived_indexes();
        cache_refreshed = true;
    }

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "durationMs": report.duration_ms,
        "migrations": {
            "sthaniyaBranch": {
                "resource": "BillingRuleResource",
                "updated": report.sthaniya_stats.updated,
                "skipped": report.sthaniya_stats.skipped,
                "failed": report.sthaniya_stats.failed,
            },
            "fiscalYearIdToFiscalYear": report.fy_stats,
            "sanghBranchBackfill": {
                "updated": report.sangh_branch_stats.updated,
                "created": report.sangh_branch_stats.created,
                "skipped": report.sangh_branch_stats.skipped,
                "failed": report.sangh_branch_stats.failed,
                "byResource": report.sangh_branch_by_resource,
            },
            "vehicleReconciliation": report.vehicle_reconciliation_stats,
        },
        "cacheRefreshed": cache_refreshed,
        "logs": report.logs,
    }))
}

fn load_tls_config() -> io::Result<ServerConfig> {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }

    let cert_path = env::var("TLS_CERT_PATH").unwrap_or_else(|_| "cert.pem".to_owned());
    let key_path = env::var("TLS_KEY_PATH").unwrap_or_else(|_| "key.pem".to_owned());

    let cert_chain = certs(&mut BufReader::new(File::open(cert_path)?))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;

    let key = private_key(&mut BufReader::new(File::open(&key_path)?))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key found"))?;

    ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(cert_chain, key)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();

    if env::args().any(|arg| arg == "--setup-tenant") {
        let args: Vec<String> = env::args().skip(1).collect();
        let cfg = match tenant_setup::parse_setup_args(&args) {
            Ok(Some(c)) => c,
            Ok(None) => {
                print!("{}", tenant_setup::tenant_setup_usage());
                return Ok(());
            }
            Err(err) => {
                eprintln!("Error: {err}\n\n{}", tenant_setup::tenant_setup_usage());
                std::process::exit(2);
            }
        };

        if cfg.dry_run {
            let report = tenant_setup::build_dry_run_report(&cfg);
            if let Ok(json_out) = serde_json::to_string_pretty(&report) {
                println!("{json_out}");
            }
            return Ok(());
        }

        let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
        let mut db = Database::connect_pooled(&database_url)
            .expect("Failed to create PostgreSQL connection pool");
        match tenant_setup::run_tenant_setup(&mut db, &cfg).await {
            Ok(report) => {
                if let Ok(json_out) = serde_json::to_string_pretty(&report) {
                    println!("{json_out}");
                }
                return Ok(());
            }
            Err(err) => {
                eprintln!("Tenant setup failed: {err}");
                std::process::exit(1);
            }
        }
    }

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let mut db = Database::connect_pooled(&database_url)
        .expect("Failed to create PostgreSQL connection pool");
    println!(
        "Initialized PostgreSQL connection pool (max_size={})",
        db.pool_max_size()
    );

    if env::args().any(|arg| arg == "--run-migrations") {
        let mut setup_logs = Vec::new();
        if let Err(e) = db.create_tables().await {
            push_and_emit_migration_log(
                &mut setup_logs,
                MigrationLogEntry {
                    timestamp: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    level: "error",
                    event: "migration_error",
                    migration: "setup",
                    failed: Some(1),
                    message: Some("Failed to ensure resource tables before migration".to_string()),
                    error: Some(format!("{e:?}")),
                    ..Default::default()
                },
            );
        }
        if let Err(e) = db.ensure_row_level_security().await {
            push_and_emit_migration_log(
                &mut setup_logs,
                MigrationLogEntry {
                    timestamp: chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    level: "error",
                    event: "migration_error",
                    migration: "setup",
                    failed: Some(1),
                    message: Some("Failed to ensure PostgreSQL RLS before migration".to_string()),
                    error: Some(format!("{e:?}")),
                    ..Default::default()
                },
            );
        } else {
            db.enable_rls_session();
        }
        let report = execute_all_migrations(&db).await;
        if let Ok(summary_json) = serde_json::to_string_pretty(&serde_json::json!({
            "success": true,
            "mode": "cli",
            "durationMs": report.duration_ms,
            "migrations": {
                "sthaniyaBranch": {
                    "resource": "BillingRuleResource",
                    "updated": report.sthaniya_stats.updated,
                    "skipped": report.sthaniya_stats.skipped,
                    "failed": report.sthaniya_stats.failed,
                },
                "fiscalYearIdToFiscalYear": report.fy_stats,
                "sanghBranchBackfill": {
                    "updated": report.sangh_branch_stats.updated,
                    "created": report.sangh_branch_stats.created,
                    "skipped": report.sangh_branch_stats.skipped,
                    "failed": report.sangh_branch_stats.failed,
                    "byResource": report.sangh_branch_by_resource,
                },
            },
            "setupLogs": setup_logs,
            "logs": report.logs,
        })) {
            println!("{summary_json}");
        }
        return Ok(());
    }
    
    //Delete previous tables
    //db.delete_tables().await.expect("Failed to delete tables");
    //db.delete_all_resources(resource::ResourceName::UserResource).await.expect("Failed to delete user resource");

    if let Err(e) = db.create_tables().await {
        eprintln!("Error creating tables: {}", e);
    }
    if let Err(e) = db.create_report_tables().await {
        eprintln!("Error creating report projection tables: {}", e);
    }
    if let Err(e) = db.ensure_row_level_security().await {
        eprintln!("Error enforcing PostgreSQL Row-Level Security: {}", e);
    } else {
        db.enable_rls_session();
    }
    ensure_bootstrap_users_if_not_exists(&db).await;

    let mut cache = cache::Cache::new();
    println!("Loading cache from database...");
    cache.load_from_db_runtime(&db).await;
    let (precomputed_default_fy, precomputed_tenant_fys) =
        cache.precomputed_tenant_active_fiscal_years();
    println!(
        "Cache loaded from database (default active FY: {}, precomputed tenant scopes: {})",
        precomputed_default_fy,
        precomputed_tenant_fys.len()
    );
    let loaded_pdf_templates = billing_actions::hydrate_branch_pdf_templates_from_cache(&cache);
    if loaded_pdf_templates > 0 {
        println!("Hydrated {loaded_pdf_templates} branch PDF receipt template(s)");
    }
    match db.backfill_report_tables_if_empty(&cache.report_index).await {
        Ok(0) => {}
        Ok(count) => println!("Backfilled {count} receipts into report_receipts"),
        Err(e) => eprintln!("Warning: report_receipts startup backfill skipped: {e}"),
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tqms_client = Arc::new(tqms_integration::TQMSClient::new().await);
    let server_data = ServerData {
        db: Arc::new(db),
        tqms_client,
        cache: Arc::new(tokio::sync::RwLock::new(cache)),
    };
    permissions::hydrate_role_policies(&server_data).await;
    views::ensure_all_billed_member_numbers_assigned(&server_data).await;
    log::init_persistent_action_logger(server_data.db.clone(), None).await;
    audit::init_persistent_audit_trail(server_data.db.clone(), None).await;
    if let Err(err) = load_tls_config() {
        eprintln!("Note: TLS cert/key not loaded ({err}); continuing in HTTP mode.");
    }
    let pdf_workers = env::var("PDF_WORKER_THREADS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(2)
        });
    billing_actions::init_pdf_pubsub_workers(pdf_workers);
    tqms_integration::init_vehicle_documents_sync_worker();
    let app_host = env::var("APP_HOST")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    let app_port = env::var("APP_PORT").unwrap_or_else(|_| "5001".to_owned());
    let actix_workers = env::var("ACTIX_WORKERS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0);
    let keep_alive_secs = env::var("HTTP_KEEP_ALIVE_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(75);
    let http_backlog = env::var("HTTP_BACKLOG")
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(2048);
    let json_body_limit = actions::http_json_limit_bytes();
    let pin_cores = env::var_os("ACTIX_PIN_CORES").is_some_and(|v| v == "1");
    let worker_pin_seq = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    #[cfg(debug_assertions)]
    eprintln!(
        "WARNING: running a debug build; deploy with `cargo build --release` (`target/release/v1`) for production throughput."
    );
    println!("Starting server on {}:{}", app_host, app_port);
    let mock_webhook_store = web::Data::new(Arc::new(mock_webhook::MockWebhookStore::new()));
    // Create and start HTTP server
    let mut server = HttpServer::new(move || {
        #[cfg(target_os = "linux")]
        if pin_cores {
            let worker_idx = worker_pin_seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let n_cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .max(1);
            let core_id = worker_idx % n_cpus;
            unsafe {
                let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
                libc::CPU_ZERO(&mut cpuset);
                libc::CPU_SET(core_id, &mut cpuset);
                let _ = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &cpuset);
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (pin_cores, &worker_pin_seq);

        let cors = Cors::default()
            .allow_any_origin()
            .allow_any_method()
            .allow_any_header()
            .expose_headers([
                "ETag",
                "Cache-Control",
                "Content-Encoding",
                "Vary",
                "X-Request-Id",
                "X-Stream-Format",
                "X-Batch-Size",
                "X-Concurrency",
                "X-Total-Items",
                "X-Total-Pages",
                "X-Starting-Offset",
                "X-Returned-Items",
                "X-Total-Batches",
                "X-Batch-Count",
            ])
            .max_age(3600);
        App::new()
            .wrap(actix_web::middleware::Compress::default())
            .wrap(cors)
            .app_data(web::JsonConfig::default().limit(json_body_limit))
            .app_data(web::PayloadConfig::new(json_body_limit))
            //.app_data(web::Data::new(server_data.clone()))
            .app_data(web::Data::new(Arc::new(server_data.clone())))
            .app_data(mock_webhook_store.clone())
            .configure(mock_webhook::configure_routes)
            .route("/", web::get().to(server_routes))
            .service(
                web::scope("/api/v1/auth")
                    .route("/login", web::post().to(login::login))
                    .route("/logout", web::post().to(access::logout))
                    .route("/forgot-password", web::post().to(login::forgot_password))
                    .route("/reset-password", web::post().to(login::reset_password)),
            )
            .service(
                web::scope("/api/v1/access")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(access::configure_routes),
            )
            .service(
                web::scope("/api/v1/permissions")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(permissions::configure_routes),
            )
            // .service(
            //     web::scope("/api/v1/Developer")
            //     .route("/create/user", web::post().to(routes::create_user))
            //     .route("/delete/user/{id}", web::post().to(routes::delete_user))
            //     .app_data(web::Data::new(Arc::new(vec![roles::Roles::Developer])))//Store Role
            //     .wrap(middleware::AuthMiddleware::with_role(roles::Roles::Developer))
            // )
            // .service(
            //     web::scope("/api/v1/Operator")
            //     .route("/Create/user", web::post().to(routes::create_user))
            //     .route("/Delete/user/{id}", web::post().to(routes::delete_user))
            //     .route("/Create/{resource_name}", web::post().to(routes::create_resource))
            //     .route("/Read/{resource_name}/{id}", web::post().to(routes::read_resource))
            //     .app_data(web::Data::new(Arc::new(vec![roles::Roles::Operator])))//Store Role
            //     .wrap(middleware::AuthMiddleware::with_roles(&[roles::Roles::Operator, roles::Roles::Administrator, roles::Roles::Developer]))
            // )
            // .service(
            //     web::scope("/api/v1/Administrator")
            //     .route("/Create/user", web::post().to(routes::create_user))
            //     .route("/Delete/user/{id}", web::post().to(routes::delete_user))
            //     .route("/Create/{resource_name}", web::post().to(routes::create_resource))
            //     .route("/Read/{resource_name}/{id}", web::post().to(routes::read_resource))
            //     .app_data(web::Data::new(Arc::new(vec![roles::Roles::Administrator])))//Store Role
            //     .wrap(middleware::AuthMiddleware::with_roles(&[roles::Roles::Administrator, roles::Roles::Developer]))
            // )
            // .service(
            //     web::scope("/api/v1/Staff")
            //     .route("/Create/{resource_name}", web::post().to(routes::create_resource))
            //     .route("/Read/{resource_name}/{id}", web::post().to(routes::read_resource))
            //     .app_data(web::Data::new(Arc::new(vec![roles::Roles::Staff])))//Store Role
            //     .wrap(middleware::AuthMiddleware::with_roles(&[roles::Roles::Administrator, roles::Roles::Developer, roles::Roles::Operator, roles::Roles::Staff]))
            // )
            // .service(
            //     web::scope("/api/v1/public")
            //     .route("/Read/{resource_name}/{id}", web::post().to(routes::read_resource))
            //     .app_data(web::Data::new(Arc::new(vec![roles::Roles::Visitor])))//Store Role
            // )
            .service(
                web::scope("/api/v1/bootstrap")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .route("", web::get().to(views::bootstrap_handler)),
            )
            .service(
                web::scope("/api/v1/dashboard")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .route("/overview", web::get().to(views::dashboard_overview_handler))
                    .route(
                        "/statistics",
                        web::get().to(dashboard_statistics::get_dashboard_statistics),
                    )
                    .route(
                        "/statistics/{fiscal_year:.*}",
                        web::get().to(dashboard_statistics::get_dashboard_statistics_by_fy),
                    )
                    .service(web::scope("/members").configure(members::configure_routes)),
            )
            .service(
                web::scope("/api/v1/members")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(members::configure_routes),
            )
            .service(
                web::scope("/api/v1/sms")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(sms::configure_routes),
            )
            .service(
                web::scope("/api/v1/tqms")
                    .service(
                        web::resource("/search")
                            .route(web::post().to(tqms_integration::search_vehicles))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/validate/{vehicle_number}")
                            .route(web::get().to(tqms_integration::validate_vehicle))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/vehicle_details/{vehicle_number}")
                            .route(web::get().to(tqms_integration::get_vehicle_details))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/vehicle_documents/{vehicle_number}")
                            .route(web::get().to(tqms_integration::get_vehicle_documents))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/vehicles/batch-compliance")
                            .route(web::post().to(tqms_integration::batch_vehicle_compliance))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/sync")
                            .route(web::get().to(tqms_integration::sync_vehicles_tqms))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::Admin,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/sync/{concurency}")
                            .route(
                                web::get().to(tqms_integration::sync_vehicle_tqms_concurrency_limited),
                            )
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::Admin,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/stream_sync/{batch_size}/{concurrency}")
                            .route(web::get().to(tqms_integration::stream_sync_vehicles_tqms))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::Admin,
                                roles::Roles::SuperAdmin,
                            ])),
                    ),
            )
            .service(
                web::scope("/api/v1/streams")
                .route("/search/{resource_name}/{search_query}/{search_item}/{limit}/{offset}", web::get().to(api_stream::search))
                .route("/read/{resource_name}/{batch_size}/{offset}/{batch_count}", web::get().to(api_stream::read_all_sse))
                .route("/read/{resource_name}/{batch_size}/{offset}", web::get().to(api_stream::read_all_sse_without_batch_count))
                .route("/read/{resource_name}/{batch_size}", web::get().to(api_stream::read_all_sse_without_offset))
                .route("/read/{resource_name}", web::get().to(api_stream::read_all_sse_default))
                .wrap(middleware::AuthMiddleware::with_roles(&[
                    roles::Roles::User,
                    roles::Roles::Admin,
                    roles::Roles::Operator,
                    roles::Roles::SuperAdmin,
                ]))
            )
            .service(
                web::scope("/api/integrations/lodbod/v1")
                    .route(
                        "/vehicles/billing-details",
                        web::post().to(billing_actions::get_vehicle_billing_details),
                    )
                    .route(
                        "/payments/vehicle-receipts",
                        web::post().to(billing_actions::submit_vehicle_payment),
                    )
                    .route(
                        "/payments/{lodbodPaymentReferenceId}/vehicle-receipts",
                        web::get().to(billing_actions::get_payment_receipt_status),
                    )
                    .route(
                        "/sangh-branches",
                        web::get().to(billing_actions::get_valid_billing_sangh_branches),
                    ),
            )
            .service(
                web::scope("/api/v1/bills")
                    .service(
                        web::resource("/list")
                            .route(web::get().to(views::bills_list_handler))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/by-vehicle")
                            .route(web::get().to(views::bills_by_vehicle_handler))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/create")
                            .route(web::post().to(billing_actions::create_bill))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/modify/{id}")
                            .route(web::put().to(billing_actions::modify_bill))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/repair/{id}")
                            .route(web::put().to(billing_actions::repair_bill))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/delete/{id}")
                            .route(web::delete().to(billing_actions::delete_bill))
                            .route(web::post().to(billing_actions::delete_bill))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/rollback/{id}")
                            .route(web::post().to(billing_actions::rollback_bill))
                            .wrap(middleware::AuthMiddleware::with_roles(&[
                                roles::Roles::User,
                                roles::Roles::Admin,
                                roles::Roles::Operator,
                                roles::Roles::SuperAdmin,
                            ])),
                    )
                    .service(
                        web::resource("/logs")
                            .route(web::get().to(billing_actions::get_bill_logs))
                            .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin)),
                    )
                    .service(
                        web::resource("/logs/{bill_id}")
                            .route(web::get().to(billing_actions::get_bill_logs_by_bill_id))
                            .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin)),
                    ),
            )
            .service(
                web::scope("/api/v1/billing-rules")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .route("/active", web::get().to(views::active_billing_rules_handler)),
            )
            .service(
                web::scope("/api/v1/vehicles/history")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(vehicle_history::configure_routes),
            )
            .service(
                web::scope("/api/v1/vehicles")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .route("/list", web::get().to(views::vehicles_list_handler))
                    .route("/owners", web::get().to(views::vehicles_owners_handler))
                    .route(
                        "/compliance/arrears",
                        web::get().to(views::vehicles_compliance_arrears_handler),
                    )
                    .route(
                        "/reconcile/evaluate",
                        web::post().to(vehicle_reconciliation::evaluate_vehicle_reconciliation),
                    )
                    .route(
                        "/reconcile/commit",
                        web::post().to(vehicle_reconciliation::commit_vehicle_reconciliation),
                    )
                    .route(
                        "/identity/link",
                        web::post().to(vehicle_reconciliation::link_vehicle_identity),
                    )
                    .route(
                        "/identity/mark-distinct",
                        web::post().to(vehicle_reconciliation::mark_vehicles_distinct),
                    )
                    .route(
                        "/{id}/sms-phone",
                        web::patch().to(vehicle_reconciliation::patch_vehicle_sms_phone),
                    )
                    .route(
                        "/{id}/tags",
                        web::patch().to(vehicle_reconciliation::patch_vehicle_tags),
                    )
                    .route(
                        "/{id}/displacement",
                        web::patch().to(vehicle_reconciliation::patch_vehicle_displacement),
                    )
                    .route(
                        "/{id}/blacklist",
                        web::patch().to(vehicle_reconciliation::patch_vehicle_blacklist),
                    )
                    .route(
                        "/{id}/attachments",
                        web::patch().to(vehicle_reconciliation::patch_vehicle_attachments),
                    ),
            )
            .service(
                web::scope("/api/v1/users")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .route("/list", web::get().to(views::users_list_handler)),
            )
            .service(
                web::scope("/api/v1/platform")
                    .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin))
                    .route("/overview", web::get().to(views::platform_overview_handler))
                    .route(
                        "/tenants/admin",
                        web::post().to(tenant_setup::create_tenant_admin_handler),
                    )
                    .service(
                        web::resource("/tenants/logo")
                            .app_data(web::PayloadConfig::new(
                                file_upload::MAX_LOGO_REQUEST_PAYLOAD_BYTES,
                            ))
                            .route(web::post().to(file_upload::upload_sangh_logo_handler)),
                    )
                    .route(
                        "/tenants/export",
                        web::get().to(tenant_transfer::export_tenant_data_handler),
                    )
                    .service(
                        web::resource("/tenants/import")
                            .app_data(
                                web::JsonConfig::default()
                                    .limit(tenant_transfer::MAX_TENANT_IMPORT_PAYLOAD_BYTES),
                            )
                            .app_data(web::PayloadConfig::new(
                                tenant_transfer::MAX_TENANT_IMPORT_PAYLOAD_BYTES,
                            ))
                            .route(web::post().to(tenant_transfer::import_tenant_data_handler)),
                    ),
            )
            .service(
                web::scope("/api/v1/settings")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(settings::configure_routes),
            )
            .service(
                web::scope("/api/v1/reports")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .configure(reports::configure_routes),
            )
            .service(
                web::scope("/api/v1/logs")
                    .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin))
                    .configure(log::configure_routes),
            )
            .service(
                web::scope("/api/v1/audit")
                    .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin))
                    .configure(audit::configure_routes),
            )
            .service(
                web::scope("/api/v1/migrations")
                    .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin))
                    .route("/run", web::post().to(run_migrations_handler)),
            )
            .route("/files/{filename}", web::get().to(file_upload::serve_public_file))
            .route("/uploads/{filename}", web::get().to(file_upload::serve_public_file))
            .service(
                web::scope("/api/v1/files")
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
                    .app_data(web::PayloadConfig::new(26 * 1024 * 1024))
                    .route("/upload", web::post().to(file_upload::upload_file)),
            )
            .service(
                web::scope("/api/v1")
                    .route(
                        "/update/{resource_name}/{id}",
                        web::put().to(actions::update_http_payload),
                    )
                    .route(
                        "/delete/{resource_name}/{id}",
                        web::delete().to(actions::delete),
                    )
                    .wrap(middleware::AuthMiddleware::with_roles(&[
                        roles::Roles::User,
                        roles::Roles::Admin,
                        roles::Roles::Operator,
                        roles::Roles::SuperAdmin,
                    ]))
        .service(
            web::resource("/create-batch/{resource_name}")
                .app_data(web::JsonConfig::default().limit(16 * 1024 * 1024))
                .app_data(web::PayloadConfig::new(16 * 1024 * 1024))
                .route(web::post().to(actions::write_batch)),
        )
        .route("/create/{resource_name}", web::post().to(actions::write_http_payload))
                    .route(
                        "/search/{resource_name}/{search_query}/{search_item}/{limit}",
                        web::get().to(actions::search),
                    )
                    .route(
                        "/read_all/VehicleTypes",
                        web::get().to(tqms_integration::read_all_vehicle_types),
                    )
                    .route("/read/{resource_name}/{id}", web::get().to(actions::read))
                    .route(
                        "/get_vehicles_tqms",
                        web::get().to(tqms_integration::get_vehicle_from_tqms),
                    ),
            )
    })
    .keep_alive(std::time::Duration::from_secs(keep_alive_secs))
    .backlog(http_backlog)
    .client_request_timeout(std::time::Duration::from_secs(30))
    .max_connections(25_000);
    if let Some(workers) = actix_workers {
        server = server.workers(workers);
    }
    let server_result = server
        .bind(format!("{}:{}", app_host, app_port))
        .expect("Failed to bind to port")
        .run()
        .await;

    log::flush_action_logs().await;
    audit::flush_audit_trail().await;
    server_result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use crate::resource::ResourceName;

    #[actix_web::test]
    async fn test_add_sthaniya_branch_to_billing_rule_resources_updates_all_existing_items() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(29),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "code": "",
                    "name": "Entry",
                    "status": "ACTIVE",
                    "fiscalYear": "2082/2083",
                    "displayOrder": 11,
                    "resourceType": "FEE_HEAD"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(16),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "scope": "COMMON",
                    "amount": 0,
                    "status": "ACTIVE",
                    "fiscalYear": "2082/2083",
                    "resourceType": "BILLING_RULE",
                    "billingEntityId": 1
                })),
                external_content: Some(serde_json::json!({ "createdTime": "2026-11-16T10:11:27Z" })),
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(26),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "scope": "COMMON",
                    "amount": 0,
                    "sthaniyaBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, db_state) = create_mock_server_data_with_state(state).await;

        add_sthaniya_branch_to_billing_rule_resources(&s_data.db).await;

        {
            let guard = db_state.lock().await;
            let rows = guard.tables.get("billingruleresource").unwrap();
            assert_eq!(rows.len(), 3);
            for row in rows {
                let inner = row.inner_content.as_ref().unwrap();
                assert_eq!(
                    inner.get("sthaniyaBranch").and_then(|v| v.as_str()),
                    Some("Loadboard sthaniya")
                );
            }
            let row_29 = rows.iter().find(|r| r.id == Some(29)).unwrap();
            assert_eq!(row_29.inner_content.as_ref().unwrap()["name"], "Entry");
            let row_16 = rows.iter().find(|r| r.id == Some(16)).unwrap();
            assert_eq!(
                row_16.external_content,
                Some(serde_json::json!({ "createdTime": "2026-11-16T10:11:27Z" }))
            );
        }

        // Second run is idempotent
        add_sthaniya_branch_to_billing_rule_resources(&s_data.db).await;
        let guard = db_state.lock().await;
        for row in guard.tables.get("billingruleresource").unwrap() {
            assert_eq!(
                row.inner_content
                    .as_ref()
                    .unwrap()
                    .get("sthaniyaBranch")
                    .and_then(|v| v.as_str()),
                Some("Loadboard sthaniya")
            );
        }
    }

    #[actix_web::test]
    async fn test_migrate_fiscal_year_id_to_fiscal_year_in_billing_rule_and_bill_resources() {
        let mut state = MockDbState::default();

        // BillResource rows
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(149),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "total": 565,
                    "vehicle": { "id": "36010", "vehicleNumber": "PROVINCE-4-56-02-JHA-8241" },
                    "items": [{ "title": "Entry", "amount": 500 }],
                    "fiscalYearId": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                    "paymentMethod": "नगद"
                })),
                external_content: Some(serde_json::json!({ "createdTime": "2026-11-17T09:55:09Z" })),
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(150),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "total": 100,
                    "fiscalyearid": "any-value"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(151),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "total": 200,
                    "fiscalYear": "2083/2084"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // BillingRuleResource rows
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(24),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "scope": "COMMON",
                    "amount": 0,
                    "fiscalYearId": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                    "resourceType": "BILLING_RULE"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(25),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "name": "Fee Head",
                    "fiscalYearId": null,
                    "resourceType": "FEE_HEAD"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(29),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "name": "Entry",
                    "fiscalYear": "2082/2083",
                    "resourceType": "FEE_HEAD"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, db_state) = create_mock_server_data_with_state(state).await;

        migrate_fiscal_year_id_to_fiscal_year(&s_data.db).await;

        {
            let guard = db_state.lock().await;
            let bill_rows = guard.tables.get("billresource").unwrap();
            assert_eq!(bill_rows.len(), 3);

            let b149 = bill_rows.iter().find(|r| r.id == Some(149)).unwrap();
            let b149_inner = b149.inner_content.as_ref().unwrap().as_object().unwrap();
            assert!(!b149_inner.keys().any(|k| k.eq_ignore_ascii_case("fiscalyearid")));
            assert_eq!(
                b149_inner.get("fiscalYear").and_then(|v| v.as_str()),
                Some("15f21721-50e8-41af-9596-9d8cdb8d6a16")
            );
            assert_eq!(b149_inner.get("total").and_then(|v| v.as_i64()), Some(565));
            assert_eq!(
                b149.external_content,
                Some(serde_json::json!({ "createdTime": "2026-11-17T09:55:09Z" }))
            );

            let b150 = bill_rows.iter().find(|r| r.id == Some(150)).unwrap();
            let b150_inner = b150.inner_content.as_ref().unwrap().as_object().unwrap();
            assert!(!b150_inner.keys().any(|k| k.eq_ignore_ascii_case("fiscalyearid")));
            assert_eq!(
                b150_inner.get("fiscalYear").and_then(|v| v.as_str()),
                Some("any-value")
            );
            assert_eq!(b150_inner.get("total").and_then(|v| v.as_i64()), Some(100));

            let b151 = bill_rows.iter().find(|r| r.id == Some(151)).unwrap();
            assert_eq!(
                b151.inner_content
                    .as_ref()
                    .unwrap()
                    .get("fiscalYear")
                    .and_then(|v| v.as_str()),
                Some("2083/2084")
            );

            let rule_rows = guard.tables.get("billingruleresource").unwrap();
            assert_eq!(rule_rows.len(), 3);

            let r24 = rule_rows.iter().find(|r| r.id == Some(24)).unwrap();
            let r24_obj = r24.inner_content.as_ref().unwrap().as_object().unwrap();
            assert!(!r24_obj.keys().any(|k| k.eq_ignore_ascii_case("fiscalyearid")));
            assert_eq!(
                r24_obj.get("fiscalYear").and_then(|v| v.as_str()),
                Some("15f21721-50e8-41af-9596-9d8cdb8d6a16")
            );

            let r25 = rule_rows.iter().find(|r| r.id == Some(25)).unwrap();
            let r25_obj = r25.inner_content.as_ref().unwrap().as_object().unwrap();
            assert!(!r25_obj.keys().any(|k| k.eq_ignore_ascii_case("fiscalyearid")));
            assert_eq!(r25_obj.get("fiscalYear"), Some(&serde_json::Value::Null));

            let r29 = rule_rows.iter().find(|r| r.id == Some(29)).unwrap();
            assert_eq!(
                r29.inner_content
                    .as_ref()
                    .unwrap()
                    .get("fiscalYear")
                    .and_then(|v| v.as_str()),
                Some("2082/2083")
            );
        }

        // Second run is idempotent
        migrate_fiscal_year_id_to_fiscal_year(&s_data.db).await;
        let guard = db_state.lock().await;
        for row in guard.tables.get("billresource").unwrap() {
            let obj = row.inner_content.as_ref().unwrap().as_object().unwrap();
            assert!(!obj.keys().any(|k| k.eq_ignore_ascii_case("fiscalyearid")));
        }
        let b151 = guard
            .tables
            .get("billresource")
            .unwrap()
            .iter()
            .find(|r| r.id == Some(151))
            .unwrap();
        assert_eq!(
            b151.inner_content
                .as_ref()
                .unwrap()
                .get("fiscalYear")
                .and_then(|v| v.as_str()),
            Some("2083/2084")
        );
    }

    #[actix_web::test]
    async fn test_server_routes_returns_request_response_and_sanitized_db_samples() {
        use actix_web::{http::StatusCode, test, App};

        let mut state = MockDbState::default();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 41523,
                    "VehicleNumber": "Province-4-15-23-KHA-5555",
                    "SanghBranch": "Gandaki Branch"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(22),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": "RCP-2082-001",
                    "fiscalYear": "2082/2083",
                    "total": 1500
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(33),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "email": "operator@narayanisangh.com",
                    "password": "super-secret-password",
                    "role": "Operator"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::FileResource,
            DatabaseResource {
                id: Some(44),
                resource_name: Some(ResourceName::FileResource),
                inner_content: Some(serde_json::json!({
                    "originalName": "bluebook.png",
                    "storedName": "12345-1-bluebook.png",
                    "url": "/files/12345-1-bluebook.png"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, _db_state) = create_mock_server_data_with_state(state).await;

        let app = test::init_service(
            App::new()
                .app_data(s_data)
                .route("/", web::get().to(server_routes)),
        )
        .await;

        let req = test::TestRequest::get().uri("/").to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body: serde_json::Value = test::read_body_json(resp).await;
        assert!(body["totalRoutes"].as_u64().unwrap() > 100);
        assert!(
            body.get("databaseSamples").is_none(),
            "public GET / must not expose databaseSamples"
        );

        let routes = body["routes"].as_array().expect("routes array");
        assert!(!routes.is_empty());
        for route in routes {
            assert!(route.get("method").and_then(|v| v.as_str()).is_some());
            assert!(route.get("path").and_then(|v| v.as_str()).is_some());
            assert!(route.get("auth").and_then(|v| v.as_str()).is_some());
            assert!(route.get("request").is_some());
            assert!(route.get("response").is_some());
        }

        let tqms_doc_route = routes
            .iter()
            .find(|r| r["path"] == "/api/v1/tqms/vehicle_documents/{vehicle_number}")
            .expect("tqms vehicle_documents route documented");
        assert_eq!(
            tqms_doc_route["auth"],
            "Bearer JWT (User|Admin|Operator|SuperAdmin)"
        );
        assert_eq!(
            tqms_doc_route["request"]["pathParams"]["vehicle_number"],
            "NA-5-KHA-1234"
        );

        let stats_route = routes
            .iter()
            .find(|r| r["path"] == "/api/v1/dashboard/statistics")
            .expect("dashboard statistics route documented");
        assert_eq!(
            stats_route["auth"],
            "Bearer JWT (User|Admin|Operator|SuperAdmin)"
        );

        let bill_read_route = routes
            .iter()
            .find(|r| r["path"] == "/api/v1/read/BillResource/{id}")
            .expect("BillResource read route documented");
        assert_eq!(bill_read_route["request"]["pathParams"]["id"], 1);
        assert_eq!(
            bill_read_route["response"],
            serde_json::json!([])
        );

        let migrations_route = routes
            .iter()
            .find(|r| r["path"] == "/api/v1/migrations/run")
            .expect("migrations/run route documented");
        assert_eq!(migrations_route["method"], "POST");
        assert_eq!(migrations_route["auth"], "Bearer JWT (SuperAdmin)");
    }

    #[actix_web::test]
    async fn test_run_migrations_route_requires_admin_and_migrates_db_and_cache() {
        use actix_web::{http::header::AUTHORIZATION, http::StatusCode, test, App};

        let mut state = MockDbState::default();
        let rule_before = DatabaseResource {
            id: Some(501),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(serde_json::json!({
                "name": "Annual Fee",
                "fiscalYearId": "legacy-fy-uuid-1"
            })),
            external_content: None,
            sangh_branch: None,
        };
        let bill_before = DatabaseResource {
            id: Some(601),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "receiptNumber": "RCP-MIG-01",
                "fiscalYearId": "legacy-fy-uuid-1",
                "totalAmount": 500
            })),
            external_content: None,
            sangh_branch: None,
        };
        state.seed(ResourceName::BillingRuleResource, rule_before.clone());
        state.seed(ResourceName::BillResource, bill_before.clone());

        let (s_data, db_state) = create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.write(ResourceName::BillingRuleResource, 501, rule_before);
            cache.write(ResourceName::BillResource, 601, bill_before);
        }

        let app = test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/migrations")
                        .wrap(middleware::AuthMiddleware::with_role(roles::Roles::SuperAdmin))
                        .route("/run", web::post().to(run_migrations_handler)),
                ),
        )
        .await;

        // 1. Unauthenticated -> 401
        let req_unauth = test::TestRequest::post()
            .uri("/api/v1/migrations/run")
            .to_request();
        let err_unauth = test::try_call_service(&app, req_unauth)
            .await
            .err()
            .expect("expected unauthorized");
        assert_eq!(
            err_unauth.as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        // 2. Non-SuperAdmin User and tenant Admin -> 403
        for denied_role in [roles::Roles::User, roles::Roles::Admin] {
            let token = auth::create_jwt_with_role("caller@test.com", &denied_role).expect("jwt");
            let req = test::TestRequest::post()
                .uri("/api/v1/migrations/run")
                .insert_header((AUTHORIZATION, format!("Bearer {token}")))
                .to_request();
            let err = test::try_call_service(&app, req)
                .await
                .err()
                .expect("expected forbidden");
            assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
        }

        // 3. SuperAdmin -> 200 and migrates DB, cache, and sanghBranch backfill
        let super_token =
            auth::create_jwt_with_role("superadmin@test.com", &roles::Roles::SuperAdmin)
                .expect("super admin jwt");
        let req_super = test::TestRequest::post()
            .uri("/api/v1/migrations/run")
            .insert_header((AUTHORIZATION, format!("Bearer {super_token}")))
            .to_request();
        let resp = test::call_service(&app, req_super).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["success"], true);
        assert_eq!(body["cacheRefreshed"], true);
        assert!(body["durationMs"].as_u64().is_some());
        assert_eq!(body["migrations"]["sthaniyaBranch"]["updated"], 1);
        assert_eq!(
            body["migrations"]["fiscalYearIdToFiscalYear"]["billingRules"]["updated"],
            1
        );
        assert_eq!(
            body["migrations"]["fiscalYearIdToFiscalYear"]["bills"]["updated"],
            1
        );
        assert!(body["migrations"]["sanghBranchBackfill"]["byResource"].is_object());
        let logs = body["logs"].as_array().expect("logs should be JSON array");
        assert!(logs.iter().any(|e| e["event"] == "migration_run_started"));
        assert!(logs.iter().any(|e| e["event"] == "migration_step_completed"));
        assert!(logs.iter().any(|e| e["event"] == "migration_run_completed"));

        // Check DB state updated
        {
            let guard = db_state.lock().await;
            let db_rule = guard
                .tables
                .get("billingruleresource")
                .and_then(|rows| rows.iter().find(|r| r.id == Some(501)))
                .unwrap();
            let rule_inner = db_rule.inner_content.as_ref().unwrap();
            assert_eq!(rule_inner["sthaniyaBranch"], "Loadboard sthaniya");
            assert_eq!(rule_inner["fiscalYear"], "legacy-fy-uuid-1");
            assert!(rule_inner.get("fiscalYearId").is_none());

            let db_bill = guard
                .tables
                .get("billresource")
                .and_then(|rows| rows.iter().find(|r| r.id == Some(601)))
                .unwrap();
            let bill_inner = db_bill.inner_content.as_ref().unwrap();
            assert_eq!(bill_inner["fiscalYear"], "legacy-fy-uuid-1");
            assert!(bill_inner.get("fiscalYearId").is_none());
        }

        // Check Cache refreshed
        {
            let cache = s_data.cache.read().await;
            let cached_rule = cache
                .read_ref(ResourceName::BillingRuleResource, 501)
                .unwrap();
            assert_eq!(
                cached_rule.inner_content.as_ref().unwrap()["sthaniyaBranch"],
                "Loadboard sthaniya"
            );
            assert_eq!(
                cached_rule.inner_content.as_ref().unwrap()["fiscalYear"],
                "legacy-fy-uuid-1"
            );
            assert!(cached_rule
                .inner_content
                .as_ref()
                .unwrap()
                .get("fiscalYearId")
                .is_none());
            let cached_bill = cache.read_ref(ResourceName::BillResource, 601).unwrap();
            assert_eq!(
                cached_bill.inner_content.as_ref().unwrap()["fiscalYear"],
                "legacy-fy-uuid-1"
            );
            assert!(cached_bill
                .inner_content
                .as_ref()
                .unwrap()
                .get("fiscalYearId")
                .is_none());
        }

        // 4. Second run is idempotent with cacheRefreshed == false
        let req_second = test::TestRequest::post()
            .uri("/api/v1/migrations/run")
            .insert_header((AUTHORIZATION, format!("Bearer {super_token}")))
            .to_request();
        let resp_second = test::call_service(&app, req_second).await;
        assert_eq!(resp_second.status(), StatusCode::OK);
        let body_second: serde_json::Value = test::read_body_json(resp_second).await;
        assert_eq!(body_second["cacheRefreshed"], false);
        assert_eq!(body_second["migrations"]["sthaniyaBranch"]["updated"], 0);
        assert_eq!(
            body_second["migrations"]["fiscalYearIdToFiscalYear"]["billingRules"]["updated"],
            0
        );
        assert_eq!(
            body_second["migrations"]["fiscalYearIdToFiscalYear"]["bills"]["updated"],
            0
        );
    }

    #[actix_web::test]
    async fn test_create_super_admin_and_backfill_sangh_branch() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "BA-01-PA-1010"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "vehicleNumber": "LU-02-KHA-1111",
                    "SanghBranch": "Branch Beta"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        create_super_admin_user_if_not_exists(&s_data.db).await;
        create_super_admin_user_if_not_exists(&s_data.db).await;

        {
            let guard = db_state.lock().await;
            let users = guard.tables.get("userresource").cloned().unwrap_or_default();
            let super_users: Vec<_> = users
                .iter()
                .filter(|u| {
                    u.inner_content
                        .as_ref()
                        .and_then(|c| c.get("role"))
                        .and_then(|r| r.as_str())
                        == Some("SuperAdmin")
                })
                .collect();
            assert_eq!(super_users.len(), 1);
            assert_eq!(super_users[0].sangh_branch, None);
        }

        let stats1 = backfill_sangh_branch_for_all_resources(&s_data.db).await;
        assert_eq!(stats1.updated, 1);
        assert_eq!(stats1.failed, 0);

        {
            let guard = db_state.lock().await;
            let vehicles = guard
                .tables
                .get("vehicleresource")
                .cloned()
                .unwrap_or_default();
            let v10 = vehicles.iter().find(|v| v.id == Some(10)).unwrap();
            assert_eq!(v10.sangh_branch.as_deref(), Some("Loadboard sthaniya"));
            assert_eq!(
                v10.inner_content.as_ref().unwrap()["sanghBranch"],
                "Loadboard sthaniya"
            );
            let v11 = vehicles.iter().find(|v| v.id == Some(11)).unwrap();
            assert_eq!(v11.sangh_branch.as_deref(), Some("Branch Beta"));

            let users = guard.tables.get("userresource").cloned().unwrap_or_default();
            let super_user = users
                .iter()
                .find(|u| {
                    u.inner_content
                        .as_ref()
                        .and_then(|c| c.get("role"))
                        .and_then(|r| r.as_str())
                        == Some("SuperAdmin")
                })
                .unwrap();
            assert_eq!(super_user.sangh_branch, None);
        }

        let stats2 = backfill_sangh_branch_for_all_resources(&s_data.db).await;
        assert_eq!(stats2.updated, 0);
        assert_eq!(stats2.failed, 0);
    }

    #[actix_web::test]
    async fn test_backfill_repairs_vehicle_sangh_branch_from_owner_sangh_branch() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(2029),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "Owners": [{
                        "Name": "Rose  ggggg",
                        "Type": "Main Owner",
                        "Phone": "9845055552",
                        "Address": "Bagmati Province (P3), Kathmandu, nakkhu, nakkhu",
                        "OwnerId": 13004,
                        "SanghBranch": " One Truck Sthaniya",
                        "IsIndividual": false,
                        "IsDummyPhoneUsed": false,
                        "CitizenshipNumber": null,
                        "VerificationStatus": false,
                        "LinkedVehicleOwnerId": 0
                    }],
                    "VehicleId": 29024,
                    "VehicleType": "5 pangree",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "VehicleNumber": "RA-15-GHA-1899",
                    "NormalizedVehicleNumber": "RA-15-GHA-1899"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let stats = backfill_sangh_branch_for_all_resources(&s_data.db).await;
        assert_eq!(stats.updated, 1);
        assert_eq!(stats.failed, 0);

        {
            let guard = db_state.lock().await;
            let vehicles = guard.tables.get("vehicleresource").unwrap();
            let v2029 = vehicles.iter().find(|v| v.id == Some(2029)).unwrap();
            assert_eq!(v2029.sangh_branch.as_deref(), Some("One Truck Sthaniya"));
            assert_eq!(
                v2029.inner_content.as_ref().unwrap()["sanghBranch"],
                serde_json::json!("One Truck Sthaniya")
            );
        }

        // Second run is idempotent
        let stats2 = backfill_sangh_branch_for_all_resources(&s_data.db).await;
        assert_eq!(stats2.updated, 0);
        assert_eq!(stats2.failed, 0);
    }

    #[actix_web::test]
    async fn test_backfill_splits_multi_sangh_vehicle_into_copy_per_branch() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } }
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
                inner_content: Some(serde_json::json!({
                    "Owners": [{
                        "Name": "Multi Sangh Owner",
                        "OwnerId": 4401,
                        "SanghBranch": "Loadboard sthaniya, One Truck Sthaniya"
                    }],
                    "VehicleId": 99051,
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya, One Truck Sthaniya",
                    "VehicleNumber": "NA-02-KHA-5555",
                    "NormalizedVehicleNumber": "NA02KHA5555"
                })),
                external_content: Some(serde_json::json!({ "createdTime": "2026-01-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya, One Truck Sthaniya".to_string()),
            },
        );

        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;

        let stats1 = backfill_sangh_branch_for_all_resources(&s_data.db).await;
        assert_eq!(stats1.updated, 1);
        assert_eq!(stats1.created, 1);
        assert_eq!(stats1.failed, 0);

        let vehicles = {
            let guard = db_state.lock().await;
            guard.tables.get("vehicleresource").cloned().unwrap()
        };
        assert_eq!(vehicles.len(), 2);
        let branches: Vec<&str> = vehicles
            .iter()
            .filter_map(|v| v.sangh_branch.as_deref())
            .collect();
        assert!(branches.contains(&"Loadboard sthaniya"));
        assert!(branches.contains(&"One Truck Sthaniya"));
        for v in &vehicles {
            assert_eq!(
                v.inner_content.as_ref().unwrap()["sanghBranch"].as_str(),
                v.sangh_branch.as_deref()
            );
        }

        // Both split copies survive Cache::deduplicate_vehicle_resources
        let deduped = cache::Cache::deduplicate_vehicle_resources(vehicles);
        assert_eq!(deduped.len(), 2);

        // Second run is idempotent
        let stats2 = backfill_sangh_branch_for_all_resources(&s_data.db).await;
        assert_eq!(stats2.updated, 0);
        assert_eq!(stats2.created, 0);
        assert_eq!(stats2.failed, 0);
    }

    #[actix_web::test]
    async fn test_gzip_compression_middleware_compresses_json_responses() {
        use actix_web::{http::header, http::StatusCode, test, App};

        let state = MockDbState::default();
        let (s_data, _) = create_mock_server_data_with_state(state).await;
        let app = test::init_service(
            App::new()
                .wrap(actix_web::middleware::Compress::default())
                .app_data(s_data)
                .route("/", web::get().to(server_routes)),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
    }
}
