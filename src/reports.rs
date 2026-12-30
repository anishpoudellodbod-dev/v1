use crate::auth::Claims;
use crate::http_cache::{
    bytes_response_with_cache_control_req, format_etag_stack, hash_etag_parts,
    if_none_match_matches, query_fingerprint_hash, tenant_ctx_hash, with_scratch_buf,
    CachedHttpBytes, ShardedBytesCache, SingleFlight,
};
use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_web::{
    http::header,
    web::{self, Bytes},
    HttpMessage, HttpRequest, HttpResponse,
};
use narayani_analytics::reports::{
    export::{
        export_fee_head_wise, export_income, export_mahasang, export_member_transactions,
        export_vehicle_category, parse_export_format, ExportError, ExportOutput,
    },
    fee_head_wise::{
        compute_fee_head_wise_all_rows_with_options,
        compute_fee_head_wise_report_with_options, FeeHeadWiseQuery,
    },
    filter_options::{compute_filter_options, FilterOptionsQuery},
    income::{
        build_amdani_export_rows_with_latest_plates, compute_income_report_with_latest_plates,
        IncomeReportQuery,
    },
    mahasang::{
        build_mahasang_rows_with_context, compute_mahasang_report_with_context,
        MahasangActiveContext, MahasangReportRequest,
    },
    member_transactions::{
        build_prebuilt_member_transactions, compute_member_transactions_prebuilt,
        search_member_transactions_prebuilt, MemberSearchQuery, MemberTransactionsQuery,
        PrebuiltMemberTransactionsData,
    },
    resolve_caller_branch_context,
    vehicle_category::{
        build_vehicle_category_rows_with_vehicles, compute_vehicle_category_report_with_vehicles,
        VehicleCategoryQuery,
    },
    CallerBranchContext,
};
use narayani_core::TenantContext;
use parking_lot::RwLock as ParkingRwLock;
use rustc_hash::FxHashMap;
use serde::Deserialize;
use smallvec::SmallVec;
use std::sync::{Arc, OnceLock};

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ExportFormatQuery {
    pub format: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MahasangExportRequest {
    #[serde(default)]
    pub filters: MahasangReportRequest,
    #[serde(default)]
    pub visible_columns: Option<Vec<String>>,
    pub format: Option<String>,
}

struct ProjectionSyncTask {
    db: Arc<crate::db::Database>,
    cache: Arc<tokio::sync::RwLock<crate::cache::Cache>>,
    resource_name: ResourceName,
    id: i32,
    deleted: bool,
    deleted_snapshot: Option<DatabaseResource>,
}

struct ProjectionQueueInner {
    tasks: Vec<ProjectionSyncTask>,
    key_to_pos: FxHashMap<(ResourceName, i32), usize>,
    flush_waiters: Vec<tokio::sync::oneshot::Sender<()>>,
}

struct ProjectionQueue {
    inner: parking_lot::Mutex<ProjectionQueueInner>,
    notify: tokio::sync::Notify,
    worker_exited: tokio::sync::Notify,
    worker_spawned: std::sync::atomic::AtomicBool,
}

struct WorkerResetGuard(Arc<ProjectionQueue>);

impl Drop for WorkerResetGuard {
    fn drop(&mut self) {
        self.0
            .worker_spawned
            .store(false, std::sync::atomic::Ordering::Release);
        self.0.worker_exited.notify_waiters();
    }
}

fn projection_queue() -> &'static Arc<ProjectionQueue> {
    static QUEUE: OnceLock<Arc<ProjectionQueue>> = OnceLock::new();
    QUEUE.get_or_init(|| {
        Arc::new(ProjectionQueue {
            inner: parking_lot::Mutex::new(ProjectionQueueInner {
                tasks: Vec::with_capacity(64),
                key_to_pos: FxHashMap::default(),
                flush_waiters: Vec::new(),
            }),
            notify: tokio::sync::Notify::new(),
            worker_exited: tokio::sync::Notify::new(),
            worker_spawned: std::sync::atomic::AtomicBool::new(false),
        })
    })
}

fn ensure_projection_worker_spawned(queue: &Arc<ProjectionQueue>) {
    if queue.worker_spawned.load(std::sync::atomic::Ordering::Acquire) {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    if queue
        .worker_spawned
        .compare_exchange(
            false,
            true,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        )
        .is_ok()
    {
        let q = Arc::clone(queue);
        let reset_guard = WorkerResetGuard(Arc::clone(&q));
        handle.spawn(async move {
            let _guard = reset_guard;
            loop {
                let notified = q.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let work_opt = {
                    let mut guard = q.inner.lock();
                    if guard.tasks.is_empty() && guard.flush_waiters.is_empty() {
                        None
                    } else {
                        let tasks = std::mem::take(&mut guard.tasks);
                        guard.key_to_pos.clear();
                        let waiters = std::mem::take(&mut guard.flush_waiters);
                        Some((tasks, waiters))
                    }
                };
                let Some((tasks, waiters)) = work_opt else {
                    notified.await;
                    continue;
                };

                for job in tasks {
                    execute_projection_sync_task(job).await;
                }
                for reply in waiters {
                    let _ = reply.send(());
                }
            }
        });
    }
}

async fn execute_projection_sync_task(job: ProjectionSyncTask) {
    let ProjectionSyncTask {
        db,
        cache,
        resource_name,
        id,
        deleted,
        deleted_snapshot,
    } = job;
    match resource_name {
        ResourceName::BillResource => {
            if deleted {
                let _ = db.delete_report_receipt(id).await;
            } else {
                let projected_opt = {
                    let guard = cache.read().await;
                    guard.report_index.receipts.get(&id).cloned()
                };
                let projected_opt = match projected_opt {
                    Some(proj) => Some(proj),
                    None => {
                        let exists_in_cache = {
                            let guard = cache.read().await;
                            guard.read_ref(ResourceName::BillResource, id).is_some()
                        };
                        if exists_in_cache {
                            let mut guard = cache.write().await;
                            guard.ensure_reports_fresh();
                            guard.report_index.receipts.get(&id).cloned()
                        } else {
                            None
                        }
                    }
                };
                if let Some(proj) = projected_opt {
                    let _ = db.upsert_report_receipt(&proj).await;
                }
            }
        }
        ResourceName::VehicleResource => {
            if deleted {
                if let Some(snap) = deleted_snapshot {
                    if let Some(inner) = snap.inner_content.as_ref() {
                        let (vid_opt, vnum_opt) = narayani_core::extract_bill_vehicle(inner);
                        let mut norms = Vec::new();
                        if let Some(n) = vnum_opt.and_then(narayani_core::normalize_vehicle_number) {
                            norms.push(n);
                        }
                        let _ = db
                            .delete_report_vehicle_alias(vid_opt.as_deref().unwrap_or(""), &norms)
                            .await;
                    }
                }
            } else {
                let veh_opt = {
                    let guard = cache.read().await;
                    guard.read_ref(ResourceName::VehicleResource, id).cloned()
                };
                if let Some(veh) = veh_opt {
                    let mini_map = narayani_vehicle_history::VehicleAliasMap::build(
                        std::iter::once(&veh),
                        std::iter::empty(),
                    );
                    if let Some(target) = mini_map.get_by_db_id(id) {
                        let _ = db.upsert_report_vehicle_alias(target).await;
                    }
                }
            }
        }
        ResourceName::VehicleHistoryResource => {
            let matched_vehicles: Vec<DatabaseResource> = {
                let guard = cache.read().await;
                let hist_opt = guard
                    .read_ref(ResourceName::VehicleHistoryResource, id)
                    .cloned()
                    .or(deleted_snapshot);
                let mut collected: Vec<DatabaseResource> = Vec::new();
                let mut seen_ids = std::collections::HashSet::new();
                if let Some(hist) = hist_opt {
                    let branch_hint = narayani_core::extract_sangh_branch_from_resource(&hist);
                    if let Some(inner) = hist.inner_content.as_ref() {
                        let (db_ids, vids, norm_nums) =
                            narayani_vehicle_history::extract_all_identifiers_from_history(inner);
                        for did in db_ids {
                            if let Some(veh) = guard.read_ref(ResourceName::VehicleResource, did) {
                                if seen_ids.insert(veh.id.unwrap_or(did)) {
                                    collected.push(veh.clone());
                                }
                            }
                        }
                        if let Some(b_hint) = branch_hint.as_deref() {
                            for vid in &vids {
                                if let Some(veh) =
                                    guard.find_vehicle_indexed(Some(b_hint), Some(vid), None)
                                {
                                    if let Some(did) = veh.id {
                                        if seen_ids.insert(did) {
                                            collected.push(veh.clone());
                                        }
                                    }
                                }
                            }
                            for norm in &norm_nums {
                                if let Some(veh) =
                                    guard.find_vehicle_indexed(Some(b_hint), None, Some(norm))
                                {
                                    if let Some(did) = veh.id {
                                        if seen_ids.insert(did) {
                                            collected.push(veh.clone());
                                        }
                                    }
                                }
                            }
                        }
                        if collected.is_empty() {
                            for vid in &vids {
                                if let Some(resolved) =
                                    guard.vehicle_aliases.resolve(Some(vid), None)
                                {
                                    if let Some(did) = resolved.target.db_id {
                                        if let Some(veh) =
                                            guard.read_ref(ResourceName::VehicleResource, did)
                                        {
                                            if seen_ids.insert(did) {
                                                collected.push(veh.clone());
                                            }
                                        }
                                    }
                                }
                            }
                            for num in &norm_nums {
                                if let Some(resolved) =
                                    guard.vehicle_aliases.resolve(None, Some(num))
                                {
                                    if let Some(did) = resolved.target.db_id {
                                        if let Some(veh) =
                                            guard.read_ref(ResourceName::VehicleResource, did)
                                        {
                                            if seen_ids.insert(did) {
                                                collected.push(veh.clone());
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                collected
            };
            if !matched_vehicles.is_empty() {
                let mini_map = narayani_vehicle_history::VehicleAliasMap::build(
                    matched_vehicles.iter(),
                    std::iter::empty(),
                );
                let mut targets = Vec::new();
                for veh in &matched_vehicles {
                    if let Some(did) = veh.id {
                        if let Some(t) = mini_map.get_by_db_id(did) {
                            if !targets
                                .iter()
                                .any(|x: &narayani_vehicle_history::VehicleAliasTarget| {
                                    x.vehicle_id == t.vehicle_id
                                })
                            {
                                targets.push((**t).clone());
                            }
                        }
                    }
                }
                for target in targets {
                    let _ = db.upsert_report_vehicle_alias(&target).await;
                }
            }
        }
        _ => {}
    }
}

/// Enqueues a non-blocking `report_receipts` / `report_vehicle_aliases` projection sync.
pub fn enqueue_report_projection_sync(
    db: Arc<crate::db::Database>,
    cache: Arc<tokio::sync::RwLock<crate::cache::Cache>>,
    resource_name: ResourceName,
    id: i32,
    deleted: bool,
    deleted_snapshot: Option<DatabaseResource>,
) {
    if !matches!(
        resource_name,
        ResourceName::BillResource
            | ResourceName::VehicleResource
            | ResourceName::VehicleHistoryResource
    ) {
        return;
    }
    let job = ProjectionSyncTask {
        db,
        cache,
        resource_name,
        id,
        deleted,
        deleted_snapshot,
    };
    let queue = projection_queue();
    {
        let mut guard = queue.inner.lock();
        let key = (job.resource_name, job.id);
        if let Some(&pos) = guard.key_to_pos.get(&key) {
            // Keep latest state for coalesced (resource_name, id); preserve
            // earlier deleted_snapshot if the newer message lacks one.
            let prev_snap = guard.tasks[pos].deleted_snapshot.take();
            guard.tasks[pos] = job;
            if guard.tasks[pos].deleted_snapshot.is_none() {
                guard.tasks[pos].deleted_snapshot = prev_snap;
            }
        } else {
            let pos = guard.tasks.len();
            guard.key_to_pos.insert(key, pos);
            guard.tasks.push(job);
        }
    }
    ensure_projection_worker_spawned(queue);
    queue.notify.notify_one();
}

/// Flushes pending report projection sync tasks queued so far.
#[allow(dead_code)]
pub async fn flush_report_projection_queue() {
    let queue = projection_queue();
    let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
    {
        let mut guard = queue.inner.lock();
        guard.flush_waiters.push(reply_tx);
    }
    loop {
        let exited = queue.worker_exited.notified();
        tokio::pin!(exited);
        exited.as_mut().enable();
        ensure_projection_worker_spawned(queue);
        queue.notify.notify_one();
        tokio::select! {
            res = &mut reply_rx => {
                if res.is_ok() {
                    break;
                }
                let (next_tx, next_rx) = tokio::sync::oneshot::channel();
                {
                    let mut guard = queue.inner.lock();
                    guard.flush_waiters.push(next_tx);
                }
                reply_rx = next_rx;
            }
            _ = &mut exited => {}
        }
    }
}

/// Keeps `report_receipts` / `report_receipt_items` / `report_vehicle_aliases` synced on mutations
/// without blocking HTTP request handlers on SQL writes.
pub async fn sync_report_projection(
    s_data: &ServerData,
    resource_name: ResourceName,
    id: i32,
    deleted: bool,
) {
    enqueue_report_projection_sync(
        Arc::clone(&s_data.db),
        Arc::clone(&s_data.cache),
        resource_name,
        id,
        deleted,
        None,
    );
}

async fn load_users_for_reports(s_data: &ServerData) -> Arc<Vec<DatabaseResource>> {
    crate::views::ensure_user_directory_loaded_arc(s_data).await
}

fn resolve_report_caller(
    req: &HttpRequest,
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    claims: Option<&Claims>,
    users: &[DatabaseResource],
) -> CallerBranchContext {
    let mut caller = resolve_caller_branch_context(claims, users, &cache.report_index);
    if !caller.is_super_admin {
        if let Some(eff) = crate::permissions::resolve_effective_policy_from_cache(
            req,
            cache,
            tenant_ctx.sangh_branch(),
        ) {
            caller.policy_branch_scope = Some(eff.branch_scope.clone());
            if eff.branch_scope == "ALL_BRANCHES" {
                caller.allowed_branch_ids.clear();
                caller.allowed_branch_names_lower.clear();
            } else if eff.branch_scope == "SPECIFIC_BRANCHES" && !eff.branch_ids.is_empty() {
                caller.allowed_branch_ids = eff.branch_ids.clone();
                caller.allowed_branch_names_lower = eff
                    .branch_ids
                    .iter()
                    .filter_map(|id| {
                        cache
                            .report_index
                            .branches_by_id
                            .get(id.as_str())
                            .map(|b| b.name_lower.clone())
                    })
                    .collect();
            } else if eff.branch_scope == "OWN_BRANCH" {
                if let Some(ref bid) = caller.assigned_branch_id {
                    caller.allowed_branch_ids = vec![bid.clone()];
                }
                if let Some(ref bl) = caller.assigned_branch_lower {
                    caller.allowed_branch_names_lower = vec![bl.clone()];
                }
            }
        } else if let Some(c) = claims {
            let role_name = c.effective_role_name();
            let tenant_id = tenant_ctx
                .sangh_branch()
                .map(narayani_auth::normalize_tenant_id)
                .or_else(|| c.tenant_id.as_deref().map(narayani_auth::normalize_tenant_id))
                .unwrap_or_default();
            if !tenant_id.is_empty() {
                if let Some(pol) = cache.get_role_policy(&tenant_id, &role_name) {
                    if !pol.inner_content.branch_ids.is_empty() {
                        caller.allowed_branch_ids = pol
                            .inner_content
                            .branch_ids
                            .iter()
                            .map(|id| id.to_string())
                            .collect();
                    }
                }
            }
        }
    }
    caller
}

fn enforce_report_branch_scope(
    caller: &CallerBranchContext,
    requested_branch: Option<&str>,
    index: &narayani_storage::ReportIndex,
) -> Option<HttpResponse> {
    if caller.is_admin || caller.is_super_admin {
        return None;
    }
    let req_b = requested_branch
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))?;
    if caller.policy_branch_scope.as_deref() == Some("ALL_BRANCHES") {
        return None;
    }
    let req_norm = narayani_core::normalize_key(req_b);
    let resolved_id = index
        .branches_by_id
        .get(req_b)
        .or_else(|| index.branches_by_name_lower.get(req_norm.as_str()))
        .map(|b| b.id.as_str());
    let resolved_name_lower = index
        .branches_by_id
        .get(req_b)
        .or_else(|| index.branches_by_name_lower.get(req_norm.as_str()))
        .map(|b| b.name_lower.as_str())
        .unwrap_or(req_norm.as_str());

    let allowed = if caller.policy_branch_scope.as_deref() == Some("SPECIFIC_BRANCHES")
        && !caller.allowed_branch_ids.is_empty()
    {
        caller.allowed_branch_ids.iter().any(|ab| {
            ab.eq_ignore_ascii_case(req_b)
                || resolved_id.is_some_and(|rid| ab.eq_ignore_ascii_case(rid))
        }) || caller
            .allowed_branch_names_lower
            .iter()
            .any(|an| an == resolved_name_lower || an == &req_norm)
    } else {
        let name_ok = caller
            .assigned_branch_lower
            .as_deref()
            .is_some_and(|bl| !bl.is_empty() && (bl == req_norm || bl == resolved_name_lower));
        let id_ok = caller.assigned_branch_id.as_deref().is_some_and(|bid| {
            !bid.is_empty()
                && (bid.eq_ignore_ascii_case(req_b)
                    || resolved_id.is_some_and(|rid| bid.eq_ignore_ascii_case(rid)))
        });
        name_ok || id_ok
    };
    if allowed {
        None
    } else {
        Some(HttpResponse::Forbidden().json(serde_json::json!({
            "success": false,
            "code": "BRANCH_SCOPE_DENIED",
            "message": "You do not have access to the requested branch report"
        })))
    }
}

fn enforce_mahasang_branch_scope(
    caller: &CallerBranchContext,
    filter_req: &MahasangReportRequest,
    index: &narayani_storage::ReportIndex,
) -> Option<HttpResponse> {
    if let Some(denied) = enforce_report_branch_scope(caller, filter_req.branch.as_deref(), index) {
        return Some(denied);
    }
    if let Some(ref branches) = filter_req.branches {
        for b in branches {
            for tok in b.split(',') {
                if let Some(denied) = enforce_report_branch_scope(caller, Some(tok), index) {
                    return Some(denied);
                }
            }
        }
    }
    None
}

fn export_result_to_response(res: Result<ExportOutput, ExportError>) -> HttpResponse {
    match res {
        Ok(out) => {
            let mut builder = HttpResponse::Ok();
            builder
                .insert_header((header::CONTENT_TYPE, out.content_type))
                .insert_header((
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{}\"", out.filename),
                ));
            if out.filename.ends_with(".xlsx") || out.filename.ends_with(".pdf") {
                builder.insert_header((header::CONTENT_ENCODING, "identity"));
            }
            builder.body(out.bytes)
        }
        Err(ExportError::PdfNotImplemented) => HttpResponse::NotImplemented().json(
            serde_json::json!({
                "success": false,
                "code": "PDF_EXPORT_NOT_IMPLEMENTED",
                "message": "PDF export is not yet implemented on backend; use format=xlsx or format=csv"
            }),
        ),
        Err(ExportError::UnsupportedFormat(msg)) => HttpResponse::BadRequest().json(
            serde_json::json!({
                "success": false,
                "code": "INVALID_EXPORT_FORMAT",
                "message": msg
            }),
        ),
        Err(ExportError::GenerationFailed(msg)) => HttpResponse::InternalServerError().json(
            serde_json::json!({
                "success": false,
                "code": "EXPORT_FAILED",
                "message": msg
            }),
        ),
    }
}

const REPORTS_RESOURCES: &[ResourceName] = &[
    ResourceName::BillResource,
    ResourceName::VehicleResource,
    ResourceName::BillingRuleResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::SettingResource,
    ResourceName::BranchResource,
    ResourceName::VehicleCategoryResource,
    ResourceName::MemberResource,
    ResourceName::PermissionResource,
];

fn report_etag_and_canon(
    derived: &narayani_storage::DerivedReadIndexes,
    assign_ver: u64,
    caller: &CallerBranchContext,
    tenant_ctx: &TenantContext,
    endpoint_tag: &[u8],
    extra_bytes: &[u8],
    req: &HttpRequest,
) -> (u64, [u8; 20], SmallVec<[u8; 256]>) {
    let ver_hash = derived.resources_version_hash(REPORTS_RESOURCES);
    let user_ver = derived.version_epoch.user_version;
    let t_hash = tenant_ctx_hash(tenant_ctx);
    let q_hash = query_fingerprint_hash(req);

    let caller_flags: u8 = ((caller.is_admin as u8) << 0)
        | ((caller.is_super_admin as u8) << 1)
        | ((caller.all_branches as u8) << 2);

    let mut canon = SmallVec::<[u8; 256]>::new();
    canon.extend_from_slice(endpoint_tag);
    canon.push(b'|');
    canon.extend_from_slice(&ver_hash.to_le_bytes());
    canon.extend_from_slice(&user_ver.to_le_bytes());
    canon.extend_from_slice(&assign_ver.to_le_bytes());
    canon.push(caller_flags);
    canon.push(b'|');
    canon.extend_from_slice(caller.tenant_sangh_branch.as_deref().unwrap_or("").as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(caller.assigned_branch_id.as_deref().unwrap_or("").as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(caller.assigned_branch_name.as_deref().unwrap_or("").as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(caller.policy_branch_scope.as_deref().unwrap_or("").as_bytes());
    canon.push(b'|');
    for (i, b) in caller.allowed_branch_ids.iter().enumerate() {
        if i > 0 {
            canon.push(b',');
        }
        canon.extend_from_slice(b.as_bytes());
    }
    canon.push(b'|');
    canon.push(if tenant_ctx.is_unrestricted_all_branches() { 1 } else { 0 });
    canon.extend_from_slice(tenant_ctx.rls_is_super_admin_flag().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(tenant_ctx.rls_sangh_branch_setting().as_bytes());
    canon.push(b'|');
    canon.extend_from_slice(extra_bytes);
    canon.push(b'|');
    canon.extend_from_slice(req.query_string().as_bytes());

    let ver_b = ver_hash.to_le_bytes();
    let uv_b = user_ver.to_le_bytes();
    let av_b = assign_ver.to_le_bytes();
    let t_b = t_hash.to_le_bytes();
    let q_b = q_hash.to_le_bytes();
    let c_hash = hash_etag_parts(&[
        &[caller_flags],
        caller.tenant_sangh_branch.as_deref().unwrap_or("").as_bytes(),
        caller.assigned_branch_id.as_deref().unwrap_or("").as_bytes(),
        caller.assigned_branch_name.as_deref().unwrap_or("").as_bytes(),
        caller.policy_branch_scope.as_deref().unwrap_or("").as_bytes(),
        &canon,
    ]);
    let c_b = c_hash.to_le_bytes();
    let etag_hash = hash_etag_parts(&[
        endpoint_tag,
        &ver_b,
        &uv_b,
        &av_b,
        &t_b,
        &q_b,
        extra_bytes,
        &c_b,
    ]);
    let mut stack = [0u8; 20];
    let _ = format_etag_stack(etag_hash, &mut stack);
    (etag_hash, stack, canon)
}

type ReportsBytesCacheKey = (u64, &'static str, u64);
static REPORTS_BYTES_CACHE: OnceLock<ShardedBytesCache<ReportsBytesCacheKey>> = OnceLock::new();
static REPORTS_SF: OnceLock<SingleFlight<ReportsBytesCacheKey, (CachedHttpBytes, Option<Bytes>)>> =
    OnceLock::new();

#[inline]
fn reports_bytes_cache() -> &'static ShardedBytesCache<ReportsBytesCacheKey> {
    REPORTS_BYTES_CACHE.get_or_init(|| ShardedBytesCache::new(1024, 128 * 1024 * 1024))
}

#[inline]
fn reports_sf() -> &'static SingleFlight<ReportsBytesCacheKey, (CachedHttpBytes, Option<Bytes>)> {
    REPORTS_SF.get_or_init(SingleFlight::new)
}

async fn ensure_reports_fresh_if_dirty(s_data: &ServerData) {
    crate::views::ensure_reports_fresh_if_needed(s_data).await;
}

pub async fn get_filter_options_handler(
    req: HttpRequest,
    query: web::Query<FilterOptionsQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::BranchResource]).await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/filter-options/v6",
        b"",
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/filter-options", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let q = query.into_inner();
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let resp = {
                let cache = s_data_c.cache.read().await;
                let settings = cache.cached_settings_for_tenant(&tenant_ctx);
                let vehicles = cache
                    .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
                    .unwrap_or_default();
                compute_filter_options(
                    &q,
                    &caller,
                    &cache.report_index,
                    &users,
                    &vehicles,
                    &settings,
                )
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn get_income_report_handler(
    req: HttpRequest,
    query: web::Query<IncomeReportQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::VehicleHistoryResource])
        .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let q = query.into_inner();
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_report_branch_scope(&caller, q.branch.as_deref(), &cache.report_index)
        {
            return denied;
        }
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/income/v6",
        b"",
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/income", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let derived_c = Arc::clone(&derived);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let latest_plate_index =
                derived_c.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
            let resp = {
                let cache = s_data_c.cache.read().await;
                compute_income_report_with_latest_plates(
                    &q,
                    &caller,
                    &cache.report_index,
                    &users,
                    Some(latest_plate_index),
                )
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn export_income_report_handler(
    req: HttpRequest,
    query: web::Query<IncomeReportQuery>,
    fmt_query: web::Query<ExportFormatQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let fmt = match parse_export_format(fmt_query.format.as_deref(), true) {
        Ok(f) => f,
        Err(e) => return export_result_to_response(Err(e)),
    };
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::VehicleHistoryResource])
        .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let (rows, m, o, g) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_report_branch_scope(&caller, query.branch.as_deref(), &cache.report_index)
        {
            return denied;
        }
        let derived = cache.derived();
        let latest_plate_index =
            derived.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
        build_amdani_export_rows_with_latest_plates(
            &query.into_inner(),
            &caller,
            &cache.report_index,
            &users,
            Some(latest_plate_index),
        )
    };
    let res = web::block(move || export_income(fmt, &rows, m, o, g))
        .await
        .unwrap_or_else(|e| Err(ExportError::GenerationFailed(e.to_string())));
    export_result_to_response(res)
}

pub async fn get_fee_head_wise_handler(
    req: HttpRequest,
    query: web::Query<FeeHeadWiseQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::VehicleHistoryResource,
            ResourceName::SettingResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let q = query.into_inner();
    let (instance_id, derived, assign_ver, tenant_ctx, caller, default_fy) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_report_branch_scope(&caller, q.branch.as_deref(), &cache.report_index)
        {
            return denied;
        }
        let default_fy = cache.active_fiscal_year_for_tenant(&tenant_ctx).short;
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
            default_fy,
        )
    };
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/fee-head-wise/v8",
        default_fy.as_bytes(),
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/fee-head-wise", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let derived_c = Arc::clone(&derived);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let latest_plate_index =
                derived_c.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
            let resp = {
                let cache = s_data_c.cache.read().await;
                compute_fee_head_wise_report_with_options(
                    &q,
                    &caller,
                    &cache.report_index,
                    &users,
                    Some(latest_plate_index),
                    Some(default_fy.as_str()),
                )
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn export_fee_head_wise_handler(
    req: HttpRequest,
    query: web::Query<FeeHeadWiseQuery>,
    fmt_query: web::Query<ExportFormatQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let fmt = match parse_export_format(fmt_query.format.as_deref(), false) {
        Ok(f) => f,
        Err(e) => return export_result_to_response(Err(e)),
    };
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::VehicleHistoryResource,
            ResourceName::SettingResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let data = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_report_branch_scope(&caller, query.branch.as_deref(), &cache.report_index)
        {
            return denied;
        }
        let default_fy = cache.active_fiscal_year_for_tenant(&tenant_ctx).short;
        let derived = cache.derived();
        let latest_plate_index =
            derived.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
        compute_fee_head_wise_all_rows_with_options(
            &query.into_inner(),
            &caller,
            &cache.report_index,
            &users,
            Some(latest_plate_index),
            Some(default_fy.as_str()),
        )
    };
    let res = web::block(move || export_fee_head_wise(fmt, &data))
        .await
        .unwrap_or_else(|e| Err(ExportError::GenerationFailed(e.to_string())));
    export_result_to_response(res)
}

pub async fn get_vehicle_category_handler(
    req: HttpRequest,
    query: web::Query<VehicleCategoryQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::VehicleHistoryResource,
            ResourceName::VehicleResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let q = query.into_inner();
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_report_branch_scope(&caller, q.branch.as_deref(), &cache.report_index)
        {
            return denied;
        }
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let veh_ver = s_data.cache.read().await.resource_version(ResourceName::VehicleResource);
    let mut veh_ver_buf = itoa::Buffer::new();
    let extra_veh_fp = veh_ver_buf.format(veh_ver);
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/vehicle-category/v6",
        extra_veh_fp.as_bytes(),
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/vehicle-category", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }

    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let s_data_c = Arc::clone(&s_data);
    let derived_c = Arc::clone(&derived);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let latest_plate_index =
                derived_c.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
            let resp = {
                let cache = s_data_c.cache.read().await;
                compute_vehicle_category_report_with_vehicles(
                    &q,
                    &caller,
                    &cache.report_index,
                    &derived_c.vehicle_aliases,
                    Some(latest_plate_index),
                    &users,
                    Some(&derived_c.vehicle_read_index),
                    cache.cache.get(&ResourceName::VehicleResource),
                )
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn export_vehicle_category_handler(
    req: HttpRequest,
    query: web::Query<VehicleCategoryQuery>,
    fmt_query: web::Query<ExportFormatQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let fmt = match parse_export_format(fmt_query.format.as_deref(), false) {
        Ok(f) => f,
        Err(e) => return export_result_to_response(Err(e)),
    };
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::VehicleHistoryResource,
            ResourceName::VehicleResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let (rows, totals, _) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_report_branch_scope(&caller, query.branch.as_deref(), &cache.report_index)
        {
            return denied;
        }
        let derived = cache.derived();
        let latest_plate_index =
            derived.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
        build_vehicle_category_rows_with_vehicles(
            &query.into_inner(),
            &caller,
            &cache.report_index,
            &cache.vehicle_aliases,
            Some(latest_plate_index),
            &users,
            Some(&derived.vehicle_read_index),
            cache.cache.get(&ResourceName::VehicleResource),
        )
    };
    let res = web::block(move || export_vehicle_category(fmt, &rows, &totals))
        .await
        .unwrap_or_else(|e| Err(ExportError::GenerationFailed(e.to_string())));
    export_result_to_response(res)
}

async fn run_mahasang_with_active_context<T>(
    req: &HttpRequest,
    s_data: &Arc<ServerData>,
    filter_req: &MahasangReportRequest,
    preloaded_users: Option<&Arc<Vec<DatabaseResource>>>,
    f: impl FnOnce(
        &narayani_analytics::reports::CallerBranchContext,
        &narayani_storage::ReportIndex,
        &narayani_vehicle_history::VehicleAliasMap,
        &narayani_settings::AppSettings,
        &MahasangActiveContext<'_>,
    ) -> T,
) -> T {
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(s_data, &[ResourceName::VehicleHistoryResource])
        .await;
    let loaded_users;
    let users: &Arc<Vec<DatabaseResource>> = match preloaded_users {
        Some(u) => u,
        None => {
            loaded_users = load_users_for_reports(s_data).await;
            ensure_reports_fresh_if_dirty(s_data).await;
            &loaded_users
        }
    };
    let db_vehicles = crate::dashboard_statistics::get_cached_db_vehicles(s_data).await;
    let cache = s_data.cache.read().await;
    let tenant_ctx = crate::actions::resolve_request_tenant_context_from_cache(req, &cache, None);
    let settings = cache.cached_settings_for_tenant(&tenant_ctx);
    let caller = resolve_report_caller(req, &cache, &tenant_ctx, claims.as_ref(), users);
    let derived = cache.derived();
    let latest_plate_index = derived.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
    let static_data = crate::views::get_or_build_prepared_static_data(&cache, &tenant_ctx);
    let valid_bill_cache = &static_data.valid_bill_cache_plates;

    let explicit_all_fy = filter_req
        .fiscal_year
        .as_deref()
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("all"));
    let has_explicit_dates = filter_req
        .date_from
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || filter_req
            .date_to
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
    let status_allows_active_scope = filter_req
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none_or(|s| s.eq_ignore_ascii_case("all") || s.eq_ignore_ascii_case("paid"));

    let active_buckets = if status_allows_active_scope && !explicit_all_fy && !has_explicit_dates {
        let dash_query = crate::dashboard_statistics::DashboardQuery {
            fiscal_year: filter_req.fiscal_year.clone(),
            ..Default::default()
        };
        Some(crate::views::get_or_compute_member_buckets_cached(
            &cache,
            &dash_query,
            &db_vehicles,
            crate::dashboard_statistics::current_date(),
            &tenant_ctx,
        ))
    } else {
        None
    };
    let effective_fiscal_year = active_buckets.as_ref().and_then(|buckets| {
        if filter_req.fiscal_year.is_none() {
            Some(narayani_date::canonical_fiscal_year_short(
                &buckets.fiscal_year,
            ))
        } else {
            None
        }
    });

    let active_ctx = MahasangActiveContext {
        tenant: Some(&tenant_ctx),
        active_db_ids: None,
        active_vehicle_ids: None,
        active_plates: None,
        active_db_ids_ref: active_buckets.as_ref().map(|b| &b.active_ids),
        active_vehicle_ids_ref: active_buckets.as_ref().map(|b| &b.active_vids),
        active_plates_ref: active_buckets.as_ref().map(|b| &b.active_plates),
        effective_fiscal_year,
        latest_plate_index: Some(latest_plate_index),
        valid_bill_cache_by_db_id: Some(&valid_bill_cache.by_db_id),
        valid_bill_cache_by_vid: Some(&valid_bill_cache.by_vid),
        valid_bill_cache_by_plate: Some(&valid_bill_cache.by_plate),
        extra_users: Some(users.as_slice()),
    };
    f(
        &caller,
        &cache.report_index,
        &cache.vehicle_aliases,
        &settings,
        &active_ctx,
    )
}

pub async fn post_mahasang_handler(
    req: HttpRequest,
    body: Option<web::Json<MahasangReportRequest>>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let filter_req = body.map(|b| b.into_inner()).unwrap_or_default();
    let claims = req.extensions().get::<Claims>().cloned();
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let instance_id = cache.instance_id();
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_mahasang_branch_scope(&caller, &filter_req, &cache.report_index)
        {
            return denied;
        }
        (
            instance_id,
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let today = crate::dashboard_statistics::current_date();
    let extra_bytes = with_scratch_buf(|buf| {
        buf.extend_from_slice(&(today.date.year as i32).to_le_bytes());
        buf.extend_from_slice(&today.date.month.to_le_bytes());
        buf.extend_from_slice(&today.date.day.to_le_bytes());
        let _ = serde_json::to_writer(&mut *buf, &filter_req);
        Bytes::copy_from_slice(buf)
    });
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/mahasang/post/v7",
        &extra_bytes,
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/mahasang/post", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }
    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let req_c = req.clone();
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let resp = run_mahasang_with_active_context(
                &req_c,
                &s_data_c,
                &filter_req,
                Some(&users),
                |caller, index, aliases, settings, active_ctx| {
                    compute_mahasang_report_with_context(
                        &filter_req,
                        caller,
                        index,
                        aliases,
                        settings,
                        active_ctx,
                    )
                },
            )
            .await;
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

fn percent_decode_form(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| match b {
                    b'0'..=b'9' => Some(b - b'0'),
                    b'a'..=b'f' => Some(b - b'a' + 10),
                    b'A'..=b'F' => Some(b - b'A' + 10),
                    _ => None,
                };
                if let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    out.push((h << 4) | l);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_mahasang_request_from_query_string(qs: &str) -> MahasangReportRequest {
    let mut map = serde_json::Map::new();
    let mut seen_vehicle_types = false;
    let mut vehicle_types: Vec<String> = Vec::new();
    let mut seen_branches = false;
    let mut branches: Vec<String> = Vec::new();
    let mut seen_bill_type = false;
    let mut bill_type: Option<String> = None;

    for pair in qs.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_k, raw_v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        let key = percent_decode_form(raw_k);
        let val = percent_decode_form(raw_v);
        if key == "vehicleTypes" || key == "vehicleTypes[]" {
            seen_vehicle_types = true;
            for part in val.split(',') {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    vehicle_types.push(trimmed.to_string());
                }
            }
            continue;
        }
        if key == "branches" || key == "branches[]" {
            seen_branches = true;
            for part in val.split(',') {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    branches.push(trimmed.to_string());
                }
            }
            continue;
        }
        if key == "billType" {
            seen_bill_type = true;
            let trimmed = val.trim();
            bill_type = (!trimmed.is_empty()).then(|| trimmed.to_string());
            continue;
        }
        if key == "page" || key == "pageSize" || key == "limit" || key == "offset" {
            if let Ok(num) = val.trim().parse::<u64>() {
                map.insert(key, serde_json::Value::Number(num.into()));
                continue;
            }
        }
        if key == "includeInactive" || key == "onlyActive" {
            if let Ok(b) = val.trim().parse::<bool>() {
                map.insert(key, serde_json::Value::Bool(b));
                continue;
            }
        }
        if !val.is_empty() || key == "dateFrom" || key == "dateTo" {
            map.insert(key, serde_json::Value::String(val));
        }
    }

    let mut parsed: MahasangReportRequest =
        serde_json::from_value(serde_json::Value::Object(map)).unwrap_or_default();
    if seen_vehicle_types {
        parsed.vehicle_types = Some(vehicle_types);
    }
    if seen_branches {
        parsed.branches = Some(branches);
    }
    if seen_bill_type {
        parsed.bill_type = bill_type;
    }
    parsed
}

pub async fn get_mahasang_handler(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let filter_req = parse_mahasang_request_from_query_string(req.query_string());
    let claims = req.extensions().get::<Claims>().cloned();
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let instance_id = cache.instance_id();
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_mahasang_branch_scope(&caller, &filter_req, &cache.report_index)
        {
            return denied;
        }
        (
            instance_id,
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let today = crate::dashboard_statistics::current_date();
    let mut ymd_buf = SmallVec::<[u8; 16]>::new();
    ymd_buf.extend_from_slice(&(today.date.year as i32).to_le_bytes());
    ymd_buf.extend_from_slice(&today.date.month.to_le_bytes());
    ymd_buf.extend_from_slice(&today.date.day.to_le_bytes());
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/mahasang/v11",
        &ymd_buf,
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/mahasang/get", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }
    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let req_c = req.clone();
    let s_data_c = Arc::clone(&s_data);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let resp = run_mahasang_with_active_context(
                &req_c,
                &s_data_c,
                &filter_req,
                Some(&users),
                |caller, index, aliases, settings, active_ctx| {
                    compute_mahasang_report_with_context(
                        &filter_req,
                        caller,
                        index,
                        aliases,
                        settings,
                        active_ctx,
                    )
                },
            )
            .await;
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn post_mahasang_export_handler(
    req: HttpRequest,
    body: Option<web::Json<serde_json::Value>>,
    fmt_query: web::Query<ExportFormatQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let payload: MahasangExportRequest = match body.map(|b| b.into_inner()) {
        None => MahasangExportRequest::default(),
        Some(raw) => {
            if raw.get("filters").is_some_and(serde_json::Value::is_object) {
                match serde_json::from_value(raw) {
                    Ok(p) => p,
                    Err(e) => {
                        return HttpResponse::BadRequest().json(serde_json::json!({
                            "success": false,
                            "code": "INVALID_FILTERS",
                            "message": format!("Invalid mahasang export filters: {e}")
                        }));
                    }
                }
            } else {
                let format = raw
                    .get("format")
                    .and_then(serde_json::Value::as_str)
                    .map(String::from);
                let visible_columns = raw
                    .get("visibleColumns")
                    .and_then(|v| serde_json::from_value::<Vec<String>>(v.clone()).ok());
                let filters: MahasangReportRequest = match serde_json::from_value(raw) {
                    Ok(f) => f,
                    Err(e) => {
                        return HttpResponse::BadRequest().json(serde_json::json!({
                            "success": false,
                            "code": "INVALID_FILTERS",
                            "message": format!("Invalid mahasang export filters: {e}")
                        }));
                    }
                };
                MahasangExportRequest {
                    filters,
                    visible_columns,
                    format,
                }
            }
        }
    };
    let fmt = match parse_export_format(
        payload.format.as_deref().or(fmt_query.format.as_deref()),
        false,
    ) {
        Ok(f) => f,
        Err(e) => return export_result_to_response(Err(e)),
    };
    let claims = req.extensions().get::<Claims>().cloned();
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        if let Some(denied) =
            enforce_mahasang_branch_scope(&caller, &payload.filters, &cache.report_index)
        {
            return denied;
        }
    }
    let (rows, summary, _) = run_mahasang_with_active_context(&req, &s_data, &payload.filters, Some(&users), |caller, index, aliases, settings, active_ctx| {
        build_mahasang_rows_with_context(&payload.filters, caller, index, aliases, settings, active_ctx)
    })
    .await;
    let visible = payload.visible_columns;
    let res = web::block(move || export_mahasang(fmt, &rows, &summary, visible.as_deref()))
        .await
        .unwrap_or_else(|e| Err(ExportError::GenerationFailed(e.to_string())));
    export_result_to_response(res)
}

const MEMBER_TX_RESOURCES: &[ResourceName] = &[
    ResourceName::SettingResource,
    ResourceName::BranchResource,
    ResourceName::BillResource,
    ResourceName::VehicleResource,
    ResourceName::MemberResource,
    ResourceName::VehicleHistoryResource,
];

#[derive(Clone, PartialEq, Eq, Hash)]
struct CallerScopeKey {
    is_super_admin: bool,
    all_branches: bool,
    is_admin: bool,
    tenant_sangh_branch: Option<String>,
    assigned_branch_lower: Option<String>,
    allowed_branch_ids: Vec<String>,
}

impl CallerScopeKey {
    fn from_caller(caller: &CallerBranchContext) -> Self {
        Self {
            is_super_admin: caller.is_super_admin,
            all_branches: caller.all_branches,
            is_admin: caller.is_admin,
            tenant_sangh_branch: caller.tenant_sangh_branch.clone(),
            assigned_branch_lower: caller.assigned_branch_lower.clone(),
            allowed_branch_ids: caller.allowed_branch_ids.clone(),
        }
    }
}

type MemberTxCacheKey = (u64, CallerScopeKey, TenantContext, u64, u64);
static MEMBER_TX_PREBUILT_CACHE: OnceLock<
    ParkingRwLock<FxHashMap<MemberTxCacheKey, Arc<PrebuiltMemberTransactionsData>>>,
> = OnceLock::new();

fn get_or_build_member_tx_prebuilt(
    cache: &crate::cache::Cache,
    derived: &narayani_storage::DerivedReadIndexes,
    caller: &CallerBranchContext,
    tenant_ctx: &TenantContext,
) -> Arc<PrebuiltMemberTransactionsData> {
    let ver_hash = derived.resources_version_hash(MEMBER_TX_RESOURCES);
    let assign_ver = cache.member_number_assignments_version();
    let key: MemberTxCacheKey = (
        cache.instance_id(),
        CallerScopeKey::from_caller(caller),
        tenant_ctx.clone(),
        ver_hash,
        assign_ver,
    );
    let lock = MEMBER_TX_PREBUILT_CACHE.get_or_init(|| ParkingRwLock::new(FxHashMap::default()));
    if let Some(hit) = lock.read().get(&key) {
        return Arc::clone(hit);
    }

    let members = cache
        .read_all_scoped(ResourceName::MemberResource, tenant_ctx)
        .unwrap_or_default();
    let vehicles = cache
        .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
        .unwrap_or_default();
    let histories = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default();
    let latest_plate_index = derived.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
    let built = Arc::new(build_prebuilt_member_transactions(
        caller,
        &cache.report_index,
        &derived.vehicle_aliases,
        &members,
        &vehicles,
        Some(latest_plate_index),
        &histories,
        Some(&cache.member_number_assignments),
    ));
    let mut guard = lock.write();
    if guard.len() >= 32 {
        guard.clear();
    }
    guard.insert(key, Arc::clone(&built));
    built
}

pub async fn search_member_transactions_handler(
    req: HttpRequest,
    query: web::Query<MemberSearchQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::SettingResource,
            ResourceName::BranchResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    crate::views::ensure_all_billed_member_numbers_assigned(&s_data).await;
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/member-transactions/search/v3",
        b"",
        &req,
    );
    let etag_owned = unsafe { std::str::from_utf8_unchecked(&etag_stack) }.to_owned();
    let cache_key = (instance_id, "reports/member-transactions/search", etag_hash);
    if let Some((hit, _gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        if let Some(bytes) = hit.bytes {
            return HttpResponse::Ok()
                .content_type("application/json")
                .body(bytes);
        }
    }
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let q = query.into_inner();
    let s_data_c = Arc::clone(&s_data);
    let (entry, _gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let resp = {
                let cache = s_data_c.cache.read().await;
                let prebuilt =
                    get_or_build_member_tx_prebuilt(&cache, &derived, &caller, &tenant_ctx);
                let histories = cache
                    .read_all(ResourceName::VehicleHistoryResource)
                    .unwrap_or_default();
                search_member_transactions_prebuilt(&q, &prebuilt, &histories)
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    HttpResponse::Ok()
        .content_type("application/json")
        .body(entry.bytes.unwrap_or_default())
}

pub async fn get_member_transactions_handler(
    req: HttpRequest,
    path: web::Path<String>,
    query: web::Query<MemberTransactionsQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let vehicle_key = path.into_inner();
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::SettingResource,
            ResourceName::BranchResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    crate::views::ensure_all_billed_member_numbers_assigned(&s_data).await;
    let (instance_id, derived, assign_ver, tenant_ctx, caller) = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        (
            cache.instance_id(),
            cache.derived_snapshot(),
            cache.member_number_assignments_version(),
            tenant_ctx,
            caller,
        )
    };
    let (etag_hash, etag_stack, canon) = report_etag_and_canon(
        &derived,
        assign_ver,
        &caller,
        &tenant_ctx,
        b"reports/member-transactions/v6",
        vehicle_key.as_bytes(),
        &req,
    );
    let etag_str = unsafe { std::str::from_utf8_unchecked(&etag_stack) };
    if if_none_match_matches(&req, etag_str) {
        return bytes_response_with_cache_control_req(
            &req,
            etag_str,
            "private, no-cache",
            Bytes::new(),
            None,
        );
    }
    let cache_key = (instance_id, "reports/member-transactions/detail", etag_hash);
    if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon) {
        return bytes_response_with_cache_control_req(
            &req,
            &hit.etag,
            "private, no-cache",
            hit.bytes.unwrap_or_default(),
            gz.as_ref(),
        );
    }
    let etag_owned = etag_str.to_owned();
    let canon_bytes = Bytes::copy_from_slice(&canon);
    let q = query.into_inner();
    let s_data_c = Arc::clone(&s_data);
    let derived_c = Arc::clone(&derived);
    let (entry, gz) = reports_sf()
        .do_work(cache_key, || async move {
            if let Some((hit, gz)) = reports_bytes_cache().get_verified(&cache_key, &canon_bytes) {
                return (hit, gz);
            }
            let resp = {
                let cache = s_data_c.cache.read().await;
                let prebuilt =
                    get_or_build_member_tx_prebuilt(&cache, &derived_c, &caller, &tenant_ctx);
                let histories = cache
                    .read_all(ResourceName::VehicleHistoryResource)
                    .unwrap_or_default();
                let latest_plate_index =
                    derived_c.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
                let use_vri = cache.is_vehicles_index_fresh();
                let vehicles_fallback = if use_vri {
                    Vec::new()
                } else {
                    cache
                        .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
                        .unwrap_or_default()
                };
                compute_member_transactions_prebuilt(
                    &vehicle_key,
                    &q,
                    &caller,
                    &cache.report_index,
                    &derived_c.vehicle_aliases,
                    &prebuilt,
                    use_vri.then_some(&derived_c.vehicle_read_index),
                    cache.cache.get(&ResourceName::VehicleResource),
                    &vehicles_fallback,
                    Some(latest_plate_index),
                    &histories,
                    true,
                )
            };
            let bytes = with_scratch_buf(|buf| {
                let _ = serde_json::to_writer(&mut *buf, &resp);
                Bytes::copy_from_slice(buf)
            });
            reports_bytes_cache().insert_bytes_verified(
                cache_key,
                canon_bytes,
                etag_owned,
                bytes,
                0,
            )
        })
        .await;
    bytes_response_with_cache_control_req(
        &req,
        &entry.etag,
        "private, no-cache",
        entry.bytes.unwrap_or_default(),
        gz.as_ref(),
    )
}

pub async fn export_member_transactions_handler(
    req: HttpRequest,
    path: web::Path<String>,
    fmt_query: web::Query<ExportFormatQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let fmt = match parse_export_format(fmt_query.format.as_deref(), false) {
        Ok(f) => f,
        Err(e) => return export_result_to_response(Err(e)),
    };
    let vehicle_key = path.into_inner();
    let claims = req.extensions().get::<Claims>().cloned();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::SettingResource,
            ResourceName::BranchResource,
            ResourceName::BillResource,
            ResourceName::VehicleResource,
            ResourceName::MemberResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;
    let users = load_users_for_reports(&s_data).await;
    ensure_reports_fresh_if_dirty(&s_data).await;
    crate::views::ensure_all_billed_member_numbers_assigned(&s_data).await;
    let data = {
        let cache = s_data.cache.read().await;
        let tenant_ctx =
            crate::actions::resolve_request_tenant_context_from_cache(&req, &cache, None);
        let caller = resolve_report_caller(&req, &cache, &tenant_ctx, claims.as_ref(), &users);
        let derived = cache.derived_snapshot();
        let prebuilt = get_or_build_member_tx_prebuilt(&cache, &derived, &caller, &tenant_ctx);
        let histories = cache
            .read_all(ResourceName::VehicleHistoryResource)
            .unwrap_or_default();
        let latest_plate_index =
            derived.history_latest_for_tenant(caller.tenant_sangh_branch.as_deref());
        let use_vri = cache.is_vehicles_index_fresh();
        let vehicles_fallback = if use_vri {
            Vec::new()
        } else {
            cache
                .read_all_scoped(ResourceName::VehicleResource, &tenant_ctx)
                .unwrap_or_default()
        };
        compute_member_transactions_prebuilt(
            &vehicle_key,
            &MemberTransactionsQuery {
                page: Some(1),
                page_size: Some(200),
            },
            &caller,
            &cache.report_index,
            &derived.vehicle_aliases,
            &prebuilt,
            use_vri.then_some(&derived.vehicle_read_index),
            cache.cache.get(&ResourceName::VehicleResource),
            &vehicles_fallback,
            Some(latest_plate_index),
            &histories,
            false,
        )
    };
    let res = web::block(move || export_member_transactions(fmt, &data))
        .await
        .unwrap_or_else(|e| Err(ExportError::GenerationFailed(e.to_string())));
    export_result_to_response(res)
}

pub fn configure_routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/filter-options", web::get().to(get_filter_options_handler))
        .route("/income", web::get().to(get_income_report_handler))
        .route("/income/export", web::get().to(export_income_report_handler))
        .route("/fee-head-wise", web::get().to(get_fee_head_wise_handler))
        .route(
            "/fee-head-wise/export",
            web::get().to(export_fee_head_wise_handler),
        )
        .route(
            "/vehicle-category",
            web::get().to(get_vehicle_category_handler),
        )
        .route(
            "/vehicle-category/export",
            web::get().to(export_vehicle_category_handler),
        )
        .route("/mahasang", web::post().to(post_mahasang_handler))
        .route("/mahasang", web::get().to(get_mahasang_handler))
        .route(
            "/mahasang/export",
            web::post().to(post_mahasang_export_handler),
        )
        .route(
            "/member-transactions/search",
            web::get().to(search_member_transactions_handler),
        )
        .route(
            "/member-transactions/{vehicle_key}/export",
            web::get().to(export_member_transactions_handler),
        )
        .route(
            "/member-transactions/{vehicle_key}",
            web::get().to(get_member_transactions_handler),
        );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use crate::auth::create_jwt_with_context;
    use crate::middleware::AuthMiddleware;
    use crate::roles::Roles;
    use actix_web::{http::StatusCode, test as actix_test, App};
    use serde_json::json;

    async fn seeded_report_server() -> (web::Data<Arc<ServerData>>, String, String) {
        let mut mock_db = MockDbState::default();
        mock_db.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({ "id": "3", "name": "चितवन", "BranchCode": "CIT" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(7),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "7",
                    "name": "Chitwan Staff",
                    "email": "chitwan@test.com",
                    "branchId": "3",
                    "branchName": null
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "116",
                    "feeHead": "सदस्यता शुल्क",
                    "fiscalYear": "2082/2083",
                    "displayOrder": 1
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::VehicleCategoryResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(json!({ "category": "ट्रक", "vehicle_types": ["10 pangree"] })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V-CURR",
                    "VehicleNumber": "Province-3-01-23-KHA-5555",
                    "VehicleType": "10 pangree",
                    "previousVehicleIds": ["V-OLD"],
                    "previousVehicleNumbers": ["Na-1-KA-1111"],
                    "Owners": [{ "Name": "Ram", "Phone": "9800000001" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "vehicleId": "V-CURR",
                    "vehicleNumber": "Province-3-01-23-KHA-5555",
                    "memberNumber": "MEM-101"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(201),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "paidAt": "2026-11-10T10:00:00Z",
                    "billingDate": "2026-11-10",
                    "periodStart": "2026-11-10",
                    "periodEnd": "2026-12-10",
                    "status": null,
                    "billingType": null,
                    "branch": { "id": "3", "name": "चितवन", "BranchCode": "CIT" },
                    "vehicle": { "id": "V-OLD", "vehicleNumber": "Na-1-KA-1111", "vehicleType": "10 pangree" },
                    "customerName": "=1+1",
                    "fiscalYear": "2082/2083",
                    "total": 2500,
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 2000 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(202),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "paidAt": "2026-11-12T10:00:00Z",
                    "billingDate": "2026-11-12",
                    "periodStart": "2026-11-12",
                    "periodEnd": "2026-12-12",
                    "status": "PAID",
                    "billingType": "GENERAL",
                    "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                    "vehicle": { "id": "V-OTHER", "vehicleNumber": "BA-01-KHA-9999", "vehicleType": "" },
                    "fiscalYear": "2082/2083",
                    "total": 500,
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 500 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(mock_db).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let admin_tok = create_jwt_with_context(
            "superadmin@narayanisangh.com",
            &Roles::SuperAdmin,
            Some(1),
            Some("SuperAdmin".into()),
            None,
        )
        .unwrap();
        let staff_tok = create_jwt_with_context(
            "chitwan@test.com",
            &Roles::Operator,
            Some(7),
            Some("Staff".into()),
            None,
        )
        .unwrap();

        (s_data, admin_tok, staff_tok)
    }

    #[actix_web::test]
    async fn http_reports_endpoints_enforce_rbac_dates_aliases_and_exports() {
        let (s_data, admin_tok, staff_tok) = seeded_report_server().await;
        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/reports")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                        Roles::Operator,
                    ]))
                    .configure(configure_routes),
            ),
        )
        .await;

        // 1. Non-admin locked to assigned branch from UserResource.branchId -> BranchResource
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/reports/filter-options?branch=Main%20Branch&reportType=mahasang")
            .insert_header(("Authorization", format!("Bearer {staff_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = actix_test::read_body_json(resp).await;
        assert_eq!(body["branches"], json!(["चितवन"]));

        // 2. Inverted date range returns 200 OK with empty rows
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/reports/income?dateFrom=2026-12-01&dateTo=2026-11-01")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = actix_test::read_body_json(resp).await;
        assert_eq!(body["pagination"]["total"], 0);
        assert_eq!(body["rows"], json!([]));

        // 3. Income CSV export neutralizes `=1+1` formula injection
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/reports/income/export?format=csv")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = actix_test::read_body(resp).await;
        let csv_text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(csv_text.contains("'=1+1"));

        // 4. PDF export returns HTTP 501 Not Implemented JSON
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/reports/fee-head-wise/export?format=pdf")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);

        // 5. POST /mahasang resolves previous alias & overlaps interval
        let req = actix_test::TestRequest::post()
            .uri("/api/v1/reports/mahasang")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .set_json(json!({
                "dateBasis": "billingDate",
                "dateFrom": "2026-11-20",
                "dateTo": "2026-11-25",
                "vehicleTypes": []
            }))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = actix_test::read_body_json(resp).await;
        assert_eq!(body["summary"]["totalBills"], 2);
        assert_eq!(body["summary"]["totalMembership"], 2500.0);
        assert_eq!(body["summary"]["totalOther"], 500.0);

        // 6. Member transaction search + profile + export (xlsx)
        let req = actix_test::TestRequest::get()
            .uri("/api/v1/reports/member-transactions/search?q=MEM-101")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let arr: serde_json::Value = actix_test::read_body_json(resp).await;
        assert_eq!(arr.as_array().unwrap().len(), 1);

        let req = actix_test::TestRequest::get()
            .uri("/api/v1/reports/member-transactions/Province-3-01-23-KHA-5555/export?format=xlsx")
            .insert_header(("Authorization", format!("Bearer {admin_tok}")))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let xlsx_bytes = actix_test::read_body(resp).await;
        assert!(xlsx_bytes.starts_with(b"PK"));
    }

    #[actix_web::test]
    async fn test_filter_options_returns_singular_setting_fee_head_with_value_and_label_and_dedups_fallback() {
        let (s_data, admin_tok, _staff_tok) = seeded_report_server().await;
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::BillingRuleResource,
                148,
                DatabaseResource {
                    id: Some(148),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "resourceType": "FEE_HEAD",
                        "feeHeadId": "148",
                        "feeHead": "मासिक शुल्क",
                        "fiscalYear": "2083/84",
                        "displayOrder": 2
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            // Duplicate label under a second ID to check fallback deduplication
            cache.write(
                ResourceName::BillingRuleResource,
                216,
                DatabaseResource {
                    id: Some(216),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "resourceType": "FEE_HEAD",
                        "feeHeadId": "216",
                        "feeHead": "सदस्यता शुल्क",
                        "fiscalYear": "2082/2083",
                        "displayOrder": 3
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.ensure_reports_fresh();
        }

        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/reports")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                        Roles::Operator,
                    ]))
                    .configure(configure_routes),
            ),
        )
        .await;

        // 1. Without SettingResource.billing.arrears.monthlyPaid.feeHeadId: fallback deduplicates by label & ID
        let resp_fallback = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/reports/filter-options")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_fallback.status(), StatusCode::OK);
        let fallback_body: serde_json::Value = actix_test::read_body_json(resp_fallback).await;
        let fallback_heads = fallback_body["feeHeads"].as_array().unwrap();
        assert_eq!(fallback_heads.len(), 2);
        for item in fallback_heads {
            let obj = item.as_object().unwrap();
            assert_eq!(obj.len(), 2);
            assert!(obj.contains_key("value") && obj.contains_key("label"));
        }

        // 2. With SettingResource.billing.arrears.monthlyPaid.feeHeadId = "148": returns single { value, label }
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::SettingResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(json!({
                        "billing": {
                            "arrears": {
                                "monthlyPaid": {
                                    "enabled": true,
                                    "fiscalYear": "2083/84",
                                    "feeHeadId": "148"
                                },
                                "paidExpired": {
                                    "enabled": true,
                                    "billingRuleId": "12"
                                }
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        let resp_single = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri("/api/v1/reports/filter-options")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(resp_single.status(), StatusCode::OK);
        let single_body: serde_json::Value = actix_test::read_body_json(resp_single).await;
        assert_eq!(
            single_body["feeHeads"],
            json!([{ "value": "148", "label": "मासिक शुल्क" }])
        );
    }

    #[actix_web::test]
    async fn test_mahasang_deduplicates_multiple_bills_per_vehicle_and_applies_active_member_logic() {
        let mut mock_db = MockDbState::default();
        mock_db.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } },
                    "reports": { "mahasang": { "defaultVehicleTypes": [] } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN", "sanghBranch": "Loadboard sthaniya" })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "1",
                    "name": "LB Admin",
                    "email": "admin@lb.com",
                    "branchId": "1",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Vehicle 1: active in 2083/84 with 3 valid bills (2 MEMBERSHIP + 1 GENERAL) and history plate update
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "7001",
                    "VehicleNumber": "OLD-7001",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "Multi Bill Owner", "Phone": "9800007001" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-7001".to_string());
        let h_old = json!({ "VehicleId": "7001", "VehicleNumber": "OLD-7001" });
        let h_new = json!({ "VehicleId": "7001", "VehicleNumber": "LATEST-HIST-7001" });
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(501),
            Some(&h_old),
            Some(&h_new),
            None,
            None,
        );
        mock_db.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(701),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.701",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-11-01",
                    "periodStart": "2026-11-01",
                    "periodEnd": "2026-11-30",
                    "billingMonths": 1,
                    "total": 1000.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "7001", "vehicleNumber": "OLD-7001", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(702),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.702",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "ONLINE",
                    "billingDate": "2026-11-10",
                    "periodStart": "2026-12-01",
                    "periodEnd": "2027-01-31",
                    "billingMonths": 2,
                    "total": 2000.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "7001", "vehicleNumber": "OLD-7001", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 2000.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(703),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.703",
                    "billingType": "GENERAL",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-11-15",
                    "periodStart": "2026-11-15",
                    "periodEnd": "2026-11-15",
                    "billingMonths": 1,
                    "total": 500.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "7001", "vehicleNumber": "OLD-7001", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 500.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Vehicle 2: only billed in inactive FY 2081/82 -> excluded when viewing active FY 2083/84
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(502),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "7002",
                    "VehicleNumber": "INACTIVE-7002",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "Old FY Owner", "Phone": "9800007002" }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(704),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.704",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2081/82",
                    "status": "PAID",
                    "billingDate": "2024-11-01",
                    "total": 1000.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "7002", "vehicleNumber": "INACTIVE-7002", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Vehicle 3: only CANCELLED bill in 2083/84 -> excluded by default
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(503),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "7003",
                    "VehicleNumber": "CANCELLED-7003",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "Cancelled Owner", "Phone": "9800007003" }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(705),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.705",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "CANCELLED",
                    "billingDate": "2026-11-12",
                    "total": 1000.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "7003", "vehicleNumber": "CANCELLED-7003", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Vehicle 4: active in another tenant ("One Time Sthaniya") -> excluded for Loadboard sthaniya
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(504),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "7004",
                    "VehicleNumber": "OTHER-TENANT-7004",
                    "VehicleType": "Truck",
                    "sanghBranch": "One Time Sthaniya",
                    "Owners": [{ "Name": "Other Tenant Owner", "Phone": "9800007004" }]
                })),
                external_content: None,
                sangh_branch: Some("One Time Sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(706),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.706",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "billingDate": "2026-11-12",
                    "total": 1000.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "7004", "vehicleNumber": "OTHER-TENANT-7004", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000.0 }],
                    "sanghBranch": "One Time Sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("One Time Sthaniya".into()),
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(mock_db).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        let lb_tok = create_jwt_with_context(
            "admin@lb.com",
            &Roles::Admin,
            Some(1),
            Some("Admin".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/reports")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                        Roles::Operator,
                    ]))
                    .configure(configure_routes),
            ),
        )
        .await;

        // 1. POST /api/v1/reports/mahasang returns ONLY 1 deduplicated active vehicle row in 2083/84
        let post_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::post()
                    .uri("/api/v1/reports/mahasang")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .set_json(json!({ "fiscalYear": "2083/84" }))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(post_body["summary"]["totalBills"], 3);
        assert_eq!(post_body["summary"]["totalMembership"], 3000.0);
        assert_eq!(post_body["summary"]["totalOther"], 500.0);
        assert_eq!(post_body["pagination"]["total"], 1);
        let rows = post_body["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["vehicleNumber"], "LATEST-HIST-7001");
        assert_eq!(rows[0]["previousVehicleNumber"], "OLD-7001");
        assert_eq!(rows[0]["membershipIncome"], 3000.0);
        assert_eq!(rows[0]["otherIncome"], 500.0);
        assert_eq!(rows[0]["total"], 3500.0);
        assert_eq!(rows[0]["periodMonths"], 3);
        assert_eq!(rows[0]["periodStart"], "2026-11-01");
        assert_eq!(rows[0]["periodEnd"], "2027-01-31");
        assert_eq!(rows[0]["receiptNumber"], "MAIN.701");
        assert_eq!(rows[0]["ownerName"], "Multi Bill Owner");

        // 2. GET /api/v1/reports/mahasang matches POST
        let get_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/reports/mahasang?fiscalYear=2083/84")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert_eq!(get_body, post_body);

        // 3. POST /api/v1/reports/mahasang/export exports xlsx for the deduplicated active vehicle row
        let exp_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/reports/mahasang/export?format=xlsx")
                .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                .set_json(json!({ "filters": { "fiscalYear": "2083/84" }, "format": "xlsx" }))
                .to_request(),
        )
        .await;
        assert_eq!(exp_resp.status(), StatusCode::OK);
        let xlsx_bytes = actix_test::read_body(exp_resp).await;
        assert!(xlsx_bytes.starts_with(b"PK"));

        // 4. Mahasang & member-transactions.profile/search resolve latest plate;
        //    income, fee-head-wise, vehicle-category preserve historical vehicleNumber + currentVehicleNumber.
        let inc_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/reports/income?fiscalYear=2083/84")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert!(inc_body["rows"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["vehicleNumber"] == "OLD-7001"
                && r["currentVehicleNumber"] == "LATEST-HIST-7001"));

        let fhw_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/reports/fee-head-wise?fiscalYear=2083/84")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        let fhw_rows = fhw_body["rows"].as_array().unwrap();
        assert!(fhw_rows
            .iter()
            .filter(|r| r["status"] != "CANCELLED")
            .all(|r| r["vehicleNumber"] == "OLD-7001"
                && r["currentVehicleNumber"] == "LATEST-HIST-7001"));
        let cancelled_row = fhw_rows
            .iter()
            .find(|r| r["vehicleNumber"] == "CANCELLED-7003")
            .expect("BE-19 should retain CANCELLED receipt in fee-head-wise report");
        assert_eq!(cancelled_row["status"], "CANCELLED");
        assert_eq!(cancelled_row["totalAmount"], 0.0);

        let vc_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/reports/vehicle-category?fiscalYear=2083/84")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        assert!(vc_body["rows"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["vehicleNumber"] == "OLD-7001"
                && r["currentVehicleNumber"] == "LATEST-HIST-7001"));

        for q in ["OLD-7001", "LATEST-HIST-7001"] {
            let search_body: serde_json::Value = actix_test::read_body_json(
                actix_test::call_service(
                    &app,
                    actix_test::TestRequest::get()
                        .uri(&format!("/api/v1/reports/member-transactions/search?q={q}"))
                        .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                        .to_request(),
                )
                .await,
            )
            .await;
            let candidates = search_body.as_array().unwrap();
            assert_eq!(candidates.len(), 1, "search q={q}");
            assert_eq!(candidates[0]["vehicleNumber"], "LATEST-HIST-7001");

            let tx_body: serde_json::Value = actix_test::read_body_json(
                actix_test::call_service(
                    &app,
                    actix_test::TestRequest::get()
                        .uri(&format!("/api/v1/reports/member-transactions/{q}"))
                        .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                        .to_request(),
                )
                .await,
            )
            .await;
            assert_eq!(tx_body["profile"]["vehicleNumber"], "LATEST-HIST-7001");
            assert_eq!(tx_body["rows"].as_array().unwrap().len(), 2);
        }
    }

    #[actix_web::test]
    async fn test_mahasang_multi_change_vehicle_shows_single_row_first_bill_latest_plate_and_latest_owner() {
        let mut mock_db = MockDbState::default();
        mock_db.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } },
                    "reports": { "mahasang": { "defaultVehicleTypes": [] } }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN", "sanghBranch": "Loadboard sthaniya" })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "id": "1",
                    "name": "LB Admin",
                    "email": "admin@lb.com",
                    "branchId": "1",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // Two separate VehicleResource records linked via VehicleHistoryResource chains (OLD-8101 -> MID-8101 -> LATEST-8101)
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(601),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "8101",
                    "VehicleNumber": "OLD-8101",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "Old Vehicle Owner", "Phone": "9800008101" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-10-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(602),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "8102",
                    "VehicleNumber": "LATEST-8101",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Owners": [{ "Name": "Latest Vehicle Owner", "Phone": "9800008102" }]
                })),
                external_content: Some(json!({ "createdTime": "2026-11-18T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-8101".to_string());
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(601),
            Some(&json!({ "VehicleId": "8101", "VehicleNumber": "OLD-8101" })),
            Some(&json!({ "VehicleId": "8101", "VehicleNumber": "MID-8101" })),
            None,
            None,
        );
        chain.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(602),
            Some(&json!({ "VehicleId": "8101", "VehicleNumber": "MID-8101" })),
            Some(&json!({ "VehicleId": "8102", "VehicleNumber": "LATEST-8101" })),
            None,
            None,
        );
        mock_db.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        // 3 valid bills across all 3 plate versions
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(801),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.801",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-11-01",
                    "periodStart": "2026-11-01",
                    "periodEnd": "2026-11-30",
                    "billingMonths": 1,
                    "total": 1000.0,
                    "customerName": "Old Bill Customer",
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "8101", "vehicleNumber": "OLD-8101", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1000.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(802),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.802",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "ONLINE",
                    "billingDate": "2026-11-10",
                    "periodStart": "2026-12-01",
                    "periodEnd": "2026-12-31",
                    "billingMonths": 1,
                    "total": 1500.0,
                    "customerName": "Mid Bill Customer",
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "8101", "vehicleNumber": "MID-8101", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 1500.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(803),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.803",
                    "billingType": "GENERAL",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "ONLINE",
                    "billingDate": "2026-11-20",
                    "periodStart": "2026-11-20",
                    "periodEnd": "2027-01-31",
                    "billingMonths": 1,
                    "total": 400.0,
                    "customerName": "Bill Three Customer",
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "8102", "vehicleNumber": "LATEST-8101", "vehicleType": "Truck" },
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 400.0 }],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(mock_db).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        let lb_tok = create_jwt_with_context(
            "admin@lb.com",
            &Roles::Admin,
            Some(1),
            Some("Admin".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/reports")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                        Roles::Operator,
                    ]))
                    .configure(configure_routes),
            ),
        )
        .await;

        let post_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::post()
                    .uri("/api/v1/reports/mahasang")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .set_json(json!({ "fiscalYear": "2083/84" }))
                    .to_request(),
            )
            .await,
        )
        .await;

        assert_eq!(post_body["pagination"]["total"], 1);
        assert_eq!(post_body["summary"]["totalBills"], 3);
        assert_eq!(post_body["summary"]["totalMembership"], 2500.0);
        assert_eq!(post_body["summary"]["totalOther"], 400.0);

        let row = &post_body["rows"][0];
        assert_eq!(row["receiptNumber"], "MAIN.801");
        assert_eq!(row["vehicleNumber"], "LATEST-8101");
        assert_eq!(row["ownerName"], "Latest Vehicle Owner");
        assert_eq!(row["membershipIncome"], 2500.0);
        assert_eq!(row["otherIncome"], 400.0);
        assert_eq!(row["total"], 2900.0);
        assert_eq!(row["periodMonths"], 2);
        assert_eq!(row["periodStart"], "2026-11-01");
        assert_eq!(row["periodEnd"], "2027-01-31");

        for q in ["OLD-8101", "MID-8101", "LATEST-8101", "MAIN.803"] {
            let search_body: serde_json::Value = actix_test::read_body_json(
                actix_test::call_service(
                    &app,
                    actix_test::TestRequest::post()
                        .uri("/api/v1/reports/mahasang")
                        .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                        .set_json(json!({ "fiscalYear": "2083/84", "search": q }))
                        .to_request(),
                )
                .await,
            )
            .await;
            assert_eq!(search_body["pagination"]["total"], 1, "search={q}");
            assert_eq!(search_body["rows"][0]["receiptNumber"], "MAIN.801");
            assert_eq!(search_body["rows"][0]["vehicleNumber"], "LATEST-8101");
            assert_eq!(search_body["rows"][0]["ownerName"], "Latest Vehicle Owner");
        }
    }

    #[actix_web::test]
    async fn test_fee_head_wise_http_keeps_fee_heads_constant_across_filters_and_changes_on_fy() {
        let mut mock_db = MockDbState::default();
        mock_db.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": { "active": "2083/84" }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        for (id, name, fy, status, order) in [
            (10, "Billed 83/84", "2083/84", "ACTIVE", 1),
            (11, "Unbilled 83/84", "2083/84", "ACTIVE", 2),
            (12, "Inactive 83/84", "2083/84", "INACTIVE", 3),
            (20, "Active 82/83", "2082/83", "ACTIVE", 1),
        ] {
            mock_db.seed(
                ResourceName::BillingRuleResource,
                DatabaseResource {
                    id: Some(id),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(json!({
                        "resourceType": "FEE_HEAD",
                        "feeHeadId": id.to_string(),
                        "name": name,
                        "fiscalYear": fy,
                        "status": status,
                        "displayOrder": order,
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".into()),
                },
            );
        }
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.501",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2083/84",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-08-01",
                    "total": 1250.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "501", "vehicleNumber": "BA-1-PA-5001", "vehicleType": "Truck" },
                    "items": [
                        { "feeHeadId": "10", "title": "Billed 83/84", "amount": 1000.0 },
                        { "feeHeadId": "", "title": "Ad Hoc Unconfigured", "amount": 250.0 }
                    ],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(502),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.502",
                    "billingType": "MEMBERSHIP",
                    "fiscalYear": "2082/83",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2025-08-01",
                    "total": 600.0,
                    "branch": { "id": "1", "name": "Main Branch" },
                    "vehicle": { "id": "502", "vehicleNumber": "BA-1-PA-5002", "vehicleType": "Truck" },
                    "items": [
                        { "feeHeadId": "20", "title": "Active 82/83", "amount": 600.0 }
                    ],
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );

        let (s_data, _state) = create_mock_server_data_with_state(mock_db).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        let lb_tok = narayani_auth::create_jwt_with_tenant_context(
            "admin@lb.com",
            &Roles::Admin,
            Some(1),
            Some("Admin".into()),
            Some("Loadboard sthaniya".into()),
            Some("Loadboard sthaniya".into()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/reports")
                    .wrap(AuthMiddleware::with_roles(&[
                        Roles::User,
                        Roles::Admin,
                        Roles::Operator,
                    ]))
                    .configure(configure_routes),
            ),
        )
        .await;

        let expected_83 = json!([
            { "id": "10", "name": "Billed 83/84", "displayOrder": 1 },
            { "id": "11", "name": "Unbilled 83/84", "displayOrder": 2 }
        ]);
        for uri in [
            "/api/v1/reports/fee-head-wise",
            "/api/v1/reports/fee-head-wise?branch=Main%20Branch&feeHead=10&status=CANCELLED",
            "/api/v1/reports/fee-head-wise?dateFrom=2082-04-01&dateTo=2082-04-30",
            "/api/v1/reports/fee-head-wise?fiscalYear=2083/84&paymentMethod=ESEWA",
        ] {
            let body: serde_json::Value = actix_test::read_body_json(
                actix_test::call_service(
                    &app,
                    actix_test::TestRequest::get()
                        .uri(uri)
                        .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                        .to_request(),
                )
                .await,
            )
            .await;
            assert_eq!(body["configuredFeeHeads"], expected_83, "uri={uri}");
            assert_eq!(body["visibleFeeHeads"], expected_83, "uri={uri}");
        }

        let fy82_body: serde_json::Value = actix_test::read_body_json(
            actix_test::call_service(
                &app,
                actix_test::TestRequest::get()
                    .uri("/api/v1/reports/fee-head-wise?fiscalYear=2082/83")
                    .insert_header(("Authorization", format!("Bearer {lb_tok}")))
                    .to_request(),
            )
            .await,
        )
        .await;
        let expected_82 = json!([
            { "id": "20", "name": "Active 82/83", "displayOrder": 1 }
        ]);
        assert_eq!(fy82_body["configuredFeeHeads"], expected_82);
        assert_eq!(fy82_body["visibleFeeHeads"], expected_82);
    }
}
