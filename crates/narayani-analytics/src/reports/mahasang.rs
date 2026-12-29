use super::common::{
    build_resolved_fee_head_names, candidate_branch_lower, fee_head_matches_caller_or_shared,
    is_receipt_cancelled_status, item_matches_fee_head_cross_fy, matches_payment_method_filter,
    matches_status_filter, paginate, resolve_fee_head_target_labels, round2,
    scan_candidate_receipts, DateBasis, DateRangeFilter, PaginationMeta,
};
use super::filter_options::{build_user_filter_aliases, UserFilterAliases};
use super::rbac::CallerBranchContext;
use chrono::{Datelike, NaiveDate};
use narayani_core::{
    normalize_key, normalize_key_cow, normalize_vehicle_number_cow, normalize_vehicle_search,
    normalize_vehicle_search_cow, TenantContext,
};
use narayani_date::canonical_fiscal_year_short;
use narayani_plate::canonical_normalized_key_stack;
use narayani_settings::AppSettings;
use narayani_storage::{FeeHeadDef, ReportIndex};
use narayani_vehicle_history::{
    pick_preferred_display_vehicle_number, VehicleAliasMap, VehicleHistoryLatestNumberIndex,
};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MahasangReportRequest {
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    #[serde(default)]
    pub branches: Option<Vec<String>>,
    #[serde(default)]
    pub user: Option<String>,
    pub fee_head: Option<String>,
    #[serde(default)]
    pub payment_method: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, rename = "billType")]
    pub bill_type: Option<String>,
    #[serde(default)]
    pub vehicle_types: Option<Vec<String>>,
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub date_basis: Option<String>,
    #[serde(default, rename = "sortBy")]
    pub sort_by: Option<String>,
    #[serde(default, rename = "sortDir")]
    pub sort_dir: Option<String>,
    pub search: Option<String>,
    pub page: Option<usize>,
    pub page_size: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MahasangSummary {
    pub total_bills: usize,
    pub total_membership: f64,
    pub total_other: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MahasangRow {
    pub id: String,
    pub vehicle_number: String,
    pub previous_vehicle_number: String,
    pub vehicle_type: String,
    pub owner_name: String,
    pub operator_name: String,
    pub owner_phone: String,
    pub note: String,
    pub receipt_number: String,
    #[serde(default)]
    pub branch_id: String,
    #[serde(default)]
    pub branch_name: String,
    pub membership_income: f64,
    pub other_income: f64,
    pub total: f64,
    pub period_months: i32,
    pub payment_method: String,
    pub billing_date: String,
    #[serde(default)]
    pub payment_date: String,
    #[serde(default)]
    pub created_at: String,
    pub period_start: String,
    pub period_end: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MahasangReportResponse {
    pub summary: MahasangSummary,
    pub rows: Vec<MahasangRow>,
    pub pagination: PaginationMeta,
}

#[derive(Default)]
pub struct MahasangActiveContext<'a> {
    pub tenant: Option<&'a TenantContext>,
    pub active_db_ids: Option<HashSet<i32>>,
    pub active_vehicle_ids: Option<HashSet<String>>,
    pub active_plates: Option<HashSet<String>>,
    pub active_db_ids_ref: Option<&'a HashSet<i32>>,
    pub active_vehicle_ids_ref: Option<&'a HashSet<String>>,
    pub active_plates_ref: Option<&'a HashSet<String>>,
    pub effective_fiscal_year: Option<String>,
    pub latest_plate_index: Option<&'a VehicleHistoryLatestNumberIndex>,
    pub valid_bill_cache_by_db_id: Option<&'a HashMap<i32, String>>,
    pub valid_bill_cache_by_vid: Option<&'a HashMap<String, String>>,
    pub valid_bill_cache_by_plate: Option<&'a HashMap<String, String>>,
    pub extra_users: Option<&'a [narayani_core::DatabaseResource]>,
}

struct VehicleAggregate {
    latest_rank: (Option<NaiveDate>, Option<NaiveDate>, Option<NaiveDate>, i32),
    earliest_rank: (bool, Option<NaiveDate>, i32),
    bill_count: usize,
    all_receipt_numbers: Vec<String>,
    all_notes: Vec<String>,
    all_plates: Vec<String>,
    row: MahasangRow,
}

struct DisjointSet {
    parent: Vec<usize>,
}

impl DisjointSet {
    fn new(len: usize) -> Self {
        Self {
            parent: (0..len).collect(),
        }
    }

    fn find(&mut self, mut x: usize) -> usize {
        while self.parent[x] != x {
            let gp = self.parent[self.parent[x]];
            self.parent[x] = gp;
            x = gp;
        }
        x
    }

    fn union(&mut self, a: usize, b: usize) {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra != rb {
            self.parent[rb] = ra;
        }
    }
}

struct FilteredMahasangReceipt<'a> {
    r: &'a narayani_storage::ProjectedReceipt,
    target_db_id: Option<i32>,
    target_owner_name: String,
    target_vehicle_type: String,
    target_prev_numbers: Vec<String>,
    from_history: Option<String>,
    from_cache_valid_bill: Option<String>,
    curr_vnum: String,
    receipt_is_active: bool,
    membership_income: f64,
    other_income: f64,
    latest_rank: (Option<NaiveDate>, Option<NaiveDate>, Option<NaiveDate>, i32),
    first_rank: (bool, Option<NaiveDate>, i32),
    identity_keys: Vec<String>,
}

fn non_empty_trimmed_str(s: &str) -> Option<&str> {
    let t = s.trim();
    (!t.is_empty() && t != "—").then_some(t)
}

#[inline]
fn plate_in_set(plate: &str, set: &HashSet<String>) -> bool {
    let norm_hit = normalize_vehicle_number_cow(plate)
        .is_some_and(|n| set.contains(n.as_ref()));
    if norm_hit {
        return true;
    }
    let mut stack_buf = [0u8; 32];
    canonical_normalized_key_stack(plate, &mut stack_buf).is_some_and(|c| set.contains(c))
}

#[inline]
fn canonical_or_norm_plate_key(plate: &str) -> Option<String> {
    let t = plate.trim();
    if t.is_empty() {
        return None;
    }
    let mut stack_buf = [0u8; 32];
    if let Some(canon) = canonical_normalized_key_stack(t, &mut stack_buf) {
        let mut out = String::with_capacity(6 + canon.len());
        out.push_str("plate:");
        out.push_str(canon);
        return Some(out);
    }
    normalize_vehicle_number_cow(t).map(|k| {
        let mut out = String::with_capacity(6 + k.len());
        out.push_str("plate:");
        out.push_str(k.as_ref());
        out
    })
}

fn push_unique_identity_key(keys: &mut Vec<String>, key: String) {
    if !keys.contains(&key) {
        keys.push(key);
    }
}

fn push_unique_plate(plates: &mut Vec<String>, plate: &str) {
    let t = plate.trim();
    if t.is_empty() || t == "—" {
        return;
    }
    let t_norm = normalize_vehicle_number_cow(t);
    if !plates.iter().any(|existing| {
        existing.eq_ignore_ascii_case(t)
            || (t_norm.is_some()
                && normalize_vehicle_number_cow(existing).as_deref() == t_norm.as_deref())
    }) {
        plates.push(t.to_string());
    }
}

pub fn build_mahasang_rows(
    req: &MahasangReportRequest,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    settings: &AppSettings,
) -> (Vec<MahasangRow>, MahasangSummary, bool) {
    build_mahasang_rows_with_context(
        req,
        caller,
        index,
        aliases,
        settings,
        &MahasangActiveContext::default(),
    )
}

pub fn build_mahasang_rows_with_context(
    req: &MahasangReportRequest,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    settings: &AppSettings,
    ctx: &MahasangActiveContext<'_>,
) -> (Vec<MahasangRow>, MahasangSummary, bool) {
    let dr = DateRangeFilter::parse(req.date_from.as_deref(), req.date_to.as_deref());
    if dr.invalid_range {
        return (Vec::new(), MahasangSummary::default(), true);
    }

    let basis = DateBasis::from_opt(req.date_basis.as_deref());
    let eff_branch = caller.effective_branch_lower(req.branch.as_deref());
    let multi_branches_norm: Option<Vec<String>> = {
        let mut raw_list: Vec<String> = Vec::new();
        let mut push_expanded = |tok: &str| {
            let norm = normalize_key(tok);
            if !norm.is_empty() && !raw_list.contains(&norm) {
                raw_list.push(norm.clone());
            }
            if let Some(def) = index.branches_by_name_lower.get(norm.as_str()) {
                if !def.id.is_empty() {
                    let id_l = def.id.to_ascii_lowercase();
                    if !raw_list.contains(&id_l) {
                        raw_list.push(id_l);
                    }
                }
                if !def.name_lower.is_empty() && !raw_list.contains(&def.name_lower) {
                    raw_list.push(def.name_lower.clone());
                }
            }
            if let Some(def) = index.branches_by_id.get(tok) {
                if !def.name_lower.is_empty() && !raw_list.contains(&def.name_lower) {
                    raw_list.push(def.name_lower.clone());
                }
                if !def.id.is_empty() {
                    let id_l = def.id.to_ascii_lowercase();
                    if !raw_list.contains(&id_l) {
                        raw_list.push(id_l);
                    }
                }
            }
        };
        if let Some(ref bs) = req.branches {
            for b in bs {
                for tok in b.split(',') {
                    let t = tok.trim();
                    if !t.is_empty() && !t.eq_ignore_ascii_case("all") {
                        push_expanded(t);
                    }
                }
            }
        } else if let Some(ref b) = req.branch {
            if b.contains(',') {
                for tok in b.split(',') {
                    let t = tok.trim();
                    if !t.is_empty() && !t.eq_ignore_ascii_case("all") {
                        push_expanded(t);
                    }
                }
            }
        }
        (!raw_list.is_empty()).then_some(raw_list)
    };
    let eff_branch_for_caller = if multi_branches_norm.is_some() && caller.is_admin {
        None
    } else {
        eff_branch.clone()
    };
    let explicit_all_fy = req
        .fiscal_year
        .as_deref()
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("all"));
    let fy_canon = req
        .fiscal_year
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(canonical_fiscal_year_short);
    let has_explicit_dates = req
        .date_from
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || req
            .date_to
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
    let effective_fy = fy_canon.or_else(|| {
        if !explicit_all_fy && !has_explicit_dates {
            ctx.effective_fiscal_year.clone()
        } else {
            None
        }
    });

    let effective_vtypes: Vec<String> = match &req.vehicle_types {
        Some(explicit) => explicit
            .iter()
            .map(|s| normalize_key(s))
            .filter(|s| !s.is_empty())
            .collect(),
        None => settings
            .reports
            .mahasang
            .resolve_default_vehicle_types()
            .into_iter()
            .map(|s| normalize_key(&s))
            .filter(|s| !s.is_empty())
            .collect(),
    };
    let vt_set: Option<FxHashSet<String>> = if effective_vtypes.is_empty() {
        None
    } else {
        Some(effective_vtypes.into_iter().collect())
    };

    let search_q = req
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(normalize_key);
    let search_plate = req
        .search
        .as_deref()
        .map(normalize_vehicle_search)
        .filter(|s| !s.is_empty());

    let user_match: Option<UserFilterAliases> = build_user_filter_aliases(
        req.user.as_deref(),
        index,
        ctx.extra_users.unwrap_or(&[]),
    );

    let req_status_is_cancelled = req
        .status
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| s.eq_ignore_ascii_case("CANCELLED") || s.eq_ignore_ascii_case("CANCELED"));
    let bill_type_filter = req
        .bill_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(|s| s.to_ascii_uppercase());
    let fee_head_filter = req
        .fee_head
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
    let fee_head_filter_norm = fee_head_filter.map(normalize_key);
    let caller_tenant = ctx.tenant.and_then(|t| t.sangh_branch());
    let scoped_fee_heads: Vec<&FeeHeadDef> = if fee_head_filter.is_some() {
        index
            .all_fee_heads
            .iter()
            .chain(index.fee_heads_by_fy.values().flat_map(|v| v.iter()))
            .filter(|fh| fee_head_matches_caller_or_shared(fh, caller, caller_tenant))
            .collect()
    } else {
        Vec::new()
    };
    let resolved_fh_names = build_resolved_fee_head_names(scoped_fee_heads.iter().copied());
    let fee_head_target_labels = match (fee_head_filter, fee_head_filter_norm.as_deref()) {
        (Some(fh), Some(fh_norm)) => {
            resolve_fee_head_target_labels(scoped_fee_heads.iter().copied(), fh, fh_norm)
        }
        _ => Vec::new(),
    };

    let candidate_tenant = ctx
        .tenant
        .and_then(|t| t.sangh_branch())
        .or_else(|| {
            (!caller.is_super_admin && !caller.all_branches)
                .then_some(caller.tenant_sangh_branch.as_deref())
                .flatten()
        });
    let cand_branch = candidate_branch_lower(caller, eff_branch_for_caller.as_deref(), index);
    let scan = scan_candidate_receipts(
        index,
        candidate_tenant,
        effective_fy.as_deref(),
        cand_branch,
        None,
        None,
    );

    let active_sets = if has_explicit_dates {
        None
    } else {
        match (
            ctx.active_db_ids_ref.or(ctx.active_db_ids.as_ref()),
            ctx.active_vehicle_ids_ref.or(ctx.active_vehicle_ids.as_ref()),
            ctx.active_plates_ref.or(ctx.active_plates.as_ref()),
        ) {
            (Some(a_db), Some(a_vids), Some(a_plates)) => Some((a_db, a_vids, a_plates)),
            _ => None,
        }
    };

    let mut candidates: Vec<FilteredMahasangReceipt<'_>> =
        Vec::with_capacity(scan.len_hint().min(4096));
    let mut ibuf = itoa::Buffer::new();
    for r in scan.into_iter() {
        if !req_status_is_cancelled && (r.is_ignored || is_receipt_cancelled_status(&r.status)) {
            continue;
        }
        if !matches_status_filter(r, req.status.as_deref(), true) {
            continue;
        }
        if !matches_payment_method_filter(r, req.payment_method.as_deref()) {
            continue;
        }
        if let Some(ref bt) = bill_type_filter {
            if !r.billing_type.trim().eq_ignore_ascii_case(bt) {
                continue;
            }
        }
        if let Some(ref fy) = effective_fy {
            if r.fiscal_year_canonical != *fy {
                continue;
            }
        }
        if let Some(tenant) = ctx.tenant {
            if !tenant.allows_branch(Some(&r.sangh_branch)) {
                continue;
            }
        }
        if !caller.matches_receipt(r, eff_branch_for_caller.as_deref()) {
            continue;
        }
        if let Some(ref b_list) = multi_branches_norm {
            let b_match = b_list.iter().any(|bn| {
                r.branch_name_lower == *bn
                    || (!r.branch_id.is_empty() && r.branch_id.eq_ignore_ascii_case(bn))
            });
            if !b_match {
                continue;
            }
        }
        if let Some(ref um) = user_match {
            if !um.matches(r) {
                continue;
            }
        }
        let paid_total = if let (Some(fh), Some(ref fh_norm)) =
            (fee_head_filter, &fee_head_filter_norm)
        {
            let mut matched_any = false;
            let mut matched_sum = 0.0f64;
            for item in &r.items {
                if item_matches_fee_head_cross_fy(
                    item,
                    fh,
                    fh_norm,
                    &fee_head_target_labels,
                    &resolved_fh_names,
                ) {
                    matched_any = true;
                    matched_sum += item.amount;
                }
            }
            if !matched_any {
                continue;
            }
            if r.is_paid {
                round2(matched_sum)
            } else {
                0.0
            }
        } else if r.is_paid {
            round2(r.total_amount)
        } else {
            0.0
        };
        // Spec: dateBasis == billingDate evaluates validity period interval overlap!
        if !dr.matches_receipt(r, basis, true) {
            continue;
        }

        let resolved = aliases.resolve(Some(r.vehicle_id.as_str()), Some(r.vehicle_number.as_str()));
        let target_db_id = resolved.as_ref().and_then(|res| res.target.db_id);
        let target_vid = resolved
            .as_ref()
            .map(|res| res.target.vehicle_id.as_str())
            .filter(|s| !s.is_empty());
        let vid_lookup =
            target_vid.or_else(|| (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()));
        let raw_plate_candidate = resolved
            .as_ref()
            .map(|res| res.target.vehicle_number.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(r.vehicle_number.as_str());

        let from_history = ctx.latest_plate_index.and_then(|idx| {
            idx.resolve_latest_vehicle_number(
                target_db_id,
                vid_lookup,
                (!raw_plate_candidate.is_empty()).then_some(raw_plate_candidate),
            )
            .or_else(|| {
                (!r.vehicle_number.is_empty() && r.vehicle_number != raw_plate_candidate)
                    .then(|| {
                        idx.resolve_latest_vehicle_number(
                            target_db_id,
                            vid_lookup,
                            Some(r.vehicle_number.as_str()),
                        )
                    })
                    .flatten()
            })
        });

        let from_cache_valid_bill: Option<&str> = target_db_id
            .and_then(|id| {
                ctx.valid_bill_cache_by_db_id
                    .and_then(|m| m.get(&id).map(String::as_str))
            })
            .or_else(|| {
                vid_lookup.and_then(|vid| {
                    ctx.valid_bill_cache_by_vid
                        .and_then(|m| m.get(vid).map(String::as_str))
                })
            })
            .or_else(|| {
                ctx.valid_bill_cache_by_plate.and_then(|m| {
                    let mut stack_buf = [0u8; 32];
                    [raw_plate_candidate, r.vehicle_number.as_str()]
                        .into_iter()
                        .filter(|p| !p.is_empty())
                        .find_map(|p| {
                            normalize_vehicle_number_cow(p)
                                .and_then(|n| m.get(n.as_ref()))
                                .or_else(|| {
                                    canonical_normalized_key_stack(p, &mut stack_buf)
                                        .and_then(|c| m.get(c))
                                })
                                .map(String::as_str)
                        })
                })
            });

        let curr_vnum = pick_preferred_display_vehicle_number(
            from_history,
            from_cache_valid_bill,
            (!raw_plate_candidate.is_empty()).then_some(raw_plate_candidate),
        )
        .unwrap_or_else(|| raw_plate_candidate.to_string());

        let receipt_is_active = if let Some((a_db, a_vids, a_plates)) = active_sets {
            let receipt_plate_in_active = (!r.vehicle_number_norm.is_empty()
                && a_plates.contains(&r.vehicle_number_norm))
                || (!r.canonical_plate.is_empty() && a_plates.contains(&r.canonical_plate));
            target_db_id.is_some_and(|id| a_db.contains(&id))
                || target_vid.is_some_and(|v| a_vids.contains(v))
                || (!r.vehicle_id.is_empty() && a_vids.contains(&r.vehicle_id))
                || (!curr_vnum.is_empty() && plate_in_set(&curr_vnum, a_plates))
                || (!raw_plate_candidate.is_empty()
                    && raw_plate_candidate != curr_vnum
                    && plate_in_set(raw_plate_candidate, a_plates))
                || receipt_plate_in_active
        } else {
            true
        };

        let resolved_vt = if !r.vehicle_type.is_empty() {
            r.vehicle_type.as_str()
        } else {
            resolved
                .as_ref()
                .map(|res| res.target.vehicle_type.as_str())
                .unwrap_or("")
        };
        if let Some(ref set) = vt_set {
            let vt_norm_cow = if resolved_vt == r.vehicle_type && !r.vehicle_type_norm.is_empty() {
                std::borrow::Cow::Borrowed(r.vehicle_type_norm.as_str())
            } else {
                normalize_key_cow(resolved_vt)
            };
            if !set.contains(vt_norm_cow.as_ref()) {
                continue;
            }
        }

        let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
        let membership_income = if !is_general { paid_total } else { 0.0 };
        let other_income = if is_general { paid_total } else { 0.0 };

        let mut identity_keys: Vec<String> = Vec::with_capacity(8);
        if let Some(pk) = canonical_or_norm_plate_key(&curr_vnum) {
            push_unique_identity_key(&mut identity_keys, pk);
        }
        if let Some(pk) = canonical_or_norm_plate_key(&r.vehicle_number) {
            push_unique_identity_key(&mut identity_keys, pk);
        }
        if !r.vehicle_uid.trim().is_empty() {
            push_unique_identity_key(
                &mut identity_keys,
                format!("uid:{}", r.vehicle_uid.trim().to_ascii_lowercase()),
            );
        }
        if let Some(db_id) = target_db_id.filter(|&id| id > 0) {
            let ds = ibuf.format(db_id);
            let mut k = String::with_capacity(3 + ds.len());
            k.push_str("db:");
            k.push_str(ds);
            push_unique_identity_key(&mut identity_keys, k);
        }
        if let Some(vid) = vid_lookup.map(str::trim).filter(|s| !s.is_empty() && *s != "0") {
            push_unique_identity_key(&mut identity_keys, format!("vid:{}", vid.to_ascii_lowercase()));
        }
        let r_vid_t = r.vehicle_id.trim();
        if !r_vid_t.is_empty() && r_vid_t != "0" {
            push_unique_identity_key(
                &mut identity_keys,
                format!("vid:{}", r_vid_t.to_ascii_lowercase()),
            );
        }
        for evid in &r.extra_vehicle_ids {
            let et = evid.trim();
            if !et.is_empty() && et != "0" {
                push_unique_identity_key(
                    &mut identity_keys,
                    format!("vid:{}", et.to_ascii_lowercase()),
                );
            }
        }

        let (target_owner_name, target_vehicle_type, target_prev_numbers) =
            if let Some(res) = resolved {
                let target = res.target;
                if let Some(pk) = canonical_or_norm_plate_key(&target.vehicle_number) {
                    push_unique_identity_key(&mut identity_keys, pk);
                }
                for p in &target.previous_vehicle_numbers {
                    if let Some(pk) = canonical_or_norm_plate_key(p) {
                        push_unique_identity_key(&mut identity_keys, pk);
                    }
                }
                for pid in &target.previous_vehicle_ids {
                    let pt = pid.trim();
                    if !pt.is_empty() && pt != "0" {
                        push_unique_identity_key(
                            &mut identity_keys,
                            format!("vid:{}", pt.to_ascii_lowercase()),
                        );
                    }
                }
                (
                    target.owner_name.clone(),
                    target.vehicle_type.clone(),
                    target.previous_vehicle_numbers.clone(),
                )
            } else {
                (String::new(), String::new(), Vec::new())
            };

        if identity_keys.is_empty() {
            let rs = ibuf.format(r.receipt_id);
            let mut k = String::with_capacity(5 + rs.len());
            k.push_str("rcpt:");
            k.push_str(rs);
            identity_keys.push(k);
        }

        let first_date = match basis {
            DateBasis::PaymentDate => r.payment_date.or(r.billing_date).or(r.period_start),
            DateBasis::BillingDate => r.billing_date.or(r.period_start).or(r.payment_date),
        };
        candidates.push(FilteredMahasangReceipt {
            r,
            target_db_id,
            target_owner_name,
            target_vehicle_type,
            target_prev_numbers,
            from_history: from_history.map(str::to_string),
            from_cache_valid_bill: from_cache_valid_bill.map(str::to_string),
            curr_vnum,
            receipt_is_active,
            membership_income,
            other_income,
            latest_rank: (r.period_end, r.billing_date, r.payment_date, r.receipt_id),
            first_rank: (first_date.is_none(), first_date, r.receipt_id),
            identity_keys,
        });
    }

    let mut uf = DisjointSet::new(candidates.len());
    let cand_vids: Vec<FxHashSet<String>> = candidates
        .iter()
        .map(|cand| {
            cand.identity_keys
                .iter()
                .filter_map(|k| k.strip_prefix("vid:").map(String::from))
                .collect()
        })
        .collect();
    let mut comp_vids: Vec<FxHashSet<String>> = cand_vids.clone();
    let mut key_to_indices: FxHashMap<String, Vec<usize>> =
        FxHashMap::with_capacity_and_hasher(candidates.len() * 2, Default::default());
    for (i, cand) in candidates.iter().enumerate() {
        for key in &cand.identity_keys {
            let is_plate_key = !key.starts_with("vid:")
                && !key.starts_with("db:")
                && !key.starts_with("uid:");
            let bucket = key_to_indices.entry(key.clone()).or_default();
            for &prev_idx in bucket.iter() {
                let ra = uf.find(prev_idx);
                let rb = uf.find(i);
                if ra == rb {
                    continue;
                }
                if is_plate_key
                    && !comp_vids[ra].is_empty()
                    && !comp_vids[rb].is_empty()
                    && !comp_vids[ra].iter().any(|v| comp_vids[rb].contains(v))
                {
                    continue;
                }
                uf.union(ra, rb);
                let new_root = uf.find(ra);
                let old_root = if new_root == ra { rb } else { ra };
                let moved = std::mem::take(&mut comp_vids[old_root]);
                comp_vids[new_root].extend(moved);
            }
            bucket.push(i);
        }
    }

    let mut components: Vec<(usize, Vec<usize>)> = Vec::with_capacity(candidates.len());
    let mut root_to_comp: FxHashMap<usize, usize> = FxHashMap::default();
    for i in 0..candidates.len() {
        let root = uf.find(i);
        if let Some(&comp_idx) = root_to_comp.get(&root) {
            components[comp_idx].1.push(i);
        } else {
            let comp_idx = components.len();
            root_to_comp.insert(root, comp_idx);
            components.push((root, vec![i]));
        }
    }

    let mut aggregates: Vec<VehicleAggregate> = Vec::with_capacity(components.len());
    for (_, comp_indices) in components {
        if active_sets.is_some()
            && !comp_indices
                .iter()
                .any(|&i| candidates[i].receipt_is_active)
        {
            continue;
        }

        let mut bill_count = 0usize;
        let mut membership_income = 0.0f64;
        let mut other_income = 0.0f64;
        let mut period_months = 0i32;
        let mut all_receipt_numbers: Vec<String> = Vec::new();
        let mut all_notes: Vec<String> = Vec::new();
        let mut all_plates: Vec<String> = Vec::new();

        let mut earliest_start: Option<NaiveDate> = None;
        let mut earliest_start_str = String::new();
        let mut latest_end: Option<NaiveDate> = None;
        let mut latest_cand_idx = comp_indices[0];
        let mut first_bill_cand_idx: Option<usize> = None;
        let mut latest_history_plate: Option<(&FilteredMahasangReceipt<'_>, &str)> = None;
        let mut latest_cache_valid_plate: Option<(&FilteredMahasangReceipt<'_>, &str)> = None;
        let mut best_target_owner: Option<((i32, (Option<NaiveDate>, Option<NaiveDate>, Option<NaiveDate>, i32)), &str)> = None;
        let mut latest_cust_owner: Option<((Option<NaiveDate>, Option<NaiveDate>, Option<NaiveDate>, i32), &str)> = None;

        for &idx in &comp_indices {
            let cand = &candidates[idx];
            let r = cand.r;
            bill_count += 1;
            membership_income = round2(membership_income + cand.membership_income);
            other_income = round2(other_income + cand.other_income);
            let is_one_day_span = matches!(
                (r.period_start, r.period_end),
                (Some(ps), Some(pe)) if pe <= ps || (pe - ps).num_days() <= 1
            );
            let bt_trim = r.billing_type.trim();
            let is_non_periodic = bt_trim.eq_ignore_ascii_case("ONE_TIME")
                || bt_trim.eq_ignore_ascii_case("ONETIME")
                || bt_trim.eq_ignore_ascii_case("GENERAL");
            let effective_months = if is_non_periodic || is_one_day_span {
                0
            } else {
                r.billing_months.max(0)
            };
            period_months += effective_months;
            if !is_non_periodic {
                if let (Some(ps), Some(pe)) = (r.period_start, r.period_end) {
                    if pe > ps && (pe - ps).num_days() > 1 {
                        if latest_end.is_none_or(|prev| pe > prev) {
                            latest_end = Some(pe);
                        }
                    }
                }
            }

            if !r.receipt_number.trim().is_empty() && !all_receipt_numbers.contains(&r.receipt_number)
            {
                all_receipt_numbers.push(r.receipt_number.clone());
            }
            if !r.note.trim().is_empty() && !all_notes.contains(&r.note) {
                all_notes.push(r.note.clone());
            }
            push_unique_plate(&mut all_plates, &cand.curr_vnum);
            push_unique_plate(&mut all_plates, &r.vehicle_number);
            for p in &cand.target_prev_numbers {
                push_unique_plate(&mut all_plates, p);
            }

            if let Some(new_start) = r.period_start {
                if (earliest_start.is_none_or(|prev| new_start < prev))
                    && !r.period_start_str.is_empty()
                {
                    earliest_start = Some(new_start);
                    earliest_start_str = r.period_start_str.clone();
                }
            } else if earliest_start_str.is_empty() && !r.period_start_str.is_empty() {
                earliest_start_str = r.period_start_str.clone();
            }

            if cand.latest_rank > candidates[latest_cand_idx].latest_rank {
                latest_cand_idx = idx;
            }
            if !r.receipt_number.trim().is_empty()
                && first_bill_cand_idx.is_none_or(|best| cand.first_rank < candidates[best].first_rank)
            {
                first_bill_cand_idx = Some(idx);
            }

            if let Some(hp) = cand.from_history.as_deref().and_then(non_empty_trimmed_str) {
                if latest_history_plate
                    .is_none_or(|(best_c, _)| cand.latest_rank > best_c.latest_rank)
                {
                    latest_history_plate = Some((cand, hp));
                }
            }
            if let Some(cp) = cand
                .from_cache_valid_bill
                .as_deref()
                .and_then(non_empty_trimmed_str)
            {
                if latest_cache_valid_plate
                    .is_none_or(|(best_c, _)| cand.latest_rank > best_c.latest_rank)
                {
                    latest_cache_valid_plate = Some((cand, cp));
                }
            }

            if let Some(owner) = non_empty_trimmed_str(&cand.target_owner_name) {
                let rank_key = (cand.target_db_id.unwrap_or(0), cand.latest_rank);
                if best_target_owner.is_none_or(|(best_k, _)| rank_key > best_k) {
                    best_target_owner = Some((rank_key, owner));
                }
            }
            if let Some(cust) = non_empty_trimmed_str(&r.customer_name) {
                if latest_cust_owner.is_none_or(|(best_k, _)| cand.latest_rank > best_k) {
                    latest_cust_owner = Some((cand.latest_rank, cust));
                }
            }
        }

        if let (Some(es), Some(le)) = (earliest_start, latest_end) {
            if le <= es {
                period_months = 0;
            } else if bill_count > 1 {
                let span_months = ((le.year() - es.year()) * 12
                    + (le.month() as i32 - es.month() as i32)
                    + i32::from(le.day() >= es.day()))
                .max(1);
                period_months = period_months.min(span_months);
            }
        }

        let latest_cand = &candidates[latest_cand_idx];
        let latest_r = latest_cand.r;
        let first_cand = first_bill_cand_idx
            .map(|idx| &candidates[idx])
            .unwrap_or(latest_cand);
        let first_r = first_cand.r;
        let first_receipt_number = first_r.receipt_number.clone();
        let first_billing_date = if !first_r.billing_date_str.is_empty() {
            first_r.billing_date_str.clone()
        } else {
            latest_r.billing_date_str.clone()
        };
        let first_payment_date = if !first_r.payment_date_str.is_empty() {
            first_r.payment_date_str.clone()
        } else {
            latest_r.payment_date_str.clone()
        };
        let first_created_at = if !first_r.created_at.is_empty() {
            first_r.created_at.clone()
        } else {
            latest_r.created_at.clone()
        };
        let rep_branch_id = if !first_r.branch_id.is_empty() {
            first_r.branch_id.clone()
        } else {
            latest_r.branch_id.clone()
        };
        let rep_branch_name = if !first_r.branch_name.is_empty() {
            first_r.branch_name.clone()
        } else {
            latest_r.branch_name.clone()
        };

        let final_vehicle_number = latest_history_plate
            .map(|(_, hp)| hp.to_string())
            .or_else(|| latest_cache_valid_plate.map(|(_, cp)| cp.to_string()))
            .or_else(|| {
                non_empty_trimmed_str(&latest_cand.curr_vnum).map(str::to_string)
            })
            .or_else(|| {
                comp_indices
                    .iter()
                    .filter_map(|&i| non_empty_trimmed_str(&candidates[i].curr_vnum))
                    .next()
                    .map(str::to_string)
            })
            .unwrap_or_default();

        let final_vnum_norm = normalize_vehicle_number_cow(&final_vehicle_number);
        let mut by_first_order = comp_indices.clone();
        by_first_order.sort_by_key(|&i| candidates[i].first_rank);

        let previous_vehicle_number = by_first_order
            .iter()
            .filter_map(|&i| non_empty_trimmed_str(&candidates[i].r.vehicle_number))
            .find(|p| normalize_vehicle_number_cow(p).as_deref() != final_vnum_norm.as_deref())
            .map(str::to_string)
            .or_else(|| {
                comp_indices
                    .iter()
                    .rev()
                    .flat_map(|&i| candidates[i].target_prev_numbers.iter().rev())
                    .find(|p| {
                        non_empty_trimmed_str(p).is_some()
                            && normalize_vehicle_number_cow(p).as_deref()
                                != final_vnum_norm.as_deref()
                    })
                    .cloned()
            })
            .unwrap_or_else(|| "—".to_string());

        let owner_from_final_plate = (!final_vehicle_number.is_empty())
            .then(|| aliases.resolve(None, Some(&final_vehicle_number)))
            .flatten()
            .and_then(|res| non_empty_trimmed_str(&res.target.owner_name).map(str::to_string));

        let final_owner_name = owner_from_final_plate
            .or_else(|| best_target_owner.map(|(_, o)| o.to_string()))
            .or_else(|| non_empty_trimmed_str(&latest_r.customer_name).map(str::to_string))
            .or_else(|| latest_cust_owner.map(|(_, c)| c.to_string()))
            .unwrap_or_default();

        let pick_latest_then_any =
            |extract: for<'r, 'd> fn(&'r FilteredMahasangReceipt<'d>) -> Option<&'r str>| -> String {
            if let Some(val) = extract(latest_cand) {
                return val.to_string();
            }
            let mut best: Option<(&(Option<NaiveDate>, Option<NaiveDate>, Option<NaiveDate>, i32), &str)> = None;
            for &i in &comp_indices {
                if let Some(val) = extract(&candidates[i]) {
                    if best.is_none_or(|(rk, _)| candidates[i].latest_rank > *rk) {
                        best = Some((&candidates[i].latest_rank, val));
                    }
                }
            }
            best.map(|(_, s)| s.to_string()).unwrap_or_default()
        };

        let final_vehicle_type = pick_latest_then_any(|c| {
            non_empty_trimmed_str(&c.r.vehicle_type)
                .or_else(|| non_empty_trimmed_str(&c.target_vehicle_type))
        });
        let final_operator_name =
            pick_latest_then_any(|c| non_empty_trimmed_str(&c.r.operator_name));
        let final_owner_phone = {
            let ph = pick_latest_then_any(|c| non_empty_trimmed_str(&c.r.customer_phone));
            if ph.is_empty() {
                "—".to_string()
            } else {
                ph
            }
        };
        let final_note = pick_latest_then_any(|c| {
            let t = c.r.note.trim();
            (!t.is_empty()).then_some(c.r.note.as_str())
        });

        let total = round2(membership_income + other_income);
        aggregates.push(VehicleAggregate {
            latest_rank: latest_cand.latest_rank,
            earliest_rank: first_cand.first_rank,
            bill_count,
            all_receipt_numbers,
            all_notes,
            all_plates,
            row: MahasangRow {
                id: ibuf.format(latest_r.receipt_id).to_string(),
                vehicle_number: final_vehicle_number,
                previous_vehicle_number,
                vehicle_type: final_vehicle_type,
                owner_name: final_owner_name,
                operator_name: final_operator_name,
                owner_phone: final_owner_phone,
                note: final_note,
                receipt_number: first_receipt_number,
                branch_id: rep_branch_id,
                branch_name: rep_branch_name,
                membership_income,
                other_income,
                total,
                period_months,
                payment_method: latest_r.payment_method.clone(),
                billing_date: first_billing_date,
                payment_date: first_payment_date,
                created_at: first_created_at,
                period_start: earliest_start_str,
                period_end: latest_r.period_end_str.clone(),
                status: latest_r.status.clone(),
            },
        });
    }

    let mut matched: Vec<VehicleAggregate> = if let Some(ref sq) = search_q {
        aggregates
            .into_iter()
            .filter(|agg| {
                (!agg.row.vehicle_number.is_empty()
                    && normalize_key_cow(&agg.row.vehicle_number).contains(sq))
                    || (!agg.row.previous_vehicle_number.is_empty()
                        && normalize_key_cow(&agg.row.previous_vehicle_number).contains(sq))
                    || agg
                        .all_plates
                        .iter()
                        .any(|p| !p.is_empty() && normalize_key_cow(p).contains(sq))
                    || (!agg.row.owner_name.is_empty()
                        && normalize_key_cow(&agg.row.owner_name).contains(sq))
                    || (!agg.row.operator_name.is_empty()
                        && normalize_key_cow(&agg.row.operator_name).contains(sq))
                    || (!agg.row.owner_phone.is_empty()
                        && normalize_key_cow(&agg.row.owner_phone).contains(sq))
                    || (!agg.row.receipt_number.is_empty()
                        && normalize_key_cow(&agg.row.receipt_number).contains(sq))
                    || agg
                        .all_receipt_numbers
                        .iter()
                        .any(|rn| !rn.is_empty() && normalize_key_cow(rn).contains(sq))
                    || (!agg.row.vehicle_type.is_empty()
                        && normalize_key_cow(&agg.row.vehicle_type).contains(sq))
                    || (!agg.row.note.is_empty() && normalize_key_cow(&agg.row.note).contains(sq))
                    || agg
                        .all_notes
                        .iter()
                        .any(|n| !n.is_empty() && normalize_key_cow(n).contains(sq))
                    || search_plate.as_ref().is_some_and(|sp| {
                        (!agg.row.vehicle_number.is_empty()
                            && normalize_vehicle_search_cow(&agg.row.vehicle_number).contains(sp))
                            || (!agg.row.previous_vehicle_number.is_empty()
                                && normalize_vehicle_search_cow(&agg.row.previous_vehicle_number)
                                    .contains(sp))
                            || agg.all_plates.iter().any(|p| {
                                !p.is_empty() && normalize_vehicle_search_cow(p).contains(sp)
                            })
                    })
            })
            .collect()
    } else {
        aggregates
    };

    let sort_asc = match req
        .sort_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(d) => d.eq_ignore_ascii_case("asc"),
        None => has_explicit_dates,
    };
    let sort_by = req.sort_by.as_deref().map(str::trim).unwrap_or("");
    matched.sort_by(|a, b| {
        if sort_by.eq_ignore_ascii_case("receiptNumber") {
            let ord = narayani_core::natural_cmp(&a.row.receipt_number, &b.row.receipt_number)
                .then_with(|| a.latest_rank.3.cmp(&b.latest_rank.3));
            if sort_asc { ord } else { ord.reverse() }
        } else if sort_asc {
            a.earliest_rank
                .0
                .cmp(&b.earliest_rank.0)
                .then_with(|| a.earliest_rank.1.cmp(&b.earliest_rank.1))
                .then_with(|| a.row.created_at.as_str().cmp(b.row.created_at.as_str()))
                .then_with(|| a.earliest_rank.2.cmp(&b.earliest_rank.2))
        } else {
            b.latest_rank
                .1
                .cmp(&a.latest_rank.1)
                .then_with(|| b.latest_rank.3.cmp(&a.latest_rank.3))
        }
    });

    let mut total_bills = 0usize;
    let mut total_mem = 0.0;
    let mut total_oth = 0.0;
    let rows: Vec<MahasangRow> = matched
        .into_iter()
        .map(|agg| {
            total_bills += agg.bill_count;
            total_mem += agg.row.membership_income;
            total_oth += agg.row.other_income;
            agg.row
        })
        .collect();

    let summary = MahasangSummary {
        total_bills,
        total_membership: round2(total_mem),
        total_other: round2(total_oth),
    };
    (rows, summary, false)
}

pub fn compute_mahasang_report(
    req: &MahasangReportRequest,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    settings: &AppSettings,
) -> MahasangReportResponse {
    compute_mahasang_report_with_context(
        req,
        caller,
        index,
        aliases,
        settings,
        &MahasangActiveContext::default(),
    )
}

pub fn compute_mahasang_report_with_context(
    req: &MahasangReportRequest,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    settings: &AppSettings,
    ctx: &MahasangActiveContext<'_>,
) -> MahasangReportResponse {
    let page = req.page.unwrap_or(1);
    let page_size = req.page_size.unwrap_or(25).clamp(1, 200);
    let (all_rows, summary, invalid) =
        build_mahasang_rows_with_context(req, caller, index, aliases, settings, ctx);
    if invalid {
        return MahasangReportResponse {
            summary: MahasangSummary::default(),
            rows: Vec::new(),
            pagination: PaginationMeta {
                page: page.max(1),
                page_size,
                total: 0,
                total_pages: 0,
            },
        };
    }
    let (rows, pagination) = paginate(&all_rows, page, page_size, 200);
    MahasangReportResponse {
        summary,
        rows,
        pagination,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use narayani_core::{DatabaseResource, ResourceName};
    use narayani_date::FiscalYearConfig;
    use serde_json::json;

    #[test]
    fn mahasang_fee_head_sum_excludes_cancelled_ignored_respects_date_basis_and_bypasses_active_buckets_on_dates() {
        let mut fy = FiscalYearConfig::from_settings(&[]);
        let mut idx = ReportIndex::new();
        let rules = vec![
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "10",
                    "name": "सदस्यता नविकरण",
                    "fiscalYear": "2083/84",
                    "status": "ACTIVE",
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "20",
                    "name": "जरिवाना",
                    "fiscalYear": "2083/84",
                    "status": "ACTIVE",
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        ];
        idx.rebuild_dimensions(
            std::iter::empty(),
            std::iter::empty(),
            rules.iter(),
            std::iter::empty(),
            &fy,
        );

        let bills = vec![
            // Cancelled bill with earliest date -> MUST NOT become first receipt_number or enter sums
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "CANCEL.1",
                    "billingType": "MEMBERSHIP",
                    "status": "CANCELLED",
                    "paymentDate": "2026-07-01",
                    "billingDate": "2026-07-01",
                    "periodStart": "2026-07-01",
                    "periodEnd": "2026-07-31",
                    "fiscalYear": "2082/83",
                    "branch": { "id": "3", "name": "चितवन" },
                    "vehicle": { "id": "V1", "vehicleNumber": "BA-1-PA-1111", "vehicleType": "Truck" },
                    "total": 9999.0,
                    "items": [{ "feeHeadId": "10", "title": "सदस्यता नविकरण", "amount": 9999.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            // Audit-ignored bill -> MUST NOT enter component
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "IGN.2",
                    "billingType": "MEMBERSHIP",
                    "status": "PAID",
                    "isIgnored": true,
                    "paymentDate": "2026-07-02",
                    "billingDate": "2026-07-02",
                    "periodStart": "2026-07-02",
                    "periodEnd": "2026-07-31",
                    "fiscalYear": "2082/83",
                    "branch": { "id": "3", "name": "चितवन" },
                    "vehicle": { "id": "V1", "vehicleNumber": "BA-1-PA-1111", "vehicleType": "Truck" },
                    "total": 5000.0,
                    "items": [{ "feeHeadId": "10", "title": "सदस्यता नविकरण", "amount": 5000.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            // Valid bill A: earlier billingDate (2026-07-10), later paymentDate (2026-07-25)
            // Contains feeHead 10 (stale title) = 1000 and feeHead 20 = 300, total = 1300
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "R.B_FIRST",
                    "billingType": "MEMBERSHIP",
                    "status": "PAID",
                    "paymentDate": "2026-07-25",
                    "billingDate": "2026-07-10",
                    "periodStart": "2026-07-10",
                    "periodEnd": "2026-08-10",
                    "fiscalYear": "2082/83",
                    "branch": { "id": "3", "name": "चितवन" },
                    "vehicle": { "id": "V1", "vehicleNumber": "BA-1-PA-1111", "vehicleType": "Truck" },
                    "total": 1300.0,
                    "items": [
                        { "feeHeadId": "10", "title": "पुरानो नाम", "amount": 1000.0 },
                        { "feeHeadId": "20", "title": "जरिवाना", "amount": 300.0 }
                    ],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            // Valid bill B: later billingDate (2026-07-20), earlier paymentDate (2026-07-15)
            // Contains feeHead 10 = 500 (GENERAL), total = 700
            DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "R.P_FIRST",
                    "billingType": "GENERAL",
                    "status": "PAID",
                    "paymentDate": "2026-07-15",
                    "billingDate": "2026-07-20",
                    "periodStart": "2026-07-20",
                    "periodEnd": "2026-09-20",
                    "fiscalYear": "2082/83",
                    "branch": { "id": "4", "name": "हेटौडा" },
                    "vehicle": { "id": "V1", "vehicleNumber": "BA-1-PA-1111", "vehicleType": "Truck" },
                    "total": 700.0,
                    "items": [
                        { "feeHeadId": "10", "title": "सदस्यता नविकरण", "amount": 500.0 },
                        { "feeHeadId": "20", "title": "जरिवाना", "amount": 200.0 }
                    ],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        ];
        for b in &bills {
            idx.upsert_bill(b, &mut fy);
        }

        let caller = CallerBranchContext {
            is_admin: true,
            tenant_sangh_branch: Some("Tenant A".into()),
            ..Default::default()
        };
        let aliases = VehicleAliasMap::default();
        let settings = AppSettings::default();

        // Active buckets exclude V1, effective_fiscal_year locks to 2083/84 —
        // explicit dateFrom/dateTo MUST bypass both so V1's 2082/83 bills are returned!
        let ctx = MahasangActiveContext {
            active_db_ids: Some(HashSet::new()),
            active_vehicle_ids: Some(HashSet::new()),
            active_plates: Some(HashSet::new()),
            effective_fiscal_year: Some("2083/84".into()),
            ..Default::default()
        };

        // 1. Filtered by edited fee head name, dateBasis=paymentDate, status=all
        let resp_pay = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                fee_head: Some("सदस्यता नविकरण".into()),
                date_basis: Some("paymentDate".into()),
                date_from: Some("2026-07-01".into()),
                date_to: Some("2026-07-31".into()),
                status: Some("all".into()),
                ..Default::default()
            },
            &caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_pay.summary.total_bills, 2);
        assert_eq!(resp_pay.summary.total_membership, 1000.0);
        assert_eq!(resp_pay.summary.total_other, 500.0);
        let row = &resp_pay.rows[0];
        assert_eq!(row.total, 1500.0);
        assert_eq!(row.receipt_number, "R.P_FIRST");
        assert_eq!(row.billing_date, "2026-07-20");
        assert_eq!(row.branch_id, "4");
        assert_eq!(row.branch_name, "हेटौडा");
        let row_json = serde_json::to_value(row).unwrap();
        assert_eq!(row_json["branchId"], "4");
        assert_eq!(row_json["branchName"], "हेटौडा");

        // 2. Same query with dateBasis=billingDate -> earliest bill flips to R.B_FIRST
        let resp_bill = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                fee_head: Some("10".into()),
                date_basis: Some("billingDate".into()),
                date_from: Some("2026-07-01".into()),
                date_to: Some("2026-07-31".into()),
                ..Default::default()
            },
            &caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_bill.rows.len(), 1);
        assert_eq!(resp_bill.rows[0].receipt_number, "R.B_FIRST");
        assert_eq!(resp_bill.rows[0].billing_date, "2026-07-10");
        assert_eq!(resp_bill.rows[0].branch_id, "3");
        assert_eq!(resp_bill.rows[0].branch_name, "चितवन");
        assert_eq!(resp_bill.rows[0].total, 1500.0);

        // 3. No fee_head filter -> full bill total (1300 + 700 = 2000)
        let resp_all = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                date_from: Some("2026-07-01".into()),
                date_to: Some("2026-07-31".into()),
                ..Default::default()
            },
            &caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_all.summary.total_membership, 1300.0);
        assert_eq!(resp_all.summary.total_other, 700.0);
        assert_eq!(resp_all.rows[0].total, 2000.0);
    }

    #[test]
    fn mahasang_supports_bill_type_empty_vehicle_types_cross_fy_fee_head_branch_id_and_payment_dates() {
        let mut fy = FiscalYearConfig::from_settings(&[]);
        let mut idx = ReportIndex::new();
        let branches = vec![DatabaseResource {
            id: Some(7),
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(json!({
                "id": "7",
                "name": "नयाँ नाम शाखा",
                "sanghBranch": "Tenant A"
            })),
            external_content: None,
            sangh_branch: Some("Tenant A".into()),
        }];
        let rules = vec![
            // FY 2082/83 head with EMPTY sangh_branch
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "10",
                    "name": "सदस्यता नविकरण",
                    "fiscalYear": "2082/83",
                    "status": "ACTIVE",
                    "sanghBranch": ""
                })),
                external_content: None,
                sangh_branch: None,
            },
            // FY 2083/84 head with DIFFERENT ID but same normalized label
            DatabaseResource {
                id: Some(42),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "42",
                    "name": "सदस्यता नविकरण",
                    "fiscalYear": "2083/84",
                    "status": "ACTIVE",
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        ];
        idx.rebuild_dimensions(
            branches.iter(),
            std::iter::empty(),
            rules.iter(),
            std::iter::empty(),
            &fy,
        );

        let bills = vec![
            // FY 2082/83 MEMBERSHIP bill, branch_id=7 with EMPTY branch_name, type=Bus
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "R-MEM-1",
                    "billingType": "MEMBERSHIP",
                    "status": "PAID",
                    "paidAt": "2026-07-10T08:15:00Z",
                    "billingDate": "2026-07-09",
                    "periodStart": "2026-07-09",
                    "periodEnd": "2026-08-09",
                    "fiscalYear": "2082/83",
                    "branch": { "id": "7", "name": "" },
                    "vehicle": { "id": "V1", "vehicleNumber": "BA-1-KA-1111", "vehicleType": "Bus" },
                    "total": 1200.0,
                    "items": [{ "feeHeadId": "10", "title": "पुरानो शीर्षक", "amount": 1000.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: Some(json!({ "createdTime": "2026-07-10T08:15:00Z" })),
                sangh_branch: Some("Tenant A".into()),
            },
            // FY 2083/84 GENERAL bill, different feeHeadId=42 (same label), branch_id=7 renamed branch_name, type=Car
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "R-GEN-2",
                    "billingType": "GENERAL",
                    "status": "PAID",
                    "paidAt": "2026-08-12T09:30:00Z",
                    "billingDate": "2026-08-11",
                    "periodStart": "2026-08-11",
                    "periodEnd": "2026-09-11",
                    "fiscalYear": "2083/84",
                    "branch": { "id": "7", "name": "पुरानो शाखा नाम" },
                    "vehicle": { "id": "V2", "vehicleNumber": "BA-2-KHA-2222", "vehicleType": "Car" },
                    "total": 700.0,
                    "items": [{ "feeHeadId": "42", "title": "पुरानो शीर्षक २", "amount": 500.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: Some(json!({ "createdTime": "2026-08-12T09:30:00Z" })),
                sangh_branch: Some("Tenant A".into()),
            },
        ];
        for b in &bills {
            idx.upsert_bill(b, &mut fy);
        }

        let mut settings = AppSettings::default();
        // Configure a tenant default that would exclude both Bus and Car if accidentally applied!
        settings.reports.mahasang.default_vehicle_types = vec!["Truck".to_string()];

        let staff_caller = CallerBranchContext {
            is_admin: false,
            tenant_sangh_branch: Some("Tenant A".into()),
            assigned_branch_id: Some("7".into()),
            assigned_branch_name: Some("नयाँ नाम शाखा".into()),
            assigned_branch_lower: Some(normalize_key("नयाँ नाम शाखा")),
            ..Default::default()
        };
        let aliases = VehicleAliasMap::default();

        // Verify serde deserialization of explicit empty vehicleTypes and billType
        let parsed: MahasangReportRequest = serde_json::from_value(json!({
            "vehicleTypes": [],
            "billType": "GENERAL",
            "feeHead": "10",
            "fiscalYear": "all"
        }))
        .unwrap();
        assert_eq!(parsed.vehicle_types, Some(vec![]));
        assert_eq!(parsed.bill_type.as_deref(), Some("GENERAL"));

        // 1. Explicit vehicleTypes=[] MUST bypass tenant default ["Truck"];
        //    feeHead="10" (empty sangh_branch in 2082/83) MUST match feeHeadId="42" in 2083/84;
        //    branch_id="7" MUST NOT be pruned even with empty/renamed branch_name.
        let ctx = MahasangActiveContext {
            tenant: Some(&TenantContext::tenant("Tenant A")),
            ..Default::default()
        };
        let resp_all_types = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                fiscal_year: Some("all".into()),
                fee_head: Some("10".into()),
                vehicle_types: Some(vec![]),
                ..Default::default()
            },
            &staff_caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_all_types.summary.total_bills, 2);
        assert_eq!(resp_all_types.summary.total_membership, 1000.0);
        assert_eq!(resp_all_types.summary.total_other, 500.0);
        let r1 = resp_all_types
            .rows
            .iter()
            .find(|r| r.receipt_number == "R-MEM-1")
            .unwrap();
        assert_eq!(r1.payment_date, "2026-07-10");
        assert_eq!(r1.created_at, "2026-07-10T08:15:00Z");
        let r1_json = serde_json::to_value(r1).unwrap();
        assert_eq!(r1_json["paymentDate"], "2026-07-10");
        assert_eq!(r1_json["createdAt"], "2026-07-10T08:15:00Z");

        // 2. billType=GENERAL returns only R-GEN-2
        let resp_gen = compute_mahasang_report_with_context(
            &parsed,
            &staff_caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_gen.summary.total_bills, 1);
        assert_eq!(resp_gen.rows[0].receipt_number, "R-GEN-2");
        assert_eq!(resp_gen.rows[0].total, 500.0);
        assert_eq!(resp_gen.rows[0].payment_date, "2026-08-12");

        // 3. billType=MEMBERSHIP returns only R-MEM-1; billType=all ignores filter
        let resp_mem = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                fiscal_year: Some("all".into()),
                bill_type: Some("membership".into()),
                vehicle_types: Some(vec![]),
                ..Default::default()
            },
            &staff_caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_mem.summary.total_bills, 1);
        assert_eq!(resp_mem.rows[0].receipt_number, "R-MEM-1");

        let resp_bt_all = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                fiscal_year: Some("all".into()),
                bill_type: Some("all".into()),
                vehicle_types: Some(vec![]),
                ..Default::default()
            },
            &staff_caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_bt_all.summary.total_bills, 2);

        // 4. vehicleTypes=None still falls back to tenant default ["Truck"] -> 0 rows
        let resp_default_vt = compute_mahasang_report_with_context(
            &MahasangReportRequest {
                fiscal_year: Some("all".into()),
                vehicle_types: None,
                ..Default::default()
            },
            &staff_caller,
            &idx,
            &aliases,
            &settings,
            &ctx,
        );
        assert_eq!(resp_default_vt.summary.total_bills, 0);
    }
}
