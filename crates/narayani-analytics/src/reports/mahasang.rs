use super::common::{
    matches_payment_method_filter, matches_status_filter, paginate, round2, DateBasis,
    DateRangeFilter, PaginationMeta,
};
use super::filter_options::{build_user_filter_aliases, UserFilterAliases};
use super::income::receipt_matches_fee_head;
use super::rbac::CallerBranchContext;
use chrono::NaiveDate;
use narayani_core::{
    normalize_key, normalize_vehicle_number, normalize_vehicle_search, TenantContext,
};
use narayani_date::canonical_fiscal_year_short;
use narayani_plate::canonical_normalized_key;
use narayani_settings::AppSettings;
use narayani_storage::ReportIndex;
use narayani_vehicle_history::{
    pick_preferred_display_vehicle_number, VehicleAliasMap, VehicleHistoryLatestNumberIndex,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MahasangReportRequest {
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    pub fee_head: Option<String>,
    #[serde(default)]
    pub payment_method: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    pub vehicle_types: Option<Vec<String>>,
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub date_basis: Option<String>,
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
    pub membership_income: f64,
    pub other_income: f64,
    pub total: f64,
    pub period_months: i32,
    pub payment_method: String,
    pub billing_date: String,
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

fn plate_in_set(plate: &str, set: &HashSet<String>) -> bool {
    normalize_vehicle_number(plate).is_some_and(|n| set.contains(&n))
        || canonical_normalized_key(plate).is_some_and(|c| set.contains(&c))
}

fn canonical_or_norm_plate_key(plate: &str) -> Option<String> {
    let t = plate.trim();
    if t.is_empty() {
        return None;
    }
    canonical_normalized_key(t)
        .or_else(|| normalize_vehicle_number(t))
        .map(|k| format!("plate:{k}"))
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
    let t_norm = normalize_vehicle_number(t);
    if !plates.iter().any(|existing| {
        existing.eq_ignore_ascii_case(t)
            || (t_norm.is_some() && normalize_vehicle_number(existing) == t_norm)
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
    let effective_fy = fy_canon.or_else(|| {
        if !explicit_all_fy && req.date_from.is_none() && req.date_to.is_none() {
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
    let vt_set: Option<HashSet<String>> = if effective_vtypes.is_empty() {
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

    let candidate_tenant = ctx
        .tenant
        .and_then(|t| t.sangh_branch())
        .or_else(|| {
            (!caller.is_super_admin && !caller.all_branches)
                .then_some(caller.tenant_sangh_branch.as_deref())
                .flatten()
        });
    let cand_ids = index.candidate_ids_vec(candidate_tenant, effective_fy.as_deref(), None, None, None);
    let iter_receipts: Box<dyn Iterator<Item = &std::sync::Arc<narayani_storage::ProjectedReceipt>>> =
        match &cand_ids {
            Some(ids) => Box::new(ids.iter().filter_map(|id| index.receipts.get(id))),
            None => Box::new(index.receipts.values()),
        };

    let active_sets = match (
        ctx.active_db_ids_ref.or(ctx.active_db_ids.as_ref()),
        ctx.active_vehicle_ids_ref.or(ctx.active_vehicle_ids.as_ref()),
        ctx.active_plates_ref.or(ctx.active_plates.as_ref()),
    ) {
        (Some(a_db), Some(a_vids), Some(a_plates)) => Some((a_db, a_vids, a_plates)),
        _ => None,
    };

    let mut candidates: Vec<FilteredMahasangReceipt<'_>> = Vec::new();
    for r in iter_receipts {
        if !matches_status_filter(r, req.status.as_deref(), true) {
            continue;
        }
        if !matches_payment_method_filter(r, req.payment_method.as_deref()) {
            continue;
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
        if !caller.matches_receipt(r, eff_branch.as_deref()) {
            continue;
        }
        if let Some(ref um) = user_match {
            if !um.matches(r) {
                continue;
            }
        }
        if !receipt_matches_fee_head(r, req.fee_head.as_deref()) {
            continue;
        }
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
                    [raw_plate_candidate, r.vehicle_number.as_str()]
                        .into_iter()
                        .filter(|p| !p.is_empty())
                        .find_map(|p| {
                            normalize_vehicle_number(p)
                                .and_then(|n| m.get(&n))
                                .or_else(|| canonical_normalized_key(p).and_then(|c| m.get(&c)))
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
                std::borrow::Cow::Owned(normalize_key(resolved_vt))
            };
            if !set.contains(vt_norm_cow.as_ref()) {
                continue;
            }
        }

        let paid_total = if r.is_paid { round2(r.total_amount) } else { 0.0 };
        let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
        let membership_income = if !is_general { paid_total } else { 0.0 };
        let other_income = if is_general { paid_total } else { 0.0 };

        let mut identity_keys: Vec<String> = Vec::with_capacity(6);
        if let Some(pk) = canonical_or_norm_plate_key(&curr_vnum) {
            push_unique_identity_key(&mut identity_keys, pk);
        }
        if let Some(pk) = canonical_or_norm_plate_key(&r.vehicle_number) {
            push_unique_identity_key(&mut identity_keys, pk);
        }
        if let Some(db_id) = target_db_id.filter(|&id| id > 0) {
            push_unique_identity_key(&mut identity_keys, format!("db:{db_id}"));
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
            identity_keys.push(format!("rcpt:{}", r.receipt_id));
        }

        let first_date = r.billing_date.or(r.payment_date).or(r.period_start);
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
    let mut key_to_first_idx: HashMap<String, usize> = HashMap::with_capacity(candidates.len() * 2);
    for (i, cand) in candidates.iter().enumerate() {
        for key in &cand.identity_keys {
            if let Some(&first_idx) = key_to_first_idx.get(key) {
                uf.union(first_idx, i);
            } else {
                key_to_first_idx.insert(key.clone(), i);
            }
        }
    }

    let mut components: Vec<(usize, Vec<usize>)> = Vec::new();
    let mut root_to_comp: HashMap<usize, usize> = HashMap::new();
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
            period_months += r.billing_months;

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

        let latest_cand = &candidates[latest_cand_idx];
        let latest_r = latest_cand.r;
        let first_receipt_number = first_bill_cand_idx
            .map(|idx| candidates[idx].r.receipt_number.clone())
            .unwrap_or_else(|| latest_r.receipt_number.clone());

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

        let final_vnum_norm = normalize_vehicle_number(&final_vehicle_number);
        let mut by_first_order = comp_indices.clone();
        by_first_order.sort_by_key(|&i| candidates[i].first_rank);

        let previous_vehicle_number = by_first_order
            .iter()
            .filter_map(|&i| non_empty_trimmed_str(&candidates[i].r.vehicle_number))
            .find(|p| normalize_vehicle_number(p) != final_vnum_norm)
            .map(str::to_string)
            .or_else(|| {
                comp_indices
                    .iter()
                    .rev()
                    .flat_map(|&i| candidates[i].target_prev_numbers.iter().rev())
                    .find(|p| {
                        non_empty_trimmed_str(p).is_some()
                            && normalize_vehicle_number(p) != final_vnum_norm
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
            bill_count,
            all_receipt_numbers,
            all_notes,
            all_plates,
            row: MahasangRow {
                id: latest_r.receipt_id.to_string(),
                vehicle_number: final_vehicle_number,
                previous_vehicle_number,
                vehicle_type: final_vehicle_type,
                owner_name: final_owner_name,
                operator_name: final_operator_name,
                owner_phone: final_owner_phone,
                note: final_note,
                receipt_number: first_receipt_number,
                membership_income,
                other_income,
                total,
                period_months,
                payment_method: latest_r.payment_method.clone(),
                billing_date: latest_r.billing_date_str.clone(),
                period_start: earliest_start_str,
                period_end: latest_r.period_end_str.clone(),
                status: latest_r.status.clone(),
            },
        });
    }

    let mut matched: Vec<VehicleAggregate> = aggregates
        .into_iter()
        .filter(|agg| {
            let Some(ref sq) = search_q else {
                return true;
            };
            (!agg.row.vehicle_number.is_empty() && normalize_key(&agg.row.vehicle_number).contains(sq))
                || (!agg.row.previous_vehicle_number.is_empty()
                    && normalize_key(&agg.row.previous_vehicle_number).contains(sq))
                || agg
                    .all_plates
                    .iter()
                    .any(|p| !p.is_empty() && normalize_key(p).contains(sq))
                || (!agg.row.owner_name.is_empty() && normalize_key(&agg.row.owner_name).contains(sq))
                || (!agg.row.operator_name.is_empty()
                    && normalize_key(&agg.row.operator_name).contains(sq))
                || (!agg.row.owner_phone.is_empty()
                    && normalize_key(&agg.row.owner_phone).contains(sq))
                || (!agg.row.receipt_number.is_empty()
                    && normalize_key(&agg.row.receipt_number).contains(sq))
                || agg
                    .all_receipt_numbers
                    .iter()
                    .any(|rn| !rn.is_empty() && normalize_key(rn).contains(sq))
                || (!agg.row.vehicle_type.is_empty()
                    && normalize_key(&agg.row.vehicle_type).contains(sq))
                || (!agg.row.note.is_empty() && normalize_key(&agg.row.note).contains(sq))
                || agg
                    .all_notes
                    .iter()
                    .any(|n| !n.is_empty() && normalize_key(n).contains(sq))
                || search_plate.as_ref().is_some_and(|sp| {
                    (!agg.row.vehicle_number.is_empty()
                        && normalize_vehicle_search(&agg.row.vehicle_number).contains(sp))
                        || (!agg.row.previous_vehicle_number.is_empty()
                            && normalize_vehicle_search(&agg.row.previous_vehicle_number).contains(sp))
                        || agg
                            .all_plates
                            .iter()
                            .any(|p| !p.is_empty() && normalize_vehicle_search(p).contains(sp))
                })
        })
        .collect();

    matched.sort_by(|a, b| {
        b.latest_rank
            .1
            .cmp(&a.latest_rank.1)
            .then_with(|| b.latest_rank.3.cmp(&a.latest_rank.3))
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
