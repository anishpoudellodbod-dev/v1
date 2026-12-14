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
    earliest_start: Option<NaiveDate>,
    bill_count: usize,
    all_receipt_numbers: Vec<String>,
    all_notes: Vec<String>,
    row: MahasangRow,
}

fn non_empty_trimmed_str(s: &str) -> Option<&str> {
    let t = s.trim();
    (!t.is_empty() && t != "—").then_some(t)
}

fn plate_in_set(plate: &str, set: &HashSet<String>) -> bool {
    normalize_vehicle_number(plate).is_some_and(|n| set.contains(&n))
        || canonical_normalized_key(plate).is_some_and(|c| set.contains(&c))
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

    let mut by_vehicle: HashMap<String, VehicleAggregate> = HashMap::new();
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

        if let (Some(a_db), Some(a_vids), Some(a_plates)) = (
            ctx.active_db_ids_ref.or(ctx.active_db_ids.as_ref()),
            ctx.active_vehicle_ids_ref.or(ctx.active_vehicle_ids.as_ref()),
            ctx.active_plates_ref.or(ctx.active_plates.as_ref()),
        ) {
            let receipt_plate_in_active = (!r.vehicle_number_norm.is_empty()
                && a_plates.contains(&r.vehicle_number_norm))
                || (!r.canonical_plate.is_empty() && a_plates.contains(&r.canonical_plate));
            let is_active = target_db_id.is_some_and(|id| a_db.contains(&id))
                || target_vid.is_some_and(|v| a_vids.contains(v))
                || (!r.vehicle_id.is_empty() && a_vids.contains(&r.vehicle_id))
                || (!curr_vnum.is_empty() && plate_in_set(&curr_vnum, a_plates))
                || (!raw_plate_candidate.is_empty()
                    && raw_plate_candidate != curr_vnum
                    && plate_in_set(raw_plate_candidate, a_plates))
                || receipt_plate_in_active;
            if !is_active {
                continue;
            }
        }

        let curr_norm = if curr_vnum == r.vehicle_number && !r.vehicle_number_norm.is_empty() {
            Some(r.vehicle_number_norm.clone())
        } else {
            normalize_vehicle_number(&curr_vnum)
        };
        let receipt_norm =
            (!r.vehicle_number_norm.is_empty()).then_some(r.vehicle_number_norm.as_str());
        let (prev_vnum, resolved_vt, resolved_owner, resolved_phone) =
            if let Some(res) = resolved {
                let target = res.target;
                let prev_num = if !r.vehicle_number.is_empty()
                    && receipt_norm != curr_norm.as_deref()
                {
                    r.vehicle_number.clone()
                } else {
                    target
                        .previous_vehicle_numbers
                        .iter()
                        .rev()
                        .find(|p| normalize_vehicle_number(p) != curr_norm)
                        .cloned()
                        .unwrap_or_else(|| "—".to_string())
                };
                let vt = if !r.vehicle_type.is_empty() {
                    r.vehicle_type.clone()
                } else {
                    target.vehicle_type.clone()
                };
                let owner = if !r.customer_name.is_empty() {
                    r.customer_name.clone()
                } else {
                    target.owner_name.clone()
                };
                let phone = if !r.customer_phone.is_empty() {
                    r.customer_phone.clone()
                } else {
                    "—".to_string()
                };
                (prev_num, vt, owner, phone)
            } else {
                let prev_num = if !r.vehicle_number.is_empty()
                    && receipt_norm != curr_norm.as_deref()
                {
                    r.vehicle_number.clone()
                } else {
                    "—".to_string()
                };
                let phone = if !r.customer_phone.is_empty() {
                    r.customer_phone.clone()
                } else {
                    "—".to_string()
                };
                (
                    prev_num,
                    r.vehicle_type.clone(),
                    r.customer_name.clone(),
                    phone,
                )
            };

        if let Some(ref set) = vt_set {
            let vt_norm_cow = if resolved_vt == r.vehicle_type && !r.vehicle_type_norm.is_empty() {
                std::borrow::Cow::Borrowed(r.vehicle_type_norm.as_str())
            } else {
                std::borrow::Cow::Owned(normalize_key(&resolved_vt))
            };
            if !set.contains(vt_norm_cow.as_ref()) {
                continue;
            }
        }

        let paid_total = if r.is_paid { round2(r.total_amount) } else { 0.0 };
        let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
        let membership_income = if !is_general { paid_total } else { 0.0 };
        let other_income = if is_general { paid_total } else { 0.0 };

        let dedup_key = if let Some(db_id) = target_db_id {
            format!("db:{db_id}")
        } else if curr_vnum == r.vehicle_number && !r.canonical_plate.is_empty() {
            format!("plate:{}", r.canonical_plate)
        } else if let Some(canon) = canonical_normalized_key(&curr_vnum) {
            format!("plate:{canon}")
        } else if let Some(norm) = curr_norm {
            format!("plate:{norm}")
        } else if let Some(vid) = vid_lookup {
            format!("vid:{}", vid.trim().to_ascii_lowercase())
        } else if !r.vehicle_number_norm.is_empty() {
            format!("plate:{}", r.vehicle_number_norm)
        } else {
            format!("rcpt:{}", r.receipt_id)
        };

        let receipt_rank = (r.period_end, r.billing_date, r.payment_date, r.receipt_id);
        match by_vehicle.get_mut(&dedup_key) {
            None => {
                let all_receipt_numbers = if r.receipt_number.trim().is_empty() {
                    Vec::new()
                } else {
                    vec![r.receipt_number.clone()]
                };
                let all_notes = if r.note.trim().is_empty() {
                    Vec::new()
                } else {
                    vec![r.note.clone()]
                };
                by_vehicle.insert(
                    dedup_key,
                    VehicleAggregate {
                        latest_rank: receipt_rank,
                        earliest_start: r.period_start,
                        bill_count: 1,
                        all_receipt_numbers,
                        all_notes,
                        row: MahasangRow {
                            id: r.receipt_id.to_string(),
                            vehicle_number: curr_vnum,
                            previous_vehicle_number: prev_vnum,
                            vehicle_type: resolved_vt,
                            owner_name: resolved_owner,
                            operator_name: r.operator_name.clone(),
                            owner_phone: resolved_phone,
                            note: r.note.clone(),
                            receipt_number: r.receipt_number.clone(),
                            membership_income,
                            other_income,
                            total: paid_total,
                            period_months: r.billing_months,
                            payment_method: r.payment_method.clone(),
                            billing_date: r.billing_date_str.clone(),
                            period_start: r.period_start_str.clone(),
                            period_end: r.period_end_str.clone(),
                            status: r.status.clone(),
                        },
                    },
                );
            }
            Some(agg) => {
                agg.bill_count += 1;
                agg.row.membership_income = round2(agg.row.membership_income + membership_income);
                agg.row.other_income = round2(agg.row.other_income + other_income);
                agg.row.total = round2(agg.row.membership_income + agg.row.other_income);
                agg.row.period_months += r.billing_months;

                if !r.receipt_number.trim().is_empty()
                    && !agg.all_receipt_numbers.contains(&r.receipt_number)
                {
                    agg.all_receipt_numbers.push(r.receipt_number.clone());
                }
                if !r.note.trim().is_empty() && !agg.all_notes.contains(&r.note) {
                    agg.all_notes.push(r.note.clone());
                }

                if let Some(new_start) = r.period_start {
                    let take_earlier = agg.earliest_start.is_none_or(|prev| new_start < prev);
                    if take_earlier && !r.period_start_str.is_empty() {
                        agg.earliest_start = Some(new_start);
                        agg.row.period_start = r.period_start_str.clone();
                    }
                } else if agg.row.period_start.is_empty() && !r.period_start_str.is_empty() {
                    agg.row.period_start = r.period_start_str.clone();
                }

                if non_empty_trimmed_str(&agg.row.previous_vehicle_number).is_none() {
                    if let Some(p) = non_empty_trimmed_str(&prev_vnum) {
                        agg.row.previous_vehicle_number = p.to_string();
                    }
                }

                if receipt_rank > agg.latest_rank {
                    agg.latest_rank = receipt_rank;
                    agg.row.id = r.receipt_id.to_string();
                    agg.row.receipt_number = r.receipt_number.clone();
                    agg.row.billing_date = r.billing_date_str.clone();
                    agg.row.payment_method = r.payment_method.clone();
                    agg.row.period_end = r.period_end_str.clone();
                    agg.row.status = r.status.clone();
                    if let Some(p) = non_empty_trimmed_str(&prev_vnum) {
                        agg.row.previous_vehicle_number = p.to_string();
                    }
                    if let Some(vt) = non_empty_trimmed_str(&resolved_vt) {
                        agg.row.vehicle_type = vt.to_string();
                    }
                    if let Some(owner) = non_empty_trimmed_str(&resolved_owner) {
                        agg.row.owner_name = owner.to_string();
                    }
                    if let Some(op) = non_empty_trimmed_str(&r.operator_name) {
                        agg.row.operator_name = op.to_string();
                    }
                    if let Some(ph) = non_empty_trimmed_str(&resolved_phone) {
                        agg.row.owner_phone = ph.to_string();
                    }
                    if !r.note.trim().is_empty() {
                        agg.row.note = r.note.clone();
                    }
                } else {
                    if agg.row.vehicle_type.trim().is_empty() && !resolved_vt.trim().is_empty() {
                        agg.row.vehicle_type = resolved_vt;
                    }
                    if agg.row.owner_name.trim().is_empty() && !resolved_owner.trim().is_empty() {
                        agg.row.owner_name = resolved_owner;
                    }
                    if agg.row.operator_name.trim().is_empty() && !r.operator_name.trim().is_empty()
                    {
                        agg.row.operator_name = r.operator_name.clone();
                    }
                    if non_empty_trimmed_str(&agg.row.owner_phone).is_none() {
                        agg.row.owner_phone = resolved_phone;
                    }
                    if agg.row.note.trim().is_empty() && !r.note.trim().is_empty() {
                        agg.row.note = r.note.clone();
                    }
                }
            }
        }
    }

    let mut matched: Vec<VehicleAggregate> = by_vehicle
        .into_values()
        .filter(|agg| {
            let Some(ref sq) = search_q else {
                return true;
            };
            (!agg.row.vehicle_number.is_empty() && normalize_key(&agg.row.vehicle_number).contains(sq))
                || (!agg.row.previous_vehicle_number.is_empty()
                    && normalize_key(&agg.row.previous_vehicle_number).contains(sq))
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
