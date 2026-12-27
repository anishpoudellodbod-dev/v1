use super::common::{
    candidate_branch_lower, format_owner_operator_lines, matches_payment_method_filter,
    matches_status_filter, paginate_slice, resolve_receipt_display_vehicle_number, round2,
    scan_candidate_receipts, DateBasis, DateRangeFilter, PaginationMeta,
};
use super::filter_options::{build_user_filter_aliases, UserFilterAliases};
use super::rbac::CallerBranchContext;
use narayani_core::{normalize_key, DatabaseResource};
use narayani_date::canonical_fiscal_year_short;
use narayani_storage::{ProjectedReceipt, ReportIndex};
use narayani_vehicle_history::VehicleHistoryLatestNumberIndex;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct IncomeReportQuery {
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    pub user: Option<String>,
    pub fee_head: Option<String>,
    #[serde(default)]
    pub payment_method: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub date_basis: Option<String>,
    pub page: Option<usize>,
    pub page_size: Option<usize>,
    pub sort_by: Option<String>,
    pub sort_dir: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomeSummary {
    pub total_income: f64,
    pub total_transactions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomeReportRow {
    pub id: String,
    pub receipt_id: String,
    pub receipt_number: String,
    pub payment_date: String,
    pub billing_date: String,
    pub period_start: String,
    pub period_end: String,
    pub billing_months: i32,
    pub customer_name: String,
    pub operator_name: String,
    pub vehicle_number: String,
    #[serde(default)]
    pub current_vehicle_number: String,
    pub vehicle_type: String,
    #[serde(default)]
    pub billing_category: String,
    #[serde(default)]
    pub tqms_vehicle_type: String,
    pub branch_name: String,
    pub user_name: String,
    pub fiscal_year: String,
    pub payment_method: String,
    pub note: String,
    pub fee_head_id: String,
    pub fee_title: String,
    pub billing_entity: String,
    pub amount: f64,
    pub membership_income: f64,
    pub other_income: f64,
    pub receipt_total: f64,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomeReportResponse {
    pub summary: IncomeSummary,
    pub rows: Vec<IncomeReportRow>,
    pub pagination: PaginationMeta,
}

#[derive(Debug, Clone)]
pub struct AmdaniExportRow {
    pub sn: usize,
    pub date: String,
    pub receipt_number: String,
    pub vehicle_number: String,
    pub current_vehicle_number: String,
    pub vehicle_type: String,
    pub billing_category: String,
    pub tqms_vehicle_type: String,
    pub owner_operator_display: String,
    pub membership_amount: f64,
    pub other_amount: f64,
    pub receipt_total: f64,
    pub payment_method: String,
    pub branch_name: String,
    pub user_name: String,
    pub fiscal_year: String,
    pub note: String,
}

#[inline]
pub(crate) fn receipt_matches_fee_head_pre(r: &ProjectedReceipt, fh: &str, fh_norm: &str) -> bool {
    r.items
        .iter()
        .any(|i| (!i.fee_head_id.is_empty() && i.fee_head_id == fh) || i.fee_title_norm == fh_norm)
}

#[allow(dead_code)]
pub(crate) fn receipt_matches_fee_head(r: &ProjectedReceipt, fh_raw: Option<&str>) -> bool {
    let Some(fh) = fh_raw
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    else {
        return true;
    };
    let fh_norm = normalize_key(fh);
    receipt_matches_fee_head_pre(r, fh, &fh_norm)
}

pub(crate) fn filter_and_sort_income<'a>(
    query: &IncomeReportQuery,
    caller: &CallerBranchContext,
    index: &'a ReportIndex,
    extra_users: &[DatabaseResource],
) -> (Vec<&'a ProjectedReceipt>, bool) {
    let dr = DateRangeFilter::parse(query.date_from.as_deref(), query.date_to.as_deref());
    if dr.invalid_range {
        return (Vec::new(), true);
    }
    let basis = DateBasis::from_opt(query.date_basis.as_deref());
    let eff_branch = caller.effective_branch_lower(query.branch.as_deref());
    let fy_canon = query
        .fiscal_year
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(canonical_fiscal_year_short);
    let user_match: Option<UserFilterAliases> =
        build_user_filter_aliases(query.user.as_deref(), index, extra_users);
    let fh_filter = query
        .fee_head
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
    let fh_norm = fh_filter.map(normalize_key);

    let candidate_tenant = (!caller.is_super_admin && !caller.all_branches)
        .then_some(caller.tenant_sangh_branch.as_deref())
        .flatten();
    let cand_branch = candidate_branch_lower(caller, eff_branch.as_deref(), index);
    let scan = scan_candidate_receipts(
        index,
        candidate_tenant,
        fy_canon.as_deref(),
        cand_branch,
        None,
        None,
    );

    let mut matched: Vec<&'a ProjectedReceipt> = Vec::with_capacity(scan.len_hint().min(4096));
    for r in scan.into_iter() {
        if !matches_status_filter(r, query.status.as_deref(), true) {
            continue;
        }
        if !matches_payment_method_filter(r, query.payment_method.as_deref()) {
            continue;
        }
        if let Some(ref fy) = fy_canon {
            if r.fiscal_year_canonical != *fy {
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
        if let (Some(fh), Some(ref fhn)) = (fh_filter, &fh_norm) {
            if !receipt_matches_fee_head_pre(r, fh, fhn) {
                continue;
            }
        }
        if dr.matches_receipt(r, basis, false) {
            matched.push(r);
        }
    }

    let has_explicit_dates = query
        .date_from
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || query
            .date_to
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
    let sort_by = query
        .sort_by
        .as_deref()
        .map(str::trim)
        .unwrap_or("paymentDate");
    let sort_asc = match query
        .sort_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(d) => d.eq_ignore_ascii_case("asc"),
        None => has_explicit_dates,
    };

    matched.sort_by(|a, b| {
        let ord = match sort_by {
            "receiptNumber" => narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number)
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
            "billingDate" => a
                .billing_date
                .cmp(&b.billing_date)
                .then_with(|| narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number))
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
            "customerName" => a.customer_name.cmp(&b.customer_name),
            "receiptTotal" => a
                .total_amount
                .partial_cmp(&b.total_amount)
                .unwrap_or(std::cmp::Ordering::Equal),
            _ => a
                .payment_date
                .cmp(&b.payment_date)
                .then_with(|| narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number))
                .then_with(|| a.receipt_id.cmp(&b.receipt_id)),
        };
        if sort_asc {
            ord
        } else {
            ord.reverse()
        }
    });

    (matched, false)
}

fn join_non_empty_fee_titles(r: &ProjectedReceipt) -> String {
    match r.items.len() {
        0 => String::new(),
        1 => r.items[0].fee_title.clone(),
        _ => {
            let mut out = String::new();
            for item in &r.items {
                if item.fee_title.is_empty() {
                    continue;
                }
                if !out.is_empty() {
                    out.push_str(", ");
                }
                out.push_str(&item.fee_title);
            }
            out
        }
    }
}

fn to_income_row<'a>(
    r: &'a ProjectedReceipt,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    cat_cache: &mut FxHashMap<&'a str, String>,
) -> IncomeReportRow {
    let first = r.items.first();
    let paid_val = if r.is_paid { r.total_amount } else { 0.0 };
    let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
    let membership_income = if is_general { 0.0 } else { round2(paid_val) };
    let other_income = if is_general { round2(paid_val) } else { 0.0 };
    let user_name = if !r.created_by_name.is_empty() {
        r.created_by_name.clone()
    } else {
        r.created_by_username.clone()
    };
    let current_vehicle_number = resolve_receipt_display_vehicle_number(r, latest_plates);
    let billing_category = cat_cache
        .entry(r.vehicle_type.as_str())
        .or_insert_with(|| {
            index.resolve_category_for_tenant(caller.tenant_sangh_branch.as_deref(), &r.vehicle_type)
        })
        .clone();
    let mut ibuf = itoa::Buffer::new();
    let rid_str = ibuf.format(r.receipt_id);
    let mut id_str = String::with_capacity(rid_str.len() + 2);
    id_str.push_str(rid_str);
    id_str.push_str("-0");

    IncomeReportRow {
        id: id_str,
        receipt_id: rid_str.to_string(),
        receipt_number: r.receipt_number.clone(),
        payment_date: r.payment_date_str.clone(),
        billing_date: r.billing_date_str.clone(),
        period_start: r.period_start_str.clone(),
        period_end: r.period_end_str.clone(),
        billing_months: r.billing_months,
        customer_name: r.customer_name.clone(),
        operator_name: r.operator_name.clone(),
        vehicle_number: r.vehicle_number.clone(),
        current_vehicle_number,
        vehicle_type: r.vehicle_type.clone(),
        billing_category,
        tqms_vehicle_type: r.vehicle_type.clone(),
        branch_name: r.branch_name.clone(),
        user_name,
        fiscal_year: r.fiscal_year_canonical.clone(),
        payment_method: r.payment_method.clone(),
        note: r.note.clone(),
        fee_head_id: first.map(|i| i.fee_head_id.clone()).unwrap_or_default(),
        fee_title: join_non_empty_fee_titles(r),
        billing_entity: first.map(|i| i.billing_entity.clone()).unwrap_or_default(),
        amount: round2(paid_val),
        membership_income,
        other_income,
        receipt_total: round2(r.total_amount),
        status: r.status.clone(),
    }
}

pub fn compute_income_report(
    query: &IncomeReportQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
) -> IncomeReportResponse {
    compute_income_report_with_latest_plates(query, caller, index, extra_users, None)
}

pub fn compute_income_report_with_latest_plates(
    query: &IncomeReportQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> IncomeReportResponse {
    let page = query.page.unwrap_or(1);
    let page_size = query.page_size.unwrap_or(15).clamp(1, 200);
    let (matched, invalid) = filter_and_sort_income(query, caller, index, extra_users);
    if invalid {
        return IncomeReportResponse {
            summary: IncomeSummary {
                total_income: 0.0,
                total_transactions: 0,
            },
            rows: Vec::new(),
            pagination: PaginationMeta {
                page: page.max(1),
                page_size,
                total: 0,
                total_pages: 0,
            },
        };
    }

    let mut total_income = 0.0;
    let mut total_transactions = 0usize;
    for r in &matched {
        if r.is_paid {
            total_income += r.total_amount;
            total_transactions += 1;
        }
    }

    let (page_slice, pagination) = paginate_slice(&matched, page, page_size, 200);
    let mut cat_cache: FxHashMap<&str, String> = FxHashMap::default();
    let rows: Vec<IncomeReportRow> = page_slice
        .iter()
        .map(|r| to_income_row(r, caller, index, latest_plates, &mut cat_cache))
        .collect();

    IncomeReportResponse {
        summary: IncomeSummary {
            total_income: round2(total_income),
            total_transactions,
        },
        rows,
        pagination,
    }
}

pub fn build_amdani_export_rows(
    query: &IncomeReportQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
) -> (Vec<AmdaniExportRow>, f64, f64, f64) {
    build_amdani_export_rows_with_latest_plates(query, caller, index, extra_users, None)
}

pub fn build_amdani_export_rows_with_latest_plates(
    query: &IncomeReportQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> (Vec<AmdaniExportRow>, f64, f64, f64) {
    let (matched, invalid) = filter_and_sort_income(query, caller, index, extra_users);
    if invalid {
        return (Vec::new(), 0.0, 0.0, 0.0);
    }
    let basis = DateBasis::from_opt(query.date_basis.as_deref());
    let mut total_mem = 0.0;
    let mut total_other = 0.0;
    let mut total_grand = 0.0;
    let mut cat_cache: FxHashMap<&str, String> = FxHashMap::default();
    let mut out = Vec::with_capacity(matched.len());
    for (idx, r) in matched.iter().enumerate() {
        let paid_val = if r.is_paid { r.total_amount } else { 0.0 };
        let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
        let mem = if is_general { 0.0 } else { round2(paid_val) };
        let oth = if is_general { round2(paid_val) } else { 0.0 };
        let tot = round2(paid_val);
        total_mem += mem;
        total_other += oth;
        total_grand += tot;
        let date = match basis {
            DateBasis::PaymentDate => r.payment_date_str.clone(),
            DateBasis::BillingDate => r.billing_date_str.clone(),
        };
        let user_name = if !r.created_by_name.is_empty() {
            r.created_by_name.clone()
        } else {
            r.created_by_username.clone()
        };
        let current_vehicle_number = resolve_receipt_display_vehicle_number(r, latest_plates);
        let billing_category = cat_cache
            .entry(r.vehicle_type.as_str())
            .or_insert_with(|| {
                index.resolve_category_for_tenant(caller.tenant_sangh_branch.as_deref(), &r.vehicle_type)
            })
            .clone();
        out.push(AmdaniExportRow {
            sn: idx + 1,
            date,
            receipt_number: r.receipt_number.clone(),
            vehicle_number: r.vehicle_number.clone(),
            current_vehicle_number,
            vehicle_type: r.vehicle_type.clone(),
            billing_category,
            tqms_vehicle_type: r.vehicle_type.clone(),
            owner_operator_display: format_owner_operator_lines(
                &r.customer_name,
                &r.operator_name,
            ),
            membership_amount: mem,
            other_amount: oth,
            receipt_total: tot,
            payment_method: r.payment_method.clone(),
            branch_name: r.branch_name.clone(),
            user_name,
            fiscal_year: r.fiscal_year_canonical.clone(),
            note: r.note.clone(),
        });
    }
    (out, round2(total_mem), round2(total_other), round2(total_grand))
}
