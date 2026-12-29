use super::common::{
    candidate_branch_lower, matches_payment_method_filter, matches_status_filter, paginate_slice,
    resolve_receipt_display_vehicle_number, round2, scan_candidate_receipts, DateBasis,
    DateRangeFilter, PaginationMeta,
};
use super::filter_options::{build_user_filter_aliases, UserFilterAliases};
use super::income::receipt_matches_fee_head_pre;
use super::rbac::CallerBranchContext;
use narayani_core::{normalize_key, normalize_key_cow};
use narayani_date::canonical_fiscal_year_short;
use narayani_storage::{ProjectedReceipt, ReportIndex};
use narayani_vehicle_history::{VehicleAliasMap, VehicleHistoryLatestNumberIndex};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VehicleCategoryQuery {
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    pub fee_head: Option<String>,
    #[serde(default)]
    pub payment_method: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    pub category: Option<String>,
    pub vehicle_type: Option<String>,
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub page: Option<usize>,
    pub page_size: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleCategoryRow {
    pub receipt_id: String,
    pub receipt_number: String,
    pub vehicle_number: String,
    #[serde(default)]
    pub current_vehicle_number: String,
    pub category: String,
    pub vehicle_type: String,
    #[serde(default)]
    pub billing_category: String,
    #[serde(default)]
    pub tqms_vehicle_type: String,
    pub route: String,
    pub route_permit_expiry: String,
    pub owner_name: String,
    pub operator_name: String,
    pub note: String,
    pub membership_income: f64,
    pub other_income: f64,
    pub total: f64,
    pub period_months: i32,
    pub payment_method: String,
    pub billing_date: String,
    pub period_start: String,
    pub period_end: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VehicleCategoryTotals {
    pub membership: f64,
    pub other: f64,
    pub total: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleCategoryResponse {
    pub rows: Vec<VehicleCategoryRow>,
    pub page_totals: VehicleCategoryTotals,
    pub filtered_totals: VehicleCategoryTotals,
    pub pagination: PaginationMeta,
}

fn allowed_page_size(raw: Option<usize>) -> usize {
    match raw.unwrap_or(50) {
        25 => 25,
        100 => 100,
        _ => 50,
    }
}

pub fn build_vehicle_category_rows(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
) -> (Vec<VehicleCategoryRow>, VehicleCategoryTotals, bool) {
    build_vehicle_category_rows_with_latest_plates(query, caller, index, aliases, None)
}

pub fn build_vehicle_category_rows_with_latest_plates(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> (Vec<VehicleCategoryRow>, VehicleCategoryTotals, bool) {
    build_vehicle_category_rows_with_users(query, caller, index, aliases, latest_plates, &[])
}

pub fn build_vehicle_category_rows_with_users(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    extra_users: &[narayani_core::DatabaseResource],
) -> (Vec<VehicleCategoryRow>, VehicleCategoryTotals, bool) {
    build_vehicle_category_rows_with_vehicles(
        query,
        caller,
        index,
        aliases,
        latest_plates,
        extra_users,
        None,
        None,
    )
}

pub fn build_vehicle_category_rows_with_vehicles(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    extra_users: &[narayani_core::DatabaseResource],
    vri: Option<&narayani_storage::VehicleReadIndex>,
    vehicles_by_id: Option<&std::collections::HashMap<i32, narayani_core::DatabaseResource>>,
) -> (Vec<VehicleCategoryRow>, VehicleCategoryTotals, bool) {
    let (rows, totals, _, invalid) = build_vehicle_category_page_with_users(
        query,
        caller,
        index,
        aliases,
        latest_plates,
        extra_users,
        vri,
        vehicles_by_id,
        None,
    );
    (rows, totals, invalid)
}

fn extract_route_permit_from_vehicle_inner(inner: &serde_json::Value) -> (String, String) {
    let rp = inner
        .get("Compliance")
        .or_else(|| inner.get("compliance"))
        .and_then(|c| {
            c.get("RoutePermit")
                .or_else(|| c.get("routePermit"))
                .or_else(|| c.get("route_permit"))
        });
    let route = rp
        .and_then(|o| o.get("route").or_else(|| o.get("Route")))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            inner
                .get("route")
                .or_else(|| inner.get("Route"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("")
        .to_string();
    let expiry = rp
        .and_then(|o| {
            ["ExpiryBs", "expiryBs", "ExpiryAd", "expiryAd", "expiryDate", "routePermitExpiry"]
                .iter()
                .find_map(|k| o.get(*k).and_then(serde_json::Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
                .or_else(|| {
                    o.get("Expires")
                        .or_else(|| o.get("expires"))
                        .or_else(|| o.get("Expiry"))
                        .or_else(|| o.get("expiry"))
                        .and_then(|ex| {
                            ["Bs", "bs", "DateBs", "dateBs", "Ad", "ad", "DateAd", "dateAd", "Date", "date"]
                                .iter()
                                .find_map(|k| ex.get(*k).and_then(serde_json::Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
                        })
                })
        })
        .unwrap_or("")
        .to_string();
    (route, expiry)
}

fn build_vehicle_category_page_with_users(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    extra_users: &[narayani_core::DatabaseResource],
    vri: Option<&narayani_storage::VehicleReadIndex>,
    vehicles_by_id: Option<&std::collections::HashMap<i32, narayani_core::DatabaseResource>>,
    page_req: Option<(usize, usize)>,
) -> (Vec<VehicleCategoryRow>, VehicleCategoryTotals, PaginationMeta, bool) {
    let empty_meta = PaginationMeta {
        page: page_req.map(|(p, _)| p.max(1)).unwrap_or(1),
        page_size: page_req.map(|(_, s)| s).unwrap_or(1),
        total: 0,
        total_pages: 0,
    };
    let dr = DateRangeFilter::parse(query.date_from.as_deref(), query.date_to.as_deref());
    if dr.invalid_range {
        return (Vec::new(), VehicleCategoryTotals::default(), empty_meta, true);
    }

    let eff_branch = caller.effective_branch_lower(query.branch.as_deref());
    let fy_canon = query
        .fiscal_year
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(canonical_fiscal_year_short);
    let cat_filter = query
        .category
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(normalize_key);
    let vt_filter = query
        .vehicle_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(normalize_key);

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

    let mut vt_cat_cache: FxHashMap<String, (String, String)> = FxHashMap::default();
    let mut matched: Vec<(&ProjectedReceipt, String, Cow<'_, str>)> =
        Vec::with_capacity(scan.len_hint().min(4096));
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
        // Spec: dateFrom <= billingDate <= dateTo
        if !dr.matches_receipt(r, DateBasis::BillingDate, false) {
            continue;
        }

        let effective_vt: Cow<'_, str> = if !r.vehicle_type.is_empty() {
            Cow::Borrowed(r.vehicle_type.as_str())
        } else {
            Cow::Owned(
                aliases
                    .resolve(Some(r.vehicle_id.as_str()), Some(r.vehicle_number.as_str()))
                    .map(|res| res.target.vehicle_type.clone())
                    .unwrap_or_default(),
            )
        };
        if let Some(ref vtf) = vt_filter {
            if normalize_key_cow(effective_vt.as_ref()).as_ref() != vtf.as_str() {
                continue;
            }
        }
        let (category, cat_norm) = if let Some(cached) = vt_cat_cache.get(effective_vt.as_ref()) {
            cached
        } else {
            let c = index.resolve_category_for_tenant(
                caller.tenant_sangh_branch.as_deref(),
                effective_vt.as_ref(),
            );
            let cn = normalize_key(&c);
            vt_cat_cache
                .entry(effective_vt.as_ref().to_string())
                .or_insert((c, cn))
        };

        if let Some(ref cf) = cat_filter {
            if *cat_norm != *cf {
                continue;
            }
        }
        matched.push((r, category.clone(), effective_vt));
    }

    matched.sort_by(|a, b| {
        b.0.billing_date
            .cmp(&a.0.billing_date)
            .then_with(|| b.0.receipt_id.cmp(&a.0.receipt_id))
    });

    let mut total_mem = 0.0;
    let mut total_other = 0.0;
    for (r, _, _) in &matched {
        let paid = if r.is_paid { round2(r.total_amount) } else { 0.0 };
        let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
        if is_general {
            total_other += paid;
        } else {
            total_mem += paid;
        }
    }

    let (page_slice, pagination): (&[(&ProjectedReceipt, String, Cow<'_, str>)], PaginationMeta) =
        if let Some((page, page_size)) = page_req {
            paginate_slice(&matched, page, page_size, 200)
        } else {
            let total = matched.len();
            (
                &matched[..],
                PaginationMeta {
                    page: 1,
                    page_size: total.max(1),
                    total,
                    total_pages: usize::from(total > 0),
                },
            )
        };

    let mut rows = Vec::with_capacity(page_slice.len());
    let mut ibuf = itoa::Buffer::new();
    for (r, category, effective_vt) in page_slice {
        let paid = if r.is_paid { round2(r.total_amount) } else { 0.0 };
        let is_general = r.billing_type.eq_ignore_ascii_case("GENERAL");
        let mem_inc = if !is_general { paid } else { 0.0 };
        let oth_inc = if is_general { paid } else { 0.0 };
        let current_vehicle_number = resolve_receipt_display_vehicle_number(r, latest_plates);
        let (mut route, mut route_permit_expiry) = (r.route.clone(), r.route_permit_expiry.clone());
        if (route.is_empty() || route_permit_expiry.is_empty())
            && vri.is_some()
            && vehicles_by_id.is_some()
        {
            let vri_ref = vri.unwrap();
            let vmap = vehicles_by_id.unwrap();
            let candidate_db_id = (!r.vehicle_uid.is_empty())
                .then(|| vri_ref.by_uid.get(r.vehicle_uid.as_str()).map(|v| v.first().copied()).flatten())
                .flatten()
                .or_else(|| {
                    (!r.vehicle_id.is_empty())
                        .then(|| {
                            vri_ref
                                .by_vehicle_id
                                .get(&r.vehicle_id.to_ascii_lowercase())
                                .and_then(|v| v.first().copied())
                        })
                        .flatten()
                })
                .or_else(|| {
                    (!r.vehicle_number_norm.is_empty())
                        .then(|| {
                            vri_ref
                                .by_plate_norm
                                .get(r.vehicle_number_norm.as_str())
                                .and_then(|v| v.first().copied())
                        })
                        .flatten()
                })
                .and_then(|slot| vri_ref.vehicles.get(slot).map(|pv| pv.db_id));
            if let Some(db_id) = candidate_db_id {
                if let Some(inner) = vmap.get(&db_id).and_then(|v| v.inner_content.as_ref()) {
                    let (vr, ve) = extract_route_permit_from_vehicle_inner(inner);
                    if route.is_empty() && !vr.is_empty() {
                        route = vr;
                    }
                    if route_permit_expiry.is_empty() && !ve.is_empty() {
                        route_permit_expiry = ve;
                    }
                }
            }
        }
        let billing_category = category.clone();
        rows.push(VehicleCategoryRow {
            receipt_id: ibuf.format(r.receipt_id).to_string(),
            receipt_number: r.receipt_number.clone(),
            vehicle_number: r.vehicle_number.clone(),
            current_vehicle_number,
            category: category.clone(),
            vehicle_type: effective_vt.as_ref().to_string(),
            billing_category,
            tqms_vehicle_type: effective_vt.as_ref().to_string(),
            route,
            route_permit_expiry,
            owner_name: r.customer_name.clone(),
            operator_name: r.operator_name.clone(),
            note: r.note.clone(),
            membership_income: mem_inc,
            other_income: oth_inc,
            total: paid,
            period_months: r.billing_months,
            payment_method: r.payment_method.clone(),
            billing_date: r.billing_date_str.clone(),
            period_start: r.period_start_str.clone(),
            period_end: r.period_end_str.clone(),
        });
    }

    let totals = VehicleCategoryTotals {
        membership: round2(total_mem),
        other: round2(total_other),
        total: round2(total_mem + total_other),
    };
    (rows, totals, pagination, false)
}

pub fn compute_vehicle_category_report(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
) -> VehicleCategoryResponse {
    compute_vehicle_category_report_with_latest_plates(query, caller, index, aliases, None)
}

pub fn compute_vehicle_category_report_with_latest_plates(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> VehicleCategoryResponse {
    compute_vehicle_category_report_with_users(query, caller, index, aliases, latest_plates, &[])
}

pub fn compute_vehicle_category_report_with_users(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    extra_users: &[narayani_core::DatabaseResource],
) -> VehicleCategoryResponse {
    compute_vehicle_category_report_with_vehicles(
        query,
        caller,
        index,
        aliases,
        latest_plates,
        extra_users,
        None,
        None,
    )
}

pub fn compute_vehicle_category_report_with_vehicles(
    query: &VehicleCategoryQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    extra_users: &[narayani_core::DatabaseResource],
    vri: Option<&narayani_storage::VehicleReadIndex>,
    vehicles_by_id: Option<&std::collections::HashMap<i32, narayani_core::DatabaseResource>>,
) -> VehicleCategoryResponse {
    let page = query.page.unwrap_or(1);
    let page_size = allowed_page_size(query.page_size);
    let (rows, filtered_totals, pagination, invalid) = build_vehicle_category_page_with_users(
        query,
        caller,
        index,
        aliases,
        latest_plates,
        extra_users,
        vri,
        vehicles_by_id,
        Some((page, page_size)),
    );
    if invalid {
        return VehicleCategoryResponse {
            rows: Vec::new(),
            page_totals: VehicleCategoryTotals::default(),
            filtered_totals: VehicleCategoryTotals::default(),
            pagination,
        };
    }

    let mut p_mem = 0.0;
    let mut p_other = 0.0;
    for r in &rows {
        p_mem += r.membership_income;
        p_other += r.other_income;
    }
    VehicleCategoryResponse {
        rows,
        page_totals: VehicleCategoryTotals {
            membership: round2(p_mem),
            other: round2(p_other),
            total: round2(p_mem + p_other),
        },
        filtered_totals,
        pagination,
    }
}
