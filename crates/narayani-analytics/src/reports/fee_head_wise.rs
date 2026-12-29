use super::common::{
    build_resolved_fee_head_names, candidate_branch_lower, fee_head_matches_caller,
    item_matches_fee_head, matches_payment_method_filter,
    matches_status_filter, paginate_slice, resolve_receipt_display_vehicle_number, round2,
    scan_candidate_receipts, DateBasis, DateRangeFilter, PaginationMeta,
};
use super::filter_options::{build_user_filter_aliases, UserFilterAliases};
use super::rbac::CallerBranchContext;
use narayani_core::{normalize_key, normalize_key_cow, DatabaseResource};
use narayani_date::{ad_date_str_to_bs_ymd, canonical_fiscal_year_short};
use narayani_storage::{FeeHeadDef, ProjectedReceipt, ProjectedReceiptItem, ReportIndex};
use narayani_vehicle_history::VehicleHistoryLatestNumberIndex;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct FeeHeadWiseQuery {
    pub fiscal_year: Option<String>,
    pub branch: Option<String>,
    pub user: Option<String>,
    pub fee_head: Option<String>,
    #[serde(default, rename = "billType")]
    pub bill_type: Option<String>,
    #[serde(default)]
    pub payment_method: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    pub date_from: Option<String>,
    pub date_to: Option<String>,
    pub date_basis: Option<String>,
    #[serde(default)]
    pub sort_by: Option<String>,
    #[serde(default)]
    pub sort_dir: Option<String>,
    pub page: Option<usize>,
    pub page_size: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeeHeadColumnDto {
    pub id: String,
    pub name: String,
    pub display_order: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeeHeadWiseRow {
    pub receipt_id: String,
    pub receipt_number: String,
    pub billing_date: String,
    pub vehicle_number: String,
    #[serde(default)]
    pub current_vehicle_number: String,
    pub vehicle_type: String,
    #[serde(default)]
    pub billing_category: String,
    #[serde(default)]
    pub tqms_vehicle_type: String,
    pub customer_name: String,
    pub operator_name: String,
    pub phone: String,
    pub address: String,
    pub note: String,
    #[serde(default)]
    pub branch_id: String,
    #[serde(default)]
    pub branch_name: String,
    #[serde(default)]
    pub status: String,
    pub total_amount: f64,
    pub amounts: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct FeeHeadWiseTotals {
    pub amounts: BTreeMap<String, f64>,
    pub total: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeeHeadWiseResponse {
    pub configured_fee_heads: Vec<FeeHeadColumnDto>,
    pub visible_fee_heads: Vec<FeeHeadColumnDto>,
    pub rows: Vec<FeeHeadWiseRow>,
    pub page_totals: FeeHeadWiseTotals,
    pub all_totals: FeeHeadWiseTotals,
    pub pagination: PaginationMeta,
}

pub fn compute_fee_head_wise_report(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
) -> FeeHeadWiseResponse {
    compute_fee_head_wise_report_with_latest_plates(query, caller, index, extra_users, None)
}

pub fn compute_fee_head_wise_report_with_latest_plates(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> FeeHeadWiseResponse {
    compute_fee_head_wise_core(query, caller, index, extra_users, latest_plates, true)
}

fn resolve_fee_head_item_key<'a>(
    item: &'a ProjectedReceiptItem,
    known_by_norm_name: &'a FxHashMap<String, String>,
) -> &'a str {
    if !item.fee_head_id.is_empty() {
        item.fee_head_id.as_str()
    } else if !item.fee_title_norm.is_empty() {
        known_by_norm_name
            .get(item.fee_title_norm.as_str())
            .map(String::as_str)
            .unwrap_or(item.fee_title_norm.as_str())
    } else {
        ""
    }
}

fn compute_fee_head_wise_core(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    paginate_rows: bool,
) -> FeeHeadWiseResponse {
    let page = query.page.unwrap_or(1);
    let page_size = query.page_size.unwrap_or(15).clamp(1, 200);
    let fy_canon = query
        .fiscal_year
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(canonical_fiscal_year_short);
    let fy_from_shrawan1 = query
        .date_from
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(ad_date_str_to_bs_ymd)
        .and_then(|(by, bm, bd)| {
            (bm == 4 && bd == 1)
                .then(|| canonical_fiscal_year_short(&format!("{by}/{:02}", (by + 1) % 100)))
        });
    let target_fy_for_heads = fy_canon.clone().or(fy_from_shrawan1);

    let tenant_all_heads: Vec<&FeeHeadDef> = index
        .all_fee_heads
        .iter()
        .filter(|fh| fee_head_matches_caller(fh, caller))
        .collect();

    let mut known_by_id: FxHashMap<&str, &FeeHeadDef> = FxHashMap::default();
    for &fh in &tenant_all_heads {
        if fh.id.is_empty() {
            continue;
        }
        let replace = match known_by_id.get(fh.id.as_str()) {
            None => true,
            Some(prev) => {
                (fh.fiscal_year_canonical > prev.fiscal_year_canonical)
                    || (fh.fiscal_year_canonical == prev.fiscal_year_canonical
                        && fh.is_active
                        && !prev.is_active)
            }
        };
        if replace {
            known_by_id.insert(fh.id.as_str(), fh);
        }
    }
    if let Some(fy) = target_fy_for_heads.as_deref() {
        if let Some(list) = index.fee_heads_by_fy.get(fy) {
            for fh in list {
                if fee_head_matches_caller(fh, caller) && !fh.id.is_empty() {
                    known_by_id.insert(fh.id.as_str(), fh);
                }
            }
        }
    }

    let mut configured_map: FxHashMap<String, (FeeHeadColumnDto, &str)> = FxHashMap::default();
    match target_fy_for_heads.as_deref() {
        Some(fy) => {
            if let Some(list) = index.fee_heads_by_fy.get(fy) {
                for fh in list {
                    if fee_head_matches_caller(fh, caller) && fh.is_active {
                        configured_map
                            .entry(fh.id.clone())
                            .or_insert_with(|| {
                                (
                                    FeeHeadColumnDto {
                                        id: fh.id.clone(),
                                        name: fh.name.clone(),
                                        display_order: fh.display_order,
                                    },
                                    fh.fiscal_year_canonical.as_str(),
                                )
                            });
                    }
                }
            }
            for &fh in &tenant_all_heads {
                if fh.is_active && fh.fiscal_year_canonical.is_empty() {
                    configured_map
                        .entry(fh.id.clone())
                        .or_insert_with(|| {
                            (
                                FeeHeadColumnDto {
                                    id: fh.id.clone(),
                                    name: fh.name.clone(),
                                    display_order: fh.display_order,
                                },
                                fh.fiscal_year_canonical.as_str(),
                            )
                        });
                }
            }
        }
        None => {
            for &fh in &tenant_all_heads {
                if !fh.is_active {
                    continue;
                }
                let replace = configured_map
                    .get(&fh.id)
                    .is_none_or(|(_, prev_fy)| fh.fiscal_year_canonical.as_str() > *prev_fy);
                if replace {
                    configured_map.insert(
                        fh.id.clone(),
                        (
                            FeeHeadColumnDto {
                                id: fh.id.clone(),
                                name: fh.name.clone(),
                                display_order: fh.display_order,
                            },
                            fh.fiscal_year_canonical.as_str(),
                        ),
                    );
                }
            }
        }
    }
    let mut configured_fee_heads: Vec<FeeHeadColumnDto> =
        configured_map.into_values().map(|(dto, _)| dto).collect();
    configured_fee_heads.sort_by(|a, b| {
        a.display_order
            .cmp(&b.display_order)
            .then_with(|| a.name.cmp(&b.name))
    });

    let mut known_by_norm_name: FxHashMap<String, String> =
        FxHashMap::with_capacity_and_hasher(configured_fee_heads.len() + known_by_id.len(), Default::default());
    for fh in &configured_fee_heads {
        let nk = normalize_key(&fh.name);
        if !nk.is_empty() {
            known_by_norm_name.entry(nk).or_insert_with(|| fh.id.clone());
        }
    }
    for &fh in known_by_id.values() {
        let nk = normalize_key(&fh.name);
        if !nk.is_empty() {
            known_by_norm_name.entry(nk).or_insert_with(|| fh.id.clone());
        }
    }
    let resolved_names_by_id = build_resolved_fee_head_names(tenant_all_heads.iter().copied());

    let dr = DateRangeFilter::parse(query.date_from.as_deref(), query.date_to.as_deref());
    if dr.invalid_range {
        return FeeHeadWiseResponse {
            configured_fee_heads,
            visible_fee_heads: Vec::new(),
            rows: Vec::new(),
            page_totals: FeeHeadWiseTotals::default(),
            all_totals: FeeHeadWiseTotals::default(),
            pagination: PaginationMeta {
                page: page.max(1),
                page_size,
                total: 0,
                total_pages: 0,
            },
        };
    }

    let basis = DateBasis::from_opt(query.date_basis.as_deref());
    let eff_branch = caller.effective_branch_lower(query.branch.as_deref());
    let bill_type_filter = query
        .bill_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        .map(|s| s.to_ascii_uppercase());
    let fh_filter = query
        .fee_head
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
    let fh_filter_norm = fh_filter.map(normalize_key);
    let user_match: Option<UserFilterAliases> =
        build_user_filter_aliases(query.user.as_deref(), index, extra_users);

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

    let mut matched: Vec<&ProjectedReceipt> = Vec::with_capacity(scan.len_hint().min(4096));
    for r in scan.into_iter() {
        let status_t = r.status.trim();
        let is_cancelled_only = status_t.eq_ignore_ascii_case("CANCELLED")
            || status_t.eq_ignore_ascii_case("CANCELED");
        let is_hard_excluded = status_t.eq_ignore_ascii_case("VOID")
            || status_t.eq_ignore_ascii_case("DELETED")
            || status_t.eq_ignore_ascii_case("AMENDED")
            || status_t.eq_ignore_ascii_case("ROLLED_BACK");
        // Exclude audit-ignored (non-cancelled) and hard-excluded bills; include CANCELLED with 0 amounts (BE-19)
        if is_hard_excluded || (r.is_ignored && !is_cancelled_only) {
            continue;
        }
        if !matches_status_filter(r, query.status.as_deref(), false) {
            continue;
        }
        if !matches_payment_method_filter(r, query.payment_method.as_deref()) {
            continue;
        }
        if let Some(ref bt) = bill_type_filter {
            if !r.billing_type.trim().eq_ignore_ascii_case(bt) {
                continue;
            }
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
        if let (Some(fh), Some(ref fhn)) = (fh_filter, &fh_filter_norm) {
            if !r
                .items
                .iter()
                .any(|i| item_matches_fee_head(i, fh, fhn, &resolved_names_by_id))
            {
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
    let sort_by = query.sort_by.as_deref().map(str::trim).unwrap_or("");
    let sort_asc = match query
        .sort_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(d) => d.eq_ignore_ascii_case("asc"),
        None => has_explicit_dates && sort_by.is_empty(),
    };
    matched.sort_by(|a, b| {
        let ord = if sort_by.eq_ignore_ascii_case("receiptNumber") {
            narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number)
                .then_with(|| a.receipt_id.cmp(&b.receipt_id))
        } else if sort_by.eq_ignore_ascii_case("paymentDate") {
            a.payment_date
                .cmp(&b.payment_date)
                .then_with(|| narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number))
                .then_with(|| a.receipt_id.cmp(&b.receipt_id))
        } else {
            a.billing_date
                .cmp(&b.billing_date)
                .then_with(|| narayani_core::natural_cmp(&a.receipt_number, &b.receipt_number))
                .then_with(|| a.receipt_id.cmp(&b.receipt_id))
        };
        if sort_asc {
            ord
        } else {
            ord.reverse()
        }
    });

    // Include any fee heads appearing in matched receipts not already in configured_fee_heads
    let mut cfg_ids: FxHashMap<String, usize> = configured_fee_heads
        .iter()
        .enumerate()
        .map(|(i, c)| (c.id.clone(), i))
        .collect();

    let mut all_amounts: BTreeMap<String, f64> = BTreeMap::new();
    let mut all_total = 0.0f64;

    for r in &matched {
        let st = r.status.trim();
        let is_cancelled_only =
            st.eq_ignore_ascii_case("CANCELLED") || st.eq_ignore_ascii_case("CANCELED");
        if is_cancelled_only {
            continue;
        }
        for item in &r.items {
            let key = resolve_fee_head_item_key(item, &known_by_norm_name);
            if key.is_empty() {
                continue;
            }
            if !cfg_ids.contains_key(key) {
                let idx = configured_fee_heads.len();
                let owned_key = key.to_string();
                let (col_name, col_order) = if let Some(def) = known_by_id.get(key) {
                    let name = if !def.name.is_empty() {
                        def.name.clone()
                    } else if !item.fee_title.is_empty() {
                        item.fee_title.clone()
                    } else {
                        owned_key.clone()
                    };
                    (name, def.display_order)
                } else {
                    let name = if !item.fee_title.is_empty() {
                        item.fee_title.clone()
                    } else {
                        owned_key.clone()
                    };
                    (name, 10_000 + idx as i32)
                };
                configured_fee_heads.push(FeeHeadColumnDto {
                    id: owned_key.clone(),
                    name: col_name,
                    display_order: col_order,
                });
                cfg_ids.insert(owned_key, idx);
            }
            let item_val = if r.is_paid { item.amount } else { 0.0 };
            if let Some(v) = all_amounts.get_mut(key) {
                *v += item_val;
            } else {
                all_amounts.insert(key.to_string(), item_val);
            }
        }
        let net_excl_vat = round2((r.total_amount - r.vat_amount).max(0.0));
        all_total += if r.is_paid { net_excl_vat } else { 0.0 };
    }

    for v in all_amounts.values_mut() {
        *v = round2(*v);
    }

    let visible_fee_heads: Vec<FeeHeadColumnDto> = configured_fee_heads
        .iter()
        .filter(|fh| {
            let matches_filter = match (&fh_filter, &fh_filter_norm) {
                (Some(raw), Some(norm)) => {
                    fh.id == *raw || normalize_key_cow(&fh.name).as_ref() == norm.as_str()
                }
                _ => true,
            };
            let non_zero = all_amounts.get(&fh.id).copied().unwrap_or(0.0).abs() > 1e-6;
            matches_filter && non_zero
        })
        .cloned()
        .collect();

    let (page_slice, pagination): (&[&ProjectedReceipt], PaginationMeta) = if paginate_rows {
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

    let mut rows: Vec<FeeHeadWiseRow> = Vec::with_capacity(page_slice.len());
    let mut cat_cache: FxHashMap<&str, String> = FxHashMap::default();
    let mut ibuf = itoa::Buffer::new();
    for &r in page_slice {
        let st = r.status.trim();
        let is_cancelled_only =
            st.eq_ignore_ascii_case("CANCELLED") || st.eq_ignore_ascii_case("CANCELED");
        let mut row_amounts: BTreeMap<String, f64> = BTreeMap::new();
        let r_total = if is_cancelled_only {
            0.0
        } else {
            for item in &r.items {
                let key = resolve_fee_head_item_key(item, &known_by_norm_name);
                if key.is_empty() {
                    continue;
                }
                let item_val = if r.is_paid { item.amount } else { 0.0 };
                if let Some(v) = row_amounts.get_mut(key) {
                    *v += item_val;
                } else {
                    row_amounts.insert(key.to_string(), item_val);
                }
            }
            for v in row_amounts.values_mut() {
                *v = round2(*v);
            }
            let net_excl_vat = round2((r.total_amount - r.vat_amount).max(0.0));
            if r.is_paid { net_excl_vat } else { 0.0 }
        };
        let current_vehicle_number = resolve_receipt_display_vehicle_number(r, latest_plates);
        let billing_category = cat_cache
            .entry(r.vehicle_type.as_str())
            .or_insert_with(|| {
                index.resolve_category_for_tenant(
                    caller.tenant_sangh_branch.as_deref(),
                    &r.vehicle_type,
                )
            })
            .clone();
        rows.push(FeeHeadWiseRow {
            receipt_id: ibuf.format(r.receipt_id).to_string(),
            receipt_number: r.receipt_number.clone(),
            billing_date: r.billing_date_str.clone(),
            vehicle_number: r.vehicle_number.clone(),
            current_vehicle_number,
            vehicle_type: r.vehicle_type.clone(),
            billing_category,
            tqms_vehicle_type: r.vehicle_type.clone(),
            customer_name: r.customer_name.clone(),
            operator_name: r.operator_name.clone(),
            phone: r.customer_phone.clone(),
            address: r.address.clone(),
            note: r.note.clone(),
            branch_id: r.branch_id.clone(),
            branch_name: r.branch_name.clone(),
            status: r.status.clone(),
            total_amount: r_total,
            amounts: row_amounts,
        });
    }
    let mut page_amounts: BTreeMap<String, f64> = BTreeMap::new();
    let mut page_total = 0.0;
    for row in &rows {
        page_total += row.total_amount;
        for (k, &v) in &row.amounts {
            *page_amounts.entry(k.clone()).or_insert(0.0) += v;
        }
    }
    for v in page_amounts.values_mut() {
        *v = round2(*v);
    }

    FeeHeadWiseResponse {
        configured_fee_heads,
        visible_fee_heads,
        rows,
        page_totals: FeeHeadWiseTotals {
            amounts: page_amounts,
            total: round2(page_total),
        },
        all_totals: FeeHeadWiseTotals {
            amounts: all_amounts,
            total: round2(all_total),
        },
        pagination,
    }
}

pub fn compute_fee_head_wise_all_rows(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
) -> FeeHeadWiseResponse {
    compute_fee_head_wise_all_rows_with_latest_plates(query, caller, index, extra_users, None)
}

pub fn compute_fee_head_wise_all_rows_with_latest_plates(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> FeeHeadWiseResponse {
    compute_fee_head_wise_core(query, caller, index, extra_users, latest_plates, false)
}

pub fn compute_fee_head_wise_unpaginated(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
) -> FeeHeadWiseResponse {
    compute_fee_head_wise_unpaginated_with_latest_plates(query, caller, index, extra_users, None)
}

pub fn compute_fee_head_wise_unpaginated_with_latest_plates(
    query: &FeeHeadWiseQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    extra_users: &[DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> FeeHeadWiseResponse {
    compute_fee_head_wise_core(query, caller, index, extra_users, latest_plates, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use narayani_core::ResourceName;
    use narayani_date::FiscalYearConfig;
    use serde_json::json;

    #[test]
    fn fee_head_wise_excludes_vat_cancelled_ignored_and_scopes_edited_heads() {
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
                    "displayOrder": 1,
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "11",
                    "name": "बीमा शुल्क",
                    "fiscalYear": null,
                    "status": "ACTIVE",
                    "displayOrder": 2,
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            DatabaseResource {
                id: Some(12),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "12",
                    "name": "निष्क्रिय शुल्क",
                    "fiscalYear": "2083/84",
                    "status": "INACTIVE",
                    "displayOrder": 3,
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            DatabaseResource {
                id: Some(13),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "13",
                    "name": "अर्को टेनेन्ट शुल्क",
                    "fiscalYear": "2083/84",
                    "status": "ACTIVE",
                    "displayOrder": 4,
                    "sanghBranch": "Tenant B"
                })),
                external_content: None,
                sangh_branch: Some("Tenant B".into()),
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
            // Valid MEMBERSHIP bill with VAT=130, total=1130 -> net excl VAT = 1000, stale title on id="10"
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "A.1",
                    "billingType": "MEMBERSHIP",
                    "status": "PAID",
                    "billingDate": "2026-07-20",
                    "fiscalYear": "2083/84",
                    "branch": { "id": "3", "name": "चितवन" },
                    "vehicle": { "id": "1", "vehicleNumber": "BA-1-PA-1001" },
                    "vatAmount": 130.0,
                    "total": 1130.0,
                    "items": [{ "feeHeadId": "10", "title": "पुरानो सदस्यता", "amount": 1000.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            // Valid GENERAL bill with empty feeHeadId matching edited "बीमा शुल्क"
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "A.2",
                    "billingType": "GENERAL",
                    "status": "PAID",
                    "billingDate": "2026-07-21",
                    "fiscalYear": "2083/84",
                    "branch": { "id": "3", "name": "चितवन" },
                    "vehicle": { "id": "2", "vehicleNumber": "BA-1-PA-1002" },
                    "vatAmount": 26.0,
                    "total": 226.0,
                    "items": [{ "feeHeadId": "", "title": "बीमा शुल्क", "amount": 200.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            // CANCELLED bill -> MUST be excluded even with status=all or status=CANCELLED
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "A.3",
                    "billingType": "MEMBERSHIP",
                    "status": "CANCELLED",
                    "billingDate": "2026-07-22",
                    "fiscalYear": "2083/84",
                    "branch": { "id": "3", "name": "चितवन" },
                    "total": 5000.0,
                    "items": [{ "feeHeadId": "10", "title": "सदस्यता नविकरण", "amount": 5000.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
            // Audit-ignored bill -> MUST be excluded even with status=all
            DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "A.4",
                    "billingType": "MEMBERSHIP",
                    "status": "PAID",
                    "isIgnored": true,
                    "billingDate": "2026-07-23",
                    "fiscalYear": "2083/84",
                    "branch": { "id": "3", "name": "चितवन" },
                    "total": 7000.0,
                    "items": [{ "feeHeadId": "10", "title": "सदस्यता नविकरण", "amount": 7000.0 }],
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        ];
        for b in &bills {
            idx.upsert_bill(b, &mut fy);
        }

        let tenant_a_admin = CallerBranchContext {
            is_admin: true,
            is_super_admin: false,
            all_branches: false,
            tenant_sangh_branch: Some("Tenant A".into()),
            ..Default::default()
        };

        // status=all includes CANCELLED with zeroed amounts while still excluding non-cancelled isIgnored
        let resp = compute_fee_head_wise_report(
            &FeeHeadWiseQuery {
                date_from: Some("2083-04-01".into()),
                status: Some("all".into()),
                ..Default::default()
            },
            &tenant_a_admin,
            &idx,
            &[],
        );
        assert_eq!(resp.rows.len(), 3);
        assert_eq!(resp.page_totals.total, 1200.0);
        assert_eq!(resp.all_totals.total, 1200.0);
        let r3 = resp.rows.iter().find(|r| r.receipt_id == "3").unwrap();
        assert_eq!(r3.status, "CANCELLED");
        assert_eq!(r3.total_amount, 0.0);
        assert!(r3.amounts.is_empty());
        assert_eq!(resp.configured_fee_heads.len(), 2);
        assert!(resp.configured_fee_heads.iter().any(|h| h.id == "10" && h.name == "सदस्यता नविकरण"));
        assert!(resp.configured_fee_heads.iter().any(|h| h.id == "11" && h.name == "बीमा शुल्क"));
        assert!(!resp.configured_fee_heads.iter().any(|h| h.id == "12"));
        assert!(!resp.configured_fee_heads.iter().any(|h| h.id == "13"));
        assert_eq!(resp.all_totals.amounts.get("10"), Some(&1000.0));
        assert_eq!(resp.all_totals.amounts.get("11"), Some(&200.0));
        assert!(!resp.all_totals.amounts.contains_key("बीमा शुल्क"));

        let r1 = resp.rows.iter().find(|r| r.receipt_id == "1").unwrap();
        assert_eq!(r1.total_amount, 1000.0);
        assert_eq!(r1.branch_id, "3");
        assert_eq!(r1.branch_name, "चितवन");
        let r1_json = serde_json::to_value(r1).unwrap();
        assert_eq!(r1_json["branchId"], "3");
        assert_eq!(r1_json["branchName"], "चितवन");

        // status=CANCELLED returns the cancelled bill with zeroed amounts
        let cancelled_resp = compute_fee_head_wise_report(
            &FeeHeadWiseQuery {
                status: Some("CANCELLED".into()),
                ..Default::default()
            },
            &tenant_a_admin,
            &idx,
            &[],
        );
        assert_eq!(cancelled_resp.rows.len(), 1);
        assert_eq!(cancelled_resp.rows[0].status, "CANCELLED");
        assert_eq!(cancelled_resp.rows[0].total_amount, 0.0);
        assert!(cancelled_resp.rows[0].amounts.is_empty());
        assert_eq!(cancelled_resp.all_totals.total, 0.0);

        // billType deserialization & filtering
        let q: FeeHeadWiseQuery = serde_json::from_value(json!({ "billType": "GENERAL" })).unwrap();
        let gen_resp = compute_fee_head_wise_report(&q, &tenant_a_admin, &idx, &[]);
        assert_eq!(gen_resp.rows.len(), 1);
        assert_eq!(gen_resp.rows[0].receipt_id, "2");
        assert_eq!(gen_resp.all_totals.total, 200.0);
    }
}
