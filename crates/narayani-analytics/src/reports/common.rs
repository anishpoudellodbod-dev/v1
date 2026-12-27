use super::rbac::CallerBranchContext;
use chrono::NaiveDate;
use narayani_core::{normalize_key, sangh_branch_list_matches};
use narayani_date::parse_naive_date_converting_bs_to_ad;
use narayani_storage::{FeeHeadDef, ProjectedReceipt, ProjectedReceiptItem, ReportIndex};
use narayani_vehicle_history::VehicleHistoryLatestNumberIndex;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DateBasis {
    #[default]
    PaymentDate,
    BillingDate,
}

impl DateBasis {
    pub fn from_opt(raw: Option<&str>) -> Self {
        match raw.map(str::trim).unwrap_or("") {
            s if s.eq_ignore_ascii_case("billingDate")
                || s.eq_ignore_ascii_case("billing_date") =>
            {
                Self::BillingDate
            }
            _ => Self::PaymentDate,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct DateRangeFilter {
    pub date_from: Option<NaiveDate>,
    pub date_to: Option<NaiveDate>,
    pub invalid_range: bool,
}

impl DateRangeFilter {
    pub fn parse(date_from_raw: Option<&str>, date_to_raw: Option<&str>) -> Self {
        let mut invalid = false;
        let date_from = match date_from_raw.map(str::trim).filter(|s| !s.is_empty()) {
            Some(s) => match parse_naive_date_converting_bs_to_ad(s) {
                Some(d) => Some(d),
                None => {
                    invalid = true;
                    None
                }
            },
            None => None,
        };
        let date_to = match date_to_raw.map(str::trim).filter(|s| !s.is_empty()) {
            Some(s) => match parse_naive_date_converting_bs_to_ad(s) {
                Some(d) => Some(d),
                None => {
                    invalid = true;
                    None
                }
            },
            None => None,
        };
        if let (Some(df), Some(dt)) = (date_from, date_to) {
            if df > dt {
                invalid = true;
            }
        }
        Self {
            date_from,
            date_to,
            invalid_range: invalid,
        }
    }

    pub fn matches_receipt(
        &self,
        receipt: &ProjectedReceipt,
        basis: DateBasis,
        mahasang_interval: bool,
    ) -> bool {
        if self.invalid_range {
            return false;
        }
        if self.date_from.is_none() && self.date_to.is_none() {
            return true;
        }
        if mahasang_interval && basis == DateBasis::BillingDate {
            let p_start = receipt
                .period_start
                .or(receipt.billing_date)
                .or(receipt.payment_date);
            let p_end = receipt
                .period_end
                .or(receipt.period_start)
                .or(receipt.billing_date)
                .or(receipt.payment_date);
            if let Some(df) = self.date_from {
                if p_end.is_none_or(|pe| pe < df) {
                    return false;
                }
            }
            if let Some(dt) = self.date_to {
                if p_start.is_none_or(|ps| ps > dt) {
                    return false;
                }
            }
            return true;
        }

        let target = match basis {
            DateBasis::PaymentDate => receipt.payment_date,
            DateBasis::BillingDate => receipt.billing_date,
        };
        let Some(d) = target else {
            return false;
        };
        if let Some(df) = self.date_from {
            if d < df {
                return false;
            }
        }
        if let Some(dt) = self.date_to {
            if d > dt {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginationMeta {
    pub page: usize,
    pub page_size: usize,
    pub total: usize,
    pub total_pages: usize,
}

pub fn paginate_slice<T>(
    items: &[T],
    page: usize,
    page_size: usize,
    max_page_size: usize,
) -> (&[T], PaginationMeta) {
    let total = items.len();
    let page_size = page_size.clamp(1, max_page_size.max(1));
    let page = page.max(1);
    let total_pages = if total == 0 {
        0
    } else {
        (total + page_size - 1) / page_size
    };
    let start = (page - 1).saturating_mul(page_size);
    let slice = if start >= total {
        &items[0..0]
    } else {
        let end = start.saturating_add(page_size).min(total);
        &items[start..end]
    };
    (
        slice,
        PaginationMeta {
            page,
            page_size,
            total,
            total_pages,
        },
    )
}

pub fn paginate<T: Clone>(
    items: &[T],
    page: usize,
    page_size: usize,
    max_page_size: usize,
) -> (Vec<T>, PaginationMeta) {
    let (slice, meta) = paginate_slice(items, page, page_size, max_page_size);
    (slice.to_vec(), meta)
}

#[inline]
pub fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[inline]
pub fn is_receipt_cancelled_status(status: &str) -> bool {
    let s = status.trim();
    s.eq_ignore_ascii_case("CANCELLED")
        || s.eq_ignore_ascii_case("CANCELED")
        || s.eq_ignore_ascii_case("VOID")
        || s.eq_ignore_ascii_case("DELETED")
        || s.eq_ignore_ascii_case("AMENDED")
        || s.eq_ignore_ascii_case("ROLLED_BACK")
}

#[inline]
pub fn matches_payment_method_filter(r: &ProjectedReceipt, filter: Option<&str>) -> bool {
    let Some(pm) = filter
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    else {
        return true;
    };
    r.payment_method.trim().eq_ignore_ascii_case(pm)
}

pub fn matches_status_filter(
    r: &ProjectedReceipt,
    filter: Option<&str>,
    exclude_cancelled_by_default: bool,
) -> bool {
    let trimmed = filter.map(str::trim).filter(|s| !s.is_empty());
    match trimmed {
        None => !exclude_cancelled_by_default || !is_receipt_cancelled_status(&r.status),
        Some(s) if s.eq_ignore_ascii_case("all") => true,
        Some(s) => {
            let actual = r.status.trim();
            let actual_is_cancelled = is_receipt_cancelled_status(actual);
            s.split(',').map(str::trim).filter(|t| !t.is_empty()).any(|tok| {
                if tok.eq_ignore_ascii_case("ALL") {
                    true
                } else if tok.eq_ignore_ascii_case("CANCELLED") || tok.eq_ignore_ascii_case("CANCELED") {
                    actual_is_cancelled
                } else if tok.eq_ignore_ascii_case("PAID")
                    || tok.eq_ignore_ascii_case("ACTIVE")
                    || tok.eq_ignore_ascii_case("VALID")
                {
                    !actual_is_cancelled && r.is_paid
                } else if tok.eq_ignore_ascii_case("REPAIRED") {
                    r.is_repaired
                } else {
                    actual.eq_ignore_ascii_case(tok)
                }
            })
        }
    }
}

pub fn format_owner_operator_lines(owner: &str, operator: &str) -> String {
    let o = owner.trim();
    let op = operator.trim();
    if !op.is_empty() && !op.eq_ignore_ascii_case(o) {
        if o.is_empty() {
            format!("संचालक: {op}")
        } else {
            format!("संचालक: {op}\nधनीको नाम: {o}")
        }
    } else {
        o.to_string()
    }
}

pub(crate) fn resolve_receipt_display_vehicle_number(
    r: &ProjectedReceipt,
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
) -> String {
    latest_plates
        .and_then(|idx| {
            idx.resolve_latest_vehicle_number(
                None,
                (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
            )
        })
        .map(str::to_string)
        .unwrap_or_else(|| r.vehicle_number.clone())
}

#[inline]
pub(crate) fn sanitize_csv_cell_cow(raw: &str) -> Cow<'_, str> {
    let trimmed_start = raw.trim_start_matches(' ');
    if trimmed_start.starts_with('=')
        || trimmed_start.starts_with('+')
        || trimmed_start.starts_with('-')
        || trimmed_start.starts_with('@')
        || raw.starts_with('\t')
        || raw.starts_with('\r')
    {
        let mut out = String::with_capacity(raw.len() + 1);
        out.push('\'');
        out.push_str(raw);
        Cow::Owned(out)
    } else {
        Cow::Borrowed(raw)
    }
}

pub fn sanitize_csv_cell(raw: &str) -> String {
    sanitize_csv_cell_cow(raw).into_owned()
}

pub(crate) enum ReceiptScan<'a> {
    Slots {
        index: &'a ReportIndex,
        slots: Vec<u32>,
    },
    AllSlots(&'a [Option<Arc<ProjectedReceipt>>]),
    FallbackHash(std::collections::hash_map::Values<'a, i32, Arc<ProjectedReceipt>>),
}

impl<'a> ReceiptScan<'a> {
    pub(crate) fn into_iter(self) -> ReceiptScanIter<'a> {
        match self {
            Self::Slots { index, slots } => ReceiptScanIter::Slots {
                index,
                slots,
                pos: 0,
            },
            Self::AllSlots(slice) => ReceiptScanIter::AllSlots(slice.iter()),
            Self::FallbackHash(vals) => ReceiptScanIter::FallbackHash(vals),
        }
    }

    pub(crate) fn len_hint(&self) -> usize {
        match self {
            Self::Slots { slots, .. } => slots.len(),
            Self::AllSlots(slice) => slice.len(),
            Self::FallbackHash(vals) => vals.len(),
        }
    }
}

pub(crate) enum ReceiptScanIter<'a> {
    Slots {
        index: &'a ReportIndex,
        slots: Vec<u32>,
        pos: usize,
    },
    AllSlots(std::slice::Iter<'a, Option<Arc<ProjectedReceipt>>>),
    FallbackHash(std::collections::hash_map::Values<'a, i32, Arc<ProjectedReceipt>>),
}

impl<'a> Iterator for ReceiptScanIter<'a> {
    type Item = &'a ProjectedReceipt;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Slots { index, slots, pos } => {
                while *pos < slots.len() {
                    let slot = slots[*pos];
                    *pos += 1;
                    if let Some(arc) = index.get_slot(slot) {
                        return Some(arc.as_ref());
                    }
                }
                None
            }
            Self::AllSlots(iter) => {
                for opt in iter.by_ref() {
                    if let Some(arc) = opt.as_ref() {
                        return Some(arc.as_ref());
                    }
                }
                None
            }
            Self::FallbackHash(iter) => iter.next().map(Arc::as_ref),
        }
    }
}

#[inline]
pub(crate) fn scan_candidate_receipts<'a>(
    index: &'a ReportIndex,
    tenant_sangh_branch: Option<&str>,
    fiscal_year_canonical: Option<&str>,
    branch_lower: Option<&str>,
    fee_head_id: Option<&str>,
    vehicle_key: Option<&str>,
) -> ReceiptScan<'a> {
    if index.slot_arcs.is_empty() && !index.receipts.is_empty() {
        return ReceiptScan::FallbackHash(index.receipts.values());
    }
    if let Some(slots) = index.candidate_slots_vec(
        tenant_sangh_branch,
        fiscal_year_canonical,
        branch_lower,
        fee_head_id,
        vehicle_key,
    ) {
        ReceiptScan::Slots { index, slots }
    } else {
        ReceiptScan::AllSlots(&index.slot_arcs)
    }
}

pub(crate) fn fee_head_matches_caller(fh: &FeeHeadDef, caller: &CallerBranchContext) -> bool {
    if caller.is_super_admin || caller.all_branches {
        return true;
    }
    if let Some(allowed_tenant) = caller.tenant_sangh_branch.as_deref() {
        !fh.sangh_branch.trim().is_empty()
            && sangh_branch_list_matches(allowed_tenant, &fh.sangh_branch)
    } else {
        !caller.is_admin && fh.sangh_branch.trim().is_empty()
    }
}

pub(crate) fn fee_head_matches_caller_or_shared(
    fh: &FeeHeadDef,
    caller: &CallerBranchContext,
    tenant_branch: Option<&str>,
) -> bool {
    if fh.sangh_branch.trim().is_empty() {
        return true;
    }
    if let Some(branch) = tenant_branch {
        sangh_branch_list_matches(branch, &fh.sangh_branch)
    } else {
        fee_head_matches_caller(fh, caller)
    }
}

pub(crate) fn candidate_branch_lower<'a>(
    caller: &CallerBranchContext,
    eff_branch: Option<&'a str>,
    index: &'a ReportIndex,
) -> Option<&'a str> {
    let bl = eff_branch.map(str::trim).filter(|s| !s.is_empty())?;
    // Do not pre-prune by branch name when a non-admin caller has an assigned branch_id
    // (receipts may match by branch_id even when branch_name is empty or renamed), or when
    // the caller has allowed_branch_ids or passed a branch ID.
    if !caller.is_admin
        && caller
            .assigned_branch_id
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        return None;
    }
    if !caller.is_super_admin && !caller.allowed_branch_ids.is_empty() {
        return None;
    }
    if index
        .branches_by_id
        .keys()
        .any(|id| id.eq_ignore_ascii_case(bl))
    {
        return None;
    }
    if index.by_branch_lower.contains_key(bl) || index.branches_by_name_lower.contains_key(bl) {
        Some(bl)
    } else {
        None
    }
}

pub(crate) fn item_matches_fee_head(
    item: &ProjectedReceiptItem,
    fh: &str,
    fh_norm: &str,
    resolved_names_by_id: &FxHashMap<&str, Vec<String>>,
) -> bool {
    item_matches_fee_head_cross_fy(item, fh, fh_norm, &[], resolved_names_by_id)
}

pub(crate) fn item_matches_fee_head_cross_fy(
    item: &ProjectedReceiptItem,
    fh: &str,
    fh_norm: &str,
    target_labels: &[String],
    resolved_names_by_id: &FxHashMap<&str, Vec<String>>,
) -> bool {
    if !item.fee_head_id.is_empty() && item.fee_head_id == fh {
        return true;
    }
    if !item.fee_title_norm.is_empty()
        && (item.fee_title_norm == fh_norm
            || target_labels.iter().any(|l| l == &item.fee_title_norm))
    {
        return true;
    }
    if !item.fee_head_id.is_empty() {
        if let Some(names) = resolved_names_by_id.get(item.fee_head_id.as_str()) {
            if names
                .iter()
                .any(|n| n == fh_norm || target_labels.iter().any(|l| l == n))
            {
                return true;
            }
        }
    }
    false
}

pub(crate) fn resolve_fee_head_target_labels<'a>(
    heads: impl IntoIterator<Item = &'a FeeHeadDef>,
    fh: &str,
    fh_norm: &str,
) -> Vec<String> {
    let mut labels = Vec::new();
    for def in heads {
        let norm = normalize_key(&def.name);
        if norm.is_empty() {
            continue;
        }
        let id_match = !def.id.is_empty() && def.id == fh;
        let name_match = !fh_norm.is_empty() && norm == fh_norm;
        if (id_match || name_match) && !labels.contains(&norm) {
            labels.push(norm);
        }
    }
    labels
}

pub(crate) fn build_resolved_fee_head_names<'a>(
    heads: impl IntoIterator<Item = &'a FeeHeadDef>,
) -> FxHashMap<&'a str, Vec<String>> {
    let mut map: FxHashMap<&'a str, Vec<String>> = FxHashMap::default();
    for fh in heads {
        if fh.id.is_empty() {
            continue;
        }
        let norm = normalize_key(&fh.name);
        if norm.is_empty() {
            continue;
        }
        let entry = map.entry(fh.id.as_str()).or_default();
        if !entry.contains(&norm) {
            entry.push(norm);
        }
    }
    map
}
