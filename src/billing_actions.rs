use crate::resource::{DatabaseResource, ResourceName};
use crate::tqms_integration::VehicleSearchParameters;
use crate::ServerData;
use actix_web::{http::header, http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse};
use chrono::Utc;
use futures_util::stream;
pub use narayani_billing::lodbod::*;
pub use narayani_integrations::send_payment_update_to_lodbod;
use narayani_pdf_pubsub::{
    BranchPdfRenderer, BranchReceiptTemplate, BranchTemplateManifest, BranchTemplateRegistry,
    FileUploadPdfStorage, PdfPubSubBroker, PdfRenderJob, PdfRenderStatus,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock, RwLock};

static IDEMPOTENCY_STORE: OnceLock<narayani_billing::IdempotencyCache<SubmitVehiclePaymentRequest, VehiclePaymentResult>> = OnceLock::new();
static RECONCILIATION_STORE: OnceLock<RwLock<HashMap<String, Vec<VehiclePaymentResult>>>> = OnceLock::new();
static RECEIPT_COUNTER: OnceLock<std::sync::atomic::AtomicU64> = OnceLock::new();
static PDF_BROKER: OnceLock<Arc<PdfPubSubBroker>> = OnceLock::new();
static PDF_TEMPLATE_REGISTRY: OnceLock<Arc<RwLock<BranchTemplateRegistry>>> = OnceLock::new();

pub fn get_pdf_template_registry() -> &'static Arc<RwLock<BranchTemplateRegistry>> {
    PDF_TEMPLATE_REGISTRY.get_or_init(|| Arc::new(RwLock::new(BranchTemplateRegistry::default_registry())))
}

pub fn decode_base64_bytes(input: &str) -> Result<Vec<u8>, String> {
    let trimmed = input.trim();
    let raw_b64 = if let Some(rest) = trimmed.strip_prefix("data:") {
        let Some((_, data_part)) = rest.split_once(";base64,") else {
            return Err("Invalid base64 data URI (expected ';base64,')".to_string());
        };
        data_part
    } else {
        trimmed
    };

    let mut clean: Vec<u8> = Vec::with_capacity(raw_b64.len());
    for b in raw_b64.bytes() {
        if !b.is_ascii_whitespace() {
            clean.push(b);
        }
    }
    if clean.is_empty() {
        return Ok(Vec::new());
    }
    if clean.len() % 4 != 0 {
        return Err("Invalid base64 length".to_string());
    }

    let decode_val = |b: u8| -> Result<u8, String> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(format!("Invalid base64 character '{}'", b as char)),
        }
    };

    let mut out = Vec::with_capacity((clean.len() / 4) * 3);
    for (idx, chunk) in clean.chunks_exact(4).enumerate() {
        let is_last = idx + 1 == clean.len() / 4;
        let pad = match (chunk[2], chunk[3]) {
            (b'=', b'=') => 2,
            (c, b'=') if c != b'=' => 1,
            (c, d) if c != b'=' && d != b'=' => 0,
            _ => return Err("Invalid base64 padding".to_string()),
        };
        if pad > 0 && !is_last {
            return Err("Unexpected '=' padding before end of base64 stream".to_string());
        }
        let v0 = decode_val(chunk[0])?;
        let v1 = decode_val(chunk[1])?;
        let v2 = if pad >= 2 { 0 } else { decode_val(chunk[2])? };
        let v3 = if pad >= 1 { 0 } else { decode_val(chunk[3])? };

        out.push((v0 << 2) | (v1 >> 4));
        if pad < 2 {
            out.push((v1 << 4) | (v2 >> 2));
        }
        if pad < 1 {
            out.push((v2 << 6) | v3);
        }
    }
    Ok(out)
}

pub fn register_branch_pdf_template(template: BranchReceiptTemplate) -> Result<usize, String> {
    let mut guard = get_pdf_template_registry()
        .write()
        .map_err(|_| "PDF template registry lock poisoned".to_string())?;
    Ok(guard.register_or_replace(template))
}

pub fn unregister_branch_pdf_template(sangh_branch: &str) -> bool {
    let Ok(mut guard) = get_pdf_template_registry().write() else {
        return false;
    };
    guard.unregister(sangh_branch)
}

pub fn resolve_registered_pdf_template_for_branch(
    sangh_branch: &str,
) -> Option<BranchReceiptTemplate> {
    let guard = get_pdf_template_registry().read().ok()?;
    guard.get_exact(sangh_branch).cloned()
}

pub fn parse_branch_pdf_template_from_setting_inner(
    inner: &Value,
) -> Result<Option<BranchReceiptTemplate>, String> {
    let is_pdf_doc = inner
        .get("key")
        .and_then(Value::as_str)
        .is_some_and(|k| k.trim().eq_ignore_ascii_case("pdf-template"))
        || inner.get("pdfTemplate").is_some();
    if !is_pdf_doc {
        return Ok(None);
    }

    let container = inner.get("pdfTemplate").unwrap_or(inner);
    let manifest_val = container.get("manifest").unwrap_or(container);
    let mut manifest: BranchTemplateManifest = serde_json::from_value(manifest_val.clone())
        .map_err(|e| format!("Invalid pdfTemplate manifest: {e}"))?;
    if manifest.branch_name.trim().is_empty() {
        if let Some(sb) = narayani_core::extract_sangh_branch_from_value(inner) {
            manifest.branch_name = sb;
        }
    }
    if manifest.branch_slug.trim().is_empty() && !manifest.branch_name.trim().is_empty() {
        manifest.branch_slug = narayani_core::normalize_tenant_slug(&manifest.branch_name);
    }
    if manifest.branch_name.trim().is_empty() || manifest.branch_slug.trim().is_empty() {
        return Err("pdfTemplate manifest requires branchName/branchSlug".to_string());
    }

    let logo_b64 = container
        .get("logoBase64")
        .or_else(|| container.get("logo_base64"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let logo_bytes = match logo_b64 {
        Some(raw) => Some(decode_base64_bytes(raw)?),
        None => None,
    };
    let tpl = BranchReceiptTemplate::from_manifest_and_logo(manifest, logo_bytes.as_deref())?;
    Ok(Some(tpl))
}

pub fn hydrate_branch_pdf_templates_from_cache(cache: &crate::cache::Cache) -> usize {
    let Ok(settings) = cache.read_all(ResourceName::SettingResource) else {
        return 0;
    };
    let mut sorted: Vec<&DatabaseResource> = settings;
    sorted.sort_by_key(|r| r.id.unwrap_or(0));
    let mut count = 0usize;
    for res in sorted {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        match parse_branch_pdf_template_from_setting_inner(inner) {
            Ok(Some(tpl)) => {
                if register_branch_pdf_template(tpl).is_ok() {
                    count += 1;
                }
            }
            Ok(None) => {}
            Err(err) => {
                eprintln!(
                    "Warning: skipping malformed PDF template SettingResource {:?}: {err}",
                    res.id
                );
            }
        }
    }
    count
}

pub fn parse_forced_query_param(req: &HttpRequest) -> Option<bool> {
    for pair in req.query_string().split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k.trim().eq_ignore_ascii_case("forced") {
            let val = v.trim();
            if val.eq_ignore_ascii_case("true") || val == "1" {
                return Some(true);
            }
            if val.eq_ignore_ascii_case("false") || val == "0" {
                return Some(false);
            }
            return None;
        }
    }
    None
}

fn collect_vehicle_history_identities(
    cache: &crate::cache::Cache,
    vid: &str,
    vnum: &str,
) -> (HashSet<String>, HashSet<String>) {
    let vid_clean = narayani_core::normalize_ascii_digits(vid.trim()).to_ascii_lowercase();
    let vnum_ascii = narayani_core::normalize_ascii_digits(vnum.trim());
    if !cache.is_history_dirty() {
        let derived = cache.derived_snapshot();
        if vid_clean.is_empty() {
            let vnum_opt = (!vnum.trim().is_empty()).then_some(vnum.trim());
            let (vids, plates, _, _, _) = derived
                .history_search_unscoped
                .collect_identities(None, None, vnum_opt);
            return (vids, plates);
        }
        let (mut vids, mut plates, _, _, _) = derived
            .history_search_index
            .collect_identities(None, Some(&vid_clean), None);
        vids.insert(vid_clean.clone());
        let vnum_norm = normalize_vehicle_number(&vnum_ascii);
        if !vnum_norm.is_empty() {
            plates.insert(vnum_norm.clone());
        }
        if let Some(canon) = narayani_plate::canonical_normalized_key(&vnum_ascii) {
            plates.insert(canon);
        }
        if !vnum_ascii.is_empty() {
            if let Some(res) = cache.find_vehicle_history_indexed(
                None,
                None,
                Some(&vid_clean),
                Some(vnum_ascii.as_str()),
            ) {
                if let Some(inner) = res.inner_content.as_ref() {
                    let (_, h_vids, h_norms) =
                        crate::vehicle_history::extract_all_identifiers_from_history(inner);
                    for v in h_vids {
                        let vl = narayani_core::normalize_ascii_digits(v.trim()).to_ascii_lowercase();
                        if !vl.is_empty() {
                            vids.insert(vl);
                        }
                    }
                    for n in h_norms {
                        if !n.is_empty() {
                            plates.insert(n.clone());
                            if let Some(c) = narayani_plate::canonical_normalized_key(&n) {
                                plates.insert(c);
                            }
                        }
                    }
                }
            }
        }
        return (vids, plates);
    }

    let mut vids: HashSet<String> = HashSet::new();
    let mut plates: HashSet<String> = HashSet::new();
    if !vid_clean.is_empty() {
        vids.insert(vid_clean.clone());
    }
    let vnum_ascii = narayani_core::normalize_ascii_digits(vnum.trim());
    let vnum_norm = normalize_vehicle_number(&vnum_ascii);
    if !vnum_norm.is_empty() {
        plates.insert(vnum_norm);
    }
    if let Some(canon) = narayani_plate::canonical_normalized_key(&vnum_ascii) {
        plates.insert(canon);
    }

    let Ok(histories) = cache.read_all(ResourceName::VehicleHistoryResource) else {
        return (vids, plates);
    };
    let groups: Vec<(Vec<String>, Vec<String>)> = histories
        .into_iter()
        .filter_map(|h| h.inner_content.as_ref())
        .map(|inner| {
            let (_, h_vids, h_norms) =
                crate::vehicle_history::extract_all_identifiers_from_history(inner);
            let h_vids_lc = h_vids
                .into_iter()
                .map(|v| narayani_core::normalize_ascii_digits(v.trim()).to_ascii_lowercase())
                .filter(|v| !v.is_empty())
                .collect();
            (h_vids_lc, h_norms)
        })
        .collect();

    loop {
        let mut changed = false;
        for (hv, hn) in &groups {
            let vid_hit = hv.iter().any(|v| vids.contains(v));
            // Item 9: When caller supplied non-empty VehicleId B, never expand via a reused plate
            // through a history group belonging exclusively to different VehicleId(s).
            if !vid_clean.is_empty() && !vid_hit && !hv.is_empty() {
                continue;
            }
            let hit = vid_hit
                || hn.iter().any(|n| {
                    plates.contains(n)
                        || narayani_plate::canonical_normalized_key(n)
                            .is_some_and(|c| plates.contains(&c))
                });
            if hit {
                for v in hv {
                    changed |= vids.insert(v.clone());
                }
                for n in hn {
                    changed |= plates.insert(n.clone());
                    if let Some(c) = narayani_plate::canonical_normalized_key(n) {
                        changed |= plates.insert(c);
                    }
                }
            }
        }
        if !changed {
            break;
        }
    }

    (vids, plates)
}

fn format_sequence_violation_details(violations: &[PaymentSequenceViolation]) -> Vec<String> {
    violations
        .iter()
        .map(|v| {
            format!(
                "Fee {}: clear outstanding previous month(s) [{}] before paying [{}]",
                v.fee_key,
                v.missing_periods.join(", "),
                v.requested_periods.join(", ")
            )
        })
        .collect()
}

fn resolve_period_start_for_selected_fees(selected_fees: &[SelectedFee]) -> Option<String> {
    let mut best: Option<(BsMonth, String)> = None;
    for fee in selected_fees {
        for p in &fee.periods {
            if let Some(bm) = parse_bs_month_period_id(&p.period_id) {
                let bs_start = format!("{:04}-{:02}-01", bm.year, bm.month);
                if best.as_ref().is_none_or(|(cur, _)| bm < *cur) {
                    best = Some((bm, bs_start));
                }
            }
        }
    }
    best.map(|(_, start)| start)
}

fn parse_flexible_ad_date(raw: &str) -> Option<chrono::NaiveDate> {
    let normalized = narayani_core::normalize_ascii_digits(raw.trim()).replace('/', "-");
    let date_part = normalized.split('T').next().unwrap_or(normalized.as_str()).trim();
    let padded = {
        let parts: Vec<&str> = date_part.split('-').collect();
        if parts.len() == 3
            && parts[0].len() == 4
            && parts[1].chars().all(|c| c.is_ascii_digit())
            && parts[2].chars().all(|c| c.is_ascii_digit())
        {
            format!(
                "{}-{:0>2}-{:0>2}",
                parts[0],
                parts[1],
                parts[2]
            )
        } else {
            date_part.to_string()
        }
    };
    narayani_date::parse_ad_naive_date(&padded)
        .or_else(|| narayani_date::parse_naive_date_converting_bs_to_ad(&padded))
}

fn item_is_periodic_validity_extending(item: &Value) -> bool {
    let freq_str = item
        .get("frequency")
        .or_else(|| item.get("billingPeriodType"))
        .or_else(|| item.get("periodType"))
        .or_else(|| item.get("period"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase())
        .unwrap_or_default();
    if matches!(
        freq_str.as_str(),
        "ONE_TIME" | "ONETIME" | "ONCE" | "SINGLE" | "NON_PERIODIC"
    ) {
        return false;
    }
    let validity_str = item
        .get("validity")
        .or_else(|| item.get("validityType"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase())
        .unwrap_or_default();
    if matches!(validity_str.as_str(), "END_OF_FISCAL_YEAR" | "FISCAL_YEAR_END")
        && !matches!(freq_str.as_str(), "PERIODIC" | "MONTH" | "MONTHLY")
    {
        return false;
    }
    if matches!(
        freq_str.as_str(),
        "MONTH" | "MONTHLY" | "FISCAL_YEAR" | "FISCALYEAR" | "YEAR" | "YEARLY" | "ANNUAL"
    ) || freq_str.contains("MONTH")
        || freq_str.contains("YEAR")
    {
        return true;
    }
    if item
        .get("billingMonths")
        .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())))
        .is_some_and(|m| m >= 1.0)
    {
        return true;
    }
    if item
        .get("periodId")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
    {
        return true;
    }
    if item
        .get("periods")
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty())
    {
        return true;
    }
    false
}

fn periodic_item_fee_key(item: &Value) -> String {
    for k in ["feeHeadId", "fee_head_id", "ruleId", "feeId"] {
        if let Some(v) = item.get(k) {
            let s = match v {
                Value::String(s) => s.trim().to_string(),
                Value::Number(n) => n.to_string(),
                _ => String::new(),
            };
            if !s.is_empty() {
                return format!("id:{s}");
            }
        }
    }
    for k in ["title", "name", "feeTitle"] {
        if let Some(s) = item.get(k).and_then(Value::as_str) {
            let norm = s.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
            if !norm.is_empty() {
                return format!("t:{norm}");
            }
        }
    }
    "__periodic__".to_string()
}

/// Bug 4: Reject empty `{}`, `null` `inner_content`, or bills lacking both non-empty `items` and positive `total`.
pub(crate) fn validate_bill_payload_non_empty(inner_opt: Option<&Value>) -> Result<(), String> {
    let Some(inner) = inner_opt.and_then(Value::as_object) else {
        return Err("Bill payload inner_content must be a non-empty JSON object".to_string());
    };
    if inner.is_empty() {
        return Err("Bill payload cannot be empty".to_string());
    }
    let has_items = inner
        .get("items")
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty());
    let has_positive_total = inner
        .get("total")
        .and_then(|v| {
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
        })
        .is_some_and(|t| t.is_finite() && t > 0.0);
    if !has_items && !has_positive_total {
        return Err("Bill payload must include at least one item or a positive total".to_string());
    }
    Ok(())
}

pub(crate) struct ValidityOverlapError {
    pub existing_valid_until: String,
    pub requested_period_end: String,
    pub message: String,
}

/// New 1: Hard-blocks creating a periodic/validity-extending bill whose `periodEnd <= max_existing_period_end`
/// or whose `[periodStart, periodEnd]` overlaps an existing non-cancelled paid periodic bill for the
/// same vehicle & fee head (respecting Item 9 distinct `VehicleId` isolation).
pub(crate) fn check_periodic_validity_overlap<'a, I>(
    candidate_inner: &Value,
    existing_bills: I,
    hist_vids: &HashSet<String>,
    hist_norms: &HashSet<String>,
) -> Option<ValidityOverlapError>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let items_opt = candidate_inner.get("items").and_then(Value::as_array);
    let cand_periodic_keys: HashSet<String> = match items_opt {
        Some(items) if !items.is_empty() => items
            .iter()
            .filter(|item| item_is_periodic_validity_extending(item))
            .map(periodic_item_fee_key)
            .collect(),
        _ => {
            let has_months = candidate_inner
                .get("billingMonths")
                .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())))
                .is_some_and(|m| m >= 1.0);
            let is_membership = candidate_inner
                .get("billingType")
                .or_else(|| candidate_inner.get("billType"))
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("MEMBERSHIP"));
            if has_months || is_membership {
                HashSet::from(["__periodic__".to_string()])
            } else {
                HashSet::new()
            }
        }
    };
    if cand_periodic_keys.is_empty() {
        return None;
    }

    let req_end_raw = candidate_inner
        .get("periodEnd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let req_end = parse_flexible_ad_date(req_end_raw)?;
    let req_start_raw = candidate_inner
        .get("periodStart")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let req_start = req_start_raw.and_then(parse_flexible_ad_date).unwrap_or(req_end);

    let (cand_vid, cand_vnum) = extract_bill_vehicle_identity(candidate_inner);
    let cand_vid_lc = narayani_core::normalize_ascii_digits(cand_vid.trim()).to_ascii_lowercase();
    let cand_vnorm = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(&cand_vnum));
    let cand_canon = narayani_plate::canonical_normalized_key(&cand_vnum);
    let cand_branch = extract_bill_sangh_branch(candidate_inner);

    let mut all_vids: HashSet<String> = hist_vids
        .iter()
        .map(|s| narayani_core::normalize_ascii_digits(s.trim()).to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if !cand_vid_lc.is_empty() {
        all_vids.insert(cand_vid_lc.clone());
    }
    let mut all_plates: HashSet<String> = HashSet::new();
    for p in hist_norms {
        let norm = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(p.trim()));
        if !norm.is_empty() {
            all_plates.insert(norm);
        }
        if let Some(c) = narayani_plate::canonical_normalized_key(p.trim()) {
            all_plates.insert(c);
        }
    }
    if !cand_vnorm.is_empty() {
        all_plates.insert(cand_vnorm);
    }
    if let Some(c) = cand_canon {
        all_plates.insert(c);
    }

    let mut max_existing_end: Option<(chrono::NaiveDate, String)> = None;
    let mut overlap_hit: Option<(chrono::NaiveDate, String)> = None;

    for bill in existing_bills {
        let Some(inner) = bill.inner_content.as_ref() else {
            continue;
        };
        if crate::dashboard_statistics::is_bill_ignored(inner) {
            continue;
        }
        let status = inner
            .get("status")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .unwrap_or_else(|| "PAID".to_string());
        if matches!(
            status.as_str(),
            "CANCELLED" | "CANCELED" | "DELETED" | "AMENDED" | "ROLLED_BACK" | "VOID"
        ) {
            continue;
        }
        let exist_branch = bill
            .sangh_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| extract_bill_sangh_branch(inner));
        let same_branch = match (cand_branch.as_deref(), exist_branch.as_deref()) {
            (Some(cb), Some(eb)) => branch_matches(cb, eb),
            (None, None) => true,
            _ => false,
        };
        if !same_branch {
            continue;
        }

        let (e_vid, e_vnum) = extract_bill_vehicle_identity(inner);
        let e_vid_lc = narayani_core::normalize_ascii_digits(e_vid.trim()).to_ascii_lowercase();
        let e_vnorm = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(&e_vnum));
        let e_canon = narayani_plate::canonical_normalized_key(&e_vnum);

        // Item 9: When BOTH bills have non-empty VehicleIds and they differ, treat as distinct vehicles.
        let same_vehicle = if !cand_vid_lc.is_empty() && !e_vid_lc.is_empty() {
            cand_vid_lc == e_vid_lc || all_vids.contains(&e_vid_lc)
        } else {
            (!e_vid_lc.is_empty() && all_vids.contains(&e_vid_lc))
                || (!e_vnorm.is_empty() && all_plates.contains(&e_vnorm))
                || e_canon.as_ref().is_some_and(|c| all_plates.contains(c))
        };
        if !same_vehicle {
            continue;
        }

        let exist_periodic_keys: HashSet<String> = match inner.get("items").and_then(Value::as_array) {
            Some(items) if !items.is_empty() => items
                .iter()
                .filter(|item| item_is_periodic_validity_extending(item))
                .map(periodic_item_fee_key)
                .collect(),
            _ => {
                let has_months = inner
                    .get("billingMonths")
                    .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())))
                    .is_some_and(|m| m >= 1.0);
                let is_membership = inner
                    .get("billingType")
                    .or_else(|| inner.get("billType"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("MEMBERSHIP"));
                if has_months || is_membership {
                    HashSet::from(["__periodic__".to_string()])
                } else {
                    HashSet::new()
                }
            }
        };
        if exist_periodic_keys.is_empty() {
            continue;
        }
        let shares_fee_head = cand_periodic_keys.contains("__periodic__")
            || exist_periodic_keys.contains("__periodic__")
            || cand_periodic_keys
                .iter()
                .any(|k| exist_periodic_keys.contains(k));
        if !shares_fee_head {
            continue;
        }

        let Some(exist_end_raw) = inner
            .get("periodEnd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(exist_end) = parse_flexible_ad_date(exist_end_raw) else {
            continue;
        };
        let exist_start = inner
            .get("periodStart")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(parse_flexible_ad_date)
            .unwrap_or(exist_end);

        if max_existing_end.as_ref().is_none_or(|(d, _)| exist_end > *d) {
            max_existing_end = Some((exist_end, exist_end_raw.to_string()));
        }
        if req_start <= exist_end && req_end >= exist_start {
            if overlap_hit.as_ref().is_none_or(|(d, _)| exist_end > *d) {
                overlap_hit = Some((exist_end, exist_end_raw.to_string()));
            }
        }
    }

    if let Some((max_end, max_end_raw)) = max_existing_end {
        if req_end <= max_end {
            return Some(ValidityOverlapError {
                existing_valid_until: max_end_raw.clone(),
                requested_period_end: req_end_raw.to_string(),
                message: format!(
                    "Requested periodic validity end ({req_end_raw}) does not extend beyond existing paid validity ({max_end_raw})."
                ),
            });
        }
    }
    if let Some((_, exist_end_raw)) = overlap_hit {
        return Some(ValidityOverlapError {
            existing_valid_until: exist_end_raw.clone(),
            requested_period_end: req_end_raw.to_string(),
            message: format!(
                "Requested periodic billing period overlaps an already-paid validity period ending {exist_end_raw}."
            ),
        });
    }
    None
}

pub(crate) fn resolve_period_end_for_selected_fees(selected_fees: &[SelectedFee]) -> Option<String> {
    let mut best_due: Option<String> = None;
    let mut update_best = |due: String| {
        let trimmed = due.trim();
        if !trimmed.is_empty() && best_due.as_deref().is_none_or(|cur| trimmed > cur) {
            best_due = Some(trimmed.to_string());
        }
    };

    for fee in selected_fees {
        let fy = if fee.fiscal_year.trim().is_empty() {
            "2083/84"
        } else {
            fee.fiscal_year.trim()
        };
        let month_periods = generate_month_periods(fy);
        let period_due_by_id: HashMap<String, String> = month_periods
            .iter()
            .map(|(pid, _label, due)| (pid.clone(), due.clone()))
            .collect();
        let fy_end_due = month_periods.last().map(|(_pid, _label, due)| due.clone());

        if fee.periods.is_empty() {
            if let Some(due) = fy_end_due {
                update_best(due);
            }
            continue;
        }

        for p in &fee.periods {
            let pid = p.period_id.trim();
            if let Some(bm) = parse_bs_month_period_id(pid) {
                if let Some(due) = period_due_by_id.get(&bm.format_period_id()) {
                    update_best(due.clone());
                } else if let Some(due) = generate_month_periods(&format!("{}/{}", bm.year, (bm.year + 1) % 100))
                    .into_iter()
                    .find(|(k, _, _)| k == &bm.format_period_id())
                    .map(|(_, _, d)| d)
                {
                    update_best(due);
                }
            } else if pid.contains('/') {
                if let Some(due) = generate_month_periods(pid)
                    .last()
                    .map(|(_k, _l, d)| d.clone())
                {
                    update_best(due);
                }
            } else if let Some(ref due) = fy_end_due {
                update_best(due.clone());
            }
        }
    }
    best_due
}

fn extract_persisted_bill_receipt_url(resource: &DatabaseResource) -> Option<String> {
    let inner = resource.inner_content.as_ref()?;
    inner
        .get("receiptUrl")
        .or_else(|| inner.get("receipt_url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn parse_lodbod_billing_id(billing_id: &str) -> Option<i32> {
    let trimmed = billing_id.trim();
    let raw = trimmed
        .strip_prefix("BILL-")
        .or_else(|| trimmed.strip_prefix("bill-"))
        .unwrap_or(trimmed)
        .trim();
    raw.parse::<i32>().ok().filter(|&id| id > 0)
}

fn bill_pdf_lock_stripe(bill_id: i32) -> &'static tokio::sync::Mutex<()> {
    const BILL_PDF_LOCK_STRIPES: usize = 64;
    static LOCKS: OnceLock<Vec<tokio::sync::Mutex<()>>> = OnceLock::new();
    let stripes = LOCKS.get_or_init(|| {
        (0..BILL_PDF_LOCK_STRIPES)
            .map(|_| tokio::sync::Mutex::new(()))
            .collect()
    });
    let idx = (bill_id.max(0) as usize) % BILL_PDF_LOCK_STRIPES;
    &stripes[idx]
}

fn build_pdf_render_job_for_bill(bill_id: i32, resource: &DatabaseResource) -> PdfRenderJob {
    let inner = resource.inner_content.as_ref();
    let vehicle_obj = inner.and_then(|i| i.get("vehicle"));
    let vehicle_id = vehicle_obj
        .and_then(|v| v.get("id"))
        .and_then(|v| {
            v.as_str()
                .map(str::trim)
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .unwrap_or_default();
    let vehicle_number = vehicle_obj
        .and_then(|v| v.get("vehicleNumber"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    let sangh_branch = resource
        .sangh_branch
        .clone()
        .or_else(|| narayani_core::extract_sangh_branch_from_resource(resource));
    let lodbod_payment_reference_id = inner
        .and_then(|i| i.get("lodbodPaymentReferenceId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    let esewa_transaction_id = inner
        .and_then(extract_bill_transaction_id)
        .unwrap_or_default();
    let receipt_number = inner
        .and_then(|i| {
            ["receiptNumber", "receiptNo", "billNumber"]
                .iter()
                .find_map(|k| {
                    i.get(*k)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                })
        })
        .unwrap_or_else(|| format!("BILL-{bill_id}"));
    let paid_amount = inner
        .and_then(|i| {
            ["total", "paidAmount", "subtotal"].iter().find_map(|k| {
                i.get(*k).and_then(|v| {
                    v.as_f64()
                        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
                })
            })
        })
        .map(|amt| format!("{amt:.2}"))
        .unwrap_or_else(|| "0.00".to_string());
    let currency = inner
        .and_then(|i| i.get("currency"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| "NPR".to_string());
    let processed_at = Utc::now().to_rfc3339();
    let bill_payload = resource
        .inner_content
        .clone()
        .unwrap_or_else(|| serde_json::json!({}));

    PdfRenderJob {
        job_id: format!(
            "pdf-{}-{}",
            bill_id,
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ),
        bill_id,
        billing_id: format!("BILL-{bill_id}"),
        lodbod_payment_reference_id,
        esewa_transaction_id,
        vehicle_id,
        vehicle_number,
        sangh_branch,
        receipt_number,
        paid_amount,
        currency,
        processed_at,
        bill_payload,
    }
}

async fn persist_bill_receipt_metadata_with_fallback(
    s_data: &ServerData,
    bill_id: i32,
    fallback_bill: Option<&DatabaseResource>,
    receipt_status: &str,
    receipt_url: Option<&str>,
) -> Option<DatabaseResource> {
    let updated_resource = {
        let mut cache = s_data.cache.write().await;
        let base_opt = cache
            .read_ref(ResourceName::BillResource, bill_id)
            .cloned()
            .or_else(|| fallback_bill.cloned());
        if let Some(mut updated) = base_opt {
            updated.id = Some(bill_id);
            updated.resource_name = Some(ResourceName::BillResource);
            if updated.inner_content.is_none() {
                updated.inner_content = Some(serde_json::json!({}));
            }
            if let Some(Value::Object(ref mut map)) = updated.inner_content {
                map.insert(
                    "receiptStatus".to_string(),
                    Value::String(receipt_status.to_string()),
                );
                if let Some(url) = receipt_url {
                    map.insert("receiptUrl".to_string(), Value::String(url.to_string()));
                }
            }
            cache.write(ResourceName::BillResource, bill_id, updated.clone());
            Some(updated)
        } else {
            None
        }
    };

    if let Some(ref updated) = updated_resource {
        let _ = s_data
            .db
            .update_resource(ResourceName::BillResource, bill_id, updated)
            .await;
    }

    updated_resource
}

async fn persist_bill_receipt_metadata(
    s_data: &ServerData,
    bill_id: i32,
    receipt_status: &str,
    receipt_url: Option<&str>,
) -> Option<DatabaseResource> {
    persist_bill_receipt_metadata_with_fallback(s_data, bill_id, None, receipt_status, receipt_url)
        .await
}

async fn ensure_bill_receipt_url(
    s_data: &ServerData,
    bill_id: i32,
) -> Option<(String, DatabaseResource)> {
    if bill_id <= 0 {
        return None;
    }

    // Fast path: already cached with persisted receiptUrl
    {
        let cache = s_data.cache.read().await;
        if let Some(existing) = cache.read_ref(ResourceName::BillResource, bill_id) {
            if let Some(url) = extract_persisted_bill_receipt_url(existing) {
                return Some((url, existing.clone()));
            }
        }
    }

    // Serialize per-bill stripe to prevent duplicate PDF renders on concurrent requests
    let _guard = bill_pdf_lock_stripe(bill_id).lock().await;

    let cached_opt = {
        let cache = s_data.cache.read().await;
        cache.read_ref(ResourceName::BillResource, bill_id).cloned()
    };
    let resource = match cached_opt {
        Some(existing) => {
            if let Some(url) = extract_persisted_bill_receipt_url(&existing) {
                return Some((url, existing));
            }
            existing
        }
        None => {
            let db_res = s_data
                .db
                .read_resource(ResourceName::BillResource, bill_id)
                .await
                .ok()
                .filter(|r| r.id.is_some())?;
            if let Some(url) = extract_persisted_bill_receipt_url(&db_res) {
                s_data
                    .cache
                    .write()
                    .await
                    .write(ResourceName::BillResource, bill_id, db_res.clone());
                return Some((url, db_res));
            }
            db_res
        }
    };

    let job = build_pdf_render_job_for_bill(bill_id, &resource);
    let sub = get_pdf_broker().publish(job).ok()?;
    let event = sub.recv().await?;
    if !matches!(event.status, PdfRenderStatus::Generated) {
        return None;
    }
    let raw_url = event
        .receipt_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();

    let updated = persist_bill_receipt_metadata_with_fallback(
        s_data,
        bill_id,
        Some(&resource),
        "GENERATED",
        Some(&raw_url),
    )
    .await
    .unwrap_or_else(|| {
        let mut fallback = resource;
        fallback.id = Some(bill_id);
        if let Some(Value::Object(ref mut map)) = fallback.inner_content {
            map.insert(
                "receiptStatus".to_string(),
                Value::String("GENERATED".to_string()),
            );
            map.insert("receiptUrl".to_string(), Value::String(raw_url.clone()));
        }
        fallback
    });

    Some((raw_url, updated))
}

async fn resolve_missing_receipt_urls_batch(
    s_data: &ServerData,
    bill_ids: Vec<i32>,
) -> HashMap<i32, String> {
    use futures_util::StreamExt;
    stream::iter(bill_ids)
        .map(|bill_id| async move {
            ensure_bill_receipt_url(s_data, bill_id)
                .await
                .map(|(raw_url, _)| (bill_id, resolve_public_asset_url(&raw_url)))
        })
        .buffer_unordered(8)
        .filter_map(|opt| async move { opt })
        .collect()
        .await
}

async fn backfill_missing_payment_history_receipt_urls(
    s_data: &ServerData,
    history: &mut [PaymentHistoryItem],
) {
    let mut missing_ids: Vec<i32> = Vec::new();
    let mut seen: HashSet<i32> = HashSet::new();
    for item in history.iter() {
        let has_url = item
            .receipt_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if !has_url {
            if let Some(bill_id) = parse_lodbod_billing_id(&item.billing_id) {
                if seen.insert(bill_id) {
                    missing_ids.push(bill_id);
                }
            }
        }
    }
    if missing_ids.is_empty() {
        return;
    }

    let resolved = resolve_missing_receipt_urls_batch(s_data, missing_ids).await;
    if resolved.is_empty() {
        return;
    }
    for item in history.iter_mut() {
        let has_url = item
            .receipt_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if !has_url {
            if let Some(bill_id) = parse_lodbod_billing_id(&item.billing_id) {
                if let Some(url) = resolved.get(&bill_id) {
                    item.receipt_url = Some(url.clone());
                }
            }
        }
    }
}

async fn backfill_missing_status_receipt_urls(
    s_data: &ServerData,
    vehicles: &mut [PaymentStatusVehicleItem],
) {
    let mut missing_ids: Vec<i32> = Vec::new();
    let mut seen: HashSet<i32> = HashSet::new();
    for item in vehicles.iter() {
        let has_url = item
            .receipt_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if item.status == "SUCCESS" && !has_url {
            if let Some(bill_id) = item
                .billing_id
                .as_deref()
                .and_then(parse_lodbod_billing_id)
            {
                if seen.insert(bill_id) {
                    missing_ids.push(bill_id);
                }
            }
        }
    }
    if missing_ids.is_empty() {
        return;
    }

    let resolved = resolve_missing_receipt_urls_batch(s_data, missing_ids).await;
    if resolved.is_empty() {
        return;
    }
    for item in vehicles.iter_mut() {
        let has_url = item
            .receipt_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if item.status == "SUCCESS" && !has_url {
            if let Some(bill_id) = item
                .billing_id
                .as_deref()
                .and_then(parse_lodbod_billing_id)
            {
                if let Some(url) = resolved.get(&bill_id) {
                    item.receipt_url = Some(url.clone());
                    item.receipt_status = Some("GENERATED".to_string());
                }
            }
        }
    }
}

async fn dispatch_bill_payment_webhook(
    s_data: &ServerData,
    bill: &DatabaseResource,
    event_type: &str,
    is_lodbod_origin: bool,
) {
    if narayani_integrations::resolve_lodbod_webhook_url().is_none() {
        return;
    }
    let backfilled_bill = if extract_persisted_bill_receipt_url(bill).is_none() {
        if let Some(bill_id) = bill.id.filter(|&id| id > 0) {
            ensure_bill_receipt_url(s_data, bill_id)
                .await
                .map(|(_, updated)| updated)
        } else {
            None
        }
    } else {
        None
    };
    let effective_bill = backfilled_bill.as_ref().unwrap_or(bill);
    let payload = {
        let cache = s_data.cache.read().await;
        let settings = cache
            .read_all(ResourceName::SettingResource)
            .unwrap_or_default();
        build_aggregated_lodbod_payment_webhook(effective_bill, event_type, &settings)
    };
    narayani_integrations::spawn_lodbod_payment_update(payload, is_lodbod_origin);
}

fn counter_bill_bg_semaphore() -> &'static Arc<tokio::sync::Semaphore> {
    static SEM: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    SEM.get_or_init(|| {
        let cap = std::env::var("COUNTER_BILL_BG_CONCURRENCY")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(16)
            .clamp(1, 64);
        Arc::new(tokio::sync::Semaphore::new(cap))
    })
}

fn spawn_counter_bill_pdf_and_webhook(
    s_data: Arc<ServerData>,
    bill_id: i32,
    resource: DatabaseResource,
) {
    let job = build_pdf_render_job_for_bill(bill_id, &resource);

    match get_pdf_broker().publish(job) {
        Ok(sub) => {
            let bg_sem = Arc::clone(counter_bill_bg_semaphore());
            tokio::spawn(async move {
                let _permit = bg_sem.acquire_owned().await.ok();
                let (receipt_status, receipt_url) = match sub.recv().await {
                    Some(event) if matches!(event.status, PdfRenderStatus::Generated) => {
                        ("GENERATED", event.receipt_url)
                    }
                    _ => ("FAILED", None),
                };

                let updated_resource =
                    persist_bill_receipt_metadata(&s_data, bill_id, receipt_status, receipt_url.as_deref())
                        .await;
                let webhook_bill = updated_resource.as_ref().unwrap_or(&resource);
                dispatch_bill_payment_webhook(
                    &s_data,
                    webhook_bill,
                    LODBOD_EVENT_PAYMENT_RECORDED,
                    false,
                )
                .await;
            });
        }
        Err(_) => {
            let bg_sem = Arc::clone(counter_bill_bg_semaphore());
            tokio::spawn(async move {
                let _permit = bg_sem.acquire_owned().await.ok();
                let updated_resource =
                    persist_bill_receipt_metadata(&s_data, bill_id, "FAILED", None).await;
                let webhook_bill = updated_resource.as_ref().unwrap_or(&resource);
                dispatch_bill_payment_webhook(
                    &s_data,
                    webhook_bill,
                    LODBOD_EVENT_PAYMENT_RECORDED,
                    false,
                )
                .await;
            });
        }
    }
}

fn build_pdf_storage() -> FileUploadPdfStorage {
    #[cfg(test)]
    {
        let mut cfg = narayani_file_upload::FileUploadConfig::from_env();
        cfg.upload_dir = std::env::temp_dir().join("narayani_test_pdf_uploads");
        FileUploadPdfStorage::new(cfg)
    }
    #[cfg(not(test))]
    {
        FileUploadPdfStorage::from_env()
    }
}

pub fn init_pdf_pubsub_workers(worker_count: usize) {
    let _ = PDF_BROKER.get_or_init(|| {
        Arc::new(PdfPubSubBroker::start_workers(
            worker_count,
            Arc::new(BranchPdfRenderer::new_shared(Arc::clone(
                get_pdf_template_registry(),
            ))),
            Arc::new(build_pdf_storage()),
        ))
    });
}

fn get_pdf_broker() -> &'static Arc<PdfPubSubBroker> {
    PDF_BROKER.get_or_init(|| {
        let count = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .max(2);
        Arc::new(PdfPubSubBroker::start_workers(
            count,
            Arc::new(BranchPdfRenderer::new_shared(Arc::clone(
                get_pdf_template_registry(),
            ))),
            Arc::new(build_pdf_storage()),
        ))
    })
}

fn resolve_selected_fiscal_year_for_branch_from_cache(
    cache: &crate::cache::Cache,
    branch: Option<&str>,
) -> String {
    cache.active_fiscal_year_for_branch(branch).full
}

#[allow(dead_code)]
fn resolve_selected_fiscal_year_from_cache(cache: &crate::cache::Cache) -> String {
    resolve_selected_fiscal_year_for_branch_from_cache(cache, None)
}

fn get_idempotency_store() -> &'static narayani_billing::IdempotencyCache<SubmitVehiclePaymentRequest, VehiclePaymentResult> {
    IDEMPOTENCY_STORE.get_or_init(narayani_billing::IdempotencyCache::new)
}

fn get_reconciliation_store() -> &'static RwLock<HashMap<String, Vec<VehiclePaymentResult>>> {
    RECONCILIATION_STORE.get_or_init(|| RwLock::new(HashMap::new()))
}


pub(crate) fn normalize_bill_counter_tenant_slug(res: &DatabaseResource) -> String {
    narayani_core::extract_sangh_branch_from_resource(res)
        .and_then(|sb| {
            narayani_core::primary_sangh_branch(&sb)
                .map(|p| narayani_core::normalize_tenant_slug(&p))
                .or_else(|| Some(narayani_core::normalize_tenant_slug(&sb)))
        })
        .unwrap_or_default()
}

fn counter_branch_fields_from_inner(inner: &Value) -> (String, String, String) {
    let mut b_id = narayani_core::extract_string_or_int(
        inner.get("branchId").or_else(|| inner.get("branch_id")),
    )
    .unwrap_or_default();
    let mut b_code = inner
        .get("BranchCode")
        .or_else(|| inner.get("branchCode"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    let mut b_name = inner
        .get("branchName")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string();

    if let Some(b_str) = inner.get("branch").and_then(Value::as_str) {
        if b_name.is_empty() {
            b_name = b_str.trim().to_string();
        }
    } else if let Some(b_obj) = inner.get("branch").and_then(Value::as_object) {
        if b_id.is_empty() {
            b_id = narayani_core::extract_string_or_int(
                b_obj.get("id").or_else(|| b_obj.get("branchId")),
            )
            .unwrap_or_default();
        }
        if b_code.is_empty() {
            b_code = b_obj
                .get("BranchCode")
                .or_else(|| b_obj.get("branchCode"))
                .or_else(|| b_obj.get("code"))
                .or_else(|| b_obj.get("codeNumber"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_string();
        }
        if b_name.is_empty() {
            b_name = b_obj
                .get("name")
                .or_else(|| b_obj.get("branchName"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_string();
        }
    }
    (b_id, b_code, b_name)
}

fn find_matching_branch_for_bill<'a>(
    cache: &'a crate::cache::Cache,
    tenant_slug: &str,
    b_id: &str,
    b_code: &str,
    b_name: &str,
) -> Option<&'a DatabaseResource> {
    if b_id.is_empty() && b_code.is_empty() && b_name.is_empty() {
        return None;
    }
    let map = cache.cache.get(&ResourceName::BranchResource)?;
    let mut best: Option<(u8, i32, &DatabaseResource)> = None;
    for res in map.values() {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        let res_slug = normalize_bill_counter_tenant_slug(res);
        let tenant_rank = if tenant_slug.is_empty() {
            if res_slug.is_empty() { 2 } else { 1 }
        } else if res_slug == tenant_slug {
            2
        } else if res_slug.is_empty() {
            1
        } else {
            continue;
        };

        let id_match = !b_id.is_empty()
            && (res.id.is_some_and(|i| i.to_string() == b_id)
                || narayani_core::extract_string_or_int(inner.get("id"))
                    .is_some_and(|i| i == b_id));
        let code_match = !b_code.is_empty()
            && narayani_core::extract_branch_code(inner)
                .is_some_and(|c| c.eq_ignore_ascii_case(b_code));
        let name_match = !b_name.is_empty()
            && narayani_core::extract_branch_name(inner)
                .is_some_and(|n| n.eq_ignore_ascii_case(b_name));

        let field_rank = if id_match {
            3
        } else if code_match {
            2
        } else if name_match {
            1
        } else {
            continue;
        };

        let score = tenant_rank * 10 + field_rank;
        let rid = res.id.unwrap_or(i32::MAX);
        if best
            .as_ref()
            .is_none_or(|(bs, bid, _)| score > *bs || (score == *bs && rid < *bid))
        {
            best = Some((score, rid, res));
        }
    }
    best.map(|(_, _, r)| r)
}

pub(crate) fn resolve_bill_branch_code_from_cache(
    cache: &crate::cache::Cache,
    tenant_slug: &str,
    inner: &Value,
) -> (String, Option<DatabaseResource>) {
    let (b_id, b_code, b_name) = counter_branch_fields_from_inner(inner);
    let matched = find_matching_branch_for_bill(cache, tenant_slug, &b_id, &b_code, &b_name);
    let resolved_code = if !b_code.is_empty() {
        b_code
    } else {
        matched
            .and_then(|r| r.inner_content.as_ref())
            .and_then(narayani_core::extract_branch_code)
            .unwrap_or_default()
    };
    (resolved_code, matched.cloned())
}

pub(crate) fn resolve_bill_billing_entity_id_from_cache(
    cache: &crate::cache::Cache,
    tenant_slug: &str,
    inner: &Value,
    matched_branch: Option<&DatabaseResource>,
) -> String {
    if let Some(id) = narayani_core::extract_string_or_int(
        inner
            .get("billingEntityId")
            .or_else(|| inner.get("billing_entity_id")),
    ) {
        return id;
    }
    if let Some(be) = inner.get("billingEntity").or_else(|| inner.get("billing_entity")) {
        if let Some(id) = be
            .as_object()
            .and_then(|o| narayani_core::extract_string_or_int(o.get("id").or_else(|| o.get("billingEntityId"))))
            .or_else(|| be.as_str().map(str::trim).filter(|s| !s.is_empty()).map(String::from))
        {
            return id;
        }
    }
    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        for item in items {
            if let Some(id) = narayani_core::extract_string_or_int(
                item.get("billingEntityId")
                    .or_else(|| item.get("billing_entity_id")),
            ) {
                return id;
            }
        }
        if !cache.is_reports_dirty() {
            let derived = cache.derived_snapshot();
            for item in items {
                let Some(rule_id) = narayani_core::extract_string_or_int(
                    item.get("ruleId")
                        .or_else(|| item.get("billingRuleId"))
                        .or_else(|| item.get("rule_id")),
                ) else {
                    continue;
                };
                if let Ok(rid_num) = rule_id.parse::<i32>() {
                    if let Some(rule) = derived.billing_rule_index.by_id.get(&rid_num) {
                        let res_slug = normalize_bill_counter_tenant_slug(rule);
                        if tenant_slug.is_empty() || res_slug.is_empty() || res_slug == tenant_slug {
                            if let Some(r_inner) = rule.inner_content.as_ref() {
                                if let Some(be_id) = narayani_core::extract_string_or_int(
                                    r_inner
                                        .get("billingEntityId")
                                        .or_else(|| r_inner.get("billing_entity_id")),
                                ) {
                                    return be_id;
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some(rules_map) = cache.cache.get(&ResourceName::BillingRuleResource) {
            for item in items {
                let Some(rule_id) = narayani_core::extract_string_or_int(
                    item.get("ruleId")
                        .or_else(|| item.get("billingRuleId"))
                        .or_else(|| item.get("rule_id")),
                ) else {
                    continue;
                };
                for rule in rules_map.values() {
                    let res_slug = normalize_bill_counter_tenant_slug(rule);
                    if !tenant_slug.is_empty() && !res_slug.is_empty() && res_slug != tenant_slug {
                        continue;
                    }
                    let Some(r_inner) = rule.inner_content.as_ref() else {
                        continue;
                    };
                    let matches_rule = rule.id.is_some_and(|i| i.to_string() == rule_id)
                        || narayani_core::extract_string_or_int(r_inner.get("id"))
                            .is_some_and(|i| i == rule_id);
                    if matches_rule {
                        if let Some(be_id) = narayani_core::extract_string_or_int(
                            r_inner
                                .get("billingEntityId")
                                .or_else(|| r_inner.get("billing_entity_id")),
                        ) {
                            return be_id;
                        }
                    }
                }
            }
        }
        for item in items {
            if let Some(be) = item.get("billingEntity") {
                if let Some(id) = be
                    .as_object()
                    .and_then(|o| narayani_core::extract_string_or_int(o.get("id").or_else(|| o.get("billingEntityId"))))
                    .or_else(|| be.as_str().map(str::trim).filter(|s| !s.is_empty()).map(String::from))
                {
                    return id;
                }
            }
        }
    }
    if let Some(b_inner) = matched_branch.and_then(|b| b.inner_content.as_ref()) {
        if let Some(arr) = b_inner
            .get("billingEntityIds")
            .or_else(|| b_inner.get("billing_entity_ids"))
            .and_then(Value::as_array)
        {
            for v in arr {
                if let Some(id) = narayani_core::extract_string_or_int(Some(v)) {
                    return id;
                }
            }
        }
    }
    if let Some(entities_map) = cache.cache.get(&ResourceName::BillingEntityResource) {
        let mut best: Option<(u8, bool, i32, String)> = None;
        for res in entities_map.values() {
            let Some(e_inner) = res.inner_content.as_ref() else {
                continue;
            };
            let res_slug = normalize_bill_counter_tenant_slug(res);
            let tenant_rank = if tenant_slug.is_empty() {
                if res_slug.is_empty() { 2 } else { 1 }
            } else if res_slug == tenant_slug {
                2
            } else if res_slug.is_empty() {
                1
            } else {
                continue;
            };
            let is_default = e_inner
                .get("Default")
                .or_else(|| e_inner.get("default"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let eid = narayani_core::extract_string_or_int(e_inner.get("id"))
                .or_else(|| res.id.map(|i| i.to_string()))
                .unwrap_or_default();
            if eid.is_empty() {
                continue;
            }
            let rid = res.id.unwrap_or(i32::MAX);
            if best.as_ref().is_none_or(|(bt, bd, bid, _)| {
                (tenant_rank, is_default, std::cmp::Reverse(rid))
                    > (*bt, *bd, std::cmp::Reverse(*bid))
            }) {
                best = Some((tenant_rank, is_default, rid, eid));
            }
        }
        if let Some((_, _, _, eid)) = best {
            return eid;
        }
    }
    "DEFAULT".to_string()
}

pub(crate) fn parse_receipt_seq_for_branch(receipt_num: &str, branch_code: &str) -> Option<i32> {
    let (pfx, num_part) = receipt_num.trim().rsplit_once('.')?;
    if !pfx.trim().eq_ignore_ascii_case(branch_code.trim()) {
        return None;
    }
    num_part.trim().parse::<i32>().ok().filter(|&n| n > 0)
}

/// Assigns a server-generated `receiptNumber` formatted as `{branchCode}.{seq}` scoped to
/// `(tenant, branch, billingEntity)`, ensuring new branches and distinct billing entities start at `1`.
pub(crate) async fn assign_server_bill_receipt_number(
    s_data: &ServerData,
    resource: &mut DatabaseResource,
) -> Option<String> {
    let tenant_slug = normalize_bill_counter_tenant_slug(resource);
    let (branch_code_display, billing_entity_id, fy_short, floor_seq) = {
        let inner = resource.inner_content.as_ref()?;
        if inner.is_null() {
            return None;
        }
        let cache = s_data.cache.read().await;
        let (branch_code_display, matched_branch) =
            resolve_bill_branch_code_from_cache(&cache, &tenant_slug, inner);
        if branch_code_display.is_empty() {
            return None;
        }
        let billing_entity_id = resolve_bill_billing_entity_id_from_cache(
            &cache,
            &tenant_slug,
            inner,
            matched_branch.as_ref(),
        );
        let branch_key_upper = branch_code_display.to_ascii_uppercase();
        let entity_key_upper = billing_entity_id.to_ascii_uppercase();
        let raw_fy = inner
            .get("fiscalYear")
            .or_else(|| inner.get("fiscalYearId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let fy_short = if !raw_fy.is_empty() {
            narayani_date::canonical_fiscal_year_short(raw_fy)
        } else {
            let mut fy_cfg = cache.fy_config.clone();
            narayani_date::resolve_bill_fiscal_year(inner, &mut fy_cfg)
                .map(|s| narayani_date::canonical_fiscal_year_short(&s))
                .unwrap_or_default()
        };

        let seq_key = (
            tenant_slug.clone(),
            branch_key_upper.clone(),
            entity_key_upper.clone(),
            fy_short.clone(),
        );
        let had_cached_seq = cache.bill_receipt_sequences.contains_key(&seq_key);
        let mut floor_seq = cache
            .bill_receipt_sequences
            .get(&seq_key)
            .copied()
            .unwrap_or(0);

        if !had_cached_seq {
            if let Some(bills_map) = cache.cache.get(&ResourceName::BillResource) {
                let use_tenant_index = !tenant_slug.is_empty()
                    && cache.report_index.receipts.len() == bills_map.len();
                let mut check_bill = |bill: &DatabaseResource| {
                    let Some(b_inner) = bill.inner_content.as_ref() else {
                        return;
                    };
                    let raw_rcp = b_inner
                        .get("receiptNumber")
                        .or_else(|| b_inner.get("billNumber"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let Some(seq) = parse_receipt_seq_for_branch(raw_rcp, &branch_code_display) else {
                        return;
                    };
                    if seq <= floor_seq {
                        return;
                    }
                    if normalize_bill_counter_tenant_slug(bill) != tenant_slug {
                        return;
                    }
                    if !fy_short.is_empty() {
                        let b_raw_fy = b_inner
                            .get("fiscalYear")
                            .or_else(|| b_inner.get("fiscalYearId"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .unwrap_or("");
                        let b_fy_short = if !b_raw_fy.is_empty() {
                            narayani_date::canonical_fiscal_year_short(b_raw_fy)
                        } else {
                            let mut fy_cfg = cache.fy_config.clone();
                            narayani_date::resolve_bill_fiscal_year(b_inner, &mut fy_cfg)
                                .map(|s| narayani_date::canonical_fiscal_year_short(&s))
                                .unwrap_or_default()
                        };
                        if !b_fy_short.is_empty() && b_fy_short != fy_short {
                            return;
                        }
                    }
                    let (b_code, b_branch_match) =
                        resolve_bill_branch_code_from_cache(&cache, &tenant_slug, b_inner);
                    if !b_code.eq_ignore_ascii_case(&branch_code_display) {
                        return;
                    }
                    let b_entity = resolve_bill_billing_entity_id_from_cache(
                        &cache,
                        &tenant_slug,
                        b_inner,
                        b_branch_match.as_ref(),
                    );
                    if !b_entity.eq_ignore_ascii_case(&billing_entity_id) {
                        return;
                    }
                    floor_seq = seq;
                };

                if use_tenant_index {
                    if let Some(bill_ids) = cache
                        .report_index
                        .by_sangh_branch_slug
                        .get(tenant_slug.as_str())
                    {
                        for &bid in bill_ids {
                            if let Some(bill) = bills_map.get(&bid) {
                                check_bill(bill);
                            }
                        }
                    }
                } else {
                    for bill in bills_map.values() {
                        check_bill(bill);
                    }
                }
            }
        }
        (branch_code_display, billing_entity_id, fy_short, floor_seq)
    };

    let next_seq = match s_data
        .db
        .next_bill_receipt_sequence(
            &tenant_slug,
            &branch_code_display,
            &billing_entity_id,
            &fy_short,
            floor_seq,
        )
        .await
    {
        Ok(seq) => {
            s_data.cache.write().await.record_bill_receipt_sequence(
                &tenant_slug,
                &branch_code_display,
                &billing_entity_id,
                &fy_short,
                seq,
            );
            seq
        }
        Err(_) => s_data
            .cache
            .write()
            .await
            .next_bill_receipt_sequence_in_memory(
                &tenant_slug,
                &branch_code_display,
                &billing_entity_id,
                &fy_short,
                floor_seq,
            ),
    };

    let receipt_number = format!("{branch_code_display}.{next_seq}");
    if let Some(ref mut inner) = resource.inner_content {
        if let Some(map) = inner.as_object_mut() {
            map.insert(
                "receiptNumber".to_string(),
                Value::String(receipt_number.clone()),
            );
        }
    }
    Some(receipt_number)
}

fn get_next_receipt_number() -> String {
    let counter = RECEIPT_COUNTER.get_or_init(|| {
        let initial = Utc::now().timestamp_subsec_millis() as u64;
        std::sync::atomic::AtomicU64::new(initial.max(100))
    });
    let seq = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("ONL-{:06}", seq)
}

fn extract_request_id(req: &HttpRequest) -> String {
    if let Some(corr_id) = req.headers().get("X-Correlation-ID") {
        if let Ok(s) = corr_id.to_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    format!("req-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0))
}

pub fn authenticate_lodbod_request(req: &HttpRequest) -> Result<(), ApiErrorResponse> {
    let auth_header = match req.headers().get("Authorization") {
        Some(h) => match h.to_str() {
            Ok(s) => s.trim(),
            Err(_) => {
                return Err(ApiErrorResponse {
                    success: false,
                    error: ApiErrorDetails {
                        code: "UNAUTHORIZED".to_string(),
                        message: "Invalid Authorization header encoding".to_string(),
                        details: vec![
                            "Required access: valid UTF-8 'Authorization: Bearer <token>' header.".to_string(),
                            "Ask an Admin or SuperAdmin for LODBOD integration token support.".to_string(),
                        ],
                    },
                    request_id: extract_request_id(req),
                });
            }
        },
        None => {
            return Err(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "UNAUTHORIZED".to_string(),
                    message: "Missing Authorization header".to_string(),
                    details: vec![
                        "Required access: 'Authorization: Bearer <token>' header.".to_string(),
                        "Ask an Admin or SuperAdmin for LODBOD service token or user login credentials.".to_string(),
                    ],
                },
                request_id: extract_request_id(req),
            });
        }
    };

    let token = match auth_header.strip_prefix("Bearer ").map(str::trim) {
        Some(t) if !t.is_empty() => t,
        _ => {
            return Err(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "UNAUTHORIZED".to_string(),
                    message: "Bearer token required".to_string(),
                    details: vec![
                        "Required access: non-empty Bearer token in Authorization header.".to_string(),
                        "Ask an Admin or SuperAdmin for LODBOD service token or user login credentials.".to_string(),
                    ],
                },
                request_id: extract_request_id(req),
            });
        }
    };

    // Fast path for default development fallback token
    if token == "lodbod-service-secret" {
        return Ok(());
    }

    // Check configured service token or fallback when env var is unset
    match std::env::var("LODBOD_SERVICE_TOKEN") {
        Ok(expected_service_token) => {
            if token == expected_service_token {
                return Ok(());
            }
        }
        Err(_) => {
            if let Ok(claims) = crate::auth::verify_jwt(token) {
                req.extensions_mut().insert(claims);
            }
            return Ok(());
        }
    }

    match crate::auth::verify_jwt(token) {
        Ok(claims) => {
            req.extensions_mut().insert(claims.clone());
            if claims.allows_route(req.path()) {
                return Ok(());
            }
            let allowed = claims.allowed_routes.clone().unwrap_or_default();
            let denied = crate::permissions::build_route_denied_body(
                Some(&claims.effective_role_name()),
                req.path(),
                &allowed,
            );
            return Err(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "FORBIDDEN".to_string(),
                    message: denied.message,
                    details: vec![
                        format!("Allowed routes: {}", allowed.join(", ")),
                        format!("Contact: {}", denied.support_contact),
                    ],
                },
                request_id: extract_request_id(req),
            });
        }
        Err(_) => {}
    }

    Err(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: "UNAUTHORIZED".to_string(),
            message: "Invalid or expired service credentials".to_string(),
            details: vec![
                "Required access: valid LODBOD service token or non-expired JWT.".to_string(),
                "Ask an Admin or SuperAdmin for updated LODBOD integration credentials.".to_string(),
            ],
        },
        request_id: extract_request_id(req),
    })
}

// =========================================================================
// 3. Helper Functions: Vehicle, Owner & Bill Resolution
// =========================================================================


fn api_forbidden_from_body(
    code: &str,
    denied: crate::permissions::AccessDeniedBody,
    req: &HttpRequest,
) -> HttpResponse {
    let mut details = Vec::new();
    if let Some(perm) = denied.missing_access.required_permission {
        details.push(format!("Required access: {}", perm));
    }
    if !denied.missing_access.required_roles.is_empty() {
        details.push(format!(
            "Required role(s): {}",
            denied.missing_access.required_roles.join(", ")
        ));
    }
    if let Some(cur) = denied.missing_access.current_role {
        details.push(format!("Current role: {}", cur));
    }
    if let Some(req_b) = denied.missing_access.requested_branch {
        details.push(format!("Requested branch: {}", req_b));
    }
    if !denied.missing_access.allowed_branches.is_empty() {
        details.push(format!(
            "Allowed branches: {}",
            denied.missing_access.allowed_branches.join(", ")
        ));
    }
    details.push(format!("Contact: {}", denied.support_contact));
    HttpResponse::Forbidden().json(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: code.to_string(),
            message: denied.message,
            details,
        },
        request_id: extract_request_id(req),
    })
}

fn branch_unavailable_response(request_id: String) -> HttpResponse {
    HttpResponse::BadRequest().json(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: "BRANCH_UNAVAILABLE".to_string(),
            message: "branch unavailable".to_string(),
            details: vec!["branch unavailable".to_string()],
        },
        request_id,
    })
}

fn vehicle_mismatch_response(request_id: String, detail: String) -> HttpResponse {
    HttpResponse::BadRequest().json(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: "VEHICLE_MISMATCH".to_string(),
            message: "vehicleId and vehicleNumber do not match the same vehicle".to_string(),
            details: vec![detail],
        },
        request_id,
    })
}

#[derive(Debug, Clone, Default)]
struct LodbodAuditActor {
    email: Option<String>,
    user_id: Option<i32>,
    role: Option<String>,
    branch: Option<String>,
}

fn resolve_lodbod_actor(req: &HttpRequest, authenticated: bool) -> LodbodAuditActor {
    if let Some(claims) = req.extensions().get::<crate::auth::Claims>() {
        return LodbodAuditActor {
            email: Some(claims.sub.clone()),
            user_id: claims.user_id,
            role: Some(String::from(claims.role.clone())),
            branch: claims.sangh_branch.clone(),
        };
    }

    if authenticated {
        return LodbodAuditActor {
            email: Some("lodbod-integration".to_string()),
            user_id: None,
            role: Some("Integration".to_string()),
            branch: None,
        };
    }

    LodbodAuditActor::default()
}

struct LodbodAuditRecord<'a> {
    req: Option<&'a HttpRequest>,
    actor: &'a LodbodAuditActor,
    audit_action: crate::audit::AuditAction,
    log_action: crate::log::ResourceActionKind,
    outcome_override: Option<crate::audit::AuditOutcome>,
    status_code: u16,
    started_at: std::time::Instant,
    resource_name: &'static str,
    resource_id: Option<String>,
    summary: String,
    before_state: Option<Value>,
    after_state: Option<Value>,
    branch_override: Option<String>,
    request_id_override: Option<String>,
    method_override: Option<&'a str>,
    path_override: Option<&'a str>,
    metadata: Option<Value>,
}

fn record_lodbod_audit_and_log(rec: LodbodAuditRecord<'_>) {
    let branch_override = rec
        .branch_override
        .and_then(|b| {
            let trimmed = b.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        })
        .or_else(|| rec.actor.branch.clone());

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: rec.req,
        category: crate::audit::AuditCategory::Integration,
        action: rec.audit_action,
        outcome_override: rec.outcome_override,
        status_code: rec.status_code,
        started_at: Some(rec.started_at),
        resource_name: Some(rec.resource_name.to_string()),
        resource_id: rec.resource_id.clone(),
        summary: rec.summary.clone(),
        before_state: rec.before_state,
        after_state: rec.after_state,
        metadata: rec.metadata.clone(),
        actor_email_override: rec.actor.email.clone(),
        actor_user_id_override: rec.actor.user_id,
        actor_role_override: rec.actor.role.clone(),
        branch_override,
        request_id_override: rec.request_id_override,
        method_override: rec.method_override,
        path_override: rec.path_override,
    });

    crate::log::record_http_action_with_actor_async(
        rec.req,
        rec.log_action,
        Some(rec.resource_name.to_string()),
        rec.resource_id,
        rec.status_code,
        rec.started_at,
        Some(rec.summary),
        rec.metadata,
        rec.actor.email.clone(),
        rec.actor.user_id,
        rec.actor.role.clone(),
    );
}


fn resolve_sangh_logo_url_from_settings(
    settings: &[&DatabaseResource],
    preferred_branches: &[&str],
) -> Option<String> {
    let mut best: Option<(i32, String)> = None;
    for setting in settings {
        let Some(inner) = setting.inner_content.as_ref() else {
            continue;
        };
        let is_pdf_template = inner
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|k| k.trim().eq_ignore_ascii_case("pdf-template"));
        let raw_logo = inner
            .get("logoUrl")
            .or_else(|| inner.get("logo_url"))
            .or_else(|| inner.get("LogoUrl"))
            .or_else(|| inner.pointer("/pdfTemplate/logoUrl"))
            .or_else(|| inner.pointer("/manifest/branding/logoUrl"))
            .or_else(|| inner.pointer("/organization/logoUrl"))
            .or_else(|| inner.pointer("/branding/logoUrl"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let Some(logo) = raw_logo else {
            if is_pdf_template {
                continue;
            }
            continue;
        };

        let Some(sb) = narayani_core::extract_sangh_branch_from_resource(setting) else {
            continue;
        };
        let matches = preferred_branches
            .iter()
            .filter(|b| !b.trim().is_empty())
            .any(|b| {
                narayani_core::sangh_branch_list_matches(&sb, b)
                    || narayani_billing::lodbod::branch_matches(&sb, b)
            });
        if !matches {
            continue;
        }

        let sid = setting.id.unwrap_or(i32::MIN);
        if best.as_ref().is_none_or(|(prev_id, _)| sid >= *prev_id) {
            best = Some((sid, resolve_public_asset_url(logo)));
        }
    }
    best.map(|(_, url)| url)
}

fn sangh_branch_matches_preferred(sb: &str, preferred_branches: &[&str]) -> bool {
    preferred_branches
        .iter()
        .filter(|b| !b.trim().is_empty())
        .any(|b| {
            narayani_core::sangh_branch_list_matches(sb, b)
                || narayani_billing::lodbod::branch_matches(sb, b)
        })
}

fn push_entity_id_str(val: Option<&Value>, out: &mut HashSet<String>) {
    if let Some(id) = narayani_core::extract_string_or_int(val) {
        let trimmed = id.trim();
        if !trimmed.is_empty() {
            out.insert(trimmed.to_string());
        }
    }
}

fn push_entity_id_array(val: Option<&Value>, out: &mut HashSet<String>) {
    if let Some(arr) = val.and_then(Value::as_array) {
        for item in arr {
            push_entity_id_str(Some(item), out);
        }
    }
}

fn is_resource_status_inactive_or_deleted(inner: &Value) -> bool {
    inner
        .get("Status")
        .or_else(|| inner.get("status"))
        .and_then(Value::as_str)
        .is_some_and(|s| {
            let t = s.trim();
            t.eq_ignore_ascii_case("INACTIVE") || t.eq_ignore_ascii_case("DELETED")
        })
}

fn resolve_sangh_logo_url_from_billing_entities(
    billing_entities: &[&DatabaseResource],
    settings: &[&DatabaseResource],
    branches: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
    preferred_branches: &[&str],
) -> Option<String> {
    let mut linked_entity_ids: HashSet<String> = HashSet::new();
    let mut linked_org_names: HashSet<String> = HashSet::new();

    let push_org_name = |val: Option<&Value>, out: &mut HashSet<String>| {
        if let Some(s) = val.and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                out.insert(trimmed.to_lowercase());
            }
        }
    };

    for setting in settings {
        let Some(inner) = setting.inner_content.as_ref() else {
            continue;
        };
        if !narayani_core::extract_sangh_branch_from_resource(setting)
            .is_some_and(|sb| sangh_branch_matches_preferred(&sb, preferred_branches))
        {
            continue;
        }
        push_entity_id_array(inner.pointer("/billing/vat/billingEntityIds"), &mut linked_entity_ids);
        push_entity_id_array(inner.get("billingEntityIds"), &mut linked_entity_ids);
        push_org_name(
            inner.pointer("/manifest/branding/organizationName"),
            &mut linked_org_names,
        );
        push_org_name(
            inner.pointer("/pdfTemplate/manifest/branding/organizationName"),
            &mut linked_org_names,
        );
        push_org_name(inner.get("organizationName"), &mut linked_org_names);
    }

    for branch in branches {
        let Some(inner) = branch.inner_content.as_ref() else {
            continue;
        };
        if !narayani_core::extract_sangh_branch_from_resource(branch)
            .is_some_and(|sb| sangh_branch_matches_preferred(&sb, preferred_branches))
        {
            continue;
        }
        push_entity_id_array(inner.get("billingEntityIds"), &mut linked_entity_ids);
        push_entity_id_array(inner.get("billing_entity_ids"), &mut linked_entity_ids);
    }

    for rule in billing_rules {
        let Some(inner) = rule.inner_content.as_ref() else {
            continue;
        };
        let is_billing_rule = inner
            .get("resourceType")
            .and_then(Value::as_str)
            .is_some_and(|rt| rt.trim().eq_ignore_ascii_case("BILLING_RULE"));
        if !is_billing_rule || is_resource_status_inactive_or_deleted(inner) {
            continue;
        }
        if !narayani_core::extract_sangh_branch_from_resource(rule)
            .is_some_and(|sb| sangh_branch_matches_preferred(&sb, preferred_branches))
        {
            continue;
        }
        push_entity_id_str(inner.get("billingEntityId"), &mut linked_entity_ids);
        push_entity_id_str(inner.get("billing_entity_id"), &mut linked_entity_ids);
        push_entity_id_str(inner.pointer("/billingEntity/id"), &mut linked_entity_ids);
    }

    let mut best: Option<((bool, bool, bool, i32), String)> = None;
    for ent in billing_entities {
        let Some(inner) = ent.inner_content.as_ref() else {
            continue;
        };
        let raw_logo = inner
            .get("logoUrl")
            .or_else(|| inner.get("logo_url"))
            .or_else(|| inner.get("LogoUrl"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let Some(logo) = raw_logo else {
            continue;
        };

        let ent_branch = narayani_core::extract_sangh_branch_from_resource(ent);
        let direct_match = match ent_branch.as_deref() {
            Some(eb) => {
                if !sangh_branch_matches_preferred(eb, preferred_branches) {
                    continue;
                }
                true
            }
            None => {
                let id_match = ent
                    .id
                    .is_some_and(|i| linked_entity_ids.contains(&i.to_string()))
                    || narayani_core::extract_string_or_int(inner.get("id"))
                        .is_some_and(|i| linked_entity_ids.contains(i.trim()));
                let org_name_match = if !id_match && !linked_org_names.is_empty() {
                    inner
                        .get("Entity")
                        .or_else(|| inner.get("name"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .is_some_and(|n| linked_org_names.contains(&n.to_lowercase()))
                } else {
                    false
                };
                if !id_match && !org_name_match {
                    continue;
                }
                false
            }
        };

        let is_active = !is_resource_status_inactive_or_deleted(inner);
        let is_default = inner
            .get("Default")
            .or_else(|| inner.get("default"))
            .or_else(|| inner.get("isDefault"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let entity_id = ent.id.unwrap_or(i32::MIN);
        let rank = (is_active, is_default, direct_match, entity_id);
        if best.as_ref().is_none_or(|(prev_rank, _)| rank >= *prev_rank) {
            best = Some((rank, logo.to_string()));
        }
    }

    best.map(|(_, url)| resolve_public_asset_url(&url))
}

fn resolve_sangh_logo_url(
    settings: &[&DatabaseResource],
    billing_entities: &[&DatabaseResource],
    branches: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
    preferred_branches: &[&str],
) -> Option<String> {
    resolve_sangh_logo_url_from_settings(settings, preferred_branches).or_else(|| {
        resolve_sangh_logo_url_from_billing_entities(
            billing_entities,
            settings,
            branches,
            billing_rules,
            preferred_branches,
        )
    })
}

async fn resolve_single_vehicle_billing_details(
    q_id: &str,
    q_num: &str,
    q_norm: &str,
    tqms_vehicle: Option<Value>,
    requested_branch: &str,
    s_data: &ServerData,
) -> Result<VehicleBillingDetails, VehicleBillingDetailsError> {
    let q_id_i64 = q_id.parse::<i64>().ok();
    let q_id_u64 = q_id.parse::<u64>().ok();

    if let Some(ref fresh_inner) = tqms_vehicle {
        let id_ok = vehicle_inner_matches_id(fresh_inner, q_id, q_id_i64, q_id_u64);
        let num_ok = vehicle_inner_matches_number(fresh_inner, q_norm, true);
        if !(id_ok && num_ok) {
            return Err(VehicleBillingDetailsError::VehicleMismatch {
                detail: build_vehicle_mismatch_detail(q_id, q_num, fresh_inner),
            });
        }
    }

    let (resolved_outcome, has_sangh_rules, fallback_logo_url, cache_update) = {
        let cache = s_data.cache.read().await;
        let default_sangh = crate::settings::resolve_tqms_sangh_branch_from_cache(&cache)
            .unwrap_or_else(|| REQUIRED_STHANIYA_BRANCH.to_string());
        let has_sangh_rules = has_billing_rule_for_sangh(&cache, requested_branch, &default_sangh);
        let selected_fy = resolve_selected_fiscal_year_for_branch_from_cache(&cache, Some(requested_branch));
        let all_settings = cache
            .read_all(ResourceName::SettingResource)
            .unwrap_or_default();
        let all_billing_entities = cache
            .read_all(ResourceName::BillingEntityResource)
            .unwrap_or_default();
        let all_branches = cache
            .read_all(ResourceName::BranchResource)
            .unwrap_or_default();
        let all_billing_rules = cache
            .read_all(ResourceName::BillingRuleResource)
            .unwrap_or_default();
        let fallback_logo_url = resolve_sangh_logo_url(
            &all_settings,
            &all_billing_entities,
            &all_branches,
            &all_billing_rules,
            &[requested_branch],
        );

        let vehicles_map = cache.cache.get(&ResourceName::VehicleResource);

        let mut matched_cached: Option<&DatabaseResource> = None;
        let mut matched_branch_ok = false;
        let mut cached_is_blacklisted = false;
        let mut partial_by_id: Option<&Value> = None;
        let mut partial_by_num: Option<&Value> = None;

        if let Some(m) = vehicles_map {
            for res in m.values() {
                let Some(inner) = res.inner_content.as_ref() else {
                    continue;
                };
                let id_ok = vehicle_inner_matches_id(inner, q_id, q_id_i64, q_id_u64);
                let num_ok = vehicle_inner_matches_number(inner, q_norm, true);
                if id_ok && num_ok {
                    let this_branch_ok = if !narayani_billing::lodbod::extract_owner_sangh_branches(inner).is_empty() {
                        vehicle_has_sangh_branch(inner, requested_branch)
                    } else {
                        res.sangh_branch.as_deref().is_some_and(|b| {
                            narayani_core::sangh_branch_list_matches(b, requested_branch)
                        }) || vehicle_has_sangh_branch(inner, requested_branch)
                    };
                    if matched_cached.is_none() || (!matched_branch_ok && this_branch_ok) {
                        matched_cached = Some(res);
                        matched_branch_ok = this_branch_ok;
                    }
                    if !cached_is_blacklisted && is_vehicle_blacklisted(inner) {
                        cached_is_blacklisted = true;
                    }
                } else if id_ok && partial_by_id.is_none() {
                    partial_by_id = Some(inner);
                } else if num_ok && partial_by_num.is_none() {
                    partial_by_num = Some(inner);
                }
            }
        }

        if tqms_vehicle.is_none() && matched_cached.is_none() {
            if let Some(conflict) = partial_by_num.or(partial_by_id) {
                return Err(VehicleBillingDetailsError::VehicleMismatch {
                    detail: build_vehicle_mismatch_detail(q_id, q_num, conflict),
                });
            }
        }

        let (resolved_inner, cache_update) = match (tqms_vehicle, matched_cached) {
            (Some(mut fresh_inner), Some(cached)) => {
                // Preserve local blacklist/custom metadata on the refreshed TQMS vehicle payload.
                if let Some(cached_meta) = cached
                    .inner_content
                    .as_ref()
                    .and_then(|c| c.get("metadata"))
                    .filter(|m| !m.is_null())
                {
                    if let Value::Object(ref mut map) = fresh_inner {
                        let has_fresh_meta = map.get("metadata").is_some_and(|m| !m.is_null());
                        if !has_fresh_meta {
                            map.insert("metadata".to_string(), cached_meta.clone());
                        }
                    }
                }

                let fresh_branches = narayani_core::extract_sangh_branches_from_value(&fresh_inner);
                let resolved_branch = if fresh_branches.len() > 1 {
                    let chosen = fresh_branches
                        .iter()
                        .find(|b| narayani_core::sangh_branch_token_matches(b, requested_branch))
                        .cloned()
                        .or_else(|| {
                            cached
                                .sangh_branch
                                .as_deref()
                                .map(str::trim)
                                .filter(|b| !b.is_empty() && narayani_core::split_sangh_branches(b).len() == 1)
                                .map(String::from)
                        })
                        .unwrap_or_else(|| fresh_branches[0].clone());
                    narayani_core::set_single_sangh_branch_on_vehicle_value(&mut fresh_inner, &chosen);
                    Some(chosen)
                } else if fresh_branches.len() == 1 {
                    let chosen = fresh_branches[0].clone();
                    narayani_core::set_single_sangh_branch_on_vehicle_value(&mut fresh_inner, &chosen);
                    Some(chosen)
                } else {
                    cached.sangh_branch.clone()
                };
                let update = cached.id.and_then(|cache_id| {
                    if cached.inner_content.as_ref() == Some(&fresh_inner)
                        && cached.sangh_branch == resolved_branch
                    {
                        None
                    } else {
                        Some((
                            cache_id,
                            DatabaseResource {
                                id: Some(cache_id),
                                resource_name: cached.resource_name,
                                inner_content: Some(fresh_inner.clone()),
                                external_content: cached.external_content.clone(),
                                sangh_branch: resolved_branch,
                            },
                        ))
                    }
                });

                (Some(fresh_inner), update)
            }
            (Some(fresh_inner), None) => (Some(fresh_inner), None),
            (None, Some(cached)) => (cached.inner_content.clone(), None),
            (None, None) => (None, None),
        };

        let outcome = resolved_inner.map(|inner| {
            let actual_id = inner
                .get("VehicleId")
                .or_else(|| inner.get("vehicleId"))
                .and_then(|v| {
                    v.as_str()
                        .map(String::from)
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                        .or_else(|| v.as_u64().map(|n| n.to_string()))
                })
                .unwrap_or_else(|| q_id.to_string());

            let actual_num = inner
                .get("VehicleNumber")
                .or_else(|| inner.get("vehicleNumber"))
                .and_then(Value::as_str)
                .unwrap_or(q_num)
                .to_string();

            let settings = cache
                .read_all(ResourceName::SettingResource)
                .unwrap_or_default();
            let billing_rules = cache
                .read_all(ResourceName::BillingRuleResource)
                .unwrap_or_default();
            let vehicle_categories = cache
                .read_all(ResourceName::VehicleCategoryResource)
                .unwrap_or_default();
            let effective_rule_branch = if has_sangh_rules {
                Some(requested_branch)
            } else {
                Some(default_sangh.as_str())
            };
            let (mut hist_vids, mut hist_plates) =
                collect_vehicle_history_identities(&cache, &actual_id, &actual_num);
            let (q_hist_vids, q_hist_plates) =
                collect_vehicle_history_identities(&cache, q_id, q_num);
            hist_vids.extend(q_hist_vids);
            hist_plates.extend(q_hist_plates);

            let is_deregistered = inner
                .get("Registration")
                .and_then(|r| r.get("Status"))
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("DEREGISTERED"));
            let is_blacklisted = is_vehicle_blacklisted(&inner) || cached_is_blacklisted;
            let owners = resolve_owners_from_inner(&inner);
            let is_eligible = !is_deregistered && !is_blacklisted && owners.is_some();

            let v_details = if is_eligible {
                let vtype = inner.get("VehicleType").cloned();
                Some(serde_json::json!({
                    "vehicleCategory": vtype.clone().unwrap_or_else(|| Value::String("Vehicle".to_string())),
                    "vehicleType": vtype.unwrap_or_else(|| Value::String("Commercial".to_string()))
                }))
            } else {
                None
            };

            let bills_iter = cache
                .cache
                .get(&ResourceName::BillResource)
                .into_iter()
                .flat_map(|bm| bm.values());

            let (paid_history, fees) = build_payment_history_and_applicable_fees_for_vehicle(
                &actual_id,
                &actual_num,
                Some(requested_branch),
                effective_rule_branch,
                &hist_vids,
                &hist_plates,
                bills_iter,
                &settings,
                &billing_rules,
                &vehicle_categories,
                Some(&inner),
                v_details,
                Some(selected_fy.clone()),
                is_eligible,
            );

            let matched_branch_for_logo = find_matching_vehicle_sangh_branch(&inner, requested_branch);
            let logo_url = match matched_branch_for_logo.as_deref() {
                Some(mb) => resolve_sangh_logo_url(
                    &settings,
                    &all_billing_entities,
                    &all_branches,
                    &billing_rules,
                    &[requested_branch, mb],
                ),
                None => fallback_logo_url.clone(),
            };

            (
                inner,
                actual_id,
                actual_num,
                is_eligible,
                owners,
                fees,
                paid_history,
                logo_url,
            )
        });

        (outcome, has_sangh_rules, fallback_logo_url, cache_update)
    };

    if let Some((cache_id, updated_res)) = cache_update {
        s_data
            .cache
            .write()
            .await
            .write(ResourceName::VehicleResource, cache_id, updated_res);
    }

    let Some((inner, actual_id, actual_num, is_eligible, owners, fees, mut paid_history, logo_url)) =
        resolved_outcome
    else {
        return Ok(VehicleBillingDetails {
            vehicle_id: q_id.to_string(),
            vehicle_number: q_num.to_string(),
            sthaniya_branch: Some(requested_branch.to_string()),
            logo_url: fallback_logo_url,
            vehicle_status: "NOT_FOUND".to_string(),
            owners: None,
            fees: vec![],
            payment_history: vec![],
            is_sample_billing_data: None,
            sample_source_branch: None,
            message: None,
        });
    };

    let Some(matched_branch) = find_matching_vehicle_sangh_branch(&inner, requested_branch) else {
        return Err(VehicleBillingDetailsError::BranchUnavailable);
    };

    backfill_missing_payment_history_receipt_urls(s_data, &mut paid_history).await;

    let vehicle_status = if is_eligible {
        "ELIGIBLE".to_string()
    } else {
        "INELIGIBLE".to_string()
    };

    let (is_sample_billing_data, sample_source_branch, message) = if is_eligible && !has_sangh_rules
    {
        (
            Some(true),
            Some(REQUIRED_STHANIYA_BRANCH.to_string()),
            Some(format!(
                "This is a placeholder fee heads, but there are no billing rules setup for this sangh ({}). Showing fee heads of {}.",
                matched_branch, REQUIRED_STHANIYA_BRANCH
            )),
        )
    } else {
        (None, None, None)
    };

    Ok(VehicleBillingDetails {
        vehicle_id: actual_id,
        vehicle_number: actual_num,
        sthaniya_branch: Some(matched_branch),
        logo_url,
        vehicle_status,
        owners,
        fees,
        payment_history: paid_history,
        is_sample_billing_data,
        sample_source_branch,
        message,
    })
}

/// API 1: Get vehicle billing details
/// POST /api/integrations/lodbod/v1/vehicles/billing-details
pub async fn get_vehicle_billing_details(
    req: HttpRequest,
    body: web::Json<GetVehicleBillingDetailsRequest>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    if let Err(err) = authenticate_lodbod_request(&req) {
        let actor = resolve_lodbod_actor(&req, false);
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::AccessDenied,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: None,
            status_code: StatusCode::UNAUTHORIZED.as_u16(),
            started_at,
            resource_name: "VehicleResource",
            resource_id: None,
            summary: format!("Unauthorized Lodbod billing details request: {}", err.error.message),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(err.request_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": err.error.code,
            })),
        });
        return HttpResponse::build(StatusCode::UNAUTHORIZED).json(err);
    }
    let actor = resolve_lodbod_actor(&req, true);
    let req_id = extract_request_id(&req);

    if body.vehicles.is_empty() {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Read,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::BAD_REQUEST.as_u16(),
            started_at,
            resource_name: "VehicleResource",
            resource_id: None,
            summary: "Lodbod billing details rejected: vehicles array is empty".to_string(),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "INVALID_REQUEST",
            })),
        });
        return HttpResponse::BadRequest().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "INVALID_REQUEST".to_string(),
                message: "No vehicles specified in request".to_string(),
                details: vec!["vehicles array must not be empty".to_string()],
            },
            request_id: req_id,
        });
    }

    if body.vehicles.iter().any(|q| q.vehicle_id.trim().is_empty() || q.vehicle_number.trim().is_empty()) {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Read,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::BAD_REQUEST.as_u16(),
            started_at,
            resource_name: "VehicleResource",
            resource_id: None,
            summary: "Lodbod billing details rejected: missing vehicleId or vehicleNumber".to_string(),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "INVALID_REQUEST",
                "vehicleCount": body.vehicles.len(),
            })),
        });
        return HttpResponse::BadRequest().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "INVALID_REQUEST".to_string(),
                message: "vehicleId and vehicleNumber are required for every vehicle query"
                    .to_string(),
                details: vec![
                    "Every vehicle entry must include non-empty vehicleId and vehicleNumber"
                        .to_string(),
                ],
            },
            request_id: req_id,
        });
    }

    if body
        .vehicles
        .iter()
        .any(|q| q.sthaniya_branch.trim().is_empty())
    {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Read,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::BAD_REQUEST.as_u16(),
            started_at,
            resource_name: "VehicleResource",
            resource_id: None,
            summary: "Lodbod billing details rejected: missing sthaniyaBranch".to_string(),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "INVALID_REQUEST",
                "vehicleCount": body.vehicles.len(),
            })),
        });
        return HttpResponse::BadRequest().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "INVALID_REQUEST".to_string(),
                message: "sthaniyaBranch is required for every vehicle query".to_string(),
                details: vec![
                    "Every vehicle entry must include a non-empty sthaniyaBranch".to_string(),
                ],
            },
            request_id: req_id,
        });
    }

    let required_buckets = [
        ResourceName::BillResource,
        ResourceName::SettingResource,
        ResourceName::BillingRuleResource,
        ResourceName::VehicleCategoryResource,
        ResourceName::VehicleHistoryResource,
    ];
    for bucket in required_buckets {
        let needs_load = {
            let cache = s_data.cache.read().await;
            !cache.is_fully_loaded(bucket)
                && cache.cache.get(&bucket).is_none_or(|m| m.is_empty())
        };
        if needs_load {
            if let Ok(items) = s_data.db.read_all_resource(bucket).await {
                let mut cache = s_data.cache.write().await;
                for item in items {
                    if let Some(id) = item.id {
                        cache.write(bucket, id, item);
                    }
                }
                cache.mark_fully_loaded(bucket);
            }
        }
    }

    let mut results: Vec<VehicleBillingDetails> = Vec::with_capacity(body.vehicles.len());

    for query in &body.vehicles {
        let q_id = query.vehicle_id.trim();
        let q_num = query.vehicle_number.trim();
        let q_norm = normalize_vehicle_number(q_num);
        let q_branch = query.sthaniya_branch.trim();

        // Fetch freshest vehicle data from TQMS without holding any cache lock across await.
        let tqms_vehicle = match s_data
            .tqms_client
            .search_vehicles(VehicleSearchParameters {
                page: Some(1),
                page_size: Some(20),
                vehicle_number: Some(q_num.to_string()),
                owner_name: None,
                sangh_branch: None,
                status: None,
            })
            .await
        {
            Ok(mut resp) => take_matching_tqms_vehicle(&mut resp, q_id, &q_norm),
            Err(_) => None,
        };

        match resolve_single_vehicle_billing_details(
            q_id,
            q_num,
            &q_norm,
            tqms_vehicle,
            q_branch,
            &s_data,
        )
        .await
        {
            Ok(details) => results.push(details),
            Err(VehicleBillingDetailsError::VehicleMismatch { detail }) => {
                record_lodbod_audit_and_log(LodbodAuditRecord {
                    req: Some(&req),
                    actor: &actor,
                    audit_action: crate::audit::AuditAction::Read,
                    log_action: crate::log::ResourceActionKind::Read,
                    outcome_override: Some(crate::audit::AuditOutcome::Failure),
                    status_code: StatusCode::BAD_REQUEST.as_u16(),
                    started_at,
                    resource_name: "VehicleResource",
                    resource_id: Some(q_id.to_string()),
                    summary: format!(
                        "Lodbod billing details failed (VEHICLE_MISMATCH) for vehicle {} ({})",
                        q_id, q_num
                    ),
                    before_state: None,
                    after_state: None,
                    branch_override: Some(q_branch.to_string()),
                    request_id_override: Some(req_id.clone()),
                    method_override: None,
                    path_override: None,
                    metadata: Some(serde_json::json!({
                        "integration": "lodbod",
                        "code": "VEHICLE_MISMATCH",
                        "vehicleId": q_id,
                        "vehicleNumber": q_num,
                        "sthaniyaBranch": q_branch,
                        "detail": detail,
                    })),
                });
                return vehicle_mismatch_response(req_id, detail)
            }
            Err(VehicleBillingDetailsError::BranchUnavailable) => {
                record_lodbod_audit_and_log(LodbodAuditRecord {
                    req: Some(&req),
                    actor: &actor,
                    audit_action: crate::audit::AuditAction::Read,
                    log_action: crate::log::ResourceActionKind::Read,
                    outcome_override: Some(crate::audit::AuditOutcome::Failure),
                    status_code: StatusCode::BAD_REQUEST.as_u16(),
                    started_at,
                    resource_name: "VehicleResource",
                    resource_id: Some(q_id.to_string()),
                    summary: format!(
                        "Lodbod billing details failed (BRANCH_UNAVAILABLE) for vehicle {} ({}) on branch {}",
                        q_id, q_num, q_branch
                    ),
                    before_state: None,
                    after_state: None,
                    branch_override: Some(q_branch.to_string()),
                    request_id_override: Some(req_id.clone()),
                    method_override: None,
                    path_override: None,
                    metadata: Some(serde_json::json!({
                        "integration": "lodbod",
                        "code": "BRANCH_UNAVAILABLE",
                        "vehicleId": q_id,
                        "vehicleNumber": q_num,
                        "sthaniyaBranch": q_branch,
                    })),
                });
                return branch_unavailable_response(req_id)
            }
        }
    }

    let vehicle_ids: Vec<String> = results.iter().map(|r| r.vehicle_id.clone()).collect();
    let vehicle_numbers: Vec<String> = results.iter().map(|r| r.vehicle_number.clone()).collect();
    let sthaniya_branches: Vec<String> = results
        .iter()
        .filter_map(|r| r.sthaniya_branch.clone())
        .collect();
    let resource_id = if results.len() == 1 {
        Some(results[0].vehicle_id.clone())
    } else {
        None
    };
    let branch_override = results
        .first()
        .and_then(|r| r.sthaniya_branch.clone())
        .or_else(|| {
            body.vehicles
                .first()
                .map(|q| q.sthaniya_branch.trim().to_string())
        });

    record_lodbod_audit_and_log(LodbodAuditRecord {
        req: Some(&req),
        actor: &actor,
        audit_action: crate::audit::AuditAction::Read,
        log_action: crate::log::ResourceActionKind::Read,
        outcome_override: Some(crate::audit::AuditOutcome::Success),
        status_code: StatusCode::OK.as_u16(),
        started_at,
        resource_name: "VehicleResource",
        resource_id,
        summary: format!(
            "Lodbod billing details lookup for {} vehicle(s)",
            results.len()
        ),
        before_state: None,
        after_state: None,
        branch_override,
        request_id_override: Some(req_id.clone()),
        method_override: None,
        path_override: None,
        metadata: Some(serde_json::json!({
            "integration": "lodbod",
            "vehicleCount": results.len(),
            "vehicleIds": vehicle_ids,
            "vehicleNumbers": vehicle_numbers,
            "sthaniyaBranches": sthaniya_branches,
        })),
    });

    HttpResponse::Ok().json(ApiResponse {
        success: true,
        data: results,
        request_id: req_id,
    })
}

fn record_reconciliation_and_idempotency(
    idempotency_key: String,
    payload: SubmitVehiclePaymentRequest,
    reason_code: &str,
    message: &str,
) -> VehiclePaymentResult {
    let recon_result = VehiclePaymentResult {
        lodbod_payment_reference_id: payload.lodbod_payment_reference_id.clone(),
        transaction_id: payload.transaction_id.clone(),
        vehicle_id: payload.vehicle_id.clone(),
        status: "RECONCILIATION_REQUIRED".to_string(),
        billing_id: None,
        receipt_number: None,
        receipt_status: Some("NOT_CREATED".to_string()),
        receipt_url: None,
        processed_at: None,
        reason_code: Some(reason_code.to_string()),
        message: Some(message.to_string()),
        duplicate: false,
    };

    get_reconciliation_store()
        .write()
        .unwrap()
        .entry(payload.lodbod_payment_reference_id.clone())
        .or_default()
        .push(recon_result.clone());

    get_idempotency_store()
        .write()
        .unwrap()
        .insert(idempotency_key, (payload, recon_result.clone()));

    recon_result
}

pub(crate) fn resolve_and_validate_cached_vehicle_branch<'a>(
    cache: &'a crate::cache::Cache,
    v_id: &str,
    v_norm: &str,
    req_branch: Option<&str>,
) -> Result<(Option<&'a DatabaseResource>, Option<String>), String> {
    let matched_vehicle = if !v_id.is_empty() || !v_norm.is_empty() {
        let vid_opt = (!v_id.trim().is_empty()).then_some(v_id.trim());
        let vnorm_opt = (!v_norm.trim().is_empty()).then_some(v_norm.trim());
        let matches_expected_branch = |res: &DatabaseResource, expected: &str| -> bool {
            if let Some(inner) = res.inner_content.as_ref() {
                if !narayani_billing::lodbod::extract_vehicle_sangh_branches(inner).is_empty() {
                    return vehicle_has_sangh_branch(inner, expected);
                }
            }
            res.sangh_branch
                .as_deref()
                .is_some_and(|b| narayani_core::sangh_branch_list_matches(b, expected))
                || res
                    .inner_content
                    .as_ref()
                    .is_some_and(|inner| vehicle_has_sangh_branch(inner, expected))
        };
        let indexed_hit = if let Some(expected) = req_branch.map(str::trim).filter(|s| !s.is_empty()) {
            cache
                .find_vehicle_indexed(Some(expected), vid_opt, vnorm_opt)
                .filter(|res| matches_expected_branch(res, expected))
        } else {
            None
        };
        if indexed_hit.is_some() {
            indexed_hit
        } else if cache.is_vehicles_index_fresh() {
            let derived = cache.derived();
            let vri = &derived.vehicle_read_index;
            let m = cache.cache.get(&ResourceName::VehicleResource);
            m.and_then(|m| {
                let mut cand_idxs: Vec<usize> = Vec::new();
                if let Some(vid) = vid_opt {
                    let vid_ascii = narayani_core::normalize_ascii_digits(vid);
                    let vid_lower = vid_ascii.to_ascii_lowercase();
                    if let Some(idxs) = vri.by_vehicle_id.get(&vid_lower) {
                        cand_idxs.extend_from_slice(idxs);
                    }
                    if let Ok(num_id) = vid_ascii.parse::<i64>() {
                        if let Some(idxs) = vri.by_vehicle_id_numeric.get(&num_id) {
                            cand_idxs.extend_from_slice(idxs);
                        }
                    }
                }
                if let Some(vn) = vnorm_opt {
                    let n = normalize_vehicle_number(vn);
                    if !n.is_empty() {
                        if let Some(idxs) = vri.by_plate_norm.get(&n) {
                            cand_idxs.extend_from_slice(idxs);
                        }
                    }
                    if let Some(c) = crate::vehicle_number::canonical_normalized_key(vn) {
                        if let Some(idxs) = vri.by_plate_norm.get(&c) {
                            cand_idxs.extend_from_slice(idxs);
                        }
                    }
                    let alnum_raw = narayani_core::normalize_vehicle_alnum_upper(vn);
                    if !alnum_raw.is_empty() {
                        if let Some(idxs) = vri.by_plate_alnum.get(&alnum_raw) {
                            cand_idxs.extend_from_slice(idxs);
                        }
                    }
                    let alnum_ascii = narayani_core::normalize_vehicle_alnum_upper(
                        &narayani_core::normalize_ascii_digits(vn),
                    );
                    if !alnum_ascii.is_empty() && alnum_ascii != alnum_raw {
                        if let Some(idxs) = vri.by_plate_alnum.get(&alnum_ascii) {
                            cand_idxs.extend_from_slice(idxs);
                        }
                    }
                }
                cand_idxs.sort_unstable();
                cand_idxs.dedup();
                let cands: Vec<&DatabaseResource> = cand_idxs
                    .into_iter()
                    .filter_map(|idx| m.get(&vri.vehicles[idx].db_id))
                    .collect();
                if let Some(expected) = req_branch.map(str::trim).filter(|s| !s.is_empty()) {
                    let branch_specific = find_matching_vehicle(
                        cands
                            .iter()
                            .copied()
                            .filter(|res| matches_expected_branch(res, expected)),
                        v_id,
                        v_norm,
                        true,
                    );
                    if branch_specific.is_some() {
                        return branch_specific;
                    }
                }
                find_matching_vehicle(cands, v_id, v_norm, true)
            })
        } else {
            cache.cache.get(&ResourceName::VehicleResource).and_then(|m| {
                if let Some(expected) = req_branch.map(str::trim).filter(|s| !s.is_empty()) {
                    let branch_specific = find_matching_vehicle(
                        m.values()
                            .filter(|res| matches_expected_branch(res, expected)),
                        v_id,
                        v_norm,
                        true,
                    );
                    if branch_specific.is_some() {
                        return branch_specific;
                    }
                }
                find_matching_vehicle(m.values(), v_id, v_norm, true)
            })
        }
    } else {
        None
    };

    match matched_vehicle.and_then(|v| v.inner_content.as_ref()) {
        Some(v_inner) => {
            let resolved = validate_vehicle_sangh_branch(v_inner, req_branch)?;
            Ok((matched_vehicle, resolved))
        }
        None => {
            if req_branch.is_some_and(|b| !b.trim().is_empty()) {
                Err("branch unavailable".to_string())
            } else {
                Ok((matched_vehicle, None))
            }
        }
    }
}

fn vehicle_has_explicit_not_blacklisted(inner: &Value) -> bool {
    inner.get("isBlacklisted").and_then(Value::as_bool) == Some(false)
        || inner
            .pointer("/metadata/isBlacklisted")
            .and_then(Value::as_bool)
            == Some(false)
}

fn is_cached_vehicle_blacklisted_for_payment(
    cache: &crate::cache::Cache,
    matched_vehicle: Option<&DatabaseResource>,
    q_id: &str,
    q_num: &str,
    q_norm: &str,
    effective_branch: Option<&str>,
) -> bool {
    if matched_vehicle
        .and_then(|v| v.inner_content.as_ref())
        .is_some_and(is_vehicle_blacklisted)
    {
        return true;
    }

    let (mut hist_vids, mut hist_norms) = collect_vehicle_history_identities(cache, q_id, q_num);
    let q_id_clean = narayani_core::normalize_ascii_digits(q_id.trim()).to_ascii_lowercase();
    if !q_id_clean.is_empty() {
        hist_vids.insert(q_id_clean);
    }
    let q_num_ascii = narayani_core::normalize_ascii_digits(q_num.trim());
    let q_norm_ascii = normalize_vehicle_number(&q_num_ascii);
    if !q_norm.is_empty() {
        hist_norms.insert(q_norm.to_string());
    }
    if !q_norm_ascii.is_empty() {
        hist_norms.insert(q_norm_ascii.clone());
    }
    if let Some(canon) = narayani_plate::canonical_normalized_key(&q_num_ascii) {
        hist_norms.insert(canon);
    }

    let eff_branch_trimmed = effective_branch.map(str::trim).filter(|s| !s.is_empty());

    if let Some(vehicles_map) = cache.cache.get(&ResourceName::VehicleResource) {
        for res in vehicles_map.values() {
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            if !is_vehicle_blacklisted(inner) {
                continue;
            }

            let vid_matches = ["VehicleId", "vehicleId", "id"]
                .iter()
                .find_map(|k| {
                    inner
                        .get(*k)
                        .map(extract_value_str_or_int)
                        .filter(|s| !s.is_empty())
                })
                .map(|vid| narayani_core::normalize_ascii_digits(vid.trim()).to_ascii_lowercase())
                .is_some_and(|vid| !vid.is_empty() && hist_vids.contains(&vid));

            let num_matches = ["VehicleNumber", "vehicleNumber", "NormalizedVehicleNumber", "normalizedVehicleNumber"]
                .iter()
                .filter_map(|k| inner.get(*k).and_then(Value::as_str))
                .any(|raw| {
                    let ascii = narayani_core::normalize_ascii_digits(raw.trim());
                    let norm = normalize_vehicle_number(&ascii);
                    (!norm.is_empty() && hist_norms.contains(&norm))
                        || narayani_plate::canonical_normalized_key(&ascii)
                            .is_some_and(|c| hist_norms.contains(&c))
                });

            if !(vid_matches || num_matches) {
                continue;
            }

            let in_scope = match eff_branch_trimmed {
                None => true,
                Some(req_b) => {
                    let row_branches_empty = res
                        .sangh_branch
                        .as_deref()
                        .is_none_or(|b| b.trim().is_empty())
                        && extract_vehicle_sangh_branches(inner).is_empty();
                    let row_branch_matches = res.sangh_branch.as_deref().is_some_and(|b| {
                        narayani_core::sangh_branch_list_matches(b, req_b)
                    }) || vehicle_has_sangh_branch(inner, req_b);
                    let is_tqms_global = inner
                        .pointer("/metadata/blacklistSource")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("tqms"))
                        || inner
                            .pointer("/Registration/Status")
                            .and_then(Value::as_str)
                            .is_some_and(|s| s.trim().eq_ignore_ascii_case("BLACKLISTED"));
                    row_branches_empty || row_branch_matches || is_tqms_global
                }
            };

            if in_scope {
                return true;
            }
        }
    }

    let explicitly_unblacklisted = matched_vehicle
        .and_then(|v| v.inner_content.as_ref())
        .is_some_and(vehicle_has_explicit_not_blacklisted);

    if !explicitly_unblacklisted {
        if let Some(hist_map) = cache.cache.get(&ResourceName::VehicleHistoryResource) {
            let scoped_hist: Vec<&DatabaseResource> = hist_map
                .values()
                .filter(|res| {
                    let Some(req_b) = eff_branch_trimmed else {
                        return true;
                    };
                    let hb = narayani_core::extract_sangh_branch_from_resource(res);
                    hb.as_deref()
                        .is_none_or(|b| narayani_core::sangh_branch_list_matches(b, req_b))
                })
                .collect();
            if !scoped_hist.is_empty() {
                let tags_idx =
                    narayani_vehicle_history::VehicleHistoryCurrentTagsIndex::build(scoped_hist);
                let matched_db_id = matched_vehicle.and_then(|v| v.id);
                let vid_opt = (!q_id.trim().is_empty()).then_some(q_id.trim());
                let vnum_opt = (!q_num.trim().is_empty()).then_some(q_num.trim());
                if tags_idx
                    .resolve_history_current_tags(matched_db_id, vid_opt, vnum_opt)
                    .is_some_and(|tags| {
                        tags.iter()
                            .any(|t| t.trim().eq_ignore_ascii_case("blacklisted"))
                    })
                {
                    return true;
                }
            }
        }
    }

    false
}

fn find_branch_by_name_in_cache(
    cache: &crate::cache::Cache,
    resolved_sangh_branch: Option<&str>,
    target_name: &str,
) -> Option<Value> {
    let target_trimmed = target_name.trim();
    if target_trimmed.is_empty() {
        return None;
    }
    let mut best: Option<(u8, u8, i32, &DatabaseResource)> = None;

    if let Some(branches) = cache.cache.get(&ResourceName::BranchResource) {
        for res in branches.values() {
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            let Some(name) = inner.get("name").and_then(Value::as_str).map(str::trim) else {
                continue;
            };
            if !name.eq_ignore_ascii_case(target_trimmed) {
                continue;
            }

            let row_branch = res
                .sangh_branch
                .as_deref()
                .or_else(|| {
                    inner
                        .get("sanghBranch")
                        .or_else(|| inner.get("SanghBranch"))
                        .and_then(Value::as_str)
                })
                .map(str::trim)
                .filter(|s| !s.is_empty());

            let branch_rank: u8 = match resolved_sangh_branch.map(str::trim).filter(|s| !s.is_empty()) {
                Some(target) => {
                    if row_branch.is_some_and(|b| narayani_core::sangh_branch_list_matches(b, target)) {
                        0
                    } else if row_branch.is_none() {
                        1
                    } else {
                        2
                    }
                }
                None => 0,
            };

            let status_rank: u8 = if inner
                .get("status")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("ACTIVE"))
            {
                0
            } else {
                1
            };
            let id_rank = res.id.unwrap_or(i32::MAX);

            let candidate_key = (branch_rank, status_rank, id_rank);
            let is_better = match best {
                None => true,
                Some((b0, s0, i0, _)) => candidate_key < (b0, s0, i0),
            };
            if is_better {
                best = Some((branch_rank, status_rank, id_rank, res));
            }
        }
    }

    best.map(|(_, _, _, res)| {
        let inner = res.inner_content.as_ref();
        let id = res.id.map(|id| id.to_string()).unwrap_or_else(|| "5".to_string());
        let name = inner
            .and_then(|c| c.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(target_trimmed);
        let phone = inner
            .and_then(|c| c.get("phone"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let address = inner
            .and_then(|c| c.get("address"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let code = inner
            .and_then(|c| {
                c.get("code")
                    .or_else(|| c.get("BranchCode"))
                    .or_else(|| c.get("branchCode"))
            })
            .and_then(|v| {
                v.as_str()
                    .map(str::trim)
                    .map(String::from)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "8".to_string());

        let mut obj = serde_json::json!({
            "id": id,
            "name": name,
            "phone": phone,
            "address": address,
            "BranchCode": code,
            "code": code,
        });
        if let Some(cp) = inner
            .and_then(|c| c.get("contactPerson"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            obj["contactPerson"] = Value::String(cp.to_string());
        }
        if let Some(sb) = res
            .sangh_branch
            .as_deref()
            .or_else(|| {
                inner.and_then(|c| {
                    c.get("sanghBranch")
                        .or_else(|| c.get("SanghBranch"))
                        .and_then(Value::as_str)
                })
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            obj["sanghBranch"] = Value::String(sb.to_string());
        }
        obj
    })
}

fn resolve_esewa_branch_json(
    cache: &crate::cache::Cache,
    resolved_sangh_branch: Option<&str>,
) -> Value {
    if let Some(obj) = find_branch_by_name_in_cache(cache, resolved_sangh_branch, "esewa") {
        return obj;
    }

    let mut fallback = serde_json::json!({
        "id": "5",
        "name": "Esewa",
        "phone": "9808572753",
        "address": "kathmandu-6",
        "BranchCode": "8",
        "code": "8",
        "contactPerson": "DevTestDeveloper",
    });
    if let Some(sb) = resolved_sangh_branch.map(str::trim).filter(|s| !s.is_empty()) {
        fallback["sanghBranch"] = Value::String(sb.to_string());
    }
    fallback
}

fn resolve_lodbod_branch_json(
    cache: &crate::cache::Cache,
    resolved_sangh_branch: Option<&str>,
    payment_method: &str,
) -> Value {
    let pm_trimmed = payment_method.trim();
    if !pm_trimmed.is_empty() && !pm_trimmed.eq_ignore_ascii_case("esewa") {
        if let Some(obj) = find_branch_by_name_in_cache(cache, resolved_sangh_branch, pm_trimmed) {
            return obj;
        }
    }
    resolve_esewa_branch_json(cache, resolved_sangh_branch)
}

/// API 2: Submit verified vehicle payment
/// POST /api/integrations/lodbod/v1/payments/vehicle-receipts
pub async fn submit_vehicle_payment(
    req: HttpRequest,
    body: web::Json<SubmitVehiclePaymentRequest>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    if let Err(err) = authenticate_lodbod_request(&req) {
        let actor = resolve_lodbod_actor(&req, false);
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::AccessDenied,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: None,
            status_code: StatusCode::UNAUTHORIZED.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!("Unauthorized Lodbod payment submission: {}", err.error.message),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(err.request_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": err.error.code,
            })),
        });
        return HttpResponse::build(StatusCode::UNAUTHORIZED).json(err);
    }
    let actor = resolve_lodbod_actor(&req, true);
    let req_id = extract_request_id(&req);

    let payload = body.into_inner();

    // Idempotency check via header or fallback key (scoped by sanghBranch when present)
    let req_branch_key = payload
        .sangh_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let idempotency_key = req
        .headers()
        .get("Idempotency-Key")
        .and_then(|h| h.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| {
            format!(
                "{}:{}:{}",
                payload.lodbod_payment_reference_id, payload.vehicle_id, req_branch_key
            )
        });

    {
        let store = get_idempotency_store().read().unwrap();
        if let Some((stored_req, stored_res)) = store.get(&idempotency_key) {
            if stored_req == &payload {
                record_lodbod_audit_and_log(LodbodAuditRecord {
                    req: Some(&req),
                    actor: &actor,
                    audit_action: crate::audit::AuditAction::Payment,
                    log_action: crate::log::ResourceActionKind::Create,
                    outcome_override: Some(crate::audit::AuditOutcome::Failure),
                    status_code: StatusCode::CONFLICT.as_u16(),
                    started_at,
                    resource_name: "BillResource",
                    resource_id: stored_res.billing_id.clone(),
                    summary: format!(
                        "Duplicate Lodbod payment submission {} for vehicle {} (existing billingId: {:?})",
                        payload.lodbod_payment_reference_id, payload.vehicle_id, stored_res.billing_id
                    ),
                    before_state: None,
                    after_state: None,
                    branch_override: payload.sangh_branch.clone(),
                    request_id_override: Some(req_id.clone()),
                    method_override: None,
                    path_override: None,
                    metadata: Some(serde_json::json!({
                        "integration": "lodbod",
                        "code": "DUPLICATE_BILL",
                        "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                        "transactionId": payload.transaction_id,
                        "vehicleId": payload.vehicle_id,
                        "vehicleNumber": payload.vehicle_number,
                    })),
                });
                return HttpResponse::Conflict().json(ApiErrorResponse {
                    success: false,
                    error: ApiErrorDetails {
                        code: "DUPLICATE_BILL".to_string(),
                        message: "A bill for the same vehicle, date, and payment already exists"
                            .to_string(),
                        details: vec![format!(
                            "Duplicate payment submission for vehicle '{}' (existing billingId: {:?})",
                            payload.vehicle_id, stored_res.billing_id
                        )],
                    },
                    request_id: req_id,
                });
            } else {
                record_lodbod_audit_and_log(LodbodAuditRecord {
                    req: Some(&req),
                    actor: &actor,
                    audit_action: crate::audit::AuditAction::Payment,
                    log_action: crate::log::ResourceActionKind::Create,
                    outcome_override: Some(crate::audit::AuditOutcome::Failure),
                    status_code: StatusCode::CONFLICT.as_u16(),
                    started_at,
                    resource_name: "BillResource",
                    resource_id: stored_res.billing_id.clone(),
                    summary: format!(
                        "Lodbod payment {} rejected (IDEMPOTENCY_CONFLICT) for vehicle {}",
                        payload.lodbod_payment_reference_id, payload.vehicle_id
                    ),
                    before_state: None,
                    after_state: None,
                    branch_override: payload.sangh_branch.clone(),
                    request_id_override: Some(req_id.clone()),
                    method_override: None,
                    path_override: None,
                    metadata: Some(serde_json::json!({
                        "integration": "lodbod",
                        "code": "IDEMPOTENCY_CONFLICT",
                        "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                        "transactionId": payload.transaction_id,
                        "vehicleId": payload.vehicle_id,
                        "vehicleNumber": payload.vehicle_number,
                    })),
                });
                return HttpResponse::Conflict().json(ApiErrorResponse {
                    success: false,
                    error: ApiErrorDetails {
                        code: "IDEMPOTENCY_CONFLICT".to_string(),
                        message: "Idempotency key reused with conflicting request payload".to_string(),
                        details: vec![],
                    },
                    request_id: req_id,
                });
            }
        }
    }

    let canonical_gateway = match parse_lodbod_payment_gateway(payload.payment_method.as_deref()) {
        Ok(gw) => gw,
        Err(msg) => {
            record_lodbod_audit_and_log(LodbodAuditRecord {
                req: Some(&req),
                actor: &actor,
                audit_action: crate::audit::AuditAction::Payment,
                log_action: crate::log::ResourceActionKind::Create,
                outcome_override: Some(crate::audit::AuditOutcome::Failure),
                status_code: StatusCode::BAD_REQUEST.as_u16(),
                started_at,
                resource_name: "BillResource",
                resource_id: None,
                summary: format!(
                    "Lodbod payment rejected (INVALID_PAYMENT_METHOD): {} (ref={})",
                    msg, payload.lodbod_payment_reference_id
                ),
                before_state: None,
                after_state: None,
                branch_override: payload.sangh_branch.clone(),
                request_id_override: Some(req_id.clone()),
                method_override: None,
                path_override: None,
                metadata: Some(serde_json::json!({
                    "integration": "lodbod",
                    "code": "INVALID_PAYMENT_METHOD",
                    "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                    "transactionId": payload.transaction_id,
                    "paymentMethod": payload.payment_method,
                    "vehicleId": payload.vehicle_id,
                    "vehicleNumber": payload.vehicle_number,
                })),
            });
            return HttpResponse::BadRequest().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "INVALID_PAYMENT_METHOD".to_string(),
                    message: msg,
                    details: vec![
                        "Supported paymentMethod values are: connectips, esewa, nepalpay"
                            .to_string(),
                    ],
                },
                request_id: req_id,
            });
        }
    };
    let resolved_payment_method = canonical_gateway.to_string();
    let bill_payment_method = normalize_bill_payment_method(canonical_gateway);

    // Required field validation (transactionId is required for all three gateways)
    if payload.lodbod_payment_reference_id.trim().is_empty()
        || payload.transaction_id.trim().is_empty()
        || (payload.vehicle_id.trim().is_empty() && payload.vehicle_number.trim().is_empty())
        || payload.selected_fees.is_empty()
    {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Payment,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::BAD_REQUEST.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!(
                "Lodbod payment rejected (INVALID_REQUEST): missing required payment fields (ref={})",
                payload.lodbod_payment_reference_id
            ),
            before_state: None,
            after_state: None,
            branch_override: payload.sangh_branch.clone(),
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "INVALID_REQUEST",
                "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                "transactionId": payload.transaction_id,
                "paymentGateway": canonical_gateway,
                "vehicleId": payload.vehicle_id,
                "vehicleNumber": payload.vehicle_number,
            })),
        });
        return HttpResponse::BadRequest().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "INVALID_REQUEST".to_string(),
                message: "Missing required payment fields".to_string(),
                details: vec!["lodbodPaymentReferenceId, transactionId, vehicleId/vehicleNumber, and selectedFees are required".to_string()],
            },
            request_id: req_id,
        });
    }

    // Validate paidAmount is a valid positive number
    let total_amount: f64 = match payload.paid_amount.parse() {
        Ok(amt) if amt > 0.0 => amt,
        _ => {
            record_lodbod_audit_and_log(LodbodAuditRecord {
                req: Some(&req),
                actor: &actor,
                audit_action: crate::audit::AuditAction::Payment,
                log_action: crate::log::ResourceActionKind::Create,
                outcome_override: Some(crate::audit::AuditOutcome::Failure),
                status_code: StatusCode::BAD_REQUEST.as_u16(),
                started_at,
                resource_name: "BillResource",
                resource_id: None,
                summary: format!(
                    "Lodbod payment {} rejected (INVALID_AMOUNT: '{}')",
                    payload.lodbod_payment_reference_id, payload.paid_amount
                ),
                before_state: None,
                after_state: None,
                branch_override: payload.sangh_branch.clone(),
                request_id_override: Some(req_id.clone()),
                method_override: None,
                path_override: None,
                metadata: Some(serde_json::json!({
                    "integration": "lodbod",
                    "code": "INVALID_AMOUNT",
                    "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                    "transactionId": payload.transaction_id,
                    "vehicleId": payload.vehicle_id,
                    "paidAmount": payload.paid_amount,
                })),
            });
            return HttpResponse::BadRequest().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "INVALID_AMOUNT".to_string(),
                    message: "Invalid paidAmount specified".to_string(),
                    details: vec![],
                },
                request_id: req_id,
            });
        }
    };

    let q_id = payload.vehicle_id.trim();
    let q_num = payload.vehicle_number.trim();
    let q_norm = normalize_vehicle_number(q_num);

    let receipt_number = get_next_receipt_number();
    let processed_at = Utc::now().to_rfc3339();
    let billing_date = if !payload.payment_verified_at.trim().is_empty() {
        normalize_bill_date(&payload.payment_verified_at)
    } else {
        normalize_bill_date(&processed_at)
    };

    let total_items: usize = payload
        .selected_fees
        .iter()
        .map(|f| f.periods.len().max(1))
        .sum();
    let mut bill_items = Vec::with_capacity(total_items);
    let selected_fees_count = payload.selected_fees.len();
    for fee in &payload.selected_fees {
        let inferred_period_type = if fee.periods.is_empty() {
            "ONE_TIME"
        } else if fee.periods.iter().any(|p| p.period_id.contains('/')) {
            "FISCAL_YEAR"
        } else {
            "MONTH"
        };
        if fee.periods.is_empty() {
            let f_amt: f64 = fee
                .amount
                .as_deref()
                .and_then(|a| a.trim().parse::<f64>().ok())
                .unwrap_or_else(|| if selected_fees_count == 1 { total_amount } else { 0.0 });
            bill_items.push(serde_json::json!({
                "title": fee.fee_title,
                "amount": f_amt,
                "ruleId": fee.fee_id,
                "feeHeadId": fee.fee_id,
                "billingPeriodType": inferred_period_type,
                "fiscalYear": fee.fiscal_year,
                "billingEntity": "नारायणी यातायात व्यवसायी संघ",
                "billingEntityId": "1"
            }));
        } else {
            for p in &fee.periods {
                let p_amt: f64 = p.amount.parse().unwrap_or(0.0);
                bill_items.push(serde_json::json!({
                    "title": fee.fee_title,
                    "amount": p_amt,
                    "ruleId": fee.fee_id,
                    "feeHeadId": fee.fee_id,
                    "periodId": p.period_id,
                    "billingPeriodType": inferred_period_type,
                    "fiscalYear": fee.fiscal_year,
                    "billingEntity": "नारायणी यातायात व्यवसायी संघ",
                    "billingEntityId": "1"
                }));
            }
        }
    }

    let explicit_fiscal_year_id = payload
        .selected_fees
        .first()
        .map(|f| f.fiscal_year.trim().to_string())
        .filter(|s| !s.is_empty());

    // Attempt to resolve vehicle, validate sanghBranch, and check for duplicate bill in a single scoped lock
    let req_branch = payload
        .sangh_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    struct ResolvedVehicleMeta {
        owner_name: String,
        vehicle_type: String,
        phone: Option<String>,
        address: Option<String>,
        route: Option<String>,
        operator_name: Option<String>,
    }

    let (needs_branch_load, needs_history_load) = {
        let cache = s_data.cache.read().await;
        (
            !cache.is_fully_loaded(ResourceName::BranchResource)
                && cache
                    .cache
                    .get(&ResourceName::BranchResource)
                    .is_none_or(|m| m.is_empty()),
            !cache.is_fully_loaded(ResourceName::VehicleHistoryResource)
                && cache
                    .cache
                    .get(&ResourceName::VehicleHistoryResource)
                    .is_none_or(|m| m.is_empty()),
        )
    };
    if needs_branch_load {
        if let Ok(branches) = s_data.db.read_all_resource(ResourceName::BranchResource).await {
            let mut cache = s_data.cache.write().await;
            for branch in branches {
                if let Some(bid) = branch.id {
                    cache.write(ResourceName::BranchResource, bid, branch);
                }
            }
            cache.mark_fully_loaded(ResourceName::BranchResource);
        }
    }
    if needs_history_load {
        if let Ok(histories) = s_data
            .db
            .read_all_resource(ResourceName::VehicleHistoryResource)
            .await
        {
            let mut cache = s_data.cache.write().await;
            for hist in histories {
                if let Some(hid) = hist.id {
                    cache.write(ResourceName::VehicleHistoryResource, hid, hist);
                }
            }
            cache.mark_fully_loaded(ResourceName::VehicleHistoryResource);
        }
    }

    let forced = parse_forced_query_param(&req).unwrap_or(false);

    let (
        branch_unavailable,
        vehicle_is_blacklisted,
        resolved_branch,
        resolved_vehicle_meta,
        duplicate_bill_id,
        sequence_violations,
        esewa_branch_json,
        resolved_default_fy_short,
    ) = {
        let cache = s_data.cache.read().await;
        match resolve_and_validate_cached_vehicle_branch(&cache, q_id, &q_norm, req_branch) {
            Err(_) => (
                true,
                false,
                None,
                None,
                None,
                None,
                Value::Null,
                cache.active_fiscal_year_for_branch(req_branch).short,
            ),
            Ok((matched_vehicle, resolved_branch)) => {
                let effective_branch_for_fy = req_branch.or(resolved_branch.as_deref());
                let precomputed_fy_short = cache
                    .active_fiscal_year_for_branch(effective_branch_for_fy)
                    .short;
                let vehicle_is_blacklisted = is_cached_vehicle_blacklisted_for_payment(
                    &cache,
                    matched_vehicle,
                    q_id,
                    q_num,
                    &q_norm,
                    effective_branch_for_fy,
                );
                let resolved_meta = matched_vehicle
                    .and_then(|v_res| v_res.inner_content.as_ref())
                    .map(|v_inner| {
                        let first_owner = v_inner
                            .get("Owners")
                            .and_then(Value::as_array)
                            .and_then(|arr| arr.first());
                        let owner_name = first_owner
                            .and_then(|o| o.get("Name"))
                            .and_then(Value::as_str)
                            .or_else(|| v_inner.get("OwnerName").and_then(Value::as_str))
                            .unwrap_or("Vehicle Owner")
                            .to_string();
                        let phone = first_owner
                            .and_then(|o| o.get("Phone").or_else(|| o.get("SmsPhone")))
                            .and_then(Value::as_str)
                            .or_else(|| v_inner.get("Phone").and_then(Value::as_str))
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty());
                        let address = first_owner
                            .and_then(|o| o.get("Address"))
                            .and_then(Value::as_str)
                            .or_else(|| v_inner.get("Address").and_then(Value::as_str))
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty());
                        let operator_name = v_inner
                            .get("OperatorName")
                            .or_else(|| v_inner.get("operatorName"))
                            .and_then(Value::as_str)
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty());
                        let route = v_inner
                            .get("Route")
                            .or_else(|| v_inner.get("route"))
                            .and_then(Value::as_str)
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty());
                        let vehicle_type = v_inner
                            .get("VehicleType")
                            .and_then(Value::as_str)
                            .unwrap_or("Vehicle")
                            .to_string();
                        ResolvedVehicleMeta {
                            owner_name,
                            vehicle_type,
                            phone,
                            address,
                            route,
                            operator_name,
                        }
                    });

                let mut probe_bill = serde_json::json!({
                    "billingDate": billing_date,
                    "paymentVerifiedAt": payload.payment_verified_at,
                    "paidAt": processed_at,
                    "total": total_amount,
                    "items": bill_items,
                    "paymentMethod": bill_payment_method.clone(),
                    "paymentGateway": canonical_gateway,
                    "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                    "transactionId": if payload.transaction_id.trim().is_empty() {
                        Value::Null
                    } else {
                        Value::String(payload.transaction_id.clone())
                    },
                    "vehicle": {
                        "id": payload.vehicle_id,
                        "vehicleNumber": payload.vehicle_number,
                    }
                });
                if let Some(ref b) = resolved_branch {
                    probe_bill["sanghBranch"] = Value::String(b.clone());
                }

                let dup_id = if vehicle_is_blacklisted {
                    None
                } else {
                    cache
                        .cache
                        .get(&ResourceName::BillResource)
                        .and_then(|bm| find_duplicate_bill(&probe_bill, bm.values()))
                        .map(|b| b.id.unwrap_or(0))
                };

                let seq_err = if !vehicle_is_blacklisted && !forced && dup_id.is_none() {
                    let (hist_vids, hist_norms) =
                        collect_vehicle_history_identities(&cache, q_id, q_num);
                    let existing_bills = cache
                        .read_all(ResourceName::BillResource)
                        .unwrap_or_default();
                    let settings = cache
                        .read_all(ResourceName::SettingResource)
                        .unwrap_or_default();
                    let billing_rules = cache
                        .read_all(ResourceName::BillingRuleResource)
                        .unwrap_or_default();
                    validate_monthly_payment_sequence_with_context(
                        &probe_bill,
                        existing_bills,
                        &hist_vids,
                        &hist_norms,
                        &settings,
                        &billing_rules,
                    )
                    .err()
                } else {
                    None
                };

                let esewa_branch_json = resolve_lodbod_branch_json(
                    &cache,
                    resolved_branch.as_deref().or(req_branch),
                    &resolved_payment_method,
                );

                (
                    false,
                    vehicle_is_blacklisted,
                    resolved_branch,
                    resolved_meta,
                    dup_id,
                    seq_err,
                    esewa_branch_json,
                    precomputed_fy_short,
                )
            }
        }
    };
    let fiscal_year_id = explicit_fiscal_year_id.unwrap_or(resolved_default_fy_short);

    if branch_unavailable {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Payment,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::BAD_REQUEST.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!(
                "Lodbod payment {} failed (BRANCH_UNAVAILABLE) for vehicle {}",
                payload.lodbod_payment_reference_id, payload.vehicle_id
            ),
            before_state: None,
            after_state: None,
            branch_override: payload.sangh_branch.clone(),
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "BRANCH_UNAVAILABLE",
                "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                "transactionId": payload.transaction_id,
                "vehicleId": payload.vehicle_id,
                "vehicleNumber": payload.vehicle_number,
                "sanghBranch": payload.sangh_branch,
            })),
        });
        return branch_unavailable_response(req_id);
    }

    if vehicle_is_blacklisted {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Payment,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::FORBIDDEN.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!(
                "Lodbod payment {} rejected (VEHICLE_BLACKLISTED) for vehicle {} ({})",
                payload.lodbod_payment_reference_id, payload.vehicle_id, payload.vehicle_number
            ),
            before_state: None,
            after_state: None,
            branch_override: resolved_branch.clone().or_else(|| payload.sangh_branch.clone()),
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "VEHICLE_BLACKLISTED",
                "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                "transactionId": payload.transaction_id,
                "paymentMethod": resolved_payment_method,
                "vehicleId": payload.vehicle_id,
                "vehicleNumber": payload.vehicle_number,
            })),
        });
        return HttpResponse::Forbidden().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "VEHICLE_BLACKLISTED".to_string(),
                message: "Cannot create bill for a blacklisted vehicle".to_string(),
                details: vec![format!(
                    "Vehicle '{}' ({}) is blacklisted and ineligible for billing",
                    payload.vehicle_id, payload.vehicle_number
                )],
            },
            request_id: req_id,
        });
    }

    if let Some(existing_id) = duplicate_bill_id {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Payment,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::CONFLICT.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: Some(existing_id.to_string()),
            summary: format!(
                "Lodbod payment {} rejected (DUPLICATE_BILL of bill {}) for vehicle {}",
                payload.lodbod_payment_reference_id, existing_id, payload.vehicle_id
            ),
            before_state: None,
            after_state: None,
            branch_override: resolved_branch.clone().or_else(|| payload.sangh_branch.clone()),
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "DUPLICATE_BILL",
                "existingBillId": existing_id,
                "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                "transactionId": payload.transaction_id,
                "vehicleId": payload.vehicle_id,
                "vehicleNumber": payload.vehicle_number,
            })),
        });
        return HttpResponse::Conflict().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "DUPLICATE_BILL".to_string(),
                message: "A bill for the same vehicle, date, and payment already exists"
                    .to_string(),
                details: vec![format!("Duplicate of existing bill ID {}", existing_id)],
            },
            request_id: req_id,
        });
    }

    if let Some(violations) = sequence_violations {
        let details = format_sequence_violation_details(&violations);
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Payment,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::BAD_REQUEST.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!(
                "Lodbod payment {} rejected (OUTSTANDING_PREVIOUS_PERIODS) for vehicle {}",
                payload.lodbod_payment_reference_id, payload.vehicle_id
            ),
            before_state: None,
            after_state: None,
            branch_override: resolved_branch.clone().or_else(|| payload.sangh_branch.clone()),
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "OUTSTANDING_PREVIOUS_PERIODS",
                "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                "transactionId": payload.transaction_id,
                "vehicleId": payload.vehicle_id,
                "vehicleNumber": payload.vehicle_number,
                "details": details,
            })),
        });
        return HttpResponse::BadRequest().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "OUTSTANDING_PREVIOUS_PERIODS".to_string(),
                message: "Previous outstanding monthly payments must be cleared before paying for later months (pass forced=true to override)".to_string(),
                details,
            },
            request_id: req_id,
        });
    }

    let effective_branch = resolved_branch
        .clone()
        .or_else(|| {
            payload
                .sangh_branch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
        .or_else(|| actor.branch.clone());

    // If vehicle could not be found or has invalid state, preserve verified payment for reconciliation
    let Some(vehicle_meta) = resolved_vehicle_meta else {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Payment,
            log_action: crate::log::ResourceActionKind::Create,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::OK.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!(
                "Lodbod payment {} requires reconciliation (VEHICLE_NOT_FOUND) for vehicle {}",
                payload.lodbod_payment_reference_id, payload.vehicle_id
            ),
            before_state: None,
            after_state: None,
            branch_override: effective_branch,
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "reasonCode": "VEHICLE_NOT_FOUND",
                "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                "transactionId": payload.transaction_id,
                "vehicleId": payload.vehicle_id,
                "vehicleNumber": payload.vehicle_number,
                "paidAmount": payload.paid_amount,
            })),
        });
        let recon_result = record_reconciliation_and_idempotency(
            idempotency_key,
            payload,
            "VEHICLE_NOT_FOUND",
            "Verified payment received; this vehicle requires reconciliation.",
        );

        return HttpResponse::Ok().json(ApiResponse {
            success: true,
            data: recon_result,
            request_id: req_id,
        });
    };

    let mut vehicle_json = serde_json::json!({
        "id": payload.vehicle_id,
        "vehicleNumber": payload.vehicle_number,
        "ownerName": vehicle_meta.owner_name,
        "vehicleType": vehicle_meta.vehicle_type,
    });
    if let Some(ref ph) = vehicle_meta.phone {
        vehicle_json["phone"] = Value::String(ph.clone());
    }
    if let Some(ref addr) = vehicle_meta.address {
        vehicle_json["address"] = Value::String(addr.clone());
    }
    if let Some(ref route) = vehicle_meta.route {
        vehicle_json["route"] = Value::String(route.clone());
    }
    if let Some(ref op) = vehicle_meta.operator_name {
        vehicle_json["operatorName"] = Value::String(op.clone());
    }

    let tx_json = if payload.transaction_id.trim().is_empty() {
        Value::Null
    } else {
        Value::String(payload.transaction_id.clone())
    };
    let mut new_bill_content = serde_json::json!({
        "note": format!("Online payment via LODBOD {}", resolved_payment_method),
        "items": bill_items,
        "total": total_amount,
        "subtotal": total_amount,
        "discount": 0.0,
        "branch": esewa_branch_json,
        "billingDate": billing_date,
        "paymentVerifiedAt": payload.payment_verified_at,
        "paidAt": processed_at,
        "vehicle": vehicle_json,
        "paymentMethod": bill_payment_method,
        "paymentGateway": canonical_gateway,
        "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
        "transactionId": tx_json,
        "receiptNumber": receipt_number,
        "receiptStatus": "GENERATING_RECEIPT",
        "fiscalYear": fiscal_year_id,
        "status": "PAID",
        "createdBy": { "name": payload.payment_verified_by }
    });
    if let Some(ref branch) = resolved_branch {
        new_bill_content["sanghBranch"] = Value::String(branch.clone());
    }
    if let Some(ps) = resolve_period_start_for_selected_fees(&payload.selected_fees) {
        new_bill_content["periodStart"] = Value::String(ps);
    }
    if let Some(pe) = resolve_period_end_for_selected_fees(&payload.selected_fees) {
        new_bill_content["periodEnd"] = Value::String(pe);
    }

    let db_res = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::BillResource),
        inner_content: Some(new_bill_content),
        external_content: None,
        sangh_branch: resolved_branch.clone(),
    };

    let db_timeout = std::time::Duration::from_secs(5);
    let created_id = match tokio::time::timeout(
        db_timeout,
        s_data.db.create_resource(ResourceName::BillResource, &db_res),
    )
    .await
    {
        Ok(Ok(id)) => id,
        Ok(Err(err)) => {
            eprintln!("Failed to create BillResource in database: {:?}", err);
            record_lodbod_audit_and_log(LodbodAuditRecord {
                req: Some(&req),
                actor: &actor,
                audit_action: crate::audit::AuditAction::Payment,
                log_action: crate::log::ResourceActionKind::Create,
                outcome_override: Some(crate::audit::AuditOutcome::Failure),
                status_code: StatusCode::OK.as_u16(),
                started_at,
                resource_name: "BillResource",
                resource_id: None,
                summary: format!(
                    "Lodbod payment {} requires reconciliation (BILLING_RECORD_CREATION_FAILED)",
                    payload.lodbod_payment_reference_id
                ),
                before_state: None,
                after_state: None,
                branch_override: effective_branch.clone(),
                request_id_override: Some(req_id.clone()),
                method_override: None,
                path_override: None,
                metadata: Some(serde_json::json!({
                    "integration": "lodbod",
                    "reasonCode": "BILLING_RECORD_CREATION_FAILED",
                    "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                    "transactionId": payload.transaction_id,
                    "vehicleId": payload.vehicle_id,
                    "vehicleNumber": payload.vehicle_number,
                })),
            });
            let recon_result = record_reconciliation_and_idempotency(
                idempotency_key,
                payload,
                "BILLING_RECORD_CREATION_FAILED",
                "Verified payment received; this vehicle requires reconciliation.",
            );

            return HttpResponse::Ok().json(ApiResponse {
                success: true,
                data: recon_result,
                request_id: req_id,
            });
        }
        Err(_) => {
            eprintln!("Database operation timed out while creating BillResource");
            record_lodbod_audit_and_log(LodbodAuditRecord {
                req: Some(&req),
                actor: &actor,
                audit_action: crate::audit::AuditAction::Payment,
                log_action: crate::log::ResourceActionKind::Create,
                outcome_override: Some(crate::audit::AuditOutcome::Failure),
                status_code: StatusCode::OK.as_u16(),
                started_at,
                resource_name: "BillResource",
                resource_id: None,
                summary: format!(
                    "Lodbod payment {} requires reconciliation (DATABASE_TIMEOUT)",
                    payload.lodbod_payment_reference_id
                ),
                before_state: None,
                after_state: None,
                branch_override: effective_branch.clone(),
                request_id_override: Some(req_id.clone()),
                method_override: None,
                path_override: None,
                metadata: Some(serde_json::json!({
                    "integration": "lodbod",
                    "reasonCode": "DATABASE_TIMEOUT",
                    "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
                    "transactionId": payload.transaction_id,
                    "vehicleId": payload.vehicle_id,
                    "vehicleNumber": payload.vehicle_number,
                })),
            });
            let recon_result = record_reconciliation_and_idempotency(
                idempotency_key,
                payload,
                "DATABASE_TIMEOUT",
                "Verified payment received; database operation timed out, vehicle requires reconciliation.",
            );

            return HttpResponse::Ok().json(ApiResponse {
                success: true,
                data: recon_result,
                request_id: req_id,
            });
        }
    };

    // Update in-memory cache
    let mut db_res_with_id = db_res;
    db_res_with_id.id = Some(created_id);
    let bill_after_state = db_res_with_id.inner_content.clone();
    s_data
        .cache
        .write()
        .await
        .write(ResourceName::BillResource, created_id, db_res_with_id.clone());
    crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, created_id, false)
        .await;
    let _ = crate::views::ensure_member_number_for_bill(&s_data, &db_res_with_id).await;
    // NOTE: Lodbod payment webhook is intentionally dispatched AFTER PDF generation completes
    // (or in the failure fallback paths below) so `receiptUrl` is populated on success.

    let billing_id = format!("BILL-{}", created_id);
    let generating_result = VehiclePaymentResult {
        lodbod_payment_reference_id: payload.lodbod_payment_reference_id.clone(),
        transaction_id: payload.transaction_id.clone(),
        vehicle_id: payload.vehicle_id.clone(),
        status: "SUCCESS".to_string(),
        billing_id: Some(billing_id.clone()),
        receipt_number: Some(receipt_number.clone()),
        receipt_status: Some("GENERATING_RECEIPT".to_string()),
        receipt_url: None,
        processed_at: Some(processed_at.clone()),
        reason_code: None,
        message: None,
        duplicate: false,
    };

    crate::log::add_log(crate::log::BillLogEntry {
        id: crate::log::generate_log_id(),
        action: crate::log::ActionType::Create,
        bill_id: created_id,
        performed_by: actor.email.clone(),
        performed_at: Utc::now().to_rfc3339(),
        previous_state: None,
        new_state: bill_after_state.clone(),
        details: Some(format!(
            "Created bill {} via Lodbod payment {} ({} {}, receipt {})",
            created_id,
            payload.lodbod_payment_reference_id,
            resolved_payment_method,
            payload.transaction_id,
            receipt_number
        )),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });

    record_lodbod_audit_and_log(LodbodAuditRecord {
        req: Some(&req),
        actor: &actor,
        audit_action: crate::audit::AuditAction::Payment,
        log_action: crate::log::ResourceActionKind::Create,
        outcome_override: Some(crate::audit::AuditOutcome::Success),
        status_code: StatusCode::CREATED.as_u16(),
        started_at,
        resource_name: "BillResource",
        resource_id: Some(created_id.to_string()),
        summary: format!(
            "Processed Lodbod vehicle payment {} for vehicle {} (Bill {})",
            payload.lodbod_payment_reference_id, payload.vehicle_id, created_id
        ),
        before_state: None,
        after_state: bill_after_state.clone(),
        branch_override: effective_branch.clone(),
        request_id_override: Some(req_id.clone()),
        method_override: None,
        path_override: None,
        metadata: Some(serde_json::json!({
            "integration": "lodbod",
            "lodbodPaymentReferenceId": payload.lodbod_payment_reference_id,
            "transactionId": payload.transaction_id,
            "paymentGateway": canonical_gateway,
            "paymentMethod": resolved_payment_method,
            "vehicleId": payload.vehicle_id,
            "vehicleNumber": payload.vehicle_number,
            "receiptNumber": generating_result.receipt_number,
            "paidAmount": payload.paid_amount,
        })),
    });

    get_idempotency_store()
        .write()
        .unwrap()
        .insert(idempotency_key.clone(), (payload.clone(), generating_result.clone()));

    let bill_before_pdf = bill_after_state.clone();
    let req_id_bg = req_id.clone();
    let actor_bg = actor.clone();
    let branch_bg = effective_branch.clone();
    let lodbod_ref_bg = payload.lodbod_payment_reference_id.clone();
    let tx_bg = payload.transaction_id.clone();
    let vehicle_id_bg = payload.vehicle_id.clone();
    let receipt_num_bg = receipt_number.clone();
    let bill_for_webhook = db_res_with_id;
    let pdf_started_at = std::time::Instant::now();

    let job = PdfRenderJob {
        job_id: format!("pdf-{}-{}", created_id, Utc::now().timestamp_nanos_opt().unwrap_or(0)),
        bill_id: created_id,
        billing_id,
        lodbod_payment_reference_id: payload.lodbod_payment_reference_id.clone(),
        esewa_transaction_id: payload.transaction_id.clone(),
        vehicle_id: payload.vehicle_id.clone(),
        vehicle_number: payload.vehicle_number.clone(),
        sangh_branch: resolved_branch.or_else(|| payload.sangh_branch.clone()),
        receipt_number,
        paid_amount: payload.paid_amount.clone(),
        currency: payload.currency.clone(),
        processed_at,
        bill_payload: bill_after_state.unwrap_or_else(|| serde_json::json!({})),
    };

    let (sse_tx, sse_rx) = tokio::sync::oneshot::channel::<(&'static str, VehiclePaymentResult)>();

    match get_pdf_broker().publish(job) {
        Ok(sub) => {
            let s_data_bg = s_data.get_ref().clone();
            let idemp_key_bg = idempotency_key;
            let payload_bg = payload;
            let base_res_bg = generating_result.clone();
            tokio::spawn(async move {
                let Some(event) = sub.recv().await else {
                    let mut failed_res = base_res_bg;
                    failed_res.receipt_status = Some("FAILED".to_string());
                    failed_res.message = Some("PDF worker channel closed".to_string());
                    dispatch_bill_payment_webhook(
                        &s_data_bg,
                        &bill_for_webhook,
                        LODBOD_EVENT_PAYMENT_RECORDED,
                        true,
                    )
                    .await;
                    record_lodbod_audit_and_log(LodbodAuditRecord {
                        req: None,
                        actor: &actor_bg,
                        audit_action: crate::audit::AuditAction::Update,
                        log_action: crate::log::ResourceActionKind::Update,
                        outcome_override: Some(crate::audit::AuditOutcome::Failure),
                        status_code: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                        started_at: pdf_started_at,
                        resource_name: "BillResource",
                        resource_id: Some(created_id.to_string()),
                        summary: format!(
                            "Lodbod receipt PDF generation failed for Bill {} (ref={}): worker channel closed",
                            created_id, lodbod_ref_bg
                        ),
                        before_state: bill_before_pdf,
                        after_state: None,
                        branch_override: branch_bg,
                        request_id_override: Some(req_id_bg),
                        method_override: Some("POST"),
                        path_override: Some("/api/integrations/lodbod/v1/payments/vehicle-receipts"),
                        metadata: Some(serde_json::json!({
                            "integration": "lodbod",
                            "receiptStatus": "FAILED",
                            "lodbodPaymentReferenceId": lodbod_ref_bg,
                            "transactionId": tx_bg,
                            "vehicleId": vehicle_id_bg,
                            "receiptNumber": receipt_num_bg,
                        })),
                    });
                    let _ = sse_tx.send(("receipt_failed", failed_res));
                    return;
                };

                let (event_name, final_res) = match event.status {
                    PdfRenderStatus::Generated => {
                        let mut res = base_res_bg;
                        res.receipt_status = Some("GENERATED".to_string());
                        res.receipt_url = event.receipt_url.clone();
                        ("receipt_generated", res)
                    }
                    PdfRenderStatus::Failed | PdfRenderStatus::GeneratingReceipt => {
                        let mut res = base_res_bg;
                        res.receipt_status = Some("FAILED".to_string());
                        res.receipt_url = None;
                        res.message = event.error;
                        ("receipt_failed", res)
                    }
                };

                let updated_resource = {
                    let mut cache = s_data_bg.cache.write().await;
                    if let Some(existing_ref) = cache.read_ref(ResourceName::BillResource, created_id)
                    {
                        let mut updated = existing_ref.clone();
                        if let Some(Value::Object(ref mut map)) = updated.inner_content {
                            map.insert(
                                "receiptStatus".to_string(),
                                Value::String(
                                    final_res
                                        .receipt_status
                                        .clone()
                                        .unwrap_or_else(|| "GENERATED".to_string()),
                                ),
                            );
                            if let Some(ref url) = final_res.receipt_url {
                                map.insert("receiptUrl".to_string(), Value::String(url.clone()));
                            }
                        }
                        cache.write(ResourceName::BillResource, created_id, updated.clone());
                        Some(updated)
                    } else {
                        None
                    }
                };

                if let Some(ref updated) = updated_resource {
                    let _ = s_data_bg
                        .db
                        .update_resource(ResourceName::BillResource, created_id, updated)
                        .await;
                }

                // Dispatch Lodbod webhook now that receiptStatus & receiptUrl are persisted.
                let webhook_bill = updated_resource.as_ref().unwrap_or(&bill_for_webhook);
                dispatch_bill_payment_webhook(
                    &s_data_bg,
                    webhook_bill,
                    LODBOD_EVENT_PAYMENT_RECORDED,
                    true,
                )
                .await;

                let pdf_status_code = if matches!(event.status, PdfRenderStatus::Generated) {
                    StatusCode::OK.as_u16()
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR.as_u16()
                };
                let pdf_outcome = if pdf_status_code == StatusCode::OK.as_u16() {
                    crate::audit::AuditOutcome::Success
                } else {
                    crate::audit::AuditOutcome::Failure
                };
                record_lodbod_audit_and_log(LodbodAuditRecord {
                    req: None,
                    actor: &actor_bg,
                    audit_action: crate::audit::AuditAction::Update,
                    log_action: crate::log::ResourceActionKind::Update,
                    outcome_override: Some(pdf_outcome),
                    status_code: pdf_status_code,
                    started_at: pdf_started_at,
                    resource_name: "BillResource",
                    resource_id: Some(created_id.to_string()),
                    summary: format!(
                        "Lodbod receipt PDF {} for Bill {} (ref={})",
                        final_res.receipt_status.as_deref().unwrap_or("UNKNOWN"),
                        created_id,
                        lodbod_ref_bg
                    ),
                    before_state: bill_before_pdf,
                    after_state: updated_resource.as_ref().and_then(|u| u.inner_content.clone()),
                    branch_override: branch_bg,
                    request_id_override: Some(req_id_bg),
                    method_override: Some("POST"),
                    path_override: Some("/api/integrations/lodbod/v1/payments/vehicle-receipts"),
                    metadata: Some(serde_json::json!({
                        "integration": "lodbod",
                        "receiptStatus": final_res.receipt_status,
                        "receiptUrl": final_res.receipt_url,
                        "lodbodPaymentReferenceId": lodbod_ref_bg,
                        "transactionId": tx_bg,
                        "vehicleId": vehicle_id_bg,
                        "receiptNumber": receipt_num_bg,
                    })),
                });

                get_idempotency_store()
                    .write()
                    .unwrap()
                    .insert(idemp_key_bg, (payload_bg, final_res.clone()));

                let _ = sse_tx.send((event_name, final_res));
            });
        }
        Err(err) => {
            let mut failed_res = generating_result.clone();
            failed_res.receipt_status = Some("FAILED".to_string());
            failed_res.message = Some(err.clone());
            dispatch_bill_payment_webhook(
                &s_data,
                &bill_for_webhook,
                LODBOD_EVENT_PAYMENT_RECORDED,
                true,
            )
            .await;
            record_lodbod_audit_and_log(LodbodAuditRecord {
                req: None,
                actor: &actor_bg,
                audit_action: crate::audit::AuditAction::Update,
                log_action: crate::log::ResourceActionKind::Update,
                outcome_override: Some(crate::audit::AuditOutcome::Failure),
                status_code: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                started_at: pdf_started_at,
                resource_name: "BillResource",
                resource_id: Some(created_id.to_string()),
                summary: format!(
                    "Lodbod receipt PDF publish failed for Bill {} (ref={}): {}",
                    created_id, lodbod_ref_bg, err
                ),
                before_state: bill_before_pdf,
                after_state: None,
                branch_override: branch_bg,
                request_id_override: Some(req_id_bg),
                method_override: Some("POST"),
                path_override: Some("/api/integrations/lodbod/v1/payments/vehicle-receipts"),
                metadata: Some(serde_json::json!({
                    "integration": "lodbod",
                    "receiptStatus": "FAILED",
                    "error": err,
                    "lodbodPaymentReferenceId": lodbod_ref_bg,
                    "transactionId": tx_bg,
                    "vehicleId": vehicle_id_bg,
                    "receiptNumber": receipt_num_bg,
                })),
            });
            let _ = sse_tx.send(("receipt_failed", failed_res));
        }
    }

    enum PaymentSsePhase {
        EmitGenerating(Option<(VehiclePaymentResult, tokio::sync::oneshot::Receiver<(&'static str, VehiclePaymentResult)>)>),
        AwaitGenerated(Option<tokio::sync::oneshot::Receiver<(&'static str, VehiclePaymentResult)>>),
        Done,
    }

    let req_id_stream = req_id.clone();
    let initial_phase = PaymentSsePhase::EmitGenerating(Some((generating_result, sse_rx)));

    let sse_stream = stream::unfold(initial_phase, move |phase| {
        let req_id = req_id_stream.clone();
        async move {
            match phase {
                PaymentSsePhase::EmitGenerating(mut opt) => {
                    let (gen_res, rx) = opt.take()?;
                    let data_json = serde_json::to_string(&ApiResponse {
                        success: true,
                        data: gen_res,
                        request_id: req_id,
                    })
                    .unwrap_or_else(|_| "{}".to_string());
                    let chunk = format!(
                        "id: 1\nevent: generating_receipt\ndata: {data_json}\n\n"
                    );
                    Some((
                        Ok::<web::Bytes, actix_web::Error>(web::Bytes::from(chunk)),
                        PaymentSsePhase::AwaitGenerated(Some(rx)),
                    ))
                }
                PaymentSsePhase::AwaitGenerated(mut opt) => {
                    let rx = opt.take()?;
                    let (event_name, final_res) = match rx.await {
                        Ok(pair) => pair,
                        Err(_) => return None,
                    };
                    let data_json = serde_json::to_string(&ApiResponse {
                        success: true,
                        data: final_res,
                        request_id: req_id,
                    })
                    .unwrap_or_else(|_| "{}".to_string());
                    let chunk = format!("id: 2\nevent: {event_name}\ndata: {data_json}\n\n");
                    Some((
                        Ok::<web::Bytes, actix_web::Error>(web::Bytes::from(chunk)),
                        PaymentSsePhase::Done,
                    ))
                }
                PaymentSsePhase::Done => None,
            }
        }
    });

    HttpResponse::Created()
        .insert_header((header::CONTENT_TYPE, "text/event-stream; charset=utf-8"))
        .insert_header((header::CACHE_CONTROL, "no-cache, no-store, no-transform"))
        .insert_header((header::CONTENT_ENCODING, "identity"))
        .insert_header(("X-Accel-Buffering", "no"))
        .streaming(sse_stream)
}

fn compute_overall_payment_status(vehicles: &[PaymentStatusVehicleItem]) -> &'static str {
    let mut has_success = false;
    let mut has_recon = false;
    for v in vehicles {
        if v.status == "SUCCESS" {
            has_success = true;
        } else if v.status == "RECONCILIATION_REQUIRED" {
            has_recon = true;
        }
        if has_success && has_recon {
            break;
        }
    }

    if has_success && has_recon {
        "PARTIALLY_RECONCILED"
    } else if has_recon {
        "RECONCILIATION_REQUIRED"
    } else {
        "SUCCESS"
    }
}

fn extract_bill_status_item(bill: &DatabaseResource, inner: &Value) -> PaymentStatusVehicleItem {
    let vehicle_id = inner
        .get("vehicle")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let billing_id = bill.id.map(|id| format!("BILL-{}", id));
    let receipt_number = inner
        .get("receiptNumber")
        .and_then(Value::as_str)
        .map(String::from);
    let receipt_status = inner
        .get("receiptStatus")
        .and_then(Value::as_str)
        .map(String::from)
        .unwrap_or_else(|| "GENERATED".to_string());
    let receipt_url = inner
        .get("receiptUrl")
        .or_else(|| inner.get("receipt_url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(resolve_public_asset_url);

    PaymentStatusVehicleItem {
        vehicle_id,
        status: "SUCCESS".to_string(),
        billing_id,
        receipt_number,
        receipt_status: Some(receipt_status),
        receipt_url,
    }
}

fn push_recon_status_item(
    tx_id: &mut String,
    vehicles: &mut Vec<PaymentStatusVehicleItem>,
    item: &VehiclePaymentResult,
) {
    if tx_id.is_empty() {
        tx_id.clone_from(&item.transaction_id);
    }
    vehicles.push(PaymentStatusVehicleItem {
        vehicle_id: item.vehicle_id.clone(),
        status: item.status.clone(),
        billing_id: item.billing_id.clone(),
        receipt_number: item.receipt_number.clone(),
        receipt_status: item.receipt_status.clone(),
        receipt_url: item.receipt_url.clone(),
    });
}

/// API 3: Get payment/receipt status
/// GET /api/integrations/lodbod/v1/payments/{lodbodPaymentReferenceId}/vehicle-receipts
///
pub async fn get_payment_receipt_status(
    req: HttpRequest,
    path: web::Path<String>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    if let Err(err) = authenticate_lodbod_request(&req) {
        let actor = resolve_lodbod_actor(&req, false);
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::AccessDenied,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: None,
            status_code: StatusCode::UNAUTHORIZED.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: None,
            summary: format!("Unauthorized Lodbod receipt status request: {}", err.error.message),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(err.request_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": err.error.code,
            })),
        });
        return HttpResponse::build(StatusCode::UNAUTHORIZED).json(err);
    }
    let actor = resolve_lodbod_actor(&req, true);
    let req_id = extract_request_id(&req);

    let lodbod_payment_reference_id = path.into_inner();

    if lodbod_payment_reference_id.trim().eq_ignore_ascii_case("all") {
        let mut grouped: HashMap<String, (String, Vec<PaymentStatusVehicleItem>)> = HashMap::new();

        {
            let cache = s_data.cache.read().await;
            if let Some(bills_map) = cache.cache.get(&ResourceName::BillResource) {
                for bill in bills_map.values() {
                    let Some(inner) = &bill.inner_content else {
                        continue;
                    };
                    let Some(ref_id) = inner
                        .get("lodbodPaymentReferenceId")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };

                    let entry = grouped
                        .entry(ref_id.to_string())
                        .or_insert_with(|| (String::new(), Vec::new()));
                    if entry.0.is_empty() {
                        if let Some(tx) = extract_bill_transaction_id(inner) {
                            entry.0 = tx;
                        }
                    }
                    entry.1.push(extract_bill_status_item(bill, inner));
                }
            }
        }

        {
            let recon_store = get_reconciliation_store().read().unwrap();
            for (ref_id, recons) in recon_store.iter() {
                if ref_id.trim().is_empty() {
                    continue;
                }
                let entry = grouped
                    .entry(ref_id.clone())
                    .or_insert_with(|| (String::new(), Vec::with_capacity(recons.len())));
                for item in recons {
                    push_recon_status_item(&mut entry.0, &mut entry.1, item);
                }
            }
        }

        let mut all_statuses: Vec<PaymentStatusResponseData> = grouped
            .into_iter()
            .map(|(ref_id, (transaction_id, vehicles))| {
                let overall_status = compute_overall_payment_status(&vehicles).to_string();
                PaymentStatusResponseData {
                    lodbod_payment_reference_id: ref_id,
                    transaction_id,
                    overall_status,
                    vehicles,
                }
            })
            .collect();
        all_statuses.sort_by(|a, b| a.lodbod_payment_reference_id.cmp(&b.lodbod_payment_reference_id));

        {
            let mut missing_ids: Vec<i32> = Vec::new();
            let mut seen: HashSet<i32> = HashSet::new();
            for st in &all_statuses {
                for item in &st.vehicles {
                    let has_url = item
                        .receipt_url
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty());
                    if item.status == "SUCCESS" && !has_url {
                        if let Some(bill_id) = item
                            .billing_id
                            .as_deref()
                            .and_then(parse_lodbod_billing_id)
                        {
                            if seen.insert(bill_id) {
                                missing_ids.push(bill_id);
                            }
                        }
                    }
                }
            }
            if !missing_ids.is_empty() {
                let resolved = resolve_missing_receipt_urls_batch(&s_data, missing_ids).await;
                if !resolved.is_empty() {
                    for st in &mut all_statuses {
                        for item in &mut st.vehicles {
                            let has_url = item
                                .receipt_url
                                .as_deref()
                                .is_some_and(|s| !s.trim().is_empty());
                            if item.status == "SUCCESS" && !has_url {
                                if let Some(bill_id) = item
                                    .billing_id
                                    .as_deref()
                                    .and_then(parse_lodbod_billing_id)
                                {
                                    if let Some(url) = resolved.get(&bill_id) {
                                        item.receipt_url = Some(url.clone());
                                        item.receipt_status = Some("GENERATED".to_string());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Read,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: Some(crate::audit::AuditOutcome::Success),
            status_code: StatusCode::OK.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: Some("all".to_string()),
            summary: format!(
                "Lodbod receipt status lookup for all ({} references)",
                all_statuses.len()
            ),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "referenceCount": all_statuses.len(),
            })),
        });

        return HttpResponse::Ok().json(ApiResponse {
            success: true,
            data: all_statuses,
            request_id: req_id,
        });
    }

    let mut found_vehicles = Vec::new();
    let mut tx_id = String::new();

    // 1. Check generated bills in cache without allocating an intermediate Vec
    {
        let cache = s_data.cache.read().await;
        if let Some(bills_map) = cache.cache.get(&ResourceName::BillResource) {
            for bill in bills_map.values() {
                if let Some(inner) = &bill.inner_content {
                    if let Some(ref_id) = inner.get("lodbodPaymentReferenceId").and_then(Value::as_str) {
                        if ref_id == lodbod_payment_reference_id {
                            if tx_id.is_empty() {
                                if let Some(tx) = extract_bill_transaction_id(inner) {
                                    tx_id = tx;
                                }
                            }
                            found_vehicles.push(extract_bill_status_item(bill, inner));
                        }
                    }
                }
            }
        }
    }

    // 2. Check reconciliation store
    {
        let recon_store = get_reconciliation_store().read().unwrap();
        if let Some(recons) = recon_store.get(&lodbod_payment_reference_id) {
            found_vehicles.reserve(recons.len());
            for item in recons {
                push_recon_status_item(&mut tx_id, &mut found_vehicles, item);
            }
        }
    }

    if found_vehicles.is_empty() {
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::Read,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: Some(crate::audit::AuditOutcome::Failure),
            status_code: StatusCode::NOT_FOUND.as_u16(),
            started_at,
            resource_name: "BillResource",
            resource_id: Some(lodbod_payment_reference_id.clone()),
            summary: format!(
                "Lodbod receipt status not found for payment reference {}",
                lodbod_payment_reference_id
            ),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(req_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": "PAYMENT_NOT_FOUND",
                "lodbodPaymentReferenceId": lodbod_payment_reference_id,
            })),
        });
        return HttpResponse::NotFound().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "PAYMENT_NOT_FOUND".to_string(),
                message: format!("No records found for payment reference: {}", lodbod_payment_reference_id),
                details: vec![],
            },
            request_id: req_id,
        });
    }

    backfill_missing_status_receipt_urls(&s_data, &mut found_vehicles).await;

    let overall_status = compute_overall_payment_status(&found_vehicles);

    record_lodbod_audit_and_log(LodbodAuditRecord {
        req: Some(&req),
        actor: &actor,
        audit_action: crate::audit::AuditAction::Read,
        log_action: crate::log::ResourceActionKind::Read,
        outcome_override: Some(crate::audit::AuditOutcome::Success),
        status_code: StatusCode::OK.as_u16(),
        started_at,
        resource_name: "BillResource",
        resource_id: Some(lodbod_payment_reference_id.clone()),
        summary: format!(
            "Lodbod receipt status lookup for {} ({}, {} vehicle(s))",
            lodbod_payment_reference_id,
            overall_status,
            found_vehicles.len()
        ),
        before_state: None,
        after_state: None,
        branch_override: None,
        request_id_override: Some(req_id.clone()),
        method_override: None,
        path_override: None,
        metadata: Some(serde_json::json!({
            "integration": "lodbod",
            "lodbodPaymentReferenceId": lodbod_payment_reference_id,
            "transactionId": tx_id,
            "overallStatus": overall_status,
            "vehicleCount": found_vehicles.len(),
        })),
    });

    HttpResponse::Ok().json(ApiResponse {
        success: true,
        data: PaymentStatusResponseData {
            lodbod_payment_reference_id,
            transaction_id: tx_id,
            overall_status: overall_status.to_string(),
            vehicles: found_vehicles,
        },
        request_id: req_id,
    })
}

/// GET /api/integrations/lodbod/v1/sangh-branches
/// Returns all tenant SanghBranches that have at least one valid active BILLING_RULE,
/// along with their resolved public logo URLs.
pub async fn get_valid_billing_sangh_branches(
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    if let Err(err) = authenticate_lodbod_request(&req) {
        let actor = resolve_lodbod_actor(&req, false);
        record_lodbod_audit_and_log(LodbodAuditRecord {
            req: Some(&req),
            actor: &actor,
            audit_action: crate::audit::AuditAction::AccessDenied,
            log_action: crate::log::ResourceActionKind::Read,
            outcome_override: None,
            status_code: StatusCode::UNAUTHORIZED.as_u16(),
            started_at,
            resource_name: "BillingRuleResource",
            resource_id: None,
            summary: format!(
                "Unauthorized Lodbod sangh-branches request: {}",
                err.error.message
            ),
            before_state: None,
            after_state: None,
            branch_override: None,
            request_id_override: Some(err.request_id.clone()),
            method_override: None,
            path_override: None,
            metadata: Some(serde_json::json!({
                "integration": "lodbod",
                "code": err.error.code,
            })),
        });
        return HttpResponse::build(StatusCode::UNAUTHORIZED).json(err);
    }
    let actor = resolve_lodbod_actor(&req, true);
    let req_id = extract_request_id(&req);

    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::BillingRuleResource,
            ResourceName::SettingResource,
            ResourceName::BranchResource,
            ResourceName::BillingEntityResource,
        ],
    )
    .await;

    let mut items: Vec<LodbodSanghBranchItem> = {
        let cache = s_data.cache.read().await;
        let default_sangh = crate::settings::resolve_tqms_sangh_branch_from_cache(&cache)
            .unwrap_or_else(|| REQUIRED_STHANIYA_BRANCH.to_string());
        let billing_rules = cache
            .read_all(ResourceName::BillingRuleResource)
            .unwrap_or_default();
        let all_settings = cache
            .read_all(ResourceName::SettingResource)
            .unwrap_or_default();
        let all_billing_entities = cache
            .read_all(ResourceName::BillingEntityResource)
            .unwrap_or_default();
        let all_branches = cache
            .read_all(ResourceName::BranchResource)
            .unwrap_or_default();
        let derived = cache.derived_snapshot();

        collect_valid_billing_rule_sangh_branches(&billing_rules, &default_sangh)
            .into_iter()
            .map(|(slug, fallback_display, active_billing_rules_count)| {
                let sangh_branch = derived
                    .known_branches
                    .tenant_display_by_slug
                    .get(&slug)
                    .cloned()
                    .unwrap_or(fallback_display);
                let logo_url = resolve_sangh_logo_url(
                    &all_settings,
                    &all_billing_entities,
                    &all_branches,
                    &billing_rules,
                    &[sangh_branch.as_str(), slug.as_str()],
                );
                LodbodSanghBranchItem {
                    sangh_branch,
                    slug,
                    logo_url,
                    active_billing_rules_count,
                }
            })
            .collect()
    };

    items.sort_by(|a, b| {
        a.sangh_branch
            .to_ascii_lowercase()
            .cmp(&b.sangh_branch.to_ascii_lowercase())
            .then_with(|| a.slug.cmp(&b.slug))
    });

    let branch_names: Vec<String> = items.iter().map(|i| i.sangh_branch.clone()).collect();
    record_lodbod_audit_and_log(LodbodAuditRecord {
        req: Some(&req),
        actor: &actor,
        audit_action: crate::audit::AuditAction::Read,
        log_action: crate::log::ResourceActionKind::Read,
        outcome_override: Some(crate::audit::AuditOutcome::Success),
        status_code: StatusCode::OK.as_u16(),
        started_at,
        resource_name: "BillingRuleResource",
        resource_id: None,
        summary: format!(
            "Lodbod valid billing sangh-branches lookup ({} branch(es))",
            items.len()
        ),
        before_state: None,
        after_state: None,
        branch_override: None,
        request_id_override: Some(req_id.clone()),
        method_override: None,
        path_override: None,
        metadata: Some(serde_json::json!({
            "integration": "lodbod",
            "count": items.len(),
            "sanghBranches": branch_names,
        })),
    });

    HttpResponse::Ok().json(ApiResponse {
        success: true,
        data: items,
        request_id: req_id,
    })
}

// =========================================================================
// 5. Standard Bill CRUD & Rollback Functionalities
// =========================================================================

enum CreateBillRuleError {
    BranchUnavailable,
    DuplicateBill(i32),
    ValidityPeriodOverlap(ValidityOverlapError),
    OutstandingPreviousPeriods(Vec<PaymentSequenceViolation>),
    FiscalYearDenied(crate::settings::FiscalYearBillingAccessResult),
    LinkedFeeDuplicate(Vec<String>),
    LinkedFeeMissing(Vec<crate::settings::MissingLinkedFee>),
    VehicleBlacklisted {
        reason: Option<String>,
        matched_via: String,
    },
    VehicleVersionConflict {
        current_version: i64,
        expected_version: i64,
    },
    ReconciliationRequired {
        vehicle_uid: String,
        diff_count: usize,
    },
}

#[cold]
#[inline(never)]
fn build_create_bill_rule_error_response(
    err: CreateBillRuleError,
    req: &HttpRequest,
    started_at: std::time::Instant,
    after_state: Option<Value>,
) -> HttpResponse {
    let req_id = extract_request_id(req);
    let resp = match err {
        CreateBillRuleError::BranchUnavailable => branch_unavailable_response(req_id.clone()),
        CreateBillRuleError::FiscalYearDenied(fy_access) => {
            HttpResponse::Forbidden().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: fy_access.code,
                    message: fy_access.reason,
                    details: vec![],
                },
                request_id: req_id.clone(),
            })
        }
        CreateBillRuleError::LinkedFeeDuplicate(fee_ids) => {
            HttpResponse::Conflict().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "LINKED_FEE_ALREADY_PAID_IN_FISCAL_YEAR".to_string(),
                    message:
                        "Linked fee is restricted to once per fiscal year and was already paid"
                            .to_string(),
                    details: fee_ids,
                },
                request_id: req_id.clone(),
            })
        }
        CreateBillRuleError::LinkedFeeMissing(missing) => {
            let details: Vec<String> = missing
                .iter()
                .map(|m| {
                    format!(
                        "FeeHead {} requires linked FeeHead {}",
                        m.source_fee_head_id, m.linked_fee_head_id
                    )
                })
                .collect();
            HttpResponse::BadRequest().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "LINKED_FEE_REQUIRED".to_string(),
                    message: "One or more linked fees are required for the selected fee heads"
                        .to_string(),
                    details,
                },
                request_id: req_id.clone(),
            })
        }
        CreateBillRuleError::DuplicateBill(existing_id) => {
            HttpResponse::Conflict().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "DUPLICATE_BILL".to_string(),
                    message: "A bill for the same vehicle, date, and payment already exists"
                        .to_string(),
                    details: vec![format!("Duplicate of existing bill ID {}", existing_id)],
                },
                request_id: req_id.clone(),
            })
        }
        CreateBillRuleError::ValidityPeriodOverlap(overlap) => {
            HttpResponse::Conflict().json(serde_json::json!({
                "success": false,
                "code": "VALIDITY_PERIOD_OVERLAP",
                "message": overlap.message,
                "existingValidUntil": overlap.existing_valid_until,
                "requestedPeriodEnd": overlap.requested_period_end,
                "requestId": req_id,
            }))
        }
        CreateBillRuleError::OutstandingPreviousPeriods(violations) => {
            let details = format_sequence_violation_details(&violations);
            HttpResponse::BadRequest().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "OUTSTANDING_PREVIOUS_PERIODS".to_string(),
                    message: "Previous outstanding monthly payments must be cleared before paying for later months (pass forced=true to override)".to_string(),
                    details,
                },
                request_id: req_id.clone(),
            })
        }
        CreateBillRuleError::VehicleBlacklisted {
            reason,
            matched_via,
        } => HttpResponse::Conflict().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "VEHICLE_BLACKLISTED".to_string(),
                message: "Cannot create bill for a blacklisted vehicle".to_string(),
                details: vec![format!(
                    "Matched via {}{}",
                    matched_via,
                    reason.map(|r| format!(": {r}")).unwrap_or_default()
                )],
            },
            request_id: req_id.clone(),
        }),
        CreateBillRuleError::VehicleVersionConflict {
            current_version,
            expected_version,
        } => HttpResponse::Conflict().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "VERSION_CONFLICT".to_string(),
                message: "VehicleResource version changed before billing commit".to_string(),
                details: vec![format!(
                    "expectedVehicleResourceVersion={expected_version}, currentVersion={current_version}"
                )],
            },
            request_id: req_id.clone(),
        }),
        CreateBillRuleError::ReconciliationRequired {
            vehicle_uid,
            diff_count,
        } => HttpResponse::build(StatusCode::PRECONDITION_REQUIRED).json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "RECONCILIATION_REQUIRED".to_string(),
                message:
                    "Vehicle has unresolved TQMS diffs and strict reconciliation billing gate is active"
                        .to_string(),
                details: vec![format!("vehicleUid={vehicle_uid}, diffs={diff_count}")],
            },
            request_id: req_id.clone(),
        }),
    };
    let status_code = resp.status().as_u16();
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(req),
        category: crate::audit::AuditCategory::Billing,
        action: if status_code == StatusCode::FORBIDDEN.as_u16() {
            crate::audit::AuditAction::AccessDenied
        } else {
            crate::audit::AuditAction::Create
        },
        status_code,
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        summary: format!("Bill creation rejected with HTTP {}", status_code),
        after_state,
        request_id_override: Some(req_id),
        ..Default::default()
    });
    resp
}

#[cold]
#[inline(never)]
fn create_bill_db_error_response(
    req: &HttpRequest,
    started_at: std::time::Instant,
    err: impl std::fmt::Debug,
    after_state: Option<Value>,
) -> HttpResponse {
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::Create,
        status_code: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        summary: format!("Failed to create bill: {:?}", err),
        after_state,
        ..Default::default()
    });
    HttpResponse::InternalServerError().body(format!("Failed to create bill: {:?}", err))
}

/// Create a new bill resource
/// POST /api/v1/bills/create
pub async fn create_bill(
    db_resource: web::Json<DatabaseResource>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let mut resource = db_resource.into_inner();
    resource.resource_name = Some(ResourceName::BillResource);

    let req_branch_id = resource
        .inner_content
        .as_ref()
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| crate::permissions::extract_branch_id_from_req(&req));
    let perm_check = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "BillResource",
        crate::permissions::action::CREATE,
        req_branch_id,
    )
    .await;
    if let Some(denied_body) = perm_check.denied_body() {
        return api_forbidden_from_body("PERMISSION_DENIED", denied_body, &req);
    }
    let create_audit_required = match perm_check {
        crate::permissions::PermissionCheckOutcome::Allowed { audit_required, .. } => {
            audit_required
        }
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => true,
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
    };

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut resource) {
        let req_b = narayani_core::extract_sangh_branch_from_resource(&resource);
        let denied = crate::permissions::build_tenant_denied_body(
            &msg,
            Some("BillResource"),
            Some(crate::permissions::action::CREATE),
            req_b,
            Vec::new(),
            false,
        );
        return api_forbidden_from_body("TENANT_FORBIDDEN", denied, &req);
    }

    normalize_bill_payment_method_on_resource(&mut resource);

    if let Err(msg) = validate_bill_payload_non_empty(resource.inner_content.as_ref()) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "success": false,
            "code": "INVALID_BILL_PAYLOAD",
            "message": msg,
            "requestId": extract_request_id(&req),
        }));
    }

    if let Some(ref mut candidate_inner) = resource.inner_content {
        let (cand_vid, cand_vnum) = extract_bill_vehicle_identity(candidate_inner);
        let req_branch = extract_bill_sangh_branch(candidate_inner);
        let forced = parse_forced_query_param(&req).unwrap_or(false);

        crate::views::ensure_reports_fresh_if_needed(&s_data).await;

        enum BillingRulesSnapshot {
            Indexed(Arc<narayani_storage::DerivedReadIndexes>),
            Fallback(Vec<DatabaseResource>),
        }

        struct CreateBillSnapshot {
            rules: BillingRulesSnapshot,
            hist_vids: HashSet<String>,
            hist_norms: HashSet<String>,
            candidate_bills: Vec<DatabaseResource>,
            app_settings: Option<crate::settings::AppSettings>,
            current_fy_start: i32,
            settings_rows: Vec<DatabaseResource>,
        }

        let snap_or_err: Result<CreateBillSnapshot, CreateBillRuleError> = {
            let cache = s_data.cache.read().await;
            match resolve_and_validate_cached_vehicle_branch(
                &cache,
                &cand_vid,
                &cand_vnum,
                req_branch.as_deref(),
            ) {
                Err(_) => Err(CreateBillRuleError::BranchUnavailable),
                Ok((_, resolved_branch)) => {
                    if req_branch.is_none() {
                        if let Some(branch) = resolved_branch {
                            candidate_inner["sanghBranch"] = Value::String(branch);
                        }
                    }

                    let mut gate_err: Option<CreateBillRuleError> =
                        match crate::vehicle_reconciliation::check_vehicle_gate_for_bill(
                            &cache,
                            &tenant_ctx,
                            candidate_inner,
                        ) {
                            Ok(()) => None,
                            Err(crate::vehicle_reconciliation::CreateBillVehicleGateError::Blacklisted {
                                reason,
                                matched_via,
                            }) => Some(CreateBillRuleError::VehicleBlacklisted { reason, matched_via }),
                            Err(
                                crate::vehicle_reconciliation::CreateBillVehicleGateError::VersionConflict {
                                    current_version,
                                    expected_version,
                                },
                            ) => Some(CreateBillRuleError::VehicleVersionConflict {
                                current_version,
                                expected_version,
                            }),
                            Err(
                                crate::vehicle_reconciliation::CreateBillVehicleGateError::ReconciliationRequired {
                                    vehicle_uid,
                                    diff_count,
                                },
                            ) => Some(CreateBillRuleError::ReconciliationRequired {
                                vehicle_uid,
                                diff_count,
                            }),
                        };

                    if let Some(err) = gate_err.take() {
                        Err(err)
                    } else {
                        let derived = cache.derived_snapshot();
                        let cand_norm_global = normalize_vehicle_number(&cand_vnum);
                        let (hv, hn, hist_uids, hist_db_ids) =
                            if !cache.is_history_dirty() && cand_vid.trim().is_empty() {
                                let cand_uid = candidate_inner
                                    .get("vehicleUid")
                                    .or_else(|| candidate_inner.pointer("/vehicle/vehicleUid"))
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty());
                                let vnum_opt =
                                    (!cand_vnum.trim().is_empty()).then_some(cand_vnum.trim());
                                let (hv, hn, hdb, ruid, _) = derived
                                    .history_search_unscoped
                                    .collect_identities(cand_uid, None, vnum_opt);
                                let mut uids = HashSet::new();
                                if let Some(u) = cand_uid {
                                    uids.insert(u.to_string());
                                }
                                if let Some(u) = ruid {
                                    uids.insert(u);
                                }
                                (hv, hn, uids, hdb)
                            } else {
                                let (hv, hn) =
                                    collect_vehicle_history_identities(&cache, &cand_vid, &cand_vnum);
                                let mut uids = HashSet::new();
                                if let Some(u) = candidate_inner
                                    .get("vehicleUid")
                                    .or_else(|| candidate_inner.pointer("/vehicle/vehicleUid"))
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                {
                                    uids.insert(u.to_string());
                                }
                                (hv, hn, uids, HashSet::new())
                            };

                        let candidate_bills: Vec<DatabaseResource> = cache
                            .cache
                            .get(&ResourceName::BillResource)
                            .map(|bills_map| {
                                if cache.report_index.receipts.len() == bills_map.len() {
                                    let mut lookup_vids = hv.clone();
                                    if !cand_vid.trim().is_empty() {
                                        lookup_vids.insert(cand_vid.trim().to_ascii_lowercase());
                                        lookup_vids.insert(
                                            narayani_core::normalize_ascii_digits(cand_vid.trim())
                                                .to_ascii_lowercase(),
                                        );
                                    }
                                    let mut lookup_norms = hn.clone();
                                    if !cand_vnum.trim().is_empty() {
                                        lookup_norms.insert(cand_vnum.trim().to_string());
                                    }
                                    if !cand_norm_global.is_empty() {
                                        lookup_norms.insert(cand_norm_global.clone());
                                    }
                                    if !lookup_vids.is_empty()
                                        || !lookup_norms.is_empty()
                                        || !hist_uids.is_empty()
                                        || !hist_db_ids.is_empty()
                                    {
                                        let ids = cache.report_index.receipt_ids_for_vehicle_and_uids(
                                            &hist_uids,
                                            &lookup_vids,
                                            &hist_db_ids,
                                            &lookup_norms,
                                        );
                                        return ids
                                            .into_iter()
                                            .filter_map(|id| bills_map.get(&id).cloned())
                                            .collect();
                                    }
                                }
                                bills_map.values().cloned().collect()
                            })
                            .unwrap_or_default();

                        let app_settings =
                            crate::settings::load_settings_for_tenant_from_cache(&cache, &tenant_ctx);
                        let bill_branch = extract_bill_sangh_branch(candidate_inner);
                        let current_fy_start = cache
                            .active_fiscal_year_for_branch(bill_branch.as_deref())
                            .start_year;
                        let settings_rows = if !forced {
                            cache
                                .read_all(ResourceName::SettingResource)
                                .unwrap_or_default()
                                .into_iter()
                                .cloned()
                                .collect()
                        } else {
                            Vec::new()
                        };

                        let rules = if !cache.is_reports_dirty() {
                            BillingRulesSnapshot::Indexed(derived)
                        } else {
                            BillingRulesSnapshot::Fallback(
                                cache
                                    .read_all_scoped(ResourceName::BillingRuleResource, &tenant_ctx)
                                    .unwrap_or_default()
                                    .into_iter()
                                    .cloned()
                                    .collect(),
                            )
                        };

                        Ok(CreateBillSnapshot {
                            rules,
                            hist_vids: hv,
                            hist_norms: hn,
                            candidate_bills,
                            app_settings,
                            current_fy_start,
                            settings_rows,
                        })
                    }
                }
            }
        };

        let validation_err: Option<CreateBillRuleError> = match snap_or_err {
            Err(e) => Some(e),
            Ok(snap) => {
                let mut rule_err: Option<CreateBillRuleError> = None;
                let cand_norm_global = normalize_vehicle_number(&cand_vnum);
                let bill_refs: Vec<&DatabaseResource> = snap.candidate_bills.iter().collect();
                let rule_refs: Vec<&DatabaseResource> = match &snap.rules {
                    BillingRulesSnapshot::Indexed(derived) => derived
                        .billing_rule_index
                        .all_rules
                        .iter()
                        .map(Arc::as_ref)
                        .collect(),
                    BillingRulesSnapshot::Fallback(rules) => rules.iter().collect(),
                };

                if let Some(ref app_settings) = snap.app_settings {
                    let bill_fy_str = candidate_inner
                        .get("fiscalYear")
                        .or_else(|| candidate_inner.get("fiscalYearId"))
                        .and_then(|v| {
                            v.as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(String::from)
                        });

                    if let Some(ref fy) = bill_fy_str {
                        if crate::dashboard_statistics::parse_fiscal_year_start(fy).is_some() {
                            let fy_access = crate::settings::check_fiscal_year_billing_access(
                                &app_settings.fiscal_year,
                                fy,
                                snap.current_fy_start,
                            );
                            if !fy_access.allowed {
                                rule_err = Some(CreateBillRuleError::FiscalYearDenied(fy_access));
                            }
                        }
                    }

                    if rule_err.is_none() && app_settings.billing.linked_fee_rules.enabled {
                        if let Some(items) = candidate_inner.get("items").and_then(Value::as_array)
                        {
                            let requested_fh =
                                crate::settings::extract_requested_fee_head_ids_from_items(
                                    items,
                                    &rule_refs,
                                );
                            let cand_branch = extract_bill_sangh_branch(candidate_inner);
                            let vehicle_bills: Vec<&DatabaseResource> = bill_refs
                                .iter()
                                .copied()
                                .filter(|b| {
                                    b.inner_content.as_ref().is_some_and(|inner| {
                                        if crate::dashboard_statistics::is_bill_ignored(inner) {
                                            return false;
                                        }
                                        let bill_branch = extract_bill_sangh_branch(inner);
                                        let same_branch =
                                            match (cand_branch.as_deref(), bill_branch.as_deref()) {
                                                (Some(cb), Some(eb)) => branch_matches(cb, eb),
                                                (None, None) => true,
                                                _ => false,
                                            };
                                        if !same_branch {
                                            return false;
                                        }
                                        let (b_vid, b_vnum) = extract_bill_vehicle_identity(inner);
                                        (!cand_vid.is_empty() && b_vid == cand_vid)
                                            || (!cand_norm_global.is_empty()
                                                && normalize_vehicle_number(&b_vnum)
                                                    == cand_norm_global)
                                    })
                                })
                                .collect();

                            let linked_eval = crate::settings::evaluate_linked_fee_rules(
                                &app_settings.billing.linked_fee_rules,
                                bill_fy_str.as_deref(),
                                &requested_fh,
                                &vehicle_bills,
                                &rule_refs,
                            );
                            if !linked_eval.duplicate_once_per_fy_fee_heads.is_empty() {
                                rule_err = Some(CreateBillRuleError::LinkedFeeDuplicate(
                                    linked_eval.duplicate_once_per_fy_fee_heads,
                                ));
                            } else if !linked_eval.missing_linked_fee_heads.is_empty() {
                                rule_err = Some(CreateBillRuleError::LinkedFeeMissing(
                                    linked_eval.missing_linked_fee_heads,
                                ));
                            }
                        }
                    }

                    if rule_err.is_none() && candidate_inner.get("vatAmount").is_none() {
                        if let Some(items) = candidate_inner
                            .get("items")
                            .and_then(Value::as_array)
                            .cloned()
                        {
                            let discount = candidate_inner
                                .get("discount")
                                .and_then(Value::as_f64)
                                .unwrap_or(0.0);
                            let vat_res = crate::settings::calculate_vat(
                                &app_settings.billing.vat,
                                &items,
                                discount,
                            );
                            if candidate_inner.get("subtotal").is_none() {
                                candidate_inner["subtotal"] = serde_json::json!(vat_res.subtotal);
                            }
                            if candidate_inner.get("vatRatePct").is_none() {
                                candidate_inner["vatRatePct"] =
                                    serde_json::json!(vat_res.vat_rate_pct);
                            }
                            candidate_inner["vatAmount"] = serde_json::json!(vat_res.vat_amount);
                            if candidate_inner.get("vatBillingEntityIds").is_none() {
                                candidate_inner["vatBillingEntityIds"] =
                                    serde_json::json!(vat_res.vat_billing_entity_ids);
                            }
                            if candidate_inner.get("total").is_none() {
                                candidate_inner["total"] = serde_json::json!(vat_res.total);
                            }
                        }
                    }
                }

                if rule_err.is_none() {
                    if let Some(dup_id) = find_duplicate_bill(candidate_inner, bill_refs.iter().copied())
                        .map(|b| b.id.unwrap_or(0))
                    {
                        rule_err = Some(CreateBillRuleError::DuplicateBill(dup_id));
                    }
                }

                if rule_err.is_none() {
                    // New 1: Hard-block periodic/validity-extending bills overlapping or regressing paid validity.
                    // Never bypassable via ?forced=true.
                    if let Some(overlap) = check_periodic_validity_overlap(
                        candidate_inner,
                        bill_refs.clone(),
                        &snap.hist_vids,
                        &snap.hist_norms,
                    ) {
                        rule_err = Some(CreateBillRuleError::ValidityPeriodOverlap(overlap));
                    }
                }

                if rule_err.is_none() && !forced {
                    let settings_refs: Vec<&DatabaseResource> =
                        snap.settings_rows.iter().collect();
                    if let Err(violations) = validate_monthly_payment_sequence_with_context(
                        candidate_inner,
                        bill_refs,
                        &snap.hist_vids,
                        &snap.hist_norms,
                        &settings_refs,
                        &rule_refs,
                    ) {
                        rule_err = Some(CreateBillRuleError::OutstandingPreviousPeriods(
                            violations,
                        ));
                    }
                }

                rule_err
            }
        };

        if let Some(err) = validation_err {
            return build_create_bill_rule_error_response(
                err,
                &req,
                started_at,
                resource.inner_content.clone(),
            );
        }
    }

    stamp_bill_creator_from_request(&req, &s_data, &mut resource).await;
    crate::vehicle_reconciliation::ensure_confirmed_vehicle_and_stamp_bill(
        &s_data,
        &tenant_ctx,
        &mut resource,
    )
    .await;
    let _ = assign_server_bill_receipt_number(&s_data, &mut resource).await;

    let id = match s_data.db.create_resource(ResourceName::BillResource, &resource).await {
        Ok(id) => id,
        Err(err) => {
            return create_bill_db_error_response(
                &req,
                started_at,
                err,
                resource.inner_content.clone(),
            );
        }
    };

    resource.id = Some(id);
    s_data.cache.write().await.write(ResourceName::BillResource, id, resource.clone());
    crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, id, false).await;
    let _ = crate::views::ensure_member_number_for_bill(&s_data, &resource).await;
    spawn_counter_bill_pdf_and_webhook(s_data.get_ref().clone(), id, resource.clone());
    // Record audit log
    let performed_by = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    crate::log::add_log(crate::log::BillLogEntry {
        id: crate::log::generate_log_id(),
        action: crate::log::ActionType::Create,
        bill_id: id,
        performed_by,
        performed_at: Utc::now().to_rfc3339(),
        previous_state: None,
        new_state: resource.inner_content.clone(),
        details: Some(format!("Created bill with id {}", id)),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::Create,
        status_code: StatusCode::CREATED.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(id.to_string()),
        summary: format!("Created bill {}", id),
        after_state: resource.inner_content.clone(),
        metadata: if create_audit_required {
            Some(serde_json::json!({ "auditRequired": true }))
        } else {
            None
        },
        ..Default::default()
    });
    HttpResponse::Created().json(resource)
}

pub(crate) fn is_admin_or_super_admin_claims(claims: &crate::auth::Claims) -> bool {
    claims.role.is_admin_or_above()
        || claims.is_super_admin()
        || claims
            .role_name
            .as_deref()
            .map(str::trim)
            .is_some_and(|r| r.eq_ignore_ascii_case("admin"))
}

fn lookup_caller_user_in_cache(
    claims: &crate::auth::Claims,
    cache: &crate::cache::Cache,
) -> Option<DatabaseResource> {
    if let Some(arc) = cache
        .derived()
        .user_directory
        .find_user(claims.user_id, &claims.sub)
    {
        return Some((**arc).clone());
    }
    let users = cache.read_all(ResourceName::UserResource).ok()?;
    let sub_trimmed = claims.sub.trim();
    users
        .into_iter()
        .find(|u| {
            if let Some(uid) = claims.user_id {
                if u.id == Some(uid) {
                    return true;
                }
            }
            if sub_trimmed.is_empty() {
                return false;
            }
            u.inner_content.as_ref().is_some_and(|inner| {
                ["email", "Email", "username", "Username"]
                    .iter()
                    .filter_map(|k| inner.get(*k).and_then(Value::as_str))
                    .any(|s| s.trim().eq_ignore_ascii_case(sub_trimmed))
            })
        })
        .cloned()
}

pub(crate) fn bill_created_by_caller(
    claims: &crate::auth::Claims,
    cache: &crate::cache::Cache,
    bill: &DatabaseResource,
) -> bool {
    let Some(inner) = bill.inner_content.as_ref() else {
        return false;
    };

    let caller_user = lookup_caller_user_in_cache(claims, cache);
    let mut caller_ids: HashSet<String> = HashSet::new();
    if let Some(uid) = claims.user_id {
        caller_ids.insert(uid.to_string());
    }
    if let Some(uid) = caller_user.as_ref().and_then(|u| u.id) {
        caller_ids.insert(uid.to_string());
    }

    let mut caller_identifiers_lower: HashSet<String> = HashSet::new();
    let sub_lower = claims.sub.trim().to_ascii_lowercase();
    if !sub_lower.is_empty() {
        caller_identifiers_lower.insert(sub_lower);
    }
    let mut caller_names_lower: HashSet<String> = HashSet::new();
    if let Some(user_inner) = caller_user.as_ref().and_then(|u| u.inner_content.as_ref()) {
        for key in ["email", "Email", "username", "Username"] {
            if let Some(v) = user_inner
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                caller_identifiers_lower.insert(v.to_ascii_lowercase());
            }
        }
        for key in ["name", "Name", "fullName", "full_name"] {
            if let Some(v) = user_inner
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                caller_names_lower.insert(v.to_ascii_lowercase());
            }
        }
    }

    let created_by_val = inner.get("createdBy");
    let mut creator_ids: Vec<String> = Vec::new();
    if let Some(cb) = created_by_val {
        if cb.is_object() {
            for key in ["id", "userId", "user_id"] {
                if let Some(s) = narayani_core::extract_string_or_int(cb.get(key)) {
                    let t = s.trim();
                    if !t.is_empty() {
                        creator_ids.push(t.to_string());
                    }
                }
            }
        } else if !cb.is_null() {
            if let Some(s) = narayani_core::extract_string_or_int(Some(cb)) {
                let t = s.trim();
                if !t.is_empty() {
                    creator_ids.push(t.to_string());
                }
            }
        }
    }
    for key in ["createdById", "createdByUserId", "userId"] {
        if let Some(s) = narayani_core::extract_string_or_int(inner.get(key)) {
            let t = s.trim();
            if !t.is_empty() {
                creator_ids.push(t.to_string());
            }
        }
    }

    let mut creator_identifiers_lower: Vec<String> = Vec::new();
    if let Some(cb) = created_by_val {
        if cb.is_object() {
            for key in ["email", "Email", "username", "Username"] {
                if let Some(s) = cb
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    creator_identifiers_lower.push(s.to_ascii_lowercase());
                }
            }
        } else if let Some(s) = cb
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            creator_identifiers_lower.push(s.to_ascii_lowercase());
        }
    }
    for key in ["createdByEmail", "createdByUsername"] {
        if let Some(s) = inner
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            creator_identifiers_lower.push(s.to_ascii_lowercase());
        }
    }

    if !creator_ids.is_empty() || !creator_identifiers_lower.is_empty() {
        return creator_ids.iter().any(|id| caller_ids.contains(id))
            || creator_identifiers_lower
                .iter()
                .any(|ident| caller_identifiers_lower.contains(ident));
    }

    let mut creator_names_lower: Vec<String> = Vec::new();
    if let Some(cb) = created_by_val.filter(|v| v.is_object()) {
        for key in ["name", "Name", "fullName", "full_name"] {
            if let Some(s) = cb
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                creator_names_lower.push(s.to_ascii_lowercase());
            }
        }
    }
    if let Some(s) = inner
        .get("createdByName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        creator_names_lower.push(s.to_ascii_lowercase());
    }

    if !creator_names_lower.is_empty() {
        return creator_names_lower
            .iter()
            .any(|n| caller_names_lower.contains(n) || caller_identifiers_lower.contains(n));
    }

    false
}

pub(crate) fn check_bill_creator_ownership(
    req: &HttpRequest,
    cache: &crate::cache::Cache,
    bill: &DatabaseResource,
    action_name: &str,
    allowed_branches: Vec<String>,
) -> Result<(), crate::permissions::AccessDeniedBody> {
    let extensions = req.extensions();
    let Some(claims) = extensions.get::<crate::auth::Claims>() else {
        return Ok(());
    };
    if is_admin_or_super_admin_claims(claims) || bill_created_by_caller(claims, cache, bill) {
        return Ok(());
    }
    let mut denied = crate::permissions::build_tenant_denied_body(
        "Forbidden: only the user who created this bill can modify it (Admin or SuperAdmin can override).",
        Some("BillResource"),
        Some(action_name),
        None,
        allowed_branches,
        false,
    );
    denied.code = "BILL_OWNERSHIP_DENIED".to_string();
    denied.missing_access.access_type = "bill_ownership".to_string();
    denied.missing_access.current_role = Some(claims.effective_role_name());
    denied.missing_access.required_roles = vec!["Admin".to_string(), "SuperAdmin".to_string()];
    Err(denied)
}

pub(crate) const ONLINE_PAYMENT_METHOD_NP: &str = "अनलाइन";

fn is_online_gateway_method(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.eq_ignore_ascii_case("esewa")
        || trimmed.eq_ignore_ascii_case("connectips")
        || trimmed.eq_ignore_ascii_case("nepalpay")
}

pub(crate) fn normalize_bill_payment_method(raw: &str) -> String {
    let trimmed = raw.trim();
    if is_online_gateway_method(trimmed) {
        ONLINE_PAYMENT_METHOD_NP.to_string()
    } else {
        trimmed.to_string()
    }
}

pub(crate) fn normalize_bill_payment_method_on_resource(resource: &mut DatabaseResource) {
    let Some(Value::Object(map)) = resource.inner_content.as_mut() else {
        return;
    };
    let should_replace = map
        .get("paymentMethod")
        .and_then(Value::as_str)
        .is_some_and(is_online_gateway_method);
    if should_replace {
        map.insert(
            "paymentMethod".to_string(),
            Value::String(ONLINE_PAYMENT_METHOD_NP.to_string()),
        );
    }
}

pub(crate) async fn stamp_bill_creator_from_request(
    req: &HttpRequest,
    s_data: &ServerData,
    resource: &mut DatabaseResource,
) {
    let Some(claims) = req.extensions().get::<crate::auth::Claims>().cloned() else {
        return;
    };
    let Some(inner) = resource.inner_content.as_mut() else {
        return;
    };
    let Some(inner_map) = inner.as_object_mut() else {
        return;
    };

    let caller_user = {
        let cache = s_data.cache.read().await;
        lookup_caller_user_in_cache(&claims, &cache)
    };
    let uid = claims
        .user_id
        .or_else(|| caller_user.as_ref().and_then(|u| u.id));
    let user_inner = caller_user
        .as_ref()
        .and_then(|u| u.inner_content.as_ref());

    let pick_user_str = |keys: &[&str]| -> Option<String> {
        let ui = user_inner?;
        keys.iter().find_map(|k| {
            ui.get(*k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
    };
    let sub_fallback = (!claims.sub.trim().is_empty()).then(|| claims.sub.trim().to_string());
    let email = pick_user_str(&["email", "Email"]).or_else(|| sub_fallback.clone());
    let username = pick_user_str(&["username", "Username"]).or(sub_fallback);
    let user_name = pick_user_str(&["name", "Name", "fullName", "full_name"]);

    let build_creator_obj = |fallback_name: Option<String>| -> Value {
        let mut obj = serde_json::Map::new();
        if let Some(id) = uid {
            obj.insert("id".to_string(), Value::Number(id.into()));
        }
        if let Some(ref e) = email {
            obj.insert("email".to_string(), Value::String(e.clone()));
        }
        if let Some(ref u) = username {
            obj.insert("username".to_string(), Value::String(u.clone()));
        }
        if let Some(n) = user_name.clone().or(fallback_name) {
            obj.insert("name".to_string(), Value::String(n));
        }
        Value::Object(obj)
    };

    if !is_admin_or_super_admin_claims(&claims) {
        let incoming_name = inner_map
            .get("createdBy")
            .and_then(|c| c.get("name").or_else(|| c.get("Name")))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        inner_map.insert("createdBy".to_string(), build_creator_obj(incoming_name));
        for flat_key in ["createdById", "createdByUserId", "createdByEmail", "createdByUsername"] {
            inner_map.remove(flat_key);
        }
        return;
    }

    let has_flat_creator = ["createdById", "createdByUserId", "createdByEmail", "createdByUsername"]
        .iter()
        .any(|k| inner_map.get(*k).is_some_and(|v| !v.is_null()));

    match inner_map.get("createdBy") {
        None | Some(Value::Null) if !has_flat_creator => {
            inner_map.insert("createdBy".to_string(), build_creator_obj(None));
        }
        Some(Value::Object(cb_obj)) => {
            let has_strong_identity = ["id", "userId", "user_id", "email", "Email", "username", "Username"]
                .iter()
                .any(|k| cb_obj.get(*k).is_some_and(|v| !v.is_null()));
            if !has_strong_identity && !has_flat_creator {
                let incoming_name = cb_obj
                    .get("name")
                    .or_else(|| cb_obj.get("Name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from);
                inner_map.insert("createdBy".to_string(), build_creator_obj(incoming_name));
            }
        }
        _ => {}
    }
}

pub(crate) fn preserve_bill_creator_on_update(
    req: &HttpRequest,
    existing_inner: Option<&Value>,
    incoming_inner: Option<&mut Value>,
) {
    let Some(existing_obj) = existing_inner.and_then(Value::as_object) else {
        return;
    };
    let Some(incoming_obj) = incoming_inner.and_then(Value::as_object_mut) else {
        return;
    };
    let is_admin = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(is_admin_or_super_admin_claims)
        .unwrap_or(true);

    if !is_admin {
        for key in [
            "createdBy",
            "createdById",
            "createdByUserId",
            "createdByEmail",
            "createdByUsername",
            "createdByName",
        ] {
            if let Some(orig_val) = existing_obj.get(key) {
                incoming_obj.insert(key.to_string(), orig_val.clone());
            } else {
                incoming_obj.remove(key);
            }
        }
    } else if incoming_obj.get("createdBy").is_none_or(Value::is_null) {
        if let Some(orig_cb) = existing_obj.get("createdBy").filter(|v| !v.is_null()) {
            incoming_obj.insert("createdBy".to_string(), orig_cb.clone());
        }
    }
}

/// Enforces bill mutation permissions (`REPAIR_INVOICE`/`UPDATE`/`CANCEL`/`DELETE`/`VOID`),
/// effective branch scope (`OWN_BRANCH`/`SPECIFIC_BRANCHES`/`ALL_BRANCHES`), and creator ownership
/// for non-admin callers (Admin and SuperAdmin can override creator ownership).
async fn enforce_bill_mutation_access(
    req: &HttpRequest,
    s_data: &ServerData,
    original_bill: Option<&DatabaseResource>,
    allowed_actions: &[&str],
    legacy_roles: &[crate::roles::Roles],
    legacy_message: &str,
) -> Result<bool, HttpResponse> {
    let bill_branch_id = original_bill
        .and_then(|b| b.inner_content.as_ref())
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| crate::permissions::extract_branch_id_from_req(req));

    let primary_action = allowed_actions
        .first()
        .copied()
        .unwrap_or(crate::permissions::action::READ);

    let perm_check = crate::permissions::enforce_any_request_permission(
        req,
        s_data,
        "BillResource",
        allowed_actions,
        bill_branch_id,
    )
    .await;

    if let Some(denied_body) = perm_check.denied_body() {
        return Err(api_forbidden_from_body("PERMISSION_DENIED", denied_body, req));
    }

    match perm_check {
        crate::permissions::PermissionCheckOutcome::Denied { .. } => unreachable!(),
        crate::permissions::PermissionCheckOutcome::FallbackLegacy => {
            if let Some(claims) = req.extensions().get::<crate::auth::Claims>() {
                let role_ok = legacy_roles.contains(&claims.role)
                    || crate::actions::is_super_admin(req);
                if !role_ok {
                    let denied = crate::permissions::build_role_denied_body(
                        crate::permissions::caller_role_name(req).as_deref(),
                        legacy_roles,
                        Some(format!("{} {}", req.method(), req.path())),
                        Some("BillResource"),
                        Some(primary_action),
                        Some(legacy_message),
                    );
                    return Err(api_forbidden_from_body("PERMISSION_DENIED", denied, req));
                }
            }
            if let Some(bill) = original_bill {
                let ownership_res = {
                    let cache = s_data.cache.read().await;
                    check_bill_creator_ownership(req, &cache, bill, primary_action, Vec::new())
                };
                if let Err(denied) = ownership_res {
                    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
                        req: Some(req),
                        category: crate::audit::AuditCategory::Billing,
                        action: crate::audit::AuditAction::AccessDenied,
                        status_code: StatusCode::FORBIDDEN.as_u16(),
                        resource_name: Some("BillResource".to_string()),
                        resource_id: bill.id.map(|id| id.to_string()),
                        summary: denied.message.clone(),
                        metadata: Some(serde_json::json!({ "code": "BILL_OWNERSHIP_DENIED" })),
                        ..Default::default()
                    });
                    return Err(api_forbidden_from_body(
                        "BILL_OWNERSHIP_DENIED",
                        denied,
                        req,
                    ));
                }
            }
            Ok(true)
        }
        crate::permissions::PermissionCheckOutcome::Allowed {
            audit_required,
            super_admin,
            ..
        } => {
            if !super_admin {
                let Some(bill) = original_bill else {
                    return Ok(audit_required);
                };
                let (bfilter_opt, ownership_res) = {
                    let cache = s_data.cache.read().await;
                    let bfilter_opt =
                        crate::permissions::resolve_effective_bill_branch_filter(req, &cache);
                    let allowed_branches =
                        crate::permissions::resolve_effective_policy_from_cache(req, &cache, None)
                            .map(|e| e.branch_ids)
                            .unwrap_or_default();
                    let ownership_res = check_bill_creator_ownership(
                        req,
                        &cache,
                        bill,
                        primary_action,
                        allowed_branches,
                    );
                    (bfilter_opt, ownership_res)
                };
                if let Some(ref bfilter) = bfilter_opt {
                    if !bfilter.allows_bill_resource(bill) {
                        let denied = crate::permissions::build_tenant_denied_body(
                            &format!(
                                "Forbidden: bill branch is outside your allowed branches [{}] (branchScope={}).",
                                bfilter.allowed_ids.join(", "),
                                bfilter.branch_scope
                            ),
                            Some("BillResource"),
                            Some(primary_action),
                            bill_branch_id.map(|i| i.to_string()),
                            bfilter.allowed_ids.clone(),
                            false,
                        );
                        return Err(api_forbidden_from_body("BRANCH_SCOPE_DENIED", denied, req));
                    }
                }
                if let Err(denied) = ownership_res {
                    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
                        req: Some(req),
                        category: crate::audit::AuditCategory::Billing,
                        action: crate::audit::AuditAction::AccessDenied,
                        status_code: StatusCode::FORBIDDEN.as_u16(),
                        resource_name: Some("BillResource".to_string()),
                        resource_id: bill.id.map(|id| id.to_string()),
                        summary: denied.message.clone(),
                        metadata: Some(serde_json::json!({ "code": "BILL_OWNERSHIP_DENIED" })),
                        ..Default::default()
                    });
                    return Err(api_forbidden_from_body(
                        "BILL_OWNERSHIP_DENIED",
                        denied,
                        req,
                    ));
                }
            }
            Ok(audit_required)
        }
    }
}

#[cold]
#[inline(never)]
fn modify_bill_fy_denied_response(
    req: &HttpRequest,
    started_at: std::time::Instant,
    old_id: i32,
    access: crate::settings::FiscalYearBillingAccessResult,
) -> HttpResponse {
    let req_id = extract_request_id(req);
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::AccessDenied,
        status_code: StatusCode::FORBIDDEN.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(old_id.to_string()),
        summary: format!("Bill modify denied: {}", access.reason),
        request_id_override: Some(req_id.clone()),
        metadata: Some(serde_json::json!({ "code": access.code })),
        ..Default::default()
    });
    HttpResponse::Forbidden().json(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: access.code,
            message: access.reason,
            details: vec![],
        },
        request_id: req_id,
    })
}

/// Modify a bill resource while keeping original intact
/// PUT /api/v1/bills/modify/{id}
pub async fn modify_bill(
    path: web::Path<i32>,
    updated_resource: web::Json<DatabaseResource>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let old_id = path.into_inner();
    let mut new_resource = updated_resource.into_inner();
    new_resource.resource_name = Some(ResourceName::BillResource);

    let original_opt = {
        let cache = s_data.cache.read().await;
        cache.read(ResourceName::BillResource, old_id)
    };
    let original_opt = match original_opt {
        Some(o) => Some(o),
        None => s_data
            .db
            .read_resource(ResourceName::BillResource, old_id)
            .await
            .ok()
            .filter(|o| o.id.is_some()),
    };

    let mod_audit_required = match enforce_bill_mutation_access(
        &req,
        &s_data,
        original_opt.as_ref(),
        &[
            crate::permissions::action::UPDATE,
            crate::permissions::action::CORRECT,
        ],
        &[
            crate::roles::Roles::Admin,
            crate::roles::Roles::Operator,
            crate::roles::Roles::SuperAdmin,
        ],
        "Modifying bills requires UPDATE or CORRECT permission.",
    )
    .await
    {
        Ok(aud) => aud,
        Err(resp) => return resp,
    };

    let Some(original) = original_opt else {
        return HttpResponse::NotFound().body("Original bill not found");
    };

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    if let Err(msg) = tenant_ctx.enforce_write_on_resource(&mut new_resource) {
        let req_b = narayani_core::extract_sangh_branch_from_resource(&new_resource);
        let denied = crate::permissions::build_tenant_denied_body(
            &msg,
            Some("BillResource"),
            Some(crate::permissions::action::CORRECT),
            req_b,
            Vec::new(),
            false,
        );
        return api_forbidden_from_body("TENANT_FORBIDDEN", denied, &req);
    }

    if let Some(ref mut new_inner) = new_resource.inner_content {
        let (cand_vid, cand_vnum) = extract_bill_vehicle_identity(new_inner);
        let req_branch = extract_bill_sangh_branch(new_inner);
        let (branch_res, fy_denied) = {
            let cache = s_data.cache.read().await;
            let b_res = resolve_and_validate_cached_vehicle_branch(
                &cache,
                &cand_vid,
                &cand_vnum,
                req_branch.as_deref(),
            )
            .map(|(_, b)| b);
            let mut fy_err = None;
            if let Some(app_settings) =
                crate::settings::load_settings_for_tenant_from_cache(&cache, &tenant_ctx)
            {
                let fy_str = new_inner
                    .get("fiscalYear")
                    .or_else(|| new_inner.get("fiscalYearId"))
                    .and_then(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()));
                if let Some(fy) = fy_str {
                    if crate::dashboard_statistics::parse_fiscal_year_start(fy).is_some() {
                        let bill_branch = req_branch
                            .as_deref()
                            .or_else(|| b_res.as_ref().ok().and_then(|o| o.as_deref()));
                        let current_start = cache
                            .active_fiscal_year_for_branch(bill_branch)
                            .start_year;
                        let access = crate::settings::check_fiscal_year_billing_access(
                            &app_settings.fiscal_year,
                            fy,
                            current_start,
                        );
                        if !access.allowed {
                            fy_err = Some(access);
                        }
                    }
                }
            }
            (b_res, fy_err)
        };
        if let Some(access) = fy_denied {
            return modify_bill_fy_denied_response(&req, started_at, old_id, access);
        }
        match branch_res {
            Ok(Some(branch)) => {
                if req_branch.is_none() {
                    new_inner["sanghBranch"] = Value::String(branch);
                }
            }
            Ok(None) => {}
            Err(_) => return branch_unavailable_response(extract_request_id(&req)),
        }
    }

    if !tenant_ctx.allows_resource(&original) {
        let orig_b = narayani_core::extract_sangh_branch_from_resource(&original);
        let denied = crate::permissions::build_tenant_denied_body(
            &format!(
                "Forbidden: cannot modify bill {} from another sanghBranch tenant ({}).",
                old_id,
                orig_b.as_deref().unwrap_or("unassigned")
            ),
            Some("BillResource"),
            Some(crate::permissions::action::CORRECT),
            orig_b,
            Vec::new(),
            false,
        );
        return api_forbidden_from_body("TENANT_FORBIDDEN", denied, &req);
    }

    let orig_inner = original.inner_content.clone();

    // Mark original as AMENDED in DB & Cache to keep it intact as historical record
    if let Some(mut amended_inner) = original.inner_content {
        amended_inner["status"] = Value::String("AMENDED".to_string());
        amended_inner["amendedAt"] = Value::String(Utc::now().to_rfc3339());
        let updated_orig = DatabaseResource {
            id: Some(old_id),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(amended_inner),
            external_content: original.external_content,
            sangh_branch: original.sangh_branch.clone(),
        };
        let _ = s_data.db.update_resource(ResourceName::BillResource, old_id, &updated_orig).await;
        s_data.cache.write().await.write(ResourceName::BillResource, old_id, updated_orig);
        crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, old_id, false).await;
    }

    // Link new bill to superseded bill and preserve/stamp creator metadata
    normalize_bill_payment_method_on_resource(&mut new_resource);
    let modify_reason = new_resource
        .inner_content
        .as_ref()
        .and_then(|v| {
            v.get("reason")
                .or_else(|| v.get("repairedReason"))
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref mut inner) = new_resource.inner_content {
        inner["supersedesBillId"] = Value::Number(old_id.into());
        if let Some(ref rsn) = modify_reason {
            let now_rfc3339 = Utc::now().to_rfc3339();
            let actor = req
                .extensions()
                .get::<crate::auth::Claims>()
                .map(|c| c.sub.clone());
            inner["isRepaired"] = Value::Bool(true);
            inner["repairedAt"] = Value::String(now_rfc3339.clone());
            inner["repairedReason"] = Value::String(rsn.clone());
            if let Some(ref by) = actor {
                inner["correctedBy"] = Value::String(by.clone());
            }
            inner["lastCorrection"] = serde_json::json!({
                "reason": rsn,
                "repairedAt": now_rfc3339,
                "repairedBy": actor,
            });
            if let Some(map) = inner.as_object_mut() {
                let mut audit_history = map
                    .get("auditHistory")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                audit_history.push(serde_json::json!({
                    "action": "REPAIRED",
                    "reason": rsn,
                    "at": now_rfc3339,
                    "by": actor,
                }));
                map.insert("auditHistory".to_string(), Value::Array(audit_history));
            }
        }
    }
    preserve_bill_creator_on_update(
        &req,
        orig_inner.as_ref(),
        new_resource.inner_content.as_mut(),
    );
    if new_resource
        .inner_content
        .as_ref()
        .and_then(|v| v.get("createdBy"))
        .is_none_or(Value::is_null)
    {
        stamp_bill_creator_from_request(&req, &s_data, &mut new_resource).await;
    }
    let _ = assign_server_bill_receipt_number(&s_data, &mut new_resource).await;

    let new_id = match s_data.db.create_resource(ResourceName::BillResource, &new_resource).await {
        Ok(id) => id,
        Err(err) => return HttpResponse::InternalServerError().body(format!("Failed to create modified bill: {:?}", err)),
    };

    new_resource.id = Some(new_id);
    s_data.cache.write().await.write(ResourceName::BillResource, new_id, new_resource.clone());
    crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, new_id, false).await;
    let _ = crate::views::ensure_member_number_for_bill(&s_data, &new_resource).await;
    dispatch_bill_payment_webhook(&s_data, &new_resource, LODBOD_EVENT_PAYMENT_CHANGED, false).await;

    // Record audit log
    let performed_by = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    let now_log_ts = Utc::now().to_rfc3339();
    crate::log::add_log(crate::log::BillLogEntry {
        id: crate::log::generate_log_id(),
        action: crate::log::ActionType::Modify,
        bill_id: old_id,
        performed_by: performed_by.clone(),
        performed_at: now_log_ts.clone(),
        previous_state: orig_inner.clone(),
        new_state: new_resource.inner_content.clone(),
        details: Some(format!("Modified bill {} (superseded by bill {})", old_id, new_id)),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });
    crate::log::add_log(crate::log::BillLogEntry {
        id: crate::log::generate_log_id(),
        action: crate::log::ActionType::Create,
        bill_id: new_id,
        performed_by,
        performed_at: now_log_ts,
        previous_state: None,
        new_state: new_resource.inner_content.clone(),
        details: Some(format!("Created bill {} via modification of bill {}", new_id, old_id)),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::Modify,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(old_id.to_string()),
        summary: format!("Modified bill {} (superseded by bill {})", old_id, new_id),
        before_state: orig_inner,
        after_state: new_resource.inner_content.clone(),
        metadata: Some(serde_json::json!({
            "originalBillId": old_id,
            "newBillId": new_id,
            "supersedesBillId": old_id,
            "auditRequired": mod_audit_required,
        })),
        ..Default::default()
    });

    HttpResponse::Ok().json(new_resource)
}

fn api_bad_request_error(
    code: &str,
    message: impl Into<String>,
    details: Vec<String>,
    req: &HttpRequest,
) -> HttpResponse {
    HttpResponse::BadRequest().json(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: code.to_string(),
            message: message.into(),
            details,
        },
        request_id: extract_request_id(req),
    })
}

fn validate_bill_repair_patch<'a>(
    raw_body: &'a Value,
    bill_id: i32,
    original: &DatabaseResource,
    orig_inner: &Value,
) -> Result<(&'a serde_json::Map<String, Value>, String), (&'static str, String, Vec<String>)> {
    const ALLOWED_REPAIR_FIELDS: &[&str] = &[
        "paymentMethod",
        "billingDate",
        "periodEnd",
        "items",
        "note",
    ];
    const ALLOWED_WRAPPER_KEYS: &[&str] = &[
        "inner_content",
        "id",
        "resource_name",
        "sanghBranch",
        "sangh_branch",
        "reason",
    ];

    let Some(root_obj) = raw_body.as_object() else {
        return Err((
            "INVALID_REPAIR_PAYLOAD",
            "Repair payload must be a JSON object".to_string(),
            Vec::new(),
        ));
    };

    let wrapper_reason = root_obj
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let patch_obj = if let Some(inner_val) = root_obj.get("inner_content") {
        let disallowed_outer: Vec<String> = root_obj
            .keys()
            .filter(|k| !ALLOWED_WRAPPER_KEYS.contains(&k.as_str()))
            .cloned()
            .collect();
        if !disallowed_outer.is_empty() {
            return Err((
                "UNALLOWED_REPAIR_FIELDS",
                "Only inner_content (and matching metadata id, resource_name, sanghBranch, reason) is allowed in bill repair wrapper".to_string(),
                disallowed_outer,
            ));
        }
        if let Some(id_val) = root_obj.get("id").filter(|v| !v.is_null()) {
            if id_val.as_i64() != Some(i64::from(bill_id)) {
                return Err((
                    "UNALLOWED_REPAIR_FIELDS",
                    format!("Wrapper id must match path bill id {}", bill_id),
                    vec!["id".to_string()],
                ));
            }
        }
        if let Some(rn_val) = root_obj.get("resource_name").filter(|v| !v.is_null()) {
            let valid_rn = rn_val
                .as_str()
                .and_then(ResourceName::from_str_case_insensitive)
                == Some(ResourceName::BillResource);
            if !valid_rn {
                return Err((
                    "UNALLOWED_REPAIR_FIELDS",
                    "Wrapper resource_name must be BillResource".to_string(),
                    vec!["resource_name".to_string()],
                ));
            }
        }
        if let Some(sb_val) = root_obj
            .get("sanghBranch")
            .or_else(|| root_obj.get("sangh_branch"))
            .filter(|v| !v.is_null())
        {
            let req_sb = sb_val.as_str().map(str::trim).unwrap_or("");
            let orig_sb = narayani_core::extract_sangh_branch_from_resource(original)
                .unwrap_or_default();
            if req_sb.is_empty()
                || (!orig_sb.is_empty() && !narayani_core::sangh_branch_list_matches(&orig_sb, req_sb))
            {
                return Err((
                    "UNALLOWED_REPAIR_FIELDS",
                    "sanghBranch cannot be modified during bill repair".to_string(),
                    vec!["sanghBranch".to_string()],
                ));
            }
        }
        let Some(inner_obj) = inner_val.as_object() else {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "inner_content must be a JSON object".to_string(),
                Vec::new(),
            ));
        };
        inner_obj
    } else {
        root_obj
    };

    let reason = patch_obj
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or(wrapper_reason);

    let mut disallowed: Vec<String> = patch_obj
        .keys()
        .filter(|k| k.as_str() != "reason" && !ALLOWED_REPAIR_FIELDS.contains(&k.as_str()))
        .cloned()
        .collect();
    if !disallowed.is_empty() {
        disallowed.sort();
        return Err((
            "UNALLOWED_REPAIR_FIELDS",
            "Only paymentMethod, billingDate, periodEnd, items, and note can be edited in bill repair"
                .to_string(),
            disallowed,
        ));
    }

    let has_editable_field = patch_obj
        .keys()
        .any(|k| ALLOWED_REPAIR_FIELDS.contains(&k.as_str()));
    if !has_editable_field {
        return Err((
            "EMPTY_REPAIR_PAYLOAD",
            "Provide at least one editable field: paymentMethod, billingDate, periodEnd, items, or note"
                .to_string(),
            Vec::new(),
        ));
    }

    let Some(reason) = reason else {
        return Err((
            "REASON_REQUIRED",
            "A non-empty reason is required to repair a bill".to_string(),
            vec!["reason".to_string()],
        ));
    };

    if let Some(note_val) = patch_obj.get("note") {
        if !note_val.is_string() {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "note must be a string".to_string(),
                vec!["note".to_string()],
            ));
        }
    }

    if let Some(pm_val) = patch_obj.get("paymentMethod") {
        let valid = pm_val.as_str().is_some_and(|s| !s.trim().is_empty());
        if !valid {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "paymentMethod must be a non-empty string".to_string(),
                vec!["paymentMethod".to_string()],
            ));
        }
    }

    if let Some(bd_val) = patch_obj.get("billingDate") {
        let parsed = bd_val
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| {
                narayani_date::parse_ad_naive_date(s)
                    .or_else(|| narayani_date::parse_naive_date_converting_bs_to_ad(s))
            });
        if parsed.is_none() {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "billingDate must be a valid AD or BS date string (YYYY-MM-DD)".to_string(),
                vec!["billingDate".to_string()],
            ));
        }
    }

    if let Some(pe_val) = patch_obj.get("periodEnd") {
        let pe_parsed = pe_val
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| {
                narayani_date::parse_ad_naive_date(s)
                    .or_else(|| narayani_date::parse_naive_date_converting_bs_to_ad(s))
            });
        let Some(pe_date) = pe_parsed else {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "periodEnd must be a valid AD or BS date string (YYYY-MM-DD)".to_string(),
                vec!["periodEnd".to_string()],
            ));
        };
        let orig_ps_date = orig_inner
            .get("periodStart")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| {
                narayani_date::parse_ad_naive_date(s)
                    .or_else(|| narayani_date::parse_naive_date_converting_bs_to_ad(s))
            });
        if let Some(ps_date) = orig_ps_date {
            if pe_date < ps_date {
                return Err((
                    "INVALID_REPAIR_PAYLOAD",
                    "periodEnd cannot be earlier than original periodStart".to_string(),
                    vec!["periodEnd".to_string()],
                ));
            }
        }
    }

    if let Some(items_val) = patch_obj.get("items") {
        let Some(items_arr) = items_val.as_array() else {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "items must be a non-empty JSON array".to_string(),
                vec!["items".to_string()],
            ));
        };
        if items_arr.is_empty() {
            return Err((
                "INVALID_REPAIR_PAYLOAD",
                "items cannot be empty".to_string(),
                vec!["items".to_string()],
            ));
        }
        for (idx, item) in items_arr.iter().enumerate() {
            let Some(item_obj) = item.as_object() else {
                return Err((
                    "INVALID_REPAIR_PAYLOAD",
                    format!("items[{idx}] must be a JSON object"),
                    vec![format!("items[{idx}]")],
                ));
            };
            let has_title = ["title", "name", "feeTitle"].iter().any(|k| {
                item_obj
                    .get(*k)
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
            });
            if !has_title {
                return Err((
                    "INVALID_REPAIR_PAYLOAD",
                    format!("items[{idx}] must include a non-empty title"),
                    vec![format!("items[{idx}].title")],
                ));
            }
            let amount_opt = item_obj.get("amount").and_then(|v| {
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            });
            if !amount_opt.is_some_and(|a| a.is_finite() && a >= 0.0) {
                return Err((
                    "INVALID_REPAIR_PAYLOAD",
                    format!("items[{idx}].amount must be a finite non-negative number"),
                    vec![format!("items[{idx}].amount")],
                ));
            }
        }
    }

    Ok((patch_obj, reason))
}

fn json_number_from_money(v: f64) -> Value {
    let rounded = (v * 100.0).round() / 100.0;
    if (rounded.fract()).abs() < 1e-9 && rounded >= 0.0 && rounded <= (i64::MAX as f64) {
        serde_json::json!(rounded as i64)
    } else {
        serde_json::json!(rounded)
    }
}

/// Repair an existing bill with strict field guardrails while archiving the pre-repair snapshot
/// to `ArchivedBillResource` without soft-deleting or amending the original `BillResource`.
/// PUT /api/v1/bills/repair/{id}
pub async fn repair_bill(
    path: web::Path<i32>,
    payload: web::Json<Value>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let bill_id = path.into_inner();
    let raw_body = payload.into_inner();

    // Read existing bill before permission & guardrail checks so branch scoping is exact
    let original = {
        let cache = s_data.cache.read().await;
        cache.read(ResourceName::BillResource, bill_id)
    };
    let original = match original {
        Some(o) if o.inner_content.is_some() => o,
        _ => match s_data.db.read_resource(ResourceName::BillResource, bill_id).await {
            Ok(o) if o.id.is_some() && o.inner_content.is_some() => o,
            _ => {
                return HttpResponse::NotFound().json(ApiErrorResponse {
                    success: false,
                    error: ApiErrorDetails {
                        code: "BILL_NOT_FOUND".to_string(),
                        message: format!("Bill {} not found", bill_id),
                        details: Vec::new(),
                    },
                    request_id: extract_request_id(&req),
                });
            }
        },
    };

    let audit_required = match enforce_bill_mutation_access(
        &req,
        &s_data,
        Some(&original),
        &[
            crate::permissions::action::REPAIR_INVOICE,
            crate::permissions::action::CORRECT,
        ],
        &[
            crate::roles::Roles::Admin,
            crate::roles::Roles::Operator,
            crate::roles::Roles::SuperAdmin,
        ],
        "Repairing bills requires REPAIR_INVOICE or CORRECT permission.",
    )
    .await
    {
        Ok(aud) => aud,
        Err(resp) => return resp,
    };

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    if !tenant_ctx.allows_resource(&original) {
        let orig_b = narayani_core::extract_sangh_branch_from_resource(&original);
        let denied = crate::permissions::build_tenant_denied_body(
            &format!(
                "Forbidden: cannot repair bill {} from another sanghBranch tenant ({}).",
                bill_id,
                orig_b.as_deref().unwrap_or("unassigned")
            ),
            Some("BillResource"),
            Some(crate::permissions::action::CORRECT),
            orig_b,
            Vec::new(),
            false,
        );
        return api_forbidden_from_body("TENANT_FORBIDDEN", denied, &req);
    }

    let orig_inner = original.inner_content.clone().unwrap_or(Value::Null);
    let orig_status = orig_inner
        .get("status")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase())
        .unwrap_or_else(|| "PAID".to_string());
    if orig_status != "PAID" {
        return HttpResponse::Conflict().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "BILL_NOT_REPAIRABLE".to_string(),
                message: format!(
                    "Only PAID bills can be repaired (current status: {})",
                    orig_status
                ),
                details: vec![orig_status],
            },
            request_id: extract_request_id(&req),
        });
    }

    let (patch_obj, repair_reason) =
        match validate_bill_repair_patch(&raw_body, bill_id, &original, &orig_inner) {
            Ok(pair) => pair,
            Err((code, msg, details)) => {
                if code == "REASON_REQUIRED" {
                    return HttpResponse::UnprocessableEntity().json(ApiErrorResponse {
                        success: false,
                        error: ApiErrorDetails {
                            code: code.to_string(),
                            message: msg,
                            details,
                        },
                        request_id: extract_request_id(&req),
                    });
                }
                return api_bad_request_error(code, msg, details, &req);
            }
        };

    let changed_fields: Vec<String> = ["paymentMethod", "billingDate", "periodEnd", "items", "note"]
        .iter()
        .filter(|k| patch_obj.contains_key(**k))
        .map(|k| (*k).to_string())
        .collect();

    let performed_by = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());
    let now_rfc3339 = Utc::now().to_rfc3339();

    // Guardrail 2: Archive untouched pre-repair snapshot into ArchivedBillResource BEFORE updating BillResource
    let mut archived_external = match original.external_content.clone() {
        Some(Value::Object(m)) => m,
        _ => serde_json::Map::new(),
    };
    archived_external.insert("originalBillId".to_string(), Value::Number(bill_id.into()));
    archived_external.insert("archivedAt".to_string(), Value::String(now_rfc3339.clone()));
    if let Some(ref actor) = performed_by {
        archived_external.insert("archivedBy".to_string(), Value::String(actor.clone()));
    }
    archived_external.insert(
        "archiveAction".to_string(),
        Value::String("BILL_REPAIR".to_string()),
    );
    archived_external.insert(
        "reason".to_string(),
        Value::String(repair_reason.clone()),
    );
    archived_external.insert(
        "changedFields".to_string(),
        serde_json::json!(changed_fields),
    );

    let mut archived_bill = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::ArchivedBillResource),
        inner_content: Some(orig_inner.clone()),
        external_content: Some(Value::Object(archived_external)),
        sangh_branch: original.sangh_branch.clone(),
    };
    let archived_id = match s_data
        .db
        .create_resource(ResourceName::ArchivedBillResource, &archived_bill)
        .await
    {
        Ok(id) => id,
        Err(err) => {
            return HttpResponse::InternalServerError().json(ApiErrorResponse {
                success: false,
                error: ApiErrorDetails {
                    code: "ARCHIVE_BILL_FAILED".to_string(),
                    message: format!("Failed to archive original bill {}: {:?}", bill_id, err),
                    details: Vec::new(),
                },
                request_id: extract_request_id(&req),
            });
        }
    };
    archived_bill.id = Some(archived_id);
    s_data.cache.write().await.write(
        ResourceName::ArchivedBillResource,
        archived_id,
        archived_bill.clone(),
    );

    // Guardrail 2 & 3: Update ONLY allowed fields on the original BillResource in place
    let mut repaired_inner = orig_inner.clone();
    if let Some(repaired_map) = repaired_inner.as_object_mut() {
        if let Some(pm) = patch_obj.get("paymentMethod").and_then(Value::as_str) {
            repaired_map.insert(
                "paymentMethod".to_string(),
                Value::String(pm.trim().to_string()),
            );
        }
        if let Some(bd) = patch_obj.get("billingDate").and_then(Value::as_str) {
            repaired_map.insert(
                "billingDate".to_string(),
                Value::String(bd.trim().to_string()),
            );
        }
        if let Some(pe) = patch_obj.get("periodEnd").and_then(Value::as_str) {
            repaired_map.insert(
                "periodEnd".to_string(),
                Value::String(pe.trim().to_string()),
            );
        }
        if let Some(note) = patch_obj.get("note").and_then(Value::as_str) {
            repaired_map.insert("note".to_string(), Value::String(note.trim().to_string()));
        }
        // Invalidate stale cached PDF URL/blob so subsequent views regenerate with repaired fields.
        repaired_map.remove("receiptPdf");
        repaired_map.remove("receiptUrl");
        let mut audit_history = repaired_map
            .get("auditHistory")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        audit_history.push(serde_json::json!({
            "action": "REPAIRED",
            "reason": repair_reason,
            "changedFields": changed_fields,
            "at": now_rfc3339,
            "by": performed_by,
        }));
        repaired_map.insert("isRepaired".to_string(), Value::Bool(true));
        repaired_map.insert("repairedAt".to_string(), Value::String(now_rfc3339.clone()));
        repaired_map.insert(
            "repairedReason".to_string(),
            Value::String(repair_reason.clone()),
        );
        if let Some(ref actor) = performed_by {
            repaired_map.insert("correctedBy".to_string(), Value::String(actor.clone()));
        }
        repaired_map.insert(
            "lastCorrection".to_string(),
            serde_json::json!({
                "reason": repair_reason,
                "repairedAt": now_rfc3339,
                "repairedBy": performed_by,
                "changedFields": changed_fields,
            }),
        );
        repaired_map.insert("auditHistory".to_string(), Value::Array(audit_history));
        if let Some(items_val) = patch_obj.get("items") {
            let items_slice = items_val.as_array().map(Vec::as_slice).unwrap_or(&[]);
            let discount = orig_inner
                .get("discount")
                .and_then(|v| {
                    v.as_f64()
                        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
                })
                .unwrap_or(0.0);
            let orig_vat_rate = orig_inner
                .get("vatRatePct")
                .and_then(|v| {
                    v.as_f64()
                        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
                })
                .unwrap_or(0.0);
            let orig_vat_entities: Vec<String> = orig_inner
                .get("vatBillingEntityIds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| {
                            v.as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(String::from)
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                                .or_else(|| v.as_u64().map(|n| n.to_string()))
                        })
                        .collect()
                })
                .unwrap_or_default();

            let vat_cfg = narayani_settings::VatSettings {
                rate: orig_vat_rate,
                enabled: orig_vat_rate > 0.0 && !orig_vat_entities.is_empty(),
                billing_entity_ids: orig_vat_entities,
            };
            let vat_res = narayani_settings::calculate_vat(&vat_cfg, items_slice, discount);
            repaired_map.insert("items".to_string(), items_val.clone());
            repaired_map.insert("subtotal".to_string(), json_number_from_money(vat_res.subtotal));
            repaired_map.insert(
                "vatAmount".to_string(),
                json_number_from_money(vat_res.vat_amount),
            );
            repaired_map.insert("total".to_string(), json_number_from_money(vat_res.total));
        }
    }

    let repaired_bill = DatabaseResource {
        id: Some(bill_id),
        resource_name: Some(ResourceName::BillResource),
        inner_content: Some(repaired_inner.clone()),
        external_content: original.external_content,
        sangh_branch: original.sangh_branch,
    };
    if let Err(err) = s_data
        .db
        .update_resource(ResourceName::BillResource, bill_id, &repaired_bill)
        .await
    {
        return HttpResponse::InternalServerError().json(ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "REPAIR_BILL_UPDATE_FAILED".to_string(),
                message: format!("Failed to update bill {}: {:?}", bill_id, err),
                details: Vec::new(),
            },
            request_id: extract_request_id(&req),
        });
    }

    s_data.cache.write().await.write(
        ResourceName::BillResource,
        bill_id,
        repaired_bill.clone(),
    );
    crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, bill_id, false)
        .await;

    crate::log::add_log(crate::log::BillLogEntry {
        id: crate::log::generate_log_id(),
        action: crate::log::ActionType::Modify,
        bill_id,
        performed_by: performed_by.clone(),
        performed_at: now_rfc3339,
        previous_state: Some(orig_inner.clone()),
        new_state: Some(repaired_inner.clone()),
        details: Some(format!(
            "Repaired bill {} (fields: {}; reason: {}; archived copy: {})",
            bill_id,
            changed_fields.join(", "),
            repair_reason,
            archived_id
        )),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::Modify,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(bill_id.to_string()),
        summary: format!(
            "Repaired bill {} (reason: {}; archived snapshot id {})",
            bill_id, repair_reason, archived_id
        ),
        before_state: Some(orig_inner),
        after_state: Some(repaired_inner),
        metadata: Some(serde_json::json!({
            "billId": bill_id,
            "archivedBillId": archived_id,
            "changedFields": changed_fields,
            "reason": repair_reason,
            "auditRequired": audit_required,
        })),
        ..Default::default()
    });

    HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "billId": bill_id,
        "archivedBillId": archived_id,
        "reason": repair_reason,
        "changedFields": changed_fields,
        "bill": repaired_bill,
        "archivedBill": archived_bill,
    }))
}

#[cold]
#[inline(never)]
fn delete_bill_cancel_blocked_response(
    req: &HttpRequest,
    started_at: std::time::Instant,
    id: i32,
    check: crate::settings::ReceiptCancellationCheck,
) -> HttpResponse {
    let req_id = extract_request_id(req);
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::AccessDenied,
        status_code: StatusCode::FORBIDDEN.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(id.to_string()),
        summary: format!("Bill {} cancellation denied: {}", id, check.reason),
        request_id_override: Some(req_id.clone()),
        metadata: Some(serde_json::json!({
            "code": "RECEIPT_CANCELLATION_WINDOW_EXPIRED",
            "windowHours": check.window_hours,
        })),
        ..Default::default()
    });
    HttpResponse::Forbidden().json(ApiErrorResponse {
        success: false,
        error: ApiErrorDetails {
            code: "RECEIPT_CANCELLATION_WINDOW_EXPIRED".to_string(),
            message: check.reason,
            details: vec![format!("Cancellation allowed within {} hours", check.window_hours)],
        },
        request_id: req_id,
    })
}

/// Soft delete a bill resource by updating status to DELETED without removing from DB
/// DELETE /api/v1/bills/delete/{id}
pub async fn delete_bill(
    path: web::Path<i32>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let id = path.into_inner();

    let existing_opt = {
        let cache = s_data.cache.read().await;
        cache.read(ResourceName::BillResource, id)
    };
    let existing_opt = match existing_opt {
        Some(r) => Some(r),
        None => s_data
            .db
            .read_resource(ResourceName::BillResource, id)
            .await
            .ok()
            .filter(|r| r.id.is_some()),
    };

    let del_audit_required = match enforce_bill_mutation_access(
        &req,
        &s_data,
        existing_opt.as_ref(),
        &[
            crate::permissions::action::DELETE,
            crate::permissions::action::CANCEL,
        ],
        &[crate::roles::Roles::SuperAdmin],
        "Deleting bills requires SuperAdmin access.",
    )
    .await
    {
        Ok(aud) => aud,
        Err(resp) => return resp,
    };

    let mut resource = match existing_opt {
        Some(r) => r,
        None => return HttpResponse::NotFound().body("Bill not found"),
    };

    let cancel_blocked = {
        let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
        let cache = s_data.cache.read().await;
        match crate::settings::load_settings_for_tenant_from_cache(&cache, &tenant_ctx) {
            Some(app_settings) if app_settings.receipts.cancellation.enabled => {
                let check = crate::settings::check_receipt_cancellation(
                    &app_settings.receipts.cancellation,
                    &resource,
                    Utc::now(),
                );
                if check.allowed {
                    None
                } else {
                    Some(check)
                }
            }
            _ => None,
        }
    };

    if let Some(check) = cancel_blocked {
        return delete_bill_cancel_blocked_response(&req, started_at, id, check);
    }

    let orig_inner = resource.inner_content.clone();

    if let Some(ref mut inner) = resource.inner_content {
        inner["status"] = Value::String("DELETED".to_string());
        inner["deletedAt"] = Value::String(Utc::now().to_rfc3339());
    }

    if let Err(err) = s_data.db.update_resource(ResourceName::BillResource, id, &resource).await {
        return HttpResponse::InternalServerError().body(format!("Failed to soft delete bill: {:?}", err));
    }

    let new_state = resource.inner_content.clone();
    s_data.cache.write().await.write(ResourceName::BillResource, id, resource);
    crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, id, false).await;

    // Record audit log
    let performed_by = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone());

    crate::log::add_log(crate::log::BillLogEntry {
        id: crate::log::generate_log_id(),
        action: crate::log::ActionType::Delete,
        bill_id: id,
        performed_by,
        performed_at: Utc::now().to_rfc3339(),
        previous_state: orig_inner.clone(),
        new_state: new_state.clone(),
        details: Some(format!("Soft-deleted bill {}", id)),
        is_rolled_back: false,
        rolled_back_at: None,
        rolled_back_by: None,
    });
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::Delete,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(id.to_string()),
        summary: format!("Soft-deleted bill {}", id),
        before_state: orig_inner,
        after_state: new_state,
        metadata: if del_audit_required {
            Some(serde_json::json!({ "auditRequired": true }))
        } else {
            None
        },
        ..Default::default()
    });

    HttpResponse::Ok().json(format!("Bill {} marked as deleted", id))
}

#[cold]
#[inline(never)]
fn rollback_bill_error_response(
    req: &HttpRequest,
    started_at: std::time::Instant,
    log_or_bill_id: &str,
    err: String,
) -> HttpResponse {
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(req),
        category: crate::audit::AuditCategory::Billing,
        action: crate::audit::AuditAction::Rollback,
        status_code: StatusCode::BAD_REQUEST.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("BillResource".to_string()),
        resource_id: Some(log_or_bill_id.to_string()),
        summary: format!("Rollback failed for '{}': {}", log_or_bill_id, err),
        metadata: Some(serde_json::json!({ "targetId": log_or_bill_id })),
        ..Default::default()
    });
    HttpResponse::BadRequest().json(serde_json::json!({
        "success": false,
        "error": err
    }))
}

/// Rollback a bill action (allowed for Admin)
/// POST /api/v1/bills/rollback/{id}
pub async fn rollback_bill(
    path: web::Path<String>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let log_or_bill_id = path.into_inner();

    let target_bill_id = crate::log::peek_rollback_bill_id(&log_or_bill_id);
    let target_bill_opt = match target_bill_id {
        Some(bid) => {
            let cached = {
                let cache = s_data.cache.read().await;
                cache.read(ResourceName::BillResource, bid)
            };
            match cached {
                Some(b) => Some(b),
                None => s_data
                    .db
                    .read_resource(ResourceName::BillResource, bid)
                    .await
                    .ok()
                    .filter(|b| b.id.is_some()),
            }
        }
        None => None,
    };

    let rb_audit_required = match enforce_bill_mutation_access(
        &req,
        &s_data,
        target_bill_opt.as_ref(),
        &[
            crate::permissions::action::VOID,
            crate::permissions::action::CANCEL,
        ],
        &[crate::roles::Roles::SuperAdmin],
        "Rolling back bills requires SuperAdmin access.",
    )
    .await
    {
        Ok(aud) => aud,
        Err(resp) => return resp,
    };

    let admin_user = req
        .extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone())
        .unwrap_or_else(|| "admin@narayanisangh.com".to_string());

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    if !tenant_ctx.is_unrestricted_all_branches() {
        if let Ok(bill_id) = log_or_bill_id.trim().parse::<i32>() {
            let allowed = {
                let cache = s_data.cache.read().await;
                cache
                    .read_ref(ResourceName::BillResource, bill_id)
                    .is_none_or(|b| tenant_ctx.allows_resource(b))
            };
            if !allowed {
                let denied = crate::permissions::build_tenant_denied_body(
                    "Forbidden: cannot rollback a bill outside your assigned sanghBranch tenant.",
                    Some("BillResource"),
                    Some(crate::permissions::action::VOID),
                    None,
                    Vec::new(),
                    false,
                );
                return api_forbidden_from_body("TENANT_ACCESS_DENIED", denied, &req);
            }
        }
    }

    match crate::log::rollback_action(&log_or_bill_id, &admin_user, &s_data).await {
        Ok(restored_resource) => {
            dispatch_bill_payment_webhook(
                &s_data,
                &restored_resource,
                LODBOD_EVENT_PAYMENT_CHANGED,
                false,
            )
            .await;
            crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
                req: Some(&req),
                category: crate::audit::AuditCategory::Billing,
                action: crate::audit::AuditAction::Rollback,
                status_code: StatusCode::OK.as_u16(),
                started_at: Some(started_at),
                resource_name: Some("BillResource".to_string()),
                resource_id: restored_resource
                    .id
                    .map(|i| i.to_string())
                    .or_else(|| Some(log_or_bill_id.clone())),
                summary: format!("Rolled back bill action for '{}'", log_or_bill_id),
                after_state: restored_resource.inner_content.clone(),
                metadata: Some(serde_json::json!({
                    "targetId": log_or_bill_id,
                    "auditRequired": rb_audit_required,
                })),
                ..Default::default()
            });
            HttpResponse::Ok().json(serde_json::json!({
                "success": true,
                "message": format!("Successfully rolled back bill action for '{}'", log_or_bill_id),
                "data": restored_resource
            }))
        }
        Err(err) => rollback_bill_error_response(&req, started_at, &log_or_bill_id, err),
    }
}

/// Get all bill audit logs (SuperAdmin only)
/// GET /api/v1/bills/logs
pub async fn get_bill_logs(req: HttpRequest) -> HttpResponse {
    if req.extensions().get::<crate::auth::Claims>().is_some()
        && !crate::actions::is_super_admin(&req)
    {
        let denied = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(&req).as_deref(),
            &[crate::roles::Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("BillResource"),
            Some(crate::permissions::action::READ),
            Some("Viewing bill audit logs requires SuperAdmin access."),
        );
        return api_forbidden_from_body("PERMISSION_DENIED", denied, &req);
    }
    let logs = crate::log::get_all_logs();
    HttpResponse::Ok().json(logs)
}

/// Get bill audit logs for a specific bill (SuperAdmin only)
/// GET /api/v1/bills/logs/{bill_id}
pub async fn get_bill_logs_by_bill_id(
    path: web::Path<i32>,
    req: HttpRequest,
) -> HttpResponse {
    if req.extensions().get::<crate::auth::Claims>().is_some()
        && !crate::actions::is_super_admin(&req)
    {
        let denied = crate::permissions::build_role_denied_body(
            crate::permissions::caller_role_name(&req).as_deref(),
            &[crate::roles::Roles::SuperAdmin],
            Some(format!("{} {}", req.method(), req.path())),
            Some("BillResource"),
            Some(crate::permissions::action::READ),
            Some("Viewing bill audit logs requires SuperAdmin access."),
        );
        return api_forbidden_from_body("PERMISSION_DENIED", denied, &req);
    }
    let bill_id = path.into_inner();
    let logs = crate::log::get_logs_for_bill(bill_id);
    HttpResponse::Ok().json(logs)
}

// =========================================================================
// 6. Webhook Outbox Helper
// =========================================================================

// =========================================================================
// 7. Unit Tests
// =========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_vehicle_number() {
        assert_eq!(normalize_vehicle_number("BA-00-PA-0000"), "BA00PA0000");
        assert_eq!(normalize_vehicle_number("state 6 G AA 3445"), "STATE6GAA3445");
        assert_eq!(normalize_vehicle_number("Ga Pra-15-23-KHA-5555"), "GAPRA1523KHA5555");
    }

    #[test]
    fn test_resolve_owners_single_owner() {
        let inner = serde_json::json!({
            "Owners": [
                {
                    "Name": "Ram Bahadur",
                    "Phone": "9800000000"
                }
            ]
        });

        let resolution = resolve_owners_from_inner(&inner).expect("expected resolution");
        assert!(resolution.same_person);
        assert_eq!(resolution.main_owner.as_ref().unwrap().name, "Ram Bahadur");
        assert_eq!(resolution.paper_owner.as_ref().unwrap().name, "Ram Bahadur");
        assert!(resolution.main_owner.unwrap().is_main_owner);
        assert!(resolution.paper_owner.unwrap().is_paper_owner);
    }

    #[test]
    fn test_resolve_owners_different_owners() {
        let inner = serde_json::json!({
            "Owners": [
                {
                    "Name": "Ram Bahadur",
                    "Phone": "9800000000"
                },
                {
                    "Name": "Hari Bahadur",
                    "Phone": "9700000000"
                }
            ]
        });

        let resolution = resolve_owners_from_inner(&inner).expect("expected resolution");
        assert!(!resolution.same_person);
        let main = resolution.main_owner.unwrap();
        let paper = resolution.paper_owner.unwrap();

        assert_eq!(main.name, "Ram Bahadur");
        assert!(main.is_main_owner);
        assert!(!main.is_paper_owner);

        assert_eq!(paper.name, "Hari Bahadur");
        assert!(!paper.is_main_owner);
        assert!(paper.is_paper_owner);
    }

    #[test]
    fn test_resolve_owners_identical_two_owners() {
        let inner = serde_json::json!({
            "Owners": [
                {
                    "Name": "Ram Bahadur",
                    "Phone": "9800000000"
                },
                {
                    "Name": "Ram Bahadur",
                    "Phone": "9800000000"
                }
            ]
        });

        let resolution = resolve_owners_from_inner(&inner).expect("expected resolution");
        assert!(resolution.same_person);
        assert!(resolution.main_owner.unwrap().is_main_owner);
        assert!(resolution.paper_owner.unwrap().is_paper_owner);
    }

    #[test]
    fn test_resolve_owners_empty_or_missing() {
        let empty = serde_json::json!({ "Owners": [] });
        assert_eq!(resolve_owners_from_inner(&empty), None);

        let missing = serde_json::json!({});
        assert_eq!(resolve_owners_from_inner(&missing), None);
    }

    #[test]
    fn test_generate_applicable_fees_unpaid() {
        let fees = generate_applicable_fees(None, None, &[]);
        assert_eq!(fees.len(), 2);

        // Fee 1: Monthly Sadahitkosh Sulka
        assert_eq!(fees[0].fee_id, "FEE-01");
        assert_eq!(fees[0].billing_period_type, "MONTH");
        assert_eq!(fees[0].fiscal_year_eligibility, "CURRENT_YEAR_ONLY");
        assert_eq!(fees[0].fiscal_year, "2083/2084");
        assert_eq!(fees[0].periods.len(), 12);
        assert!(fees[0].periods.iter().all(|p| p.status == "UNPAID" && p.payable));

        // Fee 2: Yearly Membership
        assert_eq!(fees[1].fee_id, "FEE-02");
        assert_eq!(fees[1].fiscal_year, "2083/2084");
        assert_eq!(fees[1].billing_period_type, "YEAR");
        assert_eq!(fees[1].periods[0].status, "UNPAID");
        assert!(fees[1].periods[0].payable);
    }

    #[test]
    fn test_generate_applicable_fees_with_paid_history() {
        let paid = vec![PaymentHistoryItem {
            billing_id: "BILL-100".to_string(),
            fee_id: "FEE-01".to_string(),
            fee_title: "Sadahitkosh Sulka".to_string(),
            amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            fiscal_year: "2083/2084".to_string(),
            billing_period: "2083-06".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "CASH".to_string(),
            payment_date: "2026-09-15".to_string(),
            receipt_number: "REC-00120".to_string(),
            due_date: Some("2026-09-30".to_string()),
            lodbod_payment_reference_id: None,
            receipt_url: None,
            items: Vec::new(),
        }];

        let fees = generate_applicable_fees(None, None, &paid);
        assert_eq!(fees[0].periods.len(), 11);
        assert!(!fees[0].periods.iter().any(|p| p.period_id == "2083-06"));
        assert!(fees[0]
            .periods
            .iter()
            .all(|p| p.status == "UNPAID" && p.payable));

        let p_2083_07 = fees[0].periods.iter().find(|p| p.period_id == "2083-07").unwrap();
        assert_eq!(p_2083_07.status, "UNPAID");
        assert!(p_2083_07.payable);
    }

    #[test]
    fn test_generate_applicable_fees_different_fiscal_years() {
        let fees_2081 = generate_applicable_fees(None, Some("2081/2082".to_string()), &[]);
        assert_eq!(fees_2081[0].fiscal_year, "2081/2082");
        assert_eq!(fees_2081[0].periods.len(), 12);
        assert_eq!(fees_2081[0].periods[0].period_id, "2081-04");
        assert_eq!(fees_2081[0].periods[0].period_label, "2081 Shrawan");
        assert_eq!(fees_2081[0].periods[0].due_date.as_deref(), Some("2024-08-15"));
        assert_eq!(fees_2081[0].periods[2].period_id, "2081-06");
        assert_eq!(fees_2081[0].periods[2].period_label, "2081 Ashwin");
        assert_eq!(fees_2081[0].periods[2].due_date.as_deref(), Some("2024-09-30"));
        assert_eq!(fees_2081[0].periods[11].period_id, "2082-03");
        assert_eq!(fees_2081[0].periods[11].period_label, "2082 Asar");
        assert_eq!(fees_2081[0].periods[11].due_date.as_deref(), Some("2025-06-30"));

        let fees_2080 = generate_applicable_fees(None, Some("2080/81".to_string()), &[]);
        assert_eq!(fees_2080[0].fiscal_year, "2080/81");
        assert_eq!(fees_2080[0].periods[0].period_id, "2080-04");
        assert_eq!(fees_2080[0].periods[7].period_id, "2080-11");
        // 2024 is leap year: Falgun AD month is Feb 2024 -> 29 days
        assert_eq!(fees_2080[0].periods[7].due_date.as_deref(), Some("2024-02-29"));
    }

    #[test]
    fn test_extract_payment_history_for_vehicle() {
        let bill1 = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-28",
                "paymentMethod": "CASH",
                "receiptNumber": "REC-0001",
                "fiscalYearId": "2083/84",
                "vehicle": {
                    "id": "101",
                    "vehicleNumber": "BA-00-PA-0000"
                },
                "items": [
                    {
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "ruleId": "1",
                        "periodId": "2083-04"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let bill2 = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-29",
                "paymentMethod": "eSewa",
                "receiptNumber": "ONL-0002",
                "fiscalYearId": "2083/84",
                "status": "DELETED", // Soft deleted bill should be ignored
                "vehicle": {
                    "id": "101",
                    "vehicleNumber": "BA-00-PA-0000"
                },
                "items": [
                    {
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let history = extract_payment_history_for_vehicle("101", "BA-00-PA-0000", &[bill1, bill2]);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].receipt_number, "REC-0001");
        assert_eq!(history[0].payment_method, "CASH");
    }

    #[test]
    fn test_receipt_counter_increment() {
        let r1 = get_next_receipt_number();
        let r2 = get_next_receipt_number();
        assert!(r1.starts_with("ONL-"));
        assert!(r2.starts_with("ONL-"));
        assert_ne!(r1, r2);
    }

    #[actix_web::test]
    async fn test_authenticate_lodbod_request_success_with_bearer() {
        let req = actix_web::test::TestRequest::default()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        assert!(authenticate_lodbod_request(&req).is_ok());
    }

    #[actix_web::test]
    async fn test_authenticate_lodbod_request_missing_header() {
        let req = actix_web::test::TestRequest::default().to_http_request();
        let err = authenticate_lodbod_request(&req).err().unwrap();
        assert_eq!(err.error.code, "UNAUTHORIZED");
        assert_eq!(err.error.message, "Missing Authorization header");
    }

    #[actix_web::test]
    async fn test_authenticate_lodbod_request_invalid_scheme() {
        let req = actix_web::test::TestRequest::default()
            .insert_header(("Authorization", "Basic dXNlcjpwYXNz"))
            .to_http_request();
        let err = authenticate_lodbod_request(&req).err().unwrap();
        assert_eq!(err.error.code, "UNAUTHORIZED");
        assert_eq!(err.error.message, "Bearer token required");
    }

    #[actix_web::test]
    async fn test_extract_request_id() {
        let req = actix_web::test::TestRequest::default()
            .insert_header(("X-Correlation-ID", "corr-test-12345"))
            .to_http_request();
        assert_eq!(extract_request_id(&req), "corr-test-12345");

        let req2 = actix_web::test::TestRequest::default().to_http_request();
        assert!(extract_request_id(&req2).starts_with("req-"));
    }

    #[test]
    fn test_submit_payment_request_deserialization() {
        let json_data = r#"{
            "lodbodPaymentReferenceId": "LB-PAY-1001",
            "esewaTransactionId": "ESEWA-987654",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:30:00+05:45",
            "vehicleId": "VH-101",
            "vehicleNumber": "BA-00-PA-0000",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [
                {
                    "feeId": "FEE-01",
                    "feeTitle": "Sadahitkosh Sulka",
                    "fiscalYear": "2083/84",
                    "billingPeriodType": "MONTH",
                    "periods": [
                        {
                            "periodId": "2083-07",
                            "amount": "2000.00"
                        }
                    ]
                }
            ]
        }"#;

        let parsed: SubmitVehiclePaymentRequest = serde_json::from_str(json_data).expect("deserialization failed");
        assert_eq!(parsed.lodbod_payment_reference_id, "LB-PAY-1001");
        assert_eq!(parsed.transaction_id, "ESEWA-987654");
        assert_eq!(parsed.paid_amount, "2000.00");
        assert_eq!(parsed.selected_fees.len(), 1);
        assert_eq!(parsed.selected_fees[0].fee_id, "FEE-01");
    }

    #[test]
    fn test_get_billing_details_request_deserialization() {
        let valid_json = r#"{
            "vehicles": [
                {
                    "vehicleId": "VH-101",
                    "sthaniyaBranch": "Loadboard sthaniya",
                    "vehicleNumber": "BA-00-PA-0000"
                }
            ]
        }"#;

        let parsed: GetVehicleBillingDetailsRequest =
            serde_json::from_str(valid_json).expect("deserialization failed");
        assert_eq!(parsed.vehicles.len(), 1);
        assert_eq!(parsed.vehicles[0].vehicle_id, "VH-101");
        assert_eq!(parsed.vehicles[0].sthaniya_branch, "Loadboard sthaniya");
        assert_eq!(parsed.vehicles[0].vehicle_number, "BA-00-PA-0000");

        let missing_id_json = r#"{
            "vehicles": [
                {
                    "sthaniyaBranch": "Loadboard sthaniya",
                    "vehicleNumber": "BA-01-PA-9999"
                }
            ]
        }"#;
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(missing_id_json).is_err());

        let missing_num_json = r#"{
            "vehicles": [
                {
                    "vehicleId": "VH-101",
                    "sthaniyaBranch": "Loadboard sthaniya"
                }
            ]
        }"#;
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(missing_num_json).is_err());

        let missing_branch_json = r#"{
            "vehicles": [
                {
                    "vehicleId": "VH-101",
                    "vehicleNumber": "BA-00-PA-0000"
                }
            ]
        }"#;
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(missing_branch_json).is_err());
    }

    fn parse_sse_payment_events(body: &[u8]) -> Vec<(String, Value)> {
        let text = String::from_utf8_lossy(body);
        let mut out = Vec::new();
        for block in text.split("\n\n") {
            let trimmed = block.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut event_name = String::new();
            let mut data_raw = String::new();
            for line in trimmed.lines() {
                if let Some(ev) = line.strip_prefix("event:") {
                    event_name = ev.trim().to_string();
                } else if let Some(d) = line.strip_prefix("data:") {
                    data_raw = d.trim().to_string();
                }
            }
            if !data_raw.is_empty() {
                let parsed: Value =
                    serde_json::from_str(&data_raw).expect("valid JSON in SSE data field");
                out.push((event_name, parsed));
            }
        }
        out
    }

    #[test]
    fn test_payment_status_response_serialization() {
        let status_data = PaymentStatusResponseData {
            lodbod_payment_reference_id: "LB-PAY-1001".to_string(),
            transaction_id: "ESEWA-987654".to_string(),
            overall_status: "PARTIALLY_RECONCILED".to_string(),
            vehicles: vec![
                PaymentStatusVehicleItem {
                    vehicle_id: "VH-101".to_string(),
                    status: "SUCCESS".to_string(),
                    billing_id: Some("BILL-501".to_string()),
                    receipt_number: Some("ONL-000123".to_string()),
                    receipt_status: Some("GENERATED".to_string()),
                    receipt_url: Some("/files/receipt-ONL-000123.pdf".to_string()),
                },
                PaymentStatusVehicleItem {
                    vehicle_id: "VH-102".to_string(),
                    status: "RECONCILIATION_REQUIRED".to_string(),
                    billing_id: None,
                    receipt_number: None,
                    receipt_status: Some("NOT_CREATED".to_string()),
                    receipt_url: None,
                },
            ],
        };

        let json = serde_json::to_string(&status_data).expect("serialization failed");
        assert!(json.contains("PARTIALLY_RECONCILED"));
        assert!(json.contains("ONL-000123"));
        assert!(json.contains("RECONCILIATION_REQUIRED"));
    }

    #[test]
    fn test_payment_update_payload_serialization() {
        let payload = LodbodPaymentUpdatePayload {
            event_id: "EVT-1001".to_string(),
            event_type: "BILLING_PAYMENT_RECORDED".to_string(),
            occurred_at: "2026-10-28T11:45:00+05:45".to_string(),
            sthaniya_branch: "Loadboard sthaniya".to_string(),
            vehicle_id: "VH-101".to_string(),
            vehicle_number: "BA-00-PA-0000".to_string(),
            billing_id: "BILL-501".to_string(),
            fee_id: "FEE-01".to_string(),
            fee_title: "Sadahitkosh Sulka".to_string(),
            fiscal_year: "2083/2084".to_string(),
            billing_period: "2083-07".to_string(),
            amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "CASH".to_string(),
            payment_date: "2026-10-28".to_string(),
            receipt_number: "REC-00123".to_string(),
            receipt_url: None,
            due_date: Some("2026-10-31".to_string()),
            lodbod_payment_reference_id: None,
            transaction_id: None,
            items: Vec::new(),
        };

        let json = serde_json::to_string(&payload).expect("serialization failed");
        assert!(json.contains("EVT-1001"));
        assert!(json.contains("BILLING_PAYMENT_RECORDED"));
        assert!(json.contains("\"sthaniyaBranch\":\"Loadboard sthaniya\""));
        assert!(!json.contains("organizationCode"));
    }

    #[actix_web::test]
    async fn test_bill_routes_middleware_roles() {
        use actix_web::{App, test, http::StatusCode, http::header::AUTHORIZATION};

        // Dummy handlers to test middleware enforcement
        async fn dummy_ok() -> HttpResponse {
            HttpResponse::Ok().body("success")
        }

        let app = test::init_service(
            App::new()
                .service(
                    web::scope("/api/v1/bills")
                        .service(
                            web::resource("/create")
                                .route(web::post().to(dummy_ok))
                                .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                                    crate::roles::Roles::User,
                                    crate::roles::Roles::Admin,
                                    crate::roles::Roles::Operator,
                                ])),
                        )
                        .service(
                            web::resource("/modify/{id}")
                                .route(web::put().to(dummy_ok))
                                .wrap(crate::middleware::AuthMiddleware::with_role(crate::roles::Roles::Operator)),
                        )
                        .service(
                            web::resource("/delete/{id}")
                                .route(web::delete().to(dummy_ok))
                                .wrap(crate::middleware::AuthMiddleware::with_role(crate::roles::Roles::Admin)),
                        )
                        .service(
                            web::resource("/rollback/{id}")
                                .route(web::post().to(dummy_ok))
                                .wrap(crate::middleware::AuthMiddleware::with_role(crate::roles::Roles::Admin)),
                        )
                        .service(
                            web::resource("/logs")
                                .route(web::get().to(dummy_ok))
                                .wrap(crate::middleware::AuthMiddleware::with_role(crate::roles::Roles::Admin)),
                        ),
                )
        ).await;

        let user_token = crate::auth::create_jwt_with_role("user@test.com", &crate::roles::Roles::User).unwrap();
        let operator_token = crate::auth::create_jwt_with_role("operator@test.com", &crate::roles::Roles::Operator).unwrap();
        let admin_token = crate::auth::create_jwt_with_role("admin@test.com", &crate::roles::Roles::Admin).unwrap();

        // 1. Create is allowed for all roles (User, Operator, Admin)
        let req_user_create = test::TestRequest::post()
            .uri("/api/v1/bills/create")
            .insert_header((AUTHORIZATION, format!("Bearer {}", user_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_user_create).await.status(), StatusCode::OK);

        let req_op_create = test::TestRequest::post()
            .uri("/api/v1/bills/create")
            .insert_header((AUTHORIZATION, format!("Bearer {}", operator_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_op_create).await.status(), StatusCode::OK);

        let req_admin_create = test::TestRequest::post()
            .uri("/api/v1/bills/create")
            .insert_header((AUTHORIZATION, format!("Bearer {}", admin_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_admin_create).await.status(), StatusCode::OK);

        // 2. Modify is allowed for Operator, forbidden for User and Admin
        let req_op_modify = test::TestRequest::put()
            .uri("/api/v1/bills/modify/101")
            .insert_header((AUTHORIZATION, format!("Bearer {}", operator_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_op_modify).await.status(), StatusCode::OK);

        let req_user_modify = test::TestRequest::put()
            .uri("/api/v1/bills/modify/101")
            .insert_header((AUTHORIZATION, format!("Bearer {}", user_token)))
            .to_request();
        let err = test::try_call_service(&app, req_user_modify).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

        let req_admin_modify = test::TestRequest::put()
            .uri("/api/v1/bills/modify/101")
            .insert_header((AUTHORIZATION, format!("Bearer {}", admin_token)))
            .to_request();
        let err = test::try_call_service(&app, req_admin_modify).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

        // 3. Delete is allowed ONLY for Admin, forbidden for User and Operator
        let req_admin_del = test::TestRequest::delete()
            .uri("/api/v1/bills/delete/101")
            .insert_header((AUTHORIZATION, format!("Bearer {}", admin_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_admin_del).await.status(), StatusCode::OK);

        let req_user_del = test::TestRequest::delete()
            .uri("/api/v1/bills/delete/101")
            .insert_header((AUTHORIZATION, format!("Bearer {}", user_token)))
            .to_request();
        let err = test::try_call_service(&app, req_user_del).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

        let req_op_del = test::TestRequest::delete()
            .uri("/api/v1/bills/delete/101")
            .insert_header((AUTHORIZATION, format!("Bearer {}", operator_token)))
            .to_request();
        let err = test::try_call_service(&app, req_op_del).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

        // 4. Rollback is allowed for Admin, forbidden for User and Operator
        let req_admin_rollback = test::TestRequest::post()
            .uri("/api/v1/bills/rollback/LOG-1")
            .insert_header((AUTHORIZATION, format!("Bearer {}", admin_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_admin_rollback).await.status(), StatusCode::OK);

        let req_user_rollback = test::TestRequest::post()
            .uri("/api/v1/bills/rollback/LOG-1")
            .insert_header((AUTHORIZATION, format!("Bearer {}", user_token)))
            .to_request();
        let err = test::try_call_service(&app, req_user_rollback).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

        let req_op_rollback = test::TestRequest::post()
            .uri("/api/v1/bills/rollback/LOG-1")
            .insert_header((AUTHORIZATION, format!("Bearer {}", operator_token)))
            .to_request();
        let err = test::try_call_service(&app, req_op_rollback).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

        // 5. Logs are allowed for Admin, forbidden for User and Operator
        let req_admin_logs = test::TestRequest::get()
            .uri("/api/v1/bills/logs")
            .insert_header((AUTHORIZATION, format!("Bearer {}", admin_token)))
            .to_request();
        assert_eq!(test::call_service(&app, req_admin_logs).await.status(), StatusCode::OK);

        let req_user_logs = test::TestRequest::get()
            .uri("/api/v1/bills/logs")
            .insert_header((AUTHORIZATION, format!("Bearer {}", user_token)))
            .to_request();
        let err = test::try_call_service(&app, req_user_logs).await.err().expect("expected 403 forbidden");
        assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
    }

    // =========================================================================
    // Fiscal Year Parsing Tests
    // =========================================================================

    #[test]
    fn test_parse_fiscal_year_full_format() {
        assert_eq!(parse_fiscal_year("2083/2084"), (2083, 2084));
        assert_eq!(parse_fiscal_year("2081/2082"), (2081, 2082));
        assert_eq!(parse_fiscal_year("2075/2076"), (2075, 2076));
    }

    #[test]
    fn test_parse_fiscal_year_short_format() {
        assert_eq!(parse_fiscal_year("2083/84"), (2083, 2084));
        assert_eq!(parse_fiscal_year("2080/81"), (2080, 2081));
        assert_eq!(parse_fiscal_year("2079/80"), (2079, 2080));
    }

    #[test]
    fn test_parse_fiscal_year_century_boundary() {
        assert_eq!(parse_fiscal_year("2099/00"), (2099, 2100));
        assert_eq!(parse_fiscal_year("2099/2100"), (2099, 2100));
    }

    #[test]
    fn test_parse_fiscal_year_single_year() {
        assert_eq!(parse_fiscal_year("2085"), (2085, 2086));
        assert_eq!(parse_fiscal_year("2080"), (2080, 2081));
    }

    #[test]
    fn test_parse_fiscal_year_whitespace_handling() {
        assert_eq!(parse_fiscal_year("  2082 / 2083  "), (2082, 2083));
        assert_eq!(parse_fiscal_year("\t2081 / 82\n"), (2081, 2082));
    }

    #[test]
    fn test_parse_fiscal_year_invalid_fallback() {
        assert_eq!(parse_fiscal_year(""), (2083, 2084));
        assert_eq!(parse_fiscal_year("invalid"), (2083, 2084));
        assert_eq!(parse_fiscal_year("abc/def"), (2083, 2084));
        assert_eq!(parse_fiscal_year("2083/abc"), (2083, 2084));
        assert_eq!(parse_fiscal_year("/2084"), (2083, 2084));
    }

    // =========================================================================
    // Month Periods & End Dates Tests
    // =========================================================================

    #[test]
    fn test_generate_month_periods_count_and_sequence() {
        let periods = generate_month_periods("2083/2084");
        assert_eq!(periods.len(), 12);

        let expected_ids = [
            "2083-04", "2083-05", "2083-06", "2083-07", "2083-08", "2083-09",
            "2083-10", "2083-11", "2083-12", "2084-01", "2084-02", "2084-03",
        ];
        for (i, expected_id) in expected_ids.iter().enumerate() {
            assert_eq!(periods[i].0, *expected_id);
        }
    }

    #[test]
    fn test_generate_month_periods_labels() {
        let periods = generate_month_periods("2083/2084");
        let expected_labels = [
            "2083 Shrawan", "2083 Bhadra", "2083 Ashwin", "2083 Kartik",
            "2083 Mangsir", "2083 Poush", "2083 Magh", "2083 Falgun",
            "2083 Chaitra", "2084 Baisakh", "2084 Jestha", "2084 Asar",
        ];
        for (i, expected_label) in expected_labels.iter().enumerate() {
            assert_eq!(periods[i].1, *expected_label);
        }
    }

    #[test]
    fn test_generate_month_periods_leap_year_falgun() {
        // BS 2080/81 -> AD 2023/2024 (2024 is leap year: Feb 29)
        let periods_2080 = generate_month_periods("2080/81");
        assert_eq!(periods_2080[7].0, "2080-11");
        assert_eq!(periods_2080[7].2, "2024-02-29");

        // BS 2083/84 -> AD 2026/2027 (2027 is non-leap year: Feb 28)
        let periods_2083 = generate_month_periods("2083/84");
        assert_eq!(periods_2083[7].0, "2083-11");
        assert_eq!(periods_2083[7].2, "2027-02-28");

        // BS 2084/85 -> AD 2027/2028 (2028 is leap year: Feb 29)
        let periods_2084 = generate_month_periods("2084/85");
        assert_eq!(periods_2084[7].0, "2084-11");
        assert_eq!(periods_2084[7].2, "2028-02-29");
    }

    #[test]
    fn test_generate_month_periods_due_dates_validity() {
        use crate::date::{check_ad_bs, DateParams, DateType};
        let periods = generate_month_periods("2083/2084");
        for (pid, _, due) in periods {
            let params: DateParams = due.as_str().into();
            assert!(params.month >= 1 && params.month <= 12, "Invalid month in {}", pid);
            assert!(params.day >= 1 && params.day <= 31, "Invalid day in {}", pid);
            let check = check_ad_bs(params);
            assert_eq!(check, DateType::AD, "Due date must be in AD range for {}", pid);
        }
    }

    // =========================================================================
    // Fee Generation Tests
    // =========================================================================

    #[test]
    fn test_generate_applicable_fees_with_vehicle_details() {
        let v_details = serde_json::json!({
            "vehicleCategory": "Truck",
            "vehicleType": "Heavy Cargo 16T"
        });
        let fees = generate_applicable_fees(Some(v_details.clone()), None, &[]);
        assert_eq!(fees[0].vehicle_details, Some(v_details.clone()));
        assert_eq!(fees[1].vehicle_details, Some(v_details));
    }

    #[test]
    fn test_generate_applicable_fees_all_months_paid() {
        let mut paid = Vec::new();
        let periods = generate_month_periods("2083/2084");
        for (i, (pid, _, due)) in periods.iter().enumerate() {
            paid.push(PaymentHistoryItem {
                billing_id: format!("BILL-{}", i + 1),
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                amount: "2000.00".to_string(),
                currency: "NPR".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period: pid.clone(),
                payment_status: "PAID".to_string(),
                payment_method: "eSewa".to_string(),
                payment_date: "2026-10-01".to_string(),
                receipt_number: format!("REC-{:04}", i + 1),
                due_date: Some(due.clone()),
                lodbod_payment_reference_id: Some("LB-PAY-001".to_string()),
                receipt_url: None,
                items: Vec::new(),
            });
        }

        let fees = generate_applicable_fees(None, None, &paid);
        assert!(fees[0].periods.is_empty());
    }

    #[test]
    fn test_generate_applicable_fees_unmatched_fee_id_ignored() {
        let paid = vec![PaymentHistoryItem {
            billing_id: "BILL-99".to_string(),
            fee_id: "FEE-99".to_string(),
            fee_title: "Other Fee".to_string(),
            amount: "1000.00".to_string(),
            currency: "NPR".to_string(),
            fiscal_year: "2083/2084".to_string(),
            billing_period: "2083-04".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "CASH".to_string(),
            payment_date: "2026-08-10".to_string(),
            receipt_number: "REC-0099".to_string(),
            due_date: None,
            lodbod_payment_reference_id: None,
            receipt_url: None,
            items: Vec::new(),
        }];

        let fees = generate_applicable_fees(None, None, &paid);
        // Fee 1 month 2083-04 should still be UNPAID
        let p_04 = fees[0].periods.iter().find(|p| p.period_id == "2083-04").unwrap();
        assert_eq!(p_04.status, "UNPAID");
        assert!(p_04.payable);
    }

    #[test]
    fn test_generate_applicable_fees_membership_paid_cross_format() {
        // Membership paid using short format "2083/84"
        let paid = vec![PaymentHistoryItem {
            billing_id: "BILL-200".to_string(),
            fee_id: "FEE-02".to_string(),
            fee_title: "सदस्यता नविकरण शूल्क".to_string(),
            amount: "500.00".to_string(),
            currency: "NPR".to_string(),
            fiscal_year: "2083/84".to_string(),
            billing_period: "2083/84".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "eSewa".to_string(),
            payment_date: "2026-08-20".to_string(),
            receipt_number: "REC-0200".to_string(),
            due_date: Some("2026-10-31".to_string()),
            lodbod_payment_reference_id: None,
            receipt_url: None,
            items: Vec::new(),
        }];

        // Fees generated with default full format "2083/2084"
        let fees = generate_applicable_fees(None, None, &paid);
        assert!(fees[1].periods.is_empty());
    }

    #[test]
    fn test_generate_applicable_fees_membership_paid_mismatched_year() {
        let paid = vec![PaymentHistoryItem {
            billing_id: "BILL-201".to_string(),
            fee_id: "FEE-02".to_string(),
            fee_title: "सदस्यता नविकरण शूल्क".to_string(),
            amount: "500.00".to_string(),
            currency: "NPR".to_string(),
            fiscal_year: "2081/2082".to_string(),
            billing_period: "2081/2082".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "CASH".to_string(),
            payment_date: "2024-08-20".to_string(),
            receipt_number: "REC-0201".to_string(),
            due_date: None,
            lodbod_payment_reference_id: None,
            receipt_url: None,
            items: Vec::new(),
        }];

        // Current year 2083/2084 should NOT match past year 2081/2082
        let fees = generate_applicable_fees(None, None, &paid);
        assert_eq!(fees[1].periods[0].status, "UNPAID");
        assert!(fees[1].periods[0].payable);
    }

    // =========================================================================
    // Vehicle Normalization Tests
    // =========================================================================

    #[test]
    fn test_normalize_vehicle_number_edge_cases() {
        assert_eq!(normalize_vehicle_number("  ba 01 pa 1234  "), "BA01PA1234");
        assert_eq!(normalize_vehicle_number("LU.2.KHA/9999_A*B"), "LU2KHA9999AB");
        assert_eq!(normalize_vehicle_number(""), "");
        assert_eq!(normalize_vehicle_number("--- ... /// *** ###"), "");
        assert_eq!(normalize_vehicle_number("ME1JA1000"), "ME1JA1000");
    }

    // =========================================================================
    // Owner Resolution Tests
    // =========================================================================

    #[test]
    fn test_resolve_owners_same_name_different_phone() {
        let inner = serde_json::json!({
            "Owners": [
                { "Name": "Ram Bahadur", "Phone": "9800000001" },
                { "Name": "Ram Bahadur", "Phone": "9800000002" }
            ]
        });
        let res = resolve_owners_from_inner(&inner).unwrap();
        assert!(!res.same_person, "Different phone numbers must mean distinct persons");
        assert!(res.main_owner.unwrap().is_main_owner);
        assert!(res.paper_owner.unwrap().is_paper_owner);
    }

    #[test]
    fn test_resolve_owners_same_name_empty_phone() {
        let inner = serde_json::json!({
            "Owners": [
                { "Name": "Ram Bahadur", "Phone": "" },
                { "Name": "Ram Bahadur", "Phone": "" }
            ]
        });
        let res = resolve_owners_from_inner(&inner).unwrap();
        assert!(!res.same_person, "Empty phone numbers should not produce identity match");
    }

    #[test]
    fn test_resolve_owners_case_insensitive_name_matching() {
        let inner = serde_json::json!({
            "Owners": [
                { "Name": "rAm bAhAdUr", "Phone": "9800000000" },
                { "Name": "RAM BAHADUR", "Phone": "9800000000" }
            ]
        });
        let res = resolve_owners_from_inner(&inner).unwrap();
        assert!(res.same_person);
    }

    #[test]
    fn test_resolve_owners_more_than_two_owners() {
        let inner = serde_json::json!({
            "Owners": [
                { "Name": "First Owner", "Phone": "9800000001" },
                { "Name": "Second Owner", "Phone": "9800000002" },
                { "Name": "Third Owner", "Phone": "9800000003" }
            ]
        });
        let res = resolve_owners_from_inner(&inner).unwrap();
        assert!(!res.same_person);
        assert_eq!(res.main_owner.unwrap().name, "First Owner");
        assert_eq!(res.paper_owner.unwrap().name, "Second Owner");
    }

    #[test]
    fn test_resolve_owners_invalid_inner_structures() {
        // Owners is a string instead of array
        let invalid1 = serde_json::json!({ "Owners": "Ram Bahadur" });
        assert_eq!(resolve_owners_from_inner(&invalid1), None);

        // Owners array contains object without Name
        let invalid2 = serde_json::json!({
            "Owners": [{ "Phone": "9800000000" }]
        });
        assert_eq!(resolve_owners_from_inner(&invalid2), None);
    }

    // =========================================================================
    // Payment History Extraction Tests
    // =========================================================================

    #[test]
    fn test_extract_payment_history_matching_variations() {
        let bill_by_id = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-25",
                "paymentMethod": "CASH",
                "receiptNumber": "REC-0010",
                "fiscalYearId": "2083/84",
                "vehicle": {
                    "id": "VH-999",
                    "vehicleNumber": "NA-01-KHA-1111"
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2083-04" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let bill_by_num = DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-26",
                "paymentMethod": "eSewa",
                "receiptNumber": "REC-0011",
                "fiscalYearId": "2083/84",
                "vehicle": {
                    "id": "DIFFERENT-ID",
                    "vehicleNumber": "na 01 kha 1111" // normalized match
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2083-05" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let bill_unrelated = DatabaseResource {
            id: Some(12),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-27",
                "paymentMethod": "CASH",
                "receiptNumber": "REC-0012",
                "fiscalYearId": "2083/84",
                "vehicle": {
                    "id": "OTHER-ID",
                    "vehicleNumber": "BA-99-PA-9999"
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0 }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let all_bills = vec![bill_by_id, bill_by_num, bill_unrelated];
        let history = extract_payment_history_for_vehicle("VH-999", "NA-01-KHA-1111", &all_bills);
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].receipt_number, "REC-0010");
        assert_eq!(history[1].receipt_number, "REC-0011");
    }

    #[test]
    fn test_extract_payment_history_fallback_defaults() {
        let bill_defaults = DatabaseResource {
            id: None, // Missing id -> "BILL-0"
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                // Missing paymentMethod, billingDate, receiptNumber, fiscalYearId
                "vehicle": {
                    "id": "VH-10",
                    "vehicleNumber": "BA-10-PA-1010"
                },
                "items": [
                    { "amount": 1500.0 } // Missing title, ruleId, periodId
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let history = extract_payment_history_for_vehicle("VH-10", "BA-10-PA-1010", &[bill_defaults]);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].billing_id, "BILL-0");
        assert_eq!(history[0].payment_method, "CASH");
        assert_eq!(history[0].fee_title, "Fee");
        assert_eq!(history[0].fee_id, "FEE-01");
        assert_eq!(history[0].receipt_number, "REC-000000");
        assert_eq!(history[0].fiscal_year, "2083/84");
        assert_eq!(history[0].billing_period, "2083-06");
    }

    // =========================================================================
    // Receipt Number Generator Tests
    // =========================================================================

    #[test]
    fn test_get_next_receipt_number_multiple_distinct() {
        let receipts: Vec<String> = (0..50).map(|_| get_next_receipt_number()).collect();
        for r in &receipts {
            assert!(r.starts_with("ONL-"));
        }
        let unique: std::collections::HashSet<_> = receipts.into_iter().collect();
        assert_eq!(unique.len(), 50, "Every generated receipt number must be unique");
    }

    // =========================================================================
    // Authentication & Request ID Tests
    // =========================================================================

    #[actix_web::test]
    async fn test_authenticate_lodbod_request_empty_or_whitespace_bearer() {
        let req1 = actix_web::test::TestRequest::default()
            .insert_header(("Authorization", "Bearer "))
            .to_http_request();
        let err1 = authenticate_lodbod_request(&req1).err().unwrap();
        assert_eq!(err1.error.code, "UNAUTHORIZED");

        let req2 = actix_web::test::TestRequest::default()
            .insert_header(("Authorization", "Bearer    "))
            .to_http_request();
        let err2 = authenticate_lodbod_request(&req2).err().unwrap();
        assert_eq!(err2.error.code, "UNAUTHORIZED");
    }

    #[actix_web::test]
    async fn test_authenticate_lodbod_request_with_valid_jwt() {
        let token = crate::auth::create_jwt_with_role("service@narayani.com", &crate::roles::Roles::Admin).unwrap();
        let req = actix_web::test::TestRequest::default()
            .insert_header(("Authorization", format!("Bearer {}", token)))
            .to_http_request();
        assert!(authenticate_lodbod_request(&req).is_ok());
    }

    #[actix_web::test]
    async fn test_extract_request_id_variations() {
        let req_with_spaces = actix_web::test::TestRequest::default()
            .insert_header(("X-Correlation-ID", "  "))
            .to_http_request();
        assert!(extract_request_id(&req_with_spaces).starts_with("req-"));

        let req_valid = actix_web::test::TestRequest::default()
            .insert_header(("X-Correlation-ID", "  trace-abc-123  "))
            .to_http_request();
        assert_eq!(extract_request_id(&req_valid), "trace-abc-123");
    }

    // =========================================================================
    // Idempotency & Reconciliation Store Tests
    // =========================================================================

    #[test]
    fn test_idempotency_store_insert_and_conflict() {
        let store = get_idempotency_store();
        let key = format!("IDEMP-TEST-{}", chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0));

        let req1 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: "LB-IDEMP-01".to_string(),
            transaction_id: "ESEWA-01".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-30T10:00:00Z".to_string(),
            vehicle_id: "VH-IDEMP".to_string(),
            vehicle_number: "BA-01-PA-1234".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![],
            sangh_branch: None,
            payment_method: None,
        };

        let res1 = VehiclePaymentResult {
            lodbod_payment_reference_id: "LB-IDEMP-01".to_string(),
            transaction_id: "ESEWA-01".to_string(),
            vehicle_id: "VH-IDEMP".to_string(),
            status: "SUCCESS".to_string(),
            billing_id: Some("BILL-1".to_string()),
            receipt_number: Some("ONL-000001".to_string()),
            receipt_status: Some("GENERATED".to_string()),
            receipt_url: None,
            processed_at: Some("2026-10-30T10:00:01Z".to_string()),
            reason_code: None,
            message: None,
            duplicate: false,
        };

        // Insert first
        store.write().unwrap().insert(key.clone(), (req1.clone(), res1.clone()));

        // Lookup exact match
        let read_store = store.read().unwrap();
        let (stored_req, stored_res) = read_store.get(&key).unwrap();
        assert_eq!(stored_req, &req1);
        assert_eq!(stored_res.receipt_number, Some("ONL-000001".to_string()));

        // Payload mismatch check
        let mut req2 = req1.clone();
        req2.paid_amount = "3000.00".to_string();
        assert_ne!(stored_req, &req2);
    }

    #[test]
    fn test_reconciliation_store_recording() {
        let recon_store = get_reconciliation_store();
        let ref_id = format!("LB-RECON-{}", chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0));

        let recon_item = VehiclePaymentResult {
            lodbod_payment_reference_id: ref_id.clone(),
            transaction_id: "ESEWA-RECON-1".to_string(),
            vehicle_id: "VH-UNKNOWN".to_string(),
            status: "RECONCILIATION_REQUIRED".to_string(),
            billing_id: None,
            receipt_number: None,
            receipt_status: Some("NOT_CREATED".to_string()),
            receipt_url: None,
            processed_at: None,
            reason_code: Some("VEHICLE_NOT_FOUND".to_string()),
            message: Some("Vehicle requires reconciliation".to_string()),
            duplicate: false,
        };

        recon_store.write().unwrap().entry(ref_id.clone()).or_default().push(recon_item.clone());

        let read_recon = recon_store.read().unwrap();
        let items = read_recon.get(&ref_id).expect("expected reconciliation items");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].status, "RECONCILIATION_REQUIRED");
        assert_eq!(items[0].reason_code, Some("VEHICLE_NOT_FOUND".to_string()));
    }

    // =========================================================================
    // Data Model Roundtrip Tests
    // =========================================================================

    #[test]
    fn test_bill_resource_defaults_and_roundtrip() {
        let bill = BillResource::default();
        assert_eq!(bill.total, 0.0);
        assert!(bill.items.is_empty());
        assert_eq!(bill.status, None);

        let json = serde_json::to_string(&bill).unwrap();
        let parsed: BillResource = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.total, 0.0);
    }

    #[test]
    fn test_branch_info_roundtrip() {
        let branch = BranchInfo {
            id: Some("1".to_string()),
            name: Some("Main Branch".to_string()),
            phone: Some("057-522338".to_string()),
            address: Some("Hetauda".to_string()),
            branch_code: Some("MAIN".to_string()),
            contact_person: Some("Manager".to_string()),
        };
        let json = serde_json::to_string(&branch).unwrap();
        assert!(json.contains("BranchCode"));
        let parsed: BranchInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.branch_code, Some("MAIN".to_string()));
    }

    #[test]
    fn test_vehicle_info_roundtrip() {
        let v_info = BillVehicleInfo {
            id: Some("VH-101".to_string()),
            phone: Some("9800000000".to_string()),
            address: Some("Kathmandu".to_string()),
            owner_name: Some("Ram".to_string()),
            vehicle_type: Some("Truck".to_string()),
            vehicle_number: Some("BA-01-PA-0001".to_string()),
            sangh_branch: None,
        };
        let json = serde_json::to_string(&v_info).unwrap();
        assert!(json.contains("ownerName"));
        let parsed: BillVehicleInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.owner_name, Some("Ram".to_string()));
    }

    #[test]
    fn test_created_by_info_roundtrip() {
        let created_by = CreatedByInfo {
            id: Some("U-1".to_string()),
            name: Some("Operator".to_string()),
            username: Some("op1".to_string()),
        };
        let json = serde_json::to_string(&created_by).unwrap();
        let parsed: CreatedByInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.username, Some("op1".to_string()));
    }

    #[test]
    fn test_api_response_envelopes() {
        let success_resp = ApiResponse {
            success: true,
            data: "Operation completed",
            request_id: "req-12345".to_string(),
        };
        let json = serde_json::to_string(&success_resp).unwrap();
        assert!(json.contains("requestId"));
        assert!(json.contains("Operation completed"));

        let error_resp = ApiErrorResponse {
            success: false,
            error: ApiErrorDetails {
                code: "BAD_INPUT".to_string(),
                message: "Invalid parameters".to_string(),
                details: vec!["field1 is required".to_string()],
            },
            request_id: "req-54321".to_string(),
        };
        let err_json = serde_json::to_string(&error_resp).unwrap();
        assert!(err_json.contains("BAD_INPUT"));
        assert!(err_json.contains("field1 is required"));
    }

    // =========================================================================
    // Duplicate Bill Detection & Endpoint Integration Tests
    // =========================================================================

    #[test]
    fn test_normalize_bill_date_formats() {
        assert_eq!(normalize_bill_date("2026-10-30"), "2026-10-30");
        assert_eq!(normalize_bill_date("2026-10-30T11:30:00+05:45"), "2026-10-30");
        assert_eq!(normalize_bill_date("2026-10-30T00:00:00Z"), "2026-10-30");
        assert_eq!(normalize_bill_date("2026-10-30 14:22:10"), "2026-10-30");
        assert_eq!(normalize_bill_date("  2026-8-5  "), "2026-08-05");
        assert_eq!(normalize_bill_date("2083/7/3"), "2083-07-03");
        assert_eq!(normalize_bill_date(""), "");
        assert_eq!(normalize_bill_date("   "), "");
    }

    #[test]
    fn test_eq_normalized_vehicle_number_helper() {
        assert!(eq_normalized_vehicle_number("ba-01-pa-1234", "BA01PA1234"));
        assert!(eq_normalized_vehicle_number("  BA 01 PA 1234 ", "BA01PA1234"));
        assert!(!eq_normalized_vehicle_number("BA-01-PA-1235", "BA01PA1234"));
        assert!(eq_normalized_vehicle_number("", ""));
    }

    #[test]
    fn test_duplicate_bill_same_date_same_vehicle_same_payment() {
        let existing = serde_json::json!({
            "billingDate": "2026-10-30",
            "total": 2000.0,
            "paymentMethod": "CASH",
            "vehicle": {
                "id": "VH-101",
                "vehicleNumber": "BA-01-PA-1234"
            },
            "items": [
                {
                    "title": "Sadahitkosh Sulka",
                    "amount": 2000.0,
                    "ruleId": "1",
                    "periodId": "2083-07"
                }
            ],
            "status": "PAID"
        });

        // Exact same date, vehicle, and payment
        let candidate_exact = existing.clone();
        assert!(is_same_bill_date_vehicle_payment(&candidate_exact, &existing));

        // Same date with timestamp format, normalized vehicle number match, and "FEE-01" ruleId
        let candidate_formatted = serde_json::json!({
            "billingDate": "2026-10-30T15:45:00+05:45",
            "total": 2000.0,
            "paymentMethod": "cash",
            "vehicle": {
                "id": "",
                "vehicleNumber": "ba 01 pa 1234"
            },
            "items": [
                {
                    "title": "Sadahitkosh Sulka",
                    "amount": 2000.0,
                    "ruleId": "FEE-01",
                    "periodId": "2083-07"
                }
            ]
        });
        assert!(is_same_bill_date_vehicle_payment(&candidate_formatted, &existing));
    }

    #[test]
    fn test_duplicate_bill_different_date_or_vehicle_or_payment_allowed() {
        let existing = serde_json::json!({
            "billingDate": "2026-10-30",
            "total": 2000.0,
            "paymentMethod": "CASH",
            "vehicle": {
                "id": "VH-101",
                "vehicleNumber": "BA-01-PA-1234"
            },
            "items": [
                {
                    "title": "Sadahitkosh Sulka",
                    "amount": 2000.0,
                    "ruleId": "FEE-01",
                    "periodId": "2083-07"
                }
            ],
            "status": "PAID"
        });

        // 1. Different date -> NOT a duplicate
        let diff_date = serde_json::json!({
            "billingDate": "2026-10-31",
            "total": 2000.0,
            "paymentMethod": "CASH",
            "vehicle": { "id": "VH-101", "vehicleNumber": "BA-01-PA-1234" },
            "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-07" }]
        });
        assert!(!is_same_bill_date_vehicle_payment(&diff_date, &existing));

        // 2. Different vehicle -> NOT a duplicate
        let diff_vehicle = serde_json::json!({
            "billingDate": "2026-10-30",
            "total": 2000.0,
            "paymentMethod": "CASH",
            "vehicle": { "id": "VH-999", "vehicleNumber": "BA-99-PA-9999" },
            "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-07" }]
        });
        assert!(!is_same_bill_date_vehicle_payment(&diff_vehicle, &existing));

        // 3. Different payment amount -> NOT a duplicate
        let diff_amount = serde_json::json!({
            "billingDate": "2026-10-30",
            "total": 500.0,
            "paymentMethod": "CASH",
            "vehicle": { "id": "VH-101", "vehicleNumber": "BA-01-PA-1234" },
            "items": [{ "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "FEE-02", "periodId": "2083/2084" }]
        });
        assert!(!is_same_bill_date_vehicle_payment(&diff_amount, &existing));

        // 4. Different billing period -> NOT a duplicate
        let diff_period = serde_json::json!({
            "billingDate": "2026-10-30",
            "total": 2000.0,
            "paymentMethod": "CASH",
            "vehicle": { "id": "VH-101", "vehicleNumber": "BA-01-PA-1234" },
            "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-08" }]
        });
        assert!(!is_same_bill_date_vehicle_payment(&diff_period, &existing));
    }

    #[test]
    fn test_duplicate_bill_ignores_deleted_amended_and_rolled_back_bills() {
        for inactive_status in ["DELETED", "AMENDED", "ROLLED_BACK", "CANCELLED", "VOID"] {
            let existing = serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "vehicle": { "id": "VH-101", "vehicleNumber": "BA-01-PA-1234" },
                "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-07" }],
                "status": inactive_status
            });
            let candidate = serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "vehicle": { "id": "VH-101", "vehicleNumber": "BA-01-PA-1234" },
                "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-07" }]
            });
            assert!(
                !is_same_bill_date_vehicle_payment(&candidate, &existing),
                "Bill with status {} should not block creating a new bill",
                inactive_status
            );
        }
    }

    #[test]
    fn test_find_duplicate_bill_multi_item_order_independent() {
        let bill_in_cache = DatabaseResource {
            id: Some(42),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2500.0,
                "vehicle": { "id": "VH-500", "vehicleNumber": "NA-02-KHA-5000" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-07" },
                    { "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "FEE-02", "periodId": "2083/84" }
                ],
                "status": "PAID"
            })),
            external_content: None,
            sangh_branch: None,
        };

        // Reversed item order, same date, same vehicle, same total
        let candidate_reversed = serde_json::json!({
            "billingDate": "2026-10-30",
            "total": 2500.0,
            "vehicle": { "id": "VH-500", "vehicleNumber": "NA-02-KHA-5000" },
            "items": [
                { "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "2", "periodId": "2083/84" },
                { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2083-07" }
            ]
        });

        let existing_bills = [bill_in_cache];
        let found = find_duplicate_bill(&candidate_reversed, &existing_bills);
        assert!(found.is_some());
        assert_eq!(found.unwrap().id, Some(42));
    }

    /// Creates a completely self-contained in-memory `ServerData` for endpoint tests
    /// by speaking the minimal PostgreSQL wire protocol over a `tokio::io::duplex` stream.
    async fn create_mock_server_data() -> web::Data<Arc<ServerData>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (client_io, mut server_io) = tokio::io::duplex(65536);

        tokio::spawn(async move {
            // 1. Read startup message: Int32 length (4 bytes) + body (len - 4 bytes)
            let Ok(startup_len) = server_io.read_i32().await else {
                return;
            };
            let mut startup_body = vec![0u8; (startup_len as usize).saturating_sub(4)];
            if server_io.read_exact(&mut startup_body).await.is_err() {
                return;
            }

            // 2. Send AuthenticationOk ('R', len=8, code=0) + ReadyForQuery ('Z', len=5, 'I')
            let handshake = [b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
            if server_io.write_all(&handshake).await.is_err() {
                return;
            }
            let _ = server_io.flush().await;

            let mut next_id: i32 = 500;
            let mut bill_seqs: HashMap<(Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>), i32> = HashMap::new();
            let mut stmt_returning: std::collections::HashMap<String, bool> =
                std::collections::HashMap::new();
            let mut stmt_bill_seq: std::collections::HashMap<String, bool> =
                std::collections::HashMap::new();
            let mut portal_returning: std::collections::HashMap<String, bool> =
                std::collections::HashMap::new();
            let mut portal_bill_seq: std::collections::HashMap<String, Option<(Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, i32)>> =
                std::collections::HashMap::new();
            let mut resp_buf: Vec<u8> = Vec::new();

            let read_cstr_local = |buf: &[u8], pos: &mut usize| -> String {
                let start = *pos;
                while *pos < buf.len() && buf[*pos] != 0 {
                    *pos += 1;
                }
                let s = String::from_utf8_lossy(&buf[start..*pos]).to_string();
                if *pos < buf.len() {
                    *pos += 1;
                }
                s
            };

            loop {
                let Ok(tag) = server_io.read_u8().await else {
                    break;
                };
                let Ok(msg_len) = server_io.read_i32().await else {
                    break;
                };
                let body_len = (msg_len as usize).saturating_sub(4);
                let mut body = vec![0u8; body_len];
                if server_io.read_exact(&mut body).await.is_err() {
                    break;
                }

                match tag {
                    b'P' => {
                        let mut pos = 0;
                        let stmt_name = read_cstr_local(&body, &mut pos);
                        let sql_str = read_cstr_local(&body, &mut pos);
                        stmt_returning.insert(stmt_name.clone(), sql_str.contains("RETURNING"));
                        stmt_bill_seq.insert(stmt_name, sql_str.contains("bill_receipt_sequences"));
                        // ParseComplete ('1', len=4)
                        resp_buf.extend_from_slice(&[b'1', 0, 0, 0, 4]);
                    }
                    b'D' => {
                        if body.first() == Some(&b'S') {
                            let mut pos = 1;
                            let stmt_name = read_cstr_local(&body, &mut pos);
                            let is_bill_seq = stmt_bill_seq.get(&stmt_name).copied().unwrap_or(false);
                            let is_ret = stmt_returning.get(&stmt_name).copied().unwrap_or(false);
                            if is_bill_seq {
                                // ParameterDescription ('t', count=5, TEXT=25, TEXT=25, TEXT=25, TEXT=25, INT4=23)
                                resp_buf.extend_from_slice(&[
                                    b't', 0, 0, 0, 26, 0, 5, 0, 0, 0, 25, 0, 0, 0, 25, 0, 0, 0,
                                    25, 0, 0, 0, 25, 0, 0, 0, 23,
                                ]);
                                // RowDescription ('T', 1 field "last_seq\0", INT4=23, fmt=1 binary)
                                let col_name = b"last_seq\0";
                                let rd_len = (4 + 2 + col_name.len() + 18) as i32;
                                resp_buf.push(b'T');
                                resp_buf.extend_from_slice(&rd_len.to_be_bytes());
                                resp_buf.extend_from_slice(&1u16.to_be_bytes());
                                resp_buf.extend_from_slice(col_name);
                                resp_buf.extend_from_slice(&[0u8; 6]);
                                resp_buf.extend_from_slice(&23i32.to_be_bytes());
                                resp_buf.extend_from_slice(&4i16.to_be_bytes());
                                resp_buf.extend_from_slice(&(-1i32).to_be_bytes());
                                resp_buf.extend_from_slice(&1i16.to_be_bytes());
                            } else if is_ret {
                                // ParameterDescription ('t', len=18, count=3, JSONB=3802, JSONB=3802, TEXT=25)
                                resp_buf.extend_from_slice(&[
                                    b't', 0, 0, 0, 18, 0, 3, 0, 0, 0x0e, 0xda, 0, 0, 0x0e, 0xda,
                                    0, 0, 0, 25,
                                ]);
                                // RowDescription ('T', 1 field "id\0", table=0, col=0, type=23 INT4, size=4, mod=-1, fmt=1 binary)
                                resp_buf.extend_from_slice(&[
                                    b'T', 0, 0, 0, 27, 0, 1, b'i', b'd', 0, 0, 0, 0, 0, 0, 0, 0,
                                    0, 0, 23, 0, 4, 0xff, 0xff, 0xff, 0xff, 0, 1,
                                ]);
                            } else {
                                // ParameterDescription ('t', len=22, count=4, JSONB=3802, JSONB=3802, TEXT=25, INT4=23)
                                resp_buf.extend_from_slice(&[
                                    b't', 0, 0, 0, 22, 0, 4, 0, 0, 0x0e, 0xda, 0, 0, 0x0e, 0xda,
                                    0, 0, 0, 25, 0, 0, 0, 23,
                                ]);
                                // NoData ('n', len=4)
                                resp_buf.extend_from_slice(&[b'n', 0, 0, 0, 4]);
                            }
                        }
                    }
                    b'B' => {
                        let mut pos = 0;
                        let portal_name = read_cstr_local(&body, &mut pos);
                        let stmt_name = read_cstr_local(&body, &mut pos);
                        let is_bill_seq = stmt_bill_seq.get(&stmt_name).copied().unwrap_or(false);
                        let is_ret = stmt_returning.get(&stmt_name).copied().unwrap_or(false);
                        portal_returning.insert(portal_name.clone(), is_ret);
                        if is_bill_seq && pos + 2 <= body.len() {
                            let fmt_cnt = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                            pos += 2 + fmt_cnt * 2;
                            let mut p_vecs: Vec<Vec<u8>> = Vec::new();
                            if pos + 2 <= body.len() {
                                let val_cnt =
                                    u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                                pos += 2;
                                for _ in 0..val_cnt {
                                    if pos + 4 > body.len() {
                                        break;
                                    }
                                    let len = i32::from_be_bytes([
                                        body[pos],
                                        body[pos + 1],
                                        body[pos + 2],
                                        body[pos + 3],
                                    ]);
                                    pos += 4;
                                    if len >= 0 && pos + (len as usize) <= body.len() {
                                        p_vecs.push(body[pos..pos + (len as usize)].to_vec());
                                        pos += len as usize;
                                    } else {
                                        p_vecs.push(Vec::new());
                                    }
                                }
                            }
                            let p0 = p_vecs.first().cloned().unwrap_or_default();
                            let p1 = p_vecs.get(1).cloned().unwrap_or_default();
                            let p2 = p_vecs.get(2).cloned().unwrap_or_default();
                            let p3 = p_vecs.get(3).cloned().unwrap_or_default();
                            let floor = p_vecs
                                .get(4)
                                .filter(|b| b.len() >= 4)
                                .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                                .unwrap_or(0)
                                .max(0);
                            portal_bill_seq.insert(portal_name, Some((p0, p1, p2, p3, floor)));
                        } else {
                            portal_bill_seq.insert(portal_name, None);
                        }
                        // BindComplete ('2', len=4)
                        resp_buf.extend_from_slice(&[b'2', 0, 0, 0, 4]);
                    }
                    b'E' => {
                        let mut pos = 0;
                        let portal_name = read_cstr_local(&body, &mut pos);
                        if let Some(Some((p0, p1, p2, p3, floor))) =
                            portal_bill_seq.get(&portal_name).cloned()
                        {
                            let entry = bill_seqs.entry((p0, p1, p2, p3)).or_insert(0);
                            let next = (*entry).max(floor) + 1;
                            *entry = next;
                            let val_bytes = next.to_be_bytes();
                            resp_buf.extend_from_slice(&[
                                b'D', 0, 0, 0, 14, 0, 1, 0, 0, 0, 4, val_bytes[0], val_bytes[1],
                                val_bytes[2], val_bytes[3],
                            ]);
                            resp_buf.extend_from_slice(b"C\x00\x00\x00\x0fINSERT 0 1\0");
                            continue;
                        }
                        let is_ret = portal_returning.get(&portal_name).copied().unwrap_or(false);
                        if is_ret {
                            next_id += 1;
                            let id_bytes = next_id.to_be_bytes();
                            // DataRow ('D', len=14, cols=1, col_len=4, 4 bytes)
                            resp_buf.extend_from_slice(&[
                                b'D', 0, 0, 0, 14, 0, 1, 0, 0, 0, 4, id_bytes[0], id_bytes[1],
                                id_bytes[2], id_bytes[3],
                            ]);
                            // CommandComplete ('C', "INSERT 0 1\0")
                            resp_buf.extend_from_slice(b"C\x00\x00\x00\x0fINSERT 0 1\0");
                        } else {
                            // CommandComplete ('C', "UPDATE 1\0")
                            resp_buf.extend_from_slice(b"C\x00\x00\x00\x0dUPDATE 1\0");
                        }
                    }
                    b'S' => {
                        // ReadyForQuery ('Z', len=5, 'I')
                        resp_buf.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                        if server_io.write_all(&resp_buf).await.is_err() {
                            break;
                        }
                        let _ = server_io.flush().await;
                        resp_buf.clear();
                    }
                    b'X' => break,
                    _ => {}
                }
            }
        });

        let (client, connection) = tokio_postgres::Config::new()
            .connect_raw(client_io, tokio_postgres::NoTls)
            .await
            .expect("mock postgres connect_raw failed");

        tokio::spawn(async move {
            let _ = connection.await;
        });

        let db = Arc::new(crate::db::Database::new(Arc::new(client)));
        let tqms_client = Arc::new(crate::tqms_integration::TQMSClient::new().await);
        let cache = Arc::new(tokio::sync::RwLock::new(crate::cache::Cache::new()));

        web::Data::new(Arc::new(ServerData {
            db,
            tqms_client,
            cache,
        }))
    }

    #[actix_web::test]
    async fn test_create_bill_and_reject_duplicate_same_date_vehicle_payment() {
        let s_data = create_mock_server_data().await;

        let bill_payload = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "subtotal": 2000.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "VH-701",
                    "vehicleNumber": "BA-01-PA-7001",
                    "ownerName": "Sita Sharma"
                },
                "items": [
                    {
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "ruleId": "1",
                        "periodId": "2083-04"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        // 1. First bill creation succeeds with 201 Created
        let req1 = actix_web::test::TestRequest::post().to_http_request();
        let resp1 = create_bill(web::Json(bill_payload.clone()), req1, s_data.clone()).await;
        assert_eq!(resp1.status(), StatusCode::CREATED);

        // 2. Second bill creation with the same date, same vehicle, and same payment returns 409 Conflict
        let req2 = actix_web::test::TestRequest::post()
            .insert_header(("X-Correlation-ID", "corr-dup-bill-1"))
            .to_http_request();
        let resp2 = create_bill(web::Json(bill_payload), req2, s_data.clone()).await;
        assert_eq!(resp2.status(), StatusCode::CONFLICT);

        let body_bytes = actix_web::body::to_bytes(resp2.into_body()).await.unwrap();
        let err_resp: ApiErrorResponse = serde_json::from_slice(&body_bytes).unwrap();
        assert!(!err_resp.success);
        assert_eq!(err_resp.error.code, "DUPLICATE_BILL");
        assert_eq!(err_resp.request_id, "corr-dup-bill-1");

        // 3. Creating a bill on the same date for the same vehicle with a DIFFERENT payment succeeds
        let different_payment_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 500.0,
                "subtotal": 500.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "VH-701",
                    "vehicleNumber": "BA-01-PA-7001"
                },
                "items": [
                    {
                        "title": "सदस्यता नविकरण शूल्क",
                        "amount": 500.0,
                        "ruleId": "2",
                        "periodId": "2083/84"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let req3 = actix_web::test::TestRequest::post().to_http_request();
        let resp3 = create_bill(web::Json(different_payment_bill), req3, s_data.clone()).await;
        assert_eq!(resp3.status(), StatusCode::CREATED);
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_and_reject_duplicate_same_date_vehicle_payment() {
        let s_data = create_mock_server_data().await;

        // Seed a vehicle into cache
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "VH-801",
                    "VehicleNumber": "BA-02-PA-8001",
                    "VehicleType": "Truck",
                    "Owners": [{ "Name": "Gopal Thapa", "Phone": "9841000000" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let unique_ref_1 = format!(
            "LB-PAY-DUP-1-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        let payment_req_1 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: unique_ref_1.clone(),
            transaction_id: "ESEWA-TX-8001".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-30T10:15:00+05:45".to_string(),
            vehicle_id: "VH-801".to_string(),
            vehicle_number: "BA-02-PA-8001".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: None,
            payment_method: None,
        };

        // 1. First payment submission succeeds with 201 Created
        let http_req_1 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp1 = submit_vehicle_payment(http_req_1, web::Json(payment_req_1.clone()), s_data.clone()).await;
        assert_eq!(resp1.status(), StatusCode::CREATED);

        // 2. Exact repeat submission trying to create another bill returns 409 Conflict (DUPLICATE_BILL)
        let http_req_2 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp2 = submit_vehicle_payment(http_req_2, web::Json(payment_req_1.clone()), s_data.clone()).await;
        assert_eq!(resp2.status(), StatusCode::CONFLICT);
        let body2 = actix_web::body::to_bytes(resp2.into_body()).await.unwrap();
        let err2: ApiErrorResponse = serde_json::from_slice(&body2).unwrap();
        assert_eq!(err2.error.code, "DUPLICATE_BILL");

        // 3. New payment reference ID & new eSewa transaction ID on the SAME date, SAME vehicle, and SAME payment
        //    also returns 409 Conflict (DUPLICATE_BILL) via cache duplicate detection
        let mut payment_req_new_ref = payment_req_1.clone();
        payment_req_new_ref.lodbod_payment_reference_id = format!("{}-NEW", unique_ref_1);
        payment_req_new_ref.transaction_id = "ESEWA-TX-8002-DIFFERENT".to_string();
        payment_req_new_ref.payment_verified_at = "2026-10-30T18:45:00+05:45".to_string(); // same calendar date

        let http_req_3 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp3 = submit_vehicle_payment(http_req_3, web::Json(payment_req_new_ref), s_data.clone()).await;
        assert_eq!(resp3.status(), StatusCode::CONFLICT);
        let body3 = actix_web::body::to_bytes(resp3.into_body()).await.unwrap();
        let err3: ApiErrorResponse = serde_json::from_slice(&body3).unwrap();
        assert_eq!(err3.error.code, "DUPLICATE_BILL");

        // 4. Different date (next day) or different period succeeds with 201 Created
        let mut payment_req_next_month = payment_req_1;
        payment_req_next_month.lodbod_payment_reference_id = format!("{}-NEXT", unique_ref_1);
        payment_req_next_month.transaction_id = "ESEWA-TX-8003".to_string();
        payment_req_next_month.selected_fees[0].periods[0].period_id = "2083-05".to_string();

        let http_req_4 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp4 = submit_vehicle_payment(http_req_4, web::Json(payment_req_next_month), s_data.clone()).await;
        assert_eq!(resp4.status(), StatusCode::CREATED);
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_and_receipt_status_endpoints() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 901,
                    "VehicleNumber": "NA-01-KHA-9001",
                    "VehicleType": "Bus",
                    "SanghBranch": "Loadboard sthaniya, Lumbini sangh",
                    "Owners": [{ "Name": "Krishna Prasad", "Phone": "9855000000" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let req = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let query_body = GetVehicleBillingDetailsRequest {
            vehicles: vec![
                LodbodVehicleQuery {
                    vehicle_id: "901".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "NA-01-KHA-9001".to_string(),
                },
                LodbodVehicleQuery {
                    vehicle_id: "UNKNOWN-VH".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "ZZ-99-ZZ-9999".to_string(),
                },
            ],
        };

        let resp = get_vehicle_billing_details(req, web::Json(query_body), s_data.clone()).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(&body).unwrap();
        assert!(parsed.success);
        assert_eq!(parsed.data.len(), 2);
        assert_eq!(parsed.data[0].vehicle_status, "ELIGIBLE");
        assert_eq!(parsed.data[0].fees.len(), 2);
        assert_eq!(parsed.data[1].vehicle_status, "NOT_FOUND");
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_blacklisted_vehicle_is_ineligible() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            2450,
            DatabaseResource {
                id: Some(2450),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 35903,
                    "VehicleNumber": "Ba Pra-53-01-0-2256",
                    "NormalizedVehicleNumber": "Ba Pra-53-01-0-2256",
                    "VehicleType": "22 dimensional",
                    "SanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Addidas vandari", "Phone": "9863000032" }],
                    "metadata": {
                        "tags": ["blacklisted"],
                        "isBlacklisted": true,
                        "blacklistSource": "tqms"
                    }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let req = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let query_body = GetVehicleBillingDetailsRequest {
            vehicles: vec![LodbodVehicleQuery {
                vehicle_id: "35903".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "Ba Pra-53-01-0-2256".to_string(),
            }],
        };

        let resp = get_vehicle_billing_details(req, web::Json(query_body), s_data.clone()).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(&body).unwrap();
        assert!(parsed.success);
        assert_eq!(parsed.data.len(), 1);
        assert_eq!(parsed.data[0].vehicle_status, "INELIGIBLE");
        assert!(parsed.data[0].fees.is_empty());
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_rejects_empty_vehicle_id_or_number() {
        let s_data = create_mock_server_data().await;

        let req = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let query_body = GetVehicleBillingDetailsRequest {
            vehicles: vec![LodbodVehicleQuery {
                vehicle_id: "   ".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "BA-01-PA-1234".to_string(),
            }],
        };

        let resp = get_vehicle_billing_details(req, web::Json(query_body), s_data).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_is_vehicle_blacklisted_and_find_matching_tqms_vehicle() {
        let blacklisted_meta = serde_json::json!({
            "VehicleId": 35903,
            "VehicleNumber": "Ba Pra-53-01-0-2256",
            "metadata": { "isBlacklisted": true }
        });
        assert!(is_vehicle_blacklisted(&blacklisted_meta));

        let blacklisted_tag = serde_json::json!({
            "VehicleId": 35904,
            "VehicleNumber": "BA-01-PA-1111",
            "metadata": { "tags": ["BLACKLISTED"] }
        });
        assert!(is_vehicle_blacklisted(&blacklisted_tag));

        let clean_vehicle = serde_json::json!({
            "VehicleId": 35905,
            "VehicleNumber": "BA-01-PA-2222",
            "Registration": { "Status": "ACTIVE" }
        });
        assert!(!is_vehicle_blacklisted(&clean_vehicle));

        let tqms_resp = serde_json::json!({
            "Code": 200,
            "Data": {
                "Data": [clean_vehicle.clone()]
            }
        });
        let found = find_matching_tqms_vehicle(&tqms_resp, "35905", "BA01PA2222");
        assert_eq!(found, Some(clean_vehicle));
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_validation_edge_cases() {
        let s_data = create_mock_server_data().await;

        let invalid_cases = vec![
            vec![LodbodVehicleQuery {
                vehicle_id: "".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "BA-01-PA-1234".to_string(),
            }],
            vec![LodbodVehicleQuery {
                vehicle_id: "   \t\n ".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "BA-01-PA-1234".to_string(),
            }],
            vec![LodbodVehicleQuery {
                vehicle_id: "35903".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "".to_string(),
            }],
            vec![LodbodVehicleQuery {
                vehicle_id: "35903".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "   ".to_string(),
            }],
            vec![
                LodbodVehicleQuery {
                    vehicle_id: "35903".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "BA-01-PA-1234".to_string(),
                },
                LodbodVehicleQuery {
                    vehicle_id: "35904".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "   ".to_string(),
                },
            ],
        ];

        for vehicles in invalid_cases {
            let req = actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request();
            let resp = get_vehicle_billing_details(
                req,
                web::Json(GetVehicleBillingDetailsRequest { vehicles }),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
            let err: ApiErrorResponse = serde_json::from_slice(&body).unwrap();
            assert!(!err.success);
            assert_eq!(err.error.code, "INVALID_REQUEST");
        }

        // Null vehicleId or vehicleNumber must fail deserialization
        let null_id_json = r#"{"vehicles":[{"vehicleId":null,"sthaniyaBranch":"Loadboard sthaniya","vehicleNumber":"BA-01-PA-1234"}]}"#;
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(null_id_json).is_err());

        let null_num_json = r#"{"vehicles":[{"vehicleId":"101","sthaniyaBranch":"Loadboard sthaniya","vehicleNumber":null}]}"#;
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(null_num_json).is_err());
    }

    #[test]
    fn test_is_vehicle_blacklisted_all_variants_and_edge_cases() {
        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "metadata": { "isBlacklisted": true }
        })));
        assert!(!is_vehicle_blacklisted(&serde_json::json!({
            "metadata": { "isBlacklisted": false }
        })));

        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "metadata": { "tags": ["blacklisted"] }
        })));
        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "metadata": { "tags": ["  BLACKLISTED  "] }
        })));
        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "metadata": { "tags": [123, null, "BlackListed"] }
        })));
        assert!(!is_vehicle_blacklisted(&serde_json::json!({
            "metadata": { "tags": ["vip", "priority"] }
        })));

        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "isBlacklisted": true
        })));
        assert!(!is_vehicle_blacklisted(&serde_json::json!({
            "isBlacklisted": false
        })));

        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "Registration": { "Status": "BLACKLISTED" }
        })));
        assert!(is_vehicle_blacklisted(&serde_json::json!({
            "Registration": { "Status": "  blacklisted  " }
        })));
        assert!(!is_vehicle_blacklisted(&serde_json::json!({
            "Registration": { "Status": "ACTIVE" }
        })));

        assert!(!is_vehicle_blacklisted(&serde_json::json!({
            "metadata": null
        })));
        assert!(!is_vehicle_blacklisted(&serde_json::json!({
            "VehicleId": 100
        })));
    }

    #[test]
    fn test_find_and_take_matching_tqms_vehicle_edge_cases() {
        let v_int_id = serde_json::json!({
            "VehicleId": 35903,
            "VehicleNumber": "Ba Pra-53-01-0-2256"
        });
        let v_str_id = serde_json::json!({
            "VehicleId": "VH-777",
            "VehicleNumber": "NA-02-KHA-7777"
        });
        let v_norm_only = serde_json::json!({
            "VehicleId": 888,
            "NormalizedVehicleNumber": "BA-09-PA-8888"
        });

        let resp = serde_json::json!({
            "Code": 200,
            "Data": {
                "Data": [v_int_id.clone(), v_str_id.clone(), v_norm_only.clone()]
            }
        });

        assert_eq!(find_matching_tqms_vehicle(&resp, "35903", ""), Some(v_int_id.clone()));
        assert_eq!(find_matching_tqms_vehicle(&resp, "VH-777", ""), Some(v_str_id.clone()));
        assert_eq!(
            find_matching_tqms_vehicle(&resp, "999999", "BAPRA530102256"),
            Some(v_int_id.clone())
        );
        assert_eq!(
            find_matching_tqms_vehicle(&resp, "999999", "BA09PA8888"),
            Some(v_norm_only.clone())
        );
        assert_eq!(find_matching_tqms_vehicle(&resp, "0", "NONEXISTENT"), None);

        let mut mut_resp = resp.clone();
        let taken = take_matching_tqms_vehicle(&mut mut_resp, "VH-777", "NA02KHA7777");
        assert_eq!(taken, Some(v_str_id));
        // Taken item is replaced by Null so a second take by the same criteria returns None
        assert_eq!(
            take_matching_tqms_vehicle(&mut mut_resp, "VH-777", "NA02KHA7777"),
            None
        );

        let mut missing_data = serde_json::json!({ "Code": 200 });
        assert_eq!(find_matching_tqms_vehicle(&missing_data, "1", "A"), None);
        assert_eq!(take_matching_tqms_vehicle(&mut missing_data, "1", "A"), None);

        let mut non_array = serde_json::json!({ "Code": 200, "Data": { "Data": "not-an-array" } });
        assert_eq!(find_matching_tqms_vehicle(&non_array, "1", "A"), None);
        assert_eq!(take_matching_tqms_vehicle(&mut non_array, "1", "A"), None);

        let mut empty_array = serde_json::json!({ "Code": 200, "Data": { "Data": [] } });
        assert_eq!(find_matching_tqms_vehicle(&empty_array, "1", "A"), None);
        assert_eq!(take_matching_tqms_vehicle(&mut empty_array, "1", "A"), None);
    }

    #[actix_web::test]
    async fn test_tqms_freshness_updates_cache_and_preserves_blacklist_metadata() {
        let s_data = create_mock_server_data().await;

        // Seed cache with stale owner/type and local blacklist metadata
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            2450,
            DatabaseResource {
                id: Some(2450),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 35903,
                    "VehicleNumber": "Ba Pra-53-01-0-2256",
                    "VehicleType": "Old Type",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Stale Owner", "Phone": "9800000001" }],
                    "metadata": {
                        "tags": ["blacklisted"],
                        "isBlacklisted": true,
                        "blacklistedReason": "Unpaid fine"
                    }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Fresh TQMS payload has updated owner/type and no metadata
        let fresh_tqms = serde_json::json!({
            "VehicleId": 35903,
            "VehicleNumber": "Ba Pra-53-01-0-2256",
            "VehicleType": "22 dimensional",
            "SanghBranch": "Loadboard sthaniya",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Fresh TQMS Owner", "Phone": "9863000032" }]
        });

        let details = resolve_single_vehicle_billing_details(
            "35903",
            "Ba Pra-53-01-0-2256",
            "BAPRA530102256",
            Some(fresh_tqms),
            REQUIRED_STHANIYA_BRANCH,
            &s_data,
        )
        .await
        .unwrap();

        // Must reflect fresh TQMS owner while staying INELIGIBLE due to preserved blacklist metadata
        assert_eq!(details.vehicle_status, "INELIGIBLE");
        assert!(details.fees.is_empty());
        assert_eq!(
            details
                .owners
                .as_ref()
                .and_then(|o| o.main_owner.as_ref())
                .map(|m| m.name.as_str()),
            Some("Fresh TQMS Owner")
        );

        // Cache must be updated with fresh TQMS fields AND preserved metadata
        let cached_after = s_data
            .cache
            .read()
            .await
            .read(ResourceName::VehicleResource, 2450)
            .expect("cached vehicle should remain present");
        let inner_after = cached_after.inner_content.unwrap();
        assert_eq!(inner_after["VehicleType"], "22 dimensional");
        assert_eq!(inner_after["Owners"][0]["Name"], "Fresh TQMS Owner");
        assert_eq!(inner_after["metadata"]["isBlacklisted"], true);
        assert_eq!(inner_after["metadata"]["blacklistedReason"], "Unpaid fine");
    }

    #[actix_web::test]
    async fn test_tqms_freshness_eligible_vehicle_and_tqms_only_vehicle() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            50,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 5001,
                    "VehicleNumber": "BA-01-PA-5001",
                    "VehicleType": "Old Bus",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Old Owner", "Phone": "9800000000" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let fresh_cached_tqms = serde_json::json!({
            "VehicleId": 5001,
            "VehicleNumber": "BA-01-PA-5001",
            "VehicleType": "Deluxe Bus",
            "SanghBranch": "Loadboard sthaniya",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Fresh Owner", "Phone": "9811111111" }]
        });

        let details_updated = resolve_single_vehicle_billing_details(
            "5001",
            "BA-01-PA-5001",
            "BA01PA5001",
            Some(fresh_cached_tqms),
            REQUIRED_STHANIYA_BRANCH,
            &s_data,
        )
        .await
        .unwrap();
        assert_eq!(details_updated.vehicle_status, "ELIGIBLE");
        assert_eq!(details_updated.fees.len(), 2);
        assert_eq!(
            details_updated
                .owners
                .as_ref()
                .and_then(|o| o.main_owner.as_ref())
                .map(|m| m.name.as_str()),
            Some("Fresh Owner")
        );
        let cached_inner = s_data
            .cache
            .read()
            .await
            .read(ResourceName::VehicleResource, 50)
            .unwrap()
            .inner_content
            .unwrap();
        assert_eq!(cached_inner["VehicleType"], "Deluxe Bus");

        // Vehicle present in TQMS only (absent from cache) -> ELIGIBLE
        let tqms_only_eligible = serde_json::json!({
            "VehicleId": 6001,
            "VehicleNumber": "BA-02-PA-6001",
            "VehicleType": "Truck",
            "SanghBranch": "Loadboard sthaniya, Lumbini sangh",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "TQMS Only Owner", "Phone": "9822222222" }]
        });
        let details_tqms_only = resolve_single_vehicle_billing_details(
            "6001",
            "BA-02-PA-6001",
            "BA02PA6001",
            Some(tqms_only_eligible),
            REQUIRED_STHANIYA_BRANCH,
            &s_data,
        )
        .await
        .unwrap();
        assert_eq!(details_tqms_only.vehicle_status, "ELIGIBLE");
        assert_eq!(details_tqms_only.fees.len(), 2);

        // Vehicle present in TQMS only, deregistered -> INELIGIBLE
        let tqms_only_deregistered = serde_json::json!({
            "VehicleId": 6002,
            "VehicleNumber": "BA-02-PA-6002",
            "VehicleType": "Truck",
            "SanghBranch": "Loadboard sthaniya",
            "Registration": { "Status": "DEREGISTERED" },
            "Owners": [{ "Name": "Deregistered Owner", "Phone": "9833333333" }]
        });
        let details_deregistered = resolve_single_vehicle_billing_details(
            "6002",
            "BA-02-PA-6002",
            "BA02PA6002",
            Some(tqms_only_deregistered),
            REQUIRED_STHANIYA_BRANCH,
            &s_data,
        )
        .await
        .unwrap();
        assert_eq!(details_deregistered.vehicle_status, "INELIGIBLE");
        assert!(details_deregistered.fees.is_empty());

        // Vehicle present in TQMS only, missing owners -> INELIGIBLE
        let tqms_only_no_owners = serde_json::json!({
            "VehicleId": 6003,
            "VehicleNumber": "BA-02-PA-6003",
            "VehicleType": "Truck",
            "SanghBranch": "Loadboard sthaniya",
            "Registration": { "Status": "ACTIVE" },
            "Owners": []
        });
        let details_no_owners = resolve_single_vehicle_billing_details(
            "6003",
            "BA-02-PA-6003",
            "BA02PA6003",
            Some(tqms_only_no_owners),
            REQUIRED_STHANIYA_BRANCH,
            &s_data,
        )
        .await
        .unwrap();
        assert_eq!(details_no_owners.vehicle_status, "INELIGIBLE");
        assert!(details_no_owners.fees.is_empty());
    }

    #[actix_web::test]
    async fn test_multiple_cached_entries_one_blacklisted_marks_ineligible() {
        let s_data = create_mock_server_data().await;

        // First cached entry appears clean
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            701,
            DatabaseResource {
                id: Some(701),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 7001,
                    "VehicleNumber": "LU-01-KHA-7001",
                    "VehicleType": "Tipper",
                    "SanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Clean Entry Owner", "Phone": "9844444444" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Second cached entry for the same vehicle carries blacklist tag
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            702,
            DatabaseResource {
                id: Some(702),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 7001,
                    "VehicleNumber": "LU-01-KHA-7001",
                    "VehicleType": "Tipper",
                    "SanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Blacklisted Entry Owner", "Phone": "9844444444" }],
                    "metadata": { "tags": ["blacklisted"] }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let req = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let query_body = GetVehicleBillingDetailsRequest {
            vehicles: vec![LodbodVehicleQuery {
                vehicle_id: "7001".to_string(),
                sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                vehicle_number: "LU-01-KHA-7001".to_string(),
            }],
        };

        let resp = get_vehicle_billing_details(req, web::Json(query_body), s_data).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed.data.len(), 1);
        assert_eq!(parsed.data[0].vehicle_status, "INELIGIBLE");
        assert!(parsed.data[0].fees.is_empty());
    }

    #[actix_web::test]
    async fn test_delete_bill_allows_recreating_same_bill_and_rollback() {
        let s_data = create_mock_server_data().await;

        let bill_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "VH-950",
                    "vehicleNumber": "BA-05-PA-9500"
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2083-04" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        // 1. Create bill
        let req_create = actix_web::test::TestRequest::post().to_http_request();
        let resp_create = create_bill(web::Json(bill_res.clone()), req_create, s_data.clone()).await;
        assert_eq!(resp_create.status(), StatusCode::CREATED);
        let created_bytes = actix_web::body::to_bytes(resp_create.into_body()).await.unwrap();
        let created_bill: DatabaseResource = serde_json::from_slice(&created_bytes).unwrap();
        let bill_id = created_bill.id.expect("expected created bill id");

        // 2. Duplicate attempt while active fails with 409 Conflict
        let req_dup = actix_web::test::TestRequest::post().to_http_request();
        let resp_dup = create_bill(web::Json(bill_res.clone()), req_dup, s_data.clone()).await;
        assert_eq!(resp_dup.status(), StatusCode::CONFLICT);

        // 3. Soft-delete the bill
        let req_del = actix_web::test::TestRequest::delete().to_http_request();
        let resp_del = delete_bill(web::Path::from(bill_id), req_del, s_data.clone()).await;
        assert_eq!(resp_del.status(), StatusCode::OK);

        // 4. Re-creating the bill after soft-delete succeeds with 201 Created
        let req_recreate = actix_web::test::TestRequest::post().to_http_request();
        let resp_recreate = create_bill(web::Json(bill_res), req_recreate, s_data.clone()).await;
        assert_eq!(resp_recreate.status(), StatusCode::CREATED);
    }

    #[actix_web::test]
    async fn test_cross_endpoint_duplicate_between_create_bill_and_submit_vehicle_payment() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            20,
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "VH-CROSS-1",
                    "VehicleNumber": "BA-03-PA-3333",
                    "VehicleType": "Microbus",
                    "Owners": [{ "Name": "Bishnu Maya", "Phone": "9801112222" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Create a bill via `create_bill` for 2026-10-30, vehicle BA-03-PA-3333, eSewa 2000.00 (period 2083-07)
        let manual_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "paymentMethod": "eSewa",
                "vehicle": {
                    "id": "VH-CROSS-1",
                    "vehicleNumber": "BA-03-PA-3333"
                },
                "items": [
                    {
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "ruleId": "1",
                        "periodId": "2083-04"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let req_create = actix_web::test::TestRequest::post().to_http_request();
        let resp_create = create_bill(web::Json(manual_bill), req_create, s_data.clone()).await;
        assert_eq!(resp_create.status(), StatusCode::CREATED);

        // 2. Now attempt to submit a payment via `submit_vehicle_payment` for the same date, same vehicle, and same payment
        let lodbod_req = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!(
                "LB-CROSS-{}",
                Utc::now().timestamp_nanos_opt().unwrap_or(0)
            ),
            transaction_id: "ESEWA-CROSS-1".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-30T12:00:00+05:45".to_string(),
            vehicle_id: "VH-CROSS-1".to_string(),
            vehicle_number: "ba 03 pa 3333".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: None,
            payment_method: None,
        };

        let http_req = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_submit = submit_vehicle_payment(http_req, web::Json(lodbod_req), s_data.clone()).await;
        assert_eq!(resp_submit.status(), StatusCode::CONFLICT);
        let body = actix_web::body::to_bytes(resp_submit.into_body()).await.unwrap();
        let err: ApiErrorResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(err.error.code, "DUPLICATE_BILL");
    }

    #[actix_web::test]
    async fn test_modify_and_rollback_bill_lifecycle_with_duplicate_checks() {
        let s_data = create_mock_server_data().await;

        let orig_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "VH-MOD-1",
                    "vehicleNumber": "BA-06-PA-6000"
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2083-04" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };

        // 1. Create original bill
        let req_create = actix_web::test::TestRequest::post().to_http_request();
        let resp_create = create_bill(web::Json(orig_bill.clone()), req_create, s_data.clone()).await;
        assert_eq!(resp_create.status(), StatusCode::CREATED);
        let created: DatabaseResource =
            serde_json::from_slice(&actix_web::body::to_bytes(resp_create.into_body()).await.unwrap()).unwrap();
        let orig_id = created.id.unwrap();

        // 2. Modify the bill to a new period (marks original as AMENDED)
        let modified_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-10-30",
                "total": 2000.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "VH-MOD-1",
                    "vehicleNumber": "BA-06-PA-6000"
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2083-05" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let req_mod = actix_web::test::TestRequest::put().to_http_request();
        let resp_mod = modify_bill(web::Path::from(orig_id), web::Json(modified_bill.clone()), req_mod, s_data.clone()).await;
        assert_eq!(resp_mod.status(), StatusCode::OK);

        // 3. Trying to create another bill identical to the new modified bill fails with 409 Conflict
        let req_dup_mod = actix_web::test::TestRequest::post()
            .uri("/api/v1/bills/create?forced=true")
            .to_http_request();
        let resp_dup_mod = create_bill(web::Json(modified_bill), req_dup_mod, s_data.clone()).await;
        assert_eq!(resp_dup_mod.status(), StatusCode::CONFLICT);

        // 4. Since original bill was marked AMENDED, re-creating a bill for the original period (2083-04) is allowed
        let req_recreate_orig = actix_web::test::TestRequest::post().to_http_request();
        let resp_recreate_orig = create_bill(web::Json(orig_bill.clone()), req_recreate_orig, s_data.clone()).await;
        assert_eq!(resp_recreate_orig.status(), StatusCode::CREATED);
        let recreated: DatabaseResource =
            serde_json::from_slice(&actix_web::body::to_bytes(resp_recreate_orig.into_body()).await.unwrap()).unwrap();
        let recreated_id = recreated.id.unwrap();

        // 5. Rollback the newly created bill (marks it ROLLED_BACK)
        let req_rb = actix_web::test::TestRequest::post().to_http_request();
        let resp_rb = rollback_bill(web::Path::from(recreated_id.to_string()), req_rb, s_data.clone()).await;
        assert_eq!(resp_rb.status(), StatusCode::OK);

        // 6. After rollback, creating that bill again succeeds
        let req_after_rb = actix_web::test::TestRequest::post().to_http_request();
        let resp_after_rb = create_bill(web::Json(orig_bill), req_after_rb, s_data.clone()).await;
        assert_eq!(resp_after_rb.status(), StatusCode::CREATED);

        // 7. Verify audit log endpoints return logs for the bill
        let req_logs = actix_web::test::TestRequest::get().to_http_request();
        let resp_logs = get_bill_logs_by_bill_id(web::Path::from(orig_id), req_logs).await;
        assert_eq!(resp_logs.status(), StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_validation_reconciliation_and_status_lookup() {
        let s_data = create_mock_server_data().await;

        // 1. Missing required fields -> 400 Bad Request (INVALID_REQUEST)
        let invalid_req = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: "".to_string(),
            transaction_id: "ESEWA-1".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-30T10:00:00Z".to_string(),
            vehicle_id: "VH-1".to_string(),
            vehicle_number: "BA-01-PA-1111".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![],
            sangh_branch: None,
            payment_method: None,
        };
        let req1 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp1 = submit_vehicle_payment(req1, web::Json(invalid_req), s_data.clone()).await;
        assert_eq!(resp1.status(), StatusCode::BAD_REQUEST);

        // 2. Invalid paidAmount (negative or non-numeric) -> 400 Bad Request (INVALID_AMOUNT)
        let bad_amt_req = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!(
                "LB-BAD-AMT-{}",
                Utc::now().timestamp_nanos_opt().unwrap_or(0)
            ),
            transaction_id: "ESEWA-2".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-30T10:00:00Z".to_string(),
            vehicle_id: "VH-1".to_string(),
            vehicle_number: "BA-01-PA-1111".to_string(),
            paid_amount: "-100.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: None,
            payment_method: None,
        };
        let req2 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp2 = submit_vehicle_payment(req2, web::Json(bad_amt_req), s_data.clone()).await;
        assert_eq!(resp2.status(), StatusCode::BAD_REQUEST);

        // 3. Unknown vehicle -> 200 OK with RECONCILIATION_REQUIRED (VEHICLE_NOT_FOUND)
        let recon_ref = format!(
            "LB-RECON-ENDPOINT-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        let unknown_veh_req = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: recon_ref.clone(),
            transaction_id: "ESEWA-RECON-99".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-30T10:00:00Z".to_string(),
            vehicle_id: "VH-MISSING-999".to_string(),
            vehicle_number: "BA-99-PA-0000".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: None,
            payment_method: None,
        };
        let req3 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp3 = submit_vehicle_payment(req3, web::Json(unknown_veh_req), s_data.clone()).await;
        assert_eq!(resp3.status(), StatusCode::OK);
        let body3: ApiResponse<VehiclePaymentResult> =
            serde_json::from_slice(&actix_web::body::to_bytes(resp3.into_body()).await.unwrap()).unwrap();
        assert_eq!(body3.data.status, "RECONCILIATION_REQUIRED");
        assert_eq!(body3.data.reason_code.as_deref(), Some("VEHICLE_NOT_FOUND"));

        // 4. Query status for `recon_ref` -> 200 OK with overallStatus = RECONCILIATION_REQUIRED
        let req_status = actix_web::test::TestRequest::get()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_status =
            get_payment_receipt_status(req_status, web::Path::from(recon_ref), s_data.clone()).await;
        assert_eq!(resp_status.status(), StatusCode::OK);
        let status_body: ApiResponse<PaymentStatusResponseData> =
            serde_json::from_slice(&actix_web::body::to_bytes(resp_status.into_body()).await.unwrap()).unwrap();
        assert_eq!(status_body.data.overall_status, "RECONCILIATION_REQUIRED");

        // 5. Query status for non-existent reference -> 404 Not Found (PAYMENT_NOT_FOUND)
        let req_404 = actix_web::test::TestRequest::get()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_404 = get_payment_receipt_status(
            req_404,
            web::Path::from("NON-EXISTENT-REF-ID".to_string()),
            s_data,
        )
        .await;
        assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn test_duplicate_bill_requires_same_sangh_branch_and_same_fee_head() {
        let existing = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "Loadboard sthaniya",
            "total": 904,
            "paymentMethod": "CASH",
            "vehicle": {
                "id": "36048",
                "vehicleNumber": "KA-02-GHA-0006"
            },
            "items": [
                {
                    "title": "सदस्यता नविकरण शूल्क",
                    "amount": 800,
                    "ruleId": "39",
                    "feeHeadId": "3"
                }
            ],
            "status": "PAID"
        });

        // 1. Same vehicle + same date + same feeHeadId + same sanghBranch (case-insensitive)
        //    even with different ruleId / amount / paymentMethod -> DUPLICATE
        let dup_same_branch = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "loadboard sthaniya",
            "total": 800,
            "paymentMethod": "eSewa",
            "vehicle": {
                "id": "36048",
                "vehicleNumber": "KA-02-GHA-0006"
            },
            "items": [
                {
                    "title": "सदस्यता नविकरण शूल्क",
                    "amount": 800,
                    "ruleId": "99",
                    "feeHeadId": "3"
                }
            ]
        });
        assert!(is_same_bill_date_vehicle_payment(&dup_same_branch, &existing));

        // 2. Same vehicle + same date + same feeHeadId + DIFFERENT sanghBranch -> NOT duplicate
        let diff_branch = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "Hetauda Branch",
            "total": 904,
            "paymentMethod": "CASH",
            "vehicle": {
                "id": "36048",
                "vehicleNumber": "KA-02-GHA-0006"
            },
            "items": [
                {
                    "title": "सदस्यता नविकरण शूल्क",
                    "amount": 800,
                    "ruleId": "39",
                    "feeHeadId": "3"
                }
            ]
        });
        assert!(!is_same_bill_date_vehicle_payment(&diff_branch, &existing));

        // 3. Same vehicle + same date + same sanghBranch + DIFFERENT feeHeadId -> NOT duplicate
        let diff_fee_head = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "Loadboard sthaniya",
            "total": 904,
            "paymentMethod": "CASH",
            "vehicle": {
                "id": "36048",
                "vehicleNumber": "KA-02-GHA-0006"
            },
            "items": [
                {
                    "title": "Sadahitkosh Sulka",
                    "amount": 800,
                    "ruleId": "39",
                    "feeHeadId": "1"
                }
            ]
        });
        assert!(!is_same_bill_date_vehicle_payment(&diff_fee_head, &existing));

        // 4. sanghBranch omitted vs present -> NOT duplicate
        let missing_branch = serde_json::json!({
            "billingDate": "2026-11-16",
            "total": 904,
            "vehicle": {
                "id": "36048",
                "vehicleNumber": "KA-02-GHA-0006"
            },
            "items": [
                {
                    "title": "सदस्यता नविकरण शूल्क",
                    "amount": 800,
                    "ruleId": "39",
                    "feeHeadId": "3"
                }
            ]
        });
        assert!(!is_same_bill_date_vehicle_payment(&missing_branch, &existing));
    }

    #[actix_web::test]
    async fn test_create_bill_and_submit_payment_sangh_branch_validation_and_unavailable() {
        let s_data = create_mock_server_data().await;

        // Seed vehicle with two owner SanghBranch values
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            6390,
            DatabaseResource {
                id: Some(6390),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36017,
                    "VehicleNumber": "LU-548-GA-6236",
                    "VehicleType": "Container 10 Wheeler 17 Ton",
                    "Owners": [
                        {
                            "Name": "Brennan Walker",
                            "Phone": "9867926116",
                            "SanghBranch": "Loadboard sthaniya"
                        },
                        {
                            "Name": "Aayusha Sharma",
                            "Phone": "9865155296",
                            "SanghBranch": "Hetauda Branch"
                        }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Create bill for first valid SanghBranch -> 201 Created
        let bill_branch_1 = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-16",
                "sanghBranch": "Loadboard sthaniya",
                "total": 1000.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "36017",
                    "vehicleNumber": "LU-548-GA-6236"
                },
                "items": [
                    {
                        "title": "सदस्यता नविकरण शूल्क",
                        "amount": 1000.0,
                        "ruleId": "2",
                        "feeHeadId": "3"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp1 = create_bill(
            web::Json(bill_branch_1.clone()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::CREATED);

        // 2. Repeat on same vehicle, same date, same feeHeadId, same sanghBranch -> 409 DUPLICATE_BILL
        let resp_dup = create_bill(
            web::Json(bill_branch_1),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_dup.status(), StatusCode::CONFLICT);
        let err_dup: ApiErrorResponse =
            serde_json::from_slice(&actix_web::body::to_bytes(resp_dup.into_body()).await.unwrap())
                .unwrap();
        assert_eq!(err_dup.error.code, "DUPLICATE_BILL");

        // 3. Same vehicle, same date, same feeHeadId, but SECOND valid SanghBranch -> 201 Created
        let bill_branch_2 = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-16",
                "sanghBranch": "Hetauda Branch",
                "total": 1000.0,
                "paymentMethod": "CASH",
                "vehicle": {
                    "id": "36017",
                    "vehicleNumber": "LU-548-GA-6236"
                },
                "items": [
                    {
                        "title": "सदस्यता नविकरण शूल्क",
                        "amount": 1000.0,
                        "ruleId": "2",
                        "feeHeadId": "3"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_branch_2 = create_bill(
            web::Json(bill_branch_2),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_branch_2.status(), StatusCode::CREATED);

        // 4. Create bill with non-existent sanghBranch on vehicle -> 400 BRANCH_UNAVAILABLE ("branch unavailable")
        let bill_bad_branch = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-16",
                "sanghBranch": "Birgunj NonExistent",
                "total": 1000.0,
                "vehicle": {
                    "id": "36017",
                    "vehicleNumber": "LU-548-GA-6236"
                },
                "items": [{ "title": "Entry", "amount": 500.0, "feeHeadId": "29" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_bad = create_bill(
            web::Json(bill_bad_branch),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_bad.status(), StatusCode::BAD_REQUEST);
        let err_bad: ApiErrorResponse =
            serde_json::from_slice(&actix_web::body::to_bytes(resp_bad.into_body()).await.unwrap())
                .unwrap();
        assert_eq!(err_bad.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_bad.error.message, "branch unavailable");

        // 5. submit_vehicle_payment with invalid sanghBranch -> 400 BRANCH_UNAVAILABLE ("branch unavailable")
        let pay_bad_branch = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!(
                "LB-BAD-BR-{}",
                Utc::now().timestamp_nanos_opt().unwrap_or(0)
            ),
            transaction_id: "ESEWA-BAD-BR".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-11-16T10:00:00+05:45".to_string(),
            vehicle_id: "36017".to_string(),
            vehicle_number: "LU-548-GA-6236".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-08".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: Some("NonExistent Branch".to_string()),
            payment_method: None,
        };
        let resp_pay_bad = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(pay_bad_branch),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_pay_bad.status(), StatusCode::BAD_REQUEST);
        let err_pay_bad: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_pay_bad.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_pay_bad.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_pay_bad.error.message, "branch unavailable");

        // 6. submit_vehicle_payment with valid sanghBranch succeeds with 201 Created
        let pay_good_branch = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!(
                "LB-GOOD-BR-{}",
                Utc::now().timestamp_nanos_opt().unwrap_or(0)
            ),
            transaction_id: "ESEWA-GOOD-BR".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-11-16T10:05:00+05:45".to_string(),
            vehicle_id: "36017".to_string(),
            vehicle_number: "LU-548-GA-6236".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: Some("Hetauda Branch".to_string()),
            payment_method: None,
        };
        let resp_pay_good = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(pay_good_branch),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_pay_good.status(), StatusCode::CREATED);

        // 7. Vehicle with explicit empty/null SanghBranch returns "branch unavailable" even when request omits sanghBranch
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            6391,
            DatabaseResource {
                id: Some(6391),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 36018,
                    "VehicleNumber": "BA-01-PA-36018",
                    "Owners": [{ "Name": "No Branch Owner", "SanghBranch": null }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let bill_null_vehicle_branch = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-16",
                "total": 500.0,
                "vehicle": {
                    "id": "36018",
                    "vehicleNumber": "BA-01-PA-36018"
                },
                "items": [{ "title": "Entry", "amount": 500.0, "feeHeadId": "29" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_null = create_bill(
            web::Json(bill_null_vehicle_branch),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data,
        )
        .await;
        assert_eq!(resp_null.status(), StatusCode::BAD_REQUEST);
        let err_null: ApiErrorResponse =
            serde_json::from_slice(&actix_web::body::to_bytes(resp_null.into_body()).await.unwrap())
                .unwrap();
        assert_eq!(err_null.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_null.error.message, "branch unavailable");
    }

    #[actix_web::test]
    async fn test_get_payment_receipt_status_all_returns_all_payment_references() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let ref_success = format!("LB-ALL-SUCC-{}", uniq);
        let ref_partial = format!("LB-ALL-PART-{}", uniq);
        let ref_recon = format!("LB-ALL-RECON-{}", uniq);

        // Cached bills: one full SUCCESS ref and one SUCCESS leg of a PARTIALLY_RECONCILED ref
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::BillResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "lodbodPaymentReferenceId": ref_success,
                        "esewaTransactionId": "ESEWA-ALL-1",
                        "receiptNumber": "ONL-9101",
                        "vehicle": { "id": "VH-9101" }
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::BillResource,
                9102,
                DatabaseResource {
                    id: Some(9102),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "lodbodPaymentReferenceId": ref_partial,
                        "esewaTransactionId": "ESEWA-ALL-2",
                        "receiptNumber": "ONL-9102",
                        "vehicle": { "id": "VH-9102" }
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        // Reconciliation entries: one paired with ref_partial and one standalone recon ref
        {
            let mut store = get_reconciliation_store().write().unwrap();
            store.entry(ref_partial.clone()).or_default().push(VehiclePaymentResult {
                lodbod_payment_reference_id: ref_partial.clone(),
                transaction_id: "ESEWA-ALL-2".to_string(),
                vehicle_id: "VH-9103".to_string(),
                status: "RECONCILIATION_REQUIRED".to_string(),
                billing_id: None,
                receipt_number: None,
                receipt_status: Some("NOT_CREATED".to_string()),
                receipt_url: None,
                processed_at: None,
                reason_code: Some("VEHICLE_NOT_FOUND".to_string()),
                message: Some("Needs reconciliation".to_string()),
                duplicate: false,
            });
            store.entry(ref_recon.clone()).or_default().push(VehiclePaymentResult {
                lodbod_payment_reference_id: ref_recon.clone(),
                transaction_id: "ESEWA-ALL-3".to_string(),
                vehicle_id: "VH-9104".to_string(),
                status: "RECONCILIATION_REQUIRED".to_string(),
                billing_id: None,
                receipt_number: None,
                receipt_status: Some("NOT_CREATED".to_string()),
                receipt_url: None,
                processed_at: None,
                reason_code: Some("VEHICLE_NOT_FOUND".to_string()),
                message: Some("Needs reconciliation".to_string()),
                duplicate: false,
            });
        }

        for path_param in ["all", "ALL"] {
            let req = actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request();
            let resp = get_payment_receipt_status(
                req,
                web::Path::from(path_param.to_string()),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            let parsed: ApiResponse<Vec<PaymentStatusResponseData>> = serde_json::from_slice(
                &actix_web::body::to_bytes(resp.into_body()).await.unwrap(),
            )
            .unwrap();
            assert!(parsed.success);

            let keys: Vec<&str> = parsed
                .data
                .iter()
                .map(|d| d.lodbod_payment_reference_id.as_str())
                .collect();
            let mut sorted = keys.clone();
            sorted.sort();
            assert_eq!(keys, sorted);

            let succ_item = parsed
                .data
                .iter()
                .find(|d| d.lodbod_payment_reference_id == ref_success)
                .expect("missing SUCCESS item");
            assert_eq!(succ_item.overall_status, "SUCCESS");
            assert_eq!(succ_item.vehicles.len(), 1);
            assert_eq!(succ_item.vehicles[0].billing_id.as_deref(), Some("BILL-9101"));

            let part_item = parsed
                .data
                .iter()
                .find(|d| d.lodbod_payment_reference_id == ref_partial)
                .expect("missing PARTIALLY_RECONCILED item");
            assert_eq!(part_item.overall_status, "PARTIALLY_RECONCILED");
            assert_eq!(part_item.vehicles.len(), 2);

            let recon_item = parsed
                .data
                .iter()
                .find(|d| d.lodbod_payment_reference_id == ref_recon)
                .expect("missing RECONCILIATION_REQUIRED item");
            assert_eq!(recon_item.overall_status, "RECONCILIATION_REQUIRED");
            assert_eq!(recon_item.vehicles.len(), 1);
        }
    }

    #[test]
    fn test_extract_bill_sangh_branch_all_locations_and_precedence() {
        // 1. Top-level sanghBranch & SanghBranch trimmed
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({ "sanghBranch": "  Main Branch  " })),
            Some("Main Branch".to_string())
        );
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({ "SanghBranch": "  Birgunj Branch " })),
            Some("Birgunj Branch".to_string())
        );

        // 2. Top-level overrides nested vehicle / branch / items
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({
                "sanghBranch": "Top Branch",
                "vehicle": { "sanghBranch": "Vehicle Branch" },
                "branch": { "sanghBranch": "BranchObj Branch" },
                "items": [{ "sanghBranch": "Item Branch" }]
            })),
            Some("Top Branch".to_string())
        );

        // 3. Fallback to nested vehicle.sanghBranch / vehicle.SanghBranch
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({
                "sanghBranch": "   ",
                "vehicle": { "SanghBranch": "Hetauda Branch" },
                "branch": { "sanghBranch": "Other Branch" }
            })),
            Some("Hetauda Branch".to_string())
        );

        // 4. Fallback to branch.sanghBranch / branch.SanghBranch
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({
                "vehicle": { "id": "101" },
                "branch": { "SanghBranch": "Pathlaiya Branch" }
            })),
            Some("Pathlaiya Branch".to_string())
        );

        // 5. Fallback to first non-empty items[*].sanghBranch / SanghBranch
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({
                "items": [
                    { "title": "Fee 1", "sanghBranch": "" },
                    { "title": "Fee 2", "SanghBranch": "  Narayangadh Branch  " }
                ]
            })),
            Some("Narayangadh Branch".to_string())
        );

        // 6. Missing / empty / non-string returns None
        assert_eq!(
            extract_bill_sangh_branch(&serde_json::json!({
                "sanghBranch": null,
                "vehicle": { "sanghBranch": "   " },
                "branch": { "id": "1", "name": "Main Branch" },
                "items": [{ "title": "Fee", "sanghBranch": 123 }]
            })),
            None
        );
    }

    #[test]
    fn test_extract_and_validate_vehicle_sangh_branches_comprehensive() {
        // 1. Top-level string + array + Owners + owners with case-insensitive deduplication
        let multi_branch_vehicle = serde_json::json!({
            "SanghBranch": "  Loadboard sthaniya  ",
            "sanghBranch": ["LOADBOARD STHANIYA", "Hetauda Branch"],
            "Owners": [
                { "Name": "Owner 1", "SanghBranch": "hetauda branch" },
                { "Name": "Owner 2", "sanghBranch": ["Birgunj Branch", "नारायणी शाखा"] }
            ]
        });
        let extracted = extract_vehicle_sangh_branches(&multi_branch_vehicle);
        assert_eq!(
            extracted,
            vec![
                "Loadboard sthaniya".to_string(),
                "Hetauda Branch".to_string(),
                "Birgunj Branch".to_string(),
                "नारायणी शाखा".to_string(),
            ]
        );

        // Lowercase `owners` array key also supported
        let lowercase_owners = serde_json::json!({
            "owners": [{ "Name": "Owner 3", "sanghBranch": "Kathmandu Branch" }]
        });
        assert_eq!(
            extract_vehicle_sangh_branches(&lowercase_owners),
            vec!["Kathmandu Branch".to_string()]
        );

        // 2. validate_vehicle_sangh_branch case-insensitive & Unicode match returns stored canonical casing
        assert_eq!(
            validate_vehicle_sangh_branch(&multi_branch_vehicle, Some("  hetauda branch ")),
            Ok(Some("Hetauda Branch".to_string()))
        );
        assert_eq!(
            validate_vehicle_sangh_branch(&multi_branch_vehicle, Some("नारायणी शाखा")),
            Ok(Some("नारायणी शाखा".to_string()))
        );
        // None / whitespace request picks first available branch
        assert_eq!(
            validate_vehicle_sangh_branch(&multi_branch_vehicle, None),
            Ok(Some("Loadboard sthaniya".to_string()))
        );
        assert_eq!(
            validate_vehicle_sangh_branch(&multi_branch_vehicle, Some("   ")),
            Ok(Some("Loadboard sthaniya".to_string()))
        );
        // Non-existent requested branch returns Err("branch unavailable")
        assert_eq!(
            validate_vehicle_sangh_branch(&multi_branch_vehicle, Some("Pokhara Branch")),
            Err("branch unavailable".to_string())
        );

        // 3. Explicit null / empty string / empty array SanghBranch fields return "branch unavailable"
        for explicit_empty in [
            serde_json::json!({ "SanghBranch": null }),
            serde_json::json!({ "sanghBranch": "   " }),
            serde_json::json!({ "SanghBranch": [] }),
            serde_json::json!({ "Owners": [{ "Name": "A", "SanghBranch": null }] }),
            serde_json::json!({ "owners": [{ "Name": "B", "sanghBranch": "" }] }),
        ] {
            assert_eq!(
                validate_vehicle_sangh_branch(&explicit_empty, None),
                Err("branch unavailable".to_string())
            );
            assert_eq!(
                validate_vehicle_sangh_branch(&explicit_empty, Some("Any Branch")),
                Err("branch unavailable".to_string())
            );
        }

        // 4. Legacy vehicle omitting SanghBranch keys altogether: None ok, explicit request fails
        let legacy_vehicle = serde_json::json!({
            "VehicleId": 100,
            "VehicleNumber": "BA-01-PA-0100",
            "Owners": [{ "Name": "Legacy Owner", "Phone": "9800000000" }]
        });
        assert_eq!(validate_vehicle_sangh_branch(&legacy_vehicle, None), Ok(None));
        assert_eq!(
            validate_vehicle_sangh_branch(&legacy_vehicle, Some("Any Branch")),
            Err("branch unavailable".to_string())
        );

        // 5. Comma-separated multi-branch SanghBranch values split into distinct branches
        let comma_branches_vehicle = serde_json::json!({
            "SanghBranch": "Loadboard sthaniya, Lumbini sangh, Lumbini Truck Yatayat Byawasayi Sangh"
        });
        assert_eq!(
            extract_vehicle_sangh_branches(&comma_branches_vehicle),
            vec![
                "Loadboard sthaniya".to_string(),
                "Lumbini sangh".to_string(),
                "Lumbini Truck Yatayat Byawasayi Sangh".to_string(),
            ]
        );
        assert!(vehicle_has_sangh_branch(
            &comma_branches_vehicle,
            REQUIRED_STHANIYA_BRANCH
        ));
        assert_eq!(
            validate_vehicle_sangh_branch(&comma_branches_vehicle, Some("Lumbini sangh")),
            Ok(Some("Lumbini sangh".to_string()))
        );
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_sthaniya_branch_and_comma_separated_sangh_branch() {
        let s_data = create_mock_server_data().await;

        // Vehicle 24631: comma-separated SanghBranch containing "Loadboard sthaniya"
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            100,
            DatabaseResource {
                id: Some(100),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 24631,
                    "VehicleNumber": "Province-0-55-744-CA-8536",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya, Lumbini sangh, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Owner One", "Phone": "9800000001" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 24632: Loadboard sthaniya appears in owner's comma-separated SanghBranch list (later item)
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            101,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 24632,
                    "VehicleNumber": "BA-01-PA-2463",
                    "VehicleType": "Bus",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{
                        "Name": "Owner Two",
                        "Phone": "9800000002",
                        "SanghBranch": "Lumbini sangh, Loadboard sthaniya, Lumbini Truck Yatayat Byawasayi Sangh"
                    }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 24633: comma-separated SanghBranch WITHOUT "Loadboard sthaniya"
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            102,
            DatabaseResource {
                id: Some(102),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 24633,
                    "VehicleNumber": "BA-01-PA-9991",
                    "VehicleType": "Bus",
                    "SanghBranch": "Lumbini sangh, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Other Branch Owner", "Phone": "9800000003" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Vehicle 24634: no SanghBranch key at all
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            103,
            DatabaseResource {
                id: Some(103),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 24634,
                    "VehicleNumber": "BA-01-PA-9992",
                    "VehicleType": "Bus",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "No Branch Owner", "Phone": "9800000004" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Valid request matching "Loadboard sthaniya" succeeds for both comma-separated vehicles
        let req_ok = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let body_ok: GetVehicleBillingDetailsRequest = serde_json::from_str(
            r#"{
                "vehicles": [
                    {
                        "vehicleId": "24631",
                        "sthaniyaBranch": "Loadboard sthaniya",
                        "vehicleNumber": "Province-0-55-744-CA-8536"
                    },
                    {
                        "vehicleId": "24632",
                        "sthaniyaBranch": "Loadboard sthaniya",
                        "vehicleNumber": "BA-01-PA-2463"
                    }
                ]
            }"#,
        )
        .unwrap();
        let resp_ok = get_vehicle_billing_details(req_ok, web::Json(body_ok), s_data.clone()).await;
        assert_eq!(resp_ok.status(), StatusCode::OK);
        let bytes_ok = actix_web::body::to_bytes(resp_ok.into_body()).await.unwrap();
        let raw_ok: Value = serde_json::from_slice(&bytes_ok).unwrap();
        assert_eq!(
            raw_ok["data"][0].get("paymentHistory"),
            Some(&serde_json::json!([]))
        );
        assert_eq!(
            raw_ok["data"][0]["fees"][0]["periods"].as_array().map(|a| a.len()),
            Some(12)
        );
        assert_eq!(
            raw_ok["data"][1].get("paymentHistory"),
            Some(&serde_json::json!([]))
        );
        assert_eq!(
            raw_ok["data"][1]["fees"][0]["periods"].as_array().map(|a| a.len()),
            Some(12)
        );
        let parsed_ok: ApiResponse<Vec<VehicleBillingDetails>> =
            serde_json::from_slice(&bytes_ok).unwrap();
        assert_eq!(parsed_ok.data.len(), 2);
        assert_eq!(parsed_ok.data[0].vehicle_status, "ELIGIBLE");
        assert_eq!(
            parsed_ok.data[0].sthaniya_branch.as_deref(),
            Some("Loadboard sthaniya")
        );
        assert!(parsed_ok.data[0].payment_history.is_empty());
        assert_eq!(parsed_ok.data[0].fees[0].periods.len(), 12);
        assert!(parsed_ok.data[0].fees[0].periods.iter().all(|p| p.payable));
        assert_eq!(parsed_ok.data[0].fees[1].periods.len(), 1);
        assert!(parsed_ok.data[0].fees[1].periods[0].payable);
        assert_eq!(parsed_ok.data[0].is_sample_billing_data, None);
        assert_eq!(parsed_ok.data[0].message, None);
        assert_eq!(parsed_ok.data[1].vehicle_status, "ELIGIBLE");
        assert!(parsed_ok.data[1].payment_history.is_empty());
        assert_eq!(parsed_ok.data[1].fees[0].periods.len(), 12);
        assert_eq!(parsed_ok.data[1].is_sample_billing_data, None);

        // 2. Non-Loadboard valid branch in Vehicle's SanghBranch without billing rules
        // returns 200 OK with Loadboard sthaniya sample billing data, payable periods, and explicit notice
        let req_non_loadboard = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let body_non_loadboard: GetVehicleBillingDetailsRequest = serde_json::from_str(
            r#"{
                "vehicles": [
                    {
                        "vehicleId": "24631",
                        "sthaniyaBranch": "Lumbini Truck Yatayat Byawasayi Sangh",
                        "vehicleNumber": "Province-0-55-744-CA-8536"
                    },
                    {
                        "vehicleId": "24632",
                        "sthaniyaBranch": "Lumbini sangh",
                        "vehicleNumber": "BA-01-PA-2463"
                    }
                ]
            }"#,
        )
        .unwrap();
        let resp_non_loadboard = get_vehicle_billing_details(
            req_non_loadboard,
            web::Json(body_non_loadboard),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_non_loadboard.status(), StatusCode::OK);
        let bytes_non_loadboard = actix_web::body::to_bytes(resp_non_loadboard.into_body())
            .await
            .unwrap();
        let raw_non_loadboard: Value = serde_json::from_slice(&bytes_non_loadboard).unwrap();
        assert_eq!(
            raw_non_loadboard["data"][0].get("paymentHistory"),
            Some(&serde_json::json!([]))
        );
        assert_eq!(
            raw_non_loadboard["data"][0]["fees"][0]["periods"].as_array().map(|a| a.len()),
            Some(12)
        );
        assert_eq!(
            raw_non_loadboard["data"][1].get("paymentHistory"),
            Some(&serde_json::json!([]))
        );
        let parsed_non_loadboard: ApiResponse<Vec<VehicleBillingDetails>> =
            serde_json::from_slice(&bytes_non_loadboard).unwrap();
        assert_eq!(parsed_non_loadboard.data.len(), 2);
        assert_eq!(parsed_non_loadboard.data[0].vehicle_status, "ELIGIBLE");
        assert_eq!(
            parsed_non_loadboard.data[0].sthaniya_branch.as_deref(),
            Some("Lumbini Truck Yatayat Byawasayi Sangh")
        );
        assert_eq!(parsed_non_loadboard.data[0].fees.len(), 2);
        assert!(parsed_non_loadboard.data[0].payment_history.is_empty());
        assert_eq!(parsed_non_loadboard.data[0].fees[0].periods.len(), 12);
        assert_eq!(parsed_non_loadboard.data[0].fees[1].periods.len(), 1);
        assert_eq!(parsed_non_loadboard.data[0].is_sample_billing_data, Some(true));
        assert_eq!(
            parsed_non_loadboard.data[0].sample_source_branch.as_deref(),
            Some("Loadboard sthaniya")
        );
        assert!(parsed_non_loadboard.data[0]
            .message
            .as_deref()
            .is_some_and(|m| m
                .contains("This is a placeholder fee heads, but there are no billing rules setup for this sangh")
                && m.contains("Lumbini Truck Yatayat Byawasayi Sangh")
                && m.contains("Loadboard sthaniya")));
        assert_eq!(parsed_non_loadboard.data[1].vehicle_status, "ELIGIBLE");
        assert_eq!(
            parsed_non_loadboard.data[1].sthaniya_branch.as_deref(),
            Some("Lumbini sangh")
        );
        assert_eq!(parsed_non_loadboard.data[1].fees.len(), 2);
        assert_eq!(parsed_non_loadboard.data[1].is_sample_billing_data, Some(true));
        assert_eq!(
            parsed_non_loadboard.data[1].sample_source_branch.as_deref(),
            Some("Loadboard sthaniya")
        );
        assert!(parsed_non_loadboard.data[1]
            .message
            .as_deref()
            .is_some_and(|m| m
                .contains("This is a placeholder fee heads, but there are no billing rules setup for this sangh")
                && m.contains("Lumbini sangh")
                && m.contains("Loadboard sthaniya")));

        // 3. Empty / whitespace sthaniyaBranch in request throws 400 INVALID_REQUEST
        for bad_branch in ["", "   "] {
            let req_bad = actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request();
            let resp_bad = get_vehicle_billing_details(
                req_bad,
                web::Json(GetVehicleBillingDetailsRequest {
                    vehicles: vec![LodbodVehicleQuery {
                        vehicle_id: "24631".to_string(),
                        sthaniya_branch: bad_branch.to_string(),
                        vehicle_number: "Province-0-55-744-CA-8536".to_string(),
                    }],
                }),
                s_data.clone(),
            )
            .await;
            assert_eq!(
                resp_bad.status(),
                StatusCode::BAD_REQUEST,
                "bad_branch={bad_branch:?}"
            );
            let bytes = actix_web::body::to_bytes(resp_bad.into_body()).await.unwrap();
            let err: ApiErrorResponse = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(err.error.code, "INVALID_REQUEST");
        }

        // Missing or null sthaniyaBranch fails deserialization
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(
            r#"{"vehicles":[{"vehicleId":"24631","vehicleNumber":"Province-0-55-744-CA-8536"}]}"#,
        )
        .is_err());
        assert!(serde_json::from_str::<GetVehicleBillingDetailsRequest>(
            r#"{"vehicles":[{"vehicleId":"24631","sthaniyaBranch":null,"vehicleNumber":"Province-0-55-744-CA-8536"}]}"#,
        )
        .is_err());

        // 4. Branch not present in vehicle's SanghBranch throws 400 BRANCH_UNAVAILABLE
        let req_unrelated_branch = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_unrelated = get_vehicle_billing_details(
            req_unrelated_branch,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24631".to_string(),
                    sthaniya_branch: "Unrelated Branch".to_string(),
                    vehicle_number: "Province-0-55-744-CA-8536".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_unrelated.status(), StatusCode::BAD_REQUEST);
        let bytes_unrelated = actix_web::body::to_bytes(resp_unrelated.into_body())
            .await
            .unwrap();
        let err_unrelated: ApiErrorResponse = serde_json::from_slice(&bytes_unrelated).unwrap();
        assert_eq!(err_unrelated.error.code, "BRANCH_UNAVAILABLE");

        // 5. Vehicle without "Loadboard sthaniya" in SanghBranch throws 400 BRANCH_UNAVAILABLE when requesting Loadboard sthaniya
        let req_other = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_other = get_vehicle_billing_details(
            req_other,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24633".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "BA-01-PA-9991".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_other.status(), StatusCode::BAD_REQUEST);
        let bytes_other = actix_web::body::to_bytes(resp_other.into_body()).await.unwrap();
        let err_other: ApiErrorResponse = serde_json::from_slice(&bytes_other).unwrap();
        assert_eq!(err_other.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_other.error.message, "branch unavailable");

        // 6. Vehicle omitting SanghBranch key altogether throws 400 BRANCH_UNAVAILABLE
        let req_missing = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_missing = get_vehicle_billing_details(
            req_missing,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24634".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "BA-01-PA-9992".to_string(),
                }],
            }),
            s_data,
        )
        .await;
        assert_eq!(resp_missing.status(), StatusCode::BAD_REQUEST);
        let bytes_missing = actix_web::body::to_bytes(resp_missing.into_body())
            .await
            .unwrap();
        let err_missing: ApiErrorResponse = serde_json::from_slice(&bytes_missing).unwrap();
        assert_eq!(err_missing.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_missing.error.message, "branch unavailable");
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_rejects_vehicle_id_number_mismatch() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            100,
            DatabaseResource {
                id: Some(100),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 24631,
                    "VehicleNumber": "Province-0-55-744-CA-8536",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Owner One", "Phone": "9800000001" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            101,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 99999,
                    "VehicleNumber": "BA-01-PA-2463",
                    "VehicleType": "Bus",
                    "SanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Owner Two", "Phone": "9800000002" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Valid vehicleNumber + wrong vehicleId in endpoint
        let req1 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp1 = get_vehicle_billing_details(
            req1,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "11111".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "Province-0-55-744-CA-8536".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::BAD_REQUEST);
        let bytes1 = actix_web::body::to_bytes(resp1.into_body()).await.unwrap();
        let err1: ApiErrorResponse = serde_json::from_slice(&bytes1).unwrap();
        assert_eq!(err1.error.code, "VEHICLE_MISMATCH");

        // 2. Valid vehicleId + wrong vehicleNumber in endpoint
        let req2 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp2 = get_vehicle_billing_details(
            req2,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24631".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "NA-99-PA-9999".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp2.status(), StatusCode::BAD_REQUEST);
        let bytes2 = actix_web::body::to_bytes(resp2.into_body()).await.unwrap();
        let err2: ApiErrorResponse = serde_json::from_slice(&bytes2).unwrap();
        assert_eq!(err2.error.code, "VEHICLE_MISMATCH");

        // 3. vehicleId of Vehicle A paired with vehicleNumber of Vehicle B
        let req3 = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp3 = get_vehicle_billing_details(
            req3,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24631".to_string(),
                    sthaniya_branch: REQUIRED_STHANIYA_BRANCH.to_string(),
                    vehicle_number: "BA-01-PA-2463".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp3.status(), StatusCode::BAD_REQUEST);
        let bytes3 = actix_web::body::to_bytes(resp3.into_body()).await.unwrap();
        let err3: ApiErrorResponse = serde_json::from_slice(&bytes3).unwrap();
        assert_eq!(err3.error.code, "VEHICLE_MISMATCH");

        // 4. Fresh TQMS vehicle matching number but conflicting ID returns VehicleMismatch
        let fresh_tqms = serde_json::json!({
            "VehicleId": 24631,
            "VehicleNumber": "Province-0-55-744-CA-8536",
            "SanghBranch": "Loadboard sthaniya",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Fresh TQMS Owner", "Phone": "9800000001" }]
        });
        let mismatch_err = resolve_single_vehicle_billing_details(
            "77777",
            "Province-0-55-744-CA-8536",
            "PROVINCE055744CA8536",
            Some(fresh_tqms),
            REQUIRED_STHANIYA_BRANCH,
            &s_data,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            mismatch_err,
            VehicleBillingDetailsError::VehicleMismatch { .. }
        ));
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_non_loadboard_branch_with_and_without_rules() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            100,
            DatabaseResource {
                id: Some(100),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 24631,
                    "VehicleNumber": "Province-0-55-744-CA-8536",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Owner One", "Phone": "9800000001" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // Seed a prior BillResource payment to verify paid period status and paymentHistory output
        s_data.cache.write().await.write(
            ResourceName::BillResource,
            255,
            DatabaseResource {
                id: Some(255),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "vehicle": {
                        "id": "24631",
                        "vehicleNumber": "Province-0-55-744-CA-8536"
                    },
                    "paymentMethod": "eSewa",
                    "billingDate": "2026-10-28",
                    "receiptNumber": "ONL-000986",
                    "fiscalYearId": "2083/84",
                    "lodbodPaymentReferenceId": "LB-PAY-1100",
                    "items": [{
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "ruleId": "FEE-01",
                        "periodId": "2083-07"
                    }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Without billing rule for "Lumbini Truck Yatayat Byawasayi Sangh":
        // displays placeholder fee heads of "Loadboard sthaniya" with unpaid periods (paid 2083-07 removed)
        let req_without_rules = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_without_rules = get_vehicle_billing_details(
            req_without_rules,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24631".to_string(),
                    sthaniya_branch: "Lumbini Truck Yatayat Byawasayi Sangh".to_string(),
                    vehicle_number: "Province-0-55-744-CA-8536".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_without_rules.status(), StatusCode::OK);
        let bytes_without = actix_web::body::to_bytes(resp_without_rules.into_body())
            .await
            .unwrap();
        let raw_without: Value = serde_json::from_slice(&bytes_without).unwrap();
        let keys_without: Vec<&str> = raw_without["data"][0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let fees_idx_without = keys_without.iter().position(|&k| k == "fees").unwrap();
        assert_eq!(
            keys_without.get(fees_idx_without + 1).copied(),
            Some("paymentHistory")
        );
        assert_eq!(
            raw_without["data"][0]["paymentHistory"]
                .as_array()
                .map(|a| a.len()),
            Some(1)
        );
        let parsed_without: ApiResponse<Vec<VehicleBillingDetails>> =
            serde_json::from_slice(&bytes_without).unwrap();
        assert_eq!(parsed_without.data.len(), 1);
        assert_eq!(parsed_without.data[0].vehicle_status, "ELIGIBLE");
        assert_eq!(parsed_without.data[0].fees.len(), 2);
        assert_eq!(parsed_without.data[0].fees[0].fee_id, "FEE-01");
        assert_eq!(parsed_without.data[0].fees[1].fee_id, "FEE-02");
        assert_eq!(parsed_without.data[0].payment_history.len(), 1);
        let hist_wo = &parsed_without.data[0].payment_history[0];
        assert_eq!(hist_wo.billing_id, "BILL-255");
        assert_eq!(hist_wo.fee_id, "FEE-01");
        assert_eq!(hist_wo.fee_title, "Sadahitkosh Sulka");
        assert_eq!(hist_wo.amount, "2000.00");
        assert_eq!(hist_wo.currency, "NPR");
        assert_eq!(hist_wo.fiscal_year, "2083/84");
        assert_eq!(hist_wo.billing_period, "2083-07");
        assert_eq!(hist_wo.payment_status, "PAID");
        assert_eq!(hist_wo.payment_method, "eSewa");
        assert_eq!(hist_wo.payment_date, "2026-10-28");
        assert_eq!(hist_wo.receipt_number, "ONL-000986");
        assert_eq!(
            hist_wo.lodbod_payment_reference_id.as_deref(),
            Some("LB-PAY-1100")
        );
        assert_eq!(parsed_without.data[0].fees[0].periods.len(), 11);
        assert!(!parsed_without.data[0].fees[0]
            .periods
            .iter()
            .any(|p| p.period_id == "2083-07"));
        assert!(parsed_without.data[0].fees[0]
            .periods
            .iter()
            .all(|p| p.status == "UNPAID"
                && p.payable
                && p.receipt_number.is_none()
                && p.payment_date.is_none()
                && p.payment_method.is_none()));
        assert_eq!(parsed_without.data[0].fees[1].periods.len(), 1);
        assert_eq!(parsed_without.data[0].is_sample_billing_data, Some(true));
        assert_eq!(
            parsed_without.data[0].sample_source_branch.as_deref(),
            Some("Loadboard sthaniya")
        );
        assert!(parsed_without.data[0]
            .message
            .as_deref()
            .is_some_and(|m| m
                .contains("This is a placeholder fee heads, but there are no billing rules setup for this sangh")
                && m.contains("Lumbini Truck Yatayat Byawasayi Sangh")
                && m.contains("Loadboard sthaniya")));

        // 2. Seed an active BILLING_RULE for "Lumbini Truck Yatayat Byawasayi Sangh"
        s_data.cache.write().await.write(
            ResourceName::BillingRuleResource,
            501,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "scope": "COMMON",
                    "amount": 500,
                    "status": "ACTIVE",
                    "fiscalYear": "2083/2084",
                    "resourceType": "BILLING_RULE",
                    "sthaniyaBranch": "Lumbini Truck Yatayat Byawasayi Sangh"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let req_with_rules = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_with_rules = get_vehicle_billing_details(
            req_with_rules,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "24631".to_string(),
                    sthaniya_branch: "Lumbini Truck Yatayat Byawasayi Sangh".to_string(),
                    vehicle_number: "Province-0-55-744-CA-8536".to_string(),
                }],
            }),
            s_data,
        )
        .await;
        assert_eq!(resp_with_rules.status(), StatusCode::OK);
        let bytes_with = actix_web::body::to_bytes(resp_with_rules.into_body())
            .await
            .unwrap();
        let raw_with: Value = serde_json::from_slice(&bytes_with).unwrap();
        let keys_with: Vec<&str> = raw_with["data"][0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let fees_idx_with = keys_with.iter().position(|&k| k == "fees").unwrap();
        assert_eq!(
            keys_with.get(fees_idx_with + 1).copied(),
            Some("paymentHistory")
        );
        assert_eq!(
            raw_with["data"][0]["paymentHistory"]
                .as_array()
                .map(|a| a.len()),
            Some(1)
        );
        let parsed_with: ApiResponse<Vec<VehicleBillingDetails>> =
            serde_json::from_slice(&bytes_with).unwrap();
        assert_eq!(parsed_with.data.len(), 1);
        assert_eq!(parsed_with.data[0].vehicle_status, "ELIGIBLE");
        assert_eq!(parsed_with.data[0].payment_history.len(), 1);
        let hist_w = &parsed_with.data[0].payment_history[0];
        assert_eq!(hist_w.billing_id, "BILL-255");
        assert_eq!(hist_w.fee_id, "FEE-01");
        assert_eq!(hist_w.fee_title, "Sadahitkosh Sulka");
        assert_eq!(hist_w.amount, "2000.00");
        assert_eq!(hist_w.currency, "NPR");
        assert_eq!(hist_w.fiscal_year, "2083/84");
        assert_eq!(hist_w.billing_period, "2083-07");
        assert_eq!(hist_w.payment_status, "PAID");
        assert_eq!(hist_w.payment_method, "eSewa");
        assert_eq!(hist_w.payment_date, "2026-10-28");
        assert_eq!(hist_w.receipt_number, "ONL-000986");
        assert_eq!(
            hist_w.lodbod_payment_reference_id.as_deref(),
            Some("LB-PAY-1100")
        );
        assert_eq!(parsed_with.data[0].fees[0].periods.len(), 11);
        assert!(!parsed_with.data[0].fees[0]
            .periods
            .iter()
            .any(|p| p.period_id == "2083-07"));
        assert!(parsed_with.data[0].fees[0]
            .periods
            .iter()
            .all(|p| p.status == "UNPAID"
                && p.payable
                && p.receipt_number.is_none()
                && p.payment_date.is_none()
                && p.payment_method.is_none()));
        assert_eq!(parsed_with.data[0].is_sample_billing_data, None);
        assert_eq!(parsed_with.data[0].sample_source_branch, None);
        assert_eq!(parsed_with.data[0].message, None);
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_without_periods_uses_fee_amount_or_paid_amount() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            810,
            DatabaseResource {
                id: Some(810),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 34119,
                    "VehicleNumber": "Ko Pra-09-009-GHA-9090",
                    "VehicleType": "5 pangree",
                    "SanghBranch": "Loadboard sthaniya, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Owner Test", "Phone": "9603265148" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Multiple selectedFees with explicit string and numeric amount and NO periods
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let raw_multi_json = serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-NO-PERIOD-1-{}", uniq),
            "esewaTransactionId": format!("ESEWA-NP-1-{}", uniq),
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-11-27T12:00:00+05:45",
            "vehicleId": "34119",
            "vehicleNumber": "Ko Pra-09-009-GHA-9090",
            "paidAmount": "2500.00",
            "currency": "NPR",
            "selectedFees": [
                {
                    "feeId": "FEE-01",
                    "feeTitle": "Sadahitkosh Sulka",
                    "fiscalYear": "2083/2084",
                    "billingPeriodType": "MONTH",
                    "amount": "2000.00"
                },
                {
                    "feeId": "FEE-02",
                    "feeTitle": "सदस्यता नविकरण शूल्क",
                    "fiscalYear": "2083/2084",
                    "billingPeriodType": "YEAR",
                    "amount": 500
                }
            ]
        });
        let req_multi: SubmitVehiclePaymentRequest =
            serde_json::from_value(raw_multi_json).unwrap();
        let resp_multi = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_multi),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_multi.status(), StatusCode::CREATED);
        let sse_multi = parse_sse_payment_events(
            &actix_web::body::to_bytes(resp_multi.into_body())
                .await
                .unwrap(),
        );
        assert_eq!(sse_multi.len(), 2);
        assert_eq!(sse_multi[0].0, "generating_receipt");
        assert!(sse_multi[0].1["data"].get("receiptUrl").is_none());
        assert_eq!(sse_multi[0].1["data"]["receiptStatus"], "GENERATING_RECEIPT");
        assert_eq!(sse_multi[1].0, "receipt_generated");
        let res_multi: ApiResponse<VehiclePaymentResult> =
            serde_json::from_value(sse_multi[1].1.clone()).unwrap();
        assert_eq!(res_multi.data.status, "SUCCESS");
        assert_eq!(res_multi.data.receipt_status.as_deref(), Some("GENERATED"));
        assert!(res_multi.data.receipt_url.as_deref().is_some_and(|u| u.starts_with("/files/")));
        let bill_id_1: i32 = res_multi
            .data
            .billing_id
            .as_deref()
            .unwrap()
            .strip_prefix("BILL-")
            .unwrap()
            .parse()
            .unwrap();

        // 2. Single selectedFee omitting BOTH periods and amount falls back to paidAmount
        let raw_single_json = serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-NO-PERIOD-2-{}", uniq),
            "esewaTransactionId": format!("ESEWA-NP-2-{}", uniq),
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-11-28T12:00:00+05:45",
            "vehicleId": "34119",
            "vehicleNumber": "Ko Pra-09-009-GHA-9090",
            "paidAmount": "750.00",
            "currency": "NPR",
            "selectedFees": [
                {
                    "feeId": "FEE-03",
                    "feeTitle": "Custom Fee",
                    "fiscalYear": "2083/2084"
                }
            ]
        });
        let req_single: SubmitVehiclePaymentRequest =
            serde_json::from_value(raw_single_json).unwrap();
        let resp_single = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_single),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_single.status(), StatusCode::CREATED);
        let sse_single = parse_sse_payment_events(
            &actix_web::body::to_bytes(resp_single.into_body())
                .await
                .unwrap(),
        );
        assert_eq!(sse_single.len(), 2);
        assert_eq!(sse_single[0].0, "generating_receipt");
        assert!(sse_single[0].1["data"].get("receiptUrl").is_none());
        let res_single: ApiResponse<VehiclePaymentResult> =
            serde_json::from_value(sse_single[1].1.clone()).unwrap();
        assert_eq!(res_single.data.status, "SUCCESS");
        assert_eq!(res_single.data.receipt_status.as_deref(), Some("GENERATED"));
        assert!(res_single.data.receipt_url.as_deref().is_some_and(|u| u.starts_with("/files/")));
        let bill_id_2: i32 = res_single
            .data
            .billing_id
            .as_deref()
            .unwrap()
            .strip_prefix("BILL-")
            .unwrap()
            .parse()
            .unwrap();

        let cache = s_data.cache.read().await;
        let bill_1 = cache.read(ResourceName::BillResource, bill_id_1).unwrap();
        let items_1 = bill_1.inner_content.as_ref().unwrap()["items"]
            .as_array()
            .unwrap();
        assert_eq!(items_1.len(), 2);
        assert_eq!(items_1[0]["amount"], 2000.0);
        assert_eq!(items_1[0]["ruleId"], "FEE-01");
        assert!(items_1[0].get("periodId").is_none());
        assert_eq!(items_1[1]["amount"], 500.0);
        assert_eq!(items_1[1]["ruleId"], "FEE-02");
        assert!(items_1[1].get("periodId").is_none());

        let bill_2 = cache.read(ResourceName::BillResource, bill_id_2).unwrap();
        let items_2 = bill_2.inner_content.as_ref().unwrap()["items"]
            .as_array()
            .unwrap();
        assert_eq!(items_2.len(), 1);
        assert_eq!(items_2[0]["amount"], 750.0);
        assert_eq!(items_2[0]["ruleId"], "FEE-03");
        assert!(items_2[0].get("periodId").is_none());
    }

    #[test]
    fn test_internal_helpers_rule_id_dates_vehicle_identity_and_totals() {
        // normalize_rule_id
        assert_eq!(normalize_rule_id("FEE-01"), "1");
        assert_eq!(normalize_rule_id(" fee-00023 "), "23");
        assert_eq!(normalize_rule_id("000"), "0");
        assert_eq!(normalize_rule_id("FEE-00"), "0");
        assert_eq!(normalize_rule_id("39"), "39");
        assert_eq!(normalize_rule_id(""), "");

        // extract_bill_vehicle_identity: integer and string IDs across nested & top-level fields
        assert_eq!(
            extract_bill_vehicle_identity(&serde_json::json!({
                "vehicle": { "id": 36017, "vehicleNumber": "lu-548-ga-6236" }
            })),
            ("36017".to_string(), "LU548GA6236".to_string())
        );
        assert_eq!(
            extract_bill_vehicle_identity(&serde_json::json!({
                "vehicle": { "VehicleId": "  VH-90 ", "VehicleNumber": "Ba 01 Pa 0090" }
            })),
            ("VH-90".to_string(), "BA01PA0090".to_string())
        );
        assert_eq!(
            extract_bill_vehicle_identity(&serde_json::json!({
                "vehicleId": 42,
                "VehicleNumber": "NA-02-KHA-4242"
            })),
            ("42".to_string(), "NA02KHA4242".to_string())
        );

        // extract_bill_dates: multiple keys deduplicated + paidAt fallback
        assert_eq!(
            extract_bill_dates(&serde_json::json!({
                "billingDate": "2026-11-16",
                "paymentVerifiedAt": "2026-11-16T14:30:00+05:45",
                "paymentDate": "2026-11-17 09:00:00",
                "paidAt": "2026-11-18T00:00:00Z"
            })),
            vec!["2026-11-16".to_string(), "2026-11-17".to_string()]
        );
        assert_eq!(
            extract_bill_dates(&serde_json::json!({ "paidAt": "2026-11-18T10:05:18Z" })),
            vec!["2026-11-18".to_string()]
        );
        assert!(extract_bill_dates(&serde_json::json!({})).is_empty());

        // extract_bill_total_cents: total / paidAmount string / subtotal / items sum
        assert_eq!(
            extract_bill_total_cents(&serde_json::json!({ "total": 904.5 })),
            Some(90450)
        );
        assert_eq!(
            extract_bill_total_cents(&serde_json::json!({ "paidAmount": "2000.25" })),
            Some(200025)
        );
        assert_eq!(
            extract_bill_total_cents(&serde_json::json!({ "subtotal": 800 })),
            Some(80000)
        );
        assert_eq!(
            extract_bill_total_cents(&serde_json::json!({
                "items": [{ "amount": 500.0 }, { "amount": "300.50" }]
            })),
            Some(80050)
        );
        assert_eq!(extract_bill_total_cents(&serde_json::json!({ "items": [] })), None);
    }

    #[test]
    fn test_items_and_bill_duplicate_detection_exhaustive_edge_cases() {
        // 1. Integer vs string vs padded feeHeadId ("3" == 3 == "003" == "FEE-03")
        assert!(items_represent_same_payment(
            &[serde_json::json!({ "feeHeadId": 3, "ruleId": 39, "amount": 800 })],
            &[serde_json::json!({ "feeHeadId": "03", "ruleId": 999, "amount": 904 })]
        ));
        assert!(items_represent_same_payment(
            &[serde_json::json!({ "fee_head_id": "FEE-03", "title": "A" })],
            &[serde_json::json!({ "feeHeadId": "3", "title": "B" })]
        ));

        // 2. Different feeHeadId does not fall back to matching ruleId or title
        assert!(!items_represent_same_payment(
            &[serde_json::json!({ "feeHeadId": "1", "ruleId": "39", "title": "Same" })],
            &[serde_json::json!({ "feeHeadId": "3", "ruleId": "39", "title": "Same" })]
        ));

        // 3. Title fallback & amount-only fallback when ids are absent
        assert!(items_represent_same_payment(
            &[serde_json::json!({ "title": "  Entry Fee  ", "amount": 500 })],
            &[serde_json::json!({ "feeTitle": "entry fee", "amount": 750 })]
        ));
        assert!(items_represent_same_payment(
            &[serde_json::json!({ "amount": 1200.0 })],
            &[serde_json::json!({ "amount": "1200.00" })]
        ));
        assert!(!items_represent_same_payment(
            &[serde_json::json!({ "amount": 1200.0 })],
            &[serde_json::json!({ "amount": 1300.0 })]
        ));

        // 4. Multi-item partial overlap blocks re-billing the overlapping fee head
        assert!(items_represent_same_payment(
            &[serde_json::json!({ "feeHeadId": "1", "periodId": "2083-07" })],
            &[
                serde_json::json!({ "feeHeadId": "2", "periodId": "2083-07" }),
                serde_json::json!({ "feeHeadId": "1", "periodId": "2083-07" })
            ]
        ));

        // 5. Explicit lodbodPaymentReferenceId / esewaTransactionId respects sanghBranch
        let ref_exist = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "Main Branch",
            "lodbodPaymentReferenceId": "LB-REF-X",
            "vehicle": { "id": "100", "vehicleNumber": "BA-01-PA-0100" },
            "total": 1000.0,
            "items": [{ "feeHeadId": "1", "amount": 1000.0 }]
        });
        let ref_same_branch = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "main branch",
            "lodbodPaymentReferenceId": "LB-REF-X",
            "vehicle": { "id": "100", "vehicleNumber": "BA-01-PA-0100" },
            "total": 1000.0,
            "items": [{ "feeHeadId": "9", "amount": 1000.0 }]
        });
        assert!(is_same_bill_date_vehicle_payment(&ref_same_branch, &ref_exist));

        let mut ref_diff_branch = ref_same_branch.clone();
        ref_diff_branch["sanghBranch"] = serde_json::json!("Other Branch");
        assert!(!is_same_bill_date_vehicle_payment(&ref_diff_branch, &ref_exist));

        // 6. Itemless fallback compares total, paymentMethod, periodStart/periodEnd/billingType
        let no_items_exist = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "Main Branch",
            "vehicle": { "id": "200", "vehicleNumber": "BA-02-PA-0200" },
            "total": 1500.0,
            "paymentMethod": "CASH",
            "periodStart": "2026-11-01",
            "billingType": "MEMBERSHIP"
        });
        let no_items_dup = serde_json::json!({
            "billingDate": "2026-11-16",
            "sanghBranch": "MAIN BRANCH",
            "vehicle": { "id": "200", "vehicleNumber": "BA-02-PA-0200" },
            "total": 1500.0,
            "paymentMethod": "cash",
            "periodStart": "2026-11-01",
            "billingType": "membership"
        });
        assert!(is_same_bill_date_vehicle_payment(&no_items_dup, &no_items_exist));

        let mut no_items_diff_pm = no_items_dup.clone();
        no_items_diff_pm["paymentMethod"] = serde_json::json!("eSewa");
        assert!(!is_same_bill_date_vehicle_payment(&no_items_diff_pm, &no_items_exist));

        let mut no_items_diff_type = no_items_dup;
        no_items_diff_type["billingType"] = serde_json::json!("FINE");
        assert!(!is_same_bill_date_vehicle_payment(&no_items_diff_type, &no_items_exist));
    }

    #[actix_web::test]
    async fn test_create_and_modify_bill_auto_branch_inheritance_and_error_paths() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            7100,
            DatabaseResource {
                id: Some(7100),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 71001,
                    "VehicleNumber": "BA-07-PA-7100",
                    "Owners": [{ "Name": "Auto Branch Owner", "SanghBranch": "Auto Branch One" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. create_bill omitting sanghBranch auto-inherits "Auto Branch One" from cached vehicle
        let omit_branch_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-17",
                "total": 500.0,
                "vehicle": { "id": "71001", "vehicleNumber": "BA-07-PA-7100" },
                "items": [{ "title": "Entry", "amount": 500.0, "feeHeadId": "29" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp1 = create_bill(
            web::Json(omit_branch_bill.clone()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::CREATED);
        let created1: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(resp1.into_body()).await.unwrap(),
        )
        .unwrap();
        let created_id = created1.id.unwrap();
        assert_eq!(
            created1.inner_content.as_ref().unwrap()["sanghBranch"],
            serde_json::json!("Auto Branch One")
        );

        // 2. Subsequent bill explicitly naming "auto branch one" with same fee head is blocked as duplicate
        let explicit_same_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-17",
                "sanghBranch": "auto branch one",
                "total": 565.0,
                "vehicle": { "id": "71001", "vehicleNumber": "BA-07-PA-7100" },
                "items": [{ "title": "Entry", "amount": 500.0, "feeHeadId": "29" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_dup = create_bill(
            web::Json(explicit_same_bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_dup.status(), StatusCode::CONFLICT);

        // 3. modify_bill with invalid sanghBranch fails with 400 BRANCH_UNAVAILABLE and does NOT amend original
        let invalid_mod_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-17",
                "sanghBranch": "Invalid Branch",
                "total": 600.0,
                "vehicle": { "id": "71001", "vehicleNumber": "BA-07-PA-7100" },
                "items": [{ "title": "Entry", "amount": 600.0, "feeHeadId": "29" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_mod_bad = modify_bill(
            web::Path::from(created_id),
            web::Json(invalid_mod_bill),
            actix_web::test::TestRequest::put().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_mod_bad.status(), StatusCode::BAD_REQUEST);
        let err_mod: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_mod_bad.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_mod.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_mod.error.message, "branch unavailable");

        // Confirm original cached bill was NOT marked AMENDED
        let unchanged = s_data
            .cache
            .read()
            .await
            .read(ResourceName::BillResource, created_id)
            .unwrap();
        assert_ne!(
            unchanged
                .inner_content
                .as_ref()
                .and_then(|v| v.get("status"))
                .and_then(Value::as_str),
            Some("AMENDED")
        );

        // 4. Uncached vehicle specifying sanghBranch returns 400 BRANCH_UNAVAILABLE
        let uncached_with_branch = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-17",
                "sanghBranch": "Some Branch",
                "total": 500.0,
                "vehicle": { "id": "UNSEEN-999", "vehicleNumber": "ZZ-01-PA-9999" },
                "items": [{ "title": "Entry", "amount": 500.0, "feeHeadId": "29" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_uncached = create_bill(
            web::Json(uncached_with_branch),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_uncached.status(), StatusCode::BAD_REQUEST);

        // 5. modify_bill & delete_bill on non-existent bill ID return 404 Not Found
        let resp_mod_404 = modify_bill(
            web::Path::from(999_999),
            web::Json(omit_branch_bill),
            actix_web::test::TestRequest::put().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_mod_404.status(), StatusCode::NOT_FOUND);

        let resp_del_404 = delete_bill(
            web::Path::from(999_999),
            actix_web::test::TestRequest::delete().to_http_request(),
            s_data,
        )
        .await;
        assert_eq!(resp_del_404.status(), StatusCode::NOT_FOUND);
    }

    #[actix_web::test]
    async fn test_delete_rollback_restores_duplicate_protection_and_invalid_rollback() {
        let s_data = create_mock_server_data().await;
        let uniq_date = "2026-12-01";
        let bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "billingDate": uniq_date,
                "total": 900.0,
                "vehicle": { "id": "VH-DEL-RB-991", "vehicleNumber": "BA-09-PA-9911" },
                "items": [{ "title": "Special Fee", "amount": 900.0, "feeHeadId": "15" }]
            })),
            external_content: None,
            sangh_branch: None,
        };

        let resp_create = create_bill(
            web::Json(bill.clone()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_create.status(), StatusCode::CREATED);
        let created: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_create.into_body()).await.unwrap(),
        )
        .unwrap();
        let bill_id = created.id.unwrap();

        let resp_del = delete_bill(
            web::Path::from(bill_id),
            actix_web::test::TestRequest::delete().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_del.status(), StatusCode::OK);

        // Locate the exact Delete log entry for our unique vehicle to isolate from parallel tests
        let delete_log_id = crate::log::get_logs_for_bill(bill_id)
            .into_iter()
            .rev()
            .find(|l| {
                l.action == crate::log::ActionType::Delete
                    && !l.is_rolled_back
                    && l.previous_state
                        .as_ref()
                        .and_then(|s| s.pointer("/vehicle/id"))
                        .and_then(Value::as_str)
                        == Some("VH-DEL-RB-991")
            })
            .expect("expected delete log entry")
            .id;

        // Rollback the Delete action -> restores bill status to ACTIVE
        let resp_rb = rollback_bill(
            web::Path::from(delete_log_id.clone()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_rb.status(), StatusCode::OK);

        // Attempting to re-create the restored active bill is now blocked with 409 DUPLICATE_BILL
        let resp_dup_after_restore = create_bill(
            web::Json(bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_dup_after_restore.status(), StatusCode::CONFLICT);

        // Rolling back an already-rolled-back log ID or unknown ID returns 400 Bad Request
        let resp_rb_twice = rollback_bill(
            web::Path::from(delete_log_id),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_rb_twice.status(), StatusCode::BAD_REQUEST);

        let resp_rb_unknown = rollback_bill(
            web::Path::from("NON-EXISTENT-LOG-ID".to_string()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data,
        )
        .await;
        assert_eq!(resp_rb_unknown.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_idempotency_conflict_and_branch_edge_cases() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let custom_idemp_key = format!("custom-idemp-key-{}", uniq);

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            7200,
            DatabaseResource {
                id: Some(7200),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "VH-IDEMP-7200",
                    "VehicleNumber": "BA-08-PA-7200",
                    "VehicleType": "Truck",
                    "Owners": [{ "Name": "Sita Gurung", "SanghBranch": "Butwal Branch" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let req_payload = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-IDEMP-EP-{}", uniq),
            transaction_id: format!("ESEWA-IDEMP-{}", uniq),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-11-17T10:00:00+05:45".to_string(),
            vehicle_id: "VH-IDEMP-7200".to_string(),
            vehicle_number: "BA-08-PA-7200".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: None, // auto-inherits "Butwal Branch" from cached vehicle
            payment_method: None,
        };

        // 1. First call succeeds with 201 Created
        let resp1 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .insert_header(("Idempotency-Key", custom_idemp_key.as_str()))
                .to_http_request(),
            web::Json(req_payload.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::CREATED);

        // 2. Identical replay with same Idempotency-Key -> 409 DUPLICATE_BILL
        let resp_replay = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .insert_header(("Idempotency-Key", custom_idemp_key.as_str()))
                .to_http_request(),
            web::Json(req_payload.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_replay.status(), StatusCode::CONFLICT);
        let err_replay: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_replay.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_replay.error.code, "DUPLICATE_BILL");

        // 3. Reusing same Idempotency-Key with a conflicting payload -> 409 IDEMPOTENCY_CONFLICT
        let mut conflicting_payload = req_payload.clone();
        conflicting_payload.paid_amount = "2500.00".to_string();
        let resp_conflict = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .insert_header(("Idempotency-Key", custom_idemp_key.as_str()))
                .to_http_request(),
            web::Json(conflicting_payload),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_conflict.status(), StatusCode::CONFLICT);
        let err_conflict: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_conflict.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_conflict.error.code, "IDEMPOTENCY_CONFLICT");

        // 4. Unknown vehicle WITH explicit sangh_branch -> 400 BRANCH_UNAVAILABLE (not reconciliation)
        let unknown_with_branch = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-UNK-BR-{}", uniq),
            transaction_id: "ESEWA-UNK-BR".to_string(),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-11-17T10:00:00Z".to_string(),
            vehicle_id: "VH-MISSING-BRANCH".to_string(),
            vehicle_number: "ZZ-99-PA-9999".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: req_payload.selected_fees,
            sangh_branch: Some("NonExistent Branch".to_string()),
            payment_method: None,
        };
        let resp_unk_br = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(unknown_with_branch),
            s_data,
        )
        .await;
        assert_eq!(resp_unk_br.status(), StatusCode::BAD_REQUEST);
        let err_unk_br: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_unk_br.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_unk_br.error.code, "BRANCH_UNAVAILABLE");
        assert_eq!(err_unk_br.error.message, "branch unavailable");
    }

    #[actix_web::test]
    async fn test_get_payment_receipt_status_partially_reconciled_single_ref_and_unauthorized() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let partial_ref = format!("LB-SINGLE-PARTIAL-{}", uniq);

        // Unauthorized when Authorization header is missing
        let unauth_resp = get_payment_receipt_status(
            actix_web::test::TestRequest::get().to_http_request(),
            web::Path::from("all".to_string()),
            s_data.clone(),
        )
        .await;
        assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

        // Seed 1 cached bill + 1 reconciliation record under the SAME reference ID
        s_data.cache.write().await.write(
            ResourceName::BillResource,
            9201,
            DatabaseResource {
                id: Some(9201),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "lodbodPaymentReferenceId": partial_ref,
                    "esewaTransactionId": "ESEWA-SINGLE-PARTIAL",
                    "receiptNumber": "ONL-9201",
                    "vehicle": { "id": "VH-SP-1" }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        get_reconciliation_store()
            .write()
            .unwrap()
            .entry(partial_ref.clone())
            .or_default()
            .push(VehiclePaymentResult {
                lodbod_payment_reference_id: partial_ref.clone(),
                transaction_id: "ESEWA-SINGLE-PARTIAL".to_string(),
                vehicle_id: "VH-SP-2".to_string(),
                status: "RECONCILIATION_REQUIRED".to_string(),
                billing_id: None,
                receipt_number: None,
                receipt_status: Some("NOT_CREATED".to_string()),
                receipt_url: None,
                processed_at: None,
                reason_code: Some("VEHICLE_NOT_FOUND".to_string()),
                message: Some("Vehicle not found".to_string()),
                duplicate: false,
            });

        // Specific reference lookup returns single PARTIALLY_RECONCILED object
        let resp_single = get_payment_receipt_status(
            actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Path::from(partial_ref.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_single.status(), StatusCode::OK);
        let parsed_single: ApiResponse<PaymentStatusResponseData> = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_single.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(parsed_single.data.overall_status, "PARTIALLY_RECONCILED");
        assert_eq!(parsed_single.data.vehicles.len(), 2);

        // Whitespace-padded "  all  " returns list including `partial_ref`
        let resp_all = get_payment_receipt_status(
            actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Path::from("  all  ".to_string()),
            s_data,
        )
        .await;
        assert_eq!(resp_all.status(), StatusCode::OK);
        let parsed_all: ApiResponse<Vec<PaymentStatusResponseData>> = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_all.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(parsed_all
            .data
            .iter()
            .any(|d| d.lodbod_payment_reference_id == partial_ref
                && d.overall_status == "PARTIALLY_RECONCILED"));
    }

    #[actix_web::test]
    async fn test_send_payment_update_to_lodbod_webhook_success_and_error() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn spawn_mock_webhook(
            status_line: &'static str,
        ) -> (String, tokio::sync::oneshot::Receiver<String>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                    let _ = tx.send(raw);
                    let response = format!(
                        "{}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
                        status_line
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.flush().await;
                }
            });
            (
                format!(
                    "http://{}/_webhooks/lodbod/billing/payment-updates",
                    addr
                ),
                rx,
            )
        }

        let payload = LodbodPaymentUpdatePayload {
            event_id: "EVT-WEBHOOK-1".to_string(),
            event_type: "BILLING_PAYMENT_RECORDED".to_string(),
            occurred_at: "2026-11-17T10:00:00+05:45".to_string(),
            sthaniya_branch: "Loadboard sthaniya".to_string(),
            vehicle_id: "36017".to_string(),
            vehicle_number: "LU-548-GA-6236".to_string(),
            billing_id: "BILL-100".to_string(),
            fee_id: "FEE-01".to_string(),
            fee_title: "Sadahitkosh Sulka".to_string(),
            fiscal_year: "2083/2084".to_string(),
            billing_period: "2083-08".to_string(),
            amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            payment_status: "PAID".to_string(),
            payment_method: "eSewa".to_string(),
            payment_date: "2026-11-17".to_string(),
            receipt_number: "ONL-000100".to_string(),
            receipt_url: None,
            due_date: Some("2026-11-30".to_string()),
            lodbod_payment_reference_id: Some("LB-WH-1".to_string()),
            transaction_id: Some("ESEWA-WH-1".to_string()),
            items: Vec::new(),
        };

        let (ok_url, ok_rx) = spawn_mock_webhook("HTTP/1.1 200 OK").await;
        assert!(narayani_integrations::send_payment_update_to_lodbod_with_token(
            &payload,
            &ok_url,
            Some(narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN),
        )
        .await
        .is_ok());
        let raw_ok = ok_rx.await.unwrap();
        assert!(raw_ok.starts_with("POST /_webhooks/lodbod/billing/payment-updates "));
        assert!(raw_ok
            .to_ascii_lowercase()
            .contains("content-type: application/json"));
        assert!(raw_ok.contains(&format!(
            "Bearer {}",
            narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
        )));
        assert!(raw_ok.contains("\"sthaniyaBranch\":\"Loadboard sthaniya\""));

        let (err_url, _err_rx) = spawn_mock_webhook("HTTP/1.1 500 Internal Server Error").await;
        assert!(send_payment_update_to_lodbod(&payload, &err_url)
            .await
            .is_err());
    }

    #[actix_web::test]
    async fn test_setting_resource_enforcement_in_create_modify_delete_bill_and_tqms_branch() {
        let s_data = create_mock_server_data().await;
        let current_fy = crate::settings::format_bs_fiscal_year_short(
            crate::settings::current_bs_fiscal_year_start_year(),
        );

        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::SettingResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "schemaVersion": 1,
                        "billing": {
                            "vat": {
                                "rate": 13,
                                "enabled": true,
                                "billingEntityIds": ["1"]
                            },
                            "linkedFeeRules": {
                                "enabled": true,
                                "rules": [{
                                    "id": "rule-linked-1",
                                    "active": true,
                                    "fiscalYear": current_fy,
                                    "linkedFeeHeadId": "21",
                                    "sourceFeeHeadId": "3",
                                    "oncePerFiscalYear": true
                                }]
                            }
                        },
                        "receipts": {
                            "cancellation": {
                                "hours": 24,
                                "enabled": true
                            }
                        },
                        "fiscalYear": {
                            "selector": { "yearsBack": 4, "yearsForward": 1, "archivedYears": [] },
                            "billingAccess": {
                                "nextYear": null,
                                "previousYear": {
                                    "status": "CLOSED",
                                    "updatedBy": "System Administrator",
                                    "fiscalYear": "2081/82"
                                }
                            }
                        },
                        "integrations": {
                            "tqms": {
                                "SanghBranch": "Custom Settings Branch"
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                10,
                DatabaseResource {
                    id: Some(10),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": "7701",
                        "VehicleNumber": "BA-01-PA-7701",
                        "SanghBranch": "Custom Settings Branch",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Test Owner", "Phone": "9841000000" }]
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::BillResource,
                990,
                DatabaseResource {
                    id: Some(990),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "vehicle": { "id": "7701", "vehicleNumber": "BA-01-PA-7701" },
                        "paidAt": (Utc::now() - chrono::Duration::hours(30)).to_rfc3339(),
                        "status": "PAID",
                        "items": [{ "feeHeadId": "99", "amount": 100 }]
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        // 1. get_vehicle_billing_details enforces SettingResource integrations.tqms.SanghBranch ("Custom Settings Branch")
        let req_bad_branch = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_bad_branch = get_vehicle_billing_details(
            req_bad_branch,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "7701".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "BA-01-PA-7701".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_bad_branch.status(), StatusCode::BAD_REQUEST);

        let req_ok_branch = actix_web::test::TestRequest::post()
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .to_http_request();
        let resp_ok_branch = get_vehicle_billing_details(
            req_ok_branch,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "7701".to_string(),
                    sthaniya_branch: "Custom Settings Branch".to_string(),
                    vehicle_number: "BA-01-PA-7701".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ok_branch.status(), StatusCode::OK);

        // 2. create_bill blocked for CLOSED previousYear "2081/82" -> 403 Forbidden
        let closed_bill = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "billingDate": "2024-08-01",
                "fiscalYear": "2081/82",
                "paymentMethod": "CASH",
                "vehicle": { "id": "7701", "vehicleNumber": "BA-01-PA-7701" },
                "items": [{ "feeHeadId": "99", "amount": 500, "billingEntityId": "1" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_closed = create_bill(
            web::Json(closed_bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_closed.status(), StatusCode::FORBIDDEN);

        // 3. create_bill blocked when linkedFeeRules missing linkedFeeHeadId "21" -> 400 Bad Request
        let today_str = Utc::now().format("%Y-%m-%d").to_string();
        let tomorrow_str = (Utc::now() + chrono::Duration::days(1))
            .format("%Y-%m-%d")
            .to_string();
        let missing_linked_bill = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "billingDate": today_str,
                "fiscalYear": current_fy,
                "paymentMethod": "CASH",
                "vehicle": { "id": "7701", "vehicleNumber": "BA-01-PA-7701" },
                "items": [{ "feeHeadId": "3", "amount": 1000, "billingEntityId": "1" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_missing_linked = create_bill(
            web::Json(missing_linked_bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_missing_linked.status(), StatusCode::BAD_REQUEST);

        // 4. create_bill with source "3" + linked "21" succeeds and auto-calculates 13% VAT on taxable items
        let valid_linked_bill = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "billingDate": today_str,
                "fiscalYear": current_fy,
                "paymentMethod": "CASH",
                "vehicle": { "id": "7701", "vehicleNumber": "BA-01-PA-7701" },
                "items": [
                    { "feeHeadId": "3", "amount": 1000.0, "billingEntityId": "1" },
                    { "feeHeadId": "21", "amount": 200.0, "billingEntityId": "2" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_valid = create_bill(
            web::Json(valid_linked_bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_valid.status(), StatusCode::CREATED);
        let created_bytes = actix_web::body::to_bytes(resp_valid.into_body()).await.unwrap();
        let created_bill: DatabaseResource = serde_json::from_slice(&created_bytes).unwrap();
        let created_id = created_bill.id.unwrap();
        let created_inner = created_bill.inner_content.as_ref().unwrap();
        assert_eq!(created_inner["subtotal"], 1200.0);
        assert_eq!(created_inner["vatRatePct"], 13.0);
        assert_eq!(created_inner["vatAmount"], 130.0);
        assert_eq!(created_inner["total"], 1330.0);

        // 5. Repeat linked fee "21" in same FY blocked by oncePerFiscalYear -> 409 Conflict
        let repeat_linked_bill = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "billingDate": tomorrow_str,
                "fiscalYear": current_fy,
                "paymentMethod": "CARD",
                "vehicle": { "id": "7701", "vehicleNumber": "BA-01-PA-7701" },
                "items": [
                    { "feeHeadId": "3", "amount": 500.0, "billingEntityId": "1" },
                    { "feeHeadId": "21", "amount": 200.0, "billingEntityId": "2" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let resp_repeat = create_bill(
            web::Json(repeat_linked_bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_repeat.status(), StatusCode::CONFLICT);

        // 6. delete_bill: bill 990 (30h old) blocked by 24h cancellation window -> 403; recent created_id allowed -> 200
        let del_old = delete_bill(
            web::Path::from(990),
            actix_web::test::TestRequest::delete().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(del_old.status(), StatusCode::FORBIDDEN);

        let del_recent = delete_bill(
            web::Path::from(created_id),
            actix_web::test::TestRequest::delete().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(del_recent.status(), StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_bill_create_modify_and_delete_emit_billing_audit_trail_entries() {
        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(71),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "id": "8801",
                    "vehicleNumber": "BA-01-PA-8801",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        let actor_email = format!("bill-audit-{}@test.com", crate::audit::generate_audit_id());
        let make_req = || {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: actor_email.clone(),
                exp: 9999999999,
                iat: 1000000000,
                role: crate::roles::Roles::Admin,
                user_id: Some(77),
                jti: None,
                role_name: None,
                tenant_id: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
                allowed_routes: None,
                branch_id: None,
            });
            req
        };
        let make_super_req = || {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: actor_email.clone(),
                exp: 9999999999,
                iat: 1000000000,
                role: crate::roles::Roles::SuperAdmin,
                user_id: Some(99),
                jti: None,
                role_name: Some("SuperAdmin".to_string()),
                tenant_id: None,
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        let bill_1 = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-24T10:00:00Z",
                "fiscalYear": "2083/84",
                "paymentMethod": "CASH",
                "total": 1000.0,
                "status": "PAID",
                "vehicle": { "id": "8801", "vehicleNumber": "BA-01-PA-8801" },
            })),
            external_content: None,
            sangh_branch: None,
        };
        let c_resp = create_bill(web::Json(bill_1), make_req(), s_data.clone()).await;
        assert_eq!(c_resp.status(), StatusCode::CREATED);
        let c_bytes = actix_web::body::to_bytes(c_resp.into_body()).await.unwrap();
        let created_bill: DatabaseResource = serde_json::from_slice(&c_bytes).unwrap();
        let bill_id = created_bill.id.unwrap();

        let modified_payload = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: Some(serde_json::json!({
                "billingDate": "2026-11-24T10:00:00Z",
                "fiscalYear": "2083/84",
                "paymentMethod": "CARD",
                "total": 1200.0,
                "status": "PAID",
                "vehicle": { "id": "8801", "vehicleNumber": "BA-01-PA-8801" },
            })),
            external_content: None,
            sangh_branch: None,
        };
        let m_resp = modify_bill(
            web::Path::from(bill_id),
            web::Json(modified_payload),
            make_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(m_resp.status(), StatusCode::OK);
        let m_bytes = actix_web::body::to_bytes(m_resp.into_body()).await.unwrap();
        let modified_bill: DatabaseResource = serde_json::from_slice(&m_bytes).unwrap();
        let new_bill_id = modified_bill.id.unwrap();

        // Tenant Admin cannot delete bills (403); SuperAdmin deletes bill -> 200
        let denied_del = delete_bill(web::Path::from(new_bill_id), make_req(), s_data.clone()).await;
        assert_eq!(denied_del.status(), StatusCode::FORBIDDEN);

        let d_resp = delete_bill(web::Path::from(new_bill_id), make_super_req(), s_data).await;
        assert_eq!(d_resp.status(), StatusCode::OK);

        crate::audit::flush_audit_trail().await;

        let page = crate::audit::global_audit_logger()
            .query(&crate::audit::AuditTrailQuery {
                actor: Some(actor_email),
                category: Some("BILLING".to_string()),
                ..Default::default()
            })
            .unwrap();

        assert!(page.items.iter().any(|e| {
            e.action == crate::audit::AuditAction::Create
                && e.resource_id.as_deref() == Some(bill_id.to_string().as_str())
        }));

        let mod_entry = page
            .items
            .iter()
            .find(|e| {
                e.action == crate::audit::AuditAction::Modify
                    && e.resource_id.as_deref() == Some(bill_id.to_string().as_str())
            })
            .expect("Modify audit entry");
        assert!(mod_entry.changes.iter().any(|c| {
            c.path == "total"
                && c.old_value == Some(serde_json::json!(1000.0))
                && c.new_value == Some(serde_json::json!(1200.0))
        }));
        assert_eq!(
            mod_entry.metadata.as_ref().and_then(|m| m.get("newBillId")),
            Some(&serde_json::json!(new_bill_id))
        );

        let del_entry = page
            .items
            .iter()
            .find(|e| {
                e.action == crate::audit::AuditAction::Delete
                    && e.resource_id.as_deref() == Some(new_bill_id.to_string().as_str())
            })
            .expect("Delete audit entry");
        assert!(del_entry.changes.iter().any(|c| {
            c.path == "status"
                && c.old_value == Some(serde_json::json!("PAID"))
                && c.new_value == Some(serde_json::json!("DELETED"))
        }));
    }

    #[actix_web::test]
    async fn test_v1_role_permission_policies_enforce_billing_domain_actions_and_audit_required() {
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
                id: Some(81),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "id": "9901",
                    "vehicleNumber": "BA-01-PA-9901",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let (s_data, _) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        crate::permissions::create_role_policy_in_db(
            &s_data,
            crate::permissions::default_admin_policy("loadboard-sthaniya", Some(1)),
            None,
        )
        .await
        .unwrap();
        crate::permissions::create_role_policy_in_db(
            &s_data,
            crate::permissions::default_cashier_policy("loadboard-sthaniya", vec![1], Some(1)),
            None,
        )
        .await
        .unwrap();

        let cashier_email = format!("cashier-bill-{}@test.com", crate::audit::generate_audit_id());
        let admin_email = format!("admin-bill-{}@test.com", crate::audit::generate_audit_id());
        let mk_req = |email: &str, role: crate::roles::Roles, role_name: &str| {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: email.to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role,
                user_id: Some(11),
                jti: None,
                role_name: Some(role_name.to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: None,
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        // Cashier can create a bill in branchId 1
        let c_resp = create_bill(
            web::Json(DatabaseResource {
                id: None,
                resource_name: None,
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-11-24T10:00:00Z",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "CASH",
                    "branchId": 1,
                    "total": 1000.0,
                    "status": "PAID",
                    "vehicle": { "id": "9901", "vehicleNumber": "BA-01-PA-9901" }
                })),
                external_content: None,
                sangh_branch: None,
            }),
            mk_req(&cashier_email, crate::roles::Roles::User, "Cashier"),
            s_data.clone(),
        )
        .await;
        assert_eq!(c_resp.status(), StatusCode::CREATED);
        let created: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(c_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let bill_id = created.id.unwrap();

        // Cashier is denied CANCEL on delete_bill -> 403 + ACCESS_DENIED audit entry
        let denied_cancel = delete_bill(
            web::Path::from(bill_id),
            mk_req(&cashier_email, crate::roles::Roles::User, "Cashier"),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_cancel.status(), StatusCode::FORBIDDEN);

        // Tenant Admin is denied DELETE on delete_bill -> 403; SuperAdmin succeeds -> 200
        let denied_admin = delete_bill(
            web::Path::from(bill_id),
            mk_req(&admin_email, crate::roles::Roles::Admin, "Admin"),
            s_data.clone(),
        )
        .await;
        assert_eq!(denied_admin.status(), StatusCode::FORBIDDEN);

        let ok_super = delete_bill(
            web::Path::from(bill_id),
            mk_req(&admin_email, crate::roles::Roles::SuperAdmin, "SuperAdmin"),
            s_data,
        )
        .await;
        assert_eq!(ok_super.status(), StatusCode::OK);

        crate::audit::flush_audit_trail().await;
        let admin_logs = crate::audit::global_audit_logger()
            .query(&crate::audit::AuditTrailQuery {
                actor: Some(admin_email),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            admin_logs.items[0]
                .metadata
                .as_ref()
                .and_then(|m| m.get("auditRequired")),
            Some(&serde_json::json!(true))
        );
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_sse_sample_payload_generates_receipt_url_and_removes_paid_period() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "fiscalYear": { "activeFiscalYears": ["2083/84"] }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            34119,
            DatabaseResource {
                id: Some(34119),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 34119,
                    "VehicleNumber": "Ko Pra-09-009-GHA-9090",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Lumbini Owner", "Phone": "9800000010" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Before payment: all 12 payable periods for selected year 2083/84 (incl. 2083-07) are shown
        let before_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "34119".to_string(),
                    sthaniya_branch: "Lumbini Truck Yatayat Byawasayi Sangh".to_string(),
                    vehicle_number: "Ko Pra-09-009-GHA-9090".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(before_resp.status(), StatusCode::OK);
        let before_parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(before_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(before_parsed.data[0].fees[0].periods.len(), 12);
        assert!(before_parsed.data[0].fees[0]
            .periods
            .iter()
            .any(|p| p.period_id == "2083-07" && p.payable));

        // 2. Submit sample payment (uses sthaniyaBranch in request JSON -> SSE publisher)
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let sample_ref = format!("LB-PAY-1100-{uniq}");
        let sample_json = serde_json::json!({
            "lodbodPaymentReferenceId": sample_ref,
            "esewaTransactionId": "ESEWA-11021",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:30:00+05:45",
            "vehicleId": "34119",
            "sthaniyaBranch": "Lumbini Truck Yatayat Byawasayi Sangh",
            "vehicleNumber": "Ko Pra-09-009-GHA-9090",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [
                {
                    "feeId": "FEE-01",
                    "feeTitle": "Sadahitkosh Sulka",
                    "fiscalYear": "2083/84",
                    "billingPeriodType": "MONTH",
                    "periods": [
                        {
                            "periodId": "2083-07",
                            "amount": "2000.00"
                        }
                    ]
                }
            ]
        });
        let req_pay: SubmitVehiclePaymentRequest = serde_json::from_value(sample_json).unwrap();
        let pay_resp = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts?forced=true")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_pay),
            s_data.clone(),
        )
        .await;
        assert_eq!(pay_resp.status(), StatusCode::CREATED);
        assert_eq!(
            pay_resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream; charset=utf-8")
        );

        let sse_events = parse_sse_payment_events(
            &actix_web::body::to_bytes(pay_resp.into_body()).await.unwrap(),
        );
        assert_eq!(sse_events.len(), 2);

        // Event 1: GENERATING_RECEIPT without receiptUrl
        assert_eq!(sse_events[0].0, "generating_receipt");
        assert_eq!(sse_events[0].1["data"]["receiptStatus"], "GENERATING_RECEIPT");
        assert!(sse_events[0].1["data"].get("receiptUrl").is_none());

        // Event 2: GENERATED with receiptUrl
        assert_eq!(sse_events[1].0, "receipt_generated");
        assert_eq!(sse_events[1].1["data"]["receiptStatus"], "GENERATED");
        let generated_url = sse_events[1].1["data"]["receiptUrl"]
            .as_str()
            .expect("receiptUrl set in GENERATED event");
        assert!(generated_url.starts_with("/files/"));
        let stored_name = generated_url.trim_start_matches("/files/");
        let stored_path = std::env::temp_dir()
            .join("narayani_test_pdf_uploads")
            .join(stored_name);
        let pdf_bytes = std::fs::read(&stored_path).expect("rendered receipt PDF written to disk");
        assert!(pdf_bytes.starts_with(b"%PDF-1.4\n"));
        assert!(pdf_bytes.len() > 250_000);
        let pdf_text = String::from_utf8_lossy(&pdf_bytes);
        assert!(pdf_text.contains("/FONTASYHIMALITTNORMAL"));
        assert!(pdf_text.contains("/Width 1120 /Height 1100"));

        // Verify GET status endpoint also exposes receiptStatus and receiptUrl
        let status_resp = get_payment_receipt_status(
            actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Path::from(sample_ref),
            s_data.clone(),
        )
        .await;
        assert_eq!(status_resp.status(), StatusCode::OK);
        let status_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(status_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(status_json["data"]["vehicles"][0]["receiptStatus"], "GENERATED");
        assert_eq!(status_json["data"]["vehicles"][0]["receiptUrl"], generated_url);

        // 3. After payment: period 2083-07 is omitted from unpaid periods (recorded in paymentHistory); remaining periods stay UNPAID (payable=true)
        let after_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "34119".to_string(),
                    sthaniya_branch: "Lumbini Truck Yatayat Byawasayi Sangh".to_string(),
                    vehicle_number: "Ko Pra-09-009-GHA-9090".to_string(),
                }],
            }),
            s_data,
        )
        .await;
        assert_eq!(after_resp.status(), StatusCode::OK);
        let after_parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(after_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(after_parsed.data[0].fees[0].periods.len(), 11);
        assert!(!after_parsed.data[0].fees[0]
            .periods
            .iter()
            .any(|p| p.period_id == "2083-07"));
        assert!(after_parsed.data[0].fees[0]
            .periods
            .iter()
            .all(|p| p.status == "UNPAID" && p.payable && p.receipt_number.is_none()));
        assert!(after_parsed.data[0]
            .payment_history
            .iter()
            .any(|h| h.fee_id == "FEE-01" && h.billing_period == "2083-07" && h.payment_status == "PAID"));

        let unpaid_08 = after_parsed.data[0].fees[0]
            .periods
            .iter()
            .find(|p| p.period_id == "2083-08")
            .expect("unpaid period 2083-08 present");
        assert_eq!(unpaid_08.status, "UNPAID");
        assert!(unpaid_08.payable);
        assert!(unpaid_08.receipt_number.is_none());
    }

    #[actix_web::test]
    async fn test_billing_details_uses_selected_year_in_settings_and_allows_repeated_bills_for_unique_sangh_branch() {
        let s_data = create_mock_server_data().await;

        s_data.cache.write().await.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "fiscalYear": { "activeFiscalYears": ["2082/2083"] }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            34120,
            DatabaseResource {
                id: Some(34120),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 34120,
                    "VehicleNumber": "NA-02-KHA-4455",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya, Lumbini Truck Yatayat Byawasayi Sangh",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Multi Branch Owner", "Phone": "9800000020" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Billing details uses selected year 2082/2083 from SettingResource
        let details_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "34120".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "NA-02-KHA-4455".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(details_resp.status(), StatusCode::OK);
        let details_parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(details_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(details_parsed.data[0].fees[0].fiscal_year, "2082/2083");
        assert_eq!(details_parsed.data[0].fees[0].periods.len(), 12);
        assert_eq!(details_parsed.data[0].fees[0].periods[0].period_id, "2082-04");
        assert_eq!(details_parsed.data[0].fees[0].periods[11].period_id, "2083-03");
        assert_eq!(details_parsed.data[0].fees[1].periods[0].period_id, "2082/2083");

        // 2. Submit payment for 2082-07 on "Loadboard sthaniya" -> 201 Created
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let mut req_branch_1 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-BR1-{uniq}"),
            transaction_id: format!("ESEWA-BR1-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2025-10-28T11:30:00+05:45".to_string(),
            vehicle_id: "34120".to_string(),
            vehicle_number: "NA-02-KHA-4455".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2082/2083".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2082-07".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: None,
        };
        let resp_1 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts?forced=true")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_branch_1.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_1.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(resp_1.into_body()).await.unwrap();

        // Loadboard sthaniya omits paid 2082-07 from unpaid periods (recorded in paymentHistory), while Lumbini Truck still shows 2082-07 as UNPAID (payable=true)
        let split_details_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![
                    LodbodVehicleQuery {
                        vehicle_id: "34120".to_string(),
                        sthaniya_branch: "Loadboard sthaniya".to_string(),
                        vehicle_number: "NA-02-KHA-4455".to_string(),
                    },
                    LodbodVehicleQuery {
                        vehicle_id: "34120".to_string(),
                        sthaniya_branch: "Lumbini Truck Yatayat Byawasayi Sangh".to_string(),
                        vehicle_number: "NA-02-KHA-4455".to_string(),
                    },
                ],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(split_details_resp.status(), StatusCode::OK);
        let split_parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(split_details_resp.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(split_parsed.data[0].fees[0].periods.len(), 11);
        assert!(!split_parsed.data[0].fees[0]
            .periods
            .iter()
            .any(|p| p.period_id == "2082-07"));
        assert!(split_parsed.data[0]
            .payment_history
            .iter()
            .any(|h| h.fee_id == "FEE-01" && h.billing_period == "2082-07" && h.payment_status == "PAID"));

        assert_eq!(split_parsed.data[1].fees[0].periods.len(), 12);
        let br1_07 = split_parsed.data[1].fees[0]
            .periods
            .iter()
            .find(|p| p.period_id == "2082-07")
            .unwrap();
        assert_eq!(br1_07.status, "UNPAID");
        assert!(br1_07.payable);

        // 3. Repeated bill for the SAME vehicle, SAME duration (2082-07), and SAME fee head (FEE-01)
        // succeeds when billed to a unique sanghBranch ("Lumbini Truck Yatayat Byawasayi Sangh")
        req_branch_1.lodbod_payment_reference_id = format!("LB-BR2-{uniq}");
        req_branch_1.transaction_id = format!("ESEWA-BR2-{uniq}");
        req_branch_1.sangh_branch = Some("Lumbini Truck Yatayat Byawasayi Sangh".to_string());
        let resp_2 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts?forced=true")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_branch_1.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_2.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(resp_2.into_body()).await.unwrap();

        // 4. Duplicate attempt on the SAME branch returns 409 DUPLICATE_BILL
        req_branch_1.lodbod_payment_reference_id = format!("LB-BR2-DUP-{uniq}");
        req_branch_1.transaction_id = format!("ESEWA-BR2-DUP-{uniq}");
        let resp_dup = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_branch_1),
            s_data,
        )
        .await;
        assert_eq!(resp_dup.status(), StatusCode::CONFLICT);
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_uses_esewa_branch_from_branch_resource_and_fallback() {
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);

        // Case 1: BranchResource contains Main Branch (1), Loadboard sthaniya Esewa (5), and Other Sangh Esewa (12)
        let s_data_with_branches = create_mock_server_data().await;
        {
            let mut cache = s_data_with_branches.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 9101,
                        "VehicleNumber": "NA-9-KHA-9101",
                        "VehicleType": "5 pangree",
                        "Owners": [{ "Name": "Esewa Branch Owner", "SanghBranch": "Loadboard sthaniya" }],
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "code": "MAIN",
                        "name": "Main Branch",
                        "phone": "057-522338",
                        "status": "ACTIVE",
                        "address": "Hetauda-4,Parijatpath",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                5,
                DatabaseResource {
                    id: Some(5),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "code": "8",
                        "name": "Esewa",
                        "phone": "9808572753",
                        "status": "ACTIVE",
                        "address": "kathmandu-6",
                        "sanghBranch": "Loadboard sthaniya",
                        "contactPerson": "DevTestDeveloper",
                        "billingEntityIds": [1],
                        "allowManualReceiptAmountOverride": true
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                12,
                DatabaseResource {
                    id: Some(12),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "code": "99",
                        "name": "Esewa",
                        "phone": "9800000000",
                        "status": "ACTIVE",
                        "address": "other-city",
                        "sanghBranch": "Other Sangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Other Sangh".to_string()),
                },
            );
        }

        let pay_req_1 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-ESEWA-1-{uniq}"),
            transaction_id: format!("ESEWA-1-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-12-01T11:30:00+05:45".to_string(),
            vehicle_id: "9101".to_string(),
            vehicle_number: "NA-9-KHA-9101".to_string(),
            paid_amount: "500.00".to_string(),
            currency: "NPR".to_string(),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: None,
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Entry".to_string(),
                fiscal_year: "2082/2083".to_string(),
                billing_period_type: "ONE_TIME".to_string(),
                amount: Some("500.00".to_string()),
                periods: vec![],
            }],
        };

        let resp_1 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(pay_req_1),
            s_data_with_branches.clone(),
        )
        .await;
        assert_eq!(resp_1.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(resp_1.into_body()).await.unwrap();

        {
            let cache = s_data_with_branches.cache.read().await;
            let bill = cache
                .cache
                .get(&ResourceName::BillResource)
                .expect("BillResource cache")
                .values()
                .find(|b| {
                    b.inner_content
                        .as_ref()
                        .and_then(|c| c.get("lodbodPaymentReferenceId"))
                        .and_then(Value::as_str)
                        == Some(&format!("LB-ESEWA-1-{uniq}"))
                })
                .expect("created LODBOD bill");
            let branch = &bill.inner_content.as_ref().unwrap()["branch"];
            assert_eq!(branch["id"], "5");
            assert_eq!(branch["name"], "Esewa");
            assert_eq!(branch["BranchCode"], "8");
            assert_eq!(branch["code"], "8");
            assert_eq!(branch["phone"], "9808572753");
            assert_eq!(branch["address"], "kathmandu-6");
            assert_eq!(branch["contactPerson"], "DevTestDeveloper");
        }

        // Case 2: Without any BranchResource in cache, still falls back to Esewa branch
        let s_data_fallback = create_mock_server_data().await;
        {
            let mut cache = s_data_fallback.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                9102,
                DatabaseResource {
                    id: Some(9102),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 9102,
                        "VehicleNumber": "NA-9-KHA-9102",
                        "VehicleType": "5 pangree",
                        "Owners": [{ "Name": "Fallback Owner", "SanghBranch": "Loadboard sthaniya" }],
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
        }

        let pay_req_2 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-ESEWA-2-{uniq}"),
            transaction_id: format!("ESEWA-2-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-12-01T11:35:00+05:45".to_string(),
            vehicle_id: "9102".to_string(),
            vehicle_number: "NA-9-KHA-9102".to_string(),
            paid_amount: "500.00".to_string(),
            currency: "NPR".to_string(),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: None,
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Entry".to_string(),
                fiscal_year: "2082/2083".to_string(),
                billing_period_type: "ONE_TIME".to_string(),
                amount: Some("500.00".to_string()),
                periods: vec![],
            }],
        };

        let resp_2 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(pay_req_2),
            s_data_fallback.clone(),
        )
        .await;
        assert_eq!(resp_2.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(resp_2.into_body()).await.unwrap();

        {
            let cache = s_data_fallback.cache.read().await;
            let bill = cache
                .cache
                .get(&ResourceName::BillResource)
                .expect("BillResource cache")
                .values()
                .find(|b| {
                    b.inner_content
                        .as_ref()
                        .and_then(|c| c.get("lodbodPaymentReferenceId"))
                        .and_then(Value::as_str)
                        == Some(&format!("LB-ESEWA-2-{uniq}"))
                })
                .expect("created fallback LODBOD bill");
            let branch = &bill.inner_content.as_ref().unwrap()["branch"];
            assert_eq!(branch["id"], "5");
            assert_eq!(branch["name"], "Esewa");
            assert_eq!(branch["BranchCode"], "8");
        }
    }

    #[actix_web::test]
    async fn test_lodbod_integration_endpoints_emit_audit_trails_and_action_and_bill_logs() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);

        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            78001,
            DatabaseResource {
                id: Some(78001),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 78001,
                    "VehicleNumber": "NA-08-KHA-7801",
                    "VehicleType": "Truck",
                    "SanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Audit Test Owner", "Phone": "9800078001" }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let jwt_tok = crate::auth::create_jwt_with_tenant_context(
            "lodbod-caller@narayani.test",
            &crate::roles::Roles::Admin,
            Some(42),
            Some("Admin".to_string()),
            Some("Loadboard sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .unwrap();

        // 1. Billing details: 401 unauthorized + 200 OK with JWT
        let req_bd_unauth = actix_web::test::TestRequest::post()
            .uri("/api/integrations/lodbod/v1/vehicles/billing-details")
            .insert_header(("X-Correlation-ID", format!("req-bd-unauth-{uniq}")))
            .to_http_request();
        let resp_bd_unauth = get_vehicle_billing_details(
            req_bd_unauth,
            web::Json(GetVehicleBillingDetailsRequest { vehicles: vec![] }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_bd_unauth.status(), StatusCode::UNAUTHORIZED);

        let req_bd_ok = actix_web::test::TestRequest::post()
            .uri("/api/integrations/lodbod/v1/vehicles/billing-details")
            .insert_header(("Authorization", format!("Bearer {jwt_tok}")))
            .insert_header(("X-Correlation-ID", format!("req-bd-ok-{uniq}")))
            .to_http_request();
        let resp_bd_ok = get_vehicle_billing_details(
            req_bd_ok,
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "78001".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "NA-08-KHA-7801".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_bd_ok.status(), StatusCode::OK);

        // 2. Payment submission: 400 validation error, 200 VEHICLE_NOT_FOUND reconciliation, 201 Created
        let req_pay_bad = actix_web::test::TestRequest::post()
            .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts")
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .insert_header(("X-Correlation-ID", format!("req-pay-bad-{uniq}")))
            .to_http_request();
        let resp_pay_bad = submit_vehicle_payment(
            req_pay_bad,
            web::Json(SubmitVehiclePaymentRequest {
                lodbod_payment_reference_id: format!("LB-BAD-{uniq}"),
                transaction_id: format!("ESW-BAD-{uniq}"),
                payment_verified_by: "LODBOD".to_string(),
                payment_verified_at: "2026-10-28T11:30:00+05:45".to_string(),
                vehicle_id: "78001".to_string(),
                vehicle_number: "NA-08-KHA-7801".to_string(),
                paid_amount: "not-a-number".to_string(),
                currency: "NPR".to_string(),
                selected_fees: vec![SelectedFee {
                    fee_id: "FEE-01".to_string(),
                    fee_title: "Sadahitkosh Sulka".to_string(),
                    fiscal_year: "2083/84".to_string(),
                    billing_period_type: "MONTH".to_string(),
                    amount: Some("2000.00".to_string()),
                    periods: vec![],
                }],
                sangh_branch: Some("Loadboard sthaniya".to_string()),
                payment_method: None,
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_pay_bad.status(), StatusCode::BAD_REQUEST);

        let recon_ref = format!("LB-RECON-{uniq}");
        let req_pay_recon = actix_web::test::TestRequest::post()
            .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts")
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .insert_header(("X-Correlation-ID", format!("req-pay-recon-{uniq}")))
            .to_http_request();
        let resp_pay_recon = submit_vehicle_payment(
            req_pay_recon,
            web::Json(SubmitVehiclePaymentRequest {
                lodbod_payment_reference_id: recon_ref.clone(),
                transaction_id: format!("ESW-RECON-{uniq}"),
                payment_verified_by: "LODBOD".to_string(),
                payment_verified_at: "2026-10-28T11:30:00+05:45".to_string(),
                vehicle_id: "999998".to_string(),
                vehicle_number: "NA-99-KHA-9998".to_string(),
                paid_amount: "500.00".to_string(),
                currency: "NPR".to_string(),
                selected_fees: vec![SelectedFee {
                    fee_id: "FEE-01".to_string(),
                    fee_title: "Sadahitkosh Sulka".to_string(),
                    fiscal_year: "2083/84".to_string(),
                    billing_period_type: "ONE_TIME".to_string(),
                    amount: Some("500.00".to_string()),
                    periods: vec![],
                }],
                sangh_branch: None,
                payment_method: None,
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_pay_recon.status(), StatusCode::OK);

        let ok_ref = format!("LB-OK-{uniq}");
        let req_pay_ok = actix_web::test::TestRequest::post()
            .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts")
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .insert_header(("X-Correlation-ID", format!("req-pay-ok-{uniq}")))
            .to_http_request();
        let resp_pay_ok = submit_vehicle_payment(
            req_pay_ok,
            web::Json(SubmitVehiclePaymentRequest {
                lodbod_payment_reference_id: ok_ref.clone(),
                transaction_id: format!("ESW-OK-{uniq}"),
                payment_verified_by: "LODBOD".to_string(),
                payment_verified_at: "2026-10-28T11:30:00+05:45".to_string(),
                vehicle_id: "78001".to_string(),
                vehicle_number: "NA-08-KHA-7801".to_string(),
                paid_amount: "2000.00".to_string(),
                currency: "NPR".to_string(),
                selected_fees: vec![SelectedFee {
                    fee_id: "FEE-01".to_string(),
                    fee_title: "Sadahitkosh Sulka".to_string(),
                    fiscal_year: "2083/84".to_string(),
                    billing_period_type: "MONTH".to_string(),
                    amount: None,
                    periods: vec![SelectedFeePeriod {
                        period_id: "2083-04".to_string(),
                        amount: "2000.00".to_string(),
                    }],
                }],
                sangh_branch: Some("Loadboard sthaniya".to_string()),
                payment_method: None,
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_pay_ok.status(), StatusCode::CREATED);
        // Consume full SSE stream so background PDF task completes (Update audit/log emitted)
        let _ = actix_web::body::to_bytes(resp_pay_ok.into_body())
            .await
            .unwrap();

        let created_bill_id = {
            let cache = s_data.cache.read().await;
            cache
                .cache
                .get(&ResourceName::BillResource)
                .unwrap()
                .values()
                .find(|b| {
                    b.inner_content
                        .as_ref()
                        .and_then(|c| c.get("lodbodPaymentReferenceId"))
                        .and_then(Value::as_str)
                        == Some(ok_ref.as_str())
                })
                .and_then(|b| b.id)
                .expect("created bill id")
        };

        // 3. Receipt status lookup: 404 not found + 200 OK
        let missing_ref = format!("LB-MISSING-{uniq}");
        let req_st_404 = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/api/integrations/lodbod/v1/payments/{missing_ref}/vehicle-receipts"
            ))
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .insert_header(("X-Correlation-ID", format!("req-st-404-{uniq}")))
            .to_http_request();
        let resp_st_404 = get_payment_receipt_status(
            req_st_404,
            web::Path::from(missing_ref.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_st_404.status(), StatusCode::NOT_FOUND);

        let req_st_ok = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/api/integrations/lodbod/v1/payments/{ok_ref}/vehicle-receipts"
            ))
            .insert_header(("Authorization", "Bearer lodbod-service-secret"))
            .insert_header(("X-Correlation-ID", format!("req-st-ok-{uniq}")))
            .to_http_request();
        let resp_st_ok = get_payment_receipt_status(
            req_st_ok,
            web::Path::from(ok_ref.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_st_ok.status(), StatusCode::OK);

        crate::audit::flush_audit_trail().await;
        crate::log::flush_action_logs().await;

        let audits = crate::audit::global_audit_logger().all();
        let lodbod_audits: Vec<_> = audits
            .iter()
            .filter(|e| e.category == crate::audit::AuditCategory::Integration)
            .collect();

        // AccessDenied on billing-details 401
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::AccessDenied
                && e.outcome == crate::audit::AuditOutcome::Denied
                && e.request.request_id.as_deref() == Some(&format!("req-bd-unauth-{uniq}"))
        }));
        // Read on billing-details 200 with JWT actor & branch
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Read
                && e.outcome == crate::audit::AuditOutcome::Success
                && e.request.request_id.as_deref() == Some(&format!("req-bd-ok-{uniq}"))
                && e.actor.email.as_deref() == Some("lodbod-caller@narayani.test")
                && e.actor.role.as_deref() == Some("Admin")
                && e.actor.branch.as_deref() == Some("Loadboard sthaniya")
                && e.metadata.as_ref().and_then(|m| m.get("integration")) == Some(&serde_json::json!("lodbod"))
        }));
        // Payment Failure (400 & reconciliation 200)
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Payment
                && e.outcome == crate::audit::AuditOutcome::Failure
                && e.request.request_id.as_deref() == Some(&format!("req-pay-bad-{uniq}"))
        }));
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Payment
                && e.outcome == crate::audit::AuditOutcome::Failure
                && e.request.request_id.as_deref() == Some(&format!("req-pay-recon-{uniq}"))
        }));
        // Payment Success (201) + PDF Update (200/500) with service-token actor
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Payment
                && e.outcome == crate::audit::AuditOutcome::Success
                && e.status_code == 201
                && e.request.request_id.as_deref() == Some(&format!("req-pay-ok-{uniq}"))
                && e.actor.email.as_deref() == Some("lodbod-integration")
                && e.actor.role.as_deref() == Some("Integration")
                && e.actor.branch.as_deref() == Some("Loadboard sthaniya")
                && e.resource_id.as_deref() == Some(&created_bill_id.to_string())
        }));
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Update
                && e.request.request_id.as_deref() == Some(&format!("req-pay-ok-{uniq}"))
                && e.resource_id.as_deref() == Some(&created_bill_id.to_string())
        }));
        // Receipt status 404 & 200
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Read
                && e.outcome == crate::audit::AuditOutcome::Failure
                && e.status_code == 404
                && e.request.request_id.as_deref() == Some(&format!("req-st-404-{uniq}"))
        }));
        assert!(lodbod_audits.iter().any(|e| {
            e.action == crate::audit::AuditAction::Read
                && e.outcome == crate::audit::AuditOutcome::Success
                && e.status_code == 200
                && e.request.request_id.as_deref() == Some(&format!("req-st-ok-{uniq}"))
        }));

        // Action logs recorded for Read, Create, and Update
        let action_logs = crate::log::get_all_action_logs();
        assert!(action_logs.iter().any(|l| {
            l.action == crate::log::ResourceActionKind::Read
                && l.resource_name.as_deref() == Some("VehicleResource")
                && l.performed_by.as_deref() == Some("lodbod-caller@narayani.test")
                && l.role.as_deref() == Some("Admin")
        }));
        assert!(action_logs.iter().any(|l| {
            l.action == crate::log::ResourceActionKind::Create
                && l.resource_name.as_deref() == Some("BillResource")
                && l.resource_id.as_deref() == Some(&created_bill_id.to_string())
                && l.performed_by.as_deref() == Some("lodbod-integration")
                && l.role.as_deref() == Some("Integration")
        }));
        assert!(action_logs.iter().any(|l| {
            l.action == crate::log::ResourceActionKind::Update
                && l.resource_name.as_deref() == Some("BillResource")
                && l.resource_id.as_deref() == Some(&created_bill_id.to_string())
        }));

        // Bill log recorded for created Lodbod bill
        let bill_logs = crate::log::get_logs_for_bill(created_bill_id);
        assert!(bill_logs.iter().any(|l| {
            l.action == crate::log::ActionType::Create
                && l.bill_id == created_bill_id
                && l.performed_by.as_deref() == Some("lodbod-integration")
        }));
    }

    use crate::mock_webhook::tests::LODBOD_WEBHOOK_ENV_LOCK;

    struct EnvVarGuard {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvVarGuard {
        fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
            let mut saved = Vec::with_capacity(vars.len());
            for (k, v) in vars {
                saved.push((*k, std::env::var(k).ok()));
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            for (k, old) in self.saved.drain(..).rev() {
                match old {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    #[test]
    fn test_lodbod_webhook_database_samples_exhaustive() {
        // 1. Config & helper edge cases
        assert_eq!(
            narayani_integrations::build_lodbod_webhook_url("https://lodbod.example/"),
            Some("https://lodbod.example/_webhooks/lodbod/billing/payment-updates".to_string())
        );
        assert_eq!(
            narayani_integrations::build_lodbod_webhook_url("https://lodbod.example"),
            Some("https://lodbod.example/_webhooks/lodbod/billing/payment-updates".to_string())
        );
        assert_eq!(
            narayani_integrations::build_lodbod_webhook_url("   "),
            None
        );
        assert!(narayani_integrations::parse_echo_lodbod_bill_webhook(None));
        assert!(narayani_integrations::parse_echo_lodbod_bill_webhook(Some("")));
        assert!(narayani_integrations::parse_echo_lodbod_bill_webhook(Some("true")));
        assert!(narayani_integrations::parse_echo_lodbod_bill_webhook(Some("1")));
        assert!(!narayani_integrations::parse_echo_lodbod_bill_webhook(Some("false")));
        assert!(!narayani_integrations::parse_echo_lodbod_bill_webhook(Some("FALSE")));
        assert!(!narayani_integrations::parse_echo_lodbod_bill_webhook(Some("0")));
        assert!(!narayani_integrations::parse_echo_lodbod_bill_webhook(Some("no")));
        assert!(!narayani_integrations::parse_echo_lodbod_bill_webhook(Some("off")));

        assert_eq!(format_expanded_fiscal_year("2082/83"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2082-83"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2082/2083"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2082"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("२०८२/८३"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2099/00"), "2099/2100");

        let setting_fy = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "fiscal-year-management",
                "fiscalYears": [
                    {
                        "id": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                        "code": "2082/83",
                        "name": "2082/83"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let settings = [&setting_fy];

        // 2. Exact canonical counter CASH sample matching specification
        let bill_canonical = DatabaseResource {
            id: Some(176),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-10-28",
                "periodEnd": "2026-10-31",
                "fiscalYear": "2082/83",
                "receiptNumber": "MAIN.215",
                "paymentMethod": "CASH",
                "status": "PAID",
                "total": 2000.0,
                "currency": "NPR",
                "vehicle": {
                    "id": "35997",
                    "vehicleNumber": "Ga Pra-23-45-GA-3320"
                },
                "items": [
                    {
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "ruleId": "FEE-01",
                        "periodId": "2082-04"
                    }
                ]
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        let p_canon = build_aggregated_lodbod_payment_webhook(
            &bill_canonical,
            LODBOD_EVENT_PAYMENT_RECORDED,
            &settings,
        );
        let p_canon_val = serde_json::to_value(&p_canon).unwrap();
        assert_eq!(p_canon_val["eventType"], "BILLING_PAYMENT_RECORDED");
        assert!(p_canon_val["eventId"].as_str().unwrap().starts_with("EVT-"));
        assert!(p_canon_val["occurredAt"].as_str().unwrap().ends_with("+05:45"));
        assert_eq!(p_canon_val["sthaniyaBranch"], "Loadboard sthaniya");
        assert_eq!(p_canon_val["vehicleId"], "35997");
        assert_eq!(p_canon_val["vehicleNumber"], "Ga Pra-23-45-GA-3320");
        assert_eq!(p_canon_val["billingId"], "BILL-176");
        assert_eq!(p_canon_val["feeId"], "FEE-01");
        assert_eq!(p_canon_val["feeTitle"], "Sadahitkosh Sulka");
        assert_eq!(p_canon_val["fiscalYear"], "2082/2083");
        assert_eq!(p_canon_val["billingPeriod"], "2082-04");
        assert_eq!(p_canon_val["amount"], "2000.00");
        assert_eq!(p_canon_val["currency"], "NPR");
        assert_eq!(p_canon_val["paymentStatus"], "PAID");
        assert_eq!(p_canon_val["paymentMethod"], "CASH");
        assert_eq!(p_canon_val["paymentDate"], "2026-10-28");
        assert_eq!(p_canon_val["receiptNumber"], "MAIN.215");
        assert_eq!(p_canon_val["dueDate"], "2026-10-31");
        assert_eq!(p_canon_val["receiptUrl"], Value::Null);
        assert_eq!(p_canon_val["lodbodPaymentReferenceId"], Value::Null);
        assert_eq!(p_canon_val["transactionId"], Value::Null);
        assert!(p_canon_val.get("esewaTransactionId").is_none());
        assert!(p_canon_val.get("items").is_none());
        assert_eq!(p_canon_val.as_object().unwrap().len(), 21);

        // 3. Multi-item, multi-month, multi-fee aggregated bill -> single webhook
        let bill_multi = DatabaseResource {
            id: Some(501),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "SanghBranch": "Lumbini Truck Yatayat Byawasayi Sangh",
                "billingDate": "2026-11-15T14:20:00+05:45",
                "periodEnd": "2026-12-30T23:59:59+05:45",
                "fiscalYearId": "15f21721-50e8-41af-9596-9d8cdb8d6a16",
                "receiptNumber": "ONL-501",
                "paymentMethod": "eSewa",
                "status": "PAID",
                "lodbodPaymentReferenceId": "LB-501",
                "esewaTransactionId": "ESW-501",
                "vehicle": {
                    "id": 36001,
                    "vehicleNumber": "Province-4-56-02-JHA-9922"
                },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2082-06" },
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2082-04" },
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "1", "periodId": "2082-05" },
                    { "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "feeHeadId": "2" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let p_multi = build_aggregated_lodbod_payment_webhook(
            &bill_multi,
            LODBOD_EVENT_PAYMENT_CHANGED,
            &settings,
        );
        assert_eq!(p_multi.event_type, "BILLING_PAYMENT_CHANGED");
        assert_eq!(p_multi.sthaniya_branch, "Lumbini Truck Yatayat Byawasayi Sangh");
        assert_eq!(p_multi.vehicle_id, "36001");
        assert_eq!(p_multi.billing_id, "BILL-501");
        assert_eq!(p_multi.fee_id, "FEE-01,FEE-02");
        assert_eq!(
            p_multi.fee_title,
            "Sadahitkosh Sulka, सदस्यता नविकरण शूल्क"
        );
        assert_eq!(p_multi.fiscal_year, "2082/2083");
        assert_eq!(p_multi.billing_period, "2082-04, 2082-05, 2082-06, 2082/2083");
        assert_eq!(p_multi.amount, "6500.00");
        assert_eq!(p_multi.payment_date, "2026-11-15");
        assert_eq!(p_multi.due_date.as_deref(), Some("2026-12-30"));
        assert_eq!(p_multi.lodbod_payment_reference_id.as_deref(), Some("LB-501"));
        assert_eq!(p_multi.transaction_id.as_deref(), Some("ESW-501"));
        assert_eq!(p_multi.items.len(), 4);
        assert_eq!(p_multi.items[3].billing_period, "2082/2083");

        // 4. Minimal sparse DB sample without items/fiscalYear/periodEnd/paymentMethod
        let bill_minimal = DatabaseResource {
            id: Some(77),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "periodStart": "2025-08-01",
                "paidAt": "2025-08-02T09:15:00+05:45",
                "total": "1500.5",
                "vehicleId": "VH-MIN-77",
                "vehicleNumber": "BA-02-KA-0077"
            })),
            external_content: None,
            sangh_branch: None,
        };
        let p_min = build_aggregated_lodbod_payment_webhook(
            &bill_minimal,
            LODBOD_EVENT_PAYMENT_RECORDED,
            &settings,
        );
        let p_min_val = serde_json::to_value(&p_min).unwrap();
        assert_eq!(p_min.sthaniya_branch, "");
        assert_eq!(p_min.vehicle_id, "VH-MIN-77");
        assert_eq!(p_min.vehicle_number, "BA-02-KA-0077");
        assert_eq!(p_min.billing_id, "BILL-77");
        assert_eq!(p_min.fee_id, "FEE-01");
        assert_eq!(p_min.fee_title, "Fee");
        assert_eq!(p_min.fiscal_year, "2082/2083");
        assert_eq!(p_min.billing_period, "2082-04");
        assert_eq!(p_min.amount, "1500.50");
        assert_eq!(p_min.currency, "NPR");
        assert_eq!(p_min.payment_status, "PAID");
        assert_eq!(p_min.payment_method, "CASH");
        assert_eq!(p_min.payment_date, "2025-08-02");
        assert_eq!(p_min.receipt_number, "BILL-77");
        assert_eq!(p_min_val["dueDate"], Value::Null);
        assert_eq!(p_min_val["receiptUrl"], Value::Null);
        assert_eq!(p_min_val["lodbodPaymentReferenceId"], Value::Null);
        assert_eq!(p_min_val["transactionId"], Value::Null);
        assert!(p_min_val.get("esewaTransactionId").is_none());

        // 5. Matrix over allowed payment statuses, payment methods, and branches
        for status in ["PAID", "ACTIVE", "AMENDED", "ROLLED_BACK", "PENDING"] {
            for method in ["CASH", "eSewa", "BANK", "CHEQUE", "QR", "CONNECTIPS"] {
                let sample = DatabaseResource {
                    id: Some(900),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "status": status,
                        "paymentMethod": method,
                        "billingDate": "2026-10-28",
                        "periodEnd": "2026-11-16",
                        "total": 2000.0,
                        "vehicle": {
                            "tqmsVehicleId": 9001,
                            "vehicleNumber": "NA-1-KHA-0900",
                            "sanghBranch": "One Truck Sthaniya"
                        },
                        "items": [
                            { "title": "Entry Fee", "amount": 2000.0, "ruleId": "12", "periodId": "२०८३-०४" }
                        ]
                    })),
                    external_content: None,
                    sangh_branch: None,
                };
                let p = build_aggregated_lodbod_payment_webhook(
                    &sample,
                    LODBOD_EVENT_PAYMENT_RECORDED,
                    &settings,
                );
                assert_eq!(p.payment_status, status);
                assert_eq!(p.payment_method, method);
                assert_eq!(p.sthaniya_branch, "One Truck Sthaniya");
                assert_eq!(p.vehicle_id, "9001");
                assert_eq!(p.fee_id, "FEE-12");
                assert_eq!(p.fiscal_year, "2083/2084");
                assert_eq!(p.billing_period, "2083-04");
                assert_eq!(p.due_date.as_deref(), Some("2026-11-16"));
            }
        }
    }

    #[actix_web::test]
    async fn test_lodbod_webhook_live_lifecycle_and_echo_env_controls() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let _env_guard = LODBOD_WEBHOOK_ENV_LOCK.lock().await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(String, Value)>();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let tx_req = tx.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let mut total = 0usize;
                    let header_end = loop {
                        let Ok(n) = socket.read(&mut buf[total..]).await else {
                            return;
                        };
                        if n == 0 {
                            break total;
                        }
                        total += n;
                        if let Some(pos) = buf[..total]
                            .windows(4)
                            .position(|w| w == b"\r\n\r\n")
                        {
                            let cl = String::from_utf8_lossy(&buf[..pos])
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        v.trim().parse::<usize>().ok()
                                    } else {
                                        None
                                    }
                                })
                                .unwrap_or(0);
                            while total < pos + 4 + cl {
                                let Ok(m) = socket.read(&mut buf[total..]).await else {
                                    break;
                                };
                                if m == 0 {
                                    break;
                                }
                                total += m;
                            }
                            break pos;
                        }
                    };
                    let full = String::from_utf8_lossy(&buf[..total]).to_string();
                    let body_str = full
                        .split_once("\r\n\r\n")
                        .map(|(_, b)| b)
                        .unwrap_or("");
                    let body_json: Value = serde_json::from_str(body_str).unwrap_or(Value::Null);
                    let _ = header_end;
                    let _ = tx_req.send((full, body_json));
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK";
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.flush().await;
                });
            }
        });

        let base_url_with_slash = format!("http://{addr}/");
        let _vars = EnvVarGuard::set(&[
            ("LODBOD_BASE_URL", Some(base_url_with_slash.as_str())),
            (
                "LODBOD_WEBHOOK_SERVICE_TOKEN",
                Some(narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN),
            ),
            ("ECHO_LODBOD_BILL_WEBHOOK", None),
        ]);

        let s_data = create_mock_server_data().await;
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::SettingResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "fiscalYear": {
                            "billingAccess": {
                                "previousYear": {
                                    "fiscalYear": "2082/83",
                                    "status": "OPEN"
                                }
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::SettingResource,
                2,
                DatabaseResource {
                    id: Some(2),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "key": "fiscal-year-management",
                        "fiscalYears": [
                            { "id": "fy-82", "code": "2082/83", "name": "2082/83" }
                        ]
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                35997,
                DatabaseResource {
                    id: Some(35997),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": "35997",
                        "VehicleNumber": "Ga Pra-23-45-GA-3320",
                        "VehicleType": "Truck",
                        "SanghBranch": "Loadboard sthaniya, One Truck Sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Webhook Owner", "Phone": "9800035997" }]
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        async fn recv_webhook(
            rx: &mut tokio::sync::mpsc::UnboundedReceiver<(String, Value)>,
        ) -> (String, Value) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                let (raw, json) = tokio::time::timeout(remaining, rx.recv())
                    .await
                    .expect("timed out waiting for webhook")
                    .expect("webhook channel closed");
                if json.get("vehicleId").and_then(Value::as_str) == Some("35997") {
                    return (raw, json);
                }
            }
        }

        async fn assert_no_test_vehicle_webhook(
            rx: &mut tokio::sync::mpsc::UnboundedReceiver<(String, Value)>,
            msg: &str,
        ) {
            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
            while let Ok((_raw, json)) = rx.try_recv() {
                if json.get("vehicleId").and_then(Value::as_str) == Some("35997") {
                    panic!("{msg}: unexpected webhook for vehicle 35997: {json}");
                }
            }
        }

        // 1. create_bill -> BILLING_PAYMENT_RECORDED for ANY branch ("One Truck Sthaniya")
        let bill_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "One Truck Sthaniya",
                "billingDate": "2026-10-28",
                "periodEnd": "2026-10-31",
                "fiscalYear": "2082/83",
                "receiptNumber": "MAIN.215",
                "paymentMethod": "CASH",
                "status": "PAID",
                "total": 2000.0,
                "vehicle": { "id": "35997", "vehicleNumber": "Ga Pra-23-45-GA-3320" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-04" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let create_resp = create_bill(
            web::Json(bill_res),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let created_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(create_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let bill_id = created_bill.id.unwrap();

        let (raw_1, json_1) = recv_webhook(&mut rx).await;
        assert!(raw_1.starts_with("POST /_webhooks/lodbod/billing/payment-updates "));
        assert!(raw_1.contains(&format!(
            "Bearer {}",
            narayani_integrations::DEFAULT_LODBOD_WEBHOOK_SERVICE_TOKEN
        )));
        assert!(raw_1.to_ascii_lowercase().contains("content-type: application/json"));
        assert_eq!(json_1["eventType"], "BILLING_PAYMENT_RECORDED");
        assert_eq!(json_1["sthaniyaBranch"], "One Truck Sthaniya");
        assert_eq!(json_1["fiscalYear"], "2082/2083");
        assert_eq!(json_1["billingPeriod"], "2082-04");
        assert_eq!(json_1["dueDate"], "2026-10-31");
        assert_eq!(json_1["receiptNumber"], "MAIN.215");
        assert_eq!(json_1["billingId"], format!("BILL-{bill_id}"));

        // 2. modify_bill -> BILLING_PAYMENT_CHANGED
        let mod_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "One Truck Sthaniya",
                "billingDate": "2026-10-29",
                "periodEnd": "2026-11-30",
                "fiscalYear": "2082/83",
                "receiptNumber": "MAIN.216",
                "paymentMethod": "CASH",
                "status": "PAID",
                "total": 4000.0,
                "vehicle": { "id": "35997", "vehicleNumber": "Ga Pra-23-45-GA-3320" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-04" },
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-05" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let mod_resp = modify_bill(
            web::Path::from(bill_id),
            web::Json(mod_bill),
            actix_web::test::TestRequest::put().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(mod_resp.status(), StatusCode::OK);
        let mod_created: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(mod_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let mod_bill_id = mod_created.id.unwrap();

        let (_raw_2, json_2) = recv_webhook(&mut rx).await;
        assert_eq!(json_2["eventType"], "BILLING_PAYMENT_CHANGED");
        assert_eq!(json_2["billingId"], format!("BILL-{mod_bill_id}"));
        assert_eq!(json_2["amount"], "4000.00");
        assert_eq!(json_2["billingPeriod"], "2082-04, 2082-05");
        assert_eq!(json_2["dueDate"], "2026-11-30");

        // 3. rollback_bill -> BILLING_PAYMENT_CHANGED
        let rb_resp = rollback_bill(
            web::Path::from(mod_bill_id.to_string()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(rb_resp.status(), StatusCode::OK);
        let (_raw_3, json_3) = recv_webhook(&mut rx).await;
        assert_eq!(json_3["eventType"], "BILLING_PAYMENT_CHANGED");
        assert_eq!(json_3["billingId"], format!("BILL-{mod_bill_id}"));
        assert_eq!(json_3["paymentStatus"], "ROLLED_BACK");

        // 4. delete_bill (soft delete) -> MUST NOT fire any webhook
        let del_resp = delete_bill(
            web::Path::from(mod_bill_id),
            actix_web::test::TestRequest::delete().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(del_resp.status(), StatusCode::OK);
        assert_no_test_vehicle_webhook(&mut rx, "delete_bill must not emit webhook").await;

        // 5. submit_vehicle_payment with ECHO_LODBOD_BILL_WEBHOOK unset (defaults to true) -> emits BILLING_PAYMENT_RECORDED
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let lodbod_pay_1 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-ECHO-ON-{uniq}"),
            transaction_id: format!("ESW-ECHO-ON-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-28T11:30:00+05:45".to_string(),
            vehicle_id: "35997".to_string(),
            vehicle_number: "Ga Pra-23-45-GA-3320".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2082/83".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2082-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: None,
        };
        let p_resp_1 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(lodbod_pay_1),
            s_data.clone(),
        )
        .await;
        assert_eq!(p_resp_1.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(p_resp_1.into_body()).await.unwrap();

        let (_raw_4, json_4) = recv_webhook(&mut rx).await;
        assert_eq!(json_4["eventType"], "BILLING_PAYMENT_RECORDED");
        assert_eq!(json_4["sthaniyaBranch"], "Loadboard sthaniya");
        assert_eq!(json_4["billingPeriod"], "2082-04");
        assert_eq!(json_4["fiscalYear"], "2082/2083");
        assert_eq!(
            json_4["lodbodPaymentReferenceId"],
            format!("LB-ECHO-ON-{uniq}")
        );
        assert_eq!(json_4["transactionId"], format!("ESW-ECHO-ON-{uniq}"));
        assert!(json_4.get("esewaTransactionId").is_none());
        assert!(
            json_4["receiptUrl"]
                .as_str()
                .is_some_and(|u| u.contains("/files/") && u.contains("receipt-")),
            "expected webhook to wait for PDF generation and include receiptUrl, got: {:?}",
            json_4["receiptUrl"]
        );
        assert!(json_4["dueDate"].as_str().is_some_and(|s| !s.is_empty()));

        // 6. submit_vehicle_payment with ECHO_LODBOD_BILL_WEBHOOK=false -> suppresses echo webhook
        std::env::set_var("ECHO_LODBOD_BILL_WEBHOOK", "false");
        let lodbod_pay_2 = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-ECHO-OFF-{uniq}"),
            transaction_id: format!("ESW-ECHO-OFF-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-28T11:35:00+05:45".to_string(),
            vehicle_id: "35997".to_string(),
            vehicle_number: "Ga Pra-23-45-GA-3320".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2082/83".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2082-05".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: None,
        };
        let p_resp_2 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(lodbod_pay_2),
            s_data,
        )
        .await;
        assert_eq!(p_resp_2.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(p_resp_2.into_body()).await.unwrap();
        assert_no_test_vehicle_webhook(
            &mut rx,
            "ECHO_LODBOD_BILL_WEBHOOK=false must suppress echo webhook",
        )
        .await;

        server_task.abort();
    }

    #[actix_web::test]
    async fn test_sequential_monthly_payment_enforcement_and_forced_flag_extreme() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);

        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": "VH-SEQ-1",
                        "VehicleNumber": "BA-1-PA-1100",
                        "VehicleType": "Truck",
                        "SanghBranch": "Loadboard sthaniya, Other Branch",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Sequence Owner", "Phone": "9800009101" }]
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            // VehicleHistoryResource linking BA-1-PA-1100 -> Province-3-01-PA-2200
            let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-SEQ-1".to_string());
            let old_s = serde_json::json!({ "VehicleId": "VH-SEQ-1", "VehicleNumber": "BA-1-PA-1100" });
            let new_s = serde_json::json!({ "VehicleId": "VH-SEQ-1", "VehicleNumber": "Province-3-01-PA-2200" });
            chain.prepend_node(
                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                Some(9101),
                Some(&old_s),
                Some(&new_s),
                None,
                None,
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                9101,
                DatabaseResource {
                    id: Some(9101),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(chain.to_json_value()),
                    external_content: None,
                    sangh_branch: None,
                },
            );
        }

        let make_counter_bill = |periods: &[&str], date: &str, branch: &str, vnum: &str| {
            let items: Vec<Value> = periods
                .iter()
                .map(|p| {
                    serde_json::json!({
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "ruleId": "FEE-01",
                        "periodId": p
                    })
                })
                .collect();
            DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": branch,
                    "billingDate": date,
                    "total": (periods.len() as f64) * 2000.0,
                    "paymentMethod": "CASH",
                    "vehicle": { "id": "VH-SEQ-1", "vehicleNumber": vnum },
                    "items": items
                })),
                external_content: None,
                sangh_branch: Some(branch.to_string()),
            }
        };

        // 1. Fresh vehicle cannot pay Poush/Magh (2083-09, 2083-10) when Shrawan..Mangsir are unpaid
        for uri in [
            "/api/v1/bills/create",
            "/api/v1/bills/create?forced=false",
            "/api/v1/bills/create?forced=0",
            "/api/v1/bills/create?forced=null",
            "/api/v1/bills/create?forced=",
        ] {
            let resp = create_bill(
                web::Json(make_counter_bill(
                    &["2083-09", "2083-10"],
                    "2026-12-20",
                    "Loadboard sthaniya",
                    "BA-1-PA-1100",
                )),
                actix_web::test::TestRequest::post().uri(uri).to_http_request(),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "uri={uri}");
            let err: ApiErrorResponse = serde_json::from_slice(
                &actix_web::body::to_bytes(resp.into_body()).await.unwrap(),
            )
            .unwrap();
            assert_eq!(err.error.code, "OUTSTANDING_PREVIOUS_PERIODS");
        }

        // Same enforcement on Lodbod submit_vehicle_payment + Nepali digits ("२०८३-०९")
        let lodbod_skip = SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-SKIP-{uniq}"),
            transaction_id: format!("ESW-SKIP-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-12-20T10:00:00+05:45".to_string(),
            vehicle_id: "VH-SEQ-1".to_string(),
            vehicle_number: "BA-1-PA-1100".to_string(),
            paid_amount: "4000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/2084".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![
                    SelectedFeePeriod {
                        period_id: "२०८३-०९".to_string(),
                        amount: "2000.00".to_string(),
                    },
                    SelectedFeePeriod {
                        period_id: "2083-10".to_string(),
                        amount: "2000.00".to_string(),
                    },
                ],
            }],
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: None,
        };
        let resp_lb_skip = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts?forced=false")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(lodbod_skip.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_lb_skip.status(), StatusCode::BAD_REQUEST);

        // 2. Internal gap in a single multi-month bill ([2083-04, 2083-06] missing Jestha/Bhadra 2083-05) fails
        let resp_internal_gap = create_bill(
            web::Json(make_counter_bill(
                &["2083-04", "2083-06"],
                "2026-08-01",
                "Loadboard sthaniya",
                "BA-1-PA-1100",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_internal_gap.status(), StatusCode::BAD_REQUEST);

        // 3. Forced skip on Poush (2083-09) succeeds with ?forced=true, does NOT unlock Magh (2083-10) until earlier months paid
        let resp_forced_lb = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts?forced=true")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(SubmitVehiclePaymentRequest {
                lodbod_payment_reference_id: format!("LB-FORCED-09-{uniq}"),
                transaction_id: format!("ESW-FORCED-09-{uniq}"),
                selected_fees: vec![SelectedFee {
                    fee_id: "FEE-01".to_string(),
                    fee_title: "Sadahitkosh Sulka".to_string(),
                    fiscal_year: "2083/2084".to_string(),
                    billing_period_type: "MONTH".to_string(),
                    amount: None,
                    periods: vec![SelectedFeePeriod {
                        period_id: "2083-09".to_string(),
                        amount: "2000.00".to_string(),
                    }],
                }],
                ..lodbod_skip.clone()
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_forced_lb.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(resp_forced_lb.into_body()).await.unwrap();

        let resp_still_blocked = create_bill(
            web::Json(make_counter_bill(
                &["2083-10"],
                "2027-01-15",
                "Loadboard sthaniya",
                "BA-1-PA-1100",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_still_blocked.status(), StatusCode::BAD_REQUEST);

        // 4. Cross-FY scenario: pay 2082-04..2082-12, leaving 2083-01 (Baisakh) & 2083-02 (Jestha) unpaid -> blocks 2083-10!
        let resp_2082 = create_bill(
            web::Json(make_counter_bill(
                &[
                    "2082-04", "2082-05", "2082-06", "2082-07", "2082-08", "2082-09", "2082-10",
                    "2082-11", "2082-12",
                ],
                "2026-04-01",
                "Loadboard sthaniya",
                "BA-1-PA-1100",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_2082.status(), StatusCode::CREATED);

        let resp_missing_bj = create_bill(
            web::Json(make_counter_bill(
                &["2083-10"],
                "2027-01-16",
                "Loadboard sthaniya",
                "BA-1-PA-1100",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_missing_bj.status(), StatusCode::BAD_REQUEST);
        let err_bj: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_missing_bj.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(err_bj.error.details[0].contains("2083-01 (2083 Baisakh)"));
        assert!(err_bj.error.details[0].contains("2083-02 (2083 Jestha)"));

        // Clear Baisakh, Jestha, Asar (2083-01..2083-03) and Shrawan..Mangsir (2083-04..2083-08) in out-of-order contiguous bundle
        let resp_clear_gap = create_bill(
            web::Json(make_counter_bill(
                &[
                    "2083-08", "2083-03", "2083-01", "2083-05", "2083-02", "2083-06", "2083-04",
                    "2083-07",
                ],
                "2026-12-01",
                "Loadboard sthaniya",
                "BA-1-PA-1100",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_clear_gap.status(), StatusCode::CREATED);
        let clear_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_clear_gap.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        let clear_bill_id = clear_bill.id.unwrap();

        // 5. Via VehicleHistoryResource transitioned plate (Province-3-01-PA-2200), Magh (2083-10) now succeeds sequentially!
        let resp_magh = create_bill(
            web::Json(make_counter_bill(
                &["2083-10"],
                "2027-01-17",
                "Loadboard sthaniya",
                "Province-3-01-PA-2200",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_magh.status(), StatusCode::CREATED);

        // 6. Soft-deleting `clear_bill_id` re-opens missing months -> Falgun (2083-11) is now blocked!
        let resp_del = delete_bill(
            web::Path::from(clear_bill_id),
            actix_web::test::TestRequest::delete().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_del.status(), StatusCode::OK);

        let resp_falgun_blocked = create_bill(
            web::Json(make_counter_bill(
                &["2083-11"],
                "2027-02-15",
                "Loadboard sthaniya",
                "Province-3-01-PA-2200",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_falgun_blocked.status(), StatusCode::BAD_REQUEST);

        // ?forced=1 still allows overriding Falgun
        let resp_falgun_forced = create_bill(
            web::Json(make_counter_bill(
                &["2083-11"],
                "2027-02-15",
                "Loadboard sthaniya",
                "Province-3-01-PA-2200",
            )),
            actix_web::test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=1")
                .to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_falgun_forced.status(), StatusCode::CREATED);

        // 7. Cross-branch isolation: "Other Branch" starts fresh from 2083-04 independently
        let resp_other_branch = create_bill(
            web::Json(make_counter_bill(
                &["2083-04"],
                "2026-08-01",
                "Other Branch",
                "BA-1-PA-1100",
            )),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_other_branch.status(), StatusCode::CREATED);

        // 8. Annual FEE-02 unaffected without previous months
        let annual_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-12-20",
                "fiscalYear": "2083/84",
                "total": 500.0,
                "paymentMethod": "CASH",
                "vehicle": { "id": "VH-SEQ-1", "vehicleNumber": "BA-1-PA-1100" },
                "items": [
                    { "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "FEE-02", "periodId": "2083/84" }
                ]
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        let resp_annual = create_bill(
            web::Json(annual_bill),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_annual.status(), StatusCode::CREATED);

        // 9. Counter bill using `periodStart` + `billingMonths` enforces sequence too
        s_data.cache.write().await.write(
            ResourceName::VehicleResource,
            9102,
            DatabaseResource {
                id: Some(9102),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "VH-SEQ-PS",
                    "VehicleNumber": "BA-2-PA-2200",
                    "SanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let counter_ps_skip = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-11-10",
                "periodStart": "2083-06-01",
                "billingMonths": 2,
                "total": 4000.0,
                "paymentMethod": "CASH",
                "vehicle": { "id": "VH-SEQ-PS", "vehicleNumber": "BA-2-PA-2200" },
                "items": [{ "title": "Monthly", "amount": 4000.0, "ruleId": "FEE-01" }]
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        let resp_ps_block = create_bill(
            web::Json(counter_ps_skip.clone()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ps_block.status(), StatusCode::BAD_REQUEST);
        let resp_ps_forced = create_bill(
            web::Json(counter_ps_skip),
            actix_web::test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .to_http_request(),
            s_data,
        )
        .await;
        assert_eq!(resp_ps_forced.status(), StatusCode::CREATED);
    }

    #[actix_web::test]
    async fn test_billing_details_excludes_counter_paid_durations_history_aliases_and_unrelated_fees() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);

        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::SettingResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "schemaVersion": 1,
                        "fiscalYear": { "activeFiscalYears": ["2082/2083"] },
                        "billing": {
                            "arrears": {
                                "monthlyPaid": {
                                    "enabled": true,
                                    "fiscalYear": "2082/83",
                                    "billingRuleId": "45",
                                    "feeHeadId": "148"
                                },
                                "paidExpired": {
                                    "enabled": true,
                                    "billingRuleId": "5"
                                }
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                45,
                DatabaseResource {
                    id: Some(45),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "id": "45",
                        "name": "Sadahitkosh Monthly",
                        "feeHeadId": "148",
                        "billingPeriodType": "MONTH",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                35998,
                DatabaseResource {
                    id: Some(35998),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": "35998",
                        "VehicleNumber": "Province-4-23-45-GA-3321",
                        "VehicleType": "Tipper 10 wheeler 25 ton",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Akmar Khatun Dhuniya", "Phone": "9806911612" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // VehicleHistoryResource linking old plate "Ga Pra-23-45-GA-3320" -> new plate "Province-4-23-45-GA-3321"
            let mut chain = crate::vehicle_history::VehicleHistoryChain::new("VHIST-35998".to_string());
            let old_s = serde_json::json!({ "VehicleId": "35998", "VehicleNumber": "Ga Pra-23-45-GA-3320" });
            let new_s = serde_json::json!({ "VehicleId": "35998", "VehicleNumber": "Province-4-23-45-GA-3321" });
            chain.prepend_node(
                crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                Some(35998),
                Some(&old_s),
                Some(&new_s),
                None,
                None,
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                35998,
                DatabaseResource {
                    id: Some(35998),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(chain.to_json_value()),
                    external_content: None,
                    sangh_branch: None,
                },
            );

            // 1. Accident insurance bill -> must NOT mark FEE-01 or FEE-02 paid!
            cache.write(
                ResourceName::BillResource,
                37,
                DatabaseResource {
                    id: Some(37),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "receiptNumber": "REC-000037",
                        "billingDate": "2026-11-01",
                        "fiscalYear": "2082/2083",
                        "paymentMethod": "नगद",
                        "status": "PAID",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": "35998", "vehicleNumber": "Province-4-23-45-GA-3321" },
                        "items": [{ "title": "यातायात मजदुर दुर्घटना बिमा", "amount": 1000.0, "ruleId": "1" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 2. Counter membership renewal bill -> MUST mark FEE-02 paid
            cache.write(
                ResourceName::BillResource,
                34,
                DatabaseResource {
                    id: Some(34),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "receiptNumber": "MAIN.034",
                        "billingDate": "2025-09-01",
                        "periodEnd": "2026-07-16",
                        "fiscalYear": "2082/2083",
                        "paymentMethod": "नगद",
                        "status": "PAID",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": "35998", "vehicleNumber": "Province-4-23-45-GA-3321" },
                        "items": [
                            { "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "5" },
                            { "title": "यातायात मजदुर दुर्घटना बिमा", "amount": 1000.0, "ruleId": "2" }
                        ]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 3. Counter monthly bill under OLD plate + integer vehicle.id + SettingResource monthlyPaid ruleId "45"
            //    covering 2082-04..2082-06 ("2082-04-01" .. "2082-06-30")
            cache.write(
                ResourceName::BillResource,
                330,
                DatabaseResource {
                    id: Some(330),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "receiptNumber": "MAIN.330",
                        "billingDate": "2025-07-20",
                        "periodStart": "2082-04-01",
                        "periodEnd": "2082-06-30",
                        "billingMonths": 3,
                        "fiscalYear": "2082/2083",
                        "paymentMethod": "CASH",
                        "status": "PAID",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": 999999, "vehicleNumber": "Ga Pra-23-45-GA-3320" },
                        "items": [{ "title": "Monthly Levy", "amount": 6000.0, "ruleId": "45" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 4. DELETED bill for 2082-07 & Other-branch bill for 2082-08 must be IGNORED
            cache.write(
                ResourceName::BillResource,
                331,
                DatabaseResource {
                    id: Some(331),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "status": "DELETED",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicle": { "id": "35998", "vehicleNumber": "Province-4-23-45-GA-3321" },
                        "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-07" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                332,
                DatabaseResource {
                    id: Some(332),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "status": "PAID",
                        "sanghBranch": "Other Branch",
                        "vehicle": { "id": "35998", "vehicleNumber": "Province-4-23-45-GA-3321" },
                        "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-08" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Other Branch".to_string()),
                },
            );
            // 5. Mark caches as loaded so test doesn't query dummy postgres on read_all
            for b in [
                ResourceName::BillResource,
                ResourceName::SettingResource,
                ResourceName::BillingRuleResource,
                ResourceName::VehicleHistoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        let resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "35998".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "Province-4-23-45-GA-3321".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(resp.into_body()).await.unwrap(),
        )
        .unwrap();

        let d = &parsed.data[0];
        // Months 2082-04, 2082-05, 2082-06 are excluded -> 9 unpaid months starting at 2082-07!
        assert_eq!(d.fees[0].periods.len(), 9);
        assert_eq!(d.fees[0].periods[0].period_id, "2082-07");
        assert!(!d.fees[0].periods.iter().any(|p| p.period_id == "2082-04" || p.period_id == "2082-05" || p.period_id == "2082-06"));
        // Yearly FEE-02 marked paid by BILL-34
        assert!(d.fees[1].periods.is_empty());

        // paymentHistory reports real billingPeriod & dueDate for BILL-330 instead of "2083-06" / "2026-10-31"
        let hist_330 = d
            .payment_history
            .iter()
            .find(|h| h.billing_id == "BILL-330")
            .expect("BILL-330 matched across VehicleHistoryResource");
        assert_eq!(hist_330.billing_period, "2082-04, 2082-05, 2082-06");
        assert_eq!(hist_330.due_date.as_deref(), Some("2082-06-30"));

        // Paying the first unpaid month returned by billing-details (2082-07) via Lodbod submit_vehicle_payment
        // MUST succeed sequentially WITHOUT ?forced=true because counter bill BILL-330 satisfied 2082-04..06!
        let next_pay_resp = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(SubmitVehiclePaymentRequest {
                lodbod_payment_reference_id: format!("LB-NEXT-07-{uniq}"),
                transaction_id: format!("ESW-NEXT-07-{uniq}"),
                payment_verified_by: "LODBOD".to_string(),
                payment_verified_at: "2025-10-20T12:00:00+05:45".to_string(),
                vehicle_id: "35998".to_string(),
                vehicle_number: "Province-4-23-45-GA-3321".to_string(),
                paid_amount: "2000.00".to_string(),
                currency: "NPR".to_string(),
                selected_fees: vec![SelectedFee {
                    fee_id: "FEE-01".to_string(),
                    fee_title: "Sadahitkosh Sulka".to_string(),
                    fiscal_year: "2082/2083".to_string(),
                    billing_period_type: "MONTH".to_string(),
                    amount: None,
                    periods: vec![SelectedFeePeriod {
                        period_id: "2082-07".to_string(),
                        amount: "2000.00".to_string(),
                    }],
                }],
                sangh_branch: Some("Loadboard sthaniya".to_string()),
                payment_method: None,
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(next_pay_resp.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(next_pay_resp.into_body()).await.unwrap();

        // Now billing-details should start unpaid at 2082-08 (8 months left)!
        let resp_after = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "35998".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "Province-4-23-45-GA-3321".to_string(),
                }],
            }),
            s_data,
        )
        .await;
        assert_eq!(resp_after.status(), StatusCode::OK);
        let parsed_after: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_after.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(parsed_after.data[0].fees[0].periods.len(), 8);
        assert_eq!(parsed_after.data[0].fees[0].periods[0].period_id, "2082-08");
    }

    #[actix_web::test]
    async fn test_repair_bill_guardrails_archive_and_inplace_update() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use crate::auth::create_jwt_with_tenant_context;
        use crate::middleware::AuthMiddleware;
        use crate::permissions::{
            default_admin_policy, default_cashier_policy, RolePermissionResource,
        };
        use crate::roles::Roles;
        use actix_web::{test as actix_test, App};
        use serde_json::json;

        let tenant_a = "Loadboard sthaniya";
        let tenant_b = "Pokhara Sangh";
        let mut mock_db = MockDbState::default();

        let original_bill_inner = json!({
            "receiptNumber": "LB-01.524",
            "status": "PAID",
            "paymentMethod": "नगद",
            "billingDate": "2026-12-13",
            "periodStart": "2026-12-13",
            "periodEnd": "2027-02-10",
            "billingMonths": 2,
            "fiscalYear": "2083/84",
            "billingType": "MEMBERSHIP",
            "sanghBranch": tenant_a,
            "discount": 0,
            "subtotal": 2000,
            "vatAmount": 260,
            "vatRatePct": 13,
            "vatBillingEntityIds": ["10"],
            "total": 2260,
            "branch": {
                "id": "13",
                "name": "Mukhya sakha",
                "BranchCode": "LB-01"
            },
            "vehicle": {
                "id": "36071",
                "vehicleNumber": "Ko Pra-90-99-PHA-78",
                "ownerName": "Yuijan",
                "vehicleType": "Container 10 Wheeler 17 Ton"
            },
            "items": [
                {
                    "title": "नामसरी तथा नम्बर परीवर्तन वापत",
                    "amount": 2000,
                    "feeHeadId": "137",
                    "billingEntityId": "10"
                }
            ],
            "note": "original immutable note"
        });
        mock_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(524),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(original_bill_inner.clone()),
                external_content: Some(json!({ "source": "counter" })),
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        mock_db.seed(
            ResourceName::PermissionResource,
            RolePermissionResource {
                id: Some(1),
                resource_name: ResourceName::PermissionResource,
                inner_content: default_admin_policy("loadboard-sthaniya", Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );
        mock_db.seed(
            ResourceName::PermissionResource,
            RolePermissionResource {
                id: Some(2),
                resource_name: ResourceName::PermissionResource,
                inner_content: default_cashier_policy("loadboard-sthaniya", vec![13], Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );
        mock_db.seed(
            ResourceName::PermissionResource,
            RolePermissionResource {
                id: Some(3),
                resource_name: ResourceName::PermissionResource,
                inner_content: default_admin_policy("pokhara-sangh", Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );

        let (s_data, db_state) = create_mock_server_data_with_state(mock_db).await;
        crate::permissions::hydrate_role_policies(&s_data).await;
        crate::reports::sync_report_projection(&s_data, ResourceName::BillResource, 524, false)
            .await;

        let admin_a_tok = create_jwt_with_tenant_context(
            "admin@narayanisangh.com",
            &Roles::Admin,
            Some(22),
            Some("Admin".to_string()),
            Some("loadboard-sthaniya".to_string()),
            Some(tenant_a.to_string()),
        )
        .unwrap();
        let cashier_a_tok = create_jwt_with_tenant_context(
            "cashier@narayanisangh.com",
            &Roles::User,
            Some(23),
            Some("Cashier".to_string()),
            Some("loadboard-sthaniya".to_string()),
            Some(tenant_a.to_string()),
        )
        .unwrap();
        let admin_b_tok = create_jwt_with_tenant_context(
            "admin@pokhara.test",
            &Roles::Admin,
            Some(24),
            Some("Admin".to_string()),
            Some("pokhara-sangh".to_string()),
            Some(tenant_b.to_string()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/bills").service(
                        web::resource("/repair/{id}")
                            .route(web::put().to(repair_bill))
                            .wrap(AuthMiddleware::with_roles(&[
                                Roles::Admin,
                                Roles::Operator,
                                Roles::SuperAdmin,
                            ])),
                    ),
                )
                .service(
                    web::scope("/api/v1")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route("/read/{resource_name}/{id}", web::get().to(crate::actions::read))
                        .route(
                            "/delete/{resource_name}/{id}",
                            web::delete().to(crate::actions::delete),
                        ),
                ),
        )
        .await;

        // 1. Disallowed fields (e.g. status, vehicle, fiscalYear, total, periodStart) -> 400
        for bad_body in [
            json!({ "status": "CANCELLED", "reason": "fix" }),
            json!({ "paymentMethod": "eSewa", "total": 9999, "reason": "fix" }),
            json!({ "vehicle": { "vehicleNumber": "BA-1-PA-1" }, "reason": "fix" }),
            json!({ "periodStart": "2026-12-01", "reason": "fix" }),
            json!({ "inner_content": { "paymentMethod": "eSewa", "reason": "fix" }, "external_content": { "x": 1 } }),
            json!({ "id": 999, "inner_content": { "paymentMethod": "eSewa", "reason": "fix" } }),
        ] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::put()
                    .uri("/api/v1/bills/repair/524")
                    .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                    .set_json(bad_body)
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let body: Value = actix_test::read_body_json(resp).await;
            assert_eq!(body["error"]["code"], "UNALLOWED_REPAIR_FIELDS");
        }

        // Missing or blank reason -> 422 REASON_REQUIRED
        for no_reason in [
            json!({ "paymentMethod": "eSewa" }),
            json!({ "paymentMethod": "eSewa", "reason": "   " }),
            json!({ "note": "updated tippani" }),
        ] {
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::put()
                    .uri("/api/v1/bills/repair/524")
                    .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                    .set_json(no_reason)
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body: Value = actix_test::read_body_json(resp).await;
            assert_eq!(body["error"]["code"], "REASON_REQUIRED");
        }

        // Empty payload, periodEnd < periodStart, and invalid items -> 400
        let empty_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({}))
                .to_request(),
        )
        .await;
        assert_eq!(empty_resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            actix_test::read_body_json::<Value, _>(empty_resp).await["error"]["code"],
            "EMPTY_REPAIR_PAYLOAD"
        );

        let reason_only_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({ "reason": "only reason no field" }))
                .to_request(),
        )
        .await;
        assert_eq!(reason_only_resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            actix_test::read_body_json::<Value, _>(reason_only_resp).await["error"]["code"],
            "EMPTY_REPAIR_PAYLOAD"
        );

        let bad_period_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({ "periodEnd": "2026-12-01", "reason": "fix period" }))
                .to_request(),
        )
        .await;
        assert_eq!(bad_period_resp.status(), StatusCode::BAD_REQUEST);

        let bad_items_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({ "items": [], "reason": "fix items" }))
                .to_request(),
        )
        .await;
        assert_eq!(bad_items_resp.status(), StatusCode::BAD_REQUEST);

        // Unauthorized role (Cashier) and cross-tenant Admin -> 403
        assert!(actix_test::try_call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {cashier_a_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "fix" }))
                .to_request(),
        )
        .await
        .is_err());

        let cross_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {admin_b_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "fix" }))
                .to_request(),
        )
        .await;
        assert_eq!(cross_resp.status(), StatusCode::FORBIDDEN);

        // Missing bill -> 404
        let missing_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/999999")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(json!({ "paymentMethod": "eSewa", "reason": "fix" }))
                .to_request(),
        )
        .await;
        assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

        // Ensure zero ArchivedBillResource created during rejected calls
        {
            let guard = db_state.lock().await;
            assert!(guard
                .tables
                .get("archivedbillresource")
                .is_none_or(|rows| rows.is_empty()));
        }

        // 2. Valid repair updating paymentMethod, billingDate, periodEnd, items, and note with compulsory reason
        let repair_payload = json!({
            "paymentMethod": "eSewa",
            "billingDate": "2026-12-14",
            "periodEnd": "2027-03-12",
            "note": "updated tippani note",
            "reason": "Corrected payment method, amount, and note",
            "items": [
                {
                    "title": "नामसरी तथा नम्बर परीवर्तन वापत (Repaired)",
                    "amount": 3000,
                    "feeHeadId": "137",
                    "billingEntityId": "10"
                }
            ]
        });
        let ok_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::put()
                .uri("/api/v1/bills/repair/524")
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .set_json(repair_payload)
                .to_request(),
        )
        .await;
        assert_eq!(ok_resp.status(), StatusCode::OK);
        let ok_json: Value = actix_test::read_body_json(ok_resp).await;
        assert_eq!(ok_json["success"], true);
        assert_eq!(ok_json["billId"], 524);
        assert_eq!(ok_json["reason"], "Corrected payment method, amount, and note");
        let archived_id = ok_json["archivedBillId"].as_i64().unwrap() as i32;
        assert_eq!(
            ok_json["changedFields"],
            json!(["paymentMethod", "billingDate", "periodEnd", "items", "note"])
        );

        // Original BillResource updated in place (same ID, NOT soft-deleted/amended, untouched fields preserved)
        {
            let guard = db_state.lock().await;
            let live_bills = guard.tables.get("billresource").unwrap();
            assert_eq!(live_bills.len(), 1);
            let live_inner = live_bills[0].inner_content.as_ref().unwrap();
            assert_eq!(live_bills[0].id, Some(524));
            assert_eq!(live_inner["status"], "PAID");
            assert_eq!(live_inner["paymentMethod"], "eSewa");
            assert_eq!(live_inner["billingDate"], "2026-12-14");
            assert_eq!(live_inner["periodEnd"], "2027-03-12");
            assert_eq!(live_inner["subtotal"], 3000);
            assert_eq!(live_inner["vatAmount"], 390);
            assert_eq!(live_inner["total"], 3390);
            assert_eq!(live_inner["periodStart"], "2026-12-13");
            assert_eq!(live_inner["receiptNumber"], "LB-01.524");
            assert_eq!(live_inner["note"], "updated tippani note");
            assert_eq!(live_inner["vehicle"]["vehicleNumber"], "Ko Pra-90-99-PHA-78");
            assert!(live_inner.get("receiptPdf").is_none());
            assert!(live_inner.get("receiptUrl").is_none());
            let hist = live_inner["auditHistory"].as_array().unwrap();
            assert_eq!(hist.last().unwrap()["action"], "REPAIRED");
            assert_eq!(
                hist.last().unwrap()["reason"],
                "Corrected payment method, amount, and note"
            );

            // ArchivedBillResource has the exact untouched pre-repair snapshot
            let archived_rows = guard.tables.get("archivedbillresource").unwrap();
            assert_eq!(archived_rows.len(), 1);
            assert_eq!(archived_rows[0].id, Some(archived_id));
            assert_eq!(archived_rows[0].inner_content.as_ref().unwrap(), &original_bill_inner);
            let ext = archived_rows[0].external_content.as_ref().unwrap();
            assert_eq!(ext["originalBillId"], 524);
            assert_eq!(ext["archiveAction"], "BILL_REPAIR");
            assert_eq!(ext["reason"], "Corrected payment method, amount, and note");
            assert_eq!(ext["archivedBy"], "admin@narayanisangh.com");
        }

        // Report index reflects repaired bill totals & paymentMethod
        {
            let cache = s_data.cache.read().await;
            let proj = cache
                .report_index
                .receipts
                .get(&524)
                .expect("repaired bill in report index");
            assert_eq!(proj.payment_method, "eSewa");
            assert_eq!(proj.total_amount, 3390.0);
            assert_eq!(proj.billing_date_str, "2026-12-14");
        }

        // ArchivedBillResource is readable via generic read and protected against generic delete
        let read_arch_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::get()
                .uri(&format!("/api/v1/read/ArchivedBillResource/{archived_id}"))
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(read_arch_resp.status(), StatusCode::OK);
        let read_arch_json: Value = actix_test::read_body_json(read_arch_resp).await;
        assert_eq!(read_arch_json["inner_content"], original_bill_inner);

        let del_arch_resp = actix_test::call_service(
            &app,
            actix_test::TestRequest::delete()
                .uri(&format!("/api/v1/delete/ArchivedBillResource/{archived_id}"))
                .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                .to_request(),
        )
        .await;
        assert_eq!(del_arch_resp.status(), StatusCode::FORBIDDEN);

        // 3. Reject repairing non-PAID bills (CANCELLED / DELETED / AMENDED / ROLLED_BACK) -> 409
        for non_paid_status in ["CANCELLED", "DELETED", "AMENDED", "ROLLED_BACK"] {
            let mut non_paid_inner = original_bill_inner.clone();
            non_paid_inner["status"] = json!(non_paid_status);
            let res = DatabaseResource {
                id: Some(524),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(non_paid_inner),
                external_content: Some(json!({ "source": "counter" })),
                sangh_branch: Some(tenant_a.to_string()),
            };
            s_data.cache.write().await.write(ResourceName::BillResource, 524, res);
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::put()
                    .uri("/api/v1/bills/repair/524")
                    .insert_header(("Authorization", format!("Bearer {admin_a_tok}")))
                    .set_json(json!({ "note": "should fail", "reason": "attempt on non-paid" }))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "status={non_paid_status}");
            let body: Value = actix_test::read_body_json(resp).await;
            assert_eq!(body["error"]["code"], "BILL_NOT_REPAIRABLE");
        }
    }

    #[actix_web::test]
    async fn test_bill_receipt_counter_scoped_per_tenant_branch_and_billing_entity_using_mock_db() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use crate::roles::Roles;
        use crate::auth::create_jwt_with_tenant_context;
        use crate::middleware::AuthMiddleware;
        use actix_web::{test as actix_test, App};
        use serde_json::json;

        let mut state = MockDbState::default();
        let tenant_1 = "Loadboard sthaniya";
        let tenant_2 = "Pokhara sangh";

        // Settings for Tenant 1 & Tenant 2 (active FY 2083/84)
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "LB",
                    "sanghBranch": tenant_1,
                    "fiscalYear": {
                        "activeFiscalYears": ["2083/2084"],
                        "billingAccess": {
                            "nextYear": { "fiscalYear": "2084/85", "status": "OPEN" }
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some(tenant_1.to_string()),
            },
        );
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": "PKR",
                    "sanghBranch": tenant_2,
                    "fiscalYear": { "activeFiscalYears": ["2083/2084"] }
                })),
                external_content: None,
                sangh_branch: Some(tenant_2.to_string()),
            },
        );

        // Branches: Tenant 1 has MAIN (id=1, entity 10), BR2 (id=2, entity 10), BR3 (id=3, entity 10).
        // Tenant 2 also has MAIN (id=4, entity 10).
        for (bid, code, name, entity_id, sangh) in [
            (1, "MAIN", "Main Branch", 10, tenant_1),
            (2, "BR2", "Second Branch", 10, tenant_1),
            (3, "BR3", "Third Branch", 10, tenant_1),
            (4, "MAIN", "Pokhara Main", 10, tenant_2),
        ] {
            state.seed(
                ResourceName::BranchResource,
                DatabaseResource {
                    id: Some(bid),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(json!({
                        "code": code,
                        "name": name,
                        "status": "ACTIVE",
                        "sanghBranch": sangh,
                        "billingEntityIds": [entity_id]
                    })),
                    external_content: None,
                    sangh_branch: Some(sangh.to_string()),
                },
            );
        }

        // Seed vehicles in Tenant 1 & Tenant 2
        for (db_id, vid, plate, sangh) in [
            (1, 5001, "BA-1-KHA-5001", tenant_1),
            (2, 5002, "BA-1-KHA-5002", tenant_1),
            (3, 5003, "BA-1-KHA-5003", tenant_1),
            (4, 6001, "GA-1-KHA-6001", tenant_2),
        ] {
            state.seed(
                ResourceName::VehicleResource,
                DatabaseResource {
                    id: Some(db_id),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(json!({
                        "VehicleId": vid,
                        "VehicleNumber": plate,
                        "NormalizedVehicleNumber": plate,
                        "VehicleType": "Truck",
                        "sanghBranch": sangh,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Test Owner", "Phone": "9800000001", "SanghBranch": sangh }]
                    })),
                    external_content: None,
                    sangh_branch: Some(sangh.to_string()),
                },
            );
        }

        let (s_data, db_state) = create_mock_server_data_with_state(state).await;
        s_data.cache.write().await.load_from_db(&s_data.db).await;

        let admin_t1_tok = create_jwt_with_tenant_context(
            "admin@loadboard.test",
            &Roles::Admin,
            Some(10),
            Some("Admin".to_string()),
            Some("loadboard-sthaniya".to_string()),
            Some(tenant_1.to_string()),
        )
        .unwrap();
        let admin_t2_tok = create_jwt_with_tenant_context(
            "admin@pokhara.test",
            &Roles::Admin,
            Some(20),
            Some("Admin".to_string()),
            Some("pokhara-sangh".to_string()),
            Some(tenant_2.to_string()),
        )
        .unwrap();

        let app = actix_test::init_service(
            App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/v1/bills").service(
                        web::resource("/create")
                            .route(web::post().to(create_bill))
                            .wrap(AuthMiddleware::with_roles(&[
                                Roles::User,
                                Roles::Admin,
                                Roles::Operator,
                                Roles::SuperAdmin,
                            ])),
                    ),
                )
                .service(
                    web::scope("/api/v1")
                        .wrap(AuthMiddleware::with_roles(&[
                            Roles::User,
                            Roles::Admin,
                            Roles::Operator,
                            Roles::SuperAdmin,
                        ]))
                        .route(
                            "/create/{resource_name}",
                            web::post().to(crate::actions::write),
                        ),
                ),
        )
        .await;

        let make_bill = |vid: &str, vnum: &str, sangh: &str, branch: Value, entity_id: &str, date: &str, client_rcp: Option<&str>| {
            let mut inner = json!({
                "sanghBranch": sangh,
                "billingDate": date,
                "fiscalYear": "2083/84",
                "paymentMethod": "CASH",
                "status": "PAID",
                "total": 500,
                "branch": branch,
                "vehicle": { "id": vid, "vehicleNumber": vnum },
                "items": [{ "title": "Renewal Fee", "amount": 500, "ruleId": "10", "billingEntityId": entity_id }]
            });
            if let Some(rcp) = client_rcp {
                inner["receiptNumber"] = Value::String(rcp.to_string());
            }
            DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(inner),
                external_content: None,
                sangh_branch: Some(sangh.to_string()),
            }
        };

        // 1. Tenant 1, Branch MAIN (id=1), BillingEntity 10 -> starts at MAIN.1, then MAIN.2 (even if client passed MAIN.999)
        let r1 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5001",
                    "BA-1-KHA-5001",
                    tenant_1,
                    json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN" }),
                    "10",
                    "2026-10-01",
                    Some("MAIN.999"),
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r1.status(), StatusCode::CREATED);
        let j1: Value = actix_test::read_body_json(r1).await;
        assert_eq!(j1["inner_content"]["receiptNumber"], "MAIN.1");

        let r2 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5002",
                    "BA-1-KHA-5002",
                    tenant_1,
                    json!({ "id": "1", "name": "Main Branch" }),
                    "10",
                    "2026-10-02",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r2.status(), StatusCode::CREATED);
        let j2: Value = actix_test::read_body_json(r2).await;
        assert_eq!(j2["inner_content"]["receiptNumber"], "MAIN.2");

        // 2. Duplicate bill is rejected -> must NOT burn counter (MAIN.3 stays unused)
        let r_dup = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5002",
                    "BA-1-KHA-5002",
                    tenant_1,
                    json!({ "id": "1", "name": "Main Branch" }),
                    "10",
                    "2026-10-02",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_dup.status(), StatusCode::CONFLICT);

        // 3. New Branch BR2 in SAME Tenant 1 with SAME BillingEntity 10 -> starts fresh at BR2.1, BR2.2!
        let r_br2_1 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5001",
                    "BA-1-KHA-5001",
                    tenant_1,
                    json!({ "id": "2", "name": "Second Branch", "BranchCode": "BR2" }),
                    "10",
                    "2026-10-03",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_br2_1.status(), StatusCode::CREATED);
        let j_br2_1: Value = actix_test::read_body_json(r_br2_1).await;
        assert_eq!(j_br2_1["inner_content"]["receiptNumber"], "BR2.1");

        // Also test generic POST /api/v1/create/BillResource continues BR2 Entity 10 at BR2.2
        let r_br2_2 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/create/BillResource")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5003",
                    "BA-1-KHA-5003",
                    tenant_1,
                    json!({ "id": "2", "name": "Second Branch" }),
                    "10",
                    "2026-10-04",
                    Some("WRONG.888"),
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_br2_2.status(), StatusCode::OK);
        let j_br2_2: Value = actix_test::read_body_json(r_br2_2).await;
        assert_eq!(j_br2_2["inner_content"]["receiptNumber"], "BR2.2");

        // 4. Different BillingEntity (20) inside Tenant 1 Branch MAIN -> starts fresh at MAIN.1, MAIN.2!
        let r_be20_1 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5001",
                    "BA-1-KHA-5001",
                    tenant_1,
                    json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN" }),
                    "20",
                    "2026-10-05",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_be20_1.status(), StatusCode::CREATED);
        let j_be20_1: Value = actix_test::read_body_json(r_be20_1).await;
        assert_eq!(j_be20_1["inner_content"]["receiptNumber"], "MAIN.1");

        // 5. Tenant 2, SAME branch code MAIN & SAME BillingEntity 10 -> isolated, starts fresh at MAIN.1!
        let r_t2 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t2_tok}")))
                .set_json(make_bill(
                    "6001",
                    "GA-1-KHA-6001",
                    tenant_2,
                    json!({ "id": "4", "name": "Pokhara Main", "BranchCode": "MAIN" }),
                    "10",
                    "2026-10-06",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_t2.status(), StatusCode::CREATED);
        let j_t2: Value = actix_test::read_body_json(r_t2).await;
        assert_eq!(j_t2["inner_content"]["receiptNumber"], "MAIN.1");

        // 6. Seed historical bill MAIN.50 in Tenant 1 Branch MAIN BillingEntity 10 -> next bill in
        //    (Tenant 1, MAIN, 10) becomes MAIN.51, while a new branch BR3 in Tenant 1 starts at BR3.1!
        {
            let hist_bill = DatabaseResource {
                id: Some(900),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "sanghBranch": tenant_1,
                    "billingDate": "2026-10-07",
                    "fiscalYear": "2083/84",
                    "receiptNumber": "MAIN.50",
                    "paymentMethod": "CASH",
                    "status": "PAID",
                    "total": 500,
                    "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                    "vehicle": { "id": "5001", "vehicleNumber": "BA-1-KHA-5001" },
                    "items": [{ "title": "Historical Fee", "amount": 500, "ruleId": "10", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_1.to_string()),
            };
            s_data
                .cache
                .write()
                .await
                .write(ResourceName::BillResource, 900, hist_bill);
        }

        let r_main_after_hist = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5003",
                    "BA-1-KHA-5003",
                    tenant_1,
                    json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN" }),
                    "10",
                    "2026-10-08",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_main_after_hist.status(), StatusCode::CREATED);
        let j_main_after_hist: Value = actix_test::read_body_json(r_main_after_hist).await;
        assert_eq!(j_main_after_hist["inner_content"]["receiptNumber"], "MAIN.51");

        let r_br3 = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(make_bill(
                    "5001",
                    "BA-1-KHA-5001",
                    tenant_1,
                    json!({ "id": "3", "name": "Third Branch", "BranchCode": "BR3" }),
                    "10",
                    "2026-10-09",
                    None,
                ))
                .to_request(),
        )
        .await;
        assert_eq!(r_br3.status(), StatusCode::CREATED);
        let j_br3: Value = actix_test::read_body_json(r_br3).await;
        assert_eq!(j_br3["inner_content"]["receiptNumber"], "BR3.1");

        // 7. New fiscal year (2084/85) in SAME Tenant 1, Branch MAIN, BillingEntity 10 -> starts fresh at MAIN.1!
        let mut next_fy_bill = make_bill(
            "5001",
            "BA-1-KHA-5001",
            tenant_1,
            json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN" }),
            "10",
            "2027-10-01",
            None,
        );
        if let Some(obj) = next_fy_bill.inner_content.as_mut().and_then(Value::as_object_mut) {
            obj.insert("fiscalYear".to_string(), Value::String("2084/85".to_string()));
        }
        let r_fy_next = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_t1_tok}")))
                .set_json(next_fy_bill)
                .to_request(),
        )
        .await;
        assert_eq!(r_fy_next.status(), StatusCode::CREATED);
        let j_fy_next: Value = actix_test::read_body_json(r_fy_next).await;
        assert_eq!(j_fy_next["inner_content"]["receiptNumber"], "MAIN.1");

        // Verify exact sequence state stored inside MockDbState
        let guard = db_state.lock().await;
        assert_eq!(
            guard.bill_receipt_sequences.get(&(
                "loadboard-sthaniya".to_string(),
                "MAIN".to_string(),
                "10".to_string(),
                "2083/84".to_string(),
            )),
            Some(&51)
        );
        assert_eq!(
            guard.bill_receipt_sequences.get(&(
                "loadboard-sthaniya".to_string(),
                "MAIN".to_string(),
                "10".to_string(),
                "2084/85".to_string(),
            )),
            Some(&1)
        );
        assert_eq!(
            guard.bill_receipt_sequences.get(&(
                "loadboard-sthaniya".to_string(),
                "MAIN".to_string(),
                "20".to_string(),
                "2083/84".to_string(),
            )),
            Some(&1)
        );
        assert_eq!(
            guard.bill_receipt_sequences.get(&(
                "loadboard-sthaniya".to_string(),
                "BR2".to_string(),
                "10".to_string(),
                "2083/84".to_string(),
            )),
            Some(&2)
        );
        assert_eq!(
            guard.bill_receipt_sequences.get(&(
                "loadboard-sthaniya".to_string(),
                "BR3".to_string(),
                "10".to_string(),
                "2083/84".to_string(),
            )),
            Some(&1)
        );
        assert_eq!(
            guard.bill_receipt_sequences.get(&(
                "pokhara-sangh".to_string(),
                "MAIN".to_string(),
                "10".to_string(),
                "2083/84".to_string(),
            )),
            Some(&1)
        );
    }

    #[actix_web::test]
    async fn test_get_vehicle_billing_details_shows_all_vehicle_type_and_common_fees() {
        let s_data = create_mock_server_data().await;
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::SettingResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "schemaVersion": 1,
                        "fiscalYear": { "activeFiscalYears": ["2083/2084"] },
                        "billing": {
                            "arrears": {
                                "monthlyPaid": {
                                    "enabled": true,
                                    "fiscalYear": "2083/84",
                                    "billingRuleId": "201",
                                    "feeHeadId": "2001"
                                },
                                "paidExpired": {
                                    "enabled": true,
                                    "billingRuleId": "202"
                                }
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );

            // Seed VehicleCategoryResource mappings for Bus and Tipper
            cache.write(
                ResourceName::VehicleCategoryResource,
                7,
                DatabaseResource {
                    id: Some(7),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(serde_json::json!({
                        "category_name": "Bus",
                        "vehicle_types": ["Bus 27 seater"],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleCategoryResource,
                6,
                DatabaseResource {
                    id: Some(6),
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(serde_json::json!({
                        "category_name": "Tipper and Truck",
                        "vehicle_types": ["Tipper 10 wheeler 25 ton"],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );

            // Seed COMMON rules + category-specific rules + direct vehicleType rule
            cache.write(
                ResourceName::BillingRuleResource,
                201,
                DatabaseResource {
                    id: Some(201),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "scope": "COMMON",
                        "code": "FEE-01",
                        "amount": 2000,
                        "period": "MONTH",
                        "billingPeriodType": "MONTH",
                        "fiscalYear": "2083/84",
                        "displayOrder": 1,
                        "status": "ACTIVE",
                        "feeHeadId": "2001",
                        "feeHead": { "id": 2001, "name": "Sadahitkosh Sulka" },
                        "resourceType": "BILLING_RULE",
                        "sanghBranch": "Loadboard sthaniya",
                        "vehicleCategoryId": null
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                202,
                DatabaseResource {
                    id: Some(202),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "scope": "COMMON",
                        "code": "FEE-02",
                        "amount": 500,
                        "period": "YEAR",
                        "billingPeriodType": "YEAR",
                        "fiscalYear": "2083/84",
                        "displayOrder": 2,
                        "status": "ACTIVE",
                        "feeHead": { "id": 2002, "name": "सदस्यता नविकरण शूल्क" },
                        "resourceType": "BILLING_RULE",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                203,
                DatabaseResource {
                    id: Some(203),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "scope": "COMMON",
                        "amount": 100,
                        "period": null,
                        "validity": "SAME_DAY",
                        "frequency": "ONE_TIME",
                        "fiscalYear": "2083/84",
                        "displayOrder": 3,
                        "status": "ACTIVE",
                        "feeHead": { "id": 2003, "name": "Bilamba Bapat" },
                        "resourceType": "BILLING_RULE",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                204,
                DatabaseResource {
                    id: Some(204),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "scope": "VEHICLE_CATEGORY",
                        "amount": 1500,
                        "period": "MONTH",
                        "billingPeriodType": "MONTH",
                        "fiscalYear": "2083/84",
                        "displayOrder": 4,
                        "status": "ACTIVE",
                        "feeHead": { "id": 2004, "name": "Bus Route Levy" },
                        "feeHeadId": "2004",
                        "resourceType": "BILLING_RULE",
                        "vehicleCategoryId": 7,
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                205,
                DatabaseResource {
                    id: Some(205),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "scope": "VEHICLE_CATEGORY",
                        "amount": 2500,
                        "period": "YEAR",
                        "billingPeriodType": "YEAR",
                        "fiscalYear": "2083/84",
                        "displayOrder": 4,
                        "status": "ACTIVE",
                        "feeHead": { "id": 2005, "name": "Tipper Heavy Axle Fee" },
                        "feeHeadId": "2005",
                        "resourceType": "BILLING_RULE",
                        "vehicleCategoryId": 6,
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );

            // Seed two eligible vehicles (Bus & Tipper) + one paid bill for Bus's 2083-04 Bus Route Levy
            cache.write(
                ResourceName::VehicleResource,
                36064,
                DatabaseResource {
                    id: Some(36064),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 36064,
                        "VehicleNumber": "Ga Pra-12-12-GHA-1223",
                        "VehicleType": "Bus 27 seater ",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Bus Owner", "Phone": "9856300000" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                35997,
                DatabaseResource {
                    id: Some(35997),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 35997,
                        "VehicleNumber": "Province-4-23-45-GA-3321",
                        "VehicleType": "Tipper 10 wheeler 25 ton ",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Tipper Owner", "Phone": "9806911612" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillResource,
                881,
                DatabaseResource {
                    id: Some(881),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "status": "PAID",
                        "sanghBranch": "Loadboard sthaniya",
                        "billingDate": "2026-07-22",
                        "fiscalYear": "2083/84",
                        "receiptNumber": "MAIN.881",
                        "paymentMethod": "CASH",
                        "vehicle": { "id": "36064", "vehicleNumber": "Ga Pra-12-12-GHA-1223" },
                        "items": [{
                            "title": "Bus Route Levy",
                            "amount": 1500.0,
                            "ruleId": "204",
                            "feeHeadId": "2004",
                            "periodId": "2083-04"
                        }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            for b in [
                ResourceName::BillResource,
                ResourceName::SettingResource,
                ResourceName::BillingRuleResource,
                ResourceName::VehicleCategoryResource,
                ResourceName::VehicleHistoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        let resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![
                    LodbodVehicleQuery {
                        vehicle_id: "36064".to_string(),
                        sthaniya_branch: "Loadboard sthaniya".to_string(),
                        vehicle_number: "Ga Pra-12-12-GHA-1223".to_string(),
                    },
                    LodbodVehicleQuery {
                        vehicle_id: "35997".to_string(),
                        sthaniya_branch: "Loadboard sthaniya".to_string(),
                        vehicle_number: "Province-4-23-45-GA-3321".to_string(),
                    },
                ],
            }),
            s_data,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let parsed: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(parsed.data.len(), 2);

        // Bus gets 3 COMMON + Bus Route Levy (4 fees), NOT Tipper Heavy Axle Fee
        let bus = &parsed.data[0];
        let bus_titles: Vec<&str> = bus.fees.iter().map(|f| f.fee_title.as_str()).collect();
        assert_eq!(
            bus_titles,
            vec![
                "Sadahitkosh Sulka",
                "सदस्यता नविकरण शूल्क",
                "Bilamba Bapat",
                "Bus Route Levy",
            ]
        );
        assert_eq!(bus.fees[0].periods.len(), 12); // Sadahitkosh still all 12 unpaid
        assert_eq!(bus.fees[3].periods.len(), 11); // Bus Route Levy 2083-04 removed
        assert!(!bus.fees[3].periods.iter().any(|p| p.period_id == "2083-04"));
        assert_eq!(
            bus.fees[0].vehicle_details.as_ref().and_then(|v| v["vehicleCategory"].as_str()),
            Some("Bus")
        );

        // Tipper gets 3 COMMON + Tipper Heavy Axle Fee (4 fees), NOT Bus Route Levy
        let tipper = &parsed.data[1];
        let tipper_titles: Vec<&str> = tipper.fees.iter().map(|f| f.fee_title.as_str()).collect();
        assert_eq!(
            tipper_titles,
            vec![
                "Sadahitkosh Sulka",
                "सदस्यता नविकरण शूल्क",
                "Bilamba Bapat",
                "Tipper Heavy Axle Fee",
            ]
        );
        assert_eq!(tipper.fees[3].amount, "2500.00");
        assert_eq!(tipper.fees[3].billing_period_type, "YEAR");
        assert_eq!(tipper.fees[3].periods.len(), 1);
        assert_eq!(
            tipper.fees[0].vehicle_details.as_ref().and_then(|v| v["vehicleCategory"].as_str()),
            Some("Tipper and Truck")
        );
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_blocks_blacklisted_vehicles() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);

        {
            let mut cache = s_data.cache.write().await;
            // 1. Metadata blacklisted
            cache.write(
                ResourceName::VehicleResource,
                91001,
                DatabaseResource {
                    id: Some(91001),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 91001,
                        "VehicleNumber": "BA-91-KHA-0001",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Blacklisted Meta", "Phone": "9800000001" }],
                        "metadata": { "isBlacklisted": true, "tags": ["blacklisted"] }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 2. Registration.Status = BLACKLISTED
            cache.write(
                ResourceName::VehicleResource,
                91002,
                DatabaseResource {
                    id: Some(91002),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 91002,
                        "VehicleNumber": "BA-91-KHA-0002",
                        "VehicleType": "Truck",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "BLACKLISTED" },
                        "Owners": [{ "Name": "Blacklisted Reg", "Phone": "9800000002" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 3. Duplicate cached entries: primary active, duplicate blacklisted
            cache.write(
                ResourceName::VehicleResource,
                91003,
                DatabaseResource {
                    id: Some(91003),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 91003,
                        "VehicleNumber": "BA-91-KHA-0003",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Dup Clean", "Phone": "9800000003" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                91004,
                DatabaseResource {
                    id: Some(91004),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 91003,
                        "VehicleNumber": "BA-91-KHA-0003",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Dup Blacklisted", "Phone": "9800000003" }],
                        "metadata": { "tags": ["blacklisted"] }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 4. VehicleHistoryResource currentTags contains "blacklisted"
            cache.write(
                ResourceName::VehicleResource,
                91005,
                DatabaseResource {
                    id: Some(91005),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 91005,
                        "VehicleNumber": "BA-91-KHA-0005",
                        "VehicleType": "Truck",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "History Blacklisted", "Phone": "9800000005" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleHistoryResource,
                91005,
                DatabaseResource {
                    id: Some(91005),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(serde_json::json!({
                        "vehicleId": "91005",
                        "currentVehicleNumber": "BA-91-KHA-0005",
                        "currentTags": ["blacklisted"],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // 5. Explicitly unblacklisted clean vehicle -> ALLOWED
            cache.write(
                ResourceName::VehicleResource,
                91006,
                DatabaseResource {
                    id: Some(91006),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 91006,
                        "VehicleNumber": "BA-91-KHA-0006",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "isBlacklisted": false,
                        "metadata": { "isBlacklisted": false, "tags": [] },
                        "Owners": [{ "Name": "Unblacklisted Clean", "Phone": "9800000006" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            for b in [
                ResourceName::BranchResource,
                ResourceName::VehicleHistoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        let make_pay_req = |idx: &str, vid: &str, vnum: &str| SubmitVehiclePaymentRequest {
            lodbod_payment_reference_id: format!("LB-BLK-{idx}-{uniq}"),
            transaction_id: format!("ESW-BLK-{idx}-{uniq}"),
            payment_verified_by: "LODBOD".to_string(),
            payment_verified_at: "2026-10-28T11:30:00+05:45".to_string(),
            vehicle_id: vid.to_string(),
            vehicle_number: vnum.to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            selected_fees: vec![SelectedFee {
                fee_id: "FEE-01".to_string(),
                fee_title: "Sadahitkosh Sulka".to_string(),
                fiscal_year: "2083/84".to_string(),
                billing_period_type: "MONTH".to_string(),
                amount: None,
                periods: vec![SelectedFeePeriod {
                    period_id: "2083-04".to_string(),
                    amount: "2000.00".to_string(),
                }],
            }],
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            payment_method: Some("Esewa".to_string()),
        };

        for (label, vid, vnum, uri) in [
            ("meta-normal", "91001", "BA-91-KHA-0001", "/api/integrations/lodbod/v1/payments/vehicle-receipts"),
            ("meta-forced", "91001", "BA-91-KHA-0001", "/api/integrations/lodbod/v1/payments/vehicle-receipts?forced=true"),
            ("reg-status", "91002", "BA-91-KHA-0002", "/api/integrations/lodbod/v1/payments/vehicle-receipts"),
            ("dup-entry", "91003", "BA-91-KHA-0003", "/api/integrations/lodbod/v1/payments/vehicle-receipts"),
            ("hist-tags", "91005", "BA-91-KHA-0005", "/api/integrations/lodbod/v1/payments/vehicle-receipts"),
        ] {
            let resp = submit_vehicle_payment(
                actix_web::test::TestRequest::post()
                    .uri(uri)
                    .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                    .to_http_request(),
                web::Json(make_pay_req(label, vid, vnum)),
                s_data.clone(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "expected 403 for {label}");
            let err: ApiErrorResponse = serde_json::from_slice(
                &actix_web::body::to_bytes(resp.into_body()).await.unwrap(),
            )
            .unwrap();
            assert!(!err.success);
            assert_eq!(err.error.code, "VEHICLE_BLACKLISTED", "case {label}");
        }

        // Confirm zero bills were created for any blacklisted vehicle
        {
            let cache = s_data.cache.read().await;
            let count = cache
                .cache
                .get(&ResourceName::BillResource)
                .map_or(0, |m| m.len());
            assert_eq!(count, 0);
        }

        // Unblacklisted clean vehicle succeeds (201 Created)
        let ok_resp = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(make_pay_req("clean", "91006", "BA-91-KHA-0006")),
            s_data.clone(),
        )
        .await;
        assert_eq!(ok_resp.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(ok_resp.into_body()).await.unwrap();
    }

    #[actix_web::test]
    async fn test_submit_vehicle_payment_supports_esewa_connect_ips_and_other_payment_methods() {
        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);

        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::BranchResource,
                5,
                DatabaseResource {
                    id: Some(5),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "code": "8",
                        "name": "Esewa",
                        "status": "ACTIVE",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                6,
                DatabaseResource {
                    id: Some(6),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "code": "9",
                        "name": "connectips",
                        "phone": "01-5550000",
                        "address": "Kathmandu",
                        "status": "ACTIVE",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                92001,
                DatabaseResource {
                    id: Some(92001),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 92001,
                        "VehicleNumber": "BA-92-KHA-2001",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Multi Gateway Owner", "Phone": "9800092001" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            for b in [
                ResourceName::BranchResource,
                ResourceName::VehicleHistoryResource,
                ResourceName::BillResource,
                ResourceName::SettingResource,
                ResourceName::BillingRuleResource,
                ResourceName::VehicleCategoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        // 1. "Esewa" with legacy esewaTransactionId alias -> normalized to अनलाइन + paymentGateway="esewa" + transactionId
        let req_esewa: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-ESW-{uniq}"),
            "esewaTransactionId": "ESW-701",
            "paymentMethod": "Esewa",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:30:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-04", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r1 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_esewa),
            s_data.clone(),
        )
        .await;
        assert_eq!(r1.status(), StatusCode::CREATED);
        let r1_events = parse_sse_payment_events(
            &actix_web::body::to_bytes(r1.into_body()).await.unwrap(),
        );
        assert_eq!(r1_events[0].1["data"]["transactionId"], "ESW-701");
        assert!(r1_events[0].1["data"].get("esewaTransactionId").is_none());

        // 2. "connectips" (case-insensitive) with transactionId -> stored as अनलाइन + paymentGateway="connectips"
        let req_cips: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-CIPS-{uniq}"),
            "transactionId": "CIPS-702",
            "paymentMethod": "ConnectIPS",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:35:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-05", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r2 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_cips),
            s_data.clone(),
        )
        .await;
        assert_eq!(r2.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(r2.into_body()).await.unwrap();

        // 3. "nepalpay" with missing transactionId -> 400 INVALID_REQUEST
        let req_np_missing: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-NP-MISS-{uniq}"),
            "transactionId": null,
            "paymentMethod": "nepalpay",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:38:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-06", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r3_miss = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_np_missing),
            s_data.clone(),
        )
        .await;
        assert_eq!(r3_miss.status(), StatusCode::BAD_REQUEST);
        let r3_miss_body: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(r3_miss.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(r3_miss_body.error.code, "INVALID_REQUEST");

        // 4. "connectips" with missing transactionId -> 400 INVALID_REQUEST
        let req_cips_missing: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-CIPS-MISS-{uniq}"),
            "transactionId": "   ",
            "paymentMethod": "connectips",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:39:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-06", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r3_cips_miss = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_cips_missing),
            s_data.clone(),
        )
        .await;
        assert_eq!(r3_cips_miss.status(), StatusCode::BAD_REQUEST);

        // 5. Invalid paymentMethod ("Khalti") -> 400 INVALID_PAYMENT_METHOD
        let req_khalti: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-KHL-{uniq}"),
            "transactionId": "KHL-703",
            "paymentMethod": "Khalti",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:40:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-06", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r3 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_khalti),
            s_data.clone(),
        )
        .await;
        assert_eq!(r3.status(), StatusCode::BAD_REQUEST);
        let r3_body: ApiErrorResponse = serde_json::from_slice(
            &actix_web::body::to_bytes(r3.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(r3_body.error.code, "INVALID_PAYMENT_METHOD");

        // 6. Valid "NepalPay" with transactionId -> stored as अनलाइन + paymentGateway="nepalpay"
        let req_np: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-NP-{uniq}"),
            "transactionId": "NP-703",
            "paymentMethod": "NepalPay",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:41:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-06", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r_np = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_np),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_np.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(r_np.into_body()).await.unwrap();

        // 7. Omitted paymentMethod defaults to "esewa"
        let req_default: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-PM-DEF-{uniq}"),
            "transactionId": "ESW-704",
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-10-28T11:45:00+05:45",
            "vehicleId": "92001",
            "vehicleNumber": "BA-92-KHA-2001",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "2000.00",
            "currency": "NPR",
            "selectedFees": [{
                "feeId": "FEE-01",
                "feeTitle": "Sadahitkosh Sulka",
                "fiscalYear": "2083/84",
                "billingPeriodType": "MONTH",
                "periods": [{ "periodId": "2083-07", "amount": "2000.00" }]
            }]
        }))
        .unwrap();
        let r4 = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(req_default),
            s_data.clone(),
        )
        .await;
        assert_eq!(r4.status(), StatusCode::CREATED);
        let _ = actix_web::body::to_bytes(r4.into_body()).await.unwrap();

        {
            let cache = s_data.cache.read().await;
            let bills = cache.cache.get(&ResourceName::BillResource).unwrap();
            let find_by_ref = |ref_prefix: &str| {
                bills
                    .values()
                    .find(|b| {
                        b.inner_content
                            .as_ref()
                            .and_then(|c| c.get("lodbodPaymentReferenceId"))
                            .and_then(Value::as_str)
                            .is_some_and(|s| s.starts_with(ref_prefix))
                    })
                    .unwrap()
                    .inner_content
                    .as_ref()
                    .unwrap()
            };

            let b_esewa = find_by_ref("LB-PM-ESW-");
            assert_eq!(b_esewa["paymentMethod"], ONLINE_PAYMENT_METHOD_NP);
            assert_eq!(b_esewa["paymentGateway"], "esewa");
            assert_eq!(b_esewa["transactionId"], "ESW-701");
            assert!(b_esewa.get("esewaTransactionId").is_none());

            let b_cips = find_by_ref("LB-PM-CIPS-");
            assert_eq!(b_cips["paymentMethod"], ONLINE_PAYMENT_METHOD_NP);
            assert_eq!(b_cips["paymentGateway"], "connectips");
            assert_eq!(b_cips["transactionId"], "CIPS-702");
            assert_eq!(b_cips["branch"]["name"], "connectips");

            let b_np = find_by_ref("LB-PM-NP-");
            assert_eq!(b_np["paymentMethod"], ONLINE_PAYMENT_METHOD_NP);
            assert_eq!(b_np["paymentGateway"], "nepalpay");
            assert_eq!(b_np["transactionId"], "NP-703");

            let b_def = find_by_ref("LB-PM-DEF-");
            assert_eq!(b_def["paymentMethod"], ONLINE_PAYMENT_METHOD_NP);
            assert_eq!(b_def["paymentGateway"], "esewa");
            assert_eq!(b_def["transactionId"], "ESW-704");
        }

        // Verify billing-details paymentHistory uses अनलाइन for all 4 and includes receiptUrl
        let bd_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "92001".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "BA-92-KHA-2001".to_string(),
                }],
            }),
            s_data,
        )
        .await;
        assert_eq!(bd_resp.status(), StatusCode::OK);
        let bd: ApiResponse<Vec<VehicleBillingDetails>> = serde_json::from_slice(
            &actix_web::body::to_bytes(bd_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(bd.data[0].payment_history.len(), 4);
        assert!(bd.data[0]
            .payment_history
            .iter()
            .all(|h| h.payment_method == ONLINE_PAYMENT_METHOD_NP));
        assert!(bd.data[0]
            .payment_history
            .iter()
            .all(|h| h.receipt_url.as_deref().is_some_and(|u| u.contains("/files/") && u.contains("receipt-"))));
    }

    #[actix_web::test]
    async fn test_bill_creator_ownership_enforced_with_admin_and_superadmin_override() {
        use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
        use crate::permissions::{
            default_admin_policy, default_cashier_policy, default_operator_policy,
            RolePermissionResource,
        };
        use crate::roles::Roles;
        use serde_json::json;

        let tenant_a = "Loadboard sthaniya";
        let mk_claims_req = |uid: i32,
                             email: &str,
                             role: Roles,
                             role_name: Option<&str>,
                             branch_id: Option<&str>,
                             sangh_branch: Option<&str>| {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: email.to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role,
                user_id: Some(uid),
                jti: None,
                role_name: role_name.map(String::from),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: sangh_branch.map(String::from),
                allowed_routes: None,
                branch_id: branch_id.map(String::from),
            });
            req
        };

        // ---------------------------------------------------------------------
        // Part A: Legacy mode (no PermissionResource policies)
        // ---------------------------------------------------------------------
        let mut legacy_db = MockDbState::default();
        legacy_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36071,
                    "VehicleNumber": "NA-6-KHA-5702",
                    "SanghBranch": tenant_a
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        legacy_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(901),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "LB-01.901",
                    "status": "PAID",
                    "paymentMethod": "eSewa",
                    "billingDate": "2026-12-13",
                    "periodStart": "2026-12-13",
                    "periodEnd": "2027-01-13",
                    "fiscalYear": "2083/84",
                    "sanghBranch": tenant_a,
                    "total": 1000,
                    "createdBy": { "name": "LODBOD" },
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 1000, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        legacy_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(902),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "LB-01.902",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-12-13",
                    "periodStart": "2026-12-13",
                    "periodEnd": "2027-01-13",
                    "fiscalYear": "2083/84",
                    "sanghBranch": tenant_a,
                    "total": 1200,
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 1200, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );

        let (s_legacy, _) = create_mock_server_data_with_state(legacy_db).await;
        {
            let mut cache = s_legacy.cache.write().await;
            cache.load_from_db(&s_legacy.db).await;
        }

        let op1_req = || {
            mk_claims_req(
                101,
                "op1@narayani.test",
                Roles::Operator,
                Some("Operator"),
                Some("3"),
                Some(tenant_a),
            )
        };
        let op2_req = || {
            mk_claims_req(
                102,
                "op2@narayani.test",
                Roles::Operator,
                Some("Operator"),
                Some("3"),
                Some(tenant_a),
            )
        };
        let admin_req = || {
            mk_claims_req(
                103,
                "admin@narayani.test",
                Roles::Admin,
                Some("Admin"),
                Some("3"),
                Some(tenant_a),
            )
        };
        let super_req = || {
            mk_claims_req(
                1,
                "super@narayani.test",
                Roles::SuperAdmin,
                Some("SuperAdmin"),
                None,
                None,
            )
        };

        // Operator 1 creates bill without explicit createdBy -> stamped with op1
        let create_resp = create_bill(
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "billingDate": "2026-12-14",
                    "periodStart": "2026-12-14",
                    "periodEnd": "2027-01-14",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "CASH",
                    "total": 500,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 500, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            }),
            op1_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let created_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(create_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let op1_bill_id = created_bill.id.unwrap();
        assert_eq!(
            created_bill.inner_content.as_ref().unwrap()["createdBy"]["id"],
            json!(101)
        );
        assert_eq!(
            created_bill.inner_content.as_ref().unwrap()["createdBy"]["email"],
            json!("op1@narayani.test")
        );

        // Operator 1 CAN repair their own bill
        let op1_repair_ok = repair_bill(
            web::Path::from(op1_bill_id),
            web::Json(json!({ "paymentMethod": "Connect IPS", "reason": "test repair" })),
            op1_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(op1_repair_ok.status(), StatusCode::OK);

        // Operator 2 is DENIED on Operator 1's bill (both repair_bill & modify_bill),
        // even if attempting to spoof createdBy in modify_bill payload
        let op2_repair_denied = repair_bill(
            web::Path::from(op1_bill_id),
            web::Json(json!({ "paymentMethod": "Esewa", "reason": "test repair" })),
            op2_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(op2_repair_denied.status(), StatusCode::FORBIDDEN);
        let op2_rep_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(op2_repair_denied.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(op2_rep_json["error"]["code"], "BILL_OWNERSHIP_DENIED");

        let op2_modify_denied = modify_bill(
            web::Path::from(op1_bill_id),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "billingDate": "2026-12-15",
                    "periodStart": "2026-12-15",
                    "periodEnd": "2027-01-15",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "CARD",
                    "total": 600,
                    "createdBy": { "id": 102, "email": "op2@narayani.test" },
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 600, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: None,
            }),
            op2_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(op2_modify_denied.status(), StatusCode::FORBIDDEN);

        // Operator 2 is DENIED on Lodbod-created bill (901) & bill without createdBy (902)
        for blocked_id in [901, 902] {
            let resp = repair_bill(
                web::Path::from(blocked_id),
                web::Json(json!({ "paymentMethod": "CASH", "reason": "test repair" })),
                op2_req(),
                s_legacy.clone(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        }

        // Admin overrides and repairs Lodbod bill (901) and Op1's bill
        let admin_repair_901 = repair_bill(
            web::Path::from(901),
            web::Json(json!({ "paymentMethod": "Esewa", "reason": "test repair" })),
            admin_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(admin_repair_901.status(), StatusCode::OK);

        // SuperAdmin overrides and repairs missing-creator bill (902)
        let super_repair_902 = repair_bill(
            web::Path::from(902),
            web::Json(json!({ "paymentMethod": "Connect IPS", "reason": "test repair" })),
            super_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(super_repair_902.status(), StatusCode::OK);

        // Operator 1 CAN modify their own bill; Admin/SuperAdmin CAN override & modify Op1's new bill
        let op1_mod_ok = modify_bill(
            web::Path::from(op1_bill_id),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "billingDate": "2026-12-16",
                    "periodStart": "2026-12-16",
                    "periodEnd": "2027-01-16",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "CARD",
                    "total": 550,
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 550, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: None,
            }),
            op1_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(op1_mod_ok.status(), StatusCode::OK);
        let op1_mod_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(op1_mod_ok.into_body()).await.unwrap(),
        )
        .unwrap();
        let mod_bill_id_1 = op1_mod_bill.id.unwrap();
        assert_eq!(
            op1_mod_bill.inner_content.as_ref().unwrap()["createdBy"]["id"],
            json!(101)
        );

        let admin_mod_ok = modify_bill(
            web::Path::from(mod_bill_id_1),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "billingDate": "2026-12-17",
                    "periodStart": "2026-12-17",
                    "periodEnd": "2027-01-17",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "CASH",
                    "total": 575,
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 575, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: None,
            }),
            admin_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(admin_mod_ok.status(), StatusCode::OK);
        let admin_mod_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(admin_mod_ok.into_body()).await.unwrap(),
        )
        .unwrap();
        let mod_bill_id_2 = admin_mod_bill.id.unwrap();

        let super_mod_ok = modify_bill(
            web::Path::from(mod_bill_id_2),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "billingDate": "2026-12-18",
                    "periodStart": "2026-12-18",
                    "periodEnd": "2027-01-18",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "Esewa",
                    "total": 590,
                    "vehicle": { "id": "36071", "vehicleNumber": "NA-6-KHA-5702" },
                    "items": [{ "title": "Fee", "amount": 590, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: None,
            }),
            super_req(),
            s_legacy.clone(),
        )
        .await;
        assert_eq!(super_mod_ok.status(), StatusCode::OK);

        // ---------------------------------------------------------------------
        // Part B: RBAC policy mode with ALL_BRANCHES non-admin override
        // ---------------------------------------------------------------------
        let mut rbac_db = MockDbState::default();
        rbac_db.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 36072,
                    "VehicleNumber": "NA-6-KHA-5703",
                    "SanghBranch": tenant_a
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        rbac_db.seed(
            ResourceName::PermissionResource,
            RolePermissionResource {
                id: Some(1),
                resource_name: ResourceName::PermissionResource,
                inner_content: default_admin_policy("loadboard-sthaniya", Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );
        rbac_db.seed(
            ResourceName::PermissionResource,
            RolePermissionResource {
                id: Some(2),
                resource_name: ResourceName::PermissionResource,
                inner_content: default_operator_policy("loadboard-sthaniya", Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );
        rbac_db.seed(
            ResourceName::PermissionResource,
            RolePermissionResource {
                id: Some(3),
                resource_name: ResourceName::PermissionResource,
                inner_content: default_cashier_policy("loadboard-sthaniya", vec![3], Some(1)),
                external_content: None,
            }
            .to_database_resource(),
        );
        // Non-admin user 202 with ALL_BRANCHES + full BillResource mutation permissions
        rbac_db.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(202),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "email": "allbranch.user@narayani.test",
                    "name": "All Branch Cashier",
                    "role": "User",
                    "roleName": "Cashier",
                    "branchId": "3",
                    "sanghBranch": tenant_a
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        rbac_db.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(4),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schemaVersion": "1.0",
                    "scopeType": "USER_OVERRIDE",
                    "tenantId": "loadboard-sthaniya",
                    "userId": "202",
                    "status": "ACTIVE",
                    "branchScope": "OWN_BRANCH",
                    "branchIds": ["3"],
                    "allow": { "BillResource": ["READ", "CREATE", "UPDATE", "REPAIR_INVOICE", "CORRECT"] },
                    "deny": {},
                    "requireAudit": []
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        rbac_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(950),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "LB-01.950",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-12-13",
                    "periodStart": "2026-12-13",
                    "periodEnd": "2027-01-13",
                    "fiscalYear": "2083/84",
                    "sanghBranch": tenant_a,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "createdBy": { "id": 201, "email": "other.cashier@narayani.test" },
                    "vehicle": { "id": "36072", "vehicleNumber": "NA-6-KHA-5703" },
                    "items": [{ "title": "Fee", "amount": 500, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );
        rbac_db.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(951),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "LB-01.951",
                    "status": "PAID",
                    "paymentMethod": "CASH",
                    "billingDate": "2026-12-13",
                    "periodStart": "2026-12-13",
                    "periodEnd": "2027-01-13",
                    "fiscalYear": "2083/84",
                    "sanghBranch": tenant_a,
                    "branch": { "id": "3", "name": "Chitwan" },
                    "createdBy": { "id": 202, "email": "allbranch.user@narayani.test" },
                    "vehicle": { "id": "36072", "vehicleNumber": "NA-6-KHA-5703" },
                    "items": [{ "title": "Fee", "amount": 500, "feeHeadId": "148", "billingEntityId": "10" }]
                })),
                external_content: None,
                sangh_branch: Some(tenant_a.to_string()),
            },
        );

        let (s_rbac, _) = create_mock_server_data_with_state(rbac_db).await;
        {
            let mut cache = s_rbac.cache.write().await;
            cache.load_from_db(&s_rbac.db).await;
        }
        crate::permissions::hydrate_role_policies(&s_rbac).await;

        let allbranch_nonadmin_req = || {
            mk_claims_req(
                202,
                "allbranch.user@narayani.test",
                Roles::User,
                Some("Cashier"),
                Some("3"),
                Some(tenant_a),
            )
        };

        // Non-admin with ALL_BRANCHES CAN repair their own bill 951
        let own_rbac_ok = repair_bill(
            web::Path::from(951),
            web::Json(json!({ "paymentMethod": "Esewa", "reason": "test repair" })),
            allbranch_nonadmin_req(),
            s_rbac.clone(),
        )
        .await;
        assert_eq!(own_rbac_ok.status(), StatusCode::OK);

        // Non-admin with ALL_BRANCHES is STILL DENIED on bill 950 created by user 201
        let other_rbac_denied = repair_bill(
            web::Path::from(950),
            web::Json(json!({ "paymentMethod": "Esewa", "reason": "test repair" })),
            allbranch_nonadmin_req(),
            s_rbac.clone(),
        )
        .await;
        assert_eq!(other_rbac_denied.status(), StatusCode::FORBIDDEN);
        let denied_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(other_rbac_denied.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(denied_json["error"]["code"], "BILL_OWNERSHIP_DENIED");

        // Admin & SuperAdmin CAN override and repair bill 950
        let admin_rbac_ok = repair_bill(
            web::Path::from(950),
            web::Json(json!({ "paymentMethod": "Esewa", "reason": "test repair" })),
            admin_req(),
            s_rbac.clone(),
        )
        .await;
        assert_eq!(admin_rbac_ok.status(), StatusCode::OK);

        let super_rbac_ok = repair_bill(
            web::Path::from(950),
            web::Json(json!({ "paymentMethod": "Connect IPS", "reason": "test repair" })),
            super_req(),
            s_rbac,
        )
        .await;
        assert_eq!(super_rbac_ok.status(), StatusCode::OK);
    }

    #[actix_web::test]
    async fn test_esewa_payment_method_normalized_to_online_np_on_new_bills_only() {
        assert_eq!(normalize_bill_payment_method("eSewa"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("Esewa"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("ESEWA"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method(" esewa "), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("connectips"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("ConnectIPS"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("NEPALPAY"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("nepalpay"), ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(normalize_bill_payment_method("नगद"), "नगद");
        assert_eq!(normalize_bill_payment_method("CASH"), "CASH");
        assert_eq!(normalize_bill_payment_method("Connect IPS"), "Connect IPS");
        assert_eq!(normalize_bill_payment_method("Khalti"), "Khalti");

        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let tenant = "Loadboard sthaniya";

        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::VehicleResource,
                93001,
                DatabaseResource {
                    id: Some(93001),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 93001,
                        "VehicleNumber": "BA-93-KHA-3001",
                        "VehicleType": "Bus",
                        "SanghBranch": tenant,
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Online Method Owner", "Phone": "9800093001" }]
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.to_string()),
                },
            );
            // Seed an existing historical bill with legacy "eSewa"
            cache.write(
                ResourceName::BillResource,
                93010,
                DatabaseResource {
                    id: Some(93010),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "billingDate": "2026-10-01",
                        "fiscalYear": "2083/84",
                        "paymentMethod": "eSewa",
                        "status": "PAID",
                        "total": 1000,
                        "branch": { "id": "3", "name": "Main Branch" },
                        "createdBy": { "id": 1, "email": "admin@narayani.test" },
                        "vehicle": { "id": "93001", "vehicleNumber": "BA-93-KHA-3001" },
                        "sanghBranch": tenant
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.to_string()),
                },
            );
            for res_name in [
                ResourceName::VehicleResource,
                ResourceName::BillResource,
                ResourceName::SettingResource,
                ResourceName::BillingRuleResource,
                ResourceName::VehicleHistoryResource,
                ResourceName::VehicleCategoryResource,
            ] {
                cache.mark_fully_loaded(res_name);
            }
        }

        let admin_req = || {
            let req = actix_web::test::TestRequest::default().to_http_request();
            req.extensions_mut().insert(crate::auth::Claims {
                sub: "admin@narayani.test".to_string(),
                exp: 9999999999,
                iat: 1000000000,
                role: crate::roles::Roles::Admin,
                user_id: Some(1),
                jti: None,
                role_name: Some("Admin".to_string()),
                tenant_id: Some("loadboard-sthaniya".to_string()),
                sangh_branch: Some(tenant.to_string()),
                allowed_routes: None,
                branch_id: None,
            });
            req
        };

        // 1. create_bill with "eSewa" -> stores "अनलाइन"
        let resp_esewa = create_bill(
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-18",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "eSewa",
                    "status": "PAID",
                    "total": 2000,
                    "receiptNumber": format!("REC-ONL-1-{uniq}"),
                    "branch": { "id": "3", "name": "Main Branch" },
                    "vehicle": { "id": "93001", "vehicleNumber": "BA-93-KHA-3001" },
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_esewa.status(), StatusCode::CREATED);
        let created_esewa: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_esewa.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            created_esewa.inner_content.as_ref().unwrap()["paymentMethod"],
            ONLINE_PAYMENT_METHOD_NP
        );

        // 2. create_bill with "नगद" -> preserves "नगद"
        let resp_cash = create_bill(
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-18",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "नगद",
                    "status": "PAID",
                    "total": 500,
                    "receiptNumber": format!("REC-CASH-2-{uniq}"),
                    "branch": { "id": "3", "name": "Main Branch" },
                    "vehicle": { "id": "93001", "vehicleNumber": "BA-93-KHA-3001" },
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_cash.status(), StatusCode::CREATED);
        let created_cash: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_cash.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            created_cash.inner_content.as_ref().unwrap()["paymentMethod"],
            "नगद"
        );

        // 3. modify_bill with "Esewa" -> stores "अनलाइन" on newly created amended bill
        let resp_mod = modify_bill(
            web::Path::from(93010),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "billingDate": "2026-12-18",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "Esewa",
                    "status": "PAID",
                    "total": 1200,
                    "receiptNumber": format!("REC-MOD-3-{uniq}"),
                    "branch": { "id": "3", "name": "Main Branch" },
                    "vehicle": { "id": "93001", "vehicleNumber": "BA-93-KHA-3001" },
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.to_string()),
            }),
            admin_req(),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_mod.status(), StatusCode::OK);
        let modified_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_mod.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            modified_bill.inner_content.as_ref().unwrap()["paymentMethod"],
            ONLINE_PAYMENT_METHOD_NP
        );

        // 4. Existing historical bill retains its original "eSewa" paymentMethod
        let cache = s_data.cache.read().await;
        let orig_bill = cache.read_ref(ResourceName::BillResource, 93010).unwrap();
        assert_eq!(
            orig_bill.inner_content.as_ref().unwrap()["paymentMethod"],
            "eSewa"
        );
    }

    #[actix_web::test]
    async fn test_billing_details_logo_url_scoped_per_sangh_and_not_found() {
        let s_data = create_mock_server_data().await;
        {
            let mut cache = s_data.cache.write().await;
            // Lower ID logo for Sangh A
            cache.write(
                ResourceName::SettingResource,
                10,
                DatabaseResource {
                    id: Some(10),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "logoUrl": "/files/old-logo.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // Higher ID logo for Sangh A -> must win
            cache.write(
                ResourceName::SettingResource,
                25,
                DatabaseResource {
                    id: Some(25),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "logoUrl": "/files/new-logo.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // Even higher ID pdf-template setting lacking logoUrl -> must be skipped
            cache.write(
                ResourceName::SettingResource,
                99,
                DatabaseResource {
                    id: Some(99),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "key": "pdf-template",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // Sangh B has NO logoUrl
            cache.write(
                ResourceName::SettingResource,
                30,
                DatabaseResource {
                    id: Some(30),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Other Sangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Other Sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                94001,
                DatabaseResource {
                    id: Some(94001),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 94001,
                        "VehicleNumber": "BA-94-KHA-4001",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Logo Owner A", "Phone": "9800094001" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                94002,
                DatabaseResource {
                    id: Some(94002),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 94002,
                        "VehicleNumber": "BA-94-KHA-4002",
                        "VehicleType": "Bus",
                        "SanghBranch": "Other Sangh",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Logo Owner B", "Phone": "9800094002" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Other Sangh".to_string()),
                },
            );
            for b in [
                ResourceName::SettingResource,
                ResourceName::VehicleResource,
                ResourceName::BillResource,
                ResourceName::BillingRuleResource,
                ResourceName::VehicleCategoryResource,
                ResourceName::VehicleHistoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        let resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![
                    LodbodVehicleQuery {
                        vehicle_id: "94001".to_string(),
                        sthaniya_branch: "Loadboard sthaniya".to_string(),
                        vehicle_number: "BA-94-KHA-4001".to_string(),
                    },
                    LodbodVehicleQuery {
                        vehicle_id: "94002".to_string(),
                        sthaniya_branch: "Other Sangh".to_string(),
                        vehicle_number: "BA-94-KHA-4002".to_string(),
                    },
                    LodbodVehicleQuery {
                        vehicle_id: "999999".to_string(),
                        sthaniya_branch: "Loadboard sthaniya".to_string(),
                        vehicle_number: "BA-99-KHA-9999".to_string(),
                    },
                ],
            }),
            s_data,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&actix_web::body::to_bytes(resp.into_body()).await.unwrap())
                .unwrap();
        let arr = body["data"].as_array().unwrap();
        assert_eq!(arr[0]["vehicleStatus"], "ELIGIBLE");
        assert!(arr[0]["logoUrl"]
            .as_str()
            .is_some_and(|u| u.ends_with("/files/new-logo.png")));
        assert_eq!(arr[1]["vehicleStatus"], "ELIGIBLE");
        assert_eq!(arr[1]["logoUrl"], Value::Null);
        assert_eq!(arr[2]["vehicleStatus"], "NOT_FOUND");
        assert!(arr[2]["logoUrl"]
            .as_str()
            .is_some_and(|u| u.ends_with("/files/new-logo.png")));
    }

    #[actix_web::test]
    async fn test_multi_fee_head_payment_aggregates_history_and_waits_for_pdf_webhook() {
        let _env_guard = LODBOD_WEBHOOK_ENV_LOCK.lock().await;
        let store = Arc::new(crate::mock_webhook::MockWebhookStore::new());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let addr = listener.local_addr().expect("local_addr");
        let store_srv = Arc::clone(&store);
        let server = actix_web::HttpServer::new(move || {
            actix_web::App::new()
                .app_data(web::Data::new(Arc::clone(&store_srv)))
                .configure(crate::mock_webhook::configure_routes)
        })
        .listen(listener)
        .expect("listen")
        .run();
        let srv_handle = server.handle();
        let srv_task = tokio::spawn(server);

        let base_url = format!("http://{addr}");
        let _vars = crate::mock_webhook::tests::EnvVarGuard::set(&[
            ("LODBOD_BASE_URL", Some(base_url.as_str())),
            ("LODBOD_WEBHOOK_BASE_URL", None),
            ("LODBOD_WEBHOOK_SERVICE_TOKEN", Some("test-secret-multi")),
            ("ECHO_LODBOD_BILL_WEBHOOK", None),
        ]);

        let s_data = create_mock_server_data().await;
        let uniq = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        {
            let mut cache = s_data.cache.write().await;
            cache.write(
                ResourceName::SettingResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "fiscalYear": { "activeFiscalYears": ["2083/2084"] }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                95001,
                DatabaseResource {
                    id: Some(95001),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 95001,
                        "VehicleNumber": "BHE-3-GA-9501",
                        "VehicleType": "Bus",
                        "SanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{ "Name": "Multi Fee Owner", "Phone": "9800095001" }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            // Also seed a legacy bill with esewaTransactionId to verify status fallback
            cache.write(
                ResourceName::BillResource,
                95050,
                DatabaseResource {
                    id: Some(95050),
                    resource_name: Some(ResourceName::BillResource),
                    inner_content: Some(serde_json::json!({
                        "lodbodPaymentReferenceId": format!("LB-LEGACY-STATUS-{uniq}"),
                        "esewaTransactionId": "ESW-LEGACY-STATUS-1",
                        "receiptNumber": "ONL-95050",
                        "vehicle": { "id": "95001" }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            for b in [
                ResourceName::BranchResource,
                ResourceName::VehicleHistoryResource,
                ResourceName::BillResource,
                ResourceName::SettingResource,
                ResourceName::BillingRuleResource,
                ResourceName::VehicleCategoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        let pay_req: SubmitVehiclePaymentRequest = serde_json::from_value(serde_json::json!({
            "lodbodPaymentReferenceId": format!("LB-MULTI-{uniq}"),
            "paymentMethod": "connectips",
            "transactionId": format!("CIPS-MULTI-{uniq}"),
            "paymentVerifiedBy": "LODBOD",
            "paymentVerifiedAt": "2026-12-21T11:55:00+05:45",
            "vehicleId": "95001",
            "vehicleNumber": "BHE-3-GA-9501",
            "sthaniyaBranch": "Loadboard sthaniya",
            "paidAmount": "4500.00",
            "currency": "NPR",
            "selectedFees": [
                {
                    "feeId": "FEE-01",
                    "feeTitle": "Sadahitkosh Sulka",
                    "fiscalYear": "2083/2084",
                    "billingPeriodType": "MONTH",
                    "periods": [
                        { "periodId": "2083-05", "amount": "2000.00" },
                        { "periodId": "2083-04", "amount": "2000.00" }
                    ]
                },
                {
                    "feeId": "FEE-02",
                    "feeTitle": "सदस्यता नविकरण शूल्क",
                    "fiscalYear": "2083/2084",
                    "billingPeriodType": "YEAR",
                    "amount": "500.00"
                }
            ]
        }))
        .unwrap();

        let pay_resp = submit_vehicle_payment(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(pay_req),
            s_data.clone(),
        )
        .await;
        assert_eq!(pay_resp.status(), StatusCode::CREATED);
        let sse_events = parse_sse_payment_events(
            &actix_web::body::to_bytes(pay_resp.into_body()).await.unwrap(),
        );
        assert_eq!(sse_events.len(), 2);
        assert_eq!(sse_events[1].0, "receipt_generated");
        let generated_url = sse_events[1].1["data"]["receiptUrl"]
            .as_str()
            .expect("generated receiptUrl")
            .to_string();

        // Webhook must have waited for PDF generation and carry receiptUrl + combined periods + items
        let expected_ref = format!("LB-MULTI-{uniq}");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let wh = loop {
            if let Some(ev) = store.events().into_iter().find(|e| {
                e.payload.lodbod_payment_reference_id.as_deref() == Some(expected_ref.as_str())
            }) {
                break serde_json::to_value(&ev.payload).unwrap();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for webhook for {expected_ref}; received: {:?}",
                store.events().iter().map(|e| &e.payload.lodbod_payment_reference_id).collect::<Vec<_>>()
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        };
        assert_eq!(wh["eventType"], "BILLING_PAYMENT_RECORDED");
        assert_eq!(wh["sthaniyaBranch"], "Loadboard sthaniya");
        assert_eq!(wh["transactionId"], format!("CIPS-MULTI-{uniq}"));
        assert!(wh.get("esewaTransactionId").is_none());
        assert_eq!(wh["receiptUrl"], generated_url);
        assert_eq!(wh["feeId"], "FEE-01,FEE-02");
        assert_eq!(wh["billingPeriod"], "2083-04, 2083-05, 2083/2084");
        assert_eq!(wh["amount"], "4500.00");
        assert_eq!(wh["items"].as_array().unwrap().len(), 3);

        // billing-details returns ONE PaymentHistoryItem for the multi-fee-head bill
        let bd_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "95001".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                    vehicle_number: "BHE-3-GA-9501".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(bd_resp.status(), StatusCode::OK);
        let bd: Value =
            serde_json::from_slice(&actix_web::body::to_bytes(bd_resp.into_body()).await.unwrap())
                .unwrap();
        let ph = bd["data"][0]["paymentHistory"].as_array().unwrap();
        assert_eq!(ph.len(), 1);
        assert_eq!(ph[0]["feeId"], "FEE-01,FEE-02");
        assert_eq!(ph[0]["billingPeriod"], "2083-04, 2083-05, 2083/2084");
        assert_eq!(ph[0]["amount"], "4500.00");
        assert_eq!(ph[0]["paymentMethod"], ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(ph[0]["receiptUrl"], generated_url);
        assert_eq!(ph[0]["items"].as_array().unwrap().len(), 3);

        // Legacy bill status lookup returns transactionId from esewaTransactionId fallback
        let st_resp = get_payment_receipt_status(
            actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Path::from(format!("LB-LEGACY-STATUS-{uniq}")),
            s_data,
        )
        .await;
        assert_eq!(st_resp.status(), StatusCode::OK);
        let st_body: Value =
            serde_json::from_slice(&actix_web::body::to_bytes(st_resp.into_body()).await.unwrap())
                .unwrap();
        assert_eq!(st_body["data"]["transactionId"], "ESW-LEGACY-STATUS-1");
        assert!(st_body["data"].get("esewaTransactionId").is_none());

        srv_handle.stop(true).await;
        let _ = srv_task.await;
    }

    #[actix_web::test]
    async fn test_e2e_superadmin_logo_upload_to_lodbod_billing_details_and_payment_webhook() {
        use actix_web::{App, HttpServer};
        let _env_guard = crate::mock_webhook::tests::LODBOD_WEBHOOK_ENV_LOCK
            .lock()
            .await;

        let store = std::sync::Arc::new(crate::mock_webhook::MockWebhookStore::new());
        let store_srv = store.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let port = listener.local_addr().unwrap().port();
        let srv = HttpServer::new(move || {
            App::new()
                .app_data(web::Data::new(store_srv.clone()))
                .configure(crate::mock_webhook::configure_routes)
        })
        .listen(listener)
        .unwrap()
        .workers(1)
        .run();
        let srv_handle = srv.handle();
        let srv_task = tokio::spawn(srv);

        let webhook_base = format!("http://127.0.0.1:{port}/");
        let _vars = crate::mock_webhook::tests::EnvVarGuard::set(&[
            ("LODBOD_SERVICE_TOKEN", Some("lodbod-service-secret")),
            ("LODBOD_WEBHOOK_BASE_URL", Some(&webhook_base)),
            ("ECHO_LODBOD_BILL_WEBHOOK", Some("true")),
            ("PUBLIC_BASE_URL", Some("https://billing.example.com")),
        ]);

        let uniq = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let temp_dir = std::env::temp_dir().join(format!("narayani_e2e_logo_lodbod_{uniq}"));
        let upload_cfg = narayani_file_upload::FileUploadConfig::new(&temp_dir);

        let (s_data, _db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(
                crate::access::test_helpers::MockDbState::default(),
            )
            .await;
        // Seed SettingResource, VehicleResource, and BillingRuleResource into both DB and cache.
        let s1 = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Loadboard sthaniya",
                "sanghCode": "LBS",
                "activeFiscalYear": "2083/2084",
                "billing": { "fiscalYear": "2083/2084" }
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        let s1_id = s_data.db.create_resource(ResourceName::SettingResource, &s1).await.unwrap();
        let mut s1_cached = s1;
        s1_cached.id = Some(s1_id);

        let s2 = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Pokhara Sangh",
                "sanghCode": "PKR",
                "activeFiscalYear": "2083/2084"
            })),
            external_content: None,
            sangh_branch: Some("Pokhara Sangh".to_string()),
        };
        let s2_id = s_data.db.create_resource(ResourceName::SettingResource, &s2).await.unwrap();
        let mut s2_cached = s2;
        s2_cached.id = Some(s2_id);

        {
            let mut cache = s_data.cache.write().await;
            cache.write(ResourceName::SettingResource, s1_id, s1_cached);
            cache.write(ResourceName::SettingResource, s2_id, s2_cached);
            cache.write(
                ResourceName::VehicleResource,
                9601,
                DatabaseResource {
                    id: Some(9601),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 96001,
                        "VehicleNumber": "BHE-3-GA-9601",
                        "NormalizedVehicleNumber": "BHE-3-GA-9601",
                        "VehicleType": "Tipper",
                        "sanghBranch": "Loadboard sthaniya",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": "E2E Owner",
                            "Phone": "9800009601",
                            "Type": "Main Owner",
                            "SanghBranch": "Loadboard sthaniya"
                        }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::VehicleResource,
                9602,
                DatabaseResource {
                    id: Some(9602),
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(serde_json::json!({
                        "VehicleId": 96002,
                        "VehicleNumber": "GA-2-KHA-9602",
                        "NormalizedVehicleNumber": "GA-2-KHA-9602",
                        "VehicleType": "Truck",
                        "sanghBranch": "Pokhara Sangh",
                        "Registration": { "Status": "ACTIVE" },
                        "Owners": [{
                            "Name": "Pokhara Owner",
                            "Phone": "9800009602",
                            "Type": "Main Owner",
                            "SanghBranch": "Pokhara Sangh"
                        }]
                    })),
                    external_content: None,
                    sangh_branch: Some("Pokhara Sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                1,
                DatabaseResource {
                    id: Some(1),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "title": "Sadahitkosh Sulka",
                        "amount": 2000,
                        "billingPeriodType": "MONTH",
                        "fiscalYear": "2083/2084",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                2,
                DatabaseResource {
                    id: Some(2),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "title": "Membership Renewal",
                        "amount": 500,
                        "billingPeriodType": "YEAR",
                        "fiscalYear": "2083/2084",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            for b in [
                ResourceName::SettingResource,
                ResourceName::VehicleResource,
                ResourceName::BillingRuleResource,
                ResourceName::BillResource,
                ResourceName::VehicleHistoryResource,
                ResourceName::VehicleCategoryResource,
            ] {
                cache.mark_fully_loaded(b);
            }
        }

        let app = actix_web::test::init_service(
            App::new()
                .app_data(s_data.clone())
                .app_data(web::Data::new(upload_cfg))
                .service(
                    web::scope("/api/v1/platform")
                        .wrap(crate::middleware::AuthMiddleware::with_role(
                            crate::roles::Roles::SuperAdmin,
                        ))
                        .route(
                            "/tenants/logo",
                            web::post().to(crate::file_upload::upload_sangh_logo_handler),
                        ),
                )
                .service(
                    web::scope("/api/integrations/lodbod/v1")
                        .route(
                            "/vehicles/billing-details",
                            web::post().to(get_vehicle_billing_details),
                        )
                        .route(
                            "/payments/vehicle-receipts",
                            web::post().to(submit_vehicle_payment),
                        ),
                ),
        )
        .await;

        let superadmin_jwt = crate::auth::create_jwt_with_tenant_context(
            "superadmin@narayanisangh.com",
            &crate::roles::Roles::SuperAdmin,
            Some(99),
            None,
            None,
            None,
        )
        .unwrap();

        // 1. SuperAdmin uploads sangh logo for Loadboard sthaniya
        let boundary = "----E2ELogoBoundary";
        let mut mp = Vec::new();
        mp.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"sanghBranch\"\r\n\r\nLoadboard sthaniya\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"logo.png\"\r\nContent-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        mp.extend_from_slice(b"\x89PNG\r\n\x1a\nfake-e2e-logo");
        mp.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let up_resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::post()
                .uri("/api/v1/platform/tenants/logo")
                .insert_header(("Authorization", format!("Bearer {superadmin_jwt}")))
                .insert_header((
                    "Content-Type",
                    format!("multipart/form-data; boundary={boundary}"),
                ))
                .set_payload(mp)
                .to_request(),
        )
        .await;
        assert_eq!(up_resp.status(), StatusCode::OK);
        let up_json: Value = actix_web::test::read_body_json(up_resp).await;
        let logo_url = up_json["logoUrl"].as_str().unwrap().to_string();
        assert!(logo_url.starts_with("https://billing.example.com/files/"));

        // 2. billing-details returns logoUrl for Loadboard sthaniya, null for Pokhara Sangh
        let bd_resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/vehicles/billing-details")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .set_json(serde_json::json!({
                    "vehicles": [
                        { "vehicleId": "96001", "vehicleNumber": "BHE-3-GA-9601", "sthaniyaBranch": "Loadboard sthaniya" },
                        { "vehicleId": "96002", "vehicleNumber": "GA-2-KHA-9602", "sthaniyaBranch": "Pokhara Sangh" }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(bd_resp.status(), StatusCode::OK);
        let bd_json: Value = actix_web::test::read_body_json(bd_resp).await;
        assert_eq!(bd_json["data"][0]["logoUrl"], logo_url);
        assert!(bd_json["data"][1]["logoUrl"].is_null());

        // 3. Submit multi-fee-head payment via nepalpay with transactionId
        let tx_id = format!("NP-E2E-{uniq}");
        let pay_ref = format!("LB-E2E-{uniq}");
        let pay_resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/payments/vehicle-receipts")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .set_json(serde_json::json!({
                    "lodbodPaymentReferenceId": pay_ref,
                    "paymentMethod": "nepalpay",
                    "transactionId": tx_id,
                    "paymentVerifiedBy": "LODBOD",
                    "paymentVerifiedAt": "2026-12-21T12:00:00+05:45",
                    "vehicleId": "96001",
                    "vehicleNumber": "BHE-3-GA-9601",
                    "sthaniyaBranch": "Loadboard sthaniya",
                    "paidAmount": "4500.00",
                    "currency": "NPR",
                    "selectedFees": [
                        {
                            "feeId": "FEE-01",
                            "feeTitle": "Sadahitkosh Sulka",
                            "fiscalYear": "2083/2084",
                            "billingPeriodType": "MONTH",
                            "periods": [
                                { "periodId": "2083-04", "amount": "2000.00" },
                                { "periodId": "2083-05", "amount": "2000.00" }
                            ]
                        },
                        {
                            "feeId": "FEE-02",
                            "feeTitle": "Membership Renewal",
                            "fiscalYear": "2083/2084",
                            "billingPeriodType": "YEAR",
                            "amount": "500.00"
                        }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(pay_resp.status(), StatusCode::CREATED);
        let sse_events = parse_sse_payment_events(
            &actix_web::body::to_bytes(pay_resp.into_body()).await.unwrap(),
        );
        assert_eq!(sse_events[1].0, "receipt_generated");
        let generated_url = sse_events[1].1["data"]["receiptUrl"]
            .as_str()
            .unwrap()
            .to_string();
        let expected_public_receipt = format!("https://billing.example.com{generated_url}");

        // 4. Webhook arrives after PDF completion with receiptUrl, transactionId, sthaniyaBranch, combined periods & items
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let wh = loop {
            if let Some(ev) = store.events().into_iter().find(|e| {
                e.payload.lodbod_payment_reference_id.as_deref() == Some(pay_ref.as_str())
            }) {
                break serde_json::to_value(&ev.payload).unwrap();
            }
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for E2E webhook");
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        };
        assert_eq!(wh["sthaniyaBranch"], "Loadboard sthaniya");
        assert_eq!(wh["transactionId"], tx_id);
        assert_eq!(wh["receiptUrl"], expected_public_receipt);
        assert_eq!(wh["billingPeriod"], "2083-04, 2083-05, 2083/2084");
        assert_eq!(wh["paymentMethod"], ONLINE_PAYMENT_METHOD_NP);
        assert_eq!(wh["items"].as_array().unwrap().len(), 3);

        // 5. Subsequent billing-details shows logoUrl + ONE aggregated paymentHistory entry with receiptUrl & items
        let bd2_resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::post()
                .uri("/api/integrations/lodbod/v1/vehicles/billing-details")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .set_json(serde_json::json!({
                    "vehicles": [
                        { "vehicleId": "96001", "vehicleNumber": "BHE-3-GA-9601", "sthaniyaBranch": "Loadboard sthaniya" }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(bd2_resp.status(), StatusCode::OK);
        let bd2_json: Value = actix_web::test::read_body_json(bd2_resp).await;
        assert_eq!(bd2_json["data"][0]["logoUrl"], logo_url);
        let ph = bd2_json["data"][0]["paymentHistory"].as_array().unwrap();
        assert_eq!(ph.len(), 1);
        assert_eq!(ph[0]["receiptUrl"], expected_public_receipt);
        assert_eq!(ph[0]["billingPeriod"], "2083-04, 2083-05, 2083/2084");
        assert_eq!(ph[0]["items"].as_array().unwrap().len(), 3);

        srv_handle.stop(true).await;
        let _ = srv_task.await;
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    }

    #[test]
    fn test_validate_bill_payload_rejects_empty_and_null() {
        assert!(validate_bill_payload_non_empty(None).is_err());
        assert!(validate_bill_payload_non_empty(Some(&Value::Null)).is_err());
        assert!(validate_bill_payload_non_empty(Some(&serde_json::json!({}))).is_err());
        assert!(validate_bill_payload_non_empty(Some(&serde_json::json!({ "status": "PAID" }))).is_err());
        assert!(validate_bill_payload_non_empty(Some(&serde_json::json!({ "items": [] }))).is_err());
        assert!(validate_bill_payload_non_empty(Some(&serde_json::json!({
            "items": [{ "title": "Fee", "amount": 100 }]
        })))
        .is_ok());
        assert!(validate_bill_payload_non_empty(Some(&serde_json::json!({ "total": 1000.0 }))).is_ok());
    }

    #[actix_web::test]
    async fn test_create_bill_generates_pdf_and_sends_webhook_with_receipt_url_and_transaction_id() {
        use actix_web::{App, HttpServer};
        let _env_guard = crate::mock_webhook::tests::LODBOD_WEBHOOK_ENV_LOCK
            .lock()
            .await;

        let store = std::sync::Arc::new(crate::mock_webhook::MockWebhookStore::new());
        let store_srv = store.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let port = listener.local_addr().unwrap().port();
        let srv = HttpServer::new(move || {
            App::new()
                .app_data(web::Data::new(store_srv.clone()))
                .configure(crate::mock_webhook::configure_routes)
        })
        .listen(listener)
        .unwrap()
        .workers(1)
        .run();
        let srv_handle = srv.handle();
        let srv_task = tokio::spawn(srv);

        let webhook_base = format!("http://127.0.0.1:{port}");
        let _vars = crate::mock_webhook::tests::EnvVarGuard::set(&[
            ("LODBOD_BASE_URL", None),
            ("LODBOD_WEBHOOK_BASE_URL", Some(&webhook_base)),
            ("PUBLIC_BASE_URL", Some("https://billing.example.com")),
        ]);

        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::BillingEntityResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(serde_json::json!({
                    "id": 1,
                    "name": "Loadboard Main Entity",
                    "code": "LB-ENT1",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({
                    "id": "1",
                    "code": "LBM",
                    "name": "Loadboard sthaniya Main",
                    "status": "ACTIVE",
                    "sanghBranch": "Loadboard sthaniya",
                    "billingEntityIds": [1]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghCode": "LB",
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": {
                        "currentFiscalYear": "2083/84",
                        "billingAccess": { "allowPreviousYear": true, "allowNextYear": true, "archivedYears": [] }
                    },
                    "integrations": {
                        "lodbod": {
                            "feeMappings": [{
                                "feeHeadId": "101",
                                "feeId": "FEE-01",
                                "feeTitle": "Sadahitkosh Sulka",
                                "billingPeriodType": "MONTH"
                            }]
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "id": 1,
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": "2083/84",
                    "billingEntityId": 1,
                    "vehicleType": "Truck 10 wheeler 17 ton",
                    "items": [{
                        "feeHeadId": "101",
                        "feeHead": "Sadahitkosh Sulka",
                        "amount": 2000.0,
                        "billingPeriodType": "MONTH"
                    }]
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
                    "VehicleId": 35997,
                    "VehicleNumber": "GA-23-KHA-3320",
                    "NormalizedVehicleNumber": "GA-23-KHA-3320",
                    "VehicleType": "Truck 10 wheeler 17 ton",
                    "sanghBranch": "Loadboard sthaniya",
                    "isBlacklisted": false,
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{
                        "Name": "Counter Bill Owner",
                        "Phone": "9841000001",
                        "OwnerId": 7001,
                        "Type": "INDIVIDUAL",
                        "SanghBranch": "Loadboard sthaniya"
                    }],
                    "metadata": { "tags": [], "isDisplaced": false }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({
                    "id": 10,
                    "email": "admin@loadboard.test",
                    "role": "Admin",
                    "sanghBranch": "Loadboard sthaniya",
                    "sthaniyaBranches": ["Loadboard sthaniya"]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let (s_data, db_state) =
            crate::access::test_helpers::create_offline_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
            cache.set_permissions_hydrated(true);
            let users: Vec<DatabaseResource> = cache
                .read_all(ResourceName::UserResource)
                .unwrap_or_default()
                .into_iter()
                .cloned()
                .collect();
            cache.sync_user_directory(users);
        }

        let app = actix_web::test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/bills")
                    .wrap(crate::middleware::AuthMiddleware::with_roles(&[
                        crate::roles::Roles::Admin,
                        crate::roles::Roles::SuperAdmin,
                    ]))
                    .route("/create", web::post().to(create_bill)),
            ),
        )
        .await;

        let admin_jwt = crate::auth::create_jwt_with_tenant_context(
            "admin@loadboard.test",
            &crate::roles::Roles::Admin,
            Some(10),
            None,
            Some("loadboard-sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .unwrap();

        let create_resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::post()
                .uri("/api/v1/bills/create?forced=true")
                .insert_header(("Authorization", format!("Bearer {admin_jwt}")))
                .set_json(serde_json::json!({
                    "inner_content": {
                        "sanghBranch": "Loadboard sthaniya",
                        "billingDate": "2026-10-28",
                        "fiscalYear": "2083/84",
                        "paymentMethod": "CASH",
                        "status": "PAID",
                        "total": 2000.0,
                        "branch": { "id": "1", "code": "LBM", "name": "Loadboard sthaniya Main" },
                        "vehicle": { "id": "35997", "vehicleNumber": "GA-23-KHA-3320" },
                        "items": [{
                            "feeHeadId": "101",
                            "title": "Sadahitkosh Sulka",
                            "amount": 2000.0,
                            "billingEntityId": "1",
                            "periodId": "2083-04"
                        }]
                    }
                }))
                .to_request(),
        )
        .await;
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let created_bill: Value = actix_web::test::read_body_json(create_resp).await;
        let bill_id = created_bill["id"].as_i64().unwrap() as i32;

        let events = store
            .wait_for_count(1, std::time::Duration::from_secs(5))
            .await
            .expect("webhook should arrive after counter bill PDF generation");
        assert_eq!(events.len(), 1);
        let wh = serde_json::to_value(&events[0].payload).unwrap();
        assert_eq!(wh["eventType"], "BILLING_PAYMENT_RECORDED");
        assert_eq!(wh["billingId"], format!("BILL-{bill_id}"));

        let wh_receipt_url = wh["receiptUrl"]
            .as_str()
            .expect("receiptUrl must be non-null string in create_bill webhook");
        assert!(wh_receipt_url.starts_with("https://billing.example.com/files/"));
        assert!(wh_receipt_url.ends_with(".pdf"));
        let expected_relative_url = wh_receipt_url
            .strip_prefix("https://billing.example.com")
            .unwrap();

        let wh_obj = wh.as_object().unwrap();
        assert!(wh_obj.contains_key("transactionId"));
        assert!(wh["transactionId"].is_null());
        assert!(!wh_obj.contains_key("esewaTransactionId"));

        // Verify persisted receiptStatus & receiptUrl in cache
        {
            let cache = s_data.cache.read().await;
            let cached_bill = cache
                .read_ref(ResourceName::BillResource, bill_id)
                .expect("bill in cache");
            let inner = cached_bill.inner_content.as_ref().unwrap();
            assert_eq!(inner["receiptStatus"], "GENERATED");
            assert_eq!(inner["receiptUrl"], expected_relative_url);
        }

        // Verify persisted receiptStatus & receiptUrl in DB
        {
            let guard = db_state.lock().await;
            let db_bill = guard
                .tables
                .get("billresource")
                .and_then(|rows| rows.iter().find(|r| r.id == Some(bill_id)))
                .expect("bill in mock DB");
            let inner = db_bill.inner_content.as_ref().unwrap();
            assert_eq!(inner["receiptStatus"], "GENERATED");
            assert_eq!(inner["receiptUrl"], expected_relative_url);
        }

        srv_handle.stop(true).await;
        let _ = srv_task.await;
    }

    #[actix_web::test]
    async fn test_get_valid_billing_sangh_branches_filters_rules_and_resolves_logos() {
        let s_data = create_mock_server_data().await;

        // 1. Unauthorized without Authorization header
        let unauth_resp = get_valid_billing_sangh_branches(
            actix_web::test::TestRequest::get().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
        let unauth_bytes = actix_web::body::to_bytes(unauth_resp.into_body())
            .await
            .expect("unauth body bytes");
        let unauth_body: Value = serde_json::from_slice(&unauth_bytes).expect("unauth json");
        assert_eq!(unauth_body["success"], false);
        assert_eq!(unauth_body["error"]["code"], "UNAUTHORIZED");

        // 2. Seed settings (logos) and billing rules across valid & invalid tenants
        {
            let mut cache = s_data.cache.write().await;

            // Narayani: relative logoUrl + active BILLING_RULE with direct title
            cache.write(
                ResourceName::SettingResource,
                1001,
                DatabaseResource {
                    id: Some(1001),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Narayani",
                        "logoUrl": "/files/narayani.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Narayani".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                2001,
                DatabaseResource {
                    id: Some(2001),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 500.0,
                        "name": "Membership Renewal",
                        "sanghBranch": "Narayani"
                    })),
                    external_content: None,
                    sangh_branch: Some("Narayani".to_string()),
                },
            );

            // Lumbini: absolute logoUrl + active BILLING_RULE whose title resolves via FEE_HEAD
            cache.write(
                ResourceName::SettingResource,
                1002,
                DatabaseResource {
                    id: Some(1002),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Lumbini",
                        "logoUrl": "https://cdn.example.com/lumbini.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                2002,
                DatabaseResource {
                    id: Some(2002),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "FEE_HEAD",
                        "status": "ACTIVE",
                        "id": 77,
                        "name": "Lumbini Annual Fee",
                        "sanghBranch": "Lumbini"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                2003,
                DatabaseResource {
                    id: Some(2003),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": "1200",
                        "feeHeadId": 77,
                        "sanghBranch": "Lumbini"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini".to_string()),
                },
            );

            // NoLogoSangh: active BILLING_RULE with NO logoUrl
            cache.write(
                ResourceName::BillingRuleResource,
                2004,
                DatabaseResource {
                    id: Some(2004),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 100,
                        "feeTitle": "Entry Fee",
                        "sanghBranch": "NoLogoSangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("NoLogoSangh".to_string()),
                },
            );

            // FeeHeadOnly: only FEE_HEAD, must be excluded
            cache.write(
                ResourceName::BillingRuleResource,
                2005,
                DatabaseResource {
                    id: Some(2005),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "FEE_HEAD",
                        "status": "ACTIVE",
                        "name": "Only Head",
                        "sanghBranch": "FeeHeadOnly"
                    })),
                    external_content: None,
                    sangh_branch: Some("FeeHeadOnly".to_string()),
                },
            );

            // InactiveOnly: INACTIVE and DELETED BILLING_RULE, must be excluded
            cache.write(
                ResourceName::BillingRuleResource,
                2006,
                DatabaseResource {
                    id: Some(2006),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "INACTIVE",
                        "amount": 300,
                        "name": "Old Fee",
                        "sanghBranch": "InactiveOnly"
                    })),
                    external_content: None,
                    sangh_branch: Some("InactiveOnly".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                2007,
                DatabaseResource {
                    id: Some(2007),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "DELETED",
                        "amount": 300,
                        "name": "Deleted Fee",
                        "sanghBranch": "InactiveOnly"
                    })),
                    external_content: None,
                    sangh_branch: Some("InactiveOnly".to_string()),
                },
            );

            // InvalidRule: missing amount and unresolvable title, must be excluded
            cache.write(
                ResourceName::BillingRuleResource,
                2008,
                DatabaseResource {
                    id: Some(2008),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "name": "No Amount",
                        "sanghBranch": "InvalidRule"
                    })),
                    external_content: None,
                    sangh_branch: Some("InvalidRule".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                2009,
                DatabaseResource {
                    id: Some(2009),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 250,
                        "feeHeadId": 99999,
                        "sanghBranch": "InvalidRule"
                    })),
                    external_content: None,
                    sangh_branch: Some("InvalidRule".to_string()),
                },
            );

            cache.mark_fully_loaded(ResourceName::BillingRuleResource);
            cache.mark_fully_loaded(ResourceName::SettingResource);
            cache.mark_fully_loaded(ResourceName::BranchResource);
            cache.mark_fully_loaded(ResourceName::BillingEntityResource);
        }

        // 3. Authorized HTTP request via Actix router
        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(s_data.clone())
                .service(
                    web::scope("/api/integrations/lodbod/v1").route(
                        "/sangh-branches",
                        web::get().to(get_valid_billing_sangh_branches),
                    ),
                ),
        )
        .await;

        let resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/api/integrations/lodbod/v1/sangh-branches")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = actix_web::test::read_body_json(resp).await;
        assert_eq!(body["success"], true);

        let data = body["data"].as_array().expect("data must be an array");
        assert_eq!(data.len(), 3, "unexpected branches returned: {data:?}");

        let find = |slug: &str| {
            data.iter()
                .find(|item| item["slug"] == slug)
                .unwrap_or_else(|| panic!("missing slug {slug} in {data:?}"))
        };

        let lumbini = find("lumbini");
        assert_eq!(lumbini["sanghBranch"], "Lumbini");
        assert_eq!(lumbini["logoUrl"], "https://cdn.example.com/lumbini.png");
        assert_eq!(lumbini["activeBillingRulesCount"], 1);

        let narayani = find("narayani");
        assert_eq!(narayani["sanghBranch"], "Narayani");
        assert_eq!(narayani["logoUrl"], "/files/narayani.png");
        assert_eq!(narayani["activeBillingRulesCount"], 1);

        let no_logo = find("nologosangh");
        assert_eq!(no_logo["sanghBranch"], "NoLogoSangh");
        assert!(no_logo["logoUrl"].is_null());
        assert_eq!(no_logo["activeBillingRulesCount"], 1);
    }

    #[actix_web::test]
    async fn test_get_valid_billing_sangh_branches_resolves_billing_entity_and_nested_setting_logos() {
        let s_data = create_mock_server_data().await;
        {
            let mut cache = s_data.cache.write().await;

            // Tenant A (Loadboard sthaniya): SettingResource has NO logoUrl (only billing.vat.billingEntityIds: ["10"]),
            // BranchResource links [10], BillingEntityResource id 10 has sangh_branch=None, Default=true, Status=ACTIVE.
            cache.write(
                ResourceName::SettingResource,
                3001,
                DatabaseResource {
                    id: Some(3001),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "billing": { "vat": { "enabled": true, "billingEntityIds": ["10"] } }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                3101,
                DatabaseResource {
                    id: Some(3101),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "name": "Main",
                        "billingEntityIds": [10],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingEntityResource,
                10,
                DatabaseResource {
                    id: Some(10),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(serde_json::json!({
                        "Entity": "Narayani Sangh",
                        "Status": "ACTIVE",
                        "Default": true,
                        "logoUrl": "/files/narayani-logo.png"
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                3201,
                DatabaseResource {
                    id: Some(3201),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 500,
                        "name": "Monthly Fee",
                        "billingEntityId": "10",
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );

            // Tenant B (Lumbini-sangh): SettingResource has sangh_branch=None and ONLY integrations.tqms.SanghBranch
            // + logoUrl, which must win over BillingEntityResource logo.
            cache.write(
                ResourceName::SettingResource,
                3002,
                DatabaseResource {
                    id: Some(3002),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "integrations": { "tqms": { "SanghBranch": "Lumbini-sangh" } },
                        "logoUrl": "/files/lumbini-setting.png"
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::BillingEntityResource,
                14,
                DatabaseResource {
                    id: Some(14),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(serde_json::json!({
                        "Entity": "Lumbini Sangh",
                        "Status": "ACTIVE",
                        "Default": true,
                        "sanghBranch": "Lumbini-sangh",
                        "logoUrl": "/files/lumbini-entity.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini-sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                3202,
                DatabaseResource {
                    id: Some(3202),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 700,
                        "name": "Lumbini Fee",
                        "sanghBranch": "Lumbini-sangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini-sangh".to_string()),
                },
            );

            // Tenant C (Pokhara Sangh): INACTIVE id 20 vs ACTIVE Default id 21
            cache.write(
                ResourceName::BillingEntityResource,
                20,
                DatabaseResource {
                    id: Some(20),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(serde_json::json!({
                        "Entity": "Old Pokhara",
                        "Status": "INACTIVE",
                        "Default": true,
                        "sanghBranch": "Pokhara Sangh",
                        "logoUrl": "/files/old-inactive.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Pokhara Sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingEntityResource,
                21,
                DatabaseResource {
                    id: Some(21),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(serde_json::json!({
                        "Entity": "Active Pokhara",
                        "Status": "ACTIVE",
                        "Default": true,
                        "sanghBranch": "Pokhara Sangh",
                        "logoUrl": "/files/pokhara-active.png"
                    })),
                    external_content: None,
                    sangh_branch: Some("Pokhara Sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                3203,
                DatabaseResource {
                    id: Some(3203),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 900,
                        "name": "Pokhara Fee",
                        "sanghBranch": "Pokhara Sangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Pokhara Sangh".to_string()),
                },
            );

            // Tenant D (NoLogoSangh): no SettingResource logoUrl and no linked BillingEntityResource -> null
            cache.write(
                ResourceName::BillingRuleResource,
                3204,
                DatabaseResource {
                    id: Some(3204),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 100,
                        "name": "Entry Fee",
                        "sanghBranch": "NoLogoSangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("NoLogoSangh".to_string()),
                },
            );

            cache.mark_fully_loaded(ResourceName::BillingRuleResource);
            cache.mark_fully_loaded(ResourceName::SettingResource);
            cache.mark_fully_loaded(ResourceName::BranchResource);
            cache.mark_fully_loaded(ResourceName::BillingEntityResource);
        }

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(s_data)
                .service(
                    web::scope("/api/integrations/lodbod/v1").route(
                        "/sangh-branches",
                        web::get().to(get_valid_billing_sangh_branches),
                    ),
                ),
        )
        .await;

        let resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/api/integrations/lodbod/v1/sangh-branches")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = actix_web::test::read_body_json(resp).await;
        let data = body["data"].as_array().expect("data must be an array");
        let find = |slug: &str| {
            data.iter()
                .find(|item| item["slug"] == slug)
                .unwrap_or_else(|| panic!("missing slug {slug} in {data:?}"))
        };

        let expected_a = resolve_public_asset_url("/files/narayani-logo.png");
        let expected_b = resolve_public_asset_url("/files/lumbini-setting.png");
        let expected_c = resolve_public_asset_url("/files/pokhara-active.png");

        assert_eq!(find("loadboard-sthaniya")["logoUrl"], expected_a);
        assert_eq!(find("lumbini-sangh")["logoUrl"], expected_b);
        assert_eq!(find("pokhara-sangh")["logoUrl"], expected_c);
        assert!(find("nologosangh")["logoUrl"].is_null());
    }

    #[actix_web::test]
    async fn test_sangh_branches_live_shape_narayani_and_lumbini_logos() {
        let s_data = create_mock_server_data().await;
        {
            let mut cache = s_data.cache.write().await;

            // Narayani (Loadboard sthaniya): exact live shape
            cache.write(
                ResourceName::SettingResource,
                13,
                DatabaseResource {
                    id: Some(13),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Loadboard sthaniya",
                        "integrations": { "tqms": { "SanghBranch": "Loadboard sthaniya" } },
                        "billing": { "vat": { "rate": 13, "enabled": true, "billingEntityIds": ["10"] } }
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BranchResource,
                13,
                DatabaseResource {
                    id: Some(13),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: Some(serde_json::json!({
                        "name": "Mukhya sakha",
                        "billingEntityIds": [10],
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingEntityResource,
                10,
                DatabaseResource {
                    id: Some(10),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(serde_json::json!({
                        "Entity": "नारायणी यातायात व्यवसायी संघ",
                        "Status": "ACTIVE",
                        "Default": true,
                        "logoUrl": "/files/1798534732058956718-4-narayani-logo.png"
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                208,
                DatabaseResource {
                    id: Some(208),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 1000,
                        "feeHead": { "id": 175, "name": "DevTestRule" },
                        "billingEntityId": 10,
                        "sanghBranch": "Loadboard sthaniya"
                    })),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                },
            );

            // Lumbini (Lumbini-sangh): exact live shape, with vat.billingEntityIds=[] to also verify org-name fallback
            cache.write(
                ResourceName::SettingResource,
                14,
                DatabaseResource {
                    id: Some(14),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "sanghBranch": "Lumbini-sangh",
                        "sanghCode": "LB",
                        "integrations": { "tqms": { "SanghBranch": "Lumbini-sangh" } },
                        "billing": { "vat": { "rate": 13, "enabled": false, "billingEntityIds": [] } }
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini-sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::SettingResource,
                15,
                DatabaseResource {
                    id: Some(15),
                    resource_name: Some(ResourceName::SettingResource),
                    inner_content: Some(serde_json::json!({
                        "key": "pdf-template",
                        "sanghBranch": "Lumbini-sangh",
                        "manifest": {
                            "branchName": "Lumbini-sangh",
                            "branchSlug": "lumbini-sangh",
                            "branding": {
                                "organizationName": "लुम्बिनी ट्रक यातायात व्यवसायी संघ"
                            }
                        }
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini-sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingEntityResource,
                14,
                DatabaseResource {
                    id: Some(14),
                    resource_name: Some(ResourceName::BillingEntityResource),
                    inner_content: Some(serde_json::json!({
                        "Entity": "लुम्बिनी ट्रक यातायात व्यवसायी संघ",
                        "Status": "ACTIVE",
                        "Default": true,
                        "logoUrl": "/files/1798534251007654459-3-lumbini-logo.png"
                    })),
                    external_content: None,
                    sangh_branch: None,
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                200,
                DatabaseResource {
                    id: Some(200),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "FEE_HEAD",
                        "status": "ACTIVE",
                        "id": 200,
                        "name": "मसिक दुर्घटना शूल्क",
                        "sanghBranch": "Lumbini-sangh",
                        "sthaniyaBranch": "Lumbini-sangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini-sangh".to_string()),
                },
            );
            cache.write(
                ResourceName::BillingRuleResource,
                201,
                DatabaseResource {
                    id: Some(201),
                    resource_name: Some(ResourceName::BillingRuleResource),
                    inner_content: Some(serde_json::json!({
                        "resourceType": "BILLING_RULE",
                        "status": "ACTIVE",
                        "amount": 500,
                        "feeHeadId": 200,
                        "sanghBranch": "Lumbini-sangh",
                        "sthaniyaBranch": "Lumbini-sangh"
                    })),
                    external_content: None,
                    sangh_branch: Some("Lumbini-sangh".to_string()),
                },
            );

            cache.mark_fully_loaded(ResourceName::BillingRuleResource);
            cache.mark_fully_loaded(ResourceName::SettingResource);
            cache.mark_fully_loaded(ResourceName::BranchResource);
            cache.mark_fully_loaded(ResourceName::BillingEntityResource);
        }

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(s_data)
                .service(
                    web::scope("/api/integrations/lodbod/v1").route(
                        "/sangh-branches",
                        web::get().to(get_valid_billing_sangh_branches),
                    ),
                ),
        )
        .await;

        let resp = actix_web::test::call_service(
            &app,
            actix_web::test::TestRequest::get()
                .uri("/api/integrations/lodbod/v1/sangh-branches")
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = actix_web::test::read_body_json(resp).await;
        let data = body["data"].as_array().expect("data must be an array");
        let find = |slug: &str| {
            data.iter()
                .find(|item| item["slug"] == slug)
                .unwrap_or_else(|| panic!("missing slug {slug} in {data:?}"))
        };

        assert_eq!(
            find("loadboard-sthaniya")["logoUrl"],
            resolve_public_asset_url("/files/1798534732058956718-4-narayani-logo.png")
        );
        assert_eq!(
            find("lumbini-sangh")["logoUrl"],
            resolve_public_asset_url("/files/1798534251007654459-3-lumbini-logo.png")
        );
    }

    #[actix_web::test]
    async fn test_lodbod_receipt_url_never_null_across_billing_details_status_and_webhooks() {
        let _env_guard = crate::mock_webhook::tests::LODBOD_WEBHOOK_ENV_LOCK
            .lock()
            .await;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = std::sync::Arc::new(crate::mock_webhook::MockWebhookStore::default());
        let store_srv = store.clone();
        let srv = actix_web::HttpServer::new(move || {
            actix_web::App::new()
                .app_data(web::Data::new(store_srv.clone()))
                .configure(crate::mock_webhook::configure_routes)
        })
        .listen(listener)
        .unwrap()
        .workers(1)
        .run();
        let srv_handle = srv.handle();
        let srv_task = tokio::spawn(srv);

        let webhook_base = format!("http://127.0.0.1:{port}/");
        let _vars = crate::mock_webhook::tests::EnvVarGuard::set(&[
            ("LODBOD_SERVICE_TOKEN", Some("lodbod-service-secret")),
            ("LODBOD_WEBHOOK_BASE_URL", Some(&webhook_base)),
            ("ECHO_LODBOD_BILL_WEBHOOK", Some("true")),
            ("PUBLIC_BASE_URL", Some("https://billing.example.com")),
        ]);

        let uniq = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let pay_ref = format!("LB-BACKFILL-{uniq}");
        let tx_id = format!("TX-BACKFILL-{uniq}");

        let mut state = crate::access::test_helpers::MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": "Loadboard sthaniya",
                    "sanghCode": "LBS",
                    "activeFiscalYear": "2083/2084",
                    "billing": { "fiscalYear": "2083/2084" }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": "97001",
                    "VehicleNumber": "BA-9-GA-9701",
                    "VehicleType": "Truck",
                    "sanghBranch": "Loadboard sthaniya",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{
                        "Name": "Test Owner",
                        "Phone": "9800000001",
                        "Address": "Kathmandu",
                        "Type": "Main Owner",
                        "SanghBranch": "Loadboard sthaniya"
                    }]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(501),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "resourceType": "FEE_HEAD",
                    "name": "Sadahitkosh Sulka",
                    "status": "ACTIVE",
                    "fiscalYear": "2083/84",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        state.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(502),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "resourceType": "BILLING_RULE",
                    "feeHead": { "id": 501, "name": "Sadahitkosh Sulka" },
                    "feeHeadId": 501,
                    "amount": 2000,
                    "billingPeriodType": "MONTH",
                    "scope": "COMMON",
                    "status": "ACTIVE",
                    "fiscalYear": "2083/84",
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        // Legacy counter bill WITHOUT receiptUrl
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(901),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": format!("MAIN.901.{uniq}"),
                    "billingDate": "2026-08-01",
                    "periodStart": "2026-07-17",
                    "periodEnd": "2026-08-16",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "नगद",
                    "status": "PAID",
                    "total": 2000.0,
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "97001", "vehicleNumber": "BA-9-GA-9701" },
                    "items": [
                        { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": 502, "feeHeadId": 501, "periodId": "2083-04" }
                    ]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        // Legacy Lodbod online bill WITHOUT receiptUrl
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(902),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": format!("ONL-902-{uniq}"),
                    "billingDate": "2026-09-01",
                    "periodStart": "2026-08-17",
                    "periodEnd": "2026-09-16",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "अनलाइन",
                    "paymentGateway": "esewa",
                    "lodbodPaymentReferenceId": pay_ref,
                    "transactionId": tx_id,
                    "status": "PAID",
                    "total": 2000.0,
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "97001", "vehicleNumber": "BA-9-GA-9701" },
                    "items": [
                        { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": 502, "feeHeadId": 501, "periodId": "2083-05" }
                    ]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let (s_data, db_state) =
            crate::access::test_helpers::create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }

        // 1. billing-details backfills non-null public receiptUrl for all legacy bills
        let bd_resp = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "97001".to_string(),
                    vehicle_number: "BA-9-GA-9701".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(bd_resp.status(), StatusCode::OK);
        let bd_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(bd_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let ph = bd_json["data"][0]["paymentHistory"].as_array().unwrap();
        assert_eq!(ph.len(), 2);
        let mut first_urls: HashMap<String, String> = HashMap::new();
        for item in ph {
            let bid = item["billingId"].as_str().unwrap().to_string();
            let url = item["receiptUrl"]
                .as_str()
                .unwrap_or_else(|| panic!("receiptUrl must not be null for {bid}: {item}"));
            assert!(
                url.starts_with("https://billing.example.com/files/") && url.contains("receipt-"),
                "unexpected receiptUrl for {bid}: {url}"
            );
            let stored_name = url
                .trim_start_matches("https://billing.example.com/files/");
            let stored_path = std::env::temp_dir()
                .join("narayani_test_pdf_uploads")
                .join(stored_name);
            let bytes = std::fs::read(&stored_path).expect("rendered PDF must exist on disk");
            assert!(bytes.starts_with(b"%PDF-1.4\n"));
            first_urls.insert(bid, url.to_string());
        }

        // Verify persisted in both cache & DB
        {
            let cache = s_data.cache.read().await;
            for bill_id in [901, 902] {
                let res = cache.read_ref(ResourceName::BillResource, bill_id).unwrap();
                assert_eq!(
                    res.inner_content.as_ref().unwrap()["receiptStatus"],
                    "GENERATED"
                );
                assert!(extract_persisted_bill_receipt_url(res).is_some());
            }
        }
        {
            let guard = db_state.lock().await;
            let bills = guard.tables.get("billresource").unwrap();
            for bill_id in [901, 902] {
                let b = bills.iter().find(|r| r.id == Some(bill_id)).unwrap();
                assert!(extract_persisted_bill_receipt_url(b).is_some());
            }
        }

        // 2. Second billing-details call is idempotent (same receiptUrls)
        let bd_resp_2 = get_vehicle_billing_details(
            actix_web::test::TestRequest::post()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Json(GetVehicleBillingDetailsRequest {
                vehicles: vec![LodbodVehicleQuery {
                    vehicle_id: "97001".to_string(),
                    vehicle_number: "BA-9-GA-9701".to_string(),
                    sthaniya_branch: "Loadboard sthaniya".to_string(),
                }],
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(bd_resp_2.status(), StatusCode::OK);
        let bd_json_2: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(bd_resp_2.into_body()).await.unwrap(),
        )
        .unwrap();
        for item in bd_json_2["data"][0]["paymentHistory"].as_array().unwrap() {
            let bid = item["billingId"].as_str().unwrap();
            assert_eq!(item["receiptUrl"].as_str(), first_urls.get(bid).map(String::as_str));
        }

        // 3. Receipt status endpoints (single ref and "all") backfill non-null receiptUrl even when cleared
        {
            let mut cache = s_data.cache.write().await;
            if let Some(mut b) = cache.read(ResourceName::BillResource, 902) {
                if let Some(Value::Object(ref mut m)) = b.inner_content {
                    m.remove("receiptUrl");
                    m.remove("receiptStatus");
                }
                cache.write(ResourceName::BillResource, 902, b);
            }
        }
        let st_single_resp = get_payment_receipt_status(
            actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Path::from(pay_ref.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(st_single_resp.status(), StatusCode::OK);
        let st_single_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(st_single_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let st_v = &st_single_json["data"]["vehicles"][0];
        assert_eq!(st_v["receiptStatus"], "GENERATED");
        assert!(st_v["receiptUrl"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://billing.example.com/files/")
                && u.contains("receipt-")));

        // Clear again and verify "all" branch also backfills
        {
            let mut cache = s_data.cache.write().await;
            if let Some(mut b) = cache.read(ResourceName::BillResource, 902) {
                if let Some(Value::Object(ref mut m)) = b.inner_content {
                    m.remove("receiptUrl");
                    m.remove("receiptStatus");
                }
                cache.write(ResourceName::BillResource, 902, b);
            }
        }
        let st_all_resp = get_payment_receipt_status(
            actix_web::test::TestRequest::get()
                .insert_header(("Authorization", "Bearer lodbod-service-secret"))
                .to_http_request(),
            web::Path::from("all".to_string()),
            s_data.clone(),
        )
        .await;
        assert_eq!(st_all_resp.status(), StatusCode::OK);
        let st_all_json: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(st_all_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let found_ref = st_all_json["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["lodbodPaymentReferenceId"] == pay_ref)
            .expect("pay_ref present in /payments/all/vehicle-receipts");
        assert_eq!(found_ref["vehicles"][0]["receiptStatus"], "GENERATED");
        assert!(found_ref["vehicles"][0]["receiptUrl"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://billing.example.com/files/")
                && u.contains("receipt-")));

        // 4. modify_bill and rollback_bill webhooks emit non-null receiptUrl even when bill & previous_state lack one
        let mod_target_id = 903;
        let mod_target = DatabaseResource {
            id: Some(mod_target_id),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({
                "receiptNumber": format!("MAIN.903.{uniq}"),
                "billingDate": "2026-08-01",
                "periodStart": "2026-07-17",
                "periodEnd": "2026-08-16",
                "fiscalYear": "2083/84",
                "paymentMethod": "नगद",
                "status": "PAID",
                "total": 2000.0,
                "sanghBranch": "Loadboard sthaniya",
                "vehicle": { "id": "97001", "vehicleNumber": "BA-9-GA-9701" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": 502, "feeHeadId": 501, "periodId": "2083-04" }
                ]
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        s_data
            .cache
            .write()
            .await
            .write(ResourceName::BillResource, mod_target_id, mod_target.clone());
        let _ = s_data
            .db
            .create_resource(ResourceName::BillResource, &mod_target)
            .await;

        let mod_resp = modify_bill(
            web::Path::from(mod_target_id),
            web::Json(DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "sanghBranch": "Loadboard sthaniya",
                    "billingDate": "2026-08-02",
                    "periodStart": "2026-07-17",
                    "periodEnd": "2026-08-16",
                    "fiscalYear": "2083/84",
                    "paymentMethod": "नगद",
                    "status": "PAID",
                    "total": 2000.0,
                    "vehicle": { "id": "97001", "vehicleNumber": "BA-9-GA-9701" },
                    "items": [
                        { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": 502, "feeHeadId": 501, "periodId": "2083-04" }
                    ]
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            }),
            actix_web::test::TestRequest::put().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(mod_resp.status(), StatusCode::OK);
        let mod_bill: DatabaseResource = serde_json::from_slice(
            &actix_web::body::to_bytes(mod_resp.into_body()).await.unwrap(),
        )
        .unwrap();
        let mod_id = mod_bill.id.unwrap();

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mod_wh = loop {
            if let Some(ev) = store.events().into_iter().find(|e| {
                e.payload.event_type == "BILLING_PAYMENT_CHANGED"
                    && e.payload.billing_id == format!("BILL-{mod_id}")
            }) {
                break serde_json::to_value(&ev.payload).unwrap();
            }
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for modify webhook");
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        };
        assert!(mod_wh["receiptUrl"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://billing.example.com/files/")
                && u.contains("receipt-")));

        // Rollback mod_target_id (whose orig_inner had NO receiptUrl) -> webhook must still emit non-null receiptUrl
        let rb_resp = rollback_bill(
            web::Path::from(mod_target_id.to_string()),
            actix_web::test::TestRequest::post().to_http_request(),
            s_data.clone(),
        )
        .await;
        assert_eq!(rb_resp.status(), StatusCode::OK);

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let rb_wh = loop {
            if let Some(ev) = store.events().into_iter().find(|e| {
                e.payload.event_type == "BILLING_PAYMENT_CHANGED"
                    && e.payload.billing_id == format!("BILL-{mod_target_id}")
            }) {
                break serde_json::to_value(&ev.payload).unwrap();
            }
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for rollback webhook");
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        };
        assert_eq!(rb_wh["paymentStatus"], "PAID");
        assert!(rb_wh["receiptUrl"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://billing.example.com/files/")
                && u.contains("receipt-")));

        srv_handle.stop(true).await;
        let _ = srv_task.await;
    }
}
