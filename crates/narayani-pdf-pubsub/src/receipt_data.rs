use crate::branch_registry::{BranchBranding, ContactBranch};
use crate::nepali_format::{
    amount_to_nepali_words, format_ad_or_bs_to_bs_nepali, format_bs_period_id_range,
    format_kathmandu_date_bs_np, format_kathmandu_date_en, format_kathmandu_time_24h_np,
    format_kathmandu_time_24h_np_dt, format_nepali_currency_slash, is_fiscal_year_period_id,
    parse_timestamp_or_now, to_nepali_digits,
};
use crate::PdfRenderJob;
use narayani_date::canonical_fiscal_year_short;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptItem {
    pub sn: String,
    pub description: String,
    pub rate: String,
    pub amount: String,
    pub remarks: String,
}

/// Normalized presentation data mapped from `BillResource` + `BranchBranding`.
#[derive(Debug, Clone)]
pub struct ReceiptRenderData {
    // Organization branding
    pub organization_name: String,
    pub office_address: String,
    pub regional_office_text: String,
    pub organization_purpose: String,
    pub receipt_title: String,
    pub registration_number: Option<String>,
    pub pan_number: Option<String>,
    pub contact_branches: Vec<ContactBranch>,

    // Header meta & status
    pub receipt_number: String,
    pub branch_name: String,
    pub billing_date_bs: String,
    pub created_time: String,
    pub is_voided: bool,

    // Party, vehicle & period details
    pub is_general_bill: bool,
    pub owner_name: String,
    pub operator_name: Option<String>,
    pub customer_name: String,
    pub customer_pan: Option<String>,
    pub phone: Option<String>,
    pub address: String,
    pub vehicle_number: String,
    pub vehicle_type: Option<String>,
    pub vehicle_route: String,
    pub fiscal_year: String,
    pub period_start_bs: String,
    pub period_end_bs: String,

    // Line items, totals & remarks
    pub items: Vec<ReceiptItem>,
    pub has_discount: bool,
    pub discount_formatted: String,
    pub has_vat: bool,
    pub vat_formatted: String,
    pub vat_rate_pct: Option<f64>,
    pub total_formatted: String,
    pub amount_in_words_np: String,
    pub note_or_payment_method: String,
    pub show_copy_label: bool,
    pub is_multi_copy: bool,
    pub copy_number_np: String,

    // Footer metadata
    pub printed_date_en: String,
    pub printed_date_np: String,
    pub printed_time: String,
    pub issued_by: String,
}

fn translate_payment_method_np(raw: &str) -> Cow<'_, str> {
    let trimmed = raw.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "cash" => Cow::Borrowed("नगद"),
        "esewa" | "e-sewa" => Cow::Borrowed("इसेवा"),
        "bank transfer" | "bank_transfer" | "bank" => Cow::Borrowed("बैंक ट्रान्सफर"),
        "cheque" | "check" => Cow::Borrowed("चेक"),
        "online" => Cow::Borrowed("अनलाइन"),
        "khalti" => Cow::Borrowed("खल्ती"),
        "fonepay" => Cow::Borrowed("फोनपे"),
        "connectips" | "connect ips" => Cow::Borrowed("कनेक्ट आइपिएस"),
        _ => Cow::Borrowed(trimmed),
    }
}

fn non_empty_str(v: Option<&Value>) -> Option<String> {
    v.and_then(|val| match val {
        Value::String(s) => {
            let t = s.trim();
            (!t.is_empty()).then(|| t.to_string())
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    })
}

fn value_as_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().replace(',', "").parse::<f64>().ok(),
        _ => None,
    }
}

fn value_as_u64(v: Option<&Value>) -> Option<u64> {
    match v? {
        Value::Number(n) => n.as_u64().or_else(|| n.as_f64().map(|f| f.round() as u64)),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn unwrap_bill_content<'a>(payload: &'a Value) -> &'a Value {
    payload
        .get("inner_content")
        .filter(|v| v.is_object())
        .unwrap_or(payload)
}

impl ReceiptRenderData {
    /// Map a `PdfRenderJob` + `BranchBranding` using the reconciled Priority 1-4 rules.
    pub fn from_job(job: &PdfRenderJob, branding: &BranchBranding) -> Self {
        let content = unwrap_bill_content(&job.bill_payload);
        let root_created_at = non_empty_str(job.bill_payload.get("createdAt"))
            .or_else(|| non_empty_str(job.bill_payload.get("external_content").and_then(|e| e.get("createdAt"))));

        // Branding with optional per-bill organization overrides
        let org_obj = content.get("organization");
        let organization_name = non_empty_str(org_obj.and_then(|o| o.get("name")))
            .unwrap_or_else(|| branding.organization_name.clone());
        let office_address = non_empty_str(org_obj.and_then(|o| o.get("address")))
            .unwrap_or_else(|| branding.office_address.clone());
        let regional_office_text = non_empty_str(org_obj.and_then(|o| o.get("regionalOfficeText")))
            .unwrap_or_else(|| branding.regional_office_text.clone());
        let organization_purpose = non_empty_str(org_obj.and_then(|o| o.get("purpose")))
            .unwrap_or_else(|| branding.organization_purpose.clone());
        let receipt_title = non_empty_str(org_obj.and_then(|o| o.get("receiptTitle")))
            .unwrap_or_else(|| branding.receipt_title.clone());
        let registration_number = non_empty_str(
            content
                .get("registrationNumber")
                .or_else(|| content.get("regNumber"))
                .or_else(|| org_obj.and_then(|o| o.get("registrationNumber"))),
        )
        .or_else(|| branding.registration_number.clone())
        .map(|s| to_nepali_digits(&s));
        let pan_number = non_empty_str(
            content
                .get("panNumber")
                .or_else(|| content.get("pan"))
                .or_else(|| org_obj.and_then(|o| o.get("panNumber"))),
        )
        .or_else(|| branding.pan_number.clone())
        .map(|s| to_nepali_digits(&s));

        // Billing type & void status
        let billing_type_raw = non_empty_str(content.get("billingType"))
            .map(|s| s.to_ascii_uppercase())
            .unwrap_or_default();
        let has_vehicle = content.get("vehicle").is_some_and(|v| v.is_object());
        let has_customer = content.get("customer").is_some_and(|v| v.is_object());
        let is_general_bill =
            billing_type_raw == "GENERAL" || (!has_vehicle && has_customer);

        let status_upper = non_empty_str(content.get("status"))
            .map(|s| s.to_ascii_uppercase())
            .unwrap_or_default();
        let is_voided = matches!(status_upper.as_str(), "CANCELLED" | "CANCELED" | "VOID");

        // Header meta & branch info
        let branch_obj = content.get("branch");
        let branch_code = non_empty_str(
            branch_obj.and_then(|b| {
                b.get("BranchCode")
                    .or_else(|| b.get("branchCode"))
                    .or_else(|| b.get("code"))
            }),
        )
        .unwrap_or_else(|| branding.default_branch_code.clone());
        let branch_name = non_empty_str(branch_obj.and_then(|b| b.get("name")))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                if branding.default_branch_name.is_empty() {
                    "—".to_string()
                } else {
                    branding.default_branch_name.clone()
                }
            });

        let bill_id = job
            .bill_payload
            .get("id")
            .and_then(|v| v.as_i64())
            .filter(|&id| id > 0)
            .unwrap_or(job.bill_id as i64);

        let raw_receipt_number = non_empty_str(content.get("receiptNumber"))
            .or_else(|| {
                let r = job.receipt_number.trim();
                (!r.is_empty()).then(|| r.to_string())
            })
            .unwrap_or_else(|| {
                if branch_code.is_empty() {
                    bill_id.to_string()
                } else {
                    format!("{branch_code}.{bill_id}")
                }
            });
        let receipt_number = to_nepali_digits(&raw_receipt_number);

        let raw_billing_date = non_empty_str(content.get("billingDate"))
            .or_else(|| non_empty_str(content.get("billing_date")))
            .or_else(|| non_empty_str(content.get("paymentDate")))
            .or_else(|| non_empty_str(content.get("paidAt")))
            .or_else(|| non_empty_str(content.get("paymentVerifiedAt")))
            .or_else(|| non_empty_str(content.get("createdAt")))
            .or_else(|| root_created_at.clone())
            .unwrap_or_else(|| job.processed_at.clone());

        let billing_date_bs =
            format_ad_or_bs_to_bs_nepali(&raw_billing_date).unwrap_or_else(|| "—".to_string());

        let raw_created_time = non_empty_str(content.get("createdAt"))
            .or(root_created_at)
            .or_else(|| non_empty_str(content.get("paidAt")))
            .or_else(|| non_empty_str(content.get("paymentVerifiedAt")))
            .or_else(|| {
                let d: String = raw_billing_date.chars().take(10).collect();
                (d.len() == 10).then(|| format!("{d}T00:00:00"))
            })
            .unwrap_or_else(|| job.processed_at.clone());
        let created_time =
            format_kathmandu_time_24h_np(&raw_created_time).unwrap_or_else(|| "००:००:००".to_string());

        // Party & Vehicle details
        let vehicle_obj = content.get("vehicle");
        let customer_obj = content.get("customer");

        let owner_name = non_empty_str(vehicle_obj.and_then(|v| v.get("ownerName")))
            .or_else(|| non_empty_str(vehicle_obj.and_then(|v| v.get("operatorName"))))
            .unwrap_or_else(|| "—".to_string());
        let operator_name = non_empty_str(vehicle_obj.and_then(|v| v.get("operatorName")))
            .filter(|op| !op.eq_ignore_ascii_case(owner_name.trim()));
        let customer_name = non_empty_str(customer_obj.and_then(|c| c.get("name")))
            .or_else(|| non_empty_str(vehicle_obj.and_then(|v| v.get("ownerName"))))
            .unwrap_or_else(|| "—".to_string());
        let customer_pan = non_empty_str(
            customer_obj.and_then(|c| c.get("panNumber").or_else(|| c.get("pan"))),
        )
        .map(|s| to_nepali_digits(&s));
        let phone = non_empty_str(customer_obj.and_then(|c| c.get("phone")))
            .or_else(|| non_empty_str(vehicle_obj.and_then(|v| v.get("smsPhone"))))
            .or_else(|| non_empty_str(vehicle_obj.and_then(|v| v.get("phone"))));
        let address = non_empty_str(customer_obj.and_then(|c| c.get("address")))
            .or_else(|| non_empty_str(vehicle_obj.and_then(|v| v.get("address"))))
            .unwrap_or_else(|| "—".to_string());

        let vehicle_number = non_empty_str(vehicle_obj.and_then(|v| v.get("vehicleNumber")))
            .or_else(|| {
                let vn = job.vehicle_number.trim();
                (!vn.is_empty()).then(|| vn.to_string())
            })
            .unwrap_or_else(|| "—".to_string());
        let vehicle_type = non_empty_str(vehicle_obj.and_then(|v| v.get("vehicleType")));
        let vehicle_route = if is_general_bill {
            String::new()
        } else {
            non_empty_str(vehicle_obj.and_then(|v| v.get("route"))).unwrap_or_default()
        };

        let raw_fy = non_empty_str(content.get("fiscalYear"))
            .or_else(|| non_empty_str(content.get("fiscalYearName")))
            .or_else(|| non_empty_str(content.get("fiscalYearId")))
            .unwrap_or_else(|| "—".to_string());
        let canonical_fy = canonical_fiscal_year_short(&raw_fy);
        let base_fy = if canonical_fy.is_empty() {
            raw_fy
        } else {
            canonical_fy
        };
        let bill_fy_canonical = if base_fy == "—" {
            String::new()
        } else {
            base_fy.clone()
        };
        let fiscal_year = to_nepali_digits(&base_fy);

        let (period_start_bs, period_end_bs) = extract_period_bs_bounds(content);

        // Items (render-time aggregation per fee head/period kind/unit rate/fiscal year), totals & remarks
        let items_slice = content
            .get("items")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let (items, computed_subtotal) =
            aggregate_receipt_items(items_slice, &bill_fy_canonical);

        let subtotal = value_as_f64(content.get("subtotal")).unwrap_or(computed_subtotal);
        let discount = value_as_f64(content.get("discount")).unwrap_or(0.0);
        let vat_amount =
            value_as_f64(content.get("vatAmount").or_else(|| content.get("vat_amount")))
                .unwrap_or(0.0);
        let vat_rate_pct =
            value_as_f64(content.get("vatRatePct").or_else(|| content.get("vat_rate_pct")))
                .filter(|&r| r > 0.0 && r.is_finite());
        let has_discount = discount > 0.0;
        let has_vat = vat_amount > 0.004;
        let total = value_as_f64(content.get("total"))
            .or_else(|| job.paid_amount.trim().parse::<f64>().ok())
            .unwrap_or_else(|| (subtotal - discount + vat_amount).max(0.0));

        let discount_formatted = format_nepali_currency_slash(discount);
        let vat_formatted = format_nepali_currency_slash(vat_amount);
        let total_formatted = format_nepali_currency_slash(total);
        let amount_in_words_np = amount_to_nepali_words(total);

        let note_opt = if is_general_bill {
            None
        } else {
            non_empty_str(content.get("note"))
        };
        let payment_method_opt = non_empty_str(content.get("paymentMethod"));
        let note_or_payment_method = match (payment_method_opt, note_opt) {
            (Some(pm), Some(note)) => {
                let pm_np = translate_payment_method_np(&pm);
                let pm_label = if pm_np.starts_with("भुक्तानी प्रकार") {
                    pm_np.to_string()
                } else {
                    format!("भुक्तानी प्रकार ({pm_np})")
                };
                let pm_lower = pm.to_ascii_lowercase();
                let note_lower = note.to_ascii_lowercase();
                let already_prefixed = note.starts_with("भुक्तानी प्रकार")
                    || note_lower.starts_with(&format!("{pm_lower} |"))
                    || note_lower.starts_with(&format!("{pm_lower}|"))
                    || note.starts_with(&format!("{pm} |"))
                    || note.starts_with(&format!("{pm}|"))
                    || note.starts_with(&format!("{pm_np} |"))
                    || note.starts_with(&format!("{pm_np}|"));
                if already_prefixed {
                    if note.starts_with("भुक्तानी प्रकार") {
                        note
                    } else if let Some((_, rest)) = note.split_once('|') {
                        format!("{pm_label} | {}", rest.trim())
                    } else {
                        note
                    }
                } else {
                    format!("{pm_label} | {note}")
                }
            }
            (Some(pm), None) => {
                let pm_np = translate_payment_method_np(&pm);
                if pm_np.starts_with("भुक्तानी प्रकार") {
                    pm_np.to_string()
                } else {
                    format!("भुक्तानी प्रकार ({pm_np})")
                }
            }
            (None, Some(note)) => note,
            (None, None) => "—".to_string(),
        };

        let show_copy_label = content
            .get("showCopyLabel")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let copy_count = value_as_u64(content.get("copyNumber").or_else(|| content.get("copyCount")))
            .unwrap_or(1)
            .max(1);
        let is_multi_copy = copy_count > 1;
        let copy_number_np = to_nepali_digits(&copy_count.to_string());

        // Footer metadata (supports optional `printedAt` override for deterministic testing)
        let printed_at_raw = non_empty_str(content.get("printedAt"));
        let printed_dt = parse_timestamp_or_now(printed_at_raw.as_deref());
        let printed_date_en = format_kathmandu_date_en(printed_dt);
        let printed_date_np = format_kathmandu_date_bs_np(printed_dt);
        let printed_time = format_kathmandu_time_24h_np_dt(printed_dt);

        let issued_by = non_empty_str(content.get("createdBy").and_then(|cb| {
            cb.get("name")
                .or_else(|| cb.get("username"))
                .or_else(|| cb.get("email"))
        }))
        .or_else(|| non_empty_str(content.get("createdByName")))
        .or_else(|| non_empty_str(branch_obj.and_then(|b| b.get("contactPerson"))))
        .unwrap_or_else(|| branch_name.clone());

        Self {
            organization_name,
            office_address,
            regional_office_text,
            organization_purpose,
            receipt_title,
            registration_number,
            pan_number,
            contact_branches: branding.contact_branches.clone(),
            receipt_number,
            branch_name,
            billing_date_bs,
            created_time,
            is_voided,
            is_general_bill,
            owner_name,
            operator_name,
            customer_name,
            customer_pan,
            phone,
            address,
            vehicle_number,
            vehicle_type,
            vehicle_route,
            fiscal_year,
            period_start_bs,
            period_end_bs,
            items,
            has_discount,
            discount_formatted,
            has_vat,
            vat_formatted,
            vat_rate_pct,
            total_formatted,
            amount_in_words_np,
            note_or_payment_method,
            show_copy_label,
            is_multi_copy,
            copy_number_np,
            printed_date_en,
            printed_date_np,
            printed_time,
            issued_by,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FeePeriodKind {
    Monthly,
    Yearly,
    OneTime,
}

struct AggregatedItemGroup {
    base_title: String,
    kind: FeePeriodKind,
    unit_rate: f64,
    total_units: u64,
    total_amount: f64,
    fiscal_year: String,
    remarks: Vec<String>,
}

fn normalize_title_key(title: &str) -> String {
    title
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Aggregates repeated fee-head line items (monthly, yearly, and multi-count)
/// at render time without mutating underlying `BillResource` items.
fn aggregate_receipt_items(items_arr: &[Value], bill_fy_canonical: &str) -> (Vec<ReceiptItem>, f64) {
    let mut groups: Vec<AggregatedItemGroup> = Vec::with_capacity(items_arr.len());
    let mut group_index: FxHashMap<(String, FeePeriodKind, i64, String), usize> =
        FxHashMap::with_capacity_and_hasher(items_arr.len(), Default::default());
    let mut computed_subtotal = 0.0_f64;

    for item in items_arr {
        let base_title = non_empty_str(
            item.get("title")
                .or_else(|| item.get("feeTitle"))
                .or_else(|| item.get("description")),
        )
        .unwrap_or_else(|| "—".to_string());

        // Prefer `feeHeadId`, falling back to normalized title, then `ruleId` / `feeId`.
        let fee_head_key = non_empty_str(item.get("feeHeadId"))
            .map(|s| format!("fh:{}", s.to_lowercase()))
            .or_else(|| {
                let norm_title = normalize_title_key(&base_title);
                (!norm_title.is_empty() && norm_title != "—").then(|| format!("t:{norm_title}"))
            })
            .or_else(|| {
                non_empty_str(item.get("ruleId").or_else(|| item.get("feeId")))
                    .map(|s| format!("r:{}", s.to_lowercase()))
            })
            .unwrap_or_default();

        // Support both Lodbod fields (`billingPeriodType`, `periodId`) and frontend fields
        // (`frequency`, `period: "FISCAL_YEAR" | "MONTH"`, `billingMonths`, `fiscalYear`).
        let period_type = non_empty_str(
            item.get("billingPeriodType")
                .or_else(|| item.get("billingCycle"))
                .or_else(|| item.get("frequency"))
                .or_else(|| item.get("periodType"))
                .or_else(|| item.get("period")),
        )
        .map(|s| s.to_ascii_uppercase())
        .unwrap_or_default();
        let billing_months = value_as_u64(item.get("billingMonths")).unwrap_or(0);
        let billing_years = value_as_u64(item.get("billingYears")).unwrap_or(0);
        let periods_arr = item.get("periods").and_then(Value::as_array);
        let period_id_opt = non_empty_str(item.get("periodId"));
        let period_id_is_fy = period_id_opt
            .as_deref()
            .is_some_and(is_fiscal_year_period_id);
        let period_id_is_month = period_id_opt
            .as_deref()
            .is_some_and(|p| !is_fiscal_year_period_id(p));
        let periods_are_fy = periods_arr.is_some_and(|arr| {
            !arr.is_empty()
                && arr.iter().all(|p| {
                    let pid = if p.is_string() {
                        non_empty_str(Some(p))
                    } else {
                        non_empty_str(p.get("periodId"))
                    };
                    pid.as_deref().is_some_and(is_fiscal_year_period_id)
                })
        });

        let kind = if matches!(
            period_type.as_str(),
            "ONE_TIME" | "ONETIME" | "ONCE" | "SINGLE"
        ) {
            FeePeriodKind::OneTime
        } else if matches!(
            period_type.as_str(),
            "YEAR" | "YEARLY" | "ANNUAL" | "FISCAL_YEAR" | "FISCALYEAR" | "FY"
        ) || billing_years >= 1
            || period_id_is_fy
            || (period_type.is_empty() && billing_months == 0 && !period_id_is_month && periods_are_fy)
            || (period_type.is_empty()
                && billing_months == 0
                && !period_id_is_month
                && (base_title.contains("वार्षिक") || base_title.contains("बार्षिक")))
        {
            FeePeriodKind::Yearly
        } else if matches!(period_type.as_str(), "MONTH" | "MONTHLY")
            || billing_months >= 1
            || period_id_is_month
            || periods_arr.is_some_and(|p| !p.is_empty())
        {
            FeePeriodKind::Monthly
        } else {
            FeePeriodKind::OneTime
        };

        let units = match kind {
            FeePeriodKind::Monthly => {
                if billing_months >= 1 {
                    billing_months
                } else if let Some(p) = periods_arr.filter(|a| !a.is_empty()) {
                    p.len() as u64
                } else {
                    1
                }
            }
            FeePeriodKind::Yearly => {
                if billing_years >= 1 {
                    billing_years
                } else if let Some(p) = periods_arr.filter(|a| !a.is_empty()) {
                    p.len() as u64
                } else {
                    1
                }
            }
            FeePeriodKind::OneTime => value_as_u64(item.get("quantity").or_else(|| item.get("count")))
                .filter(|&q| q >= 1)
                .unwrap_or(1),
        };

        let item_amount = value_as_f64(item.get("amount").or_else(|| item.get("total")))
            .unwrap_or_else(|| {
                periods_arr
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|p| value_as_f64(p.get("amount")))
                            .sum()
                    })
                    .unwrap_or(0.0)
            });
        let unit_rate = value_as_f64(item.get("rate"))
            .filter(|&r| r > 0.0 || item_amount.abs() < 0.005)
            .unwrap_or_else(|| {
                if units > 1 {
                    item_amount / (units as f64)
                } else {
                    item_amount
                }
            });
        let unit_rate_paisa = (unit_rate * 100.0).round() as i64;
        computed_subtotal += item_amount;

        // Per-item fiscal year (explicit field or FY-shaped periodId, falling back to bill FY).
        let item_fy_raw = non_empty_str(
            item.get("fiscalYear")
                .or_else(|| item.get("fiscalYearName"))
                .or_else(|| item.get("fiscalYearId")),
        )
        .or_else(|| period_id_opt.filter(|pid| is_fiscal_year_period_id(pid)));
        let item_fiscal_year = match item_fy_raw {
            Some(raw) => {
                let c = canonical_fiscal_year_short(&raw);
                if c.is_empty() {
                    bill_fy_canonical.to_string()
                } else {
                    c
                }
            }
            None => bill_fy_canonical.to_string(),
        };

        let remark_opt = non_empty_str(item.get("remarks").or_else(|| item.get("note")));
        let key = (fee_head_key, kind, unit_rate_paisa, item_fiscal_year.clone());

        if let Some(&idx) = group_index.get(&key) {
            let entry = &mut groups[idx];
            entry.total_units = entry.total_units.saturating_add(units);
            entry.total_amount += item_amount;
            if let Some(rem) = remark_opt {
                if !entry.remarks.iter().any(|existing| existing == &rem) {
                    entry.remarks.push(rem);
                }
            }
        } else {
            let idx = groups.len();
            group_index.insert(key, idx);
            groups.push(AggregatedItemGroup {
                base_title,
                kind,
                unit_rate,
                total_units: units,
                total_amount: item_amount,
                fiscal_year: item_fiscal_year,
                remarks: remark_opt.into_iter().collect(),
            });
        }
    }

    let distinct_fys: FxHashSet<&str> = groups
        .iter()
        .filter_map(|g| (!g.fiscal_year.is_empty()).then_some(g.fiscal_year.as_str()))
        .collect();
    let has_multiple_fys = distinct_fys.len() > 1;

    let items = groups
        .into_iter()
        .enumerate()
        .map(|(idx, group)| {
            let sn = to_nepali_digits(&format!("{:02}", idx + 1));
            let description = match group.kind {
                FeePeriodKind::Yearly => {
                    if group.total_units > 1 {
                        format!(
                            "{} ({} वर्ष)",
                            group.base_title,
                            to_nepali_digits(&group.total_units.to_string())
                        )
                    } else if group.base_title.contains("वार्षिक")
                        || group.base_title.contains("बार्षिक")
                    {
                        group.base_title
                    } else {
                        format!("{} (वार्षिक)", group.base_title)
                    }
                }
                FeePeriodKind::Monthly => {
                    if group.total_units > 1 {
                        format!(
                            "{} ({} महिना)",
                            group.base_title,
                            to_nepali_digits(&group.total_units.to_string())
                        )
                    } else if group.base_title.contains("महिना") {
                        group.base_title
                    } else {
                        format!(
                            "{} ({} महिना)",
                            group.base_title,
                            to_nepali_digits(&group.total_units.to_string())
                        )
                    }
                }
                FeePeriodKind::OneTime => {
                    if group.total_units > 1 {
                        format!(
                            "{} ({})",
                            group.base_title,
                            to_nepali_digits(&group.total_units.to_string())
                        )
                    } else {
                        group.base_title
                    }
                }
            };
            let fy_differs_from_bill =
                !group.fiscal_year.is_empty() && group.fiscal_year != bill_fy_canonical;
            let show_fy_remark = !group.fiscal_year.is_empty()
                && (group.kind == FeePeriodKind::Yearly || has_multiple_fys || fy_differs_from_bill);
            let fy_np = if !group.fiscal_year.is_empty() {
                to_nepali_digits(&group.fiscal_year)
            } else {
                String::new()
            };
            let remarks = if !group.remarks.is_empty() {
                let joined = group.remarks.join(", ");
                if (has_multiple_fys || fy_differs_from_bill)
                    && !fy_np.is_empty()
                    && !joined.contains(&fy_np)
                {
                    format!("{joined}, {fy_np}")
                } else {
                    joined
                }
            } else if show_fy_remark {
                fy_np
            } else {
                String::new()
            };
            ReceiptItem {
                sn,
                description,
                rate: format_nepali_currency_slash(group.unit_rate),
                amount: format_nepali_currency_slash(group.total_amount),
                remarks,
            }
        })
        .collect();

    (items, computed_subtotal)
}

fn extract_period_bs_bounds(content: &Value) -> (String, String) {
    let top_start = non_empty_str(content.get("periodStart"))
        .and_then(|s| format_ad_or_bs_to_bs_nepali(&s));
    let top_end = non_empty_str(content.get("periodEnd"))
        .and_then(|s| format_ad_or_bs_to_bs_nepali(&s));

    if let (Some(s), Some(e)) = (&top_start, &top_end) {
        return (s.clone(), e.clone());
    }

    let mut starts = Vec::new();
    let mut ends = Vec::new();
    if let Some(items) = content.get("items").and_then(Value::as_array) {
        for item in items {
            if let Some(s) = non_empty_str(item.get("periodStart"))
                .and_then(|v| format_ad_or_bs_to_bs_nepali(&v))
            {
                starts.push(s);
            }
            if let Some(e) = non_empty_str(item.get("periodEnd"))
                .and_then(|v| format_ad_or_bs_to_bs_nepali(&v))
            {
                ends.push(e);
            }
            if let Some(pid) = non_empty_str(item.get("periodId")) {
                if let Some((ps, pe)) = format_bs_period_id_range(&pid) {
                    starts.push(ps);
                    ends.push(pe);
                }
            }
            if let Some(periods) = item.get("periods").and_then(Value::as_array) {
                for p in periods {
                    let pid_opt = if p.is_string() {
                        non_empty_str(Some(p))
                    } else {
                        non_empty_str(p.get("periodId"))
                    };
                    if let Some(pid) = pid_opt {
                        if let Some((ps, pe)) = format_bs_period_id_range(&pid) {
                            starts.push(ps);
                            ends.push(pe);
                        }
                    }
                }
            }
        }
    }
    starts.sort();
    ends.sort();

    let resolved_start = top_start
        .or_else(|| starts.first().cloned())
        .unwrap_or_default();
    let resolved_end = top_end
        .or_else(|| ends.last().cloned())
        .unwrap_or_default();

    (resolved_start, resolved_end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::branch_registry::BranchReceiptTemplate;

    fn base_job(bill_payload: Value) -> PdfRenderJob {
        PdfRenderJob {
            job_id: "job-test".to_string(),
            bill_id: 4839,
            billing_id: "BILL-4839".to_string(),
            lodbod_payment_reference_id: "LB-4839".to_string(),
            esewa_transaction_id: "ESW-4839".to_string(),
            vehicle_id: "903".to_string(),
            vehicle_number: "BA PRA-06-001-KHA-0903".to_string(),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
            receipt_number: "2.4839".to_string(),
            paid_amount: String::new(),
            currency: "NPR".to_string(),
            processed_at: "2026-12-18T12:03:24+05:45".to_string(),
            bill_payload,
        }
    }

    fn default_branding() -> BranchBranding {
        BranchReceiptTemplate::loadboard_sthaniya_default()
            .manifest
            .branding
    }

    #[test]
    fn test_sample_style_consolidation_with_frontend_and_lodbod_fields() {
        let branding = default_branding();
        let mut items = vec![serde_json::json!({
            "feeHeadId": "FH-MEM",
            "title": "सदस्यता नविकरण शूल्क",
            "period": "FISCAL_YEAR",
            "fiscalYear": "2083/84",
            "amount": 0.0
        })];
        for (idx, pid) in [
            "2083-10", "2083-11", "2083-12", "2084-01", "2084-02", "2084-03",
        ]
        .iter()
        .enumerate()
        {
            if idx % 2 == 0 {
                items.push(serde_json::json!({
                    "feeHeadId": "FH-HIT",
                    "ruleId": format!("RULE-A-{idx}"),
                    "title": "स दु हितकोष सहयोग",
                    "billingPeriodType": "MONTH",
                    "periodId": pid,
                    "fiscalYear": "2083/84",
                    "amount": 2000.0
                }));
            } else {
                items.push(serde_json::json!({
                    "feeHeadId": "FH-HIT",
                    "ruleId": format!("RULE-B-{idx}"),
                    "title": "स दु हितकोष सहयोग",
                    "frequency": "MONTHLY",
                    "period": "MONTH",
                    "billingMonths": 1,
                    "periodId": pid,
                    "fiscalYear": "2083/2084",
                    "amount": 2000.0
                }));
            }
        }
        items.push(serde_json::json!({
            "feeHeadId": "FH-NT",
            "title": "नामसरी तथा नम्बर परिवर्तन वापत",
            "amount": 500.0
        }));

        let data = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "id": 4839,
                "fiscalYear": "2083/84",
                "items": items,
                "total": 12500.0,
                "paymentMethod": "नगद",
                "note": "बा.प्र०१।००६ख १९०२ बाट नं परिवर्तन भएको ।"
            })),
            &branding,
        );

        assert_eq!(data.items.len(), 3);
        assert_eq!(data.items[0].sn, "०१");
        assert_eq!(data.items[0].description, "सदस्यता नविकरण शूल्क (वार्षिक)");
        assert_eq!(data.items[0].rate, "०/००");
        assert_eq!(data.items[0].amount, "०/००");
        assert_eq!(data.items[0].remarks, "२०८३/८४");

        assert_eq!(data.items[1].sn, "०२");
        assert_eq!(data.items[1].description, "स दु हितकोष सहयोग (६ महिना)");
        assert_eq!(data.items[1].rate, "२,०००/००");
        assert_eq!(data.items[1].amount, "१२,०००/००");
        assert_eq!(data.items[1].remarks, "");

        assert_eq!(data.items[2].sn, "०३");
        assert_eq!(data.items[2].description, "नामसरी तथा नम्बर परिवर्तन वापत");
        assert_eq!(data.items[2].rate, "५००/००");
        assert_eq!(data.items[2].amount, "५००/००");

        assert_eq!(
            data.note_or_payment_method,
            "भुक्तानी प्रकार (नगद) | बा.प्र०१।००६ख १९०२ बाट नं परिवर्तन भएको ।"
        );
        // Derived from items[*].periodId when both top-level bounds are missing
        assert_eq!(data.period_start_bs, "२०८३/१०/०१");
        assert_eq!(data.period_end_bs, "२०८४/०३/३२");
    }

    #[test]
    fn test_different_rates_split_and_count_suffix_never_suppressed() {
        let branding = default_branding();
        let data = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "fiscalYear": "2083/84",
                "items": [
                    {
                        "ruleId": "R1",
                        "title": "मासिक महिना शुल्क",
                        "billingPeriodType": "MONTH",
                        "amount": 1500.0
                    },
                    {
                        "ruleId": "R2",
                        "title": "मासिक  महिना शुल्क",
                        "frequency": "MONTHLY",
                        "amount": 1500.0
                    },
                    {
                        "ruleId": "R3",
                        "title": "मासिक महिना शुल्क",
                        "billingPeriodType": "MONTH",
                        "amount": 2000.0
                    },
                    {
                        "feeHeadId": "FH-ANN",
                        "title": "वार्षिक सदस्यता शुल्क",
                        "period": "FISCAL_YEAR",
                        "billingYears": 2,
                        "amount": 1000.0
                    }
                ]
            })),
            &branding,
        );

        assert_eq!(data.items.len(), 3);
        assert_eq!(data.items[0].description, "मासिक महिना शुल्क (२ महिना)");
        assert_eq!(data.items[0].rate, "१,५००/००");
        assert_eq!(data.items[0].amount, "३,०००/००");

        assert_eq!(data.items[1].description, "मासिक महिना शुल्क");
        assert_eq!(data.items[1].rate, "२,०००/००");
        assert_eq!(data.items[1].amount, "२,०००/००");

        assert_eq!(data.items[2].description, "वार्षिक सदस्यता शुल्क (२ वर्ष)");
        assert_eq!(data.items[2].rate, "५००/००");
        assert_eq!(data.items[2].amount, "१,०००/००");
        assert_eq!(data.items[2].remarks, "२०८३/८४");
    }

    #[test]
    fn test_multi_fy_remarks_and_fy_period_id_split() {
        let branding = default_branding();
        let data = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "fiscalYear": "2083/84",
                "items": [
                    {
                        "feeHeadId": "FH-HIT",
                        "title": "हितकोष सहयोग",
                        "billingPeriodType": "MONTH",
                        "fiscalYear": "2082/83",
                        "amount": 2000.0,
                        "remarks": "बक्यौता"
                    },
                    {
                        "feeHeadId": "FH-HIT",
                        "title": "हितकोष सहयोग",
                        "billingPeriodType": "MONTH",
                        "fiscalYear": "2083/84",
                        "amount": 2000.0
                    },
                    {
                        "feeHeadId": "FH-MEM",
                        "title": "सदस्यता शुल्क",
                        "periodId": "2082/83",
                        "amount": 500.0
                    }
                ]
            })),
            &branding,
        );

        assert_eq!(data.items.len(), 3);
        assert_eq!(data.items[0].remarks, "बक्यौता, २०८२/८३");
        assert_eq!(data.items[1].remarks, "२०८३/८४");
        assert_eq!(data.items[2].description, "सदस्यता शुल्क (वार्षिक)");
        assert_eq!(data.items[2].remarks, "२०८२/८३");
        assert_eq!(data.period_start_bs, "२०८२/०४/०१");
        assert_eq!(data.period_end_bs, "२०८३/०३/३२");
    }

    #[test]
    fn test_derive_missing_period_start_when_only_period_end_present() {
        let branding = default_branding();
        let data = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "fiscalYear": "2083/84",
                "periodEnd": "2084-03-32",
                "items": [
                    {
                        "feeHeadId": "FH-HIT",
                        "title": "हितकोष सहयोग",
                        "billingPeriodType": "MONTH",
                        "periodId": "2083-10",
                        "amount": 2000.0
                    },
                    {
                        "feeHeadId": "FH-HIT",
                        "title": "हितकोष सहयोग",
                        "billingPeriodType": "MONTH",
                        "periodId": "2084-03",
                        "amount": 2000.0
                    }
                ]
            })),
            &branding,
        );
        assert_eq!(data.period_start_bs, "२०८३/१०/०१");
        assert_eq!(data.period_end_bs, "२०८४/०३/३२");
    }

    #[test]
    fn test_vat_fields_and_remarks_payment_method_fallbacks() {
        let branding = default_branding();

        let with_vat_and_both = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "subtotal": 1000.0,
                "vatAmount": 130.0,
                "vatRatePct": 13.0,
                "paymentMethod": "नगद",
                "note": "वापसी नहुने",
                "items": [{ "title": "सेवा शुल्क", "amount": 1000.0 }]
            })),
            &branding,
        );
        assert!(with_vat_and_both.has_vat);
        assert_eq!(with_vat_and_both.vat_formatted, "१३०/००");
        assert_eq!(with_vat_and_both.vat_rate_pct, Some(13.0));
        assert_eq!(with_vat_and_both.total_formatted, "१,१३०/००");
        assert_eq!(
            with_vat_and_both.note_or_payment_method,
            "भुक्तानी प्रकार (नगद) | वापसी नहुने"
        );

        let already_prefixed = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "paymentMethod": "नगद",
                "note": "नगद | पहिले नै लेखिएको",
                "items": []
            })),
            &branding,
        );
        assert!(!already_prefixed.has_vat);
        assert_eq!(
            already_prefixed.note_or_payment_method,
            "भुक्तानी प्रकार (नगद) | पहिले नै लेखिएको"
        );

        let only_pm = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({ "paymentMethod": "Online", "items": [] })),
            &branding,
        );
        assert_eq!(
            only_pm.note_or_payment_method,
            "भुक्तानी प्रकार (अनलाइन)"
        );

        let general_suppresses_note = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({
                "isGeneralBill": true,
                "billingType": "GENERAL",
                "paymentMethod": "Cash",
                "note": "आन्तरिक टिप्पणी नदेखाउने",
                "items": []
            })),
            &branding,
        );
        assert_eq!(
            general_suppresses_note.note_or_payment_method,
            "भुक्तानी प्रकार (नगद)"
        );
        assert!(!general_suppresses_note.printed_date_np.is_empty());

        let only_note = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({ "note": "टिप्पणी", "items": [] })),
            &branding,
        );
        assert_eq!(only_note.note_or_payment_method, "टिप्पणी");

        let neither = ReceiptRenderData::from_job(
            &base_job(serde_json::json!({ "items": [] })),
            &branding,
        );
        assert_eq!(neither.note_or_payment_method, "—");
    }
}
