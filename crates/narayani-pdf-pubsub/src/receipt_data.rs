use crate::branch_registry::{BranchBranding, ContactBranch};
use crate::nepali_format::{
    amount_to_nepali_words, format_ad_or_bs_to_bs_nepali, format_bs_period_id_range,
    format_kathmandu_date_en, format_kathmandu_time_12h, format_kathmandu_time_12h_dt,
    format_nepali_currency, parse_timestamp_or_now, to_nepali_digits,
};
use crate::PdfRenderJob;
use narayani_date::canonical_fiscal_year_short;
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
    pub total_formatted: String,
    pub amount_in_words_np: String,
    pub note_or_payment_method: String,
    pub show_copy_label: bool,
    pub is_multi_copy: bool,
    pub copy_number_np: String,

    // Footer metadata
    pub printed_date_en: String,
    pub printed_time: String,
    pub issued_by: String,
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
        .or_else(|| branding.registration_number.clone());
        let pan_number = non_empty_str(
            content
                .get("panNumber")
                .or_else(|| content.get("pan"))
                .or_else(|| org_obj.and_then(|o| o.get("panNumber"))),
        )
        .or_else(|| branding.pan_number.clone());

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

        let receipt_number = non_empty_str(content.get("receiptNumber"))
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
            format_kathmandu_time_12h(&raw_created_time).unwrap_or_else(|| "12:00:00 AM".to_string());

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
        );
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
        let fiscal_year = if canonical_fy.is_empty() {
            raw_fy
        } else {
            canonical_fy
        };

        let (period_start_bs, period_end_bs) = extract_period_bs_bounds(content);

        // Items, totals & remarks
        let items_arr = content
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut items = Vec::with_capacity(items_arr.len());
        let mut computed_subtotal = 0.0_f64;

        for (idx, item) in items_arr.iter().enumerate() {
            let sn = to_nepali_digits(&(idx + 1).to_string());
            let base_title = non_empty_str(
                item.get("title")
                    .or_else(|| item.get("feeTitle"))
                    .or_else(|| item.get("description")),
            )
            .unwrap_or_else(|| "—".to_string());
            let billing_months = value_as_u64(item.get("billingMonths")).unwrap_or(0);
            let description = if billing_months >= 1 {
                format!(
                    "{} ({} महिना)",
                    base_title,
                    to_nepali_digits(&billing_months.to_string())
                )
            } else {
                base_title
            };

            let item_amount = value_as_f64(item.get("amount").or_else(|| item.get("total")))
                .unwrap_or(0.0);
            let item_rate = value_as_f64(item.get("rate")).unwrap_or(item_amount);
            computed_subtotal += item_amount;
            let remarks = non_empty_str(item.get("remarks").or_else(|| item.get("note")))
                .unwrap_or_default();

            items.push(ReceiptItem {
                sn,
                description,
                rate: format_nepali_currency(item_rate),
                amount: format_nepali_currency(item_amount),
                remarks,
            });
        }

        let subtotal = value_as_f64(content.get("subtotal")).unwrap_or(computed_subtotal);
        let discount = value_as_f64(content.get("discount")).unwrap_or(0.0);
        let vat_amount = value_as_f64(content.get("vatAmount")).unwrap_or(0.0);
        let has_discount = discount > 0.0;
        let total = value_as_f64(content.get("total"))
            .or_else(|| job.paid_amount.trim().parse::<f64>().ok())
            .unwrap_or_else(|| (subtotal - discount + vat_amount).max(0.0));

        let discount_formatted = format_nepali_currency(discount);
        let total_formatted = format_nepali_currency(total);
        let amount_in_words_np = amount_to_nepali_words(total);

        let note_or_payment_method = non_empty_str(content.get("note"))
            .or_else(|| non_empty_str(content.get("paymentMethod")))
            .unwrap_or_else(|| "—".to_string());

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
        let printed_time = format_kathmandu_time_12h_dt(printed_dt);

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
            total_formatted,
            amount_in_words_np,
            note_or_payment_method,
            show_copy_label,
            is_multi_copy,
            copy_number_np,
            printed_date_en,
            printed_time,
            issued_by,
        }
    }
}

fn extract_period_bs_bounds(content: &Value) -> (String, String) {
    let top_start = non_empty_str(content.get("periodStart"))
        .and_then(|s| format_ad_or_bs_to_bs_nepali(&s));
    let top_end = non_empty_str(content.get("periodEnd"))
        .and_then(|s| format_ad_or_bs_to_bs_nepali(&s));

    if top_start.is_some() || top_end.is_some() {
        return (top_start.unwrap_or_default(), top_end.unwrap_or_default());
    }

    if let Some(items) = content.get("items").and_then(Value::as_array) {
        let mut starts = Vec::new();
        let mut ends = Vec::new();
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
                    if let Some(pid) = non_empty_str(p.get("periodId")) {
                        if let Some((ps, pe)) = format_bs_period_id_range(&pid) {
                            starts.push(ps);
                            ends.push(pe);
                        }
                    }
                }
            }
        }
        if !starts.is_empty() || !ends.is_empty() {
            starts.sort();
            ends.sort();
            return (
                starts.first().cloned().unwrap_or_default(),
                ends.last().cloned().unwrap_or_default(),
            );
        }
    }

    (String::new(), String::new())
}
