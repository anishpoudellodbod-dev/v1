use chrono::{Datelike, NaiveDate};
use narayani_core::{
    extract_bill_vehicle, extract_bill_vehicle_type, extract_sangh_branch_from_resource,
    extract_string_or_int, is_bill_ignored, normalize_ascii_digits, normalize_key,
    normalize_tenant_slug, normalize_vehicle_alnum_upper, normalize_vehicle_number,
    resolve_bill_status as core_resolve_bill_status, split_sangh_branches, DatabaseResource,
    VehicleCategoryLookup,
};
use narayani_date::{
    ad_date_str_to_bs_ymd, canonical_fiscal_year_short, parse_naive_date_converting_bs_to_ad,
    resolve_bill_fiscal_year, CompactDateTable, FiscalYearConfig,
};
use narayani_plate::canonical_normalized_key;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedReceiptItem {
    pub item_index: usize,
    pub fee_head_id: String,
    pub fee_title: String,
    pub fee_title_norm: String,
    pub billing_entity: String,
    pub billing_entity_id: String,
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedReceipt {
    pub receipt_id: i32,
    pub receipt_number: String,
    pub billing_type: String,
    pub status: String,
    pub is_paid: bool,
    #[serde(default)]
    pub is_ignored: bool,
    pub branch_id: String,
    pub branch_name: String,
    pub branch_name_lower: String,
    pub branch_code: String,
    #[serde(default)]
    pub sangh_branch: String,
    pub fiscal_year_id: String,
    pub fiscal_year_canonical: String,
    pub created_by_id: String,
    pub created_by_name: String,
    pub created_by_username: String,
    pub vehicle_id: String,
    #[serde(default)]
    pub vehicle_uid: String,
    pub vehicle_number: String,
    pub vehicle_number_norm: String,
    #[serde(default)]
    pub canonical_plate: String,
    #[serde(default)]
    pub extra_vehicle_ids: Vec<String>,
    #[serde(default)]
    pub extra_plates_norm: Vec<String>,
    pub vehicle_type: String,
    pub vehicle_type_norm: String,
    pub customer_name: String,
    pub operator_name: String,
    pub customer_phone: String,
    pub address: String,
    pub route: String,
    pub route_permit_expiry: String,
    pub note: String,
    pub payment_date: Option<NaiveDate>,
    pub billing_date: Option<NaiveDate>,
    pub period_start: Option<NaiveDate>,
    pub period_end: Option<NaiveDate>,
    #[serde(default)]
    pub payment_bs_ym: Option<(i32, u32)>,
    #[serde(default)]
    pub billing_bs_ym: Option<(i32, u32)>,
    #[serde(default)]
    pub period_end_bs_ym: Option<(i32, u32)>,
    pub payment_date_str: String,
    pub billing_date_str: String,
    pub period_start_str: String,
    pub period_end_str: String,
    pub billing_months: i32,
    pub subtotal: f64,
    pub discount: f64,
    pub vat_amount: f64,
    pub total_amount: f64,
    pub payment_method: String,
    pub paid_at: String,
    pub created_at: String,
    pub last_printed_at: Option<String>,
    #[serde(default)]
    pub is_repaired: bool,
    #[serde(default)]
    pub repaired_at: Option<String>,
    #[serde(default)]
    pub repaired_reason: Option<String>,
    #[serde(default)]
    pub corrected_by: Option<String>,
    #[serde(default)]
    pub last_correction: Option<Value>,
    pub items: Vec<ProjectedReceiptItem>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeeHeadDef {
    pub id: String,
    pub name: String,
    pub display_order: i32,
    pub fiscal_year_canonical: String,
    #[serde(default)]
    pub sangh_branch: String,
    #[serde(default = "default_true")]
    pub is_active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchDef {
    pub id: String,
    pub name: String,
    pub name_lower: String,
    pub code: String,
    #[serde(default)]
    pub sangh_branch: String,
    #[serde(default)]
    pub status: String,
    #[serde(default = "default_true")]
    pub is_active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserDef {
    pub id: String,
    pub name: String,
    pub email: String,
    pub branch_id: String,
    pub branch_name: String,
    #[serde(default)]
    pub sangh_branch: String,
    #[serde(default)]
    pub sthaniya_branches: Vec<String>,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub is_super_admin: bool,
    #[serde(default)]
    pub all_branches: bool,
    #[serde(default)]
    pub status: String,
}

fn s_opt(v: Option<&Value>) -> String {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("")
        .to_string()
}

fn f64_opt(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn i32_opt(v: Option<&Value>) -> i32 {
    match v {
        Some(Value::Number(n)) => n.as_i64().and_then(|x| i32::try_from(x).ok()).unwrap_or(0),
        Some(Value::String(s)) => s.trim().parse::<i32>().unwrap_or(0),
        _ => 0,
    }
}

fn date_part(raw: &str) -> String {
    let t = raw.trim();
    if let Some((head, _)) = t.split_once(&['T', ' '][..]) {
        head.to_string()
    } else {
        t.to_string()
    }
}

fn resolve_bill_status(inner: &Value) -> (String, bool) {
    let info = core_resolve_bill_status(inner);
    (info.status, info.is_paid)
}

fn extract_route_permit(vehicle_obj: Option<&Value>, inner: &Value) -> (String, String) {
    let mut route = vehicle_obj
        .map(|v| {
            let r = s_opt(v.pointer("/Compliance/RoutePermit/route"))
                .if_empty_then(|| s_opt(v.pointer("/Compliance/RoutePermit/Route")))
                .if_empty_then(|| s_opt(v.get("route")));
            r
        })
        .unwrap_or_default();
    if route.is_empty() {
        route = s_opt(inner.get("route"));
    }

    let expiry = vehicle_obj
        .map(|v| {
            s_opt(v.pointer("/Compliance/RoutePermit/ExpiryBs"))
                .if_empty_then(|| s_opt(v.pointer("/Compliance/RoutePermit/expiryBs")))
                .if_empty_then(|| s_opt(v.pointer("/Compliance/RoutePermit/ExpiryAd")))
                .if_empty_then(|| s_opt(v.pointer("/Compliance/RoutePermit/expiryAd")))
                .if_empty_then(|| s_opt(v.pointer("/Compliance/RoutePermit/expiryDate")))
                .if_empty_then(|| s_opt(v.pointer("/Compliance/RoutePermit/routePermitExpiry")))
                .if_empty_then(|| s_opt(v.get("routePermitExpiry")))
        })
        .unwrap_or_default();

    (route, expiry)
}

trait EmptyFallback {
    fn if_empty_then<F: FnOnce() -> String>(self, f: F) -> String;
}

impl EmptyFallback for String {
    fn if_empty_then<F: FnOnce() -> String>(self, f: F) -> String {
        if self.is_empty() {
            f()
        } else {
            self
        }
    }
}

impl ProjectedReceipt {
    pub fn from_bill(res: &DatabaseResource, fy_config: &mut FiscalYearConfig) -> Option<Self> {
        let receipt_id = res.id?;
        let inner = res.inner_content.as_ref()?;
        if !inner.is_object() {
            return None;
        }

        let (status, is_paid) = resolve_bill_status(inner);
        let is_ignored = is_bill_ignored(inner);

        let raw_btype = s_opt(inner.get("billingType").or_else(|| inner.get("BillingType")));
        let billing_type = if raw_btype.is_empty() {
            "MEMBERSHIP".to_string()
        } else {
            raw_btype.to_ascii_uppercase()
        };

        let branch_obj = inner.get("branch");
        let branch_id = branch_obj
            .and_then(|b| extract_string_or_int(b.get("id")))
            .or_else(|| extract_string_or_int(inner.get("branchId")))
            .unwrap_or_default();
        let branch_name = branch_obj
            .map(|b| s_opt(b.get("name").or_else(|| b.get("branchName"))))
            .unwrap_or_default()
            .if_empty_then(|| s_opt(inner.get("branchName")));
        let branch_code = branch_obj
            .map(|b| {
                s_opt(
                    b.get("BranchCode")
                        .or_else(|| b.get("branchCode"))
                        .or_else(|| b.get("code")),
                )
            })
            .unwrap_or_default();
        let branch_name_lower = normalize_key(&branch_name);
        let sangh_branch = extract_sangh_branch_from_resource(res).unwrap_or_default();

        let raw_receipt_num = s_opt(
            inner
                .get("receiptNumber")
                .or_else(|| inner.get("receiptNo"))
                .or_else(|| inner.get("billNumber"))
                .or_else(|| inner.get("ReceiptNumber")),
        );
        let receipt_number = if !raw_receipt_num.is_empty() {
            raw_receipt_num
        } else if !branch_code.is_empty() {
            format!("{branch_code}.{receipt_id}")
        } else {
            receipt_id.to_string()
        };

        let fiscal_year_id = extract_string_or_int(inner.get("fiscalYearId"))
            .or_else(|| extract_string_or_int(inner.get("fiscalYear")))
            .unwrap_or_default();
        let resolved_fy = resolve_bill_fiscal_year(inner, fy_config)
            .unwrap_or_else(|| fiscal_year_id.clone());
        let fy_display = fy_config.display_for(&resolved_fy);
        let fiscal_year_canonical = canonical_fiscal_year_short(&fy_display);

        let created_by_obj = inner.get("createdBy");
        let created_by_str = created_by_obj
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_default();
        let created_by_id = created_by_obj
            .and_then(|c| {
                if c.is_object() {
                    extract_string_or_int(c.get("id"))
                } else {
                    None
                }
            })
            .or_else(|| extract_string_or_int(inner.get("createdById")))
            .or_else(|| extract_string_or_int(inner.get("createdByUserId")))
            .or_else(|| extract_string_or_int(inner.get("userId")))
            .unwrap_or_default();
        let created_by_name = created_by_obj
            .and_then(|c| {
                if c.is_object() {
                    let n = s_opt(c.get("name").or_else(|| c.get("fullName")));
                    (!n.is_empty()).then_some(n)
                } else {
                    None
                }
            })
            .unwrap_or_default()
            .if_empty_then(|| s_opt(inner.get("userName")))
            .if_empty_then(|| s_opt(inner.get("createdByName")))
            .if_empty_then(|| s_opt(inner.get("performedBy")))
            .if_empty_then(|| {
                if !created_by_str.is_empty() && !created_by_str.contains('@') {
                    created_by_str.clone()
                } else {
                    String::new()
                }
            });
        let created_by_username = created_by_obj
            .and_then(|c| {
                if c.is_object() {
                    let u = s_opt(c.get("username").or_else(|| c.get("email")));
                    (!u.is_empty()).then_some(u)
                } else {
                    None
                }
            })
            .unwrap_or_default()
            .if_empty_then(|| {
                if !created_by_str.is_empty() {
                    created_by_str.clone()
                } else {
                    String::new()
                }
            });

        let (vid_opt, vnum_opt) = extract_bill_vehicle(inner);
        let vehicle_id = vid_opt.unwrap_or_default();
        let vehicle_uid = inner
            .get("vehicleUid")
            .and_then(Value::as_str)
            .or_else(|| {
                inner
                    .get("vehicle")
                    .and_then(|v| v.get("vehicleUid"))
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("")
            .to_string();
        let vehicle_number = vnum_opt.map(str::trim).unwrap_or("").to_string();
        let vehicle_number_norm = normalize_vehicle_number(&vehicle_number).unwrap_or_default();
        let canonical_plate = canonical_normalized_key(&vehicle_number).unwrap_or_default();

        let vehicle_obj = inner.get("vehicle");
        let primary_vid_norm = normalize_ascii_digits(vehicle_id.trim()).to_ascii_lowercase();
        let mut extra_vehicle_ids: Vec<String> = Vec::new();
        for cand in [
            vehicle_obj.and_then(|v| extract_string_or_int(v.get("tqmsVehicleId"))),
            extract_string_or_int(inner.get("tqmsVehicleId")),
            extract_string_or_int(inner.get("VehicleId")),
            vehicle_obj.and_then(|v| extract_string_or_int(v.get("dbId"))),
            extract_string_or_int(inner.get("vehicleDbId")),
        ]
        .into_iter()
        .flatten()
        {
            let norm = normalize_ascii_digits(cand.trim()).to_ascii_lowercase();
            if !norm.is_empty() && norm != primary_vid_norm && !extra_vehicle_ids.contains(&norm) {
                extra_vehicle_ids.push(norm);
            }
        }

        let mut extra_plates_norm: Vec<String> = Vec::new();
        for raw_plate in [
            vehicle_obj.and_then(|v| {
                v.get("normalizedVehicleNumber")
                    .or_else(|| v.get("NormalizedVehicleNumber"))
                    .and_then(Value::as_str)
            }),
            inner
                .get("normalizedVehicleNumber")
                .or_else(|| inner.get("NormalizedVehicleNumber"))
                .or_else(|| inner.get("VehicleNumber"))
                .and_then(Value::as_str),
        ]
        .into_iter()
        .flatten()
        {
            let ascii = normalize_ascii_digits(raw_plate.trim());
            if ascii.is_empty() {
                continue;
            }
            if let Some(norm) = normalize_vehicle_number(&ascii) {
                if norm != vehicle_number_norm && !extra_plates_norm.contains(&norm) {
                    extra_plates_norm.push(norm);
                }
            }
            if let Some(canon) = canonical_normalized_key(&ascii) {
                if canon != canonical_plate
                    && canon != vehicle_number_norm
                    && !extra_plates_norm.contains(&canon)
                {
                    extra_plates_norm.push(canon);
                }
            }
        }
        let vehicle_type = extract_bill_vehicle_type(inner)
            .unwrap_or_default()
            .to_string();
        let vehicle_type_norm = normalize_key(&vehicle_type);

        let customer_name = s_opt(inner.get("customerName"))
            .if_empty_then(|| {
                inner
                    .get("customer")
                    .map(|c| s_opt(c.get("name")))
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                vehicle_obj
                    .map(|v| s_opt(v.get("ownerName").or_else(|| v.get("OwnerName"))))
                    .unwrap_or_default()
            })
            .if_empty_then(|| s_opt(inner.get("ownerName")));

        let operator_name = s_opt(inner.get("operatorName"))
            .if_empty_then(|| {
                inner
                    .get("operator")
                    .map(|o| s_opt(o.get("name")))
                    .unwrap_or_default()
            })
            .if_empty_then(|| {
                vehicle_obj
                    .map(|v| s_opt(v.get("operatorName").or_else(|| v.get("OperatorName"))))
                    .unwrap_or_default()
            });

        let customer_phone = inner
            .get("customer")
            .map(|c| s_opt(c.get("phone")))
            .unwrap_or_default()
            .if_empty_then(|| s_opt(inner.get("customerPhone")))
            .if_empty_then(|| {
                vehicle_obj
                    .map(|v| s_opt(v.get("smsPhone").or_else(|| v.get("phone"))))
                    .unwrap_or_default()
            })
            .if_empty_then(|| s_opt(inner.get("phone")));

        let address = vehicle_obj
            .map(|v| s_opt(v.get("address")))
            .unwrap_or_default()
            .if_empty_then(|| s_opt(inner.get("address")));

        let (route, route_permit_expiry) = extract_route_permit(vehicle_obj, inner);
        let note = s_opt(inner.get("note"));

        let paid_at = s_opt(inner.get("paidAt"));
        let payment_date_raw = s_opt(inner.get("paymentDate"));
        let billing_date_raw = s_opt(inner.get("billingDate"));
        let period_start_raw = s_opt(inner.get("periodStart"));
        let period_end_raw = s_opt(
            inner
                .get("periodEnd")
                .or_else(|| inner.get("validUntil"))
                .or_else(|| inner.get("expiryDate"))
                .or_else(|| inner.get("validUpto"))
                .or_else(|| inner.get("validTo")),
        );
        let created_at = res
            .external_content
            .as_ref()
            .map(|ext| s_opt(ext.get("createdTime").or_else(|| ext.get("createdAt"))))
            .unwrap_or_default();

        let pdate_src = if !paid_at.is_empty() {
            paid_at.as_str()
        } else if !payment_date_raw.is_empty() {
            payment_date_raw.as_str()
        } else {
            billing_date_raw.as_str()
        };
        let payment_date = parse_naive_date_converting_bs_to_ad(pdate_src);
        let payment_date_str = payment_date
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_else(|| date_part(pdate_src));

        let bdate_src = if !billing_date_raw.is_empty() {
            billing_date_raw.as_str()
        } else {
            pdate_src
        };
        let billing_date = parse_naive_date_converting_bs_to_ad(bdate_src).or(payment_date);
        let billing_date_str = billing_date
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_else(|| date_part(bdate_src));

        let pstart_src = if !period_start_raw.is_empty() {
            period_start_raw.as_str()
        } else {
            bdate_src
        };
        let period_start = parse_naive_date_converting_bs_to_ad(pstart_src).or(billing_date);
        let period_start_str = if !period_start_raw.is_empty() {
            date_part(&period_start_raw)
        } else {
            billing_date_str.clone()
        };

        let pend_src = if !period_end_raw.is_empty() {
            period_end_raw.as_str()
        } else {
            pstart_src
        };
        let period_end = parse_naive_date_converting_bs_to_ad(pend_src).or(period_start);
        let period_end_str = if !period_end_raw.is_empty() {
            date_part(&period_end_raw)
        } else {
            period_start_str.clone()
        };

        let compute_bs_ym = |raw: &str, parsed: Option<NaiveDate>| -> Option<(i32, u32)> {
            if !raw.trim().is_empty() {
                if let Some((y, m, _)) = ad_date_str_to_bs_ymd(raw) {
                    return Some((y, m));
                }
            }
            parsed.and_then(|d| {
                let y = d.year();
                let m = d.month();
                let day = d.day();
                if (2051..=2095).contains(&y) {
                    return Some((y, m));
                }
                if (1970..=2050).contains(&y) {
                    if let Some((by, bm, _)) = CompactDateTable::shared().lookup_ad_to_bs(y, m, day) {
                        return Some((by, bm));
                    }
                    let (by, bm) = if m > 4 || (m == 4 && day >= 14) {
                        (y + 57, m - 3)
                    } else if m <= 3 {
                        (y + 56, m + 9)
                    } else {
                        (y + 56, 12)
                    };
                    return Some((by, bm));
                }
                None
            })
        };
        let payment_bs_ym = compute_bs_ym(&payment_date_str, payment_date);
        let billing_bs_ym = compute_bs_ym(&billing_date_str, billing_date);
        let period_end_bs_ym = compute_bs_ym(&period_end_str, period_end);

        let billing_months = i32_opt(inner.get("billingMonths"));
        let subtotal = f64_opt(inner.get("subtotal"));
        let discount = f64_opt(inner.get("discount"));
        let vat_amount = f64_opt(inner.get("vatAmount"));
        let total_amount = inner
            .get("total")
            .or_else(|| inner.get("totalAmount"))
            .or_else(|| inner.get("grandTotal"))
            .or_else(|| inner.get("amount"))
            .map(|v| f64_opt(Some(v)))
            .unwrap_or(subtotal);
        let payment_method = s_opt(inner.get("paymentMethod"));

        let last_printed_at = inner
            .get("auditHistory")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter().rev().find_map(|entry| {
                    let act = entry.get("action").and_then(Value::as_str)?.trim();
                    if act.eq_ignore_ascii_case("PRINTED")
                        || act.eq_ignore_ascii_case("REPRINTED")
                    {
                        entry
                            .get("at")
                            .and_then(Value::as_str)
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                    } else {
                        None
                    }
                })
            });

        let last_repair_entry = inner
            .get("auditHistory")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter().rev().find(|entry| {
                    entry
                        .get("action")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .is_some_and(|act| {
                            act.eq_ignore_ascii_case("REPAIRED")
                                || act.eq_ignore_ascii_case("CORRECTED")
                                || act.eq_ignore_ascii_case("AMENDED")
                        })
                })
            });
        let last_amendment_entry = inner
            .get("amendments")
            .and_then(Value::as_array)
            .and_then(|arr| arr.last());
        let top_last_corr = inner.get("lastCorrection").filter(|v| v.is_object());
        let repaired_flag_top = inner
            .get("isRepaired")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || inner
                .get("isAmended")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            || inner
                .get("status")
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("AMENDED"));
        let is_repaired = repaired_flag_top
            || top_last_corr.is_some()
            || last_repair_entry.is_some()
            || last_amendment_entry.is_some();

        let repaired_at = top_last_corr
            .and_then(|lc| {
                lc.get("repairedAt")
                    .or_else(|| lc.get("at"))
                    .or_else(|| lc.get("timestamp"))
                    .and_then(Value::as_str)
            })
            .or_else(|| inner.get("repairedAt").and_then(Value::as_str))
            .or_else(|| {
                last_repair_entry
                    .and_then(|e| e.get("at").or_else(|| e.get("timestamp")).and_then(Value::as_str))
            })
            .or_else(|| {
                last_amendment_entry
                    .and_then(|e| e.get("at").or_else(|| e.get("repairedAt")).and_then(Value::as_str))
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let repaired_reason = top_last_corr
            .and_then(|lc| lc.get("reason").and_then(Value::as_str))
            .or_else(|| {
                inner
                    .get("repairedReason")
                    .or_else(|| inner.get("correctionReason"))
                    .or_else(|| inner.get("amendReason"))
                    .and_then(Value::as_str)
            })
            .or_else(|| {
                last_repair_entry
                    .and_then(|e| e.get("reason").or_else(|| e.get("note")).and_then(Value::as_str))
            })
            .or_else(|| {
                last_amendment_entry
                    .and_then(|e| e.get("reason").or_else(|| e.get("note")).and_then(Value::as_str))
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let corrected_by = top_last_corr
            .and_then(|lc| {
                lc.get("repairedBy")
                    .or_else(|| lc.get("correctedBy"))
                    .or_else(|| lc.get("by"))
                    .and_then(Value::as_str)
            })
            .or_else(|| {
                inner
                    .get("correctedBy")
                    .or_else(|| inner.get("repairedBy"))
                    .and_then(Value::as_str)
            })
            .or_else(|| {
                last_repair_entry.and_then(|e| {
                    e.get("by")
                        .or_else(|| e.get("userName"))
                        .or_else(|| e.get("actor"))
                        .and_then(Value::as_str)
                })
            })
            .or_else(|| {
                last_amendment_entry.and_then(|e| {
                    e.get("by")
                        .or_else(|| e.get("repairedBy"))
                        .and_then(Value::as_str)
                })
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let last_correction = if let Some(lc) = top_last_corr {
            Some(lc.clone())
        } else if is_repaired {
            Some(serde_json::json!({
                "reason": repaired_reason,
                "repairedAt": repaired_at,
                "repairedBy": corrected_by,
            }))
        } else {
            None
        };

        let mut items = Vec::new();
        if let Some(arr) = inner.get("items").and_then(Value::as_array) {
            for (idx, item) in arr.iter().enumerate() {
                let fee_head_id = extract_string_or_int(item.get("feeHeadId"))
                    .or_else(|| extract_string_or_int(item.get("id")))
                    .unwrap_or_default();
                let fee_title = s_opt(item.get("title").or_else(|| item.get("feeTitle")));
                let fee_title_norm = normalize_key(&fee_title);
                let billing_entity = s_opt(item.get("billingEntity"));
                let billing_entity_id = extract_string_or_int(item.get("billingEntityId"))
                    .unwrap_or_default();
                let amount = f64_opt(item.get("amount"));
                items.push(ProjectedReceiptItem {
                    item_index: idx,
                    fee_head_id,
                    fee_title,
                    fee_title_norm,
                    billing_entity,
                    billing_entity_id,
                    amount,
                });
            }
        }

        Some(Self {
            receipt_id,
            receipt_number,
            billing_type,
            status,
            is_paid,
            is_ignored,
            branch_id,
            branch_name,
            branch_name_lower,
            branch_code,
            sangh_branch,
            fiscal_year_id,
            fiscal_year_canonical,
            created_by_id,
            created_by_name,
            created_by_username,
            vehicle_id,
            vehicle_uid,
            vehicle_number,
            vehicle_number_norm,
            canonical_plate,
            extra_vehicle_ids,
            extra_plates_norm,
            vehicle_type,
            vehicle_type_norm,
            customer_name,
            operator_name,
            customer_phone,
            address,
            route,
            route_permit_expiry,
            note,
            payment_date,
            billing_date,
            period_start,
            period_end,
            payment_bs_ym,
            billing_bs_ym,
            period_end_bs_ym,
            payment_date_str,
            billing_date_str,
            period_start_str,
            period_end_str,
            billing_months,
            subtotal,
            discount,
            vat_amount,
            total_amount,
            payment_method,
            paid_at,
            created_at,
            last_printed_at,
            is_repaired,
            repaired_at,
            repaired_reason,
            corrected_by,
            last_correction,
            items,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct ReportIndex {
    pub receipts: HashMap<i32, Arc<ProjectedReceipt>>,
    pub by_payment_date: BTreeMap<NaiveDate, Vec<i32>>,
    pub by_billing_date: BTreeMap<NaiveDate, Vec<i32>>,
    pub by_period_end: BTreeMap<NaiveDate, Vec<i32>>,
    pub by_fiscal_year: HashMap<Box<str>, Vec<i32>>,
    pub by_branch_lower: HashMap<Box<str>, Vec<i32>>,
    pub by_sangh_branch_slug: HashMap<Box<str>, Vec<i32>>,
    pub by_fee_head_id: HashMap<Box<str>, Vec<i32>>,
    pub by_vehicle_norm: HashMap<Box<str>, Vec<i32>>,
    pub by_vehicle_alnum: HashMap<Box<str>, Vec<i32>>,
    pub by_vehicle_id: HashMap<Box<str>, Vec<i32>>,
    pub by_vehicle_uid: HashMap<Box<str>, Vec<i32>>,
    pub by_canonical_plate: HashMap<Box<str>, Vec<i32>>,
    pub fee_heads_by_fy: HashMap<Box<str>, Vec<FeeHeadDef>>,
    pub all_fee_heads: Vec<FeeHeadDef>,
    pub category_lookup: VehicleCategoryLookup,
    pub category_by_vehicle_type: HashMap<Box<str>, String>,
    pub categories_ordered: Vec<String>,
    pub branches_by_id: HashMap<Box<str>, BranchDef>,
    pub branches_by_name_lower: HashMap<Box<str>, BranchDef>,
    pub all_branches: Vec<BranchDef>,
    pub users: Vec<UserDef>,
    pub all_fiscal_years: Vec<String>,
}

#[inline]
fn push_sorted_vec(vec: &mut Vec<i32>, id: i32) {
    if vec.last().is_none_or(|&last| id > last) {
        vec.push(id);
    } else if let Err(pos) = vec.binary_search(&id) {
        vec.insert(pos, id);
    }
}

#[inline]
fn remove_sorted_vec(vec: &mut Vec<i32>, id: i32) {
    if let Ok(pos) = vec.binary_search(&id) {
        vec.remove(pos);
    }
}

fn push_set_idx(map: &mut HashMap<Box<str>, Vec<i32>>, key: &str, id: i32) {
    if key.is_empty() {
        return;
    }
    if let Some(vec) = map.get_mut(key) {
        push_sorted_vec(vec, id);
    } else {
        map.insert(key.into(), vec![id]);
    }
}

fn remove_set_idx(map: &mut HashMap<Box<str>, Vec<i32>>, key: &str, id: i32) {
    if let Some(vec) = map.get_mut(key) {
        remove_sorted_vec(vec, id);
        if vec.is_empty() {
            map.remove(key);
        }
    }
}

fn push_date_idx(map: &mut BTreeMap<NaiveDate, Vec<i32>>, date: Option<NaiveDate>, id: i32) {
    if let Some(d) = date {
        let vec = map.entry(d).or_default();
        push_sorted_vec(vec, id);
    }
}

fn remove_date_idx(map: &mut BTreeMap<NaiveDate, Vec<i32>>, date: Option<NaiveDate>, id: i32) {
    if let Some(d) = date {
        if let Some(vec) = map.get_mut(&d) {
            remove_sorted_vec(vec, id);
            if vec.is_empty() {
                map.remove(&d);
            }
        }
    }
}

fn retain_sorted_intersection(acc: &mut Vec<i32>, other: &[i32]) {
    if acc.is_empty() || other.is_empty() {
        acc.clear();
        return;
    }
    if acc.len().saturating_mul(8) < other.len() {
        let mut slice = other;
        acc.retain(|id| match slice.binary_search(id) {
            Ok(pos) => {
                slice = &slice[pos + 1..];
                true
            }
            Err(pos) => {
                slice = &slice[pos..];
                false
            }
        });
        return;
    }
    let mut i = 0usize;
    let mut j = 0usize;
    let mut write = 0usize;
    while i < acc.len() && j < other.len() {
        match acc[i].cmp(&other[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                acc[write] = acc[i];
                write += 1;
                i += 1;
                j += 1;
            }
        }
    }
    acc.truncate(write);
}

impl ReportIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_bill(&mut self, res: &DatabaseResource, fy_config: &mut FiscalYearConfig) {
        let Some(projected) = ProjectedReceipt::from_bill(res, fy_config) else {
            if let Some(id) = res.id {
                self.remove_bill(id);
            }
            return;
        };
        let id = projected.receipt_id;
        self.remove_bill(id);

        let arc = Arc::new(projected);
        push_date_idx(&mut self.by_payment_date, arc.payment_date, id);
        push_date_idx(&mut self.by_billing_date, arc.billing_date, id);
        push_date_idx(&mut self.by_period_end, arc.period_end, id);
        push_set_idx(&mut self.by_fiscal_year, &arc.fiscal_year_canonical, id);
        push_set_idx(&mut self.by_branch_lower, &arc.branch_name_lower, id);
        if !arc.sangh_branch.trim().is_empty() {
            for tok in split_sangh_branches(&arc.sangh_branch) {
                let slug = normalize_tenant_slug(&tok);
                if !slug.is_empty() {
                    push_set_idx(&mut self.by_sangh_branch_slug, &slug, id);
                }
            }
        }
        push_set_idx(&mut self.by_vehicle_norm, &arc.vehicle_number_norm, id);
        if !arc.vehicle_number.is_empty() {
            let alnum_raw = normalize_vehicle_alnum_upper(&arc.vehicle_number);
            if !alnum_raw.is_empty() {
                push_set_idx(&mut self.by_vehicle_alnum, &alnum_raw, id);
            }
            let alnum_ascii = normalize_vehicle_alnum_upper(&normalize_ascii_digits(&arc.vehicle_number));
            if !alnum_ascii.is_empty() && alnum_ascii != alnum_raw {
                push_set_idx(&mut self.by_vehicle_alnum, &alnum_ascii, id);
            }
        }
        for extra_p in &arc.extra_plates_norm {
            push_set_idx(&mut self.by_vehicle_norm, extra_p, id);
            push_set_idx(&mut self.by_canonical_plate, extra_p, id);
            let extra_alnum = normalize_vehicle_alnum_upper(extra_p);
            if !extra_alnum.is_empty() {
                push_set_idx(&mut self.by_vehicle_alnum, &extra_alnum, id);
            }
        }
        if !arc.canonical_plate.is_empty() {
            push_set_idx(&mut self.by_canonical_plate, &arc.canonical_plate, id);
        }
        if !arc.vehicle_id.is_empty() {
            let vid_lower = arc.vehicle_id.to_ascii_lowercase();
            push_set_idx(&mut self.by_vehicle_norm, &vid_lower, id);
            let vid_norm = normalize_ascii_digits(arc.vehicle_id.trim()).to_ascii_lowercase();
            push_set_idx(&mut self.by_vehicle_id, &vid_norm, id);
        }
        for extra_vid in &arc.extra_vehicle_ids {
            push_set_idx(&mut self.by_vehicle_id, extra_vid, id);
        }
        if !arc.vehicle_uid.is_empty() {
            push_set_idx(&mut self.by_vehicle_uid, &arc.vehicle_uid, id);
        }
        for item in &arc.items {
            if !item.fee_head_id.is_empty() {
                push_set_idx(&mut self.by_fee_head_id, &item.fee_head_id, id);
            }
        }
        self.receipts.insert(id, arc);
    }

    pub fn remove_bill(&mut self, bill_id: i32) {
        let Some(old) = self.receipts.remove(&bill_id) else {
            return;
        };
        remove_date_idx(&mut self.by_payment_date, old.payment_date, bill_id);
        remove_date_idx(&mut self.by_billing_date, old.billing_date, bill_id);
        remove_date_idx(&mut self.by_period_end, old.period_end, bill_id);
        remove_set_idx(&mut self.by_fiscal_year, &old.fiscal_year_canonical, bill_id);
        remove_set_idx(&mut self.by_branch_lower, &old.branch_name_lower, bill_id);
        if !old.sangh_branch.trim().is_empty() {
            for tok in split_sangh_branches(&old.sangh_branch) {
                let slug = normalize_tenant_slug(&tok);
                if !slug.is_empty() {
                    remove_set_idx(&mut self.by_sangh_branch_slug, &slug, bill_id);
                }
            }
        }
        remove_set_idx(&mut self.by_vehicle_norm, &old.vehicle_number_norm, bill_id);
        if !old.vehicle_number.is_empty() {
            let alnum_raw = normalize_vehicle_alnum_upper(&old.vehicle_number);
            if !alnum_raw.is_empty() {
                remove_set_idx(&mut self.by_vehicle_alnum, &alnum_raw, bill_id);
            }
            let alnum_ascii = normalize_vehicle_alnum_upper(&normalize_ascii_digits(&old.vehicle_number));
            if !alnum_ascii.is_empty() && alnum_ascii != alnum_raw {
                remove_set_idx(&mut self.by_vehicle_alnum, &alnum_ascii, bill_id);
            }
        }
        for extra_p in &old.extra_plates_norm {
            remove_set_idx(&mut self.by_vehicle_norm, extra_p, bill_id);
            remove_set_idx(&mut self.by_canonical_plate, extra_p, bill_id);
            let extra_alnum = normalize_vehicle_alnum_upper(extra_p);
            if !extra_alnum.is_empty() {
                remove_set_idx(&mut self.by_vehicle_alnum, &extra_alnum, bill_id);
            }
        }
        if !old.canonical_plate.is_empty() {
            remove_set_idx(&mut self.by_canonical_plate, &old.canonical_plate, bill_id);
        }
        if !old.vehicle_id.is_empty() {
            let vid_lower = old.vehicle_id.to_ascii_lowercase();
            remove_set_idx(&mut self.by_vehicle_norm, &vid_lower, bill_id);
            let vid_norm = normalize_ascii_digits(old.vehicle_id.trim()).to_ascii_lowercase();
            remove_set_idx(&mut self.by_vehicle_id, &vid_norm, bill_id);
        }
        for extra_vid in &old.extra_vehicle_ids {
            remove_set_idx(&mut self.by_vehicle_id, extra_vid, bill_id);
        }
        if !old.vehicle_uid.is_empty() {
            remove_set_idx(&mut self.by_vehicle_uid, &old.vehicle_uid, bill_id);
        }
        for item in &old.items {
            if !item.fee_head_id.is_empty() {
                remove_set_idx(&mut self.by_fee_head_id, &item.fee_head_id, bill_id);
            }
        }
    }

    /// Returns deduplicated, ascending receipt IDs matching any of the supplied vehicle keys
    /// across `by_vehicle_id`, `by_vehicle_norm`, `by_canonical_plate`, and `by_vehicle_uid`.
    pub fn receipt_ids_for_vehicle_and_uids(
        &self,
        uids: &HashSet<String>,
        vehicle_ids: &HashSet<String>,
        db_ids: &HashSet<i32>,
        plates_norm_or_canon: &HashSet<String>,
    ) -> Vec<i32> {
        let mut out: Vec<i32> = Vec::new();
        for uid in uids {
            let t = uid.trim();
            if !t.is_empty() {
                if let Some(ids) = self.by_vehicle_uid.get(t) {
                    out.extend_from_slice(ids);
                }
            }
        }
        for vid in vehicle_ids {
            let t = vid.trim();
            if t.is_empty() {
                continue;
            }
            if let Some(ids) = self.by_vehicle_id.get(t) {
                out.extend_from_slice(ids);
            }
            let lower = normalize_ascii_digits(t).to_ascii_lowercase();
            if lower != t {
                if let Some(ids) = self.by_vehicle_id.get(lower.as_str()) {
                    out.extend_from_slice(ids);
                }
            }
            if let Some(ids) = self.by_vehicle_norm.get(lower.as_str()) {
                out.extend_from_slice(ids);
            }
        }
        for &db_id in db_ids {
            let db_str = db_id.to_string();
            if let Some(ids) = self.by_vehicle_id.get(db_str.as_str()) {
                out.extend_from_slice(ids);
            }
            if let Some(ids) = self.by_vehicle_norm.get(db_str.as_str()) {
                out.extend_from_slice(ids);
            }
        }
        for plate in plates_norm_or_canon {
            if plate.is_empty() {
                continue;
            }
            if let Some(ids) = self.by_vehicle_norm.get(plate.as_str()) {
                out.extend_from_slice(ids);
            }
            if let Some(ids) = self.by_canonical_plate.get(plate.as_str()) {
                out.extend_from_slice(ids);
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    pub fn receipt_ids_for_vehicle_keys(
        &self,
        vehicle_ids: &HashSet<String>,
        db_ids: &HashSet<i32>,
        plates_norm_or_canon: &HashSet<String>,
    ) -> Vec<i32> {
        static EMPTY_UIDS: std::sync::LazyLock<HashSet<String>> =
            std::sync::LazyLock::new(HashSet::new);
        self.receipt_ids_for_vehicle_and_uids(&EMPTY_UIDS, vehicle_ids, db_ids, plates_norm_or_canon)
    }

    fn candidate_slices<'a>(
        &'a self,
        tenant_sangh_branch: Option<&str>,
        fiscal_year_canonical: Option<&str>,
        branch_lower: Option<&str>,
        fee_head_id: Option<&str>,
        vehicle_key: Option<&str>,
    ) -> Option<Vec<Cow<'a, [i32]>>> {
        let mut sets: Vec<Cow<'a, [i32]>> = Vec::with_capacity(5);
        const EMPTY_SLICE: &[i32] = &[];

        if let Some(raw_t) = tenant_sangh_branch.map(str::trim).filter(|s| !s.is_empty()) {
            let mut single: Option<&[i32]> = None;
            let mut tenant_union: Option<Vec<i32>> = None;
            let mut push_slice = |s: &'a [i32]| {
                if let Some(ref mut u) = tenant_union {
                    u.extend_from_slice(s);
                } else if let Some(first) = single {
                    let mut u = Vec::with_capacity(first.len() + s.len());
                    u.extend_from_slice(first);
                    u.extend_from_slice(s);
                    tenant_union = Some(u);
                } else {
                    single = Some(s);
                }
            };
            for tok in split_sangh_branches(raw_t) {
                let slug = normalize_tenant_slug(&tok);
                if !slug.is_empty() {
                    if let Some(s) = self.by_sangh_branch_slug.get(slug.as_str()) {
                        push_slice(s.as_slice());
                    }
                    // Legacy bills may match by branch_name_lower when sangh_branch column was empty
                    if let Some(s) = self.by_branch_lower.get(normalize_key(&tok).as_str()) {
                        push_slice(s.as_slice());
                    }
                }
            }
            if let Some(mut u) = tenant_union {
                u.sort_unstable();
                u.dedup();
                sets.push(Cow::Owned(u));
            } else if let Some(s) = single {
                sets.push(Cow::Borrowed(s));
            } else {
                sets.push(Cow::Borrowed(EMPTY_SLICE));
            }
        }

        if let Some(fy) = fiscal_year_canonical.map(str::trim).filter(|s| !s.is_empty()) {
            let s = self
                .by_fiscal_year
                .get(canonical_fiscal_year_short(fy).as_str())
                .map_or(EMPTY_SLICE, Vec::as_slice);
            sets.push(Cow::Borrowed(s));
        }

        if let Some(bl) = branch_lower.map(str::trim).filter(|s| !s.is_empty()) {
            let s = self
                .by_branch_lower
                .get(bl)
                .map_or(EMPTY_SLICE, Vec::as_slice);
            sets.push(Cow::Borrowed(s));
        }

        if let Some(fhid) = fee_head_id.map(str::trim).filter(|s| !s.is_empty()) {
            let s = self
                .by_fee_head_id
                .get(fhid)
                .map_or(EMPTY_SLICE, Vec::as_slice);
            sets.push(Cow::Borrowed(s));
        }

        if let Some(vk) = vehicle_key.map(str::trim).filter(|s| !s.is_empty()) {
            let mut single: Option<&[i32]> = None;
            let mut v_union: Option<Vec<i32>> = None;
            let mut push_slice = |s: &'a [i32]| {
                if let Some(ref mut u) = v_union {
                    u.extend_from_slice(s);
                } else if let Some(first) = single {
                    let mut u = Vec::with_capacity(first.len() + s.len());
                    u.extend_from_slice(first);
                    u.extend_from_slice(s);
                    v_union = Some(u);
                } else {
                    single = Some(s);
                }
            };
            if let Some(s) = self.by_vehicle_norm.get(vk) {
                push_slice(s.as_slice());
            }
            if let Some(s) = self.by_canonical_plate.get(vk) {
                push_slice(s.as_slice());
            }
            let vk_lower = normalize_ascii_digits(vk).to_ascii_lowercase();
            if vk_lower != vk {
                if let Some(s) = self.by_vehicle_norm.get(vk_lower.as_str()) {
                    push_slice(s.as_slice());
                }
            }
            if let Some(s) = self.by_vehicle_id.get(vk_lower.as_str()) {
                push_slice(s.as_slice());
            }
            if let Some(norm) = normalize_vehicle_number(vk) {
                if norm != vk && norm != vk_lower {
                    if let Some(s) = self.by_vehicle_norm.get(norm.as_str()) {
                        push_slice(s.as_slice());
                    }
                }
            }
            if let Some(canon) = canonical_normalized_key(vk) {
                if let Some(s) = self.by_canonical_plate.get(canon.as_str()) {
                    push_slice(s.as_slice());
                }
            }
            if let Some(mut u) = v_union {
                u.sort_unstable();
                u.dedup();
                sets.push(Cow::Owned(u));
            } else if let Some(s) = single {
                sets.push(Cow::Borrowed(s));
            } else {
                sets.push(Cow::Borrowed(EMPTY_SLICE));
            }
        }

        if sets.is_empty() {
            None
        } else {
            sets.sort_by_key(|s| s.len());
            Some(sets)
        }
    }

    /// Computes a pruned candidate set by intersecting active secondary index slices
    /// (`tenant_slugs`, `fiscal_year_canonical`, `branch_lower`, `fee_head_id`, `vehicle_norm`).
    /// Returns `None` when no selective filter is active.
    pub fn candidate_ids(
        &self,
        tenant_sangh_branch: Option<&str>,
        fiscal_year_canonical: Option<&str>,
        branch_lower: Option<&str>,
        fee_head_id: Option<&str>,
        vehicle_key: Option<&str>,
    ) -> Option<BTreeSet<i32>> {
        self.candidate_ids_vec(
            tenant_sangh_branch,
            fiscal_year_canonical,
            branch_lower,
            fee_head_id,
            vehicle_key,
        )
        .map(|v| v.into_iter().collect())
    }

    /// Computes a sorted `Vec<i32>` of candidate bill IDs using zero-overhead sorted slice intersection.
    pub fn candidate_ids_vec(
        &self,
        tenant_sangh_branch: Option<&str>,
        fiscal_year_canonical: Option<&str>,
        branch_lower: Option<&str>,
        fee_head_id: Option<&str>,
        vehicle_key: Option<&str>,
    ) -> Option<Vec<i32>> {
        let sets = self.candidate_slices(
            tenant_sangh_branch,
            fiscal_year_canonical,
            branch_lower,
            fee_head_id,
            vehicle_key,
        )?;
        let mut iter = sets.into_iter();
        let first = iter.next()?;
        if first.is_empty() {
            return Some(Vec::new());
        }
        let mut acc = first.into_owned();
        for other in iter {
            if acc.is_empty() {
                break;
            }
            retain_sorted_intersection(&mut acc, &other);
        }
        Some(acc)
    }

    pub fn resolve_category_for_tenant(
        &self,
        tenant_slug: Option<&str>,
        vehicle_type: &str,
    ) -> String {
        let norm = normalize_key(vehicle_type);
        if norm.is_empty() {
            return "वर्ग उपलब्ध छैन".to_string();
        }
        if let Some(cat) = self.category_lookup.resolve_for_tenant(tenant_slug, vehicle_type) {
            return cat.name.clone();
        }
        if tenant_slug.is_none() {
            if let Some(c) = self.category_by_vehicle_type.get(norm.as_str()) {
                return c.clone();
            }
        }
        "वर्गीकृत नभएको".to_string()
    }

    pub fn rebuild_dimensions<'a>(
        &mut self,
        branches: impl IntoIterator<Item = &'a DatabaseResource>,
        users: impl IntoIterator<Item = &'a DatabaseResource>,
        billing_rules: impl IntoIterator<Item = &'a DatabaseResource>,
        categories: impl IntoIterator<Item = &'a DatabaseResource>,
        fy_config: &FiscalYearConfig,
    ) {
        self.branches_by_id.clear();
        self.branches_by_name_lower.clear();
        self.all_branches.clear();
        self.users.clear();
        self.fee_heads_by_fy.clear();
        self.all_fee_heads.clear();
        self.category_by_vehicle_type.clear();
        self.categories_ordered.clear();

        for b in branches {
            let Some(inner) = b.inner_content.as_ref() else {
                continue;
            };
            let outer_id = b.id.map(|x| x.to_string()).unwrap_or_default();
            let inner_id = extract_string_or_int(inner.get("id")).unwrap_or_default();
            let bid = if !outer_id.is_empty() {
                outer_id.clone()
            } else {
                inner_id.clone()
            };
            let name = s_opt(inner.get("name").or_else(|| inner.get("branchName")));
            if name.is_empty() {
                continue;
            }
            let code = s_opt(
                inner
                    .get("BranchCode")
                    .or_else(|| inner.get("branchCode"))
                    .or_else(|| inner.get("code")),
            );
            let sangh_branch = extract_sangh_branch_from_resource(b).unwrap_or_default();
            let status = s_opt(inner.get("status"));
            let is_active = if status.is_empty() {
                inner
                    .get("isActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(true)
            } else {
                !status.eq_ignore_ascii_case("INACTIVE")
                    && !status.eq_ignore_ascii_case("DISABLED")
                    && !status.eq_ignore_ascii_case("DELETED")
            };
            let def = BranchDef {
                id: bid.clone(),
                name_lower: normalize_key(&name),
                name,
                code,
                sangh_branch,
                status,
                is_active,
            };
            if !def.id.is_empty() {
                self.branches_by_id
                    .insert(def.id.as_str().into(), def.clone());
            }
            if !inner_id.is_empty() && inner_id != def.id {
                self.branches_by_id
                    .insert(inner_id.as_str().into(), def.clone());
            }
            self.branches_by_name_lower
                .insert(def.name_lower.as_str().into(), def.clone());
            self.all_branches.push(def);
        }

        for u in users {
            let Some(inner) = u.inner_content.as_ref() else {
                continue;
            };
            let uid = u
                .id
                .map(|x| x.to_string())
                .or_else(|| extract_string_or_int(inner.get("id")))
                .unwrap_or_default();
            let name = s_opt(inner.get("name"));
            let email = s_opt(inner.get("email").or_else(|| inner.get("username")));
            let branch_id = extract_string_or_int(inner.get("branchId"))
                .or_else(|| {
                    inner
                        .get("branch")
                        .and_then(|b| extract_string_or_int(b.get("id")))
                })
                .unwrap_or_default();
            let mut branch_name = s_opt(inner.get("branchName")).if_empty_then(|| {
                inner
                    .get("branch")
                    .map(|b| s_opt(b.get("name")))
                    .unwrap_or_default()
            });
            if branch_name.is_empty() && !branch_id.is_empty() {
                if let Some(bdef) = self.branches_by_id.get(branch_id.as_str()) {
                    branch_name = bdef.name.clone();
                }
            }
            let sangh_branch = extract_sangh_branch_from_resource(u).unwrap_or_default();
            let mut sthaniya_branches = Vec::new();
            if let Some(arr) = inner
                .get("sthaniyaBranches")
                .or_else(|| inner.get("sanghBranches"))
                .and_then(Value::as_array)
            {
                for v in arr {
                    if let Some(s) = v.as_str() {
                        let t = s.trim();
                        if !t.is_empty() && !sthaniya_branches.iter().any(|x: &String| x.eq_ignore_ascii_case(t)) {
                            sthaniya_branches.push(t.to_string());
                        }
                    }
                }
            }
            if !sangh_branch.is_empty() {
                for tok in split_sangh_branches(&sangh_branch) {
                    if !tok.is_empty()
                        && !sthaniya_branches
                            .iter()
                            .any(|x| x.eq_ignore_ascii_case(&tok))
                    {
                        sthaniya_branches.push(tok);
                    }
                }
            }
            let role = s_opt(inner.get("role"));
            let is_super_admin = inner
                .get("isSuperAdmin")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || role.eq_ignore_ascii_case("SUPERADMIN")
                || role.eq_ignore_ascii_case("SUPER_ADMIN")
                || email.eq_ignore_ascii_case("superadmin@narayanisangh.com");
            let all_branches = inner
                .get("allBranches")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let status = s_opt(inner.get("status"));
            self.users.push(UserDef {
                id: uid,
                name,
                email,
                branch_id,
                branch_name,
                sangh_branch,
                sthaniya_branches,
                role,
                is_super_admin,
                all_branches,
                status,
            });
        }

        let billing_rules_vec: Vec<&DatabaseResource> = billing_rules.into_iter().collect();
        let mut seen_fh_global: HashSet<(String, String, String)> = HashSet::new();
        let mut pass1_fh_meta: HashMap<(String, String), (String, bool)> = HashMap::new();
        let mut pass1_in_all: HashSet<(String, String)> = HashSet::new();

        // Pass 1: process explicit FEE_HEAD records first so edited names always win
        // over stale feeHead strings embedded in legacy BILLING_RULE records.
        for rule in &billing_rules_vec {
            let Some(inner) = rule.inner_content.as_ref() else {
                continue;
            };
            let rtype = s_opt(inner.get("resourceType"));
            if !rtype.eq_ignore_ascii_case("FEE_HEAD") {
                continue;
            }
            let fh_id = extract_string_or_int(inner.get("feeHeadId"))
                .or_else(|| {
                    rule.id
                        .map(|x| x.to_string())
                        .or_else(|| extract_string_or_int(inner.get("id")))
                })
                .unwrap_or_default();
            let fh_name = s_opt(inner.get("feeHead"))
                .if_empty_then(|| s_opt(inner.get("title")))
                .if_empty_then(|| s_opt(inner.get("name")));
            if fh_id.is_empty() || fh_name.is_empty() {
                continue;
            }
            let display_order = i32_opt(
                inner
                    .get("displayOrder")
                    .or_else(|| inner.get("order"))
                    .or_else(|| inner.get("sortOrder")),
            );
            let display_order = if display_order == 0 {
                fh_id.parse::<i32>().unwrap_or_else(|_| rule.id.unwrap_or(9999))
            } else {
                display_order
            };
            let raw_fy = extract_string_or_int(inner.get("fiscalYear"))
                .or_else(|| extract_string_or_int(inner.get("fiscalYearId")))
                .unwrap_or_default();
            let fy_canon = if raw_fy.is_empty() {
                String::new()
            } else {
                canonical_fiscal_year_short(&fy_config.display_for(&raw_fy))
            };
            let sangh_branch = extract_sangh_branch_from_resource(rule).unwrap_or_default();
            let tenant_slug = normalize_tenant_slug(&sangh_branch);
            let is_active = !s_opt(inner.get("status")).eq_ignore_ascii_case("INACTIVE");
            if !seen_fh_global.insert((tenant_slug.clone(), fy_canon.clone(), fh_id.clone())) {
                continue;
            }
            pass1_fh_meta
                .entry((tenant_slug.clone(), fh_id.clone()))
                .or_insert_with(|| (fh_name.clone(), is_active));
            let def = FeeHeadDef {
                id: fh_id.clone(),
                name: fh_name,
                display_order,
                fiscal_year_canonical: fy_canon.clone(),
                sangh_branch,
                is_active,
            };
            if !fy_canon.is_empty() {
                self.fee_heads_by_fy
                    .entry(fy_canon.into_boxed_str())
                    .or_default()
                    .push(def.clone());
            }
            pass1_in_all.insert((tenant_slug, fh_id));
            self.all_fee_heads.push(def);
        }

        // Pass 2: fill missing fee head IDs from legacy BILLING_RULE records.
        for rule in &billing_rules_vec {
            let Some(inner) = rule.inner_content.as_ref() else {
                continue;
            };
            let rtype = s_opt(inner.get("resourceType"));
            if rtype.eq_ignore_ascii_case("FEE_HEAD") {
                continue;
            }
            let fh_id = extract_string_or_int(inner.get("feeHeadId")).unwrap_or_default();
            let raw_fh_name = s_opt(inner.get("feeHead"))
                .if_empty_then(|| s_opt(inner.get("feeHead").and_then(|v| v.get("name"))))
                .if_empty_then(|| s_opt(inner.get("title")))
                .if_empty_then(|| s_opt(inner.get("name")));
            if fh_id.is_empty() {
                continue;
            }
            let raw_fy = extract_string_or_int(inner.get("fiscalYear"))
                .or_else(|| extract_string_or_int(inner.get("fiscalYearId")))
                .unwrap_or_default();
            let fy_canon = if raw_fy.is_empty() {
                String::new()
            } else {
                canonical_fiscal_year_short(&fy_config.display_for(&raw_fy))
            };
            let sangh_branch = extract_sangh_branch_from_resource(rule).unwrap_or_default();
            let tenant_slug = normalize_tenant_slug(&sangh_branch);
            let pair_key = (tenant_slug.clone(), fh_id.clone());
            let (fh_name, is_active) = if let Some((edited_name, edited_active)) =
                pass1_fh_meta.get(&pair_key)
            {
                (edited_name.clone(), *edited_active)
            } else {
                (
                    raw_fh_name,
                    !s_opt(inner.get("status")).eq_ignore_ascii_case("INACTIVE"),
                )
            };
            if fh_name.is_empty() {
                continue;
            }
            let display_order = i32_opt(
                inner
                    .get("displayOrder")
                    .or_else(|| inner.get("order"))
                    .or_else(|| inner.get("sortOrder")),
            );
            let display_order = if display_order == 0 {
                fh_id.parse::<i32>().unwrap_or_else(|_| rule.id.unwrap_or(9999))
            } else {
                display_order
            };
            if !seen_fh_global.insert((tenant_slug, fy_canon.clone(), fh_id)) {
                continue;
            }
            let def = FeeHeadDef {
                id: pair_key.1.clone(),
                name: fh_name,
                display_order,
                fiscal_year_canonical: fy_canon.clone(),
                sangh_branch,
                is_active,
            };
            if !fy_canon.is_empty() {
                self.fee_heads_by_fy
                    .entry(fy_canon.into_boxed_str())
                    .or_default()
                    .push(def.clone());
            }
            if !pass1_in_all.contains(&pair_key) {
                self.all_fee_heads.push(def);
            }
        }

        for list in self.fee_heads_by_fy.values_mut() {
            list.sort_by(|a, b| {
                a.display_order
                    .cmp(&b.display_order)
                    .then_with(|| a.name.cmp(&b.name))
            });
        }
        self.all_fee_heads.sort_by(|a, b| {
            a.display_order
                .cmp(&b.display_order)
                .then_with(|| a.name.cmp(&b.name))
        });

        let categories_vec: Vec<&DatabaseResource> = categories.into_iter().collect();
        self.category_lookup = VehicleCategoryLookup::build(categories_vec.iter().copied());
        let mut seen_cats = HashSet::new();
        for cat in categories_vec {
            let Some(inner) = cat.inner_content.as_ref() else {
                continue;
            };
            let cname = s_opt(
                inner
                    .get("category_name")
                    .or_else(|| inner.get("category"))
                    .or_else(|| inner.get("name")),
            );
            if cname.is_empty() {
                continue;
            }
            if seen_cats.insert(cname.clone()) {
                self.categories_ordered.push(cname.clone());
            }
            if let Some(arr) = inner
                .get("vehicle_types")
                .or_else(|| inner.get("vehicleTypes"))
                .and_then(Value::as_array)
            {
                for vt in arr {
                    let vt_str = match vt {
                        Value::String(s) => s.trim().to_string(),
                        Value::Object(map) => s_opt(map.get("name").or_else(|| map.get("title"))),
                        _ => String::new(),
                    };
                    if !vt_str.is_empty() {
                        let k = normalize_key(&vt_str);
                        if !k.is_empty() {
                            self.category_by_vehicle_type
                                .insert(k.into_boxed_str(), cname.clone());
                        }
                    }
                }
            }
        }

        self.refresh_fiscal_years(fy_config);
    }

    pub fn refresh_fiscal_years(&mut self, fy_config: &FiscalYearConfig) {
        let mut fys: Vec<String> = Vec::new();
        for k in self.by_fiscal_year.keys() {
            if !k.is_empty() && !fys.iter().any(|x| x == k.as_ref()) {
                fys.push(k.to_string());
            }
        }
        for k in self.fee_heads_by_fy.keys() {
            if !k.is_empty() && !fys.iter().any(|x| x == k.as_ref()) {
                fys.push(k.to_string());
            }
        }
        let default_fy = canonical_fiscal_year_short(&fy_config.default_or_fallback());
        if !default_fy.is_empty() && !fys.iter().any(|x| x == &default_fy) {
            fys.push(default_fy);
        }
        fys.sort_by(|a, b| b.cmp(a));
        self.all_fiscal_years = fys;
    }

    pub fn resolve_category(&self, vehicle_type: &str) -> String {
        let norm = normalize_key(vehicle_type);
        if norm.is_empty() {
            return "वर्ग उपलब्ध छैन".to_string();
        }
        self.category_by_vehicle_type
            .get(norm.as_str())
            .cloned()
            .unwrap_or_else(|| "वर्गीकृत नभएको".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use narayani_core::ResourceName;
    use serde_json::json;

    #[test]
    fn projects_live_db_null_status_and_lodbod_null_billing_type() {
        let mut fy = FiscalYearConfig::from_settings(&[]);
        let lodbod_bill = DatabaseResource {
            id: Some(259),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "paidAt": "2026-11-27T07:14:44.212Z",
                "status": null,
                "billingType": null,
                "lodbodPaymentReferenceId": "LB-99",
                "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                "vehicle": { "id": "24631", "vehicleNumber": "Province-0-55-744-CA-8536" },
                "fiscalYear": "2082/2083",
                "total": 2000,
                "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 2000 }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let proj = ProjectedReceipt::from_bill(&lodbod_bill, &mut fy).unwrap();
        assert_eq!(proj.status, "PAID");
        assert!(proj.is_paid);
        assert_eq!(proj.billing_type, "MEMBERSHIP");
        assert_eq!(proj.receipt_number, "MAIN.259");
        assert_eq!(proj.fiscal_year_canonical, "2082/83");
    }

    #[test]
    fn resolves_live_category_shapes_and_user_branch_join() {
        let cat_old = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleCategoryResource),
            inner_content: Some(json!({ "category_name": "बस", "vehicle_types": ["Bus"] })),
            external_content: None,
            sangh_branch: None,
        };
        let cat_new = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::VehicleCategoryResource),
            inner_content: Some(json!({ "category": "ट्रक", "vehicle_types": ["10 pangree"] })),
            external_content: None,
            sangh_branch: None,
        };
        let branch = DatabaseResource {
            id: Some(3),
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(json!({ "id": "3", "name": "चितवन", "BranchCode": "CIT" })),
            external_content: None,
            sangh_branch: None,
        };
        let user = DatabaseResource {
            id: Some(5),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({ "name": "Staff", "email": "s@test.com", "branchId": "3", "branchName": null })),
            external_content: None,
            sangh_branch: None,
        };
        let fy = FiscalYearConfig::from_settings(&[]);
        let mut idx = ReportIndex::new();
        idx.rebuild_dimensions(
            [&branch],
            [&user],
            std::iter::empty(),
            [&cat_old, &cat_new],
            &fy,
        );
        assert_eq!(idx.resolve_category("Bus"), "बस");
        assert_eq!(idx.resolve_category("10 pangree"), "ट्रक");
        assert_eq!(idx.resolve_category(""), "वर्ग उपलब्ध छैन");
        assert_eq!(idx.resolve_category("UnknownType"), "वर्गीकृत नभएको");
        assert_eq!(idx.users[0].branch_name, "चितवन");
    }

    #[test]
    fn test_candidate_ids_vec_parity_and_cache_instance_id() {
        let mut idx = ReportIndex::new();
        let fy = FiscalYearConfig::from_settings(&[]);
        let mut fy_mut = fy.clone();
        for i in 1..=20 {
            let bill = DatabaseResource {
                id: Some(i),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": format!("R-{i}"),
                    "fiscalYear": "2083/84",
                    "vehicle": { "id": format!("{}", i % 5 + 1), "vehicleNumber": format!("BA-1-PA-{}", 1000 + (i % 5)) },
                    "total": 500,
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            };
            idx.upsert_bill(&bill, &mut fy_mut);
        }
        let set = idx.candidate_ids(Some("Loadboard sthaniya"), Some("2083/84"), None, None, Some("ba1pa1001"));
        let vec = idx.candidate_ids_vec(Some("Loadboard sthaniya"), Some("2083/84"), None, None, Some("ba1pa1001"));
        assert_eq!(
            set.map(|s| s.into_iter().collect::<Vec<_>>()),
            vec
        );

        let c1 = crate::cache::Cache::new();
        let c2 = crate::cache::Cache::new();
        assert_ne!(c1.instance_id(), c2.instance_id());
    }

    #[test]
    fn perf_narayani_storage_hot_paths() {
        let mut idx = ReportIndex::new();
        let mut fy = FiscalYearConfig::from_settings(&[]);
        for i in 1..=200 {
            let bill = DatabaseResource {
                id: Some(i),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": format!("R-{i}"),
                    "fiscalYear": "2083/84",
                    "vehicle": { "id": format!("{}", i % 50 + 1), "vehicleNumber": format!("BA-1-PA-{}", 1000 + (i % 50)) },
                    "total": 500,
                    "sanghBranch": "Loadboard sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            };
            idx.upsert_bill(&bill, &mut fy);
        }
        let iters = 10_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for i in 0..iters {
            let vkey = format!("ba1pa{}", 1000 + (i % 50));
            if let Some(ids) = idx.candidate_ids_vec(Some("Loadboard sthaniya"), Some("2083/84"), None, None, Some(&vkey)) {
                sink += ids.len();
            }
        }
        let elapsed = t0.elapsed();
        assert!(sink > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-storage] candidate_ids_vec iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }

    #[test]
    fn rebuild_dimensions_prefers_edited_fee_head_over_stale_billing_rule() {
        let fy = FiscalYearConfig::from_settings(&[]);
        // Deliberately place stale BILLING_RULE BEFORE edited FEE_HEAD
        let stale_rule = DatabaseResource {
            id: Some(200),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "resourceType": "BILLING_RULE",
                "feeHeadId": "116",
                "feeHead": { "id": 116, "name": "पुरानो शुल्क" },
                "fiscalYear": "2083/84",
                "status": "ACTIVE",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let edited_fh = DatabaseResource {
            id: Some(116),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "resourceType": "FEE_HEAD",
                "feeHeadId": "116",
                "name": "सदस्यता नविकरण शुल्क",
                "fiscalYear": "2083/84",
                "status": "ACTIVE",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let inactive_fh = DatabaseResource {
            id: Some(117),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "resourceType": "FEE_HEAD",
                "feeHeadId": "117",
                "name": "बन्द शुल्क",
                "fiscalYear": null,
                "status": "INACTIVE",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let other_fy_stale_rule = DatabaseResource {
            id: Some(201),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "resourceType": "BILLING_RULE",
                "feeHeadId": "116",
                "feeHead": "अर्को पुरानो नाम",
                "fiscalYear": "2082/83",
                "status": "ACTIVE",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let legacy_only_rule = DatabaseResource {
            id: Some(202),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({
                "resourceType": "BILLING_RULE",
                "feeHeadId": "118",
                "feeHead": "लेगेसी शुल्क",
                "fiscalYear": "2083/84",
                "status": "ACTIVE",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let mut idx = ReportIndex::new();
        idx.rebuild_dimensions(
            std::iter::empty(),
            std::iter::empty(),
            [&stale_rule, &other_fy_stale_rule, &legacy_only_rule, &edited_fh, &inactive_fh],
            std::iter::empty(),
            &fy,
        );
        let fy83 = idx.fee_heads_by_fy.get("2083/84").unwrap();
        let h116 = fy83.iter().find(|h| h.id == "116").unwrap();
        assert_eq!(h116.name, "सदस्यता नविकरण शुल्क");
        assert!(h116.is_active);
        assert_eq!(h116.sangh_branch, "Loadboard sthaniya");
        assert!(fy83.iter().any(|h| h.id == "118" && h.name == "लेगेसी शुल्क"));

        let fy82 = idx.fee_heads_by_fy.get("2082/83").unwrap();
        let h116_82 = fy82.iter().find(|h| h.id == "116").unwrap();
        assert_eq!(h116_82.name, "सदस्यता नविकरण शुल्क");

        let h117 = idx.all_fee_heads.iter().find(|h| h.id == "117").unwrap();
        assert!(!h117.is_active);
        assert_eq!(idx.all_fee_heads.iter().filter(|h| h.id == "116").count(), 1);
    }
}
