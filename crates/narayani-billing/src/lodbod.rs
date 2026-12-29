use chrono::{Datelike, NaiveDate};
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_date::{Date, DateParams};
pub use narayani_integrations::lodbod::{
    LodbodPaymentLineItem, LodbodPaymentUpdatePayload, LODBOD_EVENT_PAYMENT_CHANGED,
    LODBOD_EVENT_PAYMENT_RECORDED,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

static LODBOD_WEBHOOK_EVENT_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseBillResource {
    pub id: Option<i32>,
    pub resource_name: Option<String>,
    pub inner_content: Option<Value>,
    pub external_content: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BillResource {
    pub id: Option<i32>,
    pub note: Option<String>,
    pub items: Vec<BillItem>,
    pub total: f64,
    pub subtotal: Option<f64>,
    pub discount: Option<f64>,
    pub branch: Option<BranchInfo>,
    #[serde(rename = "paidAt")]
    pub paid_at: Option<String>,
    pub vehicle: Option<BillVehicleInfo>,
    #[serde(rename = "createdBy")]
    pub created_by: Option<CreatedByInfo>,
    #[serde(rename = "periodStart")]
    pub period_start: Option<String>,
    #[serde(rename = "periodEnd")]
    pub period_end: Option<String>,
    #[serde(rename = "billingDate")]
    pub billing_date: Option<String>,
    #[serde(rename = "billingType")]
    pub billing_type: Option<String>,
    #[serde(rename = "fiscalYearId")]
    pub fiscal_year_id: Option<String>,
    #[serde(rename = "billingMonths")]
    pub billing_months: Option<i32>,
    #[serde(rename = "paymentMethod")]
    pub payment_method: Option<String>,
    #[serde(rename = "receiptNumber")]
    pub receipt_number: Option<String>,
    #[serde(rename = "receiptStatus", default, skip_serializing_if = "Option::is_none")]
    pub receipt_status: Option<String>,
    #[serde(rename = "receiptUrl", default, skip_serializing_if = "Option::is_none")]
    pub receipt_url: Option<String>,
    #[serde(rename = "lodbodPaymentReferenceId")]
    pub lodbod_payment_reference_id: Option<String>,
    #[serde(rename = "transactionId", alias = "esewaTransactionId", default)]
    pub transaction_id: Option<String>,
    #[serde(rename = "sanghBranch", alias = "SanghBranch", default, skip_serializing_if = "Option::is_none")]
    pub sangh_branch: Option<String>,
    pub status: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BillItem {
    pub title: String,
    pub amount: f64,
    #[serde(rename = "ruleId", default)]
    pub rule_id: Option<String>,
    #[serde(rename = "feeHeadId", default)]
    pub fee_head_id: Option<String>,
    #[serde(rename = "billingEntity", default)]
    pub billing_entity: Option<String>,
    #[serde(rename = "billingEntityId", default)]
    pub billing_entity_id: Option<String>,
    #[serde(rename = "periodId", default)]
    pub period_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BranchInfo {
    pub id: Option<String>,
    pub name: Option<String>,
    pub phone: Option<String>,
    pub address: Option<String>,
    #[serde(rename = "BranchCode", default)]
    pub branch_code: Option<String>,
    #[serde(rename = "contactPerson", default)]
    pub contact_person: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BillVehicleInfo {
    pub id: Option<String>,
    pub phone: Option<String>,
    pub address: Option<String>,
    #[serde(rename = "ownerName", default)]
    pub owner_name: Option<String>,
    #[serde(rename = "vehicleType", default)]
    pub vehicle_type: Option<String>,
    #[serde(rename = "vehicleNumber", default)]
    pub vehicle_number: Option<String>,
    #[serde(rename = "sanghBranch", alias = "SanghBranch", default, skip_serializing_if = "Option::is_none")]
    pub sangh_branch: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CreatedByInfo {
    pub id: Option<String>,
    pub name: Option<String>,
    pub username: Option<String>,
}

// LODBOD API Specific Models

pub const REQUIRED_STHANIYA_BRANCH: &str = "Loadboard sthaniya";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LodbodVehicleQuery {
    #[serde(rename = "vehicleId")]
    pub vehicle_id: String,
    #[serde(rename = "sthaniyaBranch")]
    pub sthaniya_branch: String,
    #[serde(rename = "vehicleNumber")]
    pub vehicle_number: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetVehicleBillingDetailsRequest {
    pub vehicles: Vec<LodbodVehicleQuery>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OwnerInfo {
    pub name: String,
    pub phone: String,
    #[serde(rename = "isMainOwner")]
    pub is_main_owner: bool,
    #[serde(rename = "isPaperOwner")]
    pub is_paper_owner: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OwnersResolution {
    #[serde(rename = "mainOwner")]
    pub main_owner: Option<OwnerInfo>,
    #[serde(rename = "paperOwner")]
    pub paper_owner: Option<OwnerInfo>,
    #[serde(rename = "samePerson")]
    pub same_person: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeriodItem {
    #[serde(rename = "periodId")]
    pub period_id: String,
    #[serde(rename = "periodLabel")]
    pub period_label: String,
    pub status: String,
    #[serde(rename = "dueDate", skip_serializing_if = "Option::is_none")]
    pub due_date: Option<String>,
    pub payable: bool,
    #[serde(rename = "receiptNumber", skip_serializing_if = "Option::is_none")]
    pub receipt_number: Option<String>,
    #[serde(rename = "paymentDate", skip_serializing_if = "Option::is_none")]
    pub payment_date: Option<String>,
    #[serde(rename = "paymentMethod", skip_serializing_if = "Option::is_none")]
    pub payment_method: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeeItem {
    #[serde(rename = "feeId")]
    pub fee_id: String,
    #[serde(rename = "feeTitle")]
    pub fee_title: String,
    pub amount: String,
    pub currency: String,
    #[serde(rename = "fiscalYear")]
    pub fiscal_year: String,
    #[serde(rename = "fiscalYearEligibility")]
    pub fiscal_year_eligibility: String,
    #[serde(rename = "billingPeriodType")]
    pub billing_period_type: String,
    #[serde(rename = "vehicleDetails")]
    pub vehicle_details: Option<Value>,
    #[serde(default)]
    pub periods: Vec<PeriodItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentHistoryItem {
    #[serde(rename = "billingId")]
    pub billing_id: String,
    #[serde(rename = "feeId")]
    pub fee_id: String,
    #[serde(rename = "feeTitle")]
    pub fee_title: String,
    pub amount: String,
    pub currency: String,
    #[serde(rename = "fiscalYear")]
    pub fiscal_year: String,
    #[serde(rename = "billingPeriod")]
    pub billing_period: String,
    #[serde(rename = "paymentStatus")]
    pub payment_status: String,
    #[serde(rename = "paymentMethod")]
    pub payment_method: String,
    #[serde(rename = "paymentDate")]
    pub payment_date: String,
    #[serde(rename = "receiptNumber")]
    pub receipt_number: String,
    #[serde(rename = "receiptUrl", default)]
    pub receipt_url: Option<String>,
    #[serde(rename = "dueDate", skip_serializing_if = "Option::is_none")]
    pub due_date: Option<String>,
    #[serde(rename = "lodbodPaymentReferenceId")]
    pub lodbod_payment_reference_id: Option<String>,
    #[serde(rename = "items", default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<LodbodPaymentLineItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VehicleBillingDetails {
    #[serde(rename = "vehicleId")]
    pub vehicle_id: String,
    #[serde(rename = "vehicleNumber")]
    pub vehicle_number: String,
    #[serde(rename = "sthaniyaBranch", default, skip_serializing_if = "Option::is_none")]
    pub sthaniya_branch: Option<String>,
    #[serde(rename = "logoUrl", default)]
    pub logo_url: Option<String>,
    #[serde(rename = "vehicleStatus")]
    pub vehicle_status: String,
    pub owners: Option<OwnersResolution>,
    pub fees: Vec<FeeItem>,
    #[serde(rename = "paymentHistory", default)]
    pub payment_history: Vec<PaymentHistoryItem>,
    #[serde(rename = "isSampleBillingData", default, skip_serializing_if = "Option::is_none")]
    pub is_sample_billing_data: Option<bool>,
    #[serde(rename = "sampleSourceBranch", default, skip_serializing_if = "Option::is_none")]
    pub sample_source_branch: Option<String>,
    #[serde(rename = "message", default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LodbodSanghBranchItem {
    #[serde(rename = "sanghBranch")]
    pub sangh_branch: String,
    pub slug: String,
    #[serde(rename = "logoUrl", default)]
    pub logo_url: Option<String>,
    #[serde(rename = "activeBillingRulesCount")]
    pub active_billing_rules_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SelectedFeePeriod {
    #[serde(rename = "periodId")]
    pub period_id: String,
    pub amount: String,
}

pub fn deserialize_opt_amount_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected string or number for SelectedFee.amount, got {}",
            other
        ))),
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SelectedFee {
    #[serde(rename = "feeId")]
    pub fee_id: String,
    #[serde(rename = "feeTitle")]
    pub fee_title: String,
    #[serde(rename = "fiscalYear")]
    pub fiscal_year: String,
    #[serde(rename = "billingPeriodType", default)]
    pub billing_period_type: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_amount_string"
    )]
    pub amount: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub periods: Vec<SelectedFeePeriod>,
}

pub fn deserialize_string_or_null_default<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.trim().to_string()),
        Some(Value::Number(n)) => Ok(n.to_string()),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected string, number, or null, got {}",
            other
        ))),
    }
}

pub fn deserialize_opt_trimmed_string<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected string or null for paymentMethod, got {}",
            other
        ))),
    }
}

pub fn resolve_public_asset_url(raw_url: &str) -> String {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let is_http = trimmed
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
        || trimmed
            .get(..8)
            .is_some_and(|p| p.eq_ignore_ascii_case("https://"));
    if is_http {
        return trimmed.to_string();
    }
    let relative = if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    };
    if let Ok(base) = std::env::var("PUBLIC_BASE_URL") {
        let base_trimmed = base.trim().trim_end_matches('/');
        if !base_trimmed.is_empty() {
            return format!("{base_trimmed}{relative}");
        }
    }
    relative
}

pub fn extract_bill_transaction_id(inner: &Value) -> Option<String> {
    for key in ["transactionId", "esewaTransactionId"] {
        if let Some(s) = inner
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

pub fn parse_lodbod_payment_gateway(raw: Option<&str>) -> Result<&'static str, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok("esewa");
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "connectips" => Ok("connectips"),
        "esewa" => Ok("esewa"),
        "nepalpay" => Ok("nepalpay"),
        _ => Err(format!(
            "Invalid paymentMethod '{trimmed}'. Allowed values are: connectips, esewa, nepalpay"
        )),
    }
}

pub fn resolve_lodbod_payment_method(raw: Option<&str>) -> String {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| "eSewa".to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SubmitVehiclePaymentRequest {
    #[serde(rename = "lodbodPaymentReferenceId")]
    pub lodbod_payment_reference_id: String,
    #[serde(
        rename = "transactionId",
        alias = "esewaTransactionId",
        alias = "paymentTransactionId",
        alias = "gatewayTransactionId",
        alias = "connectIpsTransactionId",
        default,
        deserialize_with = "deserialize_string_or_null_default"
    )]
    pub transaction_id: String,
    #[serde(rename = "paymentVerifiedBy")]
    pub payment_verified_by: String,
    #[serde(rename = "paymentVerifiedAt")]
    pub payment_verified_at: String,
    #[serde(rename = "vehicleId")]
    pub vehicle_id: String,
    #[serde(rename = "vehicleNumber")]
    pub vehicle_number: String,
    #[serde(rename = "paidAmount")]
    pub paid_amount: String,
    pub currency: String,
    #[serde(rename = "selectedFees")]
    pub selected_fees: Vec<SelectedFee>,
    #[serde(
        rename = "sanghBranch",
        alias = "SanghBranch",
        alias = "sthaniyaBranch",
        alias = "SthaniyaBranch",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub sangh_branch: Option<String>,
    #[serde(
        rename = "paymentMethod",
        alias = "payment_method",
        alias = "paymentMode",
        alias = "payment_mode",
        alias = "paymentGateway",
        alias = "payment_gateway",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_trimmed_string"
    )]
    pub payment_method: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VehiclePaymentResult {
    #[serde(rename = "lodbodPaymentReferenceId")]
    pub lodbod_payment_reference_id: String,
    #[serde(rename = "transactionId", alias = "esewaTransactionId")]
    pub transaction_id: String,
    #[serde(rename = "vehicleId")]
    pub vehicle_id: String,
    pub status: String,
    #[serde(rename = "billingId", skip_serializing_if = "Option::is_none")]
    pub billing_id: Option<String>,
    #[serde(rename = "receiptNumber", skip_serializing_if = "Option::is_none")]
    pub receipt_number: Option<String>,
    #[serde(rename = "receiptStatus", skip_serializing_if = "Option::is_none")]
    pub receipt_status: Option<String>,
    #[serde(rename = "receiptUrl", default, skip_serializing_if = "Option::is_none")]
    pub receipt_url: Option<String>,
    #[serde(rename = "processedAt", skip_serializing_if = "Option::is_none")]
    pub processed_at: Option<String>,
    #[serde(rename = "reasonCode", skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<String>,
    #[serde(rename = "message", skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub duplicate: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentStatusVehicleItem {
    #[serde(rename = "vehicleId")]
    pub vehicle_id: String,
    pub status: String,
    #[serde(rename = "billingId")]
    pub billing_id: Option<String>,
    #[serde(rename = "receiptNumber")]
    pub receipt_number: Option<String>,
    #[serde(rename = "receiptStatus")]
    pub receipt_status: Option<String>,
    #[serde(rename = "receiptUrl", default, skip_serializing_if = "Option::is_none")]
    pub receipt_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentStatusResponseData {
    #[serde(rename = "lodbodPaymentReferenceId")]
    pub lodbod_payment_reference_id: String,
    #[serde(rename = "transactionId", alias = "esewaTransactionId")]
    pub transaction_id: String,
    #[serde(rename = "overallStatus")]
    pub overall_status: String,
    pub vehicles: Vec<PaymentStatusVehicleItem>,
}


// Common API Envelopes

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse<T> {
    pub success: bool,
    pub data: T,
    #[serde(rename = "requestId")]
    pub request_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorDetails {
    pub code: String,
    pub message: String,
    pub details: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorResponse {
    pub success: bool,
    pub error: ApiErrorDetails,
    #[serde(rename = "requestId")]
    pub request_id: String,
}


pub fn normalize_vehicle_number(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars().filter(|c| c.is_alphanumeric()) {
        for upper in c.to_uppercase() {
            out.push(upper);
        }
    }
    out
}

/// Zero-allocation comparison between a raw vehicle number string and an
/// already-normalized (alphanumeric uppercase) target string.
#[inline]
pub fn eq_normalized_vehicle_number(raw: &str, normalized_upper: &str) -> bool {
    raw.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_uppercase())
        .eq(normalized_upper.chars())
}

/// Returns `true` if a vehicle's JSON inner content matches the given `VehicleId`.
pub fn vehicle_inner_matches_id(
    inner: &Value,
    q_id: &str,
    q_id_i64: Option<i64>,
    q_id_u64: Option<u64>,
) -> bool {
    if q_id.is_empty() {
        return false;
    }

    for id_key in ["VehicleId", "vehicleId"] {
        if let Some(vid) = inner.get(id_key) {
            if vid.as_str().map(str::trim) == Some(q_id)
                || (q_id_i64.is_some() && vid.as_i64() == q_id_i64)
                || (q_id_u64.is_some() && vid.as_u64() == q_id_u64)
            {
                return true;
            }
        }
    }

    false
}

/// Returns `true` if a vehicle's JSON inner content matches the given normalized `VehicleNumber`.
pub fn vehicle_inner_matches_number(
    inner: &Value,
    q_norm: &str,
    check_normalized_field: bool,
) -> bool {
    if q_norm.is_empty() {
        return false;
    }

    let q_canon = narayani_plate::canonical_normalized_key(q_norm);
    for num_key in ["VehicleNumber", "vehicleNumber"] {
        if let Some(vnum) = inner.get(num_key).and_then(Value::as_str) {
            if eq_normalized_vehicle_number(vnum, q_norm)
                || (q_canon.is_some()
                    && narayani_plate::canonical_normalized_key(vnum) == q_canon)
            {
                return true;
            }
        }
    }

    if check_normalized_field {
        for norm_key in ["NormalizedVehicleNumber", "normalizedVehicleNumber"] {
            if let Some(vnorm) = inner.get(norm_key).and_then(Value::as_str) {
                if eq_normalized_vehicle_number(vnorm, q_norm)
                    || (q_canon.is_some()
                        && narayani_plate::canonical_normalized_key(vnorm) == q_canon)
                {
                    return true;
                }
            }
        }
    }

    false
}

/// Returns `true` if a vehicle's JSON inner content matches the given `VehicleId` or normalized `VehicleNumber`.
pub fn vehicle_inner_matches(
    inner: &Value,
    q_id: &str,
    q_id_i64: Option<i64>,
    q_id_u64: Option<u64>,
    q_norm: &str,
    check_normalized_field: bool,
) -> bool {
    vehicle_inner_matches_id(inner, q_id, q_id_i64, q_id_u64)
        || vehicle_inner_matches_number(inner, q_norm, check_normalized_field)
}

pub fn extract_vehicle_id_and_number(inner: &Value) -> (Option<String>, Option<String>) {
    let vid = ["VehicleId", "vehicleId"].into_iter().find_map(|k| {
        inner.get(k).and_then(|v| {
            let s = extract_value_str_or_int(v);
            if s.is_empty() {
                None
            } else {
                Some(s)
            }
        })
    });
    let vnum = ["VehicleNumber", "vehicleNumber"].into_iter().find_map(|k| {
        inner
            .get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
    });
    (vid, vnum)
}

/// Zero-allocation vehicle lookup across an iterator of `DatabaseResource`.
pub fn find_matching_vehicle<'a, I>(
    vehicles: I,
    q_id: &str,
    q_norm: &str,
    check_normalized_field: bool,
) -> Option<&'a DatabaseResource>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let has_id = !q_id.is_empty();
    let q_id_i64 = if has_id { q_id.parse::<i64>().ok() } else { None };
    let q_id_u64 = if has_id { q_id.parse::<u64>().ok() } else { None };

    vehicles.into_iter().find(|res| {
        res.inner_content.as_ref().is_some_and(|inner| {
            vehicle_inner_matches(inner, q_id, q_id_i64, q_id_u64, q_norm, check_normalized_field)
        })
    })
}

/// Checks whether a vehicle's JSON inner content indicates it is blacklisted.
pub fn is_vehicle_blacklisted(inner: &Value) -> bool {
    if let Some(op_meta) = inner.get("operationalMetadata") {
        if op_meta.get("isBlacklisted").and_then(Value::as_bool) == Some(true) {
            return true;
        }
    }
    if let Some(meta) = inner.get("metadata") {
        if meta.get("isBlacklisted").and_then(Value::as_bool) == Some(true) {
            return true;
        }
        if meta
            .get("tags")
            .and_then(Value::as_array)
            .is_some_and(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .any(|t| t.trim().eq_ignore_ascii_case("blacklisted"))
            })
        {
            return true;
        }
    }

    if inner.get("isBlacklisted").and_then(Value::as_bool) == Some(true) {
        return true;
    }

    inner
        .get("Registration")
        .and_then(|r| r.get("Status"))
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("BLACKLISTED"))
}

/// Moves the matching vehicle record out of a mutable TQMS `search_vehicles` response without cloning.
/// When both `q_id` and `q_norm` are provided, prefers an exact match on both fields before falling back
/// to a partial match so the caller can surface a vehicle mismatch error.
pub fn take_matching_tqms_vehicle(
    tqms_response: &mut Value,
    q_id: &str,
    q_norm: &str,
) -> Option<Value> {
    let items = tqms_response
        .get_mut("Data")?
        .get_mut("Data")?
        .as_array_mut()?;
    let has_id = !q_id.is_empty();
    let has_norm = !q_norm.is_empty();
    let q_id_i64 = if has_id { q_id.parse::<i64>().ok() } else { None };
    let q_id_u64 = if has_id { q_id.parse::<u64>().ok() } else { None };

    if has_id && has_norm {
        if let Some(exact) = items.iter_mut().find(|item| {
            vehicle_inner_matches_id(item, q_id, q_id_i64, q_id_u64)
                && vehicle_inner_matches_number(item, q_norm, true)
        }) {
            return Some(Value::take(exact));
        }
    }

    items
        .iter_mut()
        .find(|item| vehicle_inner_matches(item, q_id, q_id_i64, q_id_u64, q_norm, true))
        .map(Value::take)
}

/// Extracts the matching vehicle record from a TQMS `search_vehicles` JSON response.
#[allow(dead_code)]
pub fn find_matching_tqms_vehicle(tqms_response: &Value, q_id: &str, q_norm: &str) -> Option<Value> {
    let items = tqms_response.get("Data")?.get("Data")?.as_array()?;
    let has_id = !q_id.is_empty();
    let has_norm = !q_norm.is_empty();
    let q_id_i64 = if has_id { q_id.parse::<i64>().ok() } else { None };
    let q_id_u64 = if has_id { q_id.parse::<u64>().ok() } else { None };

    if has_id && has_norm {
        if let Some(exact) = items.iter().find(|item| {
            vehicle_inner_matches_id(item, q_id, q_id_i64, q_id_u64)
                && vehicle_inner_matches_number(item, q_norm, true)
        }) {
            return Some(exact.clone());
        }
    }

    items
        .iter()
        .find(|item| vehicle_inner_matches(item, q_id, q_id_i64, q_id_u64, q_norm, true))
        .cloned()
}

pub fn resolve_owners_from_inner(inner: &Value) -> Option<OwnersResolution> {
    let owners_array = inner.get("Owners").and_then(Value::as_array)?;
    if owners_array.is_empty() {
        return None;
    }

    fn extract_raw(o: &Value) -> Option<(&str, &str)> {
        let name = o.get("Name").and_then(Value::as_str)?;
        let phone = o.get("Phone").and_then(Value::as_str).unwrap_or_default();
        Some((name, phone))
    }

    if owners_array.len() == 1 {
        let (name, phone) = extract_raw(&owners_array[0])?;
        let owner = OwnerInfo {
            name: name.to_string(),
            phone: phone.to_string(),
            is_main_owner: true,
            is_paper_owner: true,
        };
        return Some(OwnersResolution {
            main_owner: Some(owner.clone()),
            paper_owner: Some(owner),
            same_person: true,
        });
    }

    let (name1, phone1) = extract_raw(&owners_array[0])?;
    let (name2, phone2) = extract_raw(&owners_array[1])?;

    let same_person =
        name1.trim().eq_ignore_ascii_case(name2.trim()) && (!phone1.is_empty() && phone1 == phone2);

    if same_person {
        let resolved = OwnerInfo {
            name: name1.to_string(),
            phone: phone1.to_string(),
            is_main_owner: true,
            is_paper_owner: true,
        };
        Some(OwnersResolution {
            main_owner: Some(resolved.clone()),
            paper_owner: Some(resolved),
            same_person: true,
        })
    } else {
        let main = OwnerInfo {
            name: name1.to_string(),
            phone: phone1.to_string(),
            is_main_owner: true,
            is_paper_owner: false,
        };
        let paper = OwnerInfo {
            name: name2.to_string(),
            phone: phone2.to_string(),
            is_main_owner: false,
            is_paper_owner: true,
        };
        Some(OwnersResolution {
            main_owner: Some(main),
            paper_owner: Some(paper),
            same_person: false,
        })
    }
}


pub fn parse_fiscal_year(fy_str: &str) -> (i32, i32) {
    let mut parts = fy_str.split('/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(p1), Some(p2), None) => {
            if let Ok(y1) = p1.trim().parse::<i32>() {
                if let Ok(y2) = p2.trim().parse::<i32>() {
                    if y2 < 100 {
                        let y1_mod = y1 % 100;
                        let century = if y2 < y1_mod {
                            ((y1 / 100) + 1) * 100
                        } else {
                            (y1 / 100) * 100
                        };
                        return (y1, century + y2);
                    } else {
                        return (y1, y2);
                    }
                }
                return (y1, y1 + 1);
            }
        }
        (Some(p1), None, None) => {
            if let Ok(y1) = p1.trim().parse::<i32>() {
                return (y1, y1 + 1);
            }
        }
        _ => {}
    }
    (2083, 2084)
}

pub fn generate_month_periods_for_years(
    bs_start_year: i32,
    bs_end_year: i32,
) -> Vec<(String, String, String)> {
    let ad_start_year = bs_start_year - 57;
    let ad_end_year = bs_end_year - 57;

    let month_defs = [
        (bs_start_year, 4, "Shrawan", ad_start_year, 8, 15),
        (bs_start_year, 5, "Bhadra", ad_start_year, 9, 15),
        (bs_start_year, 6, "Ashwin", ad_start_year, 9, 30),
        (bs_start_year, 7, "Kartik", ad_start_year, 10, 31),
        (bs_start_year, 8, "Mangsir", ad_start_year, 11, 30),
        (bs_start_year, 9, "Poush", ad_start_year, 12, 31),
        (bs_start_year, 10, "Magh", ad_end_year, 1, 31),
        (bs_start_year, 11, "Falgun", ad_end_year, 2, DateParams::days_in_month(ad_end_year, 2)),
        (bs_start_year, 12, "Chaitra", ad_end_year, 3, 31),
        (bs_end_year, 1, "Baisakh", ad_end_year, 4, 30),
        (bs_end_year, 2, "Jestha", ad_end_year, 5, 31),
        (bs_end_year, 3, "Asar", ad_end_year, 6, 30),
    ];

    let mut periods = Vec::with_capacity(12);
    for (bs_yr, bs_m, m_name, ad_yr, ad_m, ad_d) in month_defs {
        let period_id = format!("{:04}-{:02}", bs_yr, bs_m);
        let period_label = format!("{} {}", bs_yr, m_name);

        let ad_params = DateParams {
            year: ad_yr,
            month: ad_m,
            day: ad_d,
        };
        let ad_date: Date = ad_params.into();
        let due_date = ad_date.date.to_date_string();

        periods.push((period_id, period_label, due_date));
    }

    periods
}

pub fn generate_month_periods(fiscal_year: &str) -> Vec<(String, String, String)> {
    let (bs_start_year, bs_end_year) = parse_fiscal_year(fiscal_year);
    generate_month_periods_for_years(bs_start_year, bs_end_year)
}

fn parse_history_explicit_period_tokens(raw: &str) -> (BTreeSet<BsMonth>, Vec<(i32, i32)>) {
    let mut months = BTreeSet::new();
    let mut fiscal_years = Vec::new();
    let ascii = narayani_core::normalize_ascii_digits(raw.trim());
    let trimmed = ascii.trim();
    if trimmed.is_empty() {
        return (months, fiscal_years);
    }

    for part in trimmed.split(',') {
        let tok = part.trim();
        if tok.is_empty() {
            continue;
        }
        if let Some((start_s, end_s)) = tok.split_once("..") {
            if let (Some(sm), Some(em)) = (
                parse_bs_month_period_id(start_s),
                parse_bs_month_period_id(end_s),
            ) {
                if em >= sm && (em.index() - sm.index()) <= 240 {
                    for idx in sm.index()..=em.index() {
                        months.insert(BsMonth::from_index(idx));
                    }
                }
                continue;
            }
        }
        if let Some(m) = parse_bs_month_period_id(tok) {
            months.insert(m);
        } else if narayani_date::parse_fiscal_year_start(tok).is_some() {
            fiscal_years.push(parse_fiscal_year(&format_expanded_fiscal_year(tok)));
        }
    }

    (months, fiscal_years)
}

fn history_item_is_monthly_sadahitkosh(h: &PaymentHistoryItem) -> bool {
    let fee_norm = normalize_rule_id(&h.fee_id);
    if is_unrelated_non_lodbod_fee_title(&h.fee_title) {
        return false;
    }
    if h.fee_id.eq_ignore_ascii_case("FEE-01") || fee_norm == "1" {
        return true;
    }
    is_monthly_sadahitkosh_title(&h.fee_title)
}

fn history_item_is_yearly_membership(h: &PaymentHistoryItem) -> bool {
    let fee_norm = normalize_rule_id(&h.fee_id);
    if is_unrelated_non_lodbod_fee_title(&h.fee_title)
        || is_monthly_sadahitkosh_title(&h.fee_title)
    {
        return false;
    }
    h.fee_id.eq_ignore_ascii_case("FEE-02")
        || fee_norm == "2"
        || is_yearly_membership_title(&h.fee_title)
}

pub fn generate_applicable_fees(
    vehicle_details: Option<Value>,
    fiscal_year: Option<String>,
    paid_history: &[PaymentHistoryItem],
) -> Vec<FeeItem> {
    let current_fiscal_year = fiscal_year.unwrap_or_else(|| "2083/2084".to_string());
    let (bs_start_year, bs_end_year) = parse_fiscal_year(&current_fiscal_year);
    let ad_start_year = bs_start_year - 57;

    let month_periods = generate_month_periods_for_years(bs_start_year, bs_end_year);

    let mut paid_monthly_set: BTreeSet<BsMonth> = BTreeSet::new();
    for h in paid_history {
        if !history_item_is_monthly_sadahitkosh(h) {
            continue;
        }
        let (months, _fys) = parse_history_explicit_period_tokens(&h.billing_period);
        paid_monthly_set.extend(months);
    }

    let mut sadahitkosh_periods = Vec::with_capacity(month_periods.len());
    for (pid, plabel, due) in month_periods {
        let is_paid = parse_bs_month_period_id(&pid)
            .is_some_and(|m| paid_monthly_set.contains(&m));

        if !is_paid {
            sadahitkosh_periods.push(PeriodItem {
                period_id: pid,
                period_label: plabel,
                status: "UNPAID".to_string(),
                due_date: Some(due),
                payable: true,
                receipt_number: None,
                payment_date: None,
                payment_method: None,
            });
        }
    }

    let fee1 = FeeItem {
        fee_id: "FEE-01".to_string(),
        fee_title: "Sadahitkosh Sulka".to_string(),
        amount: "2000.00".to_string(),
        currency: "NPR".to_string(),
        fiscal_year: current_fiscal_year.clone(),
        fiscal_year_eligibility: "CURRENT_YEAR_ONLY".to_string(),
        billing_period_type: "MONTH".to_string(),
        vehicle_details: vehicle_details.clone(),
        periods: sadahitkosh_periods,
    };

    let membership_paid = paid_history.iter().any(|h| {
        history_item_is_yearly_membership(h)
            && (h.fiscal_year.trim() == current_fiscal_year.trim()
                || parse_fiscal_year(&h.fiscal_year) == (bs_start_year, bs_end_year))
    });

    let fee2_due = format!("{}-10-31", ad_start_year);
    let fee2_label = format!("FY {}", current_fiscal_year);

    let fee2_periods = if membership_paid {
        Vec::new()
    } else {
        vec![PeriodItem {
            period_id: current_fiscal_year.clone(),
            period_label: fee2_label,
            status: "UNPAID".to_string(),
            due_date: Some(fee2_due),
            payable: true,
            receipt_number: None,
            payment_date: None,
            payment_method: None,
        }]
    };

    let fee2 = FeeItem {
        fee_id: "FEE-02".to_string(),
        fee_title: "सदस्यता नविकरण शूल्क".to_string(),
        amount: "500.00".to_string(),
        currency: "NPR".to_string(),
        fiscal_year: current_fiscal_year,
        fiscal_year_eligibility: "CURRENT_YEAR_ONLY".to_string(),
        billing_period_type: "YEAR".to_string(),
        vehicle_details,
        periods: fee2_periods,
    };

    vec![fee1, fee2]
}

#[derive(Debug, Clone)]
struct PaidItemRecord {
    rule_id_norm: String,
    fee_head_id_norm: String,
    title_norm: String,
    raw_title: String,
    is_legacy_monthly: bool,
    is_legacy_yearly: bool,
    coverage: BillDurationCoverage,
    bill_fy_pair: Option<(i32, i32)>,
}

#[derive(Debug, Clone, Default)]
struct VehicleFeeMatchContext {
    norm_vehicle_type: Option<String>,
    category_ids: HashSet<String>,
    vehicle_type_ids: HashSet<String>,
    category_names_norm: HashSet<String>,
    primary_category_name: Option<String>,
}

#[derive(Debug, Clone)]
struct FeeHeadEntry {
    name: String,
    display_order: Option<i64>,
}

#[derive(Debug, Clone)]
struct ResolvedApplicableRule {
    sort_order: (i64, i32),
    fee_id: String,
    fee_title: String,
    amount: f64,
    billing_period_type: String,
    fiscal_year_pair: Option<(i32, i32)>,
    rule_id_norms: HashSet<String>,
    fee_head_id_norms: HashSet<String>,
    title_norm: String,
    is_sadahitkosh_monthly: bool,
    is_membership_yearly: bool,
}

fn parse_fiscal_year_opt(fy_str: &str) -> Option<(i32, i32)> {
    let ascii = narayani_core::normalize_ascii_digits(fy_str.trim());
    let mut parts = ascii.split(['/', '-']);
    match (parts.next(), parts.next(), parts.next()) {
        (Some(p1), Some(p2), None) => {
            let y1 = p1.trim().parse::<i32>().ok()?;
            if let Ok(y2) = p2.trim().parse::<i32>() {
                if y2 < 100 {
                    let y1_mod = y1 % 100;
                    let century = if y2 < y1_mod {
                        ((y1 / 100) + 1) * 100
                    } else {
                        (y1 / 100) * 100
                    };
                    return Some((y1, century + y2));
                }
                return Some((y1, y2));
            }
            Some((y1, y1 + 1))
        }
        (Some(p1), None, None) => {
            let y1 = p1.trim().parse::<i32>().ok()?;
            Some((y1, y1 + 1))
        }
        _ => None,
    }
}

fn extract_resource_branches(res: &DatabaseResource, inner: &Value) -> Vec<String> {
    let mut branches = Vec::new();
    if let Some(sb) = res.sangh_branch.as_deref() {
        for part in sb.split(',') {
            push_unique_branch(&mut branches, part);
        }
    }
    for key in ["sthaniyaBranch", "SanghBranch", "sanghBranch", "sanghBranches"] {
        collect_branch_values(inner.get(key), &mut branches);
    }
    branches
}

fn resource_is_inactive(inner: &Value) -> bool {
    inner.get("status").and_then(Value::as_str).is_some_and(|status| {
        let st = status.trim();
        st.eq_ignore_ascii_case("INACTIVE")
            || st.eq_ignore_ascii_case("DELETED")
            || st.eq_ignore_ascii_case("DISABLED")
            || st.eq_ignore_ascii_case("ARCHIVED")
    })
}

fn push_norm_id_if_present(val: Option<&Value>, out: &mut HashSet<String>) {
    let Some(v) = val else {
        return;
    };
    let s = extract_value_str_or_int(v);
    if !s.is_empty() {
        let norm = normalize_rule_id(&s);
        if !norm.is_empty() {
            out.insert(norm);
        }
    }
}

fn push_norm_key_if_present(raw: Option<&str>, out: &mut HashSet<String>) {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let norm = narayani_core::normalize_key(s);
    if !norm.is_empty() {
        out.insert(norm);
    }
}

fn collect_vehicle_type_tokens_from_value(val: Option<&Value>, out: &mut HashSet<String>) {
    let Some(v) = val else {
        return;
    };
    match v {
        Value::String(s) => push_norm_key_if_present(Some(s), out),
        Value::Object(map) => {
            for key in ["name", "title", "vehicleType", "vehicle_type", "category_name", "category"]
            {
                push_norm_key_if_present(map.get(key).and_then(Value::as_str), out);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_vehicle_type_tokens_from_value(Some(item), out);
            }
        }
        _ => {}
    }
}

impl VehicleFeeMatchContext {
    fn from_vehicle(
        vehicle_inner: Option<&Value>,
        vehicle_details: Option<&Value>,
        vehicle_categories: &[&DatabaseResource],
        rule_branch: Option<&str>,
    ) -> Self {
        let mut ctx = Self::default();

        let raw_vt = vehicle_inner
            .and_then(|v| {
                ["VehicleType", "vehicleType", "vehicle_type"]
                    .iter()
                    .find_map(|k| v.get(*k).and_then(Value::as_str).map(str::trim))
                    .filter(|s| !s.is_empty())
                    .map(String::from)
            })
            .or_else(|| {
                vehicle_details.and_then(|vd| {
                    ["vehicleType", "vehicleCategory"]
                        .iter()
                        .find_map(|k| vd.get(*k).and_then(Value::as_str).map(str::trim))
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                })
            });

        if let Some(ref vt) = raw_vt {
            let norm = narayani_core::normalize_key(vt);
            if !norm.is_empty() {
                ctx.norm_vehicle_type = Some(norm);
            }
        }

        if let Some(vi) = vehicle_inner {
            for key in ["vehicleCategoryId", "VehicleCategoryId", "vehicle_category_id"] {
                push_norm_id_if_present(vi.get(key), &mut ctx.category_ids);
            }
            for key in ["VehicleTypeId", "vehicleTypeId", "vehicle_type_id"] {
                push_norm_id_if_present(vi.get(key), &mut ctx.vehicle_type_ids);
            }
            for key in ["vehicleCategory", "vehicleCategoryName", "billingCategory"] {
                push_norm_key_if_present(vi.get(key).and_then(Value::as_str), &mut ctx.category_names_norm);
            }
        }
        if let Some(vd) = vehicle_details {
            for key in ["vehicleCategoryId", "VehicleCategoryId", "vehicle_category_id"] {
                push_norm_id_if_present(vd.get(key), &mut ctx.category_ids);
            }
            for key in ["vehicleCategory", "vehicleCategoryName"] {
                push_norm_key_if_present(vd.get(key).and_then(Value::as_str), &mut ctx.category_names_norm);
            }
        }

        let rule_branch_trimmed = rule_branch.map(str::trim).filter(|s| !s.is_empty());
        let mut sorted_cats: Vec<&DatabaseResource> = vehicle_categories.to_vec();
        sorted_cats.sort_by_key(|r| r.id.unwrap_or(i32::MAX));

        for cat_res in sorted_cats {
            let Some(inner) = cat_res.inner_content.as_ref() else {
                continue;
            };
            if resource_is_inactive(inner) {
                continue;
            }
            if let Some(rb) = rule_branch_trimmed {
                let branches = extract_resource_branches(cat_res, inner);
                if !branches.is_empty() && !branches.iter().any(|b| branch_matches(b, rb)) {
                    continue;
                }
            }

            let cat_name = [
                "category_name",
                "category",
                "name",
                "categoryName",
                "title",
            ]
            .iter()
            .find_map(|k| {
                inner
                    .get(*k)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
            });
            let code = inner
                .get("code")
                .or_else(|| inner.get("Code"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from);

            let mut row_ids = HashSet::new();
            if let Some(id) = cat_res.id {
                let norm = normalize_rule_id(&id.to_string());
                if !norm.is_empty() {
                    row_ids.insert(norm);
                }
            }
            for key in ["id", "categoryId", "vehicleCategoryId"] {
                push_norm_id_if_present(inner.get(key), &mut row_ids);
            }

            let mut row_tokens = HashSet::new();
            push_norm_key_if_present(cat_name.as_deref(), &mut row_tokens);
            push_norm_key_if_present(code.as_deref(), &mut row_tokens);
            for key in [
                "vehicleType",
                "vehicle_type",
                "vehicleTypes",
                "vehicle_types",
                "applicableVehicleTypes",
            ] {
                collect_vehicle_type_tokens_from_value(inner.get(key), &mut row_tokens);
            }

            let matched_by_id = row_ids.iter().any(|id| ctx.category_ids.contains(id));
            let matched_by_vtype = ctx
                .norm_vehicle_type
                .as_ref()
                .is_some_and(|vt| row_tokens.contains(vt));
            let matched_by_cat_name = cat_name
                .as_deref()
                .map(narayani_core::normalize_key)
                .filter(|k| !k.is_empty())
                .is_some_and(|k| ctx.category_names_norm.contains(&k))
                || code
                    .as_deref()
                    .map(narayani_core::normalize_key)
                    .filter(|k| !k.is_empty())
                    .is_some_and(|k| ctx.category_names_norm.contains(&k));

            if matched_by_id || matched_by_vtype || matched_by_cat_name {
                ctx.category_ids.extend(row_ids);
                push_norm_key_if_present(cat_name.as_deref(), &mut ctx.category_names_norm);
                push_norm_key_if_present(code.as_deref(), &mut ctx.category_names_norm);
                if ctx.primary_category_name.is_none() {
                    ctx.primary_category_name = cat_name.clone().or(code);
                }
            }
        }

        ctx
    }
}

fn parse_display_order(inner: &Value) -> Option<i64> {
    inner.get("displayOrder").and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
    })
}

fn build_fee_head_lookup(
    billing_rules: &[&DatabaseResource],
    rule_branch: Option<&str>,
) -> HashMap<String, FeeHeadEntry> {
    let mut map: HashMap<String, (u8, FeeHeadEntry)> = HashMap::new();
    let rb_trimmed = rule_branch.map(str::trim).filter(|s| !s.is_empty());

    let mut sorted: Vec<&DatabaseResource> = billing_rules.to_vec();
    sorted.sort_by_key(|r| r.id.unwrap_or(i32::MAX));

    for res in sorted {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        let is_fee_head = inner
            .get("resourceType")
            .and_then(Value::as_str)
            .is_some_and(|rt| rt.trim().eq_ignore_ascii_case("FEE_HEAD"));
        if !is_fee_head || resource_is_inactive(inner) {
            continue;
        }
        let branches = extract_resource_branches(res, inner);
        let branch_rank: u8 = match rb_trimmed {
            Some(rb) => {
                if branches.iter().any(|b| branch_matches(b, rb)) {
                    0
                } else if branches.is_empty() {
                    1
                } else {
                    continue;
                }
            }
            None => 0,
        };
        let Some(name) = ["name", "title", "feeHead", "feeTitle"]
            .iter()
            .find_map(|k| {
                inner
                    .get(*k)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
            })
        else {
            continue;
        };
        let entry = FeeHeadEntry {
            name,
            display_order: parse_display_order(inner),
        };

        let mut ids = HashSet::new();
        if let Some(id) = res.id {
            let n = normalize_rule_id(&id.to_string());
            if !n.is_empty() {
                ids.insert(n);
            }
        }
        for key in ["id", "feeHeadId", "fee_head_id"] {
            push_norm_id_if_present(inner.get(key), &mut ids);
        }

        for id_key in ids {
            let replace = match map.get(&id_key) {
                None => true,
                Some((prev_rank, _)) => branch_rank < *prev_rank,
            };
            if replace {
                map.insert(id_key, (branch_rank, entry.clone()));
            }
        }
    }

    map.into_iter().map(|(k, (_, v))| (k, v)).collect()
}

fn resolve_rule_billing_period_type(inner: &Value, fee_title: &str) -> String {
    for key in ["billingPeriodType", "period", "periodType", "interval"] {
        if let Some(s) = inner.get(key).and_then(Value::as_str) {
            let up = s.trim().to_ascii_uppercase();
            if up == "MONTH" || up == "MONTHLY" {
                return "MONTH".to_string();
            }
            if up == "YEAR"
                || up == "YEARLY"
                || up == "ANNUAL"
                || up == "ANNUALLY"
                || up == "FISCAL_YEAR"
            {
                return "YEAR".to_string();
            }
            if up == "QUARTER" || up == "QUARTERLY" {
                return "QUARTER".to_string();
            }
            if up == "ONE_TIME"
                || up == "ONETIME"
                || up == "ONCE"
                || up == "SINGLE"
                || up == "SAME_DAY"
            {
                return "ONE_TIME".to_string();
            }
        }
    }
    if let Some(freq) = inner.get("frequency").and_then(Value::as_str) {
        let up = freq.trim().to_ascii_uppercase();
        if up == "ONE_TIME" || up == "ONETIME" || up == "ONCE" {
            return "ONE_TIME".to_string();
        }
        if up == "MONTH" || up == "MONTHLY" {
            return "MONTH".to_string();
        }
        if up == "YEAR" || up == "YEARLY" || up == "ANNUAL" {
            return "YEAR".to_string();
        }
        if up == "QUARTER" || up == "QUARTERLY" {
            return "QUARTER".to_string();
        }
    }
    if let Some(validity) = inner.get("validity").and_then(Value::as_str) {
        let up = validity.trim().to_ascii_uppercase();
        if up == "SAME_DAY" || up == "ONE_TIME" {
            return "ONE_TIME".to_string();
        }
        if up == "FISCAL_YEAR" {
            return if is_monthly_sadahitkosh_title(fee_title) {
                "MONTH".to_string()
            } else {
                "YEAR".to_string()
            };
        }
    }
    if is_monthly_sadahitkosh_title(fee_title) {
        "MONTH".to_string()
    } else if is_yearly_membership_title(fee_title) {
        "YEAR".to_string()
    } else {
        "ONE_TIME".to_string()
    }
}

fn collect_applicable_billing_rules(
    billing_rules: &[&DatabaseResource],
    rule_branch: Option<&str>,
    vehicle_ctx: &VehicleFeeMatchContext,
    selected_fy_pair: (i32, i32),
    fee_cfg: &LodbodFeeMatchConfig,
) -> Vec<ResolvedApplicableRule> {
    let rb_trimmed = rule_branch.map(str::trim).filter(|s| !s.is_empty());
    let fee_head_lookup = build_fee_head_lookup(billing_rules, rb_trimmed);

    let mut matched: Vec<ResolvedApplicableRule> = Vec::new();
    let mut seen_db_ids: HashSet<i32> = HashSet::new();

    for rule in billing_rules {
        let Some(inner) = rule.inner_content.as_ref() else {
            continue;
        };
        let is_billing_rule = inner
            .get("resourceType")
            .and_then(Value::as_str)
            .is_some_and(|rt| rt.trim().eq_ignore_ascii_case("BILLING_RULE"));
        if !is_billing_rule || resource_is_inactive(inner) {
            continue;
        }
        if let Some(rb) = rb_trimmed {
            let branches = extract_resource_branches(rule, inner);
            if !branches.is_empty() && !branches.iter().any(|b| branch_matches(b, rb)) {
                continue;
            }
        }
        if let Some(db_id) = rule.id {
            if !seen_db_ids.insert(db_id) {
                continue;
            }
        }

        let Some(amount) = inner.get("amount").and_then(|v| {
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
        }).filter(|a| a.is_finite() && *a >= 0.0) else {
            continue;
        };

        let mut fee_head_id_norms = HashSet::new();
        for key in ["feeHeadId", "fee_head_id"] {
            push_norm_id_if_present(inner.get(key), &mut fee_head_id_norms);
        }
        push_norm_id_if_present(
            inner.get("feeHead").and_then(|fh| fh.get("id")),
            &mut fee_head_id_norms,
        );

        let direct_title = inner
            .get("feeHead")
            .and_then(|fh| fh.get("name").or_else(|| fh.get("title")))
            .and_then(Value::as_str)
            .or_else(|| {
                ["feeTitle", "name", "title", "feeHeadName"]
                    .iter()
                    .find_map(|k| inner.get(*k).and_then(Value::as_str))
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let lookup_entry = fee_head_id_norms
            .iter()
            .find_map(|fh_id| fee_head_lookup.get(fh_id));

        let Some(fee_title) = direct_title.or_else(|| lookup_entry.map(|e| e.name.clone())) else {
            continue;
        };

        // Match rule scope / vehicle type / vehicle category
        let scope_upper = inner
            .get("scope")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty());

        let mut rule_cat_ids = HashSet::new();
        for key in ["vehicleCategoryId", "vehicle_category_id", "vehicleTypeId", "vehicle_type_id"] {
            push_norm_id_if_present(inner.get(key), &mut rule_cat_ids);
        }
        for key in ["vehicleCategoryIds", "vehicle_category_ids"] {
            if let Some(arr) = inner.get(key).and_then(Value::as_array) {
                for item in arr {
                    push_norm_id_if_present(Some(item), &mut rule_cat_ids);
                }
            }
        }
        if let Some(vc_obj) = inner.get("vehicleCategory") {
            if vc_obj.is_object() {
                push_norm_id_if_present(vc_obj.get("id"), &mut rule_cat_ids);
            }
        }

        let mut rule_cat_names_and_types = HashSet::new();
        if let Some(vc) = inner.get("vehicleCategory") {
            collect_vehicle_type_tokens_from_value(Some(vc), &mut rule_cat_names_and_types);
        }
        for key in [
            "vehicleCategoryName",
            "vehicle_category_name",
            "vehicleType",
            "vehicle_type",
            "vehicleTypes",
            "vehicle_types",
            "applicableVehicleTypes",
        ] {
            collect_vehicle_type_tokens_from_value(inner.get(key), &mut rule_cat_names_and_types);
        }

        let scope_is_common = scope_upper.as_deref().is_none_or(|s| {
            matches!(s, "COMMON" | "ALL" | "GLOBAL" | "DEFAULT" | "GENERAL")
        });

        let matches_vehicle = if scope_is_common
            && rule_cat_ids.is_empty()
            && rule_cat_names_and_types.is_empty()
        {
            true
        } else {
            let id_match = rule_cat_ids.iter().any(|id| {
                vehicle_ctx.category_ids.contains(id) || vehicle_ctx.vehicle_type_ids.contains(id)
            });
            let name_or_type_match = rule_cat_names_and_types.iter().any(|tok| {
                vehicle_ctx.category_names_norm.contains(tok)
                    || vehicle_ctx.norm_vehicle_type.as_ref().is_some_and(|vt| vt == tok)
            });
            id_match || name_or_type_match
        };

        if !matches_vehicle {
            continue;
        }

        let fiscal_year_pair = inner
            .get("fiscalYear")
            .or_else(|| inner.get("fiscalYearId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(parse_fiscal_year_opt);

        let raw_explicit_fee_id = inner
            .get("feeId")
            .map(extract_value_str_or_int)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                inner
                    .get("code")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| s.to_ascii_uppercase().starts_with("FEE-"))
                    .map(String::from)
            });

        let fee_id = raw_explicit_fee_id
            .map(|s| format_webhook_fee_id(&s))
            .or_else(|| rule.id.map(|id| format_webhook_fee_id(&id.to_string())))
            .or_else(|| {
                let s = inner.get("id").map(extract_value_str_or_int).unwrap_or_default();
                (!s.is_empty()).then(|| format_webhook_fee_id(&s))
            })
            .or_else(|| {
                fee_head_id_norms
                    .iter()
                    .next()
                    .map(|fh| format_webhook_fee_id(fh))
            })
            .unwrap_or_else(|| format!("FEE-{:02}", matched.len() + 1));

        let mut rule_id_norms = HashSet::new();
        if let Some(id) = rule.id {
            let n = normalize_rule_id(&id.to_string());
            if !n.is_empty() {
                rule_id_norms.insert(n);
            }
        }
        for key in ["id", "ruleId", "billingRuleId", "feeId"] {
            push_norm_id_if_present(inner.get(key), &mut rule_id_norms);
        }
        let fee_id_norm = normalize_rule_id(&fee_id);
        if !fee_id_norm.is_empty() {
            rule_id_norms.insert(fee_id_norm);
        }

        let billing_period_type = resolve_rule_billing_period_type(inner, &fee_title);
        let title_norm = narayani_core::normalize_key(&fee_title);
        let display_order = parse_display_order(inner)
            .or_else(|| lookup_entry.and_then(|e| e.display_order))
            .unwrap_or(i64::MAX);

        let is_sadahitkosh_monthly = billing_period_type == "MONTH"
            && (is_monthly_sadahitkosh_title(&fee_title)
                || rule_id_norms
                    .iter()
                    .any(|r| fee_cfg.monthly_rule_ids.contains(r))
                || fee_head_id_norms
                    .iter()
                    .any(|fh| fee_cfg.monthly_fee_head_ids.contains(fh)));

        let is_membership_yearly = billing_period_type == "YEAR"
            && (is_yearly_membership_title(&fee_title)
                || rule_id_norms
                    .iter()
                    .any(|r| fee_cfg.yearly_membership_rule_ids.contains(r))
                || fee_head_id_norms
                    .iter()
                    .any(|fh| fee_cfg.yearly_membership_fee_head_ids.contains(fh)));

        matched.push(ResolvedApplicableRule {
            sort_order: (display_order, rule.id.unwrap_or(i32::MAX)),
            fee_id,
            fee_title,
            amount,
            billing_period_type,
            fiscal_year_pair,
            rule_id_norms,
            fee_head_id_norms,
            title_norm,
            is_sadahitkosh_monthly,
            is_membership_yearly,
        });
    }

    if matched.is_empty() {
        return matched;
    }

    let mut fy_filtered: Vec<ResolvedApplicableRule> = matched
        .iter()
        .filter(|r| r.fiscal_year_pair.is_none() || r.fiscal_year_pair == Some(selected_fy_pair))
        .cloned()
        .collect();

    if fy_filtered.is_empty() {
        if let Some(latest_fy) = matched.iter().filter_map(|r| r.fiscal_year_pair).max() {
            fy_filtered = matched
                .into_iter()
                .filter(|r| r.fiscal_year_pair.is_none() || r.fiscal_year_pair == Some(latest_fy))
                .collect();
        }
    }

    fy_filtered.sort_by_key(|r| r.sort_order);
    fy_filtered
}

fn paid_record_matches_rule(
    rec: &PaidItemRecord,
    rule: &ResolvedApplicableRule,
    all_applicable_rules: &[ResolvedApplicableRule],
    setting_cfg: &LodbodFeeMatchConfig,
) -> bool {
    if !rec.raw_title.is_empty()
        && is_unrelated_non_lodbod_fee_title(&rec.raw_title)
        && (rule.is_sadahitkosh_monthly || rule.is_membership_yearly)
        && rec.title_norm != rule.title_norm
    {
        return false;
    }
    let matches_this_by_id = (!rec.rule_id_norm.is_empty()
        && rule.rule_id_norms.contains(&rec.rule_id_norm))
        || (!rec.fee_head_id_norm.is_empty()
            && rule.fee_head_id_norms.contains(&rec.fee_head_id_norm));
    if matches_this_by_id {
        return true;
    }
    if rec.rule_id_norm.is_empty()
        && rec.fee_head_id_norm.is_empty()
        && !rec.title_norm.is_empty()
        && rec.title_norm == rule.title_norm
    {
        return true;
    }

    // Do not fall back to generic Sadahitkosh/Membership matching if this paid item explicitly
    // identifies another applicable rule in the vehicle's schedule.
    let matches_another_rule_by_id = all_applicable_rules.iter().any(|other| {
        (!rec.rule_id_norm.is_empty() && other.rule_id_norms.contains(&rec.rule_id_norm))
            || (!rec.fee_head_id_norm.is_empty()
                && other.fee_head_id_norms.contains(&rec.fee_head_id_norm))
    });
    if matches_another_rule_by_id {
        return false;
    }

    if rule.is_sadahitkosh_monthly && rec.is_legacy_monthly {
        let is_unattributed = rec.rule_id_norm.is_empty() && rec.fee_head_id_norm.is_empty();
        let is_setting_monthly = (!rec.rule_id_norm.is_empty()
            && setting_cfg.monthly_rule_ids.contains(&rec.rule_id_norm))
            || (!rec.fee_head_id_norm.is_empty()
                && setting_cfg.monthly_fee_head_ids.contains(&rec.fee_head_id_norm));
        if is_unattributed
            || rec.rule_id_norm == "1"
            || is_monthly_sadahitkosh_title(&rec.raw_title)
            || is_setting_monthly
        {
            return true;
        }
    }
    if rule.is_membership_yearly && rec.is_legacy_yearly {
        let is_unattributed = rec.rule_id_norm.is_empty() && rec.fee_head_id_norm.is_empty();
        let is_setting_yearly = !rec.rule_id_norm.is_empty()
            && setting_cfg
                .yearly_membership_rule_ids
                .contains(&rec.rule_id_norm);
        if is_unattributed
            || rec.rule_id_norm == "2"
            || is_yearly_membership_title(&rec.raw_title)
            || is_setting_yearly
        {
            return true;
        }
    }
    false
}

fn build_periods_for_rule(
    rule: &ResolvedApplicableRule,
    all_applicable_rules: &[ResolvedApplicableRule],
    setting_cfg: &LodbodFeeMatchConfig,
    paid_records: &[PaidItemRecord],
    current_fiscal_year: &str,
    bs_start_year: i32,
    bs_end_year: i32,
    month_periods: &[(String, String, String)],
) -> Vec<PeriodItem> {
    let matching_records: Vec<&PaidItemRecord> = paid_records
        .iter()
        .filter(|rec| paid_record_matches_rule(rec, rule, all_applicable_rules, setting_cfg))
        .collect();

    match rule.billing_period_type.as_str() {
        "MONTH" => {
            let mut periods = Vec::with_capacity(month_periods.len());
            for (pid, plabel, due) in month_periods {
                let is_paid = parse_bs_month_period_id(pid).is_some_and(|m| {
                    matching_records
                        .iter()
                        .any(|rec| rec.coverage.covers_month(m))
                });
                if !is_paid {
                    periods.push(PeriodItem {
                        period_id: pid.clone(),
                        period_label: plabel.clone(),
                        status: "UNPAID".to_string(),
                        due_date: Some(due.clone()),
                        payable: true,
                        receipt_number: None,
                        payment_date: None,
                        payment_method: None,
                    });
                }
            }
            periods
        }
        "YEAR" => {
            let is_paid = matching_records.iter().any(|rec| {
                rec.coverage
                    .covers_fiscal_year((bs_start_year, bs_end_year), rec.bill_fy_pair)
            });
            if is_paid {
                Vec::new()
            } else {
                let ad_start_year = bs_start_year - 57;
                vec![PeriodItem {
                    period_id: current_fiscal_year.to_string(),
                    period_label: format!("FY {}", current_fiscal_year),
                    status: "UNPAID".to_string(),
                    due_date: Some(format!("{}-10-31", ad_start_year)),
                    payable: true,
                    receipt_number: None,
                    payment_date: None,
                    payment_method: None,
                }]
            }
        }
        "QUARTER" => {
            let quarter_defs: [(String, &str, usize, [BsMonth; 3]); 4] = [
                (
                    format!("{:04}-Q1", bs_start_year),
                    "Q1 (Shrawan-Ashwin)",
                    2,
                    [
                        BsMonth { year: bs_start_year, month: 4 },
                        BsMonth { year: bs_start_year, month: 5 },
                        BsMonth { year: bs_start_year, month: 6 },
                    ],
                ),
                (
                    format!("{:04}-Q2", bs_start_year),
                    "Q2 (Kartik-Poush)",
                    5,
                    [
                        BsMonth { year: bs_start_year, month: 7 },
                        BsMonth { year: bs_start_year, month: 8 },
                        BsMonth { year: bs_start_year, month: 9 },
                    ],
                ),
                (
                    format!("{:04}-Q3", bs_start_year),
                    "Q3 (Magh-Chaitra)",
                    8,
                    [
                        BsMonth { year: bs_start_year, month: 10 },
                        BsMonth { year: bs_start_year, month: 11 },
                        BsMonth { year: bs_start_year, month: 12 },
                    ],
                ),
                (
                    format!("{:04}-Q4", bs_end_year),
                    "Q4 (Baisakh-Asar)",
                    11,
                    [
                        BsMonth { year: bs_end_year, month: 1 },
                        BsMonth { year: bs_end_year, month: 2 },
                        BsMonth { year: bs_end_year, month: 3 },
                    ],
                ),
            ];
            let mut periods = Vec::with_capacity(4);
            for (qid, qlabel, end_idx, months) in quarter_defs {
                let fy_covered = matching_records.iter().any(|rec| {
                    rec.coverage
                        .covers_fiscal_year((bs_start_year, bs_end_year), rec.bill_fy_pair)
                });
                let months_covered = months.iter().all(|m| {
                    matching_records
                        .iter()
                        .any(|rec| rec.coverage.covers_month(*m))
                });
                if !fy_covered && !months_covered {
                    let due = month_periods.get(end_idx).map(|(_, _, d)| d.clone());
                    periods.push(PeriodItem {
                        period_id: qid,
                        period_label: qlabel.to_string(),
                        status: "UNPAID".to_string(),
                        due_date: due,
                        payable: true,
                        receipt_number: None,
                        payment_date: None,
                        payment_method: None,
                    });
                }
            }
            periods
        }
        _ => Vec::new(),
    }
}

pub fn build_payment_history_and_applicable_fees<'a, I>(
    vehicle_id: &str,
    vehicle_number: &str,
    target_branch: Option<&str>,
    history_vehicle_ids: &HashSet<String>,
    history_norm_plates: &HashSet<String>,
    bills: I,
    settings: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
    vehicle_details: Option<Value>,
    fiscal_year: Option<String>,
    include_fees: bool,
) -> (Vec<PaymentHistoryItem>, Vec<FeeItem>)
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    build_payment_history_and_applicable_fees_for_vehicle(
        vehicle_id,
        vehicle_number,
        target_branch,
        target_branch,
        history_vehicle_ids,
        history_norm_plates,
        bills,
        settings,
        billing_rules,
        &[],
        None,
        vehicle_details,
        fiscal_year,
        include_fees,
    )
}

pub fn build_payment_history_and_applicable_fees_for_vehicle<'a, I>(
    vehicle_id: &str,
    vehicle_number: &str,
    target_branch: Option<&str>,
    rule_branch: Option<&str>,
    history_vehicle_ids: &HashSet<String>,
    history_norm_plates: &HashSet<String>,
    bills: I,
    settings: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
    vehicle_categories: &[&DatabaseResource],
    vehicle_inner: Option<&Value>,
    vehicle_details: Option<Value>,
    fiscal_year: Option<String>,
    include_fees: bool,
) -> (Vec<PaymentHistoryItem>, Vec<FeeItem>)
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut history = Vec::new();
    let mut monthly_coverages: Vec<BillDurationCoverage> = Vec::new();
    let mut yearly_coverages: Vec<(BillDurationCoverage, Option<(i32, i32)>)> = Vec::new();
    let mut paid_records: Vec<PaidItemRecord> = Vec::new();

    let norm_req_num = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(vehicle_number));
    let target_branch_trimmed = target_branch.map(str::trim).filter(|s| !s.is_empty());

    let mut all_vids: HashSet<String> = history_vehicle_ids
        .iter()
        .map(|s| narayani_core::normalize_ascii_digits(s.trim()).to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let req_vid_lc = narayani_core::normalize_ascii_digits(vehicle_id.trim()).to_ascii_lowercase();
    if !req_vid_lc.is_empty() {
        all_vids.insert(req_vid_lc);
    }

    let mut all_plates: HashSet<String> = HashSet::new();
    for p in history_norm_plates {
        let ascii = narayani_core::normalize_ascii_digits(p.trim());
        let norm = normalize_vehicle_number(&ascii);
        if !norm.is_empty() {
            all_plates.insert(norm);
        }
        if let Some(canon) = extract_canonical_plate_from_raw(&ascii) {
            all_plates.insert(canon);
        }
    }
    if !norm_req_num.is_empty() {
        all_plates.insert(norm_req_num);
    }
    if let Some(canon) = extract_canonical_plate_from_raw(vehicle_number) {
        all_plates.insert(canon);
    }

    let fee_cfg = LodbodFeeMatchConfig::from_resources(settings, billing_rules, target_branch_trimmed);

    for bill in bills {
        let Some(inner) = bill.inner_content.as_ref() else {
            continue;
        };
        if narayani_core::is_bill_ignored(inner) {
            continue;
        }

        if let Some(req_branch) = target_branch_trimmed {
            let bill_branch = bill
                .sangh_branch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .or_else(|| extract_bill_sangh_branch(inner));
            if let Some(ref bb) = bill_branch {
                if !branch_matches(bb, req_branch) {
                    continue;
                }
            }
        }

        let (e_vid, e_vnorm) = extract_bill_vehicle_identity(inner);
        let e_vid_lc = narayani_core::normalize_ascii_digits(&e_vid).to_ascii_lowercase();
        let e_vnorm_ascii = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(&e_vnorm));
        let e_canon = extract_bill_vehicle_raw_number(inner)
            .and_then(|s| extract_canonical_plate_from_raw(&s))
            .or_else(|| extract_canonical_plate_from_raw(&e_vnorm_ascii));

        let matches = (!e_vid_lc.is_empty() && all_vids.contains(&e_vid_lc))
            || (!e_vnorm_ascii.is_empty() && all_plates.contains(&e_vnorm_ascii))
            || e_canon.as_ref().is_some_and(|c| all_plates.contains(c));
        if !matches {
            continue;
        }

        let billing_id = bill
            .id
            .map(|i| format!("BILL-{}", i))
            .unwrap_or_else(|| "BILL-0".to_string());
        let payment_method = inner
            .get("paymentMethod")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("CASH")
            .to_string();
        let payment_date = ["paymentDate", "billingDate", "paidAt", "paymentVerifiedAt"]
            .iter()
            .find_map(|k| {
                inner
                    .get(*k)
                    .and_then(Value::as_str)
                    .map(normalize_bill_date)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_else(|| "2026-10-28".to_string());
        let receipt_number = ["receiptNumber", "receiptNo", "billNumber"]
            .iter()
            .find_map(|k| {
                inner
                    .get(*k)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("REC-000000")
            .to_string();

        let (fiscal_year_display, bill_fy_pair) = resolve_history_fiscal_year(inner, settings);
        let lodbod_ref = inner
            .get("lodbodPaymentReferenceId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let bill_due_date = ["periodEnd", "expiryDate", "validUntil"]
            .iter()
            .find_map(|k| {
                inner
                    .get(*k)
                    .and_then(Value::as_str)
                    .map(normalize_bill_date)
                    .filter(|s| !s.is_empty())
            });
        let bill_receipt_url = inner
            .get("receiptUrl")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(resolve_public_asset_url);

        if let Some(items) = inner.get("items").and_then(Value::as_array) {
            if !items.is_empty() {
                let bill_has_specific_monthly =
                    fee_cfg.bill_has_specific_monthly_item(items, billing_rules);
                let item_expanded_fy =
                    if narayani_date::parse_fiscal_year_start(&fiscal_year_display).is_some() {
                        format_expanded_fiscal_year(&fiscal_year_display)
                    } else {
                        fiscal_year_display.clone()
                    };

                let mut bill_fee_ids: Vec<String> = Vec::new();
                let mut bill_fee_titles: Vec<String> = Vec::new();
                let mut bill_bs_months: BTreeSet<BsMonth> = BTreeSet::new();
                let mut bill_extra_periods: Vec<String> = Vec::new();
                let mut bill_line_items: Vec<LodbodPaymentLineItem> =
                    if items.len() > 1 { Vec::with_capacity(items.len()) } else { Vec::new() };
                let mut items_sum_cents: i64 = 0;
                let mut latest_month_end_ad: Option<NaiveDate> = None;

                for (idx, item) in items.iter().enumerate() {
                    let fee_title = item
                        .get("title")
                        .or_else(|| item.get("feeTitle"))
                        .and_then(Value::as_str)
                        .unwrap_or("Fee")
                        .to_string();
                    let amount_num = item
                        .get("amount")
                        .and_then(|v| {
                            v.as_f64()
                                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
                        })
                        .unwrap_or(0.0);
                    let amount_str = format!("{:.2}", amount_num);
                    items_sum_cents += (amount_num * 100.0).round() as i64;

                    let raw_rule_id = ["ruleId", "billingRuleId", "feeId"]
                        .iter()
                        .find_map(|k| {
                            item.get(*k)
                                .map(extract_value_str_or_int)
                                .filter(|s| !s.is_empty())
                        })
                        .unwrap_or_default();
                    let raw_fh_id = ["feeHeadId", "fee_head_id"]
                        .iter()
                        .find_map(|k| {
                            item.get(*k)
                                .map(extract_value_str_or_int)
                                .filter(|s| !s.is_empty())
                        })
                        .or_else(|| {
                            item.get("feeHead")
                                .and_then(|fh| fh.get("id"))
                                .map(extract_value_str_or_int)
                                .filter(|s| !s.is_empty())
                        })
                        .or_else(|| {
                            (!raw_rule_id.is_empty())
                                .then(|| resolve_rule_fee_head_id(&raw_rule_id, billing_rules))
                                .flatten()
                        })
                        .unwrap_or_default();

                    let fee_id = ["ruleId", "billingRuleId", "feeId", "feeHeadId", "fee_head_id"]
                        .iter()
                        .find_map(|k| {
                            item.get(*k)
                                .map(extract_value_str_or_int)
                                .filter(|s| !s.is_empty())
                        })
                        .map(|r| format_webhook_fee_id(&r))
                        .unwrap_or_else(|| format!("FEE-{:02}", idx + 1));

                    let coverage = compute_item_duration_coverage(inner, Some(item), settings);
                    let is_monthly = fee_cfg.item_matches_monthly_fee(
                        inner,
                        item,
                        billing_rules,
                        bill_has_specific_monthly,
                    );
                    let is_yearly =
                        fee_cfg.item_matches_yearly_membership(item, billing_rules);

                    if is_monthly {
                        monthly_coverages.push(coverage.clone());
                    }
                    if is_yearly {
                        yearly_coverages.push((coverage.clone(), bill_fy_pair));
                    }

                    paid_records.push(PaidItemRecord {
                        rule_id_norm: if raw_rule_id.is_empty() {
                            String::new()
                        } else {
                            normalize_rule_id(&raw_rule_id)
                        },
                        fee_head_id_norm: if raw_fh_id.is_empty() {
                            String::new()
                        } else {
                            normalize_rule_id(&raw_fh_id)
                        },
                        title_norm: narayani_core::normalize_key(&fee_title),
                        raw_title: fee_title.clone(),
                        is_legacy_monthly: is_monthly,
                        is_legacy_yearly: is_yearly,
                        coverage: coverage.clone(),
                        bill_fy_pair,
                    });

                    let item_explicit_pid = item
                        .get("periodId")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());

                    let item_period_display = if let Some(pid) = item_explicit_pid {
                        let (months, fys) = parse_history_explicit_period_tokens(pid);
                        if !months.is_empty() || !fys.is_empty() {
                            let mut parts: Vec<String> = Vec::new();
                            for m in &months {
                                bill_bs_months.insert(*m);
                                parts.push(m.format_period_id());
                            }
                            for (y1, y2) in &fys {
                                let fy_str = format!("{y1:04}/{y2:04}");
                                push_unique_ordered(&mut bill_extra_periods, &fy_str);
                                push_unique_ordered(&mut parts, &fy_str);
                            }
                            parts.join(", ")
                        } else {
                            let norm_pid = narayani_core::normalize_ascii_digits(pid);
                            push_unique_ordered(&mut bill_extra_periods, &norm_pid);
                            norm_pid
                        }
                    } else if is_yearly && !is_monthly {
                        push_unique_ordered(&mut bill_extra_periods, &item_expanded_fy);
                        item_expanded_fy.clone()
                    } else {
                        let disp = coverage
                            .format_billing_period_display(false, Some(&item_expanded_fy))
                            .unwrap_or_else(|| "2083-06".to_string());
                        for tok in disp.split(',') {
                            let t = tok.trim();
                            if t.is_empty() {
                                continue;
                            }
                            if let Some(m) = parse_bs_month_period_id(t) {
                                bill_bs_months.insert(m);
                            } else {
                                push_unique_ordered(&mut bill_extra_periods, t);
                            }
                        }
                        disp
                    };

                    if let Some(&max_m) = coverage.explicit_months.iter().next_back() {
                        if let Some((_, end)) = bs_month_ad_date_range(max_m) {
                            latest_month_end_ad = Some(
                                latest_month_end_ad.map_or(end, |prev| prev.max(end)),
                            );
                        }
                    } else if let Some(fb) = coverage.fallback_single_month {
                        if let Some((_, end)) = bs_month_ad_date_range(fb) {
                            latest_month_end_ad = Some(
                                latest_month_end_ad.map_or(end, |prev| prev.max(end)),
                            );
                        }
                    }

                    push_unique_ordered(&mut bill_fee_ids, &fee_id);
                    push_unique_ordered(&mut bill_fee_titles, &fee_title);

                    if items.len() > 1 {
                        bill_line_items.push(LodbodPaymentLineItem {
                            fee_id,
                            fee_title,
                            billing_period: item_period_display,
                            amount: amount_str,
                        });
                    }
                }

                let combined_fee_id = if bill_fee_ids.is_empty() {
                    "FEE-01".to_string()
                } else {
                    bill_fee_ids.join(",")
                };
                let combined_fee_title = if bill_fee_titles.is_empty() {
                    "Fee".to_string()
                } else {
                    bill_fee_titles.join(", ")
                };

                let mut combined_periods: Vec<String> = bill_bs_months
                    .iter()
                    .map(|m| m.format_period_id())
                    .collect();
                for ep in &bill_extra_periods {
                    push_unique_ordered(&mut combined_periods, ep);
                }
                let billing_period = if combined_periods.is_empty() {
                    "2083-06".to_string()
                } else {
                    combined_periods.join(", ")
                };

                let bill_total_cents = inner
                    .get("total")
                    .and_then(parse_json_amount_cents)
                    .filter(|&c| c > 0)
                    .or_else(|| {
                        inner
                            .get("paidAmount")
                            .and_then(parse_json_amount_cents)
                            .filter(|&c| c > 0)
                    })
                    .unwrap_or(items_sum_cents);
                let bill_amount_str = format!("{:.2}", (bill_total_cents as f64) / 100.0);

                let resolved_due_date = bill_due_date.clone().or_else(|| {
                    latest_month_end_ad.map(|end| end.format("%Y-%m-%d").to_string())
                });

                history.push(PaymentHistoryItem {
                    billing_id,
                    fee_id: combined_fee_id,
                    fee_title: combined_fee_title,
                    amount: bill_amount_str,
                    currency: "NPR".to_string(),
                    fiscal_year: fiscal_year_display,
                    billing_period,
                    payment_status: "PAID".to_string(),
                    payment_method,
                    payment_date,
                    receipt_number,
                    receipt_url: bill_receipt_url,
                    due_date: resolved_due_date,
                    lodbod_payment_reference_id: lodbod_ref,
                    items: bill_line_items,
                });
                continue;
            }
        }

        // Itemless counter bill with monthly duration (`billingMonths` / `periodStart`..`periodEnd`)
        let coverage = compute_item_duration_coverage(inner, None, settings);
        let btype = inner
            .get("billingType")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        let is_itemless_monthly = coverage.has_explicit_billing_months
            || btype.eq_ignore_ascii_case("MONTHLY")
            || (coverage.date_range_ad.is_some() && !btype.eq_ignore_ascii_case("MEMBERSHIP"));
        let is_itemless_yearly = btype.eq_ignore_ascii_case("MEMBERSHIP");
        if is_itemless_monthly {
            monthly_coverages.push(coverage.clone());
        }
        if is_itemless_yearly {
            yearly_coverages.push((coverage.clone(), bill_fy_pair));
        }
        if is_itemless_monthly || is_itemless_yearly {
            paid_records.push(PaidItemRecord {
                rule_id_norm: String::new(),
                fee_head_id_norm: String::new(),
                title_norm: String::new(),
                raw_title: String::new(),
                is_legacy_monthly: is_itemless_monthly,
                is_legacy_yearly: is_itemless_yearly,
                coverage,
                bill_fy_pair,
            });
        }
    }

    if !include_fees {
        return (history, Vec::new());
    }

    let current_fiscal_year = fiscal_year.unwrap_or_else(|| "2083/2084".to_string());
    let (bs_start_year, bs_end_year) = parse_fiscal_year(&current_fiscal_year);
    let ad_start_year = bs_start_year - 57;
    let month_periods = generate_month_periods_for_years(bs_start_year, bs_end_year);

    let effective_rule_branch = rule_branch
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(target_branch_trimmed);

    let vehicle_ctx = VehicleFeeMatchContext::from_vehicle(
        vehicle_inner,
        vehicle_details.as_ref(),
        vehicle_categories,
        effective_rule_branch,
    );

    let effective_vehicle_details = match (vehicle_details, &vehicle_ctx.primary_category_name) {
        (Some(Value::Object(mut map)), Some(cat_name)) => {
            map.insert(
                "vehicleCategory".to_string(),
                Value::String(cat_name.clone()),
            );
            Some(Value::Object(map))
        }
        (vd, _) => vd,
    };

    let rule_fee_cfg = if effective_rule_branch == target_branch_trimmed {
        fee_cfg
    } else {
        LodbodFeeMatchConfig::from_resources(settings, billing_rules, effective_rule_branch)
    };

    let setting_only_cfg =
        LodbodFeeMatchConfig::from_resources(settings, &[], effective_rule_branch);

    let applicable_rules = collect_applicable_billing_rules(
        billing_rules,
        effective_rule_branch,
        &vehicle_ctx,
        (bs_start_year, bs_end_year),
        &rule_fee_cfg,
    );

    if !applicable_rules.is_empty() {
        let fees = applicable_rules
            .iter()
            .map(|rule| {
                let periods = build_periods_for_rule(
                    rule,
                    &applicable_rules,
                    &setting_only_cfg,
                    &paid_records,
                    &current_fiscal_year,
                    bs_start_year,
                    bs_end_year,
                    &month_periods,
                );
                FeeItem {
                    fee_id: rule.fee_id.clone(),
                    fee_title: rule.fee_title.clone(),
                    amount: format!("{:.2}", rule.amount),
                    currency: "NPR".to_string(),
                    fiscal_year: current_fiscal_year.clone(),
                    fiscal_year_eligibility: "CURRENT_YEAR_ONLY".to_string(),
                    billing_period_type: rule.billing_period_type.clone(),
                    vehicle_details: effective_vehicle_details.clone(),
                    periods,
                }
            })
            .collect();
        return (history, fees);
    }

    let mut sadahitkosh_periods = Vec::with_capacity(month_periods.len());
    for (pid, plabel, due) in month_periods {
        let is_paid = parse_bs_month_period_id(&pid)
            .is_some_and(|m| monthly_coverages.iter().any(|cov| cov.covers_month(m)));
        if !is_paid {
            sadahitkosh_periods.push(PeriodItem {
                period_id: pid,
                period_label: plabel,
                status: "UNPAID".to_string(),
                due_date: Some(due),
                payable: true,
                receipt_number: None,
                payment_date: None,
                payment_method: None,
            });
        }
    }

    let fee1 = FeeItem {
        fee_id: "FEE-01".to_string(),
        fee_title: "Sadahitkosh Sulka".to_string(),
        amount: "2000.00".to_string(),
        currency: "NPR".to_string(),
        fiscal_year: current_fiscal_year.clone(),
        fiscal_year_eligibility: "CURRENT_YEAR_ONLY".to_string(),
        billing_period_type: "MONTH".to_string(),
        vehicle_details: effective_vehicle_details.clone(),
        periods: sadahitkosh_periods,
    };

    let membership_paid = yearly_coverages
        .iter()
        .any(|(cov, bill_fy)| cov.covers_fiscal_year((bs_start_year, bs_end_year), *bill_fy));

    let fee2_due = format!("{}-10-31", ad_start_year);
    let fee2_label = format!("FY {}", current_fiscal_year);

    let fee2_periods = if membership_paid {
        Vec::new()
    } else {
        vec![PeriodItem {
            period_id: current_fiscal_year.clone(),
            period_label: fee2_label,
            status: "UNPAID".to_string(),
            due_date: Some(fee2_due),
            payable: true,
            receipt_number: None,
            payment_date: None,
            payment_method: None,
        }]
    };

    let fee2 = FeeItem {
        fee_id: "FEE-02".to_string(),
        fee_title: "सदस्यता नविकरण शूल्क".to_string(),
        amount: "500.00".to_string(),
        currency: "NPR".to_string(),
        fiscal_year: current_fiscal_year,
        fiscal_year_eligibility: "CURRENT_YEAR_ONLY".to_string(),
        billing_period_type: "YEAR".to_string(),
        vehicle_details: effective_vehicle_details,
        periods: fee2_periods,
    };

    (history, vec![fee1, fee2])
}

pub fn extract_payment_history_for_branch_from_iter<'a, I>(
    vehicle_id: &str,
    vehicle_number: &str,
    target_branch: Option<&str>,
    bills: I,
) -> Vec<PaymentHistoryItem>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let empty_ids = HashSet::new();
    let empty_plates = HashSet::new();
    let (history, _) = build_payment_history_and_applicable_fees(
        vehicle_id,
        vehicle_number,
        target_branch,
        &empty_ids,
        &empty_plates,
        bills,
        &[],
        &[],
        None,
        None,
        false,
    );
    history
}

pub fn extract_payment_history_from_iter<'a, I>(
    vehicle_id: &str,
    vehicle_number: &str,
    bills: I,
) -> Vec<PaymentHistoryItem>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    extract_payment_history_for_branch_from_iter(vehicle_id, vehicle_number, None, bills)
}

pub fn extract_payment_history_for_vehicle(
    vehicle_id: &str,
    vehicle_number: &str,
    bills: &[DatabaseResource],
) -> Vec<PaymentHistoryItem> {
    extract_payment_history_from_iter(vehicle_id, vehicle_number, bills.iter())
}

/// Normalizes a date or timestamp string (e.g. `"2026-10-30T11:30:00+05:45"`,
/// `"2026-8-5"`, `"2026-10-30 10:00:00"`) into a canonical `"YYYY-MM-DD"` date string.
pub fn normalize_bill_date(date_str: &str) -> String {
    let raw = date_str
        .trim()
        .split(|c: char| c == 'T' || c == 't' || c.is_whitespace())
        .next()
        .unwrap_or_default()
        .trim();

    if raw.is_empty() {
        return String::new();
    }

    let sep = if raw.contains('/') { '/' } else { '-' };
    let mut parts = raw.split(sep);
    if let (Some(y_str), Some(m_str), Some(d_str), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    {
        if let (Ok(y), Ok(m), Ok(d)) = (
            y_str.trim().parse::<i32>(),
            m_str.trim().parse::<u32>(),
            d_str.trim().parse::<u32>(),
        ) {
            return format!("{:04}-{:02}-{:02}", y, m, d);
        }
    }

    raw.to_string()
}

pub fn extract_bill_dates(inner: &Value) -> Vec<String> {
    let mut dates = Vec::with_capacity(2);
    for key in ["billingDate", "paymentVerifiedAt", "paymentDate", "date"] {
        if let Some(s) = inner.get(key).and_then(Value::as_str) {
            let norm = normalize_bill_date(s);
            if !norm.is_empty() && !dates.contains(&norm) {
                dates.push(norm);
            }
        }
    }
    if dates.is_empty() {
        if let Some(s) = inner.get("paidAt").and_then(Value::as_str) {
            let norm = normalize_bill_date(s);
            if !norm.is_empty() {
                dates.push(norm);
            }
        }
    }
    dates
}

pub fn extract_value_str_or_int(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        s.trim().to_string()
    } else if let Some(n) = val.as_i64() {
        n.to_string()
    } else if let Some(u) = val.as_u64() {
        u.to_string()
    } else {
        String::new()
    }
}

pub fn extract_bill_vehicle_identity(inner: &Value) -> (String, String) {
    let mut v_id = String::new();
    let mut v_norm_num = String::new();

    if let Some(v_obj) = inner.get("vehicle") {
        for id_key in ["id", "vehicleId", "VehicleId"] {
            if let Some(val) = v_obj.get(id_key) {
                let s = extract_value_str_or_int(val);
                if !s.is_empty() {
                    v_id = s;
                    break;
                }
            }
        }
        for num_key in ["vehicleNumber", "VehicleNumber"] {
            if let Some(s) = v_obj.get(num_key).and_then(Value::as_str) {
                let norm = normalize_vehicle_number(s);
                if !norm.is_empty() {
                    v_norm_num = norm;
                    break;
                }
            }
        }
    }

    if v_id.is_empty() {
        for id_key in ["vehicleId", "VehicleId"] {
            if let Some(val) = inner.get(id_key) {
                let s = extract_value_str_or_int(val);
                if !s.is_empty() {
                    v_id = s;
                    break;
                }
            }
        }
    }

    if v_norm_num.is_empty() {
        for num_key in ["vehicleNumber", "VehicleNumber"] {
            if let Some(s) = inner.get(num_key).and_then(Value::as_str) {
                let norm = normalize_vehicle_number(s);
                if !norm.is_empty() {
                    v_norm_num = norm;
                    break;
                }
            }
        }
    }

    (v_id, v_norm_num)
}

pub fn normalize_rule_id(rule_id: &str) -> String {
    let trimmed = rule_id.trim().to_uppercase();
    let stripped = trimmed.strip_prefix("FEE-").unwrap_or(&trimmed);
    let no_leading_zeros = stripped.trim_start_matches('0');
    if no_leading_zeros.is_empty() && !stripped.is_empty() {
        "0".to_string()
    } else {
        no_leading_zeros.to_string()
    }
}

pub fn parse_json_amount_cents(val: &Value) -> Option<i64> {
    if let Some(f) = val.as_f64() {
        Some((f * 100.0).round() as i64)
    } else if let Some(s) = val.as_str() {
        s.trim()
            .parse::<f64>()
            .ok()
            .map(|f| (f * 100.0).round() as i64)
    } else {
        None
    }
}

pub fn extract_bill_total_cents(inner: &Value) -> Option<i64> {
    for key in ["total", "paidAmount", "subtotal"] {
        if let Some(val) = inner.get(key) {
            if let Some(cents) = parse_json_amount_cents(val) {
                return Some(cents);
            }
        }
    }
    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        if !items.is_empty() {
            let mut sum_cents = 0i64;
            for item in items {
                if let Some(c) = item.get("amount").and_then(parse_json_amount_cents) {
                    sum_cents += c;
                }
            }
            return Some(sum_cents);
        }
    }
    None
}

#[inline]
pub fn branch_matches(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
        || (!(a.is_ascii() && b.is_ascii()) && a.to_lowercase() == b.to_lowercase())
        || narayani_core::sangh_branch_token_matches(a, b)
}

pub fn extract_trimmed_branch_str(val: Option<&Value>) -> Option<String> {
    val.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

pub fn push_unique_branch(branches: &mut Vec<String>, candidate: &str) {
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        return;
    }
    if !branches.iter().any(|existing| branch_matches(existing, trimmed)) {
        branches.push(trimmed.to_string());
    }
}

pub fn collect_branch_values(val: Option<&Value>, out: &mut Vec<String>) {
    let Some(v) = val else {
        return;
    };
    match v {
        Value::String(s) => {
            for part in s.split(',') {
                push_unique_branch(out, part);
            }
        }
        Value::Array(arr) => {
            for entry in arr {
                if let Some(s) = entry.as_str() {
                    for part in s.split(',') {
                        push_unique_branch(out, part);
                    }
                }
            }
        }
        _ => {}
    }
}

/// Extracts `sanghBranch` / `SanghBranch` / `sthaniyaBranch` / `SthaniyaBranch`
/// from a bill's top-level object, `vehicle`, `branch`, or `items`.
pub fn extract_bill_sangh_branch(inner: &Value) -> Option<String> {
    fn from_obj(obj: &Value) -> Option<String> {
        for key in ["sanghBranch", "SanghBranch", "sthaniyaBranch", "SthaniyaBranch"] {
            if let Some(b) = extract_trimmed_branch_str(obj.get(key)) {
                return Some(b);
            }
        }
        None
    }

    if let Some(b) = from_obj(inner) {
        return Some(b);
    }

    for nested_key in ["vehicle", "branch"] {
        if let Some(nested) = inner.get(nested_key) {
            if let Some(b) = from_obj(nested) {
                return Some(b);
            }
        }
    }

    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        for item in items {
            if let Some(b) = from_obj(item) {
                return Some(b);
            }
        }
    }

    None
}

/// Collects all unique non-empty `SanghBranch` / `sanghBranch` strings from top-level and `Owners`.
pub fn extract_vehicle_sangh_branches(vehicle_inner: &Value) -> Vec<String> {
    let mut branches = Vec::new();
    collect_branch_values(vehicle_inner.get("SanghBranch"), &mut branches);
    collect_branch_values(vehicle_inner.get("sanghBranch"), &mut branches);

    if let Some(owners) = vehicle_inner
        .get("Owners")
        .or_else(|| vehicle_inner.get("owners"))
        .and_then(Value::as_array)
    {
        for owner in owners {
            collect_branch_values(owner.get("SanghBranch"), &mut branches);
            collect_branch_values(owner.get("sanghBranch"), &mut branches);
        }
    }

    branches
}

/// Collects all unique non-empty `SanghBranch` / `sanghBranch` strings from `Owners` / `owners` only.
pub fn extract_owner_sangh_branches(vehicle_inner: &Value) -> Vec<String> {
    let mut branches = Vec::new();
    if let Some(owners) = vehicle_inner
        .get("Owners")
        .or_else(|| vehicle_inner.get("owners"))
        .and_then(Value::as_array)
    {
        for owner in owners {
            collect_branch_values(owner.get("SanghBranch"), &mut branches);
            collect_branch_values(owner.get("sanghBranch"), &mut branches);
        }
    }
    branches
}

/// Returns true if `expected_branch` matches at least one authoritative `SanghBranch` entry
/// (including comma-separated values like `"Loadboard sthaniya, Lumbini sangh, ..."`).
/// When non-empty `Owners[*].SanghBranch` values exist on the vehicle, requires at least one
/// owner `SanghBranch` to match (ignoring stale top-level stamps); otherwise falls back to
/// top-level `SanghBranch` / `sanghBranch`.
pub fn vehicle_has_sangh_branch(vehicle_inner: &Value, expected_branch: &str) -> bool {
    let target = expected_branch.trim();
    if target.is_empty() {
        return false;
    }
    let owner_branches = extract_owner_sangh_branches(vehicle_inner);
    let candidate_branches = if !owner_branches.is_empty() {
        owner_branches
    } else {
        extract_vehicle_sangh_branches(vehicle_inner)
    };
    candidate_branches
        .iter()
        .any(|b| branch_matches(b, target))
}

pub fn vehicle_has_explicit_sangh_branch_field(vehicle_inner: &Value) -> bool {
    if vehicle_inner.get("SanghBranch").is_some() || vehicle_inner.get("sanghBranch").is_some() {
        return true;
    }

    vehicle_inner
        .get("Owners")
        .or_else(|| vehicle_inner.get("owners"))
        .and_then(Value::as_array)
        .is_some_and(|owners| {
            owners
                .iter()
                .any(|o| o.get("SanghBranch").is_some() || o.get("sanghBranch").is_some())
        })
}

/// Validates that `requested_branch` exists on the vehicle's `SanghBranch`/`sanghBranch`.
/// When non-empty `Owners[*].SanghBranch` values exist on the vehicle, requires at least one
/// owner `SanghBranch` to match `requested_branch` rather than trusting a stale top-level stamp;
/// falls back to top-level `SanghBranch`/`sanghBranch` only when owner branches are absent.
pub fn validate_vehicle_sangh_branch(
    vehicle_inner: &Value,
    requested_branch: Option<&str>,
) -> Result<Option<String>, String> {
    let available = extract_vehicle_sangh_branches(vehicle_inner);
    let owner_branches = extract_owner_sangh_branches(vehicle_inner);

    if let Some(req_trimmed) = requested_branch.map(str::trim).filter(|s| !s.is_empty()) {
        if !owner_branches.is_empty()
            && !owner_branches.iter().any(|b| branch_matches(b, req_trimmed))
        {
            return Err("branch unavailable".to_string());
        }
        if let Some(matched) = available
            .into_iter()
            .find(|b| branch_matches(b, req_trimmed))
        {
            return Ok(Some(matched));
        }
        return Err("branch unavailable".to_string());
    }

    if let Some(first) = available.into_iter().next() {
        return Ok(Some(first));
    }

    if vehicle_has_explicit_sangh_branch_field(vehicle_inner) {
        return Err("branch unavailable".to_string());
    }

    Ok(None)
}

pub fn find_matching_vehicle_sangh_branch(
    vehicle_inner: &Value,
    requested_branch: &str,
) -> Option<String> {
    let target = requested_branch.trim();
    if target.is_empty() {
        return None;
    }
    let owner_branches = extract_owner_sangh_branches(vehicle_inner);
    if !owner_branches.is_empty() && !owner_branches.iter().any(|b| branch_matches(b, target)) {
        return None;
    }
    extract_vehicle_sangh_branches(vehicle_inner)
        .into_iter()
        .find(|b| branch_matches(b, target))
}

pub fn has_billing_rule_for_sangh(
    cache: &narayani_storage::Cache,
    sangh_branch: &str,
    default_sangh: &str,
) -> bool {
    if branch_matches(sangh_branch, default_sangh) {
        return true;
    }

    let Some(rules_map) = cache.cache.get(&ResourceName::BillingRuleResource) else {
        return false;
    };

    rules_map.values().any(|rule| {
        let Some(inner) = rule.inner_content.as_ref() else {
            return false;
        };
        if let Some(status) = inner.get("status").and_then(Value::as_str) {
            let st = status.trim();
            if st.eq_ignore_ascii_case("INACTIVE")
                || st.eq_ignore_ascii_case("DELETED")
                || st.eq_ignore_ascii_case("DISABLED")
                || st.eq_ignore_ascii_case("ARCHIVED")
            {
                return false;
            }
        }
        if inner
            .get("resourceType")
            .and_then(Value::as_str)
            .is_some_and(|rt| rt.trim().eq_ignore_ascii_case("FEE_HEAD"))
        {
            return false;
        }

        let branches = extract_resource_branches(rule, inner);
        branches.iter().any(|b| branch_matches(b, sangh_branch))
    })
}

/// Collects every tenant `SanghBranch` that has at least one valid active `BILLING_RULE`,
/// returning `(slug, fallback_display_name, active_billing_rules_count)` sorted by `slug`.
/// Applies the same validity rules as `collect_applicable_billing_rules`:
/// non-tombstone, `resourceType == "BILLING_RULE"`, not inactive/deleted/disabled/archived,
/// finite non-negative `amount`, and a resolvable fee title (direct or via tenant `FEE_HEAD`).
pub fn collect_valid_billing_rule_sangh_branches(
    billing_rules: &[&DatabaseResource],
    default_sangh: &str,
) -> Vec<(String, String, usize)> {
    let mut fee_head_lookup_by_slug: HashMap<String, HashMap<String, FeeHeadEntry>> =
        HashMap::new();
    let mut display_by_slug: HashMap<String, String> = HashMap::new();
    let mut seen_rules_by_slug: HashMap<String, HashSet<(bool, i32)>> = HashMap::new();

    for (slice_idx, rule) in billing_rules.iter().enumerate() {
        let Some(inner) = rule.inner_content.as_ref() else {
            continue;
        };
        if inner.is_null() {
            continue;
        }
        let is_billing_rule = inner
            .get("resourceType")
            .and_then(Value::as_str)
            .is_some_and(|rt| rt.trim().eq_ignore_ascii_case("BILLING_RULE"));
        if !is_billing_rule || resource_is_inactive(inner) {
            continue;
        }

        let has_valid_amount = inner
            .get("amount")
            .and_then(|v| {
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            })
            .is_some_and(|a| a.is_finite() && a >= 0.0);
        if !has_valid_amount {
            continue;
        }

        let direct_title_ok = inner
            .get("feeHead")
            .and_then(|fh| fh.get("name").or_else(|| fh.get("title")))
            .and_then(Value::as_str)
            .or_else(|| {
                ["feeTitle", "name", "title", "feeHeadName"]
                    .iter()
                    .find_map(|k| inner.get(*k).and_then(Value::as_str))
            })
            .is_some_and(|s| !s.trim().is_empty());

        let mut fee_head_id_norms = HashSet::new();
        if !direct_title_ok {
            for key in ["feeHeadId", "fee_head_id"] {
                push_norm_id_if_present(inner.get(key), &mut fee_head_id_norms);
            }
            push_norm_id_if_present(
                inner.get("feeHead").and_then(|fh| fh.get("id")),
                &mut fee_head_id_norms,
            );
            if fee_head_id_norms.is_empty() {
                continue;
            }
        }

        let mut candidate_branches: Vec<String> = extract_resource_branches(rule, inner)
            .into_iter()
            .filter(|b| {
                let t = b.trim();
                !t.is_empty() && !narayani_core::is_all_branches_token(t)
            })
            .collect();
        if candidate_branches.is_empty() {
            let ds = default_sangh.trim();
            if !ds.is_empty() && !narayani_core::is_all_branches_token(ds) {
                candidate_branches.push(ds.to_string());
            }
        }
        if candidate_branches.is_empty() {
            continue;
        }

        let dedup_key = match rule.id {
            Some(id) => (true, id),
            None => (false, slice_idx as i32),
        };

        for branch in candidate_branches {
            let trimmed = branch.trim();
            let slug = narayani_core::normalize_tenant_slug(trimmed);
            if slug.is_empty() {
                continue;
            }

            if !direct_title_ok {
                let lookup = fee_head_lookup_by_slug
                    .entry(slug.clone())
                    .or_insert_with(|| build_fee_head_lookup(billing_rules, Some(trimmed)));
                if !fee_head_id_norms
                    .iter()
                    .any(|fh_id| lookup.contains_key(fh_id))
                {
                    continue;
                }
            }

            display_by_slug
                .entry(slug.clone())
                .or_insert_with(|| trimmed.to_string());
            seen_rules_by_slug
                .entry(slug)
                .or_default()
                .insert(dedup_key);
        }
    }

    let mut result: Vec<(String, String, usize)> = seen_rules_by_slug
        .into_iter()
        .filter_map(|(slug, ids)| {
            let count = ids.len();
            if count == 0 {
                return None;
            }
            let display = display_by_slug
                .remove(&slug)
                .unwrap_or_else(|| slug.clone());
            Some((slug, display, count))
        })
        .collect();
    result.sort_by(|a, b| a.0.cmp(&b.0));
    result
}


pub fn extract_item_fee_head(item: &Value) -> String {
    item.get("feeHeadId")
        .or_else(|| item.get("fee_head_id"))
        .map(extract_value_str_or_int)
        .filter(|s| !s.is_empty())
        .map(|s| normalize_rule_id(&s))
        .unwrap_or_default()
}

pub fn extract_item_rule_id(item: &Value) -> String {
    item.get("ruleId")
        .or_else(|| item.get("feeId"))
        .map(extract_value_str_or_int)
        .filter(|s| !s.is_empty())
        .map(|s| normalize_rule_id(&s))
        .unwrap_or_default()
}

pub fn items_represent_same_fee_head(c_item: &Value, e_item: &Value) -> bool {
    let c_period = c_item
        .get("periodId")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    let e_period = e_item
        .get("periodId")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    if !c_period.is_empty() && !e_period.is_empty() && !c_period.eq_ignore_ascii_case(e_period) {
        return false;
    }

    let c_fee_head = extract_item_fee_head(c_item);
    let e_fee_head = extract_item_fee_head(e_item);
    if !c_fee_head.is_empty() && !e_fee_head.is_empty() {
        return c_fee_head == e_fee_head;
    }

    let c_rule = extract_item_rule_id(c_item);
    let e_rule = extract_item_rule_id(e_item);
    if !c_rule.is_empty() && !e_rule.is_empty() {
        return c_rule == e_rule;
    }

    let c_title = c_item
        .get("title")
        .or_else(|| c_item.get("feeTitle"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    let e_title = e_item
        .get("title")
        .or_else(|| e_item.get("feeTitle"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    if !c_title.is_empty() && !e_title.is_empty() {
        return branch_matches(c_title, e_title);
    }

    let c_amt = c_item
        .get("amount")
        .and_then(parse_json_amount_cents)
        .unwrap_or(0);
    let e_amt = e_item
        .get("amount")
        .and_then(parse_json_amount_cents)
        .unwrap_or(0);
    c_amt == e_amt
}

pub fn items_represent_same_payment(cand_items: &[Value], exist_items: &[Value]) -> bool {
    cand_items
        .iter()
        .any(|c_item| exist_items.iter().any(|e_item| items_represent_same_fee_head(c_item, e_item)))
}

/// Checks whether two bill JSON payloads represent the same vehicle, same time (date),
/// same `sanghBranch`, and same fee head (ignoring soft-deleted, amended, or rolled-back existing bills).
pub fn is_same_bill_date_vehicle_payment(candidate: &Value, existing: &Value) -> bool {
    if let Some(status) = existing.get("status").and_then(Value::as_str) {
        let st = status.trim();
        if st.eq_ignore_ascii_case("DELETED")
            || st.eq_ignore_ascii_case("AMENDED")
            || st.eq_ignore_ascii_case("ROLLED_BACK")
            || st.eq_ignore_ascii_case("CANCELLED")
            || st.eq_ignore_ascii_case("VOID")
        {
            return false;
        }
    }

    // 1. Same Vehicle check
    let (cand_vid, cand_vnum) = extract_bill_vehicle_identity(candidate);
    let (exist_vid, exist_vnum) = extract_bill_vehicle_identity(existing);

    // Item 9: When BOTH bills carry non-empty VehicleIds and they differ, treat them as distinct vehicles.
    let both_have_vid = !cand_vid.is_empty() && !exist_vid.is_empty();
    let cand_canon = extract_bill_vehicle_raw_number(candidate)
        .and_then(|s| narayani_plate::canonical_normalized_key(&s))
        .or_else(|| narayani_plate::canonical_normalized_key(&cand_vnum));
    let exist_canon = extract_bill_vehicle_raw_number(existing)
        .and_then(|s| narayani_plate::canonical_normalized_key(&s))
        .or_else(|| narayani_plate::canonical_normalized_key(&exist_vnum));
    let plate_matches = (!cand_vnum.is_empty() && !exist_vnum.is_empty() && cand_vnum == exist_vnum)
        || (cand_canon.is_some() && cand_canon == exist_canon);
    let same_vehicle = if both_have_vid {
        cand_vid.eq_ignore_ascii_case(&exist_vid)
    } else {
        plate_matches
    };

    if !same_vehicle {
        return false;
    }

    // 2. Same Date check
    let cand_dates = extract_bill_dates(candidate);
    let exist_dates = extract_bill_dates(existing);
    let same_date = if cand_dates.is_empty() && exist_dates.is_empty() {
        true
    } else {
        cand_dates
            .iter()
            .any(|cd| exist_dates.iter().any(|ed| cd == ed))
    };

    if !same_date {
        return false;
    }

    // 3. Same sanghBranch check
    let cand_branch = extract_bill_sangh_branch(candidate);
    let exist_branch = extract_bill_sangh_branch(existing);
    let same_branch = match (cand_branch.as_deref(), exist_branch.as_deref()) {
        (Some(cb), Some(eb)) => branch_matches(cb, eb),
        (None, None) => true,
        _ => false,
    };
    if !same_branch {
        return false;
    }

    // 4. Same Fee Head / Payment check
    // 4a. Explicit transaction / payment reference ID match
    if let (Some(c_ref), Some(e_ref)) = (
        candidate
            .get("lodbodPaymentReferenceId")
            .and_then(Value::as_str)
            .map(str::trim),
        existing
            .get("lodbodPaymentReferenceId")
            .and_then(Value::as_str)
            .map(str::trim),
    ) {
        if !c_ref.is_empty() && !e_ref.is_empty() && c_ref == e_ref {
            return true;
        }
    }
    if let (Some(c_tx), Some(e_tx)) = (
        extract_bill_transaction_id(candidate),
        extract_bill_transaction_id(existing),
    ) {
        if c_tx == e_tx {
            return true;
        }
    }

    // 4b. Items fee head check when both contain non-empty items
    let cand_items = candidate.get("items").and_then(Value::as_array);
    let exist_items = existing.get("items").and_then(Value::as_array);
    if let (Some(ci), Some(ei)) = (cand_items, exist_items) {
        if !ci.is_empty() && !ei.is_empty() {
            let items_have_period_id = ci.iter().any(|i| {
                i.get("periodId")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
            }) && ei.iter().any(|i| {
                i.get("periodId")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
            });
            if !items_have_period_id {
                for key in ["periodStart", "periodEnd"] {
                    if let (Some(cv), Some(ev)) = (
                        candidate.get(key).and_then(Value::as_str).map(str::trim),
                        existing.get(key).and_then(Value::as_str).map(str::trim),
                    ) {
                        if !cv.is_empty() && !ev.is_empty() && !cv.eq_ignore_ascii_case(ev) {
                            return false;
                        }
                    }
                }
            }
            return items_represent_same_payment(ci, ei);
        }
    }

    // 4c. Fallback total/period/billingType comparison when items are absent
    let (Some(cand_cents), Some(exist_cents)) = (
        extract_bill_total_cents(candidate),
        extract_bill_total_cents(existing),
    ) else {
        return false;
    };

    if cand_cents != exist_cents {
        return false;
    }

    if let (Some(c_pm), Some(e_pm)) = (
        candidate.get("paymentMethod").and_then(Value::as_str).map(str::trim),
        existing.get("paymentMethod").and_then(Value::as_str).map(str::trim),
    ) {
        if !c_pm.is_empty() && !e_pm.is_empty() && !c_pm.eq_ignore_ascii_case(e_pm) {
            return false;
        }
    }

    for key in ["periodStart", "periodEnd", "billingType"] {
        if let (Some(cv), Some(ev)) = (
            candidate.get(key).and_then(Value::as_str).map(str::trim),
            existing.get(key).and_then(Value::as_str).map(str::trim),
        ) {
            if !cv.is_empty() && !ev.is_empty() && !cv.eq_ignore_ascii_case(ev) {
                return false;
            }
        }
    }
    true
}

/// Searches `existing_bills` for an active bill with the same date, vehicle, and payment.
pub fn find_duplicate_bill<'a, I>(
    candidate: &Value,
    existing_bills: I,
) -> Option<&'a DatabaseResource>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    existing_bills.into_iter().find(|bill| {
        bill.inner_content
            .as_ref()
            .is_some_and(|existing_inner| is_same_bill_date_vehicle_payment(candidate, existing_inner))
    })
}

// =========================================================================
// 4. API Endpoints
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VehicleBillingDetailsError {
    VehicleMismatch { detail: String },
    BranchUnavailable,
}

pub fn build_vehicle_mismatch_detail(
    q_id: &str,
    q_num: &str,
    conflict_inner: &Value,
) -> String {
    let (found_id, found_num) = extract_vehicle_id_and_number(conflict_inner);
    format!(
        "Requested vehicleId '{}' and vehicleNumber '{}' do not belong to the same vehicle (found vehicleId: '{}', vehicleNumber: '{}')",
        q_id,
        q_num,
        found_id.as_deref().unwrap_or("unknown"),
        found_num.as_deref().unwrap_or("unknown")
    )
}

// =========================================================================
// 5. Aggregated LODBOD Payment Webhook Builder
// =========================================================================

pub fn next_lodbod_webhook_event_id() -> String {
    let seq = LODBOD_WEBHOOK_EVENT_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("EVT-{seq}")
}

/// Expands short fiscal years (e.g. `"2082/83"`, `"2082-83"`, `"2082"`) into 4-digit `"YYYY/YYYY"`
/// (e.g. `"2082/2083"`).
pub fn format_expanded_fiscal_year(raw: &str) -> String {
    let ascii = narayani_core::normalize_ascii_digits(raw.trim()).replace('-', "/");
    let trimmed = ascii.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut parts = trimmed.split('/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(p1), Some(p2), None) => {
            if let Ok(y1) = p1.trim().parse::<i32>() {
                if let Ok(y2) = p2.trim().parse::<i32>() {
                    let y2_full = if y2 < 100 {
                        let y1_mod = y1 % 100;
                        let century = if y2 < y1_mod {
                            ((y1 / 100) + 1) * 100
                        } else {
                            (y1 / 100) * 100
                        };
                        century + y2
                    } else {
                        y2
                    };
                    return format!("{y1:04}/{y2_full:04}");
                }
                return format!("{y1:04}/{:04}", y1 + 1);
            }
        }
        (Some(p1), None, None) => {
            if let Ok(y1) = p1.trim().parse::<i32>() {
                if (2000..=2200).contains(&y1) {
                    return format!("{y1:04}/{:04}", y1 + 1);
                }
            }
        }
        _ => {}
    }
    trimmed.to_string()
}

pub fn resolve_expanded_fiscal_year_for_bill(
    inner: &Value,
    settings: &[&DatabaseResource],
) -> String {
    let raw_fy = inner
        .get("fiscalYear")
        .or_else(|| inner.get("fiscalYearId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(raw) = raw_fy {
        // Resolve UUID or ID references inside SettingResource fiscal-year-management if present.
        for setting in settings {
            let Some(s_inner) = setting.inner_content.as_ref() else {
                continue;
            };
            if let Some(fy_arr) = s_inner.get("fiscalYears").and_then(Value::as_array) {
                for fy_entry in fy_arr {
                    let id_match = fy_entry
                        .get("id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| id.trim().eq_ignore_ascii_case(raw));
                    let code_match = fy_entry
                        .get("code")
                        .and_then(Value::as_str)
                        .is_some_and(|c| c.trim().eq_ignore_ascii_case(raw));
                    if id_match || code_match {
                        if let Some(label) = fy_entry
                            .get("code")
                            .or_else(|| fy_entry.get("name"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            let expanded = format_expanded_fiscal_year(label);
                            if narayani_date::parse_fiscal_year_start(&expanded).is_some() {
                                return expanded;
                            }
                        }
                    }
                }
            }
        }

        if narayani_date::parse_fiscal_year_start(raw).is_some() {
            return format_expanded_fiscal_year(raw);
        }
    }

    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        for item in items {
            if let Some(pid) = item.get("periodId").and_then(Value::as_str) {
                if let Some(bs) = parse_bs_month_period_id(pid) {
                    let start_y = bs.fiscal_year_start().year;
                    return format!("{start_y:04}/{:04}", start_y + 1);
                }
            }
        }
    }

    for date_key in [
        "periodStart",
        "billingDate",
        "paymentDate",
        "paidAt",
        "paymentVerifiedAt",
    ] {
        if let Some(raw_d) = inner.get(date_key).and_then(Value::as_str) {
            if let Some(bs) = parse_date_to_bs_month(raw_d) {
                let start_y = bs.fiscal_year_start().year;
                return format!("{start_y:04}/{:04}", start_y + 1);
            }
        }
    }

    let now_nepal = chrono::Utc::now()
        .with_timezone(&chrono::FixedOffset::east_opt(5 * 3600 + 45 * 60).unwrap());
    let today_str = now_nepal.format("%Y-%m-%d").to_string();
    let bs = parse_date_to_bs_month(&today_str).unwrap_or(BsMonth { year: 2083, month: 4 });
    let start_y = bs.fiscal_year_start().year;
    format!("{start_y:04}/{:04}", start_y + 1)
}

fn format_webhook_fee_id(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("FEE-") {
        return upper;
    }
    if let Ok(n) = trimmed.parse::<u32>() {
        return format!("FEE-{n:02}");
    }
    format!("FEE-{upper}")
}

fn extract_raw_bill_vehicle_id_and_number(inner: &Value) -> (String, String) {
    let mut vid = String::new();
    let mut vnum = String::new();

    if let Some(v_obj) = inner.get("vehicle") {
        for key in ["id", "vehicleId", "VehicleId", "tqmsVehicleId"] {
            if let Some(val) = v_obj.get(key) {
                let s = extract_value_str_or_int(val);
                if !s.is_empty() {
                    vid = s;
                    break;
                }
            }
        }
        for key in ["vehicleNumber", "VehicleNumber"] {
            if let Some(s) = v_obj
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                vnum = s.to_string();
                break;
            }
        }
    }

    if vid.is_empty() {
        for key in ["vehicleId", "VehicleId", "tqmsVehicleId"] {
            if let Some(val) = inner.get(key) {
                let s = extract_value_str_or_int(val);
                if !s.is_empty() {
                    vid = s;
                    break;
                }
            }
        }
    }

    if vnum.is_empty() {
        for key in ["vehicleNumber", "VehicleNumber"] {
            if let Some(s) = inner
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                vnum = s.to_string();
                break;
            }
        }
    }

    (vid, vnum)
}

fn push_unique_ordered(list: &mut Vec<String>, val: &str) {
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return;
    }
    if !list.iter().any(|existing| existing == trimmed) {
        list.push(trimmed.to_string());
    }
}

/// Builds a single aggregated [`LodbodPaymentUpdatePayload`] representing a `BillResource`.
pub fn build_aggregated_lodbod_payment_webhook(
    bill: &DatabaseResource,
    event_type: &str,
    settings: &[&DatabaseResource],
) -> LodbodPaymentUpdatePayload {
    let inner = bill.inner_content.as_ref().unwrap_or(&Value::Null);
    let nepal_offset = chrono::FixedOffset::east_opt(5 * 3600 + 45 * 60).unwrap();
    let now_nepal = chrono::Utc::now().with_timezone(&nepal_offset);

    let event_id = next_lodbod_webhook_event_id();
    let occurred_at = now_nepal.to_rfc3339_opts(chrono::SecondsFormat::Secs, false);

    let sthaniya_branch = bill
        .sangh_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| extract_bill_sangh_branch(inner))
        .unwrap_or_default();

    let (vehicle_id, vehicle_number) = extract_raw_bill_vehicle_id_and_number(inner);
    let billing_id = bill
        .id
        .map(|id| format!("BILL-{id}"))
        .unwrap_or_else(|| "BILL-0".to_string());

    let fiscal_year = resolve_expanded_fiscal_year_for_bill(inner, settings);

    let mut fee_ids: Vec<String> = Vec::new();
    let mut fee_titles: Vec<String> = Vec::new();
    let mut bs_months: BTreeSet<BsMonth> = BTreeSet::new();
    let mut extra_periods: Vec<String> = Vec::new();
    let mut line_items: Vec<LodbodPaymentLineItem> = Vec::new();
    let mut items_sum_cents: i64 = 0;

    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        let multi = items.len() > 1;
        if multi {
            line_items.reserve(items.len());
        }
        for (idx, item) in items.iter().enumerate() {
            let raw_fid = item
                .get("ruleId")
                .or_else(|| item.get("feeId"))
                .or_else(|| item.get("feeHeadId"))
                .map(extract_value_str_or_int)
                .unwrap_or_default();
            let item_fee_id = if !raw_fid.is_empty() {
                let formatted = format_webhook_fee_id(&raw_fid);
                push_unique_ordered(&mut fee_ids, &formatted);
                formatted
            } else {
                format!("FEE-{:02}", idx + 1)
            };

            let item_fee_title = item
                .get("title")
                .or_else(|| item.get("feeTitle"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Fee")
                .to_string();
            if item
                .get("title")
                .or_else(|| item.get("feeTitle"))
                .and_then(Value::as_str)
                .is_some()
            {
                push_unique_ordered(&mut fee_titles, &item_fee_title);
            }

            let item_amount_cents = item
                .get("amount")
                .and_then(parse_json_amount_cents)
                .unwrap_or(0);
            items_sum_cents += item_amount_cents;

            let explicit_pid = item
                .get("periodId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());

            let item_period_display = if let Some(pid) = explicit_pid {
                let (months, fys) = parse_history_explicit_period_tokens(pid);
                if !months.is_empty() || !fys.is_empty() {
                    let mut parts: Vec<String> = Vec::new();
                    for m in &months {
                        bs_months.insert(*m);
                        parts.push(m.format_period_id());
                    }
                    for (y1, y2) in &fys {
                        let fy_str = format!("{y1:04}/{y2:04}");
                        push_unique_ordered(&mut extra_periods, &fy_str);
                        push_unique_ordered(&mut parts, &fy_str);
                    }
                    parts.join(", ")
                } else {
                    let norm_pid = narayani_core::normalize_ascii_digits(pid);
                    push_unique_ordered(&mut extra_periods, &norm_pid);
                    norm_pid
                }
            } else {
                let bpt_is_year = item
                    .get("billingPeriodType")
                    .and_then(Value::as_str)
                    .is_some_and(|s| {
                        matches!(
                            s.trim().to_ascii_uppercase().as_str(),
                            "YEAR" | "YEARLY" | "ANNUAL" | "ANNUALLY" | "FISCAL_YEAR"
                        )
                    });
                let fee_id_norm = normalize_rule_id(&raw_fid);
                let is_yearly_item = !is_monthly_sadahitkosh_title(&item_fee_title)
                    && !is_unrelated_non_lodbod_fee_title(&item_fee_title)
                    && (bpt_is_year
                        || fee_id_norm == "2"
                        || is_yearly_membership_title(&item_fee_title));
                if is_yearly_item {
                    push_unique_ordered(&mut extra_periods, &fiscal_year);
                    fiscal_year.clone()
                } else {
                    fiscal_year.clone()
                }
            };

            if multi {
                line_items.push(LodbodPaymentLineItem {
                    fee_id: item_fee_id,
                    fee_title: item_fee_title,
                    billing_period: item_period_display,
                    amount: format!("{:.2}", (item_amount_cents as f64) / 100.0),
                });
            }
        }
    }

    let fee_id = if fee_ids.is_empty() {
        "FEE-01".to_string()
    } else {
        fee_ids.join(",")
    };
    let fee_title = if fee_titles.is_empty() {
        "Fee".to_string()
    } else {
        fee_titles.join(", ")
    };

    let mut combined_periods: Vec<String> = bs_months
        .iter()
        .map(|m| m.format_period_id())
        .collect();
    for ep in &extra_periods {
        push_unique_ordered(&mut combined_periods, ep);
    }

    let billing_period = if !combined_periods.is_empty() {
        combined_periods.join(", ")
    } else if let Some(bp) = inner
        .get("billingPeriod")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        narayani_core::normalize_ascii_digits(bp)
    } else if let Some(ps) = inner.get("periodStart").and_then(Value::as_str) {
        parse_date_to_bs_month(ps)
            .map(|m| m.format_period_id())
            .unwrap_or_else(|| fiscal_year.clone())
    } else {
        fiscal_year.clone()
    };

    let total_cents = inner
        .get("total")
        .and_then(parse_json_amount_cents)
        .filter(|&c| c > 0)
        .or_else(|| {
            inner
                .get("paidAmount")
                .and_then(parse_json_amount_cents)
                .filter(|&c| c > 0)
        })
        .unwrap_or(items_sum_cents);
    let amount = format!("{:.2}", (total_cents as f64) / 100.0);

    let currency = inner
        .get("currency")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase())
        .unwrap_or_else(|| "NPR".to_string());

    let payment_status = inner
        .get("status")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase())
        .unwrap_or_else(|| "PAID".to_string());

    let payment_method = inner
        .get("paymentMethod")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| "CASH".to_string());

    let payment_date = ["paymentDate", "billingDate", "paidAt", "paymentVerifiedAt"]
        .iter()
        .find_map(|k| {
            inner
                .get(*k)
                .and_then(Value::as_str)
                .map(normalize_bill_date)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| now_nepal.format("%Y-%m-%d").to_string());

    let receipt_number = inner
        .get("receiptNumber")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| billing_id.clone());

    let receipt_url = inner
        .get("receiptUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(resolve_public_asset_url);

    let due_date = inner
        .get("periodEnd")
        .and_then(Value::as_str)
        .map(normalize_bill_date)
        .filter(|s| !s.is_empty());

    let lodbod_payment_reference_id = inner
        .get("lodbodPaymentReferenceId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let transaction_id = extract_bill_transaction_id(inner);

    LodbodPaymentUpdatePayload {
        event_id,
        event_type: event_type.to_string(),
        occurred_at,
        sthaniya_branch,
        vehicle_id,
        vehicle_number,
        billing_id,
        fee_id,
        fee_title,
        fiscal_year,
        billing_period,
        amount,
        currency,
        payment_status,
        payment_method,
        payment_date,
        receipt_number,
        receipt_url,
        due_date,
        lodbod_payment_reference_id,
        transaction_id,
        items: line_items,
    }
}

// =========================================================================
// 6. Sequential Monthly Payment Enforcement
// =========================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BsMonth {
    pub year: i32,
    pub month: u8,
}

impl BsMonth {
    #[inline]
    pub fn index(self) -> i32 {
        self.year * 12 + (self.month as i32 - 1)
    }

    #[inline]
    pub fn from_index(idx: i32) -> Self {
        let year = idx.div_euclid(12);
        let month = (idx.rem_euclid(12) + 1) as u8;
        Self { year, month }
    }

    #[inline]
    pub fn format_period_id(self) -> String {
        format!("{:04}-{:02}", self.year, self.month)
    }

    pub fn month_name(self) -> &'static str {
        match self.month {
            1 => "Baisakh",
            2 => "Jestha",
            3 => "Asar",
            4 => "Shrawan",
            5 => "Bhadra",
            6 => "Ashwin",
            7 => "Kartik",
            8 => "Mangsir",
            9 => "Poush",
            10 => "Magh",
            11 => "Falgun",
            12 => "Chaitra",
            _ => "Unknown",
        }
    }

    /// Returns Shrawan (`04`) of the Nepali fiscal year containing `self`.
    #[inline]
    pub fn fiscal_year_start(self) -> Self {
        if self.month >= 4 {
            Self {
                year: self.year,
                month: 4,
            }
        } else {
            Self {
                year: self.year - 1,
                month: 4,
            }
        }
    }
}

/// Strictly parses a BS monthly period ID formatted as `"YYYY-MM"` (supports Nepali digits).
pub fn parse_bs_month_period_id(raw: &str) -> Option<BsMonth> {
    let ascii = narayani_core::normalize_ascii_digits(raw.trim());
    let trimmed = ascii.trim();
    if trimmed.contains('/') {
        return None;
    }
    let mut parts = trimmed.split('-');
    let y_str = parts.next()?.trim();
    let m_str = parts.next()?.trim();
    if parts.next().is_some() {
        return None;
    }
    let year: i32 = y_str.parse().ok()?;
    let month: u8 = m_str.parse().ok()?;
    if (2000..=2200).contains(&year) && (1..=12).contains(&month) {
        Some(BsMonth { year, month })
    } else {
        None
    }
}

/// Parses either `"YYYY-MM"` (BS), `"YYYY-MM-DD"` (BS), or Gregorian `"YYYY-MM-DD"` (converting AD->BS).
pub fn parse_date_to_bs_month(raw: &str) -> Option<BsMonth> {
    if let Some(bm) = parse_bs_month_period_id(raw) {
        return Some(bm);
    }
    let (year, month, _day) = narayani_date::ad_date_str_to_bs_ymd(raw)?;
    let month_u8 = u8::try_from(month).ok()?;
    if (1..=12).contains(&month_u8) {
        Some(BsMonth {
            year,
            month: month_u8,
        })
    } else {
        None
    }
}

fn extract_monthly_fee_group_key(item: &Value) -> String {
    let fh = extract_item_fee_head(item);
    if !fh.is_empty() {
        return fh;
    }
    let rule = extract_item_rule_id(item);
    if !rule.is_empty() {
        return rule;
    }
    if let Some(title) = item
        .get("title")
        .or_else(|| item.get("feeTitle"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return title.to_ascii_lowercase();
    }
    "MONTHLY".to_string()
}

fn extract_bill_monthly_periods_by_fee(
    inner: &Value,
    include_full_year_period_start: bool,
) -> BTreeMap<String, BTreeSet<BsMonth>> {
    let mut map: BTreeMap<String, BTreeSet<BsMonth>> = BTreeMap::new();
    let mut distinct_fee_keys: Vec<String> = Vec::new();
    let mut saw_explicit_period_id = false;

    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        for item in items {
            let fee_key = extract_monthly_fee_group_key(item);
            if !distinct_fee_keys.contains(&fee_key) {
                distinct_fee_keys.push(fee_key.clone());
            }
            if let Some(pid) = item.get("periodId").and_then(Value::as_str) {
                if let Some(bs) = parse_bs_month_period_id(pid) {
                    saw_explicit_period_id = true;
                    map.entry(fee_key).or_default().insert(bs);
                }
            }
        }
    }

    if saw_explicit_period_id {
        return map;
    }

    // Counter bill path: `periodStart` + monthly `billingMonths`
    let billing_months = inner.get("billingMonths").and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
    });
    let billing_type_monthly = inner
        .get("billingType")
        .and_then(Value::as_str)
        .is_some_and(|bt| bt.trim().eq_ignore_ascii_case("MONTHLY"));

    let max_months = if include_full_year_period_start { 12 } else { 11 };
    let month_count = match billing_months {
        Some(m) if (1..=max_months).contains(&m) => m as i32,
        None if billing_type_monthly => 1,
        _ => return map,
    };

    let Some(start_raw) = inner.get("periodStart").and_then(Value::as_str) else {
        return map;
    };
    let Some(start_bs) = parse_date_to_bs_month(start_raw) else {
        return map;
    };

    if distinct_fee_keys.is_empty() {
        distinct_fee_keys.push("MONTHLY".to_string());
    }
    let target_key = distinct_fee_keys[0].clone();
    let entry = map.entry(target_key).or_default();
    let start_idx = start_bs.index();
    for offset in 0..month_count {
        entry.insert(BsMonth::from_index(start_idx + offset));
    }

    map
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentSequenceViolation {
    pub fee_key: String,
    pub missing_periods: Vec<String>,
    pub requested_periods: Vec<String>,
}

fn naive_date_to_bs_month(d: NaiveDate) -> Option<BsMonth> {
    if d.year() <= 2050 {
        return parse_date_to_bs_month(&d.format("%Y-%m-%d").to_string());
    }
    let (bs_year, bs_month) = if d.month() > 4 || (d.month() == 4 && d.day() >= 14) {
        (d.year() + 57, d.month() - 3)
    } else {
        (d.year() + 56, d.month() + 9)
    };
    u8::try_from(bs_month).ok().map(|m| BsMonth { year: bs_year, month: m })
}

pub fn bs_month_ad_date_range(m: BsMonth) -> Option<(NaiveDate, NaiveDate)> {
    let table = narayani_date::CompactDateTable::shared();
    if let Some((sy, sm, sd)) = table.lookup_bs_to_ad(m.year, m.month as u32, 1) {
        if let Some(start_ad) = NaiveDate::from_ymd_opt(sy, sm, sd) {
            let next = BsMonth::from_index(m.index() + 1);
            let end_ad = table
                .lookup_bs_to_ad(next.year, next.month as u32, 1)
                .and_then(|(ey, em, ed)| NaiveDate::from_ymd_opt(ey, em, ed))
                .and_then(|next_start| next_start.pred_opt())
                .or_else(|| {
                    (1..=32).rev().find_map(|day| {
                        table
                            .lookup_bs_to_ad(m.year, m.month as u32, day)
                            .and_then(|(ey, em, ed)| NaiveDate::from_ymd_opt(ey, em, ed))
                    })
                });
            if let Some(end_ad) = end_ad {
                if end_ad >= start_ad {
                    return Some((start_ad, end_ad));
                }
            }
        }
    }

    // Fallback via generate_month_periods_for_years
    let target_pid = m.format_period_id();
    let prev_m = BsMonth::from_index(m.index() - 1);
    let prev_pid = prev_m.format_period_id();
    let cur_fy = m.fiscal_year_start().year;
    let prev_fy = prev_m.fiscal_year_start().year;

    let end_str = generate_month_periods_for_years(cur_fy, cur_fy + 1)
        .into_iter()
        .find(|(pid, _, _)| pid == &target_pid)
        .map(|(_, _, due)| due)?;
    let end_ad = narayani_date::parse_ad_naive_date(&end_str)?;

    let prev_end_str = generate_month_periods_for_years(prev_fy, prev_fy + 1)
        .into_iter()
        .find(|(pid, _, _)| pid == &prev_pid)
        .map(|(_, _, due)| due)?;
    let prev_end_ad = narayani_date::parse_ad_naive_date(&prev_end_str)?;
    let start_ad = prev_end_ad.succ_opt()?;
    if end_ad >= start_ad {
        Some((start_ad, end_ad))
    } else {
        None
    }
}

pub fn bill_date_range_covers_bs_month(
    range_start_ad: NaiveDate,
    range_end_ad: NaiveDate,
    m: BsMonth,
    has_explicit_billing_months: bool,
) -> bool {
    if range_end_ad < range_start_ad {
        return false;
    }
    let Some((m_start, m_end)) = bs_month_ad_date_range(m) else {
        return false;
    };
    if range_start_ad <= m_start && range_end_ad >= m_end {
        return true;
    }
    if has_explicit_billing_months {
        return false;
    }
    let overlap_start = range_start_ad.max(m_start);
    let overlap_end = range_end_ad.min(m_end);
    if overlap_start > overlap_end {
        return false;
    }
    if naive_date_to_bs_month(range_start_ad) == Some(m)
        && naive_date_to_bs_month(range_end_ad) == Some(m)
    {
        return true;
    }
    let overlap_days = (overlap_end - overlap_start).num_days() + 1;
    let month_days = (m_end - m_start).num_days() + 1;
    overlap_days * 2 >= month_days
}

#[derive(Debug, Clone, Default)]
pub struct BillDurationCoverage {
    pub explicit_months: BTreeSet<BsMonth>,
    pub expanded_months: BTreeSet<BsMonth>,
    pub date_range_ad: Option<(NaiveDate, NaiveDate)>,
    pub has_explicit_billing_months: bool,
    pub fallback_single_month: Option<BsMonth>,
    pub explicit_fiscal_years: Vec<(i32, i32)>,
}

impl BillDurationCoverage {
    pub fn covers_month(&self, m: BsMonth) -> bool {
        if !self.explicit_months.is_empty() {
            return self.explicit_months.contains(&m);
        }
        if self.expanded_months.contains(&m) {
            return true;
        }
        if let Some((s, e)) = self.date_range_ad {
            if bill_date_range_covers_bs_month(s, e, m, self.has_explicit_billing_months) {
                return true;
            }
            if !self.has_explicit_billing_months && self.expanded_months.is_empty() {
                let mut any_covered = false;
                if let (Some(sm), Some(em)) = (naive_date_to_bs_month(s), naive_date_to_bs_month(e)) {
                    let span = (em.index() - sm.index()).max(0);
                    if span <= 12 {
                        for idx in sm.index()..=em.index() {
                            if bill_date_range_covers_bs_month(s, e, BsMonth::from_index(idx), false) {
                                any_covered = true;
                                break;
                            }
                        }
                        if !any_covered && sm == m {
                            return true;
                        }
                    }
                }
            }
            return false;
        }
        self.expanded_months.is_empty() && self.fallback_single_month == Some(m)
    }

    pub fn covers_fiscal_year(&self, fy: (i32, i32), resolved_bill_fy: Option<(i32, i32)>) -> bool {
        if self.explicit_fiscal_years.contains(&fy) || resolved_bill_fy == Some(fy) {
            return true;
        }
        if let Some((s, e)) = self.date_range_ad {
            if let (Some((fy_s, _)), Some((_, fy_e))) = (
                bs_month_ad_date_range(BsMonth { year: fy.0, month: 4 }),
                bs_month_ad_date_range(BsMonth { year: fy.1, month: 3 }),
            ) {
                let ov_s = s.max(fy_s);
                let ov_e = e.min(fy_e);
                if ov_e >= ov_s && (ov_e - ov_s).num_days() + 1 >= 15 {
                    return true;
                }
            }
        }
        false
    }

    pub fn format_billing_period_display(
        &self,
        is_yearly_only: bool,
        expanded_fy: Option<&str>,
    ) -> Option<String> {
        if !self.explicit_months.is_empty() {
            return Some(
                self.explicit_months
                    .iter()
                    .map(|m| m.format_period_id())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
        if is_yearly_only && self.expanded_months.is_empty() && self.date_range_ad.is_none() {
            if !self.explicit_fiscal_years.is_empty() {
                let (y1, y2) = self.explicit_fiscal_years[0];
                return Some(format!("{y1:04}/{y2:04}"));
            }
            return expanded_fy
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from);
        }

        let mut months = self.expanded_months.clone();
        if let Some((s, e)) = self.date_range_ad {
            if let (Some(sm), Some(em)) = (naive_date_to_bs_month(s), naive_date_to_bs_month(e)) {
                let span = em.index() - sm.index();
                if span > 12 {
                    return Some(format!(
                        "{}..{}",
                        sm.format_period_id(),
                        em.format_period_id()
                    ));
                }
                if span >= 0 {
                    for idx in sm.index()..=em.index() {
                        let m = BsMonth::from_index(idx);
                        if bill_date_range_covers_bs_month(s, e, m, self.has_explicit_billing_months)
                        {
                            months.insert(m);
                        }
                    }
                    if months.is_empty() && !self.has_explicit_billing_months {
                        months.insert(sm);
                    }
                }
            }
        }

        if !months.is_empty() {
            return Some(
                months
                    .iter()
                    .map(|m| m.format_period_id())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
        self.fallback_single_month.map(BsMonth::format_period_id)
    }
}

fn lookup_setting_fiscal_year_code(raw: &str, settings: &[&DatabaseResource]) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    for setting in settings {
        let Some(s_inner) = setting.inner_content.as_ref() else {
            continue;
        };
        if let Some(fy_arr) = s_inner.get("fiscalYears").and_then(Value::as_array) {
            for fy_entry in fy_arr {
                let id_match = fy_entry
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.trim().eq_ignore_ascii_case(trimmed));
                let code_match = fy_entry
                    .get("code")
                    .and_then(Value::as_str)
                    .is_some_and(|c| c.trim().eq_ignore_ascii_case(trimmed));
                if id_match || code_match {
                    if let Some(label) = fy_entry
                        .get("code")
                        .or_else(|| fy_entry.get("name"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        return Some(label.to_string());
                    }
                }
            }
        }
    }
    None
}

fn resolve_history_fiscal_year(
    inner: &Value,
    settings: &[&DatabaseResource],
) -> (String, Option<(i32, i32)>) {
    let raw_opt = inner
        .get("fiscalYear")
        .or_else(|| inner.get("fiscalYearId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(raw) = raw_opt {
        if narayani_date::parse_fiscal_year_start(raw).is_some() {
            return (raw.to_string(), Some(parse_fiscal_year(raw)));
        }
        if let Some(resolved) = lookup_setting_fiscal_year_code(raw, settings) {
            if narayani_date::parse_fiscal_year_start(&resolved).is_some() {
                let fy_pair = parse_fiscal_year(&resolved);
                return (format_expanded_fiscal_year(&resolved), Some(fy_pair));
            }
        }
        return (raw.to_string(), None);
    }

    if let Some(items) = inner.get("items").and_then(Value::as_array) {
        for item in items {
            if let Some(pid) = item.get("periodId").and_then(Value::as_str) {
                if let Some(bs) = parse_bs_month_period_id(pid) {
                    let y = bs.fiscal_year_start().year;
                    return (format!("{y:04}/{:04}", y + 1), Some((y, y + 1)));
                }
            }
        }
    }

    for k in ["periodStart", "billingDate", "paymentDate", "paidAt", "paymentVerifiedAt"] {
        if let Some(raw_d) = inner.get(k).and_then(Value::as_str) {
            if let Some(bs) = parse_date_to_bs_month(raw_d) {
                let y = bs.fiscal_year_start().year;
                return (format!("{y:04}/{:04}", y + 1), Some((y, y + 1)));
            }
        }
    }

    ("2083/84".to_string(), None)
}

pub fn compute_item_duration_coverage(
    inner: &Value,
    item_opt: Option<&Value>,
    settings: &[&DatabaseResource],
) -> BillDurationCoverage {
    let mut cov = BillDurationCoverage::default();

    // 1. Explicit item.periodId
    if let Some(item) = item_opt {
        if let Some(pid) = item
            .get("periodId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let (months, fys) = parse_history_explicit_period_tokens(pid);
            if !months.is_empty() || !fys.is_empty() {
                cov.explicit_months = months;
                cov.explicit_fiscal_years = fys;
                return cov;
            }
        }
    }

    // 2. Counter bill billingMonths
    let billing_months = inner
        .get("billingMonths")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .filter(|&m| (1..=60).contains(&m))
        .map(|m| m as i32);

    if let Some(bm_count) = billing_months {
        cov.has_explicit_billing_months = true;
        if let Some(start_bs) = inner
            .get("periodStart")
            .and_then(Value::as_str)
            .and_then(parse_date_to_bs_month)
        {
            let s_idx = start_bs.index();
            for off in 0..bm_count {
                cov.expanded_months.insert(BsMonth::from_index(s_idx + off));
            }
        } else if let Some(end_bs) = ["periodEnd", "expiryDate", "validUntil"]
            .iter()
            .find_map(|k| inner.get(*k).and_then(Value::as_str).and_then(parse_date_to_bs_month))
        {
            let e_idx = end_bs.index();
            for idx in (e_idx - (bm_count - 1))..=e_idx {
                cov.expanded_months.insert(BsMonth::from_index(idx));
            }
        } else if bm_count >= 12 {
            let (_, fy_pair) = resolve_history_fiscal_year(inner, settings);
            if let Some((fy_start, _)) = fy_pair {
                let s_idx = BsMonth { year: fy_start, month: 4 }.index();
                for off in 0..bm_count.min(60) {
                    cov.expanded_months.insert(BsMonth::from_index(s_idx + off));
                }
            }
        } else if let Some(fb_bs) = ["billingDate", "paymentDate", "paidAt", "paymentVerifiedAt"]
            .iter()
            .find_map(|k| inner.get(*k).and_then(Value::as_str).and_then(parse_date_to_bs_month))
        {
            let s_idx = fb_bs.index();
            for off in 0..bm_count {
                cov.expanded_months.insert(BsMonth::from_index(s_idx + off));
            }
        }
    }

    // 3. Counter bill date range [range_start_ad, range_end_ad]
    let range_end_ad = ["periodEnd", "expiryDate", "validUntil"]
        .iter()
        .find_map(|k| {
            inner
                .get(*k)
                .and_then(Value::as_str)
                .and_then(narayani_date::parse_naive_date_converting_bs_to_ad)
        });
    let range_start_ad = inner
        .get("periodStart")
        .and_then(Value::as_str)
        .and_then(narayani_date::parse_naive_date_converting_bs_to_ad)
        .or_else(|| {
            ["billingDate", "paymentDate", "paidAt", "paymentVerifiedAt"]
                .iter()
                .find_map(|k| {
                    inner
                        .get(*k)
                        .and_then(Value::as_str)
                        .and_then(narayani_date::parse_naive_date_converting_bs_to_ad)
                })
        });

    if let (Some(s), Some(e)) = (range_start_ad, range_end_ad) {
        if e >= s {
            cov.date_range_ad = Some((s, e));
        }
    }

    // 4. Fallback single month
    if cov.expanded_months.is_empty() && cov.date_range_ad.is_none() {
        cov.fallback_single_month = [
            "periodStart",
            "billingDate",
            "paymentDate",
            "paidAt",
            "paymentVerifiedAt",
        ]
        .iter()
        .find_map(|k| inner.get(*k).and_then(Value::as_str).and_then(parse_date_to_bs_month));
    }

    cov
}

fn is_monthly_sadahitkosh_title(title: &str) -> bool {
    let lc = title.trim().to_ascii_lowercase();
    lc.contains("sadahit")
        || title.contains("सदहित")
        || title.contains("सादाहित")
        || title.contains("मासिक")
        || lc.contains("monthly")
}

fn is_yearly_membership_title(title: &str) -> bool {
    let lc = title.trim().to_ascii_lowercase();
    title.contains("सदस्यता")
        || lc.contains("membership")
        || title.contains("नविकरण")
        || title.contains("नवीकरण")
        || lc.contains("renewal")
}

fn is_unrelated_non_lodbod_fee_title(title: &str) -> bool {
    if is_monthly_sadahitkosh_title(title) || is_yearly_membership_title(title) {
        return false;
    }
    let lc = title.trim().to_ascii_lowercase();
    title.contains("बिमा")
        || title.contains("बीमा")
        || lc.contains("insurance")
        || title.contains("दुर्घटना")
        || lc.contains("accident")
        || title.contains("जरिवाना")
        || lc.contains("fine")
        || lc.contains("penalty")
        || title.contains("दण्ड")
        || title.contains("सिफारिस")
        || lc.contains("recommendation")
        || title.contains("नामसारी")
        || lc.contains("transfer")
        || title.contains("दर्ता")
        || lc.contains("registration")
}

pub fn resolve_rule_fee_head_id(
    rule_id: &str,
    billing_rules: &[&DatabaseResource],
) -> Option<String> {
    let target_norm = normalize_rule_id(rule_id);
    if target_norm.is_empty() {
        return None;
    }
    for rule in billing_rules {
        let Some(inner) = rule.inner_content.as_ref() else {
            continue;
        };
        let mut id_matched = rule
            .id
            .is_some_and(|id| normalize_rule_id(&id.to_string()) == target_norm);
        if !id_matched {
            for k in ["id", "ruleId", "billingRuleId"] {
                if let Some(val) = inner.get(k) {
                    let s = extract_value_str_or_int(val);
                    if !s.is_empty() && normalize_rule_id(&s) == target_norm {
                        id_matched = true;
                        break;
                    }
                }
            }
        }
        if !id_matched {
            continue;
        }
        for k in ["feeHeadId", "fee_head_id"] {
            if let Some(val) = inner.get(k) {
                let s = extract_value_str_or_int(val);
                if !s.is_empty() {
                    return Some(s);
                }
            }
        }
        if let Some(fh_val) = inner.get("feeHead").and_then(|fh| fh.get("id")) {
            let s = extract_value_str_or_int(fh_val);
            if !s.is_empty() {
                return Some(s);
            }
        }
    }
    None
}

#[derive(Debug, Clone, Default)]
pub struct LodbodFeeMatchConfig {
    pub monthly_rule_ids: HashSet<String>,
    pub monthly_fee_head_ids: HashSet<String>,
    pub yearly_membership_rule_ids: HashSet<String>,
    pub yearly_membership_fee_head_ids: HashSet<String>,
}

impl LodbodFeeMatchConfig {
    pub fn from_resources(
        settings: &[&DatabaseResource],
        billing_rules: &[&DatabaseResource],
        target_branch: Option<&str>,
    ) -> Self {
        let mut cfg = Self::default();
        let target_trimmed = target_branch.map(str::trim).filter(|s| !s.is_empty());

        let scoped_settings: Vec<&DatabaseResource> = if let Some(tb) = target_trimmed {
            let filtered: Vec<&DatabaseResource> = settings
                .iter()
                .copied()
                .filter(|s| {
                    let b = s
                        .sangh_branch
                        .as_deref()
                        .or_else(|| {
                            s.inner_content
                                .as_ref()
                                .and_then(|i| i.get("sanghBranch").and_then(Value::as_str))
                        });
                    b.is_some_and(|sb| branch_matches(sb, tb))
                })
                .collect();
            if filtered.is_empty() {
                settings.to_vec()
            } else {
                filtered
            }
        } else {
            settings.to_vec()
        };

        if let Some(app_settings) = narayani_settings::load_settings_from_resources(scoped_settings) {
            if let Some(ref rid) = app_settings.billing.arrears.monthly_paid.billing_rule_id {
                let norm = normalize_rule_id(rid);
                if !norm.is_empty() {
                    cfg.monthly_rule_ids.insert(norm);
                }
                if let Some(fhid) = resolve_rule_fee_head_id(rid, billing_rules) {
                    let fh_norm = normalize_rule_id(&fhid);
                    if !fh_norm.is_empty() {
                        cfg.monthly_fee_head_ids.insert(fh_norm);
                    }
                }
            }
            if let Some(ref fhid) = app_settings.billing.arrears.monthly_paid.fee_head_id {
                let norm = normalize_rule_id(fhid);
                if !norm.is_empty() {
                    cfg.monthly_fee_head_ids.insert(norm);
                }
            }
            if let Some(ref rid) = app_settings.billing.arrears.paid_expired.billing_rule_id {
                let norm = normalize_rule_id(rid);
                if !norm.is_empty() {
                    // Only treat paidExpired ruleId as yearly membership if it is not explicitly unrelated
                    let rule_name = billing_rules.iter().find_map(|r| {
                        let inner = r.inner_content.as_ref()?;
                        let matches_id = r
                            .id
                            .is_some_and(|id| normalize_rule_id(&id.to_string()) == norm)
                            || inner
                                .get("id")
                                .map(extract_value_str_or_int)
                                .is_some_and(|s| !s.is_empty() && normalize_rule_id(&s) == norm);
                        if matches_id {
                            inner
                                .get("name")
                                .or_else(|| inner.get("title"))
                                .and_then(Value::as_str)
                        } else {
                            None
                        }
                    });
                    if !rule_name.is_some_and(is_unrelated_non_lodbod_fee_title) {
                        cfg.yearly_membership_rule_ids.insert(norm);
                        if let Some(fhid) = resolve_rule_fee_head_id(rid, billing_rules) {
                            let fh_norm = normalize_rule_id(&fhid);
                            if !fh_norm.is_empty() {
                                cfg.yearly_membership_fee_head_ids.insert(fh_norm);
                            }
                        }
                    }
                }
            }
        }

        for rule in billing_rules {
            let Some(inner) = rule.inner_content.as_ref() else {
                continue;
            };
            if let Some(status) = inner.get("status").and_then(Value::as_str) {
                let st = status.trim();
                if st.eq_ignore_ascii_case("INACTIVE")
                    || st.eq_ignore_ascii_case("DELETED")
                    || st.eq_ignore_ascii_case("DISABLED")
                    || st.eq_ignore_ascii_case("ARCHIVED")
                {
                    continue;
                }
            }
            if let Some(tb) = target_trimmed {
                let mut r_branches = Vec::new();
                if let Some(sb) = rule.sangh_branch.as_deref() {
                    for part in sb.split(',') {
                        push_unique_branch(&mut r_branches, part);
                    }
                }
                for key in ["sanghBranch", "SanghBranch", "sanghBranches"] {
                    collect_branch_values(inner.get(key), &mut r_branches);
                }
                if !r_branches.is_empty()
                    && !r_branches.iter().any(|rb| branch_matches(rb, tb))
                {
                    continue;
                }
            }

            let rule_title = inner
                .get("name")
                .or_else(|| inner.get("title"))
                .and_then(Value::as_str)
                .or_else(|| {
                    inner
                        .get("feeHead")
                        .and_then(|fh| fh.get("name"))
                        .and_then(Value::as_str)
                })
                .unwrap_or_default();

            let period_is_monthly = ["billingPeriodType", "frequency", "periodType", "interval"]
                .iter()
                .any(|k| {
                    inner.get(*k).and_then(Value::as_str).is_some_and(|v| {
                        let up = v.trim().to_ascii_uppercase();
                        up == "MONTH" || up == "MONTHLY"
                    })
                });

            let is_monthly_rule = (period_is_monthly || is_monthly_sadahitkosh_title(rule_title))
                && !is_unrelated_non_lodbod_fee_title(rule_title);
            let is_yearly_rule = !is_monthly_sadahitkosh_title(rule_title)
                && is_yearly_membership_title(rule_title);

            if !is_monthly_rule && !is_yearly_rule {
                continue;
            }

            let mut rule_id_norms = Vec::new();
            if let Some(id) = rule.id {
                let n = normalize_rule_id(&id.to_string());
                if !n.is_empty() {
                    rule_id_norms.push(n);
                }
            }
            for k in ["id", "ruleId", "billingRuleId"] {
                if let Some(val) = inner.get(k) {
                    let s = extract_value_str_or_int(val);
                    if !s.is_empty() {
                        let n = normalize_rule_id(&s);
                        if !n.is_empty() {
                            rule_id_norms.push(n);
                        }
                    }
                }
            }

            let mut fh_norms = Vec::new();
            for k in ["feeHeadId", "fee_head_id"] {
                if let Some(val) = inner.get(k) {
                    let s = extract_value_str_or_int(val);
                    if !s.is_empty() {
                        let n = normalize_rule_id(&s);
                        if !n.is_empty() {
                            fh_norms.push(n);
                        }
                    }
                }
            }
            if let Some(val) = inner.get("feeHead").and_then(|fh| fh.get("id")) {
                let s = extract_value_str_or_int(val);
                if !s.is_empty() {
                    let n = normalize_rule_id(&s);
                    if !n.is_empty() {
                        fh_norms.push(n);
                    }
                }
            }

            if is_monthly_rule {
                cfg.monthly_rule_ids.extend(rule_id_norms.iter().cloned());
                cfg.monthly_fee_head_ids.extend(fh_norms.iter().cloned());
            }
            if is_yearly_rule {
                cfg.yearly_membership_rule_ids.extend(rule_id_norms);
                cfg.yearly_membership_fee_head_ids.extend(fh_norms);
            }
        }

        cfg
    }

    fn item_matches_configured_monthly(
        &self,
        rule_id: &str,
        fee_head_id: &str,
        billing_rules: &[&DatabaseResource],
    ) -> bool {
        if !rule_id.is_empty() {
            let rn = normalize_rule_id(rule_id);
            if self.monthly_rule_ids.contains(&rn) {
                return true;
            }
            if let Some(resolved_fh) = resolve_rule_fee_head_id(rule_id, billing_rules) {
                if self
                    .monthly_fee_head_ids
                    .contains(&normalize_rule_id(&resolved_fh))
                {
                    return true;
                }
            }
        }
        if !fee_head_id.is_empty()
            && self
                .monthly_fee_head_ids
                .contains(&normalize_rule_id(fee_head_id))
        {
            return true;
        }
        false
    }

    fn bill_has_specific_monthly_item(
        &self,
        items: &[Value],
        billing_rules: &[&DatabaseResource],
    ) -> bool {
        items.iter().any(|item| {
            let title = item
                .get("title")
                .or_else(|| item.get("feeTitle"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            if is_unrelated_non_lodbod_fee_title(title) {
                return false;
            }
            let rule_id = ["ruleId", "billingRuleId", "feeId"]
                .iter()
                .find_map(|k| item.get(*k).map(extract_value_str_or_int).filter(|s| !s.is_empty()))
                .unwrap_or_default();
            let fee_head_id = ["feeHeadId", "fee_head_id"]
                .iter()
                .find_map(|k| item.get(*k).map(extract_value_str_or_int).filter(|s| !s.is_empty()))
                .unwrap_or_default();
            let is_explicit_fee_01 = !rule_id.is_empty() && normalize_rule_id(&rule_id) == "1";
            is_explicit_fee_01
                || is_monthly_sadahitkosh_title(title)
                || self.item_matches_configured_monthly(&rule_id, &fee_head_id, billing_rules)
        })
    }

    pub fn item_matches_monthly_fee(
        &self,
        bill_inner: &Value,
        item: &Value,
        billing_rules: &[&DatabaseResource],
        bill_has_specific_monthly: bool,
    ) -> bool {
        let title = item
            .get("title")
            .or_else(|| item.get("feeTitle"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if is_unrelated_non_lodbod_fee_title(title) {
            return false;
        }
        let rule_id = ["ruleId", "billingRuleId", "feeId"]
            .iter()
            .find_map(|k| item.get(*k).map(extract_value_str_or_int).filter(|s| !s.is_empty()))
            .unwrap_or_default();
        let fee_head_id = ["feeHeadId", "fee_head_id"]
            .iter()
            .find_map(|k| item.get(*k).map(extract_value_str_or_int).filter(|s| !s.is_empty()))
            .unwrap_or_default();

        let matches_configured =
            self.item_matches_configured_monthly(&rule_id, &fee_head_id, billing_rules);
        let is_explicit_fee_01 = !rule_id.is_empty() && normalize_rule_id(&rule_id) == "1";
        if is_explicit_fee_01 || is_monthly_sadahitkosh_title(title) || matches_configured {
            return true;
        }
        if bill_has_specific_monthly {
            return false;
        }

        let has_explicit_monthly_period_id = item
            .get("periodId")
            .and_then(Value::as_str)
            .and_then(parse_bs_month_period_id)
            .is_some();
        let billing_months = bill_inner
            .get("billingMonths")
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .filter(|&m| m > 0);
        let billing_type_monthly = bill_inner
            .get("billingType")
            .and_then(Value::as_str)
            .is_some_and(|bt| bt.trim().eq_ignore_ascii_case("MONTHLY"));

        if is_yearly_membership_title(title)
            && !has_explicit_monthly_period_id
            && billing_months.is_none()
            && !billing_type_monthly
        {
            return false;
        }

        has_explicit_monthly_period_id || billing_months.is_some() || billing_type_monthly
    }

    pub fn item_matches_yearly_membership(
        &self,
        item: &Value,
        billing_rules: &[&DatabaseResource],
    ) -> bool {
        let title = item
            .get("title")
            .or_else(|| item.get("feeTitle"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if is_unrelated_non_lodbod_fee_title(title) || is_monthly_sadahitkosh_title(title) {
            return false;
        }
        let rule_id = ["ruleId", "billingRuleId", "feeId"]
            .iter()
            .find_map(|k| item.get(*k).map(extract_value_str_or_int).filter(|s| !s.is_empty()))
            .unwrap_or_default();
        if !rule_id.is_empty()
            && normalize_rule_id(&rule_id) == "1"
            && item
                .get("periodId")
                .and_then(Value::as_str)
                .and_then(parse_bs_month_period_id)
                .is_some()
        {
            return false;
        }
        let fee_head_id = ["feeHeadId", "fee_head_id"]
            .iter()
            .find_map(|k| item.get(*k).map(extract_value_str_or_int).filter(|s| !s.is_empty()))
            .unwrap_or_default();

        let is_explicit_fee_02 = !rule_id.is_empty() && normalize_rule_id(&rule_id) == "2";
        let matches_configured = (!rule_id.is_empty()
            && (self
                .yearly_membership_rule_ids
                .contains(&normalize_rule_id(&rule_id))
                || resolve_rule_fee_head_id(&rule_id, billing_rules).is_some_and(|rf| {
                    self.yearly_membership_fee_head_ids
                        .contains(&normalize_rule_id(&rf))
                })))
            || (!fee_head_id.is_empty()
                && self
                    .yearly_membership_fee_head_ids
                    .contains(&normalize_rule_id(&fee_head_id)));

        is_explicit_fee_02 || is_yearly_membership_title(title) || matches_configured
    }
}

fn extract_canonical_plate_from_raw(raw: &str) -> Option<String> {
    let ascii = narayani_core::normalize_ascii_digits(raw.trim());
    narayani_plate::canonical_normalized_key(&ascii)
}

pub fn validate_monthly_payment_sequence<'a, I>(
    candidate_inner: &Value,
    existing_bills: I,
    history_vehicle_ids: &HashSet<String>,
    history_norm_plates: &HashSet<String>,
) -> Result<(), Vec<PaymentSequenceViolation>>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    validate_monthly_payment_sequence_with_context(
        candidate_inner,
        existing_bills,
        history_vehicle_ids,
        history_norm_plates,
        &[],
        &[],
    )
}

pub fn validate_monthly_payment_sequence_with_context<'a, I>(
    candidate_inner: &Value,
    existing_bills: I,
    history_vehicle_ids: &HashSet<String>,
    history_norm_plates: &HashSet<String>,
    settings: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
) -> Result<(), Vec<PaymentSequenceViolation>>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let requested_by_fee = extract_bill_monthly_periods_by_fee(candidate_inner, false);
    if requested_by_fee.is_empty() {
        return Ok(());
    }

    let (cand_vid, cand_vnorm) = extract_bill_vehicle_identity(candidate_inner);
    let cand_vnorm_ascii = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(&cand_vnorm));
    let cand_canon = extract_bill_vehicle_raw_number(candidate_inner)
        .and_then(|s| extract_canonical_plate_from_raw(&s))
        .or_else(|| extract_canonical_plate_from_raw(&cand_vnorm_ascii));

    let mut all_vids: HashSet<String> = history_vehicle_ids
        .iter()
        .map(|s| narayani_core::normalize_ascii_digits(s.trim()).to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if !cand_vid.is_empty() {
        all_vids.insert(narayani_core::normalize_ascii_digits(&cand_vid).to_ascii_lowercase());
    }

    let mut verified_hist_plates: HashSet<String> = HashSet::new();
    let mut all_plates: HashSet<String> = HashSet::new();
    for p in history_norm_plates {
        let ascii = narayani_core::normalize_ascii_digits(p.trim());
        let norm = normalize_vehicle_number(&ascii);
        if !norm.is_empty() {
            all_plates.insert(norm.clone());
            if norm != cand_vnorm_ascii {
                verified_hist_plates.insert(norm);
            }
        }
        if let Some(canon) = extract_canonical_plate_from_raw(&ascii) {
            all_plates.insert(canon.clone());
            if cand_canon.as_deref() != Some(canon.as_str()) {
                verified_hist_plates.insert(canon);
            }
        }
    }
    if !cand_vnorm_ascii.is_empty() {
        all_plates.insert(cand_vnorm_ascii);
    }
    if let Some(canon) = cand_canon {
        all_plates.insert(canon);
    }

    let cand_branch = extract_bill_sangh_branch(candidate_inner);
    let fee_cfg = LodbodFeeMatchConfig::from_resources(
        settings,
        billing_rules,
        cand_branch.as_deref(),
    );

    let mut paid_coverages_by_fee: BTreeMap<String, Vec<BillDurationCoverage>> = BTreeMap::new();
    for bill in existing_bills {
        let Some(inner) = bill.inner_content.as_ref() else {
            continue;
        };
        if narayani_core::is_bill_ignored(inner) {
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

        let (e_vid, e_vnorm) = extract_bill_vehicle_identity(inner);
        let e_vid_lc = narayani_core::normalize_ascii_digits(&e_vid).to_ascii_lowercase();
        let e_vnorm_ascii = normalize_vehicle_number(&narayani_core::normalize_ascii_digits(&e_vnorm));
        let e_canon = extract_bill_vehicle_raw_number(inner)
            .and_then(|s| extract_canonical_plate_from_raw(&s))
            .or_else(|| extract_canonical_plate_from_raw(&e_vnorm_ascii));

        // Item 9: When both candidate and existing bill have non-empty VehicleIds and they differ,
        // do NOT collide solely on a reused current plate; still allow matching a distinct prior plate
        // explicitly linked by this vehicle's own VehicleHistoryResource chain.
        let cand_vid_lc = narayani_core::normalize_ascii_digits(&cand_vid).to_ascii_lowercase();
        let matched_verified_hist_plate = (!e_vnorm_ascii.is_empty()
            && verified_hist_plates.contains(&e_vnorm_ascii))
            || e_canon
                .as_ref()
                .is_some_and(|c| verified_hist_plates.contains(c));
        let same_vehicle = if !cand_vid_lc.is_empty() && !e_vid_lc.is_empty() {
            cand_vid_lc == e_vid_lc || all_vids.contains(&e_vid_lc) || matched_verified_hist_plate
        } else {
            (!e_vid_lc.is_empty() && all_vids.contains(&e_vid_lc))
                || (!e_vnorm_ascii.is_empty() && all_plates.contains(&e_vnorm_ascii))
                || e_canon.as_ref().is_some_and(|c| all_plates.contains(c))
        };
        if !same_vehicle {
            continue;
        }

        if let Some(items) = inner.get("items").and_then(Value::as_array) {
            if !items.is_empty() {
                let bill_has_specific_monthly =
                    fee_cfg.bill_has_specific_monthly_item(items, billing_rules);
                for item in items {
                    let is_monthly = fee_cfg.item_matches_monthly_fee(
                        inner,
                        item,
                        billing_rules,
                        bill_has_specific_monthly,
                    );
                    if !is_monthly {
                        continue;
                    }
                    let cov = compute_item_duration_coverage(inner, Some(item), settings);
                    let fkey = extract_monthly_fee_group_key(item);
                    paid_coverages_by_fee
                        .entry(fkey.clone())
                        .or_default()
                        .push(cov.clone());
                    if fkey != "1" {
                        paid_coverages_by_fee
                            .entry("1".to_string())
                            .or_default()
                            .push(cov);
                    }
                }
                continue;
            }
        }

        let cov = compute_item_duration_coverage(inner, None, settings);
        let btype = inner
            .get("billingType")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        if cov.has_explicit_billing_months
            || btype.eq_ignore_ascii_case("MONTHLY")
            || (cov.date_range_ad.is_some() && !btype.eq_ignore_ascii_case("MEMBERSHIP"))
        {
            paid_coverages_by_fee
                .entry("MONTHLY".to_string())
                .or_default()
                .push(cov.clone());
            paid_coverages_by_fee
                .entry("1".to_string())
                .or_default()
                .push(cov);
        }
    }

    let mut violations = Vec::new();
    for (fee_key, requested_months) in requested_by_fee {
        let (Some(&min_req), Some(&max_req)) =
            (requested_months.iter().next(), requested_months.iter().next_back())
        else {
            continue;
        };
        let paid_covs = paid_coverages_by_fee.get(&fee_key);
        let fy_start = min_req.fiscal_year_start();

        let earliest_paid_in_covs = paid_covs.and_then(|covs| {
            covs.iter()
                .filter_map(|c| {
                    c.explicit_months
                        .iter()
                        .next()
                        .copied()
                        .or_else(|| c.expanded_months.iter().next().copied())
                        .or_else(|| c.date_range_ad.and_then(|(s, _)| naive_date_to_bs_month(s)))
                        .or(c.fallback_single_month)
                })
                .min()
        });
        let anchor = match earliest_paid_in_covs {
            Some(earliest_paid) if earliest_paid < fy_start => {
                let min_allowed_idx = min_req.index() - 120;
                if earliest_paid.index() < min_allowed_idx {
                    fy_start
                } else {
                    earliest_paid
                }
            }
            _ => fy_start,
        };

        let mut missing_periods = Vec::new();
        for idx in anchor.index()..max_req.index() {
            let m = BsMonth::from_index(idx);
            let is_paid = paid_covs.is_some_and(|covs| covs.iter().any(|c| c.covers_month(m)));
            if !is_paid && !requested_months.contains(&m) {
                missing_periods.push(format!("{} ({} {})", m.format_period_id(), m.year, m.month_name()));
            }
        }

        if !missing_periods.is_empty() {
            violations.push(PaymentSequenceViolation {
                fee_key,
                missing_periods,
                requested_periods: requested_months
                    .into_iter()
                    .map(BsMonth::format_period_id)
                    .collect(),
            });
        }
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

fn extract_bill_vehicle_raw_number(inner: &Value) -> Option<String> {
    let (_, raw) = narayani_core::extract_bill_vehicle(inner);
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_bill(id: Option<i32>, inner: Value, sangh_branch: Option<&str>) -> DatabaseResource {
        DatabaseResource {
            id,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(inner),
            external_content: None,
            sangh_branch: sangh_branch.map(String::from),
        }
    }

    #[test]
    fn test_format_expanded_fiscal_year_and_setting_resolution() {
        assert_eq!(format_expanded_fiscal_year("2082/83"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2082-83"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2082/2083"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2082"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("२०८२/८३"), "2082/2083");
        assert_eq!(format_expanded_fiscal_year("2099/00"), "2099/2100");
        assert_eq!(format_expanded_fiscal_year(""), "");

        let fy_setting = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "fiscal-year-management",
                "fiscalYears": [
                    { "id": "uuid-82-83", "code": "2082/83", "name": "2082/83" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let settings = [&fy_setting];

        // SettingResource UUID lookup
        assert_eq!(
            resolve_expanded_fiscal_year_for_bill(
                &serde_json::json!({ "fiscalYearId": "uuid-82-83" }),
                &settings
            ),
            "2082/2083"
        );
        // Direct fiscalYear
        assert_eq!(
            resolve_expanded_fiscal_year_for_bill(
                &serde_json::json!({ "fiscalYear": "2083/84" }),
                &settings
            ),
            "2083/2084"
        );
        // Item periodId fallback (2083-01 belongs to 2082/2083 FY!)
        assert_eq!(
            resolve_expanded_fiscal_year_for_bill(
                &serde_json::json!({ "items": [{ "periodId": "2083-01" }] }),
                &settings
            ),
            "2082/2083"
        );
        // Date fallback (2026-10-28 -> BS 2083-07 -> FY 2083/2084)
        assert_eq!(
            resolve_expanded_fiscal_year_for_bill(
                &serde_json::json!({ "billingDate": "2026-10-28" }),
                &settings
            ),
            "2083/2084"
        );
    }

    #[test]
    fn test_bs_month_and_date_parsers() {
        assert_eq!(
            parse_bs_month_period_id("2083-04"),
            Some(BsMonth { year: 2083, month: 4 })
        );
        assert_eq!(
            parse_bs_month_period_id("२०८३-०९"),
            Some(BsMonth { year: 2083, month: 9 })
        );
        assert_eq!(parse_bs_month_period_id("2083/84"), None);
        assert_eq!(parse_bs_month_period_id("2083-13"), None);
        assert_eq!(parse_bs_month_period_id("1999-04"), None);

        assert_eq!(
            parse_date_to_bs_month("2083-04-01"),
            Some(BsMonth { year: 2083, month: 4 })
        );
        assert_eq!(
            parse_date_to_bs_month("2026-08-01"),
            Some(BsMonth { year: 2083, month: 4 })
        );
        assert_eq!(
            parse_date_to_bs_month("2025-08-01"),
            Some(BsMonth { year: 2082, month: 4 })
        );
        assert_eq!(parse_date_to_bs_month("not-a-date"), None);

        let baisakh = BsMonth { year: 2083, month: 1 };
        assert_eq!(baisakh.fiscal_year_start(), BsMonth { year: 2082, month: 4 });
        assert_eq!(baisakh.month_name(), "Baisakh");
    }

    #[test]
    fn test_build_aggregated_lodbod_payment_webhook_all_db_shapes() {
        let fy_setting = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "fiscal-year-management",
                "fiscalYears": [{ "id": "fy-82", "code": "2082/83", "name": "2082/83" }]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let settings = [&fy_setting];

        // Canonical CASH bill
        let canonical = make_bill(
            Some(176),
            serde_json::json!({
                "sanghBranch": "lodbod",
                "billingDate": "2026-10-28",
                "periodEnd": "2026-10-31",
                "fiscalYear": "2082/83",
                "receiptNumber": "MAIN.215",
                "paymentMethod": "CASH",
                "status": "PAID",
                "total": 2000.0,
                "vehicle": { "id": "35997", "vehicleNumber": "Ga Pra-23-45-GA-3320" },
                "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-04" }]
            }),
            Some("lodbod"),
        );
        let p = build_aggregated_lodbod_payment_webhook(&canonical, LODBOD_EVENT_PAYMENT_RECORDED, &settings);
        assert_eq!(p.event_type, "BILLING_PAYMENT_RECORDED");
        assert_eq!(p.sthaniya_branch, "lodbod");
        assert_eq!(p.billing_id, "BILL-176");
        assert_eq!(p.fiscal_year, "2082/2083");
        assert_eq!(p.billing_period, "2082-04");
        assert_eq!(p.amount, "2000.00");
        assert_eq!(p.due_date.as_deref(), Some("2026-10-31"));
        assert_eq!(p.receipt_url, None);
        assert_eq!(p.lodbod_payment_reference_id, None);
        assert_eq!(p.transaction_id, None);
        assert!(p.items.is_empty());

        // Multi-item sorted period deduplication + yearly FY combined + UUID fiscal year + BILLING_PAYMENT_CHANGED
        let multi = make_bill(
            Some(200),
            serde_json::json!({
                "SanghBranch": "Other Branch",
                "paymentVerifiedAt": "2026-11-10T10:00:00+05:45",
                "periodEnd": "2026-12-15T00:00:00+05:45",
                "fiscalYearId": "fy-82",
                "paymentMethod": "eSewa",
                "status": "AMENDED",
                "receiptUrl": "/files/receipt-200.pdf",
                "lodbodPaymentReferenceId": "LB-9",
                "esewaTransactionId": "ESW-9",
                "vehicle": { "id": 36000, "vehicleNumber": "NA-1-KHA-1000" },
                "items": [
                    { "title": "Monthly", "amount": 2000.0, "ruleId": "1", "periodId": "२०८२-०६" },
                    { "title": "Monthly", "amount": 2000.0, "ruleId": "1", "periodId": "2082-04" },
                    { "title": "Annual", "amount": 500.0, "feeHeadId": "2" }
                ]
            }),
            None,
        );
        let pm = build_aggregated_lodbod_payment_webhook(&multi, LODBOD_EVENT_PAYMENT_CHANGED, &settings);
        assert_eq!(pm.event_type, "BILLING_PAYMENT_CHANGED");
        assert_eq!(pm.sthaniya_branch, "Other Branch");
        assert_eq!(pm.fee_id, "FEE-01,FEE-02");
        assert_eq!(pm.fee_title, "Monthly, Annual");
        assert_eq!(pm.billing_period, "2082-04, 2082-06, 2082/2083");
        assert_eq!(pm.amount, "4500.00");
        assert_eq!(pm.payment_date, "2026-11-10");
        assert_eq!(pm.due_date.as_deref(), Some("2026-12-15"));
        assert_eq!(pm.payment_status, "AMENDED");
        assert_eq!(pm.lodbod_payment_reference_id.as_deref(), Some("LB-9"));
        assert_eq!(pm.transaction_id.as_deref(), Some("ESW-9"));
        assert!(pm.receipt_url.as_deref().is_some_and(|u| u.ends_with("/files/receipt-200.pdf")));
        assert_eq!(pm.items.len(), 3);
        assert_eq!(pm.items[2].billing_period, "2082/2083");
        assert_eq!(pm.items[2].amount, "500.00");

        // Sparse DB sample with no periodEnd -> due_date None
        let sparse = make_bill(
            Some(12),
            serde_json::json!({
                "periodStart": "2025-08-01",
                "total": "1000",
                "vehicleId": "VH-S",
                "vehicleNumber": "BA-1-KA-1"
            }),
            None,
        );
        let ps = build_aggregated_lodbod_payment_webhook(&sparse, LODBOD_EVENT_PAYMENT_RECORDED, &settings);
        assert_eq!(ps.due_date, None);
        assert_eq!(ps.fiscal_year, "2082/2083");
        assert_eq!(ps.billing_period, "2082-04");
        assert_eq!(ps.amount, "1000.00");
        assert_eq!(ps.receipt_number, "BILL-12");
    }

    #[test]
    fn test_validate_monthly_payment_sequence_comprehensive() {
        let empty_vids: HashSet<String> = HashSet::new();
        let empty_plates: HashSet<String> = HashSet::new();

        let item = |p: &str| serde_json::json!({ "title": "Monthly", "amount": 2000.0, "ruleId": "FEE-01", "periodId": p });
        let cand = |periods: &[&str], branch: &str, vnum: &str| {
            serde_json::json!({
                "sanghBranch": branch,
                "vehicle": { "id": "VH-1", "vehicleNumber": vnum },
                "items": periods.iter().map(|p| item(p)).collect::<Vec<_>>()
            })
        };

        // 1. Fresh vehicle skipping Shrawan..Mangsir blocked
        let err = validate_monthly_payment_sequence(
            &cand(&["2083-09", "2083-10"], "Branch A", "BA-1-KA-100"),
            [],
            &empty_vids,
            &empty_plates,
        )
        .unwrap_err();
        assert_eq!(err[0].fee_key, "1");
        assert_eq!(err[0].missing_periods.len(), 5);

        // 2. Internal gap blocked ([2083-04, 2083-06] missing 2083-05)
        let err_gap = validate_monthly_payment_sequence(
            &cand(&["2083-04", "2083-06"], "Branch A", "BA-1-KA-100"),
            [],
            &empty_vids,
            &empty_plates,
        )
        .unwrap_err();
        assert_eq!(err_gap[0].missing_periods, vec!["2083-05 (2083 Bhadra)"]);

        // 3. Ignored bills (DELETED, AMENDED, ROLLED_BACK) do NOT satisfy earlier months
        let deleted_bill = make_bill(
            Some(1),
            serde_json::json!({
                "status": "DELETED",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "VH-1", "vehicleNumber": "BA-1-KA-100" },
                "items": [item("2083-04")]
            }),
            Some("Branch A"),
        );
        let amended_bill = make_bill(
            Some(2),
            serde_json::json!({
                "status": "AMENDED",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "VH-1", "vehicleNumber": "BA-1-KA-100" },
                "items": [item("2083-04")]
            }),
            Some("Branch A"),
        );
        let rolled_bill = make_bill(
            Some(3),
            serde_json::json!({
                "status": "ROLLED_BACK",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "VH-1", "vehicleNumber": "BA-1-KA-100" },
                "items": [item("2083-04")]
            }),
            Some("Branch A"),
        );
        assert!(validate_monthly_payment_sequence(
            &cand(&["2083-05"], "Branch A", "BA-1-KA-100"),
            [&deleted_bill, &amended_bill, &rolled_bill],
            &empty_vids,
            &empty_plates,
        )
        .is_err());

        // 4. Paid bill in prior plate linked via history satisfies 2083-04 in same branch, not other branch
        let paid_old_plate = make_bill(
            Some(4),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "VH-OLD", "vehicleNumber": "NA-1-KA-100" },
                "items": [item("2083-04")]
            }),
            Some("Branch A"),
        );
        let hist_vids: HashSet<String> = ["vh-old".to_string(), "vh-1".to_string()].into_iter().collect();
        let hist_plates: HashSet<String> = ["na1ka100".to_string(), "ba1ka100".to_string()].into_iter().collect();
        assert!(validate_monthly_payment_sequence(
            &cand(&["2083-05"], "Branch A", "BA-1-KA-100"),
            [&paid_old_plate],
            &hist_vids,
            &hist_plates,
        )
        .is_ok());
        assert!(validate_monthly_payment_sequence(
            &cand(&["2083-05"], "Branch B", "BA-1-KA-100"),
            [&paid_old_plate],
            &hist_vids,
            &hist_plates,
        )
        .is_err());

        // 5. Cross-FY gap: paying 2082-04..2082-12 without 2083-01..2083-03 blocks 2083-04
        let items_9m: Vec<Value> = [
            "2082-04", "2082-05", "2082-06", "2082-07", "2082-08", "2082-09", "2082-10", "2082-11",
            "2082-12",
        ]
        .iter()
        .map(|p| item(p))
        .collect();
        let paid_2082_9m = make_bill(
            Some(5),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "VH-1", "vehicleNumber": "BA-1-KA-100" },
                "items": items_9m
            }),
            Some("Branch A"),
        );
        let err_xfy = validate_monthly_payment_sequence(
            &cand(&["2083-04"], "Branch A", "BA-1-KA-100"),
            [&paid_2082_9m],
            &empty_vids,
            &empty_plates,
        )
        .unwrap_err();
        assert_eq!(err_xfy[0].missing_periods.len(), 3);

        // 6. Counter periodStart + billingMonths: 12-month annual exempt as candidate & satisfies all 12 months
        let annual_12m = serde_json::json!({
            "sanghBranch": "Branch A",
            "periodStart": "2082-04-01",
            "billingMonths": 12,
            "vehicle": { "id": "VH-1", "vehicleNumber": "BA-1-KA-100" },
            "items": [{ "title": "Monthly", "amount": 24000.0, "ruleId": "FEE-01" }]
        });
        assert!(validate_monthly_payment_sequence(&annual_12m, [], &empty_vids, &empty_plates).is_ok());

        let paid_full_12m = make_bill(Some(6), annual_12m, Some("Branch A"));
        let counter_next_month = serde_json::json!({
            "sanghBranch": "Branch A",
            "periodStart": "2083-04-01",
            "billingMonths": 2,
            "vehicle": { "id": "VH-1", "vehicleNumber": "BA-1-KA-100" },
            "items": [{ "title": "Monthly", "amount": 4000.0, "ruleId": "FEE-01" }]
        });
        assert!(validate_monthly_payment_sequence(&counter_next_month, [&paid_full_12m], &empty_vids, &empty_plates).is_ok());
    }

    #[test]
    fn test_build_payment_history_and_applicable_fees_duration_edge_cases() {
        let setting_arrears = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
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
        };
        let rule_45 = DatabaseResource {
            id: Some(45),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(serde_json::json!({
                "id": "45",
                "name": "सदहितकोष मासिक शुल्क",
                "feeHeadId": "148",
                "billingPeriodType": "MONTH",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        let settings = [&setting_arrears];
        let rules = [&rule_45];
        let empty_vids = HashSet::new();
        let empty_plates = HashSet::new();

        // 1. User reported mix: unrelated accident insurance + yearly membership + online Lodbod 2082-04
        let bills_user_case = vec![
            make_bill(
                Some(37),
                serde_json::json!({
                    "receiptNumber": "REC-000000",
                    "billingDate": "2026-11-01",
                    "fiscalYear": "2082/2083",
                    "paymentMethod": "नगद",
                    "status": "PAID",
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                    "items": [{ "title": "यातायात मजदुर दुर्घटना बिमा", "amount": 1000.0, "ruleId": "1" }]
                }),
                Some("Loadboard sthaniya"),
            ),
            make_bill(
                Some(7),
                serde_json::json!({
                    "receiptNumber": "REC-000000",
                    "billingDate": "2026-10-30",
                    "fiscalYear": "2082/2083",
                    "paymentMethod": "नगद",
                    "status": "PAID",
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                    "items": [{ "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "4" }]
                }),
                Some("Loadboard sthaniya"),
            ),
            make_bill(
                Some(330),
                serde_json::json!({
                    "receiptNumber": "ONL-000828",
                    "billingDate": "2026-12-01",
                    "fiscalYear": "2082/2083",
                    "paymentMethod": "eSewa",
                    "status": "PAID",
                    "lodbodPaymentReferenceId": "LB-PAY-SAMPLE-001",
                    "sanghBranch": "Loadboard sthaniya",
                    "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                    "items": [{ "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2082-04" }]
                }),
                Some("Loadboard sthaniya"),
            ),
        ];

        let (hist_1, fees_1) = build_payment_history_and_applicable_fees(
            "35997",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            bills_user_case.iter(),
            &settings,
            &rules,
            None,
            Some("2082/2083".to_string()),
            true,
        );
        assert_eq!(hist_1.len(), 3);
        // Accident insurance BILL-37 must NOT mark FEE-01 Shrawan..Asar paid, only 2082-04 (BILL-330) is paid!
        assert_eq!(fees_1[0].periods.len(), 11);
        assert!(!fees_1[0].periods.iter().any(|p| p.period_id == "2082-04"));
        // Membership renewal BILL-7 marks FEE-02 paid -> empty periods!
        assert!(fees_1[1].periods.is_empty());

        // 2. AD date range [2025-07-17, 2026-01-14] (no billingMonths) covers 2082-04..=2082-09
        let ad_range_bill = make_bill(
            Some(101),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2025-07-17",
                "periodStart": "2025-07-17",
                "periodEnd": "2026-01-14",
                "fiscalYear": "2082/2083",
                "vehicle": { "id": 35997, "vehicleNumber": "Province-4-23-45-GA-3321" },
                "items": [{ "title": "Monthly Fee", "amount": 12000.0, "feeHeadId": "148" }]
            }),
            Some("Loadboard sthaniya"),
        );
        let (hist_ad, fees_ad) = build_payment_history_and_applicable_fees(
            "35997",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&ad_range_bill],
            &settings,
            &rules,
            None,
            Some("2082/2083".to_string()),
            true,
        );
        assert_eq!(hist_ad.len(), 1);
        assert_eq!(
            hist_ad[0].billing_period,
            "2082-04, 2082-05, 2082-06, 2082-07, 2082-08, 2082-09"
        );
        assert_eq!(hist_ad[0].due_date.as_deref(), Some("2026-01-14"));
        assert_eq!(fees_ad[0].periods.len(), 6);
        assert_eq!(fees_ad[0].periods[0].period_id, "2082-10");

        // 3. Explicit billingMonths=1 spanning 2025-08-01..2025-09-01 covers ONLY 2082-04 (no spillover to 2082-05)
        let bm1_bill = make_bill(
            Some(102),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "periodStart": "2025-08-01",
                "periodEnd": "2025-09-01",
                "billingMonths": 1,
                "fiscalYear": "2082/2083",
                "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                "items": [{ "title": "Monthly", "amount": 2000.0, "ruleId": "45" }]
            }),
            Some("Loadboard sthaniya"),
        );
        let (hist_bm1, fees_bm1) = build_payment_history_and_applicable_fees(
            "35997",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&bm1_bill],
            &settings,
            &rules,
            None,
            Some("2082/2083".to_string()),
            true,
        );
        assert_eq!(hist_bm1[0].billing_period, "2082-04");
        assert_eq!(fees_bm1[0].periods.len(), 11);
        assert!(!fees_bm1[0].periods.iter().any(|p| p.period_id == "2082-04"));
        assert!(fees_bm1[0].periods.iter().any(|p| p.period_id == "2082-05"));

        // 4. billingMonths=12 with NO periodStart/periodEnd (fiscalYear "2082/83" only) marks all 12 months paid
        let bm12_no_dates = make_bill(
            Some(103),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingMonths": 12,
                "fiscalYear": "2082/83",
                "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                "items": [{ "title": "Sadahitkosh Sulka", "amount": 24000.0, "ruleId": "45" }]
            }),
            Some("Loadboard sthaniya"),
        );
        let (_hist_12, fees_12) = build_payment_history_and_applicable_fees(
            "35997",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&bm12_no_dates],
            &settings,
            &rules,
            None,
            Some("2082/2083".to_string()),
            true,
        );
        assert!(fees_12[0].periods.is_empty());

        // 5. BS dates with Nepali digits ("२०८२-०४-०१" .. "२०८२-०६-३०") and far-future 2099-07-16
        let bs_nepali_bill = make_bill(
            Some(104),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "periodStart": "२०८२-०४-०१",
                "periodEnd": "२०८२-०६-३०",
                "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                "items": [{ "title": "Sadahitkosh Sulka", "amount": 6000.0, "feeHeadId": "148" }]
            }),
            Some("Loadboard sthaniya"),
        );
        let (_h_bs, fees_bs) = build_payment_history_and_applicable_fees(
            "35997",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&bs_nepali_bill],
            &settings,
            &rules,
            None,
            Some("2082/2083".to_string()),
            true,
        );
        assert_eq!(fees_bs[0].periods.len(), 9);
        assert_eq!(fees_bs[0].periods[0].period_id, "2082-07");

        let far_future_bill = make_bill(
            Some(105),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2025-07-17",
                "periodEnd": "2099-07-16",
                "vehicle": { "id": "35997", "vehicleNumber": "Province-4-23-45-GA-3321" },
                "items": [{ "title": "Sadahitkosh Sulka", "amount": 50000.0, "ruleId": "45" }]
            }),
            Some("Loadboard sthaniya"),
        );
        let (hist_far, fees_far) = build_payment_history_and_applicable_fees(
            "35997",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&far_future_bill],
            &settings,
            &rules,
            None,
            Some("2082/2083".to_string()),
            true,
        );
        assert!(hist_far[0].billing_period.contains(".."));
        assert!(fees_far[0].periods.is_empty());
    }

    #[test]
    fn test_applicable_fees_include_all_vehicle_type_category_and_common_rules() {
        let make_res = |id: i32, rname: ResourceName, inner: Value, branch: Option<&str>| {
            DatabaseResource {
                id: Some(id),
                resource_name: Some(rname),
                inner_content: Some(inner),
                external_content: None,
                sangh_branch: branch.map(String::from),
            }
        };

        let setting_arrears = make_res(
            1,
            ResourceName::SettingResource,
            serde_json::json!({
                "fiscalYear": { "activeFiscalYears": ["2083/2084"] },
                "billing": {
                    "arrears": {
                        "monthlyPaid": {
                            "enabled": true,
                            "fiscalYear": "2083/84",
                            "billingRuleId": "101",
                            "feeHeadId": "1001"
                        },
                        "paidExpired": {
                            "enabled": true,
                            "billingRuleId": "102"
                        }
                    }
                }
            }),
            Some("Loadboard sthaniya"),
        );

        let cat_bus_7 = make_res(
            7,
            ResourceName::VehicleCategoryResource,
            serde_json::json!({
                "category_name": "Bus",
                "vehicle_types": ["Bus 27 seater", "Bus 34 seater"],
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        let cat_bus_16 = make_res(
            16,
            ResourceName::VehicleCategoryResource,
            serde_json::json!({
                "category_name": "Bus",
                "vehicle_types": ["Bus 27 seater", "Bus 40 seater"],
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        let cat_tipper_3 = make_res(
            3,
            ResourceName::VehicleCategoryResource,
            serde_json::json!({
                "category_name": "Tipper",
                "vehicle_types": ["Tipper 10 wheeler 25 ton"],
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );

        // FEE_HEAD row for title lookup fallback
        let fh_bus_permit = make_res(
            1004,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "FEE_HEAD",
                "name": "Bus Route Permit Fee",
                "status": "ACTIVE",
                "displayOrder": 4,
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );

        // 1. COMMON monthly rule
        let r_common_month = make_res(
            101,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "COMMON",
                "code": "FEE-01",
                "amount": 2000,
                "period": "MONTH",
                "billingPeriodType": "MONTH",
                "fiscalYear": "2083/84",
                "displayOrder": 1,
                "status": "ACTIVE",
                "feeHeadId": "1001",
                "feeHead": { "id": 1001, "name": "Sadahitkosh Sulka" },
                "sanghBranch": "Loadboard sthaniya",
                "vehicleCategoryId": null
            }),
            Some("Loadboard sthaniya"),
        );
        // 2. COMMON yearly rule
        let r_common_year = make_res(
            102,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "COMMON",
                "code": "FEE-02",
                "amount": 500,
                "period": "YEAR",
                "billingPeriodType": "YEAR",
                "fiscalYear": "2083/84",
                "displayOrder": 2,
                "status": "ACTIVE",
                "feeHead": { "id": 1002, "name": "सदस्यता नविकरण शूल्क" },
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 3. COMMON one-time rule
        let r_common_onetime = make_res(
            176,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "COMMON",
                "amount": 100,
                "period": null,
                "validity": "SAME_DAY",
                "frequency": "ONE_TIME",
                "fiscalYear": "2083/84",
                "displayOrder": 3,
                "status": "ACTIVE",
                "feeHead": { "id": 1003, "name": "Bilamba Bapat" },
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 4. VehicleCategory 7 monthly rule (title resolved via FEE_HEAD 1004)
        let r_bus_permit_month = make_res(
            104,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "VEHICLE_CATEGORY",
                "amount": 1500,
                "billingPeriodType": "MONTH",
                "fiscalYear": "2083/84",
                "status": "ACTIVE",
                "feeHeadId": "1004",
                "vehicleCategoryId": 7,
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 5. VehicleCategory 16 yearly rule (tests multiple category IDs matching same VehicleType)
        let r_bus_welfare_year = make_res(
            105,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "CATEGORY",
                "amount": 800,
                "billingPeriodType": "YEAR",
                "fiscalYear": "2083/84",
                "displayOrder": 5,
                "status": "ACTIVE",
                "name": "Bus Welfare Fee",
                "feeHeadId": 1005,
                "vehicleCategoryId": "16",
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 6. Direct vehicleType rule
        let r_bus_ac_direct = make_res(
            106,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "VEHICLE_TYPE",
                "amount": 300,
                "frequency": "ONE_TIME",
                "fiscalYear": "2083/84",
                "displayOrder": 6,
                "status": "ACTIVE",
                "name": "Bus AC Levy",
                "feeHeadId": 1006,
                "vehicleType": "Bus 27 seater",
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 7. Tipper-only rule (must NOT appear for Bus)
        let r_tipper_road = make_res(
            107,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "VEHICLE_CATEGORY",
                "amount": 2500,
                "billingPeriodType": "MONTH",
                "fiscalYear": "2083/84",
                "displayOrder": 4,
                "status": "ACTIVE",
                "name": "Tipper Road Fee",
                "feeHeadId": 1007,
                "vehicleCategoryId": 3,
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 8. Inactive common rule (must NOT appear)
        let r_inactive = make_res(
            108,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "COMMON",
                "amount": 999,
                "billingPeriodType": "ONE_TIME",
                "fiscalYear": "2083/84",
                "status": "INACTIVE",
                "name": "Deprecated Levy",
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );
        // 9. Other branch common rule (must NOT appear)
        let r_other_branch = make_res(
            109,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "COMMON",
                "amount": 777,
                "billingPeriodType": "ONE_TIME",
                "fiscalYear": "2083/84",
                "status": "ACTIVE",
                "name": "Pokhara Only Fee",
                "sanghBranch": "Pokhara Sangh"
            }),
            Some("Pokhara Sangh"),
        );
        // 10. Prior FY rule when 2083/84 rules exist (must NOT duplicate)
        let r_prior_fy = make_res(
            110,
            ResourceName::BillingRuleResource,
            serde_json::json!({
                "resourceType": "BILLING_RULE",
                "scope": "COMMON",
                "amount": 1800,
                "billingPeriodType": "MONTH",
                "fiscalYear": "2082/83",
                "status": "ACTIVE",
                "name": "Sadahitkosh Sulka Old FY",
                "sanghBranch": "Loadboard sthaniya"
            }),
            Some("Loadboard sthaniya"),
        );

        let settings = [&setting_arrears];
        let categories = [&cat_bus_7, &cat_bus_16, &cat_tipper_3];
        let rules = [
            &r_prior_fy,
            &r_other_branch,
            &r_inactive,
            &r_tipper_road,
            &r_bus_ac_direct,
            &r_bus_welfare_year,
            &r_bus_permit_month,
            &r_common_onetime,
            &r_common_year,
            &r_common_month,
            &fh_bus_permit,
        ];

        let empty_vids = HashSet::new();
        let empty_plates = HashSet::new();

        // Trailing whitespace in VehicleType ("Bus 27 seater ") still matches Bus categories 7 & 16 + direct type
        let bus_inner = serde_json::json!({
            "VehicleId": 36064,
            "VehicleNumber": "Ga Pra-12-12-GHA-1223",
            "VehicleType": "Bus 27 seater ",
            "SanghBranch": "Loadboard sthaniya"
        });
        let bus_details = serde_json::json!({
            "vehicleCategory": "Bus 27 seater ",
            "vehicleType": "Bus 27 seater "
        });

        let (_hist_bus, fees_bus) = build_payment_history_and_applicable_fees_for_vehicle(
            "36064",
            "Ga Pra-12-12-GHA-1223",
            Some("Loadboard sthaniya"),
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            std::iter::empty::<&DatabaseResource>(),
            &settings,
            &rules,
            &categories,
            Some(&bus_inner),
            Some(bus_details.clone()),
            Some("2083/2084".to_string()),
            true,
        );

        let titles_bus: Vec<&str> = fees_bus.iter().map(|f| f.fee_title.as_str()).collect();
        assert_eq!(
            titles_bus,
            vec![
                "Sadahitkosh Sulka",
                "सदस्यता नविकरण शूल्क",
                "Bilamba Bapat",
                "Bus Route Permit Fee",
                "Bus Welfare Fee",
                "Bus AC Levy",
            ]
        );
        assert_eq!(fees_bus[0].amount, "2000.00");
        assert_eq!(fees_bus[2].billing_period_type, "ONE_TIME");
        assert!(fees_bus[2].periods.is_empty());
        assert_eq!(fees_bus[3].fee_id, "FEE-104");
        assert_eq!(fees_bus[3].amount, "1500.00");
        assert_eq!(fees_bus[3].periods.len(), 12);
        assert_eq!(
            fees_bus[0].vehicle_details.as_ref().and_then(|v| v["vehicleCategory"].as_str()),
            Some("Bus")
        );

        // Tipper vehicle receives 3 common fees + Tipper Road Fee (4 total), zero Bus fees
        let tipper_inner = serde_json::json!({
            "VehicleId": 36099,
            "VehicleNumber": "Province-4-23-45-GA-3321",
            "VehicleType": "Tipper 10 wheeler 25 ton",
            "SanghBranch": "Loadboard sthaniya"
        });
        let tipper_details = serde_json::json!({
            "vehicleCategory": "Tipper 10 wheeler 25 ton",
            "vehicleType": "Tipper 10 wheeler 25 ton"
        });
        let (_hist_t, fees_tipper) = build_payment_history_and_applicable_fees_for_vehicle(
            "36099",
            "Province-4-23-45-GA-3321",
            Some("Loadboard sthaniya"),
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            std::iter::empty::<&DatabaseResource>(),
            &settings,
            &rules,
            &categories,
            Some(&tipper_inner),
            Some(tipper_details),
            Some("2083/2084".to_string()),
            true,
        );
        let titles_tipper: Vec<&str> = fees_tipper.iter().map(|f| f.fee_title.as_str()).collect();
        assert_eq!(
            titles_tipper,
            vec![
                "Sadahitkosh Sulka",
                "सदस्यता नविकरण शूल्क",
                "Bilamba Bapat",
                "Tipper Road Fee",
            ]
        );
        assert_eq!(
            fees_tipper[0].vehicle_details.as_ref().and_then(|v| v["vehicleCategory"].as_str()),
            Some("Tipper")
        );

        // Unmapped vehicle type receives ONLY the 3 common fees, falling back to raw vehicleCategory
        let unknown_inner = serde_json::json!({
            "VehicleId": 39999,
            "VehicleNumber": "BA-99-PA-9999",
            "VehicleType": "Electric Dumper",
            "SanghBranch": "Loadboard sthaniya"
        });
        let unknown_details = serde_json::json!({
            "vehicleCategory": "Electric Dumper",
            "vehicleType": "Electric Dumper"
        });
        let (_hist_u, fees_unknown) = build_payment_history_and_applicable_fees_for_vehicle(
            "39999",
            "BA-99-PA-9999",
            Some("Loadboard sthaniya"),
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            std::iter::empty::<&DatabaseResource>(),
            &settings,
            &rules,
            &categories,
            Some(&unknown_inner),
            Some(unknown_details),
            Some("2083/2084".to_string()),
            true,
        );
        assert_eq!(fees_unknown.len(), 3);
        assert_eq!(
            fees_unknown[0].vehicle_details.as_ref().and_then(|v| v["vehicleCategory"].as_str()),
            Some("Electric Dumper")
        );

        // Per-fee paid period subtraction isolation:
        // 1) Paying 2083-04 on Bus Permit Fee (ruleId 104) leaves all 12 months unpaid on Sadahitkosh
        let bill_bus_permit_only = make_bill(
            Some(501),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-07-20",
                "fiscalYear": "2083/84",
                "vehicle": { "id": "36064", "vehicleNumber": "Ga Pra-12-12-GHA-1223" },
                "items": [{
                    "title": "Bus Route Permit Fee",
                    "amount": 1500.0,
                    "ruleId": "104",
                    "periodId": "2083-04"
                }]
            }),
            Some("Loadboard sthaniya"),
        );
        let (_h_p1, f_p1) = build_payment_history_and_applicable_fees_for_vehicle(
            "36064",
            "Ga Pra-12-12-GHA-1223",
            Some("Loadboard sthaniya"),
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&bill_bus_permit_only],
            &settings,
            &rules,
            &categories,
            Some(&bus_inner),
            Some(bus_details.clone()),
            Some("2083/2084".to_string()),
            true,
        );
        assert_eq!(f_p1[0].periods.len(), 12);
        assert_eq!(f_p1[3].periods.len(), 11);
        assert!(!f_p1[3].periods.iter().any(|p| p.period_id == "2083-04"));

        // 2) Paying Sadahitkosh via FEE-01 for 2083-04 AND Bus Welfare Fee (feeHeadId 1005)
        // removes 2083-04 ONLY from Sadahitkosh, and clears Bus Welfare Fee while keeping Membership Renewal unpaid
        let bill_sadahit_and_welfare = make_bill(
            Some(502),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-07-21",
                "fiscalYear": "2083/84",
                "vehicle": { "id": "36064", "vehicleNumber": "Ga Pra-12-12-GHA-1223" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-04" },
                    { "title": "Bus Welfare Fee", "amount": 800.0, "feeHeadId": "1005" }
                ]
            }),
            Some("Loadboard sthaniya"),
        );
        let (_h_p2, f_p2) = build_payment_history_and_applicable_fees_for_vehicle(
            "36064",
            "Ga Pra-12-12-GHA-1223",
            Some("Loadboard sthaniya"),
            Some("Loadboard sthaniya"),
            &empty_vids,
            &empty_plates,
            [&bill_sadahit_and_welfare],
            &settings,
            &rules,
            &categories,
            Some(&bus_inner),
            Some(bus_details),
            Some("2083/2084".to_string()),
            true,
        );
        assert_eq!(f_p2[0].periods.len(), 11);
        assert!(!f_p2[0].periods.iter().any(|p| p.period_id == "2083-04"));
        assert_eq!(f_p2[1].periods.len(), 1); // Membership Renewal still unpaid
        assert_eq!(f_p2[3].periods.len(), 12); // Bus Permit Fee still 12 months unpaid
        assert!(f_p2[4].periods.is_empty()); // Bus Welfare Fee paid
    }

    #[test]
    fn test_owner_sangh_branch_precedence_over_stale_top_level_stamp() {
        let stale_top_vehicle = serde_json::json!({
            "SanghBranch": "Tenant A",
            "Owners": [
                { "Name": "Owner B", "SanghBranch": "Tenant B" }
            ]
        });

        assert_eq!(
            extract_vehicle_sangh_branches(&stale_top_vehicle),
            vec!["Tenant A".to_string(), "Tenant B".to_string()]
        );
        assert_eq!(
            extract_owner_sangh_branches(&stale_top_vehicle),
            vec!["Tenant B".to_string()]
        );
        assert!(!vehicle_has_sangh_branch(&stale_top_vehicle, "Tenant A"));
        assert!(vehicle_has_sangh_branch(&stale_top_vehicle, "Tenant B"));
        assert_eq!(
            validate_vehicle_sangh_branch(&stale_top_vehicle, Some("Tenant A")),
            Err("branch unavailable".to_string())
        );
        assert_eq!(
            validate_vehicle_sangh_branch(&stale_top_vehicle, Some("tenant b")),
            Ok(Some("Tenant B".to_string()))
        );
        assert_eq!(
            find_matching_vehicle_sangh_branch(&stale_top_vehicle, "Tenant A"),
            None
        );
        assert_eq!(
            find_matching_vehicle_sangh_branch(&stale_top_vehicle, "Tenant B"),
            Some("Tenant B".to_string())
        );

        // Multiple owners across branches: matching any owner branch passes; unmatched rejects.
        let multi_owner = serde_json::json!({
            "SanghBranch": "Stale Root",
            "owners": [
                { "Name": "One", "sanghBranch": "Tenant A, Tenant B" },
                { "Name": "Two", "SanghBranch": "Tenant C" }
            ]
        });
        assert!(!vehicle_has_sangh_branch(&multi_owner, "Stale Root"));
        assert!(vehicle_has_sangh_branch(&multi_owner, "Tenant B"));
        assert!(vehicle_has_sangh_branch(&multi_owner, "Tenant C"));
        assert!(!vehicle_has_sangh_branch(&multi_owner, "Tenant D"));

        // Falls back to top-level when Owners[*].SanghBranch is absent/empty.
        let top_only = serde_json::json!({
            "SanghBranch": "Tenant A",
            "Owners": [{ "Name": "Owner Without Branch" }]
        });
        assert!(extract_owner_sangh_branches(&top_only).is_empty());
        assert!(vehicle_has_sangh_branch(&top_only, "Tenant A"));
        assert_eq!(
            validate_vehicle_sangh_branch(&top_only, Some("Tenant A")),
            Ok(Some("Tenant A".to_string()))
        );
    }

    #[test]
    fn test_resolve_public_asset_url_and_gateway_validation() {
        assert_eq!(
            resolve_public_asset_url("https://cdn.example.com/logo.png"),
            "https://cdn.example.com/logo.png"
        );
        assert_eq!(
            resolve_public_asset_url("HTTP://cdn.example.com/r.pdf"),
            "HTTP://cdn.example.com/r.pdf"
        );
        assert_eq!(resolve_public_asset_url(""), "");

        let old_base = std::env::var("PUBLIC_BASE_URL").ok();
        std::env::set_var("PUBLIC_BASE_URL", "https://api.narayani.test///");
        assert_eq!(
            resolve_public_asset_url("/files/receipt-1.pdf"),
            "https://api.narayani.test/files/receipt-1.pdf"
        );
        assert_eq!(
            resolve_public_asset_url("files/logo.png"),
            "https://api.narayani.test/files/logo.png"
        );
        std::env::remove_var("PUBLIC_BASE_URL");
        assert_eq!(
            resolve_public_asset_url("files/logo.png"),
            "/files/logo.png"
        );
        assert_eq!(
            resolve_public_asset_url("/files/logo.png"),
            "/files/logo.png"
        );
        if let Some(v) = old_base {
            std::env::set_var("PUBLIC_BASE_URL", v);
        }

        assert_eq!(parse_lodbod_payment_gateway(None), Ok("esewa"));
        assert_eq!(parse_lodbod_payment_gateway(Some("")), Ok("esewa"));
        assert_eq!(parse_lodbod_payment_gateway(Some("  ")), Ok("esewa"));
        assert_eq!(parse_lodbod_payment_gateway(Some("Esewa")), Ok("esewa"));
        assert_eq!(parse_lodbod_payment_gateway(Some(" CONNECTIPS ")), Ok("connectips"));
        assert_eq!(parse_lodbod_payment_gateway(Some("NepalPay")), Ok("nepalpay"));
        assert!(parse_lodbod_payment_gateway(Some("khalti")).is_err());
        assert!(parse_lodbod_payment_gateway(Some("Connect IPS")).is_err());
    }

    #[test]
    fn test_multi_fee_head_single_payment_history_item_and_legacy_tx_alias() {
        let multi_bill = make_bill(
            Some(777),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-10-28",
                "periodEnd": "2026-09-15",
                "fiscalYear": "2083/84",
                "paymentMethod": "अनलाइन",
                "receiptNumber": "ONL-000777",
                "receiptUrl": "/files/receipt-ONL-000777.pdf",
                "lodbodPaymentReferenceId": "LB-MULTI-777",
                "transactionId": "CIPS-TX-777",
                "total": 4500.0,
                "vehicle": { "id": "36237", "vehicleNumber": "BHE-3-GA-6785" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-05" },
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-04" },
                    { "title": "सदस्यता नविकरण शूल्क", "amount": 500.0, "ruleId": "FEE-02" }
                ]
            }),
            Some("Loadboard sthaniya"),
        );

        let single_bill = make_bill(
            Some(778),
            serde_json::json!({
                "status": "PAID",
                "sanghBranch": "Loadboard sthaniya",
                "billingDate": "2026-10-29",
                "fiscalYear": "2083/84",
                "paymentMethod": "अनलाइन",
                "receiptNumber": "ONL-000778",
                "esewaTransactionId": "ESW-LEGACY-778",
                "total": 2000.0,
                "vehicle": { "id": "36237", "vehicleNumber": "BHE-3-GA-6785" },
                "items": [
                    { "title": "Sadahitkosh Sulka", "amount": 2000.0, "ruleId": "FEE-01", "periodId": "2083-06" }
                ]
            }),
            Some("Loadboard sthaniya"),
        );

        let empty_ids = HashSet::new();
        let empty_plates = HashSet::new();
        let (history, fees) = build_payment_history_and_applicable_fees(
            "36237",
            "BHE-3-GA-6785",
            Some("Loadboard sthaniya"),
            &empty_ids,
            &empty_plates,
            [&multi_bill, &single_bill],
            &[],
            &[],
            None,
            Some("2083/2084".to_string()),
            true,
        );

        assert_eq!(history.len(), 2);

        let h_multi = history.iter().find(|h| h.billing_id == "BILL-777").unwrap();
        assert_eq!(h_multi.fee_id, "FEE-01,FEE-02");
        assert_eq!(h_multi.fee_title, "Sadahitkosh Sulka, सदस्यता नविकरण शूल्क");
        assert_eq!(h_multi.billing_period, "2083-04, 2083-05, 2083/2084");
        assert_eq!(h_multi.amount, "4500.00");
        assert_eq!(h_multi.receipt_url.as_deref(), Some("/files/receipt-ONL-000777.pdf"));
        assert_eq!(h_multi.items.len(), 3);
        let h_multi_json = serde_json::to_value(h_multi).unwrap();
        assert_eq!(h_multi_json["receiptUrl"], "/files/receipt-ONL-000777.pdf");
        assert_eq!(h_multi_json["items"].as_array().unwrap().len(), 3);

        let h_single = history.iter().find(|h| h.billing_id == "BILL-778").unwrap();
        assert_eq!(h_single.fee_id, "FEE-01");
        assert_eq!(h_single.billing_period, "2083-06");
        assert_eq!(h_single.receipt_url, None);
        assert!(h_single.items.is_empty());
        let h_single_json = serde_json::to_value(h_single).unwrap();
        assert_eq!(h_single_json["receiptUrl"], Value::Null);
        assert!(h_single_json.get("items").is_none());

        // All 3 months (04, 05, 06) and yearly membership renewal are marked paid!
        assert_eq!(fees[0].periods.len(), 9);
        assert!(!fees[0].periods.iter().any(|p| p.period_id == "2083-04"));
        assert!(!fees[0].periods.iter().any(|p| p.period_id == "2083-05"));
        assert!(!fees[0].periods.iter().any(|p| p.period_id == "2083-06"));
        assert!(fees[1].periods.is_empty());

        // Legacy esewaTransactionId matches new transactionId in find_duplicate_bill
        let cand_new = serde_json::json!({
            "billingDate": "2026-10-29",
            "sanghBranch": "Loadboard sthaniya",
            "transactionId": "ESW-LEGACY-778",
            "vehicle": { "id": "36237", "vehicleNumber": "BHE-3-GA-6785" }
        });
        assert_eq!(
            find_duplicate_bill(&cand_new, [&single_bill]).and_then(|b| b.id),
            Some(778)
        );
        let cand_legacy = serde_json::json!({
            "billingDate": "2026-10-28",
            "sanghBranch": "Loadboard sthaniya",
            "esewaTransactionId": "CIPS-TX-777",
            "vehicle": { "id": "36237", "vehicleNumber": "BHE-3-GA-6785" }
        });
        assert_eq!(
            find_duplicate_bill(&cand_legacy, [&multi_bill]).and_then(|b| b.id),
            Some(777)
        );

        // VehicleBillingDetails logoUrl serializes as null when None
        let details = VehicleBillingDetails {
            vehicle_id: "36237".to_string(),
            vehicle_number: "BHE-3-GA-6785".to_string(),
            sthaniya_branch: Some("Loadboard sthaniya".to_string()),
            logo_url: None,
            vehicle_status: "ELIGIBLE".to_string(),
            owners: None,
            fees: vec![],
            payment_history: vec![],
            is_sample_billing_data: None,
            sample_source_branch: None,
            message: None,
        };
        let d_json = serde_json::to_value(&details).unwrap();
        assert_eq!(d_json["logoUrl"], Value::Null);
    }
}

