use crate::extract_string_or_int;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BillStatusInfo {
    pub status: String,
    pub is_paid: bool,
    pub is_ignored: bool,
    pub is_unpaid: bool,
}

fn s_trimmed_non_empty(v: Option<&Value>) -> Option<&str> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Returns true if a BillResource inner_content represents an ignored/voided/cancelled bill.
pub fn is_bill_ignored(inner: &Value) -> bool {
    if let Some(status) = inner.get("status").and_then(Value::as_str) {
        let s = status.trim();
        if s.eq_ignore_ascii_case("DELETED")
            || s.eq_ignore_ascii_case("AMENDED")
            || s.eq_ignore_ascii_case("ROLLED_BACK")
            || s.eq_ignore_ascii_case("CANCELLED")
            || s.eq_ignore_ascii_case("CANCELED")
            || s.eq_ignore_ascii_case("VOID")
        {
            return true;
        }
    }

    if let Some(history) = inner.get("auditHistory").and_then(Value::as_array) {
        if history.iter().any(|entry| {
            entry
                .get("action")
                .and_then(Value::as_str)
                .is_some_and(|a| {
                    let action = a.trim();
                    action.eq_ignore_ascii_case("CANCELLED")
                        || action.eq_ignore_ascii_case("CANCELED")
                        || action.eq_ignore_ascii_case("VOID")
                })
        }) {
            return true;
        }
    }

    false
}

/// Canonical bill status classifier shared across views, analytics, dashboard, and rollback.
pub fn resolve_bill_status(inner: &Value) -> BillStatusInfo {
    if is_bill_ignored(inner) {
        let explicit = s_trimmed_non_empty(inner.get("status"));
        let status = match explicit {
            Some(s) => s.to_ascii_uppercase(),
            None => inner
                .get("auditHistory")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter().rev().find_map(|e| {
                        let a = e.get("action").and_then(Value::as_str)?.trim();
                        if a.eq_ignore_ascii_case("CANCELLED")
                            || a.eq_ignore_ascii_case("CANCELED")
                            || a.eq_ignore_ascii_case("VOID")
                        {
                            Some(a.to_ascii_uppercase())
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or_else(|| "CANCELLED".to_string()),
        };
        return BillStatusInfo {
            status,
            is_paid: false,
            is_ignored: true,
            is_unpaid: false,
        };
    }

    let raw_status = s_trimmed_non_empty(inner.get("status")).unwrap_or("PAID");
    let up = raw_status.to_ascii_uppercase();
    let is_paid = up == "PAID";
    let is_unpaid = matches!(up.as_str(), "UNPAID" | "PENDING" | "DUE" | "PARTIAL" | "ACTIVE");
    BillStatusInfo {
        status: up,
        is_paid,
        is_ignored: false,
        is_unpaid,
    }
}

/// Extracts `(vehicle_id, vehicle_number)` from a BillResource `inner_content`.
pub fn extract_bill_vehicle<'a>(inner: &'a Value) -> (Option<String>, Option<&'a str>) {
    let vehicle_obj = inner.get("vehicle");
    let v_id = vehicle_obj
        .and_then(|v| {
            extract_string_or_int(v.get("id"))
                .or_else(|| extract_string_or_int(v.get("vehicleId")))
                .or_else(|| extract_string_or_int(v.get("VehicleId")))
                .or_else(|| extract_string_or_int(v.get("tqmsVehicleId")))
                .or_else(|| extract_string_or_int(v.get("TqmsVehicleId")))
        })
        .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        .or_else(|| extract_string_or_int(inner.get("VehicleId")))
        .or_else(|| extract_string_or_int(inner.get("tqmsVehicleId")))
        .or_else(|| extract_string_or_int(inner.get("TqmsVehicleId")));

    let v_num = vehicle_obj
        .and_then(|v| {
            s_trimmed_non_empty(v.get("vehicleNumber"))
                .or_else(|| s_trimmed_non_empty(v.get("VehicleNumber")))
                .or_else(|| s_trimmed_non_empty(v.get("NormalizedVehicleNumber")))
                .or_else(|| s_trimmed_non_empty(v.get("normalizedVehicleNumber")))
                .or_else(|| s_trimmed_non_empty(v.get("plateNumber")))
        })
        .or_else(|| s_trimmed_non_empty(inner.get("vehicleNumber")))
        .or_else(|| s_trimmed_non_empty(inner.get("VehicleNumber")))
        .or_else(|| s_trimmed_non_empty(inner.get("NormalizedVehicleNumber")))
        .or_else(|| s_trimmed_non_empty(inner.get("normalizedVehicleNumber")))
        .or_else(|| s_trimmed_non_empty(inner.get("plateNumber")));

    (v_id, v_num)
}

/// Extracts canonical raw vehicle type string from a BillResource `inner_content`.
pub fn extract_bill_vehicle_type(inner: &Value) -> Option<&str> {
    let vehicle_obj = inner.get("vehicle");
    vehicle_obj
        .and_then(|v| {
            s_trimmed_non_empty(v.get("vehicleType"))
                .or_else(|| s_trimmed_non_empty(v.get("VehicleType")))
                .or_else(|| s_trimmed_non_empty(v.get("vehicleCategory")))
                .or_else(|| s_trimmed_non_empty(v.get("category")))
        })
        .or_else(|| s_trimmed_non_empty(inner.get("vehicleType")))
        .or_else(|| s_trimmed_non_empty(inner.get("VehicleType")))
        .or_else(|| s_trimmed_non_empty(inner.get("vehicleCategory")))
}

/// Extracts total monetary amount from a BillResource `inner_content`.
pub fn extract_bill_total_amount(inner: &Value) -> f64 {
    for key in ["totalAmount", "grandTotal", "total", "amount"] {
        if let Some(val) = inner.get(key) {
            if let Some(n) = val.as_f64() {
                return n;
            }
            if let Some(s) = val.as_str() {
                if let Ok(n) = s.trim().parse::<f64>() {
                    return n;
                }
            }
        }
    }
    0.0
}
