use crate::extract_string_or_int;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BillStatusInfo {
    pub status: String,
    pub is_paid: bool,
    pub is_ignored: bool,
    pub is_unpaid: bool,
}

#[inline]
fn s_trimmed_non_empty(v: Option<&Value>) -> Option<&str> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Returns true if a BillResource inner_content represents an ignored/voided/cancelled bill.
#[inline]
pub fn is_bill_ignored(inner: &Value) -> bool {
    if inner
        .get("isIgnored")
        .or_else(|| inner.get("is_ignored"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return true;
    }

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
    let explicit = s_trimmed_non_empty(inner.get("status"));
    if let Some(s) = explicit {
        if s.eq_ignore_ascii_case("DELETED")
            || s.eq_ignore_ascii_case("AMENDED")
            || s.eq_ignore_ascii_case("ROLLED_BACK")
            || s.eq_ignore_ascii_case("CANCELLED")
            || s.eq_ignore_ascii_case("CANCELED")
            || s.eq_ignore_ascii_case("VOID")
        {
            return BillStatusInfo {
                status: if s == "DELETED"
                    || s == "AMENDED"
                    || s == "ROLLED_BACK"
                    || s == "CANCELLED"
                    || s == "CANCELED"
                    || s == "VOID"
                {
                    s.to_string()
                } else {
                    s.to_ascii_uppercase()
                },
                is_paid: false,
                is_ignored: true,
                is_unpaid: false,
            };
        }
    }

    if inner
        .get("isIgnored")
        .or_else(|| inner.get("is_ignored"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return BillStatusInfo {
            status: explicit.map(|s| s.to_ascii_uppercase()).unwrap_or_else(|| "CANCELLED".to_string()),
            is_paid: false,
            is_ignored: true,
            is_unpaid: false,
        };
    }

    if let Some(history) = inner.get("auditHistory").and_then(Value::as_array) {
        let audit_ignored = history.iter().rev().find_map(|entry| {
            let a = entry.get("action").and_then(Value::as_str)?.trim();
            if a.eq_ignore_ascii_case("CANCELLED")
                || a.eq_ignore_ascii_case("CANCELED")
                || a.eq_ignore_ascii_case("VOID")
            {
                Some(a.to_ascii_uppercase())
            } else {
                None
            }
        });
        if let Some(audit_status) = audit_ignored {
            return BillStatusInfo {
                status: explicit.map(|s| s.to_ascii_uppercase()).unwrap_or(audit_status),
                is_paid: false,
                is_ignored: true,
                is_unpaid: false,
            };
        }
    }

    match explicit {
        None | Some("PAID") => BillStatusInfo {
            status: "PAID".to_string(),
            is_paid: true,
            is_ignored: false,
            is_unpaid: false,
        },
        Some(raw) => {
            let up = raw.to_ascii_uppercase();
            let is_paid = up == "PAID";
            let is_unpaid = matches!(up.as_str(), "UNPAID" | "PENDING" | "DUE" | "PARTIAL" | "ACTIVE");
            BillStatusInfo {
                status: up,
                is_paid,
                is_ignored: false,
                is_unpaid,
            }
        }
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

/// Returns true if a VehicleResource `inner_content` indicates the vehicle is blacklisted
/// across `operationalMetadata`, `metadata`, tags, top-level flag, or `Registration.Status`.
#[inline]
pub fn is_vehicle_blacklisted(inner: &Value) -> bool {
    if inner
        .pointer("/operationalMetadata/isBlacklisted")
        .and_then(Value::as_bool)
        == Some(true)
    {
        return true;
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

    if inner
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

    if inner.get("isBlacklisted").and_then(Value::as_bool) == Some(true) {
        return true;
    }

    inner
        .get("Registration")
        .and_then(|r| r.get("Status"))
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("BLACKLISTED"))
}

/// Extracts total monetary amount from a BillResource `inner_content`.
#[inline]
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
