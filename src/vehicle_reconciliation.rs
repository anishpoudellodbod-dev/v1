use crate::db::{IdempotencyKeyRecord, VehicleDistinctLinkRow};
use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_web::{http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse};
use chrono::Utc;
use narayani_core::{extract_string_or_int, normalize_ascii_digits, normalize_tenant_slug};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

// =========================================================================
// 1. Pure-Rust SHA-256 & Canonical Normalization Helpers
// =========================================================================

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub fn sha256_digest(input: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(input.len() + 64);
    padded.extend_from_slice(input);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (idx, word) in h.iter().enumerate() {
        out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub fn sha256_prefixed_hex(input: &[u8]) -> String {
    let digest = sha256_digest(input);
    let mut s = String::with_capacity(7 + 64);
    s.push_str("sha256:");
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

/// Canonical plate key: Devanagari digits `०–९` -> ASCII `0–9`, lowercase,
/// alphanumeric only, and collapses leading zeros per contiguous digit run.
pub fn canonical_plate_key(raw: &str) -> String {
    let ascii = normalize_ascii_digits(raw.trim());
    if let Some(canon) = crate::vehicle_number::canonical_vehicle_number(&ascii) {
        return canon;
    }
    let ascii = ascii.to_ascii_lowercase();
    let alnum: String = ascii.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if alnum.is_empty() {
        return String::new();
    }
    let bytes = alnum.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            let run = std::str::from_utf8(&bytes[start..i]).unwrap_or("");
            let trimmed = run.trim_start_matches('0');
            if trimmed.is_empty() {
                out.push('0');
            } else {
                out.push_str(trimmed);
            }
        } else {
            out.push(bytes[i] as char);
            i += 1;
        }
    }
    out
}

pub fn trailing_four_digits(canonical: &str) -> Option<String> {
    let digits: String = canonical.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() < 4 {
        return None;
    }
    Some(digits[digits.len() - 4..].to_string())
}

pub fn levenshtein_distance(a: &str, b: &str) -> usize {
    let a_bytes = a.as_bytes();
    let b_bytes = b.as_bytes();
    if a_bytes.is_empty() {
        return b_bytes.len();
    }
    if b_bytes.is_empty() {
        return a_bytes.len();
    }
    let mut prev: Vec<usize> = (0..=b_bytes.len()).collect();
    let mut curr = vec![0usize; b_bytes.len() + 1];
    for (i, &ca) in a_bytes.iter().enumerate() {
        curr[0] = i + 1;
        for (j, &cb) in b_bytes.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1)
                .min(curr[j] + 1)
                .min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b_bytes.len()]
}

pub fn normalize_phone_10(raw: &str) -> String {
    let digits: String = normalize_ascii_digits(raw)
        .chars()
        .filter(|c| c.is_ascii_digit())
        .collect();
    if digits.len() > 10 {
        digits[digits.len() - 10..].to_string()
    } else {
        digits
    }
}

fn normalize_ws_lower(raw: &str) -> String {
    normalize_ascii_digits(raw)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

pub fn extract_vehicle_version(inner: &Value) -> i64 {
    inner
        .get("version")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .filter(|&v| v >= 1)
        .unwrap_or(1)
}

pub fn extract_tqms_vehicle_id(inner: &Value) -> Option<String> {
    for k in ["tqmsVehicleId", "VehicleId", "vehicleId", "id"] {
        if let Some(s) = extract_string_or_int(inner.get(k)) {
            let norm = normalize_ascii_digits(s.trim());
            if !norm.is_empty() {
                return Some(norm);
            }
        }
    }
    None
}

pub fn extract_raw_plate(inner: &Value) -> Option<String> {
    for k in [
        "VehicleNumber",
        "vehicleNumber",
        "NormalizedVehicleNumber",
        "normalizedVehicleNumber",
    ] {
        if let Some(s) = inner.get(k).and_then(Value::as_str) {
            let t = s.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    None
}

pub fn is_merged_vehicle(inner: &Value) -> bool {
    inner
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("MERGED"))
}

pub fn extract_or_derive_vehicle_uid(res: &DatabaseResource, hist_uid: Option<&str>) -> String {
    if let Some(uid) = res
        .inner_content
        .as_ref()
        .and_then(|v| v.get("vehicleUid").or_else(|| v.get("vehicle_uid")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return uid.to_string();
    }
    if let Some(huid) = hist_uid.map(str::trim).filter(|s| !s.is_empty()) {
        return huid.to_string();
    }
    if let Some(vid) = res.inner_content.as_ref().and_then(extract_tqms_vehicle_id) {
        return format!("VUID-{vid}");
    }
    if let Some(id) = res.id {
        return format!("VUID-DB-{id}");
    }
    let plate = res
        .inner_content
        .as_ref()
        .and_then(extract_raw_plate)
        .map(|p| canonical_plate_key(&p))
        .unwrap_or_else(|| "UNKNOWN".to_string());
    format!("VUID-{plate}")
}

pub fn parse_if_match_version(req: &HttpRequest) -> Option<i64> {
    let raw = req
        .headers()
        .get(actix_web::http::header::IF_MATCH)
        .and_then(|v| v.to_str().ok())?;
    let trimmed = raw
        .trim()
        .trim_start_matches("W/")
        .trim_matches('"')
        .trim();
    trimmed.parse::<i64>().ok()
}

// =========================================================================
// 2. Profile Separation, Mirrors & Diff Engine
// =========================================================================

pub fn extract_confirmed_profile(inner: &Value) -> Value {
    if let Some(cp) = inner.get("confirmedProfile").filter(|v| v.is_object()) {
        return cp.clone();
    }
    let mut obj = Map::new();
    if let Some(vid) = extract_tqms_vehicle_id(inner) {
        if let Ok(num) = vid.parse::<i64>() {
            obj.insert("VehicleId".to_string(), json!(num));
        } else {
            obj.insert("VehicleId".to_string(), Value::String(vid));
        }
    }
    if let Some(plate) = extract_raw_plate(inner) {
        obj.insert("VehicleNumber".to_string(), Value::String(plate.clone()));
        let norm = narayani_core::normalize_vehicle_number(&plate).unwrap_or(plate);
        obj.insert("NormalizedVehicleNumber".to_string(), Value::String(norm));
    }
    if let Some(vt) = inner
        .get("VehicleType")
        .or_else(|| inner.get("vehicleType"))
        .and_then(Value::as_str)
    {
        obj.insert("VehicleType".to_string(), Value::String(vt.trim().to_string()));
    }
    if let Some(vtid) = inner
        .get("VehicleTypeId")
        .or_else(|| inner.get("vehicleTypeId"))
        .filter(|v| !v.is_null())
    {
        obj.insert("VehicleTypeId".to_string(), vtid.clone());
    }
    if let Some(owners) = inner.get("Owners").or_else(|| inner.get("owners")) {
        if owners.is_array() {
            obj.insert("Owners".to_string(), owners.clone());
        }
    }
    if let Some(sb) = narayani_core::extract_sangh_branch_from_value(inner) {
        obj.insert("SanghBranch".to_string(), Value::String(sb));
    }
    if let Some(reg) = inner.get("Registration").or_else(|| inner.get("registration")) {
        obj.insert("Registration".to_string(), reg.clone());
    }
    Value::Object(obj)
}

fn collect_string_array(val: Option<&Value>) -> Vec<String> {
    let mut out = Vec::new();
    let Some(arr) = val.and_then(Value::as_array) else {
        return out;
    };
    for item in arr {
        if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            if !out.iter().any(|e: &String| e.eq_ignore_ascii_case(s)) {
                out.push(s.to_string());
            }
        }
    }
    out
}

pub fn extract_operational_metadata(inner: &Value) -> Value {
    let op_obj = inner.get("operationalMetadata").and_then(Value::as_object);
    let legacy_meta = inner.get("metadata").and_then(Value::as_object);

    let pick_str = |key: &str| -> Option<String> {
        op_obj
            .and_then(|m| m.get(key))
            .or_else(|| legacy_meta.and_then(|m| m.get(key)))
            .or_else(|| inner.get(key))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
    };
    let pick_bool = |key: &str| -> bool {
        op_obj
            .and_then(|m| m.get(key))
            .and_then(Value::as_bool)
            .or_else(|| legacy_meta.and_then(|m| m.get(key)).and_then(Value::as_bool))
            .or_else(|| inner.get(key).and_then(Value::as_bool))
            .unwrap_or(false)
    };

    let all_legacy_tags = collect_string_array(legacy_meta.and_then(|m| m.get("tags")));
    let is_blacklisted = pick_bool("isBlacklisted")
        || all_legacy_tags
            .iter()
            .any(|t| t.eq_ignore_ascii_case("blacklisted"));
    let is_displaced = pick_bool("isDisplaced")
        || all_legacy_tags
            .iter()
            .any(|t| t.eq_ignore_ascii_case("displaced"));

    let mut mgmt_tag = pick_str("managementTag");
    if mgmt_tag.is_none() {
        mgmt_tag = all_legacy_tags
            .iter()
            .find(|t| t.eq_ignore_ascii_case("swoyam") || t.eq_ignore_ascii_case("sangh"))
            .map(|t| t.to_ascii_lowercase());
    }
    let mut mgmt_tags = collect_string_array(op_obj.and_then(|m| m.get("managementTags")));
    if mgmt_tags.is_empty() {
        if let Some(ref mt) = mgmt_tag {
            mgmt_tags.push(mt.clone());
        }
    }
    // BE-24: Enforce single management tag on legacy/PUT payloads.
    if mgmt_tags.len() > 1 {
        mgmt_tags.truncate(1);
    }
    if mgmt_tag.is_none() {
        mgmt_tag = mgmt_tags.first().cloned();
    } else if let Some(ref mt) = mgmt_tag {
        if mgmt_tags.first() != Some(mt) {
            mgmt_tags = vec![mt.clone()];
        }
    }

    let mut custom_tags = collect_string_array(op_obj.and_then(|m| m.get("customTags")));
    if custom_tags.is_empty() {
        for t in &all_legacy_tags {
            let low = t.to_ascii_lowercase();
            if !matches!(low.as_str(), "blacklisted" | "displaced" | "swoyam" | "sangh") {
                custom_tags.push(t.clone());
            }
        }
    }

    let attachments = op_obj
        .and_then(|m| m.get("attachments"))
        .or_else(|| inner.get("attachments"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let insurance_attachments = op_obj
        .and_then(|m| m.get("insuranceAttachments"))
        .or_else(|| inner.get("insuranceAttachments"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut out = Map::new();
    out.insert(
        "smsPhone".to_string(),
        pick_str("smsPhone").map(Value::String).unwrap_or(Value::Null),
    );
    out.insert(
        "managementTag".to_string(),
        mgmt_tag.map(Value::String).unwrap_or(Value::Null),
    );
    out.insert(
        "managementTags".to_string(),
        Value::Array(mgmt_tags.into_iter().map(Value::String).collect()),
    );
    out.insert(
        "customTags".to_string(),
        Value::Array(custom_tags.into_iter().map(Value::String).collect()),
    );
    out.insert("isDisplaced".to_string(), Value::Bool(is_displaced));
    out.insert(
        "displacedReason".to_string(),
        pick_str("displacedReason")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "displacedAt".to_string(),
        pick_str("displacedAt")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "displacedBy".to_string(),
        pick_str("displacedBy")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert("isBlacklisted".to_string(), Value::Bool(is_blacklisted));
    out.insert(
        "blacklistedReason".to_string(),
        pick_str("blacklistedReason")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "blacklistedAt".to_string(),
        pick_str("blacklistedAt")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "blacklistedBy".to_string(),
        pick_str("blacklistedBy")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "blacklistSource".to_string(),
        pick_str("blacklistSource")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "blacklistRemovalReason".to_string(),
        pick_str("blacklistRemovalReason")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "unblacklistedAt".to_string(),
        pick_str("unblacklistedAt")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "unblacklistedBy".to_string(),
        pick_str("unblacklistedBy")
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert("attachments".to_string(), Value::Array(attachments));
    out.insert(
        "insuranceAttachments".to_string(),
        Value::Array(insurance_attachments),
    );
    Value::Object(out)
}

pub fn sync_operational_metadata_mirrors(inner: &mut Value, op: &Value) {
    let Some(map) = inner.as_object_mut() else {
        return;
    };
    map.insert("operationalMetadata".to_string(), op.clone());

    let is_blacklisted = op
        .get("isBlacklisted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let is_displaced = op
        .get("isDisplaced")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    map.insert("isBlacklisted".to_string(), Value::Bool(is_blacklisted));
    map.insert("isDisplaced".to_string(), Value::Bool(is_displaced));

    let mut legacy_tags: Vec<String> = Vec::new();
    let mut push_tag = |t: &str| {
        let trimmed = t.trim();
        if !trimmed.is_empty() && !legacy_tags.iter().any(|e| e.eq_ignore_ascii_case(trimmed)) {
            legacy_tags.push(trimmed.to_string());
        }
    };
    if let Some(mt) = op.get("managementTag").and_then(Value::as_str) {
        push_tag(mt);
    }
    for t in collect_string_array(op.get("managementTags")) {
        push_tag(&t);
    }
    for t in collect_string_array(op.get("customTags")) {
        push_tag(&t);
    }
    if is_blacklisted {
        push_tag("blacklisted");
    }
    if is_displaced {
        push_tag("displaced");
    }

    let mut meta_map = map
        .get("metadata")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    meta_map.insert(
        "tags".to_string(),
        Value::Array(legacy_tags.into_iter().map(Value::String).collect()),
    );
    meta_map.insert("isDisplaced".to_string(), Value::Bool(is_displaced));
    meta_map.insert("isBlacklisted".to_string(), Value::Bool(is_blacklisted));
    for key in [
        "smsPhone",
        "displacedReason",
        "displacedAt",
        "displacedBy",
        "blacklistedReason",
        "blacklistedAt",
        "blacklistedBy",
        "blacklistSource",
        "blacklistRemovalReason",
        "unblacklistedAt",
        "unblacklistedBy",
    ] {
        if let Some(v) = op.get(key) {
            if v.is_null() {
                meta_map.remove(key);
            } else {
                meta_map.insert(key.to_string(), v.clone());
            }
        }
    }
    if !is_blacklisted {
        for stale_k in [
            "blacklistedReason",
            "blacklistedAt",
            "blacklistedBy",
            "blacklistSource",
        ] {
            map.remove(stale_k);
        }
        if let Some(Value::Array(top_tags)) = map.get_mut("tags") {
            top_tags.retain(|v| {
                !v.as_str()
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("blacklisted"))
            });
        }
    }
    if !is_displaced {
        for stale_k in [
            "is_displaced",
            "displacedReason",
            "displacedAt",
            "displacedBy",
        ] {
            map.remove(stale_k);
        }
        if map
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("DISPLACED"))
        {
            map.insert("status".to_string(), Value::String("ACTIVE".to_string()));
        }
        if let Some(Value::Object(reg_map)) = map.get_mut("Registration") {
            if reg_map
                .get("Status")
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("DISPLACED"))
            {
                reg_map.insert("Status".to_string(), Value::String("ACTIVE".to_string()));
            }
        }
        if let Some(Value::Array(top_tags)) = map.get_mut("tags") {
            top_tags.retain(|v| {
                !v.as_str().is_some_and(|s| {
                    let t = s.trim();
                    t.eq_ignore_ascii_case("displaced") || t == "विस्थापित"
                })
            });
        }
    }
    map.insert("metadata".to_string(), Value::Object(meta_map));

    if let Some(att) = op.get("attachments").filter(|v| v.is_array()) {
        map.insert("attachments".to_string(), att.clone());
    }
    if let Some(iatt) = op.get("insuranceAttachments").filter(|v| v.is_array()) {
        map.insert("insuranceAttachments".to_string(), iatt.clone());
    }
}

/// Applies ONLY live `tqmsSnapshot` onto an existing billed or confirmed `VehicleResource`
/// without overwriting `confirmedProfile`, top-level billing vehicle/owner fields,
/// `operationalMetadata`, or legacy `metadata`.
pub fn apply_tqms_snapshot_only(existing_inner: &Value, tqms_clean: &Value) -> Value {
    let mut updated = existing_inner.clone();
    let Some(map) = updated.as_object_mut() else {
        return updated;
    };

    let now_iso = Utc::now().to_rfc3339();
    let mut snap = tqms_clean.clone();
    if let Some(snap_map) = snap.as_object_mut() {
        snap_map.insert("syncedAt".to_string(), Value::String(now_iso.clone()));
    }
    map.insert("tqmsSnapshot".to_string(), snap);
    map.insert("tqmsSyncedAt".to_string(), Value::String(now_iso));

    if map
        .get("vehicleUid")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        if let Some(vid) = extract_tqms_vehicle_id(existing_inner)
            .or_else(|| extract_tqms_vehicle_id(tqms_clean))
        {
            map.insert("vehicleUid".to_string(), Value::String(format!("VUID-{vid}")));
        }
    }
    if map.get("version").and_then(Value::as_i64).is_none() {
        map.insert("version".to_string(), json!(1));
    }
    if map
        .get("tqmsVehicleId")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        if let Some(vid) = extract_tqms_vehicle_id(tqms_clean)
            .or_else(|| extract_tqms_vehicle_id(existing_inner))
        {
            map.insert("tqmsVehicleId".to_string(), Value::String(vid));
        }
    }

    // BE-05: Append newly added SanghBranch values onto protected rows without overwriting
    // confirmed owner/plate fields.
    if let Some(new_sb_raw) = narayani_core::extract_sangh_branch_from_value(tqms_clean) {
        let new_branches = narayani_core::split_sangh_branches(&new_sb_raw);
        if !new_branches.is_empty() {
            let existing_sb_raw = map
                .get("sanghBranch")
                .or_else(|| map.get("SanghBranch"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| narayani_core::extract_sangh_branch_from_value(existing_inner))
                .unwrap_or_default();
            let mut merged: Vec<String> = narayani_core::split_sangh_branches(&existing_sb_raw);
            let mut added = false;
            for nb in new_branches {
                let nb_slug = narayani_core::normalize_tenant_slug(&nb);
                if !merged
                    .iter()
                    .any(|eb| narayani_core::normalize_tenant_slug(eb) == nb_slug)
                {
                    merged.push(nb);
                    added = true;
                }
            }
            if added {
                let joined = merged.join(", ");
                map.insert("sanghBranch".to_string(), Value::String(joined.clone()));
                let owners_key = if map.contains_key("Owners") {
                    Some("Owners")
                } else if map.contains_key("owners") {
                    Some("owners")
                } else {
                    None
                };
                if let Some(ok) = owners_key {
                    if let Some(owners) = map.get_mut(ok).and_then(Value::as_array_mut) {
                        for o in owners {
                            if let Some(om) = o.as_object_mut() {
                                if om.contains_key("SanghBranch") {
                                    om.insert("SanghBranch".to_string(), Value::String(joined.clone()));
                                }
                                if om.contains_key("sanghBranch") {
                                    om.insert("sanghBranch".to_string(), Value::String(joined.clone()));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    if map
        .get("canonicalVehicleNumber")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        if let Some(plate) = extract_raw_plate(existing_inner).or_else(|| extract_raw_plate(tqms_clean)) {
            let c = canonical_plate_key(&plate);
            if !c.is_empty() {
                map.insert("canonicalVehicleNumber".to_string(), Value::String(c));
            }
        }
    }
    if !map.contains_key("confirmedProfile") {
        map.insert(
            "confirmedProfile".to_string(),
            extract_confirmed_profile(existing_inner),
        );
    }
    updated
}

pub fn initialize_confirmed_vehicle_inner(
    raw_vehicle: &Value,
    db_id: Option<i32>,
    tqms_snapshot: Option<&Value>,
) -> Value {
    let mut inner = if raw_vehicle.is_object() {
        raw_vehicle.clone()
    } else {
        json!({})
    };
    let Some(map) = inner.as_object_mut() else {
        return inner;
    };

    let vid = extract_tqms_vehicle_id(raw_vehicle)
        .or_else(|| tqms_snapshot.and_then(extract_tqms_vehicle_id));
    if let Some(ref v) = vid {
        map.entry("tqmsVehicleId".to_string())
            .or_insert_with(|| Value::String(v.clone()));
    }
    if map
        .get("vehicleUid")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        let uid = if let Some(ref v) = vid {
            format!("VUID-{v}")
        } else if let Some(id) = db_id {
            format!("VUID-DB-{id}")
        } else {
            format!(
                "VUID-{}",
                extract_raw_plate(raw_vehicle)
                    .map(|p| canonical_plate_key(&p))
                    .unwrap_or_else(|| "UNKNOWN".to_string())
            )
        };
        map.insert("vehicleUid".to_string(), Value::String(uid));
    }
    map.entry("version".to_string()).or_insert_with(|| json!(1));
    if let Some(plate) = extract_raw_plate(raw_vehicle) {
        let canon = canonical_plate_key(&plate);
        if !canon.is_empty() {
            map.insert("canonicalVehicleNumber".to_string(), Value::String(canon));
        }
    }
    let confirmed = extract_confirmed_profile(&Value::Object(map.clone()));
    map.insert("confirmedProfile".to_string(), confirmed);
    if let Some(snap) = tqms_snapshot {
        let mut s_val = snap.clone();
        let now_iso = Utc::now().to_rfc3339();
        if let Some(sm) = s_val.as_object_mut() {
            sm.insert("syncedAt".to_string(), Value::String(now_iso.clone()));
        }
        map.insert("tqmsSnapshot".to_string(), s_val);
        map.insert("tqmsSyncedAt".to_string(), Value::String(now_iso));
    }
    let op = extract_operational_metadata(&Value::Object(map.clone()));
    sync_operational_metadata_mirrors(&mut inner, &op);
    inner
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CanonicalOwnerTuple {
    role_group: String,
    owner_id: String,
    name_norm: String,
    phone_norm: String,
    address_norm: String,
    email_norm: String,
    citizenship_norm: String,
}

#[derive(Debug, Clone)]
struct ExtractedOwnerDisplay {
    name: String,
    phone: String,
    address: String,
    email: String,
    citizenship: String,
    tuple: CanonicalOwnerTuple,
}

fn classify_owner_role_group(owner_obj: &Value, index: usize, total: usize) -> String {
    let raw_type = owner_obj
        .get("Type")
        .or_else(|| owner_obj.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let low = raw_type.trim().to_ascii_lowercase();
    let is_sawari_dhani = owner_obj
        .get("IsSawariDhani")
        .or_else(|| owner_obj.get("isSawariDhani"))
        .or_else(|| owner_obj.get("isPaperOwner"))
        .or_else(|| owner_obj.get("IsPaperOwner"))
        .and_then(Value::as_bool);
    let is_sanchalak = owner_obj
        .get("IsSanchalak")
        .or_else(|| owner_obj.get("isSanchalak"))
        .and_then(Value::as_bool);

    // Explicit boolean role flags take precedence when unambiguous.
    if is_sawari_dhani == Some(true) && is_sanchalak != Some(true) {
        return if total == 1 && !low.contains("paper") && !low.contains("sawari") {
            "DHANI".to_string()
        } else {
            "PAPER".to_string()
        };
    }
    if is_sanchalak == Some(true) && is_sawari_dhani != Some(true) {
        return "SANCHALAK".to_string();
    }

    // Explicit textual Type markers.
    if low.contains("paper") || low.contains("sawari") {
        return "PAPER".to_string();
    }
    if low.contains("sanchalak") || low.contains("operator") || low.contains("driver") {
        return "SANCHALAK".to_string();
    }
    if low.contains("main") {
        return "DHANI".to_string();
    }
    if low.contains("dhani") {
        return if total >= 2 && index >= 1 {
            "PAPER".to_string()
        } else {
            "DHANI".to_string()
        };
    }

    // BE-04: Positional fallback aligned with frontend resolveTqmsVehicleOwners:
    // single owner -> DHANI; multi-owner without explicit role flag -> [0]=SANCHALAK, [1]=DHANI, [2+]=PAPER.
    if total >= 2 {
        match index {
            0 => "SANCHALAK".to_string(),
            1 => "DHANI".to_string(),
            _ => "PAPER".to_string(),
        }
    } else {
        "DHANI".to_string()
    }
}

fn sync_top_level_owner_fields(map: &mut Map<String, Value>, owners_val: &Value) {
    let Some(arr) = owners_val.as_array() else {
        return;
    };
    let extracted = extract_canonical_owners(&json!({ "Owners": arr }));
    let (dhani_name, dhani_phone, dhani_addr) = summarize_owners_by_role(&extracted, "DHANI");
    let (sanch_name, sanch_phone, sanch_addr) = summarize_owners_by_role(&extracted, "SANCHALAK");
    let primary_name = if !dhani_name.is_empty() {
        dhani_name
    } else {
        sanch_name.clone()
    };
    let primary_phone = if !dhani_phone.is_empty() {
        dhani_phone
    } else {
        sanch_phone
    };
    let primary_addr = if !dhani_addr.is_empty() {
        dhani_addr
    } else {
        sanch_addr
    };
    let primary_email = extracted
        .iter()
        .find(|o| o.tuple.role_group == "DHANI")
        .or_else(|| extracted.first())
        .map(|o| o.email.as_str())
        .unwrap_or("");
    if !primary_name.is_empty() {
        map.insert("ownerName".to_string(), Value::String(primary_name.clone()));
        map.insert("OwnerName".to_string(), Value::String(primary_name));
    } else {
        map.remove("ownerName");
        map.remove("OwnerName");
    }
    if !primary_phone.is_empty() {
        map.insert("phone".to_string(), Value::String(primary_phone.clone()));
        map.insert("ownerPhone".to_string(), Value::String(primary_phone));
    } else {
        map.remove("phone");
        map.remove("ownerPhone");
    }
    if !primary_addr.is_empty() {
        map.insert("address".to_string(), Value::String(primary_addr));
    } else {
        map.remove("address");
    }
    if !primary_email.is_empty() {
        map.insert("email".to_string(), Value::String(primary_email.to_string()));
    } else {
        map.remove("email");
    }
    if !sanch_name.is_empty() {
        map.insert("sanchalakName".to_string(), Value::String(sanch_name));
    } else {
        map.remove("sanchalakName");
    }
}

fn extract_canonical_owners(profile: &Value) -> Vec<ExtractedOwnerDisplay> {
    let arr_opt = profile
        .get("Owners")
        .or_else(|| profile.get("owners"))
        .and_then(Value::as_array);
    let mut out = Vec::new();
    if let Some(arr) = arr_opt {
        let total = arr.len();
        for (idx, o) in arr.iter().enumerate() {
            let name = o
                .get("Name")
                .or_else(|| o.get("name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let phone = o
                .get("Phone")
                .or_else(|| o.get("phone"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let address = o
                .get("Address")
                .or_else(|| o.get("address"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let email = o
                .get("Email")
                .or_else(|| o.get("email"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let citizenship = o
                .get("CitizenshipNumber")
                .or_else(|| o.get("citizenshipNumber"))
                .or_else(|| o.get("CitizenshipNo"))
                .or_else(|| o.get("citizenshipNo"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let owner_id = extract_string_or_int(o.get("OwnerId").or_else(|| o.get("ownerId")))
                .unwrap_or_default();
            // Intentionally ignore SanghBranch inside Owners[] (Multi-Sangh exclusion rule §5.2)
            out.push(ExtractedOwnerDisplay {
                tuple: CanonicalOwnerTuple {
                    role_group: classify_owner_role_group(o, idx, total),
                    owner_id: normalize_ascii_digits(&owner_id),
                    name_norm: normalize_ws_lower(&name),
                    phone_norm: normalize_phone_10(&phone),
                    address_norm: normalize_ws_lower(&address),
                    email_norm: email.trim().to_ascii_lowercase(),
                    citizenship_norm: normalize_ascii_digits(&citizenship)
                        .trim()
                        .to_ascii_lowercase(),
                },
                name,
                phone,
                address,
                email,
                citizenship,
            });
        }
    } else if let Some(name) = profile
        .get("ownerName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let phone = profile
            .get("phone")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let address = profile
            .get("address")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let email = profile
            .get("email")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let citizenship = profile
            .get("citizenshipNumber")
            .or_else(|| profile.get("CitizenshipNumber"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        out.push(ExtractedOwnerDisplay {
            tuple: CanonicalOwnerTuple {
                role_group: "DHANI".to_string(),
                owner_id: String::new(),
                name_norm: normalize_ws_lower(name),
                phone_norm: normalize_phone_10(&phone),
                address_norm: normalize_ws_lower(&address),
                email_norm: email.trim().to_ascii_lowercase(),
                citizenship_norm: normalize_ascii_digits(&citizenship)
                    .trim()
                    .to_ascii_lowercase(),
            },
            name: name.to_string(),
            phone,
            address,
            email,
            citizenship,
        });
    }
    out
}

fn extract_reg_status(profile: &Value) -> String {
    profile
        .get("Registration")
        .or_else(|| profile.get("registration"))
        .and_then(|r| r.get("Status").or_else(|| r.get("status")))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase())
        .unwrap_or_default()
}

fn extract_vehicle_type_str(profile: &Value) -> String {
    profile
        .get("VehicleType")
        .or_else(|| profile.get("vehicleType"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// Deterministic SHA-256 fingerprint of a vehicle profile.
/// Excludes `SanghBranch` / `sanghBranch` at root and inside `Owners[]` (§5.2),
/// normalizes Devanagari/ASCII digits and whitespace, and sorts owners to ignore order jitter (§5.3).
pub fn compute_vehicle_fingerprint(profile: &Value) -> String {
    let canonical_plate = extract_raw_plate(profile)
        .map(|p| canonical_plate_key(&p))
        .unwrap_or_default();
    let vehicle_id = extract_tqms_vehicle_id(profile).unwrap_or_default();
    let vehicle_type = normalize_ws_lower(&extract_vehicle_type_str(profile));
    let reg_status = extract_reg_status(profile);
    let mut owner_tuples: Vec<CanonicalOwnerTuple> = extract_canonical_owners(profile)
        .into_iter()
        .map(|o| o.tuple)
        .collect();
    owner_tuples.sort();
    let owners_json: Vec<Value> = owner_tuples
        .into_iter()
        .map(|o| {
            json!({
                "roleGroup": o.role_group,
                "ownerId": o.owner_id,
                "name": o.name_norm,
                "phone": o.phone_norm,
                "address": o.address_norm,
                "email": o.email_norm,
                "citizenship": o.citizenship_norm,
            })
        })
        .collect();
    let vehicle_type_id = extract_string_or_int(
        profile
            .get("VehicleTypeId")
            .or_else(|| profile.get("vehicleTypeId")),
    )
    .unwrap_or_default();
    let canonical_doc = json!({
        "canonicalPlate": canonical_plate,
        "vehicleId": vehicle_id,
        "vehicleType": vehicle_type,
        "vehicleTypeId": vehicle_type_id,
        "registrationStatus": reg_status,
        "owners": owners_json,
    });
    let serialized = serde_json::to_vec(&canonical_doc).unwrap_or_default();
    sha256_prefixed_hex(&serialized)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReconciliationDiffItem {
    pub key: String,
    pub label: String,
    pub billing_value: Value,
    pub tqms_value: Value,
    pub is_changed: bool,
    pub category: String,
}

#[derive(Debug, Clone)]
pub struct ProfileDiffResult {
    pub diffs: Vec<ReconciliationDiffItem>,
    pub requires_vehicle_decision: bool,
    pub requires_owner_decision: bool,
    pub plate_changed: bool,
    pub confirmed_fingerprint: String,
    pub tqms_fingerprint: String,
}

fn summarize_owners_by_role(owners: &[ExtractedOwnerDisplay], role_group: &str) -> (String, String, String) {
    let mut filtered: Vec<&ExtractedOwnerDisplay> = owners
        .iter()
        .filter(|o| o.tuple.role_group == role_group)
        .collect();
    filtered.sort_by(|a, b| a.tuple.cmp(&b.tuple));
    let names = filtered
        .iter()
        .map(|o| o.name.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(", ");
    let phones = filtered
        .iter()
        .map(|o| o.phone.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(", ");
    let addrs = filtered
        .iter()
        .map(|o| o.address.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(", ");
    (names, phones, addrs)
}

pub fn compare_profiles(confirmed: &Value, tqms: &Value) -> ProfileDiffResult {
    let confirmed_fp = compute_vehicle_fingerprint(confirmed);
    let tqms_fp = compute_vehicle_fingerprint(tqms);

    let mut diffs = Vec::new();
    let mut requires_vehicle_decision = false;
    let mut requires_owner_decision = false;
    let mut plate_changed = false;

    let c_plate = extract_raw_plate(confirmed).unwrap_or_default();
    let t_plate = extract_raw_plate(tqms).unwrap_or_default();
    if !t_plate.is_empty()
        && canonical_plate_key(&c_plate) != canonical_plate_key(&t_plate)
    {
        plate_changed = true;
        requires_vehicle_decision = true;
        diffs.push(ReconciliationDiffItem {
            key: "vehicleNumber".to_string(),
            label: "सवारी नम्बर".to_string(),
            billing_value: Value::String(c_plate),
            tqms_value: Value::String(t_plate),
            is_changed: true,
            category: "vehicle".to_string(),
        });
    }

    let c_vid = extract_tqms_vehicle_id(confirmed).unwrap_or_default();
    let t_vid = extract_tqms_vehicle_id(tqms).unwrap_or_default();
    if !t_vid.is_empty() && !c_vid.is_empty() && c_vid != t_vid {
        requires_vehicle_decision = true;
        diffs.push(ReconciliationDiffItem {
            key: "vehicleId".to_string(),
            label: "सवारी आईडी".to_string(),
            billing_value: Value::String(c_vid),
            tqms_value: Value::String(t_vid),
            is_changed: true,
            category: "vehicle".to_string(),
        });
    }

    let c_vtype = extract_vehicle_type_str(confirmed);
    let t_vtype = extract_vehicle_type_str(tqms);
    let c_vtype_id = extract_string_or_int(
        confirmed
            .get("VehicleTypeId")
            .or_else(|| confirmed.get("vehicleTypeId")),
    )
    .unwrap_or_default();
    let t_vtype_id = extract_string_or_int(
        tqms.get("VehicleTypeId")
            .or_else(|| tqms.get("vehicleTypeId")),
    )
    .unwrap_or_default();
    if (!t_vtype.is_empty() && normalize_ws_lower(&c_vtype) != normalize_ws_lower(&t_vtype))
        || (!t_vtype_id.is_empty() && !c_vtype_id.is_empty() && c_vtype_id != t_vtype_id)
    {
        requires_vehicle_decision = true;
        diffs.push(ReconciliationDiffItem {
            key: "vehicleType".to_string(),
            label: "सवारी प्रकार".to_string(),
            billing_value: Value::String(if c_vtype.is_empty() { c_vtype_id } else { c_vtype }),
            tqms_value: Value::String(if t_vtype.is_empty() { t_vtype_id } else { t_vtype }),
            is_changed: true,
            category: "vehicle".to_string(),
        });
    }

    let c_reg = extract_reg_status(confirmed);
    let t_reg = extract_reg_status(tqms);
    if !t_reg.is_empty() && !c_reg.is_empty() && c_reg != t_reg {
        requires_vehicle_decision = true;
        diffs.push(ReconciliationDiffItem {
            key: "registrationStatus".to_string(),
            label: "दर्ता स्थिति".to_string(),
            billing_value: Value::String(c_reg),
            tqms_value: Value::String(t_reg),
            is_changed: true,
            category: "vehicle".to_string(),
        });
    }

    let c_owners = extract_canonical_owners(confirmed);
    let t_owners = extract_canonical_owners(tqms);

    let mut c_owner_tuples: Vec<&CanonicalOwnerTuple> = c_owners.iter().map(|o| &o.tuple).collect();
    let mut t_owner_tuples: Vec<&CanonicalOwnerTuple> = t_owners.iter().map(|o| &o.tuple).collect();
    c_owner_tuples.sort();
    t_owner_tuples.sort();

    if !t_owners.is_empty() && c_owner_tuples != t_owner_tuples {
        // BE-06: Only raise owner-identity diffs (requires_owner_decision = true) when a normalized
        // owner name changed OR both sides carry non-empty differing ownerIds.
        let owner_ids_diverge = |c_list: &[ExtractedOwnerDisplay], t_list: &[ExtractedOwnerDisplay], role: &str| -> bool {
            let c_ids: Vec<&str> = c_list
                .iter()
                .filter(|o| o.tuple.role_group == role)
                .map(|o| o.tuple.owner_id.trim())
                .filter(|s| !s.is_empty())
                .collect();
            let t_ids: Vec<&str> = t_list
                .iter()
                .filter(|o| o.tuple.role_group == role)
                .map(|o| o.tuple.owner_id.trim())
                .filter(|s| !s.is_empty())
                .collect();
            !c_ids.is_empty() && !t_ids.is_empty() && c_ids != t_ids
        };

        let (c_d_name, c_d_phone, c_d_addr) = summarize_owners_by_role(&c_owners, "DHANI");
        let (t_d_name, t_d_phone, t_d_addr) = summarize_owners_by_role(&t_owners, "DHANI");

        if normalize_ws_lower(&c_d_name) != normalize_ws_lower(&t_d_name)
            || owner_ids_diverge(&c_owners, &t_owners, "DHANI")
        {
            requires_owner_decision = true;
            diffs.push(ReconciliationDiffItem {
                key: "ownerName".to_string(),
                label: "धनीको नाम".to_string(),
                billing_value: Value::String(c_d_name),
                tqms_value: Value::String(t_d_name),
                is_changed: true,
                category: "owner".to_string(),
            });
        }
        if normalize_phone_10(&c_d_phone) != normalize_phone_10(&t_d_phone) {
            diffs.push(ReconciliationDiffItem {
                key: "ownerPhone".to_string(),
                label: "धनीको फोन".to_string(),
                billing_value: Value::String(c_d_phone),
                tqms_value: Value::String(t_d_phone),
                is_changed: true,
                category: "contact".to_string(),
            });
        }
        if !t_d_addr.is_empty() && normalize_ws_lower(&c_d_addr) != normalize_ws_lower(&t_d_addr) {
            diffs.push(ReconciliationDiffItem {
                key: "ownerAddress".to_string(),
                label: "धनीको ठेगाना".to_string(),
                billing_value: Value::String(c_d_addr),
                tqms_value: Value::String(t_d_addr),
                is_changed: true,
                category: "contact".to_string(),
            });
        }

        let (c_s_name, c_s_phone, _) = summarize_owners_by_role(&c_owners, "SANCHALAK");
        let (t_s_name, t_s_phone, _) = summarize_owners_by_role(&t_owners, "SANCHALAK");
        if normalize_ws_lower(&c_s_name) != normalize_ws_lower(&t_s_name)
            || owner_ids_diverge(&c_owners, &t_owners, "SANCHALAK")
        {
            requires_owner_decision = true;
            diffs.push(ReconciliationDiffItem {
                key: "sanchalak".to_string(),
                label: "संचालक विवरण".to_string(),
                billing_value: Value::String(c_s_name),
                tqms_value: Value::String(t_s_name),
                is_changed: true,
                category: "owner".to_string(),
            });
        } else if normalize_phone_10(&c_s_phone) != normalize_phone_10(&t_s_phone) {
            diffs.push(ReconciliationDiffItem {
                key: "sanchalakPhone".to_string(),
                label: "संचालकको फोन".to_string(),
                billing_value: Value::String(c_s_phone),
                tqms_value: Value::String(t_s_phone),
                is_changed: true,
                category: "contact".to_string(),
            });
        }

        let (c_p_name, c_p_phone, _) = summarize_owners_by_role(&c_owners, "PAPER");
        let (t_p_name, t_p_phone, _) = summarize_owners_by_role(&t_owners, "PAPER");
        if normalize_ws_lower(&c_p_name) != normalize_ws_lower(&t_p_name)
            || owner_ids_diverge(&c_owners, &t_owners, "PAPER")
        {
            requires_owner_decision = true;
            diffs.push(ReconciliationDiffItem {
                key: "paperOwner".to_string(),
                label: "सवारी धनी (कागजात)".to_string(),
                billing_value: Value::String(c_p_name),
                tqms_value: Value::String(t_p_name),
                is_changed: true,
                category: "owner".to_string(),
            });
        } else if normalize_phone_10(&c_p_phone) != normalize_phone_10(&t_p_phone) {
            diffs.push(ReconciliationDiffItem {
                key: "paperOwnerPhone".to_string(),
                label: "सवारी धनी (कागजात) फोन".to_string(),
                billing_value: Value::String(c_p_phone),
                tqms_value: Value::String(t_p_phone),
                is_changed: true,
                category: "contact".to_string(),
            });
        }
    }

    ProfileDiffResult {
        diffs,
        requires_vehicle_decision,
        requires_owner_decision,
        plate_changed,
        confirmed_fingerprint: confirmed_fp,
        tqms_fingerprint: tqms_fp,
    }
}

// =========================================================================
// 3. Read-Only Evaluation Engine & Blacklist / Similarity / Alias Resolvers
// =========================================================================

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct EvaluateReconciliationRequest {
    #[serde(alias = "vehicle_resource_id")]
    pub vehicle_resource_id: Option<String>,
    #[serde(alias = "vehicle_uid")]
    pub vehicle_uid: Option<String>,
    #[serde(alias = "vehicle_number")]
    pub vehicle_number: Option<String>,
    #[serde(alias = "tqms_vehicle_id", alias = "vehicleId", alias = "vehicle_id")]
    pub tqms_vehicle_id: Option<String>,
    #[serde(alias = "tqms_snapshot")]
    pub tqms_snapshot: Option<Value>,
    #[serde(alias = "tqms_snapshot_fetched_at")]
    pub tqms_snapshot_fetched_at: Option<String>,
    #[serde(alias = "sangh_branch")]
    pub sangh_branch: Option<String>,
    #[serde(alias = "include_receipts")]
    pub include_receipts: Option<bool>,
    #[serde(alias = "receipts_limit")]
    pub receipts_limit: Option<usize>,
    #[serde(alias = "include_similar_candidates")]
    pub include_similar_candidates: Option<bool>,
    #[serde(alias = "include_route_details")]
    pub include_route_details: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlacklistStatus {
    pub is_blacklisted: bool,
    pub reason: Option<String>,
    pub matched_via: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconciliationPermissions {
    pub can_reconcile: bool,
    pub can_confirm_number_change: bool,
    pub can_change_owner: bool,
    pub missing_permissions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptSummary {
    pub id: String,
    pub bill_number: String,
    pub vehicle_number: String,
    pub fiscal_year: String,
    pub billing_date: String,
    pub period_end: String,
    pub total: Value,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimilarVehicleCandidate {
    pub vehicle_resource_id: String,
    pub vehicle_uid: String,
    pub tqms_vehicle_id: Option<String>,
    pub vehicle_number: String,
    pub owner_name: String,
    pub phone: String,
    pub is_blacklisted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blacklisted_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vehicle_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default)]
    pub score: i32,
    pub match_reason: String,
    #[serde(default)]
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconciliationEvaluation {
    pub success: bool,
    pub status: String,
    pub vehicle_uid: Option<String>,
    pub vehicle_resource_id: Option<String>,
    pub version: Option<i64>,
    pub has_billing_history: bool,
    pub tqms_fingerprint: String,
    pub confirmed_fingerprint: Option<String>,
    pub is_deferred_for_current_tqms: bool,
    pub blacklist: BlacklistStatus,
    pub permissions: ReconciliationPermissions,
    pub requires_vehicle_decision: bool,
    pub requires_owner_decision: bool,
    pub diffs: Vec<ReconciliationDiffItem>,
    pub billing_vehicle: Option<Value>,
    pub tqms_vehicle: Option<Value>,
    pub similar_candidates: Vec<SimilarVehicleCandidate>,
    pub receipts: Vec<ReceiptSummary>,
    pub route_permit: Option<Value>,
}

fn bill_is_non_cancelled(inner: &Value) -> bool {
    let status = inner
        .get("status")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase())
        .unwrap_or_else(|| "PAID".to_string());
    !matches!(
        status.as_str(),
        "DELETED" | "AMENDED" | "ROLLED_BACK" | "CANCELLED" | "CANCELED" | "VOID"
    )
}

fn bill_counts_as_membership_history(inner: &Value) -> bool {
    if !bill_is_non_cancelled(inner) {
        return false;
    }
    match inner
        .get("billingType")
        .or_else(|| inner.get("billing_type"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => true,
        Some(bt) => bt.eq_ignore_ascii_case("MEMBERSHIP"),
    }
}

fn collect_vehicle_alias_sets(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    vehicle_uid: Option<&str>,
    tqms_vid: Option<&str>,
    plate: Option<&str>,
) -> (HashSet<String>, HashSet<String>, HashSet<i32>, Option<String>) {
    collect_vehicle_alias_sets_inner(cache, tenant_ctx, vehicle_uid, tqms_vid, plate, false)
}

fn collect_vehicle_alias_sets_for_blacklist(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    vehicle_uid: Option<&str>,
    tqms_vid: Option<&str>,
    plate: Option<&str>,
) -> (HashSet<String>, HashSet<String>, HashSet<i32>, Option<String>) {
    collect_vehicle_alias_sets_inner(cache, tenant_ctx, vehicle_uid, tqms_vid, plate, true)
}

fn collect_vehicle_alias_sets_inner(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    vehicle_uid: Option<&str>,
    tqms_vid: Option<&str>,
    plate: Option<&str>,
    include_reused_historical_plates: bool,
) -> (HashSet<String>, HashSet<String>, HashSet<i32>, Option<String>) {
    let req_vid_norm = tqms_vid
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| normalize_ascii_digits(s).to_ascii_lowercase());
    let req_plate_canon = plate
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(canonical_plate_key)
        .filter(|s| !s.is_empty());

    if !cache.is_history_dirty() && (include_reused_historical_plates || req_vid_norm.is_none()) {
        let (vids, canon_plates, db_ids, resolved_uid, _) = cache
            .derived()
            .history_search_for_tenant(tenant_ctx)
            .collect_identities(vehicle_uid, tqms_vid, plate);
        return (vids, canon_plates, db_ids, resolved_uid);
    }

    let mut vids: HashSet<String> = HashSet::new();
    let mut canon_plates: HashSet<String> = HashSet::new();
    let mut db_ids: HashSet<i32> = HashSet::new();
    let mut resolved_uid: Option<String> = vehicle_uid
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if let Some(ref v) = req_vid_norm {
        vids.insert(v.clone());
    }
    if let Some(ref c) = req_plate_canon {
        canon_plates.insert(c.clone());
    }

    // Scan history chains for matching vehicleUid, vid, or canonical plate.
    // Item 9: When `req_vid_norm` is `Some(B)` and `include_reused_historical_plates` is false,
    // do NOT expand through historical plates of a DIFFERENT `VehicleId: A` whose current plate != P.
    if let Ok(histories) = cache.read_all_scoped(ResourceName::VehicleHistoryResource, tenant_ctx) {
        for h in histories {
            let Some(inner) = h.inner_content.as_ref() else {
                continue;
            };
            let h_uid = inner
                .get("vehicleUid")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut h_vids: HashSet<String> = HashSet::new();
            let mut h_plates: HashSet<String> = HashSet::new();
            let mut h_db_ids: HashSet<i32> = HashSet::new();
            let cur_vid_norm = extract_string_or_int(inner.get("currentVehicleId"))
                .map(|s| normalize_ascii_digits(s.trim()).to_ascii_lowercase())
                .filter(|s| !s.is_empty());
            let cur_plate_canon = inner
                .get("currentVehicleNumber")
                .and_then(Value::as_str)
                .map(canonical_plate_key)
                .filter(|s| !s.is_empty());

            if let Some(ref cvid) = cur_vid_norm {
                h_vids.insert(cvid.clone());
            }
            if let Some(ref cp) = cur_plate_canon {
                h_plates.insert(cp.clone());
            }
            if let Some(cdb) = inner.get("currentDbId").and_then(Value::as_i64) {
                h_db_ids.insert(cdb as i32);
            }
            if let Some(nodes) = inner.get("history").and_then(Value::as_array) {
                for node in nodes {
                    for k in ["previousVehicleId", "newVehicleId"] {
                        if let Some(v) = extract_string_or_int(node.get(k)) {
                            h_vids.insert(normalize_ascii_digits(&v).to_ascii_lowercase());
                        }
                    }
                    for k in [
                        "previousVehicleNumber",
                        "newVehicleNumber",
                        "previousNormalizedNumber",
                        "newNormalizedNumber",
                    ] {
                        if let Some(p) = node.get(k).and_then(Value::as_str) {
                            let c = canonical_plate_key(p);
                            if !c.is_empty() {
                                h_plates.insert(c);
                            }
                        }
                    }
                    for k in ["previousDbId", "newDbId"] {
                        if let Some(id) = node.get(k).and_then(Value::as_i64) {
                            h_db_ids.insert(id as i32);
                        }
                    }
                }
            }

            let uid_hit = resolved_uid.as_deref().is_some_and(|u| h_uid == Some(u));
            let vid_hit = h_vids.iter().any(|v| vids.contains(v));
            let plate_hit = h_plates.iter().any(|p| canon_plates.contains(p));
            if uid_hit || vid_hit || plate_hit {
                if !include_reused_historical_plates && !uid_hit && !vid_hit {
                    if let Some(ref rv) = req_vid_norm {
                        let chain_has_other_vid = !h_vids.is_empty() && !h_vids.contains(rv);
                        let moved_to_other_plate = match (cur_plate_canon.as_deref(), req_plate_canon.as_deref()) {
                            (Some(cp), Some(rp)) => cp != rp,
                            _ => false,
                        };
                        if chain_has_other_vid && moved_to_other_plate {
                            continue;
                        }
                        if chain_has_other_vid {
                            continue;
                        }
                    }
                }
                if resolved_uid.is_none() {
                    resolved_uid = h_uid.map(String::from);
                }
                vids.extend(h_vids);
                canon_plates.extend(h_plates);
                db_ids.extend(h_db_ids);
            }
        }
    }

    (vids, canon_plates, db_ids, resolved_uid)
}

fn bill_matches_vehicle_scope(
    bill: &DatabaseResource,
    target_uid: Option<&str>,
    vids: &HashSet<String>,
    canon_plates: &HashSet<String>,
) -> bool {
    let Some(inner) = bill.inner_content.as_ref() else {
        return false;
    };
    if let Some(uid) = target_uid {
        let b_uid = inner
            .get("vehicleUid")
            .or_else(|| inner.pointer("/vehicle/vehicleUid"))
            .and_then(Value::as_str)
            .map(str::trim);
        if b_uid == Some(uid) {
            return true;
        }
    }
    let b_vid = extract_string_or_int(
        inner
            .pointer("/vehicle/id")
            .or_else(|| inner.pointer("/vehicle/vehicleId"))
            .or_else(|| inner.get("vehicleId")),
    );
    if let Some(ref v) = b_vid {
        if vids.contains(&normalize_ascii_digits(v).to_ascii_lowercase()) {
            return true;
        }
    }
    let b_plate = inner
        .pointer("/vehicle/vehicleNumber")
        .or_else(|| inner.pointer("/vehicle/VehicleNumber"))
        .or_else(|| inner.get("vehicleNumber"))
        .and_then(Value::as_str);
    if let Some(p) = b_plate {
        let c = canonical_plate_key(p);
        if !c.is_empty() && canon_plates.contains(&c) {
            return true;
        }
    }
    false
}

fn count_active_bills_for_vehicle(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    res: &DatabaseResource,
) -> usize {
    let Some(inner) = res.inner_content.as_ref() else {
        return 0;
    };
    let uid = inner
        .get("vehicleUid")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let vid = extract_tqms_vehicle_id(inner);
    let plate = extract_raw_plate(inner);
    let (vids, canon_plates, db_ids, resolved_uid) = collect_vehicle_alias_sets(
        cache,
        tenant_ctx,
        uid,
        vid.as_deref(),
        plate.as_deref(),
    );
    let effective_uid = resolved_uid.as_deref().or(uid);
    if let Some(bills_map) = cache.cache.get(&ResourceName::BillResource) {
        if cache.report_index.receipts.len() == bills_map.len() {
            let mut uid_set: HashSet<String> = HashSet::new();
            if let Some(u) = effective_uid {
                uid_set.insert(u.to_string());
            }
            let mut lookup_plates: HashSet<String> = HashSet::with_capacity(canon_plates.len() * 3);
            for p in &canon_plates {
                if !p.is_empty() {
                    lookup_plates.insert(p.clone());
                    if let Some(n) = narayani_core::normalize_vehicle_number(p) {
                        lookup_plates.insert(n);
                    }
                    if let Some(c) = narayani_plate::canonical_normalized_key(p) {
                        lookup_plates.insert(c);
                    }
                }
            }
            if !uid_set.is_empty()
                || !vids.is_empty()
                || !db_ids.is_empty()
                || !lookup_plates.is_empty()
            {
                let ids = cache.report_index.receipt_ids_for_vehicle_and_uids(
                    &uid_set,
                    &vids,
                    &db_ids,
                    &lookup_plates,
                );
                return ids
                    .into_iter()
                    .filter_map(|id| bills_map.get(&id))
                    .filter(|b| {
                        tenant_ctx.allows_resource(b)
                            && b.inner_content
                                .as_ref()
                                .is_some_and(bill_counts_as_membership_history)
                            && bill_matches_vehicle_scope(b, effective_uid, &vids, &canon_plates)
                    })
                    .count();
            }
        }
    }
    cache
        .read_all_scoped(ResourceName::BillResource, tenant_ctx)
        .unwrap_or_default()
        .into_iter()
        .filter(|b| {
            b.inner_content
                .as_ref()
                .is_some_and(bill_counts_as_membership_history)
                && bill_matches_vehicle_scope(b, effective_uid, &vids, &canon_plates)
        })
        .count()
}

fn follow_merged_target<'a>(
    cache: &'a crate::cache::Cache,
    mut res: &'a DatabaseResource,
) -> &'a DatabaseResource {
    let mut hops = 0usize;
    while hops < 5 {
        let Some(inner) = res.inner_content.as_ref() else {
            break;
        };
        if !is_merged_vehicle(inner) {
            break;
        }
        let Some(target_id) = inner
            .get("mergedIntoId")
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .filter(|&id| id > 0)
        else {
            break;
        };
        let Some(next) = cache.read_ref(ResourceName::VehicleResource, target_id as i32) else {
            break;
        };
        res = next;
        hops += 1;
    }
    res
}

fn resolve_matched_vehicle<'a>(
    cache: &'a crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    req_db_id: Option<i32>,
    target_uid: Option<&str>,
    vids: &HashSet<String>,
    canon_plates: &HashSet<String>,
    hist_db_ids: &HashSet<i32>,
) -> Option<&'a DatabaseResource> {
    if let Some(id) = req_db_id {
        if let Some(r) = cache.read_ref(ResourceName::VehicleResource, id) {
            if tenant_ctx.allows_resource(r) {
                return Some(follow_merged_target(cache, r));
            }
        }
    }

    let tenant_slug_match = tenant_slug_from_ctx(tenant_ctx);
    let candidate_compatible = |r: &DatabaseResource, score: i32| -> bool {
        let Some(inner) = r.inner_content.as_ref() else {
            return false;
        };
        if is_merged_vehicle(inner) {
            return false;
        }
        // Item 9: When caller supplied non-empty VehicleId(s) (`vids`) and candidate has a DIFFERENT
        // non-empty VehicleId, never match via fallback plate/db_id (score < 90).
        if score < 90 && !vids.is_empty() {
            if let Some(r_vid) = extract_tqms_vehicle_id(inner).map(|v| v.to_ascii_lowercase()) {
                if !r_vid.is_empty() && !vids.contains(&r_vid) {
                    return false;
                }
            }
        }
        // Consult vehicle_distinct_links before any fallback candidate match.
        if score < 100 {
            let c_uid = extract_or_derive_vehicle_uid(r, None);
            let req_vid_first = vids.iter().next().map(String::as_str);
            let req_plate_first = canon_plates.iter().next().map(String::as_str);
            if is_pair_marked_distinct(
                cache,
                &tenant_slug_match,
                r,
                &c_uid,
                req_vid_first,
                req_plate_first,
            ) {
                return false;
            }
        }
        true
    };

    let mut candidates: Vec<(i32, &DatabaseResource)> = if cache.is_vehicles_index_fresh() {
        let mut best_by_idx: FxHashMap<usize, i32> = FxHashMap::default();
        let derived = cache.derived_snapshot();
        let vri = &derived.vehicle_read_index;
        let bucket = cache.cache.get(&ResourceName::VehicleResource);
        let mut consider = |idx: usize, score: i32| {
            let entry = best_by_idx.entry(idx).or_insert(0);
            if score > *entry {
                *entry = score;
            }
        };
        if let Some(uid) = target_uid {
            if let Some(idxs) = vri.by_uid.get(uid) {
                for &idx in idxs {
                    consider(idx, 100);
                }
            }
        }
        for vid in vids {
            if let Some(idxs) = vri.by_vehicle_id.get(vid.as_str()) {
                for &idx in idxs {
                    consider(idx, 90);
                }
            }
        }
        for plate in canon_plates {
            if !plate.is_empty() {
                if let Some(idxs) = vri.by_plate_norm.get(plate.as_str()) {
                    for &idx in idxs {
                        consider(idx, 80);
                    }
                }
            }
        }
        for did in hist_db_ids {
            if let Some(&idx) = vri.by_db_id.get(did) {
                consider(idx, 70);
            }
        }

        let mut out = Vec::with_capacity(best_by_idx.len());
        if let Some(bucket) = bucket {
            for (idx, score) in best_by_idx {
                let pv = &vri.vehicles[idx];
                if pv.is_merged || !vri.allows_vehicle(pv, tenant_ctx) {
                    continue;
                }
                if let Some(r) = bucket.get(&pv.db_id) {
                    if candidate_compatible(r, score) {
                        out.push((score, r));
                    }
                }
            }
        }
        out
    } else {
        let scoped_vehicles = cache
            .read_all_scoped(ResourceName::VehicleResource, tenant_ctx)
            .unwrap_or_default();

        let mut out: Vec<(i32, &DatabaseResource)> = Vec::new();
        for r in scoped_vehicles {
            let Some(inner) = r.inner_content.as_ref() else {
                continue;
            };
            if is_merged_vehicle(inner) {
                continue;
            }
            let r_uid = inner
                .get("vehicleUid")
                .and_then(Value::as_str)
                .map(str::trim);
            let r_vid = extract_tqms_vehicle_id(inner).map(|v| v.to_ascii_lowercase());
            let r_plate = extract_raw_plate(inner).map(|p| canonical_plate_key(&p));

            let score = if target_uid.is_some() && r_uid == target_uid {
                100
            } else if r_vid.as_ref().is_some_and(|v| vids.contains(v)) {
                90
            } else if r_plate
                .as_ref()
                .is_some_and(|p| !p.is_empty() && canon_plates.contains(p))
            {
                80
            } else if r.id.is_some_and(|id| hist_db_ids.contains(&id)) {
                70
            } else {
                0
            };
            if score > 0 && candidate_compatible(r, score) {
                out.push((score, r));
            }
        }
        out
    };

    if candidates.len() <= 1 {
        return candidates
            .pop()
            .map(|(_, r)| follow_merged_target(cache, r));
    }

    candidates
        .into_iter()
        .max_by_key(|(match_score, r)| {
            let bills = count_active_bills_for_vehicle(cache, tenant_ctx, r);
            let confirmed = r
                .inner_content
                .as_ref()
                .is_some_and(|v| v.get("confirmedProfile").is_some_and(|c| c.is_object()));
            (*match_score, bills, confirmed, r.id.unwrap_or(0))
        })
        .map(|(_, r)| follow_merged_target(cache, r))
}

fn check_vehicle_and_alias_blacklist(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    matched_vehicle: Option<&DatabaseResource>,
    target_uid: Option<&str>,
    vids: &HashSet<String>,
    canon_plates: &HashSet<String>,
) -> BlacklistStatus {
    let check_inner_blacklist = |inner: &Value| -> Option<Option<String>> {
        if crate::billing_actions::is_vehicle_blacklisted(inner) {
            let reason = inner
                .pointer("/operationalMetadata/blacklistedReason")
                .or_else(|| inner.pointer("/metadata/blacklistedReason"))
                .or_else(|| inner.get("blacklistedReason"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from);
            Some(reason)
        } else {
            None
        }
    };

    if let Some(mv) = matched_vehicle {
        if let Some(inner) = mv.inner_content.as_ref() {
            if let Some(reason) = check_inner_blacklist(inner) {
                return BlacklistStatus {
                    is_blacklisted: true,
                    reason,
                    matched_via: Some("DIRECT".to_string()),
                };
            }
        }
    }

    if cache.is_vehicles_index_fresh() {
        let derived = cache.derived_snapshot();
        let vri = &derived.vehicle_read_index;
        let bucket = cache.cache.get(&ResourceName::VehicleResource);
        let mut seen_idx: FxHashSet<usize> = FxHashSet::default();
        let mut check_alias_indices = |idxs: &[usize]| -> Option<BlacklistStatus> {
            let bucket = bucket?;
            for &idx in idxs {
                if !seen_idx.insert(idx) {
                    continue;
                }
                let pv = &vri.vehicles[idx];
                if matched_vehicle.is_some_and(|mv| mv.id == Some(pv.db_id)) {
                    continue;
                }
                if !vri.allows_vehicle(pv, tenant_ctx) {
                    continue;
                }
                if let Some(r) = bucket.get(&pv.db_id) {
                    if let Some(inner) = r.inner_content.as_ref() {
                        if let Some(reason) = check_inner_blacklist(inner) {
                            return Some(BlacklistStatus {
                                is_blacklisted: true,
                                reason,
                                matched_via: Some("VEHICLE_UID_ALIAS".to_string()),
                            });
                        }
                    }
                }
            }
            None
        };
        if let Some(uid) = target_uid {
            if let Some(idxs) = vri.by_uid.get(uid) {
                if let Some(bl) = check_alias_indices(idxs) {
                    return bl;
                }
            }
        }
        for vid in vids {
            if let Some(idxs) = vri.by_vehicle_id.get(vid.as_str()) {
                if let Some(bl) = check_alias_indices(idxs) {
                    return bl;
                }
            }
        }
        for plate in canon_plates {
            if !plate.is_empty() {
                if let Some(idxs) = vri.by_plate_norm.get(plate.as_str()) {
                    if let Some(bl) = check_alias_indices(idxs) {
                        return bl;
                    }
                }
            }
        }
    } else if let Ok(vehicles) = cache.read_all_scoped(ResourceName::VehicleResource, tenant_ctx) {
        for r in vehicles {
            if matched_vehicle.is_some_and(|mv| mv.id == r.id) {
                continue;
            }
            let Some(inner) = r.inner_content.as_ref() else {
                continue;
            };
            let uid_hit = target_uid.is_some()
                && inner.get("vehicleUid").and_then(Value::as_str) == target_uid;
            let vid_hit = extract_tqms_vehicle_id(inner)
                .is_some_and(|v| vids.contains(&v.to_ascii_lowercase()));
            let plate_hit = extract_raw_plate(inner)
                .map(|p| canonical_plate_key(&p))
                .is_some_and(|p| !p.is_empty() && canon_plates.contains(&p));
            if uid_hit || vid_hit || plate_hit {
                if let Some(reason) = check_inner_blacklist(inner) {
                    return BlacklistStatus {
                        is_blacklisted: true,
                        reason,
                        matched_via: Some("VEHICLE_UID_ALIAS".to_string()),
                    };
                }
            }
        }
    }

    if !cache.is_history_dirty() {
        let derived = cache.derived();
        let hist_idx = derived.history_search_for_tenant(tenant_ctx);
        let mut hist_blacklisted = if target_uid.is_some() {
            hist_idx.collect_identities(target_uid, None, None).4
        } else {
            false
        };
        if !hist_blacklisted {
            for vid in vids {
                if hist_idx.collect_identities(None, Some(vid.as_str()), None).4 {
                    hist_blacklisted = true;
                    break;
                }
            }
        }
        if !hist_blacklisted {
            for plate in canon_plates {
                if !plate.is_empty()
                    && hist_idx
                        .collect_identities(None, None, Some(plate.as_str()))
                        .4
                {
                    hist_blacklisted = true;
                    break;
                }
            }
        }
        if hist_blacklisted {
            return BlacklistStatus {
                is_blacklisted: true,
                reason: Some("Blacklisted in vehicle history record".to_string()),
                matched_via: Some("HISTORY_TAG".to_string()),
            };
        }
    } else if let Ok(histories) = cache.read_all_scoped(ResourceName::VehicleHistoryResource, tenant_ctx) {
        for h in histories {
            let Some(inner) = h.inner_content.as_ref() else {
                continue;
            };
            let has_bl_tag = inner
                .get("currentTags")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter()
                        .any(|t| t.as_str().is_some_and(|s| s.eq_ignore_ascii_case("blacklisted")))
                });
            if !has_bl_tag {
                continue;
            }
            let (h_db_ids, h_vids, h_norms, h_canons) =
                narayani_vehicle_history::extract_all_identifiers_and_canon_from_history(inner);
            let _ = h_db_ids;
            let uid_hit = target_uid.is_some()
                && inner.get("vehicleUid").and_then(Value::as_str) == target_uid;
            let vid_hit = h_vids
                .iter()
                .any(|v| vids.contains(&normalize_ascii_digits(v).to_ascii_lowercase()))
                || extract_string_or_int(inner.get("currentVehicleId"))
                    .is_some_and(|v| vids.contains(&normalize_ascii_digits(&v).to_ascii_lowercase()));
            let plate_hit = inner
                .get("currentVehicleNumber")
                .and_then(Value::as_str)
                .is_some_and(|p| canon_plates.contains(&canonical_plate_key(p)))
                || h_norms.iter().any(|p| {
                    let c = canonical_plate_key(p);
                    !c.is_empty() && canon_plates.contains(&c)
                })
                || h_canons.iter().any(|c| {
                    let ck = canonical_plate_key(c);
                    !ck.is_empty() && canon_plates.contains(&ck)
                });
            if uid_hit || vid_hit || plate_hit {
                return BlacklistStatus {
                    is_blacklisted: true,
                    reason: Some("Blacklisted in vehicle history record".to_string()),
                    matched_via: Some("HISTORY_TAG".to_string()),
                };
            }
        }
    }

    BlacklistStatus {
        is_blacklisted: false,
        reason: None,
        matched_via: None,
    }
}

pub fn compute_distinct_pair_hash(
    source_vehicle_uid: &str,
    target_tqms_vehicle_id: Option<&str>,
    target_plate: Option<&str>,
) -> String {
    let vid_norm = target_tqms_vehicle_id
        .map(|s| normalize_ascii_digits(s.trim()))
        .unwrap_or_default();
    let plate_canon = target_plate
        .map(canonical_plate_key)
        .unwrap_or_default();
    let raw = format!(
        "{}|{}|{}",
        source_vehicle_uid.trim(),
        vid_norm,
        plate_canon
    );
    sha256_prefixed_hex(raw.as_bytes())
}

fn is_pair_marked_distinct(
    cache: &crate::cache::Cache,
    tenant_slug: &str,
    source_res: &DatabaseResource,
    source_uid: &str,
    target_vid: Option<&str>,
    target_plate: Option<&str>,
) -> bool {
    let pair_hash = compute_distinct_pair_hash(source_uid, target_vid, target_plate);
    if cache.has_vehicle_distinct_link(tenant_slug, &pair_hash) {
        return true;
    }
    let tgt_canon = target_plate.map(canonical_plate_key).unwrap_or_default();
    let tgt_vid_norm = target_vid
        .map(|s| normalize_ascii_digits(s.trim()))
        .unwrap_or_default();
    if let Some(arr) = source_res
        .external_content
        .as_ref()
        .and_then(|e| e.get("verifiedDistinctFrom"))
        .and_then(Value::as_array)
    {
        for item in arr {
            let i_vid = extract_string_or_int(item.get("tqmsVehicleId").or_else(|| item.get("vehicleId")))
                .map(|v| normalize_ascii_digits(&v))
                .unwrap_or_default();
            let i_plate = item
                .get("vehicleNumber")
                .or_else(|| item.get("canonicalVehicleNumber"))
                .and_then(Value::as_str)
                .map(canonical_plate_key)
                .unwrap_or_default();
            if (!tgt_vid_norm.is_empty() && i_vid == tgt_vid_norm)
                || (!tgt_canon.is_empty() && i_plate == tgt_canon)
            {
                return true;
            }
        }
    }
    false
}

fn find_similar_candidates(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    tenant_slug: &str,
    target_vid: Option<&str>,
    target_plate: Option<&str>,
    tqms_profile: Option<&Value>,
) -> Vec<SimilarVehicleCandidate> {
    let Some(t_plate) = target_plate.map(str::trim).filter(|s| !s.is_empty()) else {
        return Vec::new();
    };
    let t_canon = canonical_plate_key(t_plate);
    if t_canon.is_empty() {
        return Vec::new();
    }
    let t_tail4 = trailing_four_digits(&t_canon);
    let t_owners = tqms_profile
        .map(extract_canonical_owners)
        .unwrap_or_default();
    let t_phones: HashSet<String> = t_owners
        .iter()
        .map(|o| o.tuple.phone_norm.clone())
        .filter(|s| !s.is_empty())
        .collect();
    let t_names: HashSet<String> = t_owners
        .iter()
        .map(|o| o.tuple.name_norm.clone())
        .filter(|s| !s.is_empty())
        .collect();
    let t_owner_ids: HashSet<String> = t_owners
        .iter()
        .map(|o| o.tuple.owner_id.clone())
        .filter(|s| !s.is_empty())
        .collect();

    let mut out = Vec::new();
    let scoped_vehicles: Vec<&DatabaseResource> = if cache.is_vehicles_index_fresh() {
        let derived = cache.derived_snapshot();
        let vri = &derived.vehicle_read_index;
        let Some(bucket) = cache.cache.get(&ResourceName::VehicleResource) else {
            return out;
        };
        let idxs = vri.indices_for_tenant(tenant_ctx);
        let mut hits = Vec::new();
        for &idx in idxs.iter() {
            let pv = &vri.vehicles[idx];
            if pv.is_merged || pv.db_id <= 0 || pv.vehicle_number.is_empty() {
                continue;
            }
            let c_canon = canonical_plate_key(&pv.vehicle_number);
            if c_canon.is_empty() {
                continue;
            }
            let tail_hit = t_tail4.as_ref().is_some_and(|t4| {
                trailing_four_digits(&c_canon).as_ref() == Some(t4)
            });
            let lev_hit = levenshtein_distance(&t_canon, &c_canon) <= 2;
            if (tail_hit || lev_hit) && vri.allows_vehicle(pv, tenant_ctx) {
                if let Some(r) = bucket.get(&pv.db_id) {
                    hits.push(r);
                }
            }
        }
        hits
    } else {
        let Ok(vehicles) = cache.read_all_scoped(ResourceName::VehicleResource, tenant_ctx) else {
            return out;
        };
        vehicles
    };

    for r in scoped_vehicles {
        let Some(inner) = r.inner_content.as_ref() else {
            continue;
        };
        if is_merged_vehicle(inner) {
            continue;
        }
        let Some(db_id) = r.id else {
            continue;
        };
        let c_plate = extract_raw_plate(inner).unwrap_or_default();
        let c_canon = canonical_plate_key(&c_plate);
        if c_canon.is_empty() {
            continue;
        }
        let tail_hit = t_tail4.as_ref().is_some_and(|t4| {
            trailing_four_digits(&c_canon).as_ref() == Some(t4)
        });
        let lev_hit = levenshtein_distance(&t_canon, &c_canon) <= 2;
        if !tail_hit && !lev_hit {
            continue;
        }

        let c_profile = extract_confirmed_profile(inner);
        let c_owners = extract_canonical_owners(&c_profile);
        let owner_signal = if t_owners.is_empty() {
            // If TQMS profile owners aren't known yet, still allow trailing4/levenshtein candidate when trailing4 matches
            tail_hit
        } else {
            c_owners.iter().any(|co| {
                (!co.tuple.phone_norm.is_empty() && t_phones.contains(&co.tuple.phone_norm))
                    || (!co.tuple.name_norm.is_empty() && t_names.contains(&co.tuple.name_norm))
                    || (!co.tuple.owner_id.is_empty() && t_owner_ids.contains(&co.tuple.owner_id))
            })
        };
        if !owner_signal {
            continue;
        }

        let c_uid = extract_or_derive_vehicle_uid(r, None);
        if is_pair_marked_distinct(
            cache,
            tenant_slug,
            r,
            &c_uid,
            target_vid,
            Some(t_plate),
        ) {
            continue;
        }

        let op = extract_operational_metadata(inner);
        let is_bl = op
            .get("isBlacklisted")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || crate::billing_actions::is_vehicle_blacklisted(inner);
        let blacklisted_reason = inner
            .pointer("/operationalMetadata/blacklistedReason")
            .or_else(|| inner.pointer("/metadata/blacklistedReason"))
            .or_else(|| inner.get("blacklistedReason"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let vehicle_type = {
            let vt = extract_vehicle_type_str(&c_profile);
            if vt.is_empty() {
                let vt2 = extract_vehicle_type_str(inner);
                (!vt2.is_empty()).then_some(vt2)
            } else {
                Some(vt)
            }
        };
        let branch = narayani_core::extract_sangh_branch_from_resource(r);
        let (owner_name, phone, _) = summarize_owners_by_role(&c_owners, "DHANI");
        let mut reasons: Vec<String> = Vec::new();
        let mut score = 0i32;
        if tail_hit {
            reasons.push("TRAILING_4_DIGITS".to_string());
            score += 40;
        }
        if lev_hit {
            reasons.push("PLATE_SIMILAR".to_string());
            score += 35;
        }
        if owner_signal && !t_owners.is_empty() {
            reasons.push("OWNER_MATCH".to_string());
            score += 25;
        }
        if is_bl {
            reasons.push("BLACKLISTED".to_string());
        }
        let match_reason = match (tail_hit, lev_hit) {
            (true, true) => "TRAILING_4_DIGITS_AND_PLATE_SIMILAR".to_string(),
            (true, false) => "TRAILING_4_DIGITS_AND_OWNER_SIGNAL".to_string(),
            (false, true) => "PLATE_LEVENSHTEIN_AND_OWNER_SIGNAL".to_string(),
            (false, false) => "OWNER_SIGNAL".to_string(),
        };
        out.push(SimilarVehicleCandidate {
            vehicle_resource_id: db_id.to_string(),
            vehicle_uid: c_uid,
            tqms_vehicle_id: extract_tqms_vehicle_id(inner),
            vehicle_number: c_plate,
            owner_name,
            phone,
            is_blacklisted: is_bl,
            blacklisted_reason,
            vehicle_type,
            branch,
            score,
            match_reason,
            reasons,
        });
    }
    out
}

fn resolve_vehicle_category_fields(
    cache: &crate::cache::Cache,
    tenant_branch: Option<&str>,
    vehicle_type: &str,
    existing_inner: Option<&Value>,
) -> (Value, Value) {
    let existing_id = existing_inner
        .and_then(|i| i.get("vehicleCategoryId"))
        .filter(|v| !v.is_null())
        .cloned();
    let existing_name = existing_inner
        .and_then(|i| i.get("vehicleCategoryName"))
        .filter(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty()))
        .cloned();
    if existing_id.is_some() && existing_name.is_some() {
        return (existing_id.unwrap(), existing_name.unwrap());
    }
    let slug = tenant_branch
        .map(narayani_core::normalize_tenant_slug)
        .filter(|s| !s.is_empty());
    let derived = cache.derived();
    let resolved = derived
        .category_lookup
        .resolve_for_tenant(slug.as_deref(), vehicle_type);
    let cat_id = existing_id.unwrap_or_else(|| {
        resolved
            .map(|c| json!(c.id))
            .unwrap_or(Value::Null)
    });
    let cat_name = existing_name.unwrap_or_else(|| {
        resolved
            .map(|c| Value::String(c.name.clone()))
            .unwrap_or(Value::Null)
    });
    (cat_id, cat_name)
}

fn build_billing_vehicle_dto(
    res: &DatabaseResource,
    uid: &str,
    cache: &crate::cache::Cache,
) -> Value {
    let inner = res.inner_content.as_ref().unwrap_or(&Value::Null);
    let confirmed = extract_confirmed_profile(inner);
    let op = extract_operational_metadata(inner);
    let owners = extract_canonical_owners(&confirmed);
    let (dhani_name, dhani_phone, dhani_addr) = summarize_owners_by_role(&owners, "DHANI");
    let (sanch_name, sanch_phone, _) = summarize_owners_by_role(&owners, "SANCHALAK");
    let (paper_name, _, _) = summarize_owners_by_role(&owners, "PAPER");
    let display_owner = if !dhani_name.is_empty() {
        dhani_name
    } else {
        sanch_name.clone()
    };
    let display_phone = if !dhani_phone.is_empty() {
        dhani_phone
    } else {
        sanch_phone
    };
    let db_id_str = res.id.map(|i| i.to_string()).unwrap_or_default();
    let vtype = extract_vehicle_type_str(&confirmed);
    let branch_opt = narayani_core::extract_sangh_branch_from_resource(res);
    let (cat_id, cat_name) =
        resolve_vehicle_category_fields(cache, branch_opt.as_deref(), &vtype, Some(inner));

    json!({
        "id": db_id_str,
        "vehicleUid": uid,
        "vehicleResourceId": db_id_str,
        "version": extract_vehicle_version(inner),
        "tqmsVehicleId": extract_tqms_vehicle_id(&confirmed).or_else(|| extract_tqms_vehicle_id(inner)),
        "vehicleNumber": extract_raw_plate(&confirmed).or_else(|| extract_raw_plate(inner)).unwrap_or_default(),
        "vehicleType": vtype,
        "tqmsVehicleTypeId": confirmed.get("VehicleTypeId").or_else(|| inner.get("VehicleTypeId")).cloned().unwrap_or(Value::Null),
        "vehicleCategoryId": cat_id,
        "vehicleCategoryName": cat_name,
        "ownerName": display_owner,
        "operatorName": if sanch_name.is_empty() { Value::Null } else { Value::String(sanch_name) },
        "paperOwner": if paper_name.is_empty() { Value::Null } else { Value::String(paper_name) },
        "phone": display_phone,
        "smsPhone": op.get("smsPhone").cloned().unwrap_or(Value::Null),
        "ownerAddress": dhani_addr,
        "branch": branch_opt,
        "managementTags": op.get("managementTags").cloned().unwrap_or_else(|| json!([])),
        "customTags": op.get("customTags").cloned().unwrap_or_else(|| json!([])),
        "isDisplaced": op.get("isDisplaced").cloned().unwrap_or(json!(false)),
        "isBlacklisted": op.get("isBlacklisted").cloned().unwrap_or(json!(false)),
        "resourceContent": inner,
    })
}

fn build_tqms_vehicle_dto(tqms: &Value, cache: &crate::cache::Cache) -> Value {
    let owners = extract_canonical_owners(tqms);
    let (dhani_name, dhani_phone, dhani_addr) = summarize_owners_by_role(&owners, "DHANI");
    let (sanch_name, sanch_phone, _) = summarize_owners_by_role(&owners, "SANCHALAK");
    let (paper_name, _, _) = summarize_owners_by_role(&owners, "PAPER");
    let display_owner = if !dhani_name.is_empty() {
        dhani_name
    } else {
        sanch_name.clone()
    };
    let display_phone = if !dhani_phone.is_empty() {
        dhani_phone
    } else {
        sanch_phone
    };
    let vtype = extract_vehicle_type_str(tqms);
    let branch_opt = narayani_core::extract_sangh_branch_from_value(tqms);
    let (cat_id, cat_name) =
        resolve_vehicle_category_fields(cache, branch_opt.as_deref(), &vtype, Some(tqms));
    json!({
        "tqmsVehicleId": extract_tqms_vehicle_id(tqms),
        "vehicleNumber": extract_raw_plate(tqms).unwrap_or_default(),
        "vehicleType": vtype,
        "tqmsVehicleTypeId": tqms.get("VehicleTypeId").or_else(|| tqms.get("vehicleTypeId")).cloned().unwrap_or(Value::Null),
        "vehicleCategoryId": cat_id,
        "vehicleCategoryName": cat_name,
        "ownerName": display_owner,
        "operatorName": if sanch_name.is_empty() { Value::Null } else { Value::String(sanch_name) },
        "paperOwner": if paper_name.is_empty() { Value::Null } else { Value::String(paper_name) },
        "phone": display_phone,
        "ownerAddress": dhani_addr,
        "branch": branch_opt,
        "resourceContent": tqms,
    })
}

fn evaluate_caller_reconcile_permissions(
    req: Option<&HttpRequest>,
    cache: &crate::cache::Cache,
    branch_id: Option<i64>,
) -> ReconciliationPermissions {
    let Some(req) = req else {
        return ReconciliationPermissions {
            can_reconcile: true,
            can_confirm_number_change: true,
            can_change_owner: true,
            missing_permissions: Vec::new(),
        };
    };

    let check_any = |actions: &[&str]| -> bool {
        let out = crate::permissions::check_any_request_permission_from_cache(
            req,
            cache,
            "VehicleResource",
            actions,
            branch_id,
        );
        match out {
            crate::permissions::PermissionCheckOutcome::Allowed { .. } => true,
            crate::permissions::PermissionCheckOutcome::FallbackLegacy => req
                .extensions()
                .get::<crate::auth::Claims>()
                .is_none_or(|c| {
                    c.role.is_admin_or_above() || c.role == crate::roles::Roles::Operator
                }),
            crate::permissions::PermissionCheckOutcome::Denied { .. } => false,
        }
    };

    let can_reconcile = check_any(&[
        narayani_auth::action::RECONCILE,
        narayani_auth::action::UPDATE,
    ]);
    let can_confirm_number_change = check_any(&[narayani_auth::action::CONFIRM_NUMBER_CHANGE]);
    let can_change_owner = {
        let member_chk = crate::permissions::check_any_request_permission_from_cache(
            req,
            cache,
            "MemberResource",
            &[narayani_auth::action::CHANGE_OWNER],
            branch_id,
        );
        match member_chk {
            crate::permissions::PermissionCheckOutcome::Allowed { .. } => true,
            crate::permissions::PermissionCheckOutcome::FallbackLegacy => req
                .extensions()
                .get::<crate::auth::Claims>()
                .is_none_or(|c| {
                    c.role.is_admin_or_above() || c.role == crate::roles::Roles::Operator
                }),
            crate::permissions::PermissionCheckOutcome::Denied { .. } => {
                // Grace fallback to VehicleResource:RECONCILE/UPDATE unless MemberResource:CHANGE_OWNER was explicitly denied in policy
                let explicitly_denied = req
                    .extensions()
                    .get::<crate::auth::Claims>()
                    .and_then(|c| {
                        crate::permissions::resolve_effective_policy_from_cache(
                            req,
                            cache,
                            Some(&crate::actions::resolve_request_tenant_context_from_cache(req, cache, None).sangh_branch().unwrap_or("default")),
                        )
                        .map(|eff| {
                            let _ = c;
                            eff.deny
                                .get("MemberResource")
                                .is_some_and(|acts| {
                                    acts.iter().any(|a| a.eq_ignore_ascii_case("CHANGE_OWNER"))
                                })
                        })
                    })
                    .unwrap_or(false);
                if explicitly_denied {
                    false
                } else {
                    can_reconcile
                }
            }
        }
    };

    let mut missing = Vec::new();
    if !can_reconcile {
        missing.push("VehicleResource:RECONCILE".to_string());
    }
    if !can_confirm_number_change {
        missing.push("VehicleResource:CONFIRM_NUMBER_CHANGE".to_string());
    }
    if !can_change_owner {
        missing.push("MemberResource:CHANGE_OWNER".to_string());
    }

    ReconciliationPermissions {
        can_reconcile,
        can_confirm_number_change,
        can_change_owner,
        missing_permissions: missing,
    }
}

pub fn evaluate_reconciliation_from_cache(
    req: Option<&HttpRequest>,
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    input: &EvaluateReconciliationRequest,
    route_permit: Option<Value>,
) -> ReconciliationEvaluation {
    let req_db_id = input
        .vehicle_resource_id
        .as_deref()
        .and_then(|s| s.trim().parse::<i32>().ok());
    let req_vid = input
        .tqms_vehicle_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(normalize_ascii_digits)
        .or_else(|| input.tqms_snapshot.as_ref().and_then(extract_tqms_vehicle_id));
    let req_plate = input
        .vehicle_number
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| input.tqms_snapshot.as_ref().and_then(extract_raw_plate));
    let req_uid = input
        .vehicle_uid
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (vids, canon_plates, hist_db_ids, resolved_uid) = collect_vehicle_alias_sets(
        cache,
        tenant_ctx,
        req_uid,
        req_vid.as_deref(),
        req_plate.as_deref(),
    );

    let matched_vehicle = resolve_matched_vehicle(
        cache,
        tenant_ctx,
        req_db_id,
        resolved_uid.as_deref().or(req_uid),
        &vids,
        &canon_plates,
        &hist_db_ids,
    );

    let effective_uid = matched_vehicle
        .map(|r| extract_or_derive_vehicle_uid(r, resolved_uid.as_deref()))
        .or(resolved_uid)
        .or_else(|| req_uid.map(String::from));

    // Re-expand alias sets using matched vehicle's confirmed fields so we catch all sibling bills & blacklists
    let mut all_vids = vids;
    let mut all_plates = canon_plates;
    if let Some(mv_inner) = matched_vehicle.and_then(|r| r.inner_content.as_ref()) {
        if let Some(v) = extract_tqms_vehicle_id(mv_inner) {
            all_vids.insert(v);
        }
        if let Some(p) = extract_raw_plate(mv_inner) {
            let c = canonical_plate_key(&p);
            if !c.is_empty() {
                all_plates.insert(c);
            }
        }
        if let Some(uid) = effective_uid.as_deref() {
            let (ev, ep, _, _) = collect_vehicle_alias_sets(
                cache,
                tenant_ctx,
                Some(uid),
                extract_tqms_vehicle_id(mv_inner).as_deref(),
                extract_raw_plate(mv_inner).as_deref(),
            );
            all_vids.extend(ev);
            all_plates.extend(ep);
        }
    }

    let (bl_vids, bl_plates, _, _) = collect_vehicle_alias_sets_for_blacklist(
        cache,
        tenant_ctx,
        effective_uid.as_deref(),
        req_vid.as_deref(),
        req_plate.as_deref(),
    );
    let mut check_vids = all_vids.clone();
    check_vids.extend(bl_vids);
    let mut check_plates = all_plates.clone();
    check_plates.extend(bl_plates);
    let blacklist = check_vehicle_and_alias_blacklist(
        cache,
        tenant_ctx,
        matched_vehicle,
        effective_uid.as_deref(),
        &check_vids,
        &check_plates,
    );

    // Collect receipts & has_billing_history from RAM cache (O(1) via ReportIndex when aligned)
    let include_receipts = input.include_receipts.unwrap_or(true);
    let receipts_limit = input.receipts_limit.unwrap_or(50).min(200);
    let mut matched_bills: Vec<&DatabaseResource> =
        if let Some(bills_map) = cache.cache.get(&ResourceName::BillResource) {
            if cache.report_index.receipts.len() == bills_map.len() {
                let mut uid_set: HashSet<String> = HashSet::new();
                if let Some(u) = effective_uid.as_deref() {
                    uid_set.insert(u.to_string());
                }
                let mut lookup_plates: HashSet<String> =
                    HashSet::with_capacity(all_plates.len() * 3);
                for p in &all_plates {
                    if !p.is_empty() {
                        lookup_plates.insert(p.clone());
                        if let Some(n) = narayani_core::normalize_vehicle_number(p) {
                            lookup_plates.insert(n);
                        }
                        if let Some(c) = narayani_plate::canonical_normalized_key(p) {
                            lookup_plates.insert(c);
                        }
                    }
                }
                static EMPTY_DB_IDS: std::sync::LazyLock<HashSet<i32>> =
                    std::sync::LazyLock::new(HashSet::new);
                let ids = cache.report_index.receipt_ids_for_vehicle_and_uids(
                    &uid_set,
                    &all_vids,
                    &EMPTY_DB_IDS,
                    &lookup_plates,
                );
                ids.into_iter()
                    .filter_map(|id| bills_map.get(&id))
                    .filter(|b| {
                        tenant_ctx.allows_resource(b)
                            && bill_matches_vehicle_scope(
                                b,
                                effective_uid.as_deref(),
                                &all_vids,
                                &all_plates,
                            )
                    })
                    .collect()
            } else {
                cache
                    .read_all_scoped(ResourceName::BillResource, tenant_ctx)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|b| {
                        bill_matches_vehicle_scope(
                            b,
                            effective_uid.as_deref(),
                            &all_vids,
                            &all_plates,
                        )
                    })
                    .collect()
            }
        } else {
            Vec::new()
        };

    matched_bills.sort_by(|a, b| {
        let key = |r: &DatabaseResource| {
            let inner = r.inner_content.as_ref().unwrap_or(&Value::Null);
            let pay = inner
                .get("paymentDate")
                .or_else(|| inner.get("billingDate"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            (pay, r.id.unwrap_or(0))
        };
        key(b).cmp(&key(a))
    });

    let has_billing_history = matched_bills
        .iter()
        .any(|b| b.inner_content.as_ref().is_some_and(bill_counts_as_membership_history));

    let receipts: Vec<ReceiptSummary> = if include_receipts {
        matched_bills
            .iter()
            .filter(|b| b.inner_content.as_ref().is_some_and(bill_is_non_cancelled))
            .take(receipts_limit)
            .map(|b| {
                let inner = b.inner_content.as_ref().unwrap_or(&Value::Null);
                ReceiptSummary {
                    id: b.id.map(|i| i.to_string()).unwrap_or_default(),
                    bill_number: inner
                        .get("receiptNumber")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    vehicle_number: inner
                        .pointer("/vehicle/vehicleNumber")
                        .or_else(|| inner.get("vehicleNumber"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    fiscal_year: inner
                        .get("fiscalYear")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    billing_date: inner
                        .get("billingDate")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    period_end: inner
                        .get("periodEnd")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    total: inner.get("total").cloned().unwrap_or(json!(0)),
                    status: inner
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("PAID")
                        .to_string(),
                }
            })
            .collect()
    } else {
        Vec::new()
    };

    let tqms_source = input.tqms_snapshot.clone().or_else(|| {
        matched_vehicle
            .and_then(|r| r.inner_content.as_ref())
            .and_then(|v| v.get("tqmsSnapshot").cloned())
    });
    let tqms_for_diff = tqms_source.clone().unwrap_or_else(|| {
        let mut obj = Map::new();
        if let Some(ref vid) = req_vid {
            obj.insert("VehicleId".to_string(), Value::String(vid.clone()));
        }
        if let Some(ref p) = req_plate {
            obj.insert("VehicleNumber".to_string(), Value::String(p.clone()));
        }
        Value::Object(obj)
    });
    let tqms_fingerprint = compute_vehicle_fingerprint(&tqms_for_diff);

    let branch_id_opt = matched_vehicle
        .and_then(|r| r.inner_content.as_ref())
        .and_then(crate::permissions::extract_branch_id_from_value)
        .or_else(|| req.and_then(crate::permissions::extract_branch_id_from_req));
    let permissions = evaluate_caller_reconcile_permissions(req, cache, branch_id_opt);

    let tenant_slug = tenant_ctx
        .sangh_branch()
        .map(normalize_tenant_slug)
        .unwrap_or_else(|| "default".to_string());

    if let Some(mv) = matched_vehicle {
        let inner = mv.inner_content.as_ref().unwrap_or(&Value::Null);
        let confirmed = extract_confirmed_profile(inner);
        let diff_res = compare_profiles(&confirmed, &tqms_for_diff);
        let deferred_fp = inner
            .pointer("/reconciliationState/deferredTqmsFingerprint")
            .and_then(Value::as_str)
            .map(str::trim);
        let is_deferred = deferred_fp == Some(tqms_fingerprint.as_str());
        let uid = effective_uid.unwrap_or_else(|| extract_or_derive_vehicle_uid(mv, None));

        let status = if blacklist.is_blacklisted {
            "BLACKLISTED"
        } else if !has_billing_history {
            "NEW_VEHICLE"
        } else if diff_res.diffs.is_empty() || is_deferred {
            "MATCHED"
        } else {
            "RECONCILIATION_REQUIRED"
        };

        return ReconciliationEvaluation {
            success: true,
            status: status.to_string(),
            vehicle_uid: Some(uid.clone()),
            vehicle_resource_id: mv.id.map(|i| i.to_string()),
            version: Some(extract_vehicle_version(inner)),
            has_billing_history,
            tqms_fingerprint,
            confirmed_fingerprint: Some(diff_res.confirmed_fingerprint),
            is_deferred_for_current_tqms: is_deferred,
            blacklist,
            permissions,
            requires_vehicle_decision: diff_res.requires_vehicle_decision,
            requires_owner_decision: diff_res.requires_owner_decision,
            diffs: if is_deferred { Vec::new() } else { diff_res.diffs },
            billing_vehicle: Some(build_billing_vehicle_dto(mv, &uid, cache)),
            tqms_vehicle: tqms_source.as_ref().map(|t| build_tqms_vehicle_dto(t, cache)),
            similar_candidates: Vec::new(),
            receipts,
            route_permit,
        };
    }

    // No matched VehicleResource found -> check similar physical candidates
    let include_similar = input.include_similar_candidates.unwrap_or(true);
    let similar_candidates = if include_similar {
        find_similar_candidates(
            cache,
            tenant_ctx,
            &tenant_slug,
            req_vid.as_deref(),
            req_plate.as_deref(),
            tqms_source.as_ref(),
        )
    } else {
        Vec::new()
    };

    let status = if blacklist.is_blacklisted {
        "BLACKLISTED"
    } else if !similar_candidates.is_empty() {
        "IDENTITY_LINK_REQUIRED"
    } else {
        "NEW_VEHICLE"
    };

    ReconciliationEvaluation {
        success: true,
        status: status.to_string(),
        vehicle_uid: effective_uid,
        vehicle_resource_id: None,
        version: None,
        has_billing_history,
        tqms_fingerprint,
        confirmed_fingerprint: None,
        is_deferred_for_current_tqms: false,
        blacklist,
        permissions,
        requires_vehicle_decision: false,
        requires_owner_decision: false,
        diffs: Vec::new(),
        billing_vehicle: None,
        tqms_vehicle: tqms_source.as_ref().map(|t| build_tqms_vehicle_dto(t, cache)),
        similar_candidates,
        receipts,
        route_permit,
    }
}

// =========================================================================
// 4. Shared Error, Idempotency & Optimistic Write Helpers
// =========================================================================

fn json_error(status: StatusCode, code: &str, message: impl Into<String>) -> HttpResponse {
    HttpResponse::build(status).json(json!({
        "success": false,
        "code": code,
        "message": message.into(),
    }))
}

fn tenant_slug_from_ctx(ctx: &narayani_core::TenantContext) -> String {
    ctx.sangh_branch()
        .map(normalize_tenant_slug)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "default".to_string())
}

fn actor_email_from_req(req: &HttpRequest) -> Option<String> {
    req.extensions()
        .get::<crate::auth::Claims>()
        .map(|c| c.sub.clone())
}

async fn check_idempotency(
    s_data: &ServerData,
    tenant_slug: &str,
    endpoint: &str,
    key_opt: Option<&str>,
    req_hash: &str,
) -> Result<Option<HttpResponse>, HttpResponse> {
    let Some(key) = key_opt.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    {
        let cache = s_data.cache.read().await;
        if let Some((stored_hash, status, body)) =
            cache.get_idempotency_cached(tenant_slug, endpoint, key)
        {
            if stored_hash != req_hash {
                return Err(json_error(
                    StatusCode::CONFLICT,
                    "IDEMPOTENCY_KEY_REUSE_MISMATCH",
                    "Idempotency-Key was already used with a different request payload",
                ));
            }
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
            return Ok(Some(HttpResponse::build(code).json(body)));
        }
    }
    if let Ok(Some(rec)) = s_data.db.get_idempotency_key(tenant_slug, endpoint, key).await {
        if rec.request_hash != req_hash {
            return Err(json_error(
                StatusCode::CONFLICT,
                "IDEMPOTENCY_KEY_REUSE_MISMATCH",
                "Idempotency-Key was already used with a different request payload",
            ));
        }
        let status = u16::try_from(rec.status_code).unwrap_or(200);
        s_data.cache.write().await.put_idempotency_cached(
            tenant_slug,
            endpoint,
            key,
            rec.request_hash,
            status,
            rec.response_json.clone(),
        );
        let code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
        return Ok(Some(HttpResponse::build(code).json(rec.response_json)));
    }
    Ok(None)
}

async fn save_idempotency(
    s_data: &ServerData,
    tenant_slug: &str,
    endpoint: &str,
    key_opt: Option<&str>,
    req_hash: &str,
    status_code: u16,
    response_json: &Value,
) {
    let Some(key) = key_opt.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    s_data.cache.write().await.put_idempotency_cached(
        tenant_slug,
        endpoint,
        key,
        req_hash.to_string(),
        status_code,
        response_json.clone(),
    );
    let _ = s_data
        .db
        .store_idempotency_key(&IdempotencyKeyRecord {
            tenant_slug: tenant_slug.to_string(),
            endpoint: endpoint.to_string(),
            idempotency_key: key.to_string(),
            request_hash: req_hash.to_string(),
            status_code: i32::from(status_code),
            response_json: response_json.clone(),
        })
        .await;
}

async fn read_vehicle_scoped(
    req: &HttpRequest,
    s_data: &ServerData,
    id: i32,
    tenant_ctx: &narayani_core::TenantContext,
) -> Result<DatabaseResource, HttpResponse> {
    let cached = {
        let cache = s_data.cache.read().await;
        cache.read(ResourceName::VehicleResource, id)
    };
    let found = match cached {
        Some(r) => Some(r),
        None => s_data
            .db
            .read_resource(ResourceName::VehicleResource, id)
            .await
            .ok()
            .filter(|r| r.id.is_some()),
    };
    let Some(res) = found else {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            "VEHICLE_NOT_FOUND",
            format!("VehicleResource {id} not found"),
        ));
    };
    if !tenant_ctx.allows_resource(&res) {
        let target_b = narayani_core::extract_sangh_branch_from_resource(&res);
        let denied = crate::permissions::build_tenant_denied_body(
            &format!(
                "Forbidden: cannot modify VehicleResource {} from another sanghBranch ({}).",
                id,
                target_b.as_deref().unwrap_or("unassigned")
            ),
            Some("VehicleResource"),
            Some(crate::permissions::action::UPDATE),
            target_b,
            Vec::new(),
            false,
        );
        return Err(crate::permissions::forbidden_response(denied));
    }
    let _ = req;
    Ok(res)
}

async fn version_conflict_response(
    req: &HttpRequest,
    s_data: &ServerData,
    tenant_ctx: &narayani_core::TenantContext,
    vehicle: &DatabaseResource,
    tqms_snapshot: Option<Value>,
) -> HttpResponse {
    let current_version = vehicle
        .inner_content
        .as_ref()
        .map(extract_vehicle_version)
        .unwrap_or(1);
    let eval = {
        let cache = s_data.cache.read().await;
        evaluate_reconciliation_from_cache(
            Some(req),
            &cache,
            tenant_ctx,
            &EvaluateReconciliationRequest {
                vehicle_resource_id: vehicle.id.map(|i| i.to_string()),
                tqms_snapshot,
                include_receipts: Some(true),
                receipts_limit: Some(10),
                include_similar_candidates: Some(false),
                include_route_details: Some(false),
                ..Default::default()
            },
            None,
        )
    };
    HttpResponse::Conflict().json(json!({
        "success": false,
        "code": "VERSION_CONFLICT",
        "message": format!("Version conflict: current VehicleResource version is {current_version}"),
        "currentVersion": current_version,
        "latestEvaluation": eval,
    }))
}

async fn enforce_vehicle_action(
    req: &HttpRequest,
    s_data: &ServerData,
    resource: &str,
    actions: &[&str],
    legacy_msg: &str,
    branch_id: Option<i64>,
) -> Result<(), HttpResponse> {
    let outcome = crate::permissions::enforce_any_request_permission(
        req,
        s_data,
        resource,
        actions,
        branch_id,
    )
    .await;
    if let Some(denied) = outcome.denied_body() {
        return Err(crate::permissions::forbidden_response(denied));
    }
    if matches!(
        outcome,
        crate::permissions::PermissionCheckOutcome::FallbackLegacy
    ) {
        if let Some(claims) = req.extensions().get::<crate::auth::Claims>() {
            let allowed = claims.role.is_admin_or_above()
                || claims.role == crate::roles::Roles::Operator;
            if !allowed {
                let denied = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(req).as_deref(),
                    &[
                        crate::roles::Roles::Admin,
                        crate::roles::Roles::Operator,
                        crate::roles::Roles::SuperAdmin,
                    ],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some(resource),
                    actions.first().copied(),
                    Some(legacy_msg),
                );
                return Err(crate::permissions::forbidden_response(denied));
            }
        }
    }
    Ok(())
}

// =========================================================================
// 5. HTTP Handlers: Evaluate, Commit, Identity Link/Mark-Distinct, PATCH
// =========================================================================

/// `POST /api/v1/vehicles/reconcile/evaluate`
pub async fn evaluate_vehicle_reconciliation(
    payload: web::Json<EvaluateReconciliationRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let perm = crate::permissions::enforce_any_request_permission(
        &req,
        &s_data,
        "BillResource",
        &[crate::permissions::action::CREATE],
        crate::permissions::extract_branch_id_from_req(&req),
    )
    .await;
    if perm.denied_body().is_some() {
        let v_perm = crate::permissions::enforce_any_request_permission(
            &req,
            &s_data,
            "VehicleResource",
            &[crate::permissions::action::READ],
            crate::permissions::extract_branch_id_from_req(&req),
        )
        .await;
        if let Some(denied) = v_perm.denied_body() {
            return crate::permissions::forbidden_response(denied);
        }
    }

    let mut input = payload.into_inner();
    crate::views::ensure_cache_buckets_loaded(
        &s_data,
        &[
            ResourceName::VehicleResource,
            ResourceName::VehicleCategoryResource,
            ResourceName::BillResource,
            ResourceName::VehicleHistoryResource,
        ],
    )
    .await;

    let tenant_ctx = {
        let cache = s_data.cache.read().await;
        crate::actions::resolve_request_tenant_context_from_cache(
            &req,
            &cache,
            input
                .sangh_branch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        )
    };

    // Fast-path: use supplied tqmsSnapshot directly; only fetch from upstream TQMS if omitted AND needed
    if input.tqms_snapshot.is_none() {
        if let Some(ref plate) = input
            .vehicle_number
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mut params = crate::tqms_integration::VehicleSearchParameters {
                page: Some(1),
                page_size: Some(5),
                vehicle_number: Some(normalize_ascii_digits(plate)),
                owner_name: None,
                sangh_branch: input.sangh_branch.clone(),
                status: None,
            };
            if let Some(sb) = tenant_ctx
                .sangh_branch()
                .and_then(narayani_core::primary_sangh_branch)
            {
                if params.sangh_branch.is_none() {
                    params.sangh_branch = Some(sb);
                }
            }
            if let Ok(tqms_res) = s_data.tqms_client.search_vehicles(params).await {
                if let Some(first) = tqms_res
                    .pointer("/Data/Data")
                    .and_then(Value::as_array)
                    .and_then(|arr| {
                        arr.iter().find(|item| {
                            input.tqms_vehicle_id.as_deref().is_none_or(|tv| {
                                extract_tqms_vehicle_id(item).as_deref() == Some(tv.trim())
                            })
                        })
                    })
                    .cloned()
                {
                    input.tqms_snapshot = Some(first);
                }
            }
        }
    }

    let plate_for_permit = input
        .vehicle_number
        .clone()
        .or_else(|| input.tqms_snapshot.as_ref().and_then(extract_raw_plate));
    let route_permit = if input.include_route_details.unwrap_or(true) {
        plate_for_permit.as_deref().and_then(|plate| {
            crate::tqms_integration::get_cached_compliance_for_plate_scoped(
                &s_data,
                plate,
                tenant_ctx.sangh_branch(),
            )
        })
    } else {
        None
    };

    let evaluation = {
        let cache = s_data.cache.read().await;
        evaluate_reconciliation_from_cache(Some(&req), &cache, &tenant_ctx, &input, route_permit)
    };
    HttpResponse::Ok().json(evaluation)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitReconciliationRequest {
    #[serde(alias = "vehicle_resource_id")]
    pub vehicle_resource_id: String,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
    #[serde(alias = "tqms_fingerprint")]
    pub tqms_fingerprint: Option<String>,
    pub decision: String,
    #[serde(alias = "owner_change_type")]
    pub owner_change_type: Option<String>,
    pub reason: Option<String>,
    #[serde(alias = "tqms_snapshot")]
    pub tqms_snapshot: Option<Value>,
}

/// `POST /api/v1/vehicles/reconcile/commit`
pub async fn commit_vehicle_reconciliation(
    payload: web::Json<CommitReconciliationRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let input = payload.into_inner();
    let decision = input.decision.trim().to_ascii_uppercase();
    if !matches!(decision.as_str(), "KEEP_BILLING" | "UPDATE_TQMS") {
        return json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_RECONCILIATION_DECISION",
            "decision must be 'KEEP_BILLING' or 'UPDATE_TQMS'",
        );
    }

    let owner_change_type = input
        .owner_change_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase());
    if let Some(ref oct) = owner_change_type {
        if !matches!(oct.as_str(), "NAME_CORRECTION" | "OWNERSHIP_TRANSFER") {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_OWNER_CHANGE_TYPE",
                "ownerChangeType must be 'NAME_CORRECTION' or 'OWNERSHIP_TRANSFER'",
            );
        }
    }

    let reason_trimmed = input.reason.as_deref().map(str::trim).unwrap_or("");
    if decision == "UPDATE_TQMS" && reason_trimmed.chars().count() < 3 {
        return json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "RECONCILIATION_REASON_REQUIRED",
            "reason must contain at least 3 characters for UPDATE_TQMS",
        );
    }

    let Ok(vehicle_id) = input.vehicle_resource_id.trim().parse::<i32>() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "INVALID_VEHICLE_RESOURCE_ID",
            "vehicleResourceId must be a valid integer ID",
        );
    };

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let tenant_slug = tenant_slug_from_ctx(&tenant_ctx);
    let idem_key = req
        .headers()
        .get("Idempotency-Key")
        .or_else(|| req.headers().get("idempotency-key"))
        .and_then(|v| v.to_str().ok());
    let req_hash_input = json!({
        "vehicleResourceId": vehicle_id,
        "expectedVersion": input.expected_version,
        "tqmsFingerprint": input.tqms_fingerprint,
        "decision": decision,
        "ownerChangeType": owner_change_type,
        "reason": reason_trimmed,
        "tqmsSnapshot": input.tqms_snapshot,
    });
    let req_hash = sha256_prefixed_hex(&serde_json::to_vec(&req_hash_input).unwrap_or_default());

    if let Some(replay_or_err) = match check_idempotency(
        &s_data,
        &tenant_slug,
        "reconcile/commit",
        idem_key,
        &req_hash,
    )
    .await
    {
        Ok(opt) => opt,
        Err(resp) => return resp,
    } {
        return replay_or_err;
    }

    let existing = match read_vehicle_scoped(&req, &s_data, vehicle_id, &tenant_ctx).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let before_inner = existing.inner_content.clone().unwrap_or_else(|| json!({}));
    let before_confirmed = extract_confirmed_profile(&before_inner);
    let current_version = extract_vehicle_version(&before_inner);
    let expected_version = input
        .expected_version
        .or_else(|| parse_if_match_version(&req))
        .unwrap_or(current_version);
    if expected_version != current_version {
        return version_conflict_response(
            &req,
            &s_data,
            &tenant_ctx,
            &existing,
            input.tqms_snapshot.clone(),
        )
        .await;
    }

    let tqms_snap = input
        .tqms_snapshot
        .clone()
        .or_else(|| before_inner.get("tqmsSnapshot").cloned())
        .unwrap_or_else(|| before_confirmed.clone());
    let tqms_fp = input
        .tqms_fingerprint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| compute_vehicle_fingerprint(&tqms_snap));
    let diff_res = compare_profiles(&before_confirmed, &tqms_snap);

    let branch_id = before_inner
        .get("branchId")
        .or_else(|| before_inner.pointer("/branch/id"))
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .or_else(|| crate::permissions::extract_branch_id_from_req(&req));

    // Server-enforced RBAC
    if decision == "UPDATE_TQMS" && diff_res.plate_changed {
        if let Err(resp) = enforce_vehicle_action(
            &req,
            &s_data,
            "VehicleResource",
            &[crate::permissions::action::CONFIRM_NUMBER_CHANGE],
            "Confirming a vehicle number change requires VehicleResource:CONFIRM_NUMBER_CHANGE permission.",
            branch_id,
        )
        .await
        {
            return resp;
        }
    } else if owner_change_type.as_deref() == Some("OWNERSHIP_TRANSFER") {
        let member_perm = crate::permissions::enforce_request_permission(
            &req,
            &s_data,
            "MemberResource",
            narayani_auth::action::CHANGE_OWNER,
            branch_id,
        )
        .await;
        if let Some(denied_member) = member_perm.denied_body() {
            // Fall back to VehicleResource:RECONCILE/UPDATE unless MemberResource:CHANGE_OWNER was explicitly denied
            let explicitly_denied = denied_member.code == "PERMISSION_EXPLICITLY_DENIED";
            if explicitly_denied {
                return crate::permissions::forbidden_response(denied_member);
            }
            if let Err(resp) = enforce_vehicle_action(
                &req,
                &s_data,
                "VehicleResource",
                &[
                    narayani_auth::action::RECONCILE,
                    narayani_auth::action::UPDATE,
                ],
                "Ownership transfer requires MemberResource:CHANGE_OWNER or VehicleResource:RECONCILE permission.",
                branch_id,
            )
            .await
            {
                return resp;
            }
        } else if matches!(
            member_perm,
            crate::permissions::PermissionCheckOutcome::FallbackLegacy
        ) {
            if let Err(resp) = enforce_vehicle_action(
                &req,
                &s_data,
                "VehicleResource",
                &[
                    narayani_auth::action::RECONCILE,
                    narayani_auth::action::UPDATE,
                ],
                "Ownership transfer requires Admin or Operator access.",
                branch_id,
            )
            .await
            {
                return resp;
            }
        }
    } else if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            narayani_auth::action::RECONCILE,
            narayani_auth::action::UPDATE,
        ],
        "Reconciling vehicle data requires VehicleResource:RECONCILE or VehicleResource:UPDATE permission.",
        branch_id,
    )
    .await
    {
        return resp;
    }

    let actor_email = actor_email_from_req(&req);
    let now_iso = Utc::now().to_rfc3339();
    let uid = extract_or_derive_vehicle_uid(&existing, None);
    let mut after_inner = initialize_confirmed_vehicle_inner(&before_inner, Some(vehicle_id), Some(&tqms_snap));
    let next_version = current_version + 1;
    let op_preserved = extract_operational_metadata(&before_inner);

    let mut new_confirmed = before_confirmed.clone();
    if decision == "KEEP_BILLING" {
        if owner_change_type.is_some() {
            if let Some(owners) = tqms_snap.get("Owners").or_else(|| tqms_snap.get("owners")) {
                if let Some(nc) = new_confirmed.as_object_mut() {
                    nc.insert("Owners".to_string(), owners.clone());
                }
                if let Some(am) = after_inner.as_object_mut() {
                    am.insert("Owners".to_string(), owners.clone());
                    sync_top_level_owner_fields(am, owners);
                }
            }
        }
        if let Some(am) = after_inner.as_object_mut() {
            am.insert("confirmedProfile".to_string(), new_confirmed.clone());
            let mut rstate = am
                .get("reconciliationState")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            // Always record deferredTqmsFingerprint on KEEP_BILLING so owner_change_type.is_some()
            // does not loop RECONCILIATION_REQUIRED on subsequent evaluations.
            rstate.insert(
                "deferredTqmsFingerprint".to_string(),
                Value::String(tqms_fp.clone()),
            );
            rstate.insert("deferredAt".to_string(), Value::String(now_iso.clone()));
            if let Some(ref a) = actor_email {
                rstate.insert("deferredBy".to_string(), Value::String(a.clone()));
            }
            if owner_change_type.is_some() {
                rstate.insert(
                    "lastReconciledTqmsFingerprint".to_string(),
                    Value::String(tqms_fp.clone()),
                );
                rstate.insert(
                    "lastOwnerChangeType".to_string(),
                    owner_change_type
                        .clone()
                        .map(Value::String)
                        .unwrap_or(Value::Null),
                );
            }
            rstate.insert("lastDecision".to_string(), Value::String(decision.clone()));
            rstate.insert("lastReconciledAt".to_string(), Value::String(now_iso.clone()));
            am.insert("reconciliationState".to_string(), Value::Object(rstate));
        }
    } else {
        // UPDATE_TQMS: merge non-branch vehicle fields + Owners (whenever owner_change_type is set or owner diffs exist)
        // while keeping SanghBranch & operationalMetadata intact
        let vtype_changed = diff_res.diffs.iter().any(|d| d.key == "vehicleType");
        let should_update_owners = owner_change_type.is_some()
            || diff_res.requires_owner_decision
            || diff_res.diffs.iter().any(|d| d.category == "owner");
        let merge_target_vals = |map: &mut Map<String, Value>| {
            if let Some(plate) = extract_raw_plate(&tqms_snap) {
                map.insert("VehicleNumber".to_string(), Value::String(plate.clone()));
                let norm = narayani_core::normalize_vehicle_number(&plate).unwrap_or(plate);
                map.insert("NormalizedVehicleNumber".to_string(), Value::String(norm));
            }
            if let Some(vid) = extract_tqms_vehicle_id(&tqms_snap) {
                if let Ok(n) = vid.parse::<i64>() {
                    map.insert("VehicleId".to_string(), json!(n));
                } else {
                    map.insert("VehicleId".to_string(), Value::String(vid.clone()));
                }
                map.insert("tqmsVehicleId".to_string(), Value::String(vid));
            }
            for key in ["VehicleType", "VehicleTypeId", "Registration"] {
                if let Some(v) = tqms_snap.get(key).filter(|v| !v.is_null()) {
                    map.insert(key.to_string(), v.clone());
                }
            }
            if vtype_changed {
                map.remove("vehicleCategoryId");
                map.remove("vehicleCategoryName");
            }
            if should_update_owners {
                if let Some(owners) = tqms_snap.get("Owners").or_else(|| tqms_snap.get("owners")) {
                    map.insert("Owners".to_string(), owners.clone());
                    sync_top_level_owner_fields(map, owners);
                }
            }
        };
        if let Some(nc) = new_confirmed.as_object_mut() {
            merge_target_vals(nc);
        }
        if let Some(am) = after_inner.as_object_mut() {
            merge_target_vals(am);
            am.insert("confirmedProfile".to_string(), new_confirmed.clone());
            if let Some(plate) = extract_raw_plate(&new_confirmed) {
                let c = canonical_plate_key(&plate);
                if !c.is_empty() {
                    am.insert("canonicalVehicleNumber".to_string(), Value::String(c));
                }
            }
            let mut rstate = am
                .get("reconciliationState")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            rstate.insert(
                "lastReconciledTqmsFingerprint".to_string(),
                Value::String(tqms_fp.clone()),
            );
            rstate.remove("deferredTqmsFingerprint");
            rstate.insert("lastDecision".to_string(), Value::String(decision.clone()));
            rstate.insert("lastReconciledAt".to_string(), Value::String(now_iso.clone()));
            rstate.insert(
                "lastOwnerChangeType".to_string(),
                owner_change_type
                    .clone()
                    .map(Value::String)
                    .unwrap_or(Value::Null),
            );
            am.insert("reconciliationState".to_string(), Value::Object(rstate));
        }
    }

    if let Some(am) = after_inner.as_object_mut() {
        am.insert("vehicleUid".to_string(), Value::String(uid.clone()));
        am.insert("version".to_string(), json!(next_version));
    }
    sync_operational_metadata_mirrors(&mut after_inner, &op_preserved);

    // Keep SanghBranch untouched from original resource
    let updated_res = DatabaseResource {
        id: Some(vehicle_id),
        resource_name: Some(ResourceName::VehicleResource),
        inner_content: Some(after_inner.clone()),
        external_content: existing.external_content.clone(),
        sangh_branch: existing.sangh_branch.clone(),
    };

    match s_data
        .db
        .update_vehicle_resource_optimistic(
            vehicle_id,
            expected_version,
            &updated_res,
            &tenant_ctx,
        )
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            return version_conflict_response(
                &req,
                &s_data,
                &tenant_ctx,
                &existing,
                Some(tqms_snap),
            )
            .await;
        }
        Err(err) => {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "RECONCILE_COMMIT_FAILED",
                format!("Failed to update VehicleResource {vehicle_id}: {err}"),
            );
        }
    }

    s_data
        .on_resource_mutated(
            ResourceName::VehicleResource,
            vehicle_id,
            Some(updated_res.clone()),
            false,
        )
        .await;

    let change_type = if decision == "UPDATE_TQMS" && diff_res.plate_changed {
        crate::vehicle_history::VehicleChangeType::VehicleNumberChange
    } else if owner_change_type.as_deref() == Some("OWNERSHIP_TRANSFER") {
        crate::vehicle_history::VehicleChangeType::IdentityChange
    } else {
        crate::vehicle_history::VehicleChangeType::Update
    };
    let hist_reason = if reason_trimmed.is_empty() {
        Some(format!("Reconciliation commit: {decision}"))
    } else {
        Some(reason_trimmed.to_string())
    };
    let hist_res = crate::vehicle_history::record_vehicle_change_scoped(
        &s_data,
        change_type,
        Some(vehicle_id),
        Some(&before_inner),
        Some(&after_inner),
        actor_email.clone(),
        hist_reason,
        Some(&uid),
        existing.sangh_branch.as_deref(),
    )
    .await
    .ok();

    let audit_id = crate::audit::generate_audit_id();
    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Resource,
        action: crate::audit::AuditAction::Modify,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("VehicleResource".to_string()),
        resource_id: Some(vehicle_id.to_string()),
        summary: format!(
            "Vehicle {} reconciliation committed ({decision})",
            vehicle_id
        ),
        before_state: Some(before_inner),
        after_state: Some(after_inner),
        metadata: Some(json!({
            "action": "VEHICLE_RECONCILE",
            "decision": decision,
            "ownerChangeType": owner_change_type,
            "vehicleUid": uid,
            "auditId": audit_id,
        })),
        ..Default::default()
    });

    crate::views::ensure_cache_buckets_loaded(&s_data, &[ResourceName::VehicleCategoryResource])
        .await;
    let billing_vehicle_dto = {
        let cache = s_data.cache.read().await;
        build_billing_vehicle_dto(&updated_res, &uid, &cache)
    };
    let response_json = json!({
        "success": true,
        "version": next_version,
        "vehicleUid": uid,
        "vehicleResourceId": vehicle_id.to_string(),
        "billingVehicle": billing_vehicle_dto,
        "historyRecordId": hist_res.and_then(|h| h.id).map(|i| i.to_string()),
        "auditTrailId": audit_id,
    });
    save_idempotency(
        &s_data,
        &tenant_slug,
        "reconcile/commit",
        idem_key,
        &req_hash,
        StatusCode::OK.as_u16(),
        &response_json,
    )
    .await;
    HttpResponse::Ok().json(response_json)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkVehicleIdentityRequest {
    #[serde(alias = "existing_vehicle_resource_id")]
    pub existing_vehicle_resource_id: String,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
    #[serde(alias = "tqms_vehicle_id")]
    pub tqms_vehicle_id: String,
    #[serde(alias = "vehicle_number")]
    pub vehicle_number: String,
    pub reason: Option<String>,
    #[serde(alias = "tqms_snapshot")]
    pub tqms_snapshot: Option<Value>,
}

/// `POST /api/v1/vehicles/identity/link`
pub async fn link_vehicle_identity(
    payload: web::Json<LinkVehicleIdentityRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    let input = payload.into_inner();
    let Ok(existing_id) = input.existing_vehicle_resource_id.trim().parse::<i32>() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "INVALID_VEHICLE_RESOURCE_ID",
            "existingVehicleResourceId must be a valid integer",
        );
    };
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            crate::permissions::action::CONFIRM_NUMBER_CHANGE,
            narayani_auth::action::LINK_IDENTITY,
        ],
        "Linking vehicle identity requires VehicleResource:CONFIRM_NUMBER_CHANGE or VehicleResource:LINK_IDENTITY.",
        branch_id,
    )
    .await
    {
        return resp;
    }

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let tenant_slug = tenant_slug_from_ctx(&tenant_ctx);
    let idem_key = req
        .headers()
        .get("Idempotency-Key")
        .or_else(|| req.headers().get("idempotency-key"))
        .and_then(|v| v.to_str().ok());
    let req_hash_val = json!({
        "existingVehicleResourceId": existing_id,
        "expectedVersion": input.expected_version,
        "tqmsVehicleId": input.tqms_vehicle_id,
        "vehicleNumber": input.vehicle_number,
        "reason": input.reason,
    });
    let req_hash = sha256_prefixed_hex(&serde_json::to_vec(&req_hash_val).unwrap_or_default());
    if let Some(replay_or_err) = match check_idempotency(
        &s_data,
        &tenant_slug,
        "identity/link",
        idem_key,
        &req_hash,
    )
    .await
    {
        Ok(opt) => opt,
        Err(resp) => return resp,
    } {
        return replay_or_err;
    }

    let existing = match read_vehicle_scoped(&req, &s_data, existing_id, &tenant_ctx).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let before_inner = existing.inner_content.clone().unwrap_or_else(|| json!({}));
    let current_ver = extract_vehicle_version(&before_inner);
    let expected_ver = input
        .expected_version
        .or_else(|| parse_if_match_version(&req))
        .unwrap_or(current_ver);
    if expected_ver != current_ver {
        return version_conflict_response(
            &req,
            &s_data,
            &tenant_ctx,
            &existing,
            input.tqms_snapshot.clone(),
        )
        .await;
    }

    let uid = extract_or_derive_vehicle_uid(&existing, None);
    let op_preserved = extract_operational_metadata(&before_inner);
    let is_blacklisted = op_preserved
        .get("isBlacklisted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let next_ver = current_ver + 1;
    let new_vid = normalize_ascii_digits(input.tqms_vehicle_id.trim());
    let new_plate = input.vehicle_number.trim().to_string();
    let new_norm = narayani_core::normalize_vehicle_number(&new_plate).unwrap_or_else(|| new_plate.clone());
    let new_canon = canonical_plate_key(&new_plate);

    let tqms_snap = input.tqms_snapshot.unwrap_or_else(|| {
        json!({
            "VehicleId": new_vid,
            "VehicleNumber": new_plate,
            "NormalizedVehicleNumber": new_norm,
        })
    });
    let mut after_inner = initialize_confirmed_vehicle_inner(&before_inner, Some(existing_id), Some(&tqms_snap));
    let mut new_confirmed = extract_confirmed_profile(&after_inner);
    let sync_link_fields = |map: &mut Map<String, Value>| {
        map.insert("VehicleId".to_string(), Value::String(new_vid.clone()));
        map.insert("VehicleNumber".to_string(), Value::String(new_plate.clone()));
        map.insert(
            "NormalizedVehicleNumber".to_string(),
            Value::String(new_norm.clone()),
        );
        if let Some(owners) = tqms_snap.get("Owners").or_else(|| tqms_snap.get("owners")) {
            if owners.is_array() {
                map.insert("Owners".to_string(), owners.clone());
            }
        }
        for key in ["VehicleType", "VehicleTypeId", "Registration"] {
            if let Some(v) = tqms_snap.get(key).filter(|v| !v.is_null()) {
                map.insert(key.to_string(), v.clone());
            }
        }
    };
    if let Some(nc) = new_confirmed.as_object_mut() {
        sync_link_fields(nc);
    }
    if let Some(am) = after_inner.as_object_mut() {
        sync_link_fields(am);
        am.insert("vehicleUid".to_string(), Value::String(uid.clone()));
        am.insert("version".to_string(), json!(next_ver));
        am.insert("tqmsVehicleId".to_string(), Value::String(new_vid.clone()));
        am.insert("canonicalVehicleNumber".to_string(), Value::String(new_canon));
        am.insert("confirmedProfile".to_string(), new_confirmed);
    }
    sync_operational_metadata_mirrors(&mut after_inner, &op_preserved);

    let updated_res = DatabaseResource {
        id: Some(existing_id),
        resource_name: Some(ResourceName::VehicleResource),
        inner_content: Some(after_inner.clone()),
        external_content: existing.external_content.clone(),
        sangh_branch: existing.sangh_branch.clone(),
    };
    match s_data
        .db
        .update_vehicle_resource_optimistic(existing_id, expected_ver, &updated_res, &tenant_ctx)
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            return version_conflict_response(&req, &s_data, &tenant_ctx, &existing, Some(tqms_snap))
                .await;
        }
        Err(err) => {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "IDENTITY_LINK_FAILED",
                format!("Failed to link vehicle identity: {err}"),
            );
        }
    }

    s_data
        .on_resource_mutated(
            ResourceName::VehicleResource,
            existing_id,
            Some(updated_res),
            false,
        )
        .await;

    let old_vid = extract_tqms_vehicle_id(&before_inner).unwrap_or_default();
    let change_type = if !old_vid.is_empty() && old_vid != new_vid {
        crate::vehicle_history::VehicleChangeType::IdentityChange
    } else {
        crate::vehicle_history::VehicleChangeType::VehicleNumberChange
    };
    let actor = actor_email_from_req(&req);
    let _ = crate::vehicle_history::record_vehicle_change_scoped(
        &s_data,
        change_type,
        Some(existing_id),
        Some(&before_inner),
        Some(&after_inner),
        actor,
        input.reason.clone(),
        Some(&uid),
        existing.sangh_branch.as_deref(),
    )
    .await;

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::Resource,
        action: crate::audit::AuditAction::Modify,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("VehicleResource".to_string()),
        resource_id: Some(existing_id.to_string()),
        summary: format!("Linked physical vehicle identity {} -> plate {}", uid, new_plate),
        before_state: Some(before_inner),
        after_state: Some(after_inner),
        metadata: Some(json!({ "action": "VEHICLE_IDENTITY_LINK", "vehicleUid": uid })),
        ..Default::default()
    });

    let response_json = json!({
        "success": true,
        "version": next_ver,
        "vehicleUid": uid,
        "vehicleResourceId": existing_id.to_string(),
        "isBlacklisted": is_blacklisted,
    });
    save_idempotency(
        &s_data,
        &tenant_slug,
        "identity/link",
        idem_key,
        &req_hash,
        StatusCode::OK.as_u16(),
        &response_json,
    )
    .await;
    HttpResponse::Ok().json(response_json)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkVehiclesDistinctRequest {
    #[serde(alias = "source_vehicle_resource_id")]
    pub source_vehicle_resource_id: String,
    #[serde(alias = "tqms_vehicle_id")]
    pub tqms_vehicle_id: Option<String>,
    #[serde(alias = "vehicle_number")]
    pub vehicle_number: Option<String>,
    pub reason: Option<String>,
}

/// `POST /api/v1/vehicles/identity/mark-distinct`
pub async fn mark_vehicles_distinct(
    payload: web::Json<MarkVehiclesDistinctRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let input = payload.into_inner();
    let Ok(source_id) = input.source_vehicle_resource_id.trim().parse::<i32>() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "INVALID_VEHICLE_RESOURCE_ID",
            "sourceVehicleResourceId must be a valid integer",
        );
    };
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            narayani_auth::action::READ,
            narayani_auth::action::UPDATE,
            crate::permissions::action::CREATE,
        ],
        "Marking distinct vehicles requires VehicleResource:READ or VehicleResource:UPDATE.",
        branch_id,
    )
    .await
    {
        return resp;
    }

    let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
    let tenant_slug = tenant_slug_from_ctx(&tenant_ctx);
    let mut existing = match read_vehicle_scoped(&req, &s_data, source_id, &tenant_ctx).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    let source_uid = extract_or_derive_vehicle_uid(&existing, None);
    let target_vid = input
        .tqms_vehicle_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(normalize_ascii_digits);
    let target_plate_raw = input
        .vehicle_number
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let target_canon = target_plate_raw
        .as_deref()
        .map(canonical_plate_key)
        .filter(|s| !s.is_empty());

    let pair_hash = compute_distinct_pair_hash(
        &source_uid,
        target_vid.as_deref(),
        target_plate_raw.as_deref(),
    );
    let actor = actor_email_from_req(&req);

    if let Err(err) = s_data
        .db
        .upsert_vehicle_distinct_link(&VehicleDistinctLinkRow {
            tenant_slug: tenant_slug.clone(),
            pair_hash: pair_hash.clone(),
            source_vehicle_uid: source_uid.clone(),
            target_tqms_vehicle_id: target_vid.clone(),
            target_canonical_plate: target_canon.clone(),
            marked_by: actor.clone(),
            reason: input.reason.clone(),
        })
        .await
    {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "MARK_DISTINCT_FAILED",
            format!("Failed to persist vehicle_distinct_links: {err}"),
        );
    }

    s_data.cache.write().await.record_vehicle_distinct_link(
        &tenant_slug,
        &pair_hash,
        &source_uid,
        target_vid.clone(),
        target_canon.clone(),
    );

    // Mirror into external_content.verifiedDistinctFrom for backward compatibility
    let mut ext_obj = match existing.external_content.clone() {
        Some(Value::Object(m)) => m,
        _ => Map::new(),
    };
    let mut arr = ext_obj
        .get("verifiedDistinctFrom")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    arr.push(json!({
        "tqmsVehicleId": target_vid,
        "vehicleNumber": target_plate_raw,
        "canonicalVehicleNumber": target_canon,
        "pairHash": pair_hash,
        "reason": input.reason,
        "markedBy": actor,
        "markedAt": Utc::now().to_rfc3339(),
    }));
    ext_obj.insert("verifiedDistinctFrom".to_string(), Value::Array(arr));
    existing.external_content = Some(Value::Object(ext_obj));
    let _ = s_data
        .db
        .update_resource_scoped_db(ResourceName::VehicleResource, source_id, &existing, &tenant_ctx)
        .await;
    s_data
        .on_resource_mutated(ResourceName::VehicleResource, source_id, Some(existing), false)
        .await;

    HttpResponse::Ok().json(json!({
        "success": true,
        "pairHash": pair_hash,
        "sourceVehicleUid": source_uid,
    }))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchSmsPhoneRequest {
    pub phone: Option<String>,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
}

/// `PATCH /api/v1/vehicles/{id}/sms-phone`
pub async fn patch_vehicle_sms_phone(
    path: web::Path<i32>,
    payload: web::Json<PatchSmsPhoneRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let id = path.into_inner();
    let input = payload.into_inner();
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            narayani_auth::action::UPDATE_SMS_PHONE,
            narayani_auth::action::UPDATE,
        ],
        "Updating SMS phone requires VehicleResource:UPDATE_SMS_PHONE or VehicleResource:UPDATE.",
        branch_id,
    )
    .await
    {
        return resp;
    }
    apply_orthogonal_patch(
        &req,
        &s_data,
        id,
        input.expected_version,
        "sms-phone",
        |_, op_map| {
            let clean = match input.phone.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(raw) => {
                    if !narayani_core::is_valid_nepal_mobile_phone(raw) {
                        return Err((
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "INVALID_PHONE_NUMBER",
                            "Phone number must be a valid 10-digit Nepal mobile number starting with 9.".to_string(),
                        ));
                    }
                    Value::String(raw.to_string())
                }
                None => Value::Null,
            };
            op_map.insert("smsPhone".to_string(), clean);
            Ok(())
        },
    )
    .await
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchTagsRequest {
    #[serde(alias = "management_tag")]
    pub management_tag: Option<String>,
    #[serde(alias = "custom_tags")]
    pub custom_tags: Option<Vec<String>>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
}

/// `PATCH /api/v1/vehicles/{id}/tags`
pub async fn patch_vehicle_tags(
    path: web::Path<i32>,
    payload: web::Json<PatchTagsRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let id = path.into_inner();
    let input = payload.into_inner();
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            narayani_auth::action::UPDATE_TAGS,
            narayani_auth::action::UPDATE,
        ],
        "Updating vehicle tags requires VehicleResource:UPDATE_TAGS or VehicleResource:UPDATE.",
        branch_id,
    )
    .await
    {
        return resp;
    }
    let actor = actor_email_from_req(&req);
    apply_orthogonal_patch(
        &req,
        &s_data,
        id,
        input.expected_version,
        "tags",
        |_, op_map| {
            if let Some(ref mt) = input.management_tag {
                let norm = mt.trim().to_ascii_lowercase();
                if norm.is_empty() {
                    op_map.insert("managementTag".to_string(), Value::Null);
                    op_map.insert("managementTags".to_string(), json!([]));
                } else if matches!(norm.as_str(), "swoyam" | "sangh") {
                    op_map.insert("managementTag".to_string(), Value::String(norm.clone()));
                    op_map.insert("managementTags".to_string(), json!([norm]));
                } else {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "INVALID_MANAGEMENT_TAG",
                        "managementTag must be 'swoyam', 'sangh', or null".to_string(),
                    ));
                }
            }
            let effective_tags = input.custom_tags.as_ref().or(input.tags.as_ref());
            if let Some(custom) = effective_tags {
                let wants_blacklisted = custom
                    .iter()
                    .any(|s| s.trim().eq_ignore_ascii_case("blacklisted"));
                let was_blacklisted = op_map
                    .get("isBlacklisted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if wants_blacklisted && !was_blacklisted && input.tags.is_some() {
                    op_map.insert("isBlacklisted".to_string(), Value::Bool(true));
                    op_map.insert(
                        "blacklistedAt".to_string(),
                        Value::String(Utc::now().to_rfc3339()),
                    );
                    if let Some(ref a) = actor {
                        op_map.insert("blacklistedBy".to_string(), Value::String(a.clone()));
                    }
                    if op_map
                        .get("blacklistedReason")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .is_none_or(|s| s.is_empty())
                    {
                        op_map.insert(
                            "blacklistedReason".to_string(),
                            Value::String("Blacklisted via tags".to_string()),
                        );
                    }
                    op_map.insert(
                        "blacklistSource".to_string(),
                        Value::String("billing-tags".to_string()),
                    );
                }
                let filtered: Vec<Value> = custom
                    .iter()
                    .map(|s| s.trim())
                    .filter(|s| {
                        !s.is_empty()
                            && !matches!(
                                s.to_ascii_lowercase().as_str(),
                                "blacklisted" | "displaced" | "swoyam" | "sangh"
                            )
                    })
                    .map(|s| Value::String(s.to_string()))
                    .collect();
                op_map.insert("customTags".to_string(), Value::Array(filtered));
            }
            // Note: isBlacklisted / isDisplaced in op_map remain untouched -> sync_operational_metadata_mirrors protects system tags!
            Ok(())
        },
    )
    .await
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchDisplacementRequest {
    #[serde(alias = "is_displaced")]
    pub is_displaced: bool,
    pub reason: Option<String>,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
}

/// `PATCH /api/v1/vehicles/{id}/displacement`
pub async fn patch_vehicle_displacement(
    path: web::Path<i32>,
    payload: web::Json<PatchDisplacementRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let id = path.into_inner();
    let input = payload.into_inner();
    if input.is_displaced {
        let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
        let displaced_enabled = {
            let cache = s_data.cache.read().await;
            crate::settings::is_displaced_tagging_enabled_for_tenant_in_cache(&cache, &tenant_ctx)
        };
        if !displaced_enabled {
            let denied = crate::permissions::build_feature_denied_body(
                "Displaced vehicle tagging is disabled in SettingResource.",
                "VehicleResource",
                "enabling displaced tagging in SettingResource",
            );
            return crate::permissions::forbidden_response(denied);
        }
    }
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            crate::permissions::action::DISPLACE,
            narayani_auth::action::UPDATE,
        ],
        "Updating displacement status requires VehicleResource:DISPLACE or VehicleResource:UPDATE.",
        branch_id,
    )
    .await
    {
        return resp;
    }
    let actor = actor_email_from_req(&req);
    let resp = apply_orthogonal_patch(
        &req,
        &s_data,
        id,
        input.expected_version,
        "displacement",
        |_, op_map| {
            op_map.insert("isDisplaced".to_string(), Value::Bool(input.is_displaced));
            if input.is_displaced {
                let effective_reason = input
                    .reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("प्रयोगकर्ताद्वारा विस्थापित");
                op_map.insert(
                    "displacedReason".to_string(),
                    Value::String(effective_reason.to_string()),
                );
                op_map.insert(
                    "displacedAt".to_string(),
                    Value::String(Utc::now().to_rfc3339()),
                );
                if let Some(ref a) = actor {
                    op_map.insert("displacedBy".to_string(), Value::String(a.clone()));
                }
            } else {
                op_map.insert("displacedReason".to_string(), Value::Null);
                op_map.insert("displacedAt".to_string(), Value::Null);
                op_map.insert("displacedBy".to_string(), Value::Null);
            }
            Ok(())
        },
    )
    .await;

    if !input.is_displaced && resp.status() == StatusCode::OK {
        let tenant_ctx = crate::actions::resolve_request_tenant_context(&req, &s_data).await;
        let to_update: Vec<(i32, DatabaseResource)> = {
            let cache = s_data.cache.read().await;
            let Some(v_res) = cache.read_ref(ResourceName::VehicleResource, id) else {
                return resp;
            };
            let v_inner = v_res.inner_content.as_ref();
            let v_id = v_inner
                .and_then(|ic| {
                    narayani_core::extract_string_or_int(ic.get("VehicleId"))
                        .or_else(|| narayani_core::extract_string_or_int(ic.get("vehicleId")))
                })
                .map(|s| s.to_ascii_lowercase());
            let v_norm = v_inner
                .and_then(|ic| {
                    ic.get("VehicleNumber")
                        .or_else(|| ic.get("vehicleNumber"))
                        .and_then(Value::as_str)
                })
                .and_then(narayani_core::normalize_vehicle_number);
            let members = cache
                .read_all_scoped(ResourceName::MemberResource, &tenant_ctx)
                .unwrap_or_default();
            members
                .into_iter()
                .filter_map(|m| {
                    let mid = m.id?;
                    let ic = m.inner_content.as_ref()?;
                    let m_disp = narayani_analytics::dashboard::is_member_displaced(ic);
                    if !m_disp {
                        return None;
                    }
                    let m_vid = narayani_core::extract_string_or_int(ic.get("vehicleId"))
                        .or_else(|| narayani_core::extract_string_or_int(ic.get("VehicleId")))
                        .map(|s| s.to_ascii_lowercase());
                    let m_norm = ic
                        .get("vehicleNumber")
                        .or_else(|| ic.get("VehicleNumber"))
                        .and_then(Value::as_str)
                        .and_then(narayani_core::normalize_vehicle_number);
                    let matched = (v_id.is_some() && v_id == m_vid)
                        || (v_norm.is_some() && v_norm == m_norm);
                    if !matched {
                        return None;
                    }
                    let mut updated_m = m.clone();
                    if let Some(map) = updated_m.inner_content.as_mut().and_then(Value::as_object_mut) {
                        map.insert("isDisplaced".to_string(), Value::Bool(false));
                        map.insert("displacedReason".to_string(), Value::Null);
                        if map
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|s| s.trim().eq_ignore_ascii_case("DISPLACED"))
                        {
                            map.insert("status".to_string(), Value::String("ACTIVE".to_string()));
                        }
                    }
                    Some((mid, updated_m))
                })
                .collect()
        };
        if !to_update.is_empty() {
            let _ = s_data
                .db
                .update_resources_batch(ResourceName::MemberResource, &to_update)
                .await;
            {
                let mut cache = s_data.cache.write().await;
                for (mid, updated_m) in &to_update {
                    cache.write(ResourceName::MemberResource, *mid, updated_m.clone());
                }
            }
            for (mid, updated_m) in &to_update {
                s_data.after_cache_mutated(
                    ResourceName::MemberResource,
                    *mid,
                    Some(updated_m),
                    false,
                );
            }
        }
    }

    resp
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchBlacklistRequest {
    #[serde(alias = "is_blacklisted")]
    pub is_blacklisted: bool,
    pub reason: Option<String>,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
}

/// `PATCH /api/v1/vehicles/{id}/blacklist`
pub async fn patch_vehicle_blacklist(
    path: web::Path<i32>,
    payload: web::Json<PatchBlacklistRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let id = path.into_inner();
    let input = payload.into_inner();
    if input
        .reason
        .as_deref()
        .map(str::trim)
        .is_none_or(|s| s.is_empty())
    {
        let msg = if input.is_blacklisted {
            "reason is required when isBlacklisted is true"
        } else {
            "reason is required when removing a vehicle from blacklist"
        };
        return json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "REASON_REQUIRED",
            msg,
        );
    }
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    let action_tok = if input.is_blacklisted {
        narayani_auth::action::BLACKLIST
    } else {
        narayani_auth::action::UNBLACKLIST
    };
    let perm = crate::permissions::enforce_request_permission(
        &req,
        &s_data,
        "VehicleResource",
        action_tok,
        branch_id,
    )
    .await;
    if perm.denied_body().is_some() {
        let member_perm = crate::permissions::enforce_request_permission(
            &req,
            &s_data,
            "MemberResource",
            action_tok,
            branch_id,
        )
        .await;
        if let Some(denied) = member_perm.denied_body() {
            return crate::permissions::forbidden_response(denied);
        }
    } else if matches!(perm, crate::permissions::PermissionCheckOutcome::FallbackLegacy) {
        if let Some(claims) = req.extensions().get::<crate::auth::Claims>() {
            if !claims.role.is_admin_or_above() {
                let denied = crate::permissions::build_role_denied_body(
                    crate::permissions::caller_role_name(&req).as_deref(),
                    &[crate::roles::Roles::Admin, crate::roles::Roles::SuperAdmin],
                    Some(format!("{} {}", req.method(), req.path())),
                    Some("VehicleResource"),
                    Some(action_tok),
                    Some("Blacklist updates require Admin/SuperAdmin or BLACKLIST/UNBLACKLIST permission."),
                );
                return crate::permissions::forbidden_response(denied);
            }
        }
    }
    let actor = actor_email_from_req(&req);
    apply_orthogonal_patch(
        &req,
        &s_data,
        id,
        input.expected_version,
        "blacklist",
        |_, op_map| {
            op_map.insert("isBlacklisted".to_string(), Value::Bool(input.is_blacklisted));
            if input.is_blacklisted {
                op_map.insert(
                    "blacklistedReason".to_string(),
                    Value::String(input.reason.clone().unwrap_or_default().trim().to_string()),
                );
                op_map.insert(
                    "blacklistedAt".to_string(),
                    Value::String(Utc::now().to_rfc3339()),
                );
                op_map.insert(
                    "blacklistSource".to_string(),
                    Value::String("billing-member".to_string()),
                );
                if let Some(ref a) = actor {
                    op_map.insert("blacklistedBy".to_string(), Value::String(a.clone()));
                }
            } else {
                let removal_reason = input.reason.clone().unwrap_or_default().trim().to_string();
                op_map.insert("blacklistedReason".to_string(), Value::Null);
                op_map.insert("blacklistedAt".to_string(), Value::Null);
                op_map.insert("blacklistedBy".to_string(), Value::Null);
                op_map.insert("blacklistSource".to_string(), Value::Null);
                op_map.insert(
                    "blacklistRemovalReason".to_string(),
                    Value::String(removal_reason),
                );
                op_map.insert(
                    "unblacklistedAt".to_string(),
                    Value::String(Utc::now().to_rfc3339()),
                );
                if let Some(ref a) = actor {
                    op_map.insert("unblacklistedBy".to_string(), Value::String(a.clone()));
                }
            }
            Ok(())
        },
    )
    .await
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchAttachmentsRequest {
    pub kind: String,
    pub files: Value,
    #[serde(alias = "expected_version")]
    pub expected_version: Option<i64>,
}

/// `PATCH /api/v1/vehicles/{id}/attachments`
pub async fn patch_vehicle_attachments(
    path: web::Path<i32>,
    payload: web::Json<PatchAttachmentsRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let id = path.into_inner();
    let input = payload.into_inner();
    let target_field = match input.kind.trim() {
        "attachments" => "attachments",
        "insuranceAttachments" => "insuranceAttachments",
        _ => {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_ATTACHMENT_KIND",
                "kind must be 'attachments' or 'insuranceAttachments'",
            );
        }
    };
    if !input.files.is_array() {
        return json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_ATTACHMENT_FILES",
            "files must be a JSON array",
        );
    }
    let branch_id = crate::permissions::extract_branch_id_from_req(&req);
    if let Err(resp) = enforce_vehicle_action(
        &req,
        &s_data,
        "VehicleResource",
        &[
            narayani_auth::action::UPDATE,
            narayani_auth::action::CREATE,
        ],
        "Updating attachments requires VehicleResource:UPDATE or VehicleResource:CREATE.",
        branch_id,
    )
    .await
    {
        return resp;
    }
    let files_val = input.files;
    apply_orthogonal_patch(
        &req,
        &s_data,
        id,
        input.expected_version,
        "attachments",
        |_, op_map| {
            op_map.insert(target_field.to_string(), files_val.clone());
            Ok(())
        },
    )
    .await
}

async fn apply_orthogonal_patch<F>(
    req: &HttpRequest,
    s_data: &ServerData,
    id: i32,
    expected_version_opt: Option<i64>,
    patch_kind: &str,
    mutator: F,
) -> HttpResponse
where
    F: FnOnce(&Value, &mut Map<String, Value>) -> Result<(), (StatusCode, &'static str, String)>,
{
    let started_at = std::time::Instant::now();
    let tenant_ctx = crate::actions::resolve_request_tenant_context(req, s_data).await;
    let existing = match read_vehicle_scoped(req, s_data, id, &tenant_ctx).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let before_inner = existing.inner_content.clone().unwrap_or_else(|| json!({}));
    let current_ver = extract_vehicle_version(&before_inner);
    let expected_ver = expected_version_opt
        .or_else(|| parse_if_match_version(req))
        .unwrap_or(current_ver);
    if expected_ver != current_ver {
        return version_conflict_response(req, s_data, &tenant_ctx, &existing, None).await;
    }

    let op_val = extract_operational_metadata(&before_inner);
    let mut op_map = op_val.as_object().cloned().unwrap_or_default();
    if let Err((code_st, err_code, msg)) = mutator(&before_inner, &mut op_map) {
        return json_error(code_st, err_code, msg);
    }

    let uid = extract_or_derive_vehicle_uid(&existing, None);
    let next_ver = current_ver + 1;
    let mut after_inner = before_inner.clone();
    if let Some(am) = after_inner.as_object_mut() {
        am.insert("vehicleUid".to_string(), Value::String(uid.clone()));
        am.insert("version".to_string(), json!(next_ver));
        am.insert("updatedAt".to_string(), Value::String(Utc::now().to_rfc3339()));
    }
    let updated_op = Value::Object(op_map);
    sync_operational_metadata_mirrors(&mut after_inner, &updated_op);

    let updated_res = DatabaseResource {
        id: Some(id),
        resource_name: Some(ResourceName::VehicleResource),
        inner_content: Some(after_inner.clone()),
        external_content: existing.external_content.clone(),
        sangh_branch: existing.sangh_branch.clone(),
    };

    match s_data
        .db
        .update_vehicle_resource_optimistic(id, expected_ver, &updated_res, &tenant_ctx)
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            return version_conflict_response(req, s_data, &tenant_ctx, &existing, None).await;
        }
        Err(err) => {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PATCH_VEHICLE_FAILED",
                format!("Failed to patch VehicleResource {id} ({patch_kind}): {err}"),
            );
        }
    }

    s_data
        .on_resource_mutated(ResourceName::VehicleResource, id, Some(updated_res), false)
        .await;

    let hist_reason = match patch_kind {
        "blacklist" => {
            if updated_op
                .get("isBlacklisted")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                updated_op
                    .get("blacklistedReason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| "PATCH blacklist".to_string())
            } else {
                updated_op
                    .get("blacklistRemovalReason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| "PATCH unblacklist".to_string())
            }
        }
        "displacement" => {
            if updated_op
                .get("isDisplaced")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                updated_op
                    .get("displacedReason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| "PATCH displacement".to_string())
            } else {
                "Removed displacement".to_string()
            }
        }
        _ => format!("PATCH {patch_kind}"),
    };
    let actor = actor_email_from_req(req);
    let _ = crate::vehicle_history::record_vehicle_change_scoped(
        s_data,
        crate::vehicle_history::VehicleChangeType::Update,
        Some(id),
        Some(&before_inner),
        Some(&after_inner),
        actor,
        Some(hist_reason),
        Some(&uid),
        existing.sangh_branch.as_deref(),
    )
    .await;

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(req),
        category: crate::audit::AuditCategory::Resource,
        action: crate::audit::AuditAction::Update,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("VehicleResource".to_string()),
        resource_id: Some(id.to_string()),
        summary: format!("Patched VehicleResource {} ({})", id, patch_kind),
        before_state: Some(before_inner),
        after_state: Some(after_inner),
        metadata: Some(json!({ "patchKind": patch_kind, "vehicleUid": uid })),
        ..Default::default()
    });

    HttpResponse::Ok().json(json!({
        "success": true,
        "vehicleResourceId": id.to_string(),
        "vehicleUid": uid,
        "version": next_ver,
        "operationalMetadata": updated_op,
    }))
}

// =========================================================================
// 6. Idempotent Backfill & Deduplication Migration
// =========================================================================

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleReconciliationMigrationStats {
    pub scanned: usize,
    pub backfilled: usize,
    pub merged_duplicates: usize,
    pub failed: usize,
}

fn merge_operational_pair(a: &Value, b: &Value) -> Value {
    let mut ma = a.as_object().cloned().unwrap_or_default();
    let Some(mb) = b.as_object() else {
        return Value::Object(ma);
    };
    let a_bl = ma
        .get("isBlacklisted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let b_bl = mb
        .get("isBlacklisted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if a_bl || b_bl {
        ma.insert("isBlacklisted".to_string(), Value::Bool(true));
        for k in ["blacklistedReason", "blacklistedAt", "blacklistedBy", "blacklistSource"] {
            if ma.get(k).is_none_or(Value::is_null) {
                if let Some(v) = mb.get(k).filter(|v| !v.is_null()) {
                    ma.insert(k.to_string(), v.clone());
                }
            }
        }
    }
    let a_disp = ma
        .get("isDisplaced")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let b_disp = mb
        .get("isDisplaced")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if a_disp || b_disp {
        ma.insert("isDisplaced".to_string(), Value::Bool(true));
        for k in ["displacedReason", "displacedAt", "displacedBy"] {
            if ma.get(k).is_none_or(Value::is_null) {
                if let Some(v) = mb.get(k).filter(|v| !v.is_null()) {
                    ma.insert(k.to_string(), v.clone());
                }
            }
        }
    }
    for k in ["smsPhone", "managementTag"] {
        if ma.get(k).is_none_or(Value::is_null) {
            if let Some(v) = mb.get(k).filter(|v| !v.is_null()) {
                ma.insert(k.to_string(), v.clone());
            }
        }
    }
    for arr_key in [
        "managementTags",
        "customTags",
        "attachments",
        "insuranceAttachments",
    ] {
        let mut combined = ma
            .get(arr_key)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if let Some(b_arr) = mb.get(arr_key).and_then(Value::as_array) {
            for item in b_arr {
                if !combined.iter().any(|x| x == item) {
                    combined.push(item.clone());
                }
            }
        }
        ma.insert(arr_key.to_string(), Value::Array(combined));
    }
    Value::Object(ma)
}

pub async fn run_vehicle_reconciliation_backfill_and_dedup(
    db: &crate::db::Database,
) -> VehicleReconciliationMigrationStats {
    let mut stats = VehicleReconciliationMigrationStats::default();
    let Ok(vehicles) = db.read_all_resource(ResourceName::VehicleResource).await else {
        return stats;
    };
    let bills = db
        .read_all_resource(ResourceName::BillResource)
        .await
        .unwrap_or_default();
    stats.scanned = vehicles.len();

    // Count active bills by (tenant_slug, vehicleId) and (tenant_slug, canonicalPlate)
    let mut bill_counts_by_vid: HashMap<(String, String), usize> = HashMap::new();
    let mut bill_counts_by_plate: HashMap<(String, String), usize> = HashMap::new();
    for b in &bills {
        let Some(inner) = b.inner_content.as_ref() else {
            continue;
        };
        if !bill_is_non_cancelled(inner) {
            continue;
        }
        let t_slug = narayani_core::extract_sangh_branch_from_resource(b)
            .map(|s| normalize_tenant_slug(&s))
            .unwrap_or_default();
        if let Some(vid) = extract_string_or_int(
            inner
                .pointer("/vehicle/id")
                .or_else(|| inner.pointer("/vehicle/vehicleId"))
                .or_else(|| inner.get("vehicleId")),
        ) {
            *bill_counts_by_vid
                .entry((t_slug.clone(), normalize_ascii_digits(&vid)))
                .or_insert(0) += 1;
        }
        if let Some(p) = inner
            .pointer("/vehicle/vehicleNumber")
            .or_else(|| inner.get("vehicleNumber"))
            .and_then(Value::as_str)
        {
            let c = canonical_plate_key(p);
            if !c.is_empty() {
                *bill_counts_by_plate.entry((t_slug, c)).or_insert(0) += 1;
            }
        }
    }

    // Group non-merged vehicles by (tenant_slug, dedup_key)
    let mut groups: BTreeMap<String, Vec<DatabaseResource>> = BTreeMap::new();
    for v in vehicles {
        let Some(inner) = v.inner_content.as_ref() else {
            continue;
        };
        if is_merged_vehicle(inner) {
            continue;
        }
        let t_slug = narayani_core::extract_sangh_branch_from_resource(&v)
            .map(|s| normalize_tenant_slug(&s))
            .unwrap_or_default();
        let vid = extract_tqms_vehicle_id(inner).unwrap_or_default();
        let canon = extract_raw_plate(inner)
            .map(|p| canonical_plate_key(&p))
            .unwrap_or_default();
        let key = if !vid.is_empty() {
            format!("{t_slug}|vid:{vid}")
        } else if !canon.is_empty() {
            format!("{t_slug}|plate:{canon}")
        } else {
            format!("{t_slug}|id:{}", v.id.unwrap_or(0))
        };
        groups.entry(key).or_default().push(v);
    }

    let mut loser_updates: Vec<(i32, DatabaseResource)> = Vec::new();
    let mut winner_updates: Vec<(i32, DatabaseResource)> = Vec::new();

    for (_, mut group) in groups {
        // Elect canonical winner: highest bill count -> highest id
        group.sort_by_key(|v| {
            let inner = v.inner_content.as_ref().unwrap_or(&Value::Null);
            let t_slug = narayani_core::extract_sangh_branch_from_resource(v)
                .map(|s| normalize_tenant_slug(&s))
                .unwrap_or_default();
            let b_vid = extract_tqms_vehicle_id(inner)
                .and_then(|vid| bill_counts_by_vid.get(&(t_slug.clone(), vid)).copied())
                .unwrap_or(0);
            let b_plate = extract_raw_plate(inner)
                .map(|p| canonical_plate_key(&p))
                .and_then(|c| bill_counts_by_plate.get(&(t_slug, c)).copied())
                .unwrap_or(0);
            let ext_ts = v
                .external_content
                .as_ref()
                .and_then(|e| e.get("updatedTime").or_else(|| e.get("createdTime")))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            (b_vid + b_plate, ext_ts, v.id.unwrap_or(0))
        });

        let Some(mut winner) = group.pop() else {
            continue;
        };
        let Some(winner_id) = winner.id else {
            continue;
        };
        let winner_before = winner.inner_content.clone().unwrap_or_else(|| json!({}));
        let mut merged_op = extract_operational_metadata(&winner_before);
        let has_losers = !group.is_empty();

        for mut loser in group {
            let Some(loser_id) = loser.id else {
                continue;
            };
            let loser_inner = loser.inner_content.clone().unwrap_or_else(|| json!({}));
            merged_op = merge_operational_pair(&merged_op, &extract_operational_metadata(&loser_inner));
            let mut loser_after = loser_inner.clone();
            if let Some(lm) = loser_after.as_object_mut() {
                lm.insert("status".to_string(), Value::String("MERGED".to_string()));
                lm.insert("mergedIntoId".to_string(), json!(winner_id));
                lm.insert("mergedAt".to_string(), Value::String(Utc::now().to_rfc3339()));
            }
            loser.inner_content = Some(loser_after);
            loser_updates.push((loser_id, loser));
        }

        let mut winner_after = initialize_confirmed_vehicle_inner(&winner_before, Some(winner_id), None);
        sync_operational_metadata_mirrors(&mut winner_after, &merged_op);
        if has_losers || winner_after != winner_before {
            winner.inner_content = Some(winner_after);
            winner_updates.push((winner_id, winner));
        }
    }

    if !loser_updates.is_empty() {
        match db
            .update_resources_batch(ResourceName::VehicleResource, &loser_updates)
            .await
        {
            Ok((updated, errs)) => {
                stats.merged_duplicates += updated;
                stats.failed += errs.len();
            }
            Err(_) => {
                stats.failed += loser_updates.len();
            }
        }
    }
    if !winner_updates.is_empty() {
        match db
            .update_resources_batch(ResourceName::VehicleResource, &winner_updates)
            .await
        {
            Ok((updated, errs)) => {
                stats.backfilled += updated;
                stats.failed += errs.len();
            }
            Err(_) => {
                stats.failed += winner_updates.len();
            }
        }
    }

    stats
}

// =========================================================================
// Hardening helpers for generic PUT /update/VehicleResource & POST /bills/create
// =========================================================================

pub(crate) fn prepare_vehicle_update_inner(
    existing: Option<&DatabaseResource>,
    incoming_inner: &mut Value,
    req: &HttpRequest,
) -> Result<Option<i64>, (StatusCode, Value)> {
    let expected_ver = parse_if_match_version(req).or_else(|| {
        incoming_inner
            .get("expectedVersion")
            .and_then(Value::as_i64)
    });

    if let Some(map) = incoming_inner.as_object_mut() {
        map.remove("expectedVersion");
    }

    if let Some(ex_res) = existing {
        let ex_inner = ex_res.inner_content.as_ref().cloned().unwrap_or_else(|| json!({}));
        let current_ver = extract_vehicle_version(&ex_inner);
        if let Some(exp) = expected_ver {
            if exp != current_ver {
                return Err((
                    StatusCode::CONFLICT,
                    json!({
                        "error": "VERSION_CONFLICT",
                        "message": format!(
                            "VehicleResource version conflict: expected {}, current {}",
                            exp, current_ver
                        ),
                        "expectedVersion": exp,
                        "currentVersion": current_ver,
                        "latestVehicle": ex_inner,
                    }),
                ));
            }
        }

        let immutable_uid = extract_or_derive_vehicle_uid(ex_res, None);
        let has_explicit_op = incoming_inner
            .get("operationalMetadata")
            .is_some_and(Value::is_object);
        let has_legacy_meta = incoming_inner.get("metadata").is_some_and(Value::is_object);
        let has_legacy_bl = incoming_inner.get("isBlacklisted").is_some()
            || incoming_inner.pointer("/metadata/isBlacklisted").is_some();
        let has_legacy_tags = incoming_inner.pointer("/metadata/tags").is_some()
            || incoming_inner.get("tags").is_some();

        let existing_op = extract_operational_metadata(&ex_inner);
        let mut final_op = if has_explicit_op {
            extract_operational_metadata(incoming_inner)
        } else if has_legacy_meta || has_legacy_bl || has_legacy_tags {
            let mut combined = existing_op.clone();
            let inc_op = extract_operational_metadata(incoming_inner);
            if let (Some(dst), Some(src)) = (combined.as_object_mut(), inc_op.as_object()) {
                for (k, v) in src {
                    let should_copy = match k.as_str() {
                        "smsPhone" => incoming_inner
                            .pointer("/metadata/smsPhone")
                            .or_else(|| incoming_inner.get("smsPhone"))
                            .is_some(),
                        "isBlacklisted" => has_legacy_bl
                            || has_legacy_tags
                            || incoming_inner.pointer("/metadata/blacklistedAt").is_some()
                            || incoming_inner.pointer("/metadata/blacklistedReason").is_some(),
                        "blacklistedAt" | "blacklistedBy" | "blacklistedReason"
                        | "blacklistSource" => has_legacy_bl
                            || incoming_inner.pointer("/metadata/blacklistedAt").is_some()
                            || incoming_inner.pointer("/metadata/blacklistedReason").is_some(),
                        "isDisplaced" => has_legacy_tags
                            || incoming_inner.pointer("/metadata/isDisplaced").is_some()
                            || incoming_inner.pointer("/metadata/displacedAt").is_some(),
                        "displacedAt" | "displacedBy" | "displacedReason" => {
                            incoming_inner.pointer("/metadata/isDisplaced").is_some()
                                || incoming_inner.pointer("/metadata/displacedAt").is_some()
                        }
                        "managementTag" => has_legacy_tags
                            || incoming_inner
                                .pointer("/metadata/managementTag")
                                .or_else(|| incoming_inner.get("managementTag"))
                                .is_some(),
                        "managementTags" => has_legacy_tags
                            || incoming_inner
                                .pointer("/metadata/managementTags")
                                .or_else(|| incoming_inner.get("managementTags"))
                                .is_some(),
                        "customTags" => has_legacy_tags
                            || incoming_inner
                                .pointer("/metadata/customTags")
                                .or_else(|| incoming_inner.get("customTags"))
                                .is_some(),
                        "blacklistRemovalReason" => incoming_inner
                            .pointer("/metadata/blacklistRemovalReason")
                            .or_else(|| incoming_inner.get("blacklistRemovalReason"))
                            .is_some(),
                        "unblacklistedAt" => incoming_inner
                            .pointer("/metadata/unblacklistedAt")
                            .or_else(|| incoming_inner.get("unblacklistedAt"))
                            .is_some(),
                        "unblacklistedBy" => incoming_inner
                            .pointer("/metadata/unblacklistedBy")
                            .or_else(|| incoming_inner.get("unblacklistedBy"))
                            .is_some(),
                        "tags" => has_legacy_tags,
                        _ => true,
                    };
                    if should_copy {
                        dst.insert(k.clone(), v.clone());
                    }
                }
            }
            combined
        } else {
            existing_op.clone()
        };

        let was_bl = existing_op
            .get("isBlacklisted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let now_bl = final_op
            .get("isBlacklisted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let actor_opt = actor_email_from_req(req);
        if let Some(op_map) = final_op.as_object_mut() {
            if !was_bl && now_bl {
                if op_map
                    .get("blacklistedAt")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .is_none_or(|s| s.is_empty())
                {
                    op_map.insert(
                        "blacklistedAt".to_string(),
                        Value::String(Utc::now().to_rfc3339()),
                    );
                }
                if op_map
                    .get("blacklistedBy")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .is_none_or(|s| s.is_empty())
                {
                    if let Some(ref a) = actor_opt {
                        op_map.insert("blacklistedBy".to_string(), Value::String(a.clone()));
                    }
                }
                if op_map
                    .get("blacklistedReason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .is_none_or(|s| s.is_empty())
                {
                    op_map.insert(
                        "blacklistedReason".to_string(),
                        Value::String("Blacklisted via update".to_string()),
                    );
                }
                if op_map
                    .get("blacklistSource")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .is_none_or(|s| s.is_empty())
                {
                    op_map.insert(
                        "blacklistSource".to_string(),
                        Value::String("billing-update".to_string()),
                    );
                }
            } else if was_bl && now_bl {
                for keep_k in ["blacklistedAt", "blacklistedBy", "blacklistedReason", "blacklistSource"] {
                    if op_map
                        .get(keep_k)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .is_none_or(|s| s.is_empty())
                    {
                        if let Some(prev_v) = existing_op.get(keep_k).filter(|v| !v.is_null()) {
                            op_map.insert(keep_k.to_string(), prev_v.clone());
                        }
                    }
                }
            } else if was_bl && !now_bl {
                op_map.insert("blacklistedReason".to_string(), Value::Null);
                op_map.insert("blacklistedAt".to_string(), Value::Null);
                op_map.insert("blacklistedBy".to_string(), Value::Null);
                op_map.insert("blacklistSource".to_string(), Value::Null);
                op_map.insert(
                    "unblacklistedAt".to_string(),
                    Value::String(Utc::now().to_rfc3339()),
                );
                if let Some(ref a) = actor_opt {
                    op_map.insert("unblacklistedBy".to_string(), Value::String(a.clone()));
                }
            }
        }

        if let Some(map) = incoming_inner.as_object_mut() {
            map.insert("vehicleUid".to_string(), Value::String(immutable_uid));
            for preserve_key in [
                "confirmedProfile",
                "tqmsSnapshot",
                "tqmsSnapshotSyncedAt",
                "reconciliationState",
                "mergedIntoId",
                "mergedIntoUid",
                "mergedAt",
                "status",
            ] {
                if !map.contains_key(preserve_key) {
                    if let Some(prev_val) = ex_inner.get(preserve_key) {
                        map.insert(preserve_key.to_string(), prev_val.clone());
                    }
                }
            }
            map.insert("version".to_string(), Value::Number((current_ver + 1).into()));
        }
        sync_operational_metadata_mirrors(incoming_inner, &final_op);
    } else {
        let initial_ver = extract_vehicle_version(incoming_inner).max(1);
        if let Some(map) = incoming_inner.as_object_mut() {
            map.insert("version".to_string(), Value::Number(initial_ver.into()));
            if !map
                .get("vehicleUid")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
            {
                let tmp = DatabaseResource {
                    id: None,
                    resource_name: Some(ResourceName::VehicleResource),
                    inner_content: Some(Value::Object(map.clone())),
                    external_content: None,
                    sangh_branch: map
                        .get("sanghBranch")
                        .or_else(|| map.get("SanghBranch"))
                        .and_then(Value::as_str)
                        .map(str::to_string),
                };
                let uid = extract_or_derive_vehicle_uid(&tmp, None);
                map.insert("vehicleUid".to_string(), Value::String(uid));
            }
        }
    }

    Ok(expected_ver)
}

#[derive(Debug)]
pub(crate) enum CreateBillVehicleGateError {
    Blacklisted {
        reason: Option<String>,
        matched_via: String,
    },
    VersionConflict {
        current_version: i64,
        expected_version: i64,
    },
    ReconciliationRequired {
        vehicle_uid: String,
        diff_count: usize,
    },
}

fn extract_bill_vehicle_lookup_keys(
    bill_inner: &Value,
) -> (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i32>,
    Option<i64>,
) {
    let veh = bill_inner.get("vehicle");
    let uid = bill_inner
        .get("vehicleUid")
        .and_then(Value::as_str)
        .or_else(|| {
            veh.and_then(|v| v.get("vehicleUid"))
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let (ext_vid, ext_plate) = narayani_core::extract_bill_vehicle(bill_inner);
    let vid = ext_vid
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(normalize_ascii_digits)
        .or_else(|| {
            extract_string_or_int(veh.and_then(|v| v.get("tqmsVehicleId")))
                .or_else(|| extract_string_or_int(bill_inner.get("tqmsVehicleId")))
                .or_else(|| extract_string_or_int(bill_inner.get("VehicleId")))
                .map(|s| normalize_ascii_digits(&s))
                .filter(|s| !s.is_empty())
        });
    let plate = ext_plate
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let db_id = veh
        .and_then(|v| extract_string_or_int(v.get("dbId")))
        .or_else(|| extract_string_or_int(bill_inner.get("vehicleDbId")))
        .and_then(|s| normalize_ascii_digits(s.trim()).parse::<i32>().ok());

    let expected_ver = bill_inner
        .get("expectedVehicleResourceVersion")
        .and_then(Value::as_i64);

    (uid, vid, plate, db_id, expected_ver)
}

fn is_strict_reconciliation_before_billing_enabled(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
) -> bool {
    if std::env::var("RECONCILIATION_STRICT_BILLING")
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
    {
        return true;
    }
    if let Ok(settings) = cache.read_all_scoped(ResourceName::SettingResource, tenant_ctx) {
        for s in settings {
            if let Some(inner) = s.inner_content.as_ref() {
                let direct = inner
                    .get("requireReconciliationBeforeBilling")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let nested = inner
                    .pointer("/billing/requireReconciliationBeforeBilling")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if direct || nested {
                    return true;
                }
            }
        }
    }
    false
}

pub(crate) fn check_vehicle_gate_for_bill(
    cache: &crate::cache::Cache,
    tenant_ctx: &narayani_core::TenantContext,
    bill_inner: &Value,
) -> Result<(), CreateBillVehicleGateError> {
    let (uid_opt, vid_opt, plate_opt, db_id_opt, expected_ver_opt) =
        extract_bill_vehicle_lookup_keys(bill_inner);

    let (vids, canon_plates, hist_db_ids, resolved_uid_hint) = collect_vehicle_alias_sets(
        cache,
        tenant_ctx,
        uid_opt.as_deref(),
        vid_opt.as_deref(),
        plate_opt.as_deref(),
    );

    let effective_uid = uid_opt.or(resolved_uid_hint);
    let matched_vehicle = resolve_matched_vehicle(
        cache,
        tenant_ctx,
        db_id_opt,
        effective_uid.as_deref(),
        &vids,
        &canon_plates,
        &hist_db_ids,
    );

    let matched_uid = matched_vehicle
        .map(|mv| extract_or_derive_vehicle_uid(mv, effective_uid.as_deref()))
        .or(effective_uid);

    let bl = check_vehicle_and_alias_blacklist(
        cache,
        tenant_ctx,
        matched_vehicle,
        matched_uid.as_deref(),
        &vids,
        &canon_plates,
    );
    if bl.is_blacklisted {
        // Respect explicit unblacklist ONLY when the matched VehicleResource carries an explicit
        // unblacklist record (never let a newly recreated VehicleResource with default/absent
        // blacklist fields bypass a deleted blacklisted vehicle's HISTORY_TAG hit on a reused plate).
        let explicitly_unblacklisted_direct = matched_vehicle
            .and_then(|mv| mv.inner_content.as_ref())
            .is_some_and(|inner| {
                !crate::billing_actions::is_vehicle_blacklisted(inner)
                    && (inner
                        .pointer("/operationalMetadata/blacklistRemovalReason")
                        .or_else(|| inner.pointer("/metadata/blacklistRemovalReason"))
                        .or_else(|| inner.get("blacklistRemovalReason"))
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())
                        || inner
                            .pointer("/operationalMetadata/unblacklistedAt")
                            .or_else(|| inner.pointer("/metadata/unblacklistedAt"))
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.trim().is_empty())
                        || inner
                            .pointer("/operationalMetadata/isBlacklisted")
                            .and_then(Value::as_bool)
                            == Some(false))
            })
            && bl.matched_via.as_deref() == Some("HISTORY_TAG");
        if !explicitly_unblacklisted_direct {
            return Err(CreateBillVehicleGateError::Blacklisted {
                reason: bl.reason,
                matched_via: bl.matched_via.unwrap_or_else(|| "DIRECT".to_string()),
            });
        }
    }

    if let (Some(expected_ver), Some(mv)) = (expected_ver_opt, matched_vehicle) {
        let current_ver = mv
            .inner_content
            .as_ref()
            .map(extract_vehicle_version)
            .unwrap_or(1);
        if current_ver != expected_ver {
            return Err(CreateBillVehicleGateError::VersionConflict {
                current_version: current_ver,
                expected_version: expected_ver,
            });
        }
    }

    if is_strict_reconciliation_before_billing_enabled(cache, tenant_ctx) {
        if let Some(mv_inner) = matched_vehicle.and_then(|mv| mv.inner_content.as_ref()) {
            if let Some(snap) = mv_inner.get("tqmsSnapshot").filter(|v| v.is_object()) {
                let confirmed = extract_confirmed_profile(mv_inner);
                let diff = compare_profiles(&confirmed, snap);
                if !diff.diffs.is_empty() {
                    return Err(CreateBillVehicleGateError::ReconciliationRequired {
                        vehicle_uid: matched_uid.unwrap_or_default(),
                        diff_count: diff.diffs.len(),
                    });
                }
            }
        }
    }

    Ok(())
}

pub(crate) async fn ensure_confirmed_vehicle_and_stamp_bill(
    s_data: &ServerData,
    tenant_ctx: &narayani_core::TenantContext,
    bill: &mut DatabaseResource,
) {
    let Some(bill_inner) = bill.inner_content.as_mut() else {
        return;
    };
    if let Some(map) = bill_inner.as_object_mut() {
        map.remove("expectedVehicleResourceVersion");
    }

    let (uid_opt, vid_opt, plate_opt, db_id_opt, _) = extract_bill_vehicle_lookup_keys(bill_inner);
    if uid_opt.is_none() && vid_opt.is_none() && plate_opt.is_none() && db_id_opt.is_none() {
        return;
    }

    enum Action {
        StampOnly(String),
        UpdateExisting(i32, DatabaseResource, String, Option<(Value, Value)>),
        CreateNew(DatabaseResource, String),
    }

    let action = {
        let cache = s_data.cache.read().await;
        let (vids, canon_plates, hist_db_ids, resolved_uid_hint) = collect_vehicle_alias_sets(
            &cache,
            tenant_ctx,
            uid_opt.as_deref(),
            vid_opt.as_deref(),
            plate_opt.as_deref(),
        );
        let eff_uid = uid_opt.clone().or(resolved_uid_hint);
        let matched = resolve_matched_vehicle(
            &cache,
            tenant_ctx,
            db_id_opt,
            eff_uid.as_deref(),
            &vids,
            &canon_plates,
            &hist_db_ids,
        )
        .filter(|existing| {
            // Item 9: Never stamp VUID-A onto B's bill when B has a distinct non-empty VehicleId.
            let Some(ref bv) = vid_opt.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
                return true;
            };
            let existing_vid = existing
                .inner_content
                .as_ref()
                .and_then(extract_tqms_vehicle_id);
            match existing_vid {
                Some(ref ev) if !ev.is_empty() => ev.eq_ignore_ascii_case(bv),
                _ => true,
            }
        });

        if let Some(existing) = matched {
            let uid = extract_or_derive_vehicle_uid(existing, eff_uid.as_deref());
            let ex_inner = existing.inner_content.as_ref().cloned().unwrap_or_else(|| json!({}));
            let needs_init = !ex_inner
                .get("confirmedProfile")
                .is_some_and(Value::is_object)
                || !ex_inner
                    .get("vehicleUid")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
                || !ex_inner.get("version").and_then(Value::as_i64).is_some_and(|v| v >= 1);
            // Item 8 / BE-01: If the bill carries an updated vehicleNumber or owner details for this
            // same VehicleId, keep VehicleResource & VehicleHistoryResource aligned so Sadasya Suchi
            // and owner directory stay fresh.
            let ex_plate = extract_raw_plate(&ex_inner).unwrap_or_default();
            let bill_plate_update = plate_opt
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty() && *p != ex_plate.trim())
                .map(String::from);
            let bill_veh_obj = bill_inner.get("vehicle").and_then(Value::as_object);
            let bill_owners_arr = bill_veh_obj
                .and_then(|v| v.get("owners").or_else(|| v.get("Owners")))
                .filter(|v| v.as_array().is_some_and(|a| !a.is_empty()))
                .cloned();
            let bill_owner_name_phone = bill_veh_obj
                .and_then(|v| {
                    v.get("ownerName")
                        .or_else(|| v.get("OwnerName"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|name| {
                            let phone = v
                                .get("ownerPhone")
                                .or_else(|| v.get("phone"))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .unwrap_or("")
                                .to_string();
                            (name.to_string(), phone)
                        })
                });
            let owner_differs = if let Some(ref b_owners) = bill_owners_arr {
                let ex_owners = extract_canonical_owners(&ex_inner);
                let b_canon = extract_canonical_owners(&json!({ "Owners": b_owners }));
                let mut ex_t: Vec<_> = ex_owners.iter().map(|o| &o.tuple).collect();
                let mut b_t: Vec<_> = b_canon.iter().map(|o| &o.tuple).collect();
                ex_t.sort();
                b_t.sort();
                !b_t.is_empty() && ex_t != b_t
            } else if let Some((ref bname, ref bphone)) = bill_owner_name_phone {
                let ex_owners = extract_canonical_owners(&ex_inner);
                let (d_name, d_phone, _) = summarize_owners_by_role(&ex_owners, "DHANI");
                let (s_name, s_phone, _) = summarize_owners_by_role(&ex_owners, "SANCHALAK");
                let cur_name = if !d_name.is_empty() { d_name } else { s_name };
                let cur_phone = if !d_phone.is_empty() { d_phone } else { s_phone };
                normalize_ws_lower(&cur_name) != normalize_ws_lower(bname)
                    || (!bphone.is_empty() && normalize_phone_10(&cur_phone) != normalize_phone_10(bphone))
            } else {
                false
            };
            if needs_init || bill_plate_update.is_some() || owner_differs {
                if let Some(ex_id) = existing.id {
                    let mut updated_inner = if needs_init {
                        initialize_confirmed_vehicle_inner(
                            &ex_inner,
                            Some(ex_id),
                            ex_inner.get("tqmsSnapshot"),
                        )
                    } else {
                        ex_inner.clone()
                    };
                    let mut hist_change = None;
                    if let Some(new_plate) = bill_plate_update {
                        let new_norm = narayani_core::normalize_vehicle_number(&new_plate)
                            .unwrap_or_else(|| new_plate.clone());
                        let new_canon = canonical_plate_key(&new_plate);
                        if let Some(map) = updated_inner.as_object_mut() {
                            map.insert("VehicleNumber".to_string(), Value::String(new_plate.clone()));
                            map.insert("NormalizedVehicleNumber".to_string(), Value::String(new_norm.clone()));
                            if !new_canon.is_empty() {
                                map.insert("canonicalVehicleNumber".to_string(), Value::String(new_canon));
                            }
                            if let Some(cp) = map.get_mut("confirmedProfile").and_then(Value::as_object_mut) {
                                cp.insert("VehicleNumber".to_string(), Value::String(new_plate.clone()));
                                cp.insert("NormalizedVehicleNumber".to_string(), Value::String(new_norm));
                            }
                        }
                        hist_change = Some((ex_inner.clone(), updated_inner.clone()));
                    }
                    if owner_differs {
                        let next_owners_val = if let Some(b_owners) = bill_owners_arr {
                            b_owners
                        } else if let Some((bname, bphone)) = bill_owner_name_phone {
                            json!([{
                                "Name": bname,
                                "Phone": bphone,
                                "Type": "Main Owner"
                            }])
                        } else {
                            Value::Null
                        };
                        if next_owners_val.is_array() {
                            if let Some(map) = updated_inner.as_object_mut() {
                                map.insert("Owners".to_string(), next_owners_val.clone());
                                sync_top_level_owner_fields(map, &next_owners_val);
                                if let Some(cp) = map.get_mut("confirmedProfile").and_then(Value::as_object_mut) {
                                    cp.insert("Owners".to_string(), next_owners_val);
                                }
                            }
                            if hist_change.is_none() {
                                hist_change = Some((ex_inner.clone(), updated_inner.clone()));
                            } else if let Some((_, ref mut after)) = hist_change {
                                *after = updated_inner.clone();
                            }
                        }
                    }
                    let final_uid = updated_inner
                        .get("vehicleUid")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or(uid);
                    let mut updated = existing.clone();
                    updated.inner_content = Some(updated_inner);
                    Action::UpdateExisting(ex_id, updated, final_uid, hist_change)
                } else {
                    Action::StampOnly(uid)
                }
            } else {
                Action::StampOnly(uid)
            }
        } else {
            let mut raw = serde_json::Map::new();
            if let Some(ref plate) = plate_opt {
                raw.insert("VehicleNumber".to_string(), Value::String(plate.clone()));
                raw.insert(
                    "NormalizedVehicleNumber".to_string(),
                    Value::String(
                        narayani_core::normalize_vehicle_number(plate)
                            .unwrap_or_else(|| plate.clone()),
                    ),
                );
            }
            if let Some(ref vid) = vid_opt {
                raw.insert("VehicleId".to_string(), Value::String(vid.clone()));
            }
            let veh_obj = bill_inner.get("vehicle").and_then(Value::as_object);
            if let Some(vt) = veh_obj
                .and_then(|v| v.get("vehicleType").or_else(|| v.get("VehicleType")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                raw.insert("VehicleType".to_string(), Value::String(vt.to_string()));
            }
            if let Some(owners) = veh_obj
                .and_then(|v| v.get("owners").or_else(|| v.get("Owners")))
                .filter(|v| v.is_array())
            {
                raw.insert("Owners".to_string(), owners.clone());
            } else if let Some(owner_name) = veh_obj
                .and_then(|v| v.get("ownerName").or_else(|| v.get("OwnerName")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let owner_phone = veh_obj
                    .and_then(|v| v.get("ownerPhone").or_else(|| v.get("phone")))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                raw.insert(
                    "Owners".to_string(),
                    json!([{
                        "Name": owner_name,
                        "Phone": owner_phone,
                        "Type": "Main Owner"
                    }]),
                );
            }
            let branch = bill
                .sangh_branch
                .clone()
                .or_else(|| narayani_core::extract_sangh_branch_from_value(bill_inner))
                .or_else(|| tenant_ctx.sangh_branch().map(str::to_string));
            if let Some(ref b) = branch {
                raw.insert("sanghBranch".to_string(), Value::String(b.clone()));
            }
            let initialized = initialize_confirmed_vehicle_inner(&Value::Object(raw), None, None);
            let final_uid = initialized
                .get("vehicleUid")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_default();
            let new_res = DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(initialized),
                external_content: Some(json!({ "createdTime": Utc::now().to_rfc3339() })),
                sangh_branch: branch,
            };
            Action::CreateNew(new_res, final_uid)
        }
    };

    let final_uid = match action {
        Action::StampOnly(uid) => uid,
        Action::UpdateExisting(id, updated, uid, hist_change) => {
            if s_data
                .db
                .update_resource(ResourceName::VehicleResource, id, &updated)
                .await
                .is_ok()
            {
                s_data
                    .cache
                    .write()
                    .await
                    .write(ResourceName::VehicleResource, id, updated.clone());
                s_data.after_cache_mutated(ResourceName::VehicleResource, id, Some(&updated), false);
                if let Some((before, after)) = hist_change {
                    let branch = tenant_ctx.sangh_branch();
                    let _ = crate::vehicle_history::record_vehicle_change_scoped(
                        s_data,
                        crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
                        Some(id),
                        Some(&before),
                        Some(&after),
                        Some("billing_plate_sync".to_string()),
                        Some("Updated VehicleResource plate from new bill".to_string()),
                        (!uid.is_empty()).then_some(uid.as_str()),
                        branch,
                    )
                    .await;
                }
            }
            uid
        }
        Action::CreateNew(mut new_res, uid) => {
            if let Ok(new_id) = s_data
                .db
                .create_resource(ResourceName::VehicleResource, &new_res)
                .await
            {
                new_res.id = Some(new_id);
                s_data
                    .cache
                    .write()
                    .await
                    .write(ResourceName::VehicleResource, new_id, new_res.clone());
                s_data.after_cache_mutated(
                    ResourceName::VehicleResource,
                    new_id,
                    Some(&new_res),
                    false,
                );
            }
            uid
        }
    };

    if !final_uid.is_empty() {
        if let Some(map) = bill_inner.as_object_mut() {
            map.insert("vehicleUid".to_string(), Value::String(final_uid.clone()));
            if let Some(Value::Object(ref mut veh_map)) = map.get_mut("vehicle") {
                veh_map.insert("vehicleUid".to_string(), Value::String(final_uid));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_mock_server_data_with_state, MockDbState};
    use actix_web::{http::StatusCode, test as web_test, web, HttpMessage};
    use narayani_core::roles::Roles;

    fn make_claims(
        role: Roles,
        role_name: Option<&str>,
        branch: &str,
        uid: i32,
    ) -> crate::auth::Claims {
        crate::auth::Claims {
            sub: format!("user{}@test.com", uid),
            exp: 9_999_999_999,
            iat: 1_000_000_000,
            role,
            user_id: Some(uid),
            jti: None,
            role_name: role_name.map(str::to_string),
            tenant_id: Some(branch.to_string()),
            sangh_branch: Some(branch.to_string()),
            allowed_routes: None,
            branch_id: None,
        }
    }

    async fn setup_mock(
        state: MockDbState,
    ) -> (web::Data<Arc<ServerData>>, Arc<tokio::sync::Mutex<MockDbState>>) {
        let (s_data, db_state) = create_mock_server_data_with_state(state).await;
        {
            let mut cache = s_data.cache.write().await;
            cache.load_from_db(&s_data.db).await;
        }
        (s_data, db_state)
    }

    fn req_with_claims(
        req_builder: web_test::TestRequest,
        claims: crate::auth::Claims,
    ) -> HttpRequest {
        let req = req_builder.to_http_request();
        req.extensions_mut().insert(claims);
        req
    }

    #[test]
    fn test_sha256_canonical_plate_and_trailing_digits() {
        assert_eq!(
            sha256_prefixed_hex(b""),
            "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_prefixed_hex(b"abc"),
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );

        let p1 = canonical_plate_key("BA-०१-PA-१२३४");
        let p2 = canonical_plate_key("BA 1 PA 1234");
        assert!(!p1.is_empty());
        assert_eq!(p1, p2);
        assert_eq!(trailing_four_digits(&p1).as_deref(), Some("1234"));
        assert_eq!(levenshtein_distance("BA1PA1234", "BA1PA1235"), 1);
    }

    #[test]
    fn test_compare_profiles_ignores_sangh_branch_and_detects_diffs() {
        let confirmed = json!({
            "VehicleId": 36044,
            "VehicleNumber": "SA-365-JA-2587",
            "VehicleType": "Container 6 Wheeler 20 ft",
            "sanghBranch": "Loadboard sthaniya",
            "SanghBranch": "Loadboard sthaniya",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{
                "Name": "Sita Sharma",
                "Phone": "9800000001",
                "Type": "Main Owner",
                "SanghBranch": "Loadboard sthaniya"
            }]
        });

        let same_except_branch = json!({
            "VehicleId": 36044,
            "VehicleNumber": "SA-365-JA-2587",
            "VehicleType": "Container 6 Wheeler 20 ft",
            "sanghBranch": "One Truck Sthaniya, Loadboard sthaniya",
            "SanghBranch": "One Truck Sthaniya",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{
                "Name": "Sita  Sharma",
                "Phone": "+977-9800000001",
                "Type": "Main Owner",
                "SanghBranch": "Different Branch"
            }]
        });
        let no_diff = compare_profiles(&confirmed, &same_except_branch);
        assert!(
            no_diff.diffs.is_empty(),
            "SanghBranch differences must be ignored: {:?}",
            no_diff.diffs
        );
        assert!(!no_diff.plate_changed);
        assert_eq!(no_diff.confirmed_fingerprint, no_diff.tqms_fingerprint);

        let changed_tqms = json!({
            "VehicleId": 36044,
            "VehicleNumber": "SA-365-PHA-2587",
            "VehicleType": "Container 10 Wheeler 17 Ton",
            "Registration": { "Status": "DEREGISTERED" },
            "Owners": [{
                "Name": "Hari Sharma",
                "Phone": "9811111111",
                "Type": "Main Owner",
                "SanghBranch": "Loadboard sthaniya"
            }]
        });
        let diff = compare_profiles(&confirmed, &changed_tqms);
        assert!(diff.plate_changed);
        assert!(diff.requires_vehicle_decision);
        assert!(diff.requires_owner_decision);
        assert_ne!(diff.confirmed_fingerprint, diff.tqms_fingerprint);
        assert!(diff.diffs.iter().any(|d| d.key == "vehicleNumber"));
        assert!(diff.diffs.iter().any(|d| d.key == "vehicleType"));
        assert!(diff.diffs.iter().any(|d| d.key == "registrationStatus"));
    }

    #[actix_web::test]
    async fn test_evaluate_reconciliation_outcomes_and_zero_db_writes() {
        let mut state = MockDbState::default();
        let confirmed_v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 1001,
                "VehicleNumber": "BA-01-KHA-1111",
                "VehicleType": "Truck 10T",
                "sanghBranch": "Branch A",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Ram Thapa", "Phone": "9841000001", "Type": "Main Owner" }]
            }),
            Some(10),
            None,
        );
        let confirmed_uid = confirmed_v["vehicleUid"].as_str().unwrap().to_string();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(confirmed_v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicleUid": confirmed_uid,
                    "vehicle": { "id": "1001", "vehicleNumber": "BA-01-KHA-1111" },
                    "billingDate": "2026-10-28",
                    "total": 1000.0,
                    "sanghBranch": "Branch A"
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let ambig_v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 2002,
                "VehicleNumber": "NA-02-KHA-9999",
                "VehicleType": "Bus",
                "sanghBranch": "Branch A",
                "Owners": [{ "Name": "Gita Karki", "Phone": "9841000099", "Type": "Main Owner" }]
            }),
            Some(11),
            None,
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(ambig_v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(30),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schema": "rbac.rolePolicy.v1",
                    "role": "Operator",
                    "sanghBranch": "Branch A",
                    "permissions": {
                        "BillResource": ["VIEW", "CREATE"],
                        "VehicleResource": ["VIEW", "RECONCILE", "CONFIRM_NUMBER_CHANGE", "LINK_IDENTITY", "UPDATE_SMS_PHONE", "UPDATE_TAGS"]
                    }
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );

        let (s_data, db_state) = setup_mock(state).await;
        let claims = make_claims(Roles::Operator, Some("Operator"), "Branch A", 50);

        // 1. NEW_VEHICLE
        let resp_new = evaluate_vehicle_reconciliation(
            web::Json(EvaluateReconciliationRequest {
                vehicle_resource_id: None,
                vehicle_uid: None,
                vehicle_number: Some("GA-01-PA-7777".into()),
                tqms_vehicle_id: Some("99999".into()),
                tqms_snapshot: Some(json!({
                    "VehicleId": 99999,
                    "VehicleNumber": "GA-01-PA-7777",
                    "Owners": [{ "Name": "Brand New", "Phone": "9800007777", "Type": "Main Owner" }]
                })),
                tqms_snapshot_fetched_at: None,
                sangh_branch: Some("Branch A".to_string()),
                include_receipts: Some(true),
                receipts_limit: None,
                include_similar_candidates: Some(true),
                include_route_details: None,
            }),
            req_with_claims(web_test::TestRequest::post(), claims.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_new.status(), StatusCode::OK);
        let body_new: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_new.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(body_new["status"], "NEW_VEHICLE");

        // 2. DIFF_DETECTED + billing history + RBAC canConfirmNumberChange
        let resp_diff = evaluate_vehicle_reconciliation(
            web::Json(EvaluateReconciliationRequest {
                vehicle_resource_id: None,
                vehicle_uid: None,
                vehicle_number: Some("BA-01-KHA-1112".into()),
                tqms_vehicle_id: Some("1001".into()),
                tqms_snapshot: Some(json!({
                    "VehicleId": 1001,
                    "VehicleNumber": "BA-01-KHA-1112",
                    "VehicleType": "Truck 10T",
                    "Registration": { "Status": "ACTIVE" },
                    "Owners": [{ "Name": "Ram Thapa", "Phone": "9841000001", "Type": "Main Owner" }]
                })),
                tqms_snapshot_fetched_at: None,
                sangh_branch: Some("Branch A".to_string()),
                include_receipts: Some(true),
                receipts_limit: None,
                include_similar_candidates: Some(true),
                include_route_details: None,
            }),
            req_with_claims(web_test::TestRequest::post(), claims.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_diff.status(), StatusCode::OK);
        let body_diff: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_diff.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(body_diff["status"], "RECONCILIATION_REQUIRED");
        assert_eq!(body_diff["hasBillingHistory"], true);
        assert_eq!(body_diff["receipts"].as_array().unwrap().len(), 1);
        assert_eq!(body_diff["permissions"]["canConfirmNumberChange"], true);
        assert_eq!(body_diff["vehicleUid"], confirmed_uid);

        // 3. IDENTITY_AMBIGUOUS when plate changed but shares trailing 4 digits & owner with #11
        let resp_ambig = evaluate_vehicle_reconciliation(
            web::Json(EvaluateReconciliationRequest {
                vehicle_resource_id: None,
                vehicle_uid: None,
                vehicle_number: Some("NA-09-KHA-9999".into()),
                tqms_vehicle_id: Some("8888".into()),
                tqms_snapshot: Some(json!({
                    "VehicleId": 8888,
                    "VehicleNumber": "NA-09-KHA-9999",
                    "VehicleType": "Bus",
                    "Owners": [{ "Name": "Gita Karki", "Phone": "9841000099", "Type": "Main Owner" }]
                })),
                tqms_snapshot_fetched_at: None,
                sangh_branch: Some("Branch A".to_string()),
                include_receipts: Some(false),
                receipts_limit: None,
                include_similar_candidates: Some(true),
                include_route_details: None,
            }),
            req_with_claims(web_test::TestRequest::post(), claims),
            s_data.clone(),
        )
        .await;
        assert_eq!(resp_ambig.status(), StatusCode::OK);
        let body_ambig: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(resp_ambig.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(body_ambig["status"], "IDENTITY_LINK_REQUIRED");
        assert!(!body_ambig["similarCandidates"].as_array().unwrap().is_empty());

        // Zero DB writes from evaluate
        let guard = db_state.lock().await;
        assert_eq!(guard.tables.get("vehicleresource").unwrap().len(), 2);
        assert!(guard.tables.get("vehiclehistoryresource").is_none());
    }

    #[actix_web::test]
    async fn test_commit_reconciliation_idempotency_conflict_permissions_and_decisions() {
        let mut state = MockDbState::default();
        let mut v_inner = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 555,
                "VehicleNumber": "LU-01-KHA-4444",
                "VehicleType": "Bus 27",
                "sanghBranch": "Branch A",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Bikash Oli", "Phone": "9851000444", "Type": "Main Owner" }],
                "metadata": { "tags": ["swoyam"], "smsPhone": "9851000444" }
            }),
            Some(5),
            None,
        );
        let v_op = extract_operational_metadata(&v_inner);
        sync_operational_metadata_mirrors(&mut v_inner, &v_op);
        let seeded_uid = v_inner["vehicleUid"].as_str().unwrap().to_string();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(5),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(v_inner),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicleUid": seeded_uid,
                    "vehicle": { "id": "555", "vehicleNumber": "LU-01-KHA-4444" },
                    "billingDate": "2026-10-01",
                    "total": 1000.0,
                    "sanghBranch": "Branch A"
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        // Role WITHOUT CONFIRM_NUMBER_CHANGE
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(40),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schema": "rbac.rolePolicy.v1",
                    "role": "User",
                    "sanghBranch": "Branch A",
                    "permissions": {
                        "BillResource": ["VIEW", "CREATE"],
                        "VehicleResource": ["VIEW", "UPDATE", "RECONCILE"]
                    }
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        // Admin policy WITH CONFIRM_NUMBER_CHANGE + RECONCILE
        state.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(41),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "schema": "rbac.rolePolicy.v1",
                    "role": "Admin",
                    "sanghBranch": "Branch A",
                    "permissions": {
                        "BillResource": ["VIEW", "CREATE"],
                        "VehicleResource": ["VIEW", "UPDATE", "RECONCILE", "CONFIRM_NUMBER_CHANGE", "LINK_IDENTITY", "UPDATE_SMS_PHONE", "UPDATE_TAGS"]
                    }
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );

        let (s_data, _db) = setup_mock(state).await;
        let user_claims = make_claims(Roles::User, Some("User"), "Branch A", 101);
        let admin_claims = make_claims(Roles::Admin, Some("Admin"), "Branch A", 102);

        let updated_tqms = json!({
            "VehicleId": 555,
            "VehicleNumber": "LU-01-KHA-4455",
            "VehicleType": "Bus 27",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Bikash Oli", "Phone": "9851000444", "Type": "Main Owner" }]
        });

        // 1. User without CONFIRM_NUMBER_CHANGE -> 403 on plate change
        let r_forbid = commit_vehicle_reconciliation(
            web::Json(CommitReconciliationRequest {
                vehicle_resource_id: "5".into(),
                expected_version: Some(1),
                tqms_fingerprint: None,
                decision: "UPDATE_TQMS".into(),
                owner_change_type: None,
                reason: Some("Plate replaced at DOTM".into()),
                tqms_snapshot: Some(updated_tqms.clone()),
            }),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "k-forbid")),
                user_claims,
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_forbid.status(), StatusCode::FORBIDDEN);

        // 2. Short reason on UPDATE_TQMS -> 422
        let r_422 = commit_vehicle_reconciliation(
            web::Json(CommitReconciliationRequest {
                vehicle_resource_id: "5".into(),
                expected_version: Some(1),
                tqms_fingerprint: None,
                decision: "UPDATE_TQMS".into(),
                owner_change_type: None,
                reason: Some("ok".into()),
                tqms_snapshot: Some(updated_tqms.clone()),
            }),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "k-short")),
                admin_claims.clone(),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_422.status(), StatusCode::UNPROCESSABLE_ENTITY);

        // 3. Stale expectedVersion -> 409 VERSION_CONFLICT
        let r_409 = commit_vehicle_reconciliation(
            web::Json(CommitReconciliationRequest {
                vehicle_resource_id: "5".into(),
                expected_version: Some(99),
                tqms_fingerprint: None,
                decision: "UPDATE_TQMS".into(),
                owner_change_type: None,
                reason: Some("Valid DOTM letter".into()),
                tqms_snapshot: Some(updated_tqms.clone()),
            }),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "k-stale")),
                admin_claims.clone(),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_409.status(), StatusCode::CONFLICT);

        // 4. Admin UPDATE_TQMS with plate change -> 200, preserves operationalMetadata & bumps version -> 2
        let make_commit_req = || CommitReconciliationRequest {
            vehicle_resource_id: "5".into(),
            expected_version: Some(1),
            tqms_fingerprint: None,
            decision: "UPDATE_TQMS".into(),
            owner_change_type: None,
            reason: Some("Confirmed DOTM plate replacement".into()),
            tqms_snapshot: Some(updated_tqms.clone()),
        };
        let r_ok = commit_vehicle_reconciliation(
            web::Json(make_commit_req()),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "idem-1")),
                admin_claims.clone(),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_ok.status(), StatusCode::OK);
        let b_ok: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_ok.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(b_ok["version"], 2);
        assert_eq!(b_ok["billingVehicle"]["vehicleNumber"], "LU-01-KHA-4455");
        assert!(b_ok["historyRecordId"].is_string());

        let saved_after_commit = s_data
            .cache
            .read()
            .await
            .read(ResourceName::VehicleResource, 5)
            .unwrap();
        let saved_inner = saved_after_commit.inner_content.as_ref().unwrap();
        assert_eq!(saved_inner["operationalMetadata"]["managementTag"], "swoyam");
        assert_eq!(saved_inner["metadata"]["tags"], json!(["swoyam"]));
        assert_eq!(saved_inner["operationalMetadata"]["smsPhone"], "9851000444");

        // 5. Idempotent replay with same key & body returns exact cached 200 without bumping version again
        let r_replay = commit_vehicle_reconciliation(
            web::Json(make_commit_req()),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "idem-1")),
                admin_claims.clone(),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_replay.status(), StatusCode::OK);
        let b_rep: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_replay.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(b_rep["version"], 2);

        // 6. Same key with DIFFERENT payload -> 409 IDEMPOTENCY_CONFLICT
        let r_idem_conflict = commit_vehicle_reconciliation(
            web::Json(CommitReconciliationRequest {
                vehicle_resource_id: "5".into(),
                expected_version: Some(2),
                tqms_fingerprint: None,
                decision: "KEEP_BILLING".into(),
                owner_change_type: None,
                reason: Some("Keep local".into()),
                tqms_snapshot: Some(updated_tqms.clone()),
            }),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "idem-1")),
                admin_claims.clone(),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_idem_conflict.status(), StatusCode::CONFLICT);

        // 7. KEEP_BILLING on a subsequent TQMS change defers future evaluate() of the same fingerprint
        let newer_tqms = json!({
            "VehicleId": 555,
            "VehicleNumber": "LU-01-KHA-4455",
            "VehicleType": "Heavy Bus 32",
            "Registration": { "Status": "ACTIVE" },
            "Owners": [{ "Name": "Bikash Oli", "Phone": "9851000444", "Type": "Main Owner" }]
        });
        let r_keep = commit_vehicle_reconciliation(
            web::Json(CommitReconciliationRequest {
                vehicle_resource_id: "5".into(),
                expected_version: Some(2),
                tqms_fingerprint: None,
                decision: "KEEP_BILLING".into(),
                owner_change_type: None,
                reason: Some("Keep billing type until renewal".into()),
                tqms_snapshot: Some(newer_tqms.clone()),
            }),
            req_with_claims(
                web_test::TestRequest::post().insert_header(("Idempotency-Key", "idem-keep")),
                admin_claims.clone(),
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_keep.status(), StatusCode::OK);

        let r_eval_deferred = evaluate_vehicle_reconciliation(
            web::Json(EvaluateReconciliationRequest {
                vehicle_resource_id: Some("5".into()),
                vehicle_uid: None,
                vehicle_number: Some("LU-01-KHA-4455".into()),
                tqms_vehicle_id: Some("555".into()),
                tqms_snapshot: Some(newer_tqms),
                tqms_snapshot_fetched_at: None,
                sangh_branch: Some("Branch A".to_string()),
                include_receipts: None,
                receipts_limit: None,
                include_similar_candidates: None,
                include_route_details: None,
            }),
            req_with_claims(web_test::TestRequest::post(), admin_claims),
            s_data.clone(),
        )
        .await;
        let b_eval: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_eval_deferred.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(b_eval["status"], "MATCHED");
        assert_eq!(b_eval["isDeferredForCurrentTqms"], true);
    }

    #[actix_web::test]
    async fn test_identity_link_and_mark_distinct() {
        let mut state = MockDbState::default();
        let mut v1 = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 301,
                "VehicleNumber": "KA-01-PA-1234",
                "VehicleType": "Truck",
                "sanghBranch": "Branch A",
                "Owners": [{ "Name": "Manoj Thapa", "Phone": "9801234567", "Type": "Main Owner" }],
                "metadata": { "tags": ["swoyam"] }
            }),
            Some(1),
            None,
        );
        let op1 = extract_operational_metadata(&v1);
        sync_operational_metadata_mirrors(&mut v1, &op1);
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(v1),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let v2 = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 302,
                "VehicleNumber": "BA-05-PA-1234",
                "VehicleType": "Truck",
                "sanghBranch": "Branch A",
                "Owners": [{ "Name": "Manoj Thapa", "Phone": "9801234567", "Type": "Main Owner" }]
            }),
            Some(2),
            None,
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(v2),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );

        let (s_data, _db) = setup_mock(state).await;
        let admin = make_claims(Roles::Admin, Some("Admin"), "Branch A", 1);

        // 1. mark-distinct between #1 and target plate BA-05-PA-1234 / id 302
        let r_md = mark_vehicles_distinct(
            web::Json(MarkVehiclesDistinctRequest {
                source_vehicle_resource_id: "1".into(),
                tqms_vehicle_id: Some("302".into()),
                vehicle_number: Some("BA-05-PA-1234".into()),
                reason: Some("Two separate trucks owned by same person".into()),
            }),
            req_with_claims(web_test::TestRequest::post(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_md.status(), StatusCode::OK);
        let pair_hash = compute_distinct_pair_hash(
            s_data
                .cache
                .read()
                .await
                .read(ResourceName::VehicleResource, 1)
                .unwrap()
                .inner_content
                .as_ref()
                .unwrap()["vehicleUid"]
                .as_str()
                .unwrap(),
            Some("302"),
            Some("BA-05-PA-1234"),
        );
        let branch_slug = narayani_core::normalize_tenant_slug("Branch A");
        assert!(s_data
            .cache
            .read()
            .await
            .has_vehicle_distinct_link(&branch_slug, &pair_hash));

        // 2. Link identity #1 to updated TQMS plate & id -> preserves tags & bumps version
        let r_link = link_vehicle_identity(
            web::Json(LinkVehicleIdentityRequest {
                existing_vehicle_resource_id: "1".into(),
                expected_version: Some(1),
                tqms_vehicle_id: "301".into(),
                vehicle_number: "KA-01-PA-1235".into(),
                reason: Some("Plate updated at DOTM".into()),
                tqms_snapshot: Some(json!({
                    "VehicleId": 301,
                    "VehicleNumber": "KA-01-PA-1235",
                    "VehicleType": "Truck",
                    "Owners": [{ "Name": "Manoj Thapa", "Phone": "9801234567", "Type": "Main Owner" }]
                })),
            }),
            req_with_claims(web_test::TestRequest::post(), admin),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_link.status(), StatusCode::OK);
        let cache = s_data.cache.read().await;
        let winner = cache.read(ResourceName::VehicleResource, 1).unwrap();
        let w_inner = winner.inner_content.as_ref().unwrap();
        assert_eq!(w_inner["VehicleNumber"], "KA-01-PA-1235");
        assert_eq!(w_inner["version"], 2);
        assert_eq!(w_inner["operationalMetadata"]["managementTag"], "swoyam");
        assert_eq!(w_inner["metadata"]["tags"], json!(["swoyam"]));
    }

    #[actix_web::test]
    async fn test_five_orthogonal_patch_routes_and_version_conflict() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghCode": "NSA",
                    "sanghBranch": "Branch A",
                    "features": { "displacedTaggingEnabled": true }
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 700,
                "VehicleNumber": "BA-02-JA-7000",
                "VehicleType": "Tipper",
                "sanghBranch": "Branch A",
                "Owners": [{ "Name": "Kiran Rai", "Phone": "9800000700", "Type": "Main Owner" }]
            }),
            Some(70),
            None,
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(70),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let (s_data, _db) = setup_mock(state).await;
        let admin = make_claims(Roles::Admin, Some("Admin"), "Branch A", 1);

        // 1. sms-phone (1 -> 2)
        let r_phone = patch_vehicle_sms_phone(
            web::Path::from(70),
            web::Json(PatchSmsPhoneRequest {
                phone: Some("9841223344".into()),
                expected_version: Some(1),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_phone.status(), StatusCode::OK);

        // 2. tags (stale version -> 409, then invalid tag -> 422, then valid -> 200 (2 -> 3))
        let r_tags_409 = patch_vehicle_tags(
            web::Path::from(70),
            web::Json(PatchTagsRequest {
                management_tag: Some("swoyam".into()),
                custom_tags: None,
                tags: None,
                expected_version: Some(1),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_tags_409.status(), StatusCode::CONFLICT);

        let r_tags_422 = patch_vehicle_tags(
            web::Path::from(70),
            web::Json(PatchTagsRequest {
                management_tag: Some("invalid-tag".into()),
                custom_tags: None,
                tags: None,
                expected_version: Some(2),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_tags_422.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let r_tags = patch_vehicle_tags(
            web::Path::from(70),
            web::Json(PatchTagsRequest {
                management_tag: Some("swoyam".into()),
                custom_tags: Some(vec!["vip".into()]),
                tags: None,
                expected_version: Some(2),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_tags.status(), StatusCode::OK);

        // 3. displacement (missing reason defaults to Nepali default -> 200 (3 -> 4), valid -> 200 (4 -> 5))
        let r_disp_default = patch_vehicle_displacement(
            web::Path::from(70),
            web::Json(PatchDisplacementRequest {
                is_displaced: true,
                reason: None,
                expected_version: Some(3),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_disp_default.status(), StatusCode::OK);
        let disp_default_body: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_disp_default.into_body())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            disp_default_body["operationalMetadata"]["displacedReason"],
            "प्रयोगकर्ताद्वारा विस्थापित"
        );

        let r_disp = patch_vehicle_displacement(
            web::Path::from(70),
            web::Json(PatchDisplacementRequest {
                is_displaced: true,
                reason: Some("Sold out".into()),
                expected_version: Some(4),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_disp.status(), StatusCode::OK);

        // 4. blacklist (5 -> 6)
        let r_bl = patch_vehicle_blacklist(
            web::Path::from(70),
            web::Json(PatchBlacklistRequest {
                is_blacklisted: true,
                reason: Some("Overdue penalty".into()),
                expected_version: Some(5),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_bl.status(), StatusCode::OK);

        // 5. attachments (invalid kind -> 422, valid "attachments" -> 200 (6 -> 7))
        let r_att_422 = patch_vehicle_attachments(
            web::Path::from(70),
            web::Json(PatchAttachmentsRequest {
                kind: "invalidKind".into(),
                files: json!([]),
                expected_version: Some(6),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_att_422.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let r_att = patch_vehicle_attachments(
            web::Path::from(70),
            web::Json(PatchAttachmentsRequest {
                kind: "attachments".into(),
                files: json!([{ "url": "/files/bb.pdf" }]),
                expected_version: Some(6),
            }),
            req_with_claims(web_test::TestRequest::patch(), admin),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_att.status(), StatusCode::OK);

        let cache = s_data.cache.read().await;
        let saved = cache.read(ResourceName::VehicleResource, 70).unwrap();
        let inner = saved.inner_content.as_ref().unwrap();
        assert_eq!(inner["version"], 7);
        assert_eq!(inner["operationalMetadata"]["smsPhone"], "9841223344");
        assert_eq!(inner["operationalMetadata"]["isDisplaced"], true);
        assert_eq!(inner["operationalMetadata"]["isBlacklisted"], true);
        assert_eq!(inner["isBlacklisted"], true);
        assert_eq!(
            inner["operationalMetadata"]["attachments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[actix_web::test]
    async fn test_tqms_sync_protects_confirmed_profile_and_vehicle_number() {
        let mut state = MockDbState::default();
        let confirmed_v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 910,
                "VehicleNumber": "BA-03-KHA-9100",
                "VehicleType": "Tipper",
                "sanghBranch": "Branch A",
                "Owners": [{ "Name": "Locked Owner", "Phone": "9800000910", "Type": "Main Owner" }],
                "metadata": { "tags": ["swoyam"] }
            }),
            Some(91),
            None,
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(91),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(confirmed_v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let (s_data, _db) = setup_mock(state).await;

        let tqms_changed = json!({
            "VehicleId": 910,
            "VehicleNumber": "BA-03-KHA-9999",
            "VehicleType": "Container",
            "Owners": [{ "Name": "Live TQMS Owner", "Phone": "9811111910", "Type": "Main Owner" }]
        });
        let _ = crate::tqms_integration::ensure_tqms_vehicles_in_cache_and_db(
            &s_data,
            &[tqms_changed],
        )
        .await;

        let cache = s_data.cache.read().await;
        let saved = cache.read(ResourceName::VehicleResource, 91).unwrap();
        let inner = saved.inner_content.as_ref().unwrap();
        assert_eq!(inner["VehicleNumber"], "BA-03-KHA-9100");
        assert_eq!(inner["confirmedProfile"]["VehicleNumber"], "BA-03-KHA-9100");
        assert_eq!(inner["tqmsSnapshot"]["VehicleNumber"], "BA-03-KHA-9999");
        assert_eq!(inner["operationalMetadata"]["managementTag"], "swoyam");
        assert_eq!(inner["metadata"]["tags"], json!(["swoyam"]));
    }

    #[actix_web::test]
    async fn test_create_bill_hardening_bills_by_uid_and_bootstrap_capabilities() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghCode": "NSA",
                    "sanghBranch": "Branch A",
                    "requireReconciliationBeforeBilling": true
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "code": "BR1",
                    "name": "Branch A",
                    "status": "ACTIVE",
                    "billingEntityIds": ["1"],
                    "sanghBranch": "Branch A"
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let mut bl_v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 1200,
                "VehicleNumber": "GA-01-BA-1200",
                "sanghBranch": "Branch A"
            }),
            Some(12),
            None,
        );
        let bl_op =
            json!({ "isBlacklisted": true, "blacklistedReason": "Blocked", "tags": ["blacklisted"] });
        sync_operational_metadata_mirrors(&mut bl_v, &bl_op);
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(12),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(bl_v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let diff_v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 1300,
                "VehicleNumber": "GA-01-BA-1300",
                "VehicleType": "Bus",
                "sanghBranch": "Branch A"
            }),
            Some(13),
            Some(&json!({
                "VehicleId": 1300,
                "VehicleNumber": "GA-01-BA-1399",
                "VehicleType": "Bus"
            })),
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(13),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(diff_v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );

        let (s_data, _db) = setup_mock(state).await;
        let admin = make_claims(Roles::Admin, Some("Admin"), "Branch A", 1);

        // 1. bootstrap capability flag check
        let r_boot = crate::views::bootstrap_handler(
            req_with_claims(
                web_test::TestRequest::get().uri("/api/v1/bootstrap"),
                admin.clone(),
            ),
            web::Query(Default::default()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_boot.status(), StatusCode::OK);
        let b_boot: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_boot.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(b_boot["capabilities"]["vehicleReconciliationV2"], true);

        // 2. Blacklisted vehicle blocked on create_bill -> 409 VEHICLE_BLACKLISTED
        let bill_bl = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "billingDate": "2026-10-28",
                "total": 1000.0,
                "paymentMethod": "CASH",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "1200", "vehicleNumber": "GA-01-BA-1200" },
                "items": [{ "title": "Fee", "amount": 1000.0 }]
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        };
        let r_bl_bill = crate::billing_actions::create_bill(
            web::Json(bill_bl),
            req_with_claims(web_test::TestRequest::post(), admin.clone()),
            s_data.clone(),
        )
        .await;
        let bl_status = r_bl_bill.status();
        let bl_bytes = actix_web::body::to_bytes(r_bl_bill.into_body()).await.unwrap();
        let b_bl: Value = serde_json::from_slice(&bl_bytes).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bl_bytes) }));
        assert_eq!(bl_status, StatusCode::CONFLICT, "unexpected blacklisted bill response: {b_bl}");
        assert_eq!(b_bl["error"]["code"], "VEHICLE_BLACKLISTED");

        // 3. Stale expectedVehicleResourceVersion -> 409 VERSION_CONFLICT
        let bill_ver = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "billingDate": "2026-10-28",
                "total": 1000.0,
                "paymentMethod": "CASH",
                "sanghBranch": "Branch A",
                "expectedVehicleResourceVersion": 99,
                "vehicle": { "id": "1300", "vehicleNumber": "GA-01-BA-1300" },
                "items": [{ "title": "Fee", "amount": 1000.0 }]
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        };
        let r_ver_bill = crate::billing_actions::create_bill(
            web::Json(bill_ver),
            req_with_claims(web_test::TestRequest::post(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_ver_bill.status(), StatusCode::CONFLICT);

        // 4. Unresolved diff under requireReconciliationBeforeBilling -> 428 PRECONDITION_REQUIRED
        let bill_diff = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "billingDate": "2026-10-28",
                "total": 1000.0,
                "paymentMethod": "CASH",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "1300", "vehicleNumber": "GA-01-BA-1300" },
                "items": [{ "title": "Fee", "amount": 1000.0 }]
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        };
        let r_428 = crate::billing_actions::create_bill(
            web::Json(bill_diff),
            req_with_claims(web_test::TestRequest::post(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_428.status(), StatusCode::PRECONDITION_REQUIRED);

        // 5. Unconfirmed cached vehicle (#14) creates bill, atomically initializes confirmedProfile + vehicleUid & stamps bill,
        //    and GET /api/v1/bills/by-vehicle?vehicleUid=... returns it!
        {
            let unconfirmed_v = DatabaseResource {
                id: Some(14),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 1400,
                    "VehicleNumber": "GA-01-BA-1400",
                    "sanghBranch": "Branch A",
                    "Owners": [{ "Name": "New Owner", "Phone": "9800001400", "SanghBranch": "Branch A" }]
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            };
            s_data
                .db
                .create_resource(ResourceName::VehicleResource, &unconfirmed_v)
                .await
                .unwrap();
            s_data
                .cache
                .write()
                .await
                .write(ResourceName::VehicleResource, 14, unconfirmed_v);
        }
        let bill_new = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(json!({
                "billingDate": "2026-10-28",
                "total": 1500.0,
                "paymentMethod": "CASH",
                "sanghBranch": "Branch A",
                "vehicle": { "id": "1400", "vehicleNumber": "GA-01-BA-1400", "ownerName": "New Owner" },
                "items": [{ "title": "Annual", "amount": 1500.0 }]
            })),
            external_content: None,
            sangh_branch: Some("Branch A".to_string()),
        };
        let r_created = crate::billing_actions::create_bill(
            web::Json(bill_new),
            req_with_claims(web_test::TestRequest::post(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_created.status(), StatusCode::CREATED);
        let b_created: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_created.into_body()).await.unwrap(),
        )
        .unwrap();
        let created_uid = b_created["inner_content"]["vehicleUid"]
            .as_str()
            .expect("vehicleUid stamped on bill")
            .to_string();
        assert!(!created_uid.is_empty());

        let r_by_uid = crate::views::bills_by_vehicle_handler(
            req_with_claims(
                web_test::TestRequest::get().uri("/api/v1/bills/by-vehicle"),
                admin,
            ),
            web::Query(crate::views::BillsByVehicleQuery {
                vehicle_uid: Some(created_uid.clone()),
                ..Default::default()
            }),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_by_uid.status(), StatusCode::OK);
        let b_uid: Value = serde_json::from_slice(
            &actix_web::body::to_bytes(r_by_uid.into_body()).await.unwrap(),
        )
        .unwrap();
        assert_eq!(b_uid["total"], 1);
        assert_eq!(b_uid["items"][0]["vehicleUid"], created_uid);
    }

    #[actix_web::test]
    async fn test_generic_update_http_flat_and_versioned_preserves_uid() {
        let mut state = MockDbState::default();
        let v = initialize_confirmed_vehicle_inner(
            &json!({
                "VehicleId": 810,
                "VehicleNumber": "BA-04-KHA-8100",
                "VehicleType": "Tipper",
                "sanghBranch": "Branch A",
                "Owners": [{ "Name": "Suman Oli", "Phone": "9800000810", "Type": "Main Owner" }]
            }),
            Some(81),
            None,
        );
        let orig_uid = v["vehicleUid"].as_str().unwrap().to_string();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(81),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(v),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        let (s_data, _db) = setup_mock(state).await;
        let admin = make_claims(Roles::Admin, Some("Admin"), "Branch A", 1);

        let r_409 = crate::actions::update_http(
            web::Path::from((ResourceName::VehicleResource, 81)),
            web::Json(json!({
                "VehicleId": 810,
                "VehicleNumber": "BA-04-KHA-8100",
                "VehicleType": "Bus",
                "sanghBranch": "Branch A",
                "expectedVersion": 99
            })),
            req_with_claims(web_test::TestRequest::put(), admin.clone()),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_409.status(), StatusCode::CONFLICT);

        let r_ok = crate::actions::update_http(
            web::Path::from((ResourceName::VehicleResource, 81)),
            web::Json(json!({
                "VehicleId": 810,
                "VehicleNumber": "BA-04-KHA-8100",
                "VehicleType": "Bus",
                "sanghBranch": "Branch A",
                "vehicleUid": "sha256:spoofed"
            })),
            req_with_claims(
                web_test::TestRequest::put().insert_header(("If-Match", "\"1\"")),
                admin,
            ),
            s_data.clone(),
        )
        .await;
        assert_eq!(r_ok.status(), StatusCode::OK);
        let cache = s_data.cache.read().await;
        let updated = cache.read(ResourceName::VehicleResource, 81).unwrap();
        let inner = updated.inner_content.as_ref().unwrap();
        assert_eq!(inner["version"], 2);
        assert_eq!(inner["vehicleUid"], orig_uid);
        assert!(inner["confirmedProfile"].is_object());
    }

    #[actix_web::test]
    async fn test_backfill_and_dedup_migration_idempotent() {
        let mut state = MockDbState::default();
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 999,
                    "VehicleNumber": "BA-01-PA-9991",
                    "sanghBranch": "Branch A",
                    "metadata": { "tags": ["swoyam"] }
                })),
                external_content: Some(json!({ "createdTime": "2026-01-01T00:00:00Z" })),
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": 999,
                    "VehicleNumber": "BA-01-PA-9991",
                    "sanghBranch": "Branch A",
                    "metadata": { "smsPhone": "9812345678" }
                })),
                external_content: Some(json!({ "createdTime": "2026-02-01T00:00:00Z" })),
                sangh_branch: Some("Branch A".to_string()),
            },
        );
        state.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(100),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "vehicle": { "id": "999", "vehicleNumber": "BA-01-PA-9991" },
                    "billingDate": "2026-10-01",
                    "total": 1000.0,
                    "sanghBranch": "Branch A"
                })),
                external_content: None,
                sangh_branch: Some("Branch A".to_string()),
            },
        );

        let (s_data, _db) = create_mock_server_data_with_state(state).await;

        let stats1 = run_vehicle_reconciliation_backfill_and_dedup(&s_data.db).await;
        assert_eq!(stats1.merged_duplicates, 1);
        assert_eq!(stats1.backfilled, 1);
        assert_eq!(stats1.failed, 0);

        let all_after = s_data
            .db
            .read_all_resource(ResourceName::VehicleResource)
            .await
            .unwrap();
        let loser = all_after.iter().find(|r| r.id == Some(10)).unwrap();
        assert_eq!(loser.inner_content.as_ref().unwrap()["status"], "MERGED");
        assert_eq!(loser.inner_content.as_ref().unwrap()["mergedIntoId"], 11);

        let winner = all_after.iter().find(|r| r.id == Some(11)).unwrap();
        let w_inner = winner.inner_content.as_ref().unwrap();
        assert!(!w_inner["vehicleUid"].as_str().unwrap().is_empty());
        assert!(w_inner["confirmedProfile"].is_object());
        assert_eq!(w_inner["operationalMetadata"]["managementTag"], "swoyam");
        assert_eq!(w_inner["metadata"]["tags"], json!(["swoyam"]));
        assert_eq!(w_inner["operationalMetadata"]["smsPhone"], "9812345678");

        let stats2 = run_vehicle_reconciliation_backfill_and_dedup(&s_data.db).await;
        assert_eq!(stats2.merged_duplicates, 0);
        assert_eq!(stats2.backfilled, 0);
        assert_eq!(stats2.failed, 0);
    }

    #[test]
    fn test_blacklist_blocks_recreated_vehicle_with_original_plate_after_edit_and_delete() {
        let mut cache = crate::cache::Cache::new();
        let tenant = narayani_core::TenantContext::tenant("qa-e2e-sandbox");

        // History of blacklisted Vehicle A: started at KA-9-BL-0001 -> edited to KA-9-BL-0002 -> deleted (currentTags still has blacklisted)
        let mut chain_a = crate::vehicle_history::VehicleHistoryChain::new("VHIST-BL-A".to_string());
        let s1 = json!({
            "VehicleId": "BL-A",
            "VehicleNumber": "KA-9-BL-0001",
            "operationalMetadata": { "isBlacklisted": true, "blacklistedReason": "Fraud" },
            "metadata": { "isBlacklisted": true, "tags": ["blacklisted"] }
        });
        let s2 = json!({
            "VehicleId": "BL-A",
            "VehicleNumber": "KA-9-BL-0002",
            "operationalMetadata": { "isBlacklisted": true, "blacklistedReason": "Fraud" },
            "metadata": { "isBlacklisted": true, "tags": ["blacklisted"] }
        });
        chain_a.prepend_node(
            crate::vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(50),
            Some(&s1),
            Some(&s2),
            None,
            None,
        );
        chain_a.prepend_node(
            crate::vehicle_history::VehicleChangeType::Delete,
            Some(50),
            Some(&s2),
            None,
            None,
            Some("Deleted while blacklisted".to_string()),
        );
        let mut h_inner = chain_a.to_json_value();
        h_inner["currentTags"] = json!(["blacklisted"]);
        cache.write(
            ResourceName::VehicleHistoryResource,
            500,
            DatabaseResource {
                id: Some(500),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(h_inner),
                external_content: None,
                sangh_branch: Some("qa-e2e-sandbox".to_string()),
            },
        );

        // Recreated clean Vehicle B with brand-new VehicleId reusing original plate KA-9-BL-0001
        cache.write(
            ResourceName::VehicleResource,
            51,
            DatabaseResource {
                id: Some(51),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "BL-B",
                    "VehicleNumber": "KA-9-BL-0001",
                    "sanghBranch": "qa-e2e-sandbox"
                })),
                external_content: None,
                sangh_branch: Some("qa-e2e-sandbox".to_string()),
            },
        );

        let bill_inner = json!({
            "vehicle": { "id": "BL-B", "vehicleNumber": "KA-9-BL-0001" },
            "total": 500,
            "items": [{ "title": "Fee", "amount": 500 }],
            "sanghBranch": "qa-e2e-sandbox"
        });
        let gate = check_vehicle_gate_for_bill(&cache, &tenant, &bill_inner);
        assert!(
            matches!(gate, Err(CreateBillVehicleGateError::Blacklisted { .. })),
            "Expected Blacklisted gate error for recreated vehicle reusing blacklisted plate, got {gate:?}"
        );
    }
}
