use chrono::{DateTime, Utc};
use narayani_core::{
    ascii_digits_cow, extract_string_or_int, normalize_vehicle_number,
    normalize_vehicle_number_cow, DatabaseResource, ResourceName,
};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

pub const VEHICLE_HISTORY_SCHEMA_VERSION: u32 = 1;

static VEHICLE_UID_COUNTER: OnceLock<AtomicU64> = OnceLock::new();

fn vehicle_uid_counter() -> &'static AtomicU64 {
    VEHICLE_UID_COUNTER.get_or_init(|| {
        let initial = u64::try_from(Utc::now().timestamp_micros())
            .unwrap_or(1000)
            .max(1000);
        AtomicU64::new(initial)
    })
}

pub fn generate_vehicle_uid() -> String {
    let seq = vehicle_uid_counter().fetch_add(1, Ordering::Relaxed);
    format!("VHIST-{}", seq)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VehicleChangeType {
    Create,
    Update,
    Delete,
    IdentityChange,
    VehicleNumberChange,
    Sync,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VehicleNumberChangeKind {
    CanonicalFormatAlias,
    ZoneToProvinceTransition,
    PlateNumberChanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleNumberOnlyChange {
    pub kind: VehicleNumberChangeKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_canonical: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_canonical: Option<String>,
}

pub fn is_vehicle_number_field(field: &str) -> bool {
    matches!(
        field,
        "VehicleNumber" | "vehicleNumber" | "NormalizedVehicleNumber" | "normalizedVehicleNumber"
    )
}

pub fn is_vehicle_number_search_field(field_name: &str) -> bool {
    let trimmed = field_name.trim();
    trimmed.eq_ignore_ascii_case("VehicleNumber")
        || trimmed.eq_ignore_ascii_case("NormalizedVehicleNumber")
}

fn extract_raw_vehicle_number(inner: &Value) -> Option<String> {
    inner
        .get("VehicleNumber")
        .or_else(|| inner.get("vehicleNumber"))
        .or_else(|| inner.get("NormalizedVehicleNumber"))
        .or_else(|| inner.get("normalizedVehicleNumber"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// Detects when a change between `before` and `after` modified ONLY vehicle number field(s)
/// while leaving all other fields untouched. Does not mutate any vehicle data.
pub fn detect_vehicle_number_only_change(
    before: Option<&Value>,
    after: Option<&Value>,
) -> Option<VehicleNumberOnlyChange> {
    let diffs = compute_field_diffs(before, after);
    if diffs.is_empty() || diffs.iter().any(|d| !is_vehicle_number_field(&d.field)) {
        return None;
    }

    let previous_number = before.and_then(extract_raw_vehicle_number);
    let new_number = after.and_then(extract_raw_vehicle_number);

    let prev_parsed = previous_number
        .as_deref()
        .and_then(narayani_plate::parse_vehicle_number);
    let new_parsed = new_number
        .as_deref()
        .and_then(narayani_plate::parse_vehicle_number);

    let previous_canonical = prev_parsed.as_ref().map(|v| v.to_string());
    let new_canonical = new_parsed.as_ref().map(|v| v.to_string());

    let kind = match (prev_parsed.as_ref(), new_parsed.as_ref()) {
        (Some(p), Some(n)) if p == n => VehicleNumberChangeKind::CanonicalFormatAlias,
        (Some(p), Some(n))
            if narayani_plate::is_zone_to_province_transition_parsed(p, n) =>
        {
            VehicleNumberChangeKind::ZoneToProvinceTransition
        }
        _ => VehicleNumberChangeKind::PlateNumberChanged,
    };

    Some(VehicleNumberOnlyChange {
        kind,
        previous_number,
        new_number,
        previous_canonical,
        new_canonical,
    })
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleFieldDiff {
    pub field: String,
    pub before: Value,
    pub after: Value,
}

/// Single node in the per-vehicle JSON linked list (`head -> next -> ... -> null`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleHistoryNode {
    pub node_id: String,
    pub sequence: u64,
    pub change_type: VehicleChangeType,
    pub timestamp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vehicle_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vehicle_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub normalized_vehicle_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_vehicle_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number_change_kind: Option<VehicleNumberChangeKind>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_fields: Vec<VehicleFieldDiff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Linked-list pointer to the immediately preceding state (`null` at the initial/tail node).
    pub next: Option<Box<VehicleHistoryNode>>,
}

/// Linked-list container stored inside `VehicleHistoryResource.inner_content` (`serde_json::Value`).
/// Unique to a single physical vehicle (`vehicleUid`) even if both `VehicleId` and `VehicleNumber` change.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleHistoryChain {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub vehicle_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_db_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_vehicle_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_vehicle_number: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub current_tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub known_tags: Vec<String>,
    #[serde(default)]
    pub known_db_ids: Vec<i32>,
    #[serde(default)]
    pub known_vehicle_ids: Vec<String>,
    #[serde(default)]
    pub known_vehicle_numbers: Vec<String>,
    #[serde(default)]
    pub known_canonical_vehicle_numbers: Vec<String>,
    #[serde(default)]
    pub node_count: usize,
    pub head: Option<Box<VehicleHistoryNode>>,
}

fn default_schema_version() -> u32 {
    VEHICLE_HISTORY_SCHEMA_VERSION
}

fn push_unique_i32(list: &mut Vec<i32>, value: i32) {
    if !list.contains(&value) {
        list.push(value);
    }
}

fn push_unique_str(list: &mut Vec<String>, value: &str) {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return;
    }
    if !list.iter().any(|existing| existing.eq_ignore_ascii_case(trimmed)) {
        list.push(trimmed.to_string());
    }
}

pub fn extract_vehicle_tags(inner: &Value) -> Vec<String> {
    let mut tags = Vec::new();
    for arr in [
        inner
            .get("metadata")
            .and_then(|m| m.get("tags"))
            .and_then(Value::as_array),
        inner.get("tags").and_then(Value::as_array),
        inner
            .pointer("/operationalMetadata/managementTags")
            .and_then(Value::as_array),
        inner
            .pointer("/operationalMetadata/customTags")
            .and_then(Value::as_array),
    ]
    .into_iter()
    .flatten()
    {
        for tag in arr.iter().filter_map(Value::as_str) {
            push_unique_str(&mut tags, tag);
        }
    }
    if let Some(mgmt) = inner
        .pointer("/operationalMetadata/managementTag")
        .and_then(Value::as_str)
    {
        push_unique_str(&mut tags, mgmt);
    }
    tags
}

fn has_explicit_tags_field(inner: &Value) -> bool {
    inner
        .get("metadata")
        .and_then(|m| m.get("tags"))
        .is_some_and(Value::is_array)
        || inner.get("tags").is_some_and(Value::is_array)
}

fn ensure_snapshot_preserves_tags(snapshot: &mut Value, tags: &[String]) {
    if tags.is_empty() || has_explicit_tags_field(snapshot) {
        return;
    }
    let Some(obj) = snapshot.as_object_mut() else {
        return;
    };
    let meta_entry = obj
        .entry("metadata".to_string())
        .or_insert_with(|| json!({}));
    if !meta_entry.is_object() {
        *meta_entry = json!({});
    }
    if let Some(meta_obj) = meta_entry.as_object_mut() {
        meta_obj.insert("tags".to_string(), json!(tags));
    }
}

pub fn extract_vehicle_identifiers(
    inner: &Value,
) -> (Option<String>, Option<String>, Option<String>) {
    let vehicle_id = extract_string_or_int(inner.get("VehicleId"))
        .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        .or_else(|| extract_string_or_int(inner.get("id")));

    let vehicle_number = inner
        .get("VehicleNumber")
        .or_else(|| inner.get("vehicleNumber"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let normalized_vehicle_number = vehicle_number
        .as_deref()
        .and_then(normalize_vehicle_number)
        .or_else(|| {
            inner
                .get("NormalizedVehicleNumber")
                .or_else(|| inner.get("normalizedVehicleNumber"))
                .and_then(Value::as_str)
                .and_then(normalize_vehicle_number)
        });

    (vehicle_id, vehicle_number, normalized_vehicle_number)
}

pub fn compute_field_diffs(before: Option<&Value>, after: Option<&Value>) -> Vec<VehicleFieldDiff> {
    let (Some(Value::Object(b_map)), Some(Value::Object(a_map))) = (before, after) else {
        return Vec::new();
    };

    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for k in b_map.keys() {
        keys.insert(k.as_str());
    }
    for k in a_map.keys() {
        keys.insert(k.as_str());
    }

    let mut diffs = Vec::new();
    for key in keys {
        let b_val = b_map.get(key);
        let a_val = a_map.get(key);
        if b_val != a_val {
            diffs.push(VehicleFieldDiff {
                field: key.to_string(),
                before: b_val.cloned().unwrap_or(Value::Null),
                after: a_val.cloned().unwrap_or(Value::Null),
            });
        }
    }
    diffs
}

impl VehicleHistoryChain {
    pub fn new(vehicle_uid: String) -> Self {
        Self {
            schema_version: VEHICLE_HISTORY_SCHEMA_VERSION,
            vehicle_uid,
            current_db_id: None,
            current_vehicle_id: None,
            current_vehicle_number: None,
            current_tags: Vec::new(),
            known_tags: Vec::new(),
            known_db_ids: Vec::new(),
            known_vehicle_ids: Vec::new(),
            known_vehicle_numbers: Vec::new(),
            known_canonical_vehicle_numbers: Vec::new(),
            node_count: 0,
            head: None,
        }
    }

    pub fn to_json_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| json!({}))
    }

    pub fn from_json_value(value: &Value) -> Result<Self, String> {
        Self::deserialize(value)
            .map_err(|e| format!("Invalid VehicleHistoryResource inner_content: {}", e))
    }

    pub fn traverse_nodes(&self) -> Vec<&VehicleHistoryNode> {
        let mut nodes = Vec::with_capacity(self.node_count);
        let mut cursor = self.head.as_deref();
        while let Some(node) = cursor {
            nodes.push(node);
            cursor = node.next.as_deref();
        }
        nodes
    }

    pub fn register_identifiers(
        &mut self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        norm_vehicle_number: Option<&str>,
    ) {
        if let Some(id) = db_id {
            push_unique_i32(&mut self.known_db_ids, id);
        }
        if let Some(vid) = vehicle_id {
            push_unique_str(&mut self.known_vehicle_ids, vid);
        }
        if let Some(num) = norm_vehicle_number {
            push_unique_str(&mut self.known_vehicle_numbers, num);
        }
    }

    pub fn register_canonical_vehicle_number(&mut self, raw_number: Option<&str>) {
        if let Some(canon) = raw_number.and_then(narayani_plate::canonical_vehicle_number) {
            push_unique_str(&mut self.known_canonical_vehicle_numbers, &canon);
        }
    }

    pub fn prepend_node(
        &mut self,
        change_type: VehicleChangeType,
        db_id: Option<i32>,
        before_snapshot: Option<&Value>,
        after_snapshot: Option<&Value>,
        changed_by: Option<String>,
        reason: Option<String>,
    ) {
        if let Some(before) = before_snapshot {
            let (b_vid, b_num, b_norm) = extract_vehicle_identifiers(before);
            self.register_identifiers(db_id, b_vid.as_deref(), b_norm.as_deref());
            self.register_canonical_vehicle_number(b_num.as_deref());
        }

        if let Some(after) = after_snapshot {
            let (_, a_num, _) = extract_vehicle_identifiers(after);
            self.register_canonical_vehicle_number(a_num.as_deref());
        }

        let before_tags = before_snapshot
            .map(extract_vehicle_tags)
            .unwrap_or_default();
        for tag in &before_tags {
            push_unique_str(&mut self.known_tags, tag);
        }

        let effective_tags = match after_snapshot {
            Some(after) if has_explicit_tags_field(after) => extract_vehicle_tags(after),
            _ if !before_tags.is_empty() => before_tags.clone(),
            _ if !self.current_tags.is_empty() => self.current_tags.clone(),
            _ => Vec::new(),
        };
        for tag in &effective_tags {
            push_unique_str(&mut self.known_tags, tag);
        }

        let effective_snapshot = after_snapshot.or(before_snapshot);
        let mut node_snapshot = effective_snapshot.cloned();
        if let Some(ref mut snap) = node_snapshot {
            ensure_snapshot_preserves_tags(snap, &effective_tags);
        }
        let (v_id, v_num, norm_num) = effective_snapshot
            .map(extract_vehicle_identifiers)
            .unwrap_or((None, None, None));
        self.register_identifiers(db_id, v_id.as_deref(), norm_num.as_deref());
        let canonical_num = v_num
            .as_deref()
            .and_then(narayani_plate::canonical_vehicle_number);
        if let Some(ref c) = canonical_num {
            push_unique_str(&mut self.known_canonical_vehicle_numbers, c);
        }

        let number_change_kind = if change_type == VehicleChangeType::VehicleNumberChange {
            detect_vehicle_number_only_change(before_snapshot, after_snapshot).map(|d| d.kind)
        } else {
            None
        };

        let changed_fields = compute_field_diffs(before_snapshot, after_snapshot);
        let sequence = (self.node_count as u64) + 1;
        let node = VehicleHistoryNode {
            node_id: format!("VNODE-{}", sequence),
            sequence,
            change_type: change_type.clone(),
            timestamp: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            db_id,
            vehicle_id: v_id.clone(),
            vehicle_number: v_num.clone(),
            normalized_vehicle_number: norm_num,
            canonical_vehicle_number: canonical_num,
            number_change_kind,
            tags: effective_tags.clone(),
            changed_fields,
            snapshot: node_snapshot,
            changed_by,
            reason,
            next: self.head.take(),
        };

        self.head = Some(Box::new(node));
        self.node_count += 1;

        if change_type != VehicleChangeType::Delete {
            if let Some(id) = db_id {
                self.current_db_id = Some(id);
            }
            if let Some(vid) = v_id {
                self.current_vehicle_id = Some(vid);
            }
            if let Some(num) = v_num {
                self.current_vehicle_number = Some(num);
            }
            self.current_tags = effective_tags;
        }
    }

    pub fn has_vehicle_number_only_change(&self) -> bool {
        self.traverse_nodes().into_iter().any(|n| {
            n.change_type == VehicleChangeType::VehicleNumberChange
                || n.number_change_kind.is_some()
        })
    }

    pub fn matches_vehicle_number_raw(&self, raw_number: &str) -> bool {
        let trimmed = raw_number.trim();
        if trimmed.is_empty() {
            return false;
        }
        let norm = normalize_vehicle_number(trimmed);
        if self.matches_identifier(None, None, norm.as_deref(), None) {
            return true;
        }

        let Some(query_canon) = narayani_plate::canonical_vehicle_number(trimmed) else {
            return false;
        };

        if self
            .known_canonical_vehicle_numbers
            .iter()
            .any(|k| k.eq_ignore_ascii_case(&query_canon))
        {
            return true;
        }

        if self
            .current_vehicle_number
            .as_deref()
            .and_then(narayani_plate::canonical_vehicle_number)
            .is_some_and(|c| c.eq_ignore_ascii_case(&query_canon))
        {
            return true;
        }

        let mut cursor = self.head.as_deref();
        while let Some(node) = cursor {
            if node
                .canonical_vehicle_number
                .as_deref()
                .is_some_and(|c| c.eq_ignore_ascii_case(&query_canon))
                || node
                    .vehicle_number
                    .as_deref()
                    .and_then(narayani_plate::canonical_vehicle_number)
                    .is_some_and(|c| c.eq_ignore_ascii_case(&query_canon))
            {
                return true;
            }
            cursor = node.next.as_deref();
        }

        false
    }

    pub fn matches_identifier(
        &self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        norm_vehicle_number: Option<&str>,
        vehicle_uid: Option<&str>,
    ) -> bool {
        if let Some(uid) = vehicle_uid.map(str::trim).filter(|s| !s.is_empty()) {
            if self.vehicle_uid.eq_ignore_ascii_case(uid) {
                return true;
            }
        }

        if let Some(id) = db_id {
            if self.current_db_id == Some(id) || self.known_db_ids.contains(&id) {
                return true;
            }
        }

        if let Some(vid) = vehicle_id.map(str::trim).filter(|s| !s.is_empty()) {
            if self
                .current_vehicle_id
                .as_deref()
                .is_some_and(|c| c.eq_ignore_ascii_case(vid))
                || self
                    .known_vehicle_ids
                    .iter()
                    .any(|k| k.eq_ignore_ascii_case(vid))
            {
                return true;
            }
        }

        if let Some(norm) = norm_vehicle_number.map(str::trim).filter(|s| !s.is_empty()) {
            if self
                .current_vehicle_number
                .as_deref()
                .and_then(normalize_vehicle_number)
                .as_deref()
                .is_some_and(|c| c == norm)
                || self
                    .known_vehicle_numbers
                    .iter()
                    .any(|k| k.eq_ignore_ascii_case(norm))
            {
                return true;
            }
        }

        let mut cursor = self.head.as_deref();
        while let Some(node) = cursor {
            if let Some(id) = db_id {
                if node.db_id == Some(id) {
                    return true;
                }
            }
            if let Some(vid) = vehicle_id.map(str::trim).filter(|s| !s.is_empty()) {
                if node
                    .vehicle_id
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(vid))
                {
                    return true;
                }
            }
            if let Some(norm) = norm_vehicle_number.map(str::trim).filter(|s| !s.is_empty()) {
                if node
                    .normalized_vehicle_number
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(norm))
                    || node
                        .vehicle_number
                        .as_deref()
                        .and_then(normalize_vehicle_number)
                        .as_deref()
                        .is_some_and(|n| n == norm)
                {
                    return true;
                }
            }
            cursor = node.next.as_deref();
        }

        false
    }
}

fn push_plate_variants_and_canon(
    raw: &str,
    norm_numbers: &mut Vec<String>,
    raw_plates: &mut Vec<String>,
    canonical_keys: &mut Vec<String>,
) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    let already_raw = raw_plates.iter().any(|x| x == trimmed);
    if !already_raw {
        raw_plates.push(trimmed.to_string());
    }
    let ascii = ascii_digits_cow(trimmed);
    if let Some(norm) = normalize_vehicle_number_cow(ascii.as_ref()) {
        push_unique_str(norm_numbers, norm.as_ref());
    }
    let mut stack = [0u8; 32];
    if let Some(canon_norm) = narayani_plate::canonical_normalized_key_stack(ascii.as_ref(), &mut stack) {
        push_unique_str(norm_numbers, canon_norm);
        push_unique_str(canonical_keys, canon_norm);
    }
}

fn extract_identifiers_from_snapshot_full(
    snap: &Value,
    vehicle_ids: &mut Vec<String>,
    norm_numbers: &mut Vec<String>,
    raw_plates: &mut Vec<String>,
    canonical_keys: &mut Vec<String>,
) {
    for k in ["VehicleId", "vehicleId"] {
        if let Some(vid) = extract_string_or_int(snap.get(k)) {
            push_unique_str(vehicle_ids, &vid);
        }
    }
    for k in [
        "currentVehicleNumber",
        "CurrentVehicleNumber",
        "VehicleNumber",
        "vehicleNumber",
        "NormalizedVehicleNumber",
        "normalizedVehicleNumber",
    ] {
        if let Some(raw) = snap.get(k).and_then(Value::as_str) {
            push_plate_variants_and_canon(raw, norm_numbers, raw_plates, canonical_keys);
        }
    }
}

fn extract_identifiers_from_changed_fields_full(
    changed_fields: Option<&Value>,
    vehicle_ids: &mut Vec<String>,
    norm_numbers: &mut Vec<String>,
    raw_plates: &mut Vec<String>,
    canonical_keys: &mut Vec<String>,
) {
    let Some(arr) = changed_fields.and_then(Value::as_array) else {
        return;
    };
    for diff in arr {
        let Some(field) = diff.get("field").and_then(Value::as_str) else {
            continue;
        };
        if is_vehicle_number_field(field)
            || field.eq_ignore_ascii_case("currentVehicleNumber")
        {
            for side in ["before", "after"] {
                if let Some(raw) = diff.get(side).and_then(Value::as_str) {
                    push_plate_variants_and_canon(raw, norm_numbers, raw_plates, canonical_keys);
                }
            }
        } else if field.eq_ignore_ascii_case("VehicleId") {
            for side in ["before", "after"] {
                if let Some(vid) = extract_string_or_int(diff.get(side)) {
                    push_unique_str(vehicle_ids, &vid);
                }
            }
        }
    }
}

fn extract_all_identifiers_full_from_history(
    inner: &Value,
) -> (Vec<i32>, Vec<String>, Vec<String>, Vec<String>, Vec<String>) {
    let mut db_ids = Vec::new();
    let mut vehicle_ids = Vec::new();
    let mut norm_numbers = Vec::new();
    let mut raw_plates = Vec::new();
    let mut canonical_keys = Vec::new();

    if let Some(id) = inner
        .get("currentDbId")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
    {
        push_unique_i32(&mut db_ids, id);
    }
    if let Some(vid) = extract_string_or_int(inner.get("currentVehicleId")) {
        push_unique_str(&mut vehicle_ids, &vid);
    }
    for k in ["currentVehicleNumber", "CurrentVehicleNumber"] {
        if let Some(raw) = inner.get(k).and_then(Value::as_str) {
            push_plate_variants_and_canon(raw, &mut norm_numbers, &mut raw_plates, &mut canonical_keys);
        }
    }
    if let Some(arr) = inner.get("knownDbIds").and_then(Value::as_array) {
        for v in arr {
            if let Some(id) = v.as_i64().and_then(|n| i32::try_from(n).ok()) {
                push_unique_i32(&mut db_ids, id);
            }
        }
    }
    if let Some(arr) = inner.get("knownVehicleIds").and_then(Value::as_array) {
        for v in arr {
            if let Some(vid) = extract_string_or_int(Some(v)) {
                push_unique_str(&mut vehicle_ids, &vid);
            }
        }
    }
    for arr_key in ["knownVehicleNumbers", "knownCanonicalVehicleNumbers"] {
        if let Some(arr) = inner.get(arr_key).and_then(Value::as_array) {
            for v in arr {
                if let Some(raw) = v.as_str() {
                    push_plate_variants_and_canon(raw, &mut norm_numbers, &mut raw_plates, &mut canonical_keys);
                }
            }
        }
    }
    let mut cursor = inner.get("head");
    while let Some(Value::Object(node)) = cursor {
        if let Some(id) = node.get("dbId").and_then(Value::as_i64).and_then(|v| i32::try_from(v).ok()) {
            push_unique_i32(&mut db_ids, id);
        }
        if let Some(vid) = extract_string_or_int(node.get("vehicleId"))
            .or_else(|| extract_string_or_int(node.get("VehicleId")))
        {
            push_unique_str(&mut vehicle_ids, &vid);
        }
        for k in [
            "normalizedVehicleNumber",
            "canonicalVehicleNumber",
            "vehicleNumber",
            "VehicleNumber",
        ] {
            if let Some(raw) = node.get(k).and_then(Value::as_str) {
                push_plate_variants_and_canon(raw, &mut norm_numbers, &mut raw_plates, &mut canonical_keys);
            }
        }
        if let Some(snap) = node.get("snapshot") {
            extract_identifiers_from_snapshot_full(
                snap,
                &mut vehicle_ids,
                &mut norm_numbers,
                &mut raw_plates,
                &mut canonical_keys,
            );
        }
        extract_identifiers_from_changed_fields_full(
            node.get("changedFields"),
            &mut vehicle_ids,
            &mut norm_numbers,
            &mut raw_plates,
            &mut canonical_keys,
        );
        cursor = node.get("next");
    }

    (db_ids, vehicle_ids, norm_numbers, canonical_keys, raw_plates)
}

pub fn extract_all_identifiers_and_canon_from_history(
    inner: &Value,
) -> (Vec<i32>, Vec<String>, Vec<String>, Vec<String>) {
    let (db_ids, vehicle_ids, norm_numbers, canonical_keys, _) =
        extract_all_identifiers_full_from_history(inner);
    (db_ids, vehicle_ids, norm_numbers, canonical_keys)
}

#[inline]
fn normalize_partial_plate_query(raw: &str) -> String {
    narayani_core::normalize_vehicle_search(raw)
}

/// Minimum length (in Unicode characters after stripping punctuation/spaces) before substring
/// plate matching expands linked history clusters. Avoids exploding on 2-char Nepali zone/province
/// prefixes (`BA`, `NA`, `LU`, `01`, `02`) while matching trailing 3-4 digits and partial plates.
#[inline]
fn is_meaningful_partial_plate_query(partial_q: &str) -> bool {
    partial_q.chars().count() >= 3
}

fn build_search_plates(
    norms: &[String],
    canonical_keys: &[String],
    raw_plates: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    for p in norms
        .iter()
        .chain(canonical_keys.iter())
        .chain(raw_plates.iter())
    {
        let sp = normalize_partial_plate_query(p);
        if !sp.is_empty() && !out.contains(&sp) {
            out.push(sp);
        }
    }
    out
}

fn extract_history_vehicle_uid(inner: &Value) -> Option<String> {
    inner
        .get("vehicleUid")
        .or_else(|| inner.get("vehicle_uid"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn extract_obj_vehicle_uid(obj: &Value) -> Option<String> {
    obj.get("vehicleUid")
        .or_else(|| obj.get("vehicle_uid"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// Extracts all current and historical `(db_ids, vehicle_ids, normalized_vehicle_numbers)` from a
/// `VehicleHistoryResource` JSON `Value` by checking summary indexes and walking the linked list
/// (`head -> next -> ... -> null`). Current identifiers are placed first.
pub fn extract_all_identifiers_from_history(
    inner: &Value,
) -> (Vec<i32>, Vec<String>, Vec<String>) {
    let (db_ids, vehicle_ids, norm_numbers, _) = extract_all_identifiers_and_canon_from_history(inner);
    (db_ids, vehicle_ids, norm_numbers)
}

/// Zero-serialization equivalent of [`extract_all_identifiers_from_history`] operating directly on
/// a typed [`VehicleHistoryChain`].
pub fn extract_all_identifiers_from_chain(
    chain: &VehicleHistoryChain,
) -> (Vec<i32>, Vec<String>, Vec<String>) {
    let mut db_ids = Vec::new();
    let mut vehicle_ids = Vec::new();
    let mut norm_numbers = Vec::new();
    let mut raw_plates = Vec::new();
    let mut canonical_keys = Vec::new();

    if let Some(id) = chain.current_db_id {
        push_unique_i32(&mut db_ids, id);
    }
    if let Some(ref vid) = chain.current_vehicle_id {
        push_unique_str(&mut vehicle_ids, vid);
    }
    if let Some(ref raw) = chain.current_vehicle_number {
        push_plate_variants_and_canon(raw, &mut norm_numbers, &mut raw_plates, &mut canonical_keys);
    }
    for &id in &chain.known_db_ids {
        push_unique_i32(&mut db_ids, id);
    }
    for vid in &chain.known_vehicle_ids {
        push_unique_str(&mut vehicle_ids, vid);
    }
    for raw in &chain.known_vehicle_numbers {
        push_plate_variants_and_canon(raw, &mut norm_numbers, &mut raw_plates, &mut canonical_keys);
    }
    for raw in &chain.known_canonical_vehicle_numbers {
        push_plate_variants_and_canon(raw, &mut norm_numbers, &mut raw_plates, &mut canonical_keys);
    }

    let mut cursor = chain.head.as_deref();
    while let Some(node) = cursor {
        if let Some(id) = node.db_id {
            push_unique_i32(&mut db_ids, id);
        }
        if let Some(ref vid) = node.vehicle_id {
            push_unique_str(&mut vehicle_ids, vid);
        }
        for raw_opt in [
            node.normalized_vehicle_number.as_deref(),
            node.canonical_vehicle_number.as_deref(),
            node.vehicle_number.as_deref(),
        ] {
            if let Some(raw) = raw_opt {
                push_plate_variants_and_canon(
                    raw,
                    &mut norm_numbers,
                    &mut raw_plates,
                    &mut canonical_keys,
                );
            }
        }
        if let Some(ref snap) = node.snapshot {
            extract_identifiers_from_snapshot_full(
                snap,
                &mut vehicle_ids,
                &mut norm_numbers,
                &mut raw_plates,
                &mut canonical_keys,
            );
        }
        for diff in &node.changed_fields {
            if is_vehicle_number_field(&diff.field)
                || diff.field.eq_ignore_ascii_case("currentVehicleNumber")
            {
                for val in [&diff.before, &diff.after] {
                    if let Some(raw) = val.as_str() {
                        push_plate_variants_and_canon(
                            raw,
                            &mut norm_numbers,
                            &mut raw_plates,
                            &mut canonical_keys,
                        );
                    }
                }
            } else if diff.field.eq_ignore_ascii_case("VehicleId") {
                for val in [&diff.before, &diff.after] {
                    if let Some(vid) = extract_string_or_int(Some(val)) {
                        push_unique_str(&mut vehicle_ids, &vid);
                    }
                }
            }
        }
        cursor = node.next.as_deref();
    }

    (db_ids, vehicle_ids, norm_numbers)
}

/// Read-only expansion index built from `vehicle_number` canonical parsing and cached
/// `VehicleHistoryResource` chains to broaden vehicle search without altering stored vehicle data.
#[derive(Debug, Default)]
pub struct VehicleSearchExpansion {
    pub query_raw: String,
    pub query_norm: String,
    pub query_parsed: Option<narayani_plate::VehicleNumber>,
    pub query_canonical_norm: Option<String>,
    pub matched_db_ids: HashSet<i32>,
    pub matched_vehicle_ids: HashSet<String>,
    pub matched_vehicle_uids: HashSet<String>,
    pub matched_norm_numbers: HashSet<String>,
    pub matched_canonical_norms: HashSet<String>,
}

impl VehicleSearchExpansion {
    pub fn from_histories<'a, I>(histories: I, query: &str) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let trimmed_raw = query.trim();
        if trimmed_raw.is_empty() {
            return Self::default();
        }
        let normalized_query = ascii_digits_cow(trimmed_raw);
        let trimmed = normalized_query.as_ref().trim();
        if trimmed.is_empty() {
            return Self::default();
        }

        let query_norm = normalize_vehicle_number(trimmed).unwrap_or_default();
        let query_parsed = narayani_plate::parse_vehicle_number(trimmed);
        let query_canonical_norm = narayani_plate::canonical_normalized_key(trimmed);
        let parsed_db_id = trimmed.parse::<i32>().ok();
        let partial_q = normalize_partial_plate_query(trimmed);
        let allow_partial = is_meaningful_partial_plate_query(&partial_q);

        let mut matched_db_ids = HashSet::new();
        let mut matched_vehicle_ids = HashSet::new();
        let mut matched_vehicle_uids = HashSet::new();
        let mut matched_norm_numbers = HashSet::new();
        let mut matched_canonical_norms = HashSet::new();

        if !query_norm.is_empty() {
            matched_norm_numbers.insert(query_norm.clone());
        }
        if let Some(ref c) = query_canonical_norm {
            matched_canonical_norms.insert(c.clone());
        }

        for res in histories {
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            let uid_opt = extract_history_vehicle_uid(inner);
            let uid_hit = uid_opt
                .as_deref()
                .is_some_and(|u| u.eq_ignore_ascii_case(trimmed));
            let (db_ids, vids, norms, canonical_keys, raw_plates) =
                extract_all_identifiers_full_from_history(inner);
            let search_plates = build_search_plates(&norms, &canonical_keys, &raw_plates);

            let hit = uid_hit
                || parsed_db_id.is_some_and(|id| db_ids.contains(&id))
                || vids.iter().any(|v| v.eq_ignore_ascii_case(trimmed))
                || (!query_norm.is_empty()
                    && norms.iter().any(|n| n.eq_ignore_ascii_case(&query_norm)))
                || query_canonical_norm
                    .as_deref()
                    .is_some_and(|qc| canonical_keys.iter().any(|c| c.eq_ignore_ascii_case(qc)))
                || (allow_partial && search_plates.iter().any(|sp| sp.contains(&partial_q)));

            if !hit {
                continue;
            }

            if let Some(uid) = uid_opt {
                matched_vehicle_uids.insert(uid);
            }
            matched_db_ids.extend(db_ids);
            for vid in vids {
                matched_vehicle_ids.insert(vid);
            }
            for norm in norms {
                matched_norm_numbers.insert(norm);
            }
            for canon in canonical_keys {
                if let Some(n) = normalize_vehicle_number(&canon) {
                    matched_canonical_norms.insert(n);
                }
                matched_canonical_norms.insert(canon);
            }
        }

        Self {
            query_raw: trimmed.to_string(),
            query_norm,
            query_parsed,
            query_canonical_norm,
            matched_db_ids,
            matched_vehicle_ids,
            matched_vehicle_uids,
            matched_norm_numbers,
            matched_canonical_norms,
        }
    }

    pub fn matches_uid(&self, vehicle_uid: &str) -> bool {
        let trimmed = vehicle_uid.trim();
        !trimmed.is_empty()
            && self
                .matched_vehicle_uids
                .iter()
                .any(|u| u.eq_ignore_ascii_case(trimmed))
    }

    pub fn merge_from(&mut self, other: &VehicleSearchExpansion) {
        self.matched_db_ids.extend(other.matched_db_ids.iter().copied());
        for vid in &other.matched_vehicle_ids {
            self.matched_vehicle_ids.insert(vid.clone());
        }
        for uid in &other.matched_vehicle_uids {
            self.matched_vehicle_uids.insert(uid.clone());
        }
        for norm in &other.matched_norm_numbers {
            self.matched_norm_numbers.insert(norm.clone());
        }
        for canon in &other.matched_canonical_norms {
            self.matched_canonical_norms.insert(canon.clone());
        }
    }

    fn insert_alias_target(&mut self, t: &VehicleAliasTarget) {
        if let Some(did) = t.db_id {
            self.matched_db_ids.insert(did);
        }
        if !t.vehicle_id.trim().is_empty() {
            self.matched_vehicle_ids.insert(t.vehicle_id.trim().to_string());
        }
        for pvid in &t.previous_vehicle_ids {
            let trimmed = pvid.trim();
            if !trimmed.is_empty() {
                self.matched_vehicle_ids.insert(trimmed.to_string());
            }
        }
        let mut insert_plate = |raw: &str| {
            let ascii = ascii_digits_cow(raw.trim());
            if let Some(n) = normalize_vehicle_number(ascii.as_ref()) {
                self.matched_norm_numbers.insert(n);
            }
            if let Some(c) = narayani_plate::canonical_normalized_key(ascii.as_ref()) {
                self.matched_norm_numbers.insert(c.clone());
                self.matched_canonical_norms.insert(c);
            }
        };
        if !t.norm_vehicle_number.is_empty() {
            insert_plate(&t.norm_vehicle_number);
        }
        if !t.vehicle_number.is_empty() {
            insert_plate(&t.vehicle_number);
        }
        for pnum in &t.previous_vehicle_numbers {
            insert_plate(pnum);
        }
    }

    /// Expands this search set with any matching cluster in `alias_map` (exact ID/plate match
    /// against existing matches or query, plus meaningful partial plate substring match).
    /// NOTE: `VehicleAliasMap` is global across tenants — callers requiring tenant isolation
    /// should only merge tenant-filtered alias targets or rely on tenant-scoped `VehicleHistorySearchIndex`.
    pub fn expand_from_aliases(&mut self, alias_map: &VehicleAliasMap) {
        if self.query_raw.is_empty() {
            return;
        }
        let partial_q = normalize_partial_plate_query(&self.query_raw);
        let allow_partial = is_meaningful_partial_plate_query(&partial_q);
        let parsed_db_id = self.query_raw.parse::<i32>().ok();

        let all_targets = alias_map
            .by_db_id
            .values()
            .chain(alias_map.by_curr_vehicle_id.values())
            .chain(alias_map.by_prev_vehicle_id.values())
            .chain(alias_map.by_curr_plate_norm.values())
            .chain(alias_map.by_prev_plate_norm.values());

        let mut matched_targets: Vec<&Arc<VehicleAliasTarget>> = Vec::new();
        let mut matched_extra_plates: Vec<String> = Vec::new();
        let mut matched_extra_vids: Vec<String> = Vec::new();
        let key_matches_plate = |key: &str| {
            let norm_hit = normalize_vehicle_number(key).is_some_and(|n| {
                self.matched_norm_numbers.contains(&n) || self.matched_canonical_norms.contains(&n)
            });
            let canon_hit = narayani_plate::canonical_normalized_key(key).is_some_and(|c| {
                self.matched_canonical_norms.contains(&c) || self.matched_norm_numbers.contains(&c)
            });
            let partial_hit =
                allow_partial && normalize_partial_plate_query(key).contains(&partial_q);
            norm_hit || canon_hit || partial_hit
        };
        let key_matches_vid = |key: &str| {
            key.eq_ignore_ascii_case(&self.query_raw)
                || self
                    .matched_vehicle_ids
                    .iter()
                    .any(|m| m.eq_ignore_ascii_case(key))
        };
        for (k, t) in &alias_map.by_prev_plate_norm {
            if key_matches_plate(k.as_ref()) {
                matched_extra_plates.push(k.to_string());
                matched_targets.push(t);
            }
        }
        for (k, t) in &alias_map.by_curr_plate_norm {
            if key_matches_plate(k.as_ref()) {
                matched_extra_plates.push(k.to_string());
                matched_targets.push(t);
            }
        }
        for (k, t) in &alias_map.by_curr_canonical_norm {
            if key_matches_plate(k.as_ref()) {
                matched_extra_plates.push(k.to_string());
                matched_targets.push(t);
            }
        }
        for (k, t) in &alias_map.by_prev_vehicle_id {
            if key_matches_vid(k.as_ref()) {
                matched_extra_vids.push(k.to_string());
                matched_targets.push(t);
            }
        }
        for (k, t) in &alias_map.by_curr_vehicle_id {
            if key_matches_vid(k.as_ref()) {
                matched_extra_vids.push(k.to_string());
                matched_targets.push(t);
            }
        }

        for t in all_targets {
            let db_hit = t
                .db_id
                .is_some_and(|did| self.matched_db_ids.contains(&did) || parsed_db_id == Some(did));
            let vid_hit = (!t.vehicle_id.is_empty()
                && (t.vehicle_id.eq_ignore_ascii_case(&self.query_raw)
                    || self
                        .matched_vehicle_ids
                        .iter()
                        .any(|m| m.eq_ignore_ascii_case(&t.vehicle_id))))
                || t.previous_vehicle_ids.iter().any(|pv| {
                    pv.eq_ignore_ascii_case(&self.query_raw)
                        || self
                            .matched_vehicle_ids
                            .iter()
                            .any(|m| m.eq_ignore_ascii_case(pv))
                });
            let plate_matches_existing = |raw: &str| {
                let ascii = ascii_digits_cow(raw.trim());
                let norm_hit = normalize_vehicle_number(ascii.as_ref()).is_some_and(|n| {
                    self.matched_norm_numbers.contains(&n)
                        || self.matched_canonical_norms.contains(&n)
                });
                let canon_hit = narayani_plate::canonical_normalized_key(ascii.as_ref())
                    .is_some_and(|c| {
                        self.matched_canonical_norms.contains(&c)
                            || self.matched_norm_numbers.contains(&c)
                    });
                let partial_hit = allow_partial
                    && normalize_partial_plate_query(ascii.as_ref()).contains(&partial_q);
                norm_hit || canon_hit || partial_hit
            };
            let plate_hit = (!t.norm_vehicle_number.is_empty()
                && plate_matches_existing(&t.norm_vehicle_number))
                || (!t.vehicle_number.is_empty() && plate_matches_existing(&t.vehicle_number))
                || t.previous_vehicle_numbers
                    .iter()
                    .any(|p| plate_matches_existing(p));

            if db_hit || vid_hit || plate_hit {
                matched_targets.push(t);
            }
        }
        for p in matched_extra_plates {
            if let Some(n) = normalize_vehicle_number(&p) {
                self.matched_norm_numbers.insert(n);
            }
            if let Some(c) = narayani_plate::canonical_normalized_key(&p) {
                self.matched_canonical_norms.insert(c);
            }
        }
        for v in matched_extra_vids {
            self.matched_vehicle_ids.insert(v);
        }
        for t in matched_targets {
            self.insert_alias_target(t);
        }
    }

    pub fn matches_identifiers(
        &self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
    ) -> bool {
        if self.query_raw.is_empty() {
            return false;
        }

        if let Some(db_id) = db_id {
            if self.matched_db_ids.contains(&db_id) {
                return true;
            }
        }

        if let Some(vid_str) = vehicle_id.map(str::trim).filter(|s| !s.is_empty()) {
            if self
                .matched_vehicle_ids
                .iter()
                .any(|m| m.eq_ignore_ascii_case(vid_str))
            {
                return true;
            }
            if !self.matched_vehicle_ids.is_empty() {
                return false;
            }
        }

        if let Some(raw) = vehicle_number.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(q_vn) = self.query_parsed.as_ref() {
                if narayani_plate::parse_vehicle_number(raw).as_ref() == Some(q_vn) {
                    return true;
                }
            }
            if let Some(norm) = normalize_vehicle_number(raw) {
                if self.matched_norm_numbers.contains(&norm)
                    || self.matched_canonical_norms.contains(&norm)
                {
                    return true;
                }
            }
            if let Some(canon_norm) = narayani_plate::canonical_normalized_key(raw) {
                if self.matched_canonical_norms.contains(&canon_norm)
                    || self.matched_norm_numbers.contains(&canon_norm)
                {
                    return true;
                }
            }
        }

        false
    }

    pub fn matches_identifiers_with_uid(
        &self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
        vehicle_uid: Option<&str>,
    ) -> bool {
        if vehicle_uid.is_some_and(|uid| self.matches_uid(uid)) {
            return true;
        }
        self.matches_identifiers(db_id, vehicle_id, vehicle_number)
    }

    fn matches_plate_field(&self, raw: &str) -> bool {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return false;
        }
        if let Some(q_vn) = self.query_parsed.as_ref() {
            if narayani_plate::parse_vehicle_number(trimmed).as_ref() == Some(q_vn) {
                return true;
            }
        }
        if let Some(norm) = normalize_vehicle_number(trimmed) {
            if self.matched_norm_numbers.contains(&norm)
                || self.matched_canonical_norms.contains(&norm)
            {
                return true;
            }
        }
        if let Some(canon_norm) = narayani_plate::canonical_normalized_key(trimmed) {
            if self.matched_canonical_norms.contains(&canon_norm)
                || self.matched_norm_numbers.contains(&canon_norm)
            {
                return true;
            }
        }
        false
    }

    pub fn matches_vehicle_inner(&self, db_id: Option<i32>, inner: &Value) -> bool {
        if self.query_raw.is_empty() {
            return false;
        }

        if let Some(uid) = extract_obj_vehicle_uid(inner) {
            if self.matches_uid(&uid) {
                return true;
            }
        }

        let (vid, vnum, vnorm) = extract_vehicle_identifiers(inner);
        let raw_num = vnum
            .as_deref()
            .or_else(|| {
                inner
                    .get("NormalizedVehicleNumber")
                    .or_else(|| inner.get("normalizedVehicleNumber"))
                    .and_then(Value::as_str)
            });

        if self.matches_identifiers(db_id, vid.as_deref(), raw_num) {
            return true;
        }

        let extra_vid = extract_string_or_int(inner.get("tqmsVehicleId"));
        if let Some(ref ev) = extra_vid {
            if self.matches_identifiers(None, Some(ev), None) {
                return true;
            }
        }

        let has_conflicting_vid = !self.matched_vehicle_ids.is_empty()
            && vid
                .as_deref()
                .or(extra_vid.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|cand_vid| {
                    !self
                        .matched_vehicle_ids
                        .iter()
                        .any(|m| m.eq_ignore_ascii_case(cand_vid))
                });
        if has_conflicting_vid {
            return false;
        }

        for k in ["currentVehicleNumber", "CurrentVehicleNumber"] {
            if let Some(raw) = inner.get(k).and_then(Value::as_str) {
                if self.matches_plate_field(raw) {
                    return true;
                }
            }
        }

        if let Some(norm) = vnorm.as_deref() {
            if self.matched_norm_numbers.contains(norm)
                || self.matched_canonical_norms.contains(norm)
            {
                return true;
            }
        }

        false
    }

    /// Matches a `BillResource` JSON payload against this expansion WITHOUT ever treating the
    /// bill's DB `id` or top-level JSON `"id"` as a vehicle ID.
    pub fn matches_bill_inner(&self, inner: &Value) -> bool {
        if self.query_raw.is_empty() {
            return false;
        }

        if let Some(uid) = extract_obj_vehicle_uid(inner) {
            if self.matches_uid(&uid) {
                return true;
            }
        }
        for vid_key in ["VehicleId", "vehicleId", "tqmsVehicleId", "vehicleDbId"] {
            if let Some(vid) = extract_string_or_int(inner.get(vid_key)) {
                if self.matches_identifiers(None, Some(&vid), None) {
                    return true;
                }
            }
        }
        for plate_key in [
            "VehicleNumber",
            "vehicleNumber",
            "NormalizedVehicleNumber",
            "normalizedVehicleNumber",
            "currentVehicleNumber",
            "CurrentVehicleNumber",
        ] {
            if let Some(raw) = inner.get(plate_key).and_then(Value::as_str) {
                if self.matches_plate_field(raw) {
                    return true;
                }
            }
        }

        if let Some(veh_obj) = inner.get("vehicle") {
            if let Some(uid) = extract_obj_vehicle_uid(veh_obj) {
                if self.matches_uid(&uid) {
                    return true;
                }
            }
            for vid_key in ["id", "VehicleId", "vehicleId", "tqmsVehicleId", "dbId"] {
                if let Some(vid) = extract_string_or_int(veh_obj.get(vid_key)) {
                    if self.matches_identifiers(None, Some(&vid), None) {
                        return true;
                    }
                }
            }
            for plate_key in [
                "VehicleNumber",
                "vehicleNumber",
                "NormalizedVehicleNumber",
                "normalizedVehicleNumber",
                "currentVehicleNumber",
                "CurrentVehicleNumber",
            ] {
                if let Some(raw) = veh_obj.get(plate_key).and_then(Value::as_str) {
                    if self.matches_plate_field(raw) {
                        return true;
                    }
                }
            }
        }

        false
    }

    pub fn matches_vehicle_resource(&self, res: &DatabaseResource) -> bool {
        res.inner_content
            .as_ref()
            .is_some_and(|inner| self.matches_vehicle_inner(res.id, inner))
    }
}

#[derive(Debug, Clone)]
struct HistoryChainIdentity {
    hist_res_id: i32,
    vehicle_uid: Option<String>,
    vehicle_uid_lower: Option<String>,
    db_ids: Vec<i32>,
    vids: Vec<String>,
    vids_lower: Vec<String>,
    norms: Vec<String>,
    norms_lower: Vec<String>,
    canonical_keys: Vec<String>,
    canonical_keys_lower: Vec<String>,
    search_plates: Vec<String>,
    has_blacklisted_tag: bool,
}

impl HistoryChainIdentity {
    fn from_resource(res: &DatabaseResource) -> Option<Self> {
        let inner = res.inner_content.as_ref()?;
        let hist_res_id = res.id.unwrap_or(0);
        let vehicle_uid = extract_history_vehicle_uid(inner);
        let vehicle_uid_lower = vehicle_uid.as_deref().map(str::to_ascii_lowercase);
        let (db_ids, vids, norms, canonical_keys, raw_plates) =
            extract_all_identifiers_full_from_history(inner);
        let search_plates = build_search_plates(&norms, &canonical_keys, &raw_plates);
        let vids_lower = vids.iter().map(|v| v.to_ascii_lowercase()).collect();
        let norms_lower = norms.iter().map(|n| n.to_ascii_lowercase()).collect();
        let canonical_keys_lower = canonical_keys
            .iter()
            .map(|c| c.to_ascii_lowercase())
            .collect();
        let has_blacklisted_tag = inner
            .get("currentTags")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .any(|t| t.trim().eq_ignore_ascii_case("blacklisted"))
            });
        Some(Self {
            hist_res_id,
            vehicle_uid,
            vehicle_uid_lower,
            db_ids,
            vids,
            vids_lower,
            norms,
            norms_lower,
            canonical_keys,
            canonical_keys_lower,
            search_plates,
            has_blacklisted_tag,
        })
    }
}

/// Precomputed O(1) lookup index over `VehicleHistoryResource` chains that accelerates both
/// search expansion (`expand_query`) and billing/reconciliation alias expansion (`collect_identities`)
/// without traversing or parsing history JSON trees on every request.
#[derive(Debug, Clone, Default)]
pub struct VehicleHistorySearchIndex {
    entries: Vec<HistoryChainIdentity>,
    by_hist_id: FxHashMap<i32, usize>,
    by_uid_lower: FxHashMap<String, Vec<usize>>,
    by_db_id: FxHashMap<i32, Vec<usize>>,
    by_vid_lower: FxHashMap<String, Vec<usize>>,
    by_norm_lower: FxHashMap<String, Vec<usize>>,
    by_canon_lower: FxHashMap<String, Vec<usize>>,
}

impl VehicleHistorySearchIndex {
    #[inline]
    fn push_slot<K: Eq + std::hash::Hash>(map: &mut FxHashMap<K, Vec<usize>>, key: K, slot: usize) {
        let vec = map.entry(key).or_default();
        if !vec.contains(&slot) {
            vec.push(slot);
        }
    }

    fn index_slot(&mut self, slot: usize) {
        let e = &self.entries[slot];
        if e.hist_res_id > 0 {
            self.by_hist_id.insert(e.hist_res_id, slot);
        }
        if let Some(ref ul) = e.vehicle_uid_lower {
            Self::push_slot(&mut self.by_uid_lower, ul.clone(), slot);
        }
        for &did in &e.db_ids {
            Self::push_slot(&mut self.by_db_id, did, slot);
        }
        for vl in &e.vids_lower {
            if !vl.is_empty() {
                Self::push_slot(&mut self.by_vid_lower, vl.clone(), slot);
            }
        }
        for nl in &e.norms_lower {
            if !nl.is_empty() {
                Self::push_slot(&mut self.by_norm_lower, nl.clone(), slot);
            }
        }
        for cl in &e.canonical_keys_lower {
            if !cl.is_empty() {
                Self::push_slot(&mut self.by_canon_lower, cl.clone(), slot);
            }
        }
    }

    pub fn build<'a, I>(histories: I) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut idx = Self::default();
        for res in histories {
            idx.upsert_history_resource(res);
        }
        idx
    }

    pub fn upsert_history_resource(&mut self, res: &DatabaseResource) {
        let Some(entry) = HistoryChainIdentity::from_resource(res) else {
            return;
        };
        let slot = if entry.hist_res_id > 0 {
            if let Some(&existing_slot) = self.by_hist_id.get(&entry.hist_res_id) {
                self.entries[existing_slot] = entry;
                existing_slot
            } else {
                let s = self.entries.len();
                self.entries.push(entry);
                s
            }
        } else {
            let s = self.entries.len();
            self.entries.push(entry);
            s
        };
        self.index_slot(slot);
    }

    pub fn expand_query(&self, query: &str) -> VehicleSearchExpansion {
        let trimmed_raw = query.trim();
        if trimmed_raw.is_empty() {
            return VehicleSearchExpansion::default();
        }
        let normalized_query = ascii_digits_cow(trimmed_raw);
        let trimmed = normalized_query.as_ref().trim();
        if trimmed.is_empty() {
            return VehicleSearchExpansion::default();
        }

        let query_norm = normalize_vehicle_number(trimmed).unwrap_or_default();
        let query_parsed = narayani_plate::parse_vehicle_number(trimmed);
        let query_canonical_norm = narayani_plate::canonical_normalized_key(trimmed);
        let parsed_db_id = trimmed.parse::<i32>().ok();
        let partial_q = normalize_partial_plate_query(trimmed);
        let allow_partial = is_meaningful_partial_plate_query(&partial_q);

        let trimmed_lower = trimmed.to_ascii_lowercase();
        let query_norm_lower = query_norm.to_ascii_lowercase();
        let query_canon_lower = query_canonical_norm
            .as_deref()
            .map(str::to_ascii_lowercase);

        let mut matched_db_ids = HashSet::new();
        let mut matched_vehicle_ids = HashSet::new();
        let mut matched_vehicle_uids = HashSet::new();
        let mut matched_norm_numbers = HashSet::new();
        let mut matched_canonical_norms = HashSet::new();

        if !query_norm.is_empty() {
            matched_norm_numbers.insert(query_norm.clone());
        }
        if let Some(ref c) = query_canonical_norm {
            matched_canonical_norms.insert(c.clone());
        }

        let mut candidate_slots: Vec<usize> = Vec::new();
        if let Some(slots) = self.by_uid_lower.get(&trimmed_lower) {
            candidate_slots.extend_from_slice(slots);
        }
        if let Some(did) = parsed_db_id {
            if let Some(slots) = self.by_db_id.get(&did) {
                candidate_slots.extend_from_slice(slots);
            }
        }
        if let Some(slots) = self.by_vid_lower.get(&trimmed_lower) {
            candidate_slots.extend_from_slice(slots);
        }
        if !query_norm_lower.is_empty() {
            if let Some(slots) = self.by_norm_lower.get(&query_norm_lower) {
                candidate_slots.extend_from_slice(slots);
            }
        }
        if let Some(ref qc) = query_canon_lower {
            if let Some(slots) = self.by_canon_lower.get(qc) {
                candidate_slots.extend_from_slice(slots);
            }
        }
        if allow_partial {
            for (slot, e) in self.entries.iter().enumerate() {
                if e.search_plates.iter().any(|sp| sp.contains(&partial_q)) {
                    candidate_slots.push(slot);
                }
            }
        }
        candidate_slots.sort_unstable();
        candidate_slots.dedup();

        let mut seen_slots: FxHashSet<usize> = FxHashSet::default();
        let mut queue: Vec<usize> = Vec::new();

        for slot in candidate_slots {
            let e = &self.entries[slot];
            let still_matches = e
                .vehicle_uid_lower
                .as_deref()
                .is_some_and(|u| u == trimmed_lower)
                || parsed_db_id.is_some_and(|did| e.db_ids.contains(&did))
                || e.vids_lower.iter().any(|v| v == &trimmed_lower)
                || (!query_norm_lower.is_empty()
                    && e.norms_lower.iter().any(|n| n == &query_norm_lower))
                || query_canon_lower
                    .as_deref()
                    .is_some_and(|qc| e.canonical_keys_lower.iter().any(|c| c == qc))
                || (allow_partial && e.search_plates.iter().any(|sp| sp.contains(&partial_q)));
            if still_matches && seen_slots.insert(slot) {
                queue.push(slot);
            }
        }

        let mut accumulated_vids_lc: FxHashSet<String> = FxHashSet::default();
        for &slot in &queue {
            for vl in &self.entries[slot].vids_lower {
                if !vl.is_empty() {
                    accumulated_vids_lc.insert(vl.clone());
                }
            }
        }
        let vids_compatible = |acc: &FxHashSet<String>, entry_vids: &[String]| -> bool {
            if acc.is_empty() || entry_vids.is_empty() {
                return true;
            }
            entry_vids.iter().any(|ev| !ev.is_empty() && acc.contains(ev))
        };

        while let Some(slot) = queue.pop() {
            let e = &self.entries[slot];
            if let Some(ref uid) = e.vehicle_uid {
                matched_vehicle_uids.insert(uid.clone());
                if let Some(ref ul) = e.vehicle_uid_lower {
                    if let Some(slots) = self.by_uid_lower.get(ul) {
                        for &ns in slots {
                            if seen_slots.insert(ns) {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
            for &did in &e.db_ids {
                if matched_db_ids.insert(did) {
                    if let Some(slots) = self.by_db_id.get(&did) {
                        for &ns in slots {
                            if seen_slots.insert(ns) {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
            for vid in &e.vids {
                matched_vehicle_ids.insert(vid.clone());
            }
            for vl in &e.vids_lower {
                if !vl.is_empty() {
                    accumulated_vids_lc.insert(vl.clone());
                }
                if let Some(slots) = self.by_vid_lower.get(vl) {
                    for &ns in slots {
                        if seen_slots.insert(ns) {
                            queue.push(ns);
                        }
                    }
                }
            }
            for norm in &e.norms {
                if matched_norm_numbers.insert(norm.clone()) {
                    let nl = norm.to_ascii_lowercase();
                    if let Some(slots) = self.by_norm_lower.get(&nl) {
                        for &ns in slots {
                            if vids_compatible(&accumulated_vids_lc, &self.entries[ns].vids_lower)
                                && seen_slots.insert(ns)
                            {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
            for canon in &e.canonical_keys {
                if let Some(n) = normalize_vehicle_number(canon) {
                    if matched_canonical_norms.insert(n.clone()) {
                        let nl = n.to_ascii_lowercase();
                        if let Some(slots) = self.by_norm_lower.get(&nl) {
                            for &ns in slots {
                                if vids_compatible(
                                    &accumulated_vids_lc,
                                    &self.entries[ns].vids_lower,
                                ) && seen_slots.insert(ns)
                                {
                                    queue.push(ns);
                                }
                            }
                        }
                    }
                }
                if matched_canonical_norms.insert(canon.clone()) {
                    let cl = canon.to_ascii_lowercase();
                    if let Some(slots) = self.by_canon_lower.get(&cl) {
                        for &ns in slots {
                            if vids_compatible(&accumulated_vids_lc, &self.entries[ns].vids_lower)
                                && seen_slots.insert(ns)
                            {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
        }

        VehicleSearchExpansion {
            query_raw: trimmed.to_string(),
            query_norm,
            query_parsed,
            query_canonical_norm,
            matched_db_ids,
            matched_vehicle_ids,
            matched_vehicle_uids,
            matched_norm_numbers,
            matched_canonical_norms,
        }
    }

    /// Transitively expands connected vehicle identifiers (`vids_lower`, `plates_norm_or_canon`,
    /// `db_ids`, `resolved_uid`, `any_blacklisted_tag`) starting from any combination of UID,
    /// TQMS `vehicleId`, or plate string in O(1) amortized time.
    pub fn collect_identities(
        &self,
        uid: Option<&str>,
        vid: Option<&str>,
        plate: Option<&str>,
    ) -> (HashSet<String>, HashSet<String>, HashSet<i32>, Option<String>, bool) {
        let mut vids: HashSet<String> = HashSet::new();
        let mut plates: HashSet<String> = HashSet::new();
        let mut db_ids: HashSet<i32> = HashSet::new();
        let mut resolved_uid: Option<String> = uid
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let mut any_blacklisted_tag = false;

        let mut seen_slots: FxHashSet<usize> = FxHashSet::default();
        let mut queue: Vec<usize> = Vec::new();

        if let Some(ref u) = resolved_uid {
            if let Some(slots) = self.by_uid_lower.get(&u.to_ascii_lowercase()) {
                for &s in slots {
                    if seen_slots.insert(s) {
                        queue.push(s);
                    }
                }
            }
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            let v_clean = ascii_digits_cow(v).to_ascii_lowercase();
            if !v_clean.is_empty() {
                if let Some(slots) = self.by_vid_lower.get(&v_clean) {
                    for &s in slots {
                        if seen_slots.insert(s) {
                            queue.push(s);
                        }
                    }
                }
                vids.insert(v_clean);
            }
        }
        let vids_compatible = |acc: &HashSet<String>, entry_vids: &[String]| -> bool {
            if acc.is_empty() || entry_vids.is_empty() {
                return true;
            }
            entry_vids.iter().any(|ev| !ev.is_empty() && acc.contains(ev))
        };
        if let Some(p) = plate.map(str::trim).filter(|s| !s.is_empty()) {
            let p_ascii = ascii_digits_cow(p);
            if let Some(norm) = normalize_vehicle_number(p_ascii.as_ref()) {
                let nl = norm.to_ascii_lowercase();
                if let Some(slots) = self.by_norm_lower.get(&nl) {
                    for &s in slots {
                        if vids_compatible(&vids, &self.entries[s].vids_lower)
                            && seen_slots.insert(s)
                        {
                            queue.push(s);
                        }
                    }
                }
                plates.insert(norm);
            }
            if let Some(canon) = narayani_plate::canonical_normalized_key(p_ascii.as_ref()) {
                let cl = canon.to_ascii_lowercase();
                if let Some(slots) = self.by_canon_lower.get(&cl) {
                    for &s in slots {
                        if vids_compatible(&vids, &self.entries[s].vids_lower)
                            && seen_slots.insert(s)
                        {
                            queue.push(s);
                        }
                    }
                }
                plates.insert(canon);
            }
        }

        while let Some(slot) = queue.pop() {
            let e = &self.entries[slot];
            if resolved_uid.is_none() {
                if let Some(ref u) = e.vehicle_uid {
                    resolved_uid = Some(u.clone());
                }
            }
            if e.has_blacklisted_tag {
                any_blacklisted_tag = true;
            }
            for &did in &e.db_ids {
                if db_ids.insert(did) {
                    if let Some(slots) = self.by_db_id.get(&did) {
                        for &ns in slots {
                            if vids_compatible(&vids, &self.entries[ns].vids_lower)
                                && seen_slots.insert(ns)
                            {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
            for v in &e.vids_lower {
                if !v.is_empty() && vids.insert(v.clone()) {
                    if let Some(slots) = self.by_vid_lower.get(v) {
                        for &ns in slots {
                            if seen_slots.insert(ns) {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
            for n in &e.norms {
                if plates.insert(n.clone()) {
                    let nl = n.to_ascii_lowercase();
                    if let Some(slots) = self.by_norm_lower.get(&nl) {
                        for &ns in slots {
                            if vids_compatible(&vids, &self.entries[ns].vids_lower)
                                && seen_slots.insert(ns)
                            {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
            for c in &e.canonical_keys {
                if let Some(n) = normalize_vehicle_number(c) {
                    if plates.insert(n.clone()) {
                        let nl = n.to_ascii_lowercase();
                        if let Some(slots) = self.by_norm_lower.get(&nl) {
                            for &ns in slots {
                                if vids_compatible(&vids, &self.entries[ns].vids_lower)
                                    && seen_slots.insert(ns)
                                {
                                    queue.push(ns);
                                }
                            }
                        }
                    }
                }
                if plates.insert(c.clone()) {
                    let cl = c.to_ascii_lowercase();
                    if let Some(slots) = self.by_canon_lower.get(&cl) {
                        for &ns in slots {
                            if vids_compatible(&vids, &self.entries[ns].vids_lower)
                                && seen_slots.insert(ns)
                            {
                                queue.push(ns);
                            }
                        }
                    }
                }
            }
        }

        (vids, plates, db_ids, resolved_uid, any_blacklisted_tag)
    }

    /// Collects 1-hop history aliases (`vids` and `norms`) for any chain matching the supplied
    /// `vids` or `plates` (normalized/canonical), avoiding rebuilding a separate flat alias cache.
    pub fn collect_direct_aliases_into(
        &self,
        vids: &[&str],
        plates: &[&str],
        out_vids: &mut HashSet<String>,
        out_norms: &mut HashSet<String>,
    ) {
        let mut slots: Vec<usize> = Vec::new();
        for &vid in vids {
            let trimmed = vid.trim();
            if trimmed.is_empty() {
                continue;
            }
            let lower = trimmed.to_ascii_lowercase();
            if let Some(s) = self.by_vid_lower.get(&lower) {
                for &slot in s {
                    if self.entries[slot].vids.iter().any(|v| v == trimmed) {
                        slots.push(slot);
                    }
                }
            }
            if let Some(s) = self.by_norm_lower.get(&lower) {
                for &slot in s {
                    if self.entries[slot].norms.iter().any(|n| n == trimmed) {
                        slots.push(slot);
                    }
                }
            }
        }
        for &plate in plates {
            let trimmed = plate.trim();
            if trimmed.is_empty() {
                continue;
            }
            let lower = trimmed.to_ascii_lowercase();
            if let Some(s) = self.by_vid_lower.get(&lower) {
                for &slot in s {
                    if self.entries[slot].vids.iter().any(|v| v == trimmed) {
                        slots.push(slot);
                    }
                }
            }
            if let Some(s) = self.by_norm_lower.get(&lower) {
                for &slot in s {
                    if self.entries[slot].norms.iter().any(|n| n == trimmed) {
                        slots.push(slot);
                    }
                }
            }
        }
        slots.sort_unstable();
        slots.dedup();
        for slot in slots {
            let e = &self.entries[slot];
            for v in &e.vids {
                out_vids.insert(v.clone());
            }
            for n in &e.norms {
                out_norms.insert(n.clone());
            }
        }
    }

    fn effective_uid(e: &HistoryChainIdentity) -> Option<Cow<'_, str>> {
        if let Some(ref u) = e.vehicle_uid {
            Some(Cow::Borrowed(u.as_str()))
        } else if e.hist_res_id > 0 {
            Some(Cow::Owned(format!("hid:{}", e.hist_res_id)))
        } else {
            None
        }
    }

    fn resolve_chain_slot(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> Option<usize> {
        if let Some(id) = db_id {
            if let Some(slots) = self.by_db_id.get(&id) {
                for &s in slots {
                    if Self::effective_uid(&self.entries[s]).is_some() {
                        return Some(s);
                    }
                }
            }
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            let v_lower = v.to_ascii_lowercase();
            if let Some(slots) = self.by_vid_lower.get(&v_lower) {
                for &s in slots {
                    let e = &self.entries[s];
                    if e.vids.iter().any(|ev| ev == v) && Self::effective_uid(e).is_some() {
                        return Some(s);
                    }
                }
            }
        }
        let req_vid_lc = vid
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|v| ascii_digits_cow(v).to_ascii_lowercase());
        let plate_slot_compatible = |e: &HistoryChainIdentity| -> bool {
            let Some(ref rv) = req_vid_lc else {
                return true;
            };
            if e.vids_lower.is_empty() {
                return true;
            }
            e.vids_lower.iter().any(|ev| ev == rv)
        };
        for p in plates {
            if let Some(norm) = normalize_vehicle_number(p) {
                let nl = norm.to_ascii_lowercase();
                if let Some(slots) = self.by_norm_lower.get(&nl) {
                    for &s in slots {
                        let e = &self.entries[s];
                        if plate_slot_compatible(e)
                            && e.norms.iter().any(|en| en == &norm)
                            && Self::effective_uid(e).is_some()
                        {
                            return Some(s);
                        }
                    }
                }
            }
            if let Some(canon) = narayani_plate::canonical_normalized_key(p) {
                let cl = canon.to_ascii_lowercase();
                if let Some(slots) = self.by_canon_lower.get(&cl) {
                    for &s in slots {
                        let e = &self.entries[s];
                        if plate_slot_compatible(e)
                            && e.canonical_keys.iter().any(|ec| ec == &canon)
                            && Self::effective_uid(e).is_some()
                        {
                            return Some(s);
                        }
                    }
                }
            }
        }
        None
    }

    pub fn resolve_chain_uid_for_lookup(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> Option<String> {
        let slot = self.resolve_chain_slot(db_id, vid, plates)?;
        Self::effective_uid(&self.entries[slot]).map(Cow::into_owned)
    }

    fn collect_chain_slots_for_uid(&self, uid: &str, primary_slot: usize) -> Vec<usize> {
        let mut out = vec![primary_slot];
        let uid_lower = uid.to_ascii_lowercase();
        if let Some(slots) = self.by_uid_lower.get(&uid_lower) {
            for &s in slots {
                if s != primary_slot && self.entries[s].vehicle_uid.as_deref() == Some(uid) {
                    out.push(s);
                }
            }
        }
        out
    }

    pub fn candidate_keys_for_lookup(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> Vec<String> {
        let mut keys = Vec::new();
        let slot_opt = self.resolve_chain_slot(db_id, vid, plates);
        let chain_uid = slot_opt.and_then(|s| Self::effective_uid(&self.entries[s]).map(Cow::into_owned));
        if let Some(ref uid) = chain_uid {
            keys.push(format!("vhist:{uid}"));
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            let k = format!("vid:{v}");
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        for p in plates {
            if let Some(canon) = narayani_plate::canonical_normalized_key(p) {
                let k = format!("plate:{canon}");
                if !keys.contains(&k) {
                    keys.push(k);
                }
            } else if let Some(norm) = normalize_vehicle_number(p) {
                let k = format!("plate:{norm}");
                if !keys.contains(&k) {
                    keys.push(k);
                }
            }
        }
        if let Some(id) = db_id.filter(|i| *i > 0) {
            let k = format!("db:{id}");
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        if let (Some(slot), Some(uid)) = (slot_opt, chain_uid.as_deref()) {
            for s in self.collect_chain_slots_for_uid(uid, slot) {
                let e = &self.entries[s];
                for v in &e.vids {
                    let k = format!("vid:{v}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
                for p in &e.norms {
                    let k = format!("plate:{p}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
                for c in &e.canonical_keys {
                    let k = format!("plate:{c}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
                for id in e.db_ids.iter().copied().filter(|i| *i > 0) {
                    let k = format!("db:{id}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
            }
        }
        keys
    }

    pub fn primary_canonical_key_for_lookup(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> String {
        if let Some(uid) = self.resolve_chain_uid_for_lookup(db_id, vid, plates) {
            return format!("vhist:{uid}");
        }
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            return format!("vid:{v}");
        }
        for p in plates {
            if let Some(canon) = narayani_plate::canonical_normalized_key(p) {
                return format!("plate:{canon}");
            }
            if let Some(norm) = normalize_vehicle_number(p) {
                return format!("plate:{norm}");
            }
        }
        db_id
            .map(|id| format!("db:{id}"))
            .unwrap_or_else(|| "unknown".to_string())
    }

    pub fn all_vids_and_plates_for_lookup(
        &self,
        db_id: Option<i32>,
        vid: Option<&str>,
        plates: &[&str],
    ) -> (Vec<String>, Vec<String>) {
        let mut vids = Vec::new();
        let mut plate_keys = Vec::new();
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            vids.push(v.to_string());
        }
        for p in plates {
            let trimmed = p.trim();
            if !trimmed.is_empty() && !plate_keys.iter().any(|x| x == trimmed) {
                plate_keys.push(trimmed.to_string());
            }
            if let Some(norm) = normalize_vehicle_number(p) {
                if !plate_keys.contains(&norm) {
                    plate_keys.push(norm);
                }
            }
            if let Some(canon) = narayani_plate::canonical_normalized_key(p) {
                if !plate_keys.contains(&canon) {
                    plate_keys.push(canon);
                }
            }
        }
        if let Some(slot) = self.resolve_chain_slot(db_id, vid, plates) {
            if let Some(uid) = Self::effective_uid(&self.entries[slot]) {
                let uid_owned = uid.into_owned();
                for s in self.collect_chain_slots_for_uid(&uid_owned, slot) {
                    let e = &self.entries[s];
                    for v in &e.vids {
                        if !vids.contains(v) {
                            vids.push(v.clone());
                        }
                    }
                    for n in &e.norms {
                        if !plate_keys.contains(n) {
                            plate_keys.push(n.clone());
                        }
                    }
                    for c in &e.canonical_keys {
                        if !plate_keys.contains(c) {
                            plate_keys.push(c.clone());
                        }
                    }
                }
            }
        }
        (vids, plate_keys)
    }
}

#[derive(Debug, Clone)]
pub struct VehicleAliasTarget {
    pub db_id: Option<i32>,
    pub vehicle_id: String,
    pub vehicle_number: String,
    pub norm_vehicle_number: String,
    pub vehicle_type: String,
    pub owner_name: String,
    pub sangh_branch: String,
    pub is_displaced: bool,
    pub previous_vehicle_ids: Vec<String>,
    pub previous_vehicle_numbers: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AliasMatchSource {
    PreviousVehicleId,
    PreviousVehicleNumber,
    CurrentVehicleId,
    CurrentVehicleNumber,
    CanonicalVehicleNumber,
}

#[derive(Debug, Clone, Copy)]
pub struct ResolvedVehicleAlias<'a> {
    pub target: &'a Arc<VehicleAliasTarget>,
    pub source: AliasMatchSource,
    pub is_previous: bool,
}

fn extract_str_from_val(v: Option<&Value>) -> String {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("")
        .to_string()
}

fn extract_vehicle_owner_name(inner: &Value) -> String {
    if let Some(owners) = inner.get("Owners").or_else(|| inner.get("owners")).and_then(Value::as_array) {
        let mut names = Vec::new();
        for o in owners {
            let n = extract_str_from_val(o.get("Name").or_else(|| o.get("name")));
            if !n.is_empty() && !names.iter().any(|x: &String| x.eq_ignore_ascii_case(&n)) {
                names.push(n);
            }
        }
        if !names.is_empty() {
            return names.join(", ");
        }
    }
    extract_str_from_val(
        inner
            .get("OwnerName")
            .or_else(|| inner.get("ownerName"))
            .or_else(|| inner.get("Name"))
            .or_else(|| inner.get("name")),
    )
}

fn extract_vehicle_sangh_branch(inner: &Value) -> String {
    for key in ["SanghBranch", "sanghBranch", "sthaniyaBranch"] {
        let s = extract_str_from_val(inner.get(key));
        if !s.is_empty() {
            return s;
        }
    }
    if let Some(owners) = inner.get("Owners").or_else(|| inner.get("owners")).and_then(Value::as_array) {
        for o in owners {
            for key in ["SanghBranch", "sanghBranch", "sthaniyaBranch"] {
                let s = extract_str_from_val(o.get(key));
                if !s.is_empty() {
                    return s;
                }
            }
        }
    }
    String::new()
}

fn extract_vehicle_array_aliases(inner: &Value) -> (Vec<String>, Vec<String>) {
    let mut prev_ids = Vec::new();
    let mut prev_nums = Vec::new();
    if let Some(arr) = inner.get("previousVehicleIds").and_then(Value::as_array) {
        for v in arr {
            if let Some(s) = extract_string_or_int(Some(v)) {
                push_unique_str(&mut prev_ids, &s);
            }
        }
    }
    if let Some(arr) = inner.get("previousVehicleNumbers").and_then(Value::as_array) {
        for v in arr {
            if let Some(s) = v.as_str() {
                push_unique_str(&mut prev_nums, s);
            }
        }
    }
    if let Some(arr) = inner.get("reconciliationAudit").and_then(Value::as_array) {
        for entry in arr {
            for k in ["previousVehicleId", "oldVehicleId", "vehicleId"] {
                if let Some(s) = extract_string_or_int(entry.get(k)) {
                    push_unique_str(&mut prev_ids, &s);
                }
            }
            for k in ["previousVehicleNumber", "oldVehicleNumber", "vehicleNumber"] {
                if let Some(s) = entry.get(k).and_then(Value::as_str) {
                    push_unique_str(&mut prev_nums, s);
                }
            }
        }
    }
    (prev_ids, prev_nums)
}

/// Returns true if raw JSON `inner` of a `VehicleHistoryResource` might match any supplied
/// identifier, avoiding full `VehicleHistoryChain` struct deserialization on non-matching records.
pub fn history_json_might_match_identifiers(
    inner: &Value,
    db_id: Option<i32>,
    vids: &[&str],
    norm_plates: &[&str],
    canon_plates: &[&str],
    vehicle_uid: Option<&str>,
) -> bool {
    if let Some(uid) = vehicle_uid.map(str::trim).filter(|s| !s.is_empty()) {
        if inner
            .get("vehicleUid")
            .or_else(|| inner.get("vehicle_uid"))
            .and_then(Value::as_str)
            .is_some_and(|v| v.trim().eq_ignore_ascii_case(uid))
        {
            return true;
        }
    }

    if let Some(id) = db_id {
        if inner
            .get("currentDbId")
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v).ok())
            == Some(id)
        {
            return true;
        }
        if inner
            .get("knownDbIds")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .any(|v| v.as_i64().and_then(|n| i32::try_from(n).ok()) == Some(id))
            })
        {
            return true;
        }
    }

    let vid_matches = |candidate: Option<&str>| -> bool {
        candidate.is_some_and(|c| !c.is_empty() && vids.iter().any(|q| c.eq_ignore_ascii_case(q)))
    };

    if !vids.is_empty() {
        let curr_vid = extract_string_or_int(inner.get("currentVehicleId"));
        if vid_matches(curr_vid.as_deref()) {
            return true;
        }
        if inner
            .get("knownVehicleIds")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(|v| extract_string_or_int(Some(v)))
                    .any(|k| vids.iter().any(|q| k.eq_ignore_ascii_case(q)))
            })
        {
            return true;
        }
    }

    let plate_matches = |raw: &str| -> bool {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return false;
        }
        if norm_plates
            .iter()
            .any(|q| trimmed.eq_ignore_ascii_case(q))
            || canon_plates
                .iter()
                .any(|q| trimmed.eq_ignore_ascii_case(q))
        {
            return true;
        }
        if !norm_plates.is_empty() {
            if let Some(norm) = normalize_vehicle_number(trimmed) {
                if norm_plates.iter().any(|q| q.eq_ignore_ascii_case(&norm)) {
                    return true;
                }
            }
        }
        if !canon_plates.is_empty() {
            if let Some(canon) = narayani_plate::canonical_vehicle_number(trimmed) {
                if canon_plates.iter().any(|q| q.eq_ignore_ascii_case(&canon)) {
                    return true;
                }
            }
        }
        false
    };

    if !norm_plates.is_empty() || !canon_plates.is_empty() {
        if extract_current_vehicle_number_field(inner)
            .as_deref()
            .is_some_and(&plate_matches)
        {
            return true;
        }
        for key in ["knownVehicleNumbers", "knownCanonicalVehicleNumbers"] {
            if inner
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().filter_map(Value::as_str).any(&plate_matches))
            {
                return true;
            }
        }
    }

    let mut cursor = inner.get("head");
    while let Some(Value::Object(node)) = cursor {
        if let Some(id) = db_id {
            if node
                .get("dbId")
                .and_then(Value::as_i64)
                .and_then(|v| i32::try_from(v).ok())
                == Some(id)
            {
                return true;
            }
        }
        if !vids.is_empty() {
            let nvid = extract_string_or_int(node.get("vehicleId"))
                .or_else(|| extract_string_or_int(node.get("VehicleId")));
            if vid_matches(nvid.as_deref()) {
                return true;
            }
        }
        if !norm_plates.is_empty() || !canon_plates.is_empty() {
            for k in [
                "normalizedVehicleNumber",
                "canonicalVehicleNumber",
                "vehicleNumber",
                "VehicleNumber",
            ] {
                if node.get(k).and_then(Value::as_str).is_some_and(&plate_matches) {
                    return true;
                }
            }
        }
        cursor = node.get("next");
    }

    false
}

/// Builds a single [`VehicleAliasTarget`] from one `VehicleResource` row without scanning neighbors.
pub fn build_vehicle_alias_target_from_resource(
    res: &DatabaseResource,
) -> Option<VehicleAliasTarget> {
    let inner = res.inner_content.as_ref()?;
    let (vid, vnum, vnorm) = extract_vehicle_identifiers(inner);
    let vehicle_id = vid.unwrap_or_default();
    let vehicle_number = vnum.unwrap_or_default();
    let norm_vehicle_number = vnorm.unwrap_or_default();
    let vehicle_type = extract_str_from_val(
        inner.get("VehicleType").or_else(|| inner.get("vehicleType")),
    );
    let owner_name = extract_vehicle_owner_name(inner);
    let sangh_branch = extract_vehicle_sangh_branch(inner);
    let is_displaced = inner
        .get("isDisplaced")
        .or_else(|| inner.get("is_displaced"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || inner
            .get("metadata")
            .and_then(|m| m.get("isDisplaced").or_else(|| m.get("is_displaced")))
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || extract_vehicle_tags(inner)
            .iter()
            .any(|t| t.eq_ignore_ascii_case("displaced"))
        || inner
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("DISPLACED"));
    let (prev_ids, prev_nums) = extract_vehicle_array_aliases(inner);

    Some(VehicleAliasTarget {
        db_id: res.id,
        vehicle_id,
        vehicle_number,
        norm_vehicle_number,
        vehicle_type,
        owner_name,
        sangh_branch,
        is_displaced,
        previous_vehicle_ids: prev_ids,
        previous_vehicle_numbers: prev_nums,
    })
}

/// O(1) priority-ordered alias resolver used by reports and vehicle reconciliation:
/// 1. `previousVehicleIds` (`reconciliationAudit` / ownership history / `VehicleHistoryResource`)
/// 2. `previousVehicleNumbers` (normalized)
/// 3. Current `VehicleId`
/// 4. Current `VehicleNumber` (normalized)
/// 5. Current canonical plate (`narayani_plate::canonical_normalized_key`)
#[derive(Debug, Clone, Default)]
pub struct VehicleAliasMap {
    by_prev_vehicle_id: FxHashMap<Box<str>, Arc<VehicleAliasTarget>>,
    by_prev_plate_norm: FxHashMap<Box<str>, Arc<VehicleAliasTarget>>,
    by_curr_vehicle_id: FxHashMap<Box<str>, Arc<VehicleAliasTarget>>,
    by_curr_plate_norm: FxHashMap<Box<str>, Arc<VehicleAliasTarget>>,
    by_curr_canonical_norm: FxHashMap<Box<str>, Arc<VehicleAliasTarget>>,
    by_db_id: FxHashMap<i32, Arc<VehicleAliasTarget>>,
    linked_prev_vids_by_db: FxHashMap<i32, Vec<Box<str>>>,
    linked_prev_norms_by_db: FxHashMap<i32, Vec<Box<str>>>,
}

impl VehicleAliasMap {
    #[inline]
    fn insert_prev_vid(&mut self, key: Box<str>, target: &Arc<VehicleAliasTarget>) {
        if let std::collections::hash_map::Entry::Vacant(v) =
            self.by_prev_vehicle_id.entry(key.clone())
        {
            v.insert(Arc::clone(target));
            if let Some(did) = target.db_id {
                self.linked_prev_vids_by_db.entry(did).or_default().push(key);
            }
        }
    }

    #[inline]
    fn insert_prev_norm(&mut self, key: Box<str>, target: &Arc<VehicleAliasTarget>) {
        if let std::collections::hash_map::Entry::Vacant(v) =
            self.by_prev_plate_norm.entry(key.clone())
        {
            v.insert(Arc::clone(target));
            if let Some(did) = target.db_id {
                self.linked_prev_norms_by_db.entry(did).or_default().push(key);
            }
        }
    }

    pub fn build<'a, IV, IH>(vehicles: IV, histories: IH) -> Self
    where
        IV: IntoIterator<Item = &'a DatabaseResource>,
        IH: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut map = Self::default();
        let mut targets: Vec<Arc<VehicleAliasTarget>> = Vec::new();

        for res in vehicles {
            let Some(built) = build_vehicle_alias_target_from_resource(res) else {
                continue;
            };
            let target = Arc::new(built);

            if let Some(id) = res.id {
                map.by_db_id.insert(id, Arc::clone(&target));
            }
            if !target.vehicle_id.is_empty() {
                map.by_curr_vehicle_id
                    .entry(target.vehicle_id.to_ascii_lowercase().into_boxed_str())
                    .or_insert_with(|| Arc::clone(&target));
            }
            if !target.norm_vehicle_number.is_empty() {
                map.by_curr_plate_norm
                    .entry(target.norm_vehicle_number.clone().into_boxed_str())
                    .or_insert_with(|| Arc::clone(&target));
            }
            if let Some(canon) = narayani_plate::canonical_normalized_key(&target.vehicle_number) {
                map.by_curr_canonical_norm
                    .entry(canon.into_boxed_str())
                    .or_insert_with(|| Arc::clone(&target));
            }
            for pid in &target.previous_vehicle_ids {
                if !pid.eq_ignore_ascii_case(&target.vehicle_id) {
                    map.insert_prev_vid(pid.trim().to_ascii_lowercase().into_boxed_str(), &target);
                }
            }
            for pnum in &target.previous_vehicle_numbers {
                if let Some(pnorm) = normalize_vehicle_number(pnum) {
                    if pnorm != target.norm_vehicle_number {
                        map.insert_prev_norm(pnorm.into_boxed_str(), &target);
                    }
                }
            }
            targets.push(target);
        }

        // Link VehicleHistoryResource historical nodes onto resolved targets
        for hres in histories {
            let Some(inner) = hres.inner_content.as_ref() else {
                continue;
            };
            let curr_db_id = inner
                .get("currentDbId")
                .and_then(Value::as_i64)
                .and_then(|v| i32::try_from(v).ok());
            let curr_vid = extract_string_or_int(inner.get("currentVehicleId"));
            let curr_num = extract_current_vehicle_number_field(inner);
            let target_opt = curr_db_id
                .and_then(|id| map.by_db_id.get(&id).cloned())
                .or_else(|| {
                    curr_vid.as_deref().and_then(|vid| {
                        map.by_curr_vehicle_id
                            .get(vid.trim().to_ascii_lowercase().as_str())
                            .cloned()
                    })
                })
                .or_else(|| {
                    curr_num
                        .as_deref()
                        .and_then(normalize_vehicle_number)
                        .and_then(|norm| map.by_curr_plate_norm.get(norm.as_str()).cloned())
                });
            let Some(target) = target_opt else {
                continue;
            };
            let (_, vids, norms) = extract_all_identifiers_from_history(inner);
            for vid in vids {
                if !vid.eq_ignore_ascii_case(&target.vehicle_id) {
                    map.insert_prev_vid(vid.trim().to_ascii_lowercase().into_boxed_str(), &target);
                }
            }
            for norm in norms {
                if norm != target.norm_vehicle_number {
                    map.insert_prev_norm(norm.into_boxed_str(), &target);
                }
            }
        }

        map
    }

    pub fn get_by_db_id(&self, db_id: i32) -> Option<&Arc<VehicleAliasTarget>> {
        self.by_db_id.get(&db_id)
    }

    pub fn remove_vehicle(&mut self, db_id: i32) {
        let Some(old) = self.by_db_id.remove(&db_id) else {
            return;
        };
        if !old.vehicle_id.is_empty() {
            let key = old.vehicle_id.to_ascii_lowercase();
            if self
                .by_curr_vehicle_id
                .get(key.as_str())
                .is_some_and(|e| Arc::ptr_eq(e, &old))
            {
                self.by_curr_vehicle_id.remove(key.as_str());
            }
        }
        if !old.norm_vehicle_number.is_empty() {
            if self
                .by_curr_plate_norm
                .get(old.norm_vehicle_number.as_str())
                .is_some_and(|e| Arc::ptr_eq(e, &old))
            {
                self.by_curr_plate_norm.remove(old.norm_vehicle_number.as_str());
            }
        }
        if let Some(canon) = narayani_plate::canonical_normalized_key(&old.vehicle_number) {
            if self
                .by_curr_canonical_norm
                .get(canon.as_str())
                .is_some_and(|e| Arc::ptr_eq(e, &old))
            {
                self.by_curr_canonical_norm.remove(canon.as_str());
            }
        }
        if let Some(keys) = self.linked_prev_vids_by_db.remove(&db_id) {
            for k in keys {
                if self
                    .by_prev_vehicle_id
                    .get(k.as_ref())
                    .is_some_and(|v| Arc::ptr_eq(v, &old))
                {
                    self.by_prev_vehicle_id.remove(k.as_ref());
                }
            }
        }
        if let Some(keys) = self.linked_prev_norms_by_db.remove(&db_id) {
            for k in keys {
                if self
                    .by_prev_plate_norm
                    .get(k.as_ref())
                    .is_some_and(|v| Arc::ptr_eq(v, &old))
                {
                    self.by_prev_plate_norm.remove(k.as_ref());
                }
            }
        }
    }

    /// Updates an existing vehicle's metadata in-place in O(1) while preserving all
    /// `by_prev_*` history links when none of its identity keys changed.
    /// Returns `false` if the vehicle is missing, invalid, or any identity key changed
    /// (caller should then fall back to marking `aliases_dirty = true` or inserting new).
    pub fn try_update_vehicle_preserving_aliases(&mut self, res: &DatabaseResource) -> bool {
        let Some(db_id) = res.id.filter(|&id| id > 0) else {
            return false;
        };
        let Some(old) = self.by_db_id.get(&db_id).cloned() else {
            return false;
        };
        let Some(new_built) = build_vehicle_alias_target_from_resource(res) else {
            return false;
        };
        let identity_unchanged = old.vehicle_id == new_built.vehicle_id
            && old.norm_vehicle_number == new_built.norm_vehicle_number
            && narayani_plate::canonical_normalized_key(&old.vehicle_number)
                == narayani_plate::canonical_normalized_key(&new_built.vehicle_number)
            && old.previous_vehicle_ids == new_built.previous_vehicle_ids
            && old.previous_vehicle_numbers == new_built.previous_vehicle_numbers;
        if !identity_unchanged {
            return false;
        }
        let metadata_unchanged = old.vehicle_number == new_built.vehicle_number
            && old.vehicle_type == new_built.vehicle_type
            && old.owner_name == new_built.owner_name
            && old.sangh_branch == new_built.sangh_branch
            && old.is_displaced == new_built.is_displaced;
        if metadata_unchanged {
            return true;
        }

        let new_arc = Arc::new(new_built);
        self.by_db_id.insert(db_id, Arc::clone(&new_arc));
        if !old.vehicle_id.is_empty() {
            let key = old.vehicle_id.to_ascii_lowercase();
            if let Some(slot) = self.by_curr_vehicle_id.get_mut(key.as_str()) {
                if Arc::ptr_eq(slot, &old) {
                    *slot = Arc::clone(&new_arc);
                }
            }
        }
        if !old.norm_vehicle_number.is_empty() {
            if let Some(slot) = self.by_curr_plate_norm.get_mut(old.norm_vehicle_number.as_str()) {
                if Arc::ptr_eq(slot, &old) {
                    *slot = Arc::clone(&new_arc);
                }
            }
        }
        if let Some(canon) = narayani_plate::canonical_normalized_key(&old.vehicle_number) {
            if let Some(slot) = self.by_curr_canonical_norm.get_mut(canon.as_str()) {
                if Arc::ptr_eq(slot, &old) {
                    *slot = Arc::clone(&new_arc);
                }
            }
        }
        if let Some(keys) = self.linked_prev_vids_by_db.get(&db_id) {
            for k in keys {
                if let Some(slot) = self.by_prev_vehicle_id.get_mut(k.as_ref()) {
                    if Arc::ptr_eq(slot, &old) {
                        *slot = Arc::clone(&new_arc);
                    }
                }
            }
        }
        if let Some(keys) = self.linked_prev_norms_by_db.get(&db_id) {
            for k in keys {
                if let Some(slot) = self.by_prev_plate_norm.get_mut(k.as_ref()) {
                    if Arc::ptr_eq(slot, &old) {
                        *slot = Arc::clone(&new_arc);
                    }
                }
            }
        }
        true
    }

    pub fn has_key_collision_for_new_vehicle(&self, res: &DatabaseResource) -> bool {
        if let Some(id) = res.id {
            if self.by_db_id.contains_key(&id) {
                return true;
            }
        }
        let Some(built) = build_vehicle_alias_target_from_resource(res) else {
            return false;
        };
        if !built.vehicle_id.is_empty()
            && self
                .by_curr_vehicle_id
                .contains_key(built.vehicle_id.to_ascii_lowercase().as_str())
        {
            return true;
        }
        if !built.norm_vehicle_number.is_empty()
            && self
                .by_curr_plate_norm
                .contains_key(built.norm_vehicle_number.as_str())
        {
            return true;
        }
        if let Some(canon) = narayani_plate::canonical_normalized_key(&built.vehicle_number) {
            if self.by_curr_canonical_norm.contains_key(canon.as_str()) {
                return true;
            }
        }
        for pid in &built.previous_vehicle_ids {
            if !pid.eq_ignore_ascii_case(&built.vehicle_id)
                && self
                    .by_prev_vehicle_id
                    .contains_key(pid.trim().to_ascii_lowercase().as_str())
            {
                return true;
            }
        }
        for pnum in &built.previous_vehicle_numbers {
            if let Some(pnorm) = normalize_vehicle_number(pnum) {
                if pnorm != built.norm_vehicle_number
                    && self.by_prev_plate_norm.contains_key(pnorm.as_str())
                {
                    return true;
                }
            }
        }
        false
    }

    pub fn upsert_vehicle_with_history_ids(
        &mut self,
        res: &DatabaseResource,
        hist_vids: &[String],
        hist_norms: &[String],
    ) {
        if let Some(id) = res.id {
            self.remove_vehicle(id);
        }
        let Some(built) = build_vehicle_alias_target_from_resource(res) else {
            return;
        };
        let target = Arc::new(built);

        if let Some(id) = res.id {
            self.by_db_id.insert(id, Arc::clone(&target));
        }
        if !target.vehicle_id.is_empty() {
            self.by_curr_vehicle_id
                .entry(target.vehicle_id.to_ascii_lowercase().into_boxed_str())
                .or_insert_with(|| Arc::clone(&target));
        }
        if !target.norm_vehicle_number.is_empty() {
            self.by_curr_plate_norm
                .entry(target.norm_vehicle_number.clone().into_boxed_str())
                .or_insert_with(|| Arc::clone(&target));
        }
        if let Some(canon) = narayani_plate::canonical_normalized_key(&target.vehicle_number) {
            self.by_curr_canonical_norm
                .entry(canon.into_boxed_str())
                .or_insert_with(|| Arc::clone(&target));
        }
        for pid in &target.previous_vehicle_ids {
            if !pid.eq_ignore_ascii_case(&target.vehicle_id) {
                self.insert_prev_vid(pid.trim().to_ascii_lowercase().into_boxed_str(), &target);
            }
        }
        for pnum in &target.previous_vehicle_numbers {
            if let Some(pnorm) = normalize_vehicle_number(pnum) {
                if pnorm != target.norm_vehicle_number {
                    self.insert_prev_norm(pnorm.into_boxed_str(), &target);
                }
            }
        }
        for vid in hist_vids {
            if !vid.eq_ignore_ascii_case(&target.vehicle_id) {
                self.insert_prev_vid(vid.trim().to_ascii_lowercase().into_boxed_str(), &target);
            }
        }
        for norm in hist_norms {
            if norm != &target.norm_vehicle_number {
                self.insert_prev_norm(norm.clone().into_boxed_str(), &target);
            }
        }
    }

    pub fn upsert_history_resource(&mut self, hres: &DatabaseResource) {
        let Some(inner) = hres.inner_content.as_ref() else {
            return;
        };
        let curr_db_id = inner
            .get("currentDbId")
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v).ok());
        let curr_vid = extract_string_or_int(inner.get("currentVehicleId"));
        let curr_num = extract_current_vehicle_number_field(inner);
        let target_opt = curr_db_id
            .and_then(|id| self.by_db_id.get(&id).cloned())
            .or_else(|| {
                curr_vid.as_deref().and_then(|vid| {
                    self.by_curr_vehicle_id
                        .get(vid.trim().to_ascii_lowercase().as_str())
                        .cloned()
                })
            })
            .or_else(|| {
                curr_num
                    .as_deref()
                    .and_then(normalize_vehicle_number)
                    .and_then(|norm| self.by_curr_plate_norm.get(norm.as_str()).cloned())
            });
        let Some(target) = target_opt else {
            return;
        };
        let (_, vids, norms) = extract_all_identifiers_from_history(inner);
        for vid in vids {
            if !vid.eq_ignore_ascii_case(&target.vehicle_id) {
                self.insert_prev_vid(vid.trim().to_ascii_lowercase().into_boxed_str(), &target);
            }
        }
        for norm in norms {
            if norm != target.norm_vehicle_number {
                self.insert_prev_norm(norm.into_boxed_str(), &target);
            }
        }
    }

    /// Resolves `(vehicle_id, vehicle_number)` in strict identity-first priority order:
    /// 1. `previousVehicleIds`, 2. `VehicleId`, 3. `previousVehicleNumbers` (VID-compatible),
    /// 4. `VehicleNumber` (VID-compatible), 5. canonical plate (VID-compatible).
    /// Distinct non-empty `VehicleId`s are NEVER merged through a shared plate string.
    pub fn resolve(
        &self,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
    ) -> Option<ResolvedVehicleAlias<'_>> {
        let req_vid = vehicle_id.map(str::trim).filter(|s| !s.is_empty());
        let req_vid_lc = req_vid.map(|v| ascii_digits_cow(v).to_ascii_lowercase());
        let target_compatible = |target: &VehicleAliasTarget| -> bool {
            let Some(ref rv) = req_vid_lc else {
                return true;
            };
            let has_target_vid = !target.vehicle_id.trim().is_empty()
                || !target.previous_vehicle_ids.is_empty();
            if !has_target_vid {
                return true;
            }
            if !target.vehicle_id.trim().is_empty()
                && ascii_digits_cow(target.vehicle_id.trim()).to_ascii_lowercase() == *rv
            {
                return true;
            }
            target
                .previous_vehicle_ids
                .iter()
                .any(|pid| ascii_digits_cow(pid.trim()).to_ascii_lowercase() == *rv)
        };
        if let Some(ref key) = req_vid_lc {
            if let Some(target) = self.by_prev_vehicle_id.get(key.as_str()) {
                return Some(ResolvedVehicleAlias {
                    target,
                    source: AliasMatchSource::PreviousVehicleId,
                    is_previous: true,
                });
            }
            if let Some(target) = self.by_curr_vehicle_id.get(key.as_str()) {
                return Some(ResolvedVehicleAlias {
                    target,
                    source: AliasMatchSource::CurrentVehicleId,
                    is_previous: false,
                });
            }
        }
        let plate_norm = vehicle_number.and_then(normalize_vehicle_number);
        if let Some(ref norm) = plate_norm {
            if let Some(target) = self.by_curr_plate_norm.get(norm.as_str()) {
                if target_compatible(target) {
                    return Some(ResolvedVehicleAlias {
                        target,
                        source: AliasMatchSource::CurrentVehicleNumber,
                        is_previous: false,
                    });
                }
            }
            if let Some(target) = self.by_prev_plate_norm.get(norm.as_str()) {
                if target_compatible(target) {
                    return Some(ResolvedVehicleAlias {
                        target,
                        source: AliasMatchSource::PreviousVehicleNumber,
                        is_previous: true,
                    });
                }
            }
        }
        if let Some(canon) = vehicle_number.and_then(narayani_plate::canonical_normalized_key) {
            if let Some(target) = self.by_curr_canonical_norm.get(canon.as_str()) {
                if target_compatible(target) {
                    return Some(ResolvedVehicleAlias {
                        target,
                        source: AliasMatchSource::CanonicalVehicleNumber,
                        is_previous: false,
                    });
                }
            }
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RankedEntry<T> {
    rank: (Option<DateTime<Utc>>, u64, i32),
    value: T,
    known_vids: Vec<String>,
}

type LatestNumberEntry = RankedEntry<String>;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RawHistoryLatestRecord {
    db_ids: Vec<i32>,
    norms: Vec<String>,
    canons: Vec<String>,
    raw_entry: LatestNumberEntry,
}

#[derive(Debug, Clone)]
pub struct VehicleHistoryCurrentTagsIndex {
    by_db_id: FxHashMap<i32, RankedEntry<Vec<String>>>,
    by_vehicle_id: FxHashMap<String, RankedEntry<Vec<String>>>,
    by_norm_number: FxHashMap<String, Vec<RankedEntry<Vec<String>>>>,
    by_canonical_number: FxHashMap<String, Vec<RankedEntry<Vec<String>>>>,
}

impl Default for VehicleHistoryCurrentTagsIndex {
    fn default() -> Self {
        Self {
            by_db_id: FxHashMap::default(),
            by_vehicle_id: FxHashMap::default(),
            by_norm_number: FxHashMap::default(),
            by_canonical_number: FxHashMap::default(),
        }
    }
}

/// Read-only index mapping vehicle DB IDs, vehicle IDs, and historical/canonical plates
/// to the latest recorded vehicle number from `VehicleHistoryResource`.
#[derive(Debug, Clone, Default)]
pub struct VehicleHistoryLatestNumberIndex {
    by_db_id: FxHashMap<i32, LatestNumberEntry>,
    by_vehicle_id: FxHashMap<String, LatestNumberEntry>,
    by_norm_number: FxHashMap<String, Vec<LatestNumberEntry>>,
    by_canonical_number: FxHashMap<String, Vec<LatestNumberEntry>>,
    records_by_hid: FxHashMap<i32, RawHistoryLatestRecord>,
    hids_by_db_id: FxHashMap<i32, Vec<i32>>,
    hids_by_vid: FxHashMap<String, Vec<i32>>,
    hids_by_norm: FxHashMap<String, Vec<i32>>,
    hids_by_canon: FxHashMap<String, Vec<i32>>,
    hids_by_target_plate: FxHashMap<String, Vec<i32>>,
    next_anon_hid: i32,
}

fn non_empty_trimmed(val: Option<&str>) -> Option<String> {
    val.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn raw_json_node_vehicle_number(node: &serde_json::Map<String, Value>) -> Option<String> {
    non_empty_trimmed(
        node.get("vehicleNumber")
            .or_else(|| node.get("VehicleNumber"))
            .and_then(Value::as_str),
    )
    .or_else(|| node.get("snapshot").and_then(extract_raw_vehicle_number))
    .or_else(|| {
        non_empty_trimmed(
            node.get("canonicalVehicleNumber")
                .or_else(|| node.get("normalizedVehicleNumber"))
                .and_then(Value::as_str),
        )
    })
}

fn parse_utc_timestamp(raw: Option<&str>) -> Option<DateTime<Utc>> {
    non_empty_trimmed(raw)
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

pub fn extract_current_vehicle_number_field(inner: &Value) -> Option<String> {
    non_empty_trimmed(
        inner
            .get("currentVehicleNumber")
            .or_else(|| inner.get("CurrentVehicleNumber"))
            .and_then(Value::as_str),
    )
}

pub fn pick_preferred_display_vehicle_number(
    from_history: Option<&str>,
    from_resource_current: Option<&str>,
    raw_vehicle_number: Option<&str>,
) -> Option<String> {
    let hist = non_empty_trimmed(from_history);
    let curr = non_empty_trimmed(from_resource_current);
    let raw = non_empty_trimmed(raw_vehicle_number);

    match (hist, curr) {
        (Some(h), Some(c)) => {
            if raw.as_deref() == Some(h.as_str()) {
                Some(h)
            } else {
                // Prefer history when raw still disagrees with history; fall back to curr only if hist is empty.
                let _ = c;
                Some(h)
            }
        }
        (Some(h), None) => Some(h),
        (None, Some(c)) => Some(c),
        (None, None) => None,
    }
}

fn extract_latest_vehicle_number_and_rank(
    res: &DatabaseResource,
) -> Option<(String, (Option<DateTime<Utc>>, u64, i32))> {
    let inner = res.inner_content.as_ref()?;
    let res_id = res.id.unwrap_or(0);
    let top_level_current = extract_current_vehicle_number_field(inner);

    let mut latest = top_level_current;
    let mut first_any = None;
    let mut first_non_delete = None;
    let mut head_ts = None;
    let mut head_seq = None;

    let mut cursor = inner.get("head");
    let mut is_head = true;
    while let Some(Value::Object(node)) = cursor {
        if is_head {
            head_ts = parse_utc_timestamp(node.get("timestamp").and_then(Value::as_str));
            head_seq = node.get("sequence").and_then(Value::as_u64);
            is_head = false;
            if latest.is_some() {
                break;
            }
        }
        if let Some(num) = raw_json_node_vehicle_number(node) {
            if first_any.is_none() {
                first_any = Some(num.clone());
            }
            let is_delete = node
                .get("changeType")
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("DELETE"));
            if !is_delete {
                first_non_delete = Some(num);
                break;
            }
        }
        cursor = node.get("next");
    }

    if latest.is_none() {
        latest = first_non_delete.or(first_any);
    }
    let latest_num = latest?;
    let seq = head_seq.unwrap_or_else(|| {
        inner
            .get("nodeCount")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    });

    Some((latest_num, (head_ts, seq, res_id)))
}

fn insert_best_entry<K: Eq + std::hash::Hash, T: Clone>(
    map: &mut FxHashMap<K, RankedEntry<T>>,
    key: K,
    candidate: &RankedEntry<T>,
    overwrite_same_rank: bool,
) {
    match map.get_mut(&key) {
        Some(existing)
            if if overwrite_same_rank {
                existing.rank > candidate.rank
            } else {
                existing.rank >= candidate.rank
            } => {}
        Some(existing) => *existing = candidate.clone(),
        None => {
            map.insert(key, candidate.clone());
        }
    }
}

fn pick_higher_rank<'a, T>(
    best: &mut Option<&'a RankedEntry<T>>,
    candidate: Option<&'a RankedEntry<T>>,
) {
    if let Some(cand) = candidate {
        if best.is_none_or(|cur| cand.rank > cur.rank) {
            *best = Some(cand);
        }
    }
}

fn extract_current_tags_and_rank(
    res: &DatabaseResource,
) -> Option<(Vec<String>, (Option<DateTime<Utc>>, u64, i32))> {
    let inner = res.inner_content.as_ref()?;
    let res_id = res.id.unwrap_or(0);

    let mut tags = Vec::new();
    let arr_opt = inner
        .get("currentTags")
        .and_then(Value::as_array)
        .or_else(|| {
            inner
                .get("head")
                .and_then(|h| h.get("tags"))
                .and_then(Value::as_array)
        });
    if let Some(arr) = arr_opt {
        for v in arr {
            if let Some(s) = v.as_str() {
                push_unique_str(&mut tags, s);
            }
        }
    }
    let head_obj = inner.get("head").and_then(Value::as_object);
    let head_ts = head_obj
        .and_then(|h| h.get("timestamp").and_then(Value::as_str))
        .and_then(|s| parse_utc_timestamp(Some(s)));
    let seq = head_obj
        .and_then(|h| h.get("sequence").and_then(Value::as_u64))
        .or_else(|| inner.get("nodeCount").and_then(Value::as_u64))
        .unwrap_or(0);
    Some((tags, (head_ts, seq, res_id)))
}

fn collect_history_index_keys(
    inner: &Value,
    extra_plate: Option<&str>,
) -> (Vec<i32>, Vec<String>, Vec<String>, Vec<String>) {
    let (db_ids, vids, mut norm_nums, mut canonical_keys) =
        extract_all_identifiers_and_canon_from_history(inner);
    if let Some(p) = extra_plate {
        let ascii = ascii_digits_cow(p);
        if let Some(n) = normalize_vehicle_number_cow(ascii.as_ref()) {
            push_unique_str(&mut norm_nums, n.as_ref());
        }
        let mut stack = [0u8; 32];
        if let Some(c) = narayani_plate::canonical_normalized_key_stack(ascii.as_ref(), &mut stack) {
            push_unique_str(&mut canonical_keys, c);
        }
    }
    (db_ids, vids, norm_nums, canonical_keys)
}

#[inline]
fn known_vids_compatible(a: &[String], b: &[String]) -> bool {
    a.is_empty() || b.is_empty() || a.iter().any(|va| b.iter().any(|vb| vb == va))
}

fn insert_best_plate_entry<T: Clone>(
    map: &mut FxHashMap<String, Vec<RankedEntry<T>>>,
    key: String,
    candidate: &RankedEntry<T>,
    overwrite_same_rank: bool,
) {
    let entries = map.entry(key).or_default();
    if let Some(existing) = entries.iter_mut().find(|e| {
        if e.known_vids.is_empty() && candidate.known_vids.is_empty() {
            true
        } else if e.known_vids.is_empty() || candidate.known_vids.is_empty() {
            false
        } else {
            e.known_vids == candidate.known_vids
                || e.known_vids
                    .iter()
                    .any(|kv| candidate.known_vids.iter().any(|cv| cv == kv))
        }
    }) {
        let keep_existing = if overwrite_same_rank {
            existing.rank > candidate.rank
        } else {
            existing.rank >= candidate.rank
        };
        if !keep_existing {
            *existing = candidate.clone();
        }
    } else {
        entries.push(candidate.clone());
    }
}

fn insert_indexed_entry_collect<T: Clone>(
    by_db_id: &mut FxHashMap<i32, RankedEntry<T>>,
    by_vehicle_id: &mut FxHashMap<String, RankedEntry<T>>,
    by_norm_number: &mut FxHashMap<String, Vec<RankedEntry<T>>>,
    by_canonical_number: &mut FxHashMap<String, Vec<RankedEntry<T>>>,
    inner: &Value,
    extra_plate: Option<&str>,
    entry: &RankedEntry<T>,
    overwrite_same_rank: bool,
) -> (Vec<i32>, Vec<String>, Vec<String>, Vec<String>) {
    let (db_ids, vids, norm_nums, canonical_keys) = collect_history_index_keys(inner, extra_plate);
    for &id in &db_ids {
        insert_best_entry(by_db_id, id, entry, overwrite_same_rank);
    }
    let mut vids_lc = Vec::with_capacity(vids.len());
    for vid in &vids {
        let ascii = ascii_digits_cow(vid.trim());
        let key = ascii.to_ascii_lowercase();
        if !key.is_empty() {
            insert_best_entry(by_vehicle_id, key.clone(), entry, overwrite_same_rank);
            vids_lc.push(key);
        }
    }
    let mut clean_norms = Vec::with_capacity(norm_nums.len());
    for norm in norm_nums {
        let key = norm.trim();
        if !key.is_empty() {
            let owned = if key.len() == norm.len() {
                norm
            } else {
                key.to_string()
            };
            insert_best_plate_entry(by_norm_number, owned.clone(), entry, overwrite_same_rank);
            clean_norms.push(owned);
        }
    }
    let mut clean_canons = Vec::with_capacity(canonical_keys.len());
    for canon in canonical_keys {
        let key = canon.trim();
        if !key.is_empty() {
            let owned = if key.len() == canon.len() {
                canon
            } else {
                key.to_string()
            };
            insert_best_plate_entry(by_canonical_number, owned.clone(), entry, overwrite_same_rank);
            clean_canons.push(owned);
        }
    }
    (db_ids, vids_lc, clean_norms, clean_canons)
}

fn insert_indexed_entry<T: Clone>(
    by_db_id: &mut FxHashMap<i32, RankedEntry<T>>,
    by_vehicle_id: &mut FxHashMap<String, RankedEntry<T>>,
    by_norm_number: &mut FxHashMap<String, Vec<RankedEntry<T>>>,
    by_canonical_number: &mut FxHashMap<String, Vec<RankedEntry<T>>>,
    inner: &Value,
    extra_plate: Option<&str>,
    entry: &RankedEntry<T>,
    overwrite_same_rank: bool,
) {
    let _ = insert_indexed_entry_collect(
        by_db_id,
        by_vehicle_id,
        by_norm_number,
        by_canonical_number,
        inner,
        extra_plate,
        entry,
        overwrite_same_rank,
    );
}

fn lookup_best_ranked<'a, T>(
    by_db_id: &'a FxHashMap<i32, RankedEntry<T>>,
    by_vehicle_id: &'a FxHashMap<String, RankedEntry<T>>,
    by_norm_number: &'a FxHashMap<String, Vec<RankedEntry<T>>>,
    by_canonical_number: &'a FxHashMap<String, Vec<RankedEntry<T>>>,
    db_id: Option<i32>,
    vehicle_id: Option<&str>,
    vehicle_number: Option<&str>,
) -> Option<&'a RankedEntry<T>> {
    let mut best: Option<&RankedEntry<T>> = None;
    if let Some(id) = db_id {
        pick_higher_rank(&mut best, by_db_id.get(&id));
    }
    let req_vid_lc = vehicle_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| ascii_digits_cow(s).to_ascii_lowercase());
    if let Some(ref vid_key) = req_vid_lc {
        let by_vid = by_vehicle_id.get(vid_key.as_str());
        if by_vid.is_some() {
            pick_higher_rank(&mut best, by_vid);
        } else if db_id.is_none() {
            if let Ok(parsed_db_id) = vid_key.parse::<i32>() {
                pick_higher_rank(&mut best, by_db_id.get(&parsed_db_id));
            }
        }
    }
    let plate_entry_compatible = |entry: &RankedEntry<T>| -> bool {
        let Some(ref rv) = req_vid_lc else {
            return true;
        };
        if entry.known_vids.is_empty() {
            return true;
        }
        entry.known_vids.iter().any(|kv| kv == rv)
    };
    if let Some(raw_num) = vehicle_number.map(str::trim).filter(|s| !s.is_empty()) {
        let ascii_num = ascii_digits_cow(raw_num);
        if let Some(norm) = normalize_vehicle_number_cow(ascii_num.as_ref()) {
            if let Some(entries) = by_norm_number.get(norm.as_ref()) {
                for e in entries {
                    if plate_entry_compatible(e) {
                        pick_higher_rank(&mut best, Some(e));
                    }
                }
            }
        }
        let mut stack = [0u8; 32];
        if let Some(canon) = narayani_plate::canonical_normalized_key_stack(ascii_num.as_ref(), &mut stack) {
            if let Some(entries) = by_canonical_number.get(canon) {
                for e in entries {
                    if plate_entry_compatible(e) {
                        pick_higher_rank(&mut best, Some(e));
                    }
                }
            }
        }
    }
    best
}

impl VehicleHistoryCurrentTagsIndex {
    pub fn build<'a, I>(histories: I) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut idx = Self::default();
        for res in histories {
            idx.upsert_history_resource(res);
        }
        idx
    }

    pub fn upsert_history_resource(&mut self, res: &DatabaseResource) {
        let Some(inner) = res.inner_content.as_ref() else {
            return;
        };
        let Some((tags, rank)) = extract_current_tags_and_rank(res) else {
            return;
        };
        let (_, raw_vids, _, _) = collect_history_index_keys(inner, None);
        let known_vids: Vec<String> = raw_vids
            .into_iter()
            .map(|v| ascii_digits_cow(v.trim()).to_ascii_lowercase())
            .filter(|v| !v.is_empty())
            .collect();
        let entry = RankedEntry {
            rank,
            value: tags,
            known_vids,
        };
        insert_indexed_entry(
            &mut self.by_db_id,
            &mut self.by_vehicle_id,
            &mut self.by_norm_number,
            &mut self.by_canonical_number,
            inner,
            None,
            &entry,
            true,
        );
    }

    pub fn resolve_history_current_tags(
        &self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
    ) -> Option<Vec<String>> {
        lookup_best_ranked(
            &self.by_db_id,
            &self.by_vehicle_id,
            &self.by_norm_number,
            &self.by_canonical_number,
            db_id,
            vehicle_id,
            vehicle_number,
        )
        .map(|e| e.value.clone())
    }

    pub fn resolve_current_tags(
        &self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
        fallback_inner: Option<&Value>,
    ) -> Vec<String> {
        self.resolve_history_current_tags(db_id, vehicle_id, vehicle_number)
            .unwrap_or_else(|| fallback_inner.map(extract_vehicle_tags).unwrap_or_default())
    }
}

impl VehicleHistoryLatestNumberIndex {
    fn push_hid_ref<K: Eq + std::hash::Hash>(map: &mut FxHashMap<K, Vec<i32>>, key: K, hid: i32) {
        let vec = map.entry(key).or_default();
        if !vec.contains(&hid) {
            vec.push(hid);
        }
    }

    fn remove_hid_ref<K: Eq + std::hash::Hash>(
        map: &mut FxHashMap<K, Vec<i32>>,
        key: &K,
        hid: i32,
    ) {
        if let Some(vec) = map.get_mut(key) {
            vec.retain(|&id| id != hid);
            if vec.is_empty() {
                map.remove(key);
            }
        }
    }

    fn extract_raw_record(res: &DatabaseResource) -> Option<RawHistoryLatestRecord> {
        let inner = res.inner_content.as_ref()?;
        let (latest_num, rank) = extract_latest_vehicle_number_and_rank(res)?;
        let (db_ids, raw_vids, raw_norms, raw_canons) =
            collect_history_index_keys(inner, Some(&latest_num));
        let mut known_vids = Vec::with_capacity(raw_vids.len());
        for vid in raw_vids {
            let ascii = ascii_digits_cow(vid.trim());
            let key = ascii.to_ascii_lowercase();
            if !key.is_empty() && !known_vids.contains(&key) {
                known_vids.push(key);
            }
        }
        let mut norms = Vec::with_capacity(raw_norms.len());
        for norm in raw_norms {
            let key = norm.trim();
            if !key.is_empty() {
                let owned = if key.len() == norm.len() {
                    norm
                } else {
                    key.to_string()
                };
                if !norms.contains(&owned) {
                    norms.push(owned);
                }
            }
        }
        let mut canons = Vec::with_capacity(raw_canons.len());
        for canon in raw_canons {
            let key = canon.trim();
            if !key.is_empty() {
                let owned = if key.len() == canon.len() {
                    canon
                } else {
                    key.to_string()
                };
                if !canons.contains(&owned) {
                    canons.push(owned);
                }
            }
        }
        Some(RawHistoryLatestRecord {
            db_ids,
            norms,
            canons,
            raw_entry: LatestNumberEntry {
                rank,
                value: latest_num,
                known_vids,
            },
        })
    }

    fn link_record_hids(&mut self, hid: i32, rec: &RawHistoryLatestRecord) {
        for &did in &rec.db_ids {
            Self::push_hid_ref(&mut self.hids_by_db_id, did, hid);
        }
        for vid in &rec.raw_entry.known_vids {
            Self::push_hid_ref(&mut self.hids_by_vid, vid.clone(), hid);
        }
        for nk in &rec.norms {
            Self::push_hid_ref(&mut self.hids_by_norm, nk.clone(), hid);
        }
        for ck in &rec.canons {
            Self::push_hid_ref(&mut self.hids_by_canon, ck.clone(), hid);
        }
        if let Some(norm) = normalize_vehicle_number_cow(&rec.raw_entry.value) {
            Self::push_hid_ref(&mut self.hids_by_target_plate, norm.into_owned(), hid);
        }
        let mut stack = [0u8; 32];
        if let Some(canon) =
            narayani_plate::canonical_normalized_key_stack(&rec.raw_entry.value, &mut stack)
        {
            Self::push_hid_ref(&mut self.hids_by_target_plate, canon.to_owned(), hid);
        }
    }

    fn unlink_record_hids(&mut self, hid: i32, rec: &RawHistoryLatestRecord) {
        for &did in &rec.db_ids {
            Self::remove_hid_ref(&mut self.hids_by_db_id, &did, hid);
        }
        for vid in &rec.raw_entry.known_vids {
            Self::remove_hid_ref(&mut self.hids_by_vid, vid, hid);
        }
        for nk in &rec.norms {
            Self::remove_hid_ref(&mut self.hids_by_norm, nk, hid);
        }
        for ck in &rec.canons {
            Self::remove_hid_ref(&mut self.hids_by_canon, ck, hid);
        }
        if let Some(norm) = normalize_vehicle_number_cow(&rec.raw_entry.value) {
            Self::remove_hid_ref(&mut self.hids_by_target_plate, &norm.into_owned(), hid);
        }
        let mut stack = [0u8; 32];
        if let Some(canon) =
            narayani_plate::canonical_normalized_key_stack(&rec.raw_entry.value, &mut stack)
        {
            Self::remove_hid_ref(&mut self.hids_by_target_plate, &canon.to_owned(), hid);
        }
    }

    pub fn build<'a, I>(histories: I) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut idx = Self::default();

        for res in histories {
            let Some(rec) = Self::extract_raw_record(res) else {
                continue;
            };
            let hid = match res.id.filter(|&id| id > 0) {
                Some(id) => id,
                None => {
                    idx.next_anon_hid -= 1;
                    idx.next_anon_hid
                }
            };
            for &did in &rec.db_ids {
                insert_best_entry(&mut idx.by_db_id, did, &rec.raw_entry, false);
            }
            for vid in &rec.raw_entry.known_vids {
                insert_best_entry(&mut idx.by_vehicle_id, vid.clone(), &rec.raw_entry, false);
            }
            for nk in &rec.norms {
                insert_best_plate_entry(&mut idx.by_norm_number, nk.clone(), &rec.raw_entry, false);
            }
            for ck in &rec.canons {
                insert_best_plate_entry(
                    &mut idx.by_canonical_number,
                    ck.clone(),
                    &rec.raw_entry,
                    false,
                );
            }
            idx.link_record_hids(hid, &rec);
            idx.records_by_hid.insert(hid, rec);
        }

        idx.flatten_transitive_hops();
        idx
    }

    pub fn upsert_history_resource(&mut self, res: &DatabaseResource) {
        let new_rec_opt = Self::extract_raw_record(res);
        let (hid, old_rec_opt) = if let Some(explicit_hid) = res.id.filter(|&id| id > 0) {
            if let Some(existing) = self.records_by_hid.get(&explicit_hid) {
                if new_rec_opt.as_ref() == Some(existing) {
                    return;
                }
            }
            let old = self.records_by_hid.remove(&explicit_hid);
            if let Some(ref old_rec) = old {
                self.unlink_record_hids(explicit_hid, old_rec);
            }
            (explicit_hid, old)
        } else {
            if new_rec_opt.is_none() {
                return;
            }
            self.next_anon_hid -= 1;
            (self.next_anon_hid, None)
        };

        let has_new = new_rec_opt.is_some();
        if let Some(new_rec) = new_rec_opt {
            self.link_record_hids(hid, &new_rec);
            self.records_by_hid.insert(hid, new_rec);
        }
        if old_rec_opt.is_none() && !has_new {
            return;
        }

        self.recompute_and_flatten_component(old_rec_opt.as_ref(), has_new.then_some(hid));
    }

    fn recompute_and_flatten_component(
        &mut self,
        old_rec: Option<&RawHistoryLatestRecord>,
        new_hid: Option<i32>,
    ) {
        let mut affected_db_ids: FxHashSet<i32> = FxHashSet::default();
        let mut affected_vids: FxHashSet<String> = FxHashSet::default();
        let mut affected_norms: FxHashSet<String> = FxHashSet::default();
        let mut affected_canons: FxHashSet<String> = FxHashSet::default();
        let mut visited_plates: FxHashSet<String> = FxHashSet::default();
        let mut visited_hids: FxHashSet<i32> = FxHashSet::default();
        let mut hid_queue: Vec<i32> = Vec::new();

        let enqueue_plate = |plate: &str,
                             visited_plates: &mut FxHashSet<String>,
                             visited_hids: &mut FxHashSet<i32>,
                             hid_queue: &mut Vec<i32>,
                             hids_by_norm: &FxHashMap<String, Vec<i32>>,
                             hids_by_canon: &FxHashMap<String, Vec<i32>>,
                             hids_by_target_plate: &FxHashMap<String, Vec<i32>>| {
            if !visited_plates.insert(plate.to_owned()) {
                return;
            }
            for map in [hids_by_norm, hids_by_canon, hids_by_target_plate] {
                if let Some(hids) = map.get(plate) {
                    for &h in hids {
                        if visited_hids.insert(h) {
                            hid_queue.push(h);
                        }
                    }
                }
            }
        };

        let new_rec = new_hid.and_then(|h| self.records_by_hid.get(&h));
        for seed in old_rec.into_iter().chain(new_rec) {
            for &did in &seed.db_ids {
                if affected_db_ids.insert(did) {
                    if let Some(hids) = self.hids_by_db_id.get(&did) {
                        for &h in hids {
                            if visited_hids.insert(h) {
                                hid_queue.push(h);
                            }
                        }
                    }
                }
            }
            for vid in &seed.raw_entry.known_vids {
                if affected_vids.insert(vid.clone()) {
                    if let Some(hids) = self.hids_by_vid.get(vid.as_str()) {
                        for &h in hids {
                            if visited_hids.insert(h) {
                                hid_queue.push(h);
                            }
                        }
                    }
                }
            }
            for nk in &seed.norms {
                affected_norms.insert(nk.clone());
                enqueue_plate(
                    nk,
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
            for ck in &seed.canons {
                affected_canons.insert(ck.clone());
                enqueue_plate(
                    ck,
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
            if let Some(norm) = normalize_vehicle_number_cow(&seed.raw_entry.value) {
                enqueue_plate(
                    norm.as_ref(),
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
            let mut stack = [0u8; 32];
            if let Some(canon) =
                narayani_plate::canonical_normalized_key_stack(&seed.raw_entry.value, &mut stack)
            {
                enqueue_plate(
                    canon,
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
        }

        // Expand across the entire undirected connected component (both upstream and downstream).
        while let Some(cur_hid) = hid_queue.pop() {
            let Some(rec) = self.records_by_hid.get(&cur_hid) else {
                continue;
            };
            for &did in &rec.db_ids {
                if affected_db_ids.insert(did) {
                    if let Some(hids) = self.hids_by_db_id.get(&did) {
                        for &h in hids {
                            if visited_hids.insert(h) {
                                hid_queue.push(h);
                            }
                        }
                    }
                }
            }
            for vid in &rec.raw_entry.known_vids {
                if affected_vids.insert(vid.clone()) {
                    if let Some(hids) = self.hids_by_vid.get(vid.as_str()) {
                        for &h in hids {
                            if visited_hids.insert(h) {
                                hid_queue.push(h);
                            }
                        }
                    }
                }
            }
            for nk in &rec.norms {
                affected_norms.insert(nk.clone());
                enqueue_plate(
                    nk,
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
            for ck in &rec.canons {
                affected_canons.insert(ck.clone());
                enqueue_plate(
                    ck,
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
            if let Some(norm) = normalize_vehicle_number_cow(&rec.raw_entry.value) {
                enqueue_plate(
                    norm.as_ref(),
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
            let mut stack = [0u8; 32];
            if let Some(canon) =
                narayani_plate::canonical_normalized_key_stack(&rec.raw_entry.value, &mut stack)
            {
                enqueue_plate(
                    canon,
                    &mut visited_plates,
                    &mut visited_hids,
                    &mut hid_queue,
                    &self.hids_by_norm,
                    &self.hids_by_canon,
                    &self.hids_by_target_plate,
                );
            }
        }

        // Step 1: Evict stale entries and rebuild unflattened raw edges for every affected key.
        for &did in &affected_db_ids {
            self.by_db_id.remove(&did);
            if let Some(hids) = self.hids_by_db_id.get(&did) {
                for &h in hids {
                    if let Some(rec) = self.records_by_hid.get(&h) {
                        insert_best_entry(&mut self.by_db_id, did, &rec.raw_entry, false);
                    }
                }
            }
        }
        for vid in &affected_vids {
            self.by_vehicle_id.remove(vid.as_str());
            if let Some(hids) = self.hids_by_vid.get(vid.as_str()) {
                for &h in hids {
                    if let Some(rec) = self.records_by_hid.get(&h) {
                        insert_best_entry(&mut self.by_vehicle_id, vid.clone(), &rec.raw_entry, false);
                    }
                }
            }
        }
        for nk in &affected_norms {
            self.by_norm_number.remove(nk.as_str());
            if let Some(hids) = self.hids_by_norm.get(nk.as_str()) {
                for &h in hids {
                    if let Some(rec) = self.records_by_hid.get(&h) {
                        insert_best_plate_entry(
                            &mut self.by_norm_number,
                            nk.clone(),
                            &rec.raw_entry,
                            false,
                        );
                    }
                }
            }
        }
        for ck in &affected_canons {
            self.by_canonical_number.remove(ck.as_str());
            if let Some(hids) = self.hids_by_canon.get(ck.as_str()) {
                for &h in hids {
                    if let Some(rec) = self.records_by_hid.get(&h) {
                        insert_best_plate_entry(
                            &mut self.by_canonical_number,
                            ck.clone(),
                            &rec.raw_entry,
                            false,
                        );
                    }
                }
            }
        }

        // Step 2: Resolve transitive hops from the fresh raw edges across the affected component.
        let mut db_updates: Vec<(i32, String)> = Vec::new();
        for &did in &affected_db_ids {
            if let Some(entry) = self.by_db_id.get(&did) {
                if let Some(resolved) = Self::resolve_chain_target(
                    &self.by_norm_number,
                    &self.by_canonical_number,
                    entry,
                ) {
                    db_updates.push((did, resolved.to_string()));
                }
            }
        }
        let mut vid_updates: Vec<(String, String)> = Vec::new();
        for vid in &affected_vids {
            if let Some(entry) = self.by_vehicle_id.get(vid.as_str()) {
                if let Some(resolved) = Self::resolve_chain_target(
                    &self.by_norm_number,
                    &self.by_canonical_number,
                    entry,
                ) {
                    vid_updates.push((vid.clone(), resolved.to_string()));
                }
            }
        }
        let mut norm_updates: Vec<(String, usize, String)> = Vec::new();
        for k in &affected_norms {
            if let Some(entries) = self.by_norm_number.get(k.as_str()) {
                for (i, entry) in entries.iter().enumerate() {
                    if let Some(resolved) = Self::resolve_chain_target(
                        &self.by_norm_number,
                        &self.by_canonical_number,
                        entry,
                    ) {
                        norm_updates.push((k.clone(), i, resolved.to_string()));
                    }
                }
            }
        }
        let mut canon_updates: Vec<(String, usize, String)> = Vec::new();
        for k in &affected_canons {
            if let Some(entries) = self.by_canonical_number.get(k.as_str()) {
                for (i, entry) in entries.iter().enumerate() {
                    if let Some(resolved) = Self::resolve_chain_target(
                        &self.by_norm_number,
                        &self.by_canonical_number,
                        entry,
                    ) {
                        canon_updates.push((k.clone(), i, resolved.to_string()));
                    }
                }
            }
        }

        for (did, val) in db_updates {
            if let Some(e) = self.by_db_id.get_mut(&did) {
                e.value = val;
            }
        }
        for (vid, val) in vid_updates {
            if let Some(e) = self.by_vehicle_id.get_mut(vid.as_str()) {
                e.value = val;
            }
        }
        for (k, i, val) in norm_updates {
            if let Some(e) = self.by_norm_number.get_mut(&k).and_then(|v| v.get_mut(i)) {
                e.value = val;
            }
        }
        for (k, i, val) in canon_updates {
            if let Some(e) = self
                .by_canonical_number
                .get_mut(&k)
                .and_then(|v| v.get_mut(i))
            {
                e.value = val;
            }
        }
    }

    /// Collects `(db_ids, vids_lower, plates_norm_or_canon)` whose resolved latest plate
    /// satisfies `pred`, allowing callers to probe `VehicleReadIndex` in O(1) instead of
    /// scanning every vehicle.
    pub fn collect_matching_keys_for_query<F>(
        &self,
        mut pred: F,
    ) -> (Vec<i32>, Vec<String>, Vec<String>)
    where
        F: FnMut(&str) -> bool,
    {
        let mut db_ids = Vec::new();
        let mut vids = Vec::new();
        let mut plates = Vec::new();
        for (&did, entry) in &self.by_db_id {
            if pred(&entry.value) {
                db_ids.push(did);
            }
        }
        for (vid, entry) in &self.by_vehicle_id {
            if pred(&entry.value) {
                vids.push(vid.clone());
            }
        }
        for (norm, entries) in &self.by_norm_number {
            if entries.iter().any(|entry| pred(&entry.value)) {
                plates.push(norm.clone());
            }
        }
        for (canon, entries) in &self.by_canonical_number {
            if entries.iter().any(|entry| pred(&entry.value)) {
                plates.push(canon.clone());
            }
        }
        (db_ids, vids, plates)
    }

    fn resolve_chain_target<'a>(
        by_norm_number: &'a FxHashMap<String, Vec<LatestNumberEntry>>,
        by_canonical_number: &'a FxHashMap<String, Vec<LatestNumberEntry>>,
        start: &'a LatestNumberEntry,
    ) -> Option<&'a str> {
        let mut current = start;
        let mut visited: Vec<String> = Vec::new();

        for step in 0..8 {
            let mut next_best: Option<&LatestNumberEntry> = None;
            if let Some(norm) = normalize_vehicle_number_cow(&current.value) {
                if let Some(entries) = by_norm_number.get(norm.as_ref()) {
                    for cand in entries {
                        if known_vids_compatible(&current.known_vids, &cand.known_vids) {
                            pick_higher_rank(&mut next_best, Some(cand));
                        }
                    }
                }
            }
            let mut stack = [0u8; 32];
            if let Some(canon) = narayani_plate::canonical_normalized_key_stack(&current.value, &mut stack) {
                if let Some(entries) = by_canonical_number.get(canon) {
                    for cand in entries {
                        if known_vids_compatible(&current.known_vids, &cand.known_vids) {
                            pick_higher_rank(&mut next_best, Some(cand));
                        }
                    }
                }
            }
            let Some(cand) = next_best else {
                break;
            };
            if cand.rank < current.rank {
                break;
            }
            // Item 9: Do not transitively hop across chains belonging to disjoint VehicleIds.
            if !known_vids_compatible(&current.known_vids, &cand.known_vids) {
                break;
            }
            let cand_norm = normalize_vehicle_number(&cand.value)
                .unwrap_or_else(|| cand.value.trim().to_ascii_uppercase());
            if step == 0 {
                let start_norm = normalize_vehicle_number(&current.value)
                    .unwrap_or_else(|| current.value.trim().to_ascii_uppercase());
                if cand_norm == start_norm {
                    break;
                }
                visited.push(start_norm);
            }
            if visited.iter().any(|v| v == &cand_norm) {
                break;
            }
            visited.push(cand_norm);
            current = cand;
        }

        if std::ptr::eq(current, start) {
            None
        } else {
            Some(current.value.as_str())
        }
    }

    fn flatten_transitive_hops(&mut self) {
        if self.by_norm_number.is_empty() && self.by_canonical_number.is_empty() {
            return;
        }
        for entry in self.by_db_id.values_mut() {
            if let Some(resolved) =
                Self::resolve_chain_target(&self.by_norm_number, &self.by_canonical_number, entry)
            {
                entry.value = resolved.to_string();
            }
        }
        for entry in self.by_vehicle_id.values_mut() {
            if let Some(resolved) =
                Self::resolve_chain_target(&self.by_norm_number, &self.by_canonical_number, entry)
            {
                entry.value = resolved.to_string();
            }
        }
        let mut norm_updates: Vec<(String, usize, String)> = Vec::new();
        for (k, entries) in &self.by_norm_number {
            for (i, entry) in entries.iter().enumerate() {
                if let Some(resolved) = Self::resolve_chain_target(
                    &self.by_norm_number,
                    &self.by_canonical_number,
                    entry,
                ) {
                    norm_updates.push((k.clone(), i, resolved.to_string()));
                }
            }
        }
        let mut canon_updates: Vec<(String, usize, String)> = Vec::new();
        for (k, entries) in &self.by_canonical_number {
            for (i, entry) in entries.iter().enumerate() {
                if let Some(resolved) = Self::resolve_chain_target(
                    &self.by_norm_number,
                    &self.by_canonical_number,
                    entry,
                ) {
                    canon_updates.push((k.clone(), i, resolved.to_string()));
                }
            }
        }
        for (k, i, val) in norm_updates {
            if let Some(e) = self.by_norm_number.get_mut(&k).and_then(|v| v.get_mut(i)) {
                e.value = val;
            }
        }
        for (k, i, val) in canon_updates {
            if let Some(e) = self
                .by_canonical_number
                .get_mut(&k)
                .and_then(|v| v.get_mut(i))
            {
                e.value = val;
            }
        }
    }

    #[inline]
    pub fn resolve_latest_vehicle_number(
        &self,
        db_id: Option<i32>,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
    ) -> Option<&str> {
        lookup_best_ranked(
            &self.by_db_id,
            &self.by_vehicle_id,
            &self.by_norm_number,
            &self.by_canonical_number,
            db_id,
            vehicle_id,
            vehicle_number,
        )
        .map(|e| e.value.as_str())
    }
}

fn write_latest_vehicle_number_fields(
    map: &mut serde_json::Map<String, Value>,
    latest: String,
    insert_if_missing: bool,
) {
    let has_pascal = map.contains_key("VehicleNumber");
    let has_camel = map.contains_key("vehicleNumber");
    if has_pascal {
        map.insert("VehicleNumber".to_string(), Value::String(latest.clone()));
    }
    if has_camel {
        map.insert("vehicleNumber".to_string(), Value::String(latest.clone()));
    }
    if insert_if_missing && !has_pascal && !has_camel {
        let key = if map.contains_key("VehicleId") || map.contains_key("NormalizedVehicleNumber") {
            "VehicleNumber"
        } else {
            "vehicleNumber"
        };
        map.insert(key.to_string(), Value::String(latest.clone()));
    }

    let norm_val = normalize_vehicle_number(&latest).unwrap_or(latest);
    if map.contains_key("NormalizedVehicleNumber") {
        map.insert(
            "NormalizedVehicleNumber".to_string(),
            Value::String(norm_val.clone()),
        );
    }
    if map.contains_key("normalizedVehicleNumber") {
        map.insert(
            "normalizedVehicleNumber".to_string(),
            Value::String(norm_val),
        );
    }
}

pub fn apply_latest_vehicle_number_to_vehicle_value(
    inner: &mut Value,
    db_id: Option<i32>,
    is_member: bool,
    index: &VehicleHistoryLatestNumberIndex,
) -> bool {
    let latest = {
        let vehicle_id = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
            .or_else(|| {
                if is_member {
                    None
                } else {
                    extract_string_or_int(inner.get("id"))
                }
            });
        let vehicle_number = extract_raw_vehicle_number(inner);
        let from_history = index.resolve_latest_vehicle_number(
            db_id,
            vehicle_id.as_deref(),
            vehicle_number.as_deref(),
        );
        let from_resource_current = extract_current_vehicle_number_field(inner);

        let Some(resolved) = pick_preferred_display_vehicle_number(
            from_history,
            from_resource_current.as_deref(),
            vehicle_number.as_deref(),
        ) else {
            return false;
        };
        resolved
    };

    let Some(map) = inner.as_object_mut() else {
        return false;
    };
    write_latest_vehicle_number_fields(map, latest, true);
    true
}

pub fn apply_latest_vehicle_number_to_resource(
    res: &mut DatabaseResource,
    index: &VehicleHistoryLatestNumberIndex,
) -> bool {
    let is_member = res.resource_name == Some(ResourceName::MemberResource);
    let db_id = (res.resource_name == Some(ResourceName::VehicleResource))
        .then_some(res.id)
        .flatten();
    let Some(inner) = res.inner_content.as_mut() else {
        return false;
    };
    apply_latest_vehicle_number_to_vehicle_value(inner, db_id, is_member, index)
}

pub fn apply_current_tags_to_resource(
    res: &mut DatabaseResource,
    index: &VehicleHistoryCurrentTagsIndex,
) {
    let is_member = res.resource_name == Some(ResourceName::MemberResource);
    let db_id = (res.resource_name == Some(ResourceName::VehicleResource))
        .then_some(res.id)
        .flatten();
    let Some(inner) = res.inner_content.as_mut() else {
        return;
    };
    let vehicle_id = extract_string_or_int(inner.get("VehicleId"))
        .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        .or_else(|| {
            if is_member {
                None
            } else {
                extract_string_or_int(inner.get("id"))
            }
        });
    let vehicle_number = extract_raw_vehicle_number(inner);
    let tags = index.resolve_current_tags(
        db_id,
        vehicle_id.as_deref(),
        vehicle_number.as_deref(),
        Some(inner),
    );
    if let Some(map) = inner.as_object_mut() {
        map.insert(
            "currentTags".to_string(),
            Value::Array(tags.into_iter().map(Value::String).collect()),
        );
    }
}

pub fn apply_latest_vehicle_number_to_bill_resource(
    res: &mut DatabaseResource,
    index: &VehicleHistoryLatestNumberIndex,
) -> bool {
    let latest = {
        let Some(inner) = res.inner_content.as_ref() else {
            return false;
        };
        let (vid_opt, vnum_opt) = narayani_core::extract_bill_vehicle(inner);
        let fallback_vid = if vid_opt.is_none() {
            [
                "/vehicle/tqmsVehicleId",
                "/tqmsVehicleId",
                "/vehicle/dbId",
                "/vehicleDbId",
                "/VehicleId",
            ]
            .iter()
            .find_map(|ptr| extract_string_or_int(inner.pointer(ptr)))
        } else {
            None
        };
        let lookup_vid = vid_opt.as_deref().or(fallback_vid.as_deref());
        let Some(resolved) = index.resolve_latest_vehicle_number(None, lookup_vid, vnum_opt) else {
            return false;
        };
        let trimmed = resolved.trim();
        if trimmed.is_empty() {
            return false;
        }
        trimmed.to_string()
    };

    let Some(Value::Object(map)) = res.inner_content.as_mut() else {
        return false;
    };
    write_latest_vehicle_number_fields(map, latest.clone(), false);
    if let Some(Value::Object(veh_map)) = map.get_mut("vehicle") {
        write_latest_vehicle_number_fields(veh_map, latest, false);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use narayani_core::ResourceName;

    #[test]
    fn latest_number_index_resolves_single_delete_transitive_and_resource_application() {
        // 1. Single chain update + subsequent Delete node preserves pre-delete number
        let mut chain_single = VehicleHistoryChain::new("VHIST-SINGLE".to_string());
        let snap1 = json!({ "VehicleId": "101", "VehicleNumber": "BA-01-PA-1001" });
        let snap2 = json!({ "VehicleId": "101", "VehicleNumber": "Province-3-01-PA-2002" });
        chain_single.prepend_node(
            VehicleChangeType::Create,
            Some(10),
            None,
            Some(&snap1),
            None,
            None,
        );
        chain_single.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(10),
            Some(&snap1),
            Some(&snap2),
            None,
            None,
        );
        chain_single.prepend_node(
            VehicleChangeType::Delete,
            Some(10),
            Some(&snap2),
            None,
            None,
            None,
        );
        let h_single = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain_single.to_json_value()),
            external_content: None,
            sangh_branch: None,
        };

        // 2. Multi-record transitive chain A -> B -> C across two history documents
        let mut chain_ab = VehicleHistoryChain::new("VHIST-AB".to_string());
        let snap_a = json!({ "VehicleId": "501", "VehicleNumber": "NA-01-KA-1111" });
        let snap_b = json!({ "VehicleId": "502", "VehicleNumber": "NA-02-KA-2222" });
        chain_ab.prepend_node(
            VehicleChangeType::Update,
            Some(20),
            Some(&snap_a),
            Some(&snap_b),
            None,
            None,
        );
        let h_ab = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain_ab.to_json_value()),
            external_content: None,
            sangh_branch: None,
        };

        let mut chain_bc = VehicleHistoryChain::new("VHIST-BC".to_string());
        let snap_c = json!({ "VehicleId": "503", "VehicleNumber": "Province-2-03-KA-3333" });
        chain_bc.prepend_node(
            VehicleChangeType::IdentityChange,
            Some(21),
            Some(&snap_b),
            Some(&snap_c),
            None,
            None,
        );
        let h_bc = DatabaseResource {
            id: Some(3),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain_bc.to_json_value()),
            external_content: None,
            sangh_branch: None,
        };

        let idx = VehicleHistoryLatestNumberIndex::build([&h_single, &h_ab, &h_bc]);
        assert_eq!(
            idx.resolve_latest_vehicle_number(Some(10), Some("101"), Some("BA-01-PA-1001")),
            Some("Province-3-01-PA-2002")
        );
        assert_eq!(
            idx.resolve_latest_vehicle_number(None, Some("501"), Some("NA-01-KA-1111")),
            Some("Province-2-03-KA-3333")
        );

        // VehicleResource updates VehicleNumber and NormalizedVehicleNumber
        let mut v_res = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "101",
                "VehicleNumber": "BA-01-PA-1001",
                "NormalizedVehicleNumber": "BA01PA1001"
            })),
            external_content: None,
            sangh_branch: None,
        };
        assert!(apply_latest_vehicle_number_to_resource(&mut v_res, &idx));
        assert_eq!(
            v_res.inner_content.as_ref().unwrap()["VehicleNumber"],
            "Province-3-01-PA-2002"
        );
        assert_eq!(
            v_res.inner_content.as_ref().unwrap()["NormalizedVehicleNumber"],
            "PROVINCE301PA2002"
        );

        // MemberResource row id=10 must NOT collide with VehicleResource db_id=10
        let mut m_res_unrelated = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::MemberResource),
            inner_content: Some(json!({
                "id": "101",
                "vehicleId": "99999",
                "vehicleNumber": "LU-01-PA-9999"
            })),
            external_content: None,
            sangh_branch: None,
        };
        assert!(!apply_latest_vehicle_number_to_resource(
            &mut m_res_unrelated,
            &idx
        ));
        assert_eq!(
            m_res_unrelated.inner_content.as_ref().unwrap()["vehicleNumber"],
            "LU-01-PA-9999"
        );

        // 3. Raw JSON fallback with numeric knownVehicleIds, changedFields, snapshot, and currentVehicleNumber
        let raw_hist = DatabaseResource {
            id: Some(4),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(json!({
                "vehicleUid": "VHIST-RAW-1",
                "currentDbId": 77,
                "currentVehicleId": 7701,
                "currentVehicleNumber": "Province-3-01-BA-7701",
                "knownDbIds": [77],
                "knownVehicleIds": [7700, 7701],
                "knownVehicleNumbers": ["BA77PA7700"],
                "nodeCount": 1,
                "head": {
                    "nodeId": "VNODE-1",
                    "sequence": 1,
                    "changeType": "VEHICLE_NUMBER_CHANGE",
                    "timestamp": "2026-12-01T10:00:00Z",
                    "dbId": 77,
                    "vehicleId": "7701",
                    "vehicleNumber": "Province-3-01-BA-7701",
                    "changedFields": [{
                        "field": "VehicleNumber",
                        "before": "BA-77-PA-7700",
                        "after": "Province-3-01-BA-7701"
                    }],
                    "snapshot": {
                        "VehicleId": 7700,
                        "VehicleNumber": "BA-77-PA-7700"
                    },
                    "next": null
                }
            })),
            external_content: None,
            sangh_branch: None,
        };
        let idx_raw = VehicleHistoryLatestNumberIndex::build([&raw_hist]);

        // External bill with id=None and vehicle.id matching currentDbId (77)
        let mut ext_bill = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "id": "77",
                "vehicleNumber": "BA-77-PA-7700"
            })),
            external_content: None,
            sangh_branch: None,
        };
        assert!(apply_latest_vehicle_number_to_resource(&mut ext_bill, &idx_raw));
        assert_eq!(
            ext_bill.inner_content.as_ref().unwrap()["vehicleNumber"],
            "Province-3-01-BA-7701"
        );

        // VehicleResource with explicit currentVehicleNumber key when history doesn't override
        let mut v_curr = DatabaseResource {
            id: Some(88),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "8800",
                "VehicleNumber": "NA-01-PA-8800",
                "currentVehicleNumber": "Province-2-01-PA-8800"
            })),
            external_content: None,
            sangh_branch: None,
        };
        assert!(apply_latest_vehicle_number_to_resource(&mut v_curr, &idx_raw));
        assert_eq!(
            v_curr.inner_content.as_ref().unwrap()["VehicleNumber"],
            "Province-2-01-PA-8800"
        );
    }

    #[test]
    fn alias_map_resolves_previous_before_current() {
        let v1 = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-NEW",
                "VehicleNumber": "Province-3-01-001-KA-2000",
                "VehicleType": "10 pangree",
                "previousVehicleIds": ["V-OLD"],
                "previousVehicleNumbers": ["Na-1-KA-1000"]
            })),
            external_content: None,
            sangh_branch: None,
        };
        let map = VehicleAliasMap::build([&v1], std::iter::empty());

        let by_prev_id = map.resolve(Some("v-old"), None).expect("match prev id");
        assert_eq!(by_prev_id.target.vehicle_id, "V-NEW");
        assert_eq!(by_prev_id.source, AliasMatchSource::PreviousVehicleId);
        assert!(by_prev_id.is_previous);

        let by_prev_num = map.resolve(None, Some("Na 1 KA 1000")).expect("match prev num");
        assert_eq!(by_prev_num.target.vehicle_id, "V-NEW");
        assert_eq!(by_prev_num.source, AliasMatchSource::PreviousVehicleNumber);

        let by_curr = map.resolve(Some("V-NEW"), None).expect("match curr id");
        assert_eq!(by_curr.source, AliasMatchSource::CurrentVehicleId);
        assert!(!by_curr.is_previous);
    }

    #[test]
    fn test_history_from_json_value_ref_and_expansion() {
        let mut chain = VehicleHistoryChain::new("VHIST-999".to_string());
        let old_s = json!({ "VehicleId": "10", "VehicleNumber": "BA-1-PA-1010", "metadata": { "tags": ["displaced"] } });
        let new_s = json!({ "VehicleId": "10", "VehicleNumber": "Province-3-01-PA-1010", "metadata": { "tags": ["displaced", "blacklisted"] } });
        chain.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(42),
            Some(&old_s),
            Some(&new_s),
            None,
            None,
        );
        let val = chain.to_json_value();
        let decoded = VehicleHistoryChain::from_json_value(&val).expect("ref deserialize");
        assert_eq!(decoded.current_db_id, Some(42));
        let res = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(val),
            external_content: None,
            sangh_branch: None,
        };
        let exp = VehicleSearchExpansion::from_histories([&res], "BA-1-PA-1010");
        assert!(exp.matched_db_ids.contains(&42));
        let tags_idx = VehicleHistoryCurrentTagsIndex::build([&res]);
        assert!(tags_idx
            .resolve_history_current_tags(Some(42), None, None)
            .is_some_and(|t| t.iter().any(|x| x == "displaced")));
    }

    #[test]
    fn perf_narayani_vehicle_history_hot_paths() {
        let histories: Vec<DatabaseResource> = (1..=60)
            .map(|i| {
                let mut chain = VehicleHistoryChain::new(format!("VHIST-{i}"));
                let old_s = json!({ "VehicleId": format!("{i}"), "VehicleNumber": format!("BA-{}-PA-{:04}", (i % 15) + 1, 1000 + i) });
                let new_s = json!({ "VehicleId": format!("{i}"), "VehicleNumber": format!("Province-3-01-PA-{:04}", 2000 + i) });
                chain.prepend_node(
                    VehicleChangeType::VehicleNumberChange,
                    Some(i),
                    Some(&old_s),
                    Some(&new_s),
                    None,
                    None,
                );
                DatabaseResource {
                    id: Some(i),
                    resource_name: Some(ResourceName::VehicleHistoryResource),
                    inner_content: Some(chain.to_json_value()),
                    external_content: None,
                    sangh_branch: Some("Loadboard sthaniya".to_string()),
                }
            })
            .collect();
        let idx = VehicleHistoryLatestNumberIndex::build(histories.iter());
        let iters = 10_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for i in 0..iters {
            let key = (i % 60 + 1) as i32;
            if let Some(p) = idx.resolve_latest_vehicle_number(Some(key), None, None) {
                sink = sink.wrapping_add(p.len());
            }
        }
        let elapsed = t0.elapsed();
        assert!(std::hint::black_box(sink) > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-vehicle-history] latest_number_lookup iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }

    #[test]
    fn test_history_search_index_parity_and_upsert() {
        let mut chain = VehicleHistoryChain::new("VHIST-IDX-1".to_string());
        let old_s = json!({
            "VehicleId": "7701",
            "VehicleNumber": "BA-02-PA-1234",
            "metadata": { "tags": ["displaced"] }
        });
        let new_s = json!({
            "VehicleId": "7701",
            "VehicleNumber": "Bagmati-01-02-KHA-5678",
            "metadata": { "tags": ["displaced", "blacklisted"] }
        });
        chain.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(91),
            Some(&old_s),
            Some(&new_s),
            None,
            None,
        );
        let res = DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };

        let mut s_idx = VehicleHistorySearchIndex::build([&res]);
        for q in ["VHIST-IDX-1", "91", "7701", "BA-02-PA-1234", "Bagmati-01-02-KHA-5678"] {
            let expected = VehicleSearchExpansion::from_histories([&res], q);
            let actual = s_idx.expand_query(q);
            assert_eq!(actual.matched_db_ids, expected.matched_db_ids, "db_ids for {q}");
            assert_eq!(
                actual.matched_vehicle_ids, expected.matched_vehicle_ids,
                "vids for {q}"
            );
            assert_eq!(
                actual.matched_norm_numbers, expected.matched_norm_numbers,
                "norms for {q}"
            );
            assert_eq!(
                actual.matched_canonical_norms, expected.matched_canonical_norms,
                "canon for {q}"
            );
        }

        let (vids, plates, db_ids, uid_opt, bl) =
            s_idx.collect_identities(None, None, Some("BA-02-PA-1234"));
        assert!(vids.contains("7701"));
        assert!(db_ids.contains(&91));
        assert!(plates.contains("BAGMATI0102KHA5678"));
        assert_eq!(uid_opt.as_deref(), Some("VHIST-IDX-1"));
        assert!(bl);

        // Incremental upsert of a second change
        let third_s = json!({
            "VehicleId": "7701",
            "VehicleNumber": "NA-09-GA-9999",
            "metadata": { "tags": [] }
        });
        chain.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(91),
            Some(&new_s),
            Some(&third_s),
            None,
            None,
        );
        let res_updated = DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        s_idx.upsert_history_resource(&res_updated);
        let expected_u = VehicleSearchExpansion::from_histories([&res_updated], "NA-09-GA-9999");
        let actual_u = s_idx.expand_query("NA-09-GA-9999");
        assert_eq!(actual_u.matched_db_ids, expected_u.matched_db_ids);
        assert!(actual_u.matched_norm_numbers.contains("BA02PA1234"));
    }

    #[test]
    fn test_partial_plate_devanagari_uid_and_bill_matching() {
        let mut chain = VehicleHistoryChain::new("VHIST-LINK-42".to_string());
        let old_s = json!({ "VehicleId": "5001", "VehicleNumber": "LU-1-KHA-4322" });
        let new_s = json!({ "VehicleId": "5001", "VehicleNumber": "State-2-I-KK-9876" });
        chain.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(42),
            Some(&old_s),
            Some(&new_s),
            None,
            None,
        );
        let h_res = DatabaseResource {
            id: Some(7),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some("Tenant A".to_string()),
        };

        let s_idx = VehicleHistorySearchIndex::build([&h_res]);

        // Trailing 4 digits (ASCII and Devanagari) and partial plate of BOTH old A and new B
        for q in ["4322", "४३२२", "9876", "९८७६", "kk-98", "1-kha-43"] {
            let exp_hist = VehicleSearchExpansion::from_histories([&h_res], q);
            let exp_idx = s_idx.expand_query(q);
            for (label, exp) in [("from_histories", &exp_hist), ("index", &exp_idx)] {
                assert!(exp.matched_db_ids.contains(&42), "{label} db_id for {q}");
                assert!(exp.matched_vehicle_ids.contains("5001"), "{label} vid for {q}");
                assert!(
                    exp.matched_vehicle_uids.contains("VHIST-LINK-42"),
                    "{label} uid for {q}"
                );
                assert!(
                    exp.matched_norm_numbers.contains("LU1KHA4322"),
                    "{label} old plate for {q}"
                );
                assert!(
                    exp.matched_norm_numbers.contains("STATE2IKK9876"),
                    "{label} new plate for {q}"
                );
            }
        }

        // Short 2-char prefix does NOT falsely expand via substring
        let short_exp = s_idx.expand_query("LU");
        assert!(!short_exp.matched_vehicle_uids.contains("VHIST-LINK-42"));

        // Bill matching: old-plate bill matches new-plate/partial query, bill.id=42 collision ignored
        let exp = s_idx.expand_query("९८७६");
        let linked_bill = json!({
            "id": 999,
            "vehicle": { "id": "5001", "vehicleNumber": "LU-1-KHA-4322" }
        });
        assert!(exp.matches_bill_inner(&linked_bill));

        let uid_only_bill = json!({
            "id": 888,
            "vehicleUid": "VHIST-LINK-42",
            "vehicleNumber": "OTHER-01-PA-0001"
        });
        assert!(exp.matches_bill_inner(&uid_only_bill));

        // Bill whose own JSON "id" equals vehicle db_id/vid 5001 must NOT falsely match
        let unrelated_bill = json!({
            "id": 5001,
            "vehicle": { "id": "7777", "vehicleNumber": "ME-1-PA-0002" }
        });
        assert!(!exp.matches_bill_inner(&unrelated_bill));

        // Transitive cluster expansion via alias map (no history UID required)
        let vehicle_res = DatabaseResource {
            id: Some(42),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(new_s.clone()),
            external_content: None,
            sangh_branch: Some("Tenant A".to_string()),
        };
        let alias_map = VehicleAliasMap::build([&vehicle_res], [&h_res]);
        let mut alias_exp = VehicleSearchExpansion::from_histories(std::iter::empty(), "4322");
        assert!(!alias_exp.matched_norm_numbers.contains("STATE2IKK9876"));
        alias_exp.expand_from_aliases(&alias_map);
        assert!(alias_exp.matched_norm_numbers.contains("STATE2IKK9876"));
        assert!(alias_exp.matched_vehicle_ids.contains("5001"));
    }

    #[test]
    fn test_latest_number_index_does_not_overwrite_reused_plate_for_distinct_vehicle_id() {
        let mut chain_a = VehicleHistoryChain::new("VHIST-A".to_string());
        let old_a = json!({ "VehicleId": "QA-V9A", "VehicleNumber": "KA-9-BA-0204" });
        let new_a = json!({ "VehicleId": "QA-V9A", "VehicleNumber": "KA-9-BA-0205" });
        chain_a.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(100),
            Some(&old_a),
            Some(&new_a),
            None,
            None,
        );
        let h_a = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain_a.to_json_value()),
            external_content: None,
            sangh_branch: Some("qa-e2e-sandbox".to_string()),
        };

        let idx = VehicleHistoryLatestNumberIndex::build([&h_a]);
        assert_eq!(
            idx.resolve_latest_vehicle_number(Some(100), Some("QA-V9A"), Some("KA-9-BA-0204")),
            Some("KA-9-BA-0205")
        );
        // Brand-new vehicle B with distinct VehicleId QA-V9B reusing KA-9-BA-0204 must NOT inherit A's KA-9-BA-0205.
        assert_eq!(
            idx.resolve_latest_vehicle_number(Some(200), Some("QA-V9B"), Some("KA-9-BA-0204")),
            None
        );

        // Even when vehicle B also has its own history on KA-9-BA-0204 with a newer rank or tags,
        // both chains stay isolated per VehicleId across latest-number, tags, search, and alias indexes.
        let mut chain_b = VehicleHistoryChain::new("VHIST-B".to_string());
        let old_b = json!({ "VehicleId": "QA-V9B", "VehicleNumber": "KA-9-BA-0204", "tags": ["displaced"] });
        let new_b = json!({ "VehicleId": "QA-V9B", "VehicleNumber": "KA-9-BA-0204", "tags": ["vip"] });
        chain_b.prepend_node(
            VehicleChangeType::Update,
            Some(200),
            Some(&old_b),
            Some(&new_b),
            None,
            None,
        );
        let h_b = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain_b.to_json_value()),
            external_content: None,
            sangh_branch: Some("qa-e2e-sandbox".to_string()),
        };

        let idx_both = VehicleHistoryLatestNumberIndex::build([&h_a, &h_b]);
        assert_eq!(
            idx_both.resolve_latest_vehicle_number(Some(100), Some("QA-V9A"), Some("KA-9-BA-0204")),
            Some("KA-9-BA-0205")
        );
        assert_eq!(
            idx_both.resolve_latest_vehicle_number(Some(200), Some("QA-V9B"), Some("KA-9-BA-0204")),
            Some("KA-9-BA-0204")
        );

        let tags_idx = VehicleHistoryCurrentTagsIndex::build([&h_a, &h_b]);
        assert_eq!(
            tags_idx.resolve_history_current_tags(Some(100), Some("QA-V9A"), Some("KA-9-BA-0204")),
            Some(Vec::<String>::new())
        );
        assert_eq!(
            tags_idx.resolve_history_current_tags(Some(200), Some("QA-V9B"), Some("KA-9-BA-0204")),
            Some(vec!["vip".to_string()])
        );

        let search_idx = VehicleHistorySearchIndex::build([&h_a, &h_b]);
        let exp_a = search_idx.expand_query("QA-V9A");
        assert!(exp_a.matched_vehicle_ids.contains("QA-V9A"));
        assert!(!exp_a.matched_vehicle_ids.contains("QA-V9B"));
        let exp_b = search_idx.expand_query("QA-V9B");
        assert!(exp_b.matched_vehicle_ids.contains("QA-V9B"));
        assert!(!exp_b.matched_vehicle_ids.contains("QA-V9A"));

        let v_a = DatabaseResource {
            id: Some(100),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(new_a),
            external_content: None,
            sangh_branch: Some("qa-e2e-sandbox".to_string()),
        };
        let v_b = DatabaseResource {
            id: Some(200),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(new_b),
            external_content: None,
            sangh_branch: Some("qa-e2e-sandbox".to_string()),
        };
        let alias_map = VehicleAliasMap::build([&v_a, &v_b], [&h_a, &h_b]);
        let resolved_b = alias_map.resolve(Some("QA-V9B"), Some("KA-9-BA-0204"));
        assert!(resolved_b.is_some_and(|r| r.target.vehicle_id == "QA-V9B"));
    }

    #[test]
    fn test_latest_number_index_incremental_upsert_matches_full_build() {
        let mk_hist = |id: i32, uid: &str, vid: &str, old_p: &str, new_p: &str| {
            let mut chain = VehicleHistoryChain::new(uid.to_string());
            let old_s = json!({ "VehicleId": vid, "VehicleNumber": old_p });
            let new_s = json!({ "VehicleId": vid, "VehicleNumber": new_p });
            chain.prepend_node(
                VehicleChangeType::VehicleNumberChange,
                Some(id * 10),
                Some(&old_s),
                Some(&new_s),
                None,
                None,
            );
            DatabaseResource {
                id: Some(id),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some("Tenant A".to_string()),
            }
        };

        // Out-of-order hops: A->B (id 1), C->D (id 3), then B->C (id 2) bridges them!
        let h1 = mk_hist(1, "U-1", "VID-10", "BA-1-PA-1001", "BA-2-PA-1002");
        let h2 = mk_hist(2, "U-2", "VID-10", "BA-2-PA-1002", "BA-3-PA-1003");
        let h3 = mk_hist(3, "U-3", "VID-10", "BA-3-PA-1003", "Province-3-01-PA-1004");
        // Unrelated vehicle with overlapping plate format but disjoint VehicleId
        let h4 = mk_hist(4, "U-4", "VID-99", "BA-2-PA-1002", "LU-1-KHA-9999");

        let full = VehicleHistoryLatestNumberIndex::build([&h1, &h2, &h3, &h4]);
        let mut inc = VehicleHistoryLatestNumberIndex::build([&h1, &h3, &h4]);
        inc.upsert_history_resource(&h2);

        for (db, vid, plate) in [
            (Some(10), Some("VID-10"), Some("BA-1-PA-1001")),
            (Some(20), Some("VID-10"), Some("BA-2-PA-1002")),
            (Some(30), Some("VID-10"), Some("BA-3-PA-1003")),
            (Some(40), Some("VID-99"), Some("BA-2-PA-1002")),
        ] {
            assert_eq!(
                inc.resolve_latest_vehicle_number(db, vid, plate),
                full.resolve_latest_vehicle_number(db, vid, plate),
                "mismatch for ({db:?}, {vid:?}, {plate:?})"
            );
        }
        assert_eq!(
            inc.resolve_latest_vehicle_number(Some(10), Some("VID-10"), Some("BA-1-PA-1001")),
            Some("Province-3-01-PA-1004")
        );
        assert_eq!(
            inc.resolve_latest_vehicle_number(Some(40), Some("VID-99"), Some("BA-2-PA-1002")),
            Some("LU-1-KHA-9999")
        );
    }

    #[test]
    fn test_latest_number_index_incremental_scenarios_a_b_c_parity() {
        let mk_hist = |id: i32, uid: &str, vid: &str, old_p: &str, new_p: &str| {
            let mut chain = VehicleHistoryChain::new(uid.to_string());
            let old_s = json!({ "VehicleId": vid, "VehicleNumber": old_p });
            let new_s = json!({ "VehicleId": vid, "VehicleNumber": new_p });
            chain.prepend_node(
                VehicleChangeType::VehicleNumberChange,
                Some(id * 10),
                Some(&old_s),
                Some(&new_s),
                None,
                None,
            );
            DatabaseResource {
                id: Some(id),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some("Tenant A".to_string()),
            }
        };

        let assert_parity = |inc: &VehicleHistoryLatestNumberIndex,
                             full: &VehicleHistoryLatestNumberIndex,
                             probes: &[(Option<i32>, Option<&str>, Option<&str>)]| {
            for &(db, vid, plate) in probes {
                assert_eq!(
                    inc.resolve_latest_vehicle_number(db, vid, plate),
                    full.resolve_latest_vehicle_number(db, vid, plate),
                    "parity mismatch for ({db:?}, {vid:?}, {plate:?})"
                );
            }
        };

        // Scenario A: H2: BA-2-KA-2002 -> BA-3-KA-3003 updated to -> BA-4-KA-4004
        // Stale BA-3-KA-3003 must be evicted and resolve to None!
        let h_a1 = mk_hist(1, "UA-1", "VA-1", "BA-1-KA-1001", "BA-2-KA-2002");
        let h_a2_old = mk_hist(2, "UA-2", "VA-1", "BA-2-KA-2002", "BA-3-KA-3003");
        let h_a2_new = mk_hist(2, "UA-2", "VA-1", "BA-2-KA-2002", "BA-4-KA-4004");
        let mut idx_a = VehicleHistoryLatestNumberIndex::build([&h_a1, &h_a2_old]);
        idx_a.upsert_history_resource(&h_a2_new);
        let full_a = VehicleHistoryLatestNumberIndex::build([&h_a1, &h_a2_new]);
        assert_eq!(
            idx_a.resolve_latest_vehicle_number(None, None, Some("BA-3-KA-3003")),
            None
        );
        assert_parity(
            &idx_a,
            &full_a,
            &[
                (Some(10), Some("VA-1"), Some("BA-1-KA-1001")),
                (Some(20), Some("VA-1"), Some("BA-2-KA-2002")),
                (None, None, Some("BA-3-KA-3003")),
                (None, None, Some("BA-4-KA-4004")),
            ],
        );

        // Scenario B: H1 updated dropping NA-1-KA-1111 -> must resolve to None!
        let h_b1_old = mk_hist(11, "UB-1", "VB-1", "NA-1-KA-1111", "NA-2-KA-2222");
        let mut chain_b_new = VehicleHistoryChain::new("UB-1".to_string());
        let snap_b2 = json!({ "VehicleId": "VB-1", "VehicleNumber": "NA-2-KA-2222" });
        chain_b_new.prepend_node(
            VehicleChangeType::Create,
            Some(110),
            None,
            Some(&snap_b2),
            None,
            None,
        );
        let h_b1_new = DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain_b_new.to_json_value()),
            external_content: None,
            sangh_branch: Some("Tenant A".to_string()),
        };
        let mut idx_b = VehicleHistoryLatestNumberIndex::build([&h_b1_old]);
        idx_b.upsert_history_resource(&h_b1_new);
        let full_b = VehicleHistoryLatestNumberIndex::build([&h_b1_new]);
        assert_eq!(
            idx_b.resolve_latest_vehicle_number(None, None, Some("NA-1-KA-1111")),
            None
        );
        assert_parity(
            &idx_b,
            &full_b,
            &[
                (None, None, Some("NA-1-KA-1111")),
                (Some(110), Some("VB-1"), Some("NA-2-KA-2222")),
            ],
        );

        // Scenario C: 3-hop split C1(0001->0002)->C2(0002->0003)->C3(0003->0004),
        // then C2 updated to 0002->0005 -> upstream C1(0001) must resolve to 0005 (not stale 0004)!
        let c1 = mk_hist(21, "UC-1", "VC-1", "BA-1-PA-0001", "BA-1-PA-0002");
        let c2_old = mk_hist(22, "UC-2", "VC-1", "BA-1-PA-0002", "BA-1-PA-0003");
        let c3 = mk_hist(23, "UC-3", "VC-1", "BA-1-PA-0003", "BA-1-PA-0004");
        let c2_new = mk_hist(22, "UC-2", "VC-1", "BA-1-PA-0002", "BA-1-PA-0005");
        let mut idx_c = VehicleHistoryLatestNumberIndex::build([&c1, &c2_old, &c3]);
        assert_eq!(
            idx_c.resolve_latest_vehicle_number(None, None, Some("BA-1-PA-0001")),
            Some("BA-1-PA-0004")
        );
        idx_c.upsert_history_resource(&c2_new);
        let full_c = VehicleHistoryLatestNumberIndex::build([&c1, &c2_new, &c3]);
        assert_eq!(
            idx_c.resolve_latest_vehicle_number(None, None, Some("BA-1-PA-0001")),
            Some("BA-1-PA-0005")
        );
        assert_parity(
            &idx_c,
            &full_c,
            &[
                (Some(210), Some("VC-1"), Some("BA-1-PA-0001")),
                (Some(220), Some("VC-1"), Some("BA-1-PA-0002")),
                (Some(230), Some("VC-1"), Some("BA-1-PA-0003")),
                (None, None, Some("BA-1-PA-0004")),
                (None, None, Some("BA-1-PA-0005")),
            ],
        );
    }

    #[test]
    fn test_be02_vid_conflict_guard_blocks_cross_vehicle_merge() {
        let mut chain = VehicleHistoryChain::new("UID-BE02".to_string());
        let old_snap = json!({ "VehicleId": "VID-REAL-1", "VehicleNumber": "NA-1-KHA-5555" });
        let new_snap = json!({ "VehicleId": "VID-REAL-1", "VehicleNumber": "NA-2-KHA-5555" });
        chain.prepend_node(
            VehicleChangeType::VehicleNumberChange,
            Some(900),
            Some(&old_snap),
            Some(&new_snap),
            None,
            None,
        );
        let hist = DatabaseResource {
            id: Some(90),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some("Tenant A".to_string()),
        };
        let exp = VehicleSearchExpansion::from_histories([&hist].into_iter(), "NA-1-KHA-5555");

        assert!(exp.matches_identifiers(None, Some("VID-REAL-1"), Some("NA-1-KHA-5555")));
        assert!(!exp.matches_identifiers(None, Some("VID-OTHER-2"), Some("NA-1-KHA-5555")));
        assert!(!exp.matches_identifiers(None, Some("VID-OTHER-2"), Some("NA-2-KHA-5555")));

        let same_vid_inner = json!({
            "VehicleId": "VID-REAL-1",
            "VehicleNumber": "NA-2-KHA-5555",
            "currentVehicleNumber": "NA-2-KHA-5555",
        });
        let other_vid_inner = json!({
            "VehicleId": "VID-OTHER-2",
            "VehicleNumber": "NA-1-KHA-5555",
            "currentVehicleNumber": "NA-2-KHA-5555",
        });
        assert!(exp.matches_vehicle_inner(None, &same_vid_inner));
        assert!(!exp.matches_vehicle_inner(None, &other_vid_inner));
    }
}
