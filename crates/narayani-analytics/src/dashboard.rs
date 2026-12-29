use chrono::{DateTime, Datelike, Utc};
pub use narayani_core::{
    extract_bill_vehicle, extract_sangh_branch_from_value, extract_string_or_int, is_bill_ignored,
    normalize_vehicle_number, normalize_vehicle_number_cow, TenantContext,
};
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_date::{
    ad_date_str_to_bs_ymd, format_ymd_str, parse_custom_date_range, resolve_bill_fiscal_year, Date,
    DateParams, FiscalYearConfig, FiscalYearDateRange,
};
use narayani_plate::{canonical_normalized_key, canonical_normalized_key_stack};
use narayani_settings::is_displaced_tagging_enabled_in_resources;
use narayani_storage::Cache;
use narayani_vehicle_history::extract_all_identifiers_from_history;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DashBoardStatistics {
    pub fiscal_year: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fiscal_year_range: Option<FiscalYearDateRange>,
    pub total_users_year: usize,
    pub total_active_users_year: usize,
    pub new_users_year: usize,
    pub displaced_users_year: usize,
    pub total_inactive_users_year: usize,
    pub date: Date,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct DashboardQuery {
    pub fiscal_year: Option<String>,
    #[serde(rename = "fiscalYear")]
    pub fiscal_year_camel: Option<String>,
    #[serde(rename = "fiscalYearId")]
    pub fiscal_year_id: Option<String>,
    pub start_date: Option<String>,
    #[serde(rename = "startDate")]
    pub start_date_camel: Option<String>,
    pub end_date: Option<String>,
    #[serde(rename = "endDate")]
    pub end_date_camel: Option<String>,
    pub start_month: Option<u32>,
    #[serde(rename = "startMonth")]
    pub start_month_camel: Option<u32>,
    pub start_day: Option<u32>,
    #[serde(rename = "startDay")]
    pub start_day_camel: Option<u32>,
    pub sangh_branch: Option<String>,
    #[serde(rename = "sanghBranch")]
    pub sangh_branch_camel: Option<String>,
}

impl DashboardQuery {
    pub fn requested_sangh_branch(&self) -> Option<&str> {
        self.sangh_branch
            .as_deref()
            .or(self.sangh_branch_camel.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn with_path_fiscal_year(mut self, fiscal_year: Option<String>) -> Self {
        if fiscal_year.is_some() {
            self.fiscal_year = fiscal_year;
        }
        self
    }

    pub fn requested_fiscal_year(&self) -> Option<&str> {
        self.fiscal_year
            .as_deref()
            .or(self.fiscal_year_camel.as_deref())
            .or(self.fiscal_year_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn requested_start_date(&self) -> Option<&str> {
        self.start_date
            .as_deref()
            .or(self.start_date_camel.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn requested_end_date(&self) -> Option<&str> {
        self.end_date
            .as_deref()
            .or(self.end_date_camel.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn has_custom_date_range(&self) -> bool {
        self.requested_start_date().is_some() || self.requested_end_date().is_some()
    }

    pub fn requested_start_month(&self) -> Option<u32> {
        self.start_month.or(self.start_month_camel)
    }

    pub fn requested_start_day(&self) -> Option<u32> {
        self.start_day.or(self.start_day_camel)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum VehicleKey {
    Canonical(usize),
    External(String),
}

pub struct VehicleIndex<'a> {
    #[allow(dead_code)]
    pub canonical_count: usize,
    pub canonical_vehicles: Vec<&'a DatabaseResource>,
    parent: Vec<usize>,
    component_vids: Vec<FxHashSet<String>>,
    by_db_id: FxHashMap<i32, usize>,
    by_vehicle_id: FxHashMap<String, usize>,
    by_vehicle_number: FxHashMap<String, usize>,
    by_canonical_plate: FxHashMap<String, usize>,
    by_external_id: FxHashMap<String, String>,
    by_external_number: FxHashMap<String, String>,
    by_external_canonical: FxHashMap<String, String>,
    external_vids: FxHashMap<String, FxHashSet<String>>,
}

#[inline]
fn is_vehicle_merged(res: &DatabaseResource) -> bool {
    res.inner_content
        .as_ref()
        .and_then(|inner| inner.get("status"))
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("MERGED"))
}

fn extract_vehicle_identifiers(
    res: &DatabaseResource,
) -> (Option<i32>, Vec<String>, Vec<String>, Vec<String>) {
    let mut v_ids = Vec::new();
    let mut v_nums = Vec::new();
    let mut canons = Vec::new();
    if let Some(inner) = res.inner_content.as_ref() {
        for key in ["VehicleId", "vehicleId", "tqmsVehicleId"] {
            if let Some(id) = extract_string_or_int(inner.get(key)) {
                if !id.is_empty() && !v_ids.contains(&id) {
                    v_ids.push(id);
                }
            }
        }
        if let Some(arr) = inner.get("previousVehicleIds").and_then(Value::as_array) {
            for val in arr {
                if let Some(id) = extract_string_or_int(Some(val)) {
                    if !id.is_empty() && !v_ids.contains(&id) {
                        v_ids.push(id);
                    }
                }
            }
        }
        let mut push_plate = |raw: &str| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return;
            }
            if let Some(norm) = normalize_vehicle_number(trimmed) {
                if !v_nums.contains(&norm) {
                    v_nums.push(norm);
                }
            }
            if let Some(canon) = canonical_normalized_key(trimmed) {
                if !canons.contains(&canon) {
                    canons.push(canon);
                }
            }
        };
        for key in [
            "VehicleNumber",
            "NormalizedVehicleNumber",
            "currentVehicleNumber",
            "vehicleNumber",
        ] {
            if let Some(raw) = inner.get(key).and_then(Value::as_str) {
                push_plate(raw);
            }
        }
        if let Some(arr) = inner.get("previousVehicleNumbers").and_then(Value::as_array) {
            for val in arr {
                if let Some(raw) = val.as_str() {
                    push_plate(raw);
                }
            }
        }
        if let Some(norm) = extract_normalized_number_from_vehicle(inner) {
            if !v_nums.contains(&norm) {
                if let Some(canon) = canonical_normalized_key(&norm) {
                    if !canons.contains(&canon) {
                        canons.push(canon);
                    }
                }
                v_nums.push(norm);
            }
        }
    }
    (res.id, v_ids, v_nums, canons)
}

impl<'a> VehicleIndex<'a> {
    #[allow(dead_code)]
    pub fn build(
        cached_vehicles: &[&'a DatabaseResource],
        db_vehicles: &[DatabaseResource],
    ) -> Self {
        Self::build_with_history(cached_vehicles, db_vehicles, &[])
    }

    pub fn build_with_history(
        cached_vehicles: &[&'a DatabaseResource],
        db_vehicles: &[DatabaseResource],
        vehicle_histories: &[&DatabaseResource],
    ) -> Self {
        let refs: Vec<&DatabaseResource> = db_vehicles.iter().collect();
        Self::build_with_history_refs(cached_vehicles, &refs, vehicle_histories)
    }

    pub fn build_with_history_refs(
        cached_vehicles: &[&'a DatabaseResource],
        db_vehicles: &[&DatabaseResource],
        vehicle_histories: &[&DatabaseResource],
    ) -> Self {
        // Exclude MERGED rows and rank newest-first preferring (updatedAt, version)
        // over external_content.createdTime, then id, so lowest index in any union
        // component always represents the latest canonical VehicleResource record.
        let mut ranked: Vec<(
            (
                Option<DateTime<Utc>>,
                Option<i64>,
                Option<DateTime<Utc>>,
                Option<i32>,
            ),
            &'a DatabaseResource,
        )> = cached_vehicles
            .iter()
            .copied()
            .filter(|res| !is_vehicle_merged(res))
            .map(|res| (extract_vehicle_sort_key(res), res))
            .collect();
        ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0));

        let cap = ranked.len();
        let canonical_vehicles: Vec<&'a DatabaseResource> =
            ranked.into_iter().map(|(_, r)| r).collect();
        let parent: Vec<usize> = (0..cap).collect();
        let component_vids: Vec<FxHashSet<String>> = vec![FxHashSet::default(); cap];

        let mut idx = Self {
            canonical_count: cap,
            canonical_vehicles,
            parent,
            component_vids,
            by_db_id: FxHashMap::with_capacity_and_hasher(cap, Default::default()),
            by_vehicle_id: FxHashMap::with_capacity_and_hasher(cap, Default::default()),
            by_vehicle_number: FxHashMap::with_capacity_and_hasher(cap, Default::default()),
            by_canonical_plate: FxHashMap::with_capacity_and_hasher(cap, Default::default()),
            by_external_id: FxHashMap::default(),
            by_external_number: FxHashMap::default(),
            by_external_canonical: FxHashMap::default(),
            external_vids: FxHashMap::default(),
        };

        for pos in 0..cap {
            let res = idx.canonical_vehicles[pos];
            let (db_id, v_ids, v_nums, canons) = extract_vehicle_identifiers(res);
            idx.link_canonical_group(
                db_id.as_slice(),
                &v_ids,
                &v_nums,
                &canons,
                Some(pos),
            );
        }

        // Link previous DB vehicle configurations back to their canonical vehicle.
        for db_v in db_vehicles {
            if is_vehicle_merged(db_v) {
                continue;
            }
            let (db_id, v_ids, v_nums, canons) = extract_vehicle_identifiers(db_v);
            idx.link_canonical_group(
                db_id.as_slice(),
                &v_ids,
                &v_nums,
                &canons,
                None,
            );
        }

        // Link all historical IDs/numbers recorded in VehicleHistoryResource linked lists
        // to ONE unified canonical component (or ONE external group) even when both ID & number changed,
        // without colliding with a distinct VehicleId that later reused an old plate.
        for hist_res in vehicle_histories {
            let Some(inner) = hist_res.inner_content.as_ref() else {
                continue;
            };
            let (h_db_ids, h_vids, h_nums) = extract_all_identifiers_from_history(inner);
            let mut h_canons: Vec<String> = h_nums
                .iter()
                .filter_map(|n| canonical_normalized_key(n))
                .collect();
            h_canons.sort();
            h_canons.dedup();

            if let Some(_root) =
                idx.link_canonical_group(&h_db_ids, &h_vids, &h_nums, &h_canons, None)
            {
                continue;
            }

            let fallback_key = inner
                .get("vehicleUid")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|uid| format!("hist:{}", uid))
                .or_else(|| h_vids.first().map(|id| format!("id:{}", id)))
                .or_else(|| h_nums.first().map(|n| format!("num:{}", n)));

            if let Some(default_key) = fallback_key {
                let mut existing_keys = Vec::new();
                for vid in &h_vids {
                    if let Some(k) = idx.by_external_id.get(vid) {
                        existing_keys.push(k.clone());
                    }
                }
                for num in &h_nums {
                    if let Some(k) = idx.by_external_number.get(num) {
                        if !idx.ext_has_vid_conflict_slice(k, &h_vids) {
                            existing_keys.push(k.clone());
                        }
                    }
                }
                for c in &h_canons {
                    if let Some(k) = idx.by_external_canonical.get(c) {
                        if !idx.ext_has_vid_conflict_slice(k, &h_vids) {
                            existing_keys.push(k.clone());
                        }
                    }
                }
                let unified_key = if existing_keys.is_empty() {
                    default_key
                } else {
                    let chosen = existing_keys[0].clone();
                    for old_k in existing_keys.into_iter().skip(1) {
                        if old_k != chosen {
                            idx.rekey_external(&old_k, &chosen);
                        }
                    }
                    chosen
                };

                {
                    let vids_entry = idx.external_vids.entry(unified_key.clone()).or_default();
                    for vid in &h_vids {
                        vids_entry.insert(vid.clone());
                    }
                }
                for vid in &h_vids {
                    idx.by_external_id.insert(vid.clone(), unified_key.clone());
                }
                for num in h_nums {
                    let keep_existing = idx
                        .by_external_number
                        .get(&num)
                        .is_some_and(|k| idx.ext_has_vid_conflict_slice(k, &h_vids));
                    if !keep_existing {
                        idx.by_external_number.insert(num, unified_key.clone());
                    }
                }
                for c in h_canons {
                    let keep_existing = idx
                        .by_external_canonical
                        .get(&c)
                        .is_some_and(|k| idx.ext_has_vid_conflict_slice(k, &h_vids));
                    if !keep_existing {
                        idx.by_external_canonical.insert(c, unified_key.clone());
                    }
                }
            }
        }

        // Normalize all canonical maps to compressed DisjointSet roots without cloning `parent`.
        for i in 0..idx.parent.len() {
            let _ = idx.find_root(i);
        }
        for v in idx.by_db_id.values_mut() {
            *v = idx.parent[*v];
        }
        for v in idx.by_vehicle_id.values_mut() {
            *v = idx.parent[*v];
        }
        for v in idx.by_vehicle_number.values_mut() {
            *v = idx.parent[*v];
        }
        for v in idx.by_canonical_plate.values_mut() {
            *v = idx.parent[*v];
        }

        idx
    }

    fn find_root(&mut self, mut x: usize) -> usize {
        while self.parent[x] != x {
            let gp = self.parent[self.parent[x]];
            self.parent[x] = gp;
            x = self.parent[x];
        }
        x
    }

    fn find_root_immutable(&self, mut x: usize) -> usize {
        while self.parent[x] != x {
            x = self.parent[x];
        }
        x
    }

    fn union_keep_min(&mut self, a: usize, b: usize) -> usize {
        let ra = self.find_root(a);
        let rb = self.find_root(b);
        if ra == rb {
            return ra;
        }
        let (keep, drop) = if ra < rb { (ra, rb) } else { (rb, ra) };
        self.parent[drop] = keep;
        let dropped_vids = std::mem::take(&mut self.component_vids[drop]);
        self.component_vids[keep].extend(dropped_vids);
        keep
    }

    fn has_vid_conflict_slice(&self, idx: usize, cand_vids: &[String]) -> bool {
        if cand_vids.is_empty() {
            return false;
        }
        let root = self.find_root_immutable(idx);
        let exist = &self.component_vids[root];
        !exist.is_empty() && !cand_vids.iter().any(|cv| exist.contains(cv))
    }

    fn has_vid_conflict_str(&self, idx: usize, cand_vid: &str) -> bool {
        let root = self.find_root_immutable(idx);
        let exist = &self.component_vids[root];
        !exist.is_empty() && !exist.contains(cand_vid)
    }

    fn ext_has_vid_conflict_slice(&self, ext_key: &str, cand_vids: &[String]) -> bool {
        if cand_vids.is_empty() {
            return false;
        }
        self.external_vids
            .get(ext_key)
            .is_some_and(|exist| !exist.is_empty() && !cand_vids.iter().any(|cv| exist.contains(cv)))
    }

    fn ext_has_vid_conflict_str(&self, ext_key: &str, cand_vid: &str) -> bool {
        self.external_vids
            .get(ext_key)
            .is_some_and(|exist| !exist.is_empty() && !exist.contains(cand_vid))
    }

    fn rekey_external(&mut self, old_key: &str, new_key: &str) {
        for v in self.by_external_id.values_mut() {
            if v == old_key {
                *v = new_key.to_string();
            }
        }
        for v in self.by_external_number.values_mut() {
            if v == old_key {
                *v = new_key.to_string();
            }
        }
        for v in self.by_external_canonical.values_mut() {
            if v == old_key {
                *v = new_key.to_string();
            }
        }
        if let Some(old_vids) = self.external_vids.remove(old_key) {
            self.external_vids
                .entry(new_key.to_string())
                .or_default()
                .extend(old_vids);
        }
    }

    fn link_canonical_group(
        &mut self,
        db_ids: &[i32],
        v_ids: &[String],
        v_nums: &[String],
        canons: &[String],
        seed_idx: Option<usize>,
    ) -> Option<usize> {
        let mut matched: Vec<usize> = seed_idx.into_iter().collect();

        for id in db_ids {
            if let Some(&idx) = self.by_db_id.get(id) {
                matched.push(idx);
            }
        }
        for vid in v_ids {
            if let Some(&idx) = self.by_vehicle_id.get(vid) {
                matched.push(idx);
            }
        }
        for num in v_nums {
            if let Some(&idx) = self.by_vehicle_number.get(num) {
                if !self.has_vid_conflict_slice(idx, v_ids) {
                    matched.push(idx);
                }
            }
        }
        for c in canons {
            if let Some(&idx) = self.by_canonical_plate.get(c) {
                if !self.has_vid_conflict_slice(idx, v_ids) {
                    matched.push(idx);
                }
            }
        }

        let first = *matched.first()?;
        let mut root = self.find_root(first);
        for other in matched.into_iter().skip(1) {
            root = self.union_keep_min(root, other);
        }

        for vid in v_ids {
            self.component_vids[root].insert(vid.clone());
        }
        for &id in db_ids {
            self.by_db_id.insert(id, root);
        }
        for vid in v_ids {
            self.by_vehicle_id.insert(vid.clone(), root);
        }
        for num in v_nums {
            let keep_existing = self
                .by_vehicle_number
                .get(num)
                .is_some_and(|&exist_idx| self.has_vid_conflict_slice(exist_idx, v_ids));
            if !keep_existing {
                self.by_vehicle_number.insert(num.clone(), root);
            }
        }
        for c in canons {
            let keep_existing = self
                .by_canonical_plate
                .get(c)
                .is_some_and(|&exist_idx| self.has_vid_conflict_slice(exist_idx, v_ids));
            if !keep_existing {
                self.by_canonical_plate.insert(c.clone(), root);
            }
        }

        Some(root)
    }

    pub fn register_bill_vehicle_with_norm(
        &mut self,
        vid_trimmed: Option<&str>,
        raw_or_norm_num: Option<&str>,
    ) {
        let norm = raw_or_norm_num.and_then(normalize_vehicle_number);
        let canon = raw_or_norm_num
            .and_then(canonical_normalized_key)
            .or_else(|| norm.as_deref().and_then(canonical_normalized_key));

        // Do not union two distinct canonical VehicleResources via bill fields,
        // and never collide on a reused plate when both records have distinct VehicleIds.
        let canonical_root = vid_trimmed
            .and_then(|vid| self.by_vehicle_id.get(vid).copied())
            .or_else(|| {
                norm.as_deref()
                    .and_then(|n| self.by_vehicle_number.get(n).copied())
                    .filter(|&idx| !vid_trimmed.is_some_and(|vid| self.has_vid_conflict_str(idx, vid)))
            })
            .or_else(|| {
                canon
                    .as_deref()
                    .and_then(|c| self.by_canonical_plate.get(c).copied())
                    .filter(|&idx| !vid_trimmed.is_some_and(|vid| self.has_vid_conflict_str(idx, vid)))
            })
            .map(|idx| self.find_root(idx));

        if let Some(root) = canonical_root {
            if let Some(vid) = vid_trimmed {
                self.by_vehicle_id.entry(vid.to_string()).or_insert(root);
                self.component_vids[root].insert(vid.to_string());
            }
            if let Some(n) = norm {
                self.by_vehicle_number.entry(n).or_insert(root);
            }
            if let Some(c) = canon {
                self.by_canonical_plate.entry(c).or_insert(root);
            }
            return;
        }

        let mut ext_keys = Vec::new();
        if let Some(vid) = vid_trimmed {
            if let Some(k) = self.by_external_id.get(vid) {
                ext_keys.push(k.clone());
            }
        }
        if let Some(ref n) = norm {
            if let Some(k) = self.by_external_number.get(n) {
                if !vid_trimmed.is_some_and(|vid| self.ext_has_vid_conflict_str(k, vid)) {
                    ext_keys.push(k.clone());
                }
            }
        }
        if let Some(ref c) = canon {
            if let Some(k) = self.by_external_canonical.get(c) {
                if !vid_trimmed.is_some_and(|vid| self.ext_has_vid_conflict_str(k, vid)) {
                    ext_keys.push(k.clone());
                }
            }
        }

        let plate_conflicts_existing = vid_trimmed.is_some_and(|vid| {
            norm.as_deref().is_some_and(|n| {
                self.by_vehicle_number
                    .get(n)
                    .is_some_and(|&idx| self.has_vid_conflict_str(idx, vid))
                    || self
                        .by_external_number
                        .get(n)
                        .is_some_and(|k| self.ext_has_vid_conflict_str(k, vid))
            }) || canon.as_deref().is_some_and(|c| {
                self.by_canonical_plate
                    .get(c)
                    .is_some_and(|&idx| self.has_vid_conflict_str(idx, vid))
                    || self
                        .by_external_canonical
                        .get(c)
                        .is_some_and(|k| self.ext_has_vid_conflict_str(k, vid))
            })
        });

        let ext_key = if let Some(first) = ext_keys.first().cloned() {
            for other in ext_keys.into_iter().skip(1) {
                if other != first {
                    self.rekey_external(&other, &first);
                }
            }
            Some(first)
        } else if plate_conflicts_existing {
            vid_trimmed.map(|vid| format!("id:{vid}"))
        } else {
            canon
                .as_ref()
                .map(|c| format!("canon:{c}"))
                .or_else(|| norm.as_ref().map(|n| format!("num:{n}")))
                .or_else(|| vid_trimmed.map(|vid| format!("id:{vid}")))
        };

        if let Some(key) = ext_key {
            if let Some(vid) = vid_trimmed {
                self.by_external_id.insert(vid.to_string(), key.clone());
                self.external_vids
                    .entry(key.clone())
                    .or_default()
                    .insert(vid.to_string());
            }
            if let Some(n) = norm {
                let keep_existing = vid_trimmed.is_some_and(|vid| {
                    self.by_external_number
                        .get(&n)
                        .is_some_and(|k| self.ext_has_vid_conflict_str(k, vid))
                });
                if !keep_existing {
                    self.by_external_number.insert(n, key.clone());
                }
            }
            if let Some(c) = canon {
                let keep_existing = vid_trimmed.is_some_and(|vid| {
                    self.by_external_canonical
                        .get(&c)
                        .is_some_and(|k| self.ext_has_vid_conflict_str(k, vid))
                });
                if !keep_existing {
                    self.by_external_canonical.insert(c, key);
                }
            }
        }
    }

    pub fn resolve(
        &self,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
    ) -> Option<VehicleKey> {
        let vid_trimmed = vehicle_id.map(str::trim).filter(|s| !s.is_empty());
        let norm = vehicle_number.and_then(normalize_vehicle_number_cow);
        let mut stack_buf = [0u8; 32];
        let canon = match vehicle_number.and_then(|v| canonical_normalized_key_stack(v, &mut stack_buf)) {
            Some(c) => Some(c),
            None => norm
                .as_deref()
                .and_then(|n| canonical_normalized_key_stack(n, &mut stack_buf)),
        };
        self.resolve_with_keys(vid_trimmed, norm.as_deref(), canon)
    }

    pub fn resolve_with_norm(
        &self,
        vid_trimmed: Option<&str>,
        norm: Option<&str>,
    ) -> Option<VehicleKey> {
        let mut stack_buf = [0u8; 32];
        let canon = norm.and_then(|n| canonical_normalized_key_stack(n, &mut stack_buf));
        self.resolve_with_keys(vid_trimmed, norm, canon)
    }

    pub fn resolve_with_keys(
        &self,
        vid_trimmed: Option<&str>,
        norm: Option<&str>,
        canon: Option<&str>,
    ) -> Option<VehicleKey> {
        if let Some(vid) = vid_trimmed {
            if let Some(&idx) = self.by_vehicle_id.get(vid) {
                return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
            }
        }

        let mut plate_conflict = false;
        if let Some(n) = norm {
            if let Some(&idx) = self.by_vehicle_number.get(n) {
                if vid_trimmed.is_some_and(|vid| self.has_vid_conflict_str(idx, vid)) {
                    plate_conflict = true;
                } else {
                    return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
                }
            }
        }
        if let Some(c) = canon {
            if let Some(&idx) = self.by_canonical_plate.get(c) {
                if vid_trimmed.is_some_and(|vid| self.has_vid_conflict_str(idx, vid)) {
                    plate_conflict = true;
                } else {
                    return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
                }
            }
        }

        if let Some(vid) = vid_trimmed {
            if let Ok(db_id) = vid.parse::<i32>() {
                if let Some(&idx) = self.by_db_id.get(&db_id) {
                    return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
                }
            }
            if let Some(ext) = self.by_external_id.get(vid) {
                return Some(VehicleKey::External(ext.clone()));
            }
        }

        if let Some(n) = norm {
            if let Some(ext) = self.by_external_number.get(n) {
                if vid_trimmed.is_some_and(|vid| self.ext_has_vid_conflict_str(ext, vid)) {
                    plate_conflict = true;
                } else {
                    return Some(VehicleKey::External(ext.clone()));
                }
            }
        }
        if let Some(c) = canon {
            if let Some(ext) = self.by_external_canonical.get(c) {
                if vid_trimmed.is_some_and(|vid| self.ext_has_vid_conflict_str(ext, vid)) {
                    plate_conflict = true;
                } else {
                    return Some(VehicleKey::External(ext.clone()));
                }
            }
        }

        if plate_conflict {
            if let Some(vid) = vid_trimmed {
                return Some(VehicleKey::External(format!("id:{vid}")));
            }
        }

        if let Some(c) = canon {
            return Some(VehicleKey::External(format!("canon:{c}")));
        }
        if let Some(n) = norm {
            return Some(VehicleKey::External(format!("num:{n}")));
        }

        vid_trimmed.map(|vid| VehicleKey::External(format!("id:{vid}")))
    }
}

pub fn extract_bill_bs_date(inner: &Value, external: Option<&Value>) -> Option<String> {
    let raw = ["periodStart", "billingDate", "paidAt", "periodEnd"]
        .into_iter()
        .find_map(|key| {
            inner
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.starts_with('<'))
        })
        .or_else(|| {
            external
                .and_then(|ext| ext.get("createdTime"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })?;

    let (by, bm, bd) = ad_date_str_to_bs_ymd(raw)?;
    let mut stack = [0u8; 10];
    Some(format_ymd_str(by, bm, bd, &mut stack).to_string())
}

pub fn is_member_record_within_fiscal_year(
    member: &DatabaseResource,
    target_group_id: usize,
    target_rank: Option<i64>,
    custom_end_bs: Option<&str>,
    fy_config: &FiscalYearConfig,
) -> bool {
    if let Some(end_bs) = custom_end_bs {
        let member_date_raw = member
            .external_content
            .as_ref()
            .and_then(|ext| ext.get("createdTime"))
            .and_then(Value::as_str)
            .or_else(|| {
                member
                    .inner_content
                    .as_ref()
                    .and_then(|inner| inner.get("taggedAt"))
                    .and_then(Value::as_str)
            });
        if let Some((by, bm, bd)) = member_date_raw.and_then(ad_date_str_to_bs_ymd) {
            let mut stack = [0u8; 10];
            let member_bs = format_ymd_str(by, bm, bd, &mut stack);
            return member_bs <= end_bs;
        }
    }

    let member_fy = member
        .inner_content
        .as_ref()
        .and_then(|inner| {
            extract_string_or_int(inner.get("fiscalYear"))
                .or_else(|| extract_string_or_int(inner.get("fiscalYearId")))
        })
        .or_else(|| {
            member
                .external_content
                .as_ref()
                .and_then(|ext| ext.get("createdTime"))
                .and_then(Value::as_str)
                .or_else(|| {
                    member
                        .inner_content
                        .as_ref()
                        .and_then(|inner| inner.get("taggedAt"))
                        .and_then(Value::as_str)
                })
                .and_then(|raw| fy_config.infer_fiscal_year_from_date_str(raw))
        });

    let Some(member_fy) = member_fy else {
        return true;
    };

    let (member_gid, member_rank) = fy_config.lookup_group_and_rank(&member_fy);
    if member_gid == Some(target_group_id) {
        return true;
    }

    if let (Some(mr), Some(tr)) = (member_rank, target_rank) {
        if mr > tr {
            return false;
        }
    }

    true
}

pub fn extract_normalized_number_from_vehicle(inner: &Value) -> Option<String> {
    inner
        .get("VehicleNumber")
        .and_then(Value::as_str)
        .and_then(normalize_vehicle_number)
        .or_else(|| {
            inner
                .get("NormalizedVehicleNumber")
                .and_then(Value::as_str)
                .and_then(normalize_vehicle_number)
        })
}

fn extract_vehicle_sort_key(
    resource: &DatabaseResource,
) -> (
    Option<DateTime<Utc>>,
    Option<i64>,
    Option<DateTime<Utc>>,
    Option<i32>,
) {
    let parse_rfc3339 = |v: Option<&Value>| {
        v.and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc))
    };
    let updated_at = resource
        .inner_content
        .as_ref()
        .and_then(|inner| {
            parse_rfc3339(inner.get("updatedAt"))
                .or_else(|| parse_rfc3339(inner.get("updated_at")))
        })
        .or_else(|| {
            resource.external_content.as_ref().and_then(|ext| {
                parse_rfc3339(ext.get("updatedTime"))
                    .or_else(|| parse_rfc3339(ext.get("updatedAt")))
            })
        });
    let version = resource.inner_content.as_ref().and_then(|inner| {
        inner
            .get("version")
            .or_else(|| inner.get("Version"))
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
    });
    let created_time = resource
        .external_content
        .as_ref()
        .and_then(|ext| parse_rfc3339(ext.get("createdTime")))
        .or_else(|| {
            resource
                .inner_content
                .as_ref()
                .and_then(|inner| parse_rfc3339(inner.get("createdAt")))
        });
    (updated_at, version, created_time, resource.id)
}

pub fn extract_member_timestamp(resource: &DatabaseResource) -> Option<DateTime<Utc>> {
    let ext_raw = resource
        .external_content
        .as_ref()
        .and_then(|ext| ext.get("createdTime"))
        .and_then(Value::as_str)
        .map(str::trim);

    let fallback_raw = resource
        .inner_content
        .as_ref()
        .and_then(|inner| inner.get("taggedAt"))
        .and_then(Value::as_str)
        .map(str::trim);

    let raw = ext_raw.or(fallback_raw)?;
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

#[inline]
pub fn is_vehicle_displaced(inner: &Value) -> bool {
    if inner.get("isDisplaced").and_then(Value::as_bool) == Some(true)
        || inner.get("is_displaced").and_then(Value::as_bool) == Some(true)
    {
        return true;
    }

    if let Some(op_meta) = inner.get("operationalMetadata") {
        if op_meta
            .get("isDisplaced")
            .or_else(|| op_meta.get("is_displaced"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            return true;
        }
        if op_meta
            .get("tags")
            .and_then(Value::as_array)
            .is_some_and(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .any(|t| t.trim().eq_ignore_ascii_case("displaced"))
            })
        {
            return true;
        }
    }

    if let Some(meta) = inner.get("metadata") {
        if meta
            .get("isDisplaced")
            .or_else(|| meta.get("is_displaced"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            return true;
        }
        if meta
            .get("tags")
            .and_then(Value::as_array)
            .is_some_and(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .any(|t| t.trim().eq_ignore_ascii_case("displaced"))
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
                .any(|t| t.trim().eq_ignore_ascii_case("displaced"))
        })
    {
        return true;
    }

    inner
        .get("status")
        .or_else(|| inner.get("Registration").and_then(|r| r.get("Status")))
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("DISPLACED"))
}

fn collect_displaced_identity_sets(
    resources: &[&DatabaseResource],
) -> (FxHashSet<i32>, FxHashSet<String>, FxHashSet<String>) {
    let mut ids = FxHashSet::default();
    let mut vids = FxHashSet::default();
    let mut plates = FxHashSet::default();
    for res in resources {
        if let Some(id) = res.id {
            ids.insert(id);
        }
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        if let Some(vid) = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        {
            vids.insert(vid);
        }
        if let Some(vnum) = inner
            .get("VehicleNumber")
            .or_else(|| inner.get("NormalizedVehicleNumber"))
            .or_else(|| inner.get("vehicleNumber"))
            .and_then(Value::as_str)
        {
            if let Some(norm) = normalize_vehicle_number(vnum) {
                plates.insert(norm);
            }
            if let Some(canon) = canonical_normalized_key(vnum) {
                plates.insert(canon);
            }
        }
    }
    (ids, vids, plates)
}

fn resource_matches_displaced_identity(
    res: &DatabaseResource,
    ids: &FxHashSet<i32>,
    vids: &FxHashSet<String>,
    plates: &FxHashSet<String>,
) -> bool {
    if res.id.is_some_and(|id| ids.contains(&id)) {
        return true;
    }
    let Some(inner) = res.inner_content.as_ref() else {
        return false;
    };
    if extract_string_or_int(inner.get("VehicleId"))
        .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        .is_some_and(|v| vids.contains(&v))
    {
        return true;
    }
    if let Some(vnum) = inner
        .get("VehicleNumber")
        .or_else(|| inner.get("NormalizedVehicleNumber"))
        .or_else(|| inner.get("vehicleNumber"))
        .and_then(Value::as_str)
    {
        if normalize_vehicle_number_cow(vnum).is_some_and(|n| plates.contains(n.as_ref())) {
            return true;
        }
        let mut stack_buf = [0u8; 32];
        if canonical_normalized_key_stack(vnum, &mut stack_buf)
            .is_some_and(|c| plates.contains(c))
        {
            return true;
        }
    }
    false
}

#[inline]
pub fn is_member_displaced(inner: &Value) -> bool {
    inner
        .get("isDisplaced")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || inner
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("DISPLACED"))
}

pub fn collect_displaced_vehicles(
    members: Vec<&DatabaseResource>,
    index: &VehicleIndex<'_>,
    target_group_id: usize,
    target_rank: Option<i64>,
    custom_end_bs: Option<&str>,
    fy_config: &FiscalYearConfig,
) -> Vec<DatabaseResource> {
    if members.is_empty() {
        return Vec::new();
    }

    let mut latest_by_vehicle: FxHashMap<
        VehicleKey,
        (&DatabaseResource, Option<Option<DateTime<Utc>>>, bool),
    > = FxHashMap::with_capacity_and_hasher(members.len(), Default::default());

    for member in members {
        if !is_member_record_within_fiscal_year(
            member,
            target_group_id,
            target_rank,
            custom_end_bs,
            fy_config,
        ) {
            continue;
        }
        let Some(inner) = &member.inner_content else {
            continue;
        };

        let v_id = extract_string_or_int(inner.get("vehicleId"))
            .or_else(|| extract_string_or_int(inner.get("VehicleId")));
        let v_num = inner
            .get("vehicleNumber")
            .or_else(|| inner.get("VehicleNumber"))
            .and_then(Value::as_str);

        let Some(key) = index.resolve(v_id.as_deref(), v_num) else {
            continue;
        };

        let displaced = is_member_displaced(inner);
        match latest_by_vehicle.get_mut(&key) {
            None => {
                latest_by_vehicle.insert(key, (member, None, displaced));
            }
            Some((prev_member, prev_ts_opt, prev_displaced)) => {
                let prev_ts =
                    *prev_ts_opt.get_or_insert_with(|| extract_member_timestamp(prev_member));
                let new_ts = extract_member_timestamp(member);
                if (new_ts, member.id) > (prev_ts, prev_member.id) {
                    *prev_member = member;
                    *prev_ts_opt = Some(new_ts);
                    *prev_displaced = displaced;
                }
            }
        }
    }

    let mut displaced_pairs: Vec<(VehicleKey, DatabaseResource)> = latest_by_vehicle
        .into_iter()
        .filter_map(|(key, (member, _, is_displaced))| {
            if !is_displaced {
                return None;
            }
            let resource = match &key {
                VehicleKey::Canonical(idx) => index.canonical_vehicles[*idx].clone(),
                VehicleKey::External(_) => member.clone(),
            };
            Some((key, resource))
        })
        .collect();

    displaced_pairs.sort_by(|a, b| a.0.cmp(&b.0));
    displaced_pairs.into_iter().map(|(_, res)| res).collect()
}

pub fn synthesize_external_vehicle_resource(inner: &Value) -> DatabaseResource {
    let sangh_branch = extract_sangh_branch_from_value(inner);
    let vehicle_inner = inner.get("vehicle").cloned().unwrap_or_else(|| {
        let (v_id, v_num) = extract_bill_vehicle(inner);
        serde_json::json!({
            "id": v_id,
            "vehicleNumber": v_num,
            "sanghBranch": sangh_branch,
        })
    });

    DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::VehicleResource),
        inner_content: Some(vehicle_inner),
        external_content: None,
        sangh_branch,
    }
}

pub struct ComputedMemberBuckets {
    pub fiscal_year: String,
    pub fiscal_year_range: Option<FiscalYearDateRange>,
    pub total_users: Vec<DatabaseResource>,
    pub total_active_users: Vec<DatabaseResource>,
    pub new_users: Vec<DatabaseResource>,
    pub displaced_users: Vec<DatabaseResource>,
    pub inactive_year: Vec<DatabaseResource>,
    pub total_inactive_users: Vec<DatabaseResource>,
    pub date: Date,
}

pub struct MemberBucketRefs<'a> {
    pub fiscal_year: String,
    pub fiscal_year_range: Option<FiscalYearDateRange>,
    pub total_users: Vec<std::borrow::Cow<'a, DatabaseResource>>,
    pub total_active_users: Vec<std::borrow::Cow<'a, DatabaseResource>>,
    pub new_users: Vec<std::borrow::Cow<'a, DatabaseResource>>,
    pub displaced_users: Vec<&'a DatabaseResource>,
    pub inactive_year: Vec<std::borrow::Cow<'a, DatabaseResource>>,
    pub date: Date,
}

enum ResolvedEntry<'a> {
    Canonical(usize),
    External(&'a Value),
}

impl<'a> ResolvedEntry<'a> {
    fn into_resource(self, canonical_vehicles: &[&DatabaseResource]) -> DatabaseResource {
        match self {
            ResolvedEntry::Canonical(idx) => canonical_vehicles[idx].clone(),
            ResolvedEntry::External(inner) => synthesize_external_vehicle_resource(inner),
        }
    }

    fn to_cow(self, canonical_vehicles: &[&'a DatabaseResource]) -> std::borrow::Cow<'a, DatabaseResource> {
        match self {
            ResolvedEntry::Canonical(idx) => std::borrow::Cow::Borrowed(canonical_vehicles[idx]),
            ResolvedEntry::External(inner) => {
                std::borrow::Cow::Owned(synthesize_external_vehicle_resource(inner))
            }
        }
    }
}

struct ComputedKeyBuckets<'a> {
    fiscal_year: String,
    fiscal_year_range: Option<FiscalYearDateRange>,
    index: VehicleIndex<'a>,
    member_entries: FxHashMap<VehicleKey, ResolvedEntry<'a>>,
    active_keys: FxHashSet<VehicleKey>,
    billed_in_prior: FxHashSet<VehicleKey>,
    displaced: Vec<(VehicleKey, &'a DatabaseResource)>,
    date: Date,
}

fn has_explicit_displaced_tagging(res: &DatabaseResource) -> bool {
    let Some(inner) = res.inner_content.as_ref() else {
        return false;
    };
    inner
        .pointer("/vehicleManagement/displacedTagging/enabled")
        .and_then(Value::as_bool)
        .or_else(|| {
            inner
                .get("displacedTagging")
                .and_then(|d| d.get("enabled"))
                .and_then(Value::as_bool)
        })
        .is_some()
}

fn is_displaced_tagging_enabled_for_tenant(
    settings: &[&DatabaseResource],
    tenant: &TenantContext,
) -> bool {
    if tenant.is_unrestricted_all_branches() {
        return is_displaced_tagging_enabled_in_resources(settings.iter().copied());
    }
    let scoped_explicit: Vec<&DatabaseResource> = settings
        .iter()
        .copied()
        .filter(|s| tenant.allows_resource(s) && has_explicit_displaced_tagging(s))
        .collect();
    if !scoped_explicit.is_empty() {
        return is_displaced_tagging_enabled_in_resources(scoped_explicit);
    }
    let global_explicit: Vec<&DatabaseResource> = settings
        .iter()
        .copied()
        .filter(|s| {
            s.sangh_branch
                .as_deref()
                .is_none_or(|b| b.trim().is_empty())
                && s.inner_content
                    .as_ref()
                    .is_none_or(|inner| extract_sangh_branch_from_value(inner).is_none())
                && has_explicit_displaced_tagging(s)
        })
        .collect();
    if !global_explicit.is_empty() {
        return is_displaced_tagging_enabled_in_resources(global_explicit);
    }
    true
}

fn compute_member_key_buckets<'a>(
    query: &DashboardQuery,
    cache: &'a Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
    tenant: &TenantContext,
) -> ComputedKeyBuckets<'a> {
    let cached_vehicles: Vec<&DatabaseResource> = cache
        .read_all_scoped(ResourceName::VehicleResource, tenant)
        .unwrap_or_default()
        .into_iter()
        .filter(|v| !is_vehicle_merged(v))
        .collect();
    let scoped_db_vehicles: Vec<&DatabaseResource> = db_vehicles
        .iter()
        .filter(|v| tenant.allows_resource(v) && !is_vehicle_merged(v))
        .collect();
    let vehicle_histories: Vec<&DatabaseResource> = cache
        .read_all_scoped(ResourceName::VehicleHistoryResource, tenant)
        .unwrap_or_default();

    let mut index = VehicleIndex::build_with_history_refs(
        &cached_vehicles,
        &scoped_db_vehicles,
        &vehicle_histories,
    );

    let mut fy_config = cache
        .fy_config_for_tenant(tenant)
        .with_start_month_day(query.requested_start_month(), query.requested_start_day());

    let custom_range = if query.has_custom_date_range() {
        parse_custom_date_range(query.requested_start_date(), query.requested_end_date())
    } else {
        None
    };

    let bills: Vec<&DatabaseResource> = cache
        .read_all_scoped(ResourceName::BillResource, tenant)
        .unwrap_or_default();

    struct PreparedBill<'a> {
        v_id: Option<String>,
        norm_num: Option<String>,
        canon_plate: Option<String>,
        bill_fy: Option<String>,
        bill_bs_date: Option<String>,
        inner: &'a Value,
    }

    let mut prepared_bills: Vec<PreparedBill<'_>> = Vec::with_capacity(bills.len());

    for bill in bills {
        let Some(inner) = &bill.inner_content else {
            continue;
        };
        if is_bill_ignored(inner) {
            continue;
        }

        let (v_id, v_num) = extract_bill_vehicle(inner);
        let norm_num = v_num.as_deref().and_then(normalize_vehicle_number);
        let canon_plate = v_num
            .as_deref()
            .and_then(canonical_normalized_key)
            .or_else(|| norm_num.as_deref().and_then(canonical_normalized_key));

        if v_id.is_some() || norm_num.is_some() || canon_plate.is_some() {
            index.register_bill_vehicle_with_norm(
                v_id.as_deref(),
                v_num.as_deref().or(norm_num.as_deref()),
            );
        } else {
            continue;
        }

        let bill_fy = resolve_bill_fiscal_year(inner, &mut fy_config);
        let bill_bs_date = if custom_range.is_some() {
            extract_bill_bs_date(inner, bill.external_content.as_ref())
        } else {
            None
        };

        if bill_fy.is_none() && custom_range.is_none() {
            continue;
        }

        prepared_bills.push(PreparedBill {
            v_id,
            norm_num,
            canon_plate,
            bill_fy,
            bill_bs_date,
            inner,
        });
    }

    let target_fiscal_year = if let Some(ref cr) = custom_range {
        cr.fiscal_year.clone()
    } else {
        fy_config.resolve_target_fiscal_year_for_date(query.requested_fiscal_year(), current_date)
    };
    let fiscal_year_range = custom_range
        .clone()
        .or_else(|| fy_config.resolve_fiscal_year_range(&target_fiscal_year));

    let (target_group_id, target_rank) = fy_config.canonicalize(&target_fiscal_year);

    let mut member_entries: FxHashMap<VehicleKey, ResolvedEntry<'a>> =
        FxHashMap::with_capacity_and_hasher(prepared_bills.len(), Default::default());
    let mut active_keys: FxHashSet<VehicleKey> =
        FxHashSet::with_capacity_and_hasher(prepared_bills.len(), Default::default());
    let mut billed_in_prior: FxHashSet<VehicleKey> = FxHashSet::default();

    for pb in prepared_bills {
        let Some(vehicle_key) = index.resolve_with_keys(
            pb.v_id.as_deref(),
            pb.norm_num.as_deref(),
            pb.canon_plate.as_deref(),
        ) else {
            continue;
        };

        member_entries
            .entry(vehicle_key.clone())
            .or_insert(match vehicle_key {
                VehicleKey::Canonical(idx) => ResolvedEntry::Canonical(idx),
                VehicleKey::External(_) => ResolvedEntry::External(pb.inner),
            });

        if let Some(ref cr) = custom_range {
            if let Some(ref b_date) = pb.bill_bs_date {
                if b_date >= &cr.start_bs && b_date <= &cr.end_bs {
                    active_keys.insert(vehicle_key);
                } else if b_date < &cr.start_bs {
                    billed_in_prior.insert(vehicle_key);
                }
            }
            continue;
        }

        let Some(ref b_fy) = pb.bill_fy else {
            continue;
        };
        let (bill_group_id, bill_rank) = fy_config.canonicalize(b_fy);
        if bill_group_id == target_group_id {
            active_keys.insert(vehicle_key);
        } else if let (Some(br), Some(tr)) = (bill_rank, target_rank) {
            if br < tr {
                billed_in_prior.insert(vehicle_key);
            }
        }
    }

    let members: Vec<&DatabaseResource> = cache
        .read_all_scoped(ResourceName::MemberResource, tenant)
        .unwrap_or_default();
    let settings: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::SettingResource)
        .unwrap_or_default();
    let displaced_tagging_enabled = is_displaced_tagging_enabled_for_tenant(&settings, tenant);
    let displaced: Vec<(VehicleKey, &'a DatabaseResource)> = if displaced_tagging_enabled {
        let member_displaced = collect_displaced_refs(
            members,
            &index,
            target_group_id,
            target_rank,
            custom_range.as_ref().map(|r| r.end_bs.as_str()),
            &fy_config,
        );
        let mut scoped_displaced_vehicles: Vec<&'a DatabaseResource> = cached_vehicles
            .iter()
            .copied()
            .filter(|v| {
                v.resource_name.is_some()
                    && !is_vehicle_merged(v)
                    && v.inner_content
                        .as_ref()
                        .is_some_and(|i| !i.is_null() && is_vehicle_displaced(i))
            })
            .collect();
        scoped_displaced_vehicles.sort_by_key(|v| v.id.unwrap_or(0));
        // Deduplicate displaced vehicles by (VehicleId, canonical/normalized plate) keeping the latest row (BE-24)
        let mut seen_disp_vids: FxHashSet<String> = FxHashSet::default();
        let mut seen_disp_plates: FxHashSet<String> = FxHashSet::default();
        let mut deduped_displaced: Vec<&'a DatabaseResource> =
            Vec::with_capacity(scoped_displaced_vehicles.len());
        for v in scoped_displaced_vehicles.into_iter().rev() {
            let vid = v.inner_content.as_ref().and_then(|i| {
                narayani_core::extract_string_or_int(i.get("VehicleId").or_else(|| i.get("vehicleId")))
            });
            let plate_key = v
                .inner_content
                .as_ref()
                .and_then(|i| {
                    i.get("VehicleNumber")
                        .or_else(|| i.get("vehicleNumber"))
                        .and_then(Value::as_str)
                })
                .and_then(|raw| {
                    let mut sbuf = [0u8; 32];
                    narayani_plate::canonical_normalized_key_stack(raw, &mut sbuf)
                        .map(str::to_string)
                        .or_else(|| {
                            narayani_core::normalize_vehicle_number_cow(raw)
                                .filter(|norm| !norm.is_empty())
                                .map(|norm| norm.into_owned())
                        })
                });
            let vid_dup = vid
                .as_deref()
                .is_some_and(|id| !id.is_empty() && seen_disp_vids.contains(id));
            let plate_dup = plate_key
                .as_deref()
                .is_some_and(|pk| !pk.is_empty() && seen_disp_plates.contains(pk));
            if vid_dup || plate_dup {
                continue;
            }
            if let Some(id) = vid.filter(|s| !s.is_empty()) {
                seen_disp_vids.insert(id);
            }
            if let Some(pk) = plate_key.filter(|s| !s.is_empty()) {
                seen_disp_plates.insert(pk);
            }
            deduped_displaced.push(v);
        }
        deduped_displaced.reverse();
        let scoped_displaced_vehicles = deduped_displaced;
        let (disp_ids, disp_vids, disp_plates) =
            collect_displaced_identity_sets(&scoped_displaced_vehicles);

        let mut out: Vec<(VehicleKey, &'a DatabaseResource)> = scoped_displaced_vehicles
            .into_iter()
            .map(|v| (VehicleKey::External(format!("veh:{}", v.id.unwrap_or(0))), v))
            .collect();
        for (key, res) in member_displaced {
            if !resource_matches_displaced_identity(res, &disp_ids, &disp_vids, &disp_plates) {
                out.push((key, res));
            }
        }
        out
    } else {
        Vec::new()
    };

    ComputedKeyBuckets {
        fiscal_year: target_fiscal_year,
        fiscal_year_range,
        index,
        member_entries,
        active_keys,
        billed_in_prior,
        displaced,
        date: current_date,
    }
}

fn collect_displaced_refs<'a>(
    members: Vec<&'a DatabaseResource>,
    index: &VehicleIndex<'a>,
    target_group_id: usize,
    target_rank: Option<i64>,
    custom_end_bs: Option<&str>,
    fy_config: &FiscalYearConfig,
) -> Vec<(VehicleKey, &'a DatabaseResource)> {
    if members.is_empty() {
        return Vec::new();
    }

    let mut latest_by_vehicle: FxHashMap<
        VehicleKey,
        (&'a DatabaseResource, Option<Option<DateTime<Utc>>>, bool),
    > = FxHashMap::with_capacity_and_hasher(members.len(), Default::default());

    for member in members {
        if !is_member_record_within_fiscal_year(
            member,
            target_group_id,
            target_rank,
            custom_end_bs,
            fy_config,
        ) {
            continue;
        }
        let Some(inner) = &member.inner_content else {
            continue;
        };

        let v_id = extract_string_or_int(inner.get("vehicleId"))
            .or_else(|| extract_string_or_int(inner.get("VehicleId")));
        let v_num = inner
            .get("vehicleNumber")
            .or_else(|| inner.get("VehicleNumber"))
            .and_then(Value::as_str);

        let Some(key) = index.resolve(v_id.as_deref(), v_num) else {
            continue;
        };

        let displaced = is_member_displaced(inner);
        match latest_by_vehicle.get_mut(&key) {
            None => {
                latest_by_vehicle.insert(key, (member, None, displaced));
            }
            Some((prev_member, prev_ts_opt, prev_displaced)) => {
                let prev_ts =
                    *prev_ts_opt.get_or_insert_with(|| extract_member_timestamp(prev_member));
                let new_ts = extract_member_timestamp(member);
                if (new_ts, member.id) > (prev_ts, prev_member.id) {
                    *prev_member = member;
                    *prev_ts_opt = Some(new_ts);
                    *prev_displaced = displaced;
                }
            }
        }
    }

    let mut displaced_pairs: Vec<(VehicleKey, &'a DatabaseResource)> = latest_by_vehicle
        .into_iter()
        .filter_map(|(key, (member, _, is_displaced))| {
            if !is_displaced {
                return None;
            }
            let res_ref = match &key {
                VehicleKey::Canonical(idx) => index.canonical_vehicles[*idx],
                VehicleKey::External(_) => member,
            };
            Some((key, res_ref))
        })
        .collect();

    displaced_pairs.sort_by(|a, b| a.0.cmp(&b.0));
    displaced_pairs
}

pub fn compute_member_buckets(
    query: &DashboardQuery,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
) -> ComputedMemberBuckets {
    compute_member_buckets_with_tenant(
        query,
        cache,
        db_vehicles,
        current_date,
        &TenantContext::SuperAdmin,
    )
}

pub fn compute_member_buckets_with_tenant(
    query: &DashboardQuery,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
    tenant: &TenantContext,
) -> ComputedMemberBuckets {
    let kb = compute_member_key_buckets(query, cache, db_vehicles, current_date, tenant);

    let mut member_pairs: Vec<(VehicleKey, ResolvedEntry<'_>)> =
        kb.member_entries.into_iter().collect();
    member_pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let mut total_users = Vec::with_capacity(member_pairs.len());
    let mut total_active_users = Vec::with_capacity(kb.active_keys.len());
    let mut new_users = Vec::new();
    let mut inactive_year = Vec::with_capacity(member_pairs.len().saturating_sub(kb.active_keys.len()));

    for (key, entry) in member_pairs {
        let res = entry.into_resource(&kb.index.canonical_vehicles);
        let is_blacklisted = res
            .inner_content
            .as_ref()
            .is_some_and(narayani_core::is_vehicle_blacklisted);
        if kb.active_keys.contains(&key) {
            if !kb.billed_in_prior.contains(&key) {
                new_users.push(res.clone());
            }
            total_active_users.push(res.clone());
        } else if !is_blacklisted {
            inactive_year.push(res.clone());
        }
        total_users.push(res);
    }

    let displaced_users: Vec<DatabaseResource> = kb
        .displaced
        .into_iter()
        .map(|(_, res)| res.clone())
        .collect();
    let total_inactive_users = inactive_year.clone();

    ComputedMemberBuckets {
        fiscal_year: kb.fiscal_year,
        fiscal_year_range: kb.fiscal_year_range,
        total_users,
        total_active_users,
        new_users,
        displaced_users,
        inactive_year,
        total_inactive_users,
        date: kb.date,
    }
}

/// Zero-clone variant of `compute_member_buckets_with_tenant`: borrows canonical cached
/// `VehicleResource` records as `Cow::Borrowed(&DatabaseResource)` and only allocates for
/// unlinked external bill entries.
pub fn compute_member_bucket_refs_with_tenant<'a>(
    query: &DashboardQuery,
    cache: &'a Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
    tenant: &TenantContext,
) -> MemberBucketRefs<'a> {
    let kb = compute_member_key_buckets(query, cache, db_vehicles, current_date, tenant);

    let mut member_pairs: Vec<(VehicleKey, ResolvedEntry<'_>)> =
        kb.member_entries.into_iter().collect();
    member_pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let mut total_users = Vec::with_capacity(member_pairs.len());
    let mut total_active_users = Vec::with_capacity(kb.active_keys.len());
    let mut new_users = Vec::new();
    let mut inactive_year = Vec::with_capacity(member_pairs.len().saturating_sub(kb.active_keys.len()));

    let borrow_slice_item = |c: &std::borrow::Cow<'a, DatabaseResource>| -> std::borrow::Cow<'a, DatabaseResource> {
        match c {
            std::borrow::Cow::Borrowed(r) => std::borrow::Cow::Borrowed(r),
            std::borrow::Cow::Owned(r) => std::borrow::Cow::Owned(r.clone()),
        }
    };

    for (key, entry) in member_pairs {
        let cow_res = entry.to_cow(&kb.index.canonical_vehicles);
        let is_blacklisted = cow_res
            .inner_content
            .as_ref()
            .is_some_and(narayani_core::is_vehicle_blacklisted);
        if kb.active_keys.contains(&key) {
            if !kb.billed_in_prior.contains(&key) {
                new_users.push(borrow_slice_item(&cow_res));
            }
            total_active_users.push(borrow_slice_item(&cow_res));
        } else if !is_blacklisted {
            inactive_year.push(borrow_slice_item(&cow_res));
        }
        total_users.push(cow_res);
    }

    let displaced_users: Vec<&'a DatabaseResource> =
        kb.displaced.into_iter().map(|(_, res)| res).collect();

    MemberBucketRefs {
        fiscal_year: kb.fiscal_year,
        fiscal_year_range: kb.fiscal_year_range,
        total_users,
        total_active_users,
        new_users,
        displaced_users,
        inactive_year,
        date: kb.date,
    }
}

pub fn current_date() -> Date {
    let today = chrono::Local::now().date_naive();
    DateParams {
        year: today.year(),
        month: today.month() as i32,
        day: today.day() as i32,
    }
    .into()
}

pub fn compute_statistics_with_query(
    query: &DashboardQuery,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
) -> DashBoardStatistics {
    compute_statistics_with_query_and_tenant(
        query,
        cache,
        db_vehicles,
        current_date,
        &TenantContext::SuperAdmin,
    )
}

pub fn compute_statistics_with_query_and_tenant(
    query: &DashboardQuery,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
    tenant: &TenantContext,
) -> DashBoardStatistics {
    let kb = compute_member_key_buckets(query, cache, db_vehicles, current_date, tenant);
    let total_users_year = kb.member_entries.len();
    let total_active_users_year = kb.active_keys.len();
    let new_users_year = kb
        .active_keys
        .iter()
        .filter(|key| !kb.billed_in_prior.contains(*key))
        .count();
    let total_inactive_users_year = kb
        .member_entries
        .iter()
        .filter(|(key, entry)| {
            if kb.active_keys.contains(*key) {
                return false;
            }
            let is_blacklisted = match entry {
                ResolvedEntry::Canonical(idx) => kb.index.canonical_vehicles[*idx]
                    .inner_content
                    .as_ref()
                    .is_some_and(narayani_core::is_vehicle_blacklisted),
                ResolvedEntry::External(inner) => narayani_core::is_vehicle_blacklisted(inner),
            };
            !is_blacklisted
        })
        .count();

    DashBoardStatistics {
        fiscal_year: kb.fiscal_year,
        fiscal_year_range: kb.fiscal_year_range,
        total_users_year,
        total_active_users_year,
        new_users_year,
        displaced_users_year: kb.displaced.len(),
        total_inactive_users_year,
        date: kb.date,
    }
}

pub fn compute_statistics(
    fiscal_year: Option<&str>,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
) -> DashBoardStatistics {
    let query = DashboardQuery {
        fiscal_year: fiscal_year.map(str::to_string),
        ..Default::default()
    };
    compute_statistics_with_query(&query, cache, db_vehicles, current_date)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn vehicle_index_excludes_merged_and_prefers_updated_at_and_version_over_created_time() {
        let merged = DatabaseResource {
            id: Some(100),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-100",
                "VehicleNumber": "BA-1-PA-1000",
                "status": "MERGED",
                "updatedAt": "2026-12-22T00:00:00Z"
            })),
            external_content: Some(json!({ "createdTime": "2026-12-22T00:00:00Z" })),
            sangh_branch: None,
        };
        let newer_created_only = DatabaseResource {
            id: Some(200),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-200",
                "VehicleNumber": "BA-1-PA-2000"
            })),
            external_content: Some(json!({ "createdTime": "2026-12-20T00:00:00Z" })),
            sangh_branch: None,
        };
        let older_created_with_updated_at = DatabaseResource {
            id: Some(150),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-200",
                "VehicleNumber": "BA-1-PA-2001",
                "updatedAt": "2026-12-10T00:00:00Z"
            })),
            external_content: Some(json!({ "createdTime": "2026-01-01T00:00:00Z" })),
            sangh_branch: None,
        };
        let higher_version_no_updated_at = DatabaseResource {
            id: Some(301),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-300",
                "VehicleNumber": "BA-1-PA-3002",
                "version": 3
            })),
            external_content: Some(json!({ "createdTime": "2026-01-01T00:00:00Z" })),
            sangh_branch: None,
        };
        let lower_version_newer_created = DatabaseResource {
            id: Some(302),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-300",
                "VehicleNumber": "BA-1-PA-3001",
                "version": 1
            })),
            external_content: Some(json!({ "createdTime": "2026-12-21T00:00:00Z" })),
            sangh_branch: None,
        };

        let cached = vec![
            &merged,
            &newer_created_only,
            &older_created_with_updated_at,
            &higher_version_no_updated_at,
            &lower_version_newer_created,
        ];
        let idx = VehicleIndex::build_with_history_refs(&cached, &[], &[]);
        assert_eq!(idx.canonical_vehicles.len(), 4);
        assert!(idx
            .canonical_vehicles
            .iter()
            .all(|v| v.id != Some(100)));

        let v200 = idx.resolve(Some("V-200"), None).unwrap();
        let VehicleKey::Canonical(v200_idx) = v200 else {
            panic!("expected canonical V-200");
        };
        assert_eq!(idx.canonical_vehicles[v200_idx].id, Some(150));

        let v300 = idx.resolve(Some("V-300"), None).unwrap();
        let VehicleKey::Canonical(v300_idx) = v300 else {
            panic!("expected canonical V-300");
        };
        assert_eq!(idx.canonical_vehicles[v300_idx].id, Some(301));
    }

    #[test]
    fn vehicle_index_isolates_distinct_vehicle_ids_on_reused_plate() {
        let veh_a = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "A",
                "VehicleNumber": "KA-9-BA-0205"
            })),
            external_content: None,
            sangh_branch: None,
        };
        let veh_b = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "B",
                "VehicleNumber": "KA-9-BA-0204"
            })),
            external_content: None,
            sangh_branch: None,
        };
        // Older DB snapshot of A still carrying reused plate KA-9-BA-0204
        let db_a_old = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "A",
                "VehicleNumber": "KA-9-BA-0204"
            })),
            external_content: None,
            sangh_branch: None,
        };
        // History chain for A linking KA-9-BA-0204 -> KA-9-BA-0205
        let hist_a = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(json!({
                "schemaVersion": 1,
                "vehicleUid": "VUID-A",
                "currentDbId": 1,
                "currentVehicleId": "A",
                "currentVehicleNumber": "KA-9-BA-0205",
                "knownDbIds": [1],
                "knownVehicleIds": ["A"],
                "knownVehicleNumbers": ["KA-9-BA-0204", "KA-9-BA-0205"],
                "head": null
            })),
            external_content: None,
            sangh_branch: None,
        };

        let cached = vec![&veh_a, &veh_b];
        let db_refs = vec![&db_a_old];
        let hist_refs = vec![&hist_a];
        let mut idx = VehicleIndex::build_with_history_refs(&cached, &db_refs, &hist_refs);

        let key_a = idx.resolve(Some("A"), Some("KA-9-BA-0204")).unwrap();
        let key_b = idx.resolve(Some("B"), Some("KA-9-BA-0204")).unwrap();
        assert_ne!(key_a, key_b);

        // External bill vehicle C reusing plate KA-9-BA-0204 must not merge into B or A
        idx.register_bill_vehicle_with_norm(Some("C"), Some("KA-9-BA-0204"));
        let key_c = idx.resolve(Some("C"), Some("KA-9-BA-0204")).unwrap();
        assert_ne!(key_c, key_a);
        assert_ne!(key_c, key_b);
        assert_eq!(key_c, VehicleKey::External("id:C".to_string()));
        // Un-ID'd plate lookup stays on B (current holder of KA-9-BA-0204)
        assert_eq!(idx.resolve(None, Some("KA-9-BA-0204")), Some(key_b));
    }

    #[test]
    fn is_vehicle_displaced_checks_operational_metadata_and_honors_disabled_setting() {
        assert!(is_vehicle_displaced(&json!({
            "VehicleId": "1",
            "operationalMetadata": { "isDisplaced": true }
        })));
        assert!(is_vehicle_displaced(&json!({
            "VehicleId": "2",
            "operationalMetadata": { "tags": ["displaced"] }
        })));
        assert!(!is_vehicle_displaced(&json!({
            "VehicleId": "3",
            "operationalMetadata": { "isDisplaced": false }
        })));

        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "V-DISP",
                    "VehicleNumber": "BA-1-KA-7777",
                    "sanghBranch": "Tenant A",
                    "operationalMetadata": { "isDisplaced": true }
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghBranch": "Tenant A",
                    "vehicleManagement": { "displacedTagging": { "enabled": false } }
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        cache.write(
            ResourceName::SettingResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghBranch": "Tenant B",
                    "vehicleManagement": { "displacedTagging": { "enabled": true } }
                })),
                external_content: None,
                sangh_branch: Some("Tenant B".into()),
            },
        );

        let date: Date = DateParams {
            year: 2026,
            month: 12,
            day: 22,
        }
        .into();
        let tenant_a = TenantContext::tenant("Tenant A");
        let disabled_stats = compute_statistics_with_query_and_tenant(
            &DashboardQuery::default(),
            &cache,
            &[],
            date.clone(),
            &tenant_a,
        );
        assert_eq!(disabled_stats.displaced_users_year, 0);

        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghBranch": "Tenant A",
                    "vehicleManagement": { "displacedTagging": { "enabled": true } }
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        let enabled_stats = compute_statistics_with_query_and_tenant(
            &DashboardQuery::default(),
            &cache,
            &[],
            date,
            &tenant_a,
        );
        assert_eq!(enabled_stats.displaced_users_year, 1);
    }
}
