use chrono::{DateTime, Datelike, Utc};
pub use narayani_core::{
    extract_bill_vehicle, extract_sangh_branch_from_value, extract_string_or_int, is_bill_ignored,
    normalize_vehicle_number, TenantContext,
};
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_date::{
    ad_date_str_to_bs_ymd, parse_custom_date_range, resolve_bill_fiscal_year, Date, DateParams,
    FiscalYearConfig, FiscalYearDateRange,
};
use narayani_plate::canonical_normalized_key;
use narayani_settings::is_displaced_tagging_enabled_in_resources;
use narayani_storage::Cache;
use narayani_vehicle_history::extract_all_identifiers_from_history;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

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
    by_db_id: HashMap<i32, usize>,
    by_vehicle_id: HashMap<String, usize>,
    by_vehicle_number: HashMap<String, usize>,
    by_canonical_plate: HashMap<String, usize>,
    by_external_id: HashMap<String, String>,
    by_external_number: HashMap<String, String>,
    by_external_canonical: HashMap<String, String>,
}

fn extract_vehicle_identifiers(
    res: &DatabaseResource,
) -> (Option<i32>, Option<String>, Option<String>, Option<String>) {
    let v_id = res
        .inner_content
        .as_ref()
        .and_then(|inner| extract_string_or_int(inner.get("VehicleId")));
    let raw_num = res
        .inner_content
        .as_ref()
        .and_then(|inner| {
            inner
                .get("VehicleNumber")
                .or_else(|| inner.get("NormalizedVehicleNumber"))
                .and_then(Value::as_str)
        });
    let v_num = res
        .inner_content
        .as_ref()
        .and_then(extract_normalized_number_from_vehicle);
    let canon = raw_num
        .and_then(canonical_normalized_key)
        .or_else(|| v_num.as_deref().and_then(canonical_normalized_key));
    (res.id, v_id, v_num, canon)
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
        // Rank newest-first by (createdTime, id) so lowest index in any union component
        // always represents the latest canonical VehicleResource record.
        let mut ranked: Vec<(Option<DateTime<Utc>>, Option<i32>, &'a DatabaseResource)> =
            cached_vehicles
                .iter()
                .map(|&res| (extract_vehicle_created_time(res), res.id, res))
                .collect();
        ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

        let cap = ranked.len();
        let canonical_vehicles: Vec<&'a DatabaseResource> =
            ranked.into_iter().map(|(_, _, r)| r).collect();
        let parent: Vec<usize> = (0..cap).collect();

        let mut idx = Self {
            canonical_count: cap,
            canonical_vehicles,
            parent,
            by_db_id: HashMap::with_capacity(cap),
            by_vehicle_id: HashMap::with_capacity(cap),
            by_vehicle_number: HashMap::with_capacity(cap),
            by_canonical_plate: HashMap::with_capacity(cap),
            by_external_id: HashMap::new(),
            by_external_number: HashMap::new(),
            by_external_canonical: HashMap::new(),
        };

        for pos in 0..cap {
            let res = idx.canonical_vehicles[pos];
            let (db_id, v_id, v_num, canon) = extract_vehicle_identifiers(res);
            idx.link_canonical_group(
                db_id.as_slice(),
                v_id.as_slice(),
                v_num.as_slice(),
                canon.as_slice(),
                Some(pos),
            );
        }

        // Link previous DB vehicle configurations back to their canonical vehicle.
        for db_v in db_vehicles {
            let (db_id, v_id, v_num, canon) = extract_vehicle_identifiers(db_v);
            idx.link_canonical_group(
                db_id.as_slice(),
                v_id.as_slice(),
                v_num.as_slice(),
                canon.as_slice(),
                None,
            );
        }

        // Link all historical IDs/numbers recorded in VehicleHistoryResource linked lists
        // to ONE unified canonical component (or ONE external group) even when both ID & number changed.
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
                        existing_keys.push(k.clone());
                    }
                }
                for c in &h_canons {
                    if let Some(k) = idx.by_external_canonical.get(c) {
                        existing_keys.push(k.clone());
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

                for vid in h_vids {
                    idx.by_external_id.insert(vid, unified_key.clone());
                }
                for num in h_nums {
                    idx.by_external_number.insert(num, unified_key.clone());
                }
                for c in h_canons {
                    idx.by_external_canonical.insert(c, unified_key.clone());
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
        let (keep, drop) = if ra <= rb { (ra, rb) } else { (rb, ra) };
        self.parent[drop] = keep;
        keep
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
                matched.push(idx);
            }
        }
        for c in canons {
            if let Some(&idx) = self.by_canonical_plate.get(c) {
                matched.push(idx);
            }
        }

        let first = *matched.first()?;
        let mut root = self.find_root(first);
        for other in matched.into_iter().skip(1) {
            root = self.union_keep_min(root, other);
        }

        for &id in db_ids {
            self.by_db_id.insert(id, root);
        }
        for vid in v_ids {
            self.by_vehicle_id.insert(vid.clone(), root);
        }
        for num in v_nums {
            self.by_vehicle_number.insert(num.clone(), root);
        }
        for c in canons {
            self.by_canonical_plate.insert(c.clone(), root);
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

        // Do not union two distinct canonical VehicleResources via bill fields;
        // cross-ID/number linking of stored vehicles belongs to VehicleHistoryResource.
        let canonical_root = norm
            .as_deref()
            .and_then(|n| self.by_vehicle_number.get(n).copied())
            .or_else(|| {
                canon
                    .as_deref()
                    .and_then(|c| self.by_canonical_plate.get(c).copied())
            })
            .or_else(|| vid_trimmed.and_then(|vid| self.by_vehicle_id.get(vid).copied()))
            .map(|idx| self.find_root(idx));

        if let Some(root) = canonical_root {
            if let Some(vid) = vid_trimmed {
                self.by_vehicle_id.entry(vid.to_string()).or_insert(root);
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
        if let Some(ref n) = norm {
            if let Some(k) = self.by_external_number.get(n) {
                ext_keys.push(k.clone());
            }
        }
        if let Some(ref c) = canon {
            if let Some(k) = self.by_external_canonical.get(c) {
                ext_keys.push(k.clone());
            }
        }
        if let Some(vid) = vid_trimmed {
            if let Some(k) = self.by_external_id.get(vid) {
                ext_keys.push(k.clone());
            }
        }

        let ext_key = if let Some(first) = ext_keys.first().cloned() {
            for other in ext_keys.into_iter().skip(1) {
                if other != first {
                    self.rekey_external(&other, &first);
                }
            }
            Some(first)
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
            }
            if let Some(n) = norm {
                self.by_external_number.insert(n, key.clone());
            }
            if let Some(c) = canon {
                self.by_external_canonical.insert(c, key);
            }
        }
    }

    pub fn resolve(
        &self,
        vehicle_id: Option<&str>,
        vehicle_number: Option<&str>,
    ) -> Option<VehicleKey> {
        let vid_trimmed = vehicle_id.map(str::trim).filter(|s| !s.is_empty());
        let norm = vehicle_number.and_then(normalize_vehicle_number);
        let canon = vehicle_number
            .and_then(canonical_normalized_key)
            .or_else(|| norm.as_deref().and_then(canonical_normalized_key));
        self.resolve_with_keys(vid_trimmed, norm.as_deref(), canon.as_deref())
    }

    pub fn resolve_with_norm(
        &self,
        vid_trimmed: Option<&str>,
        norm: Option<&str>,
    ) -> Option<VehicleKey> {
        let canon = norm.and_then(canonical_normalized_key);
        self.resolve_with_keys(vid_trimmed, norm, canon.as_deref())
    }

    pub fn resolve_with_keys(
        &self,
        vid_trimmed: Option<&str>,
        norm: Option<&str>,
        canon: Option<&str>,
    ) -> Option<VehicleKey> {
        if let Some(n) = norm {
            if let Some(&idx) = self.by_vehicle_number.get(n) {
                return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
            }
        }
        if let Some(c) = canon {
            if let Some(&idx) = self.by_canonical_plate.get(c) {
                return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
            }
        }

        if let Some(vid) = vid_trimmed {
            if let Some(&idx) = self.by_vehicle_id.get(vid) {
                return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
            }
            if let Ok(db_id) = vid.parse::<i32>() {
                if let Some(&idx) = self.by_db_id.get(&db_id) {
                    return Some(VehicleKey::Canonical(self.find_root_immutable(idx)));
                }
            }
        }

        if let Some(n) = norm {
            if let Some(ext) = self.by_external_number.get(n) {
                return Some(VehicleKey::External(ext.clone()));
            }
        }
        if let Some(c) = canon {
            if let Some(ext) = self.by_external_canonical.get(c) {
                return Some(VehicleKey::External(ext.clone()));
            }
        }

        if let Some(vid) = vid_trimmed {
            if let Some(ext) = self.by_external_id.get(vid) {
                return Some(VehicleKey::External(ext.clone()));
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
    Some(format!("{:04}-{:02}-{:02}", by, bm, bd))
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
            let member_bs = format!("{:04}-{:02}-{:02}", by, bm, bd);
            return member_bs.as_str() <= end_bs;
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

fn extract_vehicle_created_time(resource: &DatabaseResource) -> Option<DateTime<Utc>> {
    let raw = resource
        .external_content
        .as_ref()
        .and_then(|ext| ext.get("createdTime"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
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
) -> (HashSet<i32>, HashSet<String>, HashSet<String>) {
    let mut ids = HashSet::new();
    let mut vids = HashSet::new();
    let mut plates = HashSet::new();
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
    ids: &HashSet<i32>,
    vids: &HashSet<String>,
    plates: &HashSet<String>,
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
        if normalize_vehicle_number(vnum).is_some_and(|n| plates.contains(&n)) {
            return true;
        }
        if canonical_normalized_key(vnum).is_some_and(|c| plates.contains(&c)) {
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

    let mut latest_by_vehicle: HashMap<
        VehicleKey,
        (&DatabaseResource, Option<Option<DateTime<Utc>>>, bool),
    > = HashMap::with_capacity(members.len());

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
    member_entries: HashMap<VehicleKey, ResolvedEntry<'a>>,
    active_keys: HashSet<VehicleKey>,
    billed_in_prior: HashSet<VehicleKey>,
    displaced: Vec<(VehicleKey, &'a DatabaseResource)>,
    date: Date,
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
        .unwrap_or_default();
    let scoped_db_vehicles: Vec<&DatabaseResource> = db_vehicles
        .iter()
        .filter(|v| tenant.allows_resource(v))
        .collect();
    let vehicle_histories: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default();

    let mut index = VehicleIndex::build_with_history_refs(
        &cached_vehicles,
        &scoped_db_vehicles,
        &vehicle_histories,
    );

    let settings: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::SettingResource)
        .unwrap_or_default();
    let mut fy_config = if !cache.is_reports_dirty()
        && query.requested_start_month().is_none()
        && query.requested_start_day().is_none()
    {
        cache.derived().fy_config.clone()
    } else {
        let mut cfg = FiscalYearConfig::from_settings(&settings)
            .with_start_month_day(query.requested_start_month(), query.requested_start_day());
        let billing_rules: Vec<&DatabaseResource> = cache
            .read_all(ResourceName::BillingRuleResource)
            .unwrap_or_default();
        cfg.apply_billing_rules(&billing_rules);
        cfg
    };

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

    let mut member_entries: HashMap<VehicleKey, ResolvedEntry<'a>> =
        HashMap::with_capacity(prepared_bills.len());
    let mut active_keys: HashSet<VehicleKey> = HashSet::with_capacity(prepared_bills.len());
    let mut billed_in_prior: HashSet<VehicleKey> = HashSet::new();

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
    let member_displaced = if is_displaced_tagging_enabled_in_resources(settings.iter().copied()) {
        collect_displaced_refs(
            members,
            &index,
            target_group_id,
            target_rank,
            custom_range.as_ref().map(|r| r.end_bs.as_str()),
            &fy_config,
        )
    } else {
        Vec::new()
    };

    let mut scoped_displaced_vehicles: Vec<&'a DatabaseResource> = cached_vehicles
        .iter()
        .copied()
        .filter(|v| {
            v.resource_name.is_some()
                && v.inner_content
                    .as_ref()
                    .is_some_and(|i| !i.is_null() && is_vehicle_displaced(i))
        })
        .collect();
    scoped_displaced_vehicles.sort_by_key(|v| v.id.unwrap_or(0));
    let (disp_ids, disp_vids, disp_plates) =
        collect_displaced_identity_sets(&scoped_displaced_vehicles);

    let mut displaced: Vec<(VehicleKey, &'a DatabaseResource)> = scoped_displaced_vehicles
        .into_iter()
        .map(|v| (VehicleKey::External(format!("veh:{}", v.id.unwrap_or(0))), v))
        .collect();
    for (key, res) in member_displaced {
        if !resource_matches_displaced_identity(res, &disp_ids, &disp_vids, &disp_plates) {
            displaced.push((key, res));
        }
    }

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

    let mut latest_by_vehicle: HashMap<
        VehicleKey,
        (&'a DatabaseResource, Option<Option<DateTime<Utc>>>, bool),
    > = HashMap::with_capacity(members.len());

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
        if kb.active_keys.contains(&key) {
            if !kb.billed_in_prior.contains(&key) {
                new_users.push(res.clone());
            }
            total_active_users.push(res.clone());
        } else {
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
        if kb.active_keys.contains(&key) {
            if !kb.billed_in_prior.contains(&key) {
                new_users.push(borrow_slice_item(&cow_res));
            }
            total_active_users.push(borrow_slice_item(&cow_res));
        } else {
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
    let total_inactive_users_year = total_users_year.saturating_sub(total_active_users_year);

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
