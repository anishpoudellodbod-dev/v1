use crate::derived::{
    json_matches_path, resource_name_index, str_contains_case_insensitive, BillingRuleIndex,
    DerivedReadIndexes, EffectivePermissionIndex, KnownBranchesSet, PrecomputedActiveFiscalYear,
    ResourceVersionEpoch, TenantCodeRegistry, UserDirectory, ValidBillCachePlateIndex,
    VehicleReadIndex, TRACKED_RESOURCE_COUNT,
};
use crate::report_index::ReportIndex;
use arc_swap::{ArcSwap, Guard};
use futures_util::future::join_all;
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_core::{
    extract_sangh_branch_from_resource, normalize_tenant_slug, normalize_vehicle_number_cow,
    split_sangh_branches, TenantContext,
};
use narayani_date::FiscalYearConfig;
use narayani_settings::{
    extract_active_fiscal_year_from_resources, load_settings_from_resources, AppSettings,
};
use narayani_vehicle_history::VehicleAliasMap;
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static CACHE_INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);

pub const MAX_MISSING_AUTHZ_ENTRIES: usize = 4096;
pub const DEFAULT_CACHE_LOAD_CONCURRENCY: usize = 6;

/// Cache-line-aligned atomic counter wrapper (`#[repr(align(64))]`) to eliminate false sharing
/// across cores on high-write resource version counters.
#[derive(Debug, Default)]
#[repr(align(64))]
pub struct CachePaddedAtomicU64(pub AtomicU64);

impl CachePaddedAtomicU64 {
    #[inline]
    pub const fn new(val: u64) -> Self {
        Self(AtomicU64::new(val))
    }

    #[inline]
    pub fn load(&self, order: Ordering) -> u64 {
        self.0.load(order)
    }

    #[inline]
    pub fn store(&self, val: u64, order: Ordering) {
        self.0.store(val, order);
    }
}

/// Bounded FIFO negative-cache set for missing role policies / user overrides.
#[derive(Debug, Clone)]
pub struct BoundedMissingSet<K: Eq + std::hash::Hash + Clone> {
    set: FxHashSet<K>,
    order: VecDeque<K>,
    max_entries: usize,
}

impl<K: Eq + std::hash::Hash + Clone> Default for BoundedMissingSet<K> {
    fn default() -> Self {
        Self::with_capacity(MAX_MISSING_AUTHZ_ENTRIES)
    }
}

impl<K: Eq + std::hash::Hash + Clone> BoundedMissingSet<K> {
    pub fn with_capacity(max_entries: usize) -> Self {
        let cap = max_entries.max(1);
        Self {
            set: FxHashSet::default(),
            order: VecDeque::new(),
            max_entries: cap,
        }
    }

    #[inline]
    pub fn contains(&self, key: &K) -> bool {
        self.set.contains(key)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.set.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    pub fn insert(&mut self, key: K) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        while self.set.len() >= self.max_entries {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            } else {
                self.set.clear();
                break;
            }
        }
        self.order.push_back(key.clone());
        self.set.insert(key)
    }

    pub fn remove(&mut self, key: &K) -> bool {
        if self.set.remove(key) {
            if let Some(pos) = self.order.iter().position(|k| k == key) {
                self.order.remove(pos);
            }
            true
        } else {
            false
        }
    }

    pub fn retain<F>(&mut self, mut keep: F)
    where
        F: FnMut(&K) -> bool,
    {
        self.set.retain(|k| keep(k));
        self.order.retain(|k| self.set.contains(k));
    }

    pub fn clear(&mut self) {
        self.set.clear();
        self.order.clear();
    }
}

pub struct Cache {
    instance_id: u64,
    pub cache: FxHashMap<ResourceName, HashMap<i32, DatabaseResource>>,
    fully_loaded: FxHashSet<ResourceName>,
    /// v1.0 role-per-tenant permission policies keyed by `(normalized_tenant_id, role_lower)`,
    /// kept isolated from `self.cache` so legacy `PermissionResource` session cache stays clean.
    pub role_policies: FxHashMap<(String, String), narayani_auth::RolePermissionResource>,
    /// v1.0 per-user permission overrides keyed by `(normalized_tenant_id, user_id)`.
    pub user_permission_overrides:
        FxHashMap<(String, i32), narayani_auth::UserPermissionOverrideResource>,
    permissions_hydrated: bool,
    permission_rows_hydrated: bool,
    /// Full PermissionResource rows cache (policies + overrides + legacy), kept separate
    /// from `self.cache[PermissionResource]` which acts as the active logged-in session cache.
    permission_rows_cache: FxHashMap<i32, DatabaseResource>,
    missing_role_policies: BoundedMissingSet<(String, String)>,
    missing_user_overrides: BoundedMissingSet<(String, i32)>,
    legacy_permissions_by_user: FxHashMap<i32, Option<DatabaseResource>>,
    /// Derived secondary indexes kept in sync on mutations/startup
    pub fy_config: FiscalYearConfig,
    pub report_index: ReportIndex,
    pub vehicle_aliases: VehicleAliasMap,
    /// Permanent memberNumber assignments keyed by `(tenant_slug_lower, canonical_vehicle_key)`.
    pub member_number_assignments: HashMap<(String, String), String>,
    /// Independent serial sequence counters keyed by `(sangh_code_upper, branch_code_upper)`.
    pub member_number_sequences: FxHashMap<(String, String), i32>,
    /// Independent bill receipt sequence counters keyed by `(tenant_slug_lower, branch_code_upper, billing_entity_id_upper, fiscal_year_short)`.
    pub bill_receipt_sequences: FxHashMap<(String, String, String, String), i32>,
    /// Monotonically incremented whenever `member_number_assignments` is mutated (for O(1) ETag).
    pub member_number_assignments_version: u64,
    /// Persisted distinct-vehicle links keyed by `(tenant_slug_lower, pair_hash)`.
    pub vehicle_distinct_links: FxHashMap<(String, String), (String, Option<String>, Option<String>)>,
    /// 24-hour idempotency response mirror keyed by `(tenant_slug_lower, endpoint, idempotency_key)`.
    /// Kept on SipHash `HashMap` because `idempotency_key` comes from untrusted HTTP headers.
    pub idempotency_cache:
        HashMap<(String, String, String), (String, u16, Value, chrono::DateTime<chrono::Utc>)>,
    /// Fingerprint of inputs when global member-number backfill last ran.
    pub member_number_backfill_fp: String,
    /// Allocation-free numeric epoch matching `member_number_backfill_fp`.
    pub member_number_backfill_epoch: Option<(u64, u64, u64, u64, u64, u64, usize, usize)>,
    settings_cache: Option<Arc<AppSettings>>,
    derived: ArcSwap<DerivedReadIndexes>,
    vehicle_id_index: FxHashMap<(String, String), i32>,
    vehicle_plate_index: FxHashMap<(String, String), i32>,
    history_by_db_id_index: FxHashMap<(String, i32), i32>,
    history_by_vid_index: FxHashMap<(String, String), i32>,
    history_by_plate_index: FxHashMap<(String, String), i32>,
    history_by_db_id_any: FxHashMap<i32, i32>,
    history_by_vid_any: FxHashMap<String, i32>,
    history_by_plate_any: FxHashMap<String, i32>,
    user_directory_raw: Vec<DatabaseResource>,
    user_version: u64,
    /// Per-user login lookup cache populated before full `UserResource` directory hydration,
    /// kept isolated from `user_version` so `/read/UserResource/all` and `/users/list` never
    /// treat single-user logins as a full directory sync. Kept on SipHash for untrusted emails.
    login_users_by_email: HashMap<String, DatabaseResource>,
    bills_fy_dirty: bool,
    dimensions_dirty: bool,
    aliases_dirty: bool,
    history_dirty: bool,
    history_dirty_ids: Vec<i32>,
    history_needs_full_rebuild: bool,
    categories_dirty: bool,
    settings_dirty: bool,
    branches_dirty: bool,
    bill_plate_index_dirty: bool,
    users_dirty: bool,
    vehicles_dirty: bool,
    rules_dirty: bool,
    version: u64,
    resource_versions: FxHashMap<ResourceName, u64>,
    cache_versions: Box<[CachePaddedAtomicU64; TRACKED_RESOURCE_COUNT]>,
    global_version_atomic: CachePaddedAtomicU64,
}

impl Default for Cache {
    fn default() -> Self {
        Self {
            instance_id: CACHE_INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed),
            cache: FxHashMap::default(),
            fully_loaded: FxHashSet::default(),
            role_policies: FxHashMap::default(),
            user_permission_overrides: FxHashMap::default(),
            permissions_hydrated: false,
            permission_rows_hydrated: false,
            permission_rows_cache: FxHashMap::default(),
            missing_role_policies: BoundedMissingSet::default(),
            missing_user_overrides: BoundedMissingSet::default(),
            legacy_permissions_by_user: FxHashMap::default(),
            fy_config: FiscalYearConfig::default(),
            report_index: ReportIndex::default(),
            vehicle_aliases: VehicleAliasMap::default(),
            member_number_assignments: HashMap::new(),
            member_number_sequences: FxHashMap::default(),
            bill_receipt_sequences: FxHashMap::default(),
            member_number_assignments_version: 0,
            vehicle_distinct_links: FxHashMap::default(),
            idempotency_cache: HashMap::new(),
            member_number_backfill_fp: String::new(),
            member_number_backfill_epoch: None,
            settings_cache: None,
            derived: ArcSwap::from_pointee(DerivedReadIndexes::default()),
            vehicle_id_index: FxHashMap::default(),
            vehicle_plate_index: FxHashMap::default(),
            history_by_db_id_index: FxHashMap::default(),
            history_by_vid_index: FxHashMap::default(),
            history_by_plate_index: FxHashMap::default(),
            history_by_db_id_any: FxHashMap::default(),
            history_by_vid_any: FxHashMap::default(),
            history_by_plate_any: FxHashMap::default(),
            user_directory_raw: Vec::new(),
            user_version: 0,
            login_users_by_email: HashMap::new(),
            bills_fy_dirty: false,
            dimensions_dirty: false,
            aliases_dirty: false,
            history_dirty: false,
            history_dirty_ids: Vec::new(),
            history_needs_full_rebuild: false,
            categories_dirty: false,
            settings_dirty: false,
            branches_dirty: false,
            bill_plate_index_dirty: false,
            users_dirty: false,
            vehicles_dirty: false,
            rules_dirty: false,
            version: 0,
            resource_versions: FxHashMap::default(),
            cache_versions: Box::new(std::array::from_fn(|_| CachePaddedAtomicU64::new(0))),
            global_version_atomic: CachePaddedAtomicU64::new(0),
        }
    }
}

impl Default for &Cache {
    fn default() -> Self {
        unreachable!()
    }
}

#[inline]
fn is_bill_vehicle_number_field(field_name: &str) -> bool {
    let trimmed = field_name.trim();
    let leaf = trimmed
        .strip_prefix("vehicle.")
        .or_else(|| trimmed.strip_prefix("Vehicle."))
        .unwrap_or(trimmed);
    narayani_vehicle_history::is_vehicle_number_search_field(leaf)
        || leaf.eq_ignore_ascii_case("currentVehicleNumber")
}

impl Cache {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    fn bump_version(&mut self, resource_name: Option<ResourceName>) {
        if !matches!(
            resource_name,
            Some(ResourceName::AuditTrailResource | ResourceName::ActionLogsResource)
        ) {
            self.version = self.version.wrapping_add(1);
            self.global_version_atomic.store(self.version, Ordering::Release);
        }
        if let Some(res) = resource_name {
            let entry = self.resource_versions.entry(res).or_insert(0);
            *entry = entry.wrapping_add(1);
            self.cache_versions[resource_name_index(res)].store(*entry, Ordering::Release);
        }
    }

    #[inline]
    fn current_version_epoch(&self) -> ResourceVersionEpoch {
        let mut epoch = ResourceVersionEpoch {
            global_version: self.version,
            user_version: self.user_version,
            member_number_assignments_version: self.member_number_assignments_version,
            versions: [0u64; TRACKED_RESOURCE_COUNT],
        };
        for (&res, &ver) in &self.resource_versions {
            epoch.versions[resource_name_index(res)] = ver;
        }
        epoch
    }

    #[inline]
    pub fn global_version(&self) -> u64 {
        self.version
    }

    #[inline]
    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    #[inline]
    pub fn user_version(&self) -> u64 {
        self.user_version
    }

    #[inline]
    pub fn derived(&self) -> Guard<Arc<DerivedReadIndexes>> {
        self.derived.load()
    }

    #[inline]
    pub fn derived_arc(&self) -> Arc<DerivedReadIndexes> {
        self.derived.load_full()
    }

    /// Lock-free snapshot load via `ArcSwap::load_full`. Contains a unified `version_epoch`
    /// guaranteed consistent with all indexes inside the returned `DerivedReadIndexes`.
    #[inline]
    pub fn derived_snapshot(&self) -> Arc<DerivedReadIndexes> {
        self.derived.load_full()
    }

    #[inline]
    pub fn is_history_dirty(&self) -> bool {
        self.history_dirty
    }

    /// Clones the current `DerivedReadIndexes` for copy-on-write mutation without ever storing
    /// an empty placeholder into `self.derived` (preserving lock-free reader consistency).
    #[inline]
    fn clone_derived_for_mutation(&self) -> DerivedReadIndexes {
        (*self.derived.load_full()).clone()
    }

    fn build_effective_permissions_snapshot(
        &self,
        user_directory: &UserDirectory,
    ) -> Arc<EffectivePermissionIndex> {
        Arc::new(EffectivePermissionIndex::build(
            self.permissions_hydrated,
            self.resource_version(ResourceName::PermissionResource),
            &self.role_policies,
            &self.user_permission_overrides,
            user_directory,
        ))
    }

    fn sync_effective_permissions_snapshot(&mut self) {
        let mut next = self.clone_derived_for_mutation();
        next.effective_permissions = self.build_effective_permissions_snapshot(&next.user_directory);
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    fn sync_derived_version_epoch_only(&self) {
        let mut next = self.clone_derived_for_mutation();
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    fn refresh_user_directory_from_raw(&mut self) {
        self.user_version = self.user_version.wrapping_add(1);
        self.users_dirty = true;
        self.dimensions_dirty = true;
        self.branches_dirty = true;
        let mut next = self.clone_derived_for_mutation();
        let new_dir = Arc::new(UserDirectory::from_resources(
            self.user_directory_raw.clone(),
            self.user_version,
        ));
        next.effective_permissions = self.build_effective_permissions_snapshot(&new_dir);
        next.user_directory = new_dir;
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    fn extract_user_email_lower(user: &DatabaseResource) -> Option<String> {
        let inner = user.inner_content.as_ref()?;
        inner
            .get("email")
            .or_else(|| inner.get("Email"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase)
    }

    pub fn get_login_user_by_email(&self, email_lower: &str) -> Option<DatabaseResource> {
        if email_lower.is_empty() {
            return None;
        }
        if self.user_version > 0 {
            let derived = self.derived();
            if let Some(arc) = derived.user_directory.by_email_lower.get(email_lower) {
                return Some((**arc).clone());
            }
        }
        self.login_users_by_email.get(email_lower).cloned()
    }

    pub fn cache_login_user(&mut self, user: DatabaseResource) {
        if let Some(email_lower) = Self::extract_user_email_lower(&user) {
            if let Some(uid) = user.id {
                self.login_users_by_email
                    .retain(|k, existing| existing.id != Some(uid) || k == &email_lower);
            }
            self.login_users_by_email.insert(email_lower, user.clone());
        }
        if self.user_version > 0 {
            self.upsert_user_in_directory(user);
        }
    }

    pub fn sync_user_directory(&mut self, users: Vec<DatabaseResource>) {
        self.login_users_by_email.clear();
        self.user_directory_raw = users;
        self.refresh_user_directory_from_raw();
    }

    pub fn upsert_user_in_directory(&mut self, user: DatabaseResource) {
        if let Some(email_lower) = Self::extract_user_email_lower(&user) {
            if let Some(uid) = user.id {
                self.login_users_by_email
                    .retain(|k, existing| existing.id != Some(uid) || k == &email_lower);
            }
            self.login_users_by_email.insert(email_lower, user.clone());
        } else if let Some(uid) = user.id {
            self.login_users_by_email
                .retain(|_, existing| existing.id != Some(uid));
        }
        if let Some(uid) = user.id {
            self.missing_user_overrides.retain(|(_, u)| *u != uid);
            if let Some(pos) = self.user_directory_raw.iter().position(|u| u.id == Some(uid)) {
                self.user_directory_raw[pos] = user;
            } else {
                self.user_directory_raw.push(user);
            }
        } else {
            self.user_directory_raw.push(user);
        }
        self.bump_version(Some(ResourceName::UserResource));
        self.refresh_user_directory_from_raw();
    }

    pub fn remove_user_from_directory(&mut self, id: i32) {
        self.missing_user_overrides.retain(|(_, u)| *u != id);
        self.login_users_by_email.retain(|_, u| u.id != Some(id));
        let before = self.user_directory_raw.len();
        self.user_directory_raw.retain(|u| u.id != Some(id));
        if self.user_directory_raw.len() != before {
            self.bump_version(Some(ResourceName::UserResource));
            self.refresh_user_directory_from_raw();
        }
    }

    #[inline]
    pub fn member_number_assignments_version(&self) -> u64 {
        self.member_number_assignments_version
    }

    #[inline]
    pub fn resource_version(&self, resource_name: ResourceName) -> u64 {
        self.resource_versions.get(&resource_name).copied().unwrap_or(0)
    }

    pub fn resources_version_fingerprint(&self, resources: &[ResourceName]) -> String {
        let mut out = String::with_capacity(resources.len().saturating_mul(4));
        let mut buf = itoa::Buffer::new();
        for (i, &r) in resources.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(buf.format(self.resource_version(r)));
        }
        out
    }

    #[inline]
    pub fn resources_version_hash(&self, resources: &[ResourceName]) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &r in resources {
            let tag = r as u64;
            h ^= tag;
            h = h.wrapping_mul(0x0100_0000_01b3);
            let ver = self.resource_version(r);
            for b in ver.to_le_bytes() {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
        h
    }

    /// Reads resource versions directly from cache-line-padded `AtomicU64` slots.
    #[inline]
    pub fn live_resources_version_hash(&self, resources: &[ResourceName]) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &r in resources {
            let tag = r as u64;
            h ^= tag;
            h = h.wrapping_mul(0x0100_0000_01b3);
            let ver = self.cache_versions[resource_name_index(r)].load(Ordering::Acquire);
            for b in ver.to_le_bytes() {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
        h
    }

    fn sync_perm_row_insert(&mut self, id_opt: Option<i32>, res: DatabaseResource) {
        if let Some(id) = id_opt {
            self.permission_rows_cache.insert(id, res);
        }
    }

    fn sync_perm_row_remove(&mut self, id_opt: Option<i32>) {
        if let Some(id) = id_opt {
            self.permission_rows_cache.remove(&id);
        }
    }

    pub fn sync_permission_row_upsert(&mut self, id: i32, res: DatabaseResource) {
        self.permission_rows_cache.insert(id, res);
        self.bump_version(Some(ResourceName::PermissionResource));
        self.sync_derived_version_epoch_only();
    }

    pub fn sync_permission_row_remove(&mut self, id: i32) {
        self.permission_rows_cache.remove(&id);
        self.bump_version(Some(ResourceName::PermissionResource));
        self.sync_derived_version_epoch_only();
    }

    pub fn read_all_permission_rows_scoped(&self, ctx: &TenantContext) -> Vec<&DatabaseResource> {
        self.permission_rows_cache
            .values()
            .filter(|r| ctx.allows_resource(r))
            .collect()
    }

    pub fn read_permission_row_scoped(
        &self,
        id: i32,
        ctx: &TenantContext,
    ) -> Option<&DatabaseResource> {
        self.permission_rows_cache
            .get(&id)
            .filter(|r| ctx.allows_resource(r))
    }

    pub fn upsert_role_policy(&mut self, mut policy: narayani_auth::RolePermissionResource) {
        let tenant_key = narayani_auth::normalize_tenant_id(&policy.inner_content.tenant_id);
        let role_key = policy.inner_content.role.trim().to_ascii_lowercase();
        policy.inner_content.tenant_id = tenant_key.clone();
        self.missing_role_policies
            .remove(&(tenant_key.clone(), role_key.clone()));
        if let Some(existing) = self.role_policies.get(&(tenant_key.clone(), role_key.clone())) {
            let same_content =
                existing.id == policy.id && existing.inner_content == policy.inner_content;
            if same_content {
                return;
            }
        }
        let pid = policy.id;
        let db_res = policy.to_database_resource();
        self.role_policies.insert((tenant_key, role_key), policy);
        self.sync_perm_row_insert(pid, db_res);
        self.bump_version(Some(ResourceName::PermissionResource));
        self.sync_effective_permissions_snapshot();
    }

    pub fn remove_role_policy_by_id(
        &mut self,
        id: i32,
    ) -> Option<narayani_auth::RolePermissionResource> {
        let target_key = self
            .role_policies
            .iter()
            .find(|(_, v)| v.id == Some(id))
            .map(|(k, _)| k.clone())?;
        let removed = self.role_policies.remove(&target_key);
        if removed.is_some() {
            if self.permissions_hydrated {
                self.missing_role_policies.insert(target_key);
            } else {
                self.missing_role_policies.remove(&target_key);
            }
            self.sync_perm_row_remove(Some(id));
            self.bump_version(Some(ResourceName::PermissionResource));
            self.sync_effective_permissions_snapshot();
        }
        removed
    }

    #[inline]
    fn extract_perm_user_id(inner: &Value) -> Option<i32> {
        let val = inner.get("userId").or_else(|| inner.get("user_id"));
        narayani_core::extract_string_or_int(val).and_then(|s| s.trim().parse::<i32>().ok())
    }

    #[inline]
    pub fn is_permissions_hydrated(&self) -> bool {
        self.permissions_hydrated
    }

    #[inline]
    pub fn set_permissions_hydrated(&mut self, hydrated: bool) {
        self.permissions_hydrated = hydrated;
    }

    #[inline]
    pub fn is_permission_rows_hydrated(&self) -> bool {
        self.permission_rows_hydrated
    }

    #[inline]
    pub fn set_permission_rows_hydrated(&mut self, hydrated: bool) {
        self.permission_rows_hydrated = hydrated;
    }

    #[inline]
    pub fn is_role_policy_known_missing(&self, tenant_id: &str, role: &str) -> bool {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        let role_key = role.trim().to_ascii_lowercase();
        self.missing_role_policies.contains(&(tenant_key, role_key))
    }

    pub fn mark_role_policy_missing(&mut self, tenant_id: &str, role: &str) {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        let role_key = role.trim().to_ascii_lowercase();
        self.missing_role_policies.insert((tenant_key, role_key));
    }

    #[inline]
    pub fn get_cached_legacy_permission(&self, user_id: i32) -> Option<Option<&DatabaseResource>> {
        self.legacy_permissions_by_user
            .get(&user_id)
            .map(|opt| opt.as_ref())
    }

    pub fn cache_legacy_permission_read(&mut self, user_id: i32, perm: Option<DatabaseResource>) {
        self.legacy_permissions_by_user.insert(user_id, perm);
    }

    pub fn upsert_legacy_permission_for_user(&mut self, user_id: i32, perm: DatabaseResource) {
        let pid = perm.id;
        self.legacy_permissions_by_user
            .insert(user_id, Some(perm.clone()));
        self.sync_perm_row_insert(pid, perm);
        self.bump_version(Some(ResourceName::PermissionResource));
    }

    pub fn delete_legacy_permission_for_user(&mut self, user_id: i32) {
        let prev_id = self
            .legacy_permissions_by_user
            .get(&user_id)
            .and_then(|opt| opt.as_ref())
            .and_then(|r| r.id);
        if self.permissions_hydrated {
            self.legacy_permissions_by_user.insert(user_id, None);
        } else {
            self.legacy_permissions_by_user.remove(&user_id);
        }
        self.sync_perm_row_remove(prev_id);
        self.bump_version(Some(ResourceName::PermissionResource));
    }

    pub fn replace_hydrated_permissions(
        &mut self,
        role_policies: Vec<narayani_auth::RolePermissionResource>,
        user_overrides: Vec<narayani_auth::UserPermissionOverrideResource>,
        legacy_by_user: HashMap<i32, DatabaseResource>,
    ) {
        self.role_policies.clear();
        self.user_permission_overrides.clear();
        self.missing_role_policies.clear();
        self.missing_user_overrides.clear();
        self.legacy_permissions_by_user.clear();
        for mut policy in role_policies {
            let tenant_key = narayani_auth::normalize_tenant_id(&policy.inner_content.tenant_id);
            let role_key = policy.inner_content.role.trim().to_ascii_lowercase();
            policy.inner_content.tenant_id = tenant_key.clone();
            self.role_policies.insert((tenant_key, role_key), policy);
        }
        for mut ov in user_overrides {
            if let Some(uid) = ov.inner_content.user_id_i32() {
                let tenant_key = narayani_auth::normalize_tenant_id(&ov.inner_content.tenant_id);
                ov.inner_content.tenant_id = tenant_key.clone();
                self.user_permission_overrides
                    .insert((tenant_key, uid), ov);
            }
        }
        for (uid, row) in legacy_by_user {
            self.legacy_permissions_by_user.insert(uid, Some(row));
        }
        self.permissions_hydrated = true;
        self.bump_version(Some(ResourceName::PermissionResource));
        self.sync_effective_permissions_snapshot();
    }

    pub fn replace_hydrated_permissions_with_raw(
        &mut self,
        raw_rows: Vec<DatabaseResource>,
        role_policies: Vec<narayani_auth::RolePermissionResource>,
        user_overrides: Vec<narayani_auth::UserPermissionOverrideResource>,
        legacy_by_user: HashMap<i32, DatabaseResource>,
    ) {
        self.permission_rows_cache.clear();
        self.permission_rows_cache.reserve(raw_rows.len());
        for row in raw_rows {
            if let Some(id) = row.id {
                self.permission_rows_cache.insert(id, row);
            }
        }
        self.permission_rows_hydrated = true;
        self.replace_hydrated_permissions(role_policies, user_overrides, legacy_by_user);
    }

    pub fn upsert_user_permission_override(
        &mut self,
        mut ov: narayani_auth::UserPermissionOverrideResource,
    ) {
        let Some(uid) = ov.inner_content.user_id_i32() else {
            return;
        };
        let tenant_key = narayani_auth::normalize_tenant_id(&ov.inner_content.tenant_id);
        ov.inner_content.tenant_id = tenant_key.clone();
        self.missing_user_overrides.remove(&(tenant_key.clone(), uid));
        if let Some(existing) = self
            .user_permission_overrides
            .get(&(tenant_key.clone(), uid))
        {
            if existing.id == ov.id && existing.inner_content == ov.inner_content {
                return;
            }
        }
        let oid = ov.id;
        let db_res = ov.to_database_resource();
        self.user_permission_overrides
            .insert((tenant_key, uid), ov);
        self.sync_perm_row_insert(oid, db_res);
        self.bump_version(Some(ResourceName::PermissionResource));
        self.sync_effective_permissions_snapshot();
    }

    pub fn remove_user_permission_override(
        &mut self,
        tenant_id: &str,
        user_id: i32,
    ) -> Option<narayani_auth::UserPermissionOverrideResource> {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        let removed = self
            .user_permission_overrides
            .remove(&(tenant_key.clone(), user_id));
        if self.permissions_hydrated {
            self.missing_user_overrides.insert((tenant_key, user_id));
        } else {
            self.missing_user_overrides.remove(&(tenant_key, user_id));
        }
        if let Some(ref rem) = removed {
            self.sync_perm_row_remove(rem.id);
            self.bump_version(Some(ResourceName::PermissionResource));
            self.sync_effective_permissions_snapshot();
        }
        removed
    }

    pub fn remove_user_permission_override_by_id(
        &mut self,
        id: i32,
    ) -> Option<narayani_auth::UserPermissionOverrideResource> {
        let target_key = self
            .user_permission_overrides
            .iter()
            .find(|(_, v)| v.id == Some(id))
            .map(|(k, _)| k.clone())?;
        let removed = self.user_permission_overrides.remove(&target_key);
        if removed.is_some() {
            if self.permissions_hydrated {
                self.missing_user_overrides.insert(target_key);
            } else {
                self.missing_user_overrides.remove(&target_key);
            }
            self.sync_perm_row_remove(Some(id));
            self.bump_version(Some(ResourceName::PermissionResource));
            self.sync_effective_permissions_snapshot();
        }
        removed
    }

    pub fn get_user_permission_override(
        &self,
        tenant_id: &str,
        user_id: i32,
    ) -> Option<&narayani_auth::UserPermissionOverrideResource> {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        self.user_permission_overrides.get(&(tenant_key, user_id))
    }

    pub fn has_user_overrides_for_tenant(&self, tenant_id: &str) -> bool {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        self.user_permission_overrides
            .keys()
            .any(|(t, _)| t == &tenant_key)
    }

    #[inline]
    pub fn is_user_override_known_missing(&self, tenant_id: &str, user_id: i32) -> bool {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        self.missing_user_overrides.contains(&(tenant_key, user_id))
    }

    pub fn mark_user_override_missing(&mut self, tenant_id: &str, user_id: i32) {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        self.missing_user_overrides.insert((tenant_key, user_id));
    }

    pub fn get_role_policy(
        &self,
        tenant_id: &str,
        role: &str,
    ) -> Option<&narayani_auth::RolePermissionResource> {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        let role_key = role.trim().to_ascii_lowercase();
        self.role_policies.get(&(tenant_key, role_key))
    }

    pub fn has_role_policies_for_tenant(&self, tenant_id: &str) -> bool {
        let tenant_key = narayani_auth::normalize_tenant_id(tenant_id);
        self.role_policies.keys().any(|(t, _)| t == &tenant_key)
    }

    pub fn list_role_policies(
        &self,
        tenant_id: Option<&str>,
    ) -> Vec<narayani_auth::RolePermissionResource> {
        let tenant_filter = tenant_id
            .map(narayani_auth::normalize_tenant_id)
            .filter(|s| !s.is_empty());
        let mut items: Vec<_> = self
            .role_policies
            .values()
            .filter(|p| {
                tenant_filter
                    .as_ref()
                    .is_none_or(|t| narayani_auth::normalize_tenant_id(&p.inner_content.tenant_id) == *t)
            })
            .cloned()
            .collect();
        items.sort_by(|a, b| {
            a.inner_content
                .tenant_id
                .cmp(&b.inner_content.tenant_id)
                .then_with(|| a.inner_content.role.cmp(&b.inner_content.role))
        });
        items
    }

    pub fn is_fully_loaded(&self, resource_name: ResourceName) -> bool {
        self.fully_loaded.contains(&resource_name)
    }

    pub fn mark_fully_loaded(&mut self, resource_name: ResourceName) {
        self.fully_loaded.insert(resource_name);
    }

    pub fn read(&self, resource_name: ResourceName, id: i32) -> Option<DatabaseResource> {
        self.cache.get(&resource_name)?.get(&id).cloned()
    }

    #[inline]
    pub fn read_ref(&self, resource_name: ResourceName, id: i32) -> Option<&DatabaseResource> {
        self.cache.get(&resource_name)?.get(&id)
    }

    pub fn read_all(&self, resource_name: ResourceName) -> Result<Vec<&DatabaseResource>, ()> {
        self.cache
            .get(&resource_name)
            .map(|resources| resources.values().collect())
            .ok_or(())
    }

    /// Tenant-scoped single read.
    pub fn read_scoped(
        &self,
        resource_name: ResourceName,
        id: i32,
        ctx: &TenantContext,
    ) -> Option<DatabaseResource> {
        self.read_ref_scoped(resource_name, id, ctx).cloned()
    }

    /// Tenant-scoped single reference read.
    #[inline]
    pub fn read_ref_scoped(
        &self,
        resource_name: ResourceName,
        id: i32,
        ctx: &TenantContext,
    ) -> Option<&DatabaseResource> {
        let res = self.read_ref(resource_name, id)?;
        ctx.allows_resource(res).then_some(res)
    }

    /// Tenant-scoped collection read.
    pub fn read_all_scoped(
        &self,
        resource_name: ResourceName,
        ctx: &TenantContext,
    ) -> Result<Vec<&DatabaseResource>, ()> {
        self.cache
            .get(&resource_name)
            .map(|resources| {
                resources
                    .values()
                    .filter(|res| ctx.allows_resource(res))
                    .collect()
            })
            .ok_or(())
    }

    /// Tenant-scoped `(cache_key, resource)` entries without cloning rows.
    pub fn read_all_scoped_entries(
        &self,
        resource_name: ResourceName,
        ctx: &TenantContext,
    ) -> Vec<(i32, &DatabaseResource)> {
        self.cache
            .get(&resource_name)
            .into_iter()
            .flat_map(|m| m.iter())
            .filter(|(_, res)| ctx.allows_resource(res))
            .map(|(&key, res)| (key, res))
            .collect()
    }

    /// Scans `resource_name` once with any `VehicleSearchExpansion` prebuilt once, returning
    /// deterministically sorted matching cache keys for cursor-based streaming.
    pub fn search_matching_ids_scoped(
        &self,
        resource_name: ResourceName,
        field_name: &str,
        search_query: &str,
        ctx: &TenantContext,
    ) -> Vec<i32> {
        let Some(map) = self.cache.get(&resource_name) else {
            return Vec::new();
        };

        let mut ids: Vec<i32> = if search_query.trim().is_empty() {
            map.iter()
                .filter(|(_, res)| ctx.allows_resource(res))
                .map(|(&id, _)| id)
                .collect()
        } else {
            let is_vehicle_search = resource_name == ResourceName::VehicleResource
                && narayani_vehicle_history::is_vehicle_number_search_field(field_name);
            let is_bill_vehicle_search = resource_name == ResourceName::BillResource
                && is_bill_vehicle_number_field(field_name);
            let is_vehicle_number_search = is_vehicle_search || is_bill_vehicle_search;
            let effective_query: std::borrow::Cow<'_, str> =
                if is_vehicle_number_search && !search_query.is_ascii() {
                    std::borrow::Cow::Owned(narayani_core::normalize_ascii_digits(search_query))
                } else {
                    std::borrow::Cow::Borrowed(search_query)
                };
            let query_lower = effective_query.to_lowercase();
            let path: Vec<&str> = field_name.split('.').collect();
            let vehicle_expansion = if is_vehicle_number_search {
                if !self.history_dirty {
                    let derived = self.derived.load();
                    Some(
                        derived
                            .history_search_for_tenant(ctx)
                            .expand_query(effective_query.as_ref()),
                    )
                } else {
                    let histories = self.cache.get(&ResourceName::VehicleHistoryResource);
                    Some(narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                        histories
                            .into_iter()
                            .flat_map(|m| m.values())
                            .filter(|h| ctx.allows_resource(h)),
                        effective_query.as_ref(),
                    ))
                }
            } else {
                None
            };

            map.iter()
                .filter(|(_, res)| ctx.allows_resource(res))
                .filter(|(_, res)| {
                    res.inner_content.as_ref().is_some_and(|inner| {
                        Self::matches_path(inner, &path, &query_lower)
                            || vehicle_expansion.as_ref().is_some_and(|exp| {
                                if is_bill_vehicle_search {
                                    exp.matches_bill_inner(inner)
                                } else {
                                    exp.matches_vehicle_inner(res.id, inner)
                                }
                            })
                    })
                })
                .map(|(&id, _)| id)
                .collect()
        };

        ids.sort_unstable();
        ids
    }

    /// Tenant-scoped inner-content batch search.
    pub fn search_innercontent_batch_scoped(
        &self,
        resource_name: ResourceName,
        field_name: &str,
        search_query: &str,
        limit: usize,
        starting_from: usize,
        ctx: &TenantContext,
    ) -> Vec<DatabaseResource> {
        if search_query.is_empty() {
            return self
                .cache
                .get(&resource_name)
                .into_iter()
                .flat_map(|r| r.values())
                .filter(|res| ctx.allows_resource(res))
                .skip(starting_from)
                .take(limit)
                .cloned()
                .collect();
        }

        self.filter_matching_scoped(&resource_name, field_name, search_query, Some(ctx))
            .skip(starting_from)
            .take(limit)
            .cloned()
            .collect()
    }

    /// Tenant-scoped inner-content search with total match count.
    pub fn search_innercontent_scoped(
        &self,
        resource_name: ResourceName,
        field_name: &str,
        search_query: &str,
        limit: usize,
        ctx: &TenantContext,
    ) -> (Vec<DatabaseResource>, usize) {
        if resource_name == ResourceName::VehicleResource
            && field_name.eq_ignore_ascii_case("isBlacklisted")
        {
            let query_trimmed = search_query.trim();
            let query_lower = query_trimmed.to_lowercase();
            let path: Vec<&str> = field_name.split('.').collect();

            if query_lower == "true" && path == ["isBlacklisted"] {
                let Some(bucket) = self.cache.get(&resource_name) else {
                    return (Vec::new(), 0);
                };

                let mut seen_db_ids: HashSet<i32> = HashSet::new();
                let mut colliding_clones: Vec<DatabaseResource> = Vec::new();

                if self.is_vehicles_index_fresh() {
                    let derived = self.derived.load();
                    let vri = &derived.vehicle_read_index;
                    let mut cand_vids: Vec<String> = Vec::new();
                    let mut cand_plates: Vec<String> = Vec::new();
                    let mut has_cand = false;

                    for &idx in &vri.blacklisted_indices {
                        let pv = &vri.vehicles[idx];
                        if !vri.allows_vehicle(pv, ctx) {
                            continue;
                        }
                        has_cand = true;
                        if seen_db_ids.insert(pv.db_id) {
                            if let Some(res) = bucket.get(&pv.db_id) {
                                colliding_clones.push(res.clone());
                            }
                        }
                        if !pv.vehicle_id_lower.is_empty() && !cand_vids.contains(&pv.vehicle_id_lower) {
                            cand_vids.push(pv.vehicle_id_lower.clone());
                        }
                        for ev in &pv.extra_vehicle_ids {
                            let el = ev.to_ascii_lowercase();
                            if !el.is_empty() && !cand_vids.contains(&el) {
                                cand_vids.push(el);
                            }
                        }
                        if !pv.vehicle_number_norm.is_empty() && !cand_plates.contains(&pv.vehicle_number_norm) {
                            cand_plates.push(pv.vehicle_number_norm.clone());
                        }
                        if !pv.canonical_plate.is_empty() && !cand_plates.contains(&pv.canonical_plate) {
                            cand_plates.push(pv.canonical_plate.clone());
                        }
                        for ep in &pv.extra_plates_norm {
                            if !ep.is_empty() && !cand_plates.contains(ep) {
                                cand_plates.push(ep.clone());
                            }
                        }
                    }

                    if !has_cand {
                        return (Vec::new(), 0);
                    }

                    for vk in &cand_vids {
                        if let Some(idxs) = vri.by_vehicle_id.get(vk) {
                            for &idx in idxs {
                                let pv = &vri.vehicles[idx];
                                if vri.allows_vehicle(pv, ctx) && seen_db_ids.insert(pv.db_id) {
                                    if let Some(res) = bucket.get(&pv.db_id) {
                                        colliding_clones.push(res.clone());
                                    }
                                }
                            }
                        }
                    }
                    for pk in &cand_plates {
                        if let Some(idxs) = vri.by_plate_norm.get(pk) {
                            for &idx in idxs {
                                let pv = &vri.vehicles[idx];
                                if vri.allows_vehicle(pv, ctx) && seen_db_ids.insert(pv.db_id) {
                                    if let Some(res) = bucket.get(&pv.db_id) {
                                        colliding_clones.push(res.clone());
                                    }
                                }
                            }
                        }
                    }
                } else {
                    let mut cand_vids: HashSet<String> = HashSet::new();
                    let mut cand_vnums: HashSet<String> = HashSet::new();
                    let mut has_cand = false;

                    for res in bucket.values() {
                        if !ctx.allows_resource(res) {
                            continue;
                        }
                        let Some(inner) = res.inner_content.as_ref() else {
                            continue;
                        };
                        if !Self::matches_path(inner, &path, &query_lower) {
                            continue;
                        }
                        has_cand = true;
                        if let Some(id) = res.id {
                            if seen_db_ids.insert(id) {
                                colliding_clones.push(res.clone());
                            }
                        } else {
                            colliding_clones.push(res.clone());
                        }
                        if let Some(vid) = Self::extract_vehicle_id(inner) {
                            cand_vids.insert(vid);
                        }
                        if let Some(vnum) = Self::extract_normalized_vehicle_number(inner) {
                            cand_vnums.insert(vnum);
                        }
                    }

                    if !has_cand {
                        return (Vec::new(), 0);
                    }

                    if !cand_vids.is_empty() || !cand_vnums.is_empty() {
                        for res in bucket.values() {
                            if !ctx.allows_resource(res) {
                                continue;
                            }
                            if let Some(id) = res.id {
                                if seen_db_ids.contains(&id) {
                                    continue;
                                }
                            }
                            let Some(inner) = res.inner_content.as_ref() else {
                                continue;
                            };
                            let vid_hit = Self::extract_vehicle_id(inner)
                                .is_some_and(|v| cand_vids.contains(&v));
                            let vnum_hit = Self::extract_normalized_vehicle_number(inner)
                                .is_some_and(|n| cand_vnums.contains(&n));
                            if vid_hit || vnum_hit {
                                if let Some(id) = res.id {
                                    seen_db_ids.insert(id);
                                }
                                colliding_clones.push(res.clone());
                            }
                        }
                    }
                }

                let deduped = Self::deduplicate_vehicle_resources(colliding_clones);
                let mut matches = Vec::new();
                let mut found_count = 0usize;
                for resource in deduped {
                    let matched = resource
                        .inner_content
                        .as_ref()
                        .is_some_and(|inner| Self::matches_path(inner, &path, &query_lower));
                    if matched {
                        found_count += 1;
                        if matches.len() < limit {
                            matches.push(resource);
                        }
                    }
                }
                return (matches, found_count);
            }

            let scoped: Vec<DatabaseResource> = self
                .cache
                .get(&resource_name)
                .into_iter()
                .flat_map(|m| m.values())
                .filter(|res| ctx.allows_resource(res))
                .cloned()
                .collect();
            let deduped = Self::deduplicate_vehicle_resources(scoped);

            let mut matches = Vec::new();
            let mut found_count = 0usize;
            for resource in deduped {
                let matched = if query_trimmed.is_empty() {
                    true
                } else {
                    resource
                        .inner_content
                        .as_ref()
                        .is_some_and(|inner| Self::matches_path(inner, &path, &query_lower))
                };
                if matched {
                    found_count += 1;
                    if matches.len() < limit {
                        matches.push(resource);
                    }
                }
            }
            return (matches, found_count);
        }

        if resource_name == ResourceName::VehicleResource && self.is_vehicles_index_fresh() {
            let Some(bucket) = self.cache.get(&resource_name) else {
                return (Vec::new(), 0);
            };
            let derived = self.derived.load();
            let vri = &derived.vehicle_read_index;
            let indices = vri.indices_for_tenant(ctx);

            if search_query.trim().is_empty() {
                let total = indices.len();
                let mut matches = Vec::with_capacity(limit.min(total));
                for &idx in indices.iter().take(limit) {
                    let pv = &vri.vehicles[idx];
                    if let Some(res) = bucket.get(&pv.db_id) {
                        matches.push(res.clone());
                    }
                }
                return (matches, total);
            }

            let is_vehicle_number_search =
                narayani_vehicle_history::is_vehicle_number_search_field(field_name);
            let effective_query: std::borrow::Cow<'_, str> =
                if is_vehicle_number_search && !search_query.is_ascii() {
                    std::borrow::Cow::Owned(narayani_core::normalize_ascii_digits(search_query))
                } else {
                    std::borrow::Cow::Borrowed(search_query)
                };
            let query_lower = effective_query.to_lowercase();
            let path: Vec<&str> = field_name.split('.').collect();
            let vehicle_expansion = if is_vehicle_number_search {
                if !self.history_dirty {
                    let h_idx = derived.history_search_for_tenant(ctx);
                    Some(h_idx.expand_query(effective_query.as_ref()))
                } else {
                    let histories = self.cache.get(&ResourceName::VehicleHistoryResource);
                    if histories.is_none_or(|m| m.is_empty()) {
                        None
                    } else {
                        Some(narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                            histories
                                .into_iter()
                                .flat_map(|m| m.values())
                                .filter(|h| ctx.allows_resource(h)),
                            effective_query.as_ref(),
                        ))
                    }
                }
            } else {
                None
            };

            let mut matches = Vec::with_capacity(limit.min(indices.len()));
            let mut found_count = 0usize;
            let is_vid_field = field_name == "VehicleId";
            let is_vnum_field = field_name == "VehicleNumber";

            for &idx in indices.iter() {
                let pv = &vri.vehicles[idx];
                let Some(res) = bucket.get(&pv.db_id) else {
                    continue;
                };
                let matched = if is_vid_field {
                    if let Some(ref raw_vid) = pv.raw_vehicle_id_exact {
                        str_contains_case_insensitive(raw_vid, &query_lower)
                    } else {
                        res.inner_content
                            .as_ref()
                            .is_some_and(|inner| Self::matches_path(inner, &path, &query_lower))
                    }
                } else if is_vnum_field {
                    let field_hit = if let Some(ref raw_vnum) = pv.raw_vehicle_number_exact {
                        str_contains_case_insensitive(raw_vnum, &query_lower)
                    } else {
                        res.inner_content
                            .as_ref()
                            .is_some_and(|inner| Self::matches_path(inner, &path, &query_lower))
                    };
                    field_hit
                        || vehicle_expansion
                            .as_ref()
                            .is_some_and(|exp| pv.matches_expansion(exp))
                } else {
                    res.inner_content.as_ref().is_some_and(|inner| {
                        Self::matches_path(inner, &path, &query_lower)
                            || vehicle_expansion
                                .as_ref()
                                .is_some_and(|exp| exp.matches_vehicle_inner(res.id, inner))
                    })
                };

                if matched {
                    found_count += 1;
                    if matches.len() < limit {
                        matches.push(res.clone());
                    }
                }
            }

            return (matches, found_count);
        }

        let total_available = self
            .cache
            .get(&resource_name)
            .map_or(0, |m| m.len());

        let initial_capacity = limit.min(total_available);
        let mut matches = Vec::with_capacity(initial_capacity);
        let mut found_count = 0;

        for resource in
            self.filter_matching_scoped(&resource_name, field_name, search_query, Some(ctx))
        {
            found_count += 1;
            if matches.len() < limit {
                matches.push(resource.clone());
            }
        }

        (matches, found_count)
    }

    /// Recursively traverses the JSON tree and checks the predicate in a single pass,
    /// eliminating all intermediate `Vec<&Value>` heap allocations.
    #[inline]
    fn matches_path(value: &Value, path: &[&str], query_lower: &str) -> bool {
        json_matches_path(value, path, query_lower)
    }

    /// Shared helper to deduplicate filtering logic between batch and standard searches.
    fn filter_matching<'a, 'b>(
        &'a self,
        resource_name: &ResourceName,
        field_name: &'b str,
        search_query: &str,
    ) -> Box<dyn Iterator<Item = &'a DatabaseResource> + 'b>
    where
        'a: 'b,
    {
        self.filter_matching_scoped(resource_name, field_name, search_query, None)
    }

    fn filter_matching_scoped<'a, 'b>(
        &'a self,
        resource_name: &ResourceName,
        field_name: &'b str,
        search_query: &str,
        tenant: Option<&'b TenantContext>,
    ) -> Box<dyn Iterator<Item = &'a DatabaseResource> + 'b>
    where
        'a: 'b,
    {
        let items = self
            .cache
            .get(resource_name)
            .into_iter()
            .flat_map(|resources| resources.values())
            .filter(move |res| tenant.is_none_or(|ctx| ctx.allows_resource(res)));

        // Fast-path: if search query is empty, return all cached items
        if search_query.trim().is_empty() {
            return Box::new(items);
        }

        let is_vehicle_search = *resource_name == ResourceName::VehicleResource
            && narayani_vehicle_history::is_vehicle_number_search_field(field_name);
        let is_bill_vehicle_search = *resource_name == ResourceName::BillResource
            && is_bill_vehicle_number_field(field_name);
        let is_vehicle_number_search = is_vehicle_search || is_bill_vehicle_search;
        let effective_query: std::borrow::Cow<'_, str> =
            if is_vehicle_number_search && !search_query.is_ascii() {
                std::borrow::Cow::Owned(narayani_core::normalize_ascii_digits(search_query))
            } else {
                std::borrow::Cow::Borrowed(search_query)
            };

        let query_lower = effective_query.to_lowercase();
        let path: Vec<&'b str> = field_name.split('.').collect();
        let vehicle_expansion = if is_vehicle_number_search {
            if let (Some(ctx), false) = (tenant, self.history_dirty) {
                let derived = self.derived.load();
                Some(
                    derived
                        .history_search_for_tenant(ctx)
                        .expand_query(effective_query.as_ref()),
                )
            } else {
                let histories = self.cache.get(&ResourceName::VehicleHistoryResource);
                Some(narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                    histories
                        .into_iter()
                        .flat_map(|m| m.values())
                        .filter(|h| tenant.is_none_or(|ctx| ctx.allows_resource(h))),
                    effective_query.as_ref(),
                ))
            }
        } else {
            None
        };

        Box::new(items.filter(move |resource| {
            resource.inner_content.as_ref().is_some_and(|inner| {
                Self::matches_path(inner, &path, &query_lower)
                    || vehicle_expansion.as_ref().is_some_and(|exp| {
                        if is_bill_vehicle_search {
                            exp.matches_bill_inner(inner)
                        } else {
                            exp.matches_vehicle_inner(resource.id, inner)
                        }
                    })
            })
        }))
    }
    pub fn search_innercontent_batch(
        &self,
        resource_name: ResourceName,
        field_name: &str,
        search_query: &str,
        limit: usize,
        starting_from: usize,
    ) -> Vec<DatabaseResource> {
        if search_query.is_empty() {
            return self
                .cache
                .get(&resource_name)
                .into_iter()
                .flat_map(|r| r.values())
                .skip(starting_from)
                .take(limit)
                .cloned()
                .collect();
        }

        self.filter_matching(&resource_name, field_name, search_query)
            .skip(starting_from)
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn search_innercontent(
        &self,
        resource_name: ResourceName,
        field_name: &str,
        search_query: &str,
        limit: usize,
    ) -> (Vec<DatabaseResource>, usize) {
        let total_available = self
            .cache
            .get(&resource_name)
            .map_or(0, |m| m.len());

        // Cap initial allocation to avoid overflow when limit is usize::MAX / very large
        let initial_capacity = limit.min(total_available);
        let mut matches = Vec::with_capacity(initial_capacity);
        let mut found_count = 0;

        for resource in self.filter_matching(&resource_name, field_name, search_query) {
            found_count += 1;
            if matches.len() < limit {
                matches.push(resource.clone());
            }
        }

        (matches, found_count)
    }

    fn copy_metadata_if_missing(target: &mut DatabaseResource, source: &DatabaseResource) {
        let Some(source_meta) = source
            .inner_content
            .as_ref()
            .and_then(|s| s.get("metadata"))
            .filter(|m| !m.is_null())
        else {
            return;
        };

        if let Some(Value::Object(ref mut map)) = target.inner_content {
            let has_metadata = map.get("metadata").is_some_and(|m| !m.is_null());
            if !has_metadata {
                map.insert("metadata".to_string(), source_meta.clone());
            }
        }
    }

    #[inline]
    fn vehicle_record_rank(
        resource: &DatabaseResource,
        fallback_id: Option<i32>,
    ) -> (Option<chrono::DateTime<chrono::Utc>>, Option<i32>) {
        (Self::extract_created_time(resource), resource.id.or(fallback_id))
    }

    pub fn find_branch_conflict(
        &self,
        candidate: &DatabaseResource,
        exclude_id: Option<i32>,
    ) -> Option<narayani_core::BranchConflict> {
        let branches = self.cache.get(&ResourceName::BranchResource)?;
        narayani_core::find_branch_resource_conflict(candidate, exclude_id, branches.values())
    }

    pub fn find_user_email_conflict(
        &self,
        candidate: &DatabaseResource,
        exclude_id: Option<i32>,
    ) -> Option<narayani_core::UserEmailConflict> {
        if let Some(users) = self.cache.get(&ResourceName::UserResource) {
            if let Some(conflict) =
                narayani_core::find_user_email_conflict(candidate, exclude_id, users.values())
            {
                return Some(conflict);
            }
        }
        narayani_core::find_user_email_conflict(
            candidate,
            exclude_id,
            self.user_directory_raw.iter(),
        )
    }

    pub fn find_setting_sangh_code_conflict(
        &self,
        candidate: &DatabaseResource,
        exclude_id: Option<i32>,
    ) -> Option<narayani_core::SettingSanghCodeConflict> {
        let settings = self.cache.get(&ResourceName::SettingResource)?;
        narayani_core::find_setting_sangh_code_conflict(candidate, exclude_id, settings.values())
    }

    pub fn find_vehicle_category_name_conflict(
        &self,
        candidate: &DatabaseResource,
        exclude_id: Option<i32>,
    ) -> Option<narayani_core::VehicleCategoryConflict> {
        let cats = self.cache.get(&ResourceName::VehicleCategoryResource)?;
        narayani_core::find_vehicle_category_name_conflict(candidate, exclude_id, cats.values())
    }

    pub fn get_member_number(&self, tenant_slug: &str, vehicle_key: &str) -> Option<&str> {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let v_key = vehicle_key.trim();
        self.member_number_assignments
            .get(&(t_key, v_key.to_string()))
            .map(String::as_str)
    }

    pub fn resolve_member_number_for_candidates(
        &self,
        tenant_slug: &str,
        candidate_keys: &[String],
    ) -> Option<(String, String)> {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        for raw in candidate_keys {
            let v_key = raw.trim();
            if v_key.is_empty() {
                continue;
            }
            if let Some(m_num) = self
                .member_number_assignments
                .get(&(t_key.clone(), v_key.to_string()))
            {
                return Some((v_key.to_string(), m_num.clone()));
            }
        }
        None
    }

    pub fn rekey_member_number_assignment(
        &mut self,
        tenant_slug: &str,
        old_key: &str,
        new_key: &str,
    ) -> Option<String> {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let old_trimmed = old_key.trim();
        let new_trimmed = new_key.trim();
        if t_key.is_empty() || old_trimmed.is_empty() || new_trimmed.is_empty() {
            return None;
        }
        if let Some(existing) = self
            .member_number_assignments
            .get(&(t_key.clone(), new_trimmed.to_string()))
        {
            return Some(existing.clone());
        }
        if let Some(moved) = self
            .member_number_assignments
            .remove(&(t_key.clone(), old_trimmed.to_string()))
        {
            self.member_number_assignments
                .insert((t_key, new_trimmed.to_string()), moved.clone());
            self.member_number_assignments_version =
                self.member_number_assignments_version.wrapping_add(1);
            return Some(moved);
        }
        None
    }

    pub fn record_member_number_assignment(
        &mut self,
        tenant_slug: &str,
        vehicle_key: &str,
        sangh_code: &str,
        branch_code: &str,
        seq: i32,
        member_number: String,
    ) {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let v_key = vehicle_key.trim().to_string();
        let s_key = sangh_code.trim().to_ascii_uppercase();
        let b_key = branch_code.trim().to_ascii_uppercase();
        if !t_key.is_empty() && !v_key.is_empty() && !member_number.trim().is_empty() {
            let changed = self
                .member_number_assignments
                .insert((t_key, v_key), member_number.clone())
                .as_deref()
                != Some(member_number.as_str());
            if changed {
                self.member_number_assignments_version =
                    self.member_number_assignments_version.wrapping_add(1);
            }
        }
        if !s_key.is_empty() && !b_key.is_empty() && seq > 0 {
            let entry = self.member_number_sequences.entry((s_key, b_key)).or_insert(0);
            if seq > *entry {
                *entry = seq;
            }
        }
    }

    pub fn record_member_number_sequence(
        &mut self,
        sangh_code: &str,
        branch_code: &str,
        last_seq: i32,
    ) {
        let s_key = sangh_code.trim().to_ascii_uppercase();
        let b_key = branch_code.trim().to_ascii_uppercase();
        if !s_key.is_empty() && !b_key.is_empty() && last_seq > 0 {
            let entry = self.member_number_sequences.entry((s_key, b_key)).or_insert(0);
            if last_seq > *entry {
                *entry = last_seq;
            }
        }
    }

    pub fn assign_member_number_in_memory(
        &mut self,
        tenant_slug: &str,
        vehicle_key: &str,
        sangh_code: &str,
        branch_code: &str,
    ) -> String {
        let keys = [vehicle_key.to_string()];
        self.assign_member_number_in_memory_for_candidates(
            tenant_slug,
            &keys,
            vehicle_key,
            sangh_code,
            branch_code,
        )
    }

    pub fn assign_member_number_in_memory_for_candidates(
        &mut self,
        tenant_slug: &str,
        candidate_keys: &[String],
        primary_key: &str,
        sangh_code: &str,
        branch_code: &str,
    ) -> String {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let p_key = primary_key.trim().to_string();
        if let Some((found_key, existing)) =
            self.resolve_member_number_for_candidates(&t_key, candidate_keys)
        {
            if p_key.starts_with("vhist:") && found_key != p_key {
                self.rekey_member_number_assignment(&t_key, &found_key, &p_key);
            }
            return existing;
        }
        let target_key = if !p_key.is_empty() {
            p_key
        } else {
            candidate_keys
                .iter()
                .find(|k| !k.trim().is_empty())
                .map(|k| k.trim().to_string())
                .unwrap_or_default()
        };
        let s_disp = sangh_code.trim();
        let b_disp = branch_code.trim();
        let s_key = s_disp.to_ascii_uppercase();
        let b_key = b_disp.to_ascii_uppercase();
        let next_seq = {
            let entry = self
                .member_number_sequences
                .entry((s_key.clone(), b_key.clone()))
                .or_insert(0);
            *entry += 1;
            *entry
        };
        let assigned = format!("{s_disp}-{b_disp}-{next_seq}");
        if !target_key.is_empty() {
            self.member_number_assignments
                .insert((t_key, target_key), assigned.clone());
            self.member_number_assignments_version =
                self.member_number_assignments_version.wrapping_add(1);
        }
        assigned
    }

    pub fn record_bill_receipt_sequence(
        &mut self,
        tenant_slug: &str,
        branch_code: &str,
        billing_entity_id: &str,
        fiscal_year: &str,
        seq: i32,
    ) {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let b_key = branch_code.trim().to_ascii_uppercase();
        let e_raw = billing_entity_id.trim();
        let e_key = if e_raw.is_empty() {
            "DEFAULT".to_string()
        } else {
            e_raw.to_ascii_uppercase()
        };
        let fy_key = narayani_date::canonical_fiscal_year_short(fiscal_year.trim());
        let entry = self
            .bill_receipt_sequences
            .entry((t_key, b_key, e_key, fy_key))
            .or_insert(0);
        if seq > *entry {
            *entry = seq;
        }
    }

    pub fn next_bill_receipt_sequence_in_memory(
        &mut self,
        tenant_slug: &str,
        branch_code: &str,
        billing_entity_id: &str,
        fiscal_year: &str,
        floor_seq: i32,
    ) -> i32 {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let b_key = branch_code.trim().to_ascii_uppercase();
        let e_raw = billing_entity_id.trim();
        let e_key = if e_raw.is_empty() {
            "DEFAULT".to_string()
        } else {
            e_raw.to_ascii_uppercase()
        };
        let fy_key = narayani_date::canonical_fiscal_year_short(fiscal_year.trim());
        let entry = self
            .bill_receipt_sequences
            .entry((t_key, b_key, e_key, fy_key))
            .or_insert(0);
        let next = (*entry).max(floor_seq.max(0)) + 1;
        *entry = next;
        next
    }

    pub fn record_vehicle_distinct_link(
        &mut self,
        tenant_slug: &str,
        pair_hash: &str,
        source_vehicle_uid: &str,
        target_tqms_vehicle_id: Option<String>,
        target_canonical_plate: Option<String>,
    ) {
        let t_key = tenant_slug.trim().to_ascii_lowercase();
        let p_hash = pair_hash.trim().to_string();
        if t_key.is_empty() || p_hash.is_empty() {
            return;
        }
        self.vehicle_distinct_links.insert(
            (t_key, p_hash),
            (
                source_vehicle_uid.to_string(),
                target_tqms_vehicle_id,
                target_canonical_plate,
            ),
        );
    }

    pub fn has_vehicle_distinct_link(&self, tenant_slug: &str, pair_hash: &str) -> bool {
        self.vehicle_distinct_links
            .contains_key(&(tenant_slug.trim().to_ascii_lowercase(), pair_hash.trim().to_string()))
    }

    pub fn get_idempotency_cached(
        &self,
        tenant_slug: &str,
        endpoint: &str,
        key: &str,
    ) -> Option<(String, u16, Value)> {
        let lookup = (
            tenant_slug.trim().to_ascii_lowercase(),
            endpoint.trim().to_string(),
            key.trim().to_string(),
        );
        let (req_hash, status, body, created_at) = self.idempotency_cache.get(&lookup)?;
        if chrono::Utc::now() - *created_at <= chrono::Duration::hours(24) {
            Some((req_hash.clone(), *status, body.clone()))
        } else {
            None
        }
    }

    pub fn put_idempotency_cached(
        &mut self,
        tenant_slug: &str,
        endpoint: &str,
        key: &str,
        request_hash: String,
        status_code: u16,
        response_json: Value,
    ) {
        let now = chrono::Utc::now();
        if self.idempotency_cache.len() >= 2048 {
            self.idempotency_cache
                .retain(|_, (_, _, _, ts)| now - *ts <= chrono::Duration::hours(24));
            if self.idempotency_cache.len() >= 2048 {
                self.idempotency_cache.clear();
            }
        }
        self.idempotency_cache.insert(
            (
                tenant_slug.trim().to_ascii_lowercase(),
                endpoint.trim().to_string(),
                key.trim().to_string(),
            ),
            (request_hash, status_code, response_json, now),
        );
    }

    pub fn try_write(
        &mut self,
        resource_name: ResourceName,
        id: i32,
        resource: DatabaseResource,
    ) -> Result<(), narayani_core::BranchConflict> {
        if resource_name == ResourceName::BranchResource {
            if let Some(conflict) = self.find_branch_conflict(&resource, Some(id)) {
                return Err(conflict);
            }
        }
        self.write(resource_name, id, resource);
        Ok(())
    }

    pub fn write(&mut self, resource_name: ResourceName, id: i32, mut resource: DatabaseResource) {
        if resource_name == ResourceName::BranchResource
            && self.find_branch_conflict(&resource, Some(id)).is_some()
        {
            return;
        }
        if resource_name == ResourceName::UserResource
            && self.find_user_email_conflict(&resource, Some(id)).is_some()
        {
            return;
        }
        if resource_name == ResourceName::SettingResource
            && self.find_setting_sangh_code_conflict(&resource, Some(id)).is_some()
        {
            return;
        }
        self.bump_version(Some(resource_name));
        if resource.id.is_none() {
            resource.id = Some(id);
        }
        if resource.sangh_branch.is_none() {
            resource.sangh_branch = extract_sangh_branch_from_resource(&resource);
        }

        match resource_name {
            ResourceName::BillResource => {
                if !self.bill_receipt_sequences.is_empty() {
                    if let Some(inner) = resource.inner_content.as_ref() {
                        if let Some(raw_rcp) = inner
                            .get("receiptNumber")
                            .or_else(|| inner.get("billNumber"))
                            .and_then(Value::as_str)
                        {
                            if let Some((prefix, num_part)) = raw_rcp.trim().rsplit_once('.') {
                                if let Ok(seq) = num_part.trim().parse::<i32>() {
                                    if seq > 0 {
                                        let branch_upper = prefix.trim().to_ascii_uppercase();
                                        let t_slug = extract_sangh_branch_from_resource(&resource)
                                            .and_then(|sb| {
                                                narayani_core::primary_sangh_branch(&sb)
                                                    .map(|p| normalize_tenant_slug(&p))
                                                    .or_else(|| Some(normalize_tenant_slug(&sb)))
                                            })
                                            .unwrap_or_default();
                                        let fy_key = inner
                                            .get("fiscalYear")
                                            .or_else(|| inner.get("fiscalYearId"))
                                            .and_then(Value::as_str)
                                            .map(|s| narayani_date::canonical_fiscal_year_short(s.trim()))
                                            .unwrap_or_default();
                                        self.bill_receipt_sequences.retain(|(t, b, _, fy), v| {
                                            !(t == &t_slug
                                                && b == &branch_upper
                                                && (fy_key.is_empty() || fy == &fy_key)
                                                && *v < seq)
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
                self.report_index.upsert_bill(&resource, &mut self.fy_config);
                self.cache.entry(resource_name).or_default().insert(id, resource);
                self.sync_derived_version_epoch_only();
                return;
            }
            ResourceName::SettingResource => {
                self.settings_cache = None;
                self.settings_dirty = true;
                self.branches_dirty = true;
                self.bills_fy_dirty = true;
                self.dimensions_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::BillingRuleResource => {
                self.bills_fy_dirty = true;
                self.dimensions_dirty = true;
                self.rules_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::BranchResource => {
                self.branches_dirty = true;
                self.dimensions_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::UserResource => {
                self.upsert_user_in_directory(resource.clone());
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::VehicleCategoryResource => {
                self.categories_dirty = true;
                self.dimensions_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::VehicleHistoryResource => {
                self.history_dirty = true;
                let prev_opt = self
                    .cache
                    .get(&ResourceName::VehicleHistoryResource)
                    .and_then(|m| m.get(&id))
                    .cloned();
                let branch_changed = prev_opt.as_ref().is_some_and(|prev| {
                    extract_sangh_branch_from_resource(prev)
                        != extract_sangh_branch_from_resource(&resource)
                });
                if branch_changed {
                    self.history_needs_full_rebuild = true;
                    self.history_dirty_ids.clear();
                    self.aliases_dirty = true;
                } else if !self.history_needs_full_rebuild {
                    if self.history_dirty_ids.len() < 8 {
                        if !self.history_dirty_ids.contains(&id) {
                            self.history_dirty_ids.push(id);
                        }
                    } else {
                        self.history_needs_full_rebuild = true;
                        self.history_dirty_ids.clear();
                        self.aliases_dirty = true;
                    }
                } else {
                    self.aliases_dirty = true;
                }
                if let Some(ref prev) = prev_opt {
                    self.unindex_vehicle_history(id, prev);
                }
                self.index_vehicle_history(id, &resource);
                if !self.aliases_dirty {
                    let can_patch_aliases = if let (Some(prev_inner), Some(new_inner)) = (
                        prev_opt.as_ref().and_then(|p| p.inner_content.as_ref()),
                        resource.inner_content.as_ref(),
                    ) {
                        let (p_db_ids, p_vids, p_norms) =
                            narayani_vehicle_history::extract_all_identifiers_from_history(prev_inner);
                        let (n_db_ids, n_vids, n_norms) =
                            narayani_vehicle_history::extract_all_identifiers_from_history(new_inner);
                        let p_curr_db = prev_inner.get("currentDbId").and_then(Value::as_i64);
                        let n_curr_db = new_inner.get("currentDbId").and_then(Value::as_i64);
                        let p_curr_vid =
                            narayani_core::extract_string_or_int(prev_inner.get("currentVehicleId"));
                        let n_curr_vid =
                            narayani_core::extract_string_or_int(new_inner.get("currentVehicleId"));
                        let p_curr_num =
                            narayani_vehicle_history::extract_current_vehicle_number_field(prev_inner);
                        let n_curr_num =
                            narayani_vehicle_history::extract_current_vehicle_number_field(new_inner);
                        p_curr_db == n_curr_db
                            && p_curr_vid == n_curr_vid
                            && p_curr_num == n_curr_num
                            && p_db_ids.iter().all(|d| n_db_ids.contains(d))
                            && p_vids
                                .iter()
                                .all(|v| n_vids.iter().any(|nv| nv.eq_ignore_ascii_case(v)))
                            && p_norms.iter().all(|n| n_norms.contains(n))
                    } else {
                        prev_opt.is_none()
                    };
                    if can_patch_aliases {
                        self.vehicle_aliases.upsert_history_resource(&resource);
                    } else {
                        self.aliases_dirty = true;
                    }
                }
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::VehicleResource => {}
            ResourceName::PermissionResource => {
                self.missing_role_policies.clear();
                self.missing_user_overrides.clear();
                if let Some(ref inner) = resource.inner_content {
                    if narayani_auth::is_user_permission_override_payload(inner) {
                        if let Ok(parsed) =
                            narayani_auth::UserPermissionOverrideResource::from_database_resource(
                                &resource,
                            )
                        {
                            self.upsert_user_permission_override(parsed);
                        }
                    } else if narayani_auth::is_role_permission_payload(inner) {
                        if let Ok(parsed) =
                            narayani_auth::RolePermissionResource::from_database_resource(
                                &resource,
                            )
                        {
                            self.upsert_role_policy(parsed);
                        }
                    } else if let Some(uid) = Self::extract_perm_user_id(inner) {
                        self.legacy_permissions_by_user
                            .insert(uid, Some(resource.clone()));
                    }
                }
                self.cache
                    .entry(resource_name)
                    .or_default()
                    .insert(id, resource);
                self.sync_effective_permissions_snapshot();
                return;
            }
            _ => {
                self.cache.entry(resource_name).or_default().insert(id, resource);
                if resource_name == ResourceName::MemberResource {
                    self.sync_derived_version_epoch_only();
                }
                return;
            }
        }

        let incoming_branch_key = Self::vehicle_branch_dedup_key(&resource);
        let incoming_vid = resource
            .inner_content
            .as_ref()
            .and_then(Self::extract_vehicle_id);
        let incoming_vnum = resource
            .inner_content
            .as_ref()
            .and_then(Self::extract_normalized_vehicle_number);

        let mut matching_keys: Vec<i32> = Vec::with_capacity(3);
        let entry = self.cache.entry(resource_name).or_default();
        if entry.contains_key(&id) {
            matching_keys.push(id);
        }
        if let Some(ref vid) = incoming_vid {
            if let Some(&existing_id) = self
                .vehicle_id_index
                .get(&(incoming_branch_key.clone(), vid.clone()))
            {
                if entry.contains_key(&existing_id) && !matching_keys.contains(&existing_id) {
                    matching_keys.push(existing_id);
                }
            }
        }
        if let Some(ref vnum) = incoming_vnum {
            if let Some(&existing_id) = self
                .vehicle_plate_index
                .get(&(incoming_branch_key.clone(), vnum.clone()))
            {
                if entry.contains_key(&existing_id) && !matching_keys.contains(&existing_id) {
                    matching_keys.push(existing_id);
                }
            }
        }

        if matching_keys.is_empty() {
            if let Some(vid) = incoming_vid {
                self.vehicle_id_index
                    .insert((incoming_branch_key.clone(), vid), id);
            }
            if let Some(vnum) = incoming_vnum {
                self.vehicle_plate_index
                    .insert((incoming_branch_key, vnum), id);
            }
            entry.insert(id, resource);
            self.apply_incremental_vehicle_write(id, &[]);
            return;
        }

        let mut candidates: Vec<(
            (Option<chrono::DateTime<chrono::Utc>>, Option<i32>),
            usize,
            i32,
            DatabaseResource,
        )> = Vec::with_capacity(matching_keys.len() + 1);

        // Highest tie-breaker index on incoming ensures incoming wins when rank ties with existing.
        let incoming_rank = Self::vehicle_record_rank(&resource, Some(id));
        candidates.push((incoming_rank, 1, id, resource));

        let mut displaced_ids: Vec<i32> = Vec::with_capacity(matching_keys.len());
        for key in matching_keys {
            if let Some(existing) = entry.remove(&key) {
                displaced_ids.push(key);
                let eb = Self::vehicle_branch_dedup_key(&existing);
                if let Some(ref inner) = existing.inner_content {
                    if let Some(evid) = Self::extract_vehicle_id(inner) {
                        if self.vehicle_id_index.get(&(eb.clone(), evid.clone())) == Some(&key) {
                            self.vehicle_id_index.remove(&(eb.clone(), evid));
                        }
                    }
                    if let Some(evnum) = Self::extract_normalized_vehicle_number(inner) {
                        if self.vehicle_plate_index.get(&(eb.clone(), evnum.clone())) == Some(&key)
                        {
                            self.vehicle_plate_index.remove(&(eb, evnum));
                        }
                    }
                }
                let rank = Self::vehicle_record_rank(&existing, Some(key));
                candidates.push((rank, 0, key, existing));
            }
        }

        candidates.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

        let mut iter = candidates.into_iter();
        if let Some((_, _, winner_key, mut winner_res)) = iter.next() {
            for (_, _, _, other) in iter {
                Self::copy_metadata_if_missing(&mut winner_res, &other);
            }
            let wb = Self::vehicle_branch_dedup_key(&winner_res);
            if let Some(ref inner) = winner_res.inner_content {
                if let Some(vid) = Self::extract_vehicle_id(inner) {
                    self.vehicle_id_index.insert((wb.clone(), vid), winner_key);
                }
                if let Some(vnum) = Self::extract_normalized_vehicle_number(inner) {
                    self.vehicle_plate_index.insert((wb, vnum), winner_key);
                }
            }
            entry.insert(winner_key, winner_res);
            displaced_ids.retain(|&k| k != winner_key);
            self.apply_incremental_vehicle_write(winner_key, &displaced_ids);
        } else {
            self.vehicles_dirty = true;
            self.aliases_dirty = true;
        }
    }

    fn vehicle_branch_dedup_key(resource: &DatabaseResource) -> String {
        extract_sangh_branch_from_resource(resource)
            .map(|b| narayani_core::normalize_tenant_slug(&b))
            .unwrap_or_default()
    }

    fn extract_vehicle_id(inner: &Value) -> Option<String> {
        for key in ["VehicleId", "vehicleId", "id"] {
            if let Some(id) = inner.get(key) {
                let parsed = id
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .or_else(|| id.as_i64().map(|n| n.to_string()))
                    .or_else(|| id.as_u64().map(|n| n.to_string()));
                if parsed.is_some() {
                    return parsed;
                }
            }
        }
        None
    }

    #[inline]
    fn normalize_vehicle_number(raw: &str) -> Option<String> {
        normalize_vehicle_number_cow(raw).map(std::borrow::Cow::into_owned)
    }

    fn extract_normalized_vehicle_number(inner: &Value) -> Option<String> {
        inner
            .get("VehicleNumber")
            .and_then(Value::as_str)
            .and_then(Self::normalize_vehicle_number)
            .or_else(|| {
                inner
                    .get("NormalizedVehicleNumber")
                    .and_then(Value::as_str)
                    .and_then(Self::normalize_vehicle_number)
            })
    }

    fn extract_created_time(resource: &DatabaseResource) -> Option<chrono::DateTime<chrono::Utc>> {
        let raw = resource
            .external_content
            .as_ref()?
            .get("createdTime")?
            .as_str()?
            .trim();
        chrono::DateTime::parse_from_rfc3339(raw)
            .ok()
            .map(|dt| dt.with_timezone(&chrono::Utc))
    }

    /// Deduplicates `VehicleResource` entries assuming records sharing either `VehicleId` or
    /// normalized `VehicleNumber` within the same `sanghBranch` represent the same vehicle copy,
    /// keeping the latest record by `external_content.createdTime` (missing `createdTime` is
    /// treated as oldest) and copying a non-null `metadata` field from any matching duplicate.
    /// Copies for distinct `sanghBranch` values are preserved separately.
    pub fn deduplicate_vehicle_resources(
        resources: Vec<DatabaseResource>,
    ) -> Vec<DatabaseResource> {
        let mut ranked: Vec<(
            (Option<chrono::DateTime<chrono::Utc>>, Option<i32>),
            DatabaseResource,
        )> = resources
            .into_iter()
            .map(|res| (Self::vehicle_record_rank(&res, None), res))
            .collect();
        ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0));

        let cap = ranked.len();
        let mut id_to_idx: FxHashMap<(String, String), usize> =
            FxHashMap::with_capacity_and_hasher(cap, Default::default());
        let mut number_to_idx: FxHashMap<(String, String), usize> =
            FxHashMap::with_capacity_and_hasher(cap, Default::default());
        let mut unique_resources: Vec<DatabaseResource> = Vec::with_capacity(cap);

        for (_, resource) in ranked {
            let branch_key = Self::vehicle_branch_dedup_key(&resource);
            let (v_id, v_num) = match &resource.inner_content {
                Some(inner) => (
                    Self::extract_vehicle_id(inner),
                    Self::extract_normalized_vehicle_number(inner),
                ),
                None => (None, None),
            };

            let existing_idx = v_id
                .as_ref()
                .and_then(|id| id_to_idx.get(&(branch_key.clone(), id.clone())).copied())
                .or_else(|| {
                    v_num
                        .as_ref()
                        .and_then(|num| number_to_idx.get(&(branch_key.clone(), num.clone())).copied())
                });

            if let Some(idx) = existing_idx {
                if let Some(id) = v_id {
                    id_to_idx.entry((branch_key.clone(), id)).or_insert(idx);
                }
                if let Some(num) = v_num {
                    number_to_idx.entry((branch_key, num)).or_insert(idx);
                }
                Self::copy_metadata_if_missing(&mut unique_resources[idx], &resource);
                continue;
            }

            let idx = unique_resources.len();
            if let Some(id) = v_id {
                id_to_idx.insert((branch_key.clone(), id), idx);
            }
            if let Some(num) = v_num {
                number_to_idx.insert((branch_key, num), idx);
            }
            unique_resources.push(resource);
        }

        unique_resources
    }

    /// Updates persisted TQMS compliance and documents on a cached `VehicleResource` in place
    /// without marking derived vehicle/alias indexes dirty. Returns `Some(updated)` only when changed.
    pub fn update_vehicle_documents_in_place(
        &mut self,
        id: i32,
        compliance: Option<&Value>,
        documents: &Value,
        synced_at: &str,
    ) -> Option<DatabaseResource> {
        let changed = {
            let map = self.cache.get(&ResourceName::VehicleResource)?;
            let res = map.get(&id)?;
            let docs_changed = res
                .external_content
                .as_ref()
                .and_then(|e| e.get("vehicleDocuments"))
                != Some(documents);
            let comp_changed = compliance.is_some_and(|comp| {
                res.inner_content.as_ref().and_then(|i| i.get("Compliance")) != Some(comp)
            });
            docs_changed || comp_changed
        };
        if !changed {
            return None;
        }

        let updated = {
            let map = self.cache.get_mut(&ResourceName::VehicleResource)?;
            let res = map.get_mut(&id)?;

            if let Some(comp) = compliance {
                if res
                    .inner_content
                    .as_ref()
                    .is_some_and(|v| !v.is_object())
                    || res.inner_content.is_none()
                {
                    res.inner_content = Some(serde_json::json!({}));
                }
                if let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) {
                    obj.insert("Compliance".to_string(), comp.clone());
                }
            }

            if res
                .external_content
                .as_ref()
                .is_some_and(|v| !v.is_object())
                || res.external_content.is_none()
            {
                res.external_content = Some(serde_json::json!({}));
            }
            if let Some(ext_obj) = res.external_content.as_mut().and_then(Value::as_object_mut) {
                ext_obj.insert("vehicleDocuments".to_string(), documents.clone());
                ext_obj.insert(
                    "vehicleDocumentsSyncedAt".to_string(),
                    Value::String(synced_at.to_string()),
                );
            }

            res.clone()
        };

        self.bump_version(Some(ResourceName::VehicleResource));
        Some(updated)
    }

    fn rebuild_vehicle_secondary_indexes(&mut self) {
        self.vehicle_id_index.clear();
        self.vehicle_plate_index.clear();
        if let Some(map) = self.cache.get(&ResourceName::VehicleResource) {
            for (&id, res) in map {
                let branch_key = Self::vehicle_branch_dedup_key(res);
                if let Some(ref inner) = res.inner_content {
                    if let Some(vid) = Self::extract_vehicle_id(inner) {
                        self.vehicle_id_index.insert((branch_key.clone(), vid), id);
                    }
                    if let Some(vnum) = Self::extract_normalized_vehicle_number(inner) {
                        self.vehicle_plate_index.insert((branch_key, vnum), id);
                    }
                }
            }
        }
    }

    pub async fn load_from_db(&mut self, db: &crate::db::Database) {
        self.load_from_db_with_options(db, true).await;
    }

    /// Runtime startup loader: skips `ActionLogsResource` and `AuditTrailResource` so `Cache.cache`
    /// never duplicates append-only logs/audits, while still populating `UserDirectory` cleanly.
    pub async fn load_from_db_runtime(&mut self, db: &crate::db::Database) {
        self.load_from_db_with_options(db, false).await;
    }

    async fn load_from_db_with_options(
        &mut self,
        db: &crate::db::Database,
        include_logs_and_audit: bool,
    ) {
        let resource_names: Vec<_> = db
            .resource_name
            .iter()
            .copied()
            .filter(|r| {
                *r != ResourceName::UserResource
                    && *r != ResourceName::PermissionResource
                    && (include_logs_and_audit
                        || (*r != ResourceName::ActionLogsResource
                            && *r != ResourceName::AuditTrailResource))
            })
            .collect();

        let total = resource_names.len();
        let concurrency = std::env::var("CACHE_LOAD_CONCURRENCY")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(DEFAULT_CACHE_LOAD_CONCURRENCY)
            .clamp(1, 64);
        println!("Loading cache {total} (parallel, concurrency={concurrency})...");

        let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
        let fetches = resource_names.iter().map(|&resource_name| {
            let sem = Arc::clone(&sem);
            async move {
                let _permit = sem.acquire().await.expect("cache load semaphore open");
                let res = db.read_all_resource(resource_name).await;
                (resource_name, res)
            }
        });
        let users_fut = async {
            let _permit = sem.acquire().await.expect("cache load semaphore open");
            db.read_all_resource(ResourceName::UserResource).await
        };
        let assignments_fut = db.load_all_member_number_assignments();
        let distinct_links_fut = db.load_all_vehicle_distinct_links();

        let (results, users_res, assignments_res, distinct_links_res) =
            tokio::join!(join_all(fetches), users_fut, assignments_fut, distinct_links_fut);

        for (i, (resource_name, fetch_res)) in results.into_iter().enumerate() {
            match fetch_res {
                Ok(resources) => {
                    let resources = if resource_name == ResourceName::VehicleResource {
                        Self::deduplicate_vehicle_resources(resources)
                    } else {
                        resources
                    };

                    let entry = self
                        .cache
                        .entry(resource_name)
                        .or_insert_with(|| HashMap::with_capacity(resources.len()));

                    for resource in resources {
                        if let Some(id) = resource.id {
                            entry.insert(id, resource);
                        }
                    }
                    self.mark_fully_loaded(resource_name);
                }
                Err(e) => {
                    eprintln!("Error loading cache for resource {:?}: {e}", resource_name);
                }
            }
            println!(
                "Loaded cache for resource {:?}. Remaining: {}",
                resource_name,
                total - 1 - i
            );
        }

        if let Ok(users) = users_res {
            self.user_directory_raw = users;
            self.user_version = self.user_version.wrapping_add(1);
        }

        if let Ok(assignments) = assignments_res {
            for (t_slug, v_key, s_code, b_code, seq, m_num) in assignments {
                self.record_member_number_assignment(&t_slug, &v_key, &s_code, &b_code, seq, m_num);
            }
        }
        if let Ok(links) = distinct_links_res {
            for row in links {
                self.record_vehicle_distinct_link(
                    &row.tenant_slug,
                    &row.pair_hash,
                    &row.source_vehicle_uid,
                    row.target_tqms_vehicle_id,
                    row.target_canonical_plate,
                );
            }
        }
        self.rebuild_vehicle_secondary_indexes();
        self.rebuild_vehicle_history_secondary_indexes();
        self.rebuild_derived_indexes();
    }

    pub fn remove(&mut self, resource_name: ResourceName, id: i32) -> Option<DatabaseResource> {
        if resource_name == ResourceName::UserResource {
            self.remove_user_from_directory(id);
            let removed = self.cache.get_mut(&resource_name).and_then(|m| m.remove(&id));
            self.bump_version(Some(resource_name));
            return removed;
        }
        let removed = self.cache.get_mut(&resource_name).and_then(|m| m.remove(&id));
        if let Some(ref rem) = removed {
            self.bump_version(Some(resource_name));
            match resource_name {
                ResourceName::BillResource => {
                    self.report_index.remove_bill(id);
                    self.sync_derived_version_epoch_only();
                }
                ResourceName::SettingResource => {
                    self.settings_cache = None;
                    self.settings_dirty = true;
                    self.branches_dirty = true;
                    self.bills_fy_dirty = true;
                    self.dimensions_dirty = true;
                }
                ResourceName::BillingRuleResource => {
                    self.bills_fy_dirty = true;
                    self.dimensions_dirty = true;
                    self.rules_dirty = true;
                }
                ResourceName::BranchResource => {
                    self.branches_dirty = true;
                    self.dimensions_dirty = true;
                }
                ResourceName::VehicleCategoryResource => {
                    self.categories_dirty = true;
                    self.dimensions_dirty = true;
                }
                ResourceName::VehicleHistoryResource => {
                    self.aliases_dirty = true;
                    self.history_dirty = true;
                    self.history_needs_full_rebuild = true;
                    self.history_dirty_ids.clear();
                    self.unindex_vehicle_history(id, rem);
                }
                ResourceName::PermissionResource => {
                    self.missing_role_policies.clear();
                    self.missing_user_overrides.clear();
                    if let Some(ref inner) = rem.inner_content {
                        if narayani_auth::is_user_permission_override_payload(inner) {
                            let _ = self.remove_user_permission_override_by_id(id);
                        } else if narayani_auth::is_role_permission_payload(inner) {
                            let _ = self.remove_role_policy_by_id(id);
                        } else if let Some(uid) = Self::extract_perm_user_id(inner) {
                            self.legacy_permissions_by_user.remove(&uid);
                        }
                    }
                    self.sync_effective_permissions_snapshot();
                }
                ResourceName::VehicleResource => {
                    let branch_key = Self::vehicle_branch_dedup_key(rem);
                    if let Some(ref inner) = rem.inner_content {
                        if let Some(vid) = Self::extract_vehicle_id(inner) {
                            if self.vehicle_id_index.get(&(branch_key.clone(), vid.clone()))
                                == Some(&id)
                            {
                                self.vehicle_id_index.remove(&(branch_key.clone(), vid));
                            }
                        }
                        if let Some(vnum) = Self::extract_normalized_vehicle_number(inner) {
                            if self.vehicle_plate_index.get(&(branch_key.clone(), vnum.clone()))
                                == Some(&id)
                            {
                                self.vehicle_plate_index.remove(&(branch_key, vnum));
                            }
                        }
                    }
                    self.apply_incremental_vehicle_remove(id);
                }
                _ => {}
            }
        }
        removed
    }

    fn collect_directory_users(&self) -> Vec<DatabaseResource> {
        if !self.user_directory_raw.is_empty() {
            return self.user_directory_raw.clone();
        }
        self.cache
            .get(&ResourceName::UserResource)
            .into_iter()
            .flat_map(|m| m.values())
            .cloned()
            .collect()
    }

    pub fn rebuild_derived_indexes(&mut self) {
        let settings_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::SettingResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let rules_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BillingRuleResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let branches_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BranchResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let categories_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::VehicleCategoryResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let dir_users = self.collect_directory_users();

        let sorted_settings = DerivedReadIndexes::sort_settings_for_fiscal_year(&settings_vec);
        let mut fy = FiscalYearConfig::from_settings(&sorted_settings);
        fy.apply_billing_rules(&rules_vec);
        let (
            active_fy_by_tenant,
            unscoped_active_fy,
            default_active_fy,
            fy_config_by_tenant,
            unscoped_fy_config,
        ) = DerivedReadIndexes::build_tenant_fiscal_year_indexes(&settings_vec, &rules_vec);
        let (settings_by_tenant, default_settings) =
            DerivedReadIndexes::build_settings_only(settings_vec.iter().copied());
        self.settings_cache = Some(Arc::clone(&default_settings));

        let mut idx = ReportIndex::new();
        for res in self
            .cache
            .get(&ResourceName::BillResource)
            .into_iter()
            .flat_map(|m| m.values())
        {
            idx.upsert_bill(res, &mut fy);
        }
        idx.rebuild_dimensions(
            branches_vec.iter().copied(),
            dir_users.iter(),
            rules_vec.iter().copied(),
            categories_vec.iter().copied(),
            &fy,
        );
        self.fy_config = fy.clone();
        self.report_index = idx;
        self.vehicle_aliases = VehicleAliasMap::build(
            self.cache
                .get(&ResourceName::VehicleResource)
                .into_iter()
                .flat_map(|m| m.values()),
            self.cache
                .get(&ResourceName::VehicleHistoryResource)
                .into_iter()
                .flat_map(|m| m.values()),
        );

        let histories_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::VehicleHistoryResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let (
            history_latest_number,
            history_latest_unscoped,
            history_latest_by_tenant,
            history_current_tags,
            history_current_tags_unscoped,
            history_current_tags_by_tenant,
            history_search_index,
            history_search_unscoped,
            history_search_by_tenant,
        ) = DerivedReadIndexes::build_history_indexes(histories_vec);

        let user_directory = Arc::new(UserDirectory::from_resources(
            dir_users.clone(),
            self.user_version,
        ));
        let effective_permissions = self.build_effective_permissions_snapshot(&user_directory);
        let billing_rule_index = Arc::new(BillingRuleIndex::build(rules_vec.iter().copied()));

        let mut next_derived = DerivedReadIndexes {
            version_epoch: ResourceVersionEpoch::default(),
            fy_config: fy,
            active_fy_by_tenant,
            unscoped_active_fy,
            default_active_fy,
            fy_config_by_tenant,
            unscoped_fy_config,
            settings_by_tenant,
            default_settings,
            category_lookup: Arc::new(self.report_index.category_lookup.clone()),
            user_directory,
            known_branches: Arc::new(KnownBranchesSet::build(
                branches_vec.iter().copied(),
                settings_vec.iter().copied(),
                dir_users.iter(),
            )),
            tenant_codes: Arc::new(TenantCodeRegistry::build(
                settings_vec.iter().copied(),
                branches_vec.iter().copied(),
            )),
            vehicle_aliases: Arc::new(self.vehicle_aliases.clone()),
            history_latest_number,
            history_latest_unscoped,
            history_latest_by_tenant,
            history_current_tags,
            history_current_tags_unscoped,
            history_current_tags_by_tenant,
            history_search_index,
            history_search_unscoped,
            history_search_by_tenant,
            valid_bill_plates: Arc::new(ValidBillCachePlateIndex::from_report_index(
                &self.report_index,
            )),
            vehicle_read_index: Arc::new(VehicleReadIndex::build(
                self.cache
                    .get(&ResourceName::VehicleResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
            )),
            effective_permissions,
            billing_rule_index,
        };

        self.bills_fy_dirty = false;
        self.dimensions_dirty = false;
        self.aliases_dirty = false;
        self.history_dirty = false;
        self.history_dirty_ids.clear();
        self.history_needs_full_rebuild = false;
        self.categories_dirty = false;
        self.settings_dirty = false;
        self.branches_dirty = false;
        self.bill_plate_index_dirty = false;
        self.users_dirty = false;
        self.vehicles_dirty = false;
        self.rules_dirty = false;
        self.bump_version(None);
        next_derived.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next_derived));
    }

    #[inline]
    pub fn is_vehicles_index_fresh(&self) -> bool {
        !self.vehicles_dirty && self.derived.load().vehicle_read_index.built
    }

    #[inline]
    pub fn is_aliases_dirty(&self) -> bool {
        self.aliases_dirty
    }

    pub fn is_bills_fy_dirty(&self) -> bool {
        self.bills_fy_dirty
    }

    /// O(1) indexed vehicle lookup by normalized branch slug + `VehicleId` or normalized plate.
    pub fn find_vehicle_indexed(
        &self,
        branch_hint: Option<&str>,
        vid: Option<&str>,
        plate_or_norm: Option<&str>,
    ) -> Option<&DatabaseResource> {
        let branch_key = branch_hint
            .map(narayani_core::normalize_tenant_slug)
            .unwrap_or_default();
        if let Some(v) = vid.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(&db_id) = self.vehicle_id_index.get(&(branch_key.clone(), v.to_string())) {
                if let Some(res) = self.read_ref(ResourceName::VehicleResource, db_id) {
                    return Some(res);
                }
            }
        }
        if let Some(norm) = plate_or_norm.and_then(Self::normalize_vehicle_number) {
            if let Some(&db_id) = self.vehicle_plate_index.get(&(branch_key, norm)) {
                if let Some(res) = self.read_ref(ResourceName::VehicleResource, db_id) {
                    return Some(res);
                }
            }
        }
        None
    }

    fn history_branch_key(resource: &DatabaseResource) -> String {
        extract_sangh_branch_from_resource(resource)
            .map(|b| narayani_core::normalize_tenant_slug(&b))
            .unwrap_or_default()
    }

    fn index_vehicle_history(&mut self, hist_id: i32, resource: &DatabaseResource) {
        let Some(ref inner) = resource.inner_content else {
            return;
        };
        let branch_key = Self::history_branch_key(resource);
        let (db_ids, vids, norm_nums) =
            narayani_vehicle_history::extract_all_identifiers_from_history(inner);
        for did in db_ids {
            self.history_by_db_id_index
                .insert((branch_key.clone(), did), hist_id);
            self.history_by_db_id_any.insert(did, hist_id);
        }
        for vid in vids {
            let trimmed = vid.trim();
            if !trimmed.is_empty() {
                self.history_by_vid_index
                    .insert((branch_key.clone(), trimmed.to_string()), hist_id);
                self.history_by_vid_any.insert(trimmed.to_string(), hist_id);
            }
        }
        for norm in norm_nums {
            let trimmed = norm.trim();
            if !trimmed.is_empty() {
                self.history_by_plate_index
                    .insert((branch_key.clone(), trimmed.to_string()), hist_id);
                self.history_by_plate_any.insert(trimmed.to_string(), hist_id);
            }
        }
    }

    fn unindex_vehicle_history(&mut self, hist_id: i32, resource: &DatabaseResource) {
        let Some(ref inner) = resource.inner_content else {
            return;
        };
        let branch_key = Self::history_branch_key(resource);
        let (db_ids, vids, norm_nums) =
            narayani_vehicle_history::extract_all_identifiers_from_history(inner);
        for did in db_ids {
            if self.history_by_db_id_index.get(&(branch_key.clone(), did)) == Some(&hist_id) {
                self.history_by_db_id_index.remove(&(branch_key.clone(), did));
            }
            if self.history_by_db_id_any.get(&did) == Some(&hist_id) {
                self.history_by_db_id_any.remove(&did);
            }
        }
        for vid in vids {
            let trimmed = vid.trim().to_string();
            if self.history_by_vid_index.get(&(branch_key.clone(), trimmed.clone())) == Some(&hist_id) {
                self.history_by_vid_index.remove(&(branch_key.clone(), trimmed.clone()));
            }
            if self.history_by_vid_any.get(&trimmed) == Some(&hist_id) {
                self.history_by_vid_any.remove(&trimmed);
            }
        }
        for norm in norm_nums {
            let trimmed = norm.trim().to_string();
            if self.history_by_plate_index.get(&(branch_key.clone(), trimmed.clone())) == Some(&hist_id) {
                self.history_by_plate_index.remove(&(branch_key.clone(), trimmed.clone()));
            }
            if self.history_by_plate_any.get(&trimmed) == Some(&hist_id) {
                self.history_by_plate_any.remove(&trimmed);
            }
        }
    }

    fn rebuild_vehicle_history_secondary_indexes(&mut self) {
        self.history_by_db_id_index.clear();
        self.history_by_vid_index.clear();
        self.history_by_plate_index.clear();
        self.history_by_db_id_any.clear();
        self.history_by_vid_any.clear();
        self.history_by_plate_any.clear();
        let entries: Vec<(i32, DatabaseResource)> = self
            .cache
            .get(&ResourceName::VehicleHistoryResource)
            .into_iter()
            .flat_map(|m| m.iter().map(|(&id, res)| (id, res.clone())))
            .collect();
        for (id, res) in entries {
            self.index_vehicle_history(id, &res);
        }
    }

    /// O(1) indexed `VehicleHistoryResource` lookup by branch slug + db_id / vehicle_id / plate.
    /// Item 9: When `vid` is `Some(B)`, never match an existing chain via `history_by_plate_index`
    /// if that chain belongs to a DIFFERENT non-empty `VehicleId` `A` whose current plate differs
    /// from `plate_or_norm`.
    pub fn find_vehicle_history_indexed(
        &self,
        branch_hint: Option<&str>,
        db_id: Option<i32>,
        vid: Option<&str>,
        plate_or_norm: Option<&str>,
    ) -> Option<&DatabaseResource> {
        let branch_key = branch_hint
            .map(narayani_core::normalize_tenant_slug)
            .unwrap_or_default();
        let v_clean = vid.map(str::trim).filter(|s| !s.is_empty());
        let p_norm = plate_or_norm.and_then(Self::normalize_vehicle_number);
        let p_canon = plate_or_norm.and_then(narayani_plate::canonical_normalized_key);

        let plate_chain_compatible = |res: &DatabaseResource| -> bool {
            let Some(req_vid) = v_clean else {
                return true;
            };
            let Some(inner) = res.inner_content.as_ref() else {
                return true;
            };
            let req_vid_norm = narayani_core::normalize_ascii_digits(req_vid);
            let (_, chain_vids, _) =
                narayani_vehicle_history::extract_all_identifiers_from_history(inner);
            let cur_vid = inner
                .get("currentVehicleId")
                .or_else(|| inner.get("CurrentVehicleId"))
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                })
                .map(|s| narayani_core::normalize_ascii_digits(s.trim()))
                .filter(|s| !s.is_empty());
            let has_different_vid = cur_vid
                .as_deref()
                .is_some_and(|cv| !cv.eq_ignore_ascii_case(&req_vid_norm))
                || chain_vids.iter().any(|cv| {
                    let cvn = narayani_core::normalize_ascii_digits(cv.trim());
                    !cvn.is_empty() && !cvn.eq_ignore_ascii_case(&req_vid_norm)
                });
            if !has_different_vid {
                return true;
            }
            // Allow matching only if the chain explicitly already contains req_vid,
            // or if the chain's current plate still matches the requested plate.
            if chain_vids.iter().any(|cv| {
                narayani_core::normalize_ascii_digits(cv.trim()).eq_ignore_ascii_case(&req_vid_norm)
            }) {
                return true;
            }
            let cur_plate = narayani_vehicle_history::extract_current_vehicle_number_field(inner);
            match (cur_plate.as_deref(), p_norm.as_deref()) {
                (Some(cp), Some(pn)) => {
                    let cp_norm = Self::normalize_vehicle_number(cp);
                    let cp_canon = narayani_plate::canonical_normalized_key(cp);
                    cp_norm.as_deref() == Some(pn)
                        || (cp_canon.is_some() && cp_canon == p_canon)
                }
                _ => false,
            }
        };

        if !branch_key.is_empty() {
            for bk in [branch_key.as_str(), ""] {
                if let Some(did) = db_id {
                    if let Some(&hid) = self.history_by_db_id_index.get(&(bk.to_string(), did)) {
                        if let Some(res) = self.read_ref(ResourceName::VehicleHistoryResource, hid) {
                            return Some(res);
                        }
                    }
                }
                if let Some(v) = v_clean {
                    if let Some(&hid) = self.history_by_vid_index.get(&(bk.to_string(), v.to_string())) {
                        if let Some(res) = self.read_ref(ResourceName::VehicleHistoryResource, hid) {
                            return Some(res);
                        }
                    }
                }
                if let Some(ref norm) = p_norm {
                    if let Some(&hid) = self.history_by_plate_index.get(&(bk.to_string(), norm.clone())) {
                        if let Some(res) = self.read_ref(ResourceName::VehicleHistoryResource, hid) {
                            if plate_chain_compatible(res) {
                                return Some(res);
                            }
                        }
                    }
                }
            }
            return None;
        }

        if let Some(did) = db_id {
            if let Some(&hid) = self.history_by_db_id_any.get(&did) {
                if let Some(res) = self.read_ref(ResourceName::VehicleHistoryResource, hid) {
                    return Some(res);
                }
            }
        }
        if let Some(v) = v_clean {
            if let Some(&hid) = self.history_by_vid_any.get(v) {
                if let Some(res) = self.read_ref(ResourceName::VehicleHistoryResource, hid) {
                    return Some(res);
                }
            }
        }
        if let Some(ref norm) = p_norm {
            if let Some(&hid) = self.history_by_plate_any.get(norm) {
                if let Some(res) = self.read_ref(ResourceName::VehicleHistoryResource, hid) {
                    if plate_chain_compatible(res) {
                        return Some(res);
                    }
                }
            }
        }
        None
    }

    /// Resolves `VehicleAliasTarget` entries matching a `VehicleHistoryResource`'s identifiers
    /// using only `&self` (no global write lock or full index rebuild).
    pub fn find_vehicle_alias_targets_by_history_identifiers(
        &self,
        branch_hint: Option<&str>,
        db_ids: &[i32],
        vids: &[String],
        norm_nums: &[String],
    ) -> Vec<narayani_vehicle_history::VehicleAliasTarget> {
        let mut found: Vec<narayani_vehicle_history::VehicleAliasTarget> = Vec::new();
        let mut seen_vids: std::collections::HashSet<String> = std::collections::HashSet::new();
        let push_res = |found: &mut Vec<narayani_vehicle_history::VehicleAliasTarget>,
                        seen_vids: &mut std::collections::HashSet<String>,
                        res: &DatabaseResource| {
            if let Some(target) = narayani_vehicle_history::build_vehicle_alias_target_from_resource(res) {
                if seen_vids.insert(target.vehicle_id.clone()) {
                    found.push(target);
                }
            }
        };

        for &did in db_ids {
            if let Some(res) = self.read_ref(ResourceName::VehicleResource, did) {
                push_res(&mut found, &mut seen_vids, res);
            }
        }

        if let Some(branch) = branch_hint.map(str::trim).filter(|s| !s.is_empty()) {
            let b_key = narayani_core::normalize_tenant_slug(branch);
            for v in vids {
                let vt = v.trim();
                if vt.is_empty() {
                    continue;
                }
                if let Some(&did) = self.vehicle_id_index.get(&(b_key.clone(), vt.to_string())) {
                    if let Some(res) = self.read_ref(ResourceName::VehicleResource, did) {
                        push_res(&mut found, &mut seen_vids, res);
                    }
                }
            }
            for p in norm_nums {
                if let Some(pnorm) = Self::normalize_vehicle_number(p) {
                    if let Some(&did) = self.vehicle_plate_index.get(&(b_key.clone(), pnorm)) {
                        if let Some(res) = self.read_ref(ResourceName::VehicleResource, did) {
                            push_res(&mut found, &mut seen_vids, res);
                        }
                    }
                }
            }
        }

        if found.is_empty() && !self.aliases_dirty {
            for v in vids {
                if let Some(resolved) = self.vehicle_aliases.resolve(Some(v), None) {
                    if seen_vids.insert(resolved.target.vehicle_id.clone()) {
                        found.push((**resolved.target).clone());
                    }
                }
            }
            for num in norm_nums {
                if let Some(resolved) = self.vehicle_aliases.resolve(None, Some(num)) {
                    if seen_vids.insert(resolved.target.vehicle_id.clone()) {
                        found.push((**resolved.target).clone());
                    }
                }
            }
        }

        if found.is_empty() {
            let vid_lcs: Vec<String> = vids
                .iter()
                .map(|v| v.trim().to_ascii_lowercase())
                .filter(|v| !v.is_empty())
                .collect();
            let norm_set: Vec<String> = norm_nums
                .iter()
                .filter_map(|p| Self::normalize_vehicle_number(p))
                .collect();
            for ((_, k_vid), &did) in &self.vehicle_id_index {
                let k_lc = k_vid.trim().to_ascii_lowercase();
                if vid_lcs.iter().any(|v| v == &k_lc) {
                    if let Some(res) = self.read_ref(ResourceName::VehicleResource, did) {
                        push_res(&mut found, &mut seen_vids, res);
                    }
                }
            }
            for ((_, k_plate), &did) in &self.vehicle_plate_index {
                if norm_set.iter().any(|p| p == k_plate) {
                    if let Some(res) = self.read_ref(ResourceName::VehicleResource, did) {
                        push_res(&mut found, &mut seen_vids, res);
                    }
                }
            }
        }

        found
    }

    pub fn is_reports_dirty(&self) -> bool {
        self.bills_fy_dirty
            || self.dimensions_dirty
            || self.aliases_dirty
            || self.history_dirty
            || self.categories_dirty
            || self.settings_dirty
            || self.branches_dirty
            || self.users_dirty
            || self.vehicles_dirty
            || self.rules_dirty
            || (self.report_index.receipts.is_empty()
                && self
                    .cache
                    .get(&ResourceName::BillResource)
                    .is_some_and(|m| !m.is_empty()))
            || (!self.derived.load().vehicle_read_index.built
                && self
                    .cache
                    .get(&ResourceName::VehicleResource)
                    .is_some_and(|m| !m.is_empty()))
    }

    fn apply_history_updates(&mut self, next: &mut DerivedReadIndexes) {
        let can_incremental = !self.history_needs_full_rebuild
            && !self.history_dirty_ids.is_empty()
            && self.history_dirty_ids.len() <= 8;
        if can_incremental {
            if let Some(hist_map) = self.cache.get(&ResourceName::VehicleHistoryResource) {
                let mut rows: Vec<&DatabaseResource> =
                    Vec::with_capacity(self.history_dirty_ids.len());
                let mut ok = true;
                for &hid in &self.history_dirty_ids {
                    if let Some(res) = hist_map.get(&hid) {
                        if let Some(sb) = extract_sangh_branch_from_resource(res) {
                            let tokens = split_sangh_branches(&sb);
                            if tokens.is_empty() {
                                ok = false;
                            } else {
                                for tok in tokens {
                                    let slug = normalize_tenant_slug(&tok);
                                    if slug.is_empty()
                                        || !next.history_search_by_tenant.contains_key(&slug)
                                    {
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                        }
                        if !ok {
                            break;
                        }
                        rows.push(res);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    let g_lat = Arc::make_mut(&mut next.history_latest_number);
                    let g_tag = Arc::make_mut(&mut next.history_current_tags);
                    let g_sch = Arc::make_mut(&mut next.history_search_index);
                    for &res in &rows {
                        g_lat.upsert_history_resource(res);
                        g_tag.upsert_history_resource(res);
                        g_sch.upsert_history_resource(res);
                        if let Some(sb) = extract_sangh_branch_from_resource(res) {
                            for tok in split_sangh_branches(&sb) {
                                let slug = normalize_tenant_slug(&tok);
                                if !slug.is_empty() {
                                    if let Some(a) = next.history_latest_by_tenant.get_mut(&slug) {
                                        Arc::make_mut(a).upsert_history_resource(res);
                                    }
                                    if let Some(a) =
                                        next.history_current_tags_by_tenant.get_mut(&slug)
                                    {
                                        Arc::make_mut(a).upsert_history_resource(res);
                                    }
                                    if let Some(a) = next.history_search_by_tenant.get_mut(&slug) {
                                        Arc::make_mut(a).upsert_history_resource(res);
                                    }
                                }
                            }
                        } else {
                            Arc::make_mut(&mut next.history_latest_unscoped)
                                .upsert_history_resource(res);
                            Arc::make_mut(&mut next.history_current_tags_unscoped)
                                .upsert_history_resource(res);
                            Arc::make_mut(&mut next.history_search_unscoped)
                                .upsert_history_resource(res);
                            for a in next.history_latest_by_tenant.values_mut() {
                                Arc::make_mut(a).upsert_history_resource(res);
                            }
                            for a in next.history_current_tags_by_tenant.values_mut() {
                                Arc::make_mut(a).upsert_history_resource(res);
                            }
                            for a in next.history_search_by_tenant.values_mut() {
                                Arc::make_mut(a).upsert_history_resource(res);
                            }
                        }
                        if !self.aliases_dirty {
                            Arc::make_mut(&mut next.vehicle_aliases).upsert_history_resource(res);
                        }
                    }
                    self.history_dirty = false;
                    self.history_dirty_ids.clear();
                    self.history_needs_full_rebuild = false;
                    return;
                }
            }
        }

        let histories_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::VehicleHistoryResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let (
            history_latest_number,
            history_latest_unscoped,
            history_latest_by_tenant,
            history_current_tags,
            history_current_tags_unscoped,
            history_current_tags_by_tenant,
            history_search_index,
            history_search_unscoped,
            history_search_by_tenant,
        ) = DerivedReadIndexes::build_history_indexes(histories_vec);
        next.history_latest_number = history_latest_number;
        next.history_latest_unscoped = history_latest_unscoped;
        next.history_latest_by_tenant = history_latest_by_tenant;
        next.history_current_tags = history_current_tags;
        next.history_current_tags_unscoped = history_current_tags_unscoped;
        next.history_current_tags_by_tenant = history_current_tags_by_tenant;
        next.history_search_index = history_search_index;
        next.history_search_unscoped = history_search_unscoped;
        next.history_search_by_tenant = history_search_by_tenant;
        if !self.aliases_dirty {
            next.vehicle_aliases = Arc::new(self.vehicle_aliases.clone());
        }
        self.history_dirty = false;
        self.history_dirty_ids.clear();
        self.history_needs_full_rebuild = false;
    }

    fn apply_incremental_vehicle_write(&mut self, winner_id: i32, displaced_ids: &[i32]) {
        if winner_id <= 0 || self.vehicles_dirty {
            self.vehicles_dirty = true;
            self.aliases_dirty = true;
            return;
        }
        let (built, needs_compact) = {
            let d = self.derived.load();
            (
                d.vehicle_read_index.built,
                d.vehicle_read_index.dead_slots > 256
                    && d.vehicle_read_index.dead_slots * 2 > d.vehicle_read_index.vehicles.len(),
            )
        };
        if !built || needs_compact {
            self.vehicles_dirty = true;
            self.aliases_dirty = true;
            return;
        }

        let w_res_opt = self
            .cache
            .get(&ResourceName::VehicleResource)
            .and_then(|m| m.get(&winner_id))
            .cloned();

        let mut next = self.clone_derived_for_mutation();
        {
            let vri = Arc::make_mut(&mut next.vehicle_read_index);
            for &did in displaced_ids {
                vri.remove_by_db_id(did);
            }
            if let Some(ref w_res) = w_res_opt {
                vri.upsert_vehicle(w_res);
            }
        }
        if !self.aliases_dirty {
            if !displaced_ids.is_empty() {
                self.aliases_dirty = true;
            } else if let Some(ref w_res) = w_res_opt {
                if self.vehicle_aliases.try_update_vehicle_preserving_aliases(w_res) {
                    if !Arc::make_mut(&mut next.vehicle_aliases)
                        .try_update_vehicle_preserving_aliases(w_res)
                    {
                        self.aliases_dirty = true;
                    }
                } else if self.vehicle_aliases.get_by_db_id(winner_id).is_some()
                    || self.vehicle_aliases.has_key_collision_for_new_vehicle(w_res)
                {
                    self.aliases_dirty = true;
                } else {
                    let (vid, num) = w_res
                        .inner_content
                        .as_ref()
                        .map(|i| {
                            (
                                Self::extract_vehicle_id(i),
                                Self::extract_normalized_vehicle_number(i),
                            )
                        })
                        .unwrap_or((None, None));
                    let num_opt = num.as_deref();
                    let num_slice: &[&str] = num_opt.as_ref().map_or(&[], std::slice::from_ref);
                    let no_histories = self
                        .cache
                        .get(&ResourceName::VehicleHistoryResource)
                        .is_none_or(|m| m.is_empty())
                        || (!self.history_dirty
                            && next
                                .history_search_index
                                .resolve_chain_uid_for_lookup(
                                    Some(winner_id),
                                    vid.as_deref(),
                                    num_slice,
                                )
                                .is_none());
                    if no_histories {
                        self.vehicle_aliases
                            .upsert_vehicle_with_history_ids(w_res, &[], &[]);
                        Arc::make_mut(&mut next.vehicle_aliases)
                            .upsert_vehicle_with_history_ids(w_res, &[], &[]);
                    } else {
                        self.aliases_dirty = true;
                    }
                }
            }
        }
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    fn apply_incremental_vehicle_remove(&mut self, id: i32) {
        if id <= 0 || self.vehicles_dirty || !self.derived.load().vehicle_read_index.built {
            self.vehicles_dirty = true;
            self.aliases_dirty = true;
            return;
        }
        let mut next = self.clone_derived_for_mutation();
        Arc::make_mut(&mut next.vehicle_read_index).remove_by_db_id(id);
        self.aliases_dirty = true;
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    pub fn ensure_history_fresh(&mut self) {
        if !self.history_dirty {
            return;
        }
        let mut next = self.clone_derived_for_mutation();
        self.apply_history_updates(&mut next);
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    pub fn is_branches_or_settings_dirty(&self) -> bool {
        self.branches_dirty || self.settings_dirty || self.users_dirty
    }

    /// Incrementally refreshes ONLY branch, user-directory, and tenant-settings slices on
    /// `derived` without rebuilding `report_index` when `bills_fy_dirty` is set.
    pub fn ensure_branches_and_settings_fresh(&mut self) {
        if !self.is_branches_or_settings_dirty() {
            return;
        }
        let mut next = self.clone_derived_for_mutation();

        let settings_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::SettingResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let branches_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BranchResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let dir_users = self.collect_directory_users();

        if self.settings_dirty {
            let rules_vec: Vec<&DatabaseResource> = self
                .cache
                .get(&ResourceName::BillingRuleResource)
                .into_iter()
                .flat_map(|m| m.values())
                .collect();
            let (s_map, d_set) =
                DerivedReadIndexes::build_settings_only(settings_vec.iter().copied());
            self.settings_cache = Some(Arc::clone(&d_set));
            next.settings_by_tenant = s_map;
            next.default_settings = d_set;
            let (
                active_fy_by_tenant,
                unscoped_active_fy,
                default_active_fy,
                fy_config_by_tenant,
                unscoped_fy_config,
            ) = DerivedReadIndexes::build_tenant_fiscal_year_indexes(&settings_vec, &rules_vec);
            next.active_fy_by_tenant = active_fy_by_tenant;
            next.unscoped_active_fy = unscoped_active_fy;
            next.default_active_fy = default_active_fy;
            next.fy_config_by_tenant = fy_config_by_tenant;
            next.unscoped_fy_config = unscoped_fy_config;
        }
        if self.users_dirty {
            let new_dir = Arc::new(UserDirectory::from_resources(
                dir_users.clone(),
                self.user_version,
            ));
            next.effective_permissions = self.build_effective_permissions_snapshot(&new_dir);
            next.user_directory = new_dir;
        }
        next.known_branches = Arc::new(KnownBranchesSet::build(
            branches_vec.iter().copied(),
            settings_vec.iter().copied(),
            dir_users.iter(),
        ));
        next.tenant_codes = Arc::new(TenantCodeRegistry::build(
            settings_vec.iter().copied(),
            branches_vec.iter().copied(),
        ));
        self.settings_dirty = false;
        self.branches_dirty = false;
        self.users_dirty = false;
        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    /// Incrementally rebuilds only the dirty derived indexes, avoiding full `O(B)` bill
    /// re-projection unless fiscal year configuration (`bills_fy_dirty`) actually changed.
    pub fn ensure_reports_fresh(&mut self) {
        let missing_bills = self.report_index.receipts.is_empty()
            && self
                .cache
                .get(&ResourceName::BillResource)
                .is_some_and(|m| !m.is_empty());

        if self.bills_fy_dirty || missing_bills {
            self.rebuild_derived_indexes();
            return;
        }

        let missing_vehicles = !self.derived.load().vehicle_read_index.built
            && self
                .cache
                .get(&ResourceName::VehicleResource)
                .is_some_and(|m| !m.is_empty());

        let any_other_dirty = self.dimensions_dirty
            || self.aliases_dirty
            || self.history_dirty
            || self.categories_dirty
            || self.settings_dirty
            || self.branches_dirty
            || self.users_dirty
            || self.vehicles_dirty
            || self.rules_dirty
            || missing_vehicles;

        if !any_other_dirty {
            return;
        }

        let mut next = self.clone_derived_for_mutation();

        let settings_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::SettingResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let rules_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BillingRuleResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let branches_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BranchResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let categories_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::VehicleCategoryResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let dir_users = self.collect_directory_users();

        if self.dimensions_dirty || self.categories_dirty || self.branches_dirty || self.users_dirty {
            self.report_index.rebuild_dimensions(
                branches_vec.iter().copied(),
                dir_users.iter(),
                rules_vec.iter().copied(),
                categories_vec.iter().copied(),
                &self.fy_config,
            );
        }

        if self.rules_dirty || self.dimensions_dirty {
            next.billing_rule_index = Arc::new(BillingRuleIndex::build(rules_vec.iter().copied()));
        }

        if self.settings_dirty {
            let (s_map, d_set) =
                DerivedReadIndexes::build_settings_only(settings_vec.iter().copied());
            self.settings_cache = Some(Arc::clone(&d_set));
            next.settings_by_tenant = s_map;
            next.default_settings = d_set;
            let (
                active_fy_by_tenant,
                unscoped_active_fy,
                default_active_fy,
                fy_config_by_tenant,
                unscoped_fy_config,
            ) = DerivedReadIndexes::build_tenant_fiscal_year_indexes(&settings_vec, &rules_vec);
            next.active_fy_by_tenant = active_fy_by_tenant;
            next.unscoped_active_fy = unscoped_active_fy;
            next.default_active_fy = default_active_fy;
            next.fy_config_by_tenant = fy_config_by_tenant;
            next.unscoped_fy_config = unscoped_fy_config;
        }

        if self.categories_dirty || self.dimensions_dirty {
            next.category_lookup = Arc::new(self.report_index.category_lookup.clone());
        }

        if self.users_dirty {
            let new_dir = Arc::new(UserDirectory::from_resources(
                dir_users.clone(),
                self.user_version,
            ));
            next.effective_permissions = self.build_effective_permissions_snapshot(&new_dir);
            next.user_directory = new_dir;
        }

        if self.branches_dirty || self.settings_dirty || self.users_dirty {
            next.known_branches = Arc::new(KnownBranchesSet::build(
                branches_vec.iter().copied(),
                settings_vec.iter().copied(),
                dir_users.iter(),
            ));
            next.tenant_codes = Arc::new(TenantCodeRegistry::build(
                settings_vec.iter().copied(),
                branches_vec.iter().copied(),
            ));
        }

        if self.aliases_dirty {
            self.vehicle_aliases = VehicleAliasMap::build(
                self.cache
                    .get(&ResourceName::VehicleResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
                self.cache
                    .get(&ResourceName::VehicleHistoryResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
            );
            next.vehicle_aliases = Arc::new(self.vehicle_aliases.clone());
        }

        if self.history_dirty {
            self.apply_history_updates(&mut next);
        }

        if self.vehicles_dirty || missing_vehicles {
            next.vehicle_read_index = Arc::new(VehicleReadIndex::build(
                self.cache
                    .get(&ResourceName::VehicleResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
            ));
        }

        self.dimensions_dirty = false;
        self.aliases_dirty = false;
        self.categories_dirty = false;
        self.settings_dirty = false;
        self.branches_dirty = false;
        self.bill_plate_index_dirty = false;
        self.users_dirty = false;
        self.vehicles_dirty = false;
        self.rules_dirty = false;

        next.version_epoch = self.current_version_epoch();
        self.derived.store(Arc::new(next));
    }

    /// Returns tenant-scoped `AppSettings` without cross-tenant contamination.
    pub fn cached_settings_for_tenant(&self, ctx: &TenantContext) -> Arc<AppSettings> {
        if !self.settings_dirty {
            let derived = self.derived.load();
            if !derived.settings_by_tenant.is_empty() || !ctx.is_unrestricted_all_branches() {
                let s = derived.settings_for_tenant(ctx);
                // If tenant settings are populated or ctx is restricted, prefer derived or live scan if dirty
                if !derived.settings_by_tenant.is_empty() {
                    return s;
                }
            }
        }
        Arc::new(
            narayani_settings::load_settings_for_tenant(
                self.cache
                    .get(&ResourceName::SettingResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
                ctx,
            )
            .unwrap_or_default(),
        )
    }

    fn compute_live_active_fy_for_branch(&self, branch: Option<&str>) -> PrecomputedActiveFiscalYear {
        let settings_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::SettingResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let Some(branch_str) = branch.map(str::trim).filter(|s| !s.is_empty()) else {
            let unscoped_rows: Vec<&DatabaseResource> = settings_vec
                .into_iter()
                .filter(|res| extract_sangh_branch_from_resource(res).is_none())
                .collect();
            return extract_active_fiscal_year_from_resources(unscoped_rows)
                .map(|(y, _)| PrecomputedActiveFiscalYear::from_start_year(y))
                .unwrap_or_default();
        };
        let requested_slugs: HashSet<String> = split_sangh_branches(branch_str)
            .into_iter()
            .map(|t| normalize_tenant_slug(&t))
            .filter(|s| !s.is_empty())
            .collect();
        let mut tenant_rows: Vec<&DatabaseResource> = Vec::new();
        let mut unscoped_rows: Vec<&DatabaseResource> = Vec::new();
        for res in settings_vec {
            if let Some(sb) = extract_sangh_branch_from_resource(res) {
                let matches = split_sangh_branches(&sb).into_iter().any(|t| {
                    let slug = normalize_tenant_slug(&t);
                    !slug.is_empty() && requested_slugs.contains(&slug)
                });
                if matches {
                    tenant_rows.push(res);
                }
            } else {
                unscoped_rows.push(res);
            }
        }
        extract_active_fiscal_year_from_resources(tenant_rows)
            .or_else(|| extract_active_fiscal_year_from_resources(unscoped_rows))
            .map(|(y, _)| PrecomputedActiveFiscalYear::from_start_year(y))
            .unwrap_or_default()
    }

    /// Returns the launch-precomputed active fiscal year for `branch` (or falls back to a
    /// tenant-scoped live scan if `SettingResource` has pending dirty updates), defaulting to `2083/2084`.
    pub fn active_fiscal_year_for_branch(&self, branch: Option<&str>) -> PrecomputedActiveFiscalYear {
        if !self.settings_dirty {
            return self.derived.load().active_fy_for_branch(branch);
        }
        self.compute_live_active_fy_for_branch(branch)
    }

    /// Returns the launch-precomputed active fiscal year for `ctx`, strictly isolated per tenant
    /// scope and falling back to unscoped settings -> `2083/2084`.
    pub fn active_fiscal_year_for_tenant(&self, ctx: &TenantContext) -> PrecomputedActiveFiscalYear {
        if !self.settings_dirty {
            return self.derived.load().active_fy_for_tenant(ctx);
        }
        if ctx.is_unrestricted_all_branches() {
            return self.compute_live_active_fy_for_branch(None);
        }
        self.compute_live_active_fy_for_branch(ctx.sangh_branch())
    }

    /// Returns a tenant-scoped `FiscalYearConfig` (precomputed at launch in O(1) when clean).
    pub fn fy_config_for_tenant(&self, ctx: &TenantContext) -> FiscalYearConfig {
        if !self.settings_dirty && !self.bills_fy_dirty {
            return self.derived.load().fy_config_for_tenant(ctx);
        }
        let settings_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::SettingResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let rules_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BillingRuleResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let sorted_settings = DerivedReadIndexes::sort_settings_for_fiscal_year(&settings_vec);
        let mut sorted_rules = rules_vec;
        sorted_rules.sort_by_key(|r| r.id.unwrap_or(0));

        if ctx.is_unrestricted_all_branches() {
            let mut cfg = FiscalYearConfig::from_settings(&sorted_settings);
            cfg.apply_billing_rules(&sorted_rules);
            return cfg;
        }

        let mut tenant_settings: Vec<&DatabaseResource> = Vec::new();
        let mut unscoped_settings: Vec<&DatabaseResource> = Vec::new();
        for res in sorted_settings {
            if extract_sangh_branch_from_resource(res).is_none() {
                unscoped_settings.push(res);
            } else if ctx.allows_resource(res) {
                tenant_settings.push(res);
            }
        }
        tenant_settings.extend(unscoped_settings);

        let filtered_rules: Vec<&DatabaseResource> = sorted_rules
            .into_iter()
            .filter(|r| extract_sangh_branch_from_resource(r).is_none() || ctx.allows_resource(r))
            .collect();

        let mut cfg = FiscalYearConfig::from_settings(&tenant_settings);
        cfg.apply_billing_rules(&filtered_rules);
        cfg
    }

    /// Returns `(global_default_full_fy, map_of_tenant_slug_to_full_fy)` from the precomputed index.
    pub fn precomputed_tenant_active_fiscal_years(&self) -> (String, HashMap<String, String>) {
        if !self.settings_dirty {
            let d = self.derived.load();
            let by_tenant = d
                .active_fy_by_tenant
                .iter()
                .map(|(k, v)| (k.clone(), v.full.clone()))
                .collect();
            return (d.default_active_fy.full.clone(), by_tenant);
        }
        let settings_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::SettingResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        let (active_fy_by_tenant, _, default_active_fy, _, _) =
            DerivedReadIndexes::build_tenant_fiscal_year_indexes(&settings_vec, &[]);
        let by_tenant = active_fy_by_tenant
            .into_iter()
            .map(|(k, v)| (k, v.full))
            .collect();
        (default_active_fy.full, by_tenant)
    }

    pub fn cached_settings_ref(&self) -> Arc<AppSettings> {
        if let Some(ref s) = self.settings_cache {
            return Arc::clone(s);
        }
        Arc::new(
            load_settings_from_resources(
                self.cache
                    .get(&ResourceName::SettingResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
            )
            .unwrap_or_default(),
        )
    }

    pub fn cached_settings(&mut self) -> Arc<AppSettings> {
        if let Some(ref s) = self.settings_cache {
            return Arc::clone(s);
        }
        let s = Arc::new(
            load_settings_from_resources(
                self.cache
                    .get(&ResourceName::SettingResource)
                    .into_iter()
                    .flat_map(|m| m.values()),
            )
            .unwrap_or_default(),
        );
        self.settings_cache = Some(Arc::clone(&s));
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sample_vehicle(id: i32, number: &str, owner_name: &str, vehicle_id: i64) -> DatabaseResource {
        DatabaseResource {
            id: Some(id),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(serde_json::json!({
                "VehicleNumber": number,
                "VehicleId": vehicle_id,
                "Registration": {
                    "Status": "ACTIVE"
                },
                "Owners": [
                    {
                        "Name": owner_name,
                        "Type": "Individual",
                        "IsActive": true
                    }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        }
    }

    #[test]
    fn test_cache_new_and_empty() {
        let cache = Cache::new();
        assert_eq!(cache.read(ResourceName::VehicleResource, 1), None);
        assert_eq!(cache.read_all(ResourceName::VehicleResource), Err(()));
    }

    #[test]
    fn test_cache_write_and_read() {
        let mut cache = Cache::new();
        let res = make_sample_vehicle(1, "BA-01-PA-1234", "Hari Bahadur", 1001);

        cache.write(ResourceName::VehicleResource, 1, res.clone());
        let fetched = cache.read(ResourceName::VehicleResource, 1);
        assert_eq!(fetched, Some(res));

        // Non-existent id
        assert_eq!(cache.read(ResourceName::VehicleResource, 999), None);
        // Non-existent resource name
        assert_eq!(cache.read(ResourceName::BillResource, 1), None);
    }

    #[test]
    fn test_cache_write_overwrite() {
        let mut cache = Cache::new();
        let res1 = make_sample_vehicle(1, "OLD-NUMBER", "Hari", 1001);
        let res2 = make_sample_vehicle(1, "NEW-NUMBER", "Hari Bahadur", 1001);

        cache.write(ResourceName::VehicleResource, 1, res1);
        cache.write(ResourceName::VehicleResource, 1, res2.clone());

        assert_eq!(cache.read(ResourceName::VehicleResource, 1), Some(res2));
    }

    #[test]
    fn test_cache_read_all() {
        let mut cache = Cache::new();
        let v1 = make_sample_vehicle(1, "V1", "Owner 1", 101);
        let v2 = make_sample_vehicle(2, "V2", "Owner 2", 102);
        cache.write(ResourceName::VehicleResource, 1, v1);
        cache.write(ResourceName::VehicleResource, 2, v2);

        let all = cache.read_all(ResourceName::VehicleResource).expect("read_all failed");
        assert_eq!(all.len(), 2);

        // Another resource category is still empty
        assert_eq!(cache.read_all(ResourceName::UserResource), Err(()));
    }

    #[test]
    fn test_cache_search_flat_field() {
        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 1, make_sample_vehicle(1, "BA-01-PA-1111", "Ram", 101));
        cache.write(ResourceName::VehicleResource, 2, make_sample_vehicle(2, "BA-02-PA-2222", "Shyam", 102));

        let (matches, count) = cache.search_innercontent(ResourceName::VehicleResource, "VehicleNumber", "1111", 10);
        assert_eq!(count, 1);
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].id, Some(1));
    }

    #[test]
    fn test_cache_search_nested_field() {
        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 1, make_sample_vehicle(1, "V1", "Ram", 101));

        let (matches, count) = cache.search_innercontent(ResourceName::VehicleResource, "Registration.Status", "active", 10);
        assert_eq!(count, 1);
        assert_eq!(matches.len(), 1);

        let (matches_none, count_none) = cache.search_innercontent(ResourceName::VehicleResource, "Registration.Status", "expired", 10);
        assert_eq!(count_none, 0);
        assert_eq!(matches_none.len(), 0);
    }

    #[test]
    fn test_cache_search_array_of_objects() {
        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 1, make_sample_vehicle(1, "V1", "Kiran Shrestha", 101));
        cache.write(ResourceName::VehicleResource, 2, make_sample_vehicle(2, "V2", "Sita Sharma", 102));

        let (matches, count) = cache.search_innercontent(ResourceName::VehicleResource, "Owners.Name", "shrestha", 10);
        assert_eq!(count, 1);
        assert_eq!(matches[0].id, Some(1));
    }

    #[test]
    fn test_cache_search_array_indexed_path() {
        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 1, make_sample_vehicle(1, "V1", "Kiran Shrestha", 101));

        let (matches, count) = cache.search_innercontent(ResourceName::VehicleResource, "Owners.0.Name", "Kiran", 10);
        assert_eq!(count, 1);
        assert_eq!(matches.len(), 1);

        // Index 1 does not exist
        let (matches_idx1, count_idx1) = cache.search_innercontent(ResourceName::VehicleResource, "Owners.1.Name", "Kiran", 10);
        assert_eq!(count_idx1, 0);
        assert_eq!(matches_idx1.len(), 0);
    }

    #[test]
    fn test_cache_search_number_and_boolean() {
        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 1, make_sample_vehicle(1, "V1", "Ram", 554433));

        // Search number
        let (matches_num, count_num) = cache.search_innercontent(ResourceName::VehicleResource, "VehicleId", "554433", 10);
        assert_eq!(count_num, 1);
        assert_eq!(matches_num.len(), 1);

        // Search boolean
        let (matches_bool, count_bool) = cache.search_innercontent(ResourceName::VehicleResource, "Owners.IsActive", "true", 10);
        assert_eq!(count_bool, 1);
        assert_eq!(matches_bool.len(), 1);
    }

    #[test]
    fn test_cache_search_empty_query_returns_all() {
        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 1, make_sample_vehicle(1, "V1", "Ram", 101));
        cache.write(ResourceName::VehicleResource, 2, make_sample_vehicle(2, "V2", "Shyam", 102));

        let (matches, count) = cache.search_innercontent(ResourceName::VehicleResource, "VehicleNumber", "", 10);
        assert_eq!(count, 2);
        assert_eq!(matches.len(), 2);

        let (matches_whitespace, count_ws) = cache.search_innercontent(ResourceName::VehicleResource, "VehicleNumber", "   ", 10);
        assert_eq!(count_ws, 2);
        assert_eq!(matches_whitespace.len(), 2);
    }

    #[test]
    fn test_cache_search_limit_capping() {
        let mut cache = Cache::new();
        for i in 1..=5 {
            cache.write(ResourceName::VehicleResource, i, make_sample_vehicle(i, &format!("VEHICLE-{i}"), "Same Owner", 100 + i as i64));
        }

        // Limit = 2, total matches = 5
        let (matches, count) = cache.search_innercontent(ResourceName::VehicleResource, "Owners.Name", "Same Owner", 2);
        assert_eq!(count, 5);
        assert_eq!(matches.len(), 2);
    }

    #[test]
    fn test_cache_search_batch_pagination() {
        let mut cache = Cache::new();
        for i in 1..=10 {
            cache.write(ResourceName::VehicleResource, i, make_sample_vehicle(i, &format!("BA-TEST-{i}"), "Common", 200 + i as i64));
        }

        // Page 1: limit 3, starting_from 0
        let page1 = cache.search_innercontent_batch(ResourceName::VehicleResource, "Owners.Name", "Common", 3, 0);
        assert_eq!(page1.len(), 3);

        // Page 2: limit 3, starting_from 3
        let page2 = cache.search_innercontent_batch(ResourceName::VehicleResource, "Owners.Name", "Common", 3, 3);
        assert_eq!(page2.len(), 3);

        // Beyond items: starting_from 15
        let beyond = cache.search_innercontent_batch(ResourceName::VehicleResource, "Owners.Name", "Common", 3, 15);
        assert_eq!(beyond.len(), 0);

        // Empty query batch pagination
        let page_empty = cache.search_innercontent_batch(ResourceName::VehicleResource, "Owners.Name", "", 4, 0);
        assert_eq!(page_empty.len(), 4);
    }

    #[test]
    fn test_deduplicate_vehicles_by_id_and_copy_metadata() {
        let mut v1 = make_sample_vehicle(1, "Ba Pra-53-01-0-2256", "Addidas vandari", 35903);
        v1.external_content = Some(serde_json::json!({ "createdTime": "2026-11-04T11:46:07Z" }));

        let mut v2 = make_sample_vehicle(2, "OTHER-NUM-9999", "Addidas vandari", 35903);
        v2.external_content = Some(serde_json::json!({ "createdTime": "2026-11-01T06:56:22Z" }));
        if let Some(Value::Object(ref mut map)) = v2.inner_content {
            map.insert(
                "metadata".to_string(),
                serde_json::json!({
                    "tags": ["blacklisted"],
                    "isBlacklisted": true,
                    "blacklistSource": "tqms"
                }),
            );
        }

        let deduped = Cache::deduplicate_vehicle_resources(vec![v1, v2]);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].id, Some(1));
        let meta = deduped[0]
            .inner_content
            .as_ref()
            .and_then(|v| v.get("metadata"))
            .expect("metadata should be copied onto retained latest vehicle");
        assert_eq!(meta["isBlacklisted"], true);
        assert_eq!(meta["blacklistSource"], "tqms");
    }

    #[test]
    fn test_deduplicate_vehicles_by_number_and_copy_metadata() {
        let mut v1 = make_sample_vehicle(10, "Ba Pra-53-01-0-2256", "Owner A", 1001);
        v1.external_content = Some(serde_json::json!({ "createdTime": "2026-11-05T10:00:00Z" }));
        if let Some(Value::Object(ref mut map)) = v1.inner_content {
            map.insert("metadata".to_string(), Value::Null);
        }

        let mut v2 = make_sample_vehicle(11, "BA PRA 53 01 0 2256", "Owner B", 1002);
        // No createdTime -> assumed oldest
        if let Some(Value::Object(ref mut map)) = v2.inner_content {
            map.insert(
                "metadata".to_string(),
                serde_json::json!({
                    "tags": ["blacklisted"],
                    "performedBy": "admin@narayanisangh.com"
                }),
            );
        }

        let v3 = make_sample_vehicle(12, "BA-01-PA-9999", "Owner C", 1003);

        let deduped = Cache::deduplicate_vehicle_resources(vec![v1, v2, v3]);
        assert_eq!(deduped.len(), 2);
        assert_eq!(deduped[0].id, Some(10));
        assert_eq!(deduped[1].id, Some(12));

        let meta = deduped[0]
            .inner_content
            .as_ref()
            .and_then(|v| v.get("metadata"))
            .expect("metadata should be copied from older duplicate without createdTime");
        assert_eq!(meta["performedBy"], "admin@narayanisangh.com");
        assert!(deduped[1].inner_content.as_ref().unwrap().get("metadata").is_none());
    }

    #[test]
    fn test_deduplicate_vehicles_selects_latest_created_time_and_missing_is_oldest() {
        // Record with no createdTime (even with highest DB id) should be treated as oldest
        let mut v_no_time = make_sample_vehicle(99, "Ba Pra-53-01-0-2256", "Oldest No Time", 35903);
        if let Some(Value::Object(ref mut map)) = v_no_time.inner_content {
            map.insert(
                "metadata".to_string(),
                serde_json::json!({ "tags": ["blacklisted"], "blacklistedReason": "legacy" }),
            );
        }

        let mut v_older = make_sample_vehicle(10, "Ba Pra-53-01-0-2256", "Middle Owner", 35903);
        v_older.external_content = Some(serde_json::json!({ "createdTime": "2026-11-01T06:56:22Z" }));

        let mut v_latest = make_sample_vehicle(20, "Ba Pra-53-01-0-2256", "Latest Owner", 35903);
        v_latest.external_content = Some(serde_json::json!({ "createdTime": "2026-11-04T11:46:07Z" }));

        let deduped = Cache::deduplicate_vehicle_resources(vec![v_no_time, v_older, v_latest]);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].id, Some(20));
        let inner = deduped[0].inner_content.as_ref().unwrap();
        assert_eq!(inner["Owners"][0]["Name"], "Latest Owner");
        assert_eq!(inner["metadata"]["blacklistedReason"], "legacy");
    }

    #[test]
    fn test_cache_write_vehicle_same_id_or_same_number_keeps_only_latest() {
        let mut cache = Cache::new();

        // 1. Write older record with blacklist metadata (no createdTime -> oldest)
        let mut older = make_sample_vehicle(1, "LU-548-GA-0001", "Old Owner", 36017);
        if let Some(Value::Object(ref mut map)) = older.inner_content {
            map.insert(
                "metadata".to_string(),
                serde_json::json!({ "isBlacklisted": true }),
            );
        }
        cache.write(ResourceName::VehicleResource, 1, older);

        // 2. Write newer record with SAME VehicleId 36017 but different DB id (2) and updated number
        let mut newer = make_sample_vehicle(2, "LU-548-GA-6236", "Latest Owner", 36017);
        newer.external_content = Some(serde_json::json!({ "createdTime": "2026-11-05T11:09:07Z" }));
        cache.write(ResourceName::VehicleResource, 2, newer);

        let all = cache.read_all(ResourceName::VehicleResource).unwrap();
        assert_eq!(all.len(), 1, "only latest vehicle must remain in cache");
        assert_eq!(all[0].id, Some(2));
        let inner = all[0].inner_content.as_ref().unwrap();
        assert_eq!(inner["Owners"][0]["Name"], "Latest Owner");
        assert_eq!(inner["metadata"]["isBlacklisted"], true);

        // 3. Writing an OLDER record with SAME normalized VehicleNumber must NOT overwrite newer record,
        //    and if the older record adds metadata while winner lacks one, winner receives it cleanly.
        let mut stale_same_num = make_sample_vehicle(3, "lu 548 ga 6236", "Stale Owner", 99999);
        stale_same_num.external_content =
            Some(serde_json::json!({ "createdTime": "2026-11-01T00:00:00Z" }));
        cache.write(ResourceName::VehicleResource, 3, stale_same_num);

        let after_stale = cache.read_all(ResourceName::VehicleResource).unwrap();
        assert_eq!(after_stale.len(), 1);
        assert_eq!(after_stale[0].id, Some(2));
        assert_eq!(
            after_stale[0].inner_content.as_ref().unwrap()["Owners"][0]["Name"],
            "Latest Owner"
        );
    }

    #[test]
    fn test_deduplicate_vehicles_transitive_id_and_number_match() {
        let mut r1 = make_sample_vehicle(1, "NEW-001", "Newest Owner", 100);
        r1.external_content = Some(serde_json::json!({ "createdTime": "2026-11-05T10:00:00Z" }));

        let mut r2 = make_sample_vehicle(2, "OLD-001", "Middle Owner", 100);
        r2.external_content = Some(serde_json::json!({ "createdTime": "2026-11-03T10:00:00Z" }));

        let mut r3 = make_sample_vehicle(3, "OLD-001", "Oldest Transitive Owner", 200);
        r3.external_content = Some(serde_json::json!({ "createdTime": "2026-11-01T10:00:00Z" }));
        if let Some(Value::Object(ref mut map)) = r3.inner_content {
            map.insert(
                "metadata".to_string(),
                serde_json::json!({ "tags": ["blacklisted"] }),
            );
        }

        let deduped = Cache::deduplicate_vehicle_resources(vec![r3, r2, r1]);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].id, Some(1));
        assert_eq!(
            deduped[0].inner_content.as_ref().unwrap()["metadata"]["tags"][0],
            "blacklisted"
        );
    }

    #[test]
    fn test_cache_search_broadens_by_canonical_vehicle_number_and_history_without_mutating_data() {
        let mut cache = Cache::new();
        // Stored with canonical "Province-4-15-23-KHA-5555"
        cache.write(
            ResourceName::VehicleResource,
            10,
            make_sample_vehicle(10, "Province-4-15-23-KHA-5555", "Gandaki Owner", 41523),
        );
        // Stored with transitional provincial plate, with historical zonal plate recorded in VehicleHistoryResource
        cache.write(
            ResourceName::VehicleResource,
            20,
            make_sample_vehicle(20, "Province-3-01-23-KHA-5555", "Bagmati Owner", 30123),
        );

        let before = serde_json::json!({
            "VehicleId": "30123",
            "VehicleNumber": "BA-23-KHA-5555"
        });
        let after = serde_json::json!({
            "VehicleId": "30123",
            "VehicleNumber": "Province-3-01-23-KHA-5555"
        });
        let mut chain =
            narayani_vehicle_history::VehicleHistoryChain::new("VHIST-CACHE-20".to_string());
        chain.prepend_node(
            narayani_vehicle_history::VehicleChangeType::Create,
            Some(20),
            None,
            Some(&before),
            None,
            None,
        );
        chain.prepend_node(
            narayani_vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(20),
            Some(&before),
            Some(&after),
            None,
            None,
        );
        cache.write(
            ResourceName::VehicleHistoryResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: None,
            },
        );

        // 1. Canonical provincial aliases find the stored "Province-4-15-23-KHA-5555" without changing stored data
        for alias in [
            "Ga Pra 15-23-KHA-5555",
            "P4-15-23-KHA-5555",
            "Gandaki Pradesh 15 23 KHA 5555",
        ] {
            let (matches, count) =
                cache.search_innercontent(ResourceName::VehicleResource, "VehicleNumber", alias, 10);
            assert_eq!(count, 1, "expected 1 hit for alias {alias}");
            assert_eq!(matches[0].id, Some(10));
            assert_eq!(
                matches[0].inner_content.as_ref().unwrap()["VehicleNumber"],
                "Province-4-15-23-KHA-5555"
            );
        }

        // Verify stored cache entry was never altered
        assert_eq!(
            cache
                .read(ResourceName::VehicleResource, 10)
                .unwrap()
                .inner_content
                .unwrap()["VehicleNumber"],
            "Province-4-15-23-KHA-5555"
        );

        // 2. Historical zonal plate (and its alias "Bagmati 23 KHA 5555") finds vehicle 20 ("Province-3-01-23-KHA-5555")
        for hist_query in ["BA-23-KHA-5555", "Bagmati 23 KHA 5555"] {
            let (matches, count) = cache.search_innercontent(
                ResourceName::VehicleResource,
                "VehicleNumber",
                hist_query,
                10,
            );
            assert_eq!(count, 1, "expected 1 hit for historical query {hist_query}");
            assert_eq!(matches[0].id, Some(20));
            assert_eq!(
                matches[0].inner_content.as_ref().unwrap()["VehicleNumber"],
                "Province-3-01-23-KHA-5555"
            );
        }
    }

    #[test]
    fn test_vehicle_number_search_normalizes_nepali_digits_in_request_only() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleNumber": "LU-548-GA-6236",
                    "NormalizedVehicleNumber": "LU548GA6236",
                    "VehicleId": 36048,
                    "Owners": [{ "Name": "Ascii Owner 777" }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.write(
            ResourceName::VehicleResource,
            11,
            make_sample_vehicle(11, "Province-4-15-23-KHA-5555", "Gandaki Owner", 41523),
        );
        // Stored with Nepali digits — must NOT match ASCII request digits
        cache.write(
            ResourceName::VehicleResource,
            12,
            make_sample_vehicle(12, "BA-०१-PA-९९९९", "Nepali Stored Plate", 9999),
        );
        // Non-VehicleResource entry to verify field normalization stays scoped to VehicleResource
        cache.write(
            ResourceName::BillResource,
            50,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "VehicleNumber": "LU-548-GA-6236",
                    "Amount": 500
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        for field in ["VehicleNumber", "NormalizedVehicleNumber"] {
            for query in ["LU-५४८-GA-६२३६", "६२३६"] {
                let (matches, count) =
                    cache.search_innercontent(ResourceName::VehicleResource, field, query, 10);
                assert_eq!(count, 1, "expected 1 hit for {field} query {query}");
                assert_eq!(matches[0].id, Some(10));

                let batch = cache.search_innercontent_batch(
                    ResourceName::VehicleResource,
                    field,
                    query,
                    10,
                    0,
                );
                assert_eq!(batch.len(), 1);
                assert_eq!(batch[0].id, Some(10));
            }
        }

        let (alias_matches, alias_count) = cache.search_innercontent(
            ResourceName::VehicleResource,
            "VehicleNumber",
            "Ga Pra १५-२३-KHA-५५५५",
            10,
        );
        assert_eq!(alias_count, 1);
        assert_eq!(alias_matches[0].id, Some(11));

        // Item 7: narayani-plate now canonicalizes Devanagari digits/letters, so BA-०१-PA-९९९९
        // matches ASCII BA-01-PA-9999 via canonical_normalized_key.
        let (nepali_stored_hits, nepali_stored_count) = cache.search_innercontent(
            ResourceName::VehicleResource,
            "VehicleNumber",
            "BA-01-PA-9999",
            10,
        );
        assert_eq!(nepali_stored_count, 1);
        assert_eq!(nepali_stored_hits[0].id, Some(12));

        // Non-vehicle-number field and non-VehicleResource remain untouched
        let (_, owner_count) = cache.search_innercontent(
            ResourceName::VehicleResource,
            "Owners.Name",
            "७७७",
            10,
        );
        assert_eq!(owner_count, 0);

        // Issue 5.6: BillResource VehicleNumber search now normalizes Nepali digits and expands
        // via VehicleSearchExpansion (while non-plate fields like Owners.Name stay untouched).
        let (_, bill_count) = cache.search_innercontent(
            ResourceName::BillResource,
            "VehicleNumber",
            "६२३६",
            10,
        );
        assert_eq!(bill_count, 1);
    }

    #[test]
    fn test_vehicle_cache_preserves_distinct_sangh_branch_copies() {
        let copy_a = DatabaseResource {
            id: Some(101),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(serde_json::json!({
                "VehicleId": 9901,
                "VehicleNumber": "RA-15-GHA-1899",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: Some(serde_json::json!({ "createdTime": "2026-01-01T00:00:00Z" })),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };
        let copy_b = DatabaseResource {
            id: Some(102),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(serde_json::json!({
                "VehicleId": 9901,
                "VehicleNumber": "RA-15-GHA-1899",
                "sanghBranch": "One Truck Sthaniya"
            })),
            external_content: Some(serde_json::json!({ "createdTime": "2026-01-01T00:00:00Z" })),
            sangh_branch: Some("One Truck Sthaniya".to_string()),
        };
        let dup_a = DatabaseResource {
            id: Some(103),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(serde_json::json!({
                "VehicleId": 9901,
                "VehicleNumber": "RA-15-GHA-1899",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: Some(serde_json::json!({ "createdTime": "2026-02-01T00:00:00Z" })),
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        };

        let deduped = Cache::deduplicate_vehicle_resources(vec![
            copy_a.clone(),
            copy_b.clone(),
            dup_a.clone(),
        ]);
        assert_eq!(deduped.len(), 2);
        assert!(deduped.iter().any(|r| r.id == Some(102)));
        assert!(deduped.iter().any(|r| r.id == Some(103)));

        let mut cache = Cache::new();
        cache.write(ResourceName::VehicleResource, 101, copy_a);
        cache.write(ResourceName::VehicleResource, 102, copy_b);
        cache.write(ResourceName::VehicleResource, 103, dup_a);

        let all = cache.read_all(ResourceName::VehicleResource).unwrap();
        assert_eq!(all.len(), 2);
        assert!(cache.read(ResourceName::VehicleResource, 102).is_some());
        assert!(cache.read(ResourceName::VehicleResource, 103).is_some());
        assert!(cache.read(ResourceName::VehicleResource, 101).is_none());
    }

    #[test]
    fn test_reports_dirty_flag_short_circuit() {
        let mut cache = Cache::new();
        assert!(!cache.is_reports_dirty());

        cache.write(
            ResourceName::VehicleResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({ "VehicleId": 10 })),
                external_content: None,
                sangh_branch: None,
            },
        );
        assert!(cache.is_reports_dirty());
        cache.ensure_reports_fresh();
        assert!(!cache.is_reports_dirty());

        // BillResource write updates report_index incrementally (zero dirty mark)
        let v0 = cache.global_version();
        cache.write(
            ResourceName::BranchResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(serde_json::json!({ "name": "Main" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        assert!(cache.is_reports_dirty());
        assert!(cache.global_version() > v0);
        cache.ensure_reports_fresh();
        assert!(!cache.is_reports_dirty());
    }

    #[test]
    fn test_audit_writes_do_not_bump_global_version_and_blacklist_search_deduplicates() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 500,
                    "VehicleNumber": "BA-01-KA-500",
                    "SanghBranch": "Loadboard sthaniya",
                    "metadata": { "isBlacklisted": true }
                })),
                external_content: Some(serde_json::json!({ "createdTime": "2026-01-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        // Newer snapshot clears blacklist (simulate raw cache insert before dedup)
        cache.cache.get_mut(&ResourceName::VehicleResource).unwrap().insert(
            11,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 500,
                    "VehicleNumber": "BA-01-KA-500",
                    "SanghBranch": "Loadboard sthaniya",
                    "metadata": { "isBlacklisted": false }
                })),
                external_content: Some(serde_json::json!({ "createdTime": "2026-06-01T00:00:00Z" })),
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );

        let v_before_audit = cache.global_version();
        let fp_before = cache.resources_version_fingerprint(&[
            ResourceName::VehicleResource,
            ResourceName::BillResource,
        ]);

        cache.write(
            ResourceName::AuditTrailResource,
            100,
            DatabaseResource {
                id: Some(100),
                resource_name: Some(ResourceName::AuditTrailResource),
                inner_content: Some(serde_json::json!({ "action": "READ" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.write(
            ResourceName::ActionLogsResource,
            101,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::ActionLogsResource),
                inner_content: Some(serde_json::json!({ "action": "READ" })),
                external_content: None,
                sangh_branch: None,
            },
        );

        assert_eq!(cache.global_version(), v_before_audit);
        assert_eq!(
            cache.resources_version_fingerprint(&[
                ResourceName::VehicleResource,
                ResourceName::BillResource,
            ]),
            fp_before
        );

        // Role policy upsert is idempotent (same content does not bump PermissionResource version)
        let pol = narayani_auth::RolePermissionResource {
            id: Some(1),
            resource_name: ResourceName::PermissionResource,
            inner_content: narayani_auth::RolePermissionPolicy {
                schema_version: "1.0".to_string(),
                tenant_id: "default".to_string(),
                role: "Admin".to_string(),
                status: "ACTIVE".to_string(),
                branch_scope: None,
                branch_ids: Vec::new(),
                allow: std::collections::BTreeMap::new(),
                deny: std::collections::BTreeMap::new(),
                require_audit: Vec::new(),
                created_by: None,
                updated_by: None,
            },
            external_content: None,
        };
        cache.upsert_role_policy(pol.clone());
        let p_ver = cache.resource_version(ResourceName::PermissionResource);
        cache.upsert_role_policy(pol);
        assert_eq!(cache.resource_version(ResourceName::PermissionResource), p_ver);

        // isBlacklisted search deduplicates so newer unblacklisted record suppresses older blacklisted row
        let (hits, total) = cache.search_innercontent_scoped(
            ResourceName::VehicleResource,
            "isBlacklisted",
            "true",
            10,
            &TenantContext::SuperAdmin,
        );
        assert_eq!(total, 0);
        assert!(hits.is_empty());
    }

    #[test]
    fn test_branch_resource_uniqueness_enforced_in_cache() {
        let mut cache = Cache::new();
        let make_branch = |id: Option<i32>, inner: serde_json::Value| {
            let sangh_branch = narayani_core::extract_sangh_branch_from_value(&inner);
            DatabaseResource {
                id,
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(inner),
                external_content: None,
                sangh_branch,
            }
        };

        // Initial insert succeeds
        assert!(cache
            .try_write(
                ResourceName::BranchResource,
                13,
                make_branch(
                    Some(13),
                    serde_json::json!({
                        "code": "LB-01",
                        "name": "Mukhya sakha",
                        "status": "ACTIVE",
                        "sanghBranch": "Loadboard sthaniya"
                    })
                ),
            )
            .is_ok());
        let ver_after_insert = cache.resource_version(ResourceName::BranchResource);

        // Null tombstone with id=14 should be ignored for matching
        assert!(cache
            .try_write(
                ResourceName::BranchResource,
                14,
                DatabaseResource {
                    id: Some(14),
                    resource_name: Some(ResourceName::BranchResource),
                    inner_content: None,
                    external_content: None,
                    sangh_branch: None,
                },
            )
            .is_ok());

        // Duplicate code (case-insensitive + whitespace) blocked by try_write and write
        let dup_code = make_branch(
            Some(15),
            serde_json::json!({
                "code": " lb-01 ",
                "name": "Completely Different Name",
                "sanghBranch": "Loadboard sthaniya"
            }),
        );
        let ver_before_dup = cache.resource_version(ResourceName::BranchResource);
        let err = cache
            .try_write(ResourceName::BranchResource, 15, dup_code.clone())
            .expect_err("duplicate code must fail");
        assert_eq!(err.existing_id, Some(13));
        assert_eq!(err.matched_code.as_deref(), Some("lb-01"));
        assert!(err.matched_name.is_none());
        assert_eq!(
            cache.resource_version(ResourceName::BranchResource),
            ver_before_dup
        );
        assert!(cache.read(ResourceName::BranchResource, 15).is_none());

        cache.write(ResourceName::BranchResource, 15, dup_code);
        assert!(cache.read(ResourceName::BranchResource, 15).is_none());

        // Duplicate name blocked
        let dup_name = make_branch(
            Some(16),
            serde_json::json!({
                "code": "LB-99",
                "name": "MUKHYA SAKHA",
                "sanghBranch": "Loadboard sthaniya"
            }),
        );
        let err_name = cache
            .try_write(ResourceName::BranchResource, 16, dup_name)
            .expect_err("duplicate name must fail");
        assert_eq!(err_name.existing_id, Some(13));
        assert_eq!(err_name.matched_name.as_deref(), Some("MUKHYA SAKHA"));
        assert!(cache.read(ResourceName::BranchResource, 16).is_none());

        // Same ID update succeeds
        assert!(cache
            .try_write(
                ResourceName::BranchResource,
                13,
                make_branch(
                    Some(13),
                    serde_json::json!({
                        "code": "LB-01",
                        "name": "Mukhya sakha",
                        "phone": "9800000000",
                        "sanghBranch": "Loadboard sthaniya"
                    })
                ),
            )
            .is_ok());

        // Same code + name in a DIFFERENT tenant succeeds
        assert!(cache
            .try_write(
                ResourceName::BranchResource,
                18,
                make_branch(
                    Some(18),
                    serde_json::json!({
                        "code": "LB-01",
                        "name": "Mukhya sakha",
                        "sanghBranch": "Pokhara sthaniya"
                    })
                ),
            )
            .is_ok());

        // Distinct code and name in same tenant succeeds
        assert!(cache
            .try_write(
                ResourceName::BranchResource,
                17,
                make_branch(
                    Some(17),
                    serde_json::json!({
                        "code": "LB-02",
                        "name": "Dosro sakha",
                        "sanghBranch": "Loadboard sthaniya"
                    })
                ),
            )
            .is_ok());
        assert!(cache.resource_version(ResourceName::BranchResource) > ver_after_insert);
    }

    #[test]
    fn test_update_vehicle_documents_in_place_is_idempotent_and_preserves_derived_flags() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            42,
            DatabaseResource {
                id: Some(42),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(serde_json::json!({
                    "VehicleId": 4200,
                    "VehicleNumber": "NA-5-KHA-4242",
                    "sanghBranch": "Loadboard sthaniya",
                    "metadata": { "tags": ["displaced"], "isDisplaced": true }
                })),
                external_content: Some(serde_json::json!({
                    "createdTime": "2026-12-01T00:00:00Z"
                })),
                sangh_branch: Some("Loadboard sthaniya".to_string()),
            },
        );
        // Clear dirty flags by building derived cache once
        cache.ensure_reports_fresh();
        assert!(!cache.vehicles_dirty);
        assert!(!cache.aliases_dirty);

        let ver_before = cache.resource_version(ResourceName::VehicleResource);
        let comp = serde_json::json!({
            "insurance": { "Company": "Sagarmatha", "ExpiryBs": "2084-01-01" },
            "bluebook": {},
            "checkPass": {},
            "routePermit": {}
        });
        let docs = serde_json::json!([
            { "DocumentType": "Insurance", "ExpiryBs": "2084-01-01" }
        ]);

        let updated = cache
            .update_vehicle_documents_in_place(42, Some(&comp), &docs, "2026-12-14T15:00:00Z")
            .expect("initial update should return updated resource");
        assert_eq!(updated.inner_content.as_ref().unwrap()["Compliance"], comp);
        assert_eq!(
            updated.inner_content.as_ref().unwrap()["metadata"]["isDisplaced"],
            true
        );
        assert_eq!(
            updated.external_content.as_ref().unwrap()["createdTime"],
            "2026-12-01T00:00:00Z"
        );
        assert_eq!(
            updated.external_content.as_ref().unwrap()["vehicleDocuments"],
            docs
        );
        assert_eq!(
            updated.external_content.as_ref().unwrap()["vehicleDocumentsSyncedAt"],
            "2026-12-14T15:00:00Z"
        );
        assert_eq!(
            cache.resource_version(ResourceName::VehicleResource),
            ver_before + 1
        );
        assert!(!cache.vehicles_dirty);
        assert!(!cache.aliases_dirty);

        // Idempotent re-apply returns None and does not bump version
        assert!(cache
            .update_vehicle_documents_in_place(42, Some(&comp), &docs, "2026-12-14T15:05:00Z")
            .is_none());
        assert_eq!(
            cache.resource_version(ResourceName::VehicleResource),
            ver_before + 1
        );
    }

    #[test]
    fn test_precomputed_tenant_active_fiscal_years_and_dirty_refresh() {
        let mut cache = Cache::new();
        // Empty cache falls back to 2083/2084 across all scopes.
        let empty_fy = cache.active_fiscal_year_for_tenant(&TenantContext::SuperAdmin);
        assert_eq!(empty_fy.start_year, 2083);
        assert_eq!(empty_fy.full, "2083/2084");
        assert_eq!(empty_fy.short, "2083/84");

        // Seed Tenant A = 2084/2085, Tenant B = 2082/2083, Tenant C has no SettingResource.
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Alpha Sthaniya",
                    "fiscalYear": { "activeFiscalYears": ["2084/2085"] }
                })),
                external_content: None,
                sangh_branch: Some("Alpha Sthaniya".into()),
            },
        );
        cache.write(
            ResourceName::SettingResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Beta Sthaniya",
                    "fiscalYear": { "activeFiscalYears": ["2082/2083"] }
                })),
                external_content: None,
                sangh_branch: Some("Beta Sthaniya".into()),
            },
        );

        let alpha_ctx = TenantContext::tenant("Alpha Sthaniya");
        let beta_ctx = TenantContext::tenant("Beta Sthaniya");
        let gamma_ctx = TenantContext::tenant("Gamma Sthaniya");

        // Even while settings_dirty is true, helpers isolate tenants and default Gamma to 2083/2084.
        assert_eq!(cache.active_fiscal_year_for_tenant(&alpha_ctx).full, "2084/2085");
        assert_eq!(cache.active_fiscal_year_for_tenant(&beta_ctx).full, "2082/2083");
        assert_eq!(cache.active_fiscal_year_for_tenant(&gamma_ctx).full, "2083/2084");

        // Launch-style precomputation via rebuild_derived_indexes populates ArcSwap indexes.
        cache.rebuild_derived_indexes();
        let (_, by_tenant) = cache.precomputed_tenant_active_fiscal_years();
        assert_eq!(by_tenant.get("alpha-sthaniya").map(String::as_str), Some("2084/2085"));
        assert_eq!(by_tenant.get("beta-sthaniya").map(String::as_str), Some("2082/2083"));
        assert!(!by_tenant.contains_key("gamma-sthaniya"));

        assert_eq!(cache.active_fiscal_year_for_tenant(&alpha_ctx).short, "2084/85");
        assert_eq!(cache.active_fiscal_year_for_tenant(&beta_ctx).short, "2082/83");
        assert_eq!(cache.active_fiscal_year_for_tenant(&gamma_ctx).short, "2083/84");

        assert_eq!(
            cache.fy_config_for_tenant(&alpha_ctx).default_or_fallback(),
            "2084/2085"
        );
        assert_eq!(
            cache.fy_config_for_tenant(&beta_ctx).default_or_fallback(),
            "2082/2083"
        );
        assert_eq!(
            cache.fy_config_for_tenant(&gamma_ctx).default_or_fallback(),
            "2083/2084"
        );

        // Mutating Alpha's SettingResource updates immediately while dirty and after incremental refresh.
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Alpha Sthaniya",
                    "fiscalYear": { "activeFiscalYears": ["2085/2086"] }
                })),
                external_content: None,
                sangh_branch: Some("Alpha Sthaniya".into()),
            },
        );
        assert_eq!(cache.active_fiscal_year_for_tenant(&alpha_ctx).full, "2085/2086");
        cache.ensure_branches_and_settings_fresh();
        assert_eq!(cache.active_fiscal_year_for_tenant(&alpha_ctx).full, "2085/2086");
        assert_eq!(cache.active_fiscal_year_for_tenant(&beta_ctx).full, "2082/2083");
        assert_eq!(cache.active_fiscal_year_for_tenant(&gamma_ctx).full, "2083/2084");

        // Adding an unscoped fallback setting acts as fallback for Gamma without overriding Alpha or Beta.
        cache.write(
            ResourceName::SettingResource,
            3,
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "fiscalYear": { "currentFiscalYear": "2083/84" }
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.ensure_reports_fresh();
        assert_eq!(cache.active_fiscal_year_for_tenant(&alpha_ctx).full, "2085/2086");
        assert_eq!(cache.active_fiscal_year_for_tenant(&beta_ctx).full, "2082/2083");
        assert_eq!(cache.active_fiscal_year_for_tenant(&gamma_ctx).full, "2083/2084");
    }

    #[test]
    fn test_live_setting_with_billing_access_and_legacy_fy_mgmt_yields_2083_2084() {
        let mut cache = Cache::new();
        // Simulates production DB: 1 tenant-scoped structured SettingResource (using billingAccess without activeFiscalYears)
        // + 1 unscoped legacy fiscal-year-management row referencing 2082/83.
        cache.write(
            ResourceName::SettingResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "schemaVersion": 1,
                    "sanghBranch": "Loadboard sthaniya",
                    "fiscalYear": {
                        "billingAccess": {
                            "previousYear": { "fiscalYear": "2082/83", "status": "OPEN" },
                            "nextYear": { "fiscalYear": "2084/85", "status": "CLOSED" }
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some("Loadboard sthaniya".into()),
            },
        );
        cache.write(
            ResourceName::SettingResource,
            2,
            DatabaseResource {
                id: Some(2),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(serde_json::json!({
                    "key": "fiscal-year-management",
                    "fiscalYears": [
                        { "id": "fy-82", "code": "2082/83", "name": "2082/83", "status": "ACTIVE" }
                    ]
                })),
                external_content: None,
                sangh_branch: None,
            },
        );

        let (dirty_default, dirty_tenants) = cache.precomputed_tenant_active_fiscal_years();
        assert_eq!(dirty_default, "2083/2084");
        assert_eq!(dirty_tenants.len(), 1);
        assert_eq!(
            dirty_tenants.get("loadboard-sthaniya").map(String::as_str),
            Some("2083/2084")
        );

        cache.rebuild_derived_indexes();
        let (clean_default, clean_tenants) = cache.precomputed_tenant_active_fiscal_years();
        assert_eq!(clean_default, "2083/2084");
        assert_eq!(clean_tenants.len(), 1);
        assert_eq!(
            clean_tenants.get("loadboard-sthaniya").map(String::as_str),
            Some("2083/2084")
        );
    }

    #[test]
    fn test_bill_vehicle_number_search_expansion_and_no_bill_id_collision() {
        let mut cache = Cache::new();
        let mut chain =
            narayani_vehicle_history::VehicleHistoryChain::new("VHIST-BILL-42".to_string());
        let old_s = serde_json::json!({ "VehicleId": "5001", "VehicleNumber": "LU-1-KHA-4322" });
        let new_s = serde_json::json!({ "VehicleId": "5001", "VehicleNumber": "State-2-I-KK-9876" });
        chain.prepend_node(
            narayani_vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(42),
            Some(&old_s),
            Some(&new_s),
            None,
            None,
        );
        cache.write(
            ResourceName::VehicleHistoryResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        // Old-plate bill linked to history chain
        cache.write(
            ResourceName::BillResource,
            101,
            DatabaseResource {
                id: Some(101),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "vehicle": { "id": "5001", "vehicleNumber": "LU-1-KHA-4322" }
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        // Unrelated bill whose DB id == vehicle db_id (42) MUST NOT match
        cache.write(
            ResourceName::BillResource,
            42,
            DatabaseResource {
                id: Some(42),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "id": 42,
                    "vehicle": { "id": "7777", "vehicleNumber": "ME-1-PA-0001" }
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        // Same old plate in Tenant B must stay tenant-isolated
        cache.write(
            ResourceName::BillResource,
            202,
            DatabaseResource {
                id: Some(202),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "vehicle": { "id": "5001", "vehicleNumber": "LU-1-KHA-4322" }
                })),
                external_content: None,
                sangh_branch: Some("Tenant B".into()),
            },
        );

        let tenant_a = TenantContext::tenant("Tenant A");
        for q in ["State-2-I-KK-9876", "9876", "९८७६", "4322", "४३२२"] {
            let ids = cache.search_matching_ids_scoped(
                ResourceName::BillResource,
                "vehicleNumber",
                q,
                &tenant_a,
            );
            assert_eq!(ids, vec![101], "search_matching_ids_scoped dirty for {q}");
            let (rows, total) = cache.search_innercontent_scoped(
                ResourceName::BillResource,
                "vehicle.vehicleNumber",
                q,
                10,
                &tenant_a,
            );
            assert_eq!(total, 1, "search_innercontent_scoped dirty total for {q}");
            assert_eq!(rows[0].id, Some(101));
        }

        // Also test clean derived index path
        cache.rebuild_derived_indexes();
        let ids_clean = cache.search_matching_ids_scoped(
            ResourceName::BillResource,
            "VehicleNumber",
            "९८७६",
            &tenant_a,
        );
        assert_eq!(ids_clean, vec![101]);
    }

    #[test]
    fn test_bounded_missing_authz_cache_eviction_and_strict_invalidation() {
        let mut cache = Cache::new();
        for i in 0..(MAX_MISSING_AUTHZ_ENTRIES + 64) {
            cache.mark_role_policy_missing("tenant-a", &format!("role-{i}"));
            cache.mark_user_override_missing("tenant-a", i as i32);
        }
        assert_eq!(cache.missing_role_policies.len(), MAX_MISSING_AUTHZ_ENTRIES);
        assert_eq!(cache.missing_user_overrides.len(), MAX_MISSING_AUTHZ_ENTRIES);
        // Oldest entries were evicted, newest entries are retained
        assert!(!cache.is_role_policy_known_missing("tenant-a", "role-0"));
        assert!(cache.is_role_policy_known_missing(
            "tenant-a",
            &format!("role-{}", MAX_MISSING_AUTHZ_ENTRIES + 63)
        ));
        assert!(!cache.is_user_override_known_missing("tenant-a", 0));
        assert!(cache.is_user_override_known_missing(
            "tenant-a",
            (MAX_MISSING_AUTHZ_ENTRIES + 63) as i32
        ));

        // UserResource write invalidates that user_id's missing overrides cleanly
        let uid = (MAX_MISSING_AUTHZ_ENTRIES + 63) as i32;
        cache.write(
            ResourceName::UserResource,
            uid,
            DatabaseResource {
                id: Some(uid),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(serde_json::json!({ "email": "u@t.com", "role": "Cashier" })),
                external_content: None,
                sangh_branch: Some("Tenant A".into()),
            },
        );
        assert!(!cache.is_user_override_known_missing("tenant-a", uid));

        // PermissionResource write clears all negative caches
        cache.write(
            ResourceName::PermissionResource,
            1,
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(serde_json::json!({ "tenantId": "tenant-a", "role": "Cashier", "allow": {} })),
                external_content: None,
                sangh_branch: None,
            },
        );
        assert!(cache.missing_role_policies.is_empty());
        assert!(cache.missing_user_overrides.is_empty());
    }

    #[test]
    fn test_unified_version_epoch_lock_free_snapshot_and_cache_line_alignment() {
        assert_eq!(std::mem::align_of::<CachePaddedAtomicU64>(), 64);
        assert!(std::mem::size_of::<CachePaddedAtomicU64>() >= 64);

        let mut cache = Cache::new();
        cache.write(
            ResourceName::VehicleResource,
            1,
            make_sample_vehicle(1, "BA-01-PA-1234", "Hari", 1001),
        );
        cache.ensure_reports_fresh();

        let snap = cache.derived_snapshot();
        let res_slice = [ResourceName::VehicleResource, ResourceName::BillResource];
        assert_eq!(
            snap.resources_version_hash(&res_slice),
            cache.resources_version_hash(&res_slice)
        );
        assert_eq!(
            snap.resources_version_hash(&res_slice),
            cache.live_resources_version_hash(&res_slice)
        );

        // BillResource write updates version_epoch atomically inside derived_snapshot
        cache.write(
            ResourceName::BillResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(serde_json::json!({
                    "receiptNumber": "R-10",
                    "fiscalYear": "2083/84",
                    "vehicle": { "id": "1001", "vehicleNumber": "BA-01-PA-1234" },
                    "total": 500
                })),
                external_content: None,
                sangh_branch: None,
            },
        );
        let snap2 = cache.derived_snapshot();
        assert_ne!(
            snap.resources_version_hash(&res_slice),
            snap2.resources_version_hash(&res_slice)
        );
        assert_eq!(
            snap2.resources_version_hash(&res_slice),
            cache.resources_version_hash(&res_slice)
        );
    }

    #[test]
    fn test_billing_rule_index_parity_with_read_all_scoped() {
        let mut cache = Cache::new();
        cache.write(
            ResourceName::BillingRuleResource,
            10,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({ "feeHeadId": "100" })),
                external_content: None,
                sangh_branch: None,
            },
        );
        cache.write(
            ResourceName::BillingRuleResource,
            11,
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "feeHeadId": "101",
                    "sanghBranch": "चितवन"
                })),
                external_content: None,
                sangh_branch: Some("चितवन".to_string()),
            },
        );
        cache.write(
            ResourceName::BillingRuleResource,
            12,
            DatabaseResource {
                id: Some(12),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(serde_json::json!({
                    "feeHeadId": "102",
                    "sanghBranch": "Loadboard Sthaniya"
                })),
                external_content: None,
                sangh_branch: Some("Loadboard Sthaniya".to_string()),
            },
        );
        cache.ensure_reports_fresh();
        let snap = cache.derived_snapshot();

        let scopes = [
            TenantContext::SuperAdmin,
            TenantContext::AllBranches,
            TenantContext::tenant("loadboard"),
            TenantContext::tenant("चितवन"),
            TenantContext::tenant("Loadboard Sthaniya"),
            TenantContext::tenant("loadboard, चितवन"),
            TenantContext::AllBranchesScoped("loadboard".to_string()),
            TenantContext::SuperAdminScoped("चितवन".to_string()),
            TenantContext::tenant("   "),
        ];

        for ctx in scopes {
            let mut expected_ids: Vec<i32> = cache
                .read_all_scoped(ResourceName::BillingRuleResource, &ctx)
                .unwrap_or_default()
                .into_iter()
                .filter_map(|r| r.id)
                .collect();
            expected_ids.sort_unstable();

            let mut actual_ids: Vec<i32> = snap
                .billing_rule_index
                .rules_for_tenant(&ctx)
                .iter()
                .filter_map(|r| r.id)
                .collect();
            actual_ids.sort_unstable();

            assert_eq!(
                actual_ids, expected_ids,
                "BillingRuleIndex parity mismatch for ctx={ctx:?}"
            );
        }
    }

    #[test]
    fn test_history_updates_fall_back_on_branch_change_and_non_ascii() {
        let mut cache = Cache::new();
        let make_hist = |id: i32, num: &str, branch: Option<&str>| DatabaseResource {
            id: Some(id),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(serde_json::json!({
                "currentDbId": 100 + id,
                "currentVehicleId": (1000 + id).to_string(),
                "currentVehicleNumber": num,
                "sanghBranch": branch
            })),
            external_content: None,
            sangh_branch: branch.map(str::to_string),
        };

        cache.write(
            ResourceName::VehicleHistoryResource,
            1,
            make_hist(1, "BA-01-PA-1111", Some("Tenant A")),
        );
        cache.write(
            ResourceName::VehicleHistoryResource,
            2,
            make_hist(2, "BA-02-PA-2222", Some("Tenant B")),
        );
        cache.ensure_reports_fresh();

        let snap1 = cache.derived_snapshot();
        assert!(snap1.history_search_by_tenant.contains_key("tenant-a"));
        assert!(snap1.history_search_by_tenant.contains_key("tenant-b"));

        // Move record 1 from Tenant A -> Tenant B: incremental path must NOT leave stale tenant-a key.
        cache.write(
            ResourceName::VehicleHistoryResource,
            1,
            make_hist(1, "BA-01-PA-1111", Some("Tenant B")),
        );
        assert!(cache.history_needs_full_rebuild);
        cache.ensure_reports_fresh();

        let snap2 = cache.derived_snapshot();
        assert!(!snap2.history_search_by_tenant.contains_key("tenant-a"));
        assert!(snap2.history_search_by_tenant.contains_key("tenant-b"));

        // Move record 2 from Tenant B -> pure non-ASCII sanghBranch: full rebuild leaves Tenant B
        // with only record 1, and if record 1 then moves to None (unscoped), Tenant B is gone completely.
        cache.write(
            ResourceName::VehicleHistoryResource,
            2,
            make_hist(2, "BA-02-PA-2222", Some("चितवन")),
        );
        assert!(cache.history_needs_full_rebuild);
        cache.ensure_reports_fresh();
        let snap3 = cache.derived_snapshot();
        assert!(snap3.history_search_by_tenant.contains_key("tenant-b"));
        assert!(!cache.history_dirty);

        cache.write(
            ResourceName::VehicleHistoryResource,
            1,
            make_hist(1, "BA-01-PA-1111", None),
        );
        assert!(cache.history_needs_full_rebuild);
        cache.ensure_reports_fresh();
        let snap4 = cache.derived_snapshot();
        assert!(!snap4.history_search_by_tenant.contains_key("tenant-b"));
        assert!(!cache.history_dirty);

        // Fresh pure non-ASCII insert triggers full rebuild inside apply_history_updates (ok = false) cleanly.
        cache.write(
            ResourceName::VehicleHistoryResource,
            3,
            make_hist(3, "BA-03-PA-3333", Some("चितवन")),
        );
        cache.ensure_reports_fresh();
        assert!(!cache.history_dirty);
        assert!(!cache.history_needs_full_rebuild);
    }
}
