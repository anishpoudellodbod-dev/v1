use crate::report_index::ReportIndex;
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_core::{extract_sangh_branch_from_resource, TenantContext};
use narayani_date::FiscalYearConfig;
use narayani_settings::{load_settings_from_resources, AppSettings};
use narayani_vehicle_history::VehicleAliasMap;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Default)]
pub struct Cache {
    pub cache: HashMap<ResourceName, HashMap<i32, DatabaseResource>>,
    fully_loaded: HashSet<ResourceName>,
    /// v1.0 role-per-tenant permission policies keyed by `(normalized_tenant_id, role_lower)`,
    /// kept isolated from `self.cache` so legacy `PermissionResource` session cache stays clean.
    pub role_policies: HashMap<(String, String), narayani_auth::RolePermissionResource>,
    /// Derived secondary indexes kept in sync on mutations/startup
    pub fy_config: FiscalYearConfig,
    pub report_index: ReportIndex,
    pub vehicle_aliases: VehicleAliasMap,
    settings_cache: Option<Arc<AppSettings>>,
    dimensions_dirty: bool,
    aliases_dirty: bool,
    version: u64,
    resource_versions: HashMap<ResourceName, u64>,
}

impl Default for &Cache {
    fn default() -> Self {
        unreachable!()
    }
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
        }
        if let Some(res) = resource_name {
            let entry = self.resource_versions.entry(res).or_insert(0);
            *entry = entry.wrapping_add(1);
        }
    }

    #[inline]
    pub fn global_version(&self) -> u64 {
        self.version
    }

    #[inline]
    pub fn resource_version(&self, resource_name: ResourceName) -> u64 {
        self.resource_versions.get(&resource_name).copied().unwrap_or(0)
    }

    pub fn resources_version_fingerprint(&self, resources: &[ResourceName]) -> String {
        resources
            .iter()
            .map(|r| self.resource_version(*r).to_string())
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn upsert_role_policy(&mut self, mut policy: narayani_auth::RolePermissionResource) {
        let tenant_key = narayani_auth::normalize_tenant_id(&policy.inner_content.tenant_id);
        let role_key = policy.inner_content.role.trim().to_ascii_lowercase();
        policy.inner_content.tenant_id = tenant_key.clone();
        if let Some(existing) = self.role_policies.get(&(tenant_key.clone(), role_key.clone())) {
            let same_content = existing.id == policy.id
                && serde_json::to_value(&existing.inner_content).ok()
                    == serde_json::to_value(&policy.inner_content).ok();
            if same_content {
                return;
            }
        }
        self.role_policies.insert((tenant_key, role_key), policy);
        self.bump_version(Some(ResourceName::PermissionResource));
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
            self.bump_version(Some(ResourceName::PermissionResource));
        }
        removed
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
            let scoped: Vec<DatabaseResource> = self
                .cache
                .get(&resource_name)
                .into_iter()
                .flat_map(|m| m.values())
                .filter(|res| ctx.allows_resource(res))
                .cloned()
                .collect();
            let deduped = Self::deduplicate_vehicle_resources(scoped);
            let query_trimmed = search_query.trim();
            let query_lower = query_trimmed.to_lowercase();
            let path: Vec<&str> = field_name.split('.').collect();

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
    fn matches_path(value: &Value, path: &[&str], query_lower: &str) -> bool {
        let Some((&current, rest)) = path.split_first() else {
            return Self::value_contains(value, query_lower);
        };

        match value {
            Value::Object(map) => {
                if let Some(v) = map.get(current) {
                    Self::matches_path(v, rest, query_lower)
                } else {
                    map.values()
                        .any(|v| Self::matches_path(v, path, query_lower))
                }
            }
            Value::Array(arr) => {
                if let Ok(index) = current.parse::<usize>() {
                    arr.get(index)
                        .is_some_and(|v| Self::matches_path(v, rest, query_lower))
                } else {
                    arr.iter()
                        .any(|v| Self::matches_path(v, path, query_lower))
                }
            }
            _ => false,
        }
    }

    fn value_contains(value: &Value, search_lower: &str) -> bool {
        match value {
            Value::String(s) => {
                // Fast-path: zero-allocation check when string is ASCII
                if s.is_ascii() {
                    s.as_bytes()
                        .windows(search_lower.len())
                        .any(|w| w.eq_ignore_ascii_case(search_lower.as_bytes()))
                } else {
                    s.to_lowercase().contains(search_lower)
                }
            }
            Value::Array(arr) => arr.iter().any(|v| Self::value_contains(v, search_lower)),
            Value::Object(map) => map.values().any(|v| Self::value_contains(v, search_lower)),
            // Numbers (including scientific notation like 1e5) and booleans ("true"/"false")
            // are strictly ASCII or already lowercase.
            Value::Number(n) => n
                .to_string()
                .as_bytes()
                .windows(search_lower.len())
                .any(|w| w.eq_ignore_ascii_case(search_lower.as_bytes())),
            Value::Bool(b) => {
                let s = if *b { "true" } else { "false" };
                s.contains(search_lower)
            }
            Value::Null => false,
        }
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

        let is_vehicle_number_search = *resource_name == ResourceName::VehicleResource
            && narayani_vehicle_history::is_vehicle_number_search_field(field_name);
        let effective_query: std::borrow::Cow<'_, str> =
            if is_vehicle_number_search && !search_query.is_ascii() {
                std::borrow::Cow::Owned(narayani_core::normalize_ascii_digits(search_query))
            } else {
                std::borrow::Cow::Borrowed(search_query)
            };

        let query_lower = effective_query.to_lowercase();
        let path: Vec<&'b str> = field_name.split('.').collect();
        let vehicle_expansion = if is_vehicle_number_search {
            let histories = self.cache.get(&ResourceName::VehicleHistoryResource);
            Some(narayani_vehicle_history::VehicleSearchExpansion::from_histories(
                histories
                    .into_iter()
                    .flat_map(|m| m.values())
                    .filter(|h| tenant.is_none_or(|ctx| ctx.allows_resource(h))),
                effective_query.as_ref(),
            ))
        } else {
            None
        };

        Box::new(items.filter(move |resource| {
            resource.inner_content.as_ref().is_some_and(|inner| {
                Self::matches_path(inner, &path, &query_lower)
                    || vehicle_expansion
                        .as_ref()
                        .is_some_and(|exp| exp.matches_vehicle_inner(resource.id, inner))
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
        let users = self.cache.get(&ResourceName::UserResource)?;
        narayani_core::find_user_email_conflict(candidate, exclude_id, users.values())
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
        self.bump_version(Some(resource_name));
        if resource.id.is_none() {
            resource.id = Some(id);
        }
        if resource.sangh_branch.is_none() {
            resource.sangh_branch = extract_sangh_branch_from_resource(&resource);
        }

        match resource_name {
            ResourceName::BillResource => {
                self.report_index.upsert_bill(&resource, &mut self.fy_config);
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::SettingResource => {
                self.settings_cache = None;
                self.dimensions_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::BranchResource
            | ResourceName::UserResource
            | ResourceName::BillingRuleResource
            | ResourceName::VehicleCategoryResource => {
                self.dimensions_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::VehicleHistoryResource => {
                self.aliases_dirty = true;
                self.cache.entry(resource_name).or_default().insert(id, resource);
                return;
            }
            ResourceName::VehicleResource => {
                self.aliases_dirty = true;
            }
            _ => {
                self.cache.entry(resource_name).or_default().insert(id, resource);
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

        let entry = self.cache.entry(resource_name).or_default();

        let matching_keys: Vec<i32> = entry
            .iter()
            .filter_map(|(&existing_key, existing_res)| {
                if existing_key == id {
                    return Some(existing_key);
                }
                if Self::vehicle_branch_dedup_key(existing_res) != incoming_branch_key {
                    return None;
                }
                let inner = existing_res.inner_content.as_ref()?;
                let same_id = incoming_vid
                    .as_ref()
                    .is_some_and(|vid| Self::extract_vehicle_id(inner).as_ref() == Some(vid));
                let same_num = incoming_vnum.as_ref().is_some_and(|vnum| {
                    Self::extract_normalized_vehicle_number(inner).as_ref() == Some(vnum)
                });
                if same_id || same_num {
                    Some(existing_key)
                } else {
                    None
                }
            })
            .collect();

        if matching_keys.is_empty() {
            entry.insert(id, resource);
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

        for key in matching_keys {
            if let Some(existing) = entry.remove(&key) {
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
            entry.insert(winner_key, winner_res);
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

    fn normalize_vehicle_number(raw: &str) -> Option<String> {
        let normalized: String = raw
            .chars()
            .filter(|c| !c.is_whitespace() && !c.is_ascii_punctuation())
            .flat_map(char::to_uppercase)
            .collect();
        if normalized.is_empty() {
            None
        } else {
            Some(normalized)
        }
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
        let mut id_to_idx: HashMap<(String, String), usize> = HashMap::with_capacity(cap);
        let mut number_to_idx: HashMap<(String, String), usize> = HashMap::with_capacity(cap);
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

    pub async fn load_from_db(&mut self, db: &crate::db::Database) {
        let resource_names: Vec<_> = db
            .resource_name
            .iter()
            .copied()
            .filter(|r| *r != ResourceName::UserResource && *r != ResourceName::PermissionResource)
            .collect();

        let total = resource_names.len();
        println!("Loading cache {total}...");

        for (i, resource_name) in resource_names.into_iter().enumerate() {
            match db.read_all_resource(resource_name).await {
                Ok(resources) => {
                    let resources = if resource_name == ResourceName::VehicleResource {
                        Self::deduplicate_vehicle_resources(resources)
                    } else {
                        resources
                    };

                    // Single outer HashMap lookup and pre-allocation per resource type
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
        self.rebuild_derived_indexes();
    }

    pub fn remove(&mut self, resource_name: ResourceName, id: i32) -> Option<DatabaseResource> {
        let removed = self.cache.get_mut(&resource_name).and_then(|m| m.remove(&id));
        if removed.is_some() {
            self.bump_version(Some(resource_name));
            match resource_name {
                ResourceName::BillResource => self.report_index.remove_bill(id),
                ResourceName::SettingResource => {
                    self.settings_cache = None;
                    self.dimensions_dirty = true;
                }
                ResourceName::BranchResource
                | ResourceName::UserResource
                | ResourceName::BillingRuleResource
                | ResourceName::VehicleCategoryResource => self.dimensions_dirty = true,
                ResourceName::VehicleResource | ResourceName::VehicleHistoryResource => {
                    self.aliases_dirty = true;
                }
                _ => {}
            }
        }
        removed
    }

    pub fn rebuild_derived_indexes(&mut self) {
        let settings_iter = self.cache.get(&ResourceName::SettingResource).into_iter().flat_map(|m| m.values());
        let settings_vec: Vec<&DatabaseResource> = settings_iter.collect();
        let mut fy = FiscalYearConfig::from_settings(&settings_vec);
        let rules_vec: Vec<&DatabaseResource> = self
            .cache
            .get(&ResourceName::BillingRuleResource)
            .into_iter()
            .flat_map(|m| m.values())
            .collect();
        fy.apply_billing_rules(&rules_vec);
        self.settings_cache = load_settings_from_resources(settings_vec).map(Arc::new);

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
            self.cache.get(&ResourceName::BranchResource).into_iter().flat_map(|m| m.values()),
            self.cache.get(&ResourceName::UserResource).into_iter().flat_map(|m| m.values()),
            rules_vec,
            self.cache.get(&ResourceName::VehicleCategoryResource).into_iter().flat_map(|m| m.values()),
            &fy,
        );
        self.fy_config = fy;
        self.report_index = idx;
        self.vehicle_aliases = VehicleAliasMap::build(
            self.cache.get(&ResourceName::VehicleResource).into_iter().flat_map(|m| m.values()),
            self.cache.get(&ResourceName::VehicleHistoryResource).into_iter().flat_map(|m| m.values()),
        );
        self.dimensions_dirty = false;
        self.aliases_dirty = false;
        self.bump_version(None);
    }

    #[inline]
    pub fn is_reports_dirty(&self) -> bool {
        self.dimensions_dirty
            || self.aliases_dirty
            || (self.report_index.receipts.is_empty()
                && self
                    .cache
                    .get(&ResourceName::BillResource)
                    .is_some_and(|m| !m.is_empty()))
    }

    pub fn ensure_reports_fresh(&mut self) {
        if self.dimensions_dirty || (self.report_index.receipts.is_empty()
            && self.cache.get(&ResourceName::BillResource).is_some_and(|m| !m.is_empty()))
        {
            self.rebuild_derived_indexes();
        }
        if self.aliases_dirty {
            self.vehicle_aliases = VehicleAliasMap::build(
                self.cache.get(&ResourceName::VehicleResource).into_iter().flat_map(|m| m.values()),
                self.cache.get(&ResourceName::VehicleHistoryResource).into_iter().flat_map(|m| m.values()),
            );
            self.aliases_dirty = false;
        }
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

        // Stored Nepali digits must NOT be normalized/supported when searching with ASCII digits
        let (nepali_stored_hits, nepali_stored_count) = cache.search_innercontent(
            ResourceName::VehicleResource,
            "VehicleNumber",
            "BA-01-PA-9999",
            10,
        );
        assert_eq!(nepali_stored_count, 0);
        assert!(nepali_stored_hits.is_empty());

        // Non-vehicle-number field and non-VehicleResource remain untouched
        let (_, owner_count) = cache.search_innercontent(
            ResourceName::VehicleResource,
            "Owners.Name",
            "७७७",
            10,
        );
        assert_eq!(owner_count, 0);

        let (_, bill_count) = cache.search_innercontent(
            ResourceName::BillResource,
            "VehicleNumber",
            "६२३६",
            10,
        );
        assert_eq!(bill_count, 0);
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
        let make_branch = |id: Option<i32>, inner: serde_json::Value| DatabaseResource {
            id,
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(inner),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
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

        // Distinct code and name succeeds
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
}
