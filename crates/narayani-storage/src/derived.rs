use crate::report_index::{ReportIndex, StringInterner};
use compact_str::CompactString;
use narayani_auth::{
    is_super_admin_role, normalize_tenant_id, resolve_effective_policy,
    synthesize_safe_role_baseline, EffectivePermissionPolicy, RolePermissionResource,
    UserPermissionOverrideResource, PLATFORM_SUPER_ADMIN_ROLE,
};
use narayani_core::{
    ascii_digits_cow, extract_branch_code, extract_branch_name,
    extract_sangh_branch_from_resource, extract_setting_sangh_code, extract_string_or_int,
    extract_user_sthaniya_branches, normalize_ascii_digits, normalize_key, normalize_key_cow,
    normalize_tenant_slug, normalize_vehicle_alnum_upper, normalize_vehicle_number_cow,
    normalize_vehicle_search, primary_sangh_branch, split_sangh_branches, DatabaseResource,
    ResourceName, TenantContext, VehicleCategoryLookup,
};
use narayani_date::{
    format_bs_fiscal_year_full, FiscalYearConfig, DEFAULT_FISCAL_YEAR_START,
};
use narayani_plate::canonical_normalized_key_stack;
use narayani_settings::{
    build_tenant_settings_map, extract_active_fiscal_year_from_resources,
    format_bs_fiscal_year_short, is_structured_setting_object, AppSettings,
};
use narayani_vehicle_history::{
    extract_current_vehicle_number_field, pick_preferred_display_vehicle_number, VehicleAliasMap,
    VehicleHistoryCurrentTagsIndex, VehicleHistoryLatestNumberIndex, VehicleHistorySearchIndex,
    VehicleSearchExpansion,
};
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

pub const TRACKED_RESOURCE_COUNT: usize = 17;

#[inline]
pub const fn resource_name_index(r: ResourceName) -> usize {
    match r {
        ResourceName::VehicleResource => 0,
        ResourceName::UserResource => 1,
        ResourceName::BillResource => 2,
        ResourceName::MemberResource => 3,
        ResourceName::ReportResource => 4,
        ResourceName::SettingResource => 5,
        ResourceName::PermissionResource => 6,
        ResourceName::CacheResource => 7,
        ResourceName::VehicleCategoryResource => 8,
        ResourceName::BillingRuleResource => 9,
        ResourceName::BillingEntityResource => 10,
        ResourceName::BranchResource => 11,
        ResourceName::ActionLogsResource => 12,
        ResourceName::AuditTrailResource => 13,
        ResourceName::VehicleHistoryResource => 14,
        ResourceName::FileResource => 15,
        ResourceName::ArchivedBillResource => 16,
    }
}

/// Unified resource-version epoch bundled inside `DerivedReadIndexes` (`ArcSwap`) so readers
/// observe consistent versions and derived indexes without torn reads.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResourceVersionEpoch {
    pub global_version: u64,
    pub user_version: u64,
    pub member_number_assignments_version: u64,
    pub versions: [u64; TRACKED_RESOURCE_COUNT],
}

impl ResourceVersionEpoch {
    #[inline]
    pub fn version(&self, r: ResourceName) -> u64 {
        self.versions[resource_name_index(r)]
    }

    #[inline]
    pub fn set_version(&mut self, r: ResourceName, ver: u64) {
        self.versions[resource_name_index(r)] = ver;
    }

    #[inline]
    pub fn resources_version_hash(&self, resources: &[ResourceName]) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &r in resources {
            let tag = r as u64;
            h ^= tag;
            h = h.wrapping_mul(0x0100_0000_01b3);
            let ver = self.version(r);
            for b in ver.to_le_bytes() {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
        h
    }

    pub fn resources_version_fingerprint(&self, resources: &[ResourceName]) -> String {
        let mut out = String::with_capacity(resources.len().saturating_mul(4));
        let mut buf = itoa::Buffer::new();
        for (i, &r) in resources.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(buf.format(self.version(r)));
        }
        out
    }
}

#[derive(Debug, Clone, Default)]
pub struct UserDirectory {
    pub users: Vec<Arc<DatabaseResource>>,
    pub raw_vec: Arc<Vec<DatabaseResource>>,
    pub by_id: FxHashMap<i32, Arc<DatabaseResource>>,
    pub by_email_lower: FxHashMap<String, Arc<DatabaseResource>>,
    pub by_username_lower: FxHashMap<String, Arc<DatabaseResource>>,
    pub by_tenant_slug: FxHashMap<String, Vec<Arc<DatabaseResource>>>,
    pub user_version: u64,
}

impl UserDirectory {
    pub fn from_resources(users: Vec<DatabaseResource>, user_version: u64) -> Self {
        let mut sorted = users;
        sorted.sort_by_key(|u| u.id.unwrap_or(i32::MAX));
        let raw_vec = Arc::new(sorted.clone());
        let mut dir = Self {
            users: Vec::with_capacity(sorted.len()),
            raw_vec,
            by_id: FxHashMap::with_capacity_and_hasher(sorted.len(), Default::default()),
            by_email_lower: FxHashMap::with_capacity_and_hasher(sorted.len(), Default::default()),
            by_username_lower: FxHashMap::with_capacity_and_hasher(sorted.len(), Default::default()),
            by_tenant_slug: FxHashMap::default(),
            user_version,
        };
        for u in sorted {
            let arc = Arc::new(u);
            if let Some(id) = arc.id {
                dir.by_id.insert(id, Arc::clone(&arc));
            }
            if let Some(inner) = arc.inner_content.as_ref() {
                if let Some(email) = inner
                    .get("email")
                    .or_else(|| inner.get("Email"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    dir.by_email_lower
                        .insert(email.to_ascii_lowercase(), Arc::clone(&arc));
                }
                if let Some(uname) = inner
                    .get("username")
                    .or_else(|| inner.get("Username"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    dir.by_username_lower
                        .insert(uname.to_ascii_lowercase(), Arc::clone(&arc));
                }
            }
            let (branches, _) = extract_user_sthaniya_branches(&arc);
            let mut seen_slugs: FxHashSet<String> = FxHashSet::default();
            for b in branches {
                let slug = normalize_tenant_slug(&b);
                if !slug.is_empty() && seen_slugs.insert(slug.clone()) {
                    dir.by_tenant_slug
                        .entry(slug)
                        .or_default()
                        .push(Arc::clone(&arc));
                }
            }
            if let Some(raw_branch) = extract_sangh_branch_from_resource(&arc) {
                for tok in split_sangh_branches(&raw_branch) {
                    let slug = normalize_tenant_slug(&tok);
                    if !slug.is_empty() && seen_slugs.insert(slug.clone()) {
                        dir.by_tenant_slug
                            .entry(slug)
                            .or_default()
                            .push(Arc::clone(&arc));
                    }
                }
            }
            dir.users.push(arc);
        }
        dir
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    pub fn find_user(&self, user_id: Option<i32>, sub: &str) -> Option<&Arc<DatabaseResource>> {
        if let Some(uid) = user_id {
            if let Some(u) = self.by_id.get(&uid) {
                return Some(u);
            }
        }
        let sub_trimmed = sub.trim();
        if sub_trimmed.is_empty() {
            return None;
        }
        if sub_trimmed.bytes().all(|b| !b.is_ascii_uppercase()) {
            return self
                .by_email_lower
                .get(sub_trimmed)
                .or_else(|| self.by_username_lower.get(sub_trimmed));
        }
        let sub_lower = sub_trimmed.to_ascii_lowercase();
        self.by_email_lower
            .get(&sub_lower)
            .or_else(|| self.by_username_lower.get(&sub_lower))
    }

    pub fn all_users_arc(&self) -> Arc<Vec<DatabaseResource>> {
        Arc::clone(&self.raw_vec)
    }

    pub fn all_users_cloned(&self) -> Vec<DatabaseResource> {
        (*self.raw_vec).clone()
    }

    pub fn users_for_tenant(&self, ctx: &TenantContext) -> Vec<DatabaseResource> {
        if ctx.is_unrestricted_all_branches() {
            return self.all_users_cloned();
        }
        self.users
            .iter()
            .filter(|u| ctx.allows_resource(u))
            .map(|u| (**u).clone())
            .collect()
    }
}

#[derive(Debug, Clone, Default)]
pub struct KnownBranchEntry {
    pub slug: String,
    pub display_name: String,
    pub code: String,
}

#[derive(Debug, Clone, Default)]
pub struct KnownBranchesSet {
    pub tenant_display_by_slug: FxHashMap<String, String>,
    pub branches_by_slug: FxHashMap<String, Vec<KnownBranchEntry>>,
    pub ordered_tenants: Vec<String>,
}

impl KnownBranchesSet {
    pub fn build<'a, IB, IS, IU>(branches: IB, settings: IS, users: IU) -> Self
    where
        IB: IntoIterator<Item = &'a DatabaseResource>,
        IS: IntoIterator<Item = &'a DatabaseResource>,
        IU: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut set = Self::default();
        let mut register_tenant = |raw: &str| {
            for tok in split_sangh_branches(raw) {
                if narayani_core::is_all_branches_token(&tok) {
                    continue;
                }
                let slug = normalize_tenant_slug(&tok);
                if slug.is_empty() {
                    continue;
                }
                if !set.tenant_display_by_slug.contains_key(&slug) {
                    set.tenant_display_by_slug.insert(slug.clone(), tok);
                    set.ordered_tenants.push(slug);
                }
            }
        };

        for s in settings {
            if let Some(b) = extract_sangh_branch_from_resource(s) {
                register_tenant(&b);
            }
        }
        for u in users {
            let (bs, _) = extract_user_sthaniya_branches(u);
            for b in bs {
                register_tenant(&b);
            }
            if let Some(b) = extract_sangh_branch_from_resource(u) {
                register_tenant(&b);
            }
        }
        for b in branches {
            if let Some(sb) = extract_sangh_branch_from_resource(b) {
                register_tenant(&sb);
                if let Some(inner) = b.inner_content.as_ref() {
                    let bname = extract_branch_name(inner).unwrap_or_default();
                    let bcode = extract_branch_code(inner).unwrap_or_default();
                    if !bname.is_empty() {
                        for tok in split_sangh_branches(&sb) {
                            let tslug = normalize_tenant_slug(&tok);
                            let bslug = normalize_tenant_slug(&bname);
                            if tslug.is_empty() || bslug.is_empty() {
                                continue;
                            }
                            let list = set.branches_by_slug.entry(tslug).or_default();
                            if !list.iter().any(|e| e.slug == bslug) {
                                list.push(KnownBranchEntry {
                                    slug: bslug,
                                    display_name: bname.clone(),
                                    code: bcode.clone(),
                                });
                            }
                        }
                    }
                }
            }
        }
        set
    }
}

#[derive(Debug, Clone, Default)]
pub struct TenantCodeRegistry {
    pub sangh_code_by_tenant: FxHashMap<String, String>,
    pub default_sangh_code: Option<String>,
    pub branch_code_by_tenant_and_branch: FxHashMap<(String, String), String>,
}

impl TenantCodeRegistry {
    pub fn build<'a, IS, IB>(settings: IS, branches: IB) -> Self
    where
        IS: IntoIterator<Item = &'a DatabaseResource>,
        IB: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut reg = Self::default();
        let mut settings_sorted: Vec<&DatabaseResource> = settings.into_iter().collect();
        settings_sorted.sort_by_key(|r| r.id.unwrap_or(0));
        for s in settings_sorted {
            let Some(inner) = s.inner_content.as_ref() else {
                continue;
            };
            let Some(code) = extract_setting_sangh_code(inner) else {
                continue;
            };
            reg.default_sangh_code = Some(code.clone());
            if let Some(sb) = extract_sangh_branch_from_resource(s) {
                for tok in split_sangh_branches(&sb) {
                    let slug = normalize_tenant_slug(&tok);
                    if !slug.is_empty() {
                        reg.sangh_code_by_tenant.insert(slug, code.clone());
                    }
                }
            }
        }
        for b in branches {
            let Some(inner) = b.inner_content.as_ref() else {
                continue;
            };
            let Some(code) = extract_branch_code(inner) else {
                continue;
            };
            let bname = extract_branch_name(inner).unwrap_or_default();
            let bslug = normalize_tenant_slug(&bname);
            if let Some(sb) = extract_sangh_branch_from_resource(b) {
                for tok in split_sangh_branches(&sb) {
                    let tslug = normalize_tenant_slug(&tok);
                    if !tslug.is_empty() && !bslug.is_empty() {
                        reg.branch_code_by_tenant_and_branch
                            .insert((tslug, bslug.clone()), code.clone());
                    }
                }
            }
        }
        reg
    }
}

#[derive(Debug, Clone, Default)]
pub struct ValidBillCachePlateIndex {
    pub by_tenant: FxHashMap<String, FxHashMap<String, Vec<i32>>>,
    pub global: FxHashMap<String, Vec<i32>>,
}

impl ValidBillCachePlateIndex {
    pub fn from_report_index(index: &ReportIndex) -> Self {
        let mut out = Self::default();
        for (&bill_id, proj) in &index.receipts {
            if proj.flags.is_cancelled()
                || matches!(
                    proj.status.as_str(),
                    "DELETED" | "AMENDED" | "ROLLED_BACK" | "CANCELLED" | "CANCELED" | "VOID"
                )
            {
                continue;
            }
            let mut keys: [Option<String>; 2] = [None, None];
            let mut key_cnt = 0usize;
            if !proj.vehicle_number_norm.is_empty() {
                keys[key_cnt] = Some(proj.vehicle_number_norm.clone());
                key_cnt += 1;
            }
            if !proj.vehicle_id.is_empty() {
                keys[key_cnt] = Some(proj.vehicle_id.to_ascii_lowercase());
                key_cnt += 1;
            }
            if key_cnt == 0 {
                continue;
            }
            for k in keys[..key_cnt].iter().flatten() {
                out.global.entry(k.clone()).or_default().push(bill_id);
            }
            if !proj.sangh_branch.trim().is_empty() {
                for tok in split_sangh_branches(&proj.sangh_branch) {
                    let slug = normalize_tenant_slug(&tok);
                    if slug.is_empty() {
                        continue;
                    }
                    let tmap = out.by_tenant.entry(slug).or_default();
                    for k in keys[..key_cnt].iter().flatten() {
                        tmap.entry(k.clone()).or_default().push(bill_id);
                    }
                }
            }
        }
        out
    }
}

/// Lock-free pre-indexed permission snapshot stored inside `DerivedReadIndexes` (`ArcSwap`).
/// Eliminates `cache.read().await` and per-request `BTreeMap`/`Vec` cloning in `permissions.rs`.
#[derive(Debug, Clone, Default)]
pub struct EffectivePermissionIndex {
    pub permissions_hydrated: bool,
    pub permission_version: u64,
    pub role_policies: FxHashMap<Arc<str>, FxHashMap<Arc<str>, Arc<RolePermissionResource>>>,
    pub user_overrides: FxHashMap<Arc<str>, FxHashMap<i32, Arc<UserPermissionOverrideResource>>>,
    pub tenants_with_v1: FxHashSet<Arc<str>>,
    pub precomputed_role_effective:
        FxHashMap<Arc<str>, FxHashMap<Arc<str>, Arc<EffectivePermissionPolicy>>>,
    pub precomputed_user_effective:
        FxHashMap<Arc<str>, FxHashMap<i32, Arc<EffectivePermissionPolicy>>>,
}

#[inline]
fn is_already_normalized_tenant_slug(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
        return false;
    }
    let mut prev_dash = false;
    for &b in bytes {
        if b == b'-' {
            if prev_dash {
                return false;
            }
            prev_dash = true;
        } else if b.is_ascii_lowercase() || b.is_ascii_digit() {
            prev_dash = false;
        } else {
            return false;
        }
    }
    true
}

#[inline]
fn normalize_tenant_cow(raw: &str) -> Cow<'_, str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Cow::Borrowed("default");
    }
    if is_already_normalized_tenant_slug(trimmed) {
        Cow::Borrowed(trimmed)
    } else {
        Cow::Owned(normalize_tenant_id(trimmed))
    }
}

#[inline]
fn extract_user_branch_id_from_inner(inner: &Value) -> Option<String> {
    for key in ["branchId", "branch_id"] {
        if let Some(id) = extract_string_or_int(inner.get(key)) {
            if !id.is_empty() {
                return Some(id);
            }
        }
    }
    if let Some(branch_val) = inner.get("branch") {
        if let Some(id) = extract_string_or_int(branch_val.get("id").or(Some(branch_val))) {
            if !id.is_empty() {
                return Some(id);
            }
        }
    }
    None
}

impl EffectivePermissionIndex {
    pub fn build(
        permissions_hydrated: bool,
        permission_version: u64,
        role_policies: &FxHashMap<(String, String), RolePermissionResource>,
        user_overrides: &FxHashMap<(String, i32), UserPermissionOverrideResource>,
        user_directory: &UserDirectory,
    ) -> Self {
        let mut interner = StringInterner::default();
        let mut out = Self {
            permissions_hydrated,
            permission_version,
            role_policies: FxHashMap::with_capacity_and_hasher(role_policies.len(), Default::default()),
            user_overrides: FxHashMap::with_capacity_and_hasher(user_overrides.len(), Default::default()),
            tenants_with_v1: FxHashSet::default(),
            precomputed_role_effective: FxHashMap::default(),
            precomputed_user_effective: FxHashMap::default(),
        };

        for ((tenant, role), pol) in role_policies {
            let t_arc = interner.intern(tenant);
            let r_arc = interner.intern(role);
            out.tenants_with_v1.insert(Arc::clone(&t_arc));
            out.role_policies
                .entry(t_arc)
                .or_default()
                .insert(r_arc, Arc::new(pol.clone()));
        }

        for ((tenant, uid), ov) in user_overrides {
            let t_arc = interner.intern(tenant);
            out.tenants_with_v1.insert(Arc::clone(&t_arc));
            out.user_overrides
                .entry(t_arc)
                .or_default()
                .insert(*uid, Arc::new(ov.clone()));
        }

        for (t_arc, roles_map) in &out.role_policies {
            let eff_roles = out
                .precomputed_role_effective
                .entry(Arc::clone(t_arc))
                .or_default();
            for (r_arc, pol_arc) in roles_map {
                let eff = resolve_effective_policy(
                    t_arc.as_ref(),
                    None,
                    &pol_arc.inner_content.role,
                    None,
                    Some(&pol_arc.inner_content),
                    None,
                );
                eff_roles.insert(Arc::clone(r_arc), Arc::new(eff));
            }
        }

        for u in &user_directory.users {
            let Some(uid) = u.id else {
                continue;
            };
            let Some(inner) = u.inner_content.as_ref() else {
                continue;
            };
            let role_raw = inner
                .get("role")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("User");
            if is_super_admin_role(role_raw) {
                continue;
            }
            let role_lower = role_raw.to_ascii_lowercase();
            let assigned_branch = extract_user_branch_id_from_inner(inner);

            for t_arc in &out.tenants_with_v1 {
                let role_pol = out
                    .role_policies
                    .get(t_arc.as_ref())
                    .and_then(|m| m.get(role_lower.as_str()));
                let user_ov = out
                    .user_overrides
                    .get(t_arc.as_ref())
                    .and_then(|m| m.get(&uid));
                if role_pol.is_none()
                    && user_ov.is_none()
                    && synthesize_safe_role_baseline(t_arc.as_ref(), role_raw).is_none()
                {
                    continue;
                }
                let eff = resolve_effective_policy(
                    t_arc.as_ref(),
                    Some(uid),
                    role_raw,
                    assigned_branch.as_deref(),
                    role_pol.map(|p| &p.inner_content),
                    user_ov.map(|o| &o.inner_content),
                );
                out.precomputed_user_effective
                    .entry(Arc::clone(t_arc))
                    .or_default()
                    .insert(uid, Arc::new(eff));
            }
        }

        out
    }

    #[inline]
    pub fn has_v1_for_tenant(&self, tenant_id: &str) -> bool {
        let t_cow = normalize_tenant_cow(tenant_id);
        self.tenants_with_v1.contains(t_cow.as_ref())
    }

    #[inline]
    pub fn get_role_policy(&self, tenant_id: &str, role: &str) -> Option<&Arc<RolePermissionResource>> {
        let t_cow = normalize_tenant_cow(tenant_id);
        let r_trim = role.trim();
        let tmap = self.role_policies.get(t_cow.as_ref())?;
        if r_trim.bytes().all(|b| !b.is_ascii_uppercase()) {
            tmap.get(r_trim)
        } else {
            let r_lower = r_trim.to_ascii_lowercase();
            tmap.get(r_lower.as_str())
        }
    }

    #[inline]
    pub fn get_user_override(
        &self,
        tenant_id: &str,
        user_id: i32,
    ) -> Option<&Arc<UserPermissionOverrideResource>> {
        let t_cow = normalize_tenant_cow(tenant_id);
        self.user_overrides.get(t_cow.as_ref())?.get(&user_id)
    }

    pub fn resolve_effective_policy(
        &self,
        tenant_id: &str,
        user_id: Option<i32>,
        role: &str,
        assigned_branch_id: Option<&str>,
    ) -> Option<Arc<EffectivePermissionPolicy>> {
        let t_cow = normalize_tenant_cow(tenant_id);
        let clean_role = role.trim();
        if is_super_admin_role(clean_role) {
            return Some(Arc::new(resolve_effective_policy(
                t_cow.as_ref(),
                user_id,
                PLATFORM_SUPER_ADMIN_ROLE,
                assigned_branch_id,
                None,
                None,
            )));
        }

        if let Some(uid) = user_id {
            if let Some(pre) = self
                .precomputed_user_effective
                .get(t_cow.as_ref())
                .and_then(|m| m.get(&uid))
            {
                let branch_matches = pre.assigned_branch_id.as_deref()
                    == assigned_branch_id.map(str::trim).filter(|s| !s.is_empty());
                if branch_matches && pre.role.eq_ignore_ascii_case(clean_role) {
                    return Some(Arc::clone(pre));
                }
            }
        }

        if !self.tenants_with_v1.contains(t_cow.as_ref()) {
            return None;
        }

        let r_lower_cow: Cow<'_, str> = if clean_role.bytes().all(|b| !b.is_ascii_uppercase()) {
            Cow::Borrowed(clean_role)
        } else {
            Cow::Owned(clean_role.to_ascii_lowercase())
        };

        let role_pol = self
            .role_policies
            .get(t_cow.as_ref())
            .and_then(|m| m.get(r_lower_cow.as_ref()));
        let user_ov = user_id.and_then(|uid| {
            self.user_overrides
                .get(t_cow.as_ref())
                .and_then(|m| m.get(&uid))
        });

        if user_ov.is_none()
            && user_id.is_none()
            && assigned_branch_id.map(str::trim).is_none_or(str::is_empty)
        {
            if let Some(pre) = self
                .precomputed_role_effective
                .get(t_cow.as_ref())
                .and_then(|m| m.get(r_lower_cow.as_ref()))
            {
                return Some(Arc::clone(pre));
            }
        }

        if role_pol.is_none()
            && user_ov.is_none()
            && synthesize_safe_role_baseline(t_cow.as_ref(), clean_role).is_none()
        {
            return None;
        }

        Some(Arc::new(resolve_effective_policy(
            t_cow.as_ref(),
            user_id,
            clean_role,
            assigned_branch_id,
            role_pol.map(|p| &p.inner_content),
            user_ov.map(|o| &o.inner_content),
        )))
    }
}

/// Pre-indexed `BillingRuleResource` lookup by tenant slug (and optional branch) stored inside
/// `DerivedReadIndexes` to avoid linear scans in `create_bill` and `settings.rs`.
#[derive(Debug, Clone, Default)]
pub struct BillingRuleIndex {
    pub all_rules: Vec<Arc<DatabaseResource>>,
    pub unscoped_rules: Vec<Arc<DatabaseResource>>,
    pub by_tenant_slug: FxHashMap<Arc<str>, Vec<Arc<DatabaseResource>>>,
    pub by_tenant_and_branch: FxHashMap<(Arc<str>, Arc<str>), Vec<Arc<DatabaseResource>>>,
    pub by_id: FxHashMap<i32, Arc<DatabaseResource>>,
}

fn billing_rule_tenant_key(tok: &str) -> Option<String> {
    let trimmed = tok.trim();
    if trimmed.is_empty() {
        return None;
    }
    let slug = normalize_tenant_slug(trimmed);
    if !slug.is_empty() {
        Some(slug)
    } else {
        Some(trimmed.to_ascii_lowercase())
    }
}

impl BillingRuleIndex {
    pub fn build<'a, I>(rules: I) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut sorted: Vec<&DatabaseResource> = rules.into_iter().collect();
        sorted.sort_by_key(|r| r.id.unwrap_or(0));

        let mut interner = StringInterner::default();
        let mut out = Self {
            all_rules: Vec::with_capacity(sorted.len()),
            unscoped_rules: Vec::new(),
            by_tenant_slug: FxHashMap::default(),
            by_tenant_and_branch: FxHashMap::default(),
            by_id: FxHashMap::with_capacity_and_hasher(sorted.len(), Default::default()),
        };

        let mut tenant_only: FxHashMap<Arc<str>, Vec<Arc<DatabaseResource>>> = FxHashMap::default();
        for res in sorted {
            let arc = Arc::new((*res).clone());
            if let Some(id) = arc.id {
                out.by_id.insert(id, Arc::clone(&arc));
            }
            out.all_rules.push(Arc::clone(&arc));

            if let Some(sb) = extract_sangh_branch_from_resource(res) {
                let mut seen_t: FxHashSet<String> = FxHashSet::default();
                for tok in split_sangh_branches(&sb) {
                    if let Some(key) = billing_rule_tenant_key(&tok) {
                        if seen_t.insert(key.clone()) {
                            let t_arc = interner.intern(&key);
                            tenant_only
                                .entry(Arc::clone(&t_arc))
                                .or_default()
                                .push(Arc::clone(&arc));
                            if let Some(bname) = res.inner_content.as_ref().and_then(|inner| {
                                inner
                                    .get("branchName")
                                    .or_else(|| inner.get("branch").and_then(|b| b.get("name")))
                                    .and_then(Value::as_str)
                                    .or_else(|| {
                                        inner
                                            .get("branchId")
                                            .or_else(|| {
                                                inner.get("branch").and_then(|b| b.get("id"))
                                            })
                                            .and_then(Value::as_str)
                                    })
                            }) {
                                let b_norm = normalize_key_cow(bname);
                                if !b_norm.is_empty() {
                                    let b_arc = interner.intern(b_norm.as_ref());
                                    out.by_tenant_and_branch
                                        .entry((Arc::clone(&t_arc), b_arc))
                                        .or_default()
                                        .push(Arc::clone(&arc));
                                }
                            }
                        }
                    }
                }
            } else {
                out.unscoped_rules.push(arc);
            }
        }

        for (t_arc, mut list) in tenant_only {
            list.sort_by_key(|r| r.id.unwrap_or(0));
            list.dedup_by(|a, b| a.id.is_some() && a.id == b.id);
            out.by_tenant_slug.insert(t_arc, list);
        }

        out
    }

    pub fn rules_for_tenant_slug(&self, tenant_slug: &str) -> &[Arc<DatabaseResource>] {
        let trimmed = tenant_slug.trim();
        if trimmed.is_empty() {
            return &[];
        }
        let key_cow: Cow<'_, str> = if is_already_normalized_tenant_slug(trimmed) {
            Cow::Borrowed(trimmed)
        } else {
            let slug = normalize_tenant_slug(trimmed);
            if !slug.is_empty() {
                Cow::Owned(slug)
            } else {
                Cow::Owned(trimmed.to_ascii_lowercase())
            }
        };
        self.by_tenant_slug
            .get(key_cow.as_ref())
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn rules_for_tenant(&self, ctx: &TenantContext) -> Cow<'_, [Arc<DatabaseResource>]> {
        if ctx.is_unrestricted_all_branches() {
            return Cow::Borrowed(&self.all_rules);
        }
        let Some(sb) = ctx.sangh_branch() else {
            return Cow::Borrowed(&[]);
        };
        let tokens = split_sangh_branches(sb);
        if tokens.is_empty() {
            return Cow::Borrowed(&[]);
        }
        if tokens.len() == 1 {
            return Cow::Borrowed(self.rules_for_tenant_slug(&tokens[0]));
        }
        let mut combined: Vec<Arc<DatabaseResource>> = Vec::new();
        let mut seen_ids: FxHashSet<i32> = FxHashSet::default();
        for tok in tokens {
            for r in self.rules_for_tenant_slug(&tok) {
                if let Some(id) = r.id {
                    if !seen_ids.insert(id) {
                        continue;
                    }
                }
                combined.push(Arc::clone(r));
            }
        }
        combined.sort_by_key(|r| r.id.unwrap_or(0));
        Cow::Owned(combined)
    }
}

/// Compact bitfield packing all 11 boolean flags of a projected vehicle into 2 bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(transparent)]
pub struct VehicleFlags(pub u16);

impl VehicleFlags {
    pub const DUMMY_PHONE_USED: u16 = 1 << 0;
    pub const DISPLACED: u16 = 1 << 1;
    pub const BLACKLISTED: u16 = 1 << 2;
    pub const VALID_PLATE: u16 = 1 << 3;
    pub const TQMS_REGISTRATION: u16 = 1 << 4;
    pub const REAL_TQMS_VID: u16 = 1 << 5;
    pub const PLACEHOLDER_OTHER: u16 = 1 << 6;
    pub const OWNERS_ALL_PLACEHOLDER: u16 = 1 << 7;
    pub const BRANCH_IS_PLACEHOLDER: u16 = 1 << 8;
    pub const MERGED: u16 = 1 << 9;
    pub const RAW_IS_BLACKLISTED_TRUE: u16 = 1 << 10;

    #[inline]
    pub const fn has(self, mask: u16) -> bool {
        (self.0 & mask) != 0
    }

    #[inline]
    pub fn set(&mut self, mask: u16, val: bool) {
        if val {
            self.0 |= mask;
        } else {
            self.0 &= !mask;
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct CompactProjectedOwner {
    pub sangh_branch: Arc<str>,
    pub owner_type: Arc<str>,
    pub name: CompactString,
    pub name_norm: CompactString,
    pub phone: CompactString,
    pub owner_id: Option<CompactString>,
    pub owner_key: CompactString,
    pub is_dummy_phone: bool,
}

#[derive(Debug, Clone, Default)]
pub struct CompactProjectedVehicle {
    pub sangh_branch: Arc<str>,
    pub row_tenant_slug: Arc<str>,
    pub branch: Arc<str>,
    pub branch_lower: Arc<str>,
    pub vehicle_type: Arc<str>,
    pub vehicle_type_norm: Arc<str>,
    pub tqms_vehicle_type_lower: Arc<str>,
    pub status: Arc<str>,
    pub status_lower: Arc<str>,
    pub vehicle_id: CompactString,
    pub vehicle_id_lower: CompactString,
    pub vehicle_number: CompactString,
    pub vehicle_number_norm: CompactString,
    pub canonical_plate: CompactString,
    pub member_number: CompactString,
    pub db_id: i32,
    pub flags: VehicleFlags,
}

impl CompactProjectedVehicle {
    pub fn from_projected(pv: &ProjectedVehicle, interner: &mut StringInterner) -> Self {
        Self {
            sangh_branch: interner.intern(&pv.sangh_branch),
            row_tenant_slug: interner.intern(&pv.row_tenant_slug),
            branch: interner.intern(&pv.branch),
            branch_lower: interner.intern(&pv.branch_lower),
            vehicle_type: interner.intern(&pv.vehicle_type),
            vehicle_type_norm: interner.intern(&pv.vehicle_type_norm),
            tqms_vehicle_type_lower: interner.intern(&pv.tqms_vehicle_type_lower),
            status: interner.intern(&pv.status),
            status_lower: interner.intern(&pv.status_lower),
            vehicle_id: CompactString::from(&pv.vehicle_id),
            vehicle_id_lower: CompactString::from(&pv.vehicle_id_lower),
            vehicle_number: CompactString::from(&pv.vehicle_number),
            vehicle_number_norm: CompactString::from(&pv.vehicle_number_norm),
            canonical_plate: CompactString::from(&pv.canonical_plate),
            member_number: CompactString::from(&pv.member_number),
            db_id: pv.db_id,
            flags: pv.flags,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProjectedOwner {
    // 8-byte aligned Strings first (alignment descending)
    pub name: String,
    pub name_lower: String,
    pub name_norm: String,
    pub owner_type: String,
    pub phone: String,
    pub phone_lower: String,
    pub owner_id: Option<String>,
    pub identity_number: String,
    pub identity_lower: String,
    pub address: String,
    pub address_norm: String,
    pub owner_key: String,
    pub sangh_branch: String,
    // 1-byte aligned bool last
    pub is_dummy_phone: bool,
}

#[inline]
fn fmt_i64_stack<'a>(n: i64, buf: &'a mut [u8; 24]) -> &'a [u8] {
    if n == 0 {
        buf[23] = b'0';
        return &buf[23..];
    }
    let neg = n < 0;
    let mut mag: u64 = n.unsigned_abs();
    let mut pos = 24;
    while mag > 0 {
        pos -= 1;
        buf[pos] = b'0' + (mag % 10) as u8;
        mag /= 10;
    }
    if neg {
        pos -= 1;
        buf[pos] = b'-';
    }
    &buf[pos..]
}

#[inline]
fn fmt_u64_stack<'a>(mut n: u64, buf: &'a mut [u8; 24]) -> &'a [u8] {
    if n == 0 {
        buf[23] = b'0';
        return &buf[23..];
    }
    let mut pos = 24;
    while n > 0 {
        pos -= 1;
        buf[pos] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    &buf[pos..]
}

#[inline]
pub fn str_contains_case_insensitive(haystack: &str, search_lower: &str) -> bool {
    if search_lower.is_empty() {
        return true;
    }
    if haystack.is_ascii() {
        haystack
            .as_bytes()
            .windows(search_lower.len())
            .any(|w| w.eq_ignore_ascii_case(search_lower.as_bytes()))
    } else {
        haystack.to_lowercase().contains(search_lower)
    }
}

#[inline]
pub fn json_value_contains(value: &Value, search_lower: &str) -> bool {
    if search_lower.is_empty() {
        return true;
    }
    match value {
        Value::String(s) => str_contains_case_insensitive(s, search_lower),
        Value::Array(arr) => arr.iter().any(|v| json_value_contains(v, search_lower)),
        Value::Object(map) => map.values().any(|v| json_value_contains(v, search_lower)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                let mut buf = [0u8; 24];
                let bytes = fmt_i64_stack(i, &mut buf);
                bytes
                    .windows(search_lower.len())
                    .any(|w| w.eq_ignore_ascii_case(search_lower.as_bytes()))
            } else if let Some(u) = n.as_u64() {
                let mut buf = [0u8; 24];
                let bytes = fmt_u64_stack(u, &mut buf);
                bytes
                    .windows(search_lower.len())
                    .any(|w| w.eq_ignore_ascii_case(search_lower.as_bytes()))
            } else {
                n.to_string()
                    .as_bytes()
                    .windows(search_lower.len())
                    .any(|w| w.eq_ignore_ascii_case(search_lower.as_bytes()))
            }
        }
        Value::Bool(b) => {
            let s = if *b { "true" } else { "false" };
            s.contains(search_lower)
        }
        Value::Null => false,
    }
}

/// Recursively traverses the JSON tree and checks `path` against `query_lower` in one pass.
pub fn json_matches_path(value: &Value, path: &[&str], query_lower: &str) -> bool {
    let Some((&current, rest)) = path.split_first() else {
        return json_value_contains(value, query_lower);
    };

    match value {
        Value::Object(map) => {
            if let Some(v) = map.get(current) {
                json_matches_path(v, rest, query_lower)
            } else {
                map.values()
                    .any(|v| json_matches_path(v, path, query_lower))
            }
        }
        Value::Array(arr) => {
            if let Ok(index) = current.parse::<usize>() {
                arr.get(index)
                    .is_some_and(|v| json_matches_path(v, rest, query_lower))
            } else {
                arr.iter()
                    .any(|v| json_matches_path(v, path, query_lower))
            }
        }
        _ => false,
    }
}

/// Returns `true` only for exact placeholder / non-registered labels (trimmed,
/// case-insensitive equality — NEVER substring matching, so real owner names like
/// `"Luitel Brothers Dhuwani"` or `"Mothers Transport"` remain valid).
pub fn is_placeholder_other_owner(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return true;
    }
    if matches!(trimmed, "अन्य" | "गैर दर्ता" | "दर्ता नभएको") {
        return true;
    }
    matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "other"
            | "others"
            | "non-registered"
            | "non registered"
            | "unregistered"
            | "unknown"
            | "n/a"
            | "na"
            | "none"
    )
}

#[derive(Debug, Clone, Default)]
pub struct ProjectedVehicle {
    // 8-byte aligned collections & boxed/Option<Value> fields first (alignment descending)
    pub extra_vehicle_ids: Vec<String>,
    pub extra_plates_norm: Vec<String>,
    pub raw_plates_alnum: Vec<String>,
    pub all_sangh_branches: Vec<String>,
    pub owners: Vec<ProjectedOwner>,
    pub vehicle_type_id: Option<Box<Value>>,
    // 8-byte aligned Strings & Option<String>
    pub vehicle_id: String,
    pub vehicle_id_lower: String,
    pub vehicle_number: String,
    pub vehicle_number_lower: String,
    pub vehicle_number_norm: String,
    pub current_vehicle_number: Option<String>,
    pub canonical_plate: String,
    pub search_plate: String,
    pub vehicle_type: String,
    pub vehicle_type_norm: String,
    pub tqms_vehicle_type_lower: String,
    pub sangh_branch: String,
    pub sangh_branch_opt: Option<String>,
    pub row_tenant_slug: String,
    pub branch: String,
    pub branch_lower: String,
    pub status: String,
    pub status_lower: String,
    pub reg_date: String,
    pub owner_name: String,
    pub owner_name_norm: String,
    pub operator_name: String,
    pub operator_name_norm: String,
    pub phone: String,
    pub phone_lower: String,
    pub email: String,
    pub address: String,
    pub address_norm: String,
    pub member_number: String,
    pub member_number_lower: String,
    pub vehicle_uid: Option<String>,
    pub raw_vehicle_id_exact: Option<String>,
    pub raw_vehicle_number_exact: Option<String>,
    pub top_sangh_branch: Option<String>,
    // 4-byte aligned integer
    pub db_id: i32,
    // 2-byte aligned packed bitfield
    pub flags: VehicleFlags,
    // 1-byte aligned bool flags (kept public for caller compatibility)
    pub is_dummy_phone_used: bool,
    pub is_displaced: bool,
    pub is_blacklisted: bool,
    pub has_valid_plate: bool,
    pub has_tqms_registration: bool,
    pub has_real_tqms_vid: bool,
    pub is_placeholder_other: bool,
    pub owners_all_placeholder: bool,
    pub branch_is_placeholder: bool,
    pub is_merged: bool,
    pub raw_is_blacklisted_true: bool,
}

fn pv_extract_valid_vehicle_type_id(val: &Value) -> Option<Box<Value>> {
    for key in ["VehicleTypeId", "vehicleTypeId", "tqmsVehicleTypeId"] {
        if let Some(v) = val.get(key) {
            match v {
                Value::Number(n) => {
                    if n.as_i64().is_some_and(|i| i > 0) || n.as_u64().is_some_and(|u| u > 0) {
                        return Some(Box::new(Value::Number(n.clone())));
                    }
                }
                Value::String(s) => {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() && trimmed != "0" {
                        if let Ok(parsed) = trimmed.parse::<i64>() {
                            return Some(Box::new(Value::Number(parsed.into())));
                        }
                        return Some(Box::new(Value::String(trimmed.to_string())));
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn pv_s_field(obj: &Value, keys: &[&str]) -> String {
    for k in keys {
        if let Some(s) = obj.get(*k).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        if let Some(n) = extract_string_or_int(obj.get(*k)) {
            if !n.is_empty() {
                return n;
            }
        }
    }
    String::new()
}

fn pv_b_field(obj: &Value, keys: &[&str]) -> bool {
    for k in keys {
        if let Some(b) = obj.get(*k).and_then(Value::as_bool) {
            return b;
        }
    }
    false
}

fn pv_s_field_or_obj_name(obj: &Value, keys: &[&str]) -> String {
    for k in keys {
        match obj.get(*k) {
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
            Some(Value::Object(map)) => {
                for mk in ["name", "Name", "fullName", "FullName"] {
                    if let Some(s) = map.get(mk).and_then(Value::as_str) {
                        let t = s.trim();
                        if !t.is_empty() {
                            return t.to_string();
                        }
                    }
                    if let Some(n) = extract_string_or_int(map.get(mk)) {
                        if !n.is_empty() {
                            return n;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    String::new()
}

fn pv_normalize_date_display(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return dt.date_naive().format("%Y-%m-%d").to_string();
    }
    if trimmed.len() >= 10
        && trimmed.as_bytes().get(4) == Some(&b'-')
        && trimmed.as_bytes().get(7) == Some(&b'-')
    {
        let prefix = &trimmed[..10];
        if prefix.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
            return prefix.to_string();
        }
    }
    trimmed.to_string()
}

fn pv_is_blacklisted(inner: &Value) -> bool {
    narayani_core::is_vehicle_blacklisted(inner)
}

fn pv_is_displaced(inner: &Value) -> bool {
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

impl ProjectedVehicle {
    pub fn from_resource(res: &DatabaseResource) -> Option<Self> {
        let inner = res.inner_content.as_ref().filter(|v| !v.is_null())?;
        let db_id = res.id.unwrap_or(0);
        let explicit_vehicle_id = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")));
        let has_real_tqms_vid = explicit_vehicle_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty() && s != "0");
        let vehicle_id = explicit_vehicle_id
            .unwrap_or_else(|| if db_id > 0 { db_id.to_string() } else { String::new() });
        let vehicle_id_lower = normalize_ascii_digits(vehicle_id.trim()).to_ascii_lowercase();

        let mut extra_vehicle_ids = Vec::new();
        for k in ["VehicleId", "vehicleId", "tqmsVehicleId"] {
            if let Some(v) = extract_string_or_int(inner.get(k)) {
                let norm = normalize_ascii_digits(v.trim());
                if !norm.is_empty() && !extra_vehicle_ids.contains(&norm) {
                    extra_vehicle_ids.push(norm);
                }
            }
        }

        const PLATE_KEYS: &[&str] = &[
            "VehicleNumber",
            "vehicleNumber",
            "NormalizedVehicleNumber",
            "normalizedVehicleNumber",
            "vehicle_number",
            "normalized_vehicle_number",
            "plateNumber",
            "plate_number",
            "registrationNumber",
            "registration_number",
            "currentVehicleNumber",
            "current_vehicle_number",
        ];
        let mut vehicle_number = pv_s_field(inner, PLATE_KEYS);
        if vehicle_number.is_empty() {
            for container_key in ["vehicle", "Vehicle", "Registration", "registration"] {
                if let Some(sub) = inner.get(container_key) {
                    let cand = pv_s_field(sub, PLATE_KEYS);
                    if !cand.is_empty() {
                        vehicle_number = cand;
                        break;
                    }
                }
            }
        }
        let current_vehicle_number = extract_current_vehicle_number_field(inner);
        let vehicle_number_lower = vehicle_number.to_ascii_lowercase();
        let ascii_plate = ascii_digits_cow(vehicle_number.trim());
        let vehicle_number_norm = normalize_vehicle_number_cow(ascii_plate.as_ref())
            .map(Cow::into_owned)
            .unwrap_or_default();
        let mut canon_buf = [0u8; 32];
        let canonical_plate = canonical_normalized_key_stack(ascii_plate.as_ref(), &mut canon_buf)
            .map(str::to_string)
            .unwrap_or_default();
        let search_plate = normalize_vehicle_search(&vehicle_number);

        let mut extra_plates_norm = Vec::new();
        let mut raw_plates_alnum = Vec::new();
        let mut push_alnum = |raw_str: &str| {
            let a_raw = normalize_vehicle_alnum_upper(raw_str);
            if !a_raw.is_empty() && !raw_plates_alnum.contains(&a_raw) {
                raw_plates_alnum.push(a_raw);
            }
            let a_ascii = normalize_vehicle_alnum_upper(&normalize_ascii_digits(raw_str));
            if !a_ascii.is_empty() && !raw_plates_alnum.contains(&a_ascii) {
                raw_plates_alnum.push(a_ascii);
            }
        };
        if !vehicle_number.is_empty() {
            push_alnum(&vehicle_number);
        }
        for k in PLATE_KEYS {
            if let Some(s) = inner.get(*k).and_then(Value::as_str) {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    continue;
                }
                push_alnum(trimmed);
                let ascii = ascii_digits_cow(trimmed);
                if ascii.is_empty() {
                    continue;
                }
                if let Some(n) = normalize_vehicle_number_cow(ascii.as_ref()) {
                    if n.as_ref() != vehicle_number_norm
                        && !extra_plates_norm.iter().any(|x| x == n.as_ref())
                    {
                        extra_plates_norm.push(n.into_owned());
                    }
                }
                if let Some(c) = canonical_normalized_key_stack(ascii.as_ref(), &mut canon_buf) {
                    if c != canonical_plate
                        && c != vehicle_number_norm
                        && !extra_plates_norm.iter().any(|x| x == c)
                    {
                        extra_plates_norm.push(c.to_string());
                    }
                }
            }
        }
        if !canonical_plate.is_empty() {
            push_alnum(&canonical_plate);
        }

        let tqms_vehicle_type_lower = ["VehicleType", "vehicleType", "tqmsVehicleType"]
            .into_iter()
            .find_map(|k| inner.get(k).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();

        const VTYPE_KEYS: &[&str] = &[
            "VehicleType",
            "vehicleType",
            "tqmsVehicleType",
            "vehicle_type",
            "tqms_vehicle_type",
            "type",
            "Type",
            "category",
            "Category",
        ];
        let mut vehicle_type = pv_s_field(inner, VTYPE_KEYS);
        if vehicle_type.is_empty() {
            for container_key in ["vehicle", "Vehicle"] {
                if let Some(sub) = inner.get(container_key) {
                    let cand = pv_s_field(sub, VTYPE_KEYS);
                    if !cand.is_empty() {
                        vehicle_type = cand;
                        break;
                    }
                }
            }
        }
        let vehicle_type_norm = normalize_key(&vehicle_type);

        let branch = res
            .sangh_branch
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| pv_s_field(inner, &["SanghBranch", "sanghBranch", "sthaniyaBranch"]));
        let branch_lower = branch.trim().to_ascii_lowercase();
        let sangh_branch_opt = res
            .sangh_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| extract_sangh_branch_from_resource(res));
        let sangh_branch = sangh_branch_opt.clone().unwrap_or_default();
        let row_tenant_slug = primary_sangh_branch(&sangh_branch)
            .or_else(|| (!branch.is_empty()).then(|| primary_sangh_branch(&branch)).flatten())
            .map(|b| normalize_tenant_slug(&b))
            .unwrap_or_else(|| normalize_tenant_slug(&sangh_branch));

        let top_sangh_branch = inner
            .get("SanghBranch")
            .or_else(|| inner.get("sanghBranch"))
            .or_else(|| inner.get("sangh_branch"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let reg_obj = inner
            .get("Registration")
            .or_else(|| inner.get("registration"));
        let explicit_reg_status = reg_obj
            .and_then(|r| r.get("Status").or_else(|| r.get("status")))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let explicit_top_status = inner
            .get("status")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let has_explicit_status = explicit_reg_status.is_some() || explicit_top_status.is_some();
        let status = explicit_reg_status
            .or(explicit_top_status)
            .unwrap_or("ACTIVE")
            .to_string();
        let status_lower = status.to_ascii_lowercase();
        let status_is_unregistered = matches!(
            status.trim().to_ascii_uppercase().as_str(),
            "UNREGISTERED" | "NON_REGISTERED" | "NON-REGISTERED" | "DEREGISTERED"
        );
        let has_tqms_registration = has_explicit_status
            && !status_is_unregistered
            && (explicit_reg_status.is_some() || has_real_tqms_vid);

        let raw_reg_date = reg_obj
            .and_then(|r| {
                r.get("Date")
                    .or_else(|| r.get("RegistrationDate"))
                    .or_else(|| r.get("RegisteredDate"))
                    .or_else(|| r.get("date"))
                    .or_else(|| r.get("registrationDate"))
            })
            .or_else(|| inner.get("registrationDate"))
            .or_else(|| inner.get("RegistrationDate"))
            .or_else(|| inner.get("registeredAt"))
            .or_else(|| inner.get("createdAt"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let reg_date = pv_normalize_date_display(raw_reg_date);

        let mut owner_name = pv_s_field_or_obj_name(
            inner,
            &[
                "ownerName",
                "OwnerName",
                "owner_name",
                "customerName",
                "customer_name",
                "sawariDhaniName",
                "sawariDhani",
                "mainOwner",
                "owner",
                "Owner",
            ],
        );
        let mut operator_name = pv_s_field_or_obj_name(
            inner,
            &[
                "sanchalakName",
                "SanchalakName",
                "sanchalak_name",
                "sanchalak",
                "Sanchalak",
                "operatorName",
                "OperatorName",
                "operator_name",
                "operator",
                "Operator",
            ],
        );
        if operator_name.is_empty() {
            if let Some(meta) = inner.get("metadata") {
                operator_name = pv_s_field_or_obj_name(
                    meta,
                    &[
                        "sanchalakName",
                        "SanchalakName",
                        "sanchalak",
                        "operatorName",
                        "OperatorName",
                    ],
                );
            }
        }

        let mut phone = pv_s_field(
            inner,
            &[
                "phone",
                "Phone",
                "ownerPhone",
                "smsPhone",
                "mobile",
                "contactPhone",
                "phoneNumber",
            ],
        );
        let mut email = pv_s_field(
            inner,
            &[
                "email",
                "Email",
                "ownerEmail",
                "OwnerEmail",
                "customerEmail",
            ],
        );
        let mut address = pv_s_field(
            inner,
            &["address", "Address", "ownerAddress", "OwnerAddress"],
        );
        let mut is_dummy_phone_used = pv_b_field(inner, &["isDummyPhoneUsed", "IsDummyPhoneUsed"]);

        if let Some(meta) = inner.get("metadata") {
            if phone.is_empty() {
                phone = pv_s_field(meta, &["smsPhone", "phone", "Phone"]);
            }
            if email.is_empty() {
                email = pv_s_field(meta, &["email", "Email"]);
            }
            if address.is_empty() {
                address = pv_s_field(meta, &["address", "Address"]);
            }
        }
        if let Some(veh_sub) = inner.get("vehicle").or_else(|| inner.get("Vehicle")) {
            if owner_name.is_empty() {
                owner_name = pv_s_field_or_obj_name(
                    veh_sub,
                    &["ownerName", "OwnerName", "owner_name", "customerName"],
                );
            }
            if operator_name.is_empty() {
                operator_name = pv_s_field_or_obj_name(
                    veh_sub,
                    &["sanchalakName", "SanchalakName", "operatorName", "OperatorName"],
                );
            }
            if phone.is_empty() {
                phone = pv_s_field(veh_sub, &["phone", "Phone", "smsPhone", "mobile"]);
            }
            if email.is_empty() {
                email = pv_s_field(veh_sub, &["email", "Email", "ownerEmail"]);
            }
            if address.is_empty() {
                address = pv_s_field(veh_sub, &["address", "Address"]);
            }
        }

        let mut projected_owners: Vec<ProjectedOwner> = Vec::new();
        if let Some(owners) = inner
            .get("Owners")
            .or_else(|| inner.get("owners"))
            .and_then(Value::as_array)
        {
            let mut main_owner_entry: Option<&Value> = None;
            let mut non_sanchalak_named_entry: Option<&Value> = None;

            let has_explicit_role_flag = owners.iter().any(|o| {
                let otype = pv_s_field(o, &["Type", "type", "role", "Role"]).to_ascii_lowercase();
                otype.contains("sanchalak")
                    || otype.contains("operator")
                    || otype.contains("main")
                    || otype.contains("dhani")
                    || pv_b_field(
                        o,
                        &[
                            "isSanchalak",
                            "IsSanchalak",
                            "isOperator",
                            "IsOperator",
                            "isMainOwner",
                            "IsMainOwner",
                            "isSawariDhani",
                            "IsSawariDhani",
                        ],
                    )
            });
            let use_positional_multi_owner = owners.len() >= 2 && !has_explicit_role_flag;
            let owners_len = owners.len();

            for (idx, o) in owners.iter().enumerate() {
                let otype = pv_s_field(o, &["Type", "type", "role", "Role"]).to_ascii_lowercase();
                let is_sanchalak_role = otype.contains("sanchalak")
                    || otype.contains("operator")
                    || pv_b_field(o, &["isSanchalak", "IsSanchalak", "isOperator", "IsOperator"])
                    || (use_positional_multi_owner && idx == 0);
                let oname = pv_s_field(o, &["Name", "name", "fullName", "FullName"]);

                if is_sanchalak_role && operator_name.is_empty() && !oname.is_empty() {
                    operator_name = oname.clone();
                }
                if ((use_positional_multi_owner && idx == 1)
                    || (!use_positional_multi_owner && otype.contains("main")))
                    && !is_sanchalak_role
                    && !oname.is_empty()
                    && main_owner_entry.is_none()
                {
                    main_owner_entry = Some(o);
                }
                if !is_sanchalak_role && !oname.is_empty() && non_sanchalak_named_entry.is_none() {
                    non_sanchalak_named_entry = Some(o);
                }

                // Collect ProjectedOwner matching vehicles_owners_handler rules
                let po_name = pv_s_field(o, &["Name", "name"]);
                let mut po_phone = pv_s_field(
                    o,
                    &[
                        "Phone",
                        "phone",
                        "SmsPhone",
                        "smsPhone",
                        "Mobile",
                        "mobile",
                        "phoneNumber",
                    ],
                );
                if po_phone.is_empty() && owners_len == 1 && !phone.is_empty() {
                    po_phone = phone.clone();
                }
                let po_phone_norm = normalize_ascii_digits(&po_phone);
                let po_owner_id = extract_string_or_int(o.get("OwnerId"))
                    .or_else(|| extract_string_or_int(o.get("ownerId")))
                    .filter(|id| id != "0" && !id.is_empty());
                let po_type = pv_s_field(o, &["Type", "type", "ownerType"]);
                let po_identity = pv_s_field(
                    o,
                    &[
                        "CitizenshipNumber",
                        "citizenshipNumber",
                        "identityNumber",
                        "IdentityNumber",
                    ],
                );
                let po_addr = pv_s_field(o, &["Address", "address"]);
                let po_dummy = pv_b_field(o, &["IsDummyPhoneUsed", "isDummyPhoneUsed"]);
                let po_branch = o
                    .get("SanghBranch")
                    .or_else(|| o.get("sanghBranch"))
                    .or_else(|| o.get("sangh_branch"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("")
                    .to_string();
                if !(po_name.is_empty() && po_phone.is_empty() && po_owner_id.is_none()) {
                    let owner_key = if !po_phone_norm.is_empty() && !po_dummy {
                        format!("phone:{po_phone_norm}")
                    } else if let Some(ref oid) = po_owner_id {
                        format!("ownerId:{oid}")
                    } else {
                        format!("name:{}", normalize_key(&po_name))
                    };
                    projected_owners.push(ProjectedOwner {
                        name_lower: po_name.to_ascii_lowercase(),
                        name_norm: normalize_key(&po_name),
                        name: po_name,
                        owner_type: if po_type.is_empty() {
                            "INDIVIDUAL".to_string()
                        } else {
                            po_type
                        },
                        phone_lower: po_phone_norm.to_ascii_lowercase(),
                        phone: po_phone,
                        owner_id: po_owner_id,
                        identity_lower: po_identity.to_ascii_lowercase(),
                        identity_number: po_identity,
                        address_norm: normalize_key(&po_addr),
                        address: po_addr,
                        is_dummy_phone: po_dummy,
                        owner_key,
                        sangh_branch: po_branch,
                    });
                }
            }

            if owner_name.is_empty() {
                if let Some(o) = main_owner_entry.or(non_sanchalak_named_entry) {
                    owner_name = pv_s_field(o, &["Name", "name", "fullName", "FullName"]);
                    if phone.is_empty() {
                        phone = pv_s_field(
                            o,
                            &["Phone", "phone", "SmsPhone", "smsPhone", "Mobile", "mobile"],
                        );
                    }
                    if address.is_empty() {
                        address = pv_s_field(o, &["Address", "address"]);
                    }
                    if email.is_empty() {
                        email = pv_s_field(o, &["Email", "email"]);
                    }
                    is_dummy_phone_used = is_dummy_phone_used
                        || pv_b_field(o, &["IsDummyPhoneUsed", "isDummyPhoneUsed"]);
                }
            }

            for o in owners {
                if phone.is_empty() {
                    phone = pv_s_field(
                        o,
                        &["Phone", "phone", "SmsPhone", "smsPhone", "Mobile", "mobile"],
                    );
                }
                if address.is_empty() {
                    address = pv_s_field(o, &["Address", "address"]);
                }
                if email.is_empty() {
                    email = pv_s_field(o, &["Email", "email"]);
                }
                is_dummy_phone_used = is_dummy_phone_used
                    || pv_b_field(o, &["IsDummyPhoneUsed", "isDummyPhoneUsed"]);
            }
        }

        if projected_owners.is_empty() && !(owner_name.is_empty() && phone.is_empty()) {
            let phone_norm = normalize_ascii_digits(&phone);
            let owner_key = if !phone_norm.is_empty() {
                format!("phone:{phone_norm}")
            } else {
                format!("name:{}", normalize_key(&owner_name))
            };
            projected_owners.push(ProjectedOwner {
                name_lower: owner_name.to_ascii_lowercase(),
                name_norm: normalize_key(&owner_name),
                name: owner_name.clone(),
                owner_type: "INDIVIDUAL".to_string(),
                phone_lower: phone_norm.to_ascii_lowercase(),
                phone: phone.clone(),
                owner_id: None,
                identity_number: String::new(),
                identity_lower: String::new(),
                address_norm: normalize_key(&address),
                address: address.clone(),
                is_dummy_phone: false,
                owner_key,
                sangh_branch: String::new(),
            });
        }

        let member_number = pv_s_field(
            inner,
            &["memberNumber", "membershipNumber", "MemberNumber", "memberNo"],
        );
        let member_number_lower = member_number.to_ascii_lowercase();
        let is_displaced = pv_is_displaced(inner);
        let is_blacklisted = pv_is_blacklisted(inner);
        let has_valid_plate =
            !vehicle_number.is_empty() && narayani_plate::is_valid_vehicle_plate(&vehicle_number);
        let owners_all_placeholder = projected_owners.is_empty()
            || projected_owners
                .iter()
                .all(|o| is_placeholder_other_owner(&o.name));
        let mut all_sangh_branches: Vec<String> = Vec::new();
        if let Some(ref sb) = sangh_branch_opt {
            for tok in split_sangh_branches(sb) {
                let t = tok.trim();
                if !t.is_empty() && !all_sangh_branches.iter().any(|x| x.eq_ignore_ascii_case(t)) {
                    all_sangh_branches.push(t.to_string());
                }
            }
        }
        if let Some(ref tsb) = top_sangh_branch {
            for tok in split_sangh_branches(tsb) {
                let t = tok.trim();
                if !t.is_empty() && !all_sangh_branches.iter().any(|x| x.eq_ignore_ascii_case(t)) {
                    all_sangh_branches.push(t.to_string());
                }
            }
        }
        for o in &projected_owners {
            if !o.sangh_branch.trim().is_empty() {
                for tok in split_sangh_branches(&o.sangh_branch) {
                    let t = tok.trim();
                    if !t.is_empty() && !all_sangh_branches.iter().any(|x| x.eq_ignore_ascii_case(t)) {
                        all_sangh_branches.push(t.to_string());
                    }
                }
            }
        }
        let branch_is_placeholder = if all_sangh_branches.is_empty() {
            !has_real_tqms_vid
        } else {
            all_sangh_branches
                .iter()
                .all(|b| is_placeholder_other_owner(b))
        };
        let is_placeholder_other = owners_all_placeholder || branch_is_placeholder;
        let vehicle_uid = inner
            .get("vehicleUid")
            .or_else(|| inner.get("vehicle_uid"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let is_merged = inner
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("MERGED"));
        let raw_vehicle_id_exact = match inner.get("VehicleId") {
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Number(n)) => Some(n.to_string()),
            _ => None,
        };
        let raw_vehicle_number_exact = inner
            .get("VehicleNumber")
            .and_then(Value::as_str)
            .map(String::from);
        let raw_is_blacklisted_true = json_matches_path(inner, &["isBlacklisted"], "true");
        let vehicle_type_id = pv_extract_valid_vehicle_type_id(inner);
        let mut flags = VehicleFlags::default();
        flags.set(VehicleFlags::DUMMY_PHONE_USED, is_dummy_phone_used);
        flags.set(VehicleFlags::DISPLACED, is_displaced);
        flags.set(VehicleFlags::BLACKLISTED, is_blacklisted);
        flags.set(VehicleFlags::VALID_PLATE, has_valid_plate);
        flags.set(VehicleFlags::TQMS_REGISTRATION, has_tqms_registration);
        flags.set(VehicleFlags::REAL_TQMS_VID, has_real_tqms_vid);
        flags.set(VehicleFlags::PLACEHOLDER_OTHER, is_placeholder_other);
        flags.set(VehicleFlags::OWNERS_ALL_PLACEHOLDER, owners_all_placeholder);
        flags.set(VehicleFlags::BRANCH_IS_PLACEHOLDER, branch_is_placeholder);
        flags.set(VehicleFlags::MERGED, is_merged);
        flags.set(VehicleFlags::RAW_IS_BLACKLISTED_TRUE, raw_is_blacklisted_true);

        Some(Self {
            db_id,
            flags,
            owner_name_norm: normalize_key(&owner_name),
            operator_name_norm: normalize_key(&operator_name),
            phone_lower: phone.to_ascii_lowercase(),
            address_norm: normalize_key(&address),
            vehicle_id,
            vehicle_id_lower,
            extra_vehicle_ids,
            vehicle_number,
            vehicle_number_lower,
            vehicle_number_norm,
            current_vehicle_number,
            canonical_plate,
            search_plate,
            extra_plates_norm,
            raw_plates_alnum,
            vehicle_type,
            vehicle_type_norm,
            tqms_vehicle_type_lower,
            sangh_branch,
            sangh_branch_opt,
            row_tenant_slug,
            branch,
            branch_lower,
            status,
            status_lower,
            reg_date,
            owner_name,
            operator_name,
            phone,
            email,
            address,
            member_number,
            member_number_lower,
            is_dummy_phone_used,
            is_displaced,
            is_blacklisted,
            has_valid_plate,
            has_tqms_registration,
            has_real_tqms_vid,
            is_placeholder_other,
            owners_all_placeholder,
            branch_is_placeholder,
            all_sangh_branches,
            vehicle_uid,
            is_merged,
            raw_vehicle_id_exact,
            raw_vehicle_number_exact,
            raw_is_blacklisted_true,
            owners: projected_owners,
            top_sangh_branch,
            vehicle_type_id,
        })
    }

    pub fn display_number(&self, latest_plate_index: &VehicleHistoryLatestNumberIndex) -> String {
        let db_opt = (self.db_id > 0).then_some(self.db_id);
        let from_history = latest_plate_index.resolve_latest_vehicle_number(
            db_opt,
            (!self.vehicle_id.is_empty()).then_some(self.vehicle_id.as_str()),
            (!self.vehicle_number.is_empty()).then_some(self.vehicle_number.as_str()),
        );
        pick_preferred_display_vehicle_number(
            from_history,
            self.current_vehicle_number.as_deref(),
            (!self.vehicle_number.is_empty()).then_some(self.vehicle_number.as_str()),
        )
        .unwrap_or_else(|| self.vehicle_number.clone())
    }

    pub fn matches_expansion(&self, exp: &VehicleSearchExpansion) -> bool {
        if exp.query_raw.is_empty() {
            return false;
        }
        if self
            .vehicle_uid
            .as_deref()
            .is_some_and(|uid| exp.matches_uid(uid))
        {
            return true;
        }
        let db_opt = (self.db_id > 0).then_some(self.db_id);
        let mut vid_match_candidates = exp.matches_identifiers(
            db_opt,
            (!self.vehicle_id.is_empty()).then_some(self.vehicle_id.as_str()),
            (!self.vehicle_number.is_empty()).then_some(self.vehicle_number.as_str()),
        );
        if !vid_match_candidates {
            for evid in &self.extra_vehicle_ids {
                if exp.matches_identifiers(db_opt, Some(evid.as_str()), None) {
                    vid_match_candidates = true;
                    break;
                }
            }
        }
        if vid_match_candidates {
            return true;
        }
        if !exp.matched_vehicle_ids.is_empty() && self.has_real_tqms_vid {
            let any_vid_matches = exp.matched_vehicle_ids.iter().any(|m| {
                m.eq_ignore_ascii_case(&self.vehicle_id)
                    || self
                        .extra_vehicle_ids
                        .iter()
                        .any(|ev| m.eq_ignore_ascii_case(ev))
            });
            if !any_vid_matches {
                return false;
            }
        }
        if !self.vehicle_number_norm.is_empty()
            && (exp.matched_norm_numbers.contains(&self.vehicle_number_norm)
                || exp.matched_canonical_norms.contains(&self.vehicle_number_norm))
        {
            return true;
        }
        if !self.canonical_plate.is_empty()
            && (exp.matched_norm_numbers.contains(&self.canonical_plate)
                || exp.matched_canonical_norms.contains(&self.canonical_plate))
        {
            return true;
        }
        self.extra_plates_norm.iter().any(|p| {
            exp.matched_norm_numbers.contains(p) || exp.matched_canonical_norms.contains(p)
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct VehicleReadIndex {
    pub built: bool,
    pub vehicles: Vec<ProjectedVehicle>,
    pub compact_vehicles: Vec<CompactProjectedVehicle>,
    pub interner: StringInterner,
    pub all_indices: Vec<usize>,
    pub by_db_id: FxHashMap<i32, usize>,
    pub by_uid: FxHashMap<String, Vec<usize>>,
    pub by_vehicle_id: FxHashMap<String, Vec<usize>>,
    pub by_vehicle_id_numeric: FxHashMap<i64, Vec<usize>>,
    pub by_plate_norm: FxHashMap<String, Vec<usize>>,
    pub by_plate_alnum: FxHashMap<String, Vec<usize>>,
    pub by_plate_trigram: FxHashMap<[u8; 3], Vec<usize>>,
    pub by_tenant_slug: FxHashMap<String, Vec<usize>>,
    pub blacklisted_indices: Vec<usize>,
    pub type_id_by_name_all: FxHashMap<String, Vec<(i32, Value)>>,
    pub type_id_by_name_by_tenant: FxHashMap<String, FxHashMap<String, Vec<(i32, Value)>>>,
    pub dead_slots: usize,
}

#[inline]
fn push_slot_unique(vec: &mut Vec<usize>, idx: usize) {
    if !vec.contains(&idx) {
        vec.push(idx);
    }
}

#[inline]
fn remove_slot_val(vec: &mut Vec<usize>, idx: usize) {
    if let Some(pos) = vec.iter().position(|&i| i == idx) {
        vec.remove(pos);
    }
}

#[inline]
fn insert_slot_sorted_by_db_id(vec: &mut Vec<usize>, idx: usize, vehicles: &[ProjectedVehicle]) {
    let db_id = vehicles[idx].db_id;
    if vec.last().is_none_or(|&last| vehicles[last].db_id < db_id) {
        vec.push(idx);
    } else {
        let pos = vec.partition_point(|&i| vehicles[i].db_id < db_id);
        if vec.get(pos).copied() != Some(idx) {
            vec.insert(pos, idx);
        }
    }
}

#[inline]
fn remove_slot_sorted_by_db_id(
    vec: &mut Vec<usize>,
    idx: usize,
    db_id: i32,
    vehicles: &[ProjectedVehicle],
) {
    if let Ok(pos) = vec.binary_search_by_key(&db_id, |&i| vehicles[i].db_id) {
        if vec[pos] == idx {
            vec.remove(pos);
            return;
        }
    }
    remove_slot_val(vec, idx);
}

#[inline]
fn collect_plate_trigrams(pv: &ProjectedVehicle, out: &mut Vec<[u8; 3]>) {
    out.clear();
    let push_windows = |s: &str, out: &mut Vec<[u8; 3]>| {
        if s.len() >= 3 {
            for w in s.as_bytes().windows(3) {
                let tri: [u8; 3] = [w[0], w[1], w[2]];
                if !out.contains(&tri) {
                    out.push(tri);
                }
            }
        }
    };
    for s in std::iter::once(pv.vehicle_number_norm.as_str())
        .chain(std::iter::once(pv.canonical_plate.as_str()))
        .chain(pv.extra_plates_norm.iter().map(String::as_str))
        .chain(pv.raw_plates_alnum.iter().map(String::as_str))
    {
        push_windows(s, out);
    }
}

#[inline]
fn upsert_type_id_sorted(vec: &mut Vec<(i32, Value)>, db_id: i32, val: Value) {
    if vec.last().is_none_or(|(id, _)| *id < db_id) {
        vec.push((db_id, val));
        return;
    }
    let pos = vec.partition_point(|(id, _)| *id < db_id);
    if vec.get(pos).is_some_and(|(id, _)| *id == db_id) {
        vec[pos].1 = val;
    } else {
        vec.insert(pos, (db_id, val));
    }
}

#[inline]
fn remove_type_id_sorted(vec: &mut Vec<(i32, Value)>, db_id: i32) {
    if let Ok(pos) = vec.binary_search_by_key(&db_id, |(id, _)| *id) {
        vec.remove(pos);
    }
}

impl VehicleReadIndex {
    pub fn build<'a, I>(resources: I) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut raw: Vec<&DatabaseResource> = resources.into_iter().collect();
        raw.sort_by_key(|r| r.id.unwrap_or(0));

        let mut idx = Self {
            built: true,
            vehicles: Vec::with_capacity(raw.len()),
            compact_vehicles: Vec::with_capacity(raw.len()),
            interner: StringInterner::default(),
            all_indices: Vec::with_capacity(raw.len()),
            by_db_id: FxHashMap::with_capacity_and_hasher(raw.len(), Default::default()),
            by_uid: FxHashMap::with_capacity_and_hasher(raw.len(), Default::default()),
            by_vehicle_id: FxHashMap::with_capacity_and_hasher(raw.len(), Default::default()),
            by_vehicle_id_numeric: FxHashMap::with_capacity_and_hasher(raw.len(), Default::default()),
            by_plate_norm: FxHashMap::with_capacity_and_hasher(raw.len() * 2, Default::default()),
            by_plate_alnum: FxHashMap::with_capacity_and_hasher(raw.len() * 2, Default::default()),
            by_plate_trigram: FxHashMap::with_capacity_and_hasher(raw.len() * 4, Default::default()),
            by_tenant_slug: FxHashMap::default(),
            blacklisted_indices: Vec::new(),
            type_id_by_name_all: FxHashMap::default(),
            type_id_by_name_by_tenant: FxHashMap::default(),
            dead_slots: 0,
        };

        let mut tri_buf = Vec::with_capacity(32);
        for res in raw {
            let Some(pv) = ProjectedVehicle::from_resource(res) else {
                continue;
            };
            let compact = CompactProjectedVehicle::from_projected(&pv, &mut idx.interner);
            let slot = idx.vehicles.len();
            idx.vehicles.push(pv);
            idx.compact_vehicles.push(compact);
            idx.all_indices.push(slot);
            if idx.vehicles[slot].db_id > 0 {
                idx.by_db_id.insert(idx.vehicles[slot].db_id, slot);
            }
            idx.index_pv_slot_internal(slot, true, &mut tri_buf);
        }

        idx
    }

    fn index_pv_slot_internal(
        &mut self,
        slot: usize,
        sorted_append: bool,
        tri_buf: &mut Vec<[u8; 3]>,
    ) {
        let pv = &self.vehicles[slot];
        if pv.raw_is_blacklisted_true {
            if sorted_append {
                self.blacklisted_indices.push(slot);
            } else {
                push_slot_unique(&mut self.blacklisted_indices, slot);
            }
        }
        if let Some(ref uid) = pv.vehicle_uid {
            push_slot_unique(self.by_uid.entry(uid.clone()).or_default(), slot);
        }
        if !pv.vehicle_id_lower.is_empty() {
            push_slot_unique(
                self.by_vehicle_id.entry(pv.vehicle_id_lower.clone()).or_default(),
                slot,
            );
            if let Ok(num) = pv.vehicle_id_lower.parse::<i64>() {
                push_slot_unique(self.by_vehicle_id_numeric.entry(num).or_default(), slot);
            }
        }
        for evid in &pv.extra_vehicle_ids {
            let lower = evid.to_ascii_lowercase();
            if lower != pv.vehicle_id_lower {
                push_slot_unique(self.by_vehicle_id.entry(lower.clone()).or_default(), slot);
            }
            if let Ok(num) = lower.parse::<i64>() {
                push_slot_unique(self.by_vehicle_id_numeric.entry(num).or_default(), slot);
            }
        }
        if !pv.vehicle_number_norm.is_empty() {
            push_slot_unique(
                self.by_plate_norm
                    .entry(pv.vehicle_number_norm.clone())
                    .or_default(),
                slot,
            );
        }
        if !pv.canonical_plate.is_empty() && pv.canonical_plate != pv.vehicle_number_norm {
            push_slot_unique(
                self.by_plate_norm.entry(pv.canonical_plate.clone()).or_default(),
                slot,
            );
        }
        for ep in &pv.extra_plates_norm {
            push_slot_unique(self.by_plate_norm.entry(ep.clone()).or_default(), slot);
        }
        for ap in &pv.raw_plates_alnum {
            push_slot_unique(self.by_plate_alnum.entry(ap.clone()).or_default(), slot);
        }

        collect_plate_trigrams(pv, tri_buf);
        for &tri in tri_buf.iter() {
            let vec = self.by_plate_trigram.entry(tri).or_default();
            if sorted_append {
                if vec.last().copied() != Some(slot) {
                    vec.push(slot);
                }
            } else {
                push_slot_unique(vec, slot);
            }
        }

        let mut tenant_keys: Vec<String> = Vec::new();
        for sb in &pv.all_sangh_branches {
            let slug = normalize_tenant_slug(sb);
            let key = if slug.is_empty() {
                sb.trim().to_ascii_lowercase()
            } else {
                slug
            };
            if !key.is_empty() && !tenant_keys.contains(&key) {
                tenant_keys.push(key);
            }
        }
        if tenant_keys.is_empty() {
            if let Some(ref sb) = pv.sangh_branch_opt {
                for tok in split_sangh_branches(sb) {
                    let slug = normalize_tenant_slug(&tok);
                    let key = if slug.is_empty() {
                        tok.trim().to_ascii_lowercase()
                    } else {
                        slug
                    };
                    if !key.is_empty() && !tenant_keys.contains(&key) {
                        tenant_keys.push(key);
                    }
                }
            }
        }

        if let Some(ref vtid) = pv.vehicle_type_id {
            if !pv.tqms_vehicle_type_lower.is_empty() {
                let db_id = pv.db_id;
                let vt_lower = pv.tqms_vehicle_type_lower.clone();
                upsert_type_id_sorted(
                    self.type_id_by_name_all.entry(vt_lower.clone()).or_default(),
                    db_id,
                    (**vtid).clone(),
                );
                for tkey in &tenant_keys {
                    upsert_type_id_sorted(
                        self.type_id_by_name_by_tenant
                            .entry(tkey.clone())
                            .or_default()
                            .entry(vt_lower.clone())
                            .or_default(),
                        db_id,
                        (**vtid).clone(),
                    );
                }
            }
        }

        for key in tenant_keys {
            let vec = self.by_tenant_slug.entry(key).or_default();
            if sorted_append {
                if vec.last().copied() != Some(slot) {
                    vec.push(slot);
                }
            } else {
                insert_slot_sorted_by_db_id(vec, slot, &self.vehicles);
            }
        }
    }

    fn unindex_pv_slot(&mut self, slot: usize, tri_buf: &mut Vec<[u8; 3]>) {
        let pv = &self.vehicles[slot];
        let db_id = pv.db_id;
        if pv.raw_is_blacklisted_true {
            remove_slot_val(&mut self.blacklisted_indices, slot);
        }
        if let Some(ref uid) = pv.vehicle_uid {
            if let Some(v) = self.by_uid.get_mut(uid) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_uid.remove(uid);
                }
            }
        }
        if !pv.vehicle_id_lower.is_empty() {
            if let Some(v) = self.by_vehicle_id.get_mut(&pv.vehicle_id_lower) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_vehicle_id.remove(&pv.vehicle_id_lower);
                }
            }
            if let Ok(num) = pv.vehicle_id_lower.parse::<i64>() {
                if let Some(v) = self.by_vehicle_id_numeric.get_mut(&num) {
                    remove_slot_val(v, slot);
                    if v.is_empty() {
                        self.by_vehicle_id_numeric.remove(&num);
                    }
                }
            }
        }
        for evid in &pv.extra_vehicle_ids {
            let lower = evid.to_ascii_lowercase();
            if lower != pv.vehicle_id_lower {
                if let Some(v) = self.by_vehicle_id.get_mut(&lower) {
                    remove_slot_val(v, slot);
                    if v.is_empty() {
                        self.by_vehicle_id.remove(&lower);
                    }
                }
            }
            if let Ok(num) = lower.parse::<i64>() {
                if let Some(v) = self.by_vehicle_id_numeric.get_mut(&num) {
                    remove_slot_val(v, slot);
                    if v.is_empty() {
                        self.by_vehicle_id_numeric.remove(&num);
                    }
                }
            }
        }
        if !pv.vehicle_number_norm.is_empty() {
            if let Some(v) = self.by_plate_norm.get_mut(&pv.vehicle_number_norm) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_plate_norm.remove(&pv.vehicle_number_norm);
                }
            }
        }
        if !pv.canonical_plate.is_empty() && pv.canonical_plate != pv.vehicle_number_norm {
            if let Some(v) = self.by_plate_norm.get_mut(&pv.canonical_plate) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_plate_norm.remove(&pv.canonical_plate);
                }
            }
        }
        for ep in &pv.extra_plates_norm {
            if let Some(v) = self.by_plate_norm.get_mut(ep) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_plate_norm.remove(ep);
                }
            }
        }
        for ap in &pv.raw_plates_alnum {
            if let Some(v) = self.by_plate_alnum.get_mut(ap) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_plate_alnum.remove(ap);
                }
            }
        }
        if pv.vehicle_type_id.is_some() && !pv.tqms_vehicle_type_lower.is_empty() {
            if let Some(vec) = self.type_id_by_name_all.get_mut(&pv.tqms_vehicle_type_lower) {
                remove_type_id_sorted(vec, db_id);
                if vec.is_empty() {
                    self.type_id_by_name_all.remove(&pv.tqms_vehicle_type_lower);
                }
            }
        }
        collect_plate_trigrams(pv, tri_buf);
        for &tri in tri_buf.iter() {
            if let Some(v) = self.by_plate_trigram.get_mut(&tri) {
                remove_slot_val(v, slot);
                if v.is_empty() {
                    self.by_plate_trigram.remove(&tri);
                }
            }
        }
        let mut tenant_keys: Vec<String> = Vec::new();
        for sb in &pv.all_sangh_branches {
            let slug = normalize_tenant_slug(sb);
            let key = if slug.is_empty() {
                sb.trim().to_ascii_lowercase()
            } else {
                slug
            };
            if !key.is_empty() && !tenant_keys.contains(&key) {
                tenant_keys.push(key);
            }
        }
        if tenant_keys.is_empty() {
            if let Some(ref sb) = pv.sangh_branch_opt {
                for tok in split_sangh_branches(sb) {
                    let slug = normalize_tenant_slug(&tok);
                    let key = if slug.is_empty() {
                        tok.trim().to_ascii_lowercase()
                    } else {
                        slug
                    };
                    if !key.is_empty() && !tenant_keys.contains(&key) {
                        tenant_keys.push(key);
                    }
                }
            }
        }
        for key in tenant_keys {
            if pv.vehicle_type_id.is_some() && !pv.tqms_vehicle_type_lower.is_empty() {
                if let Some(tmap) = self.type_id_by_name_by_tenant.get_mut(&key) {
                    if let Some(vec) = tmap.get_mut(&pv.tqms_vehicle_type_lower) {
                        remove_type_id_sorted(vec, db_id);
                        if vec.is_empty() {
                            tmap.remove(&pv.tqms_vehicle_type_lower);
                        }
                    }
                    if tmap.is_empty() {
                        self.type_id_by_name_by_tenant.remove(&key);
                    }
                }
            }
            if let Some(v) = self.by_tenant_slug.get_mut(&key) {
                remove_slot_sorted_by_db_id(v, slot, db_id, &self.vehicles);
                if v.is_empty() {
                    self.by_tenant_slug.remove(&key);
                }
            }
        }
    }

    pub fn remove_by_db_id(&mut self, db_id: i32) {
        if !self.built || db_id <= 0 {
            return;
        }
        let Some(slot) = self.by_db_id.remove(&db_id) else {
            return;
        };
        remove_slot_sorted_by_db_id(&mut self.all_indices, slot, db_id, &self.vehicles);
        let mut tri_buf = Vec::new();
        self.unindex_pv_slot(slot, &mut tri_buf);
        self.dead_slots += 1;
    }

    pub fn upsert_vehicle(&mut self, res: &DatabaseResource) {
        if !self.built {
            return;
        }
        let Some(pv) = ProjectedVehicle::from_resource(res) else {
            if let Some(id) = res.id {
                self.remove_by_db_id(id);
            }
            return;
        };
        if pv.db_id <= 0 {
            return;
        }
        if let Some(&slot) = self.by_db_id.get(&pv.db_id) {
            let old = &self.vehicles[slot];
            let keys_unchanged = old.raw_is_blacklisted_true == pv.raw_is_blacklisted_true
                && old.vehicle_uid == pv.vehicle_uid
                && old.vehicle_id_lower == pv.vehicle_id_lower
                && old.extra_vehicle_ids == pv.extra_vehicle_ids
                && old.vehicle_number_norm == pv.vehicle_number_norm
                && old.canonical_plate == pv.canonical_plate
                && old.extra_plates_norm == pv.extra_plates_norm
                && old.raw_plates_alnum == pv.raw_plates_alnum
                && old.sangh_branch_opt == pv.sangh_branch_opt
                && old.all_sangh_branches == pv.all_sangh_branches;
            if keys_unchanged {
                let type_id_changed = old.tqms_vehicle_type_lower != pv.tqms_vehicle_type_lower
                    || old.vehicle_type_id != pv.vehicle_type_id;
                if type_id_changed {
                    let db_id = old.db_id;
                    if old.vehicle_type_id.is_some() && !old.tqms_vehicle_type_lower.is_empty() {
                        if let Some(vec) = self.type_id_by_name_all.get_mut(&old.tqms_vehicle_type_lower) {
                            remove_type_id_sorted(vec, db_id);
                            if vec.is_empty() {
                                self.type_id_by_name_all.remove(&old.tqms_vehicle_type_lower);
                            }
                        }
                        if let Some(ref sb) = old.sangh_branch_opt {
                            for tok in split_sangh_branches(sb) {
                                let slug = normalize_tenant_slug(&tok);
                                let key = if slug.is_empty() {
                                    tok.trim().to_ascii_lowercase()
                                } else {
                                    slug
                                };
                                if !key.is_empty() {
                                    if let Some(tmap) = self.type_id_by_name_by_tenant.get_mut(&key) {
                                        if let Some(vec) = tmap.get_mut(&old.tqms_vehicle_type_lower) {
                                            remove_type_id_sorted(vec, db_id);
                                            if vec.is_empty() {
                                                tmap.remove(&old.tqms_vehicle_type_lower);
                                            }
                                        }
                                        if tmap.is_empty() {
                                            self.type_id_by_name_by_tenant.remove(&key);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if let Some(ref vtid) = pv.vehicle_type_id {
                        if !pv.tqms_vehicle_type_lower.is_empty() {
                            let vt_lower = pv.tqms_vehicle_type_lower.clone();
                            upsert_type_id_sorted(
                                self.type_id_by_name_all.entry(vt_lower.clone()).or_default(),
                                db_id,
                                (**vtid).clone(),
                            );
                            if let Some(ref sb) = pv.sangh_branch_opt {
                                for tok in split_sangh_branches(sb) {
                                    let slug = normalize_tenant_slug(&tok);
                                    let key = if slug.is_empty() {
                                        tok.trim().to_ascii_lowercase()
                                    } else {
                                        slug
                                    };
                                    if !key.is_empty() {
                                        upsert_type_id_sorted(
                                            self.type_id_by_name_by_tenant
                                                .entry(key)
                                                .or_default()
                                                .entry(vt_lower.clone())
                                                .or_default(),
                                            db_id,
                                            (**vtid).clone(),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                self.compact_vehicles[slot] =
                    CompactProjectedVehicle::from_projected(&pv, &mut self.interner);
                self.vehicles[slot] = pv;
                return;
            }
            let mut tri_buf = Vec::with_capacity(32);
            self.unindex_pv_slot(slot, &mut tri_buf);
            self.compact_vehicles[slot] =
                CompactProjectedVehicle::from_projected(&pv, &mut self.interner);
            self.vehicles[slot] = pv;
            self.index_pv_slot_internal(slot, false, &mut tri_buf);
            return;
        }

        let slot = self.vehicles.len();
        let db_id = pv.db_id;
        let compact = CompactProjectedVehicle::from_projected(&pv, &mut self.interner);
        self.vehicles.push(pv);
        self.compact_vehicles.push(compact);
        self.by_db_id.insert(db_id, slot);
        insert_slot_sorted_by_db_id(&mut self.all_indices, slot, &self.vehicles);
        let mut tri_buf = Vec::with_capacity(32);
        self.index_pv_slot_internal(slot, false, &mut tri_buf);
    }

    pub fn candidate_indices_for_plate_trigram(&self, q_norm: &str) -> Option<&[usize]> {
        if q_norm.len() < 3 || !q_norm.is_ascii() {
            return None;
        }
        let mut best: Option<&[usize]> = None;
        for w in q_norm.as_bytes().windows(3) {
            let tri: [u8; 3] = [w[0], w[1], w[2]];
            let Some(vec) = self.by_plate_trigram.get(&tri) else {
                return Some(&[]);
            };
            if best.is_none_or(|b| vec.len() < b.len()) {
                best = Some(vec.as_slice());
            }
        }
        best
    }

    pub fn fill_type_ids_for_tenant(
        &self,
        tenant: Option<&TenantContext>,
        out: &mut HashMap<String, Value>,
    ) {
        let Some(ctx) = tenant else {
            for (k, vec) in &self.type_id_by_name_all {
                if let Some((_, v)) = vec.first() {
                    out.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
            return;
        };
        if ctx.is_unrestricted_all_branches() {
            for (k, vec) in &self.type_id_by_name_all {
                if let Some((_, v)) = vec.first() {
                    out.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
            return;
        }
        if let Some(allowed) = ctx.sangh_branch() {
            for tok in split_sangh_branches(allowed) {
                let slug = normalize_tenant_slug(&tok);
                let key = if slug.is_empty() {
                    tok.trim().to_ascii_lowercase()
                } else {
                    slug
                };
                if let Some(m) = self.type_id_by_name_by_tenant.get(&key) {
                    for (k, vec) in m {
                        if let Some((_, v)) = vec.first() {
                            out.entry(k.clone()).or_insert_with(|| v.clone());
                        }
                    }
                }
            }
        }
    }

    pub fn indices_for_tenant(&self, tenant: &TenantContext) -> Cow<'_, [usize]> {
        if tenant.is_unrestricted_all_branches() {
            return Cow::Borrowed(&self.all_indices);
        }
        let Some(allowed) = tenant.sangh_branch() else {
            return Cow::Borrowed(&[]);
        };
        let tokens = split_sangh_branches(allowed);
        if tokens.len() <= 1 {
            if let Some(tok) = tokens.first() {
                let slug = normalize_tenant_slug(tok);
                let key = if slug.is_empty() {
                    tok.trim().to_ascii_lowercase()
                } else {
                    slug
                };
                if let Some(vec) = self.by_tenant_slug.get(&key) {
                    return Cow::Borrowed(vec.as_slice());
                }
            }
            return Cow::Borrowed(&[]);
        }
        let mut combined: Vec<usize> = Vec::new();
        for tok in tokens {
            let slug = normalize_tenant_slug(&tok);
            let key = if slug.is_empty() {
                tok.trim().to_ascii_lowercase()
            } else {
                slug
            };
            if let Some(vec) = self.by_tenant_slug.get(&key) {
                combined.extend_from_slice(vec);
            }
        }
        combined.sort_unstable();
        combined.dedup();
        Cow::Owned(combined)
    }

    pub fn allows_vehicle(&self, pv: &ProjectedVehicle, tenant: &TenantContext) -> bool {
        if tenant.is_unrestricted_all_branches() {
            return true;
        }
        pv.sangh_branch_opt
            .as_deref()
            .is_some_and(|b| tenant.allows_branch(Some(b)) || narayani_core::sangh_branch_list_matches(tenant.sangh_branch().unwrap_or(""), b) || split_sangh_branches(b).iter().any(|tok| tenant.allows_branch(Some(tok))))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrecomputedActiveFiscalYear {
    pub start_year: i32,
    pub full: String,
    pub short: String,
}

impl PrecomputedActiveFiscalYear {
    pub fn from_start_year(start_year: i32) -> Self {
        Self {
            start_year,
            full: format_bs_fiscal_year_full(start_year),
            short: format_bs_fiscal_year_short(start_year),
        }
    }
}

impl Default for PrecomputedActiveFiscalYear {
    fn default() -> Self {
        Self::from_start_year(DEFAULT_FISCAL_YEAR_START)
    }
}

#[derive(Debug, Clone, Default)]
pub struct DerivedReadIndexes {
    pub version_epoch: ResourceVersionEpoch,
    pub fy_config: FiscalYearConfig,
    pub active_fy_by_tenant: FxHashMap<String, PrecomputedActiveFiscalYear>,
    pub unscoped_active_fy: Option<PrecomputedActiveFiscalYear>,
    pub default_active_fy: PrecomputedActiveFiscalYear,
    pub fy_config_by_tenant: FxHashMap<String, Arc<FiscalYearConfig>>,
    pub unscoped_fy_config: Arc<FiscalYearConfig>,
    pub settings_by_tenant: FxHashMap<String, Arc<AppSettings>>,
    pub default_settings: Arc<AppSettings>,
    pub category_lookup: Arc<VehicleCategoryLookup>,
    pub user_directory: Arc<UserDirectory>,
    pub known_branches: Arc<KnownBranchesSet>,
    pub tenant_codes: Arc<TenantCodeRegistry>,
    pub vehicle_aliases: Arc<VehicleAliasMap>,
    pub history_latest_number: Arc<VehicleHistoryLatestNumberIndex>,
    pub history_latest_unscoped: Arc<VehicleHistoryLatestNumberIndex>,
    pub history_latest_by_tenant: FxHashMap<String, Arc<VehicleHistoryLatestNumberIndex>>,
    pub history_current_tags: Arc<VehicleHistoryCurrentTagsIndex>,
    pub history_current_tags_unscoped: Arc<VehicleHistoryCurrentTagsIndex>,
    pub history_current_tags_by_tenant: FxHashMap<String, Arc<VehicleHistoryCurrentTagsIndex>>,
    pub history_search_index: Arc<VehicleHistorySearchIndex>,
    pub history_search_unscoped: Arc<VehicleHistorySearchIndex>,
    pub history_search_by_tenant: FxHashMap<String, Arc<VehicleHistorySearchIndex>>,
    pub valid_bill_plates: Arc<ValidBillCachePlateIndex>,
    pub vehicle_read_index: Arc<VehicleReadIndex>,
    pub effective_permissions: Arc<EffectivePermissionIndex>,
    pub billing_rule_index: Arc<BillingRuleIndex>,
}

impl DerivedReadIndexes {
    #[inline]
    pub fn resource_version(&self, r: ResourceName) -> u64 {
        self.version_epoch.version(r)
    }

    /// Zero-allocation resource-version hash consistent with this exact `DerivedReadIndexes` snapshot.
    #[inline]
    pub fn resources_version_hash(&self, resources: &[ResourceName]) -> u64 {
        self.version_epoch.resources_version_hash(resources)
    }

    pub fn resources_version_fingerprint(&self, resources: &[ResourceName]) -> String {
        self.version_epoch.resources_version_fingerprint(resources)
    }

    pub fn build_history_indexes<'a, I>(
        histories: I,
    ) -> (
        Arc<VehicleHistoryLatestNumberIndex>,
        Arc<VehicleHistoryLatestNumberIndex>,
        FxHashMap<String, Arc<VehicleHistoryLatestNumberIndex>>,
        Arc<VehicleHistoryCurrentTagsIndex>,
        Arc<VehicleHistoryCurrentTagsIndex>,
        FxHashMap<String, Arc<VehicleHistoryCurrentTagsIndex>>,
        Arc<VehicleHistorySearchIndex>,
        Arc<VehicleHistorySearchIndex>,
        FxHashMap<String, Arc<VehicleHistorySearchIndex>>,
    )
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let all: Vec<&DatabaseResource> = histories.into_iter().collect();
        let unscoped_rows: Vec<&DatabaseResource> = all
            .iter()
            .copied()
            .filter(|h| extract_sangh_branch_from_resource(h).is_none())
            .collect();

        let mut by_tenant_rows: FxHashMap<String, Vec<&DatabaseResource>> = FxHashMap::default();
        for h in &all {
            if let Some(sb) = extract_sangh_branch_from_resource(h) {
                for tok in split_sangh_branches(&sb) {
                    let slug = normalize_tenant_slug(&tok);
                    if !slug.is_empty() {
                        by_tenant_rows.entry(slug).or_default().push(*h);
                    }
                }
            }
        }

        let global_latest = Arc::new(VehicleHistoryLatestNumberIndex::build(all.iter().copied()));
        let unscoped_latest = Arc::new(VehicleHistoryLatestNumberIndex::build(
            unscoped_rows.iter().copied(),
        ));
        let mut latest_by_tenant =
            FxHashMap::with_capacity_and_hasher(by_tenant_rows.len(), Default::default());

        let global_tags = Arc::new(VehicleHistoryCurrentTagsIndex::build(all.iter().copied()));
        let unscoped_tags = Arc::new(VehicleHistoryCurrentTagsIndex::build(
            unscoped_rows.iter().copied(),
        ));
        let mut tags_by_tenant =
            FxHashMap::with_capacity_and_hasher(by_tenant_rows.len(), Default::default());

        let global_search = Arc::new(VehicleHistorySearchIndex::build(all.iter().copied()));
        let unscoped_search = Arc::new(VehicleHistorySearchIndex::build(
            unscoped_rows.iter().copied(),
        ));
        let mut search_by_tenant =
            FxHashMap::with_capacity_and_hasher(by_tenant_rows.len(), Default::default());

        for (slug, mut rows) in by_tenant_rows {
            rows.extend(unscoped_rows.iter().copied());
            latest_by_tenant.insert(
                slug.clone(),
                Arc::new(VehicleHistoryLatestNumberIndex::build(rows.iter().copied())),
            );
            tags_by_tenant.insert(
                slug.clone(),
                Arc::new(VehicleHistoryCurrentTagsIndex::build(rows.iter().copied())),
            );
            search_by_tenant.insert(
                slug,
                Arc::new(VehicleHistorySearchIndex::build(rows.iter().copied())),
            );
        }

        (
            global_latest,
            unscoped_latest,
            latest_by_tenant,
            global_tags,
            unscoped_tags,
            tags_by_tenant,
            global_search,
            unscoped_search,
            search_by_tenant,
        )
    }

    pub fn build_settings_only<'a, I>(
        settings: I,
    ) -> (FxHashMap<String, Arc<AppSettings>>, Arc<AppSettings>)
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let (std_map, default_s) = build_tenant_settings_map(settings);
        let fx_map = std_map.into_iter().collect();
        (fx_map, default_s)
    }

    pub fn sort_settings_for_fiscal_year<'a>(
        settings: &[&'a DatabaseResource],
    ) -> Vec<&'a DatabaseResource> {
        let mut sorted: Vec<&'a DatabaseResource> = settings.to_vec();
        sorted.sort_by(|a, b| {
            let ka = (
                a.inner_content
                    .as_ref()
                    .is_some_and(is_structured_setting_object),
                a.id.unwrap_or(0),
            );
            let kb = (
                b.inner_content
                    .as_ref()
                    .is_some_and(is_structured_setting_object),
                b.id.unwrap_or(0),
            );
            kb.cmp(&ka)
        });
        sorted
    }

    pub fn build_tenant_fiscal_year_indexes(
        settings: &[&DatabaseResource],
        rules: &[&DatabaseResource],
    ) -> (
        FxHashMap<String, PrecomputedActiveFiscalYear>,
        Option<PrecomputedActiveFiscalYear>,
        PrecomputedActiveFiscalYear,
        FxHashMap<String, Arc<FiscalYearConfig>>,
        Arc<FiscalYearConfig>,
    ) {
        let sorted_settings = Self::sort_settings_for_fiscal_year(settings);
        let mut sorted_rules: Vec<&DatabaseResource> = rules.to_vec();
        sorted_rules.sort_by_key(|r| r.id.unwrap_or(0));

        let mut unscoped_settings: Vec<&DatabaseResource> = Vec::new();
        let mut by_tenant_settings: FxHashMap<String, Vec<&DatabaseResource>> = FxHashMap::default();
        for &res in &sorted_settings {
            if let Some(sb) = extract_sangh_branch_from_resource(res) {
                for tok in split_sangh_branches(&sb) {
                    let slug = normalize_tenant_slug(&tok);
                    if !slug.is_empty() {
                        by_tenant_settings.entry(slug).or_default().push(res);
                    }
                }
            } else {
                unscoped_settings.push(res);
            }
        }

        let mut unscoped_rules: Vec<&DatabaseResource> = Vec::new();
        let mut by_tenant_rules: FxHashMap<String, Vec<&DatabaseResource>> = FxHashMap::default();
        for &rule in &sorted_rules {
            if let Some(sb) = extract_sangh_branch_from_resource(rule) {
                for tok in split_sangh_branches(&sb) {
                    let slug = normalize_tenant_slug(&tok);
                    if !slug.is_empty() {
                        by_tenant_rules.entry(slug).or_default().push(rule);
                    }
                }
            } else {
                unscoped_rules.push(rule);
            }
        }

        let unscoped_active_fy =
            extract_active_fiscal_year_from_resources(unscoped_settings.iter().copied())
                .map(|(y, _)| PrecomputedActiveFiscalYear::from_start_year(y));

        let default_active_fy = unscoped_active_fy.clone().unwrap_or_default();

        let mut unscoped_cfg = FiscalYearConfig::from_settings(&unscoped_settings);
        unscoped_cfg.apply_billing_rules(&unscoped_rules);
        let unscoped_fy_config = Arc::new(unscoped_cfg);

        let mut all_slugs: FxHashSet<String> = FxHashSet::with_capacity_and_hasher(
            by_tenant_settings.len() + by_tenant_rules.len(),
            Default::default(),
        );
        all_slugs.extend(by_tenant_settings.keys().cloned());
        all_slugs.extend(by_tenant_rules.keys().cloned());

        let mut active_fy_by_tenant =
            FxHashMap::with_capacity_and_hasher(by_tenant_settings.len(), Default::default());
        let mut fy_config_by_tenant =
            FxHashMap::with_capacity_and_hasher(all_slugs.len(), Default::default());

        for slug in all_slugs {
            let t_settings = by_tenant_settings.get(&slug);
            if let Some(rows) = t_settings {
                if let Some((y, _)) = extract_active_fiscal_year_from_resources(rows.iter().copied()) {
                    active_fy_by_tenant.insert(
                        slug.clone(),
                        PrecomputedActiveFiscalYear::from_start_year(y),
                    );
                }
            }

            let mut combined_settings: Vec<&DatabaseResource> = Vec::with_capacity(
                t_settings.map_or(0, Vec::len) + unscoped_settings.len(),
            );
            if let Some(rows) = t_settings {
                combined_settings.extend(rows.iter().copied());
            }
            combined_settings.extend(unscoped_settings.iter().copied());

            let t_rules = by_tenant_rules.get(&slug);
            let mut combined_rules: Vec<&DatabaseResource> = Vec::with_capacity(
                t_rules.map_or(0, Vec::len) + unscoped_rules.len(),
            );
            if let Some(rows) = t_rules {
                combined_rules.extend(rows.iter().copied());
            }
            combined_rules.extend(unscoped_rules.iter().copied());

            let mut cfg = FiscalYearConfig::from_settings(&combined_settings);
            cfg.apply_billing_rules(&combined_rules);
            fy_config_by_tenant.insert(slug, Arc::new(cfg));
        }

        (
            active_fy_by_tenant,
            unscoped_active_fy,
            default_active_fy,
            fy_config_by_tenant,
            unscoped_fy_config,
        )
    }

    pub fn active_fy_for_branch(&self, branch: Option<&str>) -> PrecomputedActiveFiscalYear {
        let Some(b) = branch.map(str::trim).filter(|s| !s.is_empty()) else {
            return self.default_active_fy.clone();
        };
        for tok in split_sangh_branches(b) {
            let slug = normalize_tenant_slug(&tok);
            if !slug.is_empty() {
                if let Some(fy) = self.active_fy_by_tenant.get(&slug) {
                    return fy.clone();
                }
            }
        }
        self.unscoped_active_fy.clone().unwrap_or_default()
    }

    pub fn active_fy_for_tenant(&self, ctx: &TenantContext) -> PrecomputedActiveFiscalYear {
        if ctx.is_unrestricted_all_branches() {
            return self.default_active_fy.clone();
        }
        self.active_fy_for_branch(ctx.sangh_branch())
    }

    pub fn fy_config_for_tenant(&self, ctx: &TenantContext) -> FiscalYearConfig {
        if ctx.is_unrestricted_all_branches() {
            return self.fy_config.clone();
        }
        if let Some(branch) = ctx.sangh_branch() {
            for tok in split_sangh_branches(branch) {
                let slug = normalize_tenant_slug(&tok);
                if !slug.is_empty() {
                    if let Some(cfg) = self.fy_config_by_tenant.get(&slug) {
                        return (**cfg).clone();
                    }
                }
            }
        }
        (*self.unscoped_fy_config).clone()
    }

    pub fn history_latest_for_tenant(
        &self,
        tenant_slug: Option<&str>,
    ) -> &VehicleHistoryLatestNumberIndex {
        if let Some(raw) = tenant_slug.map(str::trim).filter(|s| !s.is_empty()) {
            let tokens = split_sangh_branches(raw);
            if tokens.len() > 1 {
                return &self.history_latest_number;
            }
            let slug = normalize_tenant_slug(tokens.first().map(String::as_str).unwrap_or(raw));
            if !slug.is_empty() {
                return self
                    .history_latest_by_tenant
                    .get(&slug)
                    .unwrap_or(&self.history_latest_unscoped);
            }
        }
        &self.history_latest_number
    }

    pub fn history_tags_for_tenant(
        &self,
        tenant_slug: Option<&str>,
    ) -> &VehicleHistoryCurrentTagsIndex {
        if let Some(raw) = tenant_slug.map(str::trim).filter(|s| !s.is_empty()) {
            let tokens = split_sangh_branches(raw);
            if tokens.len() > 1 {
                return &self.history_current_tags;
            }
            let slug = normalize_tenant_slug(tokens.first().map(String::as_str).unwrap_or(raw));
            if !slug.is_empty() {
                return self
                    .history_current_tags_by_tenant
                    .get(&slug)
                    .unwrap_or(&self.history_current_tags_unscoped);
            }
        }
        &self.history_current_tags
    }

    pub fn history_search_for_tenant(&self, ctx: &TenantContext) -> &VehicleHistorySearchIndex {
        if ctx.is_unrestricted_all_branches() {
            return &self.history_search_index;
        }
        if let Some(branch) = ctx.sangh_branch() {
            let tokens = split_sangh_branches(branch);
            if tokens.len() == 1 {
                let slug = normalize_tenant_slug(&tokens[0]);
                if !slug.is_empty() {
                    return self
                        .history_search_by_tenant
                        .get(&slug)
                        .unwrap_or(&self.history_search_unscoped);
                }
            }
        }
        &self.history_search_index
    }

    pub fn settings_for_tenant(&self, ctx: &TenantContext) -> Arc<AppSettings> {
        if ctx.is_unrestricted_all_branches() {
            return Arc::clone(&self.default_settings);
        }
        if let Some(branch) = ctx.sangh_branch() {
            for tok in split_sangh_branches(branch) {
                let slug = normalize_tenant_slug(&tok);
                if let Some(s) = self.settings_by_tenant.get(&slug) {
                    return Arc::clone(s);
                }
            }
        }
        Arc::new(AppSettings::default())
    }

    pub fn resolve_canonical_vehicle_types(
        &self,
        tenant_slug: Option<&str>,
        raw_tqms_type: &str,
    ) -> (String, String) {
        self.category_lookup
            .resolve_canonical_vehicle_types(tenant_slug, raw_tqms_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use narayani_core::ResourceName;
    use serde_json::json;

    fn make_vehicle(id: i32, inner: Value, sangh_branch: Option<&str>) -> DatabaseResource {
        DatabaseResource {
            id: Some(id),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(inner),
            external_content: None,
            sangh_branch: sangh_branch.map(String::from),
        }
    }

    #[test]
    fn test_is_placeholder_other_owner_exact_only() {
        for real_name in [
            "Luitel Brothers Dhuwani",
            "Mothers Transport",
            "Other Transport Pvt Ltd",
            "Brotherhood Cargo",
            "Another Logistics",
            "Unknowns Trading",
            "अन्य यातायात",
        ] {
            assert!(
                !is_placeholder_other_owner(real_name),
                "real owner should NOT be placeholder: {real_name}"
            );
        }

        for placeholder in [
            "",
            "   ",
            "other",
            "Other",
            "OTHERS",
            "  others  ",
            "non-registered",
            "Non Registered",
            "unregistered",
            "unknown",
            "n/a",
            "NA",
            "none",
            "अन्य",
            " अन्य ",
            "गैर दर्ता",
            "दर्ता नभएको",
        ] {
            assert!(
                is_placeholder_other_owner(placeholder),
                "placeholder should be flagged: {placeholder:?}"
            );
        }
    }

    #[test]
    fn test_projected_vehicle_tqms_registration_and_placeholder_flags() {
        let valid = make_vehicle(
            1,
            json!({
                "VehicleId": "1001",
                "VehicleNumber": "BA-01-PA-1234",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Luitel Brothers Dhuwani", "Phone": "9800000001", "SanghBranch": "Tenant A" }]
            }),
            Some("Tenant A"),
        );
        let pv_valid = ProjectedVehicle::from_resource(&valid).expect("projected");
        assert!(pv_valid.has_tqms_registration);
        assert!(!pv_valid.is_placeholder_other);

        let mothers = make_vehicle(
            2,
            json!({
                "VehicleId": "1002",
                "VehicleNumber": "NA-02-KHA-5678",
                "status": "ACTIVE",
                "Owners": [{ "Name": "Mothers Transport", "SanghBranch": "Tenant A" }]
            }),
            Some("Tenant A"),
        );
        let pv_mothers = ProjectedVehicle::from_resource(&mothers).expect("projected");
        assert!(pv_mothers.has_tqms_registration);
        assert!(!pv_mothers.is_placeholder_other);

        // Neither Registration.Status nor explicit status -> has_tqms_registration == false
        let no_status = make_vehicle(
            3,
            json!({
                "VehicleId": "1003",
                "VehicleNumber": "BA-01-PA-9999",
                "Owners": [{ "Name": "Real Owner", "SanghBranch": "Tenant A" }]
            }),
            Some("Tenant A"),
        );
        assert!(!ProjectedVehicle::from_resource(&no_status).unwrap().has_tqms_registration);

        // Explicit status without Registration.Status and without real VehicleId -> false
        let synthetic_id = make_vehicle(
            4,
            json!({
                "VehicleNumber": "BA-01-PA-4444",
                "status": "ACTIVE",
                "Owners": [{ "Name": "Real Owner", "SanghBranch": "Tenant A" }]
            }),
            Some("Tenant A"),
        );
        assert!(!ProjectedVehicle::from_resource(&synthetic_id).unwrap().has_tqms_registration);

        // UNREGISTERED / NON_REGISTERED / DEREGISTERED -> false
        for st in ["UNREGISTERED", "NON_REGISTERED", "DEREGISTERED"] {
            let v = make_vehicle(
                5,
                json!({
                    "VehicleId": "1005",
                    "VehicleNumber": "BA-01-PA-5555",
                    "Registration": { "Status": st },
                    "Owners": [{ "Name": "Real Owner", "SanghBranch": "Tenant A" }]
                }),
                Some("Tenant A"),
            );
            assert!(
                !ProjectedVehicle::from_resource(&v).unwrap().has_tqms_registration,
                "status {st} should set has_tqms_registration=false"
            );
        }

        // Placeholder owner or missing/placeholder branch or empty owners -> is_placeholder_other == true
        let others_owner = make_vehicle(
            6,
            json!({
                "VehicleId": "1006",
                "VehicleNumber": "BA-01-PA-6666",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Others", "SanghBranch": "Tenant A" }]
            }),
            Some("Tenant A"),
        );
        assert!(ProjectedVehicle::from_resource(&others_owner).unwrap().is_placeholder_other);

        let nepali_owner = make_vehicle(
            7,
            json!({
                "VehicleId": "1007",
                "VehicleNumber": "BA-01-PA-7777",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "गैर दर्ता", "SanghBranch": "Tenant A" }]
            }),
            Some("Tenant A"),
        );
        assert!(ProjectedVehicle::from_resource(&nepali_owner).unwrap().is_placeholder_other);

        let empty_owners = make_vehicle(
            8,
            json!({
                "VehicleId": "1008",
                "VehicleNumber": "BA-01-PA-8888",
                "Registration": { "Status": "ACTIVE" }
            }),
            Some("Tenant A"),
        );
        assert!(ProjectedVehicle::from_resource(&empty_owners).unwrap().is_placeholder_other);

        let missing_branch = make_vehicle(
            9,
            json!({
                "VehicleId": "1009",
                "VehicleNumber": "BA-01-PA-1111",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Real Owner" }]
            }),
            None,
        );
        assert!(!ProjectedVehicle::from_resource(&missing_branch).unwrap().is_placeholder_other);

        let synthetic_missing_branch = make_vehicle(
            11,
            json!({
                "VehicleNumber": "BA-01-PA-3333",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Real Owner" }]
            }),
            None,
        );
        assert!(
            ProjectedVehicle::from_resource(&synthetic_missing_branch)
                .unwrap()
                .is_placeholder_other
        );

        let placeholder_branch = make_vehicle(
            10,
            json!({
                "VehicleId": "1010",
                "VehicleNumber": "BA-01-PA-2222",
                "Registration": { "Status": "ACTIVE" },
                "Owners": [{ "Name": "Real Owner", "SanghBranch": "Other" }]
            }),
            Some("Other"),
        );
        assert!(ProjectedVehicle::from_resource(&placeholder_branch).unwrap().is_placeholder_other);
    }

    #[test]
    fn test_compact_vehicle_size_and_effective_permission_index() {
        let compact_v = std::mem::size_of::<CompactProjectedVehicle>();
        let full_v = std::mem::size_of::<ProjectedVehicle>();
        let compact_o = std::mem::size_of::<CompactProjectedOwner>();
        let full_o = std::mem::size_of::<ProjectedOwner>();
        println!(
            "[SIZE_OF] ProjectedVehicle={full_v} CompactProjectedVehicle={compact_v} ProjectedOwner={full_o} CompactProjectedOwner={compact_o} VehicleFlags={}",
            std::mem::size_of::<VehicleFlags>()
        );
        assert!(compact_v < full_v);
        assert!(compact_o < full_o);
        assert_eq!(std::mem::size_of::<VehicleFlags>(), 2);

        let mut role_policies = FxHashMap::default();
        let mut allow = std::collections::BTreeMap::new();
        allow.insert("BillResource".to_string(), vec!["READ".to_string()]);
        role_policies.insert(
            ("tenant-a".to_string(), "cashier".to_string()),
            RolePermissionResource {
                id: Some(1),
                resource_name: ResourceName::PermissionResource,
                inner_content: narayani_auth::RolePermissionPolicy {
                    schema_version: "1.0".to_string(),
                    tenant_id: "tenant-a".to_string(),
                    role: "Cashier".to_string(),
                    status: "ACTIVE".to_string(),
                    branch_scope: Some("OWN_BRANCH".to_string()),
                    branch_ids: Vec::new(),
                    allow,
                    deny: std::collections::BTreeMap::new(),
                    require_audit: Vec::new(),
                    created_by: None,
                    updated_by: None,
                },
                external_content: None,
            },
        );
        let user_dir = UserDirectory::from_resources(
            vec![DatabaseResource {
                id: Some(7),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "email": "c@tenant-a.com",
                    "role": "Cashier",
                    "branchId": "3",
                    "sanghBranch": "Tenant A"
                })),
                external_content: None,
                sangh_branch: Some("Tenant A".to_string()),
            }],
            1,
        );
        let idx = EffectivePermissionIndex::build(
            true,
            10,
            &role_policies,
            &FxHashMap::default(),
            &user_dir,
        );
        assert!(idx.has_v1_for_tenant("Tenant A"));
        assert!(!idx.has_v1_for_tenant("Tenant B"));
        let eff1 = idx
            .resolve_effective_policy("Tenant A", Some(7), "Cashier", Some("3"))
            .unwrap();
        let eff2 = idx
            .resolve_effective_policy("tenant-a", Some(7), "Cashier", Some("3"))
            .unwrap();
        assert!(Arc::ptr_eq(&eff1, &eff2));
        assert_eq!(eff1.branch_ids, vec!["3".to_string()]);
    }

    #[test]
    fn test_billing_rule_index_and_resource_version_epoch() {
        let r1 = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({ "feeHeadId": "10", "sanghBranch": "Tenant A" })),
            external_content: None,
            sangh_branch: Some("Tenant A".to_string()),
        };
        let r_unscoped = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({ "feeHeadId": "20" })),
            external_content: None,
            sangh_branch: None,
        };
        let r_non_ascii = DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(json!({ "feeHeadId": "30", "sanghBranch": "चितवन" })),
            external_content: None,
            sangh_branch: Some("चितवन".to_string()),
        };
        let bri = BillingRuleIndex::build([&r1, &r_unscoped, &r_non_ascii]);
        assert_eq!(bri.rules_for_tenant(&TenantContext::tenant("Tenant A")).len(), 1);
        assert_eq!(bri.rules_for_tenant(&TenantContext::tenant("Tenant B")).len(), 0);
        assert_eq!(
            bri.rules_for_tenant(&TenantContext::tenant("loadboard"))
                .len(),
            0
        );
        let non_ascii_rules = bri.rules_for_tenant(&TenantContext::tenant("चितवन"));
        assert_eq!(non_ascii_rules.len(), 1);
        assert_eq!(non_ascii_rules[0].id, Some(11));
        assert_eq!(bri.rules_for_tenant(&TenantContext::SuperAdmin).len(), 3);
        assert_eq!(bri.rules_for_tenant(&TenantContext::AllBranches).len(), 3);
        assert_eq!(
            bri.rules_for_tenant(&TenantContext::AllBranchesScoped("चितवन".to_string()))
                .len(),
            1
        );

        let mut epoch = ResourceVersionEpoch::default();
        epoch.set_version(ResourceName::BillResource, 5);
        epoch.set_version(ResourceName::VehicleResource, 9);
        assert_eq!(epoch.version(ResourceName::BillResource), 5);
        assert_eq!(
            epoch.resources_version_fingerprint(&[
                ResourceName::BillResource,
                ResourceName::VehicleResource,
            ]),
            "5,9"
        );
    }
}
