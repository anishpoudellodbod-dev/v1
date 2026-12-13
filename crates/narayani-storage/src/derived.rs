use crate::report_index::ReportIndex;
use narayani_core::{
    extract_branch_code, extract_branch_name, extract_sangh_branch_from_resource,
    extract_setting_sangh_code, extract_user_sthaniya_branches, normalize_tenant_slug,
    split_sangh_branches, DatabaseResource, TenantContext, VehicleCategoryLookup,
};
use narayani_date::FiscalYearConfig;
use narayani_settings::{build_tenant_settings_map, AppSettings};
use narayani_vehicle_history::{
    VehicleAliasMap, VehicleHistoryCurrentTagsIndex, VehicleHistoryLatestNumberIndex,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, Default)]
pub struct UserDirectory {
    pub users: Vec<Arc<DatabaseResource>>,
    pub raw_vec: Arc<Vec<DatabaseResource>>,
    pub by_id: HashMap<i32, Arc<DatabaseResource>>,
    pub by_email_lower: HashMap<String, Arc<DatabaseResource>>,
    pub by_username_lower: HashMap<String, Arc<DatabaseResource>>,
    pub by_tenant_slug: HashMap<String, Vec<Arc<DatabaseResource>>>,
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
            by_id: HashMap::with_capacity(sorted.len()),
            by_email_lower: HashMap::with_capacity(sorted.len()),
            by_username_lower: HashMap::with_capacity(sorted.len()),
            by_tenant_slug: HashMap::new(),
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
            let mut seen_slugs: HashSet<String> = HashSet::new();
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

    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    pub fn find_user(&self, user_id: Option<i32>, sub: &str) -> Option<&Arc<DatabaseResource>> {
        if let Some(uid) = user_id {
            if let Some(u) = self.by_id.get(&uid) {
                return Some(u);
            }
        }
        let sub_lower = sub.trim().to_ascii_lowercase();
        if sub_lower.is_empty() {
            return None;
        }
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
    pub tenant_display_by_slug: HashMap<String, String>,
    pub branches_by_slug: HashMap<String, Vec<KnownBranchEntry>>,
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
    pub sangh_code_by_tenant: HashMap<String, String>,
    pub default_sangh_code: Option<String>,
    pub branch_code_by_tenant_and_branch: HashMap<(String, String), String>,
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
    pub by_tenant: HashMap<String, HashMap<String, Vec<i32>>>,
    pub global: HashMap<String, Vec<i32>>,
}

impl ValidBillCachePlateIndex {
    pub fn from_report_index(index: &ReportIndex) -> Self {
        let mut out = Self::default();
        for (&bill_id, proj) in &index.receipts {
            if matches!(
                proj.status.as_str(),
                "DELETED" | "AMENDED" | "ROLLED_BACK" | "CANCELLED" | "CANCELED" | "VOID"
            ) {
                continue;
            }
            let keys: Vec<String> = [
                (!proj.vehicle_number_norm.is_empty()).then(|| proj.vehicle_number_norm.clone()),
                (!proj.vehicle_id.is_empty()).then(|| proj.vehicle_id.to_ascii_lowercase()),
            ]
            .into_iter()
            .flatten()
            .collect();
            if keys.is_empty() {
                continue;
            }
            for k in &keys {
                out.global.entry(k.clone()).or_default().push(bill_id);
            }
            if !proj.sangh_branch.trim().is_empty() {
                for tok in split_sangh_branches(&proj.sangh_branch) {
                    let slug = normalize_tenant_slug(&tok);
                    if slug.is_empty() {
                        continue;
                    }
                    let tmap = out.by_tenant.entry(slug).or_default();
                    for k in &keys {
                        tmap.entry(k.clone()).or_default().push(bill_id);
                    }
                }
            }
        }
        out
    }
}

#[derive(Debug, Clone, Default)]
pub struct DerivedReadIndexes {
    pub fy_config: FiscalYearConfig,
    pub settings_by_tenant: HashMap<String, Arc<AppSettings>>,
    pub default_settings: Arc<AppSettings>,
    pub category_lookup: Arc<VehicleCategoryLookup>,
    pub user_directory: Arc<UserDirectory>,
    pub known_branches: Arc<KnownBranchesSet>,
    pub tenant_codes: Arc<TenantCodeRegistry>,
    pub vehicle_aliases: Arc<VehicleAliasMap>,
    pub history_latest_number: Arc<VehicleHistoryLatestNumberIndex>,
    pub history_latest_unscoped: Arc<VehicleHistoryLatestNumberIndex>,
    pub history_latest_by_tenant: HashMap<String, Arc<VehicleHistoryLatestNumberIndex>>,
    pub history_current_tags: Arc<VehicleHistoryCurrentTagsIndex>,
    pub history_current_tags_unscoped: Arc<VehicleHistoryCurrentTagsIndex>,
    pub history_current_tags_by_tenant: HashMap<String, Arc<VehicleHistoryCurrentTagsIndex>>,
    pub valid_bill_plates: Arc<ValidBillCachePlateIndex>,
}

impl DerivedReadIndexes {
    pub fn build_history_indexes<'a, I>(
        histories: I,
    ) -> (
        Arc<VehicleHistoryLatestNumberIndex>,
        Arc<VehicleHistoryLatestNumberIndex>,
        HashMap<String, Arc<VehicleHistoryLatestNumberIndex>>,
        Arc<VehicleHistoryCurrentTagsIndex>,
        Arc<VehicleHistoryCurrentTagsIndex>,
        HashMap<String, Arc<VehicleHistoryCurrentTagsIndex>>,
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

        let mut by_tenant_rows: HashMap<String, Vec<&DatabaseResource>> = HashMap::new();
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
        let mut latest_by_tenant = HashMap::with_capacity(by_tenant_rows.len());

        let global_tags = Arc::new(VehicleHistoryCurrentTagsIndex::build(all.iter().copied()));
        let unscoped_tags = Arc::new(VehicleHistoryCurrentTagsIndex::build(
            unscoped_rows.iter().copied(),
        ));
        let mut tags_by_tenant = HashMap::with_capacity(by_tenant_rows.len());

        for (slug, mut rows) in by_tenant_rows {
            rows.extend(unscoped_rows.iter().copied());
            latest_by_tenant.insert(
                slug.clone(),
                Arc::new(VehicleHistoryLatestNumberIndex::build(rows.iter().copied())),
            );
            tags_by_tenant.insert(
                slug,
                Arc::new(VehicleHistoryCurrentTagsIndex::build(rows.iter().copied())),
            );
        }

        (
            global_latest,
            unscoped_latest,
            latest_by_tenant,
            global_tags,
            unscoped_tags,
            tags_by_tenant,
        )
    }

    pub fn build_settings_only<'a, I>(
        settings: I,
    ) -> (HashMap<String, Arc<AppSettings>>, Arc<AppSettings>)
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        build_tenant_settings_map(settings)
    }

    pub fn history_latest_for_tenant(
        &self,
        tenant_slug: Option<&str>,
    ) -> &VehicleHistoryLatestNumberIndex {
        if let Some(slug) = tenant_slug.map(normalize_tenant_slug).filter(|s| !s.is_empty()) {
            return self
                .history_latest_by_tenant
                .get(&slug)
                .unwrap_or(&self.history_latest_unscoped);
        }
        &self.history_latest_number
    }

    pub fn history_tags_for_tenant(
        &self,
        tenant_slug: Option<&str>,
    ) -> &VehicleHistoryCurrentTagsIndex {
        if let Some(slug) = tenant_slug.map(normalize_tenant_slug).filter(|s| !s.is_empty()) {
            return self
                .history_current_tags_by_tenant
                .get(&slug)
                .unwrap_or(&self.history_current_tags_unscoped);
        }
        &self.history_current_tags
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
