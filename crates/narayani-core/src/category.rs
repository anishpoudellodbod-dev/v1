use crate::normalize_key;
use crate::resource::DatabaseResource;
use crate::tenant::{extract_sangh_branch_from_resource, normalize_tenant_slug};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CanonicalCategory {
    pub id: i32,
    pub name: String,
    pub code: String,
    pub sangh_branch: Option<String>,
}

/// Deterministic, tenant-scoped category resolver built from `VehicleCategoryResource` rows
/// ordered by `id ASC` so `HashMap` iteration order never alters category mapping.
#[derive(Debug, Clone, Default)]
pub struct VehicleCategoryLookup {
    by_tenant: FxHashMap<String, FxHashMap<String, CanonicalCategory>>,
    global: FxHashMap<String, CanonicalCategory>,
    ordered_by_tenant: FxHashMap<String, Vec<String>>,
    ordered_global: Vec<String>,
}

fn push_unique_ordered(list: &mut Vec<String>, name: &str) {
    if !list.iter().any(|existing| existing == name) {
        list.push(name.to_string());
    }
}

fn extract_str_opt(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

impl VehicleCategoryLookup {
    pub fn build<'a, I>(resources: I) -> Self
    where
        I: IntoIterator<Item = &'a DatabaseResource>,
    {
        let mut sorted: Vec<&DatabaseResource> = resources.into_iter().collect();
        sorted.sort_by_key(|r| r.id.unwrap_or(i32::MAX));

        let mut lookup = Self::default();
        for res in sorted {
            let Some(inner) = res.inner_content.as_ref() else {
                continue;
            };
            let cat_name = extract_str_opt(inner.get("category_name"))
                .or_else(|| extract_str_opt(inner.get("category")))
                .or_else(|| extract_str_opt(inner.get("name")))
                .or_else(|| extract_str_opt(inner.get("categoryName")))
                .or_else(|| extract_str_opt(inner.get("title")))
                .or_else(|| extract_str_opt(inner.get("vehicleType")))
                .or_else(|| extract_str_opt(inner.get("vehicle_type")));
            let Some(cat_name) = cat_name else {
                continue;
            };
            let code = extract_str_opt(inner.get("code"))
                .or_else(|| extract_str_opt(inner.get("Code")))
                .unwrap_or_default();
            let branch = extract_sangh_branch_from_resource(res);
            let canonical = CanonicalCategory {
                id: res.id.unwrap_or(0),
                name: cat_name.clone(),
                code: code.clone(),
                sangh_branch: branch.clone(),
            };

            let mut keys: Vec<String> = Vec::new();
            let push_key = |keys: &mut Vec<String>, raw: &str| {
                let norm = normalize_key(raw);
                if !norm.is_empty() {
                    keys.push(norm);
                }
            };

            push_key(&mut keys, &cat_name);
            if !code.is_empty() {
                push_key(&mut keys, &code);
            }
            if let Some(vt) = inner
                .get("vehicleType")
                .or_else(|| inner.get("vehicle_type"))
                .and_then(Value::as_str)
            {
                push_key(&mut keys, vt);
            }
            for arr_key in ["vehicleTypes", "vehicle_types"] {
                if let Some(arr) = inner.get(arr_key).and_then(Value::as_array) {
                    for item in arr {
                        match item {
                            Value::String(vt) => push_key(&mut keys, vt),
                            Value::Object(map) => {
                                if let Some(vt) = extract_str_opt(map.get("name"))
                                    .or_else(|| extract_str_opt(map.get("title")))
                                {
                                    push_key(&mut keys, &vt);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }

            for k in &keys {
                lookup
                    .global
                    .entry(k.clone())
                    .or_insert_with(|| canonical.clone());
            }
            push_unique_ordered(&mut lookup.ordered_global, &cat_name);

            if let Some(ref b) = branch {
                for tok in crate::tenant::split_sangh_branches(b) {
                    let tslug = normalize_tenant_slug(&tok);
                    if tslug.is_empty() {
                        continue;
                    }
                    let tenant_map = lookup.by_tenant.entry(tslug.clone()).or_default();
                    for k in &keys {
                        tenant_map
                            .entry(k.clone())
                            .or_insert_with(|| canonical.clone());
                    }
                    let ordered = lookup.ordered_by_tenant.entry(tslug).or_default();
                    push_unique_ordered(ordered, &cat_name);
                }
            }
        }

        lookup
    }

    /// Resolves canonical `VehicleCategoryResource` for a tenant (never silently leaking another tenant's map).
    pub fn resolve_for_tenant(
        &self,
        tenant_slug: Option<&str>,
        raw_vehicle_type: &str,
    ) -> Option<&CanonicalCategory> {
        let key = normalize_key(raw_vehicle_type);
        if key.is_empty() {
            return None;
        }
        if let Some(slug) = tenant_slug.map(normalize_tenant_slug).filter(|s| !s.is_empty()) {
            if let Some(tenant_map) = self.by_tenant.get(&slug) {
                if let Some(cat) = tenant_map.get(&key) {
                    return Some(cat);
                }
            }
            // Fall back only to unscoped global entries (where sangh_branch is None)
            if let Some(cat) = self.global.get(&key) {
                if cat.sangh_branch.is_none() {
                    return Some(cat);
                }
            }
            return None;
        }
        self.global.get(&key)
    }

    /// Returns `(billingCategory, tqmsVehicleType)` using A1 additive contract rules.
    pub fn resolve_canonical_vehicle_types(
        &self,
        tenant_slug: Option<&str>,
        raw_tqms_type: &str,
    ) -> (String, String) {
        let tqms = raw_tqms_type.trim().to_string();
        if tqms.is_empty() {
            return (String::new(), String::new());
        }
        let billing_category = self
            .resolve_for_tenant(tenant_slug, &tqms)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| tqms.clone());
        (billing_category, tqms)
    }

    pub fn ordered_categories_for_tenant(&self, tenant_slug: Option<&str>) -> Vec<String> {
        if let Some(slug) = tenant_slug.map(normalize_tenant_slug).filter(|s| !s.is_empty()) {
            let mut out = self
                .ordered_by_tenant
                .get(&slug)
                .cloned()
                .unwrap_or_default();
            for name in &self.ordered_global {
                let norm = normalize_key(name);
                if self
                    .global
                    .get(&norm)
                    .is_some_and(|cat| cat.sangh_branch.is_none())
                {
                    push_unique_ordered(&mut out, name);
                }
            }
            return out;
        }
        self.ordered_global.clone()
    }

    pub fn flat_map_for_tenant(&self, tenant_slug: Option<&str>) -> HashMap<Box<str>, String> {
        let mut out = HashMap::new();
        for (k, cat) in &self.global {
            if tenant_slug.is_none() || cat.sangh_branch.is_none() {
                out.insert(k.as_str().into(), cat.name.clone());
            }
        }
        if let Some(slug) = tenant_slug.map(normalize_tenant_slug).filter(|s| !s.is_empty()) {
            if let Some(tmap) = self.by_tenant.get(&slug) {
                for (k, cat) in tmap {
                    out.insert(k.as_str().into(), cat.name.clone());
                }
            }
        }
        out
    }
}
