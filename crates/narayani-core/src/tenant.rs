use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::resource::DatabaseResource;

/// Normalize a sanghBranch / tenant identifier into a canonical slug for case- and punctuation-insensitive matching.
pub fn normalize_tenant_slug(value: &str) -> String {
    let mut slug = String::with_capacity(value.len());
    let mut prev_dash = false;
    for ch in value.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !slug.is_empty() {
            slug.push('-');
            prev_dash = true;
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    slug
}

/// Streams canonical tenant slug bytes on the stack for zero-allocation slug equality checks.
struct SlugByteIter<'a> {
    chars: std::str::Chars<'a>,
    prev_dash: bool,
    emitted_any: bool,
    pending_alnum: Option<u8>,
}

impl<'a> SlugByteIter<'a> {
    fn new(raw: &'a str) -> Self {
        let mut trimmed = raw.trim();
        // Strip leading non-alphanumeric chars so trailing hyphens don't arise from leading noise,
        // and strip trailing non-alphanumeric chars so trailing hyphens never get emitted!
        trimmed = trimmed.trim_end_matches(|c: char| !c.is_ascii_alphanumeric());
        Self {
            chars: trimmed.chars(),
            prev_dash: false,
            emitted_any: false,
            pending_alnum: None,
        }
    }
}

impl Iterator for SlugByteIter<'_> {
    type Item = u8;

    fn next(&mut self) -> Option<u8> {
        if let Some(b) = self.pending_alnum.take() {
            self.prev_dash = false;
            self.emitted_any = true;
            return Some(b);
        }
        for ch in self.chars.by_ref() {
            if ch.is_ascii_alphanumeric() {
                let lower = ch.to_ascii_lowercase() as u8;
                if self.prev_dash {
                    self.pending_alnum = Some(lower);
                    self.prev_dash = false;
                    self.emitted_any = true;
                    return Some(b'-');
                }
                self.emitted_any = true;
                return Some(lower);
            } else if self.emitted_any && !self.prev_dash {
                self.prev_dash = true;
            }
        }
        None
    }
}

/// Zero-allocation comparison equivalent to `normalize_tenant_slug(a) == normalize_tenant_slug(b)`.
#[inline]
pub fn normalized_slug_eq(left: &str, right: &str) -> bool {
    let mut a = SlugByteIter::new(left);
    let mut b = SlugByteIter::new(right);
    let mut non_empty = false;
    loop {
        match (a.next(), b.next()) {
            (Some(ca), Some(cb)) => {
                if ca != cb {
                    return false;
                }
                non_empty = true;
            }
            (None, None) => return non_empty,
            _ => return false,
        }
    }
}

/// Compare two single sanghBranch tokens using trimmed case-insensitive match or normalized slug match.
#[inline]
pub fn sangh_branch_token_matches(left: &str, right: &str) -> bool {
    let left_trimmed = left.trim();
    let right_trimmed = right.trim();
    if left_trimmed.is_empty() || right_trimmed.is_empty() {
        return false;
    }
    if left_trimmed.eq_ignore_ascii_case(right_trimmed) {
        return true;
    }
    normalized_slug_eq(left_trimmed, right_trimmed)
}

/// Check whether `candidate_branch` matches any comma/semicolon/slash-separated entry in `allowed_branches`.
pub fn sangh_branch_list_matches(allowed_branches: &str, candidate_branch: &str) -> bool {
    let candidate = candidate_branch.trim();
    if candidate.is_empty() {
        return false;
    }
    allowed_branches
        .split([',', ';', '/'])
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .any(|token| sangh_branch_token_matches(token, candidate))
}

/// Parse a primary (first) sanghBranch from a potentially comma/semicolon/slash-separated list.
pub fn primary_sangh_branch(raw: &str) -> Option<String> {
    raw.split([',', ';', '/'])
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// Split a comma/semicolon/slash-separated sanghBranch string into trimmed, deduplicated branch names.
pub fn split_sangh_branches(raw: &str) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    for part in raw.split([',', ';', '/']) {
        let trimmed = part.trim();
        if !trimmed.is_empty()
            && !tokens
                .iter()
                .any(|existing| sangh_branch_token_matches(existing, trimmed))
        {
            tokens.push(trimmed.to_string());
        }
    }
    tokens
}

/// Extract `SanghBranch` values from an object (`SanghBranch`, `sanghBranch`, `sangh_branch`, `sthaniyaBranch`, `sthaniya_branch`, etc.).
fn collect_branch_tokens_from_obj(
    obj: &serde_json::Map<String, Value>,
    tokens: &mut Vec<String>,
) {
    for target_key in [
        "sanghbranch",
        "sangh_branch",
        "sthaniyabranch",
        "sthaniya_branch",
    ] {
        for (k, v) in obj {
            if k.eq_ignore_ascii_case(target_key) {
                if let Some(s) = v.as_str() {
                    for token in split_sangh_branches(s) {
                        if !tokens
                            .iter()
                            .any(|existing| sangh_branch_token_matches(existing, &token))
                        {
                            tokens.push(token);
                        }
                    }
                }
            }
        }
    }
}

/// Extract trimmed, deduplicated owner `SanghBranch` list (`Owners[*].SanghBranch` / `Owner.SanghBranch`).
pub fn extract_owner_sangh_branches_from_value(value: &Value) -> Vec<String> {
    let Some(obj) = value.as_object() else {
        return Vec::new();
    };
    let mut tokens = Vec::new();

    for (k, v) in obj {
        if k.eq_ignore_ascii_case("owners") {
            if let Some(arr) = v.as_array() {
                for owner in arr {
                    if let Some(owner_obj) = owner.as_object() {
                        collect_branch_tokens_from_obj(owner_obj, &mut tokens);
                    }
                }
            } else if let Some(owner_obj) = v.as_object() {
                collect_branch_tokens_from_obj(owner_obj, &mut tokens);
            }
        } else if k.eq_ignore_ascii_case("owner") {
            if let Some(owner_obj) = v.as_object() {
                collect_branch_tokens_from_obj(owner_obj, &mut tokens);
            }
        }
    }

    tokens
}

/// Extract trimmed, deduplicated owner `SanghBranch` (`Owners[*].SanghBranch` / `Owner.SanghBranch`).
pub fn extract_owner_sangh_branch_from_value(value: &Value) -> Option<String> {
    let tokens = extract_owner_sangh_branches_from_value(value);
    if tokens.is_empty() {
        None
    } else {
        Some(tokens.join(", "))
    }
}

/// Extract all distinct sangh branches for a payload, preferring `Owners[*].SanghBranch` when present and falling back to top-level / `data` / `integrations.tqms`.
pub fn extract_sangh_branches_from_value(value: &Value) -> Vec<String> {
    let owner_branches = extract_owner_sangh_branches_from_value(value);
    if !owner_branches.is_empty() {
        return owner_branches;
    }
    extract_direct_sangh_branch_from_value(value)
        .map(|direct| split_sangh_branches(&direct))
        .unwrap_or_default()
}

/// Extract direct sanghBranch from a JSON payload case-insensitively (`sanghBranch`, `SanghBranch`, `sangh_branch`, `sthaniyaBranch`, `SthaniyaBranch`, `sthaniya_branch`, or nested `data` / `integrations.tqms`), without looking into `Owners`.
pub fn extract_direct_sangh_branch_from_value(value: &Value) -> Option<String> {
    let obj = value.as_object()?;
    for exact_key in [
        "sanghBranch",
        "SanghBranch",
        "sangh_branch",
        "sthaniyaBranch",
        "SthaniyaBranch",
        "sthaniya_branch",
    ] {
        if let Some(s) = obj.get(exact_key).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    for (k, v) in obj {
        if k.eq_ignore_ascii_case("sanghbranch")
            || k.eq_ignore_ascii_case("sangh_branch")
            || k.eq_ignore_ascii_case("sthaniyabranch")
            || k.eq_ignore_ascii_case("sthaniya_branch")
        {
            if let Some(s) = v.as_str() {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    if let Some(nested) = obj.get("data") {
        if let Some(found) = extract_direct_sangh_branch_from_value(nested) {
            return Some(found);
        }
    }
    if let Some(tqms) = obj.get("integrations").and_then(|i| i.get("tqms")) {
        if let Some(found) = extract_direct_sangh_branch_from_value(tqms) {
            return Some(found);
        }
    }
    None
}

/// Extract sanghBranch from a JSON payload case-insensitively, preferring owner `SanghBranch` (`Owners[*].SanghBranch`) when present and falling back to top-level / `data` / `integrations.tqms`.
pub fn extract_sangh_branch_from_value(value: &Value) -> Option<String> {
    extract_owner_sangh_branch_from_value(value)
        .or_else(|| extract_direct_sangh_branch_from_value(value))
}

/// Remove stale case-variant top-level `sanghBranch` / `sangh_branch` keys and set `"sanghBranch"` to the given trimmed single branch.
pub fn set_single_sangh_branch_on_vehicle_value(value: &mut Value, branch: &str) {
    let trimmed = branch.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Some(obj) = value.as_object_mut() {
        let stale_keys: Vec<String> = obj
            .keys()
            .filter(|k| {
                k.eq_ignore_ascii_case("sanghbranch") || k.eq_ignore_ascii_case("sangh_branch")
            })
            .cloned()
            .collect();
        for k in stale_keys {
            obj.remove(&k);
        }
        obj.insert("sanghBranch".to_string(), Value::String(trimmed.to_string()));
    }
}

/// Synchronize top-level `sanghBranch` on a vehicle JSON object from its `Owners[*].SanghBranch`, removing stale case-variant `sanghBranch` / `sangh_branch` keys.
pub fn sync_vehicle_sangh_branch_from_owners(value: &mut Value) -> Option<String> {
    let branch = extract_owner_sangh_branch_from_value(value)?;
    set_single_sangh_branch_on_vehicle_value(value, &branch);
    Some(branch)
}

/// Extract sanghBranch from a `DatabaseResource`, preferring its top-level `sangh_branch` column and falling back to `inner_content` / `external_content`.
pub fn extract_sangh_branch_from_resource(resource: &DatabaseResource) -> Option<String> {
    if let Some(branch) = resource.sangh_branch.as_deref() {
        let trimmed = branch.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(inner) = resource.inner_content.as_ref() {
        if let Some(found) = extract_sangh_branch_from_value(inner) {
            return Some(found);
        }
    }
    if let Some(external) = resource.external_content.as_ref() {
        if let Some(found) = extract_sangh_branch_from_value(external) {
            return Some(found);
        }
    }
    None
}

/// Extract `DatabaseResource`'s deduplicated sorted `sangh_branch_slugs` for PG TEXT[] storage & GIN RLS.
pub fn extract_sangh_branch_slugs(resource: &DatabaseResource) -> Vec<String> {
    let Some(raw) = extract_sangh_branch_from_resource(resource) else {
        return Vec::new();
    };
    let mut slugs = Vec::new();
    for tok in split_sangh_branches(&raw) {
        let slug = normalize_tenant_slug(&tok);
        if !slug.is_empty() && !slugs.contains(&slug) {
            slugs.push(slug);
        }
    }
    slugs.sort();
    slugs
}

/// Canonical tenant header precedence (`X-Sangh-Branch` > `X-Tenant-Id`) shared by middleware and handlers.
pub fn resolve_tenant_header_pair(
    sangh_branch_header: Option<&str>,
    tenant_id_header: Option<&str>,
) -> Option<String> {
    sangh_branch_header
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| tenant_id_header.map(str::trim).filter(|s| !s.is_empty()))
        .map(String::from)
}

pub const ALL_BRANCHES_SENTINEL: &str = "all";

/// Returns `true` when a branch token denotes access to all `sthaniyaBranch`es.
pub fn is_all_branches_token(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed == "*"
        || trimmed.eq_ignore_ascii_case("all")
        || trimmed.eq_ignore_ascii_case("allbranches")
        || trimmed.eq_ignore_ascii_case("all_branches")
        || trimmed.eq_ignore_ascii_case("all-branches")
}

/// Returns `true` if `value` carries an `allBranches: true` flag or a branch field/array containing an all-branches sentinel.
pub fn value_has_all_branches(value: &Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    for (k, v) in obj {
        if (k.eq_ignore_ascii_case("allBranches") || k.eq_ignore_ascii_case("all_branches"))
            && v.as_bool() == Some(true)
        {
            return true;
        }
        if k.eq_ignore_ascii_case("sanghbranch")
            || k.eq_ignore_ascii_case("sangh_branch")
            || k.eq_ignore_ascii_case("sthaniyabranch")
            || k.eq_ignore_ascii_case("sthaniya_branch")
        {
            if let Some(s) = v.as_str() {
                if split_sangh_branches(s)
                    .iter()
                    .any(|tok| is_all_branches_token(tok))
                {
                    return true;
                }
            }
        }
        if k.eq_ignore_ascii_case("sthaniyaBranches")
            || k.eq_ignore_ascii_case("sthaniya_branches")
            || k.eq_ignore_ascii_case("sanghBranches")
            || k.eq_ignore_ascii_case("sangh_branches")
        {
            if let Some(arr) = v.as_array() {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        if split_sangh_branches(s)
                            .iter()
                            .any(|tok| is_all_branches_token(tok))
                        {
                            return true;
                        }
                    }
                }
            }
        }
    }
    false
}

/// Extract `(explicit_branches, all_branches)` from a `UserResource`.
pub fn extract_user_sthaniya_branches(resource: &DatabaseResource) -> (Vec<String>, bool) {
    let mut branches: Vec<String> = Vec::new();
    let mut all_branches = resource
        .inner_content
        .as_ref()
        .and_then(Value::as_object)
        .is_some_and(|obj| {
            obj.iter().any(|(k, v)| {
                (k.eq_ignore_ascii_case("allBranches") || k.eq_ignore_ascii_case("all_branches"))
                    && v.as_bool() == Some(true)
            })
        });

    let mut push_raw = |raw: &str| {
        for tok in split_sangh_branches(raw) {
            if is_all_branches_token(&tok) {
                all_branches = true;
            } else if !branches
                .iter()
                .any(|existing| sangh_branch_token_matches(existing, &tok))
            {
                branches.push(tok);
            }
        }
    };

    if let Some(obj) = resource.inner_content.as_ref().and_then(Value::as_object) {
        for arr_key in [
            "sthaniyabranches",
            "sthaniya_branches",
            "sanghbranches",
            "sangh_branches",
        ] {
            for (k, v) in obj {
                if k.eq_ignore_ascii_case(arr_key) {
                    if let Some(arr) = v.as_array() {
                        for item in arr {
                            if let Some(s) = item.as_str() {
                                push_raw(s);
                            }
                        }
                    } else if let Some(s) = v.as_str() {
                        push_raw(s);
                    }
                }
            }
        }

        for str_key in [
            "sanghbranch",
            "sangh_branch",
            "sthaniyabranch",
            "sthaniya_branch",
        ] {
            for (k, v) in obj {
                if k.eq_ignore_ascii_case(str_key) {
                    if let Some(s) = v.as_str() {
                        push_raw(s);
                    }
                }
            }
        }
    }

    if let Some(col_branch) = resource.sangh_branch.as_deref() {
        push_raw(col_branch);
    }

    (branches, all_branches)
}

/// Ensure a JSON object has `sanghBranch` set to `branch`.
pub fn set_sangh_branch_on_value(value: &mut Value, branch: &str) {
    let trimmed = branch.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            "sanghBranch".to_string(),
            Value::String(trimmed.to_string()),
        );
    }
}

/// Execution-level multi-tenancy context resolved from caller JWT claims / request.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TenantContext {
    /// Unrestricted platform-wide access (SuperAdmin without a branch filter).
    SuperAdmin,
    /// SuperAdmin filtered down to a specific sanghBranch view.
    SuperAdminScoped(String),
    /// Non-SuperAdmin user granted allBranches access across all sanghBranches.
    AllBranches,
    /// Non-SuperAdmin allBranches user narrowed to a specific sanghBranch view.
    AllBranchesScoped(String),
    /// Tenant-isolated caller strictly bound to their assigned sanghBranch (single or comma-separated).
    Tenant(String),
}

#[cold]
#[inline(never)]
fn forbidden_scoped_branch_err(requested: &str, scoped: &str) -> String {
    format!(
        "Forbidden: requested sanghBranch '{}' is outside your scoped branch '{}'. Contact an Admin or SuperAdmin for branch access support.",
        requested, scoped
    )
}

#[cold]
#[inline(never)]
fn forbidden_unassigned_tenant_err() -> String {
    "Forbidden: your account is not assigned to any sanghBranch tenant. Contact an Admin or SuperAdmin to assign your branch access.".to_string()
}

#[cold]
#[inline(never)]
fn forbidden_cross_tenant_write_err(requested: &str, allowed: &str) -> String {
    format!(
        "Forbidden: cannot write resource for sanghBranch '{}' from tenant '{}'. Switch branch or contact an Admin or SuperAdmin for multi-branch access support.",
        requested, allowed
    )
}

impl TenantContext {
    /// Construct a SuperAdmin context, optionally narrowed to a requested branch filter.
    #[inline]
    pub fn super_admin(branch_filter: Option<&str>) -> Self {
        match branch_filter
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_all_branches_token(s))
        {
            Some(branch) => Self::SuperAdminScoped(branch.to_string()),
            None => Self::SuperAdmin,
        }
    }

    /// Construct a non-SuperAdmin all-branches context, optionally narrowed to a requested branch filter.
    #[inline]
    pub fn all_branches(branch_filter: Option<&str>) -> Self {
        match branch_filter
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_all_branches_token(s))
        {
            Some(branch) => Self::AllBranchesScoped(branch.to_string()),
            None => Self::AllBranches,
        }
    }

    /// Construct a strict tenant-scoped context. An empty branch yields a deny-all tenant context.
    #[inline]
    pub fn tenant(sangh_branch: impl Into<String>) -> Self {
        Self::Tenant(sangh_branch.into().trim().to_string())
    }

    /// Returns true if the caller is a SuperAdmin (scoped or unscoped).
    #[inline]
    pub fn is_super_admin(&self) -> bool {
        matches!(self, Self::SuperAdmin | Self::SuperAdminScoped(_))
    }

    /// Returns true only when the caller has unrestricted platform SuperAdmin access.
    #[inline]
    pub fn is_unrestricted_super_admin(&self) -> bool {
        matches!(self, Self::SuperAdmin)
    }

    /// Returns true if the caller can access all sanghBranches (SuperAdmin or granted allBranches).
    #[inline]
    pub fn has_all_branches(&self) -> bool {
        matches!(
            self,
            Self::SuperAdmin
                | Self::SuperAdminScoped(_)
                | Self::AllBranches
                | Self::AllBranchesScoped(_)
        )
    }

    /// Returns true when the caller is currently viewing all branches without an active branch filter.
    #[inline]
    pub fn is_unrestricted_all_branches(&self) -> bool {
        matches!(self, Self::SuperAdmin | Self::AllBranches)
    }

    /// Returns the active sanghBranch filter/binding if one is set.
    #[inline]
    pub fn sangh_branch(&self) -> Option<&str> {
        match self {
            Self::SuperAdmin | Self::AllBranches => None,
            Self::SuperAdminScoped(branch)
            | Self::AllBranchesScoped(branch)
            | Self::Tenant(branch) => {
                let trimmed = branch.trim();
                (!trimmed.is_empty()).then_some(trimmed)
            }
        }
    }

    /// Value for PostgreSQL `app.is_super_admin` session GUC.
    #[inline]
    pub fn rls_is_super_admin_flag(&self) -> &'static str {
        if self.is_unrestricted_all_branches() {
            "true"
        } else {
            "false"
        }
    }

    /// Value for PostgreSQL `app.current_sangh_branch` session GUC.
    #[inline]
    pub fn rls_sangh_branch_setting(&self) -> &str {
        match self {
            Self::SuperAdmin | Self::AllBranches => "",
            Self::SuperAdminScoped(branch)
            | Self::AllBranchesScoped(branch)
            | Self::Tenant(branch) => branch.trim(),
        }
    }

    /// Comma-separated normalized tenant slugs for PG `app.current_sangh_branch_slugs` GIN RLS GUC.
    pub fn rls_sangh_branch_slugs_setting(&self) -> String {
        let raw = self.rls_sangh_branch_setting();
        if raw.is_empty() {
            return String::new();
        }
        let mut slugs = Vec::new();
        for tok in split_sangh_branches(raw) {
            let slug = normalize_tenant_slug(&tok);
            if !slug.is_empty() && !slugs.contains(&slug) {
                slugs.push(slug);
            }
        }
        slugs.join(",")
    }

    /// Determine whether a row tagged with `row_branch` is visible under this tenant context.
    #[inline]
    pub fn allows_branch(&self, row_branch: Option<&str>) -> bool {
        match self {
            Self::SuperAdmin | Self::AllBranches => true,
            Self::SuperAdminScoped(allowed)
            | Self::AllBranchesScoped(allowed)
            | Self::Tenant(allowed) => row_branch
                .map(str::trim)
                .filter(|b| !b.is_empty())
                .is_some_and(|b| sangh_branch_list_matches(allowed, b)),
        }
    }

    /// Determine whether a JSON value is visible under this tenant context.
    #[inline]
    pub fn allows_value(&self, value: &Value) -> bool {
        if self.is_unrestricted_all_branches() {
            return true;
        }
        extract_sangh_branches_from_value(value)
            .iter()
            .any(|b| self.allows_branch(Some(b)))
    }

    /// Determine whether a `DatabaseResource` is visible under this tenant context.
    #[inline]
    pub fn allows_resource(&self, resource: &DatabaseResource) -> bool {
        if self.is_unrestricted_all_branches() {
            return true;
        }
        if let Some(col_branch) = resource.sangh_branch.as_deref() {
            let trimmed = col_branch.trim();
            if !trimmed.is_empty() {
                return self.allows_branch_list(trimmed);
            }
        }
        let branch = extract_sangh_branch_from_resource(resource);
        branch
            .as_deref()
            .is_some_and(|b| self.allows_branch_list(b))
    }

    #[inline]
    pub fn allows_branch_list(&self, row_branches: &str) -> bool {
        match self {
            Self::SuperAdmin | Self::AllBranches => true,
            Self::SuperAdminScoped(allowed)
            | Self::AllBranchesScoped(allowed)
            | Self::Tenant(allowed) => row_branches
                .split([',', ';', '/'])
                .map(str::trim)
                .filter(|b| !b.is_empty())
                .any(|b| sangh_branch_list_matches(allowed, b)),
        }
    }

    /// Resolve and validate the `sangh_branch` to stamp on a write/create/update payload.
    /// Non-SuperAdmin callers cannot write to a different tenant's `sanghBranch`.
    pub fn resolve_write_branch(&self, requested: Option<&str>) -> Result<Option<String>, String> {
        let req = requested.map(str::trim).filter(|s| !s.is_empty());
        match self {
            Self::SuperAdmin | Self::AllBranches => Ok(req.map(|s| s.to_string())),
            Self::SuperAdminScoped(scoped) | Self::AllBranchesScoped(scoped) => match req {
                Some(r) if sangh_branch_list_matches(scoped, r) => Ok(Some(r.to_string())),
                Some(r) => Err(forbidden_scoped_branch_err(r, scoped)),
                None => Ok(primary_sangh_branch(scoped)),
            },
            Self::Tenant(allowed) => {
                if allowed.trim().is_empty() {
                    return Err(forbidden_unassigned_tenant_err());
                }
                match req {
                    Some(r) if sangh_branch_list_matches(allowed, r) => Ok(Some(r.to_string())),
                    Some(r) => Err(forbidden_cross_tenant_write_err(r, allowed)),
                    None => Ok(primary_sangh_branch(allowed)),
                }
            }
        }
    }

    /// Validate and stamp `sangh_branch` (column and `inner_content.sanghBranch`) onto a `DatabaseResource`.
    pub fn enforce_write_on_resource(
        &self,
        resource: &mut DatabaseResource,
    ) -> Result<Option<String>, String> {
        let requested = extract_sangh_branch_from_resource(resource);
        let resolved = self.resolve_write_branch(requested.as_deref())?;
        if let Some(ref branch) = resolved {
            resource.sangh_branch = Some(branch.clone());
            if let Some(inner) = resource.inner_content.as_mut() {
                set_sangh_branch_on_value(inner, branch);
            }
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resource::ResourceName;
    use serde_json::json;

    #[test]
    fn test_normalize_tenant_slug_and_matching() {
        assert_eq!(
            normalize_tenant_slug("Narayani Transport Sangh"),
            "narayani-transport-sangh"
        );
        assert_eq!(
            normalize_tenant_slug("  narayani_transport/sangh  "),
            "narayani-transport-sangh"
        );
        assert!(sangh_branch_token_matches(
            "Narayani Transport Sangh",
            "narayani-transport-sangh"
        ));
        assert!(sangh_branch_list_matches(
            "Branch A, Branch B",
            "branch-b"
        ));
        assert!(!sangh_branch_list_matches("Branch A, Branch B", "Branch C"));
        assert!(!sangh_branch_list_matches("", "Branch A"));
    }

    #[test]
    fn test_tenant_context_allows_and_write_enforcement() {
        let super_admin = TenantContext::SuperAdmin;
        let tenant_a = TenantContext::tenant("Branch A");
        let tenant_b = TenantContext::tenant("Branch B");

        let mut res = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({ "vehicleNumber": "BA-1" })),
            external_content: None,
            sangh_branch: None,
        };

        assert!(super_admin.allows_resource(&res));
        assert!(!tenant_a.allows_resource(&res));

        let branch = tenant_a
            .enforce_write_on_resource(&mut res)
            .expect("tenant A should stamp branch");
        assert_eq!(branch.as_deref(), Some("Branch A"));
        assert_eq!(res.sangh_branch.as_deref(), Some("Branch A"));
        assert_eq!(
            res.inner_content.as_ref().unwrap()["sanghBranch"],
            json!("Branch A")
        );

        assert!(tenant_a.allows_resource(&res));
        assert!(!tenant_b.allows_resource(&res));
        assert!(super_admin.allows_resource(&res));

        let err = tenant_b.enforce_write_on_resource(&mut res).unwrap_err();
        assert!(err.contains("Forbidden"));
    }

    #[test]
    fn test_empty_tenant_denies_all() {
        let empty_tenant = TenantContext::tenant("   ");
        assert!(!empty_tenant.allows_branch(Some("Branch A")));
        assert!(!empty_tenant.allows_branch(None));
        assert!(empty_tenant.resolve_write_branch(None).is_err());
    }

    #[test]
    fn test_owner_sangh_branch_extraction_and_sync() {
        let mut vehicle = json!({
            "Owners": [
                {
                    "Name": "Rose  ggggg",
                    "OwnerId": 13004,
                    "SanghBranch": " One Truck Sthaniya"
                }
            ],
            "VehicleId": 29024,
            "sanghBranch": "Loadboard sthaniya",
            "SanghBranch": "Loadboard sthaniya"
        });

        assert_eq!(
            extract_owner_sangh_branch_from_value(&vehicle).as_deref(),
            Some("One Truck Sthaniya")
        );
        assert_eq!(
            extract_sangh_branch_from_value(&vehicle).as_deref(),
            Some("One Truck Sthaniya")
        );
        assert_eq!(
            extract_direct_sangh_branch_from_value(&vehicle).as_deref(),
            Some("Loadboard sthaniya")
        );

        let synced = sync_vehicle_sangh_branch_from_owners(&mut vehicle);
        assert_eq!(synced.as_deref(), Some("One Truck Sthaniya"));
        assert_eq!(vehicle["sanghBranch"], json!("One Truck Sthaniya"));
        assert!(vehicle.get("SanghBranch").is_none());

        let multi = json!({
            "Owners": [
                { "Name": "A", "SanghBranch": "  Branch A ; branch b  " },
                { "Name": "B", "SanghBranch": "branch-a, Branch C" }
            ]
        });
        assert_eq!(
            extract_owner_sangh_branch_from_value(&multi).as_deref(),
            Some("Branch A, branch b, Branch C")
        );

        let ownerless = json!({
            "Owners": [{ "Name": "No Branch Owner" }],
            "sanghBranch": "Fallback Branch"
        });
        assert_eq!(extract_owner_sangh_branch_from_value(&ownerless), None);
        assert_eq!(
            extract_sangh_branch_from_value(&ownerless).as_deref(),
            Some("Fallback Branch")
        );

        assert_eq!(
            split_sangh_branches("  Branch A , branch-a ; Branch B , "),
            vec!["Branch A".to_string(), "Branch B".to_string()]
        );
        assert_eq!(
            extract_owner_sangh_branches_from_value(&multi),
            vec![
                "Branch A".to_string(),
                "branch b".to_string(),
                "Branch C".to_string()
            ]
        );
        let mut fallback_multi = json!({
            "Owners": [{ "Name": "Owner Only" }],
            "SanghBranch": "One Truck Sthaniya, Loadboard sthaniya"
        });
        assert_eq!(
            extract_sangh_branches_from_value(&fallback_multi),
            vec![
                "One Truck Sthaniya".to_string(),
                "Loadboard sthaniya".to_string()
            ]
        );
        set_single_sangh_branch_on_vehicle_value(&mut fallback_multi, " One Truck Sthaniya ");
        assert_eq!(fallback_multi["sanghBranch"], json!("One Truck Sthaniya"));
        assert!(fallback_multi.get("SanghBranch").is_none());
    }

    #[test]
    fn test_all_branches_helpers_and_tenant_context() {
        assert!(is_all_branches_token("all"));
        assert!(is_all_branches_token(" allBranches "));
        assert!(is_all_branches_token("all_branches"));
        assert!(is_all_branches_token("all-branches"));
        assert!(is_all_branches_token("*"));
        assert!(!is_all_branches_token("Loadboard sthaniya"));

        let user_multi = DatabaseResource {
            id: Some(10),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "email": "u@test.com",
                "role": "Admin",
                "sthaniyaBranches": ["Branch A", "Branch B", "branch-a"],
                "sanghBranch": "Branch C"
            })),
            external_content: None,
            sangh_branch: Some("Branch B".to_string()),
        };
        let (branches, is_all) = extract_user_sthaniya_branches(&user_multi);
        assert!(!is_all);
        assert_eq!(branches, vec!["Branch A", "Branch B", "Branch C"]);

        let user_all = DatabaseResource {
            id: Some(11),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "email": "all@test.com",
                "role": "Admin",
                "allBranches": true,
                "sthaniyaBranches": ["Branch A", "all"],
                "sanghBranch": "all"
            })),
            external_content: None,
            sangh_branch: Some("all".to_string()),
        };
        let (all_explicit, is_all_2) = extract_user_sthaniya_branches(&user_all);
        assert!(is_all_2);
        assert_eq!(all_explicit, vec!["Branch A"]);

        let ctx_all = TenantContext::all_branches(None);
        assert!(!ctx_all.is_super_admin());
        assert!(!ctx_all.is_unrestricted_super_admin());
        assert!(ctx_all.has_all_branches());
        assert!(ctx_all.is_unrestricted_all_branches());
        assert_eq!(ctx_all.rls_is_super_admin_flag(), "true");
        assert_eq!(ctx_all.rls_sangh_branch_setting(), "");
        assert!(ctx_all.allows_branch(Some("Branch X")));
        assert_eq!(ctx_all.resolve_write_branch(Some("Branch X")), Ok(Some("Branch X".to_string())));

        let ctx_all_scoped = TenantContext::all_branches(Some("Branch B"));
        assert!(!ctx_all_scoped.is_super_admin());
        assert!(ctx_all_scoped.has_all_branches());
        assert!(!ctx_all_scoped.is_unrestricted_all_branches());
        assert_eq!(ctx_all_scoped.rls_is_super_admin_flag(), "false");
        assert!(ctx_all_scoped.allows_branch(Some("Branch B")));
        assert!(!ctx_all_scoped.allows_branch(Some("Branch A")));
        assert!(ctx_all_scoped.resolve_write_branch(Some("Branch A")).is_err());

        assert_eq!(TenantContext::super_admin(Some("all")), TenantContext::SuperAdmin);
        assert_eq!(TenantContext::all_branches(Some("allBranches")), TenantContext::AllBranches);

        let multi_branch_vehicle = json!({
            "VehicleId": 36141,
            "Owners": [{ "Name": "bhandari nabina", "SanghBranch": " One Truck Sthaniya, Loadboard sthaniya" }]
        });
        assert!(TenantContext::tenant("Loadboard sthaniya").allows_value(&multi_branch_vehicle));
        assert!(TenantContext::tenant("One Truck Sthaniya").allows_value(&multi_branch_vehicle));
        assert!(!TenantContext::tenant("Pokhara").allows_value(&multi_branch_vehicle));
    }
}
