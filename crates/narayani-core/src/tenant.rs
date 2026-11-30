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

/// Compare two single sanghBranch tokens using trimmed case-insensitive match or normalized slug match.
pub fn sangh_branch_token_matches(left: &str, right: &str) -> bool {
    let left_trimmed = left.trim();
    let right_trimmed = right.trim();
    if left_trimmed.is_empty() || right_trimmed.is_empty() {
        return false;
    }
    if left_trimmed.eq_ignore_ascii_case(right_trimmed) {
        return true;
    }
    let left_slug = normalize_tenant_slug(left_trimmed);
    let right_slug = normalize_tenant_slug(right_trimmed);
    !left_slug.is_empty() && left_slug == right_slug
}

/// Check whether `candidate_branch` matches any comma/semicolon-separated entry in `allowed_branches`.
pub fn sangh_branch_list_matches(allowed_branches: &str, candidate_branch: &str) -> bool {
    let candidate = candidate_branch.trim();
    if candidate.is_empty() {
        return false;
    }
    allowed_branches
        .split([',', ';'])
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .any(|token| sangh_branch_token_matches(token, candidate))
}

/// Parse a primary (first) sanghBranch from a potentially comma-separated list.
pub fn primary_sangh_branch(raw: &str) -> Option<String> {
    raw.split([',', ';'])
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// Extract sanghBranch from a JSON payload case-insensitively (`sanghBranch`, `SanghBranch`, `sangh_branch`, `sthaniyaBranch`, `SthaniyaBranch`, `sthaniya_branch`, or nested `data` / `integrations.tqms`).
pub fn extract_sangh_branch_from_value(value: &Value) -> Option<String> {
    let obj = value.as_object()?;
    for target_key in [
        "sanghbranch",
        "sangh_branch",
        "sthaniyabranch",
        "sthaniya_branch",
    ] {
        for (k, v) in obj {
            if k.eq_ignore_ascii_case(target_key) {
                if let Some(s) = v.as_str() {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        return Some(trimmed.to_string());
                    }
                }
            }
        }
    }
    if let Some(nested) = obj.get("data") {
        if let Some(found) = extract_sangh_branch_from_value(nested) {
            return Some(found);
        }
    }
    if let Some(tqms) = obj.get("integrations").and_then(|i| i.get("tqms")) {
        if let Some(found) = extract_sangh_branch_from_value(tqms) {
            return Some(found);
        }
    }
    None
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
    /// Tenant-isolated caller strictly bound to their assigned sanghBranch (single or comma-separated).
    Tenant(String),
}

impl TenantContext {
    /// Construct a SuperAdmin context, optionally narrowed to a requested branch filter.
    pub fn super_admin(branch_filter: Option<&str>) -> Self {
        match branch_filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(branch) => Self::SuperAdminScoped(branch.to_string()),
            None => Self::SuperAdmin,
        }
    }

    /// Construct a strict tenant-scoped context. An empty branch yields a deny-all tenant context.
    pub fn tenant(sangh_branch: impl Into<String>) -> Self {
        Self::Tenant(sangh_branch.into().trim().to_string())
    }

    /// Returns true if the caller is a SuperAdmin (scoped or unscoped).
    pub fn is_super_admin(&self) -> bool {
        matches!(self, Self::SuperAdmin | Self::SuperAdminScoped(_))
    }

    /// Returns true only when the caller has unrestricted cross-tenant access.
    pub fn is_unrestricted_super_admin(&self) -> bool {
        matches!(self, Self::SuperAdmin)
    }

    /// Returns the active sanghBranch filter/binding if one is set.
    pub fn sangh_branch(&self) -> Option<&str> {
        match self {
            Self::SuperAdmin => None,
            Self::SuperAdminScoped(branch) | Self::Tenant(branch) => {
                let trimmed = branch.trim();
                (!trimmed.is_empty()).then_some(trimmed)
            }
        }
    }

    /// Value for PostgreSQL `app.is_super_admin` session GUC.
    pub fn rls_is_super_admin_flag(&self) -> &'static str {
        if self.is_unrestricted_super_admin() {
            "true"
        } else {
            "false"
        }
    }

    /// Value for PostgreSQL `app.current_sangh_branch` session GUC.
    pub fn rls_sangh_branch_setting(&self) -> &str {
        match self {
            Self::SuperAdmin => "",
            Self::SuperAdminScoped(branch) | Self::Tenant(branch) => branch.trim(),
        }
    }

    /// Determine whether a row tagged with `row_branch` is visible under this tenant context.
    pub fn allows_branch(&self, row_branch: Option<&str>) -> bool {
        match self {
            Self::SuperAdmin => true,
            Self::SuperAdminScoped(allowed) | Self::Tenant(allowed) => row_branch
                .map(str::trim)
                .filter(|b| !b.is_empty())
                .is_some_and(|b| sangh_branch_list_matches(allowed, b)),
        }
    }

    /// Determine whether a JSON value is visible under this tenant context.
    pub fn allows_value(&self, value: &Value) -> bool {
        if self.is_unrestricted_super_admin() {
            return true;
        }
        let branch = extract_sangh_branch_from_value(value);
        self.allows_branch(branch.as_deref())
    }

    /// Determine whether a `DatabaseResource` is visible under this tenant context.
    pub fn allows_resource(&self, resource: &DatabaseResource) -> bool {
        if self.is_unrestricted_super_admin() {
            return true;
        }
        let branch = extract_sangh_branch_from_resource(resource);
        self.allows_branch(branch.as_deref())
    }

    /// Resolve and validate the `sangh_branch` to stamp on a write/create/update payload.
    /// Non-SuperAdmin callers cannot write to a different tenant's `sanghBranch`.
    pub fn resolve_write_branch(&self, requested: Option<&str>) -> Result<Option<String>, String> {
        let req = requested.map(str::trim).filter(|s| !s.is_empty());
        match self {
            Self::SuperAdmin => Ok(req.map(|s| s.to_string())),
            Self::SuperAdminScoped(scoped) => match req {
                Some(r) if sangh_branch_list_matches(scoped, r) => Ok(Some(r.to_string())),
                Some(r) => Err(format!(
                    "Requested sanghBranch '{}' does not match scoped branch '{}'",
                    r, scoped
                )),
                None => Ok(primary_sangh_branch(scoped)),
            },
            Self::Tenant(allowed) => {
                if allowed.trim().is_empty() {
                    return Err(
                        "Your account is not assigned to any sanghBranch tenant".to_string()
                    );
                }
                match req {
                    Some(r) if sangh_branch_list_matches(allowed, r) => Ok(Some(r.to_string())),
                    Some(r) => Err(format!(
                        "Forbidden: cannot write resource for sanghBranch '{}' from tenant '{}'",
                        r, allowed
                    )),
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
}
