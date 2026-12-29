#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, Hash, Copy)]
pub enum ResourceName {
    VehicleResource,
    UserResource,
    BillResource,
    MemberResource,
    ReportResource,
    SettingResource,
    PermissionResource,
    CacheResource,
    VehicleCategoryResource,
    BillingRuleResource,
    BillingEntityResource,
    BranchResource,
    ActionLogsResource,
    AuditTrailResource,
    VehicleHistoryResource,
    FileResource,
    ArchivedBillResource,
}

impl ResourceName {
    #[inline]
    pub const fn table_name(self) -> &'static str {
        match self {
            Self::VehicleResource => "vehicleresource",
            Self::UserResource => "userresource",
            Self::BillResource => "billresource",
            Self::MemberResource => "memberresource",
            Self::ReportResource => "reportresource",
            Self::SettingResource => "settingresource",
            Self::PermissionResource => "permissionresource",
            Self::CacheResource => "cacheresource",
            Self::VehicleCategoryResource => "vehiclecategoryresource",
            Self::BillingRuleResource => "billingruleresource",
            Self::BillingEntityResource => "billingentityresource",
            Self::BranchResource => "branchresource",
            Self::ActionLogsResource => "actionlogsresource",
            Self::AuditTrailResource => "audittrailresource",
            Self::VehicleHistoryResource => "vehiclehistoryresource",
            Self::FileResource => "fileresource",
            Self::ArchivedBillResource => "archivedbillresource",
        }
    }

    #[inline]
    pub fn from_str_case_insensitive(s: &str) -> Option<Self> {
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("VehicleResource") {
            Some(Self::VehicleResource)
        } else if trimmed.eq_ignore_ascii_case("UserResource") {
            Some(Self::UserResource)
        } else if trimmed.eq_ignore_ascii_case("BillResource") {
            Some(Self::BillResource)
        } else if trimmed.eq_ignore_ascii_case("MemberResource") {
            Some(Self::MemberResource)
        } else if trimmed.eq_ignore_ascii_case("ReportResource") {
            Some(Self::ReportResource)
        } else if trimmed.eq_ignore_ascii_case("SettingResource") {
            Some(Self::SettingResource)
        } else if trimmed.eq_ignore_ascii_case("PermissionResource") {
            Some(Self::PermissionResource)
        } else if trimmed.eq_ignore_ascii_case("CacheResource") {
            Some(Self::CacheResource)
        } else if trimmed.eq_ignore_ascii_case("VehicleCategoryResource") {
            Some(Self::VehicleCategoryResource)
        } else if trimmed.eq_ignore_ascii_case("BillingRuleResource") {
            Some(Self::BillingRuleResource)
        } else if trimmed.eq_ignore_ascii_case("BillingEntityResource") {
            Some(Self::BillingEntityResource)
        } else if trimmed.eq_ignore_ascii_case("BranchResource") {
            Some(Self::BranchResource)
        } else if trimmed.eq_ignore_ascii_case("ActionLogsResource") {
            Some(Self::ActionLogsResource)
        } else if trimmed.eq_ignore_ascii_case("AuditTrailResource") {
            Some(Self::AuditTrailResource)
        } else if trimmed.eq_ignore_ascii_case("VehicleHistoryResource") {
            Some(Self::VehicleHistoryResource)
        } else if trimmed.eq_ignore_ascii_case("FileResource") {
            Some(Self::FileResource)
        } else if trimmed.eq_ignore_ascii_case("ArchivedBillResource") {
            Some(Self::ArchivedBillResource)
        } else {
            None
        }
    }
}

impl<'de> serde::Deserialize<'de> for ResourceName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ResourceNameVisitor;

        impl<'de> serde::de::Visitor<'de> for ResourceNameVisitor {
            type Value = ResourceName;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a valid ResourceName string (case-insensitive)")
            }

            fn visit_str<E>(self, value: &str) -> Result<ResourceName, E>
            where
                E: serde::de::Error,
            {
                ResourceName::from_str_case_insensitive(value)
                    .ok_or_else(|| E::custom(format!("Unknown resource name: {}", value)))
            }
        }

        deserializer.deserialize_str(ResourceNameVisitor)
    }
}

impl ToString for ResourceName {
    fn to_string(&self) -> String {
        match self {
            ResourceName::VehicleResource => "vehicleresource".into(),
            ResourceName::UserResource => "UserResource".into(),
            ResourceName::BillResource => "BillResource".into(),
            ResourceName::MemberResource => "MemberResource".into(),
            ResourceName::ReportResource => "ReportResource".into(),
            ResourceName::SettingResource => "SettingResource".into(),
            ResourceName::CacheResource => "CacheResource".into(),
            ResourceName::VehicleCategoryResource => "VehicleCategoryResource".into(),
            ResourceName::PermissionResource => "PermissionResource".into(),
            ResourceName::BillingRuleResource => "BillingRuleResource".into(),
            ResourceName::BillingEntityResource => "BillingEntityResource".into(),
            ResourceName::BranchResource => "BranchResource".into(),
            ResourceName::ActionLogsResource => "ActionLogsResource".into(),
            ResourceName::AuditTrailResource => "AuditTrailResource".into(),
            ResourceName::VehicleHistoryResource => "VehicleHistoryResource".into(),
            ResourceName::FileResource => "FileResource".into(),
            ResourceName::ArchivedBillResource => "ArchivedBillResource".into(),
        }
    }
}

#[cold]
#[inline(never)]
fn panic_unknown_resource_name(s: &str) -> ! {
    panic!("Unknown resource name: {}", s)
}

impl From<&str> for ResourceName {
    fn from(s: &str) -> Self {
        Self::from_str_case_insensitive(s).unwrap_or_else(|| panic_unknown_resource_name(s))
    }
}

impl From<std::string::String> for ResourceName {
    fn from(s: std::string::String) -> Self {
        Self::from(s.as_str())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub struct DatabaseResource {
    pub id: Option<i32>,
    pub resource_name: Option<ResourceName>,
    pub inner_content: Option<serde_json::Value>,
    pub external_content: Option<serde_json::Value>,
    #[serde(
        rename = "sanghBranch",
        alias = "sangh_branch",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub sangh_branch: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchConflict {
    pub existing_id: Option<i32>,
    pub matched_code: Option<String>,
    pub matched_name: Option<String>,
    pub sangh_branch: Option<String>,
}

impl std::fmt::Display for BranchConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (&self.matched_code, &self.matched_name) {
            (Some(c), Some(n)) => write!(
                f,
                "BranchResource conflict: code '{c}' and name '{n}' already exist"
            ),
            (Some(c), None) => write!(f, "BranchResource conflict: code '{c}' already exists"),
            (None, Some(n)) => write!(f, "BranchResource conflict: name '{n}' already exists"),
            (None, None) => write!(f, "BranchResource conflict: duplicate branch"),
        }?;
        if let Some(ref branch) = self.sangh_branch {
            write!(f, " in tenant '{branch}'")?;
        }
        if let Some(id) = self.existing_id {
            write!(f, " (existing id {id})")?;
        }
        Ok(())
    }
}

fn extract_trimmed_non_empty_str(inner: &serde_json::Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = inner.get(*key).and_then(serde_json::Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub fn extract_branch_code(inner: &serde_json::Value) -> Option<String> {
    for key in ["code", "Code", "branchCode", "BranchCode"] {
        if let Some(s) = crate::normalize::extract_string_or_int(inner.get(key)) {
            if !s.is_empty() {
                return Some(s);
            }
        }
    }
    None
}

pub fn extract_branch_name(inner: &serde_json::Value) -> Option<String> {
    extract_trimmed_non_empty_str(inner, &["name", "Name", "branchName", "BranchName"])
}

#[cold]
#[inline(never)]
fn branch_payload_err(msg: &'static str) -> Result<(), String> {
    Err(msg.to_string())
}

/// Validates required fields on a `BranchResource.inner_content` payload for create/update:
/// requires a non-empty `code` and a non-null, non-empty `billingEntityIds` array of valid IDs.
pub fn validate_branch_resource_payload(inner: &serde_json::Value) -> Result<(), String> {
    if !inner.is_object() {
        return branch_payload_err("BranchResource inner_content must be a JSON object");
    }
    if extract_branch_code(inner).is_none() {
        return branch_payload_err("BranchResource requires a non-empty 'code'");
    }
    let entities_val = inner
        .get("billingEntityIds")
        .or_else(|| inner.get("billing_entity_ids"));
    let Some(arr) = entities_val.and_then(serde_json::Value::as_array) else {
        return branch_payload_err(
            "BranchResource requires a non-null, non-empty 'billingEntityIds' array",
        );
    };
    if arr.is_empty() {
        return branch_payload_err(
            "BranchResource 'billingEntityIds' cannot be empty; at least one billing entity ID is required",
        );
    }
    let all_valid = arr.iter().all(|v| match v {
        serde_json::Value::Number(n) => n.as_i64().is_some() || n.as_u64().is_some(),
        serde_json::Value::String(s) => !s.trim().is_empty(),
        _ => false,
    });
    if !all_valid {
        return branch_payload_err(
            "BranchResource 'billingEntityIds' must contain valid non-empty billing entity IDs",
        );
    }
    for key in ["phone", "Phone", "contactPhone", "contact_phone"] {
        if let Some(val) = inner.get(key).filter(|v| !v.is_null()) {
            let phone_opt = crate::normalize::extract_string_or_int(Some(val))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            if let Some(phone) = phone_opt {
                if !crate::normalize::is_valid_nepal_mobile_phone(&phone) {
                    return branch_payload_err(
                        "BranchResource 'phone' must be a valid 10-digit Nepal mobile number starting with 9",
                    );
                }
            }
        }
    }
    Ok(())
}

fn branches_share_tenant_scope(
    left: Option<&str>,
    right: Option<&str>,
) -> bool {
    match (
        left.map(str::trim).filter(|s| !s.is_empty()),
        right.map(str::trim).filter(|s| !s.is_empty()),
    ) {
        (None, None) => true,
        (Some(l), Some(r)) => crate::tenant::sangh_branch_list_matches(l, r),
        _ => false,
    }
}

pub fn find_branch_resource_conflict<'a, I>(
    candidate: &DatabaseResource,
    exclude_id: Option<i32>,
    existing: I,
) -> Option<BranchConflict>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let inner = candidate
        .inner_content
        .as_ref()
        .filter(|v| !v.is_null())?;
    let cand_code = extract_branch_code(inner);
    let cand_name = extract_branch_name(inner);
    if cand_code.is_none() && cand_name.is_none() {
        return None;
    }
    let cand_branch = crate::tenant::extract_sangh_branch_from_resource(candidate);
    let cand_code_l = cand_code.as_deref().map(str::to_lowercase);
    let cand_name_l = cand_name.as_deref().map(str::to_lowercase);

    for other in existing {
        if exclude_id.is_some() && other.id == exclude_id {
            continue;
        }
        let Some(other_inner) = other.inner_content.as_ref().filter(|v| !v.is_null()) else {
            continue;
        };
        let other_branch = crate::tenant::extract_sangh_branch_from_resource(other);
        if !branches_share_tenant_scope(cand_branch.as_deref(), other_branch.as_deref()) {
            continue;
        }
        let other_code_l = extract_branch_code(other_inner).map(|s| s.to_lowercase());
        let other_name_l = extract_branch_name(other_inner).map(|s| s.to_lowercase());

        let matched_code = match (&cand_code, &cand_code_l, &other_code_l) {
            (Some(raw), Some(cl), Some(ol)) if cl == ol => Some(raw.clone()),
            _ => None,
        };
        let matched_name = match (&cand_name, &cand_name_l, &other_name_l) {
            (Some(raw), Some(nl), Some(ol)) if nl == ol => Some(raw.clone()),
            _ => None,
        };

        if matched_code.is_some() || matched_name.is_some() {
            return Some(BranchConflict {
                existing_id: other.id,
                matched_code,
                matched_name,
                sangh_branch: cand_branch.or(other_branch),
            });
        }
    }

    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingSanghCodeConflict {
    pub existing_id: Option<i32>,
    pub sangh_code: String,
    pub existing_sangh_branch: Option<String>,
}

impl std::fmt::Display for SettingSanghCodeConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SettingResource conflict: sanghCode '{}' already exists",
            self.sangh_code
        )?;
        if let Some(ref branch) = self.existing_sangh_branch {
            write!(f, " for tenant '{branch}'")?;
        }
        if let Some(id) = self.existing_id {
            write!(f, " (existing id {id})")?;
        }
        Ok(())
    }
}

pub fn extract_setting_sangh_code(inner: &serde_json::Value) -> Option<String> {
    for key in ["sanghCode", "sangh_code", "SANGH_CODE"] {
        if let Some(s) = crate::normalize::extract_string_or_int(inner.get(key)) {
            if !s.is_empty() {
                return Some(s);
            }
        }
    }
    None
}

pub fn setting_has_explicit_empty_sangh_code(inner: &serde_json::Value) -> bool {
    let Some(map) = inner.as_object() else {
        return false;
    };
    let has_key = ["sanghCode", "sangh_code", "SANGH_CODE"]
        .iter()
        .any(|k| map.contains_key(*k));
    has_key && extract_setting_sangh_code(inner).is_none()
}

pub fn find_setting_sangh_code_conflict<'a, I>(
    candidate: &DatabaseResource,
    exclude_id: Option<i32>,
    existing: I,
) -> Option<SettingSanghCodeConflict>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let inner = candidate
        .inner_content
        .as_ref()
        .filter(|v| !v.is_null())?;
    let cand_code = extract_setting_sangh_code(inner)?;
    let cand_code_l = cand_code.to_lowercase();

    for other in existing {
        if exclude_id.is_some() && other.id == exclude_id {
            continue;
        }
        let Some(other_inner) = other.inner_content.as_ref().filter(|v| !v.is_null()) else {
            continue;
        };
        let Some(other_code_l) = extract_setting_sangh_code(other_inner).map(|s| s.to_lowercase())
        else {
            continue;
        };
        if other_code_l == cand_code_l {
            return Some(SettingSanghCodeConflict {
                existing_id: other.id,
                sangh_code: cand_code,
                existing_sangh_branch: crate::tenant::extract_sangh_branch_from_resource(other),
            });
        }
    }

    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserEmailConflict {
    pub existing_id: Option<i32>,
    pub email: String,
    pub sangh_branch: Option<String>,
}

impl std::fmt::Display for UserEmailConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "UserResource conflict: email '{}' already exists",
            self.email
        )?;
        if let Some(ref branch) = self.sangh_branch {
            write!(f, " in tenant '{}'", branch)?;
        }
        if let Some(id) = self.existing_id {
            write!(f, " (existing id {id})")?;
        }
        Ok(())
    }
}

pub fn extract_user_email(inner: &serde_json::Value) -> Option<String> {
    extract_trimmed_non_empty_str(inner, &["email", "Email"])
}

fn user_scopes_overlap(
    cand_branches: &[String],
    cand_all: bool,
    other_branches: &[String],
    other_all: bool,
) -> Option<Option<String>> {
    if cand_all || other_all {
        let label = cand_branches
            .first()
            .or_else(|| other_branches.first())
            .cloned()
            .or_else(|| Some("allBranches".to_string()));
        return Some(label);
    }
    if cand_branches.is_empty() && other_branches.is_empty() {
        return Some(None);
    }
    for cb in cand_branches {
        if other_branches
            .iter()
            .any(|ob| crate::tenant::sangh_branch_token_matches(cb, ob))
        {
            return Some(Some(cb.clone()));
        }
    }
    None
}

pub fn find_user_email_conflict<'a, I>(
    candidate: &DatabaseResource,
    exclude_id: Option<i32>,
    existing: I,
) -> Option<UserEmailConflict>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let cand_inner = candidate
        .inner_content
        .as_ref()
        .filter(|v| !v.is_null())?;
    let cand_email = extract_user_email(cand_inner)?;
    let cand_email_l = cand_email.to_lowercase();
    let (cand_branches, cand_all) = crate::tenant::extract_user_sthaniya_branches(candidate);

    for other in existing {
        if exclude_id.is_some() && other.id == exclude_id {
            continue;
        }
        let Some(other_inner) = other.inner_content.as_ref().filter(|v| !v.is_null()) else {
            continue;
        };
        let Some(other_email_l) = extract_user_email(other_inner).map(|s| s.to_lowercase()) else {
            continue;
        };
        if other_email_l != cand_email_l {
            continue;
        }
        let (other_branches, other_all) = crate::tenant::extract_user_sthaniya_branches(other);
        if let Some(matched_branch) =
            user_scopes_overlap(&cand_branches, cand_all, &other_branches, other_all)
        {
            return Some(UserEmailConflict {
                existing_id: other.id,
                email: cand_email,
                sangh_branch: matched_branch,
            });
        }
    }

    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VehicleCategoryConflict {
    pub existing_id: Option<i32>,
    pub name: String,
    pub sangh_branch: Option<String>,
}

impl std::fmt::Display for VehicleCategoryConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VehicleCategoryResource with name '{}' already exists", self.name)?;
        if let Some(id) = self.existing_id {
            write!(f, " (id: {id})")?;
        }
        Ok(())
    }
}

pub fn extract_vehicle_category_name(inner: &serde_json::Value) -> Option<String> {
    for key in ["name", "Name", "categoryName", "category_name", "category"] {
        if let Some(s) = inner
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

pub fn find_vehicle_category_name_conflict<'a, I>(
    candidate: &DatabaseResource,
    exclude_id: Option<i32>,
    existing: I,
) -> Option<VehicleCategoryConflict>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let cand_inner = candidate
        .inner_content
        .as_ref()
        .filter(|v| !v.is_null())?;
    let cand_name = extract_vehicle_category_name(cand_inner)?;
    let cand_name_l = cand_name.to_lowercase();
    let cand_branch = crate::tenant::extract_sangh_branch_from_resource(candidate);

    for other in existing {
        if exclude_id.is_some() && other.id == exclude_id {
            continue;
        }
        let Some(other_inner) = other.inner_content.as_ref().filter(|v| !v.is_null()) else {
            continue;
        };
        let Some(other_name_l) =
            extract_vehicle_category_name(other_inner).map(|s| s.to_lowercase())
        else {
            continue;
        };
        if other_name_l != cand_name_l {
            continue;
        }
        let other_branch = crate::tenant::extract_sangh_branch_from_resource(other);
        if branches_share_tenant_scope(cand_branch.as_deref(), other_branch.as_deref()) {
            return Some(VehicleCategoryConflict {
                existing_id: other.id,
                name: cand_name,
                sangh_branch: other_branch.or(cand_branch),
            });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_resource_name_to_string_all_variants() {
        assert_eq!(ResourceName::VehicleResource.to_string(), "vehicleresource");
        assert_eq!(ResourceName::UserResource.to_string(), "UserResource");
        assert_eq!(ResourceName::BillResource.to_string(), "BillResource");
        assert_eq!(ResourceName::MemberResource.to_string(), "MemberResource");
        assert_eq!(ResourceName::ReportResource.to_string(), "ReportResource");
        assert_eq!(ResourceName::SettingResource.to_string(), "SettingResource");
        assert_eq!(ResourceName::CacheResource.to_string(), "CacheResource");
        assert_eq!(ResourceName::VehicleCategoryResource.to_string(), "VehicleCategoryResource");
        assert_eq!(ResourceName::PermissionResource.to_string(), "PermissionResource");
        assert_eq!(ResourceName::BillingRuleResource.to_string(), "BillingRuleResource");
        assert_eq!(ResourceName::BillingEntityResource.to_string(), "BillingEntityResource");
        assert_eq!(ResourceName::BranchResource.to_string(), "BranchResource");
        assert_eq!(ResourceName::ActionLogsResource.to_string(), "ActionLogsResource");
        assert_eq!(ResourceName::AuditTrailResource.to_string(), "AuditTrailResource");
        assert_eq!(ResourceName::VehicleHistoryResource.to_string(), "VehicleHistoryResource");
        assert_eq!(ResourceName::FileResource.to_string(), "FileResource");
        assert_eq!(ResourceName::ArchivedBillResource.to_string(), "ArchivedBillResource");
    }

    #[test]
    fn test_resource_name_from_string_all_variants() {
        assert_eq!(ResourceName::from("vehicleresource".to_string()), ResourceName::VehicleResource);
        assert_eq!(ResourceName::from("VehicleResource".to_string()), ResourceName::VehicleResource);
        assert_eq!(ResourceName::from("UserResource".to_string()), ResourceName::UserResource);
        assert_eq!(ResourceName::from("BillResource".to_string()), ResourceName::BillResource);
        assert_eq!(ResourceName::from("MemberResource".to_string()), ResourceName::MemberResource);
        assert_eq!(ResourceName::from("ReportResource".to_string()), ResourceName::ReportResource);
        assert_eq!(ResourceName::from("SettingResource".to_string()), ResourceName::SettingResource);
        assert_eq!(ResourceName::from("CacheResource".to_string()), ResourceName::CacheResource);
        assert_eq!(ResourceName::from("VehicleCategoryResource".to_string()), ResourceName::VehicleCategoryResource);
        assert_eq!(ResourceName::from("PermissionResource".to_string()), ResourceName::PermissionResource);
        assert_eq!(ResourceName::from("BillingRuleResource".to_string()), ResourceName::BillingRuleResource);
        assert_eq!(ResourceName::from("BillingEntityResource".to_string()), ResourceName::BillingEntityResource);
        assert_eq!(ResourceName::from("BranchResource".to_string()), ResourceName::BranchResource);
        assert_eq!(ResourceName::from("ActionLogsResource".to_string()), ResourceName::ActionLogsResource);
        assert_eq!(ResourceName::from("AuditTrailResource".to_string()), ResourceName::AuditTrailResource);
        assert_eq!(ResourceName::from("VehicleHistoryResource".to_string()), ResourceName::VehicleHistoryResource);
        assert_eq!(ResourceName::from("FileResource".to_string()), ResourceName::FileResource);
        assert_eq!(ResourceName::from("ArchivedBillResource".to_string()), ResourceName::ArchivedBillResource);
    }

    #[test]
    fn test_resource_name_case_insensitive_from_and_serde() {
        let variants = [
            ("VehicleResource", ResourceName::VehicleResource),
            ("UserResource", ResourceName::UserResource),
            ("BillResource", ResourceName::BillResource),
            ("MemberResource", ResourceName::MemberResource),
            ("ReportResource", ResourceName::ReportResource),
            ("SettingResource", ResourceName::SettingResource),
            ("PermissionResource", ResourceName::PermissionResource),
            ("CacheResource", ResourceName::CacheResource),
            ("VehicleCategoryResource", ResourceName::VehicleCategoryResource),
            ("BillingRuleResource", ResourceName::BillingRuleResource),
            ("BillingEntityResource", ResourceName::BillingEntityResource),
            ("BranchResource", ResourceName::BranchResource),
            ("ActionLogsResource", ResourceName::ActionLogsResource),
            ("AuditTrailResource", ResourceName::AuditTrailResource),
            ("VehicleHistoryResource", ResourceName::VehicleHistoryResource),
            ("FileResource", ResourceName::FileResource),
            ("ArchivedBillResource", ResourceName::ArchivedBillResource),
        ];

        for (pascal, expected) in variants {
            let lower = pascal.to_lowercase();
            let upper = pascal.to_uppercase();

            assert_eq!(ResourceName::from(pascal.to_string()), expected);
            assert_eq!(ResourceName::from(lower.clone()), expected);
            assert_eq!(ResourceName::from(upper.clone()), expected);
            assert_eq!(ResourceName::from(lower.as_str()), expected);
            assert_eq!(ResourceName::from(upper.as_str()), expected);

            let lower_json = format!("\"{}\"", lower);
            let upper_json = format!("\"{}\"", upper);
            assert_eq!(serde_json::from_str::<ResourceName>(&lower_json).unwrap(), expected);
            assert_eq!(serde_json::from_str::<ResourceName>(&upper_json).unwrap(), expected);
        }
    }

    #[test]
    #[should_panic(expected = "Unknown resource name: UnknownResource")]
    fn test_resource_name_from_string_unknown_panics() {
        let _ = ResourceName::from("UnknownResource".to_string());
    }

    #[test]
    #[should_panic(expected = "Unknown resource name: ")]
    fn test_resource_name_from_string_empty_panics() {
        let _ = ResourceName::from("".to_string());
    }

    #[test]
    fn test_resource_name_copy_and_hash() {
        let r1 = ResourceName::VehicleResource;
        let r2 = r1; // Copy
        assert_eq!(r1, r2);

        let mut set = HashSet::new();
        set.insert(ResourceName::VehicleResource);
        set.insert(ResourceName::UserResource);
        assert!(set.contains(&r2));
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn test_resource_name_table_name_matches_lowercase() {
        let all = [
            ResourceName::VehicleResource,
            ResourceName::UserResource,
            ResourceName::BillResource,
            ResourceName::MemberResource,
            ResourceName::ReportResource,
            ResourceName::SettingResource,
            ResourceName::PermissionResource,
            ResourceName::CacheResource,
            ResourceName::VehicleCategoryResource,
            ResourceName::BillingRuleResource,
            ResourceName::BillingEntityResource,
            ResourceName::BranchResource,
            ResourceName::ActionLogsResource,
            ResourceName::AuditTrailResource,
            ResourceName::VehicleHistoryResource,
            ResourceName::FileResource,
            ResourceName::ArchivedBillResource,
        ];
        for r in all {
            assert_eq!(r.table_name(), r.to_string().to_lowercase());
        }
    }

    #[test]
    fn test_database_resource_serde_full() {
        let resource = DatabaseResource {
            id: Some(42),
            resource_name: Some(ResourceName::BillResource),
            inner_content: Some(serde_json::json!({ "total": 500, "note": "paid" })),
            external_content: Some(serde_json::json!({ "verified": true })),
            sangh_branch: None,
        };

        let serialized = serde_json::to_string(&resource).expect("serialization failed");
        let deserialized: DatabaseResource = serde_json::from_str(&serialized).expect("deserialization failed");
        assert_eq!(resource, deserialized);
    }

    #[test]
    fn test_database_resource_serde_none_fields() {
        let resource = DatabaseResource {
            id: None,
            resource_name: None,
            inner_content: None,
            external_content: None,
            sangh_branch: None,
        };

        let serialized = serde_json::to_string(&resource).expect("serialization failed");
        let deserialized: DatabaseResource = serde_json::from_str(&serialized).expect("deserialization failed");
        assert_eq!(resource, deserialized);
    }

    #[test]
    fn test_database_resource_clone_and_equality() {
        let res1 = DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::UserResource),
            inner_content: None,
            external_content: None,
            sangh_branch: None,
        };
        let res2 = res1.clone();
        assert_eq!(res1, res2);

        let res3 = DatabaseResource {
            id: Some(2),
            resource_name: Some(ResourceName::UserResource),
            inner_content: None,
            external_content: None,
            sangh_branch: None,
        };
        assert_ne!(res1, res3);
    }
}
