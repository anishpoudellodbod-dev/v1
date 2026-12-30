use narayani_core::{DatabaseResource, ResourceName};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};

pub const PERMISSION_SCHEMA_VERSION: &str = "1.0";
pub const PLATFORM_SUPER_ADMIN_ROLE: &str = "SuperAdmin";
pub const USER_OVERRIDE_SCOPE_TYPE: &str = "USER_OVERRIDE";
pub const EFFECTIVE_SCOPE_TYPE: &str = "EFFECTIVE";
pub const SUPPORTED_BRANCH_SCOPES: &[&str] = &[
    "INHERIT",
    "OWN_BRANCH",
    "SPECIFIC_BRANCHES",
    "ALL_BRANCHES",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BranchScope {
    Inherit,
    OwnBranch,
    SpecificBranches,
    AllBranches,
}

impl BranchScope {
    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            BranchScope::Inherit => "INHERIT",
            BranchScope::OwnBranch => "OWN_BRANCH",
            BranchScope::SpecificBranches => "SPECIFIC_BRANCHES",
            BranchScope::AllBranches => "ALL_BRANCHES",
        }
    }

    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "INHERIT" => Some(BranchScope::Inherit),
            "OWN_BRANCH" => Some(BranchScope::OwnBranch),
            "SPECIFIC_BRANCHES" => Some(BranchScope::SpecificBranches),
            "ALL_BRANCHES" => Some(BranchScope::AllBranches),
            _ => None,
        }
    }
}

pub mod action {
    pub const WILDCARD: &str = "*";

    // Basic actions mapped directly from generic CRUD/search/stream routes
    pub const CREATE: &str = "CREATE";
    pub const READ: &str = "READ";
    pub const UPDATE: &str = "UPDATE";
    pub const DELETE: &str = "DELETE";

    // BillResource domain actions
    pub const CANCEL: &str = "CANCEL";
    pub const CORRECT: &str = "CORRECT";
    pub const PRINT: &str = "PRINT";
    pub const REPRINT: &str = "REPRINT";
    pub const REPAIR_INVOICE: &str = "REPAIR_INVOICE";
    pub const VOID: &str = "VOID";

    // MemberResource domain actions
    pub const CHANGE_OWNER: &str = "CHANGE_OWNER";
    pub const RECONCILE: &str = "RECONCILE";
    pub const BLACKLIST: &str = "BLACKLIST";
    pub const UNBLACKLIST: &str = "UNBLACKLIST";

    // VehicleResource domain actions
    pub const CONFIRM_NUMBER_CHANGE: &str = "CONFIRM_NUMBER_CHANGE";
    pub const LINK_IDENTITY: &str = "LINK_IDENTITY";
    pub const UPDATE_SMS_PHONE: &str = "UPDATE_SMS_PHONE";
    pub const UPDATE_TAGS: &str = "UPDATE_TAGS";
    pub const DISPLACE: &str = "DISPLACE";

    // BillingRuleResource domain actions
    pub const ACTIVATE: &str = "ACTIVATE";
    pub const DEACTIVATE: &str = "DEACTIVATE";

    // ReportResource / logs / audit domain actions
    pub const EXPORT: &str = "EXPORT";

    // SettingResource domain actions
    pub const MANAGE_FISCAL_YEAR: &str = "MANAGE_FISCAL_YEAR";
    pub const MANAGE_SMS: &str = "MANAGE_SMS";

    // UserResource domain actions
    pub const RESET_PASSWORD: &str = "RESET_PASSWORD";

    // PermissionResource domain actions
    pub const ASSIGN: &str = "ASSIGN";
    pub const REPAIR_ACCESS_CONTROL: &str = "REPAIR_ACCESS_CONTROL";
    pub const MANAGE: &str = "MANAGE";

    // CacheResource domain actions
    pub const CLEAR: &str = "CLEAR";
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceActionCatalogEntry {
    pub resource: &'static str,
    pub basic_actions: &'static [&'static str],
    pub domain_actions: &'static [&'static str],
    pub internal_only: bool,
    pub immutable_write_blocked: bool,
}

const CRUD_BASIC: &[&str] = &[
    action::CREATE,
    action::READ,
    action::UPDATE,
    action::DELETE,
];
const READ_ONLY_BASIC: &[&str] = &[action::READ];
const SETTINGS_BASIC: &[&str] = &[action::READ, action::UPDATE];
const NO_DOMAIN: &[&str] = &[];

/// Authoritative in-code action catalog shared across all tenants (never stored per-tenant in DB).
pub const ACTION_CATALOG: &[ResourceActionCatalogEntry] = &[
    ResourceActionCatalogEntry {
        resource: "BillResource",
        basic_actions: CRUD_BASIC,
        domain_actions: &[
            action::CANCEL,
            action::CORRECT,
            action::PRINT,
            action::REPRINT,
            action::REPAIR_INVOICE,
            action::VOID,
        ],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "MemberResource",
        basic_actions: CRUD_BASIC,
        domain_actions: &[
            action::CHANGE_OWNER,
            action::RECONCILE,
            action::BLACKLIST,
            action::UNBLACKLIST,
        ],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "VehicleResource",
        basic_actions: CRUD_BASIC,
        domain_actions: &[
            action::CONFIRM_NUMBER_CHANGE,
            action::RECONCILE,
            action::LINK_IDENTITY,
            action::UPDATE_SMS_PHONE,
            action::UPDATE_TAGS,
            action::DISPLACE,
            action::BLACKLIST,
            action::UNBLACKLIST,
        ],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "VehicleCategoryResource",
        basic_actions: CRUD_BASIC,
        domain_actions: NO_DOMAIN,
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "BillingRuleResource",
        basic_actions: CRUD_BASIC,
        domain_actions: &[action::ACTIVATE, action::DEACTIVATE],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "BillingEntityResource",
        basic_actions: CRUD_BASIC,
        domain_actions: NO_DOMAIN,
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "BranchResource",
        basic_actions: CRUD_BASIC,
        domain_actions: NO_DOMAIN,
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "ReportResource",
        basic_actions: READ_ONLY_BASIC,
        domain_actions: &[action::EXPORT],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "SettingResource",
        basic_actions: SETTINGS_BASIC,
        domain_actions: &[action::MANAGE_FISCAL_YEAR, action::MANAGE_SMS],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "UserResource",
        basic_actions: CRUD_BASIC,
        domain_actions: &[action::RESET_PASSWORD, action::ACTIVATE, action::DEACTIVATE],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "PermissionResource",
        basic_actions: CRUD_BASIC,
        domain_actions: &[action::ASSIGN, action::REPAIR_ACCESS_CONTROL, action::MANAGE],
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "CacheResource",
        basic_actions: READ_ONLY_BASIC,
        domain_actions: &[action::CLEAR],
        internal_only: true,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "ActionLogsResource",
        basic_actions: READ_ONLY_BASIC,
        domain_actions: &[action::EXPORT],
        internal_only: false,
        immutable_write_blocked: true,
    },
    ResourceActionCatalogEntry {
        resource: "AuditTrailResource",
        basic_actions: READ_ONLY_BASIC,
        domain_actions: &[action::EXPORT],
        internal_only: false,
        immutable_write_blocked: true,
    },
    ResourceActionCatalogEntry {
        resource: "VehicleHistoryResource",
        basic_actions: CRUD_BASIC,
        domain_actions: NO_DOMAIN,
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "FileResource",
        basic_actions: CRUD_BASIC,
        domain_actions: NO_DOMAIN,
        internal_only: false,
        immutable_write_blocked: false,
    },
    ResourceActionCatalogEntry {
        resource: "ArchivedBillResource",
        basic_actions: READ_ONLY_BASIC,
        domain_actions: &[action::EXPORT],
        internal_only: false,
        immutable_write_blocked: true,
    },
];

/// Returns PascalCase canonical resource name (fixes `VehicleResource::to_string()` returning `"vehicleresource"`).
#[inline]
pub fn canonical_resource_name(resource_name: ResourceName) -> &'static str {
    match resource_name {
        ResourceName::VehicleResource => "VehicleResource",
        ResourceName::UserResource => "UserResource",
        ResourceName::BillResource => "BillResource",
        ResourceName::MemberResource => "MemberResource",
        ResourceName::ReportResource => "ReportResource",
        ResourceName::SettingResource => "SettingResource",
        ResourceName::PermissionResource => "PermissionResource",
        ResourceName::CacheResource => "CacheResource",
        ResourceName::VehicleCategoryResource => "VehicleCategoryResource",
        ResourceName::BillingRuleResource => "BillingRuleResource",
        ResourceName::BillingEntityResource => "BillingEntityResource",
        ResourceName::BranchResource => "BranchResource",
        ResourceName::ActionLogsResource => "ActionLogsResource",
        ResourceName::AuditTrailResource => "AuditTrailResource",
        ResourceName::VehicleHistoryResource => "VehicleHistoryResource",
        ResourceName::FileResource => "FileResource",
        ResourceName::ArchivedBillResource => "ArchivedBillResource",
    }
}

pub fn action_catalog() -> &'static [ResourceActionCatalogEntry] {
    ACTION_CATALOG
}

#[inline]
pub fn resolve_catalog_resource_name(raw: &str) -> Option<&'static str> {
    let trimmed = raw.trim();
    if trimmed == action::WILDCARD {
        return Some(action::WILDCARD);
    }
    ResourceName::from_str_case_insensitive(trimmed).map(canonical_resource_name)
}

#[inline]
pub fn catalog_entry_for(resource: &str) -> Option<&'static ResourceActionCatalogEntry> {
    let trimmed = resource.trim();
    ACTION_CATALOG
        .iter()
        .find(|e| e.resource.eq_ignore_ascii_case(trimmed))
}

#[inline]
fn normalize_action_cow<'a>(raw: &'a str, buf: &'a mut [u8; 48]) -> Cow<'a, str> {
    let trimmed = raw.trim();
    if trimmed.is_ascii()
        && trimmed.len() <= buf.len()
        && trimmed.bytes().all(|b| !b.is_ascii_lowercase())
    {
        return Cow::Borrowed(trimmed);
    }
    if trimmed.is_ascii() && trimmed.len() <= buf.len() {
        for (i, &b) in trimmed.as_bytes().iter().enumerate() {
            buf[i] = b.to_ascii_uppercase();
        }
        // SAFETY: all bytes are ASCII.
        return Cow::Borrowed(unsafe { std::str::from_utf8_unchecked(&buf[..trimmed.len()]) });
    }
    Cow::Owned(trimmed.to_ascii_uppercase())
}

#[inline]
pub fn normalize_action_token(raw: &str) -> String {
    raw.trim().to_ascii_uppercase()
}

pub fn is_known_action_token(action_name: &str) -> bool {
    let mut buf = [0u8; 48];
    let norm = normalize_action_cow(action_name, &mut buf);
    if norm.as_ref() == action::WILDCARD {
        return true;
    }
    ACTION_CATALOG.iter().any(|entry| {
        entry.basic_actions.contains(&norm.as_ref())
            || entry.domain_actions.contains(&norm.as_ref())
    })
}

#[inline]
pub fn is_valid_action_for_resource(resource: &str, action_name: &str) -> bool {
    let mut buf = [0u8; 48];
    let norm_act = normalize_action_cow(action_name, &mut buf);
    if resource.trim() == action::WILDCARD {
        return is_known_action_token(norm_act.as_ref());
    }
    if norm_act.as_ref() == action::WILDCARD {
        return catalog_entry_for(resource).is_some();
    }
    catalog_entry_for(resource).is_some_and(|entry| {
        entry.basic_actions.contains(&norm_act.as_ref())
            || entry.domain_actions.contains(&norm_act.as_ref())
    })
}

/// System-generated audit/log tables can never be created, updated, or deleted via role permissions.
#[inline]
pub fn is_system_immutable_blocked(resource: &str, action_name: &str) -> bool {
    let mut buf = [0u8; 48];
    let norm_act = normalize_action_cow(action_name, &mut buf);
    is_system_immutable_blocked_norm(
        resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim()),
        norm_act.as_ref(),
    )
}

/// Normalizes tenant/branch strings into a canonical lowercase slug (`"Loadboard sthaniya"` -> `"loadboard-sthaniya"`).
pub fn normalize_tenant_id(raw: &str) -> String {
    let mut slug = String::with_capacity(raw.len());
    let mut prev_hyphen = true;
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_hyphen = false;
        } else if !prev_hyphen {
            slug.push('-');
            prev_hyphen = true;
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    slug
}

#[inline]
pub fn is_super_admin_role(role: &str) -> bool {
    const TARGET: &[u8] = b"superadmin";
    let mut idx = 0usize;
    for ch in role.trim().chars() {
        if matches!(ch, '_' | '-' | ' ') {
            continue;
        }
        if !ch.is_ascii() {
            return false;
        }
        let b = (ch as u8).to_ascii_lowercase();
        if idx >= TARGET.len() || b != TARGET[idx] {
            return false;
        }
        idx += 1;
    }
    idx == TARGET.len()
}

fn default_schema_version() -> String {
    PERMISSION_SCHEMA_VERSION.to_string()
}

fn default_status_active() -> String {
    "ACTIVE".to_string()
}

fn default_user_override_scope_type() -> String {
    USER_OVERRIDE_SCOPE_TYPE.to_string()
}

fn default_inherit_scope() -> String {
    BranchScope::Inherit.as_str().to_string()
}

fn deserialize_branch_ids_i64<'de, D>(deserializer: D) -> Result<Vec<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Vec<Value>> = Option::deserialize(deserializer)?;
    let Some(vals) = opt else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(vals.len());
    for v in vals {
        if let Some(n) = v.as_i64() {
            out.push(n);
        } else if let Some(s) = v.as_str() {
            let t = s.trim();
            if t == "*" || t.is_empty() {
                continue;
            }
            let n = t.parse::<i64>().map_err(|_| {
                serde::de::Error::custom(format!("invalid numeric branchId '{}'", s))
            })?;
            out.push(n);
        }
    }
    Ok(out)
}

fn deserialize_string_or_int<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Value::deserialize(deserializer)?;
    match v {
        Value::String(s) => Ok(s.trim().to_string()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Null => Ok(String::new()),
        other => Err(serde::de::Error::custom(format!(
            "expected string or integer, got {}",
            other
        ))),
    }
}

fn deserialize_branch_ids_strings<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Vec<Value>> = Option::deserialize(deserializer)?;
    let Some(vals) = opt else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(vals.len());
    for v in vals {
        match v {
            Value::String(s) => {
                let t = s.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
            Value::Number(n) => out.push(n.to_string()),
            _ => {}
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RolePermissionPolicy {
    #[serde(default = "default_schema_version", alias = "schema_version")]
    pub schema_version: String,
    #[serde(alias = "tenant_id")]
    pub tenant_id: String,
    pub role: String,
    #[serde(default = "default_status_active")]
    pub status: String,
    #[serde(default, alias = "branch_scope", skip_serializing_if = "Option::is_none")]
    pub branch_scope: Option<String>,
    #[serde(
        default,
        alias = "branch_ids",
        deserialize_with = "deserialize_branch_ids_i64"
    )]
    pub branch_ids: Vec<i64>,
    #[serde(default)]
    pub allow: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub deny: BTreeMap<String, Vec<String>>,
    #[serde(
        default,
        alias = "require_audit",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub require_audit: Vec<String>,
    #[serde(default, alias = "created_by", skip_serializing_if = "Option::is_none")]
    pub created_by: Option<i32>,
    #[serde(default, alias = "updated_by", skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserPermissionOverride {
    #[serde(default = "default_schema_version", alias = "schema_version")]
    pub schema_version: String,
    #[serde(default = "default_user_override_scope_type", alias = "scope_type")]
    pub scope_type: String,
    #[serde(default, alias = "tenant_id")]
    pub tenant_id: String,
    #[serde(
        default,
        alias = "user_id",
        deserialize_with = "deserialize_string_or_int"
    )]
    pub user_id: String,
    #[serde(default = "default_status_active")]
    pub status: String,
    #[serde(default = "default_inherit_scope", alias = "branch_scope")]
    pub branch_scope: String,
    #[serde(
        default,
        alias = "branch_ids",
        deserialize_with = "deserialize_branch_ids_strings"
    )]
    pub branch_ids: Vec<String>,
    #[serde(default)]
    pub allow: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub deny: BTreeMap<String, Vec<String>>,
    #[serde(
        default,
        alias = "require_audit",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub require_audit: Vec<String>,
    #[serde(default, alias = "updated_by", skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<i32>,
    #[serde(default, alias = "updated_at", skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

impl UserPermissionOverride {
    pub fn user_id_i32(&self) -> Option<i32> {
        self.user_id.trim().parse::<i32>().ok()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserPermissionOverrideResource {
    pub id: Option<i32>,
    pub resource_name: ResourceName,
    pub inner_content: UserPermissionOverride,
    pub external_content: Option<Value>,
}

impl UserPermissionOverrideResource {
    pub fn to_database_resource(&self) -> DatabaseResource {
        DatabaseResource {
            id: self.id,
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: serde_json::to_value(&self.inner_content).ok(),
            external_content: self.external_content.clone(),
            sangh_branch: None,
        }
    }

    pub fn from_database_resource(res: &DatabaseResource) -> Result<Self, String> {
        let inner = res
            .inner_content
            .as_ref()
            .ok_or_else(|| "PermissionResource missing inner_content".to_string())?;
        let mut ov: UserPermissionOverride = serde_json::from_value(inner.clone())
            .map_err(|e| format!("Invalid UserPermissionOverride inner_content: {e}"))?;
        ov.tenant_id = normalize_tenant_id(&ov.tenant_id);
        ov.scope_type = USER_OVERRIDE_SCOPE_TYPE.to_string();
        Ok(Self {
            id: res.id,
            resource_name: ResourceName::PermissionResource,
            inner_content: ov,
            external_content: res.external_content.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectivePermissionPolicy {
    pub schema_version: String,
    pub scope_type: String,
    pub tenant_id: String,
    pub user_id: String,
    pub role: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assigned_branch_id: Option<String>,
    pub branch_scope: String,
    pub branch_ids: Vec<String>,
    pub has_user_override: bool,
    pub allow: BTreeMap<String, Vec<String>>,
    pub deny: BTreeMap<String, Vec<String>>,
    pub require_audit: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub super_admin: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RolePermissionResource {
    pub id: Option<i32>,
    pub resource_name: ResourceName,
    pub inner_content: RolePermissionPolicy,
    pub external_content: Option<Value>,
}

impl RolePermissionResource {
    pub fn to_database_resource(&self) -> DatabaseResource {
        DatabaseResource {
            id: self.id,
            resource_name: Some(ResourceName::PermissionResource),
            inner_content: serde_json::to_value(&self.inner_content).ok(),
            external_content: self.external_content.clone(),
            sangh_branch: None,
        }
    }

    pub fn from_database_resource(res: &DatabaseResource) -> Result<Self, String> {
        let inner = res
            .inner_content
            .as_ref()
            .ok_or_else(|| "PermissionResource missing inner_content".to_string())?;
        let mut policy: RolePermissionPolicy = serde_json::from_value(inner.clone())
            .map_err(|e| format!("Invalid v1.0 RolePermissionPolicy inner_content: {e}"))?;
        policy.tenant_id = normalize_tenant_id(&policy.tenant_id);
        Ok(Self {
            id: res.id,
            resource_name: ResourceName::PermissionResource,
            inner_content: policy,
            external_content: res.external_content.clone(),
        })
    }
}

/// Identifies whether a `PermissionResource` JSON payload is a per-user permission override
/// (`scopeType == "USER_OVERRIDE"`).
pub fn is_user_permission_override_payload(inner: &Value) -> bool {
    let Some(obj) = inner.as_object() else {
        return false;
    };
    obj.get("scopeType")
        .or_else(|| obj.get("scope_type"))
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case(USER_OVERRIDE_SCOPE_TYPE))
}

/// Identifies whether a `PermissionResource` JSON payload uses the v1.0 role-per-tenant schema
/// (`tenantId` + no `userId` + not `USER_OVERRIDE`) vs legacy per-user schema or user overrides.
pub fn is_role_permission_payload(inner: &Value) -> bool {
    let Some(obj) = inner.as_object() else {
        return false;
    };
    if is_user_permission_override_payload(inner) {
        return false;
    }
    let has_user_id = obj.contains_key("userId") || obj.contains_key("user_id");
    if has_user_id {
        return false;
    }
    obj.contains_key("tenantId") || obj.contains_key("tenant_id")
}

fn normalize_action_map(
    map: &BTreeMap<String, Vec<String>>,
    field_name: &str,
    reject_immutable_grants: bool,
    errors: &mut Vec<String>,
) -> BTreeMap<String, Vec<String>> {
    let mut normalized = BTreeMap::new();
    for (raw_res, raw_actions) in map {
        let Some(canon_res) = resolve_catalog_resource_name(raw_res) else {
            errors.push(format!("Unknown resource '{}' in {}", raw_res, field_name));
            continue;
        };
        let mut seen = HashSet::new();
        let mut clean_actions = Vec::new();
        for raw_act in raw_actions {
            let act = normalize_action_token(raw_act);
            if act.is_empty() {
                continue;
            }
            let allowed_in_map = is_valid_action_for_resource(canon_res, &act)
                || (!reject_immutable_grants && CRUD_BASIC.contains(&act.as_str()));
            if !allowed_in_map {
                errors.push(format!(
                    "Unknown action '{}' for resource '{}' in {}",
                    raw_act, canon_res, field_name
                ));
                continue;
            }
            if reject_immutable_grants
                && is_system_immutable_blocked(canon_res, &act)
            {
                errors.push(format!(
                    "System resource '{}' cannot be granted '{}' in allow",
                    canon_res, act
                ));
                continue;
            }
            if reject_immutable_grants
                && act == action::WILDCARD
                && catalog_entry_for(canon_res).is_some_and(|e| e.immutable_write_blocked)
            {
                errors.push(format!(
                    "System resource '{}' cannot use '*' wildcard in allow",
                    canon_res
                ));
                continue;
            }
            if seen.insert(act.clone()) {
                clean_actions.push(act);
            }
        }
        normalized.insert(canon_res.to_string(), clean_actions);
    }
    normalized
}

/// Validates and canonicalizes a `RolePermissionPolicy` against the in-code action catalog and
/// security invariants (e.g. `SuperAdmin` exclusion and `ActionLogsResource`/`AuditTrailResource` immutability).
pub fn normalize_and_validate_policy(policy: &mut RolePermissionPolicy) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();

    if policy.schema_version.trim().is_empty() {
        policy.schema_version = PERMISSION_SCHEMA_VERSION.to_string();
    }

    let clean_tenant = normalize_tenant_id(&policy.tenant_id);
    if clean_tenant.is_empty() {
        errors.push("tenantId is required".to_string());
    } else {
        policy.tenant_id = clean_tenant;
    }

    let clean_role = policy.role.trim().to_string();
    if clean_role.is_empty() {
        errors.push("role is required".to_string());
    } else if is_super_admin_role(&clean_role) {
        errors.push(
            "Platform SuperAdmin is checked in code and must not have a PermissionResource"
                .to_string(),
        );
    } else {
        policy.role = clean_role;
    }

    let clean_status = policy.status.trim().to_ascii_uppercase();
    if clean_status == "ACTIVE" || clean_status == "INACTIVE" {
        policy.status = clean_status;
    } else {
        errors.push(format!(
            "Invalid status '{}': expected ACTIVE or INACTIVE",
            policy.status
        ));
    }

    let mut seen_branches = HashSet::new();
    policy
        .branch_ids
        .retain(|b| seen_branches.insert(*b));

    if let Some(ref raw_scope) = policy.branch_scope {
        let trimmed = raw_scope.trim().to_ascii_uppercase();
        if trimmed.is_empty() {
            policy.branch_scope = None;
        } else if BranchScope::parse_str(&trimmed).is_some() {
            policy.branch_scope = Some(trimmed);
        } else {
            errors.push(format!(
                "Invalid branchScope '{}': expected one of {:?}",
                raw_scope, SUPPORTED_BRANCH_SCOPES
            ));
        }
    }

    policy.allow = normalize_action_map(&policy.allow, "allow", true, &mut errors);
    policy.deny = normalize_action_map(&policy.deny, "deny", false, &mut errors);

    let mut seen_audit = HashSet::new();
    let mut normalized_audit = Vec::new();
    for pair in &policy.require_audit {
        let Some((raw_res, raw_act)) = pair.split_once(':') else {
            errors.push(format!(
                "Invalid requireAudit entry '{}': expected 'Resource:ACTION'",
                pair
            ));
            continue;
        };
        let Some(canon_res) = resolve_catalog_resource_name(raw_res) else {
            errors.push(format!(
                "Unknown resource '{}' in requireAudit '{}'",
                raw_res, pair
            ));
            continue;
        };
        let act = normalize_action_token(raw_act);
        if act == action::WILDCARD || !is_valid_action_for_resource(canon_res, &act) {
            errors.push(format!(
                "Invalid action '{}' for resource '{}' in requireAudit",
                raw_act, canon_res
            ));
            continue;
        }
        let canon_pair = format!("{}:{}", canon_res, act);
        if seen_audit.insert(canon_pair.clone()) {
            normalized_audit.push(canon_pair);
        }
    }
    policy.require_audit = normalized_audit;

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Validates and canonicalizes a `UserPermissionOverride` before DB persistence.
pub fn normalize_and_validate_user_override(
    ov: &mut UserPermissionOverride,
) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();

    if ov.schema_version.trim().is_empty() {
        ov.schema_version = PERMISSION_SCHEMA_VERSION.to_string();
    }
    ov.scope_type = USER_OVERRIDE_SCOPE_TYPE.to_string();

    let clean_tenant = normalize_tenant_id(&ov.tenant_id);
    if clean_tenant.is_empty() {
        errors.push("tenantId is required".to_string());
    } else {
        ov.tenant_id = clean_tenant;
    }

    let uid_trim = ov.user_id.trim().to_string();
    if uid_trim.is_empty() || uid_trim.parse::<i32>().is_err() {
        errors.push("userId must be a valid integer user ID".to_string());
    } else {
        ov.user_id = uid_trim;
    }

    let clean_status = ov.status.trim().to_ascii_uppercase();
    if clean_status.is_empty() {
        ov.status = "ACTIVE".to_string();
    } else if clean_status == "ACTIVE" || clean_status == "INACTIVE" {
        ov.status = clean_status;
    } else {
        errors.push(format!(
            "Invalid status '{}': expected ACTIVE or INACTIVE",
            ov.status
        ));
    }

    let raw_scope = ov.branch_scope.trim();
    let parsed_scope = if raw_scope.is_empty() {
        Some(BranchScope::Inherit)
    } else {
        BranchScope::parse_str(raw_scope)
    };
    let Some(scope) = parsed_scope else {
        errors.push(format!(
            "Invalid branchScope '{}': expected INHERIT, OWN_BRANCH, SPECIFIC_BRANCHES, or ALL_BRANCHES",
            ov.branch_scope
        ));
        return Err(errors);
    };
    ov.branch_scope = scope.as_str().to_string();

    let mut seen_branches = HashSet::new();
    let mut clean_branches = Vec::new();
    for raw_b in &ov.branch_ids {
        let trimmed = raw_b.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == "*" {
            if scope == BranchScope::SpecificBranches {
                errors.push("branchIds cannot contain '*' when branchScope is SPECIFIC_BRANCHES".to_string());
            }
            continue;
        }
        if trimmed.parse::<i64>().is_err() {
            errors.push(format!(
                "Invalid branchId '{}': expected numeric branch ID",
                raw_b
            ));
            continue;
        }
        if seen_branches.insert(trimmed.to_string()) {
            clean_branches.push(trimmed.to_string());
        }
    }
    ov.branch_ids = match scope {
        BranchScope::SpecificBranches => {
            if clean_branches.is_empty() {
                errors.push(
                    "branchIds must be non-empty when branchScope is SPECIFIC_BRANCHES".to_string(),
                );
            }
            clean_branches
        }
        BranchScope::Inherit | BranchScope::AllBranches => Vec::new(),
        BranchScope::OwnBranch => clean_branches,
    };

    ov.allow = normalize_action_map(&ov.allow, "allow", true, &mut errors);
    ov.deny = normalize_action_map(&ov.deny, "deny", false, &mut errors);

    let mut seen_audit = HashSet::new();
    let mut normalized_audit = Vec::new();
    for pair in &ov.require_audit {
        let Some((raw_res, raw_act)) = pair.split_once(':') else {
            errors.push(format!(
                "Invalid requireAudit entry '{}': expected 'Resource:ACTION'",
                pair
            ));
            continue;
        };
        let Some(canon_res) = resolve_catalog_resource_name(raw_res) else {
            errors.push(format!(
                "Unknown resource '{}' in requireAudit '{}'",
                raw_res, pair
            ));
            continue;
        };
        let act = normalize_action_token(raw_act);
        if act == action::WILDCARD || !is_valid_action_for_resource(canon_res, &act) {
            errors.push(format!(
                "Invalid action '{}' for resource '{}' in requireAudit",
                raw_act, canon_res
            ));
            continue;
        }
        let canon_pair = format!("{}:{}", canon_res, act);
        if seen_audit.insert(canon_pair.clone()) {
            normalized_audit.push(canon_pair);
        }
    }
    ov.require_audit = normalized_audit;

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Structured reason a `RolePermissionPolicy` rejected an access check.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PolicyDenialCode {
    PolicyInactive,
    TenantMismatch,
    BranchNotAllowed,
    SystemImmutableResource,
    ExplicitlyDenied,
    PermissionNotGranted,
}

/// Exact details describing which permission or scope rule caused policy denial.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PolicyDenialDetail {
    pub code: PolicyDenialCode,
    pub resource: String,
    pub action: String,
    pub required_permission: String,
    pub tenant_id: String,
    pub role: String,
    pub branch_id: Option<i64>,
    pub allowed_branch_ids: Vec<i64>,
}

#[inline]
fn action_token_eq(candidate: &str, target_upper: &str) -> bool {
    let c = candidate.trim();
    c.eq_ignore_ascii_case(target_upper) || c == action::WILDCARD
}

#[inline]
fn tenant_id_eq(a: &str, b: &str) -> bool {
    let at = a.trim();
    let bt = b.trim();
    if at.is_empty() && bt.is_empty() {
        return true;
    }
    narayani_core::sangh_branch_token_matches(at, bt)
}

#[inline]
fn is_system_immutable_blocked_norm(canon_res: &str, norm_act_upper: &str) -> bool {
    catalog_entry_for(canon_res).is_some_and(|entry| {
        entry.immutable_write_blocked
            && matches!(
                norm_act_upper,
                action::CREATE | action::UPDATE | action::DELETE
            )
    })
}

fn action_map_matches(m: &BTreeMap<String, Vec<String>>, canon_res: &str, norm_act: &str) -> bool {
    if let Some(acts) = m.get(canon_res) {
        if acts.iter().any(|x| action_token_eq(x, norm_act)) {
            return true;
        }
    }
    if canon_res != action::WILDCARD {
        if let Some(acts) = m.get(action::WILDCARD) {
            if acts.iter().any(|x| action_token_eq(x, norm_act)) {
                return true;
            }
        }
    }
    // Fallback for non-canonical casing keys if policy map wasn't normalized
    m.iter()
        .filter(|(k, _)| {
            k.as_str() != canon_res
                && k.as_str() != action::WILDCARD
                && k.eq_ignore_ascii_case(canon_res)
        })
        .any(|(_, acts)| acts.iter().any(|x| action_token_eq(x, norm_act)))
}

#[cold]
#[inline(never)]
fn build_policy_denial_detail(
    code: PolicyDenialCode,
    canon_res: &str,
    norm_act: &str,
    tenant: &str,
    role: &str,
    branch: Option<i64>,
    allowed_branch_ids: Vec<i64>,
) -> PolicyDenialDetail {
    PolicyDenialDetail {
        code,
        resource: canon_res.to_string(),
        action: norm_act.to_string(),
        required_permission: format!("{}:{}", canon_res, norm_act),
        tenant_id: normalize_tenant_id(tenant),
        role: role.to_string(),
        branch_id: branch,
        allowed_branch_ids,
    }
}

/// Evaluates `RolePermissionPolicy` and returns `None` when allowed or the exact denial reason.
pub fn evaluate_policy_denial(
    p: &RolePermissionPolicy,
    tenant: &str,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
) -> Option<PolicyDenialDetail> {
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let mut buf = [0u8; 48];
    let norm_act_cow = normalize_action_cow(action_name, &mut buf);
    let norm_act = norm_act_cow.as_ref();

    if !p.status.eq_ignore_ascii_case("ACTIVE") {
        return Some(build_policy_denial_detail(
            PolicyDenialCode::PolicyInactive,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            p.branch_ids.clone(),
        ));
    }
    if !tenant_id_eq(&p.tenant_id, tenant) {
        return Some(build_policy_denial_detail(
            PolicyDenialCode::TenantMismatch,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            p.branch_ids.clone(),
        ));
    }
    if let Some(b) = branch {
        if !p.branch_ids.is_empty() && !p.branch_ids.contains(&b) {
            return Some(build_policy_denial_detail(
                PolicyDenialCode::BranchNotAllowed,
                canon_res,
                norm_act,
                tenant,
                &p.role,
                branch,
                p.branch_ids.clone(),
            ));
        }
    }
    if is_system_immutable_blocked_norm(canon_res, norm_act) {
        return Some(build_policy_denial_detail(
            PolicyDenialCode::SystemImmutableResource,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            p.branch_ids.clone(),
        ));
    }
    if action_map_matches(&p.deny, canon_res, norm_act) {
        return Some(build_policy_denial_detail(
            PolicyDenialCode::ExplicitlyDenied,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            p.branch_ids.clone(),
        ));
    }
    if !action_map_matches(&p.allow, canon_res, norm_act) {
        return Some(build_policy_denial_detail(
            PolicyDenialCode::PermissionNotGranted,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            p.branch_ids.clone(),
        ));
    }
    None
}

/// Core permission evaluator: deny-by-default, deny-always-wins, wildcard-aware, branch-scoped.
#[inline]
pub fn is_allowed(
    p: &RolePermissionPolicy,
    tenant: &str,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
) -> bool {
    evaluate_policy_denial(p, tenant, resource, action_name, branch).is_none()
}

/// Returns true if `(resource, action)` is configured in `p.require_audit`.
#[inline]
pub fn requires_audit(p: &RolePermissionPolicy, resource: &str, action_name: &str) -> bool {
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let mut buf = [0u8; 48];
    let norm_act = normalize_action_cow(action_name, &mut buf);
    p.require_audit.iter().any(|pair| {
        if let Some((r, a)) = pair.split_once(':') {
            (r.eq_ignore_ascii_case(canon_res) || r.trim() == action::WILDCARD)
                && a.trim().eq_ignore_ascii_case(norm_act.as_ref())
        } else {
            false
        }
    })
}

pub fn svec(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

/// Tenant-scoped Admin policy: grants tenant operational permissions while moving
/// destructive deletes, logs/audit trails, permissions/branch/rule governance,
/// invoice repair/void, SMS/fiscal-year settings, and cache clear to SuperAdmin.
pub fn default_admin_policy(tenant_id: &str, actor_id: Option<i32>) -> RolePermissionPolicy {
    let mut allow = BTreeMap::new();
    allow.insert(
        "BillResource".to_string(),
        svec(&[
            action::CREATE,
            action::READ,
            action::UPDATE,
            action::CANCEL,
            action::CORRECT,
            action::PRINT,
            action::REPRINT,
        ]),
    );
    allow.insert(
        "MemberResource".to_string(),
        svec(&[
            action::CREATE,
            action::READ,
            action::UPDATE,
            action::CHANGE_OWNER,
            action::BLACKLIST,
            action::UNBLACKLIST,
        ]),
    );
    allow.insert(
        "VehicleResource".to_string(),
        svec(&[
            action::CREATE,
            action::READ,
            action::UPDATE,
            action::CONFIRM_NUMBER_CHANGE,
            action::RECONCILE,
            action::LINK_IDENTITY,
            action::UPDATE_SMS_PHONE,
            action::UPDATE_TAGS,
            action::DISPLACE,
            action::BLACKLIST,
            action::UNBLACKLIST,
        ]),
    );
    allow.insert(
        "VehicleCategoryResource".to_string(),
        svec(&[action::READ, action::CREATE, action::UPDATE]),
    );
    allow.insert(
        "BillingRuleResource".to_string(),
        svec(&[
            action::CREATE,
            action::READ,
            action::UPDATE,
            action::ACTIVATE,
            action::DEACTIVATE,
        ]),
    );
    allow.insert(
        "BillingEntityResource".to_string(),
        svec(&[action::READ, action::CREATE, action::UPDATE]),
    );
    allow.insert("BranchResource".to_string(), svec(&[action::READ]));
    allow.insert("ReportResource".to_string(), svec(&[action::READ, action::EXPORT]));
    allow.insert(
        "SettingResource".to_string(),
        svec(&[action::READ, action::UPDATE]),
    );
    allow.insert(
        "UserResource".to_string(),
        svec(&[
            action::CREATE,
            action::READ,
            action::UPDATE,
            action::RESET_PASSWORD,
            action::ACTIVATE,
            action::DEACTIVATE,
        ]),
    );
    allow.insert("PermissionResource".to_string(), svec(&[action::READ]));
    allow.insert("CacheResource".to_string(), svec(&[action::READ]));
    allow.insert(
        "VehicleHistoryResource".to_string(),
        svec(&[action::READ, action::CREATE, action::UPDATE]),
    );
    allow.insert(
        "FileResource".to_string(),
        svec(&[action::READ, action::CREATE, action::UPDATE]),
    );
    allow.insert(
        "ArchivedBillResource".to_string(),
        svec(&[action::READ, action::EXPORT]),
    );

    let mut deny = BTreeMap::new();
    deny.insert(
        "BillResource".to_string(),
        svec(&[action::DELETE, action::REPAIR_INVOICE, action::VOID]),
    );
    deny.insert(
        "MemberResource".to_string(),
        svec(&[action::DELETE, action::RECONCILE]),
    );
    deny.insert("VehicleResource".to_string(), svec(&[action::DELETE]));
    deny.insert("VehicleCategoryResource".to_string(), svec(&[action::DELETE]));
    deny.insert(
        "BillingRuleResource".to_string(),
        svec(&[action::DELETE]),
    );
    deny.insert("BillingEntityResource".to_string(), svec(&[action::DELETE]));
    deny.insert(
        "BranchResource".to_string(),
        svec(&[action::CREATE, action::UPDATE, action::DELETE]),
    );
    deny.insert(
        "SettingResource".to_string(),
        svec(&[action::MANAGE_FISCAL_YEAR, action::MANAGE_SMS]),
    );
    deny.insert("UserResource".to_string(), svec(&[action::DELETE]));
    deny.insert(
        "PermissionResource".to_string(),
        svec(&[
            action::CREATE,
            action::UPDATE,
            action::DELETE,
            action::ASSIGN,
            action::REPAIR_ACCESS_CONTROL,
            action::MANAGE,
        ]),
    );
    deny.insert("CacheResource".to_string(), svec(&[action::CLEAR]));
    deny.insert("FileResource".to_string(), svec(&[action::DELETE]));
    deny.insert(
        "ActionLogsResource".to_string(),
        svec(&[
            action::READ,
            action::CREATE,
            action::UPDATE,
            action::DELETE,
            action::EXPORT,
        ]),
    );
    deny.insert(
        "AuditTrailResource".to_string(),
        svec(&[
            action::READ,
            action::CREATE,
            action::UPDATE,
            action::DELETE,
            action::EXPORT,
        ]),
    );

    let require_audit = svec(&[
        "BillResource:CANCEL",
        "BillResource:CORRECT",
        "VehicleResource:CONFIRM_NUMBER_CHANGE",
        "MemberResource:CHANGE_OWNER",
        "UserResource:RESET_PASSWORD",
    ]);

    RolePermissionPolicy {
        schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
        tenant_id: normalize_tenant_id(tenant_id),
        role: "Admin".to_string(),
        status: "ACTIVE".to_string(),
        branch_scope: Some(BranchScope::AllBranches.as_str().to_string()),
        branch_ids: Vec::new(),
        allow,
        deny,
        require_audit,
        created_by: actor_id,
        updated_by: actor_id,
    }
}

/// Example Cashier role policy, optionally restricted to specific `branchIds`.
pub fn default_cashier_policy(
    tenant_id: &str,
    branch_ids: Vec<i64>,
    actor_id: Option<i32>,
) -> RolePermissionPolicy {
    let mut allow = BTreeMap::new();
    allow.insert(
        "BillResource".to_string(),
        svec(&[action::CREATE, action::READ, action::PRINT]),
    );
    allow.insert(
        "MemberResource".to_string(),
        svec(&[action::READ, action::CREATE, action::UPDATE]),
    );
    allow.insert(
        "VehicleResource".to_string(),
        svec(&[action::READ, action::CREATE, action::UPDATE]),
    );
    allow.insert("VehicleCategoryResource".to_string(), svec(&[action::READ]));
    allow.insert("BillingRuleResource".to_string(), svec(&[action::READ]));
    allow.insert("BillingEntityResource".to_string(), svec(&[action::READ]));
    allow.insert("ReportResource".to_string(), svec(&[action::READ]));
    allow.insert("VehicleHistoryResource".to_string(), svec(&[action::READ]));

    let scope = if branch_ids.is_empty() {
        BranchScope::OwnBranch
    } else {
        BranchScope::SpecificBranches
    };

    RolePermissionPolicy {
        schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
        tenant_id: normalize_tenant_id(tenant_id),
        role: "Cashier".to_string(),
        status: "ACTIVE".to_string(),
        branch_scope: Some(scope.as_str().to_string()),
        branch_ids,
        allow,
        deny: BTreeMap::new(),
        require_audit: Vec::new(),
        created_by: actor_id,
        updated_by: actor_id,
    }
}

/// Example read-only Viewer role policy (explicitly denies User/Permission/Setting access).
pub fn default_viewer_policy(tenant_id: &str, actor_id: Option<i32>) -> RolePermissionPolicy {
    let mut allow = BTreeMap::new();
    allow.insert(action::WILDCARD.to_string(), svec(&[action::READ]));

    let mut deny = BTreeMap::new();
    deny.insert("UserResource".to_string(), svec(&[action::WILDCARD]));
    deny.insert("PermissionResource".to_string(), svec(&[action::WILDCARD]));
    deny.insert("SettingResource".to_string(), svec(&[action::WILDCARD]));

    RolePermissionPolicy {
        schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
        tenant_id: normalize_tenant_id(tenant_id),
        role: "Viewer".to_string(),
        status: "ACTIVE".to_string(),
        branch_scope: Some(BranchScope::AllBranches.as_str().to_string()),
        branch_ids: Vec::new(),
        allow,
        deny,
        require_audit: Vec::new(),
        created_by: actor_id,
        updated_by: actor_id,
    }
}

fn default_branch_billing_policy(
    tenant_id: &str,
    role_name: &str,
    actor_id: Option<i32>,
) -> RolePermissionPolicy {
    let mut allow = BTreeMap::new();
    allow.insert(
        "BillResource".to_string(),
        svec(&[action::CREATE, action::READ, action::PRINT, action::REPRINT]),
    );
    allow.insert(
        "ReportResource".to_string(),
        svec(&[action::READ, action::EXPORT]),
    );
    allow.insert("VehicleResource".to_string(), svec(&[action::READ]));
    allow.insert("VehicleCategoryResource".to_string(), svec(&[action::READ]));
    allow.insert("BillingRuleResource".to_string(), svec(&[action::READ]));
    allow.insert("BranchResource".to_string(), svec(&[action::READ]));
    allow.insert("BillingEntityResource".to_string(), svec(&[action::READ]));
    allow.insert("SettingResource".to_string(), svec(&[action::READ]));
    allow.insert("MemberResource".to_string(), svec(&[action::READ]));
    allow.insert("VehicleHistoryResource".to_string(), svec(&[action::READ]));

    let mut deny = BTreeMap::new();
    deny.insert(
        "BillResource".to_string(),
        svec(&[
            action::UPDATE,
            action::CORRECT,
            action::REPAIR_INVOICE,
            action::VOID,
            action::CANCEL,
            action::DELETE,
        ]),
    );
    deny.insert("UserResource".to_string(), svec(&[action::WILDCARD]));
    deny.insert("PermissionResource".to_string(), svec(&[action::WILDCARD]));
    deny.insert(
        "SettingResource".to_string(),
        svec(&[
            action::UPDATE,
            action::MANAGE_FISCAL_YEAR,
            action::MANAGE_SMS,
        ]),
    );

    RolePermissionPolicy {
        schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
        tenant_id: normalize_tenant_id(tenant_id),
        role: role_name.to_string(),
        status: "ACTIVE".to_string(),
        branch_scope: Some(BranchScope::OwnBranch.as_str().to_string()),
        branch_ids: Vec::new(),
        allow,
        deny,
        require_audit: Vec::new(),
        created_by: actor_id,
        updated_by: actor_id,
    }
}

/// Default branch `User` role policy: strictly scoped to own branch (`OWN_BRANCH`),
/// can create/print/reprint bills, cannot view/modify/void/delete receipts unless overridden.
pub fn default_user_policy(tenant_id: &str, actor_id: Option<i32>) -> RolePermissionPolicy {
    default_branch_billing_policy(tenant_id, "User", actor_id)
}

/// Default branch `Operator` role policy: same least-privilege baseline as `User`.
pub fn default_operator_policy(tenant_id: &str, actor_id: Option<i32>) -> RolePermissionPolicy {
    default_branch_billing_policy(tenant_id, "Operator", actor_id)
}

/// Resolves the effective `BranchScope` of a role policy, ensuring empty `branch_ids`
/// on non-admin roles never expand to `ALL_BRANCHES`.
pub fn effective_branch_scope_for_role(policy: &RolePermissionPolicy) -> BranchScope {
    if let Some(ref raw) = policy.branch_scope {
        if let Some(parsed) = BranchScope::parse_str(raw) {
            if parsed != BranchScope::Inherit {
                return parsed;
            }
        }
    }
    if !policy.branch_ids.is_empty() {
        return BranchScope::SpecificBranches;
    }
    if policy.role.eq_ignore_ascii_case("Admin")
        || policy.role.eq_ignore_ascii_case("Viewer")
        || is_super_admin_role(&policy.role)
    {
        BranchScope::AllBranches
    } else {
        BranchScope::OwnBranch
    }
}

/// Synthesizes a safe built-in baseline policy when a role document is not explicitly stored in DB.
pub fn synthesize_safe_role_baseline(tenant_id: &str, role: &str) -> Option<RolePermissionPolicy> {
    let trimmed = role.trim();
    if trimmed.eq_ignore_ascii_case("User") {
        Some(default_user_policy(tenant_id, None))
    } else if trimmed.eq_ignore_ascii_case("Operator") {
        Some(default_operator_policy(tenant_id, None))
    } else if trimmed.eq_ignore_ascii_case("Admin") {
        Some(default_admin_policy(tenant_id, None))
    } else if trimmed.eq_ignore_ascii_case("Viewer") {
        Some(default_viewer_policy(tenant_id, None))
    } else if trimmed.eq_ignore_ascii_case("Cashier") {
        Some(default_cashier_policy(tenant_id, Vec::new(), None))
    } else {
        None
    }
}

fn expand_catalog_actions_for_resource(canon_res: &str) -> Vec<String> {
    if let Some(entry) = catalog_entry_for(canon_res) {
        let mut acts: Vec<String> = entry
            .basic_actions
            .iter()
            .chain(entry.domain_actions.iter())
            .map(|s| (*s).to_string())
            .collect();
        acts.sort();
        acts.dedup();
        acts
    } else {
        vec![
            action::CREATE.to_string(),
            action::READ.to_string(),
            action::UPDATE.to_string(),
            action::DELETE.to_string(),
        ]
    }
}

fn push_unique_action(list: &mut Vec<String>, act: &str) {
    if !list.iter().any(|existing| existing.eq_ignore_ascii_case(act)) {
        list.push(act.to_string());
    }
}

/// Resolves `Role Baseline + User Override` into a deterministic `EffectivePermissionPolicy`.
pub fn resolve_effective_policy(
    tenant_id: &str,
    user_id: Option<i32>,
    role: &str,
    assigned_branch_id: Option<&str>,
    role_policy: Option<&RolePermissionPolicy>,
    user_override: Option<&UserPermissionOverride>,
) -> EffectivePermissionPolicy {
    let norm_tenant = normalize_tenant_id(tenant_id);
    let clean_role = role.trim().to_string();
    let uid_str = user_id.map(|i| i.to_string()).unwrap_or_default();
    let clean_assigned_branch = assigned_branch_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if is_super_admin_role(&clean_role) {
        return EffectivePermissionPolicy {
            schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
            scope_type: EFFECTIVE_SCOPE_TYPE.to_string(),
            tenant_id: norm_tenant,
            user_id: uid_str,
            role: PLATFORM_SUPER_ADMIN_ROLE.to_string(),
            status: "ACTIVE".to_string(),
            assigned_branch_id: clean_assigned_branch,
            branch_scope: BranchScope::AllBranches.as_str().to_string(),
            branch_ids: vec!["*".to_string()],
            has_user_override: false,
            allow: BTreeMap::new(),
            deny: BTreeMap::new(),
            require_audit: Vec::new(),
            super_admin: true,
        };
    }

    let synthesized_opt = if role_policy.is_none() {
        synthesize_safe_role_baseline(&norm_tenant, &clean_role)
    } else {
        None
    };
    let baseline = role_policy
        .cloned()
        .or(synthesized_opt)
        .unwrap_or_else(|| RolePermissionPolicy {
            schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
            tenant_id: norm_tenant.clone(),
            role: clean_role.clone(),
            status: "INACTIVE".to_string(),
            branch_scope: Some(BranchScope::OwnBranch.as_str().to_string()),
            branch_ids: Vec::new(),
            allow: BTreeMap::new(),
            deny: BTreeMap::new(),
            require_audit: Vec::new(),
            created_by: None,
            updated_by: None,
        });

    let mut eff_allow = baseline.allow.clone();
    let mut eff_deny = baseline.deny.clone();
    let mut eff_audit = baseline.require_audit.clone();

    let mut effective_status = baseline.status.clone();
    let active_override = user_override.filter(|ov| {
        if ov.status.eq_ignore_ascii_case("INACTIVE") {
            effective_status = "INACTIVE".to_string();
            false
        } else {
            true
        }
    });

    if let Some(ov) = active_override {
        // Step 1: User override explicit allow grants permissions AND clears matching role deny
        for (raw_res, acts) in &ov.allow {
            let canon_res = resolve_catalog_resource_name(raw_res).unwrap_or(raw_res.as_str());
            let allow_entry = eff_allow.entry(canon_res.to_string()).or_default();
            for raw_act in acts {
                let norm_act = normalize_action_token(raw_act);
                if norm_act.is_empty() {
                    continue;
                }
                if is_system_immutable_blocked_norm(canon_res, &norm_act) {
                    continue;
                }
                push_unique_action(allow_entry, &norm_act);
            }

            if let Some(existing_deny) = eff_deny.get(canon_res).cloned() {
                let mut updated_deny = Vec::new();
                let grants_all = acts.iter().any(|a| a.trim() == action::WILDCARD);
                if !grants_all {
                    let has_wild_deny = existing_deny.iter().any(|a| a.trim() == action::WILDCARD);
                    let candidates = if has_wild_deny {
                        expand_catalog_actions_for_resource(canon_res)
                    } else {
                        existing_deny
                    };
                    for d in candidates {
                        if !acts.iter().any(|a| action_token_eq(a, &d)) {
                            updated_deny.push(d);
                        }
                    }
                }
                if updated_deny.is_empty() {
                    eff_deny.remove(canon_res);
                } else {
                    eff_deny.insert(canon_res.to_string(), updated_deny);
                }
            }
        }

        // Step 2: Explicit user override deny ALWAYS wins over both role allow and user allow
        for (raw_res, acts) in &ov.deny {
            let canon_res = resolve_catalog_resource_name(raw_res).unwrap_or(raw_res.as_str());
            let deny_entry = eff_deny.entry(canon_res.to_string()).or_default();
            for raw_act in acts {
                let norm_act = normalize_action_token(raw_act);
                if !norm_act.is_empty() {
                    push_unique_action(deny_entry, &norm_act);
                }
            }

            if canon_res == action::WILDCARD {
                let denied_all_res = acts.iter().any(|a| a.trim() == action::WILDCARD);
                if denied_all_res {
                    eff_allow.clear();
                } else {
                    let keys: Vec<String> = eff_allow.keys().cloned().collect();
                    for rk in keys {
                        if let Some(existing_allow) = eff_allow.get(&rk).cloned() {
                            let expanded = if existing_allow.iter().any(|a| a.trim() == action::WILDCARD) {
                                expand_catalog_actions_for_resource(&rk)
                            } else {
                                existing_allow
                            };
                            let kept: Vec<String> = expanded
                                .into_iter()
                                .filter(|a| !acts.iter().any(|da| action_token_eq(da, a)))
                                .collect();
                            if kept.is_empty() {
                                eff_allow.remove(&rk);
                            } else {
                                eff_allow.insert(rk, kept);
                            }
                        }
                    }
                }
            } else {
                if let Some(existing_allow) = eff_allow.get(canon_res).cloned() {
                    let denies_all = acts.iter().any(|a| a.trim() == action::WILDCARD);
                    if denies_all {
                        eff_allow.remove(canon_res);
                    } else {
                        let expanded = if existing_allow.iter().any(|a| a.trim() == action::WILDCARD) {
                            expand_catalog_actions_for_resource(canon_res)
                        } else {
                            existing_allow
                        };
                        let kept: Vec<String> = expanded
                            .into_iter()
                            .filter(|a| !acts.iter().any(|da| action_token_eq(da, a)))
                            .collect();
                        if kept.is_empty() {
                            eff_allow.remove(canon_res);
                        } else {
                            eff_allow.insert(canon_res.to_string(), kept);
                        }
                    }
                }
                // If allow had a wildcard resource `"*"` entry (e.g. Viewer) and user denies `BillResource:READ`,
                // expand `"*"` minus denied resource actions only when `allow["*"]` exists: keep runtime deny check,
                // and remove matching actions if the wildcard only had actions being denied across the board.
            }
        }

        for pair in &ov.require_audit {
            if !eff_audit.iter().any(|p| p.eq_ignore_ascii_case(pair)) {
                eff_audit.push(pair.clone());
            }
        }
    }

    let baseline_scope = effective_branch_scope_for_role(&baseline);
    let override_scope = user_override
        .and_then(|ov| BranchScope::parse_str(&ov.branch_scope))
        .filter(|s| *s != BranchScope::Inherit);
    let resolved_scope = override_scope.unwrap_or(baseline_scope);

    let mut resolved_branch_ids: Vec<String> = match resolved_scope {
        BranchScope::AllBranches => vec!["*".to_string()],
        BranchScope::OwnBranch => clean_assigned_branch
            .as_ref()
            .map(|b| vec![b.clone()])
            .unwrap_or_default(),
        BranchScope::SpecificBranches => {
            if override_scope == Some(BranchScope::SpecificBranches) {
                user_override
                    .map(|ov| ov.branch_ids.clone())
                    .unwrap_or_default()
            } else {
                baseline.branch_ids.iter().map(|b| b.to_string()).collect()
            }
        }
        BranchScope::Inherit => unreachable!("baseline_scope never resolves to INHERIT"),
    };
    let mut seen_b = HashSet::new();
    resolved_branch_ids.retain(|b| seen_b.insert(b.clone()));

    // C1 (BE-15): Non-admin explicit ALL_BRANCHES overrides grant view-only access across branches.
    // Strip BillResource mutating actions and SettingResource:MANAGE_SMS.
    if !is_super_admin_role(&clean_role)
        && !clean_role.eq_ignore_ascii_case("Admin")
        && !clean_role.eq_ignore_ascii_case("Viewer")
        && override_scope == Some(BranchScope::AllBranches)
    {
        const STRIP_BILL_ACTIONS: &[&str] = &[
            action::UPDATE,
            action::CORRECT,
            action::REPAIR_INVOICE,
            action::VOID,
            action::CANCEL,
            action::DELETE,
        ];
        if let Some(existing_allow) = eff_allow.get("BillResource").cloned() {
            let expanded = if existing_allow.iter().any(|a| a.trim() == action::WILDCARD) {
                expand_catalog_actions_for_resource("BillResource")
            } else {
                existing_allow
            };
            let kept: Vec<String> = expanded
                .into_iter()
                .filter(|a| !STRIP_BILL_ACTIONS.iter().any(|sa| action_token_eq(sa, a)))
                .collect();
            if kept.is_empty() {
                eff_allow.remove("BillResource");
            } else {
                eff_allow.insert("BillResource".to_string(), kept);
            }
        }
        let bill_deny = eff_deny.entry("BillResource".to_string()).or_default();
        for sa in STRIP_BILL_ACTIONS {
            push_unique_action(bill_deny, sa);
        }

        if let Some(existing_setting_allow) = eff_allow.get("SettingResource").cloned() {
            let expanded = if existing_setting_allow
                .iter()
                .any(|a| a.trim() == action::WILDCARD)
            {
                expand_catalog_actions_for_resource("SettingResource")
            } else {
                existing_setting_allow
            };
            let kept: Vec<String> = expanded
                .into_iter()
                .filter(|a| !action_token_eq(action::MANAGE_SMS, a))
                .collect();
            if kept.is_empty() {
                eff_allow.remove("SettingResource");
            } else {
                eff_allow.insert("SettingResource".to_string(), kept);
            }
        }
        let setting_deny = eff_deny.entry("SettingResource".to_string()).or_default();
        push_unique_action(setting_deny, action::MANAGE_SMS);
    }

    EffectivePermissionPolicy {
        schema_version: PERMISSION_SCHEMA_VERSION.to_string(),
        scope_type: EFFECTIVE_SCOPE_TYPE.to_string(),
        tenant_id: norm_tenant,
        user_id: uid_str,
        role: if baseline.role.is_empty() {
            clean_role
        } else {
            baseline.role
        },
        status: effective_status,
        assigned_branch_id: clean_assigned_branch,
        branch_scope: resolved_scope.as_str().to_string(),
        branch_ids: resolved_branch_ids,
        has_user_override: user_override.is_some(),
        allow: eff_allow,
        deny: eff_deny,
        require_audit: eff_audit,
        super_admin: false,
    }
}

#[cold]
#[inline(never)]
fn build_effective_denial_detail(
    code: PolicyDenialCode,
    canon_res: &str,
    norm_act: &str,
    tenant: &str,
    role: &str,
    branch: Option<i64>,
    branch_ids: &[String],
) -> PolicyDenialDetail {
    let allowed_branch_ids = branch_ids
        .iter()
        .filter_map(|b| b.trim().parse::<i64>().ok())
        .collect();
    build_policy_denial_detail(
        code,
        canon_res,
        norm_act,
        tenant,
        role,
        branch,
        allowed_branch_ids,
    )
}

/// Evaluates an `EffectivePermissionPolicy` (including `branchScope` semantics) and returns `None` if allowed.
pub fn evaluate_effective_policy_denial(
    p: &EffectivePermissionPolicy,
    tenant: &str,
    resource: &str,
    action_name: &str,
    branch: Option<i64>,
) -> Option<PolicyDenialDetail> {
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let mut buf = [0u8; 48];
    let norm_act_cow = normalize_action_cow(action_name, &mut buf);
    let norm_act = norm_act_cow.as_ref();

    if is_system_immutable_blocked_norm(canon_res, norm_act) {
        return Some(build_effective_denial_detail(
            PolicyDenialCode::SystemImmutableResource,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            &p.branch_ids,
        ));
    }

    if p.super_admin || is_super_admin_role(&p.role) {
        return None;
    }

    if !p.status.eq_ignore_ascii_case("ACTIVE") {
        return Some(build_effective_denial_detail(
            PolicyDenialCode::PolicyInactive,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            &p.branch_ids,
        ));
    }
    if !tenant_id_eq(&p.tenant_id, tenant) {
        return Some(build_effective_denial_detail(
            PolicyDenialCode::TenantMismatch,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            &p.branch_ids,
        ));
    }

    let scope = BranchScope::parse_str(&p.branch_scope).unwrap_or(BranchScope::OwnBranch);
    if scope != BranchScope::AllBranches && !p.branch_ids.iter().any(|b| b.trim() == "*") {
        if let Some(b) = branch {
            let mut ibuf = [0u8; 24];
            let b_str = format_i64_stack(b, &mut ibuf);
            if !p.branch_ids.iter().any(|allowed| allowed.trim() == b_str) {
                return Some(build_effective_denial_detail(
                    PolicyDenialCode::BranchNotAllowed,
                    canon_res,
                    norm_act,
                    tenant,
                    &p.role,
                    branch,
                    &p.branch_ids,
                ));
            }
        }
    }

    if action_map_matches(&p.deny, canon_res, norm_act) {
        return Some(build_effective_denial_detail(
            PolicyDenialCode::ExplicitlyDenied,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            &p.branch_ids,
        ));
    }
    if !action_map_matches(&p.allow, canon_res, norm_act) {
        return Some(build_effective_denial_detail(
            PolicyDenialCode::PermissionNotGranted,
            canon_res,
            norm_act,
            tenant,
            &p.role,
            branch,
            &p.branch_ids,
        ));
    }
    None
}

#[inline]
fn format_i64_stack(mut v: i64, buf: &mut [u8; 24]) -> &str {
    if v == 0 {
        return "0";
    }
    let neg = v < 0;
    let mut u = v.unsigned_abs();
    let mut pos = buf.len();
    while u > 0 {
        pos -= 1;
        buf[pos] = b'0' + (u % 10) as u8;
        u /= 10;
    }
    if neg {
        pos -= 1;
        buf[pos] = b'-';
    }
    let _ = &mut v;
    // SAFETY: pure ASCII digits and optional '-'.
    unsafe { std::str::from_utf8_unchecked(&buf[pos..]) }
}

#[inline]
pub fn effective_requires_audit(
    p: &EffectivePermissionPolicy,
    resource: &str,
    action_name: &str,
) -> bool {
    let canon_res = resolve_catalog_resource_name(resource).unwrap_or_else(|| resource.trim());
    let mut buf = [0u8; 48];
    let norm_act = normalize_action_cow(action_name, &mut buf);
    p.require_audit.iter().any(|pair| {
        if let Some((r, a)) = pair.split_once(':') {
            (r.eq_ignore_ascii_case(canon_res) || r.trim() == action::WILDCARD)
                && a.trim().eq_ignore_ascii_case(norm_act.as_ref())
        } else {
            false
        }
    })
}

fn parse_i64_value(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

pub fn extract_branch_id_from_value(val: &Value) -> Option<i64> {
    for key in ["branchId", "branch_id"] {
        if let Some(v) = val.get(key) {
            if let Some(id) = parse_i64_value(v) {
                return Some(id);
            }
        }
    }
    if let Some(branch_obj) = val.get("branch") {
        if let Some(id) = branch_obj.get("id").and_then(parse_i64_value) {
            return Some(id);
        }
        if let Some(id) = parse_i64_value(branch_obj) {
            return Some(id);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_evaluate_policy_denial_reasons() {
        let mut pol = default_cashier_policy("loadboard-sthaniya", vec![1], Some(1));
        assert!(evaluate_policy_denial(&pol, "loadboard-sthaniya", "BillResource", "CREATE", Some(1)).is_none());

        let denied_perm = evaluate_policy_denial(&pol, "loadboard-sthaniya", "BillResource", "DELETE", Some(1))
            .expect("delete should be denied");
        assert_eq!(denied_perm.code, PolicyDenialCode::PermissionNotGranted);
        assert_eq!(denied_perm.required_permission, "BillResource:DELETE");

        let denied_branch = evaluate_policy_denial(&pol, "loadboard-sthaniya", "BillResource", "CREATE", Some(5))
            .expect("wrong branch should be denied");
        assert_eq!(denied_branch.code, PolicyDenialCode::BranchNotAllowed);
        assert_eq!(denied_branch.allowed_branch_ids, vec![1]);

        let denied_tenant = evaluate_policy_denial(&pol, "other-tenant", "BillResource", "CREATE", Some(1))
            .expect("wrong tenant should be denied");
        assert_eq!(denied_tenant.code, PolicyDenialCode::TenantMismatch);

        pol.deny.insert("BillResource".to_string(), svec(&["CREATE"]));
        let denied_explicit = evaluate_policy_denial(&pol, "loadboard-sthaniya", "BillResource", "CREATE", Some(1))
            .expect("explicit deny should win");
        assert_eq!(denied_explicit.code, PolicyDenialCode::ExplicitlyDenied);

        pol.deny.clear();
        pol.allow.insert("AuditTrailResource".to_string(), svec(&["UPDATE"]));
        let denied_immutable = evaluate_policy_denial(&pol, "loadboard-sthaniya", "AuditTrailResource", "UPDATE", None)
            .expect("immutable log write should be denied");
        assert_eq!(denied_immutable.code, PolicyDenialCode::SystemImmutableResource);

        pol.status = "INACTIVE".to_string();
        let denied_inactive = evaluate_policy_denial(&pol, "loadboard-sthaniya", "BillResource", "CREATE", Some(1))
            .expect("inactive policy should be denied");
        assert_eq!(denied_inactive.code, PolicyDenialCode::PolicyInactive);

        // Empty tenant_id normalization parity & super admin bypass
        assert!(tenant_id_eq("  ", ""));
        assert!(tenant_id_eq("Loadboard sthaniya", "loadboard-sthaniya"));
        assert!(!tenant_id_eq("", "loadboard-sthaniya"));
    }

    #[test]
    fn test_effective_policy_precedence_and_branch_scope_matrix() {
        let user_base = default_user_policy("loadboard-sthaniya", Some(1));
        // 1. Default User with no override: OWN_BRANCH -> branchIds: ["3"], BillResource:READ denied
        let eff_default = resolve_effective_policy(
            "loadboard-sthaniya",
            Some(2),
            "User",
            Some("3"),
            Some(&user_base),
            None,
        );
        assert_eq!(eff_default.scope_type, "EFFECTIVE");
        assert_eq!(eff_default.branch_scope, "OWN_BRANCH");
        assert_eq!(eff_default.branch_ids, vec!["3".to_string()]);
        assert!(!eff_default.has_user_override);
        assert!(evaluate_effective_policy_denial(
            &eff_default,
            "loadboard-sthaniya",
            "BillResource",
            "CREATE",
            Some(3),
        )
        .is_none());
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_default,
                "loadboard-sthaniya",
                "BillResource",
                "CREATE",
                Some(4),
            )
            .unwrap()
            .code,
            PolicyDenialCode::BranchNotAllowed
        );
        assert!(evaluate_effective_policy_denial(
            &eff_default,
            "loadboard-sthaniya",
            "BillResource",
            "READ",
            Some(3),
        )
        .is_none());
        assert!(evaluate_effective_policy_denial(
            &eff_default,
            "loadboard-sthaniya",
            "ReportResource",
            "READ",
            Some(3),
        )
        .is_none());
        assert!(evaluate_effective_policy_denial(
            &eff_default,
            "loadboard-sthaniya",
            "ReportResource",
            "EXPORT",
            Some(3),
        )
        .is_none());
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_default,
                "loadboard-sthaniya",
                "BillResource",
                "UPDATE",
                Some(3),
            )
            .unwrap()
            .code,
            PolicyDenialCode::ExplicitlyDenied
        );

        // 2. Empty assignedBranchId on OWN_BRANCH never means all branches
        let eff_unassigned = resolve_effective_policy(
            "loadboard-sthaniya",
            Some(2),
            "User",
            None,
            Some(&user_base),
            None,
        );
        assert!(eff_unassigned.branch_ids.is_empty());
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_unassigned,
                "loadboard-sthaniya",
                "BillResource",
                "CREATE",
                Some(3),
            )
            .unwrap()
            .code,
            PolicyDenialCode::BranchNotAllowed
        );

        // 3. Explicit user allow overrides inherited role deny; explicit user deny beats both allow and role allow
        let mut ov = UserPermissionOverride {
            schema_version: "1.0".to_string(),
            scope_type: "USER_OVERRIDE".to_string(),
            tenant_id: "Loadboard sthaniya".to_string(),
            user_id: "2".to_string(),
            status: "ACTIVE".to_string(),
            branch_scope: "SPECIFIC_BRANCHES".to_string(),
            branch_ids: vec!["3".to_string(), "4".to_string()],
            allow: {
                let mut m = BTreeMap::new();
                m.insert(
                    "BillResource".to_string(),
                    svec(&["READ", "REPAIR_INVOICE", "PRINT"]),
                );
                m
            },
            deny: {
                let mut m = BTreeMap::new();
                m.insert("BillResource".to_string(), svec(&["PRINT"]));
                m
            },
            require_audit: svec(&["BillResource:REPAIR_INVOICE"]),
            updated_by: Some(1),
            updated_at: None,
        };
        assert!(normalize_and_validate_user_override(&mut ov).is_ok());
        let eff_overridden = resolve_effective_policy(
            "loadboard-sthaniya",
            Some(2),
            "User",
            Some("3"),
            Some(&user_base),
            Some(&ov),
        );
        assert!(eff_overridden.has_user_override);
        assert_eq!(eff_overridden.branch_scope, "SPECIFIC_BRANCHES");
        assert_eq!(
            eff_overridden.branch_ids,
            vec!["3".to_string(), "4".to_string()]
        );
        // User allow cleared role deny on READ & REPAIR_INVOICE
        assert!(evaluate_effective_policy_denial(
            &eff_overridden,
            "loadboard-sthaniya",
            "BillResource",
            "READ",
            Some(4),
        )
        .is_none());
        assert!(evaluate_effective_policy_denial(
            &eff_overridden,
            "loadboard-sthaniya",
            "BillResource",
            "REPAIR_INVOICE",
            Some(3),
        )
        .is_none());
        // Branch 5 still denied
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_overridden,
                "loadboard-sthaniya",
                "BillResource",
                "READ",
                Some(5),
            )
            .unwrap()
            .code,
            PolicyDenialCode::BranchNotAllowed
        );
        // User deny overrides both role baseline allow and user override allow for PRINT
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_overridden,
                "loadboard-sthaniya",
                "BillResource",
                "PRINT",
                Some(3),
            )
            .unwrap()
            .code,
            PolicyDenialCode::ExplicitlyDenied
        );
        assert!(effective_requires_audit(
            &eff_overridden,
            "BillResource",
            "REPAIR_INVOICE"
        ));

        // 4. ALL_BRANCHES override yields ["*"]
        let mut ov_all = ov.clone();
        ov_all.branch_scope = "ALL_BRANCHES".to_string();
        ov_all.branch_ids.clear();
        assert!(normalize_and_validate_user_override(&mut ov_all).is_ok());
        let eff_all = resolve_effective_policy(
            "loadboard-sthaniya",
            Some(2),
            "User",
            Some("3"),
            Some(&user_base),
            Some(&ov_all),
        );
        assert_eq!(eff_all.branch_scope, "ALL_BRANCHES");
        assert_eq!(eff_all.branch_ids, vec!["*".to_string()]);
        assert!(evaluate_effective_policy_denial(
            &eff_all,
            "loadboard-sthaniya",
            "BillResource",
            "READ",
            Some(99),
        )
        .is_none());
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_all,
                "loadboard-sthaniya",
                "BillResource",
                "REPAIR_INVOICE",
                Some(99),
            )
            .unwrap()
            .code,
            PolicyDenialCode::ExplicitlyDenied
        );
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_all,
                "loadboard-sthaniya",
                "BillResource",
                "UPDATE",
                Some(99),
            )
            .unwrap()
            .code,
            PolicyDenialCode::ExplicitlyDenied
        );
        assert_eq!(
            evaluate_effective_policy_denial(
                &eff_all,
                "loadboard-sthaniya",
                "SettingResource",
                "MANAGE_SMS",
                None,
            )
            .unwrap()
            .code,
            PolicyDenialCode::ExplicitlyDenied
        );

        // 5. SPECIFIC_BRANCHES with empty branchIds fails validation
        let mut bad_ov = ov.clone();
        bad_ov.branch_scope = "SPECIFIC_BRANCHES".to_string();
        bad_ov.branch_ids = Vec::new();
        assert!(normalize_and_validate_user_override(&mut bad_ov).is_err());

        // 6. Immutable audit writes rejected even in user override
        let mut imm_ov = ov;
        imm_ov.allow.insert("AuditTrailResource".to_string(), svec(&["DELETE"]));
        assert!(normalize_and_validate_user_override(&mut imm_ov).is_err());
    }

    #[test]
    fn test_default_admin_policy_allows_billing_rule_create_update_within_tenant_only() {
        let admin_pol = default_admin_policy("tenant-a", Some(1));
        assert_eq!(
            admin_pol.branch_scope.as_deref(),
            Some(BranchScope::AllBranches.as_str())
        );

        for assigned_branch in [None, Some("2"), Some("13")] {
            let eff = resolve_effective_policy(
                "tenant-a",
                Some(42),
                "Admin",
                assigned_branch,
                Some(&admin_pol),
                None,
            );
            assert_eq!(eff.branch_scope, "ALL_BRANCHES");

            for target_branch in [None, Some(1), Some(2), Some(99)] {
                for act in [
                    action::CREATE,
                    action::READ,
                    action::UPDATE,
                    action::ACTIVATE,
                    action::DEACTIVATE,
                ] {
                    assert!(
                        evaluate_effective_policy_denial(
                            &eff,
                            "tenant-a",
                            "BillingRuleResource",
                            act,
                            target_branch,
                        )
                        .is_none(),
                        "Admin (assigned={assigned_branch:?}) should allow BillingRuleResource:{act} on tenant-a branch={target_branch:?}"
                    );
                }
            }

            assert_eq!(
                evaluate_effective_policy_denial(
                    &eff,
                    "tenant-a",
                    "BillingRuleResource",
                    action::DELETE,
                    Some(2),
                )
                .unwrap()
                .code,
                PolicyDenialCode::ExplicitlyDenied
            );

            for act in [action::CREATE, action::UPDATE] {
                assert_eq!(
                    evaluate_effective_policy_denial(
                        &eff,
                        "tenant-b",
                        "BillingRuleResource",
                        act,
                        Some(1),
                    )
                    .unwrap()
                    .code,
                    PolicyDenialCode::TenantMismatch
                );
            }
        }

        let user_pol = default_user_policy("tenant-a", Some(1));
        let op_pol = default_operator_policy("tenant-a", Some(1));
        let cashier_pol = default_cashier_policy("tenant-a", vec![1], Some(1));
        let viewer_pol = default_viewer_policy("tenant-a", Some(1));
        for pol in [&user_pol, &op_pol, &cashier_pol, &viewer_pol] {
            for act in [action::CREATE, action::UPDATE] {
                assert!(
                    evaluate_policy_denial(pol, "tenant-a", "BillingRuleResource", act, Some(1))
                        .is_some(),
                    "Role {} must remain denied for BillingRuleResource:{act}",
                    pol.role
                );
            }
        }
    }

    #[test]
    fn perf_narayani_auth_hot_paths() {
        let token = crate::create_jwt_with_role("admin@test.com", &narayani_core::Roles::Admin)
            .expect("create jwt");
        let pol = default_cashier_policy("loadboard-sthaniya", vec![1, 2], Some(1));
        let store = crate::RevokedTokenStore::new();
        let iters = 10_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for _ in 0..iters {
            let claims = crate::verify_jwt(&token).expect("cached verify jwt");
            let revoked = store.is_revoked(&token);
            assert!(!revoked);
            sink = sink.wrapping_add(claims.sub.len());
            sink = sink.wrapping_add(usize::from(
                evaluate_policy_denial(&pol, "loadboard-sthaniya", "BillResource", "CREATE", Some(1))
                    .is_none(),
            ));
        }
        let elapsed = t0.elapsed();
        assert!(std::hint::black_box(sink) > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-auth] verify_and_policy iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }
}
