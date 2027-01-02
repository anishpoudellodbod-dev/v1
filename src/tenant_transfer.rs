use crate::audit::{self, AuditAction, AuditCategory, HttpAuditEvent};
use crate::permissions;
use crate::resource::{DatabaseResource, ResourceName};
use crate::roles::Roles;
use crate::ServerData;
use actix_web::http::{header, StatusCode};
use actix_web::{web, HttpRequest, HttpResponse};
use chrono::Utc;
use narayani_auth::{normalize_and_validate_policy, normalize_tenant_id, RolePermissionPolicy};
use narayani_core::{
    extract_branch_code, extract_branch_name, extract_sangh_branch_from_resource,
    extract_setting_sangh_code, extract_user_email, extract_user_sthaniya_branches,
    extract_vehicle_category_name, find_branch_resource_conflict, find_setting_sangh_code_conflict,
    find_user_email_conflict, find_vehicle_category_name_conflict, normalize_tenant_slug,
    sangh_branch_list_matches, sangh_branch_token_matches, setting_has_explicit_empty_sangh_code,
    validate_branch_resource_payload,
};
use narayani_storage::VehicleDistinctLinkRow;
use narayani_vehicle_history::VehicleHistoryChain;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

pub const TENANT_BUNDLE_SCHEMA_VERSION: u32 = 1;
pub const MAX_TENANT_IMPORT_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantExportQuery {
    #[serde(alias = "sanghBranch", alias = "tenantId", alias = "tenantSlug", alias = "sangh_branch", alias = "tenant_id")]
    pub tenant: Option<String>,
    #[serde(default, alias = "include_logs")]
    pub include_logs: Option<bool>,
    #[serde(default, alias = "include_files")]
    pub include_files: Option<bool>,
    #[serde(default)]
    pub pretty: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantImportQuery {
    #[serde(default, alias = "dry_run")]
    pub dry_run: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantBundleIdentity {
    pub name: String,
    pub slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sangh_code: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantExportSummary {
    pub resource_counts: BTreeMap<String, usize>,
    pub auxiliary_counts: BTreeMap<String, usize>,
    pub total_resources: usize,
    pub total_auxiliary: usize,
    pub include_logs: bool,
    pub include_files: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantBundleResources {
    #[serde(default)]
    pub billing_entity_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub branch_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub vehicle_category_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub billing_rule_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub setting_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub user_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub permission_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub vehicle_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub vehicle_history_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub member_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub bill_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub archived_bill_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub report_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub file_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub action_logs_resource: Vec<DatabaseResource>,
    #[serde(default)]
    pub audit_trail_resource: Vec<DatabaseResource>,
}

impl TenantBundleResources {
    fn counts(&self) -> BTreeMap<String, usize> {
        let mut m = BTreeMap::new();
        m.insert("BillingEntityResource".to_string(), self.billing_entity_resource.len());
        m.insert("BranchResource".to_string(), self.branch_resource.len());
        m.insert("VehicleCategoryResource".to_string(), self.vehicle_category_resource.len());
        m.insert("BillingRuleResource".to_string(), self.billing_rule_resource.len());
        m.insert("SettingResource".to_string(), self.setting_resource.len());
        m.insert("UserResource".to_string(), self.user_resource.len());
        m.insert("PermissionResource".to_string(), self.permission_resource.len());
        m.insert("VehicleResource".to_string(), self.vehicle_resource.len());
        m.insert("VehicleHistoryResource".to_string(), self.vehicle_history_resource.len());
        m.insert("MemberResource".to_string(), self.member_resource.len());
        m.insert("BillResource".to_string(), self.bill_resource.len());
        m.insert("ArchivedBillResource".to_string(), self.archived_bill_resource.len());
        m.insert("ReportResource".to_string(), self.report_resource.len());
        m.insert("FileResource".to_string(), self.file_resource.len());
        m.insert("ActionLogsResource".to_string(), self.action_logs_resource.len());
        m.insert("AuditTrailResource".to_string(), self.audit_trail_resource.len());
        m
    }

    fn total(&self) -> usize {
        self.billing_entity_resource.len()
            + self.branch_resource.len()
            + self.vehicle_category_resource.len()
            + self.billing_rule_resource.len()
            + self.setting_resource.len()
            + self.user_resource.len()
            + self.permission_resource.len()
            + self.vehicle_resource.len()
            + self.vehicle_history_resource.len()
            + self.member_resource.len()
            + self.bill_resource.len()
            + self.archived_bill_resource.len()
            + self.report_resource.len()
            + self.file_resource.len()
            + self.action_logs_resource.len()
            + self.audit_trail_resource.len()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExportedMemberNumberAssignment {
    pub tenant_slug: String,
    pub vehicle_key: String,
    pub sangh_code: String,
    pub branch_code: String,
    pub seq: i32,
    pub member_number: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExportedMemberNumberSequence {
    pub sangh_code: String,
    pub branch_code: String,
    pub last_seq: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExportedBillReceiptSequence {
    pub tenant_slug: String,
    pub branch_code: String,
    pub billing_entity_id: String,
    pub fiscal_year: String,
    pub last_seq: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExportedVehicleDistinctLink {
    pub tenant_slug: String,
    pub pair_hash: String,
    pub source_vehicle_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_tqms_vehicle_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_canonical_plate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marked_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantBundleAuxiliary {
    #[serde(default)]
    pub member_number_assignments: Vec<ExportedMemberNumberAssignment>,
    #[serde(default)]
    pub member_number_sequences: Vec<ExportedMemberNumberSequence>,
    #[serde(default)]
    pub bill_receipt_sequences: Vec<ExportedBillReceiptSequence>,
    #[serde(default)]
    pub vehicle_distinct_links: Vec<ExportedVehicleDistinctLink>,
}

impl TenantBundleAuxiliary {
    fn counts(&self) -> BTreeMap<String, usize> {
        let mut m = BTreeMap::new();
        m.insert("memberNumberAssignments".to_string(), self.member_number_assignments.len());
        m.insert("memberNumberSequences".to_string(), self.member_number_sequences.len());
        m.insert("billReceiptSequences".to_string(), self.bill_receipt_sequences.len());
        m.insert("vehicleDistinctLinks".to_string(), self.vehicle_distinct_links.len());
        m
    }

    fn total(&self) -> usize {
        self.member_number_assignments.len()
            + self.member_number_sequences.len()
            + self.bill_receipt_sequences.len()
            + self.vehicle_distinct_links.len()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantExportBundle {
    pub schema_version: u32,
    pub exported_at: String,
    pub tenant: TenantBundleIdentity,
    #[serde(default)]
    pub summary: TenantExportSummary,
    #[serde(default)]
    pub resources: TenantBundleResources,
    #[serde(default)]
    pub auxiliary: TenantBundleAuxiliary,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantImportRequest {
    #[serde(default, alias = "dry_run")]
    pub dry_run: Option<bool>,
    #[serde(default, alias = "target_tenant_name")]
    pub target_tenant_name: Option<String>,
    #[serde(default, alias = "target_sangh_code")]
    pub target_sangh_code: Option<String>,
    #[serde(default, alias = "allow_existing_tenant_merge")]
    pub allow_existing_tenant_merge: Option<bool>,
    pub bundle: TenantExportBundle,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationIssue {
    pub code: String,
    pub resource: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CollisionIssue {
    pub code: String,
    pub resource: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub existing_id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportWarning {
    pub code: String,
    pub resource: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<i32>,
    pub message: String,
}

#[derive(Debug, Default)]
struct IdMaps {
    billing_entity: HashMap<i32, i32>,
    branch: HashMap<i32, i32>,
    vehicle_category: HashMap<i32, i32>,
    billing_rule: HashMap<i32, i32>,
    user: HashMap<i32, i32>,
    vehicle: HashMap<i32, i32>,
    bill: HashMap<i32, i32>,
}

const TENANT_RESOURCE_TABLES: [ResourceName; 16] = [
    ResourceName::BillingEntityResource,
    ResourceName::BranchResource,
    ResourceName::VehicleCategoryResource,
    ResourceName::BillingRuleResource,
    ResourceName::SettingResource,
    ResourceName::UserResource,
    ResourceName::PermissionResource,
    ResourceName::VehicleResource,
    ResourceName::VehicleHistoryResource,
    ResourceName::MemberResource,
    ResourceName::BillResource,
    ResourceName::ArchivedBillResource,
    ResourceName::ReportResource,
    ResourceName::FileResource,
    ResourceName::ActionLogsResource,
    ResourceName::AuditTrailResource,
];

fn super_admin_denied(req: &HttpRequest, summary: &str) -> HttpResponse {
    permissions::forbidden_response(permissions::build_role_denied_body(
        permissions::caller_role_name(req).as_deref(),
        &[Roles::SuperAdmin],
        Some(format!("{} {}", req.method(), req.path())),
        Some("PlatformTenantTransfer"),
        Some(permissions::action::READ),
        Some(summary),
    ))
}

#[inline]
fn is_live_resource(res: &DatabaseResource) -> bool {
    crate::http_cache::is_non_null_tombstone(res)
}

fn is_pdf_template_setting(inner: &Value) -> bool {
    inner
        .get("key")
        .and_then(Value::as_str)
        .is_some_and(|k| k.trim().eq_ignore_ascii_case("pdf-template"))
        || inner.get("pdfTemplate").is_some()
}

fn extract_user_role_str(inner: &Value) -> Option<String> {
    for key in ["role", "Role", "userRole", "user_role"] {
        if let Some(s) = inner.get(key).and_then(Value::as_str) {
            let t = s.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    None
}

fn is_super_admin_user_resource(res: &DatabaseResource) -> bool {
    res.inner_content
        .as_ref()
        .and_then(extract_user_role_str)
        .is_some_and(|r| narayani_auth::is_super_admin_role(&r))
}

fn user_belongs_to_tenant(res: &DatabaseResource, tenant_name: &str) -> bool {
    let (branches, all_branches) = extract_user_sthaniya_branches(res);
    if all_branches {
        return false;
    }
    if branches.is_empty() {
        return extract_sangh_branch_from_resource(res)
            .is_some_and(|b| sangh_branch_list_matches(&b, tenant_name));
    }
    branches
        .iter()
        .any(|b| sangh_branch_token_matches(b, tenant_name))
}

fn resource_matches_tenant(resource_name: ResourceName, res: &DatabaseResource, tenant_name: &str) -> bool {
    if !is_live_resource(res) {
        return false;
    }
    if resource_name == ResourceName::UserResource {
        if is_super_admin_user_resource(res) {
            return false;
        }
        return user_belongs_to_tenant(res, tenant_name);
    }
    extract_sangh_branch_from_resource(res)
        .is_some_and(|b| sangh_branch_list_matches(&b, tenant_name))
}

fn parse_export_tenant(req: &HttpRequest, query: &TenantExportQuery) -> Result<(String, String), String> {
    let raw = query
        .tenant
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            req.headers()
                .get("x-sangh-branch")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            req.headers()
                .get("x-tenant-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .ok_or_else(|| {
            "Query parameter 'tenant' (or header 'X-Sangh-Branch' / 'X-Tenant-Id') is required"
                .to_string()
        })?;
    let slug = normalize_tenant_slug(raw);
    if slug.is_empty() {
        return Err(
            "Tenant identifier must contain at least one ASCII alphanumeric character".to_string(),
        );
    }
    Ok((raw.to_string(), slug))
}

fn sort_by_id(rows: &mut [DatabaseResource]) {
    rows.sort_by_key(|r| r.id.unwrap_or(0));
}

fn sanitize_filename_slug(slug: &str) -> String {
    let out: String = slug
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    if out.is_empty() {
        "tenant".to_string()
    } else {
        out
    }
}

fn extract_str_field(inner: &Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(val) = inner.get(*key) {
            if let Some(s) = narayani_core::extract_string_or_int(Some(val)) {
                let t = s.trim();
                if !t.is_empty() {
                    return Some(t.to_string());
                }
            }
        }
    }
    None
}

fn extract_i32_field(val: &Value) -> Option<i32> {
    match val {
        Value::Number(n) => n.as_i64().and_then(|v| i32::try_from(v).ok()),
        Value::String(s) => s.trim().parse::<i32>().ok(),
        _ => None,
    }
}

fn extract_vehicle_tqms_id(inner: &Value) -> Option<String> {
    extract_str_field(inner, &["tqmsVehicleId", "VehicleId", "vehicleId", "vehicle_id"])
}

fn extract_vehicle_uid_from_value(inner: &Value) -> Option<String> {
    extract_str_field(inner, &["vehicleUid", "vehicle_uid"])
}

fn is_merged_vehicle(inner: &Value) -> bool {
    let status_merged = inner
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("MERGED"));
    let meta_merged = inner
        .get("operationalMetadata")
        .and_then(|m| m.get("mergedIntoId").or_else(|| m.get("mergedInto")))
        .is_some_and(|v| !v.is_null());
    status_merged || meta_merged
}

fn extract_bill_receipt_number(inner: &Value) -> Option<String> {
    extract_str_field(
        inner,
        &["receiptNumber", "receiptNo", "receipt_number", "billNumber", "billNo"],
    )
}

fn extract_bill_branch_key(res: &DatabaseResource) -> String {
    let inner = res.inner_content.as_ref();
    let code = inner
        .and_then(|v| extract_str_field(v, &["branchCode", "branch_code"]))
        .or_else(|| extract_sangh_branch_from_resource(res));
    code.unwrap_or_default().trim().to_ascii_uppercase()
}

fn extract_bill_entity_key(inner: &Value) -> String {
    let raw = extract_str_field(
        inner,
        &["billingEntityId", "billing_entity_id", "billingEntity"],
    )
    .unwrap_or_else(|| "DEFAULT".to_string());
    if raw.trim().is_empty() {
        "DEFAULT".to_string()
    } else {
        raw.trim().to_ascii_uppercase()
    }
}

fn extract_bill_fiscal_year_key(inner: &Value) -> String {
    let raw = extract_str_field(inner, &["fiscalYear", "fiscal_year"]).unwrap_or_default();
    if raw.trim().is_empty() {
        String::new()
    } else {
        narayani_date::canonical_fiscal_year_short(raw.trim())
    }
}

fn parse_trailing_seq(receipt_number: &str) -> Option<i32> {
    let digits: String = receipt_number
        .trim()
        .chars()
        .rev()
        .take_while(|c| c.is_ascii_digit())
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse::<i32>().ok()
    }
}

fn parse_member_number_parts(member_number: &str) -> Option<(String, String, i32)> {
    let trimmed = member_number.trim();
    let last_dash = trimmed.rfind('-')?;
    let seq_str = &trimmed[last_dash + 1..];
    let seq = seq_str.parse::<i32>().ok()?;
    if seq <= 0 {
        return None;
    }
    let prefix = &trimmed[..last_dash];
    let second_last_dash = prefix.rfind('-')?;
    let sangh = prefix[..second_last_dash].trim();
    let branch = prefix[second_last_dash + 1..].trim();
    if sangh.is_empty() || branch.is_empty() {
        return None;
    }
    Some((sangh.to_string(), branch.to_string(), seq))
}

fn rewrite_member_number_prefix(raw: &str, new_sangh_code: &str) -> Option<String> {
    let (_, branch, seq) = parse_member_number_parts(raw)?;
    Some(format!("{new_sangh_code}-{branch}-{seq}"))
}

fn parse_permission_policy_or_override(
    res: &DatabaseResource,
) -> Result<ParsedPermission, String> {
    let inner = res
        .inner_content
        .as_ref()
        .filter(|v| !v.is_null())
        .ok_or_else(|| "PermissionResource inner_content is required".to_string())?;
    let obj = inner
        .as_object()
        .ok_or_else(|| "PermissionResource inner_content must be a JSON object".to_string())?;

    let scope_str = obj
        .get("scope")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let is_override = scope_str.eq_ignore_ascii_case("USER_OVERRIDE")
        || (obj.contains_key("userId") && !obj.contains_key("role"));

    if is_override {
        let tenant_id = obj
            .get("tenantId")
            .or_else(|| obj.get("sanghBranch"))
            .and_then(Value::as_str)
            .map(normalize_tenant_id)
            .or_else(|| extract_sangh_branch_from_resource(res).map(|b| normalize_tenant_id(&b)))
            .unwrap_or_default();
        let user_id = obj
            .get("userId")
            .and_then(extract_i32_field)
            .ok_or_else(|| "USER_OVERRIDE PermissionResource requires valid integer 'userId'".to_string())?;
        Ok(ParsedPermission::UserOverride { tenant_id, user_id })
    } else {
        let mut pol: RolePermissionPolicy = serde_json::from_value(inner.clone())
            .map_err(|e| format!("Invalid RolePermissionPolicy: {e}"))?;
        normalize_and_validate_policy(&mut pol)
            .map_err(|errs| format!("Invalid RolePermissionPolicy: {}", errs.join("; ")))?;
        if pol.role.trim().is_empty() {
            return Err("RolePermissionPolicy requires a non-empty 'role'".to_string());
        }
        Ok(ParsedPermission::RolePolicy(pol))
    }
}

enum ParsedPermission {
    RolePolicy(RolePermissionPolicy),
    UserOverride { tenant_id: String, user_id: i32 },
}

fn rewrite_branch_fields_in_value(val: &mut Value, target_name: &str, target_slug: &str) {
    if let Some(obj) = val.as_object_mut() {
        for key in ["sanghBranch", "SanghBranch", "sangh_branch"] {
            if obj.contains_key(key) {
                obj.insert(key.to_string(), Value::String(target_name.to_string()));
            }
        }
        if let Some(integrations) = obj.get_mut("integrations").and_then(Value::as_object_mut) {
            if let Some(tqms) = integrations.get_mut("tqms").and_then(Value::as_object_mut) {
                if tqms.contains_key("SanghBranch") {
                    tqms.insert("SanghBranch".to_string(), Value::String(target_name.to_string()));
                }
            }
        }
        if let Some(tpl) = obj.get_mut("pdfTemplate").and_then(Value::as_object_mut) {
            if let Some(manifest) = tpl.get_mut("manifest").and_then(Value::as_object_mut) {
                manifest.insert("branchName".to_string(), Value::String(target_name.to_string()));
                manifest.insert("branchSlug".to_string(), Value::String(target_slug.to_string()));
                if let Some(aliases) = manifest.get_mut("aliases").and_then(Value::as_array_mut) {
                    if !aliases.iter().any(|a| {
                        a.as_str()
                            .is_some_and(|s| normalize_tenant_slug(s) == target_slug)
                    }) {
                        aliases.push(Value::String(target_name.to_string()));
                    }
                }
            }
        } else if obj
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|k| k.trim().eq_ignore_ascii_case("pdf-template"))
        {
            if let Some(manifest) = obj.get_mut("manifest").and_then(Value::as_object_mut) {
                manifest.insert("branchName".to_string(), Value::String(target_name.to_string()));
                manifest.insert("branchSlug".to_string(), Value::String(target_slug.to_string()));
                if let Some(aliases) = manifest.get_mut("aliases").and_then(Value::as_array_mut) {
                    if !aliases.iter().any(|a| {
                        a.as_str()
                            .is_some_and(|s| normalize_tenant_slug(s) == target_slug)
                    }) {
                        aliases.push(Value::String(target_name.to_string()));
                    }
                }
            }
        }
    }
}

fn rewrite_bundle_for_targets(
    bundle: &mut TenantExportBundle,
    target_tenant_name: Option<&str>,
    target_sangh_code: Option<&str>,
    warnings: &mut Vec<ImportWarning>,
) {
    let source_name = bundle.tenant.name.clone();
    let target_name = target_tenant_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| source_name.clone());
    let target_slug = normalize_tenant_slug(&target_name);
    let tenant_renamed = target_slug != normalize_tenant_slug(&source_name)
        || target_name != source_name;

    if tenant_renamed {
        bundle.tenant.name = target_name.clone();
        bundle.tenant.slug = target_slug.clone();

        let rewrite_list = |rows: &mut [DatabaseResource], rn: ResourceName| {
            for r in rows.iter_mut() {
                r.sangh_branch = Some(target_name.clone());
                if let Some(inner) = r.inner_content.as_mut() {
                    rewrite_branch_fields_in_value(inner, &target_name, &target_slug);
                    if rn == ResourceName::UserResource {
                        if let Some(obj) = inner.as_object_mut() {
                            for key in ["sthaniyaBranch", "SthaniyaBranch", "sthaniya_branch"] {
                                if obj.contains_key(key) {
                                    obj.insert(
                                        key.to_string(),
                                        Value::String(target_name.clone()),
                                    );
                                }
                            }
                            if let Some(arr) =
                                obj.get_mut("sthaniyaBranches").and_then(Value::as_array_mut)
                            {
                                *arr = vec![Value::String(target_name.clone())];
                            }
                        }
                    } else if rn == ResourceName::PermissionResource {
                        if let Some(obj) = inner.as_object_mut() {
                            if obj.contains_key("tenantId") {
                                obj.insert(
                                    "tenantId".to_string(),
                                    Value::String(target_slug.clone()),
                                );
                            }
                        }
                    }
                }
            }
        };

        rewrite_list(&mut bundle.resources.billing_entity_resource, ResourceName::BillingEntityResource);
        rewrite_list(&mut bundle.resources.branch_resource, ResourceName::BranchResource);
        rewrite_list(&mut bundle.resources.vehicle_category_resource, ResourceName::VehicleCategoryResource);
        rewrite_list(&mut bundle.resources.billing_rule_resource, ResourceName::BillingRuleResource);
        rewrite_list(&mut bundle.resources.setting_resource, ResourceName::SettingResource);
        rewrite_list(&mut bundle.resources.user_resource, ResourceName::UserResource);
        rewrite_list(&mut bundle.resources.permission_resource, ResourceName::PermissionResource);
        rewrite_list(&mut bundle.resources.vehicle_resource, ResourceName::VehicleResource);
        rewrite_list(&mut bundle.resources.vehicle_history_resource, ResourceName::VehicleHistoryResource);
        rewrite_list(&mut bundle.resources.member_resource, ResourceName::MemberResource);
        rewrite_list(&mut bundle.resources.bill_resource, ResourceName::BillResource);
        rewrite_list(&mut bundle.resources.archived_bill_resource, ResourceName::ArchivedBillResource);
        rewrite_list(&mut bundle.resources.report_resource, ResourceName::ReportResource);
        rewrite_list(&mut bundle.resources.file_resource, ResourceName::FileResource);
        rewrite_list(&mut bundle.resources.action_logs_resource, ResourceName::ActionLogsResource);
        rewrite_list(&mut bundle.resources.audit_trail_resource, ResourceName::AuditTrailResource);

        for a in &mut bundle.auxiliary.member_number_assignments {
            a.tenant_slug = target_slug.clone();
        }
        for s in &mut bundle.auxiliary.bill_receipt_sequences {
            s.tenant_slug = target_slug.clone();
        }
        for l in &mut bundle.auxiliary.vehicle_distinct_links {
            l.tenant_slug = target_slug.clone();
        }
    }

    if let Some(raw_code) = target_sangh_code.map(str::trim).filter(|s| !s.is_empty()) {
        let new_code = raw_code.to_string();
        let old_code = bundle.tenant.sangh_code.clone();
        bundle.tenant.sangh_code = Some(new_code.clone());
        for s in &mut bundle.resources.setting_resource {
            if let Some(inner) = s.inner_content.as_mut() {
                if !is_pdf_template_setting(inner) {
                    if let Some(obj) = inner.as_object_mut() {
                        obj.insert("sanghCode".to_string(), Value::String(new_code.clone()));
                    }
                }
            }
        }
        for a in &mut bundle.auxiliary.member_number_assignments {
            a.sangh_code = new_code.to_ascii_uppercase();
            if let Some(rewritten) = rewrite_member_number_prefix(&a.member_number, &new_code) {
                a.member_number = rewritten;
            }
        }
        for seq in &mut bundle.auxiliary.member_number_sequences {
            seq.sangh_code = new_code.to_ascii_uppercase();
        }
        for m in &mut bundle.resources.member_resource {
            if let Some(obj) = m.inner_content.as_mut().and_then(Value::as_object_mut) {
                if let Some(mn) = obj.get("memberNumber").and_then(Value::as_str).map(String::from) {
                    if let Some(rewritten) = rewrite_member_number_prefix(&mn, &new_code) {
                        obj.insert("memberNumber".to_string(), Value::String(rewritten));
                    }
                }
            }
        }
        if old_code.as_deref().is_some_and(|c| !c.eq_ignore_ascii_case(&new_code)) {
            warnings.push(ImportWarning {
                code: "SANGH_CODE_REWRITTEN".to_string(),
                resource: "TenantBundle".to_string(),
                id: None,
                message: format!(
                    "Rewrote sanghCode from '{}' to '{}' across settings, memberNumberAssignments, memberNumberSequences, and MemberResource rows.",
                    old_code.unwrap_or_default(),
                    new_code
                ),
            });
        }
    }
}

fn check_cross_tenant_rows(
    resource_name: ResourceName,
    rows: &[DatabaseResource],
    target_name: &str,
    validation_errors: &mut Vec<ValidationIssue>,
) {
    for r in rows {
        if !is_live_resource(r) {
            validation_errors.push(ValidationIssue {
                code: "INVALID_RESOURCE_CONTENT".to_string(),
                resource: resource_name.to_string(),
                id: r.id,
                field: Some("inner_content".to_string()),
                message: format!("{} row {:?} has null/missing inner_content", resource_name.to_string(), r.id),
            });
            continue;
        }
        if resource_name == ResourceName::UserResource {
            if is_super_admin_user_resource(r) {
                validation_errors.push(ValidationIssue {
                    code: "SUPER_ADMIN_IMPORT_FORBIDDEN".to_string(),
                    resource: "UserResource".to_string(),
                    id: r.id,
                    field: Some("role".to_string()),
                    message: "SuperAdmin user resources cannot be imported via tenant transfer".to_string(),
                });
                continue;
            }
            if !user_belongs_to_tenant(r, target_name) {
                validation_errors.push(ValidationIssue {
                    code: "CROSS_TENANT_CONTAMINATION".to_string(),
                    resource: "UserResource".to_string(),
                    id: r.id,
                    field: Some("sthaniyaBranch".to_string()),
                    message: format!(
                        "UserResource {:?} does not belong exclusively to target tenant '{}'",
                        r.id, target_name
                    ),
                });
            }
        } else {
            match extract_sangh_branch_from_resource(r) {
                Some(b) if sangh_branch_list_matches(&b, target_name) => {}
                other => {
                    validation_errors.push(ValidationIssue {
                        code: "CROSS_TENANT_CONTAMINATION".to_string(),
                        resource: resource_name.to_string(),
                        id: r.id,
                        field: Some("sanghBranch".to_string()),
                        message: format!(
                            "{} {:?} has sanghBranch {:?}, expected '{}'",
                            resource_name.to_string(), r.id, other, target_name
                        ),
                    });
                }
            }
        }
    }
}

pub async fn export_tenant_data_handler(
    req: HttpRequest,
    query: web::Query<TenantExportQuery>,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = Instant::now();
    if !crate::actions::is_super_admin(&req) {
        return super_admin_denied(&req, "Exporting tenant data requires SuperAdmin access.");
    }

    let (tenant_query, tenant_slug) = match parse_export_tenant(&req, &query) {
        Ok(t) => t,
        Err(msg) => {
            return HttpResponse::BadRequest().json(json!({
                "success": false,
                "error": "INVALID_TENANT_QUERY",
                "message": msg
            }));
        }
    };

    let include_logs = query.include_logs.unwrap_or(false);
    let include_files = query.include_files.unwrap_or(true);
    let pretty = query.pretty.unwrap_or(false);

    let mut resources = TenantBundleResources::default();
    let mut canonical_tenant_name: Option<String> = None;

    macro_rules! load_table {
        ($rn:expr, $target:expr) => {{
            match s_data.db.read_all_resource($rn).await {
                Ok(rows) => {
                    let mut filtered: Vec<DatabaseResource> = rows
                        .into_iter()
                        .filter(|r| resource_matches_tenant($rn, r, &tenant_query))
                        .collect();
                    if canonical_tenant_name.is_none() {
                        canonical_tenant_name = filtered
                            .iter()
                            .find_map(extract_sangh_branch_from_resource)
                            .and_then(|b| {
                                narayani_core::split_sangh_branches(&b)
                                    .into_iter()
                                    .find(|tok| sangh_branch_token_matches(tok, &tenant_query))
                            });
                    }
                    sort_by_id(&mut filtered);
                    $target = filtered;
                }
                Err(err) => {
                    return HttpResponse::InternalServerError().json(json!({
                        "success": false,
                        "error": "DB_READ_ERROR",
                        "message": format!("Failed reading {}: {err}", $rn.to_string())
                    }));
                }
            }
        }};
    }

    load_table!(ResourceName::BillingEntityResource, resources.billing_entity_resource);
    load_table!(ResourceName::BranchResource, resources.branch_resource);
    load_table!(ResourceName::VehicleCategoryResource, resources.vehicle_category_resource);
    load_table!(ResourceName::BillingRuleResource, resources.billing_rule_resource);
    load_table!(ResourceName::SettingResource, resources.setting_resource);
    load_table!(ResourceName::UserResource, resources.user_resource);
    load_table!(ResourceName::PermissionResource, resources.permission_resource);
    load_table!(ResourceName::VehicleResource, resources.vehicle_resource);
    load_table!(ResourceName::VehicleHistoryResource, resources.vehicle_history_resource);
    load_table!(ResourceName::MemberResource, resources.member_resource);
    load_table!(ResourceName::BillResource, resources.bill_resource);
    load_table!(ResourceName::ArchivedBillResource, resources.archived_bill_resource);
    load_table!(ResourceName::ReportResource, resources.report_resource);
    if include_files {
        load_table!(ResourceName::FileResource, resources.file_resource);
    }
    if include_logs {
        load_table!(ResourceName::ActionLogsResource, resources.action_logs_resource);
        load_table!(ResourceName::AuditTrailResource, resources.audit_trail_resource);
    }

    let sangh_code = resources
        .setting_resource
        .iter()
        .filter_map(|s| s.inner_content.as_ref())
        .filter(|inner| !is_pdf_template_setting(inner))
        .find_map(extract_setting_sangh_code);

    let mut auxiliary = TenantBundleAuxiliary::default();
    let mut relevant_sangh_codes: BTreeSet<String> = BTreeSet::new();
    if let Some(ref sc) = sangh_code {
        relevant_sangh_codes.insert(sc.trim().to_ascii_uppercase());
    }

    match s_data.db.load_all_member_number_assignments().await {
        Ok(rows) => {
            for (t_slug, v_key, s_code, b_code, seq, m_num) in rows {
                if t_slug.trim().eq_ignore_ascii_case(&tenant_slug) {
                    relevant_sangh_codes.insert(s_code.trim().to_ascii_uppercase());
                    auxiliary.member_number_assignments.push(ExportedMemberNumberAssignment {
                        tenant_slug: t_slug,
                        vehicle_key: v_key,
                        sangh_code: s_code,
                        branch_code: b_code,
                        seq,
                        member_number: m_num,
                    });
                }
            }
        }
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading member_number_assignments: {err}")
            }));
        }
    }

    match s_data.db.load_all_member_number_sequences().await {
        Ok(rows) => {
            for (s_code, b_code, last_seq) in rows {
                if relevant_sangh_codes.contains(&s_code.trim().to_ascii_uppercase()) {
                    auxiliary.member_number_sequences.push(ExportedMemberNumberSequence {
                        sangh_code: s_code,
                        branch_code: b_code,
                        last_seq,
                    });
                }
            }
        }
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading member_number_sequences: {err}")
            }));
        }
    }

    match s_data.db.load_all_bill_receipt_sequences().await {
        Ok(rows) => {
            for (t_slug, b_code, e_key, fy_key, last_seq) in rows {
                if t_slug.trim().eq_ignore_ascii_case(&tenant_slug) {
                    auxiliary.bill_receipt_sequences.push(ExportedBillReceiptSequence {
                        tenant_slug: t_slug,
                        branch_code: b_code,
                        billing_entity_id: e_key,
                        fiscal_year: fy_key,
                        last_seq,
                    });
                }
            }
        }
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading bill_receipt_sequences: {err}")
            }));
        }
    }

    match s_data.db.load_all_vehicle_distinct_links().await {
        Ok(rows) => {
            for row in rows {
                if row.tenant_slug.trim().eq_ignore_ascii_case(&tenant_slug) {
                    auxiliary.vehicle_distinct_links.push(ExportedVehicleDistinctLink {
                        tenant_slug: row.tenant_slug,
                        pair_hash: row.pair_hash,
                        source_vehicle_uid: row.source_vehicle_uid,
                        target_tqms_vehicle_id: row.target_tqms_vehicle_id,
                        target_canonical_plate: row.target_canonical_plate,
                        marked_by: row.marked_by,
                        reason: row.reason,
                    });
                }
            }
        }
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading vehicle_distinct_links: {err}")
            }));
        }
    }

    let total_resources = resources.total();
    let total_auxiliary = auxiliary.total();
    if total_resources == 0 && total_auxiliary == 0 {
        return HttpResponse::NotFound().json(json!({
            "success": false,
            "error": "TENANT_NOT_FOUND",
            "message": format!("No data found for tenant '{tenant_query}' (slug='{tenant_slug}')")
        }));
    }

    let tenant_name = canonical_tenant_name.unwrap_or_else(|| tenant_query.clone());
    let summary = TenantExportSummary {
        resource_counts: resources.counts(),
        auxiliary_counts: auxiliary.counts(),
        total_resources,
        total_auxiliary,
        include_logs,
        include_files,
    };

    let bundle = TenantExportBundle {
        schema_version: TENANT_BUNDLE_SCHEMA_VERSION,
        exported_at: Utc::now().to_rfc3339(),
        tenant: TenantBundleIdentity {
            name: tenant_name.clone(),
            slug: tenant_slug.clone(),
            sangh_code,
        },
        summary,
        resources,
        auxiliary,
    };

    let body = if pretty {
        serde_json::to_vec_pretty(&bundle)
    } else {
        serde_json::to_vec(&bundle)
    };
    let Ok(bytes) = body else {
        return HttpResponse::InternalServerError().json(json!({
            "success": false,
            "error": "SERIALIZE_ERROR",
            "message": "Failed to serialize tenant export bundle"
        }));
    };

    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(&req),
        category: AuditCategory::AccessControl,
        action: AuditAction::Read,
        status_code: StatusCode::OK.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PlatformTenantExport".to_string()),
        resource_id: Some(tenant_slug.clone()),
        summary: format!(
            "Exported tenant '{}' ({} resources, {} auxiliary rows, includeLogs={}, includeFiles={})",
            tenant_name, total_resources, total_auxiliary, include_logs, include_files
        ),
        branch_override: Some(tenant_name),
        ..Default::default()
    });

    let filename = format!("tenant-export-{}.json", sanitize_filename_slug(&tenant_slug));
    HttpResponse::Ok()
        .insert_header((header::CONTENT_TYPE, "application/json; charset=utf-8"))
        .insert_header((
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        ))
        .body(bytes)
}

fn parse_import_request(body: &[u8]) -> Result<TenantImportRequest, String> {
    let val: Value =
        serde_json::from_slice(body).map_err(|e| format!("Invalid JSON body: {e}"))?;
    if !val.is_object() {
        return Err("Request body must be a JSON object".to_string());
    }
    if val.get("bundle").is_some() {
        serde_json::from_value::<TenantImportRequest>(val)
            .map_err(|e| format!("Invalid TenantImportRequest payload: {e}"))
    } else {
        let bundle = serde_json::from_value::<TenantExportBundle>(val)
            .map_err(|e| format!("Invalid TenantExportBundle payload: {e}"))?;
        Ok(TenantImportRequest {
            dry_run: None,
            target_tenant_name: None,
            target_sangh_code: None,
            allow_existing_tenant_merge: None,
            bundle,
        })
    }
}

fn remap_id_value(val: &mut Value, map: &HashMap<i32, i32>) {
    match val {
        Value::Number(n) => {
            if let Some(old_id) = n.as_i64().and_then(|v| i32::try_from(v).ok()) {
                if let Some(&new_id) = map.get(&old_id) {
                    *val = Value::from(new_id);
                }
            }
        }
        Value::String(s) => {
            if let Ok(old_id) = s.trim().parse::<i32>() {
                if let Some(&new_id) = map.get(&old_id) {
                    *val = Value::String(new_id.to_string());
                }
            }
        }
        _ => {}
    }
}

fn remap_history_chain_db_ids(val: &mut Value, vehicle_id_map: &HashMap<i32, i32>) {
    let Some(obj) = val.as_object_mut() else {
        return;
    };
    for key in ["dbId", "db_id", "currentDbId", "current_db_id"] {
        if let Some(db_id_val) = obj.get_mut(key) {
            remap_id_value(db_id_val, vehicle_id_map);
        }
    }
    for key in ["knownDbIds", "known_db_ids"] {
        if let Some(arr) = obj.get_mut(key).and_then(Value::as_array_mut) {
            for elem in arr {
                remap_id_value(elem, vehicle_id_map);
            }
        }
    }
    if let Some(head) = obj.get_mut("head") {
        remap_history_chain_db_ids(head, vehicle_id_map);
    }
    if let Some(prev) = obj.get_mut("previous") {
        remap_history_chain_db_ids(prev, vehicle_id_map);
    }
    if let Some(next) = obj.get_mut("next") {
        remap_history_chain_db_ids(next, vehicle_id_map);
    }
    if let Some(nodes) = obj.get_mut("nodes").and_then(Value::as_array_mut) {
        for n in nodes {
            remap_history_chain_db_ids(n, vehicle_id_map);
        }
    }
}

fn rekey_assignment_vehicle_key(old_key: &str, vehicle_id_map: &HashMap<i32, i32>) -> String {
    if let Some(rest) = old_key.strip_prefix("db:") {
        if let Ok(old_id) = rest.trim().parse::<i32>() {
            if let Some(&new_id) = vehicle_id_map.get(&old_id) {
                return format!("db:{new_id}");
            }
        }
    }
    old_key.to_string()
}

fn extract_archived_original_bill_id(res: &DatabaseResource) -> Option<i32> {
    if let Some(ext) = res.external_content.as_ref() {
        for key in ["originalBillId", "original_bill_id", "billId", "bill_id", "sourceBillId"] {
            if let Some(id) = ext.get(key).and_then(extract_i32_field) {
                return Some(id);
            }
        }
    }
    if let Some(inner) = res.inner_content.as_ref() {
        for key in ["originalBillId", "original_bill_id", "sourceBillId"] {
            if let Some(id) = inner.get(key).and_then(extract_i32_field) {
                return Some(id);
            }
        }
    }
    None
}

fn remap_archived_bill_ids(res: &mut DatabaseResource, bill_id_map: &HashMap<i32, i32>) {
    if let Some(ext) = res.external_content.as_mut().and_then(Value::as_object_mut) {
        for key in ["originalBillId", "original_bill_id", "billId", "bill_id", "sourceBillId"] {
            if let Some(v) = ext.get_mut(key) {
                remap_id_value(v, bill_id_map);
            }
        }
    }
    if let Some(inner) = res.inner_content.as_mut().and_then(Value::as_object_mut) {
        for key in ["originalBillId", "original_bill_id", "sourceBillId"] {
            if let Some(v) = inner.get_mut(key) {
                remap_id_value(v, bill_id_map);
            }
        }
    }
}

fn remap_bill_resource_fks(res: &mut DatabaseResource, maps: &IdMaps) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["branchId", "branch_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.branch);
        }
    }
    for key in ["billingEntityId", "billing_entity_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.billing_entity);
        }
    }
    for key in ["vehicleDbId", "vehicle_db_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.vehicle);
        }
    }
    for key in ["createdByUserId", "created_by_user_id", "userId", "user_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.user);
        }
    }
    if let Some(vehicle) = obj.get_mut("vehicle").and_then(Value::as_object_mut) {
        for key in ["dbId", "db_id", "resourceId"] {
            if let Some(v) = vehicle.get_mut(key) {
                remap_id_value(v, &maps.vehicle);
            }
        }
    }
    if let Some(items) = obj.get_mut("items").and_then(Value::as_array_mut) {
        for item in items {
            if let Some(io) = item.as_object_mut() {
                for key in ["ruleId", "billingRuleId", "feeHeadId", "billing_rule_id"] {
                    if let Some(v) = io.get_mut(key) {
                        remap_id_value(v, &maps.billing_rule);
                    }
                }
            }
        }
    }
}

fn remap_vehicle_resource_fks(res: &mut DatabaseResource, maps: &IdMaps) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["branchId", "branch_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.branch);
        }
    }
    for key in ["categoryId", "vehicleCategoryId", "category_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.vehicle_category);
        }
    }
}

fn remap_branch_resource_fks(res: &mut DatabaseResource, entity_map: &HashMap<i32, i32>) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["billingEntityIds", "billing_entity_ids"] {
        if let Some(arr) = obj.get_mut(key).and_then(Value::as_array_mut) {
            for v in arr {
                remap_id_value(v, entity_map);
            }
        }
    }
}

fn remap_billing_rule_fks(res: &mut DatabaseResource, maps: &IdMaps) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["vehicleCategoryId", "categoryId", "vehicle_category_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.vehicle_category);
        }
    }
    for key in ["branchId", "branch_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.branch);
        }
    }
}

fn remap_user_resource_fks(res: &mut DatabaseResource, branch_map: &HashMap<i32, i32>) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["branchId", "branch_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, branch_map);
        }
    }
}

fn remap_permission_resource_fks(res: &mut DatabaseResource, maps: &IdMaps) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["userId", "user_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.user);
        }
    }
    if let Some(branch_scope) = obj.get_mut("branchScope").and_then(Value::as_object_mut) {
        if let Some(allowed) = branch_scope
            .get_mut("allowedBranchIds")
            .and_then(Value::as_array_mut)
        {
            for elem in allowed {
                remap_id_value(elem, &maps.branch);
            }
        }
    }
}

fn remap_member_resource_fks(res: &mut DatabaseResource, maps: &IdMaps) {
    let Some(obj) = res.inner_content.as_mut().and_then(Value::as_object_mut) else {
        return;
    };
    for key in ["vehicleDbId", "vehicle_db_id", "dbId"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.vehicle);
        }
    }
    for key in ["branchId", "branch_id"] {
        if let Some(v) = obj.get_mut(key) {
            remap_id_value(v, &maps.branch);
        }
    }
}

async fn rollback_created_resources(
    s_data: &ServerData,
    created: &[(ResourceName, i32)],
) {
    for (rn, id) in created.iter().rev() {
        let _ = s_data.db.delete_resource(*rn, *id).await;
    }
}

fn extract_numeric_amount(val: &Value) -> Option<f64> {
    match val {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

pub async fn import_tenant_data_handler(
    req: HttpRequest,
    query: web::Query<TenantImportQuery>,
    body: web::Bytes,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = Instant::now();
    if !crate::actions::is_super_admin(&req) {
        return super_admin_denied(&req, "Importing tenant data requires SuperAdmin access.");
    }

    let mut import_req = match parse_import_request(&body) {
        Ok(r) => r,
        Err(msg) => {
            return HttpResponse::BadRequest().json(json!({
                "success": false,
                "error": "VALIDATION_ERROR",
                "message": msg,
                "validationErrors": [{
                    "code": "INVALID_JSON_PAYLOAD",
                    "resource": "TenantBundle",
                    "message": msg
                }],
                "collisions": [],
                "warnings": []
            }));
        }
    };

    let dry_run = query.dry_run.unwrap_or(false) || import_req.dry_run.unwrap_or(false);
    let allow_merge = import_req.allow_existing_tenant_merge.unwrap_or(false);
    let mut validation_errors: Vec<ValidationIssue> = Vec::new();
    let mut collisions: Vec<CollisionIssue> = Vec::new();
    let mut warnings: Vec<ImportWarning> = Vec::new();

    // 1. Schema & target tenant rewrite
    if import_req.bundle.schema_version != TENANT_BUNDLE_SCHEMA_VERSION {
        validation_errors.push(ValidationIssue {
            code: "UNSUPPORTED_SCHEMA_VERSION".to_string(),
            resource: "TenantBundle".to_string(),
            id: None,
            field: Some("schemaVersion".to_string()),
            message: format!(
                "Unsupported schemaVersion {}; expected {}",
                import_req.bundle.schema_version, TENANT_BUNDLE_SCHEMA_VERSION
            ),
        });
    }

    let target_name_raw = import_req
        .target_tenant_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| import_req.bundle.tenant.name.trim())
        .to_string();
    let target_slug = normalize_tenant_slug(&target_name_raw);
    if target_name_raw.is_empty() || target_slug.is_empty() {
        validation_errors.push(ValidationIssue {
            code: "INVALID_TENANT_NAME".to_string(),
            resource: "TenantBundle".to_string(),
            id: None,
            field: Some("tenant.name".to_string()),
            message: "Target tenant name is required and must contain ASCII alphanumeric characters".to_string(),
        });
    }

    let raw_target_code = import_req
        .target_sangh_code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    // Verify source bundle has no cross-tenant contamination BEFORE rewriting
    let source_name = import_req.bundle.tenant.name.trim().to_string();
    if source_name.is_empty() || normalize_tenant_slug(&source_name).is_empty() {
        validation_errors.push(ValidationIssue {
            code: "INVALID_SOURCE_TENANT".to_string(),
            resource: "TenantBundle".to_string(),
            id: None,
            field: Some("tenant.name".to_string()),
            message: "Bundle 'tenant.name' is required and must contain ASCII alphanumeric characters".to_string(),
        });
    } else {
        check_cross_tenant_rows(ResourceName::BillingEntityResource, &import_req.bundle.resources.billing_entity_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::BranchResource, &import_req.bundle.resources.branch_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::VehicleCategoryResource, &import_req.bundle.resources.vehicle_category_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::BillingRuleResource, &import_req.bundle.resources.billing_rule_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::SettingResource, &import_req.bundle.resources.setting_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::UserResource, &import_req.bundle.resources.user_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::PermissionResource, &import_req.bundle.resources.permission_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::VehicleResource, &import_req.bundle.resources.vehicle_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::VehicleHistoryResource, &import_req.bundle.resources.vehicle_history_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::MemberResource, &import_req.bundle.resources.member_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::BillResource, &import_req.bundle.resources.bill_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::ArchivedBillResource, &import_req.bundle.resources.archived_bill_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::ReportResource, &import_req.bundle.resources.report_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::FileResource, &import_req.bundle.resources.file_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::ActionLogsResource, &import_req.bundle.resources.action_logs_resource, &source_name, &mut validation_errors);
        check_cross_tenant_rows(ResourceName::AuditTrailResource, &import_req.bundle.resources.audit_trail_resource, &source_name, &mut validation_errors);
    }

    // Apply targetTenantName / targetSanghCode rewrites if valid source
    if !target_slug.is_empty() && !source_name.is_empty() {
        rewrite_bundle_for_targets(
            &mut import_req.bundle,
            import_req.target_tenant_name.as_deref(),
            raw_target_code,
            &mut warnings,
        );
    }

    let bundle = &import_req.bundle;
    let res = &bundle.resources;

    // Load existing DB state for collision & existence checks
    let mut existing_by_table: HashMap<ResourceName, Vec<DatabaseResource>> = HashMap::new();
    for rn in TENANT_RESOURCE_TABLES {
        // Only read heavy log tables if checking existence on non-merge or if bundle includes them
        if matches!(rn, ResourceName::ActionLogsResource | ResourceName::AuditTrailResource) {
            continue;
        }
        match s_data.db.read_all_resource(rn).await {
            Ok(rows) => {
                let live: Vec<DatabaseResource> =
                    rows.into_iter().filter(is_live_resource).collect();
                existing_by_table.insert(rn, live);
            }
            Err(err) => {
                return HttpResponse::InternalServerError().json(json!({
                    "success": false,
                    "error": "DB_READ_ERROR",
                    "message": format!("Failed reading existing {}: {err}", rn.to_string())
                }));
            }
        }
    }

    let existing_member_assignments = match s_data.db.load_all_member_number_assignments().await {
        Ok(r) => r,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading existing member_number_assignments: {err}")
            }));
        }
    };
    let existing_member_sequences = match s_data.db.load_all_member_number_sequences().await {
        Ok(r) => r,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading existing member_number_sequences: {err}")
            }));
        }
    };
    let existing_bill_receipt_sequences = match s_data.db.load_all_bill_receipt_sequences().await {
        Ok(r) => r,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "DB_READ_ERROR",
                "message": format!("Failed reading existing bill_receipt_sequences: {err}")
            }));
        }
    };

    let empty_vec: Vec<DatabaseResource> = Vec::new();
    let ex_entities = existing_by_table.get(&ResourceName::BillingEntityResource).unwrap_or(&empty_vec);
    let ex_branches = existing_by_table.get(&ResourceName::BranchResource).unwrap_or(&empty_vec);
    let ex_categories = existing_by_table.get(&ResourceName::VehicleCategoryResource).unwrap_or(&empty_vec);
    let ex_settings = existing_by_table.get(&ResourceName::SettingResource).unwrap_or(&empty_vec);
    let ex_users = existing_by_table.get(&ResourceName::UserResource).unwrap_or(&empty_vec);
    let ex_perms = existing_by_table.get(&ResourceName::PermissionResource).unwrap_or(&empty_vec);
    let ex_vehicles = existing_by_table.get(&ResourceName::VehicleResource).unwrap_or(&empty_vec);
    let ex_histories = existing_by_table.get(&ResourceName::VehicleHistoryResource).unwrap_or(&empty_vec);
    let ex_bills = existing_by_table.get(&ResourceName::BillResource).unwrap_or(&empty_vec);

    // 2. Target tenant existence check
    let mut target_exists_tables: Vec<String> = Vec::new();
    if !target_slug.is_empty() {
        for (rn, rows) in &existing_by_table {
            let found = rows
                .iter()
                .any(|r| resource_matches_tenant(*rn, r, &target_name_raw));
            if found {
                target_exists_tables.push(rn.to_string());
            }
        }
        target_exists_tables.sort();
        if !allow_merge && !target_exists_tables.is_empty() {
            collisions.push(CollisionIssue {
                code: "TENANT_ALREADY_EXISTS".to_string(),
                resource: "TenantBundle".to_string(),
                id: None,
                existing_id: None,
                key: Some(target_slug.clone()),
                message: format!(
                    "Target tenant '{}' already has existing data in tables: {}",
                    target_name_raw,
                    target_exists_tables.join(", ")
                ),
            });
        }
    }

    // Collect bundle ID sets for FK checks
    let bundle_entity_ids: HashSet<i32> = res.billing_entity_resource.iter().filter_map(|r| r.id).collect();
    let existing_tenant_entity_ids: HashSet<i32> = ex_entities
        .iter()
        .filter(|r| allow_merge && resource_matches_tenant(ResourceName::BillingEntityResource, r, &target_name_raw))
        .filter_map(|r| r.id)
        .collect();
    let bundle_branch_ids: HashSet<i32> = res.branch_resource.iter().filter_map(|r| r.id).collect();
    let existing_tenant_branch_ids: HashSet<i32> = ex_branches
        .iter()
        .filter(|r| allow_merge && resource_matches_tenant(ResourceName::BranchResource, r, &target_name_raw))
        .filter_map(|r| r.id)
        .collect();
    let bundle_category_ids: HashSet<i32> = res.vehicle_category_resource.iter().filter_map(|r| r.id).collect();
    let existing_tenant_category_ids: HashSet<i32> = ex_categories
        .iter()
        .filter(|r| allow_merge && resource_matches_tenant(ResourceName::VehicleCategoryResource, r, &target_name_raw))
        .filter_map(|r| r.id)
        .collect();
    let bundle_user_ids: HashSet<i32> = res.user_resource.iter().filter_map(|r| r.id).collect();
    let existing_tenant_user_ids: HashSet<i32> = ex_users
        .iter()
        .filter(|r| allow_merge && resource_matches_tenant(ResourceName::UserResource, r, &target_name_raw))
        .filter_map(|r| r.id)
        .collect();
    let bundle_bill_ids: HashSet<i32> = res.bill_resource.iter().filter_map(|r| r.id).collect();
    let existing_tenant_bill_ids: HashSet<i32> = ex_bills
        .iter()
        .filter(|r| allow_merge && resource_matches_tenant(ResourceName::BillResource, r, &target_name_raw))
        .filter_map(|r| r.id)
        .collect();

    // 3. SettingResource & pdfTemplate & global sanghCode conflict
    let mut bundle_unified_settings_count = 0usize;
    let mut bundle_sangh_codes: HashSet<String> = HashSet::new();
    let mut has_bundle_pdf_template = false;
    for s in &res.setting_resource {
        let Some(inner) = s.inner_content.as_ref().filter(|v| v.is_object()) else {
            validation_errors.push(ValidationIssue {
                code: "INVALID_SETTING_PAYLOAD".to_string(),
                resource: "SettingResource".to_string(),
                id: s.id,
                field: Some("inner_content".to_string()),
                message: "SettingResource inner_content must be a JSON object".to_string(),
            });
            continue;
        };
        if is_pdf_template_setting(inner) {
            has_bundle_pdf_template = true;
            if let Err(err) = crate::billing_actions::parse_branch_pdf_template_from_setting_inner(inner) {
                validation_errors.push(ValidationIssue {
                    code: "INVALID_PDF_TEMPLATE".to_string(),
                    resource: "SettingResource".to_string(),
                    id: s.id,
                    field: Some("pdfTemplate".to_string()),
                    message: err,
                });
            }
            continue;
        }
        bundle_unified_settings_count += 1;
        if setting_has_explicit_empty_sangh_code(inner) {
            validation_errors.push(ValidationIssue {
                code: "EMPTY_SANGH_CODE".to_string(),
                resource: "SettingResource".to_string(),
                id: s.id,
                field: Some("sanghCode".to_string()),
                message: "SettingResource 'sanghCode' cannot be null or empty".to_string(),
            });
            continue;
        }
        if let Some(code) = extract_setting_sangh_code(inner) {
            let code_l = code.to_ascii_lowercase();
            if !bundle_sangh_codes.insert(code_l) {
                collisions.push(CollisionIssue {
                    code: "SANGH_CODE_COLLISION".to_string(),
                    resource: "SettingResource".to_string(),
                    id: s.id,
                    existing_id: None,
                    key: Some(code.clone()),
                    message: format!("Duplicate sanghCode '{code}' inside import bundle"),
                });
            }
            if let Some(conflict) = find_setting_sangh_code_conflict(s, None, ex_settings.iter()) {
                let same_tenant_merge = allow_merge
                    && conflict
                        .existing_sangh_branch
                        .as_deref()
                        .is_some_and(|b| sangh_branch_list_matches(b, &target_name_raw));
                if !same_tenant_merge {
                    collisions.push(CollisionIssue {
                        code: "SANGH_CODE_COLLISION".to_string(),
                        resource: "SettingResource".to_string(),
                        id: s.id,
                        existing_id: conflict.existing_id,
                        key: Some(code),
                        message: conflict.to_string(),
                    });
                }
            }
        } else if !allow_merge {
            validation_errors.push(ValidationIssue {
                code: "MISSING_SANGH_CODE".to_string(),
                resource: "SettingResource".to_string(),
                id: s.id,
                field: Some("sanghCode".to_string()),
                message: "Unified SettingResource requires a non-empty unique 'sanghCode'".to_string(),
            });
        }
    }
    if bundle_unified_settings_count == 0 && !allow_merge {
        validation_errors.push(ValidationIssue {
            code: "MISSING_SETTING_RESOURCE".to_string(),
            resource: "SettingResource".to_string(),
            id: None,
            field: None,
            message: "Import bundle must include at least one unified SettingResource".to_string(),
        });
    }
    if !has_bundle_pdf_template && !allow_merge {
        warnings.push(ImportWarning {
            code: "MISSING_PDF_TEMPLATE".to_string(),
            resource: "SettingResource".to_string(),
            id: None,
            message: "No pdf-template SettingResource found in bundle; receipt PDF rendering will require a template to be configured.".to_string(),
        });
    }

    // 4. Membership ID & sequence collision checks (exhaustive)
    let mut bundle_member_numbers: HashSet<String> = HashSet::new();
    let mut bundle_member_pks: HashSet<(String, String)> = HashSet::new();
    let mut bundle_member_tuples: HashSet<(String, String, i32)> = HashSet::new();
    let mut bundle_max_seq_by_pair: HashMap<(String, String), i32> = HashMap::new();
    let mut bundle_sangh_code_upper_set: HashSet<String> = bundle_sangh_codes
        .iter()
        .map(|s| s.to_ascii_uppercase())
        .collect();
    if let Some(ref sc) = bundle.tenant.sangh_code {
        let up = sc.trim().to_ascii_uppercase();
        if !up.is_empty() {
            bundle_sangh_code_upper_set.insert(up);
        }
    }

    let mut ex_member_num_map: HashMap<String, (String, String)> = HashMap::new();
    let mut ex_member_tuple_map: HashMap<(String, String, i32), (String, String, String)> = HashMap::new();
    let mut ex_member_pk_map: HashMap<(String, String), String> = HashMap::new();
    let mut ex_sangh_code_owners: HashMap<String, HashSet<String>> = HashMap::new();
    for (t_slug, v_key, s_code, b_code, seq, m_num) in &existing_member_assignments {
        let tl = t_slug.trim().to_ascii_lowercase();
        let sc = s_code.trim().to_ascii_uppercase();
        let bc = b_code.trim().to_ascii_uppercase();
        ex_member_num_map.insert(m_num.trim().to_ascii_lowercase(), (tl.clone(), v_key.clone()));
        ex_member_tuple_map.insert((sc.clone(), bc, *seq), (tl.clone(), v_key.clone(), m_num.clone()));
        ex_member_pk_map.insert((tl.clone(), v_key.clone()), m_num.clone());
        ex_sangh_code_owners.entry(sc).or_default().insert(tl);
    }

    for (idx, a) in bundle.auxiliary.member_number_assignments.iter().enumerate() {
        let t_slug = a.tenant_slug.trim().to_ascii_lowercase();
        let v_key = a.vehicle_key.trim().to_string();
        let sc_up = a.sangh_code.trim().to_ascii_uppercase();
        let bc_up = a.branch_code.trim().to_ascii_uppercase();
        let m_num = a.member_number.trim();

        if t_slug.is_empty() || v_key.is_empty() || sc_up.is_empty() || bc_up.is_empty() || m_num.is_empty() || a.seq <= 0 {
            validation_errors.push(ValidationIssue {
                code: "INVALID_MEMBERSHIP_ASSIGNMENT".to_string(),
                resource: "member_number_assignments".to_string(),
                id: Some(idx as i32),
                field: Some("memberNumber".to_string()),
                message: format!(
                    "Invalid memberNumberAssignment at index {idx}: tenantSlug/vehicleKey/sanghCode/branchCode/memberNumber must be non-empty and seq > 0"
                ),
            });
            continue;
        }
        if t_slug != target_slug {
            validation_errors.push(ValidationIssue {
                code: "CROSS_TENANT_CONTAMINATION".to_string(),
                resource: "member_number_assignments".to_string(),
                id: Some(idx as i32),
                field: Some("tenantSlug".to_string()),
                message: format!(
                    "memberNumberAssignment '{m_num}' has tenantSlug '{t_slug}', expected '{target_slug}'"
                ),
            });
        }
        match parse_member_number_parts(m_num) {
            Some((ps, pb, pseq))
                if ps.eq_ignore_ascii_case(&sc_up)
                    && pb.eq_ignore_ascii_case(&bc_up)
                    && pseq == a.seq => {}
            _ => {
                validation_errors.push(ValidationIssue {
                    code: "INVALID_MEMBERSHIP_NUMBER_FORMAT".to_string(),
                    resource: "member_number_assignments".to_string(),
                    id: Some(idx as i32),
                    field: Some("memberNumber".to_string()),
                    message: format!(
                        "memberNumber '{m_num}' does not match sanghCode='{}', branchCode='{}', seq={}",
                        a.sangh_code, a.branch_code, a.seq
                    ),
                });
            }
        }

        let m_low = m_num.to_ascii_lowercase();
        if !bundle_member_numbers.insert(m_low.clone()) {
            collisions.push(CollisionIssue {
                code: "MEMBERSHIP_ID_COLLISION".to_string(),
                resource: "member_number_assignments".to_string(),
                id: Some(idx as i32),
                existing_id: None,
                key: Some(m_num.to_string()),
                message: format!("Duplicate memberNumber '{m_num}' inside import bundle"),
            });
        }
        if !bundle_member_pks.insert((t_slug.clone(), v_key.clone())) {
            collisions.push(CollisionIssue {
                code: "MEMBERSHIP_ID_COLLISION".to_string(),
                resource: "member_number_assignments".to_string(),
                id: Some(idx as i32),
                existing_id: None,
                key: Some(format!("{t_slug}:{v_key}")),
                message: format!(
                    "Duplicate (tenantSlug, vehicleKey)=('{t_slug}', '{v_key}') inside import bundle"
                ),
            });
        }
        if !bundle_member_tuples.insert((sc_up.clone(), bc_up.clone(), a.seq)) {
            collisions.push(CollisionIssue {
                code: "MEMBERSHIP_SEQUENCE_COLLISION".to_string(),
                resource: "member_number_assignments".to_string(),
                id: Some(idx as i32),
                existing_id: None,
                key: Some(format!("{sc_up}-{bc_up}-{}", a.seq)),
                message: format!(
                    "Duplicate (sanghCode, branchCode, seq)=('{sc_up}', '{bc_up}', {}) inside import bundle",
                    a.seq
                ),
            });
        }
        let max_entry = bundle_max_seq_by_pair
            .entry((sc_up.clone(), bc_up.clone()))
            .or_insert(0);
        if a.seq > *max_entry {
            *max_entry = a.seq;
        }

        // Check global DB collisions
        if let Some((ex_t, ex_v)) = ex_member_num_map.get(&m_low) {
            let is_exact_self = allow_merge && ex_t == &t_slug && ex_v == &v_key;
            if !is_exact_self {
                collisions.push(CollisionIssue {
                    code: "MEMBERSHIP_ID_COLLISION".to_string(),
                    resource: "member_number_assignments".to_string(),
                    id: Some(idx as i32),
                    existing_id: None,
                    key: Some(m_num.to_string()),
                    message: format!(
                        "memberNumber '{m_num}' already exists in database (tenant='{ex_t}', vehicleKey='{ex_v}')"
                    ),
                });
            }
        }
        if let Some((ex_t, ex_v, ex_m)) = ex_member_tuple_map.get(&(sc_up.clone(), bc_up.clone(), a.seq)) {
            let is_exact_self = allow_merge && ex_t == &t_slug && ex_v == &v_key;
            if !is_exact_self {
                collisions.push(CollisionIssue {
                    code: "MEMBERSHIP_SEQUENCE_COLLISION".to_string(),
                    resource: "member_number_assignments".to_string(),
                    id: Some(idx as i32),
                    existing_id: None,
                    key: Some(format!("{sc_up}-{bc_up}-{}", a.seq)),
                    message: format!(
                        "Sequence ({sc_up}, {bc_up}, {}) already assigned to '{ex_m}' (tenant='{ex_t}', vehicleKey='{ex_v}')",
                        a.seq
                    ),
                });
            }
        }
        if let Some(ex_m) = ex_member_pk_map.get(&(t_slug.clone(), v_key.clone())) {
            let is_exact_self = allow_merge && ex_m.eq_ignore_ascii_case(m_num);
            if !is_exact_self {
                collisions.push(CollisionIssue {
                    code: "MEMBERSHIP_ID_COLLISION".to_string(),
                    resource: "member_number_assignments".to_string(),
                    id: Some(idx as i32),
                    existing_id: None,
                    key: Some(format!("{t_slug}:{v_key}")),
                    message: format!(
                        "Vehicle key '{v_key}' in tenant '{t_slug}' already has memberNumber '{ex_m}'"
                    ),
                });
            }
        }
    }

    // Check MemberResource rows for memberNumber collisions against DB and intra-bundle consistency
    let mut seen_member_resource_numbers: HashSet<String> = HashSet::new();
    for m in &res.member_resource {
        if let Some(mn) = m
            .inner_content
            .as_ref()
            .and_then(|v| v.get("memberNumber"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mn_low = mn.to_ascii_lowercase();
            if !seen_member_resource_numbers.insert(mn_low.clone()) {
                collisions.push(CollisionIssue {
                    code: "MEMBERSHIP_ID_COLLISION".to_string(),
                    resource: "MemberResource".to_string(),
                    id: m.id,
                    existing_id: None,
                    key: Some(mn.to_string()),
                    message: format!("Duplicate MemberResource memberNumber '{mn}' inside import bundle"),
                });
            }
            if let Some((ex_t, ex_v)) = ex_member_num_map.get(&mn_low) {
                if !(allow_merge && ex_t == &target_slug) {
                    collisions.push(CollisionIssue {
                        code: "MEMBERSHIP_ID_COLLISION".to_string(),
                        resource: "MemberResource".to_string(),
                        id: m.id,
                        existing_id: None,
                        key: Some(mn.to_string()),
                        message: format!(
                            "MemberResource memberNumber '{mn}' collides with existing assignment (tenant='{ex_t}', vehicleKey='{ex_v}')"
                        ),
                    });
                }
            }
        }
    }

    // Check member_number_sequences underflow and cross-tenant DB sequence collisions
    let ex_seq_map: HashMap<(String, String), i32> = existing_member_sequences
        .iter()
        .map(|(s, b, seq)| ((s.trim().to_ascii_uppercase(), b.trim().to_ascii_uppercase()), *seq))
        .collect();
    for (idx, seq_row) in bundle.auxiliary.member_number_sequences.iter().enumerate() {
        let sc = seq_row.sangh_code.trim().to_ascii_uppercase();
        let bc = seq_row.branch_code.trim().to_ascii_uppercase();
        if sc.is_empty() || bc.is_empty() || seq_row.last_seq < 0 {
            validation_errors.push(ValidationIssue {
                code: "INVALID_MEMBERSHIP_SEQUENCE".to_string(),
                resource: "member_number_sequences".to_string(),
                id: Some(idx as i32),
                field: Some("lastSeq".to_string()),
                message: format!("Invalid member_number_sequences entry at index {idx}"),
            });
            continue;
        }
        if let Some(&max_assigned) = bundle_max_seq_by_pair.get(&(sc.clone(), bc.clone())) {
            if seq_row.last_seq < max_assigned {
                validation_errors.push(ValidationIssue {
                    code: "MEMBERSHIP_SEQUENCE_UNDERFLOW".to_string(),
                    resource: "member_number_sequences".to_string(),
                    id: Some(idx as i32),
                    field: Some("lastSeq".to_string()),
                    message: format!(
                        "member_number_sequences ({sc}, {bc}) lastSeq={} is below highest assigned seq={max_assigned}",
                        seq_row.last_seq
                    ),
                });
            }
        }
        if ex_seq_map.contains_key(&(sc.clone(), bc.clone())) {
            let owned_only_by_target = allow_merge
                && ex_sangh_code_owners
                    .get(&sc)
                    .is_none_or(|owners| owners.iter().all(|o| o == &target_slug));
            if !owned_only_by_target {
                collisions.push(CollisionIssue {
                    code: "MEMBERSHIP_SEQUENCE_COLLISION".to_string(),
                    resource: "member_number_sequences".to_string(),
                    id: Some(idx as i32),
                    existing_id: None,
                    key: Some(format!("{sc}-{bc}")),
                    message: format!(
                        "member_number_sequences entry ({sc}, {bc}) already exists in database"
                    ),
                });
            }
        }
    }
    for sc in &bundle_sangh_code_upper_set {
        if let Some(owners) = ex_sangh_code_owners.get(sc) {
            if owners.iter().any(|o| o != &target_slug) {
                collisions.push(CollisionIssue {
                    code: "MEMBERSHIP_SEQUENCE_COLLISION".to_string(),
                    resource: "member_number_assignments".to_string(),
                    id: None,
                    existing_id: None,
                    key: Some(sc.clone()),
                    message: format!(
                        "sanghCode '{sc}' already owns membership numbers for another tenant"
                    ),
                });
            }
        }
    }

    // 5. BranchResource validations & collisions & FK check
    let mut bundle_branch_codes: HashSet<String> = HashSet::new();
    let mut bundle_branch_names: HashSet<String> = HashSet::new();
    for b in &res.branch_resource {
        let Some(inner) = b.inner_content.as_ref() else {
            continue;
        };
        if let Err(msg) = validate_branch_resource_payload(inner) {
            validation_errors.push(ValidationIssue {
                code: "INVALID_BRANCH_PAYLOAD".to_string(),
                resource: "BranchResource".to_string(),
                id: b.id,
                field: None,
                message: msg,
            });
            continue;
        }
        if let Some(code) = extract_branch_code(inner) {
            if !bundle_branch_codes.insert(code.to_ascii_lowercase()) {
                collisions.push(CollisionIssue {
                    code: "BRANCH_CODE_COLLISION".to_string(),
                    resource: "BranchResource".to_string(),
                    id: b.id,
                    existing_id: None,
                    key: Some(code.clone()),
                    message: format!("Duplicate BranchResource code '{code}' inside import bundle"),
                });
            }
        }
        if let Some(name) = extract_branch_name(inner) {
            if !bundle_branch_names.insert(name.to_ascii_lowercase()) {
                collisions.push(CollisionIssue {
                    code: "BRANCH_NAME_COLLISION".to_string(),
                    resource: "BranchResource".to_string(),
                    id: b.id,
                    existing_id: None,
                    key: Some(name.clone()),
                    message: format!("Duplicate BranchResource name '{name}' inside import bundle"),
                });
            }
        }
        if let Some(conflict) = find_branch_resource_conflict(b, None, ex_branches.iter()) {
            let code = if conflict.matched_code.is_some() {
                "BRANCH_CODE_COLLISION"
            } else {
                "BRANCH_NAME_COLLISION"
            };
            collisions.push(CollisionIssue {
                code: code.to_string(),
                resource: "BranchResource".to_string(),
                id: b.id,
                existing_id: conflict.existing_id,
                key: conflict.matched_code.clone().or_else(|| conflict.matched_name.clone()),
                message: conflict.to_string(),
            });
        }
        if let Some(arr) = inner
            .get("billingEntityIds")
            .or_else(|| inner.get("billing_entity_ids"))
            .and_then(Value::as_array)
        {
            for elem in arr {
                if let Some(eid) = extract_i32_field(elem) {
                    if !bundle_entity_ids.contains(&eid) && !existing_tenant_entity_ids.contains(&eid) {
                        validation_errors.push(ValidationIssue {
                            code: "BROKEN_FOREIGN_KEY".to_string(),
                            resource: "BranchResource".to_string(),
                            id: b.id,
                            field: Some("billingEntityIds".to_string()),
                            message: format!(
                                "BranchResource {:?} references missing BillingEntityResource id={eid}",
                                b.id
                            ),
                        });
                    }
                }
            }
        }
    }

    // 6. UserResource validations & collisions & FK check
    let mut bundle_user_emails: HashSet<String> = HashSet::new();
    let mut has_bundle_admin_user = false;
    for u in &res.user_resource {
        let Some(inner) = u.inner_content.as_ref().filter(|v| v.is_object()) else {
            continue;
        };
        if is_super_admin_user_resource(u) {
            continue; // already flagged in cross-tenant check
        }
        match extract_user_email(inner) {
            None => {
                validation_errors.push(ValidationIssue {
                    code: "INVALID_USER_EMAIL".to_string(),
                    resource: "UserResource".to_string(),
                    id: u.id,
                    field: Some("email".to_string()),
                    message: format!("UserResource {:?} is missing a valid email", u.id),
                });
            }
            Some(email) if !email.contains('@') => {
                validation_errors.push(ValidationIssue {
                    code: "INVALID_USER_EMAIL".to_string(),
                    resource: "UserResource".to_string(),
                    id: u.id,
                    field: Some("email".to_string()),
                    message: format!("UserResource {:?} has invalid email '{email}'", u.id),
                });
            }
            Some(email) => {
                if !bundle_user_emails.insert(email.to_ascii_lowercase()) {
                    collisions.push(CollisionIssue {
                        code: "USER_EMAIL_COLLISION".to_string(),
                        resource: "UserResource".to_string(),
                        id: u.id,
                        existing_id: None,
                        key: Some(email.clone()),
                        message: format!("Duplicate email '{email}' inside import bundle"),
                    });
                }
            }
        }
        let has_password = inner
            .get("password")
            .and_then(Value::as_str)
            .is_some_and(|p| !p.trim().is_empty());
        if !has_password {
            validation_errors.push(ValidationIssue {
                code: "MISSING_USER_PASSWORD".to_string(),
                resource: "UserResource".to_string(),
                id: u.id,
                field: Some("password".to_string()),
                message: format!("UserResource {:?} requires a non-empty 'password'", u.id),
            });
        }
        if let Some(conflict) = find_user_email_conflict(u, None, ex_users.iter()) {
            collisions.push(CollisionIssue {
                code: "USER_EMAIL_COLLISION".to_string(),
                resource: "UserResource".to_string(),
                id: u.id,
                existing_id: conflict.existing_id,
                key: Some(conflict.email.clone()),
                message: conflict.to_string(),
            });
        }
        if let Some(bid) = inner
            .get("branchId")
            .or_else(|| inner.get("branch_id"))
            .and_then(extract_i32_field)
        {
            if !bundle_branch_ids.contains(&bid) && !existing_tenant_branch_ids.contains(&bid) {
                validation_errors.push(ValidationIssue {
                    code: "BROKEN_FOREIGN_KEY".to_string(),
                    resource: "UserResource".to_string(),
                    id: u.id,
                    field: Some("branchId".to_string()),
                    message: format!("UserResource {:?} references missing BranchResource id={bid}", u.id),
                });
            }
        }
        if extract_user_role_str(inner).is_some_and(|r| r.eq_ignore_ascii_case("admin")) {
            let status_ok = inner
                .get("status")
                .and_then(Value::as_str)
                .is_none_or(|s| !s.trim().eq_ignore_ascii_case("DISABLED") && !s.trim().eq_ignore_ascii_case("INACTIVE"));
            if status_ok {
                has_bundle_admin_user = true;
            }
        }
    }
    if !has_bundle_admin_user && !allow_merge {
        validation_errors.push(ValidationIssue {
            code: "MISSING_ADMIN_USER".to_string(),
            resource: "UserResource".to_string(),
            id: None,
            field: Some("role".to_string()),
            message: "Import bundle must include at least one active Admin UserResource".to_string(),
        });
    }

    // 7. PermissionResource validations & collisions & FK check
    let mut bundle_roles: HashSet<String> = HashSet::new();
    let mut bundle_overrides: HashSet<(String, i32)> = HashSet::new();
    let mut has_active_admin_policy = false;
    let mut existing_roles_for_tenant: HashMap<String, Option<i32>> = HashMap::new();
    let mut existing_overrides_for_tenant: HashMap<(String, i32), Option<i32>> = HashMap::new();
    for p in ex_perms {
        if !resource_matches_tenant(ResourceName::PermissionResource, p, &target_name_raw) {
            continue;
        }
        if let Ok(parsed) = parse_permission_policy_or_override(p) {
            match parsed {
                ParsedPermission::RolePolicy(pol) => {
                    existing_roles_for_tenant.insert(pol.role.trim().to_ascii_lowercase(), p.id);
                }
                ParsedPermission::UserOverride { tenant_id, user_id } => {
                    existing_overrides_for_tenant.insert((tenant_id, user_id), p.id);
                }
            }
        }
    }
    for p in &res.permission_resource {
        match parse_permission_policy_or_override(p) {
            Err(err) => {
                validation_errors.push(ValidationIssue {
                    code: "INVALID_PERMISSION_RESOURCE".to_string(),
                    resource: "PermissionResource".to_string(),
                    id: p.id,
                    field: None,
                    message: err,
                });
            }
            Ok(ParsedPermission::RolePolicy(pol)) => {
                let role_l = pol.role.trim().to_ascii_lowercase();
                if !bundle_roles.insert(role_l.clone()) {
                    collisions.push(CollisionIssue {
                        code: "PERMISSION_POLICY_COLLISION".to_string(),
                        resource: "PermissionResource".to_string(),
                        id: p.id,
                        existing_id: None,
                        key: Some(pol.role.clone()),
                        message: format!("Duplicate PermissionResource policy for role '{}' inside import bundle", pol.role),
                    });
                }
                if let Some(&ex_id) = existing_roles_for_tenant.get(&role_l) {
                    collisions.push(CollisionIssue {
                        code: "PERMISSION_POLICY_COLLISION".to_string(),
                        resource: "PermissionResource".to_string(),
                        id: p.id,
                        existing_id: ex_id,
                        key: Some(pol.role.clone()),
                        message: format!("PermissionResource policy for role '{}' already exists in target tenant", pol.role),
                    });
                }
                if role_l == "admin" && pol.status.eq_ignore_ascii_case("ACTIVE") {
                    has_active_admin_policy = true;
                }
            }
            Ok(ParsedPermission::UserOverride { tenant_id, user_id }) => {
                if !bundle_user_ids.contains(&user_id) && !existing_tenant_user_ids.contains(&user_id) {
                    validation_errors.push(ValidationIssue {
                        code: "BROKEN_FOREIGN_KEY".to_string(),
                        resource: "PermissionResource".to_string(),
                        id: p.id,
                        field: Some("userId".to_string()),
                        message: format!("USER_OVERRIDE PermissionResource {:?} references missing UserResource id={user_id}", p.id),
                    });
                }
                if !bundle_overrides.insert((tenant_id.clone(), user_id)) {
                    collisions.push(CollisionIssue {
                        code: "PERMISSION_OVERRIDE_COLLISION".to_string(),
                        resource: "PermissionResource".to_string(),
                        id: p.id,
                        existing_id: None,
                        key: Some(format!("{tenant_id}:{user_id}")),
                        message: format!("Duplicate USER_OVERRIDE PermissionResource for ({tenant_id}, userId={user_id}) in bundle"),
                    });
                }
                if let Some(&ex_id) = existing_overrides_for_tenant.get(&(tenant_id.clone(), user_id)) {
                    collisions.push(CollisionIssue {
                        code: "PERMISSION_OVERRIDE_COLLISION".to_string(),
                        resource: "PermissionResource".to_string(),
                        id: p.id,
                        existing_id: ex_id,
                        key: Some(format!("{tenant_id}:{user_id}")),
                        message: format!("USER_OVERRIDE PermissionResource for ({tenant_id}, userId={user_id}) already exists"),
                    });
                }
            }
        }
    }
    if !has_active_admin_policy && !allow_merge {
        validation_errors.push(ValidationIssue {
            code: "MISSING_ADMIN_PERMISSION_POLICY".to_string(),
            resource: "PermissionResource".to_string(),
            id: None,
            field: Some("role".to_string()),
            message: "Import bundle must include an ACTIVE PermissionResource policy for role 'Admin'".to_string(),
        });
    }

    // 8. VehicleCategoryResource name uniqueness
    let mut bundle_cat_names: HashSet<String> = HashSet::new();
    for c in &res.vehicle_category_resource {
        let Some(inner) = c.inner_content.as_ref() else {
            continue;
        };
        let Some(name) = extract_vehicle_category_name(inner) else {
            validation_errors.push(ValidationIssue {
                code: "INVALID_VEHICLE_CATEGORY".to_string(),
                resource: "VehicleCategoryResource".to_string(),
                id: c.id,
                field: Some("name".to_string()),
                message: format!("VehicleCategoryResource {:?} requires a non-empty name", c.id),
            });
            continue;
        };
        if !bundle_cat_names.insert(name.to_ascii_lowercase()) {
            collisions.push(CollisionIssue {
                code: "VEHICLE_CATEGORY_COLLISION".to_string(),
                resource: "VehicleCategoryResource".to_string(),
                id: c.id,
                existing_id: None,
                key: Some(name.clone()),
                message: format!("Duplicate VehicleCategoryResource name '{name}' in import bundle"),
            });
        }
        if let Some(conflict) = find_vehicle_category_name_conflict(c, None, ex_categories.iter()) {
            collisions.push(CollisionIssue {
                code: "VEHICLE_CATEGORY_COLLISION".to_string(),
                resource: "VehicleCategoryResource".to_string(),
                id: c.id,
                existing_id: conflict.existing_id,
                key: Some(name),
                message: conflict.to_string(),
            });
        }
    }

    // 9. BillingRuleResource validations
    for r in &res.billing_rule_resource {
        let Some(inner) = r.inner_content.as_ref() else {
            continue;
        };
        for amt_key in ["amount", "feeAmount", "rate", "baseAmount"] {
            if let Some(v) = inner.get(amt_key).filter(|v| !v.is_null()) {
                match extract_numeric_amount(v) {
                    Some(a) if a.is_finite() && a >= 0.0 => {}
                    _ => {
                        validation_errors.push(ValidationIssue {
                            code: "INVALID_BILLING_RULE_AMOUNT".to_string(),
                            resource: "BillingRuleResource".to_string(),
                            id: r.id,
                            field: Some(amt_key.to_string()),
                            message: format!("BillingRuleResource {:?} has invalid negative/non-numeric '{amt_key}'", r.id),
                        });
                    }
                }
            }
        }
        if let Some(cid) = inner
            .get("vehicleCategoryId")
            .or_else(|| inner.get("categoryId"))
            .and_then(extract_i32_field)
        {
            if !bundle_category_ids.contains(&cid) && !existing_tenant_category_ids.contains(&cid) {
                validation_errors.push(ValidationIssue {
                    code: "BROKEN_FOREIGN_KEY".to_string(),
                    resource: "BillingRuleResource".to_string(),
                    id: r.id,
                    field: Some("vehicleCategoryId".to_string()),
                    message: format!("BillingRuleResource {:?} references missing VehicleCategoryResource id={cid}", r.id),
                });
            }
        }
    }

    // 10. VehicleResource validations & collisions
    let mut bundle_vehicle_ids: HashSet<String> = HashSet::new();
    let mut bundle_vehicle_uids: HashSet<String> = HashSet::new();
    let mut ex_vehicle_ids_for_tenant: HashMap<String, Option<i32>> = HashMap::new();
    for v in ex_vehicles {
        if !resource_matches_tenant(ResourceName::VehicleResource, v, &target_name_raw) {
            continue;
        }
        if let Some(inner) = v.inner_content.as_ref() {
            if !is_merged_vehicle(inner) {
                if let Some(vid) = extract_vehicle_tqms_id(inner) {
                    ex_vehicle_ids_for_tenant.insert(vid.to_ascii_lowercase(), v.id);
                }
            }
        }
    }
    for v in &res.vehicle_resource {
        let Some(inner) = v.inner_content.as_ref().filter(|v| v.is_object()) else {
            validation_errors.push(ValidationIssue {
                code: "INVALID_VEHICLE_PAYLOAD".to_string(),
                resource: "VehicleResource".to_string(),
                id: v.id,
                field: Some("inner_content".to_string()),
                message: format!("VehicleResource {:?} inner_content must be a JSON object", v.id),
            });
            continue;
        };
        if !is_merged_vehicle(inner) {
            if let Some(vid) = extract_vehicle_tqms_id(inner) {
                let vid_l = vid.to_ascii_lowercase();
                if !bundle_vehicle_ids.insert(vid_l.clone()) {
                    collisions.push(CollisionIssue {
                        code: "VEHICLE_ID_COLLISION".to_string(),
                        resource: "VehicleResource".to_string(),
                        id: v.id,
                        existing_id: None,
                        key: Some(vid.clone()),
                        message: format!("Duplicate non-MERGED VehicleId '{vid}' inside import bundle"),
                    });
                }
                if let Some(&ex_id) = ex_vehicle_ids_for_tenant.get(&vid_l) {
                    collisions.push(CollisionIssue {
                        code: "VEHICLE_ID_COLLISION".to_string(),
                        resource: "VehicleResource".to_string(),
                        id: v.id,
                        existing_id: ex_id,
                        key: Some(vid),
                        message: format!("Non-MERGED VehicleId already exists in target tenant (existing id={ex_id:?})"),
                    });
                }
            }
        }
        if let Some(vuid) = extract_vehicle_uid_from_value(inner) {
            if !bundle_vehicle_uids.insert(vuid.to_ascii_lowercase()) {
                collisions.push(CollisionIssue {
                    code: "VEHICLE_UID_COLLISION".to_string(),
                    resource: "VehicleResource".to_string(),
                    id: v.id,
                    existing_id: None,
                    key: Some(vuid),
                    message: format!("Duplicate vehicleUid inside import bundle"),
                });
            }
        }
        if let Some(cid) = inner
            .get("categoryId")
            .or_else(|| inner.get("vehicleCategoryId"))
            .and_then(extract_i32_field)
        {
            if !bundle_category_ids.contains(&cid) && !existing_tenant_category_ids.contains(&cid) {
                validation_errors.push(ValidationIssue {
                    code: "BROKEN_FOREIGN_KEY".to_string(),
                    resource: "VehicleResource".to_string(),
                    id: v.id,
                    field: Some("categoryId".to_string()),
                    message: format!("VehicleResource {:?} references missing VehicleCategoryResource id={cid}", v.id),
                });
            }
        }
    }

    // 11. VehicleHistoryResource validations & collisions
    let mut bundle_hist_uids: HashSet<String> = HashSet::new();
    let mut ex_hist_uids_for_tenant: HashMap<String, Option<i32>> = HashMap::new();
    for h in ex_histories {
        if !resource_matches_tenant(ResourceName::VehicleHistoryResource, h, &target_name_raw) {
            continue;
        }
        if let Some(vuid) = h.inner_content.as_ref().and_then(extract_vehicle_uid_from_value) {
            ex_hist_uids_for_tenant.insert(vuid.to_ascii_lowercase(), h.id);
        }
    }
    for h in &res.vehicle_history_resource {
        let Some(inner) = h.inner_content.as_ref() else {
            continue;
        };
        match VehicleHistoryChain::from_json_value(inner) {
            Err(err) => {
                validation_errors.push(ValidationIssue {
                    code: "INVALID_VEHICLE_HISTORY_CHAIN".to_string(),
                    resource: "VehicleHistoryResource".to_string(),
                    id: h.id,
                    field: Some("inner_content".to_string()),
                    message: format!("VehicleHistoryResource {:?} failed to parse: {err}", h.id),
                });
            }
            Ok(chain) => {
                let vuid = chain.vehicle_uid.trim().to_string();
                if !vuid.is_empty() {
                    let vl = vuid.to_ascii_lowercase();
                    if !bundle_hist_uids.insert(vl.clone()) {
                        collisions.push(CollisionIssue {
                            code: "VEHICLE_HISTORY_UID_COLLISION".to_string(),
                            resource: "VehicleHistoryResource".to_string(),
                            id: h.id,
                            existing_id: None,
                            key: Some(vuid.clone()),
                            message: format!("Duplicate VehicleHistoryResource vehicleUid '{vuid}' inside import bundle"),
                        });
                    }
                    if let Some(&ex_id) = ex_hist_uids_for_tenant.get(&vl) {
                        collisions.push(CollisionIssue {
                            code: "VEHICLE_HISTORY_UID_COLLISION".to_string(),
                            resource: "VehicleHistoryResource".to_string(),
                            id: h.id,
                            existing_id: ex_id,
                            key: Some(vuid),
                            message: format!("VehicleHistoryResource vehicleUid already exists in target tenant"),
                        });
                    }
                }
            }
        }
    }

    // 12. BillResource validations & receiptNumber collisions & billReceiptSequences
    let mut bundle_receipt_keys: HashSet<(String, String, String, String)> = HashSet::new();
    let mut ex_receipt_keys: HashMap<(String, String, String, String), Option<i32>> = HashMap::new();
    let mut bundle_max_receipt_seq: HashMap<(String, String, String), i32> = HashMap::new();
    for b in ex_bills {
        if !resource_matches_tenant(ResourceName::BillResource, b, &target_name_raw) {
            continue;
        }
        if let Some(inner) = b.inner_content.as_ref() {
            if let Some(rn) = extract_bill_receipt_number(inner) {
                let key = (
                    extract_bill_branch_key(b),
                    extract_bill_entity_key(inner),
                    extract_bill_fiscal_year_key(inner),
                    rn.to_ascii_uppercase(),
                );
                ex_receipt_keys.insert(key, b.id);
            }
        }
    }
    for b in &res.bill_resource {
        let Some(inner) = b.inner_content.as_ref().filter(|v| v.is_object()) else {
            validation_errors.push(ValidationIssue {
                code: "INVALID_BILL_PAYLOAD".to_string(),
                resource: "BillResource".to_string(),
                id: b.id,
                field: Some("inner_content".to_string()),
                message: format!("BillResource {:?} inner_content must be a JSON object", b.id),
            });
            continue;
        };
        let Some(rn) = extract_bill_receipt_number(inner) else {
            validation_errors.push(ValidationIssue {
                code: "MISSING_RECEIPT_NUMBER".to_string(),
                resource: "BillResource".to_string(),
                id: b.id,
                field: Some("receiptNumber".to_string()),
                message: format!("BillResource {:?} requires a non-empty receiptNumber", b.id),
            });
            continue;
        };
        let b_key = extract_bill_branch_key(b);
        let e_key = extract_bill_entity_key(inner);
        let fy_key = extract_bill_fiscal_year_key(inner);
        let r_tuple = (b_key.clone(), e_key.clone(), fy_key.clone(), rn.to_ascii_uppercase());
        if !bundle_receipt_keys.insert(r_tuple.clone()) {
            collisions.push(CollisionIssue {
                code: "RECEIPT_NUMBER_COLLISION".to_string(),
                resource: "BillResource".to_string(),
                id: b.id,
                existing_id: None,
                key: Some(rn.clone()),
                message: format!("Duplicate receiptNumber '{rn}' in scope ({b_key}, {e_key}, {fy_key}) inside import bundle"),
            });
        }
        if let Some(&ex_id) = ex_receipt_keys.get(&r_tuple) {
            collisions.push(CollisionIssue {
                code: "RECEIPT_NUMBER_COLLISION".to_string(),
                resource: "BillResource".to_string(),
                id: b.id,
                existing_id: ex_id,
                key: Some(rn.clone()),
                message: format!("receiptNumber '{rn}' already exists in target tenant scope ({b_key}, {e_key}, {fy_key})"),
            });
        }
        if let Some(seq) = parse_trailing_seq(&rn) {
            let max_e = bundle_max_receipt_seq
                .entry((b_key, e_key, fy_key))
                .or_insert(0);
            if seq > *max_e {
                *max_e = seq;
            }
        }
        if let Some(items) = inner.get("items").and_then(Value::as_array) {
            for (ii, item) in items.iter().enumerate() {
                for amt_k in ["amount", "total", "rate"] {
                    if let Some(av) = item.get(amt_k).filter(|v| !v.is_null()) {
                        match extract_numeric_amount(av) {
                            Some(n) if n.is_finite() && n >= 0.0 => {}
                            _ => validation_errors.push(ValidationIssue {
                                code: "INVALID_BILL_ITEM_AMOUNT".to_string(),
                                resource: "BillResource".to_string(),
                                id: b.id,
                                field: Some(format!("items[{ii}].{amt_k}")),
                                message: format!("BillResource {:?} item {ii} has invalid '{amt_k}'", b.id),
                            }),
                        }
                    }
                }
            }
        }
        if let Some(bid) = inner.get("branchId").or_else(|| inner.get("branch_id")).and_then(extract_i32_field) {
            if !bundle_branch_ids.contains(&bid) && !existing_tenant_branch_ids.contains(&bid) {
                validation_errors.push(ValidationIssue {
                    code: "BROKEN_FOREIGN_KEY".to_string(),
                    resource: "BillResource".to_string(),
                    id: b.id,
                    field: Some("branchId".to_string()),
                    message: format!("BillResource {:?} references missing BranchResource id={bid}", b.id),
                });
            }
        }
        if let Some(eid) = inner.get("billingEntityId").or_else(|| inner.get("billing_entity_id")).and_then(extract_i32_field) {
            if !bundle_entity_ids.contains(&eid) && !existing_tenant_entity_ids.contains(&eid) {
                validation_errors.push(ValidationIssue {
                    code: "BROKEN_FOREIGN_KEY".to_string(),
                    resource: "BillResource".to_string(),
                    id: b.id,
                    field: Some("billingEntityId".to_string()),
                    message: format!("BillResource {:?} references missing BillingEntityResource id={eid}", b.id),
                });
            }
        }
    }

    let _ = existing_bill_receipt_sequences; // loaded for future strict merge diagnostics
    for (idx, seq_row) in bundle.auxiliary.bill_receipt_sequences.iter().enumerate() {
        let t_slug = seq_row.tenant_slug.trim().to_ascii_lowercase();
        let b_key = seq_row.branch_code.trim().to_ascii_uppercase();
        let e_key = seq_row.billing_entity_id.trim().to_ascii_uppercase();
        let fy_key = narayani_date::canonical_fiscal_year_short(seq_row.fiscal_year.trim());
        if t_slug.is_empty() || b_key.is_empty() || fy_key.is_empty() || seq_row.last_seq < 0 {
            validation_errors.push(ValidationIssue {
                code: "INVALID_BILL_RECEIPT_SEQUENCE".to_string(),
                resource: "bill_receipt_sequences".to_string(),
                id: Some(idx as i32),
                field: None,
                message: format!("Invalid bill_receipt_sequences row at index {idx}"),
            });
            continue;
        }
        if t_slug != target_slug {
            validation_errors.push(ValidationIssue {
                code: "CROSS_TENANT_CONTAMINATION".to_string(),
                resource: "bill_receipt_sequences".to_string(),
                id: Some(idx as i32),
                field: Some("tenantSlug".to_string()),
                message: format!("bill_receipt_sequences row has tenantSlug '{t_slug}', expected '{target_slug}'"),
            });
        }
        if let Some(&max_seen) = bundle_max_receipt_seq.get(&(b_key.clone(), e_key.clone(), fy_key.clone())) {
            if seq_row.last_seq < max_seen {
                warnings.push(ImportWarning {
                    code: "BILL_RECEIPT_SEQUENCE_RAISED".to_string(),
                    resource: "bill_receipt_sequences".to_string(),
                    id: Some(idx as i32),
                    message: format!(
                        "bill_receipt_sequences ({b_key}, {e_key}, {fy_key}) lastSeq={} is below max receipt seq {max_seen}; it will be raised on import.",
                        seq_row.last_seq
                    ),
                });
            }
        }
    }

    // 13. ArchivedBillResource & vehicleDistinctLinks
    for ab in &res.archived_bill_resource {
        if let Some(orig_id) = extract_archived_original_bill_id(ab) {
            if !bundle_bill_ids.contains(&orig_id) && !existing_tenant_bill_ids.contains(&orig_id) {
                validation_errors.push(ValidationIssue {
                    code: "BROKEN_FOREIGN_KEY".to_string(),
                    resource: "ArchivedBillResource".to_string(),
                    id: ab.id,
                    field: Some("originalBillId".to_string()),
                    message: format!("ArchivedBillResource {:?} references missing BillResource id={orig_id}", ab.id),
                });
            }
        }
    }
    for (idx, link) in bundle.auxiliary.vehicle_distinct_links.iter().enumerate() {
        let t_slug = link.tenant_slug.trim().to_ascii_lowercase();
        if t_slug != target_slug {
            validation_errors.push(ValidationIssue {
                code: "CROSS_TENANT_CONTAMINATION".to_string(),
                resource: "vehicle_distinct_links".to_string(),
                id: Some(idx as i32),
                field: Some("tenantSlug".to_string()),
                message: format!("vehicle_distinct_links row has tenantSlug '{t_slug}', expected '{target_slug}'"),
            });
        }
        if link.pair_hash.trim().is_empty() || link.source_vehicle_uid.trim().is_empty() {
            validation_errors.push(ValidationIssue {
                code: "INVALID_VEHICLE_DISTINCT_LINK".to_string(),
                resource: "vehicle_distinct_links".to_string(),
                id: Some(idx as i32),
                field: None,
                message: "vehicle_distinct_links requires non-empty pairHash and sourceVehicleUid".to_string(),
            });
        }
    }

    // Return early on validation errors or collisions
    if !validation_errors.is_empty() {
        return HttpResponse::BadRequest().json(json!({
            "success": false,
            "error": "VALIDATION_ERROR",
            "dryRun": dry_run,
            "tenant": target_name_raw,
            "tenantSlug": target_slug,
            "validationErrors": validation_errors,
            "collisions": collisions,
            "warnings": warnings
        }));
    }
    if !collisions.is_empty() {
        return HttpResponse::Conflict().json(json!({
            "success": false,
            "error": "IMPORT_CONFLICT",
            "dryRun": dry_run,
            "tenant": target_name_raw,
            "tenantSlug": target_slug,
            "validationErrors": validation_errors,
            "collisions": collisions,
            "warnings": warnings
        }));
    }

    if dry_run {
        return HttpResponse::Ok().json(json!({
            "success": true,
            "dryRun": true,
            "valid": true,
            "tenant": target_name_raw,
            "tenantSlug": target_slug,
            "sanghCode": bundle.tenant.sangh_code,
            "summary": {
                "resourceCounts": bundle.resources.counts(),
                "auxiliaryCounts": bundle.auxiliary.counts(),
                "totalResources": bundle.resources.total(),
                "totalAuxiliary": bundle.auxiliary.total(),
            },
            "validationErrors": [],
            "collisions": [],
            "warnings": warnings
        }));
    }

    // Execute topological dependency-ordered inserts with FK ID remapping
    let mut id_maps = IdMaps::default();
    let mut created_for_rollback: Vec<(ResourceName, i32)> = Vec::new();
    let mut inserted_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut created_snapshots: Vec<(ResourceName, i32, DatabaseResource)> = Vec::new();

    macro_rules! insert_one {
        ($rn:expr, $row:expr) => {{
            let mut to_insert = $row;
            let old_id = to_insert.id;
            to_insert.id = None;
            to_insert.resource_name = Some($rn);
            to_insert.sangh_branch = Some(target_name_raw.clone());
            match s_data.db.create_resource($rn, &to_insert).await {
                Ok(new_id) => {
                    created_for_rollback.push(($rn, new_id));
                    let saved = DatabaseResource {
                        id: Some(new_id),
                        ..to_insert
                    };
                    created_snapshots.push(($rn, new_id, saved));
                    *inserted_counts.entry($rn.to_string()).or_insert(0) += 1;
                    (old_id, new_id)
                }
                Err(err) => {
                    rollback_created_resources(&s_data, &created_for_rollback).await;
                    let status = if err.is_conflict() {
                        StatusCode::CONFLICT
                    } else {
                        StatusCode::INTERNAL_SERVER_ERROR
                    };
                    return HttpResponse::build(status).json(json!({
                        "success": false,
                        "error": if err.is_conflict() { "IMPORT_CONFLICT" } else { "IMPORT_WRITE_ERROR" },
                        "message": format!("Failed inserting {} (rolled back {} created rows): {err}", $rn.to_string(), created_for_rollback.len())
                    }));
                }
            }
        }};
    }

    // 1. BillingEntityResource
    for row in bundle.resources.billing_entity_resource.clone() {
        let (old_id, new_id) = insert_one!(ResourceName::BillingEntityResource, row);
        if let Some(oid) = old_id {
            id_maps.billing_entity.insert(oid, new_id);
        }
    }
    // 2. BranchResource
    for mut row in bundle.resources.branch_resource.clone() {
        remap_branch_resource_fks(&mut row, &id_maps.billing_entity);
        let (old_id, new_id) = insert_one!(ResourceName::BranchResource, row);
        if let Some(oid) = old_id {
            id_maps.branch.insert(oid, new_id);
        }
    }
    // 3. VehicleCategoryResource
    for row in bundle.resources.vehicle_category_resource.clone() {
        let (old_id, new_id) = insert_one!(ResourceName::VehicleCategoryResource, row);
        if let Some(oid) = old_id {
            id_maps.vehicle_category.insert(oid, new_id);
        }
    }
    // 4. BillingRuleResource
    for mut row in bundle.resources.billing_rule_resource.clone() {
        remap_billing_rule_fks(&mut row, &id_maps);
        let (old_id, new_id) = insert_one!(ResourceName::BillingRuleResource, row);
        if let Some(oid) = old_id {
            id_maps.billing_rule.insert(oid, new_id);
        }
    }
    // 5. SettingResource
    let mut pdf_templates_to_register = Vec::new();
    for row in bundle.resources.setting_resource.clone() {
        if let Some(inner) = row.inner_content.as_ref() {
            if let Ok(Some(tpl)) =
                crate::billing_actions::parse_branch_pdf_template_from_setting_inner(inner)
            {
                pdf_templates_to_register.push(tpl);
            }
        }
        let _ = insert_one!(ResourceName::SettingResource, row);
    }
    // 6. UserResource
    for mut row in bundle.resources.user_resource.clone() {
        remap_user_resource_fks(&mut row, &id_maps.branch);
        let (old_id, new_id) = insert_one!(ResourceName::UserResource, row);
        if let Some(oid) = old_id {
            id_maps.user.insert(oid, new_id);
        }
    }
    // 7. PermissionResource
    for mut row in bundle.resources.permission_resource.clone() {
        remap_permission_resource_fks(&mut row, &id_maps);
        let _ = insert_one!(ResourceName::PermissionResource, row);
    }
    // 8. VehicleResource
    for mut row in bundle.resources.vehicle_resource.clone() {
        remap_vehicle_resource_fks(&mut row, &id_maps);
        let (old_id, new_id) = insert_one!(ResourceName::VehicleResource, row);
        if let Some(oid) = old_id {
            id_maps.vehicle.insert(oid, new_id);
        }
    }
    // 9. VehicleHistoryResource
    for mut row in bundle.resources.vehicle_history_resource.clone() {
        if let Some(inner) = row.inner_content.as_mut() {
            remap_history_chain_db_ids(inner, &id_maps.vehicle);
        }
        let _ = insert_one!(ResourceName::VehicleHistoryResource, row);
    }
    // 10. MemberResource
    for mut row in bundle.resources.member_resource.clone() {
        remap_member_resource_fks(&mut row, &id_maps);
        let _ = insert_one!(ResourceName::MemberResource, row);
    }
    // 11. BillResource
    for mut row in bundle.resources.bill_resource.clone() {
        remap_bill_resource_fks(&mut row, &id_maps);
        let (old_id, new_id) = insert_one!(ResourceName::BillResource, row);
        if let Some(oid) = old_id {
            id_maps.bill.insert(oid, new_id);
        }
    }
    // 12. ArchivedBillResource
    for mut row in bundle.resources.archived_bill_resource.clone() {
        remap_archived_bill_ids(&mut row, &id_maps.bill);
        let _ = insert_one!(ResourceName::ArchivedBillResource, row);
    }
    // 13-16. Report, File, ActionLogs, AuditTrail
    for row in bundle.resources.report_resource.clone() {
        let _ = insert_one!(ResourceName::ReportResource, row);
    }
    for row in bundle.resources.file_resource.clone() {
        let _ = insert_one!(ResourceName::FileResource, row);
    }
    for row in bundle.resources.action_logs_resource.clone() {
        let _ = insert_one!(ResourceName::ActionLogsResource, row);
    }
    for row in bundle.resources.audit_trail_resource.clone() {
        let _ = insert_one!(ResourceName::AuditTrailResource, row);
    }

    // Auxiliary DB writes
    let mut aux_counts: BTreeMap<String, usize> = BTreeMap::new();
    for seq in &bundle.auxiliary.member_number_sequences {
        if let Err(err) = s_data
            .db
            .upsert_member_number_sequence(&seq.sangh_code, &seq.branch_code, seq.last_seq)
            .await
        {
            rollback_created_resources(&s_data, &created_for_rollback).await;
            let status = if err.is_conflict() {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            return HttpResponse::build(status).json(json!({
                "success": false,
                "error": if err.is_conflict() { "IMPORT_CONFLICT" } else { "IMPORT_WRITE_ERROR" },
                "message": format!("Failed upserting member_number_sequences (rolled back {} created rows): {err}", created_for_rollback.len())
            }));
        }
        *aux_counts.entry("memberNumberSequences".to_string()).or_insert(0) += 1;
    }

    let mut rekeyed_assignments: Vec<ExportedMemberNumberAssignment> = Vec::with_capacity(bundle.auxiliary.member_number_assignments.len());
    for a in &bundle.auxiliary.member_number_assignments {
        let new_key = rekey_assignment_vehicle_key(&a.vehicle_key, &id_maps.vehicle);
        if let Err(err) = s_data
            .db
            .register_existing_member_number(
                &target_slug,
                &new_key,
                &a.sangh_code,
                &a.branch_code,
                a.seq,
                &a.member_number,
            )
            .await
        {
            rollback_created_resources(&s_data, &created_for_rollback).await;
            let status = if err.is_conflict() {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            return HttpResponse::build(status).json(json!({
                "success": false,
                "error": if err.is_conflict() { "IMPORT_CONFLICT" } else { "IMPORT_WRITE_ERROR" },
                "message": format!("Failed inserting member_number_assignments (rolled back {} created rows): {err}", created_for_rollback.len())
            }));
        }
        rekeyed_assignments.push(ExportedMemberNumberAssignment {
            tenant_slug: target_slug.clone(),
            vehicle_key: new_key,
            sangh_code: a.sangh_code.clone(),
            branch_code: a.branch_code.clone(),
            seq: a.seq,
            member_number: a.member_number.clone(),
        });
        *aux_counts.entry("memberNumberAssignments".to_string()).or_insert(0) += 1;
    }

    let mut remapped_bill_seqs: Vec<ExportedBillReceiptSequence> = Vec::with_capacity(bundle.auxiliary.bill_receipt_sequences.len());
    for s in &bundle.auxiliary.bill_receipt_sequences {
        let b_key = s.branch_code.trim().to_ascii_uppercase();
        let e_remapped = s
            .billing_entity_id
            .trim()
            .parse::<i32>()
            .ok()
            .and_then(|old_eid| id_maps.billing_entity.get(&old_eid).copied())
            .map(|nid| nid.to_string())
            .unwrap_or_else(|| s.billing_entity_id.trim().to_ascii_uppercase());
        let fy_key = narayani_date::canonical_fiscal_year_short(s.fiscal_year.trim());
        let floor = bundle_max_receipt_seq
            .get(&(b_key.clone(), s.billing_entity_id.trim().to_ascii_uppercase(), fy_key.clone()))
            .copied()
            .unwrap_or(0);
        let effective_seq = s.last_seq.max(floor);
        if let Err(err) = s_data
            .db
            .upsert_bill_receipt_sequence(&target_slug, &b_key, &e_remapped, &fy_key, effective_seq)
            .await
        {
            rollback_created_resources(&s_data, &created_for_rollback).await;
            let status = if err.is_conflict() {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            return HttpResponse::build(status).json(json!({
                "success": false,
                "error": if err.is_conflict() { "IMPORT_CONFLICT" } else { "IMPORT_WRITE_ERROR" },
                "message": format!("Failed upserting bill_receipt_sequences (rolled back {} created rows): {err}", created_for_rollback.len())
            }));
        }
        remapped_bill_seqs.push(ExportedBillReceiptSequence {
            tenant_slug: target_slug.clone(),
            branch_code: b_key,
            billing_entity_id: e_remapped,
            fiscal_year: fy_key,
            last_seq: effective_seq,
        });
        *aux_counts.entry("billReceiptSequences".to_string()).or_insert(0) += 1;
    }

    for l in &bundle.auxiliary.vehicle_distinct_links {
        let row = VehicleDistinctLinkRow {
            tenant_slug: target_slug.clone(),
            pair_hash: l.pair_hash.clone(),
            source_vehicle_uid: l.source_vehicle_uid.clone(),
            target_tqms_vehicle_id: l.target_tqms_vehicle_id.clone(),
            target_canonical_plate: l.target_canonical_plate.clone(),
            marked_by: l.marked_by.clone(),
            reason: l.reason.clone(),
        };
        if let Err(err) = s_data.db.upsert_vehicle_distinct_link(&row).await {
            rollback_created_resources(&s_data, &created_for_rollback).await;
            let status = if err.is_conflict() {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            return HttpResponse::build(status).json(json!({
                "success": false,
                "error": if err.is_conflict() { "IMPORT_CONFLICT" } else { "IMPORT_WRITE_ERROR" },
                "message": format!("Failed upserting vehicle_distinct_links (rolled back {} created rows): {err}", created_for_rollback.len())
            }));
        }
        *aux_counts.entry("vehicleDistinctLinks".to_string()).or_insert(0) += 1;
    }

    // Hydrate live Cache & PDF template registry
    {
        let mut cache = s_data.cache.write().await;
        for (rn, id, saved) in &created_snapshots {
            cache.write(*rn, *id, saved.clone());
            if *rn == ResourceName::PermissionResource {
                if let Some(inner) = saved.inner_content.as_ref() {
                    if let Ok(pol) = serde_json::from_value::<RolePermissionPolicy>(inner.clone()) {
                        cache.upsert_role_policy(narayani_auth::RolePermissionResource {
                            id: Some(*id),
                            resource_name: ResourceName::PermissionResource,
                            inner_content: pol,
                            external_content: saved.external_content.clone(),
                        });
                    } else if let Ok(ov) =
                        serde_json::from_value::<narayani_auth::UserPermissionOverride>(
                            inner.clone(),
                        )
                    {
                        cache.upsert_user_permission_override(
                            narayani_auth::UserPermissionOverrideResource {
                                id: Some(*id),
                                resource_name: ResourceName::PermissionResource,
                                inner_content: ov,
                                external_content: saved.external_content.clone(),
                            },
                        );
                    }
                }
            }
        }
        for seq in &bundle.auxiliary.member_number_sequences {
            cache.record_member_number_sequence(&seq.sangh_code, &seq.branch_code, seq.last_seq);
        }
        for a in &rekeyed_assignments {
            cache.record_member_number_assignment(
                &a.tenant_slug,
                &a.vehicle_key,
                &a.sangh_code,
                &a.branch_code,
                a.seq,
                a.member_number.clone(),
            );
        }
        for s in &remapped_bill_seqs {
            cache.record_bill_receipt_sequence(
                &s.tenant_slug,
                &s.branch_code,
                &s.billing_entity_id,
                &s.fiscal_year,
                s.last_seq,
            );
        }
        for l in &bundle.auxiliary.vehicle_distinct_links {
            cache.record_vehicle_distinct_link(
                &target_slug,
                &l.pair_hash,
                &l.source_vehicle_uid,
                l.target_tqms_vehicle_id.clone(),
                l.target_canonical_plate.clone(),
            );
        }
        cache.ensure_reports_fresh();
    }

    for tpl in pdf_templates_to_register {
        let _ = crate::billing_actions::register_branch_pdf_template(tpl);
    }

    for (rn, id, saved) in &created_snapshots {
        if matches!(
            rn,
            ResourceName::VehicleResource
                | ResourceName::BillResource
                | ResourceName::VehicleHistoryResource
                | ResourceName::SettingResource
        ) {
            s_data.after_cache_mutated(*rn, *id, Some(saved), false);
        }
    }

    let id_map_json = |m: &HashMap<i32, i32>| -> Map<String, Value> {
        let mut out = Map::new();
        for (k, v) in m {
            out.insert(k.to_string(), Value::from(*v));
        }
        out
    };

    audit::record_http_audit_async(HttpAuditEvent {
        req: Some(&req),
        category: AuditCategory::AccessControl,
        action: AuditAction::Create,
        status_code: StatusCode::CREATED.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("PlatformTenantImport".to_string()),
        resource_id: Some(target_slug.clone()),
        summary: format!(
            "Imported tenant '{}' ({} resources, {} auxiliary rows, merge={})",
            target_name_raw,
            created_snapshots.len(),
            aux_counts.values().sum::<usize>(),
            allow_merge
        ),
        branch_override: Some(target_name_raw.clone()),
        ..Default::default()
    });

    HttpResponse::Created().json(json!({
        "success": true,
        "dryRun": false,
        "tenant": target_name_raw,
        "tenantSlug": target_slug,
        "sanghCode": bundle.tenant.sangh_code,
        "insertedCounts": inserted_counts,
        "auxiliaryCounts": aux_counts,
        "totalInserted": created_snapshots.len(),
        "idMaps": {
            "billingEntity": id_map_json(&id_maps.billing_entity),
            "branch": id_map_json(&id_maps.branch),
            "vehicleCategory": id_map_json(&id_maps.vehicle_category),
            "billingRule": id_map_json(&id_maps.billing_rule),
            "user": id_map_json(&id_maps.user),
            "vehicle": id_map_json(&id_maps.vehicle),
            "bill": id_map_json(&id_maps.bill),
        },
        "warnings": warnings
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::test_helpers::{create_offline_mock_server_data_with_state, MockDbState};
    use crate::auth;
    use crate::middleware::AuthMiddleware;
    use actix_web::{test as aw_test, App};

    const SRC_TENANT: &str = "Alpha Transport Sangh";
    const SRC_SLUG: &str = "alpha-transport-sangh";
    const SRC_CODE: &str = "ALP";
    const OTHER_TENANT: &str = "Beta Cargo Sangh";
    const OTHER_SLUG: &str = "beta-cargo-sangh";
    const OTHER_CODE: &str = "BET";

    fn super_token() -> String {
        auth::create_jwt_with_tenant_context(
            "super@platform.test",
            &Roles::SuperAdmin,
            Some(999),
            Some("SuperAdmin".to_string()),
            None,
            None,
        )
        .unwrap()
    }

    fn role_token(role: Roles, email: &str, tenant: &str) -> String {
        let role_str = format!("{role:?}");
        auth::create_jwt_with_tenant_context(
            email,
            &role,
            Some(10),
            Some(role_str),
            Some(tenant.to_string()),
            Some(tenant.to_string()),
        )
        .unwrap()
    }

    fn seed_rich_tenant(st: &mut MockDbState) {
        // BillingEntityResource (id=10)
        st.seed(
            ResourceName::BillingEntityResource,
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingEntityResource),
                inner_content: Some(json!({
                    "name": "Alpha Main Entity",
                    "code": "MAIN",
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // BranchResource (id=20 -> billingEntityIds: [10])
        st.seed(
            ResourceName::BranchResource,
            DatabaseResource {
                id: Some(20),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({
                    "code": "HQ",
                    "name": "Head Office",
                    "phone": "9841000001",
                    "status": "ACTIVE",
                    "billingEntityIds": [10],
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // VehicleCategoryResource (id=30)
        st.seed(
            ResourceName::VehicleCategoryResource,
            DatabaseResource {
                id: Some(30),
                resource_name: Some(ResourceName::VehicleCategoryResource),
                inner_content: Some(json!({
                    "name": "Truck 10 Wheeler",
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // BillingRuleResource (id=40 -> vehicleCategoryId: 30)
        st.seed(
            ResourceName::BillingRuleResource,
            DatabaseResource {
                id: Some(40),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "title": "Monthly Fee",
                    "amount": 1500,
                    "vehicleCategoryId": 30,
                    "branchId": 20,
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // Unified SettingResource (id=50)
        st.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(50),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "schemaVersion": 1,
                    "sanghCode": SRC_CODE,
                    "sanghBranch": SRC_TENANT,
                    "fiscalYear": { "activeFiscalYear": "2083/84" },
                    "integrations": { "tqms": { "SanghBranch": SRC_TENANT } }
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // PDF template SettingResource (id=51)
        st.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(51),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "key": "pdf-template",
                    "sanghBranch": SRC_TENANT,
                    "manifest": {
                        "branchName": SRC_TENANT,
                        "branchSlug": SRC_SLUG,
                        "aliases": [SRC_TENANT],
                        "layout": "narayani_a4_landscape_v1",
                        "branding": {
                            "organizationName": "Alpha Transport Sangh",
                            "officeAddress": "Kathmandu",
                            "regionalOfficeText": "Central Office",
                            "organizationPurpose": "Transport Billing",
                            "receiptTitle": "Official Receipt",
                            "defaultBranchCode": "HQ",
                            "defaultBranchName": "Head Office",
                            "contactBranches": [{ "name": "Kathmandu", "phones": "01-555555" }]
                        }
                    }
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // Admin UserResource (id=60 -> branchId: 20)
        st.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(60),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "name": "Alpha Admin",
                    "email": "admin@alpha.test",
                    "password": "StrongPassword123!",
                    "role": "Admin",
                    "status": "ACTIVE",
                    "branchId": 20,
                    "sthaniyaBranch": SRC_TENANT,
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // SuperAdmin user (MUST be excluded from export)
        st.seed(
            ResourceName::UserResource,
            DatabaseResource {
                id: Some(61),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "name": "Root Super",
                    "email": "super@alpha.test",
                    "password": "RootPassword123!",
                    "role": "SuperAdmin",
                    "status": "ACTIVE",
                    "sthaniyaBranch": SRC_TENANT,
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // Active Admin RolePermissionPolicy (id=70)
        let mut admin_policy = narayani_auth::default_admin_policy(SRC_SLUG, Some(60));
        normalize_and_validate_policy(&mut admin_policy).unwrap();
        st.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(70),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(serde_json::to_value(admin_policy).unwrap()),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // USER_OVERRIDE PermissionResource (id=71 -> userId: 60)
        st.seed(
            ResourceName::PermissionResource,
            DatabaseResource {
                id: Some(71),
                resource_name: Some(ResourceName::PermissionResource),
                inner_content: Some(json!({
                    "scope": "USER_OVERRIDE",
                    "tenantId": SRC_SLUG,
                    "userId": 60,
                    "grants": [],
                    "denies": []
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // VehicleResource (id=80 -> categoryId: 30, branchId: 20)
        st.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(80),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({
                    "VehicleId": "TQMS-8001",
                    "vehicleUid": "vuid-alpha-1",
                    "VehicleNumber": "BA-1-KHA-1234",
                    "categoryId": 30,
                    "branchId": 20,
                    "SanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // VehicleHistoryResource (id=85) referencing dbId=80
        let vehicle_after_val = json!({
            "VehicleId": "TQMS-8001",
            "vehicleUid": "vuid-alpha-1",
            "VehicleNumber": "BA-1-KHA-1234",
            "categoryId": 30,
            "branchId": 20,
            "SanghBranch": SRC_TENANT
        });
        let mut chain = VehicleHistoryChain::new("vuid-alpha-1".to_string());
        chain.prepend_node(
            narayani_vehicle_history::VehicleChangeType::Create,
            Some(80),
            None,
            Some(&vehicle_after_val),
            Some("system".to_string()),
            None,
        );
        st.seed(
            ResourceName::VehicleHistoryResource,
            DatabaseResource {
                id: Some(85),
                resource_name: Some(ResourceName::VehicleHistoryResource),
                inner_content: Some(chain.to_json_value()),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // MemberResource (id=90)
        st.seed(
            ResourceName::MemberResource,
            DatabaseResource {
                id: Some(90),
                resource_name: Some(ResourceName::MemberResource),
                inner_content: Some(json!({
                    "memberNumber": format!("{SRC_CODE}-HQ-1"),
                    "vehicleDbId": 80,
                    "branchId": 20,
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // BillResource (id=100)
        st.seed(
            ResourceName::BillResource,
            DatabaseResource {
                id: Some(100),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.001",
                    "fiscalYear": "2083/84",
                    "branchId": 20,
                    "branchCode": "HQ",
                    "billingEntityId": 10,
                    "vehicleDbId": 80,
                    "createdByUserId": 60,
                    "totalAmount": 1500,
                    "items": [{ "ruleId": 40, "amount": 1500 }],
                    "sanghBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // ArchivedBillResource (id=110 -> originalBillId: 100)
        st.seed(
            ResourceName::ArchivedBillResource,
            DatabaseResource {
                id: Some(110),
                resource_name: Some(ResourceName::ArchivedBillResource),
                inner_content: Some(json!({
                    "receiptNumber": "MAIN.001",
                    "totalAmount": 1400,
                    "sanghBranch": SRC_TENANT
                })),
                external_content: Some(json!({
                    "originalBillId": 100,
                    "reason": "repaired"
                })),
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // ReportResource, FileResource, ActionLogsResource, AuditTrailResource
        st.seed(
            ResourceName::ReportResource,
            DatabaseResource {
                id: Some(120),
                resource_name: Some(ResourceName::ReportResource),
                inner_content: Some(json!({ "name": "Summary", "sanghBranch": SRC_TENANT })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        st.seed(
            ResourceName::FileResource,
            DatabaseResource {
                id: Some(130),
                resource_name: Some(ResourceName::FileResource),
                inner_content: Some(json!({ "filename": "logo.png", "sanghBranch": SRC_TENANT })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        st.seed(
            ResourceName::ActionLogsResource,
            DatabaseResource {
                id: Some(140),
                resource_name: Some(ResourceName::ActionLogsResource),
                inner_content: Some(json!({ "event": "create", "sanghBranch": SRC_TENANT })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        st.seed(
            ResourceName::AuditTrailResource,
            DatabaseResource {
                id: Some(150),
                resource_name: Some(ResourceName::AuditTrailResource),
                inner_content: Some(json!({ "summary": "audit", "sanghBranch": SRC_TENANT })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // Soft-deleted tombstone (MUST be excluded from export)
        st.seed(
            ResourceName::VehicleResource,
            DatabaseResource {
                id: Some(159),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: None,
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // CacheResource (MUST be excluded from export)
        st.seed(
            ResourceName::CacheResource,
            DatabaseResource {
                id: Some(160),
                resource_name: Some(ResourceName::CacheResource),
                inner_content: Some(json!({ "key": "cached", "sanghBranch": SRC_TENANT })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            },
        );
        // Other tenant row (MUST be excluded from Alpha export)
        st.seed(
            ResourceName::SettingResource,
            DatabaseResource {
                id: Some(200),
                resource_name: Some(ResourceName::SettingResource),
                inner_content: Some(json!({
                    "sanghCode": OTHER_CODE,
                    "sanghBranch": OTHER_TENANT
                })),
                external_content: None,
                sangh_branch: Some(OTHER_TENANT.to_string()),
            },
        );

        // Auxiliary rows for Alpha & Beta
        st.member_number_sequences.insert((SRC_CODE.to_string(), "HQ".to_string()), 3);
        st.member_number_sequences.insert((OTHER_CODE.to_string(), "HQ".to_string()), 9);
        st.member_number_assignments.insert(
            (SRC_SLUG.to_string(), "db:80".to_string()),
            (SRC_CODE.to_string(), "HQ".to_string(), 1, format!("{SRC_CODE}-HQ-1")),
        );
        st.member_number_assignments.insert(
            (OTHER_SLUG.to_string(), "db:999".to_string()),
            (OTHER_CODE.to_string(), "HQ".to_string(), 1, format!("{OTHER_CODE}-HQ-1")),
        );
        st.bill_receipt_sequences
            .insert((SRC_SLUG.to_string(), "HQ".to_string(), "10".to_string(), "2083/84".to_string()), 5);
        st.bill_receipt_sequences
            .insert((OTHER_SLUG.to_string(), "HQ".to_string(), "20".to_string(), "2083/84".to_string()), 7);
        st.vehicle_distinct_links.insert(
            (SRC_SLUG.to_string(), "pair-hash-1".to_string()),
            ("vuid-alpha-1".to_string(), Some("TQMS-999".to_string()), Some("BA-2-KHA-9999".to_string()), Some("admin".to_string()), Some("distinct".to_string())),
        );
    }

    macro_rules! init_transfer_app {
        ($s_data:expr) => {
            aw_test::init_service(
                App::new().app_data($s_data).service(
                    web::scope("/api/v1/platform")
                        .wrap(AuthMiddleware::with_role(Roles::SuperAdmin))
                        .route("/tenants/export", web::get().to(export_tenant_data_handler))
                        .service(
                            web::resource("/tenants/import")
                                .app_data(web::JsonConfig::default().limit(MAX_TENANT_IMPORT_PAYLOAD_BYTES))
                                .app_data(web::PayloadConfig::new(MAX_TENANT_IMPORT_PAYLOAD_BYTES))
                                .route(web::post().to(import_tenant_data_handler)),
                        ),
                ),
            )
            .await
        };
    }

    fn seeded_state() -> MockDbState {
        let mut st = MockDbState::default();
        seed_rich_tenant(&mut st);
        st
    }

    #[aw_test]
    async fn test_rbac_blocks_non_super_admin_on_export_and_import() {
        let mut st = MockDbState::default();
        seed_rich_tenant(&mut st);
        let (s_data, _db) = create_offline_mock_server_data_with_state(st).await;
        let app = init_transfer_app!(s_data);

        for (role, email) in [
            (Roles::Admin, "a@alpha.test"),
            (Roles::Operator, "o@alpha.test"),
            (Roles::User, "u@alpha.test"),
        ] {
            let tok = role_token(role, email, SRC_TENANT);
            let req = aw_test::TestRequest::get()
                .uri("/api/v1/platform/tenants/export?tenant=alpha-transport-sangh")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .to_request();
            let err = aw_test::try_call_service(&app, req)
                .await
                .err()
                .expect("expected 403 forbidden for non-SuperAdmin export");
            assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);

            let req = aw_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/import")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .set_json(json!({}))
                .to_request();
            let err = aw_test::try_call_service(&app, req)
                .await
                .err()
                .expect("expected 403 forbidden for non-SuperAdmin import");
            assert_eq!(err.as_response_error().status_code(), StatusCode::FORBIDDEN);
        }
    }

    #[aw_test]
    async fn test_export_isolation_flags_and_not_found() {
        let mut st = MockDbState::default();
        seed_rich_tenant(&mut st);
        let (s_data, _db) = create_offline_mock_server_data_with_state(st).await;
        let app = init_transfer_app!(s_data);
        let tok = super_token();

        // Missing tenant -> 400
        let req = aw_test::TestRequest::get()
            .uri("/api/v1/platform/tenants/export")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request();
        assert_eq!(aw_test::call_service(&app, req).await.status(), StatusCode::BAD_REQUEST);

        // Unknown tenant -> 404
        let req = aw_test::TestRequest::get()
            .uri("/api/v1/platform/tenants/export?tenant=non-existent-sangh")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request();
        assert_eq!(aw_test::call_service(&app, req).await.status(), StatusCode::NOT_FOUND);

        // Default export excludes logs, includes files, excludes Beta, SuperAdmin, tombstones, CacheResource
        let req = aw_test::TestRequest::get()
            .uri("/api/v1/platform/tenants/export?tenant=Alpha%20Transport%20Sangh")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request();
        let resp = aw_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let cd = resp.headers().get(header::CONTENT_DISPOSITION).unwrap().to_str().unwrap().to_string();
        assert!(cd.contains("tenant-export-alpha-transport-sangh.json"));
        let bundle: TenantExportBundle = aw_test::read_body_json(resp).await;
        assert_eq!(bundle.schema_version, 1);
        assert_eq!(bundle.tenant.slug, SRC_SLUG);
        assert_eq!(bundle.tenant.sangh_code.as_deref(), Some(SRC_CODE));
        assert_eq!(bundle.resources.user_resource.len(), 1); // SuperAdmin excluded
        assert_eq!(bundle.resources.setting_resource.len(), 2); // Beta excluded
        assert_eq!(bundle.resources.vehicle_resource.len(), 1); // tombstone excluded
        assert_eq!(bundle.resources.file_resource.len(), 1);
        assert_eq!(bundle.resources.action_logs_resource.len(), 0);
        assert_eq!(bundle.resources.audit_trail_resource.len(), 0);
        assert_eq!(bundle.auxiliary.member_number_assignments.len(), 1);
        assert_eq!(bundle.auxiliary.member_number_sequences.len(), 1);
        assert_eq!(bundle.auxiliary.bill_receipt_sequences.len(), 1);
        assert_eq!(bundle.auxiliary.vehicle_distinct_links.len(), 1);

        // includeLogs=true & includeFiles=false
        let req = aw_test::TestRequest::get()
            .uri("/api/v1/platform/tenants/export?tenant=alpha-transport-sangh&includeLogs=true&includeFiles=false")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request();
        let bundle2: TenantExportBundle = aw_test::call_and_read_body_json(&app, req).await;
        assert_eq!(bundle2.resources.file_resource.len(), 0);
        assert_eq!(bundle2.resources.action_logs_resource.len(), 1);
        assert_eq!(bundle2.resources.audit_trail_resource.len(), 1);
    }

    #[aw_test]
    async fn test_round_trip_export_dry_run_import_and_clone_with_fk_remapping() {
        // 1. Export from source DB
        let mut src_st = MockDbState::default();
        seed_rich_tenant(&mut src_st);
        let (src_data, _src_db) = create_offline_mock_server_data_with_state(src_st).await;
        let src_app = init_transfer_app!(src_data);
        let tok = super_token();

        let req = aw_test::TestRequest::get()
            .uri("/api/v1/platform/tenants/export?tenant=alpha-transport-sangh&includeLogs=true")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request();
        let bundle: TenantExportBundle = aw_test::call_and_read_body_json(&src_app, req).await;

        // 2. Import into a fresh clean DB (dry-run first, assert 0 writes)
        let (dst_data, dst_db) =
            create_offline_mock_server_data_with_state(MockDbState::default()).await;
        let dst_app = init_transfer_app!(dst_data.clone());

        let req = aw_test::TestRequest::post()
            .uri("/api/v1/platform/tenants/import?dryRun=true")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .set_json(&bundle)
            .to_request();
        let resp = aw_test::call_service(&dst_app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = aw_test::read_body_json(resp).await;
        assert_eq!(body["dryRun"], true);
        assert_eq!(body["valid"], true);
        assert!(dst_db.lock().await.tables.is_empty());

        // 3. Actual import into clean DB
        let req = aw_test::TestRequest::post()
            .uri("/api/v1/platform/tenants/import")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .set_json(&bundle)
            .to_request();
        let resp = aw_test::call_service(&dst_app, req).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let body: Value = aw_test::read_body_json(resp).await;
        assert_eq!(body["success"], true);
        assert_eq!(body["tenantSlug"], SRC_SLUG);
        let new_entity_id = body["idMaps"]["billingEntity"]["10"].as_i64().unwrap() as i32;
        let new_branch_id = body["idMaps"]["branch"]["20"].as_i64().unwrap() as i32;
        let new_cat_id = body["idMaps"]["vehicleCategory"]["30"].as_i64().unwrap() as i32;
        let new_rule_id = body["idMaps"]["billingRule"]["40"].as_i64().unwrap() as i32;
        let new_user_id = body["idMaps"]["user"]["60"].as_i64().unwrap() as i32;
        let new_vehicle_id = body["idMaps"]["vehicle"]["80"].as_i64().unwrap() as i32;
        let new_bill_id = body["idMaps"]["bill"]["100"].as_i64().unwrap() as i32;

        // Verify remapped FKs in MockDbState
        let st_after = dst_db.lock().await;
        let br = &st_after.tables["branchresource"][0];
        assert_eq!(br.inner_content.as_ref().unwrap()["billingEntityIds"][0], new_entity_id);
        let rule = &st_after.tables["billingruleresource"][0];
        assert_eq!(rule.inner_content.as_ref().unwrap()["vehicleCategoryId"], new_cat_id);
        let usr = &st_after.tables["userresource"][0];
        assert_eq!(usr.inner_content.as_ref().unwrap()["branchId"], new_branch_id);
        let perm_ov = st_after.tables["permissionresource"]
            .iter()
            .find(|p| p.inner_content.as_ref().unwrap().get("scope").and_then(Value::as_str) == Some("USER_OVERRIDE"))
            .unwrap();
        assert_eq!(perm_ov.inner_content.as_ref().unwrap()["userId"], new_user_id);
        let hist = &st_after.tables["vehiclehistoryresource"][0];
        let hist_chain = VehicleHistoryChain::from_json_value(hist.inner_content.as_ref().unwrap()).unwrap();
        assert_eq!(hist_chain.traverse_nodes()[0].db_id, Some(new_vehicle_id));
        assert_eq!(hist_chain.current_db_id, Some(new_vehicle_id));
        assert!(hist_chain.known_db_ids.contains(&new_vehicle_id));
        let bill = &st_after.tables["billresource"][0];
        assert_eq!(bill.inner_content.as_ref().unwrap()["items"][0]["ruleId"], new_rule_id);
        let ab = &st_after.tables["archivedbillresource"][0];
        assert_eq!(ab.external_content.as_ref().unwrap()["originalBillId"], new_bill_id);

        // Verify auxiliary DB rows remapped & rekeyed
        assert!(st_after
            .member_number_assignments
            .contains_key(&(SRC_SLUG.to_string(), format!("db:{new_vehicle_id}"))));
        assert_eq!(
            st_after.member_number_sequences.get(&(SRC_CODE.to_string(), "HQ".to_string())).copied(),
            Some(3)
        );
        assert_eq!(
            st_after
                .bill_receipt_sequences
                .get(&(SRC_SLUG.to_string(), "HQ".to_string(), new_entity_id.to_string(), "2083/84".to_string()))
                .copied(),
            Some(5)
        );
        assert!(st_after
            .vehicle_distinct_links
            .contains_key(&(SRC_SLUG.to_string(), "pair-hash-1".to_string())));

        // Verify PDF template registered
        drop(st_after);
        assert!(crate::billing_actions::resolve_registered_pdf_template_for_branch(SRC_TENANT).is_some());

        // 4. Clone same bundle into same DB under new tenantName + sanghCode
        let clone_req = json!({
            "targetTenantName": "Gamma Freight Sangh",
            "targetSanghCode": "GAM",
            "bundle": bundle
        });
        let req = aw_test::TestRequest::post()
            .uri("/api/v1/platform/tenants/import")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .set_json(&clone_req)
            .to_request();
        let resp = aw_test::call_service(&dst_app, req).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let clone_body: Value = aw_test::read_body_json(resp).await;
        assert_eq!(clone_body["tenantSlug"], "gamma-freight-sangh");
        assert_eq!(clone_body["sanghCode"], "GAM");
        assert!(clone_body["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "SANGH_CODE_REWRITTEN"));

        // Verify cloned memberNumber rewritten to GAM-HQ-1
        let st_cloned = dst_db.lock().await;
        let gamma_vid = clone_body["idMaps"]["vehicle"]["80"].as_i64().unwrap() as i32;
        let (_, _, _, mnum) = st_cloned
            .member_number_assignments
            .get(&("gamma-freight-sangh".to_string(), format!("db:{gamma_vid}")))
            .unwrap();
        assert_eq!(mnum, "GAM-HQ-1");

        // 5. Verify imported Admin JWT works on /api/v1/bootstrap, /bills/list, /members/list
        drop(st_cloned);
        let gamma_admin_tok = auth::create_jwt_with_tenant_context(
            "admin@alpha.test",
            &Roles::Admin,
            Some(clone_body["idMaps"]["user"]["60"].as_i64().unwrap() as i32),
            Some("Admin".to_string()),
            Some("Gamma Freight Sangh".to_string()),
            Some("Gamma Freight Sangh".to_string()),
        )
        .unwrap();
        let live_app = aw_test::init_service(
            App::new()
                .app_data(dst_data)
                .service(
                    web::scope("/api/v1")
                        .wrap(AuthMiddleware::with_roles(&[Roles::Admin, Roles::SuperAdmin]))
                        .route("/bootstrap", web::get().to(crate::views::bootstrap_handler))
                        .route("/bills/list", web::get().to(crate::views::bills_list_handler))
                        .route("/members/list", web::get().to(crate::views::members_list_handler)),
                ),
        )
        .await;
        for path in ["/api/v1/bootstrap", "/api/v1/bills/list", "/api/v1/members/list"] {
            let req = aw_test::TestRequest::get()
                .uri(path)
                .insert_header(("Authorization", format!("Bearer {gamma_admin_tok}")))
                .to_request();
            let resp = aw_test::call_service(&live_app, req).await;
            assert_eq!(resp.status(), StatusCode::OK, "Expected 200 on {path}");
        }
    }

    #[aw_test]
    async fn test_import_rejects_collisions_and_validation_errors_with_zero_writes() {
        // Export valid baseline bundle
        let mut src_st = MockDbState::default();
        seed_rich_tenant(&mut src_st);
        let (src_data, _src_db) = create_offline_mock_server_data_with_state(seeded_state()).await;
        let src_app = init_transfer_app!(src_data);
        let tok = super_token();
        let req = aw_test::TestRequest::get()
            .uri("/api/v1/platform/tenants/export?tenant=alpha-transport-sangh")
            .insert_header(("Authorization", format!("Bearer {tok}")))
            .to_request();
        let base_bundle: TenantExportBundle = aw_test::call_and_read_body_json(&src_app, req).await;

        // A. Existing tenant collision (409 TENANT_ALREADY_EXISTS)
        {
            let (data, _db) = create_offline_mock_server_data_with_state(seeded_state()).await;
            let app = init_transfer_app!(data);
            let req = aw_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/import")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .set_json(&base_bundle)
                .to_request();
            let resp = aw_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let body: Value = aw_test::read_body_json(resp).await;
            assert!(body["collisions"].as_array().unwrap().iter().any(|c| c["code"] == "TENANT_ALREADY_EXISTS"));
        }

        // B. Global sanghCode & membership ID & sequence collisions on renamed tenant
        {
            let (data, _db) = create_offline_mock_server_data_with_state(seeded_state()).await;
            let app = init_transfer_app!(data);
            let req = aw_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/import")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .set_json(json!({
                    "targetTenantName": "Delta Sangh",
                    "bundle": base_bundle
                }))
                .to_request();
            let resp = aw_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let body: Value = aw_test::read_body_json(resp).await;
            let codes: HashSet<String> = body["collisions"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|c| c["code"].as_str().map(String::from))
                .collect();
            assert!(codes.contains("SANGH_CODE_COLLISION"), "got {codes:?}");
            assert!(codes.contains("MEMBERSHIP_ID_COLLISION"), "got {codes:?}");
            assert!(codes.contains("MEMBERSHIP_SEQUENCE_COLLISION"), "got {codes:?}");
        }

        // C. Intra-bundle duplicate memberNumber + sequence underflow
        {
            let mut bad = base_bundle.clone();
            bad.auxiliary.member_number_assignments.push(ExportedMemberNumberAssignment {
                tenant_slug: SRC_SLUG.to_string(),
                vehicle_key: "db:81".to_string(),
                sangh_code: SRC_CODE.to_string(),
                branch_code: "HQ".to_string(),
                seq: 1,
                member_number: format!("{SRC_CODE}-HQ-1"),
            });
            bad.auxiliary.member_number_sequences[0].last_seq = 0; // underflow below seq=1
            let (data, db) = create_offline_mock_server_data_with_state(MockDbState::default()).await;
            let app = init_transfer_app!(data);
            let req = aw_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/import")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .set_json(&bad)
                .to_request();
            let resp = aw_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let body: Value = aw_test::read_body_json(resp).await;
            assert!(body["validationErrors"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["code"] == "MEMBERSHIP_SEQUENCE_UNDERFLOW"));
            assert!(body["collisions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["code"] == "MEMBERSHIP_ID_COLLISION"));
            assert!(db.lock().await.tables.is_empty());
        }

        // D. Validation errors: schema version, SuperAdmin user, invalid branch phone, missing Admin policy, broken FK, cross-tenant
        {
            let mut bad = base_bundle.clone();
            bad.schema_version = 99;
            bad.resources.user_resource.push(DatabaseResource {
                id: Some(900),
                resource_name: Some(ResourceName::UserResource),
                inner_content: Some(json!({
                    "email": "evil@alpha.test",
                    "password": "pass",
                    "role": "SuperAdmin",
                    "sthaniyaBranch": SRC_TENANT
                })),
                external_content: None,
                sangh_branch: Some(SRC_TENANT.to_string()),
            });
            bad.resources.branch_resource[0].inner_content.as_mut().unwrap()["phone"] = json!("12345");
            bad.resources.permission_resource.clear();
            bad.resources.bill_resource[0].inner_content.as_mut().unwrap()["branchId"] = json!(9999);
            bad.resources.vehicle_resource.push(DatabaseResource {
                id: Some(901),
                resource_name: Some(ResourceName::VehicleResource),
                inner_content: Some(json!({ "VehicleId": "X", "SanghBranch": OTHER_TENANT })),
                external_content: None,
                sangh_branch: Some(OTHER_TENANT.to_string()),
            });

            let (data, db) = create_offline_mock_server_data_with_state(MockDbState::default()).await;
            let app = init_transfer_app!(data);
            let req = aw_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/import")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .set_json(&bad)
                .to_request();
            let resp = aw_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let body: Value = aw_test::read_body_json(resp).await;
            let codes: HashSet<String> = body["validationErrors"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|e| e["code"].as_str().map(String::from))
                .collect();
            for expected in [
                "UNSUPPORTED_SCHEMA_VERSION",
                "SUPER_ADMIN_IMPORT_FORBIDDEN",
                "INVALID_BRANCH_PAYLOAD",
                "MISSING_ADMIN_PERMISSION_POLICY",
                "BROKEN_FOREIGN_KEY",
                "CROSS_TENANT_CONTAMINATION",
            ] {
                assert!(codes.contains(expected), "missing {expected} in {codes:?}");
            }
            assert!(db.lock().await.tables.is_empty());
        }

        // E. Duplicate VehicleId & duplicate receiptNumber & duplicate email inside bundle
        {
            let mut bad = base_bundle.clone();
            bad.resources.vehicle_resource.push(bad.resources.vehicle_resource[0].clone());
            bad.resources.vehicle_resource[1].id = Some(81);
            bad.resources.vehicle_resource[1].inner_content.as_mut().unwrap()["vehicleUid"] = json!("vuid-alpha-2");
            bad.resources.bill_resource.push(bad.resources.bill_resource[0].clone());
            bad.resources.bill_resource[1].id = Some(101);
            bad.resources.user_resource.push(bad.resources.user_resource[0].clone());
            bad.resources.user_resource[1].id = Some(62);

            let (data, db) = create_offline_mock_server_data_with_state(MockDbState::default()).await;
            let app = init_transfer_app!(data);
            let req = aw_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/import")
                .insert_header(("Authorization", format!("Bearer {tok}")))
                .set_json(&bad)
                .to_request();
            let resp = aw_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let body: Value = aw_test::read_body_json(resp).await;
            let codes: HashSet<String> = body["collisions"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|c| c["code"].as_str().map(String::from))
                .collect();
            for expected in [
                "VEHICLE_ID_COLLISION",
                "RECEIPT_NUMBER_COLLISION",
                "USER_EMAIL_COLLISION",
            ] {
                assert!(codes.contains(expected), "missing {expected} in {codes:?}");
            }
            assert!(db.lock().await.tables.is_empty());
        }
    }
}
