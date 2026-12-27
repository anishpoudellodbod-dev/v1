use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, Utc};
use narayani_core::{
    extract_bill_vehicle, extract_string_or_int, is_bill_ignored, normalize_vehicle_number_cow,
    DatabaseResource, SettingSmsTemplate,
};
use narayani_date::{
    ad_to_bs_ymd, extract_bill_inferred_fiscal_year, extract_bill_period_start_fiscal_year,
    format_bs_fiscal_year_full, format_ymd_into, parse_fiscal_year_start,
    parse_naive_date_converting_bs_to_ad, DEFAULT_FISCAL_YEAR_START,
};
use rustc_hash::FxHashSet;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};
use serde_json::Value;

fn default_true() -> bool {
    true
}

fn default_schema_version() -> u32 {
    1
}

fn default_vat_rate() -> f64 {
    13.0
}

fn default_cancel_hours() -> u64 {
    24
}

fn default_min_paid_rules() -> usize {
    1
}

fn default_years_back() -> u32 {
    4
}

fn default_years_forward() -> u32 {
    1
}

fn default_sms_provider() -> String {
    "samayasms".to_string()
}

fn deserialize_opt_string_id<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    Ok(val.and_then(|v| match v {
        Value::Null => None,
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }))
}

fn deserialize_string_id<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    match val {
        Value::String(s) => Ok(s.trim().to_string()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Null => Ok(String::new()),
        other => Err(de::Error::custom(format!(
            "expected string or numeric id, got {other}"
        ))),
    }
}

fn deserialize_string_id_vec<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    let Some(Value::Array(items)) = val else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            Value::String(s) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    out.push(trimmed.to_string());
                }
            }
            Value::Number(n) => out.push(n.to_string()),
            _ => {}
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VatSettings {
    #[serde(default = "default_vat_rate")]
    pub rate: f64,
    #[serde(default)]
    pub enabled: bool,
    #[serde(
        rename = "billingEntityIds",
        default,
        deserialize_with = "deserialize_string_id_vec"
    )]
    pub billing_entity_ids: Vec<String>,
}

impl Default for VatSettings {
    fn default() -> Self {
        Self {
            rate: default_vat_rate(),
            enabled: false,
            billing_entity_ids: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MonthlyPaidArrearsSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(
        rename = "fiscalYear",
        alias = "fiscalYearId",
        default,
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub fiscal_year: Option<String>,
    #[serde(
        rename = "feeHeadId",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub fee_head_id: Option<String>,
    #[serde(
        rename = "billingRuleId",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub billing_rule_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PaidExpiredArrearsSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(
        rename = "billingRuleId",
        default,
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub billing_rule_id: Option<String>,
    #[serde(
        rename = "feeHeadId",
        alias = "fee_head_id",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub fee_head_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ArrearsSettings {
    #[serde(rename = "monthlyPaid", default)]
    pub monthly_paid: MonthlyPaidArrearsSettings,
    #[serde(rename = "paidExpired", default)]
    pub paid_expired: PaidExpiredArrearsSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkedFeeRule {
    #[serde(default, deserialize_with = "deserialize_string_id")]
    pub id: String,
    #[serde(default = "default_true")]
    pub active: bool,
    #[serde(
        rename = "fiscalYear",
        alias = "fiscalYearId",
        default,
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub fiscal_year: Option<String>,
    #[serde(rename = "linkedFeeHeadId", deserialize_with = "deserialize_string_id")]
    pub linked_fee_head_id: String,
    #[serde(rename = "sourceFeeHeadId", deserialize_with = "deserialize_string_id")]
    pub source_fee_head_id: String,
    #[serde(rename = "oncePerFiscalYear", default)]
    pub once_per_fiscal_year: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LinkedFeeRulesSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub rules: Vec<LinkedFeeRule>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct BillingSettings {
    #[serde(default)]
    pub vat: VatSettings,
    #[serde(default)]
    pub arrears: ArrearsSettings,
    #[serde(rename = "linkedFeeRules", default)]
    pub linked_fee_rules: LinkedFeeRulesSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptCancellationSettings {
    #[serde(default = "default_cancel_hours")]
    pub hours: u64,
    #[serde(default)]
    pub enabled: bool,
}

impl Default for ReceiptCancellationSettings {
    fn default() -> Self {
        Self {
            hours: default_cancel_hours(),
            enabled: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ReceiptsSettings {
    #[serde(default)]
    pub cancellation: ReceiptCancellationSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InsuranceEligibilitySettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(
        rename = "ruleIds",
        default,
        deserialize_with = "deserialize_string_id_vec"
    )]
    pub rule_ids: Vec<String>,
    #[serde(rename = "minPaidRules", default = "default_min_paid_rules")]
    pub min_paid_rules: usize,
}

impl Default for InsuranceEligibilitySettings {
    fn default() -> Self {
        Self {
            enabled: false,
            rule_ids: Vec::new(),
            min_paid_rules: default_min_paid_rules(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct InsuranceSettings {
    #[serde(default)]
    pub eligibility: InsuranceEligibilitySettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiscalYearSelectorSettings {
    #[serde(rename = "yearsBack", default = "default_years_back")]
    pub years_back: u32,
    #[serde(rename = "yearsForward", default = "default_years_forward")]
    pub years_forward: u32,
    #[serde(
        rename = "archivedYears",
        default,
        deserialize_with = "deserialize_string_id_vec"
    )]
    pub archived_years: Vec<String>,
}

impl Default for FiscalYearSelectorSettings {
    fn default() -> Self {
        Self {
            years_back: default_years_back(),
            years_forward: default_years_forward(),
            archived_years: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiscalYearAccessEntry {
    pub status: String,
    #[serde(rename = "updatedAt", default)]
    pub updated_at: Option<String>,
    #[serde(rename = "updatedBy", default)]
    pub updated_by: Option<String>,
    #[serde(rename = "fiscalYear")]
    pub fiscal_year: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FiscalYearBillingAccessSettings {
    #[serde(rename = "nextYear", default)]
    pub next_year: Option<FiscalYearAccessEntry>,
    #[serde(rename = "previousYear", default)]
    pub previous_year: Option<FiscalYearAccessEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FiscalYearSettings {
    #[serde(default)]
    pub selector: FiscalYearSelectorSettings,
    #[serde(rename = "billingAccess", default)]
    pub billing_access: FiscalYearBillingAccessSettings,
    #[serde(rename = "activeFiscalYears", default)]
    pub active_fiscal_years: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TqmsIntegrationSettings {
    #[serde(
        rename = "SanghBranch",
        alias = "sanghBranch",
        alias = "sthaniyaBranch",
        default,
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub sangh_branch: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct IntegrationsSettings {
    #[serde(default)]
    pub tqms: TqmsIntegrationSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SmsNotificationSettings {
    #[serde(rename = "apiKey", default)]
    pub api_key: String,
    #[serde(rename = "baseUrl", default)]
    pub base_url: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_sms_provider")]
    pub provider: String,
    #[serde(rename = "senderId", default)]
    pub sender_id: String,
    #[serde(rename = "apiSecret", default)]
    pub api_secret: String,
    #[serde(
        rename = "routeId",
        alias = "routeid",
        alias = "route_id",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub route_id: Option<String>,
    #[serde(
        rename = "campaignId",
        alias = "campaign",
        alias = "campaign_id",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub campaign_id: Option<String>,
    #[serde(default)]
    pub templates: Vec<SettingSmsTemplate>,
    #[serde(rename = "webhookUrl", default)]
    pub webhook_url: String,
    #[serde(rename = "defaultCountryCode", default)]
    pub default_country_code: String,
}

impl Default for SmsNotificationSettings {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            base_url: String::new(),
            enabled: true,
            provider: default_sms_provider(),
            sender_id: String::new(),
            api_secret: String::new(),
            route_id: None,
            campaign_id: None,
            templates: Vec::new(),
            webhook_url: String::new(),
            default_country_code: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct NotificationsSettings {
    #[serde(default)]
    pub sms: SmsNotificationSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisplacedTaggingSettings {
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for DisplacedTaggingSettings {
    fn default() -> Self {
        Self { enabled: true }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct VehicleManagementSettings {
    #[serde(rename = "displacedTagging", default)]
    pub displaced_tagging: DisplacedTaggingSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct VehicleTypeGroup {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "vehicleTypes", default)]
    pub vehicle_types: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MahasangReportSettings {
    #[serde(rename = "defaultGroupId", default)]
    pub default_group_id: String,
    #[serde(rename = "defaultVehicleTypes", default)]
    pub default_vehicle_types: Vec<String>,
    #[serde(rename = "vehicleTypeGroups", default)]
    pub vehicle_type_groups: Vec<VehicleTypeGroup>,
}

impl MahasangReportSettings {
    /// Resolves default Mahasangh vehicleTypes:
    /// if `defaultGroupId` matches a group in `vehicleTypeGroups`, uses that group's `vehicleTypes`;
    /// otherwise falls back to `defaultVehicleTypes`.
    pub fn resolve_default_vehicle_types(&self) -> Vec<String> {
        let gid = self.default_group_id.trim();
        if !gid.is_empty() {
            if let Some(group) = self
                .vehicle_type_groups
                .iter()
                .find(|g| g.id.trim() == gid || g.id.trim().eq_ignore_ascii_case(gid))
            {
                return group.vehicle_types.clone();
            }
        }
        self.default_vehicle_types.clone()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ReportsSettings {
    #[serde(default)]
    pub mahasang: MahasangReportSettings,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppSettings {
    #[serde(rename = "schemaVersion", default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(
        rename = "sanghCode",
        alias = "sangh_code",
        alias = "SANGH_CODE",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_id"
    )]
    pub sangh_code: Option<String>,
    #[serde(default)]
    pub billing: BillingSettings,
    #[serde(default)]
    pub receipts: ReceiptsSettings,
    #[serde(default)]
    pub insurance: InsuranceSettings,
    #[serde(rename = "fiscalYear", default)]
    pub fiscal_year: FiscalYearSettings,
    #[serde(default)]
    pub integrations: IntegrationsSettings,
    #[serde(default)]
    pub notifications: NotificationsSettings,
    #[serde(rename = "vehicleManagement", default)]
    pub vehicle_management: VehicleManagementSettings,
    #[serde(default)]
    pub reports: ReportsSettings,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            schema_version: default_schema_version(),
            sangh_code: None,
            billing: BillingSettings::default(),
            receipts: ReceiptsSettings::default(),
            insurance: InsuranceSettings::default(),
            fiscal_year: FiscalYearSettings::default(),
            integrations: IntegrationsSettings::default(),
            notifications: NotificationsSettings::default(),
            vehicle_management: VehicleManagementSettings::default(),
            reports: ReportsSettings::default(),
        }
    }
}

impl AppSettings {
    /// Parses both the new unified nested `SettingResource` schema and legacy flat keys.
    pub fn from_inner_value(inner: &Value) -> Self {
        let mut settings: AppSettings = AppSettings::deserialize(inner).unwrap_or_default();

        if settings.sangh_code.is_none() {
            settings.sangh_code = extract_sangh_code_from_value(inner);
        }
        if inner.pointer("/billing/vat").is_none() {
            if let Some(v) = inner.get("vat") {
                if let Ok(parsed) = VatSettings::deserialize(v) {
                    settings.billing.vat = parsed;
                }
            }
        }
        if inner.pointer("/billing/arrears").is_none() {
            if let Some(a) = inner.get("arrears") {
                if let Ok(parsed) = ArrearsSettings::deserialize(a) {
                    settings.billing.arrears = parsed;
                }
            }
        }
        if inner.pointer("/billing/linkedFeeRules").is_none() {
            if let Some(l) = inner.get("linkedFeeRules") {
                if let Ok(parsed) = LinkedFeeRulesSettings::deserialize(l) {
                    settings.billing.linked_fee_rules = parsed;
                }
            }
        }
        if inner.pointer("/receipts/cancellation").is_none() {
            if let Some(c) = inner.get("receiptCancelWindow") {
                if let Ok(parsed) = ReceiptCancellationSettings::deserialize(c) {
                    settings.receipts.cancellation = parsed;
                }
            }
        }
        if inner.pointer("/insurance/eligibility").is_none() {
            if let Some(e) = inner.get("insuranceEligibility") {
                if let Ok(parsed) = InsuranceEligibilitySettings::deserialize(e) {
                    settings.insurance.eligibility = parsed;
                }
            }
        }
        if settings.integrations.tqms.sangh_branch.is_none() {
            settings.integrations.tqms.sangh_branch = resolve_tqms_sangh_branch_from_value(inner);
        }
        if inner.pointer("/notifications/sms").is_none() {
            if let Some(s) = inner.get("smsSettings").or_else(|| inner.get("sms_settings")) {
                if let Ok(parsed) = SmsNotificationSettings::deserialize(s) {
                    settings.notifications.sms = parsed;
                }
            }
        }
        if inner.pointer("/vehicleManagement/displacedTagging").is_none() {
            if let Some(d) = inner.get("displacedTagging") {
                if let Ok(parsed) = DisplacedTaggingSettings::deserialize(d) {
                    settings.vehicle_management.displaced_tagging = parsed;
                }
            }
        }

        settings
    }
}

#[inline]
pub fn is_structured_setting_object(inner: &Value) -> bool {
    let Some(map) = inner.as_object() else {
        return false;
    };
    if let Some(key) = map.get("key").and_then(Value::as_str).map(str::trim) {
        if key.eq_ignore_ascii_case("fiscal-year-management")
            || key.eq_ignore_ascii_case("pdf-template")
        {
            return false;
        }
    }
    [
        "schemaVersion",
        "billing",
        "receipts",
        "insurance",
        "fiscalYear",
        "integrations",
        "notifications",
        "vehicleManagement",
        "vat",
        "arrears",
        "linkedFeeRules",
        "receiptCancelWindow",
        "insuranceEligibility",
        "smsSettings",
        "displacedTagging",
    ]
    .iter()
    .any(|k| map.contains_key(*k))
}

pub fn extract_sangh_code_from_value(inner: &Value) -> Option<String> {
    if let Some(code) = narayani_core::extract_setting_sangh_code(inner) {
        return Some(code);
    }
    for ptr in [
        "/integrations/tqms/sanghCode",
        "/integrations/tqms/SANGH_CODE",
    ] {
        if let Some(val) = inner.pointer(ptr) {
            if let Some(code) = extract_string_or_int(Some(val)) {
                if !code.is_empty() {
                    return Some(code);
                }
            }
        }
    }
    None
}

pub fn resolve_sangh_code_from_resources<'a, I>(resources: I) -> Option<String>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut best: Option<(bool, i32, String)> = None;
    for res in resources {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        let Some(code) = extract_sangh_code_from_value(inner) else {
            continue;
        };
        let res_id = res.id.unwrap_or(0);
        let structured = is_structured_setting_object(inner);
        let should_replace = match &best {
            None => true,
            Some((best_structured, best_id, _)) => (structured, res_id) > (*best_structured, *best_id),
        };
        if should_replace {
            best = Some((structured, res_id, code));
        }
    }
    best.map(|(_, _, code)| code)
}

/// Loads the highest-priority `AppSettings` from a slice/iterator of `SettingResource` items.
pub fn load_settings_from_resources<'a, I>(resources: I) -> Option<AppSettings>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut best: Option<(bool, i32, AppSettings)> = None;
    for res in resources {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        if !inner.is_object() {
            continue;
        }
        let res_id = res.id.unwrap_or(0);
        let structured = is_structured_setting_object(inner);
        let should_replace = match &best {
            None => true,
            Some((best_structured, best_id, _)) => (structured, res_id) > (*best_structured, *best_id),
        };
        if should_replace {
            best = Some((structured, res_id, AppSettings::from_inner_value(inner)));
        }
    }
    best.map(|(_, _, s)| s)
}

/// Loads `AppSettings` strictly scoped to `tenant_ctx` with deterministic `id` ordering.
pub fn load_settings_for_tenant<'a, I>(
    resources: I,
    tenant_ctx: &narayani_core::TenantContext,
) -> Option<AppSettings>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut scoped: Vec<&DatabaseResource> = resources
        .into_iter()
        .filter(|r| tenant_ctx.allows_resource(r))
        .collect();
    scoped.sort_by_key(|r| r.id.unwrap_or(0));
    load_settings_from_resources(scoped)
}

/// Builds a map of `tenant_slug -> Arc<AppSettings>` and fallback global default settings
/// from all `SettingResource` rows in deterministic `id ASC` order.
pub fn build_tenant_settings_map<'a, I>(
    resources: I,
) -> (
    std::collections::HashMap<String, std::sync::Arc<AppSettings>>,
    std::sync::Arc<AppSettings>,
)
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut sorted: Vec<&DatabaseResource> = resources.into_iter().collect();
    sorted.sort_by_key(|r| r.id.unwrap_or(0));

    let mut by_tenant_rows: std::collections::HashMap<String, Vec<&DatabaseResource>> =
        std::collections::HashMap::new();
    for res in &sorted {
        if let Some(branch) = narayani_core::extract_sangh_branch_from_resource(res) {
            for tok in narayani_core::split_sangh_branches(&branch) {
                let slug = narayani_core::normalize_tenant_slug(&tok);
                if !slug.is_empty() {
                    by_tenant_rows.entry(slug).or_default().push(*res);
                }
            }
        }
    }

    let mut out = std::collections::HashMap::with_capacity(by_tenant_rows.len());
    for (slug, rows) in by_tenant_rows {
        if let Some(s) = load_settings_from_resources(rows) {
            out.insert(slug, std::sync::Arc::new(s));
        }
    }
    let default_settings =
        std::sync::Arc::new(load_settings_from_resources(sorted).unwrap_or_default());
    (out, default_settings)
}


pub fn resolve_tqms_sangh_branch_from_value(inner: &Value) -> Option<String> {
    for ptr in [
        "/integrations/tqms/SanghBranch",
        "/integrations/tqms/sanghBranch",
        "/integrations/tqms/sthaniyaBranch",
    ] {
        if let Some(s) = inner.pointer(ptr).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    for key in ["SanghBranch", "sanghBranch", "sthaniyaBranch"] {
        if let Some(s) = inner.get(key).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub fn is_displaced_tagging_enabled_in_resources<'a, I>(resources: I) -> bool
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let mut best: Option<(i32, bool)> = None;
    for res in resources {
        let Some(inner) = res.inner_content.as_ref() else {
            continue;
        };
        let explicit = inner
            .pointer("/vehicleManagement/displacedTagging/enabled")
            .and_then(Value::as_bool)
            .or_else(|| {
                inner
                    .get("displacedTagging")
                    .and_then(|d| d.get("enabled"))
                    .and_then(Value::as_bool)
            });
        if let Some(enabled) = explicit {
            let res_id = res.id.unwrap_or(0);
            if best.as_ref().is_none_or(|(best_id, _)| res_id >= *best_id) {
                best = Some((res_id, enabled));
            }
        }
    }
    best.map(|(_, enabled)| enabled).unwrap_or(true)
}

// =========================================================================
// Domain 1: Billing VAT Calculation
// =========================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VatCalculationResult {
    pub enabled: bool,
    pub subtotal: f64,
    pub taxable_subtotal: f64,
    pub discount: f64,
    pub vat_rate_pct: f64,
    pub vat_amount: f64,
    pub total: f64,
    pub vat_billing_entity_ids: Vec<String>,
}

#[inline]
fn round2(val: f64) -> f64 {
    (val * 100.0).round() / 100.0
}

pub fn calculate_vat(vat: &VatSettings, items: &[Value], discount: f64) -> VatCalculationResult {
    let mut subtotal = 0.0_f64;
    let mut taxable_subtotal = 0.0_f64;
    let discount_clamped = discount.max(0.0);

    for item in items {
        let amount = item
            .get("amount")
            .and_then(|v| {
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            })
            .unwrap_or(0.0);
        subtotal += amount;

        if vat.enabled {
            let entity_id = extract_string_or_int(
                item.get("billingEntityId")
                    .or_else(|| item.get("billing_entity_id")),
            );
            if let Some(ref eid) = entity_id {
                let eid_t = eid.trim();
                if vat
                    .billing_entity_ids
                    .iter()
                    .any(|allowed| allowed.trim() == eid_t)
                {
                    taxable_subtotal += amount;
                }
            }
        }
    }

    let subtotal = round2(subtotal);
    let taxable_subtotal = round2(taxable_subtotal);
    let vat_rate_pct = if vat.enabled { vat.rate } else { 0.0 };
    let vat_amount = if vat.enabled && taxable_subtotal > 0.0 {
        round2(taxable_subtotal * vat.rate / 100.0)
    } else {
        0.0
    };
    let net_after_discount = (subtotal - discount_clamped).max(0.0);
    let total = round2(net_after_discount + vat_amount);

    VatCalculationResult {
        enabled: vat.enabled,
        subtotal,
        taxable_subtotal,
        discount: round2(discount_clamped),
        vat_rate_pct,
        vat_amount,
        total,
        vat_billing_entity_ids: if vat.enabled {
            vat.billing_entity_ids.clone()
        } else {
            Vec::new()
        },
    }
}

// =========================================================================
// Shared Vehicle / Date / Bill Matching Helpers
// =========================================================================

#[inline]
fn fiscal_years_canonically_match(a: &str, b: &str) -> bool {
    let ta = a.trim();
    let tb = b.trim();
    if ta.eq_ignore_ascii_case(tb) {
        return true;
    }
    match (parse_fiscal_year_start(ta), parse_fiscal_year_start(tb)) {
        (Some(ya), Some(yb)) => ya == yb,
        _ => false,
    }
}

#[inline]
pub fn bill_matches_vehicle(
    inner: &Value,
    target_id: Option<&str>,
    target_norm_num: Option<&str>,
) -> bool {
    let (v_id, v_num) = extract_bill_vehicle(inner);
    if let (Some(tid), Some(bid)) = (target_id.map(str::trim).filter(|s| !s.is_empty()), v_id) {
        if bid.trim() == tid {
            return true;
        }
    }
    if let (Some(tnorm), Some(bnum)) = (
        target_norm_num,
        v_num.and_then(normalize_vehicle_number_cow),
    ) {
        if bnum.as_ref() == tnorm {
            return true;
        }
    }
    false
}

fn extract_bill_canonical_fiscal_year(inner: &Value) -> Option<String> {
    if let Some(explicit) =
        extract_string_or_int(inner.get("fiscalYear")).or_else(|| extract_string_or_int(inner.get("fiscalYearId")))
    {
        if parse_fiscal_year_start(&explicit).is_some() {
            return Some(explicit);
        }
    }
    if let Some(period_fy) = extract_bill_period_start_fiscal_year(inner) {
        return Some(period_fy);
    }
    extract_bill_inferred_fiscal_year(inner)
}

fn resolve_fee_head_id_for_billing_rule(
    rule_id: &str,
    billing_rules: &[&DatabaseResource],
) -> Option<String> {
    let target = rule_id.trim();
    let target_i32 = target.parse::<i32>().ok();
    for rule in billing_rules {
        let Some(inner) = rule.inner_content.as_ref() else {
            continue;
        };
        let id_matches = (target_i32.is_some() && rule.id == target_i32)
            || extract_string_or_int(inner.get("id")).as_deref() == Some(target);
        if id_matches {
            if let Some(fid) = extract_string_or_int(
                inner
                    .pointer("/feeHead/id")
                    .or_else(|| inner.get("feeHeadId"))
                    .or_else(|| inner.get("fee_head_id")),
            ) {
                return Some(fid);
            }
        }
    }
    None
}

fn extract_item_fee_head_id(item: &Value) -> Option<String> {
    extract_string_or_int(
        item.get("feeHeadId")
            .or_else(|| item.get("fee_head_id"))
            .or_else(|| item.pointer("/feeHead/id")),
    )
}

fn bill_item_matches_rule(
    item: &Value,
    target_rule_id: &str,
    target_fee_head_id: Option<&str>,
) -> bool {
    let item_rule_id =
        extract_string_or_int(item.get("ruleId").or_else(|| item.get("billingRuleId")));
    if item_rule_id.as_deref() == Some(target_rule_id.trim()) {
        return true;
    }
    if let Some(fid) = target_fee_head_id.map(str::trim).filter(|s| !s.is_empty()) {
        if extract_item_fee_head_id(item).as_deref() == Some(fid) {
            return true;
        }
    }
    false
}

// =========================================================================
// Domain 2: Billing Arrears (monthlyPaid & paidExpired)
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonthlyPaidArrearsResult {
    pub enabled: bool,
    pub fiscal_year: Option<String>,
    pub billing_rule_id: Option<String>,
    pub paid_months: usize,
    pub remaining_months: usize,
    pub is_paid_in_fiscal_year: bool,
    pub is_fully_paid_12_months: bool,
    pub has_arrears: bool,
    pub matching_bill_ids: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaidExpiredArrearsResult {
    pub enabled: bool,
    pub billing_rule_id: Option<String>,
    pub has_paid_history: bool,
    pub latest_period_end: Option<String>,
    pub is_expired: bool,
    pub matching_bill_ids: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrearsEvaluationResult {
    pub has_arrears: bool,
    pub monthly_paid: MonthlyPaidArrearsResult,
    pub paid_expired: PaidExpiredArrearsResult,
}

pub fn evaluate_vehicle_arrears(
    arrears: &ArrearsSettings,
    vehicle_id: Option<&str>,
    vehicle_number: Option<&str>,
    bills: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
    current_date_ad: NaiveDate,
) -> ArrearsEvaluationResult {
    if !arrears.monthly_paid.enabled && !arrears.paid_expired.enabled {
        return ArrearsEvaluationResult {
            has_arrears: false,
            monthly_paid: MonthlyPaidArrearsResult {
                enabled: false,
                fiscal_year: arrears.monthly_paid.fiscal_year.clone(),
                billing_rule_id: arrears.monthly_paid.billing_rule_id.clone(),
                paid_months: 0,
                remaining_months: 0,
                is_paid_in_fiscal_year: false,
                is_fully_paid_12_months: true,
                has_arrears: false,
                matching_bill_ids: Vec::new(),
            },
            paid_expired: PaidExpiredArrearsResult {
                enabled: false,
                billing_rule_id: arrears.paid_expired.billing_rule_id.clone(),
                has_paid_history: false,
                latest_period_end: None,
                is_expired: false,
                matching_bill_ids: Vec::new(),
            },
        };
    }

    let target_norm = vehicle_number.and_then(normalize_vehicle_number_cow);
    let target_norm_ref = target_norm.as_deref();
    let vehicle_bills: Vec<&DatabaseResource> = bills
        .iter()
        .copied()
        .filter(|bill| {
            bill.inner_content
                .as_ref()
                .is_some_and(|inner| {
                    !is_bill_ignored(inner)
                        && bill_matches_vehicle(inner, vehicle_id, target_norm_ref)
                })
        })
        .collect();

    // 1. monthlyPaid
    let monthly_paid = if arrears.monthly_paid.enabled {
        let rule_id = arrears.monthly_paid.billing_rule_id.as_deref();
        let fee_head_id = arrears
            .monthly_paid
            .fee_head_id
            .clone()
            .or_else(|| rule_id.and_then(|rid| resolve_fee_head_id_for_billing_rule(rid, billing_rules)));
        let mut paid_months = 0usize;
        let mut matching_bill_ids = Vec::new();

        for bill in &vehicle_bills {
            let Some(inner) = bill.inner_content.as_ref() else {
                continue;
            };

            if let Some(ref target_fy) = arrears.monthly_paid.fiscal_year {
                let Some(bill_fy) = extract_bill_canonical_fiscal_year(inner) else {
                    continue;
                };
                if !fiscal_years_canonically_match(&bill_fy, target_fy) {
                    continue;
                }
            }

            let rule_matches = match (rule_id, fee_head_id.as_deref()) {
                (Some(rid), _) => inner
                    .get("items")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items
                            .iter()
                            .any(|item| bill_item_matches_rule(item, rid, fee_head_id.as_deref()))
                    }),
                (None, Some(fid)) => inner
                    .get("items")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items.iter().any(|item| {
                            if extract_item_fee_head_id(item).as_deref() == Some(fid.trim()) {
                                return true;
                            }
                            extract_string_or_int(
                                item.get("ruleId").or_else(|| item.get("billingRuleId")),
                            )
                            .and_then(|rid| resolve_fee_head_id_for_billing_rule(&rid, billing_rules))
                            .as_deref()
                                == Some(fid.trim())
                        })
                    }),
                (None, None) => true,
            };

            if !rule_matches {
                continue;
            }

            let months = inner
                .get("billingMonths")
                .and_then(Value::as_u64)
                .filter(|&m| m > 0)
                .unwrap_or(1) as usize;
            paid_months += months;
            if let Some(bid) = bill.id {
                matching_bill_ids.push(bid);
            }
        }

        let remaining_months = 12usize.saturating_sub(paid_months);
        let is_paid_in_fiscal_year = !matching_bill_ids.is_empty();
        let is_fully_paid_12_months = paid_months >= 12;

        MonthlyPaidArrearsResult {
            enabled: true,
            fiscal_year: arrears.monthly_paid.fiscal_year.clone(),
            billing_rule_id: arrears.monthly_paid.billing_rule_id.clone(),
            paid_months,
            remaining_months,
            is_paid_in_fiscal_year,
            is_fully_paid_12_months,
            has_arrears: !is_fully_paid_12_months,
            matching_bill_ids,
        }
    } else {
        MonthlyPaidArrearsResult {
            enabled: false,
            fiscal_year: arrears.monthly_paid.fiscal_year.clone(),
            billing_rule_id: arrears.monthly_paid.billing_rule_id.clone(),
            paid_months: 0,
            remaining_months: 0,
            is_paid_in_fiscal_year: false,
            is_fully_paid_12_months: true,
            has_arrears: false,
            matching_bill_ids: Vec::new(),
        }
    };

    // 2. paidExpired
    let paid_expired = if arrears.paid_expired.enabled {
        let rule_id = arrears.paid_expired.billing_rule_id.as_deref();
        let fee_head_id = arrears
            .paid_expired
            .fee_head_id
            .clone()
            .or_else(|| rule_id.and_then(|rid| resolve_fee_head_id_for_billing_rule(rid, billing_rules)));
        let mut latest_date: Option<NaiveDate> = None;
        let mut matching_bill_ids = Vec::new();

        for bill in &vehicle_bills {
            let Some(inner) = bill.inner_content.as_ref() else {
                continue;
            };

            let rule_matches = match (rule_id, fee_head_id.as_deref()) {
                (Some(rid), _) => inner
                    .get("items")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items
                            .iter()
                            .any(|item| bill_item_matches_rule(item, rid, fee_head_id.as_deref()))
                    }),
                (None, Some(fid)) => inner
                    .get("items")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items.iter().any(|item| {
                            if extract_item_fee_head_id(item).as_deref() == Some(fid.trim()) {
                                return true;
                            }
                            extract_string_or_int(
                                item.get("ruleId").or_else(|| item.get("billingRuleId")),
                            )
                            .and_then(|rid| resolve_fee_head_id_for_billing_rule(&rid, billing_rules))
                            .as_deref()
                                == Some(fid.trim())
                        })
                    }),
                (None, None) => true,
            };

            if !rule_matches {
                continue;
            }

            if let Some(bid) = bill.id {
                matching_bill_ids.push(bid);
            }

            for key in ["periodEnd", "expiryDate", "billingDate", "paidAt"] {
                if let Some(raw) = inner.get(key).and_then(Value::as_str) {
                    if let Some(parsed) = parse_naive_date_converting_bs_to_ad(raw) {
                        if latest_date.is_none_or(|prev| parsed > prev) {
                            latest_date = Some(parsed);
                        }
                        break;
                    }
                }
            }
        }

        let latest_raw = latest_date.map(|d| {
            let mut s = String::with_capacity(10);
            format_ymd_into(d.year(), d.month(), d.day(), &mut s);
            s
        });
        let has_paid_history = !matching_bill_ids.is_empty();
        let is_expired = has_paid_history && latest_date.is_some_and(|d| d < current_date_ad);

        PaidExpiredArrearsResult {
            enabled: true,
            billing_rule_id: arrears.paid_expired.billing_rule_id.clone(),
            has_paid_history,
            latest_period_end: latest_raw,
            is_expired,
            matching_bill_ids,
        }
    } else {
        PaidExpiredArrearsResult {
            enabled: false,
            billing_rule_id: arrears.paid_expired.billing_rule_id.clone(),
            has_paid_history: false,
            latest_period_end: None,
            is_expired: false,
            matching_bill_ids: Vec::new(),
        }
    };

    ArrearsEvaluationResult {
        has_arrears: monthly_paid.has_arrears || paid_expired.is_expired,
        monthly_paid,
        paid_expired,
    }
}

// =========================================================================
// Domain 3: Linked Fee Rules
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingLinkedFee {
    pub rule_id: String,
    pub source_fee_head_id: String,
    pub linked_fee_head_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub linked_fee_head_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fiscal_year: Option<String>,
    pub once_per_fiscal_year: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkedFeeEvaluationResult {
    pub enabled: bool,
    pub valid: bool,
    pub missing_linked_fee_heads: Vec<MissingLinkedFee>,
    pub satisfied_linked_fee_heads: Vec<String>,
    pub skipped_already_paid_fee_heads: Vec<String>,
    pub duplicate_once_per_fy_fee_heads: Vec<String>,
}

pub fn extract_requested_fee_head_ids_from_items(
    items: &[Value],
    billing_rules: &[&DatabaseResource],
) -> Vec<String> {
    let mut ids = Vec::with_capacity(items.len());
    for item in items {
        if let Some(fid) = extract_item_fee_head_id(item) {
            ids.push(fid);
        } else if let Some(rid) =
            extract_string_or_int(item.get("ruleId").or_else(|| item.get("billingRuleId")))
        {
            if let Some(fid) = resolve_fee_head_id_for_billing_rule(&rid, billing_rules) {
                ids.push(fid);
            }
        }
    }
    ids
}

fn bill_paid_fee_head_in_fiscal_year(
    bills: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
    target_fee_head_id: &str,
    target_fy: Option<&str>,
) -> bool {
    for bill in bills {
        let Some(inner) = bill.inner_content.as_ref() else {
            continue;
        };
        if is_bill_ignored(inner) {
            continue;
        }
        if let Some(req_fy) = target_fy {
            let Some(bill_fy) = extract_bill_canonical_fiscal_year(inner) else {
                continue;
            };
            if !fiscal_years_canonically_match(&bill_fy, req_fy) {
                continue;
            }
        }
        let Some(items) = inner.get("items").and_then(Value::as_array) else {
            continue;
        };
        for item in items {
            if let Some(fid) = extract_item_fee_head_id(item) {
                if fid == target_fee_head_id.trim() {
                    return true;
                }
            } else if let Some(rid) =
                extract_string_or_int(item.get("ruleId").or_else(|| item.get("billingRuleId")))
            {
                if resolve_fee_head_id_for_billing_rule(&rid, billing_rules).as_deref()
                    == Some(target_fee_head_id.trim())
                {
                    return true;
                }
            }
        }
    }
    false
}

fn resolve_fee_head_name_by_id(
    fee_head_id: &str,
    billing_rules: &[&DatabaseResource],
) -> Option<String> {
    let target = fee_head_id.trim();
    let target_i32 = target.parse::<i32>().ok();
    for rule in billing_rules {
        let Some(inner) = rule.inner_content.as_ref() else {
            continue;
        };
        if inner
            .get("resourceType")
            .and_then(Value::as_str)
            .is_some_and(|t| t.eq_ignore_ascii_case("FEE_HEAD"))
            && target_i32.is_some()
            && rule.id == target_i32
        {
            if let Some(name) = inner.get("name").and_then(Value::as_str) {
                return Some(name.to_string());
            }
        }
        if extract_string_or_int(inner.pointer("/feeHead/id")).as_deref() == Some(target) {
            if let Some(name) = inner.pointer("/feeHead/name").and_then(Value::as_str) {
                return Some(name.to_string());
            }
        }
    }
    None
}

pub fn evaluate_linked_fee_rules(
    cfg: &LinkedFeeRulesSettings,
    fiscal_year: Option<&str>,
    requested_fee_head_ids: &[String],
    vehicle_active_bills: &[&DatabaseResource],
    billing_rules: &[&DatabaseResource],
) -> LinkedFeeEvaluationResult {
    if !cfg.enabled {
        return LinkedFeeEvaluationResult {
            enabled: false,
            valid: true,
            missing_linked_fee_heads: Vec::new(),
            satisfied_linked_fee_heads: Vec::new(),
            skipped_already_paid_fee_heads: Vec::new(),
            duplicate_once_per_fy_fee_heads: Vec::new(),
        };
    }

    let mut req_set: FxHashSet<String> = FxHashSet::default();
    for raw in requested_fee_head_ids {
        let t = raw.trim();
        if t.is_empty() {
            continue;
        }
        req_set.insert(t.to_string());
        if let Some(resolved_fid) = resolve_fee_head_id_for_billing_rule(t, billing_rules) {
            req_set.insert(resolved_fid);
        }
    }
    let req_set: FxHashSet<&str> = req_set.iter().map(String::as_str).collect();
    let mut missing_linked_fee_heads = Vec::new();
    let mut satisfied_linked_fee_heads = Vec::new();
    let mut skipped_already_paid_fee_heads = Vec::new();
    let mut duplicate_once_per_fy_fee_heads = Vec::new();

    for rule in &cfg.rules {
        if !rule.active {
            continue;
        }
        if let Some(rule_fy) = rule.fiscal_year.as_deref() {
            match fiscal_year {
                Some(req_fy) if fiscal_years_canonically_match(rule_fy, req_fy) => {}
                Some(_) => continue,
                None => {}
            }
        }

        let target_fy_for_history = fiscal_year.or(rule.fiscal_year.as_deref());
        let linked_id = rule.linked_fee_head_id.trim();
        let source_id = rule.source_fee_head_id.trim();

        let already_paid = bill_paid_fee_head_in_fiscal_year(
            vehicle_active_bills,
            billing_rules,
            linked_id,
            target_fy_for_history,
        );

        if rule.once_per_fiscal_year && already_paid && req_set.contains(linked_id) {
            if !duplicate_once_per_fy_fee_heads
                .iter()
                .any(|x| x == linked_id)
            {
                duplicate_once_per_fy_fee_heads.push(linked_id.to_string());
            }
            continue;
        }

        if req_set.contains(source_id) {
            if rule.once_per_fiscal_year && already_paid {
                if !skipped_already_paid_fee_heads
                    .iter()
                    .any(|x| x == linked_id)
                {
                    skipped_already_paid_fee_heads.push(linked_id.to_string());
                }
            } else if req_set.contains(linked_id) {
                if !satisfied_linked_fee_heads.iter().any(|x| x == linked_id) {
                    satisfied_linked_fee_heads.push(linked_id.to_string());
                }
            } else {
                missing_linked_fee_heads.push(MissingLinkedFee {
                    rule_id: rule.id.clone(),
                    source_fee_head_id: source_id.to_string(),
                    linked_fee_head_id: linked_id.to_string(),
                    linked_fee_head_name: resolve_fee_head_name_by_id(linked_id, billing_rules),
                    fiscal_year: rule.fiscal_year.clone(),
                    once_per_fiscal_year: rule.once_per_fiscal_year,
                });
            }
        }
    }

    let valid = missing_linked_fee_heads.is_empty() && duplicate_once_per_fy_fee_heads.is_empty();

    LinkedFeeEvaluationResult {
        enabled: true,
        valid,
        missing_linked_fee_heads,
        satisfied_linked_fee_heads,
        skipped_already_paid_fee_heads,
        duplicate_once_per_fy_fee_heads,
    }
}

// =========================================================================
// Domain 4: Receipts Cancellation Window
// =========================================================================

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReceiptCancellationCheck {
    pub enabled: bool,
    pub allowed: bool,
    pub window_hours: u64,
    pub elapsed_hours: Option<f64>,
    pub remaining_seconds: Option<i64>,
    pub receipt_timestamp: Option<String>,
    pub reason: String,
}

fn parse_utc_timestamp(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some(ndt.and_utc());
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        if let Some(ndt) = date.and_hms_opt(0, 0, 0) {
            return Some(ndt.and_utc());
        }
    }
    None
}

fn extract_bill_receipt_timestamp(bill: &DatabaseResource) -> Option<DateTime<Utc>> {
    if let Some(inner) = bill.inner_content.as_ref() {
        for key in ["paidAt", "createdAt", "paymentVerifiedAt"] {
            if let Some(dt) = inner.get(key).and_then(Value::as_str).and_then(parse_utc_timestamp) {
                return Some(dt);
            }
        }
    }
    if let Some(ext) = bill.external_content.as_ref() {
        if let Some(dt) = ext
            .get("createdTime")
            .and_then(Value::as_str)
            .and_then(parse_utc_timestamp)
        {
            return Some(dt);
        }
    }
    if let Some(inner) = bill.inner_content.as_ref() {
        if let Some(dt) = inner
            .get("billingDate")
            .and_then(Value::as_str)
            .and_then(parse_utc_timestamp)
        {
            return Some(dt);
        }
    }
    None
}

#[cold]
#[inline(never)]
fn expired_cancellation_reason(hours: u64, elapsed_secs: i64) -> String {
    format!(
        "Receipt cancellation window of {} hours has expired ({:.2}h elapsed)",
        hours,
        elapsed_secs as f64 / 3600.0
    )
}

#[cold]
#[inline(never)]
fn missing_timestamp_cancellation_check(window_hours: u64) -> ReceiptCancellationCheck {
    ReceiptCancellationCheck {
        enabled: true,
        allowed: false,
        window_hours,
        elapsed_hours: None,
        remaining_seconds: Some(0),
        receipt_timestamp: None,
        reason: "Receipt timestamp missing; cannot verify cancellation window".to_string(),
    }
}

pub fn check_receipt_cancellation(
    cfg: &ReceiptCancellationSettings,
    bill: &DatabaseResource,
    now: DateTime<Utc>,
) -> ReceiptCancellationCheck {
    let receipt_ts = extract_bill_receipt_timestamp(bill);
    let receipt_ts_str = receipt_ts.map(|dt| dt.to_rfc3339());

    if !cfg.enabled {
        return ReceiptCancellationCheck {
            enabled: false,
            allowed: true,
            window_hours: cfg.hours,
            elapsed_hours: receipt_ts.map(|ts| {
                (now.signed_duration_since(ts).num_seconds() as f64) / 3600.0
            }),
            remaining_seconds: None,
            receipt_timestamp: receipt_ts_str,
            reason: "Receipt cancellation window restriction is disabled".to_string(),
        };
    }

    let Some(ts) = receipt_ts else {
        return missing_timestamp_cancellation_check(cfg.hours);
    };

    let elapsed = now.signed_duration_since(ts);
    let max_duration = Duration::hours(cfg.hours as i64);
    let elapsed_secs = elapsed.num_seconds();
    let elapsed_hours = ((elapsed_secs as f64 / 3600.0) * 100.0).round() / 100.0;

    if elapsed <= max_duration {
        let remaining_secs = (max_duration.num_seconds() - elapsed_secs).max(0);
        ReceiptCancellationCheck {
            enabled: true,
            allowed: true,
            window_hours: cfg.hours,
            elapsed_hours: Some(elapsed_hours),
            remaining_seconds: Some(remaining_secs),
            receipt_timestamp: receipt_ts_str,
            reason: format!("Within {}-hour cancellation window", cfg.hours),
        }
    } else {
        ReceiptCancellationCheck {
            enabled: true,
            allowed: false,
            window_hours: cfg.hours,
            elapsed_hours: Some(elapsed_hours),
            remaining_seconds: Some(0),
            receipt_timestamp: receipt_ts_str,
            reason: expired_cancellation_reason(cfg.hours, elapsed_secs),
        }
    }
}

// =========================================================================
// Domain 5: Insurance Eligibility
// =========================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InsuranceEligibilityResult {
    pub enabled: bool,
    pub eligible: bool,
    pub min_paid_rules: usize,
    pub required_rule_ids: Vec<String>,
    pub paid_rule_ids: Vec<String>,
    pub matched_rule_ids: Vec<String>,
    pub missing_rule_ids: Vec<String>,
    pub reason: String,
}

pub fn evaluate_insurance_eligibility(
    cfg: &InsuranceEligibilitySettings,
    vehicle_id: Option<&str>,
    vehicle_number: Option<&str>,
    fiscal_year: Option<&str>,
    bills: &[&DatabaseResource],
) -> InsuranceEligibilityResult {
    if !cfg.enabled {
        return InsuranceEligibilityResult {
            enabled: false,
            eligible: false,
            min_paid_rules: cfg.min_paid_rules,
            required_rule_ids: cfg.rule_ids.clone(),
            paid_rule_ids: Vec::new(),
            matched_rule_ids: Vec::new(),
            missing_rule_ids: cfg.rule_ids.clone(),
            reason: "Insurance eligibility check is disabled".to_string(),
        };
    }

    let target_norm = vehicle_number.and_then(normalize_vehicle_number_cow);
    let target_norm_ref = target_norm.as_deref();
    let mut paid_set: FxHashSet<String> = FxHashSet::default();

    for bill in bills {
        let Some(inner) = bill.inner_content.as_ref() else {
            continue;
        };
        if is_bill_ignored(inner) {
            continue;
        }
        if !bill_matches_vehicle(inner, vehicle_id, target_norm_ref) {
            continue;
        }
        if let Some(target_fy) = fiscal_year {
            let Some(bill_fy) = extract_bill_canonical_fiscal_year(inner) else {
                continue;
            };
            if !fiscal_years_canonically_match(&bill_fy, target_fy) {
                continue;
            }
        }

        if let Some(items) = inner.get("items").and_then(Value::as_array) {
            for item in items {
                if let Some(rid) =
                    extract_string_or_int(item.get("ruleId").or_else(|| item.get("billingRuleId")))
                {
                    paid_set.insert(rid);
                }
            }
        }
        if let Some(rid) = extract_string_or_int(inner.get("billingRuleId")) {
            paid_set.insert(rid);
        }
    }

    let mut paid_rule_ids: Vec<String> = paid_set.into_iter().collect();
    paid_rule_ids.sort();

    let (matched_rule_ids, missing_rule_ids) = if cfg.rule_ids.is_empty() {
        (paid_rule_ids.clone(), Vec::new())
    } else {
        let mut matched = Vec::new();
        let mut missing = Vec::new();
        for req_id in &cfg.rule_ids {
            let trimmed = req_id.trim();
            if paid_rule_ids.iter().any(|p| p == trimmed) {
                matched.push(trimmed.to_string());
            } else {
                missing.push(trimmed.to_string());
            }
        }
        (matched, missing)
    };

    let eligible = matched_rule_ids.len() >= cfg.min_paid_rules;
    let reason = if eligible {
        format!(
            "Vehicle meets insurance eligibility ({} >= {} required paid rules)",
            matched_rule_ids.len(),
            cfg.min_paid_rules
        )
    } else {
        format!(
            "Vehicle has {} matching paid rule(s); requires at least {}",
            matched_rule_ids.len(),
            cfg.min_paid_rules
        )
    };

    InsuranceEligibilityResult {
        enabled: true,
        eligible,
        min_paid_rules: cfg.min_paid_rules,
        required_rule_ids: cfg.rule_ids.clone(),
        paid_rule_ids,
        matched_rule_ids,
        missing_rule_ids,
        reason,
    }
}

// =========================================================================
// Domain 6: Fiscal Year Selector & Billing Access
// =========================================================================

#[inline]
pub fn current_bs_fiscal_year_start_year() -> i32 {
    let today = chrono::Local::now().date_naive();
    if let Some((bs_year, bs_month, _)) = ad_to_bs_ymd(today) {
        let computed = if bs_month >= 4 { bs_year } else { bs_year - 1 };
        computed.max(DEFAULT_FISCAL_YEAR_START)
    } else {
        DEFAULT_FISCAL_YEAR_START
    }
}

/// Deterministically extracts the configured active fiscal year `(start_year, "YYYY/YYYY")`
/// from `SettingResource` rows sorted by `(is_structured_setting_object, id)` descending.
/// Returns `None` when no `SettingResource` explicitly configures an active fiscal year.
pub fn extract_active_fiscal_year_from_resources<'a, I>(resources: I) -> Option<(i32, String)>
where
    I: IntoIterator<Item = &'a DatabaseResource>,
{
    let try_parse = |s: &str| -> Option<(i32, String)> {
        let y = parse_fiscal_year_start(s.trim())?;
        Some((y, format_bs_fiscal_year_full(y)))
    };

    let mut sorted: Vec<(bool, i32, &Value)> = resources
        .into_iter()
        .filter_map(|r| {
            let inner = r.inner_content.as_ref()?;
            Some((is_structured_setting_object(inner), r.id.unwrap_or(0), inner))
        })
        .collect();
    sorted.sort_by(|a, b| (b.0, b.1).cmp(&(a.0, a.1)));

    for (_, _, inner) in sorted {
        let is_legacy_fy_mgmt = inner
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|k| k.trim().eq_ignore_ascii_case("fiscal-year-management"));

        if let Some(fy_obj) = inner.get("fiscalYear").and_then(Value::as_object) {
            if let Some(active_fys) = fy_obj.get("activeFiscalYears").and_then(Value::as_array) {
                let mut best: Option<(i32, String)> = None;
                for item in active_fys {
                    let parsed = if let Some(s) = item.as_str() {
                        try_parse(s)
                    } else if let Some(obj) = item.as_object() {
                        ["fiscalYear", "code", "label", "name"]
                            .iter()
                            .find_map(|k| obj.get(*k).and_then(Value::as_str).and_then(try_parse))
                    } else {
                        None
                    };
                    if let Some((y, full)) = parsed {
                        if best.as_ref().is_none_or(|(by, _)| y > *by) {
                            best = Some((y, full));
                        }
                    }
                }
                if best.is_some() {
                    return best;
                }
            }
            for key in [
                "selectedFiscalYear",
                "currentFiscalYear",
                "activeFiscalYear",
                "active",
            ] {
                if let Some(s) = fy_obj.get(key).and_then(Value::as_str) {
                    if let Some(parsed) = try_parse(s) {
                        return Some(parsed);
                    }
                }
            }
            if let Some(years) = fy_obj.get("years").and_then(Value::as_array) {
                let mut best_current: Option<(i32, String)> = None;
                let mut best_active: Option<(i32, String)> = None;
                for entry in years {
                    let is_current = entry.get("isCurrent").and_then(Value::as_bool) == Some(true);
                    let is_active = entry.get("isActive").and_then(Value::as_bool) == Some(true)
                        || entry
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|st| st.trim().eq_ignore_ascii_case("ACTIVE"));
                    if !is_current && !is_active {
                        continue;
                    }
                    let parsed = ["fiscalYear", "code", "label", "name"]
                        .iter()
                        .find_map(|k| entry.get(*k).and_then(Value::as_str).and_then(try_parse));
                    if let Some((y, full)) = parsed {
                        if is_current && best_current.as_ref().is_none_or(|(by, _)| y > *by) {
                            best_current = Some((y, full.clone()));
                        }
                        if is_active && best_active.as_ref().is_none_or(|(by, _)| y > *by) {
                            best_active = Some((y, full));
                        }
                    }
                }
                if best_current.is_some() {
                    return best_current;
                }
                if best_active.is_some() {
                    return best_active;
                }
            }
            if let Some(ba) = fy_obj.get("billingAccess").and_then(Value::as_object) {
                let prev_y = ba
                    .get("previousYear")
                    .and_then(|v| v.get("fiscalYear"))
                    .and_then(Value::as_str)
                    .and_then(|s| parse_fiscal_year_start(s.trim()));
                let next_y = ba
                    .get("nextYear")
                    .and_then(|v| v.get("fiscalYear"))
                    .and_then(Value::as_str)
                    .and_then(|s| parse_fiscal_year_start(s.trim()));
                let inferred = match (prev_y, next_y) {
                    (Some(py), Some(_ny)) => Some(py + 1),
                    (Some(py), None) => Some(py + 1),
                    (None, Some(ny)) => Some(ny - 1),
                    (None, None) => None,
                };
                if let Some(y) = inferred {
                    return Some((y, format_bs_fiscal_year_full(y)));
                }
            }
        }

        if let Some(years) = inner.get("fiscalYears").and_then(Value::as_array) {
            let mut best_current: Option<(i32, String)> = None;
            let mut best_active: Option<(i32, String)> = None;
            for entry in years {
                let is_current = entry.get("isCurrent").and_then(Value::as_bool) == Some(true);
                let is_active = entry.get("isActive").and_then(Value::as_bool) == Some(true)
                    || entry
                        .get("status")
                        .and_then(Value::as_str)
                        .is_some_and(|st| st.trim().eq_ignore_ascii_case("ACTIVE"));
                if !is_current && !is_active {
                    continue;
                }
                let parsed = ["name", "code", "fiscalYear", "label"]
                    .iter()
                    .find_map(|k| entry.get(*k).and_then(Value::as_str).and_then(try_parse));
                if let Some((y, full)) = parsed {
                    if is_current && best_current.as_ref().is_none_or(|(by, _)| y > *by) {
                        best_current = Some((y, full.clone()));
                    }
                    if is_active
                        && (!is_legacy_fy_mgmt || y >= DEFAULT_FISCAL_YEAR_START)
                        && best_active.as_ref().is_none_or(|(by, _)| y > *by)
                    {
                        best_active = Some((y, full));
                    }
                }
            }
            if best_current.is_some() {
                return best_current;
            }
            if best_active.is_some() {
                return best_active;
            }
        }

        for key in ["selectedFiscalYear", "currentFiscalYear", "activeFiscalYear"] {
            if let Some(s) = inner.get(key).and_then(Value::as_str) {
                if let Some(parsed) = try_parse(s) {
                    return Some(parsed);
                }
            }
        }
    }

    None
}

#[inline]
pub fn format_bs_fiscal_year_short(start_year: i32) -> String {
    format!("{}/{:02}", start_year, (start_year + 1) % 100)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiscalYearSelectorResult {
    pub current_fiscal_year: String,
    pub selectable_years: Vec<String>,
    pub archived_years: Vec<String>,
    pub all_window_years: Vec<String>,
}

pub fn generate_fiscal_year_selector(
    selector: &FiscalYearSelectorSettings,
    current_bs_start_year: i32,
) -> FiscalYearSelectorResult {
    let start = current_bs_start_year - (selector.years_back as i32);
    let end = current_bs_start_year + (selector.years_forward as i32);

    let archived_start_years: FxHashSet<i32> = selector
        .archived_years
        .iter()
        .filter_map(|y| parse_fiscal_year_start(y))
        .collect();

    let mut all_window_years = Vec::new();
    let mut selectable_years = Vec::new();

    for y in start..=end {
        let label = format_bs_fiscal_year_short(y);
        let is_archived = archived_start_years.contains(&y)
            || selector
                .archived_years
                .iter()
                .any(|a| fiscal_years_canonically_match(a, &label));
        all_window_years.push(label.clone());
        if !is_archived {
            selectable_years.push(label);
        }
    }

    FiscalYearSelectorResult {
        current_fiscal_year: format_bs_fiscal_year_short(current_bs_start_year),
        selectable_years,
        archived_years: selector.archived_years.clone(),
        all_window_years,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiscalYearBillingAccessResult {
    pub fiscal_year: String,
    pub allowed: bool,
    pub status: String,
    pub code: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<String>,
}

pub fn check_fiscal_year_billing_access(
    fy_settings: &FiscalYearSettings,
    target_fiscal_year: &str,
    current_bs_start_year: i32,
) -> FiscalYearBillingAccessResult {
    let target = target_fiscal_year.trim();
    let target_start = parse_fiscal_year_start(target);

    if fy_settings
        .selector
        .archived_years
        .iter()
        .any(|a| fiscal_years_canonically_match(a, target))
    {
        return FiscalYearBillingAccessResult {
            fiscal_year: target.to_string(),
            allowed: false,
            status: "ARCHIVED".to_string(),
            code: "FISCAL_YEAR_ARCHIVED".to_string(),
            reason: format!("Fiscal year '{}' is archived and cannot be billed", target),
            updated_at: None,
            updated_by: None,
        };
    }

    if let Some(ref prev) = fy_settings.billing_access.previous_year {
        if fiscal_years_canonically_match(&prev.fiscal_year, target) {
            let is_open = prev.status.trim().eq_ignore_ascii_case("OPEN");
            return FiscalYearBillingAccessResult {
                fiscal_year: target.to_string(),
                allowed: is_open,
                status: prev.status.trim().to_uppercase(),
                code: if is_open {
                    "ALLOWED".to_string()
                } else {
                    "FISCAL_YEAR_BILLING_CLOSED".to_string()
                },
                reason: if is_open {
                    format!("Previous fiscal year '{}' billing access is OPEN", target)
                } else {
                    format!(
                        "Billing for previous fiscal year '{}' is {}",
                        target, prev.status
                    )
                },
                updated_at: prev.updated_at.clone(),
                updated_by: prev.updated_by.clone(),
            };
        }
    }

    if let Some(ref next) = fy_settings.billing_access.next_year {
        if fiscal_years_canonically_match(&next.fiscal_year, target) {
            let is_open = next.status.trim().eq_ignore_ascii_case("OPEN");
            return FiscalYearBillingAccessResult {
                fiscal_year: target.to_string(),
                allowed: is_open,
                status: next.status.trim().to_uppercase(),
                code: if is_open {
                    "ALLOWED".to_string()
                } else {
                    "FISCAL_YEAR_BILLING_CLOSED".to_string()
                },
                reason: if is_open {
                    format!("Next fiscal year '{}' billing access is OPEN", target)
                } else {
                    format!(
                        "Billing for next fiscal year '{}' is {}",
                        target, next.status
                    )
                },
                updated_at: next.updated_at.clone(),
                updated_by: next.updated_by.clone(),
            };
        }
    }

    if let Some(start) = target_start {
        if start == current_bs_start_year {
            return FiscalYearBillingAccessResult {
                fiscal_year: target.to_string(),
                allowed: true,
                status: "OPEN".to_string(),
                code: "ALLOWED".to_string(),
                reason: format!("Current fiscal year '{}' is open for billing", target),
                updated_at: None,
                updated_by: None,
            };
        } else if start > current_bs_start_year {
            return FiscalYearBillingAccessResult {
                fiscal_year: target.to_string(),
                allowed: false,
                status: "CLOSED".to_string(),
                code: "FISCAL_YEAR_BILLING_CLOSED".to_string(),
                reason: format!(
                    "Billing for future fiscal year '{}' has not been opened",
                    target
                ),
                updated_at: None,
                updated_by: None,
            };
        } else {
            return FiscalYearBillingAccessResult {
                fiscal_year: target.to_string(),
                allowed: false,
                status: "CLOSED".to_string(),
                code: "FISCAL_YEAR_BILLING_CLOSED".to_string(),
                reason: format!(
                    "Billing for past fiscal year '{}' is not open",
                    target
                ),
                updated_at: None,
                updated_by: None,
            };
        }
    }

    FiscalYearBillingAccessResult {
        fiscal_year: target.to_string(),
        allowed: true,
        status: "OPEN".to_string(),
        code: "ALLOWED".to_string(),
        reason: "Unrecognized fiscal year identifier allowed by default".to_string(),
        updated_at: None,
        updated_by: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_mahasang_default_vehicle_types_from_group_or_fallback() {
        let json = serde_json::json!({
            "reports": {
                "mahasang": {
                    "defaultGroupId": "grp-heavy",
                    "defaultVehicleTypes": ["Fallback Truck"],
                    "vehicleTypeGroups": [
                        { "id": "grp-light", "name": "Light", "vehicleTypes": ["Mini"] },
                        { "id": "grp-heavy", "name": "Heavy", "vehicleTypes": ["10 pangree", "12 pangree"] }
                    ]
                }
            }
        });
        let settings = AppSettings::from_inner_value(&json);
        assert_eq!(
            settings.reports.mahasang.resolve_default_vehicle_types(),
            vec!["10 pangree".to_string(), "12 pangree".to_string()]
        );

        let mut no_group = settings.reports.mahasang.clone();
        no_group.default_group_id = "missing".to_string();
        assert_eq!(
            no_group.resolve_default_vehicle_types(),
            vec!["Fallback Truck".to_string()]
        );
    }

    #[test]
    fn test_tenant_settings_map_and_vat_arrears_evaluation() {
        let s1 = DatabaseResource {
            id: Some(1),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Loadboard sthaniya",
                "billing": {
                    "vat": { "enabled": true, "rate": 13.0, "billingEntityIds": ["1"] },
                    "arrears": { "monthlyPaid": { "enabled": true, "fiscalYear": "2083/84", "feeHeadId": "148" } }
                },
                "fiscalYear": { "active": "2083/84" }
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let (by_tenant, default_s) = build_tenant_settings_map([&s1]);
        assert!(by_tenant.contains_key("loadboard-sthaniya"));
        assert_eq!(default_s.billing.arrears.monthly_paid.fee_head_id.as_deref(), Some("148"));

        let items = vec![serde_json::json!({ "amount": 1000.0, "billingEntityId": "1" })];
        let vat = calculate_vat(&default_s.billing.vat, &items, 0.0);
        assert_eq!(vat.vat_amount, 130.0);
        assert_eq!(vat.total, 1130.0);
    }

    #[test]
    fn perf_narayani_settings_hot_paths() {
        let s1 = DatabaseResource {
            id: Some(1),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "sanghBranch": "Loadboard sthaniya",
                "billing": { "vat": { "enabled": true, "rate": 13.0, "billingEntityIds": ["1"] } },
                "fiscalYear": { "active": "2083/84" }
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        };
        let (_, cfg) = build_tenant_settings_map([&s1]);
        let items = vec![serde_json::json!({ "amount": 1000.0, "billingEntityId": "1" })];
        let iters = 10_000usize;
        let t0 = std::time::Instant::now();
        let mut acc = 0.0f64;
        for _ in 0..iters {
            let v = calculate_vat(&cfg.billing.vat, &items, 0.0);
            acc += v.total;
        }
        let elapsed = t0.elapsed();
        assert!(acc > 0.0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-settings] vat_and_settings iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }

    #[test]
    fn test_extract_active_fy_prefers_billing_access_over_legacy_2082_and_picks_max_active_fy() {
        let structured_with_billing_access = DatabaseResource {
            id: Some(1),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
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
        };
        let legacy_fy_mgmt = DatabaseResource {
            id: Some(2),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "key": "fiscal-year-management",
                "fiscalYears": [
                    { "id": "fy-82", "code": "2082/83", "name": "2082/83", "status": "ACTIVE" }
                ]
            })),
            external_content: None,
            sangh_branch: None,
        };
        assert_eq!(
            extract_active_fiscal_year_from_resources([&structured_with_billing_access, &legacy_fy_mgmt]),
            Some((2083, "2083/2084".to_string()))
        );
        // Even if only legacy 2082/83 fiscal-year-management row exists without isCurrent, do not regress below 2083
        assert_eq!(
            extract_active_fiscal_year_from_resources([&legacy_fy_mgmt]),
            None
        );

        let multi_active_fys = DatabaseResource {
            id: Some(3),
            resource_name: Some(narayani_core::ResourceName::SettingResource),
            inner_content: Some(serde_json::json!({
                "schemaVersion": 1,
                "fiscalYear": { "activeFiscalYears": ["2082/2083", "2083/2084"] }
            })),
            external_content: None,
            sangh_branch: None,
        };
        assert_eq!(
            extract_active_fiscal_year_from_resources([&multi_active_fys]),
            Some((2083, "2083/2084".to_string()))
        );
    }
}

