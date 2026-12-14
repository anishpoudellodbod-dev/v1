use crate::db::Database;
use crate::permissions::{
    default_admin_policy, default_cashier_policy, default_viewer_policy, find_role_policy_in_db,
    is_super_admin_role, normalize_and_validate_policy, normalize_tenant_id, RolePermissionPolicy,
    RolePermissionResource,
};
use crate::resource::{DatabaseResource, ResourceName};
use crate::ServerData;
use actix_web::{web, HttpRequest, HttpResponse};
use narayani_core::sangh_branch_list_matches;
use narayani_pdf_pubsub::{BranchReceiptTemplate, BranchTemplateManifest};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub struct TenantSetupConfig {
    pub tenant_name: String,
    pub sangh_code: String,
    pub admin_email: String,
    pub admin_password: String,
    pub admin_name: String,
    pub super_admin_email: String,
    pub super_admin_password: String,
    pub fiscal_year: String,
    pub entity_name: String,
    pub entity_email: String,
    pub entity_address: String,
    pub entity_phone: String,
    pub entity_pan: String,
    pub entity_reg: String,
    pub main_branch_code: String,
    pub main_branch_name: String,
    pub esewa_branch_code: String,
    pub esewa_branch_name: String,
    pub vat_enabled: bool,
    pub vat_rate: f64,
    pub skip_vehicle_categories: bool,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupActionSummary {
    pub created: Vec<String>,
    pub skipped: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupIdsSummary {
    pub super_admin_user_id: i32,
    pub billing_entity_id: i32,
    pub main_branch_id: i32,
    pub esewa_branch_id: i32,
    pub fee_head_ids: Vec<i32>,
    pub billing_rule_ids: Vec<i32>,
    pub setting_ids: Vec<i32>,
    pub vehicle_category_ids: Vec<i32>,
    pub admin_user_id: i32,
    pub permission_policy_ids: Vec<i32>,
    pub admin_user_permission_id: Option<i32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantSetupReport {
    pub success: bool,
    pub dry_run: bool,
    pub tenant: String,
    pub tenant_slug: String,
    pub fiscal_year: String,
    pub created: Vec<String>,
    pub skipped: Vec<String>,
    pub ids: SetupIdsSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview: Option<Value>,
}

pub fn tenant_setup_usage() -> &'static str {
    "\
Usage:
  v1 --setup-tenant --tenant <NAME> [OPTIONS]

Required:
  --tenant <NAME>               Tenant / sanghBranch display name (or env TENANT_NAME)

Options:
  --sangh-code <CODE>           Unique short tenant sanghCode (or env TENANT_SANGH_CODE)
  --admin-email <EMAIL>         Tenant Admin email (default: admin@<tenant-slug>.local)
  --admin-password <PASS>       Tenant Admin password (default: Admin@123)
  --admin-name <NAME>           Tenant Admin display name (default: \"<tenant> Admin\")
  --super-admin-email <EMAIL>   Platform SuperAdmin email (default: superadmin@narayanisangh.com)
  --super-admin-password <PASS> Platform SuperAdmin password (default: SuperAdmin@123)
  --fiscal-year <FY>            Active BS fiscal year (e.g. 2083/84; default: current BS FY)
  --entity-name <NAME>          Billing entity name (default: <tenant>)
  --entity-email <EMAIL>        Billing entity email (default: <admin-email>)
  --entity-address <ADDR>       Billing entity address
  --entity-phone <PHONE>        Billing entity phone
  --entity-pan <PAN>            Billing entity PAN number
  --entity-reg <REG>            Billing entity registration number
  --main-branch-code <CODE>     Main branch code (default: MAIN, auto-prefixed on collision)
  --main-branch-name <NAME>     Main branch name (default: Main Branch, auto-suffixed on collision)
  --esewa-branch-code <CODE>    Esewa branch code (default: ESEWA, auto-prefixed on collision)
  --esewa-branch-name <NAME>    Esewa branch name (default: Esewa, auto-suffixed on collision)
  --vat-enabled <bool>          Enable VAT (true/false; default: false)
  --vat-rate <f64>              VAT percentage rate (default: 13.0)
  --skip-vehicle-categories     Skip seeding default VehicleCategoryResource records
  --dry-run                     Validate & print templates without writing to PostgreSQL
  -h, --help                    Show this help message and exit
"
}

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn parse_bool_flag(raw: &str, flag_name: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "y" => Ok(true),
        "false" | "0" | "no" | "n" => Ok(false),
        other => Err(format!(
            "Invalid boolean '{other}' for {flag_name} (expected true/false)"
        )),
    }
}

/// Parses `--setup-tenant` CLI flags with environment variable fallbacks.
/// Returns `Ok(None)` when `--help` / `-h` is requested.
pub fn parse_setup_args(args: &[String]) -> Result<Option<TenantSetupConfig>, String> {
    let mut tenant_name = env_non_empty("TENANT_NAME");
    let mut sangh_code = env_non_empty("TENANT_SANGH_CODE");
    let mut admin_email = env_non_empty("TENANT_ADMIN_EMAIL");
    let mut admin_password = env_non_empty("TENANT_ADMIN_PASSWORD");
    let mut admin_name = env_non_empty("TENANT_ADMIN_NAME");
    let mut super_admin_email = env_non_empty("SUPER_ADMIN_EMAIL");
    let mut super_admin_password = env_non_empty("SUPER_ADMIN_PASSWORD");
    let mut fiscal_year = env_non_empty("TENANT_FISCAL_YEAR");
    let mut entity_name = env_non_empty("TENANT_ENTITY_NAME");
    let mut entity_email = env_non_empty("TENANT_ENTITY_EMAIL");
    let mut entity_address = env_non_empty("TENANT_ENTITY_ADDRESS");
    let mut entity_phone = env_non_empty("TENANT_ENTITY_PHONE");
    let mut entity_pan = env_non_empty("TENANT_ENTITY_PAN");
    let mut entity_reg = env_non_empty("TENANT_ENTITY_REG");
    let mut main_branch_code = env_non_empty("TENANT_MAIN_BRANCH_CODE");
    let mut main_branch_name = env_non_empty("TENANT_MAIN_BRANCH_NAME");
    let mut esewa_branch_code = env_non_empty("TENANT_ESEWA_BRANCH_CODE");
    let mut esewa_branch_name = env_non_empty("TENANT_ESEWA_BRANCH_NAME");
    let mut vat_enabled = env_non_empty("TENANT_VAT_ENABLED")
        .map(|s| parse_bool_flag(&s, "TENANT_VAT_ENABLED"))
        .transpose()?
        .unwrap_or(false);
    let mut vat_rate = env_non_empty("TENANT_VAT_RATE")
        .map(|s| {
            s.parse::<f64>()
                .map_err(|_| format!("Invalid float '{s}' for TENANT_VAT_RATE"))
        })
        .transpose()?
        .unwrap_or(13.0);
    let mut skip_vehicle_categories = env_non_empty("TENANT_SKIP_VEHICLE_CATEGORIES")
        .map(|s| parse_bool_flag(&s, "TENANT_SKIP_VEHICLE_CATEGORIES"))
        .transpose()?
        .unwrap_or(false);
    let mut dry_run = false;

    let mut i = 0usize;
    while i < args.len() {
        let arg = args[i].trim();
        if arg == "--setup-tenant" {
            i += 1;
            continue;
        }
        if arg == "--help" || arg == "-h" {
            return Ok(None);
        }
        if arg == "--skip-vehicle-categories" {
            skip_vehicle_categories = true;
            i += 1;
            continue;
        }
        if arg == "--dry-run" {
            dry_run = true;
            i += 1;
            continue;
        }

        let (key, inline_val) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v.to_string())),
            None => (arg, None),
        };

        let next_val = |idx: &mut usize, flag: &str| -> Result<String, String> {
            if let Some(v) = inline_val.clone() {
                *idx += 1;
                return Ok(v);
            }
            if *idx + 1 >= args.len() {
                return Err(format!("Missing value for {flag}"));
            }
            *idx += 2;
            Ok(args[*idx - 1].clone())
        };

        match key {
            "--tenant" => tenant_name = Some(next_val(&mut i, "--tenant")?),
            "--sangh-code" => sangh_code = Some(next_val(&mut i, "--sangh-code")?),
            "--admin-email" => admin_email = Some(next_val(&mut i, "--admin-email")?),
            "--admin-password" => admin_password = Some(next_val(&mut i, "--admin-password")?),
            "--admin-name" => admin_name = Some(next_val(&mut i, "--admin-name")?),
            "--super-admin-email" => {
                super_admin_email = Some(next_val(&mut i, "--super-admin-email")?)
            }
            "--super-admin-password" => {
                super_admin_password = Some(next_val(&mut i, "--super-admin-password")?)
            }
            "--fiscal-year" => fiscal_year = Some(next_val(&mut i, "--fiscal-year")?),
            "--entity-name" => entity_name = Some(next_val(&mut i, "--entity-name")?),
            "--entity-email" => entity_email = Some(next_val(&mut i, "--entity-email")?),
            "--entity-address" => entity_address = Some(next_val(&mut i, "--entity-address")?),
            "--entity-phone" => entity_phone = Some(next_val(&mut i, "--entity-phone")?),
            "--entity-pan" => entity_pan = Some(next_val(&mut i, "--entity-pan")?),
            "--entity-reg" => entity_reg = Some(next_val(&mut i, "--entity-reg")?),
            "--main-branch-code" => main_branch_code = Some(next_val(&mut i, "--main-branch-code")?),
            "--main-branch-name" => main_branch_name = Some(next_val(&mut i, "--main-branch-name")?),
            "--esewa-branch-code" => {
                esewa_branch_code = Some(next_val(&mut i, "--esewa-branch-code")?)
            }
            "--esewa-branch-name" => {
                esewa_branch_name = Some(next_val(&mut i, "--esewa-branch-name")?)
            }
            "--vat-enabled" => {
                if let Some(v) = inline_val {
                    vat_enabled = parse_bool_flag(&v, "--vat-enabled")?;
                    i += 1;
                } else if i + 1 < args.len() && !args[i + 1].starts_with('-') {
                    vat_enabled = parse_bool_flag(&args[i + 1], "--vat-enabled")?;
                    i += 2;
                } else {
                    vat_enabled = true;
                    i += 1;
                }
            }
            "--vat-rate" => {
                let raw = next_val(&mut i, "--vat-rate")?;
                vat_rate = raw
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| format!("Invalid float '{raw}' for --vat-rate"))?;
            }
            unknown if unknown.starts_with('-') => {
                return Err(format!("Unknown setup option: {unknown}"));
            }
            unexpected => {
                return Err(format!("Unexpected positional argument: {unexpected}"));
            }
        }
    }

    let tenant_name = tenant_name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing required --tenant <NAME> (or TENANT_NAME)".to_string())?;
    let slug = normalize_tenant_id(&tenant_name);
    if slug.is_empty() {
        return Err("--tenant must contain at least one ASCII alphanumeric character".to_string());
    }

    let default_fy = crate::settings::format_bs_fiscal_year_short(
        crate::settings::current_bs_fiscal_year_start_year(),
    );
    let fy_short = fiscal_year
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|s| narayani_date::canonical_fiscal_year_short(&s))
        .unwrap_or(default_fy);
    if narayani_date::parse_fiscal_year_start(&fy_short).is_none() {
        return Err(format!("Invalid --fiscal-year '{fy_short}' (expected e.g. 2083/84)"));
    }

    let admin_email = admin_email
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("admin@{slug}.local"));

    let default_sangh_code: String = {
        let alnum: String = slug
            .chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .take(8)
            .collect::<String>()
            .to_ascii_uppercase();
        if alnum.is_empty() {
            "TENANT".to_string()
        } else {
            alnum
        }
    };
    let sangh_code = sangh_code
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(default_sangh_code);

    Ok(Some(TenantSetupConfig {
        tenant_name: tenant_name.clone(),
        sangh_code,
        admin_email: admin_email.clone(),
        admin_password: admin_password
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Admin@123".to_string()),
        admin_name: admin_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("{tenant_name} Admin")),
        super_admin_email: super_admin_email
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "superadmin@narayanisangh.com".to_string()),
        super_admin_password: super_admin_password
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "SuperAdmin@123".to_string()),
        fiscal_year: fy_short,
        entity_name: entity_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| tenant_name.clone()),
        entity_email: entity_email
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or(admin_email),
        entity_address: entity_address.unwrap_or_default(),
        entity_phone: entity_phone.unwrap_or_default(),
        entity_pan: entity_pan.unwrap_or_default(),
        entity_reg: entity_reg.unwrap_or_default(),
        main_branch_code: main_branch_code
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "MAIN".to_string()),
        main_branch_name: main_branch_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Main Branch".to_string()),
        esewa_branch_code: esewa_branch_code
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "ESEWA".to_string()),
        esewa_branch_name: esewa_branch_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Esewa".to_string()),
        vat_enabled,
        vat_rate,
        skip_vehicle_categories,
        dry_run,
    }))
}

fn resource_belongs_to_tenant(res: &DatabaseResource, tenant_name: &str) -> bool {
    res.sangh_branch
        .as_deref()
        .is_some_and(|b| sangh_branch_list_matches(b, tenant_name))
        || res.inner_content.as_ref().is_some_and(|inner| {
            ["sanghBranch", "SanghBranch", "sthaniyaBranch"]
                .iter()
                .filter_map(|k| inner.get(*k).and_then(Value::as_str))
                .any(|b| sangh_branch_list_matches(b, tenant_name))
        })
}

fn branch_code_from_inner(inner: &Value) -> Option<String> {
    ["code", "Code", "branchCode", "BranchCode"]
        .iter()
        .find_map(|k| inner.get(*k).and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn branch_name_from_inner(inner: &Value) -> Option<String> {
    ["name", "Name", "branchName", "BranchName"]
        .iter()
        .find_map(|k| inner.get(*k).and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

pub fn pick_unique_branch_code_and_name(
    preferred_code: &str,
    preferred_name: &str,
    tenant_name: &str,
    existing_branches: &[DatabaseResource],
) -> (String, String) {
    let code_taken = |cand: &str| {
        existing_branches.iter().any(|b| {
            b.inner_content
                .as_ref()
                .and_then(branch_code_from_inner)
                .is_some_and(|c| c.eq_ignore_ascii_case(cand))
        })
    };
    let name_taken = |cand: &str| {
        existing_branches.iter().any(|b| {
            b.inner_content
                .as_ref()
                .and_then(branch_name_from_inner)
                .is_some_and(|n| n.eq_ignore_ascii_case(cand))
        })
    };

    let slug_prefix: String = normalize_tenant_id(tenant_name)
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(6)
        .collect::<String>()
        .to_ascii_uppercase();
    let prefix = if slug_prefix.is_empty() {
        "TENANT".to_string()
    } else {
        slug_prefix
    };

    let mut code = preferred_code.trim().to_string();
    if code_taken(&code) {
        let mut idx = 0usize;
        loop {
            let cand = if idx == 0 {
                format!("{prefix}-{}", preferred_code.trim())
            } else {
                format!("{prefix}-{}-{idx}", preferred_code.trim())
            };
            if !code_taken(&cand) {
                code = cand;
                break;
            }
            idx += 1;
        }
    }

    let mut name = preferred_name.trim().to_string();
    if name_taken(&name) {
        let mut idx = 0usize;
        loop {
            let cand = if idx == 0 {
                format!("{} ({tenant_name})", preferred_name.trim())
            } else {
                format!("{} ({tenant_name} #{idx})", preferred_name.trim())
            };
            if !name_taken(&cand) {
                name = cand;
                break;
            }
            idx += 1;
        }
    }

    (code, name)
}

#[derive(Debug, Clone)]
struct RuleSeedSpec {
    code: &'static str,
    title: &'static str,
    period_type: &'static str,
    amount: f64,
    display_order: i64,
}

const DEFAULT_RULE_SPECS: [RuleSeedSpec; 3] = [
    RuleSeedSpec {
        code: "FEE-01",
        title: "Sadahitkosh Sulka",
        period_type: "MONTH",
        amount: 2000.0,
        display_order: 1,
    },
    RuleSeedSpec {
        code: "FEE-02",
        title: "सदस्यता नविकरण शूल्क",
        period_type: "YEAR",
        amount: 500.0,
        display_order: 2,
    },
    RuleSeedSpec {
        code: "FEE-03",
        title: "यातायात मजदुर दुर्घटना बिमा",
        period_type: "YEAR",
        amount: 1000.0,
        display_order: 3,
    },
];

pub fn default_vehicle_categories_for_tenant(tenant_name: &str) -> Vec<(&'static str, Vec<&'static str>)> {
    let _ = tenant_name;
    vec![
        (
            "Bus",
            vec![
                "Bus 34 seater",
                "Bus 31 seater",
                "Bus 27 seater",
                "Bus 26 seater",
                "Bus 6 wheeler 40 seat",
                "Bus 40 seater",
                "Bus 32 seater",
                "Bus",
            ],
        ),
        (
            "Tipper",
            vec![
                "Tipper 6 wheeler 10 Ton",
                "Tipper 10 wheeler 17 Ton",
                "Tipper 10 wheeler 25 ton",
                "Tipper 10 wheeler 25 ton ",
                "10 Ton",
            ],
        ),
        (
            "Tipper and Truck",
            vec![
                "Trailor 6 wheeler 10 ton",
                "Trailer 14 wheeler 25 Ton",
                "Truck 10 wheeler 17 ton",
                "Truck 12 chakke 21 ton",
                "Trailor 10 Wheeler 25 Ton",
            ],
        ),
        (
            "Heavy",
            vec![
                "Container 6 Wheeler 20 ft",
                "Container 10 Wheeler 17 Ton",
                "Container 14 wheeler 25 ton",
                "20 chakkey truck malbahak",
                "22 dimensional",
            ],
        ),
        (
            "Car",
            vec![
                "Car 4 wheel 5 seat",
                "Mini truck 6 wheel 8 ton",
            ],
        ),
    ]
}

pub fn build_default_setting_inner(
    cfg: &TenantSetupConfig,
    entity_id: i32,
    monthly_fh_id: i32,
    monthly_rule_id: i32,
    renewal_rule_id: i32,
    insurance_rule_id: i32,
    now_iso: &str,
) -> Value {
    let start_year = narayani_date::parse_fiscal_year_start(&cfg.fiscal_year)
        .unwrap_or_else(crate::settings::current_bs_fiscal_year_start_year);
    let active_fy = crate::settings::format_bs_fiscal_year_short(start_year);
    let prev_fy = crate::settings::format_bs_fiscal_year_short(start_year - 1);
    let next_fy = crate::settings::format_bs_fiscal_year_short(start_year + 1);
    let active_fy_expanded = crate::billing_actions::format_expanded_fiscal_year(&active_fy);

    json!({
        "schemaVersion": 1,
        "sanghCode": cfg.sangh_code,
        "sanghBranch": cfg.tenant_name,
        "billing": {
            "vat": {
                "rate": cfg.vat_rate,
                "enabled": cfg.vat_enabled,
                "billingEntityIds": [entity_id.to_string()]
            },
            "arrears": {
                "monthlyPaid": {
                    "enabled": true,
                    "fiscalYear": active_fy,
                    "feeHeadId": monthly_fh_id.to_string(),
                    "billingRuleId": monthly_rule_id.to_string()
                },
                "paidExpired": {
                    "enabled": true,
                    "billingRuleId": renewal_rule_id.to_string()
                }
            },
            "linkedFeeRules": {
                "enabled": false,
                "rules": []
            }
        },
        "reports": {
            "mahasang": {
                "defaultGroupId": "",
                "vehicleTypeGroups": [],
                "defaultVehicleTypes": []
            }
        },
        "receipts": {
            "cancellation": {
                "hours": 24,
                "enabled": true
            }
        },
        "insurance": {
            "eligibility": {
                "enabled": false,
                "ruleIds": [insurance_rule_id],
                "minPaidRules": 1
            }
        },
        "fiscalYear": {
            "activeFiscalYears": [active_fy_expanded],
            "selector": {
                "yearsBack": 4,
                "yearsForward": 1,
                "archivedYears": []
            },
            "billingAccess": {
                "previousYear": {
                    "fiscalYear": prev_fy,
                    "status": "CLOSED",
                    "updatedBy": "Tenant Setup",
                    "updatedAt": now_iso
                },
                "nextYear": {
                    "fiscalYear": next_fy,
                    "status": "CLOSED",
                    "updatedBy": "Tenant Setup",
                    "updatedAt": now_iso
                }
            }
        },
        "integrations": {
            "tqms": {
                "SanghBranch": cfg.tenant_name
            }
        },
        "notifications": {
            "sms": {
                "enabled": false,
                "provider": "samayasms",
                "baseUrl": "https://samayasms.com.np/smsapi/index.php",
                "apiKey": "",
                "apiSecret": "",
                "senderId": "",
                "webhookUrl": "",
                "defaultCountryCode": "+977",
                "templates": [
                    {
                        "id": "PAID",
                        "name": "भुक्तानी प्राप्त",
                        "active": true,
                        "content": "तपाईंको सवारी नम्बर {vehicleNumber} को रकम रु {amount} प्राप्त भएको छ।\nधन्यवाद। {organizationName}\nम्याद सकिने मिति: {expiryDate}"
                    },
                    {
                        "id": "PAYMENT REMAINDER",
                        "name": "भुक्तानी रिमाइन्डर",
                        "active": true,
                        "content": "नमस्कार, सवारी नम्बर {vehicleNumber} को रु {amount} भुक्तानी बाँकी छ। कृपया {dueDate} भित्र भुक्तानी गर्नुहोस्।\n{organizationName}"
                    },
                    {
                        "id": "URGENT",
                        "name": "अत्यावश्यक रिमाइन्डर",
                        "active": false,
                        "content": "अत्यावश्यक सूचना: सवारी नम्बर {vehicleNumber} को भुक्तानी म्याद {dueDate} मा सकिँदैछ। सेवा निरन्तरताका लागि समयमै भुक्तानी गर्नुहोस्।\n{organizationName}"
                    }
                ]
            }
        },
        "vehicleManagement": {
            "displacedTagging": {
                "enabled": true
            }
        }
    })
}

pub fn build_fiscal_year_management_inner(cfg: &TenantSetupConfig) -> Value {
    let start_year = narayani_date::parse_fiscal_year_start(&cfg.fiscal_year)
        .unwrap_or_else(crate::settings::current_bs_fiscal_year_start_year);
    let slug = normalize_tenant_id(&cfg.tenant_name);
    let fy_entry = |y: i32, current: bool| {
        let short = crate::settings::format_bs_fiscal_year_short(y);
        let expanded = crate::billing_actions::format_expanded_fiscal_year(&short);
        let range = narayani_date::compute_bs_fiscal_year_range(y, 4, 1, Some(&short));
        json!({
            "id": format!("fy-{slug}-{y}"),
            "code": short,
            "name": expanded,
            "startBs": range.start_bs,
            "endBs": range.end_bs,
            "startAd": range.start_ad,
            "endAd": range.end_ad,
            "isCurrent": current,
            "isActive": current,
            "status": if current { "ACTIVE" } else { "INACTIVE" }
        })
    };

    json!({
        "key": "fiscal-year-management",
        "sanghBranch": cfg.tenant_name,
        "fiscalYears": [
            fy_entry(start_year - 1, false),
            fy_entry(start_year, true),
            fy_entry(start_year + 1, false),
        ]
    })
}

pub fn build_tenant_role_policies(
    cfg: &TenantSetupConfig,
    main_branch_id: i32,
    esewa_branch_id: i32,
    actor_user_id: i32,
) -> Vec<RolePermissionPolicy> {
    let tenant_slug = normalize_tenant_id(&cfg.tenant_name);
    let mut policies = vec![
        default_admin_policy(&tenant_slug, Some(actor_user_id)),
        default_cashier_policy(
            &tenant_slug,
            vec![i64::from(main_branch_id), i64::from(esewa_branch_id)],
            Some(actor_user_id),
        ),
        default_viewer_policy(&tenant_slug, Some(actor_user_id)),
    ];
    for p in &mut policies {
        normalize_and_validate_policy(p).expect("built-in default policy must be valid");
    }
    policies
}

fn find_matching_rule_id(
    existing: &[DatabaseResource],
    tenant_name: &str,
    resource_type: &str,
    name: &str,
    fiscal_year: &str,
) -> Option<i32> {
    let target_fy = narayani_date::canonical_fiscal_year_short(fiscal_year);
    existing.iter().find_map(|r| {
        if !resource_belongs_to_tenant(r, tenant_name) {
            return None;
        }
        let inner = r.inner_content.as_ref()?;
        let rtype = inner
            .get("resourceType")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let rname = inner
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let rfy = inner
            .get("fiscalYear")
            .and_then(Value::as_str)
            .map(narayani_date::canonical_fiscal_year_short)
            .unwrap_or_default();
        if rtype.eq_ignore_ascii_case(resource_type)
            && rname.eq_ignore_ascii_case(name.trim())
            && (rfy.is_empty() || rfy == target_fy)
        {
            r.id
        } else {
            None
        }
    })
}

pub fn build_dry_run_report(cfg: &TenantSetupConfig) -> TenantSetupReport {
    let slug = normalize_tenant_id(&cfg.tenant_name);
    let now_iso = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let setting_inner = build_default_setting_inner(cfg, 1, 1, 4, 5, 6, &now_iso);
    let fy_mgmt_inner = build_fiscal_year_management_inner(cfg);
    let policies = build_tenant_role_policies(cfg, 1, 2, 2);
    let categories = if cfg.skip_vehicle_categories {
        Vec::new()
    } else {
        default_vehicle_categories_for_tenant(&cfg.tenant_name)
            .into_iter()
            .map(|(name, types)| {
                json!({
                    "sanghBranch": cfg.tenant_name,
                    "category_name": name,
                    "vehicle_types": types,
                })
            })
            .collect()
    };

    let fee_heads: Vec<Value> = DEFAULT_RULE_SPECS
        .iter()
        .enumerate()
        .map(|(i, s)| {
            json!({
                "id": i + 1,
                "code": s.code,
                "name": s.title,
                "status": "ACTIVE",
                "fiscalYear": cfg.fiscal_year,
                "displayOrder": s.display_order,
                "resourceType": "FEE_HEAD",
                "sthaniyaBranch": cfg.tenant_name,
                "sanghBranch": cfg.tenant_name,
            })
        })
        .collect();
    let billing_rules: Vec<Value> = DEFAULT_RULE_SPECS
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let fh_id = i + 1;
            json!({
                "id": i + 4,
                "code": s.code,
                "name": s.title,
                "status": "ACTIVE",
                "amount": s.amount,
                "billingPeriodType": s.period_type,
                "frequency": s.period_type,
                "fiscalYear": cfg.fiscal_year,
                "displayOrder": s.display_order,
                "resourceType": "BILLING_RULE",
                "feeHeadId": fh_id.to_string(),
                "feeHead": { "id": fh_id, "name": s.title },
                "billingEntityId": "1",
                "sthaniyaBranch": cfg.tenant_name,
                "sanghBranch": cfg.tenant_name,
            })
        })
        .collect();

    TenantSetupReport {
        success: true,
        dry_run: true,
        tenant: cfg.tenant_name.clone(),
        tenant_slug: slug,
        fiscal_year: cfg.fiscal_year.clone(),
        created: vec![
            "UserResource(SuperAdmin)".to_string(),
            "BillingEntityResource".to_string(),
            "BranchResource(Main)".to_string(),
            "BranchResource(Esewa)".to_string(),
            "BillingRuleResource(FEE_HEAD x3)".to_string(),
            "BillingRuleResource(BILLING_RULE x3)".to_string(),
            "SettingResource(unified)".to_string(),
            "SettingResource(fiscal-year-management)".to_string(),
            if cfg.skip_vehicle_categories {
                "VehicleCategoryResource(skipped)".to_string()
            } else {
                "VehicleCategoryResource(x5)".to_string()
            },
            "UserResource(TenantAdmin)".to_string(),
            "PermissionResource(Admin,Cashier,Viewer + Admin user)".to_string(),
        ],
        skipped: vec![],
        ids: SetupIdsSummary {
            super_admin_user_id: 1,
            billing_entity_id: 1,
            main_branch_id: 1,
            esewa_branch_id: 2,
            fee_head_ids: vec![1, 2, 3],
            billing_rule_ids: vec![4, 5, 6],
            setting_ids: vec![1, 2],
            vehicle_category_ids: if cfg.skip_vehicle_categories {
                vec![]
            } else {
                vec![1, 2, 3, 4, 5]
            },
            admin_user_id: 2,
            permission_policy_ids: vec![1, 2, 3],
            admin_user_permission_id: Some(4),
        },
        preview: Some(json!({
            "billingEntity": {
                "Entity": cfg.entity_name,
                "Email": cfg.entity_email,
                "Status": "ACTIVE",
                "Default": true,
                "sanghBranch": cfg.tenant_name,
            },
            "branches": [
                { "code": cfg.main_branch_code, "name": cfg.main_branch_name, "sanghBranch": cfg.tenant_name },
                { "code": cfg.esewa_branch_code, "name": cfg.esewa_branch_name, "sanghBranch": cfg.tenant_name },
            ],
            "feeHeads": fee_heads,
            "billingRules": billing_rules,
            "settings": setting_inner,
            "fiscalYearManagement": fy_mgmt_inner,
            "vehicleCategories": categories,
            "rolePolicies": policies,
        })),
    }
}

/// Idempotently creates schema, RLS policies, and all critical resources for a tenant.
pub async fn run_tenant_setup(
    db: &mut Database,
    cfg: &TenantSetupConfig,
) -> Result<TenantSetupReport, String> {
    if cfg.dry_run {
        return Ok(build_dry_run_report(cfg));
    }

    // 1. Schema & RLS initialization
    db.create_tables()
        .await
        .map_err(|e| format!("Failed creating resource tables: {e}"))?;
    db.create_report_tables()
        .await
        .map_err(|e| format!("Failed creating report tables: {e}"))?;
    db.ensure_row_level_security()
        .await
        .map_err(|e| format!("Failed enabling PostgreSQL RLS: {e}"))?;
    db.enable_rls_session();

    let mut summary = SetupActionSummary::default();
    let tenant = &cfg.tenant_name;
    let tenant_slug = normalize_tenant_id(tenant);

    // 2. Platform SuperAdmin UserResource
    let all_users = db
        .read_all_resource(ResourceName::UserResource)
        .await
        .map_err(|e| format!("Failed reading UserResource: {e}"))?;

    let super_admin_user_id = if let Some(existing_sa) = all_users.iter().find(|u| {
        u.inner_content.as_ref().is_some_and(|c| {
            c.get("email")
                .and_then(Value::as_str)
                .is_some_and(|e| e.trim().eq_ignore_ascii_case(&cfg.super_admin_email))
                || c.get("role")
                    .or_else(|| c.get("userRole"))
                    .and_then(Value::as_str)
                    .is_some_and(is_super_admin_role)
        })
    }) {
        let id = existing_sa.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("UserResource:SuperAdmin(id={id})"));
        id
    } else {
        let sa_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "email": cfg.super_admin_email,
                "password": cfg.super_admin_password,
                "name": "System Administrator",
                "role": "SuperAdmin",
                "allBranches": true,
                "status": "ACTIVE"
            })),
            external_content: None,
            sangh_branch: None,
        };
        let id = db
            .create_resource(ResourceName::UserResource, sa_res)
            .await
            .map_err(|e| format!("Failed creating SuperAdmin UserResource: {e}"))?;
        summary
            .created
            .push(format!("UserResource:SuperAdmin(id={id})"));
        id
    };

    // 3. BillingEntityResource
    let existing_entities = db
        .read_all_resource(ResourceName::BillingEntityResource)
        .await
        .map_err(|e| format!("Failed reading BillingEntityResource: {e}"))?;
    let billing_entity_id = if let Some(ent) = existing_entities
        .iter()
        .find(|e| e.inner_content.is_some() && resource_belongs_to_tenant(e, tenant))
    {
        let id = ent.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("BillingEntityResource(id={id})"));
        id
    } else {
        let ent_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillingEntityResource),
            inner_content: Some(json!({
                "Email": cfg.entity_email,
                "Entity": cfg.entity_name,
                "name": cfg.entity_name,
                "Status": "ACTIVE",
                "Address": cfg.entity_address,
                "Default": true,
                "Website": "",
                "PAN number": cfg.entity_pan,
                "sanghBranch": tenant,
                "Phone Number": cfg.entity_phone,
                "Contact Person": cfg.admin_name,
                "Hotline Number": "",
                "Registration Number": cfg.entity_reg
            })),
            external_content: None,
            sangh_branch: Some(tenant.clone()),
        };
        let id = db
            .create_resource(ResourceName::BillingEntityResource, ent_res)
            .await
            .map_err(|e| format!("Failed creating BillingEntityResource: {e}"))?;
        summary
            .created
            .push(format!("BillingEntityResource(id={id})"));
        id
    };

    // 4. BranchResource (Main + Esewa)
    let mut existing_branches = db
        .read_all_resource(ResourceName::BranchResource)
        .await
        .map_err(|e| format!("Failed reading BranchResource: {e}"))?;

    let main_branch_id = if let Some(main_b) = existing_branches.iter().find(|b| {
        b.inner_content.as_ref().is_some_and(|inner| {
            resource_belongs_to_tenant(b, tenant)
                && !branch_name_from_inner(inner)
                    .is_some_and(|n| n.eq_ignore_ascii_case("esewa"))
        })
    }) {
        let id = main_b.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("BranchResource:Main(id={id})"));
        id
    } else {
        let tenant_branches: Vec<DatabaseResource> = existing_branches
            .iter()
            .filter(|b| resource_belongs_to_tenant(b, tenant))
            .cloned()
            .collect();
        let (code, name) = pick_unique_branch_code_and_name(
            &cfg.main_branch_code,
            &cfg.main_branch_name,
            tenant,
            &tenant_branches,
        );
        let main_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(json!({
                "code": code,
                "name": name,
                "phone": cfg.entity_phone,
                "status": "ACTIVE",
                "address": cfg.entity_address,
                "sanghBranch": tenant,
                "contactPerson": cfg.admin_name,
                "billingEntityIds": [billing_entity_id],
                "allowManualReceiptAmountOverride": true
            })),
            external_content: None,
            sangh_branch: Some(tenant.clone()),
        };
        let id = db
            .create_resource(ResourceName::BranchResource, &main_res)
            .await
            .map_err(|e| format!("Failed creating Main BranchResource: {e}"))?;
        existing_branches.push(DatabaseResource {
            id: Some(id),
            ..main_res
        });
        summary
            .created
            .push(format!("BranchResource:Main(id={id})"));
        id
    };

    let esewa_branch_id = if let Some(esewa_b) = existing_branches.iter().find(|b| {
        b.inner_content.as_ref().is_some_and(|inner| {
            resource_belongs_to_tenant(b, tenant)
                && (branch_name_from_inner(inner)
                    .is_some_and(|n| n.to_ascii_lowercase().contains("esewa"))
                    || branch_code_from_inner(inner)
                        .is_some_and(|c| c.to_ascii_lowercase().contains("esewa")))
        })
    }) {
        let id = esewa_b.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("BranchResource:Esewa(id={id})"));
        id
    } else {
        let tenant_branches: Vec<DatabaseResource> = existing_branches
            .iter()
            .filter(|b| resource_belongs_to_tenant(b, tenant))
            .cloned()
            .collect();
        let (code, name) = pick_unique_branch_code_and_name(
            &cfg.esewa_branch_code,
            &cfg.esewa_branch_name,
            tenant,
            &tenant_branches,
        );
        let esewa_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(json!({
                "code": code,
                "name": name,
                "phone": cfg.entity_phone,
                "status": "ACTIVE",
                "address": cfg.entity_address,
                "sanghBranch": tenant,
                "contactPerson": cfg.admin_name,
                "billingEntityIds": [billing_entity_id],
                "allowManualReceiptAmountOverride": true
            })),
            external_content: None,
            sangh_branch: Some(tenant.clone()),
        };
        let id = db
            .create_resource(ResourceName::BranchResource, esewa_res)
            .await
            .map_err(|e| format!("Failed creating Esewa BranchResource: {e}"))?;
        summary
            .created
            .push(format!("BranchResource:Esewa(id={id})"));
        id
    };

    // 5. BillingRuleResource (3 FEE_HEAD + 3 BILLING_RULE)
    let existing_rules = db
        .read_all_resource(ResourceName::BillingRuleResource)
        .await
        .map_err(|e| format!("Failed reading BillingRuleResource: {e}"))?;

    let mut fee_head_ids = Vec::with_capacity(DEFAULT_RULE_SPECS.len());
    for spec in &DEFAULT_RULE_SPECS {
        if let Some(eid) =
            find_matching_rule_id(&existing_rules, tenant, "FEE_HEAD", spec.title, &cfg.fiscal_year)
        {
            summary
                .skipped
                .push(format!("BillingRuleResource:FEE_HEAD:{}(id={eid})", spec.code));
            fee_head_ids.push(eid);
        } else {
            let fh_res = DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "code": spec.code,
                    "name": spec.title,
                    "status": "ACTIVE",
                    "fiscalYear": cfg.fiscal_year,
                    "displayOrder": spec.display_order,
                    "resourceType": "FEE_HEAD",
                    "sthaniyaBranch": tenant,
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.clone()),
            };
            let id = db
                .create_resource(ResourceName::BillingRuleResource, fh_res)
                .await
                .map_err(|e| format!("Failed creating FEE_HEAD {}: {e}", spec.code))?;
            summary
                .created
                .push(format!("BillingRuleResource:FEE_HEAD:{}(id={id})", spec.code));
            fee_head_ids.push(id);
        }
    }

    let mut billing_rule_ids = Vec::with_capacity(DEFAULT_RULE_SPECS.len());
    for (idx, spec) in DEFAULT_RULE_SPECS.iter().enumerate() {
        let fh_id = fee_head_ids[idx];
        if let Some(eid) = find_matching_rule_id(
            &existing_rules,
            tenant,
            "BILLING_RULE",
            spec.title,
            &cfg.fiscal_year,
        ) {
            summary.skipped.push(format!(
                "BillingRuleResource:BILLING_RULE:{}(id={eid})",
                spec.code
            ));
            billing_rule_ids.push(eid);
        } else {
            let br_res = DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "code": spec.code,
                    "name": spec.title,
                    "status": "ACTIVE",
                    "amount": spec.amount,
                    "billingPeriodType": spec.period_type,
                    "frequency": spec.period_type,
                    "fiscalYear": cfg.fiscal_year,
                    "displayOrder": spec.display_order,
                    "resourceType": "BILLING_RULE",
                    "feeHeadId": fh_id.to_string(),
                    "feeHead": { "id": fh_id, "name": spec.title },
                    "billingEntityId": billing_entity_id.to_string(),
                    "sthaniyaBranch": tenant,
                    "sanghBranch": tenant
                })),
                external_content: None,
                sangh_branch: Some(tenant.clone()),
            };
            let id = db
                .create_resource(ResourceName::BillingRuleResource, br_res)
                .await
                .map_err(|e| format!("Failed creating BILLING_RULE {}: {e}", spec.code))?;
            summary.created.push(format!(
                "BillingRuleResource:BILLING_RULE:{}(id={id})",
                spec.code
            ));
            billing_rule_ids.push(id);
        }
    }

    // 6. SettingResource (unified settings + fiscal-year-management)
    let existing_settings = db
        .read_all_resource(ResourceName::SettingResource)
        .await
        .map_err(|e| format!("Failed reading SettingResource: {e}"))?;
    let mut setting_ids = Vec::new();

    if let Some(existing_main_setting) = existing_settings.iter().find(|s| {
        resource_belongs_to_tenant(s, tenant)
            && s.inner_content.as_ref().is_some_and(|i| {
                i.get("key").and_then(Value::as_str) != Some("fiscal-year-management")
                    && (i.get("schemaVersion").is_some()
                        || i.get("billing").is_some()
                        || i.get("fiscalYear").is_some())
            })
    }) {
        let id = existing_main_setting.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("SettingResource:unified(id={id})"));
        setting_ids.push(id);
    } else {
        let mut setup_cfg = cfg.clone();
        let taken_codes: HashSet<String> = existing_settings
            .iter()
            .filter_map(|s| s.inner_content.as_ref())
            .filter_map(crate::settings::extract_sangh_code_from_value)
            .map(|c| c.to_ascii_lowercase())
            .collect();
        if taken_codes.contains(&setup_cfg.sangh_code.to_ascii_lowercase()) {
            let base = setup_cfg.sangh_code.clone();
            let mut idx = 1usize;
            loop {
                let cand = format!("{base}-{idx}");
                if !taken_codes.contains(&cand.to_ascii_lowercase()) {
                    setup_cfg.sangh_code = cand;
                    break;
                }
                idx += 1;
            }
        }
        let now_iso = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let setting_inner = build_default_setting_inner(
            &setup_cfg,
            billing_entity_id,
            fee_head_ids[0],
            billing_rule_ids[0],
            billing_rule_ids[1],
            billing_rule_ids[2],
            &now_iso,
        );
        let s_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(setting_inner),
            external_content: None,
            sangh_branch: Some(tenant.clone()),
        };
        let id = db
            .create_resource(ResourceName::SettingResource, s_res)
            .await
            .map_err(|e| format!("Failed creating unified SettingResource: {e}"))?;
        summary
            .created
            .push(format!("SettingResource:unified(id={id})"));
        setting_ids.push(id);
    }

    if let Some(existing_fy_setting) = existing_settings.iter().find(|s| {
        resource_belongs_to_tenant(s, tenant)
            && s.inner_content
                .as_ref()
                .and_then(|i| i.get("key").and_then(Value::as_str))
                == Some("fiscal-year-management")
    }) {
        let id = existing_fy_setting.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("SettingResource:fiscal-year-management(id={id})"));
        setting_ids.push(id);
    } else {
        let fy_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::SettingResource),
            inner_content: Some(build_fiscal_year_management_inner(cfg)),
            external_content: None,
            sangh_branch: Some(tenant.clone()),
        };
        let id = db
            .create_resource(ResourceName::SettingResource, fy_res)
            .await
            .map_err(|e| format!("Failed creating fiscal-year-management SettingResource: {e}"))?;
        summary
            .created
            .push(format!("SettingResource:fiscal-year-management(id={id})"));
        setting_ids.push(id);
    }

    // 7. VehicleCategoryResource
    let mut vehicle_category_ids = Vec::new();
    if !cfg.skip_vehicle_categories {
        let existing_cats = db
            .read_all_resource(ResourceName::VehicleCategoryResource)
            .await
            .map_err(|e| format!("Failed reading VehicleCategoryResource: {e}"))?;
        for (cat_name, vtypes) in default_vehicle_categories_for_tenant(tenant) {
            if let Some(found) = existing_cats.iter().find(|c| {
                resource_belongs_to_tenant(c, tenant)
                    && c.inner_content
                        .as_ref()
                        .and_then(|i| i.get("category_name").or_else(|| i.get("category")))
                        .and_then(Value::as_str)
                        .is_some_and(|n| n.trim().eq_ignore_ascii_case(cat_name))
            }) {
                let id = found.id.unwrap_or(0);
                summary
                    .skipped
                    .push(format!("VehicleCategoryResource:{cat_name}(id={id})"));
                vehicle_category_ids.push(id);
            } else {
                let cat_res = DatabaseResource {
                    id: None,
                    resource_name: Some(ResourceName::VehicleCategoryResource),
                    inner_content: Some(json!({
                        "sanghBranch": tenant,
                        "category_name": cat_name,
                        "vehicle_types": vtypes
                    })),
                    external_content: None,
                    sangh_branch: Some(tenant.clone()),
                };
                let id = db
                    .create_resource(ResourceName::VehicleCategoryResource, cat_res)
                    .await
                    .map_err(|e| format!("Failed creating VehicleCategoryResource {cat_name}: {e}"))?;
                summary
                    .created
                    .push(format!("VehicleCategoryResource:{cat_name}(id={id})"));
                vehicle_category_ids.push(id);
            }
        }
    }

    // 8. Tenant Admin UserResource
    let refreshed_users = db
        .read_all_resource(ResourceName::UserResource)
        .await
        .map_err(|e| format!("Failed re-reading UserResource: {e}"))?;
    let (admin_user_id, admin_inner) = if let Some(existing_admin) = refreshed_users.iter().find(|u| {
        resource_belongs_to_tenant(u, tenant)
            && u.inner_content.as_ref().is_some_and(|c| {
                c.get("email")
                    .and_then(Value::as_str)
                    .is_some_and(|e| e.trim().eq_ignore_ascii_case(&cfg.admin_email))
            })
    }) {
        let id = existing_admin.id.unwrap_or(0);
        summary
            .skipped
            .push(format!("UserResource:TenantAdmin(id={id})"));
        (
            id,
            existing_admin.inner_content.clone().unwrap_or_else(|| json!({})),
        )
    } else {
        let inner = json!({
            "name": cfg.admin_name,
            "email": cfg.admin_email,
            "password": cfg.admin_password,
            "role": "Admin",
            "status": "ACTIVE",
            "branchId": main_branch_id.to_string(),
            "sanghBranch": tenant,
            "SanghBranch": tenant
        });
        let admin_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(inner.clone()),
            external_content: None,
            sangh_branch: Some(tenant.clone()),
        };
        let id = db
            .create_resource(ResourceName::UserResource, admin_res)
            .await
            .map_err(|e| format!("Failed creating TenantAdmin UserResource: {e}"))?;
        summary
            .created
            .push(format!("UserResource:TenantAdmin(id={id})"));
        (id, inner)
    };

    // 9. PermissionResource seeding (v1.0 Admin/Cashier/Viewer + legacy 1:1 Admin permission)
    let policies = build_tenant_role_policies(cfg, main_branch_id, esewa_branch_id, admin_user_id);
    let mut permission_policy_ids = Vec::with_capacity(policies.len());
    for pol in policies {
        if let Some(existing) = find_role_policy_in_db(db, &tenant_slug, &pol.role).await? {
            let id = existing.id.unwrap_or(0);
            summary
                .skipped
                .push(format!("PermissionResource:v1:{}(id={id})", pol.role));
            permission_policy_ids.push(id);
        } else {
            let role_name = pol.role.clone();
            let draft = RolePermissionResource {
                id: None,
                resource_name: ResourceName::PermissionResource,
                inner_content: pol,
                external_content: None,
            };
            let mut db_res = draft.to_database_resource();
            // Tag sangh_branch on the DB row so tenant-scoped RLS allows reading it.
            db_res.sangh_branch = Some(tenant.clone());
            let id = db
                .create_resource(ResourceName::PermissionResource, db_res)
                .await
                .map_err(|e| format!("Failed creating PermissionResource {role_name}: {e}"))?;
            summary
                .created
                .push(format!("PermissionResource:v1:{role_name}(id={id})"));
            permission_policy_ids.push(id);
        }
    }

    let existing_legacy_perm = crate::access::find_permission_by_user_id_in_db(db, admin_user_id)
        .await
        .map_err(|e| format!("Failed checking legacy PermissionResource: {e}"))?;
    let user_perm = crate::access::ensure_permission_in_db_for_user(
        db,
        admin_user_id,
        &admin_inner,
        Some(tenant.clone()),
    )
    .await?;
    let admin_user_permission_id = user_perm.id;
    if let Some(pid) = admin_user_permission_id {
        if existing_legacy_perm.is_some() {
            summary
                .skipped
                .push(format!("PermissionResource:user(id={pid})"));
        } else {
            summary
                .created
                .push(format!("PermissionResource:user(id={pid})"));
        }
    }

    Ok(TenantSetupReport {
        success: true,
        dry_run: false,
        tenant: tenant.clone(),
        tenant_slug,
        fiscal_year: cfg.fiscal_year.clone(),
        created: summary.created,
        skipped: summary.skipped,
        ids: SetupIdsSummary {
            super_admin_user_id,
            billing_entity_id,
            main_branch_id,
            esewa_branch_id,
            fee_head_ids,
            billing_rule_ids,
            setting_ids,
            vehicle_category_ids,
            admin_user_id,
            permission_policy_ids,
            admin_user_permission_id,
        },
        preview: None,
    })
}

// =========================================================================
// HTTP API: POST /api/v1/platform/tenants/admin
// =========================================================================

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TenantAdminAccountInput {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(alias = "branch_id", default)]
    pub branch_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CreateTenantAdminRequest {
    #[serde(
        alias = "tenant",
        alias = "sanghBranch",
        alias = "sangh_branch",
        alias = "sthaniyaBranch",
        alias = "sthaniya_branch",
        default
    )]
    pub tenant_name: Option<String>,
    #[serde(alias = "sangh_code", alias = "SANGH_CODE", default)]
    pub sangh_code: Option<String>,
    #[serde(default)]
    pub admin: Option<TenantAdminAccountInput>,
    #[serde(alias = "admin_name", default)]
    pub admin_name: Option<String>,
    #[serde(alias = "admin_email", default)]
    pub admin_email: Option<String>,
    #[serde(alias = "admin_password", default)]
    pub admin_password: Option<String>,
    #[serde(alias = "pdf_template", default)]
    pub pdf_template: Option<Value>,
    #[serde(
        alias = "billing_rules",
        alias = "billingRuleResources",
        alias = "billing_rule_resources",
        default
    )]
    pub billing_rules: Option<Value>,
    #[serde(
        alias = "permission_resources",
        alias = "permissionRules",
        alias = "permission_rules",
        default
    )]
    pub permissions: Option<Value>,
    #[serde(
        alias = "settingResource",
        alias = "setting_resource",
        alias = "setting",
        default
    )]
    pub settings: Option<Value>,
    #[serde(alias = "billing_entities", default)]
    pub billing_entities: Option<Vec<Value>>,
    #[serde(default)]
    pub branches: Option<Vec<Value>>,
}

fn unwrap_inner_content_value(val: Value) -> Value {
    if let Some(inner) = val.get("inner_content").filter(|v| v.is_object()) {
        return inner.clone();
    }
    val
}

fn extract_trimmed_str_opt(opt: Option<&str>) -> Option<String> {
    opt.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

pub async fn create_tenant_admin_handler(
    payload: web::Json<CreateTenantAdminRequest>,
    req: HttpRequest,
    s_data: web::Data<Arc<ServerData>>,
) -> HttpResponse {
    let started_at = std::time::Instant::now();
    if !crate::actions::is_super_admin(&req) {
        return crate::permissions::forbidden_response(
            crate::permissions::build_role_denied_body(
                crate::permissions::caller_role_name(&req).as_deref(),
                &[crate::roles::Roles::SuperAdmin],
                Some(format!("{} {}", req.method(), req.path())),
                Some("UserResource"),
                Some(crate::permissions::action::CREATE),
                Some("Creating a new Tenant Admin requires SuperAdmin access."),
            ),
        );
    }

    let body = payload.into_inner();
    let mut errors: Vec<String> = Vec::new();

    // 1. Tenant name & slug
    let tenant_name = extract_trimmed_str_opt(body.tenant_name.as_deref()).unwrap_or_default();
    let tenant_slug = normalize_tenant_id(&tenant_name);
    if tenant_name.is_empty() || tenant_slug.is_empty() {
        errors.push("'tenantName' (sanghBranch) is required and must contain ASCII alphanumeric characters".to_string());
    }

    // 2. Admin account credentials
    let admin_input = body.admin.unwrap_or_default();
    let admin_email = extract_trimmed_str_opt(admin_input.email.as_deref())
        .or_else(|| extract_trimmed_str_opt(body.admin_email.as_deref()))
        .unwrap_or_default();
    let admin_password = admin_input
        .password
        .or(body.admin_password)
        .unwrap_or_default();
    let admin_name = extract_trimmed_str_opt(admin_input.name.as_deref())
        .or_else(|| extract_trimmed_str_opt(body.admin_name.as_deref()))
        .unwrap_or_else(|| format!("{tenant_name} Admin"));
    if admin_email.is_empty() || !admin_email.contains('@') {
        errors.push("'admin.email' is required and must be a valid email address".to_string());
    }
    if admin_password.trim().len() < 6 {
        errors.push("'admin.password' is required and must be at least 6 characters".to_string());
    }

    // 3. Required PDF template + optional JPEG logo
    let mut validated_pdf_template: Option<(BranchReceiptTemplate, Value)> = None;
    match body.pdf_template {
        None | Some(Value::Null) => {
            errors.push("'pdfTemplate' is required to onboard a new tenant".to_string());
        }
        Some(raw_pdf) => {
            if !raw_pdf.is_object() {
                errors.push("'pdfTemplate' must be a JSON object".to_string());
            } else {
                let container = raw_pdf.get("pdfTemplate").unwrap_or(&raw_pdf);
                let manifest_val = container.get("manifest").unwrap_or(container);
                match serde_json::from_value::<BranchTemplateManifest>(manifest_val.clone()) {
                    Err(e) => {
                        errors.push(format!("'pdfTemplate' manifest is invalid: {e}"));
                    }
                    Ok(mut manifest) => {
                        if manifest.branch_name.trim().is_empty() {
                            manifest.branch_name = tenant_name.clone();
                        }
                        if manifest.branch_slug.trim().is_empty() {
                            manifest.branch_slug = tenant_slug.clone();
                        }
                        if !tenant_name.is_empty()
                            && !manifest
                                .aliases
                                .iter()
                                .any(|a| normalize_tenant_id(a) == tenant_slug)
                        {
                            manifest.aliases.push(tenant_name.clone());
                        }
                        if manifest.branding.organization_name.trim().is_empty() {
                            errors.push(
                                "'pdfTemplate.branding.organizationName' is required".to_string(),
                            );
                        }
                        if manifest.branding.office_address.trim().is_empty() {
                            errors.push(
                                "'pdfTemplate.branding.officeAddress' is required".to_string(),
                            );
                        }
                        if manifest.branding.receipt_title.trim().is_empty() {
                            errors.push(
                                "'pdfTemplate.branding.receiptTitle' is required".to_string(),
                            );
                        }

                        let logo_b64_opt = container
                            .get("logoBase64")
                            .or_else(|| container.get("logo_base64"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                        let decoded_logo = match logo_b64_opt.as_deref() {
                            Some(raw_b64) => match crate::billing_actions::decode_base64_bytes(raw_b64) {
                                Ok(bytes) => Some(bytes),
                                Err(err) => {
                                    errors.push(format!("Invalid 'pdfTemplate.logoBase64': {err}"));
                                    None
                                }
                            },
                            None => None,
                        };
                        if errors.is_empty() || decoded_logo.is_some() || logo_b64_opt.is_none() {
                            match BranchReceiptTemplate::from_manifest_and_logo(
                                manifest.clone(),
                                decoded_logo.as_deref(),
                            ) {
                                Ok(tpl) => {
                                    let mut doc = json!({
                                        "key": "pdf-template",
                                        "sanghBranch": tenant_name,
                                        "manifest": manifest,
                                    });
                                    if let Some(raw_b64) = logo_b64_opt {
                                        doc["logoBase64"] = Value::String(raw_b64);
                                    }
                                    validated_pdf_template = Some((tpl, doc));
                                }
                                Err(err) => {
                                    errors.push(format!("Invalid 'pdfTemplate': {err}"));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // 4. Required BillingRuleResource payloads
    let mut validated_rules: Vec<Value> = Vec::new();
    match body.billing_rules {
        None | Some(Value::Null) => {
            errors.push("'billingRules' is required and must be a non-empty array".to_string());
        }
        Some(Value::Array(items)) => {
            if items.is_empty() {
                errors.push("'billingRules' cannot be empty".to_string());
            } else {
                for (i, item) in items.into_iter().enumerate() {
                    let mut inner = unwrap_inner_content_value(item);
                    let Some(obj) = inner.as_object_mut() else {
                        errors.push(format!("'billingRules[{i}]' must be a JSON object"));
                        continue;
                    };
                    let has_identity = ["name", "title", "code", "resourceType"]
                        .iter()
                        .any(|k| {
                            obj.get(*k)
                                .and_then(Value::as_str)
                                .is_some_and(|s| !s.trim().is_empty())
                        });
                    if !has_identity {
                        errors.push(format!(
                            "'billingRules[{i}]' must contain a non-empty name, title, code, or resourceType"
                        ));
                        continue;
                    }
                    if !tenant_name.is_empty() {
                        obj.insert("sanghBranch".to_string(), json!(tenant_name));
                        obj.insert("sthaniyaBranch".to_string(), json!(tenant_name));
                    }
                    validated_rules.push(inner);
                }
            }
        }
        Some(_) => {
            errors.push("'billingRules' must be a non-empty array".to_string());
        }
    }

    // 5. Required PermissionResource policies (must include ACTIVE Admin policy)
    let mut validated_policies: Vec<RolePermissionPolicy> = Vec::new();
    match body.permissions {
        None | Some(Value::Null) => {
            errors.push("'permissions' is required (role permission policy or array of policies)".to_string());
        }
        Some(raw_perms) => {
            let perm_list = match raw_perms {
                Value::Array(arr) => arr,
                obj @ Value::Object(_) => vec![obj],
                _ => {
                    errors.push("'permissions' must be a JSON object or array".to_string());
                    Vec::new()
                }
            };
            if perm_list.is_empty() {
                errors.push("'permissions' cannot be empty".to_string());
            } else {
                let mut seen_roles: HashSet<String> = HashSet::new();
                let mut has_active_admin = false;
                for (i, item) in perm_list.into_iter().enumerate() {
                    let unwrapped = unwrap_inner_content_value(item);
                    match serde_json::from_value::<RolePermissionPolicy>(unwrapped) {
                        Err(e) => {
                            errors.push(format!("'permissions[{i}]' is invalid: {e}"));
                        }
                        Ok(mut pol) => {
                            if !tenant_slug.is_empty() {
                                pol.tenant_id = tenant_slug.clone();
                            }
                            if let Err(err) = normalize_and_validate_policy(&mut pol) {
                                errors.push(format!(
                                    "'permissions[{i}]' validation failed: {}",
                                    err.join("; ")
                                ));
                                continue;
                            }
                            let role_l = pol.role.trim().to_ascii_lowercase();
                            if !seen_roles.insert(role_l.clone()) {
                                errors.push(format!(
                                    "Duplicate role '{}' in 'permissions'",
                                    pol.role
                                ));
                                continue;
                            }
                            if role_l == "admin" && pol.status.eq_ignore_ascii_case("ACTIVE") {
                                has_active_admin = true;
                            }
                            validated_policies.push(pol);
                        }
                    }
                }
                if !has_active_admin {
                    errors.push(
                        "'permissions' must include an ACTIVE PermissionResource policy for role 'Admin'"
                            .to_string(),
                    );
                }
            }
        }
    }

    // 6. Required SettingResource (including unique non-empty sanghCode)
    let mut validated_setting: Option<(String, Value)> = None;
    match body.settings {
        None | Some(Value::Null) => {
            errors.push("'settings' is required to onboard a new tenant".to_string());
        }
        Some(raw_setting) => {
            let mut setting_inner = unwrap_inner_content_value(raw_setting);
            if !setting_inner.is_object() {
                errors.push("'settings' must be a JSON object".to_string());
            } else if narayani_core::setting_has_explicit_empty_sangh_code(&setting_inner)
                && body.sangh_code.as_deref().is_none_or(|s| s.trim().is_empty())
            {
                errors.push("'settings.sanghCode' cannot be null or empty".to_string());
            } else {
                let resolved_code = crate::settings::extract_sangh_code_from_value(&setting_inner)
                    .or_else(|| extract_trimmed_str_opt(body.sangh_code.as_deref()));
                match resolved_code {
                    None => {
                        errors.push(
                            "'settings.sanghCode' (or top-level 'sanghCode') is required and must be unique per tenant"
                                .to_string(),
                        );
                    }
                    Some(code) => {
                        if let Some(obj) = setting_inner.as_object_mut() {
                            obj.entry("schemaVersion".to_string()).or_insert(json!(1));
                            obj.insert("sanghCode".to_string(), Value::String(code.clone()));
                            if !tenant_name.is_empty() {
                                obj.insert(
                                    "sanghBranch".to_string(),
                                    Value::String(tenant_name.clone()),
                                );
                                let integrations = obj
                                    .entry("integrations".to_string())
                                    .or_insert_with(|| json!({}));
                                if let Some(int_map) = integrations.as_object_mut() {
                                    let tqms = int_map
                                        .entry("tqms".to_string())
                                        .or_insert_with(|| json!({}));
                                    if let Some(tqms_map) = tqms.as_object_mut() {
                                        tqms_map.insert(
                                            "SanghBranch".to_string(),
                                            Value::String(tenant_name.clone()),
                                        );
                                    }
                                }
                            }
                        }
                        validated_setting = Some((code, setting_inner));
                    }
                }
            }
        }
    }

    // 7. Optional branches validation (enforce billingEntityIds & code rules if provided)
    let mut validated_branches: Vec<Value> = Vec::new();
    if let Some(branches) = body.branches {
        let mut batch_codes: HashSet<String> = HashSet::new();
        let mut batch_names: HashSet<String> = HashSet::new();
        for (i, item) in branches.into_iter().enumerate() {
            let mut inner = unwrap_inner_content_value(item);
            if let Err(msg) = narayani_core::validate_branch_resource_payload(&inner) {
                errors.push(format!("'branches[{i}]': {msg}"));
                continue;
            }
            if let Some(code) = narayani_core::extract_branch_code(&inner) {
                if !batch_codes.insert(code.to_ascii_lowercase()) {
                    errors.push(format!("Duplicate branch code '{code}' in 'branches'"));
                    continue;
                }
            }
            if let Some(name) = narayani_core::extract_branch_name(&inner) {
                if !batch_names.insert(name.to_ascii_lowercase()) {
                    errors.push(format!("Duplicate branch name '{name}' in 'branches'"));
                    continue;
                }
            }
            if let Some(obj) = inner.as_object_mut() {
                if !tenant_name.is_empty() {
                    obj.insert("sanghBranch".to_string(), Value::String(tenant_name.clone()));
                }
            }
            validated_branches.push(inner);
        }
    }

    if !errors.is_empty() {
        return HttpResponse::BadRequest().json(json!({
            "success": false,
            "error": "VALIDATION_ERROR",
            "message": errors.join("; "),
            "errors": errors,
        }));
    }

    let (pdf_template, pdf_setting_doc) = validated_pdf_template.expect("validated above");
    let (sangh_code, setting_inner) = validated_setting.expect("validated above");

    // Pre-write conflict checks (sanghCode across all SettingResource, admin email in tenant, branches in tenant)
    let setting_candidate = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::SettingResource),
        inner_content: Some(setting_inner),
        external_content: None,
        sangh_branch: Some(tenant_name.clone()),
    };
    let existing_settings = match s_data
        .db
        .read_all_resource(ResourceName::SettingResource)
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "message": format!("Failed reading SettingResource: {err}")
            }));
        }
    };
    if let Some(conflict) = narayani_core::find_setting_sangh_code_conflict(
        &setting_candidate,
        None,
        existing_settings.iter(),
    ) {
        return HttpResponse::Conflict().json(json!({
            "success": false,
            "error": "CONFLICT",
            "message": conflict.to_string(),
            "existingId": conflict.existing_id,
            "sanghCode": conflict.sangh_code,
        }));
    }

    let mut admin_inner = json!({
        "name": admin_name,
        "email": admin_email,
        "password": admin_password,
        "role": "Admin",
        "status": "ACTIVE",
        "sanghBranch": tenant_name,
        "SanghBranch": tenant_name,
    });
    if let Some(bid) = extract_trimmed_str_opt(admin_input.branch_id.as_deref()) {
        admin_inner["branchId"] = Value::String(bid);
    }
    let admin_candidate = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::UserResource),
        inner_content: Some(admin_inner.clone()),
        external_content: None,
        sangh_branch: Some(tenant_name.clone()),
    };

    let existing_users = match s_data.db.read_all_resource(ResourceName::UserResource).await {
        Ok(rows) => rows,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "message": format!("Failed reading UserResource: {err}")
            }));
        }
    };
    if let Some(conflict) = narayani_core::find_user_email_conflict(
        &admin_candidate,
        None,
        existing_users.iter(),
    ) {
        return HttpResponse::Conflict().json(json!({
            "success": false,
            "error": "CONFLICT",
            "message": conflict.to_string(),
            "existingId": conflict.existing_id,
        }));
    }

    if !validated_branches.is_empty() {
        let existing_branches = match s_data.db.read_all_resource(ResourceName::BranchResource).await {
            Ok(rows) => rows,
            Err(err) => {
                return HttpResponse::InternalServerError().json(json!({
                    "success": false,
                    "message": format!("Failed reading BranchResource: {err}")
                }));
            }
        };
        for b_inner in &validated_branches {
            let b_cand = DatabaseResource {
                id: None,
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(b_inner.clone()),
                external_content: None,
                sangh_branch: Some(tenant_name.clone()),
            };
            if let Some(conflict) = narayani_core::find_branch_resource_conflict(
                &b_cand,
                None,
                existing_branches.iter(),
            ) {
                return HttpResponse::Conflict().json(json!({
                    "success": false,
                    "error": "CONFLICT",
                    "message": conflict.to_string(),
                    "existingId": conflict.existing_id,
                    "matchedCode": conflict.matched_code,
                    "matchedName": conflict.matched_name,
                }));
            }
        }
    }

    // Check role policy duplicates for the tenant before writes
    for pol in &validated_policies {
        if let Ok(Some(existing_pol)) =
            find_role_policy_in_db(&s_data.db, &tenant_slug, &pol.role).await
        {
            return HttpResponse::Conflict().json(json!({
                "success": false,
                "error": "CONFLICT",
                "message": format!(
                    "PermissionResource policy already exists for tenant '{}' role '{}' (id {:?})",
                    tenant_slug, pol.role, existing_pol.id
                ),
            }));
        }
    }

    // All validation & conflict checks passed -> persist everything
    let setting_id = match s_data
        .db
        .create_resource(ResourceName::SettingResource, &setting_candidate)
        .await
    {
        Ok(id) => id,
        Err(err) => {
            let status = if err.is_conflict() {
                actix_web::http::StatusCode::CONFLICT
            } else {
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
            };
            return HttpResponse::build(status).json(json!({
                "success": false,
                "message": format!("Failed creating SettingResource: {err}")
            }));
        }
    };
    {
        let mut cache = s_data.cache.write().await;
        cache.write(
            ResourceName::SettingResource,
            setting_id,
            DatabaseResource {
                id: Some(setting_id),
                ..setting_candidate
            },
        );
    }

    let pdf_setting_res = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::SettingResource),
        inner_content: Some(pdf_setting_doc),
        external_content: None,
        sangh_branch: Some(tenant_name.clone()),
    };
    let pdf_setting_id = match s_data
        .db
        .create_resource(ResourceName::SettingResource, &pdf_setting_res)
        .await
    {
        Ok(id) => id,
        Err(err) => {
            return HttpResponse::InternalServerError().json(json!({
                "success": false,
                "message": format!("Failed creating PDF template SettingResource: {err}")
            }));
        }
    };
    {
        let mut cache = s_data.cache.write().await;
        cache.write(
            ResourceName::SettingResource,
            pdf_setting_id,
            DatabaseResource {
                id: Some(pdf_setting_id),
                ..pdf_setting_res
            },
        );
    }
    if let Err(err) = crate::billing_actions::register_branch_pdf_template(pdf_template) {
        return HttpResponse::InternalServerError().json(json!({
            "success": false,
            "message": format!("Failed registering PDF template: {err}")
        }));
    }

    let mut billing_entity_ids = Vec::new();
    for mut be_raw in body.billing_entities.unwrap_or_default() {
        let mut be_inner = unwrap_inner_content_value(std::mem::replace(&mut be_raw, Value::Null));
        if let Some(obj) = be_inner.as_object_mut() {
            obj.insert("sanghBranch".to_string(), Value::String(tenant_name.clone()));
        }
        let be_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillingEntityResource),
            inner_content: Some(be_inner),
            external_content: None,
            sangh_branch: Some(tenant_name.clone()),
        };
        if let Ok(id) = s_data
            .db
            .create_resource(ResourceName::BillingEntityResource, &be_res)
            .await
        {
            s_data.cache.write().await.write(
                ResourceName::BillingEntityResource,
                id,
                DatabaseResource {
                    id: Some(id),
                    ..be_res
                },
            );
            billing_entity_ids.push(id);
        }
    }

    let mut branch_ids = Vec::new();
    for b_inner in validated_branches {
        let b_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(b_inner),
            external_content: None,
            sangh_branch: Some(tenant_name.clone()),
        };
        match s_data
            .db
            .create_resource(ResourceName::BranchResource, &b_res)
            .await
        {
            Ok(id) => {
                s_data.cache.write().await.write(
                    ResourceName::BranchResource,
                    id,
                    DatabaseResource {
                        id: Some(id),
                        ..b_res
                    },
                );
                branch_ids.push(id);
            }
            Err(err) => {
                return HttpResponse::InternalServerError().json(json!({
                    "success": false,
                    "message": format!("Failed creating BranchResource: {err}")
                }));
            }
        }
    }
    if admin_inner.get("branchId").is_none() {
        if let Some(first_branch_id) = branch_ids.first() {
            admin_inner["branchId"] = Value::String(first_branch_id.to_string());
        }
    }

    let mut billing_rule_ids = Vec::with_capacity(validated_rules.len());
    for rule_inner in validated_rules {
        let rule_res = DatabaseResource {
            id: None,
            resource_name: Some(ResourceName::BillingRuleResource),
            inner_content: Some(rule_inner),
            external_content: None,
            sangh_branch: Some(tenant_name.clone()),
        };
        match s_data
            .db
            .create_resource(ResourceName::BillingRuleResource, &rule_res)
            .await
        {
            Ok(id) => {
                s_data.cache.write().await.write(
                    ResourceName::BillingRuleResource,
                    id,
                    DatabaseResource {
                        id: Some(id),
                        ..rule_res
                    },
                );
                billing_rule_ids.push(id);
            }
            Err(err) => {
                return HttpResponse::InternalServerError().json(json!({
                    "success": false,
                    "message": format!("Failed creating BillingRuleResource: {err}")
                }));
            }
        }
    }

    let mut permission_policy_ids = Vec::with_capacity(validated_policies.len());
    for pol in validated_policies {
        let draft = RolePermissionResource {
            id: None,
            resource_name: ResourceName::PermissionResource,
            inner_content: pol.clone(),
            external_content: None,
        };
        let mut db_res = draft.to_database_resource();
        db_res.sangh_branch = Some(tenant_name.clone());
        match s_data
            .db
            .create_resource(ResourceName::PermissionResource, &db_res)
            .await
        {
            Ok(id) => {
                let stored_policy = RolePermissionResource {
                    id: Some(id),
                    ..draft
                };
                s_data.cache.write().await.upsert_role_policy(stored_policy);
                permission_policy_ids.push(id);
            }
            Err(err) => {
                return HttpResponse::InternalServerError().json(json!({
                    "success": false,
                    "message": format!("Failed creating PermissionResource policy: {err}")
                }));
            }
        }
    }

    let final_admin_res = DatabaseResource {
        id: None,
        resource_name: Some(ResourceName::UserResource),
        inner_content: Some(admin_inner.clone()),
        external_content: None,
        sangh_branch: Some(tenant_name.clone()),
    };
    let admin_user_id = match s_data
        .db
        .create_resource(ResourceName::UserResource, &final_admin_res)
        .await
    {
        Ok(id) => id,
        Err(err) => {
            let status = if err.is_conflict() {
                actix_web::http::StatusCode::CONFLICT
            } else {
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
            };
            return HttpResponse::build(status).json(json!({
                "success": false,
                "message": format!("Failed creating Tenant Admin UserResource: {err}")
            }));
        }
    };
    {
        let mut cache = s_data.cache.write().await;
        cache.write(
            ResourceName::UserResource,
            admin_user_id,
            DatabaseResource {
                id: Some(admin_user_id),
                ..final_admin_res
            },
        );
    }

    let admin_user_permission = crate::access::ensure_permission_in_db_for_user(
        &s_data.db,
        admin_user_id,
        &admin_inner,
        Some(tenant_name.clone()),
    )
    .await
    .ok();
    let admin_user_permission_id = admin_user_permission.as_ref().and_then(|p| p.id);
    if let Some(perm) = admin_user_permission {
        s_data
            .cache
            .write()
            .await
            .upsert_legacy_permission_for_user(admin_user_id, perm.to_database_resource());
    }

    crate::audit::record_http_audit_async(crate::audit::HttpAuditEvent {
        req: Some(&req),
        category: crate::audit::AuditCategory::AccessControl,
        action: crate::audit::AuditAction::Create,
        status_code: actix_web::http::StatusCode::CREATED.as_u16(),
        started_at: Some(started_at),
        resource_name: Some("UserResource".to_string()),
        resource_id: Some(admin_user_id.to_string()),
        summary: format!(
            "Created Tenant Admin '{}' for tenant '{}' (sanghCode={})",
            admin_email, tenant_name, sangh_code
        ),
        branch_override: Some(tenant_name.clone()),
        ..Default::default()
    });

    HttpResponse::Created().json(json!({
        "success": true,
        "tenant": tenant_name,
        "tenantSlug": tenant_slug,
        "sanghCode": sangh_code,
        "pdfTemplateRegistered": true,
        "adminUser": {
            "id": admin_user_id,
            "name": admin_name,
            "email": admin_email,
            "role": "Admin",
            "sanghBranch": tenant_name,
        },
        "ids": {
            "adminUserId": admin_user_id,
            "adminUserPermissionId": admin_user_permission_id,
            "settingId": setting_id,
            "pdfTemplateSettingId": pdf_setting_id,
            "billingRuleIds": billing_rule_ids,
            "permissionPolicyIds": permission_policy_ids,
            "billingEntityIds": billing_entity_ids,
            "branchIds": branch_ids,
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::AppSettings;
    use tokio::sync::Mutex;

    static SETUP_ENV_LOCK: Mutex<()> = Mutex::const_new(());

    #[tokio::test]
    async fn test_parse_setup_args_and_env_fallbacks() {
        let _guard = SETUP_ENV_LOCK.lock().await;

        // Help flag returns Ok(None)
        let help_args = vec!["v1".to_string(), "--setup-tenant".to_string(), "--help".to_string()];
        assert_eq!(parse_setup_args(&help_args[1..]).unwrap(), None);

        // Missing --tenant returns error when TENANT_NAME is unset
        std::env::remove_var("TENANT_NAME");
        let missing = vec!["--setup-tenant".to_string()];
        assert!(parse_setup_args(&missing).is_err());

        // Minimal valid --tenant uses clean defaults
        let min_args = vec![
            "--setup-tenant".to_string(),
            "--tenant".to_string(),
            "Pokhara Sangh".to_string(),
        ];
        let min_cfg = parse_setup_args(&min_args).unwrap().unwrap();
        assert_eq!(min_cfg.tenant_name, "Pokhara Sangh");
        assert_eq!(min_cfg.admin_email, "admin@pokhara-sangh.local");
        assert_eq!(min_cfg.admin_password, "Admin@123");
        assert_eq!(min_cfg.admin_name, "Pokhara Sangh Admin");
        assert_eq!(min_cfg.entity_name, "Pokhara Sangh");
        assert_eq!(min_cfg.main_branch_code, "MAIN");
        assert_eq!(min_cfg.esewa_branch_code, "ESEWA");
        assert!(!min_cfg.vat_enabled);
        assert_eq!(min_cfg.vat_rate, 13.0);
        assert!(!min_cfg.skip_vehicle_categories);
        assert!(!min_cfg.dry_run);

        // Full explicit flags override env and defaults
        let full_args = vec![
            "--setup-tenant".to_string(),
            "--tenant=Chitwan Branch".to_string(),
            "--admin-email".to_string(),
            "boss@chitwan.org".to_string(),
            "--admin-password".to_string(),
            "StrongPass99".to_string(),
            "--admin-name".to_string(),
            "Chitwan Lead".to_string(),
            "--fiscal-year".to_string(),
            "2083/2084".to_string(),
            "--vat-enabled".to_string(),
            "true".to_string(),
            "--vat-rate=13.5".to_string(),
            "--skip-vehicle-categories".to_string(),
            "--dry-run".to_string(),
        ];
        let full_cfg = parse_setup_args(&full_args).unwrap().unwrap();
        assert_eq!(full_cfg.tenant_name, "Chitwan Branch");
        assert_eq!(full_cfg.admin_email, "boss@chitwan.org");
        assert_eq!(full_cfg.fiscal_year, "2083/84");
        assert!(full_cfg.vat_enabled);
        assert_eq!(full_cfg.vat_rate, 13.5);
        assert!(full_cfg.skip_vehicle_categories);
        assert!(full_cfg.dry_run);
    }

    #[tokio::test]
    async fn test_built_in_templates_branch_collisions_and_dry_run() {
        let _guard = SETUP_ENV_LOCK.lock().await;
        let args = vec![
            "--setup-tenant".to_string(),
            "--tenant".to_string(),
            "Narayani Test Sangh".to_string(),
            "--fiscal-year".to_string(),
            "2083/84".to_string(),
            "--dry-run".to_string(),
        ];
        let cfg = parse_setup_args(&args).unwrap().unwrap();

        // 1. Unified SettingResource parses cleanly into AppSettings
        let setting_val = build_default_setting_inner(
            &cfg,
            10,
            101,
            201,
            202,
            203,
            "2026-12-10T00:00:00Z",
        );
        let parsed = AppSettings::from_inner_value(&setting_val);
        assert_eq!(parsed.schema_version, 1);
        assert_eq!(parsed.billing.vat.rate, 13.0);
        assert!(!parsed.billing.vat.enabled);
        assert_eq!(parsed.billing.vat.billing_entity_ids, vec!["10"]);
        assert!(parsed.billing.arrears.monthly_paid.enabled);
        assert_eq!(
            parsed.billing.arrears.monthly_paid.fee_head_id.as_deref(),
            Some("101")
        );
        assert_eq!(
            parsed.billing.arrears.monthly_paid.billing_rule_id.as_deref(),
            Some("201")
        );
        assert_eq!(
            parsed.billing.arrears.paid_expired.billing_rule_id.as_deref(),
            Some("202")
        );
        assert_eq!(
            parsed.integrations.tqms.sangh_branch.as_deref(),
            Some("Narayani Test Sangh")
        );
        assert_eq!(parsed.notifications.sms.templates.len(), 3);
        assert!(parsed.vehicle_management.displaced_tagging.enabled);

        // 2. Fiscal year management setting structure
        let fy_mgmt = build_fiscal_year_management_inner(&cfg);
        assert_eq!(fy_mgmt["key"], "fiscal-year-management");
        assert_eq!(fy_mgmt["fiscalYears"].as_array().unwrap().len(), 3);
        assert_eq!(fy_mgmt["fiscalYears"][1]["code"], "2083/84");
        assert_eq!(fy_mgmt["fiscalYears"][1]["isCurrent"], true);

        // 3. Collision-free branch code/name selection for second tenant
        let existing_branches = vec![DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::BranchResource),
            inner_content: Some(json!({
                "code": "MAIN",
                "name": "Main Branch",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".to_string()),
        }];
        let (alt_code, alt_name) = pick_unique_branch_code_and_name(
            "MAIN",
            "Main Branch",
            "Narayani Test Sangh",
            &existing_branches,
        );
        assert_ne!(alt_code.to_ascii_lowercase(), "main");
        assert_ne!(alt_name.to_ascii_lowercase(), "main branch");
        assert!(alt_code.ends_with("-MAIN"));
        assert!(alt_name.contains("Narayani Test Sangh"));

        // 4. Role policies validate cleanly and dry-run report contains preview
        let policies = build_tenant_role_policies(&cfg, 1, 2, 5);
        assert_eq!(policies.len(), 3);
        assert_eq!(policies[0].role, "Admin");
        assert_eq!(policies[1].role, "Cashier");
        assert_eq!(policies[1].branch_ids, vec![1, 2]);
        assert_eq!(policies[2].role, "Viewer");

        let report = build_dry_run_report(&cfg);
        assert!(report.success);
        assert!(report.dry_run);
        assert_eq!(report.tenant_slug, "narayani-test-sangh");
        assert!(report.preview.is_some());
    }

    #[actix_web::test]
    async fn test_create_tenant_admin_route_validation_conflict_and_pdf_registration() {
        use actix_web::{http::StatusCode, test as actix_test, App};
        use narayani_pdf_pubsub::{BranchPdfRenderer, PdfRenderJob, PdfRenderer};

        let db_state = crate::access::test_helpers::MockDbState::default();
        let (s_data, db_guard) =
            crate::access::test_helpers::create_mock_server_data_with_state(db_state).await;

        let app = actix_test::init_service(
            App::new().app_data(s_data.clone()).service(
                web::scope("/api/v1/platform")
                    .wrap(crate::middleware::AuthMiddleware::with_role(
                        crate::roles::Roles::SuperAdmin,
                    ))
                    .route("/tenants/admin", web::post().to(create_tenant_admin_handler)),
            ),
        )
        .await;

        let super_tok = crate::auth::create_jwt_with_tenant_context(
            "super@narayani.test",
            &crate::roles::Roles::SuperAdmin,
            Some(99),
            Some("SuperAdmin".to_string()),
            None,
            None,
        )
        .unwrap();
        let admin_tok = crate::auth::create_jwt_with_tenant_context(
            "admin@lb.test",
            &crate::roles::Roles::Admin,
            Some(2),
            Some("Admin".to_string()),
            Some("Loadboard sthaniya".to_string()),
            Some("Loadboard sthaniya".to_string()),
        )
        .unwrap();

        let valid_payload = |tenant: &str, code: &str, email: &str| {
            json!({
                "tenantName": tenant,
                "admin": {
                    "name": "Tenant Lead",
                    "email": email,
                    "password": "StrongPassword123!"
                },
                "pdfTemplate": {
                    "manifest": {
                        "branchName": tenant,
                        "branchSlug": normalize_tenant_id(tenant),
                        "layout": "narayani_a4_landscape_v1",
                        "branding": {
                            "organizationName": format!("{tenant} Transport Sangh"),
                            "officeAddress": "Pokhara-9, Prithvi Chowk",
                            "regionalOfficeText": "Central Office",
                            "organizationPurpose": "Transport Billing",
                            "receiptTitle": "Payment Receipt",
                            "defaultBranchCode": "PKR-MAIN",
                            "defaultBranchName": "Main Counter",
                            "contactBranches": [{ "name": "Pokhara", "phones": "061-555555" }]
                        }
                    }
                },
                "billingRules": [
                    {
                        "code": "FEE-01",
                        "name": "Sadahitkosh Sulka",
                        "status": "ACTIVE",
                        "resourceType": "BILLING_RULE",
                        "amount": 2000.0
                    }
                ],
                "permissions": [
                    default_admin_policy(&normalize_tenant_id(tenant), None),
                    default_viewer_policy(&normalize_tenant_id(tenant), None)
                ],
                "settings": {
                    "schemaVersion": 1,
                    "sanghCode": code,
                    "billing": { "vat": { "enabled": false, "rate": 13.0 } }
                },
                "branches": [
                    {
                        "code": "M1",
                        "name": "Main Branch",
                        "status": "ACTIVE",
                        "billingEntityIds": [1]
                    }
                ]
            })
        };

        // 1. Non-SuperAdmin caller gets 403 Forbidden
        let forbidden_err = actix_test::try_call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/admin")
                .insert_header(("Authorization", format!("Bearer {admin_tok}")))
                .set_json(valid_payload("Pokhara Sangh", "PKR", "admin@pokhara.test"))
                .to_request(),
        )
        .await
        .err()
        .expect("expected 403 forbidden for non-SuperAdmin");
        assert_eq!(
            forbidden_err.as_response_error().status_code(),
            StatusCode::FORBIDDEN
        );

        // 2. Missing each required component -> 400 Bad Request and zero DB rows created
        let base = valid_payload("Pokhara Sangh", "PKR", "admin@pokhara.test");
        for missing_key in ["pdfTemplate", "billingRules", "permissions", "settings"] {
            let mut bad = base.clone();
            bad.as_object_mut().unwrap().remove(missing_key);
            let resp = actix_test::call_service(
                &app,
                actix_test::TestRequest::post()
                    .uri("/api/v1/platform/tenants/admin")
                    .insert_header(("Authorization", format!("Bearer {super_tok}")))
                    .set_json(bad)
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "missing '{missing_key}' must return 400"
            );
        }
        // Invalid base64 JPEG -> 400
        let mut bad_logo = base.clone();
        bad_logo["pdfTemplate"]["logoBase64"] = json!("bm90LWEtanBlZw=="); // "not-a-jpeg"
        let resp_bad_logo = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/admin")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(bad_logo)
                .to_request(),
        )
        .await;
        assert_eq!(resp_bad_logo.status(), StatusCode::BAD_REQUEST);
        assert!(db_guard.lock().await.tables.is_empty());

        // 3. Valid request -> 201 Created, creates all resources, registers PDF template
        let resp_ok = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/admin")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(base)
                .to_request(),
        )
        .await;
        assert_eq!(resp_ok.status(), StatusCode::CREATED);
        let ok_body: Value = actix_test::read_body_json(resp_ok).await;
        assert_eq!(ok_body["success"], true);
        assert_eq!(ok_body["sanghCode"], "PKR");
        assert_eq!(ok_body["pdfTemplateRegistered"], true);
        assert_eq!(ok_body["adminUser"]["email"], "admin@pokhara.test");

        // Registered template is immediately live for PDF rendering
        assert!(
            crate::billing_actions::resolve_registered_pdf_template_for_branch("Pokhara Sangh")
                .is_some()
        );
        let renderer = BranchPdfRenderer::new_shared(
            crate::billing_actions::get_pdf_template_registry().clone(),
        );
        let job = PdfRenderJob {
            job_id: "job-pkr-1".to_string(),
            bill_id: 1,
            billing_id: "BILL-1".to_string(),
            lodbod_payment_reference_id: "LB-1".to_string(),
            esewa_transaction_id: "ESW-1".to_string(),
            vehicle_id: "501".to_string(),
            vehicle_number: "GA-1-KHA-501".to_string(),
            sangh_branch: Some("Pokhara Sangh".to_string()),
            receipt_number: "M1.1".to_string(),
            paid_amount: "2000.00".to_string(),
            currency: "NPR".to_string(),
            processed_at: "2026-12-01T10:00:00Z".to_string(),
            bill_payload: json!({
                "billingType": "MEMBERSHIP",
                "fiscalYear": "2083/84",
                "billingDate": "2026-12-01",
                "total": 2000.0,
                "items": [{ "title": "Sadahitkosh", "amount": 2000.0 }]
            }),
        };
        let rendered = renderer.render(&job).expect("render for Pokhara Sangh");
        assert!(rendered.bytes.starts_with(b"%PDF-1.4\n"));

        // Hydrating from cache picks up the persisted SettingResource PDF template doc
        let hydrated_count = {
            let cache = s_data.cache.read().await;
            crate::billing_actions::hydrate_branch_pdf_templates_from_cache(&cache)
        };
        assert!(hydrated_count >= 1);

        // 4. Duplicate sanghCode across tenants -> 409 Conflict
        let resp_dup_code = actix_test::call_service(
            &app,
            actix_test::TestRequest::post()
                .uri("/api/v1/platform/tenants/admin")
                .insert_header(("Authorization", format!("Bearer {super_tok}")))
                .set_json(valid_payload("Butwal Sangh", "pkr", "admin@butwal.test"))
                .to_request(),
        )
        .await;
        assert_eq!(resp_dup_code.status(), StatusCode::CONFLICT);
    }
}
