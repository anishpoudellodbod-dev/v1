pub mod bill;
pub mod category;
pub mod normalize;
pub mod resource;
pub mod roles;
pub mod sms_types;
pub mod tenant;

pub use bill::{
    extract_bill_total_amount, extract_bill_vehicle, extract_bill_vehicle_type, is_bill_ignored,
    is_vehicle_blacklisted, resolve_bill_status, BillStatusInfo,
};
pub use category::{CanonicalCategory, VehicleCategoryLookup};
pub use normalize::{
    ascii_digits_cow, extract_string_or_int, is_valid_nepal_mobile_phone, natural_cmp,
    normalize_ascii_digits, normalize_key, normalize_key_cow, normalize_key_into,
    normalize_vehicle_alnum_upper, normalize_vehicle_alnum_upper_cow,
    normalize_vehicle_alnum_upper_into, normalize_vehicle_number, normalize_vehicle_number_cow,
    normalize_vehicle_number_into, normalize_vehicle_search, normalize_vehicle_search_cow,
    normalize_vehicle_search_into,
};
pub use resource::{
    extract_branch_code, extract_branch_name, extract_setting_sangh_code, extract_user_email,
    extract_vehicle_category_name, find_branch_resource_conflict, find_setting_sangh_code_conflict,
    find_user_email_conflict, find_vehicle_category_name_conflict,
    setting_has_explicit_empty_sangh_code, validate_branch_resource_payload, BranchConflict,
    DatabaseResource, ResourceName, SettingSanghCodeConflict, UserEmailConflict,
    VehicleCategoryConflict,
};
pub use roles::{RoleMask, Roles};
pub use sms_types::{extract_template_placeholders, SettingSmsTemplate, SmsType};
pub use tenant::{
    extract_direct_sangh_branch_from_value, extract_owner_sangh_branch_from_value,
    extract_owner_sangh_branches_from_value, extract_sangh_branch_from_resource,
    extract_sangh_branch_from_value, extract_sangh_branch_slugs, extract_sangh_branches_from_value,
    extract_user_sthaniya_branches, is_all_branches_token, normalize_tenant_slug,
    primary_sangh_branch, resolve_tenant_header_pair, sangh_branch_list_matches,
    sangh_branch_token_matches, set_sangh_branch_on_value,
    set_single_sangh_branch_on_vehicle_value, split_sangh_branches,
    sync_vehicle_sangh_branch_from_owners, value_has_all_branches, ALL_BRANCHES_SENTINEL,
    TenantContext,
};
