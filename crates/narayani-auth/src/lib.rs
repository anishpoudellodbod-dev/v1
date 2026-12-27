pub mod jwt;
pub mod legacy;
pub mod password;
pub mod policy;

pub use jwt::{
    create_jwt_with_context, create_jwt_with_role, create_jwt_with_role_and_user_id,
    create_jwt_with_tenant_and_routes, create_jwt_with_tenant_context,
    create_jwt_with_tenant_routes_and_branch, evict_user_from_verified_jwt_cache, verify_jwt,
    verify_jwt_arc, Claims, LoginCredentials, LoginResponse, RevokedTokenStore,
};
pub use password::{
    constant_time_eq_str, generate_reset_token, hash_password_pbkdf2, hash_reset_token,
    verify_password,
};
pub use legacy::{
    extract_permission_user_id, extract_sangh_branch, normalize_optional_branch,
    parse_role_from_inner, AllowedRule, AllowedScope, CreatePermissionRequest, PermissionError,
    PermissionInnerContent, PermissionResource, ScopeId, UpdatePermissionRequest,
};
pub use policy::{
    action, action_catalog, canonical_resource_name, catalog_entry_for, default_admin_policy,
    default_cashier_policy, default_operator_policy, default_user_policy, default_viewer_policy,
    effective_branch_scope_for_role, effective_requires_audit, evaluate_effective_policy_denial,
    evaluate_policy_denial, extract_branch_id_from_value, is_allowed, is_known_action_token,
    is_role_permission_payload, is_super_admin_role, is_system_immutable_blocked,
    is_user_permission_override_payload, is_valid_action_for_resource, normalize_action_token,
    normalize_and_validate_policy, normalize_and_validate_user_override, normalize_tenant_id,
    requires_audit, resolve_catalog_resource_name, resolve_effective_policy,
    synthesize_safe_role_baseline, BranchScope, EffectivePermissionPolicy, PolicyDenialCode,
    PolicyDenialDetail, ResourceActionCatalogEntry, RolePermissionPolicy, RolePermissionResource,
    UserPermissionOverride, UserPermissionOverrideResource, ACTION_CATALOG, EFFECTIVE_SCOPE_TYPE,
    PERMISSION_SCHEMA_VERSION, PLATFORM_SUPER_ADMIN_ROLE, SUPPORTED_BRANCH_SCOPES,
    USER_OVERRIDE_SCOPE_TYPE,
};
