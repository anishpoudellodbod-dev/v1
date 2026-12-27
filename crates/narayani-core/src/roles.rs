use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Roles {
    User,
    Admin,
    Operator,
    SuperAdmin,
}

/// Compact `Copy` bitmask for fast middleware role matching without `Vec<Roles>` allocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct RoleMask(u8);

impl RoleMask {
    pub const EMPTY: Self = Self(0);
    pub const USER: Self = Self(1 << 0);
    pub const ADMIN: Self = Self(1 << 1);
    pub const OPERATOR: Self = Self(1 << 2);
    pub const SUPER_ADMIN: Self = Self(1 << 3);
    pub const ADMIN_OR_ABOVE: Self = Self(Self::ADMIN.0 | Self::SUPER_ADMIN.0);
    pub const ALL: Self = Self(0b1111);

    #[inline]
    pub const fn from_role(role: &Roles) -> Self {
        match role {
            Roles::User => Self::USER,
            Roles::Admin => Self::ADMIN,
            Roles::Operator => Self::OPERATOR,
            Roles::SuperAdmin => Self::SUPER_ADMIN,
        }
    }

    #[inline]
    pub fn from_role_name(name: &str) -> Self {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("User") {
            Self::USER
        } else if trimmed.eq_ignore_ascii_case("Admin") {
            Self::ADMIN
        } else if trimmed.eq_ignore_ascii_case("Operator") {
            Self::OPERATOR
        } else if trimmed.eq_ignore_ascii_case("SuperAdmin") {
            Self::SUPER_ADMIN
        } else {
            Self::EMPTY
        }
    }

    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn bits(self) -> u8 {
        self.0
    }
}

impl std::ops::BitOr for RoleMask {
    type Output = Self;
    #[inline]
    fn bitor(self, rhs: Self) -> Self::Output {
        Self(self.0 | rhs.0)
    }
}

#[cold]
#[inline(never)]
fn panic_unknown_role(s: &str) -> ! {
    panic!("Unknown role: {}", s)
}

impl From<std::string::String> for Roles {
    fn from(s: std::string::String) -> Self {
        match s.as_str() {
            "User" => Roles::User,
            "Admin" => Roles::Admin,
            "Operator" => Roles::Operator,
            "SuperAdmin" => Roles::SuperAdmin,
            _ => panic_unknown_role(&s),
        }
    }
}

impl From<Roles> for std::string::String {
    fn from(role: Roles) -> Self {
        role.as_str().to_string()
    }
}

//Read jwt secret from environment variable based on role
impl Roles {
    #[inline]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Roles::User => "User",
            Roles::Admin => "Admin",
            Roles::Operator => "Operator",
            Roles::SuperAdmin => "SuperAdmin",
        }
    }

    #[inline]
    pub const fn mask(&self) -> RoleMask {
        RoleMask::from_role(self)
    }

    pub fn jwt_secret(&self) -> String {
        match self {
            Roles::User => std::env::var("JWT_USER_SECRET").expect("JWT_USER_SECRET must be set"),
            Roles::Admin => {
                std::env::var("JWT_ADMIN_SECRET").expect("JWT_ADMIN_SECRET must be set")
            }
            Roles::Operator => {
                std::env::var("JWT_OPERATOR_SECRET").expect("JWT_OPERATOR_SECRET must be set")
            }
            Roles::SuperAdmin => std::env::var("JWT_SUPER_ADMIN_SECRET")
                .expect("JWT_SUPER_ADMIN_SECRET must be set"),
        }
    }

    #[inline]
    pub const fn is_super_admin(&self) -> bool {
        matches!(self, Roles::SuperAdmin)
    }

    #[inline]
    pub const fn is_admin_or_above(&self) -> bool {
        matches!(self, Roles::Admin | Roles::SuperAdmin)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_MUTEX: Mutex<()> = Mutex::new(());

    fn lock_env() -> std::sync::MutexGuard<'static, ()> {
        ENV_MUTEX.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn test_roles_from_string_valid() {
        assert_eq!(Roles::from("User".to_string()), Roles::User);
        assert_eq!(Roles::from("Admin".to_string()), Roles::Admin);
        assert_eq!(Roles::from("Operator".to_string()), Roles::Operator);
        assert_eq!(Roles::from("SuperAdmin".to_string()), Roles::SuperAdmin);
    }

    #[test]
    #[should_panic(expected = "Unknown role: Unknown")]
    fn test_roles_from_string_invalid_panics() {
        let _ = Roles::from("Unknown".to_string());
    }

    #[test]
    #[should_panic(expected = "Unknown role: ")]
    fn test_roles_from_string_empty_panics() {
        let _ = Roles::from("".to_string());
    }

    #[test]
    #[should_panic(expected = "Unknown role: user")]
    fn test_roles_from_string_case_sensitive_panics() {
        let _ = Roles::from("user".to_string());
    }

    #[test]
    fn test_roles_into_string() {
        let s_user: String = Roles::User.into();
        assert_eq!(s_user, "User");

        let s_admin: String = Roles::Admin.into();
        assert_eq!(s_admin, "Admin");

        let s_operator: String = Roles::Operator.into();
        assert_eq!(s_operator, "Operator");

        let s_super_admin: String = Roles::SuperAdmin.into();
        assert_eq!(s_super_admin, "SuperAdmin");
    }

    #[test]
    fn test_roles_jwt_secret_success() {
        let _lock = lock_env();
        std::env::set_var("JWT_USER_SECRET", "user_secret_123");
        std::env::set_var("JWT_ADMIN_SECRET", "admin_secret_456");
        std::env::set_var("JWT_OPERATOR_SECRET", "operator_secret_789");
        std::env::set_var("JWT_SUPER_ADMIN_SECRET", "super_admin_secret_999");

        assert_eq!(Roles::User.jwt_secret(), "user_secret_123");
        assert_eq!(Roles::Admin.jwt_secret(), "admin_secret_456");
        assert_eq!(Roles::Operator.jwt_secret(), "operator_secret_789");
        assert_eq!(Roles::SuperAdmin.jwt_secret(), "super_admin_secret_999");
    }

    #[test]
    #[should_panic(expected = "JWT_USER_SECRET must be set")]
    fn test_roles_jwt_secret_user_missing_panics() {
        let _lock = lock_env();
        std::env::remove_var("JWT_USER_SECRET");
        let _ = Roles::User.jwt_secret();
    }

    #[test]
    #[should_panic(expected = "JWT_ADMIN_SECRET must be set")]
    fn test_roles_jwt_secret_admin_missing_panics() {
        let _lock = lock_env();
        std::env::remove_var("JWT_ADMIN_SECRET");
        let _ = Roles::Admin.jwt_secret();
    }

    #[test]
    #[should_panic(expected = "JWT_OPERATOR_SECRET must be set")]
    fn test_roles_jwt_secret_operator_missing_panics() {
        let _lock = lock_env();
        std::env::remove_var("JWT_OPERATOR_SECRET");
        let _ = Roles::Operator.jwt_secret();
    }

    #[test]
    #[should_panic(expected = "JWT_SUPER_ADMIN_SECRET must be set")]
    fn test_roles_jwt_secret_super_admin_missing_panics() {
        let _lock = lock_env();
        std::env::remove_var("JWT_SUPER_ADMIN_SECRET");
        let _ = Roles::SuperAdmin.jwt_secret();
    }

    #[test]
    fn test_roles_serde_roundtrip() {
        for role in [Roles::User, Roles::Admin, Roles::Operator, Roles::SuperAdmin] {
            let serialized = serde_json::to_string(&role).expect("serialization failed");
            let deserialized: Roles = serde_json::from_str(&serialized).expect("deserialization failed");
            assert_eq!(role, deserialized);
        }
    }

    #[test]
    fn test_roles_clone_and_equality() {
        let role = Roles::Admin;
        let role_clone = role.clone();
        assert_eq!(role, role_clone);
        assert_ne!(Roles::Admin, Roles::User);
        assert_ne!(Roles::Admin, Roles::Operator);
        assert_ne!(Roles::SuperAdmin, Roles::Admin);
        assert!(Roles::SuperAdmin.is_super_admin());
        assert!(!Roles::Admin.is_super_admin());
        assert!(Roles::SuperAdmin.is_admin_or_above());
        assert!(Roles::Admin.is_admin_or_above());
        assert!(!Roles::Operator.is_admin_or_above());
    }

    #[test]
    fn test_role_mask_matching() {
        let mask = RoleMask::ADMIN | RoleMask::OPERATOR;
        assert!(mask.contains(RoleMask::ADMIN));
        assert!(mask.intersects(Roles::Operator.mask()));
        assert!(!mask.intersects(Roles::User.mask()));
        assert!(RoleMask::ADMIN_OR_ABOVE.contains(RoleMask::from_role_name("admin")));
        assert!(!RoleMask::ADMIN_OR_ABOVE.contains(RoleMask::from_role_name("User")));
        assert!(RoleMask::from_role_name("unknown").is_empty());
    }
}
