use narayani_auth::{is_super_admin_role, Claims};
use narayani_core::{
    extract_sangh_branch_from_resource, normalize_key, sangh_branch_list_matches,
    DatabaseResource, Roles,
};
use narayani_storage::{ProjectedReceipt, ReportIndex};
use serde_json::Value;

#[derive(Debug, Clone, Default)]
pub struct CallerBranchContext {
    pub is_admin: bool,
    pub is_super_admin: bool,
    pub all_branches: bool,
    pub tenant_sangh_branch: Option<String>,
    pub assigned_branch_id: Option<String>,
    pub assigned_branch_name: Option<String>,
    pub assigned_branch_lower: Option<String>,
    pub allowed_branch_ids: Vec<String>,
    pub allowed_branch_names_lower: Vec<String>,
    pub policy_branch_scope: Option<String>,
}

pub fn resolve_caller_branch_context(
    claims: Option<&Claims>,
    users: &[DatabaseResource],
    index: &ReportIndex,
) -> CallerBranchContext {
    let Some(claims) = claims else {
        return CallerBranchContext::default();
    };
    let is_super_admin =
        claims.is_super_admin() || is_super_admin_role(&claims.effective_role_name());
    if is_super_admin {
        return CallerBranchContext {
            is_admin: true,
            is_super_admin: true,
            all_branches: true,
            ..Default::default()
        };
    }

    let matched_user = users.iter().find(|u| {
        if let Some(uid) = claims.user_id {
            if u.id == Some(uid) {
                return true;
            }
        }
        u.inner_content.as_ref().is_some_and(|inner| {
            inner
                .get("email")
                .or_else(|| inner.get("username"))
                .and_then(Value::as_str)
                .is_some_and(|e| e.trim().eq_ignore_ascii_case(claims.sub.trim()))
        })
    });

    let all_branches = claims.has_all_branches()
        || matched_user.is_some_and(|u| narayani_core::extract_user_sthaniya_branches(u).1);

    let tenant_sangh_branch = if all_branches {
        None
    } else {
        claims.effective_sangh_branch().map(String::from).or_else(|| {
            matched_user.and_then(|u| {
                let (branches, _) = narayani_core::extract_user_sthaniya_branches(u);
                (!branches.is_empty())
                    .then(|| branches.join(", "))
                    .or_else(|| extract_sangh_branch_from_resource(u))
            })
        })
    };

    if claims.role == Roles::Admin {
        return CallerBranchContext {
            is_admin: true,
            is_super_admin: false,
            all_branches,
            tenant_sangh_branch: if all_branches {
                None
            } else {
                tenant_sangh_branch.filter(|s| !s.trim().is_empty())
            },
            ..Default::default()
        };
    }

    let mut branch_id: Option<String> = None;
    let mut branch_name: Option<String> = None;

    if let Some(user_res) = matched_user {
        if let Some(inner) = user_res.inner_content.as_ref() {
            branch_id = narayani_core::extract_string_or_int(inner.get("branchId"))
                .or_else(|| narayani_core::extract_string_or_int(inner.get("branch_id")))
                .or_else(|| narayani_core::extract_string_or_int(inner.get("BranchId")))
                .or_else(|| {
                    inner
                        .get("branch")
                        .and_then(|b| narayani_core::extract_string_or_int(b.get("id")))
                });
            branch_name = inner
                .get("branchName")
                .or_else(|| inner.get("branch_name"))
                .or_else(|| inner.get("BranchName"))
                .or_else(|| inner.get("branch").and_then(|b| b.get("name")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from);

            if branch_name.is_none() {
                if let Some(ref bid) = branch_id {
                    if let Some(bdef) = index.branches_by_id.get(bid.as_str()) {
                        branch_name = Some(bdef.name.clone());
                    }
                }
            }
        }
    }

    if branch_id.is_none() {
        if let Some(claim_bid) = claims
            .branch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            branch_id = Some(claim_bid.to_string());
            if branch_name.is_none() {
                if let Some(bdef) = index.branches_by_id.get(claim_bid) {
                    branch_name = Some(bdef.name.clone());
                }
            }
        }
    }

    let branch_lower = branch_name.as_deref().map(normalize_key).filter(|s| !s.is_empty());

    CallerBranchContext {
        is_admin: false,
        is_super_admin: false,
        all_branches,
        tenant_sangh_branch: if all_branches {
            None
        } else {
            tenant_sangh_branch.filter(|s| !s.trim().is_empty())
        },
        assigned_branch_id: branch_id,
        assigned_branch_name: branch_name,
        assigned_branch_lower: branch_lower,
        allowed_branch_ids: Vec::new(),
        allowed_branch_names_lower: Vec::new(),
        policy_branch_scope: None,
    }
}

impl CallerBranchContext {
    pub fn effective_branch_lower(&self, requested_branch: Option<&str>) -> Option<String> {
        if !self.is_admin
            && !matches!(
                self.policy_branch_scope.as_deref(),
                Some("ALL_BRANCHES" | "SPECIFIC_BRANCHES")
            )
        {
            return Some(
                self.assigned_branch_lower
                    .clone()
                    .unwrap_or_else(|| "__unassigned_branch__".to_string()),
            );
        }
        let req = requested_branch.map(str::trim).unwrap_or("");
        if req.is_empty() || req.eq_ignore_ascii_case("all") {
            None
        } else {
            Some(normalize_key(req))
        }
    }

    pub fn effective_branch_display(&self, requested_branch: Option<&str>) -> Option<String> {
        if !self.is_admin
            && !matches!(
                self.policy_branch_scope.as_deref(),
                Some("ALL_BRANCHES" | "SPECIFIC_BRANCHES")
            )
        {
            return self.assigned_branch_name.clone();
        }
        let req = requested_branch.map(str::trim).unwrap_or("");
        if req.is_empty() || req.eq_ignore_ascii_case("all") {
            None
        } else {
            Some(req.to_string())
        }
    }

    pub fn matches_receipt(&self, r: &ProjectedReceipt, effective_lower: Option<&str>) -> bool {
        if !self.is_super_admin && !self.all_branches {
            if let Some(allowed_tenant) = self.tenant_sangh_branch.as_deref() {
                let receipt_tenant = if !r.sangh_branch.trim().is_empty() {
                    r.sangh_branch.as_str()
                } else {
                    r.branch_name.as_str()
                };
                if !sangh_branch_list_matches(allowed_tenant, receipt_tenant) {
                    return false;
                }
            } else if self.is_admin || !r.sangh_branch.trim().is_empty() {
                return false;
            }
        }
        if !self.is_super_admin && !self.allowed_branch_ids.is_empty() {
            let policy_match = self.allowed_branch_ids.iter().any(|bid| {
                (!r.branch_id.is_empty() && r.branch_id.eq_ignore_ascii_case(bid.trim()))
                    || (!r.branch_name_lower.is_empty() && r.branch_name_lower == normalize_key(bid))
            }) || self.allowed_branch_names_lower.iter().any(|bn| {
                !r.branch_name_lower.is_empty() && r.branch_name_lower == bn.as_str()
            });
            if !policy_match {
                return false;
            }
        }
        if !self.is_admin {
            if self.policy_branch_scope.as_deref() == Some("ALL_BRANCHES") {
                let Some(target) = effective_lower else {
                    return true;
                };
                return r.branch_name_lower == target
                    || (!r.branch_id.is_empty() && r.branch_id.eq_ignore_ascii_case(target));
            }
            if self.policy_branch_scope.as_deref() == Some("SPECIFIC_BRANCHES")
                && !self.allowed_branch_ids.is_empty()
            {
                let Some(target) = effective_lower else {
                    return true;
                };
                return r.branch_name_lower == target
                    || (!r.branch_id.is_empty() && r.branch_id.eq_ignore_ascii_case(target));
            }
            let name_match = self
                .assigned_branch_lower
                .as_deref()
                .is_some_and(|bl| !bl.is_empty() && r.branch_name_lower == bl);
            let id_match = self
                .assigned_branch_id
                .as_deref()
                .is_some_and(|bid| !bid.is_empty() && r.branch_id == bid);
            return name_match || id_match;
        }
        let Some(target) = effective_lower else {
            return true;
        };
        if r.branch_name_lower == target || (!r.branch_id.is_empty() && r.branch_id.eq_ignore_ascii_case(target)) {
            return true;
        }
        false
    }
}
