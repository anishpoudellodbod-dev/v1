use crate::dashboard::*;
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_core::extract_sangh_branch_from_resource;
use narayani_date::{Date, FiscalYearDateRange};
use narayani_storage::Cache;
use narayani_vehicle_history::{
    apply_latest_vehicle_number_to_resource, VehicleHistoryLatestNumberIndex,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DashboardMembers {
    pub fiscal_year: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fiscal_year_range: Option<FiscalYearDateRange>,
    pub total_users: Vec<DatabaseResource>,
    pub total_active_users: Vec<DatabaseResource>,
    pub new_users: Vec<DatabaseResource>,
    pub displaced_users: Vec<DatabaseResource>,
    pub inactive_year: Vec<DatabaseResource>,
    pub total_inactive_users: Vec<DatabaseResource>,
    pub date: Date,
}

/// Computes the concrete vehicle/member lists corresponding to every bucket in `DashBoardStatistics`
/// for the requested (or dynamically resolved active) fiscal year or custom Nepali BS/AD date range.
pub fn compute_members_with_query(
    query: &DashboardQuery,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
) -> DashboardMembers {
    compute_members_with_query_and_tenant(
        query,
        cache,
        db_vehicles,
        current_date,
        &TenantContext::SuperAdmin,
    )
}

pub fn compute_members_with_query_and_tenant(
    query: &DashboardQuery,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
    tenant: &TenantContext,
) -> DashboardMembers {
    let mut buckets =
        compute_member_buckets_with_tenant(query, cache, db_vehicles, current_date, tenant);
    let histories: Vec<&DatabaseResource> = cache
        .read_all(ResourceName::VehicleHistoryResource)
        .unwrap_or_default()
        .into_iter()
        .filter(|h| match extract_sangh_branch_from_resource(h) {
            Some(branch) => tenant.allows_branch(Some(&branch)),
            None => true,
        })
        .collect();
    if !histories.is_empty() {
        let latest_index = VehicleHistoryLatestNumberIndex::build(histories);
        for bucket in [
            &mut buckets.total_users,
            &mut buckets.total_active_users,
            &mut buckets.new_users,
            &mut buckets.displaced_users,
            &mut buckets.inactive_year,
            &mut buckets.total_inactive_users,
        ] {
            for res in bucket.iter_mut() {
                apply_latest_vehicle_number_to_resource(res, &latest_index);
            }
        }
    }
    DashboardMembers {
        fiscal_year: buckets.fiscal_year,
        fiscal_year_range: buckets.fiscal_year_range,
        total_users: buckets.total_users,
        total_active_users: buckets.total_active_users,
        new_users: buckets.new_users,
        displaced_users: buckets.displaced_users,
        inactive_year: buckets.inactive_year,
        total_inactive_users: buckets.total_inactive_users,
        date: buckets.date,
    }
}

pub fn compute_members(
    fiscal_year: Option<&str>,
    cache: &Cache,
    db_vehicles: &[DatabaseResource],
    current_date: Date,
) -> DashboardMembers {
    let query = DashboardQuery {
        fiscal_year: fiscal_year.map(str::to_string),
        ..Default::default()
    };
    compute_members_with_query(&query, cache, db_vehicles, current_date)
}
