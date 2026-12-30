pub mod common;
pub mod export;
pub mod fee_head_wise;
pub mod filter_options;
pub mod income;
pub mod mahasang;
pub mod member_transactions;
pub mod rbac;
pub mod vehicle_category;

pub use common::{DateBasis, DateRangeFilter, PaginationMeta};
pub use export::{export_report_bytes, ExportError, ExportFormat, ExportOutput};
pub use rbac::{resolve_caller_branch_context, CallerBranchContext};

#[cfg(test)]
mod tests {
    use super::*;
    use narayani_auth::Claims;
    use narayani_core::{DatabaseResource, ResourceName, Roles};
    use narayani_date::FiscalYearConfig;
    use narayani_settings::AppSettings;
    use narayani_storage::ReportIndex;
    use narayani_vehicle_history::VehicleAliasMap;
    use serde_json::json;

    fn sample_fixture() -> (
        ReportIndex,
        VehicleAliasMap,
        Vec<DatabaseResource>,
        Vec<DatabaseResource>,
        Vec<DatabaseResource>,
        AppSettings,
    ) {
        let branches = vec![
            DatabaseResource {
                id: Some(1),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({ "id": "1", "name": "Main Branch", "BranchCode": "MAIN" })),
                external_content: None,
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(3),
                resource_name: Some(ResourceName::BranchResource),
                inner_content: Some(json!({ "id": "3", "name": "चितवन", "BranchCode": "CIT" })),
                external_content: None,
                sangh_branch: None,
            },
        ];
        let users = vec![DatabaseResource {
            id: Some(7),
            resource_name: Some(ResourceName::UserResource),
            inner_content: Some(json!({
                "id": "7",
                "name": "Chitwan Staff",
                "email": "chitwan@test.com",
                "branchId": "3",
                "branchName": null
            })),
            external_content: None,
            sangh_branch: None,
        }];
        let rules = vec![
            DatabaseResource {
                id: Some(10),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "116",
                    "feeHead": "सदस्यता शुल्क",
                    "fiscalYear": "2082/2083",
                    "displayOrder": 1
                })),
                external_content: None,
                sangh_branch: None,
            },
            DatabaseResource {
                id: Some(11),
                resource_name: Some(ResourceName::BillingRuleResource),
                inner_content: Some(json!({
                    "resourceType": "FEE_HEAD",
                    "feeHeadId": "99",
                    "feeHead": "Unused Head",
                    "fiscalYear": "2082/2083",
                    "displayOrder": 2
                })),
                external_content: None,
                sangh_branch: None,
            },
        ];
        let cats = vec![DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleCategoryResource),
            inner_content: Some(json!({ "category": "ट्रक", "vehicle_types": ["10 pangree"] })),
            external_content: None,
            sangh_branch: None,
        }];
        let vehicles = vec![DatabaseResource {
            id: Some(50),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-CURR",
                "VehicleNumber": "Province-3-01-23-KHA-5555",
                "VehicleType": "10 pangree",
                "previousVehicleIds": ["V-OLD"],
                "previousVehicleNumbers": ["Na-1-KA-1111"],
                "Owners": [{ "Name": "Ram", "Phone": "9800000001" }]
            })),
            external_content: None,
            sangh_branch: None,
        }];
        let members = vec![DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::MemberResource),
            inner_content: Some(json!({
                "vehicleId": "V-CURR",
                "vehicleNumber": "Province-3-01-23-KHA-5555",
                "memberNumber": "MEM-001"
            })),
            external_content: None,
            sangh_branch: None,
        }];
        let bills = vec![
            // Bill 1: Live-DB null status & Lodbod null billingType, Chitwan branch, previous vehicle alias!
            DatabaseResource {
                id: Some(201),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "paidAt": "2026-11-10T10:00:00Z",
                    "billingDate": "2026-11-10",
                    "periodStart": "2026-11-10",
                    "periodEnd": "2026-12-10",
                    "status": null,
                    "billingType": null,
                    "branch": { "id": "3", "name": "चितवन", "BranchCode": "CIT" },
                    "vehicle": { "id": "V-OLD", "vehicleNumber": "Na-1-KA-1111", "vehicleType": "10 pangree" },
                    "customerName": "=cmd|evil",
                    "fiscalYear": "2082/2083",
                    "total": 2500,
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 2000 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
            // Bill 2: Main Branch GENERAL bill
            DatabaseResource {
                id: Some(202),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "paidAt": "2026-11-12T10:00:00Z",
                    "billingDate": "2026-11-12",
                    "periodStart": "2026-11-12",
                    "periodEnd": "2026-12-12",
                    "status": "PAID",
                    "billingType": "GENERAL",
                    "branch": { "id": "1", "name": "Main Branch", "BranchCode": "MAIN" },
                    "vehicle": { "id": "V-OTHER", "vehicleNumber": "BA-01-KHA-9999", "vehicleType": "" },
                    "fiscalYear": "2082/2083",
                    "total": 500,
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 500 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
            // Bill 3: CANCELLED bill (should contribute 0 to monetary sums)
            DatabaseResource {
                id: Some(203),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "paidAt": "2026-11-15T10:00:00Z",
                    "billingDate": "2026-11-15",
                    "periodStart": "2026-11-15",
                    "periodEnd": "2026-12-15",
                    "status": "CANCELLED",
                    "billingType": "MEMBERSHIP",
                    "branch": { "id": "3", "name": "चितवन", "BranchCode": "CIT" },
                    "vehicle": { "id": "V-CURR", "vehicleNumber": "Province-3-01-23-KHA-5555", "vehicleType": "10 pangree" },
                    "fiscalYear": "2082/2083",
                    "total": 9999,
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 9999 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
        ];

        let mut fy = FiscalYearConfig::from_settings(&[]);
        let mut idx = ReportIndex::new();
        for b in &bills {
            idx.upsert_bill(b, &mut fy);
        }
        idx.rebuild_dimensions(
            branches.iter(),
            users.iter(),
            rules.iter(),
            cats.iter(),
            &fy,
        );
        let aliases = VehicleAliasMap::build(vehicles.iter(), std::iter::empty());
        let settings = AppSettings::default();
        (idx, aliases, users, vehicles, members, settings)
    }

    #[test]
    fn rbac_locks_non_admin_using_branch_id_join_and_handles_invalid_dates() {
        let (idx, aliases, users, vehicles, _members, settings) = sample_fixture();
        let staff_claims = Claims {
            sub: "chitwan@test.com".into(),
            exp: 9999999999,
            iat: 1000,
            role: Roles::Operator,
            user_id: Some(7),
            jti: None,
            role_name: Some("Staff".into()),
            tenant_id: None,
            sangh_branch: None,
            allowed_routes: None,
            branch_id: None,
        };
        let caller = resolve_caller_branch_context(Some(&staff_claims), &users, &idx);
        assert!(!caller.is_admin);
        assert_eq!(caller.assigned_branch_name.as_deref(), Some("चितवन"));

        let fo = filter_options::compute_filter_options(
            &filter_options::FilterOptionsQuery {
                fiscal_year: Some("2082/83".into()),
                branch: Some("Main Branch".into()), // ignored by RBAC
                report_type: Some("mahasang".into()),
            },
            &caller,
            &idx,
            &users,
            &vehicles.iter().collect::<Vec<_>>(),
            &settings,
        );
        assert_eq!(fo.branches, vec!["चितवन".to_string()]);
        assert_eq!(fo.users, vec!["Chitwan Staff".to_string()]);

        // Income sees only Chitwan's non-cancelled bill (201) despite asking for Main Branch
        let inc = income::compute_income_report(
            &income::IncomeReportQuery {
                branch: Some("Main Branch".into()),
                ..Default::default()
            },
            &caller,
            &idx,
            &users,
        );
        assert_eq!(inc.summary.total_transactions, 1);
        assert_eq!(inc.summary.total_income, 2500.0);

        // Inverted date range returns 200-ready empty response
        let bad_date = income::compute_income_report(
            &income::IncomeReportQuery {
                date_from: Some("2026-12-01".into()),
                date_to: Some("2026-11-01".into()),
                ..Default::default()
            },
            &caller,
            &idx,
            &users,
        );
        assert_eq!(bad_date.pagination.total, 0);
        assert!(bad_date.rows.is_empty());
        assert_eq!(bad_date.summary.total_income, 0.0);

        // Fee head wise retains all active configured heads for the fiscal year constantly
        let admin_caller = CallerBranchContext {
            is_admin: true,
            is_super_admin: true,
            ..Default::default()
        };
        let fhw = fee_head_wise::compute_fee_head_wise_report(
            &fee_head_wise::FeeHeadWiseQuery {
                fiscal_year: Some("2082/83".into()),
                ..Default::default()
            },
            &admin_caller,
            &idx,
            &users,
        );
        assert_eq!(fhw.configured_fee_heads.len(), 2);
        assert_eq!(fhw.visible_fee_heads.len(), 2);
        assert_eq!(fhw.visible_fee_heads, fhw.configured_fee_heads);
        assert_eq!(fhw.visible_fee_heads[0].id, "116");
        assert_eq!(fhw.visible_fee_heads[1].id, "99");
        assert_eq!(fhw.all_totals.total, 3000.0);

        // Vehicle category resolves "10 pangree" -> "ट्रक" and "" -> "वर्ग उपलब्ध छैन"
        let vc = vehicle_category::compute_vehicle_category_report(
            &vehicle_category::VehicleCategoryQuery::default(),
            &admin_caller,
            &idx,
            &aliases,
        );
        assert_eq!(vc.rows.len(), 2);
        assert!(vc.rows.iter().any(|r| r.category == "ट्रक"));
        assert!(vc.rows.iter().any(|r| r.category == "वर्ग उपलब्ध छैन"));
    }

    #[test]
    fn mahasang_interval_aliases_member_extra_and_exports_work() {
        let (idx, aliases, users, vehicles, members, settings) = sample_fixture();
        let admin = CallerBranchContext {
            is_admin: true,
            is_super_admin: true,
            ..Default::default()
        };

        // Mahasang interval overlap: 2026-11-20..2026-11-25 overlaps periodEnd 2026-12-10
        let m_resp = mahasang::compute_mahasang_report(
            &mahasang::MahasangReportRequest {
                date_basis: Some("billingDate".into()),
                date_from: Some("2026-11-20".into()),
                date_to: Some("2026-11-25".into()),
                vehicle_types: Some(vec![]),
                ..Default::default()
            },
            &admin,
            &idx,
            &aliases,
            &settings,
        );
        // Excludes CANCELLED 203 by default; keeps PAID 201 and PAID 202
        assert_eq!(m_resp.summary.total_bills, 2);
        assert_eq!(m_resp.rows.len(), 2);
        assert_eq!(m_resp.summary.total_membership, 2500.0);
        assert_eq!(m_resp.summary.total_other, 500.0);
        let row201 = m_resp.rows.iter().find(|r| r.id == "201").unwrap();
        assert_eq!(row201.vehicle_number, "Province-3-01-23-KHA-5555");
        assert_eq!(row201.previous_vehicle_number, "Na-1-KA-1111");

        // Multiple bills on the same vehicle (old alias + current alias) collapse into one row with summed amounts
        let mut idx_multi = idx.clone();
        let mut fy_multi = FiscalYearConfig::from_settings(&[]);
        idx_multi.upsert_bill(
            &DatabaseResource {
                id: Some(204),
                resource_name: Some(ResourceName::BillResource),
                inner_content: Some(json!({
                    "paidAt": "2026-11-18T10:00:00Z",
                    "billingDate": "2026-11-18",
                    "periodStart": "2026-11-18",
                    "periodEnd": "2026-12-20",
                    "billingMonths": 2,
                    "status": "PAID",
                    "billingType": "GENERAL",
                    "branch": { "id": "3", "name": "चितवन", "BranchCode": "CIT" },
                    "vehicle": { "id": "V-CURR", "vehicleNumber": "Province-3-01-23-KHA-5555", "vehicleType": "10 pangree" },
                    "fiscalYear": "2082/2083",
                    "total": 400,
                    "items": [{ "feeHeadId": "116", "title": "सदस्यता शुल्क", "amount": 400 }]
                })),
                external_content: None,
                sangh_branch: None,
            },
            &mut fy_multi,
        );
        let m_dedup = mahasang::compute_mahasang_report(
            &mahasang::MahasangReportRequest {
                date_basis: Some("billingDate".into()),
                date_from: Some("2026-11-20".into()),
                date_to: Some("2026-11-25".into()),
                vehicle_types: Some(vec![]),
                ..Default::default()
            },
            &admin,
            &idx_multi,
            &aliases,
            &settings,
        );
        assert_eq!(m_dedup.summary.total_bills, 3);
        assert_eq!(m_dedup.rows.len(), 2);
        let merged_v = m_dedup
            .rows
            .iter()
            .find(|r| r.vehicle_number == "Province-3-01-23-KHA-5555")
            .unwrap();
        assert_eq!(merged_v.membership_income, 2500.0);
        assert_eq!(merged_v.other_income, 400.0);
        assert_eq!(merged_v.total, 2900.0);
        assert_eq!(merged_v.period_months, 0);
        assert_eq!(merged_v.period_end, "2026-12-20");
        assert_eq!(merged_v.owner_name, "Ram");

        // Member transactions extraAmount calculation (2500 total - 2000 items = 500 extra)
        let mt = member_transactions::compute_member_transactions(
            "Province-3-01-23-KHA-5555",
            &member_transactions::MemberTransactionsQuery::default(),
            &admin,
            &idx,
            &aliases,
            &members.iter().collect::<Vec<_>>(),
            &vehicles.iter().collect::<Vec<_>>(),
        );
        assert_eq!(mt.profile.member_number, "MEM-001");
        assert_eq!(mt.total_paid, 2500.0);
        assert_eq!(mt.total_extra, 500.0);

        // Exports: CSV formula sanitization + XLSX bytes + PDF 501
        let (exp_rows, m, o, g) = income::build_amdani_export_rows(
            &income::IncomeReportQuery::default(),
            &admin,
            &idx,
            &users,
        );
        let csv_out = export::export_income(ExportFormat::Csv, &exp_rows, m, o, g).unwrap();
        let csv_str = String::from_utf8(csv_out.bytes).unwrap();
        assert!(csv_str.contains("'=cmd|evil"));

        let xlsx_out = export::export_income(ExportFormat::Xlsx, &exp_rows, m, o, g).unwrap();
        assert!(xlsx_out.bytes.starts_with(b"PK"));

        let pdf_res = export::export_income(ExportFormat::Pdf, &exp_rows, m, o, g);
        assert!(matches!(pdf_res, Err(ExportError::PdfNotImplemented)));
    }

    #[test]
    fn member_number_lookup_supports_prefixed_keys_and_history_in_reports() {
        let (idx, aliases, _, mut vehicles, _, _) = sample_fixture();
        // Add a vehicle entry for our history-linked vehicle with no MemberResource
        vehicles.push(DatabaseResource {
            id: Some(77),
            resource_name: Some(ResourceName::VehicleResource),
            inner_content: Some(json!({
                "VehicleId": "V-CURR",
                "VehicleNumber": "Province-3-01-23-KHA-5555",
                "VehicleType": "Truck",
                "sanghBranch": "Loadboard sthaniya"
            })),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        });
        let mut chain = narayani_vehicle_history::VehicleHistoryChain::new("vh-1".to_string());
        let old_snap = json!({ "VehicleId": "V-OLD", "VehicleNumber": "Na-1-KA-1111" });
        let new_snap = json!({ "VehicleId": "V-CURR", "VehicleNumber": "Province-3-01-23-KHA-5555" });
        chain.prepend_node(
            narayani_vehicle_history::VehicleChangeType::VehicleNumberChange,
            Some(50),
            Some(&old_snap),
            Some(&new_snap),
            None,
            None,
        );
        let histories = vec![DatabaseResource {
            id: Some(1),
            resource_name: Some(ResourceName::VehicleHistoryResource),
            inner_content: Some(chain.to_json_value()),
            external_content: None,
            sangh_branch: Some("Loadboard sthaniya".into()),
        }];

        let mut assigns = std::collections::HashMap::new();
        assigns.insert(
            ("loadboard-sthaniya".to_string(), "vhist:vh-1".to_string()),
            "NYS-MAIN-12".to_string(),
        );
        assigns.insert(
            ("loadboard-sthaniya".to_string(), "vid:v-other".to_string()),
            "NYS-MAIN-99".to_string(),
        );
        assigns.insert(
            (
                "loadboard-sthaniya".to_string(),
                "plate:province30199ga1111".to_string(),
            ),
            "NYS-CIT-3".to_string(),
        );

        let admin = CallerBranchContext {
            is_super_admin: true,
            all_branches: true,
            is_admin: true,
            tenant_sangh_branch: Some("Loadboard sthaniya".to_string()),
            ..Default::default()
        };

        let hist_refs: Vec<&DatabaseResource> = histories.iter().collect();
        let veh_refs: Vec<&DatabaseResource> = vehicles.iter().collect();

        // History-keyed vhist:vh-1 resolves for current plate without MemberResource
        let mt = member_transactions::compute_member_transactions_with_context(
            "Province-3-01-23-KHA-5555",
            &member_transactions::MemberTransactionsQuery::default(),
            &admin,
            &idx,
            &aliases,
            &[],
            &veh_refs,
            None,
            &hist_refs,
            Some(&assigns),
            true,
        );
        assert_eq!(mt.profile.member_number, "NYS-MAIN-12");

        // Search returns memberNumber for history-linked vehicle
        let candidates = member_transactions::search_member_transactions_with_context(
            &member_transactions::MemberSearchQuery {
                q: Some("5555".to_string()),
            },
            &admin,
            &idx,
            &aliases,
            &[],
            &veh_refs,
            None,
            &hist_refs,
            Some(&assigns),
        );
        assert!(candidates
            .iter()
            .any(|c| c.member_number == "NYS-MAIN-12"));
    }

    #[test]
    fn test_paginated_fee_head_and_vehicle_category_preserve_filtered_totals() {
        let (idx, aliases, _, _, _, _) = sample_fixture();
        let admin = CallerBranchContext {
            is_super_admin: true,
            all_branches: true,
            is_admin: true,
            ..Default::default()
        };
        let inc_all = income::compute_income_report(
            &income::IncomeReportQuery::default(),
            &admin,
            &idx,
            &[],
        );
        let inc_oob = income::compute_income_report(
            &income::IncomeReportQuery {
                page: Some(99),
                page_size: Some(25),
                ..Default::default()
            },
            &admin,
            &idx,
            &[],
        );
        assert!(inc_oob.rows.is_empty());
        assert_eq!(inc_oob.summary.total_income, inc_all.summary.total_income);

        let fh_all = fee_head_wise::compute_fee_head_wise_all_rows_with_latest_plates(
            &fee_head_wise::FeeHeadWiseQuery::default(),
            &admin,
            &idx,
            &[],
            None,
        );
        let fh_page = fee_head_wise::compute_fee_head_wise_report_with_latest_plates(
            &fee_head_wise::FeeHeadWiseQuery {
                page: Some(1),
                page_size: Some(1),
                ..Default::default()
            },
            &admin,
            &idx,
            &[],
            None,
        );
        assert_eq!(fh_page.all_totals.total, fh_all.all_totals.total);
        assert!(fh_page.rows.len() <= 1);
        let fh_oob = fee_head_wise::compute_fee_head_wise_report_with_latest_plates(
            &fee_head_wise::FeeHeadWiseQuery {
                page: Some(99),
                page_size: Some(25),
                ..Default::default()
            },
            &admin,
            &idx,
            &[],
            None,
        );
        assert!(fh_oob.rows.is_empty());
        assert_eq!(fh_oob.all_totals.total, fh_all.all_totals.total);

        let vc_all = vehicle_category::compute_vehicle_category_report(
            &vehicle_category::VehicleCategoryQuery::default(),
            &admin,
            &idx,
            &aliases,
        );
        let vc_page = vehicle_category::compute_vehicle_category_report(
            &vehicle_category::VehicleCategoryQuery {
                page: Some(2),
                page_size: Some(25),
                ..Default::default()
            },
            &admin,
            &idx,
            &aliases,
        );
        assert_eq!(vc_page.pagination.page_size, 25);
        assert_eq!(vc_page.filtered_totals.total, vc_all.filtered_totals.total);
        assert!(vc_page.rows.is_empty());
    }

    #[test]
    fn perf_narayani_analytics_hot_paths() {
        let (idx, aliases, _, vehicles, _, _) = sample_fixture();
        let admin = CallerBranchContext {
            is_super_admin: true,
            all_branches: true,
            is_admin: true,
            ..Default::default()
        };
        let veh_refs: Vec<&DatabaseResource> = vehicles.iter().collect();
        let mut assigns = std::collections::HashMap::new();
        for i in 1..=100 {
            assigns.insert(
                ("loadboard-sthaniya".to_string(), format!("plate:ba1pa{}", 1000 + i)),
                format!("NYS-MAIN-{i}"),
            );
        }
        let iters = 1_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for _ in 0..iters {
            let inc = income::compute_income_report(
                &income::IncomeReportQuery::default(),
                &admin,
                &idx,
                &[],
            );
            sink += inc.rows.len();
            let mt = member_transactions::search_member_transactions_with_context(
                &member_transactions::MemberSearchQuery {
                    q: Some("100".to_string()),
                },
                &admin,
                &idx,
                &aliases,
                &[],
                &veh_refs,
                None,
                &[],
                Some(&assigns),
            );
            sink += mt.len();
        }
        let elapsed = t0.elapsed();
        assert!(sink > 0 || iters > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-analytics] reports_and_search iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }
}
