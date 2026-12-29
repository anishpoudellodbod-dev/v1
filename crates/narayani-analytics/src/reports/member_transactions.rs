use super::common::{
    is_receipt_cancelled_status, paginate, round2, scan_candidate_receipts, PaginationMeta,
};
use super::rbac::CallerBranchContext;
use narayani_core::{
    extract_sangh_branch_from_resource, extract_string_or_int, normalize_key, normalize_key_cow,
    normalize_tenant_slug, normalize_vehicle_number, normalize_vehicle_number_cow,
    normalize_vehicle_search, normalize_vehicle_search_cow, primary_sangh_branch,
    sangh_branch_list_matches, DatabaseResource,
};
use narayani_plate::canonical_normalized_key_stack;
use narayani_storage::{ProjectedReceipt, ReportIndex, VehicleReadIndex};
use narayani_vehicle_history::{
    extract_all_identifiers_from_history, extract_current_vehicle_number_field,
    pick_preferred_display_vehicle_number, VehicleAliasMap, VehicleHistoryLatestNumberIndex,
    VehicleSearchExpansion,
};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MemberSearchQuery {
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberSearchCandidate {
    pub id: String,
    pub vehicle_number: String,
    pub member_number: String,
    pub owner_name: String,
    pub phone: String,
    pub address: String,
    pub vehicle_type: String,
    pub branch_name: String,
    pub transaction_count: usize,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MemberTransactionsQuery {
    pub page: Option<usize>,
    pub page_size: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberComplianceDto {
    pub policy_number: String,
    pub insurance: String,
    pub check_pass: String,
    pub bluebook: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberProfileDto {
    pub vehicle_number: String,
    pub vehicle_id: String,
    pub member_number: String,
    pub billing_date: String,
    pub period_start: String,
    pub expiry_date: String,
    pub sawari_dhani_name: String,
    pub sanchalak_name: String,
    pub phone: String,
    pub address: String,
    pub vehicle_type: String,
    #[serde(default)]
    pub billing_category: String,
    #[serde(default)]
    pub tqms_vehicle_type: String,
    pub category: String,
    pub branch_name: String,
    pub last_printed_at: Option<String>,
    pub compliance: MemberComplianceDto,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberTransactionRow {
    pub receipt_id: String,
    pub receipt_number: String,
    #[serde(default)]
    pub vehicle_number: String,
    #[serde(default)]
    pub current_vehicle_number: String,
    #[serde(default)]
    pub vehicle_type: String,
    #[serde(default)]
    pub billing_category: String,
    #[serde(default)]
    pub tqms_vehicle_type: String,
    pub payment_date: String,
    pub billing_date: String,
    pub period_start: String,
    pub period_end: String,
    #[serde(default, rename = "validUntil")]
    pub valid_until: String,
    pub billing_months: i32,
    pub payment_method: String,
    pub branch_name: String,
    pub user_name: String,
    pub fiscal_year: String,
    pub status: String,
    pub note: String,
    pub items_sum: f64,
    pub extra_amount: f64,
    pub total_amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberTransactionsResponse {
    pub profile: MemberProfileDto,
    pub total_paid: f64,
    pub total_extra: f64,
    pub rows: Vec<MemberTransactionRow>,
    pub pagination: PaginationMeta,
}

fn s_opt(v: Option<&Value>) -> String {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("")
        .to_string()
}

fn bs_preferred_date(obj: Option<&Value>, keys: &[&str]) -> String {
    let Some(v) = obj else {
        return String::new();
    };
    for k in keys {
        if let Some(s) = v.get(*k).and_then(Value::as_str) {
            let t = s.trim();
            if !t.is_empty() {
                return t.to_string();
            }
        }
    }
    String::new()
}

fn extract_compliance(vehicle_inner: Option<&Value>) -> MemberComplianceDto {
    let Some(v) = vehicle_inner else {
        return MemberComplianceDto {
            policy_number: String::new(),
            insurance: String::new(),
            check_pass: String::new(),
            bluebook: String::new(),
        };
    };
    let comp = v.get("Compliance").or_else(|| v.get("compliance"));
    let ins = comp.and_then(|c| c.get("Insurance").or_else(|| c.get("insurance")));
    let cp = comp.and_then(|c| c.get("CheckPass").or_else(|| c.get("checkPass")));
    let bb = comp.and_then(|c| c.get("Bluebook").or_else(|| c.get("bluebook")));

    MemberComplianceDto {
        policy_number: bs_preferred_date(ins, &["PolicyNumber", "policyNumber"]),
        insurance: bs_preferred_date(
            ins,
            &["ExpiryBs", "expiryBs", "ExpiryAd", "expiryAd", "expiryDate"],
        ),
        check_pass: bs_preferred_date(
            cp,
            &["ExpiryBs", "expiryBs", "ExpiryAd", "expiryAd", "expiryDate"],
        ),
        bluebook: bs_preferred_date(
            bb,
            &["ExpiryBs", "expiryBs", "ExpiryAd", "expiryAd", "expiryDate"],
        ),
    }
}

fn extract_member_number_and_dates(
    m: &DatabaseResource,
) -> (Option<String>, Option<String>, String, String, String, String) {
    let Some(inner) = m.inner_content.as_ref() else {
        return (None, None, String::new(), String::new(), String::new(), String::new());
    };
    let vid = extract_string_or_int(inner.get("vehicleId"))
        .or_else(|| extract_string_or_int(inner.get("VehicleId")));
    let vnum = s_opt(
        inner
            .get("vehicleNumber")
            .or_else(|| inner.get("VehicleNumber")),
    );
    let norm = if vnum.is_empty() {
        None
    } else {
        normalize_vehicle_number(&vnum)
    };
    let member_no = extract_string_or_int(inner.get("memberNumber"))
        .or_else(|| extract_string_or_int(inner.get("memberNo")))
        .or_else(|| extract_string_or_int(inner.get("membershipNumber")))
        .unwrap_or_default();
    let bdate = s_opt(inner.get("billingDate"));
    let pstart = s_opt(inner.get("periodStart"));
    let exp = s_opt(
        inner
            .get("expiryDate")
            .or_else(|| inner.get("periodEnd"))
            .or_else(|| inner.get("validUntil")),
    );
    (vid, norm, member_no, bdate, pstart, exp)
}

fn push_unique_plate(plates: &mut Vec<String>, candidate: &str) {
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        return;
    }
    if !plates.iter().any(|existing| existing == trimmed) {
        plates.push(trimmed.to_string());
    }
}

pub fn search_member_transactions(
    query: &MemberSearchQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
) -> Vec<MemberSearchCandidate> {
    search_member_transactions_with_latest_plates(
        query, caller, index, aliases, members, vehicles, None, &[],
    )
}

#[derive(Default)]
struct TenantAssignBucket {
    by_vid: FxHashMap<String, Arc<str>>,
    by_plate_norm: FxHashMap<String, Arc<str>>,
    by_plate_canon: FxHashMap<String, Arc<str>>,
    by_db: FxHashMap<i32, Arc<str>>,
    by_raw_lower: FxHashMap<String, Arc<str>>,
}

impl TenantAssignBucket {
    #[inline]
    fn insert_norm_plate(&mut self, norm_or_raw: &str, m_no: &Arc<str>) {
        if let Some(n) = normalize_vehicle_number_cow(norm_or_raw) {
            if !self.by_plate_norm.contains_key(n.as_ref()) {
                self.by_plate_norm
                    .insert(n.into_owned(), Arc::clone(m_no));
            }
        }
        let mut stack_buf = [0u8; 32];
        if let Some(c) = canonical_normalized_key_stack(norm_or_raw, &mut stack_buf) {
            if !self.by_plate_canon.contains_key(c) {
                self.by_plate_canon
                    .insert(c.to_string(), Arc::clone(m_no));
            }
        }
    }

    #[inline]
    fn lookup(&self, db_id: Option<i32>, vids: &[&str], plates: &[&str]) -> Option<&str> {
        if let Some(id) = db_id.filter(|i| *i > 0) {
            if let Some(m) = self.by_db.get(&id) {
                return Some(m.as_ref());
            }
        }
        for &vid in vids {
            let vt = vid.trim();
            if vt.is_empty() {
                continue;
            }
            if vt.bytes().all(|b| !b.is_ascii_uppercase()) {
                if let Some(m) = self.by_vid.get(vt).or_else(|| self.by_raw_lower.get(vt)) {
                    return Some(m.as_ref());
                }
            } else {
                let key = vt.to_ascii_lowercase();
                if let Some(m) = self.by_vid.get(&key).or_else(|| self.by_raw_lower.get(&key)) {
                    return Some(m.as_ref());
                }
            }
        }
        let mut stack_buf = [0u8; 32];
        for &plate in plates {
            let pt = plate.trim();
            if pt.is_empty() {
                continue;
            }
            if let Some(n) = normalize_vehicle_number_cow(pt) {
                if let Some(m) = self
                    .by_plate_norm
                    .get(n.as_ref())
                    .or_else(|| self.by_plate_canon.get(n.as_ref()))
                {
                    return Some(m.as_ref());
                }
            }
            if let Some(c) = canonical_normalized_key_stack(pt, &mut stack_buf) {
                if let Some(m) = self
                    .by_plate_canon
                    .get(c)
                    .or_else(|| self.by_plate_norm.get(c))
                {
                    return Some(m.as_ref());
                }
            }
            if pt.bytes().all(|b| !b.is_ascii_uppercase()) {
                if let Some(m) = self.by_raw_lower.get(pt) {
                    return Some(m.as_ref());
                }
            } else {
                let lower = pt.to_ascii_lowercase();
                if let Some(m) = self.by_raw_lower.get(&lower) {
                    return Some(m.as_ref());
                }
            }
        }
        None
    }
}

pub struct AssignmentLookup {
    by_tenant: FxHashMap<String, TenantAssignBucket>,
    wildcard: TenantAssignBucket,
}

impl AssignmentLookup {
    fn build(
        assigns_opt: Option<&HashMap<(String, String), String>>,
        histories: &[&DatabaseResource],
    ) -> Option<Self> {
        let assigns = assigns_opt.filter(|a| !a.is_empty())?;
        let mut by_tenant: FxHashMap<String, TenantAssignBucket> = FxHashMap::default();
        let mut wildcard = TenantAssignBucket::default();
        let mut vhist_assigns: FxHashMap<String, Vec<(String, Arc<str>)>> = FxHashMap::default();

        for ((t_slug, v_key), m_no) in assigns {
            let m_trim = m_no.trim();
            if m_trim.is_empty() {
                continue;
            }
            let m_arc: Arc<str> = Arc::from(m_trim);
            let bucket = if t_slug.is_empty() {
                &mut wildcard
            } else {
                by_tenant.entry(t_slug.clone()).or_default()
            };
            let key_trim = v_key.trim();
            if let Some(uid) = key_trim
                .strip_prefix("vhist:")
                .or_else(|| key_trim.strip_prefix("VHIST:"))
            {
                let uid_lower = uid.trim().to_ascii_lowercase();
                if !uid_lower.is_empty() {
                    vhist_assigns
                        .entry(uid_lower)
                        .or_default()
                        .push((t_slug.clone(), Arc::clone(&m_arc)));
                }
            } else if let Some(vid) = key_trim
                .strip_prefix("vid:")
                .or_else(|| key_trim.strip_prefix("VID:"))
            {
                let vid_lower = vid.trim().to_ascii_lowercase();
                if !vid_lower.is_empty() {
                    bucket
                        .by_vid
                        .entry(vid_lower)
                        .or_insert_with(|| Arc::clone(&m_arc));
                }
            } else if let Some(plate) = key_trim
                .strip_prefix("plate:")
                .or_else(|| key_trim.strip_prefix("PLATE:"))
            {
                let pt = plate.trim();
                if !pt.is_empty() {
                    bucket
                        .by_raw_lower
                        .entry(pt.to_ascii_lowercase())
                        .or_insert_with(|| Arc::clone(&m_arc));
                    bucket.insert_norm_plate(pt, &m_arc);
                }
            } else if let Some(did) = key_trim
                .strip_prefix("db:")
                .or_else(|| key_trim.strip_prefix("DB:"))
            {
                if let Ok(id) = did.trim().parse::<i32>() {
                    bucket.by_db.entry(id).or_insert_with(|| Arc::clone(&m_arc));
                }
            } else if !key_trim.is_empty() {
                let lower = key_trim.to_ascii_lowercase();
                bucket
                    .by_vid
                    .entry(lower.clone())
                    .or_insert_with(|| Arc::clone(&m_arc));
                bucket
                    .by_raw_lower
                    .entry(lower)
                    .or_insert_with(|| Arc::clone(&m_arc));
                bucket.insert_norm_plate(key_trim, &m_arc);
            }
        }

        if !vhist_assigns.is_empty() {
            for h in histories {
                let Some(inner) = h.inner_content.as_ref() else {
                    continue;
                };
                let Some(uid) = inner
                    .get("vehicleUid")
                    .or_else(|| inner.get("vehicle_uid"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let Some(entries) = vhist_assigns.get(&uid.to_ascii_lowercase()) else {
                    continue;
                };
                let (h_db_ids, h_vids, h_nums) = extract_all_identifiers_from_history(inner);
                for (t_slug, m_no) in entries {
                    let bucket = if t_slug.is_empty() {
                        &mut wildcard
                    } else {
                        by_tenant.entry(t_slug.clone()).or_default()
                    };
                    for &did in &h_db_ids {
                        bucket
                            .by_db
                            .entry(did)
                            .or_insert_with(|| Arc::clone(m_no));
                    }
                    for v in &h_vids {
                        let vt = v.trim().to_ascii_lowercase();
                        if !vt.is_empty() {
                            bucket
                                .by_vid
                                .entry(vt)
                                .or_insert_with(|| Arc::clone(m_no));
                        }
                    }
                    for num in &h_nums {
                        bucket.insert_norm_plate(num, m_no);
                    }
                }
            }
        }

        Some(Self { by_tenant, wildcard })
    }

    fn lookup(
        &self,
        tenant_slug_opt: Option<&str>,
        db_id: Option<i32>,
        vids: &[&str],
        plates: &[&str],
    ) -> Option<&str> {
        if let Some(ts) = tenant_slug_opt.filter(|s| !s.is_empty()) {
            if let Some(bucket) = self.by_tenant.get(ts) {
                if let Some(m) = bucket.lookup(db_id, vids, plates) {
                    return Some(m);
                }
            }
            return self.wildcard.lookup(db_id, vids, plates);
        }
        if let Some(m) = self.wildcard.lookup(db_id, vids, plates) {
            return Some(m);
        }
        for bucket in self.by_tenant.values() {
            if let Some(m) = bucket.lookup(db_id, vids, plates) {
                return Some(m);
            }
        }
        None
    }
}

pub fn search_member_transactions_with_latest_plates(
    query: &MemberSearchQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    histories: &[&DatabaseResource],
) -> Vec<MemberSearchCandidate> {
    search_member_transactions_with_context(
        query,
        caller,
        index,
        aliases,
        members,
        vehicles,
        latest_plates,
        histories,
        None,
    )
}

pub fn search_member_transactions_with_context(
    query: &MemberSearchQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    histories: &[&DatabaseResource],
    member_number_assignments: Option<&HashMap<(String, String), String>>,
) -> Vec<MemberSearchCandidate> {
    let q_raw = query.q.as_deref().map(str::trim).unwrap_or("");
    if q_raw.is_empty() {
        return Vec::new();
    }
    let q_key = normalize_key(q_raw);
    let q_plate = normalize_vehicle_search(q_raw);
    let search_expansion = VehicleSearchExpansion::from_histories(histories.iter().copied(), q_raw);
    let assignment_lookup = AssignmentLookup::build(member_number_assignments, histories);
    let caller_tenant_slug = caller
        .tenant_sangh_branch
        .as_deref()
        .and_then(primary_sangh_branch)
        .map(|b| normalize_tenant_slug(&b));

    struct GroupAcc<'a> {
        db_id: Option<i32>,
        vehicle_key: String,
        vehicle_number: String,
        vehicle_id: String,
        member_number: String,
        owner_name: String,
        phone: String,
        address: String,
        vehicle_type: String,
        branch_name: String,
        branch_lower: String,
        branch_id: String,
        searchable_plates: Vec<String>,
        receipts: Vec<&'a ProjectedReceipt>,
    }

    let mut current_plate_by_db_id: FxHashMap<i32, String> = FxHashMap::default();
    let mut current_plate_by_vid: FxHashMap<String, String> = FxHashMap::default();
    let mut current_plate_by_norm: FxHashMap<String, String> = FxHashMap::default();
    for v in vehicles {
        let Some(inner) = v.inner_content.as_ref() else {
            continue;
        };
        let Some(curr_plate) = extract_current_vehicle_number_field(inner) else {
            continue;
        };
        if let Some(id) = v.id {
            current_plate_by_db_id
                .entry(id)
                .or_insert_with(|| curr_plate.clone());
        }
        if let Some(vid) = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        {
            current_plate_by_vid
                .entry(vid.to_ascii_lowercase())
                .or_insert_with(|| curr_plate.clone());
        }
        let vnum = s_opt(inner.get("VehicleNumber").or_else(|| inner.get("vehicleNumber")));
        if let Some(n) = normalize_vehicle_number(&vnum) {
            current_plate_by_norm
                .entry(n)
                .or_insert_with(|| curr_plate.clone());
        }
        if let Some(n) = normalize_vehicle_number(&curr_plate) {
            current_plate_by_norm.entry(n).or_insert(curr_plate);
        }
    }

    let mut member_by_norm: FxHashMap<String, String> = FxHashMap::default();
    let mut member_by_vid: FxHashMap<String, String> = FxHashMap::default();
    for m in members {
        let (vid, vnorm, mno, _, _, _) = extract_member_number_and_dates(m);
        if mno.is_empty() {
            continue;
        }
        if let Some(n) = vnorm {
            member_by_norm.insert(n, mno.clone());
        }
        if let Some(id) = vid {
            member_by_vid.insert(id.to_ascii_lowercase(), mno);
        }
    }

    let candidate_tenant = (!caller.is_super_admin && !caller.all_branches)
        .then_some(caller.tenant_sangh_branch.as_deref())
        .flatten();
    let scan = scan_candidate_receipts(index, candidate_tenant, None, None, None, None);

    let mut groups: FxHashMap<String, GroupAcc<'_>> =
        FxHashMap::with_capacity_and_hasher(scan.len_hint().min(2048), Default::default());
    for r in scan.into_iter() {
        if r.billing_type.eq_ignore_ascii_case("GENERAL") {
            continue;
        }
        if !caller.matches_receipt(r, None) {
            continue;
        }
        let resolved = aliases.resolve(Some(&r.vehicle_id), Some(&r.vehicle_number));
        let (target_db_id, raw_vnum, vid, vtype, owner) = if let Some(res) = resolved {
            let t = res.target;
            (
                t.db_id,
                if !t.vehicle_number.is_empty() {
                    t.vehicle_number.clone()
                } else {
                    r.vehicle_number.clone()
                },
                if !t.vehicle_id.is_empty() {
                    t.vehicle_id.clone()
                } else {
                    r.vehicle_id.clone()
                },
                if !r.vehicle_type.is_empty() {
                    r.vehicle_type.clone()
                } else {
                    t.vehicle_type.clone()
                },
                if !t.owner_name.is_empty() {
                    t.owner_name.clone()
                } else {
                    r.customer_name.clone()
                },
            )
        } else {
            (
                None,
                r.vehicle_number.clone(),
                r.vehicle_id.clone(),
                r.vehicle_type.clone(),
                r.customer_name.clone(),
            )
        };

        let from_history = latest_plates.and_then(|idx| {
            idx.resolve_latest_vehicle_number(
                target_db_id,
                (!vid.is_empty()).then_some(vid.as_str()),
                (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
            )
            .or_else(|| {
                (!r.vehicle_number.is_empty() && r.vehicle_number != raw_vnum)
                    .then(|| {
                        idx.resolve_latest_vehicle_number(
                            target_db_id,
                            (!vid.is_empty()).then_some(vid.as_str()),
                            Some(r.vehicle_number.as_str()),
                        )
                    })
                    .flatten()
            })
        });
        let from_current = target_db_id
            .and_then(|id| current_plate_by_db_id.get(&id))
            .or_else(|| {
                (!vid.is_empty())
                    .then(|| current_plate_by_vid.get(&vid.to_ascii_lowercase()))
                    .flatten()
            })
            .or_else(|| {
                normalize_vehicle_number(&raw_vnum)
                    .and_then(|n| current_plate_by_norm.get(&n))
            })
            .map(String::as_str);
        let display_vnum = pick_preferred_display_vehicle_number(
            from_history,
            from_current,
            (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
        )
        .unwrap_or_else(|| raw_vnum.clone());

        let gkey: String = if let Some(norm) = normalize_vehicle_number(&display_vnum) {
            norm
        } else if let Some(res) = resolved {
            let t = res.target;
            if !t.norm_vehicle_number.is_empty() {
                t.norm_vehicle_number.clone()
            } else if !t.vehicle_id.is_empty() {
                format!("vid:{}", t.vehicle_id.to_ascii_lowercase())
            } else {
                r.vehicle_number_norm.clone()
            }
        } else if !r.vehicle_number_norm.is_empty() {
            r.vehicle_number_norm.clone()
        } else if !r.vehicle_id.is_empty() {
            format!("vid:{}", r.vehicle_id.to_ascii_lowercase())
        } else {
            format!("rcp:{}", r.receipt_id)
        };

        if let Some(entry) = groups.get_mut(gkey.as_str()) {
            entry.receipts.push(r);
            push_unique_plate(&mut entry.searchable_plates, &display_vnum);
            push_unique_plate(&mut entry.searchable_plates, &raw_vnum);
            push_unique_plate(&mut entry.searchable_plates, &r.vehicle_number);
            if let Some(res) = resolved {
                for prev in &res.target.previous_vehicle_numbers {
                    push_unique_plate(&mut entry.searchable_plates, prev);
                }
            }
            continue;
        }

        let mut mno = normalize_vehicle_number(&display_vnum)
            .and_then(|n| member_by_norm.get(&n).cloned())
            .or_else(|| {
                normalize_vehicle_number(&raw_vnum).and_then(|n| member_by_norm.get(&n).cloned())
            })
            .or_else(|| member_by_vid.get(&vid.to_ascii_lowercase()).cloned())
            .unwrap_or_default();
        if mno.is_empty() {
            if let Some(ref lookup) = assignment_lookup {
                let mut vids_buf: Vec<&str> = Vec::with_capacity(4);
                if !vid.is_empty() {
                    vids_buf.push(vid.as_str());
                }
                if !r.vehicle_id.is_empty() && r.vehicle_id != vid {
                    vids_buf.push(r.vehicle_id.as_str());
                }
                let mut plates_buf: Vec<&str> = Vec::with_capacity(4);
                plates_buf.push(display_vnum.as_str());
                plates_buf.push(raw_vnum.as_str());
                plates_buf.push(r.vehicle_number.as_str());
                if let Some(res) = resolved {
                    for pid in &res.target.previous_vehicle_ids {
                        vids_buf.push(pid.as_str());
                    }
                    for pnum in &res.target.previous_vehicle_numbers {
                        plates_buf.push(pnum.as_str());
                    }
                }
                let dynamic_branch_slug;
                let tenant_slug_opt = if let Some(ref ts) = caller_tenant_slug {
                    Some(ts.as_str())
                } else if !r.sangh_branch.trim().is_empty() {
                    dynamic_branch_slug = normalize_tenant_slug(&r.sangh_branch);
                    Some(dynamic_branch_slug.as_str())
                } else {
                    None
                };
                if let Some(m) = lookup.lookup(tenant_slug_opt, target_db_id, &vids_buf, &plates_buf) {
                    mno = m.to_string();
                }
            }
        }

        let mut searchable_plates = Vec::new();
        push_unique_plate(&mut searchable_plates, &display_vnum);
        push_unique_plate(&mut searchable_plates, &raw_vnum);
        push_unique_plate(&mut searchable_plates, &r.vehicle_number);
        if let Some(res) = resolved {
            for prev in &res.target.previous_vehicle_numbers {
                push_unique_plate(&mut searchable_plates, prev);
            }
        }

        groups.insert(
            gkey.clone(),
            GroupAcc {
                db_id: target_db_id,
                vehicle_key: gkey,
                vehicle_number: display_vnum,
                vehicle_id: vid,
                member_number: mno,
                owner_name: owner,
                phone: r.customer_phone.clone(),
                address: r.address.clone(),
                vehicle_type: vtype,
                branch_name: r.branch_name.clone(),
                branch_lower: r.branch_name_lower.clone(),
                branch_id: r.branch_id.clone(),
                searchable_plates,
                receipts: vec![r],
            },
        );
    }

    // Also include VehicleResource entries not yet represented in groups if query matches them
    for v in vehicles {
        let Some(inner) = v.inner_content.as_ref() else {
            continue;
        };
        let raw_vnum = s_opt(
            inner
                .get("VehicleNumber")
                .or_else(|| inner.get("vehicleNumber")),
        );
        let vid = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
            .unwrap_or_default();
        let from_history = latest_plates.and_then(|idx| {
            idx.resolve_latest_vehicle_number(
                v.id,
                (!vid.is_empty()).then_some(vid.as_str()),
                (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
            )
        });
        let from_current = extract_current_vehicle_number_field(inner);
        let vnum = pick_preferred_display_vehicle_number(
            from_history,
            from_current.as_deref(),
            (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
        )
        .unwrap_or_else(|| raw_vnum.clone());

        let norm = normalize_vehicle_number(&vnum).unwrap_or_default();
        let gkey = if !norm.is_empty() {
            norm.clone()
        } else if !vid.is_empty() {
            format!("vid:{}", vid.to_ascii_lowercase())
        } else {
            continue;
        };
        if let Some(entry) = groups.get_mut(&gkey) {
            if entry.db_id.is_none() {
                entry.db_id = v.id;
            }
            push_unique_plate(&mut entry.searchable_plates, &raw_vnum);
            if let Some(ref curr) = from_current {
                push_unique_plate(&mut entry.searchable_plates, curr);
            }
            continue;
        }
        let branch = extract_sangh_branch_from_resource(v)
            .unwrap_or_else(|| {
                s_opt(
                    inner
                        .get("SanghBranch")
                        .or_else(|| inner.get("sanghBranch")),
                )
            });
        let branch_lower = normalize_key(&branch);
        if !caller.is_super_admin && !caller.all_branches {
            let Some(ref allowed_tenant) = caller.tenant_sangh_branch else {
                continue;
            };
            if branch.trim().is_empty() || !sangh_branch_list_matches(allowed_tenant, &branch) {
                continue;
            }
        }
        if !caller.is_super_admin && !caller.allowed_branch_ids.is_empty() {
            let vb_id = extract_string_or_int(inner.get("branchId")).unwrap_or_default();
            let hit = caller.allowed_branch_ids.iter().any(|bid| {
                (!vb_id.is_empty() && vb_id.eq_ignore_ascii_case(bid.trim()))
                    || (!branch_lower.is_empty() && branch_lower == normalize_key(bid))
            });
            if !hit {
                continue;
            }
        }
        if !caller.is_admin {
            if let Some(ref assigned) = caller.assigned_branch_lower {
                if !branch_lower.is_empty() && branch_lower != *assigned {
                    continue;
                }
            }
        }
        let owner = inner
            .get("Owners")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .map(|o| s_opt(o.get("Name").or_else(|| o.get("name"))))
            .unwrap_or_else(|| s_opt(inner.get("OwnerName")));
        let phone = inner
            .get("Owners")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .map(|o| s_opt(o.get("Phone").or_else(|| o.get("phone"))))
            .unwrap_or_else(|| s_opt(inner.get("Phone")));
        let address = s_opt(inner.get("Address").or_else(|| inner.get("address")));
        let vtype = s_opt(inner.get("VehicleType").or_else(|| inner.get("vehicleType")));
        let mut mno = member_by_norm
            .get(&norm)
            .cloned()
            .or_else(|| {
                normalize_vehicle_number(&raw_vnum).and_then(|n| member_by_norm.get(&n).cloned())
            })
            .or_else(|| member_by_vid.get(&vid.to_ascii_lowercase()).cloned())
            .unwrap_or_default();
        if mno.is_empty() {
            if let Some(ref lookup) = assignment_lookup {
                let vids_buf = if !vid.is_empty() { vec![vid.as_str()] } else { Vec::new() };
                let plates_buf = [vnum.as_str(), raw_vnum.as_str()];
                let dynamic_branch_slug;
                let tenant_slug_opt = if let Some(ref ts) = caller_tenant_slug {
                    Some(ts.as_str())
                } else if !branch.trim().is_empty() {
                    dynamic_branch_slug = normalize_tenant_slug(&branch);
                    Some(dynamic_branch_slug.as_str())
                } else {
                    None
                };
                if let Some(m) = lookup.lookup(tenant_slug_opt, v.id, &vids_buf, &plates_buf) {
                    mno = m.to_string();
                }
            }
        }
        let mut searchable_plates = Vec::new();
        push_unique_plate(&mut searchable_plates, &vnum);
        push_unique_plate(&mut searchable_plates, &raw_vnum);
        if let Some(ref curr) = from_current {
            push_unique_plate(&mut searchable_plates, curr);
        }
        groups.insert(
            gkey.clone(),
            GroupAcc {
                db_id: v.id,
                vehicle_key: gkey,
                vehicle_number: vnum,
                vehicle_id: vid,
                member_number: mno,
                owner_name: owner,
                phone,
                address,
                vehicle_type: vtype,
                branch_name: branch,
                branch_lower,
                branch_id: String::new(),
                searchable_plates,
                receipts: Vec::new(),
            },
        );
    }

    let mut out = Vec::with_capacity(50);
    for g in groups.into_values() {
        let _ = (&g.branch_lower, &g.branch_id);
        let plate_hit = g.searchable_plates.iter().any(|plate| {
            (!q_plate.is_empty() && normalize_vehicle_search_cow(plate).contains(&q_plate))
                || normalize_key_cow(plate).contains(&q_key)
        }) || search_expansion.matches_identifiers(
            g.db_id,
            (!g.vehicle_id.is_empty()).then_some(g.vehicle_id.as_str()),
            (!g.vehicle_number.is_empty()).then_some(g.vehicle_number.as_str()),
        );
        let field_match = plate_hit
            || (!g.member_number.is_empty() && normalize_key_cow(&g.member_number).contains(&q_key))
            || (!g.owner_name.is_empty() && normalize_key_cow(&g.owner_name).contains(&q_key))
            || (!g.phone.is_empty() && normalize_key_cow(&g.phone).contains(&q_key))
            || (!g.address.is_empty() && normalize_key_cow(&g.address).contains(&q_key))
            || (!g.vehicle_type.is_empty() && normalize_key_cow(&g.vehicle_type).contains(&q_key))
            || (!g.branch_name.is_empty() && normalize_key_cow(&g.branch_name).contains(&q_key))
            || g.receipts.iter().any(|r| {
                (!r.receipt_number.is_empty()
                    && normalize_key_cow(&r.receipt_number).contains(&q_key))
                    || (!r.branch_name.is_empty()
                        && normalize_key_cow(&r.branch_name).contains(&q_key))
                    || (!r.payment_method.is_empty()
                        && normalize_key_cow(&r.payment_method).contains(&q_key))
                    || (!r.customer_name.is_empty()
                        && normalize_key_cow(&r.customer_name).contains(&q_key))
                    || r.items.iter().any(|i| {
                        !i.fee_title.is_empty() && normalize_key_cow(&i.fee_title).contains(&q_key)
                    })
            });
        if field_match {
            out.push(MemberSearchCandidate {
                id: if !g.vehicle_number.is_empty() {
                    g.vehicle_number.clone()
                } else {
                    g.vehicle_key
                },
                vehicle_number: g.vehicle_number,
                member_number: g.member_number,
                owner_name: g.owner_name,
                phone: g.phone,
                address: g.address,
                vehicle_type: g.vehicle_type,
                branch_name: g.branch_name,
                transaction_count: g.receipts.len(),
            });
        }
    }

    out.sort_by(|a, b| {
        b.transaction_count
            .cmp(&a.transaction_count)
            .then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
    });
    out.truncate(50);
    out
}

pub fn compute_member_transactions(
    vehicle_key: &str,
    query: &MemberTransactionsQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
) -> MemberTransactionsResponse {
    compute_member_transactions_with_latest_plates(
        vehicle_key,
        query,
        caller,
        index,
        aliases,
        members,
        vehicles,
        None,
        &[],
    )
}

pub fn compute_member_transactions_with_latest_plates(
    vehicle_key: &str,
    query: &MemberTransactionsQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    histories: &[&DatabaseResource],
) -> MemberTransactionsResponse {
    compute_member_transactions_with_context(
        vehicle_key,
        query,
        caller,
        index,
        aliases,
        members,
        vehicles,
        latest_plates,
        histories,
        None,
        true,
    )
}

pub fn compute_member_transactions_with_context(
    vehicle_key: &str,
    query: &MemberTransactionsQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    histories: &[&DatabaseResource],
    member_number_assignments: Option<&HashMap<(String, String), String>>,
    paginate_rows: bool,
) -> MemberTransactionsResponse {
    let page = query.page.unwrap_or(1);
    let page_size = query.page_size.unwrap_or(100).clamp(1, 200);
    let vk_trimmed = vehicle_key.trim();
    let vk_norm = normalize_vehicle_number(vk_trimmed).unwrap_or_default();

    let resolved = aliases
        .resolve(Some(vk_trimmed), None)
        .or_else(|| aliases.resolve(None, Some(vk_trimmed)));
    let mut match_ids: HashSet<String> = HashSet::new();
    let mut match_norms: HashSet<String> = HashSet::new();
    if !vk_trimmed.is_empty() {
        match_ids.insert(vk_trimmed.to_ascii_lowercase());
    }
    if !vk_norm.is_empty() {
        match_norms.insert(vk_norm);
    }
    let search_expansion =
        VehicleSearchExpansion::from_histories(histories.iter().copied(), vk_trimmed);
    for id in &search_expansion.matched_vehicle_ids {
        match_ids.insert(id.to_ascii_lowercase());
    }
    for n in &search_expansion.matched_norm_numbers {
        match_norms.insert(n.clone());
    }
    for c in &search_expansion.matched_canonical_norms {
        match_norms.insert(c.clone());
    }

    let mut resolved_vid = String::new();
    let mut resolved_vnum = vk_trimmed.to_string();
    let mut resolved_vtype = String::new();
    let mut resolved_owner = String::new();
    let mut resolved_branch = String::new();
    let mut matched_vehicle_db_id = None;

    if let Some(res) = resolved {
        let t = res.target;
        matched_vehicle_db_id = t.db_id;
        if !t.vehicle_id.is_empty() {
            resolved_vid = t.vehicle_id.clone();
            match_ids.insert(t.vehicle_id.to_ascii_lowercase());
        }
        for pid in &t.previous_vehicle_ids {
            match_ids.insert(pid.trim().to_ascii_lowercase());
        }
        if !t.vehicle_number.is_empty() {
            resolved_vnum = t.vehicle_number.clone();
        }
        if !t.norm_vehicle_number.is_empty() {
            match_norms.insert(t.norm_vehicle_number.clone());
        }
        for pnum in &t.previous_vehicle_numbers {
            if let Some(n) = normalize_vehicle_number(pnum) {
                match_norms.insert(n);
            }
        }
        resolved_vtype = t.vehicle_type.clone();
        resolved_owner = t.owner_name.clone();
        resolved_branch = t.sangh_branch.clone();
    }

    let matched_vehicle_res = vehicles.iter().copied().find(|v| {
        if matched_vehicle_db_id.is_some_and(|did| v.id == Some(did)) {
            return true;
        }
        if search_expansion.matches_vehicle_resource(v) {
            return true;
        }
        v.inner_content.as_ref().is_some_and(|inner| {
            let vid = extract_string_or_int(inner.get("VehicleId"))
                .or_else(|| extract_string_or_int(inner.get("vehicleId")))
                .map(|s| s.to_ascii_lowercase());
            let norm = s_opt(
                inner
                    .get("VehicleNumber")
                    .or_else(|| inner.get("vehicleNumber")),
            );
            let pnorm = normalize_vehicle_number(&norm).unwrap_or_default();
            vid.is_some_and(|id| match_ids.contains(&id))
                || (!pnorm.is_empty() && match_norms.contains(&pnorm))
        })
    });
    let matched_vehicle_inner = matched_vehicle_res.and_then(|v| v.inner_content.as_ref());
    if matched_vehicle_db_id.is_none() {
        matched_vehicle_db_id = matched_vehicle_res.and_then(|v| v.id);
    }
    if resolved_vid.is_empty() {
        if let Some(vi) = matched_vehicle_inner {
            if let Some(vid) = extract_string_or_int(vi.get("VehicleId"))
                .or_else(|| extract_string_or_int(vi.get("vehicleId")))
            {
                resolved_vid = vid;
            }
        }
    }
    if resolved_vnum == vk_trimmed {
        if let Some(vi) = matched_vehicle_inner {
            let vnum = s_opt(vi.get("VehicleNumber").or_else(|| vi.get("vehicleNumber")));
            if !vnum.is_empty() {
                resolved_vnum = vnum;
            }
        }
    }

    let candidate_receipt_ids = index.receipt_ids_for_vehicle_and_uids(
        &search_expansion.matched_vehicle_uids,
        &match_ids,
        &search_expansion.matched_db_ids,
        &match_norms,
    );

    let mut matched_receipts: Vec<&ProjectedReceipt> = candidate_receipt_ids
        .into_iter()
        .filter_map(|id| index.receipts.get(&id))
        .filter(|r| {
            !r.is_ignored
                && !r.billing_type.eq_ignore_ascii_case("GENERAL")
                && caller.matches_receipt(r, None)
        })
        .map(|arc| arc.as_ref())
        .collect();

    matched_receipts.sort_by(|a, b| {
        a.payment_date
            .cmp(&b.payment_date)
            .then_with(|| a.receipt_id.cmp(&b.receipt_id))
    });

    let mut member_number = String::new();
    let mut m_billing_date = String::new();
    let mut m_period_start = String::new();
    let mut m_expiry_date = String::new();
    for m in members {
        let (mvid, mvnorm, mno, mbdate, mpstart, mexp) = extract_member_number_and_dates(m);
        let id_hit = mvid.is_some_and(|id| match_ids.contains(&id.to_ascii_lowercase()));
        let norm_hit = mvnorm.is_some_and(|n| match_norms.contains(&n));
        if id_hit || norm_hit || (!mno.is_empty() && mno == vk_trimmed) {
            member_number = mno;
            m_billing_date = mbdate;
            m_period_start = mpstart;
            m_expiry_date = mexp;
            break;
        }
    }

    let mut total_paid = 0.0;
    let mut total_extra = 0.0;
    let mut last_printed_at_ref: Option<&str> = None;
    let mut last_billing_date_ref: Option<&str> = None;
    let mut last_period_start_ref: Option<&str> = None;
    let mut last_period_end_ref: Option<&str> = None;
    let mut latest_operator = String::new();
    let mut latest_phone = String::new();
    let mut latest_address = String::new();

    let mut all_rows: Vec<MemberTransactionRow> = Vec::with_capacity(matched_receipts.len());
    let mut cat_cache: FxHashMap<&str, String> = FxHashMap::default();
    let mut ibuf = itoa::Buffer::new();
    for r in &matched_receipts {
        let items_sum: f64 = r.items.iter().map(|i| i.amount).sum();
        let extra = (r.total_amount - items_sum).max(0.0);
        if r.is_paid {
            total_paid += r.total_amount;
            total_extra += extra;
        }
        let is_cancelled = is_receipt_cancelled_status(&r.status);
        if let Some(lp) = r.last_printed_at.as_deref() {
            last_printed_at_ref = Some(lp);
        }
        if !is_cancelled && !r.billing_date_str.is_empty() {
            last_billing_date_ref = Some(r.billing_date_str.as_str());
        }
        if !is_cancelled && !r.period_start_str.is_empty() {
            last_period_start_ref = Some(r.period_start_str.as_str());
        }
        if !is_cancelled && !r.period_end_str.is_empty() {
            if last_period_end_ref.is_none_or(|prev| r.period_end_str.as_str() > prev) {
                last_period_end_ref = Some(r.period_end_str.as_str());
            }
        }
        if !r.customer_name.is_empty() {
            resolved_owner = r.customer_name.clone();
        }
        if !r.operator_name.is_empty() {
            latest_operator = r.operator_name.clone();
        }
        if !r.customer_phone.is_empty() {
            latest_phone = r.customer_phone.clone();
        }
        if !r.address.is_empty() {
            latest_address = r.address.clone();
        }
        if resolved_vtype.is_empty() && !r.vehicle_type.is_empty() {
            resolved_vtype = r.vehicle_type.clone();
        }
        if resolved_branch.is_empty() && !r.branch_name.is_empty() {
            resolved_branch = r.branch_name.clone();
        }
        if resolved_vid.is_empty() && !r.vehicle_id.is_empty() {
            resolved_vid = r.vehicle_id.clone();
        }
        let user_name = if !r.created_by_name.is_empty() {
            r.created_by_name.clone()
        } else {
            r.created_by_username.clone()
        };
        let row_current_plate = latest_plates
            .and_then(|idx| {
                idx.resolve_latest_vehicle_number(
                    None,
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                )
            })
            .unwrap_or(r.vehicle_number.as_str())
            .to_string();
        let row_billing_cat = cat_cache
            .entry(r.vehicle_type.as_str())
            .or_insert_with(|| {
                index.resolve_category_for_tenant(
                    caller.tenant_sangh_branch.as_deref(),
                    &r.vehicle_type,
                )
            })
            .clone();
        all_rows.push(MemberTransactionRow {
            receipt_id: ibuf.format(r.receipt_id).to_string(),
            receipt_number: r.receipt_number.clone(),
            vehicle_number: r.vehicle_number.clone(),
            current_vehicle_number: row_current_plate,
            vehicle_type: r.vehicle_type.clone(),
            billing_category: row_billing_cat,
            tqms_vehicle_type: r.vehicle_type.clone(),
            payment_date: r.payment_date_str.clone(),
            billing_date: r.billing_date_str.clone(),
            period_start: r.period_start_str.clone(),
            period_end: r.period_end_str.clone(),
            valid_until: r.period_end_str.clone(),
            billing_months: r.billing_months,
            payment_method: r.payment_method.clone(),
            branch_name: r.branch_name.clone(),
            user_name,
            fiscal_year: r.fiscal_year_canonical.clone(),
            status: r.status.clone(),
            note: r.note.clone(),
            items_sum: round2(items_sum),
            extra_amount: round2(extra),
            total_amount: if r.is_paid { round2(r.total_amount) } else { 0.0 },
        });
    }
    let last_printed_at = last_printed_at_ref.map(str::to_string);
    let last_billing_date = last_billing_date_ref
        .map(str::to_string)
        .unwrap_or(m_billing_date);
    let last_period_start = last_period_start_ref
        .map(str::to_string)
        .unwrap_or(m_period_start);
    let last_period_end = last_period_end_ref
        .map(str::to_string)
        .unwrap_or(m_expiry_date);

    if let Some(vi) = matched_vehicle_inner {
        let vi_addr = s_opt(vi.get("Address").or_else(|| vi.get("address")));
        if !vi_addr.is_empty() {
            latest_address = vi_addr;
        }
        let vi_owner = s_opt(vi.get("ownerName").or_else(|| vi.get("OwnerName")));
        if !vi_owner.is_empty() {
            resolved_owner = vi_owner;
        }
        let vi_op = s_opt(vi.get("sanchalakName").or_else(|| vi.get("operatorName")));
        if !vi_op.is_empty() {
            latest_operator = vi_op;
        }
        let vi_phone = s_opt(vi.get("phone").or_else(|| vi.get("smsPhone")));
        if !vi_phone.is_empty() {
            latest_phone = vi_phone;
        }
        if let Some(owners) = vi.get("Owners").or_else(|| vi.get("owners")).and_then(Value::as_array) {
            let has_explicit_role = owners.iter().any(|o| {
                let ot = s_opt(o.get("Type").or_else(|| o.get("type")).or_else(|| o.get("role"))).to_ascii_lowercase();
                ot.contains("sanchalak")
                    || ot.contains("operator")
                    || ot.contains("main")
                    || ot.contains("dhani")
                    || o.get("isSanchalak").and_then(Value::as_bool) == Some(true)
                    || o.get("IsSanchalak").and_then(Value::as_bool) == Some(true)
                    || o.get("isOperator").and_then(Value::as_bool) == Some(true)
                    || o.get("IsOperator").and_then(Value::as_bool) == Some(true)
            });
            let (dhani_opt, sanchalak_opt) = if owners.len() >= 2 && !has_explicit_role {
                (owners.get(1), owners.first())
            } else {
                let s = owners.iter().find(|o| {
                    let ot = s_opt(o.get("Type").or_else(|| o.get("type")).or_else(|| o.get("role"))).to_ascii_lowercase();
                    ot.contains("sanchalak")
                        || ot.contains("operator")
                        || o.get("isSanchalak").and_then(Value::as_bool) == Some(true)
                        || o.get("IsSanchalak").and_then(Value::as_bool) == Some(true)
                });
                let d = owners
                    .iter()
                    .find(|o| {
                        let ot = s_opt(o.get("Type").or_else(|| o.get("type")).or_else(|| o.get("role"))).to_ascii_lowercase();
                        ot.contains("main") || ot.contains("dhani")
                    })
                    .or_else(|| owners.first());
                (d, s)
            };
            if let Some(d) = dhani_opt {
                let dn = s_opt(d.get("Name").or_else(|| d.get("name")));
                if !dn.is_empty() {
                    resolved_owner = dn;
                }
                let dp = s_opt(d.get("Phone").or_else(|| d.get("phone")).or_else(|| d.get("Mobile")).or_else(|| d.get("mobile")));
                if !dp.is_empty() {
                    latest_phone = dp;
                }
                let da = s_opt(d.get("Address").or_else(|| d.get("address")));
                if !da.is_empty() {
                    latest_address = da;
                }
            }
            if let Some(s) = sanchalak_opt {
                let sn = s_opt(s.get("Name").or_else(|| s.get("name")));
                if !sn.is_empty() {
                    latest_operator = sn;
                }
                if latest_phone.is_empty() {
                    let sp = s_opt(s.get("Phone").or_else(|| s.get("phone")));
                    if !sp.is_empty() {
                        latest_phone = sp;
                    }
                }
                if latest_address.is_empty() {
                    let sa = s_opt(s.get("Address").or_else(|| s.get("address")));
                    if !sa.is_empty() {
                        latest_address = sa;
                    }
                }
            }
        }
    }

    let from_history = latest_plates.and_then(|idx| {
        idx.resolve_latest_vehicle_number(
            matched_vehicle_db_id,
            (!resolved_vid.is_empty()).then_some(resolved_vid.as_str()),
            (!resolved_vnum.is_empty()).then_some(resolved_vnum.as_str()),
        )
        .or_else(|| {
            (!vk_trimmed.is_empty() && vk_trimmed != resolved_vnum)
                .then(|| idx.resolve_latest_vehicle_number(None, None, Some(vk_trimmed)))
                .flatten()
        })
    });
    let from_current = matched_vehicle_inner.and_then(extract_current_vehicle_number_field);
    let display_vnum = pick_preferred_display_vehicle_number(
        from_history,
        from_current.as_deref(),
        (!resolved_vnum.is_empty()).then_some(resolved_vnum.as_str()),
    )
    .unwrap_or(resolved_vnum);

    if member_number.is_empty() {
        if let Some(lookup) = AssignmentLookup::build(member_number_assignments, histories) {
            let tenant_slug_opt = caller
                .tenant_sangh_branch
                .as_deref()
                .and_then(primary_sangh_branch)
                .map(|b| normalize_tenant_slug(&b))
                .or_else(|| {
                    (!resolved_branch.is_empty())
                        .then(|| normalize_tenant_slug(&resolved_branch))
                });
            let vids: Vec<&str> = match_ids.iter().map(String::as_str).collect();
            let plates: Vec<&str> = match_norms.iter().map(String::as_str).collect();
            member_number = lookup
                .lookup(tenant_slug_opt.as_deref(), matched_vehicle_db_id, &vids, &plates)
                .map(str::to_string)
                .unwrap_or_default();
        }
    }

    let category =
        index.resolve_category_for_tenant(caller.tenant_sangh_branch.as_deref(), &resolved_vtype);
    let compliance = extract_compliance(matched_vehicle_inner);
    let (rows, pagination) = if paginate_rows {
        paginate(&all_rows, page, page_size, 200)
    } else {
        let total = all_rows.len();
        (
            all_rows,
            PaginationMeta {
                page: 1,
                page_size: total.max(1),
                total,
                total_pages: usize::from(total > 0),
            },
        )
    };

    MemberTransactionsResponse {
        profile: MemberProfileDto {
            vehicle_number: display_vnum,
            vehicle_id: resolved_vid,
            member_number,
            billing_date: last_billing_date,
            period_start: last_period_start,
            expiry_date: last_period_end,
            sawari_dhani_name: resolved_owner,
            sanchalak_name: latest_operator,
            phone: latest_phone,
            address: latest_address,
            vehicle_type: resolved_vtype.clone(),
            billing_category: category.clone(),
            tqms_vehicle_type: resolved_vtype,
            category,
            branch_name: resolved_branch,
            last_printed_at,
            compliance,
        },
        total_paid: round2(total_paid),
        total_extra: round2(total_extra),
        rows,
        pagination,
    }
}

pub struct PrebuiltMemberSearchRow {
    pub db_id: Option<i32>,
    pub id: String,
    pub vehicle_number: String,
    pub vehicle_id: String,
    pub member_number: String,
    pub owner_name: String,
    pub phone: String,
    pub address: String,
    pub vehicle_type: String,
    pub branch_name: String,
    pub transaction_count: usize,
    pub member_number_norm: String,
    pub owner_name_norm: String,
    pub phone_norm: String,
    pub address_norm: String,
    pub vehicle_type_norm: String,
    pub branch_name_norm: String,
    pub searchable_plates_search: Vec<String>,
    pub searchable_plates_norm: Vec<String>,
    pub receipt_search_norms: Vec<String>,
}

pub struct PrebuiltMemberTransactionsData {
    pub assignment_lookup: Option<AssignmentLookup>,
    pub search_rows: Vec<PrebuiltMemberSearchRow>,
    pub member_meta_by_vid: HashMap<String, (String, String, String, String)>,
    pub member_meta_by_norm: HashMap<String, (String, String, String, String)>,
    pub member_meta_by_no: HashMap<String, (String, String, String, String)>,
}

pub fn build_prebuilt_member_transactions(
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    members: &[&DatabaseResource],
    vehicles: &[&DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    histories: &[&DatabaseResource],
    member_number_assignments: Option<&HashMap<(String, String), String>>,
) -> PrebuiltMemberTransactionsData {
    let assignment_lookup = AssignmentLookup::build(member_number_assignments, histories);
    let caller_tenant_slug = caller
        .tenant_sangh_branch
        .as_deref()
        .and_then(primary_sangh_branch)
        .map(|b| normalize_tenant_slug(&b));

    struct GroupAcc<'a> {
        db_id: Option<i32>,
        vehicle_key: String,
        vehicle_number: String,
        vehicle_id: String,
        member_number: String,
        owner_name: String,
        phone: String,
        address: String,
        vehicle_type: String,
        branch_name: String,
        searchable_plates: Vec<String>,
        receipts: Vec<&'a ProjectedReceipt>,
    }

    let mut current_plate_by_db_id: FxHashMap<i32, String> = FxHashMap::default();
    let mut current_plate_by_vid: FxHashMap<String, String> = FxHashMap::default();
    let mut current_plate_by_norm: FxHashMap<String, String> = FxHashMap::default();
    for v in vehicles {
        let Some(inner) = v.inner_content.as_ref() else {
            continue;
        };
        let Some(curr_plate) = extract_current_vehicle_number_field(inner) else {
            continue;
        };
        if let Some(id) = v.id {
            current_plate_by_db_id
                .entry(id)
                .or_insert_with(|| curr_plate.clone());
        }
        if let Some(vid) = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
        {
            current_plate_by_vid
                .entry(vid.to_ascii_lowercase())
                .or_insert_with(|| curr_plate.clone());
        }
        let vnum = s_opt(inner.get("VehicleNumber").or_else(|| inner.get("vehicleNumber")));
        if let Some(n) = normalize_vehicle_number(&vnum) {
            current_plate_by_norm
                .entry(n)
                .or_insert_with(|| curr_plate.clone());
        }
        if let Some(n) = normalize_vehicle_number(&curr_plate) {
            current_plate_by_norm.entry(n).or_insert(curr_plate);
        }
    }

    let mut member_by_norm: FxHashMap<String, String> = FxHashMap::default();
    let mut member_by_vid: FxHashMap<String, String> = FxHashMap::default();
    let mut member_meta_by_vid: HashMap<String, (String, String, String, String)> = HashMap::new();
    let mut member_meta_by_norm: HashMap<String, (String, String, String, String)> =
        HashMap::new();
    let mut member_meta_by_no: HashMap<String, (String, String, String, String)> = HashMap::new();
    for m in members {
        let (vid, vnorm, mno, mbdate, mpstart, mexp) = extract_member_number_and_dates(m);
        let meta = (mno.clone(), mbdate, mpstart, mexp);
        if let Some(ref id) = vid {
            let lower = id.to_ascii_lowercase();
            if !mno.is_empty() {
                member_by_vid.insert(lower.clone(), mno.clone());
            }
            member_meta_by_vid.insert(lower, meta.clone());
        }
        if let Some(ref n) = vnorm {
            if !mno.is_empty() {
                member_by_norm.insert(n.clone(), mno.clone());
            }
            member_meta_by_norm.insert(n.clone(), meta.clone());
        }
        if !mno.is_empty() {
            member_meta_by_no.insert(mno, meta);
        }
    }

    let candidate_tenant = (!caller.is_super_admin && !caller.all_branches)
        .then_some(caller.tenant_sangh_branch.as_deref())
        .flatten();
    let scan = scan_candidate_receipts(index, candidate_tenant, None, None, None, None);

    let mut groups: FxHashMap<String, GroupAcc<'_>> =
        FxHashMap::with_capacity_and_hasher(scan.len_hint().min(2048), Default::default());
    for r in scan.into_iter() {
        if r.billing_type.eq_ignore_ascii_case("GENERAL") || !caller.matches_receipt(r, None) {
            continue;
        }
        let resolved = aliases.resolve(Some(&r.vehicle_id), Some(&r.vehicle_number));
        let (target_db_id, raw_vnum, vid, vtype, owner) = if let Some(res) = resolved {
            let t = res.target;
            (
                t.db_id,
                if !t.vehicle_number.is_empty() {
                    t.vehicle_number.clone()
                } else {
                    r.vehicle_number.clone()
                },
                if !t.vehicle_id.is_empty() {
                    t.vehicle_id.clone()
                } else {
                    r.vehicle_id.clone()
                },
                if !r.vehicle_type.is_empty() {
                    r.vehicle_type.clone()
                } else {
                    t.vehicle_type.clone()
                },
                if !t.owner_name.is_empty() {
                    t.owner_name.clone()
                } else {
                    r.customer_name.clone()
                },
            )
        } else {
            (
                None,
                r.vehicle_number.clone(),
                r.vehicle_id.clone(),
                r.vehicle_type.clone(),
                r.customer_name.clone(),
            )
        };

        let from_history = latest_plates.and_then(|idx| {
            idx.resolve_latest_vehicle_number(
                target_db_id,
                (!vid.is_empty()).then_some(vid.as_str()),
                (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
            )
            .or_else(|| {
                (!r.vehicle_number.is_empty() && r.vehicle_number != raw_vnum)
                    .then(|| {
                        idx.resolve_latest_vehicle_number(
                            target_db_id,
                            (!vid.is_empty()).then_some(vid.as_str()),
                            Some(r.vehicle_number.as_str()),
                        )
                    })
                    .flatten()
            })
        });
        let from_current = target_db_id
            .and_then(|id| current_plate_by_db_id.get(&id))
            .or_else(|| {
                (!vid.is_empty())
                    .then(|| current_plate_by_vid.get(&vid.to_ascii_lowercase()))
                    .flatten()
            })
            .or_else(|| {
                normalize_vehicle_number(&raw_vnum)
                    .and_then(|n| current_plate_by_norm.get(&n))
            })
            .map(String::as_str);
        let display_vnum = pick_preferred_display_vehicle_number(
            from_history,
            from_current,
            (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
        )
        .unwrap_or_else(|| raw_vnum.clone());

        let gkey: String = if let Some(norm) = normalize_vehicle_number(&display_vnum) {
            norm
        } else if let Some(res) = resolved {
            let t = res.target;
            if !t.norm_vehicle_number.is_empty() {
                t.norm_vehicle_number.clone()
            } else if !t.vehicle_id.is_empty() {
                format!("vid:{}", t.vehicle_id.to_ascii_lowercase())
            } else {
                r.vehicle_number_norm.clone()
            }
        } else if !r.vehicle_number_norm.is_empty() {
            r.vehicle_number_norm.clone()
        } else if !r.vehicle_id.is_empty() {
            format!("vid:{}", r.vehicle_id.to_ascii_lowercase())
        } else {
            format!("rcp:{}", r.receipt_id)
        };

        if let Some(entry) = groups.get_mut(gkey.as_str()) {
            entry.receipts.push(r);
            push_unique_plate(&mut entry.searchable_plates, &display_vnum);
            push_unique_plate(&mut entry.searchable_plates, &raw_vnum);
            push_unique_plate(&mut entry.searchable_plates, &r.vehicle_number);
            if let Some(res) = resolved {
                for prev in &res.target.previous_vehicle_numbers {
                    push_unique_plate(&mut entry.searchable_plates, prev);
                }
            }
            continue;
        }

        let mut mno = normalize_vehicle_number(&display_vnum)
            .and_then(|n| member_by_norm.get(&n).cloned())
            .or_else(|| {
                normalize_vehicle_number(&raw_vnum).and_then(|n| member_by_norm.get(&n).cloned())
            })
            .or_else(|| member_by_vid.get(&vid.to_ascii_lowercase()).cloned())
            .unwrap_or_default();
        if mno.is_empty() {
            if let Some(ref lookup) = assignment_lookup {
                let mut vids_buf: Vec<&str> = Vec::with_capacity(4);
                if !vid.is_empty() {
                    vids_buf.push(vid.as_str());
                }
                if !r.vehicle_id.is_empty() && r.vehicle_id != vid {
                    vids_buf.push(r.vehicle_id.as_str());
                }
                let mut plates_buf: Vec<&str> = Vec::with_capacity(4);
                plates_buf.push(display_vnum.as_str());
                plates_buf.push(raw_vnum.as_str());
                plates_buf.push(r.vehicle_number.as_str());
                if let Some(res) = resolved {
                    for pid in &res.target.previous_vehicle_ids {
                        vids_buf.push(pid.as_str());
                    }
                    for pnum in &res.target.previous_vehicle_numbers {
                        plates_buf.push(pnum.as_str());
                    }
                }
                let dynamic_branch_slug;
                let tenant_slug_opt = if let Some(ref ts) = caller_tenant_slug {
                    Some(ts.as_str())
                } else if !r.sangh_branch.trim().is_empty() {
                    dynamic_branch_slug = normalize_tenant_slug(&r.sangh_branch);
                    Some(dynamic_branch_slug.as_str())
                } else {
                    None
                };
                if let Some(m) = lookup.lookup(tenant_slug_opt, target_db_id, &vids_buf, &plates_buf) {
                    mno = m.to_string();
                }
            }
        }

        let mut searchable_plates = Vec::new();
        push_unique_plate(&mut searchable_plates, &display_vnum);
        push_unique_plate(&mut searchable_plates, &raw_vnum);
        push_unique_plate(&mut searchable_plates, &r.vehicle_number);
        if let Some(res) = resolved {
            for prev in &res.target.previous_vehicle_numbers {
                push_unique_plate(&mut searchable_plates, prev);
            }
        }

        groups.insert(
            gkey.clone(),
            GroupAcc {
                db_id: target_db_id,
                vehicle_key: gkey,
                vehicle_number: display_vnum,
                vehicle_id: vid,
                member_number: mno,
                owner_name: owner,
                phone: r.customer_phone.clone(),
                address: r.address.clone(),
                vehicle_type: vtype,
                branch_name: r.branch_name.clone(),
                searchable_plates,
                receipts: vec![r],
            },
        );
    }

    for v in vehicles {
        let Some(inner) = v.inner_content.as_ref() else {
            continue;
        };
        let raw_vnum = s_opt(inner.get("VehicleNumber").or_else(|| inner.get("vehicleNumber")));
        let vid = extract_string_or_int(inner.get("VehicleId"))
            .or_else(|| extract_string_or_int(inner.get("vehicleId")))
            .unwrap_or_default();
        let from_history = latest_plates.and_then(|idx| {
            idx.resolve_latest_vehicle_number(
                v.id,
                (!vid.is_empty()).then_some(vid.as_str()),
                (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
            )
        });
        let from_current = extract_current_vehicle_number_field(inner);
        let vnum = pick_preferred_display_vehicle_number(
            from_history,
            from_current.as_deref(),
            (!raw_vnum.is_empty()).then_some(raw_vnum.as_str()),
        )
        .unwrap_or_else(|| raw_vnum.clone());

        let norm = normalize_vehicle_number(&vnum).unwrap_or_default();
        let gkey = if !norm.is_empty() {
            norm.clone()
        } else if !vid.is_empty() {
            format!("vid:{}", vid.to_ascii_lowercase())
        } else {
            continue;
        };
        if let Some(entry) = groups.get_mut(&gkey) {
            if entry.db_id.is_none() {
                entry.db_id = v.id;
            }
            push_unique_plate(&mut entry.searchable_plates, &raw_vnum);
            if let Some(ref curr) = from_current {
                push_unique_plate(&mut entry.searchable_plates, curr);
            }
            continue;
        }
        let branch = extract_sangh_branch_from_resource(v).unwrap_or_else(|| {
            s_opt(inner.get("SanghBranch").or_else(|| inner.get("sanghBranch")))
        });
        let branch_lower = normalize_key(&branch);
        if !caller.is_super_admin && !caller.all_branches {
            let Some(ref allowed_tenant) = caller.tenant_sangh_branch else {
                continue;
            };
            if branch.trim().is_empty() || !sangh_branch_list_matches(allowed_tenant, &branch) {
                continue;
            }
        }
        if !caller.is_super_admin && !caller.allowed_branch_ids.is_empty() {
            let vb_id = extract_string_or_int(inner.get("branchId")).unwrap_or_default();
            let hit = caller.allowed_branch_ids.iter().any(|bid| {
                (!vb_id.is_empty() && vb_id.eq_ignore_ascii_case(bid.trim()))
                    || (!branch_lower.is_empty() && branch_lower == normalize_key(bid))
            });
            if !hit {
                continue;
            }
        }
        if !caller.is_admin {
            if let Some(ref assigned) = caller.assigned_branch_lower {
                if !branch_lower.is_empty() && branch_lower != *assigned {
                    continue;
                }
            }
        }
        let owner = inner
            .get("Owners")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .map(|o| s_opt(o.get("Name").or_else(|| o.get("name"))))
            .unwrap_or_else(|| s_opt(inner.get("OwnerName")));
        let phone = inner
            .get("Owners")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .map(|o| s_opt(o.get("Phone").or_else(|| o.get("phone"))))
            .unwrap_or_else(|| s_opt(inner.get("Phone")));
        let address = s_opt(inner.get("Address").or_else(|| inner.get("address")));
        let vtype = s_opt(inner.get("VehicleType").or_else(|| inner.get("vehicleType")));
        let mut mno = member_by_norm
            .get(&norm)
            .cloned()
            .or_else(|| {
                normalize_vehicle_number(&raw_vnum).and_then(|n| member_by_norm.get(&n).cloned())
            })
            .or_else(|| member_by_vid.get(&vid.to_ascii_lowercase()).cloned())
            .unwrap_or_default();
        if mno.is_empty() {
            if let Some(ref lookup) = assignment_lookup {
                let vids_buf = if !vid.is_empty() {
                    vec![vid.as_str()]
                } else {
                    Vec::new()
                };
                let plates_buf = [vnum.as_str(), raw_vnum.as_str()];
                let dynamic_branch_slug;
                let tenant_slug_opt = if let Some(ref ts) = caller_tenant_slug {
                    Some(ts.as_str())
                } else if !branch.trim().is_empty() {
                    dynamic_branch_slug = normalize_tenant_slug(&branch);
                    Some(dynamic_branch_slug.as_str())
                } else {
                    None
                };
                if let Some(m) = lookup.lookup(tenant_slug_opt, v.id, &vids_buf, &plates_buf) {
                    mno = m.to_string();
                }
            }
        }
        let mut searchable_plates = Vec::new();
        push_unique_plate(&mut searchable_plates, &vnum);
        push_unique_plate(&mut searchable_plates, &raw_vnum);
        if let Some(ref curr) = from_current {
            push_unique_plate(&mut searchable_plates, curr);
        }
        groups.insert(
            gkey.clone(),
            GroupAcc {
                db_id: v.id,
                vehicle_key: gkey,
                vehicle_number: vnum,
                vehicle_id: vid,
                member_number: mno,
                owner_name: owner,
                phone,
                address,
                vehicle_type: vtype,
                branch_name: branch,
                searchable_plates,
                receipts: Vec::new(),
            },
        );
    }

    let mut search_rows = Vec::with_capacity(groups.len());
    for g in groups.into_values() {
        let id = if !g.vehicle_number.is_empty() {
            g.vehicle_number.clone()
        } else {
            g.vehicle_key
        };
        let searchable_plates_search = g
            .searchable_plates
            .iter()
            .map(|p| normalize_vehicle_search(p))
            .collect();
        let searchable_plates_norm = g.searchable_plates.iter().map(|p| normalize_key(p)).collect();
        let mut receipt_norm_set: FxHashSet<String> = FxHashSet::default();
        for r in &g.receipts {
            if !r.receipt_number.is_empty() {
                receipt_norm_set.insert(normalize_key(&r.receipt_number));
            }
            if !r.branch_name.is_empty() {
                receipt_norm_set.insert(normalize_key(&r.branch_name));
            }
            if !r.payment_method.is_empty() {
                receipt_norm_set.insert(normalize_key(&r.payment_method));
            }
            if !r.customer_name.is_empty() {
                receipt_norm_set.insert(normalize_key(&r.customer_name));
            }
            for it in &r.items {
                if !it.fee_title.is_empty() {
                    receipt_norm_set.insert(normalize_key(&it.fee_title));
                }
            }
        }
        search_rows.push(PrebuiltMemberSearchRow {
            db_id: g.db_id,
            id,
            member_number_norm: normalize_key(&g.member_number),
            owner_name_norm: normalize_key(&g.owner_name),
            phone_norm: normalize_key(&g.phone),
            address_norm: normalize_key(&g.address),
            vehicle_type_norm: normalize_key(&g.vehicle_type),
            branch_name_norm: normalize_key(&g.branch_name),
            vehicle_number: g.vehicle_number,
            vehicle_id: g.vehicle_id,
            member_number: g.member_number,
            owner_name: g.owner_name,
            phone: g.phone,
            address: g.address,
            vehicle_type: g.vehicle_type,
            branch_name: g.branch_name,
            transaction_count: g.receipts.len(),
            searchable_plates_search,
            searchable_plates_norm,
            receipt_search_norms: receipt_norm_set.into_iter().collect(),
        });
    }

    search_rows.sort_by(|a, b| {
        b.transaction_count
            .cmp(&a.transaction_count)
            .then_with(|| a.vehicle_number.cmp(&b.vehicle_number))
    });

    PrebuiltMemberTransactionsData {
        assignment_lookup,
        search_rows,
        member_meta_by_vid,
        member_meta_by_norm,
        member_meta_by_no,
    }
}

pub fn search_member_transactions_prebuilt(
    query: &MemberSearchQuery,
    prebuilt: &PrebuiltMemberTransactionsData,
    histories: &[&DatabaseResource],
) -> Vec<MemberSearchCandidate> {
    let q_raw = query.q.as_deref().map(str::trim).unwrap_or("");
    if q_raw.is_empty() {
        return Vec::new();
    }
    let q_key = normalize_key(q_raw);
    let q_plate = normalize_vehicle_search(q_raw);
    let search_expansion = VehicleSearchExpansion::from_histories(histories.iter().copied(), q_raw);

    let mut out = Vec::with_capacity(50);
    for g in &prebuilt.search_rows {
        let plate_hit = (!q_plate.is_empty()
            && g.searchable_plates_search.iter().any(|p| p.contains(&q_plate)))
            || g.searchable_plates_norm.iter().any(|p| p.contains(&q_key))
            || search_expansion.matches_identifiers(
                g.db_id,
                (!g.vehicle_id.is_empty()).then_some(g.vehicle_id.as_str()),
                (!g.vehicle_number.is_empty()).then_some(g.vehicle_number.as_str()),
            );
        let field_match = plate_hit
            || (!g.member_number_norm.is_empty() && g.member_number_norm.contains(&q_key))
            || (!g.owner_name_norm.is_empty() && g.owner_name_norm.contains(&q_key))
            || (!g.phone_norm.is_empty() && g.phone_norm.contains(&q_key))
            || (!g.address_norm.is_empty() && g.address_norm.contains(&q_key))
            || (!g.vehicle_type_norm.is_empty() && g.vehicle_type_norm.contains(&q_key))
            || (!g.branch_name_norm.is_empty() && g.branch_name_norm.contains(&q_key))
            || g.receipt_search_norms.iter().any(|n| n.contains(&q_key));
        if field_match {
            out.push(MemberSearchCandidate {
                id: g.id.clone(),
                vehicle_number: g.vehicle_number.clone(),
                member_number: g.member_number.clone(),
                owner_name: g.owner_name.clone(),
                phone: g.phone.clone(),
                address: g.address.clone(),
                vehicle_type: g.vehicle_type.clone(),
                branch_name: g.branch_name.clone(),
                transaction_count: g.transaction_count,
            });
            if out.len() >= 50 {
                break;
            }
        }
    }
    out
}

pub fn compute_member_transactions_prebuilt(
    vehicle_key: &str,
    query: &MemberTransactionsQuery,
    caller: &CallerBranchContext,
    index: &ReportIndex,
    aliases: &VehicleAliasMap,
    prebuilt: &PrebuiltMemberTransactionsData,
    vri: Option<&VehicleReadIndex>,
    vehicles_by_id: Option<&HashMap<i32, DatabaseResource>>,
    vehicles_fallback: &[&DatabaseResource],
    latest_plates: Option<&VehicleHistoryLatestNumberIndex>,
    histories: &[&DatabaseResource],
    paginate_rows: bool,
) -> MemberTransactionsResponse {
    let page = query.page.unwrap_or(1);
    let page_size = query.page_size.unwrap_or(100).clamp(1, 200);
    let vk_trimmed = vehicle_key.trim();
    let vk_norm = normalize_vehicle_number(vk_trimmed).unwrap_or_default();

    let resolved = aliases
        .resolve(Some(vk_trimmed), None)
        .or_else(|| aliases.resolve(None, Some(vk_trimmed)));
    let mut match_ids: HashSet<String> = HashSet::new();
    let mut match_norms: HashSet<String> = HashSet::new();
    if !vk_trimmed.is_empty() {
        match_ids.insert(vk_trimmed.to_ascii_lowercase());
    }
    if !vk_norm.is_empty() {
        match_norms.insert(vk_norm);
    }
    let search_expansion =
        VehicleSearchExpansion::from_histories(histories.iter().copied(), vk_trimmed);
    for id in &search_expansion.matched_vehicle_ids {
        match_ids.insert(id.to_ascii_lowercase());
    }
    for n in &search_expansion.matched_norm_numbers {
        match_norms.insert(n.clone());
    }
    for c in &search_expansion.matched_canonical_norms {
        match_norms.insert(c.clone());
    }

    let mut resolved_vid = String::new();
    let mut resolved_vnum = vk_trimmed.to_string();
    let mut resolved_vtype = String::new();
    let mut resolved_owner = String::new();
    let mut resolved_branch = String::new();
    let mut matched_vehicle_db_id = None;

    if let Some(res) = resolved {
        let t = res.target;
        matched_vehicle_db_id = t.db_id;
        if !t.vehicle_id.is_empty() {
            resolved_vid = t.vehicle_id.clone();
            match_ids.insert(t.vehicle_id.to_ascii_lowercase());
        }
        for pid in &t.previous_vehicle_ids {
            match_ids.insert(pid.trim().to_ascii_lowercase());
        }
        if !t.vehicle_number.is_empty() {
            resolved_vnum = t.vehicle_number.clone();
        }
        if !t.norm_vehicle_number.is_empty() {
            match_norms.insert(t.norm_vehicle_number.clone());
        }
        for pnum in &t.previous_vehicle_numbers {
            if let Some(n) = normalize_vehicle_number(pnum) {
                match_norms.insert(n);
            }
        }
        resolved_vtype = t.vehicle_type.clone();
        resolved_owner = t.owner_name.clone();
        resolved_branch = t.sangh_branch.clone();
    }

    let matched_vehicle_res: Option<&DatabaseResource> = if let (Some(vri), Some(vmap)) =
        (vri.filter(|v| v.built), vehicles_by_id)
    {
        let pv_allowed = |pv: &narayani_storage::ProjectedVehicle| -> bool {
            caller.is_super_admin
                || caller.all_branches
                || caller.tenant_sangh_branch.as_deref().is_some_and(|ab| {
                    pv.sangh_branch_opt
                        .as_deref()
                        .is_some_and(|b| sangh_branch_list_matches(ab, b))
                })
        };
        let mut found_db_id = None;
        if let Some(did) = matched_vehicle_db_id {
            if let Some(&idx) = vri.by_db_id.get(&did) {
                if pv_allowed(&vri.vehicles[idx]) {
                    found_db_id = Some(did);
                }
            }
        }
        if found_db_id.is_none() {
            for &did in &search_expansion.matched_db_ids {
                if let Some(&idx) = vri.by_db_id.get(&did) {
                    if pv_allowed(&vri.vehicles[idx]) {
                        found_db_id = Some(did);
                        break;
                    }
                }
            }
        }
        if found_db_id.is_none() {
            'outer_vid: for id in &match_ids {
                if let Some(idxs) = vri.by_vehicle_id.get(id) {
                    for &idx in idxs {
                        if pv_allowed(&vri.vehicles[idx]) {
                            found_db_id = Some(vri.vehicles[idx].db_id);
                            break 'outer_vid;
                        }
                    }
                }
            }
        }
        if found_db_id.is_none() {
            'outer_plate: for p in &match_norms {
                if let Some(idxs) = vri.by_plate_norm.get(p) {
                    for &idx in idxs {
                        if pv_allowed(&vri.vehicles[idx]) {
                            found_db_id = Some(vri.vehicles[idx].db_id);
                            break 'outer_plate;
                        }
                    }
                }
            }
        }
        found_db_id.and_then(|did| vmap.get(&did))
    } else {
        vehicles_fallback.iter().copied().find(|v| {
            if matched_vehicle_db_id.is_some_and(|did| v.id == Some(did)) {
                return true;
            }
            if search_expansion.matches_vehicle_resource(v) {
                return true;
            }
            v.inner_content.as_ref().is_some_and(|inner| {
                let vid = extract_string_or_int(inner.get("VehicleId"))
                    .or_else(|| extract_string_or_int(inner.get("vehicleId")))
                    .map(|s| s.to_ascii_lowercase());
                let norm = s_opt(
                    inner
                        .get("VehicleNumber")
                        .or_else(|| inner.get("vehicleNumber")),
                );
                let pnorm = normalize_vehicle_number(&norm).unwrap_or_default();
                vid.is_some_and(|id| match_ids.contains(&id))
                    || (!pnorm.is_empty() && match_norms.contains(&pnorm))
            })
        })
    };
    let matched_vehicle_inner = matched_vehicle_res.and_then(|v| v.inner_content.as_ref());
    if matched_vehicle_db_id.is_none() {
        matched_vehicle_db_id = matched_vehicle_res.and_then(|v| v.id);
    }
    if resolved_vid.is_empty() {
        if let Some(vi) = matched_vehicle_inner {
            if let Some(vid) = extract_string_or_int(vi.get("VehicleId"))
                .or_else(|| extract_string_or_int(vi.get("vehicleId")))
            {
                resolved_vid = vid;
            }
        }
    }
    if resolved_vnum == vk_trimmed {
        if let Some(vi) = matched_vehicle_inner {
            let vnum = s_opt(vi.get("VehicleNumber").or_else(|| vi.get("vehicleNumber")));
            if !vnum.is_empty() {
                resolved_vnum = vnum;
            }
        }
    }

    let candidate_receipt_ids = index.receipt_ids_for_vehicle_and_uids(
        &search_expansion.matched_vehicle_uids,
        &match_ids,
        &search_expansion.matched_db_ids,
        &match_norms,
    );
    let mut matched_receipts: Vec<&ProjectedReceipt> = candidate_receipt_ids
        .into_iter()
        .filter_map(|id| index.receipts.get(&id))
        .filter(|r| {
            !r.is_ignored
                && !r.billing_type.eq_ignore_ascii_case("GENERAL")
                && caller.matches_receipt(r, None)
        })
        .map(|arc| arc.as_ref())
        .collect();

    matched_receipts.sort_by(|a, b| {
        a.payment_date
            .cmp(&b.payment_date)
            .then_with(|| a.receipt_id.cmp(&b.receipt_id))
    });

    let member_hit = match_ids
        .iter()
        .find_map(|id| prebuilt.member_meta_by_vid.get(id))
        .or_else(|| {
            match_norms
                .iter()
                .find_map(|n| prebuilt.member_meta_by_norm.get(n))
        })
        .or_else(|| {
            (!vk_trimmed.is_empty())
                .then(|| prebuilt.member_meta_by_no.get(vk_trimmed))
                .flatten()
        });
    let (mut member_number, m_billing_date, m_period_start, m_expiry_date) = match member_hit {
        Some((mno, mb, mp, me)) => (mno.clone(), mb.clone(), mp.clone(), me.clone()),
        None => (String::new(), String::new(), String::new(), String::new()),
    };

    let mut total_paid = 0.0;
    let mut total_extra = 0.0;
    let mut last_printed_at_ref: Option<&str> = None;
    let mut last_billing_date_ref: Option<&str> = None;
    let mut last_period_start_ref: Option<&str> = None;
    let mut last_period_end_ref: Option<&str> = None;
    let mut latest_operator = String::new();
    let mut latest_phone = String::new();
    let mut latest_address = String::new();

    let mut all_rows: Vec<MemberTransactionRow> = Vec::with_capacity(matched_receipts.len());
    let mut cat_cache: FxHashMap<&str, String> = FxHashMap::default();
    let mut ibuf = itoa::Buffer::new();
    for r in &matched_receipts {
        let items_sum: f64 = r.items.iter().map(|i| i.amount).sum();
        let extra = (r.total_amount - items_sum).max(0.0);
        if r.is_paid {
            total_paid += r.total_amount;
            total_extra += extra;
        }
        let is_cancelled = is_receipt_cancelled_status(&r.status);
        if let Some(lp) = r.last_printed_at.as_deref() {
            last_printed_at_ref = Some(lp);
        }
        if !is_cancelled && !r.billing_date_str.is_empty() {
            last_billing_date_ref = Some(r.billing_date_str.as_str());
        }
        if !is_cancelled && !r.period_start_str.is_empty() {
            last_period_start_ref = Some(r.period_start_str.as_str());
        }
        if !is_cancelled && !r.period_end_str.is_empty() {
            if last_period_end_ref.is_none_or(|prev| r.period_end_str.as_str() > prev) {
                last_period_end_ref = Some(r.period_end_str.as_str());
            }
        }
        if !r.customer_name.is_empty() {
            resolved_owner = r.customer_name.clone();
        }
        if !r.operator_name.is_empty() {
            latest_operator = r.operator_name.clone();
        }
        if !r.customer_phone.is_empty() {
            latest_phone = r.customer_phone.clone();
        }
        if !r.address.is_empty() {
            latest_address = r.address.clone();
        }
        if resolved_vtype.is_empty() && !r.vehicle_type.is_empty() {
            resolved_vtype = r.vehicle_type.clone();
        }
        if resolved_branch.is_empty() && !r.branch_name.is_empty() {
            resolved_branch = r.branch_name.clone();
        }
        if resolved_vid.is_empty() && !r.vehicle_id.is_empty() {
            resolved_vid = r.vehicle_id.clone();
        }
        let user_name = if !r.created_by_name.is_empty() {
            r.created_by_name.clone()
        } else {
            r.created_by_username.clone()
        };
        let row_current_plate = latest_plates
            .and_then(|idx| {
                idx.resolve_latest_vehicle_number(
                    None,
                    (!r.vehicle_id.is_empty()).then_some(r.vehicle_id.as_str()),
                    (!r.vehicle_number.is_empty()).then_some(r.vehicle_number.as_str()),
                )
            })
            .unwrap_or(r.vehicle_number.as_str())
            .to_string();
        let row_billing_cat = cat_cache
            .entry(r.vehicle_type.as_str())
            .or_insert_with(|| {
                index.resolve_category_for_tenant(
                    caller.tenant_sangh_branch.as_deref(),
                    &r.vehicle_type,
                )
            })
            .clone();
        all_rows.push(MemberTransactionRow {
            receipt_id: ibuf.format(r.receipt_id).to_string(),
            receipt_number: r.receipt_number.clone(),
            vehicle_number: r.vehicle_number.clone(),
            current_vehicle_number: row_current_plate,
            vehicle_type: r.vehicle_type.clone(),
            billing_category: row_billing_cat,
            tqms_vehicle_type: r.vehicle_type.clone(),
            payment_date: r.payment_date_str.clone(),
            billing_date: r.billing_date_str.clone(),
            period_start: r.period_start_str.clone(),
            period_end: r.period_end_str.clone(),
            valid_until: r.period_end_str.clone(),
            billing_months: r.billing_months,
            payment_method: r.payment_method.clone(),
            branch_name: r.branch_name.clone(),
            user_name,
            fiscal_year: r.fiscal_year_canonical.clone(),
            status: r.status.clone(),
            note: r.note.clone(),
            items_sum: round2(items_sum),
            extra_amount: round2(extra),
            total_amount: if r.is_paid { round2(r.total_amount) } else { 0.0 },
        });
    }
    let last_printed_at = last_printed_at_ref.map(str::to_string);
    let last_billing_date = last_billing_date_ref
        .map(str::to_string)
        .unwrap_or(m_billing_date);
    let last_period_start = last_period_start_ref
        .map(str::to_string)
        .unwrap_or(m_period_start);
    let last_period_end = last_period_end_ref
        .map(str::to_string)
        .unwrap_or(m_expiry_date);

    if let Some(vi) = matched_vehicle_inner {
        let vi_addr = s_opt(vi.get("Address").or_else(|| vi.get("address")));
        if !vi_addr.is_empty() {
            latest_address = vi_addr;
        }
        let vi_owner = s_opt(vi.get("ownerName").or_else(|| vi.get("OwnerName")));
        if !vi_owner.is_empty() {
            resolved_owner = vi_owner;
        }
        let vi_op = s_opt(vi.get("sanchalakName").or_else(|| vi.get("operatorName")));
        if !vi_op.is_empty() {
            latest_operator = vi_op;
        }
        let vi_phone = s_opt(vi.get("phone").or_else(|| vi.get("smsPhone")));
        if !vi_phone.is_empty() {
            latest_phone = vi_phone;
        }
        if let Some(owners) = vi.get("Owners").or_else(|| vi.get("owners")).and_then(Value::as_array) {
            let has_explicit_role = owners.iter().any(|o| {
                let ot = s_opt(o.get("Type").or_else(|| o.get("type")).or_else(|| o.get("role"))).to_ascii_lowercase();
                ot.contains("sanchalak")
                    || ot.contains("operator")
                    || ot.contains("main")
                    || ot.contains("dhani")
                    || o.get("isSanchalak").and_then(Value::as_bool) == Some(true)
                    || o.get("IsSanchalak").and_then(Value::as_bool) == Some(true)
                    || o.get("isOperator").and_then(Value::as_bool) == Some(true)
                    || o.get("IsOperator").and_then(Value::as_bool) == Some(true)
            });
            let (dhani_opt, sanchalak_opt) = if owners.len() >= 2 && !has_explicit_role {
                (owners.get(1), owners.first())
            } else {
                let s = owners.iter().find(|o| {
                    let ot = s_opt(o.get("Type").or_else(|| o.get("type")).or_else(|| o.get("role"))).to_ascii_lowercase();
                    ot.contains("sanchalak")
                        || ot.contains("operator")
                        || o.get("isSanchalak").and_then(Value::as_bool) == Some(true)
                        || o.get("IsSanchalak").and_then(Value::as_bool) == Some(true)
                });
                let d = owners
                    .iter()
                    .find(|o| {
                        let ot = s_opt(o.get("Type").or_else(|| o.get("type")).or_else(|| o.get("role"))).to_ascii_lowercase();
                        ot.contains("main") || ot.contains("dhani")
                    })
                    .or_else(|| owners.first());
                (d, s)
            };
            if let Some(d) = dhani_opt {
                let dn = s_opt(d.get("Name").or_else(|| d.get("name")));
                if !dn.is_empty() {
                    resolved_owner = dn;
                }
                let dp = s_opt(d.get("Phone").or_else(|| d.get("phone")).or_else(|| d.get("Mobile")).or_else(|| d.get("mobile")));
                if !dp.is_empty() {
                    latest_phone = dp;
                }
                let da = s_opt(d.get("Address").or_else(|| d.get("address")));
                if !da.is_empty() {
                    latest_address = da;
                }
            }
            if let Some(s) = sanchalak_opt {
                let sn = s_opt(s.get("Name").or_else(|| s.get("name")));
                if !sn.is_empty() {
                    latest_operator = sn;
                }
                if latest_phone.is_empty() {
                    let sp = s_opt(s.get("Phone").or_else(|| s.get("phone")));
                    if !sp.is_empty() {
                        latest_phone = sp;
                    }
                }
                if latest_address.is_empty() {
                    let sa = s_opt(s.get("Address").or_else(|| s.get("address")));
                    if !sa.is_empty() {
                        latest_address = sa;
                    }
                }
            }
        }
    }

    let from_history = latest_plates.and_then(|idx| {
        idx.resolve_latest_vehicle_number(
            matched_vehicle_db_id,
            (!resolved_vid.is_empty()).then_some(resolved_vid.as_str()),
            (!resolved_vnum.is_empty()).then_some(resolved_vnum.as_str()),
        )
        .or_else(|| {
            (!vk_trimmed.is_empty() && vk_trimmed != resolved_vnum)
                .then(|| idx.resolve_latest_vehicle_number(None, None, Some(vk_trimmed)))
                .flatten()
        })
    });
    let from_current = matched_vehicle_inner.and_then(extract_current_vehicle_number_field);
    let display_vnum = pick_preferred_display_vehicle_number(
        from_history,
        from_current.as_deref(),
        (!resolved_vnum.is_empty()).then_some(resolved_vnum.as_str()),
    )
    .unwrap_or(resolved_vnum);

    if member_number.is_empty() {
        if let Some(ref lookup) = prebuilt.assignment_lookup {
            let tenant_slug_opt = caller
                .tenant_sangh_branch
                .as_deref()
                .and_then(primary_sangh_branch)
                .map(|b| normalize_tenant_slug(&b))
                .or_else(|| {
                    (!resolved_branch.is_empty())
                        .then(|| normalize_tenant_slug(&resolved_branch))
                });
            let vids: Vec<&str> = match_ids.iter().map(String::as_str).collect();
            let plates: Vec<&str> = match_norms.iter().map(String::as_str).collect();
            member_number = lookup
                .lookup(tenant_slug_opt.as_deref(), matched_vehicle_db_id, &vids, &plates)
                .map(str::to_string)
                .unwrap_or_default();
        }
    }

    let category =
        index.resolve_category_for_tenant(caller.tenant_sangh_branch.as_deref(), &resolved_vtype);
    let compliance = extract_compliance(matched_vehicle_inner);
    let (rows, pagination) = if paginate_rows {
        paginate(&all_rows, page, page_size, 200)
    } else {
        let total = all_rows.len();
        (
            all_rows,
            PaginationMeta {
                page: 1,
                page_size: total.max(1),
                total,
                total_pages: usize::from(total > 0),
            },
        )
    };

    MemberTransactionsResponse {
        profile: MemberProfileDto {
            vehicle_number: display_vnum,
            vehicle_id: resolved_vid,
            member_number,
            billing_date: last_billing_date,
            period_start: last_period_start,
            expiry_date: last_period_end,
            sawari_dhani_name: resolved_owner,
            sanchalak_name: latest_operator,
            phone: latest_phone,
            address: latest_address,
            vehicle_type: resolved_vtype.clone(),
            billing_category: category.clone(),
            tqms_vehicle_type: resolved_vtype,
            category,
            branch_name: resolved_branch,
            last_printed_at,
            compliance,
        },
        total_paid: round2(total_paid),
        total_extra: round2(total_extra),
        rows,
        pagination,
    }
}

pub fn json_empty_member_search() -> Value {
    json!([])
}
