use arc_swap::ArcSwap;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::audit::{AuditAction, AuditOutcome, AuditTrailEntry};
use crate::log::{ActionLogEntry, ResourceActionKind};

pub const MAX_LOGIN_HISTORY_PER_USER: usize = 50;
const COALESCE_WINDOW_MS: i64 = 2_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UserLoginEvent {
    pub timestamp: String,
    #[serde(skip)]
    pub timestamp_epoch_ms: i64,
    pub success: bool,
    pub outcome: String,
    pub status_code: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ip_address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audit_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_log_id: Option<String>,
    pub source: &'static str,
}

#[derive(Debug, Clone)]
pub struct UserLoginSummary {
    pub last_login: Option<UserLoginEvent>,
    pub last_successful_login: Option<UserLoginEvent>,
    pub last_login_epoch_ms: i64,
    pub total_logins: usize,
    pub successful_logins: usize,
    pub failed_logins: usize,
    pub history: Vec<UserLoginEvent>,
}

impl Default for UserLoginSummary {
    fn default() -> Self {
        Self {
            last_login: None,
            last_successful_login: None,
            last_login_epoch_ms: i64::MIN,
            total_logins: 0,
            successful_logins: 0,
            failed_logins: 0,
            history: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct UserLoginSnapshot {
    pub version: u64,
    pub by_user_id: HashMap<i32, Arc<UserLoginSummary>>,
    pub by_email: HashMap<String, Arc<UserLoginSummary>>,
}

impl UserLoginSnapshot {
    #[inline]
    pub fn lookup(&self, user_id: Option<i32>, email_lower: &str) -> Option<&Arc<UserLoginSummary>> {
        if let Some(uid) = user_id {
            if let Some(summary) = self.by_user_id.get(&uid) {
                return Some(summary);
            }
        }
        if !email_lower.is_empty() {
            if let Some(summary) = self.by_email.get(email_lower) {
                return Some(summary);
            }
        }
        None
    }
}

#[derive(Debug, Clone, Default)]
struct UserBucket {
    user_ids: HashSet<i32>,
    emails: HashSet<String>,
    seen_audit_ids: HashSet<String>,
    seen_action_ids: HashSet<String>,
    last_login: Option<UserLoginEvent>,
    last_successful_login: Option<UserLoginEvent>,
    total_logins: usize,
    successful_logins: usize,
    failed_logins: usize,
    /// Stored newest-first, capped at MAX_LOGIN_HISTORY_PER_USER.
    history: Vec<UserLoginEvent>,
    /// Unpaired historical events evicted beyond MAX_LOGIN_HISTORY_PER_USER, used solely so
    /// re-hydrating audit + action logs beyond 50 entries does not double-count totals.
    evicted_unpaired_audit: Vec<(i64, u16)>,
    evicted_unpaired_action: Vec<(i64, u16)>,
    summary: Arc<UserLoginSummary>,
}

impl UserBucket {
    fn recompute_summary(&mut self) {
        self.last_login = self.history.first().cloned();
        self.last_successful_login = self.history.iter().find(|e| e.success).cloned();
        let last_login_epoch_ms = self
            .last_login
            .as_ref()
            .map(|e| e.timestamp_epoch_ms)
            .unwrap_or(i64::MIN);
        self.summary = Arc::new(UserLoginSummary {
            last_login: self.last_login.clone(),
            last_successful_login: self.last_successful_login.clone(),
            last_login_epoch_ms,
            total_logins: self.total_logins,
            successful_logins: self.successful_logins,
            failed_logins: self.failed_logins,
            history: self.history.clone(),
        });
    }

    fn insert_event(&mut self, incoming: UserLoginEvent) -> bool {
        if let Some(ref aid) = incoming.audit_id {
            if !self.seen_audit_ids.insert(aid.clone()) {
                return false;
            }
        }
        if let Some(ref lid) = incoming.action_log_id {
            if !self.seen_action_ids.insert(lid.clone()) {
                return false;
            }
        }

        // 1. Try coalescing with an existing event in `history`.
        let incoming_is_audit = incoming.audit_id.is_some() && incoming.action_log_id.is_none();
        let incoming_is_action = incoming.action_log_id.is_some() && incoming.audit_id.is_none();

        if incoming_is_audit || incoming_is_action {
            if let Some(existing) = self.history.iter_mut().find(|e| {
                e.status_code == incoming.status_code
                    && (e.timestamp_epoch_ms - incoming.timestamp_epoch_ms).abs()
                        <= COALESCE_WINDOW_MS
                    && ((incoming_is_audit && e.audit_id.is_none() && e.action_log_id.is_some())
                        || (incoming_is_action
                            && e.action_log_id.is_none()
                            && e.audit_id.is_some()))
            }) {
                merge_events(existing, incoming);
                self.recompute_summary();
                return true;
            }
        }

        // 2. Try coalescing against evicted historical markers (> MAX_LOGIN_HISTORY_PER_USER)
        // so totals remain accurate without double counting.
        if incoming_is_audit {
            if let Some(pos) = self.evicted_unpaired_action.iter().position(|(ts, code)| {
                *code == incoming.status_code
                    && (*ts - incoming.timestamp_epoch_ms).abs() <= COALESCE_WINDOW_MS
            }) {
                self.evicted_unpaired_action.swap_remove(pos);
                return false;
            }
        } else if incoming_is_action {
            if let Some(pos) = self.evicted_unpaired_audit.iter().position(|(ts, code)| {
                *code == incoming.status_code
                    && (*ts - incoming.timestamp_epoch_ms).abs() <= COALESCE_WINDOW_MS
            }) {
                self.evicted_unpaired_audit.swap_remove(pos);
                return false;
            }
        }

        // 3. Record as a new distinct login attempt.
        self.total_logins += 1;
        if incoming.success {
            self.successful_logins += 1;
        } else {
            self.failed_logins += 1;
        }

        let pos = self
            .history
            .binary_search_by(|probe| compare_events_newest_first(probe, &incoming))
            .unwrap_or_else(|idx| idx);
        self.history.insert(pos, incoming);

        while self.history.len() > MAX_LOGIN_HISTORY_PER_USER {
            if let Some(evicted) = self.history.pop() {
                if evicted.audit_id.is_some() && evicted.action_log_id.is_none() {
                    self.evicted_unpaired_audit
                        .push((evicted.timestamp_epoch_ms, evicted.status_code));
                } else if evicted.action_log_id.is_some() && evicted.audit_id.is_none() {
                    self.evicted_unpaired_action
                        .push((evicted.timestamp_epoch_ms, evicted.status_code));
                }
            }
        }

        self.recompute_summary();
        true
    }
}

#[inline]
fn compare_events_newest_first(a: &UserLoginEvent, b: &UserLoginEvent) -> std::cmp::Ordering {
    b.timestamp_epoch_ms
        .cmp(&a.timestamp_epoch_ms)
        .then_with(|| b.timestamp.cmp(&a.timestamp))
        .then_with(|| b.audit_id.cmp(&a.audit_id))
        .then_with(|| b.action_log_id.cmp(&a.action_log_id))
}

fn merge_events(target: &mut UserLoginEvent, incoming: UserLoginEvent) {
    let incoming_has_action_log = incoming.action_log_id.is_some();
    if target.audit_id.is_none() {
        target.audit_id = incoming.audit_id;
    }
    if target.action_log_id.is_none() {
        target.action_log_id = incoming.action_log_id;
    }
    if target.ip_address.is_none() {
        target.ip_address = incoming.ip_address;
    }
    if target.user_agent.is_none() {
        target.user_agent = incoming.user_agent;
    }
    if target.branch.is_none() {
        target.branch = incoming.branch;
    }
    if target.role.is_none() {
        target.role = incoming.role;
    }
    if target.duration_ms.is_none() {
        target.duration_ms = incoming.duration_ms;
    }
    if target.details.is_none() {
        target.details = incoming.details;
    } else if incoming_has_action_log {
        if let Some(d) = incoming.details {
            target.details = Some(d);
        }
    }
    if target.audit_id.is_some() && target.action_log_id.is_some() {
        target.source = "audit+action_log";
    }
}

#[derive(Debug, Default)]
struct UserLoginMutableState {
    next_bucket_id: u64,
    buckets: HashMap<u64, UserBucket>,
    by_user_id: HashMap<i32, u64>,
    by_email: HashMap<String, u64>,
}

impl UserLoginMutableState {
    fn resolve_or_create_bucket(
        &mut self,
        user_id: Option<i32>,
        email_lower: Option<&str>,
    ) -> Option<u64> {
        let normalized_uid = user_id.filter(|&id| id > 0);
        let normalized_email = email_lower.filter(|s| !s.is_empty());
        if normalized_uid.is_none() && normalized_email.is_none() {
            return None;
        }

        let uid_bucket = normalized_uid.and_then(|u| self.by_user_id.get(&u).copied());
        let email_bucket = normalized_email.and_then(|e| self.by_email.get(e).copied());

        let bucket_id = match (uid_bucket, email_bucket) {
            (Some(ub), Some(eb)) if ub == eb => ub,
            (Some(ub), Some(eb)) => {
                // Merge email_bucket into uid_bucket so both keys converge on one summary.
                if let Some(other) = self.buckets.remove(&eb) {
                    for uid in other.user_ids {
                        self.by_user_id.insert(uid, ub);
                        if let Some(target) = self.buckets.get_mut(&ub) {
                            target.user_ids.insert(uid);
                        }
                    }
                    for em in other.emails {
                        self.by_email.insert(em.clone(), ub);
                        if let Some(target) = self.buckets.get_mut(&ub) {
                            target.emails.insert(em);
                        }
                    }
                    if let Some(target) = self.buckets.get_mut(&ub) {
                        target.evicted_unpaired_audit.extend(other.evicted_unpaired_audit);
                        target.evicted_unpaired_action.extend(other.evicted_unpaired_action);
                        for ev in other.history {
                            target.insert_event(ev);
                        }
                        target.seen_audit_ids.extend(other.seen_audit_ids);
                        target.seen_action_ids.extend(other.seen_action_ids);
                    }
                }
                ub
            }
            (Some(ub), None) => ub,
            (None, Some(eb)) => eb,
            (None, None) => {
                let id = self.next_bucket_id;
                self.next_bucket_id += 1;
                self.buckets.insert(id, UserBucket::default());
                id
            }
        };

        if let Some(bucket) = self.buckets.get_mut(&bucket_id) {
            if let Some(uid) = normalized_uid {
                bucket.user_ids.insert(uid);
                self.by_user_id.insert(uid, bucket_id);
            }
            if let Some(em) = normalized_email {
                let owned = em.to_string();
                bucket.emails.insert(owned.clone());
                self.by_email.insert(owned, bucket_id);
            }
        }

        Some(bucket_id)
    }

    fn build_snapshot(&self, version: u64) -> UserLoginSnapshot {
        let mut by_user_id = HashMap::with_capacity(self.by_user_id.len());
        for (&uid, &bid) in &self.by_user_id {
            if let Some(bucket) = self.buckets.get(&bid) {
                by_user_id.insert(uid, Arc::clone(&bucket.summary));
            }
        }
        let mut by_email = HashMap::with_capacity(self.by_email.len());
        for (email, &bid) in &self.by_email {
            if let Some(bucket) = self.buckets.get(&bid) {
                by_email.insert(email.clone(), Arc::clone(&bucket.summary));
            }
        }
        UserLoginSnapshot {
            version,
            by_user_id,
            by_email,
        }
    }
}

pub struct UserLoginIndex {
    write_lock: Mutex<UserLoginMutableState>,
    snapshot: ArcSwap<UserLoginSnapshot>,
    version: AtomicU64,
}

impl Default for UserLoginIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl UserLoginIndex {
    pub fn new() -> Self {
        Self {
            write_lock: Mutex::new(UserLoginMutableState::default()),
            snapshot: ArcSwap::from_pointee(UserLoginSnapshot::default()),
            version: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn snapshot(&self) -> Arc<UserLoginSnapshot> {
        self.snapshot.load_full()
    }

    #[inline]
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    pub fn record_audit_login(&self, entry: &AuditTrailEntry) {
        if entry.action != AuditAction::Login {
            return;
        }
        let Some((user_id, email_lower, ev)) = audit_entry_to_login_event(entry) else {
            return;
        };
        let mut guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let Some(bid) = guard.resolve_or_create_bucket(user_id, email_lower.as_deref()) else {
            return;
        };
        let changed = guard
            .buckets
            .get_mut(&bid)
            .is_some_and(|b| b.insert_event(ev));
        if changed {
            let next_ver = self.version.fetch_add(1, Ordering::AcqRel) + 1;
            self.snapshot.store(Arc::new(guard.build_snapshot(next_ver)));
        }
    }

    pub fn record_action_login(&self, entry: &ActionLogEntry) {
        if entry.action != ResourceActionKind::Login {
            return;
        }
        let Some((user_id, email_lower, ev)) = action_entry_to_login_event(entry) else {
            return;
        };
        let mut guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let Some(bid) = guard.resolve_or_create_bucket(user_id, email_lower.as_deref()) else {
            return;
        };
        let changed = guard
            .buckets
            .get_mut(&bid)
            .is_some_and(|b| b.insert_event(ev));
        if changed {
            let next_ver = self.version.fetch_add(1, Ordering::AcqRel) + 1;
            self.snapshot.store(Arc::new(guard.build_snapshot(next_ver)));
        }
    }

    pub fn ingest_audit_entries(&self, entries: &[AuditTrailEntry]) {
        let mut guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut any_changed = false;
        for entry in entries {
            if entry.action != AuditAction::Login {
                continue;
            }
            let Some((user_id, email_lower, ev)) = audit_entry_to_login_event(entry) else {
                continue;
            };
            let Some(bid) = guard.resolve_or_create_bucket(user_id, email_lower.as_deref()) else {
                continue;
            };
            if guard
                .buckets
                .get_mut(&bid)
                .is_some_and(|b| b.insert_event(ev))
            {
                any_changed = true;
            }
        }
        if any_changed {
            let next_ver = self.version.fetch_add(1, Ordering::AcqRel) + 1;
            self.snapshot.store(Arc::new(guard.build_snapshot(next_ver)));
        }
    }

    pub fn ingest_action_log_entries(&self, entries: &[ActionLogEntry]) {
        let mut guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut any_changed = false;
        for entry in entries {
            if entry.action != ResourceActionKind::Login {
                continue;
            }
            let Some((user_id, email_lower, ev)) = action_entry_to_login_event(entry) else {
                continue;
            };
            let Some(bid) = guard.resolve_or_create_bucket(user_id, email_lower.as_deref()) else {
                continue;
            };
            if guard
                .buckets
                .get_mut(&bid)
                .is_some_and(|b| b.insert_event(ev))
            {
                any_changed = true;
            }
        }
        if any_changed {
            let next_ver = self.version.fetch_add(1, Ordering::AcqRel) + 1;
            self.snapshot.store(Arc::new(guard.build_snapshot(next_ver)));
        }
    }
}

static GLOBAL_USER_LOGIN_INDEX: OnceLock<UserLoginIndex> = OnceLock::new();

pub fn global_user_login_index() -> &'static UserLoginIndex {
    GLOBAL_USER_LOGIN_INDEX.get_or_init(UserLoginIndex::new)
}

#[inline]
pub(crate) fn parse_rfc3339_epoch_ms(ts: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(ts.trim())
        .map(|dt| dt.timestamp_millis())
        .unwrap_or(0)
}

#[inline]
fn trim_non_empty(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn audit_entry_to_login_event(
    entry: &AuditTrailEntry,
) -> Option<(Option<i32>, Option<String>, UserLoginEvent)> {
    let user_id = entry.actor.user_id.filter(|&id| id > 0);
    let email_lower = entry
        .actor
        .email
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    if user_id.is_none() && email_lower.is_none() {
        return None;
    }

    let success = entry.outcome == AuditOutcome::Success || (200..300).contains(&entry.status_code);
    let ts = entry.timestamp.trim().to_string();
    let epoch_ms = parse_rfc3339_epoch_ms(&ts);
    let ev = UserLoginEvent {
        timestamp: ts,
        timestamp_epoch_ms: epoch_ms,
        success,
        outcome: entry.outcome.as_str().to_string(),
        status_code: entry.status_code,
        role: trim_non_empty(entry.actor.role.as_deref()),
        branch: trim_non_empty(entry.actor.branch.as_deref()),
        ip_address: trim_non_empty(entry.actor.ip_address.as_deref()),
        user_agent: trim_non_empty(entry.actor.user_agent.as_deref()),
        duration_ms: entry.request.duration_ms,
        details: trim_non_empty(Some(entry.summary.as_str())),
        audit_id: Some(entry.audit_id.clone()),
        action_log_id: None,
        source: "audit",
    };
    Some((user_id, email_lower, ev))
}

fn action_entry_to_login_event(
    entry: &ActionLogEntry,
) -> Option<(Option<i32>, Option<String>, UserLoginEvent)> {
    let user_id = entry.user_id.filter(|&id| id > 0);
    let email_lower = entry
        .performed_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    if user_id.is_none() && email_lower.is_none() {
        return None;
    }

    let success = entry.success || (200..300).contains(&entry.status_code);
    let outcome = AuditOutcome::from_status_code(entry.status_code)
        .as_str()
        .to_string();
    let ts = entry.performed_at.trim().to_string();
    let epoch_ms = parse_rfc3339_epoch_ms(&ts);
    let ev = UserLoginEvent {
        timestamp: ts,
        timestamp_epoch_ms: epoch_ms,
        success,
        outcome,
        status_code: entry.status_code,
        role: trim_non_empty(entry.role.as_deref()),
        branch: None,
        ip_address: None,
        user_agent: None,
        duration_ms: Some(entry.duration_ms),
        details: trim_non_empty(entry.details.as_deref()),
        audit_id: None,
        action_log_id: Some(entry.id.clone()),
        source: "action_log",
    };
    Some((user_id, email_lower, ev))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::{AuditActor, AuditCategory, AuditRequestContext, AUDIT_SCHEMA_VERSION};

    fn make_audit_login(
        audit_id: &str,
        ts: &str,
        user_id: Option<i32>,
        email: &str,
        status: u16,
        ip: Option<&str>,
    ) -> AuditTrailEntry {
        AuditTrailEntry {
            schema_version: AUDIT_SCHEMA_VERSION,
            audit_id: audit_id.to_string(),
            timestamp: ts.to_string(),
            category: AuditCategory::Auth,
            action: AuditAction::Login,
            outcome: AuditOutcome::from_status_code(status),
            status_code: status,
            resource_name: Some("UserResource".to_string()),
            resource_id: user_id.map(|i| i.to_string()),
            actor: AuditActor {
                email: Some(email.to_string()),
                user_id,
                role: (status == 200).then(|| "Admin".to_string()),
                branch: Some("Loadboard sthaniya".to_string()),
                ip_address: ip.map(String::from),
                user_agent: Some("TestAgent/1.0".to_string()),
            },
            request: AuditRequestContext {
                method: Some("POST".to_string()),
                path: Some("/api/v1/auth/login".to_string()),
                request_id: None,
                duration_ms: Some(4),
            },
            summary: if status == 200 {
                format!("Login attempt for {email}")
            } else {
                "Invalid credentials mismatch".to_string()
            },
            before_state: None,
            after_state: None,
            changes: Vec::new(),
            metadata: None,
        }
    }

    fn make_action_login(
        id: &str,
        ts: &str,
        user_id: Option<i32>,
        email: &str,
        status: u16,
        details: Option<&str>,
    ) -> ActionLogEntry {
        ActionLogEntry {
            id: id.to_string(),
            action: ResourceActionKind::Login,
            resource_name: Some("UserResource".to_string()),
            resource_id: user_id.map(|i| i.to_string()),
            performed_by: Some(email.to_string()),
            user_id,
            role: (status == 200).then(|| "Admin".to_string()),
            performed_at: ts.to_string(),
            status_code: status,
            success: (200..300).contains(&status),
            duration_ms: 5,
            details: details.map(String::from),
            metadata: None,
        }
    }

    #[test]
    fn coalesces_paired_audit_and_action_login_without_double_counting() {
        let idx = UserLoginIndex::new();
        let act = make_action_login(
            "ACTLOG-1",
            "2026-12-10T10:00:00.000Z",
            Some(42),
            "User42@Example.com",
            200,
            Some("Logged in cleanly"),
        );
        let aud = make_audit_login(
            "AUD-1",
            "2026-12-10T10:00:00.050Z",
            Some(42),
            "user42@example.com",
            200,
            Some("10.0.0.5"),
        );

        idx.record_action_login(&act);
        idx.record_audit_login(&aud);

        let snap = idx.snapshot();
        let summary = snap.lookup(Some(42), "user42@example.com").expect("summary");
        assert_eq!(summary.total_logins, 1);
        assert_eq!(summary.successful_logins, 1);
        assert_eq!(summary.failed_logins, 0);
        assert_eq!(summary.history.len(), 1);
        let ev = summary.last_login.as_ref().unwrap();
        assert_eq!(ev.source, "audit+action_log");
        assert_eq!(ev.ip_address.as_deref(), Some("10.0.0.5"));
        assert_eq!(ev.action_log_id.as_deref(), Some("ACTLOG-1"));
        assert_eq!(ev.audit_id.as_deref(), Some("AUD-1"));
        assert_eq!(ev.details.as_deref(), Some("Logged in cleanly"));
    }

    #[test]
    fn ingestion_is_idempotent_and_ignores_non_login_actions() {
        let idx = UserLoginIndex::new();
        let mut non_login = make_audit_login(
            "AUD-NON",
            "2026-12-10T09:00:00Z",
            Some(7),
            "u7@test.com",
            200,
            None,
        );
        non_login.action = AuditAction::Read;

        let aud = make_audit_login(
            "AUD-10",
            "2026-12-10T10:00:00Z",
            Some(7),
            "u7@test.com",
            200,
            Some("127.0.0.1"),
        );

        idx.ingest_audit_entries(&[non_login, aud.clone()]);
        let ver_after_first = idx.version();
        idx.ingest_audit_entries(&[aud]);
        assert_eq!(idx.version(), ver_after_first, "re-ingest must be no-op");

        let snap = idx.snapshot();
        let s = snap.lookup(Some(7), "u7@test.com").unwrap();
        assert_eq!(s.total_logins, 1);
    }

    #[test]
    fn orders_newest_first_tracks_last_successful_and_caps_history() {
        let idx = UserLoginIndex::new();
        // Insert 55 successful logins, plus 1 newer failed login.
        let mut entries = Vec::new();
        for i in 0..55u32 {
            let day = 1 + (i / 24);
            let hour = i % 24;
            let ts = format!("2026-11-{day:02}T{hour:02}:00:00Z");
            entries.push(make_audit_login(
                &format!("AUD-{i}"),
                &ts,
                Some(99),
                "cap@test.com",
                200,
                None,
            ));
        }
        entries.push(make_audit_login(
            "AUD-FAIL",
            "2026-12-01T00:00:00Z",
            None,
            "CAP@TEST.COM",
            401,
            Some("192.168.1.9"),
        ));

        idx.ingest_audit_entries(&entries);
        let snap = idx.snapshot();
        let s = snap.lookup(Some(99), "cap@test.com").expect("merged bucket");

        assert_eq!(s.total_logins, 56);
        assert_eq!(s.successful_logins, 55);
        assert_eq!(s.failed_logins, 1);
        assert_eq!(s.history.len(), MAX_LOGIN_HISTORY_PER_USER);
        assert_eq!(s.last_login.as_ref().unwrap().status_code, 401);
        assert!(!s.last_login.as_ref().unwrap().success);
        assert_eq!(s.last_successful_login.as_ref().unwrap().status_code, 200);
        assert_eq!(
            s.last_successful_login.as_ref().unwrap().timestamp,
            "2026-11-03T06:00:00Z"
        );
    }
}
