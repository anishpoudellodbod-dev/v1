use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, PoolError, RecyclingMethod, Runtime};
use narayani_core::resource::{DatabaseResource, ResourceName};
use narayani_core::{
    extract_sangh_branch_from_resource, extract_sangh_branch_slugs, TenantContext,
};
use std::fmt;
use std::sync::Arc;
use tokio_postgres::{self, NoTls};

#[derive(Debug)]
pub enum DbError {
    Postgres(tokio_postgres::Error),
    Pool(String),
    Conflict(String),
    InvalidInput(String),
    NotFound(String),
}

impl DbError {
    pub fn is_conflict(&self) -> bool {
        match self {
            Self::Conflict(_) => true,
            Self::Postgres(err) => {
                err.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)
            }
            Self::Pool(_) | Self::InvalidInput(_) | Self::NotFound(_) => false,
        }
    }

    pub fn is_invalid_input(&self) -> bool {
        matches!(self, Self::InvalidInput(_))
    }

    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound(_))
    }

    pub fn is_undefined_sangh_branch_slugs_column(&self) -> bool {
        match self {
            Self::Postgres(err) => err.as_db_error().is_some_and(|db_err| {
                db_err.code() == &tokio_postgres::error::SqlState::UNDEFINED_COLUMN
                    && db_err.message().contains("sangh_branch_slugs")
            }),
            _ => false,
        }
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Postgres(err) => {
                if let Some(db_err) = err.as_db_error() {
                    write!(f, "db error [{}]: {}", db_err.code().code(), db_err)
                } else {
                    write!(f, "{err}")
                }
            }
            Self::Pool(msg) => write!(f, "PostgreSQL pool error: {msg}"),
            Self::Conflict(msg) => write!(f, "{msg}"),
            Self::InvalidInput(msg) => write!(f, "{msg}"),
            Self::NotFound(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for DbError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Postgres(err) => Some(err),
            Self::Pool(_) | Self::Conflict(_) | Self::InvalidInput(_) | Self::NotFound(_) => None,
        }
    }
}

impl From<tokio_postgres::Error> for DbError {
    fn from(err: tokio_postgres::Error) -> Self {
        Self::Postgres(err)
    }
}

impl From<PoolError> for DbError {
    fn from(err: PoolError) -> Self {
        match err {
            PoolError::Backend(pg_err) => Self::Postgres(pg_err),
            other => Self::Pool(other.to_string()),
        }
    }
}

/// Computes the target PostgreSQL pool size:
/// honors `DB_POOL_MAX_SIZE` when set, else sizes from `ACTIX_WORKERS` (when set) or
/// `CPU_cores` as `2 * workers + 4` (clamped `4..=64`).
pub fn default_pool_max_size() -> usize {
    if let Ok(raw) = std::env::var("DB_POOL_MAX_SIZE") {
        if let Ok(n) = raw.trim().parse::<usize>() {
            if n >= 1 {
                return n.clamp(1, 256);
            }
        }
    }
    let workers = std::env::var("ACTIX_WORKERS")
        .ok()
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(2)
        });
    (workers.saturating_mul(2) + 4).clamp(4, 64)
}

pub fn create_db_pool(
    database_url: &str,
    max_size: Option<usize>,
) -> Result<Pool, anyhow::Error> {
    let pg_config: tokio_postgres::Config = database_url.parse()?;
    let mgr_config = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };
    let mgr = Manager::from_config(pg_config, NoTls, mgr_config);
    let size = max_size.unwrap_or_else(default_pool_max_size).max(1);
    let pool = Pool::builder(mgr)
        .max_size(size)
        .runtime(Runtime::Tokio1)
        .build()?;
    Ok(pool)
}

pub fn rls_policy_ddl_for_table(table: &str) -> String {
    let clean = table.trim();
    format!(
        r#"
ALTER TABLE {table} ADD COLUMN IF NOT EXISTS sangh_branch TEXT;
ALTER TABLE {table} ADD COLUMN IF NOT EXISTS sangh_branch_slugs TEXT[];
CREATE INDEX IF NOT EXISTS idx_{table}_sangh_branch_slugs ON {table} USING GIN (sangh_branch_slugs);
ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS {table}_tenant_rls_policy ON {table};
CREATE POLICY {table}_tenant_rls_policy ON {table}
USING (
    current_setting('app.is_super_admin', true) = 'true'
    OR (
        COALESCE(btrim(sangh_branch), '') <> ''
        AND (
            (
                sangh_branch_slugs IS NOT NULL
                AND array_length(sangh_branch_slugs, 1) IS NOT NULL
                AND COALESCE(current_setting('app.current_sangh_branch_slugs', true), '') <> ''
                AND sangh_branch_slugs && string_to_array(current_setting('app.current_sangh_branch_slugs', true), ',')
            )
            OR EXISTS (
                SELECT 1
                FROM regexp_split_to_table(COALESCE(current_setting('app.current_sangh_branch', true), ''), '[,;]') AS allowed(tok)
                WHERE btrim(tok) <> ''
                  AND (
                      lower(btrim(sangh_branch)) = lower(btrim(tok))
                      OR btrim(regexp_replace(lower(btrim(sangh_branch)), '[^a-z0-9]+', '-', 'g'), '-')
                       = btrim(regexp_replace(lower(btrim(tok)), '[^a-z0-9]+', '-', 'g'), '-')
                  )
            )
        )
    )
)
WITH CHECK (
    current_setting('app.is_super_admin', true) = 'true'
    OR (
        COALESCE(btrim(sangh_branch), '') <> ''
        AND (
            (
                sangh_branch_slugs IS NOT NULL
                AND array_length(sangh_branch_slugs, 1) IS NOT NULL
                AND COALESCE(current_setting('app.current_sangh_branch_slugs', true), '') <> ''
                AND sangh_branch_slugs && string_to_array(current_setting('app.current_sangh_branch_slugs', true), ',')
            )
            OR EXISTS (
                SELECT 1
                FROM regexp_split_to_table(COALESCE(current_setting('app.current_sangh_branch', true), ''), '[,;]') AS allowed(tok)
                WHERE btrim(tok) <> ''
                  AND (
                      lower(btrim(sangh_branch)) = lower(btrim(tok))
                      OR btrim(regexp_replace(lower(btrim(sangh_branch)), '[^a-z0-9]+', '-', 'g'), '-')
                       = btrim(regexp_replace(lower(btrim(tok)), '[^a-z0-9]+', '-', 'g'), '-')
                  )
            )
        )
    )
);
"#,
        table = clean
    )
}

pub async fn connect_to_db(
    database_url: &str,
) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(database_url, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Connection error: {}", e);
        }
    });
    Ok(client)
}

#[derive(Debug, Clone)]
enum DbBackend {
    Single {
        client: Arc<tokio_postgres::Client>,
        rls_lock: Arc<tokio::sync::Mutex<()>>,
    },
    Pooled {
        pool: Pool,
        max_size: usize,
    },
}

enum ConnInner<'a> {
    Single {
        client: Arc<tokio_postgres::Client>,
        _guard: Option<tokio::sync::MutexGuard<'a, ()>>,
    },
    Pooled(Object),
}

struct RlsConn<'a> {
    inner: ConnInner<'a>,
    in_tx: bool,
}

impl<'a> RlsConn<'a> {
    #[inline]
    fn client(&self) -> &tokio_postgres::Client {
        match &self.inner {
            ConnInner::Single { client, .. } => client.as_ref(),
            ConnInner::Pooled(obj) => obj,
        }
    }

    async fn finish<T>(self, res: Result<T, tokio_postgres::Error>) -> Result<T, DbError> {
        if !self.in_tx {
            return res.map_err(DbError::from);
        }
        match res {
            Ok(val) => {
                self.client().batch_execute("COMMIT").await?;
                Ok(val)
            }
            Err(err) => {
                let _ = self.client().batch_execute("ROLLBACK").await;
                Err(DbError::from(err))
            }
        }
    }
}

pub const DEFAULT_CREATE_BATCH_WINDOW_MS: u64 = 25;
pub const DEFAULT_CREATE_BATCH_MAX_SIZE: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CreateBatchKey {
    resource_name: ResourceName,
    rls_ctx: Option<TenantContext>,
}

#[derive(Debug)]
struct PendingCreate {
    resource: DatabaseResource,
    reply: tokio::sync::oneshot::Sender<Result<i32, DbError>>,
}

#[derive(Debug)]
struct CreateBatchBucket {
    items: Vec<PendingCreate>,
    flush_scheduled: bool,
    flush_now: Arc<tokio::sync::Notify>,
}

#[derive(Debug, Clone)]
struct CreateBatcher {
    window: std::time::Duration,
    max_batch_size: usize,
    buckets: Arc<std::sync::Mutex<std::collections::HashMap<CreateBatchKey, CreateBatchBucket>>>,
    batches_flushed: Arc<std::sync::atomic::AtomicU64>,
    items_batched: Arc<std::sync::atomic::AtomicU64>,
}

impl CreateBatcher {
    fn from_env() -> Self {
        let window_ms = std::env::var("CREATE_BATCH_WINDOW_MS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_CREATE_BATCH_WINDOW_MS);
        let max_batch_size = std::env::var("CREATE_BATCH_MAX_SIZE")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(DEFAULT_CREATE_BATCH_MAX_SIZE)
            .clamp(1, 5000);
        Self {
            window: std::time::Duration::from_millis(window_ms),
            max_batch_size,
            buckets: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            batches_flushed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            items_batched: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    fn with_window(mut self, window: std::time::Duration) -> Self {
        self.window = window;
        self
    }

    fn with_max_batch_size(mut self, max_size: usize) -> Self {
        self.max_batch_size = max_size.clamp(1, 5000);
        self
    }
}

#[derive(Debug, Clone)]
pub struct Database {
    pub resource_name: Vec<ResourceName>,
    backend: DbBackend,
    pub rls_session_enabled: bool,
    rls_pipeline_batch: bool,
    query_stream_enabled: bool,
    update_batching_enabled: bool,
    create_batcher: CreateBatcher,
}

#[inline]
fn env_is_zero(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .is_some_and(|v| matches!(v.trim(), "0" | "false" | "FALSE" | "no" | "NO"))
}

#[inline]
fn env_is_one(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"))
}

fn default_resource_names() -> Vec<ResourceName> {
    vec![
        ResourceName::UserResource,
        ResourceName::PermissionResource,
        ResourceName::VehicleResource,
        ResourceName::BillResource,
        ResourceName::MemberResource,
        ResourceName::ReportResource,
        ResourceName::SettingResource,
        ResourceName::VehicleCategoryResource,
        ResourceName::BillingRuleResource,
        ResourceName::BillingEntityResource,
        ResourceName::BranchResource,
        ResourceName::ActionLogsResource,
        ResourceName::AuditTrailResource,
        ResourceName::VehicleHistoryResource,
        ResourceName::FileResource,
        ResourceName::ArchivedBillResource,
    ]
}

pub fn create_tables_ddl_for_resources(resources: &[ResourceName]) -> Vec<String> {
    let mut statements = Vec::with_capacity(resources.len() + 10);
    for resource in resources {
        let table = resource.table_name();
        statements.push(format!(
            "CREATE TABLE IF NOT EXISTS {table} (id SERIAL PRIMARY KEY, inner_content JSONB, external_content JSONB, sangh_branch TEXT, sangh_branch_slugs TEXT[]);\
             ALTER TABLE {table} ADD COLUMN IF NOT EXISTS sangh_branch TEXT;\
             ALTER TABLE {table} ADD COLUMN IF NOT EXISTS sangh_branch_slugs TEXT[];\
             CREATE INDEX IF NOT EXISTS idx_{table}_sangh_branch ON {table} (lower(btrim(sangh_branch)));\
             CREATE INDEX IF NOT EXISTS idx_{table}_sangh_branch_slugs ON {table} USING GIN (sangh_branch_slugs);\
             CREATE INDEX IF NOT EXISTS idx_{table}_nonnull_inner ON {table} (id) WHERE inner_content IS NOT NULL;",
            table = table
        ));
        statements.push(format!(
            "SELECT set_config('app.is_super_admin', 'true', true);\
             UPDATE {table} SET sangh_branch_slugs = ARRAY(\
                 SELECT DISTINCT btrim(regexp_replace(lower(btrim(tok)), '[^a-z0-9]+', '-', 'g'), '-') \
                 FROM regexp_split_to_table(COALESCE(sangh_branch, ''), '[,;]') AS split_tok(tok) \
                 WHERE btrim(tok) <> ''\
             ) WHERE sangh_branch IS NOT NULL AND btrim(sangh_branch) <> '' \
               AND (sangh_branch_slugs IS NULL OR array_length(sangh_branch_slugs, 1) IS NULL);",
            table = table
        ));
    }
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_billresource_status \
         ON billresource ((lower(btrim(COALESCE(inner_content->>'status', 'PAID'))))) \
         WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_billresource_vehicle_num \
         ON billresource ((COALESCE(inner_content->'vehicle'->>'vehicleNumber', inner_content->'vehicle'->>'VehicleNumber', inner_content->>'vehicleNumber'))) \
         WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_billresource_vehicle_id \
         ON billresource ((COALESCE(inner_content->'vehicle'->>'id', inner_content->'vehicle'->>'vehicleId', inner_content->>'vehicleId'))) \
         WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_billresource_dates \
         ON billresource ((COALESCE(inner_content->>'paymentDate', inner_content->>'billingDate', inner_content->>'createdAt'))) \
         WHERE inner_content IS NOT NULL;"
            .to_string(),
    );
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_vehicleresource_vid \
         ON vehicleresource ((COALESCE(inner_content->>'VehicleId', inner_content->>'vehicleId'))) \
         WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_vehicleresource_vnum_lower \
         ON vehicleresource ((lower(btrim(COALESCE(inner_content->>'VehicleNumber', inner_content->>'vehicleNumber'))))) \
         WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_fileresource_stored_name \
         ON fileresource ((inner_content->>'storedName')) \
         WHERE inner_content IS NOT NULL;"
            .to_string(),
    );
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_userresource_email_lower \
         ON userresource ((lower(btrim(inner_content->>'email')))) \
         WHERE inner_content IS NOT NULL;"
            .to_string(),
    );
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_permissionresource_tenant_role \
         ON permissionresource (\
             (lower(btrim(COALESCE(inner_content->>'tenantId', inner_content->>'tenant_id', '')))),\
             (lower(btrim(COALESCE(inner_content->>'role', ''))))\
         ) WHERE inner_content IS NOT NULL;"
            .to_string(),
    );
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_permissionresource_user_id \
         ON permissionresource ((COALESCE(inner_content->>'userId', inner_content->>'user_id'))) \
         WHERE inner_content IS NOT NULL;"
            .to_string(),
    );
    statements.push(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_permissionresource_tenant_user_override \
         ON permissionresource (\
             (lower(btrim(COALESCE(inner_content->>'tenantId', inner_content->>'tenant_id', '')))),\
             (COALESCE(inner_content->>'userId', inner_content->>'user_id'))\
         ) WHERE inner_content IS NOT NULL \
           AND upper(btrim(COALESCE(inner_content->>'scopeType', inner_content->>'scope_type', ''))) = 'USER_OVERRIDE';"
            .to_string(),
    );
    statements.push(
        "DO $$ BEGIN \
         IF EXISTS ( \
             SELECT 1 FROM pg_indexes \
             WHERE indexname = 'idx_branchresource_code_unique' \
               AND indexdef NOT ILIKE '%sangh_branch%' \
         ) THEN \
             DROP INDEX IF EXISTS idx_branchresource_code_unique; \
         END IF; \
         CREATE UNIQUE INDEX IF NOT EXISTS idx_branchresource_code_unique \
             ON branchresource (\
                 (lower(btrim(COALESCE(sangh_branch, '')))), \
                 (lower(btrim(COALESCE(inner_content->>'code', inner_content->>'Code', inner_content->>'branchCode', inner_content->>'BranchCode'))))\
             ) \
             WHERE inner_content IS NOT NULL \
               AND btrim(COALESCE(inner_content->>'code', inner_content->>'Code', inner_content->>'branchCode', inner_content->>'BranchCode', '')) <> ''; \
         EXCEPTION WHEN unique_violation THEN NULL; \
         END $$;".to_string(),
    );
    statements.push(
        "DO $$ BEGIN \
         IF EXISTS ( \
             SELECT 1 FROM pg_indexes \
             WHERE indexname = 'idx_branchresource_name_unique' \
               AND indexdef NOT ILIKE '%sangh_branch%' \
         ) THEN \
             DROP INDEX IF EXISTS idx_branchresource_name_unique; \
         END IF; \
         CREATE UNIQUE INDEX IF NOT EXISTS idx_branchresource_name_unique \
             ON branchresource (\
                 (lower(btrim(COALESCE(sangh_branch, '')))), \
                 (lower(btrim(COALESCE(inner_content->>'name', inner_content->>'Name', inner_content->>'branchName', inner_content->>'BranchName'))))\
             ) \
             WHERE inner_content IS NOT NULL \
               AND btrim(COALESCE(inner_content->>'name', inner_content->>'Name', inner_content->>'branchName', inner_content->>'BranchName', '')) <> ''; \
         EXCEPTION WHEN unique_violation THEN NULL; \
         END $$;".to_string(),
    );
    statements.push(
        "DO $$ BEGIN \
         CREATE UNIQUE INDEX IF NOT EXISTS idx_settingresource_sangh_code_unique \
             ON settingresource ((lower(btrim(COALESCE(inner_content->>'sanghCode', inner_content->>'sangh_code', inner_content->>'SANGH_CODE'))))) \
             WHERE inner_content IS NOT NULL \
               AND btrim(COALESCE(inner_content->>'sanghCode', inner_content->>'sangh_code', inner_content->>'SANGH_CODE', '')) <> ''; \
         EXCEPTION WHEN unique_violation THEN NULL; \
         END $$;".to_string(),
    );
    statements.push(
        "CREATE TABLE IF NOT EXISTS member_number_sequences (\
             sangh_code TEXT NOT NULL,\
             branch_code TEXT NOT NULL,\
             last_seq INTEGER NOT NULL DEFAULT 0,\
             PRIMARY KEY (sangh_code, branch_code)\
         );\
         CREATE TABLE IF NOT EXISTS member_number_assignments (\
             tenant_slug TEXT NOT NULL,\
             vehicle_key TEXT NOT NULL,\
             sangh_code TEXT NOT NULL,\
             branch_code TEXT NOT NULL,\
             seq INTEGER NOT NULL,\
             member_number TEXT NOT NULL,\
             created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),\
             PRIMARY KEY (tenant_slug, vehicle_key),\
             UNIQUE (sangh_code, branch_code, seq),\
             UNIQUE (member_number)\
         );\
         CREATE TABLE IF NOT EXISTS bill_receipt_sequences (\
             tenant_slug TEXT NOT NULL,\
             branch_code TEXT NOT NULL,\
             billing_entity_id TEXT NOT NULL,\
             fiscal_year TEXT NOT NULL DEFAULT '',\
             last_seq INTEGER NOT NULL DEFAULT 0,\
             PRIMARY KEY (tenant_slug, branch_code, billing_entity_id, fiscal_year)\
         );\
         ALTER TABLE bill_receipt_sequences ADD COLUMN IF NOT EXISTS fiscal_year TEXT NOT NULL DEFAULT '';\
         DO $$ BEGIN \
             IF EXISTS (\
                 SELECT 1 FROM pg_constraint c \
                 JOIN pg_class t ON c.conrelid = t.oid \
                 WHERE t.relname = 'bill_receipt_sequences' \
                   AND c.contype = 'p' \
                   AND array_length(c.conkey, 1) < 4 \
             ) THEN \
                 ALTER TABLE bill_receipt_sequences DROP CONSTRAINT bill_receipt_sequences_pkey; \
                 ALTER TABLE bill_receipt_sequences ADD PRIMARY KEY (tenant_slug, branch_code, billing_entity_id, fiscal_year); \
             END IF; \
         END $$;"
            .to_string(),
    );
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_vehicleresource_vehicle_uid \
             ON vehicleresource ((lower(btrim(COALESCE(sangh_branch, '')))), (inner_content->>'vehicleUid')) \
             WHERE inner_content IS NOT NULL AND btrim(COALESCE(inner_content->>'vehicleUid', '')) <> '';\
         CREATE INDEX IF NOT EXISTS idx_vehicleresource_canonical_plate \
             ON vehicleresource ((lower(btrim(COALESCE(sangh_branch, '')))), (inner_content->>'canonicalVehicleNumber')) \
             WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_vehicleresource_trailing4 \
             ON vehicleresource ((lower(btrim(COALESCE(sangh_branch, '')))), right(regexp_replace(COALESCE(inner_content->>'canonicalVehicleNumber', ''), '[^0-9]', '', 'g'), 4)) \
             WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_billresource_vehicle_uid \
             ON billresource ((lower(btrim(COALESCE(sangh_branch, '')))), COALESCE(inner_content->>'vehicleUid', inner_content->'vehicle'->>'vehicleUid')) \
             WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_vehiclehistoryresource_vehicle_uid \
             ON vehiclehistoryresource ((lower(btrim(COALESCE(sangh_branch, '')))), (inner_content->>'vehicleUid')) \
             WHERE inner_content IS NOT NULL;\
         DO $$ BEGIN \
         CREATE UNIQUE INDEX IF NOT EXISTS idx_vehicleresource_tenant_tqms_vid_unique \
             ON vehicleresource (\
                 (lower(btrim(COALESCE(sangh_branch, '')))), \
                 COALESCE(inner_content->>'tqmsVehicleId', inner_content->>'VehicleId', inner_content->>'vehicleId')\
             ) \
             WHERE inner_content IS NOT NULL \
               AND upper(COALESCE(inner_content->>'status', 'ACTIVE')) <> 'MERGED' \
               AND btrim(COALESCE(inner_content->>'tqmsVehicleId', inner_content->>'VehicleId', inner_content->>'vehicleId', '')) <> ''; \
         EXCEPTION WHEN unique_violation THEN NULL; \
         END $$;".to_string(),
    );
    statements.push(
        "CREATE TABLE IF NOT EXISTS vehicle_distinct_links (\
             tenant_slug TEXT NOT NULL,\
             pair_hash TEXT NOT NULL,\
             source_vehicle_uid TEXT NOT NULL,\
             target_tqms_vehicle_id TEXT,\
             target_canonical_plate TEXT,\
             marked_by TEXT,\
             reason TEXT,\
             created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),\
             PRIMARY KEY (tenant_slug, pair_hash)\
         );\
         CREATE TABLE IF NOT EXISTS idempotency_keys (\
             tenant_slug TEXT NOT NULL,\
             endpoint TEXT NOT NULL,\
             idempotency_key TEXT NOT NULL,\
             request_hash TEXT NOT NULL,\
             status_code INTEGER NOT NULL,\
             response_json JSONB NOT NULL,\
             created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),\
             PRIMARY KEY (tenant_slug, endpoint, idempotency_key)\
         );"
            .to_string(),
    );
    statements.push(
        "DO $$ BEGIN \
         CREATE UNIQUE INDEX IF NOT EXISTS idx_userresource_tenant_email_unique \
             ON userresource ((lower(btrim(COALESCE(sangh_branch, '')))), (lower(btrim(COALESCE(inner_content->>'email', inner_content->>'Email'))))) \
             WHERE inner_content IS NOT NULL \
               AND btrim(COALESCE(inner_content->>'email', inner_content->>'Email', '')) <> ''; \
         EXCEPTION WHEN unique_violation THEN NULL; \
         END $$;".to_string(),
    );
    statements.push(
        "CREATE INDEX IF NOT EXISTS idx_audittrailresource_id_desc \
             ON audittrailresource (id DESC) WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_audittrailresource_category \
             ON audittrailresource ((inner_content->>'category')) WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_audittrailresource_action \
             ON audittrailresource ((inner_content->>'action')) WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_audittrailresource_outcome \
             ON audittrailresource ((inner_content->>'outcome')) WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_audittrailresource_entity \
             ON audittrailresource ((lower(inner_content->>'resourceName')), (inner_content->>'resourceId'), id DESC) \
             WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_audittrailresource_branch \
             ON audittrailresource ((lower(inner_content->'actor'->>'branch'))) \
             WHERE inner_content IS NOT NULL;\
         CREATE INDEX IF NOT EXISTS idx_audittrailresource_timestamp \
             ON audittrailresource ((inner_content->>'timestamp')) WHERE inner_content IS NOT NULL;"
            .to_string(),
    );
    statements
}

#[derive(Debug, Clone, Default)]
pub struct AuditSqlFilter {
    pub category: Option<String>,
    pub action: Option<String>,
    pub outcome: Option<String>,
    pub resource: Option<String>,
    pub resource_id: Option<String>,
    pub actor: Option<String>,
    pub role: Option<String>,
    pub branch: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub search_lower: Option<String>,
}

impl Database {
    pub fn new(client: Arc<tokio_postgres::Client>) -> Self {
        Database {
            resource_name: default_resource_names(),
            backend: DbBackend::Single {
                client,
                rls_lock: Arc::new(tokio::sync::Mutex::new(())),
            },
            rls_session_enabled: false,
            rls_pipeline_batch: !env_is_zero("RLS_PIPELINE_BATCH"),
            query_stream_enabled: !env_is_zero("DB_QUERY_STREAM"),
            update_batching_enabled: !env_is_one("DISABLE_UPDATE_BATCHING"),
            create_batcher: CreateBatcher::from_env(),
        }
    }

    pub fn from_pool(pool: Pool, max_size: usize) -> Self {
        Database {
            resource_name: default_resource_names(),
            backend: DbBackend::Pooled { pool, max_size },
            rls_session_enabled: false,
            rls_pipeline_batch: !env_is_zero("RLS_PIPELINE_BATCH"),
            query_stream_enabled: !env_is_zero("DB_QUERY_STREAM"),
            update_batching_enabled: !env_is_one("DISABLE_UPDATE_BATCHING"),
            create_batcher: CreateBatcher::from_env(),
        }
    }

    pub fn with_rls_pipeline_batch(mut self, enabled: bool) -> Self {
        self.rls_pipeline_batch = enabled;
        self
    }

    pub fn with_query_stream(mut self, enabled: bool) -> Self {
        self.query_stream_enabled = enabled;
        self
    }

    pub fn with_update_batching(mut self, enabled: bool) -> Self {
        self.update_batching_enabled = enabled;
        self
    }

    pub fn with_create_batch_window(mut self, window: std::time::Duration) -> Self {
        self.create_batcher = self.create_batcher.with_window(window);
        self
    }

    pub fn with_create_batch_max_size(mut self, max_size: usize) -> Self {
        self.create_batcher = self.create_batcher.with_max_batch_size(max_size);
        self
    }

    pub fn create_batch_window(&self) -> std::time::Duration {
        self.create_batcher.window
    }

    pub fn create_batch_stats(&self) -> (u64, u64) {
        (
            self.create_batcher
                .batches_flushed
                .load(std::sync::atomic::Ordering::Relaxed),
            self.create_batcher
                .items_batched
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    pub fn connect_pooled(database_url: &str) -> Result<Self, anyhow::Error> {
        let max_size = default_pool_max_size();
        let pool = create_db_pool(database_url, Some(max_size))?;
        Ok(Self::from_pool(pool, max_size))
    }

    pub fn is_pooled(&self) -> bool {
        matches!(self.backend, DbBackend::Pooled { .. })
    }

    pub fn pool_max_size(&self) -> usize {
        match &self.backend {
            DbBackend::Single { .. } => 1,
            DbBackend::Pooled { max_size, .. } => *max_size,
        }
    }

    pub fn with_rls_session(mut self) -> Self {
        self.rls_session_enabled = true;
        self
    }

    pub fn enable_rls_session(&mut self) {
        self.rls_session_enabled = true;
    }

    pub fn is_rls_session_enabled(&self) -> bool {
        self.rls_session_enabled
    }

    async fn acquire_raw(&self) -> Result<RlsConn<'_>, DbError> {
        let inner = match &self.backend {
            DbBackend::Single { client, .. } => ConnInner::Single {
                client: Arc::clone(client),
                _guard: None,
            },
            DbBackend::Pooled { pool, .. } => ConnInner::Pooled(pool.get().await?),
        };
        Ok(RlsConn { inner, in_tx: false })
    }

    async fn acquire_for_ctx(&self, ctx: &TenantContext) -> Result<RlsConn<'_>, DbError> {
        let inner = match &self.backend {
            DbBackend::Single { client, rls_lock } => ConnInner::Single {
                client: Arc::clone(client),
                _guard: if self.rls_session_enabled {
                    Some(rls_lock.lock().await)
                } else {
                    None
                },
            },
            DbBackend::Pooled { pool, .. } => ConnInner::Pooled(pool.get().await?),
        };

        let mut conn = RlsConn {
            inner,
            in_tx: self.rls_session_enabled,
        };
        if conn.in_tx {
            let sa_flag = ctx.rls_is_super_admin_flag();
            let branch_setting = ctx.rls_sangh_branch_setting();
            let slugs_guc = ctx.rls_sangh_branch_slugs_setting();
            const SET_CFG_SQL: &str = "SELECT set_config('app.is_super_admin', $1, true), set_config('app.current_sangh_branch', $2, true), set_config('app.current_sangh_branch_slugs', $3, true);";
            if self.rls_pipeline_batch {
                let params: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
                    [&sa_flag, &branch_setting, &slugs_guc];
                let begin_fut = conn.client().batch_execute("BEGIN");
                let cfg_fut = conn.client().query(SET_CFG_SQL, &params);
                let (begin_res, cfg_res) = tokio::join!(begin_fut, cfg_fut);
                if let Err(err) = begin_res {
                    conn.in_tx = false;
                    return Err(DbError::from(err));
                }
                if let Err(err) = cfg_res {
                    let _ = conn.client().batch_execute("ROLLBACK").await;
                    conn.in_tx = false;
                    return Err(DbError::from(err));
                }
            } else {
                conn.client().batch_execute("BEGIN").await?;
                if let Err(err) = conn
                    .client()
                    .query(SET_CFG_SQL, &[&sa_flag, &branch_setting, &slugs_guc])
                    .await
                {
                    let _ = conn.client().batch_execute("ROLLBACK").await;
                    conn.in_tx = false;
                    return Err(DbError::from(err));
                }
            }
        }
        Ok(conn)
    }

    pub async fn create_tables(&self) -> Result<(), DbError> {
        let conn = self.acquire_raw().await?;
        for query in create_tables_ddl_for_resources(&self.resource_name) {
            conn.client().batch_execute(&query).await?;
        }
        Ok(())
    }

    pub async fn ensure_row_level_security(&self) -> Result<(), DbError> {
        let conn = self.acquire_raw().await?;
        for resource in &self.resource_name {
            let ddl = rls_policy_ddl_for_table(&resource.table_name());
            conn.client().batch_execute(&ddl).await?;
        }
        let report_ddl = rls_policy_ddl_for_table("report_receipts");
        conn.client().batch_execute(&report_ddl).await?;
        Ok(())
    }

    fn row_to_resource(resource_name: ResourceName, row: &tokio_postgres::Row) -> DatabaseResource {
        let id: i32 = row.get(0);
        let inner_content: Option<serde_json::Value> = row.get(1);
        let external_content: Option<serde_json::Value> = row.get(2);
        let sangh_branch: Option<String> = row.try_get(3).ok().flatten();
        let mut res = DatabaseResource {
            id: Some(id),
            resource_name: Some(resource_name),
            inner_content,
            external_content,
            sangh_branch,
        };
        if res.sangh_branch.is_none() {
            res.sangh_branch = extract_sangh_branch_from_resource(&res);
        }
        res
    }

    /// Indexed point-lookup for `UserResource` by `lower(btrim(inner_content->>'email'))`.
    pub async fn find_user_by_email(
        &self,
        email: &str,
    ) -> Result<Option<DatabaseResource>, DbError> {
        let query = "SELECT id, inner_content, external_content, sangh_branch \
                     FROM userresource \
                     WHERE inner_content IS NOT NULL \
                       AND lower(btrim(inner_content->>'email')) = lower(btrim($1)) \
                     LIMIT 1;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let trimmed = email.trim().to_string();
        let rows_res = conn.client().query(query, &[&trimmed]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .next()
            .map(|r| Self::row_to_resource(ResourceName::UserResource, &r)))
    }

    /// Indexed point-lookup for legacy 1:1 `PermissionResource` by `userId`.
    pub async fn find_permission_by_user_id(
        &self,
        user_id: i32,
    ) -> Result<Option<DatabaseResource>, DbError> {
        let query = "SELECT id, inner_content, external_content, sangh_branch \
                     FROM permissionresource \
                     WHERE inner_content IS NOT NULL \
                       AND COALESCE(inner_content->>'userId', inner_content->>'user_id') = $1 \
                       AND upper(btrim(COALESCE(inner_content->>'scopeType', inner_content->>'scope_type', ''))) <> 'USER_OVERRIDE' \
                     LIMIT 1;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let uid_str = user_id.to_string();
        let rows_res = conn.client().query(query, &[&uid_str]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .next()
            .map(|r| Self::row_to_resource(ResourceName::PermissionResource, &r)))
    }

    /// Indexed point-lookup for v1.0 `PermissionResource` role policy by normalized `(tenantId, role)`.
    pub async fn find_permission_by_tenant_role(
        &self,
        tenant_id_slug: &str,
        role: &str,
    ) -> Result<Option<DatabaseResource>, DbError> {
        let query = "SELECT id, inner_content, external_content, sangh_branch \
                     FROM permissionresource \
                     WHERE inner_content IS NOT NULL \
                       AND upper(btrim(COALESCE(inner_content->>'scopeType', inner_content->>'scope_type', ''))) <> 'USER_OVERRIDE' \
                       AND COALESCE(inner_content->>'userId', inner_content->>'user_id', '') = '' \
                       AND (\
                           lower(btrim(COALESCE(inner_content->>'tenantId', inner_content->>'tenant_id', ''))) = $1 \
                           OR btrim(regexp_replace(lower(btrim(COALESCE(inner_content->>'tenantId', inner_content->>'tenant_id', ''))), '[^a-z0-9]+', '-', 'g'), '-') = $1\
                       ) \
                       AND lower(btrim(COALESCE(inner_content->>'role', ''))) = lower(btrim($2)) \
                     LIMIT 1;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let tenant_arg = tenant_id_slug.trim().to_ascii_lowercase();
        let role_arg = role.trim().to_string();
        let rows_res = conn.client().query(query, &[&tenant_arg, &role_arg]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .next()
            .map(|r| Self::row_to_resource(ResourceName::PermissionResource, &r)))
    }

    /// Indexed point-lookup for v1.0 per-user `USER_OVERRIDE` in `permissionresource` by `(tenantId, userId)`.
    pub async fn find_user_permission_override(
        &self,
        tenant_id_slug: &str,
        user_id: i32,
    ) -> Result<Option<DatabaseResource>, DbError> {
        let query = "SELECT id, inner_content, external_content, sangh_branch \
                     FROM permissionresource \
                     WHERE inner_content IS NOT NULL \
                       AND upper(btrim(COALESCE(inner_content->>'scopeType', inner_content->>'scope_type', ''))) = 'USER_OVERRIDE' \
                       AND (\
                           lower(btrim(COALESCE(inner_content->>'tenantId', inner_content->>'tenant_id', ''))) = $1 \
                           OR btrim(regexp_replace(lower(btrim(COALESCE(inner_content->>'tenantId', inner_content->>'tenant_id', ''))), '[^a-z0-9]+', '-', 'g'), '-') = $1\
                       ) \
                       AND COALESCE(inner_content->>'userId', inner_content->>'user_id') = $2 \
                     LIMIT 1;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let tenant_arg = tenant_id_slug.trim().to_ascii_lowercase();
        let uid_str = user_id.to_string();
        let rows_res = conn.client().query(query, &[&tenant_arg, &uid_str]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .next()
            .map(|r| Self::row_to_resource(ResourceName::PermissionResource, &r)))
    }

    pub async fn read_resource(
        &self,
        resource_name: ResourceName,
        id: i32,
    ) -> Result<DatabaseResource, DbError> {
        self.read_resource_scoped(resource_name, id, &TenantContext::SuperAdmin)
            .await
    }

    pub async fn read_resource_scoped(
        &self,
        resource_name: ResourceName,
        id: i32,
        ctx: &TenantContext,
    ) -> Result<DatabaseResource, DbError> {
        let query = format!(
            "SELECT id, inner_content, external_content, sangh_branch FROM {} WHERE id = $1;",
            resource_name.table_name()
        );
        let conn = self.acquire_for_ctx(ctx).await?;
        let rows_res = conn.client().query(&query[..], &[&id]).await;
        let rows = conn.finish(rows_res).await?;
        if rows.is_empty() {
            return Ok(DatabaseResource {
                id: None,
                resource_name: Some(resource_name),
                inner_content: None,
                external_content: None,
                sangh_branch: None,
            });
        }
        let resource = Self::row_to_resource(resource_name, &rows[0]);
        if !ctx.allows_resource(&resource) {
            return Ok(DatabaseResource {
                id: None,
                resource_name: Some(resource_name),
                inner_content: None,
                external_content: None,
                sangh_branch: None,
            });
        }
        Ok(resource)
    }

    pub async fn read_all_resource(
        &self,
        resource_name: ResourceName,
    ) -> Result<Vec<DatabaseResource>, DbError> {
        self.read_all_resource_scoped(resource_name, &TenantContext::SuperAdmin)
            .await
    }

    pub async fn read_all_resource_scoped(
        &self,
        resource_name: ResourceName,
        ctx: &TenantContext,
    ) -> Result<Vec<DatabaseResource>, DbError> {
        let query = format!(
            "SELECT id, inner_content, external_content, sangh_branch FROM {};",
            resource_name.table_name()
        );
        let conn = self.acquire_for_ctx(ctx).await?;
        if self.query_stream_enabled {
            let stream_res = conn
                .client()
                .query_raw(
                    &query[..],
                    std::iter::empty::<&(dyn tokio_postgres::types::ToSql + Sync)>(),
                )
                .await;
            let mut resources = Vec::new();
            let map_res: Result<(), tokio_postgres::Error> = match stream_res {
                Ok(stream) => {
                    futures_util::pin_mut!(stream);
                    use futures_util::StreamExt;
                    while let Some(row_res) = stream.next().await {
                        let row = row_res?;
                        let resource = Self::row_to_resource(resource_name, &row);
                        if ctx.allows_resource(&resource) {
                            resources.push(resource);
                        }
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            };
            conn.finish(map_res).await?;
            return Ok(resources);
        }

        let rows_res = conn.client().query(&query[..], &[]).await;
        let rows = conn.finish(rows_res).await?;
        let mut resources = Vec::with_capacity(rows.len());
        for row in rows {
            let resource = Self::row_to_resource(resource_name, &row);
            if ctx.allows_resource(&resource) {
                resources.push(resource);
            }
        }
        Ok(resources)
    }

    /// Queries paginated, newest-first `AuditTrailResource` rows directly from PostgreSQL so
    /// logs beyond the in-memory `MAX_AUDIT_ENTRIES` cap remain queryable without unbounded RAM.
    pub async fn query_audit_trail_page(
        &self,
        filter: &AuditSqlFilter,
        limit: usize,
        offset: usize,
    ) -> Result<(usize, Vec<DatabaseResource>), DbError> {
        enum BindVal {
            Text(String),
            Int8(i64),
        }

        let mut clauses: Vec<String> = vec!["inner_content IS NOT NULL".to_string()];
        let mut binds: Vec<BindVal> = Vec::new();
        fn push_bind(binds: &mut Vec<BindVal>, v: BindVal) -> usize {
            binds.push(v);
            binds.len()
        }

        if let Some(ref cat) = filter.category {
            let p = push_bind(&mut binds, BindVal::Text(cat.clone()));
            clauses.push(format!("inner_content->>'category' = ${p}"));
        }
        if let Some(ref act) = filter.action {
            let p = push_bind(&mut binds, BindVal::Text(act.clone()));
            clauses.push(format!("inner_content->>'action' = ${p}"));
        }
        if let Some(ref out) = filter.outcome {
            let p = push_bind(&mut binds, BindVal::Text(out.clone()));
            clauses.push(format!("inner_content->>'outcome' = ${p}"));
        }
        if let Some(ref res) = filter.resource {
            let p = push_bind(&mut binds, BindVal::Text(res.to_ascii_lowercase()));
            clauses.push(format!(
                "lower(COALESCE(inner_content->>'resourceName', '')) = ${p}"
            ));
        }
        if let Some(ref rid) = filter.resource_id {
            let p = push_bind(&mut binds, BindVal::Text(rid.clone()));
            clauses.push(format!("COALESCE(inner_content->>'resourceId', '') = ${p}"));
        }
        if let Some(ref actor) = filter.actor {
            let p_email = push_bind(&mut binds, BindVal::Text(actor.to_ascii_lowercase()));
            let p_uid = push_bind(&mut binds, BindVal::Text(actor.clone()));
            clauses.push(format!(
                "(lower(COALESCE(inner_content->'actor'->>'email', '')) = ${p_email} \
                  OR COALESCE(inner_content->'actor'->>'userId', '') = ${p_uid})"
            ));
        }
        if let Some(ref role) = filter.role {
            let p = push_bind(&mut binds, BindVal::Text(role.to_ascii_lowercase()));
            clauses.push(format!(
                "lower(COALESCE(inner_content->'actor'->>'role', '')) = ${p}"
            ));
        }
        if let Some(ref branch) = filter.branch {
            let p = push_bind(&mut binds, BindVal::Text(branch.to_ascii_lowercase()));
            clauses.push(format!(
                "lower(COALESCE(inner_content->'actor'->>'branch', '')) = ${p}"
            ));
        }
        if let Some(ref from) = filter.from {
            let p = push_bind(&mut binds, BindVal::Text(from.clone()));
            clauses.push(format!(
                "COALESCE(inner_content->>'timestamp', '') >= ${p}"
            ));
        }
        if let Some(ref to) = filter.to {
            let p = push_bind(&mut binds, BindVal::Text(to.clone()));
            clauses.push(format!(
                "COALESCE(inner_content->>'timestamp', '') <= ${p}"
            ));
        }
        if let Some(ref needle) = filter.search_lower {
            let escaped = needle
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            let p = push_bind(&mut binds, BindVal::Text(format!("%{escaped}%")));
            clauses.push(format!(
                "(COALESCE(inner_content->>'auditId', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->>'summary', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->>'resourceName', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->>'resourceId', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->'actor'->>'email', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->'actor'->>'branch', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->'request'->>'requestId', '') ILIKE ${p} ESCAPE '\\' \
                  OR COALESCE(inner_content->'request'->>'path', '') ILIKE ${p} ESCAPE '\\')"
            ));
        }

        let where_sql = clauses.join(" AND ");
        let count_sql = format!("SELECT COUNT(*)::BIGINT FROM audittrailresource WHERE {where_sql};");
        let count_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = binds
            .iter()
            .map(|b| match b {
                BindVal::Text(s) => s as &(dyn tokio_postgres::types::ToSql + Sync),
                BindVal::Int8(n) => n as &(dyn tokio_postgres::types::ToSql + Sync),
            })
            .collect();

        let conn_count = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let count_res = conn_count.client().query(&count_sql[..], &count_refs).await;
        let count_rows = conn_count.finish(count_res).await?;
        let total = count_rows
            .first()
            .map(|r| r.get::<usize, i64>(0).max(0) as usize)
            .unwrap_or(0);

        if total == 0 || limit == 0 || offset >= total {
            return Ok((total, Vec::new()));
        }

        let p_limit = push_bind(&mut binds, BindVal::Int8(i64::try_from(limit).unwrap_or(100)));
        let p_offset = push_bind(&mut binds, BindVal::Int8(i64::try_from(offset).unwrap_or(0)));
        let page_sql = format!(
            "SELECT id, inner_content, external_content, sangh_branch \
             FROM audittrailresource \
             WHERE {where_sql} \
             ORDER BY id DESC \
             LIMIT ${p_limit} OFFSET ${p_offset};"
        );
        let page_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = binds
            .iter()
            .map(|b| match b {
                BindVal::Text(s) => s as &(dyn tokio_postgres::types::ToSql + Sync),
                BindVal::Int8(n) => n as &(dyn tokio_postgres::types::ToSql + Sync),
            })
            .collect();

        let conn_page = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let page_res = conn_page.client().query(&page_sql[..], &page_refs).await;
        let rows = conn_page.finish(page_res).await?;
        let items = rows
            .into_iter()
            .map(|r| Self::row_to_resource(ResourceName::AuditTrailResource, &r))
            .collect();
        Ok((total, items))
    }

    /// Queries paginated entity audit timeline directly from PostgreSQL.
    pub async fn query_audit_entity_history(
        &self,
        resource_name: &str,
        resource_id: &str,
        limit: usize,
        offset: usize,
        ascending: bool,
    ) -> Result<(usize, Vec<DatabaseResource>), DbError> {
        let res_lower = resource_name.trim().to_ascii_lowercase();
        let rid_trimmed = resource_id.trim().to_string();

        let count_sql = "SELECT COUNT(*)::BIGINT \
                         FROM audittrailresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(COALESCE(inner_content->>'resourceName', '')) = $1 \
                           AND COALESCE(inner_content->>'resourceId', '') = $2;";
        let conn_count = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let count_res = conn_count
            .client()
            .query(count_sql, &[&res_lower, &rid_trimmed])
            .await;
        let count_rows = conn_count.finish(count_res).await?;
        let total = count_rows
            .first()
            .map(|r| r.get::<usize, i64>(0).max(0) as usize)
            .unwrap_or(0);

        if total == 0 || limit == 0 || offset >= total {
            return Ok((total, Vec::new()));
        }

        let order_dir = if ascending { "ASC" } else { "DESC" };
        let page_sql = format!(
            "SELECT id, inner_content, external_content, sangh_branch \
             FROM audittrailresource \
             WHERE inner_content IS NOT NULL \
               AND lower(COALESCE(inner_content->>'resourceName', '')) = $1 \
               AND COALESCE(inner_content->>'resourceId', '') = $2 \
             ORDER BY id {order_dir} \
             LIMIT $3 OFFSET $4;"
        );
        let limit_i64 = i64::try_from(limit).unwrap_or(100);
        let offset_i64 = i64::try_from(offset).unwrap_or(0);
        let conn_page = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let page_res = conn_page
            .client()
            .query(&page_sql[..], &[&res_lower, &rid_trimmed, &limit_i64, &offset_i64])
            .await;
        let rows = conn_page.finish(page_res).await?;
        let items = rows
            .into_iter()
            .map(|r| Self::row_to_resource(ResourceName::AuditTrailResource, &r))
            .collect();
        Ok((total, items))
    }

    /// Aggregates counts by `(category, action, outcome, resourceName)` directly in PostgreSQL.
    pub async fn query_audit_summary_rows(
        &self,
        from: Option<&str>,
        to: Option<&str>,
        branch: Option<&str>,
    ) -> Result<Vec<(String, String, String, Option<String>, Option<String>, i64)>, DbError> {
        let mut clauses: Vec<String> = vec!["inner_content IS NOT NULL".to_string()];
        let mut strings: Vec<String> = Vec::new();
        let mut next_param = |s: String| -> usize {
            strings.push(s);
            strings.len()
        };

        if let Some(b) = branch.map(str::trim).filter(|s| !s.is_empty()) {
            let p = next_param(b.to_ascii_lowercase());
            clauses.push(format!(
                "lower(COALESCE(inner_content->'actor'->>'branch', '')) = ${p}"
            ));
        }
        if let Some(f) = from.map(str::trim).filter(|s| !s.is_empty()) {
            let p = next_param(f.to_string());
            clauses.push(format!(
                "COALESCE(inner_content->>'timestamp', '') >= ${p}"
            ));
        }
        if let Some(t) = to.map(str::trim).filter(|s| !s.is_empty()) {
            let p = next_param(t.to_string());
            clauses.push(format!(
                "COALESCE(inner_content->>'timestamp', '') <= ${p}"
            ));
        }

        let sql = format!(
            "SELECT COALESCE(inner_content->>'category', ''), \
                    COALESCE(inner_content->>'action', ''), \
                    COALESCE(inner_content->>'outcome', ''), \
                    inner_content->>'resourceName', \
                    MAX(inner_content->>'timestamp'), \
                    COUNT(*)::BIGINT \
             FROM audittrailresource \
             WHERE {} \
             GROUP BY 1, 2, 3, 4;",
            clauses.join(" AND ")
        );
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = strings
            .iter()
            .map(|s| s as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res = conn.client().query(&sql[..], &refs).await;
        let rows = conn.finish(res).await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push((
                r.get::<usize, String>(0),
                r.get::<usize, String>(1),
                r.get::<usize, String>(2),
                r.get::<usize, Option<String>>(3),
                r.get::<usize, Option<String>>(4),
                r.get::<usize, i64>(5),
            ));
        }
        Ok(out)
    }

    /// Computes `(today_events, unique_actors)` across matching audit trail rows in PostgreSQL.
    pub async fn query_audit_today_and_actors(
        &self,
        from: Option<&str>,
        to: Option<&str>,
        branch: Option<&str>,
        since_iso: &str,
    ) -> Result<(i64, i64), DbError> {
        let mut clauses: Vec<String> = vec!["inner_content IS NOT NULL".to_string()];
        let mut strings: Vec<String> = Vec::new();
        let mut next_param = |s: String| -> usize {
            strings.push(s);
            strings.len()
        };

        if let Some(b) = branch.map(str::trim).filter(|s| !s.is_empty()) {
            let p = next_param(b.to_ascii_lowercase());
            clauses.push(format!(
                "lower(COALESCE(inner_content->'actor'->>'branch', '')) = ${p}"
            ));
        }
        if let Some(f) = from.map(str::trim).filter(|s| !s.is_empty()) {
            let p = next_param(f.to_string());
            clauses.push(format!(
                "COALESCE(inner_content->>'timestamp', '') >= ${p}"
            ));
        }
        if let Some(t) = to.map(str::trim).filter(|s| !s.is_empty()) {
            let p = next_param(t.to_string());
            clauses.push(format!(
                "COALESCE(inner_content->>'timestamp', '') <= ${p}"
            ));
        }
        let p_since = next_param(since_iso.to_string());
        let sql = format!(
            "SELECT \
                COUNT(*) FILTER (WHERE COALESCE(inner_content->>'timestamp', '') >= ${p_since})::BIGINT, \
                COUNT(DISTINCT NULLIF(LOWER(COALESCE(NULLIF(BTRIM(inner_content->'actor'->>'email'), ''), \
                    CASE WHEN inner_content->'actor'->>'userId' IS NOT NULL THEN 'user:' || (inner_content->'actor'->>'userId') ELSE '' END)), ''))::BIGINT \
             FROM audittrailresource \
             WHERE {};",
            clauses.join(" AND ")
        );
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = strings
            .iter()
            .map(|s| s as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res = conn.client().query_one(&sql[..], &refs).await;
        let row = conn.finish(res).await?;
        Ok((row.get::<usize, i64>(0), row.get::<usize, i64>(1)))
    }

    pub async fn count_and_latest_audit_trail(&self) -> Result<(usize, Option<String>), DbError> {
        let sql = "SELECT COUNT(*)::BIGINT, MAX(inner_content->>'timestamp') \
                   FROM audittrailresource \
                   WHERE inner_content IS NOT NULL;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res = conn.client().query(sql, &[]).await;
        let rows = conn.finish(res).await?;
        let Some(r) = rows.first() else {
            return Ok((0, None));
        };
        let count = r.get::<usize, i64>(0).max(0) as usize;
        let latest = r.get::<usize, Option<String>>(1);
        Ok((count, latest))
    }

    fn prepare_external_content_for_create(
        external: &Option<serde_json::Value>,
    ) -> Option<serde_json::Value> {
        let mut external_content = external.clone();
        let created_time = serde_json::Value::String(
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        );
        match external_content {
            Some(serde_json::Value::Object(ref mut map)) => {
                map.insert("createdTime".to_string(), created_time);
            }
            None | Some(serde_json::Value::Null) => {
                external_content = Some(serde_json::json!({ "createdTime": created_time }));
            }
            Some(_) => {}
        }
        external_content
    }

    pub async fn create_resource(
        &self,
        resource_name: ResourceName,
        resource: impl std::borrow::Borrow<DatabaseResource>,
    ) -> Result<i32, DbError> {
        self.create_resource_with_ctx(resource_name, resource.borrow(), &TenantContext::SuperAdmin)
            .await
    }

    fn needs_conflict_scan(resource_name: ResourceName, candidate: &DatabaseResource) -> bool {
        let Some(inner) = candidate
            .inner_content
            .as_ref()
            .filter(|v| !v.is_null())
        else {
            return false;
        };
        match resource_name {
            ResourceName::BranchResource => {
                narayani_core::extract_branch_code(inner).is_some()
                    || narayani_core::extract_branch_name(inner).is_some()
            }
            ResourceName::UserResource => narayani_core::extract_user_email(inner).is_some(),
            ResourceName::SettingResource => narayani_core::extract_setting_sangh_code(inner).is_some(),
            ResourceName::VehicleCategoryResource => {
                narayani_core::extract_vehicle_category_name(inner).is_some()
            }
            _ => false,
        }
    }

    fn validate_write_payload(
        resource_name: ResourceName,
        candidate: &DatabaseResource,
    ) -> Result<(), DbError> {
        let Some(inner) = candidate
            .inner_content
            .as_ref()
            .filter(|v| !v.is_null())
        else {
            return Ok(());
        };
        match resource_name {
            ResourceName::BranchResource => {
                narayani_core::validate_branch_resource_payload(inner)
                    .map_err(DbError::InvalidInput)?;
            }
            ResourceName::SettingResource => {
                if narayani_core::setting_has_explicit_empty_sangh_code(inner) {
                    return Err(DbError::InvalidInput(
                        "SettingResource 'sanghCode' cannot be null or empty".to_string(),
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn check_write_conflict(
        resource_name: ResourceName,
        candidate: &DatabaseResource,
        exclude_id: Option<i32>,
        existing: &[DatabaseResource],
    ) -> Result<(), DbError> {
        match resource_name {
            ResourceName::BranchResource => {
                if let Some(conflict) = narayani_core::find_branch_resource_conflict(
                    candidate,
                    exclude_id,
                    existing.iter(),
                ) {
                    return Err(DbError::Conflict(conflict.to_string()));
                }
            }
            ResourceName::UserResource => {
                if let Some(conflict) =
                    narayani_core::find_user_email_conflict(candidate, exclude_id, existing.iter())
                {
                    return Err(DbError::Conflict(conflict.to_string()));
                }
            }
            ResourceName::SettingResource => {
                if let Some(conflict) = narayani_core::find_setting_sangh_code_conflict(
                    candidate,
                    exclude_id,
                    existing.iter(),
                ) {
                    return Err(DbError::Conflict(conflict.to_string()));
                }
            }
            ResourceName::VehicleCategoryResource => {
                if let Some(conflict) = narayani_core::find_vehicle_category_name_conflict(
                    candidate,
                    exclude_id,
                    existing.iter(),
                ) {
                    return Err(DbError::Conflict(format!(
                        "VehicleCategory '{}' already exists (existing id: {:?})",
                        conflict.name, conflict.existing_id
                    )));
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Indexed targeted lookup for conflict candidates (avoids `SELECT *` full-table scan).
    async fn find_conflict_candidates(
        &self,
        resource_name: ResourceName,
        candidate: &DatabaseResource,
    ) -> Result<Vec<DatabaseResource>, DbError> {
        let Some(inner) = candidate
            .inner_content
            .as_ref()
            .filter(|v| !v.is_null())
        else {
            return Ok(Vec::new());
        };
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let rows_res = match resource_name {
            ResourceName::UserResource => {
                let email = narayani_core::extract_user_email(inner).unwrap_or_default();
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM userresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(btrim(COALESCE(inner_content->>'email', inner_content->>'Email', ''))) = lower(btrim($1));";
                conn.client().query(q, &[&email]).await
            }
            ResourceName::BranchResource => {
                let code = narayani_core::extract_branch_code(inner).unwrap_or_default();
                let name = narayani_core::extract_branch_name(inner).unwrap_or_default();
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM branchresource \
                         WHERE inner_content IS NOT NULL \
                           AND (\
                               ($1 <> '' AND lower(btrim(COALESCE(inner_content->>'code', inner_content->>'Code', inner_content->>'branchCode', inner_content->>'BranchCode', ''))) = lower(btrim($1))) \
                               OR ($2 <> '' AND lower(btrim(COALESCE(inner_content->>'name', inner_content->>'Name', inner_content->>'branchName', inner_content->>'BranchName', ''))) = lower(btrim($2)))\
                           );";
                conn.client().query(q, &[&code, &name]).await
            }
            ResourceName::SettingResource => {
                let code = narayani_core::extract_setting_sangh_code(inner).unwrap_or_default();
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM settingresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(btrim(COALESCE(inner_content->>'sanghCode', inner_content->>'sangh_code', inner_content->>'SANGH_CODE', ''))) = lower(btrim($1));";
                conn.client().query(q, &[&code]).await
            }
            ResourceName::VehicleCategoryResource => {
                let name = narayani_core::extract_vehicle_category_name(inner).unwrap_or_default();
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM vehiclecategoryresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(btrim(COALESCE(inner_content->>'name', inner_content->>'Name', inner_content->>'categoryName', inner_content->>'category_name', inner_content->>'category', ''))) = lower(btrim($1));";
                conn.client().query(q, &[&name]).await
            }
            _ => {
                conn.finish(Ok(())).await?;
                return Ok(Vec::new());
            }
        };
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .map(|r| Self::row_to_resource(resource_name, &r))
            .collect())
    }

    fn sangh_branch_slugs_case_expr(param: &str) -> String {
        format!(
            "CASE WHEN COALESCE(btrim({param}::text), '') = '' THEN NULL ELSE ARRAY(\
                SELECT DISTINCT btrim(regexp_replace(lower(btrim(tok)), '[^a-z0-9]+', '-', 'g'), '-') \
                FROM regexp_split_to_table({param}::text, '[,;]') AS split_tok(tok) WHERE btrim(tok) <> ''\
            ) END"
        )
    }

    fn single_insert_sql(table: &str) -> String {
        let slugs_expr = Self::sangh_branch_slugs_case_expr("$3");
        format!(
            "INSERT INTO {table} (inner_content, external_content, sangh_branch, sangh_branch_slugs) \
             VALUES ($1::jsonb, $2::jsonb, $3::text, {slugs_expr}) RETURNING id;"
        )
    }

    fn single_update_sql(table: &str) -> String {
        let slugs_expr = Self::sangh_branch_slugs_case_expr("$3");
        format!(
            "UPDATE {table} SET inner_content = $1::jsonb, external_content = $2::jsonb, sangh_branch = $3::text, \
             sangh_branch_slugs = {slugs_expr} WHERE id = $4::int4;"
        )
    }

    async fn create_resource_direct_with_ctx(
        &self,
        resource_name: ResourceName,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<i32, DbError> {
        Self::validate_write_payload(resource_name, resource)?;
        if Self::needs_conflict_scan(resource_name, resource) {
            let existing = self.find_conflict_candidates(resource_name, resource).await?;
            Self::check_write_conflict(resource_name, resource, None, &existing)?;
        }
        let table = resource_name.table_name();
        let query = Self::single_insert_sql(&table);
        let external_content = Self::prepare_external_content_for_create(&resource.external_content);
        let sangh_branch = extract_sangh_branch_from_resource(resource);
        let conn = self.acquire_for_ctx(ctx).await?;
        let rows_res = conn
            .client()
            .query(
                &query[..],
                &[&resource.inner_content, &external_content, &sangh_branch],
            )
            .await;
        let err = match conn.finish(rows_res).await {
            Ok(rows) => return Ok(rows[0].get(0)),
            Err(err) => err,
        };
        if err.is_undefined_sangh_branch_slugs_column() {
            let legacy_q = format!(
                "INSERT INTO {table} (inner_content, external_content, sangh_branch) \
                 VALUES ($1::jsonb, $2::jsonb, $3::text) RETURNING id;"
            );
            let fallback_conn = self.acquire_for_ctx(ctx).await?;
            let fallback_res = fallback_conn
                .client()
                .query(
                    &legacy_q[..],
                    &[&resource.inner_content, &external_content, &sangh_branch],
                )
                .await;
            let rows = fallback_conn.finish(fallback_res).await.map_err(|e| {
                if e.is_conflict() {
                    DbError::Conflict(format!("{resource_name:?} conflict: {e}"))
                } else {
                    e
                }
            })?;
            return Ok(rows[0].get(0));
        }
        Err(if err.is_conflict() {
            DbError::Conflict(format!("{resource_name:?} conflict: {err}"))
        } else {
            err
        })
    }

    async fn create_resource_with_ctx(
        &self,
        resource_name: ResourceName,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<i32, DbError> {
        Self::validate_write_payload(resource_name, resource)?;
        if self.create_batcher.window.is_zero() {
            return self
                .create_resource_direct_with_ctx(resource_name, resource, ctx)
                .await;
        }

        let key = CreateBatchKey {
            resource_name,
            rls_ctx: self.rls_session_enabled.then(|| ctx.clone()),
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let spawn_flusher = {
            let mut buckets = self
                .create_batcher
                .buckets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let bucket = buckets.entry(key.clone()).or_insert_with(|| CreateBatchBucket {
                items: Vec::new(),
                flush_scheduled: false,
                flush_now: Arc::new(tokio::sync::Notify::new()),
            });
            bucket.items.push(PendingCreate {
                resource: resource.clone(),
                reply: tx,
            });
            let should_spawn = if !bucket.flush_scheduled {
                bucket.flush_scheduled = true;
                true
            } else {
                false
            };
            let notify_opt = (bucket.items.len() >= self.create_batcher.max_batch_size)
                .then(|| Arc::clone(&bucket.flush_now));
            let flush_now = Arc::clone(&bucket.flush_now);
            drop(buckets);
            if let Some(n) = notify_opt {
                n.notify_one();
            }
            should_spawn.then_some(flush_now)
        };

        if let Some(flush_now) = spawn_flusher {
            let db = self.clone();
            let key_clone = key;
            let window = self.create_batcher.window;
            let max_batch_size = self.create_batcher.max_batch_size;
            tokio::spawn(async move {
                loop {
                    let already_full = {
                        let buckets = db
                            .create_batcher
                            .buckets
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        buckets
                            .get(&key_clone)
                            .is_some_and(|b| b.items.len() >= max_batch_size)
                    };
                    if !already_full {
                        tokio::select! {
                            _ = tokio::time::sleep(window) => {}
                            _ = flush_now.notified() => {}
                        }
                    }

                    let drained = {
                        let mut buckets = db
                            .create_batcher
                            .buckets
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        let Some(bucket) = buckets.get_mut(&key_clone) else {
                            break;
                        };
                        let take = bucket.items.len().min(max_batch_size);
                        let drained: Vec<PendingCreate> = bucket.items.drain(..take).collect();
                        if bucket.items.is_empty() {
                            bucket.flush_scheduled = false;
                            buckets.remove(&key_clone);
                        }
                        drained
                    };

                    if !drained.is_empty() {
                        db.flush_create_batch(&key_clone, drained).await;
                    }

                    let keep_going = {
                        let buckets = db
                            .create_batcher
                            .buckets
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        buckets
                            .get(&key_clone)
                            .is_some_and(|b| b.flush_scheduled)
                    };
                    if !keep_going {
                        break;
                    }
                }
            });
        }

        rx.await.map_err(|_| {
            DbError::Pool("Create batch worker dropped reply channel".to_string())
        })?
    }

    async fn find_batch_conflict_candidates(
        &self,
        resource_name: ResourceName,
        batch: &[PendingCreate],
    ) -> Result<Vec<DatabaseResource>, DbError> {
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let rows_res = match resource_name {
            ResourceName::UserResource => {
                let mut emails: Vec<String> = Vec::with_capacity(batch.len());
                for item in batch {
                    if let Some(inner) = item.resource.inner_content.as_ref().filter(|v| !v.is_null()) {
                        if let Some(email) = narayani_core::extract_user_email(inner) {
                            let low = email.trim().to_ascii_lowercase();
                            if !low.is_empty() && !emails.contains(&low) {
                                emails.push(low);
                            }
                        }
                    }
                }
                if emails.is_empty() {
                    conn.finish(Ok(())).await?;
                    return Ok(Vec::new());
                }
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM userresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(btrim(COALESCE(inner_content->>'email', inner_content->>'Email', ''))) = ANY($1::text[]);";
                conn.client().query(q, &[&emails]).await
            }
            ResourceName::BranchResource => {
                let mut codes: Vec<String> = Vec::with_capacity(batch.len());
                let mut names: Vec<String> = Vec::with_capacity(batch.len());
                for item in batch {
                    if let Some(inner) = item.resource.inner_content.as_ref().filter(|v| !v.is_null()) {
                        if let Some(code) = narayani_core::extract_branch_code(inner) {
                            let low = code.trim().to_ascii_lowercase();
                            if !low.is_empty() && !codes.contains(&low) {
                                codes.push(low);
                            }
                        }
                        if let Some(name) = narayani_core::extract_branch_name(inner) {
                            let low = name.trim().to_ascii_lowercase();
                            if !low.is_empty() && !names.contains(&low) {
                                names.push(low);
                            }
                        }
                    }
                }
                if codes.is_empty() && names.is_empty() {
                    conn.finish(Ok(())).await?;
                    return Ok(Vec::new());
                }
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM branchresource \
                         WHERE inner_content IS NOT NULL \
                           AND (\
                               lower(btrim(COALESCE(inner_content->>'code', inner_content->>'Code', inner_content->>'branchCode', inner_content->>'BranchCode', ''))) = ANY($1::text[]) \
                               OR lower(btrim(COALESCE(inner_content->>'name', inner_content->>'Name', inner_content->>'branchName', inner_content->>'BranchName', ''))) = ANY($2::text[])\
                           );";
                conn.client().query(q, &[&codes, &names]).await
            }
            ResourceName::SettingResource => {
                let mut codes: Vec<String> = Vec::with_capacity(batch.len());
                for item in batch {
                    if let Some(inner) = item.resource.inner_content.as_ref().filter(|v| !v.is_null()) {
                        if let Some(code) = narayani_core::extract_setting_sangh_code(inner) {
                            let low = code.trim().to_ascii_lowercase();
                            if !low.is_empty() && !codes.contains(&low) {
                                codes.push(low);
                            }
                        }
                    }
                }
                if codes.is_empty() {
                    conn.finish(Ok(())).await?;
                    return Ok(Vec::new());
                }
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM settingresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(btrim(COALESCE(inner_content->>'sanghCode', inner_content->>'sangh_code', inner_content->>'SANGH_CODE', ''))) = ANY($1::text[]);";
                conn.client().query(q, &[&codes]).await
            }
            ResourceName::VehicleCategoryResource => {
                let mut names: Vec<String> = Vec::with_capacity(batch.len());
                for item in batch {
                    if let Some(inner) = item.resource.inner_content.as_ref().filter(|v| !v.is_null()) {
                        if let Some(name) = narayani_core::extract_vehicle_category_name(inner) {
                            let low = name.trim().to_lowercase();
                            if !low.is_empty() && !names.contains(&low) {
                                names.push(low);
                            }
                        }
                    }
                }
                if names.is_empty() {
                    conn.finish(Ok(())).await?;
                    return Ok(Vec::new());
                }
                let q = "SELECT id, inner_content, external_content, sangh_branch \
                         FROM vehiclecategoryresource \
                         WHERE inner_content IS NOT NULL \
                           AND lower(btrim(COALESCE(inner_content->>'name', inner_content->>'Name', inner_content->>'categoryName', inner_content->>'category_name', inner_content->>'category', ''))) = ANY($1::text[]);";
                conn.client().query(q, &[&names]).await
            }
            _ => {
                conn.finish(Ok(())).await?;
                return Ok(Vec::new());
            }
        };
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .map(|r| Self::row_to_resource(resource_name, &r))
            .collect())
    }

    async fn flush_create_batch(&self, key: &CreateBatchKey, batch: Vec<PendingCreate>) {
        if batch.is_empty() {
            return;
        }
        let resource_name = key.resource_name;
        let ctx = key.rls_ctx.as_ref().unwrap_or(&TenantContext::SuperAdmin);

        if batch.len() == 1 {
            let item = batch.into_iter().next().expect("len == 1");
            let single = self
                .create_resource_direct_with_ctx(resource_name, &item.resource, ctx)
                .await;
            if single.is_ok() {
                self.create_batcher
                    .batches_flushed
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.create_batcher
                    .items_batched
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            let _ = item.reply.send(single);
            return;
        }

        let needs_conflicts = batch
            .iter()
            .any(|item| Self::needs_conflict_scan(resource_name, &item.resource));
        let to_insert: Vec<PendingCreate> = if needs_conflicts {
            let existing_res = if self.is_pooled() {
                self.find_batch_conflict_candidates(resource_name, &batch).await
            } else {
                self.read_all_resource(resource_name).await
            };
            let mut seen = match existing_res {
                Ok(rows) => rows,
                Err(err) => {
                    let msg = err.to_string();
                    for item in batch {
                        let _ = item.reply.send(Err(DbError::Pool(msg.clone())));
                    }
                    return;
                }
            };
            let mut accepted = Vec::with_capacity(batch.len());
            for item in batch {
                if Self::needs_conflict_scan(resource_name, &item.resource) {
                    if let Err(conflict) =
                        Self::check_write_conflict(resource_name, &item.resource, None, &seen)
                    {
                        let _ = item.reply.send(Err(conflict));
                        continue;
                    }
                    seen.push(item.resource.clone());
                }
                accepted.push(item);
            }
            accepted
        } else {
            batch
        };

        if to_insert.is_empty() {
            return;
        }
        if to_insert.len() == 1 {
            let item = to_insert.into_iter().next().expect("len == 1");
            let single = self
                .create_resource_direct_with_ctx(resource_name, &item.resource, ctx)
                .await;
            if single.is_ok() {
                self.create_batcher
                    .batches_flushed
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.create_batcher
                    .items_batched
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            let _ = item.reply.send(single);
            return;
        }

        let table = resource_name.table_name();
        let query = format!(
            "INSERT INTO {table} (inner_content, external_content, sangh_branch, sangh_branch_slugs) \
             SELECT u.ic, u.ec, u.sb, \
             CASE WHEN u.slugs IS NULL THEN NULL ELSE ARRAY(SELECT jsonb_array_elements_text(u.slugs)) END \
             FROM UNNEST($1::jsonb[], $2::jsonb[], $3::text[], $4::jsonb[]) AS u(ic, ec, sb, slugs) \
             RETURNING id;"
        );

        let mut inners: Vec<Option<serde_json::Value>> = Vec::with_capacity(to_insert.len());
        let mut externals: Vec<Option<serde_json::Value>> = Vec::with_capacity(to_insert.len());
        let mut branches: Vec<Option<String>> = Vec::with_capacity(to_insert.len());
        let mut slugs_json: Vec<Option<serde_json::Value>> = Vec::with_capacity(to_insert.len());
        for item in &to_insert {
            inners.push(item.resource.inner_content.clone());
            externals.push(Self::prepare_external_content_for_create(
                &item.resource.external_content,
            ));
            branches.push(extract_sangh_branch_from_resource(&item.resource));
            let slugs = extract_sangh_branch_slugs(&item.resource);
            slugs_json.push(if slugs.is_empty() {
                None
            } else {
                Some(serde_json::Value::Array(
                    slugs.into_iter().map(serde_json::Value::String).collect(),
                ))
            });
        }

        let conn = match self.acquire_for_ctx(ctx).await {
            Ok(c) => c,
            Err(err) => {
                let msg = err.to_string();
                for item in to_insert {
                    let _ = item.reply.send(Err(DbError::Pool(msg.clone())));
                }
                return;
            }
        };

        let rows_res = conn
            .client()
            .query(&query[..], &[&inners, &externals, &branches, &slugs_json])
            .await;
        let finish_res = conn.finish(rows_res).await;

        let final_res = match finish_res {
            Ok(rows) => Ok(rows),
            Err(err) if err.is_undefined_sangh_branch_slugs_column() => {
                let legacy_q = format!(
                    "INSERT INTO {table} (inner_content, external_content, sangh_branch) \
                     SELECT u.ic, u.ec, u.sb \
                     FROM UNNEST($1::jsonb[], $2::jsonb[], $3::text[]) AS u(ic, ec, sb) \
                     RETURNING id;"
                );
                match self.acquire_for_ctx(ctx).await {
                    Ok(fallback_conn) => {
                        let fallback_rows = fallback_conn
                            .client()
                            .query(&legacy_q[..], &[&inners, &externals, &branches])
                            .await;
                        fallback_conn.finish(fallback_rows).await
                    }
                    Err(e) => Err(e),
                }
            }
            Err(err) => Err(err),
        };

        match final_res {
            Ok(rows) if rows.len() == to_insert.len() => {
                self.create_batcher
                    .batches_flushed
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.create_batcher
                    .items_batched
                    .fetch_add(to_insert.len() as u64, std::sync::atomic::Ordering::Relaxed);
                for (item, row) in to_insert.into_iter().zip(rows.into_iter()) {
                    let _ = item.reply.send(Ok(row.get::<usize, i32>(0)));
                }
            }
            Ok(rows) => {
                let msg = format!(
                    "Batched insert row count mismatch for {resource_name:?}: expected {}, got {}",
                    to_insert.len(),
                    rows.len()
                );
                for item in to_insert {
                    let _ = item.reply.send(Err(DbError::Pool(msg.clone())));
                }
            }
            Err(err) => {
                if to_insert.len() == 1 {
                    let item = to_insert.into_iter().next().expect("len == 1");
                    let mapped = if err.is_conflict() {
                        DbError::Conflict(format!("{resource_name:?} conflict: {err}"))
                    } else {
                        err
                    };
                    let _ = item.reply.send(Err(mapped));
                } else {
                    for item in to_insert {
                        let single = self
                            .create_resource_direct_with_ctx(resource_name, &item.resource, ctx)
                            .await;
                        let _ = item.reply.send(single);
                    }
                }
            }
        }
    }

    pub async fn create_resource_scoped_db(
        &self,
        resource_name: ResourceName,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<i32, DbError> {
        let mut scoped = resource.clone();
        ctx.enforce_write_on_resource(&mut scoped)
            .map_err(DbError::Pool)?;
        self.create_resource_with_ctx(resource_name, &scoped, ctx)
            .await
    }

    pub async fn create_resource_scoped(
        &self,
        resource_name: ResourceName,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<i32, String> {
        self.create_resource_scoped_db(resource_name, resource, ctx)
            .await
            .map_err(|e| format!("Database error: {}", e))
    }

    pub async fn batch_create_resources(
        &self,
        resource_name: ResourceName,
        resources: Vec<DatabaseResource>,
    ) -> Result<Vec<i32>, DbError> {
        if resources.is_empty() {
            return Ok(Vec::new());
        }
        let (ids, errors) = self.create_resources_batch(resource_name, &resources).await?;
        if let Some(first_err) = errors.into_iter().next() {
            return Err(DbError::Pool(first_err));
        }
        Ok(ids)
    }

    pub async fn create_resources_batch(
        &self,
        resource_name: ResourceName,
        resources: &[DatabaseResource],
    ) -> Result<(Vec<i32>, Vec<String>), DbError> {
        if resources.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        if matches!(
            resource_name,
            ResourceName::BranchResource
                | ResourceName::UserResource
                | ResourceName::SettingResource
                | ResourceName::VehicleCategoryResource
        ) {
            let mut seen = self.read_all_resource(resource_name).await?;
            for res in resources {
                Self::validate_write_payload(resource_name, res)?;
                Self::check_write_conflict(resource_name, res, None, &seen)?;
                seen.push(res.clone());
            }
        }

        let query = format!(
            "INSERT INTO {} (inner_content, external_content, sangh_branch, sangh_branch_slugs) \
             SELECT u.ic, u.ec, u.sb, \
             CASE WHEN u.slugs IS NULL THEN NULL ELSE ARRAY(SELECT jsonb_array_elements_text(u.slugs)) END \
             FROM UNNEST($1::jsonb[], $2::jsonb[], $3::text[], $4::jsonb[]) AS u(ic, ec, sb, slugs) \
             RETURNING id;",
            resource_name.table_name()
        );
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let mut created_ids = Vec::with_capacity(resources.len());
        let mut errors = Vec::new();

        for chunk in resources.chunks(500) {
            let mut inners: Vec<Option<serde_json::Value>> = Vec::with_capacity(chunk.len());
            let mut externals: Vec<Option<serde_json::Value>> = Vec::with_capacity(chunk.len());
            let mut branches: Vec<Option<String>> = Vec::with_capacity(chunk.len());
            let mut slugs_json: Vec<Option<serde_json::Value>> = Vec::with_capacity(chunk.len());

            for res in chunk {
                inners.push(res.inner_content.clone());
                externals.push(Self::prepare_external_content_for_create(&res.external_content));
                branches.push(extract_sangh_branch_from_resource(res));
                let slugs = extract_sangh_branch_slugs(res);
                slugs_json.push(if slugs.is_empty() {
                    None
                } else {
                    Some(serde_json::Value::Array(
                        slugs.into_iter().map(serde_json::Value::String).collect(),
                    ))
                });
            }

            match conn
                .client()
                .query(&query[..], &[&inners, &externals, &branches, &slugs_json])
                .await
            {
                Ok(rows) => {
                    for row in rows {
                        created_ids.push(row.get::<usize, i32>(0));
                    }
                }
                Err(err) => {
                    errors.push(format!("{err:?}"));
                    break;
                }
            }
        }

        if !errors.is_empty() {
            if conn.in_tx {
                let _ = conn.client().batch_execute("ROLLBACK").await;
            }
            drop(conn);
            return Ok((Vec::new(), errors));
        }

        conn.finish(Ok(())).await?;
        Ok((created_ids, errors))
    }

    pub async fn update_resource(
        &self,
        resource_name: ResourceName,
        id: i32,
        resource: impl std::borrow::Borrow<DatabaseResource>,
    ) -> Result<(), DbError> {
        let _ = self
            .update_resource_with_ctx_checked(
                resource_name,
                id,
                resource.borrow(),
                &TenantContext::SuperAdmin,
            )
            .await?;
        Ok(())
    }

    pub async fn update_resources_batch(
        &self,
        resource_name: ResourceName,
        updates: &[(i32, DatabaseResource)],
    ) -> Result<(usize, Vec<(i32, String)>), DbError> {
        if updates.is_empty() {
            return Ok((0, Vec::new()));
        }

        let table = resource_name.table_name();
        if !self.update_batching_enabled {
            let query = Self::single_update_sql(&table);
            let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
            let mut updated = 0usize;
            let mut errors = Vec::new();
            for (id, res) in updates {
                let sangh_branch = extract_sangh_branch_from_resource(res);
                match conn
                    .client()
                    .execute(
                        &query[..],
                        &[&res.inner_content, &res.external_content, &sangh_branch, id],
                    )
                    .await
                {
                    Ok(n) => updated += n as usize,
                    Err(err) => {
                        errors.push((*id, format!("{err:?}")));
                        break;
                    }
                }
            }
            if !errors.is_empty() {
                if conn.in_tx {
                    let _ = conn.client().batch_execute("ROLLBACK").await;
                }
                drop(conn);
                return Ok((0, errors));
            }
            conn.finish(Ok(())).await?;
            return Ok((updated, errors));
        }

        let query = format!(
            "UPDATE {} AS t SET \
             inner_content = u.ic, \
             external_content = u.ec, \
             sangh_branch = u.sb, \
             sangh_branch_slugs = CASE WHEN u.slugs IS NULL THEN NULL ELSE ARRAY(SELECT jsonb_array_elements_text(u.slugs)) END \
             FROM UNNEST($1::int4[], $2::jsonb[], $3::jsonb[], $4::text[], $5::jsonb[]) AS u(id, ic, ec, sb, slugs) \
             WHERE t.id = u.id;",
            table
        );
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let mut updated = 0usize;
        let mut errors = Vec::new();

        for chunk in updates.chunks(500) {
            let mut ids: Vec<i32> = Vec::with_capacity(chunk.len());
            let mut inners: Vec<Option<serde_json::Value>> = Vec::with_capacity(chunk.len());
            let mut externals: Vec<Option<serde_json::Value>> = Vec::with_capacity(chunk.len());
            let mut branches: Vec<Option<String>> = Vec::with_capacity(chunk.len());
            let mut slugs_json: Vec<Option<serde_json::Value>> = Vec::with_capacity(chunk.len());

            for (id, res) in chunk {
                ids.push(*id);
                inners.push(res.inner_content.clone());
                externals.push(res.external_content.clone());
                branches.push(extract_sangh_branch_from_resource(res));
                let slugs = extract_sangh_branch_slugs(res);
                slugs_json.push(if slugs.is_empty() {
                    None
                } else {
                    Some(serde_json::Value::Array(
                        slugs.into_iter().map(serde_json::Value::String).collect(),
                    ))
                });
            }

            match conn
                .client()
                .execute(
                    &query[..],
                    &[&ids, &inners, &externals, &branches, &slugs_json],
                )
                .await
            {
                Ok(n) => updated += n as usize,
                Err(err) => {
                    let db_err = DbError::from(err);
                    if db_err.is_undefined_sangh_branch_slugs_column() {
                        let legacy_q = format!(
                            "UPDATE {table} AS t SET \
                             inner_content = u.ic, \
                             external_content = u.ec, \
                             sangh_branch = u.sb \
                             FROM UNNEST($1::int4[], $2::jsonb[], $3::jsonb[], $4::text[]) AS u(id, ic, ec, sb) \
                             WHERE t.id = u.id;"
                        );
                        match conn
                            .client()
                            .execute(&legacy_q[..], &[&ids, &inners, &externals, &branches])
                            .await
                        {
                            Ok(n) => updated += n as usize,
                            Err(e2) => {
                                errors.push((chunk[0].0, format!("{e2:?}")));
                                break;
                            }
                        }
                    } else {
                        errors.push((chunk[0].0, format!("{db_err:?}")));
                        break;
                    }
                }
            }
        }

        if !errors.is_empty() {
            if conn.in_tx {
                let _ = conn.client().batch_execute("ROLLBACK").await;
            }
            drop(conn);
            return Ok((0, errors));
        }

        conn.finish(Ok(())).await?;
        Ok((updated, errors))
    }

    async fn update_resource_with_ctx_checked(
        &self,
        resource_name: ResourceName,
        id: i32,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<u64, DbError> {
        Self::validate_write_payload(resource_name, resource)?;
        if Self::needs_conflict_scan(resource_name, resource) {
            let existing = self.find_conflict_candidates(resource_name, resource).await?;
            Self::check_write_conflict(resource_name, resource, Some(id), &existing)?;
        }
        let table = resource_name.table_name();
        let query = Self::single_update_sql(&table);
        let sangh_branch = extract_sangh_branch_from_resource(resource);
        let conn = self.acquire_for_ctx(ctx).await?;
        let exec_res = conn
            .client()
            .execute(
                &query[..],
                &[
                    &resource.inner_content,
                    &resource.external_content,
                    &sangh_branch,
                    &id,
                ],
            )
            .await;
        let err = match conn.finish(exec_res).await {
            Ok(affected) => return Ok(affected),
            Err(err) => err,
        };
        if err.is_undefined_sangh_branch_slugs_column() {
            let legacy_q = format!(
                "UPDATE {table} SET inner_content = $1::jsonb, external_content = $2::jsonb, sangh_branch = $3::text WHERE id = $4::int4;"
            );
            let fallback_conn = self.acquire_for_ctx(ctx).await?;
            let fallback_res = fallback_conn
                .client()
                .execute(
                    &legacy_q[..],
                    &[
                        &resource.inner_content,
                        &resource.external_content,
                        &sangh_branch,
                        &id,
                    ],
                )
                .await;
            return fallback_conn.finish(fallback_res).await.map_err(|e| {
                if e.is_conflict() {
                    DbError::Conflict(format!("{resource_name:?} conflict: {e}"))
                } else {
                    e
                }
            });
        }
        Err(if err.is_conflict() {
            DbError::Conflict(format!("{resource_name:?} conflict: {err}"))
        } else {
            err
        })
    }

    pub async fn update_resource_scoped_db_checked(
        &self,
        resource_name: ResourceName,
        id: i32,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<u64, DbError> {
        let mut scoped = resource.clone();
        ctx.enforce_write_on_resource(&mut scoped)
            .map_err(DbError::Pool)?;
        self.update_resource_with_ctx_checked(resource_name, id, &scoped, ctx)
            .await
    }

    pub async fn update_resource_scoped_db(
        &self,
        resource_name: ResourceName,
        id: i32,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<(), DbError> {
        let _ = self
            .update_resource_scoped_db_checked(resource_name, id, resource, ctx)
            .await?;
        Ok(())
    }

    pub async fn update_resource_scoped(
        &self,
        resource_name: ResourceName,
        id: i32,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<(), String> {
        self.update_resource_scoped_db(resource_name, id, resource, ctx)
            .await
            .map_err(|e| format!("Database error: {}", e))
    }

    pub async fn delete_resource(
        &self,
        resource_name: ResourceName,
        id: i32,
    ) -> Result<(), DbError> {
        self.delete_resource_scoped(resource_name, id, &TenantContext::SuperAdmin)
            .await
    }

    pub async fn delete_resource_scoped_checked(
        &self,
        resource_name: ResourceName,
        id: i32,
        ctx: &TenantContext,
    ) -> Result<u64, DbError> {
        let query = format!(
            "DELETE FROM {} WHERE id = $1;",
            resource_name.table_name()
        );
        let conn = self.acquire_for_ctx(ctx).await?;
        let exec_res = conn.client().execute(&query[..], &[&id]).await;
        conn.finish(exec_res).await
    }

    pub async fn delete_resource_scoped(
        &self,
        resource_name: ResourceName,
        id: i32,
        ctx: &TenantContext,
    ) -> Result<(), DbError> {
        let _ = self
            .delete_resource_scoped_checked(resource_name, id, ctx)
            .await?;
        Ok(())
    }

    pub async fn delete_all_resources(
        &self,
        resource_name: ResourceName,
    ) -> Result<(), DbError> {
        let query = format!("DELETE FROM {};", resource_name.table_name());
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let exec_res = conn.client().execute(&query[..], &[]).await;
        conn.finish(exec_res).await?;
        Ok(())
    }

    pub async fn delete_tables(&self) -> Result<(), DbError> {
        let conn = self.acquire_raw().await?;
        for resource in &self.resource_name {
            let query = format!("DROP TABLE IF EXISTS {}", resource.table_name());
            conn.client().execute(&query[..], &[]).await?;
        }
        Ok(())
    }

    pub async fn create_report_tables(&self) -> Result<(), DbError> {
        let ddl = r#"
            CREATE TABLE IF NOT EXISTS report_receipts (
                receipt_id INTEGER PRIMARY KEY,
                receipt_number TEXT NOT NULL DEFAULT '',
                billing_type TEXT NOT NULL DEFAULT 'MEMBERSHIP',
                status TEXT NOT NULL DEFAULT 'PAID',
                branch_id TEXT NOT NULL DEFAULT '',
                branch_name_lower TEXT NOT NULL DEFAULT '',
                sangh_branch TEXT NOT NULL DEFAULT '',
                fiscal_year_id TEXT NOT NULL DEFAULT '',
                fiscal_year_canonical TEXT NOT NULL DEFAULT '',
                created_by_id TEXT NOT NULL DEFAULT '',
                created_by_name TEXT NOT NULL DEFAULT '',
                created_by_username TEXT NOT NULL DEFAULT '',
                vehicle_id TEXT NOT NULL DEFAULT '',
                vehicle_number_norm TEXT NOT NULL DEFAULT '',
                vehicle_type_norm TEXT NOT NULL DEFAULT '',
                customer_name TEXT NOT NULL DEFAULT '',
                customer_phone TEXT NOT NULL DEFAULT '',
                payment_date DATE,
                billing_date DATE,
                period_start DATE,
                period_end DATE,
                billing_months INTEGER NOT NULL DEFAULT 0,
                subtotal DOUBLE PRECISION NOT NULL DEFAULT 0,
                discount DOUBLE PRECISION NOT NULL DEFAULT 0,
                vat_amount DOUBLE PRECISION NOT NULL DEFAULT 0,
                total_amount DOUBLE PRECISION NOT NULL DEFAULT 0,
                payment_method TEXT NOT NULL DEFAULT '',
                paid_at TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS report_receipt_items (
                receipt_id INTEGER NOT NULL REFERENCES report_receipts(receipt_id) ON DELETE CASCADE,
                item_index INTEGER NOT NULL,
                fee_head_id TEXT NOT NULL DEFAULT '',
                fee_title_norm TEXT NOT NULL DEFAULT '',
                billing_entity_id TEXT NOT NULL DEFAULT '',
                amount DOUBLE PRECISION NOT NULL DEFAULT 0,
                PRIMARY KEY (receipt_id, item_index)
            );

            CREATE TABLE IF NOT EXISTS report_vehicle_aliases (
                alias_key TEXT PRIMARY KEY,
                alias_kind TEXT NOT NULL DEFAULT '',
                alias_vehicle_id TEXT NOT NULL DEFAULT '',
                alias_vehicle_number_norm TEXT NOT NULL DEFAULT '',
                current_vehicle_id TEXT NOT NULL DEFAULT '',
                current_vehicle_number TEXT NOT NULL DEFAULT '',
                previous_vehicle_number TEXT NOT NULL DEFAULT ''
            );

            CREATE INDEX IF NOT EXISTS idx_rr_fy_branch_status_pay
                ON report_receipts (fiscal_year_canonical, branch_name_lower, status, payment_date DESC);
            CREATE INDEX IF NOT EXISTS idx_rr_fy_branch_status_bill
                ON report_receipts (fiscal_year_canonical, branch_name_lower, status, billing_date DESC);
            CREATE INDEX IF NOT EXISTS idx_rr_vehicle_id_type_pay
                ON report_receipts (vehicle_id, billing_type, payment_date DESC);
            CREATE INDEX IF NOT EXISTS idx_rr_vehicle_num_type
                ON report_receipts (vehicle_number_norm, billing_type);
            CREATE INDEX IF NOT EXISTS idx_rr_validity
                ON report_receipts (period_start, period_end);
            CREATE INDEX IF NOT EXISTS idx_rri_fee_head
                ON report_receipt_items (fee_head_id, receipt_id);
            CREATE INDEX IF NOT EXISTS idx_rri_receipt
                ON report_receipt_items (receipt_id);
            CREATE INDEX IF NOT EXISTS idx_rva_curr_vid
                ON report_vehicle_aliases (current_vehicle_id);
            ALTER TABLE report_receipts ADD COLUMN IF NOT EXISTS sangh_branch TEXT NOT NULL DEFAULT '';
            CREATE INDEX IF NOT EXISTS idx_rr_sangh_branch
                ON report_receipts (lower(btrim(sangh_branch)));
        "#;
        let conn = self.acquire_raw().await?;
        conn.client().batch_execute(ddl).await?;
        Ok(())
    }

    pub async fn upsert_report_receipt(
        &self,
        proj: &crate::report_index::ProjectedReceipt,
    ) -> Result<(), DbError> {
        let pdate_iso = proj
            .payment_date
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        let bdate_iso = proj
            .billing_date
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        let pstart_iso = proj
            .period_start
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        let pend_iso = proj
            .period_end
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_default();

        let stmt = r#"
            INSERT INTO report_receipts (
                receipt_id, receipt_number, billing_type, status,
                branch_id, branch_name_lower, sangh_branch, fiscal_year_id, fiscal_year_canonical,
                created_by_id, created_by_name, created_by_username,
                vehicle_id, vehicle_number_norm, vehicle_type_norm,
                customer_name, customer_phone,
                payment_date, billing_date, period_start, period_end,
                billing_months, subtotal, discount, vat_amount, total_amount,
                payment_method, paid_at, created_at
            ) VALUES (
                $1, $2, $3, $4,
                $5, $6, $7, $8, $9,
                $10, $11, $12,
                $13, $14, $15,
                $16, $17,
                NULLIF($18, '')::date, NULLIF($19, '')::date, NULLIF($20, '')::date, NULLIF($21, '')::date,
                $22, $23, $24, $25, $26,
                $27, $28, $29
            )
            ON CONFLICT (receipt_id) DO UPDATE SET
                receipt_number = EXCLUDED.receipt_number,
                billing_type = EXCLUDED.billing_type,
                status = EXCLUDED.status,
                branch_id = EXCLUDED.branch_id,
                branch_name_lower = EXCLUDED.branch_name_lower,
                sangh_branch = EXCLUDED.sangh_branch,
                fiscal_year_id = EXCLUDED.fiscal_year_id,
                fiscal_year_canonical = EXCLUDED.fiscal_year_canonical,
                created_by_id = EXCLUDED.created_by_id,
                created_by_name = EXCLUDED.created_by_name,
                created_by_username = EXCLUDED.created_by_username,
                vehicle_id = EXCLUDED.vehicle_id,
                vehicle_number_norm = EXCLUDED.vehicle_number_norm,
                vehicle_type_norm = EXCLUDED.vehicle_type_norm,
                customer_name = EXCLUDED.customer_name,
                customer_phone = EXCLUDED.customer_phone,
                payment_date = EXCLUDED.payment_date,
                billing_date = EXCLUDED.billing_date,
                period_start = EXCLUDED.period_start,
                period_end = EXCLUDED.period_end,
                billing_months = EXCLUDED.billing_months,
                subtotal = EXCLUDED.subtotal,
                discount = EXCLUDED.discount,
                vat_amount = EXCLUDED.vat_amount,
                total_amount = EXCLUDED.total_amount,
                payment_method = EXCLUDED.payment_method,
                paid_at = EXCLUDED.paid_at,
                created_at = EXCLUDED.created_at;
        "#;

        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let upsert_res: Result<(), tokio_postgres::Error> = async {
            conn.client()
                .execute(
                    stmt,
                    &[
                        &proj.receipt_id,
                        &proj.receipt_number,
                        &proj.billing_type,
                        &proj.status,
                        &proj.branch_id,
                        &proj.branch_name_lower,
                        &proj.sangh_branch,
                        &proj.fiscal_year_id,
                        &proj.fiscal_year_canonical,
                        &proj.created_by_id,
                        &proj.created_by_name,
                        &proj.created_by_username,
                        &proj.vehicle_id,
                        &proj.vehicle_number_norm,
                        &proj.vehicle_type_norm,
                        &proj.customer_name,
                        &proj.customer_phone,
                        &pdate_iso,
                        &bdate_iso,
                        &pstart_iso,
                        &pend_iso,
                        &proj.billing_months,
                        &proj.subtotal,
                        &proj.discount,
                        &proj.vat_amount,
                        &proj.total_amount,
                        &proj.payment_method,
                        &proj.paid_at,
                        &proj.created_at,
                    ],
                )
                .await?;

            conn.client()
                .execute(
                    "DELETE FROM report_receipt_items WHERE receipt_id = $1;",
                    &[&proj.receipt_id],
                )
                .await?;

            let item_stmt = r#"
                INSERT INTO report_receipt_items (
                    receipt_id, item_index, fee_head_id, fee_title_norm, billing_entity_id, amount
                ) VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (receipt_id, item_index) DO UPDATE SET
                    fee_head_id = EXCLUDED.fee_head_id,
                    fee_title_norm = EXCLUDED.fee_title_norm,
                    billing_entity_id = EXCLUDED.billing_entity_id,
                    amount = EXCLUDED.amount;
            "#;

            for item in &proj.items {
                let idx_i32 = item.item_index as i32;
                conn.client()
                    .execute(
                        item_stmt,
                        &[
                            &proj.receipt_id,
                            &idx_i32,
                            &item.fee_head_id,
                            &item.fee_title_norm,
                            &item.billing_entity_id,
                            &item.amount,
                        ],
                    )
                    .await?;
            }
            Ok(())
        }
        .await;
        conn.finish(upsert_res).await?;
        Ok(())
    }

    pub async fn delete_report_receipt(&self, bill_id: i32) -> Result<(), DbError> {
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let exec_res = conn
            .client()
            .execute(
                "DELETE FROM report_receipts WHERE receipt_id = $1;",
                &[&bill_id],
            )
            .await;
        conn.finish(exec_res).await?;
        Ok(())
    }

    pub async fn delete_report_vehicle_alias(
        &self,
        current_vehicle_id: &str,
        alias_norm_keys: &[String],
    ) -> Result<(), DbError> {
        let vid = current_vehicle_id.trim();
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res: Result<(), tokio_postgres::Error> = async {
            if !vid.is_empty() {
                conn.client()
                    .execute(
                        "DELETE FROM report_vehicle_aliases WHERE current_vehicle_id = $1 OR alias_vehicle_id = $1;",
                        &[&vid],
                    )
                    .await?;
            }
            for k in alias_norm_keys {
                let norm = k.trim();
                if !norm.is_empty() {
                    conn.client()
                        .execute(
                            "DELETE FROM report_vehicle_aliases WHERE alias_vehicle_number_norm = $1;",
                            &[&norm],
                        )
                        .await?;
                }
            }
            Ok(())
        }
        .await;
        conn.finish(res).await
    }

    pub async fn upsert_report_vehicle_alias(
        &self,
        target: &narayani_vehicle_history::VehicleAliasTarget,
    ) -> Result<(), DbError> {
        let stmt = r#"
            INSERT INTO report_vehicle_aliases (
                alias_key, alias_kind, alias_vehicle_id, alias_vehicle_number_norm,
                current_vehicle_id, current_vehicle_number, previous_vehicle_number
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (alias_key) DO UPDATE SET
                alias_kind = EXCLUDED.alias_kind,
                current_vehicle_id = EXCLUDED.current_vehicle_id,
                current_vehicle_number = EXCLUDED.current_vehicle_number,
                previous_vehicle_number = EXCLUDED.previous_vehicle_number;
        "#;
        let last_prev = target
            .previous_vehicle_numbers
            .last()
            .map(String::as_str)
            .unwrap_or("");
        let conn = self.acquire_raw().await?;
        for pid in &target.previous_vehicle_ids {
            let key = format!("prev_id:{}", pid.trim().to_ascii_lowercase());
            conn.client()
                .execute(
                    stmt,
                    &[
                        &key,
                        &"prev_id",
                        &pid.as_str(),
                        &"",
                        &target.vehicle_id,
                        &target.vehicle_number,
                        &last_prev,
                    ],
                )
                .await?;
        }
        for pnum in &target.previous_vehicle_numbers {
            if let Some(norm) = narayani_core::normalize_vehicle_number(pnum) {
                let key = format!("prev_num:{norm}");
                conn.client()
                    .execute(
                        stmt,
                        &[
                            &key,
                            &"prev_num",
                            &"",
                            &norm,
                            &target.vehicle_id,
                            &target.vehicle_number,
                            &pnum.as_str(),
                        ],
                    )
                    .await?;
            }
        }
        Ok(())
    }

    /// Non-destructive startup backfill: populates report_receipts & report_receipt_items
    /// ONLY when `report_receipts` is empty and the in-memory `ReportIndex` has projected receipts.
    pub async fn backfill_report_tables_if_empty(
        &self,
        index: &crate::report_index::ReportIndex,
    ) -> Result<usize, DbError> {
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let count_res = conn
            .client()
            .query_one("SELECT COUNT(*) FROM report_receipts;", &[])
            .await;
        let count_row = conn.finish(count_res).await?;
        let existing: i64 = count_row.get(0);
        if existing > 0 || index.receipts.is_empty() {
            return Ok(0);
        }
        let mut inserted = 0usize;
        for proj in index.receipts.values() {
            self.upsert_report_receipt(proj).await?;
            inserted += 1;
        }
        Ok(inserted)
    }

    pub async fn load_all_member_number_assignments(
        &self,
    ) -> Result<Vec<(String, String, String, String, i32, String)>, DbError> {
        const SQL: &str = "SELECT tenant_slug, vehicle_key, sangh_code, branch_code, seq, member_number \
                           FROM member_number_assignments ORDER BY sangh_code, branch_code, seq;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        if self.query_stream_enabled {
            let stream_res = conn
                .client()
                .query_raw(SQL, std::iter::empty::<&(dyn tokio_postgres::types::ToSql + Sync)>())
                .await;
            let mut out = Vec::new();
            let map_res: Result<(), tokio_postgres::Error> = match stream_res {
                Ok(stream) => {
                    futures_util::pin_mut!(stream);
                    use futures_util::StreamExt;
                    while let Some(row_res) = stream.next().await {
                        let r = row_res?;
                        out.push((r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)));
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            };
            conn.finish(map_res).await?;
            return Ok(out);
        }
        let rows_res = conn.client().query(SQL, &[]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)))
            .collect())
    }

    pub async fn register_existing_member_number(
        &self,
        tenant_slug: &str,
        vehicle_key: &str,
        sangh_code: &str,
        branch_code: &str,
        seq: i32,
        member_number: &str,
    ) -> Result<(), DbError> {
        let sangh_key = sangh_code.trim().to_ascii_uppercase();
        let branch_key = branch_code.trim().to_ascii_uppercase();
        let t_slug = tenant_slug.trim().to_ascii_lowercase();
        let v_key = vehicle_key.trim().to_string();
        let m_num = member_number.trim().to_string();
        if t_slug.is_empty() || v_key.is_empty() || sangh_key.is_empty() || branch_key.is_empty() || m_num.is_empty() || seq <= 0 {
            return Ok(());
        }
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res: Result<(), tokio_postgres::Error> = async {
            conn.client()
                .query(
                    "INSERT INTO member_number_sequences (sangh_code, branch_code, last_seq) \
                     VALUES ($1, $2, $3) \
                     ON CONFLICT (sangh_code, branch_code) \
                     DO UPDATE SET last_seq = GREATEST(member_number_sequences.last_seq, EXCLUDED.last_seq) \
                     RETURNING last_seq;",
                    &[&sangh_key, &branch_key, &seq],
                )
                .await?;
            conn.client()
                .execute(
                    "INSERT INTO member_number_assignments \
                     (tenant_slug, vehicle_key, sangh_code, branch_code, seq, member_number) \
                     VALUES ($1, $2, $3, $4, $5, $6) \
                     ON CONFLICT (tenant_slug, vehicle_key) DO NOTHING;",
                    &[&t_slug, &v_key, &sangh_key, &branch_key, &seq, &m_num],
                )
                .await?;
            Ok(())
        }
        .await;
        conn.finish(res).await
    }

    pub async fn get_or_assign_member_number(
        &self,
        tenant_slug: &str,
        vehicle_key: &str,
        sangh_code: &str,
        branch_code: &str,
    ) -> Result<String, DbError> {
        let keys = [vehicle_key.to_string()];
        self.get_or_assign_member_number_for_candidates(
            tenant_slug,
            &keys,
            vehicle_key,
            sangh_code,
            branch_code,
        )
        .await
    }

    pub async fn get_or_assign_member_number_for_candidates(
        &self,
        tenant_slug: &str,
        candidate_keys: &[String],
        primary_key: &str,
        sangh_code: &str,
        branch_code: &str,
    ) -> Result<String, DbError> {
        let t_slug = tenant_slug.trim().to_ascii_lowercase();
        let p_key = primary_key.trim().to_string();
        let mut keys: Vec<String> = Vec::with_capacity(candidate_keys.len() + 1);
        if !p_key.is_empty() {
            keys.push(p_key.clone());
        }
        for raw in candidate_keys {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && !keys.iter().any(|k| k == trimmed) {
                keys.push(trimmed.to_string());
            }
        }
        let v_key = if !p_key.is_empty() {
            p_key
        } else {
            keys.first().cloned().unwrap_or_default()
        };
        let sangh_display = sangh_code.trim().to_string();
        let branch_display = branch_code.trim().to_string();
        let sangh_key = sangh_display.to_ascii_uppercase();
        let branch_key = branch_display.to_ascii_uppercase();

        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let out_res: Result<String, tokio_postgres::Error> = async {
            if !keys.is_empty() {
                let existing = conn
                    .client()
                    .query(
                        "SELECT vehicle_key, member_number FROM member_number_assignments \
                         WHERE tenant_slug = $1 AND vehicle_key = ANY($2::text[]) \
                         LIMIT 1;",
                        &[&t_slug, &keys],
                    )
                    .await?;
                if let Some(row) = existing.first() {
                    let found_key: String = row.get(0);
                    let member_number: String = row.get(1);
                    if v_key.starts_with("vhist:") && found_key != v_key {
                        let _ = conn
                            .client()
                            .execute(
                                "UPDATE member_number_assignments SET vehicle_key = $1 \
                                 WHERE tenant_slug = $2 AND vehicle_key = $3 \
                                   AND NOT EXISTS (SELECT 1 FROM member_number_assignments WHERE tenant_slug = $2 AND vehicle_key = $1);",
                                &[&v_key, &t_slug, &found_key],
                            )
                            .await?;
                    }
                    return Ok(member_number);
                }
            }

            let seq_row = conn
                .client()
                .query_one(
                    "INSERT INTO member_number_sequences (sangh_code, branch_code, last_seq) \
                     VALUES ($1, $2, 1) \
                     ON CONFLICT (sangh_code, branch_code) \
                     DO UPDATE SET last_seq = member_number_sequences.last_seq + 1 \
                     RETURNING last_seq;",
                    &[&sangh_key, &branch_key],
                )
                .await?;
            let next_seq: i32 = seq_row.get(0);
            let candidate_number = format!("{sangh_display}-{branch_display}-{next_seq}");

            conn.client()
                .execute(
                    "INSERT INTO member_number_assignments \
                     (tenant_slug, vehicle_key, sangh_code, branch_code, seq, member_number) \
                     VALUES ($1, $2, $3, $4, $5, $6) \
                     ON CONFLICT (tenant_slug, vehicle_key) DO NOTHING;",
                    &[&t_slug, &v_key, &sangh_key, &branch_key, &next_seq, &candidate_number],
                )
                .await?;

            let final_rows = conn
                .client()
                .query(
                    "SELECT vehicle_key, member_number FROM member_number_assignments \
                     WHERE tenant_slug = $1 AND vehicle_key = ANY($2::text[]) \
                     LIMIT 1;",
                    &[&t_slug, &keys],
                )
                .await?;
            Ok(final_rows
                .first()
                .map(|r| r.get(1))
                .unwrap_or(candidate_number))
        }
        .await;
        conn.finish(out_res).await
    }

    pub async fn load_all_member_number_sequences(
        &self,
    ) -> Result<Vec<(String, String, i32)>, DbError> {
        const SQL: &str = "SELECT sangh_code, branch_code, last_seq \
                           FROM member_number_sequences ORDER BY sangh_code, branch_code;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        if self.query_stream_enabled {
            let stream_res = conn
                .client()
                .query_raw(SQL, std::iter::empty::<&(dyn tokio_postgres::types::ToSql + Sync)>())
                .await;
            let mut out = Vec::new();
            let map_res: Result<(), tokio_postgres::Error> = match stream_res {
                Ok(stream) => {
                    futures_util::pin_mut!(stream);
                    use futures_util::StreamExt;
                    while let Some(row_res) = stream.next().await {
                        let r = row_res?;
                        out.push((r.get(0), r.get(1), r.get(2)));
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            };
            conn.finish(map_res).await?;
            return Ok(out);
        }
        let rows_res = conn.client().query(SQL, &[]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect())
    }

    pub async fn upsert_member_number_sequence(
        &self,
        sangh_code: &str,
        branch_code: &str,
        last_seq: i32,
    ) -> Result<i32, DbError> {
        let sangh_key = sangh_code.trim().to_ascii_uppercase();
        let branch_key = branch_code.trim().to_ascii_uppercase();
        let seq = last_seq.max(0);
        if sangh_key.is_empty() || branch_key.is_empty() {
            return Ok(0);
        }
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res: Result<i32, tokio_postgres::Error> = async {
            let row = conn
                .client()
                .query_one(
                    "INSERT INTO member_number_sequences (sangh_code, branch_code, last_seq) \
                     VALUES ($1, $2, $3) \
                     ON CONFLICT (sangh_code, branch_code) \
                     DO UPDATE SET last_seq = GREATEST(member_number_sequences.last_seq, EXCLUDED.last_seq) \
                     RETURNING last_seq;",
                    &[&sangh_key, &branch_key, &seq],
                )
                .await?;
            Ok(row.get(0))
        }
        .await;
        conn.finish(res).await
    }

    pub async fn load_all_bill_receipt_sequences(
        &self,
    ) -> Result<Vec<(String, String, String, String, i32)>, DbError> {
        const SQL: &str = "SELECT tenant_slug, branch_code, billing_entity_id, fiscal_year, last_seq \
                           FROM bill_receipt_sequences \
                           ORDER BY tenant_slug, branch_code, billing_entity_id, fiscal_year;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        if self.query_stream_enabled {
            let stream_res = conn
                .client()
                .query_raw(SQL, std::iter::empty::<&(dyn tokio_postgres::types::ToSql + Sync)>())
                .await;
            let mut out = Vec::new();
            let map_res: Result<(), tokio_postgres::Error> = match stream_res {
                Ok(stream) => {
                    futures_util::pin_mut!(stream);
                    use futures_util::StreamExt;
                    while let Some(row_res) = stream.next().await {
                        let r = row_res?;
                        out.push((r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)));
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            };
            conn.finish(map_res).await?;
            return Ok(out);
        }
        let rows_res = conn.client().query(SQL, &[]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
            .collect())
    }

    pub async fn upsert_bill_receipt_sequence(
        &self,
        tenant_slug: &str,
        branch_code: &str,
        billing_entity_id: &str,
        fiscal_year: &str,
        last_seq: i32,
    ) -> Result<i32, DbError> {
        let t_slug = tenant_slug.trim().to_ascii_lowercase();
        let b_key = branch_code.trim().to_ascii_uppercase();
        let e_raw = billing_entity_id.trim();
        let e_key = if e_raw.is_empty() {
            "DEFAULT".to_string()
        } else {
            e_raw.to_ascii_uppercase()
        };
        let fy_key = narayani_date::canonical_fiscal_year_short(fiscal_year.trim());
        let seq = last_seq.max(0);
        if t_slug.is_empty() || b_key.is_empty() || fy_key.is_empty() {
            return Ok(0);
        }
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res: Result<i32, tokio_postgres::Error> = async {
            let row = conn
                .client()
                .query_one(
                    "INSERT INTO bill_receipt_sequences (tenant_slug, branch_code, billing_entity_id, fiscal_year, last_seq) \
                     VALUES ($1, $2, $3, $4, $5) \
                     ON CONFLICT (tenant_slug, branch_code, billing_entity_id, fiscal_year) \
                     DO UPDATE SET last_seq = GREATEST(bill_receipt_sequences.last_seq, EXCLUDED.last_seq) \
                     RETURNING last_seq;",
                    &[&t_slug, &b_key, &e_key, &fy_key, &seq],
                )
                .await?;
            Ok(row.get(0))
        }
        .await;
        conn.finish(res).await
    }

    pub async fn next_bill_receipt_sequence(
        &self,
        tenant_slug: &str,
        branch_code: &str,
        billing_entity_id: &str,
        fiscal_year: &str,
        floor_seq: i32,
    ) -> Result<i32, DbError> {
        let t_slug = tenant_slug.trim().to_ascii_lowercase();
        let b_key = branch_code.trim().to_ascii_uppercase();
        let e_raw = billing_entity_id.trim();
        let e_key = if e_raw.is_empty() {
            "DEFAULT".to_string()
        } else {
            e_raw.to_ascii_uppercase()
        };
        let fy_key = narayani_date::canonical_fiscal_year_short(fiscal_year.trim());
        let floor = floor_seq.max(0);

        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res: Result<i32, tokio_postgres::Error> = async {
            let row = conn
                .client()
                .query_one(
                    "INSERT INTO bill_receipt_sequences (tenant_slug, branch_code, billing_entity_id, fiscal_year, last_seq) \
                     VALUES ($1, $2, $3, $4, $5::int4 + 1) \
                     ON CONFLICT (tenant_slug, branch_code, billing_entity_id, fiscal_year) \
                     DO UPDATE SET last_seq = GREATEST(bill_receipt_sequences.last_seq, $5::int4) + 1 \
                     RETURNING last_seq;",
                    &[&t_slug, &b_key, &e_key, &fy_key, &floor],
                )
                .await?;
            Ok(row.get(0))
        }
        .await;
        conn.finish(res).await
    }

    pub async fn rekey_member_number_assignment(
        &self,
        tenant_slug: &str,
        candidate_keys: &[String],
        new_key: &str,
    ) -> Result<Option<(String, String)>, DbError> {
        let t_slug = tenant_slug.trim().to_ascii_lowercase();
        let target_key = new_key.trim().to_string();
        if t_slug.is_empty() || target_key.is_empty() {
            return Ok(None);
        }
        let mut keys: Vec<String> = Vec::with_capacity(candidate_keys.len() + 1);
        keys.push(target_key.clone());
        for raw in candidate_keys {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && !keys.iter().any(|k| k == trimmed) {
                keys.push(trimmed.to_string());
            }
        }
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let out_res: Result<Option<(String, String)>, tokio_postgres::Error> = async {
            let existing = conn
                .client()
                .query(
                    "SELECT vehicle_key, member_number FROM member_number_assignments \
                     WHERE tenant_slug = $1 AND vehicle_key = ANY($2::text[]) \
                     LIMIT 1;",
                    &[&t_slug, &keys],
                )
                .await?;
            let Some(row) = existing.first() else {
                return Ok(None);
            };
            let found_key: String = row.get(0);
            let member_number: String = row.get(1);
            if found_key != target_key {
                let _ = conn
                    .client()
                    .execute(
                        "UPDATE member_number_assignments SET vehicle_key = $1 \
                         WHERE tenant_slug = $2 AND vehicle_key = $3 \
                           AND NOT EXISTS (SELECT 1 FROM member_number_assignments WHERE tenant_slug = $2 AND vehicle_key = $1);",
                        &[&target_key, &t_slug, &found_key],
                    )
                    .await?;
            }
            Ok(Some((found_key, member_number)))
        }
        .await;
        conn.finish(out_res).await
    }

    pub async fn load_all_vehicle_distinct_links(
        &self,
    ) -> Result<Vec<VehicleDistinctLinkRow>, DbError> {
        const SQL: &str = "SELECT tenant_slug, pair_hash, source_vehicle_uid, target_tqms_vehicle_id, \
                           target_canonical_plate, marked_by, reason \
                           FROM vehicle_distinct_links;";
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        if self.query_stream_enabled {
            let stream_res = conn
                .client()
                .query_raw(SQL, std::iter::empty::<&(dyn tokio_postgres::types::ToSql + Sync)>())
                .await;
            let mut out = Vec::new();
            let map_res: Result<(), tokio_postgres::Error> = match stream_res {
                Ok(stream) => {
                    futures_util::pin_mut!(stream);
                    use futures_util::StreamExt;
                    while let Some(row_res) = stream.next().await {
                        let r = row_res?;
                        out.push(VehicleDistinctLinkRow {
                            tenant_slug: r.get(0),
                            pair_hash: r.get(1),
                            source_vehicle_uid: r.get(2),
                            target_tqms_vehicle_id: r.get(3),
                            target_canonical_plate: r.get(4),
                            marked_by: r.get(5),
                            reason: r.get(6),
                        });
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            };
            conn.finish(map_res).await?;
            return Ok(out);
        }
        let rows_res = conn.client().query(SQL, &[]).await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows
            .into_iter()
            .map(|r| VehicleDistinctLinkRow {
                tenant_slug: r.get(0),
                pair_hash: r.get(1),
                source_vehicle_uid: r.get(2),
                target_tqms_vehicle_id: r.get(3),
                target_canonical_plate: r.get(4),
                marked_by: r.get(5),
                reason: r.get(6),
            })
            .collect())
    }

    pub async fn upsert_vehicle_distinct_link(
        &self,
        row: &VehicleDistinctLinkRow,
    ) -> Result<(), DbError> {
        let t_slug = row.tenant_slug.trim().to_ascii_lowercase();
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res = conn
            .client()
            .execute(
                "INSERT INTO vehicle_distinct_links \
                 (tenant_slug, pair_hash, source_vehicle_uid, target_tqms_vehicle_id, target_canonical_plate, marked_by, reason) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7) \
                 ON CONFLICT (tenant_slug, pair_hash) DO UPDATE SET \
                 source_vehicle_uid = EXCLUDED.source_vehicle_uid, \
                 target_tqms_vehicle_id = COALESCE(EXCLUDED.target_tqms_vehicle_id, vehicle_distinct_links.target_tqms_vehicle_id), \
                 target_canonical_plate = COALESCE(EXCLUDED.target_canonical_plate, vehicle_distinct_links.target_canonical_plate), \
                 marked_by = COALESCE(EXCLUDED.marked_by, vehicle_distinct_links.marked_by), \
                 reason = COALESCE(EXCLUDED.reason, vehicle_distinct_links.reason);",
                &[
                    &t_slug,
                    &row.pair_hash,
                    &row.source_vehicle_uid,
                    &row.target_tqms_vehicle_id,
                    &row.target_canonical_plate,
                    &row.marked_by,
                    &row.reason,
                ],
            )
            .await
            .map(|_| ());
        conn.finish(res).await
    }

    pub async fn get_idempotency_key(
        &self,
        tenant_slug: &str,
        endpoint: &str,
        key: &str,
    ) -> Result<Option<IdempotencyKeyRecord>, DbError> {
        let t_slug = tenant_slug.trim().to_ascii_lowercase();
        let ep = endpoint.trim();
        let k = key.trim();
        if t_slug.is_empty() || ep.is_empty() || k.is_empty() {
            return Ok(None);
        }
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let rows_res = conn
            .client()
            .query(
                "SELECT request_hash, status_code, response_json \
                 FROM idempotency_keys \
                 WHERE tenant_slug = $1 AND endpoint = $2 AND idempotency_key = $3 \
                   AND created_at >= NOW() - INTERVAL '24 hours' \
                 LIMIT 1;",
                &[&t_slug, &ep, &k],
            )
            .await;
        let rows = conn.finish(rows_res).await?;
        Ok(rows.first().map(|r| IdempotencyKeyRecord {
            tenant_slug: t_slug,
            endpoint: ep.to_string(),
            idempotency_key: k.to_string(),
            request_hash: r.get(0),
            status_code: r.get(1),
            response_json: r.get(2),
        }))
    }

    pub async fn store_idempotency_key(
        &self,
        rec: &IdempotencyKeyRecord,
    ) -> Result<(), DbError> {
        let t_slug = rec.tenant_slug.trim().to_ascii_lowercase();
        let conn = self.acquire_for_ctx(&TenantContext::SuperAdmin).await?;
        let res = conn
            .client()
            .execute(
                "INSERT INTO idempotency_keys \
                 (tenant_slug, endpoint, idempotency_key, request_hash, status_code, response_json) \
                 VALUES ($1, $2, $3, $4, $5, $6) \
                 ON CONFLICT (tenant_slug, endpoint, idempotency_key) DO NOTHING;",
                &[
                    &t_slug,
                    &rec.endpoint,
                    &rec.idempotency_key,
                    &rec.request_hash,
                    &rec.status_code,
                    &rec.response_json,
                ],
            )
            .await
            .map(|_| ());
        conn.finish(res).await
    }

    pub async fn update_vehicle_resource_optimistic(
        &self,
        id: i32,
        expected_version: i64,
        resource: &DatabaseResource,
        ctx: &TenantContext,
    ) -> Result<bool, DbError> {
        Self::validate_write_payload(ResourceName::VehicleResource, resource)?;
        let table = ResourceName::VehicleResource.table_name();
        let slugs_expr = Self::sangh_branch_slugs_case_expr("$3");
        let query = format!(
            "UPDATE {table} SET inner_content = $1::jsonb, external_content = $2::jsonb, sangh_branch = $3::text, \
             sangh_branch_slugs = {slugs_expr} \
             WHERE id = $4::int4 AND COALESCE((inner_content->>'version')::bigint, 1) = $5::bigint;"
        );
        let sangh_branch = extract_sangh_branch_from_resource(resource);
        let conn = self.acquire_for_ctx(ctx).await?;
        let exec_res = conn
            .client()
            .execute(
                &query[..],
                &[
                    &resource.inner_content,
                    &resource.external_content,
                    &sangh_branch,
                    &id,
                    &expected_version,
                ],
            )
            .await;
        let err = match conn.finish(exec_res).await {
            Ok(affected) => return Ok(affected > 0),
            Err(err) => err,
        };
        if err.is_undefined_sangh_branch_slugs_column() {
            let legacy_q = format!(
                "UPDATE {table} SET inner_content = $1::jsonb, external_content = $2::jsonb, sangh_branch = $3::text \
                 WHERE id = $4::int4 AND COALESCE((inner_content->>'version')::bigint, 1) = $5::bigint;"
            );
            let fallback_conn = self.acquire_for_ctx(ctx).await?;
            let fallback_res = fallback_conn
                .client()
                .execute(
                    &legacy_q[..],
                    &[
                        &resource.inner_content,
                        &resource.external_content,
                        &sangh_branch,
                        &id,
                        &expected_version,
                    ],
                )
                .await;
            return fallback_conn
                .finish(fallback_res)
                .await
                .map(|affected| affected > 0);
        }
        Err(if err.is_conflict() {
            DbError::Conflict(format!("VehicleResource conflict: {err}"))
        } else {
            err
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleDistinctLinkRow {
    pub tenant_slug: String,
    pub pair_hash: String,
    pub source_vehicle_uid: String,
    pub target_tqms_vehicle_id: Option<String>,
    pub target_canonical_plate: Option<String>,
    pub marked_by: Option<String>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdempotencyKeyRecord {
    pub tenant_slug: String,
    pub endpoint: String,
    pub idempotency_key: String,
    pub request_hash: String,
    pub status_code: i32,
    pub response_json: serde_json::Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rls_policy_ddl_enforces_sangh_branch_and_super_admin_bypass() {
        let ddl = rls_policy_ddl_for_table("vehicleresource");
        assert!(ddl.contains("ADD COLUMN IF NOT EXISTS sangh_branch TEXT"));
        assert!(ddl.contains("ENABLE ROW LEVEL SECURITY"));
        assert!(ddl.contains("FORCE ROW LEVEL SECURITY"));
        assert!(ddl.contains("CREATE POLICY vehicleresource_tenant_rls_policy ON vehicleresource"));
        assert!(ddl.contains("current_setting('app.is_super_admin', true) = 'true'"));
        assert!(ddl.contains("current_setting('app.current_sangh_branch', true)"));
        assert!(ddl.contains("WITH CHECK"));
    }

    #[test]
    fn test_create_tables_ddl_includes_targeted_auth_expression_indexes() {
        let stmts = create_tables_ddl_for_resources(&[
            ResourceName::UserResource,
            ResourceName::PermissionResource,
            ResourceName::BranchResource,
        ]);
        let joined = stmts.join("\n");
        assert!(joined.contains("idx_userresource_email_lower"));
        assert!(joined.contains("idx_permissionresource_tenant_role"));
        assert!(joined.contains("idx_permissionresource_user_id"));
        assert!(joined.contains("idx_userresource_nonnull_inner"));
        assert!(joined.contains("idx_branchresource_code_unique"));
        assert!(joined.contains("idx_branchresource_name_unique"));
        assert!(joined.contains("idx_settingresource_sangh_code_unique"));
        assert!(joined.contains("member_number_sequences"));
        assert!(joined.contains("member_number_assignments"));
        assert!(joined.contains("bill_receipt_sequences"));
        assert!(joined.contains("idx_userresource_tenant_email_unique"));
    }

    #[test]
    fn test_default_pool_max_size_and_pool_construction() {
        let size = default_pool_max_size();
        assert!((4..=64).contains(&size));
        let pool = create_db_pool("postgres://postgres:postgres@127.0.0.1:5432/postgres", Some(12))
            .expect("valid postgres URI builds deadpool pool");
        let db = Database::from_pool(pool, 12);
        assert!(db.is_pooled());
        assert_eq!(db.pool_max_size(), 12);
    }

    #[test]
    fn test_single_insert_and_update_sql_cast_params_explicitly_and_avoid_untyped_is_null() {
        let ins = Database::single_insert_sql("vehicleresource");
        let upd = Database::single_update_sql("vehicleresource");
        for sql in [&ins, &upd] {
            assert!(sql.contains("$1::jsonb"));
            assert!(sql.contains("$2::jsonb"));
            assert!(sql.contains("$3::text"));
            assert!(sql.contains("COALESCE(btrim($3::text), '') = ''"));
            assert!(sql.contains("AS split_tok(tok)"));
            assert!(!sql.contains("$3 IS NULL"));
        }
        assert!(upd.contains("WHERE id = $4::int4;"));
    }

    #[test]
    fn test_create_batcher_defaults_builders_and_rls_key() {
        let pool = create_db_pool("postgres://postgres:postgres@127.0.0.1:5432/postgres", Some(4))
            .expect("valid postgres URI");
        let db = Database::from_pool(pool, 4);
        assert_eq!(
            db.create_batch_window(),
            std::time::Duration::from_millis(DEFAULT_CREATE_BATCH_WINDOW_MS)
        );
        assert_eq!(db.create_batch_window(), std::time::Duration::from_millis(25));
        assert_eq!(db.create_batch_stats(), (0, 0));

        let custom = db
            .with_create_batch_window(std::time::Duration::from_millis(40))
            .with_create_batch_max_size(128);
        assert_eq!(custom.create_batch_window(), std::time::Duration::from_millis(40));
        assert_eq!(custom.create_batcher.max_batch_size, 128);
        let clamped_zero = custom.with_create_batch_max_size(0);
        assert_eq!(clamped_zero.create_batcher.max_batch_size, 1);

        let k1 = CreateBatchKey {
            resource_name: ResourceName::VehicleResource,
            rls_ctx: Some(TenantContext::tenant("Alpha")),
        };
        let k2 = CreateBatchKey {
            resource_name: ResourceName::VehicleResource,
            rls_ctx: Some(TenantContext::tenant("Beta")),
        };
        let k1_dup = CreateBatchKey {
            resource_name: ResourceName::VehicleResource,
            rls_ctx: Some(TenantContext::tenant("Alpha")),
        };
        let k_none = CreateBatchKey {
            resource_name: ResourceName::VehicleResource,
            rls_ctx: None,
        };
        assert_eq!(k1, k1_dup);
        assert_ne!(k1, k2);
        assert_ne!(k1, k_none);
    }

    #[test]
    fn test_db_optimization_toggles_and_builders() {
        let pool = create_db_pool("postgres://postgres:postgres@127.0.0.1:5432/postgres", Some(4))
            .expect("valid postgres URI");
        let db = Database::from_pool(pool, 4);
        assert!(db.rls_pipeline_batch);
        assert!(db.query_stream_enabled);
        assert!(db.update_batching_enabled);

        let toggled = db
            .with_rls_pipeline_batch(false)
            .with_query_stream(false)
            .with_update_batching(false);
        assert!(!toggled.rls_pipeline_batch);
        assert!(!toggled.query_stream_enabled);
        assert!(!toggled.update_batching_enabled);
    }
}
