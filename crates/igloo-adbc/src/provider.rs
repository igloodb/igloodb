//! Generic ADBC-to-DataFusion adapter. Metadata and blocking C calls run off
//! the async executor; scans stream Arrow batches through a bounded channel.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Poll, Waker};
use std::time::Duration;

use adbc_core::options::{AdbcVersion, ObjectDepth, OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Connection, Database, Driver, Optionable, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedDatabase, ManagedDriver};
use arrow::array::{new_null_array, Array, ListArray, StringArray, StructArray};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::SessionContext;
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio::time::{sleep_until, timeout_at, Instant};

#[cfg(test)]
const SOURCE_WORKERS: usize = 4;
const BATCH_QUEUE: usize = 2;

#[derive(Debug, thiserror::Error)]
#[error("Connector {source_name:?} failed during {operation}: {reason}")]
pub struct ConnectorError {
    pub source_name: String,
    pub operation: &'static str,
    pub reason: String,
}

type Result<T> = std::result::Result<T, ConnectorError>;

#[derive(Clone, Copy)]
pub enum IdentifierDialect {
    Ansi,
    Mysql,
    Mssql,
}

impl IdentifierDialect {
    pub fn quote(self, name: &str) -> Option<String> {
        if name.contains('\0') {
            return None;
        }
        Some(match self {
            Self::Ansi => format!("\"{}\"", name.replace('"', "\"\"")),
            Self::Mysql => format!("`{}`", name.replace('`', "``")),
            Self::Mssql => format!("[{}]", name.replace(']', "]]")),
        })
    }
}

/// Settings for one catalog using a trusted local native driver.
/// URI and options may contain credentials.
pub struct AdbcSourceSettings {
    pub name: String,
    pub driver: String,
    pub entrypoint: Option<String>,
    pub uri: Option<String>,
    pub catalog: Option<String>,
    pub schemas: Option<Vec<String>>,
    pub tables: Option<Vec<String>>,
    pub dialect: IdentifierDialect,
    pub options: BTreeMap<String, String>,
    pub connection_options: BTreeMap<String, String>,
    pub timeout: Duration,
    pub max_pool_size: usize,
}

// FFI Arrow buffers can outlive their session. Keep each trusted driver library
// loaded for the process lifetime so its buffer-release callbacks remain valid.
type DriverKey = (String, Option<String>);
type DriverRegistry = Mutex<HashMap<DriverKey, ManagedDriver>>;
static DRIVERS: OnceLock<DriverRegistry> = OnceLock::new();
static CATALOG_REGISTRATION: Mutex<()> = Mutex::new(());

fn source_error(
    source: &str,
    operation: &'static str,
    reason: impl Into<String>,
) -> ConnectorError {
    ConnectorError {
        source_name: source.into(),
        operation,
        reason: reason.into(),
    }
}

fn driver_error(
    source: &str,
    operation: &'static str,
    status: adbc_core::error::Status,
) -> ConnectorError {
    // Driver messages may echo URIs, passwords or tokens. Expose only the
    // standardized status and operation, never vendor-provided error text.
    source_error(source, operation, format!("ADBC status {status:?}; check driver installation, metadata support, credentials and source permissions"))
}

fn timeout_error(source: &str, operation: &'static str) -> ConnectorError {
    source_error(source, operation, "source operation timed out")
}

fn deadline(source: &str, operation: &'static str, timeout: Duration) -> Result<Instant> {
    Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| source_error(source, operation, "source timeout is out of range"))
}

struct WorkBudget<'a> {
    source: &'a str,
    operation: &'static str,
    deadline: Instant,
    cancelled: &'a dyn Fn() -> bool,
}

impl WorkBudget<'_> {
    fn check(&self) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(timeout_error(self.source, self.operation));
        }
        if (self.cancelled)() {
            return Err(source_error(
                self.source,
                self.operation,
                "source operation cancelled",
            ));
        }
        Ok(())
    }
}

async fn run_worker<T: Send + 'static>(
    workers: Arc<Semaphore>,
    source: &str,
    operation: &'static str,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = workers
        .acquire_owned()
        .await
        .map_err(|_| source_error(source, operation, "driver worker unavailable"))?;
    tokio::task::spawn_blocking(move || {
        // A timed-out native call can keep running. It still occupies its
        // worker slot until it finishes and its connection is released.
        let _permit = permit;
        work()
    })
    .await
    .map_err(|_| source_error(source, operation, "driver worker failed"))?
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DriverEngine {
    PostgreSql,
    Sqlite,
    DuckDb,
    Other,
}

impl DriverEngine {
    fn detect(driver: &str) -> Self {
        let path = Path::new(driver);
        if !path.is_absolute() {
            return match driver {
                "postgresql" => Self::PostgreSql,
                "sqlite" => Self::Sqlite,
                "duckdb" => Self::DuckDb,
                _ => Self::Other,
            };
        }
        let Some(basename) = path.file_name().and_then(|name| name.to_str()) else {
            return Self::Other;
        };
        let Some((stem, extension)) = basename.split_once('.') else {
            return Self::Other;
        };
        if !matches!(extension, "so" | "dylib" | "dll")
            && !extension.strip_prefix("so.").is_some_and(|version| {
                version
                    .split('.')
                    .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
            })
        {
            return Self::Other;
        }
        match stem.strip_prefix("lib").unwrap_or(stem) {
            "adbc_driver_postgresql" => Self::PostgreSql,
            "adbc_driver_sqlite" => Self::Sqlite,
            "duckdb" | "adbc_driver_duckdb" => Self::DuckDb,
            _ => Self::Other,
        }
    }
}

struct Runtime {
    config: AdbcSourceSettings,
    engine: DriverEngine,
    database: ManagedDatabase,
    workers: Arc<Semaphore>,
    idle: Mutex<Vec<ManagedConnection>>,
    #[cfg(test)]
    connection_attempts: std::sync::atomic::AtomicUsize,
}

impl Runtime {
    fn open(
        config: AdbcSourceSettings,
        workers: Arc<Semaphore>,
        budget: &WorkBudget<'_>,
    ) -> Result<Self> {
        let read_only = adbc_core::constants::ADBC_CONNECTION_OPTION_READ_ONLY;
        if config.connection_options.contains_key(read_only)
            || config.options.contains_key(read_only)
        {
            return Err(source_error(
                &config.name,
                "read-only session configuration",
                "adbc.connection.readonly is managed by Igloo",
            ));
        }
        let absolute_path = Path::new(&config.driver).is_absolute();
        let registered_name = config
            .driver
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase)
            && config.driver.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
            });
        if (!absolute_path || config.driver.contains('\0')) && !registered_name {
            return Err(source_error(
                &config.name,
                "driver loading",
                "use a registered driver name or an absolute shared-library path",
            ));
        }
        budget.check()?;
        let mut drivers = DRIVERS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .map_err(|_| {
                source_error(
                    &config.name,
                    "driver loading",
                    "driver registry unavailable",
                )
            })?;
        let mut driver = match drivers.entry((config.driver.clone(), config.entrypoint.clone())) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                budget.check()?;
                let entrypoint = config.entrypoint.as_deref().map(str::as_bytes);
                let driver = if absolute_path {
                    ManagedDriver::load_dynamic_from_filename(
                        &config.driver,
                        entrypoint,
                        AdbcVersion::V110,
                    )
                    .map_err(|error| driver_error(&config.name, "driver loading", error.status))?
                } else {
                    ManagedDriver::load_from_name(
                        &config.driver,
                        entrypoint,
                        AdbcVersion::V110,
                        adbc_core::LOAD_FLAG_DEFAULT & !adbc_core::LOAD_FLAG_ALLOW_RELATIVE_PATHS,
                        None,
                    )
                    .map_err(|error| {
                        source_error(
                            &config.name,
                            "driver loading",
                            format!(
                                "ADBC status {:?}; install the named driver with `dbc install {}`",
                                error.status, config.driver
                            ),
                        )
                    })?
                };
                entry.insert(driver).clone()
            }
        };
        drop(drivers);
        let engine = DriverEngine::detect(&config.driver);
        let mut options: Vec<_> = config
            .options
            .iter()
            .filter(|(key, _)| {
                engine != DriverEngine::DuckDb || !key.eq_ignore_ascii_case("access_mode")
            })
            .map(|(key, value)| {
                (
                    OptionDatabase::from(key.as_str()),
                    OptionValue::from(value.as_str()),
                )
            })
            .collect();
        if let Some(uri) = &config.uri {
            options.push((OptionDatabase::Uri, OptionValue::from(uri.as_str())));
        }
        if engine == DriverEngine::DuckDb {
            options.push((OptionDatabase::from("access_mode"), "READ_ONLY".into()));
        }
        budget.check()?;
        let database = driver
            .new_database_with_opts(options)
            .map_err(|error| driver_error(&config.name, "database initialization", error.status))?;
        Ok(Self {
            config,
            engine,
            database,
            workers,
            idle: Mutex::new(Vec::new()),
            #[cfg(test)]
            connection_attempts: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn read_only_sql(
        &self,
        connection: &mut ManagedConnection,
        budget: &WorkBudget<'_>,
        sql: &str,
    ) -> Result<()> {
        let redact = |error: adbc_core::error::Error| {
            driver_error(
                &self.config.name,
                "enforcing a read-only session",
                error.status,
            )
        };
        budget.check()?;
        let mut statement = connection.new_statement().map_err(redact)?;
        budget.check()?;
        statement.set_sql_query(sql).map_err(redact)?;
        budget.check()?;
        statement.execute_update().map_err(redact)?;
        Ok(())
    }

    fn connection(&self, budget: &WorkBudget<'_>) -> Result<ManagedConnection> {
        #[cfg(test)]
        self.connection_attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let options = self.config.connection_options.iter().map(|(key, value)| {
            (
                OptionConnection::from(key.as_str()),
                OptionValue::from(value.as_str()),
            )
        });
        budget.check()?;
        let mut connection = self
            .database
            .new_connection_with_opts(options)
            .map_err(|error| {
                driver_error(&self.config.name, "connection initialization", error.status)
            })?;
        budget.check()?;
        if let Err(error) = connection.set_option(OptionConnection::ReadOnly, "true".into()) {
            match self.engine {
                DriverEngine::PostgreSql => {
                    self.read_only_sql(
                        &mut connection,
                        budget,
                        "SET default_transaction_read_only = on",
                    )?;
                    // The default applies to new transactions. Protect the open
                    // transaction too when the driver was opened in manual commit mode.
                    if self
                        .config
                        .connection_options
                        .get(OptionConnection::AutoCommit.as_ref())
                        .is_some_and(|value| value == "false")
                    {
                        self.read_only_sql(&mut connection, budget, "SET TRANSACTION READ ONLY")?;
                    }
                }
                DriverEngine::Sqlite => {
                    self.read_only_sql(&mut connection, budget, "PRAGMA query_only = ON")?;
                }
                // DuckDB's access_mode is enforced when the database opens.
                DriverEngine::DuckDb => {}
                DriverEngine::Other => {
                    return Err(driver_error(
                        &self.config.name,
                        "enforcing a read-only session",
                        error.status,
                    ));
                }
            }
        }
        Ok(connection)
    }
}

#[derive(Debug, Clone)]
struct Relation {
    catalog: Option<String>,
    schema: Option<String>,
    table: String,
}

fn typed<T: Array + 'static>(array: &dyn Array) -> Option<&T> {
    array.as_any().downcast_ref::<T>()
}

fn text(array: &StringArray, index: usize) -> Option<String> {
    (!array.is_null(index)).then(|| array.value(index).to_string())
}

fn child<'a>(array: &'a StructArray, name: &str) -> Option<&'a dyn Array> {
    array.column_by_name(name).map(AsRef::as_ref)
}

fn decode_objects(batch: &RecordBatch) -> Option<Vec<Relation>> {
    let catalogs: &StringArray = typed(batch.column_by_name("catalog_name")?.as_ref())?;
    let schemas: &ListArray = typed(batch.column_by_name("catalog_db_schemas")?.as_ref())?;
    let mut relations = Vec::new();
    for i in 0..batch.num_rows() {
        if schemas.is_null(i) {
            continue;
        }
        let schema_values = schemas.value(i);
        let schema_values: &StructArray = typed(schema_values.as_ref())?;
        let schema_names: &StringArray = typed(child(schema_values, "db_schema_name")?)?;
        let table_lists: &ListArray = typed(child(schema_values, "db_schema_tables")?)?;
        for j in 0..schema_values.len() {
            if schema_values.is_null(j) || table_lists.is_null(j) {
                continue;
            }
            let tables = table_lists.value(j);
            let tables: &StructArray = typed(tables.as_ref())?;
            let names: &StringArray = typed(child(tables, "table_name")?)?;
            let types: &StringArray = typed(child(tables, "table_type")?)?;
            for k in 0..tables.len() {
                if tables.is_null(k) || names.is_null(k) || types.is_null(k) {
                    continue;
                }
                if !["table", "base table"]
                    .iter()
                    .any(|kind| types.value(k).eq_ignore_ascii_case(kind))
                {
                    continue;
                }
                relations.push(Relation {
                    catalog: text(catalogs, i),
                    schema: text(schema_names, j),
                    table: names.value(k).into(),
                });
            }
        }
    }
    Some(relations)
}

type DiscoveredTable = (String, String, Arc<AdbcTableProvider>);

fn discover(
    config: AdbcSourceSettings,
    workers: Arc<Semaphore>,
    budget: &WorkBudget<'_>,
) -> Result<Vec<DiscoveredTable>> {
    let runtime = Arc::new(Runtime::open(config, workers, budget)?);
    let connection = runtime.connection(budget)?;
    let config = &runtime.config;
    let single_schema = config
        .schemas
        .as_ref()
        .filter(|schemas| schemas.len() == 1)
        .map(|schemas| schemas[0].as_str());
    let single_table = config
        .tables
        .as_ref()
        .filter(|tables| tables.len() == 1)
        .map(|tables| tables[0].as_str());
    budget.check()?;
    let mut reader = connection
        .get_objects(
            ObjectDepth::Tables,
            config.catalog.as_deref(),
            single_schema,
            single_table,
            None,
            None,
        )
        .map_err(|error| driver_error(&config.name, "table discovery", error.status))?;
    let mut relations = Vec::new();
    loop {
        budget.check()?;
        let Some(batch) = reader.next() else {
            break;
        };
        let batch = batch.map_err(|_| {
            source_error(
                &config.name,
                "table discovery",
                "could not read metadata batches",
            )
        })?;
        let decoded = decode_objects(&batch).ok_or_else(|| {
            source_error(
                &config.name,
                "metadata decoding",
                "driver returned a non-standard GetObjects schema",
            )
        })?;
        for relation in decoded {
            // Metadata filters can be SQL LIKE patterns. Recheck exact names
            // locally so wildcards never widen configured access allowlists.
            if config
                .catalog
                .as_ref()
                .is_some_and(|catalog| relation.catalog.as_deref().unwrap_or("") != catalog)
            {
                continue;
            }
            if config.schemas.as_ref().is_some_and(|schemas| {
                !schemas
                    .iter()
                    .any(|name| Some(name) == relation.schema.as_ref())
            }) {
                continue;
            }
            if config
                .tables
                .as_ref()
                .is_some_and(|tables| !tables.contains(&relation.table))
            {
                continue;
            }
            relations.push(relation);
            if relations.len() > 10_000 {
                return Err(source_error(
                    &config.name,
                    "table discovery",
                    "more than 10000 tables; narrow catalog/schema/table filters",
                ));
            }
        }
    }
    let catalogs: HashSet<_> = relations.iter().map(|table| &table.catalog).collect();
    if catalogs.len() > 1 {
        return Err(source_error(&config.name, "table discovery", "multiple remote catalogs found; set catalog explicitly and configure one source per remote database"));
    }
    if config.tables.as_ref().is_some_and(|tables| {
        tables
            .iter()
            .any(|name| !relations.iter().any(|relation| &relation.table == name))
    }) {
        return Err(source_error(
            &config.name,
            "table discovery",
            "a configured table was not found; check catalog, schemas and exact table names",
        ));
    }
    let mut tables = Vec::new();
    let mut names = HashSet::new();
    for relation in relations {
        budget.check()?;
        let schema = connection
            .get_table_schema(
                relation.catalog.as_deref(),
                relation.schema.as_deref(),
                &relation.table,
            )
            .map_err(|error| driver_error(&config.name, "table schema discovery", error.status))?;
        let local_schema = relation
            .schema
            .as_ref()
            .filter(|name| !name.is_empty())
            .cloned()
            .unwrap_or_else(|| "public".into());
        if !names.insert((local_schema.clone(), relation.table.clone())) {
            return Err(source_error(
                &config.name,
                "table discovery",
                "duplicate local table identity; narrow the remote catalog/schema filters",
            ));
        }
        tables.push((
            local_schema,
            relation.table.clone(),
            Arc::new(AdbcTableProvider {
                runtime: runtime.clone(),
                relation,
                schema: Arc::new(schema),
            }),
        ));
    }
    Ok(tables)
}

pub async fn register_source(ctx: &SessionContext, source: AdbcSourceSettings) -> Result<()> {
    let name = source.name.clone();
    let duplicate = || source_error(&name, "catalog registration", "catalog name already exists");
    if ctx.catalog(&name).is_some() {
        return Err(duplicate());
    }
    let deadline = deadline(&name, "table discovery", source.timeout)?;
    if source.max_pool_size == 0 {
        return Err(source_error(
            &name,
            "configuration",
            "max_pool_size must be positive",
        ));
    }
    let workers = Arc::new(Semaphore::new(source.max_pool_size));
    let worker_slots = workers.clone();
    let (cancellation, cancel_on_drop) = oneshot::channel::<()>();
    let worker_name = name.clone();
    let tables = timeout_at(
        deadline,
        run_worker(workers, &name, "table discovery", move || {
            let budget = WorkBudget {
                source: &worker_name,
                operation: "table discovery",
                deadline,
                cancelled: &|| cancellation.is_closed(),
            };
            discover(source, worker_slots, &budget)
        }),
    )
    .await
    .map_err(|_| timeout_error(&name, "table discovery"))??;
    drop(cancel_on_drop);

    let redact = |_| {
        source_error(
            &name,
            "catalog registration",
            "could not register discovered source tables",
        )
    };
    let mut schemas = HashMap::new();
    for (schema_name, table_name, table) in tables {
        schemas
            .entry(schema_name)
            .or_insert_with(|| Arc::new(MemorySchemaProvider::new()))
            .register_table(table_name, table)
            .map_err(redact)?;
    }
    let catalog = Arc::new(MemoryCatalogProvider::new());
    for (schema_name, schema) in schemas {
        catalog
            .register_schema(&schema_name, schema)
            .map_err(redact)?;
    }
    let _catalog_registration = CATALOG_REGISTRATION.lock().map_err(|_| {
        source_error(
            &name,
            "catalog registration",
            "catalog registration unavailable",
        )
    })?;
    if Instant::now() >= deadline {
        return Err(timeout_error(&name, "catalog registration"));
    }
    // Discovery yields to the executor. Recheck before installing the catalog.
    if ctx.catalog(&name).is_some() {
        return Err(duplicate());
    }
    ctx.register_catalog(name, catalog);
    Ok(())
}

pub struct AdbcTableProvider {
    runtime: Arc<Runtime>,
    relation: Relation,
    schema: SchemaRef,
}

impl std::fmt::Debug for AdbcTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdbcTableProvider")
            .field("source", &self.runtime.config.name)
            .field("table", &self.relation.table)
            .finish_non_exhaustive()
    }
}

// Inexact rechecks cannot recover rows excluded by source semantics.  Only
// PostgreSQL signed integer comparisons have a verified matching ordering here;
// all other comparison types and drivers retain local evaluation.
fn safe_postgres_integer_filter(schema: &SchemaRef, expr: &Expr) -> bool {
    fn column(schema: &SchemaRef, expr: &Expr) -> bool {
        match expr {
            Expr::Column(c) => schema.field_with_name(&c.name).is_ok_and(|field| {
                matches!(
                    field.data_type(),
                    DataType::Int16 | DataType::Int32 | DataType::Int64
                )
            }),
            _ => false,
        }
    }
    fn literal(expr: &Expr) -> bool {
        matches!(
            expr,
            Expr::Literal(
                ScalarValue::Int8(Some(_))
                    | ScalarValue::Int16(Some(_))
                    | ScalarValue::Int32(Some(_))
                    | ScalarValue::Int64(Some(_)),
                _
            )
        )
    }
    match expr {
        Expr::BinaryExpr(e) if matches!(e.op, Operator::And | Operator::Or) => {
            safe_postgres_integer_filter(schema, &e.left)
                && safe_postgres_integer_filter(schema, &e.right)
        }
        Expr::BinaryExpr(e)
            if matches!(
                e.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ) =>
        {
            (column(schema, &e.left) && literal(&e.right))
                || (literal(&e.left) && column(schema, &e.right))
        }
        Expr::Between(e) => column(schema, &e.expr) && literal(&e.low) && literal(&e.high),
        Expr::InList(e) => {
            !e.list.is_empty() && column(schema, &e.expr) && e.list.iter().all(literal)
        }
        _ => false,
    }
}

fn filter_sql(
    dialect: IdentifierDialect,
    engine: DriverEngine,
    schema: &SchemaRef,
    filter: &Expr,
) -> Option<String> {
    let null_filter = match filter {
        Expr::IsNull(argument) => Some((argument, "IS NULL")),
        Expr::IsNotNull(argument) => Some((argument, "IS NOT NULL")),
        _ => None,
    };
    if let Some((argument, predicate)) = null_filter {
        let Expr::Column(column) = argument.as_ref() else {
            return None;
        };
        let field = schema.field_with_name(&column.name).ok()?;
        return Some(format!("{} {predicate}", dialect.quote(field.name())?));
    }
    if engine == DriverEngine::PostgreSql
        && matches!(dialect, IdentifierDialect::Ansi)
        && safe_postgres_integer_filter(schema, filter)
    {
        return crate::pushdown::translate_filter(filter, crate::pushdown::SqlDialect::Postgres);
    }
    None
}

impl AdbcTableProvider {
    fn scan_sql(&self, projection: &[usize], filters: &[Expr]) -> Result<String> {
        let dialect = self.runtime.config.dialect;
        let quote = |name: &str| {
            dialect.quote(name).ok_or_else(|| {
                source_error(
                    &self.runtime.config.name,
                    "scan planning",
                    "a source identifier contains NUL",
                )
            })
        };
        let relation = self
            .relation
            .catalog
            .iter()
            .chain(self.relation.schema.iter())
            .filter(|name| !name.is_empty())
            .map(|name| name.as_str())
            .chain(std::iter::once(self.relation.table.as_str()))
            .map(quote)
            .collect::<Result<Vec<_>>>()?
            .join(".");
        let columns = if projection.is_empty() {
            // Keep the number of rows for scans such as COUNT(*) with no
            // projected fields. This expression is constant, never user SQL.
            format!("1 AS {}", quote("__igloo_row")?)
        } else {
            projection
                .iter()
                .map(|index| quote(self.schema.field(*index).name()))
                .collect::<Result<Vec<_>>>()?
                .join(", ")
        };
        let predicates: Vec<_> = filters
            .iter()
            .filter_map(|filter| filter_sql(dialect, self.runtime.engine, &self.schema, filter))
            .collect();
        let mut sql = format!("SELECT {columns} FROM {relation}");
        if !predicates.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&predicates.join(" AND "));
        }
        Ok(sql)
    }
}

#[async_trait]
impl TableProvider for AdbcTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| {
                if filter_sql(
                    self.runtime.config.dialect,
                    self.runtime.engine,
                    &self.schema,
                    filter,
                )
                .is_some()
                {
                    // DataFusion rechecks the predicate on the returned rows.
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let indices = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&indices).map_err(|_| {
            external(source_error(
                &self.runtime.config.name,
                "scan planning",
                "invalid source projection",
            ))
        })?);
        let mut sql = self.scan_sql(&indices, filters).map_err(external)?;
        // A pushed limit is safe only when DataFusion has no residual filter.
        // Unknown ADBC engines may use different LIMIT syntax.
        if filters.is_empty()
            && matches!(
                self.runtime.engine,
                DriverEngine::PostgreSql | DriverEngine::Sqlite | DriverEngine::DuckDb
            )
        {
            if let Some(limit) = limit {
                sql.push_str(&format!(" LIMIT {limit}"));
            }
        }
        let partition = Arc::new(AdbcPartition {
            runtime: self.runtime.clone(),
            sql,
            schema: schema.clone(),
            empty_projection: indices.is_empty(),
        });
        // Apply a scan limit only when there is no filter to recheck locally.
        let limit = if filters.is_empty() { limit } else { None };
        Ok(Arc::new(StreamingTableExec::try_new(
            schema,
            vec![partition],
            None,
            [],
            false,
            limit,
        )?))
    }
}

fn external(error: ConnectorError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

#[derive(Clone)]
struct AdbcPartition {
    runtime: Arc<Runtime>,
    sql: String,
    schema: SchemaRef,
    empty_projection: bool,
}

impl std::fmt::Debug for AdbcPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdbcPartition")
            .field("source", &self.runtime.config.name)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for AdbcPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let config = &self.runtime.config;
        let deadline = match deadline(&config.name, "scan", config.timeout) {
            Ok(deadline) => deadline,
            Err(error) => {
                return Box::pin(RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    futures::stream::iter([Err(external(error))]),
                ));
            }
        };
        let partition = self.clone();
        let cancellation = Arc::new(Mutex::new(Cancellation::default()));
        let worker_cancellation = cancellation.clone();
        let stream = stream_batches(
            config.name.clone(),
            deadline,
            self.runtime.workers.clone(),
            Some(cancellation),
            move |sender| partition.read_batches(deadline, sender, worker_cancellation),
        );
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

impl AdbcPartition {
    fn read_batches(
        &self,
        deadline: Instant,
        sender: mpsc::Sender<RecordBatch>,
        cancellation: Arc<Mutex<Cancellation>>,
    ) -> Result<()> {
        let source = &self.runtime.config.name;
        let budget = WorkBudget {
            source,
            operation: "scan",
            deadline,
            cancelled: &|| sender.is_closed(),
        };
        let mut connection = self
            .runtime
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop()
            .map(Ok)
            .unwrap_or_else(|| self.runtime.connection(&budget))?;
        budget.check()?;
        let mut statement = connection
            .new_statement()
            .map_err(|error| driver_error(source, "statement initialization", error.status))?;
        budget.check()?;
        {
            let mut state = cancellation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.cancelled {
                return Err(source_error(source, "scan", "source operation cancelled"));
            }
            state.handle = Some(statement.get_cancel_handle());
        }
        statement
            .set_sql_query(&self.sql)
            .map_err(|error| driver_error(source, "scan planning", error.status))?;
        budget.check()?;
        let mut reader = statement
            .execute()
            .map_err(|error| driver_error(source, "scan execution", error.status))?;
        loop {
            budget.check()?;
            let Some(batch) = reader.next() else {
                break;
            };
            budget.check()?;
            let batch = batch.map_err(|_| {
                source_error(
                    source,
                    "scan streaming",
                    "driver failed while reading result batches",
                )
            })?;
            let batch = if self.empty_projection {
                batch.project(&[])
            } else {
                let mut columns = batch.columns().to_vec();
                if self.runtime.engine == DriverEngine::Sqlite {
                    // SQLite can infer a different Arrow type for a projection
                    // whose values are all NULL, including after IS NULL pushdown.
                    for (column, expected) in columns.iter_mut().zip(self.schema.fields()) {
                        if column.data_type() != expected.data_type()
                            && expected.is_nullable()
                            && column.logical_null_count() == column.len()
                        {
                            *column = new_null_array(expected.data_type(), column.len());
                        }
                    }
                }
                RecordBatch::try_new(self.schema.clone(), columns)
            }
            .map_err(|_| {
                source_error(
                    source,
                    "scan streaming",
                    "result schema changed; refresh source metadata before retrying",
                )
            })?;
            if sender.blocking_send(batch).is_err() {
                return Err(source_error(source, "scan", "source operation cancelled"));
            }
        }
        drop(reader);
        let mut state = cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.handle = None;
        drop(statement);
        // A cancelled call may still be unwinding on a driver thread. Never
        // return that connection to the pool, or retain an open transaction.
        if !state.cancelled
            && !self
                .runtime
                .config
                .connection_options
                .get(OptionConnection::AutoCommit.as_ref())
                .is_some_and(|value| value == "false")
        {
            self.runtime
                .idle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(connection);
        }
        Ok(())
    }
}

#[derive(Default)]
struct Cancellation {
    cancelled: bool,
    handle: Option<Box<dyn adbc_core::CancelHandle>>,
}

fn cancel_scan(state: &Arc<Mutex<Cancellation>>) {
    let mut state = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.cancelled = true;
    if let Some(handle) = state.handle.take() {
        tokio::task::spawn_blocking(move || {
            let _ = handle.try_cancel();
        });
    }
}

struct BatchReceiver {
    batches: Option<mpsc::Receiver<RecordBatch>>,
    failure: Option<ConnectorError>,
    waiter: Option<Waker>,
}

fn stream_batches(
    source: String,
    deadline: Instant,
    workers: Arc<Semaphore>,
    cancellation: Option<Arc<Mutex<Cancellation>>>,
    work: impl FnOnce(mpsc::Sender<RecordBatch>) -> Result<()> + Send + 'static,
) -> impl futures::Stream<Item = DFResult<RecordBatch>> {
    let (sender, receiver) = mpsc::channel(BATCH_QUEUE);
    let receiver = Arc::new(Mutex::new(BatchReceiver {
        batches: Some(receiver),
        failure: None,
        waiter: None,
    }));
    let worker_receiver = Arc::downgrade(&receiver);
    let (stream_open, mut stream_closed) = oneshot::channel::<()>();
    let mut stream_open = Some(stream_open);
    let worker_source = source.clone();
    tokio::spawn(async move {
        let worker_sender = sender.clone();
        let result = tokio::select! {
            biased;
            _ = &mut stream_closed => { if let Some(cancellation) = &cancellation { cancel_scan(cancellation); } return; },
            _ = sleep_until(deadline) => { if let Some(cancellation) = &cancellation { cancel_scan(cancellation); } Err(timeout_error(&worker_source, "scan")) },
            result = run_worker(workers, &worker_source, "scan", move || work(worker_sender)) => result,
        };
        let error = match result {
            Ok(()) => {
                // Let the stream drain queued batches within the same deadline.
                drop(sender);
                tokio::select! {
                    biased;
                    _ = &mut stream_closed => return,
                    _ = sleep_until(deadline) => timeout_error(&worker_source, "scan"),
                }
            }
            Err(error) => error,
        };
        // Close the bounded queue even when the stream has stopped being polled.
        // This wakes a worker blocked on send. The stream owns the queue, so
        // dropping the stream also closes it without waiting for this task.
        if let Some(receiver) = worker_receiver.upgrade() {
            let (batches, waiter) = {
                let mut receiver = receiver
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(batches) = receiver.batches.take() else {
                    return;
                };
                receiver.failure = Some(error);
                (batches, receiver.waiter.take())
            };
            drop(batches);
            if let Some(waiter) = waiter {
                waiter.wake();
            }
        }
    });
    futures::stream::poll_fn(move |cx| {
        let mut receiver = receiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Instant::now() >= deadline && receiver.batches.take().is_some() {
            receiver.failure = Some(timeout_error(&source, "scan"));
        }
        if let Some(error) = receiver.failure.take() {
            drop(stream_open.take());
            return Poll::Ready(Some(Err(external(error))));
        }
        let Some(batches) = &mut receiver.batches else {
            return Poll::Ready(None);
        };
        match batches.poll_recv(cx) {
            Poll::Ready(Some(batch)) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(None) => {
                receiver.batches = None;
                drop(stream_open.take());
                Poll::Ready(None)
            }
            Poll::Pending => {
                receiver.waiter = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Column;
    use datafusion::prelude::{col, lit};
    use futures::StreamExt;
    use tokio::time::timeout;

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);

    #[test]
    fn only_postgres_signed_integer_comparisons_are_pushed() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("number", DataType::Int64, true),
            Field::new("text", DataType::Utf8, true),
        ]));
        let integer = col("number").gt(lit(10_i64));
        assert!(filter_sql(
            IdentifierDialect::Ansi,
            DriverEngine::PostgreSql,
            &schema,
            &integer
        )
        .is_some());
        assert!(filter_sql(
            IdentifierDialect::Ansi,
            DriverEngine::Sqlite,
            &schema,
            &integer
        )
        .is_none());
        assert!(filter_sql(
            IdentifierDialect::Ansi,
            DriverEngine::PostgreSql,
            &schema,
            &col("text").eq(lit("x"))
        )
        .is_none());
        assert!(filter_sql(
            IdentifierDialect::Ansi,
            DriverEngine::PostgreSql,
            &schema,
            &col("missing").eq(lit(1_i64))
        )
        .is_none());
        assert!(filter_sql(
            IdentifierDialect::Ansi,
            DriverEngine::PostgreSql,
            &schema,
            &integer.clone().or(col("text").eq(lit("x")))
        )
        .is_none());
        assert!(filter_sql(
            IdentifierDialect::Ansi,
            DriverEngine::PostgreSql,
            &schema,
            &col("number").between(lit(1_i64), lit(5_i64))
        )
        .is_some());
    }

    #[test]
    fn identifiers_are_quoted_in_each_dialect() {
        assert_eq!(
            IdentifierDialect::Ansi.quote("a\"b").as_deref(),
            Some("\"a\"\"b\"")
        );
        assert_eq!(
            IdentifierDialect::Mysql.quote("a`b").as_deref(),
            Some("`a``b`")
        );
        assert_eq!(
            IdentifierDialect::Mssql.quote("a]b").as_deref(),
            Some("[a]]b]")
        );
        for dialect in [
            IdentifierDialect::Ansi,
            IdentifierDialect::Mysql,
            IdentifierDialect::Mssql,
        ] {
            assert!(dialect.quote("a\0b").is_none());
        }
    }

    #[test]
    fn pushdown_only_accepts_null_checks_on_known_columns() {
        let schema = Arc::new(Schema::new(vec![Field::new("a\"b", DataType::Int64, true)]));
        let known = col(Column::from_name("a\"b"));
        let translate = |filter: Expr| {
            filter_sql(
                IdentifierDialect::Ansi,
                DriverEngine::Other,
                &schema,
                &filter,
            )
        };
        assert_eq!(
            translate(known.clone().is_null()).as_deref(),
            Some("\"a\"\"b\" IS NULL")
        );
        assert_eq!(
            translate(known.clone().is_not_null()).as_deref(),
            Some("\"a\"\"b\" IS NOT NULL")
        );
        for filter in [
            col("other").is_null(),
            lit(42).is_not_null(),
            known.clone().eq(lit(42)),
            (known.clone() + lit(42)).is_null(),
            known.clone().is_null().or(known.is_not_null()),
        ] {
            assert!(translate(filter).is_none());
        }
    }

    #[test]
    fn compatibility_read_only_modes_require_exact_driver_names() {
        assert_eq!(DriverEngine::detect("sqlite"), DriverEngine::Sqlite);
        assert_eq!(DriverEngine::detect("duckdb"), DriverEngine::DuckDb);
        assert_eq!(DriverEngine::detect("postgresql"), DriverEngine::PostgreSql);
        assert_eq!(DriverEngine::detect("custom-sqlite"), DriverEngine::Other);
        if cfg!(unix) {
            assert_eq!(
                DriverEngine::detect("/drivers/libadbc_driver_postgresql.so.1.7"),
                DriverEngine::PostgreSql
            );
            assert_eq!(
                DriverEngine::detect("/sqlite/libadbc_driver_sqlite_custom.so"),
                DriverEngine::Other
            );
        }
    }

    #[tokio::test]
    async fn cancelling_a_blocked_worker_retains_its_slot_until_it_exits() {
        let workers = Arc::new(Semaphore::new(SOURCE_WORKERS));
        let other_workers = workers
            .clone()
            .try_acquire_many_owned((SOURCE_WORKERS - 1) as u32)
            .unwrap();
        let (started, started_signal) = oneshot::channel();
        let (release, release_signal) = oneshot::channel();
        let booked = workers.clone();
        let running = tokio::spawn(async move {
            run_worker(booked, "fixture", "scan", move || {
                let _ = started.send(());
                let _ = release_signal.blocking_recv();
                Ok(())
            })
            .await
        });
        timeout(TEST_TIMEOUT, started_signal)
            .await
            .unwrap()
            .unwrap();
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        assert_eq!(workers.available_permits(), 0);

        let mut waiting = Box::pin(stream_batches(
            "fixture".into(),
            Instant::now() + Duration::from_millis(25),
            workers.clone(),
            None,
            |_| {
                panic!("a fifth worker ran while all permits were occupied");
            },
        ));
        assert!(timeout(TEST_TIMEOUT, waiting.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("source operation timed out"));
        assert!(waiting.next().await.is_none());

        release.send(()).unwrap();
        let _finished_worker = timeout(TEST_TIMEOUT, workers.acquire_owned())
            .await
            .unwrap()
            .unwrap();
        drop(other_workers);
    }

    #[tokio::test]
    async fn timed_out_scan_unblocks_an_unpolled_stream_queue() {
        let (filled, filled_signal) = oneshot::channel();
        let (stopped, stopped_signal) = oneshot::channel();
        let mut stream = Box::pin(stream_batches(
            "fixture".into(),
            Instant::now() + Duration::from_secs(1),
            Arc::new(Semaphore::new(SOURCE_WORKERS)),
            None,
            move |sender| {
                let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
                for _ in 0..BATCH_QUEUE {
                    sender.blocking_send(batch.clone()).unwrap();
                }
                filled.send(()).unwrap();
                stopped.send(sender.blocking_send(batch).is_err()).unwrap();
                Ok(())
            },
        ));

        timeout(TEST_TIMEOUT, filled_signal).await.unwrap().unwrap();
        assert!(timeout(TEST_TIMEOUT, stopped_signal)
            .await
            .unwrap()
            .unwrap());
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("source operation timed out"));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn deadline_and_dropped_stream_attempt_driver_cancellation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Probe(Arc<AtomicUsize>);
        impl adbc_core::CancelHandle for Probe {
            fn try_cancel(&self) -> adbc_core::error::Result<()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        for drop_stream in [false, true] {
            let count = Arc::new(AtomicUsize::new(0));
            let state = Arc::new(Mutex::new(Cancellation {
                cancelled: false,
                handle: Some(Box::new(Probe(count.clone()))),
            }));
            let (started, started_rx) = oneshot::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let stream = stream_batches(
                "fixture".into(),
                Instant::now() + Duration::from_millis(100),
                Arc::new(Semaphore::new(1)),
                Some(state),
                move |_| {
                    let _ = started.send(());
                    let _ = release_rx.recv();
                    Ok(())
                },
            );
            let mut stream = Some(Box::pin(stream));
            timeout(TEST_TIMEOUT, started_rx).await.unwrap().unwrap();
            if drop_stream {
                drop(stream.take());
            }
            timeout(TEST_TIMEOUT, async {
                while count.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            release.send(()).unwrap();
            assert_eq!(count.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn sqlite_rejects_writes_in_provider_sessions() {
        let Ok(driver) = std::env::var("IGLOO_TEST_ADBC_SQLITE_DRIVER") else {
            eprintln!("skipping SQLite session test: set IGLOO_TEST_ADBC_SQLITE_DRIVER");
            return;
        };
        let timeout = Duration::from_secs(10);
        let budget = WorkBudget {
            source: "fixture",
            operation: "read-only test",
            deadline: Instant::now() + timeout,
            cancelled: &|| false,
        };
        let runtime = Runtime::open(
            AdbcSourceSettings {
                name: "fixture".into(),
                driver,
                entrypoint: None,
                uri: Some(":memory:".into()),
                catalog: None,
                schemas: None,
                tables: None,
                dialect: IdentifierDialect::Ansi,
                options: BTreeMap::new(),
                connection_options: BTreeMap::new(),
                timeout,
                max_pool_size: 4,
            },
            Arc::new(Semaphore::new(SOURCE_WORKERS)),
            &budget,
        )
        .unwrap();
        let mut connection = runtime.connection(&budget).unwrap();
        let mut statement = connection.new_statement().unwrap();
        statement.set_sql_query("SELECT 1").unwrap();
        assert!(statement.execute().unwrap().next().unwrap().is_ok());
        statement
            .set_sql_query("CREATE TABLE rejected (id INTEGER)")
            .unwrap();
        assert!(statement.execute_update().is_err());
        drop(statement);
        drop(connection);
        let runtime = Arc::new(runtime);
        let partition = AdbcPartition {
            runtime: runtime.clone(),
            sql: "SELECT 1 AS value".into(),
            schema: Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                true,
            )])),
            empty_projection: false,
        };
        let scan = |partition: &AdbcPartition| {
            let (sender, _receiver) = mpsc::channel(BATCH_QUEUE);
            partition.read_batches(
                Instant::now() + timeout,
                sender,
                Arc::new(Mutex::new(Cancellation::default())),
            )
        };
        scan(&partition).unwrap();
        assert_eq!(runtime.idle.lock().unwrap().len(), 1);
        let attempts = runtime
            .connection_attempts
            .load(std::sync::atomic::Ordering::SeqCst);
        scan(&partition).unwrap();
        assert_eq!(runtime.idle.lock().unwrap().len(), 1);
        assert_eq!(
            runtime
                .connection_attempts
                .load(std::sync::atomic::Ordering::SeqCst),
            attempts,
            "second scan must reuse the existing connection"
        );
        let invalid = AdbcPartition {
            runtime: runtime.clone(),
            schema: partition.schema.clone(),
            sql: "SELECT invalid FROM missing_table".into(),
            empty_projection: false,
        };
        assert!(scan(&invalid).is_err());
        assert!(runtime.idle.lock().unwrap().is_empty());
        scan(&partition).unwrap();
        assert_eq!(
            runtime
                .connection_attempts
                .load(std::sync::atomic::Ordering::SeqCst),
            attempts + 1,
            "eviction must require a new physical connection"
        );
    }
}
