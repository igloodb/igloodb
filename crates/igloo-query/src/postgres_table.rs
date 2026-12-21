// src/postgres_table.rs
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder,
    Int16Builder, Int32Builder, Int64Builder, StringBuilder, TimestampNanosecondBuilder,
};
use arrow::datatypes::{DataType, Date32Type, Fields, SchemaRef, TimeUnit};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio_postgres::{Client, NoTls};

use crate::errors::{IglooError, Result as IglooResult};
use crate::pushdown::translate_filter;

/// Quote a SQL identifier for PostgreSQL, escaping embedded double quotes.
///
/// Shared with [`crate::pushdown`] so column references in pushed-down
/// `WHERE` clauses are escaped identically to those in the projection.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quote a (schema, table) pair into a schema-qualified relation reference,
/// e.g. `"public"."my_table"`. Qualifying is what lets scans resolve tables
/// that live outside the connection's default `search_path`. Each identifier
/// is quoted and escaped independently.
fn quote_relation(schema_name: &str, table_name: &str) -> String {
    format!("{}.{}", quote_ident(schema_name), quote_ident(table_name))
}

/// Build the SQL that [`PostgresTable::scan`] runs against PostgreSQL for a
/// given projection, pushed-down `WHERE` conjuncts, and `LIMIT`.
///
/// The table is referenced schema-qualified (`"schema"."table"`) so it
/// resolves regardless of the connection's `search_path`.
///
/// `where_conjuncts` are already-translated boolean SQL fragments (see
/// [`crate::pushdown::translate_filter`]); they are `AND`-ed together into the
/// `WHERE` clause. When empty, no `WHERE` is emitted.
///
/// When `projected_fields` is empty (e.g. `SELECT COUNT(*)`), this produces a
/// row-count query with the same `WHERE`/`LIMIT` applied inside the counted
/// subquery; otherwise it selects the projected columns explicitly, in
/// projected-schema order, so result column positions line up with the Arrow
/// schema. This is pure string construction with no client/session
/// dependency, kept as the single source of truth for the scan SQL.
fn build_scan_sql(
    schema_name: &str,
    table_name: &str,
    projected_fields: &Fields,
    where_conjuncts: &[String],
    limit: Option<usize>,
) -> String {
    let where_clause = if where_conjuncts.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", where_conjuncts.join(" AND "))
    };
    let limit_clause = limit.map(|n| format!(" LIMIT {}", n)).unwrap_or_default();
    let relation = quote_relation(schema_name, table_name);

    // A projection can be empty (e.g. `SELECT COUNT(*)`), in which case
    // DataFusion only needs the row count, not any column data.
    if projected_fields.is_empty() {
        format!(
            "SELECT COUNT(*) FROM (SELECT 1 FROM {}{}{}) AS t",
            relation, where_clause, limit_clause
        )
    } else {
        // Select the projected columns explicitly, in projected-schema order,
        // so result column positions line up with the Arrow schema.
        let sql_select_cols = projected_fields
            .iter()
            .map(|f| quote_ident(f.name()))
            .collect::<Vec<_>>()
            .join(", ");

        format!(
            "SELECT {} FROM {}{}{}",
            sql_select_cols, relation, where_clause, limit_clause
        )
    }
}

/// A remote limit must not count rows that an inexact local filter can discard.
fn pushed_limit(limit: Option<usize>, filters: &[Expr]) -> Option<usize> {
    limit.filter(|_| filters.is_empty())
}

/// Connection information shared only by providers from the same configured source.
#[derive(Debug)]
pub(crate) struct PostgresSnapshotSource {
    uri: crate::config::Secret,
}

impl PostgresSnapshotSource {
    pub(crate) fn new(uri: crate::config::Secret) -> Arc<Self> {
        Arc::new(Self { uri })
    }

    /// Pin a dedicated, read-only snapshot for one query. The connection closes
    /// and the transaction rolls back when its last handle is dropped.
    pub(crate) async fn snapshot(self: &Arc<Self>) -> IglooResult<PostgresQuerySnapshot> {
        let (client, connection) = tokio_postgres::connect(self.uri.expose(), NoTls)
            .await
            .map_err(IglooError::Postgres)?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                log::error!("PostgreSQL snapshot connection error: {}", e);
            }
        });
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT 1")
            .await
            .map_err(IglooError::Postgres)?;
        Ok(PostgresQuerySnapshot {
            source: self.clone(),
            client: Arc::new(client),
        })
    }
}

#[derive(Debug)]
pub(crate) struct PostgresQuerySnapshot {
    source: Arc<PostgresSnapshotSource>,
    client: Arc<Client>,
}

// Represents a table physically stored in PostgreSQL
#[derive(Debug, Clone)]
pub struct PostgresTable {
    client: Arc<Client>,
    snapshot_source: Option<Arc<PostgresSnapshotSource>>,
    cache_identity: Option<String>,
    schema_name: String,
    table_name: String,
    schema: SchemaRef,
    /// When `false`, filter pushdown is disabled: `supports_filters_pushdown`
    /// reports every filter `Unsupported` and `scan` emits no `WHERE`, so
    /// DataFusion does all filtering locally. Defaults to `true`; the disabled
    /// mode exists so tests can differentially compare pushed vs. unpushed
    /// results for identical answers.
    filter_pushdown: bool,
    /// Count of data rows read from PostgreSQL by column-projecting scans.
    /// Shared across clones (an `Arc`) so callers holding any handle to this
    /// provider observe the same total. Lets tests prove pushdown actually
    /// reduced the rows transferred. The empty-projection `COUNT(*)` path does
    /// not fetch column data and does not increment this.
    rows_fetched: Arc<AtomicU64>,
}

impl PostgresTable {
    // Connects to PostgreSQL and keeps the client for later scans. The
    // connection task is driven in the background for the client's lifetime.
    // `schema_name` is the PostgreSQL schema (namespace) the table lives in,
    // e.g. `public`; scans are schema-qualified with it so tables outside the
    // connection's default `search_path` still resolve.
    pub async fn try_new(
        conn_str: &str,
        schema_name: &str,
        table_name: &str,
        schema: SchemaRef,
    ) -> IglooResult<Self> {
        let (client, connection) = tokio_postgres::connect(conn_str, NoTls)
            .await
            .map_err(IglooError::Postgres)?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                log::error!("PostgreSQL connection error: {}", e);
            }
        });

        Ok(Self::from_client(
            Arc::new(client),
            schema_name,
            table_name,
            schema,
        ))
    }

    /// Builds a [`PostgresTable`] from an already-connected client. Lets
    /// callers (e.g. catalog registration) share one connection across many
    /// tables instead of opening one per table. Filter pushdown is enabled by
    /// default; disable it with [`Self::with_filter_pushdown`]. For text
    /// comparisons, catalog schemas identify PostgreSQL text and varchar
    /// fields via [`crate::catalog::PG_TYPE_META_KEY`].
    pub fn from_client(
        client: Arc<Client>,
        schema_name: &str,
        table_name: &str,
        schema: SchemaRef,
    ) -> Self {
        Self {
            client,
            snapshot_source: None,
            cache_identity: None,
            schema_name: schema_name.to_string(),
            table_name: table_name.to_string(),
            schema,
            filter_pushdown: true,
            rows_fetched: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn with_snapshot_source(mut self, source: Arc<PostgresSnapshotSource>) -> Self {
        self.snapshot_source = Some(source);
        self
    }

    /// Identify the live server through the same client that supplies table scans.
    /// For capture consistency, callers must bind this provider to a dedicated
    /// `PostgresQuerySnapshot` and retain that snapshot through capture.
    pub(crate) async fn promotion_identity(
        &self,
    ) -> IglooResult<igloo_branch::postgres_promotion::PostgresTarget> {
        let unavailable =
            || IglooError::Config("PostgreSQL promotion endpoint identity unavailable".into());
        let row = self.client.query_one(
            "SELECT current_database()::text, host(inet_server_addr())::text, inet_server_port()::int4",
            &[],
        ).await.map_err(|_| unavailable())?;
        let database: String = row.try_get(0).map_err(|_| unavailable())?;
        let address: Option<String> = row.try_get(1).map_err(|_| unavailable())?;
        let port: Option<i32> = row.try_get(2).map_err(|_| unavailable())?;
        let server = address
            .ok_or_else(unavailable)?
            .parse()
            .map_err(|_| unavailable())?;
        let port = u16::try_from(port.ok_or_else(unavailable)?).map_err(|_| unavailable())?;
        if port == 0 {
            return Err(unavailable());
        }
        Ok(igloo_branch::postgres_promotion::PostgresTarget {
            database,
            server,
            port,
            namespace: self.schema_name.clone(),
            table: self.table_name.clone(),
        })
    }

    pub(crate) fn snapshot_source(&self) -> Option<&Arc<PostgresSnapshotSource>> {
        self.snapshot_source.as_ref()
    }

    /// Reject binding a snapshot belonging to any other configured source.
    pub(crate) fn with_query_snapshot(&self, snapshot: &PostgresQuerySnapshot) -> Option<Self> {
        if !self
            .snapshot_source
            .as_ref()
            .is_some_and(|source| Arc::ptr_eq(source, &snapshot.source))
        {
            return None;
        }
        let mut table = self.clone();
        table.client = snapshot.client.clone();
        Some(table)
    }

    pub(crate) fn with_cache_identity(mut self, identity: String) -> Self {
        self.cache_identity = Some(identity);
        self
    }

    pub(crate) fn cache_identity(&self) -> Option<&str> {
        self.cache_identity.as_deref()
    }

    /// Enable or disable filter pushdown on this provider (default enabled).
    /// With pushdown off, predicates are never translated to SQL and every
    /// filter is applied by DataFusion locally — used to differential-test
    /// that pushed and unpushed queries return identical results.
    pub fn with_filter_pushdown(mut self, enabled: bool) -> Self {
        self.filter_pushdown = enabled;
        self
    }

    /// Total number of data rows this provider has read from PostgreSQL across
    /// all column-projecting scans. Monotonic; shared across clones.
    pub fn rows_fetched(&self) -> u64 {
        self.rows_fetched.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl TableProvider for PostgresTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Classify each filter for pushdown. Everything translatable is reported
    /// [`TableProviderFilterPushDown::Inexact`] (never `Exact`): DataFusion
    /// re-applies the filter locally, so our SQL translation must keep at
    /// least every matching row. Anything outside the supported grammar (or when pushdown
    /// is disabled) is `Unsupported` and applied entirely by DataFusion.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| {
                if self.filter_pushdown && translate_filter(f, self.schema.as_ref()).is_some() {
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
        let projected_schema = match projection {
            Some(p) => Arc::new(self.schema.project(p)?),
            None => self.schema.clone(),
        };

        // Translate the filters DataFusion pushed to us into WHERE conjuncts.
        // When pushdown is disabled, or a filter is outside the supported
        // grammar, it is left for DataFusion to apply locally (Inexact
        // semantics), so skipping it here is always safe.
        let where_conjuncts: Vec<String> = if self.filter_pushdown {
            filters
                .iter()
                .filter_map(|f| translate_filter(f, self.schema.as_ref()))
                .collect()
        } else {
            Vec::new()
        };

        let effective_limit = pushed_limit(limit, filters);

        let query = build_scan_sql(
            &self.schema_name,
            &self.table_name,
            projected_schema.fields(),
            &where_conjuncts,
            effective_limit,
        );

        log::debug!(
            "Executing PostgreSQL scan of {}.{} ({} pushed filters)",
            self.schema_name,
            self.table_name,
            where_conjuncts.len()
        );

        // A projection can be empty (e.g. `SELECT COUNT(*)`), in which case
        // DataFusion only needs the row count, not any column data.
        if projected_schema.fields().is_empty() {
            let row = self
                .client
                .query_one(&query, &[])
                .await
                .map_err(|e| DataFusionError::External(Box::new(IglooError::Postgres(e))))?;
            let row_count: i64 = row.get(0);
            let options = RecordBatchOptions::new().with_row_count(Some(row_count as usize));
            let batch =
                RecordBatch::try_new_with_options(projected_schema.clone(), vec![], &options)?;
            return Ok(MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                projected_schema,
                None,
            )?);
        }

        let rows =
            self.client.query(&query, &[]).await.map_err(|pg_err| {
                DataFusionError::External(Box::new(IglooError::Postgres(pg_err)))
            })?;

        // Record how many rows PostgreSQL actually returned for this scan, so
        // callers can prove filter pushdown reduced the transfer.
        self.rows_fetched
            .fetch_add(rows.len() as u64, Ordering::Relaxed);

        let mut arrow_columns: Vec<ArrayRef> = Vec::with_capacity(projected_schema.fields().len());

        for (col_idx, field) in projected_schema.fields().iter().enumerate() {
            // Builds one Arrow array from column `col_idx` of every row.
            // `$convert` maps the decoded Postgres value to the value the
            // Arrow builder accepts, and may fail (e.g. timestamp overflow).
            macro_rules! build_array {
                ($pg_ty:ty, $builder:expr, $convert:expr) => {{
                    let mut builder = $builder;
                    for row in &rows {
                        match row.try_get::<usize, Option<$pg_ty>>(col_idx) {
                            Ok(Some(val)) => builder.append_value($convert(val)?),
                            Ok(None) => builder.append_null(),
                            Err(e) => {
                                return Err(DataFusionError::External(Box::new(
                                    IglooError::Postgres(e),
                                )))
                            }
                        }
                    }
                    Arc::new(builder.finish()) as ArrayRef
                }};
            }

            // The Arrow type alone is ambiguous for some columns: uuid/json/
            // jsonb all present as Utf8, and tz-aware vs naive timestamps
            // use different PostgreSQL wire decodings. The catalog stamps
            // the source type into field metadata (see
            // catalog::PG_TYPE_META_KEY) and it survives projection, so the
            // decoder can pick the right Rust type to request.
            let pg_kind = field
                .metadata()
                .get(crate::catalog::PG_TYPE_META_KEY)
                .map(|s| s.as_str());

            let array_ref: ArrayRef = match (field.data_type(), pg_kind) {
                (DataType::Int16, _) => build_array!(
                    i16,
                    Int16Builder::with_capacity(rows.len()),
                    |v: i16| -> DFResult<i16> { Ok(v) }
                ),
                (DataType::Int32, _) => build_array!(
                    i32,
                    Int32Builder::with_capacity(rows.len()),
                    |v: i32| -> DFResult<i32> { Ok(v) }
                ),
                (DataType::Int64, _) => build_array!(
                    i64,
                    Int64Builder::with_capacity(rows.len()),
                    |v: i64| -> DFResult<i64> { Ok(v) }
                ),
                (DataType::Float32, _) => build_array!(
                    f32,
                    Float32Builder::with_capacity(rows.len()),
                    |v: f32| -> DFResult<f32> { Ok(v) }
                ),
                (DataType::Float64, _) => build_array!(
                    f64,
                    Float64Builder::with_capacity(rows.len()),
                    |v: f64| -> DFResult<f64> { Ok(v) }
                ),
                (DataType::Boolean, _) => build_array!(
                    bool,
                    BooleanBuilder::with_capacity(rows.len()),
                    |v: bool| -> DFResult<bool> { Ok(v) }
                ),
                (DataType::Utf8, Some("uuid")) => build_array!(
                    uuid::Uuid,
                    StringBuilder::with_capacity(rows.len(), 36),
                    |v: uuid::Uuid| -> DFResult<String> { Ok(v.to_string()) }
                ),
                (DataType::Utf8, Some("json") | Some("jsonb")) => build_array!(
                    serde_json::Value,
                    StringBuilder::with_capacity(rows.len(), 0),
                    |v: serde_json::Value| -> DFResult<String> { Ok(v.to_string()) }
                ),
                (DataType::Utf8, _) => build_array!(
                    String,
                    StringBuilder::with_capacity(rows.len(), 0),
                    |v: String| -> DFResult<String> { Ok(v) }
                ),
                (DataType::Binary, _) => build_array!(
                    Vec<u8>,
                    BinaryBuilder::with_capacity(rows.len(), 0),
                    |v: Vec<u8>| -> DFResult<Vec<u8>> { Ok(v) }
                ),
                // timestamptz arrives as a UTC instant; naive timestamp has
                // no offset. Different tokio-postgres decode types. The
                // finished array is re-stamped with the timezone so it
                // matches the introspected schema exactly.
                (DataType::Timestamp(TimeUnit::Nanosecond, Some(tz)), _) => {
                    let mut builder = TimestampNanosecondBuilder::with_capacity(rows.len());
                    for row in &rows {
                        match row.try_get::<usize, Option<chrono::DateTime<chrono::Utc>>>(col_idx) {
                            Ok(Some(v)) => {
                                builder.append_value(v.timestamp_nanos_opt().ok_or_else(|| {
                                    DataFusionError::Execution(format!(
                                        "timestamp {} is out of range for nanosecond precision",
                                        v
                                    ))
                                })?)
                            }
                            Ok(None) => builder.append_null(),
                            Err(e) => {
                                return Err(DataFusionError::External(Box::new(
                                    IglooError::Postgres(e),
                                )))
                            }
                        }
                    }
                    let _ = tz; // catalog normalizes every timestamptz to UTC
                    Arc::new(builder.finish().with_timezone("+00:00")) as ArrayRef
                }
                (DataType::Timestamp(TimeUnit::Nanosecond, None), _) => build_array!(
                    chrono::NaiveDateTime,
                    TimestampNanosecondBuilder::with_capacity(rows.len()),
                    |v: chrono::NaiveDateTime| {
                        v.and_utc().timestamp_nanos_opt().ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "timestamp {} is out of range for nanosecond precision",
                                v
                            ))
                        })
                    }
                ),
                (DataType::Date32, _) => build_array!(
                    chrono::NaiveDate,
                    Date32Builder::with_capacity(rows.len()),
                    |v: chrono::NaiveDate| -> DFResult<i32> { Ok(Date32Type::from_naive_date(v)) }
                ),
                (dt, _) => {
                    return Err(DataFusionError::External(Box::new(
                        IglooError::UnsupportedArrowType(dt.clone()),
                    )));
                }
            };
            arrow_columns.push(array_ref);
        }

        let batch = RecordBatch::try_new(projected_schema.clone(), arrow_columns)?;

        // The batch is already projected, so no further projection is applied.
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            projected_schema,
            None,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::{build_scan_sql, pushed_limit, quote_ident};
    use arrow::datatypes::{DataType, Field, Fields};

    /// Build an Arrow `Fields` from column names. The concrete data type is
    /// irrelevant to `build_scan_sql`, which only reads field names.
    fn fields_from(names: &[&str]) -> Fields {
        names
            .iter()
            .map(|n| Field::new(*n, DataType::Int64, true))
            .collect()
    }

    /// No WHERE conjuncts — the common no-pushdown shorthand for tests.
    const NO_WHERE: &[String] = &[];

    #[test]
    fn quote_ident_wraps_in_double_quotes() {
        assert_eq!(quote_ident("my_table"), "\"my_table\"");
    }

    #[test]
    fn quote_ident_escapes_embedded_quotes() {
        assert_eq!(quote_ident("evil\"name"), "\"evil\"\"name\"");
    }

    #[test]
    fn build_scan_sql_projection_no_limit() {
        let sql = build_scan_sql(
            "public",
            "my_pg_table",
            &fields_from(&["user_id", "extra_info"]),
            NO_WHERE,
            None,
        );
        assert_eq!(
            sql,
            "SELECT \"user_id\", \"extra_info\" FROM \"public\".\"my_pg_table\""
        );
    }

    #[test]
    fn build_scan_sql_projection_with_limit() {
        let sql = build_scan_sql(
            "public",
            "my_pg_table",
            &fields_from(&["user_id", "extra_info"]),
            NO_WHERE,
            Some(5),
        );
        assert_eq!(
            sql,
            "SELECT \"user_id\", \"extra_info\" FROM \"public\".\"my_pg_table\" LIMIT 5"
        );
    }

    #[test]
    fn build_scan_sql_empty_projection_with_limit() {
        let sql = build_scan_sql(
            "public",
            "my_pg_table",
            &fields_from(&[]),
            NO_WHERE,
            Some(5),
        );
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM (SELECT 1 FROM \"public\".\"my_pg_table\" LIMIT 5) AS t"
        );
    }

    #[test]
    fn build_scan_sql_empty_projection_no_limit() {
        let sql = build_scan_sql("public", "my_pg_table", &fields_from(&[]), NO_WHERE, None);
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM (SELECT 1 FROM \"public\".\"my_pg_table\") AS t"
        );
    }

    #[test]
    fn build_scan_sql_qualifies_non_default_schema() {
        // A table in a non-default schema resolves because the relation is
        // schema-qualified.
        let sql = build_scan_sql("analytics", "events", &fields_from(&["id"]), NO_WHERE, None);
        assert_eq!(sql, "SELECT \"id\" FROM \"analytics\".\"events\"");
    }

    #[test]
    fn build_scan_sql_escapes_embedded_quotes() {
        // The schema, table and column names each contain a double quote,
        // which `quote_ident` doubles when escaping — independently per part.
        let sql = build_scan_sql(
            "sch\"ema",
            "we\"ird",
            &fields_from(&["c\"ol"]),
            NO_WHERE,
            None,
        );
        assert_eq!(sql, "SELECT \"c\"\"ol\" FROM \"sch\"\"ema\".\"we\"\"ird\"");
    }

    #[test]
    fn build_scan_sql_single_where_conjunct() {
        let sql = build_scan_sql(
            "public",
            "my_pg_table",
            &fields_from(&["user_id"]),
            &["\"user_id\" > 5".to_string()],
            None,
        );
        assert_eq!(
            sql,
            "SELECT \"user_id\" FROM \"public\".\"my_pg_table\" WHERE \"user_id\" > 5"
        );
    }

    #[test]
    fn build_scan_sql_projection_where_and_limit_combined() {
        // Projection + multiple WHERE conjuncts (AND-joined) + LIMIT together.
        let sql = build_scan_sql(
            "public",
            "my_pg_table",
            &fields_from(&["user_id", "extra_info"]),
            &[
                "\"user_id\" >= 10".to_string(),
                "\"extra_info\" = 'vip'".to_string(),
            ],
            Some(3),
        );
        assert_eq!(
            sql,
            "SELECT \"user_id\", \"extra_info\" FROM \"public\".\"my_pg_table\" \
             WHERE \"user_id\" >= 10 AND \"extra_info\" = 'vip' LIMIT 3"
        );
    }

    #[test]
    fn build_scan_sql_empty_projection_with_where() {
        // WHERE is applied inside the counted subquery.
        let sql = build_scan_sql(
            "public",
            "my_pg_table",
            &fields_from(&[]),
            &["\"user_id\" = 42".to_string()],
            None,
        );
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM (SELECT 1 FROM \"public\".\"my_pg_table\" \
             WHERE \"user_id\" = 42) AS t"
        );
    }

    #[test]
    fn remote_limit_requires_no_filters() {
        use datafusion::logical_expr::{col, lit};

        assert_eq!(pushed_limit(Some(10), &[]), Some(10));
        assert_eq!(pushed_limit(None, &[]), None);
        assert_eq!(pushed_limit(Some(10), &[col("id").eq(lit(1i64))]), None);
    }

    /// Live-database integration tests through a real DataFusion
    /// `SessionContext`. Each test creates its **own** uniquely-named table
    /// with the shared fixture rows (42, 'answer to everything'),
    /// (7, 'lucky number'), (100, NULL) and drops it afterwards, so tests
    /// never collide — including across test binaries, which `cargo test`
    /// runs in parallel. Tests read `IGLOO_TEST_POSTGRES_URI` and skip when
    /// unset, keeping plain `cargo test` hermetic; the CI integration job
    /// runs them.
    mod live {
        use crate::postgres_table::PostgresTable;
        use arrow::array::{Array, Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
        use arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionContext;
        use std::sync::Arc;

        /// The fixture schema: `user_id BIGINT NOT NULL`, `extra_info TEXT`.
        fn test_schema() -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("user_id", DataType::Int64, false),
                Field::new("extra_info", DataType::Utf8, true),
            ]))
        }

        /// Read the integration-test database URI, or skip the calling test.
        macro_rules! pg_uri_or_skip {
            ($name:literal) => {
                match std::env::var("IGLOO_TEST_POSTGRES_URI") {
                    Ok(uri) => uri,
                    Err(_) => {
                        eprintln!("skipping {}: IGLOO_TEST_POSTGRES_URI not set", $name);
                        return;
                    }
                }
            };
        }

        /// Creates a uniquely-named fixture table (three well-known rows)
        /// and returns its name. The caller drops it via [`drop_table`].
        async fn create_fixture(client: &tokio_postgres::Client, unique: &str) -> String {
            let table = format!("igloo_it_{unique}");
            client
                .batch_execute(&format!(
                    "DROP TABLE IF EXISTS {table};
                     CREATE TABLE {table} (user_id BIGINT NOT NULL, extra_info TEXT);
                     INSERT INTO {table} (user_id, extra_info) VALUES
                       (42, 'answer to everything'), (7, 'lucky number'), (100, NULL);",
                ))
                .await
                .expect("create fixture table");
            table
        }

        /// Drops a fixture table, tolerating absence.
        async fn drop_table(client: &tokio_postgres::Client, table: &str) {
            let _ = client
                .batch_execute(&format!("DROP TABLE IF EXISTS {table};"))
                .await;
        }

        /// Registers `table` under the alias `pg_table` in a fresh
        /// `SessionContext` and runs `sql`, returning collected batches.
        async fn scan_via_datafusion(uri: &str, table: &str, sql: &str) -> Vec<RecordBatch> {
            let provider = PostgresTable::try_new(uri, "public", table, test_schema())
                .await
                .expect("connect to PostgreSQL");
            let ctx = SessionContext::new();
            ctx.register_table("pg_table", Arc::new(provider))
                .expect("register pg_table");
            ctx.sql(sql)
                .await
                .expect("plan sql")
                .collect()
                .await
                .expect("collect results")
        }

        /// Flattens an `Int64` column across all batches into nullable values.
        fn collect_i64(batches: &[RecordBatch], col_idx: usize) -> Vec<Option<i64>> {
            let mut out = Vec::new();
            for batch in batches {
                let array = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64 column");
                for i in 0..array.len() {
                    if array.is_null(i) {
                        out.push(None);
                    } else {
                        out.push(Some(array.value(i)));
                    }
                }
            }
            out
        }

        /// Flattens a `Utf8` column across all batches into nullable owned strings.
        fn collect_str(batches: &[RecordBatch], col_idx: usize) -> Vec<Option<String>> {
            let mut out = Vec::new();
            for batch in batches {
                let array = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 column");
                for i in 0..array.len() {
                    if array.is_null(i) {
                        out.push(None);
                    } else {
                        out.push(Some(array.value(i).to_string()));
                    }
                }
            }
            out
        }

        #[tokio::test]
        async fn source_bound_snapshot_is_shared_and_isolated() {
            use crate::config::Secret;
            use crate::postgres_table::PostgresSnapshotSource;
            let uri = pg_uri_or_skip!("source_bound_snapshot_is_shared_and_isolated");
            let (setup, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            let table = create_fixture(&setup, "snapshot_isolation").await;
            let source = PostgresSnapshotSource::new(Secret::new(&uri));
            let other = PostgresSnapshotSource::new(Secret::new(&uri));
            let provider = PostgresTable::try_new(&uri, "public", &table, test_schema())
                .await
                .unwrap()
                .with_snapshot_source(source.clone());
            let snapshot = source.snapshot().await.unwrap();
            assert!(provider
                .with_query_snapshot(&other.snapshot().await.unwrap())
                .is_none());
            let first = provider.with_query_snapshot(&snapshot).unwrap();
            let second = provider.with_query_snapshot(&snapshot).unwrap();
            setup
                .execute(&format!("INSERT INTO {table} VALUES (999, 'new')"), &[])
                .await
                .unwrap();
            let ctx = SessionContext::new();
            ctx.register_table("a", Arc::new(first)).unwrap();
            ctx.register_table("b", Arc::new(second)).unwrap();
            ctx.register_table("fresh", Arc::new(provider)).unwrap();
            let old = ctx
                .sql("SELECT count(*) FROM a JOIN b ON a.user_id = b.user_id")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(collect_i64(&old, 0), vec![Some(3)]);
            let fresh = ctx
                .sql("SELECT count(*) FROM fresh")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(collect_i64(&fresh, 0), vec![Some(4)]);
            drop(ctx);
            drop(snapshot);
            drop_table(&setup, &table).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn integration_filter_user_id_eq() {
            let uri = pg_uri_or_skip!("integration_filter_user_id_eq");
            let (setup, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            let table = create_fixture(&setup, "filter_eq").await;

            // `user_id = 42` is pushed down as an exact SQL predicate.
            let batches = scan_via_datafusion(
                &uri,
                &table,
                "SELECT extra_info FROM pg_table WHERE user_id = 42",
            )
            .await;
            assert_eq!(
                collect_str(&batches, 0),
                vec![Some("answer to everything".to_string())]
            );
            drop_table(&setup, &table).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn integration_filter_is_null() {
            let uri = pg_uri_or_skip!("integration_filter_is_null");
            let (setup, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            let table = create_fixture(&setup, "filter_null").await;

            // `extra_info IS NULL` is pushed down; only user_id 100 has a NULL.
            let batches = scan_via_datafusion(
                &uri,
                &table,
                "SELECT user_id FROM pg_table WHERE extra_info IS NULL",
            )
            .await;
            assert_eq!(collect_i64(&batches, 0), vec![Some(100)]);
            drop_table(&setup, &table).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn integration_text_ordering_refiltered_above_scan() {
            let uri = pg_uri_or_skip!("integration_text_ordering_refiltered_above_scan");
            let (setup, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            let table = create_fixture(&setup, "text_ordering").await;

            // `extra_info > 'a'` is NOT pushed down (string ordering is unsupported),
            // so DataFusion re-applies it above the scan. Results must still be
            // correct: 'answer to everything' and 'lucky number' match, NULL does
            // not, so user_ids 7 and 42 remain (100 is excluded).
            let batches = scan_via_datafusion(
                &uri,
                &table,
                "SELECT user_id FROM pg_table WHERE extra_info > 'a' ORDER BY user_id",
            )
            .await;
            assert_eq!(collect_i64(&batches, 0), vec![Some(7), Some(42)]);
            drop_table(&setup, &table).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn integration_count_with_filter() {
            let uri = pg_uri_or_skip!("integration_count_with_filter");
            let (setup, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            let table = create_fixture(&setup, "count_filter").await;

            // `user_id > 7` matches 42 and 100 -> COUNT(*) = 2.
            let batches = scan_via_datafusion(
                &uri,
                &table,
                "SELECT COUNT(*) FROM pg_table WHERE user_id > 7",
            )
            .await;
            assert_eq!(collect_i64(&batches, 0), vec![Some(2)]);
            drop_table(&setup, &table).await;
        }
    }
}
