// src/datafusion_engine.rs
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::TableReference;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use futures::TryStreamExt;

use datafusion::catalog::view::ViewTable;
use datafusion::dataframe::DataFrame;
use igloo_ontology::{OntologyGraph, OntologySpec, Sensitivity};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use tokio_postgres::{Client, NoTls};

use crate::cache_layer::TableDependency;
use crate::catalog::{self, SourceTables, TableSchema};
use crate::config::{validate_source_names, Config, PostgresSource};
use crate::errors::{IglooError, Result};
use crate::iceberg_source::IcebergSnapshotTable;
use crate::postgres_table::{PostgresSnapshotSource, PostgresTable};

/// Name of the Parquet-backed table in the default catalog.
const ICEBERG_TABLE: &str = igloo_storage::LEGACY_TABLE;
/// The legacy table name the demo binary and pre-F1.3 integration tests
/// query. When a `my_pg_table` is discovered it is additionally registered
/// under this alias for backward compatibility.
const LEGACY_ALIAS: &str = "pg_table";
/// The upstream table name the legacy alias points at.
const LEGACY_SOURCE_TABLE: &str = "my_pg_table";

pub struct DataFusionEngine {
    pub ctx: SessionContext,
}

pub struct ReadQuery {
    pub plan: LogicalPlan,
    pub cache_key: Option<String>,
    pub cache_dependencies: Option<std::collections::HashSet<TableDependency>>,
}

impl DataFusionEngine {
    /// Install a validated ontology after its backing sources have been registered.
    pub async fn install_ontology_file(&self, path: &Path) -> Result<()> {
        let wrap = |source: IglooError| IglooError::OntologyFile {
            path: path.to_path_buf(),
            source: Box::new(source),
        };
        let input = std::fs::read_to_string(path).map_err(|e| wrap(e.into()))?;
        self.install_ontology(&input).await.map_err(wrap)
    }

    pub fn ontology(&self) -> Option<Arc<OntologyGraph>> {
        self.ctx.state().config().get_extension::<OntologyGraph>()
    }

    pub async fn ontology_object(&self, name: &str) -> Result<DataFrame> {
        let graph = self
            .ontology()
            .ok_or_else(|| ontology_error("no ontology installed".into()))?;
        if !graph.spec().objects.contains_key(name) {
            return Err(ontology_error(format!("unknown ontology object {name:?}")));
        }
        Ok(self
            .ctx
            .table(TableReference::partial(
                "ontology",
                name.to_ascii_lowercase(),
            ))
            .await?)
    }

    pub async fn install_ontology(&self, input: &str) -> Result<()> {
        let graph = Arc::new(OntologyGraph::new(OntologySpec::from_toml(input)?)?);
        let state = self.ctx.state();
        let default_catalog = state.config_options().catalog.default_catalog.clone();
        let catalog = self
            .ctx
            .catalog(&default_catalog)
            .ok_or_else(|| ontology_error("default catalog is missing".into()))?;
        if self.ctx.catalog("ontology").is_some()
            || catalog.schema("ontology").is_some()
            || self.ontology().is_some()
        {
            return Err(ontology_error(
                "ontology catalog or schema already exists".into(),
            ));
        }
        let schema = Arc::new(MemorySchemaProvider::new());
        let mut schemas = HashMap::new();
        let mut names = std::collections::HashSet::new();
        for (name, object) in &graph.spec().objects {
            let normalized = name.to_ascii_lowercase();
            if !names.insert(normalized.clone()) {
                return Err(ontology_error(format!(
                    "ontology object name collision: {name}"
                )));
            }
            let reference = TableReference::parse_str(&object.table);
            if !matches!(reference, TableReference::Full { .. }) {
                return Err(ontology_error(format!("object {name}: table must be source.schema.table (quote identifiers containing dots)")));
            }
            let provider = self
                .ctx
                .table_provider(reference.clone())
                .await
                .map_err(|e| {
                    ontology_error(format!(
                        "object {name}: backing table {:?}: {e}",
                        object.table
                    ))
                })?;
            let provider: Arc<dyn TableProvider> = if provider.as_ref().is::<PostgresTable>() {
                Arc::new(catalog::OntologySource(provider))
            } else {
                provider
            };
            let source = datafusion::datasource::provider_as_source(provider);
            let plan = datafusion::logical_expr::LogicalPlanBuilder::scan(reference, source, None)?
                .build()?;
            let df = DataFrame::new(self.ctx.state(), plan);
            let mut exprs = Vec::new();
            for (property, spec) in &object.properties {
                let expr = if let Some(column) = &spec.column {
                    // Column::new_unqualified keeps dots and punctuation as part of the identifier.
                    df.schema()
                        .field_with_unqualified_name(column)
                        .map_err(|e| {
                            ontology_error(format!("object {name}, property {property}: {e}"))
                        })?;
                    Expr::Column(datafusion::common::Column::new_unqualified(column))
                } else if let Some(expr) = &spec.expr {
                    df.parse_sql_expr(expr).map_err(|e| {
                        ontology_error(format!("object {name}, property {property}: {e}"))
                    })?
                } else {
                    return Err(ontology_error(format!(
                        "object {name}: property {property} has no expression"
                    )));
                };
                let mut metadata = HashMap::new();
                if let Some(concept) = &spec.concept {
                    metadata.insert("igloo.ontology.concept".to_string(), concept.clone());
                }
                if let Some(unit) = &spec.unit {
                    metadata.insert("igloo.ontology.unit".to_string(), unit.clone());
                }
                metadata.insert(
                    "igloo.ontology.sensitivity".to_string(),
                    match spec.sensitivity {
                        Sensitivity::Public => "public",
                        Sensitivity::Internal => "internal",
                        Sensitivity::Pii => "pii",
                    }
                    .to_string(),
                );
                exprs.push(expr.alias_with_metadata(property, Some(metadata.into())));
            }
            let projected = df
                .select(exprs)
                .map_err(|e| ontology_error(format!("object {name}: invalid properties: {e}")))?;
            let plan = projected.into_unoptimized_plan();
            schemas.insert(name.clone(), plan.schema().inner().clone());
            let provider = Arc::new(catalog::OntologyView(ViewTable::new(plan, None)));
            schema.register_table(normalized.clone(), provider.clone())?;
            if normalized != *name {
                schema.register_table(name.clone(), provider)?;
            }
        }
        for (name, link) in &graph.spec().links {
            for key in &link.join_keys {
                let from = schemas
                    .get(&link.from)
                    .and_then(|s| s.field_with_name(&key.from).ok());
                let to = schemas
                    .get(&link.to)
                    .and_then(|s| s.field_with_name(&key.to).ok());
                if let (Some(from), Some(to)) = (from, to) {
                    if datafusion::logical_expr::binary::comparison_coercion(
                        from.data_type(),
                        to.data_type(),
                    )
                    .is_none()
                    {
                        return Err(ontology_error(format!(
                            "link {name}: incompatible join key types"
                        )));
                    }
                } else {
                    return Err(ontology_error(format!("link {name}: missing join key")));
                }
            }
        }
        let ontology_catalog = Arc::new(MemoryCatalogProvider::new());
        ontology_catalog.register_schema("public", schema.clone())?;
        // Serialize publication with other installations; preparation above does not hold a lock.
        let state_ref = self.ctx.state_ref();
        let mut state = state_ref.write();
        let catalog = state
            .catalog_list()
            .catalog(&default_catalog)
            .ok_or_else(|| ontology_error("default catalog is missing".into()))?;
        if state.catalog_list().catalog("ontology").is_some()
            || catalog.schema("ontology").is_some()
            || state.config().get_extension::<OntologyGraph>().is_some()
        {
            return Err(ontology_error(
                "ontology catalog or schema already exists".into(),
            ));
        }
        if state.udf("is_a").is_ok() {
            return Err(ontology_error("function is_a already exists".into()));
        }
        catalog.register_schema("ontology", schema)?;
        state
            .catalog_list()
            .register_catalog("ontology".into(), ontology_catalog);
        state.register_udf(Arc::new(crate::ontology_rewrite::placeholder()))?;
        state.add_analyzer_rule(Arc::new(crate::ontology_rewrite::TaxonomyExpandRule(
            graph.clone(),
        )));
        state.config_mut().set_extension(graph);
        Ok(())
    }
    /// All configured connector families share the same DataFusion catalog and
    /// agent/pgwire interfaces. Legacy constructors below remain available.
    pub async fn from_config(config: &Config) -> Result<Self> {
        Ok(Self::from_config_with_disk_cache(config).await?.0)
    }

    pub async fn from_config_with_disk_cache(
        config: &Config,
    ) -> Result<(Self, Option<Arc<crate::disk_cache::DiskRangeCache>>)> {
        validate_source_names(&config.postgres_sources)?;
        let cache = if let Some(settings) = &config.parquet_cache {
            let settings = settings.clone();
            match tokio::task::spawn_blocking(move || {
                crate::disk_cache::DiskRangeCache::open(&settings.directory, settings.max_bytes)
            })
            .await
            {
                Ok(Ok(cache)) => Some(Arc::new(cache)),
                Ok(Err(error)) => {
                    log::warn!("Local Parquet range cache unavailable ({:?})", error.kind());
                    None
                }
                Err(_) => {
                    log::warn!("Local Parquet range cache initialization did not complete");
                    None
                }
            }
        } else {
            None
        };
        let ctx = Self::new_context_with_cache(cache.clone())?;
        if let Some(path) = &config.parquet_path {
            Self::register_iceberg_table(&ctx, path)?;
        }
        Self::register_postgres_sources(&ctx, &config.postgres_sources, true).await?;
        crate::adbc_source::register(&ctx, &config.adbc_sources).await?;
        for source in &config.flight_sql_sources {
            let read_pem = |path: &Option<std::path::PathBuf>| -> Result<Option<Vec<u8>>> {
                path.as_ref()
                    .map(|p| {
                        std::fs::read(p).map_err(|_| {
                            IglooError::Config(
                                "Flight SQL TLS credential file could not be read".into(),
                            )
                        })
                    })
                    .transpose()
            };
            let tls = if source.endpoint.starts_with("https://") {
                Some(igloo_flight_client::FlightSqlTlsSettings {
                    ca_pem: read_pem(&source.tls_ca_file)?,
                    client_cert_pem: read_pem(&source.tls_client_cert_file)?,
                    client_key_pem: read_pem(&source.tls_client_key_file)?,
                    domain_name: source.tls_domain_name.clone(),
                })
            } else if source.tls_ca_file.is_some()
                || source.tls_client_cert_file.is_some()
                || source.tls_client_key_file.is_some()
                || source.tls_domain_name.is_some()
            {
                return Err(IglooError::Config(
                    "Flight SQL TLS settings require an https endpoint".into(),
                ));
            } else {
                None
            };
            let settings = igloo_flight_client::FlightSqlSourceSettings {
                name: source.name.clone(),
                endpoint: source.endpoint.clone(),
                bearer_token: std::env::var(format!(
                    "IGLOO_FLIGHT_{}_TOKEN",
                    source.name.to_ascii_uppercase()
                ))
                .ok(),
                tls,
                dialect: igloo_adbc::pushdown::SqlDialect::Ansi,
            };
            igloo_flight_client::register_source(&ctx, settings).await?;
        }
        for source in &config.parquet_sources {
            if ctx.catalog(&source.name).is_some() {
                return Err(IglooError::Config(format!(
                    "catalog {:?} already exists",
                    source.name
                )));
            }
            let catalog = Arc::new(MemoryCatalogProvider::new());
            let schema = Arc::new(MemorySchemaProvider::new());
            for table in &source.tables {
                let url = ListingTableUrl::parse(&table.path)?;
                let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
                    .with_file_extension(".parquet");
                let arrow_schema = options.infer_schema(&ctx.state(), &url).await?;
                let config = ListingTableConfig::new(url)
                    .with_listing_options(options)
                    .with_schema(arrow_schema);
                schema
                    .register_table(table.name.clone(), Arc::new(ListingTable::try_new(config)?))?;
            }
            catalog.register_schema("public", schema)?;
            ctx.register_catalog(source.name.clone(), catalog);
        }
        crate::iceberg_source::register(&ctx, &config.iceberg_sources).await?;
        let engine = Self { ctx };
        if let Some(path) = &config.ontology_path {
            engine.install_ontology_file(path).await?;
        }
        Ok((engine, cache))
    }

    /// Builds the engine, registering the Parquet-backed `iceberg` table and
    /// every PostgreSQL base table discovered in each configured source.
    /// Filter pushdown to PostgreSQL is enabled.
    pub async fn new(parquet_path: &str, sources: &[PostgresSource]) -> Result<Self> {
        Self::new_with_pushdown(parquet_path, sources, true).await
    }

    /// Like [`Self::new`] but lets the caller disable filter pushdown on the
    /// registered PostgreSQL tables. With `filter_pushdown = false`, every
    /// predicate is applied by DataFusion locally rather than translated to a
    /// SQL `WHERE`. This exists so tests can differentially compare pushed vs.
    /// unpushed execution and assert identical results.
    pub async fn new_with_pushdown(
        parquet_path: &str,
        sources: &[PostgresSource],
        filter_pushdown: bool,
    ) -> Result<Self> {
        validate_source_names(sources)?;
        let ctx = Self::new_context()?;
        Self::register_iceberg_table(&ctx, parquet_path)?;
        Self::register_postgres_sources(&ctx, sources, filter_pushdown).await?;
        log::info!(
            "DataFusion context initialized with the Iceberg table and {} PostgreSQL source(s).",
            sources.len()
        );
        Ok(Self { ctx })
    }

    /// Creates an empty engine configured with `information_schema` and time-series UDFs.
    pub fn empty() -> Result<Self> {
        Ok(Self {
            ctx: Self::new_context()?,
        })
    }

    /// Registers every live table in `tables` into this engine's `SessionContext`.
    pub fn register_live_tables(&self, tables: &igloo_storage::LiveTableSet) -> Result<()> {
        tables.register_into(&self.ctx)?;
        Ok(())
    }

    fn new_context() -> Result<SessionContext> {
        Self::new_context_with_cache(None)
    }

    fn new_context_with_cache(
        cache: Option<Arc<crate::disk_cache::DiskRangeCache>>,
    ) -> Result<SessionContext> {
        // Enable DataFusion's information_schema so BI tools (and tests) can
        // run `SHOW TABLES` / query `information_schema` against Igloo.
        let config = SessionConfig::new().with_information_schema(true);
        // Igloo invalidates results after CDC events. Re-list the directory on
        // the next scan so newly added or removed Parquet files are visible.
        let runtime = RuntimeEnvBuilder::new()
            .with_object_list_cache_limit(0)
            .build_arc()?;
        if let Some(cache) = cache {
            if let Ok(url) = url::Url::parse("file:///") {
                runtime.register_object_store(&url, cache);
            }
        }
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        crate::time_series::register(&ctx);
        Ok(ctx)
    }

    /// Registers the Parquet files backing the Iceberg table as `iceberg`.
    fn register_iceberg_table(ctx: &SessionContext, parquet_path: &str) -> Result<()> {
        igloo_storage::register_legacy_parquet(ctx, parquet_path)?;
        Ok(())
    }

    /// Introspects every configured PostgreSQL source and registers its
    /// tables twice over:
    ///
    /// * canonically, in a DataFusion catalog named after the source, so
    ///   `<source>.<schema>.<table>` always resolves — this is the name BI
    ///   tools see and the only one guaranteed unique; and
    /// * as an unqualified alias in the default catalog (`orders`), so short
    ///   names stay ergonomic. Collisions across sources and schemas are
    ///   broken deterministically by [`catalog::resolve_aliases`].
    ///
    /// The first discovered `my_pg_table` additionally keeps the legacy
    /// `pg_table` alias. If a source yields no tables the engine
    /// still starts (with a warning) — the Parquet source may be all that's
    /// needed.
    async fn register_postgres_sources(
        ctx: &SessionContext,
        sources: &[PostgresSource],
        filter_pushdown: bool,
    ) -> Result<()> {
        let mut discovered: Vec<SourceTables> = Vec::with_capacity(sources.len());
        // One shared connection per source drives its introspection and all
        // of its scans.
        let mut clients: HashMap<&str, (Arc<Client>, Arc<PostgresSnapshotSource>)> = HashMap::new();

        for source in sources {
            let client = Self::connect(source).await?;
            let tables =
                catalog::introspect_tables(&client, &source.schemas, source.tables.as_deref())
                    .await?;
            if tables.is_empty() {
                log::warn!(
                    "source {:?}: no PostgreSQL base tables found in schemas {:?}; \
                     registering none",
                    source.name,
                    source.schemas
                );
            }
            clients.insert(
                source.name.as_str(),
                (client, PostgresSnapshotSource::new(source.uri.clone())),
            );
            discovered.push(SourceTables {
                source: source.name.clone(),
                tables,
            });
        }

        // Canonical <source>.<schema>.<table> registration, one catalog per
        // source. Providers are shared (Arc) with the alias registration
        // below so both names hit the same connection and counters.
        let mut providers: HashMap<(&str, &str, &str), Arc<dyn TableProvider>> = HashMap::new();
        let mut legacy_registered = false;
        for source in &discovered {
            let (client, snapshot_source) = clients
                .get(source.source.as_str())
                .ok_or_else(|| IglooError::Config("missing registered source client".into()))?;
            let catalog_provider = Arc::new(MemoryCatalogProvider::new());
            for table in &source.tables {
                let provider = Self::table_provider(
                    client.clone(),
                    table,
                    filter_pushdown,
                    &source.source,
                    snapshot_source.clone(),
                );
                Self::schema_provider(&catalog_provider, &table.schema)?
                    .register_table(table.name.clone(), provider.clone())?;
                if !legacy_registered && table.name == LEGACY_SOURCE_TABLE {
                    ctx.register_table(LEGACY_ALIAS, provider.clone())?;
                    legacy_registered = true;
                    log::info!(
                        "registered legacy alias {:?} -> {}.{}.{} (deprecated; \
                         prefer the qualified table name)",
                        LEGACY_ALIAS,
                        source.source,
                        table.schema,
                        table.name
                    );
                }
                providers.insert((&source.source, &table.schema, &table.name), provider);
                log::info!(
                    "registered PostgreSQL table {}.{}.{} ({} column(s))",
                    source.source,
                    table.schema,
                    table.name,
                    table.fields.len()
                );
            }
            ctx.register_catalog(source.source.clone(), catalog_provider);
        }

        // Unqualified aliases in the default catalog. `iceberg` and the
        // legacy alias are reserved so an upstream table of the same name
        // cannot clash with them.
        for alias in catalog::resolve_aliases(&discovered, &[ICEBERG_TABLE, LEGACY_ALIAS]) {
            let provider = providers
                .get(&(
                    alias.source,
                    alias.table.schema.as_str(),
                    alias.table.name.as_str(),
                ))
                .ok_or_else(|| IglooError::Config("missing registered source provider".into()))?
                .clone();
            ctx.register_table(TableReference::bare(alias.alias.as_str()), provider)?;
            log::debug!(
                "aliased {}.{}.{} as {:?}",
                alias.source,
                alias.table.schema,
                alias.table.name,
                alias.alias
            );
        }
        Ok(())
    }

    /// Opens the connection for one source, driving its connection task in
    /// the background for the client's lifetime.
    async fn connect(source: &PostgresSource) -> Result<Arc<Client>> {
        let (client, connection) = tokio_postgres::connect(source.uri.expose(), NoTls)
            .await
            .map_err(IglooError::Postgres)?;
        let name = source.name.clone();
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                // The URI (and any credentials in it) is never logged.
                log::error!("PostgreSQL connection error on source {name:?}: {e}");
            }
        });
        Ok(Arc::new(client))
    }

    /// Builds the table provider for one introspected table.
    fn table_provider(
        client: Arc<Client>,
        table: &TableSchema,
        filter_pushdown: bool,
        source: &str,
        snapshot_source: Arc<PostgresSnapshotSource>,
    ) -> Arc<dyn TableProvider> {
        let arrow_schema = Arc::new(ArrowSchema::new(table.fields.clone()));
        Arc::new(
            PostgresTable::from_client(client, &table.schema, &table.name, arrow_schema)
                .with_snapshot_source(snapshot_source)
                .with_filter_pushdown(filter_pushdown)
                .with_cache_identity(format!("{}.{}.{}", source, table.schema, table.name)),
        )
    }

    /// Returns the catalog's schema provider for `name`, creating it on first
    /// use so each PostgreSQL schema becomes a DataFusion schema.
    fn schema_provider(
        catalog: &MemoryCatalogProvider,
        name: &str,
    ) -> Result<Arc<dyn SchemaProvider>> {
        if let Some(existing) = catalog.schema(name) {
            return Ok(existing);
        }
        let schema = Arc::new(MemorySchemaProvider::new());
        catalog.register_schema(name, schema.clone())?;
        Ok(schema)
    }

    pub async fn query(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        let df = self.ctx.sql(sql).await?;
        let results = df.collect().await?;
        log::debug!(
            "Query executed successfully. Number of batches: {}",
            results.len()
        );
        Ok(results)
    }

    /// Like [`Self::query`] but binds prepared-statement parameters first.
    ///
    /// `params[i]` replaces placeholder `$i + 1`. DataFusion infers each
    /// placeholder's type from the query context during planning (e.g.
    /// `WHERE id = $1` against an Int64 column infers Int64); the bound
    /// values are type-checked when substituted, so a mismatch surfaces as
    /// a planning error rather than wrong data. An empty `params` is
    /// equivalent to [`Self::query`].
    pub async fn query_with_params(
        &self,
        sql: &str,
        params: Vec<ScalarValue>,
    ) -> Result<Vec<RecordBatch>> {
        let df = self.ctx.sql(sql).await?;
        let df = if params.is_empty() {
            df
        } else {
            df.with_param_values(params)?
        };
        let results = df.collect().await?;
        log::debug!(
            "Query executed successfully. Number of batches: {}",
            results.len()
        );
        Ok(results)
    }

    /// Plans a statement without executing it and reports the metadata a
    /// client needs to prepare it: the output schema and the inferred type
    /// of every numbered placeholder (`$1`, `$2`, ...) in ordinal order.
    ///
    /// Types that DataFusion could not infer from context are `None`; the
    /// caller may then treat the parameter as text. Planning errors (bad
    /// SQL, unknown tables) propagate so callers can reject statements at
    /// prepare time.
    pub async fn describe_query(&self, sql: &str) -> Result<QueryDescription> {
        let plan = self.ctx.state().create_logical_plan(sql).await?;
        Self::describe_plan(&plan)
    }

    /// The wire server shares this context across connections. Reject statements
    /// that can change it or write to a data source before executing anything.
    pub async fn plan_read_query(&self, sql: &str) -> Result<ReadQuery> {
        let state = self.ctx.state();
        let statement = state.sql_to_statement(sql, &state.config_options().sql_parser.dialect)?;
        let query_key = match &statement {
            Statement::Statement(stmt) if matches!(stmt.as_ref(), SqlStatement::Query(_)) => {
                Some(stmt.to_string())
            }
            _ => None,
        };
        let plan = state.statement_to_plan(statement).await?;
        SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false)
            .verify_plan(&plan)?;
        let cache_key = match query_key {
            Some(key) if is_cacheable_plan(&plan)? => Some(key),
            _ => None,
        };
        let mut dependencies = std::collections::HashSet::new();
        let mut dependencies_known = true;
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let mut snapshot_id = None;
                if let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source) {
                    snapshot_id = provider
                        .as_ref()
                        .downcast_ref::<IcebergSnapshotTable>()
                        .and_then(IcebergSnapshotTable::snapshot_id);
                    if let Some(postgres) = provider
                        .as_ref()
                        .downcast_ref::<crate::postgres_table::PostgresTable>()
                    {
                        if let Some(identity) = postgres.cache_identity() {
                            if identity.split('.').count() == 3
                                && identity.split('.').all(|part| {
                                    !part.is_empty()
                                        && part
                                            .chars()
                                            .all(|c| c.is_ascii_alphanumeric() || c == '_')
                                })
                            {
                                dependencies.insert(TableDependency {
                                    table: identity.to_owned(),
                                    snapshot_id: None,
                                });
                            } else {
                                dependencies_known = false;
                            }
                        } else {
                            dependencies_known = false;
                        }
                        return Ok(TreeNodeRecursion::Continue);
                    }
                }
                let resolved = scan.table_name.clone().resolve(
                    &state.config_options().catalog.default_catalog,
                    &state.config_options().catalog.default_schema,
                );
                let safe = [&resolved.catalog, &resolved.schema, &resolved.table]
                    .iter()
                    .all(|part| {
                        !part.is_empty()
                            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    });
                if safe {
                    dependencies.insert(TableDependency {
                        table: resolved.to_string(),
                        snapshot_id,
                    });
                } else {
                    dependencies_known = false;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(ReadQuery {
            plan,
            cache_key,
            cache_dependencies: dependencies_known.then_some(dependencies),
        })
    }

    pub fn describe_plan(plan: &LogicalPlan) -> Result<QueryDescription> {
        Ok(QueryDescription {
            schema: plan.schema().inner().clone(),
            param_types: Self::parameter_types(plan)?,
        })
    }

    pub fn parameter_types(plan: &LogicalPlan) -> Result<Vec<Option<DataType>>> {
        // Inferred types omit untyped placeholders, so collect names as well.
        ordered_param_types(plan.get_parameter_names()?, plan.get_parameter_types()?)
    }

    /// Execute a PostgreSQL-only read using one dedicated snapshot per configured source.
    /// Unsupported or wrapped providers are rejected rather than read without a snapshot.
    /// Snapshots from distinct sources are independent and are not globally coordinated.
    pub async fn execute_postgres_snapshot_read_query(
        &self,
        plan: LogicalPlan,
        params: Vec<ScalarValue>,
    ) -> Result<Vec<RecordBatch>> {
        SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false)
            .verify_plan(&plan)?;
        let mut sources = HashMap::new();
        plan.apply_with_subqueries(|node| {
            if matches!(node, LogicalPlan::Extension(_)) {
                return Err(DataFusionError::Plan(
                    "snapshot reads do not support plan extensions".into(),
                ));
            }
            if let LogicalPlan::TableScan(scan) = node {
                let provider = datafusion::datasource::source_as_provider(&scan.source)?;
                let table = provider
                    .as_ref()
                    .downcast_ref::<PostgresTable>()
                    .ok_or_else(|| {
                        DataFusionError::Plan(
                            "snapshot reads require unwrapped PostgreSQL tables".into(),
                        )
                    })?;
                let source = table.snapshot_source().ok_or_else(|| {
                    DataFusionError::Plan(
                        "PostgreSQL table has no configured snapshot source".into(),
                    )
                })?;
                sources.insert(Arc::as_ptr(source) as usize, source.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if sources.is_empty() {
            return Err(DataFusionError::Plan(
                "snapshot reads require at least one PostgreSQL table".into(),
            )
            .into());
        }
        let mut snapshots = HashMap::new();
        for (key, source) in sources {
            snapshots.insert(key, source.snapshot().await?);
        }
        let plan = plan
            .transform_up_with_subqueries(|node| {
                if let LogicalPlan::TableScan(mut scan) = node {
                    let provider = datafusion::datasource::source_as_provider(&scan.source)?;
                    let table = provider
                        .as_ref()
                        .downcast_ref::<PostgresTable>()
                        .ok_or_else(|| {
                            DataFusionError::Plan(
                                "snapshot reads require unwrapped PostgreSQL tables".into(),
                            )
                        })?;
                    let source = table
                        .snapshot_source()
                        .ok_or_else(|| DataFusionError::Plan("missing snapshot source".into()))?;
                    let snapshot = snapshots
                        .get(&(Arc::as_ptr(source) as usize))
                        .ok_or_else(|| DataFusionError::Plan("missing query snapshot".into()))?;
                    let bound = table
                        .with_query_snapshot(snapshot)
                        .ok_or_else(|| DataFusionError::Plan("snapshot source mismatch".into()))?;
                    scan.source = datafusion::datasource::provider_as_source(Arc::new(bound));
                    Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
                } else {
                    Ok(Transformed::no(node))
                }
            })?
            .data;
        self.execute_read_query(plan, params).await
    }

    pub async fn execute_read_query(
        &self,
        plan: LogicalPlan,
        params: Vec<ScalarValue>,
    ) -> Result<Vec<RecordBatch>> {
        let df = self.ctx.execute_logical_plan(plan).await?;
        let df = if params.is_empty() {
            df
        } else {
            df.with_param_values(params)?
        };
        let stream = df.execute_stream().await?;
        let schema = stream.schema();
        let mut batches: Vec<_> = stream.try_collect().await?;
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(schema));
        }
        Ok(batches)
    }
}

fn ontology_error(message: String) -> IglooError {
    IglooError::Ontology(igloo_ontology::OntologyError::Invalid(message))
}

fn is_cacheable_plan(plan: &LogicalPlan) -> Result<bool> {
    let mut cacheable = true;
    plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::TableScan(scan) if datafusion::datasource::source_as_provider(&scan.source).is_ok_and(|provider| provider.as_ref().is::<catalog::OntologyView>()))
            || matches!(node, LogicalPlan::Extension(_))
            || matches!(node, LogicalPlan::TableScan(scan) if scan.source.get_logical_plan().is_some())
        {
            // A provider or extension can hide expressions from this plan.
            cacheable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                let immutable = match expr {
                    Expr::ScalarFunction(fun) => fun.func.signature().volatility == Volatility::Immutable,
                    Expr::HigherOrderFunction(fun) => fun.func.signature().volatility == Volatility::Immutable,
                    Expr::AggregateFunction(fun) => fun.func.signature().volatility == Volatility::Immutable,
                    Expr::WindowFunction(fun) => fun.fun.signature().volatility == Volatility::Immutable,
                    Expr::Placeholder(_) | Expr::ScalarVariable(_, _) => false,
                    _ => true,
                };
                if immutable {
                    Ok(TreeNodeRecursion::Continue)
                } else {
                    cacheable = false;
                    Ok(TreeNodeRecursion::Stop)
                }
            })
        })
    })?;
    Ok(cacheable)
}

/// Metadata for a prepared statement, as returned by
/// [`DataFusionEngine::describe_query`].
#[derive(Debug, Clone)]
pub struct QueryDescription {
    /// The statement's output schema (column names, types, nullability).
    pub schema: SchemaRef,
    /// Inferred Arrow type of each numbered placeholder, ordinal order:
    /// entry `i` describes `$i + 1`. `None` where inference had no context
    /// (the caller may then decode the value as text).
    pub param_types: Vec<Option<DataType>>,
}

/// Flattens DataFusion's placeholder information (`"$1"`, `"$2"`, ...) into an
/// ordinal vector of inferred types, sized to the highest-numbered
/// placeholder. Placeholders DataFusion could not type (or missing indices)
/// become `None`. Keys that are not plain numbers — named parameters never
/// sent over the pgwire protocol — are ignored.
fn ordered_param_types(
    placeholder_ids: std::collections::HashSet<String>,
    param_types: HashMap<String, Option<DataType>>,
) -> Result<Vec<Option<DataType>>> {
    let index_of = |id: &str| {
        id.strip_prefix('$')
            .and_then(|num| num.parse::<usize>().ok())
    };
    let mut count = 0;
    for id in placeholder_ids.iter().chain(param_types.keys()) {
        let Some(number) = id.strip_prefix('$') else {
            continue;
        };
        if !number.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let index = index_of(id)
            .filter(|index| (1..=usize::from(u16::MAX)).contains(index))
            .ok_or_else(|| DataFusionError::Plan(format!("Parameter index out of range: {id}")))?;
        count = count.max(index);
    }
    let mut out: Vec<Option<DataType>> = vec![None; count];
    for (id, dt) in param_types {
        if let Some(idx) = index_of(&id) {
            if idx >= 1 && idx <= count {
                out[idx - 1] = dt;
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{ordered_param_types, DataFusionEngine};
    use crate::config::PostgresSource;
    use crate::errors::IglooError;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::SessionContext;
    use datafusion::scalar::ScalarValue;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn write_test_parquet(dir: &std::path::Path) {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("user_id", DataType::Int64, false),
            Field::new("data", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![42, 7])),
                Arc::new(StringArray::from(vec![Some("hello"), Some("world")])),
            ],
        )
        .unwrap();

        let file = std::fs::File::create(dir.join("data.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[tokio::test]
    async fn direct_engine_construction_rejects_conflicting_catalog_names() {
        let source = |name| PostgresSource::new(name, "unused", vec!["public".to_string()]);
        for sources in [vec![source("datafusion")], vec![source("pg"), source("pg")]] {
            assert!(matches!(
                DataFusionEngine::new("./dummy_iceberg_cdc/", &sources).await,
                Err(IglooError::Config(_))
            ));
        }
    }

    #[tokio::test]
    async fn parquet_scan_observes_files_added_after_the_first_query() {
        let dir =
            std::env::temp_dir().join(format!("igloo_df_test_refresh_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write_test_parquet(&dir);
        let engine = DataFusionEngine::new(dir.to_str().unwrap(), &[])
            .await
            .unwrap();

        let first = engine.query("SELECT * FROM iceberg").await.unwrap();
        assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        std::fs::copy(dir.join("data.parquet"), dir.join("additional.parquet")).unwrap();
        let second = engine.query("SELECT * FROM iceberg").await.unwrap();
        assert_eq!(second.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn iceberg_table_is_queryable_from_parquet() {
        let dir = std::env::temp_dir().join(format!("igloo_df_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write_test_parquet(&dir);

        let ctx = SessionContext::new();
        DataFusionEngine::register_iceberg_table(&ctx, dir.to_str().unwrap()).unwrap();

        let batches = ctx
            .sql("SELECT data FROM iceberg WHERE user_id = 42")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "hello");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn iceberg_scan_empty_dir_returns_zero_rows() {
        // Mirrors the shipped demo condition where dummy_iceberg_cdc/ contains
        // no .parquet files: DataFusion returns zero rows rather than erroring.
        let dir = std::env::temp_dir().join(format!("igloo_df_test_empty_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ctx = SessionContext::new();
        DataFusionEngine::register_iceberg_table(&ctx, dir.to_str().unwrap()).unwrap();

        let batches = ctx
            .sql("SELECT * FROM iceberg")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 0);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn iceberg_projection_selects_second_row() {
        let dir = std::env::temp_dir().join(format!("igloo_df_test_proj_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write_test_parquet(&dir);

        let ctx = SessionContext::new();
        DataFusionEngine::register_iceberg_table(&ctx, dir.to_str().unwrap()).unwrap();

        let batches = ctx
            .sql("SELECT data FROM iceberg WHERE user_id = 7")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "world");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn parameterized_query_binds_and_infers_types() {
        let dir = std::env::temp_dir().join(format!("igloo_df_test_param_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write_test_parquet(&dir);

        let ctx = SessionContext::new();
        DataFusionEngine::register_iceberg_table(&ctx, dir.to_str().unwrap()).unwrap();
        let engine = DataFusionEngine { ctx };

        // Describe infers the placeholder type from the comparison context.
        let described = engine
            .describe_query("SELECT data FROM iceberg WHERE user_id = $1")
            .await
            .unwrap();
        assert_eq!(described.param_types, vec![Some(DataType::Int64)]);
        assert_eq!(described.schema.fields().len(), 1);
        assert_eq!(described.schema.field(0).name(), "data");

        // Binding the matching value executes correctly.
        let batches = engine
            .query_with_params(
                "SELECT data FROM iceberg WHERE user_id = $1",
                vec![ScalarValue::from(7i64)],
            )
            .await
            .unwrap();
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "world");

        // A second parameter position is bound independently.
        let batches = engine
            .query_with_params(
                "SELECT data FROM iceberg WHERE user_id >= $1 AND user_id < $2",
                vec![ScalarValue::from(7i64), ScalarValue::from(43i64)],
            )
            .await
            .unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 2);

        // Missing parameter values fail with a planning error, not silently.
        let err = engine
            .query_with_params(
                "SELECT data FROM iceberg WHERE user_id = $1 AND data = $2",
                vec![ScalarValue::from(7i64)],
            )
            .await;
        assert!(err.is_err(), "missing $2 must be rejected");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn describe_reports_untyped_placeholder_as_none() {
        // `SELECT $1` has no context to infer from: the parameter stays
        // untyped and the output column carries whatever was bound.
        let ctx = SessionContext::new();
        let engine = DataFusionEngine { ctx };
        let described = engine.describe_query("SELECT $1").await.unwrap();
        assert_eq!(described.param_types.len(), 1);
        assert_eq!(described.param_types[0], None);

        // Any scalar binds fine when no type was inferred.
        let batches = engine
            .query_with_params("SELECT $1", vec![ScalarValue::from("anything")])
            .await
            .unwrap();
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "anything");
    }

    #[tokio::test]
    async fn describes_without_mutating_the_catalog() {
        let engine = DataFusionEngine {
            ctx: SessionContext::new(),
        };
        engine
            .describe_query("CREATE TABLE scratch (n INT)")
            .await
            .unwrap();
        assert!(!engine.ctx.table_exist("scratch").unwrap());
    }

    #[tokio::test]
    async fn wire_plans_are_read_only_and_cache_only_immutable_queries() {
        let engine = DataFusionEngine {
            ctx: SessionContext::new(),
        };
        let a = engine.plan_read_query("select  1;").await.unwrap();
        let b = engine
            .plan_read_query("-- a comment\nSELECT 1")
            .await
            .unwrap();
        assert_eq!(a.cache_key.as_deref(), Some("SELECT 1"));
        assert_eq!(a.cache_key, b.cache_key);

        for sql in [
            "SELECT random()",
            "SELECT now()",
            "SELECT (SELECT now()) AS inner_time",
            "WITH sample AS (SELECT random() AS x) SELECT x FROM sample",
            "SELECT $1",
            "EXPLAIN SELECT 1",
        ] {
            assert!(
                engine
                    .plan_read_query(sql)
                    .await
                    .unwrap()
                    .cache_key
                    .is_none(),
                "{sql}"
            );
        }
        assert!(engine
            .plan_read_query("CREATE TABLE scratch (n INT)")
            .await
            .is_err());
        assert!(engine
            .plan_read_query("SET datafusion.execution.batch_size = 256")
            .await
            .is_err());
    }

    #[test]
    fn ordered_param_types_sorts_and_fills_gaps() {
        let mut map = HashMap::new();
        map.insert("$1".to_string(), Some(DataType::Int64));
        map.insert("$3".to_string(), Some(DataType::Utf8));
        map.insert("$10".to_string(), Some(DataType::Boolean));
        map.insert("named".to_string(), Some(DataType::Int32)); // ignored
        let ids: std::collections::HashSet<String> = ["$1", "$2", "$3", "$10"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let out = ordered_param_types(ids, map).unwrap();
        assert_eq!(out.len(), 10);
        assert_eq!(out[0], Some(DataType::Int64));
        assert_eq!(out[1], None, "gap becomes None");
        assert_eq!(out[2], Some(DataType::Utf8));
        for slot in &out[3..9] {
            assert_eq!(*slot, None);
        }
        assert_eq!(out[9], Some(DataType::Boolean));

        // A placeholder with no inferred type is still counted (None).
        let out = ordered_param_types(
            ["$1"].iter().map(|s| s.to_string()).collect(),
            HashMap::new(),
        )
        .unwrap();
        assert_eq!(out, vec![None]);

        assert!(
            ordered_param_types(std::collections::HashSet::new(), HashMap::new())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn rejects_parameter_ordinals_outside_wire_limit() {
        for id in ["$0", "$65536", "$18446744073709551616"] {
            let result =
                ordered_param_types([id.to_string()].into_iter().collect(), HashMap::new());
            assert!(result.is_err(), "{id}");
        }
        let valid =
            ordered_param_types(["$65535".to_string()].into_iter().collect(), HashMap::new())
                .unwrap();
        assert_eq!(valid.len(), usize::from(u16::MAX));
    }
}
