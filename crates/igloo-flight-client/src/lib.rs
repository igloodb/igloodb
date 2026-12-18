//! Flight SQL source configuration.
//!
//! Tables are discovered from Flight SQL metadata and scanned read-only.

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use igloo_adbc::pushdown::SqlDialect;
use std::fmt;

/// Authentication and transport configuration for a Flight SQL source.
#[derive(Clone)]
pub struct FlightSqlSourceSettings {
    pub name: String,
    pub endpoint: String,
    pub bearer_token: Option<String>,
    pub tls: Option<FlightSqlTlsSettings>,
    pub dialect: SqlDialect,
}

/// PEM-encoded trust roots and optional mutual TLS client identity.
#[derive(Clone, Default)]
pub struct FlightSqlTlsSettings {
    pub ca_pem: Option<Vec<u8>>,
    pub client_cert_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
    pub domain_name: Option<String>,
}

impl fmt::Debug for FlightSqlSourceSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightSqlSourceSettings")
            .field("name", &self.name)
            .field("endpoint", &"[REDACTED]")
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("tls", &self.tls)
            .field("dialect", &self.dialect)
            .finish()
    }
}

impl fmt::Debug for FlightSqlTlsSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightSqlTlsSettings")
            .field("ca_pem", &self.ca_pem.as_ref().map(|_| "[REDACTED]"))
            .field(
                "client_cert_pem",
                &self.client_cert_pem.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "client_key_pem",
                &self.client_key_pem.as_ref().map(|_| "[REDACTED]"),
            )
            .field("domain_name", &self.domain_name)
            .finish()
    }
}

/// Connect to a Flight SQL endpoint without exposing transport errors or credentials.
pub async fn connect(
    settings: &FlightSqlSourceSettings,
) -> Result<arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>> {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
    let error = || {
        DataFusionError::Execution(
            "Flight SQL connection failed; check endpoint and credentials".into(),
        )
    };
    let mut endpoint = Endpoint::from_shared(settings.endpoint.clone()).map_err(|_| error())?;
    if let Some(tls) = &settings.tls {
        let mut config = ClientTlsConfig::new().with_native_roots();
        if let Some(ca) = &tls.ca_pem {
            config = config.ca_certificate(Certificate::from_pem(ca));
        }
        if let Some(domain) = &tls.domain_name {
            config = config.domain_name(domain);
        }
        match (&tls.client_cert_pem, &tls.client_key_pem) {
            (Some(cert), Some(key)) => config = config.identity(Identity::from_pem(cert, key)),
            (None, None) => {}
            _ => {
                return Err(DataFusionError::Execution(
                    "Flight SQL client certificate and key must be provided together".into(),
                ))
            }
        }
        endpoint = endpoint.tls_config(config).map_err(|_| error())?;
    }
    let channel = endpoint.connect().await.map_err(|_| error())?;
    let mut client = arrow_flight::sql::client::FlightSqlServiceClient::new(channel);
    if let Some(token) = &settings.bearer_token {
        client.set_token(token.clone());
    }
    Ok(client)
}

/// Retrieve Flight SQL catalog metadata without exposing server error messages.
pub async fn get_catalogs(
    client: &mut arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>,
) -> Result<arrow_flight::FlightInfo> {
    client
        .get_catalogs()
        .await
        .map_err(|_| DataFusionError::Execution("Flight SQL catalog discovery failed".into()))
}

/// Retrieve Flight SQL table metadata for a catalog/schema request.
pub async fn get_tables(
    client: &mut arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>,
    request: arrow_flight::sql::CommandGetTables,
) -> Result<arrow_flight::FlightInfo> {
    client
        .get_tables(request)
        .await
        .map_err(|_| DataFusionError::Execution("Flight SQL table discovery failed".into()))
}

/// Fetch endpoint tickets in parallel from the configured server.
/// Explicit endpoint locations are rejected until their trust and authentication
/// semantics can be validated rather than silently reading the wrong server.
pub async fn collect_local_endpoints(
    settings: &FlightSqlSourceSettings,
    info: arrow_flight::FlightInfo,
) -> Result<Vec<Vec<arrow::record_batch::RecordBatch>>> {
    use futures::{future::try_join_all, TryStreamExt};
    let mut tasks = Vec::with_capacity(info.endpoint.len());
    for endpoint in info.endpoint {
        if !endpoint.location.is_empty() {
            return Err(DataFusionError::NotImplemented(
                "Flight SQL endpoint locations are not supported".into(),
            ));
        }
        let ticket = endpoint.ticket.ok_or_else(|| {
            DataFusionError::Execution("Flight SQL endpoint has no ticket".into())
        })?;
        let settings = settings.clone();
        tasks.push(async move {
            let mut client = connect(&settings).await?;
            let stream = client.do_get(ticket).await.map_err(|_| {
                DataFusionError::Execution("Flight SQL stream request failed".into())
            })?;
            stream
                .try_collect()
                .await
                .map_err(|_| DataFusionError::Execution("Flight SQL stream failed".into()))
        });
    }
    try_join_all(tasks).await
}

/// Register a Flight SQL source after its metadata has been discovered.
pub async fn register_source(
    ctx: &SessionContext,
    settings: FlightSqlSourceSettings,
) -> Result<()> {
    use arrow::array::{Array, BinaryArray, StringArray};
    use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
    use datafusion::catalog::CatalogProvider;
    use std::sync::Arc;
    if settings.name.is_empty() || ctx.catalog(&settings.name).is_some() {
        return Err(DataFusionError::Plan(
            "Flight SQL source name is empty or already registered".into(),
        ));
    }
    let mut client = connect(&settings).await?;
    let info = get_tables(
        &mut client,
        arrow_flight::sql::CommandGetTables {
            include_schema: true,
            ..Default::default()
        },
    )
    .await?;
    let batches = collect_local_endpoints(&settings, info).await?;
    let catalog = Arc::new(MemoryCatalogProvider::new());
    let mut schema_origins = std::collections::HashMap::new();
    for batch in batches.into_iter().flatten() {
        let strings = |name: &str| -> Result<&StringArray> {
            batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| {
                    DataFusionError::Execution("Invalid Flight SQL table metadata".into())
                })
        };
        let catalogs = strings("catalog_name")?;
        let schemas = strings("db_schema_name")?;
        let tables = strings("table_name")?;
        let table_schemas = batch
            .column_by_name("table_schema")
            .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
            .ok_or_else(|| DataFusionError::Execution("Missing Flight SQL table schema".into()))?;
        for row in 0..batch.num_rows() {
            if tables.is_null(row) || table_schemas.is_null(row) {
                return Err(DataFusionError::Execution(
                    "Null Flight SQL table metadata".into(),
                ));
            }
            let source_catalog = (!catalogs.is_null(row))
                .then(|| catalogs.value(row))
                .filter(|s| !s.is_empty());
            let source_schema = (!schemas.is_null(row))
                .then(|| schemas.value(row))
                .filter(|s| !s.is_empty());
            let table = tables.value(row);
            let schema_key = match (source_catalog, source_schema) {
                (Some(c), Some(s)) => format!("{c}.{s}"),
                (Some(c), None) => c.to_string(),
                (None, Some(s)) => s.to_string(),
                (None, None) => "public".to_string(),
            };
            let origin = (
                source_catalog.map(str::to_string),
                source_schema.map(str::to_string),
            );
            if let Some(previous) = schema_origins.insert(schema_key.clone(), origin.clone()) {
                if previous != origin {
                    return Err(DataFusionError::Execution(
                        "Ambiguous Flight SQL schema names".into(),
                    ));
                }
            }
            let schema_provider = match catalog.schema(&schema_key) {
                Some(existing) => existing,
                None => {
                    let new = Arc::new(MemorySchemaProvider::new());
                    catalog.register_schema(&schema_key, new.clone())?;
                    new
                }
            };
            if schema_provider.table_exist(table) {
                return Err(DataFusionError::Execution(
                    "Duplicate Flight SQL table metadata".into(),
                ));
            }
            let table_schema = arrow::datatypes::Schema::try_from(arrow_flight::IpcMessage(
                table_schemas.value(row).to_vec().into(),
            ))
            .map_err(|_| DataFusionError::Execution("Invalid Flight SQL table schema".into()))?;
            let relation = source_catalog
                .into_iter()
                .chain(source_schema)
                .chain(std::iter::once(table))
                .map(str::to_string)
                .collect();
            schema_provider.register_table(
                table.to_string(),
                Arc::new(FlightSqlTableProvider {
                    settings: settings.clone(),
                    relation,
                    schema: Arc::new(table_schema),
                }),
            )?;
        }
    }
    ctx.register_catalog(&settings.name, catalog);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_quoting_escapes_delimiters_and_rejects_nul() {
        assert_eq!(
            quote_identifier(SqlDialect::Ansi, "a\"b").unwrap(),
            "\"a\"\"b\""
        );
        assert_eq!(
            quote_identifier(SqlDialect::Mysql, "a`b").unwrap(),
            "`a``b`"
        );
        assert_eq!(
            quote_identifier(SqlDialect::Mssql, "a]b").unwrap(),
            "[a]]b]"
        );
        assert!(quote_identifier(SqlDialect::Ansi, "a\0b").is_err());
    }

    #[test]
    fn debug_redacts_credentials() {
        let settings = FlightSqlSourceSettings {
            name: "source".into(),
            endpoint: "https://user:secret@example.com".into(),
            bearer_token: Some("secret-token".into()),
            tls: Some(FlightSqlTlsSettings {
                client_key_pem: Some(b"secret-key".to_vec()),
                ..Default::default()
            }),
            dialect: SqlDialect::Ansi,
        };
        let debug = format!("{settings:?}");
        assert!(!debug.contains("secret"));
    }
}

/// A read-only Flight SQL table with an externally supplied Arrow schema.
#[derive(Debug, Clone)]
pub struct FlightSqlTableProvider {
    pub settings: FlightSqlSourceSettings,
    pub relation: Vec<String>,
    pub schema: arrow::datatypes::SchemaRef,
}

fn quote_identifier(dialect: SqlDialect, name: &str) -> Result<String> {
    if name.contains('\0') || name.is_empty() {
        return Err(DataFusionError::Plan(
            "Invalid Flight SQL identifier".into(),
        ));
    }
    Ok(match dialect {
        SqlDialect::Mysql | SqlDialect::Databricks | SqlDialect::BigQuery => {
            format!("`{}`", name.replace('`', "``"))
        }
        SqlDialect::Mssql => format!("[{}]", name.replace(']', "]]")),
        _ => format!("\"{}\"", name.replace('"', "\"\"")),
    })
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for FlightSqlTableProvider {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        _filters: &[datafusion::logical_expr::Expr],
        _limit: Option<usize>,
    ) -> Result<std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
        if self.relation.is_empty() {
            return Err(DataFusionError::Plan("Empty Flight SQL relation".into()));
        }
        let relation = self
            .relation
            .iter()
            .map(|part| quote_identifier(self.settings.dialect, part))
            .collect::<Result<Vec<_>>>()?
            .join(".");
        let mut client = connect(&self.settings).await?;
        let info = client
            .execute(format!("SELECT * FROM {relation}"), None)
            .await
            .map_err(|_| DataFusionError::Execution("Flight SQL query planning failed".into()))?;
        let indices = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = std::sync::Arc::new(self.schema.project(&indices)?);
        let mut partitions: Vec<std::sync::Arc<dyn PartitionStream>> = Vec::new();
        for endpoint in info.endpoint {
            if !endpoint.location.is_empty() {
                return Err(DataFusionError::NotImplemented(
                    "Flight SQL endpoint locations are not supported".into(),
                ));
            }
            let ticket = endpoint.ticket.ok_or_else(|| {
                DataFusionError::Execution("Flight SQL endpoint has no ticket".into())
            })?;
            partitions.push(std::sync::Arc::new(FlightPartition {
                settings: self.settings.clone(),
                ticket,
                schema: schema.clone(),
                indices: indices.clone(),
                base_schema: self.schema.clone(),
            }));
        }
        Ok(std::sync::Arc::new(StreamingTableExec::try_new(
            schema,
            partitions,
            None,
            [],
            false,
            None,
        )?))
    }
}

#[derive(Clone)]
struct FlightPartition {
    settings: FlightSqlSourceSettings,
    ticket: arrow_flight::Ticket,
    schema: arrow::datatypes::SchemaRef,
    indices: Vec<usize>,
    base_schema: arrow::datatypes::SchemaRef,
}

impl fmt::Debug for FlightPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightPartition").finish_non_exhaustive()
    }
}

impl datafusion::physical_plan::streaming::PartitionStream for FlightPartition {
    fn schema(&self) -> &arrow::datatypes::SchemaRef {
        &self.schema
    }
    fn execute(
        &self,
        _ctx: std::sync::Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::physical_plan::SendableRecordBatchStream {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::{stream, TryStreamExt};
        let partition = self.clone();
        let stream = stream::once(async move {
            let mut client = connect(&partition.settings).await?;
            let batches = client.do_get(partition.ticket).await.map_err(|_| {
                DataFusionError::Execution("Flight SQL stream request failed".into())
            })?;
            Ok::<_, DataFusionError>(
                batches
                    .map_err(|_| DataFusionError::Execution("Flight SQL stream failed".into()))
                    .and_then(move |batch| {
                        let indices = partition.indices.clone();
                        let schema = partition.base_schema.clone();
                        async move {
                            if batch.schema().as_ref() != schema.as_ref() {
                                return Err(DataFusionError::Execution(
                                    "Flight SQL schema changed during scan".into(),
                                ));
                            }
                            batch.project(&indices).map_err(DataFusionError::from)
                        }
                    }),
            )
        })
        .try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}
