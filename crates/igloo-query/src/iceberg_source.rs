//! Read-only, startup-pinned Iceberg REST tables.
use std::{collections::HashMap, sync::Arc};

use crate::{
    config::IcebergSource,
    errors::{IglooError, Result},
};
use datafusion::{
    catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider},
    prelude::SessionContext,
};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{
    RestCatalogBuilder, REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE,
};
use iceberg_datafusion::table::IcebergStaticTableProvider;

pub async fn register(ctx: &SessionContext, sources: &[IcebergSource]) -> Result<()> {
    for source in sources {
        source.validate()?;
        if ctx.catalog(&source.name).is_some() {
            return Err(IglooError::Config(
                "Iceberg catalog name already exists".into(),
            ));
        }
        let mut props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), source.uri.clone())]);
        if let Some(warehouse) = &source.warehouse {
            props.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), warehouse.clone());
        }
        if let Some(token) = &source.token {
            props.insert("token".into(), token.expose().to_owned());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| IglooError::Config("could not initialize Iceberg HTTP client".into()))?;
        let factory: Arc<dyn iceberg::io::StorageFactory> = match source.storage_type.as_deref() {
            Some("s3") => Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }),
            Some("gcs") => Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::Gcs),
            Some("adls") => Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::Azdls),
            None if source.allow_local_storage => Arc::new(iceberg::io::LocalFsStorageFactory),
            _ => return Err(IglooError::Config("invalid Iceberg storage type".into())),
        };
        let catalog = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            RestCatalogBuilder::default()
                .with_client(client)
                .with_storage_factory(factory)
                .load(&source.name, props),
        )
        .await
        .map_err(|_| IglooError::Config("Iceberg REST catalog timed out".into()))?
        .map_err(|_| IglooError::Config("could not initialize Iceberg REST catalog".into()))?;
        let output = Arc::new(MemoryCatalogProvider::new());
        let mut schemas: HashMap<String, Arc<MemorySchemaProvider>> = HashMap::new();
        for table in &source.tables {
            let namespace =
                NamespaceIdent::from_vec(table.namespace.split('.').map(str::to_owned).collect())
                    .map_err(|_| IglooError::Config("invalid Iceberg namespace".into()))?;
            let ident = TableIdent::new(namespace, table.name.clone());
            let loaded = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                catalog.load_table(&ident),
            )
            .await
            .map_err(|_| IglooError::Config("Iceberg table load timed out".into()))?
            .map_err(|_| IglooError::Config("could not load allowlisted Iceberg table".into()))?;
            let snapshot_id = table
                .snapshot_id
                .or(loaded.metadata().current_snapshot_id());
            let provider = match table.snapshot_id {
                Some(id) => {
                    IcebergStaticTableProvider::try_new_from_table_snapshot(loaded, id).await
                }
                None => IcebergStaticTableProvider::try_new_from_table(loaded).await,
            }
            .map_err(|_| {
                IglooError::Config("could not initialize Iceberg table snapshot".into())
            })?;
            let schema = schemas
                .entry(table.namespace.clone())
                .or_insert_with(|| Arc::new(MemorySchemaProvider::new()));
            if schema.table_exist(&table.name) {
                return Err(IglooError::Config("duplicate Iceberg table".into()));
            }
            schema.register_table(
                table.name.clone(),
                Arc::new(IcebergSnapshotTable {
                    provider,
                    snapshot_id,
                }),
            )?;
        }
        for (name, schema) in schemas {
            output.register_schema(&name, schema)?;
        }
        ctx.register_catalog(source.name.clone(), output);
    }
    Ok(())
}

// Keep upstream storage errors, which can include signed URLs, out of query output.
pub(crate) struct IcebergSnapshotTable {
    provider: IcebergStaticTableProvider,
    snapshot_id: Option<i64>,
}
impl IcebergSnapshotTable {
    pub(crate) fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }
}
impl std::fmt::Debug for IcebergSnapshotTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSnapshotTable")
            .field("snapshot_id", &self.snapshot_id)
            .finish()
    }
}

#[async_trait::async_trait]
impl datafusion::datasource::TableProvider for IcebergSnapshotTable {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.provider.schema()
    }
    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let plan = self
            .provider
            .scan(state, projection, filters, limit)
            .await
            .map_err(|_| safe_error())?;
        Ok(Arc::new(SafeScan(plan)))
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.provider
            .supports_filters_pushdown(filters)
            .map_err(|_| safe_error())
    }
}
fn safe_error() -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Execution("Iceberg scan failed".into())
}
struct SafeScan(Arc<dyn datafusion::physical_plan::ExecutionPlan>);
impl std::fmt::Debug for SafeScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IcebergScan")
    }
}
impl datafusion::physical_plan::DisplayAs for SafeScan {
    fn fmt_as(
        &self,
        _: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "IcebergScan")
    }
}
impl datafusion::physical_plan::ExecutionPlan for SafeScan {
    fn name(&self) -> &str {
        "IcebergScan"
    }
    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        self.0.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(safe_error())
        }
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::error::Result<datafusion::physical_plan::SendableRecordBatchStream> {
        use futures::StreamExt;
        let stream = self
            .0
            .execute(partition, context)
            .map_err(|_| safe_error())?;
        let schema = stream.schema();
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema,
                stream.map(|batch| batch.map_err(|_| safe_error())),
            ),
        ))
    }
}

/// Reload a table and pin it to its current snapshot or a named branch reference.
pub async fn refresh_table_snapshot(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    branch: Option<&str>,
) -> Result<Arc<dyn datafusion::datasource::TableProvider>> {
    let loaded = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        catalog.load_table(ident),
    )
    .await
    .map_err(|_| IglooError::Config("Iceberg table load timed out".into()))?
    .map_err(|_| IglooError::Config("could not load allowlisted Iceberg table".into()))?;
    let snapshot_id = match branch {
        Some(name) => Some(
            loaded
                .metadata()
                .snapshot_for_ref(name)
                .ok_or_else(|| IglooError::Config("Iceberg branch not found".into()))?
                .snapshot_id(),
        ),
        None => loaded.metadata().current_snapshot_id(),
    };
    let provider = match snapshot_id {
        Some(id) => IcebergStaticTableProvider::try_new_from_table_snapshot(loaded, id).await,
        None => IcebergStaticTableProvider::try_new_from_table(loaded).await,
    }
    .map_err(|_| IglooError::Config("could not initialize Iceberg table snapshot".into()))?;
    Ok(Arc::new(IcebergSnapshotTable {
        provider,
        snapshot_id,
    }))
}
