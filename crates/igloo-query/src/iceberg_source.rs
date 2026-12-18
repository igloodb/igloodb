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
            Some(kind @ ("s3" | "gcs" | "adls")) => Arc::new(CloudFactory {
                kind: kind.to_string(),
            }),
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

// Iceberg's cloud storage adapter is deliberately read-only. Credentials are never
// included in Debug or serialization, and paths must use the configured backend.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CloudFactory {
    kind: String,
}
#[typetag::serde]
impl iceberg::io::StorageFactory for CloudFactory {
    fn build(
        &self,
        config: &iceberg::io::StorageConfig,
    ) -> iceberg::Result<Arc<dyn iceberg::io::Storage>> {
        Ok(Arc::new(CloudStorage {
            kind: self.kind.clone(),
            props: config.props().clone(),
        }))
    }
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct CloudStorage {
    kind: String,
    #[serde(skip)]
    props: HashMap<String, String>,
}
impl std::fmt::Debug for CloudStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudStorage")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}
fn cloud_error() -> iceberg::Error {
    iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        "Iceberg cloud storage operation failed",
    )
}
impl CloudStorage {
    fn resolve(
        &self,
        path: &str,
    ) -> iceberg::Result<(Arc<dyn object_store::ObjectStore>, object_store::path::Path)> {
        let url = url::Url::parse(path).map_err(|_| cloud_error())?;
        let scheme_allowed = match self.kind.as_str() {
            "s3" => matches!(url.scheme(), "s3" | "s3a"),
            "gcs" => url.scheme() == "gs",
            "adls" => matches!(url.scheme(), "az" | "adl" | "abfs" | "abfss" | "azure"),
            _ => false,
        };
        if !scheme_allowed
            || url.username() != ""
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(cloud_error());
        }
        let prefix = match self.kind.as_str() {
            "s3" => "AWS_",
            "gcs" => "GOOGLE_",
            _ => "AZURE_",
        };
        let mut options: HashMap<String, String> = std::env::vars()
            .filter(|(key, _)| key.starts_with(prefix))
            .collect();
        for (from, to) in [
            ("s3.endpoint", "aws_endpoint"),
            ("s3.region", "aws_region"),
            ("client.region", "aws_region"),
            ("s3.access-key-id", "aws_access_key_id"),
            ("s3.secret-access-key", "aws_secret_access_key"),
            ("s3.session-token", "aws_session_token"),
            ("gcs.credentials-json", "google_service_account_key"),
            ("adls.account-name", "azure_storage_account_name"),
            ("adls.account-key", "azure_storage_account_key"),
            ("adls.tenant-id", "azure_tenant_id"),
            ("adls.client-id", "azure_client_id"),
            ("adls.client-secret", "azure_client_secret"),
        ] {
            if let Some(value) = self.props.get(from) {
                options.insert(to.to_string(), value.clone());
            }
        }
        let (store, location) =
            object_store::parse_url_opts(&url, options).map_err(|_| cloud_error())?;
        Ok((Arc::from(store), location))
    }
}
struct CloudReader {
    store: Arc<dyn object_store::ObjectStore>,
    path: object_store::path::Path,
}
#[async_trait::async_trait]
impl iceberg::io::FileRead for CloudReader {
    async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<bytes::Bytes> {
        use object_store::ObjectStoreExt;
        self.store
            .get_range(&self.path, range)
            .await
            .map_err(|_| cloud_error())
    }
}
#[async_trait::async_trait]
#[typetag::serde]
impl iceberg::io::Storage for CloudStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        use object_store::ObjectStoreExt;
        let (store, path) = self.resolve(path)?;
        match store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(_) => Err(cloud_error()),
        }
    }
    async fn metadata(&self, path: &str) -> iceberg::Result<iceberg::io::FileMetadata> {
        use object_store::ObjectStoreExt;
        let (store, path) = self.resolve(path)?;
        Ok(iceberg::io::FileMetadata {
            size: store.head(&path).await.map_err(|_| cloud_error())?.size,
        })
    }
    async fn read(&self, path: &str) -> iceberg::Result<bytes::Bytes> {
        use object_store::ObjectStoreExt;
        let (store, path) = self.resolve(path)?;
        store
            .get(&path)
            .await
            .map_err(|_| cloud_error())?
            .bytes()
            .await
            .map_err(|_| cloud_error())
    }
    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn iceberg::io::FileRead>> {
        let (store, path) = self.resolve(path)?;
        Ok(Box::new(CloudReader { store, path }))
    }
    async fn write(&self, _: &str, _: bytes::Bytes) -> iceberg::Result<()> {
        Err(cloud_error())
    }
    async fn writer(&self, _: &str) -> iceberg::Result<Box<dyn iceberg::io::FileWrite>> {
        Err(cloud_error())
    }
    async fn delete(&self, _: &str) -> iceberg::Result<()> {
        Err(cloud_error())
    }
    async fn delete_prefix(&self, _: &str) -> iceberg::Result<()> {
        Err(cloud_error())
    }
    async fn delete_stream(
        &self,
        _: futures::stream::BoxStream<'static, String>,
    ) -> iceberg::Result<()> {
        Err(cloud_error())
    }
    fn new_input(&self, path: &str) -> iceberg::Result<iceberg::io::InputFile> {
        self.resolve(path)?;
        Ok(iceberg::io::InputFile::new(
            Arc::new(self.clone()),
            path.into(),
        ))
    }
    fn new_output(&self, _: &str) -> iceberg::Result<iceberg::io::OutputFile> {
        Err(cloud_error())
    }
}

#[cfg(test)]
mod cloud_tests {
    use super::*;
    use iceberg::io::{FileRead, Storage};
    use object_store::ObjectStoreExt;

    #[tokio::test]
    async fn reader_uses_ranges_and_rejects_writes() {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("data");
        store
            .put(&path, bytes::Bytes::from_static(b"abcdef").into())
            .await
            .unwrap();
        let reader = CloudReader { store, path };
        assert_eq!(
            reader.read(1..4).await.unwrap(),
            bytes::Bytes::from_static(b"bcd")
        );
        let storage = CloudStorage {
            kind: "s3".into(),
            props: HashMap::new(),
        };
        assert!(storage.resolve("file:///tmp/secret").is_err());
        assert!(storage
            .write("s3://bucket/file", bytes::Bytes::new())
            .await
            .is_err());
    }
}
