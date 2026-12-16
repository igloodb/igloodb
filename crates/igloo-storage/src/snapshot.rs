use arc_swap::ArcSwap;
use async_trait::async_trait;
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result},
    datasource::{
        file_format::parquet::ParquetFormat,
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
        MemTable, TableType,
    },
    logical_expr::Expr,
    physical_plan::{union::UnionExec, ExecutionPlan},
};
use object_store::{path::Path, ObjectStore};
use parquet::arrow::async_writer::{AsyncArrowWriter, ParquetObjectWriter};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

fn error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}
fn check(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<()> {
    if batches
        .iter()
        .any(|b| b.schema().as_ref() != schema.as_ref())
    {
        return Err(error("record batch schema does not match table schema"));
    }
    Ok(())
}
#[derive(Clone, Default, Debug)]
struct Snapshot {
    hot: Vec<(u64, RecordBatch)>,
    cold: Vec<Path>,
    next: u64,
}
#[derive(Debug)]
pub struct HotColdTableProvider {
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    base: url::Url,
    snapshot: ArcSwap<Snapshot>,
    update: Mutex<()>,
    flush_lock: tokio::sync::Mutex<()>,
}
impl HotColdTableProvider {
    pub fn try_new(schema: SchemaRef, store: Arc<dyn ObjectStore>, prefix: Path) -> Result<Self> {
        let base = url::Url::parse(&format!("tundra://{}", uuid::Uuid::new_v4()))
            .map_err(|e| error(e.to_string()))?;
        Ok(Self {
            schema,
            store,
            prefix,
            base,
            snapshot: ArcSwap::from_pointee(Snapshot::default()),
            update: Mutex::new(()),
            flush_lock: tokio::sync::Mutex::new(()),
        })
    }
    pub fn append(&self, batch: RecordBatch) -> Result<u64> {
        check(&self.schema, std::slice::from_ref(&batch))?;
        let _guard = self
            .update
            .lock()
            .map_err(|_| error("snapshot lock poisoned"))?;
        let mut next = (**self.snapshot.load()).clone();
        let seq = next
            .next
            .checked_add(1)
            .ok_or_else(|| error("append sequence exhausted"))?;
        next.next = seq;
        next.hot.push((seq, batch));
        self.snapshot.store(Arc::new(next));
        Ok(seq)
    }
    pub async fn flush(&self) -> Result<usize> {
        let _flush = self.flush_lock.lock().await;
        let captured = self.snapshot.load_full();
        if captured.hot.is_empty() {
            return Ok(0);
        }
        let last = captured.hot.last().ok_or_else(|| error("empty flush"))?.0;
        let path = self
            .prefix
            .clone()
            .join(format!("{}.parquet", uuid::Uuid::new_v4()));
        let writer = ParquetObjectWriter::new(self.store.clone(), path.clone());
        let mut writer = AsyncArrowWriter::try_new(writer, self.schema.clone(), None)
            .map_err(|e| error(e.to_string()))?;
        for (_, batch) in &captured.hot {
            writer
                .write(batch)
                .await
                .map_err(|e| error(e.to_string()))?;
        }
        writer.close().await.map_err(|e| error(e.to_string()))?;
        let _guard = self
            .update
            .lock()
            .map_err(|_| error("snapshot lock poisoned"))?;
        let mut current = (**self.snapshot.load()).clone();
        current.hot.retain(|(seq, _)| *seq > last);
        current.cold.push(path);
        self.snapshot.store(Arc::new(current));
        Ok(captured.hot.len())
    }
    pub async fn run_flusher(
        &self,
        interval: Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        if interval.is_zero() {
            return Err(error("flush interval must be nonzero"));
        }
        let mut timer = tokio::time::interval(interval);
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            tokio::select! { _ = timer.tick() => { self.flush().await?; }, changed = shutdown.changed() => { if changed.is_err() || *shutdown.borrow() { return Ok(()); } } }
        }
    }
}
#[async_trait]
impl TableProvider for HotColdTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let snap = self.snapshot.load_full();
        let batches = snap.hot.iter().map(|(_, b)| b.clone()).collect();
        let hot = MemTable::try_new(self.schema.clone(), vec![batches])?
            .scan(state, projection, &[], None)
            .await?;
        if snap.cold.is_empty() {
            return Ok(hot);
        }
        let runtime_env = state.runtime_env();
        if runtime_env
            .object_store_registry
            .get_store(&self.base)
            .is_err()
        {
            runtime_env.register_object_store(&self.base, self.store.clone());
        }
        let paths = snap
            .cold
            .iter()
            .map(|p| {
                let mut url = self.base.clone();
                {
                    let mut segments = url
                        .path_segments_mut()
                        .map_err(|_| error("invalid object store URL"))?;
                    segments.clear();
                    segments.extend(p.as_ref().split('/'));
                }
                ListingTableUrl::parse(url.as_str())
            })
            .collect::<Result<Vec<_>>>()?;
        let options =
            ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension(".parquet");
        let table = ListingTable::try_new(
            ListingTableConfig::new_with_multi_paths(paths)
                .with_listing_options(options)
                .with_schema(self.schema.clone()),
        )?;
        let cold = table.scan(state, projection, &[], None).await?;
        UnionExec::try_new(vec![cold, hot])
    }
}
#[derive(Debug)]
struct Epoch {
    epoch: Option<u64>,
    tables: BTreeMap<String, Vec<RecordBatch>>,
}
#[derive(Clone, Debug)]
pub struct LiveTableSet {
    schemas: Arc<BTreeMap<String, SchemaRef>>,
    snapshot: Arc<ArcSwap<Epoch>>,
    update: Arc<Mutex<()>>,
}
impl LiveTableSet {
    pub fn try_new(schemas: BTreeMap<String, SchemaRef>) -> Result<Self> {
        let tables = schemas.keys().map(|k| (k.clone(), Vec::new())).collect();
        Ok(Self {
            schemas: Arc::new(schemas),
            snapshot: Arc::new(ArcSwap::from_pointee(Epoch {
                epoch: None,
                tables,
            })),
            update: Arc::new(Mutex::new(())),
        })
    }
    pub fn schemas(&self) -> &BTreeMap<String, SchemaRef> {
        &self.schemas
    }
    pub fn register_into(&self, ctx: &datafusion::prelude::SessionContext) -> Result<()> {
        for name in self.schemas.keys() {
            let table = self
                .table(name)
                .ok_or_else(|| error(format!("missing live table `{name}`")))?;
            ctx.register_table(name.as_str(), table)?;
        }
        Ok(())
    }
    pub fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.schemas.get(name).map(|schema| {
            Arc::new(LiveTable {
                name: name.to_owned(),
                schema: schema.clone(),
                snapshot: self.snapshot.clone(),
            }) as Arc<dyn TableProvider>
        })
    }
    pub fn publish(&self, epoch: u64, tables: BTreeMap<String, Vec<RecordBatch>>) -> Result<()> {
        if tables.len() != self.schemas.len() || tables.keys().ne(self.schemas.keys()) {
            return Err(error(
                "published tables must exactly match configured tables",
            ));
        }
        for ((_, schema), (_, batches)) in self.schemas.iter().zip(tables.iter()) {
            check(schema, batches)?;
        }
        let _guard = self
            .update
            .lock()
            .map_err(|_| error("epoch lock poisoned"))?;
        if self.snapshot.load().epoch.is_some_and(|old| epoch <= old) {
            return Err(error("epoch must increase"));
        }
        self.snapshot.store(Arc::new(Epoch {
            epoch: Some(epoch),
            tables,
        }));
        Ok(())
    }
}
#[derive(Debug)]
struct LiveTable {
    name: String,
    schema: SchemaRef,
    snapshot: Arc<ArcSwap<Epoch>>,
}
#[async_trait]
impl TableProvider for LiveTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let snap = self.snapshot.load_full();
        let batches = snap
            .tables
            .get(&self.name)
            .ok_or_else(|| error("table missing from epoch"))?
            .clone();
        MemTable::try_new(self.schema.clone(), vec![batches])?
            .scan(state, projection, &[], limit)
            .await
    }
}
