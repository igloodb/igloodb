//! Storage contract for isolated branch changes.
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use std::collections::HashSet;

#[derive(Debug, Clone)]
pub struct OverlayDelta {
    pub branch_id: String,
    pub table_key: String,
    pub delta_batches: Vec<RecordBatch>,
    pub tombstones: HashSet<String>,
    pub bytes_used: u64,
}

/// Ordered keyed branch changes; keys are canonical, stable encodings.
#[derive(Debug, Clone)]
pub enum OrderedMutation {
    /// Original snapshot and its state after the first mutation, committed together.
    Initialize {
        before: RecordBatch,
        after: RecordBatch,
    },
    Replace {
        after: RecordBatch,
    },
    Upsert {
        keys: Vec<String>,
        rows: RecordBatch,
    },
    Delete {
        keys: Vec<String>,
    },
}

#[async_trait]
pub trait OverlayStore: Send + Sync {
    /// Persist opaque branch metadata. Unsupported stores fail closed.
    async fn save_branch_metadata(
        &self,
        _branch_id: &str,
        _metadata: Vec<u8>,
        _max_bytes: u64,
    ) -> Result<()> {
        Err(datafusion::error::DataFusionError::NotImplemented(
            "branch metadata is not supported".into(),
        ))
    }
    /// List persisted branch metadata records.
    async fn load_branch_metadata(&self) -> Result<Vec<(String, Vec<u8>)>> {
        Err(datafusion::error::DataFusionError::NotImplemented(
            "branch metadata is not supported".into(),
        ))
    }
    /// Append one atomic ordered mutation; unsupported stores must reject writes.
    async fn append_ordered(
        &self,
        _branch_id: &str,
        _table_key: &str,
        _mutation: OrderedMutation,
        _max_bytes: u64,
    ) -> Result<()> {
        Err(datafusion::error::DataFusionError::NotImplemented(
            "ordered overlays are not supported".into(),
        ))
    }
    /// Return operations in their committed order.
    async fn load_ordered(
        &self,
        _branch_id: &str,
        _table_key: &str,
    ) -> Result<Vec<OrderedMutation>> {
        Err(datafusion::error::DataFusionError::NotImplemented(
            "ordered overlays are not supported".into(),
        ))
    }
    /// Enumerate tables touched by ordered operations.
    async fn touched_tables(&self, _branch_id: &str) -> Result<Vec<String>> {
        Err(datafusion::error::DataFusionError::NotImplemented(
            "ordered overlays are not supported".into(),
        ))
    }
    async fn append_delta(
        &self,
        branch_id: &str,
        table_key: &str,
        batches: Vec<RecordBatch>,
        max_bytes: u64,
    ) -> Result<()>;
    async fn add_tombstones(
        &self,
        branch_id: &str,
        table_key: &str,
        keys: HashSet<String>,
        max_bytes: u64,
    ) -> Result<()>;
    async fn load_overlay(&self, branch_id: &str, table_key: &str) -> Result<OverlayDelta>;
    async fn drop_branch(&self, branch_id: &str) -> Result<()>;
    async fn branch_bytes(&self, branch_id: &str) -> Result<u64>;
}

use bytes::Bytes;
use datafusion::arrow::{
    array::{Array, StringArray},
    datatypes::{DataType, Field, Schema},
};
use datafusion::error::DataFusionError;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStore, ObjectStoreExt};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Object-store backed overlays. Mutations through this instance are serialized.
/// Independent instances require external coordination for quota enforcement.
pub struct ObjectStoreOverlayStore {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    lock: Mutex<()>,
}

fn fail(_error: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution("overlay storage operation failed".into())
}
fn component(s: &str) -> Result<&str> {
    if s.is_empty() || s == "." || s == ".." || s.contains('/') || s.contains('\\') {
        return Err(fail("invalid path component"));
    }
    Ok(s)
}
fn encode(batches: &[RecordBatch]) -> Result<Bytes> {
    let first = batches.first().ok_or_else(|| fail("empty batch list"))?;
    let mut writer = ArrowWriter::try_new(Vec::new(), first.schema(), None).map_err(fail)?;
    for batch in batches {
        writer.write(batch).map_err(fail)?;
    }
    Ok(Bytes::from(writer.into_inner().map_err(fail)?))
}
fn decode(bytes: Bytes) -> Result<Vec<RecordBatch>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(fail)?;
    let schema = builder.schema().clone();
    let batches: Vec<_> = builder
        .build()
        .map_err(fail)?
        .map(|b| b.map_err(fail))
        .collect::<Result<_>>()?;
    if batches.is_empty() {
        Ok(vec![RecordBatch::new_empty(schema)])
    } else {
        Ok(batches)
    }
}
fn decode_snapshot(bytes: Bytes) -> Result<RecordBatch> {
    let batches = decode(bytes)?;
    let schema = batches
        .first()
        .ok_or_else(|| fail("missing snapshot schema"))?
        .schema();
    datafusion::arrow::compute::concat_batches(&schema, &batches).map_err(fail)
}
impl ObjectStoreOverlayStore {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path) -> Self {
        Self {
            store,
            prefix,
            lock: Mutex::new(()),
        }
    }
    fn branch_path(&self, branch: &str) -> Result<Path> {
        Ok(self
            .prefix
            .clone()
            .join("branches")
            .join(component(branch)?))
    }
    fn table_path(&self, branch: &str, table: &str) -> Result<Path> {
        Ok(self.branch_path(branch)?.join(component(table)?))
    }
    async fn size(&self, branch: &str) -> Result<u64> {
        let prefix = self.branch_path(branch)?;
        let files: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(fail)?;
        files.into_iter().try_fold(0u64, |n, f| {
            n.checked_add(f.size)
                .ok_or_else(|| fail("byte count overflow"))
        })
    }
    async fn tombstones(&self, path: &Path) -> Result<HashSet<String>> {
        let data = match self.store.get(path).await {
            Ok(v) => v.bytes().await.map_err(fail)?,
            Err(object_store::Error::NotFound { .. }) => return Ok(HashSet::new()),
            Err(e) => return Err(fail(e)),
        };
        let mut out = HashSet::new();
        for batch in decode(data)? {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| fail("invalid tombstones"))?;
            for i in 0..values.len() {
                if values.is_null(i) {
                    return Err(fail("null tombstone"));
                }
                out.insert(values.value(i).to_string());
            }
        }
        Ok(out)
    }
}
#[async_trait]
impl OverlayStore for ObjectStoreOverlayStore {
    async fn save_branch_metadata(
        &self,
        branch_id: &str,
        metadata: Vec<u8>,
        max_bytes: u64,
    ) -> Result<()> {
        let _guard = self.lock.lock().await;
        let path = self.branch_path(branch_id)?.join("metadata.json");
        let old = match self.store.head(&path).await {
            Ok(v) => v.size,
            Err(object_store::Error::NotFound { .. }) => 0,
            Err(e) => return Err(fail(e)),
        };
        let total = self
            .size(branch_id)
            .await?
            .checked_sub(old)
            .and_then(|n| n.checked_add(metadata.len() as u64))
            .ok_or_else(|| fail("byte count overflow"))?;
        if total > max_bytes {
            return Err(DataFusionError::Execution("branch quota exceeded".into()));
        }
        self.store
            .put(&path, Bytes::from(metadata).into())
            .await
            .map_err(fail)?;
        Ok(())
    }
    async fn load_branch_metadata(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let _guard = self.lock.lock().await;
        let prefix = self.prefix.clone().join("branches");
        let files: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(fail)?;
        let mut result = Vec::new();
        for file in files {
            let Some(rest) = file.location.as_ref().strip_prefix(&format!("{prefix}/")) else {
                continue;
            };
            let Some(branch) = rest.strip_suffix("/metadata.json") else {
                continue;
            };
            component(branch)?;
            let bytes = self
                .store
                .get(&file.location)
                .await
                .map_err(fail)?
                .bytes()
                .await
                .map_err(fail)?;
            result.push((branch.to_owned(), bytes.to_vec()));
        }
        result.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(result)
    }
    async fn append_ordered(
        &self,
        branch_id: &str,
        table_key: &str,
        mutation: OrderedMutation,
        max_bytes: u64,
    ) -> Result<()> {
        let _guard = self.lock.lock().await;
        let table = self.table_path(branch_id, table_key)?;
        let prefix = table.join("ordered");
        if let OrderedMutation::Initialize { before, after } = &mutation {
            if before.schema() != after.schema() {
                return Err(DataFusionError::Execution(
                    "snapshot schema mismatch".into(),
                ));
            }
            let existing: Vec<_> = self
                .store
                .list(Some(&prefix))
                .try_collect()
                .await
                .map_err(fail)?;
            if !existing.is_empty() {
                return Err(fail("snapshot already initialized"));
            }
            let before_bytes = encode(std::slice::from_ref(before))?;
            let after_bytes = encode(std::slice::from_ref(after))?;
            let mut envelope = Vec::new();
            envelope.extend_from_slice(b"IGL1");
            envelope.extend_from_slice(&(before_bytes.len() as u64).to_be_bytes());
            envelope.extend_from_slice(&before_bytes);
            envelope.extend_from_slice(&after_bytes);
            if self
                .size(branch_id)
                .await?
                .checked_add(envelope.len() as u64)
                .is_none_or(|n| n > max_bytes)
            {
                return Err(DataFusionError::Execution("branch quota exceeded".into()));
            }
            self.store
                .put(
                    &prefix.join("00000000000000000001_init.bin"),
                    Bytes::from(envelope).into(),
                )
                .await
                .map_err(fail)?;
            return Ok(());
        }
        if let OrderedMutation::Replace { after } = &mutation {
            let existing: Vec<_> = self
                .store
                .list(Some(&prefix))
                .try_collect()
                .await
                .map_err(fail)?;
            if !existing.iter().any(|f| {
                f.location
                    .filename()
                    .is_some_and(|n| n.ends_with("_init.bin"))
            }) {
                return Err(fail("snapshot is not initialized"));
            }
            let data = encode(std::slice::from_ref(after))?;
            if self
                .size(branch_id)
                .await?
                .checked_add(data.len() as u64)
                .is_none_or(|n| n > max_bytes)
            {
                return Err(DataFusionError::Execution("branch quota exceeded".into()));
            }
            let next = existing
                .iter()
                .filter_map(|f| {
                    f.location
                        .filename()?
                        .split('_')
                        .next()?
                        .parse::<u64>()
                        .ok()
                })
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| fail("sequence overflow"))?;
            self.store
                .put(
                    &prefix.join(format!("{next:020}_replace.parquet")),
                    data.into(),
                )
                .await
                .map_err(fail)?;
            return Ok(());
        }
        let (kind, keys, rows) = match mutation {
            OrderedMutation::Replace { .. } => unreachable!(),
            OrderedMutation::Initialize { .. } => unreachable!(),
            OrderedMutation::Upsert { keys, rows } => ("upsert", keys, Some(rows)),
            OrderedMutation::Delete { keys } => ("delete", keys, None),
        };
        if keys.is_empty()
            || keys.iter().any(String::is_empty)
            || rows.as_ref().is_some_and(|b| b.num_rows() != keys.len())
        {
            return Err(DataFusionError::Execution("invalid keyed mutation".into()));
        }
        let mut fields = vec![Field::new("__igloo_key", DataType::Utf8, false)];
        let mut arrays: Vec<Arc<dyn Array>> = vec![Arc::new(StringArray::from(keys))];
        if let Some(rows) = rows {
            fields.extend(rows.schema().fields().iter().map(|f| f.as_ref().clone()));
            arrays.extend(rows.columns().iter().cloned());
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(fail)?;
        let data = encode(&[batch])?;
        if self
            .size(branch_id)
            .await?
            .checked_add(data.len() as u64)
            .is_none_or(|n| n > max_bytes)
        {
            return Err(DataFusionError::Execution("branch quota exceeded".into()));
        }
        let files: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(fail)?;
        let next = files
            .iter()
            .filter_map(|f| {
                f.location
                    .filename()?
                    .split('_')
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| fail("sequence overflow"))?;
        let path = prefix.join(format!("{next:020}_{kind}.parquet"));
        self.store.put(&path, data.into()).await.map_err(fail)?;
        Ok(())
    }
    async fn load_ordered(&self, branch_id: &str, table_key: &str) -> Result<Vec<OrderedMutation>> {
        let _guard = self.lock.lock().await;
        let prefix = self.table_path(branch_id, table_key)?.join("ordered");
        let mut files: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(fail)?;
        files.sort_by(|a, b| a.location.cmp(&b.location));
        let mut out = Vec::new();
        for file in files {
            let name = file
                .location
                .filename()
                .ok_or_else(|| fail("invalid operation"))?;
            let data = self
                .store
                .get(&file.location)
                .await
                .map_err(fail)?
                .bytes()
                .await
                .map_err(fail)?;
            if name.ends_with("_replace.parquet") {
                let after = decode_snapshot(data)?;
                out.push(OrderedMutation::Replace { after });
                continue;
            }
            if name.ends_with("_init.bin") {
                if data.len() < 12 || &data[..4] != b"IGL1" {
                    return Err(fail("invalid snapshot envelope"));
                }
                let size = u64::from_be_bytes(data[4..12].try_into().map_err(fail)?) as usize;
                let end = 12usize
                    .checked_add(size)
                    .filter(|n| *n <= data.len())
                    .ok_or_else(|| fail("invalid envelope length"))?;
                let before = decode_snapshot(data.slice(12..end))?;
                let after = decode_snapshot(data.slice(end..))?;
                out.push(OrderedMutation::Initialize { before, after });
                continue;
            }
            for batch in decode(data)? {
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| fail("invalid key"))?;
                if keys.null_count() != 0 {
                    return Err(fail("null key"));
                }
                let keys = keys
                    .iter()
                    .map(|k| k.unwrap_or_default().to_owned())
                    .collect();
                if name.ends_with("_delete.parquet") {
                    out.push(OrderedMutation::Delete { keys });
                } else if name.ends_with("_upsert.parquet") {
                    let fields: Vec<_> = batch
                        .schema()
                        .fields()
                        .iter()
                        .skip(1)
                        .map(|f| f.as_ref().clone())
                        .collect();
                    let rows = RecordBatch::try_new(
                        Arc::new(Schema::new(fields)),
                        batch.columns()[1..].to_vec(),
                    )
                    .map_err(fail)?;
                    out.push(OrderedMutation::Upsert { keys, rows });
                } else {
                    return Err(fail("invalid operation"));
                }
            }
        }
        Ok(out)
    }
    async fn touched_tables(&self, branch_id: &str) -> Result<Vec<String>> {
        let _guard = self.lock.lock().await;
        let prefix = self.branch_path(branch_id)?;
        let files: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(fail)?;
        let mut tables = std::collections::BTreeSet::new();
        for f in files {
            if let Some(rest) = f.location.as_ref().strip_prefix(&format!("{prefix}/")) {
                let parts: Vec<_> = rest.split('/').collect();
                if parts.len() == 3 && parts[1] == "ordered" {
                    tables.insert(parts[0].to_owned());
                }
            }
        }
        Ok(tables.into_iter().collect())
    }
    async fn append_delta(
        &self,
        branch_id: &str,
        table_key: &str,
        batches: Vec<RecordBatch>,
        max_bytes: u64,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let data = encode(&batches)?;
        let _guard = self.lock.lock().await;
        let path = self
            .table_path(branch_id, table_key)?
            .join(format!("delta_{}.parquet", uuid::Uuid::new_v4()));
        if self
            .size(branch_id)
            .await?
            .checked_add(data.len() as u64)
            .is_none_or(|n| n > max_bytes)
        {
            return Err(DataFusionError::Execution("branch quota exceeded".into()));
        }
        self.store.put(&path, data.into()).await.map_err(fail)?;
        Ok(())
    }
    async fn add_tombstones(
        &self,
        branch_id: &str,
        table_key: &str,
        keys: HashSet<String>,
        max_bytes: u64,
    ) -> Result<()> {
        let _guard = self.lock.lock().await;
        let path = self
            .table_path(branch_id, table_key)?
            .join("tombstones.parquet");
        let mut merged = self.tombstones(&path).await?;
        merged.extend(keys);
        let mut sorted: Vec<_> = merged.into_iter().collect();
        sorted.sort();
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(sorted))])
            .map_err(fail)?;
        let data = encode(&[batch])?;
        let old = match self.store.head(&path).await {
            Ok(v) => v.size,
            Err(object_store::Error::NotFound { .. }) => 0,
            Err(e) => return Err(fail(e)),
        };
        let total = self
            .size(branch_id)
            .await?
            .checked_sub(old)
            .and_then(|n| n.checked_add(data.len() as u64))
            .ok_or_else(|| fail("byte count overflow"))?;
        if total > max_bytes {
            return Err(DataFusionError::Execution("branch quota exceeded".into()));
        }
        self.store.put(&path, data.into()).await.map_err(fail)?;
        Ok(())
    }
    async fn load_overlay(&self, branch_id: &str, table_key: &str) -> Result<OverlayDelta> {
        let _guard = self.lock.lock().await;
        let prefix = self.table_path(branch_id, table_key)?;
        let mut files: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(fail)?;
        files.sort_by(|a, b| a.location.cmp(&b.location));
        let mut batches = Vec::new();
        for f in files {
            if f.location
                .filename()
                .is_some_and(|n| n.starts_with("delta_") && n.ends_with(".parquet"))
            {
                batches.extend(decode(
                    self.store
                        .get(&f.location)
                        .await
                        .map_err(fail)?
                        .bytes()
                        .await
                        .map_err(fail)?,
                )?);
            }
        }
        Ok(OverlayDelta {
            branch_id: branch_id.into(),
            table_key: table_key.into(),
            delta_batches: batches,
            tombstones: self.tombstones(&prefix.join("tombstones.parquet")).await?,
            bytes_used: self.size(branch_id).await?,
        })
    }
    async fn drop_branch(&self, branch_id: &str) -> Result<()> {
        let _guard = self.lock.lock().await;
        let mut files: Vec<_> = self
            .store
            .list(Some(&self.branch_path(branch_id)?))
            .try_collect()
            .await
            .map_err(fail)?;
        // Keep the deletion marker until every other object has been removed.
        files.sort_by_key(|f| f.location.filename() == Some("metadata.json"));
        for file in files {
            self.store.delete(&file.location).await.map_err(fail)?;
        }
        Ok(())
    }
    async fn branch_bytes(&self, branch_id: &str) -> Result<u64> {
        let _guard = self.lock.lock().await;
        self.size(branch_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn large_snapshots_keep_every_row() {
        let storage = ObjectStoreOverlayStore::new(Arc::new(InMemory::new()), Path::from("test"));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let keys: Vec<String> = (0..20000).map(|n| format!("key-{n}")).collect();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(keys))]).unwrap();
        storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Initialize {
                    before: batch.clone(),
                    after: batch.clone(),
                },
                u64::MAX,
            )
            .await
            .unwrap();
        storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Replace { after: batch },
                u64::MAX,
            )
            .await
            .unwrap();
        let events = storage.load_ordered("b", "t").await.unwrap();
        assert!(
            matches!(&events[0], OrderedMutation::Initialize { before, after } if before.num_rows() == 20000 && after.num_rows() == 20000)
        );
        assert!(
            matches!(&events[1], OrderedMutation::Replace { after } if after.num_rows() == 20000)
        );
    }

    #[tokio::test]
    async fn empty_snapshots_round_trip() {
        let storage = ObjectStoreOverlayStore::new(Arc::new(InMemory::new()), Path::from("test"));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let empty = RecordBatch::new_empty(schema);
        storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Initialize {
                    before: empty.clone(),
                    after: empty.clone(),
                },
                u64::MAX,
            )
            .await
            .unwrap();
        storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Replace { after: empty },
                u64::MAX,
            )
            .await
            .unwrap();
        let events = storage.load_ordered("b", "t").await.unwrap();
        assert!(
            matches!(&events[0], OrderedMutation::Initialize { before, after } if before.num_rows() == 0 && after.num_rows() == 0)
        );
        assert!(matches!(&events[1], OrderedMutation::Replace { after } if after.num_rows() == 0));
    }

    #[tokio::test]
    async fn initialize_commits_both_states_atomically() {
        let storage = ObjectStoreOverlayStore::new(Arc::new(InMemory::new()), Path::from("test"));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let make = |value| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(StringArray::from(vec![value]))],
            )
            .unwrap()
        };
        let init = || OrderedMutation::Initialize {
            before: make("a"),
            after: make("b"),
        };
        assert!(storage.append_ordered("b", "t", init(), 1).await.is_err());
        assert!(storage.load_ordered("b", "t").await.unwrap().is_empty());
        storage
            .append_ordered("b", "t", init(), u64::MAX)
            .await
            .unwrap();
        assert!(storage
            .append_ordered("b", "t", init(), u64::MAX)
            .await
            .is_err());
        let operations = storage.load_ordered("b", "t").await.unwrap();
        match &operations[0] {
            OrderedMutation::Initialize { before, after } => {
                assert_eq!(
                    before
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0),
                    "a"
                );
                assert_eq!(
                    after
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0),
                    "b"
                );
            }
            _ => panic!("expected initialization"),
        }
    }

    #[tokio::test]
    async fn ordered_operations_persist_and_obey_quota() {
        let storage = ObjectStoreOverlayStore::new(Arc::new(InMemory::new()), Path::from("test"));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["value"]))]).unwrap();
        storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Upsert {
                    keys: vec!["key".into()],
                    rows: batch,
                },
                u64::MAX,
            )
            .await
            .unwrap();
        let bytes = storage.branch_bytes("b").await.unwrap();
        assert!(storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Delete {
                    keys: vec!["key".into()]
                },
                bytes
            )
            .await
            .is_err());
        storage
            .append_ordered(
                "b",
                "t",
                OrderedMutation::Delete {
                    keys: vec!["key".into()],
                },
                u64::MAX,
            )
            .await
            .unwrap();
        let events = storage.load_ordered("b", "t").await.unwrap();
        assert!(matches!(&events[0], OrderedMutation::Upsert { keys, .. } if keys == &["key"]));
        assert!(matches!(&events[1], OrderedMutation::Delete { keys } if keys == &["key"]));
        assert_eq!(storage.touched_tables("b").await.unwrap(), vec!["t"]);
        storage.drop_branch("b").await.unwrap();
        assert!(storage.load_ordered("b", "t").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn metadata_survives_store_reconstruction_and_obeys_quota() {
        let backend = Arc::new(InMemory::new());
        let prefix = Path::from("test");
        let first = ObjectStoreOverlayStore::new(backend.clone(), prefix.clone());
        first
            .save_branch_metadata("one", b"abc".to_vec(), 3)
            .await
            .unwrap();
        assert!(first
            .save_branch_metadata("one", b"abcd".to_vec(), 3)
            .await
            .is_err());
        let reopened = ObjectStoreOverlayStore::new(backend, prefix);
        assert_eq!(
            reopened.load_branch_metadata().await.unwrap(),
            vec![("one".into(), b"abc".to_vec())]
        );
        reopened.drop_branch("one").await.unwrap();
        assert!(reopened.load_branch_metadata().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn overlay_round_trip_quota_and_drop() {
        let storage = ObjectStoreOverlayStore::new(Arc::new(InMemory::new()), Path::from("test"));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["a", "b"]))])
            .unwrap();
        storage
            .append_delta("branch", "table", vec![batch], u64::MAX)
            .await
            .unwrap();
        let original = storage.branch_bytes("branch").await.unwrap();
        assert!(original > 0);
        let retry = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["c"]))],
        )
        .unwrap();
        assert!(storage
            .append_delta("branch", "table", vec![retry], original)
            .await
            .is_err());
        assert!(storage
            .add_tombstones("branch", "table", HashSet::from(["a".into()]), original)
            .await
            .is_err());
        assert_eq!(storage.branch_bytes("branch").await.unwrap(), original);
        storage
            .add_tombstones("branch", "table", HashSet::from(["a".into()]), u64::MAX)
            .await
            .unwrap();
        let overlay = storage.load_overlay("branch", "table").await.unwrap();
        assert_eq!(overlay.delta_batches[0].num_rows(), 2);
        assert!(overlay.tombstones.contains("a"));
        assert_eq!(
            overlay.bytes_used,
            storage.branch_bytes("branch").await.unwrap()
        );
        storage.drop_branch("branch").await.unwrap();
        assert_eq!(storage.branch_bytes("branch").await.unwrap(), 0);
    }
}
