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

#[async_trait]
pub trait OverlayStore: Send + Sync {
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
    ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(fail)?
        .build()
        .map_err(fail)?
        .map(|b| b.map_err(fail))
        .collect()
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
        let files: Vec<_> = self
            .store
            .list(Some(&self.branch_path(branch_id)?))
            .try_collect()
            .await
            .map_err(fail)?;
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
