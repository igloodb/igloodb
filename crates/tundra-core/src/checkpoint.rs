use arrow::{buffer::Buffer, record_batch::RecordBatch};
use arrow_ipc::{
    convert::fb_to_schema,
    reader::{read_footer_length, FileDecoder},
    root_as_footer,
    writer::FileWriter,
};
use bytes::Bytes;
use slatedb::{
    object_store::{self, path::Path, ObjectStore},
    Db,
};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct SourcePartition {
    pub topic: String,
    pub partition: i32,
}
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DbspSnapshotMeta {
    pub snapshot_id: String,
    pub step: u64,
    pub event_watermark: i64,
    pub ingest_watermark: i64,
}
#[derive(Debug, Clone)]
pub struct Checkpoint {
    pub epoch: u64,
    pub source_partition_offsets: BTreeMap<SourcePartition, i64>,
    pub window_hydration_state: BTreeMap<String, Vec<RecordBatch>>,
    pub dbsp_snapshot_meta: DbspSnapshotMeta,
}
#[derive(Debug, thiserror::Error)]
pub enum CheckpointError {
    #[error("SlateDB: {0}")]
    Slate(#[from] slatedb::Error),
    #[error("object store: {0}")]
    Store(#[from] object_store::Error),
    #[error("Arrow: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("invalid checkpoint: {0}")]
    Invalid(String),
}
pub struct SlateCheckpointStore {
    db: Db,
    lock: Mutex<()>,
}
impl SlateCheckpointStore {
    pub async fn open(url: &url::Url) -> Result<Self, CheckpointError> {
        let (store, path): (Arc<dyn ObjectStore>, Path) = match url.scheme() {
            "memory" | "file" => {
                let (store, path) = object_store::parse_url(url)?;
                (Arc::from(store), path)
            }
            "s3" => {
                let (_, path) = object_store::ObjectStoreScheme::parse(url)
                    .map_err(|e| CheckpointError::Invalid(e.to_string()))?;
                (
                    Arc::new(
                        object_store::aws::AmazonS3Builder::from_env()
                            .with_url(url.as_str())
                            .build()?,
                    ),
                    path,
                )
            }
            _ => {
                return Err(CheckpointError::Invalid(format!(
                    "unsupported object store scheme: {}",
                    url.scheme()
                )))
            }
        };
        Self::open_with_store(store, path).await
    }
    pub async fn open_with_store(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> Result<Self, CheckpointError> {
        Ok(Self {
            db: Db::open(prefix, store).await?,
            lock: Mutex::new(()),
        })
    }
    pub async fn commit(&self, checkpoint: &Checkpoint) -> Result<(), CheckpointError> {
        let _guard = self.lock.lock().await;
        let encoded = encode(checkpoint)?;
        if let Some(previous) = self.db.get(b"checkpoint").await? {
            let old = decode(previous.clone())?;
            if checkpoint.epoch == old.epoch && previous.as_ref() == encoded.as_slice() {
                self.db
                    .put(b"checkpoint", encoded)
                    .await?
                    .await_durable()
                    .await?;
                return Ok(());
            }
            if checkpoint.epoch <= old.epoch
                || old.source_partition_offsets.iter().any(|(p, o)| {
                    checkpoint
                        .source_partition_offsets
                        .get(p)
                        .is_none_or(|n| n < o)
                })
            {
                return Err(CheckpointError::Invalid(
                    "epoch or offsets regressed".into(),
                ));
            }
        }
        if checkpoint.source_partition_offsets.values().any(|v| *v < 0) {
            return Err(CheckpointError::Invalid("negative source offset".into()));
        }
        self.db
            .put(b"checkpoint", encoded)
            .await?
            .await_durable()
            .await?;
        Ok(())
    }
    pub async fn load_latest(&self) -> Result<Option<Checkpoint>, CheckpointError> {
        self.db
            .get_with_options(
                b"checkpoint",
                &slatedb::config::ReadOptions::new()
                    .with_durability_filter(slatedb::config::DurabilityLevel::Remote),
            )
            .await?
            .map(decode)
            .transpose()
    }
    pub async fn close(&self) -> Result<(), CheckpointError> {
        self.db.close().await?;
        Ok(())
    }
}
fn put_u64(out: &mut Vec<u8>, n: u64) {
    out.extend_from_slice(&n.to_le_bytes());
}
fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_u64(out, b.len() as u64);
    out.extend_from_slice(b);
}
fn encode(c: &Checkpoint) -> Result<Vec<u8>, CheckpointError> {
    let mut out = b"TUNDRA01".to_vec();
    put_u64(&mut out, c.epoch);
    put_u64(&mut out, c.source_partition_offsets.len() as u64);
    for (p, o) in &c.source_partition_offsets {
        put_bytes(&mut out, p.topic.as_bytes());
        out.extend_from_slice(&p.partition.to_le_bytes());
        out.extend_from_slice(&o.to_le_bytes());
    }
    let m = &c.dbsp_snapshot_meta;
    put_bytes(&mut out, m.snapshot_id.as_bytes());
    put_u64(&mut out, m.step);
    out.extend_from_slice(&m.event_watermark.to_le_bytes());
    out.extend_from_slice(&m.ingest_watermark.to_le_bytes());
    put_u64(&mut out, c.window_hydration_state.len() as u64);
    for (name, batches) in &c.window_hydration_state {
        put_bytes(&mut out, name.as_bytes());
        put_u64(&mut out, batches.len() as u64);
        for batch in batches {
            let mut ipc = Vec::new();
            {
                let mut writer = FileWriter::try_new(&mut ipc, &batch.schema())?;
                writer.write(batch)?;
                writer.finish()?;
            }
            put_bytes(&mut out, &ipc);
        }
    }
    Ok(out)
}
struct Cursor {
    data: Bytes,
    pos: usize,
}
impl Cursor {
    fn take(&mut self, n: usize) -> Result<Bytes, CheckpointError> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|e| *e <= self.data.len())
            .ok_or_else(|| CheckpointError::Invalid("truncated data".into()))?;
        let b = self.data.slice(self.pos..end);
        self.pos = end;
        Ok(b)
    }
    fn u64(&mut self) -> Result<u64, CheckpointError> {
        let b = self.take(8)?;
        let mut a = [0; 8];
        a.copy_from_slice(&b);
        Ok(u64::from_le_bytes(a))
    }
    fn i64(&mut self) -> Result<i64, CheckpointError> {
        Ok(self.u64()? as i64)
    }
    fn bytes(&mut self) -> Result<Bytes, CheckpointError> {
        let n = usize::try_from(self.u64()?)
            .map_err(|_| CheckpointError::Invalid("length overflow".into()))?;
        self.take(n)
    }
    fn string(&mut self) -> Result<String, CheckpointError> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| CheckpointError::Invalid("invalid UTF-8".into()))
    }
}
fn decode(data: Bytes) -> Result<Checkpoint, CheckpointError> {
    let mut cur = Cursor { data, pos: 0 };
    if cur.take(8)?.as_ref() != b"TUNDRA01" {
        return Err(CheckpointError::Invalid("unsupported version".into()));
    }
    let epoch = cur.u64()?;
    let mut offsets = BTreeMap::new();
    let count = cur.u64()?;
    if count > cur.data.len() as u64 {
        return Err(CheckpointError::Invalid("invalid count".into()));
    }
    for _ in 0..count {
        let topic = cur.string()?;
        let b = cur.take(4)?;
        let mut a = [0; 4];
        a.copy_from_slice(&b);
        let p = SourcePartition {
            topic,
            partition: i32::from_le_bytes(a),
        };
        let offset = cur.i64()?;
        if offset < 0 || offsets.insert(p, offset).is_some() {
            return Err(CheckpointError::Invalid("invalid offsets".into()));
        }
    }
    let meta = DbspSnapshotMeta {
        snapshot_id: cur.string()?,
        step: cur.u64()?,
        event_watermark: cur.i64()?,
        ingest_watermark: cur.i64()?,
    };
    let count = cur.u64()?;
    if count > cur.data.len() as u64 {
        return Err(CheckpointError::Invalid("invalid count".into()));
    }
    let mut windows = BTreeMap::new();
    for _ in 0..count {
        let name = cur.string()?;
        let n = cur.u64()?;
        if n > cur.data.len() as u64 {
            return Err(CheckpointError::Invalid("invalid count".into()));
        }
        let mut batches = Vec::new();
        for _ in 0..n {
            batches.extend(decode_ipc(cur.bytes()?)?);
        }
        if windows.insert(name, batches).is_some() {
            return Err(CheckpointError::Invalid("duplicate window".into()));
        }
    }
    if cur.pos != cur.data.len() {
        return Err(CheckpointError::Invalid("trailing data".into()));
    }
    Ok(Checkpoint {
        epoch,
        source_partition_offsets: offsets,
        window_hydration_state: windows,
        dbsp_snapshot_meta: meta,
    })
}
fn decode_ipc(data: Bytes) -> Result<Vec<RecordBatch>, CheckpointError> {
    let buffer = if (data.as_ptr() as usize).is_multiple_of(64) {
        Buffer::from(data)
    } else {
        Buffer::from_slice_ref(data.as_ref())
    };
    if buffer.len() < 10 {
        return Err(CheckpointError::Invalid("short IPC".into()));
    }
    let end = buffer.len() - 10;
    let footer_len = read_footer_length(
        buffer[end..]
            .try_into()
            .map_err(|_| CheckpointError::Invalid("invalid trailer".into()))?,
    )?;
    let start = end
        .checked_sub(footer_len)
        .ok_or_else(|| CheckpointError::Invalid("invalid footer".into()))?;
    let footer =
        root_as_footer(&buffer[start..end]).map_err(|e| CheckpointError::Invalid(e.to_string()))?;
    let schema =
        Arc::new(fb_to_schema(footer.schema().ok_or_else(|| {
            CheckpointError::Invalid("missing schema".into())
        })?));
    let mut decoder = FileDecoder::new(schema, footer.version());
    let slice = |block: &arrow_ipc::Block| -> Result<Buffer, CheckpointError> {
        let offset = usize::try_from(block.offset())
            .map_err(|_| CheckpointError::Invalid("bad offset".into()))?;
        let len = usize::try_from(block.bodyLength())
            .ok()
            .and_then(|a| {
                usize::try_from(block.metaDataLength())
                    .ok()
                    .and_then(|b| a.checked_add(b))
            })
            .ok_or_else(|| CheckpointError::Invalid("bad block".into()))?;
        if offset.checked_add(len).is_none_or(|e| e > buffer.len()) {
            return Err(CheckpointError::Invalid("bad block".into()));
        }
        Ok(buffer.slice_with_length(offset, len))
    };
    for block in footer.dictionaries().iter().flatten() {
        decoder.read_dictionary(block, &slice(block)?)?;
    }
    let mut decoded = Vec::new();
    for block in footer.recordBatches().iter().flatten() {
        let batch = decoder
            .read_record_batch(block, &slice(block)?)?
            .ok_or_else(|| CheckpointError::Invalid("missing batch".into()))?;
        decoded.push(batch);
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aligned_ipc_shares_backing() {
        use arrow::array::{Array, Int64Array};
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as Arc<dyn Array>,
        )])
        .unwrap();
        let mut ipc = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut ipc, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let mut storage = vec![0u8; ipc.len() + 64];
        let offset = (64 - storage.as_ptr() as usize % 64) % 64;
        storage[offset..offset + ipc.len()].copy_from_slice(&ipc);
        let bytes = Bytes::from(storage).slice(offset..offset + ipc.len());
        let start = bytes.as_ptr() as usize;
        let decoded = decode_ipc(bytes).unwrap();
        assert_eq!(decoded.len(), 1);
        let ptr = decoded[0].column(0).to_data().buffers()[0].as_ptr() as usize;
        assert!(ptr >= start && ptr < start + ipc.len());
        assert_eq!(decoded[0], batch);
    }
    #[test]
    fn decodes_empty_and_multi_batch_ipc() {
        use arrow::array::{Array, Int64Array};
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut empty_ipc = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut empty_ipc, &schema).unwrap();
            writer.finish().unwrap();
        }
        assert!(decode_ipc(Bytes::from(empty_ipc)).unwrap().is_empty());

        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2])) as Arc<dyn Array>],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![3, 4])) as Arc<dyn Array>],
        )
        .unwrap();
        let mut multi_ipc = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut multi_ipc, &schema).unwrap();
            writer.write(&b1).unwrap();
            writer.write(&b2).unwrap();
            writer.finish().unwrap();
        }
        assert_eq!(decode_ipc(Bytes::from(multi_ipc)).unwrap(), vec![b1, b2]);
    }
    #[test]
    fn rejects_corrupt_and_unknown_data() {
        assert!(decode(Bytes::from_static(b"TUNDRA02")).is_err());
        assert!(decode(Bytes::from_static(b"TUNDRA01")).is_err());
        assert!(decode_ipc(Bytes::from_static(b"bad")).is_err());
    }
}
