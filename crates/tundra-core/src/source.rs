//! Source boundaries use exclusive offsets: an offset in a checkpoint is the
//! next offset to consume, and acknowledgements may only include durable data.
use std::collections::BTreeMap;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use tokio::sync::mpsc::Receiver;

use crate::{checkpoint::SourcePartition, pipeline::PipelineError, schema::Relation};

#[derive(Debug, Clone)]
pub struct FeedBatch {
    pub partition: SourcePartition,
    pub offset: i64,
    pub relation: Relation,
    pub batch: RecordBatch,
}

#[derive(Debug, Clone)]
pub enum SourceEvent {
    Batch(FeedBatch),
    Watermark {
        event_ts: i64,
        ingest_ts: i64,
    },
    /// A durable, offset-bearing watermark carried by a source partition.
    Progress {
        partition: SourcePartition,
        offset: i64,
        event_ts: i64,
        ingest_ts: i64,
    },
}

#[async_trait]
pub trait Source: Send {
    async fn seek(&mut self, offsets: &BTreeMap<SourcePartition, i64>)
        -> Result<(), PipelineError>;
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError>;
    async fn acknowledge(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError>;
}

/// Replayable source for finite test and simulation datasets.
pub struct InMemorySource {
    events: Vec<SourceEvent>,
    cursor: usize,
    offsets: BTreeMap<SourcePartition, i64>,
    acknowledged: BTreeMap<SourcePartition, i64>,
}
impl InMemorySource {
    pub fn new(events: Vec<SourceEvent>) -> Self {
        Self {
            events,
            cursor: 0,
            offsets: BTreeMap::new(),
            acknowledged: BTreeMap::new(),
        }
    }
    pub fn acknowledged_offsets(&self) -> &BTreeMap<SourcePartition, i64> {
        &self.acknowledged
    }
}
fn visible(event: &SourceEvent, offsets: &BTreeMap<SourcePartition, i64>) -> bool {
    match event {
        SourceEvent::Batch(batch) => batch.offset >= *offsets.get(&batch.partition).unwrap_or(&0),
        SourceEvent::Watermark { .. } => true,
        SourceEvent::Progress {
            partition, offset, ..
        } => *offset >= *offsets.get(partition).unwrap_or(&0),
    }
}
#[async_trait]
impl Source for InMemorySource {
    async fn seek(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        self.offsets = offsets.clone();
        self.cursor = 0;
        Ok(())
    }
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        while let Some(event) = self.events.get(self.cursor) {
            self.cursor += 1;
            if visible(event, &self.offsets) {
                return Ok(Some(event.clone()));
            }
        }
        Ok(None)
    }
    async fn acknowledge(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        self.acknowledged = offsets.clone();
        Ok(())
    }
}

/// A channel cannot rewind its producer; the producer must start at the
/// supplied checkpoint boundary. Already queued older batches are filtered.
pub struct ChannelSource {
    receiver: Receiver<SourceEvent>,
    offsets: BTreeMap<SourcePartition, i64>,
}
impl ChannelSource {
    pub fn new(receiver: Receiver<SourceEvent>) -> Self {
        Self {
            receiver,
            offsets: BTreeMap::new(),
        }
    }
}
#[async_trait]
impl Source for ChannelSource {
    async fn seek(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        self.offsets = offsets.clone();
        Ok(())
    }
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        while let Some(event) = self.receiver.recv().await {
            if visible(&event, &self.offsets) {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
    async fn acknowledge(
        &mut self,
        _offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        Ok(())
    }
}
