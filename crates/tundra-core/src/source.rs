//! Source boundaries use exclusive offsets: an offset in a checkpoint is the
//! next offset to consume, and acknowledgements may only include durable data.
use std::collections::BTreeMap;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use tokio::sync::mpsc::Receiver;

use crate::{checkpoint::SourcePartition, pipeline::PipelineError};

#[derive(Debug, Clone)]
pub struct FeedBatch {
    pub partition: SourcePartition,
    pub offset: i64,
    pub relation: String,
    pub batch: RecordBatch,
}
impl FeedBatch {
    pub fn new(
        partition: SourcePartition,
        offset: i64,
        relation: impl Into<String>,
        batch: RecordBatch,
    ) -> Self {
        Self {
            partition,
            offset,
            relation: relation.into(),
            batch,
        }
    }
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
    fn set_watermark_floor(&mut self, _event_watermark: i64, _ingest_watermark: i64) {}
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
    min_watermark_floor: Option<(i64, i64)>,
    watermark_floor: Option<(i64, i64)>,
    acknowledged: BTreeMap<SourcePartition, i64>,
}
impl InMemorySource {
    pub fn new(events: Vec<SourceEvent>) -> Self {
        Self {
            events,
            cursor: 0,
            offsets: BTreeMap::new(),
            min_watermark_floor: None,
            watermark_floor: None,
            acknowledged: BTreeMap::new(),
        }
    }
    pub fn acknowledged_offsets(&self) -> &BTreeMap<SourcePartition, i64> {
        &self.acknowledged
    }
}
fn visible(
    event: &SourceEvent,
    offsets: &BTreeMap<SourcePartition, i64>,
    watermark_floor: Option<(i64, i64)>,
) -> bool {
    match event {
        SourceEvent::Batch(batch) => batch.offset >= *offsets.get(&batch.partition).unwrap_or(&0),
        SourceEvent::Watermark {
            event_ts,
            ingest_ts,
        } => match watermark_floor {
            Some((floor_event, floor_ingest)) => {
                *event_ts > floor_event || *ingest_ts > floor_ingest
            }
            None => true,
        },
        SourceEvent::Progress {
            partition, offset, ..
        } => *offset >= *offsets.get(partition).unwrap_or(&0),
    }
}
fn advance_watermark_floor(floor: &mut Option<(i64, i64)>, event: &SourceEvent) {
    let (event_ts, ingest_ts) = match event {
        SourceEvent::Watermark {
            event_ts,
            ingest_ts,
        }
        | SourceEvent::Progress {
            event_ts,
            ingest_ts,
            ..
        } => (*event_ts, *ingest_ts),
        SourceEvent::Batch(_) => return,
    };
    *floor = Some(match *floor {
        Some((e, i)) => (e.max(event_ts), i.max(ingest_ts)),
        None => (event_ts, ingest_ts),
    });
}
#[async_trait]
impl Source for InMemorySource {
    async fn seek(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        self.offsets = offsets.clone();
        self.cursor = 0;
        self.watermark_floor = self.min_watermark_floor;
        Ok(())
    }
    fn set_watermark_floor(&mut self, event_watermark: i64, ingest_watermark: i64) {
        let next = Some(match self.min_watermark_floor {
            Some((e, i)) => (e.max(event_watermark), i.max(ingest_watermark)),
            None => (event_watermark, ingest_watermark),
        });
        self.min_watermark_floor = next;
        self.watermark_floor = Some(match self.watermark_floor {
            Some((e, i)) => (e.max(event_watermark), i.max(ingest_watermark)),
            None => (event_watermark, ingest_watermark),
        });
    }
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        while let Some(event) = self.events.get(self.cursor) {
            self.cursor += 1;
            if visible(event, &self.offsets, self.watermark_floor) {
                let event = event.clone();
                advance_watermark_floor(&mut self.watermark_floor, &event);
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
    async fn acknowledge(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        for (partition, offset) in offsets {
            self.acknowledged
                .entry(partition.clone())
                .and_modify(|prev| *prev = (*prev).max(*offset))
                .or_insert(*offset);
        }
        Ok(())
    }
}

/// A channel cannot rewind its producer; the producer must start at the
/// supplied checkpoint boundary. Already queued older batches and stale
/// watermarks are filtered.
pub struct ChannelSource {
    receiver: Receiver<SourceEvent>,
    offsets: BTreeMap<SourcePartition, i64>,
    watermark_floor: Option<(i64, i64)>,
}
impl ChannelSource {
    pub fn new(receiver: Receiver<SourceEvent>) -> Self {
        Self {
            receiver,
            offsets: BTreeMap::new(),
            watermark_floor: None,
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
    fn set_watermark_floor(&mut self, event_watermark: i64, ingest_watermark: i64) {
        self.watermark_floor = Some(match self.watermark_floor {
            Some((e, i)) => (e.max(event_watermark), i.max(ingest_watermark)),
            None => (event_watermark, ingest_watermark),
        });
    }
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        while let Some(event) = self.receiver.recv().await {
            if visible(&event, &self.offsets, self.watermark_floor) {
                advance_watermark_floor(&mut self.watermark_floor, &event);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn channel_source_filters_stale_watermarks_after_seek() {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let p = SourcePartition {
            topic: "t".into(),
            partition: 0,
        };
        tx.send(SourceEvent::Progress {
            partition: p.clone(),
            offset: 1,
            event_ts: 10,
            ingest_ts: 10,
        })
        .await
        .unwrap();
        tx.send(SourceEvent::Watermark {
            event_ts: 5,
            ingest_ts: 5,
        })
        .await
        .unwrap();
        tx.send(SourceEvent::Watermark {
            event_ts: 10,
            ingest_ts: 10,
        })
        .await
        .unwrap();
        tx.send(SourceEvent::Watermark {
            event_ts: 12,
            ingest_ts: 12,
        })
        .await
        .unwrap();
        drop(tx);

        let mut source = ChannelSource::new(rx);
        source.set_watermark_floor(10, 10);
        source.seek(&BTreeMap::from([(p, 2)])).await.unwrap();
        let next = source.next().await.unwrap().unwrap();
        assert!(matches!(
            next,
            SourceEvent::Watermark {
                event_ts: 12,
                ingest_ts: 12
            }
        ));
        assert!(source.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn in_memory_source_acknowledge_keeps_per_partition_max() {
        let p0 = SourcePartition {
            topic: "t".into(),
            partition: 0,
        };
        let p1 = SourcePartition {
            topic: "t".into(),
            partition: 1,
        };
        let mut source = InMemorySource::new(Vec::new());
        source
            .acknowledge(&BTreeMap::from([(p0.clone(), 5), (p1.clone(), 3)]))
            .await
            .unwrap();
        source
            .acknowledge(&BTreeMap::from([(p0.clone(), 2)]))
            .await
            .unwrap();
        assert_eq!(
            source.acknowledged_offsets(),
            &BTreeMap::from([(p0, 5), (p1, 3)])
        );
    }

    #[tokio::test]
    async fn in_memory_source_seek_resets_transient_watermark_floor() {
        let mut source = InMemorySource::new(vec![SourceEvent::Watermark {
            event_ts: 10,
            ingest_ts: 10,
        }]);
        assert!(matches!(
            source.next().await.unwrap(),
            Some(SourceEvent::Watermark {
                event_ts: 10,
                ingest_ts: 10
            })
        ));
        assert!(source.next().await.unwrap().is_none());

        // Rewinding to empty offsets must replay the watermark instead of filtering it.
        source.seek(&BTreeMap::new()).await.unwrap();
        assert!(matches!(
            source.next().await.unwrap(),
            Some(SourceEvent::Watermark {
                event_ts: 10,
                ingest_ts: 10
            })
        ));
    }
}
