//! Durable ingestion and atomic publication for stateful streaming workloads.
use std::{collections::BTreeMap, num::NonZeroUsize};

use arrow::record_batch::RecordBatch;
use igloo_storage::LiveTableSet;

use crate::{
    checkpoint::{Checkpoint, SlateCheckpointStore, SourcePartition, StateSnapshotMeta},
    source::{Source, SourceEvent},
    workload::{Workload, WorkloadFactory, WorkloadRecovery},
};

#[derive(Debug, thiserror::Error)]
pub enum PipelineError {
    #[error("checkpoint: {0}")]
    Checkpoint(#[from] crate::checkpoint::CheckpointError),
    #[error("Arrow: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("source: {0}")]
    Source(String),
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("workload: {0}")]
    Workload(String),
}

#[derive(Debug, Clone, Copy)]
pub struct PipelineConfig {
    pub checkpoint_every_batches: NonZeroUsize,
}

impl PipelineConfig {
    pub fn new(checkpoint_every_batches: NonZeroUsize) -> Self {
        Self {
            checkpoint_every_batches,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunStats {
    pub processed_batches: u64,
    pub processed_rows: u64,
    pub duplicate_batches: u64,
}

pub struct TundraPipeline<W: Workload> {
    config: PipelineConfig,
    checkpoint: SlateCheckpointStore,
    tables: LiveTableSet,
    workload: W,
    offsets: BTreeMap<SourcePartition, i64>,
    epoch: u64,
    step: u64,
    event_watermark: i64,
    ingest_watermark: i64,
    pending: usize,
    pending_views: Option<BTreeMap<String, Vec<RecordBatch>>>,
    failed: bool,
}

impl<W: Workload> TundraPipeline<W> {
    /// Opens a pipeline using an existing [`LiveTableSet`] (for example one
    /// already registered with IglooDB for SQL/Flight/MCP serving).
    pub async fn open<F: WorkloadFactory<Workload = W>>(
        config: PipelineConfig,
        checkpoint: SlateCheckpointStore,
        factory: &F,
        tables: LiveTableSet,
    ) -> Result<Self, PipelineError> {
        let restored = checkpoint.load_latest().await?;
        let (offsets, epoch, step, event_watermark, ingest_watermark, snapshot_id, state) =
            match restored {
                Some(c) => (
                    c.source_partition_offsets,
                    c.epoch,
                    c.state_snapshot_meta.step,
                    c.state_snapshot_meta.event_watermark,
                    c.state_snapshot_meta.ingest_watermark,
                    Some(c.state_snapshot_meta.snapshot_id),
                    Some(c.workload_state),
                ),
                None => (BTreeMap::new(), 0, 0, i64::MIN, i64::MIN, None, None),
            };
        let recovery = snapshot_id
            .as_deref()
            .zip(state.as_ref())
            .map(|(snapshot_id, state)| WorkloadRecovery {
                snapshot_id,
                state,
                epoch,
                step,
                event_watermark,
                ingest_watermark,
            });
        let mut workload = factory.open(recovery)?;
        if workload.output_schemas() != tables.schemas() {
            return Err(PipelineError::Invalid(
                "live table schemas do not match workload output schemas".into(),
            ));
        }
        let views = workload.advance(None, event_watermark, ingest_watermark)?;
        tables
            .publish(epoch, views)
            .map_err(|e| PipelineError::Invalid(e.to_string()))?;
        Ok(Self {
            config,
            checkpoint,
            tables,
            workload,
            offsets,
            epoch,
            step,
            event_watermark,
            ingest_watermark,
            pending: 0,
            pending_views: None,
            failed: false,
        })
    }

    /// Opens a pipeline and allocates a fresh [`LiveTableSet`] from the
    /// workload's declared output schemas.
    pub async fn open_tables<F: WorkloadFactory<Workload = W>>(
        config: PipelineConfig,
        checkpoint: SlateCheckpointStore,
        factory: &F,
    ) -> Result<Self, PipelineError> {
        let tables = LiveTableSet::try_new(factory.output_schemas())
            .map_err(|e| PipelineError::Invalid(e.to_string()))?;
        Self::open(config, checkpoint, factory, tables).await
    }

    pub fn tables(&self) -> &LiveTableSet {
        &self.tables
    }

    pub fn workload(&self) -> &W {
        &self.workload
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn watermarks(&self) -> (i64, i64) {
        (self.event_watermark, self.ingest_watermark)
    }

    fn ensure_live(&self) -> Result<(), PipelineError> {
        if self.failed {
            Err(PipelineError::Workload(
                "pipeline is stopped after a failed mutation; reopen from checkpoint".into(),
            ))
        } else {
            Ok(())
        }
    }

    pub async fn run(&mut self, source: &mut dyn Source) -> Result<RunStats, PipelineError> {
        self.ensure_live()?;
        source.set_watermark_floor(self.event_watermark, self.ingest_watermark);
        source.seek(&self.offsets).await?;
        let mut stats = RunStats::default();
        while let Some(event) = source.next().await? {
            let batch_rows = match &event {
                SourceEvent::Batch(b) => Some(b.batch.num_rows() as u64),
                _ => None,
            };
            let applied = self.apply_inner(event)?;
            if let Some(rows) = batch_rows {
                if applied {
                    stats.processed_batches = stats.processed_batches.saturating_add(1);
                    stats.processed_rows = stats.processed_rows.saturating_add(rows);
                } else {
                    stats.duplicate_batches = stats.duplicate_batches.saturating_add(1);
                }
            }
            if applied && self.pending >= self.config.checkpoint_every_batches.get() {
                self.checkpoint().await?;
                // Source acknowledgement happens only after durable checkpointing and
                // publication; an ack error leaves `self.failed == false` so `run`
                // can be safely retried from the already-durable offsets.
                source.acknowledge(&self.offsets).await?;
            }
        }
        if self.pending > 0 {
            self.checkpoint().await?;
        }
        if !self.offsets.is_empty() {
            source.acknowledge(&self.offsets).await?;
        }
        Ok(stats)
    }

    pub async fn apply(&mut self, event: SourceEvent) -> Result<(), PipelineError> {
        self.apply_inner(event).map(|_| ())
    }

    fn apply_inner(&mut self, event: SourceEvent) -> Result<bool, PipelineError> {
        self.ensure_live()?;
        if let SourceEvent::Watermark {
            event_ts,
            ingest_ts,
        } = &event
        {
            if *event_ts <= self.event_watermark && *ingest_ts <= self.ingest_watermark {
                return Ok(false);
            }
        }
        let identity = match &event {
            SourceEvent::Batch(b) => Some((&b.partition, b.offset)),
            SourceEvent::Progress {
                partition, offset, ..
            } => Some((partition, *offset)),
            SourceEvent::Watermark { .. } => None,
        };
        let next = if let Some((partition, offset)) = identity {
            if offset < 0 {
                return Err(PipelineError::Invalid("negative source offset".into()));
            }
            if offset < *self.offsets.get(partition).unwrap_or(&0) {
                return Ok(false);
            }
            Some((
                partition.clone(),
                offset
                    .checked_add(1)
                    .ok_or_else(|| PipelineError::Invalid("source offset overflow".into()))?,
            ))
        } else {
            None
        };
        let (event_watermark, ingest_watermark) = match &event {
            SourceEvent::Watermark {
                event_ts,
                ingest_ts,
            }
            | SourceEvent::Progress {
                event_ts,
                ingest_ts,
                ..
            } => (*event_ts, *ingest_ts),
            SourceEvent::Batch(b) => {
                self.workload.validate_input(&b.relation, &b.batch)?;
                (self.event_watermark, self.ingest_watermark)
            }
        };
        if event_watermark < self.event_watermark || ingest_watermark < self.ingest_watermark {
            return Err(PipelineError::Invalid("watermark regressed".into()));
        }
        let step = self
            .step
            .checked_add(1)
            .ok_or_else(|| PipelineError::Invalid("step overflow".into()))?;
        let pending = self
            .pending
            .checked_add(1)
            .ok_or_else(|| PipelineError::Invalid("pending event count overflow".into()))?;
        let batch = match &event {
            SourceEvent::Batch(b) => Some(b),
            _ => None,
        };
        self.failed = true;
        let views = self
            .workload
            .advance(batch, event_watermark, ingest_watermark)?;
        self.pending_views = Some(views);
        if let Some((partition, offset)) = next {
            self.offsets.insert(partition, offset);
        }
        self.step = step;
        self.pending = pending;
        self.event_watermark = event_watermark;
        self.ingest_watermark = ingest_watermark;
        self.failed = false;
        Ok(true)
    }

    pub async fn checkpoint(&mut self) -> Result<(), PipelineError> {
        self.ensure_live()?;
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or_else(|| PipelineError::Invalid("epoch overflow".into()))?;
        self.failed = true;
        if self.pending_views.is_none() {
            let views = self
                .workload
                .advance(None, self.event_watermark, self.ingest_watermark)?;
            self.pending_views = Some(views);
        }
        let snapshot = self.workload.snapshot()?;
        let checkpoint = Checkpoint {
            epoch,
            source_partition_offsets: self.offsets.clone(),
            workload_state: snapshot.state,
            state_snapshot_meta: StateSnapshotMeta {
                snapshot_id: snapshot.snapshot_id,
                step: self.step,
                event_watermark: self.event_watermark,
                ingest_watermark: self.ingest_watermark,
            },
        };
        self.checkpoint.commit(&checkpoint).await?;
        let views = self
            .pending_views
            .take()
            .ok_or_else(|| PipelineError::Workload("missing pending views".into()))?;
        self.tables
            .publish(epoch, views)
            .map_err(|e| PipelineError::Invalid(e.to_string()))?;
        self.epoch = epoch;
        self.pending = 0;
        self.failed = false;
        Ok(())
    }
}
