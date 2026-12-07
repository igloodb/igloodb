//! Durable ingestion and atomic publication of finance views.
use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf};

use arrow::datatypes::SchemaRef;
use igloo_storage::LiveTableSet;

use crate::{
    checkpoint::{Checkpoint, DbspSnapshotMeta, SlateCheckpointStore, SourcePartition},
    circuit::FinanceCircuit,
    schema::Relation,
    source::{Source, SourceEvent},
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
    #[error("finance: {0}")]
    Finance(#[from] crate::finance::FinanceError),
    #[error("circuit: {0}")]
    Circuit(String),
}

pub struct PipelineConfig {
    pub base_ccy: String,
    pub checkpoint_every_batches: NonZeroUsize,
    pub dbsp_storage_path: PathBuf,
}

pub fn view_schemas() -> BTreeMap<String, SchemaRef> {
    [
        Relation::LivePositions,
        Relation::BookPnlRollup,
        Relation::LimitBreaches,
    ]
    .into_iter()
    .map(|r| (r.name().to_owned(), r.schema()))
    .collect()
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunStats {
    pub processed_batches: u64,
    pub processed_rows: u64,
    pub duplicate_batches: u64,
}

pub struct TundraPipeline {
    config: PipelineConfig,
    checkpoint: SlateCheckpointStore,
    tables: LiveTableSet,
    circuit: FinanceCircuit,
    offsets: BTreeMap<SourcePartition, i64>,
    epoch: u64,
    step: u64,
    event_watermark: i64,
    ingest_watermark: i64,
    pending: usize,
    failed: bool,
}

impl TundraPipeline {
    pub async fn open(
        config: PipelineConfig,
        checkpoint: SlateCheckpointStore,
        tables: LiveTableSet,
    ) -> Result<Self, PipelineError> {
        let restored = checkpoint.load_latest().await?;
        let mut circuit = FinanceCircuit::open(
            &config.base_ccy,
            &config.dbsp_storage_path,
            restored
                .as_ref()
                .map(|c| c.dbsp_snapshot_meta.snapshot_id.as_str()),
        )?;
        let (offsets, epoch, step, event_watermark, ingest_watermark) = match restored {
            Some(c) => (
                c.source_partition_offsets,
                c.epoch,
                c.dbsp_snapshot_meta.step,
                c.dbsp_snapshot_meta.event_watermark,
                c.dbsp_snapshot_meta.ingest_watermark,
            ),
            None => (BTreeMap::new(), 0, 0, i64::MIN, i64::MIN),
        };
        let views = circuit.advance(None, event_watermark, ingest_watermark)?;
        tables
            .publish(epoch, views)
            .map_err(|e| PipelineError::Invalid(e.to_string()))?;
        Ok(Self {
            config,
            checkpoint,
            tables,
            circuit,
            offsets,
            epoch,
            step,
            event_watermark,
            ingest_watermark,
            pending: 0,
            failed: false,
        })
    }

    fn ensure_live(&self) -> Result<(), PipelineError> {
        if self.failed {
            Err(PipelineError::Circuit(
                "pipeline is stopped after a failed mutation; reopen from checkpoint".into(),
            ))
        } else {
            Ok(())
        }
    }

    pub async fn run(&mut self, source: &mut dyn Source) -> Result<RunStats, PipelineError> {
        self.ensure_live()?;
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
                b.relation.validate(&b.batch)?;
                (self.event_watermark, self.ingest_watermark)
            }
        };
        if event_watermark < self.event_watermark || ingest_watermark < self.ingest_watermark {
            return Err(PipelineError::Invalid("watermark regressed".into()));
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or_else(|| PipelineError::Invalid("epoch overflow".into()))?;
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
            .circuit
            .advance(batch, event_watermark, ingest_watermark)?;
        self.tables
            .publish(epoch, views)
            .map_err(|e| PipelineError::Invalid(e.to_string()))?;
        if let Some((partition, offset)) = next {
            self.offsets.insert(partition, offset);
        }
        self.epoch = epoch;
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
        let snapshot_id = self.circuit.snapshot()?;
        let checkpoint = Checkpoint {
            epoch,
            source_partition_offsets: self.offsets.clone(),
            window_hydration_state: BTreeMap::new(),
            dbsp_snapshot_meta: DbspSnapshotMeta {
                snapshot_id,
                step: self.step,
                event_watermark: self.event_watermark,
                ingest_watermark: self.ingest_watermark,
            },
        };
        self.checkpoint.commit(&checkpoint).await?;
        self.epoch = epoch;
        self.pending = 0;
        self.failed = false;
        Ok(())
    }
}
