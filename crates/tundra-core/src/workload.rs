//! Workload abstraction separating Tundra's streaming runtime from domain logic.
use std::collections::BTreeMap;

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};

use crate::{pipeline::PipelineError, source::FeedBatch};

/// Validates that `batch` matches `expected` schema and non-nullable constraints.
pub fn validate_batch_schema(
    expected: &SchemaRef,
    relation: &str,
    batch: &RecordBatch,
) -> Result<(), PipelineError> {
    if batch.schema().as_ref() != expected.as_ref() {
        return Err(PipelineError::Arrow(arrow::error::ArrowError::SchemaError(
            format!("invalid schema for {relation}"),
        )));
    }
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && column.null_count() != 0 {
            return Err(PipelineError::Arrow(
                arrow::error::ArrowError::InvalidArgumentError(format!("null in {}", field.name())),
            ));
        }
    }
    Ok(())
}

/// Durable workload state recovered from a checkpoint when reopening a pipeline.
#[derive(Debug, Clone)]
pub struct WorkloadRecovery<'a> {
    pub snapshot_id: &'a str,
    pub state: &'a BTreeMap<String, Vec<RecordBatch>>,
    pub epoch: u64,
    pub step: u64,
    pub event_watermark: i64,
    pub ingest_watermark: i64,
}

/// Durable workload state captured during a pipeline checkpoint.
#[derive(Debug, Default, Clone)]
pub struct WorkloadSnapshot {
    pub snapshot_id: String,
    pub state: BTreeMap<String, Vec<RecordBatch>>,
}

/// Stateful streaming computation driven by [`crate::pipeline::TundraPipeline`].
pub trait Workload: Send {
    /// Input relation schemas accepted by this workload, keyed by relation name.
    fn input_schemas(&self) -> &BTreeMap<String, SchemaRef>;

    /// Output table schemas published by this workload, keyed by table name.
    fn output_schemas(&self) -> &BTreeMap<String, SchemaRef>;

    /// Validates an incoming batch for `relation` before applying it.
    fn validate_input(&self, relation: &str, batch: &RecordBatch) -> Result<(), PipelineError> {
        let expected = self.input_schemas().get(relation).ok_or_else(|| {
            PipelineError::Invalid(format!("unsupported input relation {relation}"))
        })?;
        validate_batch_schema(expected, relation, batch)
    }

    /// Advances computation up to `(event_cutoff, ingest_cutoff)` with an
    /// optional input batch and returns batches for every output table.
    fn advance(
        &mut self,
        batch: Option<&FeedBatch>,
        event_cutoff: i64,
        ingest_cutoff: i64,
    ) -> Result<BTreeMap<String, Vec<RecordBatch>>, PipelineError>;

    /// Captures durable workload state to be persisted in the next checkpoint.
    fn snapshot(&mut self) -> Result<WorkloadSnapshot, PipelineError>;
}

impl<W: Workload + ?Sized> Workload for Box<W> {
    fn input_schemas(&self) -> &BTreeMap<String, SchemaRef> {
        (**self).input_schemas()
    }

    fn output_schemas(&self) -> &BTreeMap<String, SchemaRef> {
        (**self).output_schemas()
    }

    fn validate_input(&self, relation: &str, batch: &RecordBatch) -> Result<(), PipelineError> {
        (**self).validate_input(relation, batch)
    }

    fn advance(
        &mut self,
        batch: Option<&FeedBatch>,
        event_cutoff: i64,
        ingest_cutoff: i64,
    ) -> Result<BTreeMap<String, Vec<RecordBatch>>, PipelineError> {
        (**self).advance(batch, event_cutoff, ingest_cutoff)
    }

    fn snapshot(&mut self) -> Result<WorkloadSnapshot, PipelineError> {
        (**self).snapshot()
    }
}

/// Constructs or restores a [`Workload`] instance when opening a pipeline.
pub trait WorkloadFactory: Send + Sync {
    type Workload: Workload;

    /// Input relation schemas accepted by workloads opened from this factory.
    fn input_schemas(&self) -> BTreeMap<String, SchemaRef>;

    /// Output table schemas published by workloads opened from this factory.
    fn output_schemas(&self) -> BTreeMap<String, SchemaRef>;

    /// Opens a fresh workload or restores one from durable checkpoint state.
    fn open(&self, recovery: Option<WorkloadRecovery<'_>>)
        -> Result<Self::Workload, PipelineError>;
}
