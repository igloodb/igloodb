//! Financial dataflow implementation.
mod decode;
mod engine;
mod risk;

use crate::{pipeline::PipelineError, source::FeedBatch};
use arrow::record_batch::RecordBatch;
use std::{collections::BTreeMap, path::Path};

pub(crate) struct FinanceCircuit;
impl FinanceCircuit {
    pub(crate) fn open(
        _base_ccy: &str,
        _storage_path: &Path,
        _snapshot_id: Option<&str>,
    ) -> Result<Self, PipelineError> {
        Err(PipelineError::Circuit(
            "financial circuit is not implemented".into(),
        ))
    }
    pub(crate) fn advance(
        &mut self,
        _batch: Option<&FeedBatch>,
        _event_cutoff: i64,
        _ingest_cutoff: i64,
    ) -> Result<BTreeMap<String, Vec<RecordBatch>>, PipelineError> {
        Err(PipelineError::Circuit(
            "financial circuit is not implemented".into(),
        ))
    }
    pub(crate) fn snapshot(&mut self) -> Result<String, PipelineError> {
        Err(PipelineError::Circuit(
            "financial circuit is not implemented".into(),
        ))
    }
}
