//! Incremental, ordered execution groups retained by DBSP.
use crate::pipeline::PipelineError;
use dbsp::{
    algebra::Semigroup,
    circuit::{
        CircuitConfig, CircuitStorageConfig, StorageCacheConfig, StorageConfig, StorageOptions,
    },
    operator::{Fold, IndexedZSetHandle, OutputHandle},
    typed_batch::{IndexedZSetReader, OrdIndexedZSet, SpineSnapshot},
    utils::{Tup2, Tup3, Tup5},
    DBSPHandle, Runtime,
};
use std::path::Path;

pub(super) type PositionKey = Tup3<String, String, String>;
pub(super) type Trade = Tup5<i64, String, i8, i128, i128>;
type TradeGroup = Vec<Trade>;
type Groups = OrdIndexedZSet<PositionKey, TradeGroup>;

#[derive(Clone)]
struct Merge;
impl Semigroup<TradeGroup> for Merge {
    fn combine(left: &TradeGroup, right: &TradeGroup) -> TradeGroup {
        let mut combined = left.clone();
        combined.extend(right.iter().cloned());
        combined.sort();
        combined
    }
}

pub(super) struct Engine {
    runtime: DBSPHandle,
    input: IndexedZSetHandle<PositionKey, Trade>,
    output: OutputHandle<SpineSnapshot<Groups>>,
}
impl Engine {
    pub(super) fn open(path: &Path, snapshot_id: Option<&str>) -> Result<Self, PipelineError> {
        let checkpoint = snapshot_id
            .map(str::parse)
            .transpose()
            .map_err(|e| PipelineError::Circuit(format!("invalid DBSP checkpoint ID: {e}")))?;
        let storage = CircuitStorageConfig::for_config(
            StorageConfig {
                path: path.to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions {
                min_storage_bytes: Some(0),
                ..StorageOptions::default()
            },
        )
        .map_err(|e| PipelineError::Circuit(e.to_string()))?
        .with_init_checkpoint(checkpoint);
        let config = CircuitConfig::with_workers(1).with_storage(Some(storage));
        let (runtime, (input, output)) = Runtime::init_circuit(config, |circuit| {
            let (fills, input) = circuit.add_input_indexed_zset::<PositionKey, Trade>();
            fills.set_persistent_id(Some("fills"));
            let grouped: dbsp::Stream<_, Groups> =
                fills.aggregate_generic(Fold::<Trade, TradeGroup, Merge, _>::new(
                    Vec::new(),
                    |acc, trade, weight| {
                        if weight > 0 {
                            for _ in 0..weight {
                                acc.push(trade.clone());
                            }
                        }
                    },
                ));
            grouped.set_persistent_id(Some("ordered-fills"));
            let output = grouped.accumulate_output_persistent(Some("position-groups"));
            Ok((input, output))
        })
        .map_err(|e| PipelineError::Circuit(e.to_string()))?;
        Ok(Self {
            runtime,
            input,
            output,
        })
    }
    pub(super) fn step(
        &mut self,
        changes: &mut Vec<Tup2<PositionKey, Tup2<Trade, i64>>>,
    ) -> Result<Vec<(PositionKey, TradeGroup, i64)>, PipelineError> {
        self.input.append(changes);
        self.runtime
            .transaction()
            .map_err(|e| PipelineError::Circuit(e.to_string()))?;
        let batches = self.output.take_from_all();
        Ok(SpineSnapshot::<Groups>::concat(&batches)
            .consolidate()
            .iter()
            .collect())
    }
    pub(super) fn snapshot(&mut self) -> Result<String, PipelineError> {
        self.runtime
            .checkpoint()
            .run()
            .map(|c| c.uuid.to_string())
            .map_err(|e| PipelineError::Circuit(e.to_string()))
    }
}
