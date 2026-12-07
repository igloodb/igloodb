//! Incremental, ordered execution groups retained by DBSP.
use crate::pipeline::PipelineError;
use dbsp::{
    algebra::Semigroup,
    circuit::{
        CircuitConfig, CircuitStorageConfig, StorageCacheConfig, StorageConfig, StorageOptions,
    },
    dynamic::DynData,
    operator::{
        dynamic::aggregate::{DynAggregatorImpl, IncAggregateFactories},
        Fold, IndexedZSetHandle, InputHandle, OutputHandle,
    },
    typed_batch::{IndexedZSetReader, OrdIndexedZSet, SpineSnapshot},
    utils::{Tup2, Tup3, Tup5},
    DBSPHandle, DynZWeight, Runtime, ZWeight,
};
use std::{collections::BTreeMap, path::Path};

pub(super) type PositionKey = Tup3<String, String, String>;
pub(super) type Trade = Tup5<i64, String, i8, i128, i128>;
pub(super) type WeightedTrade = Tup2<Trade, i64>;
pub(super) type TradeGroup = Vec<WeightedTrade>;
type Groups = OrdIndexedZSet<PositionKey, TradeGroup>;

fn insert_weighted(acc: &mut TradeGroup, trade: &Trade, weight: i64) {
    if weight == 0 {
        return;
    }
    match acc.binary_search_by(|entry| entry.0.cmp(trade)) {
        Ok(idx) => {
            acc[idx].1 = acc[idx].1.saturating_add(weight);
            if acc[idx].1 == 0 {
                acc.remove(idx);
            }
        }
        Err(idx) => {
            acc.insert(idx, Tup2(trade.clone(), weight));
        }
    }
}

fn combine_groups(left: &TradeGroup, right: &TradeGroup) -> TradeGroup {
    let mut counts: BTreeMap<Trade, i64> = BTreeMap::new();
    for entry in left.iter().chain(right.iter()) {
        if entry.1 != 0 {
            let slot = counts.entry(entry.0.clone()).or_insert(0);
            *slot = slot.saturating_add(entry.1);
        }
    }
    counts
        .into_iter()
        .filter(|(_, w)| *w != 0)
        .map(|(trade, w)| Tup2(trade, w))
        .collect()
}

#[derive(Clone)]
struct Merge;
impl Semigroup<TradeGroup> for Merge {
    fn combine(left: &TradeGroup, right: &TradeGroup) -> TradeGroup {
        combine_groups(left, right)
    }
}

pub(super) struct Engine {
    runtime: Option<DBSPHandle>,
    input: IndexedZSetHandle<PositionKey, Trade>,
    snapshot_guard: InputHandle<bool>,
    delta_output: OutputHandle<SpineSnapshot<Groups>>,
    full_output: OutputHandle<SpineSnapshot<Groups>>,
}
impl Drop for Engine {
    fn drop(&mut self) {
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            // DBSPHandle owns an internal Tokio runtime; dropping it directly on an
            // async worker thread panics, so shut it down on a plain OS thread.
            let _ = std::thread::spawn(move || {
                let _ = runtime.kill();
            })
            .join();
        } else {
            let _ = runtime.kill();
        }
    }
}
impl Engine {
    fn runtime_mut(&mut self) -> Result<&mut DBSPHandle, PipelineError> {
        self.runtime
            .as_mut()
            .ok_or_else(|| PipelineError::Circuit("DBSP runtime is shut down".into()))
    }
    pub(super) fn open(path: &Path, snapshot_id: Option<&str>) -> Result<Self, PipelineError> {
        std::fs::create_dir_all(path).map_err(|e| {
            PipelineError::Circuit(format!(
                "failed to create DBSP storage directory {}: {e}",
                path.display()
            ))
        })?;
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
        let (runtime, (input, snapshot_guard, delta_output, full_output)) =
            Runtime::init_circuit(config, |circuit| {
                let (fills, input) = circuit.add_input_indexed_zset::<PositionKey, Trade>();
                fills.set_persistent_id(Some("fills"));
                let (guard_stream, snapshot_guard) = circuit.add_input_stream::<bool>();
                let factories =
                    IncAggregateFactories::new::<PositionKey, Trade, ZWeight, TradeGroup>();
                let aggregator = DynAggregatorImpl::<
                    DynData,
                    Trade,
                    (),
                    DynZWeight,
                    ZWeight,
                    _,
                    DynData,
                    DynData,
                >::new(
                    Fold::<Trade, TradeGroup, Merge, _, _>::new(Vec::new(), insert_weighted),
                );
                let grouped: dbsp::Stream<_, Groups> = fills
                    .inner()
                    .dyn_aggregate(Some("ordered-fills"), &factories, &aggregator)
                    .typed();
                grouped.set_persistent_id(Some("ordered-fills"));
                let delta_output = grouped.accumulate_output_persistent(Some("position-groups"));
                let full_output = grouped
                    .integrate_trace()
                    .apply(|spine| spine.ro_snapshot())
                    .output_guarded(&guard_stream);
                Ok((input, snapshot_guard, delta_output, full_output))
            })
            .map_err(|e| PipelineError::Circuit(e.to_string()))?;
        Ok(Self {
            runtime: Some(runtime),
            input,
            snapshot_guard,
            delta_output,
            full_output,
        })
    }

    pub(super) fn snapshot_groups(
        &mut self,
    ) -> Result<Vec<(PositionKey, TradeGroup, i64)>, PipelineError> {
        self.snapshot_guard.set_for_all(true);
        self.runtime_mut()?
            .transaction()
            .map_err(|e| PipelineError::Circuit(e.to_string()))?;
        self.snapshot_guard.set_for_all(false);
        let _ = self.delta_output.take_from_all();
        let batches = self.full_output.take_from_all();
        Ok(SpineSnapshot::<Groups>::concat(&batches)
            .consolidate()
            .iter()
            .collect())
    }

    pub(super) fn step(
        &mut self,
        changes: &mut Vec<Tup2<PositionKey, Tup2<Trade, i64>>>,
    ) -> Result<Vec<(PositionKey, TradeGroup, i64)>, PipelineError> {
        self.snapshot_guard.set_for_all(false);
        self.input.append(changes);
        self.runtime_mut()?
            .transaction()
            .map_err(|e| PipelineError::Circuit(e.to_string()))?;
        let _ = self.full_output.take_from_all();
        let batches = self.delta_output.take_from_all();
        Ok(SpineSnapshot::<Groups>::concat(&batches)
            .consolidate()
            .iter()
            .collect())
    }
    pub(super) fn snapshot(&mut self) -> Result<String, PipelineError> {
        self.runtime_mut()?
            .checkpoint()
            .run()
            .map(|c| c.uuid.to_string())
            .map_err(|e| PipelineError::Circuit(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn key() -> PositionKey {
        Tup3("b1".into(), "AAPL".into(), "USD".into())
    }
    fn trade(ts: i64, id: &str, price: i128) -> Trade {
        Tup5(ts, id.into(), 1, 10, price)
    }

    #[test]
    fn semigroup_and_engine_cancel_retractions_and_restore() {
        let t1 = trade(10, "t1", 100);
        let t2 = trade(20, "t2", 200);
        let merged = Merge::combine(
            &vec![Tup2(t1.clone(), 1), Tup2(t2.clone(), 1)],
            &vec![Tup2(t1.clone(), -1)],
        );
        assert_eq!(merged, vec![Tup2(t2.clone(), 1)]);

        let dir = TempDir::new().unwrap();
        let mut engine = Engine::open(dir.path(), None).unwrap();
        let deltas = engine
            .step(&mut vec![
                Tup2(key(), Tup2(t1.clone(), 1)),
                Tup2(key(), Tup2(t2.clone(), 1)),
            ])
            .unwrap();
        assert_eq!(
            deltas,
            vec![(key(), vec![Tup2(t1.clone(), 1), Tup2(t2.clone(), 1)], 1)]
        );

        let deltas = engine
            .step(&mut vec![Tup2(key(), Tup2(t1.clone(), -1))])
            .unwrap();
        assert!(deltas
            .iter()
            .any(|(k, g, w)| k == &key() && *w == 1 && g == &vec![Tup2(t2.clone(), 1)]));

        let snap = engine.snapshot().unwrap();
        drop(engine);

        let mut restored = Engine::open(dir.path(), Some(&snap)).unwrap();
        assert_eq!(
            restored.snapshot_groups().unwrap(),
            vec![(key(), vec![Tup2(t2.clone(), 1)], 1)]
        );

        let deltas = restored.step(&mut vec![Tup2(key(), Tup2(t2, -1))]).unwrap();
        assert!(deltas.iter().all(|(_, _, w)| *w < 0));
        assert!(restored.snapshot_groups().unwrap().is_empty());
    }
}
