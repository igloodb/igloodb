use std::{collections::BTreeMap, num::NonZeroUsize};

use arrow::array::{Array, Decimal128Array};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use igloo_storage::LiveTableSet;
use tempfile::TempDir;
use tundra_core::{
    checkpoint::{SlateCheckpointStore, SourcePartition},
    pipeline::{view_schemas, PipelineConfig, PipelineError, TundraPipeline},
    schema::{fill_event_batch, market_tick_batch, FillEvent, MarketTick, Relation},
    source::{FeedBatch, Source, SourceEvent},
};

struct ReplaySource {
    events: std::vec::IntoIter<SourceEvent>,
    seek: BTreeMap<SourcePartition, i64>,
    acknowledgements: Vec<BTreeMap<SourcePartition, i64>>,
}
#[async_trait]
impl Source for ReplaySource {
    async fn seek(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        self.seek = offsets.clone();
        Ok(())
    }
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        Ok(self.events.next())
    }
    async fn acknowledge(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        self.acknowledgements.push(offsets.clone());
        Ok(())
    }
}
fn source(events: Vec<SourceEvent>) -> ReplaySource {
    ReplaySource {
        events: events.into_iter(),
        seek: BTreeMap::new(),
        acknowledgements: Vec::new(),
    }
}
fn config(dir: &TempDir) -> PipelineConfig {
    PipelineConfig {
        base_ccy: "USD".into(),
        checkpoint_every_batches: NonZeroUsize::new(100).unwrap(),
        dbsp_storage_path: dir.path().join("dbsp"),
    }
}
async fn mark(tables: &LiveTableSet) -> Option<i128> {
    let ctx = SessionContext::new();
    ctx.register_table("positions", tables.table("live_positions").unwrap())
        .unwrap();
    let batches = ctx
        .sql("select net_qty, mark_price from positions")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    let qty = batch
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(qty.value(0), 100_000_000);
    let column = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    if column.is_null(0) {
        None
    } else {
        Some(column.value(0))
    }
}
#[tokio::test]
async fn recovers_future_quote_and_exclusive_offsets() {
    let dir = TempDir::new().unwrap();
    let slate = dir.path().join("slate");
    std::fs::create_dir(&slate).unwrap();
    let url = url::Url::from_directory_path(&slate).unwrap();
    let partition = SourcePartition {
        topic: "feed".into(),
        partition: 0,
    };
    let batch = |offset, relation, batch| {
        SourceEvent::Batch(FeedBatch {
            partition: partition.clone(),
            offset,
            relation,
            batch,
        })
    };
    let fill = fill_event_batch(&[FillEvent {
        trade_id: "t".into(),
        book_id: "b".into(),
        symbol: "X".into(),
        side: 1,
        qty: 100_000_000,
        price: 10_000_000_000,
        ccy: "USD".into(),
        event_ts: 1,
        ingest_ts: 1,
        weight: 1,
    }])
    .unwrap();
    let quote = market_tick_batch(&[MarketTick {
        symbol: "X".into(),
        bid: 19_000_000_000,
        ask: 21_000_000_000,
        mid: 20_000_000_000,
        event_ts: 10,
        ingest_ts: 1,
    }])
    .unwrap();
    let events = vec![
        batch(0, Relation::Fills, fill.clone()),
        batch(0, Relation::Fills, fill),
        batch(1, Relation::MarketTicks, quote),
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 2,
            event_ts: 5,
            ingest_ts: 5,
        },
    ];
    let tables = LiveTableSet::try_new(view_schemas()).unwrap();
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open(config(&dir), store, tables.clone())
        .await
        .unwrap();
    let mut input = source(events);
    let stats = pipeline.run(&mut input).await.unwrap();
    assert_eq!(stats.processed_batches, 2);
    assert_eq!(stats.duplicate_batches, 1);
    assert_eq!(
        input.acknowledgements.last().unwrap().get(&partition),
        Some(&3)
    );
    assert_eq!(mark(&tables).await, None);
    drop(pipeline);
    let tables = LiveTableSet::try_new(view_schemas()).unwrap();
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open(config(&dir), store, tables.clone())
        .await
        .unwrap();
    assert_eq!(mark(&tables).await, None);
    let mut replay = source(vec![
        SourceEvent::Watermark {
            event_ts: 1,
            ingest_ts: 1,
        },
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 2,
            event_ts: 1,
            ingest_ts: 1,
        },
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 3,
            event_ts: 10,
            ingest_ts: 10,
        },
    ]);
    pipeline.run(&mut replay).await.unwrap();
    assert_eq!(replay.seek.get(&partition), Some(&3));
    assert_eq!(
        replay.acknowledgements.last().unwrap().get(&partition),
        Some(&4)
    );
    assert_eq!(mark(&tables).await, Some(20_000_000_000));
}
