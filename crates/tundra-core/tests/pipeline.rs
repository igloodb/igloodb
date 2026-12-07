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

#[tokio::test]
async fn live_tables_do_not_publish_uncommitted_batches() {
    let dir = TempDir::new().unwrap();
    let slate = dir.path().join("slate");
    std::fs::create_dir(&slate).unwrap();
    let url = url::Url::from_directory_path(&slate).unwrap();
    let partition = SourcePartition {
        topic: "feed".into(),
        partition: 0,
    };
    let fill = fill_event_batch(&[FillEvent {
        trade_id: "t1".into(),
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
    let tables = LiveTableSet::try_new(view_schemas()).unwrap();
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open(config(&dir), store, tables.clone())
        .await
        .unwrap();

    pipeline
        .apply(SourceEvent::Batch(FeedBatch {
            partition: partition.clone(),
            offset: 0,
            relation: Relation::Fills,
            batch: fill,
        }))
        .await
        .unwrap();
    pipeline
        .apply(SourceEvent::Progress {
            partition,
            offset: 1,
            event_ts: 5,
            ingest_ts: 5,
        })
        .await
        .unwrap();

    // Readers must not see uncommitted state before checkpoint succeeds.
    let ctx = SessionContext::new();
    ctx.register_table("positions", tables.table("live_positions").unwrap())
        .unwrap();
    let rows: usize = ctx
        .sql("select * from positions")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(rows, 0);

    pipeline.checkpoint().await.unwrap();
    assert_eq!(mark(&tables).await, None);
}

struct FlakyAckSource {
    events: std::vec::IntoIter<SourceEvent>,
    fail_acks_remaining: usize,
    acknowledgements: Vec<BTreeMap<SourcePartition, i64>>,
}

#[async_trait]
impl Source for FlakyAckSource {
    async fn seek(
        &mut self,
        _offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        Ok(())
    }
    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        Ok(self.events.next())
    }
    async fn acknowledge(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        if self.fail_acks_remaining > 0 {
            self.fail_acks_remaining -= 1;
            return Err(PipelineError::Source("transient ack failure".into()));
        }
        self.acknowledgements.push(offsets.clone());
        Ok(())
    }
}

#[tokio::test]
async fn acknowledge_failure_is_retryable_after_checkpoint() {
    let dir = TempDir::new().unwrap();
    let slate = dir.path().join("slate");
    std::fs::create_dir(&slate).unwrap();
    let url = url::Url::from_directory_path(&slate).unwrap();
    let partition = SourcePartition {
        topic: "feed".into(),
        partition: 0,
    };
    let fill = fill_event_batch(&[FillEvent {
        trade_id: "t1".into(),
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
    let tables = LiveTableSet::try_new(view_schemas()).unwrap();
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut cfg = config(&dir);
    cfg.checkpoint_every_batches = NonZeroUsize::new(1).unwrap();
    let mut pipeline = TundraPipeline::open(cfg, store, tables.clone())
        .await
        .unwrap();

    let mut flaky = FlakyAckSource {
        events: vec![
            SourceEvent::Progress {
                partition: partition.clone(),
                offset: 0,
                event_ts: 1,
                ingest_ts: 1,
            },
            SourceEvent::Batch(FeedBatch {
                partition: partition.clone(),
                offset: 1,
                relation: Relation::Fills,
                batch: fill,
            }),
        ]
        .into_iter(),
        fail_acks_remaining: 1,
        acknowledgements: Vec::new(),
    };

    assert!(matches!(
        pipeline.run(&mut flaky).await,
        Err(PipelineError::Source(_))
    ));
    // First checkpoint succeeded at offset 0 (empty tables); retry continues from offset 1
    // without reopening and checkpoints + publishes the fill at offset 2.
    pipeline.run(&mut flaky).await.unwrap();
    assert_eq!(mark(&tables).await, None);
    assert_eq!(
        flaky.acknowledgements.last().unwrap().get(&partition),
        Some(&2)
    );
}

#[tokio::test]
async fn drawdown_peak_survives_restart_and_recomputes_on_cancel() {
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
    let scale = 100_000_000_i128;
    let book = tundra_core::schema::ref_hierarchy_batch(&[tundra_core::schema::RefHierarchy {
        book_id: "b".into(),
        pm_id: "pm".into(),
        strategy: "s".into(),
        desk: "d".into(),
        event_ts: 1,
        ingest_ts: 1,
        weight: 1,
    }])
    .unwrap();
    let fill = FillEvent {
        trade_id: "t1".into(),
        book_id: "b".into(),
        symbol: "X".into(),
        side: 1,
        qty: scale,
        price: 100 * scale,
        ccy: "USD".into(),
        event_ts: 2,
        ingest_ts: 2,
        weight: 1,
    };
    let tick_high = market_tick_batch(&[MarketTick {
        symbol: "X".into(),
        bid: 199 * scale,
        ask: 201 * scale,
        mid: 200 * scale,
        event_ts: 3,
        ingest_ts: 3,
    }])
    .unwrap();
    let tick_low = market_tick_batch(&[MarketTick {
        symbol: "X".into(),
        bid: 149 * scale,
        ask: 151 * scale,
        mid: 150 * scale,
        event_ts: 4,
        ingest_ts: 4,
    }])
    .unwrap();

    let tables = LiveTableSet::try_new(view_schemas()).unwrap();
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open(config(&dir), store, tables.clone())
        .await
        .unwrap();
    let mut input = source(vec![
        batch(0, Relation::RefBooks, book),
        batch(
            1,
            Relation::Fills,
            fill_event_batch(std::slice::from_ref(&fill)).unwrap(),
        ),
        batch(2, Relation::MarketTicks, tick_high),
        batch(3, Relation::MarketTicks, tick_low),
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 4,
            event_ts: 4,
            ingest_ts: 4,
        },
    ]);
    pipeline.run(&mut input).await.unwrap();

    let drawdown_of = |tables: &LiveTableSet| {
        let tables = tables.clone();
        async move {
            let ctx = SessionContext::new();
            ctx.register_table("rollups", tables.table("book_pnl_rollup").unwrap())
                .unwrap();
            let batches = ctx
                .sql("select drawdown from rollups where level = 0")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let batch = batches.iter().find(|b| b.num_rows() > 0)?;
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap();
            Some(col.value(0))
        }
    };
    // Peak was +100 at t=3, now +50 at t=4 -> drawdown = 50.
    assert_eq!(drawdown_of(&tables).await, Some(50 * scale));
    drop(pipeline);

    // Reopen and verify peak survived across restart when another lower tick arrives.
    let tables = LiveTableSet::try_new(view_schemas()).unwrap();
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open(config(&dir), store, tables.clone())
        .await
        .unwrap();
    assert_eq!(drawdown_of(&tables).await, Some(50 * scale));

    let tick_lower = market_tick_batch(&[MarketTick {
        symbol: "X".into(),
        bid: 129 * scale,
        ask: 131 * scale,
        mid: 130 * scale,
        event_ts: 5,
        ingest_ts: 5,
    }])
    .unwrap();
    let mut replay = source(vec![
        batch(5, Relation::MarketTicks, tick_lower),
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 6,
            event_ts: 5,
            ingest_ts: 5,
        },
    ]);
    pipeline.run(&mut replay).await.unwrap();
    assert_eq!(drawdown_of(&tables).await, Some(70 * scale));

    // Late cancel of the fill clears positions and rollups cleanly.
    let cancel = fill_event_batch(&[FillEvent {
        ingest_ts: 6,
        weight: -1,
        ..fill
    }])
    .unwrap();
    let mut cancel_src = source(vec![
        batch(7, Relation::Fills, cancel),
        SourceEvent::Progress {
            partition,
            offset: 8,
            event_ts: 6,
            ingest_ts: 6,
        },
    ]);
    pipeline.run(&mut cancel_src).await.unwrap();
    assert_eq!(drawdown_of(&tables).await, None);
}
