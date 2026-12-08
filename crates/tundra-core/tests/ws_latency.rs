use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

use arrow::{
    array::{Array, ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
    record_batch::RecordBatch,
};
use datafusion::prelude::SessionContext;
use igloo_storage::LiveTableSet;
use tempfile::TempDir;
use tundra_core::{
    checkpoint::{SlateCheckpointStore, SourcePartition},
    pipeline::{PipelineConfig, PipelineError, TundraPipeline},
    source::{FeedBatch, InMemorySource, SourceEvent},
    workload::{Workload, WorkloadFactory, WorkloadRecovery, WorkloadSnapshot},
};

const INPUT_RELATION: &str = "ws_frames";
const OUTPUT_TABLE: &str = "ws_latency_stats";

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("exchange", DataType::Utf8, false),
        Field::new("latency_us", DataType::Int64, false),
        Field::new("event_ts", ts_type(), false),
        Field::new("ingest_ts", ts_type(), false),
    ]))
}

fn output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("exchange", DataType::Utf8, false),
        Field::new("sample_count", DataType::Int64, false),
        Field::new("avg_latency_us", DataType::Int64, false),
        Field::new("max_latency_us", DataType::Int64, false),
        Field::new("p95_latency_us", DataType::Int64, false),
        Field::new("window_end_ts", ts_type(), false),
    ]))
}

#[derive(Debug, Clone)]
struct WsFrame {
    exchange: String,
    latency_us: i64,
    event_ts: i64,
    ingest_ts: i64,
}

fn encode_frames(frames: &[WsFrame]) -> Result<RecordBatch, PipelineError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            frames
                .iter()
                .map(|f| f.exchange.as_str())
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            frames.iter().map(|f| f.latency_us).collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMicrosecondArray::from(frames.iter().map(|f| f.event_ts).collect::<Vec<_>>())
                .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(frames.iter().map(|f| f.ingest_ts).collect::<Vec<_>>())
                .with_timezone("UTC"),
        ),
    ];
    RecordBatch::try_new(input_schema(), columns).map_err(PipelineError::Arrow)
}

fn decode_frames(batch: &RecordBatch) -> Result<Vec<WsFrame>, PipelineError> {
    let exchange = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Invalid("missing exchange column".into()))?;
    let latency = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| PipelineError::Invalid("missing latency_us column".into()))?;
    let event_ts = batch
        .column(2)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| PipelineError::Invalid("missing event_ts column".into()))?;
    let ingest_ts = batch
        .column(3)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| PipelineError::Invalid("missing ingest_ts column".into()))?;
    Ok((0..batch.num_rows())
        .map(|i| WsFrame {
            exchange: exchange.value(i).to_owned(),
            latency_us: latency.value(i),
            event_ts: event_ts.value(i),
            ingest_ts: ingest_ts.value(i),
        })
        .collect())
}

#[derive(Debug, Clone)]
struct WsLatencyConfig {
    window_micros: i64,
}

struct WsLatencyWorkload {
    window_micros: i64,
    input_schemas: BTreeMap<String, SchemaRef>,
    output_schemas: BTreeMap<String, SchemaRef>,
    samples: Vec<WsFrame>,
    step: u64,
}

impl WorkloadFactory for WsLatencyConfig {
    type Workload = WsLatencyWorkload;

    fn input_schemas(&self) -> BTreeMap<String, SchemaRef> {
        BTreeMap::from([(INPUT_RELATION.to_owned(), input_schema())])
    }

    fn output_schemas(&self) -> BTreeMap<String, SchemaRef> {
        BTreeMap::from([(OUTPUT_TABLE.to_owned(), output_schema())])
    }

    fn open(
        &self,
        recovery: Option<WorkloadRecovery<'_>>,
    ) -> Result<Self::Workload, PipelineError> {
        let mut samples = Vec::new();
        let mut step = 0;
        if let Some(recovery) = recovery {
            step = recovery.step;
            if let Some(batches) = recovery.state.get(INPUT_RELATION) {
                for batch in batches {
                    samples.extend(decode_frames(batch)?);
                }
            }
        }
        Ok(WsLatencyWorkload {
            window_micros: self.window_micros,
            input_schemas: self.input_schemas(),
            output_schemas: self.output_schemas(),
            samples,
            step,
        })
    }
}

impl Workload for WsLatencyWorkload {
    fn input_schemas(&self) -> &BTreeMap<String, SchemaRef> {
        &self.input_schemas
    }

    fn output_schemas(&self) -> &BTreeMap<String, SchemaRef> {
        &self.output_schemas
    }

    fn advance(
        &mut self,
        batch: Option<&FeedBatch>,
        event_cutoff: i64,
        ingest_cutoff: i64,
    ) -> Result<BTreeMap<String, Vec<RecordBatch>>, PipelineError> {
        self.step = self.step.saturating_add(1);
        if let Some(feed) = batch {
            if feed.relation != INPUT_RELATION {
                return Err(PipelineError::Invalid(format!(
                    "unsupported input relation {}",
                    feed.relation
                )));
            }
            self.samples.extend(decode_frames(&feed.batch)?);
        }

        let window_start = if event_cutoff == i64::MIN {
            i64::MIN
        } else {
            event_cutoff.saturating_sub(self.window_micros.saturating_sub(1))
        };
        // Drop samples strictly older than the rolling window since event_cutoff is monotonic.
        self.samples
            .retain(|s| s.event_ts >= window_start || s.ingest_ts > ingest_cutoff);

        let mut by_exchange: BTreeMap<String, Vec<i64>> = BTreeMap::new();
        for s in &self.samples {
            if s.event_ts >= window_start
                && s.event_ts <= event_cutoff
                && s.ingest_ts <= ingest_cutoff
            {
                by_exchange
                    .entry(s.exchange.clone())
                    .or_default()
                    .push(s.latency_us);
            }
        }

        let mut exchanges = Vec::with_capacity(by_exchange.len());
        let mut counts = Vec::with_capacity(by_exchange.len());
        let mut avgs = Vec::with_capacity(by_exchange.len());
        let mut maxes = Vec::with_capacity(by_exchange.len());
        let mut p95s = Vec::with_capacity(by_exchange.len());
        let mut ends = Vec::with_capacity(by_exchange.len());

        for (exchange, mut latencies) in by_exchange {
            latencies.sort_unstable();
            let count = latencies.len() as i64;
            let sum: i128 = latencies.iter().map(|&v| v as i128).sum();
            let avg = (sum / count as i128) as i64;
            let max = *latencies.last().unwrap_or(&0);
            let p95_idx = ((latencies.len() * 95).div_ceil(100)).saturating_sub(1);
            let p95 = latencies[p95_idx];

            exchanges.push(exchange);
            counts.push(count);
            avgs.push(avg);
            maxes.push(max);
            p95s.push(p95);
            ends.push(event_cutoff);
        }

        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(
                exchanges.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(counts)),
            Arc::new(Int64Array::from(avgs)),
            Arc::new(Int64Array::from(maxes)),
            Arc::new(Int64Array::from(p95s)),
            Arc::new(TimestampMicrosecondArray::from(ends).with_timezone("UTC")),
        ];
        let out_batch = RecordBatch::try_new(output_schema(), columns)?;
        Ok(BTreeMap::from([(OUTPUT_TABLE.to_owned(), vec![out_batch])]))
    }

    fn snapshot(&mut self) -> Result<WorkloadSnapshot, PipelineError> {
        let batch = encode_frames(&self.samples)?;
        Ok(WorkloadSnapshot {
            snapshot_id: format!("ws-step-{}", self.step),
            state: BTreeMap::from([(INPUT_RELATION.to_owned(), vec![batch])]),
        })
    }
}

async fn query_stats(tables: &LiveTableSet) -> BTreeMap<String, (i64, i64, i64, i64)> {
    let ctx = SessionContext::new();
    tables.register_into(&ctx).unwrap();
    let batches = ctx
        .sql(
            "SELECT exchange, sample_count, avg_latency_us, max_latency_us, p95_latency_us \
             FROM ws_latency_stats",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    for batch in batches {
        let ex = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let cnt = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avg = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let max = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let p95 = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            out.insert(
                ex.value(i).to_owned(),
                (cnt.value(i), avg.value(i), max.value(i), p95.value(i)),
            );
        }
    }
    out
}

#[tokio::test]
async fn rolling_ws_latency_windows_expire_gate_watermarks_and_recover() {
    let dir = TempDir::new().unwrap();
    let slate = dir.path().join("slate");
    std::fs::create_dir(&slate).unwrap();
    let url = url::Url::from_directory_path(&slate).unwrap();
    let partition = SourcePartition {
        topic: "ws-telemetry".into(),
        partition: 0,
    };

    let factory = WsLatencyConfig { window_micros: 10 };
    let cfg = PipelineConfig::new(NonZeroUsize::new(100).unwrap());

    let b1 = encode_frames(&[
        WsFrame {
            exchange: "binance".into(),
            latency_us: 100,
            event_ts: 10,
            ingest_ts: 10,
        },
        WsFrame {
            exchange: "binance".into(),
            latency_us: 200,
            event_ts: 15,
            ingest_ts: 15,
        },
        WsFrame {
            exchange: "coinbase".into(),
            latency_us: 300,
            event_ts: 18,
            ingest_ts: 15,
        },
        // Future event_ts > watermark (15), must stay buffered until watermark advances to 20.
        WsFrame {
            exchange: "binance".into(),
            latency_us: 400,
            event_ts: 20,
            ingest_ts: 15,
        },
    ])
    .unwrap();

    let mut source1 = InMemorySource::new(vec![
        SourceEvent::Batch(FeedBatch::new(
            partition.clone(),
            0,
            INPUT_RELATION,
            b1.clone(),
        )),
        SourceEvent::Batch(FeedBatch::new(partition.clone(), 0, INPUT_RELATION, b1)),
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 1,
            event_ts: 15,
            ingest_ts: 15,
        },
    ]);

    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open_tables(cfg, store, &factory)
        .await
        .unwrap();
    let stats = pipeline.run(&mut source1).await.unwrap();
    assert_eq!(stats.processed_batches, 1);
    assert_eq!(stats.duplicate_batches, 1);
    assert_eq!(source1.acknowledged_offsets().get(&partition), Some(&2));
    assert_eq!(
        query_stats(pipeline.tables()).await,
        BTreeMap::from([("binance".into(), (2, 150, 200, 200))])
    );
    drop(pipeline);

    // Reopen from checkpoint: window [11, 20] expires t=10 (100) and activates buffered 200 + 400 + coinbase 300.
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open_tables(cfg, store, &factory)
        .await
        .unwrap();
    assert_eq!(
        query_stats(pipeline.tables()).await,
        BTreeMap::from([("binance".into(), (2, 150, 200, 200))])
    );

    let b2 = encode_frames(&[WsFrame {
        exchange: "binance".into(),
        latency_us: 100,
        event_ts: 10,
        ingest_ts: 10,
    }])
    .unwrap();
    let mut source2 = InMemorySource::new(vec![
        // Pre-checkpoint offset 0 is skipped by InMemorySource::seek on replay.
        SourceEvent::Batch(FeedBatch::new(partition.clone(), 0, INPUT_RELATION, b2)),
        SourceEvent::Progress {
            partition: partition.clone(),
            offset: 2,
            event_ts: 20,
            ingest_ts: 20,
        },
    ]);
    let stats = pipeline.run(&mut source2).await.unwrap();
    assert_eq!(stats.processed_batches, 0);
    assert_eq!(stats.duplicate_batches, 0);
    assert_eq!(
        query_stats(pipeline.tables()).await,
        BTreeMap::from([
            ("binance".into(), (2, 300, 400, 400)),
            ("coinbase".into(), (1, 300, 300, 300)),
        ])
    );
}

#[tokio::test]
async fn rejects_unknown_relation_and_mismatched_schema() {
    let dir = TempDir::new().unwrap();
    let slate = dir.path().join("slate");
    std::fs::create_dir(&slate).unwrap();
    let url = url::Url::from_directory_path(&slate).unwrap();
    let partition = SourcePartition {
        topic: "ws-telemetry".into(),
        partition: 0,
    };

    let factory = WsLatencyConfig { window_micros: 10 };
    let cfg = PipelineConfig::new(NonZeroUsize::new(1).unwrap());
    let store = SlateCheckpointStore::open(&url).await.unwrap();
    let mut pipeline = TundraPipeline::open_tables(cfg, store, &factory)
        .await
        .unwrap();

    let valid = encode_frames(&[]).unwrap();
    let err = pipeline
        .apply(SourceEvent::Batch(FeedBatch::new(
            partition.clone(),
            0,
            "unknown_relation",
            valid,
        )))
        .await;
    assert!(matches!(err, Err(PipelineError::Invalid(_))));

    let wrong_schema = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
    )
    .unwrap();
    let err = pipeline
        .apply(SourceEvent::Batch(FeedBatch::new(
            partition,
            0,
            INPUT_RELATION,
            wrong_schema,
        )))
        .await;
    assert!(matches!(err, Err(PipelineError::Arrow(_))));
}
