use std::sync::Arc;

use arrow::array::{Array, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;

#[tokio::test]
async fn buckets_timestamp_values_and_rejects_bad_intervals() {
    let ctx = SessionContext::new();
    igloo::time_series::register(&ctx);
    let values = TimestampMillisecondArray::from(vec![
        Some(61_000),
        Some(60_000),
        Some(-1),
        Some(-60_000),
        None,
    ])
    .with_timezone("UTC");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
    ctx.register_batch("events", batch).unwrap();
    let result = ctx
        .sql("SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let column = result[0].column(0);
    assert_eq!(
        column.data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
    );
    let buckets = column
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    assert_eq!(
        buckets.iter().collect::<Vec<_>>(),
        vec![
            Some(60_000),
            Some(60_000),
            Some(-60_000),
            Some(-60_000),
            None
        ]
    );
    for interval in ["0 seconds", "-1 second", "1 month", "1 microsecond"] {
        let query = format!("SELECT time_bucket(INTERVAL '{interval}', ts) FROM events");
        let result = match ctx.sql(&query).await {
            Ok(frame) => frame.collect().await,
            Err(e) => Err(e),
        };
        assert!(
            result.is_err(),
            "interval {interval} unexpectedly succeeded"
        );
    }
}
