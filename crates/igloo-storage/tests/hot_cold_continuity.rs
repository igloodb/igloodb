use datafusion::{
    arrow::{
        array::{ArrayRef, Int64Array},
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    prelude::SessionContext,
};
use igloo_storage::{HotColdTableProvider, LiveTableSet};
use object_store::{memory::InMemory, path::Path};
use std::{collections::BTreeMap, sync::Arc};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}
fn batch(values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from(values)) as ArrayRef],
    )
    .unwrap()
}
async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for batch in batches {
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        out.extend(a.values().iter().copied());
    }
    out.sort();
    out
}
#[tokio::test]
async fn scan_across_flush_and_filter() {
    let provider = Arc::new(
        HotColdTableProvider::try_new(
            schema(),
            Arc::new(InMemory::new()),
            Path::from("segments with space/part#reserved"),
        )
        .unwrap(),
    );
    let ctx = SessionContext::new();
    ctx.register_table("events", provider.clone()).unwrap();
    assert_eq!(provider.append(batch(vec![1, 2])).unwrap(), 1);
    assert_eq!(ids(&ctx, "select id from events").await, vec![1, 2]);
    let pinned = ctx
        .sql("select id from events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(provider.flush().await.unwrap(), 1);
    let pinned_batches = datafusion::physical_plan::collect(pinned, ctx.task_ctx())
        .await
        .unwrap();
    let mut pinned_ids = Vec::new();
    for batch in pinned_batches {
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        pinned_ids.extend(a.values().iter().copied());
    }
    pinned_ids.sort();
    assert_eq!(pinned_ids, vec![1, 2]);
    provider.append(batch(vec![3, 4])).unwrap();
    assert_eq!(
        ids(
            &ctx,
            "select id from events where id > 1 order by id limit 2"
        )
        .await,
        vec![2, 3]
    );
    assert_eq!(ids(&ctx, "select id from events").await, vec![1, 2, 3, 4]);
    assert_eq!(provider.flush().await.unwrap(), 1);
    assert_eq!(ids(&ctx, "select id from events").await, vec![1, 2, 3, 4]);
    assert_eq!(provider.flush().await.unwrap(), 0);
    let count = ctx
        .sql("select count(*) from events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = count[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(count.value(0), 4);
}
#[tokio::test]
async fn live_epochs_replace_and_validate() {
    let set = LiveTableSet::try_new(BTreeMap::from([("events".into(), schema())])).unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("events", set.table("events").unwrap())
        .unwrap();
    assert!(ids(&ctx, "select id from events").await.is_empty());
    set.publish(1, BTreeMap::from([("events".into(), vec![batch(vec![1])])]))
        .unwrap();
    assert!(set
        .publish(1, BTreeMap::from([("events".into(), vec![batch(vec![2])])]))
        .is_err());
    assert!(set.publish(2, BTreeMap::new()).is_err());
    assert_eq!(ids(&ctx, "select id from events").await, vec![1]);
    set.publish(
        2,
        BTreeMap::from([("events".into(), vec![batch(vec![2, 3])])]),
    )
    .unwrap();
    assert_eq!(ids(&ctx, "select id from events").await, vec![2, 3]);
}

#[tokio::test]
async fn reads_and_appends_progress_during_flush() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: Duration::from_secs(2),
            ..Default::default()
        },
    ));
    let provider =
        Arc::new(HotColdTableProvider::try_new(schema(), store, Path::from("delayed")).unwrap());
    let ctx = SessionContext::new();
    ctx.register_table("events", provider.clone()).unwrap();
    provider.append(batch(vec![1, 2])).unwrap();
    let flushing = {
        let provider = provider.clone();
        tokio::spawn(async move { provider.flush().await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!flushing.is_finished());
    let append = {
        let provider = provider.clone();
        tokio::task::spawn_blocking(move || provider.append(batch(vec![3])))
    };
    tokio::time::timeout(Duration::from_secs(1), append)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), ids(&ctx, "select id from events"))
        .await
        .unwrap();
    assert_eq!(result, vec![1, 2, 3]);
    assert_eq!(flushing.await.unwrap().unwrap(), 1);
    assert_eq!(ids(&ctx, "select id from events").await, vec![1, 2, 3]);
}

#[tokio::test]
async fn failed_flush_retains_hot_rows_and_can_retry() {
    use object_store::local::LocalFileSystem;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(&root).unwrap());
    let provider =
        Arc::new(HotColdTableProvider::try_new(schema(), store, Path::from("segments")).unwrap());
    let ctx = SessionContext::new();
    ctx.register_table("events", provider.clone()).unwrap();
    provider.append(batch(vec![7, 8])).unwrap();
    std::fs::remove_dir(&root).unwrap();
    std::fs::write(&root, b"blocked").unwrap();
    assert!(provider.flush().await.is_err());
    assert_eq!(ids(&ctx, "select id from events").await, vec![7, 8]);
    std::fs::remove_file(&root).unwrap();
    std::fs::create_dir(&root).unwrap();
    assert_eq!(provider.flush().await.unwrap(), 1);
    assert_eq!(ids(&ctx, "select id from events").await, vec![7, 8]);
}

#[tokio::test]
async fn timestamps_and_schema_errors() {
    use datafusion::arrow::{array::TimestampMicrosecondArray, datatypes::TimeUnit};
    let ts_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        ts_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(vec![42]).with_timezone("UTC")) as ArrayRef,
        ],
    )
    .unwrap();
    let provider = Arc::new(
        HotColdTableProvider::try_new(ts_schema, Arc::new(InMemory::new()), Path::from("times"))
            .unwrap(),
    );
    assert!(provider.append(crate::batch(vec![9])).is_err());
    provider.append(batch).unwrap();
    provider.flush().await.unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("events", provider).unwrap();
    assert_eq!(ids(&ctx, "select id from events").await, vec![1]);
}
