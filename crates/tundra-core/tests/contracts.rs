use arrow::{
    array::{ArrayRef, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use slatedb::object_store::{memory::InMemory, path::Path};
use std::{collections::BTreeMap, sync::Arc};
use tundra_core::{
    checkpoint::{Checkpoint, SlateCheckpointStore, SourcePartition, StateSnapshotMeta},
    workload::validate_batch_schema,
};

fn sample_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn sample_batch(key: &str, value: i64) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![key])),
        Arc::new(Int64Array::from(vec![value])),
    ];
    RecordBatch::try_new(sample_schema(), columns).unwrap()
}

#[test]
fn generic_schema_and_nullability_validation() {
    let schema = sample_schema();
    let batch = sample_batch("x", 42);
    validate_batch_schema(&schema, "events", &batch).unwrap();

    let other_schema = Arc::new(Schema::new(vec![Field::new(
        "only",
        DataType::Int64,
        false,
    )]));
    assert!(validate_batch_schema(&other_schema, "events", &batch).is_err());

    let nullable_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec![Some("x")])) as ArrayRef,
            Arc::new(Int64Array::from(vec![42])) as ArrayRef,
        ],
    )
    .unwrap();
    assert!(validate_batch_schema(&schema, "events", &nullable_batch).is_err());
}

#[tokio::test]
async fn checkpoint_roundtrip_and_monotonicity() {
    let store = Arc::new(InMemory::new());
    let db = SlateCheckpointStore::open_with_store(store.clone(), Path::from("test"))
        .await
        .unwrap();
    assert!(db.load_latest().await.unwrap().is_none());
    let p = SourcePartition {
        topic: "t".into(),
        partition: 0,
    };
    let batch = sample_batch("X", 100);
    let mut c = Checkpoint {
        epoch: 1,
        source_partition_offsets: BTreeMap::from([(p.clone(), 5)]),
        workload_state: BTreeMap::from([("window".into(), vec![batch.clone()])]),
        state_snapshot_meta: StateSnapshotMeta {
            snapshot_id: "s".into(),
            step: 1,
            event_watermark: 2,
            ingest_watermark: 3,
        },
    };
    db.commit(&c).await.unwrap();
    db.commit(&c).await.unwrap();
    assert_eq!(
        db.load_latest().await.unwrap().unwrap().workload_state["window"][0],
        batch
    );
    c.epoch = 2;
    c.source_partition_offsets.insert(p, 4);
    assert!(db.commit(&c).await.is_err());
    db.close().await.unwrap();
    let db = SlateCheckpointStore::open_with_store(store, Path::from("test"))
        .await
        .unwrap();
    assert_eq!(db.load_latest().await.unwrap().unwrap().epoch, 1);
    db.close().await.unwrap();
}

#[test]
fn file_checkpoint_survives_process_kill() {
    use std::{
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    if let Ok(dir) = std::env::var("TUNDRA_CRASH_DIR") {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let url = url::Url::from_directory_path(&dir).unwrap();
            let db = SlateCheckpointStore::open(&url).await.unwrap();
            let c = Checkpoint {
                epoch: 7,
                source_partition_offsets: BTreeMap::from([(
                    SourcePartition {
                        topic: "events".into(),
                        partition: 0,
                    },
                    12,
                )]),
                workload_state: BTreeMap::from([("window".into(), vec![sample_batch("A", 123)])]),
                state_snapshot_meta: StateSnapshotMeta {
                    snapshot_id: "snap".into(),
                    step: 7,
                    event_watermark: 10,
                    ingest_watermark: 11,
                },
            };
            db.commit(&c).await.unwrap();
            std::fs::write(std::path::Path::new(&dir).join("ready"), b"ready").unwrap();
            std::future::pending::<()>().await;
        });
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("file_checkpoint_survives_process_kill")
        .env("TUNDRA_CRASH_DIR", dir.path())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !dir.path().join("ready").exists() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "child did not commit"
        );
        assert!(child.try_wait().unwrap().is_none(), "child exited");
        std::thread::sleep(Duration::from_millis(25));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let url = url::Url::from_directory_path(dir.path()).unwrap();
        let db = SlateCheckpointStore::open(&url).await.unwrap();
        let c = db.load_latest().await.unwrap().unwrap();
        assert_eq!(c.epoch, 7);
        assert_eq!(
            c.state_snapshot_meta,
            StateSnapshotMeta {
                snapshot_id: "snap".into(),
                step: 7,
                event_watermark: 10,
                ingest_watermark: 11
            }
        );
        let expected = sample_batch("A", 123);
        assert_eq!(c.workload_state["window"], vec![expected]);
        let offset = c.source_partition_offsets[&SourcePartition {
            topic: "events".into(),
            partition: 0,
        }];
        let replayed: Vec<_> = (0..15).filter(|i| *i >= offset).collect();
        assert_eq!(replayed, vec![12, 13, 14]);
        db.close().await.unwrap();
    });
}
