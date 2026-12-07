use slatedb::object_store::{memory::InMemory, path::Path};
use std::{collections::BTreeMap, sync::Arc};
use tundra_core::{
    checkpoint::{Checkpoint, DbspSnapshotMeta, SlateCheckpointStore, SourcePartition},
    schema::{fill_event_batch, market_tick_batch, FillEvent, MarketTick, Relation},
};
#[test]
fn schemas_and_validation() {
    let row = MarketTick {
        symbol: "X".into(),
        bid: 1,
        ask: 2,
        mid: 1,
        event_ts: 1,
        ingest_ts: 2,
    };
    let batch = market_tick_batch(std::slice::from_ref(&row)).unwrap();
    Relation::MarketTicks.validate(&batch).unwrap();
    assert!(Relation::Fills.validate(&batch).is_err());
    let mut too_big = row;
    too_big.bid = 10_i128.pow(38);
    assert!(market_tick_batch(&[too_big]).is_err());
    let mut fill = FillEvent {
        trade_id: "t".into(),
        book_id: "b".into(),
        symbol: "s".into(),
        side: 1,
        qty: 1,
        price: 1,
        ccy: "USD".into(),
        event_ts: 0,
        ingest_ts: 0,
        weight: 1,
    };
    assert!(fill_event_batch(std::slice::from_ref(&fill)).is_ok());
    fill.side = 0;
    assert!(fill_event_batch(std::slice::from_ref(&fill)).is_err());
    fill.side = 1;
    fill.weight = 0;
    assert!(fill_event_batch(&[fill]).is_err());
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
    let batch = market_tick_batch(&[MarketTick {
        symbol: "X".into(),
        bid: 1,
        ask: 2,
        mid: 1,
        event_ts: 1,
        ingest_ts: 2,
    }])
    .unwrap();
    let mut c = Checkpoint {
        epoch: 1,
        source_partition_offsets: BTreeMap::from([(p.clone(), 5)]),
        window_hydration_state: BTreeMap::from([("quotes".into(), vec![batch.clone()])]),
        dbsp_snapshot_meta: DbspSnapshotMeta {
            snapshot_id: "s".into(),
            step: 1,
            event_watermark: 2,
            ingest_watermark: 3,
        },
    };
    db.commit(&c).await.unwrap();
    db.commit(&c).await.unwrap();
    assert_eq!(
        db.load_latest()
            .await
            .unwrap()
            .unwrap()
            .window_hydration_state["quotes"][0],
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
                        topic: "trades".into(),
                        partition: 0,
                    },
                    12,
                )]),
                window_hydration_state: BTreeMap::from([(
                    "quotes".into(),
                    vec![market_tick_batch(&[MarketTick {
                        symbol: "A".into(),
                        bid: 123,
                        ask: 456,
                        mid: 234,
                        event_ts: 10,
                        ingest_ts: 11,
                    }])
                    .unwrap()],
                )]),
                dbsp_snapshot_meta: DbspSnapshotMeta {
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
            c.dbsp_snapshot_meta,
            DbspSnapshotMeta {
                snapshot_id: "snap".into(),
                step: 7,
                event_watermark: 10,
                ingest_watermark: 11
            }
        );
        let expected = market_tick_batch(&[MarketTick {
            symbol: "A".into(),
            bid: 123,
            ask: 456,
            mid: 234,
            event_ts: 10,
            ingest_ts: 11,
        }])
        .unwrap();
        assert_eq!(c.window_hydration_state["quotes"], vec![expected]);
        let offset = c.source_partition_offsets[&SourcePartition {
            topic: "trades".into(),
            partition: 0,
        }];
        let replayed: Vec<_> = (0..15).filter(|i| *i >= offset).collect();
        assert_eq!(replayed, vec![12, 13, 14]);
        db.close().await.unwrap();
    });
}
