#![cfg(unix)]

use datafusion::arrow::{
    array::{Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::parquet::arrow::ArrowWriter;
use igloo_query::{
    config::{Config, ParquetCacheConfig},
    datafusion_engine::DataFusionEngine,
};
use std::sync::Arc;

fn write_parquet(path: &std::path::Path, value: &str) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("data", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![42])),
            Arc::new(StringArray::from(vec![value])),
        ],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}
async fn query(engine: &DataFusionEngine) -> String {
    let batches = engine.query("SELECT data FROM iceberg").await.unwrap();
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0)
        .to_owned()
}
#[tokio::test]
async fn persistent_ranges_refresh_and_survive_corruption() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    std::fs::create_dir(&source).unwrap();
    let path = source.join("a.parquet");
    write_parquet(&path, "first");
    let cache_dir = temp.path().join("cache");
    let mut config = Config::from_toml(
        "parquet_path = '/placeholder'\npostgres_uri = 'postgres://localhost/test'",
        |_| None,
    )
    .unwrap();
    config.postgres_sources.clear();
    config.parquet_path = Some(source.to_string_lossy().into_owned());
    config.parquet_cache = Some(ParquetCacheConfig {
        directory: cache_dir.clone(),
        max_bytes: 1024 * 1024,
    });
    let (engine, cache) = DataFusionEngine::from_config_with_disk_cache(&config)
        .await
        .unwrap();
    let cache = cache.unwrap();
    assert_eq!(query(&engine).await, "first");
    assert!(cache.stats().disk_bytes > 0);
    drop(engine);
    drop(cache);
    let (engine, cache) = DataFusionEngine::from_config_with_disk_cache(&config)
        .await
        .unwrap();
    let cache = cache.unwrap();
    assert_eq!(query(&engine).await, "first");
    assert!(cache.stats().hits > 0);
    drop(engine);
    drop(cache);
    for entry in std::fs::read_dir(cache_dir.join("igloo-parquet-ranges-v1"))
        .unwrap()
        .flatten()
    {
        if entry.file_name().to_string_lossy().len() == 64 {
            let mut corrupt = std::fs::read(entry.path()).unwrap();
            let last = corrupt.last_mut().unwrap();
            *last ^= 0xff;
            std::fs::write(entry.path(), corrupt).unwrap();
        }
    }
    // A fresh session reads from disk even when a warm query can use Parquet metadata.
    let (engine, cache) = DataFusionEngine::from_config_with_disk_cache(&config)
        .await
        .unwrap();
    let cache = cache.unwrap();
    assert_eq!(query(&engine).await, "first");
    assert!(cache.stats().misses > 0);
    write_parquet(&path, "second");
    assert_eq!(query(&engine).await, "second");
    assert!(cache.stats().disk_bytes <= 1024 * 1024);
}

#[tokio::test]
async fn conditional_ranges_and_small_budget() {
    use igloo_query::disk_cache::DiskRangeCache;
    use object_store::{path::Path, GetOptions, ObjectStore, ObjectStoreExt};
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("data");
    std::fs::write(&file, b"0123456789").unwrap();
    let location = Path::from_absolute_path(&file).unwrap();
    let directory = dir.path().join("cache");
    let cache = DiskRangeCache::open(&directory, 36).unwrap();
    assert!(DiskRangeCache::open(&directory, 36).is_err());
    let good = cache.head(&location).await.unwrap().e_tag.unwrap();
    let options = GetOptions::new()
        .with_range(Some(0..4))
        .with_if_match(Some(good));
    assert_eq!(
        cache
            .get_opts(&location, options.clone())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        "0123"
    );
    assert_eq!(
        cache
            .get_opts(&location, options)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        "0123"
    );
    let wrong = GetOptions::new()
        .with_range(Some(0..4))
        .with_if_match(Some("wrong"));
    assert!(cache.get_opts(&location, wrong).await.is_err());
    assert!(cache.stats().hits > 0);
    assert_eq!(cache.get_range(&location, 4..8).await.unwrap(), "4567");
    let misses = cache.stats().misses;
    assert_eq!(cache.get_range(&location, 0..4).await.unwrap(), "0123");
    assert_eq!(cache.stats().misses, misses + 1);
    assert_eq!(cache.stats().disk_bytes, 36);
}
