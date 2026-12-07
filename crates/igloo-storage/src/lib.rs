use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::SessionContext;
use std::sync::Arc;
pub const LEGACY_TABLE: &str = "iceberg";
pub fn register_legacy_parquet(
    ctx: &SessionContext,
    parquet_path: &str,
) -> datafusion::error::Result<()> {
    // This schema must match the actual schema of the Parquet files.
    let iceberg_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("data", DataType::Utf8, true),
    ]));

    let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
        .with_file_extension(".parquet")
        .with_target_partitions(num_cpus::get());

    let table_url = ListingTableUrl::parse(parquet_path)?;

    let listing_table_config = ListingTableConfig::new(table_url)
        .with_listing_options(listing_options)
        .with_schema(iceberg_schema);

    let iceberg_table = Arc::new(ListingTable::try_new(listing_table_config)?);
    ctx.register_table(LEGACY_TABLE, iceberg_table)?;
    Ok(())
}

/// Opens a supported object store and returns the URL's path within it.
pub fn open_object_store(
    url: &url::Url,
) -> object_store::Result<(Arc<dyn object_store::ObjectStore>, object_store::path::Path)> {
    match url.scheme() {
        "memory" | "file" => {
            let (store, path) = object_store::parse_url(url)?;
            Ok((Arc::from(store), path))
        }
        "s3" => {
            let (_, path) = object_store::ObjectStoreScheme::parse(url).map_err(|source| {
                object_store::Error::Generic {
                    store: "url",
                    source: Box::new(source),
                }
            })?;
            let store = object_store::aws::AmazonS3Builder::from_env()
                .with_url(url.as_str())
                .build()?;
            Ok((Arc::new(store), path))
        }
        scheme => Err(object_store::Error::Generic {
            store: "url",
            source: format!("unsupported object store scheme: {scheme}").into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use object_store::ObjectStoreExt;
    use url::Url;

    async fn round_trip(url: Url, expected_prefix: &str) {
        let (store, prefix) = open_object_store(&url).unwrap();
        assert_eq!(prefix.as_ref(), expected_prefix);
        let path = prefix.join("item");
        store
            .put(&path, Bytes::from_static(b"hello").into())
            .await
            .unwrap();
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            "hello"
        );
    }

    #[tokio::test]
    async fn memory_and_file_round_trip() {
        round_trip(Url::parse("memory:///some/prefix").unwrap(), "some/prefix").await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("prefix");
        std::fs::create_dir(&path).unwrap();
        let url = Url::from_directory_path(&path).unwrap();
        let expected = path.to_str().unwrap().trim_start_matches('/');
        round_trip(url, expected).await;
    }

    #[test]
    fn s3_and_invalid_urls() {
        let (_, prefix) =
            open_object_store(&Url::parse("s3://example-bucket/a/b").unwrap()).unwrap();
        assert_eq!(prefix.as_ref(), "a/b");
        assert!(open_object_store(&Url::parse("https://example.com/a").unwrap()).is_err());
        assert!(open_object_store(&Url::parse("s3:///a").unwrap()).is_err());
        assert!(open_object_store(&Url::parse("memory://host/a").unwrap()).is_err());
    }
}

mod snapshot;
pub use snapshot::{HotColdTableProvider, LiveTableSet};
