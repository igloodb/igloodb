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
