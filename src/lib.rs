//! Public compatibility facade for the Igloo engine and interfaces.

pub use igloo_cli::{agent_cli, cdc_cli};
pub use igloo_query::{
    adbc_postgres, adbc_source, agent, cache_layer, catalog, cdc_sync, config, connectors,
    crypto_metrics, datafusion_engine, disk_cache, errors, postgres_cdc, postgres_table, pushdown,
    time_series,
};
pub use igloo_server::{flight_sql, mcp, observability, server};
