//! Compatibility entry point for catalogs backed by the ADBC provider.
use std::collections::BTreeMap;
use std::time::Duration;

use datafusion::prelude::SessionContext;
use igloo_adbc::provider::{register_source, AdbcSourceSettings};

use crate::config::Secret;
use crate::connectors::AdbcSource;
use crate::errors::{IglooError, Result};

pub use igloo_adbc::provider::AdbcTableProvider as AdbcTable;

pub async fn register(ctx: &SessionContext, sources: &[AdbcSource]) -> Result<()> {
    let options = |values: &BTreeMap<String, Secret>| {
        values
            .iter()
            .map(|(key, value)| (key.clone(), value.expose().to_owned()))
            .collect()
    };
    for source in sources {
        register_source(
            ctx,
            AdbcSourceSettings {
                name: source.name.clone(),
                driver: source.driver.clone(),
                entrypoint: source.entrypoint.clone(),
                uri: source.uri.as_ref().map(|value| value.expose().to_owned()),
                catalog: source.catalog.clone(),
                schemas: source.schemas.clone(),
                tables: source.tables.clone(),
                dialect: source.dialect.provider_dialect(),
                options: options(&source.options),
                connection_options: options(&source.connection_options),
                timeout: Duration::from_secs(source.timeout_seconds),
                max_pool_size: source.max_pool_size,
            },
        )
        .await
        .map_err(|error| IglooError::Connector {
            source_name: error.source_name,
            operation: error.operation,
            reason: error.reason,
        })?;
    }
    Ok(())
}
