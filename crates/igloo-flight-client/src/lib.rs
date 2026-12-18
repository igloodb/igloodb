//! Flight SQL source configuration.
//!
//! Source registration fails closed until discovery and execution are implemented.

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use igloo_adbc::pushdown::SqlDialect;
use std::fmt;

/// Authentication and transport configuration for a Flight SQL source.
#[derive(Clone)]
pub struct FlightSqlSourceSettings {
    pub name: String,
    pub endpoint: String,
    pub bearer_token: Option<String>,
    pub tls: Option<FlightSqlTlsSettings>,
    pub dialect: SqlDialect,
}

/// PEM-encoded trust roots and optional mutual TLS client identity.
#[derive(Clone, Default)]
pub struct FlightSqlTlsSettings {
    pub ca_pem: Option<Vec<u8>>,
    pub client_cert_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
    pub domain_name: Option<String>,
}

impl fmt::Debug for FlightSqlSourceSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightSqlSourceSettings")
            .field("name", &self.name)
            .field("endpoint", &"[REDACTED]")
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("tls", &self.tls)
            .field("dialect", &self.dialect)
            .finish()
    }
}

impl fmt::Debug for FlightSqlTlsSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightSqlTlsSettings")
            .field("ca_pem", &self.ca_pem.as_ref().map(|_| "[REDACTED]"))
            .field(
                "client_cert_pem",
                &self.client_cert_pem.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "client_key_pem",
                &self.client_key_pem.as_ref().map(|_| "[REDACTED]"),
            )
            .field("domain_name", &self.domain_name)
            .finish()
    }
}

/// Connect to a Flight SQL endpoint without exposing transport errors or credentials.
pub async fn connect(
    settings: &FlightSqlSourceSettings,
) -> Result<arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>> {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
    let error = || {
        DataFusionError::Execution(
            "Flight SQL connection failed; check endpoint and credentials".into(),
        )
    };
    let mut endpoint = Endpoint::from_shared(settings.endpoint.clone()).map_err(|_| error())?;
    if let Some(tls) = &settings.tls {
        let mut config = ClientTlsConfig::new().with_native_roots();
        if let Some(ca) = &tls.ca_pem {
            config = config.ca_certificate(Certificate::from_pem(ca));
        }
        if let Some(domain) = &tls.domain_name {
            config = config.domain_name(domain);
        }
        match (&tls.client_cert_pem, &tls.client_key_pem) {
            (Some(cert), Some(key)) => config = config.identity(Identity::from_pem(cert, key)),
            (None, None) => {}
            _ => {
                return Err(DataFusionError::Execution(
                    "Flight SQL client certificate and key must be provided together".into(),
                ))
            }
        }
        endpoint = endpoint.tls_config(config).map_err(|_| error())?;
    }
    let channel = endpoint.connect().await.map_err(|_| error())?;
    let mut client = arrow_flight::sql::client::FlightSqlServiceClient::new(channel);
    if let Some(token) = &settings.bearer_token {
        client.set_token(token.clone());
    }
    Ok(client)
}

/// Retrieve Flight SQL catalog metadata without exposing server error messages.
pub async fn get_catalogs(
    client: &mut arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>,
) -> Result<arrow_flight::FlightInfo> {
    client
        .get_catalogs()
        .await
        .map_err(|_| DataFusionError::Execution("Flight SQL catalog discovery failed".into()))
}

/// Retrieve Flight SQL table metadata for a catalog/schema request.
pub async fn get_tables(
    client: &mut arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>,
    request: arrow_flight::sql::CommandGetTables,
) -> Result<arrow_flight::FlightInfo> {
    client
        .get_tables(request)
        .await
        .map_err(|_| DataFusionError::Execution("Flight SQL table discovery failed".into()))
}

/// Fetch endpoint tickets in parallel from the configured server.
/// Explicit endpoint locations are rejected until their trust and authentication
/// semantics can be validated rather than silently reading the wrong server.
pub async fn collect_local_endpoints(
    settings: &FlightSqlSourceSettings,
    info: arrow_flight::FlightInfo,
) -> Result<Vec<Vec<arrow::record_batch::RecordBatch>>> {
    use futures::{future::try_join_all, TryStreamExt};
    let mut tasks = Vec::with_capacity(info.endpoint.len());
    for endpoint in info.endpoint {
        if !endpoint.location.is_empty() {
            return Err(DataFusionError::NotImplemented(
                "Flight SQL endpoint locations are not supported".into(),
            ));
        }
        let ticket = endpoint.ticket.ok_or_else(|| {
            DataFusionError::Execution("Flight SQL endpoint has no ticket".into())
        })?;
        let settings = settings.clone();
        tasks.push(async move {
            let mut client = connect(&settings).await?;
            let stream = client.do_get(ticket).await.map_err(|_| {
                DataFusionError::Execution("Flight SQL stream request failed".into())
            })?;
            stream
                .try_collect()
                .await
                .map_err(|_| DataFusionError::Execution("Flight SQL stream failed".into()))
        });
    }
    try_join_all(tasks).await
}

/// Register a Flight SQL source after its metadata has been discovered.
pub async fn register_source(
    _ctx: &SessionContext,
    _settings: FlightSqlSourceSettings,
) -> Result<()> {
    Err(DataFusionError::NotImplemented(
        "Flight SQL source registration is not implemented".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_credentials() {
        let settings = FlightSqlSourceSettings {
            name: "source".into(),
            endpoint: "https://user:secret@example.com".into(),
            bearer_token: Some("secret-token".into()),
            tls: Some(FlightSqlTlsSettings {
                client_key_pem: Some(b"secret-key".to_vec()),
                ..Default::default()
            }),
            dialect: SqlDialect::Ansi,
        };
        let debug = format!("{settings:?}");
        assert!(!debug.contains("secret"));
    }
}
