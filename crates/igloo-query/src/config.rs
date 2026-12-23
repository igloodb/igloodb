// src/config.rs
//! Typed, fail-fast configuration.
//!
//! Values are read from an optional TOML file (`IGLOO_CONFIG`, falling back
//! to `./igloo.toml` when present) with environment variables taking
//! precedence. Missing required values abort startup with an error naming
//! the value and how to set it — there are no silent localhost defaults.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::connectors::{AdbcSource, ParquetSource};
use crate::errors::{IglooError, Result};

/// A configuration value that must never appear in logs or debug output
/// (connection strings can embed credentials).
#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Returns the underlying value. Call sites should pass it straight to
    /// the consumer (driver, client) and never format it into messages.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// Shape of the optional `igloo.toml` file. Unknown keys are rejected so a
/// typo fails loudly instead of being ignored.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    ontology_path: Option<PathBuf>,
    parquet_path: Option<String>,
    cdc_path: Option<String>,
    postgres_uri: Option<String>,
    postgres_schemas: Option<Vec<String>>,
    /// Multi-source form: one `[[sources]]` entry per PostgreSQL database.
    /// Mutually exclusive with the `postgres_uri`/`postgres_schemas` pair.
    sources: Option<Vec<FileSource>>,
    #[serde(default)]
    adbc_sources: Vec<AdbcSource>,
    #[serde(default)]
    parquet_sources: Vec<ParquetSource>,
    #[serde(default)]
    iceberg_sources: Vec<IcebergSource>,
    #[serde(default)]
    flight_sql_sources: Vec<FlightSqlSource>,
    branching: Option<BranchingConfig>,
    listen_addr: Option<String>,
    observability_addr: Option<String>,
    parquet_cache_dir: Option<String>,
    parquet_cache_max_bytes: Option<u64>,
    cache_max_entries: Option<u64>,
    cache_max_bytes: Option<u64>,
    cache_ttl_seconds: Option<u64>,
    cdc_poll_seconds: Option<u64>,
}

/// One `[[sources]]` entry in the config file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSource {
    name: String,
    /// Connection string. Optional in the file so credentials can live only
    /// in `IGLOO_SOURCE_<NAME>_URI`.
    uri: Option<String>,
    schemas: Option<Vec<String>>,
    tables: Option<Vec<String>>,
}

/// A trusted REST catalog and its explicitly allowed tables.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergSource {
    pub name: String,
    pub uri: String,
    pub warehouse: Option<String>,
    /// Trust this catalog to provide local file paths.
    #[serde(default)]
    pub allow_local_storage: bool,
    /// Remote storage backend: s3, gcs, or adls.
    #[serde(default)]
    pub storage_type: Option<String>,
    pub tables: Vec<IcebergTable>,
    #[serde(skip)]
    pub token: Option<Secret>,
}

impl IcebergSource {
    /// Validates the trusted catalog and its explicit table allowlist.
    pub fn validate(&self) -> Result<()> {
        validate_source_name(&self.name)?;
        if !self.allow_local_storage
            && !matches!(self.storage_type.as_deref(), Some("s3" | "gcs" | "adls"))
        {
            return Err(IglooError::Config(
                "Iceberg requires allow_local_storage = true or a remote storage_type".into(),
            ));
        }
        if self.tables.is_empty()
            || self
                .tables
                .iter()
                .any(|t| t.name.is_empty() || t.namespace.split('.').any(str::is_empty))
        {
            return Err(IglooError::Config(
                "Iceberg sources require a nonempty table allowlist".into(),
            ));
        }
        let uri = url::Url::parse(&self.uri)
            .map_err(|_| IglooError::Config("invalid Iceberg catalog URI".into()))?;
        if !(uri.scheme() == "https"
            || (uri.scheme() == "http"
                && matches!(
                    uri.host_str(),
                    Some("localhost" | "127.0.0.1" | "::1" | "[::1]")
                )))
            || uri.host_str().is_none()
            || !uri.username().is_empty()
            || uri.password().is_some()
            || uri.query().is_some()
            || uri.fragment().is_some()
        {
            return Err(IglooError::Config(
                "Iceberg REST catalog must use HTTPS or a loopback HTTP URI".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for IcebergSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergSource")
            .field("name", &self.name)
            .field("tables", &self.tables)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergTable {
    pub namespace: String,
    pub name: String,
    pub snapshot_id: Option<i64>,
}

/// Default cache capacity when not configured.
const DEFAULT_CACHE_MAX_ENTRIES: u64 = 1024;
/// Default cache entry TTL when not configured.
const DEFAULT_CACHE_TTL_SECONDS: u64 = 300;
const DEFAULT_PARQUET_CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;
/// Default CDC polling interval in serve mode.
const DEFAULT_CDC_POLL_SECONDS: u64 = 10;
/// Default PostgreSQL schema to introspect when none is configured.
const DEFAULT_POSTGRES_SCHEMA: &str = "public";
/// Name given to the source declared through the single-source
/// `postgres_uri`/`postgres_schemas` keys, so its tables are still reachable
/// as `postgres.<schema>.<table>` like any named source.
pub const DEFAULT_SOURCE_NAME: &str = "postgres";
/// Catalog names DataFusion owns; a source may not claim them because doing
/// so would shadow the default catalog or the information schema.
const RESERVED_SOURCE_NAMES: [&str; 2] = ["datafusion", "information_schema"];

/// One PostgreSQL database Igloo federates over.
///
/// Each source becomes a DataFusion catalog named [`Self::name`], so its
/// tables are queryable as `<source>.<schema>.<table>` (see
/// [`crate::datafusion_engine::DataFusionEngine`]).
#[derive(Debug, Clone)]
pub struct PostgresSource {
    /// Catalog name for this source: lowercase so it can be written
    /// unquoted in SQL (DataFusion folds unquoted identifiers to lowercase).
    pub name: String,
    /// Connection string (URI or key-value form).
    pub uri: Secret,
    /// Schemas (namespaces) to introspect; never empty after validation.
    pub schemas: Vec<String>,
    /// Optional allowlist of table names to register. `None` registers
    /// every base table found in [`Self::schemas`]; `Some` restricts
    /// registration to exactly those names.
    pub tables: Option<Vec<String>>,
}

impl PostgresSource {
    /// Builds a source descriptor directly, for callers that construct the
    /// engine without a config file (tests, embedding).
    pub fn new(name: impl Into<String>, uri: impl Into<String>, schemas: Vec<String>) -> Self {
        Self {
            name: name.into(),
            uri: Secret::new(uri),
            schemas,
            tables: None,
        }
    }

    /// Restricts this source to the named tables (see [`Self::tables`]).
    pub fn with_tables(mut self, tables: Vec<String>) -> Self {
        self.tables = Some(tables);
        self
    }
}

/// Optional persistent cache for ranges read from local Parquet files.
#[derive(Debug, Clone)]
pub struct ParquetCacheConfig {
    pub directory: PathBuf,
    pub max_bytes: u64,
}

/// Flight SQL source, with credentials supplied through environment variables.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlightSqlSource {
    pub name: String,
    pub endpoint: String,
    pub tls_ca_file: Option<PathBuf>,
    pub tls_client_cert_file: Option<PathBuf>,
    pub tls_client_key_file: Option<PathBuf>,
    pub tls_domain_name: Option<String>,
}

impl std::fmt::Debug for FlightSqlSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightSqlSource")
            .field("name", &self.name)
            .field("endpoint", &"[REDACTED]")
            .finish()
    }
}

/// Experimental, process-local branching over a selected source table.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BranchingConfig {
    #[serde(default)]
    pub enabled: bool,
    pub storage_uri: Option<String>,
    /// Fully qualified source table with a unique, non-null Int64 or Utf8 id.
    /// Its isolated snapshot is exposed as sample_events in branch queries only.
    pub source_table: Option<String>,
    /// Unique non-null Int64 or Utf8 key; defaults to id.
    pub key_column: Option<String>,
    #[serde(default)]
    pub additional_tables: Vec<BranchSourceTable>,
    pub default_ttl_seconds: Option<u64>,
    pub max_branch_bytes: Option<u64>,
}

/// An additional source captured under an unqualified branch-local alias.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BranchSourceTable {
    pub source_table: String,
    pub alias: String,
    pub key_column: String,
}

impl std::fmt::Debug for BranchingConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchingConfig")
            .field("enabled", &self.enabled)
            .field(
                "storage_uri",
                &self.storage_uri.as_ref().map(|_| "[REDACTED]"),
            )
            .field("source_table", &self.source_table)
            .field("additional_tables", &self.additional_tables)
            .field("key_column", &self.key_column)
            .field("default_ttl_seconds", &self.default_ttl_seconds)
            .field("max_branch_bytes", &self.max_branch_bytes)
            .finish()
    }
}

/// Fully-resolved application configuration.
#[derive(Debug)]
pub struct Config {
    /// Optional ontology specification loaded after sources.
    pub ontology_path: Option<PathBuf>,
    /// Optional legacy directory registered as the fixed-schema `iceberg` table.
    pub parquet_path: Option<String>,
    /// Optional directory watched for JSON cache-invalidation event files.
    pub cdc_path: Option<String>,
    /// Native PostgreSQL sources, in configured order. May be empty when other
    /// connector families are configured; the first is the primary (it owns the
    /// unqualified table names — see
    /// [`crate::datafusion_engine::DataFusionEngine`]).
    pub postgres_sources: Vec<PostgresSource>,
    /// Generic ADBC drivers, registered alongside native PostgreSQL catalogs.
    pub adbc_sources: Vec<AdbcSource>,
    /// Named local Parquet snapshots with inferred Arrow schemas.
    pub parquet_sources: Vec<ParquetSource>,
    pub iceberg_sources: Vec<IcebergSource>,
    pub flight_sql_sources: Vec<FlightSqlSource>,
    pub branching: Option<BranchingConfig>,
    /// Address for the pgwire server (`igloo serve`). Optional because the
    /// demo mode doesn't need it; serve mode fails fast when it is absent.
    pub listen_addr: Option<String>,
    /// HTTP listener for metrics and health probes in serve mode.
    pub observability_addr: SocketAddr,
    /// Local Parquet range cache, enabled when a directory is configured.
    pub parquet_cache: Option<ParquetCacheConfig>,
    /// Maximum cached query results before LRU eviction (default 1024).
    pub cache_max_entries: usize,
    /// Estimated Arrow batches and key bytes retained by the result cache.
    pub cache_max_bytes: usize,
    /// How long a cached result stays valid (default 300s).
    pub cache_ttl: std::time::Duration,
    /// How often serve mode polls the CDC location for new events
    /// (default 10s).
    pub cdc_poll_interval: std::time::Duration,
}

impl Config {
    /// Parse configuration with an explicit environment lookup. Useful for
    /// embedding and tests without mutating global process environment.
    pub fn from_toml(raw: &str, env: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let file = parse_file_config(raw, "<inline>")?;
        Self::from_sources(file, env)
    }
    /// Loads configuration from the config file (if any) and the process
    /// environment, environment taking precedence.
    pub fn load() -> Result<Self> {
        let file = Self::load_file()?;
        Self::from_sources(file, |key| std::env::var(key).ok())
    }

    fn load_file() -> Result<FileConfig> {
        let (path, explicit) = match std::env::var("IGLOO_CONFIG") {
            Ok(p) => (p, true),
            Err(_) => ("igloo.toml".to_string(), false),
        };
        if !Path::new(&path).exists() {
            if explicit {
                return Err(IglooError::Config(format!(
                    "config file {path:?} (from IGLOO_CONFIG) does not exist"
                )));
            }
            return Ok(FileConfig::default());
        }
        let raw = std::fs::read_to_string(&path)?;
        parse_file_config(&raw, &path)
    }

    /// Resolves the final configuration from a parsed file and an
    /// environment lookup. Separated from `load` so it is unit-testable
    /// without touching the process environment.
    fn from_sources(file: FileConfig, env: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let FileConfig {
            ontology_path: file_ontology_path,
            parquet_path: file_parquet_path,
            cdc_path: file_cdc_path,
            postgres_uri: file_postgres_uri,
            postgres_schemas: file_postgres_schemas,
            sources: file_sources,
            mut adbc_sources,
            parquet_sources,
            mut iceberg_sources,
            flight_sql_sources,
            branching,
            listen_addr: file_listen_addr,
            observability_addr: file_observability_addr,
            parquet_cache_dir: file_parquet_cache_dir,
            parquet_cache_max_bytes: file_parquet_cache_max_bytes,
            cache_max_entries: file_cache_max_entries,
            cache_max_bytes: file_cache_max_bytes,
            cache_ttl_seconds: file_cache_ttl_seconds,
            cdc_poll_seconds: file_cdc_poll_seconds,
        } = file;

        let parquet_path = env("IGLOO_PARQUET_PATH").or(file_parquet_path);
        let cdc_path = env("IGLOO_CDC_PATH").or(file_cdc_path);
        let has_other_sources = !adbc_sources.is_empty()
            || !parquet_sources.is_empty()
            || !iceberg_sources.is_empty()
            || !flight_sql_sources.is_empty();
        for source in &mut iceberg_sources {
            source.token = env(&format!(
                "IGLOO_ICEBERG_{}_TOKEN",
                source.name.to_ascii_uppercase()
            ))
            .map(Secret::new);
        }
        // An explicit non-Postgres source configuration must not accidentally
        // connect to an ambient DATABASE_URL belonging to another application.
        let postgres_sources = if has_other_sources
            && file_sources.is_none()
            && file_postgres_uri.is_none()
            && file_postgres_schemas.is_none()
        {
            Vec::new()
        } else {
            resolve_postgres_sources(file_sources, file_postgres_uri, file_postgres_schemas, &env)?
        };
        for source in &mut adbc_sources {
            source.resolve(&env)?;
        }
        let listen_addr = env("IGLOO_LISTEN_ADDR").or(file_listen_addr);
        let observability_addr = match env("IGLOO_OBSERVABILITY_ADDR").or(file_observability_addr) {
            Some(address) => address.parse().map_err(|_| {
                IglooError::Config("observability_addr must be a valid socket address".into())
            })?,
            None => SocketAddr::from(([127, 0, 0, 1], 8080)),
        };
        let parquet_cache_dir = env("IGLOO_PARQUET_CACHE_DIR").or(file_parquet_cache_dir);
        let parquet_cache_max_bytes =
            env_u64(&env, "IGLOO_PARQUET_CACHE_MAX_BYTES")?.or(file_parquet_cache_max_bytes);
        let parquet_cache = match (parquet_cache_dir, parquet_cache_max_bytes) {
            (Some(path), bytes) if !path.trim().is_empty() && !path.contains("://") => {
                let max_bytes = bytes.unwrap_or(DEFAULT_PARQUET_CACHE_MAX_BYTES);
                if max_bytes == 0 {
                    return Err(IglooError::Config(
                        "parquet_cache_max_bytes must be positive".into(),
                    ));
                }
                Some(ParquetCacheConfig {
                    directory: path.into(),
                    max_bytes,
                })
            }
            (None, None) => None,
            _ => {
                return Err(IglooError::Config(
                    "parquet_cache_dir must be a non-empty local directory".into(),
                ))
            }
        };
        let cache_max_entries = env_u64(&env, "IGLOO_CACHE_MAX_ENTRIES")?
            .or(file_cache_max_entries)
            .unwrap_or(DEFAULT_CACHE_MAX_ENTRIES);
        let cache_ttl_seconds = env_u64(&env, "IGLOO_CACHE_TTL_SECONDS")?
            .or(file_cache_ttl_seconds)
            .unwrap_or(DEFAULT_CACHE_TTL_SECONDS);
        let cache_max_bytes = env_u64(&env, "IGLOO_CACHE_MAX_BYTES")?
            .or(file_cache_max_bytes)
            .unwrap_or(crate::cache_layer::DEFAULT_CACHE_MAX_BYTES as u64);
        let cdc_poll_seconds = env_u64(&env, "IGLOO_CDC_POLL_SECONDS")?
            .or(file_cdc_poll_seconds)
            .unwrap_or(DEFAULT_CDC_POLL_SECONDS);

        let config = Self {
            ontology_path: env("IGLOO_ONTOLOGY_PATH")
                .map(PathBuf::from)
                .or(file_ontology_path),
            parquet_path,
            cdc_path,
            postgres_sources,
            adbc_sources,
            parquet_sources,
            iceberg_sources,
            flight_sql_sources,
            branching,
            listen_addr,
            observability_addr,
            parquet_cache,
            cache_max_entries: usize::try_from(cache_max_entries).map_err(|_| {
                IglooError::Config("cache_max_entries exceeds this platform's capacity".into())
            })?,
            cache_max_bytes: usize::try_from(cache_max_bytes).map_err(|_| {
                IglooError::Config("cache_max_bytes exceeds this platform's capacity".into())
            })?,
            cache_ttl: std::time::Duration::from_secs(cache_ttl_seconds),
            cdc_poll_interval: std::time::Duration::from_secs(cdc_poll_seconds),
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if let Some(branching) = &self.branching {
            let mut names = std::collections::HashSet::new();
            names.insert("sample_events".to_owned());
            for table in &branching.additional_tables {
                validate_source_name(&table.alias)?;
                if table.source_table.trim().is_empty()
                    || table.key_column.trim().is_empty()
                    || !names.insert(table.alias.to_ascii_lowercase())
                {
                    return Err(IglooError::Config(
                        "invalid or duplicate branch table alias".into(),
                    ));
                }
            }
        }
        if self.branching.as_ref().is_some_and(|branching| {
            branching.enabled
                && (branching
                    .source_table
                    .as_ref()
                    .is_none_or(|table| table.trim().is_empty())
                    || branching.storage_uri.as_ref().is_some_and(|uri| {
                        url::Url::parse(uri)
                            .ok()
                            .is_none_or(|url| url.scheme() != "file" || url.to_file_path().is_err())
                    }))
        }) {
            return Err(IglooError::Config(
                "configured-source branching requires source_table and an optional local file storage URI"
                    .into(),
            ));
        }
        if self
            .ontology_path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(IglooError::Config("ontology_path must not be empty".into()));
        }
        if self
            .parquet_path
            .as_ref()
            .is_some_and(|path| path.trim().is_empty())
        {
            return Err(IglooError::Config("parquet_path must not be empty".into()));
        }
        if self
            .cdc_path
            .as_ref()
            .is_some_and(|path| path.trim().is_empty())
        {
            return Err(IglooError::Config("cdc_path must not be empty".into()));
        }
        self.validate_sources()?;
        let mut names: std::collections::HashSet<&str> = self
            .postgres_sources
            .iter()
            .map(|source| source.name.as_str())
            .collect();
        for name in self
            .adbc_sources
            .iter()
            .map(|source| source.name.as_str())
            .chain(
                self.parquet_sources
                    .iter()
                    .map(|source| source.name.as_str()),
            )
            .chain(
                self.flight_sql_sources
                    .iter()
                    .map(|source| source.name.as_str()),
            )
            .chain(
                self.iceberg_sources
                    .iter()
                    .map(|source| source.name.as_str()),
            )
        {
            if !names.insert(name) {
                return Err(IglooError::Config(format!(
                    "duplicate source name {name:?}: names must be unique across connector types"
                )));
            }
        }
        for source in &self.iceberg_sources {
            source.validate()?;
        }
        for source in &self.flight_sql_sources {
            validate_source_name(&source.name)?;
            if !(source.endpoint.starts_with("https://") || source.endpoint.starts_with("http://"))
            {
                return Err(IglooError::Config(
                    "Flight SQL endpoint must use http or https".into(),
                ));
            }
            if source.tls_client_cert_file.is_some() != source.tls_client_key_file.is_some() {
                return Err(IglooError::Config(
                    "Flight SQL client certificate and key must be supplied together".into(),
                ));
            }
        }
        for source in &self.parquet_sources {
            source.validate()?;
        }
        if let Some(addr) = &self.listen_addr {
            addr.parse::<std::net::SocketAddr>().map_err(|e| {
                IglooError::Config(format!(
                    "listen_addr {addr:?} is not a valid socket address (host:port): {e}"
                ))
            })?;
        }
        if self.cache_max_entries == 0 {
            return Err(IglooError::Config(
                "cache_max_entries must be positive".into(),
            ));
        }
        if self.cache_ttl.is_zero() {
            return Err(IglooError::Config(
                "cache_ttl_seconds must be positive".into(),
            ));
        }
        if self.cache_max_bytes == 0 {
            return Err(IglooError::Config(
                "cache_max_bytes must be positive".into(),
            ));
        }
        if self.cdc_poll_interval.is_zero() {
            return Err(IglooError::Config(
                "cdc_poll_seconds must be positive".into(),
            ));
        }
        Ok(())
    }

    /// Validates every source: usable catalog name, unique across sources,
    /// plausible connection string, and non-empty schema/table lists. Each
    /// message names the offending source so a multi-source file is
    /// debuggable.
    fn validate_sources(&self) -> Result<()> {
        if self.postgres_sources.is_empty()
            && self.adbc_sources.is_empty()
            && self.parquet_sources.is_empty()
            && self.iceberg_sources.is_empty()
            && self.flight_sql_sources.is_empty()
        {
            return Err(IglooError::Config(
                "at least one source must be configured \
                 (native PostgreSQL, adbc_sources, parquet_sources, or iceberg_sources)"
                    .into(),
            ));
        }
        validate_source_names(&self.postgres_sources)?;
        for source in &self.postgres_sources {
            let uri = source.uri.expose();
            let looks_like_uri = uri.starts_with("postgres://") || uri.starts_with("postgresql://");
            let looks_like_kv = uri.contains('=');
            if !(looks_like_uri || looks_like_kv) {
                return Err(IglooError::Config(format!(
                    "uri for source {:?} must be a postgres:// URI or key-value \
                     connection string",
                    source.name
                )));
            }
            if source.schemas.is_empty() {
                return Err(IglooError::Config(format!(
                    "schemas for source {:?} must list at least one schema",
                    source.name
                )));
            }
            if source.schemas.iter().any(|s| s.trim().is_empty()) {
                return Err(IglooError::Config(format!(
                    "schemas for source {:?} must not contain empty schema names",
                    source.name
                )));
            }
            match &source.tables {
                Some(tables) if tables.is_empty() => {
                    return Err(IglooError::Config(format!(
                        "tables for source {:?} is an empty allowlist, which would register \
                         nothing; omit the key to register every table",
                        source.name
                    )));
                }
                Some(tables) if tables.iter().any(|t| t.trim().is_empty()) => {
                    return Err(IglooError::Config(format!(
                        "tables for source {:?} must not contain empty table names",
                        source.name
                    )));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// The first native PostgreSQL source, if configured. Other connector
    /// families do not require a PostgreSQL source.
    pub fn primary_source(&self) -> Option<&PostgresSource> {
        self.postgres_sources.first()
    }

    /// The listen address, required in serve mode.
    pub fn require_listen_addr(&self) -> Result<&str> {
        self.listen_addr.as_deref().ok_or_else(|| {
            IglooError::Config(
                "missing required configuration for serve mode: listen_addr \
                 (set IGLOO_LISTEN_ADDR, or listen_addr in igloo.toml)"
                    .into(),
            )
        })
    }
}

/// TOML errors can contain source excerpts and even offending string values,
/// which may include database credentials. Report the location without them.
fn parse_file_config(raw: &str, path: &str) -> Result<FileConfig> {
    toml::from_str(raw).map_err(|e: toml::de::Error| {
        let location = e.span().map(|span| {
            let line = raw.as_bytes()[..span.start.min(raw.len())]
                .iter()
                .filter(|&&byte| byte == b'\n')
                .count()
                + 1;
            format!(" at line {line}")
        });
        IglooError::Config(format!(
            "invalid config file {:?}{}; check TOML syntax, field names and types",
            path,
            location.unwrap_or_default()
        ))
    })
}

/// Resolves the configured PostgreSQL sources from the two mutually
/// exclusive file forms plus environment overrides.
///
/// * `[[sources]]` present → one source per entry, each URI/schema list
///   overridable by `IGLOO_SOURCE_<NAME>_URI` / `IGLOO_SOURCE_<NAME>_SCHEMAS`
///   so credentials need never be written to a file.
/// * otherwise → the single-source `postgres_uri`/`postgres_schemas` keys
///   (with the historical `DATABASE_URL` / `IGLOO_POSTGRES_URI` /
///   `IGLOO_POSTGRES_SCHEMAS` overrides), registered under the name
///   [`DEFAULT_SOURCE_NAME`].
///
/// Mixing the two forms *in the file* is an error rather than a guess. Flat
/// environment variables alongside `[[sources]]` are ignored with a warning:
/// erroring there would break every shell that happens to export
/// `DATABASE_URL`.
fn resolve_postgres_sources(
    file_sources: Option<Vec<FileSource>>,
    file_postgres_uri: Option<String>,
    file_postgres_schemas: Option<Vec<String>>,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<Vec<PostgresSource>> {
    let env_uri = env("DATABASE_URL").or_else(|| env("IGLOO_POSTGRES_URI"));
    let env_schemas = env("IGLOO_POSTGRES_SCHEMAS").map(|raw| split_csv(&raw));

    let Some(entries) = file_sources else {
        let uri = env_uri
            .or(file_postgres_uri)
            .ok_or_else(|| missing("postgres_uri", "IGLOO_POSTGRES_URI or DATABASE_URL"))?;
        let schemas = env_schemas
            .or(file_postgres_schemas)
            .unwrap_or_else(|| vec![DEFAULT_POSTGRES_SCHEMA.to_string()]);
        return Ok(vec![PostgresSource {
            name: DEFAULT_SOURCE_NAME.to_string(),
            uri: Secret::new(uri),
            schemas,
            tables: None,
        }]);
    };

    if file_postgres_uri.is_some() || file_postgres_schemas.is_some() {
        return Err(IglooError::Config(
            "config file sets both [[sources]] and the single-source keys \
             postgres_uri/postgres_schemas: pick one form (move the \
             single-source settings into a [[sources]] entry)"
                .into(),
        ));
    }
    if env_uri.is_some() || env_schemas.is_some() {
        log::warn!(
            "[[sources]] is configured, so DATABASE_URL / IGLOO_POSTGRES_URI / \
             IGLOO_POSTGRES_SCHEMAS are ignored; override a named source with \
             IGLOO_SOURCE_<NAME>_URI or IGLOO_SOURCE_<NAME>_SCHEMAS instead"
        );
    }
    if entries.is_empty() {
        return Err(IglooError::Config(
            "sources is empty: list at least one [[sources]] entry".into(),
        ));
    }

    entries
        .into_iter()
        .map(|entry| resolve_named_source(entry, env))
        .collect()
}

/// Resolves one `[[sources]]` entry, applying its per-source environment
/// overrides. The name is validated first because it determines the
/// environment keys.
fn resolve_named_source(
    entry: FileSource,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<PostgresSource> {
    let name = entry.name.trim().to_string();
    validate_source_name(&name)?;
    let uri = source_env(env, &name, "URI").or(entry.uri).ok_or_else(|| {
        IglooError::Config(format!(
            "missing required configuration: uri for source {:?} \
             (set {}, or uri in its [[sources]] entry)",
            name,
            source_env_key(&name, "URI")
        ))
    })?;
    let schemas = source_env(env, &name, "SCHEMAS")
        .map(|raw| split_csv(&raw))
        .or(entry.schemas)
        .unwrap_or_else(|| vec![DEFAULT_POSTGRES_SCHEMA.to_string()]);
    Ok(PostgresSource {
        name,
        uri: Secret::new(uri),
        schemas,
        tables: entry.tables,
    })
}

/// The environment variable that overrides `suffix` for a named source, e.g.
/// source `orders_db` → `IGLOO_SOURCE_ORDERS_DB_URI`.
fn source_env_key(name: &str, suffix: &str) -> String {
    format!("IGLOO_SOURCE_{}_{}", name.to_ascii_uppercase(), suffix)
}

fn source_env(env: &impl Fn(&str) -> Option<String>, name: &str, suffix: &str) -> Option<String> {
    env(&source_env_key(name, suffix))
}

pub(crate) fn validate_source_names(sources: &[PostgresSource]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    for source in sources {
        validate_source_name(&source.name)?;
        if !seen.insert(source.name.as_str()) {
            return Err(IglooError::Config(format!(
                "duplicate source name {:?}: source names must be unique",
                source.name
            )));
        }
    }
    Ok(())
}

/// A source name must be usable as an unquoted SQL catalog name: DataFusion
/// folds unquoted identifiers to lowercase, so an uppercase name would be
/// unreachable as `<source>.<schema>.<table>`.
pub(crate) fn validate_source_name(name: &str) -> Result<()> {
    let invalid = |reason: &str| {
        IglooError::Config(format!(
            "invalid source name {name:?}: {reason} (use lowercase letters, digits and \
             underscores, starting with a letter)"
        ))
    };
    let mut chars = name.chars();
    match chars.next() {
        None => return Err(invalid("it is empty")),
        Some(c) if !c.is_ascii_lowercase() => {
            return Err(invalid("it must start with a lowercase ASCII letter"))
        }
        Some(_) => {}
    }
    if let Some(bad) = chars.find(|c| !(c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_'))
    {
        return Err(invalid(&format!("{bad:?} is not allowed")));
    }
    if RESERVED_SOURCE_NAMES.contains(&name) {
        return Err(IglooError::Config(format!(
            "invalid source name {name:?}: it is reserved by the query engine"
        )));
    }
    Ok(())
}

/// Splits a comma-separated environment value, trimming entries and dropping
/// empty ones (so " , " collapses to an empty list and fails validation
/// rather than silently defaulting).
fn split_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Reads an optional non-negative integer from the environment, failing
/// loudly on unparseable values instead of ignoring them.
fn env_u64(env: &impl Fn(&str) -> Option<String>, key: &str) -> Result<Option<u64>> {
    env(key)
        .map(|raw| {
            raw.parse::<u64>().map_err(|_| {
                IglooError::Config(format!("{key} must be a non-negative integer, got {raw:?}"))
            })
        })
        .transpose()
}

fn missing(key: &str, how: &str) -> IglooError {
    IglooError::Config(format!(
        "missing required configuration: {key} (set {how}, or {key} in igloo.toml)"
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        parse_file_config, Config, FileConfig, FileSource, PostgresSource, Secret,
        DEFAULT_SOURCE_NAME,
    };

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn full_file() -> FileConfig {
        FileConfig {
            ontology_path: None,
            parquet_path: Some("/data/parquet".into()),
            cdc_path: Some("/data/cdc".into()),
            postgres_uri: Some("postgres://u:p@db:5432/mydb".into()),
            postgres_schemas: None,
            sources: None,
            adbc_sources: Vec::new(),
            parquet_sources: Vec::new(),
            iceberg_sources: Vec::new(),
            flight_sql_sources: Vec::new(),
            branching: None,
            listen_addr: None,
            observability_addr: None,
            parquet_cache_dir: None,
            parquet_cache_max_bytes: None,
            cache_max_entries: None,
            cache_max_bytes: None,
            cache_ttl_seconds: None,
            cdc_poll_seconds: None,
        }
    }

    /// A file that uses the multi-source form: no flat postgres keys.
    fn sources_file(sources: Vec<FileSource>) -> FileConfig {
        FileConfig {
            postgres_uri: None,
            postgres_schemas: None,
            sources: Some(sources),
            ..full_file()
        }
    }

    fn source_entry(name: &str, uri: Option<&str>) -> FileSource {
        FileSource {
            name: name.into(),
            uri: uri.map(str::to_string),
            schemas: None,
            tables: None,
        }
    }

    /// The primary source's connection string, for brevity in assertions.
    fn primary_uri(config: &Config) -> &str {
        config.primary_source().unwrap().uri.expose()
    }

    #[test]
    fn missing_postgres_uri_names_the_key_and_env_vars() {
        let file = FileConfig {
            postgres_uri: None,
            ..full_file()
        };
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("postgres_uri"), "got: {err}");
        assert!(err.contains("IGLOO_POSTGRES_URI"), "got: {err}");
        assert!(err.contains("DATABASE_URL"), "got: {err}");
    }

    #[test]
    fn env_overrides_file() {
        let config = Config::from_sources(full_file(), |key| {
            (key == "IGLOO_PARQUET_PATH").then(|| "/env/parquet".to_string())
        })
        .unwrap();
        assert_eq!(config.parquet_path.as_deref(), Some("/env/parquet"));
        assert_eq!(config.cdc_path.as_deref(), Some("/data/cdc"));
    }

    #[test]
    fn database_url_takes_precedence_over_igloo_postgres_uri() {
        let config = Config::from_sources(full_file(), |key| match key {
            "DATABASE_URL" => Some("postgres://from-database-url/db".to_string()),
            "IGLOO_POSTGRES_URI" => Some("postgres://from-igloo-uri/db".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(primary_uri(&config), "postgres://from-database-url/db");
    }

    #[test]
    fn file_alone_is_sufficient() {
        let config = Config::from_sources(full_file(), no_env).unwrap();
        assert_eq!(config.parquet_path.as_deref(), Some("/data/parquet"));
        assert_eq!(primary_uri(&config), "postgres://u:p@db:5432/mydb");
    }

    #[test]
    fn invalid_postgres_uri_is_rejected() {
        let file = FileConfig {
            postgres_uri: Some("not-a-connection-string".into()),
            ..full_file()
        };
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("uri"), "got: {err}");
        assert!(err.contains(DEFAULT_SOURCE_NAME), "got: {err}");
    }

    #[test]
    fn listen_addr_is_optional_but_validated() {
        let absent = Config::from_sources(full_file(), no_env).unwrap();
        assert!(absent.listen_addr.is_none());
        let err = absent.require_listen_addr().unwrap_err().to_string();
        assert!(err.contains("IGLOO_LISTEN_ADDR"), "got: {err}");

        let valid = Config::from_sources(full_file(), |key| {
            (key == "IGLOO_LISTEN_ADDR").then(|| "127.0.0.1:5442".to_string())
        })
        .unwrap();
        assert_eq!(valid.require_listen_addr().unwrap(), "127.0.0.1:5442");

        let invalid = Config::from_sources(full_file(), |key| {
            (key == "IGLOO_LISTEN_ADDR").then(|| "not-an-address".to_string())
        });
        let err = invalid.unwrap_err().to_string();
        assert!(err.contains("listen_addr"), "got: {err}");
    }

    #[test]
    fn cache_directory_is_opt_in_and_observability_defaults_to_loopback() {
        let config = Config::from_sources(full_file(), no_env).unwrap();
        assert!(config.parquet_cache.is_none());
        assert_eq!(config.observability_addr.to_string(), "127.0.0.1:8080");
        let config = Config::from_sources(full_file(), |key| match key {
            "IGLOO_PARQUET_CACHE_DIR" => Some("/cache/igloo".into()),
            "IGLOO_PARQUET_CACHE_MAX_BYTES" => Some("4096".into()),
            "IGLOO_OBSERVABILITY_ADDR" => Some("127.0.0.1:0".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(config.parquet_cache.unwrap().max_bytes, 4096);
        assert_eq!(config.observability_addr.port(), 0);
        assert!(Config::from_sources(full_file(), |key| {
            (key == "IGLOO_PARQUET_CACHE_DIR").then(|| "s3://bucket".into())
        })
        .is_err());
    }

    #[test]
    fn cache_settings_default_and_override() {
        let defaults = Config::from_sources(full_file(), no_env).unwrap();
        assert_eq!(defaults.cache_max_entries, 1024);
        assert_eq!(
            defaults.cache_max_bytes,
            crate::cache_layer::DEFAULT_CACHE_MAX_BYTES
        );
        assert_eq!(defaults.cache_ttl.as_secs(), 300);
        assert_eq!(defaults.cdc_poll_interval.as_secs(), 10);

        let file = FileConfig {
            cache_max_entries: Some(8),
            cache_max_bytes: Some(4096),
            cache_ttl_seconds: Some(30),
            ..full_file()
        };
        let overridden = Config::from_sources(file, |key| match key {
            "IGLOO_CACHE_MAX_ENTRIES" => Some("16".to_string()),
            "IGLOO_CACHE_MAX_BYTES" => Some("8192".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(overridden.cache_max_entries, 16, "env beats file");
        assert_eq!(
            overridden.cache_max_bytes, 8192,
            "byte-budget env beats file"
        );
        assert_eq!(overridden.cache_ttl.as_secs(), 30, "file beats default");
    }

    #[cfg(target_pointer_width = "32")]
    #[test]
    fn cache_capacity_above_platform_limit_is_rejected() {
        let file = FileConfig {
            cache_max_entries: Some(u32::MAX as u64 + 1),
            ..full_file()
        };
        let error = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(error.contains("cache_max_entries"), "{error}");
    }

    #[test]
    fn invalid_cache_settings_are_rejected() {
        let err = Config::from_sources(
            FileConfig {
                cache_max_bytes: Some(0),
                ..full_file()
            },
            no_env,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("cache_max_bytes"), "got: {err}");

        let err = Config::from_sources(full_file(), |key| {
            (key == "IGLOO_CACHE_MAX_BYTES").then(|| "unlimited".to_string())
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("IGLOO_CACHE_MAX_BYTES"), "got: {err}");
        let zero_capacity = FileConfig {
            cache_max_entries: Some(0),
            ..full_file()
        };
        let err = Config::from_sources(zero_capacity, no_env)
            .unwrap_err()
            .to_string();
        assert!(err.contains("cache_max_entries"), "got: {err}");

        let bad_env = Config::from_sources(full_file(), |key| {
            (key == "IGLOO_CACHE_TTL_SECONDS").then(|| "soon".to_string())
        });
        let err = bad_env.unwrap_err().to_string();
        assert!(err.contains("IGLOO_CACHE_TTL_SECONDS"), "got: {err}");
    }

    #[test]
    fn flight_source_config_suppresses_ambient_postgres_and_redacts_endpoint() {
        let file = parse_file_config(
            "[[flight_sql_sources]]\nname = \"flight\"\nendpoint = \"https://example.test\"",
            "test.toml",
        )
        .unwrap();
        let config = Config::from_sources(file, |key| {
            (key == "DATABASE_URL").then(|| "postgres://unexpected".into())
        })
        .unwrap();
        assert!(config.postgres_sources.is_empty());
        assert_eq!(config.flight_sql_sources.len(), 1);
        assert!(!format!("{:?}", config.flight_sql_sources[0]).contains("example.test"));
    }

    #[test]
    fn configured_branching_fails_closed_and_redacts_storage_uri() {
        let file = parse_file_config(
            "postgres_uri = \"postgres://localhost/test\"\n[branching]\nenabled = true\nstorage_uri = \"s3://user:secret@example.test/path\"",
            "test.toml",
        )
        .unwrap();
        assert!(!format!("{:?}", file.branching.as_ref().unwrap()).contains("secret"));
        let error = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(error.contains("requires source_table"), "{error}");
    }

    #[test]
    fn branch_table_aliases_reject_collisions() {
        let base = "postgres_uri = 'postgres://localhost/test'\n[branching]\nenabled = true\nsource_table = 'postgres.public.events'\n";
        for alias in ["sample_events", "bad.name"] {
            let text = format!("{base}[[branching.additional_tables]]\nsource_table = 'postgres.public.items'\nalias = '{alias}'\nkey_column = 'id'\n");
            assert!(Config::from_toml(&text, no_env).is_err());
        }
    }

    // --- single-source (flat) form ------------------------------------------

    #[test]
    fn flat_keys_become_one_source_named_postgres() {
        let config = Config::from_sources(full_file(), no_env).unwrap();
        assert_eq!(config.postgres_sources.len(), 1);
        let source = config.primary_source().unwrap();
        assert_eq!(source.name, DEFAULT_SOURCE_NAME);
        assert_eq!(source.schemas, vec!["public".to_string()]);
        assert!(source.tables.is_none(), "no allowlist by default");
    }

    #[test]
    fn postgres_schemas_defaults_to_public() {
        let config = Config::from_sources(full_file(), no_env).unwrap();
        assert_eq!(
            config.primary_source().unwrap().schemas,
            vec!["public".to_string()]
        );
    }

    #[test]
    fn postgres_schemas_from_file() {
        let file = FileConfig {
            postgres_schemas: Some(vec!["public".into(), "analytics".into()]),
            ..full_file()
        };
        let config = Config::from_sources(file, no_env).unwrap();
        assert_eq!(
            config.primary_source().unwrap().schemas,
            vec!["public", "analytics"]
        );
    }

    #[test]
    fn postgres_schemas_env_overrides_file_and_splits_csv() {
        let file = FileConfig {
            postgres_schemas: Some(vec!["fromfile".into()]),
            ..full_file()
        };
        let config = Config::from_sources(file, |key| {
            (key == "IGLOO_POSTGRES_SCHEMAS").then(|| " public , analytics ,reporting".to_string())
        })
        .unwrap();
        assert_eq!(
            config.primary_source().unwrap().schemas,
            vec!["public", "analytics", "reporting"],
            "env wins, is trimmed and split on commas"
        );
    }

    #[test]
    fn empty_postgres_schemas_list_is_rejected() {
        let file = FileConfig {
            postgres_schemas: Some(vec![]),
            ..full_file()
        };
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("schemas"), "got: {err}");

        // An env value of only commas/whitespace collapses to empty and is
        // rejected too, rather than silently falling back to a default.
        let err = Config::from_sources(full_file(), |key| {
            (key == "IGLOO_POSTGRES_SCHEMAS").then(|| " , ".to_string())
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("schemas"), "got: {err}");
    }

    // --- multi-source ([[sources]]) form -------------------------------------

    #[test]
    fn sources_are_resolved_in_order_with_defaults() {
        let file = sources_file(vec![
            FileSource {
                schemas: Some(vec!["public".into(), "billing".into()]),
                tables: Some(vec!["orders".into()]),
                ..source_entry("orders_db", Some("postgres://o@db/orders"))
            },
            source_entry("crm", Some("postgres://c@db/crm")),
        ]);
        let config = Config::from_sources(file, no_env).unwrap();

        let names: Vec<&str> = config
            .postgres_sources
            .iter()
            .map(|s| s.name.as_str())
            .collect();
        assert_eq!(names, vec!["orders_db", "crm"], "configured order kept");
        assert_eq!(config.primary_source().unwrap().name, "orders_db");
        assert_eq!(
            config.postgres_sources[0].schemas,
            vec!["public", "billing"]
        );
        assert_eq!(
            config.postgres_sources[0].tables.as_deref(),
            Some(["orders".to_string()].as_slice())
        );
        assert_eq!(
            config.postgres_sources[1].schemas,
            vec!["public".to_string()],
            "schemas default to public per source"
        );
        assert_eq!(primary_uri(&config), "postgres://o@db/orders");
    }

    #[test]
    fn per_source_env_supplies_uri_and_schemas() {
        // The file names the source but holds no credentials: the URI comes
        // from IGLOO_SOURCE_<NAME>_URI, so secrets stay out of the file.
        let file = sources_file(vec![source_entry("orders_db", None)]);
        let config = Config::from_sources(file, |key| match key {
            "IGLOO_SOURCE_ORDERS_DB_URI" => Some("postgres://from-env/orders".to_string()),
            "IGLOO_SOURCE_ORDERS_DB_SCHEMAS" => Some("public, billing".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(primary_uri(&config), "postgres://from-env/orders");
        assert_eq!(
            config.primary_source().unwrap().schemas,
            vec!["public", "billing"]
        );
    }

    #[test]
    fn per_source_env_overrides_the_file_uri() {
        let file = sources_file(vec![source_entry("crm", Some("postgres://in-file/crm"))]);
        let config = Config::from_sources(file, |key| {
            (key == "IGLOO_SOURCE_CRM_URI").then(|| "postgres://from-env/crm".to_string())
        })
        .unwrap();
        assert_eq!(primary_uri(&config), "postgres://from-env/crm");
    }

    #[test]
    fn source_without_uri_anywhere_names_the_env_key() {
        let file = sources_file(vec![source_entry("orders_db", None)]);
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("orders_db"), "got: {err}");
        assert!(err.contains("IGLOO_SOURCE_ORDERS_DB_URI"), "got: {err}");
    }

    #[test]
    fn mixing_sources_with_flat_keys_in_the_file_is_rejected() {
        let file = FileConfig {
            sources: Some(vec![source_entry("crm", Some("postgres://c@db/crm"))]),
            ..full_file() // still carries postgres_uri
        };
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("[[sources]]"), "got: {err}");
        assert!(err.contains("postgres_uri"), "got: {err}");
    }

    #[test]
    fn flat_env_vars_do_not_override_named_sources() {
        // An inherited DATABASE_URL must not silently redirect a multi-source
        // deployment (it is ignored, with a warning).
        let file = sources_file(vec![source_entry("crm", Some("postgres://in-file/crm"))]);
        let config = Config::from_sources(file, |key| {
            (key == "DATABASE_URL").then(|| "postgres://inherited/other".to_string())
        })
        .unwrap();
        assert_eq!(config.postgres_sources.len(), 1);
        assert_eq!(primary_uri(&config), "postgres://in-file/crm");
    }

    #[test]
    fn empty_sources_list_is_rejected() {
        let err = Config::from_sources(sources_file(vec![]), no_env)
            .unwrap_err()
            .to_string();
        assert!(err.contains("sources"), "got: {err}");
    }

    #[test]
    fn duplicate_source_names_are_rejected() {
        let file = sources_file(vec![
            source_entry("crm", Some("postgres://a@db/one")),
            source_entry("crm", Some("postgres://b@db/two")),
        ]);
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("duplicate source name"), "got: {err}");
        assert!(err.contains("crm"), "got: {err}");
    }

    #[test]
    fn source_names_must_be_usable_as_unquoted_sql_identifiers() {
        for bad in ["Orders", "9lives", "with-dash", "with space", ""] {
            let file = sources_file(vec![source_entry(bad, Some("postgres://a@db/one"))]);
            let err = Config::from_sources(file, no_env)
                .unwrap_err()
                .to_string()
                .to_lowercase();
            assert!(
                err.contains("source name"),
                "name {bad:?} should be rejected; got: {err}"
            );
        }
        // Legal names round-trip.
        for good in ["crm", "orders_db", "pg2"] {
            let file = sources_file(vec![source_entry(good, Some("postgres://a@db/one"))]);
            let config = Config::from_sources(file, no_env)
                .unwrap_or_else(|e| panic!("name {good:?} should be accepted: {e}"));
            assert_eq!(config.primary_source().unwrap().name, good);
        }
    }

    #[test]
    fn reserved_source_names_are_rejected() {
        for reserved in ["datafusion", "information_schema"] {
            let file = sources_file(vec![source_entry(reserved, Some("postgres://a@db/one"))]);
            let err = Config::from_sources(file, no_env).unwrap_err().to_string();
            assert!(err.contains("reserved"), "got: {err}");
        }
    }

    #[test]
    fn source_names_are_trimmed_before_validation() {
        let file = sources_file(vec![source_entry("  crm  ", Some("postgres://a@db/one"))]);
        let config = Config::from_sources(file, no_env).unwrap();
        assert_eq!(config.primary_source().unwrap().name, "crm");
    }

    #[test]
    fn empty_table_allowlist_is_rejected() {
        let file = sources_file(vec![FileSource {
            tables: Some(vec![]),
            ..source_entry("crm", Some("postgres://a@db/one"))
        }]);
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("tables"), "got: {err}");

        let file = sources_file(vec![FileSource {
            tables: Some(vec!["  ".into()]),
            ..source_entry("crm", Some("postgres://a@db/one"))
        }]);
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("tables"), "got: {err}");
    }

    #[test]
    fn invalid_source_uri_names_the_source() {
        let file = sources_file(vec![source_entry("crm", Some("nonsense"))]);
        let err = Config::from_sources(file, no_env).unwrap_err().to_string();
        assert!(err.contains("crm"), "got: {err}");
        assert!(err.contains("uri"), "got: {err}");
    }

    #[test]
    fn multi_source_toml_round_trips() {
        // The documented file shape parses, including per-source keys.
        let toml_text = r#"
            parquet_path = "/data/parquet"
            cdc_path = "/data/cdc"

            [[sources]]
            name = "orders_db"
            uri = "postgres://u@db:5432/orders"
            schemas = ["public", "billing"]
            tables = ["orders"]

            [[sources]]
            name = "crm"
            uri = "postgres://u@db:5432/crm"
        "#;
        let file: FileConfig = toml::from_str(toml_text).expect("parses");
        let config = Config::from_sources(file, no_env).unwrap();
        assert_eq!(config.postgres_sources.len(), 2);
        assert_eq!(config.postgres_sources[1].name, "crm");
    }

    #[test]
    fn unknown_source_keys_are_rejected() {
        let toml_text = r#"
            parquet_path = "/data/parquet"
            cdc_path = "/data/cdc"

            [[sources]]
            name = "crm"
            uri = "postgres://u@db/crm"
            schema = "public"
        "#;
        assert!(
            toml::from_str::<FileConfig>(toml_text).is_err(),
            "a typo inside [[sources]] must fail loudly"
        );
    }

    // --- misc ---------------------------------------------------------------

    #[test]
    fn ontology_path_from_file_and_environment() {
        let mut file = full_file();
        file.ontology_path = Some("file.toml".into());
        let config = Config::from_sources(file, |key| {
            (key == "IGLOO_ONTOLOGY_PATH").then(|| "env.toml".to_owned())
        })
        .unwrap();
        assert_eq!(
            config.ontology_path.as_deref(),
            Some(std::path::Path::new("env.toml"))
        );
    }

    #[test]
    fn empty_paths_are_rejected() {
        let file = FileConfig {
            parquet_path: Some("   ".into()),
            ..full_file()
        };
        assert!(Config::from_sources(file, no_env).is_err());
    }

    #[test]
    fn secret_never_leaks_in_debug_display_or_config_debug() {
        let secret = Secret::new("postgres://user:hunter2@db/igloo");
        assert_eq!(format!("{secret:?}"), "Secret(***)");
        assert_eq!(format!("{secret}"), "***");

        let config = Config::from_sources(full_file(), no_env).unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains("u:p@"), "credentials leaked: {debug}");

        // Per-source URIs are redacted too, not just a top-level field.
        let file = sources_file(vec![source_entry(
            "crm",
            Some("postgres://user:hunter2@db/crm"),
        )]);
        let config = Config::from_sources(file, no_env).unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains("hunter2"), "credentials leaked: {debug}");
        // The source itself must be safe to log on its own.
        let source_debug = format!("{:?}", config.primary_source().unwrap());
        assert!(
            !source_debug.contains("hunter2"),
            "credentials leaked: {source_debug}"
        );
    }

    #[test]
    fn source_descriptors_are_constructible_without_a_file() {
        let source = PostgresSource::new("crm", "postgres://u@db/crm", vec!["public".into()])
            .with_tables(vec!["customers".into()]);
        assert_eq!(source.name, "crm");
        assert_eq!(source.uri.expose(), "postgres://u@db/crm");
        assert_eq!(
            source.tables.as_deref(),
            Some(["customers".to_string()].as_slice())
        );
    }

    #[test]
    fn unknown_file_keys_are_rejected() {
        let err = toml::from_str::<FileConfig>("postgress_uri = \"typo\"");
        assert!(err.is_err(), "unknown keys must fail loudly");
    }

    #[test]
    fn invalid_config_does_not_disclose_values() {
        for raw in [
            "postgres_uri = \"postgres://user:password@host/db\"\nunknown = true\n",
            "cache_max_entries = \"password\"\n",
        ] {
            let error = match parse_file_config(raw, "igloo.toml") {
                Ok(_) => panic!("invalid config accepted"),
                Err(error) => error.to_string(),
            };
            assert!(error.contains("igloo.toml"));
            assert!(!error.contains("password"), "{error}");
        }
    }
    #[test]
    fn iceberg_requires_opt_in_and_valid_loopback_uri() {
        let base = r#"
            [[iceberg_sources]]
            name = "lake"
            uri = "http://127.0.0.1:8181"
            [[iceberg_sources.tables]]
            namespace = "analytics"
            name = "events"
        "#;
        let error = super::Config::from_toml(base, |_| None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("allow_local_storage"));
        let opted_in = base.replace(
            "name = \"lake\"",
            "name = \"lake\"\nallow_local_storage = true",
        );
        assert!(super::Config::from_toml(&opted_in, |_| None).is_ok());
        let remote = base
            .replace("name = \"lake\"", "name = \"lake\"\nstorage_type = \"s3\"")
            .replace("http://127.0.0.1:8181", "https://catalog.example.com");
        assert!(super::Config::from_toml(&remote, |_| None).is_ok());
        for uri in [
            "http://example.com",
            "file:///tmp/catalog",
            "http://user:password@localhost",
        ] {
            let raw = opted_in.replace("http://127.0.0.1:8181", uri);
            let error = super::Config::from_toml(&raw, |_| None)
                .unwrap_err()
                .to_string();
            assert!(!error.contains("password"));
        }
    }
}
