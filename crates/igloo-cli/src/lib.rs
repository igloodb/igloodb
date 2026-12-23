//! Command dispatch and service bootstrap.

pub mod agent_cli;
pub mod cdc_cli;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::{SessionConfig, SessionContext};

use igloo_query::cache_layer::Cache;
use igloo_query::cdc_sync::CdcListener;
use igloo_query::config::{Config, Secret};
use igloo_query::datafusion_engine::DataFusionEngine;
use igloo_query::errors::{IglooError, Result};
use igloo_query::{adbc_postgres, adbc_secrets, config};
use igloo_server::flight_sql::IglooFlightServer;
use igloo_server::observability::Observability;
use igloo_server::server::{self, PgWireSecurity};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use tokio::net::TcpListener;

const DEFAULT_FLIGHT_ADDR: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50051));

pub async fn run() -> Result<()> {
    // Logs go to stderr. Defaults to `info` but respects RUST_LOG if set.
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(command) = args.first() {
        if matches!(command.as_str(), "--help" | "-h" | "help") {
            print!("{}", crate::agent_cli::HELP);
            return Ok(());
        }
        if matches!(command.as_str(), "--version" | "-V") {
            println!("igloo {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        if command == "token" {
            return issue_token(&args[1..]);
        }
        if command == "secret" {
            return encrypt_adbc_secret(&args[1..]);
        }
        if command == "serve-flight" && args.len() == 1 {
            let ctx =
                SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
            let addr = configured_flight_addr()?.unwrap_or(DEFAULT_FLIGHT_ADDR);
            return serve_flight(ctx, addr).await;
        }
        if matches!(
            command.as_str(),
            "query"
                | "schema"
                | "explain"
                | "mcp"
                | "mcp-http"
                | "cdc-check"
                | "branch"
                | "capabilities"
                | "connectors"
        ) {
            let result = if command == "cdc-check" {
                crate::cdc_cli::run(args[1..].to_vec())
                    .await
                    .map(|value| println!("{value}"))
            } else {
                crate::agent_cli::run(command, args[1..].to_vec()).await
            };
            if let Err(error) = result {
                // Never write non-protocol output into an MCP transport.
                if matches!(command.as_str(), "mcp" | "mcp-http") {
                    eprintln!("{}", error.envelope());
                } else {
                    println!("{}", error.envelope());
                }
                std::process::exit(2);
            }
            return Ok(());
        }
        if !matches!(command.as_str(), "serve" | "crypto-demo")
            || (args.len() > 1
                && !(command == "serve"
                    && args.len() == 3
                    && args[1] == "--ontology"
                    && !args[2].starts_with("--")))
        {
            eprintln!("Unknown command or argument. Run igloo --help.");
            std::process::exit(2);
        }
    }

    // `igloo crypto-demo` is self-contained (Parquet-only): it synthesizes
    // deterministic sample OHLCV data if the directory is empty and prints a
    // suite of crypto market metrics computed through DataFusion. It needs no
    // Postgres and deliberately skips config loading, which would otherwise
    // fail fast on settings the demo doesn't use.
    if std::env::args().nth(1).as_deref() == Some("crypto-demo") {
        let dir = std::env::var("IGLOO_CRYPTO_PARQUET_PATH")
            .unwrap_or_else(|_| "./crypto_ohlcv_data".to_string());
        return igloo_query::crypto_metrics::run_crypto_demo_with_ontology(
            &dir,
            igloo_query::agent::DEMO_ONTOLOGY,
        )
        .await;
    }

    let mut config = load_config_or_exit();
    if args.first().is_some_and(|arg| arg == "serve") && args.len() == 3 {
        config.ontology_path = Some(args[2].clone().into());
    }

    // `igloo serve` runs the long-lived pgwire server; plain `igloo` runs
    // the single-query demo below.
    if std::env::args().nth(1).as_deref() == Some("serve") {
        return serve(config).await;
    }

    let primary = config.primary_source().ok_or_else(|| igloo_query::errors::IglooError::Config(
        "the legacy demo needs a native PostgreSQL source; use query, schema, mcp or serve for other connectors".into()))?;
    let cdc_path = config.cdc_path.as_deref().ok_or_else(|| {
        igloo_query::errors::IglooError::Config("the legacy demo needs cdc_path".into())
    })?;
    if config.parquet_path.is_none() {
        return Err(igloo_query::errors::IglooError::Config(
            "the legacy demo needs parquet_path".into(),
        ));
    }

    log::info!("Initializing Igloo components...");
    let cache = Cache::with_limits(
        config.cache_max_entries,
        config.cache_max_bytes,
        config.cache_ttl,
    );
    let cdc = CdcListener::new(cdc_path);

    log::info!("Initializing DataFusionEngine...");
    let engine = DataFusionEngine::from_config(&config).await?;
    log::info!("DataFusionEngine initialized successfully.");

    let query = "SELECT i.user_id, i.data, p.extra_info FROM iceberg i JOIN pg_table p ON i.user_id = p.user_id WHERE i.user_id = 42";

    if let Some(cached_batches) = cache.get(query) {
        log::info!(target: "igloo_main", "Cache hit for query: {query}");
        println!(
            "Cached result:\n{}",
            pretty_format_batches(&cached_batches)?
        );
    } else {
        log::info!(target: "igloo_main", "Cache miss for query: {query}. Executing with DataFusion.");
        let record_batches = engine.query(query).await?;
        let result_str = pretty_format_batches(&record_batches)?.to_string();
        cache.set(query, record_batches);
        println!("Cache miss. Executed with DataFusion:\n{result_str}");
    }

    // Connect to Postgres using ADBC and run a test query against the
    // primary (first configured) source.
    let sql_adbc_test = "SELECT 1 AS test_col";
    adbc_postgres::adbc_postgres_query_example(primary.uri.expose(), sql_adbc_test).await?;
    log::info!(target: "igloo_main", "ADBC test query succeeded! sql: {sql_adbc_test}");

    log::info!("Starting CDC sync...");
    cdc.sync(&cache);
    log::info!("CDC sync completed.");

    log::info!("Igloo application finished successfully.");
    Ok(())
}

fn encrypt_adbc_secret(args: &[String]) -> Result<()> {
    let [action, source, group, field] = args else {
        return Err(IglooError::Config(
            "usage: igloo secret encrypt <source> <uri|options|connection_options> <field>".into(),
        ));
    };
    if action != "encrypt" {
        return Err(IglooError::Config("expected igloo secret encrypt".into()));
    }
    let key = std::env::var(adbc_secrets::KEY_ENV)
        .map(Secret::new)
        .map_err(|_| {
            IglooError::Config("set IGLOO_ADBC_SECRET_KEY to encrypt ADBC settings".into())
        })?;
    let mut cleartext = String::new();
    std::io::stdin()
        .lock()
        .take((adbc_secrets::MAX_SECRET_BYTES + 1) as u64)
        .read_to_string(&mut cleartext)
        .map_err(|_| IglooError::Config("could not read a UTF-8 secret from stdin".into()))?;
    let ciphertext = adbc_secrets::encrypt(&key, source, group, field, &Secret::new(cleartext))?;
    writeln!(std::io::stdout().lock(), "{ciphertext}")?;
    Ok(())
}

fn issue_token(args: &[String]) -> Result<()> {
    let (path, ttl) = match args {
        [action, path] if action == "issue" => (path, igloo_auth::DEFAULT_TOKEN_TTL),
        [action, path, seconds] if action == "issue" => {
            let seconds = seconds.parse().map_err(|_| {
                IglooError::Config("token lifetime must be a number of seconds".to_owned())
            })?;
            (path, std::time::Duration::from_secs(seconds))
        }
        _ => {
            return Err(IglooError::Config(
                "usage: igloo token issue <digest-file> [ttl-seconds]".to_owned(),
            ));
        }
    };
    let token = igloo_auth::issue_access_token(std::path::Path::new(path), ttl)
        .map_err(|error| IglooError::Config(error.to_string()))?;
    writeln!(std::io::stdout().lock(), "{token}")?;
    Ok(())
}

/// Runs the pgwire server until killed, with the query cache kept fresh
/// by a background CDC polling task.
async fn serve(config: config::Config) -> Result<()> {
    let flight_addr = configured_flight_addr()?;
    let listen_addr = match config.require_listen_addr() {
        Ok(addr) => addr.to_string(),
        Err(e) => {
            eprintln!("{e}");
            eprintln!("See igloo.example.toml for all options.");
            std::process::exit(2);
        }
    };
    let security = PgWireSecurity::from_environment()?;
    let listener = tokio::net::TcpListener::bind(&listen_addr).await?;
    security.validate_listener(listener.local_addr()?)?;
    let observability_listener = tokio::net::TcpListener::bind(config.observability_addr).await?;
    let observability = Observability::default();
    let http = async {
        observability
            .serve(observability_listener)
            .await
            .map_err(IglooError::from)
    };
    let pgwire = async {
        log::info!("Initializing DataFusionEngine for serve mode...");
        let (engine, disk_cache) = DataFusionEngine::from_config_with_disk_cache(&config).await?;
        let cache = Arc::new(Cache::with_limits(
            config.cache_max_entries,
            config.cache_max_bytes,
            config.cache_ttl,
        ));
        let _polling_guard = config.cdc_path.as_deref().map(|path| {
            let poller = Arc::new(CdcListener::new(path));
            let task = poller.spawn_polling(cache.clone(), config.cdc_poll_interval);
            AbortOnDrop(task.abort_handle())
        });

        observability.mark_ready(cache.clone(), disk_cache);
        match flight_addr {
            Some(addr) => {
                let flight_context = engine.ctx.clone();
                tokio::try_join!(
                    server::serve_live_catalog(Arc::new(engine), cache, listener, security),
                    serve_flight(flight_context, addr)
                )?;
                Ok(())
            }
            None => server::serve_with_security(Arc::new(engine), cache, listener, security).await,
        }
    };
    tokio::try_join!(http, pgwire)?;
    Ok(())
}

fn configured_flight_addr() -> Result<Option<SocketAddr>> {
    let addr = match std::env::var("IGLOO_FLIGHT_SQL_ADDR") {
        Ok(addr) => addr,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(error) => {
            return Err(IglooError::Config(format!(
                "invalid IGLOO_FLIGHT_SQL_ADDR: {error}"
            )));
        }
    };
    let addr: SocketAddr = addr.parse().map_err(|error| {
        IglooError::Config(format!("invalid IGLOO_FLIGHT_SQL_ADDR {addr:?}: {error}"))
    })?;
    if !addr.ip().to_canonical().is_loopback() {
        return Err(IglooError::Config(
            "Flight SQL requires a loopback address".into(),
        ));
    }
    Ok(Some(addr))
}

async fn serve_flight(ctx: SessionContext, addr: SocketAddr) -> Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let address = listener.local_addr()?;
    log::info!("Igloo Flight SQL server listening on {address}");
    IglooFlightServer::new(ctx)
        .serve_with_listener(listener)
        .await
        .map_err(|error| std::io::Error::other(error).into())
}

/// Stop the background poller even if the serve future is cancelled.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Loads configuration, exiting with a clear message on failure so a
/// misconfigured deployment fails fast instead of falling back to defaults.
fn load_config_or_exit() -> config::Config {
    match Config::load() {
        Ok(config) => config,
        Err(e) => {
            // IglooError::Config's Display already carries the prefix.
            eprintln!("{e}");
            eprintln!("See igloo.example.toml for all options.");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AbortOnDrop;

    #[tokio::test]
    async fn polling_guard_cancels_task_when_dropped() {
        let task = tokio::spawn(std::future::pending::<()>());
        let guard = AbortOnDrop(task.abort_handle());
        drop(guard);
        assert!(task.await.unwrap_err().is_cancelled());
    }
}
