# Igloo

Experimental single-node SQL federation in Rust, built with Apache DataFusion and Apache Arrow. Query PostgreSQL databases alongside Parquet, connect through the PostgreSQL wire protocol, and reuse results in an in-memory LRU/TTL cache. File-based JSON change events invalidate the cache.

[Website & documentation](https://igloodb.github.io/) · [Architecture](docs/ARCHITECTURE.md) · [Roadmap](ROADMAP.md)

## Start here

The self-contained market analytics demo uses deterministic synthetic OHLCV data and requires no PostgreSQL setup:

```sh
cargo run --locked -- crypto-demo
```

For a technical review, start with [filter translation](crates/igloo-query/src/pushdown.rs), [differential pushdown tests](tests/pushdown.rs), the [Arrow-native cache](crates/igloo-query/src/cache_layer.rs), and the [market-metrics implementation](crates/igloo-query/src/crypto_metrics.rs).

## Start with an agent

Build this checkout with Rust 1.95+. The first build compiles DataFusion.
The agent interfaces in this branch may not yet be available in published releases.

```sh
cargo build --locked
./target/debug/igloo schema --demo
./target/debug/igloo query --demo --sql 'SELECT event, count(*) AS total FROM sample_events GROUP BY event'
./target/debug/igloo mcp --demo
```

The in-memory demo needs no database, files, credentials, configuration or ADBC
driver. Configure the built binary as a stdio subprocess in an MCP client:

```json
{
  "mcpServers": {
    "igloo": {
      "command": "/absolute/path/to/igloodb/target/debug/igloo",
      "args": ["mcp", "--demo"]
    }
  }
}
```

Start with `igloo_capabilities`, `igloo_connectors`, and `igloo_schema`, then
use `igloo_explain` and `igloo_query`. Ontology tools cover graph discovery,
entity queries, and traversal. Agent SQL on main is read-only. Experimental
branch tools support restricted mutations on isolated snapshots.
[See the branch tools and configuration](docs/AGENTS.md#experimental-branch-snapshots).
Agent queries bypass the result cache, return typed JSON with exact integer and
decimal strings, and apply row, time, and response limits.
For shell agents, `query --json` reads a request from stdin and emits one JSON
document; failures exit 2 with an error code and hint.

Read the [agent guide](docs/AGENTS.md) for Codex and other client configurations,
existing-source setup, Python/JavaScript examples, and the precise limits.
The [copyable query skill](skills/igloo-query/SKILL.md) and [llms.txt](llms.txt)
provide text context for agents. See the [market analysis](docs/MARKET_ANALYSIS.md)
for the positioning, competitive landscape, and prioritized next steps.

**Broad database connectivity:** the [connector guide](docs/CONNECTORS.md) explains
the native, ADBC and Parquet routes, configuration, and the database validation
matrix. PostgreSQL, SQLite, and DuckDB have live ADBC integration coverage. Other
compatible drivers are candidates awaiting database-specific validation. Run
`igloo connectors` or call `igloo_connectors` for machine-readable coverage.
The goal is broad support across databases, warehouses and lakehouses, with
replication/CDC and JDBC/ODBC or native bridges as separate integration paths.

Iceberg REST reads are a local preview with startup-pinned snapshots. Vector
search, persistent agent memory and per-user source authorization
remain planned. HTTP MCP uses a shared team credential and
requires a TLS reverse proxy for remote access. Query response limits do not bound upstream scans/memory or guarantee
upstream cancellation; independent sources do not share a consistent snapshot.


## Ontology access

An optional ontology gives registered tables named objects, properties, links,
metrics and taxonomies. Start with [ontology.example.toml](ontology.example.toml),
adapt its backing table paths to your sources, and set `ontology_path` in the
Igloo configuration or `IGLOO_ONTOLOGY_PATH` in the environment. The `--ontology`
flag can select a file for supported commands. The agent demo includes an in-memory
crypto ontology; try `SELECT symbol FROM ontology.asset WHERE is_a(symbol, 'SmartContractPlatform')`
with `query --demo --sql`. Both `ontology.asset` and `ontology.public."Asset"`
are valid SQL names. The graph, entity query, and traversal MCP tools use exact
ontology names such as `Asset` and `candles`.

PII-marked fields are redacted in agent results. Source permissions and server
access settings control physical SQL and pgwire access. Ontology queries retain the existing agent limits
and cache bypass. Concept-level CDC invalidation and incremental materialized
views are future work.

## 🏗️ How Igloo Works

- Apache DataFusion queries PostgreSQL through a custom `TableProvider` built on `tokio-postgres`. The provider pushes safe predicates upstream and DataFusion rechecks them locally. The standalone ADBC FFI demo uses a separate connection.
- The legacy `iceberg` table reads a plain Parquet directory. Named Iceberg sources read pinned Apache Iceberg snapshots. [Iceberg REST setup](docs/CONNECTORS.md#iceberg-rest-preview)
- The pgwire server caches eligible query results as Arrow batches. Local commit markers can evict results for a specific table or snapshot. [Commit marker format](docs/CDC.md#local-cache-invalidation-events)

## 🧩 Architecture Overview

```mermaid
flowchart LR
    PG["PostgreSQL sources"] --> PROVIDER["Custom TableProvider + conservative pushdown"]
    PARQUET["Parquet files"] --> ENGINE["DataFusion: plan and execute"]
    PROVIDER --> ENGINE
    CLIENT["SQL client / PostgreSQL wire"] --> SERVER["Igloo server"]
    SERVER --> ENGINE
    SERVER <--> CACHE["In-memory Arrow LRU + TTL cache"]
    ENGINE --> RESULT["Arrow record batches"]
    CDC["JSON change-event files"] --> INVALIDATE["Invalidate cached results"]
    INVALIDATE --> CACHE
```

- 🧠 **Query Engine:** Apache DataFusion — Arrow-native SQL execution
- Moka LRU result cache with an Arrow-weighted byte limit, entry limit, and TTL.
- Optional persistent disk cache for local Parquet ranges. Igloo checks the source file version before reusing a range after a restart.
- The CDC poller watches a local directory of JSON files. Publish each event under a new name with an atomic rename.
- 📦 **Data Format:** Apache Arrow in memory, with Parquet files and local Iceberg snapshots on disk.

## 🚀 Running the Project

There are two primary ways to run Igloo: using Docker Compose (recommended for ease of setup) or running it locally.

`igloo serve` exposes `/healthz`, `/readyz`, and Prometheus `/metrics` on `127.0.0.1:8080`.
`/readyz` returns HTTP 503 until the engine and listeners initialize. Set `IGLOO_OBSERVABILITY_ADDR`
to change the bind address. The metrics include result-cache and Parquet-cache hits, misses, and bytes.

On Unix, set `IGLOO_PARQUET_CACHE_DIR` to enable persistent local Parquet range caching.
`IGLOO_PARQUET_CACHE_MAX_BYTES` defaults to 256 MiB. Igloo uses a private subdirectory and
reads directly from the source if it cannot open the cache.

### Using Docker Compose

Set `IGLOO_ADMIN_PASSWORD`, `IGLOO_TLS_CERT_FILE`, and `IGLOO_TLS_KEY_FILE` before starting Compose. Its SQL service listens on a container network address and uses TLS.

```sh
docker compose up -d --build
docker compose logs -f igloo
```

After Igloo logs that it is listening on port 5442, run this query from another shell.

```sh
psql 'host=localhost port=5442 user=igloo dbname=postgres sslmode=verify-full sslrootcert=/path/to/ca.pem' \
    -c 'SELECT 1'
```

To query existing PostgreSQL data, configure the connection string for that source. Igloo discovers its tables when the service starts. Use `docker compose down` to stop the services.

### Locally (without Docker)

Install Rust 1.95 or newer and start a PostgreSQL instance. Copy `igloo.example.toml` to `igloo.toml`, then set the source connection string. You can also export settings from the environment reference below. The application reads TOML and exported variables. A `.env` file requires a shell or external tool to export its values.

To start the SQL server, use the command below with `IGLOO_LISTEN_ADDR` set. Plain `cargo run --locked` runs the original single-query demo. It needs a PostgreSQL `my_pg_table(user_id BIGINT, extra_info TEXT)`, which Igloo aliases as `pg_table`, plus the ADBC PostgreSQL driver. The checked-in fixture directory supplies a CDC event and an empty Parquet table. To see matching rows in the join, add Parquet data with the `user_id: Int64` and `data: Utf8` columns and a matching `user_id = 42` row on each side.

### Running the SQL server (`igloo serve`)

Igloo can run as a long-lived server speaking the **PostgreSQL wire protocol**, so `psql`, BI tools, and any Postgres driver can query it directly:

```sh
read -rsp 'Igloo administrator password: ' IGLOO_ADMIN_PASSWORD
export IGLOO_ADMIN_PASSWORD
IGLOO_LISTEN_ADDR=127.0.0.1:5442 cargo run --locked -- serve
# in another shell:
psql 'postgres://igloo@127.0.0.1:5442/postgres?sslmode=disable' \
    -c 'SELECT * FROM iceberg LIMIT 10'
```

`listen_addr` or `IGLOO_LISTEN_ADDR` is required in serve mode. The server accepts read-only queries including joins and aggregates over the registered sources. It supports the simple and extended query protocols. In an interactive `psql` session that supports `\bind`, run a bound query with an explicitly typed parameter.

```sql
SELECT CAST($1 AS bigint) AS user_id
\bind 42
\g
```

DataFusion infers parameter types from query context when possible. Results use the text or binary format requested by the client for supported types. The endpoint authenticates with SCRAM-SHA-256. See [SQL authentication](#sql-authentication) for transport settings.

### SQL authentication

`IGLOO_ADMIN_USER` defaults to `igloo`. Set `IGLOO_ADMIN_PASSWORD` to a unique
password of at least 16 characters. Igloo rejects common placeholders before
serving connections. Failed SCRAM exchanges incur a 500 ms delay. Igloo limits
attempts to 10 failures per username and 50 per source IP in 15 minutes.
In-progress exchanges reserve their slots until completion.

Set both `IGLOO_TLS_CERT_FILE` and `IGLOO_TLS_KEY_FILE` to require TLS on every
connection and enable SCRAM channel binding. Without that pair, Igloo accepts
connections only on a loopback listener. PostgreSQL clients should use
`sslmode=verify-full` with the CA for the server certificate. [Security model reference](https://github.com/akkio-inc/Igloo/blob/main/SECURITY.md#security-model)

### Arrow Flight SQL

Build with `cargo build`, then start the standalone endpoint with
`target/debug/igloo serve-flight`. It starts without external sources at
`127.0.0.1:50051`. The Flight endpoint accepts plaintext gRPC on loopback
without authentication. Local clients with listener access can query its
catalog and create or append to managed tables.

Set `IGLOO_FLIGHT_SQL_ADDR` in `igloo serve` to opt into Flight SQL alongside
authenticated pgwire. Both protocols share the same catalog. Dual protocol
mode bypasses the pgwire result cache so reads see completed uploads.

Uploads append validated Arrow streams into managed in-memory tables. Limits
are four concurrent uploads, 64 MiB per upload, and 512 MiB of Arrow data
across managed tables. The tables last for the lifetime of the process.

```sql
SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket, AVG(price) AS mean_price
FROM ticks
GROUP BY bucket
ORDER BY bucket;
```

See the [Polars ADBC client](python/README.md) for connection and usage.

### Crypto market metrics demo (`igloo crypto-demo`)

A self-contained showcase of the engine on crypto market data — no Postgres or configuration needed. It synthesizes a week of deterministic hourly OHLCV candles for BTC/ETH/SOL (unless the target directory already holds Parquet data) and computes a metric suite through DataFusion: latest close, daily volume, daily VWAP, SMA(24), rolling 24h log-return volatility, and maximum drawdown:

```sh
cargo run -- crypto-demo                       # writes sample data to ./crypto_ohlcv_data
IGLOO_CRYPTO_PARQUET_PATH=/data/ohlcv \
    cargo run -- crypto-demo                   # or point it at your own OHLCV Parquet files
```

The metric SQL builders live in `crates/igloo-query/src/crypto_metrics.rs` and also work against the `crypto_ohlcv` table from your own sessions; a federated variant joins the Postgres `crypto_assets` reference table (see `scripts/seed_test_db.sql`).

## 🏗️ Example Code

```rust
use std::time::Duration;

use datafusion::arrow::util::pretty::pretty_format_batches;
use igloo::cache_layer::Cache;
use igloo::cdc_sync::CdcListener;
use igloo::config::PostgresSource;
use igloo::datafusion_engine::DataFusionEngine;

#[tokio::main]
async fn main() -> igloo::errors::Result<()> {
    // Arrow-native cache: bounded (LRU) with a TTL, safe to share as Arc<Cache>.
    let cache = Cache::new(1024, Duration::from_secs(300));
    let cdc = CdcListener::new("./dummy_iceberg_cdc");

    // One entry per PostgreSQL database; each becomes a catalog, so its
    // tables are queryable as <source>.<schema>.<table>.
    let engine = DataFusionEngine::new(
        "./dummy_iceberg_cdc/",
        &[PostgresSource::new(
            "postgres",
            "postgres://postgres:postgres@localhost:5432/mydb",
            vec!["public".to_string()],
        )],
    )
    .await?;

    let query = "SELECT i.user_id, i.data, p.extra_info \
                 FROM iceberg i \
                 JOIN pg_table p ON i.user_id = p.user_id \
                 WHERE i.user_id = 42";

    if let Some(batches) = cache.get(query) {
        println!("Cache hit:\n{}", pretty_format_batches(&batches)?);
    } else {
        let batches = engine.query(query).await?;
        println!(
            "Cache miss. Executed with DataFusion:\n{}",
            pretty_format_batches(&batches)?
        );
        cache.set(query, batches);
    }

    // Invalidates cached results when CDC events are found.
    // (In production, CDC sync should run asynchronously.)
    cdc.sync(&cache);
    Ok(())
}
```

## 🗂️ Multiple PostgreSQL sources

Igloo federates over any number of PostgreSQL databases. Declare one `[[sources]]` entry per database in `igloo.toml` — no Rust code changes:

```toml
parquet_path = "./dummy_iceberg_cdc/"
cdc_path = "./dummy_iceberg_cdc"

[[sources]]
name = "orders_db"
uri = "postgres://igloo@orders-host:5432/orders"
schemas = ["public", "billing"]   # optional; defaults to ["public"]
tables = ["orders", "customers"]  # optional allowlist; defaults to every base table

[[sources]]
name = "crm"
# Omit `uri` and set IGLOO_SOURCE_CRM_URI instead to keep credentials out of the file.
```

Every discovered table is registered twice:

*   **canonically**, as `<source>.<schema>.<table>` (`orders_db.billing.invoices`) — always unambiguous, and what `SHOW TABLES` / `information_schema` report to BI tools; and
*   as an **unqualified alias** (`invoices`) for ergonomics. Aliases are resolved deterministically in configured order — bare name, then `schema__table`, then `source__schema__table` — so the first configured source keeps the short names and nothing is ever silently shadowed.

Cross-source joins are ordinary SQL:

```sql
SELECT o.id, c.email
FROM orders_db.public.orders o
JOIN crm.public.contacts c ON c.id = o.contact_id;
```

The single-source keys (`postgres_uri`/`postgres_schemas`, `DATABASE_URL`, `IGLOO_POSTGRES_URI`) remain supported as shorthand for one source named `postgres`. Setting both forms in the config file is a startup error rather than a guess; per-source environment overrides (`IGLOO_SOURCE_<NAME>_URI`, `IGLOO_SOURCE_<NAME>_SCHEMAS`) are how you inject credentials.

## 🧪 Development

See the [release verification runbook](docs/RELEASE_VERIFICATION.md) for the Rust
toolchain and service-free checks, plus a disposable PostgreSQL 15 and ADBC
setup that exercises the fixture-gated tests. A service-free pass does not
provide live connector coverage.

### Filter pushdown to PostgreSQL

Igloo can push comparisons, null checks, list membership, and parts of `AND` to PostgreSQL. It pushes a predicate only when the remote result preserves every possible match, then DataFusion rechecks the original predicate. Translation accounts for source types, string escaping, collation, encoding, and float comparisons. Unsupported predicates run locally. `PostgresTable::rows_fetched()` measures scan rows, and `DataFusionEngine::new_with_pushdown(.., false)` provides a comparison path for the differential tests. [Translation](crates/igloo-query/src/pushdown.rs) · [Integration tests](tests/pushdown.rs)

## 🛠️ Environment Variable Reference

Igloo reads `igloo.toml` in the working directory or the file named by `IGLOO_CONFIG`. Exported environment variables take precedence. Configure at least one native PostgreSQL, ADBC, or named Parquet source. The original demo requires a PostgreSQL source and legacy Parquet and CDC paths. Serve mode requires a listen address. Optional settings and their defaults are in the example config. [Example configuration](igloo.example.toml)

### General Configuration

*   `DATABASE_URL`:
    *   **Purpose:** The primary connection string for your PostgreSQL database. If set, Igloo prioritizes this over `IGLOO_POSTGRES_URI`. This is a commonly used standard variable name.
    *   **Example (local):** `postgres://postgres:postgres@localhost:5432/mydb`
    *   **Example (Docker):** `postgres://postgres:postgres@postgres:5432/mydb` (points to the `postgres` service in Docker)

*   `IGLOO_POSTGRES_URI`:
    *   **Purpose:** Specifies the connection string for the PostgreSQL database if `DATABASE_URL` is not set (config file key: `postgres_uri`).
    *   **Note:** Both the URI scheme and the keyword/value format (`host=... user=...`) are accepted for the DataFusion Postgres table; the ADBC driver requires the URI scheme.

*   `IGLOO_PARQUET_PATH`:
    *   **Purpose:** Defines the file system path to a plain directory containing Parquet files (not an Apache Iceberg table) (config file key: `parquet_path`).
    *   **Example (local):** `./dummy_iceberg_cdc/`
    *   **Example (Docker):** `/app/dummy_iceberg_cdc/` (path inside the Igloo container)

*   `IGLOO_CDC_PATH`:
    *   **Purpose:** Sets the file system path for the Change Data Capture (CDC) listener to monitor for changes. In this project, it's often the same as `IGLOO_PARQUET_PATH` (config file key: `cdc_path`).
    *   **Example (local):** `./dummy_iceberg_cdc`
    *   **Example (Docker):** `/app/dummy_iceberg_cdc` (path inside the Igloo container)

*   `IGLOO_POSTGRES_SCHEMAS`:
    *   **Purpose:** Comma-separated list of PostgreSQL schemas (namespaces) to introspect. Every base table found in these schemas is registered automatically by name (views are skipped); columns whose type has no Arrow mapping are dropped with a warning (config file key: `postgres_schemas`, a TOML array). Optional — defaults to `public`. Must list at least one schema.
    *   **Example:** `public,analytics`

*   `IGLOO_SOURCE_<NAME>_URI` / `IGLOO_SOURCE_<NAME>_SCHEMAS`:
    *   **Purpose:** Override the connection string / schema list of the `[[sources]]` entry named `<name>` (uppercased, e.g. `IGLOO_SOURCE_ORDERS_DB_URI` for `name = "orders_db"`). This is how credentials stay out of the config file in a multi-source deployment — see [Multiple PostgreSQL sources](#multiple-postgresql-sources).

*   `IGLOO_CONFIG`:
    *   **Purpose:** Optional path to a TOML config file providing the settings above (see `igloo.example.toml`). Environment variables override file values. If unset, `./igloo.toml` is used when present.

### ADBC Driver Configuration (for Local Execution)

The original no-argument demo loads the PostgreSQL ADBC driver at runtime. Install it and place `libadbc_driver_postgresql.so` (Linux) or `libadbc_driver_postgresql.dylib` (macOS) on the platform's dynamic library search path. The SQL server, including Docker Compose, and `crypto-demo` operate without the ADBC driver.

### Test Configuration

*   `IGLOO_TEST_POSTGRES_URI` (for integration tests):
    *   **Purpose:** Points the integration tests in `crates/igloo-query/src/postgres_table.rs` at a live PostgreSQL instance. When unset, those tests print a note to stderr and skip, so a plain `cargo test` stays green without a database.
    *   **Local flow:**
        ```bash
        psql 'postgres://postgres:postgres@localhost:5432/mydb' -f scripts/seed_test_db.sql
        IGLOO_TEST_POSTGRES_URI='postgres://postgres:postgres@localhost:5432/mydb' cargo test
        ```

## ✅ Features

- ⚡ Fast SQL Execution with Apache DataFusion
- 🧠 Smart Result Caching keyed by canonicalized SQL (parse round-trip)
- 🗂️ Multi-source federation: several PostgreSQL databases, each queryable as `<source>.<schema>.<table>`
- 🔄 Table- and snapshot-scoped cache invalidation from local JSON commit markers
- 🔌 Join Support for Postgres + Arrow datasets (including joins across sources)
- ⬇️ Conservative filter pushdown to PostgreSQL (exactly-equivalent predicates only)
- 📈 Crypto market metrics over OHLCV data (VWAP, SMA, rolling volatility, max drawdown) via `igloo crypto-demo`
- 🧪 Designed for extensibility (remote cache, metrics, etc.)

## 🔮 Roadmap

- ⏱️ Async CDC updates & live cache refresh
- 🌐 REST or gRPC query API
- 🧠 Query planner-aware caching
- 📊 Metrics (e.g., Prometheus, OpenTelemetry)
- 📦 Optional persistent cache backend (e.g., RocksDB, Redis)


## 📚 Documentation

- [Architecture deep-dive](docs/ARCHITECTURE.md) — module inventory, data flow, and tech-debt notes.
- The public project website and guides are at [igloodb.github.io](https://igloodb.github.io/). The `Docs` workflow also defines a rustdoc build.

## 🤝 Contributing

Contributions, suggestions, and PRs are welcome! See CONTRIBUTING.md for more details.
