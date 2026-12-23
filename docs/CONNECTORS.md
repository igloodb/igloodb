# Broad database connectivity

Igloo's goal is a common SQL and agent interface across databases, warehouses,
and open lakehouse data. Database coverage comes from multiple connector routes;
it does not imply that every database is already supported or certified.

This experimental source update adds generic ADBC federation and named local
Parquet sources. It builds on the agent preview branch
`codex/agent-native-access`; use the revision pinned by the website guide.

## What OLake and Columnar demonstrate

These products address complementary jobs. [OLake](https://olake.io/) documents
replication from PostgreSQL, MySQL, MongoDB, Oracle, Kafka, S3, DB2 LUW and MSSQL
into Iceberg or Parquet on S3. Source databases, destination formats and engines
that can query those formats are distinct compatibility lists. Its advertised
query-engine list is not a list of live database connectors.

[Columnar](https://columnar.tech/) builds on Arrow/ADBC for database access.
[dbc](https://docs.columnar.tech/dbc/) installs drivers for databases and query
engines such as MySQL, SQL Server, Oracle, Snowflake, BigQuery, Databricks,
ClickHouse and Flight SQL. Driver availability and maturity vary. A compatible
driver reduces integration work, but does not certify Igloo against that system.

The [ADBC specification](https://arrow.apache.org/adbc/current/format/specification.html)
defines database access, metadata and Arrow result streams. It does not define
database transaction-log consumption or a portable CDC protocol. Igloo should
reuse this connectivity layer and work with replication systems rather than
confuse querying with replication. Sources reviewed 27 October 2026; vendor
performance claims have not been independently benchmarked here.

## Architecture

```mermaid
flowchart LR
    SQL["Databases / warehouses"] --> NATIVE["Native adapters"]
    SQL --> ADBC["Compatible ADBC drivers"]
    OTHER["Sources requiring replication"] -.-> INGEST["Replication / CDC integration: planned"]
    INGEST -.-> ICEBERG["Iceberg REST catalog preview"]
    EXPORT["Consistent exported Parquet snapshots"] --> FILES["Named Parquet sources"]
    NATIVE --> DF["DataFusion + Arrow"]
    ADBC --> DF
    FILES --> DF
    ICEBERG --> DF
    DF --> AGENTS["MCP / JSON / PostgreSQL clients"]
```

All working routes register DataFusion table providers, so joins, agent query
policy, schema discovery and result encoding share one execution path. Native
PostgreSQL keeps its tested pushdown implementation. The ADBC provider translates
projections and supported comparisons, ranges, set membership, boolean
combinations, and null predicates into quoted SQL when source semantics permit.
DataFusion rechecks pushed predicates and evaluates the remaining filters and joins.

## Coverage and acceptance levels

| Route | Implementation in this preview | Verification |
| --- | --- | --- |
| Native PostgreSQL | Existing catalogs, introspection and selective pushdown | PostgreSQL integration suites |
| ADBC SQLite | Generic C-ABI adapter, metadata discovery and Arrow streaming | SQLite ADBC 1.13.0 on Linux x86_64 |
| ADBC PostgreSQL | Same generic adapter | PostgreSQL ADBC 1.13.0 against PostgreSQL 15, joined to the native connector |
| ADBC DuckDB | Same generic adapter, with a read-only database connection | DuckDB ADBC 2.0.1 on Linux x86_64, local table discovery, a NULL-filtered scan and a join with Parquet |
| Named local Parquet | Inferred schemas, multiple named tables and joins | Custom customer/order schema joined to SQLite |
| Other compatible ADBC drivers | Adapter route exists; installation/configuration required | Database-specific compatibility unverified |
| Iceberg REST | Explicit table allowlist and startup-pinned snapshots with opt-in local storage or S3, GCS, and ADLS adapters | Local REST fixtures cover deletes, schema evolution, and partition pruning. Cloud range reads have adapter tests. Live cloud coverage is unverified. |
| OLake/CDC integration | Planned | No log replication, checkpointing or automatic source freshness |
| Arrow Flight SQL | Read-only remote Flight SQL sources with optional bearer authentication and mTLS | In-process Flight SQL mock |
| JDBC | Separate [Flight SQL sidecar preview](../bridge/jdbc-sidecar/README.md) | H2 metadata and row-streaming smoke tests. External JDBC drivers and Docker deployment are unverified. |
| ODBC | Planned | Connector unavailable |
| MongoDB and other document/key-value/graph systems | Planned native adapter or correctly read replicated table | No direct MongoDB connector currently implemented |

Candidate ADBC validation targets include MySQL, SQL Server, Oracle, Snowflake,
BigQuery, Databricks, ClickHouse, Redshift, Trino, Presto, Cassandra,
Teradata, SingleStore and Flight SQL services. This is a validation queue, not
a claim that Igloo has tested these drivers, their authentication modes or types.

Inspect the same distinction programmatically:

```sh
./target/debug/igloo connectors
```

MCP clients can call `igloo_connectors`. `igloo_schema` identifies each registered
table's connector route. These report capability and coverage; they do not install
drivers or perform a connectivity check. `igloo schema` initializes the configured
sources and discovers their actual tables.

## Configure a compatible ADBC source

Install a trusted native driver with `dbc` and configure its installed name in
Igloo. `make setup-adbc` installs dbc and the SQLite, PostgreSQL, and DuckDB
fixtures used by CI. The driver manager also accepts an absolute path to a
trusted shared library implementing ADBC 1.1. Configure drivers as the application
operator.

Container images can include a selected driver set at build time. Set the
space-separated `IGLOO_ADBC_DRIVERS` build argument, for example
`docker build --build-arg IGLOO_ADBC_DRIVERS="postgresql sqlite" .`.
The default image has an empty driver set. Named drivers can be pinned with
`name=version`.

```toml
[[adbc_sources]]
name = "warehouse"
driver = "postgresql"
# Or supply IGLOO_SOURCE_WAREHOUSE_DRIVER in the process environment.
# Supply IGLOO_SOURCE_WAREHOUSE_URI when this driver uses a URI.
catalog = "analytics"                  # remote database/catalog, if applicable
schemas = ["public"]                   # optional exact allowlist
tables = ["customers", "orders"]      # optional exact table-name allowlist
dialect = "ansi"                       # ansi, mysql, or mssql identifier quoting
timeout_seconds = 30                    # 1–3600 seconds per discovery or scan

[adbc_sources.options_env]
username = "WAREHOUSE_USER"            # environment variable names, not values
password = "WAREHOUSE_PASSWORD"
[adbc_sources.connection_options]
# Put documented connection-level driver options here as string values.
# Supply secrets through connection_options_env instead.
```

ADBC options and authentication are driver-specific. Pass database-level options
through `options` / `options_env`, and connection-level options through
`connection_options` / `connection_options_env`. Environment bindings override
literal options. Option values and URIs are redacted from configuration Debug;
driver errors expose the operation and standardized status. Each session uses
read-only mode through the driver's ADBC option or the PostgreSQL, SQLite, or
DuckDB read-only settings. Drivers that cannot establish read-only mode fail
the connection. Configure source TLS and grant the source identity only the
privileges it needs.

### Encrypt stored settings

Supply a random 32-byte key as 64 hexadecimal digits through the process
environment variable `IGLOO_ADBC_SECRET_KEY`. Keep that key in the deployment's
secret store. With it set, pass plaintext on standard input to create a value
that can be stored in TOML.

```sh
read -rs WAREHOUSE_PASSWORD
printf '%s' "$WAREHOUSE_PASSWORD" | igloo secret encrypt warehouse options password
unset WAREHOUSE_PASSWORD
```

Save the resulting `igloo-aead:v1:…` value as `password` in
`[adbc_sources.options]` for source `warehouse`, and supply the same key when
running Igloo. Use group `connection_options` for connection options or group
and field `uri` for the source URI. An encrypted value is bound to its source
name, group, and field. Re-encrypt values when moving them or changing keys.

One Igloo source represents one remote catalog/database. Metadata uses ADBC
`GetObjects` and `GetTableSchema`; drivers must implement these operations and
SQL SELECT over tables. If discovery returns multiple remote catalogs, set
`catalog` explicitly. Exact allowlists are rechecked locally even when a driver
interprets metadata filters as LIKE patterns. A missing explicit table fails
startup. Views are excluded; base tables are registered canonically as
`warehouse.<schema>.<table>`, with `public` used locally for an absent/empty
remote schema. No unqualified ADBC aliases are added.

The `dialect` setting controls identifier quoting. User queries use DataFusion
SQL. Scans can reuse read-only connections from a per-source pool and stream
Arrow batches through a queue bounded to two batches. `max_pool_size` controls
the number of scan slots and pooled connections per source and defaults to four. Set
`IGLOO_SOURCE_<NAME>_TIMEOUT_SECONDS` to override the source timeout for discovery
and scans, including time spent waiting for a slot. The driver remains loaded
for the lifetime of the process so Arrow buffer-release callbacks remain valid.

The queue bounds buffered batches. Each driver's batch size and remote work
depend on the driver and source settings. Igloo attempts statement cancellation
at a deadline or when the result stream is dropped. A native call that is already
blocked can continue after Igloo ends the scan and holds its slot until it returns.
Igloo reports a changed result schema as an error.

## Reproducible SQLite example

Install the driver and create the database from the engine checkout.

```sh
make setup-adbc
python3 - <<'PY'
import sqlite3
with sqlite3.connect('demo.sqlite') as connection:
    connection.execute('CREATE TABLE customers (id INTEGER, name TEXT)')
    connection.executemany('INSERT INTO customers VALUES (?, ?)', [(1, 'Alex'), (2, 'Sam')])
PY
```

Save `igloo.toml` with the actual absolute path to `demo.sqlite`:

```toml
[[adbc_sources]]
name = "local_db"
driver = "sqlite"
uri = "/absolute/path/to/demo.sqlite"
tables = ["customers"]
```

Then build and query:

```sh
cargo build --locked
./target/debug/igloo schema
./target/debug/igloo query --sql 'SELECT * FROM local_db.public.customers ORDER BY id'
./target/debug/igloo mcp
```

No PostgreSQL, dummy Parquet path, CDC directory or LLM key is required for this
configuration. Native PostgreSQL sources remain in `[[sources]]`. When only
`adbc_sources` / `parquet_sources` are explicitly configured, an unrelated ambient
`DATABASE_URL` is not implicitly added as a PostgreSQL source. Global path
environment variables still override the corresponding optional legacy paths.

## Named Parquet snapshots

```toml
[[parquet_sources]]
name = "lake"
tables = [
  { name = "orders", path = "/absolute/path/to/snapshot/orders.parquet" },
  { name = "customers", path = "/absolute/path/to/snapshot/customers/" }
]
```

These local files/directories are queryable as `lake.public.orders` and
`lake.public.customers`. Schemas are inferred from Parquet instead of using the
legacy two-column `iceberg` table schema. Cross-source joins use ordinary SQL:

```sql
SELECT c.name, o.total
FROM local_db.public.customers AS c
JOIN lake.public.orders AS o ON o.customer_id = c.id;
```

Use consistent exported snapshots. Never point this reader at the raw data
directory of a live Iceberg table and claim correct Iceberg semantics: manifests,
snapshots, deletes and schema evolution must be interpreted. OLake interoperability
requires a real Iceberg reader/catalog integration or a deliberately exported
consistent Parquet snapshot. S3/object-store access is not added by this local
file connector.

## Iceberg REST preview

Configure a trusted REST catalog and list every table Igloo should expose. Each
entry selects the catalog's current snapshot at startup or pins a historical
snapshot by ID. This example uses a loopback catalog and local storage.

```toml
[[iceberg_sources]]
name = "lake"
uri = "http://127.0.0.1:8181"
allow_local_storage = true

[[iceberg_sources.tables]]
namespace = "analytics"
name = "orders"
# snapshot_id = 123456789
```

Set `IGLOO_ICEBERG_LAKE_TOKEN` in the process environment if the catalog requires
a bearer token. Its REST configuration can override the endpoint and its table
metadata controls which paths Igloo reads. For cloud storage, `storage_type`
selects `s3`, `gcs`, or `adls`. These adapters read through the configured
backend. Live service compatibility remains unverified.

```sql
SELECT * FROM lake.analytics.orders;
```

Use separate source names to query different snapshots of the same table side by
side. Restart Igloo to refresh tables registered at startup. The Rust
`refresh_table_snapshot` helper can load a new provider for the current snapshot
or a named Iceberg reference. For a nested
Iceberg namespace such as `sales.analytics`, quote the SQL schema as a single
identifier, for example `lake."sales.analytics".orders`. The preview reads
Iceberg tables through their manifests and exposes them through the same SQL and
agent discovery interfaces as other sources. Automatic catalog refresh remains
future work.

To compare the local delete, schema evolution, and partition pruning fixtures
with DuckDB, install the Iceberg extension in a Python environment and pass its
interpreter to the integration test.

```sh
python -m pip install duckdb==2.0.1
python -c "import duckdb; duckdb.sql('INSTALL iceberg')"
IGLOO_TEST_ICEBERG_DUCKDB_PYTHON="$(command -v python)" cargo test --locked --test iceberg_fixture
```

## Certification and the next implementation sequence

Every database needs a recorded driver/server/version/platform/authentication
matrix. Minimum acceptance: connection errors without secret leaks; deterministic
metadata; exact allowlists; NULLs, decimals, wide integers, dates/timestamps,
binary/nested data; quoted identifiers; empty results; projection and counts;
filters/joins compared with direct SQL; budget/cancellation behavior; schema drift;
and repeated/concurrent reads. Unsupported features must remain explicit.

1. Certify priority ADBC drivers using real test services or development accounts.
2. Qualify Iceberg remote storage and validate interoperability with externally
   replicated OLake tables.
3. Track source/snapshot freshness and connect invalidation to real change events.
4. Add bridges or native adapters for systems not covered by suitable ADBC drivers.
5. Expand cancellation, source resource budgets, pooling, telemetry and operations.

The goal is broad database support with a stable agent contract, backed by
per-connector evidence. A connector registry, an installed driver, and a proven
production integration are different milestones.
