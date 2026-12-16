# Igloo Architecture

Igloo ships a single binary and runs in one process. PostgreSQL wire clients and
the read-only agent interfaces execute through DataFusion. The engine federates
native PostgreSQL, configured ADBC sources, and local Parquet tables. The
PostgreSQL wire server uses an Arrow result cache with byte and entry limits, a
TTL, and generation-fenced fills for immutable reads. Agent queries bypass that cache.

## Workspace

| Crate | Responsibility and public boundary |
| --- | --- |
| `igloo` | Root facade that preserves the `igloo::*` imports, the `igloo` executable, and the integration suites in `tests/`. |
| `igloo-ontology` | Validates ontology specifications and provides taxonomy expansion, link resolution, and lineage. |
| `igloo-query` | SQL planning and execution, configuration, catalog and providers, cache, native CDC, and the read-only agent contract. Owns `DataFusionEngine`, `AgentSession`, and `IglooError`. |
| `igloo-auth` | Password validation, login rate limits, and hashed HTTP MCP credentials. Owns `LoginLimiter` and `HttpAuth`. |
| `igloo-server` | PostgreSQL wire and MCP transports. Owns `server::serve_with_listener`, `mcp::http_router`, and the protocol responses. |
| `igloo-adbc` | Standalone PostgreSQL ADBC demo and typed driver or Arrow errors. The preview DataFusion provider is in `igloo-query` under `adbc_source`. |
| `igloo-storage` | Opens memory, local file, and S3 object stores, and provides `HotColdTableProvider` and `LiveTableSet` (`register_into`) for epoch-atomic Arrow snapshots. |
| `tundra-core` | General-purpose streaming compute runtime (`TundraPipeline`, `Workload`, `WorkloadFactory`, `Source`, `KafkaSource`, `SlateCheckpointStore`). Runs stateful workloads, manages watermarks and checkpoints, recovers source offsets, and publishes Arrow batches. |
| `igloo-cli` | `run() -> igloo_query::errors::Result<()>` dispatches the binary's commands, including the JSON CLI, CDC check, server, and crypto demo. |

```mermaid
flowchart LR
  igloo --> cli[igloo-cli]
  igloo --> wire[igloo-server]
  igloo --> core[igloo-query]
  cli --> wire
  cli --> core
  wire --> auth[igloo-auth]
  wire --> core
  auth --> core
  core --> ontology[igloo-ontology]
  core --> adbc[igloo-adbc]
  core --> storage[igloo-storage]
  tundra[tundra-core] --> storage
```

The root manifest centralizes shared versions, pinning DataFusion 54.2.0,
Arrow 58.4.2, and both ADBC crates at 0.25.0. CI tests Rust 1.95 and checks the
Arrow and DataFusion majors. [Cargo.toml](../Cargo.toml)

## Query path

| Component | Responsibility |
| --- | --- |
| [CLI](../crates/igloo-cli/src/lib.rs) | Selects the pgwire service, the original join demo, or the standalone crypto metrics demo. |
| [`config.rs`](../crates/igloo-query/src/config.rs) | Loads TOML and environment overrides, validates settings, and redacts source URIs in diagnostics. |
| [`datafusion_engine.rs`](../crates/igloo-query/src/datafusion_engine.rs) | Starts the DataFusion session, registers providers and catalogs, and plans and executes SQL. |
| [`catalog.rs`](../crates/igloo-query/src/catalog.rs) | Discovers PostgreSQL tables and translates supported columns into Arrow fields. |
| [`postgres_table.rs`](../crates/igloo-query/src/postgres_table.rs) and [`pushdown.rs`](../crates/igloo-query/src/pushdown.rs) | Build remote scans, translate compatible predicates, and decode PostgreSQL rows. |
| [pgwire server](../crates/igloo-server/src/server.rs) | Handles simple and extended pgwire queries, describes result schemas and parameters, and encodes Arrow results. |
| [`cache_layer.rs`](../crates/igloo-query/src/cache_layer.rs) and [`cdc_sync.rs`](../crates/igloo-query/src/cdc_sync.rs) | Reuse eligible Arrow results and invalidate entries when new change-event files arrive. |

One `tokio-postgres` connection per configured source serves catalog discovery and scans. Each source becomes a DataFusion catalog whose tables are addressable as `<source>.<schema>.<table>`. DataFusion also registers unqualified aliases in the default catalog. Source order and schema order break collisions deterministically. The default catalog reserves `iceberg` for a Parquet listing and `pg_table` for the legacy `my_pg_table` alias when that upstream table is present.

The provider discovers base tables at startup and skips unsupported column types. It handles the common integer and float widths, booleans, text, byte arrays, dates, and timestamps. Zoned timestamps are represented as UTC instants. UUID and JSON values are exposed as Arrow strings. The `iceberg` listing expects Parquet with `user_id: Int64` and `data: Utf8`.

A PostgreSQL scan reads the projected columns and can push a subset of compatible predicates. DataFusion rechecks every pushed predicate locally, so the remote filter must preserve every match. Translation checks the source text type and encoding and accounts for SQL collation and float semantics. The provider only pushes a scan limit when there are no predicates to recheck. For empty projections such as an unfiltered `COUNT(*)`, it asks PostgreSQL for the row count and represents that count with a zero-column Arrow batch. Other scans fetch and buffer remote rows while DataFusion builds the physical plan.

## Ontology access

An optional ontology maps objects and properties to registered source tables, declares links, metrics and taxonomies, and exposes virtual views through both `ontology.<object>` and `ontology.public.<object>`. The analyzer expands `is_a` predicates into membership expressions. Supported filters may then be pushed to sources and rechecked by DataFusion. Semantic agent queries build logical expressions from structured requests, bypass the cache, and apply the normal read-only and response limits. Field sensitivity metadata drives PII redaction in agent output. Source permissions and server settings control physical SQL and pgwire access.

## Wire protocol and caching

Simple queries and the prepared statement path use the same read-only planning policy. The extended path reports DataFusion's inferred parameter types, decodes values according to the client's declared type where present, and uses the portal's text or binary result formats. Results are collected as Arrow batches before the response, then encoded one row at a time. Empty results retain their column metadata.

Only parameter-free queries whose logical plans pass an immutability check can use the server cache. Keys are canonical SQL from DataFusion's parser. The cache records hit, miss, and eviction counts, removes expired entries on lookup, and prefers expired entries at capacity before using LRU. Entry count, estimated bytes and TTL are configurable.

The CDC poller validates new local JSON event files on Tokio's blocking pool. Any new event clears the entire cache and advances its generation. A query that missed the cache before invalidation can finish for its caller, but its result cannot refill the cache afterward. The poller deduplicates paths while the files remain present. Producers should write complete events under new filenames via atomic rename.

## Demos and verification

[`crypto_metrics.rs`](../crates/igloo-query/src/crypto_metrics.rs) produces deterministic OHLCV sample files and computes metrics using DataFusion. The original join demo reads configured PostgreSQL and Parquet data, then calls [ADBC demo](../crates/igloo-adbc/src/adbc_postgres.rs) to run a separate ADBC query with the PostgreSQL shared driver.

[`tests/`](https://github.com/igloodb/igloodb/tree/main/tests) covers catalog discovery, multiple PostgreSQL sources, federation, filter comparisons with and without pushdown, and pgwire client behavior. The [Rust workflow](https://github.com/igloodb/igloodb/blob/main/.github/workflows/rust.yml) checks the declared minimum Rust version, runs lint and documentation checks, and exercises live PostgreSQL. The [README](https://github.com/igloodb/igloodb/blob/main/README.md#-development) gives the local test commands.

## Current boundaries

- The wire endpoint uses SCRAM and requires TLS on network listeners. PostgreSQL source connections use `NoTls`. The server sends complete portal results and has limited type and transaction support.
- Source schemas are discovered at startup. Named Parquet sources infer their schemas. The Iceberg REST preview registers explicitly allowed tables at the selected startup snapshot. The native PostgreSQL replication probe is available through `igloo cdc-check`. Automatic schema and snapshot refresh remain on the roadmap.
- PostgreSQL scans and Arrow results can be fully materialized in memory. The cache limits entry count and retained Arrow bytes. Selective invalidation, memory budgets, and streaming execution remain open. [Roadmap](https://github.com/igloodb/igloodb/blob/main/ROADMAP.md)
