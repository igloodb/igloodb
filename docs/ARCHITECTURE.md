# Igloo architecture

Igloo is an experimental single-process SQL federation engine. The Rust crate uses Apache DataFusion for planning and execution, Apache Arrow for in-memory results, and a custom PostgreSQL provider alongside DataFusion's Parquet provider. The `igloo serve` command exposes a read-only PostgreSQL wire endpoint. The ADBC example runs as a separate part of the original no-argument demo.

## Query path

| Component | Responsibility |
| --- | --- |
| [`src/main.rs`](https://github.com/igloodb/igloodb/blob/main/src/main.rs) | Selects the pgwire service, the original join demo, or the standalone crypto metrics demo. |
| [`src/config.rs`](https://github.com/igloodb/igloodb/blob/main/src/config.rs) | Loads TOML and environment overrides, validates settings, and redacts source URIs in diagnostics. |
| [`src/datafusion_engine.rs`](https://github.com/igloodb/igloodb/blob/main/src/datafusion_engine.rs) | Starts the DataFusion session, registers providers and catalogs, and plans and executes SQL. |
| [`src/catalog.rs`](https://github.com/igloodb/igloodb/blob/main/src/catalog.rs) | Discovers PostgreSQL tables and translates supported columns into Arrow fields. |
| [`src/postgres_table.rs`](https://github.com/igloodb/igloodb/blob/main/src/postgres_table.rs) and [`src/pushdown.rs`](https://github.com/igloodb/igloodb/blob/main/src/pushdown.rs) | Build remote scans, translate compatible predicates, and decode PostgreSQL rows. |
| [`src/server.rs`](https://github.com/igloodb/igloodb/blob/main/src/server.rs) | Handles simple and extended pgwire queries, describes result schemas and parameters, and encodes Arrow results. |
| [`src/cache_layer.rs`](https://github.com/igloodb/igloodb/blob/main/src/cache_layer.rs) and [`src/cdc_sync.rs`](https://github.com/igloodb/igloodb/blob/main/src/cdc_sync.rs) | Reuse eligible Arrow results and invalidate entries when new change-event files arrive. |

One `tokio-postgres` connection per configured source serves catalog discovery and scans. Each source becomes a DataFusion catalog whose tables are addressable as `<source>.<schema>.<table>`. DataFusion also registers unqualified aliases in the default catalog. Source order and schema order break collisions deterministically. The default catalog reserves `iceberg` for a Parquet listing and `pg_table` for the legacy `my_pg_table` alias when that upstream table is present.

The provider discovers base tables at startup and skips unsupported column types. It handles the common integer and float widths, booleans, text, byte arrays, dates, and timestamps. Zoned timestamps are represented as UTC instants. UUID and JSON values are exposed as Arrow strings. The `iceberg` listing expects Parquet with `user_id: Int64` and `data: Utf8`.

A PostgreSQL scan reads the projected columns and can push a subset of compatible predicates. DataFusion rechecks every pushed predicate locally, so the remote filter must preserve every match. Translation checks the source text type and encoding and accounts for SQL collation and float semantics. The provider only pushes a scan limit when there are no predicates to recheck. For empty projections such as an unfiltered `COUNT(*)`, it asks PostgreSQL for the row count and represents that count with a zero-column Arrow batch. Other scans fetch and buffer remote rows while DataFusion builds the physical plan.

## Wire protocol and caching

Simple queries and the prepared statement path use the same read-only planning policy. The extended path reports DataFusion's inferred parameter types, decodes values according to the client's declared type where present, and uses the portal's text or binary result formats. Results are collected as Arrow batches before the response, then encoded one row at a time. Empty results retain their column metadata.

Only parameter-free queries whose logical plans pass an immutability check can use the server cache. Keys are canonical SQL from DataFusion's parser. The cache records hit, miss, and eviction counts, removes expired entries on lookup, and prefers expired entries at capacity before using LRU. Entry count and TTL are configurable.

The CDC poller validates new local JSON event files on Tokio's blocking pool. Any new event clears the entire cache and advances its generation. A query that missed the cache before invalidation can finish for its caller, but its result cannot refill the cache afterward. The poller deduplicates paths while the files remain present. Producers should write complete events under new filenames via atomic rename.

## Demos and verification

[`src/crypto_metrics.rs`](https://github.com/igloodb/igloodb/blob/main/src/crypto_metrics.rs) produces deterministic OHLCV sample files and computes metrics using DataFusion. The original join demo reads configured PostgreSQL and Parquet data, then calls [`src/adbc_postgres.rs`](https://github.com/igloodb/igloodb/blob/main/src/adbc_postgres.rs) to run a separate ADBC query with the PostgreSQL shared driver.

[`tests/`](https://github.com/igloodb/igloodb/tree/main/tests) covers catalog discovery, multiple PostgreSQL sources, federation, filter comparisons with and without pushdown, and pgwire client behavior. The [Rust workflow](https://github.com/igloodb/igloodb/blob/main/.github/workflows/rust.yml) checks the declared minimum Rust version, runs lint and documentation checks, and exercises live PostgreSQL. The [README](https://github.com/igloodb/igloodb/blob/main/README.md#-development) gives the local test commands.

## Current boundaries

- The wire endpoint uses unauthenticated plaintext. PostgreSQL source connections use `NoTls`. The server currently sends complete portal results and has limited type and transaction support.
- Source schemas are discovered at startup. Parquet schema inference, schema refresh, first-class Apache Iceberg, and native PostgreSQL replication are roadmap work.
- PostgreSQL scans and Arrow results can be fully materialized in memory. The cache limits entry count, and large entries can still consume substantial memory. Selective invalidation, memory budgets, and streaming execution remain open. [Roadmap](https://github.com/igloodb/igloodb/blob/main/ROADMAP.md)
