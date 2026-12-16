# Igloo roadmap

Updated **16 December 2026**. Igloo is an experimental, single-node SQL federation
engine built with Rust, DataFusion and Arrow. The goal is to query data across
databases, warehouses and lakehouses through familiar SQL clients and simple
interfaces for developers and their AI agents.

Broad database support is the direction. Each integration needs evidence for its
types, authentication, query semantics and failure behavior before it is called
supported. Live database access and replication into open table formats are
separate capabilities.

The agreed delivery program prioritizes reliable developer/agent workflows,
CDC-backed caching and explicit per-source freshness. It assumes one full-time
maintainer, a public experimental release within six months, and an 18–24 month
production target governed by correctness and adoption gates. See the
[complete delivery plan](docs/PROJECT_PLAN.md). Broad source coverage remains
the expansion direction after the initial PostgreSQL workflow is validated.

## Current status

Igloo remains an experimental source release. The mainline baseline includes
[Flight SQL and time-series ingestion](https://github.com/igloodb/igloodb/pull/39)
and [Tundra's workload integration](https://github.com/igloodb/igloodb/pull/41).
The WP-2.2 update adds the generic ADBC provider and driver setup described
below. See the [implementation status](docs/IMPLEMENTATION_STATUS.md) for
verification and remaining work.

| Area | Implemented | Open work |
| --- | --- | --- |
| SQL and agents | SCRAM pgwire, loopback Flight SQL with Arrow streaming and managed-table uploads, JSON CLI, and authenticated HTTP MCP | End-to-end protocol parity, broader execution limits, and independent permission domains |
| ADBC federation | Named dbc drivers, read-only sessions, encrypted source settings, per-source deadlines, and conservative NULL predicate pushdown | More certified driver and type combinations, pooling, and driver-specific cancellation |
| Freshness | Arrow-weighted result cache, local table- and snapshot-scoped commit markers, optional persistent Parquet range cache, and a native PostgreSQL CDC probe | Connect committed PostgreSQL CDC barriers to query-cache admission |
| Lakehouse | Named Parquet tables and an Iceberg REST preview with startup-pinned snapshots on local storage | Remote object-store qualification, automatic snapshot refresh, and OLake interoperability |
| Streaming analytics | Tundra workload tables can be registered with the shared execution engine | Measure query and ingest behavior under sustained load |

WP-2.2 passed 289 local workspace tests with disposable PostgreSQL 15 and
named SQLite and PostgreSQL ADBC 1.13.0 and DuckDB ADBC 2.0.1 fixtures. The
tests cover discovery, cross-source joins, read-only session enforcement,
encrypted settings, and timeout and backpressure behavior. A native call
that is already blocked can keep its worker slot until it returns.

## Next steps

1. **Finish strict PostgreSQL freshness.** The engine has an explicit snapshot
   read path and `cdc-check` can inspect publication coverage for one table.
   Verify replication origin, schema, and effective read policy, then connect
   committed barriers to snapshot reads and cache admission. Test lag, rollback,
   disconnect, and recovery.
2. **Broaden ADBC certification.** The DuckDB fixture exercises a join with
   Parquet. Add live MySQL and SQL Server tests and record supported types and
   failure behavior before widening the tested driver matrix.
3. **Qualify Iceberg storage and refresh.** DuckDB agrees with the local
   fixtures for deletes, column evolution, and identity-partition pruning.
   Exercise a supported object store, then wire catalog snapshot changes into
   refresh and cache admission.

## Phase 0 — Foundation

### F0.1 Test harness and CI quality gates

- [x] Unit tests and live PostgreSQL suites cover federation, catalogs, pushdown,
  multi-source queries and pgwire, including a 50-connection load test.
- [x] Formatting, strict Clippy, rustdoc, tests, MSRV and coverage jobs are defined
  in CI. A configured gate does not imply the current run is passing.
- [x] **Preview:** agent/MCP contract tests and real SQLite/PostgreSQL ADBC tests
  cover discovery, quoted identifiers, NULLs, projections, counts and joins.
- [ ] Require configured integration jobs to fail when a required service or
  driver is unavailable, and distinguish skipped tests from executed coverage.
- [ ] Expand differential/type/failure corpora as each connector is certified;
  record versions, fixtures and commands with results.

### F0.2 Workspace layout and dependency hygiene

- [x] CI reads the declared MSRV from `Cargo.toml`. Iceberg 0.11 requires Rust 1.95.
- [x] License, advisory and dependency-source checks are configured in `deny.toml`.
- [x] Update the transitive compression dependencies to releases with the
  security fixes identified in the PR #32 audit.
- [x] Keep the DataFusion, Arrow, Iceberg and ADBC versions together in
  `workspace.dependencies`. CI checks that Arrow and DataFusion each resolve
  to a single major.
- [x] Split the engine into workspace crates. Keep the root library imports,
  the `igloo` binary, and the integration test entry points.

### F0.3 Fail-fast configuration system

- [x] TOML/environment configuration, startup validation, example configuration
  and redacted secrets replace silent localhost fallbacks.
- [x] **Preview:** validate ADBC/named Parquet configurations, unique catalog
  names, trusted driver paths, exact allowlists and environment-bound options.
- [ ] Keep configuration examples and error messages reproducible across supported
  installation methods; ensure failures never expose source credentials.

## Phase 1 — SQL service and catalogs

### F1.1 Long-running query server with PostgreSQL wire protocol

- [x] Serve concurrent connections, simple/extended queries, typed parameters and
  text/binary results, with live client integration tests.
- [ ] Drain in-flight work on SIGTERM and test shutdown under load.
- [ ] Honor portal partial fetch (`Execute.max_rows`) and define supported
  transaction behavior; do not imply full PostgreSQL compatibility.
- [ ] Document `psql` and one mainstream BI-tool walkthrough, including catalog
  discovery and unsupported protocol features.
- [ ] Expand protocol fuzzing and malformed-input tests. Authentication/TLS is F4.2.

### F1.2 Arrow Flight SQL endpoint

The loopback Flight SQL server streams Arrow results and accepts bulk uploads
into managed MemTables. The Polars ADBC client exercises both paths. In dual
protocol mode, Flight SQL and authenticated pgwire share a catalog, and pgwire
bypasses its result cache so it sees uploads.

- [ ] An ADBC/Flight SQL client receives Arrow results matching pgwire for the same
  query, including errors, NULLs and parameter behavior.
- [ ] Endpoints share execution and applicable policy/cache behavior; stream large
  results with backpressure and cancellation.
- [ ] Publish a reproducible transfer benchmark with resource usage and limitations.

### F1.3 Dynamic catalog: source registration and schema introspection

- [x] Discover native PostgreSQL tables/types at startup; support multiple named
  source catalogs and deterministic aliases.
- [x] **Preview:** register generic ADBC tables from metadata and infer schemas for
  named local Parquet tables without requiring PostgreSQL.
- [ ] Add deliberate schema refresh/DDL handling with deterministic invalidation
  of dependent plans/cache entries; test added, renamed and removed columns.
- [ ] Expose source capabilities and unsupported types consistently across clients.

### F1.4 A real cache: Arrow-native, plan-keyed, bounded

- [x] Store Arrow batches in a thread-safe LRU cache with entry-count limits,
  configurable TTL, canonicalized SQL keys and hit/miss/eviction counters.
- [x] Enforce the Arrow result-cache budget with concurrency and wide-batch tests.
- [ ] Introduce semantic plan fingerprints with equivalence/non-equivalence tests;
  never reuse results across incompatible source, schema or principal contexts.
- [ ] Expose entry age, cache provenance and freshness policy to clients/metrics.
- [ ] Keep agent cache bypass until access policy and freshness can be preserved.

## Phase 2 — Freshness and open table formats

### F2.1 Real CDC ingestion via Postgres logical replication

Local JSON change files are a simulation/input mechanism, not transaction-log CDC.

- [ ] Decode insert/update/delete/truncate with table identity and transaction LSN.
- [ ] Persist checkpoints and test reconnect, duplicate delivery, writes during
  downtime and restart without missed changes.
- [ ] Document replication permissions, slot/publication lifecycle and WAL retention.
- [ ] Measure lag and enforce explicit cache behavior while a source is disconnected.

### F2.2 Dependency-aware cache invalidation

- [x] Poll local events, deduplicate observed files and clear the whole cache on new
  events; end-to-end integration coverage exists for that behavior.
- [x] In the preview, scoped commit markers evict cached results by registered table
  and optional snapshot. Query plans capture dependencies through joins, CTEs,
  and subqueries. Queries with plans hidden behind views bypass the cache.
- [ ] Define and test strict, bounded-staleness and TTL-only policies, including
  source lag/disconnect behavior and the absence of a common source snapshot.
- [ ] Return source watermarks/snapshot IDs where available; avoid a single
  freshness timestamp that implies coordinated consistency across sources.

### F2.3 Incremental result maintenance (materialized-view refresh)

- [ ] Start with an explicitly supported query subset and compare incremental
  results with full recomputation through inserts, updates, deletes and restarts.
- [ ] Bound state and recovery costs; fall back to full recomputation when the
  query shape or source capabilities cannot preserve correctness.
- [ ] Demonstrate a measured benefit before making incremental maintenance a default.

### F2.4 First-class Iceberg tables

Reading loose Parquet files does not implement Iceberg snapshots, manifests,
delete files, partition transforms or schema evolution. This is a priority route
to broader source coverage through external replication systems such as OLake.

- [ ] Read a table through a supported Iceberg catalog and object store, starting
  with a documented REST-catalog setup and credentials supplied securely.
- [x] At startup the preview loads the current or an explicit historical snapshot
  for each allowlisted table from a trusted local REST catalog.
- [x] Compare local pinned snapshots with DuckDB after an append, position and
  equality deletes, and an added nullable column. Both readers prune a missing
  file in an excluded identity partition.
- [ ] Extend the reference comparison to overwrites, additional partition
  transforms and schema changes.
- [ ] Keep each running query pinned to its chosen snapshot across catalog refreshes.
- [ ] Query a table produced by OLake and compare results after snapshot load,
  source updates/deletes, schema changes and replication restart.
- [ ] Feed snapshot changes into freshness/invalidation without treating every
  Iceberg snapshot change as a complete row-level CDC stream.

## Phase 3 — Query-engine depth: performance and reach

### F3.1 Filter and aggregate pushdown to sources

- [x] Native PostgreSQL supports a conservative filter subset with residual
  evaluation, quoting/escaping tests and pushed-versus-local differential tests.
- [x] **Preview:** generic ADBC translates quoted projections and column NULL
  checks. DataFusion rechecks pushed predicates and runs the remaining filters,
  joins, and limits.
- [ ] Extend predicates/aggregates only with database-specific type, collation,
  NULL and limit-composition tests; unsupported operations stay local.
- [ ] Show pushed operations and source row/byte counts in explain/telemetry;
  measure benefits on published workloads rather than promise fixed speedups.

### F3.2 Streaming execution and memory safety

- [x] **Preview:** ADBC scans stream Arrow batches through a two-batch queue and
  four worker slots per source. A configurable deadline covers discovery and
  query scans.
- [ ] Stream native PostgreSQL and client output with end-to-end backpressure.
- [ ] Enforce per-query/global memory budgets and concurrency limits, including
  driver batches, joins, sorting and serialization; test resource-exhausted errors.
- [ ] Configure source-side statement timeouts and implement cancellation where
  supported. A local response timeout alone does not interrupt a blocked C call.
- [ ] Test slow clients, abandoned queries, driver failures and repeated concurrent
  queries while measuring memory and source work.

### F3.3 Multi-source connectors via ADBC driver manager

Use [Columnar/dbc](https://columnar.tech/) and the
[ADBC standard](https://arrow.apache.org/adbc/current/format/specification.html)
for compatible database access. Use replication/open formats for additional
sources where appropriate. ADBC itself is not a CDC protocol.

- [x] **Preview:** generic C-ABI driver loading, GetObjects/GetTableSchema discovery,
  exact catalog/schema/table filters, secret-safe errors and Arrow result streams.
- [x] **Preview:** named SQLite and PostgreSQL ADBC 1.13.0 fixtures cover
  SQLite-to-Parquet and PostgreSQL-to-native joins. DuckDB ADBC 2.0.1 covers
  local table discovery, read-only scans and a join with Parquet.
- [ ] Test MySQL and SQL Server with real drivers, including cross-source joins.
- [ ] Expand to Snowflake, BigQuery, Redshift and Databricks, then Oracle,
  ClickHouse, Trino/Presto, Flight SQL and other suitable drivers as test accounts
  and distributions permit. None of these are certified by the current preview.
- [ ] Publish driver/server/platform/authentication matrices covering decimals,
  wide integers, timestamps, binary/nested values, NULLs, identifiers, empty
  results, metadata, schema drift, failures and concurrent reads.
- [x] Install and resolve named drivers through dbc in development, CI and
  optionally in the Docker build. Open ADBC sessions in read-only mode and
  support field-bound encryption for connector settings.
- [ ] Add connection pooling.
- [ ] Add native adapters or tested bridges for sources without suitable ADBC
  drivers, including JDBC/ODBC-only systems and document databases such as MongoDB.
  DB2/document/key-value/graph coverage requires explicit validation or a correctly
  read replicated table; listing a source in a registry is not implementation.

## Phase 4 — Production trust: observe, secure, persist

### F4.1 Observability: metrics, tracing, query log

- [x] Export cache hits, misses, evictions, and bytes in Prometheus format.
- [ ] Export query latency, source scans, connection usage,
  resource limits, cancellations and freshness lag with bounded metric labels.
- [ ] Trace plan/cache/source execution and record structured query metadata with
  credentials, literals and source data redacted by default.
- [ ] Ship a tested operations dashboard and troubleshooting guide.

### F4.2 Authentication, authorization, TLS

- [x] Add SCRAM-SHA-256, TLS, login rate limits, and hashed HTTP MCP access tokens.
- [ ] Add scoped catalog/table policy,
  including references through views/CTEs and cache isolation between principals.
- [ ] Test denied access, invalid credentials, TLS failures and secret redaction.
- [ ] Document least-privilege source roles and trusted native-driver configuration.
- [ ] Define auth, transport and tenant boundaries before adding remote MCP. The
  local read-only agent contract is not tenant isolation or a source sandbox.

### F4.3 Tiered / persistent cache

- [x] Cache local Parquet byte ranges on disk with a byte limit, corruption
  recovery, and source version checks after restart.
- [ ] Benchmark disk hits against recomputation on a documented workload.

### F4.4 Admin surface: CLI and HTTP API

- [x] Serve HTTP health and readiness probes.
- [ ] Provide source status, cache inspection/invalidation and
  controlled config reload with stable machine-readable output.
- [ ] Authenticate network admin endpoints and test their access boundaries.
- [ ] Distinguish local agent query commands from a live-server administration API.

## Phase 5 — Ecosystem and scale-out

These are directional extensions. Agent access already has a preview; distributed
execution and lakehouse writes remain separate future projects.

### F5.1 Write-through to Iceberg

- [ ] Evaluate interoperability with an external replication system before building
  an Igloo writer. Any writer needs checkpoint, duplicate, delete and restart
  correctness plus validation by an independent Iceberg reader.

### F5.2 Horizontal read scale-out

- [ ] Design shared invalidation, authorization and consistency boundaries; prove
  correctness and measured capacity gains under upstream writes and node failure.

### F5.3 Cost-based cache admission and prewarming

- [ ] Compare admission/prewarming with simple policies on a replayable workload,
  measuring memory, source work and hit rate without weakening freshness.

### F5.4 MCP / LLM interface

- [x] **Preview:** official Rust MCP SDK with stdio tools `igloo_capabilities`,
  `igloo_connectors`, `igloo_schema`, `igloo_explain` and `igloo_query`.
- [x] **Preview:** shared CLI/MCP logical-plan validation, read-only query policy,
  row/time/response limits, exact integer/decimal strings, explicit NULLs,
  truncation metadata, structured errors and a service-free demo.
- [x] **Preview:** setup/contract documentation and machine-readable website guides
  (`llms.txt`, Markdown and a query skill) with a pinned source checkout.
- [ ] Publish an installable release and tested configurations for representative
  coding-agent clients; measure time from installation to a correct first query.
- [ ] Run reproducible evaluations for discovery, qualified SQL, cross-source
  joins, unsupported operations, prompt-injection content and recovery from errors.
- [ ] Add source freshness/provenance to results when those guarantees exist.
  Keep caching, cancellation and coordinated-snapshot limitations explicit.

## Delivery sequence and completion criteria

1. **Release foundation:** maintain repeatable configuration, driver setup and
   demo instructions alongside the workspace CI and dependency gates.
2. **Broader live access:** ship driver certification in small, independently
   testable increments. Keep the agent contract stable as coverage grows.
3. **Correct lakehouse access:** implement the Iceberg reader and prove external
   replication interoperability before advertising OLake-compatible querying.
4. **Operational readiness:** enforce resource/security/freshness policy and expose
   the evidence needed to operate it. These checks can gate each earlier release.
5. **Further scale/performance:** add endpoints, incremental maintenance and
   distribution when measured workloads justify them.

Each deliverable needs reviewed code, executed correctness/failure tests,
documented versions and limits, and a reproducible example. Update this roadmap
when the implementation or release status changes. Driver availability,
successful tests, merge status and production readiness are distinct milestones.
