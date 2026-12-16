# Implementation status

## PostgreSQL freshness and connector qualification

`DataFusionEngine::execute_postgres_snapshot_read_query` opens one read-only
repeatable-read transaction per configured PostgreSQL source. All direct scans
of the same source share that transaction, including scans through aliases and
subqueries. The explicit engine path accepts only direct scans of configured
PostgreSQL tables. Each source gets its own independently established snapshot.

`cdc-check --table SCHEMA.TABLE` reports publication coverage on the SQL control
connection. Replication origin, effective read policy, and cache admission still
need integration. [CDC probe and requirements](CDC.md#run-the-readiness-probe)

The connector fixtures exercise a DuckDB ADBC 2.0.1 join with Parquet. The
Iceberg fixture checks an equality delete with the delete key omitted from the
projection. DuckDB 2.0.1 with its Iceberg extension agrees on row IDs across
three snapshots, the evolved nullable column, and pruning a missing file in
an excluded identity partition. MySQL and SQL Server certification, remote
object storage, automatic refresh, and OLake interoperability remain open.

Verification covered 201 query-library and integration tests with Rust 1.100.1,
disposable PostgreSQL 15.20 with logical WAL, and the named SQLite, PostgreSQL,
and DuckDB ADBC drivers. The integration runs included agent access, pgwire,
cache invalidation races, CDC, federation, and the DuckDB Iceberg comparison.
Formatting and strict Clippy across all workspace targets and features passed.

## WP-3.1 Iceberg reads and scoped invalidation preview

Igloo registers allowlisted tables from a trusted local Iceberg REST catalog.
The reader uses Iceberg 0.11, Arrow 58.4.2 and DataFusion 54.2.0 on Rust 1.95.
It pins the current or configured historical snapshot at startup. The local REST
fixture covers a position delete and an added nullable column across two
snapshots. [Connector setup](CONNECTORS.md#iceberg-rest-preview)

The pgwire cache records physical PostgreSQL table identities across aliases and
Iceberg snapshot IDs. Versioned local commit markers can evict results for a
named table or a previous snapshot and fence affected concurrent fills. The
same marker leaves unrelated cache entries warm. [Commit marker format](CDC.md#local-cache-invalidation-events)

Verification on Rust 1.95 covered **296 workspace tests** in batches, including
the local Iceberg REST fixture and live PostgreSQL 15.20 with logical WAL. The
named SQLite and PostgreSQL ADBC 1.13.0 and DuckDB ADBC 2.0.1 fixtures ran. Strict
workspace Clippy, formatting and Cargo Deny passed.

At WP-3.1, automatic catalog refresh, remote storage qualification, equality
deletes, OLake interoperability and strict PostgreSQL query-cache freshness
remained open.

## WP-2.2 ADBC federation


Updated **13 December 2026**. WP-2.2 moves generic federation into the
`igloo-adbc` crate. One Igloo source can discover tables through a named dbc
driver and stream Arrow batches into DataFusion over read-only sessions. The
provider limits each source to four worker slots and a two-batch queue,
applies a configurable deadline, and pushes down column NULL checks that
DataFusion rechecks. Connection settings can be encrypted with field-bound
ChaCha20-Poly1305. See the [connector guide](CONNECTORS.md).

All **289 local workspace tests** passed with disposable PostgreSQL 15,
logical WAL, and the named SQLite 1.13.0, PostgreSQL 1.13.0, and DuckDB 2.0.1
ADBC fixtures. Formatting, strict workspace Clippy, and Cargo Deny also
passed. The Serde pin moved to 1.0.230 after 1.0.229 was yanked. The Docker
driver stages were exercised with both an empty and a selected driver set.

See the [roadmap](../ROADMAP.md#next-steps) and the
[delivery plan](PROJECT_PLAN.md) for acceptance criteria.

## Historical record for PR #32

Verified 28 October 2026 on Rust 1.88.0 / Linux x86_64. The local working branch
was fast-forwarded to agent preview commit `567b2c1` before these additions.
This is an unreleased source preview, not the complete production program.
The [draft PR #32](https://github.com/igloodb/igloodb/pull/32) records that preview and its original release gates.
Implementation and review used four Luna subagents with root integration.

### Implemented

- `mcp-http`: authenticated Streamable HTTP MCP sharing the existing read-only
  agent kernel. Supports environment or rotating secret-file tokens, Host/Origin
  validation, 128 KiB requests and 32 active response streams. Stateless HTTP
  avoids retained per-client MCP sessions. Shared use requires reverse-proxy TLS
  and one trusted-team source scope; stdio MCP remains available.
- Native PostgreSQL `pgoutput` library and `cdc-check` operator command. Tracks
  committed change epochs and marker barriers, invalidates generation on failure,
  bounds waits and pending markers, and cleans up temporary slots. Startup/config
  errors are credential-redacted. Dropping a source invalidates handles immediately.
- Result-cache byte budgets (64 MiB default, configurable), byte counters and
  oversized-result rejection. Generation-fenced fills protect both pgwire query
  protocols from a query repopulating the cache after invalidation.
- Compatible vulnerable dependency updates, direct constant-time token comparison
  dependency, and CI coverage for logical replication and the wire-level race.
- Agreed project plan, refreshed market research, current roadmap and operator docs.

### Verification

The complete suite passed **198 tests**: 160 library tests and 38 integration
tests. PostgreSQL and both ADBC driver paths were enabled, not skipped. Fixtures:
disposable PostgreSQL 15 with `wal_level=logical`, SQLite/PostgreSQL ADBC drivers
1.7.0 and ADBC driver manager 1.13.0.

Commands run with the managed toolchain and disposable fixture settings:

```sh
cargo check --locked --all-targets
cargo test --locked --all-features -- --test-threads=2
cargo clippy --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --locked
cargo fmt --all -- --check
git diff --check
```

Checks cover actual HTTP MCP SDK discovery/query, older stateless protocol calls,
missing/incorrect/revoked tokens, hostile Host/Origin, oversized HTTP bodies,
source commits/rollback/truncate, marker ordering and timeout, slot cleanup,
CLI JSON output and credential redaction. The wire race blocks upstream table
scans, invalidates during execution and verifies rejected late fills for simple
and zero-parameter extended queries, followed by successful fresh fills.

### Dependency audit at PR #32

`cargo deny --color never --all-features check` passes licenses, bans and sources,
but fails on these existing compression dependencies:

| Locked package | Advisory | Required fixed line |
| --- | --- | --- |
| zstd 0.13.3 | RUSTSEC-2026-0391 | >= 0.14.3 |
| zstd-safe 7.2.1 | RUSTSEC-2026-0403 | >= 8.2.0 |
| zstd-sys 2.0.12 | RUSTSEC-2026-0410 | >= 2.1.2 |

DataFusion 44 / Arrow-Parquet 53 require incompatible older ranges. Inspected
newer published DataFusion graphs did not provide the fixed compression line
while preserving the project's Rust 1.88 minimum. WP-0.1 resolves these advisories
with the crates.io backports in zstd 0.13.6, zstd-safe 7.4.2, and zstd-sys
2.2.0. The updated lockfile uses Rust 1.95. The audit records a separate
informational maintenance exception for Chrono, which Arrow and DataFusion
still require.
