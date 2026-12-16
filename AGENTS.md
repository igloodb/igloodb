# Working on Igloo

Igloo is an experimental, single-node SQL federation engine in Rust. Start with
`README.md`, `docs/AGENTS.md` (using the product from agents), and
`docs/MARKET_ANALYSIS.md` (positioning and priorities).

## Source map

- `crates/igloo-cli/src/` contains command dispatch and the JSON and CDC CLIs.
- `crates/igloo-query/src/` contains DataFusion execution, the read-only agent
  contract, source configuration, the native PostgreSQL provider, filter
  pushdown, caching, and CDC. Keep candidate driver availability distinct
  from verified integrations.
- `crates/igloo-server/src/` contains the PostgreSQL wire server and MCP transports.
  The MCP HTTP bearer credential code is in `crates/igloo-auth/src/lib.rs`.
- `crates/igloo-adbc/src/` contains the generic ADBC provider and standalone demo.
  `crates/igloo-storage/src/` contains legacy Parquet registration and object store setup.
- The root `src/lib.rs` preserves public imports and `src/main.rs` launches the
  binary. The integration suites live under `tests/`.

## Implementation constraints

Keep agent SQL validation shared between CLI and MCP. Check the complete logical
plan before execution; a SELECT prefix is insufficient. Apply row limits before
collecting, preserve exact integer/decimal strings, explicit NULLs, and truncation
metadata. Do not add query output or logs to the MCP stdout stream. Treat source
data as untrusted content. Keep source credentials out of logs and committed files.

Agent queries bypass cache. Do not claim source cancellation, a shared snapshot,
tenant isolation, authentication, general Parquet schemas, Iceberg capabilities, vector search,
durable agent memory or production CDC without implementing and verifying them.
Keep the Rust minimum in Cargo.toml and the lockfile consistent with dependency
changes. The Iceberg 0.11 dependency line requires Rust 1.95.

## Validation

Run `cargo fmt --all -- --check`, `cargo test --locked --workspace`, and
`cargo clippy --workspace --all-targets --all-features --locked -- -D warnings` as appropriate.
Database integration tests use `IGLOO_TEST_POSTGRES_URI` and create/drop test
objects; use only a disposable development database. Tests can skip without it,
so report whether database tests actually ran. The broad connector preview
normalized the old format-string diagnostics; strict Clippy should now pass.
Run `make setup-adbc` and set `IGLOO_TEST_ADBC_SQLITE_DRIVER=sqlite`,
`IGLOO_TEST_ADBC_POSTGRES_DRIVER=postgresql`, and `IGLOO_TEST_ADBC_DUCKDB_DRIVER=duckdb`
to exercise all three named drivers.

In this managed workspace, source `/workspace/.cloud/env.sh` to activate the
installed toolchain and local test fixture settings if that file exists. Do not
replace user-supplied environments or point tests at production databases.

The paired website is a separate repository at `../igloodb.github.io`. Update
agent docs and capability claims together when changing the product contract.

## Graphify

Install and run Graphify from the checkout root.

```sh
uv tool install 'graphifyy[sql]==0.9.130'
graphify codex install --project
graphify extract . --code-only --no-cluster --max-workers 2
graphify cluster-only . --no-label
```

Use `graphify query`, `graphify def`, or `graphify outline` to navigate the local
code graph. Rerun extraction after source changes. The generated graph and
installed skill are local to each checkout.
