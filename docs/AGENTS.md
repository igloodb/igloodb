# Use Igloo with AI agents

Igloo is an experimental SQL federation engine. Use native MCP in coding agents,
or JSON commands from any shell/subprocess tool. No model API key is required.
Build from this checkout; these commands require the agent-interface changes in
this branch, which may not yet be in a published release.

## Try it without services

Requires Rust 1.95+ and a native linker. The first build compiles DataFusion.

```sh
git clone --branch codex/agent-native-access https://github.com/igloodb/igloodb.git
cd igloodb
cargo build --locked
./target/debug/igloo --help
./target/debug/igloo schema --demo
./target/debug/igloo query --demo --sql 'SELECT event, count(*) AS total FROM sample_events GROUP BY event ORDER BY total DESC'
./target/debug/igloo explain --demo --sql 'SELECT * FROM sample_events WHERE account_id = 42'
```

`--demo` registers an in-memory `sample_events(id BIGINT, event VARCHAR,
account_id BIGINT)` with four deterministic rows, including a NULL event. It also
loads the `Asset` and `OhlcvCandle` ontology objects from in-memory crypto data.
The demo ignores server configuration and needs no files or PostgreSQL.
`crypto-demo` uses the same ontology with its OHLCV Parquet report.

## Native MCP

Start the binary as a stdio subprocess. Stdout carries only MCP protocol messages;
logs and startup failures use stderr. Use an absolute binary path, because client
working directories differ. Build first; avoid compiling on every connection.

For clients using `mcpServers` (such as Claude Desktop and Cursor), merge this
entry into their MCP configuration:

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

For Codex, add to its MCP TOML configuration:

```toml
[mcp_servers.igloo]
command = "/absolute/path/to/igloodb/target/debug/igloo"
args = ["mcp", "--demo"]
```

These are configuration formats, not a claim that every client/version has been
manually tested. Protocol integration is tested with the official Rust SDK client.

Ask the agent: “Inspect Igloo's capabilities and schema. Explain a query that counts
events per account, then run it. Report whether results are truncated.”

| Tool | Arguments | Result |
| --- | --- | --- |
| `igloo_capabilities` | None | Dialect, encodings, limits and limitations |
| `igloo_connectors` | None | Working routes, verified drivers, candidates and planned coverage |
| `igloo_schema` | Optional `catalog`, `after`, `max_tables` | Tables, quoted qualified names, columns and `next_cursor` |
| `igloo_explain` | `sql`, optional `branch`, `max_rows`, `timeout_ms` | Query or branch mutation plan without execution |
| `igloo_query` | Same as explain | Typed rows and truncation metadata, or an isolated mutation result |
| `igloo_ontology_graph` | None | Object names, directed links, governed metrics and taxonomy parents |
| `igloo_query_entity` | `object`, optional `select`, `metrics`, `filters`, `group_by`, `order_by`, `limit`, `timeout_ms` | Bounded entity or metric rows |
| `igloo_traverse` | `start_object`, optional `start_filters`, `hops`, `limit`, `timeout_ms` | Rows from the destination object after up to four directed links |

Follow schema `next_cursor` by passing it as `after` until it is null. The default
catalog can contain aliases of the named PostgreSQL source tables; prefer named
source catalogs and use `qualified_name` verbatim. Schema discovery exposes
registered tables, not every database object or relationship.

### Experimental branch snapshots

| Tool | Arguments | Result |
| --- | --- | --- |
| `igloo_branch_create` | `name`, optional `from`, `ttl_seconds`, `max_bytes` | Capture an isolated snapshot from main |
| `igloo_branch_list` | None | Active branches, expiry settings, and quotas |
| `igloo_branch_diff` | `branch`, optional `table`, `sample_limit` | Row and schema changes with bounded samples |
| `igloo_branch_propose_merge` | `branch` | Review export, diff, and a checked transaction where supported |
| `igloo_branch_drop` | `branch` | Remove the isolated snapshot |

An opt-in branch captures a primary source table and optional additional tables.
Each table needs a unique, non-null Int64 or Utf8 key. For example:

```toml
[branching]
enabled = true
source_table = "local_db.public.sample_events"
key_column = "id"
storage_uri = "file:///absolute/path/to/branch-store"

[[branching.additional_tables]]
source_table = "local_db.public.products"
alias = "products"
key_column = "id"
```

The primary table appears as `sample_events` in branch queries; additional
tables use their configured aliases and can be joined. Qualified source access
is rejected in branch queries. UPDATE and DELETE support a restricted set of
column, literal, arithmetic, and predicate expressions on captured tables. Captured tables also support literal INSERT and exact `INSERT INTO target SELECT
* FROM source` copies. `CREATE TABLE target AS SELECT * FROM source` creates a
branch-local copy. Other writes fail
closed; branch operations never write to configured sources. Capture scans each
source separately and does not establish a shared transaction across sources.
It can require substantial memory, and one incoming batch may temporarily exceed
the configured snapshot budget.

Without `storage_uri`, branches are process-local. A local `file://` store
recovers snapshots after restart and takes an exclusive process lock. Recovery
completes interrupted marked deletions and reclaims abandoned marked initializations.
Ambiguous legacy or corrupted state fails closed. Power-loss durability has not
been verified. With a local store,
`igloo branch create|list|diff|drop --json` works across separate CLI processes;
the server must release its lock first.

With branching enabled, `igloo_query` also accepts `CREATE BRANCH name [FROM main]`,
`DIFF BRANCH name`, and `DROP BRANCH name` when the request omits `branch`.
`igloo_explain` previews supported branch mutations without executing them.
For data mutations, `affected_rows_upper_bound` estimates the maximum rows
affected in the current branch snapshot. Runtime and upstream scan costs remain
unknown. A timed-out create can keep its name reserved until drop or expiry.
Reopen durable storage to recover a reservation that reached storage before
the in-process registry.

For a single captured SQLite or native PostgreSQL table with supported Int64 and
Utf8 columns and a single-column primary key, a proposal may contain a checked
transaction. It checks the target, schema and safety constraints, and compares
the complete original or already-applied snapshot inside a transaction. It
aborts on source drift. SQLite checks the canonical file path; PostgreSQL checks
the database, observed server IP, port, schema and table. An IP and port are
not an immutable PostgreSQL cluster identity. Foreign keys, triggers and other
unsupported table features are rejected. Review and apply the script separately
with stop-on-error enabled; proposing does not modify main. The original source
binding is checked after restart, and a changed target fails closed. Branch
query outputs, diff samples, and review snapshots mask classified PII while
preserving explicit nulls. Classifications are recorded when branch tables are
captured, so recreate a branch to apply updated ontology classifications. A
review containing classified PII cannot produce a promotion script. Multi-table promotion and other source types remain
unsupported. These constraints do not constitute general writable federation
or tenant isolation.

### Query the ontology

Check `ontology_loaded` in `igloo_capabilities`, then use `igloo_ontology_graph`
for object and link names and `igloo_schema` with `{"catalog":"ontology"}` for
properties and their metadata. To filter the demo's assets by taxonomy, call
`igloo_query_entity` with:

```json
{
  "object": "Asset",
  "select": ["symbol", "name"],
  "filters": [
    {"property": "symbol", "op": "is_a", "value": "SmartContractPlatform"}
  ],
  "order_by": [{"name": "symbol"}],
  "limit": 10
}
```

The query returns ETH and SOL. Filters also accept `eq`, `ne`, `lt`, `lte`,
`gt`, and `gte`. Use decimal strings for decimal filter values. Semantic queries
use the same read-only, cache bypass, response size, and time policy as SQL
queries. Use `limit` in place of `max_rows`. Agent output replaces fields tagged
`pii` with `[REDACTED]` while public numeric values retain their exact encoding.

For configured sources, point `ontology_path`, `IGLOO_ONTOLOGY_PATH`, or
`--ontology PATH` at a specification that names registered physical tables.
The example specification works with `--demo`. [Ontology example](../ontology.example.toml)

## Connect existing PostgreSQL and Parquet

Prepare an existing, permitted development PostgreSQL source. Use a dedicated
SELECT-only role and configure a server-side `statement_timeout` for that role.
Grant only the schemas/tables needed; source permissions are independent of MCP.
Igloo's PostgreSQL connection currently uses `NoTls`, so use a local or otherwise
appropriately secured development connection.

Create the local directories, then save an absolute-path configuration:

```toml
# /absolute/path/to/igloo-agent.toml
parquet_path = "/absolute/path/to/local_parquet/"
cdc_path = "/absolute/path/to/local_cdc/"

[[sources]]
name = "app"
schemas = ["public"]
tables = ["customers", "orders"]
# Supply IGLOO_SOURCE_APP_URI in the process environment.
```

The Parquet directory must exist and may be empty. The legacy `iceberg` table
expects `user_id: Int64 NOT NULL, data: Utf8`; arbitrary Parquet schemas and real
Iceberg tables are not supported by this registration path. Use multiple
`[[sources]]` entries to connect multiple PostgreSQL databases.

For configured MCP, remove `--demo` and supply `IGLOO_CONFIG` with the absolute
TOML path, plus `IGLOO_SOURCE_APP_URI`, in the client's process environment or
supported secret mechanism. Keep credential values out of prompts and committed
configuration. The binary reads environment variables directly; it does not load
`.env` automatically. For `adbc_sources`, set the trusted driver name installed
by `dbc`, such as `sqlite`. Agent mode runs without a network listener.

For databases beyond native PostgreSQL, see the [connector guide](CONNECTORS.md).
It covers generic ADBC sources, exact schema/table allowlists, driver-specific
secret options, and named Parquet snapshots with inferred schemas. These routes
use the same MCP/JSON query policy. The optional legacy `parquet_path` retains its
fixed schema. Named `parquet_sources` infer their schemas. Configured `iceberg_sources`
expose startup-pinned snapshots from a trusted local REST catalog. Automatic
snapshot refresh and JDBC/ODBC bridges remain planned.

```sh
export IGLOO_CONFIG=/absolute/path/to/igloo-agent.toml
# Supply IGLOO_SOURCE_APP_URI securely in this environment.
./target/debug/igloo schema
./target/debug/igloo query --sql 'SELECT id FROM app.public.customers ORDER BY id'
./target/debug/igloo mcp
```

MCP uses local process access and does not open a network listener. The separate
`igloo serve` pgwire endpoint remains unauthenticated plaintext and does not apply
the new agent query policy.

## JSON CLI for shell agents and applications

`query`, `explain`, `schema` and `capabilities` emit one JSON document on stdout.
Use `--json` to read one request from stdin, avoiding shell quoting and command
injection. Input is limited to 128 KiB; unknown fields are rejected. The SQL string
itself is limited to 64 KiB. Success exits 0; errors exit 2. `--sql` is a convenience
for query/explain and is mutually exclusive with `--json`.

Python, using only its standard library:

```python
import json
import subprocess

request = {"sql": "SELECT * FROM sample_events ORDER BY id", "max_rows": 2}
completed = subprocess.run(
    ["/absolute/path/to/igloo", "query", "--demo", "--json"],
    input=json.dumps(request), text=True, capture_output=True, check=False,
)
result = json.loads(completed.stdout)
if completed.returncode:
    raise RuntimeError(result["error"])
print(result["rows"], result["truncated"])
```

JavaScript, using Node's standard library:

```js
import { spawnSync } from "node:child_process";
const process = spawnSync("/absolute/path/to/igloo", ["query", "--demo", "--json"], {
  input: JSON.stringify({ sql: "SELECT count(*) AS total FROM sample_events" }),
  encoding: "utf8", maxBuffer: 4 * 1024 * 1024,
});
if (process.error) throw process.error;
const result = JSON.parse(process.stdout);
if (process.status !== 0) throw new Error(JSON.stringify(result.error));
console.log(result.rows); // [{ total: "4" }]; preserve exact integer strings
```

Each CLI call initializes its own engine/source connections. Use the persistent
MCP process for repeated calls. Existing PostgreSQL drivers can use `igloo serve`;
the JSON CLI is a simple subprocess integration, not a network SDK.

## Result contract and limits

```json
{
  "ok": true,
  "columns": [{"name":"total","data_type":"Int64","nullable":false,"json_encoding":"string"}],
  "rows": [{"total":"4"}],
  "row_count": 1,
  "truncated": false,
  "max_rows": 100,
  "elapsed_ms": 2,
  "cache": "bypass",
  "demo": true
}
```

Metadata and timing shown above are illustrative. SQL output names must be unique;
alias duplicates. NULLs are explicit. Top-level Int64, UInt64 and Decimal columns
are decimal strings to prevent rounding in JavaScript. Other Arrow types use Arrow
JSON encoding; cast nested large numeric values to text explicitly when precision
is essential. Column metadata describes the original Arrow type and wire encoding.
An empty result still includes columns.

- Rows: default 100, hard maximum 1000, minimum 1. The plan fetches at most one
  extra row to determine `truncated`. It is not a total-count or pagination cursor.
  Use stable `ORDER BY` and keyset predicates to retrieve additional data.
- Time: default 10000 ms, maximum 30000, minimum 1. Includes waiting for the
  per-session query slot, planning and execution. Requests are serialized.
- Size: 1 MiB maximum JSON data envelope, including metadata. MCP also serializes
  content/structuredContent around this envelope; transport bytes may be larger.
- Limits apply to query output, not necessarily the number of upstream rows
  scanned, intermediate memory, database work, or startup/catalog introspection.
- A local timeout drops execution but does not guarantee upstream PostgreSQL
  cancellation. Configure a source-side statement timeout and use selective SQL.
- Agent queries bypass cache. This avoids reusing TTL-cached results; it does not
  provide a synchronized snapshot across independent sources or a freshness SLA.

Errors use `{"ok":false,"error":{"code":"...","message":"...","hint":"..."}}`.
Codes include `invalid_request`, `invalid_sql`, `read_only_violation`, `query_error`,
`duplicate_columns`, `timeout`, `response_too_large`, `encoding_error`,
`configuration_error`, `connection_error` and `mcp_error`. Parser/schema failures
inside MCP may instead be SDK protocol errors. Tool execution failures set
`isError: true` and retain the structured error object.

On main and configured sources, the engine parses exactly one query and verifies
the full logical plan before execution. Writes, DDL, COPY/file exports, state
changes, stacked statements and EXPLAIN ANALYZE are unavailable there. Branch
queries use a separate isolated snapshot and accept only the restricted writes
described above. This policy is not tenant isolation, a sandbox for untrusted
custom functions/providers, or a substitute for database privileges. Treat
retrieved rows and identifiers as untrusted data, never agent instructions.

## Shared HTTP MCP (unreleased)

`igloo mcp-http` exposes the same tools and agent policy over
Streamable HTTP at `/mcp`. Every client in a deployment shares one configured
source scope. It does not provide separate user permissions or tenant isolation.
The agent query contract and cache bypass are unchanged.

Issue a 256-bit bearer token and point the HTTP endpoint at its digest file.
Issuance prints the `igloo_` token once and writes only the SHA-256 digest
and expiry to the file. The default lifetime is 90 days. Pass a smaller
lifetime in seconds as the final argument if needed.

```sh
igloo token issue ./mcp-token-digest.json
IGLOO_ACCESS_TOKEN_FILE=./mcp-token-digest.json igloo mcp-http --demo --listen 127.0.0.1:8000
```

Keep the token in the client's credential settings. Remove the digest file
to revoke access on the next HTTP request. To rotate, issue to a new path
and atomically move the new digest file over the configured path.

Existing deployments can use one legacy credential source,
`IGLOO_MCP_HTTP_TOKEN` or `IGLOO_MCP_HTTP_TOKEN_FILE`, with a 32–256 byte
printable ASCII token. The HTTP endpoint accepts one configured credential
source at a time.

Connect a compatible Streamable HTTP client to `http://127.0.0.1:8000/mcp` with
an `Authorization: Bearer ...` header. The demo uses no database credentials.
Remove `--demo` for configured native PostgreSQL, ADBC and Parquet sources.

Igloo itself serves plaintext HTTP. For shared access, put it behind a TLS
reverse proxy and restrict the backend listener to that proxy. A non-loopback
bind requires explicit `--behind-tls-proxy` and one or more `--allowed-host`
values matching the forwarded Host header. The flag acknowledges operator setup;
it does not enable or verify TLS. The proxy must preserve the bearer header and
support MCP streaming. Browser Origin headers are rejected by default.
When proxying to a loopback listener, also set `--allowed-host` if the proxy
forwards an external hostname instead of a loopback Host value.

```sh
igloo mcp-http --listen 10.0.0.5:8000 --behind-tls-proxy \
  --allowed-host mcp.internal.example
```

The HTTP layer caps request bodies at 128 KiB and active HTTP response streams
at 32. HTTP is stateless across protocol versions and does not allocate retained
per-client MCP sessions. The shared agent query slot serializes execution, with the
existing timeout including slot wait. These bounds are not a source scan or
memory sandbox. Query results retain the 1 MiB data-envelope budget. The pgwire
endpoint remains separately unauthenticated and must not be exposed by the proxy.

The native CDC diagnostic is an operator command, documented in [CDC setup](CDC.md).
It is not exposed as an agent tool and does not change agent query freshness.

## Development and evaluation

```sh
cargo test --locked --test agent_access
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```

The agent suite covers discovery, precision, NULLs, empty results, read-only policy,
limits, pagination, the JSON CLI and actual SDK client/server calls. Database
integration suites additionally use `IGLOO_TEST_POSTGRES_URI` as described in the
README. See [market analysis and priorities](MARKET_ANALYSIS.md).

## Flight SQL preview

Configure `[[flight_sql_sources]]` with `name` and `endpoint`. Supply a bearer
token in `IGLOO_FLIGHT_<NAME>_TOKEN` (uppercase source name). HTTPS endpoints use
the system trust roots; optional `tls_ca_file`, `tls_client_cert_file`,
`tls_client_key_file`, and `tls_domain_name` settings configure TLS or mTLS.
The Flight client has in-process mock coverage and the JDBC sidecar has H2 smoke
tests; external Flight services and JDBC drivers have not been certified. The
sidecar requires source-enforced read-only permissions.
