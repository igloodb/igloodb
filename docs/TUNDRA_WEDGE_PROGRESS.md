# Tundra wedge progress

## Baseline audit

The starting checkout is `32e1919104a7038375442158f2a83cdafb69ce69` on branch `work`. The workspace was clean. It already uses DataFusion 54.2, Arrow 58.4, and `object_store` 0.13, with Rust 1.95 as the minimum supported version. The Cloud toolchain provides Rust 1.100.1 as `stable`.

| Existing boundary | What the refactor must preserve |
| --- | --- |
| `igloo-core` | DataFusion catalog and execution, PostgreSQL and ADBC providers, conservative PostgreSQL filter pushdown, CDC, agent query policy, and caches |
| `igloo-wire` | PostgreSQL wire queries, TLS and authentication options, observability, and MCP transports |
| `igloo-iceberg` | Legacy fixed-schema Parquet registration |
| Root `igloo` package | Public Rust module paths, binary and CLI behavior, and unchanged integration tests in `tests/` |
| `igloo-cli`, `igloo-auth`, `igloo-adbc`, `igloo-ontology` | Existing package responsibilities and public behavior |

`tests/pushdown.rs` covers pushdown selectivity, full scans with pushdown disabled, result equivalence, predicate parameter handling, and PostgreSQL value semantics. It requires a disposable PostgreSQL fixture to exercise those checks. The checkout's local fixture was started and the `igloo_test` database returned three seeded `crypto_assets` rows.

### Restoration of interrupted work (2026-12-07)

The original orchestrator instance was killed during milestone 2. Its work was
rescued over SSH via git bundle as rescue commit `a926c68` ("wip(sol):
milestone 0-1 complete, milestone 2 in progress") on local branch
`tundra-wedge`, based on `32e1919`. The local toolchain is rustc/cargo
1.96.0 (Homebrew, macOS), which satisfies the 1.95 floor; the remote Cloud
toolchain was 1.100.1. Local verification of the restored tree:
`cargo check --workspace --locked --exclude tundra-core` passes (2m18s),
confirming the milestone 0/1 crates are intact. `tundra-core` fails to build
with two errors in `circuit/engine.rs` (E0107: the `Fold` turbofish is missing
the output-function generic; E0271: the `aggregate_generic` output must satisfy
`Val = DynData`), consistent with the circuit being mid-implementation when the
instance died. `FinanceCircuit` remains a stub and the runnable pipeline gate
stays open. `terra-m2-circuit` was dispatched to complete the circuit and the
milestone 2 gate tests; the root manifest, lockfile, `pipeline.rs`, and the
existing gate tests are off-limits to that task.

## Dispatch and review gates

| Milestone | Implementation owner | Scope and acceptance | Status |
| --- | --- | --- | --- |
| 0 | `terra-m0` (`/root/terra_m0`) | Move query, serving, and legacy storage code into the target crates, preserve the root facade and all existing tests, and add the shared `object_store` opener. Run the existing differential suite against PostgreSQL. | Passed independent review |
| 1a | `terra-m1a` (`/root/terra_m1a`) | `igloo-storage` owns versioned Arrow snapshots, cold Parquet publication, and the DataFusion provider. Prove continuity and reader progress during a flush. | Passed independent review |
| 1b | `terra-m1b` (`/root/terra_m1b`) | `tundra-core` owns the Arrow contracts and atomic SlateDB checkpoints. Prove recovery of offsets, window state, and DBSP metadata from a file store. | Passed independent review |
| 2 | Foundations `terra-m2` (`/root/terra_m2`), `terra-m2-kafka` (`/root/terra_m2_kafka`), `terra-m2-pipeline` (`/root/terra_m2_pipeline`), `terra-m2-circuit` (`/root/terra_m2_circuit`), Arrow decoder (`/root/terra_m1b`) | `tundra-core` owns transport, DBSP circuits, temporal corrections and view publication. Verify duplicate replay, short/long accounting, cancels, atomic amends, late quotes and fills, FX, and hierarchy rollups. | Implementation in progress |
| 3a | `terra-m3a` | `tundra-py` and `python/tundra` own the C Data Interface and Polars transforms. Verify cross-batch windows and restart hydration. | Awaits milestone 2 |
| 3b | `terra-m3b` | `igloo-server` owns runtime orchestration and PG wire and Flight SQL serving. Verify SQL results and query progress under streaming load. | Awaits milestone 2 |
| 4 | `terra-m4` | `tundra-sim` owns generation, the independent batch oracle, process-level crash recovery, and latency measurement. Verify the specified event counts, exact P&L parity, and p50/p95/p99 ingest-to-queryable latency. | Awaits milestone 3 |

Each milestone gate includes workspace check, test, strict all-target Clippy, and the milestone integration tests. Record the exact commands and results here. The review checks Arrow buffer ownership across boundaries, failure and replay behavior, and preservation of existing query semantics. Assign the root manifest and lockfile to one agent at a time.

### Milestone 0 review

- The refactor moved the working implementations into `igloo-query`, `igloo-server`, and `igloo-storage`. Cargo aliases preserve the root `igloo` API and the existing integration-test imports. The root `tests/` files are unchanged. The moved query implementation only changes the two references to the legacy Parquet registration crate.
- The storage opener uses the native `object_store` implementation. The tests exercise real writes and reads in memory and on a local file store, verify the prefixes, and construct an S3 store without opening a network connection. Live S3 access remains unverified.
- The pushdown suite fetched 5 rows from the 1,000-row fixture for `id > 995` and passed the result-equivalence and PostgreSQL semantics checks. The full test run used a PostgreSQL instance with logical WAL and both CI-pinned ADBC drivers.
- Cargo 1.100.1 reports five pre-existing unused workspace dependency declarations. The strict Clippy command exited successfully with zero Clippy diagnostics.

### Milestone 1 review

- Each storage scan captures one immutable `ArcSwap` snapshot. Closing a Parquet write precedes the swap that moves its sequence range from hot to cold. A write failure retains the hot rows. The delayed-flush test time-bounds reads and appends, and a plan captured before promotion still reads its original rows after promotion.
- The live table set publishes a complete epoch with one snapshot swap and rejects stale or incomplete updates. Individual DataFusion table scans each capture an epoch. A multi-table SQL snapshot would require query-level pinning.
- SlateDB stores offsets, Arrow IPC windows, and snapshot metadata in one value. The review found that an interrupted durable-write wait could expose a memory-only commit. Recovery reads now require durable values, and an identical retry waits for durability. The process-kill test restores a nonempty Arrow window, the metadata, and exclusive replay offsets. A focused test of a canceled commit followed by an identical retry is pending.
- Aligned uncompressed IPC input shares backing memory with decoded columns. Unaligned values require an alignment copy before Arrow decoding.

### Milestone 2 review in progress

- An offset-free watermark cannot carry a Kafka replay cursor. The Kafka protocol uses an offset-bearing progress record so a checkpoint advances both the temporal cutoff and the source cursor together. The local source can also supply explicit drain watermarks.
- The Kafka adapter, financial circuit, and runner have separate file owners. Broker-specific offset and decoding behavior stays in `kafka.rs`. The runner owns cursor validation, snapshot publication, and checkpoint acknowledgement.
- DBSP 0.334.3 resolves with Arrow schema 58.4.2. The release fails in its own operators when built without its default backend feature. The circuit uses its default backend and the native dynamic aggregate API.
- The original assignment delivered the source and fixed-point arithmetic foundations and handed off the circuit before completing it. The circuit and Arrow decoder have separate owners. The runnable pipeline gate stays open.

### Runtime / workload split (2026-12-08)

- Refactored `tundra-core` into a general-purpose compute runtime (`Workload`, `WorkloadFactory`, `WorkloadRecovery`, `WorkloadSnapshot`, `TundraPipeline`, `Source`, `KafkaSource`, `SlateCheckpointStore`) with zero financial domain coupling or `dbsp` dependency.
- Extracted Wedge's financial schemas, fixed-point accounting, DBSP execution groups, and risk rollups out of `igloodb` into the external Wedge app (`~/workspace/catalyst/wedge/engine`, implementing `WorkloadFactory` / `Workload` via `FinanceWorkloadConfig` / `FinanceCircuit`).
- Added `LiveTableSet::register_into` in `igloo-storage` and `DataFusionEngine::empty` / `register_live_tables` in `igloo-query` so IglooDB registers and serves any workload's published tables over PostgreSQL wire, Flight SQL, and MCP.
- Verified a second workload (`ws_latency` rolling WebSocket latency by exchange) running directly on `tundra-core` without runtime modifications.

### Cross-crate integration

- Preserve the existing `igloo` executable and Rust facade. Put live table storage behind a stable DataFusion `TableProvider` so PostgreSQL and Flight SQL consume the same snapshots.
- Carry Arrow record batches across ingestion, materialization, and Python boundaries. Keep stream processing on its own Tokio runtime and pass immutable published snapshots to the query runtime.
- Publish one Arrow snapshot per materialization epoch. A cold flush moves a sequence range from hot to cold in one snapshot swap. Keep the flush sequence independent from the event-time watermark so late corrections can still be committed.
- Treat `event_ts` as business time and `ingest_ts` as the time a fact became known. Define deterministic equal-time ordering and a correction policy before circuit implementation. Cancel events retract the old trade version, and an amend groups both signed legs into one logical update.
- Adopt a weighted-average cost basis for the initial P&L contract. Pin the exact arithmetic, FX conversion, valuation cutoffs, and null policy before dispatching the financial circuit. The simulator must recompute from its input log independently of the streaming operators.
- Commit source offsets, hydrated feature windows, and DBSP snapshot metadata as a durable checkpoint before acknowledging the corresponding source boundary. Verify queryable view contents after a real process restart.

### Proposed finance and Arrow contracts for milestones 1–4

Field order follows each row below. Fields are non-nullable unless marked `?`. `id` means Arrow `Utf8`. `ts` means `Timestamp(Microsecond, UTC)`, with signed Unix microseconds in Rust. `dec` means `Decimal128(38, 8)`, with a scaled `i128` in Rust. Fixed-point products and divisors use checked wide intermediates and round half to even at the specified output scale. Symbols identify a single quote currency. Quantities on executions are positive, and position quantities are signed.

| Arrow relation | Fields and types |
| --- | --- |
| `market_ticks` | `symbol:id`, `bid:dec`, `ask:dec`, `mid:dec`, `event_ts:ts`, `ingest_ts:ts` |
| `fills` | `trade_id:id`, `book_id:id`, `symbol:id`, `side:Int8`, `qty:dec`, `price:dec`, `ccy:id`, `event_ts:ts`, `ingest_ts:ts`, `weight:Int64` |
| `ref_books` | `book_id:id`, `pm_id:id`, `strategy:id`, `desk:id`, `event_ts:ts`, `ingest_ts:ts`, `weight:Int64` |
| `ref_fx` | `ccy:id`, `base_ccy:id`, `rate:dec`, `event_ts:ts`, `ingest_ts:ts`, `weight:Int64` |
| `ref_limits` | `limit_id:id`, `level:Int8`, `book_id:id?`, `pm_id:id?`, `strategy:id?`, `desk:id`, `base_ccy:id`, `max_gross:dec?`, `max_abs_net:dec?`, `max_drawdown:dec?`, `event_ts:ts`, `ingest_ts:ts`, `weight:Int64` |
| `live_positions` | `book_id:id`, `symbol:id`, `ccy:id`, `base_ccy:id`, `net_qty:dec`, `vwap_cost:dec?`, `realized_pnl:dec`, `unrealized_pnl:dec?`, `mark_price:dec?`, `realized_pnl_base:dec?`, `unrealized_pnl_base:dec?`, `gross_exposure:dec?`, `net_exposure:dec?`, `event_ts:ts`, `ingest_ts:ts` |
| `book_pnl_rollup` | `level:Int8`, `book_id:id?`, `pm_id:id?`, `strategy:id?`, `desk:id`, `base_ccy:id`, `realized_pnl:dec?`, `unrealized_pnl:dec?`, `gross_exposure:dec?`, `net_exposure:dec?`, `drawdown:dec?`, `event_ts:ts`, `ingest_ts:ts` |
| `limit_breaches` | `limit_id:id`, `metric:Int8`, `level:Int8`, `book_id:id?`, `pm_id:id?`, `strategy:id?`, `desk:id`, `base_ccy:id`, `observed:dec`, `threshold:dec`, `event_ts:ts`, `ingest_ts:ts` |

Trade side is `+1` for buy and `-1` for sell. Weights are `+1` for insertion and `-1` for retraction. Preserve source topic, partition, and offset outside the Arrow payload. Apply each amend as one source message containing the full old and new records, with the same trade ID. Use the old business fields and event time for matching the retraction. Preserve the correction's ingest time for visibility. Source partition and offset establish replay identity. They also break equal-timestamp ties after the appropriate business keys and `ingest_ts` have been applied.

The oracle evaluates each selected `(event cutoff, ingest cutoff)` against the full source prefix. Apply visible corrections, then order active trades per position by `(event_ts, trade_id)`. Quotes, FX, hierarchy, and limits use the most recent visible version effective at or before the valuation or realization time. Equality is eligible. A delayed fill or reference correction inside a published interval recalculates affected values and may retract a breach. Advance a watermark monotonically from source progress, and use an explicit drain watermark for finite simulator datasets.

For weighted-average accounting, maintain signed quantity, open cost on the absolute quantity, and realized profit. Increases in the same direction add execution notional to open cost. A close allocates open cost in proportion to the quantity closed, releasing all remaining cost when the position closes. Realized profit is the difference between execution notional and allocated cost, with sign reversed for shorts. Round the total execution notional, closing execution notional, and proportional cost allocation separately to eight places using half-even rounding. On a flip, the opening notional is the rounded total minus the rounded closing notional. This conserves trade notional across the close and the new position. Round the reported unit cost at output. The reporting currency is configurable, with USD used by the simulator. Convert realized profit at the closing trade's FX rate and convert unrealized profit and marked exposure at the valuation cutoff. Base-to-base FX is one. An unpriced open position or missing FX yields null for the affected measure. Propagate null into any rollup measure with an unvalued constituent. A flat position has zero exposure and can retain realized profit. Gross exposure sums absolute position notionals and net exposure sums signed notionals. Use hierarchical keys so repeated strategy or PM IDs in different desks remain distinct.

Rollup levels `0..=3` represent book, PM, strategy, and desk. Use null for descendants omitted at each level. Limit metric codes `0..=2` represent gross, absolute net, and drawdown. A breach requires a known measure strictly greater than its active threshold. For the initial wedge, use a UTC session day and calculate drawdown from the corrected intraday peak of reporting-currency total P&L, anchored at zero at the session start. Institutional venue calendars and prior-session opening inventory require an explicit later contract.

An independent batch fixture should buy 10 at 100, buy 10 at 120, sell 5 at 130, then sell 20 at 90. At a mark of 80 and unit FX it should produce quantity `-5`, cost `90`, realized P&L `-200`, unrealized P&L `50`, gross exposure `400`, and net exposure `-400`. Amending the second buy to 140 produces realized P&L `-400`. Canceling the first buy from the original sequence produces quantity `-15`, realized P&L `-100`, and unrealized P&L `150`. Compare all rows by key, including all decimal values and nulls, after every selected prefix and after process recovery. Include fixtures that force a quote or FX rate beyond the cutoff to be excluded, a rate exactly at the cutoff to apply, and a late event to revise an already published result.

### Dependency review

- DataFusion 54.2 and IglooDB use `object_store` 0.13.2. SlateDB 0.18.1 uses 0.14.2 and re-exports that crate. Keep the URL and prefix semantics aligned while keeping the two Rust trait versions at their package boundaries.
- `dbsp` 0.334.3 declares Rust 1.93.1 and is a candidate for retaining the workspace Rust 1.95 minimum. Its Feldera dependencies declare Rust 1.93.1 and use Arrow schema 58. The latest DBSP release checked, 0.394.0, declares Rust 1.96.1. Verify the resolved graph before adopting the candidate.
- `arrow-pyarrow` 58.4.2 uses the workspace Arrow line and PyO3 0.28. Use the corresponding C Data Interface methods for record batches.

## Verification record

| Check | Result |
| --- | --- |
| `git status --short --branch` | Clean at the baseline revision |
| `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 cargo +stable check --workspace --locked` | Passed on the baseline in 2m48s |
| `bash scripts/ci-integration-preflight.sh` | Passed with logical WAL, seeded PostgreSQL fixture, and both CI-pinned ADBC drivers |
| `cargo +stable fmt --all -- --check` | Milestone 0 passed |
| `cargo +stable check --locked --workspace` | Milestone 0 passed |
| `cargo +stable test --locked --workspace -- --nocapture` | Milestone 0 passed 253 tests with zero failed, ignored, or reported runtime skips |
| `cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings` | Milestone 0 passed |
| `cargo +stable test --locked --test pushdown -- --nocapture` | Milestone 0 passed all five tests against PostgreSQL |
| `cargo +stable fmt --all -- --check` and `cargo +stable check --locked --workspace` | Milestone 1 passed |
| `cargo +stable --config /tmp/igloo-tundra-test-profile.toml test --locked --workspace -- --nocapture` | Milestone 1 passed 263 tests with zero failed or ignored. The local profile strips generated test binaries to fit the Cloud disk. |
| `cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings` | Milestone 1 passed |
| `cargo +stable --config /tmp/igloo-tundra-test-profile.toml test --locked -p igloo-storage --test hot_cold_continuity` | Milestone 1 passed all five integration tests |
| `cargo +stable --config /tmp/igloo-tundra-test-profile.toml test --locked -p tundra-core --test contracts file_checkpoint_survives_process_kill -- --exact` | Milestone 1 passed the process-kill checkpoint test |
| Tundra differential, crash recovery, and throughput | Awaiting implementation |
