# Release verification

Validate the exact commit you intend to release. The [Rust workflow] is the source
of truth for CI jobs and the [workspace manifest] declares the minimum supported
Rust version (MSRV), currently **1.95**. A successful build or a green service-free
test run does not certify an external connector.

## Service-free checks

From the repository root, with Rust 1.95 or newer, rustfmt, Clippy, and cargo-deny
installed, run:

```sh
git rev-parse HEAD
rustc --version
cargo --version
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --locked
cargo build --locked
cargo deny check
(
  unset IGLOO_TEST_POSTGRES_URI IGLOO_TEST_ADBC_SQLITE_DRIVER IGLOO_TEST_ADBC_POSTGRES_DRIVER
  cargo test --workspace --locked
)
./target/debug/igloo query --demo --sql 'SELECT event, count(*) AS total FROM sample_events GROUP BY event'
```

The unset variables keep a developer's existing fixture configuration out of the
service-free test process. Some integration test binaries still appear in
Cargo's output, but fixture-gated test bodies can return early. Report this run
as **service-free**, not as a full integration pass. CI also checks Arrow and
DataFusion dependency majors; consult its build log separately. The coverage
job is informational.

When the default toolchain is not the declared minimum, verify the exact MSRV
separately with Rustup (replace 1.95 if the manifest changes):

```sh
rustup toolchain install 1.95
cargo +1.95 check --workspace --all-targets --locked
```

## Live PostgreSQL and ADBC checks

This example mirrors the Linux x86_64 integration job: disposable PostgreSQL
15, logical WAL, and SQLite and PostgreSQL ADBC 1.7.0 native libraries from the
Python wheels. It requires Docker and Python 3.12 with virtual environments.
Never point this suite at a production database: the tests create tables,
databases, and logical-replication objects. Credentials below apply only to the
temporary, loopback-bound fixture. Run the whole block from the repository root:

```sh
(
  set -eu
  fixture_dir="$(mktemp -d)"
  container=''
  cleanup() {
    if [ -n "$container" ]; then docker rm -f "$container" >/dev/null || :; fi
    rm -rf "$fixture_dir"
  }
  trap cleanup EXIT

  container="$(docker run --rm -d -p 127.0.0.1::5432 \
    -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=igloo_test \
    postgres:15 -c wal_level=logical)"
  port="$(docker port "$container" 5432/tcp | sed -n 's/^127\.0\.0\.1://p')"
  test -n "$port"
  export IGLOO_TEST_POSTGRES_URI="postgres://postgres:postgres@127.0.0.1:$port/igloo_test"
  # Probe TCP, not the temporary Unix-socket server used during image startup.
  attempts=0
  until docker exec "$container" pg_isready -h 127.0.0.1 -U postgres -d igloo_test >/dev/null; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ]; then echo 'PostgreSQL did not become ready' >&2; exit 1; fi
    sleep 1
  done
  pg() {
    docker exec -i -e PGPASSWORD=postgres "$container" psql \
      -h 127.0.0.1 -U postgres -d igloo_test -v ON_ERROR_STOP=1 "$@"
  }
  test "$(pg -Atc 'SHOW wal_level')" = logical
  pg < scripts/seed_test_db.sql

  python3.12 -m venv "$fixture_dir/drivers"
  py="$fixture_dir/drivers/bin/python"
  "$py" -m pip install adbc-driver-sqlite==1.7.0 adbc-driver-postgresql==1.7.0
  IGLOO_TEST_ADBC_SQLITE_DRIVER="$("$py" -c 'from pathlib import Path; import adbc_driver_sqlite as d; print(Path(d.__file__).parent / "libadbc_driver_sqlite.so")')"
  IGLOO_TEST_ADBC_POSTGRES_DRIVER="$("$py" -c 'from pathlib import Path; import adbc_driver_postgresql as d; print(Path(d.__file__).parent / "libadbc_driver_postgresql.so")')"
  export IGLOO_TEST_ADBC_SQLITE_DRIVER IGLOO_TEST_ADBC_POSTGRES_DRIVER
  test -f "$IGLOO_TEST_ADBC_SQLITE_DRIVER"
  test -f "$IGLOO_TEST_ADBC_POSTGRES_DRIVER"

  cargo test --workspace --locked -- --nocapture --test-threads=2
)
```

Fixture setup errors or a skip of a required fixture-gated test invalidate
a full-pass claim. Record the commit, OS/architecture, Rust version, PostgreSQL
and ADBC versions, the commands run, and any failed or skipped suites. Redact
credentials and full connection strings from shared logs. Compare the report
with the integration job for that same commit before marking a candidate ready.
Use the [connector guide] for existing coverage and [CDC guide] for replication
scope; neither the fixtures nor a successful run certify untested platforms,
drivers, or strict source freshness.

[Rust workflow]: ../.github/workflows/rust.yml
[workspace manifest]: ../Cargo.toml
[connector guide]: CONNECTORS.md
[CDC guide]: CDC.md
