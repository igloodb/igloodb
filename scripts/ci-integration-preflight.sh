#!/usr/bin/env bash
# Fail closed for jobs claiming live PostgreSQL and ADBC coverage.
set -euo pipefail

fail() {
    printf 'Integration prerequisites not met: %s\n' "$1" >&2
    exit 1
}

verify_named_driver() {
    # Python 3.11+ provides a TOML parser for dbc's platform-specific manifests.
    python3 - "$1" 2>/dev/null <<'PY'
import os
import platform
import sys
import tomllib
from pathlib import Path

name = sys.argv[1]
system = platform.system().lower()
machine = platform.machine().lower()
arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(machine, machine)
directories = [Path(p) for p in os.environ.get("ADBC_DRIVER_PATH", "").split(os.pathsep) if p]
if system == "darwin":
    system = "macos"
    directories += [Path.home() / "Library/Application Support/ADBC/Drivers",
                    Path("/Library/Application Support/ADBC/Drivers")]
else:
    config_home = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    directories += [config_home / "adbc/drivers", Path("/etc/adbc/drivers")]

for directory in directories:
    try:
        manifest = tomllib.loads((directory / f"{name}.toml").read_text(encoding="utf-8"))
        driver = manifest["Driver"]
        shared = driver["shared"]
        if isinstance(shared, dict):
            shared = shared[f"{system}_{arch}"]
        library = Path(shared)
        if (manifest.get("manifest_version", 1) == 1
                and isinstance(driver.get("entrypoint", ""), str)
                and library.is_absolute() and library.is_file()):
            with library.open("rb") as stream:
                if stream.read(1):
                    sys.exit(0)
    except (OSError, ValueError, KeyError, TypeError):
        continue
sys.exit(1)
PY
}

verify_driver() {
    local variable=$1 driver=${!1:-}
    if [[ $driver = /* ]]; then
        [[ -f $driver && -r $driver && -s $driver ]] ||
            fail "$variable must point to a nonempty, readable driver library"
    else
        [[ $driver =~ ^[a-zA-Z0-9_-]+$ ]] && verify_named_driver "$driver" ||
            fail "$variable must name a driver manifest with a nonempty, readable library for this platform"
    fi
}

[[ -n ${IGLOO_TEST_POSTGRES_URI:-} ]] || fail "IGLOO_TEST_POSTGRES_URI is missing"
verify_driver IGLOO_TEST_ADBC_SQLITE_DRIVER
verify_driver IGLOO_TEST_ADBC_POSTGRES_DRIVER
drivers='SQLite ADBC, PostgreSQL ADBC'
if [[ ${IGLOO_TEST_ADBC_DUCKDB_DRIVER+x} ]]; then
    verify_driver IGLOO_TEST_ADBC_DUCKDB_DRIVER
    drivers+=', DuckDB ADBC'
fi

# Do not print the connection string or forward potentially sensitive driver or
# server diagnostics. The live suites still verify the actual driver loads.
if ! result=$(PGCONNECT_TIMEOUT=5 \
    psql -XAtq --no-password -v ON_ERROR_STOP=1 --dbname="$IGLOO_TEST_POSTGRES_URI" 2>/dev/null <<'SQL'
SELECT current_setting('wal_level');
SELECT array_agg(asset || ':' || name ORDER BY asset COLLATE "C") =
       ARRAY['BTC:Bitcoin', 'ETH:Ethereum', 'SOL:Solana']
FROM public.crypto_assets;
SQL
); then
    fail "could not query the disposable PostgreSQL service and seeded crypto_assets fixture"
fi

[[ ${result%%$'\n'*} == logical ]] || fail "PostgreSQL wal_level must be logical"
[[ ${result#*$'\n'} == t ]] || fail "crypto_assets fixture does not match scripts/seed_test_db.sql"

printf 'Live integration prerequisites verified: PostgreSQL (logical WAL and seeded fixture), %s.\n' "$drivers"
