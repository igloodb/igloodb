#!/usr/bin/env bash
# Fail closed for jobs claiming live PostgreSQL and ADBC coverage.
set -euo pipefail

fail() {
    printf 'Integration prerequisites not met: %s\n' "$1" >&2
    exit 1
}

[[ -n ${IGLOO_TEST_POSTGRES_URI:-} ]] || fail "IGLOO_TEST_POSTGRES_URI is missing"
for variable in IGLOO_TEST_ADBC_SQLITE_DRIVER IGLOO_TEST_ADBC_POSTGRES_DRIVER; do
    file=${!variable:-}
    [[ -f $file && -r $file && -s $file ]] || fail "$variable must point to a nonempty, readable driver library"
done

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

printf '%s\n' 'Live integration prerequisites verified: PostgreSQL (logical WAL and seeded fixture), SQLite ADBC, PostgreSQL ADBC.'
