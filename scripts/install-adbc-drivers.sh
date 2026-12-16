#!/usr/bin/env bash
set -euo pipefail

dbc_version=0.3.1
install_level=${DBC_INSTALL_LEVEL:-user}
case "$install_level" in
    user|system) ;;
    *) printf 'DBC_INSTALL_LEVEL must be user or system\n' >&2; exit 1 ;;
esac

if (( $# == 0 )); then
    set -- postgresql sqlite duckdb
fi

drivers=()
driver_spec_pattern='^[a-zA-Z0-9][a-zA-Z0-9_-]*(=v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9a-zA-Z.-]+)?(\+[0-9a-zA-Z.-]+)?)?$'
for driver in "$@"; do
    if [[ ! $driver =~ $driver_spec_pattern ]]; then
        printf 'ADBC driver must be a registry name or name=version\n' >&2
        exit 1
    fi
    case "$driver" in
        postgresql|sqlite) drivers+=("$driver=1.13.0") ;;
        duckdb) drivers+=("duckdb=2.0.1") ;;
        *) drivers+=("$driver") ;;
    esac
done

repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
bin_dir=${DBC_BIN_DIR:-$repo_dir/target/dbc/bin}
mkdir -p -- "$bin_dir"
bin_dir=$(cd -- "$bin_dir" && pwd -P)
dbc=$bin_dir/dbc

# Keep downloaded archives out of the installation directories.
temp_dir=$(mktemp -d "${TMPDIR:-/tmp}/igloo-adbc.XXXXXXXX")
trap 'rm -rf -- "$temp_dir"' EXIT
export TMPDIR="$temp_dir"

if [[ ! -x $dbc || $("$dbc" --version 2>/dev/null) != "v$dbc_version" ]]; then
    curl --fail --silent --show-error --location \
        https://dbc.columnar.tech/install.sh --output "$temp_dir/install.sh"
    DBC_INSTALL_DIR= DBC_UNMANAGED_INSTALL="$bin_dir" \
        sh "$temp_dir/install.sh" --version "$dbc_version"
    if [[ $("$dbc" --version) != "v$dbc_version" ]]; then
        printf 'Expected dbc v%s in %s\n' "$dbc_version" "$bin_dir" >&2
        exit 1
    fi
fi

for driver in "${drivers[@]}"; do
    "$dbc" install --level "$install_level" "$driver"
done
