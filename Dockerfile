# Use specific Rust version with build dependencies
FROM rust:1.95-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
RUN cargo build --release --locked

FROM debian:bookworm-slim AS adbc-drivers
# Space-separated dbc registry names or name=version pins.
ARG IGLOO_ADBC_DRIVERS=""
SHELL ["/bin/bash", "-e", "-c"]
COPY scripts/install-adbc-drivers.sh /tmp/install-adbc-drivers.sh
RUN read -r -a drivers <<< "$IGLOO_ADBC_DRIVERS"; \
    mkdir -p /etc/adbc/drivers; \
    if (( ${#drivers[@]} )); then \
        apt-get update; \
        apt-get install -y --no-install-recommends ca-certificates curl; \
        DBC_BIN_DIR=/tmp/dbc-bin DBC_INSTALL_LEVEL=system bash /tmp/install-adbc-drivers.sh "${drivers[@]}"; \
    fi

# Create minimal runtime image
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Only copy what's needed
COPY --from=builder /app/target/release/igloo /app/igloo
# dbc manifests reference their shared libraries by absolute path.
COPY --from=adbc-drivers /etc/adbc/drivers /etc/adbc/drivers
COPY dummy_iceberg_cdc ./dummy_iceberg_cdc

CMD ["/app/igloo", "serve"]
