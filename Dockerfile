# Use specific Rust version with build dependencies
FROM rust:1.95-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
RUN cargo build --release --locked

# Create minimal runtime image
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Only copy what's needed
COPY --from=builder /app/target/release/igloo /app/igloo
COPY dummy_iceberg_cdc ./dummy_iceberg_cdc

CMD ["/app/igloo", "serve"]
