# syntax=docker/dockerfile:1
# Build stage
FROM rust:1.90-bookworm AS builder

# Install build dependencies for RocksDB
RUN apt-get update && apt-get install -y \
    clang \
    libclang-dev \
    cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# cargo-auditable embeds the binary's crate list in a .dep-v0 section (#2198),
# so a scanner pointed at the image finds every crate in the engine, not only
# Debian's packages. Same version as ops/packaging/build-portable.sh; change
# both together. Its own layer, so it is cached across source changes.
ARG CARGO_AUDITABLE_VERSION=0.7.8
RUN cargo install cargo-auditable --locked --version "${CARGO_AUDITABLE_VERSION}"

# Copy all workspace source files
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
COPY benches ./benches
COPY examples ./examples
# `[[test]]` entries in the root Cargo.toml name files under tests/, and cargo
# refuses to parse the manifest when a declared target is missing -- before it
# compiles anything. Copying the whole directory rather than the two files
# #2432 added, because the next `[[test]]` would break the image again (#2478).
COPY tests ./tests

# Build the application — cache mounts keep the Cargo registry and build
# artifacts across rebuilds so only changed crates recompile (~2 min vs ~15 min).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    cargo auditable build --release && \
    objdump -h target/release/samyama | grep -q '\.dep-v0' && \
    cp target/release/samyama /samyama-bin

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libstdc++6 \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy the binary from builder (extracted outside the cache-mounted target dir)
COPY --from=builder /samyama-bin /usr/local/bin/samyama

# Create data directory for persistence
RUN mkdir -p /data

# Expose RESP protocol port
EXPOSE 6379
# Expose Web Visualizer port
EXPOSE 8080

# Set environment variables
ENV RUST_LOG=info

# Healthcheck from the binary itself (#2202): no shell, no curl. Unlike
# `curl -sf`, it counts a 401 from a server with --auth-file as up, and a
# server degraded by a failed write as down. Set SAMYAMA_HEALTHCHECK_TOKEN to
# have it read the status through authentication.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["samyama", "healthcheck"]

# Run the server, binding to 0.0.0.0 so it's reachable from outside the container
CMD ["samyama", "--host", "0.0.0.0"]
