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

# The data directory, created here because the runtime image has no shell to
# create it with, and copied across owned by the user the server runs as.
RUN mkdir -p /data-dir

# Runtime stage (#2202): distroless `cc`, the same Debian 12 the binary was
# built on, so its glibc, libgcc and libstdc++ (RocksDB is C++) are the ones it
# linked against. No shell, no apt, no curl: nothing in the image but the
# libraries the binary loads, CA certificates and time zones. `nonroot` is
# UID/GID 65532; the numeric USER below is what lets Kubernetes verify
# `runAsNonRoot: true` without resolving a name.
FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=builder /samyama-bin /usr/local/bin/samyama
COPY --from=builder --chown=65532:65532 /data-dir /data

USER 65532:65532

# The working directory is the data directory: anything the server writes
# relative to where it runs lands on the one writable path, so the image also
# runs with `--read-only` and a volume on /data.
WORKDIR /data

# Expose RESP protocol port
EXPOSE 6379
# Expose Web Visualizer port
EXPOSE 8080

# Set environment variables
ENV RUST_LOG=info

# Let the hosted Insight at graph.samyama.cloud call this server from the
# user's browser, so a plain `docker run` connects without extra flags
# (samyama-insight#546). Only our own origin, not every site: the binary's
# default stays empty (#1328). `--cors-origin` adds to this list; to turn it
# off, run with `-e SAMYAMA_CORS_ORIGINS=` (empty).
ENV SAMYAMA_CORS_ORIGINS=https://graph.samyama.cloud

# Healthcheck from the binary itself (#2202): no shell, no curl. Unlike
# `curl -sf`, it counts a 401 from a server with --auth-file as up, and a
# server degraded by a failed write as down. Set SAMYAMA_HEALTHCHECK_TOKEN to
# have it read the status through authentication.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["/usr/local/bin/samyama", "healthcheck"]

# Bind to 0.0.0.0 so it is reachable from outside the container, and persist to
# /data. Without --data-path the server wrote to ./samyama_data under /app, and
# a volume mounted on /data -- the directory the image created for it -- kept
# nothing across a restart.
CMD ["/usr/local/bin/samyama", "--host", "0.0.0.0", "--data-path", "/data"]
