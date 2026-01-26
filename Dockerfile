# Dockerfile for Shadow Fork Orchestrator
#
# Build: docker build -t shadow-orchestrator:latest .
# Run:   docker run -p 8080:8080 -e SOURCE_DATADIR=/data/testnet3 shadow-orchestrator:latest
#
# Note: Requires dogecoind and dogecoin-cli binaries accessible at runtime.
#       Mount from host or use the companion testnet-node container.

# =============================================================================
# Stage 1: Build orchestrator binary
# =============================================================================
FROM rust:1.75-bookworm AS builder

WORKDIR /build

# Copy manifests first for dependency caching
COPY Cargo.toml Cargo.lock ./

# Create dummy src to build dependencies
RUN mkdir src && echo "fn main() {}" > src/main.rs
RUN cargo build --release && rm -rf src

# Copy actual source and rebuild
COPY src ./src
RUN touch src/main.rs && cargo build --release

# =============================================================================
# Stage 2: Runtime image
# =============================================================================
FROM debian:bookworm-slim AS runtime

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -r -m -d /home/orchestrator orchestrator

# Create directories
RUN mkdir -p /data/instances /opt/dogecoin/bin \
    && chown -R orchestrator:orchestrator /data

# Copy binary from builder
COPY --from=builder /build/target/release/shadow-orchestrator /usr/local/bin/

# Default environment
ENV SOURCE_DATADIR=/data/testnet3
ENV INSTANCE_BASE_DIR=/data/instances
ENV TESTNET_RPC_HOST=testnet-node
ENV TESTNET_RPC_PORT=44555
ENV TESTNET_RPC_USER=shadowfork
ENV LISTEN_ADDR=0.0.0.0:8080
ENV RUST_LOG=info

# Dogecoind binaries should be mounted at /opt/dogecoin/bin or available in PATH
ENV PATH="/opt/dogecoin/bin:${PATH}"

EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -sf http://127.0.0.1:8080/health || exit 1

USER orchestrator
WORKDIR /home/orchestrator

ENTRYPOINT ["shadow-orchestrator"]
