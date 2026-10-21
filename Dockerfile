# Dockerfile for Shadow Fork Orchestrator
#
# Build: docker build -t shadow-orchestrator:latest .
# Run:   docker run -p 8080:8080 -e SOURCE_DATADIR=/data/testnet3 shadow-orchestrator:latest
#
# Dogecoin binaries are embedded from the companion image.

# =============================================================================
# Stage 0: Source for Dogecoin binaries
# =============================================================================
ARG DOGECOIN_IMAGE=vladogeos/dogecoin:latest-shadowfork
FROM ${DOGECOIN_IMAGE} AS dogecoin
ARG DOGECOIN_IMAGE

RUN set -eu; \
    mkdir -p /tmp/out; \
    if [ -x /usr/local/bin/dogecoind ]; then cp /usr/local/bin/dogecoind /tmp/out/dogecoind; \
    elif [ -x /opt/dogecoin/bin/dogecoind ]; then cp /opt/dogecoin/bin/dogecoind /tmp/out/dogecoind; \
    else echo "dogecoind not found in ${DOGECOIN_IMAGE}" >&2; exit 1; fi; \
    if [ -x /usr/local/bin/dogecoin-cli ]; then cp /usr/local/bin/dogecoin-cli /tmp/out/dogecoin-cli; \
    elif [ -x /opt/dogecoin/bin/dogecoin-cli ]; then cp /opt/dogecoin/bin/dogecoin-cli /tmp/out/dogecoin-cli; \
    else echo "dogecoin-cli not found in ${DOGECOIN_IMAGE}" >&2; exit 1; fi

# =============================================================================
# Stage 1: Build orchestrator binary
# =============================================================================
FROM rust:1.85-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge 20250419~deb12u2 \
    && rm -rf /var/lib/apt/lists/*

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
ARG KUBECTL_VERSION=v1.30.13
ARG TARGETARCH=amd64

# Install runtime dependencies (includes libs for embedded dogecoind)
RUN apt-get update && apt-get install -y --no-install-recommends \
    awscli \
    bash \
    ca-certificates \
    curl \
    jq \
    libssl3 \
    libevent-2.1-7 \
    libevent-core-2.1-7 \
    libevent-pthreads-2.1-7 \
    libboost-system1.74.0 \
    libboost-filesystem1.74.0 \
    libboost-chrono1.74.0 \
    libboost-thread1.74.0 \
    libboost-program-options1.74.0 \
    libboost-atomic1.74.0 \
    libboost-container1.74.0 \
    libboost-date-time1.74.0 \
    libdb5.3++ \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge 20250419~deb12u2 \
    && curl -fsSLO "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
    && curl -fsSLO "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256" \
    && echo "$(cat kubectl.sha256)  kubectl" | sha256sum -c - \
    && install -m 0755 kubectl /usr/local/bin/kubectl \
    && rm -f kubectl kubectl.sha256 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -r -m -d /home/orchestrator orchestrator

# Create directories
RUN mkdir -p /data/instances /opt/dogecoin/bin /opt/shadow-orchestrator/scripts \
    && chown -R orchestrator:orchestrator /data

# Copy orchestrator binary from builder
COPY --from=builder /build/target/release/shadow-orchestrator /usr/local/bin/

# Copy prepared-volume control-plane scripts
COPY scripts/ /opt/shadow-orchestrator/scripts/
RUN find /opt/shadow-orchestrator/scripts -type f -name '*.sh' -exec sed -i 's/\r$//' {} + \
    && chmod +x /opt/shadow-orchestrator/scripts/*.sh

# Copy Dogecoin binaries from dogecoin image
COPY --from=dogecoin /tmp/out/dogecoind /opt/dogecoin/bin/dogecoind
COPY --from=dogecoin /tmp/out/dogecoin-cli /opt/dogecoin/bin/dogecoin-cli

# Default environment
ENV SOURCE_DATADIR=/data/testnet3
ENV INSTANCE_BASE_DIR=/data/instances
ENV TESTNET_RPC_HOST=testnet-node
ENV TESTNET_RPC_PORT=44555
ENV TESTNET_RPC_USER=shadowfork
ENV LISTEN_ADDR=0.0.0.0:8080
ENV RUST_LOG=info
ENV PREPARED_VOLUME_PROVISIONER=/opt/shadow-orchestrator/scripts/prepared_volume_instance.sh

# Dogecoind binaries are embedded at /opt/dogecoin/bin
ENV PATH="/opt/dogecoin/bin:${PATH}"

EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -sf http://127.0.0.1:8080/health || exit 1

USER orchestrator
WORKDIR /home/orchestrator

ENTRYPOINT ["shadow-orchestrator"]
