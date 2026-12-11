# Build from this checkout alone; no companion image or monorepo is needed.
# docker build -t shadow-orchestrator:local .
# docker build --target dogecoin-runtime -t dogecoin-shadow:local .
# Digest updates are proposed weekly by Dependabot. Rebuild with --pull
# --no-cache to refresh Debian security/LTS packages even if the digest is unchanged.
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS dogecoin-build
ARG DOGECOIN_REF=2bb3559b14be42ddc03dbd0e5e12b8600a6b3e17
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    ca-certificates git build-essential automake autoconf libtool pkg-config \
    libssl-dev libevent-dev libboost-system-dev libboost-filesystem-dev \
    libboost-chrono-dev libboost-thread-dev libboost-program-options-dev \
    libdb++-dev libminiupnpc-dev libzmq3-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build/dogecoin
RUN git init && git remote add origin https://github.com/DogeOS69/dogecoin.git \
    && git fetch --depth 1 origin "$DOGECOIN_REF" && git checkout --detach FETCH_HEAD \
    && ./autogen.sh \
    && ./configure --enable-shadowfork --with-incompatible-bdb --without-gui \
         --disable-tests --disable-bench --disable-man \
    && make -j8 -C src dogecoind dogecoin-cli \
    && mkdir /out && cp src/dogecoind src/dogecoin-cli /out/ \
    && strip /out/dogecoind /out/dogecoin-cli
RUN set -eu; caps="$(/out/dogecoind -version | sed -n 's/^Shadow fork capabilities: //p')"; \
    for token in shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-cut-tip-v1 shadowfork-snapshot-v3; do \
      case " $caps " in *" $token "*) ;; *) echo "Missing capability: $token" >&2; exit 1 ;; esac; \
    done; mkdir /licenses; cp COPYING /licenses/COPYING

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime-base
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    bash ca-certificates libssl3 libevent-2.1-7 libevent-pthreads-2.1-7 \
    libboost-filesystem1.74.0 libboost-chrono1.74.0 \
    libboost-thread1.74.0 libboost-program-options1.74.0 libdb5.3++ \
    libminiupnpc17 libzmq5 \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd -g 1000 dogecoin && useradd -u 1000 -g 1000 -m -d /var/lib/dogecoin dogecoin \
    && mkdir /data && chown 1000:1000 /data

# Keep dogecoin-cli for operator commands and integration source-chain setup;
# the orchestrator itself uses authenticated HTTP JSON-RPC.
# Shared node image for a canonical testnet source and prepared-volume runtimes.
FROM runtime-base AS dogecoin-runtime
COPY --from=dogecoin-build /out/ /usr/local/bin/
COPY --from=dogecoin-build /licenses/ /usr/share/licenses/dogecoin/
RUN dogecoind -version && dogecoin-cli -version
USER 1000:1000
WORKDIR /data
CMD ["dogecoind", "-datadir=/data", "-printtoconsole"]

FROM rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS builder
# This dependency also ensures the two CPU-heavy builds run sequentially.
COPY --from=dogecoin-build /out/ /opt/dogecoin/bin/
ENV CARGO_BUILD_JOBS=8
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
    && cargo build --release --locked && rm -rf src
COPY src ./src
RUN touch src/main.rs && cargo build --release --locked

# AWS CLI has its own maintained Python runtime; do not install Debian awscli
# and its older system Python/SQLite/XML dependency graph into the final image.
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS awscli-build
ARG AWSCLI_VERSION=2.43.7
ARG AWSCLI_SHA256=392c068dbe744158b8d78b799d45ce2cab314718a59c52ca87f1a023351260c7
ARG TARGETARCH=amd64
RUN test "$TARGETARCH" = amd64 \
    && apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
       ca-certificates curl unzip gnupg \
    && rm -rf /var/lib/apt/lists/*
# AWS CLI Team fingerprint FB5DB77FD5C118B80511ADA8A6310ACC4672475C,
# obtained from AWS's official CLI installation guide; reviewed in this checkout.
COPY security/aws-cli.asc /tmp/aws-cli.asc
RUN gpg --dearmor --output /tmp/aws-cli.gpg /tmp/aws-cli.asc \
    && curl -fsSLo /tmp/aws.zip "https://awscli.amazonaws.com/awscli-exe-linux-x86_64-${AWSCLI_VERSION}.zip" \
    && curl -fsSLo /tmp/aws.zip.sig "https://awscli.amazonaws.com/awscli-exe-linux-x86_64-${AWSCLI_VERSION}.zip.sig" \
    && gpgv --keyring /tmp/aws-cli.gpg /tmp/aws.zip.sig /tmp/aws.zip \
    && echo "${AWSCLI_SHA256}  /tmp/aws.zip" | sha256sum -c - \
    && unzip -q /tmp/aws.zip -d /tmp \
    && /tmp/aws/install --install-dir /opt/aws-cli --bin-dir /out/bin \
    && cp /tmp/aws/THIRD_PARTY_LICENSES /opt/aws-cli/THIRD_PARTY_LICENSES \
    && /opt/aws-cli/v2/current/bin/aws --version

FROM runtime-base AS runtime
ARG KUBECTL_VERSION=v1.37.4
ARG TARGETARCH=amd64
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends jq curl \
    && curl -fsSLo /tmp/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
    && curl -fsSLo /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256" \
    && cd /tmp && echo "$(cat kubectl.sha256)  kubectl" | sha256sum -c - \
    && install -m 0755 kubectl /usr/local/bin/kubectl \
    && rm -f /tmp/kubectl /tmp/kubectl.sha256 && rm -rf /var/lib/apt/lists/*
COPY --from=awscli-build /opt/aws-cli/ /opt/aws-cli/
RUN ln -s /opt/aws-cli/v2/current/bin/aws /usr/local/bin/aws
ENV AWS_PAGER="" AWS_CLI_AUTO_PROMPT=off AWS_DEFAULT_OUTPUT=json
COPY --from=builder /build/target/release/shadow-orchestrator /usr/local/bin/
COPY LICENSE /usr/share/licenses/shadow-orchestrator/LICENSE
COPY --from=dogecoin-build /licenses/ /usr/share/licenses/dogecoin/
COPY --from=dogecoin-build /out/ /opt/dogecoin/bin/
COPY scripts/ /opt/shadow-orchestrator/scripts/
RUN mkdir -p /data/instances && chown 1000:1000 /data/instances \
    && chmod +x /opt/shadow-orchestrator/scripts/*.sh \
    && /opt/dogecoin/bin/dogecoind -version && /opt/dogecoin/bin/dogecoin-cli -version
ENV SOURCE_DATADIR=/source/testnet3 INSTANCE_BASE_DIR=/data/instances \
    TESTNET_RPC_HOST=testnet-node TESTNET_RPC_PORT=44555 TESTNET_RPC_USER=shadowfork \
    LISTEN_ADDR=0.0.0.0:8080 MAX_INSTANCES=1 WARM_POOL_SIZE=0 \
    PREPARED_VOLUME_PROVISIONER=/opt/shadow-orchestrator/scripts/prepared_volume_instance.sh \
    PATH="/opt/dogecoin/bin:${PATH}"
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -sf http://127.0.0.1:8080/health || exit 1
USER 1000:1000
WORKDIR /var/lib/dogecoin
ENTRYPOINT ["shadow-orchestrator"]
