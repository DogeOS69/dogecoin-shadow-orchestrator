ARG DOGECOIN_IMAGE=docker.io/dogeos69/dogecoin:1.14.9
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

FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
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
    && rm -rf /var/lib/apt/lists/*

COPY --from=dogecoin /tmp/out/dogecoind /usr/local/bin/dogecoind
COPY --from=dogecoin /tmp/out/dogecoin-cli /usr/local/bin/dogecoin-cli

WORKDIR /data

CMD ["bash", "-lc", "sleep infinity"]
