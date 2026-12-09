# Required: an image with dogecoind/dogecoin-cli built from DogeOS69/dogecoin
# feat/shadow with --enable-shadowfork, e.g.
#   docker build --build-arg DOGECOIN_IMAGE=<registry>/dogecoin-shadow:<tag> ...
# The build fails unless dogecoind advertises the shadow fork capabilities
# this orchestrator needs (shadowfork-flags-v2, shadowfork-cut-v1).
ARG DOGECOIN_IMAGE
FROM ${DOGECOIN_IMAGE} AS dogecoin
ARG DOGECOIN_IMAGE

RUN set -eu; \
    mkdir -p /tmp/out; \
    if [ -x /usr/local/bin/dogecoind ]; then cp /usr/local/bin/dogecoind /tmp/out/dogecoind; \
    elif [ -x /opt/dogecoin/bin/dogecoind ]; then cp /opt/dogecoin/bin/dogecoind /tmp/out/dogecoind; \
    else echo "dogecoind not found in ${DOGECOIN_IMAGE}" >&2; exit 1; fi; \
    if [ -x /usr/local/bin/dogecoin-cli ]; then cp /usr/local/bin/dogecoin-cli /tmp/out/dogecoin-cli; \
    elif [ -x /opt/dogecoin/bin/dogecoin-cli ]; then cp /opt/dogecoin/bin/dogecoin-cli /tmp/out/dogecoin-cli; \
    else echo "dogecoin-cli not found in ${DOGECOIN_IMAGE}" >&2; exit 1; fi; \
    caps="$(/tmp/out/dogecoind -version | sed -n 's/^Shadow fork capabilities: //p')"; \
    for token in shadowfork-flags-v2 shadowfork-cut-v1; do \
      case " $caps " in *" $token "*) ;; \
        *) echo "dogecoind in ${DOGECOIN_IMAGE} lacks shadow fork capability $token; build it from DogeOS69/dogecoin feat/shadow with --enable-shadowfork" >&2; exit 1 ;; \
      esac; \
    done

FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates=20250419~deb12u2 \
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
    && rm -rf /var/lib/apt/lists/*

COPY --from=dogecoin /tmp/out/dogecoind /usr/local/bin/dogecoind
COPY --from=dogecoin /tmp/out/dogecoin-cli /usr/local/bin/dogecoin-cli

WORKDIR /data

CMD ["bash", "-lc", "sleep infinity"]
