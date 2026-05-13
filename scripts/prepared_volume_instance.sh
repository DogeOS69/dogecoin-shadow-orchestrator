#!/usr/bin/env bash
set -euo pipefail

AWS_PAGER=""

COMMAND=""
NAMESPACE="default"
NETWORK="test"
PREPARED_SNAPSHOT_ID=""
AVAILABILITY_ZONE=""
STORAGE_CLASS="gp3-xfs-retain"
VOLUME_TYPE="gp3"
IOPS="10000"
THROUGHPUT="250"
NODE_NAME=""
INSTANCE_ID=""
INSTANCE_NAME=""
RPC_PORT=""
P2P_PORT=""
RPC_USER=""
RPC_PASSWORD=""
FORK_HEIGHT="0"
DOGECOIN_IMAGE="${PREPARED_VOLUME_IMAGE:-${DOGECOIN_IMAGE:-}}"
DOGECOIND_BIN="/usr/local/bin/dogecoind"
DBCACHE="50"
MAXMEMPOOL="50"
RPC_WORKQUEUE="128"
RPC_THREADS="16"
USE_SNAPSHOT="1"
DEFER_CHAINSTATE_FLUSH="1"
FAST_BLOCK_INDEX_CANDIDATES="1"
INSTANT_MINING="1"
SKIP_REWIND="1"
SUPPRESS_IBD_LOGS="1"
SKIP_VERSIONBITS_WARNINGS="1"
STARTUP_CUT="1"
TRUST_STARTUP_CUT="${PREPARED_VOLUME_TRUST_STARTUP_CUT:-0}"
SKIP_WALLET_RESCAN="${PREPARED_VOLUME_SKIP_WALLET_RESCAN:-1}"
MEMORY_ONLY_WALLET="${PREPARED_VOLUME_MEMORY_ONLY_WALLET:-0}"
DISABLE_WALLET="${PREPARED_VOLUME_DISABLE_WALLET:-0}"
WALLET_FILE="${PREPARED_VOLUME_WALLET_FILE:-shadowfork-wallet.dat}"
WALLET_KEYPOOL="${PREPARED_VOLUME_WALLET_KEYPOOL:-1}"
CHAIN_SUBDIR="testnet3"
SERVICE_NAME=""
POD_NAME=""
PVC_NAME=""
PV_NAME=""
VOLUME_ID=""

usage() {
  cat <<'EOF'
Usage: prepared_volume_instance.sh <create|delete> [options]

Create or delete one per-fork prepared-volume shadowfork instance.
EOF
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 1
  }
}

log() {
  printf '[prepared-volume-instance] %s\n' "$*" >&2
}

die() {
  log "$*"
  exit 1
}

sanitize_name() {
  printf '%s' "$1" \
    | tr '[:upper:]' '[:lower:]' \
    | sed -E 's/[^a-z0-9-]+/-/g; s/^-+//; s/-+$//; s/-+/-/g' \
    | cut -c1-40
}

detect_node_name() {
  local az="$1"
  kubectl get nodes -o json \
    | jq -r --arg az "$az" '
        .items[]
        | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))
        | select(.metadata.labels["topology.kubernetes.io/zone"] == $az)
        | .metadata.name
      ' \
    | head -n1
}

delete_volume_with_wait() {
  local volume_id="$1"
  local attempts="${2:-60}"

  for _ in $(seq 1 "$attempts"); do
    local state
    if ! state="$(
      aws ec2 describe-volumes \
        --volume-ids "$volume_id" \
        --query 'Volumes[0].State' \
        --output text 2>&1
    )"; then
      if grep -q 'InvalidVolume.NotFound' <<<"$state"; then
        return 0
      fi
      sleep 2
      continue
    fi

    case "$state" in
      ""|"None"|"null")
        return 0
        ;;
      available)
        aws ec2 delete-volume --volume-id "$volume_id" >/dev/null || return 1
        ;;
      deleting)
        return 0
        ;;
      in-use|creating)
        sleep 2
        ;;
      *)
        sleep 2
        ;;
    esac
  done

  return 1
}

cleanup_create_failure() {
  [[ -n "${SERVICE_NAME:-}" ]] && kubectl -n "$NAMESPACE" delete service "$SERVICE_NAME" --ignore-not-found >/dev/null 2>&1 || true
  [[ -n "${POD_NAME:-}" ]] && kubectl -n "$NAMESPACE" delete pod "$POD_NAME" --ignore-not-found >/dev/null 2>&1 || true
  [[ -n "${PVC_NAME:-}" ]] && kubectl -n "$NAMESPACE" delete pvc "$PVC_NAME" --ignore-not-found >/dev/null 2>&1 || true
  [[ -n "${PV_NAME:-}" ]] && kubectl delete pv "$PV_NAME" --ignore-not-found >/dev/null 2>&1 || true
  [[ -n "${VOLUME_ID:-}" ]] && delete_volume_with_wait "$VOLUME_ID" 30 >/dev/null 2>&1 || true
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    create|delete) COMMAND="$1"; shift ;;
    --namespace) NAMESPACE="$2"; shift 2 ;;
    --network) NETWORK="$2"; shift 2 ;;
    --prepared-snapshot-id) PREPARED_SNAPSHOT_ID="$2"; shift 2 ;;
    --availability-zone) AVAILABILITY_ZONE="$2"; shift 2 ;;
    --storage-class) STORAGE_CLASS="$2"; shift 2 ;;
    --volume-type) VOLUME_TYPE="$2"; shift 2 ;;
    --iops) IOPS="$2"; shift 2 ;;
    --throughput) THROUGHPUT="$2"; shift 2 ;;
    --node-name) NODE_NAME="$2"; shift 2 ;;
    --instance-id) INSTANCE_ID="$2"; shift 2 ;;
    --instance-name) INSTANCE_NAME="$2"; shift 2 ;;
    --rpc-port) RPC_PORT="$2"; shift 2 ;;
    --p2p-port) P2P_PORT="$2"; shift 2 ;;
    --rpc-user) RPC_USER="$2"; shift 2 ;;
    --rpc-password) RPC_PASSWORD="$2"; shift 2 ;;
    --fork-height) FORK_HEIGHT="$2"; shift 2 ;;
    --dogecoin-image) DOGECOIN_IMAGE="$2"; shift 2 ;;
    --dogecoind-bin) DOGECOIND_BIN="$2"; shift 2 ;;
    --dbcache) DBCACHE="$2"; shift 2 ;;
    --maxmempool) MAXMEMPOOL="$2"; shift 2 ;;
    --rpc-workqueue) RPC_WORKQUEUE="$2"; shift 2 ;;
    --rpc-threads) RPC_THREADS="$2"; shift 2 ;;
    --use-snapshot) USE_SNAPSHOT="$2"; shift 2 ;;
    --defer-chainstate-flush) DEFER_CHAINSTATE_FLUSH="$2"; shift 2 ;;
    --fast-block-index-candidates) FAST_BLOCK_INDEX_CANDIDATES="$2"; shift 2 ;;
    --instant-mining) INSTANT_MINING="$2"; shift 2 ;;
    --skip-rewind) SKIP_REWIND="$2"; shift 2 ;;
    --suppress-ibd-logs) SUPPRESS_IBD_LOGS="$2"; shift 2 ;;
    --skip-versionbits-warnings) SKIP_VERSIONBITS_WARNINGS="$2"; shift 2 ;;
    --startup-cut) STARTUP_CUT="$2"; shift 2 ;;
    --trust-startup-cut) TRUST_STARTUP_CUT="$2"; shift 2 ;;
    --skip-wallet-rescan) SKIP_WALLET_RESCAN="$2"; shift 2 ;;
    --memory-only-wallet) MEMORY_ONLY_WALLET="$2"; shift 2 ;;
    --disable-wallet) DISABLE_WALLET="$2"; shift 2 ;;
    --wallet-file) WALLET_FILE="$2"; shift 2 ;;
    --wallet-keypool) WALLET_KEYPOOL="$2"; shift 2 ;;
    --chain-subdir) CHAIN_SUBDIR="$2"; shift 2 ;;
    --service-name) SERVICE_NAME="$2"; shift 2 ;;
    --pod-name) POD_NAME="$2"; shift 2 ;;
    --pvc-name) PVC_NAME="$2"; shift 2 ;;
    --pv-name) PV_NAME="$2"; shift 2 ;;
    --volume-id) VOLUME_ID="$2"; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

[[ -n "$COMMAND" ]] || { usage; exit 1; }

require_cmd aws
require_cmd jq
require_cmd kubectl

if [[ "$COMMAND" == "delete" ]]; then
  [[ -n "$SERVICE_NAME" ]] || die "--service-name is required"
  [[ -n "$POD_NAME" ]] || die "--pod-name is required"
  [[ -n "$PVC_NAME" ]] || die "--pvc-name is required"

  kubectl -n "$NAMESPACE" delete service "$SERVICE_NAME" --ignore-not-found >/dev/null
  kubectl -n "$NAMESPACE" delete pod "$POD_NAME" --ignore-not-found >/dev/null
  kubectl -n "$NAMESPACE" delete pvc "$PVC_NAME" --ignore-not-found >/dev/null
  [[ -n "$PV_NAME" ]] && kubectl delete pv "$PV_NAME" --ignore-not-found >/dev/null
  [[ -n "$VOLUME_ID" ]] && delete_volume_with_wait "$VOLUME_ID" 60 >/dev/null
  exit 0
fi

[[ -n "$PREPARED_SNAPSHOT_ID" ]] || die "--prepared-snapshot-id is required"
[[ -n "$AVAILABILITY_ZONE" ]] || die "--availability-zone is required"
[[ -n "$INSTANCE_ID" ]] || die "--instance-id is required"
[[ -n "$RPC_PORT" ]] || die "--rpc-port is required"
[[ -n "$P2P_PORT" ]] || die "--p2p-port is required"
[[ -n "$RPC_USER" ]] || die "--rpc-user is required"
[[ -n "$RPC_PASSWORD" ]] || die "--rpc-password is required"
[[ -n "$DOGECOIN_IMAGE" ]] || die "--dogecoin-image or PREPARED_VOLUME_IMAGE is required"

if [[ -z "$NODE_NAME" ]]; then
  NODE_NAME="$(detect_node_name "$AVAILABILITY_ZONE")"
fi
[[ -n "$NODE_NAME" ]] || die "could not detect a Ready node in availability zone $AVAILABILITY_ZONE"

SAFE_NAME="$(sanitize_name "sf-${INSTANCE_ID:0:8}-${INSTANCE_NAME:-fork}")"
[[ -n "$SAFE_NAME" ]] || SAFE_NAME="$(sanitize_name "sf-${INSTANCE_ID:0:8}")"
SERVICE_NAME="${SAFE_NAME}-svc"
POD_NAME="${SAFE_NAME}-pod"
PVC_NAME="${SAFE_NAME}-pvc"
PV_NAME="${SAFE_NAME}-pv"

trap cleanup_create_failure EXIT

create_volume_args=(
  --snapshot-id "$PREPARED_SNAPSHOT_ID"
  --availability-zone "$AVAILABILITY_ZONE"
  --volume-type "$VOLUME_TYPE"
  --encrypted
  --tag-specifications "ResourceType=volume,Tags=[{Key=Name,Value=${INSTANCE_NAME:-$INSTANCE_ID}},{Key=ShadowForkInstanceId,Value=${INSTANCE_ID}}]"
  --output json
)
case "$VOLUME_TYPE" in
  gp3)
    create_volume_args+=(--iops "$IOPS" --throughput "$THROUGHPUT")
    ;;
  io1|io2)
    create_volume_args+=(--iops "$IOPS")
    ;;
esac
CREATE_VOLUME_JSON="$(aws ec2 create-volume "${create_volume_args[@]}")"
VOLUME_ID="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.VolumeId')"
VOLUME_SIZE_GIB="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.Size')"
[[ -n "$VOLUME_ID" && "$VOLUME_ID" != "null" ]] || die "failed to create volume"
aws ec2 wait volume-available --volume-ids "$VOLUME_ID"

cat <<EOF | kubectl -n "$NAMESPACE" apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${PV_NAME}
spec:
  capacity:
    storage: ${VOLUME_SIZE_GIB}Gi
  volumeMode: Filesystem
  accessModes:
    - ReadWriteOnce
  persistentVolumeReclaimPolicy: Retain
  storageClassName: ${STORAGE_CLASS}
  mountOptions:
    - nouuid
  csi:
    driver: ebs.csi.aws.com
    fsType: xfs
    volumeHandle: ${VOLUME_ID}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${PVC_NAME}
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: ${VOLUME_SIZE_GIB}Gi
  storageClassName: ${STORAGE_CLASS}
  volumeName: ${PV_NAME}
---
apiVersion: v1
kind: Service
metadata:
  name: ${SERVICE_NAME}
spec:
  selector:
    shadowfork-instance-id: "${INSTANCE_ID}"
  ports:
    - name: rpc
      port: ${RPC_PORT}
      targetPort: rpc
---
apiVersion: v1
kind: Pod
metadata:
  name: ${POD_NAME}
  labels:
    shadowfork-instance-id: "${INSTANCE_ID}"
spec:
  restartPolicy: Never
  nodeSelector:
    kubernetes.io/hostname: ${NODE_NAME}
  securityContext:
    runAsUser: 0
  containers:
    - name: dogecoind
      image: ${DOGECOIN_IMAGE}
      imagePullPolicy: Always
      command:
        - bash
        - -lc
        - |
          set -euo pipefail
          requested_height="${FORK_HEIGHT}"
          base_height="\${requested_height}"
          meta_height=""
          if [[ -f /data/shadowfork-base.json ]]; then
            meta_height="\$(grep -o '"height"[[:space:]]*:[[:space:]]*[0-9]\+' /data/shadowfork-base.json | head -n1 | sed -E 's/[^0-9]//g')"
          fi
          if [[ -z "\${base_height}" || "\${base_height}" == "0" ]]; then
            base_height="\${meta_height:-0}"
          elif [[ "\${requested_height}" =~ ^[0-9]+$ && "\${meta_height:-}" =~ ^[0-9]+$ && "\${meta_height}" != "0" ]] && (( requested_height < meta_height )); then
            echo "Requested fork height \${requested_height} is below prepared base height \${meta_height}; starting at prepared base height." >&2
            base_height="\${meta_height}"
          fi
          if [[ -n "${CHAIN_SUBDIR}" ]]; then
            if [[ -d "/data/${CHAIN_SUBDIR}" && ! -e /data/shadowfork ]]; then
              if [[ "${DISABLE_WALLET}" != "1" && -n "${WALLET_FILE}" ]]; then
                mkdir -p /data/shadowfork
                for item in blocks chainstate; do
                  ln -s "../${CHAIN_SUBDIR}/\${item}" "/data/shadowfork/\${item}"
                done
              else
                ln -s "${CHAIN_SUBDIR}" /data/shadowfork
              fi
            fi
          else
            mkdir -p /data/shadowfork
            link_items=(blocks chainstate)
            if [[ "${DISABLE_WALLET}" == "1" || -z "${WALLET_FILE}" ]]; then
              link_items+=(wallet.dat db.log database wallets)
            fi
            for item in "\${link_items[@]}"; do
              if [[ -e "/data/\${item}" && ! -e "/data/shadowfork/\${item}" ]]; then
                ln -s "../\${item}" "/data/shadowfork/\${item}"
              fi
            done
          fi
          cat > /data/dogecoin.conf <<CONF
          # Shadow fork configuration (auto-generated)
          shadowfork=\${base_height}
          shadowforkchain=${NETWORK}
          shadowforkmaturity=1
          listen=0
          discover=0
          dnsseed=0
          disablesafemode=1
          checkblockindex=0
          shadowforkusesnapshot=${USE_SNAPSHOT}
          shadowforkdeferchainstateflush=${DEFER_CHAINSTATE_FLUSH}
          shadowforkfastblockindexcandidates=${FAST_BLOCK_INDEX_CANDIDATES}
          shadowforkinstantmining=${INSTANT_MINING}
          shadowforkskiprewind=${SKIP_REWIND}
          shadowforksuppressibdlogs=${SUPPRESS_IBD_LOGS}
          shadowforkskipversionbitswarnings=${SKIP_VERSIONBITS_WARNINGS}
          shadowforkstartupcut=${STARTUP_CUT}
          shadowforktruststartupcut=${TRUST_STARTUP_CUT}
          shadowforkskipwalletrescan=${SKIP_WALLET_RESCAN}
          shadowforkmemoryonlywallet=${MEMORY_ONLY_WALLET}
          disablewallet=${DISABLE_WALLET}
          $([[ "${DISABLE_WALLET}" != "1" && -n "${WALLET_FILE}" ]] && printf 'wallet=%s' "${WALLET_FILE}")
          $([[ "${DISABLE_WALLET}" != "1" && -n "${WALLET_FILE}" ]] && printf 'keypool=%s' "${WALLET_KEYPOOL}")
          $([[ "${DISABLE_WALLET}" != "1" && -n "${WALLET_FILE}" ]] && printf 'flushwallet=0')
          dbcache=${DBCACHE}
          maxmempool=${MAXMEMPOOL}
          txindex=1
          server=1
          rpcport=${RPC_PORT}
          rpcuser=${RPC_USER}
          rpcpassword=${RPC_PASSWORD}
          rpcworkqueue=${RPC_WORKQUEUE}
          rpcthreads=${RPC_THREADS}
          rpcbind=0.0.0.0
          rpcallowip=0.0.0.0/0
          CONF
          dogecoind_bin="${DOGECOIND_BIN}"
          for candidate in "\${dogecoind_bin}" /usr/local/bin/dogecoind /opt/dogecoin/bin/dogecoind; do
            if [[ -x "\${candidate}" ]]; then
              exec "\${candidate}" -datadir=/data -daemon=0 -maxconnections=0
            fi
          done
          echo "dogecoind not found; tried ${DOGECOIND_BIN}, /usr/local/bin/dogecoind, /opt/dogecoin/bin/dogecoind" >&2
          exit 127
      ports:
        - name: rpc
          containerPort: ${RPC_PORT}
        - name: p2p
          containerPort: ${P2P_PORT}
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: ${PVC_NAME}
EOF

kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${POD_NAME}" --timeout=180s >/dev/null

trap - EXIT
BASE_HEIGHT="$(
  kubectl -n "$NAMESPACE" exec "$POD_NAME" -- bash -lc '
    base_height=""
    if [[ -f /data/shadowfork-base.json ]]; then
      base_height="$(grep -o "\"height\"[[:space:]]*:[[:space:]]*[0-9]\+" /data/shadowfork-base.json | head -n1 | sed -E "s/[^0-9]//g")"
    fi
    printf "%s" "$base_height"
  ' 2>/dev/null | tr -d '\r\n' || true
)"

printf '%s\n' "$(
  jq -n \
    --arg namespace "$NAMESPACE" \
    --arg service_name "$SERVICE_NAME" \
    --arg pod_name "$POD_NAME" \
    --arg pvc_name "$PVC_NAME" \
    --arg pv_name "$PV_NAME" \
    --arg volume_id "$VOLUME_ID" \
    --arg rpc_host "${SERVICE_NAME}.${NAMESPACE}.svc.cluster.local" \
    --argjson base_height "${BASE_HEIGHT:-null}" \
    '{
      namespace: $namespace,
      service_name: $service_name,
      pod_name: $pod_name,
      pvc_name: $pvc_name,
      pv_name: ($pv_name | select(length > 0)),
      volume_id: ($volume_id | select(length > 0)),
      rpc_host: $rpc_host,
      base_height: $base_height
    }'
)"
