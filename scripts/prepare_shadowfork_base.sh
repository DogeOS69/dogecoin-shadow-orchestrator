#!/usr/bin/env bash
set -euo pipefail

AWS_PAGER=""

NAMESPACE="default"
NETWORK="test"
STORAGE_CLASS="gp3-xfs-retain"
VOLUME_TYPE="gp3"
IOPS="10000"
THROUGHPUT="250"
PREPARED_NAME=""
SOURCE_PVC=""
SOURCE_SNAPSHOT_ID=""
AVAILABILITY_ZONE=""
AWS_REGION_RESOLVED="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
NODE_NAME=""
HEIGHT=""
WAIT_FOR_PREPARED_SNAPSHOT=0
KEEP_COPY_POD=0

usage() {
  cat <<'EOF'
Usage: prepare_shadowfork_base.sh [options]

Create a reusable prepared shadowfork base volume and prepared snapshot on
AWS/EKS without putting any AWS logic into the orchestrator runtime.

What it does:
  1. creates a new EBS volume from a source chain snapshot
  2. mounts that destination volume and a warmed source PVC on the same node
  3. copies the validated shared blockindex.dat into the destination volume
  4. removes stale shadow-instances and lock files from the destination volume
  5. writes shadowfork-base.json metadata
  6. snapshots the prepared volume for fast future restores

Important:
  - SOURCE_PVC must already contain shadow-snapshots/<network>/blockindex.dat in
    format 3 (built by a dogecoind advertising shadowfork-snapshot-v3); older
    formats are refused here because dogecoind would ignore them
  - this script does not rebuild blockindex.dat on the cold destination volume
  - the destination PV/PVC are left in place by default; only the transient
    copy pod is deleted

Options:
  --namespace NAME            Kubernetes namespace (default: default)
  --network test|main         Source network (default: test)
  --source-pvc NAME           Warmed source PVC with shadow-snapshots/<network>/blockindex.dat
  --source-snapshot-id SNAP   EBS snapshot id for the canonical source chain data
  --availability-zone AZ      EBS availability zone for the prepared volume
  --prepared-name NAME        Resource/tag prefix (default: prepared-shadowfork-base-YYYYmmdd-HHMMSS)
  --storage-class NAME        Static PVC storage class (default: gp3-xfs-retain)
  --volume-type TYPE          EBS volume type (default: gp3)
  --iops N                    Provisioned IOPS for the prepared volume (default: 10000)
  --throughput N              Provisioned throughput MiB/s (default: 250)
  --node-name NAME            Kubernetes node name; auto-detected from SOURCE_PVC if omitted
  --height HEIGHT             Optional frozen source height to record in metadata
  --wait-for-prepared-snapshot
                              Wait for the prepared snapshot to complete before exiting
  --keep-copy-pod             Leave the transient copy pod behind for inspection
  --help                      Show this help

Examples:
  scripts/prepare_shadowfork_base.sh \
    --namespace default \
    --network test \
    --source-pvc dogecoin-restore-test-pvc \
    --source-snapshot-id snap-0dc6376d863c86c3a \
    --availability-zone us-east-1f \
    --prepared-name prepared-shadowfork-base-test
EOF
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 1
  }
}

log() {
  printf '[prepare-shadowfork-base] %s\n' "$*"
}

die() {
  echo "[prepare-shadowfork-base] $*" >&2
  exit 1
}

configure_aws_region() {
  local derived_region
  if ! derived_region="$(region_from_availability_zone "$AVAILABILITY_ZONE")"; then
    [[ -n "${AWS_REGION_RESOLVED:-}" ]] || die "AWS_REGION/AWS_DEFAULT_REGION is required for non-standard availability zone ${AVAILABILITY_ZONE}"
    return 0
  fi
  if [[ -n "${AWS_REGION_RESOLVED:-}" && "$AWS_REGION_RESOLVED" != "$derived_region" ]]; then
    die "AWS region ${AWS_REGION_RESOLVED} does not match availability zone ${AVAILABILITY_ZONE} (expected ${derived_region})"
  fi
  AWS_REGION_RESOLVED="$derived_region"
  export AWS_REGION="$AWS_REGION_RESOLVED"
  export AWS_DEFAULT_REGION="$AWS_REGION_RESOLVED"
}

region_from_availability_zone() {
  local az="$1"
  if [[ "$az" =~ ^([a-z]{2}(-gov)?-[a-z]+-[0-9]+)[a-z]$ ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
    return 0
  fi
  return 1
}

aws_ec2() {
  aws ec2 --region "$AWS_REGION_RESOLVED" "$@"
}

sanitize_name() {
  printf '%s' "$1" \
    | tr '[:upper:]' '[:lower:]' \
    | sed -E 's/[^a-z0-9-]+/-/g; s/^-+//; s/-+$//; s/-+/-/g' \
    | cut -c1-50
}

network_snapshot_dir() {
  case "$1" in
    test) printf 'test' ;;
    main) printf 'main' ;;
    *)
      die "unsupported network '$1' (expected test or main)"
      ;;
  esac
}

network_chain_subdir() {
  case "$1" in
    test) printf 'testnet3' ;;
    main) printf '' ;;
    *)
      die "unsupported network '$1' (expected test or main)"
      ;;
  esac
}

detect_node_for_pvc() {
  local namespace="$1"
  local pvc="$2"

  kubectl -n "$namespace" get pod -o json \
    | jq -r --arg pvc "$pvc" '
        .items[]
        | select(.status.phase == "Running")
        | select(any(.spec.volumes[]?; .persistentVolumeClaim?.claimName == $pvc))
        | .spec.nodeName
      ' \
    | head -n1
}

PREPARED_SUCCESS=0
CLEANUP_POLL_SECONDS="${PREPARED_CLEANUP_POLL_SECONDS:-5}"
CLEANUP_POLL_ATTEMPTS="${PREPARED_CLEANUP_POLL_ATTEMPTS:-60}"

# Delete the prepared volume once it has detached. EBS refuses to delete an
# in-use volume, so deleting right after the PVC/PV goes away would leak it.
delete_prepared_volume_when_detached() {
  local volume_id="$1"
  local state=""
  local attempt
  for ((attempt = 1; attempt <= CLEANUP_POLL_ATTEMPTS; attempt++)); do
    if ! state="$(aws_ec2 describe-volumes --volume-ids "$volume_id" \
      --query 'Volumes[0].State' --output text 2>&1)"; then
      if grep -q 'InvalidVolume.NotFound' <<<"$state"; then
        return 0
      fi
      state="unknown"
    fi
    case "$state" in
      available)
        if aws_ec2 delete-volume --volume-id "$volume_id" >/dev/null; then
          log "deleted prepared volume $volume_id"
          return 0
        fi
        ;;
      deleting|deleted)
        return 0
        ;;
    esac
    sleep "$CLEANUP_POLL_SECONDS"
  done
  echo "[prepare-shadowfork-base] prepared volume $volume_id was not deleted (last state: ${state}); it may have leaked, delete it manually" >&2
  return 1
}

cleanup() {
  if [[ -n "${COPY_POD_NAME:-}" && "$KEEP_COPY_POD" -eq 0 ]]; then
    kubectl -n "$NAMESPACE" delete pod "$COPY_POD_NAME" --ignore-not-found >/dev/null 2>&1 || true
  fi
  if [[ "$PREPARED_SUCCESS" -eq 0 ]]; then
    if [[ -n "${PVC_NAME:-}" ]]; then
      kubectl -n "$NAMESPACE" delete pvc "$PVC_NAME" --ignore-not-found >/dev/null 2>&1 || true
    fi
    if [[ -n "${PV_NAME:-}" ]]; then
      kubectl delete pv "$PV_NAME" --ignore-not-found >/dev/null 2>&1 || true
    fi
    if [[ -n "${PREPARED_VOLUME_ID:-}" ]]; then
      delete_prepared_volume_when_detached "$PREPARED_VOLUME_ID" || true
    fi
  fi
}

trap cleanup EXIT

while [[ $# -gt 0 ]]; do
  case "$1" in
    --namespace)
      NAMESPACE="$2"
      shift 2
      ;;
    --network)
      NETWORK="$2"
      shift 2
      ;;
    --source-pvc)
      SOURCE_PVC="$2"
      shift 2
      ;;
    --source-snapshot-id)
      SOURCE_SNAPSHOT_ID="$2"
      shift 2
      ;;
    --availability-zone)
      AVAILABILITY_ZONE="$2"
      shift 2
      ;;
    --prepared-name)
      PREPARED_NAME="$2"
      shift 2
      ;;
    --storage-class)
      STORAGE_CLASS="$2"
      shift 2
      ;;
    --volume-type)
      VOLUME_TYPE="$2"
      shift 2
      ;;
    --iops)
      IOPS="$2"
      shift 2
      ;;
    --throughput)
      THROUGHPUT="$2"
      shift 2
      ;;
    --node-name)
      NODE_NAME="$2"
      shift 2
      ;;
    --height)
      HEIGHT="$2"
      shift 2
      ;;
    --wait-for-prepared-snapshot)
      WAIT_FOR_PREPARED_SNAPSHOT=1
      shift
      ;;
    --keep-copy-pod)
      KEEP_COPY_POD=1
      shift
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      die "unknown argument: $1"
      ;;
  esac
done

require_cmd aws
require_cmd jq
require_cmd kubectl

[[ -n "$SOURCE_PVC" ]] || die "--source-pvc is required"
[[ -n "$SOURCE_SNAPSHOT_ID" ]] || die "--source-snapshot-id is required"
[[ -n "$AVAILABILITY_ZONE" ]] || die "--availability-zone is required"
configure_aws_region

if [[ -z "$PREPARED_NAME" ]]; then
  PREPARED_NAME="prepared-shadowfork-base-$(date +%Y%m%d-%H%M%S)"
fi

SAFE_NAME="$(sanitize_name "$PREPARED_NAME")"
PV_NAME="${SAFE_NAME}-pv"
PVC_NAME="${SAFE_NAME}-pvc"
COPY_POD_NAME="${SAFE_NAME}-copy"
SNAPSHOT_NETWORK_DIR="$(network_snapshot_dir "$NETWORK")"
CHAIN_SUBDIR="$(network_chain_subdir "$NETWORK")"

if [[ -z "$NODE_NAME" ]]; then
  NODE_NAME="$(detect_node_for_pvc "$NAMESPACE" "$SOURCE_PVC")"
fi
[[ -n "$NODE_NAME" ]] || die "could not auto-detect a node for PVC '$SOURCE_PVC'; pass --node-name explicitly"

log "creating prepared base volume from source snapshot $SOURCE_SNAPSHOT_ID in $AVAILABILITY_ZONE"
create_volume_args=(
  --snapshot-id "$SOURCE_SNAPSHOT_ID"
  --availability-zone "$AVAILABILITY_ZONE"
  --volume-type "$VOLUME_TYPE"
  --encrypted
  --tag-specifications "ResourceType=volume,Tags=[{Key=Name,Value=${PREPARED_NAME}}]"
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
CREATE_VOLUME_JSON="$(aws_ec2 create-volume "${create_volume_args[@]}")"
PREPARED_VOLUME_ID="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.VolumeId')"
PREPARED_VOLUME_SIZE_GIB="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.Size')"
[[ -n "$PREPARED_VOLUME_ID" && "$PREPARED_VOLUME_ID" != "null" ]] || die "failed to parse prepared volume id"
[[ -n "$PREPARED_VOLUME_SIZE_GIB" && "$PREPARED_VOLUME_SIZE_GIB" != "null" ]] || die "failed to parse prepared volume size"

log "waiting for prepared volume $PREPARED_VOLUME_ID"
aws_ec2 wait volume-available --volume-ids "$PREPARED_VOLUME_ID"

log "creating static PV/PVC and transient copy pod on node $NODE_NAME"
cat <<EOF | kubectl -n "$NAMESPACE" apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${PV_NAME}
spec:
  capacity:
    storage: ${PREPARED_VOLUME_SIZE_GIB}Gi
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
    volumeHandle: ${PREPARED_VOLUME_ID}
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
      storage: ${PREPARED_VOLUME_SIZE_GIB}Gi
  storageClassName: ${STORAGE_CLASS}
  volumeName: ${PV_NAME}
---
apiVersion: v1
kind: Pod
metadata:
  name: ${COPY_POD_NAME}
spec:
  restartPolicy: Never
  nodeSelector:
    kubernetes.io/hostname: ${NODE_NAME}
  containers:
    - name: copy
      image: debian:bookworm
      command: ["bash", "-lc", "sleep 3600"]
      volumeMounts:
        - name: src
          mountPath: /src
          readOnly: true
        - name: dst
          mountPath: /dst
  volumes:
    - name: src
      persistentVolumeClaim:
        claimName: ${SOURCE_PVC}
    - name: dst
      persistentVolumeClaim:
        claimName: ${PVC_NAME}
EOF

kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${COPY_POD_NAME}" --timeout=180s >/dev/null

log "copying validated blockindex.dat into the prepared base volume"
kubectl -n "$NAMESPACE" exec "$COPY_POD_NAME" -- env \
  NETWORK="$SNAPSHOT_NETWORK_DIR" \
  CHAIN_SUBDIR="$CHAIN_SUBDIR" \
  PREPARED_NAME="$PREPARED_NAME" \
  SOURCE_SNAPSHOT_ID="$SOURCE_SNAPSHOT_ID" \
  PREPARED_VOLUME_ID="$PREPARED_VOLUME_ID" \
  PREPARED_HEIGHT="$HEIGHT" \
  bash -lc '
    set -euo pipefail

    src_snapshot="/src/shadow-snapshots/${NETWORK}/blockindex.dat"
    dst_snapshot="/dst/shadow-snapshots/${NETWORK}/blockindex.dat"
    dst_data_dir="/dst"
    if [[ -n "${CHAIN_SUBDIR}" ]]; then
      dst_data_dir="/dst/${CHAIN_SUBDIR}"
    fi

    test -f "$src_snapshot"
    # Header compatibility only: all 12 bytes, magic "sfblkidx" + u32 LE format 3.
    # dogecoind checks the rest. (Checked by scripts/prepared_volume_pod_command_test.sh.)
    if [[ "$(od -An -tx1 -N12 "$src_snapshot" | tr -d "[:space:]" || true)" != 7366626c6b69647803000000 ]]; then
      echo "$src_snapshot is not a format-3 block-index snapshot; dogecoind would ignore it. Rebuild it with a dogecoind that advertises shadowfork-snapshot-v3 (-buildshadowforksnapshot on a stopped, unpruned source datadir)." >&2
      exit 1
    fi
    mkdir -p "$(dirname "$dst_snapshot")"

    rm -rf /dst/shadow-instances
    rm -f "${dst_data_dir}/.lock" "${dst_data_dir}/dogecoind.pid" "${dst_data_dir}/.cookie"

    TIMEFORMAT="COPY_ELAPSED=%3R"
    time cp -f "$src_snapshot" "$dst_snapshot"
    sync

    height_json="null"
    if [[ -n "${PREPARED_HEIGHT}" ]]; then
      height_json="${PREPARED_HEIGHT}"
    fi

    cat > /dst/shadowfork-base.json <<JSON
{
  "prepared_name": "${PREPARED_NAME}",
  "network": "${NETWORK}",
  "source_snapshot_id": "${SOURCE_SNAPSHOT_ID}",
  "prepared_volume_id": "${PREPARED_VOLUME_ID}",
  "height": ${height_json},
  "prepared_at_utc": "$(date -u +%FT%TZ)"
}
JSON

    sync
    ls -lh "$dst_snapshot" /dst/shadowfork-base.json
  '

log "creating prepared snapshot from volume $PREPARED_VOLUME_ID"
CREATE_SNAPSHOT_JSON="$(
  aws_ec2 create-snapshot \
    --volume-id "$PREPARED_VOLUME_ID" \
    --description "prepared shadowfork base ${PREPARED_NAME}" \
    --tag-specifications "ResourceType=snapshot,Tags=[{Key=Name,Value=${PREPARED_NAME}}]" \
    --output json
)"
PREPARED_SNAPSHOT_ID="$(printf '%s' "$CREATE_SNAPSHOT_JSON" | jq -r '.SnapshotId')"
[[ -n "$PREPARED_SNAPSHOT_ID" && "$PREPARED_SNAPSHOT_ID" != "null" ]] || die "failed to parse prepared snapshot id"

if [[ "$WAIT_FOR_PREPARED_SNAPSHOT" -eq 1 ]]; then
  log "waiting for prepared snapshot $PREPARED_SNAPSHOT_ID"
  aws_ec2 wait snapshot-completed --snapshot-ids "$PREPARED_SNAPSHOT_ID"
fi

PREPARED_SUCCESS=1
log "prepared base is ready"
cat <<EOF
prepared_name=${PREPARED_NAME}
prepared_volume_id=${PREPARED_VOLUME_ID}
prepared_snapshot_id=${PREPARED_SNAPSHOT_ID}
namespace=${NAMESPACE}
prepared_pv=${PV_NAME}
prepared_pvc=${PVC_NAME}
copy_pod=${COPY_POD_NAME}
node_name=${NODE_NAME}
network=${NETWORK}
EOF
