#!/usr/bin/env bash
set -euo pipefail

AWS_PAGER=""

NAMESPACE="default"
NETWORK="test"
STORAGE_CLASS="gp3-xfs-retain"
VOLUME_TYPE="gp3"
IOPS="10000"
THROUGHPUT="250"
VERIFY_NAME=""
PREPARED_SNAPSHOT_ID=""
AVAILABILITY_ZONE=""
AWS_REGION_RESOLVED="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
NODE_NAME=""

usage() {
  cat <<'EOF'
Usage: verify_shadowfork_prepared_snapshot.sh [options]

Restore a temporary EBS volume from a prepared shadowfork snapshot, mount it in
Kubernetes, verify the expected layout, then clean everything up.

Options:
  --namespace NAME            Kubernetes namespace (default: default)
  --network test|main         Network to verify (default: test)
  --prepared-snapshot-id SNAP Prepared snapshot id to verify
  --availability-zone AZ      EBS availability zone for the temporary volume
  --node-name NAME            Kubernetes node name in the same AZ
  --verify-name NAME          Resource/tag prefix (default: verify-shadowfork-base-YYYYmmdd-HHMMSS)
  --storage-class NAME        Static PVC storage class (default: gp3-xfs-retain)
  --volume-type TYPE          EBS volume type (default: gp3)
  --iops N                    Provisioned IOPS for the temporary volume (default: 10000)
  --throughput N              Provisioned throughput MiB/s (default: 250)
  --help                      Show this help
EOF
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 1
  }
}

log() {
  printf '[verify-prepared-snapshot] %s\n' "$*"
}

die() {
  echo "[verify-prepared-snapshot] $*" >&2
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

kubectl_not_found() {
  local name="$1"
  local output="$2"
  grep -Fq 'Error from server (NotFound):' <<<"$output" \
    && grep -Fq "\"${name}\" not found" <<<"$output"
}

sanitize_name() {
  printf '%s' "$1" \
    | tr '[:upper:]' '[:lower:]' \
    | sed -E 's/[^a-z0-9-]+/-/g; s/^-+//; s/-+$//; s/-+/-/g' \
    | cut -c1-50
}

delete_volume_with_wait() {
  local volume_id="$1"
  local attempts="${2:-60}"
  local state

  for _ in $(seq 1 "$attempts"); do
    if ! state="$(
      aws_ec2 describe-volumes \
        --volume-ids "$volume_id" \
        --query 'Volumes[0].State' \
        --output text 2>&1
    )"; then
      if grep -q 'InvalidVolume.NotFound' <<<"$state"; then
        return 0
      fi
      log "failed to query EBS volume ${volume_id}: ${state}"
      sleep 2
      continue
    fi

    case "$state" in
      ""|"None"|"null")
        log "describe-volumes returned empty state for ${volume_id}; retrying"
        sleep 2
        ;;
      available)
        aws_ec2 delete-volume --volume-id "$volume_id" >/dev/null || return 1
        sleep 2
        ;;
      deleting)
        sleep 2
        ;;
      in-use|creating)
        sleep 2
        ;;
      *)
        log "unexpected EBS volume state for ${volume_id}: ${state}"
        sleep 2
        ;;
    esac
  done

  return 1
}

wait_namespaced_deleted() {
  local kind="$1"
  local name="$2"
  local attempts="${3:-60}"

  for _ in $(seq 1 "$attempts"); do
    local output
    if output="$(kubectl -n "$NAMESPACE" get "$kind" "$name" 2>&1)"; then
      sleep 2
      continue
    fi
    if kubectl_not_found "$name" "$output"; then
      return 0
    fi
    log "failed to query ${kind}/${name}; retrying: ${output}"
    sleep 2
    continue
  done

  return 1
}

wait_cluster_deleted() {
  local kind="$1"
  local name="$2"
  local attempts="${3:-60}"

  for _ in $(seq 1 "$attempts"); do
    local output
    if output="$(kubectl get "$kind" "$name" 2>&1)"; then
      sleep 2
      continue
    fi
    if kubectl_not_found "$name" "$output"; then
      return 0
    fi
    log "failed to query ${kind}/${name}; retrying: ${output}"
    sleep 2
    continue
  done

  return 1
}

delete_namespaced_resource() {
  local kind="$1"
  local name="$2"
  local attempts="${3:-60}"
  [[ -n "$name" ]] || return 0

  kubectl -n "$NAMESPACE" delete "$kind" "$name" --ignore-not-found --wait=false >/dev/null || return 1
  wait_namespaced_deleted "$kind" "$name" "$attempts"
}

delete_cluster_resource() {
  local kind="$1"
  local name="$2"
  local attempts="${3:-60}"
  [[ -n "$name" ]] || return 0

  kubectl delete "$kind" "$name" --ignore-not-found --wait=false >/dev/null || return 1
  wait_cluster_deleted "$kind" "$name" "$attempts"
}

volumeattachment_can_clear_finalizers() {
  local name="$1"
  local json
  if ! json="$(kubectl get volumeattachment "$name" -o json 2>&1)"; then
    if kubectl_not_found "$name" "$json"; then
      return 0
    fi
    log "failed to query VolumeAttachment ${name} before finalizer cleanup: ${json}"
    return 1
  fi
  if jq -e '.status.attached == true' <<<"$json" >/dev/null; then
    log "VolumeAttachment ${name} is still attached; refusing to clear finalizers"
    return 1
  fi
  return 0
}

delete_volumeattachments_for_pv() {
  [[ -n "${VERIFY_PV_NAME:-}${VERIFY_VOLUME_ID:-}" ]] || return 0

  local json
  if ! json="$(kubectl get volumeattachments -o json 2>&1)"; then
    log "failed to list VolumeAttachments: ${json}"
    return 1
  fi
  if ! printf '%s' "$json" | jq -e '.items | type == "array"' >/dev/null; then
    log "unexpected VolumeAttachment list JSON"
    return 1
  fi
  local names_json
  if ! names_json="$(
    printf '%s' "$json" \
      | jq -r --arg pv "${VERIFY_PV_NAME:-}" --arg volume "${VERIFY_VOLUME_ID:-}" '
          .items[]
          | select(
              ($pv != "" and .spec.source.persistentVolumeName == $pv)
              or ($volume != "" and .spec.source.inlineVolumeSpec.csi.volumeHandle == $volume)
            )
          | .metadata.name
        ' 2>&1
  )"; then
    log "failed to parse VolumeAttachment list: ${names_json}"
    return 1
  fi
  local names=()
  [[ -z "$names_json" ]] || mapfile -t names <<<"$names_json"

  for name in "${names[@]}"; do
    kubectl delete volumeattachment "$name" --ignore-not-found --wait=false >/dev/null || return 1
    if ! wait_cluster_deleted volumeattachment "$name" 15; then
      volumeattachment_can_clear_finalizers "$name" || return 1
      log "VolumeAttachment ${name} is still present; clearing finalizers"
      kubectl patch volumeattachment "$name" --type=merge -p '{"metadata":{"finalizers":[]}}' >/dev/null || return 1
      kubectl delete volumeattachment "$name" --ignore-not-found --wait=false >/dev/null || return 1
      wait_cluster_deleted volumeattachment "$name" 30 || return 1
    fi
  done
}

aws_volume_is_absent() {
  local volume_id="$1"
  local state
  if state="$(
    aws_ec2 describe-volumes \
      --volume-ids "$volume_id" \
      --query 'Volumes[0].State' \
      --output text 2>&1
  )"; then
    if [[ "$state" == "deleted" || "$state" == "" || "$state" == "None" || "$state" == "null" ]]; then
      return 0
    fi
    echo "[verify-prepared-snapshot] volume ${volume_id} still exists with state ${state}" >&2
    return 1
  fi

  if grep -q 'InvalidVolume.NotFound' <<<"$state"; then
    return 0
  fi

  echo "[verify-prepared-snapshot] failed to verify volume deletion: ${state}" >&2
  return 1
}

verify_cleanup_absent() {
  local cleanup_status=0

  [[ -z "${VERIFY_POD_NAME:-}" ]] || wait_namespaced_deleted pod "$VERIFY_POD_NAME" 1 || cleanup_status=1
  [[ -z "${VERIFY_PVC_NAME:-}" ]] || wait_namespaced_deleted pvc "$VERIFY_PVC_NAME" 1 || cleanup_status=1
  [[ -z "${VERIFY_PV_NAME:-}" ]] || wait_cluster_deleted pv "$VERIFY_PV_NAME" 1 || cleanup_status=1

  if [[ -n "${VERIFY_PV_NAME:-}" ]]; then
    local attachment_count
    attachment_count="$(
      kubectl get volumeattachments -o json 2>/dev/null \
        | jq -r --arg pv "$VERIFY_PV_NAME" '
            [
              .items[]
              | select(.spec.source.persistentVolumeName == $pv)
            ]
            | length
          '
    )"
    [[ "$attachment_count" == "0" ]] || cleanup_status=1
  fi

  if [[ -n "${VERIFY_VOLUME_ID:-}" ]]; then
    aws_volume_is_absent "$VERIFY_VOLUME_ID" || cleanup_status=1
  fi

  return "$cleanup_status"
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

cleanup() {
  local cleanup_status=0
  delete_namespaced_resource pod "${VERIFY_POD_NAME:-}" 60 || cleanup_status=1
  delete_namespaced_resource pvc "${VERIFY_PVC_NAME:-}" 60 || cleanup_status=1
  delete_volumeattachments_for_pv || cleanup_status=1
  delete_cluster_resource pv "${VERIFY_PV_NAME:-}" 60 || cleanup_status=1
  if [[ -n "${VERIFY_VOLUME_ID:-}" ]]; then
    if ! delete_volume_with_wait "$VERIFY_VOLUME_ID" 90 >/dev/null; then
      echo "[verify-prepared-snapshot] failed to delete verify volume $VERIFY_VOLUME_ID" >&2
      cleanup_status=1
    fi
  fi
  verify_cleanup_absent || cleanup_status=1
  return "$cleanup_status"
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
    --prepared-snapshot-id)
      PREPARED_SNAPSHOT_ID="$2"
      shift 2
      ;;
    --availability-zone)
      AVAILABILITY_ZONE="$2"
      shift 2
      ;;
    --node-name)
      NODE_NAME="$2"
      shift 2
      ;;
    --verify-name)
      VERIFY_NAME="$2"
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

[[ -n "$PREPARED_SNAPSHOT_ID" ]] || die "--prepared-snapshot-id is required"
[[ -n "$AVAILABILITY_ZONE" ]] || die "--availability-zone is required"
[[ -n "$NODE_NAME" ]] || die "--node-name is required"
configure_aws_region

if [[ -z "$VERIFY_NAME" ]]; then
  VERIFY_NAME="verify-shadowfork-base-$(date +%Y%m%d-%H%M%S)"
fi

SAFE_NAME="$(sanitize_name "$VERIFY_NAME")"
VERIFY_PV_NAME="${SAFE_NAME}-pv"
VERIFY_PVC_NAME="${SAFE_NAME}-pvc"
VERIFY_POD_NAME="${SAFE_NAME}-pod"
SNAPSHOT_NETWORK_DIR="$(network_snapshot_dir "$NETWORK")"
CHAIN_SUBDIR="$(network_chain_subdir "$NETWORK")"

START_TS="$(date +%s)"

log "creating temporary verify volume from snapshot $PREPARED_SNAPSHOT_ID"
create_volume_args=(
  --snapshot-id "$PREPARED_SNAPSHOT_ID"
  --availability-zone "$AVAILABILITY_ZONE"
  --volume-type "$VOLUME_TYPE"
  --encrypted
  --tag-specifications "ResourceType=volume,Tags=[{Key=Name,Value=${VERIFY_NAME}},{Key=ShadowForkVerifyName,Value=${VERIFY_NAME}}]"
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
VERIFY_VOLUME_ID="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.VolumeId')"
VERIFY_VOLUME_SIZE_GIB="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.Size')"
[[ -n "$VERIFY_VOLUME_ID" && "$VERIFY_VOLUME_ID" != "null" ]] || die "failed to parse verify volume id"
[[ -n "$VERIFY_VOLUME_SIZE_GIB" && "$VERIFY_VOLUME_SIZE_GIB" != "null" ]] || die "failed to parse verify volume size"

aws_ec2 wait volume-available --volume-ids "$VERIFY_VOLUME_ID"
VOLUME_READY_TS="$(date +%s)"

log "mounting temporary verify volume on node $NODE_NAME"
cat <<EOF | kubectl -n "$NAMESPACE" apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${VERIFY_PV_NAME}
  labels:
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-snapshot-verify
    shadowfork-verify-name: "${SAFE_NAME}"
spec:
  capacity:
    storage: ${VERIFY_VOLUME_SIZE_GIB}Gi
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
    volumeHandle: ${VERIFY_VOLUME_ID}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${VERIFY_PVC_NAME}
  labels:
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-snapshot-verify
    shadowfork-verify-name: "${SAFE_NAME}"
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: ${VERIFY_VOLUME_SIZE_GIB}Gi
  storageClassName: ${STORAGE_CLASS}
  volumeName: ${VERIFY_PV_NAME}
---
apiVersion: v1
kind: Pod
metadata:
  name: ${VERIFY_POD_NAME}
  labels:
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-snapshot-verify
    shadowfork-verify-name: "${SAFE_NAME}"
spec:
  restartPolicy: Never
  nodeSelector:
    kubernetes.io/hostname: ${NODE_NAME}
  containers:
    - name: verify
      image: debian:bookworm
      command: ["bash", "-lc", "sleep 3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: ${VERIFY_PVC_NAME}
EOF

kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${VERIFY_POD_NAME}" --timeout=180s >/dev/null
POD_READY_TS="$(date +%s)"

log "verifying prepared layout"
kubectl -n "$NAMESPACE" exec "$VERIFY_POD_NAME" -- env \
  NETWORK="$SNAPSHOT_NETWORK_DIR" \
  CHAIN_SUBDIR="$CHAIN_SUBDIR" \
  bash -lc '
    set -euo pipefail
    snapshot="/data/shadow-snapshots/${NETWORK}/blockindex.dat"
    data_dir="/data"
    if [[ -n "${CHAIN_SUBDIR}" ]]; then
      data_dir="/data/${CHAIN_SUBDIR}"
    fi
    test -s "$snapshot"
    # Header compatibility only: all 12 bytes, magic "sfblkidx" + u32 LE format 3.
    # dogecoind checks the rest. (Checked by scripts/prepared_volume_pod_command_test.sh.)
    if [[ "$(od -An -tx1 -N12 "$snapshot" | tr -d "[:space:]" || true)" != 7366626c6b69647803000000 ]]; then
      echo "$snapshot is not a format-3 block-index snapshot; dogecoind would ignore it. Rebuild it with a dogecoind that advertises shadowfork-snapshot-v3 (-buildshadowforksnapshot on a stopped, unpruned source datadir)." >&2
      exit 1
    fi
    test -d "${data_dir}/blocks"
    test -d "${data_dir}/chainstate"
    test -f "${data_dir}/chainstate/CURRENT"
    find "${data_dir}/blocks" -maxdepth 1 -type f -name "blk*.dat" | grep -q .
    test ! -e "${data_dir}/.lock"
    test ! -e "${data_dir}/dogecoind.pid"
    test ! -e /data/shadow-instances
    if [[ -f /data/shadowfork-base.json ]]; then
      grep -Eq "\"network\"[[:space:]]*:[[:space:]]*\"${NETWORK}\"" /data/shadowfork-base.json
      grep -Eq "\"(prepared_volume_id|prepared_from_snapshot_id)\"[[:space:]]*:" /data/shadowfork-base.json
      grep -Eq "\"height\"[[:space:]]*:[[:space:]]*[1-9][0-9]*" /data/shadowfork-base.json
      cat /data/shadowfork-base.json
    else
      echo "missing /data/shadowfork-base.json" >&2
      exit 1
    fi
    ls -lh "$snapshot"
    ls -ld "${data_dir}/blocks" "${data_dir}/chainstate"
  '

END_TS="$(date +%s)"

cat <<EOF
verify_volume_id=${VERIFY_VOLUME_ID}
prepared_snapshot_id=${PREPARED_SNAPSHOT_ID}
volume_ready_seconds=$((VOLUME_READY_TS - START_TS))
pod_ready_seconds=$((POD_READY_TS - VOLUME_READY_TS))
total_seconds=$((END_TS - START_TS))
EOF
