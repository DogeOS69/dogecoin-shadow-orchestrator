#!/usr/bin/env bash
set -euo pipefail

export AWS_PAGER=""

COMMAND=""
NAMESPACE="shadowfork"
NETWORK="test"
PREPARED_SNAPSHOT_ID=""
AVAILABILITY_ZONE=""
AWS_REGION_RESOLVED="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
STORAGE_CLASS="gp3-xfs-retain"
VOLUME_TYPE="gp3"
IOPS="3000"
THROUGHPUT="125"
NODE_NAME=""
INSTANCE_ID=""
INSTANCE_NAME=""
RPC_PORT=""
P2P_PORT=""
RPC_USER=""
# The orchestrator passes the RPC password in the environment, not on argv
# (argv is world-readable through /proc). --rpc-password still works for manual runs.
RPC_PASSWORD="${PREPARED_VOLUME_RPC_PASSWORD:-}"
unset PREPARED_VOLUME_RPC_PASSWORD
FORK_HEIGHT="0"
DOGECOIN_IMAGE="${PREPARED_VOLUME_IMAGE:-${DOGECOIN_IMAGE:-}}"
DOGECOIND_BIN="/usr/local/bin/dogecoind"
DBCACHE="50"
MAXMEMPOOL="50"
RPC_WORKQUEUE="128"
RPC_THREADS="16"
SCAN_THREADS="${SHADOWFORK_SCAN_THREADS:-}"
USE_SNAPSHOT="1"
DEFER_CHAINSTATE_FLUSH="1"
FAST_BLOCK_INDEX_CANDIDATES="1"
INSTANT_MINING="1"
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
FORWARD_LOADBLOCK_PATH=""
EXPECTED_BASE_HEIGHT=""
STATE_FILE=""
SERVICE_NAME=""
POD_NAME=""
PVC_NAME=""
PV_NAME=""
VOLUME_ID=""
RESOURCE_SCOPE="${SHADOWFORK_RESOURCE_SCOPE:-${CLUSTER_NAME:-}}"
LEGACY_UNSCOPED_VOLUME=0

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

# Every value below is interpolated into AWS CLI arguments, a Kubernetes manifest
# or the pod's shell command, so each one must match a strict pattern.
require_match() {
  local name="$1" value="$2" pattern="$3"
  [[ "$value" =~ $pattern ]] || die "invalid ${name}: must match ${pattern}"
}

validate_resource_scope() {
  [[ -z "$RESOURCE_SCOPE" ]] || require_match "resource scope" "$RESOURCE_SCOPE" '^[A-Za-z0-9._:/@+=-]{1,128}$'
  [[ -z "$INSTANCE_ID" ]] || require_match "--instance-id" "$INSTANCE_ID" '^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$'
}

validate_create_inputs() {
  local number='^[0-9]{1,12}$' flag='^[01]$' value
  require_match "--namespace" "$NAMESPACE" '^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$'
  require_match "--network" "$NETWORK" '^(test|main)$'
  require_match "--prepared-snapshot-id" "$PREPARED_SNAPSHOT_ID" '^snap-[A-Za-z0-9]{1,64}$'
  require_match "--availability-zone" "$AVAILABILITY_ZONE" '^[a-z0-9-]{1,64}$'
  require_match "--storage-class" "$STORAGE_CLASS" '^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$'
  require_match "--volume-type" "$VOLUME_TYPE" '^[a-z0-9]{1,16}$'
  [[ -z "$NODE_NAME" ]] || require_match "--node-name" "$NODE_NAME" '^[A-Za-z0-9]([-A-Za-z0-9.]{0,251}[A-Za-z0-9])?$'
  [[ -z "$INSTANCE_NAME" ]] || require_match "--instance-name" "$INSTANCE_NAME" '^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$'
  require_match "--rpc-user" "$RPC_USER" '^[A-Za-z0-9._-]{1,128}$'
  require_match "RPC password" "$RPC_PASSWORD" '^[A-Za-z0-9._-]{1,128}$'
  require_match "--dogecoin-image" "$DOGECOIN_IMAGE" '^[A-Za-z0-9][A-Za-z0-9._/:@-]{0,511}$'
  require_match "--dogecoind-bin" "$DOGECOIND_BIN" '^[A-Za-z0-9._/-]{1,512}$'
  require_match "--wallet-file" "$WALLET_FILE" '^[A-Za-z0-9._/-]{0,255}$'
  require_match "--chain-subdir" "$CHAIN_SUBDIR" '^[A-Za-z0-9_-]{0,64}$'
  for value in "$IOPS" "$THROUGHPUT" "$RPC_PORT" "$P2P_PORT" "$FORK_HEIGHT" "$DBCACHE" \
    "$MAXMEMPOOL" "$RPC_WORKQUEUE" "$RPC_THREADS" "$WALLET_KEYPOOL"; do
    require_match "numeric option" "$value" "$number"
  done
  if [[ -n "$SCAN_THREADS" ]]; then
    require_match "--scan-threads" "$SCAN_THREADS" '^([1-9]|[1-5][0-9]|6[0-4])$'
  fi
  for value in "$USE_SNAPSHOT" "$DEFER_CHAINSTATE_FLUSH" "$FAST_BLOCK_INDEX_CANDIDATES" \
    "$INSTANT_MINING" "$SUPPRESS_IBD_LOGS" "$SKIP_VERSIONBITS_WARNINGS" "$STARTUP_CUT" \
    "$TRUST_STARTUP_CUT" "$SKIP_WALLET_RESCAN" "$MEMORY_ONLY_WALLET" "$DISABLE_WALLET"; do
    require_match "0/1 option" "$value" "$flag"
  done
}

die() {
  log "$*"
  exit 1
}

configure_aws_region() {
  if [[ -n "${AVAILABILITY_ZONE:-}" ]]; then
    local derived_region
    if ! derived_region="$(region_from_availability_zone "$AVAILABILITY_ZONE")"; then
      [[ -n "${AWS_REGION_RESOLVED:-}" ]] || die "AWS_REGION/AWS_DEFAULT_REGION is required for non-standard availability zone ${AVAILABILITY_ZONE}"
      return 0
    fi
    if [[ -n "${AWS_REGION_RESOLVED:-}" && "$AWS_REGION_RESOLVED" != "$derived_region" ]]; then
      die "AWS region ${AWS_REGION_RESOLVED} does not match availability zone ${AVAILABILITY_ZONE} (expected ${derived_region})"
    fi
    AWS_REGION_RESOLVED="$derived_region"
  fi

  if [[ -n "${AWS_REGION_RESOLVED:-}" ]]; then
    export AWS_REGION="$AWS_REGION_RESOLVED"
    export AWS_DEFAULT_REGION="$AWS_REGION_RESOLVED"
  else
    die "AWS region is required; pass --availability-zone or set AWS_REGION/AWS_DEFAULT_REGION"
  fi
}

region_from_availability_zone() {
  local az="$1"
  if [[ "$az" =~ ^([a-z]{2}(-gov)?-[a-z]+-[0-9]+)[a-z]$ ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
    return 0
  fi
  return 1
}

configure_resource_scope() {
  if [[ "$COMMAND" == "delete" && "$LEGACY_UNSCOPED_VOLUME" == "1" ]]; then
    RESOURCE_SCOPE=""
    return 0
  fi
  if [[ -z "${RESOURCE_SCOPE:-}" ]]; then
    if [[ "$COMMAND" == "delete" ]]; then
      die "delete requires --resource-scope, SHADOWFORK_RESOURCE_SCOPE, or CLUSTER_NAME"
    fi
    RESOURCE_SCOPE="orchestrator-${NAMESPACE}"
  fi
  [[ -n "${RESOURCE_SCOPE:-}" ]] || die "could not derive ShadowForkScope; set SHADOWFORK_RESOURCE_SCOPE or CLUSTER_NAME"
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
  local attempts="${2:-90}"
  local force_attachment_after="${3:-15}"
  local forced_attachments=0

  for attempt in $(seq 1 "$attempts"); do
    local state
    if ! state="$(
      aws_ec2 describe-volumes \
        --volume-ids "$volume_id" \
        --query 'Volumes[0].State' \
        --output text 2>&1
    )"; then
      if grep -q 'InvalidVolume.NotFound' <<<"$state"; then
        return 0
      fi
      log "failed to query EBS volume ${volume_id} on attempt ${attempt}/${attempts}: ${state}"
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
      in-use)
        if [[ "$forced_attachments" == "0" && "$attempt" -ge "$force_attachment_after" ]]; then
          delete_volumeattachments_for_pv || log "VolumeAttachment cleanup did not detach ${volume_id}; continuing delete wait"
          forced_attachments=1
        fi
        sleep 2
        ;;
      creating)
        sleep 2
        ;;
      *)
        log "unexpected EBS volume state for ${volume_id} on attempt ${attempt}/${attempts}: ${state}"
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

delete_namespaced_resources_by_label() {
  local kind="$1"
  local selector="$2"
  local attempts="${3:-60}"
  local json
  [[ -n "$selector" ]] || {
    log "refusing namespaced ${kind} label sweep with empty selector"
    return 1
  }

  if ! json="$(kubectl -n "$NAMESPACE" get "$kind" -l "$selector" -o json 2>&1)"; then
    log "failed to list namespaced ${kind} with selector ${selector}: ${json}"
    return 1
  fi
  if ! printf '%s' "$json" | jq -e '.items | type == "array"' >/dev/null; then
    log "unexpected namespaced ${kind} list JSON for selector ${selector}"
    return 1
  fi
  local names_json
  if ! names_json="$(printf '%s' "$json" | jq -r '.items[].metadata.name' 2>&1)"; then
    log "failed to parse namespaced ${kind} list for selector ${selector}: ${names_json}"
    return 1
  fi
  local names=()
  [[ -z "$names_json" ]] || mapfile -t names <<<"$names_json"
  for name in "${names[@]}"; do
    delete_namespaced_resource "$kind" "$name" "$attempts" || return 1
  done
}

delete_cluster_resources_by_label() {
  local kind="$1"
  local selector="$2"
  local attempts="${3:-60}"
  local json
  [[ -n "$selector" ]] || {
    log "refusing cluster ${kind} label sweep with empty selector"
    return 1
  }

  if ! json="$(kubectl get "$kind" -l "$selector" -o json 2>&1)"; then
    log "failed to list cluster ${kind} with selector ${selector}: ${json}"
    return 1
  fi
  if ! printf '%s' "$json" | jq -e '.items | type == "array"' >/dev/null; then
    log "unexpected cluster ${kind} list JSON for selector ${selector}"
    return 1
  fi
  local names_json
  if ! names_json="$(printf '%s' "$json" | jq -r '.items[].metadata.name' 2>&1)"; then
    log "failed to parse cluster ${kind} list for selector ${selector}: ${names_json}"
    return 1
  fi
  local names=()
  [[ -z "$names_json" ]] || mapfile -t names <<<"$names_json"
  for name in "${names[@]}"; do
    delete_cluster_resource "$kind" "$name" "$attempts" || return 1
  done
}

delete_pods_using_pvc() {
  [[ -n "${PVC_NAME:-}" ]] || return 0

  local json
  if ! json="$(kubectl -n "$NAMESPACE" get pods -o json 2>&1)"; then
    log "failed to list pods while looking for PVC ${PVC_NAME}: ${json}"
    return 1
  fi
  if ! printf '%s' "$json" | jq -e '.items | type == "array"' >/dev/null; then
    log "unexpected pod list JSON while looking for PVC ${PVC_NAME}"
    return 1
  fi
  local names_json
  if ! names_json="$(
    printf '%s' "$json" \
      | jq -r --arg pvc "$PVC_NAME" '
          .items[]
          | select(any(.spec.volumes[]?; .persistentVolumeClaim.claimName == $pvc))
          | .metadata.name
        ' 2>&1
  )"; then
    log "failed to parse pod list while looking for PVC ${PVC_NAME}: ${names_json}"
    return 1
  fi
  local names=()
  [[ -z "$names_json" ]] || mapfile -t names <<<"$names_json"

  for name in "${names[@]}"; do
    delete_namespaced_resource pod "$name" 60 || return 1
  done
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
  [[ -n "${PV_NAME:-}${VOLUME_ID:-}" ]] || return 0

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
      | jq -r --arg pv "${PV_NAME:-}" --arg volume "$VOLUME_ID" '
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
    log "deleting stale VolumeAttachment ${name} for ${PV_NAME:-$VOLUME_ID}"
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

add_volume_id() {
  local volume_id="$1"
  [[ -n "$volume_id" ]] || return 0
  for existing in ${VOLUME_IDS[@]+"${VOLUME_IDS[@]}"}; do
    [[ "$existing" == "$volume_id" ]] && return 0
  done
  VOLUME_IDS+=("$volume_id")
}

collect_tagged_volume_ids() {
  [[ -n "${INSTANCE_ID:-}" ]] || return 0

  local ids
  local filters=(
    "Name=tag:ShadowForkInstanceId,Values=${INSTANCE_ID}"
    "Name=status,Values=creating,available,in-use,deleting,error"
  )
  if [[ -n "${RESOURCE_SCOPE:-}" ]]; then
    filters+=("Name=tag:ShadowForkScope,Values=${RESOURCE_SCOPE}")
  elif [[ "$LEGACY_UNSCOPED_VOLUME" != "1" ]]; then
    log "refusing unscoped EBS volume query without legacy cleanup mode"
    return 1
  fi
  if ! ids="$(
    aws_ec2 describe-volumes \
      --filters "${filters[@]}" \
      --query 'Volumes[].VolumeId' \
      --output text 2>&1
  )"; then
    log "failed to query tagged EBS volumes for ${INSTANCE_ID}: ${ids}"
    return 1
  fi
  if [[ -z "$ids" && -n "${RESOURCE_SCOPE:-}" ]]; then
    local drift_ids
    if ! drift_ids="$(
      aws_ec2 describe-volumes \
        --filters \
          "Name=tag:ShadowForkInstanceId,Values=${INSTANCE_ID}" \
          "Name=status,Values=creating,available,in-use,deleting,error" \
        --query 'Volumes[].VolumeId' \
        --output text 2>&1
    )"; then
      log "failed to query fallback EBS volumes for ${INSTANCE_ID}: ${drift_ids}"
      return 1
    fi
    if [[ -n "$drift_ids" ]]; then
      log "found EBS volumes for ${INSTANCE_ID} outside ShadowForkScope=${RESOURCE_SCOPE}: ${drift_ids}"
      return 1
    fi
  fi
  local status=0
  for volume_id in $ids; do
    [[ "$volume_id" == vol-* ]] || continue
    if [[ -z "${RESOURCE_SCOPE:-}" && "$LEGACY_UNSCOPED_VOLUME" == "1" ]]; then
      if direct_volume_id_is_shadowfork_scoped "$volume_id"; then
        add_volume_id "$volume_id"
      else
        status=1
      fi
    else
      add_volume_id "$volume_id"
    fi
  done
  return "$status"
}

direct_volume_id_is_shadowfork_scoped() {
  local volume_id="$1"
  [[ -n "$volume_id" ]] || return 1
  [[ -n "${INSTANCE_ID:-}" ]] || {
    log "refusing direct EBS volume delete without --instance-id"
    return 1
  }

  local tags
  if ! tags="$(
    aws_ec2 describe-volumes \
      --volume-ids "$volume_id" \
      --query 'Volumes[0].Tags' \
      --output json 2>&1
  )"; then
    if grep -q 'InvalidVolume.NotFound' <<<"$tags"; then
      return 0
    fi
    log "failed to verify tags for direct EBS volume ${volume_id}: ${tags}"
    return 1
  fi

  if jq -e --arg id "$INSTANCE_ID" --arg scope "$RESOURCE_SCOPE" --arg legacy "$LEGACY_UNSCOPED_VOLUME" '
      (. // []) as $tags
      | ($tags | map(select(.Key == "ShadowForkInstanceId")) | .[0].Value) == $id
      and (
        ($tags | map(select(.Key == "ShadowForkScope")) | .[0].Value) == $scope
        or ($legacy == "1" and (($tags | map(select(.Key == "ShadowForkScope")) | length) == 0))
      )
    ' <<<"$tags" >/dev/null; then
    if [[ "$LEGACY_UNSCOPED_VOLUME" == "1" ]]; then
      log "allowing legacy unscoped EBS volume delete for ${volume_id}"
    fi
    return 0
  fi

  log "refusing to delete direct EBS volume ${volume_id}: missing expected ShadowForkInstanceId/ShadowForkScope tags"
  return 1
}

cleanup_kubernetes_resources() {
  local status=0
  local selector=""
  if [[ -n "${INSTANCE_ID:-}" ]]; then
    selector="shadowfork-instance-id=${INSTANCE_ID}"
  fi

  if [[ -n "$selector" ]]; then
    delete_namespaced_resources_by_label pod "$selector" 60 || status=1
  fi
  delete_namespaced_resource pod "${POD_NAME:-}" 60 || status=1
  delete_pods_using_pvc || status=1

  if [[ -n "$selector" ]]; then
    delete_namespaced_resources_by_label service "$selector" 15 || status=1
  fi
  delete_namespaced_resource service "${SERVICE_NAME:-}" 15 || status=1

  if [[ -n "$selector" ]]; then
    if ! delete_namespaced_resources_by_label persistentvolumeclaim "$selector" 60; then
      delete_volumeattachments_for_pv || {
        log "failed to cleanup VolumeAttachments while retrying PVC label delete"
        status=1
      }
      delete_namespaced_resources_by_label persistentvolumeclaim "$selector" 30 || status=1
    fi
  fi
  if ! delete_namespaced_resource persistentvolumeclaim "${PVC_NAME:-}" 60; then
    delete_volumeattachments_for_pv || {
      log "failed to cleanup VolumeAttachments while retrying PVC delete"
      status=1
    }
    delete_namespaced_resource persistentvolumeclaim "${PVC_NAME:-}" 30 || status=1
  fi

  delete_volumeattachments_for_pv || status=1

  if [[ -n "$selector" ]]; then
    delete_cluster_resources_by_label persistentvolume "$selector" 60 || status=1
  fi
  delete_cluster_resource persistentvolume "${PV_NAME:-}" 60 || status=1

  return "$status"
}

cleanup_volumes() {
  local status=0
  VOLUME_IDS=()
  if [[ -n "${VOLUME_ID:-}" ]]; then
    if direct_volume_id_is_shadowfork_scoped "$VOLUME_ID"; then
      add_volume_id "$VOLUME_ID"
    else
      status=1
    fi
  fi
  collect_tagged_volume_ids || status=1

  local original_volume_id="$VOLUME_ID"
  for volume_id in ${VOLUME_IDS[@]+"${VOLUME_IDS[@]}"}; do
    VOLUME_ID="$volume_id"
    delete_volumeattachments_for_pv || status=1
  done
  VOLUME_ID="$original_volume_id"

  for volume_id in ${VOLUME_IDS[@]+"${VOLUME_IDS[@]}"}; do
    log "deleting EBS volume ${volume_id}"
    delete_volume_with_wait "$volume_id" 90 15 || status=1
  done

  return "$status"
}

cleanup_all_resources() {
  local status=0
  cleanup_kubernetes_resources || status=1
  cleanup_volumes || status=1
  return "$status"
}

partial_state_json() {
  jq -cn \
    --arg namespace "$NAMESPACE" \
    --arg service_name "$SERVICE_NAME" \
    --arg pod_name "$POD_NAME" \
    --arg pvc_name "$PVC_NAME" \
    --arg pv_name "$PV_NAME" \
    --arg volume_id "$VOLUME_ID" \
    --arg availability_zone "$AVAILABILITY_ZONE" \
    --arg resource_scope "$RESOURCE_SCOPE" \
    --arg rpc_host "${SERVICE_NAME}.${NAMESPACE}.svc.cluster.local" \
    --argjson base_height "${BASE_HEIGHT:-null}" \
    'def nonempty($value): if ($value | length) > 0 then $value else null end;
    {
      namespace: nonempty($namespace),
      service_name: nonempty($service_name),
      pod_name: nonempty($pod_name),
      pvc_name: nonempty($pvc_name),
      pv_name: nonempty($pv_name),
      volume_id: nonempty($volume_id),
      availability_zone: nonempty($availability_zone),
      resource_scope: nonempty($resource_scope),
      rpc_host: nonempty($rpc_host),
      base_height: $base_height
    }'
}

write_state_file() {
  [[ -n "${STATE_FILE:-}" ]] || return 0
  local dir
  dir="$(dirname "$STATE_FILE")"
  mkdir -p "$dir"
  local tmp
  tmp="${STATE_FILE}.tmp"
  partial_state_json >"$tmp"
  mv "$tmp" "$STATE_FILE"
}

cleanup_create_failure() {
  local exit_status=$?
  trap - EXIT
  if [[ "$exit_status" -ne 0 ]]; then
    log "create failed with status ${exit_status}; cleaning up partial resources"
    if ! cleanup_all_resources; then
      log "cleanup after create failure failed; inspect Kubernetes resources and EBS volumes tagged ShadowForkInstanceId=${INSTANCE_ID}"
      local partial_state
      if partial_state="$(partial_state_json 2>/dev/null)"; then
        printf 'PARTIAL_STATE_JSON=%s\n' "$partial_state" >&2
      else
        log "failed to render partial state JSON for ${INSTANCE_ID}"
      fi
    fi
  fi
  exit "$exit_status"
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
    --scan-threads) SCAN_THREADS="$2"; shift 2 ;;
    --use-snapshot) USE_SNAPSHOT="$2"; shift 2 ;;
    --defer-chainstate-flush) DEFER_CHAINSTATE_FLUSH="$2"; shift 2 ;;
    --fast-block-index-candidates) FAST_BLOCK_INDEX_CANDIDATES="$2"; shift 2 ;;
    --instant-mining) INSTANT_MINING="$2"; shift 2 ;;
    --skip-rewind) shift 2 ;; # removed from dogecoind; accepted and ignored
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
    --forward-loadblock-path) FORWARD_LOADBLOCK_PATH="$2"; shift 2 ;;
    --expected-base-height) EXPECTED_BASE_HEIGHT="$2"; shift 2 ;;
    --state-file) STATE_FILE="$2"; shift 2 ;;
    --service-name) SERVICE_NAME="$2"; shift 2 ;;
    --pod-name) POD_NAME="$2"; shift 2 ;;
    --pvc-name) PVC_NAME="$2"; shift 2 ;;
    --pv-name) PV_NAME="$2"; shift 2 ;;
    --volume-id) VOLUME_ID="$2"; shift 2 ;;
    --resource-scope) RESOURCE_SCOPE="$2"; shift 2 ;;
    --legacy-unscoped-volume) LEGACY_UNSCOPED_VOLUME=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

[[ -n "$COMMAND" ]] || { usage; exit 1; }

# Validate caller-supplied values before any aws/kubectl call.
validate_resource_scope
if [[ "$COMMAND" == "create" ]]; then
  [[ -n "$PREPARED_SNAPSHOT_ID" ]] || die "--prepared-snapshot-id is required"
  [[ -n "$AVAILABILITY_ZONE" ]] || die "--availability-zone is required"
  [[ -n "$INSTANCE_ID" ]] || die "--instance-id is required"
  [[ -n "$RPC_PORT" ]] || die "--rpc-port is required"
  [[ -n "$P2P_PORT" ]] || die "--p2p-port is required"
  [[ -n "$RPC_USER" ]] || die "--rpc-user is required"
  [[ -n "$RPC_PASSWORD" ]] || die "PREPARED_VOLUME_RPC_PASSWORD (or --rpc-password) is required"
  [[ -n "$DOGECOIN_IMAGE" ]] || die "--dogecoin-image or PREPARED_VOLUME_IMAGE is required"
  validate_create_inputs
fi

require_cmd aws
require_cmd jq
require_cmd kubectl
configure_aws_region
configure_resource_scope
validate_resource_scope

if [[ "$COMMAND" == "delete" ]]; then
  if [[ -z "${SERVICE_NAME}${POD_NAME}${PVC_NAME}${PV_NAME}${VOLUME_ID}${INSTANCE_ID}" ]]; then
    die "delete requires at least one resource name, --volume-id, or --instance-id"
  fi

  cleanup_all_resources
  exit "$?"
fi

if [[ -n "$FORWARD_LOADBLOCK_PATH" && ! -s "$FORWARD_LOADBLOCK_PATH" ]]; then
  die "--forward-loadblock-path must point to a non-empty file"
fi
if [[ -n "$EXPECTED_BASE_HEIGHT" && ! "$EXPECTED_BASE_HEIGHT" =~ ^[0-9]+$ ]]; then
  die "--expected-base-height must be a non-negative integer"
fi
FORWARD_LOADBLOCK_REQUIRED=0
if [[ -n "$FORWARD_LOADBLOCK_PATH" ]]; then
  FORWARD_LOADBLOCK_REQUIRED=1
fi

if [[ -z "$NODE_NAME" ]]; then
  NODE_NAME="$(detect_node_name "$AVAILABILITY_ZONE")"
fi
[[ -n "$NODE_NAME" ]] || die "could not detect a Ready node in availability zone $AVAILABILITY_ZONE"
require_match "node name" "$NODE_NAME" '^[A-Za-z0-9]([-A-Za-z0-9.]{0,251}[A-Za-z0-9])?$'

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
  --output json
)
# JSON (not AWS shorthand) so no tag value can add or change other tags.
tag_specifications="$(jq -cn \
  --arg name "${INSTANCE_NAME:-$INSTANCE_ID}" \
  --arg id "$INSTANCE_ID" \
  --arg scope "$RESOURCE_SCOPE" \
  '[{ResourceType: "volume", Tags: [
      {Key: "Name", Value: $name},
      {Key: "ShadowForkInstanceId", Value: $id},
      {Key: "ShadowForkScope", Value: $scope}]}]')"
create_volume_args+=(--tag-specifications "$tag_specifications")
case "$VOLUME_TYPE" in
  gp3)
    create_volume_args+=(--iops "$IOPS" --throughput "$THROUGHPUT")
    ;;
  io1|io2)
    create_volume_args+=(--iops "$IOPS")
    ;;
esac
CREATE_VOLUME_JSON="$(aws_ec2 create-volume "${create_volume_args[@]}")"
VOLUME_ID="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.VolumeId')"
VOLUME_SIZE_GIB="$(printf '%s' "$CREATE_VOLUME_JSON" | jq -r '.Size')"
[[ -n "$VOLUME_ID" && "$VOLUME_ID" != "null" ]] || die "failed to create volume"
write_state_file
aws_ec2 wait volume-available --volume-ids "$VOLUME_ID"

cat <<EOF | kubectl -n "$NAMESPACE" apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${PV_NAME}
  labels:
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-volume
    shadowfork-instance-id: "${INSTANCE_ID}"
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
  labels:
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-volume
    shadowfork-instance-id: "${INSTANCE_ID}"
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
  labels:
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-volume
    shadowfork-instance-id: "${INSTANCE_ID}"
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
    app.kubernetes.io/name: dogecoin-shadowfork
    app.kubernetes.io/component: prepared-volume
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
          # Keep this height-selection logic in sync with scripts/prepared_volume_height_selection_test.sh.
          requested_height="${FORK_HEIGHT}"
          expected_base_height="${EXPECTED_BASE_HEIGHT}"
          forward_loadblock_required="${FORWARD_LOADBLOCK_REQUIRED}"
          base_height="\${requested_height}"
          meta_height=""
          requires_meta_height=0
          if [[ -z "\${requested_height}" || "\${requested_height}" == "0" || -n "\${expected_base_height}" || "\${forward_loadblock_required}" == "1" ]]; then
            requires_meta_height=1
          fi
          if [[ -f /data/shadowfork-base.json ]]; then
            meta_height="\$(grep -o '"height"[[:space:]]*:[[:space:]]*[0-9]\+' /data/shadowfork-base.json | head -n1 | sed -E 's/[^0-9]//g' || true)"
            if [[ -z "\${meta_height}" || "\${meta_height}" == "0" || ! "\${meta_height}" =~ ^[0-9]+$ ]]; then
              if [[ "\${requires_meta_height}" == "1" ]]; then
                echo "Invalid prepared snapshot metadata: /data/shadowfork-base.json must contain a positive integer height for auto-height, expected-base, or forward-import startup." >&2
              fi
              meta_height=""
            fi
          fi
          if [[ -n "\${expected_base_height}" && "\${meta_height:-}" != "\${expected_base_height}" ]]; then
            echo "Prepared snapshot base height \${meta_height:-missing} does not match expected \${expected_base_height}; waiting for orchestrator cleanup." >&2
          fi
          if [[ -z "\${base_height}" || "\${base_height}" == "0" ]]; then
            base_height="\${meta_height:-0}"
          elif [[ "\${requested_height}" =~ ^[0-9]+$ && "\${meta_height:-}" =~ ^[0-9]+$ && "\${meta_height}" != "0" ]] && (( requested_height < meta_height )); then
            echo "Requested fork height \${requested_height} is below prepared base height \${meta_height}; starting at prepared base height." >&2
            base_height="\${meta_height}"
          elif [[ "\${requested_height}" =~ ^[0-9]+$ && "\${meta_height:-}" =~ ^[0-9]+$ && "\${meta_height}" != "0" ]] && (( requested_height > meta_height )); then
            echo "Requested fork height \${requested_height} is above prepared base height \${meta_height}; starting at prepared base so the orchestrator can import source blocks forward." >&2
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
          # Keep this legacy check in sync with scripts/prepared_volume_legacy_conf_test.sh.
          if [[ -f /data/dogecoin.conf ]] && grep -qxF '# Shadow fork configuration (auto-generated)' /data/dogecoin.conf && ! grep -qxF '# shadow-orchestrator-config-version=2' /data/dogecoin.conf; then
            echo "This volume was started by an older shadow fork runtime and cannot be restarted safely with this dogecoind; delete and recreate the instance." >&2
            exit 1
          fi
          # The conf holds rpcpassword: keep it owner-only, also when it already exists.
          if [[ -e /data/dogecoin.conf ]]; then
            chmod 600 /data/dogecoin.conf
          fi
          umask 077
          cat > /data/dogecoin.conf <<CONF
          # shadow-orchestrator-config-version=2
          # Shadow fork configuration (auto-generated)
          shadowfork=1
          \$([[ "\${base_height}" =~ ^[1-9][0-9]*$ ]] && printf 'shadowforkheight=%s' "\${base_height}")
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
          loadblock_args=()
          if [[ "\${forward_loadblock_required}" == "1" ]]; then
            echo "Waiting for prepared forward loadblock file at /data/shadowfork-forward.dat" >&2
            deadline=\$((SECONDS + 900))
            while [[ ! -s /data/shadowfork-forward.dat ]]; do
              if (( SECONDS >= deadline )); then
                echo "Timed out waiting for /data/shadowfork-forward.dat" >&2
                exit 1
              fi
              sleep 1
            done
            loadblock_args+=("-loadblock=/data/shadowfork-forward.dat")
          fi
          for candidate in "\${dogecoind_bin}" /usr/local/bin/dogecoind /opt/dogecoin/bin/dogecoind; do
            if [[ -x "\${candidate}" ]]; then
              capabilities="\$("\${candidate}" -version | sed -n 's/^Shadow fork capabilities: //p')"
              for token in shadowfork-flags-v2 shadowfork-cut-v1; do
                if [[ " \${capabilities} " != *" \${token} "* ]]; then
                  echo "\${candidate} does not advertise shadow fork capability \${token}; use an image built from DogeOS69/dogecoin feat/shadow with --enable-shadowfork" >&2
                  exit 1
                fi
              done
              if [[ ! "\${base_height}" =~ ^[1-9][0-9]*$ ]]; then
                if [[ " \${capabilities} " == *" shadowfork-cut-tip-v1 "* ]]; then
                  printf 'shadowforkheight=tip\n' >> /data/dogecoin.conf
                else
                  echo "\${candidate} does not advertise shadowfork-cut-tip-v1; starting auto-height without a recorded cut; upgrade the binary to erase inherited branches above the tip" >&2
                fi
              fi
              # The block-index snapshot (/data/shadow-snapshots/<chain>/blockindex.dat,
              # copied into the prepared base) needs format-3 support; an older binary
              # starts with it off, whatever the conf says (argv wins over the conf).
              snapshot_args=()
              if [[ " \${capabilities} " == *" shadowfork-snapshot-v3 "* ]]; then
                snapshot_args+=("-shadowforksnapshotroot=/data/shadow-snapshots")
                if [[ -n "${SCAN_THREADS}" ]]; then
                  printf 'shadowforkscanthreads=%s\n' '${SCAN_THREADS}' >> /data/dogecoin.conf
                fi
              elif [[ "${USE_SNAPSHOT}" == "1" ]]; then
                echo "\${candidate} does not advertise shadowfork-snapshot-v3; starting without the block-index snapshot" >&2
                snapshot_args+=("-shadowforkusesnapshot=0")
              fi
              exec "\${candidate}" -datadir=/data -daemon=0 -maxconnections=0 "\${snapshot_args[@]}" "\${loadblock_args[@]}"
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

REQUIRES_PROBED_BASE_HEIGHT=0
if [[ -z "$FORK_HEIGHT" || "$FORK_HEIGHT" == "0" || -n "$EXPECTED_BASE_HEIGHT" || "$FORWARD_LOADBLOCK_REQUIRED" == "1" ]]; then
  REQUIRES_PROBED_BASE_HEIGHT=1
fi

if ! BASE_HEIGHT="$(
  kubectl -n "$NAMESPACE" exec "$POD_NAME" -- env REQUIRES_META_HEIGHT="$REQUIRES_PROBED_BASE_HEIGHT" bash -lc '
    set -euo pipefail
    requires_meta_height="${REQUIRES_META_HEIGHT:-0}"
    if [[ ! -f /data/shadowfork-base.json ]]; then
      if [[ "$requires_meta_height" == "1" ]]; then
        echo "Invalid prepared snapshot metadata: /data/shadowfork-base.json must contain a positive integer height for auto-height, expected-base, or forward-import startup." >&2
      fi
      exit 0
    fi
    base_height="$(grep -o "\"height\"[[:space:]]*:[[:space:]]*[0-9]\+" /data/shadowfork-base.json | head -n1 | sed -E "s/[^0-9]//g" || true)"
    if [[ -z "$base_height" || "$base_height" == "0" || ! "$base_height" =~ ^[0-9]+$ ]]; then
      if [[ "$requires_meta_height" == "1" ]]; then
        echo "Invalid prepared snapshot metadata: /data/shadowfork-base.json must contain a positive integer height for auto-height, expected-base, or forward-import startup." >&2
      fi
      exit 0
    fi
    printf "%s" "$base_height"
  ' | tr -d '\r\n'
)"; then
  echo "Failed to probe prepared snapshot base height from pod ${POD_NAME}" >&2
  exit 1
fi

if [[ -n "$EXPECTED_BASE_HEIGHT" && "$BASE_HEIGHT" != "$EXPECTED_BASE_HEIGHT" ]]; then
  log "prepared snapshot base height ${BASE_HEIGHT:-missing} does not match expected ${EXPECTED_BASE_HEIGHT}; returning partial state for orchestrator cleanup"
  write_state_file
  printf '%s\n' "$(partial_state_json)"
  trap - EXIT
  exit 0
fi

if [[ -n "$FORWARD_LOADBLOCK_PATH" ]]; then
  log "copying forward loadblock file into ${POD_NAME}"
  kubectl -n "$NAMESPACE" cp "$FORWARD_LOADBLOCK_PATH" "${POD_NAME}:/data/shadowfork-forward.dat.tmp" -c dogecoind >/dev/null
  kubectl -n "$NAMESPACE" exec "$POD_NAME" -c dogecoind -- mv /data/shadowfork-forward.dat.tmp /data/shadowfork-forward.dat >/dev/null
fi

write_state_file
printf '%s\n' "$(partial_state_json)"
trap - EXIT
