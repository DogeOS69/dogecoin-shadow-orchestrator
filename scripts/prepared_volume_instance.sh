#!/usr/bin/env bash
set -euo pipefail

AWS_PAGER=""

COMMAND=""
NAMESPACE="default"
NETWORK="test"
PREPARED_SNAPSHOT_ID=""
AVAILABILITY_ZONE=""
AWS_REGION_RESOLVED="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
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
    RESOURCE_SCOPE="$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
  fi
  [[ -n "${RESOURCE_SCOPE:-}" ]] || die "could not derive ShadowForkScope; set SHADOWFORK_RESOURCE_SCOPE or CLUSTER_NAME"
}

aws_ec2() {
  aws ec2 --region "$AWS_REGION_RESOLVED" "$@"
}

retryable_describe_volume_error() {
  local output="$1"
  grep -Eq 'An error occurred \((InvalidVolume\.NotFound|RequestLimitExceeded|Throttl[^)]*|RequestTimeout|ServiceUnavailable|InternalError|InternalFailure)\)' <<<"$output"
}

retryable_kubectl_get_error() {
  local output="$1"
  grep -Eiq 'timeout|temporarily unavailable|too many requests|service unavailable|internal error|connection refused|connection reset|tls handshake timeout|i/o timeout' <<<"$output"
}

wait_volume_available() {
  local volume_id="$1"
  local attempts="${2:-300}"
  local last_observed=""

  for attempt in $(seq 1 "$attempts"); do
    local state
    if ! state="$(
      aws_ec2 describe-volumes \
        --volume-ids "$volume_id" \
        --query 'Volumes[0].State' \
        --output text 2>&1
    )"; then
      if grep -qF 'InvalidVolume.NotFound' <<<"$state"; then
        last_observed="query returned InvalidVolume.NotFound: ${state}"
        log "EBS volume ${volume_id} is not visible yet on availability attempt ${attempt}/${attempts}: ${state}"
        sleep 2
        continue
      fi
      if ! retryable_describe_volume_error "$state"; then
        die "failed to query EBS volume ${volume_id} while waiting for availability: ${state}"
      fi
      last_observed="query failed: ${state}"
      log "transient EBS volume query failure for ${volume_id} on availability attempt ${attempt}/${attempts}: ${state}"
      sleep 2
      continue
    fi

    case "$state" in
      ""|"None"|"null")
        die "EBS volume ${volume_id} returned empty state while waiting for availability"
        ;;
      available)
        return 0
        ;;
      creating)
        last_observed="state: ${state}"
        sleep 2
        ;;
      deleting|deleted|error)
        die "EBS volume ${volume_id} reached state ${state} while waiting for availability"
        ;;
      *)
        last_observed="unexpected state: ${state}"
        log "unexpected EBS volume state for ${volume_id} on availability attempt ${attempt}/${attempts}: ${state}"
        sleep 2
        ;;
    esac
  done

  die "EBS volume ${volume_id} did not become available within $((attempts * 2))s; last observed ${last_observed:-none}"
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
  local last_observed=""
  local detach_error=""

  for attempt in $(seq 1 "$attempts"); do
    local state
    if ! state="$(
      aws_ec2 describe-volumes \
        --volume-ids "$volume_id" \
        --query 'Volumes[0].State' \
        --output text 2>&1
    )"; then
      if grep -qF 'InvalidVolume.NotFound' <<<"$state"; then
        return 0
      fi
      if ! retryable_describe_volume_error "$state"; then
        log "failed to query EBS volume ${volume_id} during delete wait: ${state}"
        return 1
      fi
      last_observed="query failed: ${state}"
      log "transient EBS volume query failure for ${volume_id} on delete attempt ${attempt}/${attempts}: ${state}"
      sleep 2
      continue
    fi

    case "$state" in
      ""|"None"|"null")
        last_observed="empty state: ${state}"
        log "describe-volumes returned empty state for ${volume_id}; retrying"
        sleep 2
        ;;
      available)
        last_observed="state: ${state}"
        local delete_output
        if ! delete_output="$(aws_ec2 delete-volume --volume-id "$volume_id" 2>&1 >/dev/null)"; then
          if retryable_describe_volume_error "$delete_output"; then
            last_observed="delete failed: ${delete_output}"
            log "transient EBS delete failure for ${volume_id} on attempt ${attempt}/${attempts}: ${delete_output}"
            sleep 2
            continue
          fi
          log "failed to delete EBS volume ${volume_id}: ${delete_output}"
          return 1
        fi
        sleep 2
        ;;
      deleting)
        last_observed="state: ${state}"
        sleep 2
        ;;
      in-use)
        last_observed="state: ${state}"
        if [[ "$forced_attachments" == "0" && "$attempt" -ge "$force_attachment_after" ]]; then
          if ! delete_volumeattachments_for_pv; then
            detach_error="VolumeAttachment cleanup did not detach ${volume_id} on attempt ${attempt}/${attempts}"
            log "${detach_error}; continuing delete wait"
          fi
          forced_attachments=1
        fi
        sleep 2
        ;;
      creating)
        last_observed="state: ${state}"
        sleep 2
        ;;
      *)
        last_observed="unexpected state: ${state}"
        log "unexpected EBS volume state for ${volume_id} on attempt ${attempt}/${attempts}: ${state}"
        sleep 2
        ;;
    esac
  done

  log "EBS volume ${volume_id} was not deleted within $((attempts * 2))s; last observed ${last_observed:-none}${detach_error:+; last detach error: ${detach_error}}; may be leaked"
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

wait_for_pod_ready() {
  local pod_name="$1"
  local attempts="${2:-180}"
  local last_observed=""

  for _ in $(seq 1 "$attempts"); do
    local json
    if ! json="$(kubectl -n "$NAMESPACE" get pod "$pod_name" -o json 2>&1)"; then
      if kubectl_not_found "$pod_name" "$json"; then
        die "pod/${pod_name} disappeared while waiting for readiness"
      fi
      if ! retryable_kubectl_get_error "$json"; then
        die "failed to query pod/${pod_name} while waiting for readiness: ${json}"
      fi
      last_observed="query failed: ${json}"
      log "failed to query pod/${pod_name} while waiting for readiness: ${json}"
      sleep 1
      continue
    fi

    if jq -e '.metadata.deletionTimestamp != null' <<<"$json" >/dev/null; then
      die "pod/${pod_name} is terminating while waiting for readiness"
    fi

    local phase ready
    phase="$(jq -r '.status.phase // ""' <<<"$json")"
    ready="$(jq -r '.status.conditions[]? | select(.type == "Ready") | .status' <<<"$json" | head -n1)"
    if [[ "$ready" == "True" ]]; then
      return 0
    fi
    last_observed="phase=${phase:-unknown}, ready=${ready:-unknown}"
    case "$phase" in
      Failed|Succeeded)
        die "pod/${pod_name} reached phase ${phase} before becoming ready"
        ;;
    esac
    sleep 1
  done

  die "pod/${pod_name} did not become ready within ${attempts}s; last observed ${last_observed:-none}"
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
  if ((${#names[@]} > 0)); then
    for name in "${names[@]}"; do
      delete_namespaced_resource "$kind" "$name" "$attempts" || return 1
    done
  fi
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
  if ((${#names[@]} > 0)); then
    for name in "${names[@]}"; do
      delete_cluster_resource "$kind" "$name" "$attempts" || return 1
    done
  fi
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

  if ((${#names[@]} > 0)); then
    for name in "${names[@]}"; do
      delete_namespaced_resource pod "$name" 60 || return 1
    done
  fi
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

  if ((${#names[@]} > 0)); then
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
  fi
}

add_volume_id() {
  local volume_id="$1"
  [[ -n "$volume_id" ]] || return 0
  for existing in "${VOLUME_IDS[@]:-}"; do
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
    if grep -qF 'InvalidVolume.NotFound' <<<"$tags"; then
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
  if ((${#VOLUME_IDS[@]} > 0)); then
    for volume_id in "${VOLUME_IDS[@]}"; do
      VOLUME_ID="$volume_id"
      delete_volumeattachments_for_pv || status=1
    done
  fi
  VOLUME_ID="$original_volume_id"

  if ((${#VOLUME_IDS[@]} > 0)); then
    for volume_id in "${VOLUME_IDS[@]}"; do
      log "deleting EBS volume ${volume_id}"
      delete_volume_with_wait \
        "$volume_id" \
        "${PREPARED_VOLUME_DELETE_ATTEMPTS:-90}" \
        "${PREPARED_VOLUME_FORCE_ATTACHMENT_AFTER:-15}" || status=1
    done
  fi

  return "$status"
}

cleanup_all_resources() {
  local status=0
  cleanup_kubernetes_resources || status=1
  cleanup_volumes || status=1
  return "$status"
}

partial_state_json() {
  local partial_base_height="${BASE_HEIGHT:-null}"
  if [[ -z "$partial_base_height" || "$partial_base_height" == "null" ]]; then
    partial_base_height="null"
  elif ! [[ "$partial_base_height" =~ ^[0-9]+$ ]]; then
    log "ignoring non-numeric BASE_HEIGHT while rendering partial state: ${partial_base_height}"
    partial_base_height="null"
  fi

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
    --argjson base_height "$partial_base_height" \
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
    --resource-scope) RESOURCE_SCOPE="$2"; shift 2 ;;
    --legacy-unscoped-volume) LEGACY_UNSCOPED_VOLUME=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

[[ -n "$COMMAND" ]] || { usage; exit 1; }

require_cmd aws
require_cmd jq
require_cmd kubectl
configure_aws_region
configure_resource_scope

if [[ "$COMMAND" == "delete" ]]; then
  if [[ -z "${SERVICE_NAME}${POD_NAME}${PVC_NAME}${PV_NAME}${VOLUME_ID}${INSTANCE_ID}" ]]; then
    die "delete requires at least one resource name, --volume-id, or --instance-id"
  fi

  cleanup_all_resources
  exit "$?"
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
  --output json
)
volume_tags="[{Key=Name,Value=${INSTANCE_NAME:-$INSTANCE_ID}},{Key=ShadowForkInstanceId,Value=${INSTANCE_ID}}"
volume_tags="${volume_tags},{Key=ShadowForkScope,Value=${RESOURCE_SCOPE}}"
volume_tags="${volume_tags}]"
create_volume_args+=(--tag-specifications "ResourceType=volume,Tags=${volume_tags}")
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
wait_volume_available "$VOLUME_ID" 300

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
          requested_height="${FORK_HEIGHT}"
          base_height="\${requested_height}"
          meta_height=""
          if [[ -f /data/shadowfork-base.json ]]; then
            meta_height="\$(grep -o '"height"[[:space:]]*:[[:space:]]*[0-9]\+' /data/shadowfork-base.json | head -n1 | sed -E 's/[^0-9]//g' || true)"
          fi
          if [[ -z "\${base_height}" || "\${base_height}" == "0" ]]; then
            base_height="\${meta_height:-0}"
          elif [[ "\${requested_height}" =~ ^[0-9]+$ && "\${meta_height:-}" =~ ^[0-9]+$ && "\${meta_height}" != "0" ]] && (( requested_height < meta_height )); then
            echo "Requested fork height \${requested_height} is below prepared base height \${meta_height}; booting at prepared base so the orchestrator can clamp to the prepared snapshot height." >&2
            base_height="\${meta_height}"
          elif [[ "\${requested_height}" =~ ^[0-9]+$ && "\${meta_height:-}" =~ ^[0-9]+$ && "\${meta_height}" != "0" ]] && (( requested_height > meta_height )); then
            echo "Requested fork height \${requested_height} is above prepared base height \${meta_height}; booting at prepared base so the orchestrator can import source blocks forward." >&2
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

wait_for_pod_ready "$POD_NAME" 180

BASE_HEIGHT_OUTPUT=""
BASE_HEIGHT_STDERR="$(mktemp)"
if ! BASE_HEIGHT_OUTPUT="$(
  kubectl -n "$NAMESPACE" exec "$POD_NAME" -- bash -lc '
    set -euo pipefail
    if [[ ! -e /data/shadowfork-base.json ]]; then
      exit 0
    fi
    base_height="$(grep -o "\"height\"[[:space:]]*:[[:space:]]*[0-9]\+" /data/shadowfork-base.json | head -n1 | sed -E "s/[^0-9]//g" || true)"
    if [[ -z "$base_height" ]]; then
      echo "failed to parse height from /data/shadowfork-base.json" >&2
      exit 2
    fi
    printf "%s" "$base_height"
  ' 2>"$BASE_HEIGHT_STDERR"
)"; then
  BASE_HEIGHT_ERROR="$(cat "$BASE_HEIGHT_STDERR")"
  rm -f "$BASE_HEIGHT_STDERR"
  log "failed to inspect shadowfork-base.json in pod ${POD_NAME}: ${BASE_HEIGHT_ERROR}"
  printf 'PARTIAL_STATE_JSON=%s\n' "$(partial_state_json)" >&2
  exit 1
fi
BASE_HEIGHT_ERROR="$(cat "$BASE_HEIGHT_STDERR")"
rm -f "$BASE_HEIGHT_STDERR"
if [[ -n "$BASE_HEIGHT_ERROR" ]]; then
  log "shadowfork-base.json inspection stderr for pod ${POD_NAME}: ${BASE_HEIGHT_ERROR}"
fi
BASE_HEIGHT="$(printf '%s' "$BASE_HEIGHT_OUTPUT" | tr -d '\r\n')"

printf '%s\n' "$(partial_state_json)"
trap - EXIT
