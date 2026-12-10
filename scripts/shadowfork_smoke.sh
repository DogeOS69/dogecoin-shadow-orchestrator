#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
API_KEY="${API_KEY:-}"
KEEP_INSTANCE=0
NAME_PREFIX="smoke"
FORK_HEIGHT=""
SNAPSHOT_HEIGHT="${SNAPSHOT_HEIGHT:-${PREPARED_VOLUME_BASE_HEIGHT:-}}"
TIP_HEIGHT="${TIP_HEIGHT:-${SOURCE_TIP_HEIGHT:-}}"
STARTUP_TIMEOUT_SECS="${STARTUP_TIMEOUT_SECS:-}"
USE_REFLINKS=""
DISABLED_FEATURES=()
INSTANCE_ID=""
INSTANCE_NAME=""
CLEANUP_CHECKS="${CLEANUP_CHECKS:-auto}"
CLEANUP_TIMEOUT_SECS="${CLEANUP_TIMEOUT_SECS:-180}"
CLEANUP_POLL_SECS="${CLEANUP_POLL_SECS:-5}"
KUBE_NAMESPACE="${KUBE_NAMESPACE:-shadowfork}"
RECORDED_PV_NAMES=()
RECORDED_VOLUME_IDS=()
AWS_REGION_RESOLVED="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"

usage() {
  cat <<'EOF'
Usage: shadowfork_smoke.sh [options]

End-to-end smoke test for the shadowfork orchestrator API.

What it covers:
  - create a fork
  - verify RPC is reachable
  - mine blocks
  - send DOGE and confirm it
  - spend a P2SH multisig UTXO through the sentinel-signature send API
  - delete the fork

Options:
  --base-url URL             Orchestrator base URL (default: http://127.0.0.1:8080)
  --api-key KEY              Optional X-Api-Key header
  --name-prefix PREFIX       Instance name prefix (default: smoke)
  --fork-height HEIGHT       Run one check at an explicit fork height
  --snapshot-height HEIGHT   Snapshot base height for the default five-height check
  --tip-height HEIGHT        Blockchain tip height for the default five-height check
  --startup-timeout SECS     Optional startup_timeout_secs for slow fork creates
  --use-reflinks true|false  Optional explicit use_reflinks value
  --disable-feature NAME     Disable one fork feature; may be repeated
  --keep-instance            Do not delete the instance on exit
  --cleanup-checks MODE      skip|auto|strict post-delete checks (default: auto)
  --cleanup-timeout SECS     Timeout for post-delete checks (default: 180)
  --kube-namespace NAME      Namespace for Kubernetes cleanup checks (default: shadowfork)
  --help                     Show this help

Examples:
  SNAPSHOT_HEIGHT=61917386 TIP_HEIGHT=61920000 \
    scripts/shadowfork_smoke.sh --base-url http://127.0.0.1:8080
  scripts/shadowfork_smoke.sh --base-url http://127.0.0.1:8080 --fork-height 61917386
  scripts/shadowfork_smoke.sh --fork-height 61917386 --disable-feature snapshot
EOF
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 1
  }
}

log() {
  printf '[shadowfork-smoke] %s\n' "$*"
}

die() {
  echo "$*" >&2
  exit 1
}

cleanup() {
  if [[ -z "$INSTANCE_ID" || "$KEEP_INSTANCE" -eq 1 ]]; then
    return
  fi
  log "deleting instance $INSTANCE_ID"
  if delete_instance "$INSTANCE_ID"; then
    if [[ "$CLEANUP_CHECKS" != "skip" ]]; then
      if ! verify_instance_cleanup; then
        log "cleanup launched but not verified; inspect resources tagged ShadowForkInstanceId=${INSTANCE_ID}"
        exit 1
      fi
    fi
  else
    log "cleanup delete call failed; inspect resources tagged ShadowForkInstanceId=${INSTANCE_ID}"
    exit 1
  fi
}

trap cleanup EXIT

api_request() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local url="${BASE_URL}${path}"
  local tmp
  local code
  local -a curl_args

  tmp="$(mktemp)"
  curl_args=(-sS -o "$tmp" -w '%{http_code}' -X "$method")
  if [[ -n "$API_KEY" ]]; then
    curl_args+=(-H "X-Api-Key: $API_KEY")
  fi
  if [[ -n "$body" ]]; then
    curl_args+=(-H 'Content-Type: application/json' --data "$body")
  fi
  curl_args+=("$url")

  code="$(curl "${curl_args[@]}")"
  if [[ "${code:0:1}" != "2" ]]; then
    echo "request failed: $method $url (HTTP $code)" >&2
    cat "$tmp" >&2
    rm -f "$tmp"
    exit 1
  fi

  cat "$tmp"
  rm -f "$tmp"
}

api_http_code() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local url="${BASE_URL}${path}"
  local tmp
  local code
  local -a curl_args

  tmp="$(mktemp)"
  curl_args=(-sS -o "$tmp" -w '%{http_code}' -X "$method")
  if [[ -n "$API_KEY" ]]; then
    curl_args+=(-H "X-Api-Key: $API_KEY")
  fi
  if [[ -n "$body" ]]; then
    curl_args+=(-H 'Content-Type: application/json' --data "$body")
  fi
  curl_args+=("$url")

  if ! code="$(curl "${curl_args[@]}")"; then
    code="000"
  fi
  rm -f "$tmp"
  printf '%s' "$code"
}

wait_until_with_timeout() {
  local timeout_secs="$1"
  local description="$2"
  shift 2
  local deadline
  deadline=$((SECONDS + timeout_secs))

  while (( SECONDS < deadline )); do
    if "$@"; then
      return 0
    else
      local status=$?
      if [[ "$status" -eq 2 ]]; then
        echo "${description} failed with non-retryable status" >&2
        return 1
      fi
    fi
    sleep "$CLEANUP_POLL_SECS"
  done

  echo "timed out waiting for ${description}" >&2
  return 1
}

wait_until() {
  local description="$1"
  shift
  wait_until_with_timeout "$CLEANUP_TIMEOUT_SECS" "$description" "$@"
}

delete_instance() {
  local id="$1"
  local code

  code="$(api_http_code DELETE "/v1/shadowforks/$id")"
  [[ "${code:0:1}" == "2" || "$code" == "404" ]]
}

api_instance_is_gone() {
  local code
  code="$(api_http_code GET "/v1/shadowforks/$INSTANCE_ID")"
  case "$code" in
    404) return 0 ;;
    401|403|5*) log "API cleanup verification failed with HTTP ${code}"; return 2 ;;
    *) return 1 ;;
  esac
}

api_instance_is_running() {
  local tmp
  local code
  local status
  local body
  local -a curl_args

  tmp="$(mktemp)"
  curl_args=(-sS -o "$tmp" -w '%{http_code}' -X GET)
  if [[ -n "$API_KEY" ]]; then
    curl_args+=(-H "X-Api-Key: $API_KEY")
  fi
  curl_args+=("${BASE_URL}/v1/shadowforks/${INSTANCE_ID}")

  if ! code="$(curl "${curl_args[@]}")"; then
    code="000"
  fi
  body="$(cat "$tmp")"
  rm -f "$tmp"

  if [[ "${code:0:1}" != "2" ]]; then
    log "waiting for ${INSTANCE_ID}: HTTP ${code}"
    return 1
  fi

  status="$(printf '%s' "$body" | jq -r '.instance.status? // .status? // empty')"
  case "$status" in
    running)
      return 0
      ;;
    failed)
      printf '%s\n' "$body" >&2
      return 2
      ;;
    *)
      log "waiting for ${INSTANCE_ID}: status=${status:-unknown}"
      return 1
      ;;
  esac
}

cleanup_mode_uses_kubernetes() {
  case "$CLEANUP_CHECKS" in
    skip) return 1 ;;
    strict)
      require_cmd kubectl
      return 0
      ;;
    auto)
      command -v kubectl >/dev/null 2>&1
      ;;
    *)
      echo "--cleanup-checks must be skip, auto, or strict" >&2
      exit 1
      ;;
  esac
}

cleanup_mode_uses_aws() {
  case "$CLEANUP_CHECKS" in
    skip) return 1 ;;
    strict)
      require_cmd aws
      [[ -n "$AWS_REGION_RESOLVED" ]] || {
        echo "AWS_REGION or AWS_DEFAULT_REGION is required for strict AWS cleanup checks" >&2
        exit 1
      }
      return 0
      ;;
    auto)
      command -v aws >/dev/null 2>&1 && [[ -n "$AWS_REGION_RESOLVED" ]]
      ;;
    *)
      echo "--cleanup-checks must be skip, auto, or strict" >&2
      exit 1
      ;;
  esac
}

aws_ec2() {
  aws ec2 --region "$AWS_REGION_RESOLVED" "$@"
}

record_cleanup_resource_names() {
  RECORDED_PV_NAMES=()
  cleanup_mode_uses_kubernetes || return 0

  local json
  local names
  if ! json="$(kubectl get pv -l "shadowfork-instance-id=${INSTANCE_ID}" -o json 2>&1)"; then
    log "failed to record cleanup PV names for ${INSTANCE_ID}: ${json}"
    return 1
  fi
  if ! names="$(printf '%s' "$json" | jq -r '.items[].metadata.name' 2>&1)"; then
    log "failed to parse cleanup PV names for ${INSTANCE_ID}: ${names}"
    return 1
  fi
  if [[ -n "$names" ]]; then
    mapfile -t RECORDED_PV_NAMES <<<"$names"
  fi
}

kubernetes_namespaced_resources_are_gone() {
  local count
  count="$(
    kubectl -n "$KUBE_NAMESPACE" get service,pod,pvc \
      -l "shadowfork-instance-id=${INSTANCE_ID}" \
      -o json \
      | jq -r '.items | length'
  )"
  [[ "$count" == "0" ]]
}

kubernetes_pvs_are_gone() {
  local count
  count="$(
    kubectl get pv -l "shadowfork-instance-id=${INSTANCE_ID}" -o json \
      | jq -r '.items | length'
  )"
  [[ "$count" == "0" ]]
}

volumeattachments_are_gone() {
  if [[ "${#RECORDED_PV_NAMES[@]}" -eq 0 && "${#RECORDED_VOLUME_IDS[@]}" -eq 0 ]]; then
    return 0
  fi

  local pv_names_json
  local volume_ids_json
  local count
  # An empty array must become [], not [""].
  pv_names_json="$(jq -n '$ARGS.positional' --args ${RECORDED_PV_NAMES[@]+"${RECORDED_PV_NAMES[@]}"})"
  volume_ids_json="$(jq -n '$ARGS.positional' --args ${RECORDED_VOLUME_IDS[@]+"${RECORDED_VOLUME_IDS[@]}"})"
  count="$(
    kubectl get volumeattachments -o json \
      | jq -r --argjson pvs "$pv_names_json" --argjson volumes "$volume_ids_json" '
          [
            .items[]
            | select(
                (.spec.source.persistentVolumeName as $pv | $pvs | index($pv))
                or (.spec.source.inlineVolumeSpec.csi.volumeHandle as $volume | $volumes | index($volume))
              )
          ]
          | length
        '
  )"
  [[ "$count" == "0" ]]
}

aws_tagged_volumes_are_gone() {
  local count
  if ! count="$(
    aws_ec2 describe-volumes \
      --filters \
        "Name=tag:ShadowForkInstanceId,Values=${INSTANCE_ID}" \
        "Name=status,Values=creating,available,in-use,deleting,error" \
      --query 'length(Volumes)' \
      --output text 2>&1
  )"; then
    log "failed to query AWS volumes tagged ShadowForkInstanceId=${INSTANCE_ID}: ${count}"
    return 1
  fi
  [[ "$count" == "0" ]]
}

verify_instance_cleanup() {
  if [[ "$CLEANUP_CHECKS" == "skip" ]]; then
    return 0
  fi

  log "verifying API no longer lists instance $INSTANCE_ID"
  wait_until "API deletion for ${INSTANCE_ID}" api_instance_is_gone

  if cleanup_mode_uses_kubernetes; then
    log "verifying Kubernetes resources are gone for $INSTANCE_ID"
    wait_until "namespaced Kubernetes resources for ${INSTANCE_ID}" kubernetes_namespaced_resources_are_gone
    wait_until "persistent volumes for ${INSTANCE_ID}" kubernetes_pvs_are_gone
    wait_until "volume attachments for ${INSTANCE_ID}" volumeattachments_are_gone
  elif [[ "$CLEANUP_CHECKS" == "auto" ]]; then
    log "skipping Kubernetes cleanup checks; kubectl not found"
  fi

  if cleanup_mode_uses_aws; then
    log "verifying AWS volumes are gone for $INSTANCE_ID"
    wait_until "AWS volumes tagged ShadowForkInstanceId=${INSTANCE_ID}" aws_tagged_volumes_are_gone
  elif [[ "$CLEANUP_CHECKS" == "auto" ]]; then
    log "skipping AWS cleanup checks; aws CLI not found"
  fi
}

delete_and_verify_instance() {
  local id="$1"
  record_cleanup_resource_names
  log "deleting instance $id"
  delete_instance "$id"
  verify_instance_cleanup
}

rpc_call() {
  local method="$1"
  local params_json="${2:-[]}"
  local body

  body="$(jq -nc \
    --arg method "$method" \
    --argjson params "$params_json" \
    '{jsonrpc:"1.0", id:"smoke", method:$method, params:$params}')"

  api_request POST "/v1/shadowforks/$INSTANCE_ID/rpc" "$body"
}

rpc_result_json() {
  local method="$1"
  local params_json="${2:-[]}"
  rpc_call "$method" "$params_json" | jq -c '.result'
}

rpc_result_string() {
  local method="$1"
  local params_json="${2:-[]}"
  rpc_call "$method" "$params_json" | jq -er '.result'
}

rpc_assert_json() {
  local method="$1"
  local params_json="${2:-[]}"
  shift 2
  local jq_expr="$1"
  shift
  rpc_call "$method" "$params_json" | jq -e "$@" "$jq_expr" >/dev/null
}

validate_height_value() {
  local value="$1"
  local label="$2"
  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    die "${label} must be a non-negative integer"
  fi
}

run_smoke_scenario() {
  local scenario_label="$1"
  local fork_height_json="$2"
  local expected_exact_height="${3:-}"
  local create_body
  local create_resp
  local volume_id
  local created_fork_height
  local requested_fork_height
  local prepared_base_height
  local clamped_to_prepared_base
  local forward_imported_blocks
  local live_selected_height
  local selected_hash
  local miner_addr
  local mine_body
  local start_height
  local receiver_addr
  local send_params
  local txid
  local script_addr_1
  local script_addr_2
  local script_addr_3
  local validate_json
  local pubkey_1
  local pubkey_2
  local pubkey_3
  local multisig_json
  local multisig_addr
  local redeem_script
  local watch_addr
  local fund_txid
  local multisig_utxo_json
  local multisig_vout
  local sentinel_dest_addr
  local sentinel_change_addr
  local sentinel_body
  local sentinel_resp
  local sentinel_txid
  local final_height
  local deleted_instance_id

  INSTANCE_NAME="${NAME_PREFIX}-${scenario_label}-$(date +%Y%m%d-%H%M%S)-$$"
  INSTANCE_ID=""
  RECORDED_PV_NAMES=()
  RECORDED_VOLUME_IDS=()

  create_body="$(jq -nc \
    --arg name "$INSTANCE_NAME" \
    --argjson fork_height "$fork_height_json" \
    --argjson use_reflinks "$use_reflinks_json" \
    --argjson disabled "$disabled_json" \
    --argjson startup_timeout "$startup_timeout_json" \
    '{
        name: $name
      }
      + (if $fork_height == null then {} else {fork_height: $fork_height} end)
      + (if $use_reflinks == null then {} else {use_reflinks: $use_reflinks} end)
      + (if ($disabled | length) == 0 then {} else {disabled_features: $disabled} end)
      + (if $startup_timeout == null then {} else {startup_timeout_secs: $startup_timeout} end)')"

  log "creating ${scenario_label} instance $INSTANCE_NAME at fork_height=$fork_height_json"
  create_resp="$(api_request POST "/v1/shadowforks" "$create_body")"
  INSTANCE_ID="$(printf '%s' "$create_resp" | jq -er '.instance.id')"
  volume_id="$(printf '%s' "$create_resp" | jq -r '.instance.prepared_volume.volume_id? // empty')"
  if [[ -n "$volume_id" ]]; then
    RECORDED_VOLUME_IDS=("$volume_id")
  fi

  local ready_timeout_secs=600
  if [[ "$startup_timeout_json" != "null" ]]; then
    ready_timeout_secs="$startup_timeout_json"
  fi

  created_fork_height="$(printf '%s' "$create_resp" | jq -er '.instance.fork_height')"
  requested_fork_height="$(printf '%s' "$create_resp" | jq -r '.instance.requested_fork_height? // empty')"
  prepared_base_height="$(printf '%s' "$create_resp" | jq -r '.instance.prepared_base_height? // empty')"
  clamped_to_prepared_base="$(printf '%s' "$create_resp" | jq -r '.instance.clamped_to_prepared_base? // empty')"
  forward_imported_blocks="$(printf '%s' "$create_resp" | jq -r '.instance.forward_imported_blocks? // empty')"
  if [[ -n "$expected_exact_height" && "$created_fork_height" != "$expected_exact_height" ]]; then
    die "${scenario_label} fork selected height ${created_fork_height}, expected ${expected_exact_height}"
  fi
  if [[ -n "$prepared_base_height" ]]; then
    validate_height_value "$prepared_base_height" "prepared_base_height"
    if ((created_fork_height > prepared_base_height)); then
      local expected_forward_imported=$((created_fork_height - prepared_base_height))
      if [[ "$forward_imported_blocks" != "$expected_forward_imported" ]]; then
        die "${scenario_label} fork reported forward_imported_blocks=${forward_imported_blocks:-none}, expected ${expected_forward_imported}"
      fi
    elif [[ -n "$forward_imported_blocks" ]]; then
      die "${scenario_label} fork at prepared base height should not report forward_imported_blocks=${forward_imported_blocks}"
    fi
  fi
  case "$scenario_label" in
    tip|n-plus-one)
      [[ "$clamped_to_prepared_base" == "false" ]] || die "${scenario_label} fork unexpectedly clamped to prepared base"
      ;;
    below)
      [[ "$clamped_to_prepared_base" == "true" ]] || die "below fork did not report clamped_to_prepared_base=true"
      ;;
  esac
  log "instance id: $INSTANCE_ID requested=${requested_fork_height:-none} selected=$created_fork_height prepared_base=${prepared_base_height:-none} clamped=${clamped_to_prepared_base:-none} forward_imported=${forward_imported_blocks:-none}"

  log "waiting for ${scenario_label} instance to report running"
  wait_until_with_timeout "$ready_timeout_secs" "instance ${INSTANCE_ID} to become running" api_instance_is_running

  log "checking getblockchaininfo for ${scenario_label}"
  rpc_assert_json "getblockchaininfo" '[]' '.result.chain == "shadowfork"'
  live_selected_height="$(rpc_result_string "getblockcount" '[]' | tr -d '"')"
  if [[ "$live_selected_height" != "$created_fork_height" ]]; then
    die "${scenario_label} live fork height ${live_selected_height}, expected selected height ${created_fork_height}"
  fi
  selected_hash="$(rpc_result_string "getblockhash" "$(jq -nc --argjson height "$created_fork_height" '[ $height ]')" | tr -d '"')"
  [[ -n "$selected_hash" ]] || die "${scenario_label} live fork did not return a block hash at selected height ${created_fork_height}"
  log "live fork selected height for ${scenario_label}: ${live_selected_height} hash=${selected_hash}"

  log "preparing mining address for ${scenario_label}"
  miner_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"

  log "mining 2 blocks for ${scenario_label}"
  mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 2, address: $addr}')"
  api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 2' >/dev/null

  start_height="$(rpc_result_string "getblockcount" '[]' | tr -d '"')"
  log "height after initial mining for ${scenario_label}: $start_height"

  receiver_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
  send_params="$(jq -nc --arg addr "$receiver_addr" '[ $addr, 0.5 ]')"

  log "sending 0.5 DOGE to a fresh wallet address for ${scenario_label}"
  txid="$(rpc_result_string "sendtoaddress" "$send_params" | tr -d '"')"

  rpc_assert_json "getrawmempool" '[]' '.result | index($txid) != null' --arg txid "$txid"

  log "mining 1 block to confirm the wallet tx for ${scenario_label}"
  mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 1, address: $addr}')"
  api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 1' >/dev/null

  rpc_assert_json "gettransaction" "$(jq -nc --arg txid "$txid" '[ $txid ]')" '.result.confirmations >= 1'

  log "creating a P2SH 2-of-3 multisig address for sentinel send in ${scenario_label}"
  script_addr_1="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
  script_addr_2="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
  script_addr_3="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
  validate_json="$(rpc_result_json "validateaddress" "$(jq -nc --arg addr "$script_addr_1" '[ $addr ]')")"
  pubkey_1="$(printf '%s' "$validate_json" | jq -er '.pubkey')"
  validate_json="$(rpc_result_json "validateaddress" "$(jq -nc --arg addr "$script_addr_2" '[ $addr ]')")"
  pubkey_2="$(printf '%s' "$validate_json" | jq -er '.pubkey')"
  validate_json="$(rpc_result_json "validateaddress" "$(jq -nc --arg addr "$script_addr_3" '[ $addr ]')")"
  pubkey_3="$(printf '%s' "$validate_json" | jq -er '.pubkey')"

  multisig_json="$(rpc_result_json "createmultisig" "$(jq -nc --arg p1 "$pubkey_1" --arg p2 "$pubkey_2" --arg p3 "$pubkey_3" '[ 2, [ $p1, $p2, $p3 ] ]')")"
  multisig_addr="$(printf '%s' "$multisig_json" | jq -er '.address')"
  redeem_script="$(printf '%s' "$multisig_json" | jq -er '.redeemScript')"
  watch_addr="$(rpc_result_string "addmultisigaddress" "$(jq -nc --arg p1 "$pubkey_1" --arg p2 "$pubkey_2" --arg p3 "$pubkey_3" '[ 2, [ $p1, $p2, $p3 ] ]')" | tr -d '"')"
  if [[ "$watch_addr" != "$multisig_addr" ]]; then
    die "addmultisigaddress returned ${watch_addr}, expected ${multisig_addr}"
  fi

  log "funding multisig address $multisig_addr for sentinel send in ${scenario_label}"
  fund_txid="$(rpc_result_string "sendtoaddress" "$(jq -nc --arg addr "$multisig_addr" '[ $addr, 2.0 ]')" | tr -d '"')"
  log "multisig funding txid for ${scenario_label}: $fund_txid"

  log "mining 1 block to confirm the multisig funding for ${scenario_label}"
  mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 1, address: $addr}')"
  api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 1' >/dev/null

  rpc_assert_json "getreceivedbyaddress" "$(jq -nc --arg addr "$multisig_addr" '[ $addr, 0 ]')" '.result >= 1'
  rpc_assert_json "listunspent" "$(jq -nc --arg addr "$multisig_addr" '[ 1, 9999999, [ $addr ] ]')" '.result | length >= 1'

  multisig_utxo_json="$(rpc_result_json "listunspent" "$(jq -nc --arg addr "$multisig_addr" '[ 1, 9999999, [ $addr ] ]')" | jq -cer --arg txid "$fund_txid" 'map(select(.txid == $txid)) | first')"
  multisig_vout="$(printf '%s' "$multisig_utxo_json" | jq -er '.vout')"
  sentinel_dest_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
  sentinel_change_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
  sentinel_body="$(jq -nc \
    --arg txid "$fund_txid" \
    --argjson vout "$multisig_vout" \
    --arg to "$sentinel_dest_addr" \
    --arg change "$sentinel_change_addr" \
    --arg redeem "$redeem_script" \
    '{
      txid: $txid,
      vout: $vout,
      to_address: $to,
      amount_sat: 100000000,
      fee_sat: 1000000,
      change_address: $change,
      unlock: {
        type: "p2sh-multisig",
        m: 2,
        redeem_script: $redeem
      }
    }')"

  log "spending P2SH multisig UTXO via sentinel send for ${scenario_label}"
  sentinel_resp="$(api_request POST "/v1/shadowforks/$INSTANCE_ID/send" "$sentinel_body")"
  sentinel_txid="$(printf '%s' "$sentinel_resp" | jq -er '.txid')"
  rpc_assert_json "getrawmempool" '[]' '.result | index($txid) != null' --arg txid "$sentinel_txid"

  log "mining 1 block to confirm the sentinel multisig spend for ${scenario_label}"
  mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 1, address: $addr}')"
  api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 1' >/dev/null

  rpc_assert_json "gettransaction" "$(jq -nc --arg txid "$sentinel_txid" '[ $txid ]')" '.result.confirmations >= 1'
  rpc_assert_json "getreceivedbyaddress" "$(jq -nc --arg addr "$sentinel_dest_addr" '[ $addr, 0 ]')" '.result >= 1'
  rpc_assert_json "gettxout" "$(jq -nc --arg txid "$fund_txid" --argjson vout "$multisig_vout" '[ $txid, $vout ]')" '.result == null'

  final_height="$(rpc_result_string "getblockcount" '[]' | tr -d '"')"

  deleted_instance_id="$INSTANCE_ID"
  if [[ "$KEEP_INSTANCE" -eq 0 ]]; then
    delete_and_verify_instance "$INSTANCE_ID"
    INSTANCE_ID=""
  else
    log "keeping instance $INSTANCE_ID"
  fi

  log "smoke scenario passed: ${scenario_label}"
  printf 'scenario=%s\n' "$scenario_label"
  printf 'instance_id=%s\n' "$deleted_instance_id"
  printf 'requested_height=%s\n' "${requested_fork_height:-none}"
  printf 'selected_height=%s\n' "$created_fork_height"
  printf 'height_after_mining=%s\n' "$start_height"
  printf 'wallet_txid=%s\n' "$txid"
  printf 'multisig_addr=%s\n' "$multisig_addr"
  printf 'sentinel_multisig_txid=%s\n' "$sentinel_txid"
  printf 'final_height=%s\n' "$final_height"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-url)
      BASE_URL="$2"
      shift 2
      ;;
    --api-key)
      API_KEY="$2"
      shift 2
      ;;
    --name-prefix)
      NAME_PREFIX="$2"
      shift 2
      ;;
    --fork-height)
      FORK_HEIGHT="$2"
      shift 2
      ;;
    --snapshot-height)
      SNAPSHOT_HEIGHT="$2"
      shift 2
      ;;
    --tip-height)
      TIP_HEIGHT="$2"
      shift 2
      ;;
    --startup-timeout)
      STARTUP_TIMEOUT_SECS="$2"
      shift 2
      ;;
    --use-reflinks)
      USE_REFLINKS="$2"
      shift 2
      ;;
    --disable-feature)
      DISABLED_FEATURES+=("$2")
      shift 2
      ;;
    --keep-instance)
      KEEP_INSTANCE=1
      shift
      ;;
    --cleanup-checks)
      CLEANUP_CHECKS="$2"
      shift 2
      ;;
    --cleanup-timeout)
      CLEANUP_TIMEOUT_SECS="$2"
      shift 2
      ;;
    --kube-namespace)
      KUBE_NAMESPACE="$2"
      shift 2
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

require_cmd curl
require_cmd jq

disabled_json='[]'
if [[ "${#DISABLED_FEATURES[@]}" -gt 0 ]]; then
  disabled_json="$(printf '%s\n' "${DISABLED_FEATURES[@]}" | jq -R . | jq -s .)"
fi

use_reflinks_json='null'
if [[ -n "$USE_REFLINKS" ]]; then
  case "$USE_REFLINKS" in
    true|false)
      use_reflinks_json="$USE_REFLINKS"
      ;;
    *)
      die "--use-reflinks must be true or false"
      ;;
  esac
fi

startup_timeout_json='null'
if [[ -n "$STARTUP_TIMEOUT_SECS" ]]; then
  validate_height_value "$STARTUP_TIMEOUT_SECS" "--startup-timeout"
  ((STARTUP_TIMEOUT_SECS > 0)) || die "--startup-timeout must be greater than 0"
  startup_timeout_json="$STARTUP_TIMEOUT_SECS"
fi

scenario_mode="single"
if [[ -n "$FORK_HEIGHT" ]]; then
  validate_height_value "$FORK_HEIGHT" "--fork-height"
else
  scenario_mode="five"
  [[ -n "$SNAPSHOT_HEIGHT" ]] || die "SNAPSHOT_HEIGHT or --snapshot-height is required for the default five-height check"
  [[ -n "$TIP_HEIGHT" ]] || die "TIP_HEIGHT, SOURCE_TIP_HEIGHT, or --tip-height is required for the default five-height check"
  validate_height_value "$SNAPSHOT_HEIGHT" "--snapshot-height"
  validate_height_value "$TIP_HEIGHT" "--tip-height"
  if ((TIP_HEIGHT <= SNAPSHOT_HEIGHT)); then
    die "default five-height check requires --tip-height/TIP_HEIGHT to be greater than --snapshot-height/SNAPSHOT_HEIGHT so forward import is exercised"
  fi
  if [[ "$KEEP_INSTANCE" -eq 1 ]]; then
    die "--keep-instance requires --fork-height; the default five-height check deletes each fork before creating the next"
  fi
fi

log "checking health"
api_request GET "/health" | jq -e '.status == "ok"' >/dev/null

if [[ "$scenario_mode" == "single" ]]; then
  run_smoke_scenario "height-${FORK_HEIGHT}" "$FORK_HEIGHT"
else
  BELOW_HEIGHT=$((SNAPSHOT_HEIGHT - 1))
  N_PLUS_ONE_HEIGHT=$((SNAPSHOT_HEIGHT + 1))
  run_smoke_scenario "snapshot" "$SNAPSHOT_HEIGHT" "$SNAPSHOT_HEIGHT"
  run_smoke_scenario "zero" "0" "$SNAPSHOT_HEIGHT"
  run_smoke_scenario "below" "$BELOW_HEIGHT" "$SNAPSHOT_HEIGHT"
  run_smoke_scenario "n-plus-one" "$N_PLUS_ONE_HEIGHT" "$N_PLUS_ONE_HEIGHT"
  run_smoke_scenario "tip" "$TIP_HEIGHT" "$TIP_HEIGHT"
fi

log "smoke test passed"
