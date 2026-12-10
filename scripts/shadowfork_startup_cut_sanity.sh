#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
API_KEY="${SHADOWFORK_API_KEY:-${API_KEY:-}}"
HEIGHT="${HEIGHT:-}"
NAME="${NAME:-}"
KEEP_INSTANCE="${KEEP_INSTANCE:-0}"
RUN_STEP_CHECK="${RUN_STEP_CHECK:-0}"
EXPECTED_STEP_HASH="${EXPECTED_STEP_HASH:-}"

INSTANCE_IDS=()
CREATED_NAMES=()
CREATED_ID=""
CHECKED_BOUNDARY_HEIGHT=""
CHECKED_BOUNDARY_HASH=""

usage() {
  cat <<'EOF'
Usage: shadowfork_startup_cut_sanity.sh [options]

Sanity-check a deployed shadowfork orchestrator by proving a requested minimum
fork height starts at the selected boundary and can mine on top of it. With
prepared_volume, a request below the prepared snapshot base may be clamped to
the prepared base height.

Required:
  --height HEIGHT              Requested minimum fork boundary height.
                               Known useful values:
                                 38702192  fork0312/devnet upgrade path
                                 49434801  2026-04-23 testnet snapshot path

Options:
  --boundary NAME              Set --height from a known boundary.
                               Values: fork0312, devnet0312, testnet-20260423
  --base-url URL               Orchestrator base URL.
  --api-key KEY                X-API-Key value. Also reads SHADOWFORK_API_KEY.
  --name NAME                  Instance name. Default: startup-cut-sanity-<epoch>.
  --step-check                 Also create a second fork and verify /step {count:1}.
  --expected-step-hash HASH    Required with --step-check unless EXPECTED_STEP_HASH is set.
                               This must be the canonical source hash at the
                               selected boundary height + 1.
  --keep-instance              Do not delete created fork(s) on exit.
  --help                       Show this help.

Examples:
  BASE_URL="http://k8s-default-shadowor-....elb.us-east-1.amazonaws.com:8080" \
  SHADOWFORK_API_KEY="..." \
  HEIGHT=49434801 \
    scripts/shadowfork_startup_cut_sanity.sh

  EXPECTED_STEP_HASH="<canonical block hash at selected boundary + 1>" \
    scripts/shadowfork_startup_cut_sanity.sh --boundary fork0312 --step-check

Notes:
  fork_height=0 is intentionally rejected here. It only tests auto-height create
  and does not prove explicit requested-height behavior.

  Before running this against prepared_volume, also verify when possible:
    - PREPARED_VOLUME_IMAGE points to the reviewed Dogecoin runtime image.
    - scripts/verify_shadowfork_prepared_snapshot.sh passes for the snapshot.
    - shadowfork-base.json contains a nonzero height.
    - EBS/PV/PVC resources are removed after DELETE.
EOF
}

log() {
  printf '[startup-cut-sanity] %s\n' "$*" >&2
}

die() {
  log "$*"
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "missing required command: $1"
}

cleanup() {
  if [[ "$KEEP_INSTANCE" == "1" ]]; then
    return
  fi

  local failed=0
  if ((${#CREATED_NAMES[@]} > ${#INSTANCE_IDS[@]})); then
    if ! lookup_created_name_ids; then
      failed=1
    fi
  fi

  if ((${#INSTANCE_IDS[@]} == 0)); then
    if ((failed != 0)); then
      log "one or more instance cleanup lookups failed"
      exit 1
    fi
    return
  fi

  local id
  for id in "${INSTANCE_IDS[@]}"; do
    [[ -n "$id" ]] || continue
    log "deleting instance $id"
    if ! delete_instance "$id"; then
      failed=1
    fi
  done

  if ((failed != 0)); then
    log "one or more instance deletes failed"
    exit 1
  fi
}

boundary_height() {
  case "$1" in
    fork0312|devnet0312|fork0312-devnet)
      printf '38702192'
      ;;
    testnet-20260423|testnet20260423|snapshot-20260423)
      printf '49434801'
      ;;
    *)
      die "unknown boundary '$1'"
      ;;
  esac
}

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
    curl_args+=(-H "X-API-Key: $API_KEY")
  fi
  if [[ -n "$body" ]]; then
    curl_args+=(-H 'Content-Type: application/json' --data "$body")
  fi
  curl_args+=("$url")

  if ! code="$(curl_status_to_file "$tmp" "${curl_args[@]}")"; then
    echo "request failed: $method $url (curl transport error)" >&2
    rm -f "$tmp"
    exit 1
  fi
  if [[ "${code:0:1}" != "2" ]]; then
    echo "request failed: $method $url (HTTP $code)" >&2
    cat "$tmp" >&2
    rm -f "$tmp"
    exit 1
  fi

  cat "$tmp"
  rm -f "$tmp"
}

curl_status_to_file() {
  local out="$1"
  shift
  local code
  local curl_status

  set +e
  code="$(curl "$@" 2>"${out}.curlerr")"
  curl_status=$?
  set -e

  if ((curl_status != 0)); then
    cat "${out}.curlerr" >&2 || true
    rm -f "${out}.curlerr"
    return "$curl_status"
  fi
  rm -f "${out}.curlerr"
  printf '%s' "$code"
}

delete_instance() {
  local id="$1"
  local tmp
  local code
  local -a curl_args

  tmp="$(mktemp)"
  curl_args=(-sS -o "$tmp" -w '%{http_code}' -X DELETE)
  if [[ -n "$API_KEY" ]]; then
    curl_args+=(-H "X-API-Key: $API_KEY")
  fi
  curl_args+=("${BASE_URL}/v1/shadowforks/$id")

  if ! code="$(curl_status_to_file "$tmp" "${curl_args[@]}")"; then
    echo "delete failed for instance $id (curl transport error)" >&2
    rm -f "$tmp"
    return 1
  fi
  if [[ "${code:0:1}" != "2" && "$code" != "404" ]]; then
    echo "delete failed for instance $id (HTTP $code)" >&2
    cat "$tmp" >&2
    rm -f "$tmp"
    return 1
  fi
  rm -f "$tmp"
}

record_instance_id() {
  local new_id="$1"
  local id

  [[ -n "$new_id" && "$new_id" != "null" ]] || return
  if ((${#INSTANCE_IDS[@]} > 0)); then
    for id in "${INSTANCE_IDS[@]}"; do
      if [[ "$id" == "$new_id" ]]; then
        return
      fi
    done
  fi
  INSTANCE_IDS+=("$new_id")
}

lookup_created_name_ids() {
  local tmp
  local code
  local name
  local ids
  local id
  local -a curl_args
  local failed=0

  tmp="$(mktemp)"
  curl_args=(-sS -o "$tmp" -w '%{http_code}' -X GET)
  if [[ -n "$API_KEY" ]]; then
    curl_args+=(-H "X-API-Key: $API_KEY")
  fi
  curl_args+=("${BASE_URL}/v1/shadowforks")

  if ! code="$(curl_status_to_file "$tmp" "${curl_args[@]}")"; then
    log "could not list instances for cleanup lookup"
    rm -f "$tmp"
    return 1
  fi
  if [[ "${code:0:1}" != "2" ]]; then
    log "could not list instances for cleanup lookup (HTTP $code)"
    cat "$tmp" >&2
    rm -f "$tmp"
    return 1
  fi

  for name in "${CREATED_NAMES[@]}"; do
    if ! ids="$(jq -r --arg name "$name" '.instances[]? | select(.name == $name) | .id // empty' "$tmp")"; then
      log "could not parse instance list during cleanup lookup"
      failed=1
      continue
    fi
    while IFS= read -r id; do
      record_instance_id "$id"
    done <<<"$ids"
  done

  rm -f "$tmp"
  return "$failed"
}

rpc_body() {
  local method="$1"
  local params_json="${2:-[]}"
  jq -nc \
    --arg method "$method" \
    --argjson params "$params_json" \
    '{jsonrpc:"1.0", id:"startup-cut-sanity", method:$method, params:$params}'
}

rpc_to_file() {
  local instance_id="$1"
  local method="$2"
  local params_json="${3:-[]}"
  local out="$4"
  local url="${BASE_URL}/v1/shadowforks/${instance_id}/rpc"
  local body
  local -a curl_args

  body="$(rpc_body "$method" "$params_json")"
  curl_args=(-sS -o "$out" -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data "$body")
  if [[ -n "$API_KEY" ]]; then
    curl_args+=(-H "X-API-Key: $API_KEY")
  fi
  curl_args+=("$url")
  curl_status_to_file "$out" "${curl_args[@]}"
}

rpc_call() {
  local instance_id="$1"
  local method="$2"
  local params_json="${3:-[]}"
  local tmp
  local code

  tmp="$(mktemp)"
  if ! code="$(rpc_to_file "$instance_id" "$method" "$params_json" "$tmp")"; then
    echo "rpc failed: $method params=$params_json (curl transport error)" >&2
    rm -f "$tmp"
    exit 1
  fi
  if [[ "${code:0:1}" != "2" ]]; then
    echo "rpc failed: $method params=$params_json (HTTP $code)" >&2
    cat "$tmp" >&2
    rm -f "$tmp"
    exit 1
  fi
  if ! jq -e '.error == null' "$tmp" >/dev/null; then
    echo "rpc returned JSON-RPC error: $method params=$params_json" >&2
    cat "$tmp" >&2
    rm -f "$tmp"
    exit 1
  fi
  cat "$tmp"
  rm -f "$tmp"
}

rpc_result() {
  local instance_id="$1"
  local method="$2"
  local params_json="${3:-[]}"
  rpc_call "$instance_id" "$method" "$params_json" | jq -c '.result'
}

rpc_expect_missing_next_block() {
  local instance_id="$1"
  local next_height="$2"
  local tmp
  local code

  tmp="$(mktemp)"
  if ! code="$(rpc_to_file "$instance_id" getblockhash "[$next_height]" "$tmp")"; then
    echo "getblockhash($next_height) failed with a transport error" >&2
    rm -f "$tmp"
    exit 1
  fi
  if ! jq -e '.error != null' "$tmp" >/dev/null; then
    echo "expected getblockhash($next_height) to return a JSON-RPC error before mining, got HTTP $code:" >&2
    cat "$tmp" >&2
    rm -f "$tmp"
    exit 1
  fi
  rm -f "$tmp"
}

assert_eq() {
  local want="$1"
  local got="$2"
  local label="$3"

  if [[ "$want" != "$got" ]]; then
    die "$label: expected '$want', got '$got'"
  fi
}

create_fork() {
  local name="$1"
  local height="$2"
  local create_body
  local create_resp
  local id

  CREATED_ID=""
  create_body="$(jq -nc \
    --arg name "$name" \
    --argjson height "$height" \
    '{name:$name, fork_height:$height, disabled_features:[]}')"

  log "creating instance $name at height $height"
  # Record the name before the POST: if the request fails or times out after
  # the server created the instance, cleanup still finds it by name.
  CREATED_NAMES+=("$name")
  create_resp="$(api_request POST "/v1/shadowforks" "$create_body")"
  id="$(printf '%s' "$create_resp" | jq -er '.instance.id')"
  record_instance_id "$id"
  CREATED_ID="$id"
  log "instance id: $id"
}

check_boundary() {
  local id="$1"
  local requested_height="$2"
  local boundary_height
  local next_height
  local count
  local info
  local info_blocks
  local boundary_hash

  CHECKED_BOUNDARY_HEIGHT=""
  CHECKED_BOUNDARY_HASH=""

  log "verifying active chain starts no earlier than requested height $requested_height"
  count="$(rpc_result "$id" getblockcount | jq -r '.')"
  [[ "$count" =~ ^[0-9]+$ ]] || die "getblockcount before mining was not an integer: $count"
  if ((count < requested_height)); then
    die "getblockcount before mining: expected at least '$requested_height', got '$count'"
  fi
  boundary_height="$count"
  next_height=$((boundary_height + 1))
  if ((boundary_height > requested_height)); then
    log "requested height $requested_height was clamped to selected boundary height $boundary_height"
  fi

  info="$(rpc_result "$id" getblockchaininfo)"
  assert_eq "shadowfork" "$(printf '%s' "$info" | jq -er '.chain')" "chain"
  info_blocks="$(printf '%s' "$info" | jq -er '.blocks')"
  assert_eq "$boundary_height" "$info_blocks" "getblockchaininfo.blocks"

  boundary_hash="$(rpc_result "$id" getblockhash "[$boundary_height]" | jq -r '.')"
  [[ -n "$boundary_hash" && "$boundary_hash" != "null" ]] || die "empty boundary hash"

  log "confirming height $next_height is absent before mining"
  rpc_expect_missing_next_block "$id" "$next_height"

  CHECKED_BOUNDARY_HEIGHT="$boundary_height"
  CHECKED_BOUNDARY_HASH="$boundary_hash"
}

mine_and_check_child() {
  local id="$1"
  local height="$2"
  local boundary_hash="$3"
  local next_height=$((height + 1))
  local mine_resp
  local count
  local new_hash
  local new_block
  local prev_hash

  log "mining one block on top of the boundary"
  mine_resp="$(api_request POST "/v1/shadowforks/$id/mine" '{"count":1}')"
  printf '%s' "$mine_resp" | jq -e '.block_hashes | length == 1' >/dev/null

  count="$(rpc_result "$id" getblockcount | jq -r '.')"
  assert_eq "$next_height" "$count" "getblockcount after mining"

  new_hash="$(rpc_result "$id" getblockhash "[$next_height]" | jq -r '.')"
  new_block="$(rpc_result "$id" getblock "$(jq -nc --arg hash "$new_hash" '[ $hash ]')")"
  prev_hash="$(printf '%s' "$new_block" | jq -er '.previousblockhash')"
  assert_eq "$boundary_hash" "$prev_hash" "mined block previousblockhash"

  log "mined block $new_hash correctly builds on $boundary_hash"
}

step_and_check_child() {
  local id="$1"
  local height="$2"
  local boundary_hash="$3"
  local expected_hash="$4"
  local next_height=$((height + 1))
  local step_resp
  local count
  local new_hash
  local new_block
  local prev_hash

  log "importing one canonical source block with /step"
  step_resp="$(api_request POST "/v1/shadowforks/$id/step" '{"count":1}')"
  printf '%s' "$step_resp" | jq -e --argjson next "$next_height" '.blocks_stepped == 1 and .new_height == $next' >/dev/null

  count="$(rpc_result "$id" getblockcount | jq -r '.')"
  assert_eq "$next_height" "$count" "getblockcount after step"

  new_hash="$(rpc_result "$id" getblockhash "[$next_height]" | jq -r '.')"
  assert_eq "$expected_hash" "$new_hash" "stepped canonical block hash"
  new_block="$(rpc_result "$id" getblock "$(jq -nc --arg hash "$new_hash" '[ $hash ]')")"
  prev_hash="$(printf '%s' "$new_block" | jq -er '.previousblockhash')"
  assert_eq "$boundary_hash" "$prev_hash" "stepped block previousblockhash"

  log "stepped block $new_hash correctly builds on $boundary_hash"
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
    --height)
      HEIGHT="$2"
      shift 2
      ;;
    --boundary)
      HEIGHT="$(boundary_height "$2")"
      shift 2
      ;;
    --name)
      NAME="$2"
      shift 2
      ;;
    --step-check)
      RUN_STEP_CHECK=1
      shift
      ;;
    --expected-step-hash)
      EXPECTED_STEP_HASH="$2"
      shift 2
      ;;
    --keep-instance)
      KEEP_INSTANCE=1
      shift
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

[[ -n "$HEIGHT" ]] || {
  usage >&2
  exit 1
}
[[ "$HEIGHT" =~ ^[0-9]+$ ]] || die "HEIGHT must be an integer"
[[ "$HEIGHT" != "0" ]] || die "HEIGHT=0 is auto-height only and does not prove startup-cut behavior"
if [[ "$RUN_STEP_CHECK" == "1" && -z "$EXPECTED_STEP_HASH" ]]; then
  die "--step-check requires --expected-step-hash or EXPECTED_STEP_HASH"
fi

NAME="${NAME:-startup-cut-sanity-$(date +%s)-$$-$RANDOM}"

trap cleanup EXIT

log "checking health at $BASE_URL"
api_request GET "/health" | jq -e '.status == "ok"' >/dev/null

create_fork "$NAME" "$HEIGHT"
main_id="$CREATED_ID"
check_boundary "$main_id" "$HEIGHT"
boundary_height="$CHECKED_BOUNDARY_HEIGHT"
boundary_hash="$CHECKED_BOUNDARY_HASH"
mine_and_check_child "$main_id" "$boundary_height" "$boundary_hash"

if [[ "$RUN_STEP_CHECK" == "1" ]]; then
  step_name="${NAME}-step"
  create_fork "$step_name" "$HEIGHT"
  step_id="$CREATED_ID"
  [[ "$step_id" != "$main_id" ]] || die "second fork reused the first fork id"
  check_boundary "$step_id" "$HEIGHT"
  step_boundary_height="$CHECKED_BOUNDARY_HEIGHT"
  step_boundary_hash="$CHECKED_BOUNDARY_HASH"
  assert_eq "$boundary_height" "$step_boundary_height" "second fork boundary height"
  assert_eq "$boundary_hash" "$step_boundary_hash" "second fork boundary hash"
  step_and_check_child "$step_id" "$step_boundary_height" "$step_boundary_hash" "$EXPECTED_STEP_HASH"
fi

log "startup-cut sanity check passed"
