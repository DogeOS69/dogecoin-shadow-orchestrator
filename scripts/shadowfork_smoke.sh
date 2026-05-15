#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
API_KEY="${API_KEY:-}"
KEEP_INSTANCE=0
NAME_PREFIX="smoke"
FORK_HEIGHT=""
USE_REFLINKS=""
DISABLED_FEATURES=()
INSTANCE_ID=""
INSTANCE_NAME=""

usage() {
  cat <<'EOF'
Usage: shadowfork_smoke.sh [options]

End-to-end smoke test for the shadowfork orchestrator API.

What it covers:
  - create a fork
  - verify RPC is reachable
  - mine blocks
  - send DOGE and confirm it
  - create and fund a simple multisig script address
  - delete the fork

Options:
  --base-url URL             Orchestrator base URL (default: http://127.0.0.1:8080)
  --api-key KEY              Optional X-Api-Key header
  --name-prefix PREFIX       Instance name prefix (default: smoke)
  --fork-height HEIGHT       Optional explicit fork height
  --use-reflinks true|false  Optional explicit use_reflinks value
  --disable-feature NAME     Disable one fork feature; may be repeated
  --keep-instance            Do not delete the instance on exit
  --help                     Show this help

Examples:
  scripts/shadowfork_smoke.sh --base-url http://127.0.0.1:8080
  scripts/shadowfork_smoke.sh --disable-feature snapshot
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

cleanup() {
  if [[ -z "$INSTANCE_ID" || "$KEEP_INSTANCE" -eq 1 ]]; then
    return
  fi
  log "deleting instance $INSTANCE_ID"
  api_request DELETE "/v1/shadowforks/$INSTANCE_ID" >/dev/null || true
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

INSTANCE_NAME="${NAME_PREFIX}-$(date +%Y%m%d-%H%M%S)-$$"

disabled_json='[]'
if [[ "${#DISABLED_FEATURES[@]}" -gt 0 ]]; then
  disabled_json="$(printf '%s\n' "${DISABLED_FEATURES[@]}" | jq -R . | jq -s .)"
fi

fork_height_json='null'
if [[ -n "$FORK_HEIGHT" ]]; then
  fork_height_json="$FORK_HEIGHT"
fi

use_reflinks_json='null'
if [[ -n "$USE_REFLINKS" ]]; then
  case "$USE_REFLINKS" in
    true|false)
      use_reflinks_json="$USE_REFLINKS"
      ;;
    *)
      echo "--use-reflinks must be true or false" >&2
      exit 1
      ;;
  esac
fi

log "checking health"
api_request GET "/health" | jq -e '.status == "ok"' >/dev/null

create_body="$(jq -nc \
  --arg name "$INSTANCE_NAME" \
  --argjson fork_height "$fork_height_json" \
  --argjson use_reflinks "$use_reflinks_json" \
  --argjson disabled "$disabled_json" \
  '{
      name: $name
    }
    + (if $fork_height == null then {} else {fork_height: $fork_height} end)
    + (if $use_reflinks == null then {} else {use_reflinks: $use_reflinks} end)
    + (if ($disabled | length) == 0 then {} else {disabled_features: $disabled} end)')"

log "creating instance $INSTANCE_NAME"
create_resp="$(api_request POST "/v1/shadowforks" "$create_body")"
INSTANCE_ID="$(printf '%s' "$create_resp" | jq -er '.instance.id')"
log "instance id: $INSTANCE_ID"

log "checking getblockchaininfo"
rpc_assert_json "getblockchaininfo" '[]' '.result.chain == "shadowfork"'

log "preparing mining address"
miner_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"

log "mining 2 blocks"
mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 2, address: $addr}')"
api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 2' >/dev/null

start_height="$(rpc_result_string "getblockcount" '[]' | tr -d '"')"
log "height after initial mining: $start_height"

receiver_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
send_params="$(jq -nc --arg addr "$receiver_addr" '[ $addr, 0.5 ]')"

log "sending 0.5 DOGE to a fresh wallet address"
txid="$(rpc_result_string "sendtoaddress" "$send_params" | tr -d '"')"

rpc_assert_json "getrawmempool" '[]' '.result | index($txid) != null' --arg txid "$txid"

log "mining 1 block to confirm the wallet tx"
mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 1, address: $addr}')"
api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 1' >/dev/null

rpc_assert_json "gettransaction" "$(jq -nc --arg txid "$txid" '[ $txid ]')" '.result.confirmations >= 1'

log "creating a 1-of-1 multisig address"
script_addr="$(rpc_result_string "getnewaddress" '[]' | tr -d '"')"
validate_json="$(rpc_result_json "validateaddress" "$(jq -nc --arg addr "$script_addr" '[ $addr ]')")"
pubkey="$(printf '%s' "$validate_json" | jq -er '.pubkey')"
multisig_addr="$(rpc_result_string "addmultisigaddress" "$(jq -nc --arg pubkey "$pubkey" '[ 1, [ $pubkey ] ]') " | tr -d '"')"

log "funding multisig address $multisig_addr"
fund_txid="$(rpc_result_string "sendtoaddress" "$(jq -nc --arg addr "$multisig_addr" '[ $addr, 1.0 ]')" | tr -d '"')"
log "multisig funding txid: $fund_txid"

log "mining 1 block to confirm the multisig funding"
mine_body="$(jq -nc --arg addr "$miner_addr" '{count: 1, address: $addr}')"
api_request POST "/v1/shadowforks/$INSTANCE_ID/mine" "$mine_body" | jq -e '.block_hashes | length == 1' >/dev/null

rpc_assert_json "getreceivedbyaddress" "$(jq -nc --arg addr "$multisig_addr" '[ $addr, 0 ]')" '.result >= 1'
rpc_assert_json "listunspent" "$(jq -nc --arg addr "$multisig_addr" '[ 1, 9999999, [ $addr ] ]')" '.result | length >= 1'

final_height="$(rpc_result_string "getblockcount" '[]' | tr -d '"')"

log "smoke test passed"
printf 'instance_id=%s\n' "$INSTANCE_ID"
printf 'height_after_mining=%s\n' "$start_height"
printf 'wallet_txid=%s\n' "$txid"
printf 'multisig_addr=%s\n' "$multisig_addr"
printf 'final_height=%s\n' "$final_height"
