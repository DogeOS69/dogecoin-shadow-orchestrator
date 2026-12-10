#!/usr/bin/env bash
set -euo pipefail

DOGECOIND="${DOGECOIND:-}"
BASE_HEIGHT="${BASE_HEIGHT:-12}"
FORWARD_BLOCKS="${FORWARD_BLOCKS:-3}"
WORKDIR="${WORKDIR:-}"
KEEP_WORKDIR="${KEEP_WORKDIR:-0}"
TIMEOUT_SECS="${TIMEOUT_SECS:-120}"
SNAPSHOT="${SNAPSHOT:-1}"
RPC_USER="${RPC_USER:-shadowtest}"
RPC_PASSWORD="${RPC_PASSWORD:-shadowtest}"
MINING_ADDRESS="${MINING_ADDRESS:-miEqpvcpEXKQ3vHP4EhvhVktgqkA8t1vMo}"

RUNNING_PORTS=()
RUNNING_LABELS=()
RUNNING_DATADIRS=()
TMPDIR_CREATED=""

usage() {
  cat <<'EOF'
Usage: shadowfork_prepared_regtest_integration.sh [options]

Create real artificial Dogecoin regtest datadirs and verify the node-level
prepared shadowfork height behavior:
  1. build a source chain to BASE_HEIGHT
  2. build shadow-snapshots/regtest/blockindex.dat from that source
  3. copy the prepared base datadir
  4. verify below-base requests are represented by starting at the prepared base
  5. verify exact-base startup with a trusted cut, then mine and restart
  6. verify an above-base node starts at the base and accepts canonical source
     blocks when they are manually submitted with submitblock, and keeps them
     across a restart

Shadow nodes start the way scripts/prepared_volume_instance.sh configures them:
-shadowfork -shadowforkheight=<base>, block-index snapshot on (SNAPSHOT=1, the
default; SNAPSHOT=0 runs the same checks with it off). Each start must record
(first start) or keep (restarts) the startup cut, and with SNAPSHOT=1 must load
the block index with the snapshot. With SNAPSHOT=1, a missing and an old-format
(v2) snapshot must fall back to the normal load and give the same chain.

Required:
  DOGECOIND=/path/to/dogecoind (DogeOS69/dogecoin feat/shadow, --enable-shadowfork)

Options:
  --dogecoind PATH       dogecoind built from feat/shadow with --enable-shadowfork.
  --base-height N        Prepared base height. Default: 12.
  --forward-blocks N     Blocks mined on source after the prepared base. Default: 3.
  --workdir DIR          Working directory. Default: mktemp.
  --keep-workdir         Keep workdir after exit.
  --timeout SECS         Per-process startup/build timeout. Default: 120.
  --snapshot 0|1         Start shadow nodes with the block-index snapshot. Default: 1.
  --help                 Show this help.

Notes:
  The Dogecoin binary must support -buildshadowforksnapshot and must allow
  regtest snapshot builds. Older snapshot binaries only allow main/test and
  will fail this test before any fork assertions run.
EOF
}

log() {
  printf '[prepared-regtest-it] %s\n' "$*" >&2
}

die() {
  log "$*"
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "missing required command: $1"
}

run_with_timeout() {
  local timeout="$1"
  shift
  "$@" &
  local pid=$!
  (
    sleep "$timeout"
    if kill -0 "$pid" >/dev/null 2>&1; then
      kill "$pid" >/dev/null 2>&1 || true
      sleep 2
      kill -9 "$pid" >/dev/null 2>&1 || true
    fi
  ) &
  local watchdog=$!
  local status=0
  wait "$pid" || status=$?
  kill "$watchdog" >/dev/null 2>&1 || true
  wait "$watchdog" >/dev/null 2>&1 || true
  return "$status"
}

choose_port() {
  python3 - "$@" <<'PY'
import socket
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
PY
}

rpc_call() {
  local port="$1"
  local method="$2"
  local params_json="${3:-[]}"
  local body
  local response
  local tmp
  local code
  body="$(jq -nc \
    --arg method "$method" \
    --argjson params "$params_json" \
    '{jsonrpc:"1.0", id:"prepared-regtest-it", method:$method, params:$params}')"

  tmp="$(mktemp)"
  code="$(curl -sS \
    -o "$tmp" \
    -w '%{http_code}' \
    --user "${RPC_USER}:${RPC_PASSWORD}" \
    -H 'Content-Type: application/json' \
    --data "$body" \
    "http://127.0.0.1:${port}/")" || {
      rm -f "$tmp"
      return 1
    }
  response="$(cat "$tmp")"
  rm -f "$tmp"

  if [[ "${code:0:1}" != "2" ]]; then
    if jq -e '.error != null' >/dev/null 2>&1 <<<"$response"; then
      jq -r '.error | tostring' <<<"$response" >&2
    else
      printf 'HTTP %s: %s\n' "$code" "$response" >&2
    fi
    return 1
  fi
  if jq -e '.error != null' >/dev/null <<<"$response"; then
    jq -r '.error | tostring' <<<"$response" >&2
    return 1
  fi
  jq -c '.result' <<<"$response"
}

rpc_result_string() {
  local result
  result="$(rpc_call "$@")"
  if [[ "$result" == "null" ]]; then
    printf ''
  else
    jq -r '.' <<<"$result"
  fi
}

wait_rpc() {
  local port="$1"
  local label="$2"
  local deadline=$((SECONDS + TIMEOUT_SECS))
  while ((SECONDS < deadline)); do
    if rpc_call "$port" getblockchaininfo '[]' >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

start_node() {
  local label="$1"
  local datadir="$2"
  local port="$3"
  shift 3

  mkdir -p "$datadir"
  log "starting ${label} on RPC port ${port}"
  if ! run_with_timeout "$TIMEOUT_SECS" "$DOGECOIND" \
    -datadir="$datadir" \
    -server=1 \
    -rpcuser="$RPC_USER" \
    -rpcpassword="$RPC_PASSWORD" \
    -rpcbind=127.0.0.1 \
    -rpcallowip=127.0.0.1 \
    -rpcport="$port" \
    -listen=0 \
    -discover=0 \
    -dnsseed=0 \
    -maxconnections=0 \
    -daemon=1 \
    "$@"; then
    die "failed to start ${label}"
  fi
  RUNNING_PORTS+=("$port")
  RUNNING_LABELS+=("$label")
  RUNNING_DATADIRS+=("$datadir")
  wait_rpc "$port" "$label" || die "${label} RPC did not become ready"
}

# PIDs of processes started with -datadir=<datadir> (excluding this awk, whose
# own command line contains the needle).
datadir_pids() {
  ps ax -o pid=,command= | awk -v needle="-datadir=$1" 'index($0, needle) > 0 && $2 !~ /(^|\/)awk$/ {print $1}'
}

kill_datadir_processes() {
  local datadir="$1"
  local pids
  pids="$(datadir_pids "$datadir")"
  [[ -n "$pids" ]] || return 0
  log "sending SIGTERM to dogecoind process(es) for ${datadir}: ${pids//$'\n'/ }"
  # shellcheck disable=SC2086
  kill $pids >/dev/null 2>&1 || true
  # Let shutdown finish its final flush; restart checks depend on it.
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    pids="$(datadir_pids "$datadir")"
    [[ -n "$pids" ]] || return 0
    sleep 0.5
  done
  if [[ -n "$pids" ]]; then
    log "dogecoind for ${datadir} did not exit after 30s; killing it"
    # shellcheck disable=SC2086
    kill -9 $pids >/dev/null 2>&1 || true
  fi
}

stop_node_at_index() {
  local idx="$1"
  local port="${RUNNING_PORTS[$idx]}"
  local label="${RUNNING_LABELS[$idx]}"
  local datadir="${RUNNING_DATADIRS[$idx]}"
  [[ -n "$port" ]] || return 0
  log "stopping ${label}"
  rpc_call "$port" stop '[]' >/dev/null 2>&1 || true
  local deadline=$((SECONDS + 20))
  while ((SECONDS < deadline)); do
    if ! rpc_call "$port" getblockchaininfo '[]' >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  kill_datadir_processes "$datadir"
  RUNNING_PORTS[$idx]=""
  RUNNING_LABELS[$idx]=""
  RUNNING_DATADIRS[$idx]=""
}

stop_port() {
  local port="$1"
  local i
  for i in "${!RUNNING_PORTS[@]}"; do
    if [[ "${RUNNING_PORTS[$i]}" == "$port" ]]; then
      stop_node_at_index "$i"
      return 0
    fi
  done
}

cleanup() {
  local i
  for i in "${!RUNNING_PORTS[@]}"; do
    stop_node_at_index "$i"
  done
  if [[ "$KEEP_WORKDIR" != "1" && -n "$TMPDIR_CREATED" ]]; then
    rm -rf "$TMPDIR_CREATED" || {
      sleep 2
      rm -rf "$TMPDIR_CREATED" || true
    }
  elif [[ -n "${WORKDIR:-}" ]]; then
    log "kept workdir: $WORKDIR"
  fi
}

copy_datadir() {
  local src="$1"
  local dst="$2"
  rm -rf "$dst"
  mkdir -p "$dst"
  (
    cd "$src"
    tar \
      --exclude='./debug.log' \
      --exclude='./.lock' \
      --exclude='./regtest/.cookie' \
      --exclude='./regtest/.lock' \
      -cf - .
  ) | (
    cd "$dst"
    tar -xf -
  )
}

prepare_shadow_datadir() {
  local src="$1"
  local dst="$2"
  copy_datadir "$src" "$dst"
  rm -rf "$dst/shadowfork"
  ln -s regtest "$dst/shadowfork"
}

generate_blocks() {
  local port="$1"
  local count="$2"
  rpc_call "$port" generatetoaddress "[${count},\"${MINING_ADDRESS}\"]" >/dev/null
}

assert_height() {
  local port="$1"
  local expected="$2"
  local actual
  actual="$(rpc_result_string "$port" getblockcount '[]')"
  [[ "$actual" == "$expected" ]] || die "expected height ${expected}, got ${actual}"
}

assert_hash() {
  local port="$1"
  local height="$2"
  local expected="$3"
  local actual
  actual="$(rpc_result_string "$port" getblockhash "[${height}]")"
  [[ "$actual" == "$expected" ]] || die "height ${height} hash mismatch: expected ${expected}, got ${actual}"
}

# Count of debug.log lines under a datadir matching a pattern.
debug_log_count() {
  local datadir="$1"
  local pattern="$2"
  { rg --no-filename -c "$pattern" "$datadir" --glob 'debug.log' 2>/dev/null || true; } | awk '{n += $1} END {print n + 0}'
}

assert_debug_log_count() {
  local datadir="$1"
  local pattern="$2"
  local expected="$3"
  local actual
  actual="$(debug_log_count "$datadir" "$pattern")"
  if [[ "$actual" != "$expected" ]]; then
    log "debug logs under ${datadir}:"
    find "$datadir" -maxdepth 3 -name debug.log -print -exec tail -80 {} \; >&2 || true
    die "expected ${expected} debug.log line(s) matching '${pattern}', found ${actual}"
  fi
}

# Start a shadow node on a datadir prepared by prepare_shadow_datadir. Trusted
# mode (5th arg 1) moves the chainstate best block without disconnecting.
start_shadow() {
  local label="$1"
  local datadir="$2"
  local port="$3"
  local selected_height="$4"
  local trusted="${5:-0}"

  start_node "$label" "$datadir" "$port" \
    -shadowfork \
    -shadowforkheight="$selected_height" \
    -shadowforkchain=regtest \
    -shadowforksnapshotroot="$datadir/shadow-snapshots" \
    -shadowforkusesnapshot="$SNAPSHOT" \
    -shadowforkstartupcut=1 \
    -shadowforktruststartupcut="$trusted" \
    -shadowforkmaturity=1 \
    -shadowforkfastblockindexcandidates=1 \
    -shadowforkdeferchainstateflush=1 \
    -shadowforksuppressibdlogs=1 \
    -shadowforkskipversionbitswarnings=1 \
    -checkblockindex=0 \
    -txindex=1 \
    -disablewallet=1
}

start_shadow_from_prepared() {
  local label="$1"
  local prepared_dir="$2"
  local datadir="$3"
  local port="$4"
  local selected_height="$5"
  local trusted="${6:-0}"

  prepare_shadow_datadir "$prepared_dir" "$datadir"
  start_shadow "$label" "$datadir" "$port" "$selected_height" "$trusted"
  assert_debug_log_count "$datadir" 'starting (ordinary|trusted) shadow fork cut' 1
  assert_debug_log_count "$datadir" "shadow fork cut to height ${selected_height} applied" 1
  assert_snapshot_loads "$datadir"
}

SNAPSHOT_LOADED='on the snapshot chain'
SNAPSHOT_FALLBACK='not using the block-index snapshot'

# With SNAPSHOT=1: the block index was loaded with the snapshot (more loads than
# the optional previous count) and never fell back. With SNAPSHOT=0: never used.
assert_snapshot_loads() {
  local datadir="$1"
  local previous="${2:-0}"
  local loads
  loads="$(debug_log_count "$datadir" "$SNAPSHOT_LOADED")"
  if [[ "$SNAPSHOT" == "1" ]]; then
    ((loads > previous)) || die "${datadir}: block index not loaded with the snapshot (${loads} loads, ${previous} before)"
    assert_debug_log_count "$datadir" "$SNAPSHOT_FALLBACK" 0
  else
    assert_debug_log_count "$datadir" "$SNAPSHOT_LOADED" 0
    assert_debug_log_count "$datadir" "$SNAPSHOT_FALLBACK" 0
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dogecoind)
      DOGECOIND="$2"
      shift 2
      ;;
    --base-height)
      BASE_HEIGHT="$2"
      shift 2
      ;;
    --forward-blocks)
      FORWARD_BLOCKS="$2"
      shift 2
      ;;
    --workdir)
      WORKDIR="$2"
      shift 2
      ;;
    --keep-workdir)
      KEEP_WORKDIR=1
      shift
      ;;
    --timeout)
      TIMEOUT_SECS="$2"
      shift 2
      ;;
    --snapshot)
      SNAPSHOT="$2"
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

trap cleanup EXIT

require_cmd curl
require_cmd jq
require_cmd python3
require_cmd rg
require_cmd tar

[[ -n "$DOGECOIND" ]] || die "DOGECOIND is required"
[[ -x "$DOGECOIND" ]] || die "DOGECOIND is not executable: $DOGECOIND"
[[ "$BASE_HEIGHT" =~ ^[0-9]+$ ]] || die "--base-height must be an integer"
[[ "$FORWARD_BLOCKS" =~ ^[0-9]+$ ]] || die "--forward-blocks must be an integer"
((BASE_HEIGHT > 0)) || die "--base-height must be positive"
((FORWARD_BLOCKS > 0)) || die "--forward-blocks must be positive"
[[ "$SNAPSHOT" =~ ^[01]$ ]] || die "--snapshot must be 0 or 1"

required_capabilities=(shadowfork-flags-v2 shadowfork-cut-v1)
[[ "$SNAPSHOT" == "1" ]] && required_capabilities+=(shadowfork-snapshot-v3)
for capability in "${required_capabilities[@]}"; do
  if ! "$DOGECOIND" -version | rg -q "^Shadow fork capabilities:.*\\b${capability}\\b"; then
    die "DOGECOIND does not advertise shadow fork capability ${capability}"
  fi
done

if [[ -z "$WORKDIR" ]]; then
  WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/shadow-prepared-regtest.XXXXXX")"
  TMPDIR_CREATED="$WORKDIR"
else
  mkdir -p "$WORKDIR"
fi

SOURCE_DIR="$WORKDIR/source"
PREPARED_DIR="$WORKDIR/prepared-base"
SNAPSHOT_ROOT="$SOURCE_DIR/shadow-snapshots"
SOURCE_PORT="$(choose_port)"
BELOW_PORT="$(choose_port)"
EXACT_PORT="$(choose_port)"
FORWARD_PORT="$(choose_port)"
TARGET_HEIGHT=$((BASE_HEIGHT + FORWARD_BLOCKS))
BELOW_REQUEST_HEIGHT=$((BASE_HEIGHT - 1))

log "workdir: $WORKDIR"
log "creating source regtest chain at height ${BASE_HEIGHT}"
start_node source "$SOURCE_DIR" "$SOURCE_PORT" -regtest -txindex=1 -disablewallet=1
generate_blocks "$SOURCE_PORT" "$BASE_HEIGHT"
BASE_HASH="$(rpc_result_string "$SOURCE_PORT" getblockhash "[${BASE_HEIGHT}]")"
assert_height "$SOURCE_PORT" "$BASE_HEIGHT"
stop_port "$SOURCE_PORT"

log "building regtest shadowfork snapshot at height ${BASE_HEIGHT}"
if ! run_with_timeout "$TIMEOUT_SECS" "$DOGECOIND" \
  -regtest \
  -datadir="$SOURCE_DIR" \
  -txindex=1 \
  -disablewallet=1 \
  -shadowforksnapshotroot="$SNAPSHOT_ROOT" \
  -buildshadowforksnapshot \
  -printtoconsole=1; then
  die "snapshot build failed; verify the Dogecoin binary allows regtest snapshot builds"
fi
[[ -s "$SNAPSHOT_ROOT/regtest/blockindex.dat" ]] || die "snapshot file was not created"
[[ "$(head -c 8 "$SNAPSHOT_ROOT/regtest/blockindex.dat")" == "sfblkidx" ]] || die "snapshot file has no snapshot header"

log "copying prepared base datadir"
copy_datadir "$SOURCE_DIR" "$PREPARED_DIR"
cat > "$PREPARED_DIR/shadowfork-base.json" <<EOF
{"network":"regtest","height":${BASE_HEIGHT},"hash":"${BASE_HASH}"}
EOF

log "advancing source by ${FORWARD_BLOCKS} blocks to height ${TARGET_HEIGHT}"
start_node source-forward "$SOURCE_DIR" "$SOURCE_PORT" -regtest -txindex=1 -disablewallet=1
generate_blocks "$SOURCE_PORT" "$FORWARD_BLOCKS"
TARGET_HASH="$(rpc_result_string "$SOURCE_PORT" getblockhash "[${TARGET_HEIGHT}]")"
assert_height "$SOURCE_PORT" "$TARGET_HEIGHT"

log "below-base request ${BELOW_REQUEST_HEIGHT} should start at prepared base ${BASE_HEIGHT}"
start_shadow_from_prepared below-base "$PREPARED_DIR" "$WORKDIR/shadow-below" "$BELOW_PORT" "$BASE_HEIGHT"
assert_height "$BELOW_PORT" "$BASE_HEIGHT"
assert_hash "$BELOW_PORT" "$BASE_HEIGHT" "$BASE_HASH"
stop_port "$BELOW_PORT"

log "exact-base request ${BASE_HEIGHT} with a trusted cut; mined blocks survive a restart"
start_shadow_from_prepared exact-base "$PREPARED_DIR" "$WORKDIR/shadow-exact" "$EXACT_PORT" "$BASE_HEIGHT" 1
assert_height "$EXACT_PORT" "$BASE_HEIGHT"
assert_hash "$EXACT_PORT" "$BASE_HEIGHT" "$BASE_HASH"
generate_blocks "$EXACT_PORT" 2
MINED_HASH="$(rpc_result_string "$EXACT_PORT" getbestblockhash)"
stop_port "$EXACT_PORT"
loads_before="$(debug_log_count "$WORKDIR/shadow-exact" "$SNAPSHOT_LOADED")"
start_shadow exact-base-restart "$WORKDIR/shadow-exact" "$EXACT_PORT" "$BASE_HEIGHT" 1
assert_snapshot_loads "$WORKDIR/shadow-exact" "$loads_before"
assert_height "$EXACT_PORT" $((BASE_HEIGHT + 2))
assert_hash "$EXACT_PORT" $((BASE_HEIGHT + 2)) "$MINED_HASH"
assert_debug_log_count "$WORKDIR/shadow-exact" 'starting (ordinary|trusted) shadow fork cut' 1
assert_debug_log_count "$WORKDIR/shadow-exact" "already applied; keeping the active tip at height $((BASE_HEIGHT + 2))" 1
stop_port "$EXACT_PORT"

log "above-base prepared node should accept ${FORWARD_BLOCKS} canonical source blocks forward"
start_shadow_from_prepared forward "$PREPARED_DIR" "$WORKDIR/shadow-forward" "$FORWARD_PORT" "$BASE_HEIGHT"
assert_height "$FORWARD_PORT" "$BASE_HEIGHT"
assert_hash "$FORWARD_PORT" "$BASE_HEIGHT" "$BASE_HASH"
for height in $(seq $((BASE_HEIGHT + 1)) "$TARGET_HEIGHT"); do
  block_hash="$(rpc_result_string "$SOURCE_PORT" getblockhash "[${height}]")"
  [[ -n "$block_hash" ]] || die "source returned empty block hash for height ${height}"
  block_hex="$(rpc_result_string "$SOURCE_PORT" getblock "[\"${block_hash}\",0]")"
  [[ -n "$block_hex" ]] || die "source returned empty block hex for height ${height} (${block_hash})"
  submit_result="$(rpc_result_string "$FORWARD_PORT" submitblock "[\"${block_hex}\"]")"
  if [[ -n "$submit_result" && "$submit_result" != duplicate* ]]; then
    die "submitblock rejected source height ${height}: ${submit_result}"
  fi
done
assert_height "$FORWARD_PORT" "$TARGET_HEIGHT"
assert_hash "$FORWARD_PORT" "$TARGET_HEIGHT" "$TARGET_HASH"
stop_port "$FORWARD_PORT"
loads_before="$(debug_log_count "$WORKDIR/shadow-forward" "$SNAPSHOT_LOADED")"
start_shadow forward-restart "$WORKDIR/shadow-forward" "$FORWARD_PORT" "$BASE_HEIGHT"
# The forward blocks are above the snapshot tip: loaded as extras, not a fallback.
assert_snapshot_loads "$WORKDIR/shadow-forward" "$loads_before"
assert_height "$FORWARD_PORT" "$TARGET_HEIGHT"
assert_hash "$FORWARD_PORT" "$TARGET_HEIGHT" "$TARGET_HASH"
stop_port "$FORWARD_PORT"

if [[ "$SNAPSHOT" == "1" ]]; then
  FALLBACK_PORT="$(choose_port)"
  for kind in missing v2; do
    log "${kind} snapshot file: falls back to the normal block-index load"
    datadir="$WORKDIR/shadow-fallback-${kind}"
    prepare_shadow_datadir "$PREPARED_DIR" "$datadir"
    snapshot_file="$datadir/shadow-snapshots/regtest/blockindex.dat"
    if [[ "$kind" == missing ]]; then
      rm -f "$snapshot_file"
    else
      # A format-2 header: refused by format-3 binaries with a rebuild hint.
      printf 'sfblkidx\002\000\000\000' > "$snapshot_file"
    fi
    start_shadow "fallback-${kind}" "$datadir" "$FALLBACK_PORT" "$BASE_HEIGHT"
    assert_height "$FALLBACK_PORT" "$BASE_HEIGHT"
    assert_hash "$FALLBACK_PORT" "$BASE_HEIGHT" "$BASE_HASH"
    assert_debug_log_count "$datadir" "shadow fork cut to height ${BASE_HEIGHT} applied" 1
    assert_debug_log_count "$datadir" "$SNAPSHOT_LOADED" 0
    ((  $(debug_log_count "$datadir" "$SNAPSHOT_FALLBACK") > 0 )) || die "${kind}: no fallback log line"
    stop_port "$FALLBACK_PORT"
  done
fi

log "passed: prepared base ${BASE_HEIGHT}, forward target ${TARGET_HEIGHT}, target hash ${TARGET_HASH}"
