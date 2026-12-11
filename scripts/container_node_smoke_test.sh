#!/usr/bin/env bash
# No external network, published ports, or persistent volumes. Stops exact PIDs.
set -euo pipefail
image="${1:?usage: container_node_smoke_test.sh NODE_IMAGE}"
docker run --rm --network none --entrypoint bash "$image" -euc '
  testdir=$(mktemp -d)
  daemon_pid=
  rpc() {
    dogecoin-cli -datadir="$testdir" -rpcport=19481 -rpcuser=smoke -rpcpassword=smoke "$@"
  }
  stop_node() {
    if [[ -n "$daemon_pid" ]]; then
      rpc stop >/dev/null 2>&1 || kill "$daemon_pid" 2>/dev/null || true
      wait "$daemon_pid" || true
      daemon_pid=
    fi
  }
  cleanup() { stop_node; rm -rf "$testdir"; }
  trap cleanup EXIT
  start_node() {
    dogecoind -datadir="$testdir" -server -txindex=1 -listen=0 -dnsseed=0 \
      -discover=0 -upnp=0 -rpcport=19481 -rpcuser=smoke -rpcpassword=smoke \
      -par=8 -keypool=1 -printtoconsole "$@" >"$testdir/start.log" 2>&1 &
    daemon_pid=$!
    for attempt in {1..45}; do
      if info=$(rpc getblockchaininfo 2>/dev/null); then return 0; fi
      if ! kill -0 "$daemon_pid" 2>/dev/null; then cat "$testdir/start.log"; return 1; fi
      sleep 1
    done
    cat "$testdir/start.log"
    return 1
  }
  # A shadow fork requires a source chain; a blank shadow datadir has no tip.
  start_node -regtest
  rpc generate 2 >/dev/null
  stop_node
  cp -a "$testdir/regtest" "$testdir/shadowfork"
  start_node -shadowfork -shadowforkchain=regtest -shadowforkheight=0
  printf "%s\n" "$info"
  [[ "$info" == *shadowfork* ]]
  rpc generate 1 >/dev/null
  dogecoind -version
'
