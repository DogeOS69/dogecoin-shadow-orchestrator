# Running locally against testnet

The server accepts `NETWORK=test` or `main`. For a local testnet setup, use the
included [Docker Compose workflow](DEPLOYMENT.md#docker-compose): it builds the
shadow fork binary, syncs a canonical node, copies a consistent frozen base while
that node is stopped, and builds the v3 block-index snapshot. Do not copy live
LevelDB files. Allow about 7 GB RSS per running fork at 30M blocks, plus dbcache;
measure additional space for the canonical node, frozen base, and instances.

For a native setup, build the fork as described in [CONTRIBUTING.md](CONTRIBUTING.md)
and put its binaries on disk. `dogecoind -version` must list
`shadowfork-flags-v2 shadowfork-cut-v1`; fast snapshot loading also needs
`shadowfork-snapshot-v3`. With the node owning the frozen base stopped:

```bash
DOGECOIND_PATH=/path/to/dogecoin/src/dogecoind \
SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3 NETWORK=test \
./target/release/shadow-orchestrator build-snapshot
```

Build/start the server (a separately running canonical node serves source RPC):

```bash
CARGO_BUILD_JOBS=8 cargo +1.100.1 build --release --locked
export SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3
export INSTANCE_BASE_DIR=/var/lib/shadow-orchestrator
export DOGECOIND_PATH=/path/to/dogecoin/src/dogecoind
export DOGECOIN_CLI_PATH=/path/to/dogecoin/src/dogecoin-cli
export TESTNET_RPC_HOST=127.0.0.1
export TESTNET_RPC_PORT=44555
export TESTNET_RPC_USER=shadowfork
export TESTNET_RPC_PASS='<source-node-password>'
export API_KEY="$(openssl rand -hex 32)"
export LISTEN_ADDR=127.0.0.1:8080
export NETWORK=test
export MAX_INSTANCES=1
export MAX_CONCURRENT_CREATES=1
export WARM_POOL_SIZE=0
./target/release/shadow-orchestrator
```

The source password has no default. The API key is required, except for the
explicit local-only opt-out `ALLOW_UNAUTHENTICATED=true` on a loopback bind.
CORS is off unless configured. See the [README](README.md#authentication) for
authentication and [deployment guide](DEPLOYMENT.md) for TLS termination.

From a client shell with the same `API_KEY`, create and exercise a fork:

```bash
API=http://127.0.0.1:8080
ID=$(curl --fail-with-body "$API/v1/shadowforks" \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  --data '{"name":"local-test","disabled_features":[],"use_reflinks":false}' \
  | jq -r '.instance.id')

curl --fail-with-body "$API/v1/shadowforks/$ID/mine" \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' --data '{"count":1}'

# Standard RPC clients: any username, API key as Basic password.
curl --fail-with-body --user "rpc:$API_KEY" "$API/v1/shadowforks/$ID/rpc" \
  -H 'Content-Type: application/json' --data '{"method":"getblockchaininfo","params":[]}'

curl --fail-with-body -X DELETE "$API/v1/shadowforks/$ID" -H "X-API-Key: $API_KEY"
```

The returned `rpc_url`, `rpc_user`, and `rpc_password` describe direct instance
RPC. They do not carry the proxy API key. The `/rpc` proxy's allowlist, request
limits, and full endpoint reference are in the [README](README.md#api-reference).
Query-key authentication is disabled by default (`ALLOW_QUERY_API_KEY=false`).
Operators may temporarily enable it during migration; use Basic auth or
`X-API-Key` for supported authentication.

`/step` imports canonical blocks before the instance diverges. If you mine a
competing child first, stepping returns `409 CHAIN_DIVERGED`. The `/reorg` API
is constrained to heights at or above the fork boundary and at most 1000 blocks
of depth; pass an explicit `fork_height` on create when testing `/reorg` so
inherited side branches above the fork point are erased at startup.
