# Dogecoin Shadow Fork Orchestrator

HTTP API server for managing Dogecoin shadow fork testing environments.

See [DEPLOYMENT.md](DEPLOYMENT.md) for Docker Compose and native deployments,
[SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md) for snapshots and prepared volumes,
and [SECURITY.md](SECURITY.md) before exposing the service.

## Features

- Create, inspect, and delete isolated shadow fork instances.
- Mine trivial-PoW blocks, import canonical blocks, and test reorganizations.
- Forward allowlisted JSON-RPC methods to fork nodes.
- Spend test UTXOs using sentinel signatures without their private keys.
- Detect divergence from the canonical source chain.

Shadow forks are trusted testing environments. Keep them and their RPC ports
private; use TLS termination for remote API access.

## Quick start

Use Rust **1.100.1** (the CI toolchain), and build `dogecoind` / `dogecoin-cli`
from `DogeOS69/dogecoin` branch `feat/shadow` with `--enable-shadowfork` and wallet
support. `dogecoind -version` must advertise `shadowfork-flags-v2 shadowfork-cut-v1`;
`shadowfork-snapshot-v3` enables the fast block-index snapshot.
See [CONTRIBUTING.md](CONTRIBUTING.md) for build/test steps and the fork source.

```bash
CARGO_BUILD_JOBS=8 cargo +1.100.1 build --release --locked
export SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3  # consistent frozen base
export DOGECOIND_PATH=/path/to/dogecoin/src/dogecoind
export DOGECOIN_CLI_PATH=/path/to/dogecoin/src/dogecoin-cli
export TESTNET_RPC_HOST=127.0.0.1                    # separately running source RPC
export TESTNET_RPC_PORT=44555
export TESTNET_RPC_USER=shadowfork
export TESTNET_RPC_PASS='<source-node-password>'     # required; no default
export API_KEY="$(openssl rand -hex 32)"
export LISTEN_ADDR=127.0.0.1:8080
export MAX_INSTANCES=1
export MAX_CONCURRENT_CREATES=1
export WARM_POOL_SIZE=0
./target/release/shadow-orchestrator
```

Prepare the base with its node stopped; do not copy live LevelDB databases.
Allow about **7 GB RSS per running testnet fork at 30M blocks**, plus dbcache and
other overhead. Memory grows with chain height. Snapshots speed startup but do
not lower memory use. Warm-pool instances count toward capacity.

`INSTANCE_BACKEND=local_copy` is the default. It physically copies mutable
`chainstate`, `blocks/index` and tail block files, and can select an exact
historical boundary. With `use_reflinks=true`, older immutable block/rev files
are reflinked where supported, with symlink fallback; with false they are
symlinked. Keep the frozen source available and unchanged while forks use it.

`INSTANCE_BACKEND=prepared_volume` is an AWS/EKS opt-in. Set the provisioner,
namespace (default `shadowfork`), scope, reviewed runtime image, snapshot ID,
availability zone and base height explicitly; see the runbook. A fork allocates
an EBS volume of the **snapshot's size** with baseline gp3 3000 IOPS / 125 MiB/s.
Warm-pool and explicit `/start` are local-copy-only. Nothing enables AWS resources
in the default local configuration.

Prepared-volume `fork_height` is a requested minimum: below-base requests clamp
to the prepared height and report `clamped_to_prepared_base`; above-base requests
import source blocks, bounded by `PREPARED_VOLUME_MAX_FORWARD_BLOCKS` (10000).
Set that to `0` to prohibit above-base imports. Set `PREPARED_VOLUME_BASE_HEIGHT`
to match the snapshot metadata for early rejection before volume allocation.
Auto-height requires positive `height` metadata. Never fake metadata to make an
old snapshot appear newer: its actual chainstate and block index must match.
Both backends need reachable source RPC for source checks/imports; source block
files must match `NETWORK=test|main`.

```bash
SNAPSHOT_HEIGHT=30000000 TIP_HEIGHT=30000100 \
scripts/shadowfork_smoke.sh --base-url http://127.0.0.1:8080 \
  --api-key "$API_KEY" --cleanup-checks strict --kube-namespace shadowfork
```

The smoke script creates real forks. Strict cleanup checks require Kubernetes
and AWS access when using prepared volumes. For startup-cut and canonical-child
checks, run `scripts/shadowfork_startup_cut_sanity.sh --height <base-height>`;
add `--step-check --expected-step-hash <source-child-hash>` to verify `/step`.

## API Reference

### Authentication

Every endpoint except `GET /health` requires the `X-API-Key` header:

```bash
curl -H "X-API-Key: $API_KEY" http://127.0.0.1:8080/v1/shadowforks
```

The server refuses to start without `API_KEY` (an empty value is refused too). For
local development only, `ALLOW_UNAUTHENTICATED=true` disables authentication, and
it is accepted only when `LISTEN_ADDR` is a loopback address (`127.0.0.1`, `[::1]`).

`POST /v1/shadowforks/{id}/rpc` also accepts HTTP Basic auth with **any username
and the orchestrator API key as password**:

```bash
curl --user "rpc:$API_KEY" -H 'Content-Type: application/json' \
  --data '{"method":"getblockcount","params":[]}' \
  "http://127.0.0.1:8080/v1/shadowforks/<id>/rpc"
```

`?api_key=<key>` remains accepted on this route while `ALLOW_QUERY_API_KEY=true`
(the default). A process-wide warning is logged once when query auth is used;
the key is never logged by that warning. Query strings can leak through access
logs. Migrate dogeos-core and other consumers to Basic auth first, then set
`ALLOW_QUERY_API_KEY=false`; query-only requests then get the usual 401.
`X-API-Key` takes precedence. While enabled, a query key takes precedence over
Basic to preserve clients that also send the instance's node credentials.
All other authenticated routes accept only `X-API-Key`.

Production `rpc_url`, `rpc_user` and `rpc_password` still describe **direct
instance RPC**, not the proxy. Consumers construct the proxy URL from the API
base and instance ID. Use the API key for proxy Basic auth, and the instance
password only for direct RPC. No response field or consumer wire shape changes.

CORS is off unless `CORS_ALLOWED_ORIGINS` lists exact HTTP(S) origins. Terminate
TLS at a trusted reverse proxy; see [deployment](DEPLOYMENT.md).

### Request limits

| Request | Limit |
|---------|-------|
| Any request body | 2 MiB (413 above) |
| Create `name` | 1-63 characters, `[A-Za-z0-9._-]`, starting with a letter or digit (`INVALID_NAME`) |
| Create `startup_timeout_secs` | 1-21600 (`INVALID_STARTUP_TIMEOUT`) |
| Create `disabled_features` | 32 entries (`TOO_MANY_DISABLED_FEATURES`) |
| Mine `count` | 1-1000 (`INVALID_COUNT`) |
| Step `count` / `to_height` | at most 1000 blocks ahead (clamped) |
| Reorg depth (`current height - to_height`) | 1000 (`REORG_TOO_DEEP`); `add_txs` 1000, `drop_txids` 10000 |
| Send `m` (multisig, p2sh-multisig) | 1-20; `redeem_script` 520 bytes; `outputs` 1000 (`TOO_MANY_OUTPUTS`) |
| RPC proxy `generatetoaddress` | `nblocks` 1-1000 |
| RPC proxy `importaddress` | `rescan` must be passed as `false` |

### Health Check

```
GET /health
```

Response: `{"status":"ok"}`

### Create Shadow Fork Instance

```
POST /v1/shadowforks
Content-Type: application/json

{
  "name": "my-fork",
  "fork_height": 30348050,
  "use_reflinks": false,
  "disabled_features": []
}
```

Creates a new shadow fork instance from the requested height. Bootstraps chain data from the testnet node and starts a dogecoind process in shadow fork mode. `use_reflinks` is optional; when true, the orchestrator attempts reflinks for older immutable `blk`/`rev` files and falls back to symlinks if unsupported. `chainstate`, `blocks/index`, unknown files, and the latest `blk`/`rev` files are always physical copies. If `fork_height` is ahead of the source RPC height, create fails early with `FORK_HEIGHT_AHEAD_OF_SOURCE`. If `SOURCE_HEIGHT_MARKER` is configured and `fork_height` is ahead of that marker, create fails early with `FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER`. Local auto-height creates (including warm-pool refills) start once at the copied source tip, ignoring RPC or marker height hints for the startup height. They save that initial fork height in instance metadata and retain it across restarts, including after mining. If an explicit request passes early checks but is still ahead of the bootstrapped source datadir height, create fails with `FORK_HEIGHT_AHEAD_OF_BOOTSTRAP`. In `prepared_volume` mode, `fork_height` is a requested minimum: requests below the prepared snapshot height start at the prepared base and report the clamp in the response; requests above the prepared base import a bounded number of canonical source blocks forward.

`disabled_features` is optional and can disable specific optimizations for that fork. Supported values are `source_flush`, `snapshot`, `defer_chainstate_flush`, `fast_block_index_candidates`, `instant_mining`, `skip_rewind`, `suppress_ibd_logs`, `skip_versionbits_warnings`, and `startup_cut`. Requests with disabled features bypass the warm pool so they run with the requested settings. The block-index snapshot is on by default, with or without `fork_height`, when `dogecoind -version` lists `shadowfork-snapshot-v3`; a missing, stale or unusable snapshot only makes startup slower (dogecoind falls back to the normal `blocks/index` load). See [Block-index snapshot](#block-index-snapshot).

Response:
```json
{
  "instance": {
    "id": "uuid",
    "name": "my-fork",
    "requested_fork_height": 30348050,
    "fork_height": 30348050,
    "prepared_base_height": 30348050,
    "clamped_to_prepared_base": false,
    "rpc_port": 32000,
    "rpc_url": "http://127.0.0.1:32000",
    "status": "running"
  }
}
```

When a prepared-volume fork starts above the prepared base, the response also includes `forward_imported_blocks`.

### List Instances

```
GET /v1/shadowforks
```

Each instance includes `age_secs`, `stale`, and, when stale, a `warning` field. The warning is informational only; it starts after `STALE_INSTANCE_WARNING_SECS`.

### Get Instance

```
GET /v1/shadowforks/{id}
```

### Delete Instance

```
DELETE /v1/shadowforks/{id}
```

### Garbage Collect Old Instances

```
POST /v1/shadowforks/gc
Content-Type: application/json

{
  "older_than_secs": 86400,
  "limit": 10,
  "exclude": ["fork-name-to-keep", "uuid-to-keep"],
  "dry_run": true
}
```

Finds user-visible forks older than `older_than_secs`. `exclude` accepts instance names or UUIDs and always keeps matching forks; UUIDs and names are matched case-insensitively. Warm-pool instances are ignored. `dry_run` defaults to `true`. To delete candidates, send `"dry_run": false` and `"confirm": "apply"`. Apply requests reject unmatched excludes by default and return `partial: true` if any candidate failed cleanup.

### Recent Audit Events

```
GET /v1/audit?limit=100
```

Returns the most recent lifecycle and cleanup audit events from `$INSTANCE_BASE_DIR/audit/shadowfork-events.jsonl`. `limit` defaults to `100` and is capped at `1000`. The reader scans backward off the async runtime and rejects a requested tail larger than 16 MiB with `AUDIT_READ_FAILED`; it does not load the entire log. Concurrent lifecycle writes are serialized as complete JSONL records.

### Mine Blocks

```
POST /v1/shadowforks/{id}/mine
Content-Type: application/json

{"count": 1}
```

Mines blocks on the shadow fork using trivial PoW (instant). Returns block hashes.

### Step Blocks

```
POST /v1/shadowforks/{id}/step
Content-Type: application/json

{"count": 3}
```

Imports the next N blocks from the canonical (testnet) chain. Returns 409 CHAIN_DIVERGED if the shadow chain has diverged (e.g., after mining).

### RPC Proxy

```
POST /v1/shadowforks/{id}/rpc
Content-Type: application/json

{
  "jsonrpc": "1.0",
  "id": "curltest",
  "method": "getblockchaininfo",
  "params": []
}
```

Proxies JSON-RPC calls to the shadow fork's dogecoind instance and preserves the upstream JSON-RPC response envelope, including `result`, `error`, and `id`. For backward compatibility, the simplified request body `{ "method": "...", "params": [] }` is also accepted and upgraded to JSON-RPC 1.0 with `id: "proxy"`. Batch (array) requests are not supported.

Only these methods are forwarded by default:

```
fundrawtransaction generatetoaddress getbestblockhash getblock getblockchaininfo
getblockcount getblockhash getblockheader getmempoolentry getmempoolinfo
getnetworkinfo getnewaddress getrawmempool getrawtransaction gettxout
importaddress listreceivedbyaddress listsinceblock listunspent
sendrawtransaction signrawtransaction validateaddress
decoderawtransaction decodescript getchaintips getconnectioncount getdifficulty
getmininginfo getpeerinfo gettxoutsetinfo
createrawtransaction estimatefee estimatesmartfee getbalance getinfo
gettransaction getwalletinfo listtransactions
```

Any other method gets the same reply dogecoind gives for an unknown method (HTTP 404,
`{"error": {"code": -32601, "message": "Method not found (...)"}}`), so JSON-RPC
clients handle it as usual. That includes wallet key export and file writes
(`dumpprivkey`, `dumpwallet`, `backupwallet`, `importwallet`, `importprivkey`),
`stop`, peer management (`addnode`, `setban`, ...) and `invalidateblock` /
`reconsiderblock`. `generatetoaddress` is limited to 1000 blocks and `importaddress`
must pass `rescan=false` (HTTP 400, code -8, otherwise). Operators can widen the
list with `RPC_PROXY_EXTRA_METHODS=invalidateblock,reconsiderblock`, or turn all
checks off with `RPC_PROXY_ALLOW_ALL_METHODS=true` (not recommended: it exposes the
instance wallet's keys and the node's filesystem to every API client).

Chain-mutating calls such as `generatetoaddress` share the per-instance operation
lock with `/mine`, `/step`, `/reorg` and DELETE. This also covers explicitly
allowed block submissions and chain-rewinding methods. Availability is checked
again after waiting for the lock; read-only calls do not wait for it. Direct
calls to dogecoind's `rpc_url` bypass this serialization.

The request body is capped at 2 MiB; upstream responses currently have no explicit size cap.
The proxy is the only path these checks guard: the `rpc_url` in instance responses
points at dogecoind directly, with the credentials in `rpc_user` / `rpc_password`.

### Sentinel Send

```
POST /v1/shadowforks/{id}/send
Content-Type: application/json

{
  "txid": "abc123...",
  "vout": 0,
  "to_address": "nXyz...",
  "amount_sat": 1100000000,
  "fee_sat": 100000000,
  "unlock": {
    "type": "p2pkh",
    "pubkey": "02abcd..."
  }
}
```

Spends a UTXO using a sentinel signature (DER-encoded r=1, s=1). The sentinel signature bypasses `OP_CHECKSIG` verification in shadow fork mode, allowing spending of any UTXO without the private key.

**Important**: The pubkey must still hash to the correct address (OP_EQUALVERIFY is still enforced). For P2PKH outputs where the pubkey was never revealed on-chain, you need to find the pubkey from a prior spending transaction.

Unlock types:
- `p2pkh`: Pay-to-pubkey-hash (requires pubkey)
- `p2pk`: Pay-to-pubkey (pubkey in scriptPubKey)
- `multisig`: Bare multisig (requires m value)
- `p2sh-p2pkh`: P2SH-wrapped P2PKH (requires pubkey + redeem script)
- `p2sh-multisig`: P2SH-wrapped multisig (requires m + redeem script)

### Chain Reorg

```
POST /v1/shadowforks/{id}/reorg
Content-Type: application/json

{
  "to_height": 1000,
  "drop_txids": ["abc123..."],
  "add_txs": ["0100000001..."],
  "script_pubkey": "76a914...88ac"
}
```

Rolls back the chain to `to_height` and re-mines blocks with custom transaction inclusion/exclusion:

- `to_height`: Target height to roll back to (must be >= fork_height and < current height)
- `drop_txids`: Transaction IDs to exclude from re-mined blocks
- `add_txs`: Raw transaction hex strings to include in re-mined blocks
- `script_pubkey`: Coinbase output script (hex) for mined blocks

**Response:**
```json
{
  "old_height": 1005,
  "new_height": 1005,
  "blocks_remined": 5,
  "dropped_txids": ["abc123..."],
  "added_txids": ["def456..."]
}
```

**Error codes:**
- `INVALID_HEIGHT`: to_height >= current height
- `BELOW_FORK_HEIGHT`: to_height < fork_height
- `BLOCK_TOO_LARGE`: Block exceeds size limit
- `TOO_MANY_SIGOPS`: Block exceeds sigop limit (template txs only)

## Architecture

```mermaid
flowchart LR
    Client[Trusted API client] --> API[Orchestrator HTTP API]
    API -->|source RPC| Canonical[Canonical source node]
    Canonical -. offline copy .-> Base[Frozen chain base and v3 snapshot]
    Base -->|bootstrap| Fork[Per-instance mutable chain state]
    API -->|manage and proxy RPC| Fork
```

Local-copy runs fork processes on the host; prepared-volume provisions a separate
EBS-backed Pod and Service per fork. The source base stays immutable while forks
use it. Direct instance RPC stays private.

## Configuration

### Environment Variables

These are native-server defaults; the Docker image sets container paths and a
`0.0.0.0:8080` bind, and Compose sets its source host. Prepared-volume settings
are described in the runbook.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SOURCE_DATADIR` | Yes | - | Path to testnet3 chain data |
| `NETWORK` | No | test | Source chain, `test` or `main` |
| `DOGECOIND_PATH` | No | `/opt/dogecoin/bin/dogecoind` | Fork-enabled binary |
| `DOGECOIN_CLI_PATH` | No | `/opt/dogecoin/bin/dogecoin-cli` | Matching RPC client |
| `INSTANCE_BACKEND` | No | local_copy | `local_copy` or explicit AWS/EKS `prepared_volume` |
| `TESTNET_RPC_HOST` | No | 127.0.0.1 | Testnet node RPC host |
| `TESTNET_RPC_PORT` | No | 44555 | Testnet node RPC port |
| `TESTNET_RPC_USER` | No | shadowfork | RPC username |
| `TESTNET_RPC_PASS` | Yes | - | Source node RPC password. Must not contain `#`, line breaks, NUL or leading/trailing whitespace (it is passed to `dogecoin-cli` in a private conf file, not on the command line) |
| `LISTEN_ADDR` | No | 127.0.0.1:8080 | API listen address |
| `INSTANCE_BASE_DIR` | No | local data dir + `/shadow-orchestrator` | Base directory for instance data (fallback `/tmp/shadow-orchestrator`) |
| `MAX_INSTANCES` | No | 1 | Maximum live shadow fork instances |
| `MAX_CONCURRENT_CREATES` | No | 1 | Maximum fork creates in flight |
| `DEFAULT_USE_REFLINKS` | No | false | Default for request body `use_reflinks` |
| `INSTANCE_DBCACHE_MB` | No | 50 | Per-fork `dogecoind` `dbcache` in MiB |
| `INSTANCE_MAXMEMPOOL_MB` | No | 50 | Per-fork `dogecoind` `maxmempool` in MiB |
| `INSTANCE_RPC_WORKQUEUE` | No | 128 | Per-fork RPC queue capacity |
| `INSTANCE_RPC_THREADS` | No | 16 | Per-fork RPC worker threads |
| `SHADOWFORK_SCAN_THREADS` | No | dogecoind default | Per-fork block-index scan threads, integer 1-64; applied only to v3-capable binaries in either backend. Try 2 when several forks start together. |
| `INSTANCE_STARTUP_TIMEOUT_SECS` | No | 1800 | Default create startup timeout; request override is bounded to 21600 |
| `WARM_POOL_SIZE` | No | 0 | Hidden preloaded fork instances kept ready for fast tip creates |
| `SOURCE_HEIGHT_MARKER` | No | - | Optional numeric or `{"height":N}` marker for a frozen source datadir |
| `SOURCE_FLUSH_BEFORE_COPY` | No | false | Calls source `gettxoutsetinfo` before copy to flush source chainstate without replacing the source node binary |
| `SOURCE_FLUSH_TIMEOUT_SECS` | No | 300 | Timeout for the pre-copy source flush RPC |
| `STALE_INSTANCE_WARNING_SECS` | No | 21600 | Age when list/get responses include a stale warning |
| `GC_DEFAULT_MIN_AGE_SECS` | No | 86400 | Default age threshold for `POST /v1/shadowforks/gc` |
| `GC_DEFAULT_LIMIT` | No | 10 | Default max candidates processed by one GC request |
| `RECOVERY_AUTO_CLEANUP_STALE` | No | false | If true, startup recovery deletes stale prepared-volume metadata whose pod/service is gone; default keeps it visible as `failed` for explicit delete/GC |
| `API_KEY` | Yes* | - | API key clients send as `X-API-Key`. Required unless `ALLOW_UNAUTHENTICATED=true`; empty values are refused |
| `ALLOW_UNAUTHENTICATED` | No | false | Local development only: run without `API_KEY`. Refused unless `LISTEN_ADDR` is loopback |
| `ALLOW_QUERY_API_KEY` | No | true | Temporary `/rpc?api_key=` compatibility; disable after Basic-auth migration |
| `CORS_ALLOWED_ORIGINS` | No | empty (off) | Comma-separated exact HTTP(S) origins, no wildcard or trailing slash |
| `RPC_PROXY_EXTRA_METHODS` | No | - | Comma-separated RPC methods the proxy forwards in addition to the default list |
| `RPC_PROXY_ALLOW_ALL_METHODS` | No | false | Forward every RPC method with no method or parameter checks (exposes wallet keys, `stop`, file writes) |

### Shadow Fork Parameters

Each shadow fork instance runs with:
- `shadowfork=1` and `shadowforkheight=<height>`: shadow fork mode, cut at the fork point (omitted height = fork at the copied source tip). The cut is recorded in the instance's block index on first start; restarts keep the chain, including mined blocks.
- `shadowforkchain=test`: Source chain (testnet)
- `shadowforkmaturity=1`: Coinbase maturity (1 block for fast testing)
- Trivial PoW: Mining difficulty set to minimum

### Block-index snapshot

Forks load their block index much faster with the source node's block-index snapshot (testnet at 30M blocks: about 7-10 s instead of about 85 s; a fresh fork with a cut about 25 s instead of about 170 s). Forks read `<root>/<network>/blockindex.dat` in place, where `<root>` is the first existing `shadow-snapshots` directory in the source node's `-datadir` (the parent of `testnet3`) or its parent. Build or refresh it, with the source node **stopped**:

```bash
DOGECOIND_PATH=/path/to/dogecoind SOURCE_DATADIR=/path/to/testnet3 NETWORK=test \
  shadow-orchestrator build-snapshot
```

The command never stops a node; it fails if the source node holds the datadir lock. See [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md#how-to-build-snapshots) for Docker, systemd and AWS steps.

Memory: the snapshot doesn't reduce memory. Plan about 7 GB RSS per running testnet fork at 30M blocks (it grows with chain height), plus `INSTANCE_DBCACHE_MB`, counting warm-pool instances.

## Ports

| Port | Protocol | Description |
|------|----------|-------------|
| 44555 | TCP | Testnet node RPC |
| 8080 | TCP | Orchestrator API |
| 32000-32100 | TCP | Shadow fork instance RPC ports |

## Tests

CI (`.github/workflows/ci.yml`) runs these on every pull request:

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
bash scripts/prepared_volume_height_selection_test.sh
bash scripts/prepared_volume_pod_command_test.sh
bash scripts/prepared_volume_cleanup_test.sh
bash scripts/prepared_volume_manifest_test.sh
```

Tests that need a real shadow-fork `dogecoind` (built from
[DogeOS69/dogecoin `feat/shadow`](https://github.com/DogeOS69/dogecoin/tree/feat/shadow)
with `--enable-shadowfork`) are not run in CI. Run them by hand before a release:

```bash
SHADOW_E2E_DOGECOIND=/path/to/src/dogecoind cargo test -- --ignored local_copy_real_binary
DOGECOIND=/path/to/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh            # snapshot on
DOGECOIND=/path/to/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh --snapshot 0
```

## Documentation

- **[DEPLOYMENT.md](DEPLOYMENT.md)** - Production deployment guide with Docker Compose

## Related

- [Dogecoin Core Shadow Fork Mode](https://github.com/DogeOS69/dogecoin/tree/feat/shadow) - C++ implementation with shadow fork support
- [Testnet Node Docker Setup](https://github.com/DogeOS69/dogecoin/tree/feat/shadow/contrib/docker/testnet-node) - Containerized testnet node

## License

MIT. See [LICENSE](LICENSE).
