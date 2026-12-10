# Dogecoin Shadow Fork Orchestrator

HTTP API server for managing Dogecoin shadow fork testing environments.

For the current DevNet storage layout, snapshot flow, custom Dogecoin flags, and validation notes, see [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md).

## Features

- **Instance Management**: Create, list, and delete isolated shadow fork instances
- **Block Operations**: Mine blocks (instant PoW) and step through canonical chain blocks
- **RPC Proxy**: Forward JSON-RPC calls to shadow fork instances
- **Sentinel Send**: Spend any UTXO using sentinel signatures (bypasses signature verification)
- **Divergence Detection**: Detects when shadow chain diverges from canonical chain

## Quick Start

For production deployments, see **[DEPLOYMENT.md](DEPLOYMENT.md)** for complete Docker Compose setup with architecture diagrams.

### Prerequisites

- Docker
- Synced testnet node (18GB+ chain data) running [Dogecoin Core with shadow fork support](https://github.com/DogeOS69/dogecoin/tree/feat/shadow)
- Built `dogecoind` and `dogecoin-cli` binaries from the `feat/shadow` branch with wallet support

### Build

```bash
# Native build (requires Rust 1.75+)
cargo build --release

# Or build in Docker for glibc compatibility
docker run --rm -v $(pwd):/src -w /src rust:bookworm cargo build --release
```

### Run

```bash
# Set required environment variables
export SOURCE_DATADIR=/path/to/testnet3        # Testnet chain data
export TESTNET_RPC_HOST=127.0.0.1              # Testnet node RPC host
export TESTNET_RPC_PORT=44555                  # Testnet node RPC port
export TESTNET_RPC_USER=shadowfork             # RPC username
export TESTNET_RPC_PASS=your_password          # RPC password (required, no default)
export API_KEY="$(openssl rand -hex 32)"       # Required; clients send it as X-API-Key
export LISTEN_ADDR=0.0.0.0:8080               # API listen address
export MAX_INSTANCES=2                         # Maximum live forks
export MAX_CONCURRENT_CREATES=1                # Maximum fork creates in flight
export DEFAULT_USE_REFLINKS=false              # Default block bootstrap mode
export INSTANCE_DBCACHE_MB=4096                # Per-fork dogecoind dbcache
export INSTANCE_MAXMEMPOOL_MB=50               # Per-fork dogecoind maxmempool
export WARM_POOL_SIZE=1                        # Hidden preloaded forks to keep ready
export SOURCE_HEIGHT_MARKER=/path/to/height    # Trusted copied-source height marker
export SOURCE_FLUSH_BEFORE_COPY=true           # Flush source chainstate before bootstrap copy
export SOURCE_FLUSH_TIMEOUT_SECS=300           # Source flush RPC timeout
export INSTANCE_BACKEND=local_copy             # Runtime backend; keep local_copy for current behavior

./target/release/shadow-orchestrator
```

Prepared-volume backend knobs:

```bash
export INSTANCE_BACKEND=prepared_volume
export PREPARED_VOLUME_PROVISIONER=$(pwd)/scripts/prepared_volume_instance.sh
export PREPARED_VOLUME_NAMESPACE=default
export PREPARED_VOLUME_RESOURCE_SCOPE=devnet
export PREPARED_VOLUME_SNAPSHOT_ID=snap-xxxxxxxxxxxxxxxxx
export PREPARED_VOLUME_AVAILABILITY_ZONE=us-east-1f
export PREPARED_VOLUME_STORAGE_CLASS=gp3-xfs-shadowfork
export PREPARED_VOLUME_IMAGE=vladogeos/dogecoin-shadow-runtime:<reviewed-tag>
export PREPARED_VOLUME_DOGECOIND_BIN=/usr/local/bin/dogecoind
export PREPARED_VOLUME_BASE_HEIGHT=<snapshot-height>
export PREPARED_VOLUME_MAX_FORWARD_BLOCKS=10000
```

`PREPARED_VOLUME_IMAGE` is required for `INSTANCE_BACKEND=prepared_volume`; point it at the reviewed shadowfork runtime image for the DevNet deployment. Auto-height prepared-volume creates also require the prepared snapshot metadata to contain a nonzero `height`; otherwise pass `fork_height` explicitly. Set `PREPARED_VOLUME_BASE_HEIGHT` to the height recorded in the prepared snapshot metadata so oversized above-base requests can fail before allocating an EBS clone. For prepared-volume creates, an explicit `fork_height` below the prepared snapshot height is treated as a requested minimum and starts at the prepared base instead of rolling back below it. An explicit `fork_height` above the prepared base starts at the prepared base and imports canonical source blocks forward when the delta is no more than `PREPARED_VOLUME_MAX_FORWARD_BLOCKS`; larger deltas fail with `PREPARED_FORWARD_DELTA_TOO_LARGE` and should use a fresher prepared snapshot. Set `PREPARED_VOLUME_MAX_FORWARD_BLOCKS=0` to disable above-base forward imports while keeping prepared-volume forks at or below the prepared base enabled. Use `INSTANCE_BACKEND=local_copy` as the exact historical rollback switch.

Above-base prepared-volume imports use the configured source JSON-RPC HTTP endpoint directly for batched `getblockhash` requests, so `TESTNET_RPC_HOST`, `TESTNET_RPC_PORT`, `TESTNET_RPC_USER`, and `TESTNET_RPC_PASS` must be reachable from the orchestrator pod. The source `SOURCE_DATADIR/blocks` directory must match the same `NETWORK` (`test` or `main`) so the block-file magic matches the source chain.

On AWS/EKS, keep disposable fork volumes on baseline gp3 unless you are explicitly benchmarking. A 150 GiB baseline gp3 fork volume is about `$12/month` while it exists; the old `10000 IOPS / 250 MiB/s` setting is about `$52/month` per leaked or long-lived volume.

Quick smoke test against a running orchestrator:

```bash
SNAPSHOT_HEIGHT=62245252 \
TIP_HEIGHT=62246252 \
scripts/shadowfork_smoke.sh \
  --base-url http://127.0.0.1:8080 \
  --cleanup-checks strict
```

By default this creates and fully validates five forks sequentially: the prepared snapshot height, explicit height `0`, one block below the prepared snapshot height, one block above the prepared snapshot height, and the supplied blockchain tip height. Each scenario verifies RPC readiness, mining, wallet send/confirm, and a P2SH 2-of-3 multisig spend through the sentinel-signature `/send` API. Set `TIP_HEIGHT` above `SNAPSHOT_HEIGHT` but within `PREPARED_VOLUME_MAX_FORWARD_BLOCKS` to exercise the prepared forward-import path. Use `--fork-height HEIGHT` for a single targeted run. `--cleanup-checks strict` verifies API deletion, Kubernetes Service/Pod/PVC/PV removal, stale `VolumeAttachment` removal, and deletion of EBS volumes tagged with the fork's `ShadowForkInstanceId`.

Kubernetes startup-cut sanity check against a deployed orchestrator:

```bash
BASE_URL=http://k8s-default-shadowor-....elb.us-east-1.amazonaws.com:8080 \
SHADOWFORK_API_KEY=... \
HEIGHT=49434801 \
  scripts/shadowfork_startup_cut_sanity.sh
```

This proves an explicit requested fork starts at the selected boundary, has no
active child block before mining, and can mine one child whose
`previousblockhash` is the boundary hash. With `prepared_volume`, the selected
boundary may be the prepared snapshot base when `HEIGHT` is lower than that
base. `--step-check` creates a second fork at the same selected boundary and
verifies `/step {"count":1}` imports the canonical child; set
`EXPECTED_STEP_HASH` to the source node's canonical block hash at the selected
boundary height plus one when using it.
Use `HEIGHT=38702192` for the fork0312/devnet upgrade path, or `HEIGHT=49434801`
for the 2026-04-23 testnet snapshot path when that is still the selected
adapter boundary.

Fast prepared-base workflow on AWS/EKS:

- `scripts/prepare_shadowfork_base.sh` creates a reusable prepared base volume and prepared snapshot from:
  - an existing source chain EBS snapshot, and
  - a warmed PVC that already contains `shadow-snapshots/<network>/blockindex.dat`
- `scripts/verify_shadowfork_prepared_snapshot.sh` restores a temporary volume from that prepared snapshot, mounts it in Kubernetes, verifies the layout, and cleans it up
- `scripts/shadowfork_prepared_regtest_integration.sh` is a local manual integration test that creates real regtest Dogecoin datadirs, builds the prepared-volume layout (including `shadow-snapshots/regtest/blockindex.dat`, which the runtime no longer loads by default), then verifies below-base clamp behavior, an exact-base trusted cut whose mined blocks survive a restart, and above-base source-block forward import. It requires a `--enable-shadowfork` Dogecoin binary that advertises `shadowfork-flags-v2 shadowfork-cut-v1`:

```bash
DOGECOIND=/path/to/dogecoind \
  scripts/shadowfork_prepared_regtest_integration.sh
```

This keeps AWS logic out of the orchestrator runtime. The current orchestrator still manages local processes inside one pod, so per-fork EBS volume attachment remains an external control-plane workflow.

The `prepared_volume` backend now exists behind `INSTANCE_BACKEND=prepared_volume` and uses `scripts/prepared_volume_instance.sh` as that external control-plane adapter. It creates one volume, PV, PVC, pod, and Service per fork and routes orchestrator RPC through the per-fork Service. Warm-pool and explicit `start` remain `local_copy`-only for now.

Prepared-volume cleanup is keyed by the fork instance ID. New PVs, PVCs, Pods, and Services are labeled with `shadowfork-instance-id`, and AWS volumes are tagged with `ShadowForkInstanceId` plus `ShadowForkScope`. The orchestrator passes `PREPARED_VOLUME_RESOURCE_SCOPE` to the provisioner, falling back to `SHADOWFORK_RESOURCE_SCOPE`, `CLUSTER_NAME`, then `orchestrator-<namespace>` if no explicit value is set. Cleanup queries include the stored scope. Delete waits for Kubernetes objects to disappear, clears stale `VolumeAttachment` objects for the per-fork PV only after the Pod has been removed, and then waits until the EBS volume is actually gone.

Lifecycle and cleanup audit events are appended to `$INSTANCE_BASE_DIR/audit/shadowfork-events.jsonl`. This is not a replacement for centralized cluster logging, but it records create/delete intent, provisioner arguments with RPC passwords redacted, partial prepared-volume state, and cleanup success/failure on the orchestrator PVC so those events survive normal pod restarts.

## API Reference

### Authentication

Every endpoint except `GET /health` requires the `X-API-Key` header:

```bash
curl -H "X-API-Key: $API_KEY" http://127.0.0.1:8080/v1/shadowforks
```

The server refuses to start without `API_KEY` (an empty value is refused too). For
local development only, `ALLOW_UNAUTHENTICATED=true` disables authentication, and
it is accepted only when `LISTEN_ADDR` is a loopback address (`127.0.0.1`, `[::1]`).

`POST /v1/shadowforks/{id}/rpc` also accepts the key as `?api_key=<key>`, because
JSON-RPC clients that only take a URL (dogeos-core's services) cannot add headers.
This form is deprecated: query strings end up in proxy and access logs. Other
endpoints accept the header only.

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

Creates a new shadow fork instance from the requested height. Bootstraps chain data from the testnet node and starts a dogecoind process in shadow fork mode. `use_reflinks` is optional; when true, the orchestrator attempts reflinks for older immutable `blk`/`rev` files and falls back to symlinks if unsupported. `chainstate`, `blocks/index`, unknown files, and the latest `blk`/`rev` files are always physical copies. If `fork_height` is ahead of the source RPC height, create fails early with `FORK_HEIGHT_AHEAD_OF_SOURCE`. If `SOURCE_HEIGHT_MARKER` is configured and `fork_height` is ahead of that marker, create fails early with `FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER`. Warm-pool creates use this marker as a nonzero startup hint, then set the fork height to the copied source tip after bootstrap so they avoid both auto-height restart and marker rollback. If an explicit request passes early checks but is still ahead of the bootstrapped source datadir height, create fails with `FORK_HEIGHT_AHEAD_OF_BOOTSTRAP`. In `prepared_volume` mode, `fork_height` is a requested minimum: requests below the prepared snapshot height start at the prepared base and report the clamp in the response; requests above the prepared base import a bounded number of canonical source blocks forward.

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

```
┌─────────────────────────────────────────────────────────┐
│                    Docker / Host                         │
│  ┌─────────────────┐    ┌─────────────────────────────┐ │
│  │  testnet-node   │    │  shadow-orchestrator        │ │
│  │  dogecoind      │◄───│  HTTP API :8080             │ │
│  │  -testnet       │    │  Instance management        │ │
│  │  port 44555     │    │  RPC proxy                  │ │
│  └────────┬────────┘    │  Sentinel send              │ │
│           │             └──────────┬──────────────────┘ │
│           │                        │                    │
│           │             ┌──────────┴──────────────────┐ │
│           │             │  Shadow Fork Instances      │ │
│           │             │  ┌─────────┐ ┌─────────┐    │ │
│           │             │  │instance1│ │instance2│    │ │
│           │             │  │:32000   │ │:32002   │    │ │
│           │             │  └─────────┘ └─────────┘    │ │
│           │             └─────────────────────────────┘ │
│  ┌────────┴────────────────────────────────────────────┐│
│  │              Shared Volume: testnet-data            ││
│  │              (18GB+ synced blockchain)              ││
│  └─────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────┘
```

## Configuration

### Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SOURCE_DATADIR` | Yes | - | Path to testnet3 chain data |
| `TESTNET_RPC_HOST` | No | 127.0.0.1 | Testnet node RPC host |
| `TESTNET_RPC_PORT` | No | 44555 | Testnet node RPC port |
| `TESTNET_RPC_USER` | No | shadowfork | RPC username |
| `TESTNET_RPC_PASS` | Yes | - | Source node RPC password. Must not contain `#`, line breaks, NUL or leading/trailing whitespace (it is passed to `dogecoin-cli` in a private conf file, not on the command line) |
| `LISTEN_ADDR` | No | 127.0.0.1:8080 | API listen address |
| `INSTANCE_BASE_DIR` | No | (platform default) | Base directory for instance data |
| `MAX_INSTANCES` | No | 10 | Maximum live shadow fork instances |
| `MAX_CONCURRENT_CREATES` | No | 1 | Maximum fork creates in flight |
| `DEFAULT_USE_REFLINKS` | No | false | Default for request body `use_reflinks` |
| `INSTANCE_DBCACHE_MB` | No | 50 | Per-fork `dogecoind` `dbcache` in MiB |
| `INSTANCE_MAXMEMPOOL_MB` | No | 50 | Per-fork `dogecoind` `maxmempool` in MiB |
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
```

Tests that need a real shadow-fork `dogecoind` (built from
[DogeOS69/dogecoin `feat/shadow`](https://github.com/DogeOS69/dogecoin/tree/feat/shadow)
with `--enable-shadowfork`) are not run in CI. Run them by hand before a release:

```bash
SHADOW_E2E_DOGECOIND=/path/to/src/dogecoind cargo test -- --ignored local_copy_real_binary
DOGECOIND=/path/to/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh            # snapshot on
DOGECOIND=/path/to/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh --snapshot 0
```

## Roadmap

- [x] Instance lifecycle management (create, list, delete)
- [x] Block stepping from canonical chain
- [x] Block mining with trivial PoW
- [x] RPC proxy to instances
- [x] Sentinel send (P2PKH, P2PK, multisig, P2SH)
- [x] Health monitoring
- [x] Divergence detection
- [x] Chain reorg/rollback support
- [ ] Bulk delete with filters (older_than, status, all)
- [ ] Orphan recovery on restart
- [ ] Stopped instance auto-cleanup (1 week TTL)
- [ ] Snapshot export/import
- [ ] WebSocket event streaming

## Documentation

- **[DEPLOYMENT.md](DEPLOYMENT.md)** - Production deployment guide with Docker Compose

## Related

- [Dogecoin Core Shadow Fork Mode](https://github.com/DogeOS69/dogecoin/tree/feat/shadow) - C++ implementation with shadow fork support
- [Testnet Node Docker Setup](https://github.com/DogeOS69/dogecoin/tree/feat/shadow/contrib/docker/testnet-node) - Containerized testnet node

## License

MIT. See [LICENSE](LICENSE).
