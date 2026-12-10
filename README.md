# Dogecoin Shadow Fork Orchestrator

HTTP API server for managing private, isolated Dogecoin shadow fork instances for integration and protocol testing.

## What is a shadow fork (and why)?

A **shadow fork** is a private, network-isolated copy of Dogecoin testnet or mainnet (powered by [DogeOS69/dogecoin `feat/shadow`](https://github.com/DogeOS69/dogecoin/tree/feat/shadow), compiled with `--enable-shadowfork`) that starts from real historical chain state and then lets tests mutate the chain freely without touching the live network:

- **Real UTXO state**: Start from an exact historical block height (or the copied tip) of Dogecoin testnet or mainnet.
- **Instant mining**: Mine blocks immediately using trivial proof-of-work (`shadowforkmaturity=1`, minimum difficulty).
- **Sentinel-signature spends**: Spend any real UTXO on the fork without its private key by submitting a sentinel signature (`DER r=1, s=1`) that bypasses `OP_CHECKSIG` in shadow fork mode (`OP_EQUALVERIFY` is still enforced).
- **Canonical stepping & divergence detection**: Import subsequent canonical blocks from a live source node via `/step`, or detect when the fork has diverged from the canonical chain (`409 CHAIN_DIVERGED`).
- **Controlled reorganizations**: Roll back to a height at or above the fork point and re-mine replacement blocks with custom transaction inclusion or exclusion via `/reorg`.
- **Guarded JSON-RPC proxy**: Forward allowlisted Dogecoin JSON-RPC methods to a fork instance while serializing chain-mutating calls with orchestrator operations.

### Who it is for

Teams building wallets, indexers, bridges, payment processors, or protocol tooling that need repeatable end-to-end tests against real Dogecoin chain state, real historical UTXOs, and deterministic reorgs.

### What it is not

- **Not a public or untrusted service**: Shadow fork nodes deliberately disable signature verification for sentinel signatures and use trivial proof-of-work (no PoW protection).
- **Never expose fork RPC or P2P ports**: Keep both the canonical source node RPC and every instance's direct RPC port on private networks. Terminate TLS at a trusted reverse proxy before exposing the orchestrator API off-host. See [SECURITY.md](SECURITY.md).

## Quick start (local copy)

The default backend (`INSTANCE_BACKEND=local_copy`) runs `dogecoind` child processes locally against a frozen offline copy of a Dogecoin datadir. For a containerized setup that builds `dogecoind` and syncs a source node automatically, see [DEPLOYMENT.md](DEPLOYMENT.md#docker-compose).

The release workflow will publish Linux amd64 images to
`ghcr.io/dogeos69/shadow-orchestrator` and `ghcr.io/dogeos69/dogecoin-shadow`
after the first `v*` tag push. See [published images](DEPLOYMENT.md#published-images)
for tags, availability, and manual build-only runs.

### Prerequisites

1. **Rust 1.100.1** (the CI-pinned toolchain) and `jq` / `curl` / `openssl`.
2. **Shadow-fork `dogecoind`** built from [DogeOS69/dogecoin `feat/shadow`](https://github.com/DogeOS69/dogecoin/tree/feat/shadow) with `--enable-shadowfork` and wallet support (see [CONTRIBUTING.md](CONTRIBUTING.md#real-node-integration)). Verify `dogecoind -version` advertises `shadowfork-flags-v2` and `shadowfork-cut-v1` (and `shadowfork-snapshot-v3` for fast block-index loading).
3. **A frozen source datadir** (`blocks/`, `blocks/index/`, `chainstate/`) copied while its Dogecoin node was **stopped** (never copy live LevelDB files). Allow about **7 GB RSS per running testnet instance at 30M blocks**, plus `INSTANCE_DBCACHE_MB` and overhead; memory grows with chain height.

### 1. Build the orchestrator and v3 block-index snapshot

```bash
CARGO_BUILD_JOBS=8 cargo +1.100.1 build --release --locked

# Build the shared v3 block-index snapshot while the source node is stopped.
# This also compacts the source chainstate WAL for faster instance startup.
DOGECOIND_PATH=/path/to/dogecoin/src/dogecoind \
SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3 \
NETWORK=test \
./target/release/shadow-orchestrator build-snapshot
```

### 2. Start the orchestrator

`API_KEY` and `TESTNET_RPC_PASS` are required (no defaults). A separately running canonical source node serves source RPC for `/step` and source-height preflight checks; local auto-height create, mine, RPC proxy, and delete work even if you point `TESTNET_RPC_*` at a source node you start later.

```bash
export SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3   # consistent frozen base
export INSTANCE_BASE_DIR=/var/lib/shadow-orchestrator   # writable instance dir
export DOGECOIND_PATH=/path/to/dogecoin/src/dogecoind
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

### 3. Create, exercise, and delete an instance

In another shell with the same `API_KEY`:

```bash
API=http://127.0.0.1:8080
curl --fail-with-body "$API/health"

# Create a shadow fork instance (add "fork_height": <N> for an exact historical cut)
ID=$(curl --fail-with-body "$API/v1/shadowforks" \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  --data '{"name":"local-test","use_reflinks":true}' \
  | jq -r '.instance.id')

# Mine 1 block instantaneously
curl --fail-with-body "$API/v1/shadowforks/$ID/mine" \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  --data '{"count":1}'

# Call the guarded JSON-RPC proxy (HTTP Basic auth: any username, API key as password)
curl --fail-with-body --user "rpc:$API_KEY" "$API/v1/shadowforks/$ID/rpc" \
  -H 'Content-Type: application/json' \
  --data '{"method":"getblockcount","params":[]}'

# Delete the instance (204 No Content when cleanup finishes synchronously)
curl --fail-with-body -i -X DELETE "$API/v1/shadowforks/$ID" \
  -H "X-API-Key: $API_KEY"
```

### Backends

- **`INSTANCE_BACKEND=local_copy` (default)**: Physically copies mutable `chainstate/`, `blocks/index/`, and the newest `blk*.dat`/`rev*.dat` files into `INSTANCE_BASE_DIR/<id>/shadowfork/`. Older immutable `blk`/`rev` files are reflinked when `use_reflinks=true` (falling back to symlinks if unsupported) or symlinked when `false`. Keep the frozen source unchanged while instances reference it. No AWS resources are used.
- **`INSTANCE_BACKEND=prepared_volume` (AWS/EKS opt-in)**: Provisions one restored EBS volume (default gp3, 3000 IOPS, 125 MiB/s, inheriting snapshot size), PV/PVC, Pod, and Service per instance. `fork_height` acts as a requested minimum: below-base requests clamp to the prepared base (`clamped_to_prepared_base: true`) and above-base requests import canonical source blocks up to `PREPARED_VOLUME_MAX_FORWARD_BLOCKS` (default `10000`; set `0` to disable). Warm-pool and `POST /start` are `local_copy`-only. See [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md#prepared-base-workflow).

## Architecture

```mermaid
flowchart LR
    Client[Trusted API client] --> API[Orchestrator HTTP API]
    API -->|source RPC| Canonical[Canonical source node]
    Canonical -. offline copy .-> Base[Frozen chain base and v3 snapshot]
    Base -->|bootstrap| Fork[Per-instance mutable chain state]
    API -->|manage and proxy RPC| Fork
```

In `local_copy` mode, instances run as `dogecoind` child processes on the host. In `prepared_volume` mode, each instance runs in its own EBS-backed Kubernetes Pod and Service. The frozen source base stays immutable while instances use it, and direct instance RPC stays private.

## Instance lifecycle and state machine

Every instance has a `status` field:

| Status | Counts toward `MAX_INSTANCES` | Meaning |
|--------|-------------------------------|---------|
| `starting` | Yes | Create or `/start` is in progress (copying data, spawning `dogecoind`, waiting for RPC/IBD, or forward-importing blocks). |
| `running` | Yes | Instance is up and accepting chain operations and RPC proxy calls (unless `health_degraded` is `true`, in which case writes return `409 INSTANCE_DEGRADED` and only read-only diagnostic RPCs are forwarded). |
| `stopped` | No | Local-copy instance recovered after an orchestrator restart before auto-start completes, or stopped cleanly. Can be started via `POST /v1/shadowforks/{id}/start`. |
| `failed` | No | Startup, health check, or cleanup failed (or legacy datadir / recovered name or port conflict). Remains visible so operators can inspect it, retry `DELETE` / GC, or (for `local_copy` without conflicts) retry `/start`. |
| `deleting` | Retains its previous count | A delete is in progress or queued behind an in-flight create/start/delete owner. Deleting a `starting`/`running` entry keeps its capacity reservation; deleting a `failed`/`stopped` entry stays uncounted. An aborted start returns any transferred capacity to its warm donor. Keeps its name, ports, and datadir until the single cleanup owner removes it. |

*(Internal warm-pool slots use a separate `warm` status and live outside the instance table; they are never returned by list/get/GC, though they count toward `MAX_INSTANCES` until evicted or claimed.)*

### Single cleanup owner and `DELETE` semantics

Each in-flight create, start, or delete runs as a supervised task that **owns** the instance until completion (disconnecting the HTTP client does not cancel the task):

- If `DELETE /v1/shadowforks/{id}` runs when no other lifecycle operation owns the instance, it waits for any in-flight chain operation (`/mine`, `/step`, `/reorg`, or chain-mutating `/rpc`), stops the node, removes backend resources and datadir, and returns **`204 No Content`**.
- If another operation (create, start, or delete) already owns the instance, `DELETE` marks it `deleting` and returns **`202 Accepted`**. The active owner observes `deleting`, aborts its work (`409 CREATION_ABORTED` or `409 START_ABORTED` to its caller), and performs cleanup exactly once. `DELETE` also returns **`202 Accepted`** if a killed local child has not exited within the stop deadline and reaping is deferred to a background task.
- If cleanup fails (for example, EBS/Kubernetes teardown fails or `dogecoind` cannot be stopped), `DELETE` returns **`500 Internal Server Error`** with code `CLEANUP_FAILED`, and the instance transitions to `failed` so you can safely retry `DELETE` or GC.
- If the orchestrator restarts while a `deleting` or `failed` instance exists on disk, recovery marks it `failed` (never auto-starting it) until explicitly deleted.

## API Reference

### Authentication

Every endpoint except `GET /health` requires authentication. The server refuses to start without `API_KEY` (empty or whitespace-only values are refused). For local development only, `ALLOW_UNAUTHENTICATED=true` disables authentication and is accepted **only** when `LISTEN_ADDR` is a loopback address (`127.0.0.1` or `[::1]`).

- **All authenticated routes**: pass the `X-API-Key: <API_KEY>` header.
- **`POST /v1/shadowforks/{id}/rpc` only**: also accepts **HTTP Basic auth** with any username and the orchestrator `API_KEY` as the password (`curl --user "rpc:$API_KEY" ...`).
- **Deprecated `/rpc?api_key=<key>`**: disabled by default (`ALLOW_QUERY_API_KEY=false`). Operators may temporarily set `ALLOW_QUERY_API_KEY=true` on `/rpc` during migration; usage logs a credential-free warning once per process. Migrate clients to Basic auth or `X-API-Key`, then disable the flag again. Query-only requests otherwise return `401 UNAUTHORIZED`.
- **Precedence on `/rpc`**: `X-API-Key` takes precedence (an invalid `X-API-Key` is rejected immediately). While `ALLOW_QUERY_API_KEY=true`, `?api_key=` takes precedence over Basic auth so legacy clients that also send the instance's node credentials keep working during migration.
- **Direct RPC vs proxy credentials**: `rpc_url`, `rpc_user`, and `rpc_password` in instance responses describe **direct instance RPC**, not the proxy. Proxy callers construct `<api_base>/v1/shadowforks/<id>/rpc` and authenticate with `API_KEY`.

CORS is disabled unless `CORS_ALLOWED_ORIGINS` lists exact HTTP(S) origins (no wildcards or trailing slashes). Terminate TLS at a trusted reverse proxy; see [DEPLOYMENT.md](DEPLOYMENT.md).

### Error response format

Every non-proxy HTTP error uses one JSON envelope, including authentication, unknown routes, unsupported HTTP methods, and request extraction failures (invalid UUID/query/JSON, missing fields, wrong content type, oversized body):

```json
{"error":{"code":"MAX_INSTANCES","message":"Maximum instance capacity reached","retryable":true}}
```

Read the stable string `error.code`; `error.message` is explanatory text and may change. `error.retryable` is `true` only for pre-admission capacity failures (`MAX_INSTANCES`, `CREATE_IN_PROGRESS`, `NO_PORTS`, `WARM_EVICTION_FAILED`). Retry these with backoff. Other codes use `false`: inspect instance state before retrying a mutation, since a failed response can follow partial work. Successful partial-result payloads retain their existing formats: `/step` has an optional string `error` at HTTP 200, and GC at HTTP 207 describes failures in `failed[]` (with its own cleanup retry guidance).

The `/rpc` boundary is explicit:

- Authentication, body-limit, UUID, instance availability, degraded-state and chain-lock checks use the same orchestrator envelope (string `error.code`). These reject the whole request or batch before forwarding any elements.
- JSON syntax/structure, allowlist/parameter denials, upstream RPC replies, and synthesized RPC transport failures use Dogecoin JSON-RPC envelopes: `{"result":null,"error":{"code":-32601,"message":"..."},"id":"request-id"}`. Here `error.code` is numeric and there is no `retryable` field. Single-call upstream HTTP status, content type and body pass through unchanged, including non-JSON replies. Transport failures with no upstream reply return HTTP 502 / `-32603`.

### Request limits

| Request | Limit | Error code |
|---------|-------|------------|
| Any request body (including a complete RPC batch) | 2 MiB | HTTP `413`, `PAYLOAD_TOO_LARGE` |
| RPC batch | 1–100 elements | HTTP `400`, JSON-RPC code `-32600` |
| Create `name` | 1–63 chars, `[A-Za-z0-9._-]`, starting with a letter or digit | `INVALID_NAME` |
| Create `startup_timeout_secs` | 1–21600 (6 hours) | `INVALID_STARTUP_TIMEOUT` |
| Create `disabled_features` | At most 32 entries | `TOO_MANY_DISABLED_FEATURES` |
| Mine `count` | 1–1000 | `INVALID_COUNT` |
| Step `count` / `to_height` | At most 1000 blocks ahead (clamped, not rejected) | — |
| Reorg depth (`current_height - to_height`) | At most 1000 blocks | `REORG_TOO_DEEP` |
| Reorg `add_txs` / `drop_txids` | At most 1000 / 10000 entries | `INVALID_REQUEST` |
| Send `m` (multisig, p2sh-multisig) | 1–20 | `INVALID_UNLOCK_PARAMS` |
| Send `redeem_script` | At most 520 bytes (1040 hex chars) | `INVALID_UNLOCK_PARAMS` |
| Send `outputs` | At most 1000 entries | `TOO_MANY_OUTPUTS` |
| RPC proxy `generatetoaddress` | `nblocks` 1–1000 | HTTP `400`, JSON-RPC code `-8` |
| RPC proxy `importaddress` | `rescan` must be `false` | HTTP `400`, JSON-RPC code `-8` |

---

### `GET /health`

Unauthenticated liveness probe.

**Response (`200 OK`):**
```json
{
  "status": "ok"
}
```

---

### `POST /v1/shadowforks`

Create a new shadow fork instance.

**Request:**
```json
{
  "name": "my-fork",
  "fork_height": 29931000,
  "use_reflinks": true,
  "startup_timeout_secs": 1800,
  "disabled_features": []
}
```

- `name` *(required)*: Unique instance name (1–63 chars, `[A-Za-z0-9._-]`, starting with alphanumeric).
- `fork_height` *(optional)*: Target fork height.
  - Omitted or `0`: in `local_copy`, starts once and cuts at the copied source tip using `shadowforkheight=tip` when the binary advertises `shadowfork-cut-tip-v1`. In `prepared_volume`, starts at the positive `height` in `shadowfork-base.json`.
  - Explicit height in `local_copy`: checked against source RPC (`FORK_HEIGHT_AHEAD_OF_SOURCE`), optional `SOURCE_HEIGHT_MARKER` (`FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER`), and bootstrapped datadir height (`FORK_HEIGHT_AHEAD_OF_BOOTSTRAP`), then cut at `fork_height`.
  - Explicit height in `prepared_volume`: treated as a requested minimum. Requests below the prepared base clamp up (`clamped_to_prepared_base: true`); requests above import canonical blocks forward up to `PREPARED_VOLUME_MAX_FORWARD_BLOCKS` (`PREPARED_FORWARD_DELTA_TOO_LARGE`).
- `use_reflinks` *(optional)*: Overrides `DEFAULT_USE_REFLINKS`. When `true`, attempts reflinks for older immutable `blk`/`rev` files with symlink fallback.
- `startup_timeout_secs` *(optional)*: Overrides `INSTANCE_STARTUP_TIMEOUT_SECS` (1–21600).
- `disabled_features` *(optional)*: Disables per-instance optimizations and bypasses the warm pool. Supported values: `source_flush`, `snapshot`, `defer_chainstate_flush`, `fast_block_index_candidates`, `instant_mining`, `suppress_ibd_logs`, `skip_versionbits_warnings`, `startup_cut` (deprecated no-op `skip_rewind` is still accepted).

**Response (`200 OK`):**
```json
{
  "instance": {
    "id": "34873478-8764-4642-aab6-4eaa74bce8cb",
    "name": "my-fork",
    "requested_fork_height": 29931000,
    "fork_height": 29931000,
    "clamped_to_prepared_base": false,
    "rpc_port": 32000,
    "p2p_port": 32001,
    "rpc_url": "http://127.0.0.1:32000",
    "rpc_user": "shadow",
    "rpc_password": "<generated-password>",
    "status": "running",
    "created_at": 1796935665,
    "age_secs": 36,
    "stale": false
  }
}
```

Optional fields present when applicable: `prepared_base_height`, `forward_imported_blocks` (prepared-volume instances started above base), `health_degraded` (`true` only when degraded), `actual_height` (live height reported by health probe when known), and `warning` (when `stale` is `true`).

---

### `GET /v1/shadowforks`

List all user-visible instances (warm-pool slots are excluded).

**Response (`200 OK`):**
```json
{
  "instances": [
    {
      "id": "34873478-8764-4642-aab6-4eaa74bce8cb",
      "name": "my-fork",
      "requested_fork_height": 29931000,
      "fork_height": 29931000,
      "clamped_to_prepared_base": false,
      "rpc_port": 32000,
      "p2p_port": 32001,
      "rpc_url": "http://127.0.0.1:32000",
      "rpc_user": "shadow",
      "rpc_password": "<generated-password>",
      "status": "running",
      "created_at": 1796935665,
      "age_secs": 21610,
      "stale": true,
      "warning": "Shadowfork is 21610 seconds old, which exceeds the stale warning threshold of 21600 seconds. Delete it or exclude it from GC if it is still needed."
    }
  ]
}
```

`stale` and `warning` are informational only (controlled by `STALE_INSTANCE_WARNING_SECS`); they never trigger automatic deletion.

---

### `GET /v1/shadowforks/{id}`

Get a single instance by UUID.

**Response (`200 OK`):**
```json
{
  "id": "34873478-8764-4642-aab6-4eaa74bce8cb",
  "name": "my-fork",
  "requested_fork_height": 29931000,
  "fork_height": 29931000,
  "clamped_to_prepared_base": false,
  "rpc_port": 32000,
  "p2p_port": 32001,
  "rpc_url": "http://127.0.0.1:32000",
  "rpc_user": "shadow",
  "rpc_password": "<generated-password>",
  "status": "running",
  "created_at": 1796935665,
  "age_secs": 45,
  "stale": false
}
```

Returns `404 NOT_FOUND` if the UUID is unknown.

---

### `POST /v1/shadowforks/{id}/start`

Start a `stopped` or `failed` `local_copy` instance by re-spawning `dogecoind` (no request body). Not supported for `prepared_volume` (`400 BACKEND_NOT_IMPLEMENTED`).

**Response (`200 OK`):**
```json
{
  "instance": {
    "id": "34873478-8764-4642-aab6-4eaa74bce8cb",
    "name": "my-fork",
    "requested_fork_height": 29931000,
    "fork_height": 29931000,
    "clamped_to_prepared_base": false,
    "rpc_port": 32000,
    "p2p_port": 32001,
    "rpc_url": "http://127.0.0.1:32000",
    "rpc_user": "shadow",
    "rpc_password": "<generated-password>",
    "status": "running",
    "created_at": 1796935665,
    "age_secs": 120,
    "stale": false
  }
}
```

Key errors: `400 ALREADY_RUNNING`, `400 BACKEND_NOT_IMPLEMENTED`, `404 NOT_FOUND`, `409 NOT_STARTABLE` (e.g. `starting` or `deleting`), `409 DUPLICATE_NAME` (a namesake is starting, running, or deleting; DELETE the conflicting record or its namesake), `409 LEGACY_INSTANCE`, `409 CHILD_STILL_RUNNING`, `409 PORT_CONFLICT`, `409 START_ABORTED`, `429 MAX_INSTANCES`, `503 WARM_EVICTION_FAILED`, `500 SPAWN_FAILED`, `500 RPC_TIMEOUT`.

---

### `DELETE /v1/shadowforks/{id}`

Stop and remove an instance, its datadir, and (for `prepared_volume`) its Kubernetes and EBS resources.

**Responses:**
- **`204 No Content`** (empty body): Cleanup completed and the instance is removed.
- **`202 Accepted`** (empty body): Another in-flight operation owns the instance (status moved to `deleting` and that owner finishes cleanup), or child-process reaping was deferred to a background task. Poll `GET /v1/shadowforks/{id}` until `404 NOT_FOUND` (or `failed` if cleanup failed and needs a retry).
- **`404 NOT_FOUND`**: Instance does not exist.
- **`500 CLEANUP_FAILED`**: Cleanup failed; the instance is kept as `failed` so you can retry `DELETE`.

---

### `POST /v1/shadowforks/gc`

Inspect or delete old user-visible instances (`running`, `stopped`, or `failed`; `starting` and `deleting` are skipped; warm-pool slots are ignored).

**Request:**
```json
{
  "older_than_secs": 86400,
  "limit": 10,
  "exclude": ["fork-name-to-keep", "34873478-8764-4642-aab6-4eaa74bce8cb"],
  "dry_run": true,
  "strict_exclude": true
}
```

- `older_than_secs` *(optional)*: Defaults to `GC_DEFAULT_MIN_AGE_SECS` (`86400`). Must be `> 0`.
- `limit` *(optional)*: Defaults to `GC_DEFAULT_LIMIT` (`10`). Must be `> 0`.
- `exclude` *(optional)*: Names or UUIDs to keep (matched case-insensitively).
- `dry_run` *(optional)*: Defaults to `true`. To actually delete candidates, pass `"dry_run": false, "confirm": "apply"`.
- `strict_exclude` *(optional)*: Defaults to `true`. In apply mode, rejects the request (`400 UNMATCHED_GC_EXCLUDE`) if any `exclude` entry did not match a live instance.

**Response (`200 OK`, or `207 Multi-Status` when `partial: true`):**
```json
{
  "dry_run": true,
  "partial": false,
  "older_than_secs": 86400,
  "limit": 10,
  "exclude": ["fork-name-to-keep"],
  "unmatched_excludes": [],
  "candidates": [
    {
      "id": "34873478-8764-4642-aab6-4eaa74bce8cb",
      "name": "my-fork",
      "status": "running",
      "created_at": 1796935665,
      "age_secs": 90000
    }
  ],
  "deleted": [],
  "skipped": [],
  "failed": []
}
```

When `dry_run: false` and any candidate cannot be confirmed deleted—including a race where another operation owns it (`failed[].code == "DELETE_IN_PROGRESS"`, `tracked: true, retryable: true`) or backend cleanup fails (`CLEANUP_FAILED`)—GC returns **`207 Multi-Status`** with `partial: true` and details in `failed[]`.

---

### `GET /v1/audit?limit=100`

Return the most recent lifecycle and cleanup audit events from `$INSTANCE_BASE_DIR/audit/shadowfork-events.jsonl`. `limit` defaults to `100` and is clamped to `1..=1000`. Scans backward off the async runtime and rejects a requested tail larger than 16 MiB with `500 AUDIT_READ_FAILED`.

**Response (`200 OK`):**
```json
{
  "events": [
    {
      "timestamp": 1796935665,
      "event": "create_succeeded",
      "instance": {
        "id": "34873478-8764-4642-aab6-4eaa74bce8cb",
        "name": "my-fork",
        "backend": "local_copy",
        "status": "running",
        "fork_height": 29931000
      },
      "total_s": 36.1
    }
  ],
  "limit": 100,
  "path": "/var/lib/shadow-orchestrator/audit/shadowfork-events.jsonl"
}
```

---

### `POST /v1/shadowforks/{id}/mine`

Mine blocks instantaneously using trivial PoW. Serialized per instance with `/step`, `/reorg`, chain-mutating `/rpc`, and `DELETE`.

**Request:**
```json
{
  "count": 2,
  "address": "nXyz..."
}
```

- `count` *(optional, default `1`)*: Number of blocks to mine (`1..=1000`).
- `address` *(optional)*: Coinbase destination address (if omitted, calls `getnewaddress` on the instance wallet).

**Response (`200 OK`):**
```json
{
  "block_hashes": [
    "68a6460aa59328d6a7f990f9e4a424bd57788e4ff60cb72e56545882ea7398d1",
    "6c1e69862221dc966908ed7b8aad7286ac76a47d406bd31de9ed45ed2adada06"
  ]
}
```

---

### `POST /v1/shadowforks/{id}/step`

Import canonical blocks from the source node into the shadow fork. Fails with `409 CHAIN_DIVERGED` if the instance tip does not match the source node at the current height (for example, after mining).

**Request:**
```json
{
  "count": 3
}
```

- `count` *(optional, default `1`)*: Number of blocks to import (clamped to `1000`).
- `to_height` *(optional)*: Target height (overrides `count`; clamped to `current_height + 1000` and to the source node's tip).

**Response (`200 OK`):**
```json
{
  "blocks_stepped": 3,
  "new_height": 29931003,
  "error": null
}
```

If stepping stops early mid-loop (e.g. source RPC error or `submitblock` rejection), `200 OK` is returned with `blocks_stepped`, `new_height`, and a non-null `error` description.

---

### `POST /v1/shadowforks/{id}/reorg`

Roll back the chain to `to_height` (`fork_height <= to_height < current_height`, depth `<= 1000`) and re-mine replacement blocks with custom transaction inclusion/exclusion. All inputs are validated before `invalidateblock` is called; if a failure happens after `invalidateblock`, the orchestrator attempts to restore the original chain via `reconsiderblock` and reports whether restoration succeeded in the error message.

**Request:**
```json
{
  "to_height": 29931000,
  "drop_all": false,
  "drop_txids": ["abc123..."],
  "add_txs": [
    {
      "raw_tx": "0100000001...",
      "block_offset": 0
    }
  ],
  "mining_address": "nXyz..."
}
```

- `to_height` *(required)*: Target rollback height.
- `drop_all` *(optional, default `false`)*: If `true`, re-mine coinbase-only blocks (ignores `drop_txids`).
- `drop_txids` *(optional)*: TXIDs to omit from re-mined block templates (max 10000).
- `add_txs` *(optional)*: Transactions to insert (max 1000). Each entry has `raw_tx` (hex) and `block_offset` (default `0`, must be `0 <= block_offset < current_height - to_height`).
- `mining_address` *(optional)*: Coinbase destination address (avoids wallet `getnewaddress` if provided).

**Response (`200 OK`):**
```json
{
  "rolled_back_blocks": 2,
  "remined_blocks": [
    {
      "height": 29931001,
      "hash": "346619d88ba4eaf6b22e84162b9230439aafb701984ecff8974b1eab3214f3ca",
      "tx_count": 1
    },
    {
      "height": 29931002,
      "hash": "08d8b99e8e5c141b4d55a7ef113a8b61ed5a0d5b8bd7bc127755909ce2efd374",
      "tx_count": 1
    }
  ],
  "dropped_txids": [],
  "added_txids": []
}
```

---

### `POST /v1/shadowforks/{id}/rpc`

Proxy allowlisted JSON-RPC calls to the instance's `dogecoind`. A single call preserves the upstream HTTP status and JSON-RPC envelope (`result`, `error`, `id`). Accepts full JSON-RPC 1.0/2.0 objects, the simplified `{ "method": "...", "params": [] }` shape (single calls get `jsonrpc: "1.0"`, `id: "proxy"`), and JSON arrays of 1–100 calls. The complete body is capped at 2 MiB.

**Request:**
```json
{
  "jsonrpc": "1.0",
  "id": "curltest",
  "method": "getblockcount",
  "params": []
}
```

**Response (`200 OK`):**
```json
{
  "result": 29931002,
  "error": null,
  "id": "curltest"
}
```

**Batch example (including dogeos-core `broadcastTxBatch`):**

```json
[
  {"jsonrpc":"2.0","id":"tx1","method":"sendrawtransaction","params":["<signed-hex-1>"]},
  {"jsonrpc":"2.0","id":"tx2","method":"sendrawtransaction","params":["<signed-hex-2>"]}
]
```

Batches execute sequentially in input order and return HTTP 200 with an array of replies in that same order, echoing each element's `id` (including duplicate or null IDs). Each element gets its own allowlist and parameter checks. A malformed, refused, capped or upstream-failed element receives an error; later accepted elements still execute. A batch is **not atomic**: earlier mutations can succeed even if later elements fail. The proxy makes individual upstream calls so local denials and upstream results can be merged without losing ordering or duplicate IDs.

The wire format follows bitcoind: batch elements without IDs still execute and receive replies with `id: null`; JSON-RPC 2.0 notification suppression is not implemented, and replies retain Dogecoin's `result`/`error`/`id` format. Missing/null `params` becomes `[]`; IDs must be a string, number or null, and an explicit `jsonrpc` must be `"1.0"` or `"2.0"`. Non-object elements or missing/empty/non-string methods get `-32600`. Invalid JSON returns HTTP 400 / `-32700`. An empty array or more than 100 elements returns HTTP 400 with **one** `-32600` error object (`id: null`), and nothing executes. A malformed/non-JSON upstream reply within a batch becomes a per-element `-32603` error; a single call still passes that raw reply through.

**Default allowlisted methods (38):**

```text
createrawtransaction decoderawtransaction decodescript estimatefee
estimatesmartfee fundrawtransaction generatetoaddress getbalance
getbestblockhash getblock getblockchaininfo getblockcount getblockhash
getblockheader getchaintips getconnectioncount getdifficulty getinfo
getmempoolentry getmempoolinfo getmininginfo getnetworkinfo getnewaddress
getpeerinfo getrawmempool getrawtransaction gettransaction gettxout
gettxoutsetinfo getwalletinfo importaddress listreceivedbyaddress
listsinceblock listtransactions listunspent sendrawtransaction
signrawtransaction validateaddress
```

Any other method returns `404` with Dogecoin's unknown-method JSON-RPC body (`error.code = -32601`). `generatetoaddress` requires `nblocks` in `1..=1000` and `importaddress` requires `rescan=false` (otherwise `400`, `error.code = -8`). Operators can add methods via `RPC_PROXY_EXTRA_METHODS`, or disable all checks with `RPC_PROXY_ALLOW_ALL_METHODS=true` (not recommended: exposes wallet key export, file writes, and `stop`).

**Serialization & degraded mode:**
- Chain-mutating calls (`generatetoaddress`, and operator-enabled `generate`, `setgenerate`, `submitblock`, `submitheader`, `submitauxblock`, `getauxblock` with a `hash` argument, `invalidateblock`, `reconsiderblock`, `preciousblock`) share the per-instance operation lock with `/mine`, `/step`, `/reorg`, and `DELETE`, rechecking availability after waiting. A batch takes this lock once, before its first element, if any **accepted** element mutates the chain; the guard stays held through all calls and response bodies. Rejected mutations do not cause locking. Read-only batches/calls do not wait for the lock.
- While an instance has `health_degraded: true`, only read-only diagnostic methods are forwarded; a request or batch containing any other accepted method returns `409 INSTANCE_DEGRADED` before forwarding anything.
- Direct calls to `rpc_url` bypass the allowlist and operation lock.

---

### `POST /v1/shadowforks/{id}/send`

Build, sign with a sentinel signature (`DER r=1, s=1` + `SIGHASH_ALL`), and broadcast a transaction spending a single UTXO without needing its private key.

**Important**: `OP_EQUALVERIFY` is still enforced—for P2PKH outputs, `pubkey` must hash to the UTXO's address (if the pubkey was never revealed on-chain, locate it from a prior spend).

**Request (single-output mode):**
```json
{
  "txid": "abc123...64-hex-chars...",
  "vout": 0,
  "to_address": "nXyz...",
  "amount_sat": 1100000000,
  "fee_sat": 100000000,
  "change_address": "nChg...",
  "unlock": {
    "type": "p2pkh",
    "pubkey": "02abcd..."
  }
}
```

- `txid`, `vout` *(required)*: Unspent output to spend.
- `to_address`, `amount_sat`: Single-output destination. If `amount_sat` is omitted, sends `utxo_value - fee_sat`.
- `outputs` *(optional)*: Multi-output mode (`[{"address": "...", "amount_sat": 500000000}]`, up to 1000 entries); replaces `to_address`/`amount_sat`.
- `fee_sat` *(optional, default `100000000` = 1 DOGE)*: Fee in satoshis (`>= 0`).
- `change_address` *(optional)*: If set and `utxo_value - sum(outputs) - fee_sat > 0`, adds a change output instead of burning excess as fee.
- `unlock` *(required)*:
  - `{"type": "p2pkh", "pubkey": "<33-or-65-byte-hex>"}`
  - `{"type": "p2pk"}`
  - `{"type": "multisig", "m": 2}` (`m` in `1..=20`)
  - `{"type": "p2sh-p2pkh", "pubkey": "<hex>", "redeem_script": "<hex>"}`
  - `{"type": "p2sh-multisig", "m": 2, "redeem_script": "<hex>"}`

**Response (`200 OK`):**
```json
{
  "txid": "def456...64-hex-chars...",
  "hex": "0100000001..."
}
```

---

### Consolidated error-code reference

| Code | HTTP | Endpoints | Meaning / recovery |
|------|------|-----------|--------------------|
| `UNAUTHORIZED` | 401 | All authenticated routes | Missing or invalid API key. Query-only auth is disabled by default. |
| `PAYLOAD_TOO_LARGE` | 413 | Body-consuming routes | Complete body exceeds 2 MiB. |
| `UNSUPPORTED_MEDIA_TYPE` | 415 | JSON request routes (except raw `/rpc`) | Send `Content-Type: application/json`. |
| `ROUTE_NOT_FOUND` | 404 | Unknown routes | No matching API route. |
| `METHOD_NOT_ALLOWED` | 405 | All routes | Unsupported HTTP method; inspect the `Allow` header. |
| `INVALID_NAME` | 400 | `POST /v1/shadowforks` | Name must be 1–63 chars `[A-Za-z0-9._-]`, starting with letter/digit. |
| `INVALID_STARTUP_TIMEOUT` | 400 | `POST /v1/shadowforks` | `startup_timeout_secs` must be `1..=21600`. |
| `TOO_MANY_DISABLED_FEATURES` | 400 | `POST /v1/shadowforks` | `disabled_features` exceeds 32 entries. |
| `UNKNOWN_DISABLED_FEATURE` | 400 | `POST /v1/shadowforks` | Unrecognized feature name in `disabled_features`. |
| `FORK_HEIGHT_AHEAD_OF_SOURCE` | 400 | `POST /v1/shadowforks` | Requested `fork_height` exceeds source node RPC tip. |
| `FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER` | 400 | `POST /v1/shadowforks` | Requested `fork_height` exceeds `SOURCE_HEIGHT_MARKER`. |
| `FORK_HEIGHT_AHEAD_OF_BOOTSTRAP` | 400 | `POST /v1/shadowforks` | Requested `fork_height` exceeds bootstrapped local datadir height. |
| `PREPARED_BASE_HEIGHT_MISSING` | 400 | `POST /v1/shadowforks` | Prepared-volume auto-height requested, but `shadowfork-base.json` has no positive `height`. |
| `PREPARED_FORWARD_DELTA_TOO_LARGE` | 400 | `POST /v1/shadowforks` | Requested `fork_height - prepared_base_height` exceeds `PREPARED_VOLUME_MAX_FORWARD_BLOCKS`. |
| `ALREADY_RUNNING` | 400 | `POST /.../start` | Instance is already in `running` status. |
| `BACKEND_NOT_IMPLEMENTED` | 400 | `POST /.../start` | `/start` is only supported for `INSTANCE_BACKEND=local_copy`. |
| `NOT_RUNNING` | 400 | `/mine`, `/step`, `/reorg`, `/rpc`, `/send` | Instance status is not `running`. |
| `INVALID_COUNT` | 400 | `POST /.../mine` | `count` must be `1..=1000`. |
| `SOURCE_BEHIND` | 400 | `POST /.../step` | Source node tip is behind the instance's current height. |
| `INVALID_REQUEST` | 400 / 422 | All routes | Invalid UUID/query/JSON, missing/wrongly typed JSON fields (422), or `/reorg` list-size bounds (400). |
| `INVALID_HEIGHT` | 400 | `POST /.../reorg` | `to_height >= current_height`. |
| `BELOW_FORK_HEIGHT` | 400 | `POST /.../reorg` | `to_height < fork_height`. |
| `REORG_TOO_DEEP` | 400 | `POST /.../reorg` | `current_height - to_height > 1000`. |
| `INVALID_BLOCK_OFFSET` | 400 | `POST /.../reorg` | `add_txs[i].block_offset` outside `0..(current_height - to_height)`. |
| `INVALID_TX` | 400 | `POST /.../reorg` | Malformed or truncated raw transaction hex in `add_txs`. |
| `INVALID_ADDRESS` | 400 | `/reorg`, `/send` | Address failed `validateaddress` on the instance. |
| `BLOCK_TOO_LARGE` | 400 | `POST /.../reorg` | Built block exceeds template `sizelimit`. |
| `TOO_MANY_SIGOPS` | 400 | `POST /.../reorg` | Built block exceeds template sigop limit. |
| `BLOCK_LIMIT_EXCEEDED` | 400 | `POST /.../reorg` | Other block template limit exceeded. |
| `-32700` *(numeric)* | 400 | `/rpc` | Invalid JSON syntax. |
| `-32600` *(numeric)* | 400 *(single or rejected batch)* / 200 *(batch element)* | `/rpc` | Invalid request structure, ID/version, empty batch, or more than 100 elements. |
| `-32601` *(numeric)* | 404 *(single)* / 200 *(batch)* | `/rpc` | Method refused by proxy allowlist. |
| `-8` *(numeric)* | 400 *(single)* / 200 *(batch)* | `/rpc` | Proxy parameter bound violated (upstream may also use this code). |
| `-32603` *(numeric)* | 502 *(single)* / 200 *(batch)* | `/rpc` | Transport/read failure; also invalid upstream reply in a batch. |
| `INVALID_UNLOCK_PARAMS` | 400 | `POST /.../send` | Bad `txid`, `pubkey`, `redeem_script`, `m`, or negative `fee_sat`. |
| `TOO_MANY_OUTPUTS` | 400 | `POST /.../send` | `outputs` exceeds 1000 entries. |
| `UTXO_NOT_FOUND` | 400 | `POST /.../send` | `gettxout` returned null (UTXO spent or nonexistent). |
| `INSUFFICIENT_FUNDS` | 400 | `POST /.../send` | Output amount(s) + fee exceed UTXO value, are `<= 0`, or overflow. |
| `TX_REJECTED` | 400 | `POST /.../send` | `sendrawtransaction` rejected the sentinel transaction. |
| `INVALID_GC_AGE` | 400 | `POST /v1/shadowforks/gc` | `older_than_secs` must be `> 0`. |
| `INVALID_GC_LIMIT` | 400 | `POST /v1/shadowforks/gc` | `limit` must be `> 0`. |
| `GC_CONFIRM_REQUIRED` | 400 | `POST /v1/shadowforks/gc` | `dry_run: false` requires `"confirm": "apply"`. |
| `UNMATCHED_GC_EXCLUDE` | 400 | `POST /v1/shadowforks/gc` | `strict_exclude: true` and an `exclude` entry matched no live instance. |
| `NOT_FOUND` | 404 | `GET`/`DELETE`/`/start`/`/mine`/`/step`/`/reorg`/`/rpc`/`/send` | Unknown instance UUID. |
| `DUPLICATE_NAME` | 409 | `POST /v1/shadowforks`, `POST /.../start` | Create: a retained instance has that name (or it uses reserved `__warm-` prefix). Start: another instance with that name is `starting`, `running`, or `deleting`; DELETE the conflicting record or its namesake. |
| `CREATION_ABORTED` | 409 | `POST /v1/shadowforks` | Instance was deleted while creation was in flight. |
| `NOT_STARTABLE` | 409 | `POST /.../start` | Instance is owned by another operation or in a non-startable status (`starting`, `deleting`). |
| `LEGACY_INSTANCE` | 409 | `POST /.../start` | Datadir lacks v2 config marker (`# shadow-orchestrator-config-version=2`); delete and recreate. |
| `CHILD_STILL_RUNNING` | 409 | `POST /.../start` | Previous `dogecoind` PID is still alive; `DELETE` the instance instead. |
| `PORT_CONFLICT` | 409 | `POST /.../start` | Recovered instance's RPC/P2P ports belong to another instance. |
| `START_ABORTED` | 409 | `POST /.../start` | Instance was deleted while `/start` was in flight. |
| `INSTANCE_DEGRADED` | 409 | `/mine`, `/step`, `/reorg`, `/send`, mutating `/rpc` | Prepared-volume health probe marked instance degraded; only read-only diagnostic RPCs allowed. |
| `CHAIN_DIVERGED` | 409 | `POST /.../step` | Instance tip hash differs from source node hash at current height. |
| `MAX_INSTANCES` | 429 | `POST /v1/shadowforks`, `POST /.../start` | Admission reservations (`starting`, `running`, and counted `deleting`) + warm slots reached `MAX_INSTANCES`. Deleting retained Failed/Stopped records does not acquire capacity. |
| `CREATE_IN_PROGRESS` | 429 | `POST /v1/shadowforks` | `MAX_CONCURRENT_CREATES` permits are all in use; retry later. |
| `WARM_EVICTION_FAILED` | 503 | `POST /v1/shadowforks`, `POST /.../start` | Evicting a warm-pool slot to free capacity failed; retry later. |
| `NO_PORTS` | 503 | `POST /v1/shadowforks` | No free `(rpc_port, p2p_port)` pair available in `32000–32100`. |
| `DELETE_IN_PROGRESS` | 207 *(in `failed[]`)* | `POST /v1/shadowforks/gc` | Candidate raced with an in-flight create/start/delete owner; retry GC/DELETE later. |
| `CLEANUP_FAILED` | 500 *(or 207 in GC)* | `DELETE`, `POST /v1/shadowforks`, GC | Cleanup failed; instance kept as `failed` for retry. |
| `CLEANUP_RETRY_REQUIRED` | 500 | `POST /v1/shadowforks` | Uncertain prepared-volume create failed; record kept as `failed` for delayed `DELETE`/GC retry. |
| `BOOTSTRAP_FAILED` | 500 | `POST /v1/shadowforks` | Data copy, provisioner, or initial chain load failed. |
| `PREPARED_BASE_HEIGHT_MISMATCH` | 500 | `POST /v1/shadowforks` | Provisioned volume's actual base height disagreed with `PREPARED_VOLUME_BASE_HEIGHT`. |
| `ROLLBACK_FAILED` | 500 | `POST /v1/shadowforks` | `invalidateblock` rollback during setup failed. |
| `SPAWN_FAILED` | 500 | `POST /v1/shadowforks`, `POST /.../start` | Failed to spawn `dogecoind` (or binary failed capability check). |
| `RPC_TIMEOUT` | 500 | `POST /v1/shadowforks`, `POST /.../start` | `dogecoind` RPC did not become ready within timeout. |
| `IBD_TIMEOUT` | 500 | `POST /v1/shadowforks` | Node did not exit initial block download within `startup_timeout_secs`. |
| `WRONG_CHAIN_MODE` | 500 | `POST /v1/shadowforks` | Node reported a chain other than `shadowfork`. |
| `RPC_ERROR` | 500 / 502 | `/mine`, `/step`, `/reorg`, `/send` | Upstream `dogecoind` RPC call failed (`500` on `/mine`/`/step`, `502` on `/reorg`/`/send`). |
| `SOURCE_UNREACHABLE` | 502 | `POST /.../step` | Canonical source node RPC unreachable. |
| `RPC_RESPONSE_PARSE_ERROR` | 500 | `POST /.../mine` | Could not parse `generatetoaddress` response. |
| `PARSE_ERROR` | 500 | `/reorg`, `/send` | Unexpected JSON shape from `dogecoind`. |
| `BLOCK_BUILD_ERROR` | 500 | `POST /.../reorg` | Failed to construct or mine replacement block from template. |
| `BLOCK_REJECTED` | 500 | `POST /.../reorg` | `submitblock` rejected a re-mined block. |
| `BLOCK_NOT_ACCEPTED` | 500 | `POST /.../reorg` | Tip height after `submitblock` did not match expected height. |
| `AUDIT_READ_FAILED` | 500 | `GET /v1/audit` | Audit log unreadable or requested tail exceeds 16 MiB. |
| `INTERNAL_ERROR` | 500 | `POST /v1/shadowforks`, `POST /.../start` | Unexpected internal error or supervised task panic (instance marked `failed`). |

## Configuration

The server uses direct HTTP JSON-RPC with Basic authentication for source and
fork nodes. `dogecoin-cli` is optional for operators and is still used by the
real-binary test to prepare its source chain. Container images retain it for
those administrative commands.

### Environment Variables

These are native-server defaults (from `src/config.rs`). The Docker image sets container paths and `LISTEN_ADDR=0.0.0.0:8080`, and Compose sets `TESTNET_RPC_HOST=testnet-node`. For `PREPARED_VOLUME_*` variables, see [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md#prepared-volume-configuration-and-height-checks).

Configuration is captured once at startup. Invalid integers, unsupported backend
names, and unrecognized booleans stop startup with the variable name in the
error. Boolean settings accept case-insensitive `true/false`, `1/0`, `yes/no`,
and `on/off`. See [Breaking changes](CHANGELOG.md#breaking-changes) for the
complete list of formerly tolerated invalid inputs.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SOURCE_DATADIR` | Yes | — | Path to consistent frozen chain data (`blocks/`, `blocks/index/`, `chainstate/`) |
| `NETWORK` | No | `test` | Source chain: `test` or `main` |
| `DOGECOIND_PATH` | No | `/opt/dogecoin/bin/dogecoind` | Shadow-fork-enabled `dogecoind` binary |
| `DOGECOIN_CLI_PATH` | No | `/opt/dogecoin/bin/dogecoin-cli` | Legacy compatibility setting; HTTP RPC does not use it |
| `INSTANCE_BACKEND` | No | `local_copy` | `local_copy` or AWS/EKS `prepared_volume` |
| `TESTNET_RPC_HOST` | No | `127.0.0.1` | Canonical source node RPC host |
| `TESTNET_RPC_PORT` | No | `44555` | Canonical source node RPC port |
| `TESTNET_RPC_USER` | No | `shadowfork` | Source node RPC username (no `#`, newlines, NUL, or outer whitespace) |
| `TESTNET_RPC_PASS` | Yes | — | Source node RPC password (same character rules; passed via HTTP Basic auth, never argv) |
| `LISTEN_ADDR` | No | `127.0.0.1:8080` | HTTP API bind address |
| `INSTANCE_BASE_DIR` | No | `<data_local_dir>/shadow-orchestrator` | Base directory for instance data and audit logs (fallback `/tmp/shadow-orchestrator`) |
| `MAX_INSTANCES` | No | `1` | Maximum admission reservations (`starting` + `running` + counted `deleting` + warm pool; DELETE preserves the prior count) |
| `MAX_CONCURRENT_CREATES` | No | `1` | Maximum concurrent create operations in flight |
| `DEFAULT_USE_REFLINKS` | No | `false` | Default value for request body `use_reflinks` |
| `INSTANCE_DBCACHE_MB` | No | `50` | Per-instance `dogecoind` `dbcache` in MiB |
| `INSTANCE_MAXMEMPOOL_MB` | No | `50` | Per-instance `dogecoind` `maxmempool` in MiB |
| `INSTANCE_RPC_WORKQUEUE` | No | `128` | Per-instance `dogecoind` `rpcworkqueue` |
| `INSTANCE_RPC_THREADS` | No | `16` | Per-instance `dogecoind` `rpcthreads` |
| `SHADOWFORK_SCAN_THREADS` | No | `dogecoind` default | Block-index scan threads (`1..=64`); applied only to `shadowfork-snapshot-v3` binaries. Try `1` or `2` when several instances start concurrently. |
| `INSTANCE_STARTUP_TIMEOUT_SECS` | No | `1800` | Default create startup timeout in seconds (request override capped at `21600`) |
| `WARM_POOL_SIZE` | No | `0` | Hidden preloaded `local_copy` instances kept ready for fast auto-height creates |
| `SOURCE_HEIGHT_MARKER` | No | — | Optional path to a numeric or `{"height":N}` marker for a frozen source datadir |
| `SOURCE_FLUSH_BEFORE_COPY` | No | `false` | Call source `gettxoutsetinfo` before copy (prefer offline frozen bases instead) |
| `SOURCE_FLUSH_TIMEOUT_SECS` | No | `300` | Timeout in seconds for the pre-copy source flush RPC |
| `STALE_INSTANCE_WARNING_SECS` | No | `21600` | Age in seconds after which list/get marks an instance `stale: true` with a warning |
| `GC_DEFAULT_MIN_AGE_SECS` | No | `86400` | Default `older_than_secs` for `POST /v1/shadowforks/gc` |
| `GC_DEFAULT_LIMIT` | No | `10` | Default `limit` for `POST /v1/shadowforks/gc` |
| `RECOVERY_AUTO_CLEANUP_STALE` | No | `false` | If `true`, startup recovery deletes stale prepared-volume metadata whose Pod/Service is gone; default keeps it visible as `failed` |
| `API_KEY` | Yes* | — | Secret required in `X-API-Key` (and `/rpc` Basic password). Required unless `ALLOW_UNAUTHENTICATED=true` on loopback; empty values refused |
| `ALLOW_UNAUTHENTICATED` | No | `false` | Local dev only: disable API auth. Refused unless `LISTEN_ADDR` is loopback |
| `ALLOW_QUERY_API_KEY` | No | `false` | Opt in temporarily to legacy `/rpc?api_key=` authentication during migration; prefer Basic auth or `X-API-Key` |
| `CORS_ALLOWED_ORIGINS` | No | empty (off) | Comma-separated exact HTTP(S) origins (no wildcards, paths, or trailing slashes) |
| `RPC_PROXY_EXTRA_METHODS` | No | — | Comma-separated lowercase RPC method names to allow in addition to the default 38 |
| `RPC_PROXY_ALLOW_ALL_METHODS` | No | `false` | Disable RPC proxy allowlist and parameter checks (not recommended: exposes wallet keys, file writes, and `stop`) |
| `RUST_LOG` | No | `shadow_orchestrator=info` | Standard `tracing_subscriber` filter (module targets use `shadow_orchestrator::*`) |

### Shadow fork parameters

Each instance's `dogecoin.conf` starts with `# shadow-orchestrator-config-version=2` and sets:
- `shadowfork=1` and `shadowforkheight=<height>` (or `tip` for local auto-height instances with a binary advertising `shadowfork-cut-tip-v1`). The cut erases inherited entries above the fork point and is recorded on first start so restarts preserve mined and stepped blocks. Older binaries retain single-start auto-height behavior with a warning; upgrade the binary to enable the tip cut.
- `shadowforkchain=test` (or `main`, matching `NETWORK`).
- `shadowforkmaturity=1`: 1-block coinbase maturity for fast testing.
- Trivial PoW: minimum mining difficulty.

### Block-index snapshot

Instances load their block index much faster when a v3 block-index snapshot exists (testnet at 30M blocks: ~7–10 s instead of ~85 s; fresh fork with a cut ~25 s instead of ~170 s). Local instances read `<root>/<network>/blockindex.dat` in place (read-only), where `<root>` is the first existing `shadow-snapshots` directory in the source `-datadir` (parent of `testnet3`) or its parent. Build or refresh it with the source node **stopped**:

```bash
DOGECOIND_PATH=/path/to/dogecoind SOURCE_DATADIR=/path/to/testnet3 NETWORK=test \
  shadow-orchestrator build-snapshot
```

This subcommand never stops a running node and fails if the datadir is locked. It also recovers and compacts the source chainstate WAL. See [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md#how-to-build-snapshots) for Docker, systemd, and AWS instructions.

**Memory**: Snapshots speed startup but do not reduce memory. Budget ~7 GB RSS per running testnet instance at 30M blocks (growing with chain height) plus `INSTANCE_DBCACHE_MB`, including warm-pool slots.

## Ports

| Port | Protocol | Description |
|------|----------|-------------|
| `44555` | TCP | Canonical source node RPC (private) |
| `8080` | TCP | Orchestrator HTTP API |
| `32000–32100` | TCP | Local-copy instance RPC/P2P port pool (private; 2 ports per instance) |

## Tests

CI (`.github/workflows/ci.yml`) runs on every pull request with Rust `1.100.1`:

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
for f in scripts/*.sh; do bash -n "$f"; done
bash scripts/prepared_volume_height_selection_test.sh
bash scripts/prepared_volume_pod_command_test.sh
bash scripts/prepared_volume_cleanup_test.sh
bash scripts/prepared_volume_manifest_test.sh
```

Tests that require a real shadow-fork `dogecoind` are `#[ignore]`d in CI and should be run by hand before releases:

```bash
SHADOW_E2E_DOGECOIND=/path/to/src/dogecoind cargo test -- --ignored local_copy_real_binary
DOGECOIND=/path/to/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh
DOGECOIND=/path/to/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh --snapshot 0
```

## Documentation

- **[DEPLOYMENT.md](DEPLOYMENT.md)** — Docker Compose, native/systemd deployment, TLS reverse proxy, and capacity planning
- **[RUNNING_AGAINST_TESTNET.md](RUNNING_AGAINST_TESTNET.md)** — Step-by-step local testnet walkthrough (Docker Compose and native)
- **[SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md)** — Storage layout, v3 block-index snapshots, restarts, and the AWS/EKS prepared-volume backend
- **[SECURITY.md](SECURITY.md)** — Trust boundary, threat model, RBAC/credential guidance, and vulnerability reporting
- **[CONTRIBUTING.md](CONTRIBUTING.md)** — Toolchain setup, building the Dogecoin fork, running unit/integration tests, and PR guidelines
- **[CHANGELOG.md](CHANGELOG.md)** — Release notes and upgrade instructions

## Related

- [Dogecoin Core Shadow Fork Mode](https://github.com/DogeOS69/dogecoin/tree/feat/shadow) — C++ Dogecoin Core fork with `--enable-shadowfork` support

## License

MIT. See [LICENSE](LICENSE).
