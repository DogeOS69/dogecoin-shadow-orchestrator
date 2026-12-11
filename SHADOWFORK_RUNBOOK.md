# Shadowfork Runbook

Operational guidance for local-copy forks and the optional AWS/EKS prepared-volume backend.

It covers:

- the storage layout
- what changed in the orchestrator
- what changed in the custom Dogecoin node
- how to build the shared snapshot artifact
- how forks use that snapshot
- prepared-volume height checks, cleanup and cost controls

## Current status

The fast path is a shared block-index snapshot (format 3) that dogecoind uses as a hint to load the block index in parallel. The fork's own datadir stays the only source of block-index data.

Important distinction:

- the custom `dogecoind` supports the snapshot when `dogecoind -version` lists `shadowfork-snapshot-v3` (the Dockerfile pins DogeOS69/dogecoin feat/shadow at `ccdd352d18edd10ecf04ae3a829e0e260b107b57`, including tip-cut support and the trusted-cut tip guard)
- the orchestrator turns the snapshot on for every fork create, with or without `fork_height`, and only when the binary advertises `shadowfork-snapshot-v3`
- per-fork opt-out still exists through `disabled_features: ["snapshot"]`
- local-copy runs child processes; prepared-volume runs a separate Pod/Service per fork
- the EBS prepared-base workflow is handled by operator scripts under `scripts/`

## What changed

### Orchestrator

The orchestrator was changed to make fork creation safer and more controllable:

- source flush before copy is supported
- create concurrency is capped
- live fork count is capped
- per-request reflink behavior is supported with `use_reflinks`
- per-request optimization opt-outs are supported with `disabled_features`
- warm-pool instances are supported
- local forks read the source node's shared snapshot in place (`-shadowforksnapshotroot`); nothing is copied per fork

Bootstrap rules for `blocks/`:

- `blocks/index/` is always a physical copy
- the latest `blk*.dat` and `rev*.dat` files are always physical copies
- older immutable `blk*.dat` and `rev*.dat` files are:
  - reflinked when requested and supported
  - otherwise symlinked
- `chainstate/` is always a physical copy

This avoids mutating the source LevelDB and avoids sharing the writable tail block files with forks.

### Dogecoin node

The custom Dogecoin build gained a shadowfork-only snapshot system:

- `-buildshadowforksnapshot` builds one shared snapshot from a stopped source chain datadir and exits
- `-shadowforkusesnapshot` controls whether shadowfork startup uses the snapshot (dogecoind default: off; the orchestrator turns it on)
- `-shadowforksnapshotroot=<dir>` points to the shared snapshot root
- `-shadowforkscanthreads=<n>` sets the threads of the parallel block-index scan (default: number of cores, at most 8)

The snapshot (format 3, capability `shadowfork-snapshot-v3`) is the list of the source node's active-chain block hashes, 32 bytes per block: about 958 MB for testnet at 30M blocks.

Startup with the snapshot:

1. read the snapshot (hash list) and check its size, genesis, tip and end marker
2. scan every `blocks/index` record of the fork's own datadir on several threads, checking each header against its key and each parent link against the snapshot
3. entries off the snapshot chain (side branches, blocks the fork mined, source blocks added after the snapshot) load the normal way
4. the result is the same block index as the normal load, only faster

With a startup cut (`-shadowforkheight`), the first start loads with the snapshot, erases the inherited entries above the cut with the same parallel scan, then reloads (with the snapshot again). Later restarts load once.

A missing, damaged, old-format (v2), foreign or very different snapshot only makes startup slower: dogecoind logs `not using the block-index snapshot: <reason>` and uses the normal load.

Additional shadowfork-specific fixes were added so this path stays fast and functional:

- versionbits state lookups no longer walk deep inherited history in shadowfork mode
- shadowfork mining no longer drags deep ancestor walks into `TestBlockValidity`
- `getblock` works on instant-mined shadowfork blocks without failing PoW checks
- clean restart persists locally mined shadowfork blocks correctly

## Storage layout

The storage layout is intentionally split into three parts.

### 1. Canonical source data

This is the real source chain state. Forks must never write here.

Testnet example:

```text
/dogecoin-data/
├── testnet3/
│   ├── blocks/
│   ├── blocks/index/
│   ├── chainstate/
│   ├── wallet.dat
│   └── ...
└── shadow-snapshots/
    └── test/
        └── blockindex.dat
```

Mainnet example:

```text
/dogecoin-data/
├── blocks/
├── blocks/index/
├── chainstate/
├── wallet.dat
└── shadow-snapshots/
    └── main/
        └── blockindex.dat
```

### 2. Shared snapshot artifact

This is the reusable fast-start artifact built from the source chain.

Locations:

- testnet source: `<source-root>/shadow-snapshots/test/blockindex.dat`
- mainnet source: `<source-datadir>/shadow-snapshots/main/blockindex.dat`

For a layout where the source chain is `/dogecoin-data/testnet3`, the expected shared snapshot path is:

```text
/dogecoin-data/shadow-snapshots/test/blockindex.dat
```

### 3. Per-fork instance data

Each fork has its own instance root.

Example:

```text
/dogecoin-data/shadow-instances/<instance-id>/
├── dogecoin.conf
└── shadowfork/
    ├── blocks/
    ├── blocks/index/
    ├── chainstate/
    ├── wallet.dat
    ├── peers.dat
    ├── mempool.dat
    ├── debug.log
    └── ...
```

Notes:

- `shadowfork/` is the actual Dogecoin datadir for a forked node
- local forks get `-shadowforksnapshotroot=<source snapshot root>` on the command line and read the source's file in place (read-only, at startup only); instance roots made by older orchestrators may still hold a copy in `shadow-snapshots/`, which is no longer used and can be deleted
- prepared-volume forks find `/data/shadow-snapshots/<network>/blockindex.dat` on their restored volume

That split is deliberate:

- source data stays immutable
- snapshot data is shared and rebuildable
- fork state stays isolated and disposable

## Prepared base workflow

The fast AWS/EKS path is:

1. keep the canonical source chain on its own EBS volume
2. build or refresh the shared `blockindex.dat` (format 3) on a warmed source or restore PVC, with its node stopped
3. create a new prepared base volume from a source EBS snapshot
4. copy the validated `blockindex.dat` into that prepared base volume (the script refuses a file that is not format 3)
5. snapshot the prepared base volume
6. create future disposable per-instance volumes from that prepared snapshot

AWS and Kubernetes operations stay in external operator scripts under `scripts/` rather than inside the Rust runtime, keeping cloud dependencies isolated while each `prepared_volume` instance runs in its own EBS-backed Pod and Service.

### Scripts

- [prepare_shadowfork_base.sh](scripts/prepare_shadowfork_base.sh)
  - creates a prepared base volume from a source chain snapshot
  - mounts it alongside a warmed source PVC
  - checks that `shadow-snapshots/<network>/blockindex.dat` is format 3 and copies it
  - removes stale `shadow-instances/` and lock files
  - writes `shadowfork-base.json`
  - snapshots the prepared base volume
- [verify_shadowfork_prepared_snapshot.sh](scripts/verify_shadowfork_prepared_snapshot.sh)
  - restores a temporary volume from a prepared snapshot
  - mounts it in Kubernetes
  - verifies `shadow-snapshots/<network>/blockindex.dat` (format 3 header), `blocks/`, and `chainstate/`
  - deletes the temporary pod/PVC/PV/volume
- [prepared_volume_instance.sh](scripts/prepared_volume_instance.sh)
  - create/delete adapter for the `prepared_volume` backend
  - restores one volume from the prepared snapshot per fork
  - creates one PV/PVC, pod, and Service per fork
  - returns structured JSON to the orchestrator on create

### Current backend state

There are now two orchestrator backends:

- `local_copy`
  - current default
  - existing directory-bootstrap path
  - supports warm pool and explicit `start`
- `prepared_volume`
  - behind `INSTANCE_BACKEND=prepared_volume`
  - uses the external provisioner script `scripts/prepared_volume_instance.sh`
  - creates one volume, PV, PVC, pod, and Service per fork from a prepared snapshot
  - treats an explicit `fork_height` below the prepared snapshot height as a requested minimum and starts at the prepared base
  - starts at the prepared base and imports canonical source blocks forward for explicit heights above the prepared base, capped by `PREPARED_VOLUME_MAX_FORWARD_BLOCKS`
  - keeps AWS logic out of the Rust runtime

Current limitation:

- warm-pool and explicit `start` are still `local_copy`-only
- exact historical fork heights below the prepared base require `local_copy` or a prepared snapshot at that boundary
- large requests above the prepared base require a fresher prepared snapshot instead of replaying millions of source blocks through RPC
- prepared-volume restart recovery is probe-based, not full reconcile/recreate yet

### Kubernetes prerequisites

Apply the prepared-volume RBAC before running the orchestrator with `INSTANCE_BACKEND=prepared_volume`, and set the orchestrator Pod's `serviceAccountName: shadow-orchestrator`:

```bash
kubectl apply -f k8s/shadow-orchestrator-prepared-volume-rbac.yaml
```

The manifest creates the `shadow-orchestrator` ServiceAccount in the dedicated `shadowfork` namespace. To change it, replace every namespace in the manifest and set `PREPARED_VOLUME_NAMESPACE` to the same value. PV and VolumeAttachment rights remain cluster-wide: use a dedicated cluster. See [SECURITY.md](SECURITY.md) for the trust boundary and residual permissions.

Restored prepared volumes are XFS clones from snapshots, so the static PVs generated by the scripts mount with `nouuid`. Keep that mount option if you adapt the manifests; otherwise multiple restored volumes from the same snapshot can fail to mount on the same node.

## How to build snapshots

### Preconditions

- a dogecoind whose `-version` lists `shadowfork-snapshot-v3` (the same binary the forks use)
- a source `main`, `test` or `regtest` datadir, not a shadowfork datadir, unpruned (a normal non-shadow node's datadir is fine)
- the source node **stopped**: the build takes the datadir lock and refuses (`Cannot obtain a lock on data directory`) while the node runs. Nothing here stops a node for you.
- write access to the source datadir (the orchestrator itself mounts it read-only; build from a one-off process with the node's own user and mount)

It takes about as long as a normal block-index load plus a few seconds (testnet at 30M blocks: about 100 s, 958 MB file).

### Local source: `shadow-orchestrator build-snapshot`

The orchestrator binary has an explicit admin subcommand. It reads `DOGECOIND_PATH`, `SOURCE_DATADIR` and `NETWORK` (the same variables as the server; no RPC credentials), writes the file where forks will look for it, and checks the result:

```bash
DOGECOIND_PATH=/usr/local/bin/dogecoind \
SOURCE_DATADIR=/var/lib/dogecoin/testnet3 \
NETWORK=test \
shadow-orchestrator build-snapshot
# Optional: --conf /absolute/path/to/source/dogecoin.conf
```

It runs `dogecoind -datadir=<base> -shadowfork=0 -testnet=<0|1> -regtest=<0|1> -txindex=1 -daemon=0 -server=0 -listen=0 -printtoconsole=1 -shadowforksnapshotroot=<root> -buildshadowforksnapshot=1` (`<base>` is the parent of `testnet3`/`regtest` and the datadir itself for main; `<root>` is the first existing `shadow-snapshots` directory in `<base>` or its parent, else `<base>/shadow-snapshots`, the same place instances read). `--conf` is the only accepted option; the network, datadir, root and mode can't be overridden. If the source node is running it fails with "the source datadir ... is locked ... Stop it first; this command never stops it".

For systemd, stop the service using that base before building as the base's owner,
then restart it. Never run a snapshot builder against a live database.

The included Compose workflow prepares a separate frozen base and builds its
snapshot with `docker compose run --rm --no-deps prepare-source`, while the source
node is stopped. See [DEPLOYMENT.md](DEPLOYMENT.md#docker-compose). The orchestrator
mounts that base read-only at `/source`; its snapshot root is
`/source/shadow-snapshots`. To refresh, retire forks and replace the frozen base
with a newly prepared volume. Do not mutate a base still linked by local forks.

### Raw dogecoind command

For testnet, pass the parent of `testnet3` as `-datadir`, not `testnet3` itself:

```bash
/path/to/dogecoind -testnet -txindex=1 -daemon=0 -server=0 -listen=0 \
  -datadir=/dogecoin-data \
  -shadowforksnapshotroot=/dogecoin-data/shadow-snapshots \
  -buildshadowforksnapshot
# -> /dogecoin-data/shadow-snapshots/test/blockindex.dat
```

Mainnet: the same without `-testnet`; the file is `<root>/main/blockindex.dat`.

### AWS prepared volumes

Build on the warmed source (or restore) PVC with its node stopped, using the image that runs the forks, for example a one-off pod that mounts the PVC at `/dogecoin-data` and runs the raw command above. Then rerun `scripts/prepare_shadowfork_base.sh` to make a new prepared snapshot and point `PREPARED_VOLUME_SNAPSHOT_ID` at it. Prefer warmed source storage; cold EBS reads can dominate build time.

### What the command does

`-buildshadowforksnapshot`:

- opens the stopped source chain databases normally (one full block-index load)
- recovers the chainstate LevelDB write-ahead logs into table files and retires
  the old logs before building the block-index snapshot; the snapshot file
  itself contains no chainstate data
- writes the active chain's block hashes to a unique temp file, syncs it and renames it over `blockindex.dat`
- exits

It is a preparation step, not a background daemon feature.

For a frozen local source or prepared-volume refresh, explicitly stop its node,
run `build-snapshot`, then use that refreshed datadir as the base for future
copies. Keep the base frozen while forks reference its block files. This pays
chainstate log recovery once during preparation rather than once per fresh
fork. The existing builder already does this; no separate LevelDB repair or
manual log deletion is needed. If the source resumes syncing, its logs grow
again and the saving may shrink until the next stopped-source refresh. Never
open a running source's LevelDB or remove its logs. Normal fork creation does
not open the source databases or stop its node.


### Measured stopped-source refresh and single-start auto height

Testnet at height 29,931,037, dogecoind `b520adb85`, v3 snapshot, debug
orchestrators, `use_reflinks=true`, source RPC flush off. Each create used a
fresh fork copy. One run per case on a shared host; copying still uses the same
algorithm and varies with I/O contention and cache warmth.

| Orchestrator / source | Height | Copy (s) | Initial RPC wait (s) | Extra restart (s) | Create total (s) |
|---|---|---:|---:|---:|---:|
| Baseline / unrefreshed | tip-100 | 39.5 | 17.2 | — | 56.7 |
| Baseline / unrefreshed | auto | 45.3 | 13.2 | 15.7 | 74.2 |
| Single start / unrefreshed | tip-100 | 16.8 | 15.2 | — | 32.0 |
| Single start / unrefreshed | auto | 32.4 | 13.2 | — | 46.1 |
| Single start / refreshed | tip-100 | 34.1 | 11.2 | — | 45.3 |
| Single start / refreshed | auto | 23.3 | 11.2 | — | 34.9 |

The stopped-source `build-snapshot` took 115.9 s and reduced chainstate WAL
from 105,569,738 bytes across two logs to 55 bytes in a new log. Fresh-copy
chainstate opening went from about 3–4 s to under 1 s (debug.log timestamp
resolution is 1 s). The auto-height change removes the measured 15.7 s restart.
Do not attribute all total-time differences to these changes: copy time alone
ranged from 16.8 to 45.3 s. Explicit-height startup behavior is unchanged.

### Snapshot rebuild policy

The system is intentionally simple:

- keep one latest snapshot per source chain
- newer is better
- a stale snapshot still works: blocks the source added after it load the normal way, within a budget; past that, dogecoind falls back to the normal load
- rebuild after the source has moved far ahead, or the speed-up shrinks
- prepared-volume requests below the snapshot tip are clamped to the prepared base
- prepared-volume requests too far above the snapshot tip fail with `PREPARED_FORWARD_DELTA_TOO_LARGE`

There is no multi-snapshot catalog.

## How forks use the snapshot

### Orchestrator behavior

Every fork create writes

```ini
shadowforkusesnapshot=1
```

to the fork's `dogecoin.conf`, with or without a `fork_height` (both backends), unless the request disables it:

```json
{
  "name": "my-fork",
  "fork_height": 30348050,
  "disabled_features": ["snapshot"]
}
```

which writes `shadowforkusesnapshot=0`. A request with that opt-out doesn't take a warm-pool instance (those use the snapshot).

At every local spawn the orchestrator runs `dogecoind -version`:

- binary lists `shadowfork-snapshot-v3`: it adds `-shadowforksnapshotroot=<source snapshot root>`, so the fork reads the source's file in place
- binary doesn't: it adds `-shadowforkusesnapshot=0` (command-line arguments override the conf) and logs a warning. Older binaries had a different snapshot path that was not safe with a startup cut.

The prepared-volume pod does the same check against the binary in the image and passes `-shadowforksnapshotroot=/data/shadow-snapshots`, or `-shadowforkusesnapshot=0` with a stderr line.

At create the orchestrator logs whether the source snapshot file is there and has a format-3 header (a header check only; dogecoind checks the rest). Instances created by older orchestrators keep `shadowforkusesnapshot=0` in their conf; recreate them to get the fast start.

### Fallback behavior

dogecoind falls back to the normal `blocks/index` load, with `not using the block-index snapshot: <reason>` in the fork's `debug.log`, for example when:

- the snapshot file is missing
- it is an older format (v2 files from before `shadowfork-snapshot-v3` are ignored: rebuild them)
- the size, header, genesis, tip or end marker doesn't match
- the fork's datadir leaves the snapshot chain below its best height, or too many entries are off the snapshot chain
- a `blocks/index` record is malformed or LevelDB reports an error

A successful load logs `LoadBlockIndexDBWithSnapshot: loaded N block index entries (M on the snapshot chain ...)`.

### Memory sizing

The snapshot speeds up startup; it doesn't reduce memory. A testnet fork at 30M blocks peaks at about 7.1-7.5 GB RSS while loading and holds about 6.4-6.7 GB afterwards, the same as the normal load (7.1 GB). It grows with chain height. Size hosts and pod limits for about 7 GB per running testnet fork plus `dbcache`, and count warm-pool instances.

Set `SHADOWFORK_SCAN_THREADS` to an integer from 1 through 64 to write
`shadowforkscanthreads=<n>` into each fork's conf. Unset uses dogecoind's default
(number of cores, at most 8). Both local-copy starts and prepared-volume pods
apply it only when the binary advertises `shadowfork-snapshot-v3`, even if the
snapshot itself is disabled. Local starts reconcile the conf on every spawn,
so replacing the binary with an older one removes the setting. Invalid values
are rejected before server startup or prepared-volume resource creation.

Several forks starting at once (warm-pool refill, concurrent creates up to
`MAX_CONCURRENT_CREATES`) share the CPU. Try `SHADOWFORK_SCAN_THREADS=2` or `1`
for several simultaneous starts, then measure on the target host. Allow CPU
headroom for running forks and the orchestrator; this caps each fork's scan
workers, not total process threads or memory.

## Restarts and instances from older versions

dogecoind (capabilities `shadowfork-flags-v2 shadowfork-cut-v1`) records the
startup cut in the instance's block index on first start and erases the
inherited source blocks above it. Restarting with the same
`shadowforkheight` (or none) keeps the chain, including mined and stepped
blocks; a different height is refused.

Local auto-height instances use `shadowforkheight=tip` with binaries advertising
`shadowfork-cut-tip-v1`. They start once at the loaded active tip and erase
inherited side branches and headers above it. The node records the numeric cut;
restarts with `tip` keep it and preserve mined and stepped blocks. The original
`fork_height` is also saved in `instance.json`. Older binaries keep the single
start without a cut and log a warning; upgrade the binary to enable tip cuts for
new instances. Existing instances retain their original startup configuration.

Instances created by earlier orchestrator versions (configs with
`shadowfork=<height>`, no `# shadow-orchestrator-config-version=2` line) cannot
be restarted safely with this dogecoind: the old binary left the inherited
blocks in the block index and cut again on every start. The orchestrator marks
them `failed` on recovery, `POST /v1/shadowforks/{id}/start` returns
`LEGACY_INSTANCE`, and prepared-volume pods refuse such volumes. Delete and
recreate them.

The orchestrator checks `dogecoind -version` for both capability tokens before
starting any local instance, and the prepared-volume pod checks the binary it
is about to run. `shadowfork-snapshot-v3` is optional: without it forks start
with the snapshot off.

## Prepared-volume configuration and height checks

All AWS actions are opt-in. The server defaults to local-copy, one live fork,
one concurrent create and no warm pool. A prepared-volume configuration needs:

```bash
export INSTANCE_BACKEND=prepared_volume
export PREPARED_VOLUME_PROVISIONER="$(pwd)/scripts/prepared_volume_instance.sh"
export PREPARED_VOLUME_NAMESPACE=shadowfork
export PREPARED_VOLUME_RESOURCE_SCOPE=shadowfork-testing
export PREPARED_VOLUME_SNAPSHOT_ID=snap-REPLACE_ME
export PREPARED_VOLUME_AVAILABILITY_ZONE=us-east-1a
export PREPARED_VOLUME_STORAGE_CLASS=gp3-xfs-retain
export PREPARED_VOLUME_IMAGE=registry.example.com/dogecoin-shadow:reviewed
export PREPARED_VOLUME_BASE_HEIGHT=30000000
export PREPARED_VOLUME_MAX_FORWARD_BLOCKS=10000
export PREPARED_VOLUME_IOPS=3000
export PREPARED_VOLUME_THROUGHPUT=125
```

Build the runtime with `docker build --target dogecoin-runtime -t dogecoin-shadow:local .`
and publish it to your own registry. `PREPARED_VOLUME_IMAGE` (or `DOGECOIN_IMAGE`)
is required; the placeholder is refused. The generated RPC URL stays internal to the cluster;
remote clients should use the orchestrator proxy with API-key authentication.

### Prepared-volume environment variables

All variables below are read from `src/config.rs` when `INSTANCE_BACKEND=prepared_volume`:

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `PREPARED_VOLUME_PROVISIONER` | No | `/opt/shadow-orchestrator/scripts/prepared_volume_instance.sh` | Path to the create/delete provisioner script |
| `PREPARED_VOLUME_NAMESPACE` | No | `shadowfork` | Dedicated Kubernetes namespace for per-instance Pods/Services/PVCs |
| `PREPARED_VOLUME_RESOURCE_SCOPE` | No | `orchestrator-<namespace>` | Ownership tag scope (fallbacks: `SHADOWFORK_RESOURCE_SCOPE`, `CLUSTER_NAME`) |
| `PREPARED_VOLUME_SNAPSHOT_ID` | Yes | — | Prepared EBS snapshot ID (`snap-...`) |
| `PREPARED_VOLUME_AVAILABILITY_ZONE` | Yes | — | EBS availability zone (e.g. `us-east-1a`) |
| `PREPARED_VOLUME_STORAGE_CLASS` | No | `gp3-xfs-retain` | Static PVC StorageClass |
| `PREPARED_VOLUME_NODE_NAME` | No | — | Optional Kubernetes node pin in the selected AZ |
| `PREPARED_VOLUME_IMAGE` | Yes | — | Reviewed `dogecoin-runtime` image (fallback: `DOGECOIN_IMAGE`; placeholder refused) |
| `PREPARED_VOLUME_DOGECOIND_BIN` | No | `/usr/local/bin/dogecoind` | Path to `dogecoind` inside the runtime container |
| `PREPARED_VOLUME_TYPE` | No | `gp3` | EBS volume type |
| `PREPARED_VOLUME_IOPS` | No | `3000` | Provisioned EBS IOPS (baseline gp3) |
| `PREPARED_VOLUME_THROUGHPUT` | No | `125` | Provisioned EBS throughput in MiB/s (baseline gp3) |
| `PREPARED_VOLUME_BASE_HEIGHT` | Recommended | — | Prepared snapshot height for early pre-allocation rejection of oversized deltas |
| `PREPARED_VOLUME_MAX_FORWARD_BLOCKS` | No | `10000` | Max canonical blocks imported above base (`0` disables above-base imports) |
| `PREPARED_VOLUME_DISABLE_WALLET` | No | `false` | Pass `-disablewallet=1` to instance Pods |
| `PREPARED_VOLUME_SKIP_WALLET_RESCAN` | No | `true` | Skip wallet rescan on Pod startup |
| `PREPARED_VOLUME_MEMORY_ONLY_WALLET` | No | `false` | Keep instance wallet in memory only |
| `PREPARED_VOLUME_TRUST_STARTUP_CUT` | No | `false` | Require the prepared metadata base to equal the copied chainstate tip; historical trusted cuts are refused |
| `PREPARED_VOLUME_WALLET_FILE` | No | `shadowfork-wallet.dat` | Wallet filename used inside the instance datadir |
| `PREPARED_VOLUME_WALLET_KEYPOOL` | No | `1` | Wallet `-keypool` size for instance Pods |

Enable `PREPARED_VOLUME_TRUST_STARTUP_CUT` only when the prepared metadata base
equals the copied chainstate tip. The node leaves those coins unchanged and
records a cut at that tip. A lower requested cut with trust enabled is a startup
error; the node does not silently fall back to a potentially long ordinary
rewind. An interrupted PENDING trusted cut below its original source tip is
also refused. Use an ordinary cut with trust disabled for a deliberate historical
rewind, or rebuild a prepared base whose metadata does not match its copied state.

Older node builds allowed a trusted historical cut to retain source-tip coins
while relabelling the active tip. Already APPLIED instances remain loadable for
compatibility, but their coins are not detected or repaired on restart. Recreate
any instance that used that older behavior from a consistent source copy; changing
restart flags cannot repair it. This setting defaults off and is never enabled
automatically for snapshots or forward imports. Use a node build with the trusted
cut tip guard when enabling it; older builds do not enforce the restriction.

Prepared height semantics:

- Omitted/zero `fork_height` selects the positive `height` in `shadowfork-base.json`.
- Below-base requests clamp to the base; they do not reconstruct historical state.
- Above-base requests start at the real base and import source blocks up to the
  requested height. The maximum delta defaults to 10000; set it to zero to disable
  these imports. Larger deltas fail with `PREPARED_FORWARD_DELTA_TOO_LARGE`.
- `PREPARED_VOLUME_BASE_HEIGHT` must agree with the actual prepared metadata. Set
  it so the server can reject oversized requests before provisioning resources.
- Update an old prepared snapshot by building a fresh one, never by editing its
  height metadata. To test exact earlier heights, choose `local_copy` instead.

A prepared snapshot's chainstate, block index, snapshot artifact, and metadata
must describe the same frozen base. A newer live source RPC alone does not
update an old prepared volume.

## Preparing and verifying an EBS base

These operator commands allocate AWS storage. Review snapshot size and regional
pricing first. Use a warmed source PVC with a format-3 block-index snapshot and
an EBS snapshot of the same frozen chain. Choose a dedicated namespace and a
node in the selected availability zone. The scripts infer the region from a
standard AZ and check it against `AWS_REGION`/`AWS_DEFAULT_REGION`; for nonstandard
AZs set the region explicitly.

Preparation/verification helpers use a digest-pinned Debian image and non-root
UID/GID `1000:1000` by default. Source directories must be readable and destination
directories writable by that identity. If your source uses a different non-root
owner, set `PREPARED_HELPER_UID` and `PREPARED_HELPER_GID` to that owner; adapt
ownership offline before preparing. `PREPARED_HELPER_IMAGE` overrides the helper
image only with a `@sha256:<digest>` pin and must provide Bash and GNU coreutils.
The verify pod mounts data read-only; neither helper mounts a service-account
token. They use JSON manifests and JSON AWS tags.

```bash
scripts/prepare_shadowfork_base.sh \
  --namespace shadowfork --network test \
  --source-pvc source-chain-pvc --source-snapshot-id snap-REPLACE_ME \
  --availability-zone us-east-1a --node-name worker.example.com \
  --prepared-name shadowfork-base --height 30000000 \
  --iops 3000 --throughput 125 --wait-for-prepared-snapshot

scripts/verify_shadowfork_prepared_snapshot.sh \
  --namespace shadowfork --network test \
  --prepared-snapshot-id snap-REPLACE_ME \
  --availability-zone us-east-1a --node-name worker.example.com
```

Preparation leaves its PV/PVC and build volume for inspection on success (and
removes the copy pod unless `--keep-copy-pod`). After its EBS snapshot completes,
delete these temporary resources explicitly. Verification restores a temporary
volume and cleans its Pod/PVC/PV, stale VolumeAttachment and EBS volume before
exiting. It checks snapshot format, chain layout, and positive metadata height;
it does not prove the complete chain works. Run an actual fork smoke test too.

## Cleanup, cost and recovery

Default fork volumes are gp3, **3000 IOPS / 125 MiB/s**. Sizes come from snapshots;
there is no fixed 150-GiB assumption. Higher provisioned IOPS/throughput and Fast
Snapshot Restore require an explicit operator decision. Snapshot storage, build
volumes, restored fork volumes, and any EKS capacity continue to cost money until
removed. No automatic cloud cleanup is triggered merely by a stale warning.

Set a stable, deployment-specific `PREPARED_VOLUME_RESOURCE_SCOPE` (fallbacks:
`SHADOWFORK_RESOURCE_SCOPE`, `CLUSTER_NAME`, then `orchestrator-<namespace>`). New
volumes carry `ShadowForkInstanceId` and `ShadowForkScope` tags; Kubernetes objects
carry `shadowfork-instance-id`. Cleanup is keyed by ID and stored scope.

Expected deletion order is Service/Pod, PVC/PV, stale VolumeAttachment after the
Pod is gone, then the tagged EBS volume. If interrupted, retry DELETE while the
instance is still listed. For manual recovery, inspect resource ownership first:

```bash
scripts/prepared_volume_instance.sh delete \
  --instance-id <uuid> --namespace shadowfork \
  --availability-zone us-east-1a --resource-scope shadowfork-testing
```

Provide `--pv-name`, `--pvc-name`, and `--volume-id` for old unlabeled resources.
Audit events persist at `$INSTANCE_BASE_DIR/audit/shadowfork-events.jsonl` and are
available through authenticated `/v1/audit`. Retain external cluster/cloud logs too.

List/get returns `age_secs`, `stale`, and `warning` (default warning age 21600 s).
Use GC to review old user forks:

```bash
curl --fail-with-body -X POST "$SHADOWFORK_API_URL/v1/shadowforks/gc" \
  -H "X-API-Key: $SHADOWFORK_API_KEY" -H 'Content-Type: application/json' \
  -d '{"older_than_secs":86400,"limit":10,"exclude":["fork-to-keep"],"dry_run":true}'
```

`dry_run` defaults to true. Apply needs `"dry_run":false,"confirm":"apply"`.
Excludes match names/UUIDs case-insensitively; unmatched excludes reject apply by
default. Inspect the response body even on HTTP 207: `partial:true` and `failed[]`
mean resources may remain. Warm forks are excluded; starting forks are skipped.

```bash
SNAPSHOT_HEIGHT=30000000 TIP_HEIGHT=30000100 \
scripts/shadowfork_smoke.sh --base-url http://127.0.0.1:8080 \
  --api-key "$SHADOWFORK_API_KEY" --cleanup-checks strict --kube-namespace shadowfork
```

This creates real test forks. Strict mode checks API disappearance, Kubernetes
resources, VolumeAttachments, and EBS deletion. Independently inspect tagged
volumes after interrupted or failed create/delete calls. Build the block-index
artifact on warm source data, copy it into the prepared base, and snapshot that
base; rebuilding it on a newly restored cold EBS volume can take much longer.
