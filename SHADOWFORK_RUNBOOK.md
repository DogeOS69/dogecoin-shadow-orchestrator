# Shadowfork Runbook

This document captures the current shadowfork design and the work done to make DevNet forks faster and safer to operate on AWS/EKS.

It covers:

- the storage layout
- what changed in the orchestrator
- what changed in the custom Dogecoin node
- how to build the shared snapshot artifact
- how forks use that snapshot
- what was validated on the restored AWS volume

## Current status

The fast path is a shared block-index snapshot (format 3) that dogecoind uses as a hint to load the block index in parallel. The fork's own datadir stays the only source of block-index data.

Important distinction:

- the custom `dogecoind` supports the snapshot when `dogecoind -version` lists `shadowfork-snapshot-v3` (DogeOS69/dogecoin feat/shadow from 9940712848 on)
- the orchestrator turns the snapshot on for every fork create, with or without `fork_height`, and only when the binary advertises `shadowfork-snapshot-v3`
- per-fork opt-out still exists through `disabled_features: ["snapshot"]`
- the current orchestrator runtime still creates local process-based forks inside one pod
- the new EBS prepared-base workflow is therefore external to the orchestrator runtime and is handled by operator scripts under `scripts/`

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

For the DevNet layout where the source chain is `/dogecoin-data/testnet3`, the expected shared snapshot path is:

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

The fast AWS/EKS path is now:

1. keep the authoritative source chain on its own EBS volume
2. build or refresh the shared `blockindex.dat` (format 3) on a warmed source or restore PVC, with its node stopped
3. create a new prepared base volume from a source EBS snapshot
4. copy the validated `blockindex.dat` into that prepared base volume (the script refuses a file that is not format 3)
5. snapshot the prepared base volume
6. create future disposable volumes from that prepared snapshot

This is intentionally external to the orchestrator runtime.

Why:

- the current orchestrator spawns local `dogecoind` processes inside one pod
- it cannot dynamically attach a brand new EBS volume/PVC per fork without a larger per-fork-pod control-plane refactor
- the cluster EBS CSI driver on DevNet does not advertise Kubernetes PVC clone support

So the supported fast path today is:

- AWS and Kubernetes operations in operator scripts
- Dogecoin fork startup acceleration in the custom node
- no AWS-specific logic in the orchestrator process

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

Apply the prepared-volume RBAC before running the orchestrator with `INSTANCE_BACKEND=prepared_volume`:

```bash
kubectl apply -f k8s/shadow-orchestrator-prepared-volume-rbac.yaml
```

The manifest creates the `shadow-orchestrator` ServiceAccount in `default`. If you deploy into another namespace, update both the ServiceAccount namespace and the namespaced Role/RoleBinding subjects.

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
shadow-orchestrator build-snapshot [--conf /path/to/source/dogecoin.conf]
```

It runs `dogecoind -datadir=<base> -shadowfork=0 -testnet=<0|1> -regtest=<0|1> -txindex=1 -server=0 -listen=0 -shadowforksnapshotroot=<root> -buildshadowforksnapshot` (`<base>` is the parent of `testnet3`/`regtest` and the datadir itself for main; `<root>` is the first existing `shadow-snapshots` directory in `<base>` or its parent, else `<base>/shadow-snapshots`, the same place forks read). `--conf` is the only accepted option; the network, datadir, root and mode can't be overridden. If the source node is running it fails with "the source datadir ... is locked ... Stop it first; this command never stops it".

systemd (see DEPLOYMENT.md; the orchestrator unit `Requires=` the node, so both stop):

```bash
sudo systemctl stop shadow-orchestrator dogecoin-testnet
sudo -u dogecoin env DOGECOIND_PATH=/usr/local/bin/dogecoind \
  SOURCE_DATADIR=/var/lib/dogecoin/testnet3 NETWORK=test \
  shadow-orchestrator build-snapshot
sudo systemctl start dogecoin-testnet shadow-orchestrator
```

Docker Compose (the orchestrator's mount is read-only, so build with the node image, whose entrypoint adds `-datadir=/data -testnet -conf=/config/dogecoin.conf` and runs as the node's user):

```bash
docker compose stop testnet-node
docker compose run --rm --no-deps testnet-node dogecoind -buildshadowforksnapshot -server=0 -listen=0
docker compose start testnet-node
```

The file lands in `/data/shadow-snapshots/test/blockindex.dat` of the node volume, which the orchestrator sees as `/data/testnet/shadow-snapshots/test/blockindex.dat` (its resolved root for `SOURCE_DATADIR=/data/testnet/testnet3`).

### Raw dogecoind command

For testnet, pass the parent of `testnet3` as `-datadir`, not `testnet3` itself:

```bash
/path/to/dogecoind -testnet -txindex=1 -server=0 -listen=0 \
  -datadir=/dogecoin-data \
  -shadowforksnapshotroot=/dogecoin-data/shadow-snapshots \
  -buildshadowforksnapshot
# -> /dogecoin-data/shadow-snapshots/test/blockindex.dat
```

Mainnet: the same without `-testnet`; the file is `<root>/main/blockindex.dat`.

### AWS prepared volumes

Build on the warmed source (or restore) PVC with its node stopped, using the image that runs the forks, for example a one-off pod that mounts the PVC at `/dogecoin-data` and runs the raw command above. Then rerun `scripts/prepare_shadowfork_base.sh` to make a new prepared snapshot and point `PREPARED_VOLUME_SNAPSHOT_ID` at it. Don't build on a cold volume restored from an EBS snapshot: that took more than 15 minutes of disk I/O (see below).

### What the command does

`-buildshadowforksnapshot`:

- opens the source chain databases normally (one full block-index load)
- writes the active chain's block hashes to a unique temp file, syncs it and renames it over `blockindex.dat`
- exits

It is a preparation step, not a background daemon feature.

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

Each loading fork uses up to `-shadowforkscanthreads` (default: cores, at most 8) threads for a few seconds. Several forks starting at once (warm-pool refill, concurrent creates up to `MAX_CONCURRENT_CREATES`) share the CPU; the orchestrator doesn't cap this yet.

## Restarts and instances from older versions

dogecoind (capabilities `shadowfork-flags-v2 shadowfork-cut-v1`) records the
startup cut in the instance's block index on first start and erases the
inherited source blocks above it. Restarting with the same
`shadowforkheight` (or none) keeps the chain, including mined and stepped
blocks; a different height is refused.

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

## Performance notes

There were three snapshot designs.

### First design

The first design serialized a large full block-index style artifact. That was slower than the tuned LevelDB startup path and was not kept as the rollout target.

### Second design (lazy index, removed)

The second design loaded only a window of the active chain and the rest lazily. It started in about 4 s but had correctness problems (entries without parent links, loading during map iteration) and could not be used with a startup cut. Measured on the restored AWS test volume: block-index load about 3.3 s on a fresh fork, about 0.5 s on restart, against about 260 s for the cold normal load.

### Current design (format 3)

An eager load that uses the snapshot only as a hint (DogeOS69/dogecoin#16). Measured on a local testnet datadir (29.9M blocks, reflink copies), process start to "Done loading":

| Case | Without snapshot | With snapshot |
|---|---|---|
| no cut, first start | 85 s | 10.5 s (index load 7 s) |
| no cut, restart | 85 s | 7 s |
| cut tip-100, first start | 169 s | 25.5 s |
| cut tip-100, restart | 78 s | 7 s |

End to end through the orchestrator (local_copy backend, same testnet datadir at height 29,931,037, reflinked blocks, `fork_height` = tip-100 or omitted; create API call until `running`):

| Create | Without snapshot | With snapshot |
|---|---|---|
| `fork_height` = tip-100 | 221 s (copy 35 s + dogecoind 186 s) | 61 s (copy 26 s + dogecoind 35 s) |
| no `fork_height` (auto) | 294 s (copy 25 s + start 86 s + restart with cut 184 s) | 75 s (copy 33 s + start 11 s + restart with cut 30 s) |

RSS after start: 7.0-7.5 GB in all four cases. `shadow-orchestrator build-snapshot` on that datadir took 142 s. The copy step (physical copy of `blocks/index` and `chainstate`) is now the larger part of a create; the auto-height path still starts once without a height and restarts with the cut.

The one-time snapshot build itself is still expensive because it has to load the source chain state once.

## What was validated

Validation was done on a restored AWS volume, not on the live source volume.

The following were verified successfully:

- mining shadowfork blocks
- sending DOGE and confirming the transaction
- querying mined blocks with `getblock`
- clean restart persistence of locally mined shadowfork blocks
- querying pre-fork wallet/account state
- basic script-path smoke test by creating and funding a 1-of-1 multisig address

Concrete results from the restored fork:

- tx `6ccec7b1e02197bf8e3902d98cdb10eef8ec9b37696b807559a97ab5bb50f197` confirmed in block `504c340a306fc79649fd37dd16480fd647f4d4ec3b2a659e8d0fe7ed10f09ea5`
- a 1-of-1 multisig address `2N3RqcpdqV2w6vjPq6e7K6RqaUsFsvQ6dLD` was funded by tx `c9a0f609bfce38eaf696319b1238d3a1bedeca19467793172753a012f5d67bda`
- after clean restart, the fork came back at height `49503048` with best block `e88cf05c45e4d3e7e62b7b5e03a619ea3df0c58cde866836140a645de029f83c`
- historical `watch` account data remained queryable after the fork and restart

What was not fully revalidated in this pass:

- spending back out of the multisig UTXO
- full reorg workflows on the snapshot-enabled path

## AWS / EKS operational notes

- keep the source volume as the authoritative chain data
- build the shared snapshot (format 3) against that source data, with its node stopped
- keep `shadow-snapshots/` outside the fork datadirs
- keep fork datadirs under their own `shadow-instances/` root
- use the orchestrator copy/bootstrap rules so forks never write into the source LevelDB or the source writable tail block files
- for the fast EBS path, create prepared base snapshots externally and restore new volumes from those prepared snapshots instead of rebuilding `blockindex.dat` on a cold fresh volume
- periodically check for leaked test volumes tagged with `ShadowForkInstanceId` if an operator interrupts cleanup or AWS/Kubernetes APIs are degraded
- keep disposable fork volumes on baseline gp3 (`3000 IOPS`, `125 MiB/s`) unless you are intentionally benchmarking
- delete temporary prepared-base build volumes after their EBS snapshot is complete, especially if they were temporarily raised above baseline gp3

The prepared-volume delete path is expected to remove, in order:

- the per-fork Service and Pod
- the per-fork PVC and PV
- any stale `VolumeAttachment` that still references the per-fork PV after the Pod is gone
- every EBS volume tagged with `ShadowForkInstanceId=<fork id>`

If cleanup is interrupted, rerun `DELETE /v1/shadowforks/<id>` while the instance is still listed. For manual recovery, call `scripts/prepared_volume_instance.sh delete --instance-id <id> --namespace default --availability-zone <az> --resource-scope <scope>` or set `AWS_REGION` plus `SHADOWFORK_RESOURCE_SCOPE`; providing `--pv-name`, `--pvc-name`, and `--volume-id` makes old unlabeled resources easier to remove.

List/get responses expose stale fork warnings:

- `age_secs`
- `stale`
- `warning`

The warning threshold is controlled by `STALE_INSTANCE_WARNING_SECS` and defaults to `21600` seconds. Warnings do not delete anything.

Use the remote GC endpoint for manual stale cleanup:

```bash
curl -sS -X POST "$SHADOWFORK_API_URL/v1/shadowforks/gc" \
  -H "X-API-Key: $SHADOWFORK_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"older_than_secs":86400,"limit":10,"exclude":["fork-name-or-uuid-to-keep"],"dry_run":true}'
```

GC only targets old `running`, `stopped`, or `failed` user forks. `starting` forks are reported as skipped so an in-progress create is not torn down by a broad cleanup call.

`dry_run` defaults to `true`. Set `"dry_run": false` and `"confirm": "apply"` only after reviewing the candidates. `exclude` accepts either fork UUIDs or names and matches case-insensitively. Apply requests reject unmatched excludes by default.

GC apply responses use HTTP 207 when one or more candidates failed cleanup. Always inspect the response body: `partial: true` and non-empty `failed[]` mean at least one fork is still tracked for retry and may still have Kubernetes or EBS resources.

Use strict smoke cleanup checks when validating DevNet changes:

```bash
scripts/shadowfork_smoke.sh \
  --base-url http://127.0.0.1:8080 \
  --api-key "$SHADOWFORK_API_KEY" \
  --cleanup-checks strict \
  --kube-namespace default
```

The strict mode fails if the orchestrator delete returns before the API instance, per-fork Kubernetes objects, stale `VolumeAttachment` objects, or EBS volumes tagged with `ShadowForkInstanceId=<fork id>` are gone. `scripts/verify_shadowfork_prepared_snapshot.sh` also waits for its temporary Pod/PVC/PV, `VolumeAttachment`, and EBS verify volume to disappear before exiting.

For testnet on DevNet, the layout should be treated as:

```text
/dogecoin-data/
├── testnet3/                 # authoritative source chain
├── shadow-snapshots/test/    # shared reusable snapshot
└── shadow-instances/         # disposable per-fork state
```

That separation is the main storage rule. Everything else builds on it.

### AWS cost guardrails

Check AWS prices whenever changing DevNet storage settings. The important recurring costs are live EBS volumes, not the orchestrator code path itself.

Current sizing rule of thumb for DevNet shadowforks:

- one 150 GiB baseline gp3 fork volume costs about `$12/month` while it exists
- one 150 GiB gp3 fork volume at `10000 IOPS / 250 MiB/s` costs about `$52/month` while it exists
- set `PREPARED_VOLUME_RESOURCE_SCOPE`, `SHADOWFORK_RESOURCE_SCOPE`, or `CLUSTER_NAME` on the orchestrator environment when possible; otherwise the orchestrator uses `orchestrator-<namespace>` for new fork volume `ShadowForkScope` tags
- set `AWS_REGION`/`AWS_DEFAULT_REGION` or pass an availability zone through the prepared-volume state; cleanup refuses to use an implicit AWS CLI region for new prepared-volume forks
- prepared EBS snapshots are incremental, but still need periodic review with `aws ebs list-changed-blocks` or Cost Explorer
- EBS Fast Snapshot Restore may reduce cold-read startup time, but it is billed hourly per snapshot per AZ; do not leave it enabled without an explicit cost decision
- failed create/delete paths must be checked for leaked `ShadowForkInstanceId` volumes before leaving AWS work

### DevNet findings

What was measured on DevNet:

- source snapshot -> new EBS volume available: about `5s`
- static PV/PVC bind + pod mount: about `8s`
- in-cluster copy of the validated `blockindex.dat` into the prepared base volume: about `12.6s`
- prepared snapshot -> fresh verify volume available: within the same `10s` wait window used in validation
- 2026-05-26 default prepared-volume fork from the corrected tip snapshot (`snap-0f3a288d71cbdc3e8`): `176.890s` for the full create API call to return `running`
- 2026-05-26 smoke test from that snapshot passed: create, `getblockchaininfo`, mine blocks, wallet `sendtoaddress`, confirm the tx, create/fund a 1-of-1 multisig address, verify `listunspent`, and delete the fork
- 2026-05-26 strict cleanup smoke passed through `kubectl port-forward`: full create, wallet/multisig test, delete, API disappearance check, Kubernetes resource disappearance check, `VolumeAttachment` disappearance check, and `ShadowForkInstanceId` EBS volume disappearance check completed in `256.80s`

What did not work well:

- rebuilding `blockindex.dat` directly on a fresh EBS-from-snapshot volume
- requesting an explicit height far below the prepared snapshot tip

That cold rebuild stayed in heavy disk I/O for more than 15 minutes before even opening the output file. The explicit lower-height test on 2026-05-26 timed out after `600s`; it loaded the snapshot, then spent the rest of the time in the trusted startup-cut / chainstate flush path for a multi-million-block cut. The practical rule is:

- build `blockindex.dat` on warmed source data
- copy the finished artifact into the prepared base volume
- snapshot the prepared base volume
- for normal fast forks, omit `fork_height` so the fork starts at the prepared snapshot tip
