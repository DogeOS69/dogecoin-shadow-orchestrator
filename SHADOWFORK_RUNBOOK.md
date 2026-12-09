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

The current fast path is based on a shared block-index snapshot plus lazy loading of older active-chain metadata.

Important distinction:

- the custom `dogecoind` supports the snapshot fast path
- the orchestrator now enables snapshot loading by default for normal fork creates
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
- shared snapshot artifacts are copied into each fork instance when present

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

- `-buildshadowforksnapshot` builds one shared snapshot from the source chain datadir and exits
- `-shadowforkusesnapshot` controls whether shadowfork startup uses the snapshot fast path
- `-shadowforksnapshotroot=<dir>` points to the shared snapshot root
- `-shadowforksnapshotwindow=<n>` controls how much recent active-chain metadata is eagerly materialized at startup

The current snapshot format is active-chain-only. It does not serialize the full historical block-index tree anymore.

Startup behavior now is:

1. load snapshot metadata and the active-chain tip
2. eagerly materialize only the newest window of active-chain entries
3. lazily load older active-chain entries on demand
4. read a small delta from `blocks/index` if the source chain moved above the snapshot tip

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
├── shadow-snapshots/
│   └── test/
│       └── blockindex.dat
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
- `shadow-snapshots/` sits at the instance root, not under `shadowfork/`
- the node finds it either via `-shadowforksnapshotroot` or by walking up from its datadir to the nearest ancestor `shadow-snapshots/`

That split is deliberate:

- source data stays immutable
- snapshot data is shared and rebuildable
- fork state stays isolated and disposable

## Prepared base workflow

The fast AWS/EKS path is now:

1. keep the authoritative source chain on its own EBS volume
2. build or refresh the shared `blockindex.dat` on a warmed source or restore PVC
3. create a new prepared base volume from a source EBS snapshot
4. copy the validated `blockindex.dat` into that prepared base volume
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
  - copies `shadow-snapshots/<network>/blockindex.dat`
  - removes stale `shadow-instances/` and lock files
  - writes `shadowfork-base.json`
  - snapshots the prepared base volume
- [verify_shadowfork_prepared_snapshot.sh](scripts/verify_shadowfork_prepared_snapshot.sh)
  - restores a temporary volume from a prepared snapshot
  - mounts it in Kubernetes
  - verifies `shadow-snapshots/<network>/blockindex.dat`, `blocks/`, and `chainstate/`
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

Use the custom Dogecoin build that contains the snapshot code.

The snapshot must be built from a source `main` or `test` datadir, not from a shadowfork datadir.

For testnet, be careful with `-datadir`:

- do not pass the network subdirectory itself as `-datadir`
- pass the parent of `testnet3`

Example:

- source chain data lives at `/dogecoin-data/testnet3`
- correct `-datadir` is `/dogecoin-data`
- not `/dogecoin-data/testnet3`

Also make the shared snapshot root explicit so the output lands where the orchestrator expects it.

### Testnet snapshot

```bash
mkdir -p /dogecoin-data/shadow-snapshots

/path/to/dogecoind \
  -testnet \
  -datadir=/dogecoin-data \
  -shadowforksnapshotroot=/dogecoin-data/shadow-snapshots \
  -buildshadowforksnapshot
```

Expected output path:

```text
/dogecoin-data/shadow-snapshots/test/blockindex.dat
```

### Mainnet snapshot

```bash
mkdir -p /dogecoin-data/shadow-snapshots

/path/to/dogecoind \
  -datadir=/dogecoin-data \
  -shadowforksnapshotroot=/dogecoin-data/shadow-snapshots \
  -buildshadowforksnapshot
```

Expected output path:

```text
/dogecoin-data/shadow-snapshots/main/blockindex.dat
```

### What the command does

`-buildshadowforksnapshot`:

- opens the source chain databases normally
- walks the active chain once
- writes a single `blockindex.dat` snapshot file atomically
- exits

It is a preparation step, not a background daemon feature.

### Snapshot rebuild policy

The system is intentionally simple:

- keep one latest snapshot per source chain
- newer is better
- forks can apply a small delta above the snapshot tip during startup
- prepared-volume requests below the snapshot tip are clamped to the prepared base
- prepared-volume requests too far above the snapshot tip fail with `PREPARED_FORWARD_DELTA_TOO_LARGE`

There is no multi-snapshot catalog.

## How forks use the snapshot

### Automatic copy at fork bootstrap

If the source snapshot exists, the orchestrator copies it into the new fork instance root:

```text
<instance-root>/shadow-snapshots/<network>/blockindex.dat
```

If no snapshot exists, fork creation still works and falls back to the old startup path.

### Dogecoin flags

Relevant Dogecoin flags:

- `-buildshadowforksnapshot`
- `-shadowforkusesnapshot`
- `-shadowforksnapshotroot=<dir>`
- `-shadowforksnapshotwindow=<n>`

Defaults in the custom node:

- `-shadowforkusesnapshot=0` (experimental; see the fork's `doc/shadowfork.md`)
- `-shadowforksnapshotwindow=8192`

The node never uses the snapshot for an instance with a startup cut
(`-shadowforkheight`), because the snapshot describes the uncut source chain.

### Current orchestrator behavior

The orchestrator writes:

```ini
shadowforkusesnapshot=0
```

for every fork create (both backends). Because creates always pass a fork
height, block-index startup is the normal `blocks/index` load. The
`disabled_features: ["snapshot"]` request field is still accepted:

```json
{
  "name": "my-fork",
  "fork_height": 30348050,
  "disabled_features": ["snapshot"]
}
```

### Fallback behavior

If snapshot loading is enabled, the node still falls back to a normal `blocks/index` scan when needed, for example if:

- the snapshot file is missing
- the header or version is invalid
- the chain/genesis does not match
- the snapshot metadata is incomplete
- the snapshot tip is not an ancestor of the current best block
- the delta above the snapshot tip is too large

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
is about to run.

## Performance notes

There were two snapshot designs.

### First design

The first design serialized a large full block-index style artifact. That was slower than the tuned LevelDB startup path and was not kept as the rollout target.

### Current design

The current design is active-chain-only with lazy loading of older entries.

Measured on the restored AWS test volume:

- old cold startup without snapshot: about `269s` to RPC ready, with block-index load around `260s`
- current snapshot path on a fresh fork datadir: about `20s` to `Done loading`, with block-index load around `3.3s`
- current snapshot path on clean restart of an initialized fork: snapshot load around `436ms`, block-index around `471ms`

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
- build the shared snapshot against that source data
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
