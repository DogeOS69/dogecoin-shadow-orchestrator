# Prepared Snapshot Height Findings

Date: 2026-06-03

## Summary

The current working orchestrator behavior is valid for forks at or below the prepared snapshot height. It does not make a prepared-volume fork usable at an arbitrary higher height unless the prepared snapshot itself already contains that height, or the orchestrator imports the missing blocks on top.

The live DevNet prepared snapshot currently has base height:

```text
57665944
```

The failed fork requested:

```text
61917386
```

That request is above the prepared base by:

```text
61917386 - 57665944 = 4251442 blocks
```

That is not a clamp case. It asks an old prepared datadir to start millions of blocks in the future.

## What Works

A request below the prepared base works by clamping to the prepared base.

Observed test:

```text
requested_fork_height: 57665900
prepared_base_height: 57665944
effective fork_height: 57665944
clamped_to_prepared_base: true
status: running
create time: 169-170s
```

RPC sanity passed:

```text
chain: shadowfork
blocks: 57665944
headers: 57665944
initialblockdownload: false
```

This is the correct fast path for the current deployed behavior.

## What Failed

The developer-created fork requested:

```text
fork_height: 61917386
```

The orchestrator API reported:

```text
id: a5d30503-234e-48cd-84bd-d1b4a438dba6
name: testfork
status: failed
requested_fork_height: 61917386
fork_height: 61917386
prepared_base_height: null
```

The per-fork pod log showed:

```text
Unable to apply requested shadow fork height.
Please restart with -reindex or -reindex-chainstate to recover.
```

The pod still existed briefly, but the orchestrator correctly treated it as unusable:

```text
POST /v1/shadowforks/<id>/rpc -> NOT_RUNNING
```

## Why Higher-Than-Snapshot Forks Fail

Prepared-volume creation starts from `PREPARED_VOLUME_SNAPSHOT_ID`, currently:

```text
snap-0744aabd03c254c30
```

That snapshot contains Dogecoin data and prepared metadata for height `57665944`.

For a lower request, the startup script sees the requested height is below the metadata height and starts dogecoind at the prepared base instead. The orchestrator then reports the effective clamped height.

For a higher request, the current deployed script does not have a newer chainstate/block index available. It starts dogecoind with a `shadowfork=<requested height>` config against a datadir whose real prepared state is still only height `57665944`. Dogecoin then cannot apply that requested startup cut because the local storage does not contain the chain/index state needed for `61917386`.

In short:

```text
EBS clone is fast, but it clones exactly the old prepared snapshot.
It does not advance the Dogecoin datadir to a future height.
```

## What Was Broken In The PR Direction

The current deployed behavior is acceptable:

- requests below the prepared base clamp to the prepared base
- requests at the prepared base start from the prepared base
- requests far above the prepared base should not be expected to work quickly

The branch work that tried to preserve exact historical heights or import blocks forward is not needed for the working behavior.

Specific concerns:

- Falling back to `local_copy` for lower-than-base requests is wrong for current DevNet usage. Lower requests should clamp, not try to reconstruct an older state.
- Forward-importing blocks above the prepared base is only reasonable for a small delta. For the observed request, the delta is `4,251,442` blocks, so forward import would turn fork creation back into a long synchronization job.
- If forward import remains in code later, it must have a small explicit cap and a clear error telling the operator to rebuild the prepared snapshot.

## Correct Fix For The Failed Height

Prepare a new prepared snapshot at a fresh source height greater than or equal to the desired fork height.

Current source RPC height observed during preparation:

```text
62245252
```

A fresh prepared snapshot at that height would allow the dev request `61917386` to be handled as a lower-than-base request:

```text
61917386 < 62245252
```

So it would clamp to the new prepared base and start successfully on the fast prepared-volume path.

## Fresh Snapshot Preparation Requirements

The fast prepared-volume path needs two artifacts:

1. A fresh EBS snapshot of the canonical Dogecoin source volume.
2. A warmed `shadow-snapshots/test/blockindex.dat` built from that same source state.

The current live source PVC is:

```text
dogecoin-testnet-data-xfs
```

Its EBS volume is:

```text
vol-0b0ee9de54777b1c4
```

The current source PVC did not have the expected fast blockindex file at:

```text
/data/shadow-snapshots/test/blockindex.dat
```

Therefore, a fresh prepared snapshot should be built as:

1. Flush/query source RPC with `gettxoutsetinfo`.
2. Create an EBS snapshot of `vol-0b0ee9de54777b1c4`.
3. Restore that source snapshot to a temporary PVC.
4. Run the custom Dogecoin runtime on the temporary PVC with `-buildshadowforksnapshot`.
5. Run `scripts/prepare_shadowfork_base.sh` using:
   - `--source-snapshot-id <fresh source snapshot>`
   - `--source-pvc <temporary warmed PVC>`
   - `--height <fresh source height>`
6. Verify the prepared snapshot.
7. Only after verification, update `PREPARED_VOLUME_SNAPSHOT_ID` and `PREPARED_VOLUME_BASE_HEIGHT`.

Keep the old prepared snapshot as rollback until the new one is tested.

## Implemented: Fail Closed Earlier

The orchestrator now runs an explicit preflight before starting a prepared-volume fork at a requested height above the prepared base.

Implemented behavior:

- if `requested_fork_height > prepared_base_height`, fail early with a clear API error unless the requested delta is explicitly allowed and small
- the error should say the prepared snapshot is too old and include:
  - requested height
  - prepared base height
  - delta
  - current source height if available
  - instruction to rebuild the prepared snapshot
- do not start dogecoind with a higher fork height (`-shadowforkheight`, formerly `shadowfork=<height>`) against an older prepared datadir

This would have rejected the failing request before allocating a cloned EBS volume:

```text
requested_fork_height: 61917386
prepared_base_height: 57665944
delta: 4251442
```

Status on branch `codex/fix-prepared-forward-height`:

- `PREPARED_VOLUME_BASE_HEIGHT` is read by the orchestrator so it can preflight before creating the prepared-volume clone.
- `PREPARED_VOLUME_MAX_FORWARD_BLOCKS` caps above-base forward import; default is `10000`.
- oversized above-base requests fail with `PREPARED_FORWARD_DELTA_TOO_LARGE`.
- allowed above-base requests start dogecoind at the prepared base, then import canonical source blocks forward to the requested height.
- the API response exposes `forward_imported_blocks` for above-base prepared-volume creates.

Remaining snapshot-builder TODO:

- detect source `txindex` state before running `-buildshadowforksnapshot`
- pass `-txindex=1` when the source block tree has txindex enabled
- fail with a clear diagnostic before the expensive block-index load if the builder config cannot match the source DB flags

## TODO: Real DB Validation

The fast path should be tested with small artificial Dogecoin data sets in addition to mocked control-plane tests.

Recommended slow/manual validation:

1. Create a small isolated regtest or testnet-style source datadir with the custom Dogecoin runtime.
2. Mine blocks up to height `N + k`.
3. Build the shadow snapshot from the same source datadir.
4. Prepare a base snapshot at height `N`.
5. Create forks at:
   - `N - 1`, expecting clamp to `N`
   - `N`, expecting exact start at `N`
   - `N + 1`, expecting `forward_imported_blocks=1`
   - `N + k`, expecting forward import when `k <= PREPARED_VOLUME_MAX_FORWARD_BLOCKS`
   - `N + k + 1`, expecting `PREPARED_FORWARD_DELTA_TOO_LARGE` when the configured cap is `k`
6. For each successful fork, assert:
   - `getblockchaininfo.blocks` equals the effective height
   - `getblockhash` matches the source at the effective height
   - mining one block works
   - a raw transaction can be broadcast and mined
   - deleting the fork removes API metadata, K8s Pod/PVC/PV, VolumeAttachment, and EBS volume

## Current In-Progress Artifact

A fresh source EBS snapshot was created from source height `62245252`:

```text
snap-0a63988671e480ae9
```

It completed successfully.

A fresh prepared EBS snapshot was then created and verified:

```text
prepared_snapshot_id: snap-0431f8075405b7631
prepared_name: prepared-shadowfork-fast-tip-20260603-62245252
prepared_height: 62245252
source_snapshot_id: snap-0a63988671e480ae9
blockindex: /shadow-snapshots/test/blockindex.dat, 4.2G
```

Verification restored the prepared snapshot into a temporary volume and confirmed:

```text
/data/shadowfork-base.json
/data/shadow-snapshots/test/blockindex.dat
/data/testnet3/blocks
/data/testnet3/chainstate
```

Temporary live EBS volumes created during preparation were deleted after snapshot verification:

```text
builder volume: vol-04a2e744dd1d364fd
prepared working volume: vol-021082f567cfc0645
verify volume: vol-0ebc4374a202087a1
```

The orchestrator deployment was later updated to the verified prepared snapshot:

```text
PREPARED_VOLUME_SNAPSHOT_ID=snap-0431f8075405b7631
PREPARED_VOLUME_BASE_HEIGHT=62245252
```

A request for `61917386` then clamped to `62245252` and started successfully in about `53s`.

Rollback values:

```text
PREPARED_VOLUME_SNAPSHOT_ID=snap-0744aabd03c254c30
PREPARED_VOLUME_BASE_HEIGHT=57665944
```

## Update 2026-12: snapshot format 3

The `blockindex.dat` files referenced above (for example the 4.2 GB file) are
pre-v3 formats. dogecoind builds advertising `shadowfork-snapshot-v3` ignore
them (startup falls back to the normal block-index load) and
`scripts/prepare_shadowfork_base.sh` refuses to copy them. Rebuild in format 3
(about 958 MB for testnet at 30M blocks) on a stopped source copy, then make a
new prepared snapshot. See SHADOWFORK_RUNBOOK.md, "How to build snapshots".
