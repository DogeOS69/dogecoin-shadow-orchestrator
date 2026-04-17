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
- the orchestrator currently still writes `shadowforkusesnapshot=0` in generated fork configs, so snapshot loading is available but not yet enabled by default in orchestrated DevNet forks

That was left conservative on purpose until the new path was validated on restored AWS data.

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

- `-shadowforkusesnapshot=1`
- `-shadowforksnapshotwindow=8192`

Opt-out:

```bash
-noshadowforkusesnapshot
```

### Current orchestrator behavior

At the moment, the orchestrator-generated `dogecoin.conf` still writes:

```ini
shadowforkusesnapshot=0
```

So:

- the snapshot artifact is copied into instances today
- the custom node can use it today
- orchestrated forks are still defaulting to the old startup path until rollout flips that setting

That is a deployment choice, not a node limitation.

To test the fast path manually today, set:

```ini
shadowforkusesnapshot=1
```

in the fork instance `dogecoin.conf`, or remove the explicit `shadowforkusesnapshot=0` line from the orchestrator-generated config before starting the fork.

### Fallback behavior

If snapshot loading is enabled, the node still falls back to a normal `blocks/index` scan when needed, for example if:

- the snapshot file is missing
- the header or version is invalid
- the chain/genesis does not match
- the snapshot metadata is incomplete
- the snapshot tip is not an ancestor of the current best block
- the delta above the snapshot tip is too large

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

For testnet on DevNet, the layout should be treated as:

```text
/dogecoin-data/
├── testnet3/                 # authoritative source chain
├── shadow-snapshots/test/    # shared reusable snapshot
└── shadow-instances/         # disposable per-fork state
```

That separation is the main storage rule. Everything else builds on it.
