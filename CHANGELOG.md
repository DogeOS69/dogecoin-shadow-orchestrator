# Changelog

All notable changes to `dogecoin-shadow-orchestrator` are documented in this file.

## [Unreleased]

Public-release hardening, v3 block-index snapshots, race-free instance lifecycle state machine, and standalone container builds (PRs #14–#23).

### Fixed

- Auto-height creates now use `shadowforkheight=tip` when dogecoind advertises `shadowfork-cut-tip-v1`. The single start erases inherited branches and headers above the loaded tip, so reorg to the fork point succeeds. The recorded numeric cut and original `instance.json` height remain stable across restarts. Older binaries keep the previous behavior with a warning; deploy a binary with the new token to enable the fix.

### Upgrading

Review every item below before upgrading an existing deployment:

1. **Required credentials (#16)**:
   - `API_KEY` is now required at startup (empty/whitespace values are refused). For local development only, `ALLOW_UNAUTHENTICATED=true` is accepted when `LISTEN_ADDR` is a loopback address (`127.0.0.1` or `[::1]`).
   - `TESTNET_RPC_PASS` is now required (no default). Neither `TESTNET_RPC_USER` nor `TESTNET_RPC_PASS` may contain `#`, line breaks, NUL bytes, or leading/trailing whitespace.
2. **Changed defaults — set explicitly before upgrading (#21)**:
   - `MAX_INSTANCES` native default changed from `10` to `1`. Set `MAX_INSTANCES` explicitly if your deployment runs more than one concurrent instance.
   - `PREPARED_VOLUME_NAMESPACE` default changed from `default` to `shadowfork`. Set `PREPARED_VOLUME_NAMESPACE` explicitly if keeping an existing namespace, and keep RBAC (`k8s/shadow-orchestrator-prepared-volume-rbac.yaml`) aligned.
   - `PREPARED_VOLUME_IOPS` and `PREPARED_VOLUME_THROUGHPUT` now default to baseline gp3 (`3000` IOPS / `125` MiB/s) in both Rust and operator scripts. Set them explicitly if you require provisioned performance above baseline.
3. **New `dogecoind` image and legacy instances (#14, #19, #21)**:
   - Build or deploy `dogecoind` / `dogecoin-cli` from `DogeOS69/dogecoin` branch `feat/shadow` compiled with `--enable-shadowfork` and wallet support. The binary must advertise `shadowfork-flags-v2` and `shadowfork-cut-v1` in `dogecoind -version` (and `shadowfork-snapshot-v3` for fast block-index loading).
   - Instances created by older orchestrator versions (configs using `shadowfork=<height>` without `# shadow-orchestrator-config-version=2`) cannot be restarted safely: recovery marks them `failed`, `POST /v1/shadowforks/{id}/start` returns `409 LEGACY_INSTANCE`, and prepared-volume pods refuse them. Delete and recreate existing instances.
   - The root `Dockerfile` now builds `dogecoind` directly from `DOGECOIN_REF` (replacing the old `DOGECOIN_IMAGE` build argument). `PREPARED_VOLUME_IMAGE` remains an explicit runtime setting; the placeholder image is refused.
4. **Build v3 block-index snapshot and compact chainstate WAL (#19, #23)**:
   - With the canonical source node **stopped**, run `shadow-orchestrator build-snapshot` to generate the shared v3 `blockindex.dat` and compact the source chainstate LevelDB write-ahead logs. Old v2 snapshot files are ignored by `dogecoind` and must be rebuilt.
   - Offline prepared-volume helper scripts (`prepare_shadowfork_base.sh`, `verify_shadowfork_prepared_snapshot.sh`) now run as non-root UID/GID `1000:1000` by default; adjust source/destination ownership or set `PREPARED_HELPER_UID`/`PREPARED_HELPER_GID` to match.
5. **Memory sizing (#19, #21)**:
   - Budget roughly **7 GB RSS per running testnet instance at 30M blocks** (growing with chain height), plus `INSTANCE_DBCACHE_MB` and overhead, counting warm-pool instances. Snapshots speed startup but do not reduce memory usage.
6. **RPC proxy authentication migration (#16, #21)**:
   - `POST /v1/shadowforks/{id}/rpc` now accepts HTTP Basic auth (any username, `API_KEY` as password) in addition to `X-API-Key`.
   - `?api_key=<key>` is deprecated (restricted to `/rpc` only and logs a one-time warning when used). Migrate RPC clients to Basic auth, then set `ALLOW_QUERY_API_KEY=false`.
   - Direct instance `rpc_url`, `rpc_user`, and `rpc_password` remain unchanged and authenticate direct node RPC, not the proxy.
7. **New instance statuses and HTTP/error codes (#22)**:
   - Clients should handle the `deleting` and `failed` instance statuses.
   - `DELETE /v1/shadowforks/{id}` returns `204 No Content` when cleanup finishes synchronously, `202 Accepted` when an in-flight create/start/delete owner (or deferred child reaper) will finish cleanup, and `500 CLEANUP_FAILED` if cleanup fails (leaving the instance `failed` for retry).
   - Handle new `409`/`429`/`503` lifecycle codes (`NOT_STARTABLE`, `PORT_CONFLICT`, `CHILD_STILL_RUNNING`, `START_ABORTED`, `CREATION_ABORTED`, `MAX_INSTANCES`, `WARM_EVICTION_FAILED`, and GC `DELETE_IN_PROGRESS`).
8. **Log targets (#20)**:
   - Splitting `src/main.rs` into modules changed `tracing` targets to module paths (e.g., `shadow_orchestrator::instance::lifecycle`). Match on message text or the `shadow_orchestrator` prefix rather than the old crate-root target.

### Security

- **Fail-closed API auth & constant-time comparison (#16)**: Refuse startup without `API_KEY` (unless `ALLOW_UNAUTHENTICATED=true` on loopback); hash-and-XOR constant-time key comparison; restrict `?api_key=` to `/rpc` only.
- **RPC proxy method allowlist & parameter bounds (#16)**: Default allowlist of 38 safe JSON-RPC methods; unknown/disallowed methods return `404` with Dogecoin's `-32601` envelope; cap `generatetoaddress` to `1..=1000` blocks and require `importaddress` `rescan=false`; configurable via `RPC_PROXY_EXTRA_METHODS` and `RPC_PROXY_ALLOW_ALL_METHODS`.
- **RPC proxy Basic auth & CORS (#21)**: Add HTTP Basic auth on `/rpc`, `ALLOW_QUERY_API_KEY` toggle, opt-in exact-origin `CORS_ALLOWED_ORIGINS`, and graceful SIGINT/SIGTERM HTTP draining.
- **Input validation, bounds, and credential hygiene (#16)**: Validate instance names (`1..=63`, `[A-Za-z0-9._-]`), cap request bodies at 2 MiB, bound `startup_timeout_secs`, `disabled_features`, `/mine`, `/reorg`, and `/send` parameters; pass `dogecoin-cli` credentials via private `0600` temp conf files instead of command-line arguments; sanitize values and use JSON tags/manifests in prepared-volume scripts.
- **Prepared-volume RBAC & offline helper hardening (#21)**: Dedicated `shadowfork` namespace in RBAC manifest with least-privilege verbs; digest-pinned, non-root, capability-dropped offline preparation/verification helper pods with no service-account token; added `SECURITY.md`.

### Added

- **CI workflow and MIT license (#15)**: Added `.github/workflows/ci.yml` pinned to Rust `1.100.1` (`fmt`, `clippy -D warnings`, `test`, shell syntax and prepared-volume script tests) and `LICENSE`.
- **v3 block-index snapshot support & `build-snapshot` subcommand (#19)**: Enabled `shadowforkusesnapshot=1` by default when `dogecoind` advertises `shadowfork-snapshot-v3`, sharing the source node's `blockindex.dat` in place (read-only); added `shadow-orchestrator build-snapshot`.
- **Standalone Dockerfile and Docker Compose workflow (#21)**: Single multi-stage `Dockerfile` building both `dogecoin-runtime` and `shadow-orchestrator` from `DOGECOIN_REF`, plus `docker-compose.yml` with an offline `prepare-source` base-preparation step; added `CONTRIBUTING.md`.
- **Scan-thread tuning (#23)**: Added `SHADOWFORK_SCAN_THREADS` (`1..=64`) to bound per-instance parallel block-index scan workers on v3-capable binaries.

### Changed

- **Adopted `-shadowfork` / `-shadowforkheight` binary contract (#14)**: Switched config generation to schema v2 (`# shadow-orchestrator-config-version=2`), required `shadowfork-flags-v2` and `shadowfork-cut-v1` capability checks, and refused legacy datadirs instead of silently re-cutting them.
- **Modularized codebase (#20)**: Split `src/main.rs` into focused modules (`api/`, `instance/`, `prepared_volume/`, `config`, `dogecoind`, `local_copy`, `process`, `rpc`, `snapshot`, `source`, `audit`, `block_builder`, `fs_util`, `forward_import`).
- **Single-start auto-height local forks (#23)**: Omitted `shadowforkheight` for local auto-height instances so they start once at the copied tip and persist their initial `fork_height` in `instance.json` without an extra restart.
- **Safer capacity and storage defaults (#21)**: Lowered default `MAX_INSTANCES` to `1`, aligned EBS defaults to baseline gp3 (`3000` IOPS / `125` MiB/s), and changed default `PREPARED_VOLUME_NAMESPACE` to `shadowfork`.

### Fixed

- **Instance state machine & race-free lifecycle (#22)**: Introduced single cleanup ownership (`Owner` + generation counters), supervised lifecycle tasks that survive client disconnects, atomic admission (name uniqueness + `MAX_INSTANCES` + warm-pool eviction), separate warm-pool storage, owned `PortLease` tracking, shared `ChildSlot` handles, single-cleanup prepared-volume teardown, and `202` vs `204` `DELETE` semantics. Also eliminated the `Text file busy` test flake.
- **Proxy chain-mutation serialization (#23)**: Serialized chain-mutating `/rpc` methods (`generatetoaddress`, block submissions, chain rewinds) on the same per-instance operation lock as `/mine`, `/step`, `/reorg`, and `DELETE`, rechecking availability after waiting.
- **Reorg, block builder, and process supervision bugs (#18)**: Returned sha256d block IDs from `BlockBuilder`, validated `/reorg` inputs before `invalidateblock` and restored via `reconsiderblock` on post-invalidation failure, replaced `getaddressinfo` with Dogecoin 1.14-compatible `validateaddress`, subtracted dropped tx fees from coinbase, fixed BIP22 `depends` and `bits_to_target` edge cases, added generation-tagged child reaping to prevent zombie hangs and PID-reuse signals, and fixed empty `VOLUME_IDS` handling in `prepared_volume_instance.sh`.
- **Map lock contention (#16)**: Released the `instances` RwLock before upstream HTTP RPC calls in `/rpc` and `/send`.
