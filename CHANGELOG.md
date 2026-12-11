# Changelog

All notable changes to `dogecoin-shadow-orchestrator` are documented in this file.

## [Unreleased]

## [0.2.2] - 2026-12-11

Node safety release: trusted startup cuts must match the copied chainstate tip (PR #37, fork PR #21).

### Changed

- Pin the node image to `feat/shadow` merge commit `ccdd352`
  ([fork PR #21](https://github.com/DogeOS69/dogecoin/pull/21)), which requires
  fresh and PENDING trusted startup cuts to match their source chainstate tip.
- Clarify that `PREPARED_VOLUME_TRUST_STARTUP_CUT` is safe only when the prepared
  metadata base equals the copied chainstate tip. Node builds with the trusted
  cut tip guard refuse historical trusted cuts, including PENDING recovery,
  instead of retaining coins from above the cut. Older already APPLIED instances
  that used that behavior must be recreated; restarting cannot repair them.

## [0.2.1] - 2026-12-11

Security and maintenance release: Debian 13 images, current dependencies, verified AWS CLI v2 and kubectl, and weekly security scanning (PRs #34–#35).

### Changed

- Move all container stages and the prepared-volume helper from Debian 12
  (Bookworm) to Debian 13 (Trixie), including Boost 1.83 and OpenSSL 3.5.
- Build the dogecoind image from `feat/shadow` commit `a022c16`
  ([fork PR #20](https://github.com/DogeOS69/dogecoin/pull/20)), a Boost 1.83
  local-iterator build workaround with no behavior change.
- Update all direct Rust dependencies to current stable releases and adapt rand,
  scrypt, and reqwest APIs; the HTTP API and Dogecoin hash parameters are unchanged.
- Pin container base digests, refresh Debian security packages during builds,
  and check advisory databases and both images weekly and on demand.
- Replace Debian's AWS CLI 2.9.19 and its system Python dependencies with the
  official AWS CLI v2 bundle (2.43.7), verified by AWS's PGP signature. The
  `AWSCLI_VERSION` and `AWSCLI_SHA256` build arguments select another reviewed signed release;
  paging and auto prompts are disabled, with JSON as the default output.
- Update the default kubectl client from v1.30.13 to v1.37.4, retaining download
  checksum verification against a reviewed `KUBECTL_SHA256` pin. Update the version
  and hash build arguments together.

### Upgrading

- Custom images built `FROM` the published images must rebuild on Trixie and
  adapt package names and copied native binaries to its ABI.
- Before deploying the prepared-volume backend, check your Kubernetes API server
  version and set `KUBECTL_VERSION` and its paired `KUBECTL_SHA256` build arguments within
  one minor version of every API server. The v1.37.4 default requires a 1.36–1.38
  API server; it is not a claim about the shared EKS cluster. See DEPLOYMENT.md.
- Rebuild images with `--pull --no-cache` for refreshed Debian security packages.

## [0.2.0] - 2026-12-10

Public-release hardening, v3 block-index snapshots, race-free instance lifecycle state machine, and standalone container builds (PRs #14–#30).

### Changed

- Internal source/fork RPC calls use authenticated HTTP with per-call timeouts.
  CLI result formatting, daemon RPC errors, and timeout reconciliation are
  preserved; timed-out mutations are not replayed. `DOGECOIN_CLI_PATH` remains
  accepted as a legacy setting and is unused by the server. Containers retain
  the CLI for operator commands and real-node test source setup.

- Lifecycle backend I/O uses exhaustive enum dispatch for local-copy and prepared
  volumes, preserving lifecycle ownership and cleanup ordering.

- Server settings are loaded once into grouped configuration (server, source,
  instance, maintenance, prepared volume). Environment names and defaults stay
  the same; the snapshot command reads only its own source settings.

### Breaking changes

Invalid configuration now stops startup with the environment variable name,
instead of silently falling back:

- `INSTANCE_BACKEND` accepts only `local_copy` or `prepared_volume`; unknown
  strings (including empty values) previously selected `local_copy`.
- Malformed, empty, negative or overflowing integers are rejected for
  `TESTNET_RPC_PORT`, `MAX_INSTANCES`, `MAX_CONCURRENT_CREATES`,
  `INSTANCE_DBCACHE_MB`, `INSTANCE_MAXMEMPOOL_MB`, `INSTANCE_RPC_WORKQUEUE`,
  `INSTANCE_RPC_THREADS`, `INSTANCE_STARTUP_TIMEOUT_SECS`, `WARM_POOL_SIZE`,
  `SOURCE_FLUSH_TIMEOUT_SECS`, `STALE_INSTANCE_WARNING_SECS`,
  `GC_DEFAULT_MIN_AGE_SECS`, `GC_DEFAULT_LIMIT`, `PREPARED_VOLUME_IOPS`,
  `PREPARED_VOLUME_THROUGHPUT`, `PREPARED_VOLUME_WALLET_KEYPOOL`,
  `PREPARED_VOLUME_BASE_HEIGHT`, and `PREPARED_VOLUME_MAX_FORWARD_BLOCKS`.
  Zero is also rejected for the above except `TESTNET_RPC_PORT`,
  `MAX_INSTANCES`, `WARM_POOL_SIZE`, `PREPARED_VOLUME_WALLET_KEYPOOL`, and
  `PREPARED_VOLUME_MAX_FORWARD_BLOCKS`, where it was already accepted.
- Boolean settings accept case-insensitive `true/false`, `1/0`, `yes/no`, and
  `on/off`. Other strings (including empty values) are now rejected for
  `ALLOW_UNAUTHENTICATED`, `DEFAULT_USE_REFLINKS`, `SOURCE_FLUSH_BEFORE_COPY`,
  `RECOVERY_AUTO_CLEANUP_STALE`, `RPC_PROXY_ALLOW_ALL_METHODS`,
  `PREPARED_VOLUME_SKIP_WALLET_RESCAN`, `PREPARED_VOLUME_MEMORY_ONLY_WALLET`,
  `PREPARED_VOLUME_TRUST_STARTUP_CUT`, and `PREPARED_VOLUME_DISABLE_WALLET`.
  `ALLOW_QUERY_API_KEY` already rejected invalid values.
- Non-Unicode environment values for recognized settings are now rejected
  wherever they were previously treated as missing. Absent variables retain their defaults;
  existing empty-as-unset optional strings retain that behavior.

### Fixed

- DELETE of retained Failed/Stopped instances no longer consumes new `MAX_INSTANCES` capacity. Deleting Starting/Running entries retain their reservation until cleanup, and failed warm evictions return capacity atomically with abandoning the user's reservation.
- Local `/start` (including auto-start) now returns `409 DUPLICATE_NAME` if another same-name entry is Starting, Running, or Deleting. Recovered name conflicts cannot become two live instances; DELETE the conflicting record or its namesake. The existing nested error envelope is unchanged.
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
   - `?api_key=<key>` is deprecated (restricted to `/rpc` only and logs a one-time warning when used). `ALLOW_QUERY_API_KEY` now defaults to `false`. Migrate RPC clients to Basic auth or `X-API-Key`; explicitly set `ALLOW_QUERY_API_KEY=true` only as a temporary compatibility bridge.
   - Direct instance `rpc_url`, `rpc_user`, and `rpc_password` remain unchanged and authenticate direct node RPC, not the proxy.
7. **New instance statuses and HTTP/error codes (#22)**:
   - Clients should handle the `deleting` and `failed` instance statuses.
   - `DELETE /v1/shadowforks/{id}` returns `204 No Content` when cleanup finishes synchronously, `202 Accepted` when an in-flight create/start/delete owner (or deferred child reaper) will finish cleanup, and `500 CLEANUP_FAILED` if cleanup fails (leaving the instance `failed` for retry).
   - Handle new `409`/`429`/`503` lifecycle codes (`NOT_STARTABLE`, `PORT_CONFLICT`, `CHILD_STILL_RUNNING`, `START_ABORTED`, `CREATION_ABORTED`, `MAX_INSTANCES`, `WARM_EVICTION_FAILED`, and GC `DELETE_IN_PROGRESS`).
8. **Log targets (#20)**:
   - Splitting `src/main.rs` into modules changed `tracing` targets to module paths (e.g., `shadow_orchestrator::instance::lifecycle`). Match on message text or the `shadow_orchestrator` prefix rather than the old crate-root target.
9. **Unified HTTP error envelope (breaking)**:
   - All non-proxy HTTP errors now use `{"error":{"code":"STABLE_STRING","message":"...","retryable":false}}`. Replace reads of top-level `code`, string `error`, or top-level `message` with `error.code` and `error.message`. This also covers authentication (`401 UNAUTHORIZED`), UUID/query/JSON extraction (`400/422 INVALID_REQUEST`), content type (`415 UNSUPPORTED_MEDIA_TYPE`), body size (`413 PAYLOAD_TOO_LARGE`), unknown routes (`404 ROUTE_NOT_FOUND`), and unsupported verbs (`405 METHOD_NOT_ALLOWED`). Existing semantic string codes and HTTP statuses remain stable.
   - `retryable` is true only for pre-admission `MAX_INSTANCES`, `CREATE_IN_PROGRESS`, `NO_PORTS`, and `WARM_EVICTION_FAILED`; use backoff. Other errors require inspecting state before replaying mutations. `/step` HTTP 200 partial-result strings and GC HTTP 207 `failed[]` records retain their existing formats and retry guidance.
   - `/rpc` auth/body-limit/UUID/instance/degraded/lock failures use this same envelope and reject the entire batch before execution. RPC-level errors remain numeric JSON-RPC envelopes. Invalid JSON is now `400 / -32700`; invalid single request structure is `400 / -32600` (replacing string `INVALID_RPC_REQUEST`). IDs must be strings, numbers or null, and an explicit `jsonrpc` must be `"1.0"` or `"2.0"`. Transport/read failures are now `502 / -32603`, replacing the old `RPC_ERROR` transport object. Single-call upstream status/content type/body still pass through unchanged.
10. **JSON-RPC batches on `/rpc`**:
    - Arrays of 1–100 elements now work, including dogeos-core `broadcastTxBatch` with multiple `sendrawtransaction` calls. The whole body remains limited to 2 MiB. Empty/oversized arrays return one `400 / -32600` object with null ID and execute nothing.
    - Batches execute sequentially and return HTTP 200 with one reply per element in input order, echoing IDs (including duplicates/null). Malformed elements get `-32600`, allowlist denials `-32601`, parameter cap failures `-8`, and transport/read/invalid upstream reply failures `-32603`; other accepted elements still run. Upstream method errors retain their node codes. There is no batch rollback.
    - Missing IDs in batches receive `id: null` replies, matching bitcoind; JSON-RPC 2.0 notification suppression is not implemented. Missing/null params becomes `[]`. Simplified single calls still receive `id: "proxy"`.
    - If any accepted element mutates the chain, one per-instance lock covers the entire batch; refused/capped elements neither run nor cause locking. Read-only batches remain independent. On degraded instances, a batch containing any accepted non-diagnostic method is rejected before all execution.
    - Instance responses continue to include `rpc_url`, `rpc_user`, and `rpc_password` for direct node RPC.

### Security

- **Fail-closed API auth & constant-time comparison (#16)**: Refuse startup without `API_KEY` (unless `ALLOW_UNAUTHENTICATED=true` on loopback); hash-and-XOR constant-time key comparison; restrict `?api_key=` to `/rpc` only.
- **RPC proxy method allowlist & parameter bounds (#16)**: Default allowlist of 38 safe JSON-RPC methods; unknown/disallowed methods return `404` with Dogecoin's `-32601` envelope; cap `generatetoaddress` to `1..=1000` blocks and require `importaddress` `rescan=false`; configurable via `RPC_PROXY_EXTRA_METHODS` and `RPC_PROXY_ALLOW_ALL_METHODS`.
- **RPC proxy Basic auth & CORS (#21)**: Add HTTP Basic auth on `/rpc`, `ALLOW_QUERY_API_KEY` toggle, opt-in exact-origin `CORS_ALLOWED_ORIGINS`, and graceful SIGINT/SIGTERM HTTP draining.
- **Input validation, bounds, and credential hygiene (#16)**: Validate instance names (`1..=63`, `[A-Za-z0-9._-]`), cap request bodies at 2 MiB, bound `startup_timeout_secs`, `disabled_features`, `/mine`, `/reorg`, and `/send` parameters; pass `dogecoin-cli` credentials via private `0600` temp conf files instead of command-line arguments; sanitize values and use JSON tags/manifests in prepared-volume scripts.
- **Prepared-volume RBAC & offline helper hardening (#21)**: Dedicated `shadowfork` namespace in RBAC manifest with least-privilege verbs; digest-pinned, non-root, capability-dropped offline preparation/verification helper pods with no service-account token; added `SECURITY.md`.

### Added

- **Bounded JSON-RPC batches** with per-element policy checks, ordered replies and whole-batch chain serialization.
- **CI workflow and MIT license (#15)**: Added `.github/workflows/ci.yml` pinned to Rust `1.100.1` (`fmt`, `clippy -D warnings`, `test`, shell syntax and prepared-volume script tests) and `LICENSE`.
- **v3 block-index snapshot support & `build-snapshot` subcommand (#19)**: Enabled `shadowforkusesnapshot=1` by default when `dogecoind` advertises `shadowfork-snapshot-v3`, sharing the source node's `blockindex.dat` in place (read-only); added `shadow-orchestrator build-snapshot`.
- **Standalone Dockerfile and Docker Compose workflow (#21)**: Single multi-stage `Dockerfile` building both `dogecoin-runtime` and `shadow-orchestrator` from `DOGECOIN_REF`, plus `docker-compose.yml` with an offline `prepare-source` base-preparation step; added `CONTRIBUTING.md`.
- **Scan-thread tuning (#23)**: Added `SHADOWFORK_SCAN_THREADS` (`1..=64`) to bound per-instance parallel block-index scan workers on v3-capable binaries.

### Changed

- **Unified orchestrator errors** under `error.code`, `error.message`, `error.retryable`, including framework rejections. Query API keys are now disabled by default. See **Upgrading** for the exact client migration.
- **Adopted `-shadowfork` / `-shadowforkheight` binary contract (#14)**: Switched config generation to schema v2 (`# shadow-orchestrator-config-version=2`), required `shadowfork-flags-v2` and `shadowfork-cut-v1` capability checks, and refused legacy datadirs instead of silently re-cutting them.
- **Modularized codebase (#20)**: Split `src/main.rs` into focused modules (`api/`, `instance/`, `prepared_volume/`, `config`, `dogecoind`, `local_copy`, `process`, `rpc`, `snapshot`, `source`, `audit`, `block_builder`, `fs_util`, `forward_import`).
- **Single-start auto-height local forks (#23)**: Omitted `shadowforkheight` for local auto-height instances so they start once at the copied tip and persist their initial `fork_height` in `instance.json` without an extra restart.
- **Safer capacity and storage defaults (#21)**: Lowered default `MAX_INSTANCES` to `1`, aligned EBS defaults to baseline gp3 (`3000` IOPS / `125` MiB/s), and changed default `PREPARED_VOLUME_NAMESPACE` to `shadowfork`.

### Fixed

- **Instance state machine & race-free lifecycle (#22)**: Introduced single cleanup ownership (`Owner` + generation counters), supervised lifecycle tasks that survive client disconnects, atomic admission (name uniqueness + `MAX_INSTANCES` + warm-pool eviction), separate warm-pool storage, owned `PortLease` tracking, shared `ChildSlot` handles, single-cleanup prepared-volume teardown, and `202` vs `204` `DELETE` semantics. Also eliminated the `Text file busy` test flake.
- **Proxy chain-mutation serialization (#23)**: Serialized chain-mutating `/rpc` methods (`generatetoaddress`, block submissions, chain rewinds) on the same per-instance operation lock as `/mine`, `/step`, `/reorg`, and `DELETE`, rechecking availability after waiting.
- **Reorg, block builder, and process supervision bugs (#18)**: Returned sha256d block IDs from `BlockBuilder`, validated `/reorg` inputs before `invalidateblock` and restored via `reconsiderblock` on post-invalidation failure, replaced `getaddressinfo` with Dogecoin 1.14-compatible `validateaddress`, subtracted dropped tx fees from coinbase, fixed BIP22 `depends` and `bits_to_target` edge cases, added generation-tagged child reaping to prevent zombie hangs and PID-reuse signals, and fixed empty `VOLUME_IDS` handling in `prepared_volume_instance.sh`.
- **Map lock contention (#16)**: Released the `instances` RwLock before upstream HTTP RPC calls in `/rpc` and `/send`.
