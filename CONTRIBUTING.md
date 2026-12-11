# Contributing

Keep changes focused and describe behavior, compatibility, and validation in the
PR. Do not commit credentials, real infrastructure IDs, private endpoints, local
home paths, generated build output, or test logs. Report security issues privately
as described in [SECURITY.md](SECURITY.md).

## Build and checks

CI pins Rust 1.100.1. On a shared machine use at most eight compile jobs, with one
heavy build at a time:

```bash
rustup toolchain install 1.100.1 --profile minimal --component rustfmt,clippy
CARGO_BUILD_JOBS=8 cargo +1.100.1 build --locked
cargo +1.100.1 fmt --check
CARGO_BUILD_JOBS=8 cargo +1.100.1 clippy --locked --all-targets -- -D warnings
CARGO_BUILD_JOBS=8 cargo +1.100.1 test --locked
for f in scripts/*.sh; do bash -n "$f"; done
bash scripts/prepared_volume_height_selection_test.sh
bash scripts/prepared_volume_pod_command_test.sh
bash scripts/prepared_volume_cleanup_test.sh
bash scripts/prepared_volume_manifest_test.sh
```

CI also checks the complete locked dependency graph (including other platforms)
for RustSec advisories, license policy, version bans, and unapproved sources:

```bash
CARGO_BUILD_JOBS=8 cargo +1.100.1 install cargo-deny --version 0.22.3 --locked
cargo +1.100.1 deny --locked check advisories licenses bans sources
```

See `deny.toml` for the policy. There are no advisory exceptions. Multiple
transitive major versions produce warnings; wildcard requirements and sources
outside crates.io are rejected. Dependencies retain their own licenses and
notice requirements, including MPL-2.0's file-level source requirements; the
application's MIT license does not replace them. Dependabot proposes weekly,
grouped Cargo, GitHub Actions, and Docker digest updates.
The weekly and on-demand Security workflow additionally checks Cargo advisories,
both freshly rebuilt images, AWS bundle components and upstream tool versions.
See [security/README.md](security/README.md) for reproduction commands, scanner
versions, coverage limits and the reviewed exception policy.

These are the checks in `.github/workflows/ci.yml`. Rust tests use local HTTP RPC stubs and fake daemon/provisioner
fixtures by default; the real-binary test is ignored unless selected explicitly.

## Real-node integration

Use [DogeOS69/dogecoin, branch feat/shadow](https://github.com/DogeOS69/dogecoin/tree/feat/shadow),
compiled with wallet support and `--enable-shadowfork`. Follow that repository's
build instructions for dependencies (the root Dockerfile here also lists Debian
build packages). A typical build after checkout is:

```bash
./autogen.sh
./configure --enable-shadowfork --with-incompatible-bdb --without-gui --disable-tests --disable-bench
make -j8 -C src dogecoind dogecoin-cli
src/dogecoind -version
```

On newer GCC toolchains where warnings may be treated as errors, pass `'CXXFLAGS=-O2 -Wno-error'` to `./configure`.

The version output must advertise `shadowfork-flags-v2 shadowfork-cut-v1`, and
`shadowfork-snapshot-v3` for fast snapshots. The real-binary integration test
also requires `shadowfork-cut-tip-v1` for auto-height cut/reorg coverage. Stock upstream binaries are unsuitable.
The root Dockerfile builds a reviewed pinned fork revision and verifies all four
capability tokens; `docker build --target dogecoin-runtime -t dogecoin-shadow:local .`
builds the reusable node image without the orchestrator.

```bash
SHADOW_E2E_DOGECOIND=/path/to/dogecoin/src/dogecoind \
  CARGO_BUILD_JOBS=8 cargo +1.100.1 test --locked -- --ignored local_copy_real_binary
DOGECOIND=/path/to/dogecoin/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh
DOGECOIND=/path/to/dogecoin/src/dogecoind scripts/shadowfork_prepared_regtest_integration.sh --snapshot 0
```

These use temporary local datadirs; they need no live network or AWS resources.
The regtest script exercises the prepared layout in isolation; server startup
supports source networks `test` and `main`. Deployed smoke scripts create real
instances and can allocate EBS volumes on a prepared-volume deployment: use only
a deployment you operate, and verify deletion. See the runbook for strict cleanup.
