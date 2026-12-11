# Deployment guide

Run this service only for trusted test workloads. Shadow forks bypass signature
checks and use trivial mining; they must never participate in a public network.
Keep source RPC and instance RPC ports private. Terminate HTTPS at a reverse
proxy before exposing the authenticated API outside the host. See [SECURITY.md](SECURITY.md).

## Capacity and defaults

Allow about **7 GB RSS per running testnet fork at 30M blocks**, plus configured
`INSTANCE_DBCACHE_MB` and other overhead. Memory grows with height. A v3 snapshot
speeds startup but does not reduce this memory requirement. Budget separately
for the canonical source node and disk space for its chain, frozen base, and
per-instance mutable databases. Measure your own chain; old 18–20 GB disk
estimates are not capacity guarantees.

The server defaults to `INSTANCE_BACKEND=local_copy`, `MAX_INSTANCES=1`,
`MAX_CONCURRENT_CREATES=1`, `WARM_POOL_SIZE=0`, `INSTANCE_DBCACHE_MB=50`, and
`INSTANCE_MAXMEMPOOL_MB=50`. Local-copy does not allocate cloud resources.
Prepared-volume is an explicit AWS/EKS opt-in, creating one restored EBS volume
per fork. Its gp3 defaults are **3000 IOPS / 125 MiB/s**. Volume size is inherited
from the selected snapshot, not a small fixed allocation. Review snapshot size,
regional prices, IAM and cleanup before enabling it. No helper enables Fast
Snapshot Restore automatically.

Existing deployments upgrading from earlier revisions should review
[CHANGELOG.md](CHANGELOG.md#upgrading): in particular, set `MAX_INSTANCES`
(default changed from `10` to `1`), `PREPARED_VOLUME_NAMESPACE` (default
changed from `default` to `shadowfork`), and `PREPARED_VOLUME_IOPS` /
`PREPARED_VOLUME_THROUGHPUT` explicitly if retaining previous values, and keep
RBAC aligned.

## Published images

After the first `v*` release tag is pushed, the image publishing workflow will
publish these Linux amd64 images to GHCR:

| Image | Dockerfile target | Purpose |
| --- | --- | --- |
| `ghcr.io/dogeos69/shadow-orchestrator` | `runtime` | API server with the pinned fork binaries and deployment helpers |
| `ghcr.io/dogeos69/dogecoin-shadow` | `dogecoin-runtime` | Canonical source nodes and prepared-volume fork runtimes |

Both receive the exact release tag (for example, `:v0.1.0`) and
`:sha-<full orchestrator commit SHA>`, with build provenance and an SBOM. There is
no `latest` tag. Use a release tag that has actually been published, or pin the
image digest for a deployment. GHCR packages must be made public by a repository
administrator for anonymous pulls; private packages require registry credentials.

Manual runs of **Publish images** (`workflow_dispatch`) build both targets without
logging in or pushing, including when dispatched on a release tag. Only a `v*`
tag push publishes images. These builds use the `DOGECOIN_REF` default in that
checkout's Dockerfile. For prepared-volume deployments, set
`PREPARED_VOLUME_IMAGE=ghcr.io/dogeos69/dogecoin-shadow:<published-tag>` in the
orchestrator configuration and provisioner environment (or use an image digest).
The included Compose file continues to build from the local checkout.

## Docker Compose

The root [Dockerfile](Dockerfile) builds the orchestrator and the reviewed
`DogeOS69/dogecoin` `feat/shadow` revision from source. The pinned revision is
`ccdd352d18edd10ecf04ae3a829e0e260b107b57`, built with `--enable-shadowfork` and
wallet support. `DOGECOIN_REF` can select another reviewed commit. Set the build
argument `KUBECTL_VERSION` to a supported patch release within one minor version
of **every** Kubernetes API server it will contact. The default is `v1.37.4`;
for a 1.36 cluster, for example, select a supported 1.35, 1.36, or 1.37 client.
Check the cluster version before upgrading; the shared EKS cluster version is
not assumed. Set `KUBECTL_VERSION` and `KUBECTL_SHA256` together: the build verifies
the binary against the checksum pinned in the Dockerfile, independently of the
download origin. The default checksum is for v1.37.4 Linux/amd64. See the
[Kubernetes version skew policy](https://kubernetes.io/releases/version-skew-policy/#kubectl).

```bash
docker build --build-arg KUBECTL_VERSION=v1.37.4 \
  --build-arg KUBECTL_SHA256=dbb78632a3ce9f64c5dbe98bf4200d3063ef67f806745cdf95caf0e1497f4ca8 \
  -t shadow-orchestrator:local .
```

The image bundles official AWS CLI v2 (`AWSCLI_VERSION=2.43.7`, Linux/amd64),
verified against the AWS CLI Team PGP key in `security/aws-cli.asc` and a pinned
SHA-256. Override `--build-arg AWSCLI_VERSION=<reviewed-version>` and
`--build-arg AWSCLI_SHA256=<verified-checksum>` together to select another signed release.
The image disables the AWS pager and auto prompt and defaults output to JSON;
the EC2 helpers also select JSON or text explicitly where they parse responses.
The CLI installation retains the upstream license notices under `/opt/aws-cli`.

Security exceptions for bundled urllib3 and Expat assume AWS endpoints over
verified HTTPS with **no proxy**. Configuring `HTTP_PROXY`, `HTTPS_PROXY`, their
lowercase forms, AWS profile proxy settings, custom AWS endpoint overrides, or
disabling certificate verification invalidates that assessment. In particular,
an HTTPS proxy can expose the bundled urllib3 TLS-policy issue. Review
`security/image-exceptions.toml` before adding those settings. Bundle native
libraries and embedded Python modules are also checked through the reviewed
inventory in `security/awscli-sbom.cdx.json`; an image scan alone misses them.

Base images are pinned by digest, with weekly Dependabot Docker updates. All
build and runtime stages use Debian 13 (Trixie), with full Debian support
[until August 9, 2028](https://www.debian.org/releases/trixie/). Runtime builds
upgrade installed packages before adding dependencies. The prepared-volume
helper uses the same pinned Trixie slim base. Custom images built `FROM` these
images must rebuild on Trixie and update any Debian package names or copied
native binaries for its ABI (including Boost 1.83 and time64 libraries).
Use `--pull --no-cache` when rebuilding for security updates: cached apt layers
do not refresh themselves.
The weekly security workflow does this for both targets and retains scan reports.

Builds require
network access and use at most eight compilation jobs. No companion checkout,
registry credentials, or prebuilt Dogecoin image is needed.

Build sequentially from this checkout:

```bash
docker compose build orchestrator
docker compose build testnet-node
```

The `dogecoin-runtime` target replaces the old separate testnet and prepared
runtime Dockerfiles. Build it directly with:

```bash
docker build --target dogecoin-runtime -t dogecoin-shadow:local .
docker build -t shadow-orchestrator:local .
```

The images run as UID/GID `1000:1000`; bind mounts must be readable (source)
and writable (instance data) by that user. Named volumes in the included
[Compose file](docker-compose.yml) inherit the image's directory ownership.

Create a private `.env` (do not commit it; `docker-compose.yml` requires
`TESTNET_RPC_PASS` to be hexadecimal):

```bash
umask 077
printf 'TESTNET_RPC_PASS=%s\nAPI_KEY=%s\n' \
  "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" > .env
```

Start the canonical node and wait until it is synced:

```bash
docker compose up -d testnet-node
docker compose exec testnet-node dogecoin-cli -datadir=/data -testnet getblockchaininfo
```

Prepare a **frozen** base, with the source node stopped cleanly. Do not copy live
LevelDB databases. The preparation service copies `testnet3` into a separate
volume, builds the v3 block-index snapshot, and exits:

```bash
docker compose stop testnet-node
docker compose run --rm --no-deps prepare-source
docker compose up -d testnet-node orchestrator
curl --fail http://127.0.0.1:8080/health
```

`prepare-source` intentionally refuses to overwrite an existing base. To refresh,
stop the orchestrator, retire its forks, back up any wanted data, and prepare a
new empty `fork-base` volume before repeating these steps. Retire forks before
replacing a frozen base: immutable block files may still be linked to it.

The API is published on host loopback only. Neither canonical nor per-instance
RPC is published to the host. The Compose network uses `172.30.0.0/24`; choose a
non-conflicting private subnet and update the source node's `rpcallowip` together.
`ALLOW_UNAUTHENTICATED` cannot be used with the container's `0.0.0.0` bind.

For a remote consumer, configure a TLS reverse proxy to the loopback API. Forward
`X-API-Key` and `Authorization` unchanged, restrict network access to trusted
clients, and avoid logging credentials or query strings. Align proxy read and
shutdown timeouts with long create/import requests. The server handles SIGINT
and SIGTERM by stopping new HTTP requests and draining active handlers. This is
not an automatic deletion of persisted forks or EBS resources; use DELETE/GC
first when retiring a deployment. Local child processes also depend on the
container/service manager's termination policy. Compose allows a 30-minute drain.

## Native/systemd

Build with the CI toolchain, and use fork binaries built with `--enable-shadowfork`
(see [CONTRIBUTING.md](CONTRIBUTING.md)). Put secrets in a mode-0600 environment
file owned by the service operator. For example:

```ini
SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3
INSTANCE_BASE_DIR=/var/lib/shadow-orchestrator
DOGECOIND_PATH=/usr/local/bin/dogecoind
TESTNET_RPC_HOST=127.0.0.1
TESTNET_RPC_PORT=44555
TESTNET_RPC_USER=shadowfork
TESTNET_RPC_PASS=<source-node-password>
API_KEY=<random-api-key>
LISTEN_ADDR=127.0.0.1:8080
NETWORK=test
MAX_INSTANCES=1
WARM_POOL_SIZE=0
```

Create a service user with access to the frozen base and its own writable instance
directory. A minimal unit:

```ini
[Unit]
Description=Dogecoin Shadow Fork Orchestrator
After=network.target

[Service]
Type=simple
User=dogecoin
EnvironmentFile=/etc/shadow-orchestrator.env
ExecStart=/usr/local/bin/shadow-orchestrator
Restart=on-failure
KillSignal=SIGTERM
TimeoutStopSec=1800

[Install]
WantedBy=multi-user.target
```

Keep a separately running canonical source RPC for `/step` and source-height
checks. `SOURCE_DATADIR` must contain a consistent offline copy (`blocks/`,
`blocks/index/`, `chainstate/`) for the selected `NETWORK=test|main`.
`SOURCE_FLUSH_BEFORE_COPY=true` flushes the live source via RPC but does not make a
multi-file live copy atomic. Prefer the frozen-base workflow above.

## Snapshots and prepared-volume deployments

With the node that owns the base stopped, and write access as its owner:

```bash
DOGECOIND_PATH=/usr/local/bin/dogecoind \
SOURCE_DATADIR=/var/lib/dogecoin-base/testnet3 NETWORK=test \
shadow-orchestrator build-snapshot
```

This subcommand needs no API or RPC credentials; it never stops a node itself.
Use `--conf /absolute/path/dogecoin.conf` only if the source needs a custom conf.
The server requires `shadowfork-flags-v2` and `shadowfork-cut-v1`; snapshot loading
also requires `shadowfork-snapshot-v3` in `dogecoind -version`. Missing/stale v3
snapshots fall back to normal block-index loading. Rebuild as the base advances.

For AWS/EKS, follow the [runbook](SHADOWFORK_RUNBOOK.md#prepared-base-workflow),
including dedicated-namespace RBAC, baseline gp3 settings, metadata height,
non-root preparation helper permissions, and cleanup checks. Use a [published fork image](#published-images) once available, or build and
publish your own `dogecoin-runtime` image. Set `PREPARED_VOLUME_IMAGE` explicitly;
no default registry image is assumed to contain the shadowfork build. The runtime requires
Bash and the fork binaries at `/usr/local/bin`.

`PREPARED_VOLUME_TRUST_STARTUP_CUT` defaults to `false`. Enable it only when the
prepared metadata base equals the copied chainstate tip, using a node build with
the trusted cut tip guard. Such builds refuse a lower trusted startup cut,
including an interrupted PENDING cut; they do not automatically perform an
ordinary rewind. For a deliberate historical cut, disable trust. For inconsistent
prepared metadata, rebuild the base. Older node builds did not enforce this
restriction, and already APPLIED instances that used their historical trusted-cut
behavior must be recreated from a consistent source copy: restart does not detect
or repair their retained source-tip coins. See the
[prepared-volume settings](SHADOWFORK_RUNBOOK.md#prepared-volume-environment-variables).

## Configuration and diagnostics

[README configuration](README.md#configuration) lists server environment defaults,
authentication, limits, and the RPC allowlist. `API_KEY` and `TESTNET_RPC_PASS` are
required for the server. `ALLOW_QUERY_API_KEY` defaults to `false`; setting it to
`true` temporarily preserves legacy `/rpc` query authentication; migrate consumers to Basic auth (password = API key), then
set it to `false`. Instance `rpc_user` / `rpc_password` authenticate direct node
RPC and are different credentials.

CORS is disabled by default. Set `CORS_ALLOWED_ORIGINS` to a comma-separated list
of exact browser origins, for example `https://app.example.com,http://localhost:3000`.
Wildcards, paths, credentials and trailing slashes are refused. CORS permits
GET/POST/DELETE and Content-Type, X-API-Key, Authorization headers for these
origins. API authentication still applies.

Use `/health` for process health, authenticated list/get for instance status, and
`/v1/audit` for lifecycle/cleanup evidence. Logs now include module paths such as
`shadow_orchestrator::instance::lifecycle`; match message text or the prefix
`shadow_orchestrator`, not the old exact target. There is no `/metrics` endpoint.
If startup is slow, check v3 capability and snapshot status first, then available
memory, storage latency and source RPC reachability. Stale warnings never delete
instances: review GC's dry run, then explicitly confirm apply and inspect failures.
