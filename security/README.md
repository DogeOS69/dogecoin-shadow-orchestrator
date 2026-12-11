# Dependency and image security checks

The **Security** workflow runs every Monday at 08:23 UTC against the default
branch, on demand, and on dependency/security pull requests. It uses read-only
repository permissions, never logs in to an image registry, and never pushes
images. Both Docker targets build sequentially, with at most eight compile jobs.
The first build disables the cache so Debian security updates are applied;
the second target reuses those freshly refreshed common layers.

`scripts/install_security_tools.sh` installs reviewed Linux/amd64 release binaries
with pinned SHA-256 checksums: cargo-deny 0.22.3, cargo-audit 0.23.0,
OSV-Scanner 2.7.1, Trivy 0.77.0, and Grype 0.122.1. Review scanner releases and
update their versions and hashes together. Scanners fetch current advisory data;
public release asset downloads use the same pinned checksum if an upstream
organization rejects the hosted runner's authenticated GitHub API request. The
workflow uses Bash with pipefail so an installer failure cannot be hidden by tee.
the workflow does not cache advisory databases. Uploads retain unfiltered JSON
reports, scanner/database versions and dogecoind's linked-library inventory for
30 days. Cargo-deny checks advisories, licenses, bans and sources across the
complete lockfile. Cargo-audit and OSV independently check Cargo.lock; Rust
advisories have no exceptions and block regardless of severity.

Trivy checks Debian packages and recognized binary formats in **both** shipped
images. A source-package CVE match can identify code absent from the installed
binary package. Keep those findings visible and document the affected code path;
do not globally ignore unfixed findings, Debian statuses, or entire severities.
The release assessment and full finding IDs are in
[REVIEW-2026-12-11.md](REVIEW-2026-12-11.md). The subsequent Debian 13
(Trixie) migration, functional-test results and refreshed exception assessment
are in [TRIXIE-2026-12-11.md](TRIXIE-2026-12-11.md). Historical Bookworm
findings in the earlier assessment describe its original images.

Dependabot updates the Dockerfile's base digests, but does not read the prepared
helper default in `scripts/prepared_volume_manifest.sh`. Every Security workflow
run checks that default against all Dockerfile Debian stages using
`scripts/check_prepared_helper_image.py`, and fails if the pinned Trixie images
differ. Update the helper default in the same PR as a Debian digest update.
Changes to the helper manifest or checker also trigger the Security workflow.

## Reviewed exceptions

`image-exceptions.toml` is the only image/bundle exception list. Every entry binds
an advisory ID, exact package name/version and Docker target to a reason and a
UTC expiry. Embedded AWS components additionally bind `awscli-version`. There
are no wildcards. `scripts/check_image_advisories.py` rejects expired or malformed
entries and incomplete image reports, and fails on every unaccepted HIGH or
CRITICAL finding. Expiry is the start of the recorded date in UTC. The current
exceptions expire **2027-03-11**, 90 days after the Trixie review. That review
rechecked package versions, affected call paths, deployment assumptions and the
unchanged signed AWS bundle. On every workflow run, AWS CLI/kubectl freshness
checks still fail for a newer upstream release, without an exception grace period.

To renew an exception, recheck the advisory, installed component, actual call
path, upstream fix availability and deployment assumptions. Explain the result
in a PR and obtain security review; extending the date alone is insufficient.
New package or bundle versions require another review. Raw reports include
accepted findings and LOW, MEDIUM and UNKNOWN findings; lower severities are
monitored weekly and are not filtered out of the reports.

## AWS bundle inventory and upstream versions

AWS CLI's PyInstaller executable embeds Python modules and native libraries that
an image scan cannot fully identify. `awscli-sbom.cdx.json` is an explicit,
reviewed CycloneDX inventory of identified components. It is **not** a claim of a
complete automatic SBOM: unversioned vendored modules and statically linked
libraries can remain outside scanner coverage. The signed bundle's Python
module constants and its exact release's `requirements/download-deps/portable-exe-lock.txt`
were inspected; native versions were checked with their version strings/APIs.
The inventory distinguishes top-level packaging 26.0 from setuptools' vendored
packaging 24.2 and includes wheel and the importlib-metadata/zipp modules. The
legacy `botocore.vendored.requests.packages.urllib3` namespace contains only
compatibility exception modules, rather than an additional functional HTTP
client; its historical 1.10.4 label is not treated as a complete urllib3 install.
The bundle's third-party license notice contains historical version labels and
must not be used as a current version inventory.

The supplemental weekly checks scan this inventory with OSV and Trivy for Python
packages and Grype for native-library CPE matches as well. Grype/NVD sometimes
assign HIGH where OpenSSL assigns LOW; the exception policy uses the higher
scanner severity and records the upstream severity and unreachable API paths.
The gate checks that inventory metadata matches the Dockerfile's AWSCLI_VERSION.
The build verifies both AWS's PGP signature and the reviewed bundle SHA-256.

`scripts/check_security_tool_versions.py` compares the Dockerfile's AWS CLI and
kubectl defaults with stable upstream releases and fails when either is behind.
These download arguments are not managed by Dependabot. Both AWSCLI_VERSION and
KUBECTL_VERSION must be updated together with their corresponding SHA256 build
arguments. The checker also rejects a kubectl version/hash mismatch against the
published Linux/amd64 checksum. Before updating AWS CLI,
verify the signed release and its checksum, regenerate/review the component
inventory, rescan it, and revisit every bundle exception. Before updating
kubectl, follow the cluster version-skew rule in [DEPLOYMENT.md](../DEPLOYMENT.md).
Proxy, custom endpoint, disabled TLS verification and FIPS settings require
reassessment of the AWS bundle exceptions described there.

## Run locally

```bash
bash scripts/install_security_tools.sh /tmp/shadow-security-tools
export PATH="/tmp/shadow-security-tools:$PATH"
python3 scripts/check_prepared_helper_image.py
python3 scripts/check_security_tool_versions.py
cargo deny --locked check advisories licenses bans sources
cargo audit
osv-scanner scan source --lockfile Cargo.lock
docker build --pull --no-cache --target runtime -t security-runtime:scan .
docker build --pull --target dogecoin-runtime -t security-dogecoin-runtime:scan .
bash scripts/container_node_smoke_test.sh security-dogecoin-runtime:scan
bash scripts/container_aws_cli_test.sh security-runtime:scan
trivy image --scanners vuln --format json --output runtime.json security-runtime:scan
python3 scripts/check_image_advisories.py --image runtime runtime.json
grype sbom:security/awscli-sbom.cdx.json -o json > awscli-grype.json
python3 scripts/check_image_advisories.py --image runtime \
  --bundle-sbom security/awscli-sbom.cdx.json awscli-grype.json
```

Use the workflow for the full set of scans and artifacts. The smoke tests use
isolated container networks, temporary datadirs, no published ports and no AWS
requests. EC2 skeleton tests validate local argument/model compatibility; they do
not prove IAM or live EKS behavior. Trivy cannot reconstruct dogecoind's vendored
C++ sources from a stripped binary; the linked Debian libraries are covered by
the package inventory, while fork source issues must be addressed in the fork.
