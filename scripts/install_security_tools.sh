#!/usr/bin/env bash
# Linux/amd64 release binaries, verified against reviewed SHA-256 digests.
# Update the version AND checksum together after reviewing upstream releases.
set -euo pipefail

[[ "$(uname -s)/$(uname -m)" == Linux/x86_64 ]] || {
  echo 'Security tools installer supports Linux/x86_64 only' >&2
  exit 1
}
destination="${1:?usage: install_security_tools.sh DESTINATION}"
mkdir -p "$destination"
destination="$(cd "$destination" && pwd)"
downloads="$(mktemp -d)"
trap 'rm -rf "$downloads"' EXIT

fetch() {
  local repo="$1" tag="$2" asset="$3" checksum="$4"
  if ! gh release download "$tag" --repo "$repo" --pattern "$asset" --dir "$downloads"; then
    # Some public upstreams reject a hosted runner's authenticated API request
    # with organization IP restrictions. Public release assets need no token;
    # the same reviewed SHA-256 is mandatory for either download route.
    echo "GitHub API download unavailable; fetching public release asset $repo/$asset" >&2
    curl --fail --location --show-error --retry 3 \
      --output "$downloads/$asset" "https://github.com/$repo/releases/download/$tag/$asset"
  fi
  (cd "$downloads" && printf '%s  %s\n' "$checksum" "$asset" | sha256sum -c -)
}

fetch EmbarkStudios/cargo-deny 0.22.3 cargo-deny-0.22.3-x86_64-unknown-linux-musl.tar.gz \
  f035cdae94653ba549241b4ef9e442b35649e9f7f5c1ee462381571763a9ff8c
tar -xzf "$downloads/cargo-deny-0.22.3-x86_64-unknown-linux-musl.tar.gz" \
  -C "$downloads" cargo-deny-0.22.3-x86_64-unknown-linux-musl/cargo-deny
install -m 0755 "$downloads/cargo-deny-0.22.3-x86_64-unknown-linux-musl/cargo-deny" "$destination/"

fetch rustsec/rustsec cargo-audit/v0.23.0 cargo-audit-x86_64-unknown-linux-musl-v0.23.0.tgz \
  4f01c74ed84b2dffd0b1d37012a62cdf2a92c96e25bdf8eec7fcc0d4d3eb7811
tar -xzf "$downloads/cargo-audit-x86_64-unknown-linux-musl-v0.23.0.tgz" \
  -C "$downloads" cargo-audit-x86_64-unknown-linux-musl-v0.23.0/cargo-audit
install -m 0755 "$downloads/cargo-audit-x86_64-unknown-linux-musl-v0.23.0/cargo-audit" "$destination/"

fetch google/osv-scanner v2.7.1 osv-scanner_linux_amd64 \
  fb7dab19a8bd9bbe5c3189f09d4b7ee1820c9553a23bac202648a56efd2f6ee8
install -m 0755 "$downloads/osv-scanner_linux_amd64" "$destination/osv-scanner"

fetch aquasecurity/trivy v0.77.0 trivy_0.77.0_Linux-64bit.tar.gz \
  c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6
tar -xzf "$downloads/trivy_0.77.0_Linux-64bit.tar.gz" -C "$downloads" trivy
install -m 0755 "$downloads/trivy" "$destination/"

fetch anchore/grype v0.122.1 grype_0.122.1_linux_amd64.tar.gz \
  f1ba7e2917ee1395618de20a98da0aa7c0fb1788927797651047c50502a37538
tar -xzf "$downloads/grype_0.122.1_linux_amd64.tar.gz" -C "$downloads" grype
install -m 0755 "$downloads/grype" "$destination/"

"$destination/cargo-deny" --version
"$destination/cargo-audit" --version
"$destination/osv-scanner" --version
"$destination/trivy" --version
"$destination/grype" version
