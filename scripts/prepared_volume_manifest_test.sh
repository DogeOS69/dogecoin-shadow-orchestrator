#!/usr/bin/env bash
# Validate real manifests without AWS or a Kubernetes cluster.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT/scripts/prepared_volume_manifest.sh"
die() { echo "$*" >&2; exit 1; }
NAMESPACE=shadowfork NETWORK=test STORAGE_CLASS=gp3-xfs-retain NODE_NAME=node-test
validate_prepared_helper
for source in source-chain-pvc ''; do
  manifest="$(prepared_helper_manifest test-pv test-pvc test-pod vol-test 10 prepared-base "$source")"
  jq -e --arg source "$source" '
    .kind == "List" and (.items | length) == 3 and
    .items[0].spec.csi.volumeHandle == "vol-test" and
    .items[0].spec.mountOptions == ["nouuid"] and
    .items[1].spec.volumeName == "test-pv" and
    .items[2].metadata.namespace == "shadowfork" and
    .items[2].spec.automountServiceAccountToken == false and
    .items[2].spec.securityContext.runAsNonRoot == true and
    .items[2].spec.securityContext.runAsUser == 1000 and
    .items[2].spec.containers[0].securityContext.capabilities.drop == ["ALL"] and
    (.items[2].spec.containers[0].image | test("@sha256:[a-f0-9]{64}$")) and
    (.items[2].spec.containers[0].volumeMounts[0].readOnly == true) and
    ((.items[2].spec.volumes | length) == (if $source == "" then 1 else 2 end))
  ' <<< "$manifest" >/dev/null
done
# Non-root and pinned-image requirements fail before creating any resources.
if (PREPARED_HELPER_UID=0; validate_prepared_helper) 2>/dev/null; then die "root helper accepted"; fi
if (PREPARED_HELPER_IMAGE=debian:bookworm; validate_prepared_helper) 2>/dev/null; then die "floating helper image accepted"; fi
echo 'prepared_volume_manifest_test: ok'
