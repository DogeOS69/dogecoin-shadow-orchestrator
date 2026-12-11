#!/usr/bin/env python3
"""Fail when either manually pinned runtime tool has a newer stable release."""

import json
from pathlib import Path
import re
import subprocess
import sys
import urllib.request


def main():
    dockerfile = Path("Dockerfile").read_text()
    aws_versions = re.findall(r"^ARG AWSCLI_VERSION=(2\.\d+\.\d+)$", dockerfile, re.M)
    kube_versions = re.findall(r"^ARG KUBECTL_VERSION=(v1\.\d+\.\d+)$", dockerfile, re.M)
    aws_hashes = re.findall(r"^ARG AWSCLI_SHA256=([0-9a-f]{64})$", dockerfile, re.M)
    kube_hashes = re.findall(r"^ARG KUBECTL_SHA256=([0-9a-f]{64})$", dockerfile, re.M)
    if any(len(values) != 1 for values in (aws_versions, kube_versions, aws_hashes, kube_hashes)):
        raise ValueError("each AWSCLI/KUBECTL VERSION must have one paired pinned SHA256 argument")
    tags = json.loads(subprocess.check_output(
        ["gh", "api", "repos/aws/aws-cli/tags?per_page=100"], text=True, timeout=60
    ))
    stable = [t["name"] for t in tags if re.fullmatch(r"2\.\d+\.\d+", t["name"])]
    aws_latest = max(stable, key=lambda tag: tuple(map(int, tag.split("."))))
    with urllib.request.urlopen("https://dl.k8s.io/release/stable.txt", timeout=60) as response:
        kube_latest = response.read().decode().strip()
    if not re.fullmatch(r"v1\.\d+\.\d+", kube_latest):
        raise ValueError("invalid upstream kubectl stable version")
    failed = False
    for name, pinned, latest in [("AWS CLI", aws_versions[0], aws_latest),
                                 ("kubectl", kube_versions[0], kube_latest)]:
        print(f"{name}: Dockerfile={pinned}; upstream={latest}")
        if pinned != latest:
            print(f"Update {name} VERSION and SHA256 arguments together; review compatibility, inventory and exceptions.", file=sys.stderr)
            failed = True
    checksum_url = f"https://dl.k8s.io/release/{kube_versions[0]}/bin/linux/amd64/kubectl.sha256"
    with urllib.request.urlopen(checksum_url, timeout=60) as response:
        published_hash = response.read().decode().strip()
    if not re.fullmatch(r"[0-9a-f]{64}", published_hash):
        raise ValueError("invalid published kubectl checksum")
    if kube_hashes[0] != published_hash:
        print("KUBECTL_VERSION and KUBECTL_SHA256 disagree; review and update both together.", file=sys.stderr)
        failed = True
    else:
        print("kubectl: pinned amd64 SHA256 matches the published release checksum")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"Cannot verify upstream tool versions: {error}", file=sys.stderr)
        sys.exit(2)
