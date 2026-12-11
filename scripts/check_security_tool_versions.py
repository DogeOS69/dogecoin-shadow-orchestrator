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
    if len(aws_versions) != 1 or len(kube_versions) != 1:
        raise ValueError("expected one literal AWSCLI_VERSION and KUBECTL_VERSION default")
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
            print(f"Update {name} and review compatibility, bundle inventory and exceptions.", file=sys.stderr)
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"Cannot verify upstream tool versions: {error}", file=sys.stderr)
        sys.exit(2)
