#!/usr/bin/env python3
"""Keep the prepared helper default aligned with the Dockerfile's Debian pin."""

from pathlib import Path
import re
import sys


def check_helper_image(dockerfile, manifest):
    bases = re.findall(r"^FROM\s+(debian:\S+)", dockerfile, re.M)
    if (
        not bases
        or len(set(bases)) != 1
        or not re.fullmatch(r"debian:trixie-slim@sha256:[a-f0-9]{64}", bases[0])
    ):
        raise ValueError("Dockerfile Debian stages must share one pinned trixie-slim image")
    defaults = re.findall(
        r'^PREPARED_HELPER_IMAGE="\$\{PREPARED_HELPER_IMAGE:-([^}"]+)\}"$',
        manifest,
        re.M,
    )
    if len(defaults) != 1:
        raise ValueError("expected one explicit PREPARED_HELPER_IMAGE default")
    if defaults[0] != bases[0]:
        raise ValueError(
            f"prepared helper {defaults[0]} differs from Dockerfile {bases[0]}; "
            "update scripts/prepared_volume_manifest.sh in the same PR"
        )
    return bases[0]


def main():
    try:
        image = check_helper_image(
            Path("Dockerfile").read_text(),
            Path("scripts/prepared_volume_manifest.sh").read_text(),
        )
    except (ValueError, OSError) as error:
        print(f"Prepared helper image check failed: {error}", file=sys.stderr)
        return 1
    print(f"Prepared helper matches Dockerfile: {image}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
