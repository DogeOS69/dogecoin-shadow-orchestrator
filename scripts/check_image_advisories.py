#!/usr/bin/env python3
"""Gate unfiltered Trivy JSON on HIGH/CRITICAL with exact, expiring exceptions."""

import argparse
import datetime
import json
from pathlib import Path
import re
import sys
import tomllib


IMAGES = {"runtime", "dogecoin-runtime"}


def load_exceptions(path, today):
    policy = tomllib.loads(Path(path).read_text())
    if set(policy) != {"ignore"} or not isinstance(policy["ignore"], list):
        raise ValueError("exception policy must contain only an ignore array")
    exceptions = {}
    for entry in policy["ignore"]:
        required = {"id", "package", "version", "images", "reason", "expires"}
        if not required <= set(entry) or set(entry) - required - {"awscli-version"}:
            raise ValueError(f"invalid exception fields: {entry}")
        for field in ("id", "package", "version", "reason"):
            if not isinstance(entry[field], str) or not entry[field].strip():
                raise ValueError(f"exception {field} must be a nonempty string")
        images = entry["images"]
        if not isinstance(images, list) or not images or any(i not in IMAGES for i in images):
            raise ValueError("exception images must be explicit Dockerfile targets")
        expires = entry["expires"]
        if type(expires) is not datetime.date or expires <= today:
            raise ValueError(f"expired or invalid exception: {entry['id']} {expires}")
        for image in images:
            bundle = entry.get("awscli-version")
            if bundle is not None and (image != "runtime" or not re.fullmatch(r"2\.\d+\.\d+", bundle)):
                raise ValueError("bundle exception requires runtime and an exact AWS CLI v2 version")
            key = (image, entry["id"], entry["package"], entry["version"], bundle)
            if key in exceptions:
                raise ValueError(f"duplicate exception: {key}")
            exceptions[key] = entry
    return exceptions


def check_report(report, image, exceptions, bundle_version=None):
    if bundle_version and isinstance(report.get("matches"), list):
        # Grype also matches native-library CPEs that Trivy's SBOM scanner skips.
        if report.get("source", {}).get("type") != "sbom-file":
            raise ValueError("expected a Grype SBOM report")
        vulnerabilities = [{
            "VulnerabilityID": next(
                (v["id"] for v in match.get("relatedVulnerabilities", []) if v["id"].startswith("CVE-")),
                match["vulnerability"]["id"],
            ),
            "PkgName": match["artifact"]["name"],
            "InstalledVersion": match["artifact"]["version"],
            "Severity": {"Negligible": "LOW"}.get(
                match["vulnerability"]["severity"], match["vulnerability"]["severity"].upper()
            ),
        } for match in report["matches"]]
        report = {"SchemaVersion": 2, "Results": [{"Vulnerabilities": vulnerabilities}]}
    elif bundle_version and isinstance(report.get("results"), list):
        # OSV groups aliases for each advisory. Prefer CVE for a common policy
        # across OSV, Trivy and Grype; missing severity is conservatively HIGH.
        vulnerabilities = []
        for result in report["results"]:
            for package in result["packages"]:
                for group in package.get("groups", []):
                    score = float(group["max_severity"]) if group.get("max_severity") else 7.0
                    vuln_id = next((v for v in group.get("aliases", []) if v.startswith("CVE-")), group["ids"][0])
                    vulnerabilities.append({
                        "VulnerabilityID": vuln_id,
                        "PkgName": package["package"]["name"],
                        "InstalledVersion": package["package"]["version"],
                        "Severity": "CRITICAL" if score >= 9 else "HIGH" if score >= 7 else "MEDIUM",
                    })
        report = {"SchemaVersion": 2, "Results": [{"Vulnerabilities": vulnerabilities}]}
    if report.get("SchemaVersion") != 2 or not isinstance(report.get("Results"), list):
        raise ValueError("expected a complete Trivy schema version 2 image report")
    if bundle_version:
        if not report["Results"]:
            raise ValueError("bundle package detection failed")
    else:
        metadata = report.get("Metadata", {})
        if metadata.get("OS", {}).get("Family") != "debian":
            raise ValueError("expected Debian OS metadata; image package detection failed")
        if not any(r.get("Class") == "os-pkgs" and r.get("Packages") for r in report["Results"]):
            raise ValueError("OS package inventory is missing")
    failed = []
    for result in report["Results"]:
        for vuln in result.get("Vulnerabilities") or []:
            severity = vuln["Severity"]
            if severity not in {"UNKNOWN", "LOW", "MEDIUM", "HIGH", "CRITICAL"}:
                raise ValueError(f"unrecognized severity: {severity}")
            if severity not in {"HIGH", "CRITICAL"}:
                continue
            key = (image, vuln["VulnerabilityID"], vuln["PkgName"], vuln["InstalledVersion"], bundle_version)
            entry = exceptions.get(key)
            description = f"{severity} {key[1]} {key[2]}@{key[3]} ({image})"
            if entry:
                print(f"ACCEPTED until {entry['expires']}: {description}: {entry['reason']}")
            else:
                print(f"FAIL: {description}", file=sys.stderr)
                failed.append(key)
    return failed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, choices=sorted(IMAGES))
    parser.add_argument("--exceptions", default="security/image-exceptions.toml")
    parser.add_argument("--bundle-sbom", type=Path, help="AWS bundle inventory; binds exceptions to AWSCLI_VERSION")
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    try:
        exceptions = load_exceptions(args.exceptions, datetime.datetime.now(datetime.timezone.utc).date())
        bundle = None
        if args.bundle_sbom:
            sbom = json.loads(args.bundle_sbom.read_text())
            component = sbom["metadata"]["component"]
            bundle = component["version"]
            versions = re.findall(r"^ARG AWSCLI_VERSION=(\S+)$", Path("Dockerfile").read_text(), re.M)
            if args.image != "runtime" or component["name"] != "aws-cli" or versions != [bundle]:
                raise ValueError("bundle inventory must match the default Dockerfile AWSCLI_VERSION")
        failed = check_report(json.loads(args.report.read_text()), args.image, exceptions, bundle)
    except (ValueError, KeyError, TypeError, OSError) as error:
        print(f"Invalid security report or policy: {error}", file=sys.stderr)
        return 2
    print(f"{args.image}: {len(failed)} unaccepted HIGH/CRITICAL findings")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
