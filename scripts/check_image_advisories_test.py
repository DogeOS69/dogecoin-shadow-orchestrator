"""Exercise the security gate's acceptance boundaries and failure modes."""

import contextlib
import datetime
import io
import json
from pathlib import Path
import tempfile
import unittest

from check_image_advisories import check_report, load_exceptions


class ImageAdvisoryTests(unittest.TestCase):
    def setUp(self):
        self.today = datetime.date(2026, 12, 11)
        self.report = {
            "SchemaVersion": 2,
            "Metadata": {"OS": {"Family": "debian"}},
            "Results": [{
                "Class": "os-pkgs",
                "Packages": [{"Name": "libexample"}],
                "Vulnerabilities": [{
                    "VulnerabilityID": "CVE-2026-12345",
                    "PkgName": "libexample",
                    "InstalledVersion": "1.0-1",
                    "Severity": "HIGH",
                }],
            }],
        }
        self.policy = '''[[ignore]]
id = "CVE-2026-12345"
package = "libexample"
version = "1.0-1"
images = ["dogecoin-runtime"]
reason = "Reviewed: affected utility is absent from the runtime library."
expires = 2027-01-10
'''

    def load(self, policy=None):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "exceptions.toml"
            path.write_text(self.policy if policy is None else policy)
            return load_exceptions(path, self.today)

    def check(self, report=None, image="dogecoin-runtime", exceptions=None):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return check_report(
                self.report if report is None else report,
                image,
                self.load() if exceptions is None else exceptions,
            )

    def test_only_exact_image_id_package_and_version_are_accepted(self):
        self.assertEqual(self.check(), [])
        self.assertEqual(len(self.check(image="runtime")), 1)
        for field in ("VulnerabilityID", "PkgName", "InstalledVersion"):
            with self.subTest(field=field):
                report = json.loads(json.dumps(self.report))
                report["Results"][0]["Vulnerabilities"][0][field] += "-different"
                self.assertEqual(len(self.check(report)), 1)

    def test_high_and_critical_fail_without_exception(self):
        for severity in ("HIGH", "CRITICAL"):
            with self.subTest(severity=severity):
                self.report["Results"][0]["Vulnerabilities"][0]["Severity"] = severity
                self.assertEqual(len(self.check(exceptions={})), 1)

    def test_low_medium_unknown_are_retained_but_do_not_fail(self):
        for severity in ("LOW", "MEDIUM", "UNKNOWN"):
            with self.subTest(severity=severity):
                self.report["Results"][0]["Vulnerabilities"][0]["Severity"] = severity
                self.assertEqual(self.check(exceptions={}), [])

    def test_expired_even_when_not_in_current_scan(self):
        with self.assertRaisesRegex(ValueError, "expired"):
            self.load(self.policy.replace("2027-01-10", "2026-12-11"))

    def test_missing_reason_unknown_target_and_duplicate_are_invalid(self):
        for policy in (
            self.policy.replace('reason = "Reviewed: affected utility is absent from the runtime library."', 'reason = ""'),
            self.policy.replace('"dogecoin-runtime"', '"*"'),
            self.policy + self.policy,
            self.policy.replace("expires = 2027-01-10", 'expires = "2027-01-10"'),
        ):
            with self.subTest(policy=policy), self.assertRaises(ValueError):
                self.load(policy)

    def test_missing_or_partial_report_is_invalid(self):
        for report in ({}, {"SchemaVersion": 2}, {**self.report, "Results": []},
                       {**self.report, "Metadata": {}}):
            with self.subTest(report=report), self.assertRaises(ValueError):
                self.check(report)

    def test_binary_vulnerabilities_are_also_gated(self):
        self.report["Results"].append({
            "Class": "lang-pkgs",
            "Vulnerabilities": [{
                "VulnerabilityID": "CVE-2026-99999", "PkgName": "stdlib",
                "InstalledVersion": "v1.1", "Severity": "CRITICAL",
            }],
        })
        self.assertEqual(len(self.check()), 1)

    def test_bundle_exception_cannot_accept_other_bundle_or_image(self):
        exceptions = self.load(self.policy.replace(
            'images = ["dogecoin-runtime"]', 'images = ["runtime"]\nawscli-version = "2.43.7"'
        ))
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(check_report(self.report, "runtime", exceptions, "2.43.7"), [])
            self.assertEqual(len(check_report(self.report, "runtime", exceptions, "2.43.8")), 1)
            self.assertEqual(len(check_report(self.report, "runtime", exceptions)), 1)

    def test_grype_alias_and_unknown_osv_severity_fail_closed(self):
        grype = {"source": {"type": "sbom-file"}, "matches": [{
            "vulnerability": {"id": "GHSA-example", "severity": "High"},
            "relatedVulnerabilities": [{"id": "CVE-2026-12345"}],
            "artifact": {"name": "libexample", "version": "1.0-1"},
        }]}
        osv = {"results": [{"packages": [{
            "package": {"name": "libexample", "version": "1.0-1"},
            "groups": [{"ids": ["GHSA-example"], "aliases": ["CVE-2026-12345"]}],
        }]}]}
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for report in (grype, osv):
                findings = check_report(report, "runtime", {}, "2.43.7")
                self.assertEqual(findings[0][1], "CVE-2026-12345")
                self.assertEqual(len(findings), 1)


if __name__ == "__main__":
    unittest.main()
