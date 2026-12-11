# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tests for the shared ico-tools v2 foundation test harness."""

import copy
import tempfile
import unittest
from pathlib import Path

from tests.harness import (
    ALL_DOC_ANCHORS,
    CROSS_HYPERSCALER_ANCHORS,
    LIMITATION_REGISTRY,
    SCHEMA_PROFILES,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    CmdResult,
    CmdStream,
    FakeRuntime,
    HttpResponse,
    assert_valid_manifest_v2,
    extract_doc_anchors,
    extract_embedded_python,
    lint_repo_privacy,
    lint_text_privacy,
    load_embedded_python,
    validate_limitations_doc,
    validate_manifest_v2,
)


class CanonicalRegistriesTest(unittest.TestCase):
    def test_schema_profile_registry_has_20_canonical_profiles(self) -> None:
        self.assertEqual(len(SCHEMA_PROFILES), 20)
        self.assertEqual(len(SCHEMA_PROFILES_BY_HYPERSCALER["azure"]), 8)
        self.assertEqual(len(SCHEMA_PROFILES_BY_HYPERSCALER["gcp"]), 6)
        self.assertEqual(len(SCHEMA_PROFILES_BY_HYPERSCALER["aws"]), 6)
        combined = set().union(*SCHEMA_PROFILES_BY_HYPERSCALER.values())
        self.assertEqual(SCHEMA_PROFILES, combined)

    def test_limitation_registry_has_33_codes_and_34_anchors(self) -> None:
        self.assertEqual(len(LIMITATION_REGISTRY), 33)
        self.assertEqual(len(CROSS_HYPERSCALER_ANCHORS), 4)
        self.assertEqual(len(ALL_DOC_ANCHORS), 34)
        provider_anchors = {spec.doc_anchor for spec in LIMITATION_REGISTRY.values()}
        self.assertEqual(len(provider_anchors), 30)
        self.assertEqual(provider_anchors | set(CROSS_HYPERSCALER_ANCHORS), ALL_DOC_ANCHORS)

    def test_channel_partner_codes_are_critical(self) -> None:
        for code in (
            "AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY",
            "GCP_CHANNEL_PARTNER_RESELLER",
            "AWS_CHANNEL_PARTNER_PRO_FORMA",
        ):
            self.assertIn(code, LIMITATION_REGISTRY)
            self.assertEqual(LIMITATION_REGISTRY[code].severity, "critical")


class EmbeddedPythonLoaderTest(unittest.TestCase):
    def test_loads_embedded_python_and_invokes_main_without_running_main_guard(self) -> None:
        script_body = """#!/usr/bin/env bash
set -euo pipefail
python3 - "$@" <<'PYEOF'
# --- BEGIN EMBEDDED PYTHON ---
EXECUTED_AT_IMPORT = False

def main(argv, runtime=None):
    return {"argv": list(argv), "has_runtime": runtime is not None}

if __name__ == "__main__":
    EXECUTED_AT_IMPORT = True
    raise SystemExit(main([]))
# --- END EMBEDDED PYTHON ---
PYEOF
"""
        with tempfile.TemporaryDirectory() as tmpdir:
            script = Path(tmpdir) / "sample_collect.sh"
            script.write_text(script_body, encoding="utf-8")
            extracted = extract_embedded_python(script)
            self.assertIn("def main(argv, runtime=None):", extracted)
            self.assertNotIn("#!/usr/bin/env bash", extracted)

            mod = load_embedded_python(script)
            self.assertFalse(mod.EXECUTED_AT_IMPORT)
            self.assertEqual(mod.main(["--version"], object()), {"argv": ["--version"], "has_runtime": True})

    def test_raises_value_error_when_markers_missing_or_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            missing = Path(tmpdir) / "no_markers.sh"
            missing.write_text("#!/usr/bin/env bash\necho hi\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                extract_embedded_python(missing)

            reversed_markers = Path(tmpdir) / "reversed.sh"
            reversed_markers.write_text(
                "# --- END EMBEDDED PYTHON ---\n# --- BEGIN EMBEDDED PYTHON ---\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                extract_embedded_python(reversed_markers)


class FakeRuntimeTest(unittest.TestCase):
    def test_records_and_dispatches_cmd_and_http_calls(self) -> None:
        rt = FakeRuntime(
            cmd_handler=lambda cmd, **kw: CmdResult(0, stdout=" ".join(cmd)),
            http_handler=lambda method, url, **kw: HttpResponse(200, b'{"ok":true}', {"x-test": "1"}),
        )
        res = rt.run_cmd(["aws", "sts", "get-caller-identity"])
        self.assertEqual(res.returncode, 0)
        self.assertEqual(res.stdout, "aws sts get-caller-identity")
        self.assertEqual(len(rt.cmd_calls), 1)

        resp = rt.http_request("GET", "https://management.azure.com/subscriptions")
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.text, '{"ok":true}')
        self.assertEqual(resp.json(), {"ok": True})
        self.assertEqual(len(rt.http_calls), 1)

    def test_clock_sleep_prompt_tty_env_and_disk_free(self) -> None:
        rt = FakeRuntime(
            now_epoch=1700000000.0,
            tty=True,
            prompt_responses=["y", "2"],
            env={"AZURE_HTTP_USER_AGENT": "cloud-shell/1.0"},
            disk_free_bytes=512 * 1024 * 1024,
        )
        self.assertEqual(rt.now(), 1700000000.0)
        rt.sleep(30.5)
        self.assertEqual(rt.now(), 1700000030.5)
        self.assertEqual(rt.sleep_calls, [30.5])
        self.assertEqual(rt.utc_now().tzinfo.utcoffset(None).total_seconds(), 0)

        self.assertTrue(rt.is_tty())
        self.assertEqual(rt.prompt("Continue? "), "y")
        self.assertEqual(rt.prompt("Choice: "), "2")
        self.assertEqual(rt.prompts, ["Continue? ", "Choice: "])

        self.assertEqual(rt.getenv("AZURE_HTTP_USER_AGENT"), "cloud-shell/1.0")
        self.assertEqual(rt.getenv("MISSING", "fallback"), "fallback")
        self.assertEqual(rt.disk_free("/home/user"), 512 * 1024 * 1024)

    def test_secret_prompt_records_message_without_storing_secret(self) -> None:
        secret = "https://examplestorage.blob.core.windows.net/landing?sv=2020-10-02&sig=syntheticSecret1"
        rt = FakeRuntime(tty=True, secret_prompt_responses=[secret])
        value = rt.prompt_secret("Target SAS URL: ")
        self.assertEqual(value, secret)
        self.assertEqual(rt.secret_prompts, ["Target SAS URL: "])
        self.assertNotIn("syntheticSecret1", " ".join(rt.secret_prompts))
        with self.assertRaises(EOFError):
            rt.prompt_secret("Again: ")

    def test_stream_cmd_yields_binary_chunks_and_reports_exit_status(self) -> None:
        rt = FakeRuntime(
            stream_cmd_responses=[
                CmdStream([b"hello ", b"world"], returncode=0, stderr=""),
                CmdStream([b"partial"], returncode=1, stderr="stream interrupted"),
            ]
        )
        with rt.stream_cmd(["aws", "s3", "cp", "s3://bucket/key", "-"], chunk_size=6) as stream:
            chunks = list(stream)
        self.assertEqual(chunks, [b"hello ", b"world"])
        self.assertEqual(stream.returncode, 0)
        self.assertEqual(stream.stderr, "")
        self.assertEqual(len(rt.stream_cmd_calls), 1)
        self.assertEqual(rt.stream_cmd_calls[0].chunk_size, 6)

        with rt.stream_cmd(["gcloud", "storage", "cat", "gs://bucket/key"]) as err_stream:
            err_chunks = list(err_stream)
        self.assertEqual(err_chunks, [b"partial"])
        self.assertEqual(err_stream.returncode, 1)
        self.assertEqual(err_stream.stderr, "stream interrupted")

    def test_stream_cmd_dispatches_handler_and_read_stdin(self) -> None:
        rt = FakeRuntime(
            stream_cmd_handler=lambda cmd, **kw: CmdStream(
                [b"abc", b"def"], returncode=0, stderr=""
            ),
            stdin_text="https://examplestorage.blob.core.windows.net/landing?sig=syntheticStdin\n",
        )
        with rt.stream_cmd(["az", "storage", "blob", "download"]) as stream:
            self.assertEqual(b"".join(stream), b"abcdef")
        self.assertEqual(stream.returncode, 0)
        self.assertIn("syntheticStdin", rt.read_stdin())


def _sample_valid_manifest():
    return {
        "schema_version": "2.0",
        "status": "partial",
        "customer_id": "acme-example",
        "hyperscaler": "azure",
        "tool": {
            "name": "azure_collect.sh",
            "version": "2.0.0",
            "run_id": "20260101T000000Z-example",
            "mode": "storage",
            "dry_run": False,
            "started_at": "2026-01-01T00:00:00Z",
            "completed_at": "2026-01-01T00:10:00Z",
        },
        "scope": {
            "contract_topology": "mca_direct",
            "is_channel_partner": False,
            "commercial_pricing_valid": True,
            "currency_codes": ["USD"],
            "billing_account_id": "00000000-0000-0000-0000-000000000000",
        },
        "requested_window": {
            "start_month": "2023-01",
            "end_month": "2025-12",
            "months": 36,
            "include_current_month": False,
        },
        "actual_coverage": {
            "usage_start_month": "2024-01",
            "usage_end_month": "2025-12",
            "covered_months": ["2024-01", "2025-12"],
            "missing_months": ["2023-01"],
        },
        "datasets": [
            {
                "name": "usage_actual",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "azure.export.actual_cost.2021_10_01",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2024-01", "end_month": "2025-12"},
                "row_count": 1000,
                "total_bytes": 4096,
                "file_count": 1,
                "files": [
                    {
                        "path": "datasets/usage_actual/2024-01/part-0000.parquet",
                        "period": "2024-01",
                        "bytes": 4096,
                        "row_count": 1000,
                        "checksum": {
                            "algorithm": "content_md5",
                            "value": "1B2M2Y8AsgTpgAmY7PhCfg==",
                        },
                    }
                ],
            }
        ],
        "control_totals": None,
        "limitations": [
            {
                "code": "AZURE_MCA_PRICESHEET_13M_LIMIT",
                "severity": "info",
                "dataset": "price_sheet",
                "message": "MCA price sheets are limited to the most recent 13 months.",
                "doc_anchor": "azure-mca-pricesheet-13m-limit",
            }
        ],
        "coverage_gaps": [
            {
                "dataset": "usage_actual",
                "missing_months": ["2023-01"],
                "reason_code": "AZURE_PRE_INCEPTION_EMPTY_MONTHS",
                "backfillable": False,
                "remediation": "Subscription had no spend before 2024-01.",
            }
        ],
        "reconciliation_hints": {
            "invoice_tie_dataset": "usage_actual",
            "invoice_tie_formula": "SUM(CostInBillingCurrency)",
            "anti_double_count_rules": ["Never sum usage_actual and usage_amortized."],
            "notes": [],
        },
        "handoff": {
            "destination_uri": "https://examplestorage.blob.core.windows.net/billing/run-1",
            "artifacts": ["manifest.json", "handoff.txt"],
            "cleanup_not_performed": True,
        },
    }


class ManifestV2ValidatorTest(unittest.TestCase):
    def test_valid_manifest_passes(self) -> None:
        manifest = _sample_valid_manifest()
        self.assertEqual(validate_manifest_v2(manifest), [])
        assert_valid_manifest_v2(manifest)

    def test_rejects_bad_schema_profile_cross_hyperscaler_and_limitation_mismatch(self) -> None:
        manifest = copy.deepcopy(_sample_valid_manifest())
        manifest["datasets"][0]["schema_profile"] = "gcp.billing.detailed.v2"
        manifest["limitations"][0]["severity"] = "critical"
        manifest["limitations"][0]["doc_anchor"] = "#azure-mca-pricesheet-13m-limit"
        manifest["scope"]["is_channel_partner"] = True
        manifest["scope"]["commercial_pricing_valid"] = True
        manifest["handoff"]["cleanup_not_performed"] = False
        manifest["datasets"][0]["file_count"] = 2

        errors = validate_manifest_v2(manifest)
        joined = "\n".join(errors)
        self.assertIn("schema_profile", joined)
        self.assertIn("severity", joined)
        self.assertIn("doc_anchor", joined)
        self.assertIn("commercial_pricing_valid", joined)
        self.assertIn("cleanup_not_performed", joined)
        self.assertIn("file_count", joined)

    def test_rejects_null_and_ill_formed_file_periods(self) -> None:
        for bad_period in (None, "", "unbilled", "2025-13", "202501", "2025-00"):
            manifest = copy.deepcopy(_sample_valid_manifest())
            manifest["datasets"][0]["files"][0]["period"] = bad_period
            errors = validate_manifest_v2(manifest)
            self.assertTrue(
                any("files[0].period" in e for e in errors),
                f"Expected files[0].period validation error for {bad_period!r}, got {errors}",
            )

    def test_rejects_absolute_traversal_and_non_dataset_prefixed_file_paths(self) -> None:
        bad_paths = (
            "/datasets/usage_actual/2024-01/part-0000.parquet",
            "../outside.parquet",
            "datasets/usage_actual/../other/part-0000.parquet",
            "prefix/run-1/datasets/usage_actual/2024-01/part-0000.parquet",
            "datasets/wrong_dataset/2024-01/part-0000.parquet",
            "datasets/usage_actual/",
            "datasets\\usage_actual\\2024-01\\part-0000.parquet",
        )
        for bad_path in bad_paths:
            with self.subTest(path=bad_path):
                manifest = copy.deepcopy(_sample_valid_manifest())
                manifest["datasets"][0]["files"][0]["path"] = bad_path
                errors = validate_manifest_v2(manifest)
                self.assertTrue(
                    any("files[0].path" in e for e in errors),
                    f"Expected files[0].path validation error for {bad_path!r}, got {errors}",
                )


class PrivacyLintTest(unittest.TestCase):
    def test_allows_synthetic_placeholders(self) -> None:
        clean_text = "\n".join(
            [
                "subscription_id = 00000000-0000-0000-0000-000000000000",
                "tenant_id = 11111111-1111-1111-1111-111111111111",
                "arn:aws:iam::123456789012:role/example-role",
                "billing_account = 012345-6789AB-CDEF01",
                "contact: security@intellibold.com or user@example.com",
            ]
        )
        self.assertEqual(lint_text_privacy(clean_text, source="clean.txt"), [])

    def test_catches_real_looking_identifiers_and_secrets(self) -> None:
        # Constructed via concatenation so this test file itself stays privacy-clean.
        dirty_samples = [
            "AKIA" + "Z9X8C7V6B5N4M3K2",
            "-----BEGIN " + "PRIVATE KEY-----",
            "ghp_" + "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789",
            "sub = " + "7f4c9a12" + "-8b3d-4e2f-9a10-6c5d4e3f2a1b",
            "arn:aws:iam::" + "482910374651" + ":root",
            "billing = " + "01F9C2" + "-84B7E1-9A3D50",
            "admin@" + "contoso-real-customer.io",
        ]
        for sample in dirty_samples:
            findings = lint_text_privacy(sample, source="dirty.txt")
            self.assertTrue(findings, f"Expected privacy finding for {sample!r}")

    def test_lint_repo_privacy_scans_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "ok.md").write_text("arn:aws:iam::123456789012:role/readonly\n", encoding="utf-8")
            self.assertEqual(lint_repo_privacy(root), [])
            (root / "bad.md").write_text("arn:aws:iam::" + "482910374651" + ":root\n", encoding="utf-8")
            self.assertEqual(len(lint_repo_privacy(root)), 1)


class LimitationsValidatorTest(unittest.TestCase):
    def test_extracts_explicit_html_anchors_preserving_duplicates(self) -> None:
        md = '<a id="cloud-shell-limits"></a>\n<a id="cloud-shell-limits"></a>\n<a id="aws-cur-backfill"></a>\n'
        self.assertEqual(
            extract_doc_anchors(md),
            ["cloud-shell-limits", "cloud-shell-limits", "aws-cur-backfill"],
        )

    def test_rejects_missing_anchors_missing_spdx_and_internal_terms(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            doc = Path(tmpdir) / "LIMITATIONS.md"
            doc.write_text(
                '# Limitations\n<a id="cloud-shell-limits"></a>\nMentions OneLake internally.\n',
                encoding="utf-8",
            )
            errors = validate_limitations_doc(doc)
            joined = "\n".join(errors)
            self.assertIn("SPDX-License-Identifier: Apache-2.0", joined)
            self.assertIn("missing", joined.lower())
            self.assertIn("OneLake", joined)


if __name__ == "__main__":
    unittest.main()
