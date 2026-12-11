# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Seam tests for upgraded 3-option collector handoff.txt across AWS, Azure, and GCP."""

import json
import re
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, Tuple

from tests.azure_fakes import (
    CONTAINER_NAME as AZURE_CONTAINER,
    DEST_URI as AZURE_DEST_URI,
    SA_NAME as AZURE_SA_NAME,
    FakeAzureBackend,
    run_azure_main,
)
from tests.harness import FakeRuntime, HttpResponse, assert_valid_manifest_v2, load_embedded_python
from tests.test_aws_collector import (
    FIXED_NOW_EPOCH as AWS_FIXED_NOW_EPOCH,
    FakeAwsEnvironment,
    _add_cur2_period,
    _invoke_main as _invoke_aws_main,
    _make_cur2_export,
)
from tests.test_gcp_collector import (
    GCP_SCRIPT,
    SYNTH_BUCKET as GCP_SYNTH_BUCKET,
    FakeGcpWorld,
    _invoke as _invoke_gcp_main,
)

_CLI_RAW_SIG_RE = re.compile(r"https?://\S+[?&]sig=", re.IGNORECASE)


def _assert_common_handoff_contract(
    tc: unittest.TestCase,
    handoff_text: str,
    *,
    dest_run_uri: str,
) -> None:
    """Shared contract assertions for the uniform 3-option handoff.txt across all collectors."""
    tc.assertIn("Option 1 — Customer-Initiated Push", handoff_text)
    tc.assertIn("Option 2 — Intellibold-Initiated Pull (Zero Static Keys)", handoff_text)
    tc.assertIn("Option 3 — Optional Manual Source Cleanup", handoff_text)

    # Option 1 references the real shipped customer push script & safe SAS flags
    tc.assertIn("scripts/ico_push.sh", handoff_text)
    tc.assertIn(f'--source "{dest_run_uri}"', handoff_text)
    tc.assertIn("--target-sas-file", handoff_text)
    tc.assertIn("ICO_TARGET_SAS_URL", handoff_text)
    # Never suggest passing a raw ?sig= SAS URL on a CLI argument
    tc.assertIsNone(
        _CLI_RAW_SIG_RE.search(handoff_text),
        "handoff.txt must never show a raw https://...?sig= URL on a CLI command",
    )

    # Option 3 preserves zero automatic deletion
    tc.assertIn("cleanup_not_performed: true", handoff_text)


class AwsHandoffTest(unittest.TestCase):
    """Step 5 handoff.txt upgrades for scripts/aws_collect.sh (storage and direct modes)."""

    def test_storage_mode_emits_three_option_handoff_with_iam_role_external_id_and_revocation(
        self,
    ) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[
                {
                    "name": "ico-cur2-00001.snappy.parquet",
                    "size": 2048,
                    "etag": "etag-mar",
                    "sha256": "marFullSha256==",
                }
            ],
        )
        env = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_objects)
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=AWS_FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_aws_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-aws-handoff-01",
                "--months",
                "1",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)

        dest_run_uri = "s3://example-dest/staging/run-aws-handoff-01"
        manifest = json.loads(
            env.s3_objects[("example-dest", "staging/run-aws-handoff-01/manifest.json")]["body"].decode(
                "utf-8"
            )
        )
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["handoff"]["destination_uri"], dest_run_uri)
        self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
        self.assertIn("handoff.txt", manifest["handoff"]["artifacts"])

        handoff_text = env.s3_objects[("example-dest", "staging/run-aws-handoff-01/handoff.txt")][
            "body"
        ].decode("utf-8")
        _assert_common_handoff_contract(self, handoff_text, dest_run_uri=dest_run_uri)

        # Option 2: AWS cross-account IAM Role + ExternalId + prefix-scoped S3 policy + revocation
        self.assertIn("sts:ExternalId", handoff_text)
        self.assertIn("sts:AssumeRole", handoff_text)
        self.assertIn("<INTELLIBOLD_AWS_ACCOUNT_ID>", handoff_text)
        self.assertIn("arn:aws:s3:::example-dest/staging/run-aws-handoff-01/*", handoff_text)
        self.assertIn("aws iam create-role", handoff_text)
        self.assertIn("aws iam put-role-policy", handoff_text)
        self.assertIn("aws iam delete-role-policy", handoff_text)
        self.assertIn("aws iam delete-role", handoff_text)
        self.assertIn("NEVER create or share static IAM", handoff_text)
        # Heredoc terminators must be at column 0 for copy-paste validity
        self.assertIn("\nEOF\n", handoff_text)
        self.assertEqual(handoff_text.count("\nEOF\n"), 2)
        self.assertNotIn("\n  EOF", handoff_text)

        # Option 3: Manual S3 cleanup
        self.assertIn(f'aws s3 rm --recursive "{dest_run_uri}"', handoff_text)

        # Collector itself must never have executed any IAM mutations
        for call in rt.cmd_calls:
            self.assertNotIn("iam", call.cmd, f"Collector must never invoke AWS IAM: {call.cmd}")

    def test_direct_mode_emits_three_option_handoff_for_local_directory(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "small.snappy.parquet", "size": 1024, "body": b"PAR1smalldata"}],
        )
        env = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_objects)
        with tempfile.TemporaryDirectory() as tmpdir:
            rt = FakeRuntime(
                cmd_handler=env.handle,
                now_epoch=AWS_FIXED_NOW_EPOCH,
                disk_free_bytes=1024 * 1024 * 1024,
            )
            rc, _out, err, _ = _invoke_aws_main(
                [
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--mode",
                    "direct",
                    "--out",
                    tmpdir,
                    "--run-id",
                    "run-aws-direct-01",
                    "--months",
                    "1",
                ],
                rt,
            )
            self.assertEqual(rc, 0, err)

            manifest = json.loads((Path(tmpdir) / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
            dest_run_uri = manifest["handoff"]["destination_uri"]

            handoff_text = (Path(tmpdir) / "handoff.txt").read_text(encoding="utf-8")
            _assert_common_handoff_contract(self, handoff_text, dest_run_uri=dest_run_uri)
            self.assertIn("sts:ExternalId", handoff_text)
            self.assertIn("aws iam delete-role", handoff_text)
            self.assertIn(f'rm -rf "{dest_run_uri}"', handoff_text)


class AzureHandoffTest(unittest.TestCase):
    """Step 5 handoff.txt upgrades for scripts/azure_collect.sh (storage and direct modes)."""

    def test_storage_mode_emits_three_option_handoff_with_user_delegation_sas_and_revocation(
        self,
    ) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        run_id = "run-az-handoff-01"
        rc, _out, err = run_azure_main(
            [
                "--dest",
                f"{AZURE_DEST_URI}/staging",
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)

        dest_run_uri = f"{AZURE_DEST_URI}/staging/{run_id}"
        manifest = json.loads(backend.blobs[f"staging/{run_id}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["handoff"]["destination_uri"], dest_run_uri)
        self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
        self.assertIn("handoff.txt", manifest["handoff"]["artifacts"])

        handoff_text = backend.blobs[f"staging/{run_id}/handoff.txt"].decode("utf-8")
        _assert_common_handoff_contract(self, handoff_text, dest_run_uri=dest_run_uri)

        # Option 2: Azure User Delegation SAS rl + revoke-delegation-keys + ABAC note + no static keys
        self.assertIn("az storage container generate-sas", handoff_text)
        self.assertIn("--permissions rl", handoff_text)
        self.assertIn("--https-only", handoff_text)
        self.assertIn("--auth-mode login", handoff_text)
        self.assertIn("--as-user", handoff_text)
        self.assertIn("az storage account revoke-delegation-keys", handoff_text)
        self.assertIn(f"--name {AZURE_SA_NAME}", handoff_text)
        self.assertIn("Storage Blob Data Reader", handoff_text)
        self.assertIn("ABAC", handoff_text)
        self.assertIn("NEVER share Storage Account shared keys", handoff_text)

        # Option 3: Manual Azure Blob cleanup
        self.assertIn(
            f'az storage blob delete-batch --account-name {AZURE_SA_NAME} --source {AZURE_CONTAINER} '
            f'--pattern "staging/{run_id}/*" --auth-mode login',
            handoff_text,
        )

        # Collector itself must never have executed any SAS or RBAC mutations
        for call in rt.cmd_calls:
            cmd_str = " ".join(call.cmd)
            self.assertNotIn("generate-sas", call.cmd, f"Collector must never generate SAS: {call.cmd}")
            self.assertNotIn(
                "revoke-delegation-keys",
                call.cmd,
                f"Collector must never revoke delegation keys: {call.cmd}",
            )
            self.assertNotIn(
                "role assignment create",
                cmd_str,
                f"Collector must never create RBAC role assignments: {call.cmd}",
            )

    def test_direct_mode_emits_three_option_handoff_for_local_directory(self) -> None:
        csv_body = b"Date,CostInBillingCurrency,MeterCategory\n2026-11-01,10.50,Compute\n"

        def http_handler(
            method: str, url: str, headers: Any = None, body: Any = None, timeout: Any = None
        ) -> HttpResponse:
            if method == "POST" and "/generateCostDetailsReport" in url:
                return HttpResponse(
                    202,
                    b"",
                    headers={"Location": "https://management.azure.com/operations/op-1", "Retry-After": "1"},
                )
            if method == "GET" and "/operations/op-" in url:
                return HttpResponse(
                    200,
                    json.dumps(
                        {
                            "status": "Completed",
                            "manifest": {
                                "blobs": [{"blobLink": "https://downloads.example.com/cost-part-0.csv"}]
                            },
                        }
                    ).encode("utf-8"),
                )
            if method == "GET" and url == "https://downloads.example.com/cost-part-0.csv":
                return HttpResponse(200, csv_body)
            return HttpResponse(404, b'{"error":"not found"}')

        backend = FakeAzureBackend(direct_http_handler=http_handler)
        rt = backend.make_runtime()
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "az-direct-run"
            rc, _out, err = run_azure_main(
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--out",
                    str(out_dir),
                    "--run-id",
                    "run-az-direct-01",
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                ],
                rt,
            )
            self.assertEqual(rc, 0, err)

            manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
            dest_run_uri = manifest["handoff"]["destination_uri"]

            handoff_text = (out_dir / "handoff.txt").read_text(encoding="utf-8")
            _assert_common_handoff_contract(self, handoff_text, dest_run_uri=dest_run_uri)
            self.assertIn("revoke-delegation-keys", handoff_text)
            self.assertIn(f'rm -rf "{dest_run_uri}"', handoff_text)

            for call in rt.cmd_calls:
                cmd_str = " ".join(call.cmd)
                self.assertNotIn("generate-sas", call.cmd)
                self.assertNotIn("revoke-delegation-keys", call.cmd)
                self.assertNotIn("role assignment create", cmd_str)


class GcpHandoffTest(unittest.TestCase):
    """Step 5 handoff.txt upgrades for scripts/gcp_collect.sh (storage and direct modes)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_storage_mode_emits_three_option_handoff_with_cel_object_viewer_and_revocation(
        self,
    ) -> None:
        world = FakeGcpWorld()
        run_id = "run-gcp-handoff-01"
        rc, _out, err = _invoke_gcp_main(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "1",
                "--pricing-months",
                "none",
                "--skip-compute-commitments",
                "--run-id",
                run_id,
                "--dest",
                f"gs://{GCP_SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)

        dest_run_uri = f"gs://{GCP_SYNTH_BUCKET}/ico-export/{run_id}"
        manifest = json.loads(world.gcs_objects[f"{dest_run_uri}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["handoff"]["destination_uri"], dest_run_uri)
        self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
        self.assertIn("handoff.txt", manifest["handoff"]["artifacts"])

        handoff_text = world.gcs_objects[f"{dest_run_uri}/handoff.txt"].decode("utf-8")
        _assert_common_handoff_contract(self, handoff_text, dest_run_uri=dest_run_uri)

        # Option 1: GCP optional keyless signing SA flag
        self.assertIn('--gcs-sign-sa "<GCS_SIGNING_SA>"', handoff_text)

        # Option 2: CEL prefix-conditioned roles/storage.objectViewer + revocation + no JSON keys
        self.assertIn("gcloud storage buckets add-iam-policy-binding", handoff_text)
        self.assertIn("gcloud storage buckets remove-iam-policy-binding", handoff_text)
        self.assertIn("serviceAccount:<INTELLIBOLD_PULL_SA>", handoff_text)
        self.assertIn("roles/storage.objectViewer", handoff_text)
        self.assertIn(
            f'resource.name.startsWith("projects/_/buckets/{GCP_SYNTH_BUCKET}/objects/ico-export/{run_id}/")',
            handoff_text,
        )
        self.assertIn("NEVER create or export GCP service account JSON key files", handoff_text)

        # Option 3: Manual GCS cleanup
        self.assertIn(f'gcloud storage rm -r "{dest_run_uri}"', handoff_text)

        # Collector itself must never have executed any IAM mutations
        for call in world.runtime.cmd_calls:
            self.assertNotIn("add-iam-policy-binding", call.cmd)
            self.assertNotIn("remove-iam-policy-binding", call.cmd)

    def test_direct_mode_emits_three_option_handoff_for_local_directory(self) -> None:
        world = FakeGcpWorld()
        with tempfile.TemporaryDirectory() as tmpdir:
            rc, _out, err = _invoke_gcp_main(
                self.mod,
                [
                    "--mode",
                    "direct",
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--pricing-months",
                    "none",
                    "--skip-compute-commitments",
                    "--months",
                    "1",
                    "--run-id",
                    "run-gcp-direct-01",
                    "--out",
                    tmpdir,
                ],
                world.runtime,
            )
            self.assertEqual(rc, 0, err)

            manifest = json.loads((Path(tmpdir) / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
            dest_run_uri = manifest["handoff"]["destination_uri"]

            handoff_text = (Path(tmpdir) / "handoff.txt").read_text(encoding="utf-8")
            _assert_common_handoff_contract(self, handoff_text, dest_run_uri=dest_run_uri)
            self.assertIn('gcloud storage buckets remove-iam-policy-binding "gs://<YOUR-BUCKET>"', handoff_text)
            self.assertIn('--member="serviceAccount:<INTELLIBOLD_PULL_SA>"', handoff_text)
            self.assertIn('--role="roles/storage.objectViewer"', handoff_text)
            self.assertIn(
                'resource.name.startsWith("projects/_/buckets/<YOUR-BUCKET>/objects/ico-handoff/run-gcp-direct-01/")',
                handoff_text,
            )
            self.assertIn(f'rm -rf "{dest_run_uri}"', handoff_text)


if __name__ == "__main__":
    unittest.main()
