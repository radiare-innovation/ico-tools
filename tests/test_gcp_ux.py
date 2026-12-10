# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for GCP collector CLI UX, scope guidance, progress rendering, and checkpointing."""

import json
import tempfile
import unittest
from pathlib import Path

from tests.harness import assert_valid_manifest_v2, load_embedded_python
from tests.test_gcp_collector import (
    GCP_SCRIPT,
    SYNTH_BA,
    SYNTH_BUCKET,
    SYNTH_PROJECT,
    FakeGcpWorld,
    _default_detailed_schema,
    _invoke,
)

SECOND_BA = "AAAAAA-BBBBBB-CCCCCC"
SECOND_BA_US = "AAAAAA_BBBBBB_CCCCCC"


def _add_second_billing_account(world: FakeGcpWorld) -> None:
    world.billing_accounts.append(
        {
            "name": f"billingAccounts/{SECOND_BA}",
            "open": True,
            "currencyCode": "EUR",
        }
    )
    world.dataset_pages[0].append(
        {
            "datasetReference": {"projectId": SYNTH_PROJECT, "datasetId": "billing_secondary"},
            "location": "US",
        }
    )
    world.table_pages["billing_secondary"] = [
        [
            {
                "tableReference": {
                    "projectId": SYNTH_PROJECT,
                    "datasetId": "billing_secondary",
                    "tableId": f"gcp_billing_export_resource_v1_{SECOND_BA_US}",
                }
            }
        ]
    ]
    world.dataset_meta["billing_secondary"] = {
        "id": f"{SYNTH_PROJECT}:billing_secondary",
        "location": "US",
        "type": "DEFAULT",
    }
    world.table_meta[f"billing_secondary.gcp_billing_export_resource_v1_{SECOND_BA_US}"] = {
        "schema": {"fields": _default_detailed_schema()},
        "numRows": "50",
        "numBytes": "4096",
    }


class GcpUnifiedStepFlowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_unified_five_step_headers_run_plan_byo_folded_into_step2_and_prompt_order(self) -> None:
        world = FakeGcpWorld(tty=True, prompt_responses=["yes", "yes"])
        run_id = "run-gcp-steps"
        rc, out, err = _invoke(
            self.mod,
            [
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
                "--months",
                "1",
                "--pricing-months",
                "none",
                "--run-id",
                run_id,
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("Run Plan:", out)
        headers = [
            "[1/5] Discovery & Scope",
            "[2/5] Pre-flight & Permissions",
            "[3/5] Billing & Usage Extraction",
            "[4/5] Commitments & Pricing Supplements",
            "[5/5] Manifest & Handoff Package",
        ]
        positions = []
        for h in headers:
            idx = out.find(h)
            self.assertGreaterEqual(idx, 0, f"Missing unified header {h!r} in stdout:\n{out}")
            positions.append(idx)
        self.assertEqual(positions, sorted(positions))
        self.assertLess(out.find("Run Plan:"), positions[0])

        # BYO GCS validation MUST be folded into [2/5] (after [2/5], before [3/5])
        gcs_pos = out.find("Validating BYO GCS")
        self.assertGreater(gcs_pos, positions[1], "BYO GCS validation must happen inside [2/5]")
        self.assertLess(gcs_pos, positions[2])

        # Disclaimer + ACL review must occur after [2/5] and before [3/5]
        disc_pos = out.find("Intellibold Tecnologia")
        req_pos = out.find("Required permissions (least-privilege baseline")
        acl_pos = out.find("IAM roles for ")
        self.assertGreater(disc_pos, positions[1])
        self.assertLess(disc_pos, positions[2])
        self.assertGreater(req_pos, disc_pos, "Required permissions must be shown during ACL review")
        self.assertLess(req_pos, acl_pos, "Required permissions must appear before existing IAM roles for comparison")
        self.assertLess(acl_pos, positions[2])
        acl_block = out[req_pos : positions[2]]
        self.assertIn("roles/bigquery.jobUser", acl_block)
        self.assertIn("roles/bigquery.dataViewer", acl_block)
        self.assertIn("roles/storage.objectAdmin", acl_block)
        self.assertIn("direct project-level user: bindings", acl_block)

    def test_direct_mode_acl_review_shows_read_only_required_permissions(self) -> None:
        world = FakeGcpWorld(tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            rc, out, err = _invoke(
                self.mod,
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--pricing-months",
                    "none",
                    "--out",
                    tmpdir,
                    "--non-interactive",
                    "--skip-disclaimer",
                ],
                world.runtime,
            )
        self.assertEqual(rc, 0, err)
        req_pos = out.find("Required permissions (least-privilege baseline")
        self.assertGreaterEqual(req_pos, 0)
        req_block = out[req_pos : out.index("IAM roles for ")]
        self.assertIn("roles/bigquery.jobUser", req_block)
        self.assertIn("roles/bigquery.dataViewer", req_block)
        self.assertNotIn("roles/storage.objectAdmin", req_block)


class GcpScopeGuidanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_interactive_multi_billing_account_prompt_explains_isolation_extra_tables_and_warns(self) -> None:
        world = FakeGcpWorld(tty=True, prompt_responses=["1", "no"])
        _add_second_billing_account(world)
        rc, out, _ = _invoke(
            self.mod,
            [
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
                "--months",
                "1",
                "--skip-acl-review",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 1)  # declined disclaimer
        self.assertIn("[recommended]", out)
        self.assertIn("--extra-tables", out)
        self.assertIn("separate run", out.lower())
        self.assertIn("WARN", out)
        self.assertIn(SECOND_BA, out)

    def test_non_interactive_dry_run_warns_when_additional_billing_accounts_exist(self) -> None:
        world = FakeGcpWorld(tty=False)
        _add_second_billing_account(world)
        rc, out, err = _invoke(
            self.mod,
            [
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
                "--months",
                "1",
                "--dry-run",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("WARN", out)
        self.assertIn(SECOND_BA, out)


class GcpProgressAndCheckpointingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_tty_vs_nontty_progress_and_cud_skipped_counts(self) -> None:
        # TTY run
        world_tty = FakeGcpWorld(tty=True, prompt_responses=["yes"])
        run_id = "run-gcp-tty"
        rc1, out1, err1 = _invoke(
            self.mod,
            [
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
                "--months",
                "2",
                "--pricing-months",
                "none",
                "--run-id",
                run_id,
                "--skip-acl-review",
            ],
            world_tty.runtime,
        )
        self.assertEqual(rc1, 0, err1)
        self.assertIn("\r\033[K", out1)
        self.assertRegex(out1, r"\[\d+/\d+\]")
        self.assertIn("SAFE TO DISCONNECT", out1)
        self.assertIn(f"bash scripts/gcp_collect.sh --resume gs://{SYNTH_BUCKET}/ico-export/{run_id}", out1)
        self.assertRegex(out1, r"\b\d+(?:\.\d+)?\s+(?:B|KiB|MiB|GiB)\b")
        export_log = world_tty.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/{run_id}/export.log"].decode("utf-8")
        self.assertNotIn("\r", export_log)
        self.assertNotIn("\033[", export_log)
        self.assertIn("2025-12", export_log)

        # Non-TTY run with pre-seeded cud_analysis checkpoint so SKIP cud_analysis shows in [k/N] counts
        world_nt = FakeGcpWorld(tty=False)
        # Ensure both 2025-11 and 2025-12 have CUD candidate rows so cud_analysis has 2 months (1 skipped + 1 exported)
        world_nt.probe_rows[1]["cud_credit_rows"] = "4"
        run_id2 = "run-gcp-nontty"
        cp_uri = f"gs://{SYNTH_BUCKET}/ico-export/{run_id2}/checkpoint.json"
        world_nt.gcs_objects[cp_uri] = json.dumps(
            {
                "run_id": run_id2,
                "billing_account_id": SYNTH_BA,
                "active_table": f"{SYNTH_PROJECT}.billing_export.gcp_billing_export_resource_v1_{SYNTH_BA.replace('-', '_')}",
                "completed": {
                    "cud_analysis": {
                        "2025-11": {
                            "status": "completed",
                            "rows": 8,
                            "bytes": 2048,
                            "files": [
                                {
                                    "path": "datasets/cud_analysis/period=2025-11/part-000000000000.parquet",
                                    "period": "2025-11",
                                    "bytes": 2048,
                                    "row_count": 8,
                                    "checksum": {"algorithm": "crc32c", "value": "AAAAAA=="},
                                }
                            ],
                        }
                    }
                },
            }
        ).encode("utf-8")
        rc2, out2, err2 = _invoke(
            self.mod,
            [
                "--resume",
                f"gs://{SYNTH_BUCKET}/ico-export/{run_id2}",
                "--months",
                "2",
                "--pricing-months",
                "none",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            world_nt.runtime,
        )
        self.assertEqual(rc2, 0, err2)
        self.assertNotIn("\r", out2)
        self.assertNotIn("\033[", out2)
        self.assertRegex(out2, r"\[\d{2}:\d{2}:\d{2}\].*\[\d+/\d+\]")
        self.assertIn("Resume summary:", out2)
        # Skipped checkpointed cud_analysis month appears in progress output with SKIP and [k/N]
        self.assertRegex(out2, r"\[1/2\]\s+\[SKIP\]\s+cud_analysis\s+\[2025-11\]")

    def test_single_flag_resume_round_trip_and_cli_override(self) -> None:
        world = FakeGcpWorld(tty=False)
        run_id = "run-gcp-1flag"
        # Fail 2025-12 export on run 1 so 2025-11 completes and 2025-12 stays uncheckpointed
        orig_cmd = world.runtime._cmd_handler  # type: ignore[attr-defined]
        fail_state = {"fail_dec": True}

        def flaky_cmd(cmd, **kwargs):
            if fail_state["fail_dec"] and any("period=2025-12" in str(x) for x in cmd):
                from tests.harness import CmdResult
                return CmdResult(returncode=1, stdout="", stderr="Transient BigQuery error")
            return orig_cmd(cmd, **kwargs)

        world.runtime._cmd_handler = flaky_cmd  # type: ignore[attr-defined]
        rc1, _, err1 = _invoke(
            self.mod,
            [
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
                "--start-month",
                "2025-11",
                "--end-month",
                "2025-12",
                "--customer-id",
                "acme-gcp",
                "--pricing-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            world.runtime,
        )
        self.assertEqual(rc1, 0, err1)
        cp = json.loads(world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/{run_id}/checkpoint.json"].decode("utf-8"))
        self.assertIn("config", cp)
        self.assertEqual(cp["config"]["start_month"], "2025-11")
        self.assertEqual(cp["config"]["end_month"], "2025-12")
        self.assertEqual(cp["config"]["customer_id"], "acme-gcp")
        self.assertEqual(cp["config"]["pricing_months"], "none")
        self.assertEqual(cp["config"]["billing_account"], SYNTH_BA)

        # Resume with ONLY --resume (+ unattended flags), no window/customer/pricing flags
        fail_state["fail_dec"] = False
        world.export_sqls.clear()
        rc2, out2, err2 = _invoke(
            self.mod,
            [
                "--resume",
                f"gs://{SYNTH_BUCKET}/ico-export/{run_id}",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            world.runtime,
        )
        self.assertEqual(rc2, 0, err2)
        self.assertIn("Resume summary:", out2)
        self.assertIn("verified (skipping)", out2)
        m2 = json.loads(world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/{run_id}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["customer_id"], "acme-gcp")
        self.assertEqual(m2["requested_window"]["start_month"], "2025-11")
        self.assertEqual(m2["requested_window"]["end_month"], "2025-12")
        # 2025-11 was NOT re-exported
        self.assertFalse(any("period=2025-11" in sql for sql in world.export_sqls))
        self.assertTrue(any("period=2025-12" in sql for sql in world.export_sqls))

        # CLI flag override on resume
        rc3, _, err3 = _invoke(
            self.mod,
            [
                "--resume",
                f"gs://{SYNTH_BUCKET}/ico-export/{run_id}",
                "--customer-id",
                "override-gcp",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            world.runtime,
        )
        self.assertEqual(rc3, 0, err3)
        m3 = json.loads(world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/{run_id}/manifest.json"].decode("utf-8"))
        self.assertEqual(m3["customer_id"], "override-gcp")
        self.assertEqual(m3["requested_window"]["start_month"], "2025-11")

    def test_direct_mode_omits_checkpoint_json_and_handoff_artifact(self) -> None:
        world = FakeGcpWorld(tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "gcp_direct"
            rc, out, err = _invoke(
                self.mod,
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--pricing-months",
                    "none",
                    "--out",
                    str(out_dir),
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                ],
                world.runtime,
            )
            self.assertEqual(rc, 0, err)
            self.assertFalse((out_dir / "checkpoint.json").exists())
            manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertNotIn("checkpoint.json", manifest["handoff"]["artifacts"])
            self.assertIn("single-pass", out.lower())

    def test_keyboard_interrupt_storage_and_direct_exit_130_without_traceback(self) -> None:
        # Storage mode interrupt
        world_s = FakeGcpWorld(tty=False)
        orig_s = world_s.runtime._cmd_handler  # type: ignore[attr-defined]
        run_id = "run-gcp-sigint"

        def sigint_export(cmd, **kwargs):
            if "--dry_run" not in cmd and any("EXPORT DATA" in str(x) for x in cmd):
                raise KeyboardInterrupt()
            return orig_s(cmd, **kwargs)

        world_s.runtime._cmd_handler = sigint_export  # type: ignore[attr-defined]
        rc_s, out_s, err_s = _invoke(
            self.mod,
            [
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
                "--months",
                "1",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            world_s.runtime,
        )
        self.assertEqual(rc_s, 130)
        comb_s = out_s + err_s
        self.assertNotIn("Traceback", comb_s)
        self.assertIn(f"--resume gs://{SYNTH_BUCKET}/ico-export/{run_id}", comb_s)

        # Direct mode interrupt
        world_d = FakeGcpWorld(tty=False)
        orig_d = world_d.runtime._cmd_handler  # type: ignore[attr-defined]

        def sigint_direct(cmd, **kwargs):
            if "--format=csv" in cmd:
                raise KeyboardInterrupt()
            return orig_d(cmd, **kwargs)

        world_d.runtime._cmd_handler = sigint_direct  # type: ignore[attr-defined]
        with tempfile.TemporaryDirectory() as tmpdir:
            rc_d, out_d, err_d = _invoke(
                self.mod,
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--out",
                    tmpdir,
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                ],
                world_d.runtime,
            )
        self.assertEqual(rc_d, 130)
        comb_d = out_d + err_d
        self.assertNotIn("Traceback", comb_d)
        self.assertIn("single-pass", comb_d.lower())
        self.assertNotIn("--resume ", comb_d)


if __name__ == "__main__":
    unittest.main()
