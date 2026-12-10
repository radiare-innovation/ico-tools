# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for Azure collector CLI UX, scope hierarchy, progress rendering, and checkpointing."""

import json
import re
import tempfile
import unittest
from pathlib import Path

from tests.azure_fakes import (
    BA_MCA_ID,
    BP_AZURE_ID,
    DEST_URI,
    SUB_ID,
    FakeAzureBackend,
    run_azure_main,
)
from tests.harness import assert_valid_manifest_v2

SUB_2_ID = "22222222-2222-2222-2222-222222222222"
SUB_3_ID = "deadbeef-dead-beef-dead-beefdeadbeef"
BP_SECOND_ID = "BBBB-2222-BG7-PGB"


def _read_staged_json(backend: FakeAzureBackend, run_id: str, rel: str) -> dict:
    return json.loads(backend.blobs[f"{run_id}/{rel}"].decode("utf-8"))


class AzureUnifiedStepFlowTest(unittest.TestCase):
    def test_unified_five_step_headers_run_plan_and_prompt_order(self) -> None:
        backend = FakeAzureBackend()
        # Interactive TTY: prompt 1 = scope (default 1), prompt 2 = disclaimer (yes), prompt 3 = ACL review (yes)
        rt = backend.make_runtime(tty=True, prompt_responses=["", "yes", "yes"])
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                "run-ux-steps",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        # Run Plan right under startup banner
        self.assertIn("Run Plan:", out)
        # Exact unified 5-step headers in order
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
        self.assertEqual(positions, sorted(positions), "Step headers must appear in [1/5]..[5/5] order")
        self.assertLess(out.find("Run Plan:"), positions[0], "Run Plan must appear before [1/5]")

        # Disclaimer + ACL review must occur after [2/5] and before [3/5]
        disc_pos = out.find("STORAGE MODE NOTICE:")
        req_pos = out.find("Required permissions (least-privilege baseline")
        acl_pos = out.find("Role assignments for ")
        self.assertGreater(disc_pos, positions[1])
        self.assertLess(disc_pos, positions[2])
        self.assertGreater(req_pos, disc_pos, "Required permissions must be shown during ACL review")
        self.assertLess(req_pos, acl_pos, "Required permissions must appear before existing role assignments for comparison")
        self.assertLess(acl_pos, positions[2])
        self.assertIn("Cost Management Contributor", out)
        self.assertIn("Storage Blob Data Contributor", out)
        self.assertIn("Reader (ARM control-plane)", out)

    def test_direct_mode_acl_review_shows_read_only_required_permissions(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime(tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            rc, out, err = run_azure_main(
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--out",
                    tmpdir,
                    "--non-interactive",
                    "--skip-disclaimer",
                ],
                rt,
            )
        self.assertEqual(rc, 0, err)
        req_pos = out.find("Required permissions (least-privilege baseline")
        self.assertGreaterEqual(req_pos, 0)
        acl_block = out[req_pos : out.index("[3/5] Billing & Usage Extraction")]
        self.assertIn("Cost Management Reader", acl_block)
        self.assertNotIn("Billing Reader", acl_block)
        self.assertNotIn("Storage Blob Data Contributor", acl_block)


class AzureHierarchicalScopeTest(unittest.TestCase):
    def _multi_scope_backend(self) -> FakeAzureBackend:
        return FakeAzureBackend(
            subscriptions=[
                {"id": SUB_ID, "name": "Prod Azure Sub", "state": "Enabled"},
                {"id": SUB_2_ID, "name": "Secondary BP Sub", "state": "Enabled"},
                {"id": SUB_3_ID, "name": "Standalone PAYG Sub", "state": "Enabled"},
            ],
            billing_profiles={
                BA_MCA_ID: [
                    {
                        "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}",
                        "name": BP_AZURE_ID,
                        "properties": {"displayName": "Azure Workloads", "currency": "USD"},
                    },
                    {
                        "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_SECOND_ID}",
                        "name": BP_SECOND_ID,
                        "properties": {"displayName": "European Workloads", "currency": "EUR"},
                    },
                ]
            },
            billing_subscriptions={
                BA_MCA_ID: [
                    {
                        "name": SUB_ID,
                        "properties": {
                            "billingProfileId": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}"
                        },
                    },
                    {
                        "name": SUB_2_ID,
                        "properties": {
                            "billingProfileId": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_SECOND_ID}"
                        },
                    },
                ]
            },
            subscription_quotas={
                SUB_ID: "EnterpriseAgreement_2014-09-01",
                SUB_2_ID: "EnterpriseAgreement_2014-09-01",
                SUB_3_ID: "PayAsYouGo_2014-09-01",
            },
            invoices={
                BP_AZURE_ID: [{"properties": {"invoicePeriodStartDate": "2026-09-01T00:00:00Z"}}],
                BP_SECOND_ID: [{"properties": {"invoicePeriodStartDate": "2026-09-01T00:00:00Z"}}],
            },
        )

    def test_hierarchical_scope_display_collapses_subscriptions_and_warns_on_uncovered_scopes(self) -> None:
        backend = self._multi_scope_backend()
        # Accept default [1] (Azure Workloads BP), then decline disclaimer to stop before writes
        rt = backend.make_runtime(tty=True, prompt_responses=["", "no"])
        rc, out, _ = run_azure_main(
            ["--dest", DEST_URI, "--months", "1", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 1)
        # Explains MCA Billing Profile preference and single-scope isolation
        self.assertIn("Billing Profile", out)
        self.assertIn("Price Sheet", out)
        # Shows explicit coverage ratio X of Y enabled subscriptions
        self.assertIn("1 of 3 enabled sub", out)
        self.assertIn("2 of 3 enabled sub", out)
        # Individual subscriptions are collapsed into a fallback option instead of listed as flat siblings
        menu_section = out[out.index("Discovered Azure billing scopes"):]
        self.assertNotIn("Standalone PAYG Sub", menu_section)
        self.assertIn("Single individual subscription", menu_section)
        # Warns about uncovered enabled subscriptions and other Azure-owning Billing Profile
        self.assertIn("WARN", out)
        self.assertIn("outside this run", out)
        self.assertIn(BP_SECOND_ID, out)
        self.assertIn(SUB_3_ID, out)

    def test_m365_zero_sub_parent_does_not_outrank_payg_subscription_interactively(self) -> None:
        backend = FakeAzureBackend(
            subscriptions=[{"id": SUB_3_ID, "name": "Standalone PAYG Sub", "state": "Enabled"}],
            billing_profiles={
                BA_MCA_ID: [
                    {
                        "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}",
                        "name": BP_AZURE_ID,
                        "properties": {"displayName": "M365 Only Profile", "currency": "USD"},
                    }
                ]
            },
            billing_subscriptions={BA_MCA_ID: []},
            subscription_quotas={SUB_3_ID: "PayAsYouGo_2014-09-01"},
            invoices={BP_AZURE_ID: []},
        )
        # Accept default [1], then decline disclaimer ("no")
        rt = backend.make_runtime(tty=True, prompt_responses=["", "no"])
        rc, out, _ = run_azure_main(
            ["--dest", DEST_URI, "--months", "1", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 1)
        self.assertIn("[1] Subscription 'Standalone PAYG Sub'", out)
        self.assertIn(f"Target scope : /subscriptions/{SUB_3_ID}", out)

    def test_collapsed_single_subscription_fallback_allows_selecting_individual_sub(self) -> None:
        backend = self._multi_scope_backend()
        # Options: [1] Azure Workloads BP, [2] European Workloads BP, [3] MCA BA, [4] Single-subscription fallback
        # Choose "4", then "3" (Standalone PAYG Sub), then decline disclaimer ("no")
        rt = backend.make_runtime(tty=True, prompt_responses=["4", "3", "no"])
        rc, out, _ = run_azure_main(
            ["--dest", DEST_URI, "--months", "1", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 1)
        self.assertIn("Standalone PAYG Sub", out)
        self.assertIn(f"/subscriptions/{SUB_3_ID}", out)


class AzureProgressAndFormattingTest(unittest.TestCase):
    def test_tty_uses_inplace_progress_single_checkpoint_callout_and_clean_export_log(self) -> None:
        polls_by_exp = {}

        def _poll_hook(exp_name: str, poll_num: int):
            polls_by_exp[exp_name] = polls_by_exp.get(exp_name, 0) + 1
            if polls_by_exp[exp_name] == 1:
                return [
                    {
                        "properties": {
                            "status": "DataCopying",
                            "submittedTime": "2026-12-01T00:00:00Z",
                            "runSettings": {
                                "timePeriod": {"from": "2026-11-01T00:00:00Z", "to": "2026-11-30T00:00:00Z"}
                            },
                        }
                    }
                ]
            return None

        backend = FakeAzureBackend(run_history_hook=_poll_hook)
        # 14 months => 2 waves (12 + 2) so we can verify checkpoint callout is printed ONCE, not per wave
        rt = backend.make_runtime(tty=True, prompt_responses=["", "yes"])
        run_id = "run-tty-progress"
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "14",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        # Interactive TTY uses single-line in-place updates (\r\033[K) with [done/total] and MM:SS
        self.assertIn("\r\033[K", out)
        self.assertRegex(out, r"\[\d+/\d+\]")
        self.assertRegex(out, r"\d{2}:\d{2}")
        # Single Checkpointing callout at start of [3/5] (not repeated per wave!)
        self.assertEqual(out.count("SAFE TO DISCONNECT"), 1)
        self.assertIn(f"bash scripts/azure_collect.sh --resume {DEST_URI}/{run_id}", out)
        # Human-readable byte units
        self.assertRegex(out, r"\b\d+(?:\.\d+)?\s+(?:B|KiB|MiB|GiB)\b")
        # export.log has zero ANSI / \r and retains timestamped per-month entries
        export_log = backend.blobs[f"{run_id}/export.log"].decode("utf-8")
        self.assertNotIn("\r", export_log)
        self.assertNotIn("\033[", export_log)
        self.assertIn("usage_actual", export_log)
        self.assertIn("2026-11", export_log)

    def test_non_tty_emits_zero_ansi_or_cr_and_structured_milestones(self) -> None:
        backend_ref = {}

        def _poll_hook(exp_name: str, poll_num: int):
            b = backend_ref["b"]
            runs = []
            for _ym, rec in b.queued_runs.get(exp_name, {}).items():
                copied = json.loads(json.dumps(rec))
                if poll_num == 1:
                    copied["properties"]["status"] = "DataCopying"
                elif poll_num == 2:
                    copied["properties"]["status"] = "DataReady"
                else:
                    copied["properties"]["status"] = "Completed"
                runs.append(copied)
            return runs

        backend = FakeAzureBackend(run_history_hook=_poll_hook)
        backend_ref["b"] = backend
        rt = backend.make_runtime(tty=False)
        run_id = "run-nontty-progress"
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "2",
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
        self.assertNotIn("\r", out)
        self.assertNotIn("\033[", out)
        self.assertNotIn("\r", err)
        self.assertNotIn("\033[", err)
        # Timestamped [k/N] milestone lines
        self.assertRegex(out, r"\[\d{2}:\d{2}:\d{2}\].*\[\d+/\d+\]")
        self.assertIn("DataCopying=", out)
        self.assertIn("DataReady=", out)


class AzureCheckpointingAndInterruptTest(unittest.TestCase):
    def test_single_flag_resume_round_trip_and_cli_override(self) -> None:
        backend = FakeAzureBackend(failed_months=["2026-10"])
        run_id = "run-single-flag-resume"
        rt1 = backend.make_runtime(tty=False)
        rc1, _, err1 = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--start-month",
                "2026-09",
                "--end-month",
                "2026-11",
                "--customer-id",
                "acme-finops",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        cp = _read_staged_json(backend, run_id, "checkpoint.json")
        self.assertIn("config", cp)
        self.assertEqual(cp["config"]["start_month"], "2026-09")
        self.assertEqual(cp["config"]["end_month"], "2026-11")
        self.assertEqual(cp["config"]["customer_id"], "acme-finops")
        self.assertEqual(cp["config"]["price_sheet_months"], "none")
        self.assertTrue(cp["config"]["scope"])

        # Clear transient failure and resume using ONLY --resume + unattended flags (no window/customer/scope/price-sheet)
        backend.failed_months.clear()
        backend.export_runs.clear()
        rt2 = backend.make_runtime(tty=False)
        rc2, out2, err2 = run_azure_main(
            [
                "--resume",
                f"{DEST_URI}/{run_id}",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 0, err2)
        # Resume summary is displayed
        self.assertIn("Resume summary:", out2)
        self.assertIn("verified (skipping)", out2)
        self.assertIn("queued (polling)", out2)
        self.assertIn("remaining/failed (will run)", out2)
        m2 = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["customer_id"], "acme-finops")
        self.assertEqual(m2["requested_window"]["start_month"], "2026-09")
        self.assertEqual(m2["requested_window"]["end_month"], "2026-11")
        # Verified months 2026-09 & 2026-11 were NOT re-triggered
        triggered_months = {ym for _exp, ym, _body in backend.export_runs}
        self.assertEqual(triggered_months, {"2026-10"})

        # Explicit CLI flag overrides saved checkpoint value
        rt3 = backend.make_runtime(tty=False)
        rc3, _, err3 = run_azure_main(
            [
                "--resume",
                f"{DEST_URI}/{run_id}",
                "--customer-id",
                "override-corp",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt3,
        )
        self.assertEqual(rc3, 0, err3)
        m3 = _read_staged_json(backend, run_id, "manifest.json")
        self.assertEqual(m3["customer_id"], "override-corp")
        self.assertEqual(m3["requested_window"]["start_month"], "2026-09")

    def test_backward_compatible_with_legacy_v2_checkpoint_without_config(self) -> None:
        backend = FakeAzureBackend()
        run_id = "run-legacy-cp"
        legacy_cp = {
            "run_id": run_id,
            "scope": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}",
            "completed": {
                "usage_actual": {
                    "2026-10": {
                        "status": "Completed",
                        "files": [
                            {
                                "path": "datasets/usage_actual/20261001-20261031/part_0.parquet",
                                "period": "2026-10",
                                "bytes": 1024,
                                "row_count": 50,
                                "checksum": {"algorithm": "content_md5", "value": "abc123=="},
                            }
                        ],
                        "total_bytes": 1024,
                        "total_rows": 50,
                    }
                }
            },
            "queued": {},
            "exports": {},
        }
        backend.blobs[f"{run_id}/checkpoint.json"] = json.dumps(legacy_cp).encode("utf-8")
        rt = backend.make_runtime(tty=False)
        rc, out, err = run_azure_main(
            [
                "--resume",
                f"{DEST_URI}/{run_id}",
                "--start-month",
                "2026-10",
                "--end-month",
                "2026-11",
                "--price-sheet-months",
                "none",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("Resume summary:", out)
        m = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(m)
        self.assertEqual(m["status"], "complete")
        self.assertEqual(m["actual_coverage"]["covered_months"], ["2026-10", "2026-11"])

    def test_direct_mode_omits_checkpoint_json_and_handoff_artifact(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime(tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "direct_out"
            rc, out, err = run_azure_main(
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--out",
                    str(out_dir),
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                ],
                rt,
            )
            self.assertEqual(rc, 0, err)
            self.assertFalse((out_dir / "checkpoint.json").exists())
            manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertNotIn("checkpoint.json", manifest["handoff"]["artifacts"])
            self.assertIn("single-pass", out.lower())

    def test_keyboard_interrupt_in_storage_mode_exits_130_with_resume_cmd_and_no_traceback(self) -> None:
        def interrupt_hook(exp_name: str, ym: str, body: dict):
            raise KeyboardInterrupt()

        backend = FakeAzureBackend(export_run_hook=interrupt_hook)
        rt = backend.make_runtime(tty=True, prompt_responses=["", "yes"])
        run_id = "run-sigint-storage"
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "2",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 130)
        combined = out + err
        self.assertNotIn("Traceback", combined)
        self.assertIn(f"--resume {DEST_URI}/{run_id}", combined)

    def test_keyboard_interrupt_in_direct_mode_exits_130_without_resume_cmd(self) -> None:
        def interrupt_direct(*_args, **_kwargs):
            raise KeyboardInterrupt()

        backend = FakeAzureBackend(direct_http_handler=interrupt_direct)
        rt = backend.make_runtime(tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            rc, out, err = run_azure_main(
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
                rt,
            )
        self.assertEqual(rc, 130)
        combined = out + err
        self.assertNotIn("Traceback", combined)
        self.assertIn("single-pass", combined.lower())
        self.assertNotIn("--resume ", combined)


if __name__ == "__main__":
    unittest.main()
