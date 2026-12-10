# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for AWS collector CLI UX, export selection, progress rendering, and checkpointing."""

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Tuple

from tests.harness import CmdResult, FakeRuntime, assert_valid_manifest_v2, load_embedded_python
from tests.test_aws_collector import (
    AWS_SCRIPT,
    FIXED_NOW_EPOCH,
    FakeAwsEnvironment,
    _add_cur2_period,
    _make_cur2_export,
)


def _invoke(mod: Any, argv: List[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    out_buf = io.StringIO()
    err_buf = io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        rc = mod.main(argv, runtime)
    return rc, out_buf.getvalue(), err_buf.getvalue()


def _make_basic_env(months: Tuple[str, ...] = ("2026-02", "2026-03")) -> FakeAwsEnvironment:
    s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for ym in months:
        _add_cur2_period(
            s3_objects,
            bucket="example-cur-bucket",
            prefix="cur2",
            export_name="ico-cur2",
            ym=ym,
            active_files=[{"name": "part-00001.snappy.parquet", "size": 4096}],
        )
    return FakeAwsEnvironment(
        cur2_exports=[_make_cur2_export(name="ico-cur2", include_resources="TRUE")],
        s3_objects=s3_objects,
    )


class AwsUnifiedStepFlowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(AWS_SCRIPT)

    def test_unified_five_step_headers_run_plan_and_post_preflight_disclaimer_acl_order(self) -> None:
        env = _make_basic_env(("2026-03",))
        # Interactive TTY: prompt 1 = disclaimer ("yes"), prompt 2 = ACL review ("yes")
        rt = FakeRuntime(
            cmd_handler=env.handle,
            now_epoch=FIXED_NOW_EPOCH,
            tty=True,
            prompt_responses=["yes", "yes"],
        )
        rc, out, err = _invoke(
            self.mod,
            [
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "1",
                "--run-id",
                "run-aws-steps",
                "--skip-regional-ri",
                "--skip-invoice-summaries",
            ],
            rt,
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

        # Disclaimer + ACL review MUST appear AFTER [2/5] and BEFORE [3/5]
        disc_pos = out.find("Zero buckets or IAM policies")
        req_pos = out.find("Required permissions (least-privilege baseline")
        acl_pos = out.find("Attached ")
        self.assertGreater(disc_pos, positions[1], "Disclaimer must run after [2/5] pre-flight")
        self.assertLess(disc_pos, positions[2], "Disclaimer must run before [3/5] extraction")
        self.assertGreater(req_pos, disc_pos, "Required permissions must be shown during ACL review")
        self.assertLess(req_pos, acl_pos, "Required permissions must appear before attached policies for comparison")
        self.assertLess(acl_pos, positions[2], "ACL review must run before [3/5] extraction")
        acl_block = out[req_pos : positions[2]]
        self.assertIn("bcm-data-exports:", acl_block)
        self.assertIn("billingconductor:ListBillingGroups", acl_block)
        self.assertIn("s3:PutObject", acl_block)
        self.assertIn("s3:GetEncryptionConfiguration", acl_block)

    def test_direct_mode_acl_review_shows_read_only_required_permissions(self) -> None:
        env = _make_basic_env(("2026-03",))
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH, tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            rc, out, err = _invoke(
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
                    "--skip-regional-ri",
                    "--skip-invoice-summaries",
                ],
                rt,
            )
        self.assertEqual(rc, 0, err)
        req_pos = out.find("Required permissions (least-privilege baseline")
        self.assertGreaterEqual(req_pos, 0)
        acl_block = out[req_pos : out.index("[3/5] Billing & Usage Extraction")]
        self.assertIn("s3:GetObject", acl_block)
        self.assertNotIn("s3:PutObject", acl_block)


class AwsExportSelectionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(AWS_SCRIPT)

    def test_select_export_explains_single_cur_choice_and_shows_metadata(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for ym in ("2026-02", "2026-03"):
            _add_cur2_period(
                s3_objects,
                bucket="example-cur-bucket",
                prefix="cur2",
                export_name="cur-with-res",
                ym=ym,
                active_files=[{"name": "part-00001.snappy.parquet", "size": 4096}],
            )
        _add_cur2_period(
            s3_objects,
            bucket="example-cur-bucket",
            prefix="cur2",
            export_name="cur-no-res",
            ym="2026-03",
            active_files=[{"name": "part-00001.snappy.parquet", "size": 2048}],
        )
        env = FakeAwsEnvironment(
            cur2_exports=[
                _make_cur2_export(name="cur-no-res", include_resources="FALSE"),
                _make_cur2_export(name="cur-with-res", include_resources="TRUE"),
            ],
            s3_objects=s3_objects,
        )
        # Prompt 1 = choose export [1], Prompt 2 = decline disclaimer ("n")
        rt = FakeRuntime(
            cmd_handler=env.handle,
            now_epoch=FIXED_NOW_EPOCH,
            tty=True,
            prompt_responses=["1", "n"],
        )
        rc, out, _ = _invoke(
            self.mod,
            [
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "2",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 1)  # declined disclaimer
        self.assertIn("duplicating", out.lower())
        self.assertIn("[recommended]", out)
        self.assertIn("resources=YES", out)
        self.assertIn("resources=NO", out)
        self.assertIn("2 month(s)", out)
        self.assertIn("1 month(s)", out)


class AwsProgressAndCheckpointingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(AWS_SCRIPT)

    def test_tty_and_nontty_progress_completion_lines_and_clean_export_log(self) -> None:
        # TTY run
        env_tty = _make_basic_env(("2026-02", "2026-03"))
        rt_tty = FakeRuntime(
            cmd_handler=env_tty.handle,
            now_epoch=FIXED_NOW_EPOCH,
            tty=True,
            prompt_responses=["yes"],
        )
        run_id = "run-aws-tty"
        rc1, out1, err1 = _invoke(
            self.mod,
            [
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "2",
                "--run-id",
                run_id,
                "--skip-acl-review",
                "--skip-regional-ri",
                "--skip-invoice-summaries",
            ],
            rt_tty,
        )
        self.assertEqual(rc1, 0, err1)
        self.assertIn("\r\033[K", out1)
        self.assertRegex(out1, r"\[\d+/\d+\]")
        self.assertIn("SAFE TO DISCONNECT", out1)
        self.assertIn(f"bash scripts/aws_collect.sh --resume s3://example-dest/staging/{run_id}", out1)
        self.assertRegex(out1, r"\b\d+(?:\.\d+)?\s+(?:B|KiB|MiB|GiB)\b")
        export_log = env_tty.uploaded_objects[("example-dest", f"staging/{run_id}/export.log")].decode("utf-8")
        self.assertNotIn("\r", export_log)
        self.assertNotIn("\033[", export_log)
        self.assertIn("2026-02", export_log)
        self.assertIn("2026-03", export_log)

        # Non-TTY run
        env_nt = _make_basic_env(("2026-02", "2026-03"))
        rt_nt = FakeRuntime(cmd_handler=env_nt.handle, now_epoch=FIXED_NOW_EPOCH, tty=False)
        rc2, out2, err2 = _invoke(
            self.mod,
            [
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "2",
                "--run-id",
                "run-aws-nontty",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--skip-regional-ri",
                "--skip-invoice-summaries",
            ],
            rt_nt,
        )
        self.assertEqual(rc2, 0, err2)
        self.assertNotIn("\r", out2)
        self.assertNotIn("\033[", out2)
        # Timestamped [k/N] [OK] per-period completion confirmation
        self.assertRegex(out2, r"\[\d{2}:\d{2}:\d{2}\].*\[1/2\]\s+\[OK\].*2026-02")
        self.assertRegex(out2, r"\[\d{2}:\d{2}:\d{2}\].*\[2/2\]\s+\[OK\].*2026-03")
        self.assertRegex(out2, r"\b\d+(?:\.\d+)?\s+(?:B|KiB|MiB|GiB)\b")

    def test_single_flag_resume_round_trip_cli_override_and_legacy_checkpoint(self) -> None:
        env = _make_basic_env(("2026-02", "2026-03"))
        run_id = "run-aws-1flag"
        fail_state = {"fail_mar": True}

        def flaky_handler(cmd, **kwargs):
            if fail_state["fail_mar"] and "copy-object" in cmd and any("2026-03" in str(x) for x in cmd):
                return CmdResult(1, "", "Transient S3 error")
            return env.handle(cmd, **kwargs)

        rt1 = FakeRuntime(cmd_handler=flaky_handler, now_epoch=FIXED_NOW_EPOCH, tty=False)
        rc1, _, err1 = _invoke(
            self.mod,
            [
                "--dest",
                "s3://example-dest/staging",
                "--start-month",
                "2026-02",
                "--end-month",
                "2026-03",
                "--customer-id",
                "acme-aws",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--skip-regional-ri",
                "--skip-invoice-summaries",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        cp = json.loads(env.uploaded_objects[("example-dest", f"staging/{run_id}/checkpoint.json")].decode("utf-8"))
        self.assertIn("config", cp)
        self.assertEqual(cp["config"]["start_month"], "2026-02")
        self.assertEqual(cp["config"]["end_month"], "2026-03")
        self.assertEqual(cp["config"]["customer_id"], "acme-aws")
        self.assertEqual(cp["config"]["export_name"], "ico-cur2")

        # Single-flag --resume without window/customer/export flags
        fail_state["fail_mar"] = False
        rt2 = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH, tty=False)
        rc2, out2, err2 = _invoke(
            self.mod,
            [
                "--resume",
                f"s3://example-dest/staging/{run_id}",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 0, err2)
        self.assertIn("Resume summary:", out2)
        self.assertIn("verified (skipping)", out2)
        m2 = json.loads(env.uploaded_objects[("example-dest", f"staging/{run_id}/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["customer_id"], "acme-aws")
        self.assertEqual(m2["requested_window"]["start_month"], "2026-02")
        self.assertEqual(m2["requested_window"]["end_month"], "2026-03")
        # 2026-02 was skipped; only 2026-03 was copied
        copy_cmds = [c.cmd for c in rt2.cmd_calls if "copy-object" in c.cmd]
        self.assertFalse(any("2026-02" in " ".join(c) for c in copy_cmds))
        self.assertTrue(any("2026-03" in " ".join(c) for c in copy_cmds))

        # CLI override on resume
        rt3 = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH, tty=False)
        rc3, _, err3 = _invoke(
            self.mod,
            [
                "--resume",
                f"s3://example-dest/staging/{run_id}",
                "--customer-id",
                "override-aws",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt3,
        )
        self.assertEqual(rc3, 0, err3)
        m3 = json.loads(env.uploaded_objects[("example-dest", f"staging/{run_id}/manifest.json")].decode("utf-8"))
        self.assertEqual(m3["customer_id"], "override-aws")
        self.assertEqual(m3["requested_window"]["start_month"], "2026-02")

        # Backward compatibility with legacy v2 checkpoint (no "config" key)
        env_leg = _make_basic_env(("2026-02", "2026-03"))
        leg_run = "run-aws-legacy-cp"
        leg_cp = {
            "schema_version": "2.0",
            "run_id": leg_run,
            "started_at": "2026-04-01T00:00:00Z",
            "completed_periods": {
                "2026-02": [
                    {
                        "path": "datasets/cur2/period=2026-02/part-00001.snappy.parquet",
                        "period": "2026-02",
                        "bytes": 4096,
                        "row_count": None,
                        "checksum": {"algorithm": "sha256_full_object", "value": "abc"},
                    }
                ]
            },
        }
        raw_leg = json.dumps(leg_cp).encode("utf-8")
        env_leg.s3_objects[("example-dest", f"staging/{leg_run}/checkpoint.json")] = {
            "body": raw_leg,
            "size": len(raw_leg),
            "etag": "etag-leg",
        }
        rt_leg = FakeRuntime(cmd_handler=env_leg.handle, now_epoch=FIXED_NOW_EPOCH, tty=False)
        rc_leg, out_leg, err_leg = _invoke(
            self.mod,
            [
                "--resume",
                f"s3://example-dest/staging/{leg_run}",
                "--months",
                "2",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--skip-regional-ri",
                "--skip-invoice-summaries",
            ],
            rt_leg,
        )
        self.assertEqual(rc_leg, 0, err_leg)
        self.assertIn("Resume summary:", out_leg)
        m_leg = json.loads(env_leg.uploaded_objects[("example-dest", f"staging/{leg_run}/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(m_leg)
        self.assertEqual(m_leg["status"], "complete")

    def test_direct_mode_omits_checkpoint_json_and_handoff_artifact(self) -> None:
        env = _make_basic_env(("2026-03",))
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH, tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "aws_direct"
            rc, out, err = _invoke(
                self.mod,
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
                    "--skip-regional-ri",
                    "--skip-invoice-summaries",
                ],
                rt,
            )
            self.assertEqual(rc, 0, err)
            self.assertFalse((out_dir / "checkpoint.json").exists())
            manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertNotIn("checkpoint.json", manifest["handoff"]["artifacts"])
            self.assertIn("single-pass", out.lower())

    def test_keyboard_interrupt_storage_and_direct_exit_130_without_traceback(self) -> None:
        # Storage mode interrupt
        env_s = _make_basic_env(("2026-03",))
        run_id = "run-aws-sigint"

        def sigint_copy(cmd, **kwargs):
            if "copy-object" in cmd:
                raise KeyboardInterrupt()
            return env_s.handle(cmd, **kwargs)

        rt_s = FakeRuntime(cmd_handler=sigint_copy, now_epoch=FIXED_NOW_EPOCH, tty=False)
        rc_s, out_s, err_s = _invoke(
            self.mod,
            [
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "1",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--skip-regional-ri",
                "--skip-invoice-summaries",
            ],
            rt_s,
        )
        self.assertEqual(rc_s, 130)
        comb_s = out_s + err_s
        self.assertNotIn("Traceback", comb_s)
        self.assertIn(f"--resume s3://example-dest/staging/{run_id}", comb_s)

        # Direct mode interrupt
        env_d = _make_basic_env(("2026-03",))

        def sigint_dl(cmd, **kwargs):
            if "s3" in cmd and "cp" in cmd:
                raise KeyboardInterrupt()
            return env_d.handle(cmd, **kwargs)

        rt_d = FakeRuntime(cmd_handler=sigint_dl, now_epoch=FIXED_NOW_EPOCH, tty=False)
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
                    "--skip-regional-ri",
                    "--skip-invoice-summaries",
                ],
                rt_d,
            )
        self.assertEqual(rc_d, 130)
        comb_d = out_d + err_d
        self.assertNotIn("Traceback", comb_d)
        self.assertIn("single-pass", comb_d.lower())
        self.assertNotIn("--resume ", comb_d)


if __name__ == "__main__":
    unittest.main()
