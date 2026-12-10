# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Cross-collector CLI contract tests parametrized over every scripts/*_collect.sh.

Every collector discovered under ``scripts/*_collect.sh`` must satisfy the unified
v2 CLI and Channel Partner invariants automatically, without duplicating assertions
across per-hyperscaler test files.
"""

import contextlib
import io
import json
import subprocess
import unittest
from pathlib import Path
from typing import Any, Callable, Dict, List, Sequence, Tuple

from tests.azure_fakes import BA_MCA_ID, DEST_URI, SUB_ID, FakeAzureBackend
from tests.harness import FakeRuntime, assert_valid_manifest_v2, load_embedded_python
from tests.test_aws_collector import (
    FIXED_NOW_EPOCH as AWS_NOW_EPOCH,
    FakeAwsEnvironment,
    _add_cur2_period,
    _make_cur2_export,
)
from tests.test_gcp_collector import SYNTH_BUCKET as GCP_BUCKET, FakeGcpWorld

REPO_ROOT = Path(__file__).resolve().parent.parent
COLLECTOR_SCRIPTS: List[Path] = sorted((REPO_ROOT / "scripts").glob("*_collect.sh"))

# Fixture factory return type: (runtime, base_argv_without_cp_flags, manifest_reader)
ChannelPartnerFixture = Tuple[FakeRuntime, List[str], Callable[[], Dict[str, Any]]]


def _invoke_main(script: Path, argv: Sequence[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    mod = load_embedded_python(script)
    out_buf = io.StringIO()
    err_buf = io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        rc = mod.main(list(argv), runtime)
    return rc, out_buf.getvalue(), err_buf.getvalue()


def _invoke_bash(script: Path, argv: Sequence[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["bash", str(script)] + list(argv),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )


def _azure_channel_partner_fixture(run_id: str) -> ChannelPartnerFixture:
    backend = FakeAzureBackend(
        billing_accounts=[
            {
                "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}",
                "name": BA_MCA_ID,
                "properties": {
                    "agreementType": "MicrosoftPartnerAgreement",
                    "accountType": "Partner",
                    "displayName": "Partner CSP Account",
                },
            }
        ],
        billing_profiles={},
        billing_subscriptions={BA_MCA_ID: [{"name": SUB_ID, "properties": {}}]},
        subscription_quotas={SUB_ID: "CSP_2015-05-01"},
    )
    runtime = backend.make_runtime(tty=False)
    base_argv = [
        "--dest",
        DEST_URI,
        "--months",
        "1",
        "--run-id",
        run_id,
        "--non-interactive",
        "--skip-disclaimer",
        "--skip-acl-review",
    ]

    def _read_manifest() -> Dict[str, Any]:
        return json.loads(backend.blobs[f"{run_id}/manifest.json"].decode("utf-8"))

    return runtime, base_argv, _read_manifest


def _gcp_channel_partner_fixture(run_id: str) -> ChannelPartnerFixture:
    world = FakeGcpWorld(tty=False)
    world.billing_accounts[0]["masterBillingAccount"] = "billingAccounts/AAAAAA-BBBBBB-CCCCCC"
    base_argv = [
        "--dest",
        f"gs://{GCP_BUCKET}/ico-export",
        "--months",
        "2",
        "--run-id",
        run_id,
        "--non-interactive",
        "--skip-disclaimer",
        "--skip-acl-review",
    ]

    def _read_manifest() -> Dict[str, Any]:
        raw = world.gcs_objects[f"gs://{GCP_BUCKET}/ico-export/{run_id}/manifest.json"]
        return json.loads(raw.decode("utf-8"))

    return world.runtime, base_argv, _read_manifest


def _aws_channel_partner_fixture(run_id: str) -> ChannelPartnerFixture:
    # Include a complete 1-month CUR 2.0 partition so partial status must come
    # from the Channel Partner critical limitation rather than missing data.
    s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
    _add_cur2_period(
        s3_objects,
        bucket="example-cur-bucket",
        prefix="cur2",
        export_name="ico-cur2",
        ym="2026-03",
        active_files=[{"name": "part-00001.snappy.parquet", "size": 1024}],
    )
    cp_env = FakeAwsEnvironment(
        account_id="222222222222",
        arn="arn:aws:sts::222222222222:assumed-role/ico/session",
        org_response=(
            0,
            json.dumps({"Organization": {"Id": "o-cp1", "MasterAccountId": "111111111111"}}),
            "",
        ),
        billing_views=[
            {
                "arn": "arn:aws:billing::111111111111:billingview/billinggroup-01",
                "name": "ProForma",
                "billingViewType": "BILLING_GROUP",
                "ownerAccountId": "111111111111",
            }
        ],
        cur2_exports=[
            _make_cur2_export(
                billing_view_arn="arn:aws:billing::111111111111:billingview/billinggroup-01"
            )
        ],
        s3_objects=s3_objects,
    )
    runtime = FakeRuntime(cmd_handler=cp_env.handle, now_epoch=AWS_NOW_EPOCH, tty=False)
    base_argv = [
        "--dest",
        "s3://example-dest/staging",
        "--months",
        "1",
        "--run-id",
        run_id,
        "--non-interactive",
        "--skip-disclaimer",
        "--skip-acl-review",
    ]

    def _read_manifest() -> Dict[str, Any]:
        raw = cp_env.uploaded_objects[("example-dest", f"staging/{run_id}/manifest.json")]
        return json.loads(raw.decode("utf-8"))

    return runtime, base_argv, _read_manifest


# Per-collector fake wiring for Channel Partner topology tests.
# Any new scripts/*_collect.sh must register a fixture here.
_CHANNEL_PARTNER_FIXTURES: Dict[str, Callable[[str], ChannelPartnerFixture]] = {
    "azure_collect.sh": _azure_channel_partner_fixture,
    "gcp_collect.sh": _gcp_channel_partner_fixture,
    "aws_collect.sh": _aws_channel_partner_fixture,
}


class CrossCollectorCliContractTest(unittest.TestCase):
    def test_discovers_collectors_and_channel_partner_fixtures(self) -> None:
        self.assertGreaterEqual(len(COLLECTOR_SCRIPTS), 3)
        discovered = {p.name for p in COLLECTOR_SCRIPTS}
        missing = sorted(discovered - set(_CHANNEL_PARTNER_FIXTURES))
        self.assertEqual(
            missing,
            [],
            f"New collector script(s) missing Channel Partner fixture wiring: {missing}",
        )

    def test_version_exits_0_and_prints_2_0_0(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name, mode="seam"):
                rt = FakeRuntime()
                rc, out, err = _invoke_main(script, ["--version"], rt)
                self.assertEqual(rc, 0, err)
                self.assertIn("2.0.0", out)
                self.assertEqual(rt.cmd_calls, [])
                self.assertEqual(rt.http_calls, [])
            with self.subTest(collector=script.name, mode="bash"):
                proc = _invoke_bash(script, ["--version"])
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertIn("2.0.0", proc.stdout)

    def test_legacy_positional_args_exit_2(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name, mode="seam"):
                rt = FakeRuntime()
                rc, _out, _err = _invoke_main(script, ["acme", "30"], rt)
                self.assertEqual(rc, 2)
                self.assertEqual(rt.cmd_calls, [])
                self.assertEqual(rt.http_calls, [])
            with self.subTest(collector=script.name, mode="bash"):
                proc = _invoke_bash(script, ["acme", "30"])
                self.assertEqual(proc.returncode, 2)

    def test_non_interactive_without_skip_disclaimer_exits_2(self) -> None:
        cases = (
            ("without_dry_run", ["--non-interactive"]),
            ("with_dry_run", ["--non-interactive", "--dry-run"]),
        )
        for script in COLLECTOR_SCRIPTS:
            for label, argv in cases:
                with self.subTest(collector=script.name, case=label, mode="seam"):
                    rt = FakeRuntime()
                    rc, _out, err = _invoke_main(script, argv, rt)
                    self.assertEqual(rc, 2, f"{script.name} {argv}: expected exit 2, got {rc}")
                    self.assertIn("--skip-disclaimer", err)
                    self.assertEqual(rt.cmd_calls, [])
                    self.assertEqual(rt.http_calls, [])
                with self.subTest(collector=script.name, case=label, mode="bash"):
                    proc = _invoke_bash(script, argv)
                    self.assertEqual(proc.returncode, 2, proc.stderr)
                    self.assertIn("--skip-disclaimer", proc.stderr)

    def test_channel_partner_without_allow_flag_exits_2(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name):
                rt, base_argv, _read_manifest = _CHANNEL_PARTNER_FIXTURES[script.name]("contract-cp-deny")
                rc, _out, err = _invoke_main(script, base_argv, rt)
                self.assertEqual(rc, 2, f"{script.name}: expected exit 2 without --allow-channel-partner")
                self.assertIn("--allow-channel-partner", err)

    def test_channel_partner_with_allow_flag_emits_partial_and_critical_limitation(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name):
                rt, base_argv, read_manifest = _CHANNEL_PARTNER_FIXTURES[script.name]("contract-cp-allow")
                rc, _out, err = _invoke_main(
                    script, base_argv + ["--allow-channel-partner"], rt
                )
                self.assertEqual(rc, 0, f"{script.name} failed with --allow-channel-partner: {err}")
                manifest = read_manifest()
                assert_valid_manifest_v2(manifest)
                self.assertEqual(manifest["status"], "partial")
                self.assertTrue(manifest["scope"]["is_channel_partner"])
                self.assertFalse(manifest["scope"]["commercial_pricing_valid"])
                critical_lims = [
                    lim for lim in manifest["limitations"] if lim.get("severity") == "critical"
                ]
                self.assertTrue(
                    critical_lims,
                    f"{script.name}: expected at least one critical limitation for Channel Partner",
                )

    def test_channel_partner_with_allow_flag_and_strict_exits_2(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name):
                rt, base_argv, _read_manifest = _CHANNEL_PARTNER_FIXTURES[script.name]("contract-cp-strict")
                rc, _out, _err = _invoke_main(
                    script, base_argv + ["--allow-channel-partner", "--strict"], rt
                )
                self.assertEqual(
                    rc,
                    2,
                    f"{script.name}: expected exit 2 with --allow-channel-partner --strict",
                )

    def test_all_collectors_share_unified_five_step_headers_run_plan_and_clean_nontty_output(self) -> None:
        unified_headers = (
            "[1/5] Discovery & Scope",
            "[2/5] Pre-flight & Permissions",
            "[3/5] Billing & Usage Extraction",
            "[4/5] Commitments & Pricing Supplements",
            "[5/5] Manifest & Handoff Package",
        )
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name):
                rt, base_argv, _read_manifest = _CHANNEL_PARTNER_FIXTURES[script.name]("contract-ux-steps")
                rc, out, err = _invoke_main(
                    script, base_argv + ["--allow-channel-partner"], rt
                )
                self.assertEqual(rc, 0, f"{script.name} failed: {err}")
                self.assertIn("Run Plan:", out, f"{script.name} missing Run Plan banner")
                self.assertIn("SAFE TO DISCONNECT", out, f"{script.name} missing Checkpointing callout")
                self.assertNotIn("\r", out, f"{script.name} emitted CR in non-TTY output")
                self.assertNotIn("\033[", out, f"{script.name} emitted ANSI escape in non-TTY output")
                self.assertNotIn("\r", err)
                self.assertNotIn("\033[", err)
                positions = [out.find(h) for h in unified_headers]
                for h, pos in zip(unified_headers, positions):
                    self.assertGreaterEqual(pos, 0, f"{script.name} missing step header {h!r}")
                self.assertEqual(positions, sorted(positions), f"{script.name} step headers out of order")

    def test_all_collectors_catch_keyboard_interrupt_with_exit_130_and_no_traceback(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name):
                def _raise_sigint(*_args, **_kwargs):
                    raise KeyboardInterrupt()

                rt = FakeRuntime(cmd_handler=_raise_sigint, http_handler=_raise_sigint, tty=False)
                rc, out, err = _invoke_main(
                    script,
                    ["--months", "1", "--non-interactive", "--skip-disclaimer", "--skip-acl-review"],
                    rt,
                )
                self.assertEqual(rc, 130, f"{script.name}: expected exit 130 on KeyboardInterrupt, got {rc}")
                self.assertNotIn("Traceback", out + err)

    def test_all_collectors_display_required_permissions_during_acl_review(self) -> None:
        for script in COLLECTOR_SCRIPTS:
            with self.subTest(collector=script.name):
                rt, base_argv, _read_manifest = _CHANNEL_PARTNER_FIXTURES[script.name]("contract-acl-req")
                argv_with_acl = [a for a in base_argv if a != "--skip-acl-review"] + ["--allow-channel-partner"]
                rc, out, err = _invoke_main(script, argv_with_acl, rt)
                self.assertEqual(rc, 0, f"{script.name} failed with ACL review enabled: {err}")
                self.assertIn(
                    "Required permissions (least-privilege baseline",
                    out,
                    f"{script.name} must print required permissions alongside existing roles/policies",
                )


if __name__ == "__main__":
    unittest.main()
