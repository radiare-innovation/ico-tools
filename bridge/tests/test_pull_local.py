# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""CLI seam tests for `ico-bridge pull` to local `--dest-dir`."""

from __future__ import annotations

import ast
import base64
import hashlib
import json
import re
import struct
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python <3.11 fallback
    tomllib = None  # type: ignore[assignment]

import pytest

from ico_bridge import __version__
from ico_bridge.cli import main as cli_main
from conftest import (
    SYNTH_SUBSCRIPTION_ID,
    make_azure_manifest,
    write_parquet_from_sql,
)


SYNTH_AWS_ROLE_ARN = "arn:aws:iam::123456789012:role/ico-pull-readonly"
SYNTH_EXTERNAL_ID = "ext-synthetic-001"
SYNTH_GCP_SA = "pull-operator@example.com"


@dataclass
class FakeCmdCall:
    cmd: List[str]
    env: Optional[Dict[str, str]]
    cwd: Optional[str]
    timeout: Optional[float]


@dataclass
class FakeHttpCall:
    method: str
    url: str
    headers: Dict[str, str]
    body: Optional[bytes]
    timeout: Optional[float]


@dataclass
class FakeCmdResult:
    returncode: int = 0
    stdout: str = ""
    stderr: str = ""


@dataclass
class FakeHttpResponse:
    status: int = 200
    body: bytes = b""
    headers: Dict[str, str] = field(default_factory=dict)


class FakePullRuntime:
    """In-memory runtime adapter (run_cmd + http_request) for ico-bridge pull seam tests."""

    def __init__(
        self,
        *,
        cmd_handler: Optional[Callable[[FakeCmdCall], FakeCmdResult]] = None,
        http_handler: Optional[Callable[[FakeHttpCall], FakeHttpResponse]] = None,
        env: Optional[Dict[str, str]] = None,
        stdin_text: str = "",
        tty: bool = False,
        prompt_answers: Optional[Sequence[str]] = None,
    ) -> None:
        self._cmd_handler = cmd_handler
        self._http_handler = http_handler
        self.env: Dict[str, str] = dict(env or {})
        self._stdin_text = stdin_text
        self._tty = tty
        self._prompt_answers = list(prompt_answers or [])
        self.prompt_calls: List[str] = []
        self.cmd_calls: List[FakeCmdCall] = []
        self.http_calls: List[FakeHttpCall] = []
        self.sleep_calls: List[float] = []
        self._tick = 0

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> FakeCmdResult:
        call = FakeCmdCall(
            cmd=list(cmd),
            env=dict(env) if env is not None else None,
            cwd=cwd,
            timeout=timeout,
        )
        self.cmd_calls.append(call)
        if self._cmd_handler is None:
            raise AssertionError(f"Unexpected run_cmd call: {call.cmd}")
        return self._cmd_handler(call)

    def http_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> FakeHttpResponse:
        call = FakeHttpCall(
            method=method.upper(),
            url=url,
            headers=dict(headers or {}),
            body=body,
            timeout=timeout,
        )
        self.http_calls.append(call)
        if self._http_handler is None:
            raise AssertionError(f"Unexpected http_request call: {call.method} {call.url}")
        return self._http_handler(call)

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return self.env.get(key, default)

    def read_stdin(self) -> str:
        return self._stdin_text

    def is_tty(self) -> bool:
        return self._tty

    def prompt(self, message: str = "") -> str:
        self.prompt_calls.append(message)
        if self._prompt_answers:
            return self._prompt_answers.pop(0)
        return ""

    def utc_now(self) -> datetime:
        self._tick += 1
        return datetime(2026, 3, 1, 12, 0, self._tick, tzinfo=timezone.utc)

    def sleep(self, seconds: float) -> None:
        self.sleep_calls.append(seconds)


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def _md5_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def _make_aws_run_objects(tmp_path: Path) -> Dict[str, bytes]:
    staging = tmp_path / "aws_src_staging"
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    write_parquet_from_sql(
        staging / rel_cur,
        "SELECT '2025-03' AS billing_period, 'INV-001' AS bill_invoice_id, "
        "'Usage' AS line_item_line_item_type, 'USD' AS line_item_currency_code, "
        "CAST(100.0 AS DOUBLE) AS line_item_unblended_cost, "
        "CAST(100.0 AS DOUBLE) AS line_item_net_unblended_cost",
    )
    cur_bytes = (staging / rel_cur).read_bytes()
    handoff_bytes = b"Synthetic AWS handoff instructions\n"

    manifest = make_azure_manifest(
        [
            {
                "name": "cur2",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "aws.cur2.v1",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
                "row_count": 1,
                "total_bytes": len(cur_bytes),
                "file_count": 1,
                "files": [
                    {
                        "path": rel_cur,
                        "period": "2025-03",
                        "bytes": len(cur_bytes),
                        "row_count": 1,
                        "checksum": {
                            "algorithm": "sha256_full_object",
                            "value": _sha256_b64(cur_bytes),
                        },
                    }
                ],
            }
        ],
        hyperscaler="aws",
        contract_topology="direct",
    )
    manifest["tool"]["name"] = "aws_collect.sh"
    manifest["handoff"] = {
        "destination_uri": "s3://example-byo-bucket/staging/run-synthetic-001",
        "artifacts": ["manifest.json", "handoff.txt"],
        "cleanup_not_performed": True,
    }
    manifest_bytes = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
    return {
        "manifest.json": manifest_bytes,
        "handoff.txt": handoff_bytes,
        rel_cur: cur_bytes,
    }


def test_pull_aws_s3_cross_account_role_with_external_id_and_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_aws_run_objects(tmp_path)
    prefix = "s3://example-byo-bucket/staging/run-synthetic-001/"
    synth_access_key = "SYNTH" + "ACCESSKEY000001"
    synth_secret_key = "synth-secret-key-do-not-leak-0001"
    synth_session_token = "synth-session-token-do-not-leak-0001"

    def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
        cmd = call.cmd
        if cmd[:3] == ["aws", "sts", "assume-role"]:
            assert SYNTH_AWS_ROLE_ARN in cmd
            assert "--external-id" in cmd
            ext_idx = cmd.index("--external-id")
            assert cmd[ext_idx + 1] == SYNTH_EXTERNAL_ID
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "Credentials": {
                            "AccessKeyId": synth_access_key,
                            "SecretAccessKey": synth_secret_key,
                            "SessionToken": synth_session_token,
                        }
                    }
                ),
            )
        if cmd[:3] == ["aws", "s3", "cp"]:
            # Assumed role temporary credentials must be passed via env, never CLI args.
            assert call.env is not None
            assert call.env["AWS_ACCESS_KEY_ID"] == synth_access_key
            assert call.env["AWS_SECRET_ACCESS_KEY"] == synth_secret_key
            assert call.env["AWS_SESSION_TOKEN"] == synth_session_token
            src_uri = cmd[3]
            dst_path = Path(cmd[4])
            assert src_uri.startswith(prefix)
            rel = src_uri[len(prefix) :]
            assert rel in objects, f"Unexpected S3 object request: {rel}"
            dst_path.parent.mkdir(parents=True, exist_ok=True)
            dst_path.write_bytes(objects[rel])
            return FakeCmdResult(returncode=0)
        raise AssertionError(f"Unexpected AWS command: {cmd}")

    rt = FakePullRuntime(cmd_handler=handle_cmd)
    dest_dir = tmp_path / "pulled_aws"
    rc = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_dir),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt,
    )
    captured = capsys.readouterr()
    assert rc == 0, captured.err

    # Credentials must never leak to stdout or stderr.
    combined_io = captured.out + captured.err
    assert synth_secret_key not in combined_io
    assert synth_session_token not in combined_io

    # All files landed cleanly on disk.
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    assert (dest_dir / rel_cur).read_bytes() == objects[rel_cur]
    assert (dest_dir / "handoff.txt").read_bytes() == objects["handoff.txt"]
    assert (dest_dir / "manifest.json").read_bytes() == objects["manifest.json"]

    # transfer_receipt.json (schema_version 1.0) written with full parity and zero secrets.
    receipt_path = dest_dir / "transfer_receipt.json"
    assert receipt_path.is_file()
    receipt_text = receipt_path.read_text(encoding="utf-8")
    assert synth_secret_key not in receipt_text
    assert synth_session_token not in receipt_text

    receipt = json.loads(receipt_text)
    assert receipt["schema_version"] == "1.0"
    assert receipt["status"] == "complete"
    assert receipt["direction"] == "operator_pull"
    assert receipt["source_cleanup_not_performed"] is True
    assert receipt["tool"]["version"] == __version__
    assert receipt["run"]["hyperscaler"] == "aws"
    assert receipt["run"]["manifest_schema_version"] == "2.0"
    assert receipt["run"]["manifest_sha256"] == _sha256_hex(objects["manifest.json"])
    assert receipt["run"]["run_id"] == "run-synthetic-001"
    assert receipt["endpoints"] == {
        "source_uri": "s3://example-byo-bucket/staging/run-synthetic-001",
        "dest_dir": str(dest_dir.resolve()),
    }
    assert receipt["totals"]["dataset_files"] == 1
    assert receipt["totals"]["auxiliary_files"] == 1
    assert receipt["totals"]["manifest_files"] == 1
    assert receipt["totals"]["skipped_verified_files"] == 0
    assert receipt["totals"]["skipped_verified_bytes"] == 0
    assert [f["path"] for f in receipt["files"]] == [rel_cur, "handoff.txt", "manifest.json"]
    assert [f["dataset"] for f in receipt["files"]] == ["cur2", None, None]
    assert all(f["verified"] is True for f in receipt["files"])
    assert receipt["files"][0]["computed_sha256"] == _sha256_hex(objects[rel_cur])
    assert receipt["files"][0]["target_content_md5"] == _md5_b64(objects[rel_cur])


def test_pull_aws_requires_role_arn_and_external_id_exit_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rt = FakePullRuntime()
    # Role ARN without ExternalId -> hard fail exit 2, zero CLI calls.
    rc1 = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "out1"),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
        ],
        runtime=rt,
    )
    err1 = capsys.readouterr().err
    assert rc1 == 2
    assert "external-id" in err1.lower()
    assert rt.cmd_calls == []

    # S3 source without role ARN -> hard fail exit 2, zero CLI calls.
    rc2 = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "out2"),
        ],
        runtime=rt,
    )
    err2 = capsys.readouterr().err
    assert rc2 == 2
    assert "aws-role-arn" in err2.lower()
    assert rt.cmd_calls == []


@pytest.mark.parametrize(
    "signed_url,secret_sig",
    [
        (
            "https://examplestorage.blob.core.windows.net/billing/run-synthetic-001"
            "?sv=2022-11-02&sp=rl&sig=SuperSecretSasSigValue999",
            "SuperSecretSasSigValue999",
        ),
        (
            "https://example-byo-bucket.s3.amazonaws.com/staging/run-synthetic-001/manifest.json"
            "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=SuperSecretAwsSig888",
            "SuperSecretAwsSig888",
        ),
        (
            "https://storage.googleapis.com/example-byo-bucket/staging/run-synthetic-001/manifest.json"
            "?X-Goog-Algorithm=GOOG4-RSA-SHA256&x-goog-signature=SuperSecretGcpSig777",
            "SuperSecretGcpSig777",
        ),
    ],
)
def test_pull_refuses_raw_sig_query_on_cli_args_exit_2_and_redacts(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    signed_url: str,
    secret_sig: str,
) -> None:
    from ico_bridge.pull_sources import sanitize_text

    rt = FakePullRuntime()
    rc = cli_main(
        ["pull", "--source", signed_url, "--dest-dir", str(tmp_path / "out")],
        runtime=rt,
    )
    captured = capsys.readouterr()
    assert rc == 2
    assert secret_sig not in captured.out
    assert secret_sig not in captured.err
    assert rt.cmd_calls == []
    assert rt.http_calls == []

    # Also verify sanitize_text redacts bare query-fragment signatures (without full URL prefix).
    raw_query_fragment = (
        "?sig=BareAzureSecret111&X-Amz-Signature=BareAwsSecret222&X-Goog-Signature=BareGcpSecret333"
    )
    redacted = sanitize_text(raw_query_fragment)
    assert "BareAzureSecret111" not in redacted
    assert "BareAwsSecret222" not in redacted
    assert "BareGcpSecret333" not in redacted


def _aws_cmd_handler_for_objects(
    objects: Dict[str, bytes],
    *,
    prefix: str = "s3://example-byo-bucket/staging/run-synthetic-001/",
    downloaded_rels: Optional[List[str]] = None,
) -> Callable[[FakeCmdCall], FakeCmdResult]:
    def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
        cmd = call.cmd
        if cmd[:3] == ["aws", "sts", "assume-role"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "Credentials": {
                            "AccessKeyId": "SYNTH" + "ACCESSKEY000002",
                            "SecretAccessKey": "synth-secret-key-0002",
                            "SessionToken": "synth-session-token-0002",
                        }
                    }
                ),
            )
        if cmd[:3] == ["aws", "s3", "cp"]:
            src_uri = cmd[3]
            dst_path = Path(cmd[4])
            assert src_uri.startswith(prefix)
            rel = src_uri[len(prefix) :]
            if downloaded_rels is not None:
                downloaded_rels.append(rel)
            if rel not in objects:
                return FakeCmdResult(returncode=1, stderr=f"NoSuchKey: {rel}")
            dst_path.parent.mkdir(parents=True, exist_ok=True)
            dst_path.write_bytes(objects[rel])
            return FakeCmdResult(returncode=0)
        raise AssertionError(f"Unexpected command: {cmd}")

    return handle_cmd


@pytest.mark.parametrize(
    "mutator,expected_err_substr",
    [
        (lambda m: m.__setitem__("status", "blocked"), "blocked"),
        (lambda m: m.__setitem__("status", "dry_run"), "dry_run"),
        (lambda m: m.__setitem__("schema_version", "1.0"), "schema_version"),
        (lambda m: m["datasets"][0].__setitem__("schema_profile", "aws.unknown.v99"), "schema_profile"),
        (lambda m: m["datasets"][0]["files"][0].__setitem__("path", "../escape.parquet"), "path"),
        (
            lambda m: m["datasets"][0]["files"][0].__setitem__(
                "path", "datasets/wrong_name/2025-03/part-000.parquet"
            ),
            "path",
        ),
        (lambda m: m["handoff"].__setitem__("artifacts", ["manifest.json", "../escape.txt"]), "path"),
        (
            lambda m: m["handoff"].__setitem__(
                "artifacts", ["manifest.json", "transfer_receipt.json"]
            ),
            "transfer_receipt.json",
        ),
    ],
)
def test_pull_hard_fails_before_downloading_datasets_on_invalid_or_unsafe_manifests(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    mutator: Callable[[Dict[str, Any]], None],
    expected_err_substr: str,
) -> None:
    objects = _make_aws_run_objects(tmp_path)
    manifest = json.loads(objects["manifest.json"].decode("utf-8"))
    mutator(manifest)
    objects["manifest.json"] = json.dumps(manifest).encode("utf-8")

    downloaded: List[str] = []
    rt = FakePullRuntime(cmd_handler=_aws_cmd_handler_for_objects(objects, downloaded_rels=downloaded))
    dest_dir = tmp_path / "dest_blocked"
    rc = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_dir),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
            "--allow-partial",
            "--allow-channel-partner",
        ],
        runtime=rt,
    )
    err = capsys.readouterr().err
    assert rc == 2
    assert expected_err_substr in err.lower()
    # Only manifest.json was inspected; zero dataset or auxiliary files were downloaded.
    assert downloaded == ["manifest.json"]
    assert not (dest_dir / "transfer_receipt.json").exists()
    assert not (dest_dir / "manifest.json").exists()


def test_pull_gates_partial_and_channel_partner_runs_until_explicitly_allowed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_aws_run_objects(tmp_path)
    manifest = json.loads(objects["manifest.json"].decode("utf-8"))
    manifest["status"] = "partial"
    manifest["scope"]["is_channel_partner"] = True
    manifest["scope"]["commercial_pricing_valid"] = False
    objects["manifest.json"] = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")

    # 1. Missing both flags -> exit 2, zero dataset downloads.
    downloaded_1: List[str] = []
    rc1 = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "dest_1"),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(
            cmd_handler=_aws_cmd_handler_for_objects(objects, downloaded_rels=downloaded_1)
        ),
    )
    err1 = capsys.readouterr().err
    assert rc1 == 2
    assert "--allow-channel-partner" in err1
    assert downloaded_1 == ["manifest.json"]

    # 2. Only --allow-channel-partner -> still blocked on status == partial -> exit 2.
    downloaded_2: List[str] = []
    rc2 = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "dest_2"),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
            "--allow-channel-partner",
        ],
        runtime=FakePullRuntime(
            cmd_handler=_aws_cmd_handler_for_objects(objects, downloaded_rels=downloaded_2)
        ),
    )
    err2 = capsys.readouterr().err
    assert rc2 == 2
    assert "--allow-partial" in err2
    assert downloaded_2 == ["manifest.json"]

    # 3. Both flags supplied -> succeeds exit 0 and records acknowledged gates in receipt.
    dest_ok = tmp_path / "dest_ok"
    rc3 = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_ok),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
            "--allow-partial",
            "--allow-channel-partner",
        ],
        runtime=FakePullRuntime(cmd_handler=_aws_cmd_handler_for_objects(objects)),
    )
    captured3 = capsys.readouterr()
    assert rc3 == 0, captured3.err
    receipt = json.loads((dest_ok / "transfer_receipt.json").read_text(encoding="utf-8"))
    assert receipt["run"]["manifest_status"] == "partial"
    assert receipt["run"]["commercial_pricing_valid"] is False
    assert receipt["run"]["acknowledged_gates"] == {
        "allow_partial": True,
        "allow_channel_partner": True,
    }


def test_pull_tty_confirmation_for_partial_and_channel_partner_and_non_interactive_refusal(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_aws_run_objects(tmp_path)
    manifest = json.loads(objects["manifest.json"].decode("utf-8"))
    manifest["status"] = "partial"
    manifest["scope"]["is_channel_partner"] = True
    manifest["scope"]["commercial_pricing_valid"] = False
    objects["manifest.json"] = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")

    # 1. Interactive TTY declining first gate ('n') -> exit 2, zero dataset downloads.
    downloaded_decline: List[str] = []
    rt_decline = FakePullRuntime(
        cmd_handler=_aws_cmd_handler_for_objects(objects, downloaded_rels=downloaded_decline),
        tty=True,
        prompt_answers=["n"],
    )
    rc_decline = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "dest_tty_decline"),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_decline,
    )
    err_decline = capsys.readouterr().err
    assert rc_decline == 2
    assert "--allow-channel-partner" in err_decline
    assert len(rt_decline.prompt_calls) == 1
    assert downloaded_decline == ["manifest.json"]

    # 2. Interactive TTY confirming channel partner ('y') then declining partial ('n') -> exit 2.
    downloaded_decline_p: List[str] = []
    rt_decline_p = FakePullRuntime(
        cmd_handler=_aws_cmd_handler_for_objects(objects, downloaded_rels=downloaded_decline_p),
        tty=True,
        prompt_answers=["y", "n"],
    )
    rc_decline_p = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "dest_tty_decline_partial"),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_decline_p,
    )
    err_decline_p = capsys.readouterr().err
    assert rc_decline_p == 2
    assert "--allow-partial" in err_decline_p
    assert len(rt_decline_p.prompt_calls) == 2
    assert downloaded_decline_p == ["manifest.json"]

    # 3. Interactive TTY confirming both gates ('y', 'yes') -> exit 0, acknowledged_gates both True.
    dest_tty_ok = tmp_path / "dest_tty_ok"
    rt_ok = FakePullRuntime(
        cmd_handler=_aws_cmd_handler_for_objects(objects),
        tty=True,
        prompt_answers=["y", "yes"],
    )
    rc_ok = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_tty_ok),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_ok,
    )
    cap_ok = capsys.readouterr()
    assert rc_ok == 0, cap_ok.err
    assert len(rt_ok.prompt_calls) == 2
    receipt_ok = json.loads((dest_tty_ok / "transfer_receipt.json").read_text(encoding="utf-8"))
    assert receipt_ok["run"]["acknowledged_gates"] == {
        "allow_partial": True,
        "allow_channel_partner": True,
    }

    # 4. --non-interactive even with tty=True -> exit 2 WITHOUT prompting.
    downloaded_ni: List[str] = []
    rt_ni = FakePullRuntime(
        cmd_handler=_aws_cmd_handler_for_objects(objects, downloaded_rels=downloaded_ni),
        tty=True,
        prompt_answers=["y", "y"],
    )
    rc_ni = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(tmp_path / "dest_non_interactive"),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
            "--non-interactive",
        ],
        runtime=rt_ni,
    )
    _ = capsys.readouterr()
    assert rc_ni == 2
    assert rt_ni.prompt_calls == []
    assert downloaded_ni == ["manifest.json"]


def _crc32c_b64_reference(data: bytes) -> str:
    """Independent Castagnoli CRC32C reference implementation (RFC 3720 poly 0x82F63B78)."""
    crc = 0xFFFFFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0x82F63B78
            else:
                crc >>= 1
    crc ^= 0xFFFFFFFF
    return base64.b64encode(struct.pack(">I", crc)).decode("ascii")


def _make_gcp_run_objects(tmp_path: Path, *, bad_crc: bool = False) -> Dict[str, bytes]:
    staging = tmp_path / "gcp_src_staging"
    rel_gcp = "datasets/billing_detailed/2025-03/part-000.parquet"
    write_parquet_from_sql(
        staging / rel_gcp,
        "SELECT '202503' AS invoice_month, CAST(42.5 AS DECIMAL(38,9)) AS cost_exact",
    )
    pq_bytes = (staging / rel_gcp).read_bytes()
    handoff_bytes = b"Synthetic GCP handoff instructions\n"

    crc_val = "AAAAAA==" if bad_crc else _crc32c_b64_reference(pq_bytes)
    manifest = make_azure_manifest(
        [
            {
                "name": "billing_detailed",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "gcp.billing.detailed.v2",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
                "row_count": 1,
                "total_bytes": len(pq_bytes),
                "file_count": 1,
                "files": [
                    {
                        "path": rel_gcp,
                        "period": "2025-03",
                        "bytes": len(pq_bytes),
                        "row_count": 1,
                        "checksum": {"algorithm": "crc32c", "value": crc_val},
                    }
                ],
            }
        ],
        hyperscaler="gcp",
        contract_topology="direct",
    )
    manifest["tool"]["name"] = "gcp_collect.sh"
    manifest["handoff"] = {
        "destination_uri": "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
        "artifacts": ["manifest.json", "handoff.txt"],
        "cleanup_not_performed": True,
    }
    return {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        rel_gcp: pq_bytes,
    }


@pytest.mark.parametrize("use_impersonation", [True, False])
def test_pull_gcp_gcs_impersonation_and_adc_verifies_crc32c(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], use_impersonation: bool
) -> None:
    objects = _make_gcp_run_objects(tmp_path)
    prefix = "gs://example-gcp-bucket/ico-runs/run-synthetic-001/"

    def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
        cmd = call.cmd
        assert cmd[:3] == ["gcloud", "storage", "cp"]
        if use_impersonation:
            assert f"--impersonate-service-account={SYNTH_GCP_SA}" in cmd
        else:
            assert not any(arg.startswith("--impersonate-service-account") for arg in cmd)
        src_uri = cmd[-2]
        dst_path = Path(cmd[-1])
        assert src_uri.startswith(prefix)
        rel = src_uri[len(prefix) :]
        assert rel in objects
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        dst_path.write_bytes(objects[rel])
        return FakeCmdResult(returncode=0)

    rt = FakePullRuntime(cmd_handler=handle_cmd)
    dest_dir = tmp_path / f"pulled_gcp_{use_impersonation}"
    argv = [
        "pull",
        "--source",
        "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
        "--dest-dir",
        str(dest_dir),
    ]
    if use_impersonation:
        argv.extend(["--gcp-impersonate-service-account", SYNTH_GCP_SA])

    rc = cli_main(argv, runtime=rt)
    captured = capsys.readouterr()
    assert rc == 0, captured.err

    rel_gcp = "datasets/billing_detailed/2025-03/part-000.parquet"
    assert (dest_dir / rel_gcp).read_bytes() == objects[rel_gcp]
    receipt = json.loads((dest_dir / "transfer_receipt.json").read_text(encoding="utf-8"))
    assert receipt["schema_version"] == "1.0"
    assert receipt["direction"] == "operator_pull"
    assert receipt["run"]["hyperscaler"] == "gcp"
    assert receipt["files"][0]["verification_method"] == "bytes+crc32c"
    assert receipt["files"][0]["verified"] is True
    assert receipt["source_cleanup_not_performed"] is True


def test_pull_gcp_crc32c_mismatch_fails_exit_1_without_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_gcp_run_objects(tmp_path, bad_crc=True)
    prefix = "gs://example-gcp-bucket/ico-runs/run-synthetic-001/"

    def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
        cmd = call.cmd
        src_uri = cmd[-2]
        dst_path = Path(cmd[-1])
        rel = src_uri[len(prefix) :]
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        dst_path.write_bytes(objects[rel])
        return FakeCmdResult(returncode=0)

    rt = FakePullRuntime(cmd_handler=handle_cmd)
    dest_dir = tmp_path / "pulled_gcp_bad_crc"
    rc = cli_main(
        [
            "pull",
            "--source",
            "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
            "--dest-dir",
            str(dest_dir),
        ],
        runtime=rt,
    )
    err = capsys.readouterr().err
    assert rc == 1
    assert "crc32c" in err.lower()
    assert not (dest_dir / "transfer_receipt.json").exists()
    assert not (dest_dir / "datasets/billing_detailed/2025-03/part-000.parquet").exists()


def _make_azure_run_objects(tmp_path: Path) -> Dict[str, bytes]:
    staging = tmp_path / "azure_src_staging"
    rel_az = "datasets/usage_actual/2025-03/part-000.parquet"
    write_parquet_from_sql(
        staging / rel_az,
        f"SELECT '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId, "
        "TIMESTAMP '2025-03-10 00:00:00' AS date, "
        "CAST(75.25 AS DECIMAL(18,6)) AS costInBillingCurrency, "
        "'USD' AS billingCurrency",
    )
    pq_bytes = (staging / rel_az).read_bytes()
    handoff_bytes = b"Synthetic Azure handoff instructions\n"

    manifest = make_azure_manifest(
        [
            {
                "name": "usage_actual",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "azure.export.actual_cost.2021_10_01",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
                "row_count": 1,
                "total_bytes": len(pq_bytes),
                "file_count": 1,
                "files": [
                    {
                        "path": rel_az,
                        "period": "2025-03",
                        "bytes": len(pq_bytes),
                        "row_count": 1,
                        "checksum": {
                            "algorithm": "content_md5",
                            "value": _md5_b64(pq_bytes),
                        },
                    }
                ],
            }
        ],
        hyperscaler="azure",
        contract_topology="mca",
    )
    manifest["handoff"] = {
        "destination_uri": "https://examplestorage.blob.core.windows.net/billing/run-synthetic-001",
        "artifacts": ["manifest.json", "handoff.txt"],
        "cleanup_not_performed": True,
    }
    return {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        rel_az: pq_bytes,
    }


@pytest.mark.parametrize("sas_channel", ["file", "stdin", "env_full", "env_query_with_source"])
def test_pull_azure_blob_sas_via_file_stdin_env_redacts_everywhere(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], sas_channel: str
) -> None:
    objects = _make_azure_run_objects(tmp_path)
    base_url = "https://examplestorage.blob.core.windows.net/billing/run-synthetic-001"
    secret_sig = "SyntheticReadOnlySasSig987654"
    sas_query = f"sv=2022-11-02&sp=rl&se=2026-03-08T00:00:00Z&sig={secret_sig}"
    full_sas_url = f"{base_url}?{sas_query}"
    transient_once = {"done": False}

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        assert call.method == "GET"
        assert "x-ms-version" in {k.lower() for k in call.headers}
        assert f"sig={secret_sig}" in call.url
        url_no_q = call.url.split("?", 1)[0]
        assert url_no_q.startswith(base_url + "/")
        rel = url_no_q[len(base_url) + 1 :]
        if rel == "handoff.txt" and not transient_once["done"]:
            transient_once["done"] = True
            return FakeHttpResponse(status=503, body=b"ServiceUnavailable")
        if rel not in objects:
            return FakeHttpResponse(status=404, body=b"BlobNotFound")
        return FakeHttpResponse(
            status=200,
            body=objects[rel],
            headers={"Content-MD5": _md5_b64(objects[rel])},
        )

    dest_dir = tmp_path / f"pulled_azure_{sas_channel}"
    env_map: Dict[str, str] = {}
    stdin_text = ""
    argv = ["pull", "--dest-dir", str(dest_dir)]

    if sas_channel == "file":
        sas_file = tmp_path / "readonly.sas"
        sas_file.write_text(full_sas_url + "\n", encoding="utf-8")
        argv.extend(["--source-sas-file", str(sas_file)])
    elif sas_channel == "stdin":
        stdin_text = full_sas_url + "\n"
        argv.extend(["--source-sas-file", "-"])
    elif sas_channel == "env_full":
        env_map["CUSTOM_AZURE_PULL_SAS"] = full_sas_url
        argv.extend(["--source-sas-env", "CUSTOM_AZURE_PULL_SAS"])
    elif sas_channel == "env_query_with_source":
        env_map["ICO_SOURCE_SAS_URL"] = "?" + sas_query
        argv.extend(["--source", base_url])

    rt = FakePullRuntime(http_handler=handle_http, env=env_map, stdin_text=stdin_text)
    rc = cli_main(argv, runtime=rt)
    captured = capsys.readouterr()
    assert rc == 0, captured.err

    # Retry backoff occurred on the transient 503.
    assert len(rt.sleep_calls) == 1

    # SAS signature & query string must never appear in stdout, stderr, or transfer_receipt.json.
    combined_io = captured.out + captured.err
    assert secret_sig not in combined_io
    assert "sig=" not in combined_io
    assert "sv=2022" not in combined_io

    receipt_path = dest_dir / "transfer_receipt.json"
    receipt_text = receipt_path.read_text(encoding="utf-8")
    assert secret_sig not in receipt_text
    assert "sig=" not in receipt_text
    assert "?" not in receipt_text

    receipt = json.loads(receipt_text)
    assert receipt["schema_version"] == "1.0"
    assert receipt["direction"] == "operator_pull"
    assert receipt["endpoints"] == {
        "source_uri": base_url,
        "dest_dir": str(dest_dir.resolve()),
    }
    assert receipt["run"]["hyperscaler"] == "azure"
    assert receipt["files"][0]["dataset"] == "usage_actual"
    assert receipt["files"][0]["verification_method"] == "bytes+content_md5"
    assert receipt["source_cleanup_not_performed"] is True


def test_pull_azure_error_redacts_sas_and_rejects_http_scheme(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    secret_sig = "NeverLeakThisErrorSig777"
    base_url = "https://examplestorage.blob.core.windows.net/billing/run-synthetic-001"
    full_sas_url = f"{base_url}?sv=2022-11-02&sp=rl&sig={secret_sig}"

    def handle_http_403(call: FakeHttpCall) -> FakeHttpResponse:
        return FakeHttpResponse(
            status=403,
            body=f"AuthorizationFailure for {call.url}".encode("utf-8"),
        )

    rt_403 = FakePullRuntime(
        http_handler=handle_http_403,
        env={"ICO_SOURCE_SAS_URL": full_sas_url},
    )
    dest_err = tmp_path / "pulled_az_403"
    rc = cli_main(["pull", "--dest-dir", str(dest_err)], runtime=rt_403)
    captured = capsys.readouterr()
    assert rc == 1
    assert secret_sig not in captured.err
    assert "sig=" not in captured.err
    assert not (dest_err / "transfer_receipt.json").exists()

    # Plain HTTP (non-HTTPS) Azure SAS URL must be refused with exit 2 and zero HTTP calls.
    rt_http = FakePullRuntime(
        env={"ICO_SOURCE_SAS_URL": f"http://examplestorage.blob.core.windows.net/b/r?sig={secret_sig}"}
    )
    rc_http = cli_main(["pull", "--dest-dir", str(tmp_path / "pulled_az_http")], runtime=rt_http)
    err_http = capsys.readouterr().err
    assert rc_http == 2
    assert secret_sig not in err_http
    assert rt_http.http_calls == []


def test_pull_resume_skips_only_byte_and_checksum_verified_files(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    file_a_rel = "datasets/usage_actual/2025-01/part-000.parquet"
    file_b_rel = "datasets/usage_actual/2025-02/part-000.parquet"
    file_c_rel = "datasets/usage_actual/2025-03/part-000.parquet"

    file_a_bytes = b"PAR1-verified-month-january-payload-0001"
    file_b_bytes = b"PAR1-corrupt-same-size-february-payload2"
    file_c_bytes = b"PAR1-truncated-march-payload-longer-0003"
    handoff_bytes = b"Synthetic resume handoff\n"

    manifest = make_azure_manifest(
        [
            {
                "name": "usage_actual",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "azure.export.actual_cost.2021_10_01",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2025-01", "end_month": "2025-03"},
                "row_count": 3,
                "total_bytes": len(file_a_bytes) + len(file_b_bytes) + len(file_c_bytes),
                "file_count": 3,
                "files": [
                    {
                        "path": file_a_rel,
                        "period": "2025-01",
                        "bytes": len(file_a_bytes),
                        "row_count": 1,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(file_a_bytes)},
                    },
                    {
                        "path": file_b_rel,
                        "period": "2025-02",
                        "bytes": len(file_b_bytes),
                        "row_count": 1,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(file_b_bytes)},
                    },
                    {
                        "path": file_c_rel,
                        "period": "2025-03",
                        "bytes": len(file_c_bytes),
                        "row_count": 1,
                        "checksum": {"algorithm": "sha256", "value": _sha256_hex(file_c_bytes)},
                    },
                ],
            }
        ],
        hyperscaler="azure",
    )
    manifest["handoff"] = {
        "destination_uri": "https://examplestorage.blob.core.windows.net/billing/run-resume-001",
        "artifacts": ["manifest.json", "handoff.txt"],
        "cleanup_not_performed": True,
    }
    objects = {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        file_a_rel: file_a_bytes,
        file_b_rel: file_b_bytes,
        file_c_rel: file_c_bytes,
    }

    dest_dir = tmp_path / "dest_resume"
    # Pre-seed dest_dir:
    # - file_a: exact match (must be skipped!)
    (dest_dir / file_a_rel).parent.mkdir(parents=True, exist_ok=True)
    (dest_dir / file_a_rel).write_bytes(file_a_bytes)
    # - file_b: SAME byte length, different content (must NOT be skipped!)
    (dest_dir / file_b_rel).parent.mkdir(parents=True, exist_ok=True)
    corrupt_b = b"X" * len(file_b_bytes)
    assert len(corrupt_b) == len(file_b_bytes)
    (dest_dir / file_b_rel).write_bytes(corrupt_b)
    # - file_c: truncated (must NOT be skipped!)
    (dest_dir / file_c_rel).parent.mkdir(parents=True, exist_ok=True)
    (dest_dir / file_c_rel).write_bytes(file_c_bytes[:10])

    requested_rels: List[str] = []
    base_url = "https://examplestorage.blob.core.windows.net/billing/run-resume-001"
    sas_url = f"{base_url}?sv=2022-11-02&sp=rl&sig=ResumeSynthSig123"

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        rel = call.url.split("?", 1)[0][len(base_url) + 1 :]
        requested_rels.append(rel)
        return FakeHttpResponse(status=200, body=objects[rel])

    rt = FakePullRuntime(http_handler=handle_http, env={"ICO_SOURCE_SAS_URL": sas_url})
    rc = cli_main(["pull", "--dest-dir", str(dest_dir)], runtime=rt)
    captured = capsys.readouterr()
    assert rc == 0, captured.err

    # file_a was verified locally and skipped; file_b and file_c were re-downloaded.
    assert file_a_rel not in requested_rels
    assert requested_rels == ["manifest.json", file_b_rel, file_c_rel, "handoff.txt"]
    assert (dest_dir / file_a_rel).read_bytes() == file_a_bytes
    assert (dest_dir / file_b_rel).read_bytes() == file_b_bytes
    assert (dest_dir / file_c_rel).read_bytes() == file_c_bytes

    receipt = json.loads((dest_dir / "transfer_receipt.json").read_text(encoding="utf-8"))
    assert receipt["totals"]["dataset_files"] == 3
    assert receipt["totals"]["skipped_verified_files"] == 1
    assert receipt["totals"]["skipped_verified_bytes"] == len(file_a_bytes)
    by_path = {entry["path"]: entry for entry in receipt["files"]}
    assert by_path[file_a_rel]["skipped_verified"] is True
    assert by_path[file_a_rel]["transport"] == "skipped_verified"
    assert by_path[file_a_rel]["dataset"] == "usage_actual"
    assert by_path[file_b_rel]["skipped_verified"] is False
    assert by_path[file_b_rel]["transport"] == "local_pull"
    assert by_path[file_c_rel]["skipped_verified"] is False
    assert by_path[file_c_rel]["transport"] == "local_pull"
    assert by_path["handoff.txt"]["dataset"] is None
    assert by_path["manifest.json"]["dataset"] is None
    assert all(entry["verified"] is True for entry in receipt["files"])


def test_pull_enforces_4_phase_order_and_omits_receipt_on_integrity_or_aux_failure(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_aws_run_objects(tmp_path)
    objects["export.log"] = b"export log line 1\n"
    manifest = json.loads(objects["manifest.json"].decode("utf-8"))
    manifest["handoff"]["artifacts"] = ["manifest.json", "handoff.txt", "export.log"]
    objects["manifest.json"] = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")

    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    dest_dir = tmp_path / "dest_order"
    observed_phases: List[tuple[str, bool, bool, bool]] = []
    prefix = "s3://example-byo-bucket/staging/run-synthetic-001/"

    def handle_ordered(call: FakeCmdCall) -> FakeCmdResult:
        if call.cmd[:3] == ["aws", "sts", "assume-role"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "Credentials": {
                            "AccessKeyId": "SYNTH" + "ACCESSKEY000003",
                            "SecretAccessKey": "synth-secret-key-0003",
                            "SessionToken": "synth-session-token-0003",
                        }
                    }
                ),
            )
        rel = call.cmd[3][len(prefix) :]
        # Record state of dest_dir BEFORE downloading this file.
        observed_phases.append(
            (
                rel,
                (dest_dir / rel_cur).is_file(),
                (dest_dir / "manifest.json").is_file(),
                (dest_dir / "transfer_receipt.json").is_file(),
            )
        )
        dst_path = Path(call.cmd[4])
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        dst_path.write_bytes(objects[rel])
        return FakeCmdResult(returncode=0)

    rc = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_dir),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(cmd_handler=handle_ordered),
    )
    assert rc == 0, capsys.readouterr().err

    # Phase 0: manifest fetched in-memory; Phase 1: dataset downloaded (no manifest/receipt on disk);
    # Phase 2: auxiliary downloaded (dataset already on disk, still no manifest/receipt on disk).
    assert observed_phases == [
        ("manifest.json", False, False, False),
        (rel_cur, False, False, False),
        ("handoff.txt", True, False, False),
        ("export.log", True, False, False),
    ]
    assert (dest_dir / "manifest.json").is_file()
    assert (dest_dir / "transfer_receipt.json").is_file()

    # Now verify failure on auxiliary artifact omits transfer_receipt.json (and removes any stale one).
    broken_objects = dict(objects)
    del broken_objects["export.log"]
    rc_fail = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_dir),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(cmd_handler=_aws_cmd_handler_for_objects(broken_objects)),
    )
    assert rc_fail == 1
    assert not (dest_dir / "transfer_receipt.json").exists()

    # Verify dataset byte mismatch fails exit 1 without transfer_receipt.json.
    bad_bytes_objects = dict(objects)
    bad_bytes_objects[rel_cur] = objects[rel_cur] + b"extra-corrupt-bytes"
    dest_bad = tmp_path / "dest_bad_bytes"
    rc_bad = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(dest_bad),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(cmd_handler=_aws_cmd_handler_for_objects(bad_bytes_objects)),
    )
    err_bad = capsys.readouterr().err
    assert rc_bad == 1
    assert "byte" in err_bad.lower()
    assert not (dest_bad / "transfer_receipt.json").exists()
    assert not (dest_bad / rel_cur).exists()


def test_pull_handles_zero_byte_file_and_receipt_out_copy(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rel_empty = "datasets/commitment_inventory/2025-03/empty.jsonl"
    empty_bytes = b""
    manifest = make_azure_manifest(
        [
            {
                "name": "commitment_inventory",
                "kind": "commitments",
                "billing_basis": None,
                "invoice_reconcilable": False,
                "schema_profile": "azure.commitment.inventory.v2",
                "format": "jsonl",
                "compression": "none",
                "status": "complete",
                "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
                "row_count": 0,
                "total_bytes": 0,
                "file_count": 1,
                "files": [
                    {
                        "path": rel_empty,
                        "period": "2025-03",
                        "bytes": 0,
                        "row_count": 0,
                        "checksum": {"algorithm": "sha256", "value": _sha256_hex(empty_bytes)},
                    }
                ],
            }
        ],
        hyperscaler="azure",
    )
    manifest["handoff"] = {
        "destination_uri": "https://examplestorage.blob.core.windows.net/billing/run-empty-001",
        "artifacts": ["manifest.json"],
        "cleanup_not_performed": True,
    }
    objects = {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        rel_empty: empty_bytes,
    }
    base_url = "https://examplestorage.blob.core.windows.net/billing/run-empty-001"
    sas_url = f"{base_url}?sv=2022-11-02&sp=rl&sig=ZeroByteSynthSig123"

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        rel = call.url.split("?", 1)[0][len(base_url) + 1 :]
        return FakeHttpResponse(status=200, body=objects[rel])

    dest_dir = tmp_path / "dest_zero"
    receipt_copy = tmp_path / "copies" / "my_receipt.json"
    rc = cli_main(
        ["pull", "--dest-dir", str(dest_dir), "--receipt-out", str(receipt_copy)],
        runtime=FakePullRuntime(http_handler=handle_http, env={"ICO_SOURCE_SAS_URL": sas_url}),
    )
    assert rc == 0, capsys.readouterr().err
    assert (dest_dir / rel_empty).is_file()
    assert (dest_dir / rel_empty).stat().st_size == 0
    assert receipt_copy.is_file()
    assert receipt_copy.read_text(encoding="utf-8") == (dest_dir / "transfer_receipt.json").read_text(
        encoding="utf-8"
    )


def test_pulled_azure_and_aws_runs_feed_directly_into_existing_bridge_reconciliation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # 1. Azure SAS pull -> existing ico-bridge reconciliation end-to-end
    az_objects = _make_azure_run_objects(tmp_path)
    base_url = "https://examplestorage.blob.core.windows.net/billing/run-synthetic-001"
    sas_url = f"{base_url}?sv=2022-11-02&sp=rl&sig=E2eAzureSynthSig001"

    def handle_az_http(call: FakeHttpCall) -> FakeHttpResponse:
        rel = call.url.split("?", 1)[0][len(base_url) + 1 :]
        return FakeHttpResponse(status=200, body=az_objects[rel])

    az_dest = tmp_path / "e2e_az_pulled"
    rc_pull_az = cli_main(
        ["pull", "--dest-dir", str(az_dest)],
        runtime=FakePullRuntime(http_handler=handle_az_http, env={"ICO_SOURCE_SAS_URL": sas_url}),
    )
    assert rc_pull_az == 0, capsys.readouterr().err

    az_out = tmp_path / "e2e_az_reconciled"
    rc_bridge_az = cli_main(
        ["--manifest", str(az_dest / "manifest.json"), "--output-dir", str(az_out)]
    )
    assert rc_bridge_az == 0, capsys.readouterr().err
    assert (az_out / "azure_usage_actual_v1_compat.csv").is_file()
    az_summary = json.loads((az_out / "reconciliation_summary.json").read_text(encoding="utf-8"))
    assert az_summary["hyperscaler"] == "azure"
    assert az_summary["outputs"][0]["row_count"] == 1
    assert az_summary["outputs"][0]["total_cost"] == "75.250000000"

    # 2. AWS S3 cross-account pull -> existing ico-bridge reconciliation end-to-end
    aws_objects = _make_aws_run_objects(tmp_path)
    aws_dest = tmp_path / "e2e_aws_pulled"
    rc_pull_aws = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--dest-dir",
            str(aws_dest),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(cmd_handler=_aws_cmd_handler_for_objects(aws_objects)),
    )
    assert rc_pull_aws == 0, capsys.readouterr().err

    aws_out = tmp_path / "e2e_aws_reconciled"
    rc_bridge_aws = cli_main(
        ["--manifest", str(aws_dest / "manifest.json"), "--output-dir", str(aws_out)]
    )
    assert rc_bridge_aws == 0, capsys.readouterr().err
    aws_summary = json.loads((aws_out / "reconciliation_summary.json").read_text(encoding="utf-8"))
    assert aws_summary["hyperscaler"] == "aws"
    assert aws_summary["dataset_actions"]["cur2"] == "validated_cur_parquet"


def _read_pyproject_dependencies(pyproject_path: Path) -> List[str]:
    text = pyproject_path.read_text(encoding="utf-8")
    if tomllib is not None:
        return list(tomllib.loads(text)["project"]["dependencies"])
    section_match = re.search(r"(?ms)^\[project\]\s*(.*?)(?=^\[|\Z)", text)
    assert section_match is not None, "Missing [project] section in pyproject.toml"
    deps_match = re.search(r"(?ms)^dependencies\s*=\s*(\[.*?\])", section_match.group(1))
    assert deps_match is not None, "Missing dependencies array in [project]"
    return list(ast.literal_eval(deps_match.group(1)))


def test_pull_missing_manifest_exits_2_across_clouds_and_auth_errors_exit_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # 1. Azure Blob 404 / BlobNotFound -> exit 2
    base_url = "https://examplestorage.blob.core.windows.net/billing/run-missing-001"
    secret_sig = "MissingManifestSecretSig123"
    sas_url = f"{base_url}?sv=2022-11-02&sp=rl&sig={secret_sig}"
    az_dest = tmp_path / "az_missing"
    rc_az_404 = cli_main(
        ["pull", "--dest-dir", str(az_dest)],
        runtime=FakePullRuntime(
            http_handler=lambda _call: FakeHttpResponse(
                status=404,
                body=b"<Error><Code>BlobNotFound</Code><Message>The specified blob does not exist.</Message></Error>",
            ),
            env={"ICO_SOURCE_SAS_URL": sas_url},
        ),
    )
    az_404_io = capsys.readouterr()
    assert rc_az_404 == 2
    assert secret_sig not in (az_404_io.out + az_404_io.err)
    assert not (az_dest / "transfer_receipt.json").exists()

    # 2. AWS S3 NoSuchKey -> exit 2
    aws_dest = tmp_path / "aws_missing"
    rc_aws_missing = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-missing-001",
            "--dest-dir",
            str(aws_dest),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(
            cmd_handler=_aws_cmd_handler_for_objects(
                {}, prefix="s3://example-byo-bucket/staging/run-missing-001/"
            )
        ),
    )
    _ = capsys.readouterr()
    assert rc_aws_missing == 2
    assert not (aws_dest / "transfer_receipt.json").exists()

    # 3. GCP GCS not-found / matched no objects -> exit 2
    gcp_dest = tmp_path / "gcp_missing"
    rc_gcp_missing = cli_main(
        [
            "pull",
            "--source",
            "gs://example-byo-bucket/staging/run-missing-001",
            "--dest-dir",
            str(gcp_dest),
            "--gcp-impersonate-service-account",
            SYNTH_GCP_SA,
        ],
        runtime=FakePullRuntime(
            cmd_handler=lambda _call: FakeCmdResult(
                returncode=1,
                stderr=(
                    "ERROR: (gcloud.storage.cp) The following URLs matched no objects or files:\n"
                    "gs://example-byo-bucket/staging/run-missing-001/manifest.json\n"
                ),
            )
        ),
    )
    _ = capsys.readouterr()
    assert rc_gcp_missing == 2
    assert not (gcp_dest / "transfer_receipt.json").exists()

    # 4. Invalid JSON in remote manifest.json -> exit 2
    invalid_dest = tmp_path / "az_invalid_json"
    rc_invalid_json = cli_main(
        ["pull", "--dest-dir", str(invalid_dest)],
        runtime=FakePullRuntime(
            http_handler=lambda _call: FakeHttpResponse(status=200, body=b"{not-valid-json"),
            env={"ICO_SOURCE_SAS_URL": sas_url},
        ),
    )
    invalid_err = capsys.readouterr().err
    assert rc_invalid_json == 2
    assert "invalid json" in invalid_err.lower()
    assert not (invalid_dest / "transfer_receipt.json").exists()

    # 5. Auth / 403 failures still exit 1 (Azure 403, AWS 403, AWS STS failure, GCP 403)
    az_403_dest = tmp_path / "az_403"
    rc_az_403 = cli_main(
        ["pull", "--dest-dir", str(az_403_dest)],
        runtime=FakePullRuntime(
            http_handler=lambda _call: FakeHttpResponse(
                status=403,
                body=b"<Error><Code>AuthorizationFailure</Code></Error>",
            ),
            env={"ICO_SOURCE_SAS_URL": sas_url},
        ),
    )
    az_403_io = capsys.readouterr()
    assert rc_az_403 == 1
    assert secret_sig not in (az_403_io.out + az_403_io.err)
    assert not (az_403_dest / "transfer_receipt.json").exists()

    aws_403_dest = tmp_path / "aws_403"
    def handle_aws_403(call: FakeCmdCall) -> FakeCmdResult:
        if call.cmd[:3] == ["aws", "sts", "assume-role"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "Credentials": {
                            "AccessKeyId": "SYNTH" + "ACCESSKEY000009",
                            "SecretAccessKey": "synth-secret-key-0009",
                            "SessionToken": "synth-session-token-0009",
                        }
                    }
                ),
            )
        return FakeCmdResult(
            returncode=1,
            stderr="fatal error: An error occurred (403) when calling the HeadObject operation: Forbidden",
        )

    rc_aws_403 = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-forbidden-001",
            "--dest-dir",
            str(aws_403_dest),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(cmd_handler=handle_aws_403),
    )
    _ = capsys.readouterr()
    assert rc_aws_403 == 1

    aws_sts_dest = tmp_path / "aws_sts_fail"
    rc_aws_sts = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-sts-fail-001",
            "--dest-dir",
            str(aws_sts_dest),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=FakePullRuntime(
            cmd_handler=lambda _call: FakeCmdResult(
                returncode=254,
                stderr="An error occurred (AccessDenied) when calling the AssumeRole operation: Role does not exist",
            )
        ),
    )
    _ = capsys.readouterr()
    assert rc_aws_sts == 1

    gcp_403_dest = tmp_path / "gcp_403"
    rc_gcp_403 = cli_main(
        [
            "pull",
            "--source",
            "gs://example-byo-bucket/staging/run-forbidden-001",
            "--dest-dir",
            str(gcp_403_dest),
            "--gcp-impersonate-service-account",
            SYNTH_GCP_SA,
        ],
        runtime=FakePullRuntime(
            cmd_handler=lambda _call: FakeCmdResult(
                returncode=1,
                stderr="ERROR: (gcloud.storage.cp) HTTPError 403: Caller does not have storage.objects.get access.",
            )
        ),
    )
    _ = capsys.readouterr()
    assert rc_gcp_403 == 1


def test_pull_subprocess_cli_help_sig_refusal_and_zero_new_pip_dependencies(
    tmp_path: Path,
) -> None:
    # Subprocess --help discovers pull subcommand and preserves --version.
    help_root = subprocess.run(
        [sys.executable, "-m", "ico_bridge", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert help_root.returncode == 0
    assert "pull" in help_root.stdout

    help_pull = subprocess.run(
        [sys.executable, "-m", "ico_bridge", "pull", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert help_pull.returncode == 0
    assert "--aws-external-id" in help_pull.stdout
    assert "--gcp-impersonate-service-account" in help_pull.stdout
    assert "--source-sas-file" in help_pull.stdout

    # Subprocess raw ?sig= refusal exits 2 without echoing the secret.
    secret_sig = "SubprocessSecretSigXYZ"
    bad_sig = subprocess.run(
        [
            sys.executable,
            "-m",
            "ico_bridge",
            "pull",
            "--source",
            f"https://examplestorage.blob.core.windows.net/billing/run-1?sig={secret_sig}",
            "--dest-dir",
            str(tmp_path / "unused"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_sig.returncode == 2
    assert secret_sig not in bad_sig.stdout
    assert secret_sig not in bad_sig.stderr

    # Zero new runtime pip dependencies in bridge/pyproject.toml (DuckDB only).
    pyproject_path = Path(__file__).resolve().parent.parent / "pyproject.toml"
    assert _read_pyproject_dependencies(pyproject_path) == ["duckdb>=1.1.0"]
