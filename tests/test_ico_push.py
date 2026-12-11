# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Seam tests for scripts/ico_push.sh at the main(argv, runtime) and CLI boundary."""

import base64
import contextlib
import hashlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import urllib.parse
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

from tests.harness import FakeRuntime, HttpResponse, load_embedded_python

REPO_ROOT = Path(__file__).resolve().parent.parent
PUSH_SCRIPT = REPO_ROOT / "scripts" / "ico_push.sh"

SYNTH_SAS_QUERY = "sv=2020-10-02&sp=rcw&sr=c&se=2026-12-31T00:00:00Z&sig=syntheticSigToken123"
SYNTH_TARGET_BASE = "https://examplestorage.blob.core.windows.net/landing"
SYNTH_TARGET_SAS = f"{SYNTH_TARGET_BASE}?{SYNTH_SAS_QUERY}"


def _b64_md5(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _make_direct_run(
    root: Path,
    *,
    hyperscaler: str = "azure",
    run_id: str = "20260101T000000Z-example",
    status: str = "complete",
    is_channel_partner: bool = False,
    commercial_pricing_valid: bool = True,
    dry_run: bool = False,
    dataset_files: Optional[List[Tuple[str, str, bytes, str]]] = None,
    auxiliary_files: Optional[Dict[str, bytes]] = None,
    manifest_overrides: Optional[Dict[str, Any]] = None,
) -> Path:
    """Create a synthetic local direct-mode v2 run directory and return its path."""
    run_dir = root / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    if dataset_files is None:
        dataset_files = [
            (
                "usage_actual",
                "datasets/usage_actual/2025-01/part-0000.csv.gz",
                b"synthetic-usage-payload-0001",
                "sha256",
            )
        ]

    if auxiliary_files is None:
        auxiliary_files = {
            "handoff.txt": b"Handoff instructions\n",
            "export.log": b"2026-01-01T00:00:00Z complete\n",
        }

    schema_profile_by_hs = {
        "azure": "azure.direct.actual_cost.v2",
        "aws": "aws.cur2.v1",
        "gcp": "gcp.billing.detailed.v2",
    }

    datasets_by_name: Dict[str, List[Dict[str, Any]]] = {}
    for ds_name, rel_path, payload, algo in dataset_files:
        file_path = run_dir / rel_path
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(payload)
        checksum_val = _b64_md5(payload) if algo == "content_md5" else _sha256_hex(payload)
        datasets_by_name.setdefault(ds_name, []).append(
            {
                "path": rel_path,
                "period": "2025-01",
                "bytes": len(payload),
                "row_count": 10 if payload else 0,
                "checksum": {"algorithm": algo, "value": checksum_val},
            }
        )

    datasets: List[Dict[str, Any]] = []
    for ds_name, files_list in datasets_by_name.items():
        datasets.append(
            {
                "name": ds_name,
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": schema_profile_by_hs.get(hyperscaler, "azure.direct.actual_cost.v2"),
                "format": "csv",
                "compression": "gzip",
                "status": "complete",
                "window_covered": {"start_month": "2025-01", "end_month": "2025-01"},
                "row_count": sum(f["row_count"] for f in files_list),
                "total_bytes": sum(f["bytes"] for f in files_list),
                "file_count": len(files_list),
                "files": files_list,
            }
        )

    handoff_artifacts = ["manifest.json"]
    for aux_name, aux_bytes in auxiliary_files.items():
        aux_path = run_dir / aux_name
        aux_path.parent.mkdir(parents=True, exist_ok=True)
        aux_path.write_bytes(aux_bytes)
        handoff_artifacts.append(aux_name)

    manifest: Dict[str, Any] = {
        "schema_version": "2.0",
        "status": status,
        "customer_id": "customer",
        "hyperscaler": hyperscaler,
        "tool": {
            "name": f"{hyperscaler}_collect.sh",
            "version": "2.0.0",
            "run_id": run_id,
            "mode": "direct",
            "dry_run": dry_run,
            "started_at": "2026-01-01T00:00:00Z",
            "completed_at": "2026-01-01T00:05:00Z",
        },
        "scope": {
            "contract_topology": "mca_direct",
            "is_channel_partner": is_channel_partner,
            "commercial_pricing_valid": commercial_pricing_valid,
            "currency_codes": ["USD"],
            "billing_account_id": "00000000-0000-0000-0000-000000000000",
        },
        "requested_window": {
            "start_month": "2025-01",
            "end_month": "2025-01",
            "months": 1,
            "include_current_month": False,
        },
        "actual_coverage": {
            "usage_start_month": "2025-01",
            "usage_end_month": "2025-01",
            "covered_months": ["2025-01"],
            "missing_months": [],
        },
        "datasets": datasets,
        "control_totals": None,
        "limitations": [],
        "coverage_gaps": [],
        "reconciliation_hints": {
            "invoice_tie_dataset": "usage_actual",
            "invoice_tie_formula": "SUM(CostInBillingCurrency)",
            "anti_double_count_rules": [],
            "notes": [],
        },
        "handoff": {
            "destination_uri": str(run_dir),
            "artifacts": handoff_artifacts,
            "cleanup_not_performed": True,
        },
    }
    if manifest_overrides:
        manifest.update(manifest_overrides)

    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return run_dir


class FakeAzureBlobTarget:
    """In-memory Azure Blob Storage REST emulator for Put Block / Put Block List / Put Blob / HEAD."""

    def __init__(
        self,
        *,
        base_url: str = SYNTH_TARGET_BASE,
        allow_head: bool = True,
        head_403_error_code: str = "AuthorizationPermissionMismatch",
        transient_failures: Optional[Dict[Tuple[str, str], List[int]]] = None,
        fail_on_path: Optional[str] = None,
        omit_head_md5_suffixes: Tuple[str, ...] = (),
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.allow_head = allow_head
        self.head_403_error_code = head_403_error_code
        self.transient_failures: Dict[Tuple[str, str], List[int]] = {
            k: list(v) for k, v in (transient_failures or {}).items()
        }
        self.fail_on_path = fail_on_path
        self.omit_head_md5_suffixes = omit_head_md5_suffixes
        self.staged_blocks: Dict[str, Dict[str, bytes]] = {}
        self.blobs: Dict[str, bytes] = {}
        self.blob_md5: Dict[str, Optional[str]] = {}
        self.blob_metadata: Dict[str, Dict[str, str]] = {}
        self.blob_content_types: Dict[str, str] = {}
        self.commit_order: List[str] = []
        self.operations: List[Tuple[str, str, Optional[str]]] = []

    def seed_blob(
        self,
        rel_path: str,
        data: bytes,
        *,
        content_md5: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None,
    ) -> None:
        self.blobs[rel_path] = data
        self.blob_md5[rel_path] = content_md5
        self.blob_metadata[rel_path] = dict(metadata or {})

    def _rel_path(self, url: str) -> Tuple[str, Dict[str, List[str]]]:
        parsed = urllib.parse.urlsplit(url)
        base_parsed = urllib.parse.urlsplit(self.base_url)
        if parsed.scheme != base_parsed.scheme or parsed.netloc != base_parsed.netloc:
            raise AssertionError(f"Unexpected host in URL: {url}")
        prefix = base_parsed.path.rstrip("/") + "/"
        if not parsed.path.startswith(prefix):
            raise AssertionError(f"Path {parsed.path!r} outside target base {prefix!r}")
        rel = urllib.parse.unquote(parsed.path[len(prefix) :])
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        return rel, qs

    def handle(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> HttpResponse:
        del timeout
        hdrs = {k.lower(): v for k, v in (headers or {}).items()}
        rel, qs = self._rel_path(url)
        comp = qs.get("comp", [None])[0]
        self.operations.append((method, rel, comp))

        # Verify SAS signature is present on every Azure request
        if "sig" not in qs or not qs["sig"][0]:
            return HttpResponse(403, b"Missing SAS signature", {"x-ms-error-code": "AuthenticationFailed"})

        # Optional deterministic failure injection
        for key in ((method, rel), (method, "*")):
            queue = self.transient_failures.get(key)
            if queue:
                status = queue.pop(0)
                return HttpResponse(status, f"Injected transient {status}".encode("utf-8"), {})

        if self.fail_on_path and rel.endswith(self.fail_on_path) and method == "PUT":
            return HttpResponse(500, b"Injected permanent server failure", {})

        if method == "HEAD":
            if not self.allow_head:
                return HttpResponse(
                    403,
                    b"HEAD forbidden on write-only SAS",
                    {"x-ms-error-code": self.head_403_error_code},
                )
            if rel not in self.blobs:
                return HttpResponse(404, b"", {"x-ms-error-code": "BlobNotFound"})
            resp_headers = {"Content-Length": str(len(self.blobs[rel]))}
            omit_md5 = any(rel.endswith(suf) for suf in self.omit_head_md5_suffixes)
            if not omit_md5 and self.blob_md5.get(rel):
                resp_headers["Content-MD5"] = str(self.blob_md5[rel])
            for mk, mv in self.blob_metadata.get(rel, {}).items():
                resp_headers[f"x-ms-meta-{mk}"] = mv
            return HttpResponse(200, b"", resp_headers)

        if method == "PUT":
            payload = body or b""
            if comp == "block":
                block_id = qs.get("blockid", [""])[0]
                if not block_id:
                    return HttpResponse(400, b"Missing blockid", {})
                req_md5 = hdrs.get("content-md5")
                if req_md5 and req_md5 != _b64_md5(payload):
                    return HttpResponse(400, b"Block Content-MD5 mismatch", {})
                self.staged_blocks.setdefault(rel, {})[block_id] = payload
                return HttpResponse(201, b"", {"Content-MD5": _b64_md5(payload)})

            if comp == "blocklist":
                root = ET.fromstring(payload.decode("utf-8"))
                staged = self.staged_blocks.get(rel, {})
                assembled = bytearray()
                block_ids = [el.text or "" for el in root.findall("Latest")]
                if not block_ids:
                    return HttpResponse(400, b"Empty BlockList", {})
                lengths = {len(bid) for bid in block_ids}
                if len(lengths) != 1:
                    return HttpResponse(400, b"Block IDs must have equal length", {})
                for bid in block_ids:
                    if bid not in staged:
                        return HttpResponse(400, f"Unknown block id {bid}".encode("utf-8"), {})
                    assembled.extend(staged[bid])
                final_bytes = bytes(assembled)
                self.blobs[rel] = final_bytes
                self.blob_md5[rel] = hdrs.get("x-ms-blob-content-md5")
                self.blob_metadata[rel] = {
                    k[len("x-ms-meta-") :]: v
                    for k, v in hdrs.items()
                    if k.startswith("x-ms-meta-")
                }
                self.blob_content_types[rel] = hdrs.get("x-ms-blob-content-type", "")
                self.commit_order.append(rel)
                return HttpResponse(201, b"", {})

            # Put Blob (zero-byte or small atomic metadata blob)
            if hdrs.get("x-ms-blob-type") != "BlockBlob":
                return HttpResponse(400, b"Missing x-ms-blob-type: BlockBlob", {})
            req_md5 = hdrs.get("content-md5")
            if req_md5 and req_md5 != _b64_md5(payload):
                return HttpResponse(400, b"Blob Content-MD5 mismatch", {})
            self.blobs[rel] = payload
            self.blob_md5[rel] = req_md5
            self.blob_metadata[rel] = {
                k[len("x-ms-meta-") :]: v
                for k, v in hdrs.items()
                if k.startswith("x-ms-meta-")
            }
            self.blob_content_types[rel] = hdrs.get("content-type", "")
            self.commit_order.append(rel)
            return HttpResponse(201, b"", {})

        return HttpResponse(405, b"Method Not Allowed", {})


def _invoke(mod: Any, argv: List[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = mod.main(argv, runtime=runtime)
    return rc, out.getvalue(), err.getvalue()


class IcoPushCliAndCredentialSecurityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_version_flag_outputs_version_and_exits_zero(self) -> None:
        rt = FakeRuntime()
        rc, stdout, stderr = _invoke(self.mod, ["--version"], rt)
        self.assertEqual(rc, 0)
        self.assertIn("2.0.0", stdout)
        self.assertEqual(stderr, "")
        self.assertEqual(rt.http_calls, [])

    def test_refuses_any_cli_arg_containing_raw_sig_with_exit_2_and_zero_leakage(self) -> None:
        cases = [
            ["--source", "/tmp/run", "--target-sas", SYNTH_TARGET_SAS],
            ["--source", "/tmp/run", "--target-sas-file", SYNTH_TARGET_SAS],
            ["--source", "/tmp/run", f"https://examplestorage.blob.core.windows.net/c?sig=syntheticLeak999"],
        ]
        for argv in cases:
            with self.subTest(argv=argv):
                rt = FakeRuntime()
                rc, stdout, stderr = _invoke(self.mod, argv, rt)
                self.assertEqual(rc, 2)
                self.assertEqual(rt.http_calls, [])
                combined = stdout + "\n" + stderr
                self.assertNotIn("syntheticSigToken123", combined)
                self.assertNotIn("syntheticLeak999", combined)
                self.assertNotIn("sv=2020-10-02", combined)

    def test_missing_target_sas_in_non_interactive_mode_exits_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir))
            rt = FakeRuntime(tty=False)
            rc, stdout, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(rt.http_calls, [])
            self.assertIn("target", (stdout + stderr).lower())

    def test_rejects_non_https_or_unsigned_target_sas_with_exit_2_and_redacts_query(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir))
            for bad_sas in (
                "http://examplestorage.blob.core.windows.net/landing?sv=2020-10-02&sig=syntheticHttpLeak",
                "https://examplestorage.blob.core.windows.net/landing?sv=2020-10-02&sp=rcw",
            ):
                with self.subTest(bad_sas=bad_sas):
                    rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": bad_sas})
                    rc, stdout, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
                    self.assertEqual(rc, 2)
                    self.assertEqual(rt.http_calls, [])
                    combined = stdout + "\n" + stderr
                    self.assertNotIn("syntheticHttpLeak", combined)
                    self.assertNotIn("sv=2020-10-02", combined)

    def test_accepts_target_sas_via_file_stdin_env_and_hidden_tty_prompt_with_redaction(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            run_dir = _make_direct_run(root)
            sas_file = root / "target.sas"
            sas_file.write_text(SYNTH_TARGET_SAS + "\n", encoding="utf-8")

            channels = [
                ("file", ["--source", str(run_dir), "--target-sas-file", str(sas_file), "--dry-run"], FakeRuntime),
                ("stdin", ["--source", str(run_dir), "--target-sas-file", "-", "--dry-run"], FakeRuntime),
                ("env", ["--source", str(run_dir), "--dry-run"], FakeRuntime),
                ("tty_prompt", ["--source", str(run_dir), "--dry-run"], FakeRuntime),
            ]
            for name, argv, _ in channels:
                with self.subTest(channel=name):
                    target = FakeAzureBlobTarget()
                    kwargs: Dict[str, Any] = {"http_handler": target.handle}
                    if name == "stdin":
                        kwargs["stdin_text"] = SYNTH_TARGET_SAS + "\n"
                    elif name == "env":
                        kwargs["env"] = {"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS}
                    elif name == "tty_prompt":
                        kwargs["tty"] = True
                        kwargs["secret_prompt_responses"] = [SYNTH_TARGET_SAS]
                    rt = FakeRuntime(**kwargs)
                    rc, stdout, stderr = _invoke(self.mod, argv, rt)
                    self.assertEqual(rc, 0, f"channel={name} stderr={stderr}")
                    combined = stdout + "\n" + stderr
                    self.assertNotIn("syntheticSigToken123", combined)
                    self.assertNotIn("sv=2020-10-02", combined)
                    self.assertNotIn("?sig=", combined)
                    self.assertIn(SYNTH_TARGET_BASE, combined)
                    if name == "tty_prompt":
                        self.assertEqual(len(rt.secret_prompts), 1)


class IcoPushManifestAndPolicyGatesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_hard_fails_exit_2_on_invalid_or_unsupported_manifest(self) -> None:
        cases = [
            ("unsupported_schema_version", {"schema_version": "1.0"}),
            ("invalid_hyperscaler", {"hyperscaler": "oracle"}),
            ("missing_datasets", {"datasets": "not-a-list"}),
            (
                "invalid_run_id_traversal",
                {
                    "tool": {
                        "name": "azure_collect.sh",
                        "version": "2.0.0",
                        "run_id": "../escape",
                        "mode": "direct",
                        "dry_run": False,
                        "started_at": "2026-01-01T00:00:00Z",
                        "completed_at": "2026-01-01T00:05:00Z",
                    }
                },
            ),
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            for label, overrides in cases:
                with self.subTest(case=label):
                    run_dir = _make_direct_run(root / label, manifest_overrides=overrides)
                    rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
                    rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
                    self.assertEqual(rc, 2)
                    self.assertEqual(rt.http_calls, [])

            # Malformed JSON
            bad_json_dir = root / "bad_json"
            bad_json_dir.mkdir()
            (bad_json_dir / "manifest.json").write_text("{broken json", encoding="utf-8")
            rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
            rc, _, _ = _invoke(self.mod, ["--source", str(bad_json_dir), "--dry-run"], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(rt.http_calls, [])

            # Cross-hyperscaler schema_profile
            cross_dir = _make_direct_run(root / "cross_profile", hyperscaler="azure")
            manifest = json.loads((cross_dir / "manifest.json").read_text(encoding="utf-8"))
            manifest["datasets"][0]["schema_profile"] = "aws.cur2.v1"
            (cross_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
            rc, _, _ = _invoke(self.mod, ["--source", str(cross_dir), "--dry-run"], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(rt.http_calls, [])

    def test_hard_fails_exit_2_on_path_traversal_and_out_of_prefix_paths(self) -> None:
        bad_dataset_paths = [
            "../outside.csv.gz",
            "/datasets/usage_actual/2025-01/part-0000.csv.gz",
            "datasets/usage_actual/../other/part-0000.csv.gz",
            "datasets/wrong_dataset/2025-01/part-0000.csv.gz",
            "datasets/usage_actual/",
            "datasets\\usage_actual\\2025-01\\part-0000.csv.gz",
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            for idx, bad_path in enumerate(bad_dataset_paths):
                with self.subTest(dataset_path=bad_path):
                    run_dir = _make_direct_run(root / f"ds_{idx}")
                    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
                    manifest["datasets"][0]["files"][0]["path"] = bad_path
                    (run_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
                    rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
                    rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
                    self.assertEqual(rc, 2)
                    self.assertEqual(rt.http_calls, [])

            for idx, bad_aux in enumerate(("../escape.txt", "/etc/passwd", "transfer_receipt.json")):
                with self.subTest(aux_path=bad_aux):
                    run_dir = _make_direct_run(root / f"aux_{idx}")
                    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
                    manifest["handoff"]["artifacts"].append(bad_aux)
                    (run_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
                    rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
                    rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
                    self.assertEqual(rc, 2)
                    self.assertEqual(rt.http_calls, [])

    def test_hard_fails_exit_2_on_blocked_and_dry_run_manifests(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            for label, kwargs in (
                ("blocked", {"status": "blocked"}),
                ("dry_run_status", {"status": "dry_run"}),
                ("tool_dry_run_flag", {"status": "complete", "dry_run": True}),
            ):
                with self.subTest(case=label):
                    run_dir = _make_direct_run(root / label, **kwargs)
                    rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
                    # Even with --allow-partial and --allow-channel-partner, blocked/dry_run MUST hard-fail!
                    rc, _, _ = _invoke(
                        self.mod,
                        [
                            "--source",
                            str(run_dir),
                            "--allow-partial",
                            "--allow-channel-partner",
                            "--dry-run",
                        ],
                        rt,
                    )
                    self.assertEqual(rc, 2)
                    self.assertEqual(rt.http_calls, [])

    def test_partial_gate_refuses_without_flag_and_supports_flag_or_tty_confirmation(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir), status="partial")

            # Non-TTY without --allow-partial -> exit 2
            rt = FakeRuntime(tty=False, env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
            rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(rt.http_calls, [])

            # TTY with --non-interactive -> exit 2 (never prompts)
            rt = FakeRuntime(
                tty=True, prompt_responses=["y"], env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS}
            )
            rc, _, _ = _invoke(
                self.mod, ["--source", str(run_dir), "--non-interactive", "--dry-run"], rt
            )
            self.assertEqual(rc, 2)
            self.assertEqual(rt.prompts, [])

            # TTY declines -> exit 2
            rt = FakeRuntime(
                tty=True, prompt_responses=["n"], env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS}
            )
            rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(len(rt.prompts), 1)
            self.assertEqual(rt.http_calls, [])

            # TTY confirms -> proceeds
            target = FakeAzureBlobTarget()
            rt = FakeRuntime(
                tty=True,
                prompt_responses=["yes"],
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
            self.assertEqual(rc, 0)
            self.assertEqual(len(rt.prompts), 1)

            # Non-TTY with --allow-partial -> proceeds
            target2 = FakeAzureBlobTarget()
            rt = FakeRuntime(
                tty=False,
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target2.handle,
            )
            rc, _, _ = _invoke(
                self.mod, ["--source", str(run_dir), "--allow-partial", "--dry-run"], rt
            )
            self.assertEqual(rc, 0)

    def test_channel_partner_gate_refuses_without_flag_and_supports_flag_or_tty_confirmation(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(
                Path(tmpdir),
                is_channel_partner=True,
                commercial_pricing_valid=False,
            )

            # Non-TTY without --allow-channel-partner -> exit 2
            rt = FakeRuntime(tty=False, env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
            rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(rt.http_calls, [])

            # TTY declines -> exit 2
            rt = FakeRuntime(
                tty=True, prompt_responses=["n"], env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS}
            )
            rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
            self.assertEqual(rc, 2)
            self.assertEqual(len(rt.prompts), 1)

            # TTY confirms -> proceeds
            target = FakeAzureBlobTarget()
            rt = FakeRuntime(
                tty=True,
                prompt_responses=["y"],
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, _, _ = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt)
            self.assertEqual(rc, 0)

            # Non-TTY with --allow-channel-partner -> proceeds
            target2 = FakeAzureBlobTarget()
            rt = FakeRuntime(
                tty=False,
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target2.handle,
            )
            rc, _, _ = _invoke(
                self.mod,
                ["--source", str(run_dir), "--allow-channel-partner", "--dry-run"],
                rt,
            )
            self.assertEqual(rc, 0)


class IcoPushStreamingTransferAndReceiptTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_four_phase_streaming_multiblock_zerobyte_receipt_and_no_source_delete(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            large_payload = (b"0123456789abcdef" * 65536) * 2 + b"tail-chunk-bytes"  # > 2 MiB
            small_payload = b"small-md5-dataset-payload"
            empty_payload = b""
            run_id = "20260101T000000Z-example"
            run_dir = _make_direct_run(
                root,
                hyperscaler="aws",
                run_id=run_id,
                status="partial",
                is_channel_partner=True,
                commercial_pricing_valid=False,
                dataset_files=[
                    ("usage_actual", "datasets/usage_actual/2025-01/part-0000.csv.gz", large_payload, "sha256"),
                    ("usage_actual", "datasets/usage_actual/2025-01/part-0001.csv.gz", small_payload, "content_md5"),
                    ("usage_actual", "datasets/usage_actual/2025-01/part-empty.csv.gz", empty_payload, "sha256"),
                ],
                auxiliary_files={
                    "handoff.txt": b"handoff-body\n",
                    "export.log": b"log-body\n",
                },
            )
            # Orphaned file on disk must NEVER be uploaded
            (run_dir / "datasets" / "usage_actual" / "2025-01" / "orphan.tmp").write_bytes(b"ignore-me")
            receipt_out = root / "out" / "local_receipt.json"

            target = FakeAzureBlobTarget(allow_head=True)
            rt = FakeRuntime(
                now_epoch=1700000000.0,
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, stdout, stderr = _invoke(
                self.mod,
                [
                    "--source",
                    str(run_dir),
                    "--allow-partial",
                    "--allow-channel-partner",
                    "--block-size-mb",
                    "1",
                    "--receipt-out",
                    str(receipt_out),
                ],
                rt,
            )
            self.assertEqual(rc, 0, f"stderr={stderr}")

            # Verify tenant isolation layout: <hyperscaler>/<run_id>/... (never manifest.customer_id)
            prefix = f"aws/{run_id}"
            expected_order = [
                f"{prefix}/datasets/usage_actual/2025-01/part-0000.csv.gz",
                f"{prefix}/datasets/usage_actual/2025-01/part-0001.csv.gz",
                f"{prefix}/datasets/usage_actual/2025-01/part-empty.csv.gz",
                f"{prefix}/handoff.txt",
                f"{prefix}/export.log",
                f"{prefix}/manifest.json",
                f"{prefix}/transfer_receipt.json",
            ]
            self.assertEqual(target.commit_order, expected_order)
            self.assertNotIn(f"{prefix}/datasets/usage_actual/2025-01/orphan.tmp", target.blobs)

            # Verify multi-block streaming was used for >2 MiB file (3 Put Block + 1 Put Block List)
            large_rel = f"{prefix}/datasets/usage_actual/2025-01/part-0000.csv.gz"
            large_put_blocks = [
                op for op in target.operations if op == ("PUT", large_rel, "block")
            ]
            self.assertEqual(len(large_put_blocks), 3)
            self.assertIn(("PUT", large_rel, "blocklist"), target.operations)
            self.assertEqual(target.blobs[large_rel], large_payload)

            # Verify zero-byte file used single empty Put Blob (comp is None)
            empty_rel = f"{prefix}/datasets/usage_actual/2025-01/part-empty.csv.gz"
            self.assertIn(("PUT", empty_rel, None), target.operations)
            self.assertEqual(target.blobs[empty_rel], b"")
            self.assertEqual(target.blob_md5[empty_rel], _b64_md5(b""))

            # Verify manifest.json uploaded byte-for-byte unchanged
            orig_manifest_bytes = (run_dir / "manifest.json").read_bytes()
            self.assertEqual(target.blobs[f"{prefix}/manifest.json"], orig_manifest_bytes)

            # Verify transfer_receipt.json contract & redaction
            receipt_bytes = target.blobs[f"{prefix}/transfer_receipt.json"]
            self.assertTrue(receipt_out.is_file())
            self.assertEqual(receipt_out.read_bytes(), receipt_bytes)

            receipt_text = receipt_bytes.decode("utf-8")
            for text in (stdout, stderr, receipt_text):
                self.assertNotIn("syntheticSigToken123", text)
                self.assertNotIn("sv=2020-10-02", text)
                self.assertNotIn("?sig=", text)

            receipt = json.loads(receipt_text)
            self.assertEqual(receipt["schema_version"], "1.0")
            self.assertEqual(receipt["status"], "complete")
            self.assertEqual(receipt["direction"], "customer_push")
            self.assertEqual(receipt["transport"], "stream_put_block")
            self.assertTrue(receipt["source_cleanup_not_performed"])
            self.assertEqual(receipt["run"]["manifest_schema_version"], "2.0")
            self.assertEqual(receipt["run"]["manifest_sha256"], _sha256_hex(orig_manifest_bytes))
            self.assertEqual(receipt["run"]["hyperscaler"], "aws")
            self.assertEqual(receipt["run"]["run_id"], run_id)
            self.assertEqual(receipt["run"]["manifest_status"], "partial")
            self.assertEqual(receipt["run"]["source_mode"], "direct")
            self.assertFalse(receipt["run"]["commercial_pricing_valid"])
            self.assertEqual(
                receipt["run"]["acknowledged_gates"],
                {"allow_partial": True, "allow_channel_partner": True},
            )
            self.assertEqual(receipt["endpoints"]["target_base_uri"], SYNTH_TARGET_BASE)
            self.assertEqual(receipt["endpoints"]["target_run_uri"], f"{SYNTH_TARGET_BASE}/{prefix}")
            self.assertEqual(receipt["endpoints"]["target_sas_permissions_mode"], "rcw")

            self.assertEqual(receipt["totals"]["dataset_files"], 3)
            self.assertEqual(receipt["totals"]["auxiliary_files"], 2)
            self.assertEqual(receipt["totals"]["manifest_files"], 1)
            self.assertEqual(receipt["totals"]["total_files"], 6)
            self.assertEqual(receipt["totals"]["transferred_files"], 6)
            self.assertEqual(receipt["totals"]["skipped_verified_files"], 0)
            expected_total_bytes = (
                len(large_payload)
                + len(small_payload)
                + len(empty_payload)
                + len(b"handoff-body\n")
                + len(b"log-body\n")
                + len(orig_manifest_bytes)
            )
            self.assertEqual(receipt["totals"]["verified_bytes"], expected_total_bytes)
            self.assertEqual(receipt["totals"]["transferred_bytes"], expected_total_bytes)

            self.assertEqual(len(receipt["files"]), 6)
            by_path = {f["path"]: f for f in receipt["files"]}
            self.assertEqual(by_path["datasets/usage_actual/2025-01/part-0000.csv.gz"]["role"], "dataset")
            self.assertEqual(
                by_path["datasets/usage_actual/2025-01/part-0000.csv.gz"]["computed_sha256"],
                _sha256_hex(large_payload),
            )
            self.assertEqual(
                by_path["datasets/usage_actual/2025-01/part-empty.csv.gz"]["transport"],
                "put_blob_empty",
            )
            self.assertEqual(by_path["handoff.txt"]["role"], "auxiliary")
            self.assertEqual(by_path["handoff.txt"]["computed_sha256"], _sha256_hex(b"handoff-body\n"))
            self.assertEqual(by_path["manifest.json"]["role"], "manifest")
            self.assertTrue(all(f["verified"] is True for f in receipt["files"]))

            # Customer source files MUST remain untouched on disk
            self.assertTrue((run_dir / "manifest.json").is_file())
            self.assertEqual(
                (run_dir / "datasets/usage_actual/2025-01/part-0000.csv.gz").read_bytes(),
                large_payload,
            )

    def test_retries_transient_http_errors_with_exponential_backoff(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_id = "20260101T000000Z-retry"
            run_dir = _make_direct_run(Path(tmpdir), run_id=run_id)
            rel = f"azure/{run_id}/datasets/usage_actual/2025-01/part-0000.csv.gz"
            target = FakeAzureBlobTarget(
                transient_failures={("PUT", rel): [429, 503]},
            )
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, _, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 0, f"stderr={stderr}")
            self.assertEqual(len(rt.sleep_calls), 2)
            self.assertGreater(rt.sleep_calls[1], rt.sleep_calls[0])
            self.assertIn(f"azure/{run_id}/transfer_receipt.json", target.blobs)

    def test_failed_transfer_exits_1_and_omits_transfer_receipt_remote_and_local(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            run_id = "20260101T000000Z-fail"
            run_dir = _make_direct_run(root, run_id=run_id)
            receipt_out = root / "should_not_exist.json"
            target = FakeAzureBlobTarget(fail_on_path="export.log")
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, stdout, stderr = _invoke(
                self.mod,
                [
                    "--source",
                    str(run_dir),
                    "--max-retries",
                    "1",
                    "--receipt-out",
                    str(receipt_out),
                ],
                rt,
            )
            self.assertEqual(rc, 1)
            self.assertNotIn(f"azure/{run_id}/manifest.json", target.blobs)
            self.assertNotIn(f"azure/{run_id}/transfer_receipt.json", target.blobs)
            self.assertFalse(receipt_out.exists())
            self.assertNotIn("syntheticSigToken123", stdout + stderr)

    def test_local_checksum_or_byte_mismatch_fails_exit_1_without_committing_or_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            run_id = "20260101T000000Z-corrupt"
            run_dir = _make_direct_run(root, run_id=run_id)
            # Corrupt bytes same length so size matches but sha256 mismatches
            data_file = run_dir / "datasets/usage_actual/2025-01/part-0000.csv.gz"
            original = data_file.read_bytes()
            data_file.write_bytes(b"X" * len(original))

            target = FakeAzureBlobTarget()
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, _, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 1)
            self.assertIn("checksum", stderr.lower())
            self.assertEqual(target.commit_order, [])
            self.assertNotIn(f"azure/{run_id}/transfer_receipt.json", target.blobs)


class IcoPushResumeFallbackDryRunAndSmokeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_rcw_head_skip_verified_resume_skips_only_exact_bytes_and_md5(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_id = "20260101T000000Z-resume"
            p_skip = b"exact-match-skip-me"
            p_bad_md5 = b"same-size-wrong-md5"
            p_no_md5 = b"same-size-missing-md5"
            p_trunc = b"truncated-remote-file-payload"

            run_dir = _make_direct_run(
                Path(tmpdir),
                hyperscaler="gcp",
                run_id=run_id,
                dataset_files=[
                    ("usage_actual", "datasets/usage_actual/2025-01/part-skip.csv.gz", p_skip, "sha256"),
                    ("usage_actual", "datasets/usage_actual/2025-01/part-bad-md5.csv.gz", p_bad_md5, "sha256"),
                    ("usage_actual", "datasets/usage_actual/2025-01/part-no-md5.csv.gz", p_no_md5, "sha256"),
                    ("usage_actual", "datasets/usage_actual/2025-01/part-trunc.csv.gz", p_trunc, "sha256"),
                ],
                auxiliary_files={"handoff.txt": b"handoff-resume\n"},
            )

            prefix = f"gcp/{run_id}"
            target = FakeAzureBlobTarget(allow_head=True)
            # Exact match -> must be skipped
            target.seed_blob(
                f"{prefix}/datasets/usage_actual/2025-01/part-skip.csv.gz",
                p_skip,
                content_md5=_b64_md5(p_skip),
            )
            # Matching size, wrong MD5 -> must re-upload
            target.seed_blob(
                f"{prefix}/datasets/usage_actual/2025-01/part-bad-md5.csv.gz",
                b"X" * len(p_bad_md5),
                content_md5=_b64_md5(b"X" * len(p_bad_md5)),
            )
            # Matching size, missing MD5 -> must NOT skip on existence/size alone
            target.seed_blob(
                f"{prefix}/datasets/usage_actual/2025-01/part-no-md5.csv.gz",
                p_no_md5,
                content_md5=None,
            )
            # Truncated size -> must re-upload
            target.seed_blob(
                f"{prefix}/datasets/usage_actual/2025-01/part-trunc.csv.gz",
                p_trunc[:5],
                content_md5=_b64_md5(p_trunc[:5]),
            )

            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, _, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 0, f"stderr={stderr}")

            # part-skip must have zero PUT operations
            skip_rel = f"{prefix}/datasets/usage_actual/2025-01/part-skip.csv.gz"
            skip_puts = [op for op in target.operations if op[0] == "PUT" and op[1] == skip_rel]
            self.assertEqual(skip_puts, [])

            # The other 3 dataset files must have been re-uploaded and now match exact source bytes
            for fname, expected_data in (
                ("part-bad-md5.csv.gz", p_bad_md5),
                ("part-no-md5.csv.gz", p_no_md5),
                ("part-trunc.csv.gz", p_trunc),
            ):
                full_rel = f"{prefix}/datasets/usage_actual/2025-01/{fname}"
                self.assertIn(full_rel, target.commit_order)
                self.assertEqual(target.blobs[full_rel], expected_data)
                self.assertEqual(target.blob_md5[full_rel], _b64_md5(expected_data))

            receipt = json.loads(target.blobs[f"{prefix}/transfer_receipt.json"].decode("utf-8"))
            self.assertEqual(receipt["totals"]["skipped_verified_files"], 1)
            self.assertEqual(receipt["totals"]["skipped_verified_bytes"], len(p_skip))
            self.assertEqual(receipt["totals"]["transferred_files"], 5)
            by_path = {f["path"]: f for f in receipt["files"]}
            self.assertEqual(
                by_path["datasets/usage_actual/2025-01/part-skip.csv.gz"]["transport"],
                "skipped_verified",
            )
            self.assertEqual(
                by_path["datasets/usage_actual/2025-01/part-skip.csv.gz"]["verification_method"],
                "head_bytes_and_content_md5",
            )

    def test_cw_write_only_sas_403_on_head_degrades_gracefully_and_completes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_id = "20260101T000000Z-cw"
            run_dir = _make_direct_run(Path(tmpdir), run_id=run_id)
            target = FakeAzureBlobTarget(
                allow_head=False,
                head_403_error_code="AuthorizationPermissionMismatch",
            )
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, stdout, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 0, f"stderr={stderr}")
            self.assertIn("403", stdout)
            # Only the single pre-flight HEAD probe should have been sent
            head_ops = [op for op in target.operations if op[0] == "HEAD"]
            self.assertEqual(len(head_ops), 1)

            prefix = f"azure/{run_id}"
            receipt = json.loads(target.blobs[f"{prefix}/transfer_receipt.json"].decode("utf-8"))
            self.assertEqual(receipt["endpoints"]["target_sas_permissions_mode"], "cw")
            self.assertEqual(receipt["status"], "complete")
            self.assertTrue(all(f["verified"] is True for f in receipt["files"]))

    def test_403_authentication_failed_on_head_fails_with_exit_1(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir))
            target = FakeAzureBlobTarget(
                allow_head=False,
                head_403_error_code="AuthenticationFailed",
            )
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, stdout, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 1)
            self.assertEqual(target.blobs, {})
            self.assertNotIn("syntheticSigToken123", stdout + stderr)

    def test_dry_run_makes_zero_puts_writes_no_receipt_and_catches_missing_source(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            run_dir = _make_direct_run(root)
            receipt_out = root / "dry_run_receipt.json"

            # Dry-run under cw SAS succeeds without PUTs or writing receipt_out
            target = FakeAzureBlobTarget(allow_head=False)
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc, stdout, stderr = _invoke(
                self.mod,
                ["--source", str(run_dir), "--dry-run", "--receipt-out", str(receipt_out)],
                rt,
            )
            self.assertEqual(rc, 0, f"stderr={stderr}")
            self.assertEqual(target.blobs, {})
            self.assertFalse(receipt_out.exists())
            self.assertIn("DRY-RUN OK", stdout)

            # Delete an enumerated file -> dry-run catches missing file and exits 1
            (run_dir / "datasets/usage_actual/2025-01/part-0000.csv.gz").unlink()
            rt2 = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target.handle,
            )
            rc2, _, stderr2 = _invoke(self.mod, ["--source", str(run_dir), "--dry-run"], rt2)
            self.assertEqual(rc2, 1)
            self.assertIn("missing", stderr2.lower())

    def test_symlink_escape_and_unsupported_remote_schemes_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            for uri in (
                "ftp://example-bucket/run-1",
                "http://examplestorage.blob.core.windows.net/landing/run-1",
                "https://example.com/not-azure-blob/run-1",
            ):
                with self.subTest(source=uri):
                    rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
                    rc, _, _ = _invoke(self.mod, ["--source", uri], rt)
                    self.assertEqual(rc, 2)
                    self.assertEqual(rt.http_calls, [])

            # Symlink pointing outside run_dir must be rejected with exit 2
            outside = root / "outside_secret.txt"
            outside.write_bytes(b"outside-content-1234567890")
            run_dir = _make_direct_run(root / "sym")
            target_file = run_dir / "datasets/usage_actual/2025-01/part-0000.csv.gz"
            target_file.unlink()
            os.symlink(outside, target_file)

            rt = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
            rc, _, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 2)
            self.assertIn("traversal", stderr.lower())
            self.assertEqual(rt.http_calls, [])

    def test_keyboard_interrupt_exits_130_without_traceback_or_secret_leak(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir))

            def _raise_kb(method: str, url: str, **kw: Any) -> HttpResponse:
                del method, url, kw
                raise KeyboardInterrupt()

            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=_raise_kb,
            )
            rc, stdout, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 130)
            self.assertNotIn("Traceback", stderr)
            self.assertNotIn("syntheticSigToken123", stdout + stderr)

    def test_bash_wrapper_smoke_version_help_and_sig_refusal(self) -> None:
        ver = subprocess.run(
            ["bash", str(PUSH_SCRIPT), "--version"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(ver.returncode, 0, ver.stderr)
        self.assertIn("ico_push.sh 2.0.0", ver.stdout)

        hlp = subprocess.run(
            ["bash", str(PUSH_SCRIPT), "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(hlp.returncode, 0, hlp.stderr)
        for flag in (
            "--source",
            "--target-sas-file",
            "--allow-partial",
            "--allow-channel-partner",
            "--dry-run",
            "--receipt-out",
        ):
            self.assertIn(flag, hlp.stdout)

        sig_refuse = subprocess.run(
            [
                "bash",
                str(PUSH_SCRIPT),
                "--source",
                "/tmp/does-not-matter",
                "--target-sas-file",
                "https://examplestorage.blob.core.windows.net/landing?sv=2020-10-02&sig=syntheticBashLeak",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(sig_refuse.returncode, 2)
        self.assertNotIn("syntheticBashLeak", sig_refuse.stdout + sig_refuse.stderr)

        # Verify fd-3 wrapper keeps fd 0 attached to piped stdin for --target-sas-file -
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir))
            stdin_check = subprocess.run(
                ["bash", str(PUSH_SCRIPT), "--source", str(run_dir), "--target-sas-file", "-"],
                input="http://examplestorage.blob.core.windows.net/landing?sig=syntheticStdinLeak\n",
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(stdin_check.returncode, 2)
            self.assertIn("https://", stdin_check.stderr.lower())
            self.assertNotIn("syntheticStdinLeak", stdin_check.stdout + stdin_check.stderr)

    def test_hns_directory_prefix_sas_url_and_trailing_slash_normalization(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_id = "20260101T000000Z-hns"
            run_dir = _make_direct_run(Path(tmpdir), hyperscaler="azure", run_id=run_id)
            hns_base = "https://examplestorage.blob.core.windows.net/landing/engagements/acme-001"
            hns_sas = f"{hns_base}/?{SYNTH_SAS_QUERY}"
            target = FakeAzureBlobTarget(base_url=hns_base, allow_head=True)
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": hns_sas},
                http_handler=target.handle,
            )
            rc, _, stderr = _invoke(self.mod, ["--source", str(run_dir)], rt)
            self.assertEqual(rc, 0, f"stderr={stderr}")
            receipt = json.loads(target.blobs[f"azure/{run_id}/transfer_receipt.json"].decode("utf-8"))
            self.assertEqual(receipt["endpoints"]["target_base_uri"], hns_base)
            self.assertEqual(receipt["endpoints"]["target_run_uri"], f"{hns_base}/azure/{run_id}")

    def test_rcw_post_upload_head_missing_content_md5_fails_exit_1_for_streaming_and_receipt(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = _make_direct_run(Path(tmpdir))

            # 1. Streaming dataset upload whose post-upload HEAD omits Content-MD5 -> exit 1, no receipt
            target_ds = FakeAzureBlobTarget(
                allow_head=True,
                omit_head_md5_suffixes=("part-0000.csv.gz",),
            )
            rt_ds = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target_ds.handle,
            )
            rc_ds, _, err_ds = _invoke(self.mod, ["--source", str(run_dir)], rt_ds)
            self.assertEqual(rc_ds, 1)
            self.assertIn("content-md5", err_ds.lower())
            self.assertFalse(any(k.endswith("transfer_receipt.json") for k in target_ds.blobs))

            # 2. transfer_receipt.json whose post-upload HEAD omits Content-MD5 -> exit 1
            receipt_out = Path(tmpdir) / "local_receipt.json"
            target_rec = FakeAzureBlobTarget(
                allow_head=True,
                omit_head_md5_suffixes=("transfer_receipt.json",),
            )
            rt_rec = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=target_rec.handle,
            )
            rc_rec, _, err_rec = _invoke(
                self.mod,
                ["--source", str(run_dir), "--receipt-out", str(receipt_out)],
                rt_rec,
            )
            self.assertEqual(rc_rec, 1)
            self.assertIn("transfer_receipt.json", err_rec.lower())
            self.assertFalse(receipt_out.exists())


if __name__ == "__main__":
    unittest.main()
