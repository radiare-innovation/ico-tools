# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Seam tests for GCP GCS BYO push in scripts/ico_push.sh (issue #10)."""

import base64
import contextlib
import hashlib
import io
import json
import tempfile
import unittest
import urllib.parse
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from tests.harness import CmdResult, CmdStream, FakeRuntime, HttpResponse, load_embedded_python

REPO_ROOT = Path(__file__).resolve().parent.parent
PUSH_SCRIPT = REPO_ROOT / "scripts" / "ico_push.sh"

SYNTH_TARGET_SAS_QUERY = (
    "sv=2020-10-02&sp=rcw&sr=c&se=2026-12-31T00:00:00Z&sig=syntheticTargetSig777"
)
SYNTH_TARGET_BASE = "https://intelliboldlanding.blob.core.windows.net/landing"
SYNTH_TARGET_SAS = f"{SYNTH_TARGET_BASE}?{SYNTH_TARGET_SAS_QUERY}"

SYNTH_GCS_BUCKET = "customer-byo-gcp-bucket"
SYNTH_GCS_RUN_ID = "20260115T120000Z-gcpbyo"
SYNTH_GCS_PREFIX = f"ico-export/{SYNTH_GCS_RUN_ID}"
SYNTH_GCS_SOURCE_URI = f"gs://{SYNTH_GCS_BUCKET}/{SYNTH_GCS_PREFIX}"
SYNTH_GCS_SIGN_SA = "gcs-signer@example.com"
SYNTH_GCS_SIGNED_QUERY = (
    "X-Goog-Algorithm=GOOG4-RSA-SHA256"
    "&X-Goog-Credential=gcs-signer%40example.com%2F20260115%2Fauto%2Fstorage%2Fgoog4_request"
    "&X-Goog-Date=20260115T120000Z&X-Goog-Expires=3600&X-Goog-SignedHeaders=host"
    "&X-Goog-Signature=syntheticGcsSig999"
)


def _b64_md5(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _synth_crc32c_b64(data: bytes) -> str:
    """Deterministic base64 4-byte tag for synthetic GCS crc32c fixture tests."""
    return base64.b64encode(hashlib.sha256(data).digest()[:4]).decode("ascii")


def _invoke(mod: Any, argv: List[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = mod.main(argv, runtime=runtime)
    return rc, out.getvalue(), err.getvalue()


def _build_gcp_storage_manifest(
    *,
    run_id: str = SYNTH_GCS_RUN_ID,
    destination_uri: str = SYNTH_GCS_SOURCE_URI,
    dataset_files: List[Dict[str, Any]],
    auxiliary_artifacts: Sequence[str] = ("handoff.txt", "export.log"),
    status: str = "complete",
    is_channel_partner: bool = False,
    commercial_pricing_valid: bool = True,
) -> Dict[str, Any]:
    datasets_by_name: Dict[str, List[Dict[str, Any]]] = {}
    for fobj in dataset_files:
        ds_name = fobj["dataset"]
        entry = {k: v for k, v in fobj.items() if k != "dataset"}
        datasets_by_name.setdefault(ds_name, []).append(entry)

    datasets: List[Dict[str, Any]] = []
    for ds_name, files_list in datasets_by_name.items():
        datasets.append(
            {
                "name": ds_name,
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "gcp.billing.detailed.v2",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2025-01", "end_month": "2025-01"},
                "row_count": sum(f.get("row_count") or 0 for f in files_list),
                "total_bytes": sum(f["bytes"] for f in files_list),
                "file_count": len(files_list),
                "files": files_list,
            }
        )

    return {
        "schema_version": "2.0",
        "status": status,
        "customer_id": "customer",
        "hyperscaler": "gcp",
        "tool": {
            "name": "gcp_collect.sh",
            "version": "2.0.0",
            "run_id": run_id,
            "mode": "storage",
            "dry_run": False,
            "started_at": "2026-01-15T12:00:00Z",
            "completed_at": "2026-01-15T12:05:00Z",
        },
        "scope": {
            "contract_topology": "gcp_billing_account",
            "is_channel_partner": is_channel_partner,
            "commercial_pricing_valid": commercial_pricing_valid,
            "currency_codes": ["USD"],
            "billing_account_id": "000000-000000-000000",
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
            "invoice_tie_dataset": "billing_detailed",
            "invoice_tie_formula": "SUM(cost)",
            "anti_double_count_rules": [],
            "notes": [],
        },
        "handoff": {
            "destination_uri": destination_uri,
            "artifacts": ["manifest.json", *auxiliary_artifacts],
            "cleanup_not_performed": True,
        },
    }


class FakeGcsTransferWorld:
    """In-memory fake for GCS (gcloud storage) + ADLS Gen2 target."""

    def __init__(
        self,
        *,
        target_base_url: str = SYNTH_TARGET_BASE,
        allow_target_head: bool = True,
        omit_target_head_md5: bool = False,
        block_server_side_copy: bool = False,
        copy_block_error_status: int = 403,
        copy_block_error_code: str = "CannotVerifyCopySource",
        sign_url_rc: int = 0,
        sign_url_stderr: str = "",
        cat_rc: int = 0,
        cat_stderr: str = "",
    ) -> None:
        self.target_base_url = target_base_url.rstrip("/")
        self.allow_target_head = allow_target_head
        self.omit_target_head_md5 = omit_target_head_md5
        self.block_server_side_copy = block_server_side_copy
        self.copy_block_error_status = copy_block_error_status
        self.copy_block_error_code = copy_block_error_code
        self.sign_url_rc = sign_url_rc
        self.sign_url_stderr = sign_url_stderr
        self.cat_rc = cat_rc
        self.cat_stderr = cat_stderr

        self.gcs_objects: Dict[Tuple[str, str], Tuple[bytes, Dict[str, Any]]] = {}
        self.target_staged_blocks: Dict[str, Dict[str, bytes]] = {}
        self.target_blobs: Dict[str, bytes] = {}
        self.target_blob_md5: Dict[str, Optional[str]] = {}
        self.target_blob_metadata: Dict[str, Dict[str, str]] = {}
        self.target_commit_order: List[str] = []
        self.target_operations: List[Tuple[str, str, Optional[str], Optional[str]]] = []
        self.copy_source_ranges: List[Tuple[str, str]] = []

    def add_gcs_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        crc32c_hash: Optional[str] = None,
        md5_hash: Optional[str] = None,
        include_md5: bool = True,
        override_size: Optional[int] = None,
    ) -> None:
        meta: Dict[str, Any] = {
            "name": key.lstrip("/"),
            "bucket": bucket,
            "size": str(override_size if override_size is not None else len(data)),
            "crc32c_hash": crc32c_hash if crc32c_hash is not None else _synth_crc32c_b64(data),
        }
        if include_md5:
            meta["md5_hash"] = md5_hash if md5_hash is not None else _b64_md5(data)
        self.gcs_objects[(bucket, key.lstrip("/"))] = (data, meta)

    def _split_gs_uri(self, gs_uri: str) -> Tuple[str, str]:
        rest = gs_uri[5:]
        bucket, key = rest.split("/", 1)
        return bucket, key.lstrip("/")

    def _fetch_copy_source(
        self, source_url: str, source_range: Optional[str]
    ) -> Tuple[int, bytes, Dict[str, str]]:
        parsed = urllib.parse.urlsplit(source_url)
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        path = urllib.parse.unquote(parsed.path.lstrip("/"))
        if parsed.netloc != "storage.googleapis.com":
            return 400, b"Unsupported copy source host", {"x-ms-error-code": "InvalidSourceUri"}
        if qs.get("X-Goog-Signature", [""])[0] != "syntheticGcsSig999":
            return 403, b"Invalid GCS signature", {"x-ms-error-code": "CannotVerifyCopySource"}
        if "/" not in path:
            return 404, b"GCS object not found", {"x-ms-error-code": "CannotVerifyCopySource"}
        bucket, key = path.split("/", 1)
        if (bucket, key) not in self.gcs_objects:
            return 404, b"GCS object not found", {"x-ms-error-code": "CannotVerifyCopySource"}
        raw_data, _ = self.gcs_objects[(bucket, key)]
        if source_range:
            if not source_range.startswith("bytes="):
                return 400, b"Invalid x-ms-source-range", {}
            start_s, end_s = source_range[len("bytes=") :].split("-", 1)
            return 201, raw_data[int(start_s) : int(end_s) + 1], {}
        return 201, raw_data, {}

    def handle_http(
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
        parsed = urllib.parse.urlsplit(url)
        target_parsed = urllib.parse.urlsplit(self.target_base_url)

        if parsed.netloc != target_parsed.netloc:
            return HttpResponse(404, b"Unknown host", {})

        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        if qs.get("sig", [""])[0] != "syntheticTargetSig777":
            return HttpResponse(403, b"AuthenticationFailed", {"x-ms-error-code": "AuthenticationFailed"})

        target_prefix = target_parsed.path.rstrip("/") + "/"
        rel_path = urllib.parse.unquote(parsed.path[len(target_prefix) :])
        comp = qs.get("comp", [""])[0]

        if method == "HEAD":
            self.target_operations.append(("HEAD", rel_path, None, None))
            if not self.allow_target_head:
                return HttpResponse(403, b"", {"x-ms-error-code": "AuthorizationPermissionMismatch"})
            if rel_path not in self.target_blobs:
                return HttpResponse(404, b"", {"x-ms-error-code": "BlobNotFound"})
            data = self.target_blobs[rel_path]
            resp_hdrs = {"Content-Length": str(len(data))}
            md5_val = self.target_blob_md5.get(rel_path)
            if md5_val is not None and not self.omit_target_head_md5:
                resp_hdrs["Content-MD5"] = md5_val
            for mk, mv in self.target_blob_metadata.get(rel_path, {}).items():
                resp_hdrs[f"x-ms-meta-{mk}"] = mv
            return HttpResponse(200, b"", resp_hdrs)

        if method == "PUT" and comp == "block":
            block_id = qs["blockid"][0]
            copy_source = hdrs.get("x-ms-copy-source")
            if copy_source is not None:
                source_range = hdrs.get("x-ms-source-range")
                self.target_operations.append(("PUT_BLOCK_URL", rel_path, block_id, source_range))
                if source_range:
                    self.copy_source_ranges.append((rel_path, source_range))
                if self.block_server_side_copy:
                    return HttpResponse(
                        self.copy_block_error_status,
                        b"Copy source blocked by firewall",
                        {
                            "x-ms-error-code": self.copy_block_error_code,
                            "x-ms-copy-source-status-code": "403",
                        },
                    )
                status, chunk_bytes, err_hdrs = self._fetch_copy_source(copy_source, source_range)
                if status >= 400:
                    return HttpResponse(status, chunk_bytes, err_hdrs)
                self.target_staged_blocks.setdefault(rel_path, {})[block_id] = chunk_bytes
                return HttpResponse(201, b"", {})
            self.target_operations.append(("PUT_BLOCK", rel_path, block_id, None))
            self.target_staged_blocks.setdefault(rel_path, {})[block_id] = body or b""
            return HttpResponse(201, b"", {})

        if method == "PUT" and comp == "blocklist":
            self.target_operations.append(("PUT_BLOCK_LIST", rel_path, None, None))
            root = ET.fromstring((body or b"").decode("utf-8"))
            staged = self.target_staged_blocks.get(rel_path, {})
            assembled = b"".join(staged[el.text or ""] for el in root.findall("Latest"))
            blob_md5 = hdrs.get("x-ms-blob-content-md5") or _b64_md5(assembled)
            self.target_blobs[rel_path] = assembled
            self.target_blob_md5[rel_path] = blob_md5
            self.target_blob_metadata[rel_path] = {
                k[len("x-ms-meta-") :]: v
                for k, v in hdrs.items()
                if k.startswith("x-ms-meta-")
            }
            self.target_commit_order.append(rel_path)
            return HttpResponse(201, b"", {"Content-MD5": blob_md5})

        if method == "PUT" and not comp:
            self.target_operations.append(("PUT_BLOB", rel_path, None, None))
            data = body or b""
            blob_md5 = hdrs.get("content-md5") or _b64_md5(data)
            self.target_blobs[rel_path] = data
            self.target_blob_md5[rel_path] = blob_md5
            self.target_blob_metadata[rel_path] = {
                k[len("x-ms-meta-") :]: v
                for k, v in hdrs.items()
                if k.startswith("x-ms-meta-")
            }
            self.target_commit_order.append(rel_path)
            return HttpResponse(201, b"", {"Content-MD5": blob_md5})

        return HttpResponse(400, b"Unsupported request", {})

    def handle_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        del input, env, cwd, timeout
        if len(cmd) >= 4 and tuple(cmd[:3]) == ("gcloud", "storage", "objects") and cmd[3] == "describe":
            gs_uri = cmd[4]
            bucket, key = self._split_gs_uri(gs_uri)
            if (bucket, key) not in self.gcs_objects:
                return CmdResult(1, stderr=f"ERROR: ({gs_uri}) not found")
            _, meta = self.gcs_objects[(bucket, key)]
            return CmdResult(0, stdout=json.dumps(meta))

        if len(cmd) >= 3 and tuple(cmd[:3]) == ("gcloud", "storage", "sign-url"):
            if self.sign_url_rc != 0:
                return CmdResult(self.sign_url_rc, stderr=self.sign_url_stderr)
            gs_uri = cmd[3]
            bucket, key = self._split_gs_uri(gs_uri)
            if (bucket, key) not in self.gcs_objects:
                return CmdResult(1, stderr=f"ERROR: ({gs_uri}) not found")
            signed = f"https://storage.googleapis.com/{bucket}/{key}?{SYNTH_GCS_SIGNED_QUERY}"
            return CmdResult(0, stdout=json.dumps([{"signed_url": signed}]))

        return CmdResult(1, stderr=f"Unexpected command: {' '.join(cmd)}")

    def handle_stream_cmd(
        self,
        cmd: Sequence[str],
        *,
        chunk_size: int = 65536,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdStream:
        del input, env, cwd, timeout
        if len(cmd) >= 3 and tuple(cmd[:3]) == ("gcloud", "storage", "cat"):
            if self.cat_rc != 0:
                return CmdStream([], returncode=self.cat_rc, stderr=self.cat_stderr)
            gs_uri = cmd[3]
            bucket, key = self._split_gs_uri(gs_uri)
            if (bucket, key) not in self.gcs_objects:
                return CmdStream([], returncode=1, stderr=f"ERROR: ({gs_uri}) not found")
            data, _ = self.gcs_objects[(bucket, key)]
            chunks = [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]
            return CmdStream(chunks, returncode=0)
        return CmdStream([], returncode=1, stderr=f"Unexpected stream command: {' '.join(cmd)}")


class IcoPushGcsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT, "ico_push_gcs_test_mod")

    def test_gcs_keyless_server_side_copy_verifies_crc32c_and_redacts_signature(self) -> None:
        part_data = b"gcs-parquet-payload-1234567890" * 40
        part_crc = _synth_crc32c_b64(part_data)
        handoff_bytes = b"GCP handoff notes\n"
        manifest = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(part_data),
                    "row_count": 10,
                    "checksum": {"algorithm": "crc32c", "value": part_crc},
                }
            ],
            auxiliary_artifacts=("handoff.txt",),
        )
        manifest_bytes = json.dumps(manifest).encode("utf-8")

        world = FakeGcsTransferWorld()
        world.add_gcs_object(SYNTH_GCS_BUCKET, f"{SYNTH_GCS_PREFIX}/manifest.json", manifest_bytes)
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-0000.parquet",
            part_data,
            crc32c_hash=part_crc,
        )
        world.add_gcs_object(SYNTH_GCS_BUCKET, f"{SYNTH_GCS_PREFIX}/handoff.txt", handoff_bytes)

        with tempfile.TemporaryDirectory() as tmpdir:
            receipt_out = Path(tmpdir) / "receipt.json"
            rt = FakeRuntime(
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                cmd_handler=world.handle_cmd,
                stream_cmd_handler=world.handle_stream_cmd,
                http_handler=world.handle_http,
            )
            rc, stdout, stderr = _invoke(
                self.mod,
                [
                    "--source",
                    SYNTH_GCS_SOURCE_URI,
                    "--gcs-sign-sa",
                    SYNTH_GCS_SIGN_SA,
                    "--receipt-out",
                    str(receipt_out),
                ],
                rt,
            )
            self.assertEqual(rc, 0, f"stderr={stderr}")

            # Keyless sign-url with --impersonate-service-account was invoked for dataset file (zero JSON keys)
            sign_cmds = [c.cmd for c in rt.cmd_calls if c.cmd[:3] == ("gcloud", "storage", "sign-url")]
            self.assertEqual(len(sign_cmds), 1)
            for sc in sign_cmds:
                self.assertIn(f"--impersonate-service-account={SYNTH_GCS_SIGN_SA}", sc)
                self.assertIn("--http-verb=GET", sc)
                self.assertIn("--duration=60m", sc)

            # Dataset file copied server-side via Put Block From URL; small auxiliary artifact streamed
            dst_prefix = f"gcp/{SYNTH_GCS_RUN_ID}"
            self.assertEqual(
                world.target_blobs[f"{dst_prefix}/datasets/billing_detailed/2025-01/part-0000.parquet"],
                part_data,
            )
            self.assertEqual(world.target_blobs[f"{dst_prefix}/handoff.txt"], handoff_bytes)

            # Only manifest.json and small auxiliary handoff.txt were streamed via gcloud storage cat (zero dataset files)
            cat_cmds = [c.cmd for c in rt.stream_cmd_calls if c.cmd[:3] == ("gcloud", "storage", "cat")]
            self.assertEqual(len(cat_cmds), 2)
            self.assertTrue(any(c[3].endswith("/manifest.json") for c in cat_cmds))
            self.assertTrue(any(c[3].endswith("/handoff.txt") for c in cat_cmds))
            self.assertFalse(any("/datasets/" in c[3] for c in cat_cmds))

            receipt = json.loads(
                world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
            )
            self.assertEqual(receipt["transport"], "put_block_from_url")
            self.assertEqual(receipt["endpoints"]["source_uri"], SYNTH_GCS_SOURCE_URI)
            ds_entry = next(
                f for f in receipt["files"] if f["path"] == "datasets/billing_detailed/2025-01/part-0000.parquet"
            )
            self.assertEqual(ds_entry["transport"], "put_block_from_url")
            self.assertEqual(
                ds_entry["verification_method"],
                "source_crc32c_and_head_bytes_and_content_md5",
            )
            self.assertTrue(ds_entry["verified"])
            aux_entry = next(f for f in receipt["files"] if f["path"] == "handoff.txt")
            self.assertEqual(
                aux_entry["computed_sha256"],
                hashlib.sha256(handoff_bytes).hexdigest(),
            )

            # Strict redaction: X-Goog-Signature and target sig must never appear in stdout, stderr, or receipt
            combined_text = stdout + stderr + receipt_out.read_text(encoding="utf-8")
            self.assertNotIn("syntheticGcsSig999", combined_text)
            self.assertNotIn("X-Goog-Signature", combined_text)
            self.assertNotIn("syntheticTargetSig777", combined_text)

    def test_gcs_server_side_without_md5_metadata_never_fabricates_md5_verified(self) -> None:
        part_data = b"gcs-crc-only-payload-" * 30
        part_crc = _synth_crc32c_b64(part_data)
        manifest = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(part_data),
                    "row_count": 5,
                    "checksum": {"algorithm": "crc32c", "value": part_crc},
                }
            ],
            auxiliary_artifacts=(),
        )
        world = FakeGcsTransferWorld()
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/manifest.json",
            json.dumps(manifest).encode("utf-8"),
        )
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-0000.parquet",
            part_data,
            crc32c_hash=part_crc,
            include_md5=False,
        )
        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc, _, stderr = _invoke(
            self.mod,
            ["--source", SYNTH_GCS_SOURCE_URI, "--gcs-sign-sa", SYNTH_GCS_SIGN_SA],
            rt,
        )
        self.assertEqual(rc, 0, f"stderr={stderr}")
        receipt = json.loads(
            world.target_blobs[f"gcp/{SYNTH_GCS_RUN_ID}/transfer_receipt.json"].decode("utf-8")
        )
        ds_entry = next(
            f for f in receipt["files"] if f["path"] == "datasets/billing_detailed/2025-01/part-0000.parquet"
        )
        self.assertEqual(ds_entry["verification_method"], "source_crc32c_and_head_bytes")
        self.assertNotIn("content_md5", ds_entry["verification_method"])

    def test_gcs_streaming_fallback_when_sign_sa_omitted_and_require_server_side_exits_2(
        self,
    ) -> None:
        part_data = b"gcs-streaming-default-" * 50
        part_crc = _synth_crc32c_b64(part_data)
        manifest = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(part_data),
                    "row_count": 7,
                    "checksum": {"algorithm": "crc32c", "value": part_crc},
                }
            ],
            auxiliary_artifacts=(),
        )
        world = FakeGcsTransferWorld()
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/manifest.json",
            json.dumps(manifest).encode("utf-8"),
        )
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-0000.parquet",
            part_data,
            crc32c_hash=part_crc,
        )

        # 1. Without --gcs-sign-sa -> streams via gcloud storage cat, zero sign-url calls
        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc, _, stderr = _invoke(self.mod, ["--source", SYNTH_GCS_SOURCE_URI], rt)
        self.assertEqual(rc, 0, f"stderr={stderr}")
        sign_cmds = [c.cmd for c in rt.cmd_calls if c.cmd[:3] == ("gcloud", "storage", "sign-url")]
        self.assertEqual(sign_cmds, [])

        dst_prefix = f"gcp/{SYNTH_GCS_RUN_ID}"
        self.assertEqual(
            world.target_blobs[f"{dst_prefix}/datasets/billing_detailed/2025-01/part-0000.parquet"],
            part_data,
        )
        receipt = json.loads(world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8"))
        self.assertEqual(receipt["transport"], "stream_put_block")
        ds_entry = next(
            f for f in receipt["files"] if f["path"] == "datasets/billing_detailed/2025-01/part-0000.parquet"
        )
        self.assertEqual(ds_entry["computed_sha256"], _sha256_hex(part_data))
        self.assertEqual(
            ds_entry["verification_method"],
            "source_crc32c_and_stream_sha256_and_head_content_md5",
        )

        # 2. Without --gcs-sign-sa + --require-server-side -> exit 2
        world_req = FakeGcsTransferWorld()
        world_req.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/manifest.json",
            json.dumps(manifest).encode("utf-8"),
        )
        rt_req = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_req.handle_cmd,
            stream_cmd_handler=world_req.handle_stream_cmd,
            http_handler=world_req.handle_http,
        )
        rc_req, _, err_req = _invoke(
            self.mod, ["--source", SYNTH_GCS_SOURCE_URI, "--require-server-side"], rt_req
        )
        self.assertEqual(rc_req, 2)
        self.assertIn("--require-server-side", err_req)
        self.assertEqual(world_req.target_blobs, {})

    def test_gcs_sign_url_and_firewall_failures_fallback_or_fail_exit_2_with_require_server_side(
        self,
    ) -> None:
        part_data = b"gcs-fallback-on-error-" * 20
        part_crc = _synth_crc32c_b64(part_data)
        manifest = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(part_data),
                    "row_count": 3,
                    "checksum": {"algorithm": "crc32c", "value": part_crc},
                }
            ],
            auxiliary_artifacts=(),
        )
        manifest_bytes = json.dumps(manifest).encode("utf-8")

        def _make_world(**kwargs: Any) -> FakeGcsTransferWorld:
            w = FakeGcsTransferWorld(**kwargs)
            w.add_gcs_object(SYNTH_GCS_BUCKET, f"{SYNTH_GCS_PREFIX}/manifest.json", manifest_bytes)
            w.add_gcs_object(
                SYNTH_GCS_BUCKET,
                f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-0000.parquet",
                part_data,
                crc32c_hash=part_crc,
            )
            return w

        # 1. sign-url fails (e.g., lacking iam.serviceAccounts.signBlob) -> streaming fallback succeeds
        w1 = _make_world(
            sign_url_rc=1,
            sign_url_stderr="PERMISSION_DENIED: iam.serviceAccounts.signBlob denied",
        )
        rt1 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w1.handle_cmd,
            stream_cmd_handler=w1.handle_stream_cmd,
            http_handler=w1.handle_http,
        )
        rc1, out1, err1 = _invoke(
            self.mod,
            ["--source", SYNTH_GCS_SOURCE_URI, "--gcs-sign-sa", SYNTH_GCS_SIGN_SA],
            rt1,
        )
        self.assertEqual(rc1, 0, f"stderr={err1}")
        self.assertIn("fallback", out1.lower())
        receipt1 = json.loads(
            w1.target_blobs[f"gcp/{SYNTH_GCS_RUN_ID}/transfer_receipt.json"].decode("utf-8")
        )
        self.assertEqual(receipt1["transport"], "stream_put_block")

        # 2. sign-url fails + --require-server-side -> exit 2, no receipt
        w2 = _make_world(sign_url_rc=1, sign_url_stderr="PERMISSION_DENIED")
        rt2 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w2.handle_cmd,
            stream_cmd_handler=w2.handle_stream_cmd,
            http_handler=w2.handle_http,
        )
        rc2, _, err2 = _invoke(
            self.mod,
            [
                "--source",
                SYNTH_GCS_SOURCE_URI,
                "--gcs-sign-sa",
                SYNTH_GCS_SIGN_SA,
                "--require-server-side",
            ],
            rt2,
        )
        self.assertEqual(rc2, 2)
        self.assertIn("--require-server-side", err2)
        self.assertNotIn(f"gcp/{SYNTH_GCS_RUN_ID}/transfer_receipt.json", w2.target_blobs)

        # 3. Put Block From URL blocked by firewall -> streaming fallback succeeds, sig redacted
        w3 = _make_world(block_server_side_copy=True)
        rt3 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w3.handle_cmd,
            stream_cmd_handler=w3.handle_stream_cmd,
            http_handler=w3.handle_http,
        )
        rc3, out3, err3 = _invoke(
            self.mod,
            ["--source", SYNTH_GCS_SOURCE_URI, "--gcs-sign-sa", SYNTH_GCS_SIGN_SA],
            rt3,
        )
        self.assertEqual(rc3, 0, f"stderr={err3}")
        self.assertIn("fallback", out3.lower())
        self.assertNotIn("syntheticGcsSig999", out3 + err3)
        self.assertEqual(
            w3.target_blobs[f"gcp/{SYNTH_GCS_RUN_ID}/datasets/billing_detailed/2025-01/part-0000.parquet"],
            part_data,
        )

        # 4. Put Block From URL blocked + --require-server-side -> exit 2, sig redacted, no receipt
        w4 = _make_world(block_server_side_copy=True)
        rt4 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w4.handle_cmd,
            stream_cmd_handler=w4.handle_stream_cmd,
            http_handler=w4.handle_http,
        )
        rc4, out4, err4 = _invoke(
            self.mod,
            [
                "--source",
                SYNTH_GCS_SOURCE_URI,
                "--gcs-sign-sa",
                SYNTH_GCS_SIGN_SA,
                "--require-server-side",
            ],
            rt4,
        )
        self.assertEqual(rc4, 2)
        self.assertNotIn("syntheticGcsSig999", out4 + err4)
        self.assertNotIn(f"gcp/{SYNTH_GCS_RUN_ID}/transfer_receipt.json", w4.target_blobs)

    def test_gcs_crc32c_mismatch_and_sha256_non_bypass_and_cli_validation(self) -> None:
        part_data = b"gcs-integrity-check-" * 15
        bad_crc = _synth_crc32c_b64(b"different-bytes")
        manifest_bad_crc = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(part_data),
                    "row_count": 2,
                    "checksum": {"algorithm": "crc32c", "value": _synth_crc32c_b64(part_data)},
                }
            ],
            auxiliary_artifacts=(),
        )
        w1 = FakeGcsTransferWorld()
        w1.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/manifest.json",
            json.dumps(manifest_bad_crc).encode("utf-8"),
        )
        w1.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-0000.parquet",
            part_data,
            crc32c_hash=bad_crc,
        )
        rt1 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w1.handle_cmd,
            stream_cmd_handler=w1.handle_stream_cmd,
            http_handler=w1.handle_http,
        )
        rc1, _, err1 = _invoke(
            self.mod,
            ["--source", SYNTH_GCS_SOURCE_URI, "--gcs-sign-sa", SYNTH_GCS_SIGN_SA],
            rt1,
        )
        self.assertEqual(rc1, 1)
        self.assertIn("crc32c", err1.lower())
        self.assertEqual(w1.target_blobs, {})

        # Manifest declaring sha256 on GCS must route to streaming (not silently bypass) and fail exit 2 under --require-server-side
        manifest_sha = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(part_data),
                    "row_count": 2,
                    "checksum": {"algorithm": "sha256", "value": _sha256_hex(part_data)},
                }
            ],
            auxiliary_artifacts=(),
        )
        w2 = FakeGcsTransferWorld()
        w2.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/manifest.json",
            json.dumps(manifest_sha).encode("utf-8"),
        )
        w2.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-0000.parquet",
            part_data,
        )
        rt2 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w2.handle_cmd,
            stream_cmd_handler=w2.handle_stream_cmd,
            http_handler=w2.handle_http,
        )
        rc2, _, _ = _invoke(
            self.mod,
            [
                "--source",
                SYNTH_GCS_SOURCE_URI,
                "--gcs-sign-sa",
                SYNTH_GCS_SIGN_SA,
                "--require-server-side",
            ],
            rt2,
        )
        self.assertEqual(rc2, 2)

        rt2_stream = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=w2.handle_cmd,
            stream_cmd_handler=w2.handle_stream_cmd,
            http_handler=w2.handle_http,
        )
        rc2_s, _, err2_s = _invoke(
            self.mod,
            ["--source", SYNTH_GCS_SOURCE_URI, "--gcs-sign-sa", SYNTH_GCS_SIGN_SA],
            rt2_stream,
        )
        self.assertEqual(rc2_s, 0, f"stderr={err2_s}")
        receipt2 = json.loads(
            w2.target_blobs[f"gcp/{SYNTH_GCS_RUN_ID}/transfer_receipt.json"].decode("utf-8")
        )
        self.assertEqual(receipt2["transport"], "stream_put_block")

        # Invalid gs:// URIs and empty --gcs-sign-sa -> exit 2
        for bad_argv in (
            ["--source", "gs://"],
            ["--source", "gs:///missing-bucket"],
            ["--source", "gs://bucket/prefix?query=1"],
            ["--source", SYNTH_GCS_SOURCE_URI, "--gcs-sign-sa", "   "],
        ):
            with self.subTest(argv=bad_argv):
                rt_bad = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
                rc_b, _, _ = _invoke(self.mod, bad_argv, rt_bad)
                self.assertEqual(rc_b, 2)

    def test_gcp_cloud_shell_over_5gib_guard_and_help_flag(self) -> None:
        six_gib = 6 * 1024 * 1024 * 1024
        synth_crc = _synth_crc32c_b64(b"huge-gcs-object")
        manifest = _build_gcp_storage_manifest(
            dataset_files=[
                {
                    "dataset": "billing_detailed",
                    "path": "datasets/billing_detailed/2025-01/part-huge.parquet",
                    "period": "2025-01",
                    "bytes": six_gib,
                    "row_count": 100,
                    "checksum": {"algorithm": "crc32c", "value": synth_crc},
                }
            ],
            auxiliary_artifacts=(),
        )
        world = FakeGcsTransferWorld()
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/manifest.json",
            json.dumps(manifest).encode("utf-8"),
        )
        world.add_gcs_object(
            SYNTH_GCS_BUCKET,
            f"{SYNTH_GCS_PREFIX}/datasets/billing_detailed/2025-01/part-huge.parquet",
            b"",
            crc32c_hash=synth_crc,
            override_size=six_gib,
        )

        # 1a. Streaming > 5 GiB in GCP Cloud Shell TTY + decline -> exit 2
        rt_decline = FakeRuntime(
            tty=True,
            prompt_responses=["n"],
            env={
                "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                "CLOUD_SHELL": "true",
            },
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc_d, out_d, err_d = _invoke(
            self.mod, ["--source", SYNTH_GCS_SOURCE_URI, "--dry-run"], rt_decline
        )
        self.assertEqual(rc_d, 2)
        self.assertIn("GCP Cloud Shell", out_d)
        self.assertIn("aborted", err_d.lower())

        # 1b. Streaming > 5 GiB in GCP Cloud Shell TTY + confirm -> proceeds (exit 0)
        rt_confirm = FakeRuntime(
            tty=True,
            prompt_responses=["y"],
            env={
                "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                "CLOUD_SHELL": "true",
            },
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc_c, out_c, err_c = _invoke(
            self.mod, ["--source", SYNTH_GCS_SOURCE_URI, "--dry-run"], rt_confirm
        )
        self.assertEqual(rc_c, 0, f"stderr={err_c}")
        self.assertIn("GCP Cloud Shell", out_c)
        self.assertEqual(len(rt_confirm.prompts), 1)

        # 1c. Streaming > 5 GiB in GCP Cloud Shell with --non-interactive -> exit 2 without prompting
        rt_ni = FakeRuntime(
            tty=True,
            prompt_responses=["y"],
            env={
                "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                "CLOUD_SHELL": "true",
            },
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc_ni, out_ni, err_ni = _invoke(
            self.mod,
            ["--source", SYNTH_GCS_SOURCE_URI, "--non-interactive", "--dry-run"],
            rt_ni,
        )
        self.assertEqual(rc_ni, 2)
        self.assertIn("GCP Cloud Shell", out_ni + err_ni)
        self.assertEqual(rt_ni.prompts, [])

        # 2. Server-side copy with --gcs-sign-sa in GCP Cloud Shell > 5 GiB -> no streaming warning or prompt
        rt_ss = FakeRuntime(
            tty=True,
            env={
                "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                "CLOUD_SHELL": "true",
            },
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc_ss, out_ss, err_ss = _invoke(
            self.mod,
            [
                "--source",
                SYNTH_GCS_SOURCE_URI,
                "--gcs-sign-sa",
                SYNTH_GCS_SIGN_SA,
                "--dry-run",
            ],
            rt_ss,
        )
        self.assertEqual(rc_ss, 0, f"stderr={err_ss}")
        self.assertIn("transport=put_block_from_url", out_ss)
        self.assertNotIn("timeout", (out_ss + err_ss).lower())
        self.assertEqual(rt_ss.prompts, [])

        # 3. --help documents --gcs-sign-sa and gs:// without any @*.iam.gserviceaccount.com literal
        rt_h = FakeRuntime()
        rc_h, out_h, _ = _invoke(self.mod, ["--help"], rt_h)
        self.assertEqual(rc_h, 0)
        self.assertIn("--gcs-sign-sa", out_h)
        self.assertIn("gs://<bucket>/<prefix>", out_h)


if __name__ == "__main__":
    unittest.main()
