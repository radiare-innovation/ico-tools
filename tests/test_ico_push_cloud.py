# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Seam tests for Azure Blob and AWS S3 BYO push in scripts/ico_push.sh (issue #7)."""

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

SYNTH_AZ_SOURCE_SAS_QUERY = (
    "sv=2020-10-02&sp=r&sr=c&se=2026-12-31T01:00:00Z&sig=syntheticAzSourceSig888"
)
SYNTH_AZ_SOURCE_BASE = "https://customerbyosa.blob.core.windows.net/ico-staging"
SYNTH_AZ_RUN_ID = "20260115T120000Z-azbyo"
SYNTH_AZ_SOURCE_RUN_URI = f"{SYNTH_AZ_SOURCE_BASE}/exports/{SYNTH_AZ_RUN_ID}"

SYNTH_S3_BUCKET = "customer-byo-cur-bucket"
SYNTH_S3_RUN_ID = "20260115T120000Z-awsbyo"
SYNTH_S3_PREFIX = f"staging/{SYNTH_S3_RUN_ID}"
SYNTH_S3_SOURCE_URI = f"s3://{SYNTH_S3_BUCKET}/{SYNTH_S3_PREFIX}"
SYNTH_S3_PRESIGN_QUERY = (
    "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=SYNTHCRED/20260115/us-east-1/s3/aws4_request"
    "&X-Amz-Date=20260115T120000Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host"
    "&X-Amz-Security-Token=syntheticSessionTok999&X-Amz-Signature=syntheticAwsSig999"
)


def _b64_md5(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def _invoke(mod: Any, argv: List[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = mod.main(argv, runtime=runtime)
    return rc, out.getvalue(), err.getvalue()


def _build_storage_manifest(
    *,
    hyperscaler: str,
    run_id: str,
    destination_uri: str,
    dataset_files: List[Dict[str, Any]],
    auxiliary_artifacts: Sequence[str] = ("handoff.txt", "export.log"),
    status: str = "complete",
    is_channel_partner: bool = False,
    commercial_pricing_valid: bool = True,
) -> Dict[str, Any]:
    schema_profile = (
        "azure.export.actual_cost.2021_10_01"
        if hyperscaler == "azure"
        else "aws.cur2.v1"
    )
    fmt = "parquet"
    comp = "snappy"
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
                "schema_profile": schema_profile,
                "format": fmt,
                "compression": comp,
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
        "hyperscaler": hyperscaler,
        "tool": {
            "name": f"{hyperscaler}_collect.sh",
            "version": "2.0.0",
            "run_id": run_id,
            "mode": "storage",
            "dry_run": False,
            "started_at": "2026-01-15T12:00:00Z",
            "completed_at": "2026-01-15T12:05:00Z",
        },
        "scope": {
            "contract_topology": "mca_direct" if hyperscaler == "azure" else "aws_organizations",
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
            "invoice_tie_formula": "SUM(Cost)",
            "anti_double_count_rules": [],
            "notes": [],
        },
        "handoff": {
            "destination_uri": destination_uri,
            "artifacts": ["manifest.json", *auxiliary_artifacts],
            "cleanup_not_performed": True,
        },
    }


class FakeCloudTransferWorld:
    """In-memory emulator for BYO Azure Blob source, BYO AWS S3 source, and ADLS Gen2 target."""

    def __init__(
        self,
        *,
        target_base_url: str = SYNTH_TARGET_BASE,
        allow_target_head: bool = True,
        omit_target_head_md5: bool = False,
        block_server_side_copy: bool = False,
        copy_block_error_status: int = 403,
        copy_block_error_code: str = "CannotVerifyCopySource",
        az_generate_sas_rc: int = 0,
        az_generate_sas_stderr: str = "",
        s3_presign_rc: int = 0,
        s3_presign_stderr: str = "",
    ) -> None:
        self.target_base_url = target_base_url.rstrip("/")
        self.allow_target_head = allow_target_head
        self.omit_target_head_md5 = omit_target_head_md5
        self.block_server_side_copy = block_server_side_copy
        self.copy_block_error_status = copy_block_error_status
        self.copy_block_error_code = copy_block_error_code
        self.az_generate_sas_rc = az_generate_sas_rc
        self.az_generate_sas_stderr = az_generate_sas_stderr
        self.s3_presign_rc = s3_presign_rc
        self.s3_presign_stderr = s3_presign_stderr

        # Azure BYO source blobs keyed by "<container>/<blob_name>" -> (bytes, headers)
        self.az_source_blobs: Dict[str, Tuple[bytes, Dict[str, str]]] = {}
        self.az_source_valid_sigs: set = {"syntheticAzSourceSig888"}
        self.az_source_http_ops: List[Tuple[str, str, Optional[str]]] = []

        # S3 BYO source objects keyed by (bucket, key) -> (bytes, head_meta_dict)
        self.s3_objects: Dict[Tuple[str, str], Tuple[bytes, Dict[str, Any]]] = {}

        # Target ADLS Gen2 state
        self.target_staged_blocks: Dict[str, Dict[str, bytes]] = {}
        self.target_blobs: Dict[str, bytes] = {}
        self.target_blob_md5: Dict[str, Optional[str]] = {}
        self.target_blob_metadata: Dict[str, Dict[str, str]] = {}
        self.target_commit_order: List[str] = []
        self.target_operations: List[Tuple[str, str, Optional[str], Optional[str]]] = []
        self.copy_source_ranges: List[Tuple[str, str]] = []

    def add_az_blob(
        self,
        container_blob_path: str,
        data: bytes,
        *,
        content_md5: Optional[str] = None,
        etag: Optional[str] = None,
        override_content_length: Optional[int] = None,
    ) -> None:
        hdrs: Dict[str, str] = {
            "Content-Length": str(
                override_content_length if override_content_length is not None else len(data)
            )
        }
        if content_md5 is not None:
            hdrs["Content-MD5"] = content_md5
        if etag is not None:
            hdrs["ETag"] = f'"{etag}"'
        self.az_source_blobs[container_blob_path.lstrip("/")] = (data, hdrs)

    def add_s3_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        etag: Optional[str] = None,
        checksum_sha256: Optional[str] = None,
        checksum_type: Optional[str] = None,
        override_content_length: Optional[int] = None,
    ) -> None:
        meta: Dict[str, Any] = {
            "ContentLength": (
                override_content_length if override_content_length is not None else len(data)
            ),
            "ETag": f'"{etag or hashlib.md5(data).hexdigest()}"',
        }
        if checksum_sha256 is not None:
            meta["ChecksumSHA256"] = checksum_sha256
        if checksum_type is not None:
            meta["ChecksumType"] = checksum_type
        self.s3_objects[(bucket, key.lstrip("/"))] = (data, meta)

    def seed_target_blob(
        self,
        rel_path: str,
        data: bytes,
        *,
        content_md5: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None,
    ) -> None:
        self.target_blobs[rel_path] = data
        self.target_blob_md5[rel_path] = content_md5
        self.target_blob_metadata[rel_path] = dict(metadata or {})

    def _fetch_copy_source(self, source_url: str, source_range: Optional[str]) -> Tuple[int, bytes, Dict[str, str]]:
        parsed = urllib.parse.urlsplit(source_url)
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        path = urllib.parse.unquote(parsed.path.lstrip("/"))

        if parsed.netloc.endswith(".blob.core.windows.net"):
            sig = qs.get("sig", [""])[0]
            if sig not in self.az_source_valid_sigs:
                return 403, b"Invalid source SAS", {"x-ms-error-code": "CannotVerifyCopySource"}
            if path not in self.az_source_blobs:
                return 404, b"Source blob not found", {"x-ms-error-code": "CannotVerifyCopySource"}
            raw_data, _ = self.az_source_blobs[path]
        elif parsed.netloc.endswith(".s3.amazonaws.com"):
            if qs.get("X-Amz-Signature", [""])[0] != "syntheticAwsSig999":
                return 403, b"Invalid S3 presign", {"x-ms-error-code": "CannotVerifyCopySource"}
            bucket = parsed.netloc.split(".s3.amazonaws.com", 1)[0]
            if (bucket, path) not in self.s3_objects:
                return 404, b"S3 source not found", {"x-ms-error-code": "CannotVerifyCopySource"}
            raw_data, _ = self.s3_objects[(bucket, path)]
        else:
            return 400, b"Unsupported copy source host", {"x-ms-error-code": "InvalidSourceUri"}

        if source_range:
            if not source_range.startswith("bytes="):
                return 400, b"Invalid x-ms-source-range", {}
            start_s, end_s = source_range[len("bytes=") :].split("-", 1)
            start = int(start_s)
            end = int(end_s)
            return 201, raw_data[start : end + 1], {}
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

        # Route 1: Azure BYO source blob HTTP requests (HEAD / GET / Range GET)
        if parsed.netloc == urllib.parse.urlsplit(SYNTH_AZ_SOURCE_BASE).netloc:
            qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
            sig = qs.get("sig", [""])[0]
            rel_container_blob = urllib.parse.unquote(parsed.path.lstrip("/"))
            self.az_source_http_ops.append((method, rel_container_blob, hdrs.get("range")))
            if sig not in self.az_source_valid_sigs:
                return HttpResponse(403, b"Source SAS unauthorized", {"x-ms-error-code": "AuthenticationFailed"})
            if rel_container_blob not in self.az_source_blobs:
                return HttpResponse(404, b"BlobNotFound", {"x-ms-error-code": "BlobNotFound"})
            raw_data, blob_hdrs = self.az_source_blobs[rel_container_blob]
            if method == "HEAD":
                return HttpResponse(200, b"", dict(blob_hdrs))
            if method == "GET":
                rng = hdrs.get("range")
                if rng and rng.startswith("bytes="):
                    start_s, end_s = rng[len("bytes=") :].split("-", 1)
                    start = int(start_s)
                    end = int(end_s)
                    sliced = raw_data[start : end + 1]
                    resp_hdrs = dict(blob_hdrs)
                    resp_hdrs["Content-Length"] = str(len(sliced))
                    resp_hdrs["Content-Range"] = f"bytes {start}-{start + len(sliced) - 1}/{len(raw_data)}"
                    return HttpResponse(206, sliced, resp_hdrs)
                return HttpResponse(200, raw_data, dict(blob_hdrs))
            return HttpResponse(405, b"Method Not Allowed", {})

        # Route 2: Intellibold ADLS Gen2 target landing zone
        if parsed.netloc != target_parsed.netloc:
            raise AssertionError(f"Unexpected HTTP host: {url}")
        prefix = target_parsed.path.rstrip("/") + "/"
        if not parsed.path.startswith(prefix):
            raise AssertionError(f"Path {parsed.path!r} outside target base {prefix!r}")
        rel = urllib.parse.unquote(parsed.path[len(prefix) :])
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        comp = qs.get("comp", [None])[0]
        copy_src = hdrs.get("x-ms-copy-source")
        op_kind = "block_from_url" if (comp == "block" and copy_src) else comp
        self.target_operations.append((method, rel, op_kind, hdrs.get("x-ms-source-range")))

        if qs.get("sig", [""])[0] != "syntheticTargetSig777":
            return HttpResponse(403, b"Bad target SAS", {"x-ms-error-code": "AuthenticationFailed"})

        if method == "HEAD":
            if not self.allow_target_head:
                return HttpResponse(
                    403, b"HEAD forbidden", {"x-ms-error-code": "AuthorizationPermissionMismatch"}
                )
            if rel not in self.target_blobs:
                return HttpResponse(404, b"", {"x-ms-error-code": "BlobNotFound"})
            rh = {"Content-Length": str(len(self.target_blobs[rel]))}
            if not self.omit_target_head_md5 and self.target_blob_md5.get(rel):
                rh["Content-MD5"] = str(self.target_blob_md5[rel])
            for mk, mv in self.target_blob_metadata.get(rel, {}).items():
                rh[f"x-ms-meta-{mk}"] = mv
            return HttpResponse(200, b"", rh)

        if method == "PUT":
            payload = body or b""
            if comp == "block" and copy_src:
                if payload:
                    return HttpResponse(400, b"Put Block From URL must have empty body", {})
                block_id = qs.get("blockid", [""])[0]
                if not block_id:
                    return HttpResponse(400, b"Missing blockid", {})
                if self.block_server_side_copy:
                    return HttpResponse(
                        self.copy_block_error_status,
                        f"<Error><Code>{self.copy_block_error_code}</Code></Error>".encode("utf-8"),
                        {
                            "x-ms-error-code": self.copy_block_error_code,
                            "x-ms-copy-source-status-code": "403",
                        },
                    )
                src_range = hdrs.get("x-ms-source-range")
                if src_range:
                    self.copy_source_ranges.append((rel, src_range))
                st, fetched, err_hdrs = self._fetch_copy_source(copy_src, src_range)
                if st != 201:
                    return HttpResponse(st, fetched, err_hdrs)
                self.target_staged_blocks.setdefault(rel, {})[block_id] = fetched
                return HttpResponse(201, b"", {"Content-MD5": _b64_md5(fetched)})

            if comp == "block":
                block_id = qs.get("blockid", [""])[0]
                if not block_id:
                    return HttpResponse(400, b"Missing blockid", {})
                req_md5 = hdrs.get("content-md5")
                if req_md5 and req_md5 != _b64_md5(payload):
                    return HttpResponse(400, b"Block Content-MD5 mismatch", {})
                self.target_staged_blocks.setdefault(rel, {})[block_id] = payload
                return HttpResponse(201, b"", {"Content-MD5": _b64_md5(payload)})

            if comp == "blocklist":
                root = ET.fromstring(payload.decode("utf-8"))
                staged = self.target_staged_blocks.get(rel, {})
                block_ids = [el.text or "" for el in root.findall("Latest")]
                if not block_ids:
                    return HttpResponse(400, b"Empty BlockList", {})
                if len({len(bid) for bid in block_ids}) != 1:
                    return HttpResponse(400, b"Unequal block ID lengths", {})
                assembled = bytearray()
                for bid in block_ids:
                    if bid not in staged:
                        return HttpResponse(400, f"Unknown block id {bid}".encode("utf-8"), {})
                    assembled.extend(staged[bid])
                final_bytes = bytes(assembled)
                req_blob_md5 = hdrs.get("x-ms-blob-content-md5")
                self.target_blobs[rel] = final_bytes
                self.target_blob_md5[rel] = req_blob_md5
                self.target_blob_metadata[rel] = {
                    k[len("x-ms-meta-") :]: v
                    for k, v in hdrs.items()
                    if k.startswith("x-ms-meta-")
                }
                self.target_commit_order.append(rel)
                return HttpResponse(201, b"", {})

            # Put Blob
            if hdrs.get("x-ms-blob-type") != "BlockBlob":
                return HttpResponse(400, b"Missing x-ms-blob-type", {})
            req_md5 = hdrs.get("content-md5")
            if req_md5 and req_md5 != _b64_md5(payload):
                return HttpResponse(400, b"Blob Content-MD5 mismatch", {})
            self.target_blobs[rel] = payload
            self.target_blob_md5[rel] = req_md5
            self.target_blob_metadata[rel] = {
                k[len("x-ms-meta-") :]: v
                for k, v in hdrs.items()
                if k.startswith("x-ms-meta-")
            }
            self.target_commit_order.append(rel)
            return HttpResponse(201, b"", {})

        return HttpResponse(405, b"Method Not Allowed", {})

    def handle_cmd(self, cmd: Sequence[str], **kw: Any) -> CmdResult:
        del kw
        if cmd[:4] == ("az", "storage", "container", "generate-sas"):
            if self.az_generate_sas_rc != 0:
                return CmdResult(self.az_generate_sas_rc, "", self.az_generate_sas_stderr or "az auth failed")
            return CmdResult(0, SYNTH_AZ_SOURCE_SAS_QUERY + "\n", "")

        if cmd and cmd[0] == "aws":
            # Strip optional --profile / --region pairs
            idx = 1
            while idx < len(cmd) and cmd[idx] in ("--profile", "--region"):
                idx += 2
            sub = cmd[idx:]
            if sub[:2] == ("s3api", "head-object"):
                bucket = sub[sub.index("--bucket") + 1]
                key = sub[sub.index("--key") + 1]
                if (bucket, key) not in self.s3_objects:
                    return CmdResult(254, "", "An error occurred (404) when calling the HeadObject operation: Not Found")
                _, meta = self.s3_objects[(bucket, key)]
                return CmdResult(0, json.dumps(meta), "")
            if sub[:2] == ("s3", "presign"):
                if self.s3_presign_rc != 0:
                    return CmdResult(self.s3_presign_rc, "", self.s3_presign_stderr or "presign failed")
                s3_uri = sub[2]
                rest = s3_uri[len("s3://") :]
                bucket, key = rest.split("/", 1)
                encoded_key = urllib.parse.quote(key, safe="/")
                return CmdResult(
                    0,
                    f"https://{bucket}.s3.amazonaws.com/{encoded_key}?{SYNTH_S3_PRESIGN_QUERY}\n",
                    "",
                )
        raise AssertionError(f"Unexpected run_cmd call: {cmd!r}")

    def handle_stream_cmd(
        self, cmd: Sequence[str], *, chunk_size: int = 4 * 1024 * 1024, **kw: Any
    ) -> CmdStream:
        del kw
        if cmd and cmd[0] == "aws":
            idx = 1
            while idx < len(cmd) and cmd[idx] in ("--profile", "--region"):
                idx += 2
            sub = cmd[idx:]
            if sub[:2] == ("s3", "cp") and len(sub) >= 4 and sub[3] == "-":
                s3_uri = sub[2]
                rest = s3_uri[len("s3://") :]
                bucket, key = rest.split("/", 1)
                if (bucket, key) not in self.s3_objects:
                    return CmdStream([], returncode=1, stderr="fatal error: An error occurred (404)")
                raw_data, _ = self.s3_objects[(bucket, key)]
                step = max(1, min(chunk_size, 256 * 1024))
                chunks = [raw_data[i : i + step] for i in range(0, len(raw_data), step)]
                return CmdStream(chunks, returncode=0, stderr="")
        raise AssertionError(f"Unexpected stream_cmd call: {cmd!r}")


class IcoPushAzureBlobServerSideTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_azure_byo_server_side_multiblock_put_block_from_url_with_az_user_delegation_sas(self) -> None:
        world = FakeCloudTransferWorld()
        large_payload = (b"az-parquet-block" * 65536) * 2 + b"-tail"  # > 2 MiB
        empty_payload = b""
        aux_handoff = b"Azure BYO handoff\n"
        aux_log = b"Azure BYO log\n"

        manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(large_payload),
                    "row_count": 100,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(large_payload)},
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-empty.parquet",
                    "period": "2025-01",
                    "bytes": 0,
                    "row_count": 0,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(empty_payload)},
                },
            ],
            auxiliary_artifacts=("handoff.txt", "export.log"),
        )
        manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")

        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"
        world.add_az_blob(f"{src_prefix}/manifest.json", manifest_bytes, content_md5=_b64_md5(manifest_bytes))
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
            large_payload,
            content_md5=_b64_md5(large_payload),
            etag="0x8DC1234567890AB",
        )
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-empty.parquet",
            empty_payload,
            content_md5=_b64_md5(empty_payload),
            etag="0x8DC1234567890AC",
        )
        world.add_az_blob(f"{src_prefix}/handoff.txt", aux_handoff, content_md5=_b64_md5(aux_handoff))
        world.add_az_blob(f"{src_prefix}/export.log", aux_log, content_md5=_b64_md5(aux_log))

        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            http_handler=world.handle_http,
        )
        rc, stdout, stderr = _invoke(
            self.mod,
            [
                "--source",
                SYNTH_AZ_SOURCE_RUN_URI,
                "--copy-block-size-mb",
                "1",
            ],
            rt,
        )
        self.assertEqual(rc, 0, f"stderr={stderr}")

        # Must have minted Azure User Delegation SAS via active Azure CLI login (--as-user --auth-mode login)
        az_calls = [c.cmd for c in rt.cmd_calls if c.cmd[:4] == ("az", "storage", "container", "generate-sas")]
        self.assertEqual(len(az_calls), 1)
        self.assertIn("--as-user", az_calls[0])
        self.assertIn("--auth-mode", az_calls[0])
        self.assertIn("login", az_calls[0])
        self.assertIn("--https-only", az_calls[0])

        # Verify 4-phase atomic upload order
        dst_prefix = f"azure/{SYNTH_AZ_RUN_ID}"
        expected_order = [
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-empty.parquet",
            f"{dst_prefix}/handoff.txt",
            f"{dst_prefix}/export.log",
            f"{dst_prefix}/manifest.json",
            f"{dst_prefix}/transfer_receipt.json",
        ]
        self.assertEqual(world.target_commit_order, expected_order)

        # Verify multi-block Put Block From URL with x-ms-source-range and zero GET downloads of data blobs
        large_dst = f"{dst_prefix}/datasets/usage_actual/2025-01/part-0000.parquet"
        copy_ops = [
            op for op in world.target_operations if op[0] == "PUT" and op[1] == large_dst and op[2] == "block_from_url"
        ]
        self.assertEqual(len(copy_ops), 3)
        self.assertEqual(
            [op[3] for op in copy_ops],
            [
                "bytes=0-1048575",
                "bytes=1048576-2097151",
                f"bytes=2097152-{len(large_payload) - 1}",
            ],
        )
        self.assertEqual(world.target_blobs[large_dst], large_payload)
        self.assertEqual(world.target_blob_md5[large_dst], _b64_md5(large_payload))

        # Zero dataset bytes were downloaded to Cloud Shell (only manifest.json + small auxiliary artifacts were streamed)
        dataset_gets = [
            op for op in world.az_source_http_ops if op[0] == "GET" and "/datasets/" in op[1]
        ]
        self.assertEqual(dataset_gets, [])

        # Verify receipt contents and strict redaction of BOTH source and target SAS
        receipt_text = world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        for text in (stdout, stderr, receipt_text):
            self.assertNotIn("syntheticTargetSig777", text)
            self.assertNotIn("syntheticAzSourceSig888", text)
            self.assertNotIn("sv=2020-10-02", text)
            self.assertNotIn("?sig=", text)

        receipt = json.loads(receipt_text)
        self.assertEqual(receipt["schema_version"], "1.0")
        self.assertEqual(receipt["status"], "complete")
        self.assertEqual(receipt["transport"], "put_block_from_url")
        self.assertEqual(receipt["endpoints"]["source_uri"], SYNTH_AZ_SOURCE_RUN_URI)
        self.assertEqual(receipt["endpoints"]["target_base_uri"], SYNTH_TARGET_BASE)
        self.assertTrue(receipt["source_cleanup_not_performed"])

        by_path = {f["path"]: f for f in receipt["files"]}
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["transport"],
            "put_block_from_url",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["target_content_md5"],
            _b64_md5(large_payload),
        )
        self.assertIsNone(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["computed_sha256"]
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["verification_method"],
            "source_content_md5_and_head_bytes_and_content_md5",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-empty.parquet"]["transport"],
            "put_blob_empty",
        )
        # Auxiliary handoff.artifacts must always stream and populate computed_sha256
        self.assertEqual(
            by_path["handoff.txt"]["computed_sha256"],
            hashlib.sha256(aux_handoff).hexdigest(),
        )
        self.assertEqual(
            by_path["export.log"]["computed_sha256"],
            hashlib.sha256(aux_log).hexdigest(),
        )

    def test_azure_byo_accepts_source_sas_via_file_stdin_env_and_hidden_prompt_and_refuses_cli_sig(
        self,
    ) -> None:
        # 1. Refuses raw source SAS ?sig= on CLI args with exit 2 and zero leak
        rt_bad = FakeRuntime()
        rc, stdout, stderr = _invoke(
            self.mod,
            ["--source", f"{SYNTH_AZ_SOURCE_RUN_URI}?{SYNTH_AZ_SOURCE_SAS_QUERY}"],
            rt_bad,
        )
        self.assertEqual(rc, 2)
        self.assertNotIn("syntheticAzSourceSig888", stdout + stderr)
        self.assertEqual(rt_bad.http_calls, [])

        # 2. Accepts read-only source SAS via --source-sas-file, -, ICO_SOURCE_SAS_URL, and hidden prompt
        payload = b"small-az-byo-file"
        manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 1,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(payload)},
                }
            ],
            auxiliary_artifacts=("handoff.txt",),
        )
        manifest_bytes = json.dumps(manifest).encode("utf-8")
        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"

        with tempfile.TemporaryDirectory() as tmpdir:
            src_sas_file = Path(tmpdir) / "source.sas"
            src_sas_file.write_text(f"{SYNTH_AZ_SOURCE_BASE}?{SYNTH_AZ_SOURCE_SAS_QUERY}\n", encoding="utf-8")

            channels = ["file", "stdin", "env", "tty_prompt"]
            for channel in channels:
                with self.subTest(channel=channel):
                    world = FakeCloudTransferWorld(az_generate_sas_rc=1 if channel == "tty_prompt" else 0)
                    world.add_az_blob(f"{src_prefix}/manifest.json", manifest_bytes, content_md5=_b64_md5(manifest_bytes))
                    world.add_az_blob(
                        f"{src_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
                        payload,
                        content_md5=_b64_md5(payload),
                    )
                    world.add_az_blob(f"{src_prefix}/handoff.txt", b"ok\n", content_md5=_b64_md5(b"ok\n"))

                    argv = ["--source", SYNTH_AZ_SOURCE_RUN_URI, "--dry-run"]
                    env = {"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS}
                    kwargs: Dict[str, Any] = {
                        "cmd_handler": world.handle_cmd,
                        "http_handler": world.handle_http,
                    }
                    if channel == "file":
                        argv.extend(["--source-sas-file", str(src_sas_file)])
                    elif channel == "stdin":
                        argv.extend(["--source-sas-file", "-"])
                        kwargs["stdin_text"] = SYNTH_AZ_SOURCE_SAS_QUERY + "\n"
                    elif channel == "env":
                        env["ICO_SOURCE_SAS_URL"] = f"{SYNTH_AZ_SOURCE_BASE}?{SYNTH_AZ_SOURCE_SAS_QUERY}"
                    elif channel == "tty_prompt":
                        kwargs["tty"] = True
                        kwargs["secret_prompt_responses"] = [SYNTH_AZ_SOURCE_SAS_QUERY]
                    kwargs["env"] = env

                    rt = FakeRuntime(**kwargs)
                    rc, stdout, stderr = _invoke(self.mod, argv, rt)
                    self.assertEqual(rc, 0, f"channel={channel} stderr={stderr}")
                    combined = stdout + "\n" + stderr
                    self.assertNotIn("syntheticAzSourceSig888", combined)
                    self.assertNotIn("syntheticTargetSig777", combined)
                    self.assertIn("DRY-RUN OK", stdout)
                    if channel in ("file", "stdin", "env"):
                        self.assertEqual(rt.cmd_calls, [])
                    else:
                        self.assertEqual(len(rt.secret_prompts), 1)


class IcoPushAwsS3ServerSideTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_aws_s3_byo_server_side_multiblock_presign_all_checksums_and_redaction(self) -> None:
        world = FakeCloudTransferWorld()
        full_obj_payload = (b"aws-cur2-parquet-" * 65536) + b"end"  # > 1 MiB
        composite_payload = b"multipart-composite-object-payload"
        etag_payload = b"etag-only-object-payload"
        aux_handoff = b"AWS BYO handoff\n"

        composite_val = f"{_sha256_b64(composite_payload)}-2"
        etag_val = hashlib.md5(etag_payload).hexdigest()

        manifest = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-full.parquet",
                    "period": "2025-01",
                    "bytes": len(full_obj_payload),
                    "row_count": 200,
                    "checksum": {
                        "algorithm": "sha256_full_object",
                        "value": _sha256_b64(full_obj_payload),
                    },
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-composite.parquet",
                    "period": "2025-01",
                    "bytes": len(composite_payload),
                    "row_count": 50,
                    "checksum": {"algorithm": "sha256_composite", "value": composite_val},
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-etag.parquet",
                    "period": "2025-01",
                    "bytes": len(etag_payload),
                    "row_count": 25,
                    "checksum": {"algorithm": "etag", "value": etag_val},
                },
            ],
            auxiliary_artifacts=("handoff.txt",),
        )
        manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")

        world.add_s3_object(SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", manifest_bytes)
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-full.parquet",
            full_obj_payload,
            checksum_sha256=_sha256_b64(full_obj_payload),
            checksum_type="FULL_OBJECT",
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-composite.parquet",
            composite_payload,
            checksum_sha256=composite_val,
            checksum_type="COMPOSITE",
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-etag.parquet",
            etag_payload,
            etag=etag_val,
        )
        world.add_s3_object(SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/handoff.txt", aux_handoff)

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
                SYNTH_S3_SOURCE_URI,
                "--copy-block-size-mb",
                "1",
                "--aws-profile",
                "billing-ro",
                "--aws-region",
                "us-east-1",
            ],
            rt,
        )
        self.assertEqual(rc, 0, f"stderr={stderr}")

        # Verify AWS CLI received --profile / --region and used s3api head-object + s3 presign
        head_calls = [c.cmd for c in rt.cmd_calls if "head-object" in c.cmd]
        presign_calls = [c.cmd for c in rt.cmd_calls if "presign" in c.cmd]
        self.assertEqual(len(head_calls), 4)
        self.assertEqual(len(presign_calls), 3)
        for cmd in head_calls + presign_calls:
            self.assertIn("--profile", cmd)
            self.assertIn("billing-ro", cmd)
            self.assertIn("--region", cmd)
            self.assertIn("us-east-1", cmd)

        # Only manifest.json and small auxiliary handoff.txt were streamed via aws s3 cp - (zero dataset files downloaded!)
        self.assertEqual(len(rt.stream_cmd_calls), 2)
        streamed_uris = [" ".join(c.cmd) for c in rt.stream_cmd_calls]
        self.assertTrue(any("manifest.json" in u for u in streamed_uris))
        self.assertTrue(any("handoff.txt" in u for u in streamed_uris))
        self.assertFalse(any("/datasets/" in u for u in streamed_uris))

        # Verify 4-phase upload order and exact byte reconstruction
        dst_prefix = f"aws/{SYNTH_S3_RUN_ID}"
        self.assertEqual(
            world.target_commit_order,
            [
                f"{dst_prefix}/datasets/usage_actual/2025-01/part-full.parquet",
                f"{dst_prefix}/datasets/usage_actual/2025-01/part-composite.parquet",
                f"{dst_prefix}/datasets/usage_actual/2025-01/part-etag.parquet",
                f"{dst_prefix}/handoff.txt",
                f"{dst_prefix}/manifest.json",
                f"{dst_prefix}/transfer_receipt.json",
            ],
        )
        full_dst = f"{dst_prefix}/datasets/usage_actual/2025-01/part-full.parquet"
        full_copy_ops = [
            op for op in world.target_operations if op[0] == "PUT" and op[1] == full_dst and op[2] == "block_from_url"
        ]
        self.assertEqual(len(full_copy_ops), 2)
        self.assertEqual(world.target_blobs[full_dst], full_obj_payload)
        self.assertIsNone(world.target_blob_md5[full_dst])

        # Verify receipt integrity and ZERO presigned or target SAS leakage
        receipt_text = world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        for text in (stdout, stderr, receipt_text):
            self.assertNotIn("syntheticAwsSig999", text)
            self.assertNotIn("syntheticSessionTok999", text)
            self.assertNotIn("X-Amz-Signature", text)
            self.assertNotIn("syntheticTargetSig777", text)
            self.assertNotIn("sv=2020-10-02", text)

        receipt = json.loads(receipt_text)
        self.assertEqual(receipt["transport"], "put_block_from_url")
        self.assertEqual(receipt["endpoints"]["source_uri"], SYNTH_S3_SOURCE_URI)
        by_path = {f["path"]: f for f in receipt["files"]}
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-full.parquet"]["verification_method"],
            "source_sha256_full_object_and_head_bytes",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-composite.parquet"]["verification_method"],
            "source_sha256_composite_and_head_bytes",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-etag.parquet"]["verification_method"],
            "source_etag_and_head_bytes_and_content_md5",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-etag.parquet"]["target_content_md5"],
            _b64_md5(etag_payload),
        )
        self.assertEqual(
            by_path["handoff.txt"]["computed_sha256"],
            hashlib.sha256(aux_handoff).hexdigest(),
        )
        self.assertTrue(all(f["verified"] is True for f in receipt["files"]))

    def test_aws_s3_byo_rcw_skip_verified_resume_and_cw_write_only_mode(self) -> None:
        payload_skip = b"already-landed-s3-object"
        payload_new = b"needs-copy-s3-object"
        manifest = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-skip.parquet",
                    "period": "2025-01",
                    "bytes": len(payload_skip),
                    "row_count": 10,
                    "checksum": {
                        "algorithm": "sha256_full_object",
                        "value": _sha256_b64(payload_skip),
                    },
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-new.parquet",
                    "period": "2025-01",
                    "bytes": len(payload_new),
                    "row_count": 10,
                    "checksum": {
                        "algorithm": "sha256_full_object",
                        "value": _sha256_b64(payload_new),
                    },
                },
            ],
            auxiliary_artifacts=(),
        )
        manifest_bytes = json.dumps(manifest).encode("utf-8")

        # 1a. rcw resume MUST NOT skip non-MD5 blob on matching size alone (or unverified metadata)
        world_rcw = FakeCloudTransferWorld(allow_target_head=True)
        world_rcw.add_s3_object(SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", manifest_bytes)
        world_rcw.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-skip.parquet",
            payload_skip,
            checksum_sha256=_sha256_b64(payload_skip),
            checksum_type="FULL_OBJECT",
        )
        world_rcw.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-new.parquet",
            payload_new,
            checksum_sha256=_sha256_b64(payload_new),
            checksum_type="FULL_OBJECT",
        )
        dst_prefix = f"aws/{SYNTH_S3_RUN_ID}"
        # Seed part-skip with same length but WITHOUT verified metadata -> must NOT skip!
        world_rcw.seed_target_blob(
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-skip.parquet",
            b"X" * len(payload_skip),
            metadata={"ico_sha256": hashlib.sha256(payload_skip).hexdigest()},
        )

        rt_rcw = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_rcw.handle_cmd,
            stream_cmd_handler=world_rcw.handle_stream_cmd,
            http_handler=world_rcw.handle_http,
        )
        rc, _, stderr = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_rcw)
        self.assertEqual(rc, 0, f"stderr={stderr}")
        receipt_first = json.loads(
            world_rcw.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        )
        by_path_first = {f["path"]: f for f in receipt_first["files"]}
        self.assertEqual(
            by_path_first["datasets/usage_actual/2025-01/part-skip.parquet"]["transport"],
            "put_block_from_url",
        )
        self.assertEqual(
            world_rcw.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-skip.parquet"],
            payload_skip,
        )
        # Verified upload stamped x-ms-meta-ico_sha256 and ico_checksum_verified=true
        stamped = world_rcw.target_blob_metadata[
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-skip.parquet"
        ]
        self.assertEqual(stamped.get("ico_checksum_verified"), "true")
        self.assertEqual(stamped.get("ico_sha256"), hashlib.sha256(payload_skip).hexdigest())

        # 1b. Second rcw resume after verified upload: part-skip is skipped, part-new removed and re-copied
        del world_rcw.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-new.parquet"]
        rt_rcw2 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_rcw.handle_cmd,
            stream_cmd_handler=world_rcw.handle_stream_cmd,
            http_handler=world_rcw.handle_http,
        )
        rc1b, _, stderr1b = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_rcw2)
        self.assertEqual(rc1b, 0, f"stderr={stderr1b}")
        receipt_rcw = json.loads(
            world_rcw.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        )
        by_path = {f["path"]: f for f in receipt_rcw["files"]}
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-skip.parquet"]["transport"],
            "skipped_verified",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-new.parquet"]["transport"],
            "put_block_from_url",
        )

        # 2. cw write-only target SAS -> degrades gracefully and completes server-side copy
        world_cw = FakeCloudTransferWorld(allow_target_head=False)
        world_cw.add_s3_object(SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", manifest_bytes)
        world_cw.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-skip.parquet",
            payload_skip,
            checksum_sha256=_sha256_b64(payload_skip),
            checksum_type="FULL_OBJECT",
        )
        world_cw.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-new.parquet",
            payload_new,
            checksum_sha256=_sha256_b64(payload_new),
            checksum_type="FULL_OBJECT",
        )
        rt_cw = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_cw.handle_cmd,
            stream_cmd_handler=world_cw.handle_stream_cmd,
            http_handler=world_cw.handle_http,
        )
        rc2, _, stderr2 = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_cw)
        self.assertEqual(rc2, 0, f"stderr={stderr2}")
        receipt_cw = json.loads(
            world_cw.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        )
        self.assertEqual(receipt_cw["endpoints"]["target_sas_permissions_mode"], "cw")
        self.assertEqual(receipt_cw["transport"], "put_block_from_url")


class IcoPushMetadataVerificationAndResumeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_precopy_metadata_checksum_mismatch_hard_fails_before_any_target_put(self) -> None:
        payload = b"checksum-verification-payload"

        # 1. Azure content_md5 mismatch -> exit 1, zero target PUTs, no receipt
        world_az = FakeCloudTransferWorld()
        az_manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 5,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(payload)},
                }
            ],
            auxiliary_artifacts=(),
        )
        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"
        world_az.add_az_blob(f"{src_prefix}/manifest.json", json.dumps(az_manifest).encode("utf-8"))
        world_az.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
            payload,
            content_md5=_b64_md5(b"tampered-bytes-different-md5"),
        )
        rt_az = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_az.handle_cmd,
            http_handler=world_az.handle_http,
        )
        rc, _, stderr = _invoke(self.mod, ["--source", SYNTH_AZ_SOURCE_RUN_URI], rt_az)
        self.assertEqual(rc, 1)
        self.assertIn("content_md5", stderr.lower())
        self.assertEqual(world_az.target_blobs, {})
        self.assertEqual(world_az.target_operations, [])

        # 2. AWS S3 sha256_full_object, sha256_composite, and etag mismatches -> exit 1, zero PUTs
        s3_cases = [
            (
                "sha256_full_object",
                _sha256_b64(payload),
                {"checksum_sha256": _sha256_b64(b"other"), "checksum_type": "FULL_OBJECT"},
            ),
            (
                "sha256_composite",
                f"{_sha256_b64(payload)}-3",
                {"checksum_sha256": f"{_sha256_b64(b'other')}-3", "checksum_type": "COMPOSITE"},
            ),
            (
                "etag",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                {"etag": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
            ),
        ]
        for algo, declared_val, s3_kwargs in s3_cases:
            with self.subTest(algo=algo):
                world_s3 = FakeCloudTransferWorld()
                s3_manifest = _build_storage_manifest(
                    hyperscaler="aws",
                    run_id=SYNTH_S3_RUN_ID,
                    destination_uri=SYNTH_S3_SOURCE_URI,
                    dataset_files=[
                        {
                            "dataset": "usage_actual",
                            "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                            "period": "2025-01",
                            "bytes": len(payload),
                            "row_count": 5,
                            "checksum": {"algorithm": algo, "value": declared_val},
                        }
                    ],
                    auxiliary_artifacts=(),
                )
                world_s3.add_s3_object(
                    SYNTH_S3_BUCKET,
                    f"{SYNTH_S3_PREFIX}/manifest.json",
                    json.dumps(s3_manifest).encode("utf-8"),
                )
                world_s3.add_s3_object(
                    SYNTH_S3_BUCKET,
                    f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-0000.parquet",
                    payload,
                    **s3_kwargs,
                )
                rt_s3 = FakeRuntime(
                    env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                    cmd_handler=world_s3.handle_cmd,
                    stream_cmd_handler=world_s3.handle_stream_cmd,
                    http_handler=world_s3.handle_http,
                )
                rc_s3, _, stderr_s3 = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_s3)
                self.assertEqual(rc_s3, 1)
                self.assertIn(algo, stderr_s3.lower())
                self.assertEqual(world_s3.target_blobs, {})
                self.assertEqual(world_s3.target_operations, [])

    def test_azure_byo_rcw_resume_skips_only_matching_bytes_and_content_md5(self) -> None:
        p_skip = b"azure-resume-exact-match"
        p_wrong_md5 = b"azure-resume-wrong-md5!!"
        p_no_md5 = b"azure-resume-no-md5-val!"

        manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-skip.parquet",
                    "period": "2025-01",
                    "bytes": len(p_skip),
                    "row_count": 1,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(p_skip)},
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-wrong-md5.parquet",
                    "period": "2025-01",
                    "bytes": len(p_wrong_md5),
                    "row_count": 1,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(p_wrong_md5)},
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-no-md5.parquet",
                    "period": "2025-01",
                    "bytes": len(p_no_md5),
                    "row_count": 1,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(p_no_md5)},
                },
            ],
            auxiliary_artifacts=(),
        )
        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"
        dst_prefix = f"azure/{SYNTH_AZ_RUN_ID}"

        world = FakeCloudTransferWorld(allow_target_head=True)
        world.add_az_blob(f"{src_prefix}/manifest.json", json.dumps(manifest).encode("utf-8"))
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-skip.parquet",
            p_skip,
            content_md5=_b64_md5(p_skip),
        )
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-wrong-md5.parquet",
            p_wrong_md5,
            content_md5=_b64_md5(p_wrong_md5),
        )
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-no-md5.parquet",
            p_no_md5,
            content_md5=_b64_md5(p_no_md5),
        )

        # Seed target: exact match (skip), wrong md5 (re-copy), missing md5 (re-copy)
        world.seed_target_blob(
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-skip.parquet",
            p_skip,
            content_md5=_b64_md5(p_skip),
        )
        world.seed_target_blob(
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-wrong-md5.parquet",
            b"X" * len(p_wrong_md5),
            content_md5=_b64_md5(b"X" * len(p_wrong_md5)),
        )
        world.seed_target_blob(
            f"{dst_prefix}/datasets/usage_actual/2025-01/part-no-md5.parquet",
            p_no_md5,
            content_md5=None,
        )

        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            http_handler=world.handle_http,
        )
        rc, _, stderr = _invoke(self.mod, ["--source", SYNTH_AZ_SOURCE_RUN_URI], rt)
        self.assertEqual(rc, 0, f"stderr={stderr}")

        receipt = json.loads(world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8"))
        by_path = {f["path"]: f for f in receipt["files"]}
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-skip.parquet"]["transport"],
            "skipped_verified",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-wrong-md5.parquet"]["transport"],
            "put_block_from_url",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-no-md5.parquet"]["transport"],
            "put_block_from_url",
        )
        self.assertEqual(
            world.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-wrong-md5.parquet"],
            p_wrong_md5,
        )
        self.assertEqual(
            world.target_blob_md5[f"{dst_prefix}/datasets/usage_actual/2025-01/part-no-md5.parquet"],
            _b64_md5(p_no_md5),
        )

    def test_rcw_post_copy_head_missing_content_md5_hard_fails_without_receipt(self) -> None:
        """Under rcw, post-copy HEAD omitting Content-MD5 when expected must fail exit 1 with no receipt."""
        payload = b"azure-post-copy-head-missing-md5-payload"
        manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 3,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(payload)},
                }
            ],
            auxiliary_artifacts=(),
        )
        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"
        dst_prefix = f"azure/{SYNTH_AZ_RUN_ID}"

        world = FakeCloudTransferWorld(allow_target_head=True, omit_target_head_md5=True)
        world.add_az_blob(f"{src_prefix}/manifest.json", json.dumps(manifest).encode("utf-8"))
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
            payload,
            content_md5=_b64_md5(payload),
        )

        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            http_handler=world.handle_http,
        )
        rc, _, stderr = _invoke(self.mod, ["--source", SYNTH_AZ_SOURCE_RUN_URI], rt)
        self.assertEqual(rc, 1)
        self.assertIn("content-md5", stderr.lower())
        self.assertNotIn(f"{dst_prefix}/transfer_receipt.json", world.target_blobs)

        # Direct invariant check: _server_side_verification_method never claims *_and_content_md5
        # when md5_verified=False, and cw mode never claims head_bytes_and_content_md5.
        for algo in ("content_md5", "etag", "sha256_full_object", None):
            method_rcw_unverified = self.mod._server_side_verification_method(
                algo, head_supported=True, md5_verified=False
            )
            self.assertNotIn("and_content_md5", method_rcw_unverified)
            method_cw = self.mod._server_side_verification_method(
                algo, head_supported=False, md5_verified=(algo == "content_md5")
            )
            self.assertNotIn("head_bytes", method_cw)

    def test_cloud_manifest_sha256_without_source_sha256_full_object_streams_or_fails_require_server_side(
        self,
    ) -> None:
        """Declared sha256 without source sha256_full_object must stream-verify (or exit 2 if --require-server-side)."""
        payload = b"s3-sha256-streaming-verification-payload-0123456789"
        valid_sha256 = hashlib.sha256(payload).hexdigest()
        wrong_sha256 = hashlib.sha256(b"different-bytes-for-mismatch").hexdigest()
        rel_path = "datasets/usage_actual/2025-01/part-0000.parquet"
        dst_prefix = f"aws/{SYNTH_S3_RUN_ID}"

        def _make_world(declared_sha256: str) -> FakeCloudTransferWorld:
            manifest = _build_storage_manifest(
                hyperscaler="aws",
                run_id=SYNTH_S3_RUN_ID,
                destination_uri=SYNTH_S3_SOURCE_URI,
                dataset_files=[
                    {
                        "dataset": "usage_actual",
                        "path": rel_path,
                        "period": "2025-01",
                        "bytes": len(payload),
                        "row_count": 4,
                        "checksum": {"algorithm": "sha256", "value": declared_sha256},
                    }
                ],
                auxiliary_artifacts=(),
            )
            w = FakeCloudTransferWorld(allow_target_head=True)
            w.add_s3_object(
                SYNTH_S3_BUCKET,
                f"{SYNTH_S3_PREFIX}/manifest.json",
                json.dumps(manifest).encode("utf-8"),
            )
            # Source S3 object has NO ChecksumSHA256 / sha256_full_object metadata
            w.add_s3_object(
                SYNTH_S3_BUCKET,
                f"{SYNTH_S3_PREFIX}/{rel_path}",
                payload,
            )
            return w

        # 1. Default mode with valid sha256 -> routes to streaming, verifies SHA-256, succeeds exit 0
        world_ok = _make_world(valid_sha256)
        rt_ok = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_ok.handle_cmd,
            stream_cmd_handler=world_ok.handle_stream_cmd,
            http_handler=world_ok.handle_http,
        )
        rc_ok, _, stderr_ok = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_ok)
        self.assertEqual(rc_ok, 0, f"stderr={stderr_ok}")
        block_from_url_ops = [op for op in world_ok.target_operations if op[2] == "block_from_url"]
        self.assertEqual(block_from_url_ops, [])
        receipt = json.loads(world_ok.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8"))
        by_path = {f["path"]: f for f in receipt["files"]}
        self.assertEqual(by_path[rel_path]["transport"], "stream_put_block")
        self.assertEqual(by_path[rel_path]["computed_sha256"], valid_sha256)
        self.assertEqual(by_path[rel_path]["verification_method"], "stream_sha256_and_head_content_md5")
        self.assertTrue(by_path[rel_path]["verified"])

        # 2. Default mode with mismatched sha256 -> streams, detects mismatch, fails exit 1, no receipt
        world_bad = _make_world(wrong_sha256)
        rt_bad = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_bad.handle_cmd,
            stream_cmd_handler=world_bad.handle_stream_cmd,
            http_handler=world_bad.handle_http,
        )
        rc_bad, _, stderr_bad = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_bad)
        self.assertEqual(rc_bad, 1)
        self.assertIn("sha256", stderr_bad.lower())
        self.assertNotIn(f"{dst_prefix}/{rel_path}", world_bad.target_blobs)
        self.assertNotIn(f"{dst_prefix}/transfer_receipt.json", world_bad.target_blobs)

        # 3. --require-server-side -> hard fails exit 2 before any target PUT, no receipt
        world_req = _make_world(valid_sha256)
        rt_req = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_req.handle_cmd,
            stream_cmd_handler=world_req.handle_stream_cmd,
            http_handler=world_req.handle_http,
        )
        rc_req, _, stderr_req = _invoke(
            self.mod, ["--source", SYNTH_S3_SOURCE_URI, "--require-server-side"], rt_req
        )
        self.assertEqual(rc_req, 2)
        self.assertIn("sha256", stderr_req.lower())
        self.assertEqual(world_req.target_blobs, {})
        self.assertEqual(world_req.target_operations, [])

        # 4. Cloud Shell > 5 GiB guard triggers when sha256 streaming fallback exceeds 5 GiB
        big_size = 6 * 1024 * 1024 * 1024
        manifest_big = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": rel_path,
                    "period": "2025-01",
                    "bytes": big_size,
                    "row_count": 1000,
                    "checksum": {"algorithm": "sha256", "value": valid_sha256},
                }
            ],
            auxiliary_artifacts=(),
        )
        world_big = FakeCloudTransferWorld(allow_target_head=True)
        world_big.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/manifest.json",
            json.dumps(manifest_big).encode("utf-8"),
        )
        world_big.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/{rel_path}",
            payload,
            override_content_length=big_size,
        )
        rt_big = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS, "AWS_CLOUDSHELL": "1"},
            tty=True,
            prompt_responses=["n"],
            cmd_handler=world_big.handle_cmd,
            stream_cmd_handler=world_big.handle_stream_cmd,
            http_handler=world_big.handle_http,
        )
        rc_big, _, stderr_big = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt_big)
        self.assertEqual(rc_big, 2)
        self.assertIn("cloudshell", stderr_big.lower())
        self.assertNotIn(f"{dst_prefix}/transfer_receipt.json", world_big.target_blobs)


class IcoPushFallbackAndRequireServerSideTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_aws_s3_firewall_block_automatically_falls_back_to_zero_disk_streaming(self) -> None:
        world = FakeCloudTransferWorld(
            block_server_side_copy=True,
            copy_block_error_status=403,
            copy_block_error_code="CannotVerifyCopySource",
        )
        p1 = (b"s3-stream-fallback-" * 65536) + b"-end"  # > 1 MiB
        p2 = b"s3-second-file-composite"
        comp_val = f"{_sha256_b64(p2)}-2"
        aux_handoff = b"handoff-fallback\n"

        manifest = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(p1),
                    "row_count": 100,
                    "checksum": {"algorithm": "sha256_full_object", "value": _sha256_b64(p1)},
                },
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0001.parquet",
                    "period": "2025-01",
                    "bytes": len(p2),
                    "row_count": 20,
                    "checksum": {"algorithm": "sha256_composite", "value": comp_val},
                },
            ],
            auxiliary_artifacts=("handoff.txt",),
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", json.dumps(manifest).encode("utf-8")
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-0000.parquet",
            p1,
            checksum_sha256=_sha256_b64(p1),
            checksum_type="FULL_OBJECT",
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-0001.parquet",
            p2,
            checksum_sha256=comp_val,
            checksum_type="COMPOSITE",
        )
        world.add_s3_object(SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/handoff.txt", aux_handoff)

        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc, stdout, stderr = _invoke(
            self.mod,
            ["--source", SYNTH_S3_SOURCE_URI, "--block-size-mb", "1"],
            rt,
        )
        self.assertEqual(rc, 0, f"stderr={stderr}")
        self.assertIn("fallback", stdout.lower())

        # Put Block From URL was attempted only once before switching to streaming for the run
        copy_attempts = [op for op in world.target_operations if op[2] == "block_from_url"]
        self.assertEqual(len(copy_attempts), 1)

        # Target received exact bytes and MD5 via Put Block + Put Block List
        dst_prefix = f"aws/{SYNTH_S3_RUN_ID}"
        self.assertEqual(
            world.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-0000.parquet"], p1
        )
        self.assertEqual(
            world.target_blob_md5[f"{dst_prefix}/datasets/usage_actual/2025-01/part-0000.parquet"],
            _b64_md5(p1),
        )
        self.assertEqual(
            world.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-0001.parquet"], p2
        )

        receipt_text = world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        for text in (stdout, stderr, receipt_text):
            self.assertNotIn("syntheticAwsSig999", text)
            self.assertNotIn("syntheticSessionTok999", text)
            self.assertNotIn("syntheticTargetSig777", text)

        receipt = json.loads(receipt_text)
        self.assertEqual(receipt["transport"], "stream_put_block")
        by_path = {f["path"]: f for f in receipt["files"]}
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["transport"],
            "stream_put_block",
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["computed_sha256"],
            _sha256_hex(p1),
        )
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0001.parquet"]["verification_method"],
            "source_sha256_composite_and_stream_sha256_and_head_content_md5",
        )

    def test_azure_byo_firewall_block_automatically_falls_back_to_range_get_streaming(self) -> None:
        world = FakeCloudTransferWorld(
            block_server_side_copy=True,
            copy_block_error_status=403,
            copy_block_error_code="CannotVerifyCopySource",
        )
        payload = (b"az-range-stream-" * 65536) * 2 + b"tail"  # > 2 MiB
        manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 50,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(payload)},
                }
            ],
            auxiliary_artifacts=(),
        )
        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"
        world.add_az_blob(f"{src_prefix}/manifest.json", json.dumps(manifest).encode("utf-8"))
        world.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
            payload,
            content_md5=_b64_md5(payload),
        )

        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            http_handler=world.handle_http,
        )
        rc, stdout, stderr = _invoke(
            self.mod,
            ["--source", SYNTH_AZ_SOURCE_RUN_URI, "--block-size-mb", "1"],
            rt,
        )
        self.assertEqual(rc, 0, f"stderr={stderr}")

        # Must have streamed source in bounded Range GET chunks (3 ranges for >2 MiB @ 1 MiB)
        range_gets = [
            op for op in world.az_source_http_ops if op[0] == "GET" and op[2] is not None
        ]
        self.assertEqual(len(range_gets), 3)
        dst_prefix = f"azure/{SYNTH_AZ_RUN_ID}"
        self.assertEqual(
            world.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-0000.parquet"],
            payload,
        )
        receipt_text = world.target_blobs[f"{dst_prefix}/transfer_receipt.json"].decode("utf-8")
        for text in (stdout, stderr, receipt_text):
            self.assertNotIn("syntheticAzSourceSig888", text)
            self.assertNotIn("syntheticTargetSig777", text)
        receipt = json.loads(receipt_text)
        self.assertEqual(receipt["transport"], "stream_put_block")
        by_path = {f["path"]: f for f in receipt["files"]}
        self.assertEqual(
            by_path["datasets/usage_actual/2025-01/part-0000.parquet"]["computed_sha256"],
            _sha256_hex(payload),
        )

    def test_require_server_side_hard_fails_exit_2_on_firewall_block_presign_error_and_local_source(
        self,
    ) -> None:
        payload = b"strict-server-side-payload"

        # 1. Azure Blob firewall block + --require-server-side -> exit 2, zero streaming, no receipt
        world_az = FakeCloudTransferWorld(block_server_side_copy=True)
        az_manifest = _build_storage_manifest(
            hyperscaler="azure",
            run_id=SYNTH_AZ_RUN_ID,
            destination_uri=SYNTH_AZ_SOURCE_RUN_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 1,
                    "checksum": {"algorithm": "content_md5", "value": _b64_md5(payload)},
                }
            ],
            auxiliary_artifacts=(),
        )
        src_prefix = f"ico-staging/exports/{SYNTH_AZ_RUN_ID}"
        world_az.add_az_blob(f"{src_prefix}/manifest.json", json.dumps(az_manifest).encode("utf-8"))
        world_az.add_az_blob(
            f"{src_prefix}/datasets/usage_actual/2025-01/part-0000.parquet",
            payload,
            content_md5=_b64_md5(payload),
        )
        rt_az = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_az.handle_cmd,
            http_handler=world_az.handle_http,
        )
        rc_az, out_az, err_az = _invoke(
            self.mod,
            ["--source", SYNTH_AZ_SOURCE_RUN_URI, "--require-server-side"],
            rt_az,
        )
        self.assertEqual(rc_az, 2)
        self.assertIn("--require-server-side", err_az)
        self.assertNotIn("unrecognized", err_az.lower())
        self.assertIn("prohibits streaming fallback", err_az.lower())
        self.assertEqual(world_az.target_blobs, {})
        self.assertEqual(
            [op for op in world_az.az_source_http_ops if op[0] == "GET" and op[2] is not None],
            [],
        )
        self.assertNotIn("syntheticAzSourceSig888", out_az + err_az)
        self.assertNotIn("syntheticTargetSig777", out_az + err_az)

        # 2. AWS S3 presign failure + --require-server-side -> exit 2, no receipt
        world_s3 = FakeCloudTransferWorld(s3_presign_rc=1, s3_presign_stderr="AccessDenied")
        s3_manifest = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 1,
                    "checksum": {"algorithm": "sha256_full_object", "value": _sha256_b64(payload)},
                }
            ],
            auxiliary_artifacts=(),
        )
        world_s3.add_s3_object(
            SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", json.dumps(s3_manifest).encode("utf-8")
        )
        world_s3.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-0000.parquet",
            payload,
            checksum_sha256=_sha256_b64(payload),
            checksum_type="FULL_OBJECT",
        )
        rt_s3 = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world_s3.handle_cmd,
            stream_cmd_handler=world_s3.handle_stream_cmd,
            http_handler=world_s3.handle_http,
        )
        rc_s3, _, err_s3 = _invoke(
            self.mod,
            ["--source", SYNTH_S3_SOURCE_URI, "--require-server-side"],
            rt_s3,
        )
        self.assertEqual(rc_s3, 2)
        self.assertIn("--require-server-side", err_s3)
        self.assertNotIn("unrecognized", err_s3.lower())
        self.assertIn("prohibits streaming fallback", err_s3.lower())
        self.assertEqual(world_s3.target_blobs, {})

        # 3. Local direct-mode source + --require-server-side -> exit 2 before contacting target
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "local-run"
            run_dir.mkdir()
            (run_dir / "datasets" / "usage_actual" / "2025-01").mkdir(parents=True)
            (run_dir / "datasets/usage_actual/2025-01/part-0000.parquet").write_bytes(payload)
            local_manifest = _build_storage_manifest(
                hyperscaler="azure",
                run_id="20260115T120000Z-local",
                destination_uri=str(run_dir),
                dataset_files=[
                    {
                        "dataset": "usage_actual",
                        "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                        "period": "2025-01",
                        "bytes": len(payload),
                        "row_count": 1,
                        "checksum": {"algorithm": "sha256", "value": _sha256_hex(payload)},
                    }
                ],
                auxiliary_artifacts=(),
            )
            local_manifest["tool"]["mode"] = "direct"
            (run_dir / "manifest.json").write_text(json.dumps(local_manifest), encoding="utf-8")
            rt_local = FakeRuntime(env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS})
            rc_local, _, err_local = _invoke(
                self.mod,
                ["--source", str(run_dir), "--require-server-side"],
                rt_local,
            )
            self.assertEqual(rc_local, 2)
            self.assertIn("--require-server-side", err_local)
            self.assertNotIn("unrecognized", err_local.lower())
            self.assertIn("does not support server-side", err_local.lower())
            self.assertEqual(rt_local.http_calls, [])


class IcoPushCloudShellStreamingGuardTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(PUSH_SCRIPT)

    def test_cloud_shell_fallback_over_5gib_warns_and_requires_tty_confirmation(self) -> None:
        six_gib = 6 * 1024 * 1024 * 1024
        synth_sha = _sha256_b64(b"placeholder-6gib-digest")

        manifest = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-huge.parquet",
                    "period": "2025-01",
                    "bytes": six_gib,
                    "row_count": 1000000,
                    "checksum": {"algorithm": "sha256_full_object", "value": synth_sha},
                }
            ],
            auxiliary_artifacts=(),
        )
        world = FakeCloudTransferWorld(
            block_server_side_copy=True,
            copy_block_error_status=403,
            copy_block_error_code="CannotVerifyCopySource",
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", json.dumps(manifest).encode("utf-8")
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-huge.parquet",
            b"",
            checksum_sha256=synth_sha,
            checksum_type="FULL_OBJECT",
            override_content_length=six_gib,
        )

        # Inside AWS CloudShell, TTY user declines streaming > 5 GiB -> exit 2, zero data streamed
        rt = FakeRuntime(
            tty=True,
            prompt_responses=["n"],
            env={
                "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                "AWS_EXECUTION_ENV": "CloudShell",
            },
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc, stdout, stderr = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt)
        self.assertEqual(rc, 2)
        combined = (stdout + "\n" + stderr).lower()
        self.assertIn("aws cloudshell", combined)
        self.assertIn("5 gib", combined)
        self.assertIn("timeout", combined)
        self.assertIn("workstation", combined)
        self.assertIn("pull", combined)
        self.assertEqual(len(rt.prompts), 1)
        # Only manifest.json was streamed; huge data object was never streamed
        self.assertEqual(len(rt.stream_cmd_calls), 1)
        self.assertEqual(world.target_blobs, {})

    def test_cloud_shell_preflight_guard_on_streaming_source_and_non_trigger_boundaries(self) -> None:
        six_gib = 6 * 1024 * 1024 * 1024
        five_gib = 5 * 1024 * 1024 * 1024

        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)

            def _make_sparse_run(name: str, file_size: int) -> Path:
                rdir = root / name
                data_path = rdir / "datasets" / "usage_actual" / "2025-01" / "part-0000.parquet"
                data_path.parent.mkdir(parents=True, exist_ok=True)
                with data_path.open("wb") as fh:
                    fh.truncate(file_size)
                m = _build_storage_manifest(
                    hyperscaler="azure",
                    run_id=f"20260115T120000Z-{name}",
                    destination_uri=str(rdir),
                    dataset_files=[
                        {
                            "dataset": "usage_actual",
                            "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                            "period": "2025-01",
                            "bytes": file_size,
                            "row_count": 100,
                            "checksum": {"algorithm": "sha256", "value": "0" * 64},
                        }
                    ],
                    auxiliary_artifacts=(),
                )
                m["tool"]["mode"] = "direct"
                (rdir / "manifest.json").write_text(json.dumps(m), encoding="utf-8")
                return rdir

            run_6gib = _make_sparse_run("huge6", six_gib)
            run_5gib = _make_sparse_run("exact5", five_gib)

            # 1. Azure Cloud Shell + >5 GiB + TTY decline -> exit 2
            world1 = FakeCloudTransferWorld()
            rt1 = FakeRuntime(
                tty=True,
                prompt_responses=["n"],
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS, "ACC_CLOUD": "AzureCloud"},
                http_handler=world1.handle_http,
            )
            rc1, out1, err1 = _invoke(self.mod, ["--source", str(run_6gib), "--dry-run"], rt1)
            self.assertEqual(rc1, 2)
            self.assertIn("azure cloud shell", (out1 + err1).lower())
            self.assertEqual(len(rt1.prompts), 1)

            # 2. GCP Cloud Shell + >5 GiB + TTY confirm -> warns and proceeds (exit 0)
            world2 = FakeCloudTransferWorld()
            rt2 = FakeRuntime(
                tty=True,
                prompt_responses=["yes"],
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS, "CLOUD_SHELL": "true"},
                http_handler=world2.handle_http,
            )
            rc2, out2, err2 = _invoke(self.mod, ["--source", str(run_6gib), "--dry-run"], rt2)
            self.assertEqual(rc2, 0, f"stderr={err2}")
            self.assertIn("gcp cloud shell", (out2 + err2).lower())
            self.assertIn("timeout", (out2 + err2).lower())
            self.assertEqual(len(rt2.prompts), 1)

            # 3a. Non-TTY Cloud Shell + >5 GiB -> warns and hard-fails exit 2 without prompting
            world3 = FakeCloudTransferWorld()
            rt3 = FakeRuntime(
                tty=False,
                env={
                    "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                    "AZURE_HTTP_USER_AGENT": "cloud-shell/1.0",
                },
                http_handler=world3.handle_http,
            )
            rc3, out3, err3 = _invoke(self.mod, ["--source", str(run_6gib), "--dry-run"], rt3)
            self.assertEqual(rc3, 2)
            self.assertIn("azure cloud shell", (out3 + err3).lower())
            self.assertEqual(rt3.prompts, [])

            # 3b. --non-interactive in Cloud Shell + >5 GiB (even with tty=True) -> hard-fails exit 2
            world3b = FakeCloudTransferWorld()
            rt3b = FakeRuntime(
                tty=True,
                prompt_responses=["y"],
                env={
                    "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                    "AWS_EXECUTION_ENV": "CloudShell",
                },
                http_handler=world3b.handle_http,
            )
            rc3b, out3b, err3b = _invoke(
                self.mod, ["--source", str(run_6gib), "--non-interactive", "--dry-run"], rt3b
            )
            self.assertEqual(rc3b, 2)
            self.assertIn("aws cloudshell", (out3b + err3b).lower())
            self.assertEqual(rt3b.prompts, [])

            # 4. Exactly 5 GiB inside Cloud Shell -> no warning, no prompt
            world4 = FakeCloudTransferWorld()
            rt4 = FakeRuntime(
                tty=True,
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS, "CLOUD_SHELL": "true"},
                http_handler=world4.handle_http,
            )
            rc4, out4, err4 = _invoke(self.mod, ["--source", str(run_5gib), "--dry-run"], rt4)
            self.assertEqual(rc4, 0, f"stderr={err4}")
            self.assertNotIn("timeout", (out4 + err4).lower())
            self.assertEqual(rt4.prompts, [])

            # 5. Workstation (no Cloud Shell env) + 6 GiB -> no warning, no prompt
            world5 = FakeCloudTransferWorld()
            rt5 = FakeRuntime(
                tty=True,
                env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
                http_handler=world5.handle_http,
            )
            rc5, out5, err5 = _invoke(self.mod, ["--source", str(run_6gib), "--dry-run"], rt5)
            self.assertEqual(rc5, 0, f"stderr={err5}")
            self.assertNotIn("timeout", (out5 + err5).lower())
            self.assertEqual(rt5.prompts, [])

            # 6. Server-side copy dry-run of 6 GiB inside AWS CloudShell -> NO streaming warning/prompt
            synth_sha = _sha256_b64(b"placeholder-6gib-digest")
            s3_m = _build_storage_manifest(
                hyperscaler="aws",
                run_id=SYNTH_S3_RUN_ID,
                destination_uri=SYNTH_S3_SOURCE_URI,
                dataset_files=[
                    {
                        "dataset": "usage_actual",
                        "path": "datasets/usage_actual/2025-01/part-huge.parquet",
                        "period": "2025-01",
                        "bytes": six_gib,
                        "row_count": 1000000,
                        "checksum": {"algorithm": "sha256_full_object", "value": synth_sha},
                    }
                ],
                auxiliary_artifacts=(),
            )
            world6 = FakeCloudTransferWorld()
            world6.add_s3_object(
                SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", json.dumps(s3_m).encode("utf-8")
            )
            world6.add_s3_object(
                SYNTH_S3_BUCKET,
                f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-huge.parquet",
                b"",
                checksum_sha256=synth_sha,
                checksum_type="FULL_OBJECT",
                override_content_length=six_gib,
            )
            rt6 = FakeRuntime(
                tty=True,
                env={
                    "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
                    "AWS_EXECUTION_ENV": "CloudShell",
                },
                cmd_handler=world6.handle_cmd,
                stream_cmd_handler=world6.handle_stream_cmd,
                http_handler=world6.handle_http,
            )
            rc6, out6, err6 = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI, "--dry-run"], rt6)
            self.assertEqual(rc6, 0, f"stderr={err6}")
            self.assertIn("transport=put_block_from_url", out6)
            self.assertNotIn("timeout", (out6 + err6).lower())
            self.assertEqual(rt6.prompts, [])

    def test_s3_presign_failure_falls_back_to_streaming_and_cli_rejects_conflicting_stdin_or_wrong_source_sas(
        self,
    ) -> None:
        # 1. AWS S3 presign failure WITHOUT --require-server-side falls back to streaming
        payload = b"s3-presign-fallback-payload"
        manifest = _build_storage_manifest(
            hyperscaler="aws",
            run_id=SYNTH_S3_RUN_ID,
            destination_uri=SYNTH_S3_SOURCE_URI,
            dataset_files=[
                {
                    "dataset": "usage_actual",
                    "path": "datasets/usage_actual/2025-01/part-0000.parquet",
                    "period": "2025-01",
                    "bytes": len(payload),
                    "row_count": 1,
                    "checksum": {"algorithm": "sha256_full_object", "value": _sha256_b64(payload)},
                }
            ],
            auxiliary_artifacts=(),
        )
        world = FakeCloudTransferWorld(s3_presign_rc=1, s3_presign_stderr="AccessDenied")
        world.add_s3_object(
            SYNTH_S3_BUCKET, f"{SYNTH_S3_PREFIX}/manifest.json", json.dumps(manifest).encode("utf-8")
        )
        world.add_s3_object(
            SYNTH_S3_BUCKET,
            f"{SYNTH_S3_PREFIX}/datasets/usage_actual/2025-01/part-0000.parquet",
            payload,
            checksum_sha256=_sha256_b64(payload),
            checksum_type="FULL_OBJECT",
        )
        rt = FakeRuntime(
            env={"ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS},
            cmd_handler=world.handle_cmd,
            stream_cmd_handler=world.handle_stream_cmd,
            http_handler=world.handle_http,
        )
        rc, stdout, stderr = _invoke(self.mod, ["--source", SYNTH_S3_SOURCE_URI], rt)
        self.assertEqual(rc, 0, f"stderr={stderr}")
        self.assertIn("fallback", stdout.lower())
        dst_prefix = f"aws/{SYNTH_S3_RUN_ID}"
        self.assertEqual(
            world.target_blobs[f"{dst_prefix}/datasets/usage_actual/2025-01/part-0000.parquet"],
            payload,
        )

        # 2. Both --target-sas-file - and --source-sas-file - rejected with exit 2
        rt_dup = FakeRuntime()
        rc_dup, _, err_dup = _invoke(
            self.mod,
            [
                "--source",
                SYNTH_AZ_SOURCE_RUN_URI,
                "--source-sas-file",
                "-",
                "--target-sas-file",
                "-",
            ],
            rt_dup,
        )
        self.assertEqual(rc_dup, 2)
        self.assertIn("stdin", err_dup.lower())

        # 3. Source SAS URL for wrong storage account rejected with exit 2 and zero leak
        rt_wrong = FakeRuntime(
            env={
                "ICO_SOURCE_SAS_URL": (
                    "https://wrongaccount.blob.core.windows.net/ico-staging?"
                    "sv=2020-10-02&sp=r&sig=syntheticWrongAcctSig"
                ),
                "ICO_TARGET_SAS_URL": SYNTH_TARGET_SAS,
            }
        )
        rc_wrong, out_wrong, err_wrong = _invoke(
            self.mod, ["--source", SYNTH_AZ_SOURCE_RUN_URI], rt_wrong
        )
        self.assertEqual(rc_wrong, 2)
        self.assertNotIn("syntheticWrongAcctSig", out_wrong + err_wrong)

        # 4. Help output documents all #7 flags cleanly
        rt_help = FakeRuntime()
        rc_h, out_h, _ = _invoke(self.mod, ["--help"], rt_help)
        self.assertEqual(rc_h, 0)
        for flag in (
            "--source-sas-file",
            "--require-server-side",
            "--copy-block-size-mb",
            "--source-url-expiry-minutes",
            "--aws-profile",
            "--aws-region",
        ):
            self.assertIn(flag, out_h)


if __name__ == "__main__":
    unittest.main()
