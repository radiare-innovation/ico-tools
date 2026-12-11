# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""CLI seam tests for `ico-bridge pull` directly to Intellibold's ADLS Gen2 landing zone (#9)."""

from __future__ import annotations

import base64
import hashlib
import json
import struct
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence
from urllib.parse import parse_qs, urlsplit
import xml.etree.ElementTree as ET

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
TARGET_BASE_URL = "https://landingstorage.blob.core.windows.net/landing/engagement-001"
TARGET_SECRET_SIG = "TargetLandingSecretSig998877"
TARGET_SAS_QUERY = f"sv=2022-11-02&sp=rcw&se=2026-03-08T00:00:00Z&sig={TARGET_SECRET_SIG}"
TARGET_FULL_SAS_URL = f"{TARGET_BASE_URL}?{TARGET_SAS_QUERY}"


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


class FakeStreamResult:
    """In-memory streaming binary stdout result for FakeAdlsPullRuntime.stream_cmd."""

    def __init__(
        self,
        chunks: Sequence[bytes] = (),
        *,
        returncode: int = 0,
        stderr: str = "",
    ) -> None:
        self._chunks = list(chunks)
        self._index = 0
        self.returncode: Optional[int] = returncode
        self.stderr: str = stderr

    def __iter__(self) -> Iterator[bytes]:
        return self

    def __next__(self) -> bytes:
        if self._index >= len(self._chunks):
            raise StopIteration
        chunk = self._chunks[self._index]
        self._index += 1
        return chunk

    def close(self) -> None:
        return None

    def __enter__(self) -> "FakeStreamResult":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class FakeAdlsPullRuntime:
    """In-memory runtime adapter supporting run_cmd, stream_cmd, http_request, TTY & secret prompt."""

    def __init__(
        self,
        *,
        cmd_handler: Optional[Callable[[FakeCmdCall], FakeCmdResult]] = None,
        stream_handler: Optional[Callable[[FakeCmdCall, int], FakeStreamResult]] = None,
        http_handler: Optional[Callable[[FakeHttpCall], FakeHttpResponse]] = None,
        env: Optional[Dict[str, str]] = None,
        stdin_text: str = "",
        tty: bool = False,
        secret_responses: Optional[Sequence[str]] = None,
    ) -> None:
        self._cmd_handler = cmd_handler
        self._stream_handler = stream_handler
        self._http_handler = http_handler
        self.env: Dict[str, str] = dict(env or {})
        self._stdin_text = stdin_text
        self._tty = tty
        self._secret_queue: List[str] = list(secret_responses or [])
        self.cmd_calls: List[FakeCmdCall] = []
        self.stream_calls: List[FakeCmdCall] = []
        self.http_calls: List[FakeHttpCall] = []
        self.sleep_calls: List[float] = []
        self.secret_prompts: List[str] = []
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

    def stream_cmd(
        self,
        cmd: Sequence[str],
        *,
        chunk_size: int = 4 * 1024 * 1024,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> FakeStreamResult:
        call = FakeCmdCall(
            cmd=list(cmd),
            env=dict(env) if env is not None else None,
            cwd=cwd,
            timeout=timeout,
        )
        self.stream_calls.append(call)
        if self._stream_handler is None:
            raise AssertionError(f"Unexpected stream_cmd call: {call.cmd}")
        return self._stream_handler(call, chunk_size)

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

    def prompt_secret(self, message: str = "") -> str:
        self.secret_prompts.append(message)
        if not self._secret_queue:
            raise EOFError("No secret response queued")
        return self._secret_queue.pop(0)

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


def _crc32c_b64(data: bytes) -> str:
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


def _azure_source_response(
    call: FakeHttpCall,
    objects: Mapping[str, bytes],
    src_base: str,
    *,
    header_overrides: Optional[Mapping[str, Mapping[str, Optional[str]]]] = None,
) -> FakeHttpResponse:
    base = call.url.split("?", 1)[0]
    assert base.startswith(src_base + "/"), f"Unexpected source URL: {call.method} {base}"
    rel = base[len(src_base) + 1 :]
    if rel not in objects:
        return FakeHttpResponse(status=404, body=b"<Error><Code>BlobNotFound</Code></Error>")
    data = objects[rel]
    headers: Dict[str, str] = {
        "Content-Length": str(len(data)),
        "Content-MD5": _md5_b64(data),
        "ETag": f'"{hashlib.md5(data).hexdigest()}"',
    }
    if header_overrides and rel in header_overrides:
        for k, v in header_overrides[rel].items():
            if v is None:
                headers.pop(k, None)
            else:
                headers[k] = v
    if call.method == "HEAD":
        return FakeHttpResponse(status=200, body=b"", headers=headers)
    return FakeHttpResponse(status=200, body=data, headers=headers)


def _make_azure_source_run(tmp_path: Path) -> Dict[str, bytes]:
    staging = tmp_path / "az_src_run"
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
    manifest["customer_id"] = "customer"
    manifest["handoff"] = {
        "destination_uri": "https://customersrc.blob.core.windows.net/billing/run-synthetic-001",
        "artifacts": ["manifest.json", "handoff.txt"],
        "cleanup_not_performed": True,
    }
    return {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        rel_az: pq_bytes,
    }


def test_pull_adls_cli_mutual_exclusivity_sig_refusal_and_target_sas_validation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sas_file = tmp_path / "target.sas"
    sas_file.write_text(TARGET_FULL_SAS_URL + "\n", encoding="utf-8")

    # 1. Raw ?sig= on CLI flag (target flag) -> exit 2 without echoing secret or making network calls.
    rt_sig = FakeAdlsPullRuntime()
    rc_sig = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-001",
            "--target-sas-file",
            TARGET_FULL_SAS_URL,
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_sig,
    )
    io_sig = capsys.readouterr()
    assert rc_sig == 2
    assert TARGET_SECRET_SIG not in (io_sig.out + io_sig.err)
    assert rt_sig.http_calls == []
    assert rt_sig.cmd_calls == []

    # 2. Mutually exclusive: --dest-dir with --target-sas-file -> exit 2.
    rt_mut = FakeAdlsPullRuntime()
    rc_mut = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-001",
            "--dest-dir",
            str(tmp_path / "local"),
            "--target-sas-file",
            str(sas_file),
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_mut,
    )
    io_mut = capsys.readouterr()
    assert rc_mut == 2
    assert "mutually exclusive" in io_mut.err.lower() or "cannot combine" in io_mut.err.lower()

    # 3. Missing destination completely (non-TTY, no env, no --dest-dir) -> exit 2.
    rt_none = FakeAdlsPullRuntime()
    rc_none = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-001",
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_none,
    )
    _ = capsys.readouterr()
    assert rc_none == 2

    # 4. Target SAS over plain HTTP -> exit 2, secret redacted, zero target HTTP calls.
    objects = _make_azure_source_run(tmp_path)
    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sig = "SourceReadOnlySig112233"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&sig={src_sig}"

    def handle_src_only(call: FakeHttpCall) -> FakeHttpResponse:
        base = call.url.split("?", 1)[0]
        assert base.startswith(src_base + "/"), f"Unexpected non-source HTTP call: {call.method} {base}"
        rel = base[len(src_base) + 1 :]
        return FakeHttpResponse(status=200, body=objects[rel])

    bad_http_target = f"http://landingstorage.blob.core.windows.net/landing/eng?sig={TARGET_SECRET_SIG}"
    rt_http = FakeAdlsPullRuntime(
        http_handler=handle_src_only,
        env={
            "ICO_SOURCE_SAS_URL": src_sas,
            "ICO_TARGET_SAS_URL": bad_http_target,
        },
    )
    rc_http = cli_main(["pull"], runtime=rt_http)
    io_http = capsys.readouterr()
    assert rc_http == 2
    assert "https" in io_http.err.lower()
    assert TARGET_SECRET_SIG not in (io_http.out + io_http.err)
    assert src_sig not in (io_http.out + io_http.err)

    # 5. Target SAS missing sig= -> exit 2.
    rt_nosig = FakeAdlsPullRuntime(
        http_handler=handle_src_only,
        env={
            "ICO_SOURCE_SAS_URL": src_sas,
            "ICO_TARGET_SAS_URL": f"{TARGET_BASE_URL}?sv=2022-11-02&sp=rcw",
        },
    )
    rc_nosig = cli_main(["pull"], runtime=rt_nosig)
    io_nosig = capsys.readouterr()
    assert rc_nosig == 2
    assert "sig" in io_nosig.err.lower()


@pytest.mark.parametrize("target_channel", ["file", "stdin", "env_default", "env_custom", "tty_prompt"])
def test_pull_adls_dry_run_accepts_all_safe_target_sas_channels_with_zero_puts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], target_channel: str
) -> None:
    objects = _make_azure_source_run(tmp_path)
    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sig = "SourceReadOnlySig445566"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&sig={src_sig}"

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        base = call.url.split("?", 1)[0]
        if base.startswith(src_base + "/"):
            return _azure_source_response(call, objects, src_base)
        if base.startswith(TARGET_BASE_URL + "/"):
            assert call.method == "HEAD", f"--dry-run must never issue {call.method}"
            assert f"sig={TARGET_SECRET_SIG}" in call.url
            # Must probe strictly under <target_sas_base>/<hyperscaler>/<run_id>/
            assert base == f"{TARGET_BASE_URL}/azure/run-synthetic-001/manifest.json"
            return FakeHttpResponse(status=404)
        raise AssertionError(f"Unexpected HTTP call: {call.method} {call.url}")

    env: Dict[str, str] = {"ICO_SOURCE_SAS_URL": src_sas}
    stdin_text = ""
    tty = False
    secret_responses: List[str] = []
    receipt_copy = tmp_path / f"dry_receipt_{target_channel}.json"
    argv = ["pull", "--dry-run", "--receipt-out", str(receipt_copy)]

    if target_channel == "file":
        tf = tmp_path / "target.sas"
        tf.write_text(TARGET_FULL_SAS_URL + "\n", encoding="utf-8")
        argv.extend(["--target-sas-file", str(tf)])
    elif target_channel == "stdin":
        stdin_text = TARGET_FULL_SAS_URL + "\n"
        argv.extend(["--target-sas-file", "-"])
    elif target_channel == "env_default":
        env["ICO_TARGET_SAS_URL"] = TARGET_FULL_SAS_URL
    elif target_channel == "env_custom":
        env["MY_CUSTOM_ADLS_SAS"] = TARGET_FULL_SAS_URL
        argv.extend(["--target-sas-env", "MY_CUSTOM_ADLS_SAS"])
    elif target_channel == "tty_prompt":
        tty = True
        secret_responses = [TARGET_FULL_SAS_URL]

    rt = FakeAdlsPullRuntime(
        http_handler=handle_http,
        env=env,
        stdin_text=stdin_text,
        tty=tty,
        secret_responses=secret_responses,
    )
    rc = cli_main(argv, runtime=rt)
    io = capsys.readouterr()
    assert rc == 0, io.err
    assert "dry-run" in io.out.lower()
    assert TARGET_SECRET_SIG not in (io.out + io.err)
    assert src_sig not in (io.out + io.err)
    assert "sig=" not in (io.out + io.err)
    assert not receipt_copy.exists()
    # Zero PUT calls anywhere during --dry-run.
    assert [c for c in rt.http_calls if c.method == "PUT"] == []
    # Exactly one HEAD probe on the target.
    target_heads = [
        c for c in rt.http_calls if c.method == "HEAD" and c.url.startswith(TARGET_BASE_URL + "/")
    ]
    assert len(target_heads) == 1
    if target_channel == "tty_prompt":
        assert len(rt.secret_prompts) == 1


@dataclass
class StoredBlob:
    data: bytes
    content_md5: Optional[str] = None
    content_type: str = "application/octet-stream"
    metadata: Dict[str, str] = field(default_factory=dict)


class FakeAdlsTargetServer:
    """In-memory Azure Blob REST (ADLS Gen2) simulator for CLI seam tests."""

    def __init__(
        self,
        *,
        target_base_url: str = TARGET_BASE_URL,
        expected_sig: str = TARGET_SECRET_SIG,
        source_url_resolver: Optional[Callable[[str], Optional[bytes]]] = None,
        head_mode: str = "rcw",  # "rcw" | "cw" | "auth_fail"
        block_copy_source: bool = False,
        fail_put_rel_path: Optional[str] = None,
        transient_failures: Optional[Dict[str, List[FakeHttpResponse]]] = None,
    ) -> None:
        self.target_base_url = target_base_url.rstrip("/")
        self.expected_sig = expected_sig
        self.source_url_resolver = source_url_resolver
        self.head_mode = head_mode
        self.block_copy_source = block_copy_source
        self.fail_put_rel_path = fail_put_rel_path
        self.transient_failures: Dict[str, List[FakeHttpResponse]] = {
            k: list(v) for k, v in (transient_failures or {}).items()
        }
        self.blobs: Dict[str, StoredBlob] = {}
        self.staged_blocks: Dict[str, Dict[str, bytes]] = {}
        self.committed_order: List[str] = []
        self.operations: List[tuple[str, str, Dict[str, str]]] = []

    def _header(self, headers: Mapping[str, str], name: str) -> Optional[str]:
        low = name.lower()
        for k, v in headers.items():
            if k.lower() == low:
                return v
        return None

    def handle(self, call: FakeHttpCall) -> FakeHttpResponse:
        parsed = urlsplit(call.url)
        base = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
        assert base.startswith(self.target_base_url + "/"), f"Unexpected target URL: {base}"
        rel_full = base[len(self.target_base_url) + 1 :]
        qs = parse_qs(parsed.query)
        assert qs.get("sig") == [self.expected_sig], "Missing or invalid target SAS sig"
        assert self._header(call.headers, "x-ms-version") is not None

        if rel_full in self.transient_failures and self.transient_failures[rel_full]:
            return self.transient_failures[rel_full].pop(0)

        if call.method == "HEAD":
            self.operations.append(("HEAD", rel_full, dict(call.headers)))
            if self.head_mode == "auth_fail":
                return FakeHttpResponse(
                    status=403,
                    headers={"x-ms-error-code": "AuthenticationFailed"},
                    body=b"<Error><Code>AuthenticationFailed</Code></Error>",
                )
            if self.head_mode == "cw":
                return FakeHttpResponse(
                    status=403,
                    headers={"x-ms-error-code": "AuthorizationPermissionMismatch"},
                    body=b"<Error><Code>AuthorizationPermissionMismatch</Code></Error>",
                )
            blob = self.blobs.get(rel_full)
            if blob is None:
                return FakeHttpResponse(status=404, body=b"<Error><Code>BlobNotFound</Code></Error>")
            hdrs: Dict[str, str] = {"Content-Length": str(len(blob.data))}
            if blob.content_md5 is not None:
                hdrs["Content-MD5"] = blob.content_md5
            for mk, mv in blob.metadata.items():
                hdrs[f"x-ms-meta-{mk}"] = mv
            return FakeHttpResponse(status=200, headers=hdrs)

        if call.method == "PUT":
            if self.fail_put_rel_path is not None and rel_full.endswith(self.fail_put_rel_path):
                return FakeHttpResponse(status=500, body=b"<Error><Code>InternalError</Code></Error>")

            comp = (qs.get("comp") or [""])[0]
            if comp == "block":
                block_id = (qs.get("blockid") or [""])[0]
                assert block_id, "Put Block missing blockid"
                copy_src = self._header(call.headers, "x-ms-copy-source")
                if copy_src is not None:
                    self.operations.append(("PUT_BLOCK_FROM_URL", rel_full, dict(call.headers)))
                    if self.block_copy_source:
                        return FakeHttpResponse(
                            status=403,
                            headers={"x-ms-error-code": "CannotVerifyCopySource"},
                            body=(
                                f"<Error><Code>CannotVerifyCopySource</Code>"
                                f"<Message>Blocked fetching {copy_src}</Message></Error>"
                            ).encode("utf-8"),
                        )
                    assert self.source_url_resolver is not None
                    src_data = self.source_url_resolver(copy_src)
                    if src_data is None:
                        return FakeHttpResponse(
                            status=404,
                            headers={"x-ms-error-code": "CannotVerifyCopySource"},
                            body=b"<Error><Code>CannotVerifyCopySource</Code></Error>",
                        )
                    src_range = self._header(call.headers, "x-ms-source-range")
                    if src_range:
                        assert src_range.startswith("bytes=")
                        s_str, e_str = src_range[len("bytes=") :].split("-", 1)
                        chunk = src_data[int(s_str) : int(e_str) + 1]
                    else:
                        chunk = src_data
                    src_md5 = self._header(call.headers, "x-ms-source-content-md5")
                    if src_md5 is not None and src_md5 != _md5_b64(chunk):
                        return FakeHttpResponse(
                            status=400,
                            headers={"x-ms-error-code": "Md5Mismatch"},
                            body=b"<Error><Code>Md5Mismatch</Code></Error>",
                        )
                    self.staged_blocks.setdefault(rel_full, {})[block_id] = chunk
                    return FakeHttpResponse(status=201)

                self.operations.append(("PUT_BLOCK", rel_full, dict(call.headers)))
                chunk = call.body or b""
                expected_md5 = self._header(call.headers, "content-md5")
                if expected_md5 is not None:
                    assert expected_md5 == _md5_b64(chunk)
                self.staged_blocks.setdefault(rel_full, {})[block_id] = chunk
                return FakeHttpResponse(status=201)

            if comp == "blocklist":
                self.operations.append(("PUT_BLOCK_LIST", rel_full, dict(call.headers)))
                root = ET.fromstring((call.body or b"").decode("utf-8"))
                staged = self.staged_blocks.get(rel_full, {})
                assembled = bytearray()
                for elem in root.findall("Latest"):
                    bid = elem.text or ""
                    assert bid in staged, f"Unstaged block id {bid} for {rel_full}"
                    assembled.extend(staged[bid])
                raw = bytes(assembled)
                blob_md5 = self._header(call.headers, "x-ms-blob-content-md5")
                meta = {
                    k.lower()[len("x-ms-meta-") :]: v
                    for k, v in call.headers.items()
                    if k.lower().startswith("x-ms-meta-")
                }
                self.blobs[rel_full] = StoredBlob(
                    data=raw,
                    content_md5=blob_md5,
                    content_type=self._header(call.headers, "x-ms-blob-content-type")
                    or "application/octet-stream",
                    metadata=meta,
                )
                self.committed_order.append(rel_full)
                return FakeHttpResponse(status=201)

            # Plain Put Blob
            self.operations.append(("PUT_BLOB", rel_full, dict(call.headers)))
            data = call.body or b""
            hdr_md5 = self._header(call.headers, "content-md5")
            if hdr_md5 is not None:
                assert hdr_md5 == _md5_b64(data)
            meta = {
                k.lower()[len("x-ms-meta-") :]: v
                for k, v in call.headers.items()
                if k.lower().startswith("x-ms-meta-")
            }
            self.blobs[rel_full] = StoredBlob(
                data=data,
                content_md5=hdr_md5 or _md5_b64(data),
                content_type=self._header(call.headers, "content-type") or "application/octet-stream",
                metadata=meta,
            )
            self.committed_order.append(rel_full)
            return FakeHttpResponse(status=201)

        raise AssertionError(f"Unsupported method on FakeAdlsTargetServer: {call.method}")


def test_pull_adls_azure_server_side_put_block_from_url_4_phase_order_and_redaction(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Build a multi-chunk (>1 MiB) dataset payload so --block-size-mb 1 exercises chunked Put Block From URL.
    big_parquet = (b"PAR1-SYNTHETIC-CHUNK-DATA-" * 50000)  # ~1.3 MiB
    rel_ds = "datasets/usage_actual/2025-03/part-000.parquet"
    handoff_bytes = b"Synthetic Azure handoff instructions\n"
    export_log_bytes = b"export complete\n"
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
                "row_count": 10,
                "total_bytes": len(big_parquet),
                "file_count": 1,
                "files": [
                    {
                        "path": rel_ds,
                        "period": "2025-03",
                        "bytes": len(big_parquet),
                        "row_count": 10,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(big_parquet)},
                    }
                ],
            }
        ],
        hyperscaler="azure",
        contract_topology="mca",
    )
    # Deliberately set a non-default customer_id to prove target layout NEVER uses manifest.customer_id.
    manifest["customer_id"] = "untrusted-customer-label"
    manifest["handoff"] = {
        "destination_uri": "https://customersrc.blob.core.windows.net/billing/run-synthetic-001",
        "artifacts": ["manifest.json", "handoff.txt", "export.log"],
        "cleanup_not_performed": True,
    }
    objects = {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        "export.log": export_log_bytes,
        rel_ds: big_parquet,
    }

    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sig = "AzureSourceSecretSigXYZ123"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&se=2026-03-08T00:00:00Z&sig={src_sig}"

    def resolve_source_url(signed_url: str) -> Optional[bytes]:
        assert f"sig={src_sig}" in signed_url
        base = signed_url.split("?", 1)[0]
        if not base.startswith(src_base + "/"):
            return None
        return objects.get(base[len(src_base) + 1 :])

    server = FakeAdlsTargetServer(source_url_resolver=resolve_source_url)
    source_get_paths: List[str] = []

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        base = call.url.split("?", 1)[0]
        if base.startswith(src_base + "/"):
            rel = base[len(src_base) + 1 :]
            if call.method == "GET":
                source_get_paths.append(rel)
            return _azure_source_response(call, objects, src_base)
        if base.startswith(TARGET_BASE_URL + "/"):
            return server.handle(call)
        raise AssertionError(f"Unexpected HTTP call: {call.method} {call.url}")

    receipt_copy = tmp_path / "local_receipt_copy.json"
    rt = FakeAdlsPullRuntime(
        http_handler=handle_http,
        env={
            "ICO_SOURCE_SAS_URL": src_sas,
            "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL,
        },
    )
    rc = cli_main(
        ["pull", "--block-size-mb", "1", "--receipt-out", str(receipt_copy)],
        runtime=rt,
    )
    io = capsys.readouterr()
    assert rc == 0, io.err

    # Zero GETs on the multi-chunk dataset file (copied strictly server-side via Put Block From URL!).
    assert rel_ds not in source_get_paths
    copy_ops = [op for op in server.operations if op[0] == "PUT_BLOCK_FROM_URL"]
    assert len(copy_ops) == 2  # ~1.3 MiB at 1 MiB block size -> 2 ranged blocks
    assert copy_ops[0][2]["x-ms-source-range"] == f"bytes=0-{1024 * 1024 - 1}"
    assert copy_ops[1][2]["x-ms-source-range"] == f"bytes={1024 * 1024}-{len(big_parquet) - 1}"

    # Strict tenant-isolated layout: <target_sas_base>/<hyperscaler>/<run_id>/... (NO customer_id!)
    run_prefix = "azure/run-synthetic-001"
    assert all(not key.startswith("untrusted-customer-label") for key in server.blobs)
    assert server.committed_order == [
        f"{run_prefix}/{rel_ds}",
        f"{run_prefix}/handoff.txt",
        f"{run_prefix}/export.log",
        f"{run_prefix}/manifest.json",
        f"{run_prefix}/transfer_receipt.json",
    ]
    assert server.blobs[f"{run_prefix}/{rel_ds}"].data == big_parquet
    assert server.blobs[f"{run_prefix}/manifest.json"].data == objects["manifest.json"]

    # Redaction across stdout, stderr, uploaded receipt, and --receipt-out local copy.
    receipt_text = server.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8")
    assert receipt_copy.is_file()
    assert receipt_copy.read_text(encoding="utf-8") == receipt_text
    for blob_text in (io.out + io.err, receipt_text):
        assert src_sig not in blob_text
        assert TARGET_SECRET_SIG not in blob_text
        assert "sig=" not in blob_text
        assert "?" not in blob_text

    receipt = json.loads(receipt_text)
    assert receipt["schema_version"] == "1.0"
    assert receipt["status"] == "complete"
    assert receipt["direction"] == "operator_pull"
    assert receipt["transport"] == "put_block_from_url"
    assert receipt["source_cleanup_not_performed"] is True
    assert receipt["endpoints"] == {
        "source_uri": src_base,
        "target_base_uri": TARGET_BASE_URL,
        "target_run_uri": f"{TARGET_BASE_URL}/{run_prefix}",
        "target_sas_permissions_mode": "rcw",
    }
    assert receipt["totals"]["dataset_files"] == 1
    assert receipt["totals"]["auxiliary_files"] == 2
    assert receipt["totals"]["total_files"] == 4
    assert receipt["totals"]["skipped_verified_files"] == 0
    ds_entry = next(f for f in receipt["files"] if f["path"] == rel_ds)
    assert ds_entry["dataset"] == "usage_actual"
    assert ds_entry["transport"] == "put_block_from_url"
    assert ds_entry["target_content_md5"] == _md5_b64(big_parquet)
    assert ds_entry["verified"] is True
    aux_entry = next(f for f in receipt["files"] if f["path"] == "handoff.txt")
    assert aux_entry["dataset"] is None
    assert aux_entry["computed_sha256"] == _sha256_hex(handoff_bytes)
    manifest_entry = next(f for f in receipt["files"] if f["path"] == "manifest.json")
    assert manifest_entry["dataset"] is None

    # Verify failure in Phase 2 omits transfer_receipt.json and --receipt-out, exiting 1.
    server_fail = FakeAdlsTargetServer(
        source_url_resolver=resolve_source_url,
        fail_put_rel_path="export.log",
    )
    receipt_fail = tmp_path / "should_not_exist_receipt.json"
    rc_fail = cli_main(
        ["pull", "--max-retries", "0", "--receipt-out", str(receipt_fail)],
        runtime=FakeAdlsPullRuntime(
            http_handler=lambda c: (
                _azure_source_response(c, objects, src_base)
                if c.url.startswith(src_base + "/")
                else server_fail.handle(c)
            ),
            env={"ICO_SOURCE_SAS_URL": src_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_fail = capsys.readouterr()
    assert rc_fail == 1
    assert src_sig not in io_fail.err
    assert TARGET_SECRET_SIG not in io_fail.err
    assert f"{run_prefix}/transfer_receipt.json" not in server_fail.blobs
    assert f"{run_prefix}/manifest.json" not in server_fail.blobs
    assert not receipt_fail.exists()


def _make_aws_source_run(tmp_path: Path) -> Dict[str, bytes]:
    staging = tmp_path / "aws_src_adls"
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    write_parquet_from_sql(
        staging / rel_cur,
        "SELECT '2025-03' AS billing_period, 'INV-001' AS bill_invoice_id, "
        "'Usage' AS line_item_line_item_type, 'USD' AS line_item_currency_code, "
        "CAST(100.0 AS DOUBLE) AS line_item_unblended_cost, "
        "CAST(100.0 AS DOUBLE) AS line_item_net_unblended_cost",
    )
    cur_bytes = (staging / rel_cur).read_bytes()
    handoff_bytes = b"Synthetic AWS handoff\n"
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
    return {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        rel_cur: cur_bytes,
    }


def test_pull_adls_aws_s3_presign_server_side_firewall_fallback_and_require_server_side(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_aws_source_run(tmp_path)
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    prefix = "s3://example-byo-bucket/staging/run-synthetic-001/"
    synth_access_key = "SYNTH" + "ACCESSKEY000011"
    synth_secret_key = "synth-aws-secret-key-no-leak-11"
    synth_session_token = "synth-aws-session-token-no-leak-11"
    synth_presign_sig = "AmzSyntheticPresignSignature999"

    def make_handlers(
        *,
        corrupt_stream_rel: Optional[str] = None,
        fail_presign: bool = False,
    ) -> tuple[
        Callable[[FakeCmdCall], FakeCmdResult],
        Callable[[FakeCmdCall, int], FakeStreamResult],
        Callable[[str], Optional[bytes]],
    ]:
        def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
            cmd = call.cmd
            if cmd[:3] == ["aws", "sts", "assume-role"]:
                assert SYNTH_AWS_ROLE_ARN in cmd
                assert "--external-id" in cmd
                assert cmd[cmd.index("--external-id") + 1] == SYNTH_EXTERNAL_ID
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
            if cmd[:3] == ["aws", "s3api", "head-object"]:
                assert call.env is not None
                assert call.env["AWS_ACCESS_KEY_ID"] == synth_access_key
                assert call.env["AWS_SECRET_ACCESS_KEY"] == synth_secret_key
                assert call.env["AWS_SESSION_TOKEN"] == synth_session_token
                assert "--checksum-mode" in cmd and cmd[cmd.index("--checksum-mode") + 1] == "ENABLED"
                assert "--output" in cmd and cmd[cmd.index("--output") + 1] == "json"
                key = cmd[cmd.index("--key") + 1]
                key_prefix = "staging/run-synthetic-001/"
                assert key.startswith(key_prefix)
                rel = key[len(key_prefix) :]
                data = objects[rel]
                return FakeCmdResult(
                    returncode=0,
                    stdout=json.dumps(
                        {
                            "ContentLength": len(data),
                            "ETag": f'"{hashlib.md5(data).hexdigest()}-1"',
                            "ChecksumSHA256": _sha256_b64(data),
                            "ChecksumType": "FULL_OBJECT",
                        }
                    ),
                )
            if cmd[:3] == ["aws", "s3", "presign"]:
                assert call.env is not None
                assert call.env["AWS_ACCESS_KEY_ID"] == synth_access_key
                assert call.env["AWS_SECRET_ACCESS_KEY"] == synth_secret_key
                assert call.env["AWS_SESSION_TOKEN"] == synth_session_token
                if fail_presign:
                    return FakeCmdResult(returncode=1, stderr="Unable to presign object")
                s3_uri = cmd[3]
                assert s3_uri.startswith(prefix)
                rel = s3_uri[len(prefix) :]
                return FakeCmdResult(
                    returncode=0,
                    stdout=(
                        f"https://example-byo-bucket.s3.amazonaws.com/staging/run-synthetic-001/{rel}"
                        f"?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Security-Token={synth_session_token}"
                        f"&X-Amz-Signature={synth_presign_sig}\n"
                    ),
                )
            raise AssertionError(f"Unexpected AWS cmd: {cmd}")

        def handle_stream(call: FakeCmdCall, _chunk_size: int) -> FakeStreamResult:
            cmd = call.cmd
            assert cmd[:3] == ["aws", "s3", "cp"]
            assert cmd[4] == "-"
            assert call.env is not None
            assert call.env["AWS_ACCESS_KEY_ID"] == synth_access_key
            assert call.env["AWS_SESSION_TOKEN"] == synth_session_token
            s3_uri = cmd[3]
            assert s3_uri.startswith(prefix)
            rel = s3_uri[len(prefix) :]
            data = objects[rel]
            if corrupt_stream_rel == rel:
                data = b"X" * len(data)
            # Yield in multiple small chunks to verify re-chunking & rolling hash.
            mid = max(1, len(data) // 2)
            return FakeStreamResult([data[:mid], data[mid:]], returncode=0)

        def resolve_presigned(signed_url: str) -> Optional[bytes]:
            assert f"X-Amz-Signature={synth_presign_sig}" in signed_url
            base = signed_url.split("?", 1)[0]
            rel = base.split("/staging/run-synthetic-001/", 1)[1]
            return objects.get(rel)

        return handle_cmd, handle_stream, resolve_presigned

    # 1. Server-side AWS S3 presign -> Put Block From URL succeeds (zero dataset streaming).
    cmd_h, stream_h, resolve_h = make_handlers()
    server_ss = FakeAdlsTargetServer(source_url_resolver=resolve_h)
    rt_ss = FakeAdlsPullRuntime(
        cmd_handler=cmd_h,
        stream_handler=stream_h,
        http_handler=server_ss.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_ss = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_ss,
    )
    io_ss = capsys.readouterr()
    assert rc_ss == 0, io_ss.err
    run_prefix = "aws/run-synthetic-001"
    assert server_ss.blobs[f"{run_prefix}/{rel_cur}"].data == objects[rel_cur]
    assert any(op[0] == "PUT_BLOCK_FROM_URL" and op[1] == f"{run_prefix}/{rel_cur}" for op in server_ss.operations)
    assert not any(rel_cur in " ".join(c.cmd) for c in rt_ss.stream_calls)
    receipt_ss_text = server_ss.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8")
    for text in (io_ss.out + io_ss.err, receipt_ss_text):
        assert synth_secret_key not in text
        assert synth_session_token not in text
        assert synth_presign_sig not in text
        assert TARGET_SECRET_SIG not in text
    receipt_ss = json.loads(receipt_ss_text)
    assert receipt_ss["transport"] == "put_block_from_url"
    assert receipt_ss["direction"] == "operator_pull"
    assert receipt_ss["source_cleanup_not_performed"] is True

    # 2. Firewalled S3 bucket (CannotVerifyCopySource) -> automatic streaming Put Block fallback!
    server_fb = FakeAdlsTargetServer(source_url_resolver=resolve_h, block_copy_source=True)
    rt_fb = FakeAdlsPullRuntime(
        cmd_handler=cmd_h,
        stream_handler=stream_h,
        http_handler=server_fb.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_fb = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_fb,
    )
    io_fb = capsys.readouterr()
    assert rc_fb == 0, io_fb.err
    assert server_fb.blobs[f"{run_prefix}/{rel_cur}"].data == objects[rel_cur]
    assert any(op[0] == "PUT_BLOCK_FROM_URL" for op in server_fb.operations)
    assert any(op[0] == "PUT_BLOCK" and op[1] == f"{run_prefix}/{rel_cur}" for op in server_fb.operations)
    receipt_fb = json.loads(server_fb.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    assert receipt_fb["transport"] == "stream_put_block"
    ds_fb = next(f for f in receipt_fb["files"] if f["path"] == rel_cur)
    assert ds_fb["transport"] == "stream_put_block"
    assert ds_fb["computed_sha256"] == _sha256_hex(objects[rel_cur])

    # 3. Corrupted stream fails sha256_full_object BEFORE Put Block List commit -> exit 1, no receipt!
    cmd_bad, stream_bad, resolve_bad = make_handlers(corrupt_stream_rel=rel_cur)
    server_bad = FakeAdlsTargetServer(source_url_resolver=resolve_bad, block_copy_source=True)
    rt_bad = FakeAdlsPullRuntime(
        cmd_handler=cmd_bad,
        stream_handler=stream_bad,
        http_handler=server_bad.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_bad = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
        ],
        runtime=rt_bad,
    )
    io_bad = capsys.readouterr()
    assert rc_bad == 1
    assert "sha-256" in io_bad.err.lower() or "sha256" in io_bad.err.lower()
    assert f"{run_prefix}/{rel_cur}" not in server_bad.blobs
    assert f"{run_prefix}/transfer_receipt.json" not in server_bad.blobs

    # 4. --require-server-side with firewalled bucket -> hard-fail exit 2, zero streaming, no receipt, redacted!
    server_req = FakeAdlsTargetServer(source_url_resolver=resolve_h, block_copy_source=True)
    rt_req = FakeAdlsPullRuntime(
        cmd_handler=cmd_h,
        stream_handler=stream_h,
        http_handler=server_req.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_req = cli_main(
        [
            "pull",
            "--source",
            "s3://example-byo-bucket/staging/run-synthetic-001",
            "--aws-role-arn",
            SYNTH_AWS_ROLE_ARN,
            "--aws-external-id",
            SYNTH_EXTERNAL_ID,
            "--require-server-side",
        ],
        runtime=rt_req,
    )
    io_req = capsys.readouterr()
    assert rc_req == 2
    assert "require-server-side" in io_req.err.lower()
    assert synth_presign_sig not in io_req.err
    assert synth_session_token not in io_req.err
    assert TARGET_SECRET_SIG not in io_req.err
    assert not any(op[0] == "PUT_BLOCK" for op in server_req.operations)
    assert f"{run_prefix}/transfer_receipt.json" not in server_req.blobs


def _make_gcp_source_run(tmp_path: Path, *, bad_crc: bool = False) -> Dict[str, bytes]:
    staging = tmp_path / "gcp_src_adls"
    rel_gcp = "datasets/billing_detailed/2025-03/part-000.parquet"
    write_parquet_from_sql(
        staging / rel_gcp,
        "SELECT '202503' AS invoice_month, CAST(42.5 AS DECIMAL(38,9)) AS cost_exact",
    )
    pq_bytes = (staging / rel_gcp).read_bytes()
    handoff_bytes = b"Synthetic GCP handoff\n"
    crc_val = "AAAAAA==" if bad_crc else _crc32c_b64(pq_bytes)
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


def test_pull_adls_gcp_keyless_sign_url_adc_streaming_crc32c_and_require_server_side(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_gcp_source_run(tmp_path)
    rel_gcp = "datasets/billing_detailed/2025-03/part-000.parquet"
    prefix = "gs://example-gcp-bucket/ico-runs/run-synthetic-001/"
    run_prefix = "gcp/run-synthetic-001"
    gcp_sig = "GoogSyntheticV4Signature888"

    def make_gcp_handlers(
        *,
        fail_sign_url: bool = False,
        objs: Optional[Dict[str, bytes]] = None,
        corrupt_stream_rel: Optional[str] = None,
        expect_impersonate: bool = True,
    ) -> tuple[
        Callable[[FakeCmdCall], FakeCmdResult],
        Callable[[FakeCmdCall, int], FakeStreamResult],
        Callable[[str], Optional[bytes]],
    ]:
        store = objs if objs is not None else objects

        def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
            cmd = call.cmd
            if cmd[:4] == ["gcloud", "storage", "objects", "describe"]:
                assert "--format=json" in cmd
                if expect_impersonate:
                    assert f"--impersonate-service-account={SYNTH_GCP_SA}" in cmd
                else:
                    assert not any(a.startswith("--impersonate-service-account") for a in cmd)
                gs_uri = next(arg for arg in cmd if arg.startswith("gs://"))
                rel = gs_uri[len(prefix) :]
                data = store[rel]
                return FakeCmdResult(
                    returncode=0,
                    stdout=json.dumps(
                        {
                            "size": str(len(data)),
                            "md5_hash": _md5_b64(data),
                            "crc32c_hash": _crc32c_b64(data),
                        }
                    ),
                )
            assert cmd[:3] == ["gcloud", "storage", "sign-url"]
            assert f"--impersonate-service-account={SYNTH_GCP_SA}" in cmd
            assert not any("private-key" in arg for arg in cmd)
            if fail_sign_url:
                return FakeCmdResult(returncode=1, stderr="PERMISSION_DENIED: iam.serviceAccounts.signBlob")
            gs_uri = next(arg for arg in cmd if arg.startswith("gs://"))
            rel = gs_uri[len(prefix) :]
            signed = (
                f"https://storage.googleapis.com/example-gcp-bucket/ico-runs/run-synthetic-001/{rel}"
                f"?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Signature={gcp_sig}"
            )
            return FakeCmdResult(returncode=0, stdout=json.dumps([{"signed_url": signed}]))

        def handle_stream(call: FakeCmdCall, _chunk_size: int) -> FakeStreamResult:
            cmd = call.cmd
            assert cmd[:3] == ["gcloud", "storage", "cat"]
            gs_uri = next(arg for arg in cmd if arg.startswith("gs://"))
            rel = gs_uri[len(prefix) :]
            data = store[rel]
            if corrupt_stream_rel == rel:
                data = b"C" * len(data)
            return FakeStreamResult([data], returncode=0)

        def resolve_signed(signed_url: str) -> Optional[bytes]:
            assert f"X-Goog-Signature={gcp_sig}" in signed_url
            base = signed_url.split("?", 1)[0]
            rel = base.split("/ico-runs/run-synthetic-001/", 1)[1]
            return store.get(rel)

        return handle_cmd, handle_stream, resolve_signed

    # 1. Keyless SA impersonation -> gcloud storage sign-url -> Put Block From URL!
    cmd_h, stream_h, resolve_h = make_gcp_handlers()
    server_ss = FakeAdlsTargetServer(source_url_resolver=resolve_h)
    rt_ss = FakeAdlsPullRuntime(
        cmd_handler=cmd_h,
        stream_handler=stream_h,
        http_handler=server_ss.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_ss = cli_main(
        [
            "pull",
            "--source",
            "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
            "--gcp-impersonate-service-account",
            SYNTH_GCP_SA,
        ],
        runtime=rt_ss,
    )
    io_ss = capsys.readouterr()
    assert rc_ss == 0, io_ss.err
    assert server_ss.blobs[f"{run_prefix}/{rel_gcp}"].data == objects[rel_gcp]
    assert any(op[0] == "PUT_BLOCK_FROM_URL" and op[1] == f"{run_prefix}/{rel_gcp}" for op in server_ss.operations)
    assert not any(rel_gcp in " ".join(c.cmd) for c in rt_ss.stream_calls)
    receipt_ss_text = server_ss.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8")
    assert gcp_sig not in receipt_ss_text
    assert TARGET_SECRET_SIG not in receipt_ss_text
    assert gcp_sig not in (io_ss.out + io_ss.err)
    receipt_ss = json.loads(receipt_ss_text)
    assert receipt_ss["transport"] == "put_block_from_url"
    assert receipt_ss["run"]["hyperscaler"] == "gcp"

    # 2. ADC mode (no --gcp-impersonate-service-account) -> automatic gcloud storage cat streaming + CRC32C!
    cmd_adc, stream_adc, _ = make_gcp_handlers(expect_impersonate=False)
    server_adc = FakeAdlsTargetServer()
    rt_adc = FakeAdlsPullRuntime(
        cmd_handler=cmd_adc,
        stream_handler=stream_adc,
        http_handler=server_adc.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_adc = cli_main(
        ["pull", "--source", "gs://example-gcp-bucket/ico-runs/run-synthetic-001"],
        runtime=rt_adc,
    )
    io_adc = capsys.readouterr()
    assert rc_adc == 0, io_adc.err
    assert server_adc.blobs[f"{run_prefix}/{rel_gcp}"].data == objects[rel_gcp]
    assert not any(op[0] == "PUT_BLOCK_FROM_URL" for op in server_adc.operations)
    assert any(op[0] == "PUT_BLOCK" and op[1] == f"{run_prefix}/{rel_gcp}" for op in server_adc.operations)
    receipt_adc = json.loads(server_adc.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    assert receipt_adc["transport"] == "stream_put_block"
    ds_adc = next(f for f in receipt_adc["files"] if f["path"] == rel_gcp)
    assert "crc32c" in ds_adc["verification_method"]
    assert ds_adc["computed_sha256"] == _sha256_hex(objects[rel_gcp])

    # 3. ADC mode + --require-server-side -> hard-fail exit 2 upfront, zero PUTs, no receipt!
    server_req = FakeAdlsTargetServer()
    rt_req = FakeAdlsPullRuntime(
        stream_handler=stream_h,
        http_handler=server_req.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_req = cli_main(
        [
            "pull",
            "--source",
            "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
            "--require-server-side",
        ],
        runtime=rt_req,
    )
    io_req = capsys.readouterr()
    assert rc_req == 2
    assert "require-server-side" in io_req.err.lower()
    assert [op for op in server_req.operations if op[0].startswith("PUT")] == []

    # 4. sign-url permission denied -> falls back to gcloud storage cat streaming cleanly!
    cmd_fail_sign, stream_h2, _ = make_gcp_handlers(fail_sign_url=True)
    server_fb = FakeAdlsTargetServer()
    rt_fb = FakeAdlsPullRuntime(
        cmd_handler=cmd_fail_sign,
        stream_handler=stream_h2,
        http_handler=server_fb.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_fb = cli_main(
        [
            "pull",
            "--source",
            "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
            "--gcp-impersonate-service-account",
            SYNTH_GCP_SA,
        ],
        runtime=rt_fb,
    )
    assert rc_fb == 0, capsys.readouterr().err
    assert server_fb.blobs[f"{run_prefix}/{rel_gcp}"].data == objects[rel_gcp]

    # 5. CRC32C mismatch on GCP streaming -> fails exit 1 without committing Put Block List or receipt!
    cmd_stream_bad, stream_bad_crc, _ = make_gcp_handlers(
        corrupt_stream_rel=rel_gcp,
        expect_impersonate=False,
    )
    server_bad = FakeAdlsTargetServer()
    rt_bad = FakeAdlsPullRuntime(
        cmd_handler=cmd_stream_bad,
        stream_handler=stream_bad_crc,
        http_handler=server_bad.handle,
        env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_bad = cli_main(
        ["pull", "--source", "gs://example-gcp-bucket/ico-runs/run-synthetic-001"],
        runtime=rt_bad,
    )
    io_bad = capsys.readouterr()
    assert rc_bad == 1
    assert "crc32c" in io_bad.err.lower()
    assert f"{run_prefix}/{rel_gcp}" not in server_bad.blobs
    assert f"{run_prefix}/transfer_receipt.json" not in server_bad.blobs


def test_pull_adls_rcw_skip_verified_resume_never_skips_on_size_alone_and_handles_zero_byte(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rel_a = "datasets/usage_actual/2025-01/part-000.parquet"
    rel_b = "datasets/usage_actual/2025-02/part-000.parquet"
    rel_c = "datasets/usage_actual/2025-03/part-000.parquet"
    rel_d = "datasets/usage_actual/2025-04/part-000.parquet"
    rel_e = "datasets/usage_actual/2025-05/empty.parquet"

    bytes_a = b"PAR1-january-verified-match-00001"
    bytes_b = b"PAR1-february-missing-md5-000002"
    bytes_c = b"PAR1-march-corrupt-same-size-003"
    bytes_d = b"PAR1-april-truncated-target-0004"
    bytes_e = b""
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
                "window_covered": {"start_month": "2025-01", "end_month": "2025-05"},
                "row_count": 4,
                "total_bytes": len(bytes_a) + len(bytes_b) + len(bytes_c) + len(bytes_d),
                "file_count": 5,
                "files": [
                    {
                        "path": rel_a,
                        "period": "2025-01",
                        "bytes": len(bytes_a),
                        "row_count": 1,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(bytes_a)},
                    },
                    {
                        "path": rel_b,
                        "period": "2025-02",
                        "bytes": len(bytes_b),
                        "row_count": 1,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(bytes_b)},
                    },
                    {
                        "path": rel_c,
                        "period": "2025-03",
                        "bytes": len(bytes_c),
                        "row_count": 1,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(bytes_c)},
                    },
                    {
                        "path": rel_d,
                        "period": "2025-04",
                        "bytes": len(bytes_d),
                        "row_count": 1,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(bytes_d)},
                    },
                    {
                        "path": rel_e,
                        "period": "2025-05",
                        "bytes": 0,
                        "row_count": 0,
                        "checksum": {"algorithm": "content_md5", "value": _md5_b64(bytes_e)},
                    },
                ],
            }
        ],
        hyperscaler="azure",
    )
    manifest["handoff"] = {
        "destination_uri": "https://customersrc.blob.core.windows.net/billing/run-synthetic-001",
        "artifacts": ["manifest.json", "handoff.txt"],
        "cleanup_not_performed": True,
    }
    objects = {
        "manifest.json": (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        "handoff.txt": handoff_bytes,
        rel_a: bytes_a,
        rel_b: bytes_b,
        rel_c: bytes_c,
        rel_d: bytes_d,
        rel_e: bytes_e,
    }

    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sig = "ResumeSourceSig777"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&sig={src_sig}"
    run_prefix = "azure/run-synthetic-001"

    server = FakeAdlsTargetServer(
        source_url_resolver=lambda u: objects.get(u.split("?", 1)[0][len(src_base) + 1 :])
    )
    # Pre-seed target blobs to test all 4 resume conditions:
    # A: exact size + matching Content-MD5 -> MUST SKIP!
    server.blobs[f"{run_prefix}/{rel_a}"] = StoredBlob(data=bytes_a, content_md5=_md5_b64(bytes_a))
    # B: exact size, NO Content-MD5 -> MUST NOT SKIP (never skip on size alone)!
    server.blobs[f"{run_prefix}/{rel_b}"] = StoredBlob(data=b"Z" * len(bytes_b), content_md5=None)
    # C: exact size, WRONG Content-MD5 -> MUST NOT SKIP!
    corrupt_c = b"Y" * len(bytes_c)
    server.blobs[f"{run_prefix}/{rel_c}"] = StoredBlob(data=corrupt_c, content_md5=_md5_b64(corrupt_c))
    # D: truncated size -> MUST NOT SKIP!
    server.blobs[f"{run_prefix}/{rel_d}"] = StoredBlob(data=bytes_d[:8], content_md5=_md5_b64(bytes_d[:8]))

    rt = FakeAdlsPullRuntime(
        http_handler=lambda c: (
            _azure_source_response(c, objects, src_base)
            if c.url.startswith(src_base + "/")
            else server.handle(c)
        ),
        env={"ICO_SOURCE_SAS_URL": src_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc = cli_main(["pull"], runtime=rt)
    io = capsys.readouterr()
    assert rc == 0, io.err

    # A was skipped (zero PUTs on A); B, C, D were re-uploaded via Put Block From URL; E via empty Put Blob.
    put_paths = {op[1] for op in server.operations if op[0].startswith("PUT")}
    assert f"{run_prefix}/{rel_a}" not in put_paths
    assert f"{run_prefix}/{rel_b}" in put_paths
    assert f"{run_prefix}/{rel_c}" in put_paths
    assert f"{run_prefix}/{rel_d}" in put_paths
    assert any(op[0] == "PUT_BLOB" and op[1] == f"{run_prefix}/{rel_e}" for op in server.operations)

    # All blobs at target now match source bytes exactly.
    for rel, expected in ((rel_a, bytes_a), (rel_b, bytes_b), (rel_c, bytes_c), (rel_d, bytes_d), (rel_e, bytes_e)):
        assert server.blobs[f"{run_prefix}/{rel}"].data == expected

    receipt = json.loads(server.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    assert receipt["totals"]["dataset_files"] == 5
    assert receipt["totals"]["skipped_verified_files"] == 1
    by_path = {f["path"]: f for f in receipt["files"]}
    assert by_path[rel_a]["skipped_verified"] is True
    assert by_path[rel_a]["transport"] == "skipped_verified"
    assert by_path[rel_a]["dataset"] == "usage_actual"
    assert by_path[rel_b]["skipped_verified"] is False
    assert by_path[rel_c]["skipped_verified"] is False
    assert by_path[rel_d]["skipped_verified"] is False
    assert by_path[rel_e]["transport"] == "put_blob_empty"
    assert by_path[rel_e]["dataset"] == "usage_actual"
    assert by_path["manifest.json"]["dataset"] is None


def test_pull_adls_cw_403_graceful_fallback_vs_authentication_failed_and_retries(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_azure_source_run(tmp_path)
    rel_az = "datasets/usage_actual/2025-03/part-000.parquet"
    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sig = "CwTestSourceSig123"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&sig={src_sig}"
    run_prefix = "azure/run-synthetic-001"

    # 1. Write-only cw SAS (HEAD returns 403 AuthorizationPermissionMismatch) + transient 429 Retry-After -> exit 0!
    server_cw = FakeAdlsTargetServer(
        source_url_resolver=lambda u: objects.get(u.split("?", 1)[0][len(src_base) + 1 :]),
        head_mode="cw",
        transient_failures={
            f"{run_prefix}/{rel_az}": [
                FakeHttpResponse(status=429, headers={"Retry-After": "2"}, body=b"TooManyRequests"),
                FakeHttpResponse(status=503, body=b"ServerBusy"),
            ]
        },
    )
    rt_cw = FakeAdlsPullRuntime(
        http_handler=lambda c: (
            _azure_source_response(c, objects, src_base)
            if c.url.startswith(src_base + "/")
            else server_cw.handle(c)
        ),
        env={"ICO_SOURCE_SAS_URL": src_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_cw = cli_main(["pull"], runtime=rt_cw)
    io_cw = capsys.readouterr()
    assert rc_cw == 0, io_cw.err
    # Only the single pre-flight HEAD probe ran before degrading gracefully to cw upload-only mode.
    assert len([op for op in server_cw.operations if op[0] == "HEAD"]) == 1
    assert rt_cw.sleep_calls == [2.0, 2.0]
    receipt_cw = json.loads(server_cw.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    assert receipt_cw["endpoints"]["target_sas_permissions_mode"] == "cw"
    assert receipt_cw["source_cleanup_not_performed"] is True

    # 2. Target 403 AuthenticationFailed on HEAD -> hard-fail exit 1, zero PUTs, no receipt, secret redacted!
    server_auth = FakeAdlsTargetServer(head_mode="auth_fail")
    rt_auth = FakeAdlsPullRuntime(
        http_handler=lambda c: (
            _azure_source_response(c, objects, src_base)
            if c.url.startswith(src_base + "/")
            else server_auth.handle(c)
        ),
        env={"ICO_SOURCE_SAS_URL": src_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc_auth = cli_main(["pull"], runtime=rt_auth)
    io_auth = capsys.readouterr()
    assert rc_auth == 1
    assert "authenticationfailed" in io_auth.err.lower()
    assert TARGET_SECRET_SIG not in (io_auth.out + io_auth.err)
    assert [op for op in server_auth.operations if op[0].startswith("PUT")] == []
    assert f"{run_prefix}/transfer_receipt.json" not in server_auth.blobs


@pytest.mark.parametrize(
    "mutator,expected_substr",
    [
        (lambda m: m.__setitem__("status", "blocked"), "blocked"),
        (lambda m: m.__setitem__("status", "dry_run"), "dry_run"),
        (lambda m: m.__setitem__("status", "partial"), "--allow-partial"),
        (
            lambda m: m["scope"].update({"is_channel_partner": True, "commercial_pricing_valid": False}),
            "--allow-channel-partner",
        ),
        (lambda m: m["datasets"][0]["files"][0].__setitem__("path", "../escape.parquet"), "path"),
    ],
)
def test_pull_adls_enforces_manifest_gates_before_any_target_calls(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    mutator: Callable[[Dict[str, Any]], None],
    expected_substr: str,
) -> None:
    objects = _make_azure_source_run(tmp_path)
    manifest = json.loads(objects["manifest.json"].decode("utf-8"))
    mutator(manifest)
    objects["manifest.json"] = json.dumps(manifest).encode("utf-8")

    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&sig=GateSourceSig123"
    server = FakeAdlsTargetServer()
    rt = FakeAdlsPullRuntime(
        http_handler=lambda c: (
            _azure_source_response(c, objects, src_base)
            if c.url.startswith(src_base + "/")
            else server.handle(c)
        ),
        env={"ICO_SOURCE_SAS_URL": src_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc = cli_main(["pull"], runtime=rt)
    io = capsys.readouterr()
    assert rc == 2
    assert expected_substr in io.err.lower()
    # Zero target calls at all (manifest gate failed before contacting ADLS target).
    assert server.operations == []


def test_pull_adls_subprocess_help_and_target_sig_refusal() -> None:
    help_res = subprocess.run(
        [sys.executable, "-m", "ico_bridge", "pull", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert help_res.returncode == 0
    for flag in (
        "--target-sas-file",
        "--target-sas-env",
        "--require-server-side",
        "--dry-run",
        "--non-interactive",
        "--block-size-mb",
        "--max-retries",
    ):
        assert flag in help_res.stdout

    secret = "SubprocessTargetSigNoLeak42"
    bad = subprocess.run(
        [
            sys.executable,
            "-m",
            "ico_bridge",
            "pull",
            "--target-sas-file",
            f"{TARGET_BASE_URL}?sv=2022-11-02&sp=rcw&sig={secret}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad.returncode == 2
    assert secret not in bad.stdout
    assert secret not in bad.stderr


def test_pull_adls_post_copy_head_missing_content_md5_fails_exit_1_without_receipt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    objects = _make_azure_source_run(tmp_path)
    src_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    src_sas = f"{src_base}?sv=2022-11-02&sp=rl&sig=HeadMd5CheckSig001"
    run_prefix = "azure/run-synthetic-001"

    server = FakeAdlsTargetServer(
        source_url_resolver=lambda u: objects.get(u.split("?", 1)[0][len(src_base) + 1 :])
    )

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        if call.url.startswith(src_base + "/"):
            return _azure_source_response(call, objects, src_base)
        resp = server.handle(call)
        # Strip Content-MD5 from post-copy HEAD responses to simulate missing target MD5.
        if call.method == "HEAD" and resp.status == 200:
            resp.headers.pop("Content-MD5", None)
        return resp

    rt = FakeAdlsPullRuntime(
        http_handler=handle_http,
        env={"ICO_SOURCE_SAS_URL": src_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
    )
    rc = cli_main(["pull"], runtime=rt)
    io = capsys.readouterr()
    assert rc == 1
    assert "content-md5" in io.err.lower()
    assert f"{run_prefix}/transfer_receipt.json" not in server.blobs


def test_pull_adls_pre_copy_source_metadata_verification_across_azure_aws_and_gcp(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # --- 1. Azure source metadata verification (valid single-block + mismatches + Md5Mismatch) ---
    az_objects = _make_azure_source_run(tmp_path)
    rel_az = "datasets/usage_actual/2025-03/part-000.parquet"
    az_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    az_sas = f"{az_base}?sv=2022-11-02&sp=rl&sig=AzMetaVerifySig001"
    az_prefix = "azure/run-synthetic-001"

    # 1a. Valid single-block Azure copy passes x-ms-source-content-md5 and truthful rcw method.
    srv_az_ok = FakeAdlsTargetServer(
        source_url_resolver=lambda u: az_objects.get(u.split("?", 1)[0][len(az_base) + 1 :])
    )
    rc_az_ok = cli_main(
        ["pull"],
        runtime=FakeAdlsPullRuntime(
            http_handler=lambda c: (
                _azure_source_response(c, az_objects, az_base)
                if c.url.startswith(az_base + "/")
                else srv_az_ok.handle(c)
            ),
            env={"ICO_SOURCE_SAS_URL": az_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_az_ok = capsys.readouterr()
    assert rc_az_ok == 0, io_az_ok.err
    copy_ops = [op for op in srv_az_ok.operations if op[0] == "PUT_BLOCK_FROM_URL"]
    assert len(copy_ops) == 1
    assert copy_ops[0][2].get("x-ms-source-content-md5") == _md5_b64(az_objects[rel_az])
    # Azure content_md5 blob does not carry unverified ico_sha256/ico_crc32c tags.
    assert srv_az_ok.blobs[f"{az_prefix}/{rel_az}"].metadata == {}
    rec_az_ok = json.loads(srv_az_ok.blobs[f"{az_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    ds_az_ok = next(f for f in rec_az_ok["files"] if f["path"] == rel_az)
    assert ds_az_ok["verification_method"] == "source_content_md5_and_head_bytes_and_content_md5"

    # 1b. Azure HEAD Content-Length mismatch, Content-MD5 mismatch, and missing Content-MD5 -> exit 1, zero PUTs.
    for overrides, expected_err in (
        ({rel_az: {"Content-Length": "999999"}}, "byte count mismatch"),
        ({rel_az: {"Content-MD5": _md5_b64(b"tampered")}}, "content_md5"),
        ({rel_az: {"Content-MD5": None}}, "missing content-md5"),
    ):
        srv_az_bad = FakeAdlsTargetServer(
            source_url_resolver=lambda u: az_objects.get(u.split("?", 1)[0][len(az_base) + 1 :])
        )
        rc_bad = cli_main(
            ["pull"],
            runtime=FakeAdlsPullRuntime(
                http_handler=lambda c, ov=overrides, s=srv_az_bad: (
                    _azure_source_response(c, az_objects, az_base, header_overrides=ov)
                    if c.url.startswith(az_base + "/")
                    else s.handle(c)
                ),
                env={"ICO_SOURCE_SAS_URL": az_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
            ),
        )
        io_bad = capsys.readouterr()
        assert rc_bad == 1
        assert expected_err in io_bad.err.lower()
        assert [op for op in srv_az_bad.operations if op[0].startswith("PUT")] == []
        assert f"{az_prefix}/transfer_receipt.json" not in srv_az_bad.blobs

    # 1c. Target detects Md5Mismatch on x-ms-source-content-md5 (source bytes mutated after HEAD) -> hard-fail exit 1 (NO streaming fallback!).
    srv_az_md5_mismatch = FakeAdlsTargetServer(
        source_url_resolver=lambda _u: b"M" * len(az_objects[rel_az])
    )
    rc_md5_mm = cli_main(
        ["pull"],
        runtime=FakeAdlsPullRuntime(
            http_handler=lambda c: (
                _azure_source_response(c, az_objects, az_base)
                if c.url.startswith(az_base + "/")
                else srv_az_md5_mismatch.handle(c)
            ),
            env={"ICO_SOURCE_SAS_URL": az_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_md5_mm = capsys.readouterr()
    assert rc_md5_mm == 1
    assert "md5mismatch" in io_md5_mm.err.lower() or "md5 mismatch" in io_md5_mm.err.lower()
    assert not any(op[0] == "PUT_BLOCK" for op in srv_az_md5_mismatch.operations)
    assert f"{az_prefix}/transfer_receipt.json" not in srv_az_md5_mismatch.blobs

    # --- 2. AWS S3 source metadata verification (sha256_full_object, sha256_composite, etag, size) ---
    aws_objects = _make_aws_source_run(tmp_path)
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    cur_bytes = aws_objects[rel_cur]
    aws_prefix = "aws/run-synthetic-001"
    s3_key_prefix = "staging/run-synthetic-001/"

    def run_aws_case(
        manifest_checksum: Optional[Dict[str, Any]],
        head_payload: Dict[str, Any],
    ) -> tuple[int, str, FakeAdlsTargetServer]:
        m = json.loads(aws_objects["manifest.json"].decode("utf-8"))
        m["datasets"][0]["files"][0]["checksum"] = manifest_checksum
        case_objs = dict(aws_objects)
        case_objs["manifest.json"] = (json.dumps(m, indent=2) + "\n").encode("utf-8")

        def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
            if call.cmd[:3] == ["aws", "sts", "assume-role"]:
                return FakeCmdResult(
                    returncode=0,
                    stdout=json.dumps(
                        {
                            "Credentials": {
                                "AccessKeyId": "SYNTH" + "AKMETA001",
                                "SecretAccessKey": "synth-secret-meta-001",
                                "SessionToken": "synth-token-meta-001",
                            }
                        }
                    ),
                )
            if call.cmd[:3] == ["aws", "s3api", "head-object"]:
                return FakeCmdResult(returncode=0, stdout=json.dumps(head_payload))
            if call.cmd[:3] == ["aws", "s3", "presign"]:
                rel = call.cmd[3].split(s3_key_prefix, 1)[1]
                return FakeCmdResult(
                    returncode=0,
                    stdout=f"https://example-byo-bucket.s3.amazonaws.com/{s3_key_prefix}{rel}?X-Amz-Signature=SynthSigMeta1\n",
                )
            raise AssertionError(f"Unexpected AWS cmd: {call.cmd}")

        def handle_stream(call: FakeCmdCall, _cs: int) -> FakeStreamResult:
            rel = call.cmd[3].split(s3_key_prefix, 1)[1]
            return FakeStreamResult([case_objs[rel]], returncode=0)

        srv = FakeAdlsTargetServer(
            source_url_resolver=lambda u: case_objs.get(u.split("?", 1)[0].split(f"/{s3_key_prefix}", 1)[1])
        )
        rc_case = cli_main(
            [
                "pull",
                "--source",
                "s3://example-byo-bucket/staging/run-synthetic-001",
                "--aws-role-arn",
                SYNTH_AWS_ROLE_ARN,
                "--aws-external-id",
                SYNTH_EXTERNAL_ID,
            ],
            runtime=FakeAdlsPullRuntime(
                cmd_handler=handle_cmd,
                stream_handler=handle_stream,
                http_handler=srv.handle,
                env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
            ),
        )
        return rc_case, capsys.readouterr().err, srv

    # 2a. S3 sha256_full_object mismatch -> exit 1, zero PUTs, no receipt.
    rc_s3_mm, err_s3_mm, srv_s3_mm = run_aws_case(
        {"algorithm": "sha256_full_object", "value": _sha256_b64(cur_bytes)},
        {
            "ContentLength": len(cur_bytes),
            "ETag": '"deadbeef-1"',
            "ChecksumSHA256": _sha256_b64(b"other-bytes"),
            "ChecksumType": "FULL_OBJECT",
        },
    )
    assert rc_s3_mm == 1
    assert "sha256_full_object" in err_s3_mm.lower()
    assert [op for op in srv_s3_mm.operations if op[0].startswith("PUT")] == []

    # 2b. S3 ContentLength mismatch -> exit 1, zero PUTs.
    rc_s3_sz, err_s3_sz, srv_s3_sz = run_aws_case(
        {"algorithm": "sha256_full_object", "value": _sha256_b64(cur_bytes)},
        {
            "ContentLength": len(cur_bytes) + 7,
            "ChecksumSHA256": _sha256_b64(cur_bytes),
            "ChecksumType": "FULL_OBJECT",
        },
    )
    assert rc_s3_sz == 1
    assert "byte count mismatch" in err_s3_sz.lower()
    assert [op for op in srv_s3_sz.operations if op[0].startswith("PUT")] == []

    # 2c. S3 sha256_composite valid and mismatch.
    comp_val = f"{_sha256_b64(cur_bytes)}-2"
    rc_comp_ok, err_comp_ok, srv_comp_ok = run_aws_case(
        {"algorithm": "sha256_composite", "value": comp_val},
        {
            "ContentLength": len(cur_bytes),
            "ETag": '"deadbeef-2"',
            "ChecksumSHA256": comp_val,
            "ChecksumType": "COMPOSITE",
        },
    )
    assert rc_comp_ok == 0, err_comp_ok
    assert srv_comp_ok.blobs[f"{aws_prefix}/{rel_cur}"].content_md5 is None
    assert srv_comp_ok.blobs[f"{aws_prefix}/{rel_cur}"].metadata == {
        "ico_sha256_composite": comp_val,
        "ico_checksum_verified": "true",
    }

    rc_comp_bad, err_comp_bad, srv_comp_bad = run_aws_case(
        {"algorithm": "sha256_composite", "value": comp_val},
        {
            "ContentLength": len(cur_bytes),
            "ChecksumSHA256": f"{_sha256_b64(b'wrong')}-2",
            "ChecksumType": "COMPOSITE",
        },
    )
    assert rc_comp_bad == 1
    assert "sha256_composite" in err_comp_bad.lower()
    assert [op for op in srv_comp_bad.operations if op[0].startswith("PUT")] == []

    # 2d. S3 single-part hex ETag valid (populates verified MD5 & x-ms-source-content-md5) + mismatch.
    single_etag_hex = hashlib.md5(cur_bytes).hexdigest()
    rc_etag_ok, err_etag_ok, srv_etag_ok = run_aws_case(
        {"algorithm": "etag", "value": single_etag_hex},
        {"ContentLength": len(cur_bytes), "ETag": f'"{single_etag_hex}"'},
    )
    assert rc_etag_ok == 0, err_etag_ok
    etag_copy_ops = [op for op in srv_etag_ok.operations if op[0] == "PUT_BLOCK_FROM_URL"]
    assert len(etag_copy_ops) == 1
    assert etag_copy_ops[0][2].get("x-ms-source-content-md5") == _md5_b64(cur_bytes)
    assert srv_etag_ok.blobs[f"{aws_prefix}/{rel_cur}"].content_md5 == _md5_b64(cur_bytes)

    rc_etag_bad, err_etag_bad, srv_etag_bad = run_aws_case(
        {"algorithm": "etag", "value": single_etag_hex},
        {"ContentLength": len(cur_bytes), "ETag": f'"{hashlib.md5(b"diff").hexdigest()}"'},
    )
    assert rc_etag_bad == 1
    assert "etag" in err_etag_bad.lower()
    assert [op for op in srv_etag_bad.operations if op[0].startswith("PUT")] == []

    # 2e. Non-comparable sentinel ("unavailable") stamps ZERO ico_* tags and ZERO blob MD5.
    rc_sent, err_sent, srv_sent = run_aws_case(
        {"algorithm": "etag", "value": "unavailable"},
        {"ContentLength": len(cur_bytes), "ETag": '"multipart-etag-3"'},
    )
    assert rc_sent == 0, err_sent
    assert srv_sent.blobs[f"{aws_prefix}/{rel_cur}"].metadata == {}
    assert srv_sent.blobs[f"{aws_prefix}/{rel_cur}"].content_md5 is None

    # --- 3. GCP GCS source metadata verification (crc32c mismatch, size mismatch, composite without md5_hash) ---
    gcp_objects = _make_gcp_source_run(tmp_path)
    rel_gcp = "datasets/billing_detailed/2025-03/part-000.parquet"
    gcp_bytes = gcp_objects[rel_gcp]
    gcp_prefix = "gcp/run-synthetic-001"
    gs_prefix = "gs://example-gcp-bucket/ico-runs/run-synthetic-001/"

    def run_gcp_meta_case(describe_payload: Dict[str, Any]) -> tuple[int, str, FakeAdlsTargetServer]:
        def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
            if call.cmd[:4] == ["gcloud", "storage", "objects", "describe"]:
                return FakeCmdResult(returncode=0, stdout=json.dumps(describe_payload))
            if call.cmd[:3] == ["gcloud", "storage", "sign-url"]:
                gs_uri = next(a for a in call.cmd if a.startswith("gs://"))
                rel = gs_uri[len(gs_prefix) :]
                return FakeCmdResult(
                    returncode=0,
                    stdout=json.dumps(
                        [
                            {
                                "signed_url": f"https://storage.googleapis.com/example-gcp-bucket/ico-runs/run-synthetic-001/{rel}?X-Goog-Signature=GcpMetaSig1"
                            }
                        ]
                    ),
                )
            raise AssertionError(f"Unexpected GCP cmd: {call.cmd}")

        def handle_stream(call: FakeCmdCall, _cs: int) -> FakeStreamResult:
            gs_uri = next(a for a in call.cmd if a.startswith("gs://"))
            rel = gs_uri[len(gs_prefix) :]
            return FakeStreamResult([gcp_objects[rel]], returncode=0)

        srv = FakeAdlsTargetServer(
            source_url_resolver=lambda u: gcp_objects.get(
                u.split("?", 1)[0].split("/ico-runs/run-synthetic-001/", 1)[1]
            )
        )
        rc_case = cli_main(
            [
                "pull",
                "--source",
                "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
                "--gcp-impersonate-service-account",
                SYNTH_GCP_SA,
            ],
            runtime=FakeAdlsPullRuntime(
                cmd_handler=handle_cmd,
                stream_handler=handle_stream,
                http_handler=srv.handle,
                env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
            ),
        )
        return rc_case, capsys.readouterr().err, srv

    rc_gcp_crc, err_gcp_crc, srv_gcp_crc = run_gcp_meta_case(
        {"size": str(len(gcp_bytes)), "crc32c_hash": "AAAAAA=="}
    )
    assert rc_gcp_crc == 1
    assert "crc32c" in err_gcp_crc.lower()
    assert [op for op in srv_gcp_crc.operations if op[0].startswith("PUT")] == []

    rc_gcp_sz, err_gcp_sz, srv_gcp_sz = run_gcp_meta_case(
        {"size": str(len(gcp_bytes) + 1), "crc32c_hash": _crc32c_b64(gcp_bytes)}
    )
    assert rc_gcp_sz == 1
    assert "byte count mismatch" in err_gcp_sz.lower()
    assert [op for op in srv_gcp_sz.operations if op[0].startswith("PUT")] == []

    # Composite GCS object (no md5_hash, valid crc32c_hash) -> no fabricated Content-MD5, verified ico_crc32c stamped.
    rc_gcp_comp, err_gcp_comp, srv_gcp_comp = run_gcp_meta_case(
        {"size": len(gcp_bytes), "crc32c_hash": _crc32c_b64(gcp_bytes)}
    )
    assert rc_gcp_comp == 0, err_gcp_comp
    assert srv_gcp_comp.blobs[f"{gcp_prefix}/{rel_gcp}"].content_md5 is None
    assert srv_gcp_comp.blobs[f"{gcp_prefix}/{rel_gcp}"].metadata == {
        "ico_crc32c": _crc32c_b64(gcp_bytes),
        "ico_checksum_verified": "true",
    }
    rec_gcp_comp = json.loads(
        srv_gcp_comp.blobs[f"{gcp_prefix}/transfer_receipt.json"].data.decode("utf-8")
    )
    ds_gcp_comp = next(f for f in rec_gcp_comp["files"] if f["path"] == rel_gcp)
    assert ds_gcp_comp["target_content_md5"] is None
    assert ds_gcp_comp["verification_method"] == "source_crc32c_and_head_bytes"


def test_pull_adls_manifest_sha256_without_source_sha256_full_object_streams_or_fails_require_server_side(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    aws_objects = _make_aws_source_run(tmp_path)
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    cur_bytes = aws_objects[rel_cur]
    run_prefix = "aws/run-synthetic-001"
    s3_key_prefix = "staging/run-synthetic-001/"

    manifest = json.loads(aws_objects["manifest.json"].decode("utf-8"))
    manifest["datasets"][0]["files"][0]["checksum"] = {
        "algorithm": "sha256",
        "value": _sha256_hex(cur_bytes),
    }
    sha_objects = dict(aws_objects)
    sha_objects["manifest.json"] = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")

    def make_s3_handlers(
        *,
        include_full_sha256: bool = False,
        full_sha256_override: Optional[str] = None,
        corrupt_stream: bool = False,
    ) -> tuple[
        Callable[[FakeCmdCall], FakeCmdResult],
        Callable[[FakeCmdCall, int], FakeStreamResult],
        Callable[[str], Optional[bytes]],
    ]:
        def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
            if call.cmd[:3] == ["aws", "sts", "assume-role"]:
                return FakeCmdResult(
                    returncode=0,
                    stdout=json.dumps(
                        {
                            "Credentials": {
                                "AccessKeyId": "SYNTH" + "AKSHA2561",
                                "SecretAccessKey": "synth-secret-sha256-1",
                                "SessionToken": "synth-token-sha256-1",
                            }
                        }
                    ),
                )
            if call.cmd[:3] == ["aws", "s3api", "head-object"]:
                payload: Dict[str, Any] = {
                    "ContentLength": len(cur_bytes),
                    "ETag": '"multipart-etag-2"',
                }
                if include_full_sha256:
                    payload["ChecksumSHA256"] = full_sha256_override or _sha256_b64(cur_bytes)
                    payload["ChecksumType"] = "FULL_OBJECT"
                return FakeCmdResult(returncode=0, stdout=json.dumps(payload))
            if call.cmd[:3] == ["aws", "s3", "presign"]:
                rel = call.cmd[3].split(s3_key_prefix, 1)[1]
                return FakeCmdResult(
                    returncode=0,
                    stdout=f"https://example-byo-bucket.s3.amazonaws.com/{s3_key_prefix}{rel}?X-Amz-Signature=SynthShaSig1\n",
                )
            raise AssertionError(f"Unexpected AWS cmd: {call.cmd}")

        def handle_stream(call: FakeCmdCall, _cs: int) -> FakeStreamResult:
            rel = call.cmd[3].split(s3_key_prefix, 1)[1]
            data = sha_objects[rel]
            if corrupt_stream and rel == rel_cur:
                data = b"Z" * len(data)
            return FakeStreamResult([data], returncode=0)

        def resolve_signed(signed_url: str) -> Optional[bytes]:
            rel = signed_url.split("?", 1)[0].split(f"/{s3_key_prefix}", 1)[1]
            return sha_objects.get(rel)

        return handle_cmd, handle_stream, resolve_signed

    base_argv = [
        "pull",
        "--source",
        "s3://example-byo-bucket/staging/run-synthetic-001",
        "--aws-role-arn",
        SYNTH_AWS_ROLE_ARN,
        "--aws-external-id",
        SYNTH_EXTERNAL_ID,
    ]

    # 1. Manifest sha256 WITHOUT source sha256_full_object -> routes to streaming Put Block & verifies SHA-256!
    cmd_no_sha, stream_ok, resolve_ok = make_s3_handlers(include_full_sha256=False)
    srv_stream = FakeAdlsTargetServer(source_url_resolver=resolve_ok)
    rc_stream = cli_main(
        base_argv,
        runtime=FakeAdlsPullRuntime(
            cmd_handler=cmd_no_sha,
            stream_handler=stream_ok,
            http_handler=srv_stream.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_stream = capsys.readouterr()
    assert rc_stream == 0, io_stream.err
    assert not any(op[0] == "PUT_BLOCK_FROM_URL" for op in srv_stream.operations)
    assert any(op[0] == "PUT_BLOCK" and op[1] == f"{run_prefix}/{rel_cur}" for op in srv_stream.operations)
    assert srv_stream.blobs[f"{run_prefix}/{rel_cur}"].metadata == {
        "ico_sha256": _sha256_hex(cur_bytes),
        "ico_checksum_verified": "true",
    }
    rec_stream = json.loads(
        srv_stream.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8")
    )
    assert rec_stream["transport"] == "stream_put_block"
    ds_stream = next(f for f in rec_stream["files"] if f["path"] == rel_cur)
    assert ds_stream["computed_sha256"] == _sha256_hex(cur_bytes)
    assert ds_stream["verification_method"] == "bytes+sha256+head_verified"

    # 2. Manifest sha256 WITHOUT source sha256_full_object + corrupted stream -> exit 1, no blob commit/receipt!
    cmd_no_sha2, stream_corrupt, resolve_ok2 = make_s3_handlers(
        include_full_sha256=False, corrupt_stream=True
    )
    srv_bad = FakeAdlsTargetServer(source_url_resolver=resolve_ok2)
    rc_bad = cli_main(
        base_argv,
        runtime=FakeAdlsPullRuntime(
            cmd_handler=cmd_no_sha2,
            stream_handler=stream_corrupt,
            http_handler=srv_bad.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_bad = capsys.readouterr()
    assert rc_bad == 1
    assert "sha-256" in io_bad.err.lower() or "sha256" in io_bad.err.lower()
    assert f"{run_prefix}/{rel_cur}" not in srv_bad.blobs
    assert f"{run_prefix}/transfer_receipt.json" not in srv_bad.blobs

    # 3. Manifest sha256 WITHOUT source sha256_full_object + --require-server-side -> exit 2, zero PUTs!
    srv_req = FakeAdlsTargetServer(source_url_resolver=resolve_ok)
    rc_req = cli_main(
        [*base_argv, "--require-server-side"],
        runtime=FakeAdlsPullRuntime(
            cmd_handler=cmd_no_sha,
            stream_handler=stream_ok,
            http_handler=srv_req.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_req = capsys.readouterr()
    assert rc_req == 2
    assert "require-server-side" in io_req.err.lower()
    assert [op for op in srv_req.operations if op[0].startswith("PUT")] == []

    # 4. Manifest sha256 WITH matching source sha256_full_object -> server-side succeeds even with --require-server-side!
    cmd_with_sha, stream_ok3, resolve_ok3 = make_s3_handlers(include_full_sha256=True)
    srv_ss = FakeAdlsTargetServer(source_url_resolver=resolve_ok3)
    rc_ss = cli_main(
        [*base_argv, "--require-server-side"],
        runtime=FakeAdlsPullRuntime(
            cmd_handler=cmd_with_sha,
            stream_handler=stream_ok3,
            http_handler=srv_ss.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_ss = capsys.readouterr()
    assert rc_ss == 0, io_ss.err
    assert any(op[0] == "PUT_BLOCK_FROM_URL" and op[1] == f"{run_prefix}/{rel_cur}" for op in srv_ss.operations)
    assert srv_ss.blobs[f"{run_prefix}/{rel_cur}"].metadata == {
        "ico_sha256": _sha256_hex(cur_bytes),
        "ico_checksum_verified": "true",
    }
    rec_ss = json.loads(srv_ss.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    ds_ss = next(f for f in rec_ss["files"] if f["path"] == rel_cur)
    assert ds_ss["verification_method"] == "source_sha256_full_object_and_head_bytes"

    # 5. Manifest sha256 WITH mismatching source sha256_full_object -> hard-fail exit 1, zero PUTs!
    cmd_bad_sha, stream_ok4, resolve_ok4 = make_s3_handlers(
        include_full_sha256=True, full_sha256_override=_sha256_b64(b"mismatch")
    )
    srv_mm = FakeAdlsTargetServer(source_url_resolver=resolve_ok4)
    rc_mm = cli_main(
        base_argv,
        runtime=FakeAdlsPullRuntime(
            cmd_handler=cmd_bad_sha,
            stream_handler=stream_ok4,
            http_handler=srv_mm.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io_mm = capsys.readouterr()
    assert rc_mm == 1
    assert "sha256" in io_mm.err.lower()
    assert [op for op in srv_mm.operations if op[0].startswith("PUT")] == []


def test_pull_adls_rcw_resume_never_skips_unverified_metadata_and_skips_after_verified_upload(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    aws_objects = _make_aws_source_run(tmp_path)
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    cur_bytes = aws_objects[rel_cur]
    run_prefix = "aws/run-synthetic-001"
    s3_key_prefix = "staging/run-synthetic-001/"

    def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
        if call.cmd[:3] == ["aws", "sts", "assume-role"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "Credentials": {
                            "AccessKeyId": "SYNTH" + "AKRESUME1",
                            "SecretAccessKey": "synth-secret-resume-1",
                            "SessionToken": "synth-token-resume-1",
                        }
                    }
                ),
            )
        if call.cmd[:3] == ["aws", "s3api", "head-object"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "ContentLength": len(cur_bytes),
                        "ETag": '"multipart-etag-2"',
                        "ChecksumSHA256": _sha256_b64(cur_bytes),
                        "ChecksumType": "FULL_OBJECT",
                    }
                ),
            )
        if call.cmd[:3] == ["aws", "s3", "presign"]:
            rel = call.cmd[3].split(s3_key_prefix, 1)[1]
            return FakeCmdResult(
                returncode=0,
                stdout=f"https://example-byo-bucket.s3.amazonaws.com/{s3_key_prefix}{rel}?X-Amz-Signature=SynthResSig1\n",
            )
        raise AssertionError(f"Unexpected AWS cmd: {call.cmd}")

    def handle_stream(call: FakeCmdCall, _cs: int) -> FakeStreamResult:
        rel = call.cmd[3].split(s3_key_prefix, 1)[1]
        return FakeStreamResult([aws_objects[rel]], returncode=0)

    server = FakeAdlsTargetServer(
        source_url_resolver=lambda u: aws_objects.get(
            u.split("?", 1)[0].split(f"/{s3_key_prefix}", 1)[1]
        )
    )
    # Pre-seed target blob with matching size and UNVERIFIED ico_sha256 (missing ico_checksum_verified=true).
    server.blobs[f"{run_prefix}/{rel_cur}"] = StoredBlob(
        data=b"U" * len(cur_bytes),
        content_md5=None,
        metadata={"ico_sha256": _sha256_hex(cur_bytes)},
    )

    argv = [
        "pull",
        "--source",
        "s3://example-byo-bucket/staging/run-synthetic-001",
        "--aws-role-arn",
        SYNTH_AWS_ROLE_ARN,
        "--aws-external-id",
        SYNTH_EXTERNAL_ID,
    ]
    rc1 = cli_main(
        argv,
        runtime=FakeAdlsPullRuntime(
            cmd_handler=handle_cmd,
            stream_handler=handle_stream,
            http_handler=server.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io1 = capsys.readouterr()
    assert rc1 == 0, io1.err
    # Must NOT have skipped the unverified pre-seeded blob!
    assert server.blobs[f"{run_prefix}/{rel_cur}"].data == cur_bytes
    assert server.blobs[f"{run_prefix}/{rel_cur}"].metadata.get("ico_checksum_verified") == "true"
    rec1 = json.loads(server.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    ds1 = next(f for f in rec1["files"] if f["path"] == rel_cur)
    assert ds1["skipped_verified"] is False

    # Second run against the now-verified target blob MUST skip cleanly.
    server.operations.clear()
    rc2 = cli_main(
        argv,
        runtime=FakeAdlsPullRuntime(
            cmd_handler=handle_cmd,
            stream_handler=handle_stream,
            http_handler=server.handle,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io2 = capsys.readouterr()
    assert rc2 == 0, io2.err
    assert not any(
        op[0].startswith("PUT") and op[1] == f"{run_prefix}/{rel_cur}" for op in server.operations
    )
    rec2 = json.loads(server.blobs[f"{run_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    ds2 = next(f for f in rec2["files"] if f["path"] == rel_cur)
    assert ds2["skipped_verified"] is True
    assert ds2["verification_method"] == "head_bytes_and_verified_meta_sha256"


@pytest.mark.parametrize(
    "strip_target_suffix,tamper_md5",
    [
        ("part-000.parquet", False),
        ("part-000.parquet", True),
        ("transfer_receipt.json", False),
        ("transfer_receipt.json", True),
    ],
)
def test_pull_adls_rcw_head_missing_or_mismatched_content_md5_fails_exit_1_for_streaming_and_receipt(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    strip_target_suffix: str,
    tamper_md5: bool,
) -> None:
    objects = _make_gcp_source_run(tmp_path)
    rel_gcp = "datasets/billing_detailed/2025-03/part-000.parquet"
    gcp_bytes = objects[rel_gcp]
    gs_prefix = "gs://example-gcp-bucket/ico-runs/run-synthetic-001/"
    run_prefix = "gcp/run-synthetic-001"

    def handle_cmd(call: FakeCmdCall) -> FakeCmdResult:
        assert call.cmd[:4] == ["gcloud", "storage", "objects", "describe"]
        return FakeCmdResult(
            returncode=0,
            stdout=json.dumps(
                {
                    "size": str(len(gcp_bytes)),
                    "md5_hash": _md5_b64(gcp_bytes),
                    "crc32c_hash": _crc32c_b64(gcp_bytes),
                }
            ),
        )

    def handle_stream(call: FakeCmdCall, _cs: int) -> FakeStreamResult:
        gs_uri = next(a for a in call.cmd if a.startswith("gs://"))
        rel = gs_uri[len(gs_prefix) :]
        return FakeStreamResult([objects[rel]], returncode=0)

    server = FakeAdlsTargetServer()

    def handle_http(call: FakeHttpCall) -> FakeHttpResponse:
        resp = server.handle(call)
        base = call.url.split("?", 1)[0]
        if call.method == "HEAD" and resp.status == 200 and base.endswith(strip_target_suffix):
            if tamper_md5:
                resp.headers["Content-MD5"] = _md5_b64(b"corrupted-target-md5")
            else:
                resp.headers.pop("Content-MD5", None)
        return resp

    receipt_out = tmp_path / f"receipt_{strip_target_suffix}_{tamper_md5}.json"
    rc = cli_main(
        [
            "pull",
            "--source",
            "gs://example-gcp-bucket/ico-runs/run-synthetic-001",
            "--receipt-out",
            str(receipt_out),
        ],
        runtime=FakeAdlsPullRuntime(
            cmd_handler=handle_cmd,
            stream_handler=handle_stream,
            http_handler=handle_http,
            env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    io = capsys.readouterr()
    assert rc == 1
    assert "content-md5" in io.err.lower()
    assert not receipt_out.exists()
    if strip_target_suffix == "part-000.parquet":
        assert f"{run_prefix}/transfer_receipt.json" not in server.blobs


def test_pull_adls_truthful_verification_method_under_rcw_and_cw(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # 1. Azure content_md5 server-side copy under cw: truthful cw method, no "head" claim!
    az_objects = _make_azure_source_run(tmp_path)
    rel_az = "datasets/usage_actual/2025-03/part-000.parquet"
    az_base = "https://customersrc.blob.core.windows.net/billing/run-synthetic-001"
    az_sas = f"{az_base}?sv=2022-11-02&sp=rl&sig=TruthfulCwSig001"
    az_prefix = "azure/run-synthetic-001"

    srv_az_cw = FakeAdlsTargetServer(
        source_url_resolver=lambda u: az_objects.get(u.split("?", 1)[0][len(az_base) + 1 :]),
        head_mode="cw",
    )
    rc_az_cw = cli_main(
        ["pull"],
        runtime=FakeAdlsPullRuntime(
            http_handler=lambda c: (
                _azure_source_response(c, az_objects, az_base)
                if c.url.startswith(az_base + "/")
                else srv_az_cw.handle(c)
            ),
            env={"ICO_SOURCE_SAS_URL": az_sas, "ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
        ),
    )
    assert rc_az_cw == 0, capsys.readouterr().err
    rec_az_cw = json.loads(srv_az_cw.blobs[f"{az_prefix}/transfer_receipt.json"].data.decode("utf-8"))
    assert rec_az_cw["endpoints"]["target_sas_permissions_mode"] == "cw"
    ds_az_cw = next(f for f in rec_az_cw["files"] if f["path"] == rel_az)
    assert ds_az_cw["verification_method"] == "source_content_md5_and_cw_put_block_list"
    assert "head" not in ds_az_cw["verification_method"]
    assert ds_az_cw["target_content_md5"] == _md5_b64(az_objects[rel_az])
    man_az_cw = next(f for f in rec_az_cw["files"] if f["path"] == "manifest.json")
    assert man_az_cw["verification_method"] == "bytes+sha256+cw_put_md5"
    assert "head" not in man_az_cw["verification_method"]

    # 2. AWS sha256_full_object (no MD5) server-side copy under rcw vs cw: truthful methods & target_content_md5=None!
    aws_objects = _make_aws_source_run(tmp_path)
    rel_cur = "datasets/cur2/2025-03/part-000.parquet"
    cur_bytes = aws_objects[rel_cur]
    aws_prefix = "aws/run-synthetic-001"
    s3_key_prefix = "staging/run-synthetic-001/"

    def handle_aws_cmd(call: FakeCmdCall) -> FakeCmdResult:
        if call.cmd[:3] == ["aws", "sts", "assume-role"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "Credentials": {
                            "AccessKeyId": "SYNTH" + "AKTRUTH1",
                            "SecretAccessKey": "synth-secret-truth-1",
                            "SessionToken": "synth-token-truth-1",
                        }
                    }
                ),
            )
        if call.cmd[:3] == ["aws", "s3api", "head-object"]:
            return FakeCmdResult(
                returncode=0,
                stdout=json.dumps(
                    {
                        "ContentLength": len(cur_bytes),
                        "ETag": '"multipart-etag-2"',
                        "ChecksumSHA256": _sha256_b64(cur_bytes),
                        "ChecksumType": "FULL_OBJECT",
                    }
                ),
            )
        if call.cmd[:3] == ["aws", "s3", "presign"]:
            rel = call.cmd[3].split(s3_key_prefix, 1)[1]
            return FakeCmdResult(
                returncode=0,
                stdout=f"https://example-byo-bucket.s3.amazonaws.com/{s3_key_prefix}{rel}?X-Amz-Signature=TruthAwsSig1\n",
            )
        raise AssertionError(f"Unexpected AWS cmd: {call.cmd}")

    def handle_aws_stream(call: FakeCmdCall, _cs: int) -> FakeStreamResult:
        rel = call.cmd[3].split(s3_key_prefix, 1)[1]
        return FakeStreamResult([aws_objects[rel]], returncode=0)

    for mode, expected_method in (
        ("rcw", "source_sha256_full_object_and_head_bytes"),
        ("cw", "source_sha256_full_object_and_cw_put_block_list"),
    ):
        srv = FakeAdlsTargetServer(
            source_url_resolver=lambda u: aws_objects.get(
                u.split("?", 1)[0].split(f"/{s3_key_prefix}", 1)[1]
            ),
            head_mode=mode,
        )
        rc = cli_main(
            [
                "pull",
                "--source",
                "s3://example-byo-bucket/staging/run-synthetic-001",
                "--aws-role-arn",
                SYNTH_AWS_ROLE_ARN,
                "--aws-external-id",
                SYNTH_EXTERNAL_ID,
            ],
            runtime=FakeAdlsPullRuntime(
                cmd_handler=handle_aws_cmd,
                stream_handler=handle_aws_stream,
                http_handler=srv.handle,
                env={"ICO_TARGET_SAS_URL": TARGET_FULL_SAS_URL},
            ),
        )
        assert rc == 0, capsys.readouterr().err
        rec = json.loads(srv.blobs[f"{aws_prefix}/transfer_receipt.json"].data.decode("utf-8"))
        assert rec["endpoints"]["target_sas_permissions_mode"] == mode
        ds = next(f for f in rec["files"] if f["path"] == rel_cur)
        assert ds["verification_method"] == expected_method
        assert ds["target_content_md5"] is None
        if mode == "cw":
            assert "head" not in ds["verification_method"]

