# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""ADLS Gen2 (Azure Blob REST) landing target client and SAS parser for `ico-bridge pull`."""

from __future__ import annotations

import base64
import email.utils
import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import parse_qs, parse_qsl, quote, urlsplit

from ico_bridge.errors import BridgeIntegrityError, BridgeUsageError, PullTransferError
from ico_bridge.pull_runtime import (
    runtime_getenv,
    runtime_is_tty,
    runtime_prompt_secret,
    runtime_read_stdin,
    runtime_sleep,
    runtime_utc_now,
)
from ico_bridge.pull_sources import redact_url, sanitize_text

TARGET_SAS_ENV_VAR = "ICO_TARGET_SAS_URL"
AZURE_BLOB_API_VERSION = "2020-10-02"
DEFAULT_BLOCK_SIZE_MB = 8
MAX_STREAM_BLOCK_SIZE_MB = 100
DEFAULT_MAX_RETRIES = 4
_RETRYABLE_HTTP_STATUSES = frozenset({0, 408, 429, 500, 502, 503, 504})
_XML_ERROR_CODE_RE = re.compile(r"<Code>([^<]+)</Code>", re.IGNORECASE)


def _header_ci(headers: Mapping[str, str], name: str) -> Optional[str]:
    target = name.lower()
    for key, val in headers.items():
        if key.lower() == target:
            return val
    return None


def _extract_azure_error_code(headers: Mapping[str, str], body: bytes) -> str:
    hdr_code = _header_ci(headers, "x-ms-error-code")
    if hdr_code and hdr_code.strip():
        return hdr_code.strip()
    if body:
        text = body[:1024].decode("utf-8", errors="replace")
        match = _XML_ERROR_CODE_RE.search(text)
        if match:
            return match.group(1).strip()
    return ""


class CopySourceBlockedError(PullTransferError):
    """Raised when Azure Storage cannot fetch the source URL during Put Block From URL."""


@dataclass(frozen=True)
class RemoteBlobInfo:
    """Properties returned by HEAD (Get Blob Properties) on an ADLS Gen2 target blob."""

    content_length: int
    content_md5: Optional[str] = None
    metadata: Dict[str, str] = field(default_factory=dict)


class TargetSas:
    """Validated ADLS Gen2 target SAS URL keeping raw query string intact and secrets tracked."""

    def __init__(self, base_url: str, raw_query: str, secrets: Sequence[str]) -> None:
        self.base_url = base_url.rstrip("/")
        self.raw_query = raw_query
        self._secrets: Tuple[str, ...] = tuple(dict.fromkeys(s for s in secrets if s))

    @property
    def secrets_to_redact(self) -> Tuple[str, ...]:
        return self._secrets

    @classmethod
    def parse(cls, raw_url: str) -> "TargetSas":
        cleaned = raw_url.strip()
        secrets: List[str] = []
        if cleaned:
            secrets.append(cleaned)
        parts = urlsplit(cleaned)
        if parts.query:
            secrets.append(parts.query)
            for key, val in parse_qsl(parts.query, keep_blank_values=True):
                if key.lower() == "sig" and val:
                    secrets.append(val)

        if parts.scheme.lower() != "https":
            raise BridgeUsageError(
                "Target ADLS Gen2 SAS URL must use https:// (HTTPS-only contract)."
            )
        if not parts.netloc or not parts.path or parts.path == "/":
            raise BridgeUsageError(
                "Target ADLS Gen2 SAS URL must include storage account host and container/directory path."
            )
        qs = parse_qs(parts.query, keep_blank_values=True)
        sig_values = [v for k, vals in qs.items() if k.lower() == "sig" for v in vals if v]
        if not sig_values:
            raise BridgeUsageError(
                "Target ADLS Gen2 SAS URL is missing a valid query signature ('sig=')."
            )
        base_url = redact_url(cleaned).rstrip("/")
        return cls(base_url=base_url, raw_query=parts.query, secrets=secrets)

    def run_base_url(self, hyperscaler: str, run_id: str) -> str:
        hs_seg = quote(hyperscaler, safe="")
        run_seg = quote(run_id, safe="")
        return f"{self.base_url}/{hs_seg}/{run_seg}"

    def blob_base_url(self, hyperscaler: str, run_id: str, rel_path: str) -> str:
        rel_seg = "/".join(quote(seg, safe="-_.~") for seg in rel_path.lstrip("/").split("/"))
        return f"{self.run_base_url(hyperscaler, run_id)}/{rel_seg}"

    def signed_blob_url(
        self,
        hyperscaler: str,
        run_id: str,
        rel_path: str,
        extra_params: Optional[Sequence[Tuple[str, str]]] = None,
    ) -> str:
        base = self.blob_base_url(hyperscaler, run_id, rel_path)
        if extra_params:
            extra_str = "&".join(
                f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in extra_params
            )
            return f"{base}?{extra_str}&{self.raw_query}"
        return f"{base}?{self.raw_query}"


def resolve_target_sas(
    *,
    target_sas_file: Optional[str],
    target_sas_env: Optional[str],
    non_interactive: bool,
    runtime: Any,
) -> TargetSas:
    """Resolve target ADLS Gen2 SAS URL via file/stdin, env var, or hidden TTY prompt."""
    env_var = target_sas_env or TARGET_SAS_ENV_VAR
    raw: Optional[str] = None
    if target_sas_file is not None:
        if target_sas_file == "-":
            raw = runtime_read_stdin(runtime)
            if not raw or not raw.strip():
                raise BridgeUsageError("Target --target-sas-file '-' received empty stdin.")
        else:
            sas_path = Path(target_sas_file)
            if not sas_path.is_file():
                raise BridgeUsageError(f"Target --target-sas-file not found: {sas_path}")
            try:
                raw = sas_path.read_text(encoding="utf-8")
            except OSError as exc:
                raise BridgeUsageError(
                    f"Unable to read target --target-sas-file {sas_path}: {exc}"
                ) from exc
            if not raw.strip():
                raise BridgeUsageError(f"Target --target-sas-file is empty: {sas_path}")
    else:
        env_val = runtime_getenv(runtime, env_var)
        if env_val and env_val.strip():
            raw = env_val
        elif runtime_is_tty(runtime) and not non_interactive:
            try:
                raw = runtime_prompt_secret(
                    runtime,
                    "Target ADLS Gen2 SAS URL (input hidden): ",
                )
            except EOFError:
                raw = None

    if not raw or not raw.strip():
        raise BridgeUsageError(
            "Destination required: supply --dest-dir <path> for local pull, or provide an ADLS "
            f"Gen2 target SAS URL via --target-sas-file <path|->, environment variable {env_var!r}, "
            "or an interactive hidden TTY prompt (never pass '?sig=' on CLI arguments)."
        )
    return TargetSas.parse(raw)


class AzureAdlsTargetClient:
    """Azure Blob REST client over stdlib HTTPS for ADLS Gen2 landing zone uploads."""

    def __init__(
        self,
        *,
        target_sas: TargetSas,
        hyperscaler: str,
        run_id: str,
        runtime: Any,
        extra_secrets: Sequence[str] = (),
        max_retries: int = DEFAULT_MAX_RETRIES,
    ) -> None:
        self.target_sas = target_sas
        self.hyperscaler = hyperscaler
        self.run_id = run_id
        self.runtime = runtime
        self.max_retries = max(0, int(max_retries))
        self.head_supported: bool = True
        self._extra_secrets: List[str] = list(extra_secrets)

    def register_secrets(self, secrets: Sequence[str]) -> None:
        for secret in secrets:
            if secret and secret not in self._extra_secrets:
                self._extra_secrets.append(secret)

    @property
    def all_secrets(self) -> Tuple[str, ...]:
        return tuple(dict.fromkeys((*self.target_sas.secrets_to_redact, *self._extra_secrets)))

    def _base_headers(self) -> Dict[str, str]:
        return {
            "x-ms-version": AZURE_BLOB_API_VERSION,
            "x-ms-date": email.utils.format_datetime(runtime_utc_now(self.runtime), usegmt=True),
        }

    def _request_with_retry(
        self,
        method: str,
        rel_path: str,
        *,
        extra_params: Optional[Sequence[Tuple[str, str]]] = None,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: float = 120.0,
    ) -> Any:
        url = self.target_sas.signed_blob_url(
            self.hyperscaler,
            self.run_id,
            rel_path,
            extra_params=extra_params,
        )
        redacted_url = self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)
        attempt = 0
        while True:
            req_headers = self._base_headers()
            if headers:
                req_headers.update(headers)
            try:
                resp = self.runtime.http_request(
                    method,
                    url,
                    headers=req_headers,
                    body=body,
                    timeout=timeout,
                )
            except Exception as exc:
                err_msg = sanitize_text(str(exc), self.all_secrets)
                if attempt >= self.max_retries:
                    raise PullTransferError(
                        f"HTTPS {method} failed for {redacted_url}: {err_msg}"
                    ) from exc
                runtime_sleep(self.runtime, float(1.0 * (2 ** attempt)))
                attempt += 1
                continue

            status = int(getattr(resp, "status", 0))
            if status not in _RETRYABLE_HTTP_STATUSES or attempt >= self.max_retries:
                return resp

            resp_headers = getattr(resp, "headers", None) or {}
            retry_after = _header_ci(resp_headers, "retry-after")
            delay: Optional[float] = None
            if retry_after is not None:
                try:
                    parsed_delay = float(retry_after.strip())
                    if parsed_delay >= 0:
                        delay = parsed_delay
                except ValueError:
                    delay = None
            if delay is None:
                delay = float(1.0 * (2 ** attempt))
            runtime_sleep(self.runtime, delay)
            attempt += 1

    def probe_head_capability(self) -> bool:
        """Probe HEAD on target run prefix to detect rcw vs write-only cw SAS."""
        resp = self._request_with_retry("HEAD", "manifest.json")
        status = int(getattr(resp, "status", 0))
        headers = getattr(resp, "headers", None) or {}
        body = getattr(resp, "body", b"") or b""
        if status in (200, 404):
            self.head_supported = True
            return True
        if status == 403:
            err_code = _extract_azure_error_code(headers, body).lower()
            if err_code == "authenticationfailed":
                raise PullTransferError(
                    f"Target ADLS Gen2 SAS authentication failed at "
                    f"{self.target_sas.run_base_url(self.hyperscaler, self.run_id)} "
                    "(HTTP 403 AuthenticationFailed)."
                )
            self.head_supported = False
            return False
        snippet = sanitize_text(body[:512].decode("utf-8", errors="replace"), self.all_secrets)
        raise PullTransferError(
            f"Target ADLS Gen2 connectivity probe failed at "
            f"{self.target_sas.run_base_url(self.hyperscaler, self.run_id)} "
            f"(HTTP {status}): {snippet}"
        )

    def head_blob(self, rel_path: str) -> Optional[RemoteBlobInfo]:
        """Return RemoteBlobInfo if target blob exists, None if 404 or write-only cw 403."""
        resp = self._request_with_retry("HEAD", rel_path)
        status = int(getattr(resp, "status", 0))
        headers = getattr(resp, "headers", None) or {}
        body = getattr(resp, "body", b"") or b""
        if status == 404:
            return None
        if status == 403:
            err_code = _extract_azure_error_code(headers, body).lower()
            if err_code == "authenticationfailed":
                raise PullTransferError(
                    f"Target ADLS Gen2 SAS authentication failed on HEAD for "
                    f"{self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                    "(HTTP 403 AuthenticationFailed)."
                )
            self.head_supported = False
            return None
        if status != 200:
            snippet = sanitize_text(body[:512].decode("utf-8", errors="replace"), self.all_secrets)
            raise PullTransferError(
                f"HEAD failed for "
                f"{self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {status}): {snippet}"
            )
        cl_raw = _header_ci(headers, "content-length")
        if cl_raw is None:
            raise PullTransferError(f"HEAD response missing Content-Length for {rel_path}.")
        try:
            content_length = int(cl_raw.strip())
        except ValueError as exc:
            raise PullTransferError(
                f"HEAD response invalid Content-Length {cl_raw!r} for {rel_path}."
            ) from exc
        md5_val = _header_ci(headers, "content-md5")
        metadata: Dict[str, str] = {}
        for k, v in headers.items():
            kl = k.lower()
            if kl.startswith("x-ms-meta-"):
                metadata[kl[len("x-ms-meta-") :]] = v.strip()
        return RemoteBlobInfo(
            content_length=content_length,
            content_md5=(md5_val.strip() if md5_val and md5_val.strip() else None),
            metadata=metadata,
        )

    def put_blob(
        self,
        rel_path: str,
        data: bytes,
        *,
        content_type: str,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> str:
        """Atomic single-request Put Blob (zero-byte files, transfer_receipt.json)."""
        md5_b64 = base64.b64encode(hashlib.md5(data).digest()).decode("ascii")
        headers: Dict[str, str] = {
            "x-ms-blob-type": "BlockBlob",
            "Content-Length": str(len(data)),
            "Content-MD5": md5_b64,
            "Content-Type": content_type,
        }
        if metadata:
            for k, v in metadata.items():
                if v:
                    headers[f"x-ms-meta-{k}"] = v
        resp = self._request_with_retry("PUT", rel_path, headers=headers, body=data)
        status = int(getattr(resp, "status", 0))
        if status not in (200, 201):
            body = getattr(resp, "body", b"") or b""
            snippet = sanitize_text(body[:512].decode("utf-8", errors="replace"), self.all_secrets)
            raise PullTransferError(
                f"Put Blob failed for "
                f"{self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {status}): {snippet}"
            )
        return md5_b64

    def put_block(self, rel_path: str, block_id_b64: str, chunk: bytes) -> None:
        """Stage one in-memory block via Put Block (streaming upload path)."""
        chunk_md5_b64 = base64.b64encode(hashlib.md5(chunk).digest()).decode("ascii")
        resp = self._request_with_retry(
            "PUT",
            rel_path,
            extra_params=[("comp", "block"), ("blockid", block_id_b64)],
            headers={
                "Content-Length": str(len(chunk)),
                "Content-MD5": chunk_md5_b64,
            },
            body=chunk,
        )
        status = int(getattr(resp, "status", 0))
        if status not in (200, 201):
            body = getattr(resp, "body", b"") or b""
            snippet = sanitize_text(body[:512].decode("utf-8", errors="replace"), self.all_secrets)
            raise PullTransferError(
                f"Put Block failed for "
                f"{self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {status}): {snippet}"
            )

    def put_block_from_url(
        self,
        rel_path: str,
        block_id_b64: str,
        *,
        source_url: str,
        start_byte: int,
        end_byte: int,
        source_content_md5: Optional[str] = None,
    ) -> None:
        """Stage one server-side block via Put Block From URL (zero bytes through operator)."""
        req_headers: Dict[str, str] = {
            "x-ms-copy-source": source_url,
            "x-ms-source-range": f"bytes={start_byte}-{end_byte}",
            "Content-Length": "0",
        }
        if source_content_md5:
            req_headers["x-ms-source-content-md5"] = source_content_md5
        resp = self._request_with_retry(
            "PUT",
            rel_path,
            extra_params=[("comp", "block"), ("blockid", block_id_b64)],
            headers=req_headers,
            body=b"",
        )
        status = int(getattr(resp, "status", 0))
        if status in (200, 201):
            return

        headers = getattr(resp, "headers", None) or {}
        body = getattr(resp, "body", b"") or b""
        err_code = _extract_azure_error_code(headers, body)
        err_code_lower = err_code.lower()
        snippet = sanitize_text(body[:512].decode("utf-8", errors="replace"), self.all_secrets)
        redacted_target = self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)

        # Data corruption detected by Azure Storage against x-ms-source-content-md5 must hard-fail.
        if err_code_lower == "md5mismatch":
            raise BridgeIntegrityError(
                f"Server-side Put Block From URL MD5 mismatch for {redacted_target} "
                f"(HTTP {status} {err_code}): {snippet}"
            )

        # Target-side auth/permission failures must NOT silently trigger source-fetch fallback.
        if err_code_lower in (
            "authenticationfailed",
            "authorizationfailure",
            "authorizationpermissionmismatch",
            "containernotfound",
            "accountisdisabled",
        ):
            raise PullTransferError(
                f"Target ADLS Gen2 rejected Put Block From URL for {redacted_target} "
                f"(HTTP {status} {err_code}): {snippet}"
            )

        # Source-fetch / firewall / VPC / copy-source rejections are eligible for streaming fallback.
        if err_code_lower in (
            "cannotverifycopysource",
            "copysourcenotfound",
            "copyacrossaccountsnotSupported".lower(),
            "sourceconditionnotmet",
            "invalidheadervalue",
        ) or status in (400, 403, 404, 412, 502):
            raise CopySourceBlockedError(
                f"Server-side Put Block From URL blocked/rejected for {redacted_target} "
                f"(HTTP {status}{f' {err_code}' if err_code else ''}): {snippet}"
            )

        raise PullTransferError(
            f"Put Block From URL failed for {redacted_target} (HTTP {status}): {snippet}"
        )

    def put_block_list(
        self,
        rel_path: str,
        block_ids_b64: Sequence[str],
        *,
        content_type: str,
        blob_md5_b64: Optional[str] = None,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> None:
        """Commit staged blocks atomically via Put Block List."""
        latest_xml = "".join(f"<Latest>{bid}</Latest>" for bid in block_ids_b64)
        xml_bytes = (
            f'<?xml version="1.0" encoding="utf-8"?><BlockList>{latest_xml}</BlockList>'
        ).encode("utf-8")
        headers: Dict[str, str] = {
            "Content-Type": "application/xml",
            "Content-Length": str(len(xml_bytes)),
            "x-ms-blob-content-type": content_type,
        }
        if blob_md5_b64:
            headers["x-ms-blob-content-md5"] = blob_md5_b64
        if metadata:
            for k, v in metadata.items():
                if v:
                    headers[f"x-ms-meta-{k}"] = v
        resp = self._request_with_retry(
            "PUT",
            rel_path,
            extra_params=[("comp", "blocklist")],
            headers=headers,
            body=xml_bytes,
        )
        status = int(getattr(resp, "status", 0))
        if status not in (200, 201):
            body = getattr(resp, "body", b"") or b""
            snippet = sanitize_text(body[:512].decode("utf-8", errors="replace"), self.all_secrets)
            raise PullTransferError(
                f"Put Block List failed for "
                f"{self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {status}): {snippet}"
            )
