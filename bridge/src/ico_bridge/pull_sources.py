# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Cloud source adapters, URL redaction, and secret-refusal helpers for `ico-bridge pull`."""

from __future__ import annotations

import json
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional, Protocol, Sequence, Tuple
from urllib.parse import parse_qs, quote, urlsplit, urlunsplit

from ico_bridge.errors import BridgeUsageError, PullTransferError
from ico_bridge.pull_runtime import (
    header_ci,
    runtime_getenv,
    runtime_read_stdin,
    runtime_sleep,
    runtime_stream_cmd,
)

_CLI_SAS_SIG_RE = re.compile(
    r"(?:[?&](?:sig|x-amz-signature|x-goog-signature)=)",
    re.IGNORECASE,
)
_AZURE_SAS_SIG_RE = re.compile(r"[?&]sig=", re.IGNORECASE)
_SIG_VALUE_RE = re.compile(
    r"([?&](?:sig|x-amz-signature|x-amz-security-token|x-amz-credential|x-goog-signature)=)[^&\s\"'<>#]+",
    re.IGNORECASE,
)
_URL_WITH_QUERY_RE = re.compile(r"(https?://[^\s\"'<>?#]+)(?:\?[^\s\"'<>#]*)?(?:#[^\s\"'<>]*)?", re.IGNORECASE)


def redact_url(url: str) -> str:
    """Strip query string, fragment, and userinfo from a URL so SAS/signed parameters never leak."""
    if not url:
        return ""
    parsed = urlsplit(url.strip())
    if parsed.scheme and parsed.netloc:
        host_port = parsed.netloc.rsplit("@", 1)[-1]
        return urlunsplit((parsed.scheme, host_port, parsed.path, "", ""))
    return url.split("?", 1)[0].split("#", 1)[0]


def sanitize_text(text: str, secrets: Sequence[str] = ()) -> str:
    """Strip all HTTP(S) query strings and known secret literals from logs/errors."""
    if not text:
        return ""
    cleaned = text
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    cleaned = _URL_WITH_QUERY_RE.sub(lambda m: redact_url(m.group(1)), cleaned)
    cleaned = _SIG_VALUE_RE.sub(r"\1[REDACTED]", cleaned)
    return cleaned


def reject_cli_sas_signatures(argv: Sequence[str]) -> None:
    """Hard-fail (exit 2) if any raw CLI argument carries a signed URL query signature."""
    for arg in argv:
        if _CLI_SAS_SIG_RE.search(arg):
            raise BridgeUsageError(
                "Refusing raw signed URL containing query signature ('sig=', 'X-Amz-Signature=', "
                "or 'X-Goog-Signature=') on CLI arguments. Supply source or target SAS credentials "
                "strictly via --source-sas-file / --source-sas-env, --target-sas-file / "
                "--target-sas-env, or an interactive hidden TTY prompt."
            )


@dataclass(frozen=True)
class SourceObjectMeta:
    """Zero-download metadata returned by a pull source for a single cloud object."""

    size: int
    content_md5: Optional[str] = None
    etag: Optional[str] = None
    sha256_full_object: Optional[str] = None
    sha256_composite: Optional[str] = None
    crc32c: Optional[str] = None


class PullSource(Protocol):
    """Abstract read-only cloud run source (extensible for local pull and ADLS Gen2 pull)."""

    @property
    def cloud(self) -> str: ...

    @property
    def redacted_source_uri(self) -> str: ...

    @property
    def secrets_to_redact(self) -> Tuple[str, ...]: ...

    def read_bytes(self, rel_path: str) -> bytes: ...

    def stat_object(self, rel_path: str) -> SourceObjectMeta: ...

    def download_to_file(
        self, rel_path: str, dest_path: Path, *, expected_bytes: Optional[int] = None
    ) -> None: ...

    def supports_server_side_signing(self) -> Tuple[bool, Optional[str]]: ...

    def get_signed_source_url(self, rel_path: str) -> Tuple[Optional[str], Optional[str]]: ...

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_bytes: Optional[int] = None
    ) -> Iterator[bytes]: ...


def _extract_signed_url_secrets(url: str) -> List[str]:
    secrets: List[str] = []
    cleaned = url.strip()
    if not cleaned:
        return secrets
    parsed = urlsplit(cleaned)
    if parsed.query:
        secrets.append(parsed.query)
        parsed_q = parse_qs(parsed.query, keep_blank_values=False)
        for key, values in parsed_q.items():
            kl = key.lower()
            if kl in ("sig", "x-amz-signature", "x-amz-security-token", "x-goog-signature", "signature"):
                for val in values:
                    if val:
                        secrets.append(val)
    return secrets


def _rechunk_cmd_stream(
    stream: Any,
    *,
    chunk_size: int,
    label: str,
    secrets: Sequence[str] = (),
) -> Iterator[bytes]:
    """Yield bounded fixed-size chunks from a binary command stream and verify exit code 0."""
    target_size = max(1, int(chunk_size))
    buf = bytearray()
    with stream:
        for raw in stream:
            if not raw:
                continue
            buf.extend(raw)
            while len(buf) >= target_size:
                yield bytes(buf[:target_size])
                del buf[:target_size]
        if buf:
            yield bytes(buf)
            buf.clear()
    rc = getattr(stream, "returncode", 0)
    if rc not in (0, None):
        err = sanitize_text(str(getattr(stream, "stderr", "") or ""), secrets)
        raise PullTransferError(f"Streaming download failed for {label} (exit {rc}): {err}")


def _parse_s3_uri(uri: str) -> Tuple[str, str]:
    parsed = urlsplit(uri)
    if parsed.scheme.lower() != "s3" or not parsed.netloc:
        raise BridgeUsageError(f"Invalid S3 source URI: {redact_url(uri)!r}")
    bucket = parsed.netloc.strip()
    prefix = parsed.path.strip("/")
    if not bucket:
        raise BridgeUsageError(f"Missing S3 bucket in source URI: {redact_url(uri)!r}")
    return bucket, prefix


class AwsS3PullSource:
    """AWS S3 read-only source authenticated via cross-account IAM Role + required ExternalId."""

    def __init__(
        self,
        *,
        source_uri: str,
        role_arn: Optional[str],
        external_id: Optional[str],
        runtime: Any,
        profile: Optional[str] = None,
        region: Optional[str] = None,
        session_name: str = "ico-bridge-pull",
    ) -> None:
        self._bucket, self._prefix = _parse_s3_uri(source_uri)
        if not role_arn or not role_arn.strip():
            raise BridgeUsageError(
                "AWS S3 pull requires --aws-role-arn and --aws-external-id for cross-account "
                "IAM Role assumption (static AWS access keys are not used)."
            )
        if not external_id or not external_id.strip():
            raise BridgeUsageError(
                "AWS S3 cross-account role assumption requires --aws-external-id alongside "
                "--aws-role-arn."
            )
        self._role_arn = role_arn.strip()
        self._external_id = external_id.strip()
        self._runtime = runtime
        self._profile = profile.strip() if profile else None
        self._region = region.strip() if region else None
        self._session_name = session_name.strip() or "ico-bridge-pull"
        self._assumed_env: Optional[Dict[str, str]] = None
        self._secrets: List[str] = []

    @property
    def cloud(self) -> str:
        return "aws"

    @property
    def redacted_source_uri(self) -> str:
        if self._prefix:
            return f"s3://{self._bucket}/{self._prefix}"
        return f"s3://{self._bucket}"

    @property
    def secrets_to_redact(self) -> Tuple[str, ...]:
        return tuple(self._secrets)

    def _s3_object_key(self, rel_path: str) -> str:
        clean_rel = rel_path.lstrip("/")
        if self._prefix:
            return f"{self._prefix}/{clean_rel}"
        return clean_rel

    def _s3_object_uri(self, rel_path: str) -> str:
        return f"s3://{self._bucket}/{self._s3_object_key(rel_path)}"

    def _ensure_assumed_role(self) -> Dict[str, str]:
        if self._assumed_env is not None:
            return self._assumed_env

        cmd: List[str] = [
            "aws",
            "sts",
            "assume-role",
            "--role-arn",
            self._role_arn,
            "--role-session-name",
            self._session_name,
            "--external-id",
            self._external_id,
            "--output",
            "json",
        ]
        if self._profile:
            cmd.extend(["--profile", self._profile])
        if self._region:
            cmd.extend(["--region", self._region])

        res = self._runtime.run_cmd(cmd, timeout=60.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            raise PullTransferError(
                f"AWS sts assume-role failed for {self._role_arn} (exit {res.returncode}): {err}"
            )
        try:
            payload = json.loads(res.stdout)
        except json.JSONDecodeError as exc:
            raise PullTransferError(
                "AWS sts assume-role returned invalid JSON response."
            ) from exc

        creds = payload.get("Credentials") if isinstance(payload, dict) else None
        if not isinstance(creds, dict):
            raise PullTransferError("AWS sts assume-role response missing Credentials block.")

        access_key = str(creds.get("AccessKeyId") or "").strip()
        secret_key = str(creds.get("SecretAccessKey") or "").strip()
        session_token = str(creds.get("SessionToken") or "").strip()
        if not access_key or not secret_key or not session_token:
            raise PullTransferError(
                "AWS sts assume-role response missing AccessKeyId, SecretAccessKey, or SessionToken."
            )

        self._secrets.extend([access_key, secret_key, session_token])
        child_env = dict(os.environ)
        child_env.pop("AWS_PROFILE", None)
        child_env.pop("AWS_DEFAULT_PROFILE", None)
        child_env["AWS_ACCESS_KEY_ID"] = access_key
        child_env["AWS_SECRET_ACCESS_KEY"] = secret_key
        child_env["AWS_SESSION_TOKEN"] = session_token
        if self._region:
            child_env["AWS_REGION"] = self._region
            child_env["AWS_DEFAULT_REGION"] = self._region
        self._assumed_env = child_env
        return self._assumed_env

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        env = self._ensure_assumed_role()
        key = self._s3_object_key(rel_path)
        obj_uri = self._s3_object_uri(rel_path)
        cmd: List[str] = [
            "aws",
            "s3api",
            "head-object",
            "--bucket",
            self._bucket,
            "--key",
            key,
            "--checksum-mode",
            "ENABLED",
            "--output",
            "json",
        ]
        if self._region:
            cmd.extend(["--region", self._region])
        res = self._runtime.run_cmd(cmd, env=env, timeout=60.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            raise PullTransferError(
                f"Failed to stat {obj_uri} via aws s3api head-object "
                f"(exit {res.returncode}): {err}"
            )
        try:
            data = json.loads(res.stdout)
        except json.JSONDecodeError as exc:
            raise PullTransferError(
                f"aws s3api head-object returned invalid JSON for {obj_uri}."
            ) from exc
        if not isinstance(data, dict) or "ContentLength" not in data:
            raise PullTransferError(
                f"aws s3api head-object response missing ContentLength for {obj_uri}."
            )
        raw_len = data["ContentLength"]
        if not isinstance(raw_len, int) or isinstance(raw_len, bool) or raw_len < 0:
            raise PullTransferError(
                f"aws s3api head-object returned invalid ContentLength {raw_len!r} for {obj_uri}."
            )
        etag_raw = data.get("ETag")
        etag = (
            str(etag_raw).strip().strip('"')
            if isinstance(etag_raw, str) and etag_raw.strip()
            else None
        )
        sha_val = data.get("ChecksumSHA256")
        checksum_type = str(data.get("ChecksumType") or "").strip().upper()
        sha256_full: Optional[str] = None
        sha256_comp: Optional[str] = None
        if isinstance(sha_val, str) and sha_val.strip():
            sv = sha_val.strip()
            if checksum_type == "COMPOSITE" or ("-" in sv and checksum_type != "FULL_OBJECT"):
                sha256_comp = sv
            else:
                sha256_full = sv
        return SourceObjectMeta(
            size=raw_len,
            etag=etag,
            sha256_full_object=sha256_full,
            sha256_composite=sha256_comp,
        )

    def download_to_file(
        self, rel_path: str, dest_path: Path, *, expected_bytes: Optional[int] = None
    ) -> None:
        env = self._ensure_assumed_role()
        obj_uri = self._s3_object_uri(rel_path)
        cmd: List[str] = ["aws", "s3", "cp", obj_uri, str(dest_path), "--only-show-errors"]
        if self._region:
            cmd.extend(["--region", self._region])
        res = self._runtime.run_cmd(cmd, env=env, timeout=900.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            raise PullTransferError(
                f"Failed to download {obj_uri} via AWS CLI (exit {res.returncode}): {err}"
            )
        if not dest_path.is_file():
            raise PullTransferError(
                f"AWS CLI reported success downloading {obj_uri}, but local file was not created."
            )

    def supports_server_side_signing(self) -> Tuple[bool, Optional[str]]:
        return True, None

    def get_signed_source_url(self, rel_path: str) -> Tuple[Optional[str], Optional[str]]:
        env = self._ensure_assumed_role()
        obj_uri = self._s3_object_uri(rel_path)
        cmd: List[str] = ["aws", "s3", "presign", obj_uri, "--expires-in", "3600"]
        if self._region:
            cmd.extend(["--region", self._region])
        res = self._runtime.run_cmd(cmd, env=env, timeout=60.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            return None, f"aws s3 presign failed for {obj_uri} (exit {res.returncode}): {err}"
        signed_url = (res.stdout or "").strip().splitlines()[0].strip() if (res.stdout or "").strip() else ""
        parsed = urlsplit(signed_url)
        if parsed.scheme.lower() != "https" or not parsed.netloc:
            return None, f"aws s3 presign did not return a valid HTTPS URL for {obj_uri}."
        for secret in _extract_signed_url_secrets(signed_url):
            if secret not in self._secrets:
                self._secrets.append(secret)
        return signed_url, None

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_bytes: Optional[int] = None
    ) -> Iterator[bytes]:
        if expected_bytes is not None and expected_bytes == 0:
            return
        env = self._ensure_assumed_role()
        obj_uri = self._s3_object_uri(rel_path)
        cmd: List[str] = ["aws", "s3", "cp", obj_uri, "-", "--only-show-errors"]
        if self._region:
            cmd.extend(["--region", self._region])
        stream = runtime_stream_cmd(
            self._runtime,
            cmd,
            chunk_size=chunk_size,
            env=env,
            timeout=900.0,
        )
        yield from _rechunk_cmd_stream(
            stream,
            chunk_size=chunk_size,
            label=obj_uri,
            secrets=self._secrets,
        )

    def read_bytes(self, rel_path: str) -> bytes:
        if callable(getattr(self._runtime, "stream_cmd", None)):
            return b"".join(self.iter_chunks(rel_path, 4 * 1024 * 1024))
        with tempfile.TemporaryDirectory(prefix="ico_pull_aws_") as tmpdir:
            tmp_file = Path(tmpdir) / "object.bin"
            self.download_to_file(rel_path, tmp_file)
            return tmp_file.read_bytes()


def _parse_gs_uri(uri: str) -> Tuple[str, str]:
    parsed = urlsplit(uri)
    if parsed.scheme.lower() != "gs" or not parsed.netloc:
        raise BridgeUsageError(f"Invalid GCS source URI: {redact_url(uri)!r}")
    bucket = parsed.netloc.strip()
    prefix = parsed.path.strip("/")
    if not bucket:
        raise BridgeUsageError(f"Missing GCS bucket in source URI: {redact_url(uri)!r}")
    return bucket, prefix


def _parse_gcloud_signed_url_output(stdout: str) -> Optional[str]:
    text = (stdout or "").strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        for item in parsed:
            if isinstance(item, dict):
                val = item.get("signed_url") or item.get("signedUrl")
                if isinstance(val, str) and val.strip():
                    return val.strip()
            elif isinstance(item, str) and item.strip().startswith("https://"):
                return item.strip()
    elif isinstance(parsed, dict):
        val = parsed.get("signed_url") or parsed.get("signedUrl")
        if isinstance(val, str) and val.strip():
            return val.strip()

    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("https://"):
            return stripped
        match = re.search(r"signed_url\s*:\s*(https://\S+)", stripped, re.IGNORECASE)
        if match:
            return match.group(1).strip().strip("\"'")
    return None


class GcpGcsPullSource:
    """GCP GCS read-only source authenticated via SA impersonation or active ADC (gcloud CLI)."""

    def __init__(
        self,
        *,
        source_uri: str,
        runtime: Any,
        impersonate_service_account: Optional[str] = None,
        project: Optional[str] = None,
    ) -> None:
        self._bucket, self._prefix = _parse_gs_uri(source_uri)
        self._runtime = runtime
        self._impersonate_sa = (
            impersonate_service_account.strip() if impersonate_service_account else None
        )
        self._project = project.strip() if project else None
        self._secrets: List[str] = []

    @property
    def cloud(self) -> str:
        return "gcp"

    @property
    def redacted_source_uri(self) -> str:
        if self._prefix:
            return f"gs://{self._bucket}/{self._prefix}"
        return f"gs://{self._bucket}"

    @property
    def secrets_to_redact(self) -> Tuple[str, ...]:
        return tuple(self._secrets)

    def _gs_object_uri(self, rel_path: str) -> str:
        clean_rel = rel_path.lstrip("/")
        if self._prefix:
            return f"gs://{self._bucket}/{self._prefix}/{clean_rel}"
        return f"gs://{self._bucket}/{clean_rel}"

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        obj_uri = self._gs_object_uri(rel_path)
        cmd: List[str] = [
            "gcloud",
            "storage",
            "objects",
            "describe",
            obj_uri,
            "--format=json",
        ]
        if self._impersonate_sa:
            cmd.append(f"--impersonate-service-account={self._impersonate_sa}")
        if self._project:
            cmd.append(f"--project={self._project}")
        res = self._runtime.run_cmd(cmd, timeout=60.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            raise PullTransferError(
                f"Failed to stat {obj_uri} via gcloud storage objects describe "
                f"(exit {res.returncode}): {err}"
            )
        try:
            parsed = json.loads(res.stdout)
        except json.JSONDecodeError as exc:
            raise PullTransferError(
                f"gcloud storage objects describe returned invalid JSON for {obj_uri}."
            ) from exc
        if isinstance(parsed, list) and len(parsed) == 1 and isinstance(parsed[0], dict):
            data = parsed[0]
        elif isinstance(parsed, dict):
            data = parsed
        else:
            raise PullTransferError(
                f"gcloud storage objects describe returned unexpected JSON shape for {obj_uri}."
            )
        raw_size = data.get("size")
        if raw_size is None or isinstance(raw_size, bool):
            raise PullTransferError(
                f"gcloud storage objects describe response missing size for {obj_uri}."
            )
        try:
            size = int(str(raw_size).strip())
        except ValueError as exc:
            raise PullTransferError(
                f"gcloud storage objects describe returned invalid size {raw_size!r} for {obj_uri}."
            ) from exc
        if size < 0:
            raise PullTransferError(
                f"gcloud storage objects describe returned negative size {size} for {obj_uri}."
            )
        md5_raw = data.get("md5_hash") or data.get("md5Hash")
        content_md5 = (
            str(md5_raw).strip() if isinstance(md5_raw, str) and md5_raw.strip() else None
        )
        crc_raw = data.get("crc32c_hash") or data.get("crc32cHash") or data.get("crc32c")
        crc32c = (
            str(crc_raw).strip() if isinstance(crc_raw, str) and crc_raw.strip() else None
        )
        etag_raw = data.get("etag")
        etag = (
            str(etag_raw).strip().strip('"')
            if isinstance(etag_raw, str) and etag_raw.strip()
            else None
        )
        return SourceObjectMeta(
            size=size,
            content_md5=content_md5,
            etag=etag,
            crc32c=crc32c,
        )

    def supports_server_side_signing(self) -> Tuple[bool, Optional[str]]:
        if not self._impersonate_sa:
            return (
                False,
                "GCP keyless signed URLs require --gcp-impersonate-service-account "
                "(no static JSON keys are used).",
            )
        return True, None

    def get_signed_source_url(self, rel_path: str) -> Tuple[Optional[str], Optional[str]]:
        if not self._impersonate_sa:
            return (
                None,
                "GCP keyless signed URLs require --gcp-impersonate-service-account.",
            )
        obj_uri = self._gs_object_uri(rel_path)
        cmd: List[str] = [
            "gcloud",
            "storage",
            "sign-url",
            obj_uri,
            f"--impersonate-service-account={self._impersonate_sa}",
            "--duration=1h",
            "--http-verb=GET",
            "--format=json",
        ]
        if self._project:
            cmd.append(f"--project={self._project}")
        res = self._runtime.run_cmd(cmd, timeout=60.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            return None, f"gcloud storage sign-url failed for {obj_uri} (exit {res.returncode}): {err}"
        signed_url = _parse_gcloud_signed_url_output(res.stdout)
        if not signed_url:
            return None, f"gcloud storage sign-url returned no signed URL for {obj_uri}."
        parsed = urlsplit(signed_url)
        if parsed.scheme.lower() != "https" or not parsed.netloc:
            return None, f"gcloud storage sign-url did not return a valid HTTPS URL for {obj_uri}."
        for secret in _extract_signed_url_secrets(signed_url):
            if secret not in self._secrets:
                self._secrets.append(secret)
        return signed_url, None

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_bytes: Optional[int] = None
    ) -> Iterator[bytes]:
        if expected_bytes is not None and expected_bytes == 0:
            return
        obj_uri = self._gs_object_uri(rel_path)
        cmd: List[str] = ["gcloud", "storage", "cat"]
        if self._impersonate_sa:
            cmd.append(f"--impersonate-service-account={self._impersonate_sa}")
        if self._project:
            cmd.append(f"--project={self._project}")
        cmd.append(obj_uri)
        stream = runtime_stream_cmd(
            self._runtime,
            cmd,
            chunk_size=chunk_size,
            timeout=900.0,
        )
        yield from _rechunk_cmd_stream(
            stream,
            chunk_size=chunk_size,
            label=obj_uri,
            secrets=self._secrets,
        )

    def download_to_file(
        self, rel_path: str, dest_path: Path, *, expected_bytes: Optional[int] = None
    ) -> None:
        obj_uri = self._gs_object_uri(rel_path)
        cmd: List[str] = ["gcloud", "storage", "cp"]
        if self._impersonate_sa:
            cmd.append(f"--impersonate-service-account={self._impersonate_sa}")
        if self._project:
            cmd.append(f"--project={self._project}")
        cmd.extend([obj_uri, str(dest_path)])
        res = self._runtime.run_cmd(cmd, timeout=900.0)
        if res.returncode != 0:
            err = sanitize_text(res.stderr or res.stdout, self._secrets)
            raise PullTransferError(
                f"Failed to download {obj_uri} via gcloud CLI (exit {res.returncode}): {err}"
            )
        if not dest_path.is_file():
            raise PullTransferError(
                f"gcloud CLI reported success downloading {obj_uri}, but local file was not created."
            )

    def read_bytes(self, rel_path: str) -> bytes:
        if callable(getattr(self._runtime, "stream_cmd", None)):
            return b"".join(self.iter_chunks(rel_path, 4 * 1024 * 1024))
        with tempfile.TemporaryDirectory(prefix="ico_pull_gcp_") as tmpdir:
            tmp_file = Path(tmpdir) / "object.bin"
            self.download_to_file(rel_path, tmp_file)
            return tmp_file.read_bytes()


_AZURE_BLOB_API_VERSION = "2020-10-02"
_RETRYABLE_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_MAX_HTTP_ATTEMPTS = 4
_AZURE_RANGE_CHUNK_BYTES = 16 * 1024 * 1024  # 16 MiB bounded RAM chunks for large blobs


def _extract_sas_secrets(sas_query: str) -> List[str]:
    secrets: List[str] = []
    if sas_query:
        secrets.append(sas_query)
    parsed_q = parse_qs(sas_query, keep_blank_values=False)
    for key, values in parsed_q.items():
        if key.lower() == "sig":
            for val in values:
                if val:
                    secrets.append(val)
    return secrets


def _resolve_azure_sas_raw(
    *,
    source_sas_file: Optional[str],
    source_sas_env: str,
    runtime: Any,
) -> str:
    if source_sas_file is not None:
        if source_sas_file == "-":
            raw = runtime_read_stdin(runtime).strip()
            if not raw:
                raise BridgeUsageError("Azure --source-sas-file '-' received empty stdin.")
            return raw
        sas_path = Path(source_sas_file)
        if not sas_path.is_file():
            raise BridgeUsageError(f"Azure --source-sas-file not found: {sas_path}")
        try:
            raw = sas_path.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise BridgeUsageError(f"Unable to read Azure --source-sas-file {sas_path}: {exc}") from exc
        if not raw:
            raise BridgeUsageError(f"Azure --source-sas-file is empty: {sas_path}")
        return raw

    env_val = runtime_getenv(runtime, source_sas_env)
    if env_val and env_val.strip():
        return env_val.strip()

    raise BridgeUsageError(
        "Azure Blob pull requires read-only SAS credentials via --source-sas-file <path|-> "
        f"or environment variable {source_sas_env!r} (never pass '?sig=' on CLI arguments)."
    )


class AzureBlobSasPullSource:
    """Azure Blob read-only SAS source over Python stdlib HTTPS (zero extra pip deps)."""

    def __init__(
        self,
        *,
        source_uri: Optional[str],
        source_sas_file: Optional[str],
        source_sas_env: str,
        runtime: Any,
    ) -> None:
        raw_sas = _resolve_azure_sas_raw(
            source_sas_file=source_sas_file,
            source_sas_env=source_sas_env,
            runtime=runtime,
        )
        self._runtime = runtime

        if "://" in raw_sas:
            parsed = urlsplit(raw_sas)
            if parsed.scheme.lower() != "https" or not parsed.netloc:
                raise BridgeUsageError(
                    "Azure Blob pull SAS URL must use HTTPS (https://<account>.blob.core.windows.net/...)."
                )
            sas_query = parsed.query.strip()
            if not sas_query or not _AZURE_SAS_SIG_RE.search("?" + sas_query):
                raise BridgeUsageError(
                    "Azure Blob pull SAS URL is missing a valid query signature ('sig=')."
                )
            sas_base = redact_url(raw_sas).rstrip("/")
            if source_uri and source_uri.strip():
                src_parsed = urlsplit(source_uri.strip())
                if src_parsed.scheme.lower() != "https" or not src_parsed.netloc:
                    raise BridgeUsageError(
                        f"Azure Blob --source must be an HTTPS URL: {redact_url(source_uri)!r}"
                    )
                src_base = redact_url(source_uri).rstrip("/")
                if src_base != sas_base and not src_base.startswith(sas_base + "/"):
                    raise BridgeUsageError(
                        f"Azure --source {src_base!r} does not match SAS scope {sas_base!r}."
                    )
                self._base_url = src_base
            else:
                self._base_url = sas_base
            self._sas_query = sas_query
        else:
            if not source_uri or not source_uri.strip():
                raise BridgeUsageError(
                    "Azure SAS token provided without full URL requires --source https://<account>.blob.core.windows.net/<container>/<prefix>."
                )
            src_parsed = urlsplit(source_uri.strip())
            if src_parsed.scheme.lower() != "https" or not src_parsed.netloc:
                raise BridgeUsageError(
                    f"Azure Blob --source must be an HTTPS URL: {redact_url(source_uri)!r}"
                )
            sas_query = raw_sas.lstrip("?").strip()
            if not sas_query or not _AZURE_SAS_SIG_RE.search("?" + sas_query):
                raise BridgeUsageError(
                    "Azure Blob pull SAS token is missing a valid query signature ('sig=')."
                )
            self._base_url = redact_url(source_uri).rstrip("/")
            self._sas_query = sas_query

        self._secrets: List[str] = _extract_sas_secrets(self._sas_query)

    @property
    def cloud(self) -> str:
        return "azure"

    @property
    def redacted_source_uri(self) -> str:
        return self._base_url

    @property
    def secrets_to_redact(self) -> Tuple[str, ...]:
        return tuple(self._secrets)

    def _object_url(self, rel_path: str) -> str:
        encoded = "/".join(quote(seg, safe="-_.~") for seg in rel_path.lstrip("/").split("/"))
        return f"{self._base_url}/{encoded}?{self._sas_query}"

    def _http_request_with_retry(
        self,
        method: str,
        url: str,
        *,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        redacted = redact_url(url)
        headers: Dict[str, str] = {"x-ms-version": _AZURE_BLOB_API_VERSION}
        if extra_headers:
            headers.update(extra_headers)

        last_err = ""
        for attempt in range(1, _MAX_HTTP_ATTEMPTS + 1):
            try:
                resp = self._runtime.http_request(method, url, headers=headers, timeout=120.0)
            except Exception as exc:
                last_err = sanitize_text(str(exc), self._secrets)
                if attempt < _MAX_HTTP_ATTEMPTS:
                    runtime_sleep(self._runtime, float(2 ** (attempt - 1)))
                    continue
                raise PullTransferError(
                    f"HTTPS {method} request failed for {redacted}: {last_err}"
                ) from exc

            status = int(getattr(resp, "status", 0))
            body = getattr(resp, "body", b"") or b""
            if 200 <= status < 300:
                return resp

            snippet = sanitize_text(
                body[:512].decode("utf-8", errors="replace"),
                self._secrets,
            )
            last_err = f"HTTP {status} for {redacted}: {snippet}"
            if status in _RETRYABLE_HTTP_STATUSES and attempt < _MAX_HTTP_ATTEMPTS:
                runtime_sleep(self._runtime, float(2 ** (attempt - 1)))
                continue
            raise PullTransferError(f"Azure Blob {method} failed: {last_err}")

        raise PullTransferError(f"Azure Blob {method} failed after retries: {last_err}")

    def _http_get_with_retry(
        self,
        url: str,
        *,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> bytes:
        resp = self._http_request_with_retry("GET", url, extra_headers=extra_headers)
        body = getattr(resp, "body", b"") or b""
        return bytes(body)

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        url = self._object_url(rel_path)
        redacted = redact_url(url)
        resp = self._http_request_with_retry("HEAD", url)
        headers = getattr(resp, "headers", None) or {}
        cl_raw = header_ci(headers, "content-length")
        if cl_raw is None:
            raise PullTransferError(
                f"Source Azure Blob HEAD response missing Content-Length for {redacted}."
            )
        try:
            size = int(cl_raw.strip())
        except ValueError as exc:
            raise PullTransferError(
                f"Source Azure Blob HEAD response invalid Content-Length {cl_raw!r} for {redacted}."
            ) from exc
        if size < 0:
            raise PullTransferError(
                f"Source Azure Blob HEAD response negative Content-Length {size} for {redacted}."
            )
        md5_val = header_ci(headers, "content-md5")
        etag_val = header_ci(headers, "etag")
        return SourceObjectMeta(
            size=size,
            content_md5=(md5_val.strip() if md5_val and md5_val.strip() else None),
            etag=(etag_val.strip().strip('"') if etag_val and etag_val.strip() else None),
        )

    def read_bytes(self, rel_path: str) -> bytes:
        return self._http_get_with_retry(self._object_url(rel_path))

    def supports_server_side_signing(self) -> Tuple[bool, Optional[str]]:
        return True, None

    def get_signed_source_url(self, rel_path: str) -> Tuple[Optional[str], Optional[str]]:
        return self._object_url(rel_path), None

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_bytes: Optional[int] = None
    ) -> Iterator[bytes]:
        effective_chunk = max(1, int(chunk_size))
        url = self._object_url(rel_path)
        if expected_bytes is not None and expected_bytes == 0:
            return
        if expected_bytes is not None and expected_bytes > effective_chunk:
            offset = 0
            while offset < expected_bytes:
                end = min(offset + effective_chunk - 1, expected_bytes - 1)
                chunk = self._http_get_with_retry(
                    url, extra_headers={"Range": f"bytes={offset}-{end}"}
                )
                if not chunk:
                    break
                yield chunk
                offset += len(chunk)
            return

        data = self._http_get_with_retry(url)
        for offset in range(0, len(data), effective_chunk):
            yield data[offset : offset + effective_chunk]

    def download_to_file(
        self, rel_path: str, dest_path: Path, *, expected_bytes: Optional[int] = None
    ) -> None:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        url = self._object_url(rel_path)
        if expected_bytes is not None and expected_bytes > _AZURE_RANGE_CHUNK_BYTES:
            with dest_path.open("wb") as fh:
                offset = 0
                while offset < expected_bytes:
                    end = min(offset + _AZURE_RANGE_CHUNK_BYTES - 1, expected_bytes - 1)
                    chunk = self._http_get_with_retry(
                        url, extra_headers={"Range": f"bytes={offset}-{end}"}
                    )
                    fh.write(chunk)
                    if not chunk:
                        break
                    offset += len(chunk)
            return

        data = self._http_get_with_retry(url)
        dest_path.write_bytes(data)
