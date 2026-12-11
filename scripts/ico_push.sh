#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
#
# ico_push.sh — ico-tools v2 Customer-Initiated Push Transfer Tool
#
# Zero-pip, single-file transfer utility safe for AWS CloudShell, Azure Cloud Shell,
# GCP Cloud Shell, and local workstations.
#
# Runtime requirements: bash, stdlib python3 (3.9+).

set -euo pipefail

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required." >&2
  exit 1
fi

# Pass script arguments into embedded stdlib Python via fd 3 so stdin (fd 0)
# remains attached to the TTY (or piped stdin for --target-sas-file -).
exec python3 /dev/fd/3 "$@" 3<<'PYEOF'
# --- BEGIN EMBEDDED PYTHON ---
import argparse
import base64
import datetime as dt
import email.utils
import getpass
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple

TOOL_NAME = "ico_push.sh"
TOOL_VERSION = "2.0.0"
MANIFEST_SCHEMA_VERSION = "2.0"
RECEIPT_SCHEMA_VERSION = "1.0"
AZURE_API_VERSION = "2020-10-02"
TARGET_SAS_ENV_VAR = "ICO_TARGET_SAS_URL"
SOURCE_SAS_ENV_VAR = "ICO_SOURCE_SAS_URL"

DEFAULT_BLOCK_SIZE_MB = 8
MAX_STREAM_BLOCK_SIZE_MB = 100
DEFAULT_COPY_BLOCK_SIZE_MB = 100
MAX_COPY_BLOCK_SIZE_MB = 4000
DEFAULT_SOURCE_URL_EXPIRY_MINUTES = 60
MIN_SOURCE_URL_EXPIRY_MINUTES = 5
MAX_SOURCE_URL_EXPIRY_MINUTES = 720
CLOUD_SHELL_STREAM_WARN_BYTES = 5 * 1024 * 1024 * 1024  # 5 GiB
DEFAULT_MAX_RETRIES = 4

VALID_HYPERSCALERS = frozenset({"azure", "gcp", "aws"})
VALID_MANIFEST_STATUSES = frozenset({"complete", "partial", "blocked", "dry_run"})
VALID_MODES = frozenset({"storage", "direct"})
VALID_DATASET_KINDS = frozenset({"usage", "commitments", "pricing", "invoicing"})
VALID_BILLING_BASES = frozenset({"actual", "amortized", "invoice", "catalog", "directional"})
VALID_FORMATS = frozenset({"parquet", "csv", "jsonl"})
VALID_COMPRESSIONS = frozenset({"snappy", "gzip", "none"})
VALID_DATASET_STATUSES = frozenset(
    {"complete", "partial", "empty", "no_data", "skipped", "failed"}
)
VALID_CHECKSUM_ALGORITHMS = frozenset(
    {"content_md5", "crc32c", "sha256_full_object", "sha256_composite", "etag", "sha256"}
)
SCHEMA_PROFILES_BY_HYPERSCALER: Dict[str, Tuple[str, ...]] = {
    "azure": (
        "azure.export.actual_cost.2021_10_01",
        "azure.export.amortized_cost.2021_10_01",
        "azure.direct.actual_cost.v2",
        "azure.direct.amortized_cost.v2",
        "azure.export.reservation_transactions.2023_05_01",
        "azure.export.price_sheet.2023_05_01",
        "azure.commitment.inventory.v2",
        "azure.commitment.utilization.v2",
    ),
    "gcp": (
        "gcp.billing.detailed.v2",
        "gcp.billing.standard.v2",
        "gcp.cud.analysis.v2",
        "gcp.cud.subscriptions.v2",
        "gcp.pricing.export.v2",
        "gcp.compute.commitments.v2",
    ),
    "aws": (
        "aws.cur2.v1",
        "aws.cur_legacy.v1",
        "aws.commitment.inventory.v2",
        "aws.invoicing.summaries.v2",
        "aws.ce.monthly_fallback.v2",
        "aws.ce.commitments_13m.v2",
    ),
}
SCHEMA_PROFILES = frozenset(
    profile for profiles in SCHEMA_PROFILES_BY_HYPERSCALER.values() for profile in profiles
)

_YYYY_MM_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_RAW_SIG_ARG_RE = re.compile(
    r"[?&](?:sig|x-amz-signature|x-goog-signature)=", re.IGNORECASE
)
_URL_WITH_QUERY_RE = re.compile(r"(https?://[^\s\"'<>?#]+)\?[^\s\"'<>#]+", re.IGNORECASE)
_SIG_PARAM_RE = re.compile(
    r"([?&](?:sig|x-amz-signature|x-amz-security-token|x-amz-credential|x-goog-signature)=)[^&\s\"'<>#]+",
    re.IGNORECASE,
)


class _CliExit(Exception):
    def __init__(self, code: int, message: Optional[str] = None) -> None:
        super().__init__(message or str(code))
        self.code = int(code)
        self.message = message


class _ServerSideCopyError(Exception):
    """Raised when server-side URL copy is blocked or unsupported by the source."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class CmdResult:
    def __init__(self, returncode: int = 0, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class _SubprocessCmdStream:
    """Streaming binary stdout wrapper over subprocess.Popen."""

    def __init__(
        self,
        cmd: Sequence[str],
        *,
        chunk_size: int = 4 * 1024 * 1024,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> None:
        self._chunk_size = int(chunk_size)
        self._timeout = timeout
        self._proc: Optional[subprocess.Popen] = None
        self.returncode: Optional[int] = None
        self.stderr: str = ""
        self._closed = False
        try:
            self._proc = subprocess.Popen(
                list(cmd),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=dict(env) if env is not None else None,
                cwd=cwd,
            )
        except FileNotFoundError:
            self._closed = True
            self.returncode = 127
            self.stderr = f"Command not found: {cmd[0]}"

    def __iter__(self) -> "_SubprocessCmdStream":
        return self

    def __next__(self) -> bytes:
        if self._closed or self._proc is None or self._proc.stdout is None:
            raise StopIteration
        chunk = self._proc.stdout.read(self._chunk_size)
        if not chunk:
            self.close()
            raise StopIteration
        return chunk

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._proc is not None:
            try:
                if self._proc.stdout is not None:
                    self._proc.stdout.close()
                if self._proc.stderr is not None:
                    self.stderr = self._proc.stderr.read().decode("utf-8", errors="replace")
                    self._proc.stderr.close()
                self.returncode = self._proc.wait(timeout=self._timeout)
            except Exception:
                self._proc.kill()
                self.returncode = self._proc.wait()

    def __enter__(self) -> "_SubprocessCmdStream":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class HttpResponse:
    def __init__(
        self,
        status: int = 200,
        body: bytes = b"",
        headers: Optional[Mapping[str, str]] = None,
    ) -> None:
        self.status = status
        self.body = body
        self.headers: Dict[str, str] = dict(headers) if headers else {}

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


class RealRuntime:
    """Thin production adapter wrapping subprocess, urllib, clock, TTY/getpass, stdin, and env."""

    def __init__(self) -> None:
        self.env: Dict[str, str] = dict(os.environ)

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        try:
            proc = subprocess.run(
                list(cmd),
                input=input,
                env=dict(env) if env is not None else None,
                cwd=cwd,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            return CmdResult(proc.returncode, proc.stdout, proc.stderr)
        except FileNotFoundError:
            return CmdResult(127, "", f"Command not found: {cmd[0]}")

    def stream_cmd(
        self,
        cmd: Sequence[str],
        *,
        chunk_size: int = 4 * 1024 * 1024,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> _SubprocessCmdStream:
        return _SubprocessCmdStream(
            cmd, chunk_size=chunk_size, env=env, cwd=cwd, timeout=timeout
        )

    def http_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> HttpResponse:
        req = urllib.request.Request(
            url,
            data=body,
            headers=dict(headers) if headers else {},
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or 120) as resp:
                resp_headers = dict(resp.headers.items()) if resp.headers else {}
                return HttpResponse(resp.status, resp.read(), resp_headers)
        except urllib.error.HTTPError as exc:
            err_headers = dict(exc.headers.items()) if exc.headers else {}
            err_body = exc.read() if hasattr(exc, "read") else b""
            return HttpResponse(exc.code, err_body, err_headers)
        except urllib.error.URLError as exc:
            return HttpResponse(0, str(exc.reason).encode("utf-8"), {})

    def now(self) -> float:
        return time.time()

    def utc_now(self) -> dt.datetime:
        return dt.datetime.now(tz=dt.timezone.utc)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def is_tty(self) -> bool:
        try:
            return bool(sys.stdin.isatty())
        except Exception:
            return False

    def prompt(self, message: str = "") -> str:
        return input(message)

    def prompt_secret(self, message: str = "") -> str:
        return getpass.getpass(message)

    def read_stdin(self) -> str:
        return sys.stdin.read()

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return self.env.get(key, default)

    def disk_free(self, path: str) -> int:
        return int(shutil.disk_usage(path).free)


# ---------------------------------------------------------------------------
# Credential redaction & target SAS handling
# ---------------------------------------------------------------------------


def redact_url(url: str) -> str:
    """Strip query parameters, fragments, and userinfo from a URL."""
    parts = urllib.parse.urlsplit(url)
    if not parts.scheme or not parts.netloc:
        return _SIG_PARAM_RE.sub(r"\1<REDACTED>", url.split("?", 1)[0])
    host_port = parts.netloc.rsplit("@", 1)[-1]
    return urllib.parse.urlunsplit((parts.scheme, host_port, parts.path, "", ""))


def redact_text(text: str, secrets: Sequence[str] = ()) -> str:
    """Remove any known secrets and URL query strings/signatures from free text."""
    result = text
    for secret in secrets:
        if secret:
            result = result.replace(secret, "<REDACTED>")
    result = _URL_WITH_QUERY_RE.sub(r"\1", result)
    result = _SIG_PARAM_RE.sub(r"\1<REDACTED>", result)
    return result


class _Logger:
    def __init__(self) -> None:
        self._secrets: List[str] = []

    def register_secret(self, secret: str) -> None:
        if secret and secret not in self._secrets:
            self._secrets.append(secret)

    def sanitize(self, text: str) -> str:
        return redact_text(text, self._secrets)

    def info(self, msg: str) -> None:
        print(self.sanitize(msg), flush=True)

    def error(self, msg: str) -> None:
        print(self.sanitize(msg), file=sys.stderr, flush=True)


class TargetSas:
    """Parsed, validated ADLS Gen2 target SAS URL keeping raw query string intact."""

    def __init__(self, base_url: str, raw_query: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.raw_query = raw_query

    @classmethod
    def parse(cls, raw_url: str, logger: _Logger) -> "TargetSas":
        cleaned = raw_url.strip()
        if cleaned:
            logger.register_secret(cleaned)
        parts = urllib.parse.urlsplit(cleaned)
        if parts.query:
            logger.register_secret(parts.query)
            for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True):
                if k.lower() == "sig" and v:
                    logger.register_secret(v)
        if parts.scheme.lower() != "https":
            raise _CliExit(
                2,
                "ERROR: Target SAS URL must use https:// (HTTPS-only contract).",
            )
        if not parts.netloc or not parts.path or parts.path == "/":
            raise _CliExit(
                2,
                "ERROR: Target SAS URL must include storage account host and container/directory path.",
            )
        qs = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
        sig_values = [v for k, vals in qs.items() if k.lower() == "sig" for v in vals if v]
        if not sig_values:
            raise _CliExit(
                2,
                "ERROR: Target SAS URL is missing a valid SAS signature query parameter.",
            )
        base_url = redact_url(cleaned).rstrip("/")
        return cls(base_url=base_url, raw_query=parts.query)

    def run_base_url(self, hyperscaler: str, run_id: str) -> str:
        hs_seg = urllib.parse.quote(hyperscaler, safe="")
        run_seg = urllib.parse.quote(run_id, safe="")
        return f"{self.base_url}/{hs_seg}/{run_seg}"

    def blob_base_url(self, hyperscaler: str, run_id: str, rel_path: str) -> str:
        rel_seg = urllib.parse.quote(rel_path.lstrip("/"), safe="/")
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
                f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
                for k, v in extra_params
            )
            return f"{base}?{extra_str}&{self.raw_query}"
        return f"{base}?{self.raw_query}"


def _register_url_secrets(raw_url_or_query: str, logger: _Logger) -> None:
    """Register full signed URL/query and sensitive query parameter values for redaction."""
    cleaned = raw_url_or_query.strip()
    if not cleaned:
        return
    logger.register_secret(cleaned)
    query = ""
    if "://" in cleaned:
        parts = urllib.parse.urlsplit(cleaned)
        query = parts.query
    else:
        query = cleaned.lstrip("?")
    if query:
        logger.register_secret(query)
        sensitive_keys = {
            "sig",
            "x-amz-signature",
            "x-amz-security-token",
            "x-amz-credential",
            "x-goog-signature",
        }
        for k, v in urllib.parse.parse_qsl(query, keep_blank_values=True):
            if k.lower() in sensitive_keys and v:
                logger.register_secret(v)


def _check_argv_for_raw_sig(argv: Sequence[str]) -> None:
    for arg in argv:
        if _RAW_SIG_ARG_RE.search(arg):
            raise _CliExit(
                2,
                "ERROR: Refusing raw signed/SAS URL containing a signature (?sig= or presigned signature) "
                "on the command line (leaks credentials to shell history and process listings). "
                f"Provide SAS URLs via --target-sas-file/--source-sas-file <path|->, "
                f"{TARGET_SAS_ENV_VAR}/{SOURCE_SAS_ENV_VAR}, or an interactive hidden TTY prompt.",
            )


def _resolve_target_sas(args: argparse.Namespace, rt: Any, logger: _Logger) -> TargetSas:
    raw: Optional[str] = None
    if args.target_sas_file is not None:
        if args.target_sas_file == "-":
            raw = rt.read_stdin()
        else:
            sas_path = Path(args.target_sas_file)
            if not sas_path.is_file():
                raise _CliExit(2, f"ERROR: Target SAS file not found: {sas_path}")
            try:
                raw = sas_path.read_text(encoding="utf-8")
            except OSError as exc:
                raise _CliExit(2, f"ERROR: Failed to read target SAS file {sas_path}: {exc}")
    else:
        env_val = rt.getenv(TARGET_SAS_ENV_VAR)
        if env_val and env_val.strip():
            raw = env_val
        elif rt.is_tty() and not args.non_interactive:
            try:
                raw = rt.prompt_secret("Target ADLS Gen2 SAS URL (input hidden): ")
            except EOFError:
                raw = None

    if not raw or not raw.strip():
        raise _CliExit(
            2,
            f"ERROR: Target ADLS Gen2 SAS URL is required. Provide via --target-sas-file <path|->, "
            f"{TARGET_SAS_ENV_VAR} environment variable, or an interactive TTY prompt.",
        )
    return TargetSas.parse(raw, logger)


# ---------------------------------------------------------------------------
# Manifest v2 validation, path confinement & policy gates
# ---------------------------------------------------------------------------


def _is_non_bool_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_safe_rel_posix_path(raw: Any, label: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise _CliExit(2, f"ERROR: {label} must be a non-empty relative POSIX path.")
    if "\\" in raw or PurePosixPath(raw).is_absolute() or Path(raw).is_absolute():
        raise _CliExit(2, f"ERROR: {label} must be a relative POSIX path (got {raw!r}).")
    segments = raw.split("/")
    if ".." in segments or "." in segments or any(seg == "" for seg in segments):
        raise _CliExit(
            2,
            f"ERROR: {label} contains invalid or traversal path segment (got {raw!r}).",
        )
    return raw


def _validate_dataset_file_path(raw: Any, dataset_name: str, label: str) -> str:
    rel = _validate_safe_rel_posix_path(raw, label)
    expected_prefix = f"datasets/{dataset_name}/"
    if not rel.startswith(expected_prefix) or not rel[len(expected_prefix) :].strip("/"):
        raise _CliExit(
            2,
            f"ERROR: {label} must start with {expected_prefix!r} and name a file within it (got {rel!r}).",
        )
    return rel


def _validate_run_id(raw: Any) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise _CliExit(2, "ERROR: manifest.tool.run_id must be a non-empty string.")
    if "/" in raw or "\\" in raw or ".." in raw or raw in (".", ".."):
        raise _CliExit(
            2,
            f"ERROR: manifest.tool.run_id contains unsafe path characters: {raw!r}",
        )
    return raw


def parse_and_validate_manifest(manifest_bytes: bytes) -> Dict[str, Any]:
    """Parse manifest.json bytes and enforce v2 schema and path safety invariants."""
    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _CliExit(2, f"ERROR: Invalid JSON in manifest.json: {exc}")

    if not isinstance(manifest, dict):
        raise _CliExit(2, "ERROR: manifest.json root must be a JSON object.")

    schema_version = manifest.get("schema_version")
    if schema_version != MANIFEST_SCHEMA_VERSION:
        raise _CliExit(
            2,
            f"ERROR: Unsupported manifest schema_version {schema_version!r}; expected {MANIFEST_SCHEMA_VERSION!r}.",
        )

    status = manifest.get("status")
    if status not in VALID_MANIFEST_STATUSES:
        raise _CliExit(
            2,
            f"ERROR: Invalid manifest status {status!r}; expected one of {sorted(VALID_MANIFEST_STATUSES)}.",
        )

    hyperscaler = manifest.get("hyperscaler")
    if not isinstance(hyperscaler, str) or hyperscaler not in VALID_HYPERSCALERS:
        raise _CliExit(
            2,
            f"ERROR: Unsupported manifest hyperscaler {hyperscaler!r}; expected one of {sorted(VALID_HYPERSCALERS)}.",
        )

    tool = manifest.get("tool")
    if not isinstance(tool, dict):
        raise _CliExit(2, "ERROR: manifest.tool must be an object.")
    run_id = _validate_run_id(tool.get("run_id"))
    mode = tool.get("mode")
    if mode not in VALID_MODES:
        raise _CliExit(2, f"ERROR: manifest.tool.mode must be one of {sorted(VALID_MODES)} (got {mode!r}).")
    if not isinstance(tool.get("dry_run"), bool):
        raise _CliExit(2, "ERROR: manifest.tool.dry_run must be a boolean.")

    scope = manifest.get("scope")
    if not isinstance(scope, dict):
        raise _CliExit(2, "ERROR: manifest.scope must be an object.")
    is_cp = scope.get("is_channel_partner")
    pricing_valid = scope.get("commercial_pricing_valid")
    if not isinstance(is_cp, bool) or not isinstance(pricing_valid, bool):
        raise _CliExit(
            2,
            "ERROR: manifest.scope.is_channel_partner and commercial_pricing_valid must be booleans.",
        )
    if is_cp is True and pricing_valid is not False:
        raise _CliExit(
            2,
            "ERROR: manifest.scope.commercial_pricing_valid must be false when is_channel_partner is true.",
        )

    datasets = manifest.get("datasets")
    if not isinstance(datasets, list):
        raise _CliExit(2, "ERROR: manifest.datasets must be a list.")

    allowed_profiles = set(SCHEMA_PROFILES_BY_HYPERSCALER[hyperscaler])
    seen_dataset_paths: set = set()
    dataset_entries: List[Dict[str, Any]] = []

    for idx, ds in enumerate(datasets):
        if not isinstance(ds, dict):
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] must be an object.")
        ds_name = ds.get("name")
        if not isinstance(ds_name, str) or not ds_name.strip() or "/" in ds_name or "\\" in ds_name or ".." in ds_name:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}].name is invalid: {ds_name!r}")
        profile = ds.get("schema_profile")
        if not isinstance(profile, str) or profile not in SCHEMA_PROFILES:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] unrecognized schema_profile {profile!r}.")
        if profile not in allowed_profiles:
            raise _CliExit(
                2,
                f"ERROR: manifest.datasets[{idx}] schema_profile {profile!r} does not belong to {hyperscaler!r}.",
            )
        if ds.get("kind") not in VALID_DATASET_KINDS:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] invalid kind {ds.get('kind')!r}.")
        basis = ds.get("billing_basis")
        if basis is not None and basis not in VALID_BILLING_BASES:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] invalid billing_basis {basis!r}.")
        if ds.get("format") not in VALID_FORMATS:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] invalid format {ds.get('format')!r}.")
        if ds.get("compression") not in VALID_COMPRESSIONS:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] invalid compression {ds.get('compression')!r}.")
        if ds.get("status") not in VALID_DATASET_STATUSES:
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}] invalid status {ds.get('status')!r}.")

        files = ds.get("files")
        if not isinstance(files, list):
            raise _CliExit(2, f"ERROR: manifest.datasets[{idx}].files must be a list.")
        file_count = ds.get("file_count")
        if file_count is not None and (not _is_non_bool_int(file_count) or file_count != len(files)):
            raise _CliExit(
                2,
                f"ERROR: manifest.datasets[{idx}].file_count ({file_count}) does not match len(files) ({len(files)}).",
            )

        for f_idx, fobj in enumerate(files):
            flabel = f"manifest.datasets[{idx}].files[{f_idx}]"
            if not isinstance(fobj, dict):
                raise _CliExit(2, f"ERROR: {flabel} must be an object.")
            rel_path = _validate_dataset_file_path(fobj.get("path"), ds_name, f"{flabel}.path")
            if rel_path in seen_dataset_paths:
                raise _CliExit(2, f"ERROR: Duplicate dataset file path in manifest: {rel_path!r}")
            seen_dataset_paths.add(rel_path)

            period = fobj.get("period")
            if not isinstance(period, str) or not _YYYY_MM_RE.match(period):
                raise _CliExit(2, f"ERROR: {flabel}.period must be YYYY-MM (got {period!r}).")

            fbytes = fobj.get("bytes")
            if not _is_non_bool_int(fbytes) or fbytes < 0:
                raise _CliExit(2, f"ERROR: {flabel}.bytes must be a non-negative integer (got {fbytes!r}).")

            checksum = fobj.get("checksum")
            if not isinstance(checksum, dict):
                raise _CliExit(2, f"ERROR: {flabel}.checksum must be an object.")
            algo = checksum.get("algorithm")
            cval = checksum.get("value")
            if algo not in VALID_CHECKSUM_ALGORITHMS:
                raise _CliExit(2, f"ERROR: {flabel}.checksum.algorithm invalid: {algo!r}")
            if not isinstance(cval, str) or not cval.strip():
                raise _CliExit(2, f"ERROR: {flabel}.checksum.value must be a non-empty string.")

            dataset_entries.append(
                {
                    "dataset": ds_name,
                    "path": rel_path,
                    "period": period,
                    "bytes": fbytes,
                    "checksum": {"algorithm": algo, "value": cval.strip()},
                }
            )

    handoff = manifest.get("handoff")
    if not isinstance(handoff, dict):
        raise _CliExit(2, "ERROR: manifest.handoff must be an object.")
    artifacts_raw = handoff.get("artifacts")
    if not isinstance(artifacts_raw, list) or not all(isinstance(a, str) for a in artifacts_raw):
        raise _CliExit(2, "ERROR: manifest.handoff.artifacts must be a list of strings.")

    auxiliary_paths: List[str] = []
    seen_aux: set = set()
    for a_idx, raw_art in enumerate(artifacts_raw):
        art_rel = _validate_safe_rel_posix_path(raw_art, f"manifest.handoff.artifacts[{a_idx}]")
        if art_rel == "transfer_receipt.json":
            raise _CliExit(
                2,
                "ERROR: manifest.handoff.artifacts must not list 'transfer_receipt.json'.",
            )
        if art_rel == "manifest.json":
            continue
        if art_rel not in seen_aux:
            seen_aux.add(art_rel)
            auxiliary_paths.append(art_rel)

    customer_id = manifest.get("customer_id")
    if not isinstance(customer_id, str) or not customer_id.strip():
        customer_id = "customer"

    return {
        "raw": manifest,
        "schema_version": schema_version,
        "status": status,
        "hyperscaler": hyperscaler,
        "run_id": run_id,
        "source_mode": mode,
        "tool_dry_run": bool(tool.get("dry_run")),
        "customer_id": customer_id,
        "is_channel_partner": bool(is_cp),
        "commercial_pricing_valid": bool(pricing_valid),
        "dataset_files": dataset_entries,
        "auxiliary_paths": auxiliary_paths,
    }


def _confirm_gate_tty(prompt_text: str, rt: Any) -> bool:
    try:
        answer = rt.prompt(prompt_text)
    except EOFError:
        return False
    return answer.strip().lower() in ("y", "yes")


def enforce_policy_gates(
    validated: Dict[str, Any],
    args: argparse.Namespace,
    rt: Any,
    logger: _Logger,
) -> Dict[str, bool]:
    """Enforce hard-fail and opt-in policy gates before any network transfer begins."""
    status = validated["status"]
    if status == "blocked":
        raise _CliExit(
            2,
            "ERROR: Refusing to transfer a run with manifest status 'blocked'. "
            "Resolve the blocking condition in the collector and re-extract before transferring.",
        )
    if status == "dry_run" or validated["tool_dry_run"]:
        raise _CliExit(
            2,
            "ERROR: Refusing to transfer a dry-run manifest (status='dry_run' or tool.dry_run=true). "
            "Execute a real extraction run before transferring.",
        )

    acknowledged = {
        "allow_partial": False,
        "allow_channel_partner": False,
    }

    if status == "partial":
        if args.allow_partial:
            acknowledged["allow_partial"] = True
            logger.info("WARNING: Proceeding with manifest status='partial' (--allow-partial).")
        elif rt.is_tty() and not args.non_interactive:
            if _confirm_gate_tty(
                "Manifest status is 'partial' (some periods or datasets are incomplete). "
                "Proceed with transfer? [y/N]: ",
                rt,
            ):
                acknowledged["allow_partial"] = True
            else:
                raise _CliExit(
                    2,
                    "ERROR: Transfer aborted by user for manifest status 'partial'.",
                )
        else:
            raise _CliExit(
                2,
                "ERROR: Refusing to transfer a manifest with status 'partial' without --allow-partial.",
            )

    if (not validated["commercial_pricing_valid"]) or validated["is_channel_partner"]:
        if args.allow_channel_partner:
            acknowledged["allow_channel_partner"] = True
            logger.info(
                "WARNING: Proceeding with Channel Partner / pro-forma run "
                "(commercial_pricing_valid=false; --allow-channel-partner)."
            )
        elif rt.is_tty() and not args.non_interactive:
            if _confirm_gate_tty(
                "WARNING: scope.commercial_pricing_valid is false (Channel Partner / pro-forma pricing). "
                "Proceed with transfer? [y/N]: ",
                rt,
            ):
                acknowledged["allow_channel_partner"] = True
            else:
                raise _CliExit(
                    2,
                    "ERROR: Transfer aborted by user for Channel Partner / pro-forma manifest.",
                )
        else:
            raise _CliExit(
                2,
                "ERROR: Refusing to transfer a Channel Partner / pro-forma run "
                "(scope.commercial_pricing_valid=false) without --allow-channel-partner.",
            )

    return acknowledged


# ---------------------------------------------------------------------------
# Source Adapter Abstraction (Local direct-mode, Azure Blob BYO, AWS S3 BYO; GCS seam for #10)
# ---------------------------------------------------------------------------


class SourceObjectMeta:
    """Zero-download metadata returned by a SourceAdapter for a single source object."""

    def __init__(
        self,
        *,
        size: int,
        content_md5: Optional[str] = None,
        etag: Optional[str] = None,
        sha256_full_object: Optional[str] = None,
        sha256_composite: Optional[str] = None,
        crc32c: Optional[str] = None,
    ) -> None:
        self.size = int(size)
        self.content_md5 = content_md5
        self.etag = etag
        self.sha256_full_object = sha256_full_object
        self.sha256_composite = sha256_composite
        self.crc32c = crc32c


def _normalize_md5_b64(raw: Optional[str]) -> Optional[str]:
    """Normalize a base64 or 32-char hex MD5 string into standard base64, or return None."""
    if not raw or not raw.strip():
        return None
    val = raw.strip()
    if len(val) == 32 and all(c in "0123456789abcdefABCDEF" for c in val):
        return base64.b64encode(bytes.fromhex(val)).decode("ascii")
    try:
        decoded = base64.b64decode(val, validate=True)
        if len(decoded) == 16:
            return base64.b64encode(decoded).decode("ascii")
    except Exception:
        pass
    return None


def _md5_matches(actual: str, expected: str) -> bool:
    norm_a = _normalize_md5_b64(actual)
    norm_e = _normalize_md5_b64(expected)
    if norm_a is not None and norm_e is not None:
        return norm_a == norm_e
    return actual.strip() == expected.strip()


def _normalize_sha256_hex(raw: Optional[str]) -> Optional[str]:
    """Normalize a 64-char hex or base64 SHA-256 string into lowercase hex, or return None."""
    if not raw or not raw.strip():
        return None
    val = raw.strip()
    if len(val) == 64 and all(c in "0123456789abcdefABCDEF" for c in val):
        return val.lower()
    try:
        decoded = base64.b64decode(val, validate=True)
        if len(decoded) == 32:
            return decoded.hex()
    except Exception:
        pass
    return None


def _sha256_matches(actual: str, expected: str) -> bool:
    norm_a = _normalize_sha256_hex(actual)
    norm_e = _normalize_sha256_hex(expected)
    if norm_a is not None and norm_e is not None:
        return norm_a == norm_e
    return actual.strip() == expected.strip()


def _rechunk_stream(chunks: Iterable[bytes], target_chunk_size: int) -> Iterator[bytes]:
    """Re-chunk arbitrary byte chunks into bounded-RAM blocks of target_chunk_size."""
    buf = bytearray()
    for chunk in chunks:
        if not chunk:
            continue
        buf.extend(chunk)
        while len(buf) >= target_chunk_size:
            yield bytes(buf[:target_chunk_size])
            del buf[:target_chunk_size]
    if buf:
        yield bytes(buf)


def _http_request_with_retry(
    rt: Any,
    method: str,
    url: str,
    *,
    headers_factory: Any,
    body: Optional[bytes] = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
    stop_retry_predicate: Any = None,
) -> HttpResponse:
    attempt = 0
    while True:
        req_headers = headers_factory()
        resp = rt.http_request(method, url, headers=req_headers, body=body)
        if stop_retry_predicate is not None and stop_retry_predicate(resp):
            return resp
        if resp.status not in _RETRYABLE_HTTP_STATUSES or attempt >= max_retries:
            return resp
        retry_after = _header_ci(resp.headers, "retry-after")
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
        rt.sleep(delay)
        attempt += 1


class SourceAdapter:
    """Base contract for read-only v2 run sources (Local, Azure Blob, AWS S3, and GCS in #10)."""

    source_uri: str = ""
    source_kind: str = "unknown"
    supports_server_side_copy: bool = False

    def read_manifest_bytes(self) -> bytes:
        raise NotImplementedError

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        raise NotImplementedError

    def get_copy_source_url(self, rel_path: str) -> Optional[str]:
        return None

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_size: Optional[int] = None
    ) -> Iterator[bytes]:
        raise NotImplementedError


class LocalSourceAdapter(SourceAdapter):
    """Read-only adapter for local direct-mode v2 extraction directories."""

    source_kind = "local"
    supports_server_side_copy = False

    def __init__(self, source_path: str) -> None:
        raw_path = Path(source_path)
        if raw_path.is_file() and raw_path.name == "manifest.json":
            run_dir = raw_path.parent
        elif raw_path.is_dir():
            run_dir = raw_path
        else:
            raise _CliExit(2, f"ERROR: Local source directory not found: {source_path}")
        self.root_dir = run_dir.resolve()
        self.source_uri = str(self.root_dir)

    def _resolve_confined(self, rel_path: str) -> Path:
        candidate = (self.root_dir / Path(rel_path)).resolve()
        try:
            candidate.relative_to(self.root_dir)
        except ValueError:
            raise _CliExit(
                2,
                f"ERROR: Source path escapes run directory (path traversal rejected): {rel_path!r}",
            )
        return candidate

    def read_manifest_bytes(self) -> bytes:
        manifest_path = self._resolve_confined("manifest.json")
        if not manifest_path.is_file():
            raise _CliExit(2, f"ERROR: manifest.json not found in {self.root_dir}")
        try:
            return manifest_path.read_bytes()
        except OSError as exc:
            raise _CliExit(2, f"ERROR: Failed to read manifest.json: {exc}")

    def stat_file(self, rel_path: str) -> int:
        path = self._resolve_confined(rel_path)
        if not path.is_file():
            raise _CliExit(1, f"ERROR: Enumerated source file missing on disk: {rel_path}")
        return int(path.stat().st_size)

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        return SourceObjectMeta(size=self.stat_file(rel_path))

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_size: Optional[int] = None
    ) -> Iterator[bytes]:
        del expected_size
        path = self._resolve_confined(rel_path)
        if not path.is_file():
            raise _CliExit(1, f"ERROR: Enumerated source file missing on disk: {rel_path}")
        with path.open("rb") as fh:
            while True:
                chunk = fh.read(chunk_size)
                if not chunk:
                    break
                yield chunk


def _parse_azure_source_sas(
    raw_value: str,
    *,
    expected_host: str,
    expected_container: str,
    logger: _Logger,
) -> str:
    """Validate an Azure Blob read-only source SAS URL or query string and return its raw query."""
    cleaned = raw_value.strip().strip('"').strip("'")
    _register_url_secrets(cleaned, logger)
    if not cleaned:
        raise _CliExit(2, "ERROR: Source Azure Blob SAS value is empty.")
    if "://" in cleaned:
        parts = urllib.parse.urlsplit(cleaned)
        if parts.scheme.lower() != "https":
            raise _CliExit(
                2,
                "ERROR: Source Azure Blob SAS URL must use https:// (HTTPS-only contract).",
            )
        if parts.netloc.lower() != expected_host.lower():
            raise _CliExit(
                2,
                "ERROR: Source Azure Blob SAS URL host does not match --source storage account.",
            )
        path_segs = [s for s in parts.path.strip("/").split("/") if s]
        if path_segs and path_segs[0] != expected_container:
            raise _CliExit(
                2,
                "ERROR: Source Azure Blob SAS URL container does not match --source container.",
            )
        raw_query = parts.query
    else:
        raw_query = cleaned.lstrip("?")

    qs = urllib.parse.parse_qs(raw_query, keep_blank_values=True)
    sig_values = [v for k, vals in qs.items() if k.lower() == "sig" for v in vals if v]
    if not sig_values:
        raise _CliExit(
            2,
            "ERROR: Source Azure Blob SAS is missing a valid SAS signature query parameter.",
        )
    return raw_query


class AzureBlobSourceAdapter(SourceAdapter):
    """Read-only adapter for Customer BYO Azure Blob Storage runs (User Delegation SAS or source SAS)."""

    source_kind = "azure_blob"
    supports_server_side_copy = True

    def __init__(
        self,
        source_url: str,
        *,
        args: argparse.Namespace,
        rt: Any,
        logger: _Logger,
    ) -> None:
        cleaned = source_url.strip()
        parts = urllib.parse.urlsplit(cleaned)
        if parts.scheme.lower() != "https":
            raise _CliExit(
                2,
                "ERROR: Azure Blob --source must use https:// (HTTPS-only contract).",
            )
        if parts.query:
            raise _CliExit(
                2,
                "ERROR: Refusing query parameters on --source URL. "
                f"Provide read-only source SAS via --source-sas-file, {SOURCE_SAS_ENV_VAR}, "
                "or active Azure CLI login (--as-user --auth-mode login).",
            )
        host = parts.netloc.rsplit("@", 1)[-1]
        if ".blob.core." not in host.lower():
            raise _CliExit(
                2,
                f"ERROR: Unsupported HTTPS --source host ({redact_url(cleaned)}); "
                "expected Azure Blob endpoint https://<account>.blob.core.windows.net/<container>/<prefix>.",
            )
        path_clean = parts.path.rstrip("/")
        if path_clean.endswith("/manifest.json"):
            path_clean = path_clean[: -len("/manifest.json")]
        segs = [urllib.parse.unquote(s) for s in path_clean.strip("/").split("/") if s]
        if not segs:
            raise _CliExit(
                2,
                "ERROR: Azure Blob --source must include container name: "
                "https://<account>.blob.core.windows.net/<container>[/<prefix>].",
            )
        self.host = host
        self.account = host.split(".", 1)[0]
        self.container = segs[0]
        self.run_prefix = "/".join(segs[1:])
        self.rt = rt
        self.logger = logger
        self.args = args
        self.max_retries = int(args.max_retries)
        self.expiry_minutes = int(args.source_url_expiry_minutes)
        self._sas_query: Optional[str] = None

        quoted_container = urllib.parse.quote(self.container, safe="")
        if self.run_prefix:
            quoted_prefix = urllib.parse.quote(self.run_prefix, safe="/")
            self.source_uri = f"https://{self.host}/{quoted_container}/{quoted_prefix}"
        else:
            self.source_uri = f"https://{self.host}/{quoted_container}"

    def _ensure_source_sas(self) -> str:
        if self._sas_query is not None:
            return self._sas_query

        raw: Optional[str] = None
        if self.args.source_sas_file is not None:
            if self.args.source_sas_file == "-":
                raw = self.rt.read_stdin()
            else:
                sas_path = Path(self.args.source_sas_file)
                if not sas_path.is_file():
                    raise _CliExit(2, f"ERROR: Source SAS file not found: {sas_path}")
                try:
                    raw = sas_path.read_text(encoding="utf-8")
                except OSError as exc:
                    raise _CliExit(2, f"ERROR: Failed to read source SAS file {sas_path}: {exc}")
            self._sas_query = _parse_azure_source_sas(
                raw,
                expected_host=self.host,
                expected_container=self.container,
                logger=self.logger,
            )
            return self._sas_query

        env_val = self.rt.getenv(SOURCE_SAS_ENV_VAR)
        if env_val and env_val.strip():
            self._sas_query = _parse_azure_source_sas(
                env_val,
                expected_host=self.host,
                expected_container=self.container,
                logger=self.logger,
            )
            return self._sas_query

        # Default zero-static-key path: mint short-lived read-only User Delegation SAS via Azure CLI
        expiry_dt = self.rt.utc_now() + dt.timedelta(minutes=self.expiry_minutes)
        expiry_str = expiry_dt.strftime("%Y-%m-%dT%H:%MZ")
        cmd = [
            "az",
            "storage",
            "container",
            "generate-sas",
            "--account-name",
            self.account,
            "--name",
            self.container,
            "--permissions",
            "r",
            "--expiry",
            expiry_str,
            "--https-only",
            "--auth-mode",
            "login",
            "--as-user",
            "-o",
            "tsv",
        ]
        res = self.rt.run_cmd(cmd)
        if res.returncode == 0 and res.stdout.strip():
            self._sas_query = _parse_azure_source_sas(
                res.stdout,
                expected_host=self.host,
                expected_container=self.container,
                logger=self.logger,
            )
            return self._sas_query

        if self.rt.is_tty() and not self.args.non_interactive:
            try:
                prompted = self.rt.prompt_secret(
                    "Source Azure Blob read-only SAS URL or token (input hidden): "
                )
            except EOFError:
                prompted = ""
            if prompted and prompted.strip():
                self._sas_query = _parse_azure_source_sas(
                    prompted,
                    expected_host=self.host,
                    expected_container=self.container,
                    logger=self.logger,
                )
                return self._sas_query

        err_detail = self.logger.sanitize((res.stderr or res.stdout or "").strip())
        raise _CliExit(
            1,
            f"ERROR: Failed to mint read-only Azure User Delegation SAS for {self.source_uri} "
            f"via 'az storage container generate-sas --as-user --auth-mode login' "
            f"(exit {res.returncode}{': ' + err_detail if err_detail else ''}). "
            f"Sign in with 'az login' (requiring Storage Blob Delegator + Data Reader) or supply "
            f"a read-only source SAS via --source-sas-file or {SOURCE_SAS_ENV_VAR}.",
        )

    def _blob_base_url(self, rel_path: str) -> str:
        rel_clean = rel_path.lstrip("/")
        blob_name = f"{self.run_prefix}/{rel_clean}" if self.run_prefix else rel_clean
        quoted_container = urllib.parse.quote(self.container, safe="")
        quoted_blob = urllib.parse.quote(blob_name, safe="/")
        return f"https://{self.host}/{quoted_container}/{quoted_blob}"

    def _signed_blob_url(self, rel_path: str) -> str:
        sas_query = self._ensure_source_sas()
        return f"{self._blob_base_url(rel_path)}?{sas_query}"

    def _source_headers(self, extra: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
        hdrs = {
            "x-ms-version": AZURE_API_VERSION,
            "x-ms-date": email.utils.format_datetime(self.rt.utc_now(), usegmt=True),
        }
        if extra:
            hdrs.update(extra)
        return hdrs

    def read_manifest_bytes(self) -> bytes:
        url = self._signed_blob_url("manifest.json")
        resp = _http_request_with_retry(
            self.rt,
            "GET",
            url,
            headers_factory=self._source_headers,
            max_retries=self.max_retries,
        )
        if resp.status == 404:
            raise _CliExit(
                2,
                f"ERROR: manifest.json not found at source {self._blob_base_url('manifest.json')}.",
            )
        if resp.status != 200:
            raise _CliExit(
                1,
                f"ERROR: Failed to read source manifest.json at {self._blob_base_url('manifest.json')} "
                f"(HTTP {resp.status}).",
            )
        return resp.body

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        url = self._signed_blob_url(rel_path)
        resp = _http_request_with_retry(
            self.rt,
            "HEAD",
            url,
            headers_factory=self._source_headers,
            max_retries=self.max_retries,
        )
        if resp.status == 404:
            raise _CliExit(
                1,
                f"ERROR: Enumerated source blob missing at {self._blob_base_url(rel_path)} (HTTP 404).",
            )
        if resp.status != 200:
            raise _CliExit(
                1,
                f"ERROR: Failed to stat source blob {self._blob_base_url(rel_path)} (HTTP {resp.status}).",
            )
        cl_raw = _header_ci(resp.headers, "content-length")
        if cl_raw is None:
            raise _CliExit(
                1,
                f"ERROR: Source HEAD response missing Content-Length for {self._blob_base_url(rel_path)}.",
            )
        try:
            size = int(cl_raw.strip())
        except ValueError:
            raise _CliExit(
                1,
                f"ERROR: Source HEAD response invalid Content-Length {cl_raw!r} for {rel_path}.",
            )
        md5_val = _header_ci(resp.headers, "content-md5")
        etag_val = _header_ci(resp.headers, "etag")
        return SourceObjectMeta(
            size=size,
            content_md5=md5_val.strip() if md5_val and md5_val.strip() else None,
            etag=etag_val.strip().strip('"') if etag_val and etag_val.strip() else None,
        )

    def get_copy_source_url(self, rel_path: str) -> Optional[str]:
        return self._signed_blob_url(rel_path)

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_size: Optional[int] = None
    ) -> Iterator[bytes]:
        size = expected_size if expected_size is not None else self.stat_object(rel_path).size
        if size == 0:
            return
        url = self._signed_blob_url(rel_path)
        offset = 0
        while offset < size:
            end = min(offset + chunk_size - 1, size - 1)
            byte_range = f"bytes={offset}-{end}"
            resp = _http_request_with_retry(
                self.rt,
                "GET",
                url,
                headers_factory=lambda br=byte_range: self._source_headers({"Range": br}),
                max_retries=self.max_retries,
            )
            if resp.status not in (200, 206):
                raise _CliExit(
                    1,
                    f"ERROR: Failed streaming source blob {self._blob_base_url(rel_path)} "
                    f"(range {byte_range}, HTTP {resp.status}).",
                )
            expected_slice = end - offset + 1
            if resp.status == 200 and offset == 0 and len(resp.body) == size:
                for pos in range(0, len(resp.body), chunk_size):
                    yield resp.body[pos : pos + chunk_size]
                return
            if len(resp.body) != expected_slice:
                raise _CliExit(
                    1,
                    f"ERROR: Truncated range read for {self._blob_base_url(rel_path)} "
                    f"(expected {expected_slice} bytes, received {len(resp.body)}).",
                )
            yield resp.body
            offset = end + 1


def _parse_bucket_prefix_uri(
    source_uri: str, *, scheme: str, provider_label: str
) -> Tuple[str, str]:
    """Parse s3://<bucket>/<prefix> or gs://<bucket>/<prefix>, stripping trailing manifest.json."""
    cleaned = source_uri.strip()
    prefix_token = f"{scheme}://"
    rest = cleaned[len(prefix_token) :]
    if not rest or rest.startswith("/"):
        raise _CliExit(
            2,
            f"ERROR: Invalid {provider_label} --source URI ({cleaned!r}); "
            f"expected {scheme}://<bucket>/<prefix>.",
        )
    if "?" in rest or "#" in rest:
        raise _CliExit(
            2,
            f"ERROR: Invalid {provider_label} --source URI: "
            "query or fragment characters are not allowed.",
        )
    if "/" in rest:
        bucket, prefix = rest.split("/", 1)
    else:
        bucket, prefix = rest, ""
    bucket = bucket.strip()
    prefix = prefix.strip("/")
    if prefix == "manifest.json":
        prefix = ""
    elif prefix.endswith("/manifest.json"):
        prefix = prefix[: -len("/manifest.json")]
    if not bucket or any(ch.isspace() for ch in bucket):
        raise _CliExit(
            2,
            f"ERROR: Invalid {provider_label} bucket name in --source ({cleaned!r}).",
        )
    return bucket, prefix


def _read_cmd_stream_bytes(
    rt: Any,
    cmd: Sequence[str],
    *,
    label: str,
    cli_name: str,
    logger: _Logger,
    chunk_size: int = 1024 * 1024,
) -> bytes:
    """Read an entire small object (such as manifest.json) from a CLI stream command."""
    buf = bytearray()
    with rt.stream_cmd(cmd, chunk_size=chunk_size) as stream:
        for chunk in stream:
            if chunk:
                buf.extend(chunk)
    if stream.returncode != 0:
        err = logger.sanitize((stream.stderr or "").strip())
        raise _CliExit(
            2,
            f"ERROR: Failed to read manifest.json from {label} "
            f"({cli_name} exit {stream.returncode}{': ' + err if err else ''}).",
        )
    return bytes(buf)


def _iter_cmd_stream_chunks(
    rt: Any,
    cmd: Sequence[str],
    *,
    chunk_size: int,
    label: str,
    cli_name: str,
    logger: _Logger,
) -> Iterator[bytes]:
    """Stream re-chunked bounded blocks from a CLI command and verify exit code 0."""
    with rt.stream_cmd(cmd, chunk_size=chunk_size) as stream:
        yield from _rechunk_stream(stream, chunk_size)
    if stream.returncode != 0:
        err = logger.sanitize((stream.stderr or "").strip())
        raise _CliExit(
            1,
            f"ERROR: Streaming download failed for {label} "
            f"({cli_name} exit {stream.returncode}{': ' + err if err else ''}).",
        )


class AwsS3SourceAdapter(SourceAdapter):
    """Read-only adapter for Customer BYO AWS S3 runs using active AWS CLI STS sessions."""

    source_kind = "aws_s3"
    supports_server_side_copy = True

    def __init__(
        self,
        source_uri: str,
        *,
        args: argparse.Namespace,
        rt: Any,
        logger: _Logger,
    ) -> None:
        bucket, prefix = _parse_bucket_prefix_uri(
            source_uri, scheme="s3", provider_label="AWS S3"
        )
        self.bucket = bucket
        self.run_prefix = prefix
        self.rt = rt
        self.logger = logger
        self.aws_profile: Optional[str] = args.aws_profile
        self.aws_region: Optional[str] = args.aws_region
        self.expiry_seconds: int = int(args.source_url_expiry_minutes) * 60
        self.source_uri = (
            f"s3://{self.bucket}/{self.run_prefix}" if self.run_prefix else f"s3://{self.bucket}"
        )

    def _aws_cmd(self, sub_args: Sequence[str]) -> List[str]:
        cmd = ["aws"]
        if self.aws_profile:
            cmd.extend(["--profile", self.aws_profile])
        if self.aws_region:
            cmd.extend(["--region", self.aws_region])
        cmd.extend(sub_args)
        return cmd

    def _object_key(self, rel_path: str) -> str:
        rel_clean = rel_path.lstrip("/")
        return f"{self.run_prefix}/{rel_clean}" if self.run_prefix else rel_clean

    def _object_uri(self, rel_path: str) -> str:
        return f"s3://{self.bucket}/{self._object_key(rel_path)}"

    def read_manifest_bytes(self) -> bytes:
        s3_uri = self._object_uri("manifest.json")
        cmd = self._aws_cmd(["s3", "cp", s3_uri, "-", "--only-show-errors"])
        return _read_cmd_stream_bytes(
            self.rt, cmd, label=s3_uri, cli_name="aws", logger=self.logger
        )

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        key = self._object_key(rel_path)
        cmd = self._aws_cmd(
            [
                "s3api",
                "head-object",
                "--bucket",
                self.bucket,
                "--key",
                key,
                "--checksum-mode",
                "ENABLED",
                "--output",
                "json",
            ]
        )
        res = self.rt.run_cmd(cmd)
        if res.returncode != 0:
            err = self.logger.sanitize((res.stderr or res.stdout or "").strip())
            raise _CliExit(
                1,
                f"ERROR: Source S3 object not accessible at s3://{self.bucket}/{key} "
                f"(aws exit {res.returncode}{': ' + err if err else ''}).",
            )
        try:
            data = json.loads(res.stdout)
        except json.JSONDecodeError as exc:
            raise _CliExit(
                1,
                f"ERROR: Invalid JSON returned by aws s3api head-object for {rel_path}: {exc}",
            )
        if not isinstance(data, dict) or "ContentLength" not in data:
            raise _CliExit(
                1,
                f"ERROR: aws s3api head-object missing ContentLength for s3://{self.bucket}/{key}.",
            )
        size = int(data["ContentLength"])
        etag_raw = data.get("ETag")
        etag = str(etag_raw).strip().strip('"') if etag_raw else None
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
            size=size,
            etag=etag,
            sha256_full_object=sha256_full,
            sha256_composite=sha256_comp,
        )

    def get_copy_source_url(self, rel_path: str) -> Optional[str]:
        s3_uri = self._object_uri(rel_path)
        cmd = self._aws_cmd(
            ["s3", "presign", s3_uri, "--expires-in", str(self.expiry_seconds)]
        )
        res = self.rt.run_cmd(cmd)
        if res.returncode != 0:
            err = self.logger.sanitize((res.stderr or res.stdout or "").strip())
            raise _ServerSideCopyError(
                f"aws s3 presign failed for {s3_uri} (exit {res.returncode}{': ' + err if err else ''})."
            )
        signed_url = res.stdout.strip()
        _register_url_secrets(signed_url, self.logger)
        parts = urllib.parse.urlsplit(signed_url)
        if parts.scheme.lower() != "https" or not parts.netloc:
            raise _ServerSideCopyError(
                f"aws s3 presign did not return a valid https:// URL for {s3_uri}."
            )
        return signed_url

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_size: Optional[int] = None
    ) -> Iterator[bytes]:
        del expected_size
        s3_uri = self._object_uri(rel_path)
        cmd = self._aws_cmd(["s3", "cp", s3_uri, "-", "--only-show-errors"])
        yield from _iter_cmd_stream_chunks(
            self.rt,
            cmd,
            chunk_size=chunk_size,
            label=s3_uri,
            cli_name="aws",
            logger=self.logger,
        )


class GcsSourceAdapter(SourceAdapter):
    """Read-only adapter for Customer BYO GCP GCS runs using gcloud storage CLI (zero static keys)."""

    source_kind = "gcp_gcs"

    def __init__(
        self,
        source_uri: str,
        *,
        args: argparse.Namespace,
        rt: Any,
        logger: _Logger,
    ) -> None:
        bucket, prefix = _parse_bucket_prefix_uri(
            source_uri, scheme="gs", provider_label="GCP GCS"
        )
        raw_sign_sa = getattr(args, "gcs_sign_sa", None)
        if raw_sign_sa is not None:
            raw_sign_sa = raw_sign_sa.strip()
            if not raw_sign_sa or any(ch.isspace() for ch in raw_sign_sa):
                raise _CliExit(
                    2,
                    "ERROR: --gcs-sign-sa must be a non-empty service account email (e.g. <GCS_SIGNING_SA>).",
                )
        self.bucket = bucket
        self.run_prefix = prefix
        self.rt = rt
        self.logger = logger
        self.gcs_sign_sa: Optional[str] = raw_sign_sa
        self.supports_server_side_copy = bool(self.gcs_sign_sa)
        self.expiry_minutes: int = int(args.source_url_expiry_minutes)
        self.source_uri = (
            f"gs://{self.bucket}/{self.run_prefix}" if self.run_prefix else f"gs://{self.bucket}"
        )

    def _object_uri(self, rel_path: str) -> str:
        rel_clean = rel_path.lstrip("/")
        if self.run_prefix:
            return f"gs://{self.bucket}/{self.run_prefix}/{rel_clean}"
        return f"gs://{self.bucket}/{rel_clean}"

    def read_manifest_bytes(self) -> bytes:
        gs_uri = self._object_uri("manifest.json")
        cmd = ["gcloud", "storage", "cat", gs_uri]
        return _read_cmd_stream_bytes(
            self.rt, cmd, label=gs_uri, cli_name="gcloud", logger=self.logger
        )

    def stat_object(self, rel_path: str) -> SourceObjectMeta:
        gs_uri = self._object_uri(rel_path)
        cmd = ["gcloud", "storage", "objects", "describe", gs_uri, "--format=json"]
        res = self.rt.run_cmd(cmd)
        if res.returncode != 0:
            err = self.logger.sanitize((res.stderr or res.stdout or "").strip())
            raise _CliExit(
                1,
                f"ERROR: Source GCS object not accessible at {gs_uri} "
                f"(gcloud exit {res.returncode}{': ' + err if err else ''}).",
            )
        try:
            parsed = json.loads(res.stdout)
        except json.JSONDecodeError as exc:
            raise _CliExit(
                1,
                f"ERROR: Invalid JSON returned by gcloud storage objects describe for {rel_path}: {exc}",
            )
        if isinstance(parsed, list):
            if len(parsed) != 1 or not isinstance(parsed[0], dict):
                raise _CliExit(
                    1,
                    f"ERROR: Unexpected JSON list returned by gcloud storage objects describe for {rel_path}.",
                )
            data: Dict[str, Any] = parsed[0]
        elif isinstance(parsed, dict):
            data = parsed
        else:
            raise _CliExit(
                1,
                f"ERROR: Unexpected JSON type returned by gcloud storage objects describe for {rel_path}.",
            )
        meta_obj = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
        raw_size = data.get("size")
        if raw_size is None:
            raw_size = meta_obj.get("size")
        if raw_size is None:
            raise _CliExit(
                1,
                f"ERROR: gcloud storage objects describe missing size for {gs_uri}.",
            )
        try:
            size = int(raw_size)
        except (TypeError, ValueError) as exc:
            raise _CliExit(
                1,
                f"ERROR: Invalid size returned by gcloud storage objects describe for {gs_uri}: {exc}",
            )

        raw_md5 = (
            data.get("md5_hash")
            or data.get("md5Hash")
            or meta_obj.get("md5_hash")
            or meta_obj.get("md5Hash")
        )
        content_md5 = str(raw_md5).strip() if isinstance(raw_md5, str) and raw_md5.strip() else None

        raw_crc = (
            data.get("crc32c_hash")
            or data.get("crc32c")
            or meta_obj.get("crc32c_hash")
            or meta_obj.get("crc32c")
        )
        crc32c = str(raw_crc).strip() if isinstance(raw_crc, str) and raw_crc.strip() else None

        return SourceObjectMeta(
            size=size,
            content_md5=content_md5,
            crc32c=crc32c,
        )

    def get_copy_source_url(self, rel_path: str) -> Optional[str]:
        if not self.gcs_sign_sa:
            return None
        gs_uri = self._object_uri(rel_path)
        cmd = [
            "gcloud",
            "storage",
            "sign-url",
            gs_uri,
            f"--impersonate-service-account={self.gcs_sign_sa}",
            f"--duration={self.expiry_minutes}m",
            "--http-verb=GET",
            "--format=json",
        ]
        res = self.rt.run_cmd(cmd)
        if res.returncode != 0:
            err = self.logger.sanitize((res.stderr or res.stdout or "").strip())
            raise _ServerSideCopyError(
                f"gcloud storage sign-url failed for {gs_uri} "
                f"(exit {res.returncode}{': ' + err if err else ''})."
            )
        signed_url = _extract_gcs_signed_url(res.stdout)
        if not signed_url:
            raise _ServerSideCopyError(
                f"gcloud storage sign-url did not return a signed URL for {gs_uri}."
            )
        _register_url_secrets(signed_url, self.logger)
        parts = urllib.parse.urlsplit(signed_url)
        if parts.scheme.lower() != "https" or not parts.netloc:
            raise _ServerSideCopyError(
                f"gcloud storage sign-url did not return a valid https:// URL for {gs_uri}."
            )
        return signed_url

    def iter_chunks(
        self, rel_path: str, chunk_size: int, *, expected_size: Optional[int] = None
    ) -> Iterator[bytes]:
        del expected_size
        gs_uri = self._object_uri(rel_path)
        cmd = ["gcloud", "storage", "cat", gs_uri]
        yield from _iter_cmd_stream_chunks(
            self.rt,
            cmd,
            chunk_size=chunk_size,
            label=gs_uri,
            cli_name="gcloud",
            logger=self.logger,
        )


def _extract_gcs_signed_url(raw_stdout: str) -> Optional[str]:
    """Extract the signed HTTPS URL from gcloud storage sign-url JSON (or text) output."""
    text = (raw_stdout or "").strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        parsed = parsed[0]
    if isinstance(parsed, dict):
        for key in ("signed_url", "signedUrl", "url"):
            val = parsed.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("https://"):
            return stripped
        if stripped.startswith("signed_url:"):
            candidate = stripped.split(":", 1)[1].strip()
            if candidate.startswith("https://"):
                return candidate
    return None


def create_source_adapter(
    source_arg: str,
    *,
    args: argparse.Namespace,
    rt: Any,
    logger: _Logger,
) -> SourceAdapter:
    """Create the appropriate source adapter for --source (Local, Azure Blob, AWS S3, or GCP GCS)."""
    cleaned = source_arg.strip()
    lowered = cleaned.lower()
    if lowered.startswith("https://"):
        return AzureBlobSourceAdapter(cleaned, args=args, rt=rt, logger=logger)
    if lowered.startswith("s3://"):
        return AwsS3SourceAdapter(cleaned, args=args, rt=rt, logger=logger)
    if lowered.startswith("gs://"):
        return GcsSourceAdapter(cleaned, args=args, rt=rt, logger=logger)
    if lowered.startswith("http://"):
        raise _CliExit(
            2,
            f"ERROR: Remote cloud storage source ({redact_url(cleaned)}) must use https:// (HTTPS-only contract).",
        )
    return LocalSourceAdapter(cleaned)


# ---------------------------------------------------------------------------
# Azure Blob Storage Landing Target Client (stdlib HTTPS, bounded RAM)
# ---------------------------------------------------------------------------

_RETRYABLE_HTTP_STATUSES = frozenset({0, 408, 429, 500, 502, 503, 504})
_SERVER_SIDE_FALLBACK_ERROR_CODES = frozenset(
    {
        "cannotverifycopysource",
        "copysourceerror",
        "cannotreadcopysource",
        "copyacrossaccountsnotsupported",
        "invalidsourceuri",
    }
)
_EMPTY_MD5_B64 = base64.b64encode(hashlib.md5(b"").digest()).decode("ascii")
_EMPTY_SHA256_HEX = hashlib.sha256(b"").hexdigest()


def _is_source_fetch_failure(resp: HttpResponse) -> bool:
    """Return True when Azure Put Block From URL failed because Azure could not fetch the source URL."""
    err_code = (_header_ci(resp.headers, "x-ms-error-code") or "").strip().lower()
    if err_code in _SERVER_SIDE_FALLBACK_ERROR_CODES:
        return True
    if _header_ci(resp.headers, "x-ms-copy-source-status-code") is not None:
        return True
    if _header_ci(resp.headers, "x-ms-copy-source-error-code") is not None:
        return True
    if err_code == "authenticationfailed":
        return False
    body_lower = resp.text.lower()
    for token in (
        "cannotverifycopysource",
        "cannot verify copy source",
        "copysource",
        "copy source",
        "firewall",
        "vpc",
    ):
        if token in body_lower:
            return True
    return False


def _header_ci(headers: Mapping[str, str], name: str) -> Optional[str]:
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v
    return None


def _guess_content_type(rel_path: str) -> str:
    lower = rel_path.lower()
    if lower.endswith(".json") or lower.endswith(".jsonl"):
        return "application/json"
    if lower.endswith(".gz"):
        return "application/gzip"
    if lower.endswith(".csv"):
        return "text/csv"
    if lower.endswith(".txt") or lower.endswith(".log"):
        return "text/plain; charset=utf-8"
    return "application/octet-stream"


def _iso_utc(ts: dt.datetime) -> str:
    return ts.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _compact_utc(ts: dt.datetime) -> str:
    return ts.astimezone(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


class RemoteBlobInfo:
    """Properties returned by HEAD (Get Blob Properties) on an ADLS Gen2 target blob."""

    def __init__(
        self,
        *,
        content_length: int,
        content_md5: Optional[str] = None,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> None:
        self.content_length = int(content_length)
        self.content_md5 = content_md5
        self.metadata: Dict[str, str] = dict(metadata) if metadata else {}


class AzureBlobTargetClient:
    """Azure Blob REST client over stdlib HTTPS for Put Block, Put Block List, Put Blob, and HEAD."""

    def __init__(
        self,
        target_sas: TargetSas,
        hyperscaler: str,
        run_id: str,
        rt: Any,
        logger: _Logger,
        *,
        max_retries: int = DEFAULT_MAX_RETRIES,
    ) -> None:
        self.target_sas = target_sas
        self.hyperscaler = hyperscaler
        self.run_id = run_id
        self.rt = rt
        self.logger = logger
        self.max_retries = int(max_retries)
        self.head_supported: bool = True

    def _base_headers(self) -> Dict[str, str]:
        return {
            "x-ms-version": AZURE_API_VERSION,
            "x-ms-date": email.utils.format_datetime(self.rt.utc_now(), usegmt=True),
        }

    def _request_with_retry(
        self,
        method: str,
        rel_path: str,
        *,
        extra_params: Optional[Sequence[Tuple[str, str]]] = None,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        stop_retry_predicate: Any = None,
    ) -> HttpResponse:
        url = self.target_sas.signed_blob_url(
            self.hyperscaler, self.run_id, rel_path, extra_params=extra_params
        )

        def _headers_factory() -> Dict[str, str]:
            req_headers = self._base_headers()
            if headers:
                req_headers.update(headers)
            return req_headers

        return _http_request_with_retry(
            self.rt,
            method,
            url,
            headers_factory=_headers_factory,
            body=body,
            max_retries=self.max_retries,
            stop_retry_predicate=stop_retry_predicate,
        )

    def probe_head_capability(self) -> bool:
        """Probe HEAD on the target prefix to detect rcw vs write-only cw SAS tokens."""
        resp = self._request_with_retry("HEAD", "manifest.json")
        if resp.status in (200, 404):
            self.head_supported = True
            return True
        if resp.status == 403:
            err_code = (_header_ci(resp.headers, "x-ms-error-code") or "").strip().lower()
            if err_code == "authenticationfailed":
                raise _CliExit(
                    1,
                    f"ERROR: Target SAS authentication failed at "
                    f"{self.target_sas.run_base_url(self.hyperscaler, self.run_id)} "
                    "(HTTP 403 AuthenticationFailed).",
                )
            self.head_supported = False
            self.logger.info(
                "INFO: Target SAS returned HTTP 403 on HEAD (write-only 'cw' SAS detected); "
                "degrading gracefully to upload-only mode."
            )
            return False
        raise _CliExit(
            1,
            f"ERROR: Target connectivity probe failed at "
            f"{self.target_sas.run_base_url(self.hyperscaler, self.run_id)} "
            f"(HTTP {resp.status}).",
        )

    def head_blob(self, rel_path: str) -> Optional[RemoteBlobInfo]:
        """Return RemoteBlobInfo if blob exists, None if 404 or write-only cw 403, or fail."""
        resp = self._request_with_retry("HEAD", rel_path)
        if resp.status == 404:
            return None
        if resp.status == 403:
            err_code = (_header_ci(resp.headers, "x-ms-error-code") or "").strip().lower()
            if err_code != "authenticationfailed":
                self.head_supported = False
                return None
        if resp.status != 200:
            raise _CliExit(
                1,
                f"ERROR: HEAD failed for {self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {resp.status}).",
            )
        cl_raw = _header_ci(resp.headers, "content-length")
        if cl_raw is None:
            raise _CliExit(1, f"ERROR: HEAD response missing Content-Length for {rel_path}.")
        try:
            content_length = int(cl_raw.strip())
        except ValueError:
            raise _CliExit(1, f"ERROR: HEAD response invalid Content-Length {cl_raw!r} for {rel_path}.")
        md5_val = _header_ci(resp.headers, "content-md5")
        metadata: Dict[str, str] = {}
        for k, v in resp.headers.items():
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
        """Atomic single-request Put Blob (used for zero-byte files and transfer_receipt.json)."""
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
        resp = self._request_with_retry(
            "PUT",
            rel_path,
            headers=headers,
            body=data,
        )
        if resp.status not in (200, 201):
            raise _CliExit(
                1,
                f"ERROR: Put Blob failed for {self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {resp.status}).",
            )
        return md5_b64

    def put_block(self, rel_path: str, block_id_b64: str, chunk: bytes) -> None:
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
        if resp.status not in (200, 201):
            raise _CliExit(
                1,
                f"ERROR: Put Block failed for {self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {resp.status}).",
            )

    def put_block_from_url(
        self,
        rel_path: str,
        block_id_b64: str,
        *,
        copy_source_url: str,
        source_range: str,
    ) -> None:
        resp = self._request_with_retry(
            "PUT",
            rel_path,
            extra_params=[("comp", "block"), ("blockid", block_id_b64)],
            headers={
                "Content-Length": "0",
                "x-ms-copy-source": copy_source_url,
                "x-ms-source-range": source_range,
            },
            body=b"",
            stop_retry_predicate=_is_source_fetch_failure,
        )
        if resp.status not in (200, 201):
            if _is_source_fetch_failure(resp):
                err_code = (_header_ci(resp.headers, "x-ms-error-code") or "CopySourceError").strip()
                raise _ServerSideCopyError(
                    f"Azure Storage could not fetch source URL for {rel_path} "
                    f"(HTTP {resp.status}, {err_code}; source firewall/VPC policy may block Azure reads)"
                )
            raise _CliExit(
                1,
                f"ERROR: Put Block From URL failed for "
                f"{self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {resp.status}).",
            )

    def put_block_list(
        self,
        rel_path: str,
        block_ids_b64: Sequence[str],
        *,
        blob_md5_b64: Optional[str] = None,
        content_type: str,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> None:
        latest_xml = "".join(f"<Latest>{bid}</Latest>" for bid in block_ids_b64)
        xml_bytes = (
            f'<?xml version="1.0" encoding="utf-8"?><BlockList>{latest_xml}</BlockList>'
        ).encode("utf-8")
        headers: Dict[str, str] = {
            "Content-Type": "application/xml",
            "Content-Length": str(len(xml_bytes)),
            "x-ms-blob-content-type": content_type,
        }
        if blob_md5_b64 is not None:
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
        if resp.status not in (200, 201):
            raise _CliExit(
                1,
                f"ERROR: Put Block List failed for {self.target_sas.blob_base_url(self.hyperscaler, self.run_id, rel_path)} "
                f"(HTTP {resp.status}).",
            )


# ---------------------------------------------------------------------------
# Verification & 4-Phase Atomic Transfer Orchestrator
# ---------------------------------------------------------------------------


def _verify_manifest_checksum(
    rel_path: str,
    manifest_checksum: Optional[Mapping[str, str]],
    computed_md5_b64: str,
    computed_md5_hex: str,
    computed_sha256: str,
) -> None:
    if not manifest_checksum:
        return
    algo = manifest_checksum["algorithm"]
    expected = manifest_checksum["value"].strip()
    if algo in ("sha256", "sha256_full_object"):
        if not _sha256_matches(computed_sha256, expected):
            raise _CliExit(
                1,
                f"ERROR: Checksum mismatch ({algo}) for {rel_path}: "
                f"expected {expected}, computed {computed_sha256.lower()}.",
            )
    elif algo == "content_md5":
        if computed_md5_b64 != expected and computed_md5_hex.lower() != expected.lower():
            raise _CliExit(
                1,
                f"ERROR: Checksum mismatch (content_md5) for {rel_path}: "
                f"expected {expected}, computed {computed_md5_b64}.",
            )


def _verify_source_metadata_checksum(
    rel_path: str,
    manifest_checksum: Optional[Mapping[str, str]],
    source_meta: SourceObjectMeta,
    source_kind: str,
) -> None:
    """Verify zero-download cloud object metadata checksums against manifest.json before copy."""
    if not manifest_checksum or source_kind == "local":
        return
    algo = manifest_checksum["algorithm"]
    expected = manifest_checksum["value"].strip()
    if algo == "content_md5":
        if source_meta.content_md5 is None:
            raise _CliExit(
                1,
                f"ERROR: Source metadata missing content_md5 for {rel_path} "
                f"(manifest expects {expected}).",
            )
        if not _md5_matches(source_meta.content_md5, expected):
            raise _CliExit(
                1,
                f"ERROR: Source metadata checksum mismatch (content_md5) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.content_md5}.",
            )
    elif algo == "sha256_full_object":
        if source_meta.sha256_full_object is None:
            raise _CliExit(
                1,
                f"ERROR: Source metadata missing sha256_full_object for {rel_path}.",
            )
        if not _sha256_matches(source_meta.sha256_full_object, expected):
            raise _CliExit(
                1,
                f"ERROR: Source metadata checksum mismatch (sha256_full_object) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.sha256_full_object}.",
            )
    elif algo == "sha256_composite":
        if source_meta.sha256_composite is None:
            raise _CliExit(
                1,
                f"ERROR: Source metadata missing sha256_composite for {rel_path}.",
            )
        if source_meta.sha256_composite.strip() != expected:
            raise _CliExit(
                1,
                f"ERROR: Source metadata checksum mismatch (sha256_composite) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.sha256_composite}.",
            )
    elif algo == "etag":
        if expected.lower() != "unavailable":
            if source_meta.etag is None:
                raise _CliExit(1, f"ERROR: Source metadata missing etag for {rel_path}.")
            if source_meta.etag.strip('"').lower() != expected.strip('"').lower():
                raise _CliExit(
                    1,
                    f"ERROR: Source metadata checksum mismatch (etag) for {rel_path}: "
                    f"expected {expected}, source reported {source_meta.etag}.",
                )
    elif algo == "crc32c":
        if source_meta.crc32c is None:
            raise _CliExit(1, f"ERROR: Source metadata missing crc32c for {rel_path}.")
        if source_meta.crc32c.strip() != expected:
            raise _CliExit(
                1,
                f"ERROR: Source metadata checksum mismatch (crc32c) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.crc32c}.",
            )
    elif algo == "sha256":
        if source_meta.sha256_full_object is not None and not _sha256_matches(
            source_meta.sha256_full_object, expected
        ):
            raise _CliExit(
                1,
                f"ERROR: Source metadata checksum mismatch (sha256) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.sha256_full_object}.",
            )


def _expected_source_md5_b64(
    source_meta: Optional[SourceObjectMeta],
    manifest_checksum: Optional[Mapping[str, str]],
) -> Optional[str]:
    if source_meta is not None and source_meta.content_md5:
        norm = _normalize_md5_b64(source_meta.content_md5)
        if norm is not None:
            return norm
    if manifest_checksum:
        algo = manifest_checksum.get("algorithm")
        val = (manifest_checksum.get("value") or "").strip()
        if algo == "content_md5":
            norm = _normalize_md5_b64(val)
            if norm is not None:
                return norm
        if algo == "etag":
            clean_exp = val.strip('"')
            if len(clean_exp) == 32 and all(c in "0123456789abcdefABCDEF" for c in clean_exp):
                if source_meta is not None and source_meta.etag:
                    clean_src = source_meta.etag.strip().strip('"')
                    if clean_src.lower() == clean_exp.lower():
                        return base64.b64encode(bytes.fromhex(clean_src)).decode("ascii")
                elif source_meta is None:
                    return base64.b64encode(bytes.fromhex(clean_exp)).decode("ascii")
    return None


def _verified_source_metadata_tags(
    source_meta: Optional[SourceObjectMeta],
    manifest_checksum: Optional[Mapping[str, str]],
) -> Dict[str, str]:
    """Build x-ms-meta-ico_* tags strictly from checksums corroborated by verified source metadata."""
    if source_meta is None:
        return {}
    tags: Dict[str, str] = {}
    if source_meta.sha256_full_object:
        sha_hex = _normalize_sha256_hex(source_meta.sha256_full_object)
        if sha_hex:
            tags["ico_sha256"] = sha_hex
    if source_meta.sha256_composite and source_meta.sha256_composite.strip():
        tags["ico_sha256_composite"] = source_meta.sha256_composite.strip()
    if source_meta.crc32c and source_meta.crc32c.strip():
        tags["ico_crc32c"] = source_meta.crc32c.strip()
    algo = manifest_checksum.get("algorithm") if manifest_checksum else None
    if algo == "etag" and source_meta.etag and source_meta.etag.strip():
        tags["ico_etag"] = source_meta.etag.strip().strip('"')
    if tags:
        tags["ico_checksum_verified"] = "true"
    return tags


def _is_remote_cloud_blob_verified(
    remote: RemoteBlobInfo,
    *,
    role: str,
    expected_bytes: int,
    manifest_checksum: Optional[Mapping[str, str]],
    source_meta: Optional[SourceObjectMeta],
    source_kind: str,
    expected_md5_b64: Optional[str],
) -> Tuple[bool, str, Optional[str]]:
    """Verify an existing ADLS Gen2 blob via HEAD for cloud skip-verified resume.

    NEVER skips on existence, byte length alone, or unverified metadata.
    Returns ``(ok, verification_method, computed_sha256)``.
    """
    if remote.content_length != expected_bytes:
        return False, "", None

    meta_verified = remote.metadata.get("ico_checksum_verified", "").lower() == "true"
    verified_sha256 = remote.metadata.get("ico_sha256") if meta_verified else None

    if expected_bytes == 0:
        if remote.content_md5 is not None and remote.content_md5 == _EMPTY_MD5_B64:
            return True, "head_bytes_and_content_md5", _EMPTY_SHA256_HEX
        return False, "", None

    # Auxiliary artifacts must always supply a verified computed_sha256.
    if role == "auxiliary":
        if (
            expected_md5_b64 is not None
            and remote.content_md5 is not None
            and remote.content_md5 == expected_md5_b64
            and meta_verified
            and verified_sha256
        ):
            return True, "head_bytes_and_content_md5", verified_sha256
        return False, "", None

    algo = manifest_checksum.get("algorithm") if manifest_checksum else None
    expected_val = (manifest_checksum.get("value") or "").strip() if manifest_checksum else ""

    if _requires_streaming_for_checksum(manifest_checksum, source_meta, source_kind, expected_bytes):
        if not meta_verified or remote.content_md5 is None:
            return False, "", None
        if expected_md5_b64 is not None and remote.content_md5 != expected_md5_b64:
            return False, "", None
        expected_hex = _normalize_sha256_hex(expected_val)
        if expected_hex and remote.metadata.get("ico_sha256", "").lower() == expected_hex:
            return True, "head_bytes_and_verified_meta_sha256", expected_hex
        return False, "", None

    if expected_md5_b64 is not None:
        if remote.content_md5 is not None and remote.content_md5 == expected_md5_b64:
            return True, "head_bytes_and_content_md5", verified_sha256
        return False, "", None

    if not meta_verified:
        return False, "", None

    if algo in ("sha256", "sha256_full_object") and expected_val:
        expected_hex = _normalize_sha256_hex(expected_val)
        if expected_hex and remote.metadata.get("ico_sha256", "").lower() == expected_hex:
            return True, "head_bytes_and_verified_meta_sha256", expected_hex
    elif algo == "sha256_composite" and expected_val:
        if remote.metadata.get("ico_sha256_composite", "") == expected_val:
            return True, "head_bytes_and_verified_meta_sha256_composite", verified_sha256
    elif algo == "crc32c" and expected_val:
        if remote.metadata.get("ico_crc32c", "") == expected_val:
            return True, "head_bytes_and_verified_meta_crc32c", verified_sha256
    elif algo == "etag" and expected_val:
        if remote.metadata.get("ico_etag", "").strip('"').lower() == expected_val.strip('"').lower():
            return True, "head_bytes_and_verified_meta_etag", verified_sha256

    return False, "", None


def _requires_streaming_for_checksum(
    manifest_checksum: Optional[Mapping[str, str]],
    source_meta: Optional[SourceObjectMeta],
    source_kind: str,
    expected_bytes: int,
) -> bool:
    """Return True when a cloud object declares sha256 without source sha256_full_object metadata."""
    if source_kind == "local" or not manifest_checksum or expected_bytes == 0:
        return False
    return (
        manifest_checksum.get("algorithm") == "sha256"
        and (source_meta is None or source_meta.sha256_full_object is None)
    )


def _server_side_verification_method(
    algo: Optional[str], *, head_supported: bool, md5_verified: bool
) -> str:
    if head_supported:
        if algo == "content_md5":
            return (
                "source_content_md5_and_head_bytes_and_content_md5"
                if md5_verified
                else "source_content_md5_and_head_bytes"
            )
        if algo in ("sha256_full_object", "sha256_composite", "crc32c"):
            return (
                f"source_{algo}_and_head_bytes_and_content_md5"
                if md5_verified
                else f"source_{algo}_and_head_bytes"
            )
        if algo == "sha256":
            return (
                "source_sha256_full_object_and_head_bytes_and_content_md5"
                if md5_verified
                else "source_sha256_full_object_and_head_bytes"
            )
        if algo == "etag":
            return (
                "source_etag_and_head_bytes_and_content_md5"
                if md5_verified
                else "source_etag_and_head_bytes"
            )
        return (
            "source_bytes_and_head_bytes_and_content_md5"
            if md5_verified
            else "source_bytes_and_head_bytes"
        )
    if algo == "content_md5":
        return (
            "source_content_md5_and_put_block_from_url_md5"
            if md5_verified
            else "source_content_md5_and_put_block_from_url"
        )
    if algo in ("sha256_full_object", "sha256_composite", "etag", "crc32c"):
        return f"source_{algo}_and_put_block_from_url"
    if algo == "sha256":
        return "source_sha256_full_object_and_put_block_from_url"
    return "source_bytes_and_put_block_from_url"


def _streaming_verification_method(algo: Optional[str], *, head_supported: bool) -> str:
    suffix = "head_content_md5" if head_supported else "put_content_md5"
    if algo == "content_md5":
        return f"stream_content_md5_and_{suffix}"
    if algo in ("sha256", "sha256_full_object", None):
        return f"stream_sha256_and_{suffix}"
    return f"source_{algo}_and_stream_sha256_and_{suffix}"


def _hash_stream(chunks: Iterable[bytes]) -> Tuple[int, str, str, str]:
    md5_h = hashlib.md5()
    sha_h = hashlib.sha256()
    total = 0
    for chunk in chunks:
        if chunk:
            md5_h.update(chunk)
            sha_h.update(chunk)
            total += len(chunk)
    return (
        total,
        base64.b64encode(md5_h.digest()).decode("ascii"),
        md5_h.hexdigest(),
        sha_h.hexdigest(),
    )


def _transfer_single_file(
    *,
    client: AzureBlobTargetClient,
    rel_path: str,
    role: str,
    dataset_name: Optional[str],
    expected_bytes: int,
    manifest_checksum: Optional[Dict[str, str]],
    chunk_provider: Any,
    block_size_bytes: int,
    source_kind: str = "local",
    source_meta: Optional[SourceObjectMeta] = None,
    copy_source_url_provider: Any = None,
    copy_block_size_bytes: int = DEFAULT_COPY_BLOCK_SIZE_MB * 1024 * 1024,
) -> Dict[str, Any]:
    """Transfer or skip-verify one file, returning its verified transfer_receipt.json entry."""
    content_type = _guess_content_type(rel_path)
    algo = manifest_checksum["algorithm"] if manifest_checksum else None
    expected_md5_b64 = _expected_source_md5_b64(source_meta, manifest_checksum)

    # 1. Under rcw (HEAD supported), attempt skip-verified resume (NEVER skip on existence or size alone)
    if client.head_supported:
        remote = client.head_blob(rel_path)
        if remote is not None and remote.content_length == expected_bytes:
            if source_kind == "local":
                if remote.content_md5 is not None:
                    local_bytes, local_md5_b64, local_md5_hex, local_sha256 = _hash_stream(
                        chunk_provider()
                    )
                    if local_bytes != expected_bytes:
                        raise _CliExit(
                            1,
                            f"ERROR: Source byte count mismatch for {rel_path}: "
                            f"expected {expected_bytes}, read {local_bytes}.",
                        )
                    _verify_manifest_checksum(
                        rel_path, manifest_checksum, local_md5_b64, local_md5_hex, local_sha256
                    )
                    if remote.content_md5 == local_md5_b64:
                        return {
                            "path": rel_path,
                            "role": role,
                            "dataset": dataset_name,
                            "bytes": expected_bytes,
                            "transport": "skipped_verified",
                            "manifest_checksum": manifest_checksum,
                            "target_content_md5": remote.content_md5,
                            "computed_sha256": local_sha256,
                            "verification_method": "head_bytes_and_content_md5",
                            "verified": True,
                        }
            else:
                verified_ok, verify_method, verified_sha256 = _is_remote_cloud_blob_verified(
                    remote,
                    role=role,
                    expected_bytes=expected_bytes,
                    manifest_checksum=manifest_checksum,
                    source_meta=source_meta,
                    source_kind=source_kind,
                    expected_md5_b64=expected_md5_b64,
                )
                if verified_ok:
                    return {
                        "path": rel_path,
                        "role": role,
                        "dataset": dataset_name,
                        "bytes": expected_bytes,
                        "transport": "skipped_verified",
                        "manifest_checksum": manifest_checksum,
                        "target_content_md5": remote.content_md5,
                        "computed_sha256": verified_sha256,
                        "verification_method": verify_method,
                        "verified": True,
                    }

    # 2. Zero-byte files commit cleanly via single empty Put Blob (zero source bytes needed)
    if expected_bytes == 0:
        if source_kind == "local":
            actual_bytes, computed_md5_b64, computed_md5_hex, computed_sha256 = _hash_stream(
                chunk_provider()
            )
            if actual_bytes != 0:
                raise _CliExit(
                    1,
                    f"ERROR: Source byte count mismatch for {rel_path}: expected 0, read {actual_bytes}.",
                )
        else:
            computed_md5_b64 = _EMPTY_MD5_B64
            computed_md5_hex = hashlib.md5(b"").hexdigest()
            computed_sha256 = _EMPTY_SHA256_HEX
        _verify_manifest_checksum(
            rel_path, manifest_checksum, computed_md5_b64, computed_md5_hex, computed_sha256
        )
        empty_meta: Dict[str, str] = {
            "ico_sha256": computed_sha256,
            "ico_checksum_verified": "true",
        }
        client.put_blob(rel_path, b"", content_type=content_type, metadata=empty_meta)
        transport_used = "put_blob_empty"
    elif copy_source_url_provider is not None and not _requires_streaming_for_checksum(
        manifest_checksum, source_meta, source_kind, expected_bytes
    ):
        # 3a. Server-side copy via chunked Put Block From URL + Put Block List (zero Cloud Shell disk)
        copy_source_url = copy_source_url_provider()
        if copy_source_url is None:
            raise _ServerSideCopyError("Source adapter did not provide a signed copy URL.")
        num_blocks = (expected_bytes + copy_block_size_bytes - 1) // copy_block_size_bytes
        if num_blocks > 50000:
            raise _CliExit(
                1,
                f"ERROR: File {rel_path} exceeds Azure Blob 50,000-block limit at "
                f"{copy_block_size_bytes // (1024 * 1024)} MiB copy block size; "
                "increase --copy-block-size-mb.",
            )
        block_ids: List[str] = []
        offset = 0
        block_index = 0
        while offset < expected_bytes:
            end = min(offset + copy_block_size_bytes - 1, expected_bytes - 1)
            block_id_b64 = base64.b64encode(
                f"blk-{block_index:08d}".encode("ascii")
            ).decode("ascii")
            client.put_block_from_url(
                rel_path,
                block_id_b64,
                copy_source_url=copy_source_url,
                source_range=f"bytes={offset}-{end}",
            )
            block_ids.append(block_id_b64)
            offset = end + 1
            block_index += 1

        verified_meta = _verified_source_metadata_tags(source_meta, manifest_checksum)
        client.put_block_list(
            rel_path,
            block_ids,
            blob_md5_b64=expected_md5_b64,
            content_type=content_type,
            metadata=verified_meta or None,
        )

        # Post-copy verification for server-side copy
        if client.head_supported:
            post = client.head_blob(rel_path)
            if post is None:
                raise _CliExit(
                    1,
                    f"ERROR: Post-copy HEAD verification failed: {rel_path} not found at target.",
                )
            if post.content_length != expected_bytes:
                raise _CliExit(
                    1,
                    f"ERROR: Post-copy Content-Length mismatch for {rel_path}: "
                    f"expected {expected_bytes}, target reported {post.content_length}.",
                )
            if expected_md5_b64 is not None:
                if post.content_md5 is None:
                    raise _CliExit(
                        1,
                        f"ERROR: Post-copy HEAD verification failed for {rel_path}: "
                        f"target omitted Content-MD5 (expected {expected_md5_b64}).",
                    )
                if post.content_md5 != expected_md5_b64:
                    raise _CliExit(
                        1,
                        f"ERROR: Post-copy Content-MD5 mismatch for {rel_path}: "
                        f"expected {expected_md5_b64}, target reported {post.content_md5}.",
                    )
            target_md5 = post.content_md5
            md5_verified = expected_md5_b64 is not None and post.content_md5 == expected_md5_b64
            verification_method = _server_side_verification_method(
                algo, head_supported=True, md5_verified=md5_verified
            )
        else:
            target_md5 = expected_md5_b64
            verification_method = _server_side_verification_method(
                algo, head_supported=False, md5_verified=expected_md5_b64 is not None
            )

        return {
            "path": rel_path,
            "role": role,
            "dataset": dataset_name,
            "bytes": expected_bytes,
            "transport": "put_block_from_url",
            "manifest_checksum": manifest_checksum,
            "target_content_md5": target_md5,
            "computed_sha256": None,
            "verification_method": verification_method,
            "verified": True,
        }
    else:
        # 3b. Bounded-RAM streaming Put Block + Put Block List
        md5_h = hashlib.md5()
        sha_h = hashlib.sha256()
        total_read = 0
        block_ids = []
        block_index = 0
        for chunk in _rechunk_stream(chunk_provider(), block_size_bytes):
            if not chunk:
                continue
            if block_index >= 50000:
                raise _CliExit(
                    1,
                    f"ERROR: File {rel_path} exceeds Azure Blob 50,000-block limit at "
                    f"{block_size_bytes // (1024 * 1024)} MiB block size; increase --block-size-mb.",
                )
            md5_h.update(chunk)
            sha_h.update(chunk)
            total_read += len(chunk)
            block_id_b64 = base64.b64encode(
                f"blk-{block_index:08d}".encode("ascii")
            ).decode("ascii")
            client.put_block(rel_path, block_id_b64, chunk)
            block_ids.append(block_id_b64)
            block_index += 1

        if total_read != expected_bytes:
            raise _CliExit(
                1,
                f"ERROR: Source byte count mismatch for {rel_path}: "
                f"expected {expected_bytes}, read {total_read}.",
            )
        computed_md5_b64 = base64.b64encode(md5_h.digest()).decode("ascii")
        computed_md5_hex = md5_h.hexdigest()
        computed_sha256 = sha_h.hexdigest()
        # Verify manifest checksum BEFORE committing Put Block List
        _verify_manifest_checksum(
            rel_path, manifest_checksum, computed_md5_b64, computed_md5_hex, computed_sha256
        )
        stream_meta = _verified_source_metadata_tags(source_meta, manifest_checksum)
        stream_meta["ico_sha256"] = computed_sha256
        stream_meta["ico_checksum_verified"] = "true"
        client.put_block_list(
            rel_path,
            block_ids,
            blob_md5_b64=computed_md5_b64,
            content_type=content_type,
            metadata=stream_meta,
        )
        transport_used = "stream_put_block"

    # 4. Post-upload verification for Put Blob (empty) and streaming Put Block
    if client.head_supported:
        post = client.head_blob(rel_path)
        if post is None:
            raise _CliExit(
                1,
                f"ERROR: Post-upload HEAD verification failed: {rel_path} not found at target.",
            )
        if post.content_length != expected_bytes:
            raise _CliExit(
                1,
                f"ERROR: Post-upload Content-Length mismatch for {rel_path}: "
                f"expected {expected_bytes}, target reported {post.content_length}.",
            )
        if post.content_md5 is None:
            raise _CliExit(
                1,
                f"ERROR: Post-upload HEAD verification failed for {rel_path}: "
                f"target omitted Content-MD5 (expected {computed_md5_b64}).",
            )
        if post.content_md5 != computed_md5_b64:
            raise _CliExit(
                1,
                f"ERROR: Post-upload Content-MD5 mismatch for {rel_path}: "
                f"expected {computed_md5_b64}, target reported {post.content_md5}.",
            )
        target_md5 = post.content_md5
        verification_method = _streaming_verification_method(algo, head_supported=True)
    else:
        target_md5 = computed_md5_b64
        verification_method = _streaming_verification_method(algo, head_supported=False)

    return {
        "path": rel_path,
        "role": role,
        "dataset": dataset_name,
        "bytes": expected_bytes,
        "transport": transport_used,
        "manifest_checksum": manifest_checksum,
        "target_content_md5": target_md5,
        "computed_sha256": computed_sha256,
        "verification_method": verification_method,
        "verified": True,
    }


def _summarize_run_transport(
    data_receipt_files: Sequence[Mapping[str, Any]], *, default_transport: str
) -> str:
    transports = {
        str(f["transport"])
        for f in data_receipt_files
        if f.get("transport") in ("put_block_from_url", "stream_put_block")
    }
    if not transports:
        return default_transport
    if len(transports) == 1:
        return next(iter(transports))
    return "mixed"


def detect_cloud_shell(rt: Any) -> Optional[str]:
    """Detect whether the script is running inside AWS, Azure, or GCP Cloud Shell."""
    aws_exec = (rt.getenv("AWS_EXECUTION_ENV") or "").strip().lower()
    aws_cs = (rt.getenv("AWS_CLOUDSHELL") or "").strip().lower()
    if aws_exec.startswith("cloudshell") or aws_cs in ("1", "true", "yes"):
        return "AWS CloudShell"

    az_ua = (rt.getenv("AZURE_HTTP_USER_AGENT") or "").strip().lower()
    az_acc = (rt.getenv("ACC_CLOUD") or "").strip()
    az_ps = (rt.getenv("AZUREPS_HOST_ENVIRONMENT") or "").strip().lower()
    if "cloud-shell" in az_ua or bool(az_acc) or "cloud-shell" in az_ps:
        return "Azure Cloud Shell"

    gcp_cs = (rt.getenv("CLOUD_SHELL") or "").strip().lower()
    gcp_devshell = (rt.getenv("DEVSHELL_PROJECT_ID") or "").strip()
    gcp_alt = (rt.getenv("GOOGLE_CLOUD_SHELL") or "").strip().lower()
    if gcp_cs in ("1", "true", "yes") or bool(gcp_devshell) or gcp_alt in ("1", "true", "yes"):
        return "GCP Cloud Shell"

    return None


def _check_cloud_shell_streaming_guard(
    *,
    total_bytes: int,
    args: argparse.Namespace,
    rt: Any,
    logger: _Logger,
) -> None:
    """Warn (and require TTY confirmation) when streaming > 5 GiB inside a Cloud Shell."""
    if total_bytes <= CLOUD_SHELL_STREAM_WARN_BYTES:
        return
    cloud_shell = detect_cloud_shell(rt)
    if not cloud_shell:
        return
    gib = total_bytes / float(1024 * 1024 * 1024)
    logger.info(
        f"WARNING: Detected {cloud_shell} with streaming transfer size {gib:.2f} GiB "
        "(> 5 GiB threshold). Streaming large transfers through Cloud Shell carries a high "
        "session/idle timeout risk. Recommended alternatives: run ico_push.sh from a local "
        "workstation, enable server-side copy (unblock source URL fetch or use keyless signing), "
        "or use Intellibold-initiated Pull (ico-bridge pull)."
    )
    if rt.is_tty() and not args.non_interactive:
        if not _confirm_gate_tty(
            f"Continue streaming {gib:.2f} GiB inside {cloud_shell} despite timeout risk? [y/N]: ",
            rt,
        ):
            raise _CliExit(
                2,
                f"ERROR: Transfer aborted by user due to {cloud_shell} > 5 GiB streaming timeout risk.",
            )
    else:
        raise _CliExit(
            2,
            f"ERROR: Refusing to stream {gib:.2f} GiB (> 5 GiB threshold) inside {cloud_shell} "
            "in non-interactive / non-TTY mode due to session/idle timeout risk. "
            "Run from a local workstation, enable server-side copy (e.g. --gcs-sign-sa), "
            "use Intellibold-initiated Pull (ico-bridge pull), or confirm interactively in a TTY.",
        )


def execute_transfer(
    *,
    source_adapter: SourceAdapter,
    manifest_bytes: bytes,
    validated: Dict[str, Any],
    acknowledged_gates: Dict[str, bool],
    target_sas: TargetSas,
    args: argparse.Namespace,
    rt: Any,
    logger: _Logger,
) -> int:
    """Execute pre-flight verification (and 4-phase atomic upload unless --dry-run)."""
    started_at = rt.utc_now()
    hyperscaler = validated["hyperscaler"]
    run_id = validated["run_id"]
    block_size_bytes = int(args.block_size_mb) * 1024 * 1024
    copy_block_size_bytes = int(args.copy_block_size_mb) * 1024 * 1024
    use_server_side = bool(source_adapter.supports_server_side_copy)

    if args.require_server_side and not use_server_side:
        raise _CliExit(
            2,
            f"ERROR: --require-server-side is set, but source ({source_adapter.source_uri}) "
            "does not support server-side Put Block From URL copy.",
        )

    # Pre-flight source existence, declared byte size, and cloud metadata checksum validation
    dataset_files = validated["dataset_files"]
    source_metas: Dict[str, SourceObjectMeta] = {}
    streaming_checksum_paths: set = set()
    for entry in dataset_files:
        meta = source_adapter.stat_object(entry["path"])
        if meta.size != entry["bytes"]:
            raise _CliExit(
                1,
                f"ERROR: Source file byte mismatch for {entry['path']}: "
                f"manifest declares {entry['bytes']} bytes, source has {meta.size} bytes.",
            )
        _verify_source_metadata_checksum(
            entry["path"], entry["checksum"], meta, source_adapter.source_kind
        )
        if _requires_streaming_for_checksum(
            entry["checksum"], meta, source_adapter.source_kind, entry["bytes"]
        ):
            streaming_checksum_paths.add(entry["path"])
        source_metas[entry["path"]] = meta

    if args.require_server_side and streaming_checksum_paths:
        raise _CliExit(
            2,
            "ERROR: --require-server-side is set, but server-side copy cannot verify "
            "manifest sha256 checksum without source sha256_full_object metadata for: "
            f"{', '.join(sorted(streaming_checksum_paths))}.",
        )

    auxiliary_sizes: Dict[str, int] = {}
    for aux_path in validated["auxiliary_paths"]:
        aux_meta = source_adapter.stat_object(aux_path)
        source_metas[aux_path] = aux_meta
        auxiliary_sizes[aux_path] = aux_meta.size

    client = AzureBlobTargetClient(
        target_sas=target_sas,
        hyperscaler=hyperscaler,
        run_id=run_id,
        rt=rt,
        logger=logger,
        max_retries=args.max_retries,
    )
    client.probe_head_capability()
    sas_perm_mode = "rcw" if client.head_supported else "cw"
    if not use_server_side:
        resolved_transport = "stream_put_block"
    elif streaming_checksum_paths:
        has_server_side_files = any(
            e["bytes"] > 0 and e["path"] not in streaming_checksum_paths for e in dataset_files
        )
        resolved_transport = "mixed" if has_server_side_files else "stream_put_block"
    else:
        resolved_transport = "put_block_from_url"
    total_dataset_bytes = sum(e["bytes"] for e in dataset_files)
    total_aux_bytes = sum(auxiliary_sizes.values())
    total_data_bytes = total_dataset_bytes + total_aux_bytes
    cloud_shell_guard_checked = False

    if not use_server_side:
        _check_cloud_shell_streaming_guard(
            total_bytes=total_data_bytes, args=args, rt=rt, logger=logger
        )
        cloud_shell_guard_checked = True
    else:
        planned_stream_bytes = (
            sum(e["bytes"] for e in dataset_files if e["path"] in streaming_checksum_paths)
            + total_aux_bytes
        )
        _check_cloud_shell_streaming_guard(
            total_bytes=planned_stream_bytes, args=args, rt=rt, logger=logger
        )
        if planned_stream_bytes > CLOUD_SHELL_STREAM_WARN_BYTES:
            cloud_shell_guard_checked = True

    if args.dry_run:
        logger.info(
            f"DRY-RUN OK: source={source_adapter.source_uri} "
            f"target={target_sas.run_base_url(hyperscaler, run_id)} "
            f"transport={resolved_transport} sas_mode={sas_perm_mode} "
            f"datasets={len(dataset_files)} ({total_dataset_bytes} bytes) "
            f"auxiliary={len(auxiliary_sizes)} ({total_aux_bytes} bytes)"
        )
        return 0

    receipt_files: List[Dict[str, Any]] = []
    data_receipt_files: List[Dict[str, Any]] = []

    def _transfer_with_fallback(
        *,
        rel_path: str,
        role: str,
        dataset_name: Optional[str],
        expected_bytes: int,
        manifest_checksum: Optional[Dict[str, str]],
    ) -> Dict[str, Any]:
        nonlocal use_server_side, cloud_shell_guard_checked
        chunk_provider = lambda p=rel_path, sz=expected_bytes: source_adapter.iter_chunks(
            p, block_size_bytes, expected_size=sz
        )
        if use_server_side and rel_path not in streaming_checksum_paths:
            try:
                return _transfer_single_file(
                    client=client,
                    rel_path=rel_path,
                    role=role,
                    dataset_name=dataset_name,
                    expected_bytes=expected_bytes,
                    manifest_checksum=manifest_checksum,
                    chunk_provider=chunk_provider,
                    block_size_bytes=block_size_bytes,
                    source_kind=source_adapter.source_kind,
                    source_meta=source_metas[rel_path],
                    copy_source_url_provider=lambda p=rel_path: source_adapter.get_copy_source_url(p),
                    copy_block_size_bytes=copy_block_size_bytes,
                )
            except _ServerSideCopyError as exc:
                if args.require_server_side:
                    raise _CliExit(
                        2,
                        f"ERROR: Server-side Put Block From URL failed and --require-server-side "
                        f"prohibits streaming fallback: {exc.reason}",
                    )
                use_server_side = False
                logger.info(
                    f"WARNING: Server-side Put Block From URL blocked ({exc.reason}); "
                    "automatic fallback to zero-disk in-memory streaming Put Block."
                )
                if not cloud_shell_guard_checked:
                    _check_cloud_shell_streaming_guard(
                        total_bytes=total_data_bytes, args=args, rt=rt, logger=logger
                    )
                    cloud_shell_guard_checked = True
        elif use_server_side and rel_path in streaming_checksum_paths:
            logger.info(
                f"INFO: Routing {rel_path} to zero-disk in-memory streaming Put Block "
                "to verify manifest sha256 checksum (source metadata lacks sha256_full_object)."
            )
        return _transfer_single_file(
            client=client,
            rel_path=rel_path,
            role=role,
            dataset_name=dataset_name,
            expected_bytes=expected_bytes,
            manifest_checksum=manifest_checksum,
            chunk_provider=chunk_provider,
            block_size_bytes=block_size_bytes,
            source_kind=source_adapter.source_kind,
            source_meta=source_metas[rel_path],
            copy_source_url_provider=None,
            copy_block_size_bytes=copy_block_size_bytes,
        )

    # Phase 1: All datasets[].files[]
    for entry in dataset_files:
        rec = _transfer_with_fallback(
            rel_path=entry["path"],
            role="dataset",
            dataset_name=entry["dataset"],
            expected_bytes=entry["bytes"],
            manifest_checksum=entry["checksum"],
        )
        receipt_files.append(rec)
        data_receipt_files.append(rec)

    # Phase 2: Always stream auxiliary handoff.artifacts (excluding manifest.json) so computed_sha256 is populated
    for aux_path in validated["auxiliary_paths"]:
        aux_size = auxiliary_sizes[aux_path]
        rec = _transfer_single_file(
            client=client,
            rel_path=aux_path,
            role="auxiliary",
            dataset_name=None,
            expected_bytes=aux_size,
            manifest_checksum=None,
            chunk_provider=lambda p=aux_path, sz=aux_size: source_adapter.iter_chunks(
                p, block_size_bytes, expected_size=sz
            ),
            block_size_bytes=block_size_bytes,
            source_kind=source_adapter.source_kind,
            source_meta=source_metas[aux_path],
            copy_source_url_provider=None,
            copy_block_size_bytes=copy_block_size_bytes,
        )
        receipt_files.append(rec)

    # Phase 3: manifest.json unchanged (schema_version: "2.0") from already-validated bytes
    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()

    def _manifest_chunks() -> Iterator[bytes]:
        for offset in range(0, len(manifest_bytes), block_size_bytes):
            yield manifest_bytes[offset : offset + block_size_bytes]

    manifest_rec = _transfer_single_file(
        client=client,
        rel_path="manifest.json",
        role="manifest",
        dataset_name=None,
        expected_bytes=len(manifest_bytes),
        manifest_checksum={"algorithm": "sha256", "value": manifest_sha256},
        chunk_provider=_manifest_chunks,
        block_size_bytes=block_size_bytes,
        source_kind="local",
    )
    receipt_files.append(manifest_rec)

    # Phase 4: transfer_receipt.json (schema_version: "1.0") strictly last
    completed_at = rt.utc_now()
    skipped_entries = [f for f in receipt_files if f["transport"] == "skipped_verified"]
    transferred_entries = [f for f in receipt_files if f["transport"] != "skipped_verified"]
    sas_perm_mode = "rcw" if client.head_supported else "cw"
    run_transport = _summarize_run_transport(
        data_receipt_files, default_transport=resolved_transport
    )

    receipt: Dict[str, Any] = {
        "schema_version": RECEIPT_SCHEMA_VERSION,
        "status": "complete",
        "transfer_id": f"tx-{_compact_utc(started_at)}-{run_id}",
        "direction": "customer_push",
        "transport": run_transport,
        "tool": {
            "name": TOOL_NAME,
            "version": TOOL_VERSION,
            "started_at": _iso_utc(started_at),
            "completed_at": _iso_utc(completed_at),
        },
        "run": {
            "manifest_schema_version": validated["schema_version"],
            "manifest_sha256": manifest_sha256,
            "customer_id": validated["customer_id"],
            "hyperscaler": hyperscaler,
            "run_id": run_id,
            "manifest_status": validated["status"],
            "source_mode": validated["source_mode"],
            "commercial_pricing_valid": validated["commercial_pricing_valid"],
            "acknowledged_gates": dict(acknowledged_gates),
        },
        "endpoints": {
            "source_uri": redact_url(source_adapter.source_uri)
            if "://" in source_adapter.source_uri
            else source_adapter.source_uri,
            "target_base_uri": target_sas.base_url,
            "target_run_uri": target_sas.run_base_url(hyperscaler, run_id),
            "target_sas_permissions_mode": sas_perm_mode,
        },
        "totals": {
            "dataset_files": len(dataset_files),
            "auxiliary_files": len(auxiliary_sizes),
            "manifest_files": 1,
            "total_files": len(receipt_files),
            "transferred_files": len(transferred_entries),
            "skipped_verified_files": len(skipped_entries),
            "transferred_bytes": sum(f["bytes"] for f in transferred_entries),
            "skipped_verified_bytes": sum(f["bytes"] for f in skipped_entries),
            "verified_bytes": sum(f["bytes"] for f in receipt_files),
        },
        "files": receipt_files,
        "source_cleanup_not_performed": True,
    }
    receipt_bytes = (json.dumps(receipt, indent=2) + "\n").encode("utf-8")
    receipt_md5 = client.put_blob(
        "transfer_receipt.json", receipt_bytes, content_type="application/json"
    )
    if client.head_supported:
        post_r = client.head_blob("transfer_receipt.json")
        if (
            post_r is None
            or post_r.content_length != len(receipt_bytes)
            or post_r.content_md5 is None
            or post_r.content_md5 != receipt_md5
        ):
            raise _CliExit(
                1,
                "ERROR: Post-upload HEAD verification failed for transfer_receipt.json "
                "(missing or mismatched Content-Length / Content-MD5).",
            )

    if args.receipt_out:
        out_path = Path(args.receipt_out)
        try:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_bytes(receipt_bytes)
        except OSError as exc:
            raise _CliExit(1, f"ERROR: Failed to write local receipt copy to {out_path}: {exc}")

    logger.info(
        f"TRANSFER COMPLETE: target={target_sas.run_base_url(hyperscaler, run_id)} "
        f"files={len(receipt_files)} skipped_verified={len(skipped_entries)} "
        f"verified_bytes={receipt['totals']['verified_bytes']} "
        f"receipt=transfer_receipt.json"
    )
    return 0


# ---------------------------------------------------------------------------
# CLI Argument Parsing
# ---------------------------------------------------------------------------


class _SilentArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:  # type: ignore[override]
        raise _CliExit(2, f"ERROR: {message}")

    def exit(self, status: int = 0, message: Optional[str] = None) -> None:  # type: ignore[override]
        raise _CliExit(status, message.rstrip("\n") if message else None)


def _build_parser() -> argparse.ArgumentParser:
    parser = _SilentArgumentParser(
        prog=TOOL_NAME,
        description=(
            "Push a verified ico-tools v2 run to Intellibold's ADLS Gen2 landing zone. "
            "Never pass raw SAS URLs (?sig=) on the command line."
        ),
    )
    parser.add_argument("--version", action="store_true", help="Print version and exit.")
    parser.add_argument(
        "--source",
        help=(
            "Source v2 run location: local direct-mode directory, Azure Blob URL "
            "(https://<account>.blob.core.windows.net/<container>/<prefix>), AWS S3 URI "
            "(s3://<bucket>/<prefix>), or GCP GCS URI (gs://<bucket>/<prefix>)."
        ),
    )
    parser.add_argument(
        "--source-sas-file",
        help=(
            f"Optional path to a file containing a read-only Azure Blob source SAS URL/token, "
            f"or '-' to read from stdin (alternative: {SOURCE_SAS_ENV_VAR}, active Azure CLI "
            "User Delegation SAS via --as-user --auth-mode login, or hidden TTY prompt)."
        ),
    )
    parser.add_argument(
        "--target-sas-file",
        help=(
            f"Path to a file containing the target ADLS Gen2 SAS URL, or '-' to read from stdin "
            f"(alternative: {TARGET_SAS_ENV_VAR} env var or hidden TTY prompt)."
        ),
    )
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Allow transferring a run with manifest status 'partial'.",
    )
    parser.add_argument(
        "--allow-channel-partner",
        action="store_true",
        help="Allow transferring a Channel Partner / pro-forma run (commercial_pricing_valid: false).",
    )
    parser.add_argument(
        "--non-interactive",
        action="store_true",
        help="Disable interactive prompts; fail fast with exit 2 when confirmation or input is required.",
    )
    parser.add_argument(
        "--require-server-side",
        action="store_true",
        help=(
            "Require server-side Put Block From URL copy; hard-fail with exit 2 instead of "
            "falling back to in-memory streaming Put Block."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate manifest, gates, source files, and target connectivity without uploading data.",
    )
    parser.add_argument(
        "--receipt-out",
        help="Optional local path to write a copy of the verified transfer_receipt.json after completion.",
    )
    parser.add_argument(
        "--block-size-mb",
        type=int,
        default=DEFAULT_BLOCK_SIZE_MB,
        help=f"Streaming Put Block chunk size in MiB (1-{MAX_STREAM_BLOCK_SIZE_MB}; default {DEFAULT_BLOCK_SIZE_MB}).",
    )
    parser.add_argument(
        "--copy-block-size-mb",
        type=int,
        default=DEFAULT_COPY_BLOCK_SIZE_MB,
        help=(
            f"Server-side Put Block From URL chunk size in MiB "
            f"(1-{MAX_COPY_BLOCK_SIZE_MB}; default {DEFAULT_COPY_BLOCK_SIZE_MB})."
        ),
    )
    parser.add_argument(
        "--source-url-expiry-minutes",
        type=int,
        default=DEFAULT_SOURCE_URL_EXPIRY_MINUTES,
        help=(
            f"Short-lived expiry in minutes for minted read-only source URLs "
            f"({MIN_SOURCE_URL_EXPIRY_MINUTES}-{MAX_SOURCE_URL_EXPIRY_MINUTES}; "
            f"default {DEFAULT_SOURCE_URL_EXPIRY_MINUTES})."
        ),
    )
    parser.add_argument(
        "--aws-profile",
        help="Optional AWS CLI profile name for s3:// sources (uses active STS session by default).",
    )
    parser.add_argument(
        "--aws-region",
        help="Optional AWS region for s3:// sources (uses AWS CLI default/env region when omitted).",
    )
    parser.add_argument(
        "--gcs-sign-sa",
        help=(
            "Optional GCP service account email (<GCS_SIGNING_SA>) for keyless V4 signed GET URLs "
            "via gcloud storage sign-url --impersonate-service-account (enables server-side copy "
            "from gs:// sources; when omitted, streams in-memory via gcloud storage cat)."
        ),
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=DEFAULT_MAX_RETRIES,
        help=f"Maximum transient HTTP retry attempts per request (default {DEFAULT_MAX_RETRIES}).",
    )
    return parser


def _run_push(argv: Sequence[str], rt: Any, logger: _Logger) -> int:
    _check_argv_for_raw_sig(argv)

    parser = _build_parser()
    args = parser.parse_args(list(argv))

    if args.version:
        logger.info(f"{TOOL_NAME} {TOOL_VERSION}")
        return 0

    if not args.source:
        raise _CliExit(2, "ERROR: --source is required.")

    if args.target_sas_file == "-" and args.source_sas_file == "-":
        raise _CliExit(
            2,
            "ERROR: Cannot read both --target-sas-file and --source-sas-file from stdin ('-').",
        )

    if args.block_size_mb < 1 or args.block_size_mb > MAX_STREAM_BLOCK_SIZE_MB:
        raise _CliExit(
            2,
            f"ERROR: --block-size-mb must be between 1 and {MAX_STREAM_BLOCK_SIZE_MB}.",
        )
    if args.copy_block_size_mb < 1 or args.copy_block_size_mb > MAX_COPY_BLOCK_SIZE_MB:
        raise _CliExit(
            2,
            f"ERROR: --copy-block-size-mb must be between 1 and {MAX_COPY_BLOCK_SIZE_MB}.",
        )
    if (
        args.source_url_expiry_minutes < MIN_SOURCE_URL_EXPIRY_MINUTES
        or args.source_url_expiry_minutes > MAX_SOURCE_URL_EXPIRY_MINUTES
    ):
        raise _CliExit(
            2,
            f"ERROR: --source-url-expiry-minutes must be between "
            f"{MIN_SOURCE_URL_EXPIRY_MINUTES} and {MAX_SOURCE_URL_EXPIRY_MINUTES}.",
        )
    if args.max_retries < 0:
        raise _CliExit(2, "ERROR: --max-retries must be non-negative.")

    source_adapter = create_source_adapter(args.source, args=args, rt=rt, logger=logger)
    manifest_bytes = source_adapter.read_manifest_bytes()
    validated = parse_and_validate_manifest(manifest_bytes)
    acknowledged_gates = enforce_policy_gates(validated, args, rt, logger)

    target_sas = _resolve_target_sas(args, rt, logger)
    return execute_transfer(
        source_adapter=source_adapter,
        manifest_bytes=manifest_bytes,
        validated=validated,
        acknowledged_gates=acknowledged_gates,
        target_sas=target_sas,
        args=args,
        rt=rt,
        logger=logger,
    )


def main(argv: Sequence[str], runtime: Any = None) -> int:
    rt = runtime if runtime is not None else RealRuntime()
    logger = _Logger()
    try:
        return _run_push(argv, rt, logger)
    except _CliExit as exc:
        if exc.message:
            if exc.code == 0:
                logger.info(exc.message)
            else:
                logger.error(exc.message)
        return exc.code
    except KeyboardInterrupt:
        logger.error("\nInterrupted (Ctrl+C). No transfer_receipt.json was written.")
        return 130


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
# --- END EMBEDDED PYTHON ---
PYEOF
