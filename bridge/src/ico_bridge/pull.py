# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Operator pull orchestration (`ico-bridge pull`) with verified resume and atomic receipt."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import struct
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Protocol, Tuple
from urllib.parse import urlsplit

from ico_bridge import __version__
from ico_bridge.errors import (
    BridgeIntegrityError,
    BridgeUsageError,
    ManifestValidationError,
    PullTransferError,
    ServerSideRequiredError,
)
from ico_bridge.manifest import validate_pull_manifest_gates
from ico_bridge.pull_runtime import DefaultPullRuntime, runtime_getenv, runtime_utc_now
from ico_bridge.pull_sources import (
    AwsS3PullSource,
    AzureBlobSasPullSource,
    GcpGcsPullSource,
    PullSource,
    SourceObjectMeta,
    sanitize_text,
)
from ico_bridge.pull_target import (
    AzureAdlsTargetClient,
    CopySourceBlockedError,
    DEFAULT_BLOCK_SIZE_MB,
    DEFAULT_MAX_RETRIES,
    MAX_STREAM_BLOCK_SIZE_MB,
    RemoteBlobInfo,
    TARGET_SAS_ENV_VAR,
    resolve_target_sas,
)

TRANSFER_RECEIPT_SCHEMA_VERSION = "1.0"
_HASH_CHUNK_SIZE = 1024 * 1024  # 1 MiB streaming chunks
_HEX32_RE = re.compile(r"^[0-9a-fA-F]{32}$")
_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_HTTP_404_RE = re.compile(
    r"(?:\bhttp(?:error)?\s+404\b|\(\s*404\s*\)|\bstatus(?:\s+code)?\s*[:=]?\s*404\b|\b404\s+not\s+found\b|\b404\s*[:\-])",
    re.IGNORECASE,
)
_NON_COMPARABLE_SENTINELS = frozenset({"", "unavailable", "unknown", "none"})


@dataclass(frozen=True)
class PullOptions:
    """Configuration options for `ico-bridge pull`."""

    source: Optional[str] = None
    dest_dir: Optional[Path] = None
    target_sas_file: Optional[str] = None
    target_sas_env: Optional[str] = None
    require_server_side: bool = False
    dry_run: bool = False
    non_interactive: bool = False
    block_size_mb: int = DEFAULT_BLOCK_SIZE_MB
    max_retries: int = DEFAULT_MAX_RETRIES
    aws_role_arn: Optional[str] = None
    aws_external_id: Optional[str] = None
    aws_profile: Optional[str] = None
    aws_region: Optional[str] = None
    aws_session_name: str = "ico-bridge-pull"
    gcp_impersonate_service_account: Optional[str] = None
    gcp_project: Optional[str] = None
    source_sas_file: Optional[str] = None
    source_sas_env: str = "ICO_SOURCE_SAS_URL"
    allow_partial: bool = False
    allow_channel_partner: bool = False
    receipt_out: Optional[Path] = None


@dataclass(frozen=True)
class PullResult:
    """Structured result returned by run_pull()."""

    hyperscaler: str
    run_id: str
    dest_dir: Optional[Path]
    manifest_path: Optional[Path]
    receipt_path: Optional[Path]
    receipt: Dict[str, Any] = field(default_factory=dict)
    destination_uri: str = ""
    dry_run: bool = False
    transport: str = "local_pull"
    sas_mode: str = "local"


@dataclass(frozen=True)
class _FileHashes:
    size: int
    sha256_hex: str
    sha256_b64: str
    md5_hex: str
    md5_b64: str
    crc32c_b64: Optional[str] = None


def _build_crc32c_table() -> Tuple[int, ...]:
    poly = 0x82F63B78
    table: List[int] = []
    for i in range(256):
        crc = i
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ poly
            else:
                crc >>= 1
        table.append(crc)
    return tuple(table)


_CRC32C_TABLE = _build_crc32c_table()


def _update_crc32c(crc: int, data: bytes) -> int:
    table = _CRC32C_TABLE
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc


class PullDestination(Protocol):
    """Destination abstraction so local disk (#6) and ADLS Gen2 (#9) share pull orchestration."""

    @property
    def transport_name(self) -> str: ...

    @property
    def redacted_destination_uri(self) -> str: ...


def _hash_file(path: Path, *, include_crc32c: bool = False) -> _FileHashes:
    sha = hashlib.sha256()
    md5 = hashlib.md5()
    crc = 0xFFFFFFFF
    total = 0
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_HASH_CHUNK_SIZE)
            if not chunk:
                break
            total += len(chunk)
            sha.update(chunk)
            md5.update(chunk)
            if include_crc32c:
                crc = _update_crc32c(crc, chunk)
    sha_digest = sha.digest()
    md5_digest = md5.digest()
    crc_b64 = (
        base64.b64encode(struct.pack(">I", crc ^ 0xFFFFFFFF)).decode("ascii")
        if include_crc32c
        else None
    )
    return _FileHashes(
        size=total,
        sha256_hex=sha_digest.hex(),
        sha256_b64=base64.b64encode(sha_digest).decode("ascii"),
        md5_hex=md5_digest.hex(),
        md5_b64=base64.b64encode(md5_digest).decode("ascii"),
        crc32c_b64=crc_b64,
    )


def _verify_hashes_against_manifest(
    rel_path: str,
    hashes: _FileHashes,
    expected_bytes: Optional[int],
    checksum: Optional[Dict[str, Any]],
) -> Tuple[bool, str, Optional[str]]:
    """Verify byte count and any locally comparable manifest checksum.

    Returns ``(ok, verification_method, error_reason)``.
    """
    if expected_bytes is not None and hashes.size != expected_bytes:
        return (
            False,
            "bytes_mismatch",
            f"Byte count mismatch for {rel_path}: manifest declares {expected_bytes} bytes, "
            f"local file has {hashes.size} bytes.",
        )

    if not isinstance(checksum, dict):
        return True, "bytes+computed_sha256", None

    algo = str(checksum.get("algorithm") or "").strip().lower()
    raw_val = checksum.get("value")
    val = str(raw_val).strip() if raw_val is not None else ""
    if not algo or val.lower() in _NON_COMPARABLE_SENTINELS:
        return True, "bytes+computed_sha256", None

    if algo == "sha256":
        if hashes.sha256_hex.lower() != val.lower():
            return (
                False,
                "sha256_mismatch",
                f"SHA-256 mismatch for {rel_path}: expected {val}, computed {hashes.sha256_hex}.",
            )
        return True, "bytes+sha256", None

    if algo == "sha256_full_object":
        if _HEX64_RE.match(val):
            matched = hashes.sha256_hex.lower() == val.lower()
        else:
            matched = hashes.sha256_b64 == val
        if not matched:
            return (
                False,
                "sha256_full_object_mismatch",
                f"S3 SHA-256 full-object mismatch for {rel_path}: expected {val}, "
                f"computed base64={hashes.sha256_b64} hex={hashes.sha256_hex}.",
            )
        return True, "bytes+sha256_full_object", None

    if algo == "content_md5":
        if _HEX32_RE.match(val):
            matched = hashes.md5_hex.lower() == val.lower()
        else:
            matched = hashes.md5_b64 == val
        if not matched:
            return (
                False,
                "content_md5_mismatch",
                f"Content-MD5 mismatch for {rel_path}: expected {val}, computed {hashes.md5_b64}.",
            )
        return True, "bytes+content_md5", None

    if algo == "etag":
        clean_etag = val.strip('"')
        if _HEX32_RE.match(clean_etag):
            if hashes.md5_hex.lower() != clean_etag.lower():
                return (
                    False,
                    "etag_md5_mismatch",
                    f"Single-part ETag MD5 mismatch for {rel_path}: "
                    f"expected {clean_etag}, computed {hashes.md5_hex}.",
                )
            return True, "bytes+etag_md5", None
        return True, "bytes+computed_sha256", None

    if algo == "crc32c":
        if hashes.crc32c_b64 is None:
            return True, "bytes+computed_sha256(crc32c)", None
        if hashes.crc32c_b64 != val:
            return (
                False,
                "crc32c_mismatch",
                f"CRC32C checksum mismatch for {rel_path}: "
                f"expected {val}, computed {hashes.crc32c_b64}.",
            )
        return True, "bytes+crc32c", None

    if algo == "sha256_composite":
        return True, "bytes+computed_sha256(sha256_composite)", None

    return True, "bytes+computed_sha256", None


def _atomic_write_bytes(target_path: Path, data: bytes) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.name}.ico-pull.tmp"
    try:
        tmp_path.write_bytes(data)
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _resolve_pull_source(options: PullOptions, runtime: Any) -> PullSource:
    source_str = (options.source or "").strip()
    if not source_str:
        has_sas_file = options.source_sas_file is not None
        has_sas_env = bool((runtime_getenv(runtime, options.source_sas_env) or "").strip())
        if has_sas_file or has_sas_env:
            return AzureBlobSasPullSource(
                source_uri=None,
                source_sas_file=options.source_sas_file,
                source_sas_env=options.source_sas_env,
                runtime=runtime,
            )
        raise BridgeUsageError(
            "Missing --source URI (expected s3://..., gs://..., or Azure Blob HTTPS SAS via "
            "--source-sas-file / --source-sas-env)."
        )
    scheme = urlsplit(source_str).scheme.lower()
    if scheme == "s3":
        return AwsS3PullSource(
            source_uri=source_str,
            role_arn=options.aws_role_arn,
            external_id=options.aws_external_id,
            runtime=runtime,
            profile=options.aws_profile,
            region=options.aws_region,
            session_name=options.aws_session_name,
        )
    if scheme == "gs":
        return GcpGcsPullSource(
            source_uri=source_str,
            runtime=runtime,
            impersonate_service_account=options.gcp_impersonate_service_account,
            project=options.gcp_project,
        )
    if scheme in ("https", "http"):
        return AzureBlobSasPullSource(
            source_uri=source_str,
            source_sas_file=options.source_sas_file,
            source_sas_env=options.source_sas_env,
            runtime=runtime,
        )
    raise BridgeUsageError(
        f"Unsupported pull source scheme {scheme!r}; expected 's3', 'gs', or 'https'."
    )


def _is_manifest_not_found_error(exc: PullTransferError, cloud: str) -> bool:
    """Classify remote not-found errors when fetching manifest.json without catching auth/network errors."""
    msg = str(exc)
    msg_lower = msg.lower()
    if "sts assume-role" in msg_lower:
        return False

    cloud_lower = (cloud or "").strip().lower()
    if cloud_lower == "azure":
        return "blobnotfound" in msg_lower or _HTTP_404_RE.search(msg) is not None
    if cloud_lower == "aws":
        return (
            "nosuchkey" in msg_lower
            or "does not exist" in msg_lower
            or _HTTP_404_RE.search(msg) is not None
        )
    if cloud_lower == "gcp":
        return (
            "matched no objects" in msg_lower
            or "not found" in msg_lower
            or "notfound" in msg_lower
            or "no such object" in msg_lower
            or _HTTP_404_RE.search(msg) is not None
        )
    return _HTTP_404_RE.search(msg) is not None or "not found" in msg_lower


def _iso_utc(dt: Any) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _validate_pull_destination_options(options: PullOptions) -> bool:
    """Validate destination flags and return True if target is ADLS Gen2, False for local --dest-dir."""
    if options.block_size_mb < 1 or options.block_size_mb > MAX_STREAM_BLOCK_SIZE_MB:
        raise BridgeUsageError(
            f"--block-size-mb must be between 1 and {MAX_STREAM_BLOCK_SIZE_MB} (got {options.block_size_mb})."
        )
    if options.max_retries < 0:
        raise BridgeUsageError(
            f"--max-retries must be non-negative (got {options.max_retries})."
        )
    if options.source_sas_file == "-" and options.target_sas_file == "-":
        raise BridgeUsageError(
            "Cannot read both --source-sas-file '-' and --target-sas-file '-' from stdin."
        )

    explicit_adls_flags = (
        options.target_sas_file is not None
        or options.target_sas_env is not None
        or options.require_server_side
    )
    if options.dest_dir is not None and explicit_adls_flags:
        raise BridgeUsageError(
            "--dest-dir is mutually exclusive with ADLS Gen2 target options "
            "(--target-sas-file, --target-sas-env, --require-server-side)."
        )
    return options.dest_dir is None


_EMPTY_MD5_B64 = base64.b64encode(hashlib.md5(b"").digest()).decode("ascii")
_EMPTY_SHA256_HEX = hashlib.sha256(b"").hexdigest()
_EMPTY_CRC32C_B64 = base64.b64encode(struct.pack(">I", 0)).decode("ascii")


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


def _normalize_md5_b64(raw: Optional[str]) -> Optional[str]:
    """Normalize a 32-char hex or base64 MD5 string into canonical base64, or return None."""
    if not raw or not raw.strip():
        return None
    val = raw.strip()
    if _HEX32_RE.match(val):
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
    if _HEX64_RE.match(val):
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


def _manifest_checksum_parts(checksum: Optional[Dict[str, Any]]) -> Tuple[Optional[str], str]:
    """Return ``(algo_lower, stripped_value)`` or ``(None, "")`` for missing/non-comparable checksums."""
    if not isinstance(checksum, dict):
        return None, ""
    algo = str(checksum.get("algorithm") or "").strip().lower()
    raw_val = checksum.get("value")
    val = str(raw_val).strip() if raw_val is not None else ""
    if not algo or val.lower() in _NON_COMPARABLE_SENTINELS:
        return None, ""
    return algo, val


def _verify_source_metadata(
    rel_path: str,
    expected_bytes: Optional[int],
    manifest_checksum: Optional[Dict[str, Any]],
    source_meta: SourceObjectMeta,
) -> None:
    """Verify source object byte size and declared manifest checksum against cloud metadata before copy."""
    if expected_bytes is not None and source_meta.size != expected_bytes:
        raise BridgeIntegrityError(
            f"Source byte count mismatch for {rel_path}: manifest declares {expected_bytes} bytes, "
            f"source metadata reports {source_meta.size} bytes."
        )

    algo, expected = _manifest_checksum_parts(manifest_checksum)
    if algo is None:
        return

    if algo == "content_md5":
        if source_meta.content_md5 is None:
            raise BridgeIntegrityError(
                f"Source metadata missing Content-MD5 for {rel_path} "
                f"(manifest declares content_md5={expected})."
            )
        if not _md5_matches(source_meta.content_md5, expected):
            raise BridgeIntegrityError(
                f"Source metadata checksum mismatch (content_md5) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.content_md5}."
            )
    elif algo == "sha256_full_object":
        if source_meta.sha256_full_object is None:
            raise BridgeIntegrityError(
                f"Source metadata missing sha256_full_object for {rel_path} "
                f"(manifest declares sha256_full_object={expected})."
            )
        if not _sha256_matches(source_meta.sha256_full_object, expected):
            raise BridgeIntegrityError(
                f"Source metadata checksum mismatch (sha256_full_object) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.sha256_full_object}."
            )
    elif algo == "sha256_composite":
        if source_meta.sha256_composite is None:
            raise BridgeIntegrityError(
                f"Source metadata missing sha256_composite for {rel_path} "
                f"(manifest declares sha256_composite={expected})."
            )
        if source_meta.sha256_composite.strip() != expected:
            raise BridgeIntegrityError(
                f"Source metadata checksum mismatch (sha256_composite) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.sha256_composite}."
            )
    elif algo == "etag":
        if source_meta.etag is None:
            raise BridgeIntegrityError(
                f"Source metadata missing ETag for {rel_path} (manifest declares etag={expected})."
            )
        if source_meta.etag.strip().strip('"').lower() != expected.strip('"').lower():
            raise BridgeIntegrityError(
                f"Source metadata checksum mismatch (etag) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.etag}."
            )
    elif algo == "crc32c":
        if source_meta.crc32c is None:
            raise BridgeIntegrityError(
                f"Source metadata missing crc32c for {rel_path} (manifest declares crc32c={expected})."
            )
        if source_meta.crc32c.strip() != expected:
            raise BridgeIntegrityError(
                f"Source metadata checksum mismatch (crc32c) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.crc32c}."
            )
    elif algo == "sha256":
        if source_meta.sha256_full_object is not None and not _sha256_matches(
            source_meta.sha256_full_object, expected
        ):
            raise BridgeIntegrityError(
                f"Source metadata checksum mismatch (sha256) for {rel_path}: "
                f"expected {expected}, source reported {source_meta.sha256_full_object}."
            )


def _requires_streaming_for_checksum(
    manifest_checksum: Optional[Dict[str, Any]],
    source_meta: Optional[SourceObjectMeta],
    expected_bytes: Optional[int],
) -> bool:
    """Return True when a non-empty cloud object declares sha256 without source sha256_full_object."""
    effective_bytes = (
        expected_bytes
        if expected_bytes is not None
        else (source_meta.size if source_meta is not None else None)
    )
    if effective_bytes == 0:
        return False
    algo, _expected = _manifest_checksum_parts(manifest_checksum)
    if algo != "sha256":
        return False
    return source_meta is None or source_meta.sha256_full_object is None


def _verified_source_md5_b64(
    source_meta: Optional[SourceObjectMeta],
    manifest_checksum: Optional[Dict[str, Any]],
) -> Optional[str]:
    """Return canonical base64 MD5 ONLY when corroborated by verified source metadata."""
    if source_meta is None:
        return None
    if source_meta.content_md5:
        norm = _normalize_md5_b64(source_meta.content_md5)
        if norm is not None:
            return norm
    algo, expected = _manifest_checksum_parts(manifest_checksum)
    if algo == "etag" and source_meta.etag:
        clean_src = source_meta.etag.strip().strip('"')
        clean_exp = expected.strip('"')
        if _HEX32_RE.match(clean_src) and clean_src.lower() == clean_exp.lower():
            return base64.b64encode(bytes.fromhex(clean_src)).decode("ascii")
    return None


def _verified_source_metadata_tags(
    source_meta: Optional[SourceObjectMeta],
    manifest_checksum: Optional[Dict[str, Any]],
) -> Dict[str, str]:
    """Build x-ms-meta-ico_* tags strictly from checksums verified against source metadata."""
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
    algo, _expected = _manifest_checksum_parts(manifest_checksum)
    if algo == "etag" and source_meta.etag and source_meta.etag.strip():
        tags["ico_etag"] = source_meta.etag.strip().strip('"')
    if tags:
        tags["ico_checksum_verified"] = "true"
    return tags


def _server_side_verification_method(
    manifest_checksum: Optional[Dict[str, Any]],
    *,
    head_supported: bool,
    md5_verified: bool,
) -> str:
    """Return a truthful verification_method describing pre-copy and post-copy checks."""
    algo, _expected = _manifest_checksum_parts(manifest_checksum)
    if head_supported:
        if algo == "content_md5":
            return (
                "source_content_md5_and_head_bytes_and_content_md5"
                if md5_verified
                else "source_content_md5_and_head_bytes"
            )
        if algo in ("sha256_full_object", "sha256_composite", "crc32c", "etag"):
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
        return (
            "source_bytes_and_head_bytes_and_content_md5"
            if md5_verified
            else "source_bytes_and_head_bytes"
        )
    if algo == "content_md5":
        return "source_content_md5_and_cw_put_block_list"
    if algo in ("sha256_full_object", "sha256_composite", "crc32c", "etag"):
        return f"source_{algo}_and_cw_put_block_list"
    if algo == "sha256":
        return "source_sha256_full_object_and_cw_put_block_list"
    return "source_metadata_and_cw_put_block_list"


def _is_remote_blob_verified(
    remote: RemoteBlobInfo,
    expected_bytes: int,
    checksum: Optional[Dict[str, Any]],
    *,
    source_meta: Optional[SourceObjectMeta] = None,
    known_md5_b64: Optional[str] = None,
) -> Tuple[bool, str]:
    """Verify an existing ADLS Gen2 blob via HEAD for skip-verified resume.

    NEVER skips on existence, size alone, or unverified metadata: requires matching
    Content-Length AND either a matching source-verified Content-MD5 or matching
    verified x-ms-meta-ico_* checksum metadata (`ico_checksum_verified=true`).
    """
    if remote.content_length != expected_bytes:
        return False, ""

    if expected_bytes == 0:
        if remote.content_md5 is not None and remote.content_md5 == _EMPTY_MD5_B64:
            return True, "head_bytes_and_content_md5"
        return False, ""

    target_md5 = known_md5_b64 or _verified_source_md5_b64(source_meta, checksum)
    meta_verified = remote.metadata.get("ico_checksum_verified", "").lower() == "true"

    # If the object declares sha256 without source sha256_full_object, require verified
    # streaming metadata (ico_checksum_verified=true + matching ico_sha256 + Content-MD5).
    if _requires_streaming_for_checksum(checksum, source_meta, expected_bytes):
        if not meta_verified or remote.content_md5 is None:
            return False, ""
        if target_md5 is not None and remote.content_md5 != target_md5:
            return False, ""
        _algo, val = _manifest_checksum_parts(checksum)
        expected_hex = _normalize_sha256_hex(val)
        if expected_hex and remote.metadata.get("ico_sha256", "").lower() == expected_hex:
            return True, "head_bytes_and_verified_meta_sha256"
        return False, ""

    if target_md5 is not None:
        if remote.content_md5 is not None and remote.content_md5 == target_md5:
            return True, "head_bytes_and_content_md5"
        return False, ""

    # Non-MD5 manifest checksums: skip ONLY if target blob carries verified metadata
    # stamped after actual checksum verification (ico_checksum_verified=true).
    if not meta_verified:
        return False, ""

    algo, val = _manifest_checksum_parts(checksum)
    if algo in ("sha256", "sha256_full_object") and val:
        expected_hex = _normalize_sha256_hex(val)
        if expected_hex and remote.metadata.get("ico_sha256", "").lower() == expected_hex:
            return True, "head_bytes_and_verified_meta_sha256"
    elif algo == "sha256_composite" and val:
        if remote.metadata.get("ico_sha256_composite", "") == val:
            return True, "head_bytes_and_verified_meta_sha256_composite"
    elif algo == "crc32c" and val:
        if remote.metadata.get("ico_crc32c", "") == val:
            return True, "head_bytes_and_verified_meta_crc32c"
    elif algo == "etag" and val:
        if remote.metadata.get("ico_etag", "").strip('"').lower() == val.strip('"').lower():
            return True, "head_bytes_and_verified_meta_etag"

    return False, ""


def _upload_streaming_to_adls(
    *,
    client: AzureAdlsTargetClient,
    rel_path: str,
    role: str,
    chunks: Iterable[bytes],
    expected_bytes: Optional[int],
    manifest_checksum: Optional[Dict[str, Any]],
    block_size_bytes: int,
) -> Dict[str, Any]:
    """Stream chunks into ADLS Gen2 via Put Block + Put Block List (or empty Put Blob) with zero disk temp files."""
    content_type = _guess_content_type(rel_path)
    needs_crc32c = (
        isinstance(manifest_checksum, dict)
        and str(manifest_checksum.get("algorithm") or "").strip().lower() == "crc32c"
    )
    sha_h = hashlib.sha256()
    md5_h = hashlib.md5()
    crc = 0xFFFFFFFF
    total_read = 0
    block_ids: List[str] = []
    block_index = 0

    for chunk in chunks:
        if not chunk:
            continue
        if block_index >= 50000:
            raise PullTransferError(
                f"File {rel_path} exceeds Azure Blob 50,000-block limit at "
                f"{block_size_bytes // (1024 * 1024)} MiB block size; increase --block-size-mb."
            )
        sha_h.update(chunk)
        md5_h.update(chunk)
        if needs_crc32c:
            crc = _update_crc32c(crc, chunk)
        total_read += len(chunk)
        block_id_b64 = base64.b64encode(f"blk-{block_index:08d}".encode("ascii")).decode("ascii")
        client.put_block(rel_path, block_id_b64, chunk)
        block_ids.append(block_id_b64)
        block_index += 1

    sha_digest = sha_h.digest()
    md5_digest = md5_h.digest()
    hashes = _FileHashes(
        size=total_read,
        sha256_hex=sha_digest.hex(),
        sha256_b64=base64.b64encode(sha_digest).decode("ascii"),
        md5_hex=md5_digest.hex(),
        md5_b64=base64.b64encode(md5_digest).decode("ascii"),
        crc32c_b64=(
            base64.b64encode(struct.pack(">I", crc ^ 0xFFFFFFFF)).decode("ascii")
            if needs_crc32c
            else None
        ),
    )

    ok, base_method, reason = _verify_hashes_against_manifest(
        rel_path, hashes, expected_bytes, manifest_checksum
    )
    if not ok:
        raise BridgeIntegrityError(reason or f"Streaming verification failed for {rel_path}")

    meta: Dict[str, str] = {
        "ico_sha256": hashes.sha256_hex,
        "ico_checksum_verified": "true",
    }
    if hashes.crc32c_b64 is not None:
        meta["ico_crc32c"] = hashes.crc32c_b64

    if total_read == 0:
        client.put_blob(rel_path, b"", content_type=content_type, metadata=meta)
        transport_used = "put_blob_empty"
    else:
        client.put_block_list(
            rel_path,
            block_ids,
            content_type=content_type,
            blob_md5_b64=hashes.md5_b64,
            metadata=meta,
        )
        transport_used = "stream_put_block"

    target_md5 = hashes.md5_b64
    if client.head_supported:
        post = client.head_blob(rel_path)
        if post is None:
            raise PullTransferError(
                f"Post-upload HEAD verification failed: {rel_path} not found at ADLS target."
            )
        if post.content_length != total_read:
            raise PullTransferError(
                f"Post-upload Content-Length mismatch for {rel_path}: "
                f"expected {total_read}, target reported {post.content_length}."
            )
        if post.content_md5 is None:
            raise PullTransferError(
                f"Post-upload HEAD verification failed for {rel_path}: "
                f"target omitted Content-MD5 (expected {hashes.md5_b64})."
            )
        if post.content_md5 != hashes.md5_b64:
            raise PullTransferError(
                f"Post-upload Content-MD5 mismatch for {rel_path}: "
                f"expected {hashes.md5_b64}, target reported {post.content_md5}."
            )
        target_md5 = post.content_md5
        verification_method = f"{base_method}+head_verified"
    else:
        verification_method = f"{base_method}+cw_put_md5"

    return {
        "path": rel_path,
        "role": role,
        "bytes": total_read,
        "transport": transport_used,
        "skipped_verified": False,
        "manifest_checksum": dict(manifest_checksum) if manifest_checksum is not None else None,
        "target_content_md5": target_md5,
        "computed_sha256": hashes.sha256_hex,
        "verification_method": verification_method,
        "verified": True,
    }


def _upload_server_side_to_adls(
    *,
    client: AzureAdlsTargetClient,
    rel_path: str,
    role: str,
    source_url: str,
    expected_bytes: int,
    manifest_checksum: Optional[Dict[str, Any]],
    source_meta: SourceObjectMeta,
    block_size_bytes: int,
) -> Dict[str, Any]:
    """Copy a dataset file directly via chunked Put Block From URL + Put Block List."""
    content_type = _guess_content_type(rel_path)
    verified_md5_b64 = _verified_source_md5_b64(source_meta, manifest_checksum)
    verified_meta = _verified_source_metadata_tags(source_meta, manifest_checksum)
    is_single_block = expected_bytes <= block_size_bytes

    block_ids: List[str] = []
    block_index = 0
    offset = 0
    while offset < expected_bytes:
        if block_index >= 50000:
            raise PullTransferError(
                f"File {rel_path} exceeds Azure Blob 50,000-block limit at "
                f"{block_size_bytes // (1024 * 1024)} MiB block size; increase --block-size-mb."
            )
        end = min(offset + block_size_bytes - 1, expected_bytes - 1)
        block_id_b64 = base64.b64encode(f"blk-{block_index:08d}".encode("ascii")).decode("ascii")
        client.put_block_from_url(
            rel_path,
            block_id_b64,
            source_url=source_url,
            start_byte=offset,
            end_byte=end,
            source_content_md5=(verified_md5_b64 if is_single_block else None),
        )
        block_ids.append(block_id_b64)
        offset = end + 1
        block_index += 1

    client.put_block_list(
        rel_path,
        block_ids,
        content_type=content_type,
        blob_md5_b64=verified_md5_b64,
        metadata=verified_meta or None,
    )

    if client.head_supported:
        post = client.head_blob(rel_path)
        if post is None:
            raise BridgeIntegrityError(
                f"Post-copy HEAD verification failed: {rel_path} not found at ADLS target."
            )
        if post.content_length != expected_bytes:
            raise BridgeIntegrityError(
                f"Post-copy Content-Length mismatch for {rel_path}: "
                f"expected {expected_bytes}, target reported {post.content_length}."
            )
        if verified_md5_b64 is not None:
            if post.content_md5 is None:
                raise BridgeIntegrityError(
                    f"Post-copy HEAD verification failed for {rel_path}: "
                    f"target omitted Content-MD5 (expected {verified_md5_b64})."
                )
            if post.content_md5 != verified_md5_b64:
                raise BridgeIntegrityError(
                    f"Post-copy Content-MD5 mismatch for {rel_path}: "
                    f"expected {verified_md5_b64}, target reported {post.content_md5}."
                )
        target_md5 = post.content_md5
        md5_verified = verified_md5_b64 is not None and post.content_md5 == verified_md5_b64
        verification_method = _server_side_verification_method(
            manifest_checksum,
            head_supported=True,
            md5_verified=md5_verified,
        )
    else:
        target_md5 = verified_md5_b64
        verification_method = _server_side_verification_method(
            manifest_checksum,
            head_supported=False,
            md5_verified=verified_md5_b64 is not None,
        )

    return {
        "path": rel_path,
        "role": role,
        "bytes": expected_bytes,
        "transport": "put_block_from_url",
        "skipped_verified": False,
        "manifest_checksum": dict(manifest_checksum) if manifest_checksum is not None else None,
        "target_content_md5": target_md5,
        "computed_sha256": None,
        "verification_method": verification_method,
        "verified": True,
    }


def _run_pull_adls(
    *,
    options: PullOptions,
    rt: Any,
    source: PullSource,
    started_at: str,
    manifest: Dict[str, Any],
    manifest_bytes: bytes,
    manifest_sha256: str,
    manifest_md5_b64: str,
    hyperscaler: str,
    manifest_status: str,
    commercial_pricing_valid: bool,
    run_id: str,
    source_mode: str,
    customer_id: str,
) -> PullResult:
    if not run_id.strip():
        raise ManifestValidationError(
            "Manifest tool.run_id must be a non-empty string for ADLS Gen2 pull."
        )

    target_sas = resolve_target_sas(
        target_sas_file=options.target_sas_file,
        target_sas_env=options.target_sas_env,
        non_interactive=options.non_interactive,
        runtime=rt,
    )
    client = AzureAdlsTargetClient(
        target_sas=target_sas,
        hyperscaler=hyperscaler,
        run_id=run_id,
        runtime=rt,
        extra_secrets=source.secrets_to_redact,
        max_retries=options.max_retries,
    )
    client.probe_head_capability()
    sas_mode = "rcw" if client.head_supported else "cw"
    target_run_uri = target_sas.run_base_url(hyperscaler, run_id)
    block_size_bytes = int(options.block_size_mb) * 1024 * 1024

    can_sign, sign_unavailable_reason = source.supports_server_side_signing()
    if options.require_server_side and not can_sign:
        raise ServerSideRequiredError(
            f"--require-server-side set, but server-side signed source URLs are unavailable: "
            f"{sign_unavailable_reason or 'unsupported source configuration'}"
        )

    # Pre-copy source metadata verification across all enumerated dataset files BEFORE any target PUT.
    source_metas: Dict[str, SourceObjectMeta] = {}
    streaming_checksum_paths: set[str] = set()
    dataset_entries_flat: List[Tuple[str, Optional[int], Optional[Dict[str, Any]]]] = []
    for ds in manifest.get("datasets", []):
        for f_entry in ds.get("files", []):
            rel_path = str(f_entry["path"])
            expected_bytes: Optional[int] = f_entry.get("bytes")
            checksum = (
                f_entry.get("checksum") if isinstance(f_entry.get("checksum"), dict) else None
            )
            dataset_entries_flat.append((rel_path, expected_bytes, checksum))
            meta = source.stat_object(rel_path)
            client.register_secrets(source.secrets_to_redact)
            _verify_source_metadata(rel_path, expected_bytes, checksum, meta)
            if _requires_streaming_for_checksum(checksum, meta, expected_bytes):
                streaming_checksum_paths.add(rel_path)
            source_metas[rel_path] = meta

    if options.require_server_side and streaming_checksum_paths:
        raise ServerSideRequiredError(
            "--require-server-side set, but server-side copy cannot verify manifest sha256 "
            "checksum without source sha256_full_object metadata for: "
            f"{', '.join(sorted(streaming_checksum_paths))}."
        )

    if not can_sign:
        planned_transport = "stream_put_block"
    elif streaming_checksum_paths:
        has_server_side_dataset = any(
            (eb if eb is not None else source_metas[rp].size) > 0
            and rp not in streaming_checksum_paths
            for rp, eb, _ck in dataset_entries_flat
        )
        planned_transport = "mixed" if has_server_side_dataset else "stream_put_block"
    else:
        planned_transport = "put_block_from_url"

    if options.dry_run:
        return PullResult(
            hyperscaler=hyperscaler,
            run_id=run_id,
            dest_dir=None,
            manifest_path=None,
            receipt_path=None,
            receipt={},
            destination_uri=target_run_uri,
            dry_run=True,
            transport=planned_transport,
            sas_mode=sas_mode,
        )

    receipt_files: List[Dict[str, Any]] = []
    dataset_file_count = 0
    auxiliary_file_count = 0
    server_side_blocked = not can_sign
    dataset_transports_used: set[str] = set()

    # Phase 1: Transfer/skip-verify all datasets[].files[]
    for rel_path, expected_bytes, checksum in dataset_entries_flat:
        source_meta = source_metas[rel_path]
        effective_bytes = expected_bytes if expected_bytes is not None else source_meta.size

        # 1a. Under rcw (HEAD supported), attempt skip-verified resume (NEVER skip on size alone
        # or unverified metadata).
        skipped_entry: Optional[Dict[str, Any]] = None
        if client.head_supported:
            remote = client.head_blob(rel_path)
            if remote is not None:
                verified_ok, verify_method = _is_remote_blob_verified(
                    remote,
                    effective_bytes,
                    checksum,
                    source_meta=source_meta,
                )
                if verified_ok:
                    meta_verified = (
                        remote.metadata.get("ico_checksum_verified", "").lower() == "true"
                    )
                    skipped_entry = {
                        "path": rel_path,
                        "role": "dataset",
                        "bytes": effective_bytes,
                        "transport": "skipped_verified",
                        "skipped_verified": True,
                        "manifest_checksum": dict(checksum) if checksum is not None else None,
                        "target_content_md5": remote.content_md5,
                        "computed_sha256": (
                            remote.metadata.get("ico_sha256") if meta_verified else None
                        ),
                        "verification_method": verify_method,
                        "verified": True,
                    }

        if skipped_entry is not None:
            receipt_files.append(skipped_entry)
            dataset_file_count += 1
            continue

        # 1b. Zero-byte dataset file -> empty Put Blob (verified against manifest checksum).
        if effective_bytes == 0:
            rec = _upload_streaming_to_adls(
                client=client,
                rel_path=rel_path,
                role="dataset",
                chunks=(),
                expected_bytes=0,
                manifest_checksum=checksum,
                block_size_bytes=block_size_bytes,
            )
            receipt_files.append(rec)
            dataset_file_count += 1
            dataset_transports_used.add(rec["transport"])
            continue

        # 1c. Server-side Put Block From URL (preferred when available & checksum is metadata-verifiable).
        rec: Optional[Dict[str, Any]] = None
        if (
            not server_side_blocked
            and rel_path not in streaming_checksum_paths
            and effective_bytes > 0
        ):
            signed_url, sign_err = source.get_signed_source_url(rel_path)
            client.register_secrets(source.secrets_to_redact)
            if signed_url is not None:
                try:
                    rec = _upload_server_side_to_adls(
                        client=client,
                        rel_path=rel_path,
                        role="dataset",
                        source_url=signed_url,
                        expected_bytes=effective_bytes,
                        manifest_checksum=checksum,
                        source_meta=source_meta,
                        block_size_bytes=block_size_bytes,
                    )
                except CopySourceBlockedError as exc:
                    if options.require_server_side:
                        raise ServerSideRequiredError(
                            f"--require-server-side set, but server-side copy was blocked: {exc}"
                        ) from exc
                    server_side_blocked = True
            else:
                if options.require_server_side:
                    raise ServerSideRequiredError(
                        f"--require-server-side set, but failed to mint signed source URL for "
                        f"{rel_path}: {sign_err or 'signing unavailable'}"
                    )
                server_side_blocked = True

        # 1d. Automatic bounded-RAM in-memory streaming fallback (Put Block + Put Block List).
        if rec is None:
            if options.require_server_side:
                raise ServerSideRequiredError(
                    f"--require-server-side set, but {rel_path} requires streaming fallback."
                )
            rec = _upload_streaming_to_adls(
                client=client,
                rel_path=rel_path,
                role="dataset",
                chunks=source.iter_chunks(
                    rel_path, block_size_bytes, expected_bytes=effective_bytes
                ),
                expected_bytes=effective_bytes,
                manifest_checksum=checksum,
                block_size_bytes=block_size_bytes,
            )
            client.register_secrets(source.secrets_to_redact)

        receipt_files.append(rec)
        dataset_file_count += 1
        dataset_transports_used.add(rec["transport"])

    # Phase 2: Stream auxiliary handoff.artifacts (excluding manifest.json), computing SHA-256 on upload
    handoff = manifest.get("handoff") if isinstance(manifest.get("handoff"), dict) else {}
    raw_artifacts = handoff.get("artifacts") if isinstance(handoff.get("artifacts"), list) else []
    seen_aux: set[str] = set()
    for art in raw_artifacts:
        art_rel = str(art)
        if art_rel in ("manifest.json", "transfer_receipt.json") or art_rel in seen_aux:
            continue
        seen_aux.add(art_rel)
        aux_rec = _upload_streaming_to_adls(
            client=client,
            rel_path=art_rel,
            role="auxiliary",
            chunks=source.iter_chunks(art_rel, block_size_bytes),
            expected_bytes=None,
            manifest_checksum=None,
            block_size_bytes=block_size_bytes,
        )
        client.register_secrets(source.secrets_to_redact)
        receipt_files.append(aux_rec)
        auxiliary_file_count += 1

    # Phase 3: Upload manifest.json unchanged (schema_version: "2.0")
    manifest_skipped = False
    if client.head_supported:
        remote_m = client.head_blob("manifest.json")
        if remote_m is not None:
            m_ok, m_method = _is_remote_blob_verified(
                remote_m,
                len(manifest_bytes),
                {"algorithm": "sha256", "value": manifest_sha256},
                known_md5_b64=manifest_md5_b64,
            )
            if m_ok:
                manifest_skipped = True
                receipt_files.append(
                    {
                        "path": "manifest.json",
                        "role": "manifest",
                        "bytes": len(manifest_bytes),
                        "transport": "skipped_verified",
                        "skipped_verified": True,
                        "manifest_checksum": {"algorithm": "sha256", "value": manifest_sha256},
                        "target_content_md5": remote_m.content_md5 or manifest_md5_b64,
                        "computed_sha256": manifest_sha256,
                        "verification_method": m_method,
                        "verified": True,
                    }
                )
    if not manifest_skipped:
        manifest_chunks = (
            manifest_bytes[i : i + block_size_bytes]
            for i in range(0, len(manifest_bytes), block_size_bytes)
        )
        manifest_rec = _upload_streaming_to_adls(
            client=client,
            rel_path="manifest.json",
            role="manifest",
            chunks=manifest_chunks,
            expected_bytes=len(manifest_bytes),
            manifest_checksum={"algorithm": "sha256", "value": manifest_sha256},
            block_size_bytes=block_size_bytes,
        )
        receipt_files.append(manifest_rec)

    # Phase 4: Write transfer_receipt.json (schema_version: "1.0") strictly last
    completed_at = _iso_utc(runtime_utc_now(rt))
    sas_mode = "rcw" if client.head_supported else "cw"
    if not dataset_transports_used or dataset_transports_used == {"put_blob_empty"}:
        overall_transport = planned_transport
    elif dataset_transports_used <= {"put_block_from_url", "put_blob_empty"}:
        overall_transport = "put_block_from_url"
    elif dataset_transports_used <= {"stream_put_block", "put_blob_empty"}:
        overall_transport = "stream_put_block"
    else:
        overall_transport = "mixed"

    skipped_entries = [f for f in receipt_files if f["skipped_verified"]]
    transferred_entries = [f for f in receipt_files if not f["skipped_verified"]]
    transfer_id = f"pull-{run_id}-{manifest_sha256[:12]}"
    receipt: Dict[str, Any] = {
        "schema_version": TRANSFER_RECEIPT_SCHEMA_VERSION,
        "status": "complete",
        "transfer_id": transfer_id,
        "direction": "operator_pull",
        "transport": overall_transport,
        "tool": {
            "name": "ico-bridge pull",
            "version": __version__,
            "started_at": started_at,
            "completed_at": completed_at,
        },
        "run": {
            "manifest_schema_version": str(manifest.get("schema_version") or ""),
            "manifest_sha256": manifest_sha256,
            "customer_id": customer_id,
            "hyperscaler": hyperscaler,
            "run_id": run_id,
            "manifest_status": manifest_status,
            "source_mode": source_mode,
            "commercial_pricing_valid": commercial_pricing_valid,
            "acknowledged_gates": {
                "allow_partial": bool(options.allow_partial),
                "allow_channel_partner": bool(options.allow_channel_partner),
            },
        },
        "endpoints": {
            "source": source.redacted_source_uri,
            "destination": target_run_uri,
            "target_base_uri": target_sas.base_url,
            "target_run_uri": target_run_uri,
            "target_sas_permissions_mode": sas_mode,
        },
        "totals": {
            "dataset_files": dataset_file_count,
            "auxiliary_files": auxiliary_file_count,
            "manifest_files": 1,
            "total_files": len(receipt_files),
            "skipped_verified_files": len(skipped_entries),
            "transferred_files": len(transferred_entries),
            "transferred_bytes": sum(int(f["bytes"]) for f in transferred_entries),
            "skipped_verified_bytes": sum(int(f["bytes"]) for f in skipped_entries),
            "verified_bytes": sum(int(f["bytes"]) for f in receipt_files),
        },
        "files": receipt_files,
        "source_cleanup_not_performed": True,
    }

    receipt_json = sanitize_text(
        json.dumps(receipt, indent=2) + "\n",
        client.all_secrets,
    )
    receipt_bytes = receipt_json.encode("utf-8")
    receipt_md5 = client.put_blob(
        "transfer_receipt.json",
        receipt_bytes,
        content_type="application/json",
    )
    if client.head_supported:
        post_r = client.head_blob("transfer_receipt.json")
        if post_r is None:
            raise PullTransferError(
                "Post-upload HEAD verification failed: transfer_receipt.json not found at ADLS target."
            )
        if post_r.content_length != len(receipt_bytes):
            raise PullTransferError(
                f"Post-upload Content-Length mismatch for transfer_receipt.json: "
                f"expected {len(receipt_bytes)}, target reported {post_r.content_length}."
            )
        if post_r.content_md5 is None:
            raise PullTransferError(
                "Post-upload HEAD verification failed for transfer_receipt.json: "
                f"target omitted Content-MD5 (expected {receipt_md5})."
            )
        if post_r.content_md5 != receipt_md5:
            raise PullTransferError(
                f"Post-upload Content-MD5 mismatch for transfer_receipt.json: "
                f"expected {receipt_md5}, target reported {post_r.content_md5}."
            )

    local_receipt_path: Optional[Path] = None
    if options.receipt_out is not None:
        local_receipt_path = Path(options.receipt_out).resolve()
        _atomic_write_bytes(local_receipt_path, receipt_bytes)

    return PullResult(
        hyperscaler=hyperscaler,
        run_id=run_id,
        dest_dir=None,
        manifest_path=None,
        receipt_path=local_receipt_path,
        receipt=json.loads(receipt_json),
        destination_uri=target_run_uri,
        dry_run=False,
        transport=overall_transport,
        sas_mode=sas_mode,
    )


def run_pull(options: PullOptions, runtime: Optional[Any] = None) -> PullResult:
    """Pull a verified v2 run from cloud BYO storage to local --dest-dir or ADLS Gen2 landing zone."""
    rt = runtime if runtime is not None else DefaultPullRuntime()
    is_adls_target = _validate_pull_destination_options(options)

    # Validate target SAS input early if no --dest-dir and no source can satisfy missing target;
    # we resolve target SAS after source/manifest gates unless non-dest-dir has no target configured at all.
    if is_adls_target:
        # Check target SAS availability/syntax BEFORE downloading anything if source is absent,
        # or right after Phase 0 manifest validation (note: check presence now if target_sas_file missing).
        if options.target_sas_file is None and not (
            runtime_getenv(rt, options.target_sas_env or TARGET_SAS_ENV_VAR) or ""
        ).strip():
            # Allow TTY prompt later only if interactive TTY; otherwise fail fast exit 2.
            from ico_bridge.pull_runtime import runtime_is_tty

            if options.non_interactive or not runtime_is_tty(rt):
                raise BridgeUsageError(
                    "Destination required: supply --dest-dir <path> for local pull, or provide "
                    "an ADLS Gen2 target SAS URL via --target-sas-file <path|->, "
                    f"environment variable {options.target_sas_env or TARGET_SAS_ENV_VAR!r}, "
                    "or an interactive hidden TTY prompt."
                )

    source = _resolve_pull_source(options, rt)
    started_at = _iso_utc(runtime_utc_now(rt))

    # Phase 0: Fetch and validate manifest.json BEFORE creating or transferring any dataset files.
    try:
        manifest_bytes = source.read_bytes("manifest.json")
    except PullTransferError as exc:
        if _is_manifest_not_found_error(exc, source.cloud):
            raise ManifestValidationError(
                f"Remote manifest.json not found at {source.redacted_source_uri}: {exc}"
            ) from exc
        raise
    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestValidationError(f"Invalid JSON in remote manifest.json: {exc}") from exc

    hyperscaler, manifest_status, _is_cp, commercial_pricing_valid = validate_pull_manifest_gates(
        manifest,
        allow_partial=options.allow_partial,
        allow_channel_partner=options.allow_channel_partner,
    )

    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    manifest_md5_b64 = base64.b64encode(hashlib.md5(manifest_bytes).digest()).decode("ascii")
    tool_block = manifest.get("tool") if isinstance(manifest.get("tool"), dict) else {}
    run_id = str(tool_block.get("run_id") or "")
    source_mode = str(tool_block.get("mode") or "storage")
    customer_id = str(manifest.get("customer_id") or "")

    if is_adls_target:
        return _run_pull_adls(
            options=options,
            rt=rt,
            source=source,
            started_at=started_at,
            manifest=manifest,
            manifest_bytes=manifest_bytes,
            manifest_sha256=manifest_sha256,
            manifest_md5_b64=manifest_md5_b64,
            hyperscaler=hyperscaler,
            manifest_status=manifest_status,
            commercial_pricing_valid=commercial_pricing_valid,
            run_id=run_id,
            source_mode=source_mode,
            customer_id=customer_id,
        )

    assert options.dest_dir is not None
    dest_dir = Path(options.dest_dir).resolve()
    if options.dry_run:
        return PullResult(
            hyperscaler=hyperscaler,
            run_id=run_id,
            dest_dir=dest_dir,
            manifest_path=dest_dir / "manifest.json",
            receipt_path=dest_dir / "transfer_receipt.json",
            receipt={},
            destination_uri=str(dest_dir),
            dry_run=True,
            transport="local_pull",
            sas_mode="local",
        )

    dest_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = dest_dir / "transfer_receipt.json"
    if receipt_path.exists():
        receipt_path.unlink()

    receipt_files: List[Dict[str, Any]] = []
    dataset_file_count = 0
    auxiliary_file_count = 0
    skipped_verified_count = 0
    transferred_file_count = 0
    transferred_bytes = 0
    verified_bytes = 0

    # Phase 1: Download & verify all datasets[].files[]
    for ds in manifest.get("datasets", []):
        for f_entry in ds.get("files", []):
            rel_path = str(f_entry["path"])
            expected_bytes: Optional[int] = f_entry.get("bytes")
            checksum = f_entry.get("checksum") if isinstance(f_entry.get("checksum"), dict) else None
            target_path = (dest_dir / rel_path).resolve()
            if not target_path.is_relative_to(dest_dir):
                raise ManifestValidationError(
                    f"Dataset file path escapes destination directory: {rel_path!r}"
                )

            skipped = False
            hashes: Optional[_FileHashes] = None
            verification_method = ""

            needs_crc32c = (
                isinstance(checksum, dict)
                and str(checksum.get("algorithm") or "").strip().lower() == "crc32c"
            )

            if target_path.is_file() and expected_bytes is not None:
                candidate_hashes = _hash_file(target_path, include_crc32c=needs_crc32c)
                ok, method, _reason = _verify_hashes_against_manifest(
                    rel_path, candidate_hashes, expected_bytes, checksum
                )
                if ok:
                    skipped = True
                    hashes = candidate_hashes
                    verification_method = method

            if not skipped:
                target_path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = target_path.parent / f".{target_path.name}.ico-pull.tmp"
                try:
                    if tmp_path.exists():
                        tmp_path.unlink()
                    source.download_to_file(rel_path, tmp_path, expected_bytes=expected_bytes)
                    dl_hashes = _hash_file(tmp_path, include_crc32c=needs_crc32c)
                    ok, method, reason = _verify_hashes_against_manifest(
                        rel_path, dl_hashes, expected_bytes, checksum
                    )
                    if not ok:
                        raise BridgeIntegrityError(reason or f"Verification failed for {rel_path}")
                    os.replace(tmp_path, target_path)
                    hashes = dl_hashes
                    verification_method = method
                finally:
                    if tmp_path.exists():
                        try:
                            tmp_path.unlink()
                        except OSError:
                            pass

            assert hashes is not None
            dataset_file_count += 1
            verified_bytes += hashes.size
            if skipped:
                skipped_verified_count += 1
            else:
                transferred_file_count += 1
                transferred_bytes += hashes.size

            receipt_files.append(
                {
                    "path": rel_path,
                    "role": "dataset",
                    "bytes": hashes.size,
                    "transport": "local_pull",
                    "skipped_verified": skipped,
                    "manifest_checksum": dict(checksum) if checksum is not None else None,
                    "target_content_md5": hashes.md5_b64,
                    "computed_sha256": hashes.sha256_hex,
                    "verification_method": verification_method,
                    "verified": True,
                }
            )

    # Phase 2: Download & verify listed auxiliary handoff.artifacts (excluding manifest.json)
    handoff = manifest.get("handoff") if isinstance(manifest.get("handoff"), dict) else {}
    raw_artifacts = handoff.get("artifacts") if isinstance(handoff.get("artifacts"), list) else []
    seen_aux = set()
    for art in raw_artifacts:
        art_rel = str(art)
        if art_rel in ("manifest.json", "transfer_receipt.json") or art_rel in seen_aux:
            continue
        seen_aux.add(art_rel)
        target_path = (dest_dir / art_rel).resolve()
        if not target_path.is_relative_to(dest_dir):
            raise ManifestValidationError(
                f"Auxiliary artifact path escapes destination directory: {art_rel!r}"
            )
        target_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target_path.parent / f".{target_path.name}.ico-pull.tmp"
        try:
            if tmp_path.exists():
                tmp_path.unlink()
            source.download_to_file(art_rel, tmp_path)
            aux_hashes = _hash_file(tmp_path)
            os.replace(tmp_path, target_path)
        finally:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

        auxiliary_file_count += 1
        transferred_file_count += 1
        transferred_bytes += aux_hashes.size
        verified_bytes += aux_hashes.size
        receipt_files.append(
            {
                "path": art_rel,
                "role": "auxiliary",
                "bytes": aux_hashes.size,
                "transport": "local_pull",
                "skipped_verified": False,
                "manifest_checksum": None,
                "target_content_md5": aux_hashes.md5_b64,
                "computed_sha256": aux_hashes.sha256_hex,
                "verification_method": "computed_sha256",
                "verified": True,
            }
        )

    # Phase 3: Write manifest.json unchanged and verify on disk
    manifest_dest = dest_dir / "manifest.json"
    _atomic_write_bytes(manifest_dest, manifest_bytes)
    manifest_hashes = _hash_file(manifest_dest)
    if manifest_hashes.size != len(manifest_bytes) or manifest_hashes.sha256_hex != manifest_sha256:
        raise BridgeIntegrityError("manifest.json failed post-write verification.")

    transferred_file_count += 1
    transferred_bytes += manifest_hashes.size
    verified_bytes += manifest_hashes.size
    receipt_files.append(
        {
            "path": "manifest.json",
            "role": "manifest",
            "bytes": manifest_hashes.size,
            "transport": "local_pull",
            "skipped_verified": False,
            "manifest_checksum": {"algorithm": "sha256", "value": manifest_sha256},
            "target_content_md5": manifest_md5_b64,
            "computed_sha256": manifest_sha256,
            "verification_method": "bytes+sha256",
            "verified": True,
        }
    )

    # Phase 4: Write transfer_receipt.json (schema_version 1.0) strictly last
    completed_at = _iso_utc(runtime_utc_now(rt))
    transfer_id = f"pull-{run_id or 'run'}-{manifest_sha256[:12]}"
    receipt: Dict[str, Any] = {
        "schema_version": TRANSFER_RECEIPT_SCHEMA_VERSION,
        "status": "complete",
        "transfer_id": transfer_id,
        "direction": "operator_pull",
        "transport": "local_pull",
        "tool": {
            "name": "ico-bridge pull",
            "version": __version__,
            "started_at": started_at,
            "completed_at": completed_at,
        },
        "run": {
            "manifest_schema_version": str(manifest.get("schema_version") or ""),
            "manifest_sha256": manifest_sha256,
            "customer_id": customer_id,
            "hyperscaler": hyperscaler,
            "run_id": run_id,
            "manifest_status": manifest_status,
            "source_mode": source_mode,
            "commercial_pricing_valid": commercial_pricing_valid,
            "acknowledged_gates": {
                "allow_partial": bool(options.allow_partial),
                "allow_channel_partner": bool(options.allow_channel_partner),
            },
        },
        "endpoints": {
            "source": source.redacted_source_uri,
            "destination": str(dest_dir),
        },
        "totals": {
            "dataset_files": dataset_file_count,
            "auxiliary_files": auxiliary_file_count,
            "total_files": len(receipt_files),
            "skipped_verified_files": skipped_verified_count,
            "transferred_files": transferred_file_count,
            "transferred_bytes": transferred_bytes,
            "verified_bytes": verified_bytes,
        },
        "files": receipt_files,
        "source_cleanup_not_performed": True,
    }

    receipt_json = sanitize_text(
        json.dumps(receipt, indent=2) + "\n",
        source.secrets_to_redact,
    )
    receipt_path = dest_dir / "transfer_receipt.json"
    _atomic_write_bytes(receipt_path, receipt_json.encode("utf-8"))

    if options.receipt_out is not None:
        _atomic_write_bytes(Path(options.receipt_out).resolve(), receipt_json.encode("utf-8"))

    return PullResult(
        hyperscaler=hyperscaler,
        run_id=run_id,
        dest_dir=dest_dir,
        manifest_path=manifest_dest,
        receipt_path=receipt_path,
        receipt=json.loads(receipt_json),
        destination_uri=str(dest_dir),
        dry_run=False,
        transport="local_pull",
        sas_mode="local",
    )
