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
from typing import Any, Dict, List, Optional, Protocol, Tuple
from urllib.parse import urlsplit

from ico_bridge import __version__
from ico_bridge.errors import (
    BridgeIntegrityError,
    BridgeUsageError,
    ManifestValidationError,
    PullTransferError,
)
from ico_bridge.manifest import validate_pull_manifest_gates
from ico_bridge.pull_runtime import DefaultPullRuntime, runtime_getenv, runtime_utc_now
from ico_bridge.pull_sources import (
    AwsS3PullSource,
    AzureBlobSasPullSource,
    GcpGcsPullSource,
    PullSource,
    sanitize_text,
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
    dest_dir: Path
    manifest_path: Path
    receipt_path: Path
    receipt: Dict[str, Any] = field(default_factory=dict)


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


def run_pull(options: PullOptions, runtime: Optional[Any] = None) -> PullResult:
    """Pull a verified v2 run from cloud BYO storage to local --dest-dir."""
    rt = runtime if runtime is not None else DefaultPullRuntime()
    if options.dest_dir is None:
        raise BridgeUsageError("--dest-dir is required for local operator pull.")

    dest_dir = Path(options.dest_dir).resolve()
    source = _resolve_pull_source(options, rt)
    started_at = _iso_utc(runtime_utc_now(rt))

    # Phase 0: Fetch and validate manifest.json BEFORE creating or downloading any dataset files.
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
    )
