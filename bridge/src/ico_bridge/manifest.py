# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Manifest v2 loader, fail-fast schema_profile validator, Channel Partner gate, and file integrity checks."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

from ico_bridge.errors import (
    BridgeIntegrityError,
    ChannelPartnerGateError,
    ManifestValidationError,
    PartialManifestGateError,
    UnknownSchemaProfileError,
)
from ico_bridge.models import BridgeOptions, ResolvedDataset, ResolvedFile
from ico_bridge.registries import (
    MANIFEST_SCHEMA_VERSION,
    SCHEMA_PROFILES,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    VALID_BILLING_BASES,
    VALID_CHECKSUM_ALGORITHMS,
    VALID_COMPRESSIONS,
    VALID_DATASET_KINDS,
    VALID_DATASET_STATUSES,
    VALID_FORMATS,
    VALID_HYPERSCALERS,
    VALID_MANIFEST_STATUSES,
)

CHANNEL_PARTNER_BANNER = (
    "CHANNEL PARTNER / PRO-FORMA BILLING WARNING: scope.commercial_pricing_valid is false. "
    "Output contains retail, reseller, or pro-forma rates — do NOT use for contracted "
    "commercial pricing or Savings Opportunity modeling without audited override."
)

_SHA256_CHUNK_SIZE = 1024 * 1024  # 1 MiB streaming chunks
_YYYY_MM_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def _stream_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_SHA256_CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _validate_dataset_file_path(
    rel_path_raw: Any,
    dataset_name: Any,
    context_label: str,
) -> str:
    """Validate that files[].path is relative, has no '..' segments, and starts with datasets/<name>/."""
    if not isinstance(rel_path_raw, str) or not rel_path_raw.strip():
        raise ManifestValidationError(f"{context_label}.path must be a non-empty string.")
    if "\\" in rel_path_raw or PurePosixPath(rel_path_raw).is_absolute() or Path(rel_path_raw).is_absolute():
        raise ManifestValidationError(
            f"{context_label}.path must be a relative POSIX path: {rel_path_raw!r}"
        )
    if ".." in rel_path_raw.split("/"):
        raise ManifestValidationError(
            f"{context_label}.path must not contain '..' path segments (path traversal rejected): {rel_path_raw!r}"
        )
    if isinstance(dataset_name, str) and dataset_name.strip():
        expected_prefix = f"datasets/{dataset_name}/"
        if not rel_path_raw.startswith(expected_prefix) or not rel_path_raw[len(expected_prefix) :].strip("/"):
            raise ManifestValidationError(
                f"{context_label}.path must start with {expected_prefix!r} and name a file within it: "
                f"{rel_path_raw!r}"
            )
    return rel_path_raw


def load_manifest(manifest_path: Path) -> Dict[str, Any]:
    """Read and parse manifest.json from disk."""
    if not manifest_path.is_file():
        raise ManifestValidationError(f"Manifest file not found: {manifest_path}")
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ManifestValidationError(f"Invalid JSON in manifest {manifest_path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ManifestValidationError("Manifest root must be a JSON object.")
    return data


def validate_manifest_and_gates(
    manifest: Dict[str, Any],
    options: BridgeOptions,
) -> Tuple[str, bool, bool]:
    """Validate manifest v2 structure, canonical schema_profiles, and Channel Partner gate.

    Returns ``(hyperscaler, is_channel_partner, commercial_pricing_valid)``.
    Raises fail-fast errors before any output files are created.
    """
    schema_version = manifest.get("schema_version")
    if schema_version != MANIFEST_SCHEMA_VERSION:
        raise ManifestValidationError(
            f"Unsupported manifest schema_version {schema_version!r}; "
            f"expected {MANIFEST_SCHEMA_VERSION!r}."
        )

    hyperscaler = manifest.get("hyperscaler")
    if not isinstance(hyperscaler, str) or hyperscaler not in VALID_HYPERSCALERS:
        raise ManifestValidationError(
            f"Unsupported or missing hyperscaler {hyperscaler!r}; "
            f"expected one of {sorted(VALID_HYPERSCALERS)}."
        )

    datasets = manifest.get("datasets")
    if not isinstance(datasets, list):
        raise ManifestValidationError("Manifest 'datasets' must be a list.")

    allowed_for_hyperscaler = set(SCHEMA_PROFILES_BY_HYPERSCALER[hyperscaler])
    for idx, ds in enumerate(datasets):
        if not isinstance(ds, dict):
            raise ManifestValidationError(f"datasets[{idx}] must be an object.")
        profile = ds.get("schema_profile")
        if not isinstance(profile, str) or profile not in SCHEMA_PROFILES:
            raise UnknownSchemaProfileError(
                f"datasets[{idx}] ({ds.get('name', '<unnamed>')!r}) declares unrecognized "
                f"schema_profile {profile!r}. Failing fast."
            )
        if profile not in allowed_for_hyperscaler:
            raise UnknownSchemaProfileError(
                f"datasets[{idx}] ({ds.get('name', '<unnamed>')!r}) declares schema_profile "
                f"{profile!r}, which does not belong to hyperscaler {hyperscaler!r}."
            )
        ds_kind = ds.get("kind")
        if ds_kind not in VALID_DATASET_KINDS:
            raise ManifestValidationError(
                f"datasets[{idx}] has invalid kind {ds_kind!r}."
            )
        ds_basis = ds.get("billing_basis")
        if ds_basis is not None and ds_basis not in VALID_BILLING_BASES:
            raise ManifestValidationError(
                f"datasets[{idx}] has invalid billing_basis {ds_basis!r}."
            )
        ds_format = ds.get("format")
        if ds_format not in VALID_FORMATS:
            raise ManifestValidationError(
                f"datasets[{idx}] has invalid format {ds_format!r}."
            )
        ds_comp = ds.get("compression")
        if ds_comp not in VALID_COMPRESSIONS:
            raise ManifestValidationError(
                f"datasets[{idx}] has invalid compression {ds_comp!r}."
            )
        ds_status = ds.get("status")
        if ds_status not in VALID_DATASET_STATUSES:
            raise ManifestValidationError(
                f"datasets[{idx}] has invalid status {ds_status!r}."
            )
        files = ds.get("files")
        if not isinstance(files, list):
            raise ManifestValidationError(
                f"datasets[{idx}].files must be a list."
            )
        declared_count = ds.get("file_count")
        if declared_count is not None and declared_count != len(files):
            raise ManifestValidationError(
                f"datasets[{idx}] file_count ({declared_count}) does not match "
                f"len(files) ({len(files)})."
            )
        for f_idx, f_entry in enumerate(files):
            if not isinstance(f_entry, dict):
                raise ManifestValidationError(
                    f"datasets[{idx}].files[{f_idx}] must be an object."
                )
            _validate_dataset_file_path(
                f_entry.get("path"),
                ds.get("name"),
                f"datasets[{idx}].files[{f_idx}]",
            )
            period = f_entry.get("period")
            if not isinstance(period, str) or not _YYYY_MM_RE.match(period):
                raise ManifestValidationError(
                    f"datasets[{idx}].files[{f_idx}].period must be a valid YYYY-MM string "
                    f"(never null); got {period!r}."
                )

    scope = manifest.get("scope")
    if not isinstance(scope, dict):
        raise ManifestValidationError("Manifest 'scope' must be an object.")

    is_channel_partner = bool(scope.get("is_channel_partner", False))
    commercial_pricing_valid = bool(scope.get("commercial_pricing_valid", True))

    if (not commercial_pricing_valid or is_channel_partner) and not options.allow_channel_partner:
        raise ChannelPartnerGateError(
            "Refusing to run bridge on a Channel Partner / non-contracted pricing manifest "
            "(scope.commercial_pricing_valid is false or scope.is_channel_partner is true). "
            "Re-run with --allow-channel-partner (or BridgeOptions(allow_channel_partner=True)) "
            "to acknowledge retail/pro-forma pricing."
        )

    return hyperscaler, is_channel_partner, commercial_pricing_valid


def validate_artifact_rel_path(artifact_raw: Any, context_label: str) -> str:
    """Validate that an auxiliary handoff.artifacts entry is a safe relative POSIX path."""
    if not isinstance(artifact_raw, str) or not artifact_raw.strip():
        raise ManifestValidationError(f"{context_label} must be a non-empty string.")
    if "\\" in artifact_raw or PurePosixPath(artifact_raw).is_absolute() or Path(artifact_raw).is_absolute():
        raise ManifestValidationError(
            f"{context_label} must be a relative POSIX path: {artifact_raw!r}"
        )
    parts = artifact_raw.split("/")
    if ".." in parts or "." in parts or any(p == "" for p in parts):
        raise ManifestValidationError(
            f"{context_label} contains unsafe path segments (path traversal rejected): {artifact_raw!r}"
        )
    return artifact_raw


def validate_pull_manifest_gates(
    manifest: Dict[str, Any],
    *,
    allow_partial: bool = False,
    allow_channel_partner: bool = False,
    confirm_partial: Optional[Callable[[], bool]] = None,
    confirm_channel_partner: Optional[Callable[[], bool]] = None,
) -> Tuple[str, str, bool, bool]:
    """Validate manifest v2 structure plus pull hard-fail and opt-in policy gates.

    Hard-fails (exit 2) on:
    - invalid schema_version, hyperscaler, datasets[], schema_profiles, or path traversal
    - transfer_receipt.json listed in handoff.artifacts
    - status == 'blocked' or status == 'dry_run' (never overridable)
    - Channel Partner / commercial_pricing_valid == False unless allow_channel_partner is True
      or interactive TTY confirmation callback returns True
    - status == 'partial' unless allow_partial is True or interactive TTY confirmation
      callback returns True

    Returns ``(hyperscaler, manifest_status, is_channel_partner, commercial_pricing_valid)``.
    """
    if not isinstance(manifest, dict):
        raise ManifestValidationError("Manifest root must be a JSON object.")

    manifest_status = manifest.get("status")
    if not isinstance(manifest_status, str) or manifest_status not in VALID_MANIFEST_STATUSES:
        raise ManifestValidationError(
            f"Unsupported or missing manifest status {manifest_status!r}; "
            f"expected one of {sorted(VALID_MANIFEST_STATUSES)}."
        )
    if manifest_status in ("blocked", "dry_run"):
        raise ManifestValidationError(
            f"Refusing to pull run with manifest status {manifest_status!r}."
        )

    # Validate all structural rules BEFORE prompting for any interactive confirmation gates.
    hyperscaler, is_channel_partner, commercial_pricing_valid = validate_manifest_and_gates(
        manifest,
        BridgeOptions(allow_channel_partner=True),
    )

    tool = manifest.get("tool")
    if isinstance(tool, dict):
        if tool.get("dry_run") is True:
            raise ManifestValidationError(
                "Refusing to pull run with manifest.tool.dry_run=true."
            )
        run_id_raw = tool.get("run_id")
        if run_id_raw is not None:
            if (
                not isinstance(run_id_raw, str)
                or not run_id_raw.strip()
                or "/" in run_id_raw
                or "\\" in run_id_raw
                or ".." in run_id_raw
                or run_id_raw in (".", "..")
            ):
                raise ManifestValidationError(
                    f"Manifest tool.run_id contains unsafe path characters: {run_id_raw!r}"
                )

    for ds_idx, ds in enumerate(manifest.get("datasets", [])):
        for f_idx, f_entry in enumerate(ds.get("files", [])):
            expected_bytes = f_entry.get("bytes")
            if expected_bytes is not None:
                if (
                    not isinstance(expected_bytes, int)
                    or isinstance(expected_bytes, bool)
                    or expected_bytes < 0
                ):
                    raise ManifestValidationError(
                        f"datasets[{ds_idx}].files[{f_idx}].bytes must be a non-negative integer."
                    )
            checksum = f_entry.get("checksum")
            if checksum is not None:
                if not isinstance(checksum, dict):
                    raise ManifestValidationError(
                        f"datasets[{ds_idx}].files[{f_idx}].checksum must be an object or null."
                    )
                algo = checksum.get("algorithm")
                if algo is not None and algo not in VALID_CHECKSUM_ALGORITHMS:
                    raise ManifestValidationError(
                        f"datasets[{ds_idx}].files[{f_idx}] has invalid checksum algorithm {algo!r}."
                    )

    handoff = manifest.get("handoff")
    if handoff is not None:
        if not isinstance(handoff, dict):
            raise ManifestValidationError("Manifest 'handoff' must be an object.")
        artifacts = handoff.get("artifacts")
        if artifacts is not None:
            if not isinstance(artifacts, list):
                raise ManifestValidationError("Manifest 'handoff.artifacts' must be a list.")
            for a_idx, artifact in enumerate(artifacts):
                validated_art = validate_artifact_rel_path(artifact, f"handoff.artifacts[{a_idx}]")
                if validated_art == "transfer_receipt.json":
                    raise ManifestValidationError(
                        "handoff.artifacts must not list 'transfer_receipt.json' "
                        "(transfer_receipt.json is written strictly last by the transfer tool)."
                    )

    if (not commercial_pricing_valid or is_channel_partner) and not allow_channel_partner:
        if confirm_channel_partner is None or not confirm_channel_partner():
            raise ChannelPartnerGateError(
                "Refusing to pull a Channel Partner / non-contracted pricing manifest "
                "(scope.commercial_pricing_valid is false or scope.is_channel_partner is true). "
                "Re-run with --allow-channel-partner (or confirm interactively in a TTY) "
                "to acknowledge retail/pro-forma pricing."
            )

    if manifest_status == "partial" and not allow_partial:
        if confirm_partial is None or not confirm_partial():
            raise PartialManifestGateError(
                "Refusing to pull a partial extraction run (manifest.status is 'partial'). "
                "Re-run with --allow-partial (or confirm interactively in a TTY) "
                "to explicitly acknowledge partial coverage."
            )

    return hyperscaler, manifest_status, is_channel_partner, commercial_pricing_valid


def resolve_and_verify_datasets(
    manifest: Dict[str, Any],
    manifest_dir: Path,
) -> Tuple[ResolvedDataset, ...]:
    """Resolve ONLY files explicitly enumerated in manifest.datasets[].files[] and verify integrity.

    Orphaned files on disk are never discovered or loaded. Every enumerated file is verified
    for path confinement within manifest_dir, existence, exact file.bytes size (when declared),
    and local streaming sha256 when checksum.algorithm == 'sha256'.
    """
    resolved_manifest_dir = manifest_dir.resolve()
    resolved_datasets: List[ResolvedDataset] = []

    for ds in manifest.get("datasets", []):
        resolved_files: List[ResolvedFile] = []
        for f_idx, f_entry in enumerate(ds.get("files", [])):
            if not isinstance(f_entry, dict):
                raise ManifestValidationError(
                    f"Dataset {ds.get('name')!r} files[{f_idx}] must be an object."
                )
            rel_path_raw = _validate_dataset_file_path(
                f_entry.get("path"),
                ds.get("name"),
                f"Dataset {ds.get('name')!r} files[{f_idx}]",
            )
            rel_candidate = Path(rel_path_raw)
            abs_path = (resolved_manifest_dir / rel_candidate).resolve()
            if not abs_path.is_relative_to(resolved_manifest_dir):
                raise ManifestValidationError(
                    f"Manifest file path escapes manifest directory (path traversal rejected): {rel_path_raw!r}"
                )
            if not abs_path.is_file():
                raise BridgeIntegrityError(
                    f"Enumerated file missing on disk for dataset {ds.get('name')!r}: {rel_path_raw}"
                )

            actual_bytes = abs_path.stat().st_size
            expected_bytes: Optional[int] = f_entry.get("bytes")
            if expected_bytes is not None:
                if not isinstance(expected_bytes, int) or isinstance(expected_bytes, bool):
                    raise ManifestValidationError(
                        f"Dataset {ds.get('name')!r} files[{f_idx}].bytes must be an integer."
                    )
                if actual_bytes != expected_bytes:
                    raise BridgeIntegrityError(
                        f"File bytes mismatch for {rel_path_raw}: "
                        f"manifest declares {expected_bytes} bytes, disk has {actual_bytes} bytes."
                    )

            checksum = f_entry.get("checksum")
            algo: Optional[str] = None
            value: Optional[str] = None
            sha256_verified = False
            if isinstance(checksum, dict):
                algo = checksum.get("algorithm")
                value = checksum.get("value")
                if algo is not None and algo not in VALID_CHECKSUM_ALGORITHMS:
                    raise ManifestValidationError(
                        f"Invalid checksum algorithm {algo!r} for {rel_path_raw}."
                    )
                if algo == "sha256":
                    if not isinstance(value, str) or not value.strip():
                        raise ManifestValidationError(
                            f"Missing sha256 checksum value for {rel_path_raw}."
                        )
                    actual_sha = _stream_sha256(abs_path)
                    if actual_sha.lower() != value.strip().lower():
                        raise BridgeIntegrityError(
                            f"Local sha256 checksum mismatch for {rel_path_raw}: "
                            f"expected {value.strip().lower()}, computed {actual_sha.lower()}."
                        )
                    sha256_verified = True

            resolved_files.append(
                ResolvedFile(
                    relative_path=rel_path_raw,
                    path=abs_path,
                    period=f_entry.get("period"),
                    expected_bytes=expected_bytes,
                    actual_bytes=actual_bytes,
                    row_count=f_entry.get("row_count"),
                    checksum_algorithm=algo,
                    checksum_value=value,
                    sha256_verified=sha256_verified,
                )
            )

        resolved_datasets.append(
            ResolvedDataset(
                name=str(ds.get("name", "")),
                kind=str(ds["kind"]),
                billing_basis=ds.get("billing_basis"),
                invoice_reconcilable=bool(ds.get("invoice_reconcilable", False)),
                schema_profile=str(ds["schema_profile"]),
                format=str(ds["format"]),
                compression=str(ds["compression"]),
                status=str(ds["status"]),
                declared_row_count=ds.get("row_count"),
                files=tuple(resolved_files),
                raw=ds,
            )
        )

    return tuple(resolved_datasets)
