# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Command-line interface for ico-bridge."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Any, List, Optional

from ico_bridge import __version__
from ico_bridge.errors import BridgeError
from ico_bridge.models import BridgeOptions
from ico_bridge.pull import PullOptions, run_pull
from ico_bridge.pull_sources import reject_cli_sas_signatures, sanitize_text
from ico_bridge.runner import run_bridge


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ico-bridge",
        description=(
            "Operator-side DuckDB streaming bridge converting ico-tools v2 "
            "manifests and Parquet exports into legacy v1 CSVs and local "
            "Reconciliation Sign-Off Pack checks."
        ),
        epilog=(
            "Subcommands:\n"
            "  ico-bridge pull --help   Pull a verified v2 run from AWS S3, GCP GCS, "
            "or Azure Blob to a local directory or ADLS Gen2 landing zone."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--manifest",
        "-m",
        required=True,
        help="Path to v2 manifest.json.",
    )
    parser.add_argument(
        "--output-dir",
        "-o",
        required=True,
        help="Directory where bridge CSV outputs and reconciliation_summary.json are written.",
    )
    parser.add_argument(
        "--include-amortized",
        action="store_true",
        default=False,
        help=(
            "Azure: explicitly emit a separate AmortizedCost v1 CSV in addition "
            "to the default ActualCost-only CSV."
        ),
    )
    parser.add_argument(
        "--allow-channel-partner",
        action="store_true",
        default=False,
        help=(
            "Explicitly acknowledge Channel Partner / pro-forma billing runs "
            "(scope.commercial_pricing_valid: false)."
        ),
    )
    parser.add_argument(
        "--memory-limit",
        default="1536MB",
        help="DuckDB memory_limit ceiling (default: 1536MB; must stay < 2GB).",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=None,
        help="Optional DuckDB worker thread count.",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        default=False,
        help="Fail on partial/warning reconciliation conditions.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    return parser


def build_pull_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ico-bridge pull",
        description=(
            "Pull a verified ico-tools v2 extraction run from temporary read-only "
            "AWS S3, GCP GCS, or Azure Blob storage to a local directory or directly "
            "into Intellibold's ADLS Gen2 landing zone."
        ),
    )
    parser.add_argument(
        "--source",
        default=None,
        help=(
            "Read-only source run URI (s3://<bucket>/<prefix>, gs://<bucket>/<prefix>, "
            "or Azure Blob base HTTPS URL without query signature)."
        ),
    )
    parser.add_argument(
        "--dest-dir",
        default=None,
        help=(
            "Local destination directory where the verified run and transfer_receipt.json "
            "are written (mutually exclusive with ADLS Gen2 --target-sas-* flags)."
        ),
    )
    parser.add_argument(
        "--target-sas-file",
        default=None,
        help=(
            "Path to a file containing Intellibold's target ADLS Gen2 SAS URL, or '-' for stdin "
            "(mutually exclusive with --dest-dir; alternative: ICO_TARGET_SAS_URL or hidden TTY prompt)."
        ),
    )
    parser.add_argument(
        "--target-sas-env",
        default=None,
        help=(
            "Environment variable name holding Intellibold's target ADLS Gen2 SAS URL "
            "(default: ICO_TARGET_SAS_URL; mutually exclusive with --dest-dir)."
        ),
    )
    parser.add_argument(
        "--require-server-side",
        action="store_true",
        default=False,
        help=(
            "Hard-fail (exit 2) if server-side Azure Put Block From URL is unavailable or "
            "blocked instead of falling back to bounded-RAM in-memory streaming."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help=(
            "Validate manifest, policy gates, source accessibility, resolved transport, and "
            "target connectivity without uploading data or writing transfer_receipt.json."
        ),
    )
    parser.add_argument(
        "--non-interactive",
        action="store_true",
        default=False,
        help="Disable interactive hidden TTY prompts; fail fast with exit 2 when input is required.",
    )
    parser.add_argument(
        "--block-size-mb",
        type=int,
        default=8,
        help="Chunk/block size in MiB for Put Block / Put Block From URL staging (1-100; default 8).",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=4,
        help="Maximum transient HTTP retry attempts per request (default 4).",
    )
    parser.add_argument(
        "--aws-role-arn",
        default=None,
        help="AWS cross-account IAM Role ARN to assume via AWS CLI.",
    )
    parser.add_argument(
        "--aws-external-id",
        default=None,
        help="Required ExternalId for AWS cross-account IAM Role assumption.",
    )
    parser.add_argument(
        "--aws-profile",
        default=None,
        help="Optional AWS CLI profile for calling sts assume-role.",
    )
    parser.add_argument(
        "--aws-region",
        default=None,
        help="Optional AWS region for sts assume-role and S3 transfers.",
    )
    parser.add_argument(
        "--aws-session-name",
        default="ico-bridge-pull",
        help="Session name passed to aws sts assume-role (default: ico-bridge-pull).",
    )
    parser.add_argument(
        "--gcp-impersonate-service-account",
        default=None,
        help="Optional GCP service account email to impersonate via gcloud (uses ADC when omitted).",
    )
    parser.add_argument(
        "--gcp-project",
        default=None,
        help="Optional GCP project passed to gcloud storage commands.",
    )
    parser.add_argument(
        "--source-sas-file",
        default=None,
        help="Path to file containing Azure read-only SAS URL or query string ('-' for stdin).",
    )
    parser.add_argument(
        "--source-sas-env",
        default="ICO_SOURCE_SAS_URL",
        help="Environment variable name holding Azure read-only SAS URL (default: ICO_SOURCE_SAS_URL).",
    )
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        default=False,
        help="Explicitly allow pulling a manifest with status 'partial'.",
    )
    parser.add_argument(
        "--allow-channel-partner",
        action="store_true",
        default=False,
        help=(
            "Explicitly acknowledge Channel Partner / pro-forma billing runs "
            "(scope.commercial_pricing_valid: false)."
        ),
    )
    parser.add_argument(
        "--receipt-out",
        default=None,
        help="Optional additional local file path where a copy of transfer_receipt.json is written.",
    )
    return parser


def _main_pull(pull_args: List[str], *, runtime: Optional[Any] = None) -> int:
    try:
        reject_cli_sas_signatures(pull_args)
    except BridgeError as exc:
        print(f"ERROR: {sanitize_text(str(exc))}", file=sys.stderr)
        return exc.exit_code

    parser = build_pull_parser()
    try:
        ns = parser.parse_args(pull_args)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    options = PullOptions(
        source=ns.source,
        dest_dir=Path(ns.dest_dir) if ns.dest_dir else None,
        target_sas_file=ns.target_sas_file,
        target_sas_env=ns.target_sas_env,
        require_server_side=ns.require_server_side,
        dry_run=ns.dry_run,
        non_interactive=ns.non_interactive,
        block_size_mb=ns.block_size_mb,
        max_retries=ns.max_retries,
        aws_role_arn=ns.aws_role_arn,
        aws_external_id=ns.aws_external_id,
        aws_profile=ns.aws_profile,
        aws_region=ns.aws_region,
        aws_session_name=ns.aws_session_name,
        gcp_impersonate_service_account=ns.gcp_impersonate_service_account,
        gcp_project=ns.gcp_project,
        source_sas_file=ns.source_sas_file,
        source_sas_env=ns.source_sas_env,
        allow_partial=ns.allow_partial,
        allow_channel_partner=ns.allow_channel_partner,
        receipt_out=Path(ns.receipt_out) if ns.receipt_out else None,
    )
    try:
        result = run_pull(options, runtime=runtime)
    except KeyboardInterrupt:
        print("ERROR: Pull interrupted by user.", file=sys.stderr)
        return 130
    except BridgeError as exc:
        print(f"ERROR: {sanitize_text(str(exc))}", file=sys.stderr)
        return exc.exit_code

    if result.dry_run:
        print(
            sanitize_text(
                f"ico-bridge pull dry-run ok: hyperscaler={result.hyperscaler} "
                f"run_id={result.run_id} target={result.destination_uri} "
                f"transport={result.transport} sas_mode={result.sas_mode}"
            )
        )
        return 0

    totals = result.receipt.get("totals", {})
    receipt_loc = str(result.receipt_path) if result.receipt_path is not None else "transfer_receipt.json"
    print(
        sanitize_text(
            f"ico-bridge pull complete: hyperscaler={result.hyperscaler} "
            f"run_id={result.run_id} destination={result.destination_uri} "
            f"files={totals.get('total_files', 0)} "
            f"skipped={totals.get('skipped_verified_files', 0)} "
            f"receipt={receipt_loc}"
        )
    )
    return 0


def main(argv: Optional[List[str]] = None, *, runtime: Optional[Any] = None) -> int:
    raw_args = sys.argv[1:] if argv is None else list(argv)
    if raw_args and raw_args[0] == "pull":
        return _main_pull(raw_args[1:], runtime=runtime)

    parser = build_parser()
    try:
        ns = parser.parse_args(raw_args)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    options = BridgeOptions(
        include_amortized=ns.include_amortized,
        allow_channel_partner=ns.allow_channel_partner,
        memory_limit=ns.memory_limit,
        threads=ns.threads,
        strict=ns.strict,
    )
    try:
        result = run_bridge(ns.manifest, ns.output_dir, options)
    except BridgeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return exc.exit_code

    print(
        f"ico-bridge complete: hyperscaler={result.hyperscaler} "
        f"outputs={len(result.outputs)} summary={result.summary_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
