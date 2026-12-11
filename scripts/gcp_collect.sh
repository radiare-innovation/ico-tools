#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
#
# gcp_collect.sh — ico-tools v2 GCP 36-Month Billing Export Collector
#
# Single-file, zero-pip control-plane script that orchestrates server-side
# BigQuery EXPORT DATA (Parquet + Snappy) into Customer-owned BYO GCS staging
# (or pre-flight-guarded direct .csv.gz fallback for small read-only runs).
#
# Runtime requirements: bash, python3 (3.9+, stdlib only), gcloud + bq CLI.

set -euo pipefail

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 (3.9+) is required." >&2
  exit 1
fi

# Pass embedded Python script via fd 3 so fd 0 stays attached to the real TTY
# for interactive discovery and disclaimer prompts.
exec python3 /dev/fd/3 "$@" 3<<'PYEOF'
# --- BEGIN EMBEDDED PYTHON ---
import calendar
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

TOOL_NAME = "gcp_collect.sh"
TOOL_VERSION = "2.0.0"

# Direct-mode pre-flight guardrails (ADR-0001)
DIRECT_MAX_ROWS = 500_000
DIRECT_MAX_UNCOMPRESSED_BYTES = 400 * 1024 * 1024  # 400 MB Cloud Shell cap
DIRECT_MIN_FREE_DISK_BYTES = 1536 * 1024 * 1024  # 1.5 GB free disk floor
BYTES_PER_ROW_DETAILED = 1100
BYTES_PER_ROW_STANDARD = 700

# On-Demand BigQuery pricing estimate ($6.25 per TiB after 1 TiB/mo free tier)
BQ_ONDEMAND_USD_PER_TIB = 6.25

BQ_REST_BASE = "https://bigquery.googleapis.com/bigquery/v2"
GCE_ZONE_METADATA_URL = "http://metadata.google.internal/computeMetadata/v1/instance/zone"

# Canonical GCP schema_profile IDs (MANIFEST_SCHEMA.md)
SCHEMA_PROFILE_DETAILED = "gcp.billing.detailed.v2"
SCHEMA_PROFILE_STANDARD = "gcp.billing.standard.v2"
SCHEMA_PROFILE_CUD_ANALYSIS = "gcp.cud.analysis.v2"
SCHEMA_PROFILE_CUD_SUBSCRIPTIONS = "gcp.cud.subscriptions.v2"
SCHEMA_PROFILE_PRICING = "gcp.pricing.export.v2"
SCHEMA_PROFILE_COMPUTE_COMMITMENTS = "gcp.compute.commitments.v2"


class _CliExit(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(str(code))
        self.code = code


class CmdResult:
    def __init__(self, returncode: int = 0, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class HttpResponse:
    def __init__(
        self,
        status: int = 200,
        body: bytes = b"",
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        self.status = status
        self.body = body
        self.headers = dict(headers) if headers else {}

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


class RealRuntime:
    """Production runtime adapter backed by OS subprocesses, stdlib HTTP, and TTY."""

    def __init__(self) -> None:
        self.env: Dict[str, str] = dict(os.environ)

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,  # noqa: A002
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        merged_env = None
        if env is not None:
            merged_env = dict(os.environ)
            merged_env.update(env)
        try:
            proc = subprocess.run(
                list(cmd),
                input=input,
                capture_output=True,
                text=True,
                env=merged_env,
                cwd=cwd,
                timeout=timeout,
            )
            return CmdResult(proc.returncode, proc.stdout, proc.stderr)
        except FileNotFoundError as exc:
            return CmdResult(127, "", f"{cmd[0]}: command not found ({exc})")

    def run_cmd_with_heartbeat(
        self,
        cmd: Sequence[str],
        label: str,
        logger: "_RunLogger",
        interval_seconds: float = 20.0,
    ) -> Tuple[CmdResult, float]:
        start = self.now()
        try:
            proc = subprocess.Popen(
                list(cmd),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        except FileNotFoundError as exc:
            return CmdResult(127, "", f"{cmd[0]}: command not found ({exc})"), 0.0
        last_hb = start
        while proc.poll() is None:
            now = self.now()
            if now - last_hb >= interval_seconds:
                logger.heartbeat(
                    f"[{label}] BigQuery job still running (elapsed {_fmt_elapsed(now - start)})"
                )
                last_hb = now
            self.sleep(1.0)
        out, err = proc.communicate()
        elapsed = round(self.now() - start, 1)
        return CmdResult(proc.returncode or 0, out or "", err or ""), elapsed

    def stream_cmd_to_gzip(
        self,
        cmd: Sequence[str],
        tmp_path: str,
    ) -> Tuple[int, int, Optional[str], str]:
        """Stream stdout of a CSV query directly into a gzip file without uncompressed copies."""
        try:
            proc = subprocess.Popen(list(cmd), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        except FileNotFoundError as exc:
            return 127, 0, None, f"{cmd[0]}: command not found ({exc})"
        row_count = 0
        header_seen = False
        first_line_err: Optional[str] = None
        with open(tmp_path, "wb") as raw_f:
            with gzip.GzipFile(fileobj=raw_f, mode="wb") as gz:
                assert proc.stdout is not None
                for raw_line in proc.stdout:
                    if not header_seen:
                        decoded = raw_line.decode("utf-8", errors="replace").strip()
                        if re.match(
                            r"^(BigQuery error|Error in query string|ERROR:|FAILED)",
                            decoded,
                            re.I,
                        ):
                            first_line_err = decoded
                        header_seen = True
                    else:
                        row_count += 1
                    gz.write(raw_line)
        assert proc.stderr is not None
        stderr_txt = proc.stderr.read().decode("utf-8", errors="replace").strip()
        rc = proc.wait()
        return rc, row_count, first_line_err, stderr_txt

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
            headers=dict(headers or {}),
            method=method.upper(),
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or 30) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return HttpResponse(status=int(resp.status), body=resp.read(), headers=resp_headers)
        except urllib.error.HTTPError as exc:
            raw = exc.read() if exc.fp is not None else b""
            resp_headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])}
            return HttpResponse(status=int(exc.code), body=raw, headers=resp_headers)
        except urllib.error.URLError as exc:
            return HttpResponse(status=0, body=str(exc).encode("utf-8"), headers={})

    def now(self) -> float:
        return time.time()

    def utc_now(self) -> dt.datetime:
        return dt.datetime.now(dt.timezone.utc)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def is_tty(self) -> bool:
        return bool(sys.stdin.isatty() and sys.stdout.isatty())

    def prompt(self, message: str = "") -> str:
        return input(message)

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return self.env.get(key, default)

    def disk_free(self, path: str) -> int:
        return int(shutil.disk_usage(path).free)


def _fmt_bytes(num_bytes: int) -> str:
    val = float(max(0, int(num_bytes)))
    if val < 1024:
        return f"{int(val)} B"
    if val < 1024 ** 2:
        return f"{val / 1024:.1f} KiB"
    if val < 1024 ** 3:
        return f"{val / (1024 ** 2):.1f} MiB"
    return f"{val / (1024 ** 3):.2f} GiB"


def _fmt_elapsed(seconds: float) -> str:
    sec = max(0, int(seconds))
    return f"{sec // 60:02d}:{sec % 60:02d}"


class _RunLogger:
    def __init__(self, runtime: Any, verbose: bool = False, non_interactive: bool = False) -> None:
        self._rt = runtime
        self.verbose = verbose
        self.non_interactive = non_interactive
        self.live_tty = bool(runtime.is_tty() and not non_interactive)
        self._live_active = False
        self._last_progress_hb = -1e9
        self.lines: List[str] = []

    def configure(self, *, verbose: bool = False, non_interactive: bool = False) -> None:
        self.verbose = verbose
        self.non_interactive = non_interactive
        self.live_tty = bool(self._rt.is_tty() and not non_interactive)

    def clear_status(self) -> None:
        if self._live_active:
            sys.stdout.write("\r\033[K")
            sys.stdout.flush()
            self._live_active = False

    def status(self, msg: str) -> None:
        if self.live_tty:
            sys.stdout.write(f"\r\033[K{msg}")
            sys.stdout.flush()
            self._live_active = True

    def progress_tick(self, msg: str, interval_seconds: float = 15.0) -> None:
        if self.live_tty:
            self.status(f"  ... {msg}")
            return
        now = self._rt.now()
        if now - self._last_progress_hb >= interval_seconds:
            self._last_progress_hb = now
            self.heartbeat(msg)

    def log_only(self, msg: str) -> None:
        ts = self._rt.utc_now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}" if msg else ""
        self.lines.append(line)

    def log(self, msg: str = "", err: bool = False) -> None:
        self.clear_status()
        ts = self._rt.utc_now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}" if msg else ""
        self.lines.append(line)
        stream = sys.stderr if err else sys.stdout
        print(msg, file=stream, flush=True)

    def step(self, num: int, title: str, subtitle: str) -> None:
        self.log(f"\n[{num}/5] {title}")
        if subtitle:
            self.log(f"  {subtitle}")

    def milestone(
        self,
        done: int,
        total: int,
        tag: str,
        msg: str,
        *,
        always_print: bool = False,
    ) -> None:
        ts = self._rt.utc_now().strftime("%H:%M:%S")
        entry = f"[{done}/{total}] [{tag}] {msg}"
        self.lines.append(f"[{ts}] {entry}")
        if self.live_tty:
            if always_print or self.verbose or tag in ("WARN", "FAIL"):
                self.clear_status()
                print(f"  {entry}", flush=True)
            else:
                self.status(f"  {entry}")
        else:
            print(f"[{ts}] {entry}", flush=True)

    def debug(self, msg: str) -> None:
        self.log_only(f"  [verbose] {msg}")
        if self.verbose:
            self.clear_status()
            print(f"  [verbose] {msg}", flush=True)

    def heartbeat(self, msg: str) -> None:
        ts = self._rt.utc_now().strftime("%H:%M:%S")
        self.lines.append(f"[{ts}]   ... {msg}")
        if self.live_tty:
            self.status(f"  ... {msg}")
        else:
            print(f"[{ts}]   ... {msg}", flush=True)

    def prompt(self, message: str = "") -> str:
        self.clear_status()
        return self._rt.prompt(message)


USAGE = f"""{TOOL_NAME} ({TOOL_VERSION}) — GCP 36-Month Billing Export Collector

Usage:
  bash {TOOL_NAME} [OPTIONS]

Window options:
  --months N                    Complete calendar months to export (default: 36)
  --start-month YYYY-MM         Explicit start month (inclusive)
  --end-month YYYY-MM           Explicit end month (inclusive)
  --include-current-month       Include the current open (partial) calendar month

Destination & mode options:
  --mode auto|storage|direct    Execution mode (default: auto)
  --dest URI                    BYO GCS destination: gs://<bucket>[/prefix]
                                (must be co-located with BigQuery dataset)
  --billing-account ID          Billing Account ID (XXXXXX-XXXXXX-XXXXXX; auto-discovered)
  --project ID                  BigQuery hosting project ID (auto-discovered)
  --dataset NAME                Primary BigQuery billing dataset (auto-discovered)
  --location LOC                Override auto-detected BigQuery dataset location
  --extra-tables SPECS          Comma-separated extra BigQuery tables (proj.ds.tbl,...)
                                for UNION ALL when datasets were repointed mid-history
  --run-id ID                   Explicit run identifier (default: UTC timestamp)
  --resume GS_URI               Resume an interrupted storage-mode run from remote checkpoint.json
                                (e.g., gs://<bucket>[/prefix]/<run_id>)
  --force-direct                Override Cloud Shell row/size gate on local workstations
  --out PATH                    Local output directory (direct mode) or dry-run JSON report path

Control & governance options:
  --customer-id ID              Customer identifier recorded in manifest.json
  --dry-run                     Read-only discovery + 3-stage pre-flight (writes no billing data)
  --non-interactive             Disable prompts (requires explicit --skip-disclaimer)
  --skip-disclaimer             Acknowledge Intellibold services-contract disclaimer
  --skip-acl-review             Skip printing/confirming current identity IAM roles
  --allow-channel-partner       Allow proceeding on detected Channel Partner / Reseller topology
  --strict                      Exit 2 if any coverage gap or non-complete status occurs
  --pricing-months MODE         Pricing snapshot cadence: monthly (default), latest, or none
  --skip-compute-commitments    Skip best-effort gcloud compute commitments inventory
  --verbose                     Emit per-month and diagnostic detail to terminal
  --version                     Print tool name and version ({TOOL_VERSION}) and exit
  -h, --help                    Show this help text

Exit codes:
  0  Success (complete, partial, or dry-run ready unless --strict)
  1  Runtime, authentication, or missing hard prerequisite error
  2  Invalid CLI usage, legacy positional args, missing --skip-disclaimer,
     pre-flight hard gate, refused Channel Partner gate, or --strict violation
"""


def _parse_args(argv: Sequence[str]) -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "months": 36,
        "months_explicit": False,
        "start_month": None,
        "end_month": None,
        "include_current_month": False,
        "mode": "auto",
        "dest": None,
        "billing_account": None,
        "project": None,
        "dataset": None,
        "location": None,
        "extra_tables": [],
        "run_id": None,
        "resume": None,
        "force_direct": False,
        "out": None,
        "customer_id": "customer",
        "dry_run": False,
        "non_interactive": False,
        "skip_disclaimer": False,
        "skip_acl_review": False,
        "allow_channel_partner": False,
        "strict": False,
        "pricing_months": "monthly",
        "skip_compute_commitments": False,
        "verbose": False,
        "explicit_flags": set(),
    }
    positional: List[str] = []
    bool_flags = {
        "--include-current-month": "include_current_month",
        "--force-direct": "force_direct",
        "--dry-run": "dry_run",
        "--non-interactive": "non_interactive",
        "--skip-disclaimer": "skip_disclaimer",
        "--skip-acl-review": "skip_acl_review",
        "--allow-channel-partner": "allow_channel_partner",
        "--strict": "strict",
        "--skip-compute-commitments": "skip_compute_commitments",
        "--verbose": "verbose",
    }
    val_flags = {
        "--months": "months",
        "--start-month": "start_month",
        "--end-month": "end_month",
        "--mode": "mode",
        "--dest": "dest",
        "--billing-account": "billing_account",
        "--project": "project",
        "--dataset": "dataset",
        "--location": "location",
        "--extra-tables": "extra_tables",
        "--run-id": "run_id",
        "--resume": "resume",
        "--out": "out",
        "--customer-id": "customer_id",
        "--pricing-months": "pricing_months",
    }

    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-h", "--help"):
            print(USAGE)
            raise _CliExit(0)
        if arg == "--version":
            print(f"{TOOL_NAME} {TOOL_VERSION}")
            raise _CliExit(0)
        if arg.startswith("--"):
            if "=" in arg:
                flag, val = arg.split("=", 1)
                has_inline = True
            else:
                flag, val = arg, None
                has_inline = False

            if flag in bool_flags:
                key = bool_flags[flag]
                opts[key] = (
                    (val.lower() in ("1", "true", "yes"))
                    if (has_inline and val is not None)
                    else True
                )
                opts["explicit_flags"].add(key)
            elif flag in val_flags:
                if not has_inline:
                    if i + 1 >= len(argv):
                        print(f"ERROR: {flag} requires a value.", file=sys.stderr)
                        raise _CliExit(2)
                    i += 1
                    val = argv[i]
                key = val_flags[flag]
                if key == "months":
                    try:
                        opts[key] = int(val or "")
                        opts["months_explicit"] = True
                    except ValueError:
                        print(f"ERROR: {flag} must be an integer, got {val!r}.", file=sys.stderr)
                        raise _CliExit(2)
                elif key == "extra_tables":
                    opts[key] = [t.strip() for t in (val or "").split(",") if t.strip()]
                else:
                    opts[key] = val
                opts["explicit_flags"].add(key)
            else:
                print(f"ERROR: Unknown flag: {flag}", file=sys.stderr)
                raise _CliExit(2)
        else:
            positional.append(arg)
        i += 1

    if positional:
        ba_arg = positional[0] if len(positional) >= 1 else "<BILLING_ACCOUNT_ID>"
        proj_arg = positional[1] if len(positional) >= 2 else "<BQ_PROJECT_ID>"
        ds_arg = positional[2] if len(positional) >= 3 else "billing_export"
        days_arg = positional[3] if len(positional) >= 4 else "90"
        cust_arg = positional[4] if len(positional) >= 5 else opts["customer_id"]
        try:
            approx_months = max(1, round(int(days_arg) / 30))
        except ValueError:
            approx_months = 36
        translated = [
            f"bash {TOOL_NAME}",
            f"--billing-account {ba_arg}",
            f"--project {proj_arg}",
            f"--dataset {ds_arg}",
            f"--months {approx_months}",
            f"--customer-id {cust_arg}",
            "--dest gs://<your-colocated-staging-bucket>/ico-export",
        ]
        if opts["location"]:
            translated.append(f"--location {opts['location']}")
        if opts["skip_disclaimer"]:
            translated.append("--skip-disclaimer")
        if opts["skip_acl_review"]:
            translated.append("--skip-acl-review")
        print(
            "ERROR: Legacy v1 positional arguments are not supported in ico-tools v2.\n"
            f"Received positional args: {' '.join(positional)}\n\n"
            "Run the equivalent v2 flag command instead (adjust --months 36 for full baseline):\n"
            f"  {' '.join(translated)}\n",
            file=sys.stderr,
        )
        raise _CliExit(2)

    if opts["mode"] not in ("auto", "storage", "direct"):
        print(f"ERROR: --mode must be auto|storage|direct, got {opts['mode']!r}.", file=sys.stderr)
        raise _CliExit(2)

    if opts["pricing_months"] not in ("monthly", "latest", "none"):
        print(
            f"ERROR: --pricing-months must be monthly|latest|none, got {opts['pricing_months']!r}.",
            file=sys.stderr,
        )
        raise _CliExit(2)

    if opts["months"] < 1 or opts["months"] > 120:
        print(f"ERROR: --months must be between 1 and 120, got {opts['months']}.", file=sys.stderr)
        raise _CliExit(2)

    if opts["billing_account"] and not re.match(
        r"^[A-Z0-9]{6}-[A-Z0-9]{6}-[A-Z0-9]{6}$", opts["billing_account"]
    ):
        print(
            f"ERROR: --billing-account format invalid: {opts['billing_account']!r}\n"
            "Expected XXXXXX-XXXXXX-XXXXXX (three 6-char uppercase alphanumeric groups).",
            file=sys.stderr,
        )
        raise _CliExit(2)

    if opts["project"] and " " in opts["project"]:
        print(
            f"ERROR: --project contains spaces ({opts['project']!r}). Pass the lowercase project ID, not the display name.",
            file=sys.stderr,
        )
        raise _CliExit(2)

    if opts["dataset"]:
        ds_val = opts["dataset"]
        if (
            ds_val.startswith("gcp_billing_export_v1_")
            or ds_val.startswith("gcp_billing_export_resource_v1_")
            or ds_val.startswith("gcp_billing_export_focus_")
            or ds_val in ("cloud_pricing_export", "cud_subscriptions_export")
            or "." in ds_val
        ):
            print(
                f"ERROR: --dataset looks like a TABLE name, not a BigQuery dataset ({ds_val!r}).\n"
                "Pass the BigQuery dataset ID containing the billing export table.",
                file=sys.stderr,
            )
            raise _CliExit(2)

    # --non-interactive NEVER implicitly waives --skip-disclaimer (ADR-0001)
    if opts["non_interactive"] and not opts["skip_disclaimer"]:
        print(
            "ERROR: --non-interactive requires explicit --skip-disclaimer to acknowledge\n"
            "the Intellibold services-contract disclaimer.",
            file=sys.stderr,
        )
        raise _CliExit(2)

    return opts


# ── Date & Window Helpers ──────────────────────────────────────────────────────

def _parse_ym(ym_str: str) -> Tuple[int, int]:
    if not re.match(r"^\d{4}-\d{2}$", ym_str):
        print(f"ERROR: Expected YYYY-MM, got {ym_str!r}.", file=sys.stderr)
        raise _CliExit(2)
    y, m = int(ym_str[:4]), int(ym_str[5:7])
    if not (1 <= m <= 12):
        print(f"ERROR: Invalid month in {ym_str!r}.", file=sys.stderr)
        raise _CliExit(2)
    return y, m


def _shift_ym(year: int, month: int, delta_months: int) -> Tuple[int, int]:
    total = year * 12 + (month - 1) + delta_months
    return total // 12, (total % 12) + 1


def _ym_to_nodash(ym: str) -> str:
    return ym.replace("-", "")


def _nodash_to_ym(ym6: Optional[str]) -> str:
    if ym6 and len(ym6) == 6 and ym6.isdigit():
        return f"{ym6[:4]}-{ym6[4:6]}"
    return ym6 or ""


def _resolve_window(opts: Dict[str, Any], rt: Any) -> Dict[str, Any]:
    today = rt.utc_now().date()
    cur_y, cur_m = today.year, today.month
    last_complete_y, last_complete_m = _shift_ym(cur_y, cur_m, -1)

    if opts["start_month"] or opts["end_month"]:
        if opts["end_month"]:
            end_y, end_m = _parse_ym(opts["end_month"])
        else:
            end_y, end_m = (
                (cur_y, cur_m) if opts["include_current_month"] else (last_complete_y, last_complete_m)
            )
        if opts["start_month"]:
            start_y, start_m = _parse_ym(opts["start_month"])
        else:
            start_y, start_m = _shift_ym(end_y, end_m, -(opts["months"] - 1))
    else:
        end_y, end_m = (
            (cur_y, cur_m) if opts["include_current_month"] else (last_complete_y, last_complete_m)
        )
        start_y, start_m = _shift_ym(end_y, end_m, -(opts["months"] - 1))

    if (start_y, start_m) > (end_y, end_m):
        print("ERROR: --start-month cannot be after --end-month.", file=sys.stderr)
        raise _CliExit(2)

    months: List[str] = []
    y, m = start_y, start_m
    while (y, m) <= (end_y, end_m):
        months.append(f"{y:04d}-{m:02d}")
        y, m = _shift_ym(y, m, 1)

    return {
        "start_month": months[0],
        "end_month": months[-1],
        "months": len(months),
        "month_list": months,
        "include_current_month": bool(opts["include_current_month"]),
        "today_utc": today,
        "current_ym": f"{cur_y:04d}-{cur_m:02d}",
    }


def _month_last_day(ym: str) -> dt.date:
    y, m = _parse_ym(ym)
    return dt.date(y, m, calendar.monthrange(y, m)[1])


def _confirm_prompt(rt: Any, prompt_msg: str, logger: Optional[_RunLogger] = None) -> bool:
    if logger is not None:
        logger.clear_status()
    try:
        ans = rt.prompt(f"{prompt_msg} [yes/N]: ").strip().lower()
    except EOFError:
        return False
    return ans in ("yes", "y")


# ── Direct Paginated BigQuery REST Helpers (zero pip, zero looped bq ls/show) ─

def _bq_rest_get(
    rt: Any,
    token: str,
    path: str,
    params: Optional[Dict[str, str]] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[str], int]:
    url = f"{BQ_REST_BASE}{path}"
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    last_status = 0
    last_err = ""
    for attempt in range(4):
        resp = rt.http_request("GET", url, headers=headers, timeout=30)
        last_status = int(resp.status)
        if 200 <= last_status < 300:
            if not resp.text.strip():
                return {}, None, last_status
            try:
                return resp.json(), None, last_status
            except json.JSONDecodeError as exc:
                return None, f"Invalid JSON from BigQuery REST {path}: {exc}", last_status
        if last_status in (429, 500, 502, 503, 504) and attempt < 3:
            retry_after = None
            for hk, hv in (resp.headers or {}).items():
                if hk.lower() == "retry-after":
                    try:
                        retry_after = float(hv)
                    except ValueError:
                        retry_after = None
                    break
            rt.sleep(retry_after if retry_after is not None else float(2 ** attempt))
            continue
        last_err = resp.text.strip()[:300] or f"HTTP {last_status}"
        break
    return None, f"BigQuery REST GET {path} failed (HTTP {last_status}): {last_err}", last_status


def _bq_rest_list_datasets(
    rt: Any,
    token: str,
    project: str,
    logger: Optional[_RunLogger] = None,
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    quoted_proj = urllib.parse.quote(project, safe="")
    path = f"/projects/{quoted_proj}/datasets"
    datasets: List[Dict[str, Any]] = []
    page_token: Optional[str] = None
    seen_tokens: set = set()
    for page_num in range(1, 201):
        params: Dict[str, str] = {"maxResults": "1000"}
        if page_token:
            params["pageToken"] = page_token
        if logger is not None:
            logger.progress_tick(f"Listing BigQuery datasets in {project} (page {page_num}, {len(datasets)} found)...")
            logger.debug(f"BigQuery REST datasets page {page_num} (pageToken={'set' if page_token else 'none'})")
        data, err, _status = _bq_rest_get(rt, token, path, params=params)
        if err or data is None:
            return None, err
        datasets.extend(data.get("datasets") or [])
        next_tok = data.get("nextPageToken")
        if not next_tok or next_tok in seen_tokens:
            break
        seen_tokens.add(next_tok)
        page_token = next_tok
    if logger is not None:
        logger.clear_status()
    return datasets, None


def _bq_rest_list_tables(
    rt: Any,
    token: str,
    project: str,
    dataset_id: str,
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    quoted_proj = urllib.parse.quote(project, safe="")
    quoted_ds = urllib.parse.quote(dataset_id, safe="")
    path = f"/projects/{quoted_proj}/datasets/{quoted_ds}/tables"
    tables: List[Dict[str, Any]] = []
    page_token: Optional[str] = None
    seen_tokens: set = set()
    for _ in range(200):
        params: Dict[str, str] = {"maxResults": "1000"}
        if page_token:
            params["pageToken"] = page_token
        data, err, _status = _bq_rest_get(rt, token, path, params=params)
        if err or data is None:
            return None, err
        tables.extend(data.get("tables") or [])
        next_tok = data.get("nextPageToken")
        if not next_tok or next_tok in seen_tokens:
            break
        seen_tokens.add(next_tok)
        page_token = next_tok
    return tables, None


def _bq_rest_get_dataset(
    rt: Any,
    token: str,
    project: str,
    dataset_id: str,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    quoted_proj = urllib.parse.quote(project, safe="")
    quoted_ds = urllib.parse.quote(dataset_id, safe="")
    data, err, _status = _bq_rest_get(rt, token, f"/projects/{quoted_proj}/datasets/{quoted_ds}")
    return data, err


def _bq_rest_get_table(
    rt: Any,
    token: str,
    project: str,
    dataset_id: str,
    table_id: str,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    quoted_proj = urllib.parse.quote(project, safe="")
    quoted_ds = urllib.parse.quote(dataset_id, safe="")
    quoted_tbl = urllib.parse.quote(table_id, safe="")
    data, err, _status = _bq_rest_get(
        rt, token, f"/projects/{quoted_proj}/datasets/{quoted_ds}/tables/{quoted_tbl}"
    )
    return data, err


# ── bq Query & GCS CLI Helpers ─────────────────────────────────────────────────

def _bq_query_json(
    rt: Any,
    project: str,
    location: str,
    sql: str,
    max_rows: int = 10000,
    dry_run: bool = False,
    logger: Optional[_RunLogger] = None,
    label: Optional[str] = None,
) -> Tuple[Optional[Any], Optional[str]]:
    cmd = [
        "bq",
        "query",
        "--use_legacy_sql=false",
        f"--project_id={project}",
        f"--location={location}",
        "--format=prettyjson" if dry_run else "--format=json",
    ]
    if dry_run:
        cmd.append("--dry_run")
    else:
        cmd.append(f"--max_rows={max_rows}")
    cmd.append(sql)
    if logger is not None and label and hasattr(rt, "run_cmd_with_heartbeat"):
        res, _elapsed = rt.run_cmd_with_heartbeat(cmd, label, logger)
    else:
        res = rt.run_cmd(cmd)
    if res.returncode != 0:
        return None, (res.stderr.strip() or res.stdout.strip() or f"bq query failed (rc={res.returncode})")
    txt = res.stdout.strip()
    if not txt:
        return [] if not dry_run else {}, None
    first_brace = min((i for i in (txt.find("{"), txt.find("[")) if i >= 0), default=-1)
    if first_brace > 0:
        txt = txt[first_brace:]
    try:
        return json.loads(txt), None
    except json.JSONDecodeError as exc:
        return None, f"bq JSON parse error: {exc} | raw={res.stdout[:300]}"


def _bq_exec_export(
    rt: Any,
    logger: _RunLogger,
    project: str,
    location: str,
    sql: str,
    label: str,
) -> Tuple[bool, float, Optional[str]]:
    cmd = [
        "bq",
        "query",
        "--use_legacy_sql=false",
        f"--project_id={project}",
        f"--location={location}",
        "--nouse_cache",
        sql,
    ]
    if hasattr(rt, "run_cmd_with_heartbeat"):
        res, elapsed = rt.run_cmd_with_heartbeat(cmd, label, logger)
    else:
        start = rt.now()
        res = rt.run_cmd(cmd)
        elapsed = round(rt.now() - start, 1)
    if res.returncode != 0:
        return False, elapsed, (res.stderr.strip() or res.stdout.strip() or f"bq export failed (rc={res.returncode})")
    combined = (res.stdout or "") + "\n" + (res.stderr or "")
    if re.search(r"^(BigQuery error|Error in query string|ERROR:)", combined, re.M):
        return False, elapsed, combined.strip()
    return True, elapsed, None


def _parse_gs_uri(uri: Optional[str]) -> Optional[Dict[str, Any]]:
    if not uri or not uri.startswith("gs://"):
        return None
    rest = uri[5:].strip("/")
    if not rest:
        return None
    parts = rest.split("/", 1)
    bucket = parts[0]
    prefix = parts[1].strip("/") if len(parts) > 1 else ""
    if not re.match(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$", bucket):
        return None
    return {
        "bucket": bucket,
        "prefix": prefix,
        "uri": f"gs://{bucket}/{prefix}" if prefix else f"gs://{bucket}",
    }


def _gcs_upload_text(
    rt: Any,
    gs_uri: str,
    text: str,
    content_type: str = "text/plain",
) -> Optional[str]:
    res = rt.run_cmd(
        ["gcloud", "storage", "cp", f"--content-type={content_type}", "-", gs_uri],
        input=text,
    )
    if res.returncode != 0:
        return res.stderr.strip() or res.stdout.strip() or "gcs upload failed"
    return None


def _gcs_upload_file_bytes(
    rt: Any,
    gs_uri: str,
    data: bytes,
    content_type: str = "application/octet-stream",
) -> Optional[str]:
    with tempfile.NamedTemporaryFile(delete=False, suffix=".upload.tmp") as tf:
        tf.write(data)
        tmp_path = tf.name
    try:
        res = rt.run_cmd(
            ["gcloud", "storage", "cp", f"--content-type={content_type}", tmp_path, gs_uri]
        )
        if res.returncode != 0:
            return res.stderr.strip() or res.stdout.strip() or "gcs upload failed"
        return None
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


def _gcs_download_text(rt: Any, gs_uri: str) -> Tuple[Optional[str], Optional[str]]:
    res = rt.run_cmd(["gcloud", "storage", "cat", gs_uri])
    if res.returncode != 0:
        return None, (res.stderr.strip() or res.stdout.strip() or f"Failed reading {gs_uri}")
    return res.stdout, None


def _gcs_list_objects(rt: Any, gs_prefix_uri: str) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    pattern = gs_prefix_uri.rstrip("/") + "/**"
    res = rt.run_cmd(["gcloud", "storage", "objects", "list", pattern, "--format=json"])
    if res.returncode != 0:
        err = (res.stderr or res.stdout).strip()
        if "matched no objects" in err.lower() or "not found" in err.lower():
            return [], None
        return None, err
    txt = res.stdout.strip()
    if not txt:
        return [], None
    try:
        return json.loads(txt), None
    except json.JSONDecodeError as exc:
        return None, str(exc)


def _is_location_colocated(bq_loc: str, bucket_loc: str) -> Tuple[bool, str]:
    bq_u = (bq_loc or "").upper()
    gcs_u = (bucket_loc or "").upper()
    if not bq_u or not gcs_u:
        return False, "Missing BigQuery or GCS location metadata"
    if bq_u == gcs_u:
        return True, f"Exact location match ({bq_u})"
    if bq_u == "US" and gcs_u.startswith("US-"):
        return True, f"US multi-region BQ -> {gcs_u} single-region GCS (supported)"
    if bq_u == "EU" and gcs_u.startswith("EUROPE-"):
        return True, f"EU multi-region BQ -> {gcs_u} single-region GCS (supported)"
    return False, f"Incompatible locations: BigQuery dataset is '{bq_loc}', GCS bucket is '{bucket_loc}'"


def _print_byo_gcs_provisioning(logger: _RunLogger, bq_loc: str, project: str, acct_email: str) -> None:
    suggested_loc = (bq_loc or "US").lower()
    logger.log("")
    logger.log("  BYO GCS Staging Bucket Provisioning Commands (least-privilege):")
    logger.log("    1. Create a co-located private bucket (Soft Delete disabled, no Retention Lock):")
    logger.log("       gcloud storage buckets create gs://<YOUR-BUCKET-NAME> \\")
    logger.log(f"         --project={project} \\")
    logger.log(f"         --location={suggested_loc} \\")
    logger.log("         --uniform-bucket-level-access \\")
    logger.log("         --public-access-prevention \\")
    logger.log("         --soft-delete-duration=0s")
    logger.log("")
    logger.log("    2. Grant objectAdmin on the staging bucket (overwrite=true requires delete+list):")
    logger.log("       gcloud storage buckets add-iam-policy-binding gs://<YOUR-BUCKET-NAME> \\")
    logger.log(f'         --member="user:{acct_email}" \\')
    logger.log('         --role="roles/storage.objectAdmin"')
    logger.log("")
    logger.log("    3. Re-run with --dest gs://<YOUR-BUCKET-NAME>/ico-export")
    logger.log("")


# ── Disclaimer ─────────────────────────────────────────────────────────────────

def _show_disclaimer(opts: Dict[str, Any], effective_mode: str, rt: Any, logger: _RunLogger) -> None:
    if opts["skip_disclaimer"]:
        logger.log("(Disclaimer acknowledgment skipped via --skip-disclaimer)")
        return
    write_note = (
        "This script executes read-only BigQuery queries and server-side EXPORT DATA jobs\n"
        "writing Parquet + metadata files strictly into your supplied BYO GCS destination."
        if effective_mode == "storage"
        else "This script executes read-only gcloud/bq queries and writes compressed .csv.gz\n"
        "files into your local output directory."
    )
    logger.log("")
    logger.log("This script is provided by Intellibold Tecnologia Ltda. as a data-collection")
    logger.log("utility under the Contrato de Prestacao de Servicos in force with your")
    logger.log("organization. Cloud hosting and computing services remain governed exclusively")
    logger.log("by Google/GCP terms. This script is supplied AS-IS without warranty.")
    logger.log(write_note)
    logger.log("")
    if opts["non_interactive"] or not rt.is_tty():
        logger.log(
            "ERROR: Cannot prompt for disclaimer in non-interactive session; pass --skip-disclaimer.",
            err=True,
        )
        raise _CliExit(2)
    if not _confirm_prompt(rt, "Type 'yes' to continue", logger):
        logger.log("Aborted.")
        raise _CliExit(1)


# ── Discovery (Paginated BigQuery REST + Billing Account Metadata) ────────────

def _discover_gcp_environment(
    opts: Dict[str, Any],
    rt: Any,
    logger: _RunLogger,
) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    logger.step(
        1,
        "Discovery & Scope",
        "Read-only: checks gcloud authentication, Billing Accounts, and BigQuery billing export datasets.",
    )
    errors: List[str] = []

    auth_res = rt.run_cmd(["gcloud", "auth", "list", "--filter=status:ACTIVE", "--format=value(account)"])
    if auth_res.returncode != 0:
        err_msg = auth_res.stderr.strip() or auth_res.stdout.strip() or "gcloud auth list failed"
        errors.append(f"Unable to verify gcloud authentication ({err_msg}). Run: gcloud auth login")
        return None, errors
    active_account = (auth_res.stdout.strip().splitlines() or [""])[0]
    if not active_account:
        errors.append("Not authenticated in gcloud. Run: gcloud auth login")
        return None, errors
    logger.log(f"  [OK] Authenticated as : {active_account}")

    # Cloud Shell check via metadata HTTP endpoint
    shell_region: Optional[str] = None
    if (rt.getenv("CLOUD_SHELL", "") or "").lower() == "true":
        zresp = rt.http_request(
            "GET",
            GCE_ZONE_METADATA_URL,
            headers={"Metadata-Flavor": "Google"},
            timeout=2,
        )
        if zresp.status == 200 and zresp.text.strip():
            zone = zresp.text.strip().split("/")[-1]
            shell_region = "-".join(zone.split("-")[:-1])
            logger.log(f"  INFO Cloud Shell VM : {zone} (region: {shell_region})")
    else:
        logger.log("  INFO Runtime        : local / non-Cloud Shell ($CLOUD_SHELL unset)")

    # Project selection
    project = opts["project"]
    if not project:
        pr = rt.run_cmd(["gcloud", "config", "get-value", "project"])
        active_proj = pr.stdout.strip() if pr.returncode == 0 else ""
        if active_proj and active_proj != "(unset)":
            project = active_proj
            logger.log(f"  [OK] Hosting project  : {project} (from active gcloud config)")
        else:
            errors.append(
                "No --project supplied and no active gcloud project set. "
                "Run: gcloud config set project <PROJECT_ID>"
            )
            return None, errors
    else:
        logger.log(f"  [OK] Hosting project  : {project} (explicit --project)")

    # Acquire OAuth2 token once for direct paginated BigQuery REST discovery
    tok_res = rt.run_cmd(["gcloud", "auth", "print-access-token"])
    access_token = (tok_res.stdout.strip().splitlines() or [""])[0] if tok_res.returncode == 0 else ""
    if not access_token:
        err_detail = tok_res.stderr.strip() or tok_res.stdout.strip() or "empty token"
        errors.append(f"Failed to acquire GCP access token via gcloud auth print-access-token: {err_detail}")
        return None, errors

    # Best-effort Cloud Billing accounts list
    billing_accounts: List[Dict[str, Any]] = []
    br = rt.run_cmd(["gcloud", "billing", "accounts", "list", "--format=json"])
    if br.returncode == 0 and br.stdout.strip():
        try:
            billing_accounts = json.loads(br.stdout)
        except json.JSONDecodeError:
            billing_accounts = []

    # Paginated BigQuery REST dataset discovery (handles 100-500+ datasets + LINKED Analytics Hub datasets)
    ds_list, ds_err = _bq_rest_list_datasets(rt, access_token, project, logger=logger)
    if ds_err or ds_list is None:
        errors.append(f"Could not list BigQuery datasets in project {project}: {ds_err}")
        return None, errors
    logger.log(f"  [OK] BigQuery datasets: scanned {len(ds_list)} dataset(s)")

    candidates: List[Dict[str, Any]] = []
    cud_subs_tables: List[Dict[str, Any]] = []
    focus_tables: List[Dict[str, Any]] = []
    pricing_tables_any: List[Dict[str, Any]] = []

    total_ds = len(ds_list)
    for ds_idx, ds_entry in enumerate(ds_list, 1):
        did = ds_entry.get("datasetReference", {}).get("datasetId", "")
        dloc = ds_entry.get("location", "")
        if not did:
            continue
        if opts["dataset"] and did != opts["dataset"] and not (
            did == "cud_subscriptions_export"
            or did.startswith("gcp_billing_immutable_")
            or "billing" in did.lower()
            or "pricing" in did.lower()
            or "cud" in did.lower()
            or "focus" in did.lower()
        ):
            continue
        logger.progress_tick(f"Inspecting BigQuery dataset [{ds_idx}/{total_ds}]: {did}")
        logger.debug(f"Listing tables in dataset {project}.{did} (location={dloc})")

        tbls, terr = _bq_rest_list_tables(rt, access_token, project, did)
        if terr or not tbls:
            continue

        by_acct: Dict[str, Dict[str, str]] = {}
        has_pricing_here: Optional[str] = None
        cud_here: List[str] = []
        focus_here: List[str] = []
        for tbl in tbls:
            tid = tbl.get("tableReference", {}).get("tableId", "")
            if tid.startswith("gcp_billing_export_resource_v1_"):
                acct = tid[len("gcp_billing_export_resource_v1_") :].replace("_", "-")
                by_acct.setdefault(acct, {})["detailed"] = tid
            elif tid.startswith("gcp_billing_export_v1_"):
                acct = tid[len("gcp_billing_export_v1_") :].replace("_", "-")
                by_acct.setdefault(acct, {})["standard"] = tid
            elif tid == "cloud_pricing_export":
                has_pricing_here = tid
                pricing_tables_any.append({"dataset": did, "table": tid, "location": dloc})
            elif tid == "cud_subscriptions_export":
                cud_here.append(tid)
            elif tid.startswith("gcp_billing_export_focus_"):
                focus_here.append(tid)

        if not (by_acct or cud_here or focus_here):
            continue

        dmeta, _ = _bq_rest_get_dataset(rt, access_token, project, did)
        dtype = (dmeta or {}).get("type", "DEFAULT")
        dloc_resolved = (dmeta or {}).get("location") or dloc

        for tid in cud_here:
            tmeta, _ = _bq_rest_get_table(rt, access_token, project, did, tid)
            cud_subs_tables.append(
                {
                    "dataset": did,
                    "table": tid,
                    "location": dloc_resolved,
                    "dataset_type": dtype,
                    "meta": tmeta or {},
                }
            )
        for tid in focus_here:
            tmeta, _ = _bq_rest_get_table(rt, access_token, project, did, tid)
            focus_tables.append(
                {
                    "dataset": did,
                    "table": tid,
                    "location": dloc_resolved,
                    "dataset_type": dtype,
                    "meta": tmeta or {},
                }
            )
        for acct, pair in sorted(by_acct.items()):
            candidates.append(
                {
                    "dataset": did,
                    "location": dloc_resolved,
                    "dataset_type": dtype,
                    "billing_account_id": acct,
                    "detailed_table": pair.get("detailed"),
                    "standard_table": pair.get("standard"),
                    "pricing_table": has_pricing_here,
                }
            )

    logger.clear_status()
    filtered = candidates
    if opts["dataset"]:
        filtered = [c for c in filtered if c["dataset"] == opts["dataset"]]
    if opts["billing_account"]:
        filtered = [c for c in filtered if c["billing_account_id"] == opts["billing_account"]]

    if not filtered:
        msg = (
            f"No BigQuery Cloud Billing export tables (gcp_billing_export_resource_v1_* or gcp_billing_export_v1_*) "
            f"found in project '{project}'"
            + (f" dataset '{opts['dataset']}'" if opts["dataset"] else "")
            + (f" for billing account '{opts['billing_account']}'" if opts["billing_account"] else "")
            + ". Enable Detailed + Standard usage export in Cloud Console -> Billing -> Billing export."
        )
        errors.append(msg)
        return None, errors

    if len(filtered) == 1:
        chosen = filtered[0]
    else:
        filtered.sort(key=lambda c: (0 if c["detailed_table"] else 1, c["dataset"], c["billing_account_id"]))
        if opts["non_interactive"] or opts["dry_run"] or not rt.is_tty():
            chosen = filtered[0]
            logger.log(
                f"  [OK] Multiple billing export candidates found; auto-selecting #1: "
                f"{chosen['dataset']} ({chosen['billing_account_id']})"
            )
        else:
            logger.log("")
            logger.log(
                "  One Billing Account is extracted per run to keep invoices, currency, and commercial pricing isolated."
            )
            logger.log(
                "  Each additional Billing Account requires a separate run; use --extra-tables to combine repointed "
                "historical tables belonging to the same Billing Account."
            )
            logger.log("\n  Multiple BigQuery billing export targets discovered:")
            for idx, cand in enumerate(filtered, 1):
                tier = (
                    "Detailed + Standard"
                    if (cand["detailed_table"] and cand["standard_table"])
                    else ("Detailed" if cand["detailed_table"] else "Standard")
                )
                rec = " [recommended]" if idx == 1 else ""
                logger.log(
                    f"    [{idx}] dataset={cand['dataset']} (location={cand['location']}) "
                    f"| billing_account={cand['billing_account_id']} | {tier}{rec}"
                )
            try:
                pick = logger.prompt(f"  Select target [1-{len(filtered)}] (default 1): ").strip()
            except EOFError:
                pick = ""
            p_idx = int(pick) - 1 if (pick.isdigit() and 1 <= int(pick) <= len(filtered)) else 0
            chosen = filtered[p_idx]

    other_ba_cands = [
        c for c in candidates if c["billing_account_id"] != chosen["billing_account_id"]
    ]
    if other_ba_cands:
        other_bas = sorted({c["billing_account_id"] for c in other_ba_cands})
        logger.log(
            f"  [WARN] Additional GCP Billing Account(s) detected outside this run: {', '.join(other_bas)}."
        )
        logger.log(
            "         Each Billing Account requires a separate run to preserve invoice and currency isolation "
            f"(e.g., --billing-account {other_ba_cands[0]['billing_account_id']} --dataset {other_ba_cands[0]['dataset']})."
        )

    bq_dataset = chosen["dataset"]
    bq_location = opts["location"] or chosen["location"] or "US"
    billing_account_id = chosen["billing_account_id"]
    active_table_name = chosen["detailed_table"] or chosen["standard_table"]
    export_tier = "detailed" if chosen["detailed_table"] else "standard"
    usage_dataset_name = "billing_detailed" if export_tier == "detailed" else "billing_standard"
    active_table_fqn = f"{project}.{bq_dataset}.{active_table_name}"

    pricing_entry = None
    if chosen["pricing_table"]:
        pricing_entry = {"dataset": bq_dataset, "table": chosen["pricing_table"], "location": bq_location}
    else:
        for p_item in pricing_tables_any:
            if (p_item.get("location") or "").upper() == bq_location.upper():
                pricing_entry = p_item
                break

    cud_subs_entry = next(
        (c for c in cud_subs_tables if (c.get("location") or "").upper() == bq_location.upper()),
        None,
    )
    focus_entry = next(
        (f for f in focus_tables if f["table"].endswith(billing_account_id.replace("-", "_"))),
        focus_tables[0] if focus_tables else None,
    )

    # Enrich Billing Account metadata (Channel Partner / Reseller check via masterBillingAccount)
    ba_meta: Dict[str, Any] = {}
    for ba in billing_accounts:
        if ba.get("name", "").endswith(f"/{billing_account_id}"):
            ba_meta = ba
            break
    if not ba_meta:
        dr = rt.run_cmd(["gcloud", "billing", "accounts", "describe", billing_account_id, "--format=json"])
        if dr.returncode == 0 and dr.stdout.strip():
            try:
                ba_meta = json.loads(dr.stdout)
            except json.JSONDecodeError:
                ba_meta = {}

    master_ba = (ba_meta.get("masterBillingAccount") or "").strip()
    is_reseller_subaccount = bool(master_ba)
    ba_currency = ba_meta.get("currencyCode")

    # Fetch exact schema & metadata of active usage table via REST (0 bytes billed)
    active_meta, meta_err = _bq_rest_get_table(rt, access_token, project, bq_dataset, active_table_name)
    if meta_err or not active_meta:
        errors.append(f"Failed to read metadata for {active_table_fqn}: {meta_err}")
        return None, errors

    schema_fields = {f["name"]: f for f in active_meta.get("schema", {}).get("fields", [])}
    has_rebilling_cols = ("customer_cost" in schema_fields) or ("channel_partner_cost" in schema_fields)
    is_channel_partner = is_reseller_subaccount or has_rebilling_cols

    if is_channel_partner:
        contract_topology = "gcp_reseller_rebilling" if has_rebilling_cols else "gcp_reseller_subaccount"
    else:
        contract_topology = f"gcp_direct_{export_tier}"

    logger.log(
        f"  [OK] Billing Account  : {billing_account_id} (topology={contract_topology}, "
        f"open={ba_meta.get('open', 'unknown')}, currency={ba_currency or 'detect-from-data'})"
    )
    logger.log(
        f"  [OK] Primary Dataset  : {project}:{bq_dataset} (location={bq_location}, tier={export_tier.upper()})"
    )
    logger.log(
        f"  [OK] Active Table     : {active_table_name} (rows={active_meta.get('numRows', '?')}, "
        f"size={_fmt_bytes(int(active_meta.get('numBytes') or 0))}, cols={len(schema_fields)})"
    )
    logger.debug(f"Active table FQN={active_table_fqn}, raw_numBytes={active_meta.get('numBytes', '?')}")
    if pricing_entry:
        logger.log(f"  [OK] Pricing Export   : {project}:{pricing_entry['dataset']}.{pricing_entry['table']}")
    else:
        logger.log("  [WARN] Pricing Export : cloud_pricing_export not found (0-day backfill)")
    if cud_subs_entry:
        exp_ms = cud_subs_entry["meta"].get("timePartitioning", {}).get("expirationMs")
        ttl_note = f", TTL={int(exp_ms) // 86400000}d" if (exp_ms and str(exp_ms).isdigit()) else ""
        logger.log(
            f"  [OK] CUD Metadata     : {project}:{cud_subs_entry['dataset']}.{cud_subs_entry['table']} "
            f"(type={cud_subs_entry['dataset_type']}, rows={cud_subs_entry['meta'].get('numRows', '?')}{ttl_note})"
        )
    else:
        logger.log("  INFO CUD Metadata   : cud_subscriptions_export not found (optional)")
    if focus_entry:
        exp_ms = focus_entry["meta"].get("timePartitioning", {}).get("expirationMs")
        ttl_days = int(exp_ms) // 86400000 if (exp_ms and str(exp_ms).isdigit()) else 720
        logger.log(
            f"  INFO FOCUS Export   : {project}:{focus_entry['dataset']}.{focus_entry['table']} "
            f"(type={focus_entry['dataset_type']}, TTL={ttl_days}d — skipped for 36m baseline per ADR-0001)"
        )

    audit_parts = [
        f"bash {TOOL_NAME}",
        f"--billing-account {billing_account_id}",
        f"--project {project}",
        f"--dataset {bq_dataset}",
        f"--location {bq_location}",
        f"--customer-id {opts['customer_id']}",
    ]
    if opts["dest"]:
        audit_parts.append(f"--dest {opts['dest']}")
    logger.log(f"  INFO Equivalent     : {' '.join(audit_parts)}")

    return {
        "active_account": active_account,
        "access_token": access_token,
        "shell_region": shell_region,
        "project": project,
        "dataset": bq_dataset,
        "location": bq_location,
        "billing_account_id": billing_account_id,
        "export_tier": export_tier,
        "usage_dataset_name": usage_dataset_name,
        "active_table_name": active_table_name,
        "active_table_fqn": active_table_fqn,
        "active_meta": active_meta,
        "schema_fields": schema_fields,
        "pricing_entry": pricing_entry,
        "cud_subs_entry": cud_subs_entry,
        "focus_entry": focus_entry,
        "ba_meta": ba_meta,
        "is_channel_partner": is_channel_partner,
        "master_billing_account": master_ba or None,
        "contract_topology": contract_topology,
        "ba_currency": ba_currency,
    }, errors


# ── BYO GCS Destination Validation ─────────────────────────────────────────────

def _validate_byo_gcs_dest(
    dest_uri: str,
    bq_location: str,
    usage_dataset_name: str,
    rt: Any,
    logger: _RunLogger,
    limitations: List[Dict[str, Any]],
) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    parsed = _parse_gs_uri(dest_uri)
    if not parsed:
        return None, [f"Invalid GCS --dest URI: {dest_uri!r}. Expected gs://<bucket>[/prefix]."]

    res = rt.run_cmd(["gcloud", "storage", "buckets", "describe", f"gs://{parsed['bucket']}", "--format=json"])
    if res.returncode != 0:
        err = (res.stderr or res.stdout).strip()
        return None, [f"Could not access BYO GCS bucket gs://{parsed['bucket']}: {err[:260]}"]

    try:
        bmeta = json.loads(res.stdout)
    except json.JSONDecodeError as exc:
        return None, [f"Invalid JSON describing bucket gs://{parsed['bucket']}: {exc}"]

    bucket_loc = bmeta.get("location", "")
    coloc_ok, coloc_msg = _is_location_colocated(bq_location, bucket_loc)
    errs: List[str] = []
    if not coloc_ok:
        logger.log(f"  [FAIL] GCS Co-location: {coloc_msg}")
        errs.append(f"GCS bucket co-location check failed: {coloc_msg}")
    else:
        logger.log(f"  [OK] GCS Co-location  : {coloc_msg}")

    # Hard fail on Bucket Retention Lock / active retention policy
    ret_pol = bmeta.get("retention_policy") or bmeta.get("retentionPolicy") or {}
    ret_period = int(ret_pol.get("retentionPeriod", 0) or 0)
    ret_locked = bool(ret_pol.get("isLocked"))
    if ret_period > 0 or ret_locked:
        errs.append(
            f"GCS bucket gs://{parsed['bucket']} has an active Bucket Retention Lock/policy "
            f"(retentionPeriod={ret_period}s, isLocked={ret_locked}). "
            "BigQuery EXPORT DATA (overwrite=true) fails against retained/locked objects; use an unlocked staging bucket."
        )
    else:
        logger.log("  [OK] Retention Lock   : none")

    # Soft Delete check (warning: GCP_GCS_SOFT_DELETE_ENABLED)
    sd = bmeta.get("soft_delete_policy") or bmeta.get("softDeletePolicy") or {}
    sd_secs = int(sd.get("retentionDurationSeconds", 0) or 0)
    if sd_secs > 0:
        logger.log(
            f"  [WARN] Soft Delete    : enabled ({sd_secs}s). Consider disabling on dedicated staging bucket:\n"
            f"      gcloud storage buckets update gs://{parsed['bucket']} --clear-soft-delete"
        )
        limitations.append(
            {
                "code": "GCP_GCS_SOFT_DELETE_ENABLED",
                "severity": "warning",
                "dataset": usage_dataset_name,
                "message": (
                    f"Staging bucket gs://{parsed['bucket']} has Soft Delete enabled ({sd_secs}s), "
                    "which retains deleted objects during the configured window after post-handoff cleanup."
                ),
                "doc_anchor": "gcp-gcs-soft-delete",
            }
        )
    else:
        logger.log("  [OK] Soft Delete      : disabled (0s)")

    # Uniform bucket-level access & public access prevention enforcement (hard fail)
    iam_cfg = bmeta.get("iamConfiguration") or {}
    ubla = bmeta.get("uniform_bucket_level_access")
    if ubla is None:
        ubla = (iam_cfg.get("uniformBucketLevelAccess") or {}).get("enabled")
    pap = bmeta.get("public_access_prevention")
    if pap is None:
        pap = iam_cfg.get("publicAccessPrevention")

    ubla_ok = ubla is True
    pap_ok = isinstance(pap, str) and pap.strip().lower() == "enforced"
    if not ubla_ok or not pap_ok:
        harden_flags: List[str] = []
        sec_reasons: List[str] = []
        if not ubla_ok:
            harden_flags.append("--uniform-bucket-level-access")
            sec_reasons.append(f"uniform_bucket_level_access={ubla!r} (must be true)")
        if not pap_ok:
            harden_flags.append("--pap")
            sec_reasons.append(f"public_access_prevention={pap!r} (must be 'enforced')")
        harden_cmd = f"gcloud storage buckets update gs://{parsed['bucket']} {' '.join(harden_flags)}"
        sec_err = (
            f"GCS bucket gs://{parsed['bucket']} failed mandatory security pre-flight "
            f"({'; '.join(sec_reasons)}). Harden the bucket first:\n  {harden_cmd}"
        )
        logger.log(f"  [FAIL] Bucket Security: {sec_err}")
        errs.append(sec_err)
    else:
        logger.log(f"  [OK] Bucket Security  : uniform_bucket_level_access={ubla}, public_access_prevention={pap}")

    parsed["location"] = bucket_loc
    parsed["location_type"] = bmeta.get("location_type") or bmeta.get("locationType")
    parsed["soft_delete_seconds"] = sd_secs
    parsed["uniform_bucket_level_access"] = ubla
    parsed["public_access_prevention"] = pap
    parsed["ok"] = len(errs) == 0
    return parsed, errs


# ── Dynamic SQL Builders ───────────────────────────────────────────────────────

def _build_source_table_expr(env_ctx: Dict[str, Any], extra_tables: Sequence[str]) -> str:
    if not extra_tables:
        return f"`{env_ctx['active_table_fqn']}`"
    tables = [env_ctx["active_table_fqn"]] + list(extra_tables)
    return "(\n" + "\nUNION ALL\n".join(f"SELECT * FROM `{t}`" for t in tables) + "\n)"


def _partition_where_clause(part_bounds: Optional[Dict[str, Any]]) -> str:
    """Build safe _PARTITIONDATE pruning predicate strictly from Stage 2 observed bounds."""
    if not part_bounds:
        return ""
    min_d = part_bounds.get("min_part_date")
    max_d = part_bounds.get("max_part_date")
    has_null = bool(part_bounds.get("has_null_partition", False))
    if not min_d or not max_d:
        return ""
    if has_null:
        return f"(_PARTITIONDATE BETWEEN DATE('{min_d}') AND DATE('{max_d}') OR _PARTITIONTIME IS NULL) AND "
    return f"(_PARTITIONDATE BETWEEN DATE('{min_d}') AND DATE('{max_d}')) AND "


def _build_usage_select_sql(
    env_ctx: Dict[str, Any],
    extra_tables: Sequence[str],
    invoice_month_6: str,
    part_bounds: Optional[Dict[str, Any]],
    flat_csv: bool = False,
) -> str:
    fields = env_ctx["schema_fields"]
    has_cost_at_list = "cost_at_list" in fields
    has_cost_eff_def = "cost_at_effective_price_default" in fields
    has_cost_list_cm = "cost_at_list_consumption_model" in fields
    has_price = "price" in fields
    has_cm = "consumption_model" in fields
    has_resource = "resource" in fields
    has_sub = "subscription" in fields
    has_tags = "tags" in fields
    has_adj = "adjustment_info" in fields
    has_tx = "transaction_type" in fields
    has_seller = "seller_name" in fields
    has_rebilling = ("customer_cost" in fields) or ("channel_partner_cost" in fields)

    src = _build_source_table_expr(env_ctx, extra_tables)
    pfilter = "" if extra_tables else _partition_where_clause(part_bounds)
    where_clause = (
        f"WHERE {pfilter}invoice.month = '{invoice_month_6}'"
        if invoice_month_6 != "__NULL__"
        else "WHERE invoice.month IS NULL"
    )

    if not flat_csv:
        cols = [
            "invoice.month AS invoice_month",
            "invoice.publisher_type AS invoice_publisher_type",
            "billing_account_id",
            "service",
            "sku",
            "usage_start_time",
            "usage_end_time",
            "export_time",
            "project",
            "labels",
            "system_labels",
            "location",
        ]
        if has_tags:
            cols.append("tags")
        if has_resource:
            cols.append("resource")
        if has_sub:
            cols.append("subscription")
        if has_price:
            cols.append("price")
        if has_tx:
            cols.append("transaction_type")
        if has_seller:
            cols.append("seller_name")
        cols.extend(
            [
                "currency",
                "currency_conversion_rate",
                "cost_type",
                "usage",
                "cost",
                "CAST(cost AS NUMERIC) AS cost_exact",
                "credits",
                "IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0') AS total_credits_exact",
                "CAST(cost AS NUMERIC) + IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0') AS net_cost_exact",
            ]
        )
        if has_cost_at_list:
            cols.append("cost_at_list")
            cols.append("CAST(cost_at_list AS NUMERIC) AS cost_at_list_exact")
        if has_cost_eff_def:
            cols.append("cost_at_effective_price_default")
            cols.append(
                "CAST(cost_at_effective_price_default AS NUMERIC) AS cost_at_effective_price_default_exact"
            )
        if has_cost_list_cm:
            cols.append("cost_at_list_consumption_model")
            cols.append(
                "CAST(cost_at_list_consumption_model AS NUMERIC) AS cost_at_list_consumption_model_exact"
            )
        if has_cm:
            cols.append("consumption_model")
        if has_adj:
            cols.append("adjustment_info")
        if has_rebilling:
            if "customer_cost" in fields:
                cols.append("CAST(customer_cost AS NUMERIC) AS customer_cost_exact")
            if "channel_partner_cost" in fields:
                cols.append("CAST(channel_partner_cost AS NUMERIC) AS channel_partner_cost_exact")
        return "SELECT\n  " + ",\n  ".join(cols) + f"\nFROM {src}\n{where_clause}"

    cm_id = "consumption_model.id" if has_cm else "CAST(NULL AS STRING)"
    cm_desc = "consumption_model.description" if has_cm else "CAST(NULL AS STRING)"
    cm_sub = (
        "consumption_model.applied_subscription_instance_id"
        if (
            has_cm
            and any(
                sf["name"] == "applied_subscription_instance_id"
                for sf in fields["consumption_model"].get("fields", [])
            )
        )
        else "CAST(NULL AS STRING)"
    )
    res_name = "resource.name" if has_resource else "CAST(NULL AS STRING)"
    res_global = "resource.global_name" if has_resource else "CAST(NULL AS STRING)"
    cal_expr = "CAST(cost_at_list AS NUMERIC)" if has_cost_at_list else "CAST(NULL AS NUMERIC)"
    ced_expr = "CAST(cost_at_effective_price_default AS NUMERIC)" if has_cost_eff_def else "CAST(NULL AS NUMERIC)"
    price_eff = "price.effective_price" if has_price else "CAST(NULL AS NUMERIC)"
    price_unit = "price.unit" if has_price else "CAST(NULL AS STRING)"
    tags_json = "TO_JSON_STRING(tags)" if has_tags else "'[]'"

    return f"""SELECT
  invoice.month                                                   AS invoice_month,
  invoice.publisher_type                                          AS invoice_publisher_type,
  billing_account_id,
  service.id                                                      AS service_id,
  service.description                                             AS service_description,
  sku.id                                                          AS sku_id,
  sku.description                                                 AS sku_description,
  project.id                                                      AS project_id,
  project.name                                                    AS project_name,
  CAST(project.number AS STRING)                                  AS project_number,
  project.ancestry_numbers                                        AS project_ancestry_numbers,
  TO_JSON_STRING(project.labels)                                  AS project_labels_json,
  location.location                                               AS location,
  location.country                                                AS country,
  location.region                                                 AS region,
  location.zone                                                   AS zone,
  {res_name}                                                      AS resource_name,
  {res_global}                                                    AS resource_global_name,
  usage_start_time,
  usage_end_time,
  export_time,
  currency,
  currency_conversion_rate,
  cost_type,
  usage.amount                                                    AS usage_amount,
  usage.unit                                                      AS usage_unit,
  usage.amount_in_pricing_units                                   AS usage_amount_in_pricing_units,
  usage.pricing_unit                                              AS usage_pricing_unit,
  CAST(cost AS NUMERIC)                                           AS cost_exact,
  {cal_expr}                                                      AS cost_at_list_exact,
  {ced_expr}                                                      AS cost_at_effective_price_default_exact,
  {price_eff}                                                     AS price_effective_price,
  {price_unit}                                                    AS price_unit,
  IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0') AS total_credits_exact,
  CAST(cost AS NUMERIC) + IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0') AS net_cost_exact,
  (SELECT STRING_AGG(DISTINCT c.type, ', ') FROM UNNEST(credits) c) AS credit_types,
  {cm_id}                                                         AS consumption_model_id,
  {cm_desc}                                                       AS consumption_model_description,
  {cm_sub}                                                        AS applied_subscription_instance_id,
  TO_JSON_STRING(credits)                                         AS credits_json,
  TO_JSON_STRING(labels)                                          AS labels_json,
  TO_JSON_STRING(system_labels)                                   AS system_labels_json,
  {tags_json}                                                     AS tags_json
FROM {src}
{where_clause}"""


def _build_cud_select_sql(
    env_ctx: Dict[str, Any],
    extra_tables: Sequence[str],
    invoice_month_6: str,
    part_bounds: Optional[Dict[str, Any]],
    flat_csv: bool = False,
) -> str:
    fields = env_ctx["schema_fields"]
    has_cm = "consumption_model" in fields
    has_cost_at_list = "cost_at_list" in fields
    has_cost_eff_def = "cost_at_effective_price_default" in fields
    has_cm_sub = has_cm and any(
        sf["name"] == "applied_subscription_instance_id"
        for sf in fields["consumption_model"].get("fields", [])
    )
    src = _build_source_table_expr(env_ctx, extra_tables)
    pfilter = "" if extra_tables else _partition_where_clause(part_bounds)

    cm_cond = (
        "OR (consumption_model.id IS NOT NULL AND consumption_model.description != 'Default')"
        if has_cm
        else ""
    )
    cm_id = "consumption_model.id" if has_cm else "CAST(NULL AS STRING)"
    cm_desc = "consumption_model.description" if has_cm else "CAST(NULL AS STRING)"
    cm_sub = "consumption_model.applied_subscription_instance_id" if has_cm_sub else "CAST(NULL AS STRING)"
    cal_expr = "CAST(cost_at_list AS NUMERIC)" if has_cost_at_list else "CAST(NULL AS NUMERIC)"
    ced_expr = "CAST(cost_at_effective_price_default AS NUMERIC)" if has_cost_eff_def else "CAST(NULL AS NUMERIC)"
    credits_col = "TO_JSON_STRING(credits) AS credits_json" if flat_csv else "credits"

    return f"""SELECT
  invoice.month                                                   AS invoice_month,
  usage_start_time,
  usage_end_time,
  service.id                                                      AS service_id,
  service.description                                             AS service_description,
  sku.id                                                          AS sku_id,
  sku.description                                                 AS sku_description,
  {cm_id}                                                         AS consumption_model_id,
  {cm_desc}                                                       AS consumption_model_description,
  {cm_sub}                                                        AS applied_subscription_instance_id,
  project.id                                                      AS project_id,
  location.region                                                 AS region,
  currency,
  cost_type,
  usage.amount                                                    AS usage_amount,
  usage.unit                                                      AS usage_unit,
  CAST(cost AS NUMERIC)                                           AS cost_exact,
  {cal_expr}                                                      AS cost_at_list_exact,
  {ced_expr}                                                      AS cost_at_effective_price_default_exact,
  IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0') AS total_credits_exact,
  IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c
          WHERE c.type = 'COMMITTED_USAGE_DISCOUNT'), NUMERIC '0') AS resource_cud_credit_exact,
  IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c
          WHERE c.type = 'COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE'), NUMERIC '0') AS legacy_spend_cud_credit_exact,
  IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c
          WHERE c.type = 'FEE_UTILIZATION_OFFSET'), NUMERIC '0')  AS fee_utilization_offset_exact,
  {credits_col}
FROM {src}
WHERE {pfilter}invoice.month = '{invoice_month_6}'
  AND (
    EXISTS (
      SELECT 1 FROM UNNEST(credits) c
      WHERE c.type IN (
        'COMMITTED_USAGE_DISCOUNT',
        'COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE',
        'FEE_UTILIZATION_OFFSET'
      )
    )
    {cm_cond}
    OR LOWER(sku.description) LIKE 'commitment%'
  )"""


# ── 3-Stage Pre-Flight Probe ───────────────────────────────────────────────────

def _run_preflight_probe(
    env_ctx: Dict[str, Any],
    window: Dict[str, Any],
    extra_tables: Sequence[str],
    dest_ctx: Optional[Dict[str, Any]],
    rt: Any,
    logger: _RunLogger,
    limitations: List[Dict[str, Any]],
) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    proj = env_ctx["project"]
    ds = env_ctx["dataset"]
    loc = env_ctx["location"]
    tbl_name = env_ctx["active_table_name"]
    fields = env_ctx["schema_fields"]
    usage_ds = env_ctx["usage_dataset_name"]

    # Stage 1: Zero-cost INFORMATION_SCHEMA.PARTITIONS (avoids reserved keyword AS rows)
    logger.status("  ... Pre-flight Stage 1/3: reading BigQuery partition metadata...")
    part_sql = f"""
    SELECT
      MIN(partition_id) AS earliest_partition,
      MAX(partition_id) AS latest_partition,
      COUNT(*) AS partition_count,
      SUM(total_rows) AS total_rows,
      SUM(total_logical_bytes) AS total_logical_bytes
    FROM `{proj}.{ds}.INFORMATION_SCHEMA.PARTITIONS`
    WHERE table_name = '{tbl_name}'
      AND partition_id NOT IN ('__NULL__', '__UNPARTITIONED__')
    """
    part_rows, part_err = _bq_query_json(rt, proj, loc, part_sql)
    part_summary = part_rows[0] if (isinstance(part_rows, list) and part_rows and not part_err) else {}
    if part_summary:
        logger.log(
            f"  [OK] Stage 1/3 (Partitions): {part_summary.get('partition_count', 0)} day partition(s) "
            f"[{part_summary.get('earliest_partition')}..{part_summary.get('latest_partition')}], "
            f"rows={part_summary.get('total_rows')}, size={_fmt_bytes(int(part_summary.get('total_logical_bytes') or 0))}"
        )
    else:
        logger.log(f"  [WARN] Stage 1/3 (Partitions): unavailable ({part_err[:140] if part_err else 'empty'})")

    # Stage 2: Minimal columnar coverage, observed _PARTITIONDATE bounds, & NUMERIC totals
    logger.progress_tick("Pre-flight Stage 2/3: scanning monthly coverage & exact NUMERIC control totals...")
    src = _build_source_table_expr(env_ctx, extra_tables)
    start_6 = _ym_to_nodash(window["start_month"])
    end_6 = _ym_to_nodash(window["end_month"])
    has_cal = "cost_at_list" in fields
    has_cm = "consumption_model" in fields
    cal_sum = "SUM(CAST(cost_at_list AS NUMERIC))" if has_cal else "CAST(NULL AS NUMERIC)"
    cal_null = "COUNTIF(cost_at_list IS NULL)" if has_cal else "COUNT(*)"
    cm_cnt = (
        "COUNTIF(consumption_model.id IS NOT NULL AND consumption_model.description != 'Default')"
        if has_cm
        else "0"
    )
    part_min = "MIN(DATE(_PARTITIONTIME))" if not extra_tables else "CAST(NULL AS DATE)"
    part_max = "MAX(DATE(_PARTITIONTIME))" if not extra_tables else "CAST(NULL AS DATE)"
    part_null = "LOGICAL_OR(_PARTITIONTIME IS NULL)" if not extra_tables else "TRUE"

    probe_sql = f"""
    SELECT
      IFNULL(invoice.month, '__NULL__')                               AS invoice_month,
      currency,
      COUNT(*)                                                        AS row_count,
      COUNTIF(cost_type = 'regular')                                  AS regular_rows,
      COUNTIF(cost_type = 'tax')                                      AS tax_rows,
      COUNTIF(cost_type = 'adjustment')                               AS adjustment_rows,
      COUNTIF(cost_type = 'rounding_error')                           AS rounding_error_rows,
      {cal_null}                                                      AS null_cost_at_list_rows,
      COUNTIF(EXISTS(SELECT 1 FROM UNNEST(credits) c WHERE c.type IN (
        'COMMITTED_USAGE_DISCOUNT', 'COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE', 'FEE_UTILIZATION_OFFSET'
      )))                                                             AS cud_credit_rows,
      {cm_cnt}                                                        AS non_default_cm_rows,
      COUNTIF(LOWER(sku.description) LIKE 'commitment%')              AS commitment_fee_rows,
      MIN(DATE(usage_start_time))                                     AS min_usage_date,
      MAX(DATE(usage_end_time))                                       AS max_usage_date,
      {part_min}                                                      AS min_part_date,
      {part_max}                                                      AS max_part_date,
      {part_null}                                                     AS has_null_partition,
      CAST(SUM(CAST(cost AS NUMERIC)) AS STRING)                      AS gross_cost_exact,
      CAST(SUM(IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0')) AS STRING)
                                                                      AS total_credits_exact,
      CAST(SUM(CAST(cost AS NUMERIC)) + SUM(IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c), NUMERIC '0')) AS STRING)
                                                                      AS net_cost_exact,
      CAST({cal_sum} AS STRING)                                       AS cost_at_list_exact
    FROM {src}
    WHERE (invoice.month BETWEEN '{start_6}' AND '{end_6}') OR invoice.month IS NULL
    GROUP BY 1, 2
    ORDER BY 1 ASC, 2 ASC
    """
    probe_rows, probe_err = _bq_query_json(
        rt, proj, loc, probe_sql, max_rows=2000, logger=logger, label="Stage 2 coverage probe"
    )
    if probe_err or not isinstance(probe_rows, list):
        return None, [f"Stage 2 coverage/reconciliation probe failed: {probe_err}"]

    by_month: Dict[str, Dict[str, Any]] = {}
    currencies: set = set()
    total_rows_window = 0
    null_invoice_rows = 0
    incomplete_closed_months: List[Dict[str, Any]] = []

    for row in probe_rows:
        im6 = row.get("invoice_month")
        cur = row.get("currency") or "UNKNOWN"
        rc = int(row.get("row_count") or 0)
        if im6 == "__NULL__":
            null_invoice_rows += rc
            continue
        ym = _nodash_to_ym(im6)
        currencies.add(cur)
        total_rows_window += rc

        entry = by_month.setdefault(
            ym,
            {
                "invoice_month_6": im6,
                "ym": ym,
                "row_count": 0,
                "cud_candidate_rows": 0,
                "min_usage_date": None,
                "max_usage_date": None,
                "min_part_date": None,
                "max_part_date": None,
                "has_null_partition": False,
                "currencies": [],
            },
        )
        entry["row_count"] += rc
        entry["cud_candidate_rows"] += (
            int(row.get("cud_credit_rows") or 0)
            + int(row.get("non_default_cm_rows") or 0)
            + int(row.get("commitment_fee_rows") or 0)
        )
        for key, fn in (
            ("min_usage_date", min),
            ("max_usage_date", max),
            ("min_part_date", min),
            ("max_part_date", max),
        ):
            val = row.get(key)
            if val:
                entry[key] = val if entry[key] is None else fn(entry[key], val)
        if str(row.get("has_null_partition", "")).lower() == "true":
            entry["has_null_partition"] = True

        entry["currencies"].append(
            {
                "currency": cur,
                "row_count": rc,
                "gross_cost_exact": row.get("gross_cost_exact"),
                "total_credits_exact": row.get("total_credits_exact"),
                "net_cost_exact": row.get("net_cost_exact"),
                "cost_at_list_exact": row.get("cost_at_list_exact"),
                "null_cost_at_list_rows": int(row.get("null_cost_at_list_rows") or 0),
                "cost_types": {
                    "regular": int(row.get("regular_rows") or 0),
                    "tax": int(row.get("tax_rows") or 0),
                    "adjustment": int(row.get("adjustment_rows") or 0),
                    "rounding_error": int(row.get("rounding_error_rows") or 0),
                },
            }
        )

    # Detect closed-month truncation (max_usage_date < month_end - 1 day)
    for ym, info in sorted(by_month.items()):
        partial_warning = None
        if ym < window["current_ym"] and info["max_usage_date"]:
            last_day = _month_last_day(ym)
            max_ud = dt.date.fromisoformat(info["max_usage_date"])
            if max_ud < (last_day - dt.timedelta(days=1)):
                partial_warning = (
                    f"Closed month {ym} ends at usage date {info['max_usage_date']} "
                    f"(expected ~{last_day.isoformat()}) — likely mid-backfill or mid-month export outage."
                )
                incomplete_closed_months.append(
                    {
                        "month": ym,
                        "max_usage_date": info["max_usage_date"],
                        "expected_end": last_day.isoformat(),
                    }
                )
        info["partial_month_warning"] = partial_warning

    covered_months = sorted(by_month.keys())
    missing_months = [m for m in window["month_list"] if m not in by_month]

    logger.log(
        f"  [OK] Stage 2/3 (Coverage): {len(covered_months)}/{window['months']} requested month(s) present "
        f"({total_rows_window:,} rows, currencies={sorted(currencies) or ['none']})"
    )
    if missing_months:
        is_multi_region = env_ctx["location"].upper() in ("US", "EU")
        if is_multi_region:
            limitations.append(
                {
                    "code": "GCP_BQ_MULTI_REGION_BACKFILL_LIMIT",
                    "severity": "warning",
                    "dataset": usage_ds,
                    "message": (
                        f"Multi-region ({env_ctx['location']}) BigQuery billing exports only backfill to the start of the "
                        f"previous calendar month at enablement. {len(missing_months)} requested month(s) "
                        f"({missing_months[0]}..{missing_months[-1]}) are absent in BigQuery."
                    ),
                    "doc_anchor": "gcp-bq-backfill-limits",
                }
            )
        else:
            limitations.append(
                {
                    "code": "GCP_BQ_SINGLE_REGION_ZERO_BACKFILL",
                    "severity": "warning",
                    "dataset": usage_ds,
                    "message": (
                        f"Single-region ({env_ctx['location']}) BigQuery billing exports have 0 days retroactive backfill. "
                        f"{len(missing_months)} requested month(s) ({missing_months[0]}..{missing_months[-1]}) are absent."
                    ),
                    "doc_anchor": "gcp-bq-backfill-limits",
                }
            )

    if incomplete_closed_months:
        limitations.append(
            {
                "code": "GCP_INCOMPLETE_MONTH_COVERAGE",
                "severity": "warning",
                "dataset": usage_ds,
                "message": (
                    "One or more closed calendar months have truncated max_usage_date: "
                    + ", ".join(f"{x['month']} (through {x['max_usage_date']})" for x in incomplete_closed_months)
                ),
                "doc_anchor": "gcp-incomplete-month-backfill",
            }
        )

    # Stage 3: bq query --dry_run estimate
    sample_bytes = 0
    est_total_scan_bytes = 0
    if covered_months:
        sample_ym = covered_months[-1]
        sample_info = by_month[sample_ym]
        if dest_ctx and dest_ctx.get("ok"):
            sample_select = _build_usage_select_sql(
                env_ctx, extra_tables, sample_info["invoice_month_6"], sample_info, flat_csv=False
            )
            sample_sql = (
                f"EXPORT DATA OPTIONS(\n"
                f"  uri = '{dest_ctx['uri']}/_dryrun_probe/part-*.parquet',\n"
                f"  format = 'PARQUET',\n"
                f"  compression = 'SNAPPY',\n"
                f"  overwrite = true\n"
                f") AS\n{sample_select}"
            )
        else:
            sample_sql = _build_usage_select_sql(
                env_ctx, extra_tables, sample_info["invoice_month_6"], sample_info, flat_csv=True
            )

        dr_json, dr_err = _bq_query_json(rt, proj, loc, sample_sql, dry_run=True)
        if dr_err or not isinstance(dr_json, dict):
            return None, [f"Stage 3 --dry_run validation failed: {dr_err}"]
        sample_bytes = int(dr_json.get("statistics", {}).get("query", {}).get("totalBytesProcessed") or 0)
        sample_rows = max(1, sample_info["row_count"])
        est_total_scan_bytes = int(sample_bytes * (total_rows_window / sample_rows))
        est_cost_usd = (est_total_scan_bytes / (1024 ** 4)) * BQ_ONDEMAND_USD_PER_TIB
        logger.log(
            f"  [OK] Stage 3/3 (--dry_run): SQL + IAM valid | sample month {sample_ym}={sample_bytes / (1024**2):.2f} MiB "
            f"| est. full scan={est_total_scan_bytes / (1024**2):.2f} MiB (~${est_cost_usd:.4f} On-Demand before 1 TiB free tier)"
        )
    else:
        logger.log("  [WARN] Stage 3/3 (--dry_run): skipped (0 rows in requested window)")

    bytes_per_row = BYTES_PER_ROW_DETAILED if env_ctx["export_tier"] == "detailed" else BYTES_PER_ROW_STANDARD
    est_uncompressed_csv_bytes = total_rows_window * bytes_per_row

    return {
        "partition_summary": part_summary,
        "by_month": by_month,
        "covered_months": covered_months,
        "missing_months": missing_months,
        "currencies": sorted(currencies),
        "total_rows_window": total_rows_window,
        "null_invoice_rows": null_invoice_rows,
        "incomplete_closed_months": incomplete_closed_months,
        "sample_dry_run_bytes": sample_bytes,
        "est_total_scan_bytes": est_total_scan_bytes,
        "est_uncompressed_csv_bytes": est_uncompressed_csv_bytes,
    }, []


# ── Direct-Mode Stream Helper (per-month .csv.gz + exact parity check) ─────────

def _run_direct_bq_csv_gz(
    rt: Any,
    project: str,
    location: str,
    sql: str,
    out_gz_path: str,
    expected_rows: Optional[int] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    cmd = [
        "bq",
        "query",
        "--use_legacy_sql=false",
        f"--project_id={project}",
        f"--location={location}",
        "--format=csv",
        f"--max_rows={max(DIRECT_MAX_ROWS + 10000, (expected_rows or 0) + 10000)}",
        sql,
    ]
    os.makedirs(os.path.dirname(os.path.abspath(out_gz_path)), exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=os.path.dirname(os.path.abspath(out_gz_path)),
        delete=False,
        suffix=".csv.gz.tmp",
    ) as tf:
        tmp_path = tf.name

    row_count = 0
    first_line_err: Optional[str] = None
    stderr_txt = ""
    rc = 0

    if hasattr(rt, "stream_cmd_to_gzip"):
        rc, row_count, first_line_err, stderr_txt = rt.stream_cmd_to_gzip(cmd, tmp_path)
    else:
        res = rt.run_cmd(cmd)
        rc = res.returncode
        stderr_txt = res.stderr.strip()
        header_seen = False
        with open(tmp_path, "wb") as raw_f:
            with gzip.GzipFile(fileobj=raw_f, mode="wb") as gz:
                for line in res.stdout.splitlines(keepends=True):
                    if not header_seen:
                        decoded = line.strip()
                        if re.match(
                            r"^(BigQuery error|Error in query string|ERROR:|FAILED)",
                            decoded,
                            re.I,
                        ):
                            first_line_err = decoded
                        header_seen = True
                    else:
                        row_count += 1
                    gz.write(line.encode("utf-8"))

    if rc != 0 or first_line_err:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        return None, (first_line_err or stderr_txt or f"bq query exited with code {rc}")

    sha = hashlib.sha256()
    file_bytes = os.path.getsize(tmp_path)
    with open(tmp_path, "rb") as f_in:
        for chunk in iter(lambda: f_in.read(65536), b""):
            sha.update(chunk)
    os.replace(tmp_path, out_gz_path)

    if expected_rows is not None and row_count != expected_rows:
        actual_csv_rows = 0
        with gzip.open(out_gz_path, "rt", encoding="utf-8", errors="replace", newline="") as gf:
            rdr = csv.reader(gf)
            next(rdr, None)
            for _ in rdr:
                actual_csv_rows += 1
        row_count = actual_csv_rows

    if expected_rows is not None and row_count != expected_rows:
        return None, f"Row-count parity mismatch: expected {expected_rows} rows from pre-flight, wrote {row_count} rows"

    return {
        "rows": row_count,
        "bytes": file_bytes,
        "sha256": sha.hexdigest(),
    }, None


def _build_reconciliation_hints(usage_ds: str) -> Dict[str, Any]:
    return {
        "invoice_tie_dataset": usage_ds,
        "invoice_tie_formula": (
            "SUM(cost_exact) + SUM(total_credits_exact) grouped by invoice_month and currency "
            "across ALL cost_type values (regular, tax, adjustment, rounding_error)"
        ),
        "anti_double_count_rules": [
            f"NEVER sum {usage_ds} and cud_analysis together — cud_analysis is a filtered commitment subset of {usage_ds}.",
            "NEVER filter by DATE(usage_start_time) for Invoice reconciliation; always group strictly by invoice_month (Google bills in US Pacific Time while usage_start_time is UTC).",
            "For modern direct-priced spend-based CUDs (consumption_model.description != 'Default'), savings equal cost_at_effective_price_default_exact - cost_exact (net of un-offset commitment fees via FEE_UTILIZATION_OFFSET), NOT negative credits.",
        ],
        "notes": [
            "cost_exact, total_credits_exact, net_cost_exact, and cost_at_list_exact are exact BigQuery NUMERIC (DECIMAL(38,9)) values; compare per-month sums against manifest.control_totals.",
            "Hardcoded v1 cost_brl has been removed; always key currency on the currency column.",
        ],
    }


def _window_covered_obj(months: Sequence[str], fallback_month: Optional[str] = None) -> Dict[str, Optional[str]]:
    if months:
        return {"start_month": months[0], "end_month": months[-1]}
    if fallback_month:
        return {"start_month": fallback_month, "end_month": fallback_month}
    return {"start_month": None, "end_month": None}


# ── Main Entry Point (Seam: main(argv, runtime)) ──────────────────────────────

def main(argv: Sequence[str], runtime: Optional[Any] = None) -> int:
    rt = runtime if runtime is not None else RealRuntime()
    logger = _RunLogger(rt)
    interrupt_state: Dict[str, Any] = {"mode": "auto", "resume_cmd": None}
    try:
        return _run(argv, rt, logger, interrupt_state)
    except _CliExit as exc:
        return exc.code
    except KeyboardInterrupt:
        logger.clear_status()
        print("\nInterrupted (Ctrl+C).", file=sys.stderr, flush=True)
        if interrupt_state.get("mode") == "storage" and interrupt_state.get("resume_cmd"):
            print(
                "Progress up to the last verified checkpoint in checkpoint.json is preserved.",
                file=sys.stderr,
                flush=True,
            )
            print("Resume cleanly without duplicates using:", file=sys.stderr, flush=True)
            print(f"  {interrupt_state['resume_cmd']}", file=sys.stderr, flush=True)
        elif interrupt_state.get("mode") == "direct":
            print(
                "Direct mode runs in a single pass with no resumable checkpoint; re-run the command to start a fresh pass.",
                file=sys.stderr,
                flush=True,
            )
        else:
            print(
                "Interrupted before extraction writes began; re-run the command when ready.",
                file=sys.stderr,
                flush=True,
            )
        return 130


def _run(
    argv: Sequence[str],
    rt: Any,
    logger: _RunLogger,
    interrupt_state: Optional[Dict[str, Any]] = None,
) -> int:
    opts = _parse_args(argv)
    explicit_flags = opts.get("explicit_flags") or set()
    logger.configure(verbose=bool(opts["verbose"]), non_interactive=bool(opts["non_interactive"]))
    started_at = rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")

    # Handle --resume <gs://bucket[/prefix]/run_id> and preload saved checkpoint config
    early_checkpoint: Optional[Dict[str, Any]] = None
    resumed_checkpoint_loaded = False
    restored_config_note = ""
    if opts["resume"]:
        parsed_r = _parse_gs_uri(opts["resume"])
        if not parsed_r or not parsed_r["prefix"]:
            logger.log("ERROR: --resume must be a full gs://<bucket>[/prefix]/<run_id> URI.", err=True)
            return 2
        parts = parsed_r["prefix"].rsplit("/", 1)
        if len(parts) == 2:
            opts["dest"] = f"gs://{parsed_r['bucket']}/{parts[0]}"
            opts["run_id"] = parts[1]
        else:
            opts["dest"] = f"gs://{parsed_r['bucket']}"
            opts["run_id"] = parts[0]
        opts["mode"] = "storage"
        resume_uri = f"{opts['dest'].rstrip('/')}/{opts['run_id']}"
        if interrupt_state is not None:
            interrupt_state["mode"] = "storage"
            interrupt_state["resume_cmd"] = f"bash scripts/{TOOL_NAME} --resume {resume_uri}"
        raw_cp, cp_err = _gcs_download_text(rt, f"{resume_uri}/checkpoint.json")
        if raw_cp and not cp_err:
            try:
                loaded_cp = json.loads(raw_cp)
                if isinstance(loaded_cp, dict):
                    early_checkpoint = loaded_cp
                    resumed_checkpoint_loaded = True
                    saved_cfg = loaded_cp.get("config")
                    if isinstance(saved_cfg, dict):
                        window_explicit = bool(explicit_flags & {"months", "start_month", "end_month"})
                        if not window_explicit and saved_cfg.get("start_month") and saved_cfg.get("end_month"):
                            opts["start_month"] = saved_cfg["start_month"]
                            opts["end_month"] = saved_cfg["end_month"]
                        if "include_current_month" not in explicit_flags and "include_current_month" in saved_cfg:
                            opts["include_current_month"] = bool(saved_cfg["include_current_month"])
                        if "customer_id" not in explicit_flags and saved_cfg.get("customer_id"):
                            opts["customer_id"] = str(saved_cfg["customer_id"])
                        if "project" not in explicit_flags and saved_cfg.get("project"):
                            opts["project"] = str(saved_cfg["project"])
                        if "dataset" not in explicit_flags and saved_cfg.get("dataset"):
                            opts["dataset"] = str(saved_cfg["dataset"])
                        if "billing_account" not in explicit_flags and saved_cfg.get("billing_account"):
                            opts["billing_account"] = str(saved_cfg["billing_account"])
                        if "location" not in explicit_flags and saved_cfg.get("location"):
                            opts["location"] = str(saved_cfg["location"])
                        if "extra_tables" not in explicit_flags and isinstance(saved_cfg.get("extra_tables"), list):
                            opts["extra_tables"] = list(saved_cfg["extra_tables"])
                        if "pricing_months" not in explicit_flags and saved_cfg.get("pricing_months"):
                            opts["pricing_months"] = str(saved_cfg["pricing_months"])
                        if "skip_compute_commitments" not in explicit_flags and "skip_compute_commitments" in saved_cfg:
                            opts["skip_compute_commitments"] = bool(saved_cfg["skip_compute_commitments"])
                        restored_config_note = (
                            f"Restored saved run parameters from checkpoint.json "
                            f"(window={opts['start_month'] or ''}..{opts['end_month'] or ''}, "
                            f"customer={opts['customer_id']}, pricing={opts['pricing_months']})."
                        )
            except json.JSONDecodeError as exc:
                logger.log(f"  [WARN] Invalid checkpoint.json ({exc}); starting fresh checkpoint.")

    window = _resolve_window(opts, rt)
    run_id = opts["run_id"] or rt.utc_now().strftime("%Y%m%dT%H%M%SZ")
    limitations: List[Dict[str, Any]] = []
    coverage_gaps: List[Dict[str, Any]] = []

    logger.log("======================================================================")
    logger.log(f"  {TOOL_NAME} ({TOOL_VERSION})")
    logger.log(f"  Customer : {opts['customer_id']}")
    logger.log(f"  Run ID   : {run_id}")
    logger.log(f"  Window   : {window['start_month']} .. {window['end_month']} ({window['months']} month(s))")
    logger.log(f"  Mode     : {opts['mode']}{' (dry-run)' if opts['dry_run'] else ''}")
    logger.log("======================================================================")
    logger.log("Run Plan:")
    logger.log("  [1/5]-[2/5] Read-only discovery, target selection, BYO GCS validation, and BigQuery pre-flight (zero writes)")
    logger.log("  [3/5]-[5/5] Write phase: exports monthly billing & supplements to your destination, then writes manifest & handoff")
    logger.log("  Cleanup   : Staged files in GCS/local output are never auto-deleted")
    logger.log("  Interrupt : Storage mode checkpoints verified months to checkpoint.json for safe --resume; direct mode runs in a single pass")
    if restored_config_note:
        logger.log(f"  [OK] {restored_config_note}")

    # 1. Discover GCP auth, billing account, primary + sibling datasets via paginated BigQuery REST
    env_ctx, disc_errs = _discover_gcp_environment(opts, rt, logger)
    if disc_errs or not env_ctx:
        for e in disc_errs:
            logger.log(f"ERROR: {e}", err=True)
        return 1

    usage_ds = env_ctx["usage_dataset_name"]

    # Channel Partner / Reseller confirmation gate (ADR-0001)
    commercial_pricing_valid = not env_ctx["is_channel_partner"]
    if env_ctx["is_channel_partner"]:
        limitations.append(
            {
                "code": "GCP_CHANNEL_PARTNER_RESELLER",
                "severity": "critical",
                "dataset": usage_ds,
                "message": (
                    "Detected Channel Partner / Reseller billing topology. Subaccount exports may reflect "
                    "partner-configured or retail rates rather than contracted net rates; "
                    "commercial_pricing_valid set to false."
                ),
                "doc_anchor": "gcp-channel-partner-reseller",
            }
        )
        if not opts["dry_run"] and not opts["allow_channel_partner"]:
            if opts["non_interactive"] or not rt.is_tty():
                logger.log(
                    "ERROR: Channel Partner / Reseller topology detected. Pass --allow-channel-partner "
                    "to confirm proceeding with commercial_pricing_valid=false.",
                    err=True,
                )
                return 2
            logger.log("\n  [WARN] Channel Partner / Reseller billing topology detected (commercial_pricing_valid=false).")
            logger.log("  Context: Reseller subaccount exports may reflect partner/retail rates rather than contracted net rates.")
            if not _confirm_prompt(rt, "Proceed extracting Channel Partner billing data?", logger):
                logger.log("Aborted.")
                return 2

    # Standard GCP platform limitations
    limitations.append(
        {
            "code": "GCP_NO_PDF_INVOICE_API",
            "severity": "info",
            "dataset": "invoicing",
            "message": (
                "Google Cloud Billing API exposes no public endpoint for PDF Invoices or Cost Table Report CSVs. "
                "Download monthly PDF Invoices via Cloud Console -> Billing -> Documents for Reconciliation Sign-Off Pack."
            ),
            "doc_anchor": "gcp-pdf-invoices",
        }
    )
    if window["start_month"] <= "2023-06":
        limitations.append(
            {
                "code": "GCP_COST_AT_LIST_HISTORICAL_FLOOR",
                "severity": "info",
                "dataset": usage_ds,
                "message": (
                    "cost_at_list is only populated for usage starting 2023-06-29 "
                    "(and is NULL on earlier partitions and non-list charges)."
                ),
                "doc_anchor": "gcp-cost-at-list-floor",
            }
        )
    if env_ctx["cud_subs_entry"]:
        exp_ms = env_ctx["cud_subs_entry"]["meta"].get("timePartitioning", {}).get("expirationMs")
        ttl_days = int(exp_ms) // 86400000 if (exp_ms and str(exp_ms).isdigit()) else 365
        limitations.append(
            {
                "code": "GCP_CUD_SUBSCRIPTIONS_TTL",
                "severity": "info",
                "dataset": "cud_subscriptions",
                "message": (
                    f"Google-managed cud_subscriptions_export LINKED dataset enforces a {ttl_days}-day partition "
                    "expiration TTL and has zero retroactive backfill for expired commitments."
                ),
                "doc_anchor": "gcp-cud-subscriptions-ttl",
            }
        )
    if env_ctx["focus_entry"]:
        fe = env_ctx["focus_entry"]
        exp_ms = fe["meta"].get("timePartitioning", {}).get("expirationMs")
        ttl_days = int(exp_ms) // 86400000 if (exp_ms and str(exp_ms).isdigit()) else 720
        limitations.append(
            {
                "code": "GCP_FOCUS_TTL_LIMIT",
                "severity": "info",
                "dataset": usage_ds,
                "message": (
                    f"Native FOCUS linked dataset ({env_ctx['project']}:{fe['dataset']}.{fe['table']}) "
                    f"enforces a {ttl_days}-day TTL (~24 months) and cannot cover 36 months; skipped in favor of {usage_ds}."
                ),
                "doc_anchor": "gcp-focus-ttl-limit",
            }
        )

    # 2. Pre-flight & Permissions (fold BYO GCS validation + 3-stage BigQuery probe into [2/5])
    logger.step(
        2,
        "Pre-flight & Permissions",
        "Read-only: validates BYO GCS bucket security and runs a 3-stage BigQuery coverage and cost probe before any writes begin.",
    )
    dest_ctx: Optional[Dict[str, Any]] = None
    prereq_errors: List[str] = []
    if opts["dest"]:
        logger.log(f"  Validating BYO GCS staging destination: {opts['dest']}")
        dest_ctx, dest_errs = _validate_byo_gcs_dest(
            opts["dest"], env_ctx["location"], usage_ds, rt, logger, limitations
        )
        if dest_errs:
            prereq_errors.extend(dest_errs)
            _print_byo_gcs_provisioning(logger, env_ctx["location"], env_ctx["project"], env_ctx["active_account"])

    probe, probe_errs = _run_preflight_probe(
        env_ctx, window, opts["extra_tables"], dest_ctx, rt, logger, limitations
    )
    if probe_errs or not probe:
        for e in probe_errs:
            logger.log(f"ERROR: {e}", err=True)
        return 1

    # Resolve effective mode + direct-mode hard gate
    effective_mode = opts["mode"]
    direct_gate_reasons: List[str] = []
    est_rows = probe["total_rows_window"]
    est_csv_bytes = probe["est_uncompressed_csv_bytes"]

    if effective_mode == "auto":
        effective_mode = "storage" if opts["dest"] else "direct"
    if interrupt_state is not None:
        interrupt_state["mode"] = effective_mode

    if effective_mode == "storage":
        if not opts["dest"]:
            prereq_errors.append("--mode=storage requires --dest gs://<bucket>[/prefix].")
            _print_byo_gcs_provisioning(logger, env_ctx["location"], env_ctx["project"], env_ctx["active_account"])
    else:
        out_check_dir = os.path.dirname(os.path.abspath(opts["out"] or "."))
        free_disk = rt.disk_free(out_check_dir)
        req_disk = max(DIRECT_MIN_FREE_DISK_BYTES, 2 * est_csv_bytes)
        if est_rows > DIRECT_MAX_ROWS:
            direct_gate_reasons.append(f"row count {est_rows:,} exceeds direct ceiling ({DIRECT_MAX_ROWS:,} rows)")
        if est_csv_bytes > DIRECT_MAX_UNCOMPRESSED_BYTES:
            direct_gate_reasons.append(
                f"estimated uncompressed CSV size {est_csv_bytes / (1024**2):.1f} MiB exceeds "
                f"{DIRECT_MAX_UNCOMPRESSED_BYTES / (1024**2):.0f} MiB Cloud Shell ceiling"
            )
        if free_disk < req_disk:
            direct_gate_reasons.append(
                f"free disk {free_disk / (1024**2):.0f} MiB < required {req_disk / (1024**2):.0f} MiB"
            )
        if direct_gate_reasons and not opts["force_direct"]:
            prereq_errors.append(
                "Direct-mode pre-flight hard gate triggered: "
                + "; ".join(direct_gate_reasons)
                + ". Supply --dest gs://<colocated-bucket>/prefix (or pass --force-direct on a local workstation)."
            )
            _print_byo_gcs_provisioning(logger, env_ctx["location"], env_ctx["project"], env_ctx["active_account"])
        else:
            logger.log(
                f"  [OK] Direct-mode gate : PASSED ({est_rows:,} rows, est. {est_csv_bytes / (1024**2):.1f} MiB uncompressed CSV"
                + (", overridden via --force-direct" if (direct_gate_reasons and opts["force_direct"]) else "")
                + ")"
            )

    control_totals = {
        "source": "bigquery_preflight_numeric_probe",
        "per_month": [
            {
                "invoice_month": ym,
                "row_count": info["row_count"],
                "min_usage_date": info["min_usage_date"],
                "max_usage_date": info["max_usage_date"],
                "partial_month_warning": info["partial_month_warning"],
                "by_currency": info["currencies"],
            }
            for ym, info in sorted(probe["by_month"].items())
        ],
    }

    prereq_ok = len(prereq_errors) == 0
    currency_codes = probe["currencies"] or ([env_ctx["ba_currency"]] if env_ctx["ba_currency"] else [])
    recon_hints = _build_reconciliation_hints(usage_ds)
    if probe["null_invoice_rows"] > 0:
        recon_hints = dict(recon_hints)
        recon_hints["notes"] = list(recon_hints["notes"]) + [
            f"Pre-flight probe observed {probe['null_invoice_rows']} row(s) with NULL invoice.month "
            "(unbilled/open-period usage); these rows are omitted from monthly invoice-aligned exports."
        ]

    if opts["dry_run"]:
        dry_gaps: List[Dict[str, Any]] = []
        if probe["missing_months"]:
            dry_gaps.append(
                {
                    "dataset": usage_ds,
                    "missing_months": probe["missing_months"],
                    "reason_code": "BQ_EXPORT_HISTORY_UNAVAILABLE",
                    "backfillable": False,
                    "remediation": (
                        "Google Cloud does not retroactively backfill 36 months into BigQuery. "
                        "Pass --extra-tables if an older billing table exists, or download PDF Invoices."
                    ),
                }
            )
        dest_preview = (
            f"{dest_ctx['uri']}/{run_id}"
            if (dest_ctx and dest_ctx.get("ok"))
            else (opts["dest"] or os.path.abspath(opts["out"] or f"./gcp_v2_{run_id}"))
        )
        report = {
            "schema_version": "2.0",
            "status": "dry_run" if prereq_ok else "blocked",
            "customer_id": opts["customer_id"],
            "hyperscaler": "gcp",
            "tool": {
                "name": TOOL_NAME,
                "version": TOOL_VERSION,
                "run_id": run_id,
                "mode": effective_mode,
                "dry_run": True,
                "started_at": started_at,
                "completed_at": rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
            "scope": {
                "contract_topology": env_ctx["contract_topology"],
                "is_channel_partner": env_ctx["is_channel_partner"],
                "commercial_pricing_valid": commercial_pricing_valid,
                "currency_codes": currency_codes,
                "billing_account_id": env_ctx["billing_account_id"],
                "bq_project": env_ctx["project"],
                "bq_dataset": env_ctx["dataset"],
                "bq_location": env_ctx["location"],
                "active_table": env_ctx["active_table_fqn"],
                "export_tier": env_ctx["export_tier"],
            },
            "requested_window": {
                "start_month": window["start_month"],
                "end_month": window["end_month"],
                "months": window["months"],
                "include_current_month": window["include_current_month"],
            },
            "actual_coverage": {
                "usage_start_month": probe["covered_months"][0] if probe["covered_months"] else None,
                "usage_end_month": probe["covered_months"][-1] if probe["covered_months"] else None,
                "covered_months": probe["covered_months"],
                "missing_months": probe["missing_months"],
            },
            "datasets": [],
            "control_totals": control_totals,
            "limitations": limitations,
            "coverage_gaps": dry_gaps,
            "reconciliation_hints": recon_hints,
            "handoff": {
                "destination_uri": dest_preview,
                "artifacts": [],
                "cleanup_not_performed": True,
            },
            "preflight": {
                "ready": prereq_ok,
                "errors": prereq_errors,
                "dest": dest_ctx["uri"] if (dest_ctx and dest_ctx.get("ok")) else None,
                "uniform_bucket_level_access": dest_ctx.get("uniform_bucket_level_access") if dest_ctx else None,
                "public_access_prevention": dest_ctx.get("public_access_prevention") if dest_ctx else None,
                "total_rows_window": probe["total_rows_window"],
                "est_total_scan_bytes": probe["est_total_scan_bytes"],
                "est_uncompressed_csv_bytes": probe["est_uncompressed_csv_bytes"],
                "partition_summary": probe["partition_summary"],
            },
        }
        if opts["out"]:
            with open(opts["out"], "w", encoding="utf-8") as f_out:
                json.dump(report, f_out, indent=2)
            logger.log(f"\nDry-run report written to {opts['out']}")
        logger.log("\nPre-flight verdict: " + ("READY" if prereq_ok else f"BLOCKED ({'; '.join(prereq_errors)})"))
        if prereq_ok:
            return 0
        return 2 if (direct_gate_reasons or not opts["dest"]) else 1

    if not prereq_ok:
        for e in prereq_errors:
            logger.log(f"ERROR: {e}", err=True)
        return 2 if (direct_gate_reasons or (effective_mode == "storage" and not opts["dest"])) else 1

    # Disclaimer + ACL review (post-pre-flight, before any writes)
    _show_disclaimer(opts, effective_mode, rt, logger)
    if not opts["skip_acl_review"]:
        logger.log("\nLeast-privilege check: compare your current project IAM roles against the baseline required for this run.")
        logger.log(f"Required permissions (least-privilege baseline — {effective_mode} mode):")
        bq_ops = "pre-flight & EXPORT DATA" if effective_mode == "storage" else "pre-flight & CSV queries"
        logger.log(f"  - BigQuery project : roles/bigquery.jobUser (run {bq_ops}) + roles/bigquery.dataViewer on billing dataset(s)")
        if effective_mode == "storage":
            logger.log("  - Staging BYO GCS  : roles/storage.objectAdmin (or objectUser) + bucket read (storage.buckets.get) on target GCS bucket")
        logger.log("  - Optional         : roles/billing.viewer (Billing Account/reseller metadata) + roles/compute.viewer (Compute commitments; non-fatal if absent)")
        logger.log("  - Note             : gcloud projects get-iam-policy below shows only direct project-level user: bindings (Billing Account, dataset/bucket-scoped, group-inherited, and service-account roles are not shown).")
        logger.log(f"\nIAM roles for {env_ctx['active_account']} on project {env_ctx['project']}:")
        ir = rt.run_cmd(
            [
                "gcloud",
                "projects",
                "get-iam-policy",
                env_ctx["project"],
                "--flatten=bindings[].members",
                f"--filter=bindings.members:user:{env_ctx['active_account']}",
                "--format=table(bindings.role)",
            ]
        )
        logger.log(ir.stdout.strip() if ir.returncode == 0 else "  [WARN] Could not list project IAM roles — continuing.")
        if not opts["non_interactive"] and rt.is_tty():
            if not _confirm_prompt(rt, "Review the IAM roles above. Type 'yes' to continue", logger):
                logger.log("Aborted.")
                return 1

    # Staging prefix / local output dir & remote checkpoint.json (storage mode only)
    dest_run_uri = (
        f"{dest_ctx['uri']}/{run_id}"
        if (effective_mode == "storage" and dest_ctx is not None)
        else os.path.abspath(opts["out"] or f"./gcp_v2_{run_id}")
    )
    local_out_dir = opts["out"] or f"./gcp_v2_{run_id}"
    if effective_mode == "direct":
        os.makedirs(local_out_dir, exist_ok=True)
    elif interrupt_state is not None:
        interrupt_state["mode"] = "storage"
        interrupt_state["resume_cmd"] = f"bash scripts/{TOOL_NAME} --resume {dest_run_uri}"

    checkpoint_uri = f"{dest_run_uri}/checkpoint.json"
    checkpoint_config = {
        "start_month": window["start_month"],
        "end_month": window["end_month"],
        "months": window["months"],
        "include_current_month": window["include_current_month"],
        "customer_id": opts["customer_id"],
        "project": env_ctx["project"],
        "dataset": env_ctx["dataset"],
        "billing_account": env_ctx["billing_account_id"],
        "location": env_ctx["location"],
        "extra_tables": list(opts["extra_tables"]),
        "pricing_months": opts["pricing_months"],
        "skip_compute_commitments": bool(opts["skip_compute_commitments"]),
    }
    checkpoint: Dict[str, Any] = {
        "run_id": run_id,
        "billing_account_id": env_ctx["billing_account_id"],
        "active_table": env_ctx["active_table_fqn"],
        "config": dict(checkpoint_config),
        "completed": {},
    }
    if effective_mode == "storage" and opts["resume"]:
        if early_checkpoint is not None:
            checkpoint = early_checkpoint
        else:
            raw_cp, cp_err = _gcs_download_text(rt, checkpoint_uri)
            if raw_cp and not cp_err:
                try:
                    checkpoint = json.loads(raw_cp)
                    resumed_checkpoint_loaded = True
                except json.JSONDecodeError as exc:
                    logger.log(f"  [WARN] Invalid checkpoint.json ({exc}); starting fresh checkpoint.")
            else:
                logger.log(f"  [WARN] Could not load checkpoint.json at {checkpoint_uri} ({cp_err}); starting fresh.")
        checkpoint.setdefault("completed", {})
        checkpoint["billing_account_id"] = env_ctx["billing_account_id"]
        checkpoint["active_table"] = env_ctx["active_table_fqn"]
        checkpoint["config"] = dict(checkpoint_config)

    def save_checkpoint() -> None:
        if effective_mode != "storage":
            return
        payload = json.dumps(checkpoint, indent=2)
        err = _gcs_upload_text(rt, checkpoint_uri, payload, "application/json")
        if err:
            logger.log(f"    [WARN] Failed to save remote checkpoint.json: {err[:200]}")

    def index_gcs_prefix(
        ds_prefix_uri: str,
        period_label: str,
        row_count_hint: Optional[int] = None,
    ) -> Tuple[List[Dict[str, Any]], int, Optional[str]]:
        objs, lerr = _gcs_list_objects(rt, ds_prefix_uri)
        if lerr:
            return [], 0, lerr
        if not objs:
            return [], 0, "GCS listing returned 0 exported objects"
        files: List[Dict[str, Any]] = []
        total_b = 0
        base = dest_run_uri.rstrip("/") + "/"
        for obj in sorted(objs, key=lambda x: x.get("name", "")):
            # Construct gs://{bucket}/{name} (stripping #<generation> suffixes from storage_url)
            if obj.get("bucket") and obj.get("name"):
                surl = f"gs://{obj['bucket']}/{obj['name']}"
            else:
                surl = (obj.get("storage_url") or "").split("#", 1)[0]
            rel = surl[len(base) :] if surl.startswith(base) else obj.get("name", "")
            rel = rel.split("#", 1)[0]
            sz = int(obj.get("size") or 0)
            total_b += sz
            crc_val = obj.get("crc32c_hash") or obj.get("crc32c") or ""
            if crc_val:
                checksum = {"algorithm": "crc32c", "value": crc_val}
            else:
                md5_val = obj.get("md5_hash") or obj.get("md5Hash") or "unknown"
                checksum = {"algorithm": "content_md5", "value": md5_val}
            files.append(
                {
                    "path": rel,
                    "period": period_label,
                    "bytes": sz,
                    "row_count": row_count_hint if len(objs) == 1 else None,
                    "checksum": checksum,
                }
            )
        return files, total_b, None

    datasets: List[Dict[str, Any]] = []
    covered_usage_months: List[str] = []
    failed_usage_months: List[str] = []

    # 3. Export primary usage per invoice.month
    if effective_mode == "storage":
        logger.step(
            3,
            "Billing & Usage Extraction",
            f"Write phase: runs BigQuery EXPORT DATA (Parquet + Snappy) for {usage_ds} per invoice month into GCS.",
        )
        resume_cmd = f"bash scripts/{TOOL_NAME} --resume {dest_run_uri}"
        logger.log("  --------------------------------------------------------------------")
        logger.log("  Checkpointing (SAFE TO DISCONNECT):")
        logger.log(f"    State file : {checkpoint_uri}")
        logger.log("    Rule       : Only verified months are checkpointed; failed or interrupted months retry automatically without duplicates.")
        logger.log(f"    Resume cmd : {resume_cmd}")
        logger.log("  --------------------------------------------------------------------")
    else:
        logger.step(
            3,
            "Billing & Usage Extraction",
            f"Write phase (single-pass direct mode): streams monthly {usage_ds} .csv.gz files locally (no resumable checkpoint.json).",
        )

    # Compute CUD target months upfront for accurate Resume Summary and [k/N] counts
    cud_target_months = [
        ym for ym in probe["covered_months"] if probe["by_month"][ym]["cud_candidate_rows"] > 0
    ]
    cp_usage = checkpoint.setdefault("completed", {}).setdefault(usage_ds, {})
    cp_cud = checkpoint.setdefault("completed", {}).setdefault("cud_analysis", {})
    if effective_mode == "storage" and resumed_checkpoint_loaded:
        planned_total = len(probe["covered_months"]) + len(cud_target_months)
        verified_usage = sum(
            1
            for ym in probe["covered_months"]
            if ym in cp_usage and cp_usage[ym].get("status") == "completed" and cp_usage[ym].get("files")
        )
        verified_cud = sum(
            1
            for ym in cud_target_months
            if ym in cp_cud and cp_cud[ym].get("status") == "completed" and cp_cud[ym].get("files")
        )
        verified_total = verified_usage + verified_cud
        remaining_total = max(0, planned_total - verified_total)
        logger.log(
            f"  Resume summary: {verified_total}/{planned_total} verified (skipping), "
            f"0 queued (polling), {remaining_total} remaining/failed (will run)"
        )

    # 3A. Primary usage dataset (billing_detailed or billing_standard)
    usage_files: List[Dict[str, Any]] = []
    usage_bytes = 0
    usage_rows = 0
    usage_schema_profile = (
        SCHEMA_PROFILE_DETAILED if env_ctx["export_tier"] == "detailed" else SCHEMA_PROFILE_STANDARD
    )

    total_usage_months = len(probe["covered_months"])
    phase3_start = rt.now()
    for u_idx, ym in enumerate(probe["covered_months"], 1):
        info = probe["by_month"][ym]
        if effective_mode == "storage":
            part_prefix = f"{dest_run_uri}/datasets/{usage_ds}/period={ym}"
            if ym in cp_usage and cp_usage[ym].get("status") == "completed" and cp_usage[ym].get("files"):
                rec = cp_usage[ym]
                logger.milestone(
                    u_idx,
                    total_usage_months,
                    "SKIP",
                    f"{usage_ds} [{ym}]: verified in checkpoint ({rec['rows']:,} rows, {_fmt_bytes(int(rec['bytes']))})",
                )
                covered_usage_months.append(ym)
                usage_files.extend(rec["files"])
                usage_bytes += int(rec["bytes"])
                usage_rows += int(rec["rows"])
                continue

            logger.status(
                f"  ... Exporting {usage_ds} [{u_idx}/{total_usage_months}] {ym} "
                f"(elapsed {_fmt_elapsed(rt.now() - phase3_start)})..."
            )
            sel_sql = _build_usage_select_sql(env_ctx, opts["extra_tables"], info["invoice_month_6"], info, flat_csv=False)
            exp_sql = (
                f"EXPORT DATA OPTIONS(\n"
                f"  uri = '{part_prefix}/part-*.parquet',\n"
                f"  format = 'PARQUET',\n"
                f"  compression = 'SNAPPY',\n"
                f"  overwrite = true\n"
                f") AS\n{sel_sql}"
            )
            ok, elapsed, err = _bq_exec_export(rt, logger, env_ctx["project"], env_ctx["location"], exp_sql, f"{usage_ds} {ym}")
            if not ok:
                logger.milestone(
                    u_idx,
                    total_usage_months,
                    "FAIL",
                    f"{usage_ds} [{ym}]: EXPORT DATA failed ({_fmt_elapsed(elapsed)}) — {(err or '')[:240]}",
                )
                failed_usage_months.append(ym)
                continue
            files, btot, lerr = index_gcs_prefix(part_prefix, ym, row_count_hint=info["row_count"])
            if lerr or not files:
                logger.milestone(
                    u_idx,
                    total_usage_months,
                    "FAIL",
                    f"{usage_ds} [{ym}]: GCS listing returned no files ({lerr or 'empty'}) — not checkpointed; retryable via --resume",
                )
                failed_usage_months.append(ym)
                continue
            cp_usage[ym] = {"status": "completed", "rows": info["row_count"], "bytes": btot, "files": files}
            save_checkpoint()
            covered_usage_months.append(ym)
            usage_files.extend(files)
            usage_bytes += btot
            usage_rows += info["row_count"]
            logger.milestone(
                u_idx,
                total_usage_months,
                "OK",
                f"{usage_ds} [{ym}]: {info['row_count']:,} rows -> {len(files)} shard(s), "
                f"{_fmt_bytes(btot)} ({_fmt_elapsed(elapsed)})",
            )
        else:
            logger.status(
                f"  ... Direct exporting {usage_ds} [{u_idx}/{total_usage_months}] {ym} "
                f"(elapsed {_fmt_elapsed(rt.now() - phase3_start)})..."
            )
            sel_sql = _build_usage_select_sql(env_ctx, opts["extra_tables"], info["invoice_month_6"], info, flat_csv=True)
            rel_path = f"datasets/{usage_ds}/period={ym}/{usage_ds}_{ym}.csv.gz"
            out_path = os.path.join(local_out_dir, rel_path)
            res, err = _run_direct_bq_csv_gz(
                rt, env_ctx["project"], env_ctx["location"], sel_sql, out_path, expected_rows=info["row_count"]
            )
            if err or not res:
                logger.milestone(
                    u_idx,
                    total_usage_months,
                    "FAIL",
                    f"{usage_ds} [{ym}]: direct export failed — {(err or '')[:240]}",
                )
                failed_usage_months.append(ym)
                continue
            covered_usage_months.append(ym)
            usage_files.append(
                {
                    "path": rel_path,
                    "period": ym,
                    "bytes": res["bytes"],
                    "row_count": res["rows"],
                    "checksum": {"algorithm": "sha256", "value": res["sha256"]},
                }
            )
            usage_bytes += res["bytes"]
            usage_rows += res["rows"]
            logger.milestone(
                u_idx,
                total_usage_months,
                "OK",
                f"{usage_ds} [{ym}]: {res['rows']:,} rows (parity verified), {_fmt_bytes(int(res['bytes']))}",
            )

    if probe["missing_months"]:
        coverage_gaps.append(
            {
                "dataset": usage_ds,
                "missing_months": probe["missing_months"],
                "reason_code": "BQ_EXPORT_HISTORY_UNAVAILABLE",
                "backfillable": False,
                "remediation": (
                    "Google Cloud never backfills BigQuery Billing Exports 36 months retroactively (0 days single-region; "
                    "previous calendar month only on US/EU multi-region). Collect historical PDF Invoices + Cost Table Report "
                    "CSVs from Cloud Console -> Billing -> Documents for missing months."
                ),
            }
        )
    if failed_usage_months:
        coverage_gaps.append(
            {
                "dataset": usage_ds,
                "missing_months": failed_usage_months,
                "reason_code": "EXPORT_JOB_FAILED",
                "backfillable": True,
                "remediation": (
                    f"Re-run with --resume {dest_run_uri} to retry failed month(s)."
                    if effective_mode == "storage"
                    else "Re-run failed months."
                ),
            }
        )
        if not any(
            lim.get("code") == "GCP_INCOMPLETE_MONTH_COVERAGE" and lim.get("dataset") == usage_ds
            for lim in limitations
        ):
            limitations.append(
                {
                    "code": "GCP_INCOMPLETE_MONTH_COVERAGE",
                    "severity": "warning",
                    "dataset": usage_ds,
                    "message": (
                        f"Export or GCS file listing failed for {len(failed_usage_months)} month(s) "
                        f"({', '.join(failed_usage_months)}). Re-run with --resume to retry."
                    ),
                    "doc_anchor": "gcp-incomplete-month-backfill",
                }
            )

    usage_status = (
        "complete"
        if (not probe["missing_months"] and not failed_usage_months and not probe["incomplete_closed_months"])
        else ("partial" if covered_usage_months else "failed")
    )
    datasets.append(
        {
            "name": usage_ds,
            "kind": "usage",
            "billing_basis": "actual",
            "invoice_reconcilable": True,
            "schema_profile": usage_schema_profile,
            "format": "parquet" if effective_mode == "storage" else "csv",
            "compression": "snappy" if effective_mode == "storage" else "gzip",
            "status": usage_status,
            "window_covered": _window_covered_obj(covered_usage_months),
            "row_count": usage_rows,
            "total_bytes": usage_bytes,
            "file_count": len(usage_files),
            "files": usage_files,
        }
    )
    usage_tag = "OK" if usage_status == "complete" else ("WARN" if usage_status == "partial" else "FAIL")
    logger.log(
        f"  [{usage_tag}] {usage_ds}: status={usage_status}, {len(covered_usage_months)}/{window['months']} month(s), "
        f"{usage_rows:,} rows, {_fmt_bytes(usage_bytes)}"
    )

    # 4. Commitments & Pricing Supplements (cud_analysis, cud_subscriptions, pricing, compute_commitments)
    logger.step(
        4,
        "Commitments & Pricing Supplements",
        "Exports CUD analysis, optional CUD subscriptions, SKU pricing snapshots, and Compute Engine commitments.",
    )

    # 4A. cud_analysis (includes skipped checkpointed months in progress counts)
    cud_files: List[Dict[str, Any]] = []
    cud_bytes = 0
    cud_rows = 0
    cud_covered: List[str] = []
    failed_cud_months: List[str] = []
    total_cud_months = len(cud_target_months)
    cud_start = rt.now()
    for c_idx, ym in enumerate(cud_target_months, 1):
        info = probe["by_month"][ym]
        if effective_mode == "storage":
            part_prefix = f"{dest_run_uri}/datasets/cud_analysis/period={ym}"
            if ym in cp_cud and cp_cud[ym].get("status") == "completed" and cp_cud[ym].get("files"):
                rec = cp_cud[ym]
                cud_covered.append(ym)
                cud_files.extend(rec["files"])
                cud_bytes += int(rec["bytes"])
                cud_rows += int(rec["rows"])
                logger.milestone(
                    c_idx,
                    total_cud_months,
                    "SKIP",
                    f"cud_analysis [{ym}]: verified in checkpoint ({rec['rows']:,} rows, {_fmt_bytes(int(rec['bytes']))})",
                )
                continue
            logger.status(
                f"  ... Exporting cud_analysis [{c_idx}/{total_cud_months}] {ym} "
                f"(elapsed {_fmt_elapsed(rt.now() - cud_start)})..."
            )
            sel_sql = _build_cud_select_sql(env_ctx, opts["extra_tables"], info["invoice_month_6"], info, flat_csv=False)
            exp_sql = (
                f"EXPORT DATA OPTIONS(\n"
                f"  uri = '{part_prefix}/part-*.parquet',\n"
                f"  format = 'PARQUET',\n"
                f"  compression = 'SNAPPY',\n"
                f"  overwrite = true\n"
                f") AS\n{sel_sql}"
            )
            ok, elapsed, err = _bq_exec_export(
                rt, logger, env_ctx["project"], env_ctx["location"], exp_sql, f"cud_analysis {ym}"
            )
            if ok:
                files, btot, lerr = index_gcs_prefix(part_prefix, ym, row_count_hint=info["cud_candidate_rows"])
                if lerr or not files:
                    logger.milestone(
                        c_idx,
                        total_cud_months,
                        "FAIL",
                        f"cud_analysis [{ym}]: GCS listing returned no files ({lerr or 'empty'}) — not checkpointed; retryable via --resume",
                    )
                    failed_cud_months.append(ym)
                    continue
                cp_cud[ym] = {"status": "completed", "rows": info["cud_candidate_rows"], "bytes": btot, "files": files}
                save_checkpoint()
                cud_covered.append(ym)
                cud_files.extend(files)
                cud_bytes += btot
                cud_rows += info["cud_candidate_rows"]
                logger.milestone(
                    c_idx,
                    total_cud_months,
                    "OK",
                    f"cud_analysis [{ym}]: {len(files)} shard(s), {_fmt_bytes(btot)} ({_fmt_elapsed(elapsed)})",
                )
            else:
                logger.milestone(
                    c_idx,
                    total_cud_months,
                    "FAIL",
                    f"cud_analysis [{ym}]: export failed — {(err or '')[:220]}",
                )
                failed_cud_months.append(ym)
        else:
            logger.status(
                f"  ... Direct exporting cud_analysis [{c_idx}/{total_cud_months}] {ym} "
                f"(elapsed {_fmt_elapsed(rt.now() - cud_start)})..."
            )
            sel_sql = _build_cud_select_sql(env_ctx, opts["extra_tables"], info["invoice_month_6"], info, flat_csv=True)
            rel_path = f"datasets/cud_analysis/period={ym}/cud_analysis_{ym}.csv.gz"
            out_path = os.path.join(local_out_dir, rel_path)
            res, err = _run_direct_bq_csv_gz(rt, env_ctx["project"], env_ctx["location"], sel_sql, out_path)
            if res and not err:
                cud_covered.append(ym)
                cud_files.append(
                    {
                        "path": rel_path,
                        "period": ym,
                        "bytes": res["bytes"],
                        "row_count": res["rows"],
                        "checksum": {"algorithm": "sha256", "value": res["sha256"]},
                    }
                )
                cud_bytes += res["bytes"]
                cud_rows += res["rows"]
                logger.milestone(
                    c_idx,
                    total_cud_months,
                    "OK",
                    f"cud_analysis [{ym}]: {res['rows']:,} rows, {_fmt_bytes(int(res['bytes']))}",
                )
            else:
                logger.milestone(
                    c_idx,
                    total_cud_months,
                    "FAIL",
                    f"cud_analysis [{ym}]: direct export failed — {(err or '')[:220]}",
                )
                failed_cud_months.append(ym)

    if failed_cud_months:
        coverage_gaps.append(
            {
                "dataset": "cud_analysis",
                "missing_months": failed_cud_months,
                "reason_code": "EXPORT_JOB_FAILED",
                "backfillable": True,
                "remediation": (
                    f"Re-run with --resume {dest_run_uri} to retry failed cud_analysis month(s)."
                    if effective_mode == "storage"
                    else "Re-run failed cud_analysis months."
                ),
            }
        )

    cud_status = (
        ("partial" if cud_covered else "failed")
        if failed_cud_months
        else ("complete" if cud_covered else "no_data")
    )
    datasets.append(
        {
            "name": "cud_analysis",
            "kind": "commitments",
            "billing_basis": "amortized",
            "invoice_reconcilable": False,
            "schema_profile": SCHEMA_PROFILE_CUD_ANALYSIS,
            "format": "parquet" if effective_mode == "storage" else "csv",
            "compression": "snappy" if effective_mode == "storage" else "gzip",
            "status": cud_status,
            "window_covered": _window_covered_obj(cud_covered),
            "row_count": cud_rows,
            "total_bytes": cud_bytes,
            "file_count": len(cud_files),
            "files": cud_files,
        }
    )
    cud_tag = "OK" if cud_status == "complete" else ("SKIP" if cud_status == "no_data" else "WARN")
    logger.log(
        f"  [{cud_tag}] cud_analysis: status={cud_status}, {len(cud_covered)}/{total_cud_months} month(s), "
        f"{cud_rows:,} rows, {_fmt_bytes(cud_bytes)}"
    )

    # 4B. cud_subscriptions_export
    if env_ctx["cud_subs_entry"]:
        cs = env_ctx["cud_subs_entry"]
        cs_rows = int(cs["meta"].get("numRows") or 0)
        cs_fqn = f"{env_ctx['project']}.{cs['dataset']}.{cs['table']}"
        if cs_rows == 0:
            datasets.append(
                {
                    "name": "cud_subscriptions",
                    "kind": "commitments",
                    "billing_basis": None,
                    "invoice_reconcilable": False,
                    "schema_profile": SCHEMA_PROFILE_CUD_SUBSCRIPTIONS,
                    "format": "parquet" if effective_mode == "storage" else "csv",
                    "compression": "snappy" if effective_mode == "storage" else "gzip",
                    "status": "no_data",
                    "window_covered": _window_covered_obj([]),
                    "row_count": 0,
                    "total_bytes": 0,
                    "file_count": 0,
                    "files": [],
                }
            )
        elif effective_mode == "storage":
            part_prefix = f"{dest_run_uri}/datasets/cud_subscriptions/latest"
            exp_sql = (
                f"EXPORT DATA OPTIONS(\n"
                f"  uri = '{part_prefix}/part-*.parquet',\n"
                f"  format = 'PARQUET',\n"
                f"  compression = 'SNAPPY',\n"
                f"  overwrite = true\n"
                f") AS\nSELECT * FROM `{cs_fqn}`"
            )
            ok, _elapsed, _err = _bq_exec_export(rt, logger, env_ctx["project"], cs["location"], exp_sql, "cud_subscriptions")
            if ok:
                files, btot, lerr = index_gcs_prefix(part_prefix, window["current_ym"], row_count_hint=cs_rows)
                ok = (lerr is None) and bool(files)
                if not ok:
                    files, btot = [], 0
            else:
                files, btot = [], 0
            datasets.append(
                {
                    "name": "cud_subscriptions",
                    "kind": "commitments",
                    "billing_basis": None,
                    "invoice_reconcilable": False,
                    "schema_profile": SCHEMA_PROFILE_CUD_SUBSCRIPTIONS,
                    "format": "parquet",
                    "compression": "snappy",
                    "status": "complete" if ok else "failed",
                    "window_covered": _window_covered_obj([], window["current_ym"]) if ok else _window_covered_obj([]),
                    "row_count": cs_rows if ok else 0,
                    "total_bytes": btot,
                    "file_count": len(files),
                    "files": files,
                }
            )
        else:
            rel_path = "datasets/cud_subscriptions/cud_subscriptions.csv.gz"
            out_path = os.path.join(local_out_dir, rel_path)
            sel_sql = (
                f"SELECT billing_account_id, cud_product.id AS cud_product_id, cud_product.display_name AS cud_product_name, "
                f"cud_product.type AS cud_product_type, consumption_model.id AS consumption_model_id, "
                f"consumption_model.description AS consumption_model_description, subscription.instance_id AS subscription_instance_id, "
                f"subscription.entitlement_scope, region, term, start_time, end_time, state, "
                f"TO_JSON_STRING(commitment_amount) AS commitment_amount_json "
                f"FROM `{cs_fqn}`"
            )
            res, err = _run_direct_bq_csv_gz(rt, env_ctx["project"], cs["location"], sel_sql, out_path)
            ok = bool(res and not err)
            datasets.append(
                {
                    "name": "cud_subscriptions",
                    "kind": "commitments",
                    "billing_basis": None,
                    "invoice_reconcilable": False,
                    "schema_profile": SCHEMA_PROFILE_CUD_SUBSCRIPTIONS,
                    "format": "csv",
                    "compression": "gzip",
                    "status": "complete" if ok else "failed",
                    "window_covered": _window_covered_obj([], window["current_ym"]) if ok else _window_covered_obj([]),
                    "row_count": res["rows"] if (ok and res) else 0,
                    "total_bytes": res["bytes"] if (ok and res) else 0,
                    "file_count": 1 if ok else 0,
                    "files": [
                        {
                            "path": rel_path,
                            "period": window["current_ym"],
                            "bytes": res["bytes"],
                            "row_count": res["rows"],
                            "checksum": {"algorithm": "sha256", "value": res["sha256"]},
                        }
                    ]
                    if (ok and res)
                    else [],
                }
            )

    # 4B. cloud_pricing_export
    if opts["pricing_months"] != "none" and env_ctx["pricing_entry"]:
        pe = env_ctx["pricing_entry"]
        p_fqn = f"{env_ctx['project']}.{pe['dataset']}.{pe['table']}"
        pmeta, _ = _bq_rest_get_table(rt, env_ctx["access_token"], env_ctx["project"], pe["dataset"], pe["table"])
        pfields = {f["name"] for f in (pmeta or {}).get("schema", {}).get("fields", [])}
        ts_col = "pricing_as_of_time" if "pricing_as_of_time" in pfields else "export_time"
        p_probe_sql = f"""
        SELECT
          FORMAT_TIMESTAMP('%Y-%m', {ts_col}) AS ym,
          MAX({ts_col}) AS max_ts,
          COUNT(*) AS total_rows
        FROM `{p_fqn}`
        GROUP BY 1
        ORDER BY 1 ASC
        """
        p_months, p_err = _bq_query_json(rt, env_ctx["project"], pe["location"], p_probe_sql)
        p_files: List[Dict[str, Any]] = []
        p_bytes = 0
        p_rows = 0
        p_covered: List[str] = []
        failed_pricing_months: List[str] = []
        cp_pricing = checkpoint.setdefault("completed", {}).setdefault("pricing", {})
        if isinstance(p_months, list) and p_months and not p_err:
            targets = (
                [p_months[-1]]
                if opts["pricing_months"] == "latest"
                else ([m for m in p_months if window["start_month"] <= m["ym"] <= window["end_month"]] or [p_months[-1]])
            )
            for p_idx, tm in enumerate(targets, 1):
                ym_p = tm["ym"]
                max_ts = tm["max_ts"]
                if effective_mode == "storage":
                    part_prefix = f"{dest_run_uri}/datasets/pricing/period={ym_p}"
                    if ym_p in cp_pricing and cp_pricing[ym_p].get("status") == "completed" and cp_pricing[ym_p].get("files"):
                        rec = cp_pricing[ym_p]
                        p_covered.append(ym_p)
                        p_files.extend(rec["files"])
                        p_bytes += int(rec["bytes"])
                        logger.milestone(
                            p_idx,
                            len(targets),
                            "SKIP",
                            f"pricing [{ym_p}]: verified in checkpoint ({_fmt_bytes(int(rec['bytes']))})",
                        )
                        continue
                    logger.status(f"  ... Exporting pricing [{p_idx}/{len(targets)}] {ym_p}...")
                    exp_sql = (
                        f"EXPORT DATA OPTIONS(\n"
                        f"  uri = '{part_prefix}/part-*.parquet',\n"
                        f"  format = 'PARQUET',\n"
                        f"  compression = 'SNAPPY',\n"
                        f"  overwrite = true\n"
                        f") AS\nSELECT * FROM `{p_fqn}` WHERE {ts_col} = TIMESTAMP('{max_ts}')"
                    )
                    ok, elapsed, _err = _bq_exec_export(rt, logger, env_ctx["project"], pe["location"], exp_sql, f"pricing {ym_p}")
                    if ok:
                        files, btot, lerr = index_gcs_prefix(part_prefix, ym_p)
                        if lerr or not files:
                            logger.milestone(
                                p_idx,
                                len(targets),
                                "FAIL",
                                f"pricing [{ym_p}]: GCS listing returned no files ({lerr or 'empty'}) — not checkpointed; retryable via --resume",
                            )
                            failed_pricing_months.append(ym_p)
                            continue
                        cp_pricing[ym_p] = {"status": "completed", "bytes": btot, "files": files}
                        save_checkpoint()
                        p_covered.append(ym_p)
                        p_files.extend(files)
                        p_bytes += btot
                        logger.milestone(
                            p_idx,
                            len(targets),
                            "OK",
                            f"pricing [{ym_p}]: {len(files)} shard(s), {_fmt_bytes(btot)} ({_fmt_elapsed(elapsed)})",
                        )
                    else:
                        logger.milestone(p_idx, len(targets), "FAIL", f"pricing [{ym_p}]: export failed")
                        failed_pricing_months.append(ym_p)
                else:
                    logger.status(f"  ... Direct exporting pricing [{p_idx}/{len(targets)}] {ym_p}...")
                    rel_path = f"datasets/pricing/period={ym_p}/pricing_{ym_p}.csv.gz"
                    out_path = os.path.join(local_out_dir, rel_path)
                    sel_sql = (
                        f"SELECT service.id AS service_id, service.description AS service_description, "
                        f"sku.id AS sku_id, sku.description AS sku_description, "
                        f"ARRAY_TO_STRING(product_taxonomy, ' > ') AS product_taxonomy, "
                        f"geo_taxonomy.type AS geo_taxonomy_type, ARRAY_TO_STRING(geo_taxonomy.regions, ',') AS geo_taxonomy_regions, "
                        f"pricing_unit, pricing_unit_description, currency_conversion_rate, {ts_col} AS pricing_snapshot_time, "
                        f"TO_JSON_STRING(list_price) AS list_price_json, "
                        f"TO_JSON_STRING(billing_account_price) AS billing_account_price_json "
                        + (
                            ", TO_JSON_STRING(consumption_model_prices) AS consumption_model_prices_json "
                            if "consumption_model_prices" in pfields
                            else ""
                        )
                        + f"FROM `{p_fqn}` WHERE {ts_col} = TIMESTAMP('{max_ts}')"
                    )
                    res, err = _run_direct_bq_csv_gz(rt, env_ctx["project"], pe["location"], sel_sql, out_path)
                    if res and not err:
                        p_covered.append(ym_p)
                        p_files.append(
                            {
                                "path": rel_path,
                                "period": ym_p,
                                "bytes": res["bytes"],
                                "row_count": res["rows"],
                                "checksum": {"algorithm": "sha256", "value": res["sha256"]},
                            }
                        )
                        p_bytes += res["bytes"]
                        p_rows += res["rows"]
                        logger.milestone(
                            p_idx,
                            len(targets),
                            "OK",
                            f"pricing [{ym_p}]: {res['rows']:,} rows, {_fmt_bytes(int(res['bytes']))}",
                        )
                    else:
                        logger.milestone(p_idx, len(targets), "FAIL", f"pricing [{ym_p}]: direct export failed")
                        failed_pricing_months.append(ym_p)
        if failed_pricing_months:
            coverage_gaps.append(
                {
                    "dataset": "pricing",
                    "missing_months": failed_pricing_months,
                    "reason_code": "EXPORT_JOB_FAILED",
                    "backfillable": True,
                    "remediation": (
                        f"Re-run with --resume {dest_run_uri} to retry failed pricing month(s)."
                        if effective_mode == "storage"
                        else "Re-run failed pricing months."
                    ),
                }
            )
        p_status = (
            ("partial" if p_covered else "failed")
            if failed_pricing_months
            else ("complete" if p_covered else "no_data")
        )
        datasets.append(
            {
                "name": "pricing",
                "kind": "pricing",
                "billing_basis": "catalog",
                "invoice_reconcilable": False,
                "schema_profile": SCHEMA_PROFILE_PRICING,
                "format": "parquet" if effective_mode == "storage" else "csv",
                "compression": "snappy" if effective_mode == "storage" else "gzip",
                "status": p_status,
                "window_covered": _window_covered_obj(p_covered),
                "row_count": p_rows if p_rows else None,
                "total_bytes": p_bytes,
                "file_count": len(p_files),
                "files": p_files,
            }
        )
    elif opts["pricing_months"] != "none":
        logger.log("  INFO pricing: cloud_pricing_export table not available (0-day backfill).")
        limitations.append(
            {
                "code": "GCP_PRICING_EXPORT_NOT_AVAILABLE",
                "severity": "warning",
                "dataset": "pricing",
                "message": (
                    "cloud_pricing_export table was not found in the BigQuery project. Pricing export has 0 days "
                    "retroactive backfill. Use embedded list/effective price fields on usage rows plus contract schedules."
                ),
                "doc_anchor": "gcp-pricing-zero-backfill",
            }
        )
        coverage_gaps.append(
            {
                "dataset": "pricing",
                "missing_months": window["month_list"],
                "reason_code": "PRICING_EXPORT_NOT_AVAILABLE",
                "backfillable": False,
                "remediation": (
                    "Enable Cloud Console -> Billing -> Billing export -> Pricing export "
                    "(daily forward snapshots only; alternatively export current Pricing CSV in Console)."
                ),
            }
        )
        datasets.append(
            {
                "name": "pricing",
                "kind": "pricing",
                "billing_basis": "catalog",
                "invoice_reconcilable": False,
                "schema_profile": SCHEMA_PROFILE_PRICING,
                "format": "parquet" if effective_mode == "storage" else "csv",
                "compression": "snappy" if effective_mode == "storage" else "gzip",
                "status": "no_data",
                "window_covered": _window_covered_obj([]),
                "row_count": 0,
                "total_bytes": 0,
                "file_count": 0,
                "files": [],
            }
        )

    # 4C. Best-effort Compute Engine commitments inventory (.jsonl.gz)
    if not opts["skip_compute_commitments"]:
        cr = rt.run_cmd(
            ["gcloud", "compute", "commitments", "list", f"--project={env_ctx['project']}", "--format=json"]
        )
        if cr.returncode == 0 and cr.stdout.strip():
            try:
                commits = json.loads(cr.stdout)
            except json.JSONDecodeError:
                commits = []
            if commits:
                buf = io.BytesIO()
                with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
                    for item in commits:
                        gz.write((json.dumps(item) + "\n").encode("utf-8"))
                gz_bytes = buf.getvalue()
                sha = hashlib.sha256(gz_bytes).hexdigest()
                rel_path = "datasets/compute_commitments/compute_commitments.jsonl.gz"
                if effective_mode == "storage":
                    _gcs_upload_file_bytes(rt, f"{dest_run_uri}/{rel_path}", gz_bytes, "application/gzip")
                else:
                    full_p = os.path.join(local_out_dir, rel_path)
                    os.makedirs(os.path.dirname(full_p), exist_ok=True)
                    with open(full_p, "wb") as f_cc:
                        f_cc.write(gz_bytes)
                logger.log(f"  [OK] compute_commitments: {len(commits)} Compute Engine commitment(s) saved ({_fmt_bytes(len(gz_bytes))}).")
                datasets.append(
                    {
                        "name": "compute_commitments",
                        "kind": "commitments",
                        "billing_basis": None,
                        "invoice_reconcilable": False,
                        "schema_profile": SCHEMA_PROFILE_COMPUTE_COMMITMENTS,
                        "format": "jsonl",
                        "compression": "gzip",
                        "status": "complete",
                        "window_covered": _window_covered_obj([], window["current_ym"]),
                        "row_count": len(commits),
                        "total_bytes": len(gz_bytes),
                        "file_count": 1,
                        "files": [
                            {
                                "path": rel_path,
                                "period": window["current_ym"],
                                "bytes": len(gz_bytes),
                                "row_count": len(commits),
                                "checksum": {"algorithm": "sha256", "value": sha},
                            }
                        ],
                    }
                )
            else:
                logger.log("  INFO compute_commitments: 0 Compute Engine commitments in hosting project.")
        else:
            logger.log("  INFO compute_commitments: Compute Engine commitments API unavailable (non-fatal).")

    # 5. Write unified manifest.json (schema_version 2.0), handoff.txt, backfill_checklist.txt, export.log
    logger.step(
        5,
        "Manifest & Handoff Package",
        "Writes unified manifest.json (v2.0), handoff instructions, and full export.log audit trail.",
    )
    completed_at = rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
    any_partial = (
        bool(coverage_gaps)
        or bool(probe["incomplete_closed_months"])
        or bool(env_ctx["is_channel_partner"])
        or any(d["status"] in ("partial", "failed") for d in datasets)
    )
    overall_status = "partial" if any_partial else "complete"
    if not covered_usage_months:
        overall_status = "partial" if any(d["file_count"] > 0 for d in datasets) else "blocked"

    artifacts = ["manifest.json", "handoff.txt", "export.log"]
    if effective_mode == "storage":
        artifacts.insert(1, "checkpoint.json")
    if coverage_gaps or limitations:
        artifacts.append("backfill_checklist.txt")

    manifest = {
        "schema_version": "2.0",
        "status": overall_status,
        "customer_id": opts["customer_id"],
        "hyperscaler": "gcp",
        "tool": {
            "name": TOOL_NAME,
            "version": TOOL_VERSION,
            "run_id": run_id,
            "mode": effective_mode,
            "dry_run": False,
            "started_at": started_at,
            "completed_at": completed_at,
        },
        "scope": {
            "contract_topology": env_ctx["contract_topology"],
            "is_channel_partner": env_ctx["is_channel_partner"],
            "commercial_pricing_valid": commercial_pricing_valid,
            "currency_codes": currency_codes,
            "billing_account_id": env_ctx["billing_account_id"],
            "master_billing_account": env_ctx["master_billing_account"],
            "bq_project": env_ctx["project"],
            "bq_dataset": env_ctx["dataset"],
            "bq_location": env_ctx["location"],
            "active_table": env_ctx["active_table_fqn"],
            "export_tier": env_ctx["export_tier"],
            "extra_tables": list(opts["extra_tables"]),
        },
        "requested_window": {
            "start_month": window["start_month"],
            "end_month": window["end_month"],
            "months": window["months"],
            "include_current_month": window["include_current_month"],
        },
        "actual_coverage": {
            "usage_start_month": covered_usage_months[0] if covered_usage_months else None,
            "usage_end_month": covered_usage_months[-1] if covered_usage_months else None,
            "covered_months": covered_usage_months,
            "missing_months": sorted(set(window["month_list"]) - set(covered_usage_months)),
            "incomplete_closed_months": probe["incomplete_closed_months"],
        },
        "datasets": datasets,
        "control_totals": control_totals,
        "limitations": limitations,
        "coverage_gaps": coverage_gaps,
        "reconciliation_hints": recon_hints,
        "handoff": {
            "destination_uri": dest_run_uri,
            "artifacts": artifacts,
            "cleanup_not_performed": True,
        },
    }

    handoff_lines = [
        f"ICO GCP v2 Extraction Handoff — {run_id}",
        f"Status      : {overall_status}",
        f"Destination : {dest_run_uri}",
        f"Mode        : {effective_mode}",
        "",
    ]
    if effective_mode == "storage" and dest_ctx is not None:
        run_prefix = f"{dest_ctx['prefix'].strip('/')}/{run_id}".lstrip("/")
        cel_cond = (
            f'expression=resource.name.startsWith("projects/_/buckets/{dest_ctx["bucket"]}/objects/{run_prefix}/"),'
            f"title=ico-pull-{run_id},description=Temporary read-only ICO pull grant"
        )
        handoff_lines += [
            "Option 1 — Customer-Initiated Push (Recommended: scripts/ico_push.sh)",
            "  Zero-pip transfer from GCS to Intellibold ADLS Gen2 (never via Cloud Shell 5 GB $HOME).",
            "  Never pass a raw SAS URL containing ?sig= on the command line (rejected with exit 2).",
            "  Provide the Intellibold target SAS via --target-sas-file <path|->, ICO_TARGET_SAS_URL, or TTY prompt:",
            "  bash scripts/ico_push.sh \\",
            f'    --source "{dest_run_uri}" \\',
            "    --target-sas-file /path/to/intellibold_target_sas.txt",
            "  # Optional keyless server-side copy (recommended for runs > 5 GiB; zero JSON keys):",
            "  bash scripts/ico_push.sh \\",
            f'    --source "{dest_run_uri}" \\',
            '    --gcs-sign-sa "<GCS_SIGNING_SA>" \\',
            "    --target-sas-file /path/to/intellibold_target_sas.txt",
            "  # Tip: add --dry-run to validate first, or --receipt-out ./transfer_receipt.json for a local receipt.",
            "",
            "Option 2 — Intellibold-Initiated Pull (Zero Static Keys)",
            "  WARNING: NEVER create or export GCP service account JSON key files.",
            "  Printed guidance only — this collector never executes IAM or storage mutations.",
            f"  # Step A — Grant temporary CEL prefix-conditioned roles/storage.objectViewer on {dest_ctx['bucket']}/{run_prefix}/:",
            f'  gcloud storage buckets add-iam-policy-binding "gs://{dest_ctx["bucket"]}" \\',
            '    --member="serviceAccount:<INTELLIBOLD_PULL_SA>" \\',
            '    --role="roles/storage.objectViewer" \\',
            f"    --condition='{cel_cond}'",
            f'  # Share "{dest_run_uri}" with Intellibold once the conditional binding is active.',
            "",
            "  # Step B — Revoke immediately after transfer_receipt.json is confirmed:",
            f'  gcloud storage buckets remove-iam-policy-binding "gs://{dest_ctx["bucket"]}" \\',
            '    --member="serviceAccount:<INTELLIBOLD_PULL_SA>" \\',
            '    --role="roles/storage.objectViewer" \\',
            f"    --condition='{cel_cond}'",
            "",
            "Option 3 — Optional Manual Source Cleanup (Never Auto-Deleted)",
            "  This collector never automatically deletes staged files (cleanup_not_performed: true).",
            "  Only AFTER transfer completion and transfer_receipt.json confirmation:",
            f'  gcloud storage rm -r "{dest_run_uri}"',
        ]
    else:
        direct_cel_cond = (
            f'expression=resource.name.startsWith("projects/_/buckets/<YOUR-BUCKET>/objects/ico-handoff/{run_id}/"),'
            f"title=ico-pull-{run_id},description=Temporary read-only ICO pull grant"
        )
        handoff_lines += [
            f"Direct-mode files saved locally at: {dest_run_uri}",
            "",
            "Option 1 — Customer-Initiated Push (Recommended: scripts/ico_push.sh)",
            "  Zero-pip streaming upload directly from this local directory to Intellibold ADLS Gen2.",
            "  Never pass a raw SAS URL containing ?sig= on the command line (rejected with exit 2).",
            "  Provide the Intellibold target SAS via --target-sas-file <path|->, ICO_TARGET_SAS_URL, or TTY prompt:",
            "  bash scripts/ico_push.sh \\",
            f'    --source "{dest_run_uri}" \\',
            "    --target-sas-file /path/to/intellibold_target_sas.txt",
            "  # Tip: add --dry-run to validate first, or --receipt-out ./transfer_receipt.json for a local receipt.",
            "",
            "Option 2 — Intellibold-Initiated Pull (Zero Static Keys)",
            "  WARNING: NEVER create or export GCP service account JSON key files.",
            "  Direct-mode files are on local disk; if policy requires Intellibold Pull, stage to BYO GCS first:",
            f'  gcloud storage cp -r "{dest_run_uri}" "gs://<YOUR-BUCKET>/ico-handoff/{run_id}"',
            "  Then grant a temporary CEL prefix-conditioned roles/storage.objectViewer binding to",
            f'  serviceAccount:<INTELLIBOLD_PULL_SA> scoped to projects/_/buckets/<YOUR-BUCKET>/objects/ico-handoff/{run_id}/,',
            "  and revoke immediately after transfer:",
            '  gcloud storage buckets remove-iam-policy-binding "gs://<YOUR-BUCKET>" \\',
            '    --member="serviceAccount:<INTELLIBOLD_PULL_SA>" \\',
            '    --role="roles/storage.objectViewer" \\',
            f"    --condition='{direct_cel_cond}'",
            "",
            "Option 3 — Optional Manual Source Cleanup (Never Auto-Deleted)",
            "  This collector never automatically deletes local output files (cleanup_not_performed: true).",
            "  Only AFTER transfer completion and transfer_receipt.json confirmation:",
            f'  rm -rf "{dest_run_uri}"',
        ]

    checklist_lines = [f"ICO GCP v2 Limitations & Backfill Checklist — {run_id}", ""]
    if limitations:
        checklist_lines.append("Documented Limitations:")
        for lim in limitations:
            checklist_lines.append(
                f"  - [{lim['severity'].upper()}] {lim['code']} ({lim['dataset']}): {lim['message']}"
            )
    if coverage_gaps:
        checklist_lines.append("")
        checklist_lines.append("Coverage Gaps:")
        for gap in coverage_gaps:
            checklist_lines.append(
                f"  - {gap['dataset']} [{gap['reason_code']}] months={len(gap['missing_months'])} "
                f"({gap['missing_months'][0]}..{gap['missing_months'][-1]}) | "
                f"backfillable={gap['backfillable']} | {gap['remediation']}"
            )
    checklist_lines += [
        "",
        "PDF Invoices & Cost Table Report CSVs (required for Reconciliation Sign-Off Pack):",
        "  GCP Cloud Console -> Billing -> Documents / Invoices -> download monthly PDFs + Cost Table CSVs",
        "  for all requested months (especially any months missing from BigQuery due to backfill ceilings).",
    ]

    manifest_text = json.dumps(manifest, indent=2)
    handoff_text = "\n".join(handoff_lines) + "\n"
    checklist_text = "\n".join(checklist_lines) + "\n"
    log_text = "\n".join(logger.lines) + "\n"

    save_checkpoint()
    if effective_mode == "storage":
        for fname, text_data, ctype in (
            ("manifest.json", manifest_text, "application/json"),
            ("handoff.txt", handoff_text, "text/plain"),
            ("export.log", log_text, "text/plain"),
        ):
            err = _gcs_upload_text(rt, f"{dest_run_uri}/{fname}", text_data, ctype)
            if err:
                logger.log(f"  [WARN] Failed uploading {fname}: {err[:200]}", err=True)
        if "backfill_checklist.txt" in artifacts:
            _gcs_upload_text(rt, f"{dest_run_uri}/backfill_checklist.txt", checklist_text, "text/plain")
    else:
        for fname, text_data in (
            ("manifest.json", manifest_text),
            ("handoff.txt", handoff_text),
            ("export.log", log_text),
        ):
            with open(os.path.join(local_out_dir, fname), "w", encoding="utf-8") as f_out:
                f_out.write(text_data)
        if "backfill_checklist.txt" in artifacts:
            with open(os.path.join(local_out_dir, "backfill_checklist.txt"), "w", encoding="utf-8") as f_out:
                f_out.write(checklist_text)

    logger.log("\n======================================================================")
    logger.log(f"  Run complete! status={overall_status}")
    logger.log(f"  Destination : {dest_run_uri}")
    logger.log(
        f"  Covered mo  : {len(covered_usage_months)}/{window['months']} {usage_ds} month(s) "
        f"({usage_rows:,} rows, {_fmt_bytes(usage_bytes)})"
    )
    if limitations:
        logger.log(f"  Limitations : {', '.join(l['code'] for l in limitations)}")
    logger.log("======================================================================")

    if opts["strict"] and overall_status != "complete":
        logger.log("Exiting with code 2 because --strict is set and status != complete.", err=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
# --- END EMBEDDED PYTHON ---
PYEOF
